import { chmod, lstat, mkdtemp, open, readFile, rename, rm, unlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { randomUUID } from 'node:crypto';
import { Ajv2020 } from 'ajv/dist/2020.js';
import { feedbackText } from './decisions.js';
import type { PolicyFeedback } from './protocol.js';

type Binding = { generation: string; sessionKey: string; nativeSessionId: string };
type Record = Binding & { eventId: string; text: string; invocationNum?: number; conversationId?: string };
type Hook = { hookEventName: string; conversationId: string; invocationNum: number };
const ajv = new Ajv2020();
const bindingProperties = {
  generation: { type: 'string', minLength: 1, maxLength: 160 },
  sessionKey: { type: 'string', minLength: 1, maxLength: 160 },
  nativeSessionId: { type: 'string', minLength: 1, maxLength: 200 },
};
const validateBinding = ajv.compile<Binding>({
  type: 'object',
  properties: bindingProperties,
  required: ['generation', 'sessionKey', 'nativeSessionId'],
  additionalProperties: false,
});
const validateRecord = ajv.compile<Record>({
  type: 'object',
  properties: {
    ...bindingProperties,
    eventId: { type: 'string', minLength: 1, maxLength: 160 },
    text: { type: 'string', maxLength: 12000 },
    invocationNum: { type: 'integer', minimum: 0 },
    conversationId: { type: 'string', maxLength: 200 },
  },
  required: ['generation', 'sessionKey', 'nativeSessionId', 'eventId', 'text'],
  additionalProperties: false,
});
const validateHook = ajv.compile<Hook>({
  type: 'object',
  properties: {
    hookEventName: { enum: ['PreInvocation', 'PostInvocation'] },
    conversationId: { type: 'string', maxLength: 200 },
    invocationNum: { type: 'integer', minimum: 0 },
  },
  required: ['hookEventName', 'conversationId', 'invocationNum'],
  additionalProperties: true,
});

async function privateDirectory(directory: string): Promise<boolean> {
  try {
    const info = await lstat(directory);
    return info.isDirectory() && info.uid === process.getuid?.() && (info.mode & 0o077) === 0;
  } catch {
    return false;
  }
}
async function readPrivate(path: string): Promise<unknown> {
  try {
    const info = await lstat(path);
    if (!info.isFile() || info.uid !== process.getuid?.() || (info.mode & 0o077) !== 0 || info.size > 16384)
      return undefined;
    return JSON.parse(await readFile(path, 'utf8'));
  } catch {
    return undefined;
  }
}
async function atomic(path: string, value: object): Promise<void> {
  const temporary = path + '.' + randomUUID() + '.tmp';
  try {
    await writeFile(temporary, JSON.stringify(value) + '\n', { flag: 'wx', mode: 0o600 });
    await rename(temporary, path);
  } finally {
    await rm(temporary, { force: true });
  }
}
function sameBinding(a: Binding, b: Binding): boolean {
  return (
    a.generation === b.generation && a.sessionKey === b.sessionKey && a.nativeSessionId === b.nativeSessionId
  );
}

/** Bounded native-context handoff, not a Telegram delivery queue. The core retains each durable event. */
export class FeedbackMailbox {
  private binding?: Binding;
  private constructor(
    readonly directory: string,
    private readonly generation: string,
    private readonly sessionKey: string
  ) {}
  static async create(generation: string, sessionKey: string): Promise<FeedbackMailbox> {
    const directory = await mkdtemp(join(tmpdir(), 'tg-agy-feedback-'));
    await chmod(directory, 0o700);
    return new FeedbackMailbox(directory, generation, sessionKey);
  }
  async bind(nativeSessionId: string): Promise<void> {
    const binding = { generation: this.generation, sessionKey: this.sessionKey, nativeSessionId };
    if (!validateBinding(binding)) throw new Error('Invalid native feedback binding');
    await atomic(join(this.directory, 'binding.json'), binding);
    this.binding = binding;
  }
  async stage(feedback: PolicyFeedback): Promise<string | undefined> {
    if (
      !this.binding ||
      feedback.generation !== this.generation ||
      feedback.session_key !== this.sessionKey
    ) {
      throw new Error('Feedback does not belong to this owned session');
    }
    const claimed = await readPrivate(join(this.directory, 'claimed.json'));
    if (validateRecord(claimed) && claimed.eventId === feedback.event_id) return undefined;
    const previous = await readPrivate(join(this.directory, 'pending.json'));
    if (validateRecord(previous) && previous.eventId === feedback.event_id) return undefined;
    await atomic(join(this.directory, 'pending.json'), {
      ...this.binding,
      eventId: feedback.event_id,
      text: feedbackText(feedback),
    });
    return validateRecord(previous) ? previous.eventId : undefined;
  }
  async receipt(): Promise<string | undefined> {
    const record = await readPrivate(join(this.directory, 'receipt.json'));
    const claimed = await readPrivate(join(this.directory, 'claimed.json'));
    if (
      !this.binding ||
      !validateRecord(record) ||
      !validateRecord(claimed) ||
      !sameBinding(record, this.binding) ||
      record.eventId !== claimed.eventId ||
      record.invocationNum !== claimed.invocationNum ||
      record.conversationId !== claimed.conversationId ||
      record.conversationId !== this.binding.nativeSessionId
    )
      return undefined;
    return record.eventId;
  }
  async acknowledge(eventId: string): Promise<void> {
    if ((await this.receipt()) !== eventId) return;
    await unlink(join(this.directory, 'receipt.json'));
    await unlink(join(this.directory, 'claimed.json'));
  }
  async close(): Promise<void> {
    await rm(this.directory, { recursive: true, force: true });
  }
}

type HookContext = { hook: Hook; binding: Binding; directory: string };

async function hookContext(input: string, env: NodeJS.ProcessEnv): Promise<HookContext | undefined> {
  const directory = env.TG_AGY_FEEDBACK_DIR;
  if (env.TG_AGY_OWNED !== '1' || !directory || !(await privateDirectory(directory))) return undefined;
  let hook: unknown;
  try {
    hook = JSON.parse(input);
  } catch {
    return undefined;
  }
  if (!validateHook(hook)) return undefined;
  const binding = await readPrivate(join(directory, 'binding.json'));
  if (!validateBinding(binding)) return undefined;
  if (
    binding.generation !== env.TG_AGY_GENERATION ||
    binding.sessionKey !== env.TG_SESSION ||
    binding.nativeSessionId !== hook.conversationId
  )
    return undefined;
  return { hook, binding, directory };
}
async function completeInvocation({ hook, binding, directory }: HookContext): Promise<void> {
  const claimed = await readPrivate(join(directory, 'claimed.json'));
  if (!validateRecord(claimed) || !sameBinding(claimed, binding)) return;
  if (claimed.invocationNum !== hook.invocationNum || claimed.conversationId !== hook.conversationId) return;
  try {
    await writeFile(join(directory, 'receipt.json'), JSON.stringify(claimed) + '\n', {
      flag: 'wx',
      mode: 0o600,
    });
  } catch {
    /* An existing receipt remains until the owning provider acknowledges it. */
  }
}
async function claimInvocation({ hook, binding, directory }: HookContext): Promise<object> {
  let lock;
  try {
    lock = await open(join(directory, 'claim.lock'), 'wx', 0o600);
  } catch {
    return {};
  }
  try {
    if (validateRecord(await readPrivate(join(directory, 'claimed.json')))) return {};
    try {
      await rename(join(directory, 'pending.json'), join(directory, 'claimed.json'));
    } catch {
      return {};
    }
    const pending = await readPrivate(join(directory, 'claimed.json'));
    if (!validateRecord(pending) || !sameBinding(pending, binding)) return {};
    const claimed: Record = {
      ...pending,
      invocationNum: hook.invocationNum,
      conversationId: hook.conversationId,
    };
    await atomic(join(directory, 'claimed.json'), claimed);
    return { injectSteps: [{ systemMessage: { systemMessage: claimed.text } }] };
  } finally {
    await lock.close();
    await rm(join(directory, 'claim.lock'), { force: true });
  }
}
/** Official hook contract. Context enters the next invocation; no model invocation is launched here. */
export async function feedbackHook(input: string, env: NodeJS.ProcessEnv = process.env): Promise<object> {
  const context = await hookContext(input, env);
  if (!context) return {};
  if (context.hook.hookEventName === 'PostInvocation') {
    await completeInvocation(context);
    return {};
  }
  return claimInvocation(context);
}
