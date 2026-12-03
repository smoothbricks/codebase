import { randomUUID } from 'node:crypto';
import { realpath } from 'node:fs/promises';
import { CoreBridge } from './bridge.js';
import { AcpAgent } from './agent.js';
import { CAPABILITIES, PROTOCOL, PROVIDER_ID } from './protocol.js';
import { ProviderSession, type Observe } from './session.js';
import { FeedbackMailbox } from './feedback.js';
import { discover } from './discovery.js';
import { capture, shellWord } from './system.js';
import { ProviderError } from './errors.js';

export type RunOptions = {
  cwd: string;
  tgCtl?: string;
  agy?: string;
  connect: boolean;
  prompt?: string;
  finalReport: boolean;
};
export async function run(options: RunOptions, observe: Observe, signal: AbortSignal): Promise<void> {
  if (options.prompt && !options.connect)
    throw new ProviderError('consent_required', '--prompt requires an explicit --connect');
  const found = await observe('discover', () => discover(options));
  if (!found.ready) throw new ProviderError('discovery_unavailable', found.reason);
  const cwd = await realpath(options.cwd);
  const instanceId = randomUUID();
  const generation = randomUUID();
  const bridge = CoreBridge.spawn(found.tgCtl, process.env);
  let session: ProviderSession | undefined;
  let mailbox: FeedbackMailbox | undefined;
  const abort = () => {
    void (async () => {
      await session?.stop();
      await bridge.close();
    })().catch(() => undefined);
  };
  signal.addEventListener('abort', abort, { once: true });
  if (signal.aborted) abort();
  try {
    const initialized = await observe('core.initialize', () =>
      bridge.initialize({
        protocol: PROTOCOL,
        provider_id: PROVIDER_ID,
        instance_id: instanceId,
        capabilities: CAPABILITIES,
      })
    );
    if (
      initialized.protocol !== PROTOCOL ||
      initialized.provider_id !== PROVIDER_ID ||
      !CAPABILITIES.every((c) => initialized.capabilities.includes(c))
    )
      throw new ProviderError('protocol_mismatch', 'tg-cli negotiated a different extension protocol');
    const registration = await observe('core.register', () =>
      bridge.register({
        session_id: instanceId,
        generation,
        cwd,
        title: ('Antigravity · ' + cwd.split('/').pop()).slice(0, 200),
        capabilities: CAPABILITIES,
      })
    );
    mailbox = await FeedbackMailbox.create(generation, registration.session_key);
    session = new ProviderSession(
      bridge,
      registration.session_key,
      generation,
      observe,
      mailbox,
      initialized.skill_url,
      options.finalReport
    );
    bridge.onEvent = (event) => (session ? session.handle(event) : Promise.resolve());
    const agent = AcpAgent.spawn(
      found.agy,
      {
        ...process.env,
        TG_SESSION: registration.session_key,
        TG_AGY_OWNED: '1',
        TG_AGY_GENERATION: generation,
        TG_AGY_FEEDBACK_DIR: mailbox.directory,
      },
      session
    );
    session.attach(agent);
    const native = await observe('native.initialize', () => agent.initialize(cwd));
    await mailbox.bind(agent.sessionId);
    process.stderr.write('Agy ' + (native.agentInfo?.version ?? 'ACP v1') + ' owns a new session.\n');
    if (options.connect) {
      await observe('core.consent', () =>
        capture(found.tgCtl, ['extensions', 'connect', registration.session_key])
      );
      await observe('core.connect', () =>
        bridge.connect({ session_key: registration.session_key, offer_id: registration.connection.offer_id })
      );
      process.stderr.write('Telegram connected. Session: ' + registration.session_key + '\n');
    } else {
      process.stderr.write(
        'Connect from Telegram or run:\n' +
          shellWord(found.tgCtl) +
          ' extensions connect ' +
          shellWord(registration.session_key) +
          '\n'
      );
    }
    if (options.prompt) await session.localPrompt(options.prompt);
    await new Promise<void>((resolve) => {
      if (signal.aborted) {
        resolve();
        return;
      }
      const stop = () => {
        signal.removeEventListener('abort', stop);
        resolve();
      };
      signal.addEventListener('abort', stop, { once: true });
      void Promise.race([bridge.closed, agent.closed]).then(stop, stop);
    });
  } catch (error) {
    if (!signal.aborted) throw error;
  } finally {
    signal.removeEventListener('abort', abort);
    await session?.stop();
    await mailbox?.close();
    await bridge.close();
  }
}
