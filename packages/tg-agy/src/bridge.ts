import { ndJsonStream, type AnyMessage, type Stream } from '@agentclientprotocol/sdk';
import { Readable, Writable } from 'node:stream';
import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process';
import { ProviderError } from './errors.js';
import {
  decodeAnswer,
  decodeCancel,
  decodeFeedback,
  decodeInitialize,
  decodeMessage,
  decodePrompt,
  decodePresence,
  decodeReceipt,
  decodeRegistration,
  type Core,
  type EventAck,
  type Initialize,
  type PresenceAnnounce,
  type QuestionCancel,
  type QuestionOpen,
  type ReceiptGet,
  type ReportSubmit,
  type SessionConnect,
  type SessionRegister,
} from './protocol.js';
import type { PolicyFeedback, QuestionAnswer, SessionCancel, SessionPrompt } from './protocol.js';

export type CoreEvent =
  | { method: 'session.prompt'; params: SessionPrompt }
  | { method: 'session.cancel'; params: SessionCancel }
  | { method: 'question.answer'; params: QuestionAnswer }
  | { method: 'policy.feedback'; params: PolicyFeedback };
export type Deadline = (work: () => void, milliseconds: number) => () => void;
const deadline: Deadline = (work, milliseconds) => {
  const timer = setTimeout(work, milliseconds);
  timer.unref();
  return () => clearTimeout(timer);
};
type Pending = { resolve(value: unknown): void; reject(error: unknown): void; cancelDeadline(): void };

export class CoreBridge implements Core {
  private nextId = 0;
  private ended = false;
  private readonly pending = new Map<number, Pending>();
  private readonly dispatching = new Set<string>();
  private readonly writer: WritableStreamDefaultWriter<AnyMessage>;
  private readonly reader: ReadableStreamDefaultReader<AnyMessage>;
  readonly closed: Promise<void>;
  onEvent: (event: CoreEvent) => Promise<void> = async () => {
    throw new ProviderError('not_ready', 'Provider is not ready');
  };
  constructor(
    stream: Stream,
    private readonly child?: ChildProcessWithoutNullStreams,
    private readonly schedule: Deadline = deadline,
    private readonly requestTimeoutMs = 15000
  ) {
    this.writer = stream.writable.getWriter();
    this.reader = stream.readable.getReader();
    child?.once('error', (error) => this.abort(error));
    this.closed = this.read();
  }
  static spawn(executable: string, env: NodeJS.ProcessEnv, requestTimeoutMs = 15000): CoreBridge {
    const child = spawn(executable, ['extensions', 'bridge', '--stdio'], {
      env,
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    child.stderr.pipe(process.stderr);
    return new CoreBridge(
      ndJsonStream(Writable.toWeb(child.stdin), Readable.toWeb(child.stdout), { maxMessageBytes: 1048576 }),
      child,
      deadline,
      requestTimeoutMs
    );
  }
  private async read(): Promise<void> {
    let failure: unknown = new ProviderError('core_closed', 'The tg-cli bridge closed', true);
    try {
      while (!this.ended) {
        const { done, value } = await this.reader.read();
        if (done) break;
        this.handleMessage(value);
      }
    } catch (error) {
      failure = error;
    } finally {
      this.ended = true;
      this.rejectPending(failure);
      this.reader.releaseLock();
      this.child?.kill('SIGTERM');
    }
  }
  private handleMessage(value: AnyMessage): void {
    if (this.handleResponse(value) || !('method' in value)) return;
    const event = decodeEvent(value.method, value.params);
    if (!event || this.dispatching.has(event.params.event_id)) return;
    if (this.dispatching.size >= 128)
      throw new ProviderError('event_limit', 'Core event admission bound exceeded');
    this.dispatching.add(event.params.event_id);
    // Awaiting the handler here would deadlock a handler awaiting a core RPC receipt.
    void this.onEvent(event)
      .catch((error) => this.abort(error))
      .finally(() => this.dispatching.delete(event.params.event_id));
  }
  private handleResponse(value: AnyMessage): boolean {
    if (!('id' in value) || typeof value.id !== 'number' || !('result' in value || 'error' in value))
      return false;
    const request = this.pending.get(value.id);
    if (!request) return true;
    this.pending.delete(value.id);
    request.cancelDeadline();
    if ('error' in value) request.reject(new ProviderError('core_error', value.error.message.slice(0, 300)));
    else request.resolve(value.result);
    return true;
  }
  private rejectPending(error: unknown): void {
    for (const request of this.pending.values()) {
      request.cancelDeadline();
      request.reject(error);
    }
    this.pending.clear();
  }
  private abort(error: unknown): void {
    if (this.ended) return;
    this.ended = true;
    this.rejectPending(error);
    this.child?.kill('SIGTERM');
    void this.writer.abort(error).catch(() => undefined);
    void this.reader.cancel(error).catch(() => undefined);
  }
  request(method: string, params: object): Promise<unknown> {
    if (this.ended)
      return Promise.reject(new ProviderError('core_closed', 'The tg-cli bridge is closed', true));
    if (this.pending.size >= 64)
      return Promise.reject(new ProviderError('rpc_limit', 'Too many outstanding tg-cli operations'));
    const id = ++this.nextId;
    const message = { jsonrpc: '2.0' as const, id, method, params };
    decodeMessage(message);
    return new Promise((resolve, reject) => {
      const cancelDeadline = this.schedule(() => {
        this.pending.delete(id);
        reject(new ProviderError('core_timeout', 'tg-cli did not acknowledge ' + method + ' in time', true));
      }, this.requestTimeoutMs);
      this.pending.set(id, { resolve, reject, cancelDeadline });
      void this.writer.write(message).catch((error) => {
        const request = this.pending.get(id);
        if (request) {
          request.cancelDeadline();
          this.pending.delete(id);
          request.reject(error);
        }
      });
    });
  }
  async initialize(input: Initialize) {
    return decodeInitialize(await this.request('initialize', input));
  }
  async announce(input: PresenceAnnounce) {
    return decodePresence(await this.request('presence.announce', input));
  }
  async register(input: SessionRegister) {
    return decodeRegistration(await this.request('session.register', input));
  }
  connect(input: SessionConnect) {
    return this.request('session.connect', input);
  }
  async report(input: ReportSubmit) {
    return decodeReceipt(await this.request('report.submit', input));
  }
  async receipt(input: ReceiptGet) {
    return decodeReceipt(await this.request('receipt.get', input));
  }
  async question(input: QuestionOpen) {
    return decodeReceipt(await this.request('question.open', input));
  }
  cancelQuestion(input: QuestionCancel) {
    return this.request('question.cancel', input);
  }
  ack(input: EventAck) {
    return this.request('event.ack', input);
  }
  async close(): Promise<void> {
    this.abort(new ProviderError('closed', 'Provider closed'));
    await this.closed;
  }
}
function decodeEvent(method: string, params: unknown): CoreEvent | undefined {
  switch (method) {
    case 'session.prompt':
      return { method, params: decodePrompt(params) };
    case 'session.cancel':
      return { method, params: decodeCancel(params) };
    case 'question.answer':
      return { method, params: decodeAnswer(params) };
    case 'policy.feedback':
      return { method, params: decodeFeedback(params) };
    default:
      return undefined;
  }
}
