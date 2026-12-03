import {
  client,
  methods,
  ndJsonStream,
  RequestError,
  type AnyMessage,
  type ClientConnection,
  type CreateElicitationRequest,
  type CreateElicitationResponse,
  type InitializeResponse,
  type JsonRpcId,
  type PromptResponse,
  type RequestPermissionRequest,
  type RequestPermissionResponse,
  type SessionNotification,
  type Stream,
} from '@agentclientprotocol/sdk';
import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process';
import { Readable, Writable } from 'node:stream';
import { ProviderError } from './errors.js';

export interface AgentCallbacks {
  permission(
    params: RequestPermissionRequest,
    requestId: JsonRpcId,
    signal: AbortSignal
  ): Promise<RequestPermissionResponse>;
  elicitation(
    params: CreateElicitationRequest,
    requestId: JsonRpcId,
    signal: AbortSignal
  ): Promise<CreateElicitationResponse>;
  update(params: SessionNotification): Promise<void>;
  responseSent(requestId: JsonRpcId): Promise<void>;
}
export interface Agent {
  readonly sessionId: string;
  readonly closed: Promise<void>;
  prompt(text: string): Promise<PromptResponse>;
  cancel(): Promise<void>;
  close(): Promise<void>;
}
export class AcpAgent implements Agent {
  private readonly connection: ClientConnection;
  private nativeSessionId = '';
  private capabilities?: InitializeResponse;
  readonly closed: Promise<void>;
  constructor(
    stream: Stream,
    callbacks: AgentCallbacks,
    private readonly child?: ChildProcessWithoutNullStreams
  ) {
    const writer = stream.writable.getWriter();
    const observed: Stream = {
      readable: stream.readable,
      writable: new WritableStream<AnyMessage>({
        async write(message) {
          await writer.write(message);
          if ('id' in message && message.id !== null && ('result' in message || 'error' in message)) {
            await callbacks.responseSent(message.id);
          }
        },
        close: () => writer.close(),
        abort: (reason) => writer.abort(reason),
      }),
    };
    const app = client({ name: 'tg-agy' });
    app.onRequest(methods.client.session.requestPermission, (context) =>
      callbacks.permission(context.params, context.requestId, context.signal)
    );
    app.onRequest(methods.client.elicitation.create, (context) =>
      callbacks.elicitation(context.params, context.requestId, context.signal)
    );
    app.onNotification(methods.client.session.update, (context) => callbacks.update(context.params));
    this.connection = app.connect(observed);
    child?.once('error', (error) => this.connection.close(error));
    this.closed = this.connection.closed;
  }
  static spawn(executable: string, env: NodeJS.ProcessEnv, callbacks: AgentCallbacks): AcpAgent {
    const child = spawn(executable, ['acp', '--disable-telemetry'], { env, stdio: ['pipe', 'pipe', 'pipe'] });
    child.stderr.pipe(process.stderr);
    return new AcpAgent(
      ndJsonStream(Writable.toWeb(child.stdin), Readable.toWeb(child.stdout), { maxMessageBytes: 1048576 }),
      callbacks,
      child
    );
  }
  get sessionId(): string {
    return this.nativeSessionId;
  }
  async initialize(cwd: string): Promise<InitializeResponse> {
    const result = await this.connection.agent.request(
      methods.agent.initialize,
      {
        protocolVersion: 1,
        clientInfo: { name: 'tg-agy', version: '0.1.0-next.0' },
        clientCapabilities: {
          elicitation: { form: {} },
          fs: { readTextFile: false, writeTextFile: false },
          terminal: false,
        },
      },
      { signal: AbortSignal.timeout(15000) }
    );
    if (result.protocolVersion !== 1)
      throw new ProviderError('acp_version', 'Agy did not negotiate ACP protocol 1');
    this.capabilities = result;
    try {
      const session = await this.connection.agent.request(
        methods.agent.session.new,
        { cwd, mcpServers: [] },
        { signal: AbortSignal.timeout(30000) }
      );
      this.nativeSessionId = session.sessionId;
    } catch (error) {
      if (error instanceof RequestError && error.code === RequestError.authRequired().code) {
        throw new ProviderError(
          'authentication_required',
          'Agy requires authentication. Open agy normally and sign in, then retry tg-agy run.'
        );
      }
      throw error;
    }
    return result;
  }
  prompt(text: string): Promise<PromptResponse> {
    if (!this.nativeSessionId)
      return Promise.reject(new ProviderError('native_not_ready', 'Agy has no owned session'));
    return this.connection.agent.request(methods.agent.session.prompt, {
      sessionId: this.nativeSessionId,
      prompt: [{ type: 'text', text }],
    });
  }
  cancel(): Promise<void> {
    return this.connection.agent.notify(methods.agent.session.cancel, { sessionId: this.nativeSessionId });
  }
  async close(): Promise<void> {
    if (this.nativeSessionId && this.capabilities?.agentCapabilities?.sessionCapabilities?.close) {
      await this.connection.agent
        .request(
          methods.agent.session.close,
          { sessionId: this.nativeSessionId },
          { signal: AbortSignal.timeout(3000) }
        )
        .catch(() => undefined);
    }
    this.connection.close();
    if (this.child && this.child.exitCode === null) {
      this.child.kill('SIGTERM');
      const timer = setTimeout(() => {
        if (this.child?.exitCode === null) this.child.kill('SIGKILL');
      }, 3000);
      timer.unref();
      this.child.once('exit', () => clearTimeout(timer));
    }
  }
}
