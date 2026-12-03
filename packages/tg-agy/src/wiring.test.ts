import { describe, expect, test } from 'bun:test';
import {
  agent,
  methods,
  type AnyMessage,
  type CreateElicitationResponse,
  type PromptResponse,
} from '@agentclientprotocol/sdk';
import { AcpAgent, type Agent } from './agent.js';
import { ProviderSession } from './session.js';
import { FeedbackMailbox } from './feedback.js';
import type {
  Core,
  EventAck,
  Initialize,
  InitializeResult,
  QuestionCancel,
  QuestionOpen,
  Receipt,
  ReceiptGet,
  ReportSubmit,
  SessionConnect,
  SessionRegister,
  SessionRegistration,
} from './protocol.js';
import { withOwnerTrace } from './test-suite-tracer.js';

function deferred<T>() {
  let resolve: (value: T) => void = () => undefined;
  const promise = new Promise<T>((accept) => {
    resolve = accept;
  });
  return { promise, resolve };
}
function receipt(intentId: string): Receipt {
  return {
    intent_id: intentId,
    state: 'delivered',
    retry_retained: false,
    policy_version: 'outbound/v1',
    skill_url: 'https://example.test/reporting',
  };
}
class RecordingCore implements Core {
  readonly opened = deferred<QuestionOpen>();
  readonly reports: ReportSubmit[] = [];
  readonly acknowledgements: EventAck[] = [];
  readonly cancelled: QuestionCancel[] = [];
  async initialize(input: Initialize): Promise<InitializeResult> {
    return {
      protocol: 'tg-extension/v1',
      provider_id: input.provider_id,
      capabilities: input.capabilities,
      policy_version: 'outbound/v1',
      skill_url: 'https://example.test/reporting',
    };
  }
  async register(_input: SessionRegister): Promise<SessionRegistration> {
    return { session_key: 'session', connection: { state: 'connected', offer_id: 'offer' } };
  }
  async connect(_input: SessionConnect) {
    return {};
  }
  async report(input: ReportSubmit) {
    this.reports.push(input);
    return receipt(input.intent_id);
  }
  async receipt(input: ReceiptGet) {
    return receipt(input.intent_id);
  }
  async question(input: QuestionOpen) {
    this.opened.resolve(input);
    return receipt(input.intent_id);
  }
  async cancelQuestion(input: QuestionCancel) {
    this.cancelled.push(input);
    return {};
  }
  async ack(input: EventAck) {
    this.acknowledgements.push(input);
    return {};
  }
}
describe('public provider wiring', () => {
  test('official ACP form reaches one core form and one native submission; replay never writes twice', async () => {
    await withOwnerTrace(async (observe) => {
      const a = new TransformStream<AnyMessage, AnyMessage>();
      const b = new TransformStream<AnyMessage, AnyMessage>();
      const server = agent({ name: 'fixture-agent' });
      const answers: CreateElicitationResponse[] = [];
      server.onRequest(methods.agent.initialize, () => ({
        protocolVersion: 1,
        agentCapabilities: {},
        agentInfo: { name: 'fixture-agent', version: '1' },
      }));
      server.onRequest(methods.agent.session.new, () => ({ sessionId: 'native' }));
      server.onRequest(methods.agent.session.prompt, async (context) => {
        answers.push(
          await context.client.request(methods.client.elicitation.create, {
            mode: 'form',
            sessionId: 'native',
            toolCallId: 'tool',
            message: 'Choose targets',
            requestedSchema: {
              properties: {
                title: { type: 'string' },
                targets: { type: 'array', minItems: 1, items: { type: 'string', enum: ['linux', 'darwin'] } },
              },
              required: ['title', 'targets'],
            },
          })
        );
        await context.client.notify(methods.client.session.update, {
          sessionId: 'native',
          update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'Completed.' } },
        });
        return { stopReason: 'end_turn' };
      });
      const serverConnection = server.connect({ readable: b.readable, writable: a.writable });
      const core = new RecordingCore();
      const mailbox = await FeedbackMailbox.create('generation', 'session');
      const provider = new ProviderSession(core, 'session', 'generation', observe, mailbox);
      const native = new AcpAgent({ readable: a.readable, writable: b.writable }, provider);
      provider.attach(native);
      try {
        await native.initialize('/workspace/project');
        await mailbox.bind(native.sessionId);
        const foreground = provider.handle({
          method: 'session.prompt',
          params: {
            event_id: 'prompt',
            session_key: 'session',
            generation: 'generation',
            request_id: 'turn',
            text: 'Task',
          },
        });
        const question = await core.opened.promise;
        expect(question.form?.fields.map((field) => field.type)).toEqual(['string', 'multiselect']);
        expect(question.form?.review).toBe(true);
        const answer = {
          method: 'question.answer' as const,
          params: {
            event_id: 'answer',
            session_key: 'session',
            generation: 'generation',
            request_id: question.request_id,
            option_id: 'submit',
            values: { f0: 'Result', f1: ['v0', 'v1'] },
          },
        };
        await provider.handle(answer);
        await foreground;
        await provider.handle(answer);
        expect(answers).toEqual([
          { action: 'accept', content: { title: 'Result', targets: ['linux', 'darwin'] } },
        ]);
        const states = core.acknowledgements
          .filter((item) => item.event_id === 'answer')
          .map((item) => item.state);
        expect(states).toContain('submitted');
        expect(states).toContain('uncertain');
        expect(states).not.toContain('accepted');
        expect(core.reports.length).toBeLessThanOrEqual(1);
      } finally {
        await provider.stop();
        serverConnection.close();
        await mailbox.close();
      }
    });
  });
  test('cancel reaches the owning prompt and only its cancelled result confirms cancellation', async () => {
    await withOwnerTrace(async (observe) => {
      const core = new RecordingCore();
      const mailbox = await FeedbackMailbox.create('generation', 'session');
      const completion = deferred<PromptResponse>();
      const started = deferred<void>();
      let cancelCalls = 0;
      const native: Agent = {
        sessionId: 'native',
        closed: Promise.resolve(),
        prompt: () => {
          started.resolve();
          return completion.promise;
        },
        cancel: async () => {
          cancelCalls++;
          completion.resolve({ stopReason: 'cancelled' });
        },
        close: async () => undefined,
      };
      const provider = new ProviderSession(core, 'session', 'generation', observe, mailbox);
      provider.attach(native);
      try {
        await mailbox.bind('native');
        const foreground = provider.handle({
          method: 'session.prompt',
          params: {
            event_id: 'prompt',
            session_key: 'session',
            generation: 'generation',
            request_id: 'turn',
            text: 'Task',
          },
        });
        await started.promise;
        const pendingPermission = provider.permission(
          {
            sessionId: 'native',
            toolCall: { toolCallId: 'tool', title: 'Write a file' },
            options: [{ optionId: 'allow', name: 'Allow once', kind: 'allow_once' }],
          },
          42,
          new AbortController().signal
        );
        const question = await core.opened.promise;
        await provider.handle({
          method: 'session.cancel',
          params: {
            event_id: 'cancel',
            session_key: 'session',
            generation: 'generation',
            request_id: question.request_id,
          },
        });
        expect(await pendingPermission).toEqual({ outcome: { outcome: 'cancelled' } });
        await foreground;
        expect(cancelCalls).toBe(1);
        expect(core.acknowledgements.find((item) => item.event_id === 'cancel')?.state).toBe('accepted');
      } finally {
        await provider.stop();
        await mailbox.close();
      }
    });
  });
});
