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
  constructor(private readonly outcomes: {
    report?: (input: ReportSubmit) => Promise<Receipt>;
    question?: (input: QuestionOpen) => Promise<Receipt>;
    cancel?: (input: QuestionCancel) => Promise<unknown>;
    ack?: (input: EventAck) => Promise<unknown>;
  } = {}) {}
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
    return this.outcomes.report ? this.outcomes.report(input) : receipt(input.intent_id);
  }
  async receipt(input: ReceiptGet) {
    return receipt(input.intent_id);
  }
  async question(input: QuestionOpen) {
    this.opened.resolve(input);
    return this.outcomes.question ? this.outcomes.question(input) : receipt(input.intent_id);
  }
  async cancelQuestion(input: QuestionCancel) {
    this.cancelled.push(input);
    return this.outcomes.cancel ? this.outcomes.cancel(input) : {};
  }
  async ack(input: EventAck) {
    this.acknowledgements.push(input);
    return this.outcomes.ack ? this.outcomes.ack(input) : {};
  }
}
function completedAgent(provider: ProviderSession, onPrompt: () => void = () => undefined): Agent {
  return {
    sessionId: 'native',
    closed: Promise.resolve(),
    prompt: async () => {
      onPrompt();
      await Promise.resolve();
      await provider.update({
        sessionId: 'native',
        update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'Completed.' } },
      });
      return { stopReason: 'end_turn' };
    },
    cancel: async () => undefined,
    close: async () => undefined,
  };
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
      const provider = new ProviderSession(core, 'session', 'generation', observe, mailbox, 'https://example.test/reporting');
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
      const provider = new ProviderSession(core, 'session', 'generation', observe, mailbox, 'https://example.test/reporting');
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

  test.each([
    { name: 'unretained deferral', state: 'deferred', retry_retained: false, expected: 'retained no retry' },
    { name: 'retained deferral', state: 'deferred', retry_retained: true, expected: 'retained the retry' },
    { name: 'refusal', state: 'rejected', retry_retained: false, expected: 'retained no retry' },
    { name: 'uncertainty', state: 'uncertain', retry_retained: false, expected: 'Delivery is unconfirmed' },
  ] satisfies { name: string; state: Receipt['state']; retry_retained: boolean; expected: string }[])(
    'native completion is preserved when its final report has $name',
    async ({ state, retry_retained, expected }) => {
      await withOwnerTrace(async (observe) => {
        const core = new RecordingCore({
          report: async (input) => ({ ...receipt(input.intent_id), state, retry_retained }),
        });
        const mailbox = await FeedbackMailbox.create('generation', 'session');
        const diagnostics: string[] = [];
        const provider = new ProviderSession(
          core, 'session', 'generation', observe, mailbox, 'https://example.test/reporting',
          true, (message) => diagnostics.push(message)
        );
        let prompts = 0;
        provider.attach(completedAgent(provider, () => { prompts++; }));
        try {
          await mailbox.bind('native');
          await provider.handle({
            method: 'session.prompt',
            params: { event_id: 'prompt', session_key: 'session', generation: 'generation', request_id: 'turn', text: 'Task' },
          });
          expect(prompts).toBe(1);
          expect(core.reports).toHaveLength(1);
          expect(core.acknowledgements.find((item) => item.event_id === 'prompt')?.state).toBe('accepted');
          expect(diagnostics.join('\n')).toContain(expected);
          expect(diagnostics.join('\n')).toContain('https://example.test/reporting');
        } finally {
          await provider.stop();
          await mailbox.close();
        }
      });
    }
  );
  test('a lost final-report acknowledgement never changes or replays native completion', async () => {
    await withOwnerTrace(async (observe) => {
      const core = new RecordingCore({
        report: async () => { throw new Error('fixture transport disconnected'); },
      });
      const mailbox = await FeedbackMailbox.create('generation', 'session');
      const diagnostics: string[] = [];
      const provider = new ProviderSession(
        core, 'session', 'generation', observe, mailbox, 'https://example.test/reporting',
        true, (message) => diagnostics.push(message)
      );
      let prompts = 0;
      provider.attach(completedAgent(provider, () => { prompts++; }));
      try {
        await mailbox.bind('native');
        await provider.handle({
          method: 'session.prompt',
          params: { event_id: 'prompt', session_key: 'session', generation: 'generation', request_id: 'turn', text: 'Task' },
        });
        expect(prompts).toBe(1);
        expect(core.reports).toHaveLength(1);
        expect(core.acknowledgements.find((item) => item.event_id === 'prompt')?.state).toBe('accepted');
        expect(diagnostics.join('\n')).toContain('core outcome is unconfirmed');
        expect(diagnostics.join('\n')).toContain('https://example.test/reporting');
      } finally {
        await provider.stop();
        await mailbox.close();
      }
    });
  });
  test('repeating an explicit local task creates distinct outbound intents', async () => {
    await withOwnerTrace(async (observe) => {
      const core = new RecordingCore();
      const mailbox = await FeedbackMailbox.create('generation', 'session');
      const provider = new ProviderSession(
        core, 'session', 'generation', observe, mailbox, 'https://example.test/reporting'
      );
      let prompts = 0;
      provider.attach(completedAgent(provider, () => { prompts++; }));
      try {
        await mailbox.bind('native');
        await provider.localPrompt('Repeat this task');
        await provider.localPrompt('Repeat this task');
        expect(prompts).toBe(2);
        expect(core.reports).toHaveLength(2);
        expect(core.reports[0]?.intent_id).not.toBe(core.reports[1]?.intent_id);
      } finally {
        await provider.stop();
        await mailbox.close();
      }
    });
  });
  test.each(['unretained', 'uncertain', 'lost-open-ack', 'lost-retirement-ack'] as const)(
    'a question with %s delivery retires its exact core request and returns native cancellation',
    async (outcome) => {
      await withOwnerTrace(async (observe) => {
        const core = new RecordingCore({
          question: async (input) => {
            if (outcome === 'lost-open-ack') throw new Error('fixture open acknowledgement lost');
            return { ...receipt(input.intent_id), state: outcome === 'unretained' ? 'deferred' : 'uncertain' };
          },
          cancel: async () => {
            if (outcome === 'lost-retirement-ack') throw new Error('fixture retirement acknowledgement lost');
            return {};
          },
        });
        const mailbox = await FeedbackMailbox.create('generation', 'session');
        const completion = deferred<PromptResponse>();
        const started = deferred<void>();
        const diagnostics: string[] = [];
        const provider = new ProviderSession(
          core, 'session', 'generation', observe, mailbox, 'https://example.test/reporting',
          true, (message) => diagnostics.push(message)
        );
        provider.attach({
          sessionId: 'native',
          closed: Promise.resolve(),
          prompt: () => { started.resolve(); return completion.promise; },
          cancel: async () => undefined,
          close: async () => { completion.resolve({ stopReason: 'cancelled' }); },
        });
        let foreground: Promise<void> | undefined;
        try {
          await mailbox.bind('native');
          foreground = provider.handle({
            method: 'session.prompt',
            params: { event_id: 'prompt', session_key: 'session', generation: 'generation', request_id: 'turn', text: 'Task' },
          });
          await started.promise;
          const answer = await provider.permission({
            sessionId: 'native',
            toolCall: { toolCallId: 'tool', title: 'Write a file' },
            options: [{ optionId: 'allow', name: 'Allow once', kind: 'allow_once' }],
          }, 42, new AbortController().signal);
          const opened = await core.opened.promise;
          expect(answer).toEqual({ outcome: { outcome: 'cancelled' } });
          expect(core.cancelled).toHaveLength(1);
          expect(core.cancelled[0]?.session_key).toBe(opened.session_key);
          expect(core.cancelled[0]?.request_id).toBe(opened.request_id);
          expect(diagnostics.join('\n')).toContain('https://example.test/reporting');
          if (outcome === 'lost-retirement-ack') {
            expect(diagnostics.join('\n')).toContain('Question cancellation');
            expect(diagnostics.join('\n')).toContain('core outcome is unconfirmed');
          }
          completion.resolve({ stopReason: 'end_turn' });
          await foreground;
        } finally {
          completion.resolve({ stopReason: 'cancelled' });
          await foreground;
          await provider.stop();
          await mailbox.close();
        }
      });
    }
  );

  test('a lost native-completion ACK replays only that ACK, never the prompt', async () => {
    await withOwnerTrace(async (observe) => {
      let firstAck = true;
      const core = new RecordingCore({
        ack: async () => {
          if (firstAck) { firstAck = false; throw new Error('fixture completion ACK lost'); }
          return {};
        },
      });
      const mailbox = await FeedbackMailbox.create('generation', 'session');
      const provider = new ProviderSession(
        core, 'session', 'generation', observe, mailbox, 'https://example.test/reporting'
      );
      let prompts = 0;
      provider.attach(completedAgent(provider, () => { prompts++; }));
      const event = {
        method: 'session.prompt' as const,
        params: { event_id: 'prompt', session_key: 'session', generation: 'generation', request_id: 'turn', text: 'Task' },
      };
      try {
        await mailbox.bind('native');
        await expect(provider.handle(event)).rejects.toBeDefined();
        await provider.handle(event);
        expect(prompts).toBe(1);
        expect(core.reports).toHaveLength(1);
        expect(core.acknowledgements.map((item) => item.state)).toEqual(['accepted', 'accepted']);
      } finally {
        await provider.stop();
        await mailbox.close();
      }
    });
  });
});
