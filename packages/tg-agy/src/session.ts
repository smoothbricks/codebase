import { randomUUID } from 'node:crypto';
import {
  CreateElicitationRequest,
  type CreateElicitationResponse,
  type JsonRpcId,
  type PromptResponse,
  type RequestPermissionRequest,
  type RequestPermissionResponse,
  type SessionNotification,
} from '@agentclientprotocol/sdk';
import type { Agent, AgentCallbacks } from './agent.js';
import type { CoreEvent } from './bridge.js';
import type {
  Core,
  EventAck,
  PolicyFeedback,
  QuestionAnswer,
  QuestionOpen,
  SessionCancel,
  SessionPrompt,
} from './protocol.js';
import { compileForm, type Decision, type FormValue } from './forms.js';
import { emptyText, finalText, reduceText, type TextState } from './decisions.js';
import { ReceiptTracker } from './receipts.js';
import { ProviderError } from './errors.js';
import type { FeedbackMailbox } from './feedback.js';
import { questionAdmitted, receiptDiagnostic, scopedId, transportDiagnostic } from './delivery.js';

type NativeAnswer = { permission: RequestPermissionResponse } | { elicitation: CreateElicitationResponse };
type PendingQuestion = {
  nativeId: JsonRpcId;
  toolId?: string;
  requestId: string;
  resolve(answer: NativeAnswer): void;
  cancel(): NativeAnswer;
  decode(answer: QuestionAnswer): Decision<{ response: NativeAnswer }>;
  cleanup(): void;
};
type Turn = { requestId: string; completion: Promise<PromptResponse>; text: TextState };
export type Observe = <T>(name: string, operation: () => Promise<T>) => Promise<T>;
export class ProviderSession implements AgentCallbacks {
  private agent?: Agent;
  private active?: Turn;
  private readonly questions = new Map<string, PendingQuestion>();
  private readonly receipts = new ReceiptTracker();
  private readonly acknowledged = new Map<string, EventAck>();
  private readonly ackWork = new Map<string, Promise<void>>();
  private readonly answeredOrigins = new Map<string, string>();
  private stopped = false;
  private feedbackWork: Promise<void> = Promise.resolve();
  constructor(
    private readonly core: Core,
    readonly sessionKey: string,
    readonly generation: string,
    private readonly observe: Observe,
    private readonly mailbox: FeedbackMailbox,
    private readonly skillUrl: string,
    private readonly sendFinalReport = true,
    private readonly warn: (message: string) => void = (message) => {
      process.stderr.write('tg-agy: ' + message + '\n');
    }
  ) {}
  attach(agent: Agent): void {
    this.agent = agent;
  }
  private id(prefix: string, ...identity: (string | number)[]): string {
    return scopedId(prefix, this.sessionKey, this.generation, ...identity);
  }
  private ack(eventId: string, state: EventAck['state'], reason?: string): Promise<void> {
    const previousWork = this.ackWork.get(eventId) ?? Promise.resolve();
    const work = previousWork.catch(() => undefined).then(async () => {
      const previous = this.acknowledged.get(eventId);
      if (previous?.state === 'accepted' || previous?.state === 'rejected' || previous?.state === 'uncertain')
        return;
      const ack: EventAck = {
        event_id: eventId,
        session_key: this.sessionKey,
        generation: this.generation,
        state,
        ...(reason ? { reason } : {}),
      };
      // Preserve the proven native outcome even if the core loses this ACK.
      // A replay resends that outcome; it must not run the native prompt again.
      this.acknowledged.set(eventId, ack);
      if (this.acknowledged.size > 256) this.acknowledged.delete(this.acknowledged.keys().next().value ?? '');
      await this.observe('core.ack', () => this.core.ack(ack));
    });
    this.ackWork.set(eventId, work);
    void work.then(
      () => {
        if (this.ackWork.get(eventId) === work) this.ackWork.delete(eventId);
      },
      () => {
        if (this.ackWork.get(eventId) === work) this.ackWork.delete(eventId);
      }
    );
    return work;
  }
  async handle(event: CoreEvent): Promise<void> {
    if (event.params.session_key !== this.sessionKey || event.params.generation !== this.generation) return;
    const previous = this.acknowledged.get(event.params.event_id);
    if (previous) {
      await this.core.ack(previous);
      return;
    }
    if (this.stopped) {
      await this.ack(event.params.event_id, 'rejected', 'provider_stopped');
      return;
    }
    switch (event.method) {
      case 'session.prompt':
        await this.prompt(event.params);
        return;
      case 'session.cancel':
        await this.cancel(event.params);
        return;
      case 'question.answer':
        await this.answer(event.params);
        return;
      case 'policy.feedback':
        await this.flushFeedback(event.params);
        return;
    }
  }
  private async prompt(event: SessionPrompt): Promise<void> {
    if (!this.agent || this.active) {
      await this.ack(event.event_id, 'rejected', 'provider_busy_or_not_ready');
      return;
    }
    try {
      try {
        await this.turn(event.request_id, event.text);
      } catch {
        await this.ack(event.event_id, 'uncertain', 'native_prompt_completion_unconfirmed');
        return;
      }
      // A later core acknowledgement failure does not change the native outcome.
      await this.ack(event.event_id, 'accepted', 'native_prompt_completed');
    } finally {
      await this.flushFeedback();
    }
  }
  async localPrompt(text: string): Promise<void> {
    if (!this.agent || this.active)
      throw new ProviderError('busy', 'The owned Agy session is not ready for a prompt');
    await this.turn(this.id('local', randomUUID()), text);
    await this.flushFeedback();
  }
  private async turn(requestId: string, text: string): Promise<PromptResponse> {
    const agent = this.agent;
    if (!agent || this.active)
      throw new ProviderError('busy', 'The owned Agy session already has a foreground prompt');
    const completion = this.observe('native.prompt', () => agent.prompt(text));
    const turn: Turn = { requestId, completion, text: emptyText() };
    this.active = turn;
    try {
      const result = await completion;
      if (this.sendFinalReport && result.stopReason === 'end_turn') {
        const text = finalText(turn.text);
        if (text) await this.submitFinal(requestId, text);
      }
      return result;
    } finally {
      this.active = undefined;
      this.answeredOrigins.clear();
      // A completed prompt is not proof that a late form response was consumed.
      for (const unresolved of this.receipts.finish())
        await this.ack(unresolved.eventId, unresolved.state, unresolved.reason).catch((error) => {
          this.warn(transportDiagnostic('Answer acknowledgement', unresolved.eventId, error, this.skillUrl));
        });
      for (const question of [...this.questions.values()])
        await this.retireQuestion(question, 'native_turn_ended');
    }
  }
  private async submitFinal(requestId: string, text: string): Promise<void> {
    const intentId = this.id('final', requestId);
    try {
      const receipt = await this.observe('core.report', () => this.core.report({
        intent_id: intentId,
        session_key: this.sessionKey,
        kind: 'report',
        text,
        format: 'plain',
      }));
      const diagnostic = receiptDiagnostic('Final report', receipt);
      if (diagnostic) this.warn(diagnostic);
    } catch (error) {
      // The native prompt has completed. Delivery uncertainty must not replay it.
      this.warn(transportDiagnostic('Final report', intentId, error, this.skillUrl));
    }
  }
  private flushFeedback(feedback?: PolicyFeedback): Promise<void> {
    const work = this.feedbackWork.then(async () => {
      if (feedback) {
        const superseded = await this.observe('native.feedback.stage', () => this.mailbox.stage(feedback));
        if (superseded) await this.ack(superseded, 'rejected', 'superseded_feedback');
      }
      const eventId = await this.observe('native.feedback.receipt', () => this.mailbox.receipt());
      if (!eventId) return;
      await this.ack(eventId, 'accepted', 'native_feedback_invocation_completed');
      await this.mailbox.acknowledge(eventId);
    });
    this.feedbackWork = work;
    return work;
  }
  private async cancel(event: SessionCancel): Promise<void> {
    const turn = this.active;
    const question = this.questions.get(event.request_id);
    if (
      !this.agent ||
      !turn ||
      (!question &&
        turn.requestId !== event.request_id &&
        this.answeredOrigins.get(event.request_id) !== turn.requestId)
    ) {
      await this.ack(event.event_id, 'rejected', 'native_request_not_active');
      return;
    }
    if (question) {
      question.cleanup();
      question.resolve(question.cancel());
      this.questions.delete(event.request_id);
    }
    await this.agent.cancel();
    try {
      const result = await turn.completion;
      await this.ack(
        event.event_id,
        result.stopReason === 'cancelled' ? 'accepted' : 'uncertain',
        result.stopReason === 'cancelled' ? 'native_prompt_cancelled' : 'native_cancellation_not_confirmed'
      );
    } catch {
      await this.ack(event.event_id, 'uncertain', 'native_cancellation_not_confirmed');
    }
  }
  private async answer(event: QuestionAnswer): Promise<void> {
    const pending = this.questions.get(event.request_id);
    if (!pending) {
      await this.ack(event.event_id, 'rejected', 'native_question_no_longer_pending');
      return;
    }
    const decoded = pending.decode(event);
    if (!decoded.ok) {
      await this.ack(event.event_id, 'rejected', decoded.reason.slice(0, 200));
      return;
    }
    if (!this.receipts.record({ eventId: event.event_id, nativeId: pending.nativeId })) {
      await this.ack(event.event_id, 'rejected', 'native_receipt_capacity');
      return;
    }
    if (this.active) this.answeredOrigins.set(event.request_id, this.active.requestId);
    pending.cleanup();
    this.questions.delete(event.request_id);
    pending.resolve(decoded.value.response);
  }
  async responseSent(requestId: JsonRpcId): Promise<void> {
    for (const eventId of this.receipts.sent(requestId))
      await this.ack(eventId, 'submitted', 'native_response_written_consumption_unconfirmed');
  }
  async update(event: SessionNotification): Promise<void> {
    if (!this.agent || event.sessionId !== this.agent.sessionId) return;
    if (this.active) this.active.text = reduceText(this.active.text, event.update);
  }
  async permission(
    params: RequestPermissionRequest,
    nativeId: JsonRpcId,
    signal: AbortSignal
  ): Promise<RequestPermissionResponse> {
    if (
      !this.agent ||
      !this.active ||
      params.sessionId !== this.agent.sessionId ||
      params.options.length < 1 ||
      params.options.length > 20
    ) {
      return { outcome: { outcome: 'cancelled' } };
    }
    const options = params.options.map((option, index) => ({
      id: 'p' + index,
      label: option.name.slice(0, 100),
      nativeId: option.optionId,
    }));
    const requestId = this.id('permission', this.active.requestId, typeof nativeId, nativeId);
    const response = await this.ask(
      {
        nativeId,
        toolId: params.toolCall.toolCallId,
        requestId,
        cancel: () => ({ permission: { outcome: { outcome: 'cancelled' } } }),
        decode: (answer) => {
          const selected = options.find((option) => option.id === answer.option_id);
          return selected
            ? {
                ok: true,
                value: {
                  response: { permission: { outcome: { outcome: 'selected', optionId: selected.nativeId } } },
                },
              }
            : { ok: false, reason: 'Select a native permission option.' };
        },
      },
      {
        text: ('Agy permission: ' + (params.toolCall.title ?? 'Tool operation')).slice(0, 4096),
        options: options.map(({ id, label }) => ({ id, label })),
      },
      signal
    );
    return 'permission' in response ? response.permission : { outcome: { outcome: 'cancelled' } };
  }
  async elicitation(
    params: CreateElicitationRequest,
    nativeId: JsonRpcId,
    signal: AbortSignal
  ): Promise<CreateElicitationResponse> {
    if (
      !CreateElicitationRequest.isForm(params) ||
      !('sessionId' in params) ||
      !this.agent ||
      !this.active ||
      params.sessionId !== this.agent.sessionId
    )
      return { action: 'decline' };
    const prepared = compileForm(params.requestedSchema);
    if (!prepared.ok || params.message.length > 4096) return { action: 'decline' };
    const requestId = this.id('form', this.active.requestId, typeof nativeId, nativeId);
    const response = await this.ask(
      {
        nativeId,
        toolId: params.toolCallId ?? undefined,
        requestId,
        cancel: () => ({ elicitation: { action: 'cancel' } }),
        decode: (answer) => {
          if (answer.option_id === 'decline')
            return { ok: true, value: { response: { elicitation: { action: 'decline' } } } };
          if (answer.option_id !== 'submit') return { ok: false, reason: 'Review and submit the form.' };
          const values = prepared.value.decode(answer.values ?? {});
          if (!values.ok) return values;
          const content: Record<string, FormValue> = values.value;
          return { ok: true, value: { response: { elicitation: { action: 'accept', content } } } };
        },
      },
      {
        text: params.message,
        options: prepared.value.form
          ? []
          : [
              { id: 'submit', label: 'Submit empty form' },
              { id: 'decline', label: 'Decline' },
            ],
        ...(prepared.value.form ? { form: prepared.value.form } : {}),
      },
      signal
    );
    return 'elicitation' in response ? response.elicitation : { action: 'cancel' };
  }
  private async ask(
    input: Omit<PendingQuestion, 'resolve' | 'cleanup'>,
    question: Pick<QuestionOpen, 'text' | 'options' | 'form'>,
    signal: AbortSignal
  ): Promise<NativeAnswer> {
    if (this.questions.size >= 8 || signal.aborted) return input.cancel();
    let cancelled = false;
    let resolveAnswer: (answer: NativeAnswer) => void = () => undefined;
    const response = new Promise<NativeAnswer>((resolve) => {
      resolveAnswer = resolve;
    });
    const abort = () => {
      const pending = this.questions.get(input.requestId);
      if (!pending) return;
      void this.retireQuestion(pending, 'native_request_cancelled');
    };
    const pending: PendingQuestion = {
      ...input,
      cancel: () => {
        cancelled = true;
        return input.cancel();
      },
      resolve: resolveAnswer,
      cleanup: () => signal.removeEventListener('abort', abort),
    };
    this.questions.set(input.requestId, pending);
    signal.addEventListener('abort', abort, { once: true });
    try {
      const receipt = await this.observe('core.question', () => this.core.question({
        intent_id: this.id('question', input.requestId),
        session_key: this.sessionKey,
        request_id: input.requestId,
        ...(input.toolId ? { tool_call_id: this.id('tool', input.toolId) } : {}),
        ...question,
      }));
      const diagnostic = receiptDiagnostic('Question', receipt);
      if (diagnostic) this.warn(diagnostic);
      if (cancelled || signal.aborted || this.stopped || !questionAdmitted(receipt)) {
        await this.retireQuestion(pending, 'native_question_not_waiting');
        return input.cancel();
      }
      return await response;
    } catch (error) {
      this.warn(transportDiagnostic('Question', this.id('question', input.requestId), error, this.skillUrl));
      await this.retireQuestion(pending, 'native_question_open_unconfirmed');
      return input.cancel();
    }
  }
  private async retireQuestion(pending: PendingQuestion, reason: string): Promise<void> {
    pending.cleanup();
    if (this.questions.get(pending.requestId) === pending) this.questions.delete(pending.requestId);
    pending.resolve(pending.cancel());
    try {
      await this.observe('core.question.cancel', () => this.core.cancelQuestion({
        session_key: this.sessionKey,
        request_id: pending.requestId,
        reason,
      }));
    } catch (error) {
      // Cancelling core lifecycle state does not undo an ambiguous Telegram HTTP send.
      this.warn(transportDiagnostic(
        'Question cancellation', this.id('question', pending.requestId), error, this.skillUrl
      ));
    }
  }
  async stop(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    await this.flushFeedback().catch(() => undefined);
    await Promise.all([...this.questions.values()].map((pending) =>
      this.retireQuestion(pending, 'provider_stopped')
    ));
    for (const unresolved of this.receipts.finish())
      await this.ack(unresolved.eventId, unresolved.state, unresolved.reason).catch(() => undefined);
    await this.agent?.close();
  }
}
