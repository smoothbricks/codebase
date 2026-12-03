import { describe, expect, test } from 'bun:test';
import { FeedbackMailbox, feedbackHook } from './feedback.js';
import type { PolicyFeedback } from './protocol.js';

function feedback(eventId: string): PolicyFeedback {
  return {
    event_id: eventId,
    session_key: 'session',
    generation: 'generation',
    window_seconds: 60,
    counts: { report: 1, milestone: 0, problem: 0, progress: 40, question: 1, rejected: 4, coalesced: 30 },
    pressure: 'limited',
    policy_version: 'outbound/v1',
    skill_url: 'https://example.test/reporting',
    suggested_policy: { progress_interval_seconds: 120, allowed_kinds: ['report', 'problem'] },
    requires_user_confirmation: true,
  };
}
describe('native feedback context', () => {
  test('injects once into the exact native invocation, without launching a model run', async () => {
    const mailbox = await FeedbackMailbox.create('generation', 'session');
    try {
      await mailbox.bind('native');
      const env = {
        TG_AGY_OWNED: '1',
        TG_SESSION: 'session',
        TG_AGY_GENERATION: 'generation',
        TG_AGY_FEEDBACK_DIR: mailbox.directory,
      };
      await mailbox.stage(feedback('e1'));
      expect(
        await feedbackHook(
          JSON.stringify({ hookEventName: 'PreInvocation', conversationId: 'other', invocationNum: 3 }),
          env
        )
      ).toEqual({});
      const before = JSON.stringify({
        hookEventName: 'PreInvocation',
        conversationId: 'native',
        invocationNum: 3,
      });
      const injected = await feedbackHook(before, env);
      expect(JSON.stringify(injected)).toContain('40');
      expect(JSON.stringify(injected)).toContain('Agree changes with the user');
      expect(await feedbackHook(before, env)).toEqual({});
      await feedbackHook(
        JSON.stringify({ hookEventName: 'PostInvocation', conversationId: 'native', invocationNum: 4 }),
        env
      );
      expect(await mailbox.receipt()).toBeUndefined();
      await feedbackHook(
        JSON.stringify({ hookEventName: 'PostInvocation', conversationId: 'native', invocationNum: 3 }),
        env
      );
      expect(await mailbox.receipt()).toBe('e1');
      await mailbox.acknowledge('e1');
      expect(await mailbox.receipt()).toBeUndefined();
    } finally {
      await mailbox.close();
    }
  });
  test('coalesces pending recommendations but retains the claimed invocation', async () => {
    const mailbox = await FeedbackMailbox.create('generation', 'session');
    try {
      await mailbox.bind('native');
      expect(await mailbox.stage(feedback('e1'))).toBeUndefined();
      expect(await mailbox.stage(feedback('e2'))).toBe('e1');
      expect(await mailbox.stage(feedback('e2'))).toBeUndefined();
    } finally {
      await mailbox.close();
    }
  });
});
