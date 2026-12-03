import { describe, expect, test } from 'bun:test';
import { finalText, feedbackText, reduceText, emptyText } from './decisions.js';

describe('semantic output', () => {
  test('keeps only the last assistant message, never tool or thought text', () => {
    let state = emptyText();
    state = reduceText(state, {
      sessionUpdate: 'agent_message_chunk',
      messageId: 'a',
      content: { type: 'text', text: 'working' },
    });
    state = reduceText(state, {
      sessionUpdate: 'agent_thought_chunk',
      content: { type: 'text', text: 'private thought' },
    });
    state = reduceText(state, {
      sessionUpdate: 'tool_call',
      toolCallId: 't',
      title: 'read',
      status: 'pending',
    });
    state = reduceText(state, {
      sessionUpdate: 'agent_message_chunk',
      messageId: 'b',
      content: { type: 'text', text: 'Done.' },
    });
    expect(finalText(state)).toBe('Done.');
  });
  test('bounds memory and does not emit a partial report as if complete', () => {
    const state = reduceText(emptyText(), {
      sessionUpdate: 'agent_message_chunk',
      content: { type: 'text', text: 'x'.repeat(70000) },
    });
    expect(state.text.length).toBeLessThanOrEqual(32768);
    expect(finalText(state)).toBeUndefined();
  });
  test('pressure suggestions require consent and retain their counts', () => {
    expect(
      feedbackText({
        event_id: 'e',
        session_key: 's',
        generation: 'g',
        window_seconds: 60,
        counts: {
          report: 2,
          milestone: 1,
          problem: 0,
          progress: 90,
          question: 1,
          rejected: 8,
          coalesced: 70,
        },
        pressure: 'limited',
        policy_version: 'v1',
        skill_url: 'https://example.test/reporting',
        suggested_policy: { progress_interval_seconds: 120, allowed_kinds: ['report', 'problem'] },
        requires_user_confirmation: true,
      })
    ).toContain('90');
  });
});
