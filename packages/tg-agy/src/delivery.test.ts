import { describe, expect, test } from 'bun:test';
import { questionAdmitted, receiptDiagnostic, scopedId } from './delivery.js';
import type { Receipt } from './protocol.js';

const base = {
  intent_id: 'question:fixture',
  retry_retained: false,
  policy_version: 'outbound/v1',
  skill_url: 'https://example.test/reporting',
} satisfies Omit<Receipt, 'state'>;

describe('delivery decisions', () => {
  test('native identities are stable in one scope and isolated across sessions and generations', () => {
    const id = scopedId('question', 'session-a', 'generation-a', 'turn', 'number', 42);
    expect(scopedId('question', 'session-a', 'generation-a', 'turn', 'number', 42)).toBe(id);
    expect(scopedId('question', 'session-b', 'generation-a', 'turn', 'number', 42)).not.toBe(id);
    expect(scopedId('question', 'session-a', 'generation-b', 'turn', 'number', 42)).not.toBe(id);
    expect(scopedId('question', 'session-a', 'generation-a', 'other-turn', 'number', 42)).not.toBe(id);
    expect(scopedId('question', 'session-a', 'generation-a', 'turn', 'string', '42')).not.toBe(id);
    expect(scopedId('final', 'session-a', 'generation-a', 'turn', 'number', 42)).not.toBe(id);
  });
  test.each([
    { state: 'delivered', retry_retained: false, waits: true },
    { state: 'queued', retry_retained: true, waits: true },
    { state: 'deferred', retry_retained: true, waits: true },
    { state: 'queued', retry_retained: false, waits: false },
    { state: 'deferred', retry_retained: false, waits: false },
    { state: 'coalesced', retry_retained: false, waits: false },
    { state: 'blocked', retry_retained: false, waits: false },
    { state: 'rejected', retry_retained: false, waits: false },
    { state: 'failed', retry_retained: false, waits: false },
    { state: 'uncertain', retry_retained: false, waits: false },
  ] satisfies (Pick<Receipt, 'state' | 'retry_retained'> & { waits: boolean })[])(
    'question admission follows receipt state $state, retained $retry_retained',
    ({ state, retry_retained, waits }) => {
      expect(questionAdmitted({ ...base, state, retry_retained })).toBe(waits);
    }
  );
  test('diagnostics distinguish retention, refusal, uncertainty and replacement without claiming delivery', () => {
    expect(receiptDiagnostic('Final report', { ...base, state: 'delivered' })).toBeUndefined();
    expect(receiptDiagnostic('Final report', { ...base, state: 'deferred', retry_retained: true }))
      .toContain('retained the retry');
    expect(receiptDiagnostic('Question', { ...base, state: 'deferred' }))
      .toContain('native question is cancelled');
    expect(receiptDiagnostic('Final report', { ...base, state: 'uncertain' }))
      .toContain('Delivery is unconfirmed');
    expect(receiptDiagnostic('Final report', { ...base, state: 'coalesced', coalesced_by: 'replacement' }))
      .toContain('Superseded by replacement');
    expect(receiptDiagnostic('Final report', { ...base, state: 'rejected' }))
      .toContain(base.skill_url);
  });
});
