import { describe, expect, test } from 'bun:test';
import { ReceiptTracker } from './receipts.js';

describe('native answer submission', () => {
  test('records submission once and never equates a completed turn with consumption', () => {
    const tracker = new ReceiptTracker();
    tracker.record({ eventId: 'e', nativeId: 7 });
    expect(tracker.sent(8)).toEqual([]);
    expect(tracker.sent(7)).toEqual(['e']);
    expect(tracker.sent(7)).toEqual([]);
    expect(tracker.finish()).toEqual([
      { eventId: 'e', state: 'uncertain', reason: 'native_consumption_not_confirmed' },
    ]);
    expect(tracker.finish()).toEqual([]);
  });
  test('bounds pending correlations and reports an unconfirmed write honestly', () => {
    const tracker = new ReceiptTracker(1);
    expect(tracker.record({ eventId: 'e', nativeId: 1 })).toBe(true);
    expect(tracker.record({ eventId: 'other', nativeId: 2 })).toBe(false);
    expect(tracker.finish()[0]).toEqual({
      eventId: 'e',
      state: 'uncertain',
      reason: 'native_submission_not_confirmed',
    });
  });
});
