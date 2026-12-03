import type { JsonRpcId } from '@agentclientprotocol/sdk';
import type { EventAck } from './protocol.js';

type Pending = { eventId: string; nativeId: JsonRpcId; sent: boolean };
/** Durable submitted/uncertain states live in tg-cli. This map only correlates the live native request. */
export class ReceiptTracker {
  private readonly pending = new Map<string, Pending>();
  constructor(private readonly limit = 64) {}
  record(pending: Omit<Pending, 'sent'>): boolean {
    if (this.pending.has(pending.eventId) || this.pending.size >= this.limit) return false;
    this.pending.set(pending.eventId, { ...pending, sent: false });
    return true;
  }
  sent(nativeId: JsonRpcId): string[] {
    const changed: string[] = [];
    for (const item of this.pending.values()) {
      if (item.nativeId === nativeId && !item.sent) {
        item.sent = true;
        changed.push(item.eventId);
      }
    }
    return changed;
  }
  finish(): { eventId: string; state: EventAck['state']; reason: string }[] {
    const unresolved = [...this.pending.values()].map((item) => ({
      eventId: item.eventId,
      state: 'uncertain' as const,
      reason: item.sent ? 'native_consumption_not_confirmed' : 'native_submission_not_confirmed',
    }));
    this.pending.clear();
    return unresolved;
  }
}
