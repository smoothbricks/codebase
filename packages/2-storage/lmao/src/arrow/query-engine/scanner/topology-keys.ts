// Thread-ordinal tracking, span key formatting, and dense O(1)-indexed parent-span linking.
// Zero `node:*` imports.

import type { PairedSpan } from '../types.js';

/** Maximum `thread_id` ordinal that packs losslessly with a 32-bit `span_id` into a 53-bit safe IEEE-754 integer. */
export const MAX_FAST_THREAD_ID = 0x1f_ffff;
export const TWO_POW_32 = 4_294_967_296;
export const MAX_DENSE_THREAD_ORD = 64;
export const MAX_DENSE_SPAN_ID = 262_144;

export interface ThreadOrdTracker {
  readonly byId: Map<bigint, number>;
  lastTid: bigint;
  lastOrd: number;
  hasLast: boolean;
}

export function createThreadOrdTracker(): ThreadOrdTracker {
  return { byId: new Map(), lastTid: 0n, lastOrd: 0, hasLast: false };
}

export function resolveThreadOrd(tracker: ThreadOrdTracker, tid: bigint): number {
  if (tracker.hasLast && tracker.lastTid === tid) {
    return tracker.lastOrd;
  }
  let ord = tracker.byId.get(tid);
  if (ord === undefined) {
    const next = tracker.byId.size;
    if (next > MAX_FAST_THREAD_ID) {
      return -1;
    }
    ord = next;
    tracker.byId.set(tid, ord);
  }
  tracker.lastTid = tid;
  tracker.lastOrd = ord;
  tracker.hasLast = true;
  return ord;
}

export function makeRawSpanKey(threadId: bigint, spanId: number): string {
  return `${threadId.toString()}:${spanId}`;
}

export function makeTraceSpanKey(traceId: string, threadId: bigint, spanId: number): string {
  return `${traceId.length}:${traceId}:${threadId.toString()}:${spanId}`;
}

export function hasParentSpan(span: {
  readonly parentThreadId: bigint | null;
  readonly parentSpanId: number | null;
}): boolean {
  return span.parentSpanId !== null && span.parentSpanId !== 0 && span.parentThreadId !== null;
}

export function buildParentIndex(spans: readonly PairedSpan[]): Int32Array {
  const n = spans.length;
  const parentIdx = new Int32Array(n);
  parentIdx.fill(-1);
  if (n === 0) return parentIdx;
  const tracker = createThreadOrdTracker();
  const denseByThread: (number | undefined)[][] = [];
  let posByNum: Map<number, number> | null = null;
  let posByStr: Map<string, number> | null = null;

  for (let i = 0; i < n; i += 1) {
    const s = spans[i];
    if (s === undefined) continue;
    const ord = resolveThreadOrd(tracker, s.threadId);
    const sid = s.spanId >>> 0;
    if (ord >= 0 && ord < MAX_DENSE_THREAD_ORD && sid < MAX_DENSE_SPAN_ID) {
      let arr = denseByThread[ord];
      if (arr === undefined) {
        arr = [];
        denseByThread[ord] = arr;
      }
      arr[sid] = i;
    } else if (ord >= 0) {
      if (posByNum === null) posByNum = new Map();
      posByNum.set(ord * TWO_POW_32 + sid, i);
    } else {
      if (posByStr === null) posByStr = new Map();
      posByStr.set(makeTraceSpanKey(s.traceId, s.threadId, s.spanId), i);
    }
  }

  for (let i = 0; i < n; i += 1) {
    const s = spans[i];
    if (s === undefined || s.parentSpanId === null || s.parentSpanId === 0 || s.parentThreadId === null) continue;
    const ord = resolveThreadOrd(tracker, s.parentThreadId);
    const psid = s.parentSpanId >>> 0;
    let pPos: number | undefined;
    if (ord >= 0 && ord < MAX_DENSE_THREAD_ORD && psid < MAX_DENSE_SPAN_ID) {
      pPos = denseByThread[ord]?.[psid];
    } else if (ord >= 0 && posByNum !== null) {
      pPos = posByNum.get(ord * TWO_POW_32 + psid);
    } else if (posByStr !== null) {
      pPos = posByStr.get(makeTraceSpanKey(s.traceId, s.parentThreadId, s.parentSpanId));
    }
    if (pPos !== undefined && spans[pPos]?.traceId === s.traceId) {
      parentIdx[i] = pPos;
    }
  }
  return parentIdx;
}
