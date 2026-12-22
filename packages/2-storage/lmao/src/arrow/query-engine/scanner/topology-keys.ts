// Thread-ordinal tracking, span key formatting, and dense O(1)-indexed parent/child span linking.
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

export interface ChildLinkForest {
  readonly firstChild: Int32Array;
  readonly nextSibling: Int32Array;
}

/** Build zero-object-allocation CSR/sibling links preserving ascending index order for every parent's children. */
export function buildChildLinks(parentIdx: Int32Array): ChildLinkForest {
  const n = parentIdx.length;
  const firstChild = new Int32Array(n);
  const lastChild = new Int32Array(n);
  const nextSibling = new Int32Array(n);
  firstChild.fill(-1);
  lastChild.fill(-1);
  nextSibling.fill(-1);
  for (let i = 0; i < n; i += 1) {
    const p = parentIdx[i] ?? -1;
    if (p >= 0) {
      const prev = lastChild[p] ?? -1;
      if (prev < 0) {
        firstChild[p] = i;
      } else {
        nextSibling[prev] = i;
      }
      lastChild[p] = i;
    }
  }
  return { firstChild, nextSibling };
}

export function buildParentIndex(spans: readonly PairedSpan[]): Int32Array {
  const n = spans.length;
  const parentIdx = new Int32Array(n);
  parentIdx.fill(-1);
  if (n === 0) return parentIdx;

  const tracker = createThreadOrdTracker();
  const spanOrds = new Int32Array(n);
  const maxSidByOrd = new Int32Array(MAX_DENSE_THREAD_ORD);
  maxSidByOrd.fill(-1);

  const firstTraceId = spans[0]?.traceId ?? '';
  let singleTrace = true;

  for (let i = 0; i < n; i += 1) {
    const s = spans[i];
    if (s === undefined) {
      spanOrds[i] = -1;
      continue;
    }
    if (singleTrace && s.traceId !== firstTraceId) {
      singleTrace = false;
    }
    const ord = resolveThreadOrd(tracker, s.threadId);
    spanOrds[i] = ord;
    const sid = s.spanId >>> 0;
    if (ord >= 0 && ord < MAX_DENSE_THREAD_ORD && sid < MAX_DENSE_SPAN_ID) {
      if (sid > (maxSidByOrd[ord] ?? -1)) {
        maxSidByOrd[ord] = sid;
      }
    }
  }

  const denseByThread: (Int32Array | undefined)[] = Array.from({
    length: Math.min(tracker.byId.size, MAX_DENSE_THREAD_ORD),
  });
  for (let ord = 0; ord < denseByThread.length; ord += 1) {
    const maxSid = maxSidByOrd[ord] ?? -1;
    if (maxSid >= 0) {
      const slab = new Int32Array(maxSid + 1);
      slab.fill(-1);
      denseByThread[ord] = slab;
    }
  }

  let posByNum: Map<number, number> | null = null;
  let posByStr: Map<string, number> | null = null;

  for (let i = 0; i < n; i += 1) {
    const s = spans[i];
    if (s === undefined) continue;
    const ord = spanOrds[i] ?? -1;
    const sid = s.spanId >>> 0;
    const slab = ord >= 0 && ord < MAX_DENSE_THREAD_ORD ? denseByThread[ord] : undefined;
    if (slab !== undefined && sid < slab.length) {
      const existing = slab[sid] ?? -1;
      if (existing >= 0 && !singleTrace && spans[existing]?.traceId !== s.traceId) {
        if (posByStr === null) posByStr = new Map();
        const prevSpan = spans[existing];
        if (prevSpan !== undefined) {
          posByStr.set(makeTraceSpanKey(prevSpan.traceId, prevSpan.threadId, prevSpan.spanId), existing);
        }
        posByStr.set(makeTraceSpanKey(s.traceId, s.threadId, s.spanId), i);
        slab[sid] = -2;
      } else if (existing !== -2) {
        slab[sid] = i;
      } else {
        if (posByStr === null) posByStr = new Map();
        posByStr.set(makeTraceSpanKey(s.traceId, s.threadId, s.spanId), i);
      }
    } else if (ord >= 0) {
      if (posByNum === null) posByNum = new Map();
      const numKey = ord * TWO_POW_32 + sid;
      const existing = posByNum.get(numKey);
      if (existing !== undefined && !singleTrace && spans[existing]?.traceId !== s.traceId) {
        if (posByStr === null) posByStr = new Map();
        if (existing >= 0) {
          const prevSpan = spans[existing];
          if (prevSpan !== undefined) {
            posByStr.set(makeTraceSpanKey(prevSpan.traceId, prevSpan.threadId, prevSpan.spanId), existing);
          }
          posByNum.set(numKey, -2);
        }
        posByStr.set(makeTraceSpanKey(s.traceId, s.threadId, s.spanId), i);
      } else if (existing !== -2) {
        posByNum.set(numKey, i);
      } else {
        if (posByStr === null) posByStr = new Map();
        posByStr.set(makeTraceSpanKey(s.traceId, s.threadId, s.spanId), i);
      }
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
    let pPos = -1;
    const slab = ord >= 0 && ord < MAX_DENSE_THREAD_ORD ? denseByThread[ord] : undefined;
    if (slab !== undefined && psid < slab.length) {
      const hit = slab[psid] ?? -1;
      if (hit >= 0) {
        pPos = hit;
      } else if (hit === -2 && posByStr !== null) {
        pPos = posByStr.get(makeTraceSpanKey(s.traceId, s.parentThreadId, s.parentSpanId)) ?? -1;
      }
    } else if (ord >= 0 && posByNum !== null) {
      const hit = posByNum.get(ord * TWO_POW_32 + psid);
      if (hit !== undefined && hit >= 0) {
        pPos = hit;
      } else if (hit === -2 && posByStr !== null) {
        pPos = posByStr.get(makeTraceSpanKey(s.traceId, s.parentThreadId, s.parentSpanId)) ?? -1;
      }
    } else if (posByStr !== null) {
      pPos = posByStr.get(makeTraceSpanKey(s.traceId, s.parentThreadId, s.parentSpanId)) ?? -1;
    }
    if (pPos >= 0 && (singleTrace || spans[pPos]?.traceId === s.traceId)) {
      parentIdx[i] = pPos;
    }
  }
  return parentIdx;
}
