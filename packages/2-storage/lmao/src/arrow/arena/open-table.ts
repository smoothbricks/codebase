// O(1) startup-allocated open-span slot allocator and spanId -> slot open-addressing hash index
// with Knuth Algorithm R backward-shift deletion (zero tombstones) and 1-slot MRU cache.
// Zero `node:*` imports.

import type { Int32 } from '@smoothbricks/aspects';

/**
 * Startup-allocated O(1) slot manager and `spanId -> slot` hash index for `SpanArena`.
 * Eliminates O(maxOpenSpans) linear scans on `openSpan`, `appendRow`, and `finishSpan`.
 */
export class OpenSpanIndex {
  readonly maxOpenSpans: Int32;
  private readonly freeStack: Int32Array;
  private readonly hashKeys: Int32Array;
  private readonly hashSlots: Int32Array;
  private readonly hashMask: Int32;
  private freeTop: Int32 = 0;
  highWater: Int32 = 0;
  private mruSpanId: Int32 = -1;
  private mruSlot: Int32 = -1;

  constructor(maxOpenSpans: Int32) {
    this.maxOpenSpans = maxOpenSpans;
    this.freeStack = new Int32Array(maxOpenSpans);
    let cap = 16;
    const minCap = maxOpenSpans * 2;
    while (cap < minCap) {
      cap *= 2;
    }
    this.hashKeys = new Int32Array(cap);
    this.hashSlots = new Int32Array(cap);
    this.hashSlots.fill(-1);
    this.hashMask = (cap - 1) | 0;
  }

  /** Reserve a free open-span slot in O(1), or return `-1` when full. */
  allocSlot(): Int32 {
    if (this.freeTop > 0) {
      const top = (this.freeTop - 1) | 0;
      this.freeTop = top;
      return this.freeStack[top] | 0;
    }
    const hw = this.highWater | 0;
    if (hw < this.maxOpenSpans) {
      this.highWater = (hw + 1) | 0;
      return hw;
    }
    return -1;
  }

  /** Roll back a slot obtained from `allocSlot()` before `insert()` was called. */
  rollbackUninsertedSlot(slot: Int32): void {
    const s = slot | 0;
    if (s === ((this.highWater - 1) | 0)) {
      this.highWater = s;
    } else {
      const top = this.freeTop | 0;
      this.freeStack[top] = s;
      this.freeTop = (top + 1) | 0;
    }
  }

  /** Bind `spanId -> slot` in O(1) and prime the 1-slot MRU cache. */
  insert(spanId: Int32, slot: Int32): void {
    const id = spanId | 0;
    const sl = slot | 0;
    const mask = this.hashMask;
    const slots = this.hashSlots;
    let pos = (Math.imul(id, -1640531535) >>> 0) & mask;
    while ((slots[pos] | 0) !== -1) {
      pos = (pos + 1) & mask;
    }
    this.hashKeys[pos] = id;
    slots[pos] = sl;
    this.mruSpanId = id;
    this.mruSlot = sl;
  }

  /** Lookup active open-span `slot` for `spanId` in O(1), or `-1` if not open. */
  find(spanId: Int32): Int32 {
    const id = spanId | 0;
    if (id === this.mruSpanId) {
      return this.mruSlot;
    }
    const mask = this.hashMask;
    const slots = this.hashSlots;
    const keys = this.hashKeys;
    let pos = (Math.imul(id, -1640531535) >>> 0) & mask;
    while (true) {
      const sl = slots[pos] | 0;
      if (sl === -1) {
        return -1;
      }
      if ((keys[pos] | 0) === id) {
        this.mruSpanId = id;
        this.mruSlot = sl;
        return sl;
      }
      pos = (pos + 1) & mask;
    }
  }

  /** Remove `spanId` via tombstone-free backward-shift deletion and recycle its `slot` in O(1). */
  removeAndFreeSlot(spanId: Int32, remainingOpenCount: Int32): void {
    const id = spanId | 0;
    if (this.mruSpanId === id) {
      this.mruSpanId = -1;
      this.mruSlot = -1;
    }
    const mask = this.hashMask;
    const slots = this.hashSlots;
    const keys = this.hashKeys;
    let i = (Math.imul(id, -1640531535) >>> 0) & mask;
    while (true) {
      const sl = slots[i] | 0;
      if (sl === -1) {
        return;
      }
      if ((keys[i] | 0) === id) {
        let hole = i;
        let j = (hole + 1) & mask;
        while ((slots[j] | 0) !== -1) {
          const k = (Math.imul(keys[j] | 0, -1640531535) >>> 0) & mask;
          const keepAtJ = hole < j ? k > hole && k <= j : k > hole || k <= j;
          if (!keepAtJ) {
            keys[hole] = keys[j] | 0;
            slots[hole] = slots[j] | 0;
            hole = j;
          }
          j = (j + 1) & mask;
        }
        slots[hole] = -1;
        if ((remainingOpenCount | 0) === 0) {
          this.freeTop = 0;
          this.highWater = 0;
        } else {
          const top = this.freeTop | 0;
          this.freeStack[top] = sl;
          this.freeTop = (top + 1) | 0;
        }
        return;
      }
      i = (i + 1) & mask;
    }
  }
}
