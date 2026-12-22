// Flat deduplicating UTF-8 string interning slab with startup-allocated direct-mapped JS memo,
// single-pass ASCII FNV-1a fast path, cached hashes, and O(deadTail) prefix-preserving compaction.
// Zero `node:*` imports.

import type { Ascii, Aspect, Int32, Utf8 } from '@smoothbricks/aspects';
import { bytesEqualSliceKernel, hashUtf8SliceKernel } from '../kernels.js';
import { assertPositiveBoundedInt, MAX_STRING_BYTES, MAX_STRING_COUNT } from './types.js';

const UTF8_ENCODER = new TextEncoder();
const UTF8_DECODER = new TextDecoder('utf-8');
const JS_MEMO_SIZE = 256;
const JS_MEMO_MASK = JS_MEMO_SIZE - 1;
const JS_MEMO_MAX_LEN = 256;

/**
 * Pack 7-bit ASCII code units into `scratch[0..len)` and compute their FNV-1a hash in `hashOut[0]`
 * in a single pass, narrowing `text` to `Aspect<string, Ascii | Utf8>` when every code unit is `< 0x80`.
 *
 * @establish Ascii, Utf8
 */
function tryPackAsciiToScratch(
  text: string,
  len: Int32,
  scratch: Uint8Array,
  hashOut: Int32Array,
): text is Aspect<string, Ascii | Utf8> {
  let h: Int32 = -2128831035;
  for (let i = 0; i < len; i = (i + 1) | 0) {
    const c = text.charCodeAt(i) | 0;
    if (c >= 0x80) {
      return false;
    }
    scratch[i] = c;
    h = Math.imul(h ^ c, 16777619) | 0;
  }
  hashOut[0] = h;
  return true;
}

function jsMemoSlot(text: string, len: Int32): Int32 {
  const c0 = text.charCodeAt(0) | 0;
  const cq = text.charCodeAt(len >> 2) | 0;
  const cm = text.charCodeAt(len >> 1) | 0;
  const ce = text.charCodeAt((len - 1) | 0) | 0;
  const mix =
    (Math.imul(len, 17) ^ Math.imul(c0, 31) ^ Math.imul(cq, 67) ^ Math.imul(cm, 131) ^ Math.imul(ce, 997)) | 0;
  return (mix ^ (mix >>> 8)) & JS_MEMO_MASK;
}

export class Utf8StringSlab {
  readonly bytes: Uint8Array;
  readonly offsets: Int32Array;
  readonly buckets: Int32Array;
  readonly maxStrings: Int32;
  readonly bucketMask: Int32;
  readonly scratch: Uint8Array;
  private readonly usedBucketSlots: Int32Array;
  private readonly idHashes: Int32Array;
  private readonly memoKeys: (string | undefined)[];
  private readonly memoIds: Int32Array;
  private readonly usedMemoList: Int32Array;
  private readonly usedMemoSeen: Uint8Array;
  private usedMemoLen: Int32 = 0;
  private readonly remapTable: Int32Array;
  private readonly hashOut: Int32Array;
  count: Int32 = 0;
  byteLen: Int32 = 0;
  generation: Int32 = 0;

  constructor(maxBytes = 262_144, maxStrings = 8192) {
    const validBytes = assertPositiveBoundedInt('stringBytes', maxBytes, MAX_STRING_BYTES);
    const validStrings = assertPositiveBoundedInt('maxStrings', maxStrings, MAX_STRING_COUNT);
    this.bytes = new Uint8Array(validBytes);
    this.offsets = new Int32Array(validStrings + 1);
    let bucketCap = 16;
    const minBuckets = validStrings * 2;
    while (bucketCap < minBuckets) {
      bucketCap *= 2;
    }
    this.buckets = new Int32Array(bucketCap);
    this.buckets.fill(-1);
    this.maxStrings = validStrings;
    this.bucketMask = (bucketCap - 1) | 0;
    this.scratch = new Uint8Array(4096);
    this.usedBucketSlots = new Int32Array(validStrings);
    this.idHashes = new Int32Array(validStrings);
    this.memoKeys = Array.from<string | undefined>({ length: JS_MEMO_SIZE });
    this.memoIds = new Int32Array(JS_MEMO_SIZE);
    this.usedMemoList = new Int32Array(JS_MEMO_SIZE);
    this.usedMemoSeen = new Uint8Array(JS_MEMO_SIZE);
    this.remapTable = new Int32Array(validStrings);
    this.hashOut = new Int32Array(1);
  }

  private recordMemo<S extends string>(mSlot: Int32, text: S, id: Int32): void {
    this.memoKeys[mSlot] = text;
    this.memoIds[mSlot] = id;
    if (this.usedMemoSeen[mSlot] === 0) {
      this.usedMemoSeen[mSlot] = 1;
      const n = this.usedMemoLen | 0;
      this.usedMemoList[n] = mSlot;
      this.usedMemoLen = (n + 1) | 0;
    }
  }

  private clearHashAndMemo(prevCount: Int32): void {
    const buckets = this.buckets;
    if (prevCount <= buckets.length >>> 2) {
      const used = this.usedBucketSlots;
      for (let i = 0; i < prevCount; i = (i + 1) | 0) {
        buckets[used[i] | 0] = -1;
      }
    } else {
      buckets.fill(-1);
    }
    const mLen = this.usedMemoLen | 0;
    if (mLen > 0) {
      const mList = this.usedMemoList;
      const mSeen = this.usedMemoSeen;
      const mKeys = this.memoKeys;
      for (let i = 0; i < mLen; i = (i + 1) | 0) {
        const s = mList[i] | 0;
        mKeys[s] = undefined;
        mSeen[s] = 0;
      }
      this.usedMemoLen = 0;
    }
    this.generation = ((this.generation | 0) + 1) | 0;
  }

  private removeBucketSlot(slotToRemove: Int32): void {
    const mask = this.bucketMask;
    const buckets = this.buckets;
    const usedBuckets = this.usedBucketSlots;
    const hashes = this.idHashes;
    let hole = slotToRemove | 0;
    let j = (hole + 1) & mask;
    while ((buckets[j] | 0) !== -1) {
      const movedId = buckets[j] | 0;
      const k = (hashes[movedId] | 0) & mask;
      const keepAtJ = hole < j ? k > hole && k <= j : k > hole || k <= j;
      if (!keepAtJ) {
        buckets[hole] = movedId;
        usedBuckets[movedId] = hole;
        hole = j;
      }
      j = (j + 1) & mask;
    }
    buckets[hole] = -1;
  }

  private insertHashedBytes(src: Uint8Array, off: Int32, len: Int32, h: Int32): Int32 {
    const mask = this.bucketMask;
    const buckets = this.buckets;
    const offsets = this.offsets;
    const bytes = this.bytes;
    let slot = h & mask;
    while (true) {
      const existing = buckets[slot] | 0;
      if (existing === -1) {
        break;
      }
      const eStart = offsets[existing] | 0;
      const eLen = ((offsets[(existing + 1) | 0] | 0) - eStart) | 0;
      if (eLen === len && bytesEqualSliceKernel(bytes, eStart, src, off, len) === 1) {
        return existing;
      }
      slot = (slot + 1) & mask;
    }
    if (this.count >= this.maxStrings || ((this.byteLen + len) | 0) > bytes.length) {
      return -1;
    }
    const id = this.count | 0;
    const dstOff = this.byteLen | 0;
    if (len <= 512) {
      for (let i = 0; i < len; i = (i + 1) | 0) {
        bytes[(dstOff + i) | 0] = src[(off + i) | 0] | 0;
      }
    } else {
      bytes.set(src.subarray(off, (off + len) | 0), dstOff);
    }
    const nextByteLen = (dstOff + len) | 0;
    this.byteLen = nextByteLen;
    offsets[(id + 1) | 0] = nextByteLen;
    buckets[slot] = id;
    this.usedBucketSlots[id] = slot;
    this.idHashes[id] = h;
    this.count = (id + 1) | 0;
    return id;
  }

  internBytes(src: Uint8Array, srcOff: Int32, srcLen: Int32): Int32 {
    const off = srcOff | 0;
    const len = srcLen | 0;
    const h = hashUtf8SliceKernel(src, off, len);
    return this.insertHashedBytes(src, off, len, h);
  }

  intern(text: string): Int32 {
    const tLen = text.length | 0;
    if (tLen === 0) {
      return this.insertHashedBytes(this.scratch, 0, 0, -2128831035);
    }
    let mSlot = -1;
    if (tLen <= JS_MEMO_MAX_LEN) {
      mSlot = jsMemoSlot(text, tLen);
      if (this.memoKeys[mSlot] === text) {
        return this.memoIds[mSlot] | 0;
      }
    }
    const scratch = this.scratch;
    if (tLen <= scratch.length) {
      if (tryPackAsciiToScratch(text, tLen, scratch, this.hashOut)) {
        const id = this.insertHashedBytes(scratch, 0, tLen, this.hashOut[0] | 0);
        if (mSlot >= 0 && id >= 0) {
          this.recordMemo(mSlot, text, id);
        }
        return id;
      }
      const encoded = UTF8_ENCODER.encodeInto(text, scratch);
      if (encoded.read === tLen) {
        const written = encoded.written | 0;
        const id = this.internBytes(scratch, 0, written);
        if (mSlot >= 0 && id >= 0) {
          this.recordMemo(mSlot, text, id);
        }
        return id;
      }
    }
    const buf = UTF8_ENCODER.encode(text);
    return this.internBytes(buf, 0, buf.length | 0);
  }

  bytesOf(id: Int32): Uint8Array {
    const i = id | 0;
    return this.bytes.subarray(this.offsets[i] | 0, this.offsets[(i + 1) | 0] | 0);
  }

  decode(id: Int32): string {
    return UTF8_DECODER.decode(this.bytesOf(id));
  }

  reset(): void {
    this.clearHashAndMemo(this.count | 0);
    this.count = 0;
    this.byteLen = 0;
    this.offsets[0] = 0;
  }

  beginLiveMark(): Int32Array {
    const n = this.count | 0;
    this.remapTable.fill(-1, 0, n);
    return this.remapTable;
  }

  /**
   * Compact marked live string IDs in place; returns `remapTable` (`oldId -> newId`).
   * Fast path: when surviving live IDs form an unbroken prefix `[0 .. prefixLen)`, drops only the
   * dead tail `[prefixLen .. prevCount)` in `O(deadTail)` via backward-shift deletion without moving
   * prefix bytes or rehashing prefix strings, while still populating `remap[0..prefixLen) = identity`.
   */
  compactMarkedInPlace(): Int32Array {
    const prevCount = this.count | 0;
    const remap = this.remapTable;
    let prefixLen: Int32 = 0;
    while (prefixLen < prevCount && (remap[prefixLen] | 0) >= 0) {
      remap[prefixLen] = prefixLen;
      prefixLen = (prefixLen + 1) | 0;
    }
    let hasLiveAfterGap = false;
    for (let id = prefixLen; id < prevCount; id = (id + 1) | 0) {
      if ((remap[id] | 0) >= 0) {
        hasLiveAfterGap = true;
        break;
      }
    }

    if (!hasLiveAfterGap) {
      if (prefixLen === prevCount) {
        return remap;
      }
      if (prefixLen === 0) {
        this.reset();
        return remap;
      }
      const deadTail = (prevCount - prefixLen) | 0;
      if (deadTail <= prefixLen * 2) {
        const usedBuckets = this.usedBucketSlots;
        for (let d = prefixLen; d < prevCount; d = (d + 1) | 0) {
          this.removeBucketSlot(usedBuckets[d] | 0);
        }
        // Evict only JS memo slots pointing to dropped tail IDs >= prefixLen
        const mList = this.usedMemoList;
        const mSeen = this.usedMemoSeen;
        const mKeys = this.memoKeys;
        const mIds = this.memoIds;
        let writeMemo: Int32 = 0;
        const mLen = this.usedMemoLen | 0;
        for (let i = 0; i < mLen; i = (i + 1) | 0) {
          const s = mList[i] | 0;
          if ((mIds[s] | 0) >= prefixLen) {
            mKeys[s] = undefined;
            mSeen[s] = 0;
          } else {
            mList[writeMemo] = s;
            writeMemo = (writeMemo + 1) | 0;
          }
        }
        this.usedMemoLen = writeMemo;
        this.count = prefixLen;
        this.byteLen = this.offsets[prefixLen] | 0;
        return remap;
      }
    }

    const offsets = this.offsets;
    const bytes = this.bytes;
    const buckets = this.buckets;
    const usedBuckets = this.usedBucketSlots;
    const hashes = this.idHashes;
    const mask = this.bucketMask;

    this.clearHashAndMemo(prevCount);

    let newCount: Int32 = 0;
    let writePos: Int32 = 0;
    for (let oldId = 0; oldId < prevCount; oldId = (oldId + 1) | 0) {
      if ((remap[oldId] | 0) < 0) {
        continue;
      }
      const oldStart = offsets[oldId] | 0;
      const oldEnd = offsets[(oldId + 1) | 0] | 0;
      const len = (oldEnd - oldStart) | 0;
      if (writePos !== oldStart && len > 0) {
        bytes.copyWithin(writePos, oldStart, oldEnd);
      }
      offsets[newCount] = writePos;
      const h = hashes[oldId] | 0;
      hashes[newCount] = h;
      let bSlot = h & mask;
      while ((buckets[bSlot] | 0) !== -1) {
        bSlot = (bSlot + 1) & mask;
      }
      buckets[bSlot] = newCount;
      usedBuckets[newCount] = bSlot;
      remap[oldId] = newCount;
      writePos = (writePos + len) | 0;
      newCount = (newCount + 1) | 0;
    }
    offsets[newCount] = writePos;
    this.count = newCount;
    this.byteLen = writePos;
    return remap;
  }
}
