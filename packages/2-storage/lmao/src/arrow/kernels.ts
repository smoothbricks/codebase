// Aspect-annotated hot kernels for `@smoothbricks/lmao/arrow`.
//
// Phase contract (per `specs/lmao/00_package_architecture.md`):
// - **warmed entry write**: these kernels read and write only caller-owned typed arrays and
//   scalar `Int32`/`UInt32`/`UInt64` values, and construct no object, array or string.
// - `@smoothbricks/aspects` brands (`CheckFree<NoThrow<Steady<...>>>`) are compile-time contract
//   annotations erased at runtime, not checked guarantees; runtime boundary guards
//   (`isArenaMetaSlab`, `isArrowFileEnvelope`, `isPow2BucketTable`) enforce admission at cold boundaries.
// - What is checked: the 16 standalone kernels `scripts/build-wasm.mjs` exports compile under
//   scriptc's `static-only` tier into a WASM32 module with zero imports (`dist/wasm/kernels.wasm`), so
//   they have no allocator to call, and the parity test compares each one with its TypeScript form.
// - Zero `node:*` imports.

import {
  type Aspect,
  type CheckFree,
  hasMinByteLength,
  type Int32,
  isPow2Length,
  type MinByteLength,
  type NonEmpty,
  type NoThrow,
  type Pow2Length,
  type SingleOwner,
  type Steady,
  type UInt32,
  type UInt64,
} from '@smoothbricks/aspects';

// ── Aspect-Refined View Aliases ──────────────────────────────────────────────

/** Arena metadata slab of at least 8 x Int32 slots (32 bytes). */
export type ArenaMetaSlab = Aspect<Int32Array, MinByteLength<32>>;

/** Uniquely owned arena metadata slab. */
export type OwnedArenaMetaSlab = Aspect<Int32Array, MinByteLength<32> | SingleOwner>;

/** Arrow IPC file buffer carrying at least the 18-byte magic + footer envelope. */
export type ArrowFileEnvelopeBytes = Aspect<Uint8Array, MinByteLength<18>>;

/** Open-addressing hash bucket table with power-of-two non-empty slot count. */
export type Pow2BucketTable = Aspect<Int32Array, Pow2Length | NonEmpty>;

/** Sound runtime boundary admission for an 8-slot `Int32Array` arena metadata slab. */
export function isArenaMetaSlab(view: Int32Array): view is ArenaMetaSlab {
  return hasMinByteLength(view, 32);
}

/** Sound runtime boundary admission for an Arrow IPC file envelope (`>= 18` bytes). */
export function isArrowFileEnvelope(bytes: Uint8Array): bytes is ArrowFileEnvelopeBytes {
  return hasMinByteLength(bytes, 18);
}

/** Sound runtime boundary admission for a power-of-two hash bucket table. */
export function isPow2BucketTable(buckets: Int32Array): buckets is Pow2BucketTable {
  return isPow2Length(buckets);
}

// ── Entry Type Wire Discriminants (aligned 1:1 with systemSchema.ts 0..26 & lmao-core)

export const ENTRY_NONE: Int32 = 0;
export const ENTRY_SPAN_START: Int32 = 1;
export const ENTRY_SPAN_OK: Int32 = 2;
export const ENTRY_SPAN_ERR: Int32 = 3;
export const ENTRY_SPAN_EXCEPTION: Int32 = 4;
export const ENTRY_SPAN_RETRY: Int32 = 5;
export const ENTRY_TRACE: Int32 = 6;
export const ENTRY_DEBUG: Int32 = 7;
export const ENTRY_INFO: Int32 = 8;
export const ENTRY_WARN: Int32 = 9;
export const ENTRY_ERROR: Int32 = 10;
export const ENTRY_FF_ACCESS: Int32 = 11;
export const ENTRY_FF_USAGE: Int32 = 12;
export const ENTRY_PERIOD_START: Int32 = 13;
export const ENTRY_OP_INVOCATIONS: Int32 = 14;
export const ENTRY_OP_ERRORS: Int32 = 15;
export const ENTRY_OP_EXCEPTIONS: Int32 = 16;
export const ENTRY_OP_DURATION_TOTAL: Int32 = 17;
export const ENTRY_OP_DURATION_OK: Int32 = 18;
export const ENTRY_OP_DURATION_ERR: Int32 = 19;
export const ENTRY_OP_DURATION_MIN: Int32 = 20;
export const ENTRY_OP_DURATION_MAX: Int32 = 21;
export const ENTRY_BUFFER_WRITES: Int32 = 22;
export const ENTRY_BUFFER_SPANS: Int32 = 23;
export const ENTRY_BUFFER_CAPACITY: Int32 = 24;
export const ENTRY_SIGNAL_ADMITTED: Int32 = 25;
export const ENTRY_SIGNAL_ROUTED: Int32 = 26;

// ── Arena Metadata Slot Offsets (Int32Array[8]) ──────────────────────────────

export const META_ROW_COUNT: Int32 = 0;
export const META_CAPACITY: Int32 = 1;
export const META_NEXT_SPAN_ID: Int32 = 2;
export const META_FLUSH_WATERMARK: Int32 = 3;
export const META_STRING_BYTES: Int32 = 4;
export const META_STRING_COUNT: Int32 = 5;
export const META_OPEN_COUNT: Int32 = 6;
export const META_BATCH_SEQ: Int32 = 7;

// ── IPC Framing Error Codes (negative Int32) ─────────────────────────────────

export const IPC_OK: Int32 = 0;
export const IPC_ERR_TRUNCATED_HEADER: Int32 = -1;
export const IPC_ERR_INVALID_CONTINUATION: Int32 = -2;
export const IPC_ERR_NEGATIVE_META_LEN: Int32 = -3;
export const IPC_ERR_INVALID_ALIGNMENT: Int32 = -4;
export const IPC_ERR_TRUNCATED_METADATA: Int32 = -5;
export const IPC_ERR_INVALID_MAGIC: Int32 = -6;
export const IPC_ERR_INVALID_FOOTER: Int32 = -7;

// ── Alignment & Bitmap Helpers ───────────────────────────────────────────────

/**
 * Round `n` up to the nearest 8-byte boundary (Arrow IPC buffer alignment).
 *
 * @checkfree
 */
export function align8Kernel(n: Int32): CheckFree<NoThrow<Steady<Int32>>> {
  return (((n | 0) + 7) & ~7) | 0;
}

/**
 * Compute Arrow validity bitmap byte length for `rowCount` rows: `ceil(rowCount / 8)`.
 *
 * @checkfree
 */
export function bitmapByteLenKernel(rowCount: Int32): CheckFree<NoThrow<Steady<Int32>>> {
  const n: Int32 = rowCount | 0;
  if (n <= 0) {
    return 0;
  }
  return ((n + 7) >>> 3) | 0;
}

/**
 * Set or clear validity bit `row` (LSB-first Arrow convention: 1 = valid, 0 = null).
 *
 * @checkfree
 */
export function setValidityBitKernel(bitmap: Uint8Array, row: Int32, valid: Int32): CheckFree<NoThrow<Steady<void>>> {
  const r: Int32 = row | 0;
  const byteIdx: Int32 = r >>> 3;
  const mask: Int32 = 1 << (r & 7);
  const cur: Int32 = bitmap[byteIdx] | 0;
  if ((valid | 0) !== 0) {
    bitmap[byteIdx] = (cur | mask) & 0xff;
  } else {
    bitmap[byteIdx] = cur & ~mask & 0xff;
  }
}

/**
 * Read validity bit `row` (1 = valid, 0 = null).
 *
 * @checkfree
 */
export function getValidityBitKernel(bitmap: Uint8Array, row: Int32): CheckFree<NoThrow<Steady<Int32>>> {
  const r: Int32 = row | 0;
  return ((bitmap[r >>> 3] | 0) >>> (r & 7)) & 1;
}

/**
 * Branchless 32-bit SWAR population count for packed validity words.
 *
 * @checkfree
 */
function popcount32Swar(w: Int32): CheckFree<NoThrow<Steady<Int32>>> {
  let x: Int32 = (w - ((w >>> 1) & 0x5555_5555)) | 0;
  x = ((x & 0x3333_3333) + ((x >>> 2) & 0x3333_3333)) | 0;
  return (Math.imul((x + (x >>> 4)) & 0x0f0f_0f0f, 0x0101_0101) >>> 24) | 0;
}

/**
 * Count null (0) bits across `[0 .. rowCount)` in an Arrow validity bitmap
 * via branchless 32-bit SWAR word population count + masked tail word.
 *
 * @checkfree
 */
export function countNullsKernel(bitmap: Uint8Array, rowCount: Int32): CheckFree<NoThrow<Steady<Int32>>> {
  const n: Int32 = rowCount | 0;
  if (n <= 0) {
    return 0;
  }
  const fullBytes: Int32 = n >>> 3;
  const wordLimit: Int32 = fullBytes & ~3;
  let ones: Int32 = 0;
  let b: Int32 = 0;
  for (; b < wordLimit; b = (b + 4) | 0) {
    const w: Int32 =
      bitmap[b] |
      0 |
      ((bitmap[(b + 1) | 0] | 0) << 8) |
      ((bitmap[(b + 2) | 0] | 0) << 16) |
      ((bitmap[(b + 3) | 0] | 0) << 24);
    ones = (ones + popcount32Swar(w)) | 0;
  }
  let tailWord: Int32 = 0;
  let shift: Int32 = 0;
  for (; b < fullBytes; b = (b + 1) | 0) {
    tailWord = tailWord | (((bitmap[b] | 0) & 0xff) << shift);
    shift = (shift + 8) | 0;
  }
  const remBits: Int32 = n & 7;
  if (remBits !== 0) {
    const mask: Int32 = ((1 << remBits) - 1) | 0;
    tailWord = tailWord | (((bitmap[fullBytes] | 0) & mask) << shift);
  }
  if (tailWord !== 0) {
    ones = (ones + popcount32Swar(tailWord)) | 0;
  }
  return (n - ones) | 0;
}

/**
 * Copy `[startRow .. startRow + count)` bits from `src` into `dst[0 .. count)`
 * a byte at a time (branchless byte shift + SWAR null count, zero bit-by-bit loops).
 *
 * @checkfree
 */
export function sliceValidityBitmapKernel(
  src: Uint8Array,
  startRow: Int32,
  count: Int32,
  dst: Uint8Array,
): CheckFree<NoThrow<Steady<Int32>>> {
  const s: Int32 = startRow | 0;
  const n: Int32 = count | 0;
  if (n <= 0) {
    return 0;
  }
  const fullBytes: Int32 = n >>> 3;
  const wordLimit: Int32 = fullBytes & ~3;
  const remBits: Int32 = n & 7;
  const srcByteBase: Int32 = s >>> 3;
  const bitShift: Int32 = s & 7;
  let ones: Int32 = 0;
  let b: Int32 = 0;
  if (bitShift === 0) {
    for (; b < wordLimit; b = (b + 4) | 0) {
      const sb: Int32 = (srcByteBase + b) | 0;
      const b0: Int32 = (src[sb] | 0) & 0xff;
      const b1: Int32 = (src[(sb + 1) | 0] | 0) & 0xff;
      const b2: Int32 = (src[(sb + 2) | 0] | 0) & 0xff;
      const b3: Int32 = (src[(sb + 3) | 0] | 0) & 0xff;
      dst[b] = b0;
      dst[(b + 1) | 0] = b1;
      dst[(b + 2) | 0] = b2;
      dst[(b + 3) | 0] = b3;
      ones = (ones + popcount32Swar(b0 | (b1 << 8) | (b2 << 16) | (b3 << 24))) | 0;
    }
    let tailWord: Int32 = 0;
    let shift: Int32 = 0;
    for (; b < fullBytes; b = (b + 1) | 0) {
      const bv: Int32 = (src[(srcByteBase + b) | 0] | 0) & 0xff;
      dst[b] = bv;
      tailWord = tailWord | (bv << shift);
      shift = (shift + 8) | 0;
    }
    if (remBits !== 0) {
      const mask: Int32 = ((1 << remBits) - 1) | 0;
      const tb: Int32 = (src[(srcByteBase + fullBytes) | 0] | 0) & mask;
      dst[fullBytes] = tb;
      tailWord = tailWord | (tb << shift);
    }
    if (tailWord !== 0) {
      ones = (ones + popcount32Swar(tailWord)) | 0;
    }
  } else {
    const invShift: Int32 = (8 - bitShift) | 0;
    const invWordShift: Int32 = (32 - bitShift) | 0;
    for (; b < wordLimit; b = (b + 4) | 0) {
      const sb: Int32 = (srcByteBase + b) | 0;
      const rawLo: Int32 =
        ((src[sb] | 0) & 0xff) |
        (((src[(sb + 1) | 0] | 0) & 0xff) << 8) |
        (((src[(sb + 2) | 0] | 0) & 0xff) << 16) |
        (((src[(sb + 3) | 0] | 0) & 0xff) << 24);
      const rawHi: Int32 = (src[(sb + 4) | 0] | 0) & 0xff;
      const w: Int32 = (rawLo >>> bitShift) | (rawHi << invWordShift) | 0;
      dst[b] = w & 0xff;
      dst[(b + 1) | 0] = (w >>> 8) & 0xff;
      dst[(b + 2) | 0] = (w >>> 16) & 0xff;
      dst[(b + 3) | 0] = (w >>> 24) & 0xff;
      ones = (ones + popcount32Swar(w)) | 0;
    }
    let tailWord: Int32 = 0;
    let shift: Int32 = 0;
    for (; b < fullBytes; b = (b + 1) | 0) {
      const sb: Int32 = (srcByteBase + b) | 0;
      const bv: Int32 = (((src[sb] | 0) >>> bitShift) | ((src[(sb + 1) | 0] | 0) << invShift)) & 0xff;
      dst[b] = bv;
      tailWord = tailWord | (bv << shift);
      shift = (shift + 8) | 0;
    }
    if (remBits !== 0) {
      const sbTail: Int32 = (srcByteBase + fullBytes) | 0;
      const rawTail: Int32 =
        ((bitShift + remBits) | 0) <= 8
          ? (src[sbTail] | 0) >>> bitShift
          : ((src[sbTail] | 0) >>> bitShift) | ((src[(sbTail + 1) | 0] | 0) << invShift);
      const tb: Int32 = rawTail & (((1 << remBits) - 1) | 0);
      dst[fullBytes] = tb;
      tailWord = tailWord | (tb << shift);
    }
    if (tailWord !== 0) {
      ones = (ones + popcount32Swar(tailWord)) | 0;
    }
  }
  return (n - ones) | 0;
}

// ── Entry Type Classifiers ───────────────────────────────────────────────────

/**
 * Return 1 if `entryType` is a span completion (`span-ok`, `span-err`, `span-exception`).
 *
 * @checkfree
 */
export function isEndEntryTypeKernel(entryType: Int32): CheckFree<NoThrow<Steady<Int32>>> {
  const e: Int32 = entryType | 0;
  return e === ENTRY_SPAN_OK || e === ENTRY_SPAN_ERR || e === ENTRY_SPAN_EXCEPTION ? 1 : 0;
}

/**
 * Return 1 if `entryType` is a failed span completion (`span-err`, `span-exception`).
 *
 * @checkfree
 */
export function isFailedEntryTypeKernel(entryType: Int32): CheckFree<NoThrow<Steady<Int32>>> {
  const e: Int32 = entryType | 0;
  return e === ENTRY_SPAN_ERR || e === ENTRY_SPAN_EXCEPTION ? 1 : 0;
}

/**
 * Return 1 if `entryType` is a note row (`info`, `warn`, `error`).
 *
 * @checkfree
 */
export function isNoteEntryTypeKernel(entryType: Int32): CheckFree<NoThrow<Steady<Int32>>> {
  const e: Int32 = entryType | 0;
  return e === ENTRY_INFO || e === ENTRY_WARN || e === ENTRY_ERROR ? 1 : 0;
}

// ── UTF-8 String Slab Kernels ────────────────────────────────────────────────

/**
 * FNV-1a 32-bit hash over `buf[off .. off + len)`.
 *
 * @checkfree
 */
export function hashUtf8SliceKernel(buf: Uint8Array, off: Int32, len: Int32): CheckFree<NoThrow<Steady<Int32>>> {
  const start: Int32 = off | 0;
  const end: Int32 = (start + (len | 0)) | 0;
  let h: Int32 = -2128831035; // 0x811c9dc5
  for (let i: Int32 = start; i < end; i = (i + 1) | 0) {
    h = Math.imul(h ^ (buf[i] | 0), 16777619) | 0;
  }
  return h;
}

/**
 * Byte-exact equality of `a[aOff .. aOff + len)` and `b[bOff .. bOff + len)`.
 * Returns 1 when equal, 0 otherwise.
 *
 * @checkfree
 */
export function bytesEqualSliceKernel(
  a: Uint8Array,
  aOff: Int32,
  b: Uint8Array,
  bOff: Int32,
  len: Int32,
): CheckFree<NoThrow<Steady<Int32>>> {
  const ao: Int32 = aOff | 0;
  const bo: Int32 = bOff | 0;
  const n: Int32 = len | 0;
  const wordLimit: Int32 = n & ~3;
  let i: Int32 = 0;
  for (; i < wordLimit; i = (i + 4) | 0) {
    const ai: Int32 = (ao + i) | 0;
    const bi: Int32 = (bo + i) | 0;
    const diff: Int32 =
      ((a[ai] | 0) ^ (b[bi] | 0)) |
      ((a[(ai + 1) | 0] | 0) ^ (b[(bi + 1) | 0] | 0)) |
      ((a[(ai + 2) | 0] | 0) ^ (b[(bi + 2) | 0] | 0)) |
      ((a[(ai + 3) | 0] | 0) ^ (b[(bi + 3) | 0] | 0));
    if (diff !== 0) {
      return 0;
    }
  }
  for (; i < n; i = (i + 1) | 0) {
    if ((a[(ao + i) | 0] | 0) !== (b[(bo + i) | 0] | 0)) {
      return 0;
    }
  }
  return 1;
}

// ── Flat Arena Row Reservation & Write Kernels ───────────────────────────────

/**
 * Reserve the next row slot in the flat arena. Returns the reserved row index (`>= 0`),
 * or `-1` when the slab is full (`rowCount >= capacity`).
 *
 * @checkfree
 */
export function reserveArenaRowKernel(meta: Int32Array): CheckFree<NoThrow<Steady<Int32>>> {
  const rowCount: Int32 = meta[META_ROW_COUNT] | 0;
  const cap: Int32 = meta[META_CAPACITY] | 0;
  if (rowCount >= cap) {
    return -1;
  }
  meta[META_ROW_COUNT] = (rowCount + 1) | 0;
  return rowCount;
}

/**
 * Allocate the next monotonic non-zero thread-local `span_id` (`1..0x7ffffffe`).
 * Returns `-1` when exhausted instead of wrapping back to `1`.
 *
 * @checkfree
 */
export function allocateSpanIdKernel(meta: Int32Array): CheckFree<NoThrow<Steady<Int32>>> {
  const id: Int32 = meta[META_NEXT_SPAN_ID] | 0;
  if (id <= 0 || id >= 0x7fff_ffff) {
    return -1;
  }
  meta[META_NEXT_SPAN_ID] = (id + 1) | 0;
  return id;
}

/**
 * Advance the arena flush-batch watermark cursor from `flushWatermark` to `rowCount`
 * and increment `batchSeq`. Returns the number of newly flushed rows (`>= 0`).
 *
 * @checkfree
 */
export function advanceWatermarkKernel(meta: Int32Array): CheckFree<NoThrow<Steady<Int32>>> {
  const wm: Int32 = meta[META_FLUSH_WATERMARK] | 0;
  const count: Int32 = meta[META_ROW_COUNT] | 0;
  if (count <= wm) {
    return 0;
  }
  const delta: Int32 = (count - wm) | 0;
  meta[META_FLUSH_WATERMARK] = count;
  meta[META_BATCH_SEQ] = ((meta[META_BATCH_SEQ] | 0) + 1) | 0;
  return delta;
}

/**
 * Write all core columns for row `row` into the flat typed arrays (warmed entry write: scalar stores only).
 *
 * @checkfree
 */
export function writeArenaCoreRowKernel(
  row: Int32,
  timestamps: BigInt64Array,
  traceIdIds: Uint32Array,
  threadIds: BigUint64Array,
  spanIds: Uint32Array,
  parentThreadIds: BigUint64Array,
  parentSpanIds: Uint32Array,
  parentValid: Uint8Array,
  entryTypes: Uint8Array,
  pkgNameIds: Uint32Array,
  pkgNameValid: Uint8Array,
  pkgFileIds: Uint32Array,
  pkgFileValid: Uint8Array,
  gitShaIds: Uint32Array,
  gitShaValid: Uint8Array,
  msgIds: Uint32Array,
  msgValid: Uint8Array,
  lines: Uint32Array,
  timestampNs: UInt64,
  traceIdIdx: UInt32,
  threadId: UInt64,
  spanId: UInt32,
  parentThreadId: UInt64,
  parentSpanId: UInt32,
  hasParent: Int32,
  entryType: Int32,
  pkgNameIdx: Int32,
  pkgFileIdx: Int32,
  gitShaIdx: Int32,
  msgIdx: Int32,
  line: UInt32,
): CheckFree<NoThrow<Steady<void>>> {
  const r: Int32 = row | 0;
  timestamps[r] = timestampNs;
  traceIdIds[r] = traceIdIdx >>> 0;
  threadIds[r] = threadId;
  spanIds[r] = spanId >>> 0;
  parentThreadIds[r] = parentThreadId;
  parentSpanIds[r] = parentSpanId >>> 0;
  setValidityBitKernel(parentValid, r, hasParent);
  entryTypes[r] = (entryType | 0) & 0xff;
  if ((pkgNameIdx | 0) >= 0) {
    pkgNameIds[r] = pkgNameIdx >>> 0;
    setValidityBitKernel(pkgNameValid, r, 1);
  } else {
    pkgNameIds[r] = 0;
    setValidityBitKernel(pkgNameValid, r, 0);
  }
  if ((pkgFileIdx | 0) >= 0) {
    pkgFileIds[r] = pkgFileIdx >>> 0;
    setValidityBitKernel(pkgFileValid, r, 1);
  } else {
    pkgFileIds[r] = 0;
    setValidityBitKernel(pkgFileValid, r, 0);
  }
  if ((gitShaIdx | 0) >= 0) {
    gitShaIds[r] = gitShaIdx >>> 0;
    setValidityBitKernel(gitShaValid, r, 1);
  } else {
    gitShaIds[r] = 0;
    setValidityBitKernel(gitShaValid, r, 0);
  }
  if ((msgIdx | 0) >= 0) {
    msgIds[r] = msgIdx >>> 0;
    setValidityBitKernel(msgValid, r, 1);
  } else {
    msgIds[r] = 0;
    setValidityBitKernel(msgValid, r, 0);
  }
  lines[r] = line >>> 0;
}

// ── Arrow IPC Framing Validation Kernels ─────────────────────────────────────

/**
 * Validate an Arrow IPC encapsulated message header at `dv[offset..bufLen]`:
 *   - `0xFFFFFFFF` continuation marker (4B)
 *   - `metadata_size` (`i32` LE, >= 0, 8-byte aligned, fits inside `bufLen`)
 * Returns:
 *   - `0` for End-Of-Stream marker (`metadata_size == 0`)
 *   - `metadata_size > 0` for a valid complete metadata frame
 *   - negative `IPC_ERR_*` on truncation, bad continuation, negative length, or bad alignment.
 *
 * @checkfree
 */
export function validateIpcFrameHeaderKernel(
  dv: DataView,
  offset: Int32,
  bufLen: Int32,
): CheckFree<NoThrow<Steady<Int32>>> {
  const off: Int32 = offset | 0;
  const total: Int32 = bufLen | 0;
  if (off < 0 || ((total - off) | 0) < 8) {
    return IPC_ERR_TRUNCATED_HEADER;
  }
  const cont: Int32 = dv.getInt32(off, true) | 0;
  if (cont !== -1) {
    return IPC_ERR_INVALID_CONTINUATION;
  }
  const metaLen: Int32 = dv.getInt32((off + 4) | 0, true) | 0;
  if (metaLen < 0) {
    return IPC_ERR_NEGATIVE_META_LEN;
  }
  if (metaLen === 0) {
    return 0;
  }
  if ((metaLen & 7) !== 0) {
    return IPC_ERR_INVALID_ALIGNMENT;
  }
  const rem: Int32 = (total - ((off + 8) | 0)) | 0;
  if (metaLen > rem) {
    return IPC_ERR_TRUNCATED_METADATA;
  }
  return metaLen;
}

/**
 * Validate Arrow IPC File header (`"ARROW1\0\0"`) and trailing footer (`footerSize` + `"ARROW1"`).
 * Returns `footerSize >= 0` on success, or negative `IPC_ERR_*`.
 *
 * @checkfree
 */
export function validateArrowFileMagicKernel(
  buf: Uint8Array,
  dv: DataView,
  bufLen: Int32,
): CheckFree<NoThrow<Steady<Int32>>> {
  const n: Int32 = bufLen | 0;
  if (n < 18) {
    return IPC_ERR_TRUNCATED_HEADER;
  }
  // Leading "ARROW1" (0x41 0x52 0x52 0x4F 0x57 0x31)
  if (
    (buf[0] | 0) !== 0x41 ||
    (buf[1] | 0) !== 0x52 ||
    (buf[2] | 0) !== 0x52 ||
    (buf[3] | 0) !== 0x4f ||
    (buf[4] | 0) !== 0x57 ||
    (buf[5] | 0) !== 0x31
  ) {
    return IPC_ERR_INVALID_MAGIC;
  }
  // Trailing "ARROW1"
  const tail: Int32 = (n - 6) | 0;
  if (
    (buf[tail] | 0) !== 0x41 ||
    (buf[(tail + 1) | 0] | 0) !== 0x52 ||
    (buf[(tail + 2) | 0] | 0) !== 0x52 ||
    (buf[(tail + 3) | 0] | 0) !== 0x4f ||
    (buf[(tail + 4) | 0] | 0) !== 0x57 ||
    (buf[(tail + 5) | 0] | 0) !== 0x31
  ) {
    return IPC_ERR_INVALID_FOOTER;
  }
  const footerSize: Int32 = dv.getInt32((n - 10) | 0, true) | 0;
  if (footerSize <= 0 || footerSize > ((n - 18) | 0)) {
    return IPC_ERR_INVALID_FOOTER;
  }
  return footerSize;
}
