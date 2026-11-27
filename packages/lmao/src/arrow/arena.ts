// Portable TypeScript flat typed span arena (`lmao-arena` + `ThreadSpanBuffer` semantics).
//
// Phase contract (`specs/lmao/00_package_architecture.md`, Optimization Architecture Contract):
// - **startup** (`new SpanArena(...)`, `new Utf8StringSlab(...)`): allocates every slab: the row
//   columns (`BigInt64Array`, `BigUint64Array`, `Uint32Array`, `Uint8Array`, `Float64Array`,
//   `Int32Array`), the open-span parallel arrays, the UTF-8 interning slab and its 4096-byte encode
//   scratch. They are the only row and string storage, and are never grown or replaced.
// - **span setup** (`openSpan`) and **warmed entry write** (`appendRow`, `finishSpan`, `setAttr`):
//   store into the startup slabs and refuse (`ARENA_FULL`, `STRING_SLAB_FULL`, `OPEN_TABLE_FULL`)
//   instead of growing them. These calls are not allocation-free: each returns a fresh `ArenaResult`
//   object, each interned string costs the result record of `TextEncoder.encodeInto`, and `setAttr`
//   resolves its column by name (a `Map` lookup) and switches on the column kind, so it is a
//   dynamic write, not the fixed-shape warmed writer of the architecture contract.
// - **overflow/slow path**: a string of more than 4096 UTF-8 bytes is encoded by
//   `TextEncoder.encode`, which allocates a temporary byte array.
// - **flush** (`flushBatch`, `restateOpenSpans`, `compactAfterFlush`): explicit rotation/copy
//   boundary supporting watermark cursors, atomic restated `span-start` rows, and in-place row +
//   string-slab compaction.
//
// Zero `node:*` imports.

import type { Int32 } from '@smoothbricks/aspects';
import {
  advanceWatermarkKernel,
  allocateSpanIdKernel,
  bitmapByteLenKernel,
  bytesEqualSliceKernel,
  ENTRY_BUFFER_CAPACITY,
  ENTRY_BUFFER_SPANS,
  ENTRY_BUFFER_WRITES,
  ENTRY_DEBUG,
  ENTRY_ERROR,
  ENTRY_FF_ACCESS,
  ENTRY_FF_USAGE,
  ENTRY_INFO,
  ENTRY_NONE,
  ENTRY_OP_DURATION_ERR,
  ENTRY_OP_DURATION_MAX,
  ENTRY_OP_DURATION_MIN,
  ENTRY_OP_DURATION_OK,
  ENTRY_OP_DURATION_TOTAL,
  ENTRY_OP_ERRORS,
  ENTRY_OP_EXCEPTIONS,
  ENTRY_OP_INVOCATIONS,
  ENTRY_PERIOD_START,
  ENTRY_SIGNAL_ADMITTED,
  ENTRY_SIGNAL_ROUTED,
  ENTRY_SPAN_ERR,
  ENTRY_SPAN_EXCEPTION,
  ENTRY_SPAN_OK,
  ENTRY_SPAN_RETRY,
  ENTRY_SPAN_START,
  ENTRY_TRACE,
  ENTRY_WARN,
  getValidityBitKernel,
  hashUtf8SliceKernel,
  META_BATCH_SEQ,
  META_CAPACITY,
  META_FLUSH_WATERMARK,
  META_NEXT_SPAN_ID,
  META_OPEN_COUNT,
  META_ROW_COUNT,
  META_STRING_BYTES,
  META_STRING_COUNT,
  reserveArenaRowKernel,
  setValidityBitKernel,
  writeArenaCoreRowKernel,
} from './kernels.js';

// ── Entry Type String Table (exact 1:1 match with systemSchema.ts 0..26) ─────

export type SpanEntryKind =
  | 'span-start'
  | 'span-ok'
  | 'span-err'
  | 'span-exception'
  | 'span-retry'
  | 'trace'
  | 'debug'
  | 'info'
  | 'warn'
  | 'error'
  | 'ff-access'
  | 'ff-usage'
  | 'period-start'
  | 'op-invocations'
  | 'op-errors'
  | 'op-exceptions'
  | 'op-duration-total'
  | 'op-duration-ok'
  | 'op-duration-err'
  | 'op-duration-min'
  | 'op-duration-max'
  | 'buffer-writes'
  | 'buffer-spans'
  | 'buffer-capacity'
  | 'signal-admitted'
  | 'signal-routed';

export const ENTRY_TYPE_NAMES: readonly ('' | SpanEntryKind)[] = [
  '',
  'span-start',
  'span-ok',
  'span-err',
  'span-exception',
  'span-retry',
  'trace',
  'debug',
  'info',
  'warn',
  'error',
  'ff-access',
  'ff-usage',
  'period-start',
  'op-invocations',
  'op-errors',
  'op-exceptions',
  'op-duration-total',
  'op-duration-ok',
  'op-duration-err',
  'op-duration-min',
  'op-duration-max',
  'buffer-writes',
  'buffer-spans',
  'buffer-capacity',
  'signal-admitted',
  'signal-routed',
];

export function entryKindToCode(kind: SpanEntryKind): Int32 {
  switch (kind) {
    case 'span-start':
      return ENTRY_SPAN_START;
    case 'span-ok':
      return ENTRY_SPAN_OK;
    case 'span-err':
      return ENTRY_SPAN_ERR;
    case 'span-exception':
      return ENTRY_SPAN_EXCEPTION;
    case 'span-retry':
      return ENTRY_SPAN_RETRY;
    case 'trace':
      return ENTRY_TRACE;
    case 'debug':
      return ENTRY_DEBUG;
    case 'info':
      return ENTRY_INFO;
    case 'warn':
      return ENTRY_WARN;
    case 'error':
      return ENTRY_ERROR;
    case 'ff-access':
      return ENTRY_FF_ACCESS;
    case 'ff-usage':
      return ENTRY_FF_USAGE;
    case 'period-start':
      return ENTRY_PERIOD_START;
    case 'op-invocations':
      return ENTRY_OP_INVOCATIONS;
    case 'op-errors':
      return ENTRY_OP_ERRORS;
    case 'op-exceptions':
      return ENTRY_OP_EXCEPTIONS;
    case 'op-duration-total':
      return ENTRY_OP_DURATION_TOTAL;
    case 'op-duration-ok':
      return ENTRY_OP_DURATION_OK;
    case 'op-duration-err':
      return ENTRY_OP_DURATION_ERR;
    case 'op-duration-min':
      return ENTRY_OP_DURATION_MIN;
    case 'op-duration-max':
      return ENTRY_OP_DURATION_MAX;
    case 'buffer-writes':
      return ENTRY_BUFFER_WRITES;
    case 'buffer-spans':
      return ENTRY_BUFFER_SPANS;
    case 'buffer-capacity':
      return ENTRY_BUFFER_CAPACITY;
    case 'signal-admitted':
      return ENTRY_SIGNAL_ADMITTED;
    case 'signal-routed':
      return ENTRY_SIGNAL_ROUTED;
  }
}

export function entryCodeToKind(code: Int32): SpanEntryKind | '' {
  const c = code | 0;
  if (c >= 1 && c < ENTRY_TYPE_NAMES.length) {
    return ENTRY_TYPE_NAMES[c];
  }
  return '';
}

// ── UTF-8 Encoder / Decoder Singletons & Constructor Bounds ──────────────────

const UTF8_ENCODER = new TextEncoder();
const UTF8_DECODER = new TextDecoder('utf-8');

const MAX_ARENA_CAPACITY = 0x1fff_ffff;
const MAX_STRING_BYTES = 0x3fff_ffff;
const MAX_STRING_COUNT = 0x0fff_ffff;
const MAX_OPEN_SPANS = 0x0fff_ffff;
const MAX_FIXED_BYTE_WIDTH = 65_536;
const U64_MASK = 0xffff_ffff_ffff_ffffn;

function assertPositiveBoundedInt(name: string, value: number, max: number): Int32 {
  if (!Number.isInteger(value) || value <= 0 || value > max) {
    throw new RangeError(`${name} must be an integer in [1..${max}], got ${String(value)}`);
  }
  return value | 0;
}

// Per-process entropy + monotonic bijection (SplitMix64) so every default-constructed
// SpanArena gets a unique, non-zero 64-bit thread_id (per `specs/lmao/01b4_span_identity.md`).
let processThreadSeed: bigint | null = null;
let nextDefaultThreadSeq = 0n;

function initProcessThreadSeed(): bigint {
  if (processThreadSeed !== null) {
    return processThreadSeed;
  }
  const bytes = new Uint8Array(8);
  if (typeof globalThis.crypto !== 'undefined' && typeof globalThis.crypto.getRandomValues === 'function') {
    globalThis.crypto.getRandomValues(bytes);
  } else {
    const now = BigInt(Date.now());
    const r0 = Math.floor(Math.random() * 0x1_0000_0000) >>> 0;
    const r1 = Math.floor(Math.random() * 0x1_0000_0000) >>> 0;
    const mixed = ((now << 32n) ^ (BigInt(r0) << 32n) ^ BigInt(r1)) & U64_MASK;
    for (let i = 0; i < 8; i += 1) {
      bytes[i] = Number((mixed >> BigInt(i * 8)) & 0xffn);
    }
  }
  let seed = 0n;
  for (let i = 0; i < 8; i += 1) {
    seed |= BigInt(bytes[i]) << BigInt(i * 8);
  }
  processThreadSeed = seed & U64_MASK;
  return processThreadSeed;
}

function splitMix64(x: bigint): bigint {
  let z = (x + 0x9e3779b97f4a7c15n) & U64_MASK;
  z = ((z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n) & U64_MASK;
  z = ((z ^ (z >> 27n)) * 0x94d049bb133111ebn) & U64_MASK;
  return (z ^ (z >> 31n)) & U64_MASK;
}

/** Generate a unique non-zero 64-bit `thread_id` for a `SpanArena` instance (startup phase). */
export function generateArenaThreadId(): bigint {
  const seed = initProcessThreadSeed();
  while (true) {
    nextDefaultThreadSeq = (nextDefaultThreadSeq + 1n) & U64_MASK;
    const candidate = splitMix64((seed + ((nextDefaultThreadSeq * 0x9e3779b97f4a7c15n) & U64_MASK)) & U64_MASK);
    if (candidate !== 0n) {
      return candidate;
    }
  }
}

// ── Flat Deduplicating UTF-8 String Slab ─────────────────────────────────────

/**
 * Deduplicating UTF-8 string interning slab backed by flat typed arrays:
 *   - **startup**: allocates `bytes`, `offsets`, open-addressing `buckets`, and the 4096-byte `scratch`
 *   - **warmed entry write**: `intern()` encodes a string of at most 4096 UTF-8 bytes into `scratch`
 *     and allocates no byte array for it (`encodeInto` still returns its small result record)
 *   - **overflow/slow path**: a longer string is encoded by `TextEncoder.encode()` into a temporary array
 */
export class Utf8StringSlab {
  readonly bytes: Uint8Array;
  readonly offsets: Int32Array;
  readonly buckets: Int32Array;
  readonly maxStrings: Int32;
  readonly bucketMask: Int32;
  readonly scratch: Uint8Array;
  count: Int32 = 0;
  byteLen: Int32 = 0;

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
  }

  /** Intern UTF-8 bytes from `src[srcOff .. srcOff + srcLen)`. Returns string ID (`>= 0`) or `-1` on OOM. */
  internBytes(src: Uint8Array, srcOff: Int32, srcLen: Int32): Int32 {
    const off = srcOff | 0;
    const len = srcLen | 0;
    const h = hashUtf8SliceKernel(src, off, len);
    const mask = this.bucketMask;
    let slot = h & mask;
    while (true) {
      const existing = this.buckets[slot] | 0;
      if (existing === -1) {
        break;
      }
      const eStart = this.offsets[existing] | 0;
      const eLen = ((this.offsets[(existing + 1) | 0] | 0) - eStart) | 0;
      if (eLen === len && bytesEqualSliceKernel(this.bytes, eStart, src, off, len) === 1) {
        return existing;
      }
      slot = (slot + 1) & mask;
    }
    if (this.count >= this.maxStrings || ((this.byteLen + len) | 0) > this.bytes.length) {
      return -1;
    }
    const id = this.count | 0;
    const dstOff = this.byteLen | 0;
    for (let i = 0; i < len; i = (i + 1) | 0) {
      this.bytes[(dstOff + i) | 0] = src[(off + i) | 0];
    }
    this.byteLen = (dstOff + len) | 0;
    this.offsets[(id + 1) | 0] = this.byteLen;
    this.buckets[slot] = id;
    this.count = (id + 1) | 0;
    return id;
  }

  /** Intern a JS string into the UTF-8 slab, encoding through `scratch` whenever its UTF-8 form fits there. */
  intern(text: string): Int32 {
    // UTF-8 never has fewer bytes than the string has UTF-16 units, so a longer string cannot fit.
    if (text.length <= this.scratch.length) {
      const encoded = UTF8_ENCODER.encodeInto(text, this.scratch);
      if (encoded.read === text.length) {
        return this.internBytes(this.scratch, 0, encoded.written | 0);
      }
    }
    const buf = UTF8_ENCODER.encode(text);
    return this.internBytes(buf, 0, buf.length | 0);
  }

  /** Borrow the UTF-8 byte view for interned string `id`. */
  bytesOf(id: Int32): Uint8Array {
    const i = id | 0;
    return this.bytes.subarray(this.offsets[i] | 0, this.offsets[(i + 1) | 0] | 0);
  }

  /** Decode interned string `id` to JS string (cold/test path). */
  decode(id: Int32): string {
    return UTF8_DECODER.decode(this.bytesOf(id));
  }

  reset(): void {
    this.count = 0;
    this.byteLen = 0;
    this.offsets[0] = 0;
    this.buckets.fill(-1);
  }
}

// ── Attribute Column Descriptors ─────────────────────────────────────────────

export type ArenaAttrKind = 'utf8' | 'dict_u32' | 'f64' | 'i64' | 'u32' | 'bool' | 'fixed_binary' | 'timestamp_ns';

export interface ArenaAttrSpec {
  readonly name: string;
  readonly kind: ArenaAttrKind;
  readonly byteWidth?: number;
}

export interface ArenaAttrColumn {
  readonly name: string;
  readonly kind: ArenaAttrKind;
  readonly byteWidth: number;
  readonly valid: Uint8Array;
  readonly u32Values?: Uint32Array;
  readonly f64Values?: Float64Array;
  readonly i64Values?: BigInt64Array;
  readonly boolBitmap?: Uint8Array;
  readonly fixedBytes?: Uint8Array;
}

export interface SpanArenaOptions {
  readonly capacity?: number;
  readonly threadId?: bigint;
  readonly stringBytes?: number;
  readonly maxStrings?: number;
  readonly maxOpenSpans?: number;
  readonly attributes?: readonly ArenaAttrSpec[];
}

export interface OpenSpanRecord {
  readonly spanId: number;
  readonly startRow: number;
  readonly traceId: string;
  readonly threadId: bigint;
  readonly parentThreadId: bigint;
  readonly parentSpanId: number;
  readonly hasParent: boolean;
  readonly name: string;
  readonly startNs: bigint;
  readonly packageName: string | null;
  readonly packageFile: string | null;
  readonly gitSha: string | null;
  readonly line: number;
}

export interface ArenaBatchSlice {
  readonly startRow: number;
  readonly endRow: number;
  readonly rowCount: number;
  readonly batchSeq: number;
  readonly restatedOpenCount: number;
}

export interface ArenaError {
  readonly code:
    | 'ARENA_FULL'
    | 'STRING_SLAB_FULL'
    | 'OPEN_TABLE_FULL'
    | 'SPAN_ID_EXHAUSTED'
    | 'UNFLUSHED_ROWS'
    | 'UNKNOWN_SPAN'
    | 'UNKNOWN_ATTR'
    | 'ATTR_TYPE_MISMATCH';
  readonly message: string;
}

export type ArenaResult<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error: ArenaError };

function arenaOk<T>(value: T): ArenaResult<T> {
  return { ok: true, value };
}

function arenaErr<T>(code: ArenaError['code'], message: string): ArenaResult<T> {
  return { ok: false, error: { code, message } };
}

// ── Flat Typed Span Arena ────────────────────────────────────────────────────

export class SpanArena {
  readonly meta: Int32Array;
  readonly capacity: Int32;
  readonly threadId: bigint;

  // Core flat columnar slabs
  readonly timestamps: BigInt64Array;
  readonly traceIdIds: Uint32Array;
  readonly threadIds: BigUint64Array;
  readonly spanIds: Uint32Array;
  readonly parentThreadIds: BigUint64Array;
  readonly parentSpanIds: Uint32Array;
  readonly parentValid: Uint8Array;
  readonly entryTypes: Uint8Array;
  readonly packageNameIds: Uint32Array;
  readonly packageNameValid: Uint8Array;
  readonly packageFileIds: Uint32Array;
  readonly packageFileValid: Uint8Array;
  readonly gitShaIds: Uint32Array;
  readonly gitShaValid: Uint8Array;
  readonly messageIds: Uint32Array;
  readonly messageValid: Uint8Array;
  readonly lines: Uint32Array;

  // Interned UTF-8 string slab
  readonly strings: Utf8StringSlab;

  // Typed schema attribute columns
  readonly attrColumns: readonly ArenaAttrColumn[];
  readonly attrByName: ReadonlyMap<string, number>;

  // Open-span flat table: parallel typed arrays allocated at startup; an open span is a slot index.
  readonly maxOpenSpans: Int32;
  readonly openActive: Uint8Array;
  readonly openSpanIds: Uint32Array;
  readonly openStartRows: Int32Array;
  readonly openStartBatchSeq: Int32Array;
  readonly openTraceIdIds: Uint32Array;
  readonly openThreadIds: BigUint64Array;
  readonly openParentThreadIds: BigUint64Array;
  readonly openParentSpanIds: Uint32Array;
  readonly openHasParent: Uint8Array;
  readonly openNameIds: Uint32Array;
  readonly openStartNs: BigInt64Array;
  readonly openPkgNameIds: Int32Array;
  readonly openPkgFileIds: Int32Array;
  readonly openGitShaIds: Int32Array;
  readonly openLines: Uint32Array;

  constructor(options: SpanArenaOptions = {}) {
    const cap = assertPositiveBoundedInt('capacity', options.capacity ?? 4096, MAX_ARENA_CAPACITY);
    const maxOpen = assertPositiveBoundedInt('maxOpenSpans', options.maxOpenSpans ?? 1024, MAX_OPEN_SPANS);
    const stringBytes = assertPositiveBoundedInt('stringBytes', options.stringBytes ?? 262_144, MAX_STRING_BYTES);
    const maxStrings = assertPositiveBoundedInt('maxStrings', options.maxStrings ?? 8192, MAX_STRING_COUNT);
    if (options.threadId !== undefined && (options.threadId <= 0n || options.threadId > U64_MASK)) {
      throw new RangeError(`threadId must be a non-zero uint64, got ${options.threadId.toString()}`);
    }
    const bmpBytes = bitmapByteLenKernel(cap);
    this.capacity = cap;
    this.threadId = options.threadId ?? generateArenaThreadId();

    this.meta = new Int32Array(8);
    this.meta[META_ROW_COUNT] = 0;
    this.meta[META_CAPACITY] = cap;
    this.meta[META_NEXT_SPAN_ID] = 1;
    this.meta[META_FLUSH_WATERMARK] = 0;
    this.meta[META_STRING_BYTES] = 0;
    this.meta[META_STRING_COUNT] = 0;
    this.meta[META_OPEN_COUNT] = 0;
    this.meta[META_BATCH_SEQ] = 0;

    this.timestamps = new BigInt64Array(cap);
    this.traceIdIds = new Uint32Array(cap);
    this.threadIds = new BigUint64Array(cap);
    this.spanIds = new Uint32Array(cap);
    this.parentThreadIds = new BigUint64Array(cap);
    this.parentSpanIds = new Uint32Array(cap);
    this.parentValid = new Uint8Array(bmpBytes);
    this.entryTypes = new Uint8Array(cap);
    this.packageNameIds = new Uint32Array(cap);
    this.packageNameValid = new Uint8Array(bmpBytes);
    this.packageFileIds = new Uint32Array(cap);
    this.packageFileValid = new Uint8Array(bmpBytes);
    this.gitShaIds = new Uint32Array(cap);
    this.gitShaValid = new Uint8Array(bmpBytes);
    this.messageIds = new Uint32Array(cap);
    this.messageValid = new Uint8Array(bmpBytes);
    this.lines = new Uint32Array(cap);

    this.strings = new Utf8StringSlab(stringBytes, maxStrings);

    const attrList: ArenaAttrColumn[] = [];
    const attrMap = new Map<string, number>();
    for (const spec of options.attributes ?? []) {
      const idx = attrList.length;
      const bw =
        spec.kind === 'fixed_binary'
          ? assertPositiveBoundedInt(`attribute '${spec.name}' byteWidth`, spec.byteWidth ?? 8, MAX_FIXED_BYTE_WIDTH)
          : (spec.byteWidth ?? 8);
      if (spec.kind === 'fixed_binary' && cap * bw > 0x7fff_ffff) {
        throw new RangeError(`attribute '${spec.name}' buffer size (${cap} * ${bw}) exceeds Int32 limit`);
      }
      const col: ArenaAttrColumn = {
        name: spec.name,
        kind: spec.kind,
        byteWidth: bw,
        valid: new Uint8Array(bmpBytes),
        u32Values:
          spec.kind === 'utf8' || spec.kind === 'dict_u32' || spec.kind === 'u32' ? new Uint32Array(cap) : undefined,
        f64Values: spec.kind === 'f64' ? new Float64Array(cap) : undefined,
        i64Values: spec.kind === 'i64' || spec.kind === 'timestamp_ns' ? new BigInt64Array(cap) : undefined,
        boolBitmap: spec.kind === 'bool' ? new Uint8Array(bmpBytes) : undefined,
        fixedBytes: spec.kind === 'fixed_binary' ? new Uint8Array(cap * bw) : undefined,
      };
      attrList.push(col);
      attrMap.set(spec.name, idx);
    }
    this.attrColumns = attrList;
    this.attrByName = attrMap;

    this.maxOpenSpans = maxOpen;
    this.openActive = new Uint8Array(maxOpen);
    this.openSpanIds = new Uint32Array(maxOpen);
    this.openStartRows = new Int32Array(maxOpen);
    this.openStartBatchSeq = new Int32Array(maxOpen);
    this.openTraceIdIds = new Uint32Array(maxOpen);
    this.openThreadIds = new BigUint64Array(maxOpen);
    this.openParentThreadIds = new BigUint64Array(maxOpen);
    this.openParentSpanIds = new Uint32Array(maxOpen);
    this.openHasParent = new Uint8Array(maxOpen);
    this.openNameIds = new Uint32Array(maxOpen);
    this.openStartNs = new BigInt64Array(maxOpen);
    this.openPkgNameIds = new Int32Array(maxOpen);
    this.openPkgFileIds = new Int32Array(maxOpen);
    this.openGitShaIds = new Int32Array(maxOpen);
    this.openLines = new Uint32Array(maxOpen);
  }

  get rowCount(): number {
    return this.meta[META_ROW_COUNT] | 0;
  }

  get flushWatermark(): number {
    return this.meta[META_FLUSH_WATERMARK] | 0;
  }

  get unflushedRowCount(): number {
    return ((this.meta[META_ROW_COUNT] | 0) - (this.meta[META_FLUSH_WATERMARK] | 0)) | 0;
  }

  get batchSeq(): number {
    return this.meta[META_BATCH_SEQ] | 0;
  }

  get openSpanCount(): number {
    return this.meta[META_OPEN_COUNT] | 0;
  }

  internString(value: string): Int32 {
    const id = this.strings.intern(value);
    this.meta[META_STRING_BYTES] = this.strings.byteLen;
    this.meta[META_STRING_COUNT] = this.strings.count;
    return id;
  }

  private findOpenSlot(spanId: Int32): Int32 {
    const target = spanId | 0;
    for (let i = 0; i < this.maxOpenSpans; i = (i + 1) | 0) {
      if (this.openActive[i] !== 0 && (this.openSpanIds[i] | 0) === target) {
        return i;
      }
    }
    return -1;
  }

  private allocOpenSlot(): Int32 {
    for (let i = 0; i < this.maxOpenSpans; i = (i + 1) | 0) {
      if (this.openActive[i] === 0) {
        return i;
      }
    }
    return -1;
  }

  private clearRowAttrs(row: Int32): void {
    const cols = this.attrColumns;
    for (let i = 0; i < cols.length; i = (i + 1) | 0) {
      setValidityBitKernel(cols[i].valid, row, 0);
    }
  }

  private copyRowAttrs(srcRow: Int32, dstRow: Int32): void {
    const cols = this.attrColumns;
    for (let i = 0; i < cols.length; i = (i + 1) | 0) {
      const col = cols[i];
      const valid = getValidityBitKernel(col.valid, srcRow);
      setValidityBitKernel(col.valid, dstRow, valid);
      if (valid === 0) {
        continue;
      }
      if (col.u32Values !== undefined) {
        col.u32Values[dstRow] = col.u32Values[srcRow];
      } else if (col.f64Values !== undefined) {
        col.f64Values[dstRow] = col.f64Values[srcRow];
      } else if (col.i64Values !== undefined) {
        col.i64Values[dstRow] = col.i64Values[srcRow];
      } else if (col.boolBitmap !== undefined) {
        setValidityBitKernel(col.boolBitmap, dstRow, getValidityBitKernel(col.boolBitmap, srcRow));
      } else if (col.fixedBytes !== undefined) {
        const bw = col.byteWidth | 0;
        const sOff = (srcRow * bw) | 0;
        const dOff = (dstRow * bw) | 0;
        for (let b = 0; b < bw; b = (b + 1) | 0) {
          col.fixedBytes[(dOff + b) | 0] = col.fixedBytes[(sOff + b) | 0];
        }
      }
    }
  }

  /**
   * Open a new span: allocates a span ID, writes its `span-start` row into the flat slab,
   * and registers it in the open-span table. Returns `{ spanId, row }`.
   */
  openSpan(params: {
    readonly traceId: string;
    readonly name: string;
    readonly timestampNs: bigint;
    readonly threadId?: bigint;
    readonly parentThreadId?: bigint | null;
    readonly parentSpanId?: number | null;
    readonly packageName?: string | null;
    readonly packageFile?: string | null;
    readonly gitSha?: string | null;
    readonly line?: number;
  }): ArenaResult<{ readonly spanId: number; readonly row: number }> {
    const openSlot = this.allocOpenSlot();
    if (openSlot < 0) {
      return arenaErr('OPEN_TABLE_FULL', `open span table full (max ${this.maxOpenSpans})`);
    }
    const traceIdIdx = this.internString(params.traceId);
    if (traceIdIdx < 0) {
      return arenaErr('STRING_SLAB_FULL', 'UTF-8 string slab full while interning trace_id');
    }
    const nameIdx = this.internString(params.name);
    if (nameIdx < 0) {
      return arenaErr('STRING_SLAB_FULL', 'UTF-8 string slab full while interning span name');
    }
    const pkgNameIdx = params.packageName != null ? this.internString(params.packageName) : -1;
    const pkgFileIdx = params.packageFile != null ? this.internString(params.packageFile) : -1;
    const gitShaIdx = params.gitSha != null ? this.internString(params.gitSha) : -1;
    if (
      (params.packageName != null && pkgNameIdx < 0) ||
      (params.packageFile != null && pkgFileIdx < 0) ||
      (params.gitSha != null && gitShaIdx < 0)
    ) {
      return arenaErr('STRING_SLAB_FULL', 'UTF-8 string slab full while interning source metadata');
    }

    const nextSpanIdPreview = this.meta[META_NEXT_SPAN_ID] | 0;
    if (nextSpanIdPreview <= 0 || nextSpanIdPreview >= 0x7fff_ffff) {
      return arenaErr('SPAN_ID_EXHAUSTED', 'thread-local span_id counter exhausted');
    }
    const row = reserveArenaRowKernel(this.meta);
    if (row < 0) {
      return arenaErr('ARENA_FULL', `span arena full (capacity ${this.capacity})`);
    }
    const spanId = allocateSpanIdKernel(this.meta);
    if (spanId < 0) {
      this.meta[META_ROW_COUNT] = row;
      return arenaErr('SPAN_ID_EXHAUSTED', 'thread-local span_id counter exhausted');
    }
    const tid = params.threadId ?? this.threadId;
    const hasParent = params.parentSpanId != null && params.parentSpanId !== 0 ? 1 : 0;
    const ptid = hasParent !== 0 ? (params.parentThreadId ?? tid) : 0n;
    const psid = hasParent !== 0 ? (params.parentSpanId ?? 0) | 0 : 0;
    const line = (params.line ?? 0) | 0;

    writeArenaCoreRowKernel(
      row,
      this.timestamps,
      this.traceIdIds,
      this.threadIds,
      this.spanIds,
      this.parentThreadIds,
      this.parentSpanIds,
      this.parentValid,
      this.entryTypes,
      this.packageNameIds,
      this.packageNameValid,
      this.packageFileIds,
      this.packageFileValid,
      this.gitShaIds,
      this.gitShaValid,
      this.messageIds,
      this.messageValid,
      this.lines,
      params.timestampNs,
      traceIdIdx,
      tid,
      spanId,
      ptid,
      psid,
      hasParent,
      ENTRY_SPAN_START,
      pkgNameIdx,
      pkgFileIdx,
      gitShaIdx,
      nameIdx,
      line,
    );
    this.clearRowAttrs(row);

    this.openActive[openSlot] = 1;
    this.openSpanIds[openSlot] = spanId;
    this.openStartRows[openSlot] = row;
    this.openStartBatchSeq[openSlot] = this.meta[META_BATCH_SEQ] | 0;
    this.openTraceIdIds[openSlot] = traceIdIdx;
    this.openThreadIds[openSlot] = tid;
    this.openParentThreadIds[openSlot] = ptid;
    this.openParentSpanIds[openSlot] = psid;
    this.openHasParent[openSlot] = hasParent;
    this.openNameIds[openSlot] = nameIdx;
    this.openStartNs[openSlot] = params.timestampNs;
    this.openPkgNameIds[openSlot] = pkgNameIdx;
    this.openPkgFileIds[openSlot] = pkgFileIdx;
    this.openGitShaIds[openSlot] = gitShaIdx;
    this.openLines[openSlot] = line;
    this.meta[META_OPEN_COUNT] = ((this.meta[META_OPEN_COUNT] | 0) + 1) | 0;

    return arenaOk({ spanId, row });
  }

  /**
   * Append a log/note row (`info`, `warn`, `error`, `trace`, `debug`, `tag`) to an open span.
   */
  appendRow(params: {
    readonly spanId: number;
    readonly kind: Exclude<SpanEntryKind, 'span-start' | 'span-ok' | 'span-err' | 'span-exception'>;
    readonly timestampNs: bigint;
    readonly message?: string | null;
    readonly line?: number;
  }): ArenaResult<number> {
    const slot = this.findOpenSlot(params.spanId | 0);
    if (slot < 0) {
      return arenaErr('UNKNOWN_SPAN', `span ${params.spanId} is not open`);
    }
    const msgIdx = params.message != null ? this.internString(params.message) : -1;
    if (params.message != null && msgIdx < 0) {
      return arenaErr('STRING_SLAB_FULL', 'UTF-8 string slab full while interning message');
    }
    const row = reserveArenaRowKernel(this.meta);
    if (row < 0) {
      return arenaErr('ARENA_FULL', `span arena full (capacity ${this.capacity})`);
    }
    writeArenaCoreRowKernel(
      row,
      this.timestamps,
      this.traceIdIds,
      this.threadIds,
      this.spanIds,
      this.parentThreadIds,
      this.parentSpanIds,
      this.parentValid,
      this.entryTypes,
      this.packageNameIds,
      this.packageNameValid,
      this.packageFileIds,
      this.packageFileValid,
      this.gitShaIds,
      this.gitShaValid,
      this.messageIds,
      this.messageValid,
      this.lines,
      params.timestampNs,
      this.openTraceIdIds[slot] | 0,
      this.openThreadIds[slot],
      params.spanId | 0,
      this.openParentThreadIds[slot],
      this.openParentSpanIds[slot] | 0,
      this.openHasParent[slot] | 0,
      entryKindToCode(params.kind),
      this.openPkgNameIds[slot] | 0,
      this.openPkgFileIds[slot] | 0,
      this.openGitShaIds[slot] | 0,
      msgIdx,
      (params.line ?? this.openLines[slot]) | 0,
    );
    this.clearRowAttrs(row);
    return arenaOk(row);
  }

  /**
   * Finish an open span (`span-ok`, `span-err`, or `span-exception`).
   * If the span started in a previous flushed batch (i.e. `startBatchSeq < currentBatchSeq`),
   * automatically restates its `span-start` row (with its final start-row attributes!) right
   * before the completion row so rotated/windowed readers always see the span's start + end together.
   */
  finishSpan(params: {
    readonly spanId: number;
    readonly outcome: 'span-ok' | 'span-err' | 'span-exception';
    readonly timestampNs: bigint;
    readonly message?: string | null;
    readonly restateStart?: boolean;
  }): ArenaResult<number> {
    const slot = this.findOpenSlot(params.spanId | 0);
    if (slot < 0) {
      return arenaErr('UNKNOWN_SPAN', `span ${params.spanId} is not open`);
    }
    const currentSeq = this.meta[META_BATCH_SEQ] | 0;
    const needRestate = params.restateStart ?? (this.openStartBatchSeq[slot] | 0) < currentSeq;
    const rowsNeeded = needRestate ? 2 : 1;
    if ((this.meta[META_ROW_COUNT] | 0) + rowsNeeded > this.capacity) {
      return arenaErr('ARENA_FULL', `span arena full (capacity ${this.capacity})`);
    }

    const msgIdx = params.message != null ? this.internString(params.message) : -1;
    if (params.message != null && msgIdx < 0) {
      return arenaErr('STRING_SLAB_FULL', 'UTF-8 string slab full while interning end message');
    }

    if (needRestate) {
      const restatedRow = reserveArenaRowKernel(this.meta);
      writeArenaCoreRowKernel(
        restatedRow,
        this.timestamps,
        this.traceIdIds,
        this.threadIds,
        this.spanIds,
        this.parentThreadIds,
        this.parentSpanIds,
        this.parentValid,
        this.entryTypes,
        this.packageNameIds,
        this.packageNameValid,
        this.packageFileIds,
        this.packageFileValid,
        this.gitShaIds,
        this.gitShaValid,
        this.messageIds,
        this.messageValid,
        this.lines,
        this.openStartNs[slot],
        this.openTraceIdIds[slot] | 0,
        this.openThreadIds[slot],
        params.spanId | 0,
        this.openParentThreadIds[slot],
        this.openParentSpanIds[slot] | 0,
        this.openHasParent[slot] | 0,
        ENTRY_SPAN_START,
        this.openPkgNameIds[slot] | 0,
        this.openPkgFileIds[slot] | 0,
        this.openGitShaIds[slot] | 0,
        this.openNameIds[slot] | 0,
        this.openLines[slot] | 0,
      );
      const origStartRow = this.openStartRows[slot] | 0;
      if (origStartRow >= 0 && origStartRow < this.capacity) {
        this.copyRowAttrs(origStartRow, restatedRow);
      } else {
        this.clearRowAttrs(restatedRow);
      }
    }

    const endRow = reserveArenaRowKernel(this.meta);
    writeArenaCoreRowKernel(
      endRow,
      this.timestamps,
      this.traceIdIds,
      this.threadIds,
      this.spanIds,
      this.parentThreadIds,
      this.parentSpanIds,
      this.parentValid,
      this.entryTypes,
      this.packageNameIds,
      this.packageNameValid,
      this.packageFileIds,
      this.packageFileValid,
      this.gitShaIds,
      this.gitShaValid,
      this.messageIds,
      this.messageValid,
      this.lines,
      params.timestampNs,
      this.openTraceIdIds[slot] | 0,
      this.openThreadIds[slot],
      params.spanId | 0,
      this.openParentThreadIds[slot],
      this.openParentSpanIds[slot] | 0,
      this.openHasParent[slot] | 0,
      entryKindToCode(params.outcome),
      this.openPkgNameIds[slot] | 0,
      this.openPkgFileIds[slot] | 0,
      this.openGitShaIds[slot] | 0,
      msgIdx,
      this.openLines[slot] | 0,
    );
    this.clearRowAttrs(endRow);

    this.openActive[slot] = 0;
    this.meta[META_OPEN_COUNT] = ((this.meta[META_OPEN_COUNT] | 0) - 1) | 0;
    return arenaOk(endRow);
  }

  /**
   * Set a typed schema attribute on a specific row (e.g. a span's start row or log row).
   * A dynamic write: the column is found by `name` and the store is chosen by its kind on every call.
   */
  setAttr(row: number, name: string, value: string | number | bigint | boolean | Uint8Array): ArenaResult<void> {
    const colIdx = this.attrByName.get(name);
    if (colIdx === undefined) {
      return arenaErr('UNKNOWN_ATTR', `unknown attribute column '${name}'`);
    }
    const r = row | 0;
    if (r < 0 || r >= this.rowCount) {
      return arenaErr('ARENA_FULL', `row ${r} out of bounds [0..${this.rowCount})`);
    }
    const col = this.attrColumns[colIdx];
    switch (col.kind) {
      case 'utf8':
      case 'dict_u32': {
        if (typeof value !== 'string') {
          return arenaErr('ATTR_TYPE_MISMATCH', `column '${name}' expects string`);
        }
        const id = this.internString(value);
        if (id < 0) {
          return arenaErr('STRING_SLAB_FULL', `UTF-8 string slab full while interning '${name}'`);
        }
        if (col.u32Values !== undefined) {
          col.u32Values[r] = id;
        }
        setValidityBitKernel(col.valid, r, 1);
        return arenaOk(undefined);
      }
      case 'f64': {
        if (typeof value !== 'number') {
          return arenaErr('ATTR_TYPE_MISMATCH', `column '${name}' expects number`);
        }
        if (col.f64Values !== undefined) {
          col.f64Values[r] = value;
        }
        setValidityBitKernel(col.valid, r, 1);
        return arenaOk(undefined);
      }
      case 'i64':
      case 'timestamp_ns': {
        if (typeof value !== 'bigint' && typeof value !== 'number') {
          return arenaErr('ATTR_TYPE_MISMATCH', `column '${name}' expects bigint or integer`);
        }
        if (col.i64Values !== undefined) {
          col.i64Values[r] = typeof value === 'bigint' ? value : BigInt(Math.trunc(value));
        }
        setValidityBitKernel(col.valid, r, 1);
        return arenaOk(undefined);
      }
      case 'u32': {
        if (typeof value !== 'number') {
          return arenaErr('ATTR_TYPE_MISMATCH', `column '${name}' expects uint32 number`);
        }
        if (col.u32Values !== undefined) {
          col.u32Values[r] = value >>> 0;
        }
        setValidityBitKernel(col.valid, r, 1);
        return arenaOk(undefined);
      }
      case 'bool': {
        if (typeof value !== 'boolean') {
          return arenaErr('ATTR_TYPE_MISMATCH', `column '${name}' expects boolean`);
        }
        if (col.boolBitmap !== undefined) {
          setValidityBitKernel(col.boolBitmap, r, value ? 1 : 0);
        }
        setValidityBitKernel(col.valid, r, 1);
        return arenaOk(undefined);
      }
      case 'fixed_binary': {
        if (!(value instanceof Uint8Array) || value.length !== col.byteWidth) {
          return arenaErr('ATTR_TYPE_MISMATCH', `column '${name}' expects Uint8Array(${col.byteWidth})`);
        }
        if (col.fixedBytes !== undefined) {
          const base = (r * col.byteWidth) | 0;
          for (let b = 0; b < col.byteWidth; b = (b + 1) | 0) {
            col.fixedBytes[(base + b) | 0] = value[b];
          }
        }
        setValidityBitKernel(col.valid, r, 1);
        return arenaOk(undefined);
      }
    }
  }

  /**
   * Restate `span-start` rows for all currently open spans (e.g. at the beginning of a rotated
   * incremental file or checkpoint batch) so readers starting at the new batch still see open spans.
   * Atomic on `ARENA_FULL`: pre-checks capacity before appending any row so partial duplicate
   * starts are never written. Returns the number of restated start rows appended.
   */
  restateOpenSpans(): ArenaResult<number> {
    let needed = 0;
    for (let slot = 0; slot < this.maxOpenSpans; slot = (slot + 1) | 0) {
      if (this.openActive[slot] !== 0) {
        needed = (needed + 1) | 0;
      }
    }
    if ((this.meta[META_ROW_COUNT] | 0) + needed > this.capacity) {
      return arenaErr(
        'ARENA_FULL',
        `span arena full while restating ${needed} open span(s) (rows=${this.meta[META_ROW_COUNT] | 0}, capacity=${this.capacity})`,
      );
    }

    let count = 0;
    const currentSeq = this.meta[META_BATCH_SEQ] | 0;
    for (let slot = 0; slot < this.maxOpenSpans; slot = (slot + 1) | 0) {
      if (this.openActive[slot] === 0) {
        continue;
      }
      const row = reserveArenaRowKernel(this.meta);
      if (row < 0) {
        return arenaErr('ARENA_FULL', `span arena full while restating open spans (capacity ${this.capacity})`);
      }
      writeArenaCoreRowKernel(
        row,
        this.timestamps,
        this.traceIdIds,
        this.threadIds,
        this.spanIds,
        this.parentThreadIds,
        this.parentSpanIds,
        this.parentValid,
        this.entryTypes,
        this.packageNameIds,
        this.packageNameValid,
        this.packageFileIds,
        this.packageFileValid,
        this.gitShaIds,
        this.gitShaValid,
        this.messageIds,
        this.messageValid,
        this.lines,
        this.openStartNs[slot],
        this.openTraceIdIds[slot] | 0,
        this.openThreadIds[slot],
        this.openSpanIds[slot] | 0,
        this.openParentThreadIds[slot],
        this.openParentSpanIds[slot] | 0,
        this.openHasParent[slot] | 0,
        ENTRY_SPAN_START,
        this.openPkgNameIds[slot] | 0,
        this.openPkgFileIds[slot] | 0,
        this.openGitShaIds[slot] | 0,
        this.openNameIds[slot] | 0,
        this.openLines[slot] | 0,
      );
      const prevStartRow = this.openStartRows[slot] | 0;
      if (prevStartRow >= 0 && prevStartRow < this.capacity) {
        this.copyRowAttrs(prevStartRow, row);
      } else {
        this.clearRowAttrs(row);
      }
      this.openStartRows[slot] = row;
      this.openStartBatchSeq[slot] = currentSeq;
      count = (count + 1) | 0;
    }
    return arenaOk(count);
  }

  /**
   * Advance the flush-batch watermark cursor and return the flushed row slice `[startRow .. endRow)`.
   * When `restateOpenNow` is true, open spans are restated before advancing the watermark.
   */
  flushBatch(restateOpenNow = false): ArenaResult<ArenaBatchSlice> {
    let restatedOpenCount = 0;
    if (restateOpenNow) {
      const restateRes = this.restateOpenSpans();
      if (!restateRes.ok) {
        return restateRes;
      }
      restatedOpenCount = restateRes.value;
    }
    const startRow = this.meta[META_FLUSH_WATERMARK] | 0;
    const rowCount = advanceWatermarkKernel(this.meta);
    const endRow = (startRow + rowCount) | 0;
    return arenaOk({
      startRow,
      endRow,
      rowCount,
      batchSeq: this.meta[META_BATCH_SEQ] | 0,
      restatedOpenCount,
    });
  }

  /**
   * Compact/reclaim flushed rows and unreferenced interned strings in place (flush phase),
   * preserving surviving open spans' start rows and attributes at the head of the slab.
   * Refuses with `UNFLUSHED_ROWS` without mutating state if `flushWatermark !== rowCount`.
   */
  compactAfterFlush(): ArenaResult<number> {
    const prevRowCount = this.meta[META_ROW_COUNT] | 0;
    const flushWm = this.meta[META_FLUSH_WATERMARK] | 0;
    if (flushWm !== prevRowCount) {
      return arenaErr(
        'UNFLUSHED_ROWS',
        `cannot compact arena with ${prevRowCount - flushWm} unflushed row(s) (watermark=${flushWm}, rowCount=${prevRowCount})`,
      );
    }

    const savedSlots: number[] = [];
    for (let slot = 0; slot < this.maxOpenSpans; slot = (slot + 1) | 0) {
      if (this.openActive[slot] !== 0) {
        savedSlots.push(slot);
      }
    }

    // Sort surviving open spans by ascending source row so `dstRow (i) <= srcRow (oldRow)`
    // holds strictly for every open span and no row's attributes can overwrite another's.
    savedSlots.sort((a, b) => (this.openStartRows[a] | 0) - (this.openStartRows[b] | 0));

    // Step 1: Compact attribute rows downward in ascending source-row order.
    for (let i = 0; i < savedSlots.length; i = (i + 1) | 0) {
      const slot = savedSlots[i];
      const oldRow = this.openStartRows[slot] | 0;
      if (oldRow !== i && oldRow >= 0 && oldRow < this.capacity) {
        this.copyRowAttrs(oldRow, i);
      }
    }

    // Step 2: Reclaim unreferenced strings from flushed closed rows while keeping strings
    // referenced by surviving open spans (and their compacted start-row attributes).
    if (savedSlots.length === 0) {
      this.strings.reset();
      this.meta[META_STRING_BYTES] = 0;
      this.meta[META_STRING_COUNT] = 0;
    } else {
      const liveIds = new Set<number>();
      for (let i = 0; i < savedSlots.length; i = (i + 1) | 0) {
        const slot = savedSlots[i];
        liveIds.add(this.openTraceIdIds[slot] | 0);
        liveIds.add(this.openNameIds[slot] | 0);
        const pkgNameId = this.openPkgNameIds[slot] | 0;
        const pkgFileId = this.openPkgFileIds[slot] | 0;
        const gitShaId = this.openGitShaIds[slot] | 0;
        if (pkgNameId >= 0) liveIds.add(pkgNameId);
        if (pkgFileId >= 0) liveIds.add(pkgFileId);
        if (gitShaId >= 0) liveIds.add(gitShaId);
        for (let c = 0; c < this.attrColumns.length; c = (c + 1) | 0) {
          const col = this.attrColumns[c];
          if (
            (col.kind === 'utf8' || col.kind === 'dict_u32') &&
            col.u32Values !== undefined &&
            getValidityBitKernel(col.valid, i) !== 0
          ) {
            liveIds.add(col.u32Values[i] | 0);
          }
        }
      }

      const sortedLive = Array.from(liveIds).sort((a, b) => a - b);
      const preservedBytes: Uint8Array[] = [];
      for (let k = 0; k < sortedLive.length; k = (k + 1) | 0) {
        preservedBytes.push(this.strings.bytesOf(sortedLive[k]).slice());
      }
      this.strings.reset();
      const remap = new Map<number, Int32>();
      for (let k = 0; k < sortedLive.length; k = (k + 1) | 0) {
        const raw = preservedBytes[k];
        const newId = this.strings.internBytes(raw, 0, raw.byteLength);
        remap.set(sortedLive[k], newId);
      }
      this.meta[META_STRING_BYTES] = this.strings.byteLen;
      this.meta[META_STRING_COUNT] = this.strings.count;

      for (let i = 0; i < savedSlots.length; i = (i + 1) | 0) {
        const slot = savedSlots[i];
        this.openTraceIdIds[slot] = remap.get(this.openTraceIdIds[slot] | 0) ?? 0;
        this.openNameIds[slot] = remap.get(this.openNameIds[slot] | 0) ?? 0;
        const pkgNameId = this.openPkgNameIds[slot] | 0;
        const pkgFileId = this.openPkgFileIds[slot] | 0;
        const gitShaId = this.openGitShaIds[slot] | 0;
        if (pkgNameId >= 0) this.openPkgNameIds[slot] = remap.get(pkgNameId) ?? -1;
        if (pkgFileId >= 0) this.openPkgFileIds[slot] = remap.get(pkgFileId) ?? -1;
        if (gitShaId >= 0) this.openGitShaIds[slot] = remap.get(gitShaId) ?? -1;
        for (let c = 0; c < this.attrColumns.length; c = (c + 1) | 0) {
          const col = this.attrColumns[c];
          if (
            (col.kind === 'utf8' || col.kind === 'dict_u32') &&
            col.u32Values !== undefined &&
            getValidityBitKernel(col.valid, i) !== 0
          ) {
            col.u32Values[i] = remap.get(col.u32Values[i] | 0) ?? 0;
          }
        }
      }
    }

    // Step 3: Rewrite compacted core rows at `0 .. savedSlots.length - 1` using remapped string IDs.
    for (let i = 0; i < savedSlots.length; i = (i + 1) | 0) {
      const slot = savedSlots[i];
      writeArenaCoreRowKernel(
        i,
        this.timestamps,
        this.traceIdIds,
        this.threadIds,
        this.spanIds,
        this.parentThreadIds,
        this.parentSpanIds,
        this.parentValid,
        this.entryTypes,
        this.packageNameIds,
        this.packageNameValid,
        this.packageFileIds,
        this.packageFileValid,
        this.gitShaIds,
        this.gitShaValid,
        this.messageIds,
        this.messageValid,
        this.lines,
        this.openStartNs[slot],
        this.openTraceIdIds[slot] | 0,
        this.openThreadIds[slot],
        this.openSpanIds[slot] | 0,
        this.openParentThreadIds[slot],
        this.openParentSpanIds[slot] | 0,
        this.openHasParent[slot] | 0,
        ENTRY_SPAN_START,
        this.openPkgNameIds[slot] | 0,
        this.openPkgFileIds[slot] | 0,
        this.openGitShaIds[slot] | 0,
        this.openNameIds[slot] | 0,
        this.openLines[slot] | 0,
      );
      this.openStartRows[slot] = i;
      this.openStartBatchSeq[slot] = this.meta[META_BATCH_SEQ] | 0;
    }

    for (let r = savedSlots.length; r < prevRowCount; r = (r + 1) | 0) {
      this.entryTypes[r] = ENTRY_NONE;
      this.clearRowAttrs(r);
    }
    this.meta[META_ROW_COUNT] = savedSlots.length;
    this.meta[META_FLUSH_WATERMARK] = 0;
    this.meta[META_OPEN_COUNT] = savedSlots.length;
    return arenaOk(savedSlots.length);
  }

  /** Snapshot currently open spans for inspection/testing. */
  listOpenSpans(): OpenSpanRecord[] {
    const out: OpenSpanRecord[] = [];
    for (let slot = 0; slot < this.maxOpenSpans; slot = (slot + 1) | 0) {
      if (this.openActive[slot] === 0) {
        continue;
      }
      const pkgNameId = this.openPkgNameIds[slot] | 0;
      const pkgFileId = this.openPkgFileIds[slot] | 0;
      const gitShaId = this.openGitShaIds[slot] | 0;
      out.push({
        spanId: this.openSpanIds[slot],
        startRow: this.openStartRows[slot] | 0,
        traceId: this.strings.decode(this.openTraceIdIds[slot] | 0),
        threadId: this.openThreadIds[slot],
        parentThreadId: this.openParentThreadIds[slot],
        parentSpanId: this.openParentSpanIds[slot],
        hasParent: this.openHasParent[slot] !== 0,
        name: this.strings.decode(this.openNameIds[slot] | 0),
        startNs: this.openStartNs[slot],
        packageName: pkgNameId >= 0 ? this.strings.decode(pkgNameId) : null,
        packageFile: pkgFileId >= 0 ? this.strings.decode(pkgFileId) : null,
        gitSha: gitShaId >= 0 ? this.strings.decode(gitShaId) : null,
        line: this.openLines[slot],
      });
    }
    return out;
  }
}
