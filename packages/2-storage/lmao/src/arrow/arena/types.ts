// Core discriminants, attribute column descriptors, and thread-ID generator for `@smoothbricks/lmao/arrow` arena.
// Zero `node:*` imports.

import type { Acyclic, CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
import {
  ENTRY_BUFFER_CAPACITY,
  ENTRY_BUFFER_SPANS,
  ENTRY_BUFFER_WRITES,
  ENTRY_DEBUG,
  ENTRY_ERROR,
  ENTRY_FF_ACCESS,
  ENTRY_FF_USAGE,
  ENTRY_INFO,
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
} from '../kernels.js';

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

/** @checkfree */
export function entryKindToCode(kind: SpanEntryKind): NoThrow<CheckFree<Steady<Int32>>> {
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
    default:
      return ENTRY_SIGNAL_ROUTED;
  }
}

/** @checkfree */
export function entryCodeToKind(code: Int32): NoThrow<CheckFree<Steady<SpanEntryKind | ''>>> {
  const c = code | 0;
  if (c >= 1 && c < ENTRY_TYPE_NAMES.length) {
    return ENTRY_TYPE_NAMES[c] ?? '';
  }
  return '';
}

export const MAX_ARENA_CAPACITY = 0x1fff_ffff;
export const MAX_STRING_BYTES = 0x3fff_ffff;
export const MAX_STRING_COUNT = 0x0fff_ffff;
export const MAX_OPEN_SPANS = 0x0fff_ffff;
export const MAX_FIXED_BYTE_WIDTH = 65_536;
export const U64_MASK = 0xffff_ffff_ffff_ffffn;

/** @checkfree */
export function assertPositiveBoundedInt(name: string, value: number, max: number): CheckFree<Steady<Int32>> {
  if (!Number.isInteger(value) || value <= 0 || value > max) {
    throw new RangeError(`${name} must be an integer in [1..${max}], got ${String(value)}`);
  }
  return value | 0;
}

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
    seed |= BigInt(bytes[i] ?? 0) << BigInt(i * 8);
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

export type ArenaAttrKind = 'utf8' | 'dict_u32' | 'f64' | 'i64' | 'u32' | 'bool' | 'fixed_binary' | 'timestamp_ns';

export const ATTR_TAG_STRING = 0;
export const ATTR_TAG_F64 = 1;
export const ATTR_TAG_I64 = 2;
export const ATTR_TAG_U32 = 3;
export const ATTR_TAG_BOOL = 4;
export const ATTR_TAG_FIXED_BINARY = 5;

/** @checkfree */
export function attrKindToTag(kind: ArenaAttrKind): NoThrow<CheckFree<Steady<Int32>>> {
  switch (kind) {
    case 'utf8':
    case 'dict_u32':
      return ATTR_TAG_STRING;
    case 'f64':
      return ATTR_TAG_F64;
    case 'i64':
    case 'timestamp_ns':
      return ATTR_TAG_I64;
    case 'u32':
      return ATTR_TAG_U32;
    case 'bool':
      return ATTR_TAG_BOOL;
    case 'fixed_binary':
    default:
      return ATTR_TAG_FIXED_BINARY;
  }
}

export interface ArenaAttrSpec extends Acyclic {
  readonly name: string;
  readonly kind: ArenaAttrKind;
  readonly byteWidth?: number;
}

export interface ArenaAttrColumn extends Acyclic {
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

export interface SpanArenaOptions extends Acyclic {
  readonly capacity?: number;
  readonly threadId?: bigint;
  readonly stringBytes?: number;
  readonly maxStrings?: number;
  readonly maxOpenSpans?: number;
  readonly attributes?: readonly ArenaAttrSpec[];
}

export interface OpenSpanRecord extends Acyclic {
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

export interface ArenaBatchSlice extends Acyclic {
  readonly startRow: number;
  readonly endRow: number;
  readonly rowCount: number;
  readonly batchSeq: number;
  readonly restatedOpenCount: number;
}

export interface ArenaError extends Acyclic {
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

type ArenaResultOk<T> = Acyclic<{ readonly ok: true; readonly value: T }>;
type ArenaResultErr = Acyclic<{ readonly ok: false; readonly error: ArenaError }>;
export type ArenaResult<T> = ArenaResultOk<T> | ArenaResultErr;

/** @checkfree */
export function arenaOk<T>(value: T): NoThrow<CheckFree<ArenaResult<T>>> {
  return { ok: true, value };
}

export function arenaErr<T>(code: ArenaError['code'], message: string): ArenaResult<T> {
  return { ok: false, error: { code, message } };
}
