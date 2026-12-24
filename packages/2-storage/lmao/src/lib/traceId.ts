import type { Acyclic, CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
/**
 * TraceId - Branded string type for trace identification
 *
 * @module traceId
 */

//#region smoo/lmao!n/span-identity.trace-id
export const MAX_TRACE_ID_LENGTH = 128;

export type TraceId = string & { readonly __brand: 'TraceId' };

/** @checkfree */
function brandTraceId<S extends string>(value: S): NoThrow<CheckFree<Steady<TraceId>>>;
function brandTraceId<S extends string>(value: S): string {
  return value;
}

/** @checkfree */
function isPrintableAscii(value: string): NoThrow<CheckFree<Steady<boolean>>> {
  const len: Int32 = value.length | 0;
  for (let i: Int32 = 0; i < len; i = (i + 1) | 0) {
    const code: Int32 = value.charCodeAt(i) | 0;
    if (code < 0x20 || code > 0x7e) return false;
  }
  return true;
}

/** 1-slot fast recognition for the most recently minted W3C trace ID. */
let lastMintedTraceId: TraceId | undefined;

/** @checkfree */
export function createTraceId(value: string): CheckFree<Steady<TraceId>> {
  const minted = lastMintedTraceId;
  if (minted !== undefined && value === minted) return minted;
  if (typeof value !== 'string') {
    throw new Error('TraceId must be a string');
  }
  if (value.length === 0) {
    throw new Error('TraceId cannot be empty');
  }
  if (value.length > MAX_TRACE_ID_LENGTH) {
    throw new Error(`TraceId cannot exceed ${MAX_TRACE_ID_LENGTH} characters`);
  }
  if (!isPrintableAscii(value)) {
    throw new Error('TraceId must be ASCII printable characters only');
  }
  return brandTraceId(value);
}

/** @checkfree @establish Ascii, Utf8, NoC0Control, NonEmpty */
export function isValidTraceId(value: unknown): value is TraceId {
  if (typeof value !== 'string') return false;
  const minted = lastMintedTraceId;
  if (minted !== undefined && value === minted) return true;
  return value.length > 0 && value.length <= MAX_TRACE_ID_LENGTH && isPrintableAscii(value);
}

const HEX_DIGITS = '0123456789abcdef';
const HEX_PAIRS: readonly string[] = Array.from(
  { length: 256 },
  (_, i) => `${HEX_DIGITS.charAt(i >>> 4)}${HEX_DIGITS.charAt(i & 15)}`,
);

/** @checkfree */
function hexPairAt(bytes: Uint8Array, idx: Int32): NoThrow<CheckFree<Steady<string>>> {
  return HEX_PAIRS[bytes[idx] ?? 0] ?? '00';
}

/** @checkfree */
function encode16BytesHexAt(bytes: Uint8Array, offset: Int32): NoThrow<CheckFree<TraceId>> {
  const hex =
    hexPairAt(bytes, offset) +
    hexPairAt(bytes, (offset + 1) | 0) +
    hexPairAt(bytes, (offset + 2) | 0) +
    hexPairAt(bytes, (offset + 3) | 0) +
    hexPairAt(bytes, (offset + 4) | 0) +
    hexPairAt(bytes, (offset + 5) | 0) +
    hexPairAt(bytes, (offset + 6) | 0) +
    hexPairAt(bytes, (offset + 7) | 0) +
    hexPairAt(bytes, (offset + 8) | 0) +
    hexPairAt(bytes, (offset + 9) | 0) +
    hexPairAt(bytes, (offset + 10) | 0) +
    hexPairAt(bytes, (offset + 11) | 0) +
    hexPairAt(bytes, (offset + 12) | 0) +
    hexPairAt(bytes, (offset + 13) | 0) +
    hexPairAt(bytes, (offset + 14) | 0) +
    hexPairAt(bytes, (offset + 15) | 0);
  return brandTraceId(hex);
}

/** @checkfree */
export function traceIdFromBytes(bytes: Uint8Array): NoThrow<CheckFree<TraceId>> {
  const len: Int32 = bytes.byteLength | 0;
  if (len >= 16) return encode16BytesHexAt(bytes, 0);
  let hex = '';
  for (let i: Int32 = 0; i < len; i = (i + 1) | 0) {
    hex += hexPairAt(bytes, i);
  }
  return brandTraceId(hex);
}

/**
 * 4,096-byte (256-trace-ID) CSPRNG batch pool: amortizes WebCrypto FFI + OS
 * CSPRNG lock overhead by 256x and eliminates per-trace `new Uint8Array(16)`
 * and `.subarray()` heap allocations while preserving full 128-bit cryptographic entropy.
 */
const ENTROPY_POOL_BYTES: Int32 = 4096;
const ENTROPY_POOL: Uint8Array<ArrayBuffer> = new Uint8Array(ENTROPY_POOL_BYTES);
let entropyPoolOffset: Int32 = ENTROPY_POOL_BYTES;

/** @checkfree */
export function generateTraceId(): CheckFree<TraceId> {
  let offset: Int32 = entropyPoolOffset;
  if (offset >= ENTROPY_POOL_BYTES) {
    crypto.getRandomValues(ENTROPY_POOL);
    offset = 0;
  }
  entropyPoolOffset = (offset + 16) | 0;
  const id = encode16BytesHexAt(ENTROPY_POOL, offset);
  lastMintedTraceId = id;
  return id;
}
//#endregion smoo/lmao!n/span-identity.trace-id

//#region smoo/lmao!n/span-identity.external-correlation
export interface SpanIdentity extends Acyclic {
  readonly trace_id: TraceId;
  readonly span_id: number;
  readonly thread_id: bigint;
}

/** @checkfree */
export function extractSpanIdentity(buffer: {
  trace_id: TraceId;
  span_id: number;
  thread_id: bigint;
}): NoThrow<CheckFree<Steady<SpanIdentity>>> {
  return {
    trace_id: buffer.trace_id,
    span_id: buffer.span_id,
    thread_id: buffer.thread_id,
  };
}
//#endregion smoo/lmao!n/span-identity.external-correlation
