import { encodeHexLower } from '@smoothbricks/aspects';
/**
 * TraceId - Branded string type for trace identification
 *
 * @module traceId
 */

//#region smoo/lmao!n/span-identity.trace-id
export const MAX_TRACE_ID_LENGTH = 128;

export type TraceId = string & { readonly __brand: 'TraceId' };

function brandTraceId<S extends string>(value: S): TraceId;
function brandTraceId<S extends string>(value: S): string {
  return value;
}

const NON_ASCII_REGEX = /[^\x20-\x7E]/;

/** 1-slot fast recognition for the most recently minted W3C trace ID. */
let lastMintedTraceId: TraceId | undefined;

export function createTraceId(value: string): TraceId {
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
  if (NON_ASCII_REGEX.test(value)) {
    throw new Error('TraceId must be ASCII printable characters only');
  }
  return brandTraceId(value);
}

export function isValidTraceId(value: unknown): value is TraceId {
  const minted = lastMintedTraceId;
  if (minted !== undefined && value === minted) return true;
  return (
    typeof value === 'string' && value.length > 0 && value.length <= MAX_TRACE_ID_LENGTH && !NON_ASCII_REGEX.test(value)
  );
}

const HEX_DIGITS = '0123456789abcdef';
const HEX_PAIRS: readonly string[] = Array.from(
  { length: 256 },
  (_, i) => `${HEX_DIGITS.charAt(i >>> 4)}${HEX_DIGITS.charAt(i & 15)}`,
);

function hexPairAt(bytes: Uint8Array, idx: number): string {
  return HEX_PAIRS[bytes[idx] ?? 0] ?? '00';
}

function encode16BytesHexAt(bytes: Uint8Array, offset: number): TraceId {
  const hex =
    hexPairAt(bytes, offset) +
    hexPairAt(bytes, offset + 1) +
    hexPairAt(bytes, offset + 2) +
    hexPairAt(bytes, offset + 3) +
    hexPairAt(bytes, offset + 4) +
    hexPairAt(bytes, offset + 5) +
    hexPairAt(bytes, offset + 6) +
    hexPairAt(bytes, offset + 7) +
    hexPairAt(bytes, offset + 8) +
    hexPairAt(bytes, offset + 9) +
    hexPairAt(bytes, offset + 10) +
    hexPairAt(bytes, offset + 11) +
    hexPairAt(bytes, offset + 12) +
    hexPairAt(bytes, offset + 13) +
    hexPairAt(bytes, offset + 14) +
    hexPairAt(bytes, offset + 15);
  return brandTraceId(hex);
}

export function traceIdFromBytes(bytes: Uint8Array): TraceId {
  if (bytes.byteLength >= 16) return encode16BytesHexAt(bytes, 0);
  return brandTraceId(encodeHexLower(bytes));
}

const fillRandomBytes: (bytes: Uint8Array) => Uint8Array = crypto.getRandomValues.bind(crypto);

/**
 * 4,096-byte (256-trace-ID) CSPRNG batch pool: amortizes WebCrypto FFI + OS
 * CSPRNG lock overhead by 256x and eliminates per-trace `new Uint8Array(16)`
 * and `.subarray()` heap allocations while preserving full 128-bit cryptographic entropy.
 */
const ENTROPY_POOL_BYTES = 4096;
const ENTROPY_POOL = new Uint8Array(ENTROPY_POOL_BYTES);
let entropyPoolOffset = ENTROPY_POOL_BYTES;

export function generateTraceId(): TraceId {
  let offset = entropyPoolOffset;
  if (offset >= ENTROPY_POOL_BYTES) {
    fillRandomBytes(ENTROPY_POOL);
    offset = 0;
  }
  entropyPoolOffset = offset + 16;
  const id = encode16BytesHexAt(ENTROPY_POOL, offset);
  lastMintedTraceId = id;
  return id;
}
//#endregion smoo/lmao!n/span-identity.trace-id

//#region smoo/lmao!n/span-identity.external-correlation
export interface SpanIdentity {
  readonly trace_id: TraceId;
  readonly span_id: number;
  readonly thread_id: bigint;
}

export function extractSpanIdentity(buffer: { trace_id: TraceId; span_id: number; thread_id: bigint }): SpanIdentity {
  return {
    trace_id: buffer.trace_id,
    span_id: buffer.span_id,
    thread_id: buffer.thread_id,
  };
}
//#endregion smoo/lmao!n/span-identity.external-correlation
