/**
 * Helper utilities for generated SpanBuffer classes.
 *
 * These are injected into generated code via the `dependencies` mechanism
 * to avoid regenerating identical code for every schema.
 *
 * Note: Generic null bitmap helpers (setNullBit, fillNullBitmapRange) are in
 * @smoothbricks/arrow-builder's bufferHelpers - they're Arrow concepts, not span-specific.
 */

import type { CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
import { copyThreadIdTo } from './threadId.js';

//#region smoo/lmao!n/spanbuffer-layout.helpers
/**
 * Shared TextEncoder instance for traceId encoding.
 * TextEncoder is stateless and thread-safe, so one instance suffices.
 */
export const textEncoder = new TextEncoder();

/**
 * Write spanId bytes (4 bytes, little-endian) to identity buffer.
 *
 * @param identity - Target Uint8Array (identity bytes)
 * @param offset - Byte offset to write at
 * @param spanId - 32-bit span ID
 */
/** @checkfree */
export function writeSpanId(identity: Uint8Array, offset: number, span_id: number): NoThrow<CheckFree<Steady<void>>> {
  identity[offset] = span_id & 0xff;
  identity[offset + 1] = (span_id >> 8) & 0xff;
  identity[offset + 2] = (span_id >> 16) & 0xff;
  identity[offset + 3] = (span_id >> 24) & 0xff;
}

/**
 * Read spanId bytes (4 bytes, little-endian) from identity buffer.
 *
 * @param identity - Source Uint8Array (identity bytes)
 * @param offset - Byte offset to read from
 * @returns 32-bit span ID
 */
/** @checkfree */
export function readSpanId(identity: Uint8Array, offset: number): NoThrow<CheckFree<Steady<Int32>>> {
  return (
    (identity[offset] ?? 0) |
    ((identity[offset + 1] ?? 0) << 8) |
    ((identity[offset + 2] ?? 0) << 16) |
    ((identity[offset + 3] ?? 0) << 24)
  );
}

/**
 * Decode traceId string from identity buffer (root spans only).
 *
 * Format: [length byte][traceId bytes...]
 *
 * @param identity - Source Uint8Array (identity bytes)
 * @param offset - Byte offset where length byte starts
 * @returns Decoded traceId string
 */
/** @checkfree */
export function decodeTraceId(identity: Uint8Array, offset: number): NoThrow<CheckFree<string>> {
  const len: Int32 = identity[offset] ?? 0;
  let str = '';
  for (let i: Int32 = 0; i < len; i = (i + 1) | 0) {
    str += String.fromCharCode(identity[offset + 1 + i] ?? 0);
  }
  return str;
}

/**
 * Helpers object to inject into generated SpanBuffer code.
 */
export const spanBufferHelpers = {
  textEncoder,
  writeSpanId,
  readSpanId,
  decodeTraceId,
  copyThreadIdTo,
} as const;

export type SpanBufferHelpers = typeof spanBufferHelpers;
//#endregion smoo/lmao!n/spanbuffer-layout.helpers
