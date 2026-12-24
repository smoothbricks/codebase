import type { CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';

/**
 * UTF-8 encoding utilities for Arrow string columns.
 */

/**
 * Interface for UTF-8 encoding with optional caching.
 * DictionaryBuilder uses this as fallback for non-interned strings.
 */
export interface Utf8Encoder {
  /** Get UTF-8 byte length without encoding */
  byteLength(str: string): number;

  /** Encode string to UTF-8 */
  encode(str: string): Uint8Array;

  /** Encode directly into buffer at offset, returns bytes written */
  encodeInto(str: string, buffer: Uint8Array, offset: number): number;
}

const encoder = new TextEncoder();

/**
 * Calculate UTF-8 byte length without allocating.
 */
/** @checkfree */
export function utf8ByteLength(str: string): NoThrow<CheckFree<Steady<Int32>>> {
  let bytes: Int32 = 0;
  const len: Int32 = str.length | 0;
  for (let i: Int32 = 0; i < len; i = (i + 1) | 0) {
    const c: Int32 = str.charCodeAt(i) | 0;
    if (c < 0x80) bytes = (bytes + 1) | 0;
    else if (c < 0x800) bytes = (bytes + 2) | 0;
    else if (c < 0xd800 || c >= 0xe000) bytes = (bytes + 3) | 0;
    else {
      // Surrogate pair
      i = (i + 1) | 0;
      bytes = (bytes + 4) | 0;
    }
  }
  return bytes;
}

/**
 * Default UTF-8 encoder - no caching, just TextEncoder.
 */
export const defaultUtf8Encoder: Utf8Encoder = {
  byteLength: utf8ByteLength,

  encode(str: string): Uint8Array {
    return encoder.encode(str);
  },

  encodeInto(str: string, buffer: Uint8Array, offset: number): number {
    const result = encoder.encodeInto(str, buffer.subarray(offset));
    return result.written ?? 0;
  },
};
