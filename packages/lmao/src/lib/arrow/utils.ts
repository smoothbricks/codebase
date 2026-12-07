/**
 * Utility functions for Arrow conversion
 */

import { copyBits } from '@smoothbricks/arrow-builder';
import { Column } from '@uwdata/flechette';
import { bitmapByteLenKernel, countNullsKernel, setValidityBitKernel } from '../../arrow/kernels.js';
import type { AnySpanBuffer } from '../types.js';

const UTF8_ENCODER = new TextEncoder();

type ConcatenatedNullBitmaps = { nullBitmap: Uint8Array | undefined; nullCount: number };

/**
 * Encode an array of strings into a single UTF-8 Uint8Array
 */
export function encodeUtf8Strings(strings: readonly string[]): Uint8Array {
  const encoded = strings.map((s) => UTF8_ENCODER.encode(s));
  const totalLength = encoded.reduce((sum, arr) => sum + arr.length, 0);
  const result = new Uint8Array(totalLength);
  let offset = 0;
  for (const arr of encoded) {
    result.set(arr, offset);
    offset += arr.length;
  }
  return result;
}

/**
 * Calculate UTF-8 byte offsets for an array of strings
 */
export function calculateUtf8Offsets(strings: readonly string[]): Int32Array {
  const offsets = new Int32Array(strings.length + 1);
  offsets[0] = 0;
  for (let i = 0; i < strings.length; i++) {
    const byteLength = UTF8_ENCODER.encode(strings[i]).length;
    offsets[i + 1] = offsets[i] + byteLength;
  }
  return offsets;
}

/**
 * Concatenate Uint8 arrays without type casting.
 */
export function concatenateUint8Arrays(arrays: Uint8Array[]): Uint8Array {
  if (arrays.length === 0) throw new Error('Cannot concatenate empty array list');
  if (arrays.length === 1) return arrays[0];
  const totalLength = arrays.reduce((sum, arr) => sum + arr.length, 0);
  const result = new Uint8Array(totalLength);
  let offset = 0;
  for (const arr of arrays) {
    result.set(arr, offset);
    offset += arr.length;
  }
  return result;
}

/**
 * Concatenate Float64 arrays without type casting.
 */
export function concatenateFloat64Arrays(arrays: Float64Array[]): Float64Array {
  if (arrays.length === 0) throw new Error('Cannot concatenate empty array list');
  if (arrays.length === 1) return arrays[0];
  const totalLength = arrays.reduce((sum, arr) => sum + arr.length, 0);
  const result = new Float64Array(totalLength);
  let offset = 0;
  for (const arr of arrays) {
    result.set(arr, offset);
    offset += arr.length;
  }
  return result;
}

/**
 * Concatenate the validity of `columnName` across a buffer chain. A buffer with a validity
 * bitmap contributes it. One whose column holds values but no bitmap is an eager column,
 * written on every row, so its rows are valid. One with neither never wrote the column — a
 * lazy column allocates both on its first write — so every row of it is null; reading its
 * zeroed index or value lanes as valid would state a value nobody wrote, and a dictionary
 * column's index 0 would point past its empty dictionary.
 */
export function concatenateNullBitmaps(buffers: AnySpanBuffer[], columnName: string): ConcatenatedNullBitmaps {
  const hasAnyNulls = buffers.some(
    (buf) => buf.getNullsIfAllocated(columnName) !== undefined || buf.getColumnIfAllocated(columnName) === undefined,
  );

  if (!hasAnyNulls) return { nullBitmap: undefined, nullCount: 0 };

  const totalRows = buffers.reduce((sum, buf) => sum + buf._writeIndex, 0);
  const bitmapBytes = bitmapByteLenKernel(totalRows);
  const nullBitmap = new Uint8Array(bitmapBytes);
  nullBitmap.fill(0xff); // Default all valid

  let rowOffset = 0;
  let nullCount = 0;

  for (const buf of buffers) {
    const sourceBitmap = buf.getNullsIfAllocated(columnName);
    const rowCount = buf._writeIndex;

    if (sourceBitmap) {
      copyBits(nullBitmap, rowOffset, sourceBitmap, 0, rowCount);
      nullCount += countNullsKernel(sourceBitmap, rowCount);
    } else if (buf.getColumnIfAllocated(columnName) === undefined) {
      for (let row = rowOffset; row < rowOffset + rowCount; row++) {
        setValidityBitKernel(nullBitmap, row, 0);
      }
      nullCount += rowCount;
    }

    rowOffset += rowCount;
  }

  return { nullBitmap, nullCount };
}

/** Combine Arrow-native batches by copying only batch references, never values. */
export function combineColumnChunks(chunks: readonly Column<unknown>[]): Column<unknown> {
  if (chunks.length === 0) throw new Error('Cannot combine an empty Arrow chunk list');
  if (chunks.length === 1) return chunks[0];
  const batches = [];
  for (const chunk of chunks) batches.push(...chunk.data);
  return new Column(batches);
}

/**
 * Get Arrow field name from LMAO field name
 */
export function getArrowFieldName(fieldName: string): string {
  return fieldName;
}
