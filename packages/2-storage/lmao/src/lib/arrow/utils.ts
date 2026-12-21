/**
 * Utility functions for Arrow conversion
 */

import { clearBitRange, copyBits } from '@smoothbricks/arrow-builder';
import { Column } from '@uwdata/flechette';
import { bitmapByteLenKernel, countNullsKernel } from '../../arrow/kernels.js';
import type { AnySpanBuffer } from '../types.js';

type ConcatenatedNullBitmaps = { nullBitmap: Uint8Array | undefined; nullCount: number };

/**
 * Concatenate the validity of `columnName` across a buffer chain. A buffer with a validity
 * bitmap contributes it. One whose column holds values but no bitmap is an eager column,
 * written on every row, so its rows are valid. One with neither never wrote the column — a
 * lazy column allocates both on its first write — so every row of it is null; reading its
 * zeroed index or value lanes as valid would state a value nobody wrote, and a dictionary
 * column's index 0 would point past its empty dictionary.
 */
export function concatenateNullBitmaps(buffers: AnySpanBuffer[], columnName: string): ConcatenatedNullBitmaps {
  let hasAnyNulls = false;
  let totalRows = 0;
  for (let i = 0; i < buffers.length; i++) {
    const buf = buffers[i];
    totalRows += buf._writeIndex;
    if (
      !hasAnyNulls &&
      (buf.getNullsIfAllocated(columnName) !== undefined || buf.getColumnIfAllocated(columnName) === undefined)
    ) {
      hasAnyNulls = true;
    }
  }

  if (!hasAnyNulls) return { nullBitmap: undefined, nullCount: 0 };

  const bitmapBytes = bitmapByteLenKernel(totalRows);
  const nullBitmap = new Uint8Array(bitmapBytes);
  nullBitmap.fill(0xff);

  let rowOffset = 0;
  let nullCount = 0;

  for (let i = 0; i < buffers.length; i++) {
    const buf = buffers[i];
    const sourceBitmap = buf.getNullsIfAllocated(columnName);
    const rowCount = buf._writeIndex;

    if (sourceBitmap) {
      const bufNulls = countNullsKernel(sourceBitmap, rowCount);
      if (bufNulls > 0) {
        copyBits(nullBitmap, rowOffset, sourceBitmap, 0, rowCount);
        nullCount += bufNulls;
      }
    } else if (buf.getColumnIfAllocated(columnName) === undefined) {
      clearBitRange(nullBitmap, rowOffset, rowCount);
      nullCount += rowCount;
    }

    rowOffset += rowCount;
  }

  if (nullCount === 0) return { nullBitmap: undefined, nullCount: 0 };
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
