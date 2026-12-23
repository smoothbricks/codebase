/**
 * Pass-2 `number` (Float64) and `boolean` (bit-packed) user attribute Arrow column
 * materializers with single-pass lazy allocation, 1-slot `_scopeValues` identity cache,
 * and SWAR `countNullsKernel` popcounts.
 */

import { copyBits, setBitRange } from '@smoothbricks/arrow-builder';
import type { Column } from '@uwdata/flechette';
import { bitmapByteLenKernel, countNullsKernel } from '../../../../arrow/kernels.js';
import { makeArrowColumn } from '../../../arrow/flechette.js';
import { combineColumnChunks } from '../../../arrow/utils.js';
import type { AnySpanBuffer } from '../../../types.js';
import {
  ensureValidPrefixBitmap,
  getBooleanScopeValue,
  getNumberScopeValue,
  type RemapsByBuffer,
} from '../../column-builders.js';
import { BOOL_TYPE, FLOAT64_TYPE } from '../../column-builders/layout-and-scope.js';
import {
  fillMissingBooleanSlotsWithScope,
  fillMissingNumericSlotsWithScope,
  resolveBufferSourceName,
} from '../scope-and-dicts.js';

export function appendNumberLane(
  buffers: AnySpanBuffer[],
  totalRows: number,
  fieldName: string,
  arrowFieldName: string,
  remaps: RemapsByBuffer | undefined,
  borrowChunks: boolean,
  getZeroFloat64: () => Float64Array,
  getAllNullValidity: () => Uint8Array,
  fields: string[],
  vectors: Column<unknown>[],
): void {
  const hasRemaps = remaps !== undefined;
  let borrowed: Column<unknown>[] | undefined = borrowChunks ? [] : undefined;
  if (borrowed !== undefined) {
    for (let i = 0; i < buffers.length; i++) {
      const buffer = buffers[i];
      if (buffer === undefined) continue;
      const sourceName = hasRemaps ? resolveBufferSourceName(buffer, fieldName, remaps) : fieldName;
      const column = buffer.getColumnIfAllocated(sourceName);
      const validity = buffer.getNullsIfAllocated(sourceName);
      if (
        (buffer._scopeValues !== undefined && getNumberScopeValue(buffer, sourceName) !== undefined) ||
        !(column instanceof Float64Array) ||
        !(validity instanceof Uint8Array)
      ) {
        borrowed = undefined;
        break;
      }
      borrowed.push(
        makeArrowColumn({
          type: FLOAT64_TYPE,
          length: buffer._writeIndex,
          nullCount: countNullsKernel(validity, buffer._writeIndex | 0),
          values: column.subarray(0, buffer._writeIndex),
          validity: validity.subarray(0, bitmapByteLenKernel(buffer._writeIndex | 0)),
        }),
      );
    }
  }
  if (borrowed !== undefined) {
    vectors.push(combineColumnChunks(borrowed));
    fields.push(arrowFieldName);
    return;
  }

  let allValues: Float64Array | undefined;
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;
  let rowOffset = 0;
  let lastScopeObj: object | undefined;
  let lastScopeVal: number | undefined;

  for (let b = 0; b < buffers.length; b++) {
    const buf = buffers[b];
    if (buf === undefined) continue;
    const count = buf._writeIndex;
    const sourceName = hasRemaps ? resolveBufferSourceName(buf, fieldName, remaps) : fieldName;
    const col = buf.getColumnIfAllocated(sourceName);
    const scopeObj: object | undefined = buf._scopeValues;
    let scopeValue: number | undefined;
    if (scopeObj !== undefined) {
      if (!hasRemaps && scopeObj === lastScopeObj) {
        scopeValue = lastScopeVal;
      } else {
        scopeValue = getNumberScopeValue(buf, sourceName);
        if (!hasRemaps) {
          lastScopeObj = scopeObj;
          lastScopeVal = scopeValue;
        }
      }
    }

    if (col instanceof Float64Array) {
      if (allValues === undefined) {
        allValues = new Float64Array(totalRows);
        if (nullCount > 0) nullBitmap = new Uint8Array((totalRows + 7) >>> 3);
      }
      allValues.set(col.subarray(0, count), rowOffset);
      const srcNulls = buf.getNullsIfAllocated(sourceName);
      if (srcNulls) {
        const bufNulls = countNullsKernel(srcNulls, count | 0);
        if (bufNulls === 0) {
          if (nullBitmap !== undefined && count > 0) {
            setBitRange(nullBitmap, rowOffset, count);
          }
        } else if (scopeValue !== undefined) {
          fillMissingNumericSlotsWithScope(allValues, rowOffset, srcNulls, count, scopeValue);
          if (nullBitmap !== undefined && count > 0) {
            setBitRange(nullBitmap, rowOffset, count);
          }
        } else {
          nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
          copyBits(nullBitmap, rowOffset, srcNulls, 0, count);
          nullCount += bufNulls;
        }
      } else if (scopeValue !== undefined) {
        allValues.fill(scopeValue, rowOffset, rowOffset + count);
        if (nullBitmap !== undefined && count > 0) {
          setBitRange(nullBitmap, rowOffset, count);
        }
      } else if (count > 0) {
        nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
        nullCount += count;
      }
    } else if (scopeValue !== undefined) {
      if (allValues === undefined) {
        allValues = new Float64Array(totalRows);
        if (nullCount > 0) nullBitmap = new Uint8Array((totalRows + 7) >>> 3);
      }
      if (scopeValue !== 0) {
        allValues.fill(scopeValue, rowOffset, rowOffset + count);
      }
      if (nullBitmap !== undefined && count > 0) {
        setBitRange(nullBitmap, rowOffset, count);
      }
    } else if (count > 0) {
      if (allValues !== undefined) {
        nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
      }
      nullCount += count;
    }
    rowOffset += count;
  }

  vectors.push(
    makeArrowColumn({
      type: FLOAT64_TYPE,
      length: totalRows,
      nullCount: allValues === undefined ? totalRows : nullCount,
      values: allValues ?? getZeroFloat64(),
      validity:
        allValues === undefined
          ? totalRows > 0
            ? getAllNullValidity()
            : undefined
          : nullCount > 0
            ? nullBitmap
            : undefined,
    }),
  );
  fields.push(arrowFieldName);
}

export function appendBooleanLane(
  buffers: readonly AnySpanBuffer[],
  totalRows: number,
  fieldName: string,
  arrowFieldName: string,
  remaps: RemapsByBuffer | undefined,
  getZeroBoolBytes: () => Uint8Array,
  getAllNullValidity: () => Uint8Array,
  fields: string[],
  vectors: Column<unknown>[],
): void {
  const hasRemaps = remaps !== undefined;
  let allValues: Uint8Array | undefined;
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;
  let rowOffset = 0;
  let lastScopeObj: object | undefined;
  let lastScopeVal: boolean | undefined;

  for (let b = 0; b < buffers.length; b++) {
    const buf = buffers[b];
    if (buf === undefined) continue;
    const count = buf._writeIndex;
    const sourceName = hasRemaps ? resolveBufferSourceName(buf, fieldName, remaps) : fieldName;
    const col = buf.getColumnIfAllocated(sourceName);
    const scopeObj: object | undefined = buf._scopeValues;
    let scopeValue: boolean | undefined;
    if (scopeObj !== undefined) {
      if (!hasRemaps && scopeObj === lastScopeObj) {
        scopeValue = lastScopeVal;
      } else {
        scopeValue = getBooleanScopeValue(buf, sourceName);
        if (!hasRemaps) {
          lastScopeObj = scopeObj;
          lastScopeVal = scopeValue;
        }
      }
    }

    if (col instanceof Uint8Array) {
      if (allValues === undefined) {
        allValues = new Uint8Array((totalRows + 7) >>> 3);
        if (nullCount > 0) nullBitmap = new Uint8Array((totalRows + 7) >>> 3);
      }
      const srcNulls = buf.getNullsIfAllocated(sourceName);
      if (srcNulls) {
        if (count > 0) {
          copyBits(allValues, rowOffset, col, 0, count);
        }
        const bufNulls = countNullsKernel(srcNulls, count | 0);
        if (bufNulls === 0) {
          if (nullBitmap !== undefined && count > 0) {
            setBitRange(nullBitmap, rowOffset, count);
          }
        } else if (scopeValue !== undefined) {
          fillMissingBooleanSlotsWithScope(allValues, rowOffset, srcNulls, count, scopeValue);
          if (nullBitmap !== undefined && count > 0) {
            setBitRange(nullBitmap, rowOffset, count);
          }
        } else {
          nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
          copyBits(nullBitmap, rowOffset, srcNulls, 0, count);
          nullCount += bufNulls;
        }
      } else if (scopeValue !== undefined) {
        if (scopeValue && count > 0) {
          setBitRange(allValues, rowOffset, count);
        }
        if (nullBitmap !== undefined && count > 0) {
          setBitRange(nullBitmap, rowOffset, count);
        }
      } else if (count > 0) {
        nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
        nullCount += count;
      }
    } else if (scopeValue !== undefined) {
      if (allValues === undefined) {
        allValues = new Uint8Array((totalRows + 7) >>> 3);
        if (nullCount > 0) nullBitmap = new Uint8Array((totalRows + 7) >>> 3);
      }
      if (scopeValue && count > 0) {
        setBitRange(allValues, rowOffset, count);
      }
      if (nullBitmap !== undefined && count > 0) {
        setBitRange(nullBitmap, rowOffset, count);
      }
    } else if (count > 0) {
      if (allValues !== undefined) {
        nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
      }
      nullCount += count;
    }
    rowOffset += count;
  }

  vectors.push(
    makeArrowColumn({
      type: BOOL_TYPE,
      length: totalRows,
      nullCount: allValues === undefined ? totalRows : nullCount,
      values: allValues ?? getZeroBoolBytes(),
      validity:
        allValues === undefined
          ? totalRows > 0
            ? getAllNullValidity()
            : undefined
          : nullCount > 0
            ? nullBitmap
            : undefined,
    }),
  );
  fields.push(arrowFieldName);
}
