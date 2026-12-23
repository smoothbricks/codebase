/**
 * Pass-2 `enum`, `bigUint64`, and `binary` user attribute Arrow column materializers
 * plus top-level `appendUserSchemaColumns` dispatcher.
 */

import { copyBits, setBitRange } from '@smoothbricks/arrow-builder';
import type { Column } from '@uwdata/flechette';
import { countNullsKernel } from '../../../../arrow/kernels.js';
import { createUtf8DictionaryType, makeArrowColumn } from '../../../arrow/flechette.js';
import { getArrowFieldName } from '../../../arrow/utils.js';
import type { EnumLookupDescriptor } from '../../../enumMetadata.js';
import type { AnySpanBuffer } from '../../../types.js';
import {
  buildBinaryColumnFromBuffers,
  ensureValidPrefixBitmap,
  getStringScopeValue,
  indexTypeForCount,
  type RemapsByBuffer,
} from '../../column-builders.js';
import { UINT64_TYPE } from '../../column-builders/layout-and-scope.js';
import { fillMissingNumericSlotsWithScope, resolveBufferSourceName } from '../scope-and-dicts.js';
import { appendBooleanLane, appendNumberLane } from './numeric-and-bool-lanes.js';
import { buildSharedStringDictColumn, type PlannedUserColumn } from './string-dict-columns.js';

function appendEnumLane(
  buffers: readonly AnySpanBuffer[],
  totalRows: number,
  fieldName: string,
  arrowFieldName: string,
  descriptor: EnumLookupDescriptor,
  remaps: RemapsByBuffer | undefined,
  getZeroIndices: () => Uint8Array,
  getAllNullValidity: () => Uint8Array,
  fields: string[],
  vectors: Column<unknown>[],
): void {
  const hasRemaps = remaps !== undefined;
  const enumValues = descriptor.values;
  const indexArrayCtor = descriptor.indexArrayConstructor;
  const arrowIndexType = indexTypeForCount(enumValues.length);
  const enumDict = createUtf8DictionaryType(arrowIndexType);
  const dictCol = makeArrowColumn({
    type: enumDict.valueType,
    length: enumValues.length,
    nullCount: 0,
    offsets: descriptor.utf8.offsets,
    values: descriptor.utf8.data,
  });

  let allIndices: Uint8Array | Uint16Array | Uint32Array | undefined;
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;
  let rowOffset = 0;
  let lastScopeObj: object | undefined;
  let lastScopeEncoded: number | undefined;

  for (let b = 0; b < buffers.length; b++) {
    const buf = buffers[b];
    if (buf === undefined) continue;
    const count = buf._writeIndex;
    const sourceName = hasRemaps ? resolveBufferSourceName(buf, fieldName, remaps) : fieldName;
    const col = buf.getColumnIfAllocated(sourceName);
    const scopeObj: object | undefined = buf._scopeValues;
    let scopeEncodedValue: number | undefined;
    if (scopeObj !== undefined) {
      if (!hasRemaps && scopeObj === lastScopeObj) {
        scopeEncodedValue = lastScopeEncoded;
      } else {
        const rawScope = getStringScopeValue(buf, sourceName);
        scopeEncodedValue = rawScope !== undefined ? descriptor.encode(rawScope) : undefined;
        if (!hasRemaps) {
          lastScopeObj = scopeObj;
          lastScopeEncoded = scopeEncodedValue;
        }
      }
    }

    if (col instanceof indexArrayCtor) {
      if (allIndices === undefined) {
        allIndices = new indexArrayCtor(totalRows);
        if (nullCount > 0) nullBitmap = new Uint8Array((totalRows + 7) >>> 3);
      }
      allIndices.set(col.subarray(0, count), rowOffset);
      const srcNulls = buf.getNullsIfAllocated(sourceName);
      if (srcNulls) {
        const bufNulls = countNullsKernel(srcNulls, count | 0);
        if (bufNulls === 0) {
          if (nullBitmap !== undefined && count > 0) {
            setBitRange(nullBitmap, rowOffset, count);
          }
        } else if (scopeEncodedValue !== undefined) {
          fillMissingNumericSlotsWithScope(allIndices, rowOffset, srcNulls, count, scopeEncodedValue);
          if (nullBitmap !== undefined && count > 0) {
            setBitRange(nullBitmap, rowOffset, count);
          }
        } else {
          nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
          copyBits(nullBitmap, rowOffset, srcNulls, 0, count);
          nullCount += bufNulls;
        }
      } else if (scopeEncodedValue !== undefined) {
        allIndices.fill(scopeEncodedValue, rowOffset, rowOffset + count);
        if (nullBitmap !== undefined && count > 0) {
          setBitRange(nullBitmap, rowOffset, count);
        }
      } else if (count > 0) {
        nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
        nullCount += count;
      }
    } else if (scopeEncodedValue !== undefined) {
      if (allIndices === undefined) {
        allIndices = new indexArrayCtor(totalRows);
        if (nullCount > 0) nullBitmap = new Uint8Array((totalRows + 7) >>> 3);
      }
      if (scopeEncodedValue !== 0) {
        allIndices.fill(scopeEncodedValue, rowOffset, rowOffset + count);
      }
      if (nullBitmap !== undefined && count > 0) {
        setBitRange(nullBitmap, rowOffset, count);
      }
    } else if (count > 0) {
      if (allIndices !== undefined) {
        nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
      }
      nullCount += count;
    }
    rowOffset += count;
  }

  vectors.push(
    makeArrowColumn({
      type: enumDict.type,
      length: totalRows,
      nullCount: allIndices === undefined ? totalRows : nullCount,
      values: allIndices ?? (indexArrayCtor === Uint8Array ? getZeroIndices() : new indexArrayCtor(totalRows)),
      validity:
        allIndices === undefined
          ? totalRows > 0
            ? getAllNullValidity()
            : undefined
          : nullCount > 0
            ? nullBitmap
            : undefined,
      dictionary: dictCol,
    }),
  );
  fields.push(arrowFieldName);
}

function appendBigUint64Lane(
  buffers: readonly AnySpanBuffer[],
  totalRows: number,
  fieldName: string,
  arrowFieldName: string,
  remaps: RemapsByBuffer | undefined,
  getZeroBigUint64: () => BigUint64Array,
  getAllNullValidity: () => Uint8Array,
  fields: string[],
  vectors: Column<unknown>[],
): void {
  const hasRemaps = remaps !== undefined;
  let hasAnyData = false;
  for (let b = 0; b < buffers.length; b++) {
    const buf = buffers[b];
    if (buf === undefined) continue;
    const sourceName = hasRemaps ? resolveBufferSourceName(buf, fieldName, remaps) : fieldName;
    if (buf.getColumnIfAllocated(sourceName) instanceof BigUint64Array) {
      hasAnyData = true;
      break;
    }
  }
  if (!hasAnyData) {
    fields.push(arrowFieldName);
    vectors.push(
      makeArrowColumn({
        type: UINT64_TYPE,
        length: totalRows,
        nullCount: totalRows,
        values: getZeroBigUint64(),
        validity: totalRows > 0 ? getAllNullValidity() : undefined,
      }),
    );
    return;
  }

  const allValues = new BigUint64Array(totalRows);
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;
  let rowOffset = 0;

  for (let b = 0; b < buffers.length; b++) {
    const buf = buffers[b];
    if (buf === undefined) continue;
    const count = buf._writeIndex;
    const sourceName = hasRemaps ? resolveBufferSourceName(buf, fieldName, remaps) : fieldName;
    const col = buf.getColumnIfAllocated(sourceName);

    if (col instanceof BigUint64Array) {
      allValues.set(col.subarray(0, count), rowOffset);
      const srcNulls = buf.getNullsIfAllocated(sourceName);
      if (srcNulls) {
        const bufNulls = countNullsKernel(srcNulls, count | 0);
        if (bufNulls === 0) {
          if (nullBitmap !== undefined && count > 0) {
            setBitRange(nullBitmap, rowOffset, count);
          }
        } else {
          nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
          copyBits(nullBitmap, rowOffset, srcNulls, 0, count);
          nullCount += bufNulls;
        }
      } else if (nullBitmap !== undefined && count > 0) {
        setBitRange(nullBitmap, rowOffset, count);
      }
    } else if (count > 0) {
      nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
      nullCount += count;
    }
    rowOffset += count;
  }

  fields.push(arrowFieldName);
  vectors.push(
    makeArrowColumn({
      type: UINT64_TYPE,
      length: totalRows,
      nullCount,
      values: allValues,
      validity: nullCount > 0 ? nullBitmap : undefined,
    }),
  );
}

export function appendUserSchemaColumns(
  buffers: AnySpanBuffer[],
  totalRows: number,
  userColumns: readonly PlannedUserColumn[],
  enumLookupsByField: ReadonlyMap<string, EnumLookupDescriptor>,
  remaps: RemapsByBuffer | undefined,
  borrowChunks: boolean,
  getZeroIndices: () => Uint8Array,
  fields: string[],
  vectors: Column<unknown>[],
): void {
  let sharedAllNullValidity: Uint8Array | undefined;
  let sharedZeroFloat64: Float64Array | undefined;
  let sharedZeroBoolBytes: Uint8Array | undefined;
  let sharedZeroBigUint64: BigUint64Array | undefined;

  const getAllNullValidity = (): Uint8Array => {
    sharedAllNullValidity ??= new Uint8Array((totalRows + 7) >>> 3);
    return sharedAllNullValidity;
  };
  const getZeroFloat64 = (): Float64Array => {
    sharedZeroFloat64 ??= new Float64Array(totalRows);
    return sharedZeroFloat64;
  };
  const getZeroBoolBytes = (): Uint8Array => {
    sharedZeroBoolBytes ??= new Uint8Array((totalRows + 7) >>> 3);
    return sharedZeroBoolBytes;
  };
  const getZeroBigUint64 = (): BigUint64Array => {
    sharedZeroBigUint64 ??= new BigUint64Array(totalRows);
    return sharedZeroBigUint64;
  };

  for (let c = 0; c < userColumns.length; c++) {
    const colPlan = userColumns[c];
    if (colPlan === undefined) continue;
    const { fieldName, arrowFieldName, fieldSchema, lane, stringDictPlan } = colPlan;

    if (stringDictPlan !== undefined) {
      buildSharedStringDictColumn(
        buffers,
        totalRows,
        stringDictPlan,
        remaps,
        getZeroIndices,
        getAllNullValidity,
        fields,
        vectors,
      );
    } else if (lane === 'number') {
      appendNumberLane(
        buffers,
        totalRows,
        fieldName,
        arrowFieldName,
        remaps,
        borrowChunks,
        getZeroFloat64,
        getAllNullValidity,
        fields,
        vectors,
      );
    } else if (lane === 'boolean') {
      appendBooleanLane(
        buffers,
        totalRows,
        fieldName,
        arrowFieldName,
        remaps,
        getZeroBoolBytes,
        getAllNullValidity,
        fields,
        vectors,
      );
    } else if (lane === 'enum') {
      const descriptor = enumLookupsByField.get(fieldName);
      if (!descriptor) throw new TypeError(`Enum lookup missing for field '${fieldName}'`);
      appendEnumLane(
        buffers,
        totalRows,
        fieldName,
        arrowFieldName,
        descriptor,
        remaps,
        getZeroIndices,
        getAllNullValidity,
        fields,
        vectors,
      );
    } else if (lane === 'bigUint64') {
      appendBigUint64Lane(
        buffers,
        totalRows,
        fieldName,
        arrowFieldName,
        remaps,
        getZeroBigUint64,
        getAllNullValidity,
        fields,
        vectors,
      );
    } else if (lane === 'binary') {
      const { column } = buildBinaryColumnFromBuffers(buffers, fieldName, totalRows, fieldSchema, remaps);
      fields.push(getArrowFieldName(fieldName));
      vectors.push(column);
    }
  }
}
