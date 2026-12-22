/**
 * Pass-2 user attribute Arrow column materialization with shared dictionaries,
 * 1-slot MRU run-length lookup caching, shared 1-entry zero index buffers,
 * and SWAR validity / scope-attribute filling.
 */

import { copyBits, countNulls, type Field, setBitRange, type StorageLane } from '@smoothbricks/arrow-builder';
import type { Column } from '@uwdata/flechette';
import { bitmapByteLenKernel, countNullsKernel } from '../../../arrow/kernels.js';
import { createUtf8DictionaryType, makeArrowColumn } from '../../arrow/flechette.js';
import { combineColumnChunks, getArrowFieldName } from '../../arrow/utils.js';
import type { EnumLookupDescriptor } from '../../enumMetadata.js';
import type { AnySpanBuffer } from '../../types.js';
import {
  buildBinaryColumnFromBuffers,
  ensureValidPrefixBitmap,
  getBooleanScopeValue,
  getNumberScopeValue,
  getStringScopeValue,
  indexTypeForCount,
  type RemapsByBuffer,
} from '../column-builders.js';
import { BOOL_TYPE, FLOAT64_TYPE, UINT64_TYPE } from '../column-builders/layout-and-scope.js';
import {
  fillMissingBooleanSlotsWithScope,
  fillMissingNumericSlotsWithScope,
  resolveBufferSourceName,
  type StringDictColumnPlan,
} from './scope-and-dicts.js';

export interface PlannedUserColumn {
  readonly fieldName: string;
  readonly arrowFieldName: string;
  readonly fieldSchema: Field;
  readonly lane: StorageLane | undefined;
  readonly stringDictPlan: StringDictColumnPlan | undefined;
}

interface FilledDictNulls {
  readonly nullBitmap: Uint8Array | undefined;
  readonly nullCount: number;
}

function fillStringDictIndicesU8(
  indices: Uint8Array,
  buffers: readonly AnySpanBuffer[],
  totalRows: number,
  fieldName: string,
  indexMap: ReadonlyMap<string, number>,
  originalToMasked: ReadonlyMap<string, string> | undefined,
  remaps: RemapsByBuffer | undefined,
): FilledDictNulls {
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;
  let lastRaw: string | undefined;
  let lastIdx = 0;
  let rowOffset = 0;

  for (let b = 0; b < buffers.length; b++) {
    const buf = buffers[b];
    if (buf === undefined) continue;
    const count = buf._writeIndex;
    const sourceName = resolveBufferSourceName(buf, fieldName, remaps);
    const rawCol = buf.getColumnIfAllocated(sourceName);
    const col = Array.isArray(rawCol) ? rawCol : undefined;
    const rawScope = getStringScopeValue(buf, sourceName);
    let scopeEncodedValue: number | undefined;
    if (rawScope !== undefined) {
      if (rawScope === lastRaw) {
        scopeEncodedValue = lastIdx;
      } else {
        const maskedScope = originalToMasked !== undefined ? (originalToMasked.get(rawScope) ?? rawScope) : rawScope;
        scopeEncodedValue = indexMap.get(maskedScope) ?? 0;
        lastRaw = rawScope;
        lastIdx = scopeEncodedValue;
      }
    }

    if (col !== undefined) {
      for (let i = 0; i < count; i++) {
        const v: unknown = col[i];
        const rowIdx = rowOffset + i;
        if (typeof v === 'string') {
          let idx: number;
          if (v === lastRaw) {
            idx = lastIdx;
          } else {
            const maskedValue = originalToMasked !== undefined ? (originalToMasked.get(v) ?? v) : v;
            idx = indexMap.get(maskedValue) ?? 0;
            lastRaw = v;
            lastIdx = idx;
          }
          indices[rowIdx] = idx;
          if (nullBitmap !== undefined) {
            nullBitmap[rowIdx >>> 3] = (nullBitmap[rowIdx >>> 3] ?? 0) | (1 << (rowIdx & 7));
          }
        } else if (scopeEncodedValue !== undefined) {
          indices[rowIdx] = scopeEncodedValue;
          if (nullBitmap !== undefined) {
            nullBitmap[rowIdx >>> 3] = (nullBitmap[rowIdx >>> 3] ?? 0) | (1 << (rowIdx & 7));
          }
        } else {
          nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowIdx);
          nullCount++;
        }
      }
    } else if (scopeEncodedValue !== undefined) {
      if (scopeEncodedValue !== 0) {
        indices.fill(scopeEncodedValue, rowOffset, rowOffset + count);
      }
      if (nullBitmap !== undefined && count > 0) {
        setBitRange(nullBitmap, rowOffset, count);
      }
    } else if (count > 0) {
      nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
      nullCount += count;
    }
    rowOffset += count;
  }

  return { nullBitmap, nullCount };
}

function fillStringDictIndicesWide(
  indices: Uint16Array | Uint32Array,
  buffers: readonly AnySpanBuffer[],
  totalRows: number,
  fieldName: string,
  indexMap: ReadonlyMap<string, number>,
  originalToMasked: ReadonlyMap<string, string> | undefined,
  remaps: RemapsByBuffer | undefined,
): FilledDictNulls {
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;
  let lastRaw: string | undefined;
  let lastIdx = 0;
  let rowOffset = 0;

  for (let b = 0; b < buffers.length; b++) {
    const buf = buffers[b];
    if (buf === undefined) continue;
    const count = buf._writeIndex;
    const sourceName = resolveBufferSourceName(buf, fieldName, remaps);
    const rawCol = buf.getColumnIfAllocated(sourceName);
    const col = Array.isArray(rawCol) ? rawCol : undefined;
    const rawScope = getStringScopeValue(buf, sourceName);
    let scopeEncodedValue: number | undefined;
    if (rawScope !== undefined) {
      if (rawScope === lastRaw) {
        scopeEncodedValue = lastIdx;
      } else {
        const maskedScope = originalToMasked !== undefined ? (originalToMasked.get(rawScope) ?? rawScope) : rawScope;
        scopeEncodedValue = indexMap.get(maskedScope) ?? 0;
        lastRaw = rawScope;
        lastIdx = scopeEncodedValue;
      }
    }

    if (col !== undefined) {
      for (let i = 0; i < count; i++) {
        const v: unknown = col[i];
        const rowIdx = rowOffset + i;
        if (typeof v === 'string') {
          let idx: number;
          if (v === lastRaw) {
            idx = lastIdx;
          } else {
            const maskedValue = originalToMasked !== undefined ? (originalToMasked.get(v) ?? v) : v;
            idx = indexMap.get(maskedValue) ?? 0;
            lastRaw = v;
            lastIdx = idx;
          }
          indices[rowIdx] = idx;
          if (nullBitmap !== undefined) {
            nullBitmap[rowIdx >>> 3] = (nullBitmap[rowIdx >>> 3] ?? 0) | (1 << (rowIdx & 7));
          }
        } else if (scopeEncodedValue !== undefined) {
          indices[rowIdx] = scopeEncodedValue;
          if (nullBitmap !== undefined) {
            nullBitmap[rowIdx >>> 3] = (nullBitmap[rowIdx >>> 3] ?? 0) | (1 << (rowIdx & 7));
          }
        } else {
          nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowIdx);
          nullCount++;
        }
      }
    } else if (scopeEncodedValue !== undefined) {
      if (scopeEncodedValue !== 0) {
        indices.fill(scopeEncodedValue, rowOffset, rowOffset + count);
      }
      if (nullBitmap !== undefined && count > 0) {
        setBitRange(nullBitmap, rowOffset, count);
      }
    } else if (count > 0) {
      nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
      nullCount += count;
    }
    rowOffset += count;
  }

  return { nullBitmap, nullCount };
}

function buildSharedStringDictColumn(
  buffers: AnySpanBuffer[],
  totalRows: number,
  plan: StringDictColumnPlan,
  remaps: RemapsByBuffer | undefined,
  getZeroIndices: () => Uint8Array,
  fields: string[],
  vectors: Column<unknown>[],
): void {
  const dict = plan.dict;
  if (dict === undefined) {
    throw new Error(`String dictionary not finalized for field: ${plan.fieldName}`);
  }
  const { fieldName, arrowFieldName, originalToMasked } = plan;
  const dictSize = dict.indexMap.size;
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;

  if (dictSize <= 1) {
    // At most 1 unique string value exists across all buffers/scopes: every valid row has index 0.
    let rowOffset = 0;
    for (let b = 0; b < buffers.length; b++) {
      const buf = buffers[b];
      if (buf === undefined) continue;
      const count = buf._writeIndex;
      const sourceName = resolveBufferSourceName(buf, fieldName, remaps);
      const rawCol = buf.getColumnIfAllocated(sourceName);
      const col = Array.isArray(rawCol) ? rawCol : undefined;
      const hasScope = getStringScopeValue(buf, sourceName) !== undefined;

      if (hasScope) {
        if (nullBitmap !== undefined && count > 0) {
          setBitRange(nullBitmap, rowOffset, count);
        }
      } else if (col !== undefined) {
        for (let i = 0; i < count; i++) {
          const rowIdx = rowOffset + i;
          if (typeof col[i] === 'string') {
            if (nullBitmap !== undefined) {
              nullBitmap[rowIdx >>> 3] = (nullBitmap[rowIdx >>> 3] ?? 0) | (1 << (rowIdx & 7));
            }
          } else {
            nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowIdx);
            nullCount++;
          }
        }
      } else if (count > 0) {
        nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
        nullCount += count;
      }
      rowOffset += count;
    }

    const columnDict = createUtf8DictionaryType(dict.arrowIndexType);
    vectors.push(
      makeArrowColumn({
        type: columnDict.type,
        length: totalRows,
        nullCount,
        values: dict.indexArrayCtor === Uint8Array ? getZeroIndices() : new dict.indexArrayCtor(totalRows),
        validity: nullCount > 0 ? nullBitmap : undefined,
        dictionary: makeArrowColumn({
          type: columnDict.valueType,
          length: dictSize,
          nullCount: 0,
          offsets: dict.offsets,
          values: dict.data,
        }),
      }),
    );
    fields.push(arrowFieldName);
    return;
  }

  const indexMap = dict.indexMap;
  let indices: Uint8Array | Uint16Array | Uint32Array;
  if (dict.indexArrayCtor === Uint8Array) {
    const u8 = new Uint8Array(totalRows);
    const filled = fillStringDictIndicesU8(u8, buffers, totalRows, fieldName, indexMap, originalToMasked, remaps);
    indices = u8;
    nullBitmap = filled.nullBitmap;
    nullCount = filled.nullCount;
  } else {
    const wide = dict.indexArrayCtor === Uint16Array ? new Uint16Array(totalRows) : new Uint32Array(totalRows);
    const filled = fillStringDictIndicesWide(wide, buffers, totalRows, fieldName, indexMap, originalToMasked, remaps);
    indices = wide;
    nullBitmap = filled.nullBitmap;
    nullCount = filled.nullCount;
  }

  const columnDict = createUtf8DictionaryType(dict.arrowIndexType);
  vectors.push(
    makeArrowColumn({
      type: columnDict.type,
      length: totalRows,
      nullCount,
      values: indices,
      validity: nullCount > 0 ? nullBitmap : undefined,
      dictionary: makeArrowColumn({
        type: columnDict.valueType,
        length: dictSize,
        nullCount: 0,
        offsets: dict.offsets,
        values: dict.data,
      }),
    }),
  );
  fields.push(arrowFieldName);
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
  for (let c = 0; c < userColumns.length; c++) {
    const colPlan = userColumns[c];
    if (colPlan === undefined) continue;
    const { fieldName, arrowFieldName, fieldSchema, lane, stringDictPlan } = colPlan;

    if (stringDictPlan !== undefined) {
      buildSharedStringDictColumn(buffers, totalRows, stringDictPlan, remaps, getZeroIndices, fields, vectors);
    } else if (lane === 'number') {
      let borrowed: Column<unknown>[] | undefined = borrowChunks ? [] : undefined;
      if (borrowed !== undefined) {
        for (let i = 0; i < buffers.length; i++) {
          const buffer = buffers[i];
          if (buffer === undefined) continue;
          const sourceName = resolveBufferSourceName(buffer, fieldName, remaps);
          const column = buffer.getColumnIfAllocated(sourceName);
          const validity = buffer.getNullsIfAllocated(sourceName);
          if (
            getNumberScopeValue(buffer, sourceName) !== undefined ||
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
              nullCount: countNullsKernel(validity, buffer._writeIndex),
              values: column.subarray(0, buffer._writeIndex),
              validity: validity.subarray(0, bitmapByteLenKernel(buffer._writeIndex)),
            }),
          );
        }
      }
      if (borrowed !== undefined) {
        vectors.push(combineColumnChunks(borrowed));
      } else {
        const allValues = new Float64Array(totalRows);
        let nullBitmap: Uint8Array | undefined;
        let nullCount = 0;
        let rowOffset = 0;

        for (let b = 0; b < buffers.length; b++) {
          const buf = buffers[b];
          if (buf === undefined) continue;
          const count = buf._writeIndex;
          const sourceName = resolveBufferSourceName(buf, fieldName, remaps);
          const col = buf.getColumnIfAllocated(sourceName);
          const srcNulls = buf.getNullsIfAllocated(sourceName);
          const scopeValue = getNumberScopeValue(buf, sourceName);

          if (col instanceof Float64Array) {
            allValues.set(col.subarray(0, count), rowOffset);
            if (srcNulls) {
              const bufNulls = countNulls(srcNulls, count);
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
            if (scopeValue !== 0) {
              allValues.fill(scopeValue, rowOffset, rowOffset + count);
            }
            if (nullBitmap !== undefined && count > 0) {
              setBitRange(nullBitmap, rowOffset, count);
            }
          } else if (count > 0) {
            nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
            nullCount += count;
          }
          rowOffset += count;
        }

        vectors.push(
          makeArrowColumn({
            type: FLOAT64_TYPE,
            length: totalRows,
            nullCount,
            values: allValues,
            validity: nullCount > 0 ? nullBitmap : undefined,
          }),
        );
      }
      fields.push(arrowFieldName);
    } else if (lane === 'boolean') {
      const requiredBytes = Math.ceil(totalRows / 8);
      const allValues = new Uint8Array(requiredBytes);
      let nullBitmap: Uint8Array | undefined;
      let nullCount = 0;
      let rowOffset = 0;

      for (let b = 0; b < buffers.length; b++) {
        const buf = buffers[b];
        if (buf === undefined) continue;
        const count = buf._writeIndex;
        const sourceName = resolveBufferSourceName(buf, fieldName, remaps);
        const col = buf.getColumnIfAllocated(sourceName);
        const srcNulls = buf.getNullsIfAllocated(sourceName);
        const scopeValue = getBooleanScopeValue(buf, sourceName);

        if (col instanceof Uint8Array) {
          if (srcNulls) {
            if (count > 0) {
              copyBits(allValues, rowOffset, col, 0, count);
            }
            const bufNulls = countNulls(srcNulls, count);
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
        rowOffset += count;
      }

      vectors.push(
        makeArrowColumn({
          type: BOOL_TYPE,
          length: totalRows,
          nullCount,
          values: allValues,
          validity: nullCount > 0 ? nullBitmap : undefined,
        }),
      );
      fields.push(arrowFieldName);
    } else if (lane === 'enum') {
      const descriptor = enumLookupsByField.get(fieldName);
      if (!descriptor) throw new TypeError(`Enum lookup missing for field '${fieldName}'`);
      const enumValues = descriptor.values;
      const indexArrayCtor = descriptor.indexArrayConstructor;
      const arrowIndexType = indexTypeForCount(enumValues.length);
      const allIndices = new indexArrayCtor(totalRows);
      let nullBitmap: Uint8Array | undefined;
      let nullCount = 0;
      let rowOffset = 0;

      for (let b = 0; b < buffers.length; b++) {
        const buf = buffers[b];
        if (buf === undefined) continue;
        const count = buf._writeIndex;
        const sourceName = resolveBufferSourceName(buf, fieldName, remaps);
        const col = buf.getColumnIfAllocated(sourceName);
        const srcNulls = buf.getNullsIfAllocated(sourceName);
        const rawScope = getStringScopeValue(buf, sourceName);
        const scopeEncodedValue = rawScope !== undefined ? descriptor.encode(rawScope) : undefined;

        if (col instanceof indexArrayCtor) {
          allIndices.set(col.subarray(0, count), rowOffset);
          if (srcNulls) {
            const bufNulls = countNulls(srcNulls, count);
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
          if (scopeEncodedValue !== 0) {
            allIndices.fill(scopeEncodedValue, rowOffset, rowOffset + count);
          }
          if (nullBitmap !== undefined && count > 0) {
            setBitRange(nullBitmap, rowOffset, count);
          }
        } else if (count > 0) {
          nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, rowOffset);
          nullCount += count;
        }
        rowOffset += count;
      }

      const enumDict = createUtf8DictionaryType(arrowIndexType);
      vectors.push(
        makeArrowColumn({
          type: enumDict.type,
          length: totalRows,
          nullCount,
          values: allIndices,
          validity: nullCount > 0 ? nullBitmap : undefined,
          dictionary: makeArrowColumn({
            type: enumDict.valueType,
            length: enumValues.length,
            nullCount: 0,
            offsets: descriptor.utf8.offsets,
            values: descriptor.utf8.data,
          }),
        }),
      );
      fields.push(arrowFieldName);
    } else if (lane === 'bigUint64') {
      const allValues = new BigUint64Array(totalRows);
      let nullBitmap: Uint8Array | undefined;
      let nullCount = 0;
      let rowOffset = 0;

      for (let b = 0; b < buffers.length; b++) {
        const buf = buffers[b];
        if (buf === undefined) continue;
        const count = buf._writeIndex;
        const sourceName = resolveBufferSourceName(buf, fieldName, remaps);
        const col = buf.getColumnIfAllocated(sourceName);
        const srcNulls = buf.getNullsIfAllocated(sourceName);

        if (col instanceof BigUint64Array) {
          allValues.set(col.subarray(0, count), rowOffset);
          if (srcNulls) {
            const bufNulls = countNulls(srcNulls, count);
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
    } else if (lane === 'binary') {
      const { column } = buildBinaryColumnFromBuffers(buffers, fieldName, totalRows, fieldSchema, remaps);
      fields.push(getArrowFieldName(fieldName));
      vectors.push(column);
    }
  }
}
