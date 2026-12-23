/**
 * Pass-2 shared string dictionary Arrow column materialization with:
 * - O(1) fast paths for all-null (`!hasAnyValidRow`) and all-valid 1-value (`dictSize === 1 && allRowsValid`) columns
 * - Pre-composed single-lookup `rawToIndex` maps for masked string columns (eliminates double hashing)
 * - Strictly monomorphic `Uint8Array` index writers + 1-slot `_scopeValues` object-identity caching
 */

import { type Field, setBitRange, type StorageLane } from '@smoothbricks/arrow-builder';
import type { Column } from '@uwdata/flechette';
import { createUtf8DictionaryType, makeArrowColumn } from '../../../arrow/flechette.js';
import type { AnySpanBuffer } from '../../../types.js';
import { ensureValidPrefixBitmap, getStringScopeValue, type RemapsByBuffer } from '../../column-builders.js';
import { resolveBufferSourceName, type StringDictColumnPlan } from '../scope-and-dicts.js';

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

function fillAllValidDictIndicesU8(
  indices: Uint8Array,
  buffers: readonly AnySpanBuffer[],
  fieldName: string,
  lookupMap: ReadonlyMap<string, number>,
  remaps: RemapsByBuffer | undefined,
): void {
  const hasRemaps = remaps !== undefined;
  let lastRaw: string | undefined;
  let lastIdx = 0;
  let lastScopeObj: object | undefined;
  let lastScopeIdx = 0;
  let rowOffset = 0;

  for (let b = 0; b < buffers.length; b++) {
    const buf = buffers[b];
    if (buf === undefined) continue;
    const count = buf._writeIndex;
    const sourceName = hasRemaps ? resolveBufferSourceName(buf, fieldName, remaps) : fieldName;
    const rawCol = buf.getColumnIfAllocated(sourceName);
    const col = Array.isArray(rawCol) ? rawCol : undefined;
    const scopeObj: object | undefined = buf._scopeValues;
    let scopeIdx = 0;
    if (scopeObj !== undefined) {
      if (!hasRemaps && scopeObj === lastScopeObj) {
        scopeIdx = lastScopeIdx;
      } else {
        const rawScope = getStringScopeValue(buf, sourceName);
        if (rawScope !== undefined) {
          if (rawScope === lastRaw) {
            scopeIdx = lastIdx;
          } else {
            scopeIdx = lookupMap.get(rawScope) ?? 0;
            lastRaw = rawScope;
            lastIdx = scopeIdx;
          }
        }
        if (!hasRemaps) {
          lastScopeObj = scopeObj;
          lastScopeIdx = scopeIdx;
        }
      }
    }

    if (col !== undefined) {
      for (let i = 0; i < count; i++) {
        const v: unknown = col[i];
        if (typeof v === 'string') {
          let idx: number;
          if (v === lastRaw) {
            idx = lastIdx;
          } else {
            idx = lookupMap.get(v) ?? 0;
            lastRaw = v;
            lastIdx = idx;
          }
          indices[rowOffset + i] = idx;
        } else {
          indices[rowOffset + i] = scopeIdx;
        }
      }
    } else if (scopeIdx !== 0) {
      indices.fill(scopeIdx, rowOffset, rowOffset + count);
    }
    rowOffset += count;
  }
}

function fillNullableDictIndicesU8(
  indices: Uint8Array,
  buffers: readonly AnySpanBuffer[],
  totalRows: number,
  fieldName: string,
  lookupMap: ReadonlyMap<string, number>,
  remaps: RemapsByBuffer | undefined,
): FilledDictNulls {
  const hasRemaps = remaps !== undefined;
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;
  let lastRaw: string | undefined;
  let lastIdx = 0;
  let lastScopeObj: object | undefined;
  let lastScopeIdx: number | undefined;
  let rowOffset = 0;

  for (let b = 0; b < buffers.length; b++) {
    const buf = buffers[b];
    if (buf === undefined) continue;
    const count = buf._writeIndex;
    const sourceName = hasRemaps ? resolveBufferSourceName(buf, fieldName, remaps) : fieldName;
    const rawCol = buf.getColumnIfAllocated(sourceName);
    const col = Array.isArray(rawCol) ? rawCol : undefined;
    const scopeObj: object | undefined = buf._scopeValues;
    let scopeEncodedValue: number | undefined;
    if (scopeObj !== undefined) {
      if (!hasRemaps && scopeObj === lastScopeObj) {
        scopeEncodedValue = lastScopeIdx;
      } else {
        const rawScope = getStringScopeValue(buf, sourceName);
        if (rawScope !== undefined) {
          if (rawScope === lastRaw) {
            scopeEncodedValue = lastIdx;
          } else {
            scopeEncodedValue = lookupMap.get(rawScope) ?? 0;
            lastRaw = rawScope;
            lastIdx = scopeEncodedValue;
          }
        }
        if (!hasRemaps) {
          lastScopeObj = scopeObj;
          lastScopeIdx = scopeEncodedValue;
        }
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
            idx = lookupMap.get(v) ?? 0;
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

function fillNullableDictIndicesWide(
  indices: Uint16Array | Uint32Array,
  buffers: readonly AnySpanBuffer[],
  totalRows: number,
  fieldName: string,
  lookupMap: ReadonlyMap<string, number>,
  remaps: RemapsByBuffer | undefined,
): FilledDictNulls {
  const hasRemaps = remaps !== undefined;
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;
  let lastRaw: string | undefined;
  let lastIdx = 0;
  let rowOffset = 0;

  for (let b = 0; b < buffers.length; b++) {
    const buf = buffers[b];
    if (buf === undefined) continue;
    const count = buf._writeIndex;
    const sourceName = hasRemaps ? resolveBufferSourceName(buf, fieldName, remaps) : fieldName;
    const rawCol = buf.getColumnIfAllocated(sourceName);
    const col = Array.isArray(rawCol) ? rawCol : undefined;
    const rawScope = buf._scopeValues !== undefined ? getStringScopeValue(buf, sourceName) : undefined;
    let scopeEncodedValue: number | undefined;
    if (rawScope !== undefined) {
      if (rawScope === lastRaw) {
        scopeEncodedValue = lastIdx;
      } else {
        scopeEncodedValue = lookupMap.get(rawScope) ?? 0;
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
            idx = lookupMap.get(v) ?? 0;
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

export function buildSharedStringDictColumn(
  buffers: readonly AnySpanBuffer[],
  totalRows: number,
  plan: StringDictColumnPlan,
  remaps: RemapsByBuffer | undefined,
  getZeroIndices: () => Uint8Array,
  getAllNullValidity: () => Uint8Array,
  fields: string[],
  vectors: Column<unknown>[],
): void {
  const dict = plan.dict;
  if (dict === undefined) {
    throw new Error(`String dictionary not finalized for field: ${plan.fieldName}`);
  }
  const { fieldName, arrowFieldName } = plan;
  const dictSize = dict.indexMap.size;
  const columnDict = createUtf8DictionaryType(dict.arrowIndexType);
  const dictCol = makeArrowColumn({
    type: columnDict.valueType,
    length: dictSize,
    nullCount: 0,
    offsets: dict.offsets,
    values: dict.data,
  });

  if (!plan.hasAnyValidRow || dictSize === 0) {
    vectors.push(
      makeArrowColumn({
        type: columnDict.type,
        length: totalRows,
        nullCount: totalRows,
        values: dict.indexArrayCtor === Uint8Array ? getZeroIndices() : new dict.indexArrayCtor(totalRows),
        validity: totalRows > 0 ? getAllNullValidity() : undefined,
        dictionary: dictCol,
      }),
    );
    fields.push(arrowFieldName);
    return;
  }

  if (dictSize === 1) {
    if (plan.allRowsValid) {
      vectors.push(
        makeArrowColumn({
          type: columnDict.type,
          length: totalRows,
          nullCount: 0,
          values: dict.indexArrayCtor === Uint8Array ? getZeroIndices() : new dict.indexArrayCtor(totalRows),
          dictionary: dictCol,
        }),
      );
      fields.push(arrowFieldName);
      return;
    }
    const hasRemaps = remaps !== undefined;
    let nullBitmap: Uint8Array | undefined;
    let nullCount = 0;
    let rowOffset = 0;
    for (let b = 0; b < buffers.length; b++) {
      const buf = buffers[b];
      if (buf === undefined) continue;
      const count = buf._writeIndex;
      const sourceName = hasRemaps ? resolveBufferSourceName(buf, fieldName, remaps) : fieldName;
      const hasScope = buf._scopeValues !== undefined && getStringScopeValue(buf, sourceName) !== undefined;
      if (hasScope) {
        if (nullBitmap !== undefined && count > 0) {
          setBitRange(nullBitmap, rowOffset, count);
        }
      } else {
        const rawCol = buf.getColumnIfAllocated(sourceName);
        if (Array.isArray(rawCol)) {
          for (let i = 0; i < count; i++) {
            const rowIdx = rowOffset + i;
            if (typeof rawCol[i] === 'string') {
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
      }
      rowOffset += count;
    }

    vectors.push(
      makeArrowColumn({
        type: columnDict.type,
        length: totalRows,
        nullCount,
        values: dict.indexArrayCtor === Uint8Array ? getZeroIndices() : new dict.indexArrayCtor(totalRows),
        validity: nullCount > 0 ? nullBitmap : undefined,
        dictionary: dictCol,
      }),
    );
    fields.push(arrowFieldName);
    return;
  }

  const lookupMap = plan.rawToIndex ?? dict.indexMap;
  if (dict.indexArrayCtor === Uint8Array) {
    const u8 = new Uint8Array(totalRows);
    if (plan.allRowsValid) {
      fillAllValidDictIndicesU8(u8, buffers, fieldName, lookupMap, remaps);
      vectors.push(
        makeArrowColumn({
          type: columnDict.type,
          length: totalRows,
          nullCount: 0,
          values: u8,
          dictionary: dictCol,
        }),
      );
      fields.push(arrowFieldName);
      return;
    }
    const filled = fillNullableDictIndicesU8(u8, buffers, totalRows, fieldName, lookupMap, remaps);
    vectors.push(
      makeArrowColumn({
        type: columnDict.type,
        length: totalRows,
        nullCount: filled.nullCount,
        values: u8,
        validity: filled.nullCount > 0 ? filled.nullBitmap : undefined,
        dictionary: dictCol,
      }),
    );
    fields.push(arrowFieldName);
    return;
  }

  const wide = dict.indexArrayCtor === Uint16Array ? new Uint16Array(totalRows) : new Uint32Array(totalRows);
  const filled = fillNullableDictIndicesWide(wide, buffers, totalRows, fieldName, lookupMap, remaps);
  vectors.push(
    makeArrowColumn({
      type: columnDict.type,
      length: totalRows,
      nullCount: filled.nullCount,
      values: wide,
      validity: filled.nullCount > 0 ? filled.nullBitmap : undefined,
      dictionary: dictCol,
    }),
  );
  fields.push(arrowFieldName);
}
