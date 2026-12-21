/**
 * Two-pass SpanBuffer tree conversion to Arrow columns with shared dictionaries
 * and word-at-a-time SWAR scope-attribute / validity-bitmap filling.
 */

import {
  compareStrings,
  copyBits,
  countNulls,
  createSortedDictionary,
  DictionaryBuilder,
  type Field,
  type FinalizedDictionary,
  isField,
  type PreEncodedEntry,
  setBitRange,
  sortInPlace,
} from '@smoothbricks/arrow-builder';
import { bool, type Column, dictionary, float64, int8, uint8, uint16, uint32, uint64 } from '@uwdata/flechette';
import { bitmapByteLenKernel, countNullsKernel } from '../../arrow/kernels.js';
import { createUtf8DictionaryType, makeArrowColumn, type Utf8DictionaryType } from '../arrow/flechette.js';
import { combineColumnChunks, getArrowFieldName } from '../arrow/utils.js';
import { ENTRY_TYPE_VALUE_TYPE } from '../arrow/vocabularyDictionary.js';
import { type EnumLookupDescriptor, resolveEnumLookupDescriptor } from '../enumMetadata.js';
import { SYSTEM_SCHEMA_FIELD_NAMES } from '../schema/systemSchema.js';
import type { LogSchema } from '../schema/types.js';
import type { TraceId } from '../traceId.js';
import { walkSpanTree } from '../traceTopology.js';
import type { AnySpanBuffer, OpMetadata } from '../types.js';
import { globalUtf8Cache } from '../utf8Cache.js';
import {
  appendSchemaFieldColumns,
  buildBinaryColumnFromBuffers,
  buildEntryTypeColumn,
  buildMessageColumn,
  buildNonDictIdentityColumns,
  buildPerBufferDictColumn,
  buildTimestampColumn,
  type BuiltMetadataColumns,
  canBorrowEntryTypeChunks,
  ensureValidPrefixBitmap,
  getBooleanScopeValue,
  getNumberScopeValue,
  getStringScopeValue,
  indexTypeForCount,
  laneOfField,
  populatedSystemSchemaFields,
  type RemapsByBuffer,
  resolveColumnName,
} from './column-builders.js';

export interface BuiltSpanTreeColumns {
  readonly batch: BuiltMetadataColumns | undefined;
  readonly mergedSchemaFields: ReadonlyMap<string, Field>;
  readonly spanRows: number;
}

interface TraceIdDictionary {
  readonly data: Uint8Array;
  readonly offsets: Int32Array;
  readonly indexMap: ReadonlyMap<TraceId, number>;
  readonly indexArrayCtor: Uint8ArrayConstructor | Uint16ArrayConstructor | Uint32ArrayConstructor;
  readonly arrowIndexType: ReturnType<typeof uint8> | ReturnType<typeof uint16> | ReturnType<typeof uint32>;
}

function finalizeTraceIdDictionary(
  traceIds: readonly TraceId[],
  indexMap: ReadonlyMap<TraceId, number>,
): TraceIdDictionary {
  const uniqueCount = traceIds.length;
  const indexArrayCtor = uniqueCount <= 255 ? Uint8Array : uniqueCount <= 65535 ? Uint16Array : Uint32Array;
  const arrowIndexType = uniqueCount <= 255 ? uint8() : uniqueCount <= 65535 ? uint16() : uint32();
  const encoded = globalUtf8Cache.encodeMany(traceIds);
  return {
    data: encoded.data,
    offsets: encoded.offsets,
    indexMap,
    indexArrayCtor,
    arrowIndexType,
  };
}

function fillMissingNumericSlotsWithScope(
  dest: Float64Array | Uint8Array | Uint16Array | Uint32Array,
  rowOffset: number,
  srcNulls: Uint8Array,
  count: number,
  scopeValue: number,
): void {
  const fullBytes = count >>> 3;
  for (let b = 0; b < fullBytes; b++) {
    const byte = srcNulls[b] ?? 0;
    if (byte === 0xff) continue;
    const base = rowOffset + (b << 3);
    if (byte === 0x00) {
      dest.fill(scopeValue, base, base + 8);
      continue;
    }
    let missing = ~byte & 0xff;
    while (missing !== 0) {
      const bit = 31 - Math.clz32(missing & -missing);
      dest[base + bit] = scopeValue;
      missing &= missing - 1;
    }
  }
  const tailStart = fullBytes << 3;
  if (tailStart < count) {
    const tailByte = srcNulls[fullBytes] ?? 0;
    for (let i = tailStart; i < count; i++) {
      if ((tailByte & (1 << (i & 7))) === 0) {
        dest[rowOffset + i] = scopeValue;
      }
    }
  }
}

function fillMissingBooleanSlotsWithScope(
  allValues: Uint8Array,
  rowOffset: number,
  srcNulls: Uint8Array,
  count: number,
  scopeValue: boolean,
): void {
  for (let i = 0; i < count; i++) {
    if ((srcNulls[i >>> 3] & (1 << (i & 7))) === 0) {
      const rowIdx = rowOffset + i;
      if (scopeValue) {
        allValues[rowIdx >>> 3] |= 1 << (rowIdx & 7);
      } else {
        allValues[rowIdx >>> 3] &= ~(1 << (rowIdx & 7));
      }
    }
  }
}

/**
 * Walk a SpanBuffer tree in two passes, building shared dictionaries and Arrow column vectors.
 */
export function convertSpanTreeToColumns(rootBuffer: AnySpanBuffer, borrowChunks = false): BuiltSpanTreeColumns {
  const mergedSchemaFields = new Map<string, Field>();
  const remaps: RemapsByBuffer = new WeakMap();
  const enumLookupsByField = new Map<string, EnumLookupDescriptor>();

  walkSpanTree(rootBuffer, (buffer, remapDescriptor) => {
    const enumLookup = resolveEnumLookupDescriptor(buffer._logSchema);
    if (remapDescriptor) {
      remaps.set(buffer, remapDescriptor);
      for (const [fieldName, sourceName, fieldSchema] of remapDescriptor.columns) {
        if (!SYSTEM_SCHEMA_FIELD_NAMES.has(fieldName) && !mergedSchemaFields.has(fieldName) && isField(fieldSchema)) {
          mergedSchemaFields.set(fieldName, fieldSchema);
          const descriptor = enumLookup.byField[sourceName];
          if (descriptor) enumLookupsByField.set(fieldName, descriptor);
        }
      }
      return;
    }
    for (const [fieldName, fieldSchema] of buffer._columns) {
      if (!SYSTEM_SCHEMA_FIELD_NAMES.has(fieldName) && !mergedSchemaFields.has(fieldName) && isField(fieldSchema)) {
        mergedSchemaFields.set(fieldName, fieldSchema);
        const descriptor = enumLookup.byField[fieldName];
        if (descriptor) enumLookupsByField.set(fieldName, descriptor);
      }
    }
  });

  const schemaFields: Array<[string, Field]> = Array.from(mergedSchemaFields.entries());

  const categoryBuilders = new Map<string, DictionaryBuilder>();
  const textBuilders = new Map<string, DictionaryBuilder>();
  const categoryMaskTransforms = new Map<string, ((value: string) => string) | undefined>();
  const textMaskTransforms = new Map<string, ((value: string) => string) | undefined>();
  const categoryOriginalToMasked = new Map<string, Map<string, string>>();
  const textOriginalToMasked = new Map<string, Map<string, string>>();

  for (const [fieldName, fieldSchema] of schemaFields) {
    const lmaoType = laneOfField(fieldSchema);
    if (lmaoType === 'category') {
      categoryBuilders.set(fieldName, new DictionaryBuilder(globalUtf8Cache));
      const mask = fieldSchema.hints.mask;
      categoryMaskTransforms.set(fieldName, mask);
      if (mask) categoryOriginalToMasked.set(fieldName, new Map());
    } else if (lmaoType === 'text') {
      textBuilders.set(fieldName, new DictionaryBuilder(globalUtf8Cache));
      const mask = fieldSchema.hints.mask;
      textMaskTransforms.set(fieldName, mask);
      if (mask) textOriginalToMasked.set(fieldName, new Map());
    }
  }

  const traceIdList: TraceId[] = [];
  const traceIdMap = new Map<TraceId, number>();
  let lastTraceId: TraceId | undefined;
  const uniqueModules = new Set<OpMetadata>();
  const allBuffers: AnySpanBuffer[] = [];
  let spanRows = 0;

  walkSpanTree(rootBuffer, (buffer) => {
    const count = buffer._writeIndex;
    spanRows += count;
    if (count > 0) {
      allBuffers.push(buffer);
    }
    const tid = buffer.trace_id;
    if (tid !== lastTraceId && !traceIdMap.has(tid)) {
      traceIdMap.set(tid, traceIdList.length);
      traceIdList.push(tid);
      lastTraceId = tid;
    }
    uniqueModules.add(buffer._opMetadata);
    if (buffer._callsiteMetadata) {
      uniqueModules.add(buffer._callsiteMetadata);
    }

    for (const [fieldName, builder] of categoryBuilders) {
      const maskTransform = categoryMaskTransforms.get(fieldName);
      const originalToMasked = categoryOriginalToMasked.get(fieldName);
      const sourceName = resolveColumnName(buffer, fieldName, remaps);
      const col = buffer.getColumnIfAllocated(sourceName);
      if (Array.isArray(col)) {
        if (maskTransform && originalToMasked) {
          for (let i = 0; i < count; i++) {
            const originalValue: unknown = col[i];
            if (typeof originalValue === 'string') {
              let maskedValue = originalToMasked.get(originalValue);
              if (maskedValue === undefined) {
                maskedValue = maskTransform(originalValue);
                originalToMasked.set(originalValue, maskedValue);
              }
              builder.add(maskedValue);
            }
          }
        } else {
          for (let i = 0; i < count; i++) {
            const originalValue: unknown = col[i];
            if (typeof originalValue === 'string') {
              builder.add(originalValue);
            }
          }
        }
      }
      const scopeValue = getStringScopeValue(buffer, fieldName, remaps);
      if (scopeValue !== undefined) {
        if (maskTransform && originalToMasked) {
          let maskedScopeValue = originalToMasked.get(scopeValue);
          if (maskedScopeValue === undefined) {
            maskedScopeValue = maskTransform(scopeValue);
            originalToMasked.set(scopeValue, maskedScopeValue);
          }
          builder.add(maskedScopeValue);
        } else {
          builder.add(scopeValue);
        }
      }
    }

    for (const [fieldName, builder] of textBuilders) {
      const maskTransform = textMaskTransforms.get(fieldName);
      const originalToMasked = textOriginalToMasked.get(fieldName);
      const sourceName = resolveColumnName(buffer, fieldName, remaps);
      const col = buffer.getColumnIfAllocated(sourceName);
      if (Array.isArray(col)) {
        if (maskTransform && originalToMasked) {
          for (let i = 0; i < count; i++) {
            const originalValue: unknown = col[i];
            if (typeof originalValue === 'string') {
              let maskedValue = originalToMasked.get(originalValue);
              if (maskedValue === undefined) {
                maskedValue = maskTransform(originalValue);
                originalToMasked.set(originalValue, maskedValue);
              }
              builder.add(maskedValue);
            }
          }
        } else {
          for (let i = 0; i < count; i++) {
            const originalValue: unknown = col[i];
            if (typeof originalValue === 'string') {
              builder.add(originalValue);
            }
          }
        }
      }
      const scopeValue = getStringScopeValue(buffer, fieldName, remaps);
      if (scopeValue !== undefined) {
        if (maskTransform && originalToMasked) {
          let maskedScopeValue = originalToMasked.get(scopeValue);
          if (maskedScopeValue === undefined) {
            maskedScopeValue = maskTransform(scopeValue);
            originalToMasked.set(scopeValue, maskedScopeValue);
          }
          builder.add(maskedScopeValue);
        } else {
          builder.add(scopeValue);
        }
      }
    }
  });

  if (spanRows === 0 || allBuffers.length === 0) {
    return { batch: undefined, mergedSchemaFields, spanRows };
  }

  const traceIdDict = finalizeTraceIdDictionary(traceIdList, traceIdMap);
  const moduleCount = uniqueModules.size;
  const packageEntries: PreEncodedEntry[] = new Array(moduleCount);
  const packagePathEntries: PreEncodedEntry[] = new Array(moduleCount);
  const gitShaEntries: PreEncodedEntry[] = new Array(moduleCount);
  let idx = 0;
  for (const m of uniqueModules) {
    packageEntries[idx] = m.package_name_entry;
    packagePathEntries[idx] = m.package_file_entry;
    gitShaEntries[idx] = m.git_sha_entry;
    idx++;
  }

  const cmp = (a: PreEncodedEntry, b: PreEncodedEntry) => compareStrings(a.str, b.str);
  const packageDict = createSortedDictionary(sortInPlace(packageEntries, cmp));
  const packagePathDict = createSortedDictionary(sortInPlace(packagePathEntries, cmp));
  const gitShaDict = createSortedDictionary(sortInPlace(gitShaEntries, cmp));
  const categoryDicts = new Map<string, FinalizedDictionary>();
  const textDicts = new Map<string, FinalizedDictionary>();

  for (const [name, builder] of categoryBuilders) {
    categoryDicts.set(name, builder.finalize(true));
  }
  for (const [name, builder] of textBuilders) {
    textDicts.set(name, builder.finalize(false));
  }

  const batch = convertBuffersWithSharedDicts(
    allBuffers,
    spanRows,
    traceIdDict,
    packageDict,
    packagePathDict,
    gitShaDict,
    categoryDicts,
    textDicts,
    schemaFields,
    enumLookupsByField,
    categoryOriginalToMasked,
    textOriginalToMasked,
    remaps,
    borrowChunks,
  );

  return { batch, mergedSchemaFields, spanRows };
}

function buildSharedStringDictColumn(
  buffers: AnySpanBuffer[],
  totalRows: number,
  fieldName: string,
  columnName: string,
  arrowFieldName: string,
  dict: FinalizedDictionary,
  originalToMasked: Map<string, string> | undefined,
  remaps: RemapsByBuffer,
  fields: string[],
  vectors: Column<unknown>[],
): void {
  const indices = new dict.indexArrayCtor(totalRows);
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;
  let rowOffset = 0;

  for (let b = 0; b < buffers.length; b++) {
    const buf = buffers[b];
    const count = buf._writeIndex;
    const sourceName = resolveColumnName(buf, columnName, remaps);
    const rawCol = buf.getColumnIfAllocated(sourceName);
    const col = Array.isArray(rawCol) ? rawCol : undefined;
    const scopeValue = getStringScopeValue(buf, fieldName, remaps);
    let scopeEncodedValue: number | undefined;
    if (scopeValue !== undefined) {
      const maskedScopeValue = originalToMasked ? (originalToMasked.get(scopeValue) ?? scopeValue) : scopeValue;
      scopeEncodedValue = dict.indexMap.get(maskedScopeValue);
    }

    if (col) {
      for (let i = 0; i < count; i++) {
        const v: unknown = col[i];
        const rowIdx = rowOffset + i;
        if (typeof v === 'string') {
          const maskedValue = originalToMasked ? (originalToMasked.get(v) ?? v) : v;
          indices[rowIdx] = dict.indexMap.get(maskedValue) ?? 0;
          if (nullBitmap !== undefined) {
            nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
          }
        } else if (scopeEncodedValue !== undefined) {
          indices[rowIdx] = scopeEncodedValue;
          if (nullBitmap !== undefined) {
            nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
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
        length: dict.indexMap.size,
        nullCount: 0,
        offsets: dict.offsets,
        values: dict.data,
      }),
    }),
  );
  fields.push(arrowFieldName);
}

function convertBuffersWithSharedDicts(
  buffers: AnySpanBuffer[],
  totalRows: number,
  traceIdDict: TraceIdDictionary,
  packageDict: FinalizedDictionary,
  packagePathDict: FinalizedDictionary,
  gitShaDict: FinalizedDictionary,
  categoryDicts: Map<string, FinalizedDictionary>,
  textDicts: Map<string, FinalizedDictionary>,
  schemaFields: Array<[string, Field]>,
  enumLookupsByField: ReadonlyMap<string, EnumLookupDescriptor>,
  categoryOriginalToMasked: Map<string, Map<string, string>>,
  textOriginalToMasked: Map<string, Map<string, string>>,
  remaps: RemapsByBuffer,
  borrowChunks = false,
): BuiltMetadataColumns {
  const fields: string[] = [];
  const vectors: Column<unknown>[] = [];
  const borrowEntryTypes = canBorrowEntryTypeChunks(buffers, borrowChunks);
  const messageResult = buildMessageColumn(buffers, totalRows, 5, !borrowEntryTypes);

  const traceIdType = createUtf8DictionaryType(traceIdDict.arrowIndexType, false, 0);
  const entryTypeDictType = dictionary(ENTRY_TYPE_VALUE_TYPE, int8(), false, 1);
  const packageType = createUtf8DictionaryType(packageDict.arrowIndexType, false, 2);
  const packagePathType = createUtf8DictionaryType(packagePathDict.arrowIndexType, false, 3);
  const gitShaType = createUtf8DictionaryType(gitShaDict.arrowIndexType, false, 4);

  // 1. Timestamp
  buildTimestampColumn(buffers, totalRows, fields, vectors, borrowChunks);

  // 2. Trace ID
  const traceIdIndices = new traceIdDict.indexArrayCtor(totalRows);
  if (traceIdDict.indexMap.size > 1) {
    let offset = 0;
    for (let i = 0; i < buffers.length; i++) {
      const buf = buffers[i];
      const idx = traceIdDict.indexMap.get(buf.trace_id) ?? 0;
      if (idx !== 0) {
        traceIdIndices.fill(idx, offset, offset + buf._writeIndex);
      }
      offset += buf._writeIndex;
    }
  }
  fields.push('trace_id');
  vectors.push(
    makeArrowColumn({
      type: traceIdType.type,
      length: totalRows,
      nullCount: 0,
      values: traceIdIndices,
      dictionary: makeArrowColumn({
        type: traceIdType.valueType,
        length: traceIdDict.indexMap.size,
        nullCount: 0,
        offsets: traceIdDict.offsets,
        values: traceIdDict.data,
      }),
    }),
  );

  // 3-6. thread_id, span_id, parent_thread_id, parent_span_id
  buildNonDictIdentityColumns(buffers, totalRows, fields, vectors);

  // 7. Entry type
  buildEntryTypeColumn(
    buffers,
    totalRows,
    fields,
    vectors,
    entryTypeDictType,
    borrowChunks,
    messageResult.entryTypeIndices,
  );

  // 8-10. Per-buffer metadata columns (package_name, package_file, git_sha)
  const sharedMetaSpecs: readonly [string, (m: OpMetadata) => string, Utf8DictionaryType, FinalizedDictionary][] = [
    ['package_name', (m: OpMetadata) => m.package_name, packageType, packageDict],
    ['package_file', (m: OpMetadata) => m.package_file, packagePathType, packagePathDict],
    ['git_sha', (m: OpMetadata) => m.git_sha, gitShaType, gitShaDict],
  ];
  for (const [fieldName, metadataGetter, dictPair, dict] of sharedMetaSpecs) {
    buildPerBufferDictColumn(
      buffers,
      totalRows,
      fieldName,
      metadataGetter,
      dictPair,
      dict.indexMap.size,
      dict.indexMap,
      dict.offsets,
      dict.data,
      fields,
      vectors,
    );
  }

  // 11. System message column (fixed position 10)
  vectors.push(messageResult.column);
  fields.push('message');

  // 12+. User attributes with SWAR validity & scope fill
  for (const [fieldName, fieldSchema] of schemaFields) {
    const lmaoType = laneOfField(fieldSchema);
    const columnName = fieldName;
    const arrowFieldName = getArrowFieldName(fieldName);

    if (lmaoType === 'category') {
      const dict = categoryDicts.get(fieldName);
      if (!dict) throw new Error(`Category dictionary not found for field: ${fieldName}`);
      buildSharedStringDictColumn(
        buffers,
        totalRows,
        fieldName,
        columnName,
        arrowFieldName,
        dict,
        categoryOriginalToMasked.get(fieldName),
        remaps,
        fields,
        vectors,
      );
    } else if (lmaoType === 'text') {
      const dict = textDicts.get(fieldName);
      if (!dict) throw new Error(`Text dictionary not found for field: ${fieldName}`);
      buildSharedStringDictColumn(
        buffers,
        totalRows,
        fieldName,
        columnName,
        arrowFieldName,
        dict,
        textOriginalToMasked.get(fieldName),
        remaps,
        fields,
        vectors,
      );
    } else if (lmaoType === 'number') {
      const numberType = float64();
      let borrowed: Column<unknown>[] | undefined = borrowChunks ? [] : undefined;
      if (borrowed !== undefined) {
        for (let i = 0; i < buffers.length; i++) {
          const buffer = buffers[i];
          const sourceName = resolveColumnName(buffer, columnName, remaps);
          const column = buffer.getColumnIfAllocated(sourceName);
          const validity = buffer.getNullsIfAllocated(sourceName);
          if (
            getNumberScopeValue(buffer, fieldName, remaps) !== undefined ||
            !(column instanceof Float64Array) ||
            !(validity instanceof Uint8Array)
          ) {
            borrowed = undefined;
            break;
          }
          borrowed.push(
            makeArrowColumn({
              type: numberType,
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
          const count = buf._writeIndex;
          const sourceName = resolveColumnName(buf, columnName, remaps);
          const col = buf.getColumnIfAllocated(sourceName);
          const srcNulls = buf.getNullsIfAllocated(sourceName);
          const scopeValue = getNumberScopeValue(buf, fieldName, remaps);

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
            type: numberType,
            length: totalRows,
            nullCount,
            values: allValues,
            validity: nullCount > 0 ? nullBitmap : undefined,
          }),
        );
      }
      fields.push(arrowFieldName);
    } else if (lmaoType === 'boolean') {
      const requiredBytes = Math.ceil(totalRows / 8);
      const allValues = new Uint8Array(requiredBytes);
      let nullBitmap: Uint8Array | undefined;
      let nullCount = 0;
      let rowOffset = 0;

      for (let b = 0; b < buffers.length; b++) {
        const buf = buffers[b];
        const count = buf._writeIndex;
        const sourceName = resolveColumnName(buf, columnName, remaps);
        const col = buf.getColumnIfAllocated(sourceName);
        const srcNulls = buf.getNullsIfAllocated(sourceName);
        const scopeValue = getBooleanScopeValue(buf, fieldName, remaps);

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
          type: bool(),
          length: totalRows,
          nullCount,
          values: allValues,
          validity: nullCount > 0 ? nullBitmap : undefined,
        }),
      );
      fields.push(arrowFieldName);
    } else if (lmaoType === 'enum') {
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
        const count = buf._writeIndex;
        const sourceName = resolveColumnName(buf, columnName, remaps);
        const col = buf.getColumnIfAllocated(sourceName);
        const srcNulls = buf.getNullsIfAllocated(sourceName);
        const scopeValue = getStringScopeValue(buf, fieldName, remaps);
        const scopeEncodedValue = scopeValue === undefined ? undefined : descriptor.encode(scopeValue);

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
    } else if (lmaoType === 'bigUint64') {
      const allValues = new BigUint64Array(totalRows);
      let nullBitmap: Uint8Array | undefined;
      let nullCount = 0;
      let rowOffset = 0;

      for (let b = 0; b < buffers.length; b++) {
        const buf = buffers[b];
        const count = buf._writeIndex;
        const sourceName = resolveColumnName(buf, columnName, remaps);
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
          type: uint64(),
          length: totalRows,
          nullCount,
          values: allValues,
          validity: nullCount > 0 ? nullBitmap : undefined,
        }),
      );
    } else if (lmaoType === 'binary') {
      const { column } = buildBinaryColumnFromBuffers(buffers, columnName, totalRows, fieldSchema, remaps);
      fields.push(arrowFieldName);
      vectors.push(column);
    }
  }

  const schema: LogSchema = buffers[0]._logSchema;
  appendSchemaFieldColumns(
    buffers,
    totalRows,
    populatedSystemSchemaFields(buffers, schema),
    fields,
    vectors,
    resolveEnumLookupDescriptor(schema),
    borrowChunks,
  );

  return { fields, vectors };
}
