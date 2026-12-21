/**
 * Shared Arrow column and single-batch column-list builders for SpanBuffer conversion.
 */

import {
  clearBitRange,
  type ColumnEntry,
  copyBits,
  type Field,
  setBitRange,
  type StorageLane,
} from '@smoothbricks/arrow-builder';
import {
  batchType,
  binary,
  bool,
  Column,
  dictionary,
  float64,
  int8,
  type IntType,
  timestamp,
  TimeUnit,
  uint8,
  uint16,
  uint32,
  uint64,
} from '@uwdata/flechette';
import { bitmapByteLenKernel, countNullsKernel } from '../../arrow/kernels.js';
import { buildSortedCategoryDictionary, buildTextDictionary } from '../arrow/dictionaries.js';
import { createUtf8DictionaryType, makeArrowColumn, type Utf8DictionaryType } from '../arrow/flechette.js';
import { combineColumnChunks, concatenateNullBitmaps, getArrowFieldName } from '../arrow/utils.js';
import {
  appendVocabularyDictionarySuffix,
  ENTRY_TYPE_VALUE_TYPE,
  getVocabularyDictionaryPrefix,
  PREBUILT_ENTRY_TYPE_DICTIONARY,
} from '../arrow/vocabularyDictionary.js';
import { resolveEnumLookupDescriptor, type SchemaEnumLookupDescriptor } from '../enumMetadata.js';
import type { RemapDescriptor } from '../logBinding.js';
import { resolveEntryType } from '../resolveMessage.js';
import {
  ENTRY_TYPE_ERROR,
  ENTRY_TYPE_SPAN_START,
  ENTRY_TYPE_TRACE,
  SYSTEM_SCHEMA_FIELD_NAMES,
} from '../schema/systemSchema.js';
import type { LogSchema } from '../schema/types.js';
import type { TraceId } from '../traceId.js';
import type { AnySpanBuffer, OpMetadata } from '../types.js';
import { globalUtf8Cache } from '../utf8Cache.js';

export type BuiltArrowColumn = { column: Column<unknown>; nullCount: number };
export type BuiltMetadataColumns = { fields: string[]; vectors: Column<unknown>[] };
export type BuiltMessageColumn = { column: Column<unknown>; entryTypeIndices?: Int8Array };
export type RemapsByBuffer = WeakMap<AnySpanBuffer, RemapDescriptor>;

const EMPTY_VALIDITY = new Uint8Array(0);
const BINARY_TYPE = binary();

export function laneOfField(field: Field): StorageLane | undefined {
  switch (field.kind) {
    case 'enum':
    case 'category':
    case 'text':
    case 'boolean':
      return field.kind;
    case 'f64':
      return 'number';
    case 'u64':
      return 'bigUint64';
    default:
      return field.physical.type === 'binary' ? 'binary' : undefined;
  }
}

export function populatedSystemSchemaFields(buffers: AnySpanBuffer[], schema: LogSchema): readonly ColumnEntry[] {
  return schema._columns.filter(
    ([fieldName]) =>
      fieldName !== 'message' &&
      SYSTEM_SCHEMA_FIELD_NAMES.has(fieldName) &&
      buffers.some((buffer) => buffer.getColumnIfAllocated(fieldName) !== undefined),
  );
}

export function resolveColumnName(buffer: AnySpanBuffer, outputName: string, remaps: RemapsByBuffer): string {
  return remaps.get(buffer)?.sourceNames[outputName] ?? outputName;
}

//#region smoo/lmao!n/scope-attributes.arrow-fill
// Cold-path scope materialization (01i): scope values fill NULL cells (no direct write) at
// Arrow conversion. These typed readers pull from the buffer's immutable _scopeValues; the
// per-column fill loops below call them so a row with a direct write keeps its value and scope
// only fills the gaps.
export function getStringScopeValue(
  buffer: AnySpanBuffer,
  fieldName: string,
  remaps?: RemapsByBuffer,
): string | undefined {
  const sourceName = remaps ? resolveColumnName(buffer, fieldName, remaps) : fieldName;
  const value = buffer._scopeValues?.[sourceName];
  return typeof value === 'string' ? value : undefined;
}

export function getNumberScopeValue(
  buffer: AnySpanBuffer,
  fieldName: string,
  remaps?: RemapsByBuffer,
): number | undefined {
  const sourceName = remaps ? resolveColumnName(buffer, fieldName, remaps) : fieldName;
  const value = buffer._scopeValues?.[sourceName];
  return typeof value === 'number' ? value : undefined;
}

export function getBooleanScopeValue(
  buffer: AnySpanBuffer,
  fieldName: string,
  remaps?: RemapsByBuffer,
): boolean | undefined {
  const sourceName = remaps ? resolveColumnName(buffer, fieldName, remaps) : fieldName;
  const value = buffer._scopeValues?.[sourceName];
  return typeof value === 'boolean' ? value : undefined;
}
//#endregion smoo/lmao!n/scope-attributes.arrow-fill

export function indexTypeForCount(count: number): IntType {
  if (count <= 0x100) return uint8();
  if (count <= 0x1_0000) return uint16();
  return uint32();
}

/**
 * Lazily materialize a validity bitmap on the first encountered null row/range,
 * backfilling `[0, validBeforeRow)` with word-at-a-time `setBitRange`.
 */
export function ensureValidPrefixBitmap(
  nullBitmap: Uint8Array | undefined,
  totalRows: number,
  validBeforeRow: number,
): Uint8Array {
  if (nullBitmap !== undefined) return nullBitmap;
  const created = new Uint8Array(Math.ceil(totalRows / 8));
  if (validBeforeRow > 0) {
    setBitRange(created, 0, validBeforeRow);
  }
  return created;
}

function assertStaticMessageKind(buffer: AnySpanBuffer, row: number, entryType: number, denseIndex: number): void {
  const generation = buffer._vocabularyGeneration;
  if (denseIndex >= generation.ids.length) {
    throw new Error(`Invalid vocabulary dense index ${denseIndex} for generation ${generation.generation}`);
  }
  const expectedKind =
    entryType === ENTRY_TYPE_SPAN_START ? 2 : entryType >= ENTRY_TYPE_TRACE && entryType <= ENTRY_TYPE_ERROR ? 1 : 0;
  if (expectedKind === 0) {
    throw new Error(`Entry type ${entryType} at row ${row} cannot carry a static vocabulary identity`);
  }
  const actualKind = generation.kindTags[denseIndex];
  if (actualKind !== expectedKind) {
    throw new Error(
      `Vocabulary kind ${actualKind} at dense index ${denseIndex} does not match entry type ${entryType} at row ${row}`,
    );
  }
}

export function buildMessageColumn(
  buffers: AnySpanBuffer[],
  totalRows: number,
  dictionaryId?: number,
  materializeEntryTypes = true,
): BuiltMessageColumn {
  let generation = buffers[0]._vocabularyGeneration;
  for (let index = 1; index < buffers.length; index++) {
    const candidate = buffers[index]._vocabularyGeneration;
    if (candidate.generation > generation.generation) generation = candidate;
  }
  const prefix = getVocabularyDictionaryPrefix(generation);
  const indices = new Uint32Array(totalRows);
  const entryTypeIndices = materializeEntryTypes ? new Int8Array(totalRows) : undefined;
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;
  let rowOffset = 0;
  let suffixValues: string[] | undefined;
  let suffixIndices: Map<string, number> | undefined;

  for (let b = 0; b < buffers.length; b++) {
    const buffer = buffers[b];
    const messageIdentityStorage =
      buffer._messagePhysicalLayout === 'current'
        ? 'local-u16'
        : buffer._messagePhysicalLayout === 'specialized'
          ? 'global-u32'
          : 'packed-row-headers';
    const writeCount = buffer._writeIndex;
    for (let row = 0; row < writeCount; row++) {
      const outputRow = rowOffset + row;
      const hasDedicatedMessage =
        (row === 0 && buffer._spanName !== undefined) || (row === 1 && buffer._terminalMessage !== undefined);
      let dictionaryIndex: number | undefined;
      let entryType: number;

      if (messageIdentityStorage === 'local-u16') {
        entryType = resolveEntryType(buffer, row);
        const localId = buffer._messageIds?.[row];
        const rawMessage = buffer.message_values?.[row];
        if (row === 0 && typeof buffer._spanName === 'number') {
          if ((localId !== undefined && localId > 0) || rawMessage !== undefined) {
            throw new Error(`Local row ${row} has conflicting static message identities`);
          }
          dictionaryIndex = buffer._spanName;
        } else if (localId !== undefined && localId > 0) {
          if (hasDedicatedMessage || rawMessage !== undefined) {
            throw new Error(`Local row ${row} has conflicting static and raw message storage`);
          }
          dictionaryIndex = buffer._opMetadata._physicalLayoutPlan?.localMessageDictionary[localId - 1];
          if (dictionaryIndex === undefined) throw new Error(`Missing local message dictionary entry ${localId}`);
        }
      } else if (messageIdentityStorage === 'global-u32') {
        entryType = resolveEntryType(buffer, row);
        const encodedDenseIndex = buffer._logHeaders?.[row];
        if (encodedDenseIndex !== undefined && encodedDenseIndex > 0) {
          if (hasDedicatedMessage || buffer.message_values?.[row] !== undefined) {
            throw new Error(`Global row ${row} has conflicting static and raw message storage`);
          }
          dictionaryIndex = encodedDenseIndex - 1;
        }
      } else {
        const rowHeaders = buffer._rowHeaders;
        if (rowHeaders === undefined) throw new TypeError('Packed message layout is missing row headers');
        const header = rowHeaders[row];
        entryType = header & 0xff;
        const encodedDenseIndex = header >>> 8;
        if (encodedDenseIndex !== 0) {
          if (hasDedicatedMessage) {
            throw new Error(`Packed row ${row} has conflicting static and dedicated message storage`);
          }
          dictionaryIndex = encodedDenseIndex - 1;
        }
      }
      const dedicatedDenseIndex = row === 0 && typeof buffer._spanName === 'number' ? buffer._spanName : undefined;
      if (dedicatedDenseIndex !== undefined) {
        if (buffer.message_values?.[row] !== undefined) {
          throw new Error(`Row ${row} has conflicting dedicated static and raw message storage`);
        }
        dictionaryIndex ??= dedicatedDenseIndex;
      }

      if (entryTypeIndices !== undefined) entryTypeIndices[outputRow] = entryType;
      if (dictionaryIndex !== undefined) {
        assertStaticMessageKind(buffer, row, entryType, dictionaryIndex);
      } else {
        const message =
          row === 0 && typeof buffer._spanName === 'string'
            ? buffer._spanName
            : row === 1 && buffer._terminalMessage !== undefined
              ? buffer._terminalMessage
              : buffer.message_values?.[row];
        if (message === undefined) {
          nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, outputRow);
          nullCount++;
          continue;
        }
        const staticIndex = prefix.valueToDenseIndex.get(message);
        if (staticIndex !== undefined) {
          dictionaryIndex = staticIndex;
        } else {
          let dynamicIndex = suffixIndices?.get(message);
          if (dynamicIndex === undefined) {
            suffixValues ??= [];
            suffixIndices ??= new Map<string, number>();
            dynamicIndex = suffixValues.length;
            suffixValues.push(message);
            suffixIndices.set(message, dynamicIndex);
          }
          dictionaryIndex = prefix.length + dynamicIndex;
        }
      }
      indices[outputRow] = dictionaryIndex;
      if (nullBitmap !== undefined) {
        nullBitmap[outputRow >>> 3] |= 1 << (outputRow & 7);
      }
    }
    rowOffset += writeCount;
  }

  let messageDictionary = prefix.column;
  if (suffixValues !== undefined) {
    const encoded = globalUtf8Cache.encodeMany(suffixValues);
    const suffix = makeArrowColumn({
      type: prefix.valueType,
      length: suffixValues.length,
      nullCount: 0,
      offsets: encoded.offsets,
      values: encoded.data,
    });
    messageDictionary = appendVocabularyDictionarySuffix(prefix, suffix, suffixValues);
  }

  return {
    column: makeArrowColumn({
      type:
        dictionaryId === undefined
          ? dictionary(prefix.valueType, uint32())
          : dictionary(prefix.valueType, uint32(), false, dictionaryId),
      length: totalRows,
      nullCount,
      values: indices,
      validity: nullCount > 0 ? nullBitmap : undefined,
      dictionary: messageDictionary,
    }),
    entryTypeIndices,
  };
}

/**
 * Build non-dictionary identity columns (`thread_id`, `span_id`, `parent_thread_id`, `parent_span_id`)
 * in a single buffer pass with lazy shared parent validity bitmap construction.
 */
export function buildNonDictIdentityColumns(
  buffers: AnySpanBuffer[],
  totalRows: number,
  fields: string[],
  vectors: Column<unknown>[],
): void {
  const threadIds = new BigUint64Array(totalRows);
  const spanIds = new Uint32Array(totalRows);
  const parentThreadIds = new BigUint64Array(totalRows);
  const parentSpanIds = new Uint32Array(totalRows);
  let parentNulls: Uint8Array | undefined;
  let parentNullCount = 0;
  let offset = 0;

  for (let i = 0; i < buffers.length; i++) {
    const buf = buffers[i];
    const count = buf._writeIndex;
    const end = offset + count;
    threadIds.fill(buf.thread_id, offset, end);
    spanIds.fill(buf.span_id, offset, end);
    if (buf._hasParent) {
      parentThreadIds.fill(buf.parent_thread_id, offset, end);
      parentSpanIds.fill(buf.parent_span_id, offset, end);
    } else if (count > 0) {
      if (parentNulls === undefined) {
        parentNulls = new Uint8Array(Math.ceil(totalRows / 8));
        parentNulls.fill(0xff);
      }
      clearBitRange(parentNulls, offset, count);
      parentNullCount += count;
    }
    offset = end;
  }

  fields.push('thread_id');
  vectors.push(makeArrowColumn({ type: uint64(), length: totalRows, nullCount: 0, values: threadIds }));

  fields.push('span_id');
  vectors.push(makeArrowColumn({ type: uint32(), length: totalRows, nullCount: 0, values: spanIds }));

  fields.push('parent_thread_id');
  vectors.push(
    makeArrowColumn({
      type: uint64(),
      length: totalRows,
      nullCount: parentNullCount,
      values: parentThreadIds,
      validity: parentNullCount > 0 ? parentNulls : undefined,
    }),
  );

  fields.push('parent_span_id');
  vectors.push(
    makeArrowColumn({
      type: uint32(),
      length: totalRows,
      nullCount: parentNullCount,
      values: parentSpanIds,
      validity: parentNullCount > 0 ? parentNulls?.slice() : undefined,
    }),
  );
}

export function buildTimestampColumn(
  buffers: AnySpanBuffer[],
  totalRows: number,
  fields: string[],
  vectors: Column<unknown>[],
  borrowChunks = false,
): void {
  const timestampType = timestamp(TimeUnit.NANOSECOND);
  fields.push('timestamp');
  if (borrowChunks) {
    const chunks = buffers.map((buffer) =>
      makeArrowColumn({
        type: timestampType,
        length: buffer._writeIndex,
        nullCount: 0,
        values: buffer.timestamp.subarray(0, buffer._writeIndex),
      }),
    );
    vectors.push(combineColumnChunks(chunks));
    return;
  }
  const allTimestamps = new BigInt64Array(totalRows);
  let offset = 0;
  for (let i = 0; i < buffers.length; i++) {
    const buffer = buffers[i];
    allTimestamps.set(buffer.timestamp.subarray(0, buffer._writeIndex), offset);
    offset += buffer._writeIndex;
  }
  vectors.push(makeArrowColumn({ type: timestampType, length: totalRows, nullCount: 0, values: allTimestamps }));
}

export function canBorrowEntryTypeChunks(buffers: AnySpanBuffer[], borrowChunks: boolean): boolean {
  return borrowChunks && buffers.every((buffer) => buffer.entry_type !== undefined);
}

export function buildEntryTypeColumn(
  buffers: AnySpanBuffer[],
  totalRows: number,
  fields: string[],
  vectors: Column<unknown>[],
  dictType?: ReturnType<typeof dictionary>,
  borrowChunks = false,
  classifiedEntryTypes?: Int8Array,
): void {
  const entryTypeDictionary = PREBUILT_ENTRY_TYPE_DICTIONARY;
  const type = dictType ?? dictionary(ENTRY_TYPE_VALUE_TYPE, int8());
  fields.push('entry_type');
  if (canBorrowEntryTypeChunks(buffers, borrowChunks)) {
    const chunks = buffers.map((buffer) => {
      const source = buffer.entry_type;
      if (source === undefined) throw new TypeError('Current/specialized buffer is missing entry types');
      const values = new Int8Array(source.buffer, source.byteOffset, buffer._writeIndex);
      return makeArrowColumn({
        type,
        length: buffer._writeIndex,
        nullCount: 0,
        values,
        dictionary: entryTypeDictionary,
      });
    });
    vectors.push(combineColumnChunks(chunks));
    return;
  }
  const entryTypeIndices = classifiedEntryTypes ?? new Int8Array(totalRows);
  if (classifiedEntryTypes === undefined) {
    let offset = 0;
    for (let i = 0; i < buffers.length; i++) {
      const buffer = buffers[i];
      for (let row = 0; row < buffer._writeIndex; row++) {
        entryTypeIndices[offset++] = resolveEntryType(buffer, row);
      }
    }
  }
  vectors.push(
    makeArrowColumn({
      type,
      length: totalRows,
      nullCount: 0,
      values: entryTypeIndices,
      dictionary: entryTypeDictionary,
    }),
  );
}

/**
 * Build a per-buffer metadata dictionary column (`package_name`, `package_file`, `git_sha`).
 * Row 0 uses `callsiteMetadata`, rows 1+ use `opMetadata` (per context flow spec).
 */
export function buildPerBufferDictColumn(
  buffers: AnySpanBuffer[],
  totalRows: number,
  fieldName: string,
  metadataGetter: (m: OpMetadata) => string,
  dict: Utf8DictionaryType,
  dictLength: number,
  dictMap: Map<string, number>,
  dictUtf8Offsets: Int32Array,
  dictUtf8Data: Uint8Array,
  fields: string[],
  vectors: Column<unknown>[],
): void {
  const IndexArrayCtor = dictLength <= 255 ? Uint8Array : dictLength <= 65535 ? Uint16Array : Uint32Array;
  const indices = new IndexArrayCtor(totalRows);
  if (dictLength > 1) {
    let offset = 0;
    for (let i = 0; i < buffers.length; i++) {
      const buf = buffers[i];
      const count = buf._writeIndex;
      if (count > 0) {
        const callsiteValue = metadataGetter(buf._callsiteMetadata ?? buf._opMetadata);
        const callsiteIdx = dictMap.get(callsiteValue) ?? 0;
        const opIdx = dictMap.get(metadataGetter(buf._opMetadata)) ?? 0;
        indices[offset] = callsiteIdx;
        if (count > 1 && opIdx !== 0) {
          indices.fill(opIdx, offset + 1, offset + count);
        }
      }
      offset += count;
    }
  }
  fields.push(fieldName);
  vectors.push(
    makeArrowColumn({
      type: dict.type,
      length: totalRows,
      nullCount: 0,
      values: indices,
      dictionary: makeArrowColumn({
        type: dict.valueType,
        length: dictLength,
        nullCount: 0,
        offsets: dictUtf8Offsets,
        values: dictUtf8Data,
      }),
    }),
  );
}

function encodeBinaryCell(
  fieldSchema: Field,
  col: unknown[],
  index: number,
  columnName: string,
  hasExplicitValidity: boolean,
): Uint8Array | null {
  if (!hasExplicitValidity && (col[index] === null || col[index] === undefined)) {
    return null;
  }
  if (fieldSchema.kind !== 'binary' && fieldSchema.physical.type === 'binary') {
    const encoded = fieldSchema.codec.encode(fieldSchema.params, col[index]);
    if (encoded instanceof Uint8Array) return encoded;
    throw new TypeError(`field kind '${fieldSchema.kind}' lowers to a binary column but encoded a ${typeof encoded}`);
  }
  const raw: unknown = col[index];
  if (raw instanceof Uint8Array) return raw;
  throw new Error(`Binary column '${columnName}' must store Uint8Array values`);
}

/**
 * Build a binary Arrow column from SpanBuffer data with lazy validity bitmap allocation.
 */
export function buildBinaryColumnFromBuffers(
  buffers: AnySpanBuffer[],
  columnName: string,
  totalRows: number,
  fieldSchema: Field,
  remaps?: RemapsByBuffer,
): BuiltArrowColumn {
  const allValues: (Uint8Array | null)[] = new Array(totalRows);
  let outIdx = 0;
  let dataLength = 0;
  let nullCount = 0;
  let nullBitmap: Uint8Array | undefined;

  for (let b = 0; b < buffers.length; b++) {
    const buf = buffers[b];
    const sourceName = remaps ? resolveColumnName(buf, columnName, remaps) : columnName;
    const rawCol = buf.getColumnIfAllocated(sourceName);
    const col = Array.isArray(rawCol) ? rawCol : undefined;
    const srcNulls = buf.getNullsIfAllocated(sourceName);
    const count = buf._writeIndex;

    for (let i = 0; i < count; i++) {
      let encodedVal: Uint8Array | null = null;
      if (srcNulls) {
        if ((srcNulls[i >>> 3] & (1 << (i & 7))) !== 0 && col) {
          encodedVal = encodeBinaryCell(fieldSchema, col, i, columnName, true);
        }
      } else if (col) {
        encodedVal = encodeBinaryCell(fieldSchema, col, i, columnName, false);
      }

      allValues[outIdx] = encodedVal;
      if (encodedVal !== null) {
        dataLength += encodedVal.length;
        if (nullBitmap !== undefined) {
          nullBitmap[outIdx >>> 3] |= 1 << (outIdx & 7);
        }
      } else {
        nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, outIdx);
        nullCount++;
      }
      outIdx++;
    }
  }

  const offsets = new Int32Array(totalRows + 1);
  const data = new Uint8Array(dataLength);
  let dataOffset = 0;
  for (let i = 0; i < totalRows; i++) {
    offsets[i] = dataOffset;
    const val = allValues[i];
    if (val !== null) {
      data.set(val, dataOffset);
      dataOffset += val.length;
    }
  }
  offsets[totalRows] = dataOffset;

  const batch = new (batchType(BINARY_TYPE))({
    type: BINARY_TYPE,
    length: totalRows,
    nullCount,
    validity: nullCount > 0 && nullBitmap !== undefined ? nullBitmap : EMPTY_VALIDITY,
    offsets,
    values: data,
  });
  return { column: new Column([batch]), nullCount };
}

/**
 * Append Arrow columns for schema fields shared by user and system schema entries:
 * enum, category, text, number, bigUint64, boolean, and binary.
 */
export function appendSchemaFieldColumns(
  buffers: AnySpanBuffer[],
  totalRows: number,
  schemaFields: readonly ColumnEntry[],
  fields: string[],
  vectors: Column<unknown>[],
  enumLookup: SchemaEnumLookupDescriptor,
  borrowChunks: boolean,
): void {
  for (const [fieldName, fieldSchema] of schemaFields) {
    const lmaoType = laneOfField(fieldSchema);
    const arrowFieldName = getArrowFieldName(fieldName);
    const columnName = fieldName;

    if (lmaoType === 'enum') {
      const descriptor = enumLookup.byField[fieldName];
      if (!descriptor) throw new TypeError(`Enum lookup missing for field '${fieldName}'`);
      const enumValues = descriptor.values;
      const indexArrayCtor = descriptor.indexArrayConstructor;
      const arrowIndexType = indexTypeForCount(enumValues.length);
      const allIndices = new indexArrayCtor(totalRows);
      let offset = 0;
      for (let i = 0; i < buffers.length; i++) {
        const buf = buffers[i];
        const count = buf._writeIndex;
        const column = buf.getColumnIfAllocated(columnName);
        if (column && column instanceof indexArrayCtor) {
          allIndices.set(column.subarray(0, count), offset);
        }
        offset += count;
      }

      const { nullBitmap, nullCount } = concatenateNullBitmaps(buffers, columnName);
      const enumDict = createUtf8DictionaryType(arrowIndexType);
      fields.push(arrowFieldName);

      vectors.push(
        makeArrowColumn({
          type: enumDict.type,
          length: totalRows,
          nullCount,
          values: allIndices,
          validity: nullBitmap,
          dictionary: makeArrowColumn({
            type: enumDict.valueType,
            length: enumValues.length,
            nullCount: 0,
            offsets: descriptor.utf8.offsets,
            values: descriptor.utf8.data,
          }),
        }),
      );
    } else if (lmaoType === 'category') {
      const maskTransform = fieldSchema.hints.mask;
      const {
        dictionary: dictValues,
        indices,
        arrowIndexType,
        nullBitmap,
        nullCount,
      } = buildSortedCategoryDictionary(buffers, columnName, maskTransform);

      const categoryDict = createUtf8DictionaryType(arrowIndexType);
      fields.push(arrowFieldName);
      const { data: categoryUtf8Data, offsets: categoryUtf8Offsets } = globalUtf8Cache.encodeMany(dictValues);

      vectors.push(
        makeArrowColumn({
          type: categoryDict.type,
          length: totalRows,
          nullCount,
          values: indices,
          validity: nullBitmap,
          dictionary: makeArrowColumn({
            type: categoryDict.valueType,
            length: dictValues.length,
            nullCount: 0,
            offsets: categoryUtf8Offsets,
            values: categoryUtf8Data,
          }),
        }),
      );
    } else if (lmaoType === 'text') {
      const maskTransform = fieldSchema.hints.mask;
      const result = buildTextDictionary(buffers, columnName, maskTransform);
      if (result) {
        const { dictionary: dictValues, indices, arrowIndexType, nullBitmap, nullCount } = result;
        const textDict = createUtf8DictionaryType(arrowIndexType);
        fields.push(arrowFieldName);
        const { data: textUtf8Data, offsets: textUtf8Offsets } = globalUtf8Cache.encodeMany(dictValues);

        vectors.push(
          makeArrowColumn({
            type: textDict.type,
            length: totalRows,
            nullCount,
            values: indices,
            validity: nullBitmap,
            dictionary: makeArrowColumn({
              type: textDict.valueType,
              length: dictValues.length,
              nullCount: 0,
              offsets: textUtf8Offsets,
              values: textUtf8Data,
            }),
          }),
        );
      }
    } else if (lmaoType === 'number') {
      const numberType = float64();
      fields.push(arrowFieldName);
      let borrowed: Column<unknown>[] | undefined = borrowChunks ? [] : undefined;
      if (borrowed !== undefined) {
        for (let i = 0; i < buffers.length; i++) {
          const buffer = buffers[i];
          const column = buffer.getColumnIfAllocated(columnName);
          const validity = buffer.getNullsIfAllocated(columnName);
          if (!(column instanceof Float64Array) || !(validity instanceof Uint8Array)) {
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
        let offset = 0;
        for (let i = 0; i < buffers.length; i++) {
          const buffer = buffers[i];
          const count = buffer._writeIndex;
          const column = buffer.getColumnIfAllocated(columnName);
          if (column instanceof Float64Array) {
            allValues.set(column.subarray(0, count), offset);
          }
          offset += count;
        }
        const { nullBitmap, nullCount } = concatenateNullBitmaps(buffers, columnName);
        vectors.push(
          makeArrowColumn({
            type: numberType,
            length: totalRows,
            nullCount,
            values: allValues,
            validity: nullBitmap,
          }),
        );
      }
    } else if (lmaoType === 'boolean') {
      const allValues = new Uint8Array(Math.ceil(totalRows / 8));
      let rowOffset = 0;
      for (let i = 0; i < buffers.length; i++) {
        const buf = buffers[i];
        const count = buf._writeIndex;
        const column = buf.getColumnIfAllocated(columnName);
        if (column instanceof Uint8Array && count > 0) {
          copyBits(allValues, rowOffset, column, 0, count);
        }
        rowOffset += count;
      }

      const { nullBitmap, nullCount } = concatenateNullBitmaps(buffers, columnName);
      fields.push(arrowFieldName);
      vectors.push(
        makeArrowColumn({
          type: bool(),
          length: totalRows,
          nullCount,
          values: allValues,
          validity: nullBitmap,
        }),
      );
    } else if (lmaoType === 'bigUint64') {
      fields.push(arrowFieldName);
      const allValues = new BigUint64Array(totalRows);
      let offset = 0;
      for (let i = 0; i < buffers.length; i++) {
        const buf = buffers[i];
        const count = buf._writeIndex;
        const column = buf.getColumnIfAllocated(columnName);
        if (column instanceof BigUint64Array) {
          allValues.set(column.subarray(0, count), offset);
        }
        offset += count;
      }
      const { nullBitmap, nullCount } = concatenateNullBitmaps(buffers, columnName);
      vectors.push(
        makeArrowColumn({
          type: uint64(),
          length: totalRows,
          nullCount,
          values: allValues,
          validity: nullBitmap,
        }),
      );
    } else if (lmaoType === 'binary') {
      const { column } = buildBinaryColumnFromBuffers(buffers, columnName, totalRows, fieldSchema);
      fields.push(arrowFieldName);
      vectors.push(column);
    }
  }
}

function buildSingleEntryDictColumn(
  fieldName: string,
  utf8Bytes: Uint8Array,
  indices: Uint8Array,
  totalRows: number,
  fields: string[],
  vectors: Column<unknown>[],
): void {
  const dict = createUtf8DictionaryType(uint8());
  const offsets = new Int32Array(2);
  offsets[1] = utf8Bytes.length;
  fields.push(fieldName);
  vectors.push(
    makeArrowColumn({
      type: dict.type,
      length: totalRows,
      nullCount: 0,
      values: indices,
      dictionary: makeArrowColumn({
        type: dict.valueType,
        length: 1,
        nullCount: 0,
        offsets,
        values: utf8Bytes,
      }),
    }),
  );
}

/**
 * Build metadata columns with matching Field definitions for single-batch conversions.
 */
function buildMetadataColumnsWithFields(
  buffers: AnySpanBuffer[],
  totalRows: number,
  borrowChunks = false,
  classifiedEntryTypes?: Int8Array,
): BuiltMetadataColumns {
  const fields: string[] = [];
  const vectors: Column<unknown>[] = [];

  // 1. Timestamp
  buildTimestampColumn(buffers, totalRows, fields, vectors, borrowChunks);

  // 2. Trace ID dictionary
  const firstTraceId = buffers[0].trace_id;
  let singleTraceId = true;
  for (let i = 1; i < buffers.length; i++) {
    if (buffers[i].trace_id !== firstTraceId) {
      singleTraceId = false;
      break;
    }
  }
  if (singleTraceId) {
    buildSingleEntryDictColumn(
      'trace_id',
      globalUtf8Cache.encode(firstTraceId),
      new Uint8Array(totalRows),
      totalRows,
      fields,
      vectors,
    );
  } else {
    const traceIdSet = new Set<TraceId>();
    for (let i = 0; i < buffers.length; i++) traceIdSet.add(buffers[i].trace_id);
    const traceIdArray = Array.from(traceIdSet);
    const traceIdMap = new Map<TraceId, number>();
    for (let i = 0; i < traceIdArray.length; i++) traceIdMap.set(traceIdArray[i], i);
    const traceIdArrowIndexType = indexTypeForCount(traceIdArray.length);
    const TraceIdIndexArrayCtor =
      traceIdArray.length <= 255 ? Uint8Array : traceIdArray.length <= 65535 ? Uint16Array : Uint32Array;
    const traceIdIndices = new TraceIdIndexArrayCtor(totalRows);
    let rowOffset = 0;
    for (let i = 0; i < buffers.length; i++) {
      const buf = buffers[i];
      const traceIdIndex = traceIdMap.get(buf.trace_id) ?? 0;
      if (traceIdIndex !== 0) {
        traceIdIndices.fill(traceIdIndex, rowOffset, rowOffset + buf._writeIndex);
      }
      rowOffset += buf._writeIndex;
    }
    const traceIdDict = createUtf8DictionaryType(traceIdArrowIndexType);
    const encodedTraceIds = globalUtf8Cache.encodeMany(traceIdArray);
    fields.push('trace_id');
    vectors.push(
      makeArrowColumn({
        type: traceIdDict.type,
        length: totalRows,
        nullCount: 0,
        values: traceIdIndices,
        dictionary: makeArrowColumn({
          type: traceIdDict.valueType,
          length: traceIdArray.length,
          nullCount: 0,
          offsets: encodedTraceIds.offsets,
          values: encodedTraceIds.data,
        }),
      }),
    );
  }

  // 3-6. thread_id, span_id, parent_thread_id, parent_span_id
  buildNonDictIdentityColumns(buffers, totalRows, fields, vectors);

  // 7. Entry type
  buildEntryTypeColumn(buffers, totalRows, fields, vectors, undefined, borrowChunks, classifiedEntryTypes);

  // 8-10. Per-buffer metadata columns (package_name, package_file, git_sha)
  const firstMeta = buffers[0]._opMetadata;
  let uniformMeta = buffers[0]._callsiteMetadata === undefined || buffers[0]._callsiteMetadata === firstMeta;
  if (uniformMeta) {
    for (let i = 1; i < buffers.length; i++) {
      const b = buffers[i];
      if (b._opMetadata !== firstMeta || (b._callsiteMetadata !== undefined && b._callsiteMetadata !== firstMeta)) {
        uniformMeta = false;
        break;
      }
    }
  }

  if (uniformMeta) {
    const pkgBytes = firstMeta.package_name_entry?.utf8 ?? globalUtf8Cache.encode(firstMeta.package_name);
    const fileBytes = firstMeta.package_file_entry?.utf8 ?? globalUtf8Cache.encode(firstMeta.package_file);
    const shaBytes = firstMeta.git_sha_entry?.utf8 ?? globalUtf8Cache.encode(firstMeta.git_sha);
    buildSingleEntryDictColumn('package_name', pkgBytes, new Uint8Array(totalRows), totalRows, fields, vectors);
    buildSingleEntryDictColumn('package_file', fileBytes, new Uint8Array(totalRows), totalRows, fields, vectors);
    buildSingleEntryDictColumn('git_sha', shaBytes, new Uint8Array(totalRows), totalRows, fields, vectors);
  } else {
    const metaSpecs: readonly [string, (m: OpMetadata) => string][] = [
      ['package_name', (m: OpMetadata) => m.package_name],
      ['package_file', (m: OpMetadata) => m.package_file],
      ['git_sha', (m: OpMetadata) => m.git_sha],
    ];
    for (const [fieldName, metadataGetter] of metaSpecs) {
      const valueSet = new Set<string>();
      for (let i = 0; i < buffers.length; i++) {
        const buf = buffers[i];
        valueSet.add(metadataGetter(buf._opMetadata));
        if (buf._callsiteMetadata) valueSet.add(metadataGetter(buf._callsiteMetadata));
      }
      const dictValues = Array.from(valueSet);
      const dictMap = new Map<string, number>();
      for (let i = 0; i < dictValues.length; i++) dictMap.set(dictValues[i], i);
      const dict = createUtf8DictionaryType(indexTypeForCount(dictValues.length));
      const encoded = globalUtf8Cache.encodeMany(dictValues);

      buildPerBufferDictColumn(
        buffers,
        totalRows,
        fieldName,
        metadataGetter,
        dict,
        dictValues.length,
        dictMap,
        encoded.offsets,
        encoded.data,
        fields,
        vectors,
      );
    }
  }

  return { fields, vectors };
}

/**
 * Convert multiple buffers into matching field names and Arrow vectors using per-batch dictionaries.
 */
export function convertBuffersToColumns(buffers: AnySpanBuffer[], borrowChunks = false): BuiltMetadataColumns {
  if (buffers.length === 0) return { fields: [], vectors: [] };

  let totalRows = 0;
  for (let i = 0; i < buffers.length; i++) totalRows += buffers[i]._writeIndex;
  if (totalRows === 0) return { fields: [], vectors: [] };

  const schema: LogSchema = buffers[0]._logSchema;
  const enumLookup = resolveEnumLookupDescriptor(schema);
  const fields: string[] = [];
  const vectors: Column<unknown>[] = [];

  const borrowEntryTypes = canBorrowEntryTypeChunks(buffers, borrowChunks);
  const messageResult = buildMessageColumn(buffers, totalRows, undefined, !borrowEntryTypes);
  const metadataResult = buildMetadataColumnsWithFields(
    buffers,
    totalRows,
    borrowChunks,
    messageResult.entryTypeIndices,
  );
  fields.push(...metadataResult.fields);
  vectors.push(...metadataResult.vectors);

  fields.push('message');
  vectors.push(messageResult.column);

  const userSchemaFields = schema._columns.filter(([fieldName]) => !SYSTEM_SCHEMA_FIELD_NAMES.has(fieldName));
  appendSchemaFieldColumns(buffers, totalRows, userSchemaFields, fields, vectors, enumLookup, borrowChunks);
  appendSchemaFieldColumns(
    buffers,
    totalRows,
    populatedSystemSchemaFields(buffers, schema),
    fields,
    vectors,
    enumLookup,
    borrowChunks,
  );

  return { fields, vectors };
}
