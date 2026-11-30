/**
 * Zero-copy conversion from SpanBuffer to Flechette tables
 *
 * Per specs/lmao/01f_arrow_table_structure.md:
 * - Enum columns: Dictionary with compile-time values
 * - Category columns: Dictionary with runtime-built values
 * - Text columns: Plain strings without dictionary
 * - Zero-copy wrap TypedArrays as Arrow vectors
 */

import {
  clearBitRange,
  type ColumnEntry,
  compareStrings,
  createSortedDictionary,
  DictionaryBuilder,
  type FinalizedDictionary,
  getMaskTransform,
  type PreEncodedEntry,
  sortInPlace,
} from '@smoothbricks/arrow-builder';
import {
  batchType,
  binary,
  bool,
  Column,
  type DataType,
  dictionary,
  float64,
  int8,
  type IntType,
  type Table,
  tableFromColumns,
  timestamp,
  TimeUnit,
  uint8,
  uint16,
  uint32,
  uint64,
  type utf8,
} from '@uwdata/flechette';
import { bitmapByteLenKernel, countNullsKernel } from '../arrow/kernels.js';
import { type CapacityStatsEntry, createCapacityStatsTable } from './arrow/capacityStats.js';
import { buildSortedCategoryDictionary, buildTextDictionary } from './arrow/dictionaries.js';
import {
  createUtf8DictionaryType,
  type DictionaryColumnData,
  type GenericColumnData,
  makeArrowColumn,
  type Utf8ColumnData,
  type Utf8DictionaryType,
} from './arrow/flechette.js';
import { type ArrowLease, createArrowLease } from './arrow/lease.js';
import {
  calculateUtf8Offsets,
  combineColumnChunks,
  concatenateFloat64Arrays,
  concatenateNullBitmaps,
  concatenateUint8Arrays,
  encodeUtf8Strings,
  getArrowFieldName,
} from './arrow/utils.js';
import {
  appendVocabularyDictionarySuffix,
  ENTRY_TYPE_VALUE_TYPE,
  getVocabularyDictionaryPrefix,
  PREBUILT_ENTRY_TYPE_DICTIONARY,
} from './arrow/vocabularyDictionary.js';
import {
  type EnumLookupDescriptor,
  resolveEnumLookupDescriptor,
  type SchemaEnumLookupDescriptor,
} from './enumMetadata.js';
import type { RemapDescriptor } from './logBinding.js';
import { resolveEntryType } from './resolveMessage.js';
import {
  ENTRY_TYPE_ERROR,
  ENTRY_TYPE_SPAN_START,
  ENTRY_TYPE_TRACE,
  SYSTEM_SCHEMA_FIELD_NAMES,
} from './schema/systemSchema.js';
import { getBinaryEncoder, getEnumUtf8, storageLaneOf } from './schema/typeGuards.js';
import type { LogSchema } from './schema/types.js';
import { walkSpanTree } from './traceTopology.js';
import type { AnySpanBuffer, OpMetadata } from './types.js';
import { globalUtf8Cache } from './utf8Cache.js';
import type { VocabularyGeneration } from './vocabularyRegistry.js';
import { isThreadSpanView } from './wasm/threadSpanView.js';

const DictBuilder = DictionaryBuilder;
const F64Array = Float64Array;

type BuiltArrowColumn = { column: Column<unknown>; nullCount: number };
type BuiltMetadataColumns = { fields: string[]; vectors: Column<unknown>[] };
type BuiltMessageColumn = { column: Column<unknown>; entryTypeIndices?: Int8Array };
type RemapsByBuffer = WeakMap<AnySpanBuffer, RemapDescriptor>;

const EMPTY_VALIDITY = new Uint8Array(0);
const BINARY_TYPE = binary();
type ArrowColumnDataBase<TType, TValues = unknown> = {
  type: TType;
  length: number;
  nullCount: number;
  data?: TValues;
  nullBitmap?: Uint8Array;
};
type DictionaryColumnBuildData = ArrowColumnDataBase<ReturnType<typeof dictionary>> & {
  dictionary: Column<unknown>;
};
type Utf8ColumnBuildData = ArrowColumnDataBase<ReturnType<typeof utf8>, Uint8Array> & {
  valueOffsets: Int32Array;
};
type GenericColumnBuildData<TType extends DataType = DataType, TValues = unknown> = ArrowColumnDataBase<
  TType,
  TValues
> & {
  dictionary?: never;
  valueOffsets?: never;
};

function buildData<T extends Record<string, unknown>>(data: T): T {
  return data;
}

function buildColumn(data: DictionaryColumnBuildData): Column<unknown>;
function buildColumn(data: Utf8ColumnBuildData): Column<unknown>;
function buildColumn(data: GenericColumnBuildData): Column<unknown>;
function buildColumn(data: DictionaryColumnBuildData | Utf8ColumnBuildData | GenericColumnBuildData): Column<unknown> {
  if (isDictionaryColumnBuildData(data)) {
    const dictionaryData: DictionaryColumnData = {
      type: data.type,
      length: data.length,
      nullCount: data.nullCount,
      values: data.data,
      validity: data.nullBitmap,
      dictionary: data.dictionary,
    };
    return makeArrowColumn(dictionaryData);
  }
  if (isUtf8ColumnBuildData(data)) {
    const utf8Data: Utf8ColumnData = {
      type: data.type,
      length: data.length,
      nullCount: data.nullCount,
      values: data.data,
      validity: data.nullBitmap,
      offsets: data.valueOffsets,
    };
    return makeArrowColumn(utf8Data);
  }
  const genericData: GenericColumnData<DataType> = {
    type: data.type,
    length: data.length,
    nullCount: data.nullCount,
    values: data.data,
    validity: data.nullBitmap,
  };
  return makeArrowColumn(genericData);
}

function isDictionaryColumnBuildData(
  data: DictionaryColumnBuildData | Utf8ColumnBuildData | GenericColumnBuildData,
): data is DictionaryColumnBuildData {
  return 'dictionary' in data && data.dictionary instanceof Column;
}

function isUtf8ColumnBuildData(
  data: DictionaryColumnBuildData | Utf8ColumnBuildData | GenericColumnBuildData,
): data is Utf8ColumnBuildData {
  return 'valueOffsets' in data && data.valueOffsets instanceof Int32Array;
}

function buildTable(fields: string[], vectors: Column<unknown>[]): Table {
  if (fields.length === 0) return tableFromColumns({});
  const columns: Record<string, Column<unknown>> = {};
  for (let index = 0; index < fields.length; index++) {
    columns[fields[index]] = vectors[index];
  }
  return tableFromColumns(columns);
}

function nullValuesLike(sourceValues: unknown, length: number): ArrayBufferView {
  if (sourceValues instanceof BigUint64Array) return new BigUint64Array(length);
  if (sourceValues instanceof BigInt64Array) return new BigInt64Array(length);
  if (sourceValues instanceof Float64Array) return new Float64Array(length);
  if (sourceValues instanceof Float32Array) return new Float32Array(length);
  if (sourceValues instanceof Uint32Array) return new Uint32Array(length);
  if (sourceValues instanceof Uint16Array) return new Uint16Array(length);
  if (sourceValues instanceof Uint8Array) return new Uint8Array(length);
  if (sourceValues instanceof Int32Array) return new Int32Array(length);
  if (sourceValues instanceof Int16Array) return new Int16Array(length);
  if (sourceValues instanceof Int8Array) return new Int8Array(length);
  throw new Error('Cannot synthesize a null Arrow batch for this column type');
}

function nullColumnLike(template: Column<unknown>, length: number): Column<unknown> {
  if (length === 0) return new Column([]);
  const source = template.data[0];
  if (!source) {
    throw new Error('Cannot synthesize a null Arrow batch from an empty column');
  }
  const sourceValues = source.values;
  const packed =
    sourceValues instanceof Uint8Array &&
    sourceValues.length !== source.length &&
    sourceValues.length === Math.ceil(source.length / 8);
  const batch = new (batchType(template.type))({
    type: template.type,
    length,
    nullCount: length,
    validity: new Uint8Array(Math.ceil(length / 8)),
    values: nullValuesLike(sourceValues, packed ? Math.ceil(length / 8) : length),
  });
  const dictionary = Reflect.get(source, 'dictionary');
  const setDictionary = Reflect.get(batch, 'setDictionary');
  if (dictionary instanceof Column && typeof setDictionary === 'function') {
    Reflect.apply(setDictionary, batch, [dictionary]);
  }
  return new Column([batch]);
}

function appendTables(base: Table, extra: Table): Table {
  const names: string[] = [];
  const seen = new Set<string>();
  for (const name of base.names) {
    names.push(name);
    seen.add(name);
  }
  for (const name of extra.names) {
    if (!seen.has(name)) names.push(name);
  }
  const columns: Record<string, Column<unknown>> = {};
  for (const name of names) {
    const left = base.getChild(name);
    const right = extra.getChild(name);
    if (left && right) {
      columns[name] = new Column([...left.data, ...right.data]);
    } else if (left) {
      columns[name] = new Column([...left.data, ...nullColumnLike(left, extra.numRows).data]);
    } else if (right) {
      columns[name] = new Column([...nullColumnLike(right, base.numRows).data, ...right.data]);
    } else {
      throw new Error(`Cannot append tables: missing column '${name}'`);
    }
  }
  return tableFromColumns(columns);
}

function populatedSystemSchemaFields(buffers: AnySpanBuffer[], schema: LogSchema): readonly ColumnEntry[] {
  return schema._columns.filter(
    ([fieldName]) =>
      fieldName !== 'message' &&
      SYSTEM_SCHEMA_FIELD_NAMES.has(fieldName) &&
      buffers.some((buffer) => buffer.getColumnIfAllocated(fieldName) !== undefined),
  );
}

function resolveColumnName(buffer: AnySpanBuffer, outputName: string, remaps: RemapsByBuffer): string {
  return remaps.get(buffer)?.sourceNames[outputName] ?? outputName;
}

function getAllocatedStringColumn(
  buffer: AnySpanBuffer,
  columnName: string,
  remaps?: RemapsByBuffer,
): string[] | undefined {
  const sourceName = remaps ? resolveColumnName(buffer, columnName, remaps) : columnName;
  const column = buffer.getColumnIfAllocated(sourceName);
  if (!Array.isArray(column)) {
    return undefined;
  }
  return isStringArray(column) ? column : undefined;
}

function getAllocatedBinaryColumn(
  buffer: AnySpanBuffer,
  columnName: string,
  remaps?: RemapsByBuffer,
): unknown[] | undefined {
  const sourceName = remaps ? resolveColumnName(buffer, columnName, remaps) : columnName;
  const column = buffer.getColumnIfAllocated(sourceName);
  return Array.isArray(column) ? column : undefined;
}

//#region smoo/lmao!n/scope-attributes.arrow-fill
// Cold-path scope materialization (01i): scope values fill NULL cells (no direct write) at
// Arrow conversion. These typed readers pull from the buffer's immutable _scopeValues; the
// per-column fill loops below call them so a row with a direct write keeps its value and scope
// only fills the gaps.
function getStringScopeValue(buffer: AnySpanBuffer, fieldName: string, remaps?: RemapsByBuffer): string | undefined {
  const sourceName = remaps ? resolveColumnName(buffer, fieldName, remaps) : fieldName;
  const value = buffer._scopeValues?.[sourceName];
  return typeof value === 'string' ? value : undefined;
}

function getNumberScopeValue(buffer: AnySpanBuffer, fieldName: string, remaps?: RemapsByBuffer): number | undefined {
  const sourceName = remaps ? resolveColumnName(buffer, fieldName, remaps) : fieldName;
  const value = buffer._scopeValues?.[sourceName];
  return typeof value === 'number' ? value : undefined;
}

function getBooleanScopeValue(buffer: AnySpanBuffer, fieldName: string, remaps?: RemapsByBuffer): boolean | undefined {
  const sourceName = remaps ? resolveColumnName(buffer, fieldName, remaps) : fieldName;
  const value = buffer._scopeValues?.[sourceName];
  return typeof value === 'boolean' ? value : undefined;
}
//#endregion smoo/lmao!n/scope-attributes.arrow-fill

function requireUint8Array(value: unknown, message: string): Uint8Array {
  if (!(value instanceof Uint8Array)) {
    throw new Error(message);
  }
  return value;
}

function isStringArray(value: unknown): value is string[] {
  return Array.isArray(value) && value.every((entry) => typeof entry === 'string' || entry == null);
}

function indexTypeForCount(count: number): IntType {
  if (count <= 0x100) return uint8();
  if (count <= 0x1_0000) return uint16();
  return uint32();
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

function buildMessageColumn(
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
  const nullBitmap = new Uint8Array(Math.ceil(totalRows / 8));
  let nullCount = 0;
  let rowOffset = 0;
  let suffixValues: string[] | undefined;
  let suffixIndices: Map<string, number> | undefined;

  for (const buffer of buffers) {
    const messageIdentityStorage =
      buffer._messagePhysicalLayout === 'current'
        ? 'local-u16'
        : buffer._messagePhysicalLayout === 'specialized'
          ? 'global-u32'
          : 'packed-row-headers';
    for (let row = 0; row < buffer._writeIndex; row++) {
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
      nullBitmap[outputRow >>> 3] |= 1 << (outputRow & 7);
    }
    rowOffset += buffer._writeIndex;
  }

  let messageDictionary = prefix.column;
  if (suffixValues !== undefined) {
    const encoded = globalUtf8Cache.encodeMany(suffixValues);
    const suffix = buildColumn(
      buildData({
        type: prefix.valueType,
        offset: 0,
        length: suffixValues.length,
        nullCount: 0,
        valueOffsets: encoded.offsets,
        data: encoded.data,
      }),
    );
    messageDictionary = appendVocabularyDictionarySuffix(prefix, suffix, suffixValues);
  }

  return {
    column: buildColumn(
      buildData({
        type:
          dictionaryId === undefined
            ? dictionary(prefix.valueType, uint32())
            : dictionary(prefix.valueType, uint32(), false, dictionaryId),
        offset: 0,
        length: totalRows,
        nullCount,
        data: indices,
        nullBitmap: nullCount > 0 ? nullBitmap : undefined,
        dictionary: messageDictionary,
      }),
    ),
    entryTypeIndices,
  };
}

// ═══════════════════════════════════════════════════════════════════════════════
// Shared metadata column helpers (used by both buildMetadataColumnsWithFields
// and convertBuffersWithSharedDicts to avoid duplication)
// ═══════════════════════════════════════════════════════════════════════════════

/**
 * Build non-dictionary identity columns: timestamp, thread_id, span_id, parent_thread_id, parent_span_id.
 * These are identical in both single-batch and shared-dict paths.
 *
 * Callers are responsible for inserting trace_id (dictionary column) at the correct position
 * and entry_type (dictionary column) after these columns.
 */
function buildNonDictIdentityColumns(
  buffers: AnySpanBuffer[],
  totalRows: number,
  fields: string[],
  vectors: Column<unknown>[],
): void {
  // thread_id (BigUint64Array, constant per buffer)
  const threadIds = new BigUint64Array(totalRows);
  let offset = 0;
  for (const buf of buffers) {
    threadIds.fill(buf.thread_id, offset, offset + buf._writeIndex);
    offset += buf._writeIndex;
  }
  fields.push('thread_id');
  vectors.push(buildColumn(buildData({ type: uint64(), offset: 0, length: totalRows, nullCount: 0, data: threadIds })));

  // span_id (Uint32Array, constant per buffer)
  const spanIds = new Uint32Array(totalRows);
  offset = 0;
  for (const buf of buffers) {
    spanIds.fill(buf.span_id, offset, offset + buf._writeIndex);
    offset += buf._writeIndex;
  }
  fields.push('span_id');
  vectors.push(buildColumn(buildData({ type: uint32(), offset: 0, length: totalRows, nullCount: 0, data: spanIds })));

  // parent_thread_id (nullable BigUint64Array)
  const parentThreadIds = new BigUint64Array(totalRows);
  const parentThreadIdNulls = new Uint8Array(Math.ceil(totalRows / 8));
  parentThreadIdNulls.fill(0xff);
  let parentThreadIdNullCount = 0;
  offset = 0;
  for (const buf of buffers) {
    if (buf._hasParent) {
      parentThreadIds.fill(buf.parent_thread_id, offset, offset + buf._writeIndex);
    } else {
      clearBitRange(parentThreadIdNulls, offset, buf._writeIndex);
      parentThreadIdNullCount += buf._writeIndex;
    }
    offset += buf._writeIndex;
  }
  fields.push('parent_thread_id');
  vectors.push(
    buildColumn(
      buildData({
        type: uint64(),
        offset: 0,
        length: totalRows,
        nullCount: parentThreadIdNullCount,
        data: parentThreadIds,
        nullBitmap: parentThreadIdNullCount > 0 ? parentThreadIdNulls : undefined,
      }),
    ),
  );

  // parent_span_id (nullable Uint32Array)
  const parentSpanIds = new Uint32Array(totalRows);
  const parentSpanIdNulls = new Uint8Array(Math.ceil(totalRows / 8));
  parentSpanIdNulls.fill(0xff);
  let parentSpanIdNullCount = 0;
  offset = 0;
  for (const buf of buffers) {
    if (buf._hasParent) {
      parentSpanIds.fill(buf.parent_span_id, offset, offset + buf._writeIndex);
    } else {
      clearBitRange(parentSpanIdNulls, offset, buf._writeIndex);
      parentSpanIdNullCount += buf._writeIndex;
    }
    offset += buf._writeIndex;
  }
  fields.push('parent_span_id');
  vectors.push(
    buildColumn(
      buildData({
        type: uint32(),
        offset: 0,
        length: totalRows,
        nullCount: parentSpanIdNullCount,
        data: parentSpanIds,
        nullBitmap: parentSpanIdNullCount > 0 ? parentSpanIdNulls : undefined,
      }),
    ),
  );
}

function buildTimestampColumn(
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
      buildColumn(
        buildData({
          type: timestampType,
          offset: 0,
          length: buffer._writeIndex,
          nullCount: 0,
          data: buffer.timestamp.subarray(0, buffer._writeIndex),
        }),
      ),
    );
    vectors.push(combineColumnChunks(chunks));
    return;
  }
  const allTimestamps = new BigInt64Array(totalRows);
  let offset = 0;
  for (const buffer of buffers) {
    allTimestamps.set(buffer.timestamp.subarray(0, buffer._writeIndex), offset);
    offset += buffer._writeIndex;
  }
  vectors.push(
    buildColumn(buildData({ type: timestampType, offset: 0, length: totalRows, nullCount: 0, data: allTimestamps })),
  );
}

function canBorrowEntryTypeChunks(buffers: AnySpanBuffer[], borrowChunks: boolean): boolean {
  return borrowChunks && buffers.every((buffer) => buffer.entry_type !== undefined);
}

function buildEntryTypeColumn(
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
      return buildColumn(
        buildData({
          type,
          offset: 0,
          length: buffer._writeIndex,
          nullCount: 0,
          data: values,
          dictionary: entryTypeDictionary,
        }),
      );
    });
    vectors.push(combineColumnChunks(chunks));
    return;
  }
  const entryTypeIndices = classifiedEntryTypes ?? new Int8Array(totalRows);
  if (classifiedEntryTypes === undefined) {
    let offset = 0;
    for (const buffer of buffers) {
      for (let row = 0; row < buffer._writeIndex; row++) {
        entryTypeIndices[offset++] = resolveEntryType(buffer, row);
      }
    }
  }
  vectors.push(
    buildColumn(
      buildData({
        type,
        offset: 0,
        length: totalRows,
        nullCount: 0,
        data: entryTypeIndices,
        dictionary: entryTypeDictionary,
      }),
    ),
  );
}

/**
 * Build a per-buffer metadata dictionary column (package_name, package_file, git_sha).
 * Row 0 uses callsiteMetadata, rows 1+ use opMetadata (per context flow spec).
 */
function buildPerBufferDictColumn(
  buffers: AnySpanBuffer[],
  totalRows: number,
  fieldName: string,
  metadataGetter: (m: OpMetadata) => string,
  dict: Utf8DictionaryType,
  dictValues: string[],
  dictMap: Map<string, number>,
  dictUtf8Offsets: Int32Array,
  dictUtf8Data: Uint8Array,
  fields: string[],
  vectors: Column<unknown>[],
): void {
  const uniqueCount = dictValues.length;
  const IndexArrayCtor = uniqueCount <= 255 ? Uint8Array : uniqueCount <= 65535 ? Uint16Array : Uint32Array;
  const indices = new IndexArrayCtor(totalRows);
  let offset = 0;
  for (const buf of buffers) {
    const callsiteValue = metadataGetter(buf._callsiteMetadata ?? buf._opMetadata);
    const callsiteIdx = dictMap.get(callsiteValue) ?? 0;
    const opIdx = dictMap.get(metadataGetter(buf._opMetadata)) ?? 0;
    indices[offset] = callsiteIdx;
    if (buf._writeIndex > 1) {
      indices.fill(opIdx, offset + 1, offset + buf._writeIndex);
    }
    offset += buf._writeIndex;
  }
  fields.push(fieldName);
  vectors.push(
    buildColumn(
      buildData({
        type: dict.type,
        offset: 0,
        length: totalRows,
        nullCount: 0,
        data: indices,
        dictionary: buildColumn(
          buildData({
            type: dict.valueType,
            offset: 0,
            length: dictValues.length,
            nullCount: 0,
            valueOffsets: dictUtf8Offsets,
            data: dictUtf8Data,
          }),
        ),
      }),
    ),
  );
}

/**
 * Build a binary Arrow column from SpanBuffer data.
 * Shared by both convertBuffersToTable and convertBuffersWithSharedDicts.
 *
 * Binary columns store arbitrary bytes (raw Uint8Array or encoder-encoded objects).
 * At flush time, the encoder (if present) transforms stored values into Uint8Array.
 */
function buildBinaryColumnFromBuffers(
  buffers: AnySpanBuffer[],
  columnName: string,
  totalRows: number,
  fieldSchema: unknown,
  remaps?: RemapsByBuffer,
): BuiltArrowColumn {
  const encoder = getBinaryEncoder(fieldSchema);

  // Collect all values from buffers, encode each if encoder is present
  const allValues: (Uint8Array | null)[] = [];
  for (const buf of buffers) {
    const col = getAllocatedBinaryColumn(buf, columnName, remaps);
    const sourceName = remaps ? resolveColumnName(buf, columnName, remaps) : columnName;
    const srcNulls = buf.getNullsIfAllocated(sourceName);
    for (let i = 0; i < buf._writeIndex; i++) {
      if (srcNulls) {
        const isValid = (srcNulls[i >>> 3] & (1 << (i & 7))) !== 0;
        if (isValid && col) {
          const raw = col[i];
          allValues.push(
            encoder
              ? encoder.encode(raw)
              : requireUint8Array(raw, `Binary column '${columnName}' must store Uint8Array values`),
          );
        } else {
          allValues.push(null);
        }
      } else if (col) {
        // No null bitmap -- column allocated but check for undefined/null values
        const raw = col[i];
        if (raw != null) {
          allValues.push(
            encoder
              ? encoder.encode(raw)
              : requireUint8Array(raw, `Binary column '${columnName}' must store Uint8Array values`),
          );
        } else {
          allValues.push(null);
        }
      } else {
        allValues.push(null);
      }
    }
  }

  // Build offsets and concatenated data buffer
  const offsets = new Int32Array(totalRows + 1);
  let dataLength = 0;
  for (let i = 0; i < allValues.length; i++) {
    offsets[i] = dataLength;
    const value = allValues[i];
    if (value !== null) {
      dataLength += value.length;
    }
  }
  offsets[allValues.length] = dataLength;

  const data = new Uint8Array(dataLength);
  let dataOffset = 0;
  let nullCount = 0;
  const nullBitmapSize = Math.ceil(totalRows / 8);
  const nullBitmap = new Uint8Array(nullBitmapSize);
  for (let i = 0; i < allValues.length; i++) {
    const val = allValues[i];
    if (val !== null) {
      data.set(val, dataOffset);
      dataOffset += val.length;
      // Mark valid in null bitmap
      nullBitmap[i >>> 3] |= 1 << (i & 7);
    } else {
      nullCount++;
    }
  }

  // Build Arrow Binary column via flechette
  const batch = new (batchType(BINARY_TYPE))({
    type: BINARY_TYPE,
    length: totalRows,
    nullCount,
    validity: nullCount > 0 ? nullBitmap : EMPTY_VALIDITY,
    offsets,
    values: data,
  });
  return { column: new Column([batch]), nullCount };
}

/**
 * Convert SpanBuffer (and its overflow chain) to an Arrow table.
 *
 * **Dictionary handling**: Each table batch has its own dictionary data.
 * Dictionaries are built from the data in this batch only and are not shared
 * with other batches, even when combined into a Table.
 */
export function convertToTable(buffer: AnySpanBuffer, borrowChunks = false): Table {
  const buffers: AnySpanBuffer[] = [];
  let currentBuffer: AnySpanBuffer | undefined = buffer;
  while (currentBuffer) {
    buffers.push(currentBuffer);
    currentBuffer = currentBuffer._overflow;
  }
  return convertBuffersToTable(buffers, borrowChunks);
}

/**
 * Convert multiple buffers to a single table.
 *
 * **Dictionary handling**: Each table batch has its own dictionary data.
 * Dictionaries are built from the data in this batch only and are not shared
 * with other batches, even when combined into a Table.
 */
function convertBuffersToTable(buffers: AnySpanBuffer[], borrowChunks = false): Table {
  if (buffers.length === 0) return tableFromColumns({});

  const totalRows = buffers.reduce((sum, buf) => sum + buf._writeIndex, 0);
  if (totalRows === 0) return tableFromColumns({});

  const schema: LogSchema = buffers[0]._logSchema;
  const enumLookup = resolveEnumLookupDescriptor(schema);

  // Build vectors first, then derive schema from them
  // This ensures Field types and vector data types are identical (Arrow IPC requirement)
  const fields: string[] = [];
  const vectors: Column<unknown>[] = [];

  const borrowEntryTypes = canBorrowEntryTypeChunks(buffers, borrowChunks);
  const messageResult = buildMessageColumn(buffers, totalRows, undefined, !borrowEntryTypes);
  // Build metadata columns - returns both fields and vectors with matching types.
  const metadataResult = buildMetadataColumnsWithFields(
    buffers,
    totalRows,
    borrowChunks,
    messageResult.entryTypeIndices,
  );
  fields.push(...metadataResult.fields);
  vectors.push(...metadataResult.vectors);

  // Static vocabulary values form an immutable prefix. Only raw messages
  // missing from that prefix are interned into a first-seen suffix.
  fields.push('message');
  vectors.push(messageResult.column);

  // Build user attribute vectors from the merged schema's user fields.
  const userSchemaFields = schema._columns.filter(([fieldName]) => !SYSTEM_SCHEMA_FIELD_NAMES.has(fieldName));
  appendSchemaFieldColumns(buffers, totalRows, userSchemaFields, fields, vectors, enumLookup, borrowChunks);

  // Populated system attribute columns, derived from the same maintained schema
  // definitions (SSoT) — never a hand-maintained field list. `message` is
  // emitted above; unpopulated lazy lanes stay absent instead of materializing
  // empty columns.
  appendSchemaFieldColumns(
    buffers,
    totalRows,
    populatedSystemSchemaFields(buffers, schema),
    fields,
    vectors,
    enumLookup,
    borrowChunks,
  );

  return buildTable(fields, vectors);
}

/**
 * Append Arrow columns for schema fields shared by user and system schema
 * entries: enum, category, text, number, bigUint64, boolean, and binary.
 */
function appendSchemaFieldColumns(
  buffers: AnySpanBuffer[],
  totalRows: number,
  schemaFields: readonly ColumnEntry[],
  fields: string[],
  vectors: Column<unknown>[],
  enumLookup: SchemaEnumLookupDescriptor,
  borrowChunks: boolean,
): void {
  for (const [fieldName, fieldSchema] of schemaFields) {
    const lmaoType = storageLaneOf(fieldSchema);
    const arrowFieldName = getArrowFieldName(fieldName);
    const columnName = fieldName; // User columns have no prefix

    if (lmaoType === 'enum') {
      const descriptor = enumLookup.byField[fieldName];
      if (!descriptor) throw new TypeError(`Enum lookup missing for field '${fieldName}'`);
      const enumValues = descriptor.values;
      const enumUtf8 = getEnumUtf8(fieldSchema);
      const indexArrayCtor = descriptor.indexArrayConstructor;
      const arrowIndexType = indexTypeForCount(enumValues.length);
      // Collect value arrays - need to handle different TypedArray types
      const valueArrays: (Uint8Array | Uint16Array | Uint32Array)[] = [];
      for (const buf of buffers) {
        const column = buf.getColumnIfAllocated(columnName);
        if (column && column instanceof indexArrayCtor) {
          valueArrays.push(column.subarray(0, buf._writeIndex).slice());
        } else {
          valueArrays.push(new indexArrayCtor(buf._writeIndex));
        }
      }

      // Concatenate arrays based on type
      let allIndices: Uint8Array | Uint16Array | Uint32Array;
      if (indexArrayCtor === Uint8Array) {
        const uint8ValueArrays: Uint8Array[] = [];
        for (const array of valueArrays) {
          if (!(array instanceof Uint8Array)) {
            throw new Error(`Enum column '${columnName}' expected Uint8Array chunks`);
          }
          uint8ValueArrays.push(array);
        }
        allIndices = concatenateUint8Arrays(uint8ValueArrays);
      } else {
        const totalLength = valueArrays.reduce((sum, arr) => sum + arr.length, 0);
        allIndices = new indexArrayCtor(totalLength);
        let offset = 0;
        for (const arr of valueArrays) {
          allIndices.set(arr, offset);
          offset += arr.length;
        }
      }

      const { nullBitmap, nullCount } = concatenateNullBitmaps(buffers, columnName);

      // One dictionary type/value-type pair per column: Flechette resolves
      // IPC dictionary ids by instance identity of the value type.
      const enumDict = createUtf8DictionaryType(arrowIndexType);
      fields.push(arrowFieldName);

      const enumDictData = buildData({
        type: enumDict.valueType,
        offset: 0,
        length: enumValues.length,
        nullCount: 0,
        valueOffsets: enumUtf8?.offsets ?? calculateUtf8Offsets(enumValues),
        data: enumUtf8?.concatenated ?? encodeUtf8Strings(enumValues),
      });

      const enumData = buildData({
        type: enumDict.type,
        offset: 0,
        length: totalRows,
        nullCount,
        data: allIndices,
        nullBitmap,
        dictionary: buildColumn(enumDictData),
      });

      vectors.push(buildColumn(enumData));
    } else if (lmaoType === 'category') {
      // Get mask transform from schema metadata (if present)
      const maskTransform = getMaskTransform(fieldSchema);
      const {
        dictionary: dictValues,
        indices,
        arrowIndexType,
        nullBitmap,
        nullCount,
      } = buildSortedCategoryDictionary(buffers, columnName, maskTransform);

      // One dictionary type/value-type pair per column: Flechette resolves
      // IPC dictionary ids by instance identity of the value type.
      const categoryDict = createUtf8DictionaryType(arrowIndexType);
      fields.push(arrowFieldName);

      const { data: categoryUtf8Data, offsets: categoryUtf8Offsets } = globalUtf8Cache.encodeMany(dictValues);

      const categoryDictData = buildData({
        type: categoryDict.valueType,
        offset: 0,
        length: dictValues.length,
        nullCount: 0,
        valueOffsets: categoryUtf8Offsets,
        data: categoryUtf8Data,
      });

      const categoryData = buildData({
        type: categoryDict.type,
        offset: 0,
        length: totalRows,
        nullCount,
        data: indices,
        nullBitmap,
        dictionary: buildColumn(categoryDictData),
      });

      vectors.push(buildColumn(categoryData));
    } else if (lmaoType === 'text') {
      // Get mask transform from schema metadata (if present)
      const maskTransform = getMaskTransform(fieldSchema);
      const result = buildTextDictionary(buffers, columnName, maskTransform);
      if (result) {
        const { dictionary: dictValues, indices, arrowIndexType, nullBitmap, nullCount } = result;

        // One dictionary type/value-type pair per column: Flechette resolves
        // IPC dictionary ids by instance identity of the value type.
        const textDict = createUtf8DictionaryType(arrowIndexType);
        fields.push(arrowFieldName);

        const { data: textUtf8Data, offsets: textUtf8Offsets } = globalUtf8Cache.encodeMany(dictValues);

        const textDictData = buildData({
          type: textDict.valueType,
          offset: 0,
          length: dictValues.length,
          nullCount: 0,
          valueOffsets: textUtf8Offsets,
          data: textUtf8Data,
        });

        const textData = buildData({
          type: textDict.type,
          offset: 0,
          length: totalRows,
          nullCount,
          data: indices,
          nullBitmap,
          dictionary: buildColumn(textDictData),
        });

        vectors.push(buildColumn(textData));
      }
    } else if (lmaoType === 'number') {
      const numberType = float64();
      fields.push(arrowFieldName);
      const borrowed = borrowChunks
        ? buffers.map((buffer) => {
            const column = buffer.getColumnIfAllocated(columnName);
            const validity = buffer.getNullsIfAllocated(columnName);
            if (!(column instanceof Float64Array) || !(validity instanceof Uint8Array)) return undefined;
            return buildColumn(
              buildData({
                type: numberType,
                offset: 0,
                length: buffer._writeIndex,
                nullCount: countNullsKernel(validity, buffer._writeIndex),
                data: column.subarray(0, buffer._writeIndex),
                nullBitmap: validity.subarray(0, bitmapByteLenKernel(buffer._writeIndex)),
              }),
            );
          })
        : undefined;
      if (borrowed?.every((chunk): chunk is Column<unknown> => chunk !== undefined)) {
        vectors.push(combineColumnChunks(borrowed));
      } else {
        const valueArrays: Float64Array[] = [];
        for (const buffer of buffers) {
          const column = buffer.getColumnIfAllocated(columnName);
          valueArrays.push(
            column instanceof Float64Array
              ? column.subarray(0, buffer._writeIndex).slice()
              : new F64Array(buffer._writeIndex),
          );
        }
        const allValues = concatenateFloat64Arrays(valueArrays);
        const { nullBitmap, nullCount } = concatenateNullBitmaps(buffers, columnName);
        vectors.push(
          buildColumn(
            buildData({
              type: numberType,
              offset: 0,
              length: totalRows,
              nullCount,
              data: allValues,
              nullBitmap,
            }),
          ),
        );
      }
    } else if (lmaoType === 'boolean') {
      const valueArrays: Uint8Array[] = [];

      for (const buf of buffers) {
        const column = buf.getColumnIfAllocated(columnName);
        if (column && column instanceof Uint8Array) {
          const requiredBytes = Math.ceil(buf._writeIndex / 8);
          valueArrays.push(column.subarray(0, requiredBytes).slice());
        } else {
          const requiredBytes = Math.ceil(buf._writeIndex / 8);
          valueArrays.push(new Uint8Array(requiredBytes));
        }
      }

      const allValues = concatenateUint8Arrays(valueArrays);
      const { nullBitmap, nullCount } = concatenateNullBitmaps(buffers, columnName);

      const boolType = bool();
      fields.push(arrowFieldName);

      const boolData = buildData({
        type: boolType,
        offset: 0,
        length: totalRows,
        nullCount,
        data: allValues,
        nullBitmap,
      });

      vectors.push(buildColumn(boolData));
    } else if (lmaoType === 'bigUint64') {
      fields.push(arrowFieldName);
      const allValues = new BigUint64Array(totalRows);
      let offset = 0;
      for (const buf of buffers) {
        const column = buf.getColumnIfAllocated(columnName);
        if (column instanceof BigUint64Array) {
          allValues.set(column.subarray(0, buf._writeIndex), offset);
        }
        offset += buf._writeIndex;
      }
      const { nullBitmap, nullCount } = concatenateNullBitmaps(buffers, columnName);
      vectors.push(
        buildColumn(
          buildData({
            type: uint64(),
            offset: 0,
            length: totalRows,
            nullCount,
            data: allValues,
            nullBitmap,
          }),
        ),
      );
    } else if (lmaoType === 'binary') {
      // Binary columns: raw Uint8Array or encoder-wrapped values (e.g. msgpack)
      const { column } = buildBinaryColumnFromBuffers(buffers, columnName, totalRows, fieldSchema);
      fields.push(arrowFieldName);
      vectors.push(column);
    }
  }
}

/**
 * Build metadata columns with matching Field definitions.
 * Returns both fields and vectors with identical Dictionary type instances.
 * This is required for Arrow IPC serialization - Schema validates that
 * fields with same dictionary ID have identical type object references.
 */
function buildMetadataColumnsWithFields(
  buffers: AnySpanBuffer[],
  totalRows: number,
  borrowChunks = false,
  classifiedEntryTypes?: Int8Array,
): BuiltMetadataColumns {
  const fields: string[] = [];
  const vectors: Column<unknown>[] = [];

  // Column order: timestamp, trace_id, thread_id, span_id, parent_thread_id, parent_span_id,
  //               entry_type, package_name, package_file, git_sha

  // 1. Timestamp
  buildTimestampColumn(buffers, totalRows, fields, vectors, borrowChunks);

  // 2. Trace ID dictionary (built inline from buffers)
  const traceIdSet = new Set<string>();
  for (const buf of buffers) traceIdSet.add(buf.trace_id);
  const traceIdArray = Array.from(traceIdSet);
  const traceIdMap = new Map(traceIdArray.map((id, idx) => [id, idx]));
  const traceIdArrowIndexType = indexTypeForCount(traceIdArray.length);
  const TraceIdIndexArrayCtor =
    traceIdArray.length <= 255 ? Uint8Array : traceIdArray.length <= 65535 ? Uint16Array : Uint32Array;

  const traceIdIndices = new TraceIdIndexArrayCtor(totalRows);
  let rowOffset = 0;
  for (const buf of buffers) {
    const traceIdIndex = traceIdMap.get(buf.trace_id);
    if (traceIdIndex === undefined) {
      throw new Error(`TraceId index not found for: ${buf.trace_id}`);
    }
    traceIdIndices.fill(traceIdIndex, rowOffset, rowOffset + buf._writeIndex);
    rowOffset += buf._writeIndex;
  }
  const traceIdDict = createUtf8DictionaryType(traceIdArrowIndexType);
  fields.push('trace_id');
  vectors.push(
    buildColumn(
      buildData({
        type: traceIdDict.type,
        offset: 0,
        length: totalRows,
        nullCount: 0,
        data: traceIdIndices,
        dictionary: buildColumn(
          buildData({
            type: traceIdDict.valueType,
            offset: 0,
            length: traceIdArray.length,
            nullCount: 0,
            valueOffsets: calculateUtf8Offsets(traceIdArray),
            data: encodeUtf8Strings(traceIdArray),
          }),
        ),
      }),
    ),
  );

  // 3-6. thread_id, span_id, parent_thread_id, parent_span_id
  buildNonDictIdentityColumns(buffers, totalRows, fields, vectors);

  // 7. Entry type
  buildEntryTypeColumn(buffers, totalRows, fields, vectors, undefined, borrowChunks, classifiedEntryTypes);

  // 8-10. Per-buffer metadata columns (package_name, package_file, git_sha)
  for (const [fieldName, metadataGetter] of [
    ['package_name', (m: OpMetadata) => m.package_name],
    ['package_file', (m: OpMetadata) => m.package_file],
    ['git_sha', (m: OpMetadata) => m.git_sha],
  ] as [string, (m: OpMetadata) => string][]) {
    const valueSet = new Set<string>();
    for (const buf of buffers) {
      valueSet.add(metadataGetter(buf._opMetadata));
      if (buf._callsiteMetadata) valueSet.add(metadataGetter(buf._callsiteMetadata));
    }
    const dictValues = Array.from(valueSet);
    const dictMap = new Map(dictValues.map((v, i) => [v, i]));
    const arrowIndexType = indexTypeForCount(dictValues.length);
    const dict = createUtf8DictionaryType(arrowIndexType);

    buildPerBufferDictColumn(
      buffers,
      totalRows,
      fieldName,
      metadataGetter,
      dict,
      dictValues,
      dictMap,
      calculateUtf8Offsets(dictValues),
      encodeUtf8Strings(dictValues),
      fields,
      vectors,
    );
  }

  return { fields, vectors };
}

type MemoryEpochPin = { readonly buffer: ArrayBuffer; release(): void };
type EpochPinnableAllocator = { pinMemoryEpoch(): MemoryEpochPin };
type EpochPinnableBuffer = AnySpanBuffer & { readonly _allocator: EpochPinnableAllocator };

function isEpochPinnableBuffer(buffer: AnySpanBuffer): buffer is EpochPinnableBuffer {
  if (!('_allocator' in buffer)) return false;
  const allocator = Reflect.get(buffer, '_allocator');
  return (
    typeof allocator === 'object' &&
    allocator !== null &&
    typeof Reflect.get(allocator, 'pinMemoryEpoch') === 'function'
  );
}

function createLeasedConversion(
  root: AnySpanBuffer,
  buffers: readonly AnySpanBuffer[],
  build: (borrowChunks: boolean) => Table,
): ArrowLease {
  const topology = root._traceRoot._topology;
  topology.assertLive(root);
  const releaseTopology = topology.acquireLease();
  const generations = new Set<VocabularyGeneration>();
  const allocators = new Set<EpochPinnableAllocator>();
  for (const buffer of buffers) {
    generations.add(buffer._vocabularyGeneration);
    if (isEpochPinnableBuffer(buffer)) allocators.add(buffer._allocator);
  }

  const epochPins = Array.from(allocators, (allocator) => allocator.pinMemoryEpoch());
  // WASM linear-memory growth cannot preserve borrowed JS TypedArray views, so
  // its leased result uses the existing Arrow-owned copy path. JS heap buffers
  // expose their physical chunks directly under the topology lease.
  const borrowChunks = epochPins.length === 0;
  try {
    const table = build(borrowChunks);
    for (const pin of epochPins) pin.release();
    return createArrowLease(table, [...buffers, ...generations], [releaseTopology]);
  } catch (error) {
    for (const pin of epochPins) pin.release();
    releaseTopology();
    throw error;
  }
}

/**
 * Convert SpanBuffer (and its overflow chain) to Arrow Table
 */
export function convertToArrowTable<_T extends LogSchema = LogSchema>(buffer: AnySpanBuffer): Table {
  const batch = convertToTable(buffer);
  if (batch.numRows === 0) return tableFromColumns({});
  return batch;
}

/** Borrow JS physical Arrow chunks until the returned lease is released. */
export function convertToLeasedArrowTable(buffer: AnySpanBuffer): ArrowLease {
  const buffers: AnySpanBuffer[] = [];
  let segment: AnySpanBuffer | undefined = buffer;
  while (segment) {
    buffers.push(segment);
    segment = segment._overflow;
  }
  return createLeasedConversion(buffer, buffers, (borrowChunks) => {
    const table = convertToTable(buffer, borrowChunks);
    return table.numRows === 0 ? tableFromColumns({}) : table;
  });
}

//#region smoo/lmao!n/arrow-tree-walker-single-batch.span-start
/**
 * Convert a span's start row alone — row 0 of its buffer — to an Arrow table.
 *
 * A reader sees a span that has not ended by its start row. Converting an open span's
 * whole buffer would also emit row 1, the completion pre-armed as `span-exception` at
 * timestamp 0 so that a span abandoned mid-flight still ends: a span in flight would read
 * as failed at the epoch. This conversion emits row 0 as it reads now, so a host can hand
 * a span over the moment it opens and its whole buffer ({@link convertToArrowTable}) once
 * it ends; that later copy of the start row carries the final attribute values. The
 * table owns its values: later writes to the span do not reach it.
 *
 * Takes a JS-heap span buffer. A thread-lane view's rows live in its native row store,
 * whose streaming flush already emits an open span's start row without its completion.
 */
export function convertSpanStartToArrowTable(buffer: AnySpanBuffer): Table {
  if (isThreadSpanView(buffer)) {
    throw new TypeError("A thread-lane span view's rows live in its row store; convert them through its provider");
  }
  const written = buffer._writeIndex;
  if (written === 0) return tableFromColumns({});
  // Every column builder takes a buffer's row count from `_writeIndex`, so bounding it to
  // the start row for this one synchronous conversion selects row 0 with the builders
  // every other conversion uses. Nothing writes the span meanwhile — the conversion never
  // yields, and the schema encoders and masks it calls only read — and the count is
  // restored before the table returns or the failure propagates.
  buffer._writeIndex = 1;
  try {
    return convertBuffersToTable([buffer]);
  } finally {
    buffer._writeIndex = written;
  }
}
//#endregion smoo/lmao!n/arrow-tree-walker-single-batch.span-start

// ═══════════════════════════════════════════════════════════════════════════════
// Tree Conversion with Shared Dictionaries
// ═══════════════════════════════════════════════════════════════════════════════

/**
 * Convert SpanBuffer tree to Arrow Table
 *
 * Two-pass conversion with shared dictionaries:
 * - Pass 1: Walk tree, build dictionaries (collect unique strings, cache UTF-8)
 * - Pass 2: Walk tree, convert each buffer to a table using shared dictionaries
 */
export function convertSpanTreeToArrowTable(
  rootBuffer: AnySpanBuffer,
  modulesToLogStats?: CapacityStatsEntry[],
  periodStartNs?: bigint,
  borrowChunks = false,
): Table {
  // A thread-lane view stores rows in the native row store, not in JS-heap
  // columns; walking it as a JS tree reads empty lanes. Only the provider that
  // reaches the store can read it back, and the whole logical tree shares one
  // store, so the root view hands its provider the complete input.
  if (isThreadSpanView(rootBuffer)) {
    return rootBuffer.provider.toArrowTable(rootBuffer);
  }
  // ═══════════════════════════════════════════════════════════════════════════
  // PASS 0: Collect ALL unique schema fields from ALL buffers in the tree
  // Per specs/lmao/01k_tree_walker_and_arrow_conversion.md - child spans may have different schemas
  // (e.g., library prefixed schemas like db_query, http_status, etc.)
  // ═══════════════════════════════════════════════════════════════════════════
  const mergedSchemaFields = new Map<string, unknown>();
  const remaps: RemapsByBuffer = new WeakMap();
  const enumLookupsByField = new Map<string, EnumLookupDescriptor>();

  walkSpanTree(rootBuffer, (buffer, remapDescriptor) => {
    const enumLookup = resolveEnumLookupDescriptor(buffer._logSchema);
    if (remapDescriptor) {
      remaps.set(buffer, remapDescriptor);
      for (const [fieldName, sourceName, fieldSchema] of remapDescriptor.columns) {
        if (!SYSTEM_SCHEMA_FIELD_NAMES.has(fieldName) && !mergedSchemaFields.has(fieldName)) {
          mergedSchemaFields.set(fieldName, fieldSchema);
          const descriptor = enumLookup.byField[sourceName];
          if (descriptor) enumLookupsByField.set(fieldName, descriptor);
        }
      }
      return;
    }
    for (const [fieldName, fieldSchema] of buffer._columns) {
      if (!SYSTEM_SCHEMA_FIELD_NAMES.has(fieldName) && !mergedSchemaFields.has(fieldName)) {
        mergedSchemaFields.set(fieldName, fieldSchema);
        const descriptor = enumLookup.byField[fieldName];
        if (descriptor) enumLookupsByField.set(fieldName, descriptor);
      }
    }
  });

  // Convert merged schema fields to array format for iteration
  const schemaFields: Array<[string, unknown]> = Array.from(mergedSchemaFields.entries());

  // Create merged schema object from collected fields (for capacity stats and other uses)
  const mergedSchema: Record<string, unknown> = Object.fromEntries(mergedSchemaFields);

  // ═══════════════════════════════════════════════════════════════════════════
  // PASS 1: Build dictionaries using DictionaryBuilder from arrow-builder
  // ═══════════════════════════════════════════════════════════════════════════
  const categoryBuilders = new Map<string, DictionaryBuilder>();
  const textBuilders = new Map<string, DictionaryBuilder>();
  // Store mask transforms and original->masked mappings per column
  const categoryMaskTransforms = new Map<string, ((value: string) => string) | undefined>();
  const textMaskTransforms = new Map<string, ((value: string) => string) | undefined>();
  const categoryOriginalToMasked = new Map<string, Map<string, string>>();
  const textOriginalToMasked = new Map<string, Map<string, string>>();

  // Use cached schemaFields to filter out methods (extend, validate, parse, safeParse)
  for (const [fieldName, fieldSchema] of schemaFields) {
    const lmaoType = storageLaneOf(fieldSchema);
    if (lmaoType === 'category') {
      categoryBuilders.set(fieldName, new DictBuilder(globalUtf8Cache));
      categoryMaskTransforms.set(fieldName, getMaskTransform(fieldSchema));
      categoryOriginalToMasked.set(fieldName, new Map());
    }
    if (lmaoType === 'text') {
      textBuilders.set(fieldName, new DictBuilder(globalUtf8Cache));
      textMaskTransforms.set(fieldName, getMaskTransform(fieldSchema));
      textOriginalToMasked.set(fieldName, new Map());
    }
  }

  // Metadata column dictionaries
  // For traceId (metadata), use DictionaryBuilder (values not pre-encoded)
  const traceIdBuilder = new DictBuilder(globalUtf8Cache);

  // For package, modulePath, gitSha - collect pre-encoded entries for direct dictionary creation
  // Use a Set to deduplicate by OpMetadata identity (same module = same entries)
  const uniqueModules = new Set<OpMetadata>();

  let spanRows = 0;
  walkSpanTree(rootBuffer, (buffer) => {
    spanRows += buffer._writeIndex;
    traceIdBuilder.add(buffer.trace_id);

    // Collect unique OpMetadata (for package_name, package_file, git_sha)
    // Include both buffer._opMetadata (for rows 1+) and callsiteMetadata (for row 0) if present
    uniqueModules.add(buffer._opMetadata);
    if (buffer._callsiteMetadata) {
      uniqueModules.add(buffer._callsiteMetadata);
    }

    for (const [fieldName, builder] of categoryBuilders) {
      const maskTransform = categoryMaskTransforms.get(fieldName);
      const originalToMasked = categoryOriginalToMasked.get(fieldName);
      if (!originalToMasked) {
        throw new Error(`Category originalToMasked map not found for field: ${fieldName}`);
      }
      const col = getAllocatedStringColumn(buffer, fieldName, remaps);
      if (col) {
        for (let i = 0; i < buffer._writeIndex; i++) {
          const originalValue = col[i];
          if (originalValue != null) {
            let maskedValue = originalToMasked.get(originalValue);
            if (maskedValue === undefined) {
              maskedValue = maskTransform ? maskTransform(originalValue) : originalValue;
              originalToMasked.set(originalValue, maskedValue);
            }
            builder.add(maskedValue);
          }
        }
      }
      // Also add scope values to dictionary (they may not be in columns)
      // Per specs/lmao/01i_span_scope_attributes.md: scope values fill NULL cells at Arrow conversion
      const scopeValue = getStringScopeValue(buffer, fieldName, remaps);
      if (scopeValue !== undefined) {
        let maskedScopeValue = originalToMasked.get(scopeValue);
        if (maskedScopeValue === undefined) {
          maskedScopeValue = maskTransform ? maskTransform(scopeValue) : scopeValue;
          originalToMasked.set(scopeValue, maskedScopeValue);
        }
        builder.add(maskedScopeValue);
      }
    }

    for (const [fieldName, builder] of textBuilders) {
      const col = getAllocatedStringColumn(buffer, fieldName, remaps);
      const maskTransform = textMaskTransforms.get(fieldName);
      const originalToMasked = textOriginalToMasked.get(fieldName);
      if (!originalToMasked) {
        throw new Error(`Text originalToMasked map not found for field: ${fieldName}`);
      }
      if (col) {
        for (let i = 0; i < buffer._writeIndex; i++) {
          const originalValue = col[i];
          if (originalValue != null) {
            let maskedValue = originalToMasked.get(originalValue);
            if (maskedValue === undefined) {
              maskedValue = maskTransform ? maskTransform(originalValue) : originalValue;
              originalToMasked.set(originalValue, maskedValue);
            }
            builder.add(maskedValue);
          }
        }
      }
      // Also add scope values to dictionary (they may not be in columns)
      // Per specs/lmao/01i_span_scope_attributes.md: scope values fill NULL cells at Arrow conversion
      const scopeValue = getStringScopeValue(buffer, fieldName, remaps);
      if (scopeValue !== undefined) {
        let maskedScopeValue = originalToMasked.get(scopeValue);
        if (maskedScopeValue === undefined) {
          maskedScopeValue = maskTransform ? maskTransform(scopeValue) : scopeValue;
          originalToMasked.set(scopeValue, maskedScopeValue);
        }
        builder.add(maskedScopeValue);
      }
      // Scope values are now pre-filled in columns at allocation time
      // (via lazy getters and _prefillScopedAttributes on overflow),
      // so they'll be added to dictionary via the column iteration above
    }
  });

  if (spanRows === 0 && (!modulesToLogStats || modulesToLogStats.length === 0)) {
    return tableFromColumns({});
  }

  // Finalize dictionaries
  const traceIdDict = traceIdBuilder.finalize(false);

  // Build dictionaries from OpMetadata entries
  // Use pre-encoded entries from OpMetadata (interned at Op definition time)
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
    categoryDicts.set(name, builder.finalize(true)); // sorted for binary search
  }
  for (const [name, builder] of textBuilders) {
    textDicts.set(name, builder.finalize(false)); // not sorted
  }

  // ═══════════════════════════════════════════════════════════════════════════
  // PASS 2: Collect all buffers with non-zero rows
  // ═══════════════════════════════════════════════════════════════════════════
  const allBuffers: AnySpanBuffer[] = [];

  walkSpanTree(rootBuffer, (buffer) => {
    if (buffer._writeIndex > 0) {
      allBuffers.push(buffer);
    }
  });

  // Build a single table from all buffers
  const batch =
    allBuffers.length > 0
      ? convertBuffersWithSharedDicts(
          allBuffers,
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
        )
      : undefined;

  // Create capacity stats table if needed
  if (modulesToLogStats && modulesToLogStats.length > 0) {
    // periodStartNs must be provided by the caller (from FlushScheduler's tracked period start)
    // If not provided, use 0n as a fallback (indicates period tracking not enabled)
    const effectivePeriodStartNs = periodStartNs ?? 0n;
    const capacityStatsBatch = createCapacityStatsTable(modulesToLogStats, effectivePeriodStartNs, mergedSchema);
    if (batch) {
      return appendTables(batch, capacityStatsBatch);
    }
    return capacityStatsBatch;
  }

  if (batch) {
    return batch;
  }
  return tableFromColumns({});
}

/** Convert a logical trace tree while pinning every borrowed physical chunk. */
export function convertSpanTreeToLeasedArrowTable(
  rootBuffer: AnySpanBuffer,
  modulesToLogStats?: CapacityStatsEntry[],
  periodStartNs?: bigint,
): ArrowLease {
  const buffers: AnySpanBuffer[] = [];
  walkSpanTree(rootBuffer, (buffer) => {
    if (buffer._writeIndex > 0) buffers.push(buffer);
  });
  return createLeasedConversion(rootBuffer, buffers, (borrowChunks) =>
    convertSpanTreeToArrowTable(rootBuffer, modulesToLogStats, periodStartNs, borrowChunks),
  );
}

/**
 * Convert multiple buffers to a single table using pre-built dictionaries.
 *
 * **Dictionary handling**: Each table batch has its own dictionary data.
 * While dictionaries are built in a first pass from all buffers, they are used to create
 * a single table. The resulting batches contain their own dictionary data and
 * are not shared with other batches, even when combined into a Table.
 */
function convertBuffersWithSharedDicts(
  buffers: AnySpanBuffer[],
  traceIdDict: FinalizedDictionary,
  packageDict: FinalizedDictionary,
  packagePathDict: FinalizedDictionary,
  gitShaDict: FinalizedDictionary,
  categoryDicts: Map<string, FinalizedDictionary>,
  textDicts: Map<string, FinalizedDictionary>,
  schemaFields: Array<[string, unknown]>,
  enumLookupsByField: ReadonlyMap<string, EnumLookupDescriptor>,
  categoryOriginalToMasked: Map<string, Map<string, string>>,
  textOriginalToMasked: Map<string, Map<string, string>>,
  remaps: RemapsByBuffer,
  borrowChunks = false,
): Table {
  const totalRows = buffers.reduce((sum, buf) => sum + buf._writeIndex, 0);
  const fields: string[] = [];
  const vectors: Column<unknown>[] = [];
  const borrowEntryTypes = canBorrowEntryTypeChunks(buffers, borrowChunks);
  const messageResult = buildMessageColumn(buffers, totalRows, 5, !borrowEntryTypes);

  // Dictionary types with explicit IDs for IPC serialization
  const traceIdType = createUtf8DictionaryType(traceIdDict.arrowIndexType, false, 0);
  const entryTypeDictType = dictionary(ENTRY_TYPE_VALUE_TYPE, int8(), false, 1);
  const packageType = createUtf8DictionaryType(packageDict.arrowIndexType, false, 2);
  const packagePathType = createUtf8DictionaryType(packagePathDict.arrowIndexType, false, 3);
  const gitShaType = createUtf8DictionaryType(gitShaDict.arrowIndexType, false, 4);

  // Column order: timestamp, trace_id, thread_id, span_id, parent_thread_id, parent_span_id,
  //               entry_type, package_name, package_file, git_sha

  // 1. Timestamp
  buildTimestampColumn(buffers, totalRows, fields, vectors, borrowChunks);

  // 2. Trace ID (using shared pre-built dictionary)
  const traceIdIndices = new traceIdDict.indexArrayCtor(totalRows);
  let offset = 0;
  for (const buf of buffers) {
    const idx = traceIdDict.indexMap.get(buf.trace_id) ?? 0;
    traceIdIndices.fill(idx, offset, offset + buf._writeIndex);
    offset += buf._writeIndex;
  }
  fields.push('trace_id');
  vectors.push(
    buildColumn(
      buildData({
        type: traceIdType.type,
        offset: 0,
        length: totalRows,
        nullCount: 0,
        data: traceIdIndices,
        dictionary: buildColumn(
          buildData({
            type: traceIdType.valueType,
            offset: 0,
            length: traceIdDict.indexMap.size,
            nullCount: 0,
            valueOffsets: traceIdDict.offsets,
            data: traceIdDict.data,
          }),
        ),
      }),
    ),
  );

  // 3-6. thread_id, span_id, parent_thread_id, parent_span_id
  buildNonDictIdentityColumns(buffers, totalRows, fields, vectors);

  // 7. Entry type (with explicit dictionary ID for IPC)
  buildEntryTypeColumn(
    buffers,
    totalRows,
    fields,
    vectors,
    entryTypeDictType,
    borrowChunks,
    messageResult.entryTypeIndices,
  );

  // 8-10. Per-buffer metadata columns using shared pre-built dictionaries
  // Per specs/lmao/01c_context_flow_and_op_wrappers.md:
  // - Row 0 (span-start): uses callsiteModule for gitSha/packageName/packagePath
  // - Rows 1+ (logs, span-end): uses task._module
  for (const [fieldName, metadataGetter, dictPair, dict] of [
    ['package_name', (m: OpMetadata) => m.package_name, packageType, packageDict],
    ['package_file', (m: OpMetadata) => m.package_file, packagePathType, packagePathDict],
    ['git_sha', (m: OpMetadata) => m.git_sha, gitShaType, gitShaDict],
  ] as [string, (m: OpMetadata) => string, Utf8DictionaryType, FinalizedDictionary][]) {
    const dictValues = Array.from(dict.indexMap.keys());
    buildPerBufferDictColumn(
      buffers,
      totalRows,
      fieldName,
      metadataGetter,
      dictPair,
      dictValues,
      dict.indexMap,
      dict.offsets,
      dict.data,
      fields,
      vectors,
    );
  }

  // ═══════════════════════════════════════════════════════════════════════════
  // System attribute and user attribute columns - concatenate from all buffers
  // ═══════════════════════════════════════════════════════════════════════════

  // System attribute column: message (at fixed position 10, before user attributes)
  vectors.push(messageResult.column);
  fields.push('message');

  // User attributes first, then populated system lanes from the same SSoT as
  // convertBuffersToTable. Unpopulated lazy lanes stay absent.
  for (const [fieldName, fieldSchema] of schemaFields) {
    const lmaoType = storageLaneOf(fieldSchema);
    const columnName = fieldName; // User columns have no prefix
    const arrowFieldName = getArrowFieldName(fieldName);

    if (lmaoType === 'category') {
      const dict = categoryDicts.get(fieldName);
      const originalToMasked = categoryOriginalToMasked.get(fieldName);
      if (!dict || !originalToMasked) {
        throw new Error(`Category dictionary or mapping not found for field: ${fieldName}`);
      }
      const indices = new dict.indexArrayCtor(totalRows);
      const nullBitmap = new Uint8Array(Math.ceil(totalRows / 8));
      let nullCount = 0;
      let rowOffset = 0;

      // Per specs/lmao/01i_span_scope_attributes.md: scope values fill NULL cells at Arrow conversion
      for (const buf of buffers) {
        const col = getAllocatedStringColumn(buf, columnName, remaps);
        // Check if this buffer has a scope value for this field
        const scopeValue = getStringScopeValue(buf, fieldName, remaps);
        let scopeEncodedValue: number | undefined;
        if (scopeValue !== undefined) {
          const maskedScopeValue = originalToMasked.get(scopeValue) ?? scopeValue;
          scopeEncodedValue = dict.indexMap.get(maskedScopeValue);
        }

        if (col) {
          for (let i = 0; i < buf._writeIndex; i++) {
            const v = col[i];
            const rowIdx = rowOffset + i;
            if (v != null) {
              // Direct write wins
              const maskedValue = originalToMasked.get(v) ?? v;
              indices[rowIdx] = dict.indexMap.get(maskedValue) ?? 0;
              nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
            } else if (scopeEncodedValue !== undefined) {
              // No direct write, but have scope value - use it
              indices[rowIdx] = scopeEncodedValue;
              nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
            } else {
              nullCount++;
            }
          }
        } else if (scopeEncodedValue !== undefined) {
          // Column not allocated but we have scope - fill all rows with scope value
          for (let i = 0; i < buf._writeIndex; i++) {
            const rowIdx = rowOffset + i;
            indices[rowIdx] = scopeEncodedValue;
            nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
          }
        } else {
          // No column and no scope - all nulls
          nullCount += buf._writeIndex;
        }
        rowOffset += buf._writeIndex;
      }
      const columnDict = createUtf8DictionaryType(dict.arrowIndexType);

      vectors.push(
        buildColumn(
          buildData({
            type: columnDict.type,
            offset: 0,
            length: totalRows,
            nullCount,
            data: indices,
            nullBitmap: nullCount > 0 ? nullBitmap : undefined,
            dictionary: buildColumn(
              buildData({
                type: columnDict.valueType,
                offset: 0,
                length: dict.indexMap.size,
                nullCount: 0,
                valueOffsets: dict.offsets,
                data: dict.data,
              }),
            ),
          }),
        ),
      );
      fields.push(arrowFieldName);
    } else if (lmaoType === 'text') {
      const dict = textDicts.get(fieldName);
      const originalToMasked = textOriginalToMasked.get(fieldName);
      if (!dict || !originalToMasked) {
        throw new Error(`Text dictionary or mapping not found for field: ${fieldName}`);
      }
      const indices = new dict.indexArrayCtor(totalRows);
      const nullBitmap = new Uint8Array(Math.ceil(totalRows / 8));
      let nullCount = 0;
      let rowOffset = 0;

      for (const buf of buffers) {
        const col = getAllocatedStringColumn(buf, columnName, remaps);
        // Check if this buffer has a scope value for this field
        const scopeValue = getStringScopeValue(buf, fieldName, remaps);
        let scopeEncodedValue: number | undefined;
        if (scopeValue !== undefined) {
          const maskedScopeValue = originalToMasked.get(scopeValue) ?? scopeValue;
          scopeEncodedValue = dict.indexMap.get(maskedScopeValue);
        }

        if (col) {
          for (let i = 0; i < buf._writeIndex; i++) {
            const v = col[i];
            const rowIdx = rowOffset + i;
            if (v != null) {
              // Direct write wins - look up the masked value
              const maskedValue = originalToMasked.get(v) ?? v;
              indices[rowIdx] = dict.indexMap.get(maskedValue) ?? 0;
              nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
            } else if (scopeEncodedValue !== undefined) {
              // No direct write, but have scope value - use it
              indices[rowIdx] = scopeEncodedValue;
              nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
            } else {
              nullCount++;
            }
          }
        } else if (scopeEncodedValue !== undefined) {
          // Column not allocated but we have scope - fill all rows with scope value
          for (let i = 0; i < buf._writeIndex; i++) {
            const rowIdx = rowOffset + i;
            indices[rowIdx] = scopeEncodedValue;
            nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
          }
        } else {
          // No column and no scope - all nulls
          nullCount += buf._writeIndex;
        }
        rowOffset += buf._writeIndex;
      }
      const columnDict = createUtf8DictionaryType(dict.arrowIndexType);

      vectors.push(
        buildColumn(
          buildData({
            type: columnDict.type,
            offset: 0,
            length: totalRows,
            nullCount,
            data: indices,
            nullBitmap: nullCount > 0 ? nullBitmap : undefined,
            dictionary: buildColumn(
              buildData({
                type: columnDict.valueType,
                offset: 0,
                length: dict.indexMap.size,
                nullCount: 0,
                valueOffsets: dict.offsets,
                data: dict.data,
              }),
            ),
          }),
        ),
      );
      fields.push(arrowFieldName);
    } else if (lmaoType === 'number') {
      const borrowed = borrowChunks
        ? buffers.map((buffer) => {
            const sourceName = resolveColumnName(buffer, columnName, remaps);
            if (getNumberScopeValue(buffer, fieldName, remaps) !== undefined) return undefined;
            const column = buffer.getColumnIfAllocated(sourceName);
            const validity = buffer.getNullsIfAllocated(sourceName);
            if (!(column instanceof Float64Array) || !(validity instanceof Uint8Array)) return undefined;
            return buildColumn(
              buildData({
                type: float64(),
                offset: 0,
                length: buffer._writeIndex,
                nullCount: countNullsKernel(validity, buffer._writeIndex),
                data: column.subarray(0, buffer._writeIndex),
                nullBitmap: validity.subarray(0, bitmapByteLenKernel(buffer._writeIndex)),
              }),
            );
          })
        : undefined;
      if (borrowed?.every((chunk): chunk is Column<unknown> => chunk !== undefined)) {
        vectors.push(combineColumnChunks(borrowed));
      } else {
        const allValues = new F64Array(totalRows);
        const nullBitmap = new Uint8Array(Math.ceil(totalRows / 8));
        // Start with all nulls (bits cleared) - we'll set bits as we find values
        let nullCount = 0;
        let rowOffset = 0;

        for (const buf of buffers) {
          const sourceName = resolveColumnName(buf, columnName, remaps);
          const col = buf.getColumnIfAllocated(sourceName);
          const srcNulls = buf.getNullsIfAllocated(sourceName);
          // Check if this buffer has a scope value for this field
          const scopeValue = getNumberScopeValue(buf, fieldName, remaps);

          if (col instanceof Float64Array) {
            allValues.set(col.subarray(0, buf._writeIndex), rowOffset);
            if (srcNulls) {
              // Process each row - direct write wins, then scope, then null
              for (let i = 0; i < buf._writeIndex; i++) {
                const srcByte = i >>> 3;
                const srcBit = i & 7;
                const isValid = (srcNulls[srcByte] & (1 << srcBit)) !== 0;
                const rowIdx = rowOffset + i;
                if (isValid) {
                  // Direct write - mark as valid
                  nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
                } else if (scopeValue !== undefined) {
                  // No direct write, but have scope value - use it
                  allValues[rowIdx] = scopeValue;
                  nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
                } else {
                  // No direct write and no scope - null
                  nullCount++;
                }
              }
            } else {
              // No null bitmap means column was allocated but no writes - check scope
              for (let i = 0; i < buf._writeIndex; i++) {
                const rowIdx = rowOffset + i;
                if (scopeValue !== undefined) {
                  allValues[rowIdx] = scopeValue;
                  nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
                } else {
                  nullCount++;
                }
              }
            }
          } else if (scopeValue !== undefined) {
            // Column not allocated but we have scope - fill all rows with scope value
            for (let i = 0; i < buf._writeIndex; i++) {
              const rowIdx = rowOffset + i;
              allValues[rowIdx] = scopeValue;
              nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
            }
          } else {
            // Column doesn't exist for this buffer and no scope - all nulls
            nullCount += buf._writeIndex;
          }
          rowOffset += buf._writeIndex;
        }

        vectors.push(
          buildColumn(
            buildData({
              type: float64(),
              offset: 0,
              length: totalRows,
              nullCount,
              data: allValues,
              nullBitmap: nullCount > 0 ? nullBitmap : undefined,
            }),
          ),
        );
      }
      fields.push(arrowFieldName);
    } else if (lmaoType === 'boolean') {
      const requiredBytes = Math.ceil(totalRows / 8);
      const allValues = new Uint8Array(requiredBytes);
      const nullBitmap = new Uint8Array(requiredBytes);
      // Start with all nulls (bits cleared) - we'll set bits as we find values
      let nullCount = 0;
      let rowOffset = 0;

      for (const buf of buffers) {
        const sourceName = resolveColumnName(buf, columnName, remaps);
        const col = buf.getColumnIfAllocated(sourceName);
        const srcNulls = buf.getNullsIfAllocated(sourceName);
        // Check if this buffer has a scope value for this field
        const scopeValue = getBooleanScopeValue(buf, fieldName, remaps);

        if (col instanceof Uint8Array) {
          // Copy boolean values bit by bit - can't avoid loop for bit-level operations
          for (let i = 0; i < buf._writeIndex; i++) {
            const srcByte = i >>> 3;
            const srcBit = i & 7;
            const rowIdx = rowOffset + i;

            if (srcNulls) {
              const isValid = (srcNulls[srcByte] & (1 << srcBit)) !== 0;
              if (isValid) {
                // Direct write - copy the value
                const value = (col[srcByte] & (1 << srcBit)) !== 0;
                if (value) {
                  allValues[rowIdx >>> 3] |= 1 << (rowIdx & 7);
                }
                nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
              } else if (scopeValue !== undefined) {
                // No direct write, but have scope value - use it
                if (scopeValue) {
                  allValues[rowIdx >>> 3] |= 1 << (rowIdx & 7);
                }
                nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
              } else {
                // No direct write and no scope - null
                nullCount++;
              }
            } else {
              // No null bitmap - check scope
              if (scopeValue !== undefined) {
                if (scopeValue) {
                  allValues[rowIdx >>> 3] |= 1 << (rowIdx & 7);
                }
                nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
              } else {
                nullCount++;
              }
            }
          }
        } else if (scopeValue !== undefined) {
          // Column not allocated but we have scope - fill all rows with scope value
          for (let i = 0; i < buf._writeIndex; i++) {
            const rowIdx = rowOffset + i;
            if (scopeValue) {
              allValues[rowIdx >>> 3] |= 1 << (rowIdx & 7);
            }
            nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
          }
        } else {
          // Column doesn't exist for this buffer and no scope - all nulls
          nullCount += buf._writeIndex;
        }
        rowOffset += buf._writeIndex;
      }

      vectors.push(
        buildColumn(
          buildData({
            type: bool(),
            offset: 0,
            length: totalRows,
            nullCount,
            data: allValues,
            nullBitmap: nullCount > 0 ? nullBitmap : undefined,
          }),
        ),
      );
      fields.push(arrowFieldName);
    } else if (lmaoType === 'enum') {
      const descriptor = enumLookupsByField.get(fieldName);
      if (!descriptor) throw new TypeError(`Enum lookup missing for field '${fieldName}'`);
      const enumValues = descriptor.values;
      const enumUtf8 = getEnumUtf8(fieldSchema);
      const indexArrayCtor = descriptor.indexArrayConstructor;
      const arrowIndexType = indexTypeForCount(enumValues.length);
      const allIndices = new indexArrayCtor(totalRows);
      const nullBitmap = new Uint8Array(Math.ceil(totalRows / 8));
      // Start with all nulls (bits cleared) - we'll set bits as we find values
      let nullCount = 0;
      let rowOffset = 0;

      for (const buf of buffers) {
        const sourceName = resolveColumnName(buf, columnName, remaps);
        const col = buf.getColumnIfAllocated(sourceName);
        const srcNulls = buf.getNullsIfAllocated(sourceName);
        // Check if this buffer has a scope value for this field
        const scopeValue = getStringScopeValue(buf, fieldName, remaps);
        const scopeEncodedValue = scopeValue === undefined ? undefined : descriptor.encode(scopeValue);

        if (col instanceof indexArrayCtor) {
          allIndices.set(col.subarray(0, buf._writeIndex), rowOffset);
          if (srcNulls) {
            for (let i = 0; i < buf._writeIndex; i++) {
              const srcByte = i >>> 3;
              const srcBit = i & 7;
              const isValid = (srcNulls[srcByte] & (1 << srcBit)) !== 0;
              const rowIdx = rowOffset + i;
              if (isValid) {
                // Direct write - mark as valid
                nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
              } else if (scopeEncodedValue !== undefined) {
                // No direct write, but have scope value - use it
                allIndices[rowIdx] = scopeEncodedValue;
                nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
              } else {
                // No direct write and no scope - null
                nullCount++;
              }
            }
          } else {
            // No null bitmap - check scope for each row
            for (let i = 0; i < buf._writeIndex; i++) {
              const rowIdx = rowOffset + i;
              if (scopeEncodedValue !== undefined) {
                allIndices[rowIdx] = scopeEncodedValue;
                nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
              } else {
                nullCount++;
              }
            }
          }
        } else if (scopeEncodedValue !== undefined) {
          // Column not allocated but we have scope - fill all rows with scope value
          for (let i = 0; i < buf._writeIndex; i++) {
            const rowIdx = rowOffset + i;
            allIndices[rowIdx] = scopeEncodedValue;
            nullBitmap[rowIdx >>> 3] |= 1 << (rowIdx & 7);
          }
        } else {
          // Column doesn't exist for this buffer and no scope - all nulls
          nullCount += buf._writeIndex;
        }
        rowOffset += buf._writeIndex;
      }

      const enumDict = createUtf8DictionaryType(arrowIndexType);
      const enumDictData = buildData({
        type: enumDict.valueType,
        offset: 0,
        length: enumValues.length,
        nullCount: 0,
        valueOffsets: enumUtf8?.offsets ?? calculateUtf8Offsets(enumValues),
        data: enumUtf8?.concatenated ?? encodeUtf8Strings(enumValues),
      });

      vectors.push(
        buildColumn(
          buildData({
            type: enumDict.type,
            offset: 0,
            length: totalRows,
            nullCount,
            data: allIndices,
            nullBitmap: nullCount > 0 ? nullBitmap : undefined,
            dictionary: buildColumn(enumDictData),
          }),
        ),
      );
      fields.push(arrowFieldName);
    } else if (lmaoType === 'binary') {
      // Binary columns: raw Uint8Array or encoder-wrapped values (e.g. msgpack)
      // Binary columns don't use dictionaries and are not scope-fillable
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

  return buildTable(fields, vectors);
}
