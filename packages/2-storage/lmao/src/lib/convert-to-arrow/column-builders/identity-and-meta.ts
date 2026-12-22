import { clearBitRange } from '@smoothbricks/arrow-builder';
import type { Column, dictionary } from '@uwdata/flechette';
import { createUtf8DictionaryType, makeArrowColumn, type Utf8DictionaryType } from '../../arrow/flechette.js';
import { combineColumnChunks } from '../../arrow/utils.js';
import { PREBUILT_ENTRY_TYPE_DICTIONARY } from '../../arrow/vocabularyDictionary.js';
import { resolveEntryType } from '../../resolveMessage.js';
import type { TraceId } from '../../traceId.js';
import type { AnySpanBuffer, OpMetadata } from '../../types.js';
import { globalUtf8Cache } from '../../utf8Cache.js';
import {
  DEFAULT_ENTRY_TYPE_DICT_TYPE,
  indexTypeForCount,
  TIMESTAMP_NS_TYPE,
  UINT8_TYPE,
  UINT32_TYPE,
  UINT64_TYPE,
} from './layout-and-scope.js';

const META_GETTERS: readonly [string, (m: OpMetadata) => string][] = [
  ['package_name', (m: OpMetadata) => m.package_name],
  ['package_file', (m: OpMetadata) => m.package_file],
  ['git_sha', (m: OpMetadata) => m.git_sha],
];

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
    if (buf === undefined) continue;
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
  vectors.push(makeArrowColumn({ type: UINT64_TYPE, length: totalRows, nullCount: 0, values: threadIds }));

  fields.push('span_id');
  vectors.push(makeArrowColumn({ type: UINT32_TYPE, length: totalRows, nullCount: 0, values: spanIds }));

  fields.push('parent_thread_id');
  vectors.push(
    makeArrowColumn({
      type: UINT64_TYPE,
      length: totalRows,
      nullCount: parentNullCount,
      values: parentThreadIds,
      validity: parentNullCount > 0 ? parentNulls : undefined,
    }),
  );

  fields.push('parent_span_id');
  vectors.push(
    makeArrowColumn({
      type: UINT32_TYPE,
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
  fields.push('timestamp');
  if (borrowChunks) {
    const chunks: Column<unknown>[] = [];
    for (let i = 0; i < buffers.length; i++) {
      const buffer = buffers[i];
      if (buffer === undefined) continue;
      chunks.push(
        makeArrowColumn({
          type: TIMESTAMP_NS_TYPE,
          length: buffer._writeIndex,
          nullCount: 0,
          values: buffer.timestamp.subarray(0, buffer._writeIndex),
        }),
      );
    }
    vectors.push(combineColumnChunks(chunks));
    return;
  }
  const allTimestamps = new BigInt64Array(totalRows);
  let offset = 0;
  for (let i = 0; i < buffers.length; i++) {
    const buffer = buffers[i];
    if (buffer === undefined) continue;
    allTimestamps.set(buffer.timestamp.subarray(0, buffer._writeIndex), offset);
    offset += buffer._writeIndex;
  }
  vectors.push(makeArrowColumn({ type: TIMESTAMP_NS_TYPE, length: totalRows, nullCount: 0, values: allTimestamps }));
}

export function canBorrowEntryTypeChunks(buffers: AnySpanBuffer[], borrowChunks: boolean): boolean {
  if (!borrowChunks) return false;
  for (let i = 0; i < buffers.length; i++) {
    if (buffers[i]?.entry_type === undefined) return false;
  }
  return true;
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
  const type = dictType ?? DEFAULT_ENTRY_TYPE_DICT_TYPE;
  fields.push('entry_type');
  if (canBorrowEntryTypeChunks(buffers, borrowChunks)) {
    const chunks: Column<unknown>[] = [];
    for (let i = 0; i < buffers.length; i++) {
      const buffer = buffers[i];
      if (buffer === undefined) continue;
      const source = buffer.entry_type;
      if (source === undefined) throw new TypeError('Current/specialized buffer is missing entry types');
      const values = new Int8Array(source.buffer, source.byteOffset, buffer._writeIndex);
      chunks.push(
        makeArrowColumn({
          type,
          length: buffer._writeIndex,
          nullCount: 0,
          values,
          dictionary: entryTypeDictionary,
        }),
      );
    }
    vectors.push(combineColumnChunks(chunks));
    return;
  }
  const entryTypeIndices = classifiedEntryTypes ?? new Int8Array(totalRows);
  if (classifiedEntryTypes === undefined) {
    let offset = 0;
    for (let i = 0; i < buffers.length; i++) {
      const buffer = buffers[i];
      if (buffer === undefined) continue;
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
      if (buf === undefined) continue;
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

function buildSingleEntryDictColumn(
  fieldName: string,
  utf8Bytes: Uint8Array,
  zeroIndices: Uint8Array,
  totalRows: number,
  fields: string[],
  vectors: Column<unknown>[],
): void {
  const dict = createUtf8DictionaryType(UINT8_TYPE);
  const offsets = new Int32Array(2);
  offsets[1] = utf8Bytes.length;
  fields.push(fieldName);
  vectors.push(
    makeArrowColumn({
      type: dict.type,
      length: totalRows,
      nullCount: 0,
      values: zeroIndices,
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
 * Append metadata columns directly into `(fields, vectors)` for single-batch conversions.
 */
export function appendMetadataColumns(
  buffers: AnySpanBuffer[],
  totalRows: number,
  fields: string[],
  vectors: Column<unknown>[],
  borrowChunks = false,
  classifiedEntryTypes?: Int8Array,
): void {
  const firstBuf = buffers[0];
  if (firstBuf === undefined) return;

  // 1. Timestamp
  buildTimestampColumn(buffers, totalRows, fields, vectors, borrowChunks);

  // Shared read-only zeroed index buffer reused across all uniform 1-entry dictionary columns in this batch
  let sharedZeroIndices: Uint8Array | undefined;
  const getZeroIndices = (): Uint8Array => {
    sharedZeroIndices ??= new Uint8Array(totalRows);
    return sharedZeroIndices;
  };

  // 2. Trace ID dictionary
  const firstTraceId = firstBuf.trace_id;
  let singleTraceId = true;
  for (let i = 1; i < buffers.length; i++) {
    const b = buffers[i];
    if (b !== undefined && b.trace_id !== firstTraceId) {
      singleTraceId = false;
      break;
    }
  }
  if (singleTraceId) {
    buildSingleEntryDictColumn(
      'trace_id',
      globalUtf8Cache.encode(firstTraceId),
      getZeroIndices(),
      totalRows,
      fields,
      vectors,
    );
  } else {
    const traceIdArray: TraceId[] = [];
    const traceIdMap = new Map<TraceId, number>();
    for (let i = 0; i < buffers.length; i++) {
      const b = buffers[i];
      if (b === undefined) continue;
      const tid = b.trace_id;
      if (!traceIdMap.has(tid)) {
        traceIdMap.set(tid, traceIdArray.length);
        traceIdArray.push(tid);
      }
    }
    const traceIdArrowIndexType = indexTypeForCount(traceIdArray.length);
    const TraceIdIndexArrayCtor =
      traceIdArray.length <= 255 ? Uint8Array : traceIdArray.length <= 65535 ? Uint16Array : Uint32Array;
    const traceIdIndices = new TraceIdIndexArrayCtor(totalRows);
    let rowOffset = 0;
    for (let i = 0; i < buffers.length; i++) {
      const buf = buffers[i];
      if (buf === undefined) continue;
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
  const firstMeta = firstBuf._opMetadata;
  let uniformMeta = firstBuf._callsiteMetadata === undefined || firstBuf._callsiteMetadata === firstMeta;
  if (uniformMeta) {
    for (let i = 1; i < buffers.length; i++) {
      const b = buffers[i];
      if (
        b !== undefined &&
        (b._opMetadata !== firstMeta || (b._callsiteMetadata !== undefined && b._callsiteMetadata !== firstMeta))
      ) {
        uniformMeta = false;
        break;
      }
    }
  }

  if (uniformMeta) {
    const zeroIdx = getZeroIndices();
    const pkgBytes = firstMeta.package_name_entry?.utf8 ?? globalUtf8Cache.encode(firstMeta.package_name);
    const fileBytes = firstMeta.package_file_entry?.utf8 ?? globalUtf8Cache.encode(firstMeta.package_file);
    const shaBytes = firstMeta.git_sha_entry?.utf8 ?? globalUtf8Cache.encode(firstMeta.git_sha);
    buildSingleEntryDictColumn('package_name', pkgBytes, zeroIdx, totalRows, fields, vectors);
    buildSingleEntryDictColumn('package_file', fileBytes, zeroIdx, totalRows, fields, vectors);
    buildSingleEntryDictColumn('git_sha', shaBytes, zeroIdx, totalRows, fields, vectors);
  } else {
    for (let s = 0; s < META_GETTERS.length; s++) {
      const spec = META_GETTERS[s];
      if (spec === undefined) continue;
      const [fieldName, metadataGetter] = spec;
      const dictValues: string[] = [];
      const dictMap = new Map<string, number>();
      for (let i = 0; i < buffers.length; i++) {
        const buf = buffers[i];
        if (buf === undefined) continue;
        const opVal = metadataGetter(buf._opMetadata);
        if (!dictMap.has(opVal)) {
          dictMap.set(opVal, dictValues.length);
          dictValues.push(opVal);
        }
        if (buf._callsiteMetadata) {
          const csVal = metadataGetter(buf._callsiteMetadata);
          if (!dictMap.has(csVal)) {
            dictMap.set(csVal, dictValues.length);
            dictValues.push(csVal);
          }
        }
      }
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
}
