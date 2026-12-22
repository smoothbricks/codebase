/**
 * Single-walk SpanBuffer tree discovery and shared-dictionary Arrow batch builder.
 */

import { type Field, isField } from '@smoothbricks/arrow-builder';
import { type Column, dictionary, int8 } from '@uwdata/flechette';
import { createUtf8DictionaryType, makeArrowColumn, type Utf8DictionaryType } from '../../arrow/flechette.js';
import { getArrowFieldName } from '../../arrow/utils.js';
import { ENTRY_TYPE_VALUE_TYPE } from '../../arrow/vocabularyDictionary.js';
import { type EnumLookupDescriptor, resolveEnumLookupDescriptor } from '../../enumMetadata.js';
import type { RemapDescriptor } from '../../logBinding.js';
import { SYSTEM_SCHEMA_FIELD_NAMES } from '../../schema/systemSchema.js';
import type { LogSchema } from '../../schema/types.js';
import type { TraceId } from '../../traceId.js';
import { walkSpanTree } from '../../traceTopology.js';
import type { AnySpanBuffer, OpMetadata } from '../../types.js';
import {
  appendSchemaFieldColumns,
  buildEntryTypeColumn,
  buildMessageColumn,
  buildNonDictIdentityColumns,
  buildTimestampColumn,
  type BuiltMetadataColumns,
  canBorrowEntryTypeChunks,
  laneOfField,
  populatedSystemSchemaFields,
  type RemapsByBuffer,
} from '../column-builders.js';
import { UINT8_TYPE, UINT16_TYPE, UINT32_TYPE } from '../column-builders/layout-and-scope.js';
import {
  createStringDictColumnPlan,
  finalizeModuleDictionaries,
  finalizeTraceIdDictionary,
  type IndexWidthSlot,
  populateStringDictPlans,
  type SharedMetaDictionary,
  type StringDictColumnPlan,
  type TraceIdDictionary,
} from './scope-and-dicts.js';
import { appendUserSchemaColumns, type PlannedUserColumn } from './user-columns.js';

export interface BuiltSpanTreeColumns {
  readonly batch: BuiltMetadataColumns | undefined;
  readonly mergedSchemaFields: ReadonlyMap<string, Field>;
  readonly spanRows: number;
}

type DictTypeByWidth = readonly [Utf8DictionaryType, Utf8DictionaryType, Utf8DictionaryType];

function createSystemDictTypes(id: number): DictTypeByWidth {
  return [
    createUtf8DictionaryType(UINT8_TYPE, false, id),
    createUtf8DictionaryType(UINT16_TYPE, false, id),
    createUtf8DictionaryType(UINT32_TYPE, false, id),
  ];
}

const TRACE_ID_DICT_TYPES = createSystemDictTypes(0);
const ENTRY_TYPE_DICT_ID1 = dictionary(ENTRY_TYPE_VALUE_TYPE, int8(), false, 1);
const PKG_NAME_DICT_TYPES = createSystemDictTypes(2);
const PKG_FILE_DICT_TYPES = createSystemDictTypes(3);
const GIT_SHA_DICT_TYPES = createSystemDictTypes(4);

const getPackageName = (m: OpMetadata): string => m.package_name;
const getPackageFile = (m: OpMetadata): string => m.package_file;
const getGitSha = (m: OpMetadata): string => m.git_sha;

function selectDictType(types: DictTypeByWidth, slot: IndexWidthSlot): Utf8DictionaryType {
  return types[slot];
}

function appendSharedMetaColumn(
  buffers: readonly AnySpanBuffer[],
  totalRows: number,
  fieldName: string,
  metadataGetter: (m: OpMetadata) => string,
  dictTypes: DictTypeByWidth,
  dict: SharedMetaDictionary,
  getZeroIndices: () => Uint8Array,
  fields: string[],
  vectors: Column<unknown>[],
): void {
  const dictPair = selectDictType(dictTypes, dict.widthSlot);
  const indexMap = dict.indexMap;
  let indices: Uint8Array | Uint16Array | Uint32Array;

  if (dict.uniqueCount <= 1 || indexMap === undefined) {
    indices = getZeroIndices();
  } else {
    indices = new dict.indexArrayCtor(totalRows);
    let lastOpMeta: OpMetadata | undefined;
    let lastOpIdx = 0;
    let lastCallsiteMeta: OpMetadata | undefined;
    let lastCallsiteIdx = 0;
    let offset = 0;

    for (let i = 0; i < buffers.length; i++) {
      const buf = buffers[i];
      if (buf === undefined) continue;
      const count = buf._writeIndex;
      if (count > 0) {
        const opMeta = buf._opMetadata;
        let opIdx: number;
        if (opMeta === lastOpMeta) {
          opIdx = lastOpIdx;
        } else {
          opIdx = indexMap.get(metadataGetter(opMeta)) ?? 0;
          lastOpMeta = opMeta;
          lastOpIdx = opIdx;
        }

        const callsiteMeta = buf._callsiteMetadata;
        let callsiteIdx: number;
        if (callsiteMeta === undefined || callsiteMeta === opMeta) {
          callsiteIdx = opIdx;
        } else if (callsiteMeta === lastCallsiteMeta) {
          callsiteIdx = lastCallsiteIdx;
        } else {
          callsiteIdx = indexMap.get(metadataGetter(callsiteMeta)) ?? 0;
          lastCallsiteMeta = callsiteMeta;
          lastCallsiteIdx = callsiteIdx;
        }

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
      type: dictPair.type,
      length: totalRows,
      nullCount: 0,
      values: indices,
      dictionary: makeArrowColumn({
        type: dictPair.valueType,
        length: dict.uniqueCount,
        nullCount: 0,
        offsets: dict.offsets,
        values: dict.data,
      }),
    }),
  );
}

/**
 * Walk a SpanBuffer tree once to discover schemas, trace IDs, and module metadata,
 * then materialize shared dictionaries and Arrow column vectors.
 */
export function convertSpanTreeToColumns(rootBuffer: AnySpanBuffer, borrowChunks = false): BuiltSpanTreeColumns {
  const mergedSchemaFields = new Map<string, Field>();
  const enumLookupsByField = new Map<string, EnumLookupDescriptor>();
  let remaps: RemapsByBuffer | undefined;

  let lastUnremappedCols: ReadonlyArray<readonly [string, unknown]> | undefined;
  let seenUnremappedCols: Set<ReadonlyArray<readonly [string, unknown]>> | undefined;
  let lastRemapDesc: RemapDescriptor | undefined;
  let lastRemapSchema: LogSchema | undefined;

  const allBuffers: AnySpanBuffer[] = [];
  let emptyScopedBuffers: AnySpanBuffer[] | undefined;
  let spanRows = 0;

  let firstTraceId: TraceId | undefined;
  let lastTraceId: TraceId | undefined;
  let traceIdList: TraceId[] | undefined;
  let traceIdMap: Map<TraceId, number> | undefined;

  let firstModule: OpMetadata | undefined;
  let lastOpMeta: OpMetadata | undefined;
  let lastCallsiteMeta: OpMetadata | undefined;
  let extraModules: Set<OpMetadata> | undefined;

  walkSpanTree(rootBuffer, (buffer, remapDescriptor) => {
    if (remapDescriptor !== undefined) {
      remaps ??= new WeakMap();
      remaps.set(buffer, remapDescriptor);
      const schema = buffer._logSchema;
      if (remapDescriptor !== lastRemapDesc || schema !== lastRemapSchema) {
        lastRemapDesc = remapDescriptor;
        lastRemapSchema = schema;
        const enumLookup = resolveEnumLookupDescriptor(schema);
        const cols = remapDescriptor.columns;
        for (let i = 0; i < cols.length; i++) {
          const entry = cols[i];
          if (entry === undefined) continue;
          const [fieldName, sourceName, fieldSchema] = entry;
          if (!SYSTEM_SCHEMA_FIELD_NAMES.has(fieldName) && !mergedSchemaFields.has(fieldName) && isField(fieldSchema)) {
            mergedSchemaFields.set(fieldName, fieldSchema);
            const descriptor = enumLookup.byField[sourceName];
            if (descriptor) enumLookupsByField.set(fieldName, descriptor);
          }
        }
      }
    } else {
      const cols = buffer._columns;
      if (cols !== lastUnremappedCols && (seenUnremappedCols === undefined || !seenUnremappedCols.has(cols))) {
        if (lastUnremappedCols !== undefined) {
          seenUnremappedCols ??= new Set([lastUnremappedCols]);
          seenUnremappedCols.add(cols);
        }
        lastUnremappedCols = cols;
        const enumLookup = resolveEnumLookupDescriptor(buffer._logSchema);
        for (let i = 0; i < cols.length; i++) {
          const entry = cols[i];
          if (entry === undefined) continue;
          const [fieldName, fieldSchema] = entry;
          if (!SYSTEM_SCHEMA_FIELD_NAMES.has(fieldName) && !mergedSchemaFields.has(fieldName) && isField(fieldSchema)) {
            mergedSchemaFields.set(fieldName, fieldSchema);
            const descriptor = enumLookup.byField[fieldName];
            if (descriptor) enumLookupsByField.set(fieldName, descriptor);
          }
        }
      }
    }

    const count = buffer._writeIndex;
    spanRows += count;
    if (count > 0) {
      allBuffers.push(buffer);
    } else if (buffer._scopeValues !== undefined) {
      emptyScopedBuffers ??= [];
      emptyScopedBuffers.push(buffer);
    }

    const tid = buffer.trace_id;
    if (firstTraceId === undefined) {
      firstTraceId = tid;
      lastTraceId = tid;
    } else if (tid !== lastTraceId) {
      lastTraceId = tid;
      if (traceIdMap === undefined || traceIdList === undefined) {
        traceIdList = [firstTraceId, tid];
        traceIdMap = new Map([
          [firstTraceId, 0],
          [tid, 1],
        ]);
      } else if (!traceIdMap.has(tid)) {
        traceIdMap.set(tid, traceIdList.length);
        traceIdList.push(tid);
      }
    }

    const opMeta = buffer._opMetadata;
    if (firstModule === undefined) {
      firstModule = opMeta;
      lastOpMeta = opMeta;
    } else if (opMeta !== lastOpMeta) {
      lastOpMeta = opMeta;
      if (opMeta !== firstModule) {
        extraModules ??= new Set();
        extraModules.add(opMeta);
      }
    }

    const callsiteMeta = buffer._callsiteMetadata;
    if (callsiteMeta !== undefined && callsiteMeta !== opMeta && callsiteMeta !== lastCallsiteMeta) {
      lastCallsiteMeta = callsiteMeta;
      if (callsiteMeta !== firstModule) {
        extraModules ??= new Set();
        extraModules.add(callsiteMeta);
      }
    }
  });

  const firstBuf = allBuffers[0];
  if (spanRows === 0 || firstBuf === undefined || firstTraceId === undefined || firstModule === undefined) {
    return { batch: undefined, mergedSchemaFields, spanRows };
  }

  const userColumns: PlannedUserColumn[] = [];
  const stringDictPlans: StringDictColumnPlan[] = [];
  for (const [fieldName, fieldSchema] of mergedSchemaFields) {
    const lane = laneOfField(fieldSchema);
    let stringDictPlan: StringDictColumnPlan | undefined;
    if (lane === 'category' || lane === 'text') {
      stringDictPlan = createStringDictColumnPlan(fieldName, fieldSchema, lane === 'category');
      stringDictPlans.push(stringDictPlan);
    }
    userColumns.push({
      fieldName,
      arrowFieldName: stringDictPlan !== undefined ? stringDictPlan.arrowFieldName : getArrowFieldName(fieldName),
      fieldSchema,
      lane,
      stringDictPlan,
    });
  }

  if (stringDictPlans.length > 0) {
    populateStringDictPlans(stringDictPlans, allBuffers, emptyScopedBuffers, remaps);
  }

  const traceIdDict = finalizeTraceIdDictionary(firstTraceId, traceIdList, traceIdMap);
  const { packageDict, packagePathDict, gitShaDict } = finalizeModuleDictionaries(firstModule, extraModules);

  const batch = convertBuffersWithSharedDicts(
    allBuffers,
    firstBuf,
    spanRows,
    traceIdDict,
    packageDict,
    packagePathDict,
    gitShaDict,
    userColumns,
    enumLookupsByField,
    remaps,
    borrowChunks,
  );

  return { batch, mergedSchemaFields, spanRows };
}

function convertBuffersWithSharedDicts(
  buffers: AnySpanBuffer[],
  firstBuf: AnySpanBuffer,
  totalRows: number,
  traceIdDict: TraceIdDictionary,
  packageDict: SharedMetaDictionary,
  packagePathDict: SharedMetaDictionary,
  gitShaDict: SharedMetaDictionary,
  userColumns: readonly PlannedUserColumn[],
  enumLookupsByField: ReadonlyMap<string, EnumLookupDescriptor>,
  remaps: RemapsByBuffer | undefined,
  borrowChunks: boolean,
): BuiltMetadataColumns {
  const fields: string[] = [];
  const vectors: Column<unknown>[] = [];
  const borrowEntryTypes = canBorrowEntryTypeChunks(buffers, borrowChunks);
  const messageResult = buildMessageColumn(buffers, totalRows, 5, !borrowEntryTypes);

  let sharedZeroIndices: Uint8Array | undefined;
  const getZeroIndices = (): Uint8Array => {
    sharedZeroIndices ??= new Uint8Array(totalRows);
    return sharedZeroIndices;
  };

  // 1. Timestamp
  buildTimestampColumn(buffers, totalRows, fields, vectors, borrowChunks);

  // 2. Trace ID
  const traceIdType = selectDictType(TRACE_ID_DICT_TYPES, traceIdDict.widthSlot);
  const traceIdIndexMap = traceIdDict.indexMap;
  let traceIdIndices: Uint8Array | Uint16Array | Uint32Array;
  if (traceIdDict.uniqueCount <= 1 || traceIdIndexMap === undefined) {
    traceIdIndices = getZeroIndices();
  } else {
    traceIdIndices = new traceIdDict.indexArrayCtor(totalRows);
    let offset = 0;
    for (let i = 0; i < buffers.length; i++) {
      const buf = buffers[i];
      if (buf === undefined) continue;
      const idx = traceIdIndexMap.get(buf.trace_id) ?? 0;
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
        length: traceIdDict.uniqueCount,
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
    ENTRY_TYPE_DICT_ID1,
    borrowChunks,
    messageResult.entryTypeIndices,
  );

  // 8-10. Per-buffer metadata columns (package_name, package_file, git_sha)
  appendSharedMetaColumn(
    buffers,
    totalRows,
    'package_name',
    getPackageName,
    PKG_NAME_DICT_TYPES,
    packageDict,
    getZeroIndices,
    fields,
    vectors,
  );
  appendSharedMetaColumn(
    buffers,
    totalRows,
    'package_file',
    getPackageFile,
    PKG_FILE_DICT_TYPES,
    packagePathDict,
    getZeroIndices,
    fields,
    vectors,
  );
  appendSharedMetaColumn(
    buffers,
    totalRows,
    'git_sha',
    getGitSha,
    GIT_SHA_DICT_TYPES,
    gitShaDict,
    getZeroIndices,
    fields,
    vectors,
  );

  // 11. System message column (fixed position 10)
  vectors.push(messageResult.column);
  fields.push('message');

  // 12+. User attributes with SWAR validity & scope fill
  appendUserSchemaColumns(
    buffers,
    totalRows,
    userColumns,
    enumLookupsByField,
    remaps,
    borrowChunks,
    getZeroIndices,
    fields,
    vectors,
  );

  const schema: LogSchema = firstBuf._logSchema;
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
