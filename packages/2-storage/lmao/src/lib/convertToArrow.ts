/**
 * Zero-copy conversion from SpanBuffer to Flechette tables
 *
 * Per specs/lmao/01f_arrow_table_structure.md:
 * - Enum columns: Dictionary with compile-time values
 * - Category columns: Dictionary with runtime-built values
 * - Text columns: Plain strings without dictionary
 * - Zero-copy wrap TypedArrays as Arrow vectors
 */

import { batchType, Column, type Table, tableFromColumns } from '@uwdata/flechette';
import { type CapacityStatsEntry, createCapacityStatsTable } from './arrow/capacityStats.js';
import { type ArrowLease, createArrowLease } from './arrow/lease.js';
import { type BuiltMetadataColumns, convertBuffersToColumns } from './convert-to-arrow/column-builders.js';
import { convertSpanTreeToColumns } from './convert-to-arrow/shared-dict-table.js';
import type { LogSchema } from './schema/types.js';
import { walkSpanTree } from './traceTopology.js';
import type { AnySpanBuffer } from './types.js';
import type { VocabularyGeneration } from './vocabularyRegistry.js';
import { isThreadSpanView } from './wasm/threadSpanView.js';

type MemoryEpochPin = { readonly buffer: ArrayBuffer; release(): void };
type EpochPinnableAllocator = { pinMemoryEpoch(): MemoryEpochPin };
type EpochPinnableBuffer = AnySpanBuffer & { readonly _allocator: EpochPinnableAllocator };

function buildTable(built: BuiltMetadataColumns): Table {
  if (built.fields.length === 0) return tableFromColumns({});
  const columns: Record<string, Column<unknown>> = {};
  for (let index = 0; index < built.fields.length; index++) {
    columns[built.fields[index]] = built.vectors[index];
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
  const dict = Reflect.get(source, 'dictionary');
  const setDictionary = Reflect.get(batch, 'setDictionary');
  if (dict instanceof Column && typeof setDictionary === 'function') {
    Reflect.apply(setDictionary, batch, [dict]);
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
 * Convert SpanBuffer (and its overflow chain) to an Arrow table.
 */
export function convertToTable(buffer: AnySpanBuffer, borrowChunks = false): Table {
  const buffers: AnySpanBuffer[] = [];
  let currentBuffer: AnySpanBuffer | undefined = buffer;
  while (currentBuffer) {
    buffers.push(currentBuffer);
    currentBuffer = currentBuffer._overflow;
  }
  return buildTable(convertBuffersToColumns(buffers, borrowChunks));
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
 */
export function convertSpanStartToArrowTable(buffer: AnySpanBuffer): Table {
  if (isThreadSpanView(buffer)) {
    throw new TypeError("A thread-lane span view's rows live in its row store; convert them through its provider");
  }
  const written = buffer._writeIndex;
  if (written === 0) return tableFromColumns({});
  buffer._writeIndex = 1;
  try {
    return buildTable(convertBuffersToColumns([buffer]));
  } finally {
    buffer._writeIndex = written;
  }
}
//#endregion smoo/lmao!n/arrow-tree-walker-single-batch.span-start

/**
 * Convert SpanBuffer tree to Arrow Table using two-pass shared dictionary construction.
 */
export function convertSpanTreeToArrowTable(
  rootBuffer: AnySpanBuffer,
  modulesToLogStats?: CapacityStatsEntry[],
  periodStartNs?: bigint,
  borrowChunks = false,
): Table {
  if (isThreadSpanView(rootBuffer)) {
    return rootBuffer.provider.toArrowTable(rootBuffer);
  }
  const { batch: builtColumns, mergedSchemaFields, spanRows } = convertSpanTreeToColumns(rootBuffer, borrowChunks);
  if (spanRows === 0 && (!modulesToLogStats || modulesToLogStats.length === 0)) {
    return tableFromColumns({});
  }
  const batch = builtColumns ? buildTable(builtColumns) : undefined;
  if (modulesToLogStats && modulesToLogStats.length > 0) {
    const effectivePeriodStartNs = periodStartNs ?? 0n;
    const mergedSchema = Object.fromEntries(mergedSchemaFields);
    const capacityStatsBatch = createCapacityStatsTable(modulesToLogStats, effectivePeriodStartNs, mergedSchema);
    return batch ? appendTables(batch, capacityStatsBatch) : capacityStatsBatch;
  }
  return batch ?? tableFromColumns({});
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
