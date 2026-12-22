import { type ColumnEntry, type Field, setBitRange, type StorageLane } from '@smoothbricks/arrow-builder';
import {
  binary,
  bool,
  type Column,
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
import { ENTRY_TYPE_VALUE_TYPE } from '../../arrow/vocabularyDictionary.js';
import type { RemapDescriptor } from '../../logBinding.js';
import { SYSTEM_SCHEMA_FIELD_NAMES } from '../../schema/systemSchema.js';
import type { LogSchema } from '../../schema/types.js';
import type { AnySpanBuffer } from '../../types.js';

export type BuiltArrowColumn = { column: Column<unknown>; nullCount: number };
export type BuiltMetadataColumns = { fields: string[]; vectors: Column<unknown>[] };
export type BuiltMessageColumn = { column: Column<unknown>; entryTypeIndices?: Int8Array };
export type RemapsByBuffer = WeakMap<AnySpanBuffer, RemapDescriptor>;

export const EMPTY_VALIDITY = new Uint8Array(0);
export const BINARY_TYPE = binary();
export const FLOAT64_TYPE = float64();
export const UINT64_TYPE = uint64();
export const UINT32_TYPE = uint32();
export const UINT16_TYPE = uint16();
export const UINT8_TYPE = uint8();
export const BOOL_TYPE = bool();
export const TIMESTAMP_NS_TYPE = timestamp(TimeUnit.NANOSECOND);
export const DEFAULT_ENTRY_TYPE_DICT_TYPE = dictionary(ENTRY_TYPE_VALUE_TYPE, int8());

interface PartitionedSchemaColumns {
  readonly userColumns: readonly ColumnEntry[];
  readonly systemNonMessageColumns: readonly ColumnEntry[];
}

const SCHEMA_COLUMN_PARTITION_CACHE = new WeakMap<LogSchema, PartitionedSchemaColumns>();

export function getPartitionedSchemaColumns(schema: LogSchema): PartitionedSchemaColumns {
  let cached = SCHEMA_COLUMN_PARTITION_CACHE.get(schema);
  if (cached !== undefined) return cached;
  const userColumns: ColumnEntry[] = [];
  const systemNonMessageColumns: ColumnEntry[] = [];
  const cols = schema._columns;
  for (let i = 0; i < cols.length; i++) {
    const entry = cols[i];
    if (entry === undefined) continue;
    const fieldName = entry[0];
    if (SYSTEM_SCHEMA_FIELD_NAMES.has(fieldName)) {
      if (fieldName !== 'message') systemNonMessageColumns.push(entry);
    } else {
      userColumns.push(entry);
    }
  }
  cached = { userColumns, systemNonMessageColumns };
  SCHEMA_COLUMN_PARTITION_CACHE.set(schema, cached);
  return cached;
}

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
  const candidates = getPartitionedSchemaColumns(schema).systemNonMessageColumns;
  if (candidates.length === 0) return candidates;
  let populated: ColumnEntry[] | undefined;
  for (let c = 0; c < candidates.length; c++) {
    const entry = candidates[c];
    if (entry === undefined) continue;
    const fieldName = entry[0];
    for (let b = 0; b < buffers.length; b++) {
      if (buffers[b]?.getColumnIfAllocated(fieldName) !== undefined) {
        populated ??= [];
        populated.push(entry);
        break;
      }
    }
  }
  return populated ?? [];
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
  if (count <= 0x100) return UINT8_TYPE;
  if (count <= 0x1_0000) return UINT16_TYPE;
  return UINT32_TYPE;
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
