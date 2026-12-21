// Direct SpanArena-to-RecordBatch & zero-copy Arena-to-IPC Stream/File encoders.
// Zero external runtime dependencies, zero `node:*` imports.

import { ENTRY_TYPE_NAMES, type SpanArena } from '../arena.js';
import { bitmapByteLenKernel, countNullsKernel, getValidityBitKernel, sliceValidityBitmapKernel } from '../kernels.js';
import { encodeRecordBatchesToIpcFile, encodeRecordBatchesToIpcStream } from './encode.js';
import { type ArrowColumnData, type ArrowField, type ArrowRecordBatch, UTF8_ENCODER } from './flatbuffers.js';

function buildEntryTypeDictionary(): {
  readonly offsets: Int32Array;
  readonly dataBytes: Uint8Array;
  readonly length: number;
} {
  const n = ENTRY_TYPE_NAMES.length;
  const offsets = new Int32Array(n + 1);
  const encoded: Uint8Array[] = [];
  let total = 0;
  for (let i = 0; i < n; i += 1) {
    const b = UTF8_ENCODER.encode(ENTRY_TYPE_NAMES[i] ?? '');
    encoded.push(b);
    total += b.byteLength;
    offsets[i + 1] = total;
  }
  const dataBytes = new Uint8Array(total);
  for (let i = 0; i < n; i += 1) {
    const chunk = encoded[i];
    if (chunk !== undefined) {
      dataBytes.set(chunk, offsets[i] ?? 0);
    }
  }
  return { offsets, dataBytes, length: n };
}

const ENTRY_TYPE_DICT = buildEntryTypeDictionary();

const F_TIMESTAMP: ArrowField = { name: 'timestamp', type: { kind: 'timestamp', unit: 'ns' }, nullable: false };
const F_TRACE_ID: ArrowField = {
  name: 'trace_id',
  type: { kind: 'dictionary', id: 0, indexType: 'uint32', valueType: 'utf8' },
  nullable: false,
};
const F_THREAD_ID: ArrowField = { name: 'thread_id', type: { kind: 'uint64' }, nullable: false };
const F_SPAN_ID: ArrowField = { name: 'span_id', type: { kind: 'uint32' }, nullable: false };
const F_PARENT_THREAD_ID: ArrowField = { name: 'parent_thread_id', type: { kind: 'uint64' }, nullable: true };
const F_PARENT_SPAN_ID: ArrowField = { name: 'parent_span_id', type: { kind: 'uint32' }, nullable: true };
const F_ENTRY_TYPE: ArrowField = {
  name: 'entry_type',
  type: { kind: 'dictionary', id: 1, indexType: 'uint8', valueType: 'utf8' },
  nullable: false,
};
const F_PKG_NAME: ArrowField = {
  name: 'package_name',
  type: { kind: 'dictionary', id: 2, indexType: 'uint32', valueType: 'utf8' },
  nullable: true,
};
const F_PKG_FILE: ArrowField = {
  name: 'package_file',
  type: { kind: 'dictionary', id: 3, indexType: 'uint32', valueType: 'utf8' },
  nullable: true,
};
const F_GIT_SHA: ArrowField = {
  name: 'git_sha',
  type: { kind: 'dictionary', id: 4, indexType: 'uint32', valueType: 'utf8' },
  nullable: true,
};
const F_MESSAGE: ArrowField = {
  name: 'message',
  type: { kind: 'dictionary', id: 5, indexType: 'uint32', valueType: 'utf8' },
  nullable: true,
};
const F_LINE: ArrowField = { name: 'line', type: { kind: 'uint32' }, nullable: false };
const CORE_FIELDS: readonly ArrowField[] = [
  F_TIMESTAMP,
  F_TRACE_ID,
  F_THREAD_ID,
  F_SPAN_ID,
  F_PARENT_THREAD_ID,
  F_PARENT_SPAN_ID,
  F_ENTRY_TYPE,
  F_PKG_NAME,
  F_PKG_FILE,
  F_GIT_SHA,
  F_MESSAGE,
  F_LINE,
];

function extractValidity(
  src: Uint8Array,
  s: number,
  n: number,
  bmpBytes: number,
  canBorrowDirect: boolean,
): { readonly nulls: number; readonly validity: Uint8Array | null } {
  if (canBorrowDirect) {
    const nulls = countNullsKernel(src, n);
    return {
      nulls,
      validity: nulls > 0 ? (src.byteLength === bmpBytes ? src : src.subarray(0, bmpBytes)) : null,
    };
  }
  const dst = new Uint8Array(bmpBytes);
  const nulls = sliceValidityBitmapKernel(src, s, n, dst);
  return { nulls, validity: nulls > 0 ? dst : null };
}

function buildArenaBatch(arena: SpanArena, startRow: number, endRow: number, owned: boolean): ArrowRecordBatch {
  const s = startRow | 0;
  const e = endRow | 0;
  const n = Math.max(0, (e - s) | 0);
  const bmpBytes = bitmapByteLenKernel(n);
  const canBorrowDirect = !owned && s === 0 && ((n & 7) === 0 || e >= arena.rowCount);

  const sharedDict = owned
    ? {
        offsets: arena.strings.offsets.slice(0, arena.strings.count + 1),
        dataBytes: arena.strings.bytes.slice(0, arena.strings.byteLen),
        length: arena.strings.count,
      }
    : {
        offsets: arena.strings.offsets.subarray(0, arena.strings.count + 1),
        dataBytes: arena.strings.bytes.subarray(0, arena.strings.byteLen),
        length: arena.strings.count,
      };

  const entryDict = owned
    ? {
        offsets: ENTRY_TYPE_DICT.offsets.slice(),
        dataBytes: ENTRY_TYPE_DICT.dataBytes.slice(),
        length: ENTRY_TYPE_DICT.length,
      }
    : ENTRY_TYPE_DICT;

  const fields: ArrowField[] = CORE_FIELDS.slice();

  const parentV = extractValidity(arena.parentValid, s, n, bmpBytes, canBorrowDirect);
  const pkgNameV = extractValidity(arena.packageNameValid, s, n, bmpBytes, canBorrowDirect);
  const pkgFileV = extractValidity(arena.packageFileValid, s, n, bmpBytes, canBorrowDirect);
  const gitShaV = extractValidity(arena.gitShaValid, s, n, bmpBytes, canBorrowDirect);
  const msgV = extractValidity(arena.messageValid, s, n, bmpBytes, canBorrowDirect);

  const columns: ArrowColumnData[] = [
    {
      field: F_TIMESTAMP,
      length: n,
      nullCount: 0,
      validity: null,
      values: owned ? arena.timestamps.slice(s, e) : arena.timestamps.subarray(s, e),
    },
    {
      field: F_TRACE_ID,
      length: n,
      nullCount: 0,
      validity: null,
      values: owned ? arena.traceIdIds.slice(s, e) : arena.traceIdIds.subarray(s, e),
      dictionary: sharedDict,
    },
    {
      field: F_THREAD_ID,
      length: n,
      nullCount: 0,
      validity: null,
      values: owned ? arena.threadIds.slice(s, e) : arena.threadIds.subarray(s, e),
    },
    {
      field: F_SPAN_ID,
      length: n,
      nullCount: 0,
      validity: null,
      values: owned ? arena.spanIds.slice(s, e) : arena.spanIds.subarray(s, e),
    },
    {
      field: F_PARENT_THREAD_ID,
      length: n,
      nullCount: parentV.nulls,
      validity: parentV.validity,
      values: owned ? arena.parentThreadIds.slice(s, e) : arena.parentThreadIds.subarray(s, e),
    },
    {
      field: F_PARENT_SPAN_ID,
      length: n,
      nullCount: parentV.nulls,
      validity: parentV.validity,
      values: owned ? arena.parentSpanIds.slice(s, e) : arena.parentSpanIds.subarray(s, e),
    },
    {
      field: F_ENTRY_TYPE,
      length: n,
      nullCount: 0,
      validity: null,
      values: owned ? arena.entryTypes.slice(s, e) : arena.entryTypes.subarray(s, e),
      dictionary: entryDict,
    },
    {
      field: F_PKG_NAME,
      length: n,
      nullCount: pkgNameV.nulls,
      validity: pkgNameV.validity,
      values: owned ? arena.packageNameIds.slice(s, e) : arena.packageNameIds.subarray(s, e),
      dictionary: sharedDict,
    },
    {
      field: F_PKG_FILE,
      length: n,
      nullCount: pkgFileV.nulls,
      validity: pkgFileV.validity,
      values: owned ? arena.packageFileIds.slice(s, e) : arena.packageFileIds.subarray(s, e),
      dictionary: sharedDict,
    },
    {
      field: F_GIT_SHA,
      length: n,
      nullCount: gitShaV.nulls,
      validity: gitShaV.validity,
      values: owned ? arena.gitShaIds.slice(s, e) : arena.gitShaIds.subarray(s, e),
      dictionary: sharedDict,
    },
    {
      field: F_MESSAGE,
      length: n,
      nullCount: msgV.nulls,
      validity: msgV.validity,
      values: owned ? arena.messageIds.slice(s, e) : arena.messageIds.subarray(s, e),
      dictionary: sharedDict,
    },
    {
      field: F_LINE,
      length: n,
      nullCount: 0,
      validity: null,
      values: owned ? arena.lines.slice(s, e) : arena.lines.subarray(s, e),
    },
  ];

  let nextDictId = 6;
  const strOffsets = arena.strings.offsets;
  const strBytes = arena.strings.bytes;

  for (let i = 0; i < arena.attrColumns.length; i += 1) {
    const attr = arena.attrColumns[i];
    if (attr === undefined) continue;
    const attrV = extractValidity(attr.valid, s, n, bmpBytes, canBorrowDirect);
    const attrNulls = attrV.nulls;
    const validity = attrV.validity;

    switch (attr.kind) {
      case 'dict_u32': {
        const f: ArrowField = {
          name: attr.name,
          type: { kind: 'dictionary', id: nextDictId, indexType: 'uint32', valueType: 'utf8' },
          nullable: true,
        };
        nextDictId += 1;
        fields.push(f);
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          values: attr.u32Values
            ? owned
              ? attr.u32Values.slice(s, e)
              : attr.u32Values.subarray(s, e)
            : new Uint32Array(n),
          dictionary: sharedDict,
        });
        break;
      }
      case 'utf8': {
        const f: ArrowField = { name: attr.name, type: { kind: 'utf8' }, nullable: true };
        fields.push(f);
        const offsets = new Int32Array(n + 1);
        let totalBytes = 0;
        const ids = attr.u32Values;
        const srcValid = attr.valid;
        if (ids !== undefined && attrNulls < n) {
          for (let r = 0; r < n; r += 1) {
            const ar = (s + r) | 0;
            if (getValidityBitKernel(srcValid, ar) !== 0) {
              const sid = ids[ar] | 0;
              totalBytes += ((strOffsets[sid + 1] | 0) - (strOffsets[sid] | 0)) | 0;
            }
            offsets[r + 1] = totalBytes;
          }
        }
        const dataBytes = new Uint8Array(totalBytes);
        if (totalBytes > 0 && ids !== undefined) {
          let pos = 0;
          for (let r = 0; r < n; r += 1) {
            const ar = (s + r) | 0;
            if (getValidityBitKernel(srcValid, ar) !== 0) {
              const sid = ids[ar] | 0;
              const bStart = strOffsets[sid] | 0;
              const bEnd = strOffsets[sid + 1] | 0;
              const bLen = (bEnd - bStart) | 0;
              if (bLen <= 256) {
                for (let k = 0; k < bLen; k = (k + 1) | 0) {
                  dataBytes[(pos + k) | 0] = strBytes[(bStart + k) | 0] | 0;
                }
              } else {
                dataBytes.set(strBytes.subarray(bStart, bEnd), pos);
              }
              pos = (pos + bLen) | 0;
            }
          }
        }
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          offsets,
          dataBytes,
        });
        break;
      }
      case 'f64': {
        const f: ArrowField = { name: attr.name, type: { kind: 'float64' }, nullable: true };
        fields.push(f);
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          values: attr.f64Values
            ? owned
              ? attr.f64Values.slice(s, e)
              : attr.f64Values.subarray(s, e)
            : new Float64Array(n),
        });
        break;
      }
      case 'i64': {
        const f: ArrowField = { name: attr.name, type: { kind: 'int64' }, nullable: true };
        fields.push(f);
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          values: attr.i64Values
            ? owned
              ? attr.i64Values.slice(s, e)
              : attr.i64Values.subarray(s, e)
            : new BigInt64Array(n),
        });
        break;
      }
      case 'timestamp_ns': {
        const f: ArrowField = {
          name: attr.name,
          type: { kind: 'timestamp', unit: 'ns', timezone: 'UTC' },
          nullable: true,
        };
        fields.push(f);
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          values: attr.i64Values
            ? owned
              ? attr.i64Values.slice(s, e)
              : attr.i64Values.subarray(s, e)
            : new BigInt64Array(n),
        });
        break;
      }
      case 'u32': {
        const f: ArrowField = { name: attr.name, type: { kind: 'uint32' }, nullable: true };
        fields.push(f);
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          values: attr.u32Values
            ? owned
              ? attr.u32Values.slice(s, e)
              : attr.u32Values.subarray(s, e)
            : new Uint32Array(n),
        });
        break;
      }
      case 'bool': {
        const f: ArrowField = { name: attr.name, type: { kind: 'bool' }, nullable: true };
        fields.push(f);
        let boolSlice: Uint8Array;
        if (canBorrowDirect && attr.boolBitmap !== undefined) {
          boolSlice = attr.boolBitmap.byteLength === bmpBytes ? attr.boolBitmap : attr.boolBitmap.subarray(0, bmpBytes);
        } else {
          boolSlice = new Uint8Array(bmpBytes);
          if (attr.boolBitmap !== undefined) {
            sliceValidityBitmapKernel(attr.boolBitmap, s, n, boolSlice);
          }
        }
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          values: boolSlice,
        });
        break;
      }
      case 'fixed_binary': {
        const f: ArrowField = {
          name: attr.name,
          type: { kind: 'fixed_size_binary', byteWidth: attr.byteWidth },
          nullable: true,
        };
        fields.push(f);
        const bStart = s * attr.byteWidth;
        const bEnd = e * attr.byteWidth;
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          dataBytes: attr.fixedBytes
            ? owned
              ? attr.fixedBytes.slice(bStart, bEnd)
              : attr.fixedBytes.subarray(bStart, bEnd)
            : new Uint8Array(n * attr.byteWidth),
        });
        break;
      }
    }
  }

  return { schema: { fields }, numRows: n, columns };
}

/**
 * Snapshot a slice `[startRow .. endRow)` of a `SpanArena` directly into an owned columnar
 * `ArrowRecordBatch` matching the canonical LMAO schema (flush phase).
 */
export function arenaSliceToRecordBatch(arena: SpanArena, startRow = 0, endRow = arena.rowCount): ArrowRecordBatch {
  return buildArenaBatch(arena, startRow, endRow, true);
}

/** Encode a `SpanArena` slice directly to an Apache Arrow IPC Stream without intermediate slice copies. */
export function encodeArenaToIpcStream(
  arena: SpanArena,
  startRow = 0,
  endRow = arena.rowCount,
  includeEos = true,
): Uint8Array {
  const batch = buildArenaBatch(arena, startRow, endRow, false);
  return encodeRecordBatchesToIpcStream(batch.schema, [batch], includeEos);
}

/** Encode a `SpanArena` slice directly to an Apache Arrow IPC File (`ARROW1` magic + footer) without intermediate slice copies. */
export function encodeArenaToIpcFile(arena: SpanArena, startRow = 0, endRow = arena.rowCount): Uint8Array {
  const batch = buildArenaBatch(arena, startRow, endRow, false);
  return encodeRecordBatchesToIpcFile(batch.schema, [batch]);
}
