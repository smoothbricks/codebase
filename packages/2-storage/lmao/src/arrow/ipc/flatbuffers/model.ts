// Arrow IPC v5 data model, constants, and zero-copy column value accessors.
// Zero external runtime dependencies, zero `node:*` imports.

import { getValidityBitKernel } from '../../kernels.js';

export type ArrowIpcErrorCode =
  | 'TRUNCATED_HEADER'
  | 'TRUNCATED_METADATA'
  | 'TRUNCATED_BODY'
  | 'INVALID_MAGIC'
  | 'INVALID_CONTINUATION'
  | 'INVALID_ALIGNMENT'
  | 'INVALID_FLATBUFFER'
  | 'INVALID_SCHEMA'
  | 'UNSUPPORTED_TYPE'
  | 'UNSUPPORTED_COMPRESSION'
  | 'BUFFER_OUT_OF_BOUNDS'
  | 'MISSING_DICTIONARY'
  | 'DICTIONARY_INDEX_OOB'
  | 'INVALID_FOOTER'
  | 'ROW_COUNT_MISMATCH';

export interface ArrowIpcError {
  readonly code: ArrowIpcErrorCode;
  readonly message: string;
  readonly offset?: number;
}

export type ArrowResult<T> =
  { readonly ok: true; readonly value: T } | { readonly ok: false; readonly error: ArrowIpcError };

export function arrowOk<T>(value: T): ArrowResult<T> {
  return { ok: true, value };
}

export function arrowErr<T>(code: ArrowIpcErrorCode, message: string, offset?: number): ArrowResult<T> {
  return { ok: false, error: offset !== undefined ? { code, message, offset } : { code, message } };
}

export type ArrowIntIndexKind = 'int8' | 'int16' | 'int32' | 'uint8' | 'uint16' | 'uint32';

export type ArrowDataType =
  | { readonly kind: 'int8' }
  | { readonly kind: 'int16' }
  | { readonly kind: 'int32' }
  | { readonly kind: 'int64' }
  | { readonly kind: 'uint8' }
  | { readonly kind: 'uint16' }
  | { readonly kind: 'uint32' }
  | { readonly kind: 'uint64' }
  | { readonly kind: 'float32' }
  | { readonly kind: 'float64' }
  | { readonly kind: 'bool' }
  | { readonly kind: 'utf8' }
  | { readonly kind: 'large_utf8' }
  | { readonly kind: 'binary' }
  | { readonly kind: 'fixed_size_binary'; readonly byteWidth: number }
  | { readonly kind: 'timestamp'; readonly unit: 's' | 'ms' | 'us' | 'ns'; readonly timezone?: string }
  | {
      readonly kind: 'dictionary';
      readonly id: number;
      readonly indexType: ArrowIntIndexKind;
      readonly valueType: 'utf8';
    };

export interface ArrowField {
  readonly name: string;
  readonly type: ArrowDataType;
  readonly nullable: boolean;
}

export interface ArrowSchema {
  readonly fields: readonly ArrowField[];
}

export interface ArrowColumnData {
  readonly field: ArrowField;
  readonly length: number;
  readonly nullCount: number;
  /** Bit-packed LSB-first validity bitmap (1 = valid, 0 = null). `null` means all valid. */
  readonly validity: Uint8Array | null;
  /** Primitive / dictionary-index typed buffer (or bit-packed boolean values). */
  readonly values?:
    | Int8Array
    | Int16Array
    | Int32Array
    | BigInt64Array
    | Uint8Array
    | Uint16Array
    | Uint32Array
    | BigUint64Array
    | Float32Array
    | Float64Array;
  /** UTF-8 / Binary int32 offsets (`length + 1` entries). */
  readonly offsets?: Int32Array;
  /** LargeUtf8 int64 offsets (`length + 1` entries). */
  readonly largeOffsets?: BigInt64Array;
  /** UTF-8 / Binary / FixedSizeBinary raw byte payload. */
  readonly dataBytes?: Uint8Array;
  /** Dictionary UTF-8 string values (when `field.type.kind === 'dictionary'`). */
  readonly dictionary?: {
    readonly offsets: Int32Array;
    readonly dataBytes: Uint8Array;
    readonly length: number;
  };
}

export interface ArrowRecordBatch {
  readonly schema: ArrowSchema;
  readonly numRows: number;
  readonly columns: readonly ArrowColumnData[];
}

export interface ArrowDecodeOptions {
  /** Optional column projection (`Need` pruning): non-selected columns are skipped without decoding. */
  readonly includedColumns?: ReadonlySet<string>;
}

export interface ArrowDecodeResult {
  readonly format: 'stream' | 'file';
  readonly schema: ArrowSchema;
  readonly batches: readonly ArrowRecordBatch[];
  readonly bytesConsumed: number;
  readonly truncatedTail: boolean;
  readonly tailError?: ArrowIpcError;
}

export interface EncodedBufferDesc {
  readonly offset: number;
  readonly length: number;
}

export interface EncodedFieldNode {
  readonly length: number;
  readonly nullCount: number;
}

export interface FileBlockEntry {
  readonly offset: number;
  readonly metaDataLength: number;
  readonly bodyLength: number;
}

export const METADATA_VERSION_V5 = 4;

export const MSG_HEADER_SCHEMA = 1;
export const MSG_HEADER_DICTIONARY_BATCH = 2;
export const MSG_HEADER_RECORD_BATCH = 3;

export const FB_TYPE_NULL = 1;
export const FB_TYPE_INT = 2;
export const FB_TYPE_FLOATING_POINT = 3;
export const FB_TYPE_BINARY = 4;
export const FB_TYPE_UTF8 = 5;
export const FB_TYPE_BOOL = 6;
export const FB_TYPE_TIMESTAMP = 10;
export const FB_TYPE_FIXED_SIZE_BINARY = 15;
export const FB_TYPE_LARGE_BINARY = 19;
export const FB_TYPE_LARGE_UTF8 = 20;

export const FB_PRECISION_SINGLE = 1;
export const FB_PRECISION_DOUBLE = 2;

export const FB_TIME_UNIT_SECOND = 0;
export const FB_TIME_UNIT_MILLISECOND = 1;
export const FB_TIME_UNIT_MICROSECOND = 2;
export const FB_TIME_UNIT_NANOSECOND = 3;

export const ARROW_MAGIC_BYTES = new Uint8Array([0x41, 0x52, 0x52, 0x4f, 0x57, 0x31]); // "ARROW1"
export const UTF8_ENCODER = new TextEncoder();
export const UTF8_DECODER = new TextDecoder('utf-8');

export function decodeUtf8Range(bytes: Uint8Array, start: number, end: number): string {
  if (end <= start) return '';
  return UTF8_DECODER.decode(bytes.subarray(start, end));
}

export function isColumnNull(col: ArrowColumnData, row: number): boolean {
  if (col.validity === null) {
    return false;
  }
  return getValidityBitKernel(col.validity, row | 0) === 0;
}

export function getUtf8Value(col: ArrowColumnData, row: number): string | null {
  if (isColumnNull(col, row)) {
    return null;
  }
  const kind = col.field.type.kind;
  if (kind === 'dictionary') {
    const dict = col.dictionary;
    const vals = col.values;
    if (dict === undefined || vals === undefined) {
      return null;
    }
    const idx = Number(vals[row]);
    if (idx < 0 || idx >= dict.length) {
      return null;
    }
    return decodeUtf8Range(dict.dataBytes, dict.offsets[idx] ?? 0, dict.offsets[idx + 1] ?? 0);
  }
  if (kind === 'utf8' && col.offsets !== undefined && col.dataBytes !== undefined) {
    return decodeUtf8Range(col.dataBytes, col.offsets[row] ?? 0, col.offsets[row + 1] ?? 0);
  }
  if (kind === 'large_utf8' && col.largeOffsets !== undefined && col.dataBytes !== undefined) {
    const start = Number(col.largeOffsets[row]);
    const end = Number(col.largeOffsets[row + 1]);
    return decodeUtf8Range(col.dataBytes, start, end);
  }
  return null;
}

export function getBigIntValue(col: ArrowColumnData, row: number): bigint | null {
  if (isColumnNull(col, row) || col.values === undefined) {
    return null;
  }
  const v = col.values[row];
  if (v === undefined) return null;
  return typeof v === 'bigint' ? v : BigInt(v);
}

export function getNumberValue(col: ArrowColumnData, row: number): number | null {
  if (isColumnNull(col, row) || col.values === undefined) {
    return null;
  }
  const v = col.values[row];
  if (v === undefined) return null;
  return typeof v === 'bigint' ? Number(v) : v;
}

export function getBoolValue(col: ArrowColumnData, row: number): boolean | null {
  if (isColumnNull(col, row) || !(col.values instanceof Uint8Array)) {
    return null;
  }
  return getValidityBitKernel(col.values, row | 0) !== 0;
}

export function getFixedBinaryValue(col: ArrowColumnData, row: number): Uint8Array | null {
  if (isColumnNull(col, row) || col.dataBytes === undefined || col.field.type.kind !== 'fixed_size_binary') {
    return null;
  }
  const bw = col.field.type.byteWidth;
  return col.dataBytes.subarray(row * bw, (row + 1) * bw);
}
