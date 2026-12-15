// Portable TypeScript Apache Arrow IPC Stream + File writer & reader.
//
// Zero external runtime dependencies, zero `node:*` imports.
// Encodes and decodes Apache Arrow IPC v5 (MetadataVersion::V5) continuation-framed
// streams (`0xffffffff` + metadata_size + FlatBuffers Message + 8-byte aligned body + EOS)
// and Arrow IPC files (`ARROW1\0\0` + messages + Footer + footer_size + `ARROW1`).
//
// Schema stability guarantee: every column's Arrow type follows strictly from its declaration
// (`dict_u32` always emits `Dictionary<UInt32, Utf8>`, `utf8` always emits plain `Utf8`,
// `entry_type` always emits `Dictionary<UInt8, Utf8>`, `timestamp_ns` emits
// `Timestamp(Nanosecond, "UTC")`), so repeated flushes of one declaration produce
// byte-identical Arrow Schema messages regardless of batch size or cardinality.
//
// Strict bounds, alignment, FlatBuffers pointer, and truncation checks return typed
// `ArrowResult<T>` values and never throw on corrupt or truncated input. Live-tail
// stream decoding cleanly stops at the last complete batch before a torn tail.

import type { Int32 } from '@smoothbricks/aspects';
import { ENTRY_TYPE_NAMES, type SpanArena } from './arena.js';
import {
  align8Kernel,
  bitmapByteLenKernel,
  countNullsKernel,
  getValidityBitKernel,
  IPC_ERR_INVALID_ALIGNMENT,
  IPC_ERR_INVALID_CONTINUATION,
  IPC_ERR_INVALID_FOOTER,
  IPC_ERR_INVALID_MAGIC,
  IPC_ERR_NEGATIVE_META_LEN,
  IPC_ERR_TRUNCATED_HEADER,
  IPC_ERR_TRUNCATED_METADATA,
  sliceValidityBitmapKernel,
  validateArrowFileMagicKernel,
  validateIpcFrameHeaderKernel,
} from './kernels.js';

// ── Typed Result & Error Codes ───────────────────────────────────────────────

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

function arrowOk<T>(value: T): ArrowResult<T> {
  return { ok: true, value };
}

function arrowErr<T>(code: ArrowIpcErrorCode, message: string, offset?: number): ArrowResult<T> {
  return { ok: false, error: offset !== undefined ? { code, message, offset } : { code, message } };
}

// ── Arrow Schema & Column Data Model ─────────────────────────────────────────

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

// ── FlatBuffers Constants (Apache Arrow Schema.fbs / Message.fbs / File.fbs) ─

const METADATA_VERSION_V5 = 4;

// MessageHeader union tags
const MSG_HEADER_SCHEMA = 1;
const MSG_HEADER_DICTIONARY_BATCH = 2;
const MSG_HEADER_RECORD_BATCH = 3;

// Schema.fbs Type union tags
const FB_TYPE_NULL = 1;
const FB_TYPE_INT = 2;
const FB_TYPE_FLOATING_POINT = 3;
const FB_TYPE_BINARY = 4;
const FB_TYPE_UTF8 = 5;
const FB_TYPE_BOOL = 6;
const FB_TYPE_TIMESTAMP = 10;
const FB_TYPE_FIXED_SIZE_BINARY = 15;
const FB_TYPE_LARGE_BINARY = 19;
const FB_TYPE_LARGE_UTF8 = 20;

// Precision enum
const FB_PRECISION_SINGLE = 1;
const FB_PRECISION_DOUBLE = 2;

// TimeUnit enum
const FB_TIME_UNIT_SECOND = 0;
const FB_TIME_UNIT_MILLISECOND = 1;
const FB_TIME_UNIT_MICROSECOND = 2;
const FB_TIME_UNIT_NANOSECOND = 3;

const ARROW_MAGIC_BYTES = new Uint8Array([0x41, 0x52, 0x52, 0x4f, 0x57, 0x31]); // "ARROW1"
const UTF8_ENCODER = new TextEncoder();
const UTF8_DECODER = new TextDecoder('utf-8');

// ── Column Value Accessors (Zero-Copy Helpers) ───────────────────────────────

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
    return UTF8_DECODER.decode(dict.dataBytes.subarray(dict.offsets[idx], dict.offsets[idx + 1]));
  }
  if (kind === 'utf8' && col.offsets !== undefined && col.dataBytes !== undefined) {
    return UTF8_DECODER.decode(col.dataBytes.subarray(col.offsets[row], col.offsets[row + 1]));
  }
  if (kind === 'large_utf8' && col.largeOffsets !== undefined && col.dataBytes !== undefined) {
    const start = Number(col.largeOffsets[row]);
    const end = Number(col.largeOffsets[row + 1]);
    return UTF8_DECODER.decode(col.dataBytes.subarray(start, end));
  }
  return null;
}

export function getBigIntValue(col: ArrowColumnData, row: number): bigint | null {
  if (isColumnNull(col, row) || col.values === undefined) {
    return null;
  }
  const v = col.values[row];
  return typeof v === 'bigint' ? v : BigInt(v);
}

export function getNumberValue(col: ArrowColumnData, row: number): number | null {
  if (isColumnNull(col, row) || col.values === undefined) {
    return null;
  }
  const v = col.values[row];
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

// ── Minimal Bottom-Up FlatBuffers Builder (Zero External Deps) ───────────────

class FlatBufferBuilder {
  private buf: Uint8Array;
  private dv: DataView;
  private space: number;
  private minAlign = 1;
  private vtable: Int32Array = new Int32Array(16);
  private vtableLen = 0;
  private objectStart = 0;
  private vectorNumElems = 0;

  constructor(initialSize = 1024) {
    this.buf = new Uint8Array(initialSize);
    this.dv = new DataView(this.buf.buffer);
    this.space = initialSize;
  }

  offset(): number {
    return this.buf.length - this.space;
  }

  private grow(): void {
    const oldSize = this.buf.length;
    const newSize = oldSize * 2;
    const next = new Uint8Array(newSize);
    const diff = newSize - oldSize;
    next.set(this.buf, diff);
    this.buf = next;
    this.dv = new DataView(next.buffer);
    this.space += diff;
  }

  private pad(bytes: number): void {
    for (let i = 0; i < bytes; i += 1) {
      this.space -= 1;
      this.buf[this.space] = 0;
    }
  }

  prep(size: number, additionalBytes: number): void {
    if (size > this.minAlign) {
      this.minAlign = size;
    }
    const alignSize = (~(this.buf.length - this.space + additionalBytes) + 1) & (size - 1);
    while (this.space < alignSize + size + additionalBytes) {
      this.grow();
    }
    this.pad(alignSize);
  }

  writeInt8(v: number): void {
    this.space -= 1;
    this.buf[this.space] = v & 0xff;
  }

  writeInt16(v: number): void {
    this.space -= 2;
    this.dv.setInt16(this.space, v, true);
  }

  writeInt32(v: number): void {
    this.space -= 4;
    this.dv.setInt32(this.space, v, true);
  }

  writeUint32(v: number): void {
    this.space -= 4;
    this.dv.setUint32(this.space, v >>> 0, true);
  }

  writeInt64(v: bigint): void {
    this.space -= 8;
    this.dv.setBigInt64(this.space, v, true);
  }

  addInt8(v: number): void {
    this.prep(1, 0);
    this.writeInt8(v);
  }

  addInt16(v: number): void {
    this.prep(2, 0);
    this.writeInt16(v);
  }

  addInt32(v: number): void {
    this.prep(4, 0);
    this.writeInt32(v);
  }

  addInt64(v: bigint): void {
    this.prep(8, 0);
    this.writeInt64(v);
  }

  addOffset(off: number): void {
    this.prep(4, 0);
    this.writeUint32(this.offset() - off + 4);
  }

  startVector(elemSize: number, numElems: number, alignment: number): void {
    this.vectorNumElems = numElems;
    this.prep(4, elemSize * numElems);
    this.prep(alignment, elemSize * numElems);
  }

  endVector(): number {
    this.writeUint32(this.vectorNumElems);
    return this.offset();
  }

  createString(s: string): number {
    const encoded = UTF8_ENCODER.encode(s);
    this.addInt8(0); // NUL terminator
    this.startVector(1, encoded.length, 1);
    this.space -= encoded.length;
    this.buf.set(encoded, this.space);
    return this.endVector();
  }

  createOffsetVector(offsets: readonly number[]): number {
    this.startVector(4, offsets.length, 4);
    for (let i = offsets.length - 1; i >= 0; i -= 1) {
      this.addOffset(offsets[i]);
    }
    return this.endVector();
  }

  startObject(numFields: number): void {
    if (this.vtable.length < numFields) {
      this.vtable = new Int32Array(numFields);
    }
    this.vtableLen = numFields;
    for (let i = 0; i < numFields; i += 1) {
      this.vtable[i] = 0;
    }
    this.objectStart = this.offset();
  }

  private slot(fieldIdx: number): void {
    this.vtable[fieldIdx] = this.offset();
  }

  addFieldInt8(fieldIdx: number, v: number, defaultVal: number): void {
    if (v !== defaultVal) {
      this.addInt8(v);
      this.slot(fieldIdx);
    }
  }

  addFieldBool(fieldIdx: number, v: boolean, defaultVal: boolean): void {
    if (v !== defaultVal) {
      this.addInt8(v ? 1 : 0);
      this.slot(fieldIdx);
    }
  }

  addFieldInt16(fieldIdx: number, v: number, defaultVal: number): void {
    if (v !== defaultVal) {
      this.addInt16(v);
      this.slot(fieldIdx);
    }
  }

  addFieldInt32(fieldIdx: number, v: number, defaultVal: number): void {
    if (v !== defaultVal) {
      this.addInt32(v);
      this.slot(fieldIdx);
    }
  }

  addFieldInt64(fieldIdx: number, v: bigint, defaultVal: bigint): void {
    if (v !== defaultVal) {
      this.addInt64(v);
      this.slot(fieldIdx);
    }
  }

  addFieldOffset(fieldIdx: number, off: number): void {
    if (off !== 0) {
      this.addOffset(off);
      this.slot(fieldIdx);
    }
  }

  endObject(): number {
    this.addInt32(0); // placeholder for vtable soffset
    const vtableLoc = this.offset();
    // Trim trailing zero fields
    let trimmed = this.vtableLen;
    while (trimmed > 0 && this.vtable[trimmed - 1] === 0) {
      trimmed -= 1;
    }
    for (let i = trimmed - 1; i >= 0; i -= 1) {
      const rel = this.vtable[i] !== 0 ? vtableLoc - this.vtable[i] : 0;
      this.addInt16(rel);
    }
    // Table size + vtable size
    this.addInt16(vtableLoc - this.objectStart);
    this.addInt16((trimmed + 2) * 2);

    const vtableOff = this.offset();
    // Patch soffset at table start
    const tableBytePos = this.buf.length - vtableLoc;
    this.dv.setInt32(tableBytePos, vtableOff - vtableLoc, true);
    return vtableLoc;
  }

  finish(rootTable: number): Uint8Array {
    this.prep(this.minAlign, 4);
    this.addOffset(rootTable);
    return this.buf.slice(this.space);
  }
}

// ── FlatBuffers Bounds-Checked Reader (Zero Throws) ──────────────────────────

class FlatBufferReader {
  readonly buf: Uint8Array;
  readonly dv: DataView;
  readonly len: number;

  constructor(buf: Uint8Array) {
    this.buf = buf;
    this.dv = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
    this.len = buf.byteLength;
  }

  rootTable(): number | null {
    if (this.len < 4) {
      return null;
    }
    const root = this.dv.getUint32(0, true);
    if (root + 4 > this.len) {
      return null;
    }
    return root;
  }

  fieldPos(tablePos: number, fieldIdx: number): number | null {
    if (tablePos < 0 || tablePos + 4 > this.len) {
      return null;
    }
    const soff = this.dv.getInt32(tablePos, true);
    const vtablePos = tablePos - soff;
    if (vtablePos < 0 || vtablePos + 4 > this.len) {
      return null;
    }
    const vtableSize = this.dv.getUint16(vtablePos, true);
    const slotOff = 4 + fieldIdx * 2;
    if (slotOff + 2 > vtableSize || vtablePos + slotOff + 2 > this.len) {
      return null;
    }
    const rel = this.dv.getUint16(vtablePos + slotOff, true);
    if (rel === 0) {
      return null;
    }
    const abs = tablePos + rel;
    if (abs < 0 || abs >= this.len) {
      return null;
    }
    return abs;
  }

  getUint8(tablePos: number, fieldIdx: number, def = 0): number {
    const p = this.fieldPos(tablePos, fieldIdx);
    if (p === null || p + 1 > this.len) {
      return def;
    }
    return this.buf[p];
  }

  getBool(tablePos: number, fieldIdx: number, def = false): boolean {
    return this.getUint8(tablePos, fieldIdx, def ? 1 : 0) !== 0;
  }

  getInt16(tablePos: number, fieldIdx: number, def = 0): number {
    const p = this.fieldPos(tablePos, fieldIdx);
    if (p === null || p + 2 > this.len) {
      return def;
    }
    return this.dv.getInt16(p, true);
  }

  getInt32(tablePos: number, fieldIdx: number, def = 0): number {
    const p = this.fieldPos(tablePos, fieldIdx);
    if (p === null || p + 4 > this.len) {
      return def;
    }
    return this.dv.getInt32(p, true);
  }

  getInt64(tablePos: number, fieldIdx: number, def = 0n): bigint {
    const p = this.fieldPos(tablePos, fieldIdx);
    if (p === null || p + 8 > this.len) {
      return def;
    }
    return this.dv.getBigInt64(p, true);
  }

  getTable(tablePos: number, fieldIdx: number): number | null {
    const p = this.fieldPos(tablePos, fieldIdx);
    if (p === null || p + 4 > this.len) {
      return null;
    }
    const rel = this.dv.getUint32(p, true);
    const target = p + rel;
    if (target < 0 || target + 4 > this.len) {
      return null;
    }
    return target;
  }

  getString(tablePos: number, fieldIdx: number): string | null {
    const p = this.fieldPos(tablePos, fieldIdx);
    if (p === null || p + 4 > this.len) {
      return null;
    }
    const rel = this.dv.getUint32(p, true);
    const strPos = p + rel;
    if (strPos < 0 || strPos + 4 > this.len) {
      return null;
    }
    const byteLen = this.dv.getUint32(strPos, true);
    if (strPos + 4 + byteLen > this.len) {
      return null;
    }
    return UTF8_DECODER.decode(this.buf.subarray(strPos + 4, strPos + 4 + byteLen));
  }

  getVectorInfo(tablePos: number, fieldIdx: number): { readonly dataPos: number; readonly length: number } | null {
    const p = this.fieldPos(tablePos, fieldIdx);
    if (p === null || p + 4 > this.len) {
      return null;
    }
    const rel = this.dv.getUint32(p, true);
    const vecPos = p + rel;
    if (vecPos < 0 || vecPos + 4 > this.len) {
      return null;
    }
    const length = this.dv.getUint32(vecPos, true);
    return { dataPos: vecPos + 4, length };
  }

  getTableAtVector(dataPos: number, index: number): number | null {
    const elemPos = dataPos + index * 4;
    if (elemPos < 0 || elemPos + 4 > this.len) {
      return null;
    }
    const rel = this.dv.getUint32(elemPos, true);
    const target = elemPos + rel;
    if (target < 0 || target + 4 > this.len) {
      return null;
    }
    return target;
  }
}

// ── FlatBuffers Arrow Schema / Message / Footer Encoders ─────────────────────

function buildIntTable(fb: FlatBufferBuilder, bitWidth: number, isSigned: boolean): number {
  fb.startObject(2);
  fb.addFieldInt32(0, bitWidth, 0);
  fb.addFieldBool(1, isSigned, false);
  return fb.endObject();
}

function intKindSpec(kind: ArrowIntIndexKind): { readonly bitWidth: number; readonly isSigned: boolean } {
  switch (kind) {
    case 'int8':
      return { bitWidth: 8, isSigned: true };
    case 'int16':
      return { bitWidth: 16, isSigned: true };
    case 'int32':
      return { bitWidth: 32, isSigned: true };
    case 'uint8':
      return { bitWidth: 8, isSigned: false };
    case 'uint16':
      return { bitWidth: 16, isSigned: false };
    case 'uint32':
      return { bitWidth: 32, isSigned: false };
  }
}

function buildArrowDataType(
  fb: FlatBufferBuilder,
  dt: ArrowDataType,
): { readonly typeTag: number; readonly typeOff: number; readonly dictOff: number } {
  switch (dt.kind) {
    case 'int8':
      return { typeTag: FB_TYPE_INT, typeOff: buildIntTable(fb, 8, true), dictOff: 0 };
    case 'int16':
      return { typeTag: FB_TYPE_INT, typeOff: buildIntTable(fb, 16, true), dictOff: 0 };
    case 'int32':
      return { typeTag: FB_TYPE_INT, typeOff: buildIntTable(fb, 32, true), dictOff: 0 };
    case 'int64':
      return { typeTag: FB_TYPE_INT, typeOff: buildIntTable(fb, 64, true), dictOff: 0 };
    case 'uint8':
      return { typeTag: FB_TYPE_INT, typeOff: buildIntTable(fb, 8, false), dictOff: 0 };
    case 'uint16':
      return { typeTag: FB_TYPE_INT, typeOff: buildIntTable(fb, 16, false), dictOff: 0 };
    case 'uint32':
      return { typeTag: FB_TYPE_INT, typeOff: buildIntTable(fb, 32, false), dictOff: 0 };
    case 'uint64':
      return { typeTag: FB_TYPE_INT, typeOff: buildIntTable(fb, 64, false), dictOff: 0 };
    case 'float32': {
      fb.startObject(1);
      fb.addFieldInt16(0, FB_PRECISION_SINGLE, 0);
      return { typeTag: FB_TYPE_FLOATING_POINT, typeOff: fb.endObject(), dictOff: 0 };
    }
    case 'float64': {
      fb.startObject(1);
      fb.addFieldInt16(0, FB_PRECISION_DOUBLE, 0);
      return { typeTag: FB_TYPE_FLOATING_POINT, typeOff: fb.endObject(), dictOff: 0 };
    }
    case 'bool': {
      fb.startObject(0);
      return { typeTag: FB_TYPE_BOOL, typeOff: fb.endObject(), dictOff: 0 };
    }
    case 'utf8': {
      fb.startObject(0);
      return { typeTag: FB_TYPE_UTF8, typeOff: fb.endObject(), dictOff: 0 };
    }
    case 'large_utf8': {
      fb.startObject(0);
      return { typeTag: FB_TYPE_LARGE_UTF8, typeOff: fb.endObject(), dictOff: 0 };
    }
    case 'binary': {
      fb.startObject(0);
      return { typeTag: FB_TYPE_BINARY, typeOff: fb.endObject(), dictOff: 0 };
    }
    case 'fixed_size_binary': {
      fb.startObject(1);
      fb.addFieldInt32(0, dt.byteWidth, 0);
      return { typeTag: FB_TYPE_FIXED_SIZE_BINARY, typeOff: fb.endObject(), dictOff: 0 };
    }
    case 'timestamp': {
      const tzOff = dt.timezone !== undefined ? fb.createString(dt.timezone) : 0;
      const unitCode =
        dt.unit === 's'
          ? FB_TIME_UNIT_SECOND
          : dt.unit === 'ms'
            ? FB_TIME_UNIT_MILLISECOND
            : dt.unit === 'us'
              ? FB_TIME_UNIT_MICROSECOND
              : FB_TIME_UNIT_NANOSECOND;
      fb.startObject(2);
      fb.addFieldInt16(0, unitCode, 0);
      fb.addFieldOffset(1, tzOff);
      return { typeTag: FB_TYPE_TIMESTAMP, typeOff: fb.endObject(), dictOff: 0 };
    }
    case 'dictionary': {
      fb.startObject(0);
      const valUtf8Off = fb.endObject();
      const idxSpec = intKindSpec(dt.indexType);
      const idxIntOff = buildIntTable(fb, idxSpec.bitWidth, idxSpec.isSigned);
      fb.startObject(4);
      fb.addFieldInt64(0, BigInt(dt.id), 0n);
      fb.addFieldOffset(1, idxIntOff);
      fb.addFieldBool(2, false, false);
      fb.addFieldInt16(3, 0, 0);
      const dictOff = fb.endObject();
      return { typeTag: FB_TYPE_UTF8, typeOff: valUtf8Off, dictOff };
    }
  }
}

function buildSchemaTable(fb: FlatBufferBuilder, schema: ArrowSchema): number {
  const fieldOffsets: number[] = [];
  for (let i = 0; i < schema.fields.length; i += 1) {
    const f = schema.fields[i];
    const nameOff = fb.createString(f.name);
    const { typeTag, typeOff, dictOff } = buildArrowDataType(fb, f.type);
    const childrenOff = fb.createOffsetVector([]);
    fb.startObject(7);
    fb.addFieldOffset(0, nameOff);
    fb.addFieldBool(1, f.nullable, false);
    fb.addFieldInt8(2, typeTag, 0);
    fb.addFieldOffset(3, typeOff);
    fb.addFieldOffset(4, dictOff);
    fb.addFieldOffset(5, childrenOff);
    fieldOffsets.push(fb.endObject());
  }
  const fieldsVecOff = fb.createOffsetVector(fieldOffsets);
  fb.startObject(4);
  fb.addFieldInt16(0, 0, 0); // Endianness.Little = 0
  fb.addFieldOffset(1, fieldsVecOff);
  return fb.endObject();
}

interface EncodedBufferDesc {
  readonly offset: number;
  readonly length: number;
}

interface EncodedFieldNode {
  readonly length: number;
  readonly nullCount: number;
}

function buildRecordBatchTable(
  fb: FlatBufferBuilder,
  numRows: number,
  nodes: readonly EncodedFieldNode[],
  buffers: readonly EncodedBufferDesc[],
): number {
  // Vector of FieldNode structs (16B each, align 8)
  fb.startVector(16, nodes.length, 8);
  for (let i = nodes.length - 1; i >= 0; i -= 1) {
    fb.prep(8, 16);
    fb.writeInt64(BigInt(nodes[i].nullCount));
    fb.writeInt64(BigInt(nodes[i].length));
  }
  const nodesOff = fb.endVector();

  // Vector of Buffer structs (16B each, align 8)
  fb.startVector(16, buffers.length, 8);
  for (let i = buffers.length - 1; i >= 0; i -= 1) {
    fb.prep(8, 16);
    fb.writeInt64(BigInt(buffers[i].length));
    fb.writeInt64(BigInt(buffers[i].offset));
  }
  const buffersOff = fb.endVector();

  fb.startObject(5);
  fb.addFieldInt64(0, BigInt(numRows), 0n);
  fb.addFieldOffset(1, nodesOff);
  fb.addFieldOffset(2, buffersOff);
  return fb.endObject();
}

function buildMessageBytes(
  headerType: number,
  headerOff: number,
  fb: FlatBufferBuilder,
  bodyLength: number,
): Uint8Array {
  fb.startObject(5);
  fb.addFieldInt16(0, METADATA_VERSION_V5, 0);
  fb.addFieldInt8(1, headerType, 0);
  fb.addFieldOffset(2, headerOff);
  fb.addFieldInt64(3, BigInt(bodyLength), 0n);
  const msgOff = fb.endObject();
  return fb.finish(msgOff);
}

interface EncapsulatedMessage {
  readonly bytes: Uint8Array;
  readonly metaDataLength: number; // includes 8B continuation + metaSize prefix
  readonly bodyLength: number;
}

function frameEncapsulatedMessage(metaBytes: Uint8Array, bodyParts: readonly Uint8Array[]): EncapsulatedMessage {
  const alignedMetaLen = align8Kernel(metaBytes.length | 0);
  let bodyLen = 0;
  for (let i = 0; i < bodyParts.length; i += 1) {
    bodyLen += align8Kernel(bodyParts[i].byteLength | 0);
  }
  const metaDataLength = 8 + alignedMetaLen;
  const totalLen = metaDataLength + bodyLen;
  const out = new Uint8Array(totalLen);
  const dv = new DataView(out.buffer);
  dv.setUint32(0, 0xffffffff, true);
  dv.setInt32(4, alignedMetaLen, true);
  out.set(metaBytes, 8);
  let pos = metaDataLength;
  for (let i = 0; i < bodyParts.length; i += 1) {
    const part = bodyParts[i];
    if (part.byteLength > 0) {
      out.set(part, pos);
    }
    pos += align8Kernel(part.byteLength | 0);
  }
  return { bytes: out, metaDataLength, bodyLength: bodyLen };
}

/**
 * Encode only the encapsulated Arrow IPC Schema message (useful for byte-identical schema stability checks).
 */
export function encodeSchemaIpcMessage(schema: ArrowSchema): Uint8Array {
  return encodeSchemaMessage(schema).bytes;
}

function encodeSchemaMessage(schema: ArrowSchema): EncapsulatedMessage {
  const fb = new FlatBufferBuilder(512);
  const schemaOff = buildSchemaTable(fb, schema);
  const meta = buildMessageBytes(MSG_HEADER_SCHEMA, schemaOff, fb, 0);
  return frameEncapsulatedMessage(meta, []);
}

function encodeDictionaryBatchMessage(
  dictId: number,
  length: number,
  offsets: Int32Array,
  dataBytes: Uint8Array,
  isDelta = false,
): EncapsulatedMessage {
  const offsetsBytes = new Uint8Array(offsets.buffer, offsets.byteOffset, (length + 1) * 4);
  const buffers: EncodedBufferDesc[] = [];
  const parts: Uint8Array[] = [];
  let cursor = 0;

  // Buffer 0: validity (empty -> all valid)
  buffers.push({ offset: cursor, length: 0 });
  parts.push(new Uint8Array(0));

  // Buffer 1: int32 offsets
  buffers.push({ offset: cursor, length: offsetsBytes.byteLength });
  parts.push(offsetsBytes);
  cursor += align8Kernel(offsetsBytes.byteLength | 0);

  // Buffer 2: UTF-8 byte data
  buffers.push({ offset: cursor, length: dataBytes.byteLength });
  parts.push(dataBytes);
  cursor += align8Kernel(dataBytes.byteLength | 0);

  const fb = new FlatBufferBuilder(256);
  const rbOff = buildRecordBatchTable(fb, length, [{ length, nullCount: 0 }], buffers);
  fb.startObject(3);
  fb.addFieldInt64(0, BigInt(dictId), 0n);
  fb.addFieldOffset(1, rbOff);
  fb.addFieldBool(2, isDelta, false);
  const dictBatchOff = fb.endObject();
  const meta = buildMessageBytes(MSG_HEADER_DICTIONARY_BATCH, dictBatchOff, fb, cursor);
  return frameEncapsulatedMessage(meta, parts);
}

function encodeRecordBatchMessage(batch: ArrowRecordBatch): EncapsulatedMessage {
  const nodes: EncodedFieldNode[] = [];
  const buffers: EncodedBufferDesc[] = [];
  const parts: Uint8Array[] = [];
  let cursor = 0;

  const pushBuf = (bytes: Uint8Array): void => {
    buffers.push({ offset: cursor, length: bytes.byteLength });
    parts.push(bytes);
    cursor += align8Kernel(bytes.byteLength | 0);
  };

  for (let i = 0; i < batch.columns.length; i += 1) {
    const col = batch.columns[i];
    nodes.push({ length: col.length, nullCount: col.nullCount });

    // Validity buffer (empty when nullCount === 0)
    if (col.nullCount > 0 && col.validity !== null) {
      const bmpLen = bitmapByteLenKernel(col.length | 0);
      pushBuf(col.validity.subarray(0, bmpLen));
    } else {
      pushBuf(new Uint8Array(0));
    }

    const kind = col.field.type.kind;
    if (kind === 'utf8' || kind === 'binary') {
      const offArr = col.offsets ?? new Int32Array(col.length + 1);
      const offBytes = new Uint8Array(offArr.buffer, offArr.byteOffset, (col.length + 1) * 4);
      const data = col.dataBytes ?? new Uint8Array(0);
      pushBuf(offBytes);
      pushBuf(data);
    } else if (kind === 'large_utf8') {
      const offArr = col.largeOffsets ?? new BigInt64Array(col.length + 1);
      const offBytes = new Uint8Array(offArr.buffer, offArr.byteOffset, (col.length + 1) * 8);
      const data = col.dataBytes ?? new Uint8Array(0);
      pushBuf(offBytes);
      pushBuf(data);
    } else if (kind === 'fixed_size_binary') {
      const bw = col.field.type.byteWidth;
      const data = col.dataBytes ?? new Uint8Array(col.length * bw);
      pushBuf(data.subarray(0, col.length * bw));
    } else if (kind === 'bool') {
      const bmpLen = bitmapByteLenKernel(col.length | 0);
      const vals = col.values instanceof Uint8Array ? col.values.subarray(0, bmpLen) : new Uint8Array(bmpLen);
      pushBuf(vals);
    } else {
      const vals = col.values;
      if (vals === undefined) {
        pushBuf(new Uint8Array(0));
      } else {
        const byteWidth = vals.BYTES_PER_ELEMENT;
        const valBytes = new Uint8Array(vals.buffer, vals.byteOffset, col.length * byteWidth);
        pushBuf(valBytes);
      }
    }
  }

  const fb = new FlatBufferBuilder(512);
  const rbOff = buildRecordBatchTable(fb, batch.numRows, nodes, buffers);
  const meta = buildMessageBytes(MSG_HEADER_RECORD_BATCH, rbOff, fb, cursor);
  return frameEncapsulatedMessage(meta, parts);
}

interface FileBlockEntry {
  readonly offset: number;
  readonly metaDataLength: number;
  readonly bodyLength: number;
}

function buildFooterBytes(
  schema: ArrowSchema,
  dictionaries: readonly FileBlockEntry[],
  recordBatches: readonly FileBlockEntry[],
): Uint8Array {
  const fb = new FlatBufferBuilder(512);
  const schemaOff = buildSchemaTable(fb, schema);

  // Dictionary blocks vector (24B per Block struct, align 8)
  fb.startVector(24, dictionaries.length, 8);
  for (let i = dictionaries.length - 1; i >= 0; i -= 1) {
    const b = dictionaries[i];
    fb.prep(8, 24);
    fb.writeInt64(BigInt(b.bodyLength));
    fb.writeInt32(0); // 4B struct padding
    fb.writeInt32(b.metaDataLength);
    fb.writeInt64(BigInt(b.offset));
  }
  const dictBlocksOff = fb.endVector();

  // RecordBatch blocks vector (24B per Block struct, align 8)
  fb.startVector(24, recordBatches.length, 8);
  for (let i = recordBatches.length - 1; i >= 0; i -= 1) {
    const b = recordBatches[i];
    fb.prep(8, 24);
    fb.writeInt64(BigInt(b.bodyLength));
    fb.writeInt32(0); // 4B struct padding
    fb.writeInt32(b.metaDataLength);
    fb.writeInt64(BigInt(b.offset));
  }
  const rbBlocksOff = fb.endVector();

  fb.startObject(5);
  fb.addFieldInt16(0, METADATA_VERSION_V5, 0);
  fb.addFieldOffset(1, schemaOff);
  fb.addFieldOffset(2, dictBlocksOff);
  fb.addFieldOffset(3, rbBlocksOff);
  const footerOff = fb.endObject();
  return fb.finish(footerOff);
}

// ── High-Level IPC Stream & File Encoders ────────────────────────────────────

function concatUint8Arrays(chunks: readonly Uint8Array[]): Uint8Array {
  let total = 0;
  for (let i = 0; i < chunks.length; i += 1) {
    total += chunks[i].byteLength;
  }
  const out = new Uint8Array(total);
  let pos = 0;
  for (let i = 0; i < chunks.length; i += 1) {
    out.set(chunks[i], pos);
    pos += chunks[i].byteLength;
  }
  return out;
}

const EOS_MARKER = new Uint8Array([0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00]);

/**
 * Encode `schema` and zero or more `batches` into a valid Apache Arrow IPC Stream.
 * Automatically emits `DictionaryBatch` frames before any `RecordBatch` that defines/updates dictionaries.
 */
interface EmittedDictState {
  readonly length: number;
  readonly offsets: Int32Array;
  readonly dataBytes: Uint8Array;
  readonly valueToIndex: Map<string, number>;
}

function snapshotDictState(dict: {
  readonly length: number;
  readonly offsets: Int32Array;
  readonly dataBytes: Uint8Array;
}): EmittedDictState {
  const n = dict.length;
  const endByte = dict.offsets[n];
  const offsets = dict.offsets.slice(0, n + 1);
  const dataBytes = dict.dataBytes.slice(0, endByte);
  const valueToIndex = new Map<string, number>();
  for (let i = 0; i < n; i += 1) {
    const s = UTF8_DECODER.decode(dataBytes.subarray(offsets[i], offsets[i + 1]));
    if (!valueToIndex.has(s)) {
      valueToIndex.set(s, i);
    }
  }
  return { length: n, offsets, dataBytes, valueToIndex };
}

function dictPrefixEquals(
  prev: EmittedDictState,
  cur: { readonly length: number; readonly offsets: Int32Array; readonly dataBytes: Uint8Array },
): boolean {
  if (cur.length < prev.length) return false;
  for (let i = 0; i <= prev.length; i += 1) {
    if (prev.offsets[i] !== cur.offsets[i]) return false;
  }
  const endByte = prev.offsets[prev.length];
  for (let b = 0; b < endByte; b += 1) {
    if (prev.dataBytes[b] !== cur.dataBytes[b]) return false;
  }
  return true;
}

function dictExactEquals(
  prev: EmittedDictState,
  cur: { readonly length: number; readonly offsets: Int32Array; readonly dataBytes: Uint8Array },
): boolean {
  return prev.length === cur.length && dictPrefixEquals(prev, cur);
}

function maxDictionaryLengthForIndex(indexType: ArrowIntIndexKind): number {
  switch (indexType) {
    case 'int8':
      return 128;
    case 'uint8':
      return 256;
    case 'int16':
      return 32_768;
    case 'uint16':
      return 65_536;
    case 'int32':
      return 2_147_483_648;
    case 'uint32':
      return 4_294_967_296;
  }
}

function assertDictionaryFitsIndexType(dictId: number, indexType: ArrowIntIndexKind, length: number): void {
  const maxLen = maxDictionaryLengthForIndex(indexType);
  if (length > maxLen) {
    throw new RangeError(
      `Arrow IPC dictionary id=${dictId} cumulative length ${length} exceeds ${indexType} capacity (${maxLen})`,
    );
  }
}

function remapDictionaryIndices(
  col: ArrowColumnData,
  indexType: ArrowIntIndexKind,
  remap: Int32Array,
): ArrowColumnData {
  const values = col.values;
  if (values === undefined) return col;
  const maxLen = maxDictionaryLengthForIndex(indexType);
  const n = col.length;
  let remapped: Int8Array | Int16Array | Int32Array | Uint8Array | Uint16Array | Uint32Array;
  switch (indexType) {
    case 'int8':
      remapped = new Int8Array(n);
      break;
    case 'int16':
      remapped = new Int16Array(n);
      break;
    case 'int32':
      remapped = new Int32Array(n);
      break;
    case 'uint8':
      remapped = new Uint8Array(n);
      break;
    case 'uint16':
      remapped = new Uint16Array(n);
      break;
    case 'uint32':
      remapped = new Uint32Array(n);
      break;
  }
  for (let i = 0; i < n; i += 1) {
    if (col.validity !== null && (((col.validity[i >>> 3] ?? 0) >>> (i & 7)) & 1) === 0) {
      remapped[i] = 0;
    } else {
      const oldIdx = Number(values[i]);
      const newIdx = oldIdx >= 0 && oldIdx < remap.length ? remap[oldIdx] : oldIdx;
      if (newIdx < 0 || newIdx >= maxLen) {
        throw new RangeError(
          `Arrow IPC remapped dictionary index ${newIdx} exceeds ${indexType} range [0, ${maxLen - 1}]`,
        );
      }
      remapped[i] = newIdx;
    }
  }
  return {
    ...col,
    values: remapped,
  };
}

export function encodeRecordBatchesToIpcStream(
  schema: ArrowSchema,
  batches: readonly ArrowRecordBatch[],
  includeEos = true,
): Uint8Array {
  const chunks: Uint8Array[] = [];
  chunks.push(encodeSchemaMessage(schema).bytes);

  const emittedDicts = new Map<number, EmittedDictState>();
  for (let b = 0; b < batches.length; b += 1) {
    const batch = batches[b];
    for (let c = 0; c < batch.columns.length; c += 1) {
      const col = batch.columns[c];
      if (col.field.type.kind === 'dictionary' && col.dictionary !== undefined) {
        const dictId = col.field.type.id;
        assertDictionaryFitsIndexType(dictId, col.field.type.indexType, col.dictionary.length);
        const prev = emittedDicts.get(dictId);
        // Emit non-delta replacement DictionaryBatch whenever dictionary content differs byte-for-byte
        if (prev === undefined || !dictExactEquals(prev, col.dictionary)) {
          chunks.push(
            encodeDictionaryBatchMessage(
              dictId,
              col.dictionary.length,
              col.dictionary.offsets,
              col.dictionary.dataBytes,
              false,
            ).bytes,
          );
          emittedDicts.set(dictId, snapshotDictState(col.dictionary));
        }
      }
    }
    chunks.push(encodeRecordBatchMessage(batch).bytes);
  }
  if (includeEos) {
    chunks.push(EOS_MARKER);
  }
  return concatUint8Arrays(chunks);
}

/**
 * Encode `schema` and zero or more `batches` into a valid Apache Arrow IPC File (`ARROW1` magic + footer).
 */
export function encodeRecordBatchesToIpcFile(schema: ArrowSchema, batches: readonly ArrowRecordBatch[]): Uint8Array {
  const chunks: Uint8Array[] = [];
  const header = new Uint8Array(8);
  header.set(ARROW_MAGIC_BYTES, 0);
  chunks.push(header);
  let offset = 8;

  // Schema message right after header (also supports stream-scanning recovery from offset 8!)
  const schemaMsg = encodeSchemaMessage(schema);
  chunks.push(schemaMsg.bytes);
  offset += schemaMsg.bytes.byteLength;

  const dictBlocks: FileBlockEntry[] = [];
  const rbBlocks: FileBlockEntry[] = [];
  const emittedDicts = new Map<number, EmittedDictState>();

  for (let b = 0; b < batches.length; b += 1) {
    const batch = batches[b];
    let effectiveCols: ArrowColumnData[] | null = null;
    for (let c = 0; c < batch.columns.length; c += 1) {
      const col = batch.columns[c];
      if (col.field.type.kind === 'dictionary' && col.dictionary !== undefined) {
        const dictId = col.field.type.id;
        const indexType = col.field.type.indexType;
        assertDictionaryFitsIndexType(dictId, indexType, col.dictionary.length);
        const prev = emittedDicts.get(dictId);
        if (prev === undefined) {
          const dMsg = encodeDictionaryBatchMessage(
            dictId,
            col.dictionary.length,
            col.dictionary.offsets,
            col.dictionary.dataBytes,
            false,
          );
          dictBlocks.push({
            offset,
            metaDataLength: dMsg.metaDataLength,
            bodyLength: dMsg.bodyLength,
          });
          chunks.push(dMsg.bytes);
          offset += dMsg.bytes.byteLength;
          emittedDicts.set(dictId, snapshotDictState(col.dictionary));
        } else if (dictExactEquals(prev, col.dictionary)) {
          // Exact byte-for-byte match: no dictionary batch needed
        } else if (col.dictionary.length > prev.length && dictPrefixEquals(prev, col.dictionary)) {
          // Strict prefix extension: emit Arrow delta dictionary batch
          const deltaCount = col.dictionary.length - prev.length;
          const baseByte = col.dictionary.offsets[prev.length];
          const endByte = col.dictionary.offsets[col.dictionary.length];
          const deltaOffsets = new Int32Array(deltaCount + 1);
          for (let k = 0; k <= deltaCount; k += 1) {
            deltaOffsets[k] = col.dictionary.offsets[prev.length + k] - baseByte;
          }
          const deltaBytes = col.dictionary.dataBytes.subarray(baseByte, endByte);
          const dMsg = encodeDictionaryBatchMessage(dictId, deltaCount, deltaOffsets, deltaBytes, true);
          dictBlocks.push({
            offset,
            metaDataLength: dMsg.metaDataLength,
            bodyLength: dMsg.bodyLength,
          });
          chunks.push(dMsg.bytes);
          offset += dMsg.bytes.byteLength;
          emittedDicts.set(dictId, snapshotDictState(col.dictionary));
        } else {
          // Divergent or same-length replacement dictionary in IPC File format:
          // Arrow IPC Files share one cumulative dictionary per dictId across all record batches,
          // so append unseen entries via a delta DictionaryBatch and remap this batch's indices.
          const maxLen = maxDictionaryLengthForIndex(indexType);
          const remap = new Int32Array(col.dictionary.length);
          const addedSlices: Uint8Array[] = [];
          const nextValueToIndex = new Map<string, number>(prev.valueToIndex);
          let nextIdx = prev.length;
          let addedBytesLen = 0;
          for (let i = 0; i < col.dictionary.length; i += 1) {
            const slice = col.dictionary.dataBytes.subarray(col.dictionary.offsets[i], col.dictionary.offsets[i + 1]);
            const s = UTF8_DECODER.decode(slice);
            const existing = nextValueToIndex.get(s);
            if (existing !== undefined) {
              remap[i] = existing;
            } else {
              if (nextIdx >= maxLen) {
                throw new RangeError(
                  `Arrow IPC dictionary id=${dictId} cumulative length ${nextIdx + 1} exceeds ${indexType} capacity (${maxLen})`,
                );
              }
              remap[i] = nextIdx;
              nextValueToIndex.set(s, nextIdx);
              nextIdx += 1;
              addedSlices.push(slice);
              addedBytesLen += slice.byteLength;
            }
          }
          if (addedSlices.length > 0) {
            const deltaOffsets = new Int32Array(addedSlices.length + 1);
            const deltaBytes = new Uint8Array(addedBytesLen);
            let p = 0;
            for (let k = 0; k < addedSlices.length; k += 1) {
              deltaOffsets[k] = p;
              deltaBytes.set(addedSlices[k], p);
              p += addedSlices[k].byteLength;
            }
            deltaOffsets[addedSlices.length] = p;
            const dMsg = encodeDictionaryBatchMessage(dictId, addedSlices.length, deltaOffsets, deltaBytes, true);
            dictBlocks.push({
              offset,
              metaDataLength: dMsg.metaDataLength,
              bodyLength: dMsg.bodyLength,
            });
            chunks.push(dMsg.bytes);
            offset += dMsg.bytes.byteLength;

            const mergedOffsets = new Int32Array(nextIdx + 1);
            mergedOffsets.set(prev.offsets, 0);
            const prevEndByte = prev.offsets[prev.length];
            for (let k = 1; k <= addedSlices.length; k += 1) {
              mergedOffsets[prev.length + k] = prevEndByte + deltaOffsets[k];
            }
            const mergedData = new Uint8Array(prevEndByte + addedBytesLen);
            mergedData.set(prev.dataBytes.subarray(0, prevEndByte), 0);
            mergedData.set(deltaBytes, prevEndByte);
            emittedDicts.set(dictId, {
              length: nextIdx,
              offsets: mergedOffsets,
              dataBytes: mergedData,
              valueToIndex: nextValueToIndex,
            });
          }
          if (effectiveCols === null) {
            effectiveCols = batch.columns.slice();
          }
          effectiveCols[c] = remapDictionaryIndices(col, col.field.type.indexType, remap);
        }
      }
    }
    const effectiveBatch: ArrowRecordBatch =
      effectiveCols === null ? batch : { schema: batch.schema, numRows: batch.numRows, columns: effectiveCols };
    const rbMsg = encodeRecordBatchMessage(effectiveBatch);
    rbBlocks.push({
      offset,
      metaDataLength: rbMsg.metaDataLength,
      bodyLength: rbMsg.bodyLength,
    });
    chunks.push(rbMsg.bytes);
    offset += rbMsg.bytes.byteLength;
  }

  // EOS marker before footer (standard Arrow IPC File v5)
  chunks.push(EOS_MARKER);
  offset += EOS_MARKER.byteLength;

  const footerBytes = buildFooterBytes(schema, dictBlocks, rbBlocks);
  chunks.push(footerBytes);

  const trailer = new Uint8Array(10);
  const trailerDv = new DataView(trailer.buffer);
  trailerDv.setInt32(0, footerBytes.byteLength, true);
  trailer.set(ARROW_MAGIC_BYTES, 4);
  chunks.push(trailer);

  return concatUint8Arrays(chunks);
}

// ── Direct Arena-to-RecordBatch & Arena-to-IPC Encoding (Zero JS-Object Rows) ─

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
    const b = UTF8_ENCODER.encode(ENTRY_TYPE_NAMES[i]);
    encoded.push(b);
    total += b.byteLength;
    offsets[i + 1] = total;
  }
  const dataBytes = new Uint8Array(total);
  for (let i = 0; i < n; i += 1) {
    dataBytes.set(encoded[i], offsets[i]);
  }
  return { offsets, dataBytes, length: n };
}

/** The entry-type dictionary values. Private to this module: every exported batch carries its own copy. */
const ENTRY_TYPE_DICT = buildEntryTypeDictionary();

/**
 * Snapshot a slice `[startRow .. endRow)` of a `SpanArena` directly into an owned columnar
 * `ArrowRecordBatch` matching the canonical LMAO schema (flush phase).
 * Copies all typed array slices and both dictionaries (the interned strings and the entry-type
 * names), so an exported batch shares no buffer with the arena or with another batch: it is safe
 * to hold, and to mutate, across later arena writes, flushes, `compactAfterFlush()` calls and exports.
 */
export function arenaSliceToRecordBatch(arena: SpanArena, startRow = 0, endRow = arena.rowCount): ArrowRecordBatch {
  const s = startRow | 0;
  const e = endRow | 0;
  const n = Math.max(0, (e - s) | 0);
  const bmpBytes = bitmapByteLenKernel(n);

  // Dictionary IDs: 0=trace_id, 1=entry_type, 2=package_name, 3=package_file, 4=git_sha, 5=message, 6+=dict attrs
  const sharedDict = {
    offsets: arena.strings.offsets.slice(0, arena.strings.count + 1),
    dataBytes: arena.strings.bytes.slice(0, arena.strings.byteLen),
    length: arena.strings.count,
  };

  const fields: ArrowField[] = [
    { name: 'timestamp', type: { kind: 'timestamp', unit: 'ns' }, nullable: false },
    { name: 'trace_id', type: { kind: 'dictionary', id: 0, indexType: 'uint32', valueType: 'utf8' }, nullable: false },
    { name: 'thread_id', type: { kind: 'uint64' }, nullable: false },
    { name: 'span_id', type: { kind: 'uint32' }, nullable: false },
    { name: 'parent_thread_id', type: { kind: 'uint64' }, nullable: true },
    { name: 'parent_span_id', type: { kind: 'uint32' }, nullable: true },
    { name: 'entry_type', type: { kind: 'dictionary', id: 1, indexType: 'uint8', valueType: 'utf8' }, nullable: false },
    {
      name: 'package_name',
      type: { kind: 'dictionary', id: 2, indexType: 'uint32', valueType: 'utf8' },
      nullable: true,
    },
    {
      name: 'package_file',
      type: { kind: 'dictionary', id: 3, indexType: 'uint32', valueType: 'utf8' },
      nullable: true,
    },
    { name: 'git_sha', type: { kind: 'dictionary', id: 4, indexType: 'uint32', valueType: 'utf8' }, nullable: true },
    { name: 'message', type: { kind: 'dictionary', id: 5, indexType: 'uint32', valueType: 'utf8' }, nullable: true },
    { name: 'line', type: { kind: 'uint32' }, nullable: false },
  ];

  const parentValidSlice = new Uint8Array(bmpBytes);
  const parentNulls = sliceValidityBitmapKernel(arena.parentValid, s, n, parentValidSlice);

  const pkgNameValidSlice = new Uint8Array(bmpBytes);
  const pkgNameNulls = sliceValidityBitmapKernel(arena.packageNameValid, s, n, pkgNameValidSlice);

  const pkgFileValidSlice = new Uint8Array(bmpBytes);
  const pkgFileNulls = sliceValidityBitmapKernel(arena.packageFileValid, s, n, pkgFileValidSlice);

  const gitShaValidSlice = new Uint8Array(bmpBytes);
  const gitShaNulls = sliceValidityBitmapKernel(arena.gitShaValid, s, n, gitShaValidSlice);

  const msgValidSlice = new Uint8Array(bmpBytes);
  const msgNulls = sliceValidityBitmapKernel(arena.messageValid, s, n, msgValidSlice);

  const columns: ArrowColumnData[] = [
    {
      field: fields[0],
      length: n,
      nullCount: 0,
      validity: null,
      values: arena.timestamps.slice(s, e),
    },
    {
      field: fields[1],
      length: n,
      nullCount: 0,
      validity: null,
      values: arena.traceIdIds.slice(s, e),
      dictionary: sharedDict,
    },
    {
      field: fields[2],
      length: n,
      nullCount: 0,
      validity: null,
      values: arena.threadIds.slice(s, e),
    },
    {
      field: fields[3],
      length: n,
      nullCount: 0,
      validity: null,
      values: arena.spanIds.slice(s, e),
    },
    {
      field: fields[4],
      length: n,
      nullCount: parentNulls,
      validity: parentNulls > 0 ? parentValidSlice : null,
      values: arena.parentThreadIds.slice(s, e),
    },
    {
      field: fields[5],
      length: n,
      nullCount: parentNulls,
      validity: parentNulls > 0 ? parentValidSlice : null,
      values: arena.parentSpanIds.slice(s, e),
    },
    {
      field: fields[6],
      length: n,
      nullCount: 0,
      validity: null,
      values: arena.entryTypes.slice(s, e),
      dictionary: {
        offsets: ENTRY_TYPE_DICT.offsets.slice(),
        dataBytes: ENTRY_TYPE_DICT.dataBytes.slice(),
        length: ENTRY_TYPE_DICT.length,
      },
    },
    {
      field: fields[7],
      length: n,
      nullCount: pkgNameNulls,
      validity: pkgNameNulls > 0 ? pkgNameValidSlice : null,
      values: arena.packageNameIds.slice(s, e),
      dictionary: sharedDict,
    },
    {
      field: fields[8],
      length: n,
      nullCount: pkgFileNulls,
      validity: pkgFileNulls > 0 ? pkgFileValidSlice : null,
      values: arena.packageFileIds.slice(s, e),
      dictionary: sharedDict,
    },
    {
      field: fields[9],
      length: n,
      nullCount: gitShaNulls,
      validity: gitShaNulls > 0 ? gitShaValidSlice : null,
      values: arena.gitShaIds.slice(s, e),
      dictionary: sharedDict,
    },
    {
      field: fields[10],
      length: n,
      nullCount: msgNulls,
      validity: msgNulls > 0 ? msgValidSlice : null,
      values: arena.messageIds.slice(s, e),
      dictionary: sharedDict,
    },
    {
      field: fields[11],
      length: n,
      nullCount: 0,
      validity: null,
      values: arena.lines.slice(s, e),
    },
  ];

  // Append arena attribute columns as owned copies from flat slabs
  let nextDictId = 6;
  for (let i = 0; i < arena.attrColumns.length; i += 1) {
    const attr = arena.attrColumns[i];
    const attrValidSlice = new Uint8Array(bmpBytes);
    const attrNulls = sliceValidityBitmapKernel(attr.valid, s, n, attrValidSlice);
    const validity = attrNulls > 0 ? attrValidSlice : null;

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
          values: attr.u32Values ? attr.u32Values.slice(s, e) : new Uint32Array(n),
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
        for (let r = 0; r < n; r += 1) {
          if (ids !== undefined && getValidityBitKernel(attrValidSlice, r) !== 0) {
            const sid = ids[s + r] | 0;
            totalBytes += (arena.strings.offsets[sid + 1] - arena.strings.offsets[sid]) | 0;
          }
          offsets[r + 1] = totalBytes;
        }
        const dataBytes = new Uint8Array(totalBytes);
        let pos = 0;
        for (let r = 0; r < n; r += 1) {
          if (ids !== undefined && getValidityBitKernel(attrValidSlice, r) !== 0) {
            const sid = ids[s + r] | 0;
            const slice = arena.strings.bytesOf(sid);
            dataBytes.set(slice, pos);
            pos += slice.byteLength;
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
          values: attr.f64Values ? attr.f64Values.slice(s, e) : new Float64Array(n),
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
          values: attr.i64Values ? attr.i64Values.slice(s, e) : new BigInt64Array(n),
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
          values: attr.i64Values ? attr.i64Values.slice(s, e) : new BigInt64Array(n),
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
          values: attr.u32Values ? attr.u32Values.slice(s, e) : new Uint32Array(n),
        });
        break;
      }
      case 'bool': {
        const f: ArrowField = { name: attr.name, type: { kind: 'bool' }, nullable: true };
        fields.push(f);
        const boolSlice = new Uint8Array(bmpBytes);
        if (attr.boolBitmap !== undefined) {
          sliceValidityBitmapKernel(attr.boolBitmap, s, n, boolSlice);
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
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          dataBytes: attr.fixedBytes
            ? attr.fixedBytes.slice(s * attr.byteWidth, e * attr.byteWidth)
            : new Uint8Array(n * attr.byteWidth),
        });
        break;
      }
    }
  }

  return { schema: { fields }, numRows: n, columns };
}

/** Encode a `SpanArena` slice directly to an Apache Arrow IPC Stream. */
export function encodeArenaToIpcStream(
  arena: SpanArena,
  startRow = 0,
  endRow = arena.rowCount,
  includeEos = true,
): Uint8Array {
  const batch = arenaSliceToRecordBatch(arena, startRow, endRow);
  return encodeRecordBatchesToIpcStream(batch.schema, [batch], includeEos);
}

/** Encode a `SpanArena` slice directly to an Apache Arrow IPC File (`ARROW1` magic + footer). */
export function encodeArenaToIpcFile(arena: SpanArena, startRow = 0, endRow = arena.rowCount): Uint8Array {
  const batch = arenaSliceToRecordBatch(arena, startRow, endRow);
  return encodeRecordBatchesToIpcFile(batch.schema, [batch]);
}

// ── FlatBuffers Arrow Schema / Message / RecordBatch Decoders ────────────────

function decodeIntDataType(fb: FlatBufferReader, intTable: number): ArrowResult<ArrowDataType> {
  const bitWidth = fb.getInt32(intTable, 0, 0);
  const isSigned = fb.getBool(intTable, 1, false);
  if (bitWidth === 8) return arrowOk({ kind: isSigned ? 'int8' : 'uint8' });
  if (bitWidth === 16) return arrowOk({ kind: isSigned ? 'int16' : 'uint16' });
  if (bitWidth === 32) return arrowOk({ kind: isSigned ? 'int32' : 'uint32' });
  if (bitWidth === 64) return arrowOk({ kind: isSigned ? 'int64' : 'uint64' });
  return arrowErr('UNSUPPORTED_TYPE', `unsupported Int bitWidth=${bitWidth}`);
}

function decodeIndexKind(fb: FlatBufferReader, intTable: number | null): ArrowResult<ArrowIntIndexKind> {
  if (intTable === null) {
    return arrowOk('int32');
  }
  const bitWidth = fb.getInt32(intTable, 0, 32);
  // FlatBuffers omits default `false` on Int.isSigned, so an absent field means unsigned.
  const isSigned = fb.getBool(intTable, 1, false);
  if (bitWidth === 8) return arrowOk(isSigned ? 'int8' : 'uint8');
  if (bitWidth === 16) return arrowOk(isSigned ? 'int16' : 'uint16');
  if (bitWidth === 32) return arrowOk(isSigned ? 'int32' : 'uint32');
  return arrowErr('UNSUPPORTED_TYPE', `unsupported dictionary index Int bitWidth=${bitWidth}`);
}

function decodeSchemaTable(fb: FlatBufferReader, schemaTable: number): ArrowResult<ArrowSchema> {
  const endianness = fb.getInt16(schemaTable, 0, 0);
  if (endianness !== 0) {
    return arrowErr('INVALID_SCHEMA', `unsupported big-endian schema (endianness=${endianness})`);
  }
  const fieldsVec = fb.getVectorInfo(schemaTable, 1);
  if (fieldsVec === null) {
    return arrowOk({ fields: [] });
  }
  const fields: ArrowField[] = [];
  for (let i = 0; i < fieldsVec.length; i += 1) {
    const fieldTable = fb.getTableAtVector(fieldsVec.dataPos, i);
    if (fieldTable === null) {
      return arrowErr('INVALID_FLATBUFFER', `corrupt Field table at index ${i}`);
    }
    const name = fb.getString(fieldTable, 0) ?? '';
    const nullable = fb.getBool(fieldTable, 1, false);
    const typeTag = fb.getUint8(fieldTable, 2, 0);
    const typeTable = fb.getTable(fieldTable, 3);
    const dictTable = fb.getTable(fieldTable, 4);

    if (dictTable !== null) {
      if (typeTag !== FB_TYPE_UTF8 && typeTag !== FB_TYPE_LARGE_UTF8) {
        return arrowErr('UNSUPPORTED_TYPE', `unsupported dictionary value type tag=${typeTag} on field '${name}'`);
      }
      const dictId = Number(fb.getInt64(dictTable, 0, 0n));
      const idxTable = fb.getTable(dictTable, 1);
      const idxRes = decodeIndexKind(fb, idxTable);
      if (!idxRes.ok) {
        return idxRes;
      }
      fields.push({
        name,
        nullable,
        type: { kind: 'dictionary', id: dictId, indexType: idxRes.value, valueType: 'utf8' },
      });
      continue;
    }

    let dt: ArrowDataType;
    switch (typeTag) {
      case FB_TYPE_INT: {
        if (typeTable === null) return arrowErr('INVALID_FLATBUFFER', `missing Int type table on field '${name}'`);
        const res = decodeIntDataType(fb, typeTable);
        if (!res.ok) return res;
        dt = res.value;
        break;
      }
      case FB_TYPE_FLOATING_POINT: {
        if (typeTable === null) return arrowErr('INVALID_FLATBUFFER', `missing FloatingPoint table on field '${name}'`);
        const prec = fb.getInt16(typeTable, 0, 0);
        if (prec === FB_PRECISION_SINGLE) {
          dt = { kind: 'float32' };
        } else if (prec === FB_PRECISION_DOUBLE) {
          dt = { kind: 'float64' };
        } else {
          return arrowErr('UNSUPPORTED_TYPE', `unsupported FloatingPoint precision=${prec} on field '${name}'`);
        }
        break;
      }
      case FB_TYPE_BOOL:
        dt = { kind: 'bool' };
        break;
      case FB_TYPE_UTF8:
        dt = { kind: 'utf8' };
        break;
      case FB_TYPE_LARGE_UTF8:
        dt = { kind: 'large_utf8' };
        break;
      case FB_TYPE_BINARY:
      case FB_TYPE_LARGE_BINARY:
        dt = { kind: 'binary' };
        break;
      case FB_TYPE_FIXED_SIZE_BINARY: {
        if (typeTable === null)
          return arrowErr('INVALID_FLATBUFFER', `missing FixedSizeBinary table on field '${name}'`);
        const bw = fb.getInt32(typeTable, 0, 0);
        if (bw <= 0) return arrowErr('INVALID_SCHEMA', `invalid FixedSizeBinary byteWidth=${bw} on field '${name}'`);
        dt = { kind: 'fixed_size_binary', byteWidth: bw };
        break;
      }
      case FB_TYPE_TIMESTAMP: {
        if (typeTable === null) return arrowErr('INVALID_FLATBUFFER', `missing Timestamp table on field '${name}'`);
        const unitCode = fb.getInt16(typeTable, 0, 0);
        const unit =
          unitCode === FB_TIME_UNIT_SECOND
            ? 's'
            : unitCode === FB_TIME_UNIT_MILLISECOND
              ? 'ms'
              : unitCode === FB_TIME_UNIT_MICROSECOND
                ? 'us'
                : 'ns';
        const tz = fb.getString(typeTable, 1) ?? undefined;
        dt = tz !== undefined ? { kind: 'timestamp', unit, timezone: tz } : { kind: 'timestamp', unit };
        break;
      }
      case FB_TYPE_NULL:
        dt = { kind: 'uint8' };
        break;
      default:
        return arrowErr('UNSUPPORTED_TYPE', `unsupported Arrow Type tag=${typeTag} on field '${name}'`);
    }
    fields.push({ name, nullable, type: dt });
  }
  return arrowOk({ fields });
}

interface DecodedDict {
  readonly offsets: Int32Array;
  readonly dataBytes: Uint8Array;
  readonly length: number;
}

function bufferCountForType(dt: ArrowDataType): number {
  if (dt.kind === 'utf8' || dt.kind === 'large_utf8' || dt.kind === 'binary') {
    return 3;
  }
  return 2;
}

function sliceBodyBuffer(body: Uint8Array, bufOffset: number, bufLength: number): ArrowResult<Uint8Array> {
  if (bufOffset < 0 || bufLength < 0 || bufOffset + bufLength > body.byteLength) {
    return arrowErr(
      'BUFFER_OUT_OF_BOUNDS',
      `Arrow buffer [offset=${bufOffset}, length=${bufLength}] exceeds body length ${body.byteLength}`,
    );
  }
  return arrowOk(body.subarray(bufOffset, bufOffset + bufLength));
}

function alignedCopy<T extends ArrayBufferView>(
  bytes: Uint8Array,
  elemBytes: number,
  ctor: new (buf: ArrayBufferLike, byteOffset: number, length: number) => T,
  count: number,
): T {
  const needed = count * elemBytes;
  if (bytes.byteOffset % elemBytes === 0 && bytes.byteLength >= needed) {
    return new ctor(bytes.buffer, bytes.byteOffset, count);
  }
  const copy = new Uint8Array(needed);
  copy.set(bytes.subarray(0, Math.min(needed, bytes.byteLength)));
  return new ctor(copy.buffer, 0, count);
}

function decodeColumnBuffers(
  field: ArrowField,
  length: number,
  nullCount: number,
  body: Uint8Array,
  bufDescs: readonly { readonly offset: number; readonly length: number }[],
  bufCursor: number,
  dictionaries: ReadonlyMap<number, DecodedDict>,
): ArrowResult<ArrowColumnData> {
  const valDesc = bufDescs[bufCursor];
  let validity: Uint8Array | null = null;
  if (valDesc.length > 0) {
    const bmpRes = sliceBodyBuffer(body, valDesc.offset, valDesc.length);
    if (!bmpRes.ok) return bmpRes;
    const minBmp = bitmapByteLenKernel(length | 0);
    if (bmpRes.value.byteLength < minBmp) {
      return arrowErr(
        'BUFFER_OUT_OF_BOUNDS',
        `validity bitmap too short for '${field.name}': ${bmpRes.value.byteLength} < ${minBmp}`,
      );
    }
    validity = bmpRes.value;
  } else if (nullCount > 0) {
    return arrowErr(
      'BUFFER_OUT_OF_BOUNDS',
      `column '${field.name}' has nullCount=${nullCount} but empty validity buffer`,
    );
  }

  const dt = field.type;
  if (dt.kind === 'utf8' || dt.kind === 'binary') {
    const offDesc = bufDescs[bufCursor + 1];
    const dataDesc = bufDescs[bufCursor + 2];
    const offRes = sliceBodyBuffer(body, offDesc.offset, offDesc.length);
    if (!offRes.ok) return offRes;
    const dataRes = sliceBodyBuffer(body, dataDesc.offset, dataDesc.length);
    if (!dataRes.ok) return dataRes;
    if (length > 0 && offRes.value.byteLength < (length + 1) * 4) {
      return arrowErr('BUFFER_OUT_OF_BOUNDS', `utf8 offsets too short for '${field.name}'`);
    }
    const offsets =
      length === 0 && offRes.value.byteLength < 4
        ? new Int32Array(1)
        : alignedCopy(offRes.value, 4, Int32Array, length + 1);
    const lastOff = offsets[length];
    if (lastOff < 0 || lastOff > dataRes.value.byteLength) {
      return arrowErr(
        'BUFFER_OUT_OF_BOUNDS',
        `utf8 final offset ${lastOff} exceeds data length ${dataRes.value.byteLength} on '${field.name}'`,
      );
    }
    return arrowOk({
      field,
      length,
      nullCount,
      validity,
      offsets,
      dataBytes: dataRes.value,
    });
  }

  if (dt.kind === 'large_utf8') {
    const offDesc = bufDescs[bufCursor + 1];
    const dataDesc = bufDescs[bufCursor + 2];
    const offRes = sliceBodyBuffer(body, offDesc.offset, offDesc.length);
    if (!offRes.ok) return offRes;
    const dataRes = sliceBodyBuffer(body, dataDesc.offset, dataDesc.length);
    if (!dataRes.ok) return dataRes;
    if (length > 0 && offRes.value.byteLength < (length + 1) * 8) {
      return arrowErr('BUFFER_OUT_OF_BOUNDS', `large_utf8 offsets too short for '${field.name}'`);
    }
    const largeOffsets =
      length === 0 && offRes.value.byteLength < 8
        ? new BigInt64Array(1)
        : alignedCopy(offRes.value, 8, BigInt64Array, length + 1);
    return arrowOk({
      field,
      length,
      nullCount,
      validity,
      largeOffsets,
      dataBytes: dataRes.value,
    });
  }

  const dataDesc = bufDescs[bufCursor + 1];
  const dataRes = sliceBodyBuffer(body, dataDesc.offset, dataDesc.length);
  if (!dataRes.ok) return dataRes;
  const raw = dataRes.value;

  if (dt.kind === 'fixed_size_binary') {
    const needed = length * dt.byteWidth;
    if (raw.byteLength < needed) {
      return arrowErr('BUFFER_OUT_OF_BOUNDS', `fixed_size_binary buffer too short for '${field.name}'`);
    }
    return arrowOk({ field, length, nullCount, validity, dataBytes: raw.subarray(0, needed) });
  }

  if (dt.kind === 'bool') {
    const needed = bitmapByteLenKernel(length | 0);
    if (raw.byteLength < needed) {
      return arrowErr('BUFFER_OUT_OF_BOUNDS', `bool buffer too short for '${field.name}'`);
    }
    return arrowOk({ field, length, nullCount, validity, values: raw.subarray(0, needed) });
  }

  if (dt.kind === 'dictionary') {
    const dict = dictionaries.get(dt.id);
    if (dict === undefined) {
      return arrowErr('MISSING_DICTIONARY', `missing dictionary id=${dt.id} for column '${field.name}'`);
    }
    let idxValues: Int8Array | Int16Array | Int32Array | Uint8Array | Uint16Array | Uint32Array;
    const neededElemBytes =
      dt.indexType === 'int8' || dt.indexType === 'uint8'
        ? 1
        : dt.indexType === 'int16' || dt.indexType === 'uint16'
          ? 2
          : 4;
    if (raw.byteLength < length * neededElemBytes) {
      return arrowErr('BUFFER_OUT_OF_BOUNDS', `dictionary index buffer too short for '${field.name}'`);
    }
    switch (dt.indexType) {
      case 'int8':
        idxValues = alignedCopy(raw, 1, Int8Array, length);
        break;
      case 'int16':
        idxValues = alignedCopy(raw, 2, Int16Array, length);
        break;
      case 'int32':
        idxValues = alignedCopy(raw, 4, Int32Array, length);
        break;
      case 'uint8':
        idxValues = raw.subarray(0, length);
        break;
      case 'uint16':
        idxValues = alignedCopy(raw, 2, Uint16Array, length);
        break;
      case 'uint32':
        idxValues = alignedCopy(raw, 4, Uint32Array, length);
        break;
    }
    // Validate non-null dictionary indices are within bounds
    for (let r = 0; r < length; r += 1) {
      if (validity === null || getValidityBitKernel(validity, r) !== 0) {
        const idx = idxValues[r];
        if (idx < 0 || idx >= dict.length) {
          return arrowErr(
            'DICTIONARY_INDEX_OOB',
            `dictionary index ${idx} out of bounds [0..${dict.length}) on '${field.name}' row ${r}`,
          );
        }
      }
    }
    return arrowOk({ field, length, nullCount, validity, values: idxValues, dictionary: dict });
  }

  // Primitive numeric / timestamp types
  const elemBytes =
    dt.kind === 'int8' || dt.kind === 'uint8'
      ? 1
      : dt.kind === 'int16' || dt.kind === 'uint16'
        ? 2
        : dt.kind === 'int32' || dt.kind === 'uint32' || dt.kind === 'float32'
          ? 4
          : 8;
  if (raw.byteLength < length * elemBytes) {
    return arrowErr(
      'BUFFER_OUT_OF_BOUNDS',
      `primitive buffer too short for '${field.name}': ${raw.byteLength} < ${length * elemBytes}`,
    );
  }
  switch (dt.kind) {
    case 'int8':
      return arrowOk({ field, length, nullCount, validity, values: alignedCopy(raw, 1, Int8Array, length) });
    case 'uint8':
      return arrowOk({ field, length, nullCount, validity, values: raw.subarray(0, length) });
    case 'int16':
      return arrowOk({ field, length, nullCount, validity, values: alignedCopy(raw, 2, Int16Array, length) });
    case 'uint16':
      return arrowOk({ field, length, nullCount, validity, values: alignedCopy(raw, 2, Uint16Array, length) });
    case 'int32':
      return arrowOk({ field, length, nullCount, validity, values: alignedCopy(raw, 4, Int32Array, length) });
    case 'uint32':
      return arrowOk({ field, length, nullCount, validity, values: alignedCopy(raw, 4, Uint32Array, length) });
    case 'float32':
      return arrowOk({ field, length, nullCount, validity, values: alignedCopy(raw, 4, Float32Array, length) });
    case 'float64':
      return arrowOk({ field, length, nullCount, validity, values: alignedCopy(raw, 8, Float64Array, length) });
    case 'int64':
    case 'timestamp':
      return arrowOk({ field, length, nullCount, validity, values: alignedCopy(raw, 8, BigInt64Array, length) });
    case 'uint64':
      return arrowOk({ field, length, nullCount, validity, values: alignedCopy(raw, 8, BigUint64Array, length) });
  }
}

function readRecordBatchMetadata(
  fb: FlatBufferReader,
  rbTable: number,
): ArrowResult<{
  readonly numRows: number;
  readonly nodes: readonly { readonly length: number; readonly nullCount: number }[];
  readonly buffers: readonly { readonly offset: number; readonly length: number }[];
}> {
  // Check compression field (slot 3): refuse compressed batches cleanly
  const compTable = fb.getTable(rbTable, 3);
  if (compTable !== null) {
    return arrowErr(
      'UNSUPPORTED_COMPRESSION',
      'compressed Arrow IPC record batches are not supported on the zero-copy live lane',
    );
  }
  const numRows = Number(fb.getInt64(rbTable, 0, 0n));
  if (numRows < 0) {
    return arrowErr('INVALID_FLATBUFFER', `negative RecordBatch length ${numRows}`);
  }
  const nodesVec = fb.getVectorInfo(rbTable, 1);
  const buffersVec = fb.getVectorInfo(rbTable, 2);
  if (nodesVec === null || buffersVec === null) {
    return arrowErr('INVALID_FLATBUFFER', 'RecordBatch missing nodes or buffers vector');
  }
  if (nodesVec.dataPos + nodesVec.length * 16 > fb.len) {
    return arrowErr('INVALID_FLATBUFFER', 'RecordBatch nodes vector exceeds FlatBuffer bounds');
  }
  if (buffersVec.dataPos + buffersVec.length * 16 > fb.len) {
    return arrowErr('INVALID_FLATBUFFER', 'RecordBatch buffers vector exceeds FlatBuffer bounds');
  }
  const nodes: { readonly length: number; readonly nullCount: number }[] = [];
  for (let i = 0; i < nodesVec.length; i += 1) {
    const p = nodesVec.dataPos + i * 16;
    const len = Number(fb.dv.getBigInt64(p, true));
    const nulls = Number(fb.dv.getBigInt64(p + 8, true));
    if (len < 0 || nulls < 0 || nulls > len) {
      return arrowErr('INVALID_FLATBUFFER', `invalid FieldNode[${i}] length=${len} nullCount=${nulls}`);
    }
    nodes.push({ length: len, nullCount: nulls });
  }
  const buffers: { readonly offset: number; readonly length: number }[] = [];
  for (let i = 0; i < buffersVec.length; i += 1) {
    const p = buffersVec.dataPos + i * 16;
    const off = Number(fb.dv.getBigInt64(p, true));
    const len = Number(fb.dv.getBigInt64(p + 8, true));
    if (off < 0 || len < 0) {
      return arrowErr('INVALID_FLATBUFFER', `negative Buffer[${i}] offset=${off} length=${len}`);
    }
    buffers.push({ offset: off, length: len });
  }
  return arrowOk({ numRows, nodes, buffers });
}

function decodeDictionaryBatch(
  fb: FlatBufferReader,
  dictTable: number,
  body: Uint8Array,
  dictionaries: Map<number, DecodedDict>,
): ArrowResult<void> {
  const dictId = Number(fb.getInt64(dictTable, 0, 0n));
  const dataRbTable = fb.getTable(dictTable, 1);
  const isDelta = fb.getBool(dictTable, 2, false);
  if (dataRbTable === null) {
    return arrowErr('INVALID_FLATBUFFER', `DictionaryBatch id=${dictId} missing data RecordBatch`);
  }
  const metaRes = readRecordBatchMetadata(fb, dataRbTable);
  if (!metaRes.ok) return metaRes;
  const { numRows, nodes, buffers } = metaRes.value;
  if (nodes.length !== 1 || buffers.length !== 3) {
    return arrowErr(
      'INVALID_FLATBUFFER',
      `DictionaryBatch id=${dictId} expected 1 node & 3 Utf8 buffers, got ${nodes.length}/${buffers.length}`,
    );
  }
  const offRes = sliceBodyBuffer(body, buffers[1].offset, buffers[1].length);
  if (!offRes.ok) return offRes;
  const dataRes = sliceBodyBuffer(body, buffers[2].offset, buffers[2].length);
  if (!dataRes.ok) return dataRes;
  const offsets =
    numRows === 0 && offRes.value.byteLength < 4
      ? new Int32Array(1)
      : alignedCopy(offRes.value, 4, Int32Array, numRows + 1);
  const lastOff = offsets[numRows];
  if (lastOff < 0 || lastOff > dataRes.value.byteLength) {
    return arrowErr(
      'BUFFER_OUT_OF_BOUNDS',
      `DictionaryBatch id=${dictId} final offset ${lastOff} exceeds data ${dataRes.value.byteLength}`,
    );
  }
  if (isDelta) {
    const prev = dictionaries.get(dictId);
    if (prev !== undefined) {
      const mergedLen = prev.length + numRows;
      const mergedOffsets = new Int32Array(mergedLen + 1);
      mergedOffsets.set(prev.offsets, 0);
      const baseBytes = prev.offsets[prev.length];
      for (let i = 1; i <= numRows; i += 1) {
        mergedOffsets[prev.length + i] = baseBytes + offsets[i];
      }
      const mergedBytes = new Uint8Array(baseBytes + lastOff);
      mergedBytes.set(prev.dataBytes.subarray(0, baseBytes), 0);
      mergedBytes.set(dataRes.value.subarray(0, lastOff), baseBytes);
      dictionaries.set(dictId, { offsets: mergedOffsets, dataBytes: mergedBytes, length: mergedLen });
      return arrowOk(undefined);
    }
  }
  dictionaries.set(dictId, {
    offsets,
    dataBytes: dataRes.value.subarray(0, lastOff),
    length: numRows,
  });
  return arrowOk(undefined);
}

function decodeRecordBatch(
  schema: ArrowSchema,
  fb: FlatBufferReader,
  rbTable: number,
  body: Uint8Array,
  dictionaries: ReadonlyMap<number, DecodedDict>,
  includedColumns?: ReadonlySet<string>,
): ArrowResult<ArrowRecordBatch> {
  const metaRes = readRecordBatchMetadata(fb, rbTable);
  if (!metaRes.ok) return metaRes;
  const { numRows, nodes, buffers } = metaRes.value;
  if (nodes.length !== schema.fields.length) {
    return arrowErr(
      'ROW_COUNT_MISMATCH',
      `RecordBatch has ${nodes.length} FieldNodes, schema has ${schema.fields.length} fields`,
    );
  }

  const outFields: ArrowField[] = [];
  const outCols: ArrowColumnData[] = [];
  let bufCursor = 0;

  for (let i = 0; i < schema.fields.length; i += 1) {
    const field = schema.fields[i];
    const node = nodes[i];
    const neededBufs = bufferCountForType(field.type);
    if (bufCursor + neededBufs > buffers.length) {
      return arrowErr('BUFFER_OUT_OF_BOUNDS', `RecordBatch ran out of buffers at field '${field.name}'`);
    }
    if (node.length !== numRows) {
      return arrowErr(
        'ROW_COUNT_MISMATCH',
        `column '${field.name}' node length ${node.length} != batch numRows ${numRows}`,
      );
    }
    if (includedColumns === undefined || includedColumns.has(field.name)) {
      const colRes = decodeColumnBuffers(field, node.length, node.nullCount, body, buffers, bufCursor, dictionaries);
      if (!colRes.ok) return colRes;
      outFields.push(field);
      outCols.push(colRes.value);
    }
    bufCursor += neededBufs;
  }

  return arrowOk({
    schema: includedColumns === undefined ? schema : { fields: outFields },
    numRows,
    columns: outCols,
  });
}

function frameHeaderError(code: Int32, offset: number): ArrowIpcError {
  switch (code) {
    case IPC_ERR_TRUNCATED_HEADER:
      return { code: 'TRUNCATED_HEADER', message: `truncated IPC message header at offset ${offset}`, offset };
    case IPC_ERR_INVALID_CONTINUATION:
      return {
        code: 'INVALID_CONTINUATION',
        message: `missing 0xffffffff IPC continuation marker at offset ${offset}`,
        offset,
      };
    case IPC_ERR_NEGATIVE_META_LEN:
      return { code: 'INVALID_FLATBUFFER', message: `negative metadata length at offset ${offset}`, offset };
    case IPC_ERR_INVALID_ALIGNMENT:
      return { code: 'INVALID_ALIGNMENT', message: `metadata length not 8-byte aligned at offset ${offset}`, offset };
    case IPC_ERR_TRUNCATED_METADATA:
      return { code: 'TRUNCATED_METADATA', message: `truncated IPC metadata at offset ${offset}`, offset };
    default:
      return { code: 'INVALID_FLATBUFFER', message: `invalid IPC header (code=${code}) at offset ${offset}`, offset };
  }
}

/**
 * Decode an Arrow IPC Stream starting at `startOffset` (0 for streams, 8 when scanning an
 * incremental Arrow IPC File without a footer).
 *
 * Torn-tail safe: if a trailing message header, metadata, or body is cut short after a valid
 * `Schema` has been read, returns `ok: true` with all complete prior batches, `truncatedTail: true`,
 * `bytesConsumed` pointing to the exact end of the last complete message, and `tailError`.
 */
export function decodeArrowIpcStream(
  bytes: Uint8Array,
  options: ArrowDecodeOptions = {},
  startOffset = 0,
): ArrowResult<ArrowDecodeResult> {
  const dv = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let offset = startOffset | 0;
  let schema: ArrowSchema | null = null;
  const dictionaries = new Map<number, DecodedDict>();
  const batches: ArrowRecordBatch[] = [];

  while (offset < bytes.byteLength) {
    const hdrRes = validateIpcFrameHeaderKernel(dv, offset, bytes.byteLength | 0);
    if (hdrRes < 0) {
      const err = frameHeaderError(hdrRes, offset);
      if (schema !== null && (hdrRes === IPC_ERR_TRUNCATED_HEADER || hdrRes === IPC_ERR_TRUNCATED_METADATA)) {
        return arrowOk({
          format: 'stream',
          schema,
          batches,
          bytesConsumed: offset,
          truncatedTail: true,
          tailError: err,
        });
      }
      return { ok: false, error: err };
    }
    if (hdrRes === 0) {
      // Clean EOS marker (0xffffffff 0x00000000)
      offset += 8;
      break;
    }

    const metaStart = offset + 8;
    const metaEnd = metaStart + hdrRes;
    const fb = new FlatBufferReader(bytes.subarray(metaStart, metaEnd));
    const root = fb.rootTable();
    if (root === null) {
      return arrowErr('INVALID_FLATBUFFER', `corrupt Message FlatBuffer at offset ${offset}`, offset);
    }
    const headerType = fb.getUint8(root, 1, 0);
    const headerTable = fb.getTable(root, 2);
    const bodyLenBig = fb.getInt64(root, 3, 0n);
    if (bodyLenBig < 0n || bodyLenBig > BigInt(bytes.byteLength)) {
      if (schema !== null && bodyLenBig > BigInt(bytes.byteLength - metaEnd) && bodyLenBig < BigInt(1 << 30)) {
        return arrowOk({
          format: 'stream',
          schema,
          batches,
          bytesConsumed: offset,
          truncatedTail: true,
          tailError: {
            code: 'TRUNCATED_BODY',
            message: `truncated IPC message body at offset ${offset}: need ${bodyLenBig} bytes`,
            offset,
          },
        });
      }
      return arrowErr('INVALID_FLATBUFFER', `invalid Message bodyLength=${bodyLenBig} at offset ${offset}`, offset);
    }
    const bodyLen = Number(bodyLenBig);
    if ((bodyLen & 7) !== 0) {
      return arrowErr(
        'INVALID_ALIGNMENT',
        `Message bodyLength=${bodyLen} is not 8-byte aligned at offset ${offset}`,
        offset,
      );
    }
    if (metaEnd + bodyLen > bytes.byteLength) {
      if (schema !== null) {
        return arrowOk({
          format: 'stream',
          schema,
          batches,
          bytesConsumed: offset,
          truncatedTail: true,
          tailError: {
            code: 'TRUNCATED_BODY',
            message: `truncated IPC message body at offset ${offset}: have ${bytes.byteLength - metaEnd}, need ${bodyLen}`,
            offset,
          },
        });
      }
      return arrowErr('TRUNCATED_BODY', `truncated initial IPC message body at offset ${offset}`, offset);
    }
    if (headerTable === null) {
      return arrowErr(
        'INVALID_FLATBUFFER',
        `Message missing header table (type=${headerType}) at offset ${offset}`,
        offset,
      );
    }

    const body = bytes.subarray(metaEnd, metaEnd + bodyLen);
    if (headerType === MSG_HEADER_SCHEMA) {
      const schemaRes = decodeSchemaTable(fb, headerTable);
      if (!schemaRes.ok) return schemaRes;
      schema = schemaRes.value;
    } else if (headerType === MSG_HEADER_DICTIONARY_BATCH) {
      if (schema === null) {
        return arrowErr('INVALID_SCHEMA', `DictionaryBatch arrived before Schema at offset ${offset}`, offset);
      }
      const dictRes = decodeDictionaryBatch(fb, headerTable, body, dictionaries);
      if (!dictRes.ok) return dictRes;
    } else if (headerType === MSG_HEADER_RECORD_BATCH) {
      if (schema === null) {
        return arrowErr('INVALID_SCHEMA', `RecordBatch arrived before Schema at offset ${offset}`, offset);
      }
      const rbRes = decodeRecordBatch(schema, fb, headerTable, body, dictionaries, options.includedColumns);
      if (!rbRes.ok) return rbRes;
      batches.push(rbRes.value);
    } else {
      return arrowErr('UNSUPPORTED_TYPE', `unsupported MessageHeader type=${headerType} at offset ${offset}`, offset);
    }

    offset = metaEnd + bodyLen;
  }

  if (schema === null) {
    return arrowErr('INVALID_SCHEMA', 'Arrow IPC stream contained no Schema message', startOffset);
  }
  return arrowOk({
    format: 'stream',
    schema,
    batches,
    bytesConsumed: offset,
    truncatedTail: false,
  });
}

/**
 * Decode an Apache Arrow IPC File (`ARROW1` header + Footer + trailing `ARROW1`).
 */
export function decodeArrowIpcFile(
  bytes: Uint8Array,
  options: ArrowDecodeOptions = {},
): ArrowResult<ArrowDecodeResult> {
  const dv = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const footerSize = validateArrowFileMagicKernel(bytes, dv, bytes.byteLength | 0);
  if (footerSize < 0) {
    if (footerSize === IPC_ERR_TRUNCATED_HEADER) {
      return arrowErr('TRUNCATED_HEADER', `Arrow IPC file too short (${bytes.byteLength} bytes)`);
    }
    if (footerSize === IPC_ERR_INVALID_MAGIC) {
      return arrowErr('INVALID_MAGIC', 'missing leading ARROW1 magic');
    }
    if (footerSize === IPC_ERR_INVALID_FOOTER) {
      return arrowErr('INVALID_FOOTER', 'missing trailing ARROW1 magic or invalid footer size');
    }
    return arrowErr('INVALID_FOOTER', 'invalid Arrow IPC file header/footer');
  }

  const footerStart = bytes.byteLength - 10 - footerSize;
  const footerFb = new FlatBufferReader(bytes.subarray(footerStart, bytes.byteLength - 10));
  const footerRoot = footerFb.rootTable();
  if (footerRoot === null) {
    return arrowErr('INVALID_FOOTER', 'corrupt Arrow IPC Footer FlatBuffer');
  }
  const schemaTable = footerFb.getTable(footerRoot, 1);
  if (schemaTable === null) {
    return arrowErr('INVALID_FOOTER', 'Arrow IPC Footer missing Schema table');
  }
  const schemaRes = decodeSchemaTable(footerFb, schemaTable);
  if (!schemaRes.ok) return schemaRes;
  const schema = schemaRes.value;

  const readBlockList = (fieldIdx: number): ArrowResult<FileBlockEntry[]> => {
    const vec = footerFb.getVectorInfo(footerRoot, fieldIdx);
    if (vec === null) return arrowOk([]);
    if (vec.dataPos + vec.length * 24 > footerFb.len) {
      return arrowErr('INVALID_FOOTER', 'Footer Block vector exceeds FlatBuffer bounds');
    }
    const out: FileBlockEntry[] = [];
    for (let i = 0; i < vec.length; i += 1) {
      const p = vec.dataPos + i * 24;
      const off = Number(footerFb.dv.getBigInt64(p, true));
      const metaLen = footerFb.dv.getInt32(p + 8, true);
      const bodyLen = Number(footerFb.dv.getBigInt64(p + 16, true));
      if (off < 8 || metaLen < 8 || bodyLen < 0 || off + metaLen + bodyLen > footerStart) {
        return arrowErr(
          'BUFFER_OUT_OF_BOUNDS',
          `Footer Block[${i}] out of bounds (off=${off}, meta=${metaLen}, body=${bodyLen})`,
        );
      }
      out.push({ offset: off, metaDataLength: metaLen, bodyLength: bodyLen });
    }
    return arrowOk(out);
  };

  const dictBlocksRes = readBlockList(2);
  if (!dictBlocksRes.ok) return dictBlocksRes;
  const rbBlocksRes = readBlockList(3);
  if (!rbBlocksRes.ok) return rbBlocksRes;

  const dictionaries = new Map<number, DecodedDict>();
  const batches: ArrowRecordBatch[] = [];

  const parseBlockMessage = (
    block: FileBlockEntry,
  ): ArrowResult<{
    readonly fb: FlatBufferReader;
    readonly headerType: number;
    readonly headerTable: number;
    readonly body: Uint8Array;
  }> => {
    const off = block.offset;
    const cont = dv.getInt32(off, true);
    const metaOff = cont === -1 ? off + 8 : off + 4;
    const metaSize = cont === -1 ? dv.getInt32(off + 4, true) : cont;
    if (metaSize <= 0 || metaOff + metaSize > off + block.metaDataLength) {
      return arrowErr('INVALID_FLATBUFFER', `block metadata length ${metaSize} invalid at offset ${off}`, off);
    }
    const fb = new FlatBufferReader(bytes.subarray(metaOff, metaOff + metaSize));
    const root = fb.rootTable();
    if (root === null) {
      return arrowErr('INVALID_FLATBUFFER', `corrupt block Message FlatBuffer at offset ${off}`, off);
    }
    const headerType = fb.getUint8(root, 1, 0);
    const headerTable = fb.getTable(root, 2);
    if (headerTable === null) {
      return arrowErr('INVALID_FLATBUFFER', `block Message missing header table at offset ${off}`, off);
    }
    const bodyStart = off + block.metaDataLength;
    const body = bytes.subarray(bodyStart, bodyStart + block.bodyLength);
    return arrowOk({ fb, headerType, headerTable, body });
  };

  // Decode all dictionary blocks first
  for (let i = 0; i < dictBlocksRes.value.length; i += 1) {
    const parsed = parseBlockMessage(dictBlocksRes.value[i]);
    if (!parsed.ok) return parsed;
    if (parsed.value.headerType !== MSG_HEADER_DICTIONARY_BATCH) {
      return arrowErr('INVALID_FOOTER', `Footer dictionary block ${i} is not a DictionaryBatch`);
    }
    const dRes = decodeDictionaryBatch(parsed.value.fb, parsed.value.headerTable, parsed.value.body, dictionaries);
    if (!dRes.ok) return dRes;
  }

  // Decode all record batch blocks
  for (let i = 0; i < rbBlocksRes.value.length; i += 1) {
    const parsed = parseBlockMessage(rbBlocksRes.value[i]);
    if (!parsed.ok) return parsed;
    if (parsed.value.headerType !== MSG_HEADER_RECORD_BATCH) {
      return arrowErr('INVALID_FOOTER', `Footer recordBatch block ${i} is not a RecordBatch`);
    }
    const rbRes = decodeRecordBatch(
      schema,
      parsed.value.fb,
      parsed.value.headerTable,
      parsed.value.body,
      dictionaries,
      options.includedColumns,
    );
    if (!rbRes.ok) return rbRes;
    batches.push(rbRes.value);
  }

  return arrowOk({
    format: 'file',
    schema,
    batches,
    bytesConsumed: bytes.byteLength,
    truncatedTail: false,
  });
}

/**
 * Auto-detect Arrow IPC File vs Stream format (including crash-window recovery for an
 * incremental Arrow IPC File whose footer was truncated mid-append: falls back to stream
 * scanning from offset 8 after `"ARROW1\0\0"`).
 */
export function decodeArrowIpcAuto(
  bytes: Uint8Array,
  options: ArrowDecodeOptions = {},
): ArrowResult<ArrowDecodeResult> {
  if (
    bytes.byteLength >= 8 &&
    bytes[0] === 0x41 &&
    bytes[1] === 0x52 &&
    bytes[2] === 0x52 &&
    bytes[3] === 0x4f &&
    bytes[4] === 0x57 &&
    bytes[5] === 0x31
  ) {
    const fileRes = decodeArrowIpcFile(bytes, options);
    if (fileRes.ok) {
      return fileRes;
    }
    // Crash-window recovery (01v_incremental_arrow_files.md): valid ARROW1 header without
    // complete footer -> scan self-delimiting encapsulated messages from offset 8.
    const streamRes = decodeArrowIpcStream(bytes, options, 8);
    if (streamRes.ok) {
      return arrowOk({
        format: 'file',
        schema: streamRes.value.schema,
        batches: streamRes.value.batches,
        bytesConsumed: streamRes.value.bytesConsumed,
        truncatedTail: true,
        tailError: streamRes.value.tailError ?? fileRes.error,
      });
    }
    return fileRes;
  }
  return decodeArrowIpcStream(bytes, options, 0);
}

/**
 * Helper to count nulls in a validity bitmap (re-exported convenience wrapper).
 */
export function countValidityNulls(bitmap: Uint8Array, rowCount: number): number {
  return countNullsKernel(bitmap, rowCount | 0);
}
