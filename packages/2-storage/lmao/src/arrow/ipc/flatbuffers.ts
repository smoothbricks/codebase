import type { Ascii, Aspect, Int32, Utf8 } from '@smoothbricks/aspects';
// Arrow IPC v5 data model, column value accessors, and minimal zero-dependency FlatBuffers codec.
import { getValidityBitKernel } from '../kernels.js';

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

export function arrowOk<T>(value: T): ArrowResult<T> {
  return { ok: true, value };
}

export function arrowErr<T>(code: ArrowIpcErrorCode, message: string, offset?: number): ArrowResult<T> {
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

export const METADATA_VERSION_V5 = 4;

// MessageHeader union tags
export const MSG_HEADER_SCHEMA = 1;
export const MSG_HEADER_DICTIONARY_BATCH = 2;
export const MSG_HEADER_RECORD_BATCH = 3;

// Schema.fbs Type union tags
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

// Precision enum
export const FB_PRECISION_SINGLE = 1;
export const FB_PRECISION_DOUBLE = 2;

// TimeUnit enum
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

/**
 * Pack 7-bit ASCII code units into `dst[dstOff .. dstOff + len)`, narrowing `text` to `Aspect<string, Ascii | Utf8>`.
 *
 * @establish Ascii, Utf8
 */
function tryWriteAsciiBytes(
  text: string,
  len: Int32,
  dst: Uint8Array,
  dstOff: Int32,
): text is Aspect<string, Ascii | Utf8> {
  for (let i = 0; i < len; i = (i + 1) | 0) {
    const c = text.charCodeAt(i) | 0;
    if (c >= 0x80) {
      return false;
    }
    dst[(dstOff + i) | 0] = c;
  }
  return true;
}

export class FlatBufferBuilder {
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

  reset(): void {
    this.space = this.buf.length;
    this.minAlign = 1;
    this.vtableLen = 0;
    this.objectStart = 0;
    this.vectorNumElems = 0;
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
    if (bytes <= 0) return;
    this.space -= bytes;
    this.buf.fill(0, this.space, this.space + bytes);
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
    const n = s.length | 0;
    const savedSpace = this.space;
    const savedMinAlign = this.minAlign;
    this.addInt8(0); // NUL terminator
    this.startVector(1, n, 1);
    const dstOff = (this.space - n) | 0;
    if (tryWriteAsciiBytes(s, n, this.buf, dstOff)) {
      this.space = dstOff;
      return this.endVector();
    }
    this.space = savedSpace;
    this.minAlign = savedMinAlign;
    const encoded = UTF8_ENCODER.encode(s);
    this.addInt8(0);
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
    this.vtable.fill(0, 0, numFields);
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

export class FlatBufferReader {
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

export function buildSchemaTable(fb: FlatBufferBuilder, schema: ArrowSchema): number {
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

export interface EncodedBufferDesc {
  readonly offset: number;
  readonly length: number;
}

export interface EncodedFieldNode {
  readonly length: number;
  readonly nullCount: number;
}

export function buildRecordBatchTable(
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

export function buildMessageBytes(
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

export interface FileBlockEntry {
  readonly offset: number;
  readonly metaDataLength: number;
  readonly bodyLength: number;
}

export function buildFooterBytes(
  schema: ArrowSchema,
  dictionaries: readonly FileBlockEntry[],
  recordBatches: readonly FileBlockEntry[],
  sharedFb?: FlatBufferBuilder,
): Uint8Array {
  const fb = sharedFb ?? new FlatBufferBuilder(512);
  if (sharedFb !== undefined) fb.reset();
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
