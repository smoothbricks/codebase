// Minimal zero-dependency bottom-up FlatBufferBuilder and zero-allocation window-rebindable FlatBufferReader.
// Zero `node:*` imports.

import type { Ascii, Aspect, Int32, Utf8 } from '@smoothbricks/aspects';
import { decodeUtf8Range, UTF8_ENCODER } from './model.js';

const EMPTY_U8 = new Uint8Array(0);
const EMPTY_DV = new DataView(EMPTY_U8.buffer);
const TWO_POW_32 = 4_294_967_296;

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

  /** Write a non-negative safe IEEE-754 integer as little-endian int64 without allocating a `BigInt`. */
  writeSafeUint64(v: number): void {
    this.space -= 8;
    if (v <= 0xffff_ffff) {
      this.dv.setUint32(this.space, v >>> 0, true);
      this.dv.setInt32(this.space + 4, 0, true);
      return;
    }
    this.dv.setUint32(this.space, v >>> 0, true);
    this.dv.setInt32(this.space + 4, Math.floor(v / TWO_POW_32) | 0, true);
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

  addSafeUint64(v: number): void {
    this.prep(8, 0);
    this.writeSafeUint64(v);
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
    this.addInt8(0);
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

  createEmptyOffsetVector(): number {
    this.startVector(4, 0, 4);
    return this.endVector();
  }

  createOffsetVectorCount(offsets: Int32Array, count: number): number {
    this.startVector(4, count, 4);
    for (let i = count - 1; i >= 0; i -= 1) {
      this.addOffset(offsets[i] ?? 0);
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

  addFieldSafeUint64(fieldIdx: number, v: number, defaultVal: number): void {
    if (v !== defaultVal) {
      this.addSafeUint64(v);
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
    this.addInt32(0);
    const vtableLoc = this.offset();
    let trimmed = this.vtableLen;
    while (trimmed > 0 && (this.vtable[trimmed - 1] ?? 0) === 0) {
      trimmed -= 1;
    }
    for (let i = trimmed - 1; i >= 0; i -= 1) {
      const slotOff = this.vtable[i] ?? 0;
      const rel = slotOff !== 0 ? vtableLoc - slotOff : 0;
      this.addInt16(rel);
    }
    this.addInt16(vtableLoc - this.objectStart);
    this.addInt16((trimmed + 2) * 2);

    const vtableOff = this.offset();
    const tableBytePos = this.buf.length - vtableLoc;
    this.dv.setInt32(tableBytePos, vtableOff - vtableLoc, true);
    return vtableLoc;
  }

  currentMinAlign(): number {
    return this.minAlign;
  }

  tailView(): Uint8Array {
    return this.buf.subarray(this.space);
  }

  restoreTail(bytes: Uint8Array, start: number, len: number, savedMinAlign: number): number {
    this.reset();
    while (this.buf.length < len) {
      this.grow();
    }
    this.space = this.buf.length - len;
    for (let i = 0; i < len; i += 1) {
      this.buf[this.space + i] = bytes[start + i] ?? 0;
    }
    this.minAlign = savedMinAlign;
    return len;
  }

  finishView(rootTable: number): Uint8Array {
    this.prep(this.minAlign, 4);
    this.addOffset(rootTable);
    return this.buf.subarray(this.space);
  }
}

export class FlatBufferReader {
  buf: Uint8Array;
  dv: DataView;
  baseOffset: number;
  len: number;

  constructor(buf?: Uint8Array) {
    if (buf !== undefined) {
      this.buf = buf;
      this.dv = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
      this.baseOffset = 0;
      this.len = buf.byteLength;
    } else {
      this.buf = EMPTY_U8;
      this.dv = EMPTY_DV;
      this.baseOffset = 0;
      this.len = 0;
    }
  }

  /** Rebind reader to a slice `[baseOffset .. baseOffset + len)` of an existing `Uint8Array` + `DataView` with zero allocations. */
  resetWindow(buf: Uint8Array, dv: DataView, baseOffset: number, len: number): void {
    this.buf = buf;
    this.dv = dv;
    this.baseOffset = baseOffset;
    this.len = len;
  }

  rootTable(): number | null {
    if (this.len < 4) {
      return null;
    }
    const root = this.dv.getUint32(this.baseOffset, true);
    if (root + 4 > this.len) {
      return null;
    }
    return root;
  }

  fieldPos(tablePos: number, fieldIdx: number): number | null {
    if (tablePos < 0 || tablePos + 4 > this.len) {
      return null;
    }
    const base = this.baseOffset;
    const soff = this.dv.getInt32(base + tablePos, true);
    const vtablePos = tablePos - soff;
    if (vtablePos < 0 || vtablePos + 4 > this.len) {
      return null;
    }
    const vtableSize = this.dv.getUint16(base + vtablePos, true);
    const slotOff = 4 + fieldIdx * 2;
    if (slotOff + 2 > vtableSize || vtablePos + slotOff + 2 > this.len) {
      return null;
    }
    const rel = this.dv.getUint16(base + vtablePos + slotOff, true);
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
    return this.buf[this.baseOffset + p] ?? def;
  }

  getBool(tablePos: number, fieldIdx: number, def = false): boolean {
    return this.getUint8(tablePos, fieldIdx, def ? 1 : 0) !== 0;
  }

  getInt16(tablePos: number, fieldIdx: number, def = 0): number {
    const p = this.fieldPos(tablePos, fieldIdx);
    if (p === null || p + 2 > this.len) {
      return def;
    }
    return this.dv.getInt16(this.baseOffset + p, true);
  }

  getInt32(tablePos: number, fieldIdx: number, def = 0): number {
    const p = this.fieldPos(tablePos, fieldIdx);
    if (p === null || p + 4 > this.len) {
      return def;
    }
    return this.dv.getInt32(this.baseOffset + p, true);
  }

  readInt32At(pos: number): number {
    return this.dv.getInt32(this.baseOffset + pos, true);
  }

  /** Read signed little-endian int64 at relative FlatBuffer `pos` as IEEE-754 number without allocating a `BigInt`. */
  readSafeInt64At(pos: number): number {
    const abs = this.baseOffset + pos;
    const hi = this.dv.getInt32(abs + 4, true);
    const lo = this.dv.getUint32(abs, true);
    return hi === 0 ? lo : hi * TWO_POW_32 + lo;
  }

  getSafeInt64(tablePos: number, fieldIdx: number, def = 0): number {
    const p = this.fieldPos(tablePos, fieldIdx);
    if (p === null || p + 8 > this.len) {
      return def;
    }
    return this.readSafeInt64At(p);
  }

  getInt64(tablePos: number, fieldIdx: number, def = 0n): bigint {
    const p = this.fieldPos(tablePos, fieldIdx);
    if (p === null || p + 8 > this.len) {
      return def;
    }
    return this.dv.getBigInt64(this.baseOffset + p, true);
  }

  getTable(tablePos: number, fieldIdx: number): number | null {
    const p = this.fieldPos(tablePos, fieldIdx);
    if (p === null || p + 4 > this.len) {
      return null;
    }
    const rel = this.dv.getUint32(this.baseOffset + p, true);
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
    const base = this.baseOffset;
    const rel = this.dv.getUint32(base + p, true);
    const strPos = p + rel;
    if (strPos < 0 || strPos + 4 > this.len) {
      return null;
    }
    const byteLen = this.dv.getUint32(base + strPos, true);
    if (strPos + 4 + byteLen > this.len) {
      return null;
    }
    const start = base + strPos + 4;
    return decodeUtf8Range(this.buf, start, start + byteLen);
  }

  getVectorDataPos(tablePos: number, fieldIdx: number): number {
    const p = this.fieldPos(tablePos, fieldIdx);
    if (p === null || p + 4 > this.len) {
      return -1;
    }
    const rel = this.dv.getUint32(this.baseOffset + p, true);
    const vecPos = p + rel;
    if (vecPos < 0 || vecPos + 4 > this.len) {
      return -1;
    }
    return vecPos;
  }

  readUint32At(pos: number): number {
    return this.dv.getUint32(this.baseOffset + pos, true);
  }

  getVectorInfo(tablePos: number, fieldIdx: number): { readonly dataPos: number; readonly length: number } | null {
    const vecPos = this.getVectorDataPos(tablePos, fieldIdx);
    if (vecPos < 0) {
      return null;
    }
    const length = this.dv.getUint32(this.baseOffset + vecPos, true);
    return { dataPos: vecPos + 4, length };
  }

  getTableAtVector(dataPos: number, index: number): number | null {
    const elemPos = dataPos + index * 4;
    if (elemPos < 0 || elemPos + 4 > this.len) {
      return null;
    }
    const rel = this.dv.getUint32(this.baseOffset + elemPos, true);
    const target = elemPos + rel;
    if (target < 0 || target + 4 > this.len) {
      return null;
    }
    return target;
  }
}
