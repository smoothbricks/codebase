// Zero-object slab-backed Arrow IPC v5 message & footer frame planner.
// Zero external runtime dependencies, zero `node:*` imports.

import { align8Kernel, bitmapByteLenKernel } from '../../kernels.js';
import {
  type ArrowRecordBatch,
  type ArrowSchema,
  buildFooterView,
  buildMessageView,
  buildRecordBatchTablePacked,
  buildSchemaTable,
  buildSingleDictionaryRecordBatchTable,
  FlatBufferBuilder,
  MSG_HEADER_DICTIONARY_BATCH,
  MSG_HEADER_RECORD_BATCH,
  MSG_HEADER_SCHEMA,
} from '../flatbuffers.js';

const EMPTY_BYTES = new Uint8Array(0);
export const EOS_MARKER = new Uint8Array([0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00]);
const SHARED_FB = new FlatBufferBuilder(4096);

let metaSlab = new Uint8Array(65536);
let metaCursor = 0;
let lastSchemaTailStart = 0;
let lastSchemaTailLen = 0;
let lastSchemaRootOff = 0;
let lastSchemaMinAlign = 1;

let frameCap = 64;
let frameMetaStarts: Int32Array = new Int32Array(frameCap);
let frameMetaLens: Int32Array = new Int32Array(frameCap);
let frameAlignedMetaLens: Int32Array = new Int32Array(frameCap);
let frameMetaDataLens: Int32Array = new Int32Array(frameCap);
let frameBodyLens: Float64Array = new Float64Array(frameCap);
let frameTotalLens: Float64Array = new Float64Array(frameCap);
let framePartStarts: Int32Array = new Int32Array(frameCap);
let framePartCounts: Int32Array = new Int32Array(frameCap);
let frameCount = 0;

const sharedBodyParts: Uint8Array[] = [];

let nodeScratchCap = 64;
let nodeLengths = new Float64Array(nodeScratchCap);
let nodeNullCounts = new Float64Array(nodeScratchCap);

let bufScratchCap = 192;
let bufOffsets = new Float64Array(bufScratchCap);
let bufLengths = new Float64Array(bufScratchCap);

let dictBlockCap = 32;
let dictBlockOffsets = new Float64Array(dictBlockCap);
let dictBlockMetaLens = new Int32Array(dictBlockCap);
let dictBlockBodyLens = new Float64Array(dictBlockCap);
let dictBlockCount = 0;

let rbBlockCap = 32;
let rbBlockOffsets = new Float64Array(rbBlockCap);
let rbBlockMetaLens = new Int32Array(rbBlockCap);
let rbBlockBodyLens = new Float64Array(rbBlockCap);
let rbBlockCount = 0;

function appendMetaView(view: Uint8Array): number {
  const len = view.byteLength;
  if (metaCursor + len > metaSlab.byteLength) {
    let nextCap = metaSlab.byteLength * 2;
    while (nextCap < metaCursor + len) nextCap *= 2;
    const grown = new Uint8Array(nextCap);
    grown.set(metaSlab.subarray(0, metaCursor), 0);
    metaSlab = grown;
  }
  const start = metaCursor;
  metaSlab.set(view, start);
  metaCursor = start + len;
  return start;
}

function recordPlannedFrame(metaView: Uint8Array, partStart: number, partCount: number, bodyLength: number): number {
  if (frameCount >= frameCap) {
    const nextCap = frameCap * 2;
    const growI32 = (src: Int32Array): Int32Array => {
      const dst = new Int32Array(nextCap);
      dst.set(src);
      return dst;
    };
    const growF64 = (src: Float64Array): Float64Array => {
      const dst = new Float64Array(nextCap);
      dst.set(src);
      return dst;
    };
    frameMetaStarts = growI32(frameMetaStarts);
    frameMetaLens = growI32(frameMetaLens);
    frameAlignedMetaLens = growI32(frameAlignedMetaLens);
    frameMetaDataLens = growI32(frameMetaDataLens);
    frameBodyLens = growF64(frameBodyLens);
    frameTotalLens = growF64(frameTotalLens);
    framePartStarts = growI32(framePartStarts);
    framePartCounts = growI32(framePartCounts);
    frameCap = nextCap;
  }
  const metaLen = metaView.byteLength;
  const metaStart = appendMetaView(metaView);
  const alignedMetaLen = align8Kernel(metaLen | 0);
  const metaDataLength = (8 + alignedMetaLen) | 0;
  const totalLength = metaDataLength + bodyLength;
  const idx = frameCount;
  frameMetaStarts[idx] = metaStart;
  frameMetaLens[idx] = metaLen;
  frameAlignedMetaLens[idx] = alignedMetaLen;
  frameMetaDataLens[idx] = metaDataLength;
  frameBodyLens[idx] = bodyLength;
  frameTotalLens[idx] = totalLength;
  framePartStarts[idx] = partStart;
  framePartCounts[idx] = partCount;
  frameCount = idx + 1;
  return idx;
}

export function resetEncodePlanArena(): void {
  metaCursor = 0;
  lastSchemaTailStart = 0;
  lastSchemaTailLen = 0;
  lastSchemaRootOff = 0;
  lastSchemaMinAlign = 1;
  frameCount = 0;
  dictBlockCount = 0;
  rbBlockCount = 0;
  sharedBodyParts.length = 0;
}

export function frameTotalLengthAt(frameIdx: number): number {
  return frameTotalLens[frameIdx] ?? 0;
}

export function recordDictFileBlock(fileOffset: number, frameIdx: number): void {
  if (dictBlockCount >= dictBlockCap) {
    const nextCap = dictBlockCap * 2;
    const nextOff = new Float64Array(nextCap);
    nextOff.set(dictBlockOffsets);
    dictBlockOffsets = nextOff;
    const nextMeta = new Int32Array(nextCap);
    nextMeta.set(dictBlockMetaLens);
    dictBlockMetaLens = nextMeta;
    const nextBody = new Float64Array(nextCap);
    nextBody.set(dictBlockBodyLens);
    dictBlockBodyLens = nextBody;
    dictBlockCap = nextCap;
  }
  dictBlockOffsets[dictBlockCount] = fileOffset;
  dictBlockMetaLens[dictBlockCount] = frameMetaDataLens[frameIdx] ?? 0;
  dictBlockBodyLens[dictBlockCount] = frameBodyLens[frameIdx] ?? 0;
  dictBlockCount += 1;
}

export function recordRbFileBlock(fileOffset: number, frameIdx: number): void {
  if (rbBlockCount >= rbBlockCap) {
    const nextCap = rbBlockCap * 2;
    const nextOff = new Float64Array(nextCap);
    nextOff.set(rbBlockOffsets);
    rbBlockOffsets = nextOff;
    const nextMeta = new Int32Array(nextCap);
    nextMeta.set(rbBlockMetaLens);
    rbBlockMetaLens = nextMeta;
    const nextBody = new Float64Array(nextCap);
    nextBody.set(rbBlockBodyLens);
    rbBlockBodyLens = nextBody;
    rbBlockCap = nextCap;
  }
  rbBlockOffsets[rbBlockCount] = fileOffset;
  rbBlockMetaLens[rbBlockCount] = frameMetaDataLens[frameIdx] ?? 0;
  rbBlockBodyLens[rbBlockCount] = frameBodyLens[frameIdx] ?? 0;
  rbBlockCount += 1;
}

/**
 * Encode only the encapsulated Arrow IPC Schema message (useful for byte-identical schema stability checks).
 */
export function encodeSchemaIpcMessage(schema: ArrowSchema): Uint8Array {
  SHARED_FB.reset();
  const schemaOff = buildSchemaTable(SHARED_FB, schema);
  const metaView = buildMessageView(MSG_HEADER_SCHEMA, schemaOff, SHARED_FB, 0);
  const alignedMetaLen = align8Kernel(metaView.byteLength | 0);
  const out = new Uint8Array(8 + alignedMetaLen);
  const dv = new DataView(out.buffer);
  dv.setUint32(0, 0xffffffff, true);
  dv.setInt32(4, alignedMetaLen, true);
  out.set(metaView, 8);
  return out;
}

export function planSchemaFrame(schema: ArrowSchema, saveForFooter = false): number {
  SHARED_FB.reset();
  const schemaOff = buildSchemaTable(SHARED_FB, schema);
  if (saveForFooter) {
    const tail = SHARED_FB.tailView();
    lastSchemaTailLen = tail.byteLength;
    lastSchemaTailStart = appendMetaView(tail);
    lastSchemaRootOff = schemaOff;
    lastSchemaMinAlign = SHARED_FB.currentMinAlign();
  }
  const metaView = buildMessageView(MSG_HEADER_SCHEMA, schemaOff, SHARED_FB, 0);
  return recordPlannedFrame(metaView, sharedBodyParts.length, 0, 0);
}

export function planDictionaryBatchFrame(
  dictId: number,
  length: number,
  offsets: Int32Array,
  dataBytes: Uint8Array,
  isDelta = false,
): number {
  const offsetsByteLen = (length + 1) * 4;
  const offsetsBytes = new Uint8Array(offsets.buffer, offsets.byteOffset, offsetsByteLen);
  const offAligned = align8Kernel(offsetsByteLen | 0);
  const dataByteLen = dataBytes.byteLength;
  const bodyLength = offAligned + align8Kernel(dataByteLen | 0);

  const partStart = sharedBodyParts.length;
  let partCount = 0;
  if (offsetsByteLen > 0) {
    sharedBodyParts.push(offsetsBytes);
    partCount += 1;
  }
  if (dataByteLen > 0) {
    sharedBodyParts.push(dataBytes);
    partCount += 1;
  }

  SHARED_FB.reset();
  const rbOff = buildSingleDictionaryRecordBatchTable(SHARED_FB, length, offsetsByteLen, offAligned, dataByteLen);
  SHARED_FB.startObject(3);
  if (dictId >= 0) {
    SHARED_FB.addFieldSafeUint64(0, dictId, 0);
  } else {
    SHARED_FB.addFieldInt64(0, BigInt(dictId), 0n);
  }
  SHARED_FB.addFieldOffset(1, rbOff);
  SHARED_FB.addFieldBool(2, isDelta, false);
  const dictBatchOff = SHARED_FB.endObject();
  const metaView = buildMessageView(MSG_HEADER_DICTIONARY_BATCH, dictBatchOff, SHARED_FB, bodyLength);
  return recordPlannedFrame(metaView, partStart, partCount, bodyLength);
}

function ensureRecordBatchScratch(colCount: number): void {
  if (nodeScratchCap < colCount) {
    while (nodeScratchCap < colCount) nodeScratchCap *= 2;
    nodeLengths = new Float64Array(nodeScratchCap);
    nodeNullCounts = new Float64Array(nodeScratchCap);
  }
  const maxBufs = colCount * 3 + 4;
  if (bufScratchCap < maxBufs) {
    while (bufScratchCap < maxBufs) bufScratchCap *= 2;
    bufOffsets = new Float64Array(bufScratchCap);
    bufLengths = new Float64Array(bufScratchCap);
  }
}

export function planRecordBatchFrame(batch: ArrowRecordBatch): number {
  const columns = batch.columns;
  const colCount = columns.length;
  ensureRecordBatchScratch(colCount);

  const partStart = sharedBodyParts.length;
  let partCount = 0;
  let nodeCount = 0;
  let bufCount = 0;
  let cursor = 0;

  for (let i = 0; i < colCount; i += 1) {
    const col = columns[i];
    if (col === undefined) continue;
    const colLen = col.length;
    const colNulls = col.nullCount;
    nodeLengths[nodeCount] = colLen;
    nodeNullCounts[nodeCount] = colNulls;
    nodeCount += 1;

    if (colNulls > 0 && col.validity !== null) {
      const bmpLen = bitmapByteLenKernel(colLen | 0);
      const valBytes = col.validity.byteLength === bmpLen ? col.validity : col.validity.subarray(0, bmpLen);
      const bl = valBytes.byteLength;
      bufOffsets[bufCount] = cursor;
      bufLengths[bufCount] = bl;
      bufCount += 1;
      if (bl > 0) {
        sharedBodyParts.push(valBytes);
        partCount += 1;
        cursor += align8Kernel(bl | 0);
      }
    } else {
      bufOffsets[bufCount] = cursor;
      bufLengths[bufCount] = 0;
      bufCount += 1;
    }

    const kind = col.field.type.kind;
    if (kind === 'utf8' || kind === 'binary') {
      const offArr = col.offsets ?? new Int32Array(colLen + 1);
      const offByteLen = (colLen + 1) * 4;
      const offBytes = new Uint8Array(offArr.buffer, offArr.byteOffset, offByteLen);
      bufOffsets[bufCount] = cursor;
      bufLengths[bufCount] = offByteLen;
      bufCount += 1;
      if (offByteLen > 0) {
        sharedBodyParts.push(offBytes);
        partCount += 1;
        cursor += align8Kernel(offByteLen | 0);
      }

      const dataBytes = col.dataBytes ?? EMPTY_BYTES;
      const dataLen = dataBytes.byteLength;
      bufOffsets[bufCount] = cursor;
      bufLengths[bufCount] = dataLen;
      bufCount += 1;
      if (dataLen > 0) {
        sharedBodyParts.push(dataBytes);
        partCount += 1;
        cursor += align8Kernel(dataLen | 0);
      }
    } else if (kind === 'large_utf8') {
      const offArr = col.largeOffsets ?? new BigInt64Array(colLen + 1);
      const offByteLen = (colLen + 1) * 8;
      const offBytes = new Uint8Array(offArr.buffer, offArr.byteOffset, offByteLen);
      bufOffsets[bufCount] = cursor;
      bufLengths[bufCount] = offByteLen;
      bufCount += 1;
      if (offByteLen > 0) {
        sharedBodyParts.push(offBytes);
        partCount += 1;
        cursor += align8Kernel(offByteLen | 0);
      }

      const dataBytes = col.dataBytes ?? EMPTY_BYTES;
      const dataLen = dataBytes.byteLength;
      bufOffsets[bufCount] = cursor;
      bufLengths[bufCount] = dataLen;
      bufCount += 1;
      if (dataLen > 0) {
        sharedBodyParts.push(dataBytes);
        partCount += 1;
        cursor += align8Kernel(dataLen | 0);
      }
    } else if (kind === 'fixed_size_binary') {
      const needBytes = colLen * col.field.type.byteWidth;
      const raw = col.dataBytes ?? new Uint8Array(needBytes);
      const data = raw.byteLength === needBytes ? raw : raw.subarray(0, needBytes);
      const bl = data.byteLength;
      bufOffsets[bufCount] = cursor;
      bufLengths[bufCount] = bl;
      bufCount += 1;
      if (bl > 0) {
        sharedBodyParts.push(data);
        partCount += 1;
        cursor += align8Kernel(bl | 0);
      }
    } else if (kind === 'bool') {
      const bmpLen = bitmapByteLenKernel(colLen | 0);
      const vals =
        col.values instanceof Uint8Array
          ? col.values.byteLength === bmpLen
            ? col.values
            : col.values.subarray(0, bmpLen)
          : new Uint8Array(bmpLen);
      const bl = vals.byteLength;
      bufOffsets[bufCount] = cursor;
      bufLengths[bufCount] = bl;
      bufCount += 1;
      if (bl > 0) {
        sharedBodyParts.push(vals);
        partCount += 1;
        cursor += align8Kernel(bl | 0);
      }
    } else {
      const vals = col.values;
      if (vals === undefined) {
        bufOffsets[bufCount] = cursor;
        bufLengths[bufCount] = 0;
        bufCount += 1;
      } else {
        const bl = colLen * vals.BYTES_PER_ELEMENT;
        bufOffsets[bufCount] = cursor;
        bufLengths[bufCount] = bl;
        bufCount += 1;
        if (bl > 0) {
          sharedBodyParts.push(new Uint8Array(vals.buffer, vals.byteOffset, bl));
          partCount += 1;
          cursor += align8Kernel(bl | 0);
        }
      }
    }
  }

  SHARED_FB.reset();
  const rbOff = buildRecordBatchTablePacked(
    SHARED_FB,
    batch.numRows,
    nodeCount,
    nodeLengths,
    nodeNullCounts,
    bufCount,
    bufOffsets,
    bufLengths,
  );
  const metaView = buildMessageView(MSG_HEADER_RECORD_BATCH, rbOff, SHARED_FB, cursor);
  return recordPlannedFrame(metaView, partStart, partCount, cursor);
}

export function buildPlannedFileFooterView(schema: ArrowSchema): Uint8Array {
  return buildFooterView(
    schema,
    lastSchemaTailLen > 0 ? metaSlab : undefined,
    lastSchemaTailStart,
    lastSchemaTailLen,
    lastSchemaRootOff,
    lastSchemaMinAlign,
    dictBlockCount,
    dictBlockOffsets,
    dictBlockMetaLens,
    dictBlockBodyLens,
    rbBlockCount,
    rbBlockOffsets,
    rbBlockMetaLens,
    rbBlockBodyLens,
    SHARED_FB,
  );
}

export function writePlannedFrames(out: Uint8Array, dv: DataView, startPos: number): number {
  let pos = startPos;
  for (let i = 0; i < frameCount; i += 1) {
    const alignedMetaLen = frameAlignedMetaLens[i] ?? 0;
    const metaStart = frameMetaStarts[i] ?? 0;
    const metaLen = frameMetaLens[i] ?? 0;
    const metaDataLen = frameMetaDataLens[i] ?? 0;
    const totalLen = frameTotalLens[i] ?? 0;
    dv.setUint32(pos, 0xffffffff, true);
    dv.setInt32(pos + 4, alignedMetaLen, true);
    out.set(metaSlab.subarray(metaStart, metaStart + metaLen), pos + 8);

    let bodyPos = pos + metaDataLen;
    const pStart = framePartStarts[i] ?? 0;
    const pEnd = pStart + (framePartCounts[i] ?? 0);
    for (let p = pStart; p < pEnd; p += 1) {
      const part = sharedBodyParts[p];
      if (part !== undefined && part.byteLength > 0) {
        out.set(part, bodyPos);
        bodyPos += align8Kernel(part.byteLength | 0);
      }
    }
    pos += totalLen;
  }
  return pos;
}
