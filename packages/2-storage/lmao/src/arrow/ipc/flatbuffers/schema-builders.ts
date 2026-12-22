// FlatBuffers Arrow Schema, RecordBatch, Message, and File Footer encoders (BigInt-free, zero-object struct vectors).
// Zero `node:*` imports.

import type { FlatBufferBuilder } from './codec.js';
import {
  type ArrowDataType,
  type ArrowIntIndexKind,
  type ArrowSchema,
  FB_PRECISION_DOUBLE,
  FB_PRECISION_SINGLE,
  FB_TIME_UNIT_MICROSECOND,
  FB_TIME_UNIT_MILLISECOND,
  FB_TIME_UNIT_NANOSECOND,
  FB_TIME_UNIT_SECOND,
  FB_TYPE_BINARY,
  FB_TYPE_BOOL,
  FB_TYPE_FIXED_SIZE_BINARY,
  FB_TYPE_FLOATING_POINT,
  FB_TYPE_INT,
  FB_TYPE_LARGE_UTF8,
  FB_TYPE_TIMESTAMP,
  FB_TYPE_UTF8,
  METADATA_VERSION_V5,
} from './model.js';

let schemaFieldOffsetsScratch = new Int32Array(64);

function buildIntTable(fb: FlatBufferBuilder, bitWidth: number, isSigned: boolean): number {
  fb.startObject(2);
  fb.addFieldInt32(0, bitWidth, 0);
  fb.addFieldBool(1, isSigned, false);
  return fb.endObject();
}

function buildIndexIntTable(fb: FlatBufferBuilder, kind: ArrowIntIndexKind): number {
  switch (kind) {
    case 'int8':
      return buildIntTable(fb, 8, true);
    case 'int16':
      return buildIntTable(fb, 16, true);
    case 'int32':
      return buildIntTable(fb, 32, true);
    case 'uint8':
      return buildIntTable(fb, 8, false);
    case 'uint16':
      return buildIntTable(fb, 16, false);
    case 'uint32':
      return buildIntTable(fb, 32, false);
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
      const idxIntOff = buildIndexIntTable(fb, dt.indexType);
      fb.startObject(4);
      if (dt.id >= 0) {
        fb.addFieldSafeUint64(0, dt.id, 0);
      } else {
        fb.addFieldInt64(0, BigInt(dt.id), 0n);
      }
      fb.addFieldOffset(1, idxIntOff);
      fb.addFieldBool(2, false, false);
      fb.addFieldInt16(3, 0, 0);
      const dictOff = fb.endObject();
      return { typeTag: FB_TYPE_UTF8, typeOff: valUtf8Off, dictOff };
    }
  }
}

export function buildSchemaTable(fb: FlatBufferBuilder, schema: ArrowSchema): number {
  const fields = schema.fields;
  const fieldCount = fields.length;
  if (schemaFieldOffsetsScratch.length < fieldCount) {
    schemaFieldOffsetsScratch = new Int32Array(Math.max(fieldCount, schemaFieldOffsetsScratch.length * 2));
  }
  const scratch = schemaFieldOffsetsScratch;
  let written = 0;
  for (let i = 0; i < fieldCount; i += 1) {
    const f = fields[i];
    if (f === undefined) continue;
    const nameOff = fb.createString(f.name);
    const { typeTag, typeOff, dictOff } = buildArrowDataType(fb, f.type);
    const childrenOff = fb.createEmptyOffsetVector();
    fb.startObject(7);
    fb.addFieldOffset(0, nameOff);
    fb.addFieldBool(1, f.nullable, false);
    fb.addFieldInt8(2, typeTag, 0);
    fb.addFieldOffset(3, typeOff);
    fb.addFieldOffset(4, dictOff);
    fb.addFieldOffset(5, childrenOff);
    scratch[written] = fb.endObject();
    written += 1;
  }
  const fieldsVecOff = fb.createOffsetVectorCount(scratch, written);
  fb.startObject(4);
  fb.addFieldInt16(0, 0, 0);
  fb.addFieldOffset(1, fieldsVecOff);
  return fb.endObject();
}

export function buildSingleDictionaryRecordBatchTable(
  fb: FlatBufferBuilder,
  length: number,
  offsetsByteLen: number,
  offAligned: number,
  dataByteLen: number,
): number {
  fb.startVector(16, 1, 8);
  fb.prep(8, 16);
  fb.writeSafeUint64(0);
  fb.writeSafeUint64(length);
  const nodesOff = fb.endVector();

  fb.startVector(16, 3, 8);
  fb.prep(8, 16);
  fb.writeSafeUint64(dataByteLen);
  fb.writeSafeUint64(offAligned);
  fb.prep(8, 16);
  fb.writeSafeUint64(offsetsByteLen);
  fb.writeSafeUint64(0);
  fb.prep(8, 16);
  fb.writeSafeUint64(0);
  fb.writeSafeUint64(0);
  const buffersOff = fb.endVector();

  fb.startObject(5);
  fb.addFieldSafeUint64(0, length, 0);
  fb.addFieldOffset(1, nodesOff);
  fb.addFieldOffset(2, buffersOff);
  return fb.endObject();
}

export function buildRecordBatchTablePacked(
  fb: FlatBufferBuilder,
  numRows: number,
  nodeCount: number,
  nodeLengths: Float64Array,
  nodeNullCounts: Float64Array,
  bufCount: number,
  bufOffsets: Float64Array,
  bufLengths: Float64Array,
): number {
  fb.startVector(16, nodeCount, 8);
  for (let i = nodeCount - 1; i >= 0; i -= 1) {
    fb.prep(8, 16);
    fb.writeSafeUint64(nodeNullCounts[i] ?? 0);
    fb.writeSafeUint64(nodeLengths[i] ?? 0);
  }
  const nodesOff = fb.endVector();

  fb.startVector(16, bufCount, 8);
  for (let i = bufCount - 1; i >= 0; i -= 1) {
    fb.prep(8, 16);
    fb.writeSafeUint64(bufLengths[i] ?? 0);
    fb.writeSafeUint64(bufOffsets[i] ?? 0);
  }
  const buffersOff = fb.endVector();

  fb.startObject(5);
  fb.addFieldSafeUint64(0, numRows, 0);
  fb.addFieldOffset(1, nodesOff);
  fb.addFieldOffset(2, buffersOff);
  return fb.endObject();
}

export function buildMessageView(
  headerType: number,
  headerOff: number,
  fb: FlatBufferBuilder,
  bodyLength: number,
): Uint8Array {
  fb.startObject(5);
  fb.addFieldInt16(0, METADATA_VERSION_V5, 0);
  fb.addFieldInt8(1, headerType, 0);
  fb.addFieldOffset(2, headerOff);
  fb.addFieldSafeUint64(3, bodyLength, 0);
  const msgOff = fb.endObject();
  return fb.finishView(msgOff);
}

export function buildFooterView(
  schema: ArrowSchema,
  cachedSchemaSlab: Uint8Array | undefined,
  cachedSchemaStart: number,
  cachedSchemaLen: number,
  cachedSchemaOff: number,
  cachedSchemaMinAlign: number,
  dictCount: number,
  dictOffsets: Float64Array,
  dictMetaLens: Int32Array,
  dictBodyLens: Float64Array,
  rbCount: number,
  rbOffsets: Float64Array,
  rbMetaLens: Int32Array,
  rbBodyLens: Float64Array,
  fb: FlatBufferBuilder,
): Uint8Array {
  let schemaOff: number;
  if (cachedSchemaSlab !== undefined && cachedSchemaLen > 0) {
    fb.restoreTail(cachedSchemaSlab, cachedSchemaStart, cachedSchemaLen, cachedSchemaMinAlign);
    schemaOff = cachedSchemaOff;
  } else {
    fb.reset();
    schemaOff = buildSchemaTable(fb, schema);
  }

  fb.startVector(24, dictCount, 8);
  for (let i = dictCount - 1; i >= 0; i -= 1) {
    fb.prep(8, 24);
    fb.writeSafeUint64(dictBodyLens[i] ?? 0);
    fb.writeInt32(0);
    fb.writeInt32(dictMetaLens[i] ?? 0);
    fb.writeSafeUint64(dictOffsets[i] ?? 0);
  }
  const dictBlocksOff = fb.endVector();

  fb.startVector(24, rbCount, 8);
  for (let i = rbCount - 1; i >= 0; i -= 1) {
    fb.prep(8, 24);
    fb.writeSafeUint64(rbBodyLens[i] ?? 0);
    fb.writeInt32(0);
    fb.writeInt32(rbMetaLens[i] ?? 0);
    fb.writeSafeUint64(rbOffsets[i] ?? 0);
  }
  const rbBlocksOff = fb.endVector();

  fb.startObject(5);
  fb.addFieldInt16(0, METADATA_VERSION_V5, 0);
  fb.addFieldOffset(1, schemaOff);
  fb.addFieldOffset(2, dictBlocksOff);
  fb.addFieldOffset(3, rbBlocksOff);
  const footerOff = fb.endObject();
  return fb.finishView(footerOff);
}
