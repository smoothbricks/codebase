// FlatBuffers Arrow Schema, RecordBatch, Message, and File Footer encoders (BigInt-free struct vectors).
// Zero `node:*` imports.

import type { FlatBufferBuilder } from './codec.js';
import { FlatBufferBuilder as BuilderCtor } from './codec.js';
import {
  type ArrowDataType,
  type ArrowIntIndexKind,
  type ArrowSchema,
  type EncodedBufferDesc,
  type EncodedFieldNode,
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
  type FileBlockEntry,
  METADATA_VERSION_V5,
} from './model.js';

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
      fb.addFieldSafeUint64(0, dt.id, 0);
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
    if (f === undefined) continue;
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
  fb.addFieldInt16(0, 0, 0);
  fb.addFieldOffset(1, fieldsVecOff);
  return fb.endObject();
}

export function buildRecordBatchTable(
  fb: FlatBufferBuilder,
  numRows: number,
  nodes: readonly EncodedFieldNode[],
  buffers: readonly EncodedBufferDesc[],
): number {
  fb.startVector(16, nodes.length, 8);
  for (let i = nodes.length - 1; i >= 0; i -= 1) {
    const n = nodes[i];
    if (n === undefined) continue;
    fb.prep(8, 16);
    fb.writeSafeUint64(n.nullCount);
    fb.writeSafeUint64(n.length);
  }
  const nodesOff = fb.endVector();

  fb.startVector(16, buffers.length, 8);
  for (let i = buffers.length - 1; i >= 0; i -= 1) {
    const b = buffers[i];
    if (b === undefined) continue;
    fb.prep(8, 16);
    fb.writeSafeUint64(b.length);
    fb.writeSafeUint64(b.offset);
  }
  const buffersOff = fb.endVector();

  fb.startObject(5);
  fb.addFieldSafeUint64(0, numRows, 0);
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
  fb.addFieldSafeUint64(3, bodyLength, 0);
  const msgOff = fb.endObject();
  return fb.finish(msgOff);
}

export function buildFooterBytes(
  schema: ArrowSchema,
  dictionaries: readonly FileBlockEntry[],
  recordBatches: readonly FileBlockEntry[],
  sharedFb?: FlatBufferBuilder,
): Uint8Array {
  const fb = sharedFb ?? new BuilderCtor(512);
  if (sharedFb !== undefined) fb.reset();
  const schemaOff = buildSchemaTable(fb, schema);

  fb.startVector(24, dictionaries.length, 8);
  for (let i = dictionaries.length - 1; i >= 0; i -= 1) {
    const b = dictionaries[i];
    if (b === undefined) continue;
    fb.prep(8, 24);
    fb.writeSafeUint64(b.bodyLength);
    fb.writeInt32(0);
    fb.writeInt32(b.metaDataLength);
    fb.writeSafeUint64(b.offset);
  }
  const dictBlocksOff = fb.endVector();

  fb.startVector(24, recordBatches.length, 8);
  for (let i = recordBatches.length - 1; i >= 0; i -= 1) {
    const b = recordBatches[i];
    if (b === undefined) continue;
    fb.prep(8, 24);
    fb.writeSafeUint64(b.bodyLength);
    fb.writeInt32(0);
    fb.writeInt32(b.metaDataLength);
    fb.writeSafeUint64(b.offset);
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
