// Zero-allocation in-place FlatBuffers Arrow Schema, DictionaryBatch, and RecordBatch column decoders.
// Zero `node:*` imports.

import { bitmapByteLenKernel } from '../../kernels.js';
import {
  type ArrowColumnData,
  type ArrowDataType,
  arrowErr,
  type ArrowField,
  type ArrowIntIndexKind,
  arrowOk,
  type ArrowRecordBatch,
  type ArrowResult,
  type ArrowSchema,
  FB_PRECISION_DOUBLE,
  FB_PRECISION_SINGLE,
  FB_TIME_UNIT_MICROSECOND,
  FB_TIME_UNIT_MILLISECOND,
  FB_TIME_UNIT_SECOND,
  FB_TYPE_BINARY,
  FB_TYPE_BOOL,
  FB_TYPE_FIXED_SIZE_BINARY,
  FB_TYPE_FLOATING_POINT,
  FB_TYPE_INT,
  FB_TYPE_LARGE_BINARY,
  FB_TYPE_LARGE_UTF8,
  FB_TYPE_NULL,
  FB_TYPE_TIMESTAMP,
  FB_TYPE_UTF8,
  type FlatBufferReader,
} from '../flatbuffers.js';
import {
  checkInt8DictBounds,
  checkInt16DictBounds,
  checkInt32DictBounds,
  checkUint8DictBounds,
  checkUint16DictBounds,
  checkUint32DictBounds,
} from './dict-bounds.js';

export interface DecodedDict {
  readonly offsets: Int32Array;
  readonly dataBytes: Uint8Array;
  readonly length: number;
}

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
  const isSigned = fb.getBool(intTable, 1, false);
  if (bitWidth === 8) return arrowOk(isSigned ? 'int8' : 'uint8');
  if (bitWidth === 16) return arrowOk(isSigned ? 'int16' : 'uint16');
  if (bitWidth === 32) return arrowOk(isSigned ? 'int32' : 'uint32');
  return arrowErr('UNSUPPORTED_TYPE', `unsupported dictionary index Int bitWidth=${bitWidth}`);
}

export function decodeSchemaTable(fb: FlatBufferReader, schemaTable: number): ArrowResult<ArrowSchema> {
  const endianness = fb.getInt16(schemaTable, 0, 0);
  if (endianness !== 0) {
    return arrowErr('INVALID_SCHEMA', `unsupported big-endian schema (endianness=${endianness})`);
  }
  const fieldsVecPos = fb.getVectorDataPos(schemaTable, 1);
  if (fieldsVecPos < 0) {
    return arrowOk({ fields: [] });
  }
  const fieldsLen = fb.readUint32At(fieldsVecPos);
  const fieldsDataPos = fieldsVecPos + 4;
  const fields: ArrowField[] = [];
  for (let i = 0; i < fieldsLen; i += 1) {
    const fieldTable = fb.getTableAtVector(fieldsDataPos, i);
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
      const dictId = fb.getSafeInt64(dictTable, 0, 0);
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

function bufferCountForType(dt: ArrowDataType): number {
  return dt.kind === 'utf8' || dt.kind === 'large_utf8' || dt.kind === 'binary' ? 3 : 2;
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

function sliceBufferAt(
  fb: FlatBufferReader,
  bufDataPos: number,
  idx: number,
  body: Uint8Array,
): ArrowResult<Uint8Array> {
  const p = bufDataPos + idx * 16;
  const off = fb.readSafeInt64At(p);
  const len = fb.readSafeInt64At(p + 8);
  return sliceBodyBuffer(body, off, len);
}

function alignedCopy<T extends ArrayBufferView>(
  bytes: Uint8Array,
  elemBytes: number,
  ctor: new (buf: ArrayBufferLike, byteOffset: number, length: number) => T,
  count: number,
): T {
  const needed = count * elemBytes;
  if ((bytes.byteOffset & (elemBytes - 1)) === 0 && bytes.byteLength >= needed) {
    return new ctor(bytes.buffer, bytes.byteOffset, count);
  }
  const copy = new Uint8Array(needed);
  copy.set(bytes.subarray(0, Math.min(needed, bytes.byteLength)));
  return new ctor(copy.buffer, 0, count);
}

function viewBodyTypedAt<T extends ArrayBufferView>(
  body: Uint8Array,
  off: number,
  byteLen: number,
  elemBytes: number,
  ctor: new (buf: ArrayBufferLike, byteOffset: number, length: number) => T,
  count: number,
): T {
  const needed = count * elemBytes;
  const absOff = body.byteOffset + off;
  if ((absOff & (elemBytes - 1)) === 0 && byteLen >= needed) {
    return new ctor(body.buffer, absOff, count);
  }
  const copy = new Uint8Array(needed);
  copy.set(body.subarray(off, off + Math.min(needed, byteLen)));
  return new ctor(copy.buffer, 0, count);
}

function decodeColumnBuffers(
  field: ArrowField,
  length: number,
  nullCount: number,
  body: Uint8Array,
  fb: FlatBufferReader,
  bufDataPos: number,
  bufCursor: number,
  dictionaries: ReadonlyMap<number, DecodedDict>,
): ArrowResult<ArrowColumnData> {
  const valP = bufDataPos + bufCursor * 16;
  const valOff = fb.readSafeInt64At(valP);
  const valLen = fb.readSafeInt64At(valP + 8);
  let validity: Uint8Array | null = null;
  if (valLen > 0) {
    const bmpRes = sliceBodyBuffer(body, valOff, valLen);
    if (!bmpRes.ok) return bmpRes;
    const minBmp = bitmapByteLenKernel(length | 0);
    if (bmpRes.value.byteLength < minBmp) {
      return arrowErr(
        'BUFFER_OUT_OF_BOUNDS',
        `validity bitmap too short for '${field.name}': ${bmpRes.value.byteLength} < ${minBmp}`,
      );
    }
    validity = bmpRes.value;
  } else if (valOff < 0 || valLen < 0) {
    return arrowErr('INVALID_FLATBUFFER', `negative validity Buffer on '${field.name}'`);
  } else if (nullCount > 0) {
    return arrowErr(
      'BUFFER_OUT_OF_BOUNDS',
      `column '${field.name}' has nullCount=${nullCount} but empty validity buffer`,
    );
  }

  const dt = field.type;
  if (dt.kind === 'utf8' || dt.kind === 'binary') {
    const offRes = sliceBufferAt(fb, bufDataPos, bufCursor + 1, body);
    if (!offRes.ok) return offRes;
    const dataRes = sliceBufferAt(fb, bufDataPos, bufCursor + 2, body);
    if (!dataRes.ok) return dataRes;
    if (length > 0 && offRes.value.byteLength < (length + 1) * 4) {
      return arrowErr('BUFFER_OUT_OF_BOUNDS', `utf8 offsets too short for '${field.name}'`);
    }
    const offsets =
      length === 0 && offRes.value.byteLength < 4
        ? new Int32Array(1)
        : alignedCopy(offRes.value, 4, Int32Array, length + 1);
    const lastOff = offsets[length] ?? 0;
    if (lastOff < 0 || lastOff > dataRes.value.byteLength) {
      return arrowErr(
        'BUFFER_OUT_OF_BOUNDS',
        `utf8 final offset ${lastOff} exceeds data length ${dataRes.value.byteLength} on '${field.name}'`,
      );
    }
    return arrowOk({ field, length, nullCount, validity, offsets, dataBytes: dataRes.value });
  }

  if (dt.kind === 'large_utf8') {
    const offRes = sliceBufferAt(fb, bufDataPos, bufCursor + 1, body);
    if (!offRes.ok) return offRes;
    const dataRes = sliceBufferAt(fb, bufDataPos, bufCursor + 2, body);
    if (!dataRes.ok) return dataRes;
    if (length > 0 && offRes.value.byteLength < (length + 1) * 8) {
      return arrowErr('BUFFER_OUT_OF_BOUNDS', `large_utf8 offsets too short for '${field.name}'`);
    }
    const largeOffsets =
      length === 0 && offRes.value.byteLength < 8
        ? new BigInt64Array(1)
        : alignedCopy(offRes.value, 8, BigInt64Array, length + 1);
    return arrowOk({ field, length, nullCount, validity, largeOffsets, dataBytes: dataRes.value });
  }

  const dataP = bufDataPos + (bufCursor + 1) * 16;
  const dataOff = fb.readSafeInt64At(dataP);
  const dataLen = fb.readSafeInt64At(dataP + 8);
  if (dataOff < 0 || dataLen < 0 || dataOff + dataLen > body.byteLength) {
    return arrowErr(
      'BUFFER_OUT_OF_BOUNDS',
      `Arrow buffer [offset=${dataOff}, length=${dataLen}] exceeds body length ${body.byteLength}`,
    );
  }

  if (dt.kind === 'fixed_size_binary') {
    const needed = length * dt.byteWidth;
    if (dataLen < needed) {
      return arrowErr('BUFFER_OUT_OF_BOUNDS', `fixed_size_binary buffer too short for '${field.name}'`);
    }
    return arrowOk({ field, length, nullCount, validity, dataBytes: body.subarray(dataOff, dataOff + needed) });
  }

  if (dt.kind === 'bool') {
    const needed = bitmapByteLenKernel(length | 0);
    if (dataLen < needed) {
      return arrowErr('BUFFER_OUT_OF_BOUNDS', `bool buffer too short for '${field.name}'`);
    }
    return arrowOk({ field, length, nullCount, validity, values: body.subarray(dataOff, dataOff + needed) });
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
    if (dataLen < length * neededElemBytes) {
      return arrowErr('BUFFER_OUT_OF_BOUNDS', `dictionary index buffer too short for '${field.name}'`);
    }
    let badRow: number;
    switch (dt.indexType) {
      case 'int8': {
        const arr = viewBodyTypedAt(body, dataOff, dataLen, 1, Int8Array, length);
        badRow = checkInt8DictBounds(arr, validity, length, dict.length);
        idxValues = arr;
        break;
      }
      case 'int16': {
        const arr = viewBodyTypedAt(body, dataOff, dataLen, 2, Int16Array, length);
        badRow = checkInt16DictBounds(arr, validity, length, dict.length);
        idxValues = arr;
        break;
      }
      case 'int32': {
        const arr = viewBodyTypedAt(body, dataOff, dataLen, 4, Int32Array, length);
        badRow = checkInt32DictBounds(arr, validity, length, dict.length);
        idxValues = arr;
        break;
      }
      case 'uint8': {
        const arr = body.subarray(dataOff, dataOff + length);
        badRow = checkUint8DictBounds(arr, validity, length, dict.length);
        idxValues = arr;
        break;
      }
      case 'uint16': {
        const arr = viewBodyTypedAt(body, dataOff, dataLen, 2, Uint16Array, length);
        badRow = checkUint16DictBounds(arr, validity, length, dict.length);
        idxValues = arr;
        break;
      }
      case 'uint32': {
        const arr = viewBodyTypedAt(body, dataOff, dataLen, 4, Uint32Array, length);
        badRow = checkUint32DictBounds(arr, validity, length, dict.length);
        idxValues = arr;
        break;
      }
    }
    if (badRow >= 0) {
      const idx = idxValues[badRow];
      return arrowErr(
        'DICTIONARY_INDEX_OOB',
        `dictionary index ${idx} out of bounds [0..${dict.length}) on '${field.name}' row ${badRow}`,
      );
    }
    return arrowOk({ field, length, nullCount, validity, values: idxValues, dictionary: dict });
  }

  const elemBytes =
    dt.kind === 'int8' || dt.kind === 'uint8'
      ? 1
      : dt.kind === 'int16' || dt.kind === 'uint16'
        ? 2
        : dt.kind === 'int32' || dt.kind === 'uint32' || dt.kind === 'float32'
          ? 4
          : 8;
  if (dataLen < length * elemBytes) {
    return arrowErr(
      'BUFFER_OUT_OF_BOUNDS',
      `primitive buffer too short for '${field.name}': ${dataLen} < ${length * elemBytes}`,
    );
  }
  switch (dt.kind) {
    case 'int8':
      return arrowOk({
        field,
        length,
        nullCount,
        validity,
        values: viewBodyTypedAt(body, dataOff, dataLen, 1, Int8Array, length),
      });
    case 'uint8':
      return arrowOk({ field, length, nullCount, validity, values: body.subarray(dataOff, dataOff + length) });
    case 'int16':
      return arrowOk({
        field,
        length,
        nullCount,
        validity,
        values: viewBodyTypedAt(body, dataOff, dataLen, 2, Int16Array, length),
      });
    case 'uint16':
      return arrowOk({
        field,
        length,
        nullCount,
        validity,
        values: viewBodyTypedAt(body, dataOff, dataLen, 2, Uint16Array, length),
      });
    case 'int32':
      return arrowOk({
        field,
        length,
        nullCount,
        validity,
        values: viewBodyTypedAt(body, dataOff, dataLen, 4, Int32Array, length),
      });
    case 'uint32':
      return arrowOk({
        field,
        length,
        nullCount,
        validity,
        values: viewBodyTypedAt(body, dataOff, dataLen, 4, Uint32Array, length),
      });
    case 'float32':
      return arrowOk({
        field,
        length,
        nullCount,
        validity,
        values: viewBodyTypedAt(body, dataOff, dataLen, 4, Float32Array, length),
      });
    case 'float64':
      return arrowOk({
        field,
        length,
        nullCount,
        validity,
        values: viewBodyTypedAt(body, dataOff, dataLen, 8, Float64Array, length),
      });
    case 'int64':
    case 'timestamp':
      return arrowOk({
        field,
        length,
        nullCount,
        validity,
        values: viewBodyTypedAt(body, dataOff, dataLen, 8, BigInt64Array, length),
      });
    case 'uint64':
      return arrowOk({
        field,
        length,
        nullCount,
        validity,
        values: viewBodyTypedAt(body, dataOff, dataLen, 8, BigUint64Array, length),
      });
  }
}

interface RecordBatchVecHeader {
  numRows: number;
  nodesDataPos: number;
  nodesLen: number;
  buffersDataPos: number;
  buffersLen: number;
}

const SHARED_RB_HEADER: RecordBatchVecHeader = {
  numRows: 0,
  nodesDataPos: 0,
  nodesLen: 0,
  buffersDataPos: 0,
  buffersLen: 0,
};

function readRecordBatchVecHeader(
  fb: FlatBufferReader,
  rbTable: number,
  out: RecordBatchVecHeader,
): ArrowResult<RecordBatchVecHeader> {
  if (fb.getTable(rbTable, 3) !== null) {
    return arrowErr(
      'UNSUPPORTED_COMPRESSION',
      'compressed Arrow IPC record batches are not supported on the zero-copy live lane',
    );
  }
  const numRows = fb.getSafeInt64(rbTable, 0, 0);
  if (numRows < 0) {
    return arrowErr('INVALID_FLATBUFFER', `negative RecordBatch length ${numRows}`);
  }
  const nodesVecPos = fb.getVectorDataPos(rbTable, 1);
  const buffersVecPos = fb.getVectorDataPos(rbTable, 2);
  if (nodesVecPos < 0 || buffersVecPos < 0) {
    return arrowErr('INVALID_FLATBUFFER', 'RecordBatch missing nodes or buffers vector');
  }
  const nodesLen = fb.readUint32At(nodesVecPos);
  const nodesDataPos = nodesVecPos + 4;
  const buffersLen = fb.readUint32At(buffersVecPos);
  const buffersDataPos = buffersVecPos + 4;
  if (nodesDataPos + nodesLen * 16 > fb.len) {
    return arrowErr('INVALID_FLATBUFFER', 'RecordBatch nodes vector exceeds FlatBuffer bounds');
  }
  if (buffersDataPos + buffersLen * 16 > fb.len) {
    return arrowErr('INVALID_FLATBUFFER', 'RecordBatch buffers vector exceeds FlatBuffer bounds');
  }
  // Validate non-negative buffer descriptors in place without allocating JS objects
  for (let i = 0; i < buffersLen; i += 1) {
    const p = buffersDataPos + i * 16;
    const off = fb.readSafeInt64At(p);
    const len = fb.readSafeInt64At(p + 8);
    if (off < 0 || len < 0) {
      return arrowErr('INVALID_FLATBUFFER', `negative Buffer[${i}] offset=${off} length=${len}`);
    }
  }
  out.numRows = numRows;
  out.nodesDataPos = nodesDataPos;
  out.nodesLen = nodesLen;
  out.buffersDataPos = buffersDataPos;
  out.buffersLen = buffersLen;
  return arrowOk(out);
}

export function decodeDictionaryBatch(
  fb: FlatBufferReader,
  dictTable: number,
  body: Uint8Array,
  dictionaries: Map<number, DecodedDict>,
): ArrowResult<void> {
  const dictId = fb.getSafeInt64(dictTable, 0, 0);
  const dataRbTable = fb.getTable(dictTable, 1);
  const isDelta = fb.getBool(dictTable, 2, false);
  if (dataRbTable === null) {
    return arrowErr('INVALID_FLATBUFFER', `DictionaryBatch id=${dictId} missing data RecordBatch`);
  }
  const hdrRes = readRecordBatchVecHeader(fb, dataRbTable, SHARED_RB_HEADER);
  if (!hdrRes.ok) return hdrRes;
  const { numRows, nodesDataPos, nodesLen, buffersDataPos, buffersLen } = hdrRes.value;
  if (nodesLen !== 1 || buffersLen !== 3) {
    return arrowErr(
      'INVALID_FLATBUFFER',
      `DictionaryBatch id=${dictId} expected 1 node & 3 Utf8 buffers, got ${nodesLen}/${buffersLen}`,
    );
  }
  const nodeLen = fb.readSafeInt64At(nodesDataPos);
  const nodeNulls = fb.readSafeInt64At(nodesDataPos + 8);
  if (nodeLen < 0 || nodeNulls < 0 || nodeNulls > nodeLen) {
    return arrowErr(
      'INVALID_FLATBUFFER',
      `invalid DictionaryBatch FieldNode[0] length=${nodeLen} nullCount=${nodeNulls}`,
    );
  }
  const offRes = sliceBufferAt(fb, buffersDataPos, 1, body);
  if (!offRes.ok) return offRes;
  const dataRes = sliceBufferAt(fb, buffersDataPos, 2, body);
  if (!dataRes.ok) return dataRes;
  const offsets =
    numRows === 0 && offRes.value.byteLength < 4
      ? new Int32Array(1)
      : alignedCopy(offRes.value, 4, Int32Array, numRows + 1);
  const lastOff = offsets[numRows] ?? 0;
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
      const baseBytes = prev.offsets[prev.length] ?? 0;
      for (let i = 1; i <= numRows; i += 1) {
        mergedOffsets[prev.length + i] = baseBytes + (offsets[i] ?? 0);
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

export function decodeRecordBatch(
  schema: ArrowSchema,
  fb: FlatBufferReader,
  rbTable: number,
  body: Uint8Array,
  dictionaries: ReadonlyMap<number, DecodedDict>,
  includedColumns?: ReadonlySet<string>,
): ArrowResult<ArrowRecordBatch> {
  const hdrRes = readRecordBatchVecHeader(fb, rbTable, SHARED_RB_HEADER);
  if (!hdrRes.ok) return hdrRes;
  const { numRows, nodesDataPos, nodesLen, buffersDataPos, buffersLen } = hdrRes.value;
  const fieldCount = schema.fields.length;
  if (nodesLen !== fieldCount) {
    return arrowErr('ROW_COUNT_MISMATCH', `RecordBatch has ${nodesLen} FieldNodes, schema has ${fieldCount} fields`);
  }

  const hasFilter = includedColumns !== undefined;
  const outFields: ArrowField[] | null = hasFilter ? [] : null;
  const outCols: ArrowColumnData[] = [];
  let bufCursor = 0;

  for (let i = 0; i < fieldCount; i += 1) {
    const field = schema.fields[i];
    if (field === undefined) continue;
    const nodeP = nodesDataPos + i * 16;
    const nodeLen = fb.readSafeInt64At(nodeP);
    const nodeNulls = fb.readSafeInt64At(nodeP + 8);
    if (nodeLen < 0 || nodeNulls < 0 || nodeNulls > nodeLen) {
      return arrowErr('INVALID_FLATBUFFER', `invalid FieldNode[${i}] length=${nodeLen} nullCount=${nodeNulls}`);
    }
    const neededBufs = bufferCountForType(field.type);
    if (bufCursor + neededBufs > buffersLen) {
      return arrowErr('BUFFER_OUT_OF_BOUNDS', `RecordBatch ran out of buffers at field '${field.name}'`);
    }
    if (nodeLen !== numRows) {
      return arrowErr(
        'ROW_COUNT_MISMATCH',
        `column '${field.name}' node length ${nodeLen} != batch numRows ${numRows}`,
      );
    }
    if (!hasFilter || includedColumns.has(field.name)) {
      const colRes = decodeColumnBuffers(field, nodeLen, nodeNulls, body, fb, buffersDataPos, bufCursor, dictionaries);
      if (!colRes.ok) return colRes;
      if (outFields !== null) outFields.push(field);
      outCols.push(colRes.value);
    }
    bufCursor += neededBufs;
  }

  return arrowOk({
    schema: outFields === null ? schema : { fields: outFields },
    numRows,
    columns: outCols,
  });
}
