// Zero-wrapper FlatBuffers Arrow DictionaryBatch & RecordBatch column decoders.
// Zero `node:*` imports.

import { bitmapByteLenKernel } from '../../kernels.js';
import {
  type ArrowColumnData,
  arrowErr,
  type ArrowField,
  type ArrowIpcError,
  arrowOk,
  type ArrowRecordBatch,
  type ArrowResult,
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
import type { CompiledDecodePlan } from './schema-decoder.js';
import {
  viewBigInt64At,
  viewBigUint64At,
  viewFloat32At,
  viewFloat64At,
  viewInt8At,
  viewInt16At,
  viewInt32At,
  viewUint16At,
  viewUint32At,
} from './typed-views.js';

export interface DecodedDict {
  readonly offsets: Int32Array;
  readonly dataBytes: Uint8Array;
  readonly length: number;
}

const EMPTY_I32_OFFSETS = new Int32Array(1);
const EMPTY_I64_OFFSETS = new BigInt64Array(1);

let lastColErr: ArrowIpcError = { code: 'INVALID_FLATBUFFER', message: '' };

function failCol(code: ArrowIpcError['code'], message: string): null {
  lastColErr = { code, message };
  return null;
}

function decodeColumnDirect(
  field: ArrowField,
  length: number,
  nullCount: number,
  body: Uint8Array,
  fb: FlatBufferReader,
  bufDataPos: number,
  bufCursor: number,
  dictionaries: ReadonlyMap<number, DecodedDict>,
): ArrowColumnData | null {
  const bodyLen = body.byteLength;
  const valP = bufDataPos + bufCursor * 16;
  const valOff = fb.readSafeInt64At(valP);
  const valLen = fb.readSafeInt64At(valP + 8);
  let validity: Uint8Array | null = null;
  if (valLen > 0) {
    if (valOff < 0 || valOff + valLen > bodyLen) {
      return failCol(
        'BUFFER_OUT_OF_BOUNDS',
        `Arrow buffer [offset=${valOff}, length=${valLen}] exceeds body length ${bodyLen}`,
      );
    }
    const minBmp = bitmapByteLenKernel(length | 0);
    if (valLen < minBmp) {
      return failCol('BUFFER_OUT_OF_BOUNDS', `validity bitmap too short for '${field.name}': ${valLen} < ${minBmp}`);
    }
    validity = body.subarray(valOff, valOff + valLen);
  } else if (valOff < 0 || valLen < 0) {
    return failCol('INVALID_FLATBUFFER', `negative validity Buffer on '${field.name}'`);
  } else if (nullCount > 0) {
    return failCol(
      'BUFFER_OUT_OF_BOUNDS',
      `column '${field.name}' has nullCount=${nullCount} but empty validity buffer`,
    );
  }

  const dt = field.type;
  if (dt.kind === 'utf8' || dt.kind === 'binary') {
    const offP = bufDataPos + (bufCursor + 1) * 16;
    const offOff = fb.readSafeInt64At(offP);
    const offLen = fb.readSafeInt64At(offP + 8);
    if (offOff < 0 || offLen < 0 || offOff + offLen > bodyLen) {
      return failCol(
        'BUFFER_OUT_OF_BOUNDS',
        `Arrow buffer [offset=${offOff}, length=${offLen}] exceeds body length ${bodyLen}`,
      );
    }
    const dataP = offP + 16;
    const dataOff = fb.readSafeInt64At(dataP);
    const dataLen = fb.readSafeInt64At(dataP + 8);
    if (dataOff < 0 || dataLen < 0 || dataOff + dataLen > bodyLen) {
      return failCol(
        'BUFFER_OUT_OF_BOUNDS',
        `Arrow buffer [offset=${dataOff}, length=${dataLen}] exceeds body length ${bodyLen}`,
      );
    }
    if (length > 0 && offLen < (length + 1) * 4) {
      return failCol('BUFFER_OUT_OF_BOUNDS', `utf8 offsets too short for '${field.name}'`);
    }
    const offsets = length === 0 && offLen < 4 ? EMPTY_I32_OFFSETS : viewInt32At(body, offOff, offLen, length + 1);
    const lastOff = offsets[length] ?? 0;
    if (lastOff < 0 || lastOff > dataLen) {
      return failCol(
        'BUFFER_OUT_OF_BOUNDS',
        `utf8 final offset ${lastOff} exceeds data length ${dataLen} on '${field.name}'`,
      );
    }
    return { field, length, nullCount, validity, offsets, dataBytes: body.subarray(dataOff, dataOff + dataLen) };
  }

  if (dt.kind === 'large_utf8') {
    const offP = bufDataPos + (bufCursor + 1) * 16;
    const offOff = fb.readSafeInt64At(offP);
    const offLen = fb.readSafeInt64At(offP + 8);
    if (offOff < 0 || offLen < 0 || offOff + offLen > bodyLen) {
      return failCol(
        'BUFFER_OUT_OF_BOUNDS',
        `Arrow buffer [offset=${offOff}, length=${offLen}] exceeds body length ${bodyLen}`,
      );
    }
    const dataP = offP + 16;
    const dataOff = fb.readSafeInt64At(dataP);
    const dataLen = fb.readSafeInt64At(dataP + 8);
    if (dataOff < 0 || dataLen < 0 || dataOff + dataLen > bodyLen) {
      return failCol(
        'BUFFER_OUT_OF_BOUNDS',
        `Arrow buffer [offset=${dataOff}, length=${dataLen}] exceeds body length ${bodyLen}`,
      );
    }
    if (length > 0 && offLen < (length + 1) * 8) {
      return failCol('BUFFER_OUT_OF_BOUNDS', `large_utf8 offsets too short for '${field.name}'`);
    }
    const largeOffsets =
      length === 0 && offLen < 8 ? EMPTY_I64_OFFSETS : viewBigInt64At(body, offOff, offLen, length + 1);
    return { field, length, nullCount, validity, largeOffsets, dataBytes: body.subarray(dataOff, dataOff + dataLen) };
  }

  const dataP = bufDataPos + (bufCursor + 1) * 16;
  const dataOff = fb.readSafeInt64At(dataP);
  const dataLen = fb.readSafeInt64At(dataP + 8);
  if (dataOff < 0 || dataLen < 0 || dataOff + dataLen > bodyLen) {
    return failCol(
      'BUFFER_OUT_OF_BOUNDS',
      `Arrow buffer [offset=${dataOff}, length=${dataLen}] exceeds body length ${bodyLen}`,
    );
  }

  if (dt.kind === 'fixed_size_binary') {
    const needed = length * dt.byteWidth;
    if (dataLen < needed) {
      return failCol('BUFFER_OUT_OF_BOUNDS', `fixed_size_binary buffer too short for '${field.name}'`);
    }
    return { field, length, nullCount, validity, dataBytes: body.subarray(dataOff, dataOff + needed) };
  }

  if (dt.kind === 'bool') {
    const needed = bitmapByteLenKernel(length | 0);
    if (dataLen < needed) {
      return failCol('BUFFER_OUT_OF_BOUNDS', `bool buffer too short for '${field.name}'`);
    }
    return { field, length, nullCount, validity, values: body.subarray(dataOff, dataOff + needed) };
  }

  if (dt.kind === 'dictionary') {
    const dict = dictionaries.get(dt.id);
    if (dict === undefined) {
      return failCol('MISSING_DICTIONARY', `missing dictionary id=${dt.id} for column '${field.name}'`);
    }
    const checkValid = nullCount === 0 ? null : validity;
    const neededElemBytes =
      dt.indexType === 'int8' || dt.indexType === 'uint8'
        ? 1
        : dt.indexType === 'int16' || dt.indexType === 'uint16'
          ? 2
          : 4;
    if (dataLen < length * neededElemBytes) {
      return failCol('BUFFER_OUT_OF_BOUNDS', `dictionary index buffer too short for '${field.name}'`);
    }
    let idxValues: Int8Array | Int16Array | Int32Array | Uint8Array | Uint16Array | Uint32Array;
    let badRow: number;
    switch (dt.indexType) {
      case 'int8': {
        const arr = viewInt8At(body, dataOff, dataLen, length);
        badRow = checkInt8DictBounds(arr, checkValid, length, dict.length);
        idxValues = arr;
        break;
      }
      case 'int16': {
        const arr = viewInt16At(body, dataOff, dataLen, length);
        badRow = checkInt16DictBounds(arr, checkValid, length, dict.length);
        idxValues = arr;
        break;
      }
      case 'int32': {
        const arr = viewInt32At(body, dataOff, dataLen, length);
        badRow = checkInt32DictBounds(arr, checkValid, length, dict.length);
        idxValues = arr;
        break;
      }
      case 'uint8': {
        const arr = body.subarray(dataOff, dataOff + length);
        badRow = checkUint8DictBounds(arr, checkValid, length, dict.length);
        idxValues = arr;
        break;
      }
      case 'uint16': {
        const arr = viewUint16At(body, dataOff, dataLen, length);
        badRow = checkUint16DictBounds(arr, checkValid, length, dict.length);
        idxValues = arr;
        break;
      }
      case 'uint32': {
        const arr = viewUint32At(body, dataOff, dataLen, length);
        badRow = checkUint32DictBounds(arr, checkValid, length, dict.length);
        idxValues = arr;
        break;
      }
    }
    if (badRow >= 0) {
      return failCol(
        'DICTIONARY_INDEX_OOB',
        `dictionary index ${idxValues[badRow]} out of bounds [0..${dict.length}) on '${field.name}' row ${badRow}`,
      );
    }
    return { field, length, nullCount, validity, values: idxValues, dictionary: dict };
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
    return failCol(
      'BUFFER_OUT_OF_BOUNDS',
      `primitive buffer too short for '${field.name}': ${dataLen} < ${length * elemBytes}`,
    );
  }
  switch (dt.kind) {
    case 'int8':
      return { field, length, nullCount, validity, values: viewInt8At(body, dataOff, dataLen, length) };
    case 'uint8':
      return { field, length, nullCount, validity, values: body.subarray(dataOff, dataOff + length) };
    case 'int16':
      return { field, length, nullCount, validity, values: viewInt16At(body, dataOff, dataLen, length) };
    case 'uint16':
      return { field, length, nullCount, validity, values: viewUint16At(body, dataOff, dataLen, length) };
    case 'int32':
      return { field, length, nullCount, validity, values: viewInt32At(body, dataOff, dataLen, length) };
    case 'uint32':
      return { field, length, nullCount, validity, values: viewUint32At(body, dataOff, dataLen, length) };
    case 'float32':
      return { field, length, nullCount, validity, values: viewFloat32At(body, dataOff, dataLen, length) };
    case 'float64':
      return { field, length, nullCount, validity, values: viewFloat64At(body, dataOff, dataLen, length) };
    case 'int64':
    case 'timestamp':
      return { field, length, nullCount, validity, values: viewBigInt64At(body, dataOff, dataLen, length) };
    case 'uint64':
      return { field, length, nullCount, validity, values: viewBigUint64At(body, dataOff, dataLen, length) };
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
): ArrowIpcError | null {
  if (fb.getTable(rbTable, 3) !== null) {
    return {
      code: 'UNSUPPORTED_COMPRESSION',
      message: 'compressed Arrow IPC record batches are not supported on the zero-copy live lane',
    };
  }
  const numRows = fb.getSafeInt64(rbTable, 0, 0);
  if (numRows < 0) {
    return { code: 'INVALID_FLATBUFFER', message: `negative RecordBatch length ${numRows}` };
  }
  const nodesVecPos = fb.getVectorDataPos(rbTable, 1);
  const buffersVecPos = fb.getVectorDataPos(rbTable, 2);
  if (nodesVecPos < 0 || buffersVecPos < 0) {
    return { code: 'INVALID_FLATBUFFER', message: 'RecordBatch missing nodes or buffers vector' };
  }
  const nodesLen = fb.readUint32At(nodesVecPos);
  const nodesDataPos = nodesVecPos + 4;
  const buffersLen = fb.readUint32At(buffersVecPos);
  const buffersDataPos = buffersVecPos + 4;
  if (nodesDataPos + nodesLen * 16 > fb.len) {
    return { code: 'INVALID_FLATBUFFER', message: 'RecordBatch nodes vector exceeds FlatBuffer bounds' };
  }
  if (buffersDataPos + buffersLen * 16 > fb.len) {
    return { code: 'INVALID_FLATBUFFER', message: 'RecordBatch buffers vector exceeds FlatBuffer bounds' };
  }
  // Check two's-complement little-endian int64 sign bits (byte 7 and byte 15) directly without 64-bit reconstructs.
  const rawBuf = fb.buf;
  let absP = fb.baseOffset + buffersDataPos;
  for (let i = 0; i < buffersLen; i += 1, absP += 16) {
    if ((((rawBuf[absP + 7] ?? 0) | (rawBuf[absP + 15] ?? 0)) & 0x80) !== 0) {
      const p = buffersDataPos + i * 16;
      const off = fb.readSafeInt64At(p);
      const len = fb.readSafeInt64At(p + 8);
      return { code: 'INVALID_FLATBUFFER', message: `negative Buffer[${i}] offset=${off} length=${len}` };
    }
  }
  out.numRows = numRows;
  out.nodesDataPos = nodesDataPos;
  out.nodesLen = nodesLen;
  out.buffersDataPos = buffersDataPos;
  out.buffersLen = buffersLen;
  return null;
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
  const hdrErr = readRecordBatchVecHeader(fb, dataRbTable, SHARED_RB_HEADER);
  if (hdrErr !== null) return { ok: false, error: hdrErr };
  const { numRows, nodesDataPos, nodesLen, buffersDataPos, buffersLen } = SHARED_RB_HEADER;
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
  const bodyLen = body.byteLength;
  const offOff = fb.readSafeInt64At(buffersDataPos + 16);
  const offLen = fb.readSafeInt64At(buffersDataPos + 24);
  if (offOff < 0 || offLen < 0 || offOff + offLen > bodyLen) {
    return arrowErr(
      'BUFFER_OUT_OF_BOUNDS',
      `Arrow buffer [offset=${offOff}, length=${offLen}] exceeds body length ${bodyLen}`,
    );
  }
  const dataOff = fb.readSafeInt64At(buffersDataPos + 32);
  const dataLen = fb.readSafeInt64At(buffersDataPos + 40);
  if (dataOff < 0 || dataLen < 0 || dataOff + dataLen > bodyLen) {
    return arrowErr(
      'BUFFER_OUT_OF_BOUNDS',
      `Arrow buffer [offset=${dataOff}, length=${dataLen}] exceeds body length ${bodyLen}`,
    );
  }
  const offsets = numRows === 0 && offLen < 4 ? EMPTY_I32_OFFSETS : viewInt32At(body, offOff, offLen, numRows + 1);
  const lastOff = offsets[numRows] ?? 0;
  if (lastOff < 0 || lastOff > dataLen) {
    return arrowErr(
      'BUFFER_OUT_OF_BOUNDS',
      `DictionaryBatch id=${dictId} final offset ${lastOff} exceeds data ${dataLen}`,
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
      mergedBytes.set(body.subarray(dataOff, dataOff + lastOff), baseBytes);
      dictionaries.set(dictId, { offsets: mergedOffsets, dataBytes: mergedBytes, length: mergedLen });
      return arrowOk(undefined);
    }
  }
  dictionaries.set(dictId, {
    offsets,
    dataBytes: body.subarray(dataOff, dataOff + lastOff),
    length: numRows,
  });
  return arrowOk(undefined);
}

export function decodeRecordBatchWithPlan(
  plan: CompiledDecodePlan,
  fb: FlatBufferReader,
  rbTable: number,
  body: Uint8Array,
  dictionaries: ReadonlyMap<number, DecodedDict>,
): ArrowResult<ArrowRecordBatch> {
  const hdrErr = readRecordBatchVecHeader(fb, rbTable, SHARED_RB_HEADER);
  if (hdrErr !== null) return { ok: false, error: hdrErr };
  const { numRows, nodesDataPos, nodesLen, buffersDataPos, buffersLen } = SHARED_RB_HEADER;
  const fields = plan.schema.fields;
  const fieldCount = fields.length;
  if (nodesLen !== fieldCount) {
    return arrowErr('ROW_COUNT_MISMATCH', `RecordBatch has ${nodesLen} FieldNodes, schema has ${fieldCount} fields`);
  }

  const bufferCounts = plan.bufferCounts;
  const includeMask = plan.includeMask;
  const outCols: ArrowColumnData[] = [];
  let bufCursor = 0;

  for (let i = 0; i < fieldCount; i += 1) {
    const field = fields[i];
    if (field === undefined) continue;
    const nodeP = nodesDataPos + i * 16;
    const nodeLen = fb.readSafeInt64At(nodeP);
    const nodeNulls = fb.readSafeInt64At(nodeP + 8);
    if (nodeLen < 0 || nodeNulls < 0 || nodeNulls > nodeLen) {
      return arrowErr('INVALID_FLATBUFFER', `invalid FieldNode[${i}] length=${nodeLen} nullCount=${nodeNulls}`);
    }
    const neededBufs = bufferCounts[i] ?? 2;
    if (bufCursor + neededBufs > buffersLen) {
      return arrowErr('BUFFER_OUT_OF_BOUNDS', `RecordBatch ran out of buffers at field '${field.name}'`);
    }
    if (nodeLen !== numRows) {
      return arrowErr(
        'ROW_COUNT_MISMATCH',
        `column '${field.name}' node length ${nodeLen} != batch numRows ${numRows}`,
      );
    }
    if (includeMask === null || includeMask[i] !== 0) {
      const col = decodeColumnDirect(field, nodeLen, nodeNulls, body, fb, buffersDataPos, bufCursor, dictionaries);
      if (col === null) return { ok: false, error: lastColErr };
      outCols.push(col);
    }
    bufCursor += neededBufs;
  }

  return arrowOk({
    schema: plan.projectedSchema,
    numRows,
    columns: outCols,
  });
}
