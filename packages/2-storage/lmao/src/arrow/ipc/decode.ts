// Apache Arrow IPC v5 Stream, File, and Auto-Detecting Decoders.
import type { Int32 } from '@smoothbricks/aspects';
import {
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
  validateArrowFileMagicKernel,
  validateIpcFrameHeaderKernel,
} from '../kernels.js';
import {
  type ArrowColumnData,
  type ArrowDataType,
  type ArrowDecodeOptions,
  type ArrowDecodeResult,
  arrowErr,
  type ArrowField,
  type ArrowIntIndexKind,
  type ArrowIpcError,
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
  type FileBlockEntry,
  FlatBufferReader,
  MSG_HEADER_DICTIONARY_BATCH,
  MSG_HEADER_RECORD_BATCH,
  MSG_HEADER_SCHEMA,
} from './flatbuffers.js';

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
export function decodeArrowIpcFile<B extends Uint8Array>(
  bytes: B,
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
