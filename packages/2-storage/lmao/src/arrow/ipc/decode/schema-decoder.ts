// FlatBuffers Arrow Schema decoder and reusable multi-batch projection/buffer layout planner.
// Zero `node:*` imports.

import {
  type ArrowDataType,
  arrowErr,
  type ArrowField,
  type ArrowIntIndexKind,
  arrowOk,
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

export interface CompiledDecodePlan {
  readonly schema: ArrowSchema;
  readonly projectedSchema: ArrowSchema;
  readonly bufferCounts: Uint8Array;
  readonly totalRequiredBuffers: number;
  readonly includeMask: Uint8Array | null;
  readonly activeColCount: number;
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

export function compileDecodePlan(schema: ArrowSchema, includedColumns?: ReadonlySet<string>): CompiledDecodePlan {
  const fields = schema.fields;
  const fieldCount = fields.length;
  const bufferCounts = new Uint8Array(fieldCount);
  let totalRequiredBuffers = 0;

  if (includedColumns === undefined) {
    for (let i = 0; i < fieldCount; i += 1) {
      const f = fields[i];
      const kind = f?.type.kind;
      const bc = kind === 'utf8' || kind === 'large_utf8' || kind === 'binary' ? 3 : 2;
      bufferCounts[i] = bc;
      totalRequiredBuffers += bc;
    }
    return {
      schema,
      projectedSchema: schema,
      bufferCounts,
      totalRequiredBuffers,
      includeMask: null,
      activeColCount: fieldCount,
    };
  }

  const includeMask = new Uint8Array(fieldCount);
  const projectedFields: ArrowField[] = [];
  for (let i = 0; i < fieldCount; i += 1) {
    const f = fields[i];
    if (f === undefined) continue;
    const kind = f.type.kind;
    const bc = kind === 'utf8' || kind === 'large_utf8' || kind === 'binary' ? 3 : 2;
    bufferCounts[i] = bc;
    totalRequiredBuffers += bc;
    if (includedColumns.has(f.name)) {
      includeMask[i] = 1;
      projectedFields.push(f);
    }
  }
  return {
    schema,
    projectedSchema: { fields: projectedFields },
    bufferCounts,
    totalRequiredBuffers,
    includeMask,
    activeColCount: projectedFields.length,
  };
}
