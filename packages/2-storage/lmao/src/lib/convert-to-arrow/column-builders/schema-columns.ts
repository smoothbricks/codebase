import { type ColumnEntry, copyBits, type Field } from '@smoothbricks/arrow-builder';
import { batchType, Column } from '@uwdata/flechette';
import { bitmapByteLenKernel, countNullsKernel } from '../../../arrow/kernels.js';
import { buildSortedCategoryDictionary, buildTextDictionary } from '../../arrow/dictionaries.js';
import { createUtf8DictionaryType, makeArrowColumn } from '../../arrow/flechette.js';
import { combineColumnChunks, concatenateNullBitmaps, getArrowFieldName } from '../../arrow/utils.js';
import { resolveEnumLookupDescriptor, type SchemaEnumLookupDescriptor } from '../../enumMetadata.js';
import type { LogSchema } from '../../schema/types.js';
import type { AnySpanBuffer } from '../../types.js';
import { globalUtf8Cache } from '../../utf8Cache.js';
import { appendMetadataColumns, canBorrowEntryTypeChunks } from './identity-and-meta.js';
import {
  BINARY_TYPE,
  BOOL_TYPE,
  type BuiltArrowColumn,
  type BuiltMetadataColumns,
  EMPTY_VALIDITY,
  ensureValidPrefixBitmap,
  FLOAT64_TYPE,
  getPartitionedSchemaColumns,
  indexTypeForCount,
  laneOfField,
  populatedSystemSchemaFields,
  type RemapsByBuffer,
  resolveColumnName,
  UINT64_TYPE,
} from './layout-and-scope.js';
import { buildMessageColumn } from './message-column.js';

function encodeBinaryCell(
  fieldSchema: Field,
  needsCodec: boolean,
  col: unknown[],
  index: number,
  columnName: string,
  hasExplicitValidity: boolean,
): Uint8Array | null {
  const cell: unknown = col[index];
  if (!hasExplicitValidity && (cell === null || cell === undefined)) {
    return null;
  }
  if (needsCodec) {
    const encoded = fieldSchema.codec.encode(fieldSchema.params, cell);
    if (encoded instanceof Uint8Array) return encoded;
    throw new TypeError(`field kind '${fieldSchema.kind}' lowers to a binary column but encoded a ${typeof encoded}`);
  }
  if (cell instanceof Uint8Array) return cell;
  throw new Error(`Binary column '${columnName}' must store Uint8Array values`);
}

/**
 * Build a binary Arrow column from SpanBuffer data with lazy validity bitmap allocation.
 */
export function buildBinaryColumnFromBuffers(
  buffers: AnySpanBuffer[],
  columnName: string,
  totalRows: number,
  fieldSchema: Field,
  remaps?: RemapsByBuffer,
): BuiltArrowColumn {
  const allValues: (Uint8Array | null)[] = [];
  const needsCodec = fieldSchema.kind !== 'binary' && fieldSchema.physical.type === 'binary';
  let outIdx = 0;
  let dataLength = 0;
  let nullCount = 0;
  let nullBitmap: Uint8Array | undefined;

  for (let b = 0; b < buffers.length; b++) {
    const buf = buffers[b];
    if (buf === undefined) continue;
    const sourceName = remaps ? resolveColumnName(buf, columnName, remaps) : columnName;
    const rawCol = buf.getColumnIfAllocated(sourceName);
    const col = Array.isArray(rawCol) ? rawCol : undefined;
    const srcNulls = buf.getNullsIfAllocated(sourceName);
    const count = buf._writeIndex;

    for (let i = 0; i < count; i++) {
      let encodedVal: Uint8Array | null = null;
      if (srcNulls) {
        if (((srcNulls[i >>> 3] ?? 0) & (1 << (i & 7))) !== 0 && col) {
          encodedVal = encodeBinaryCell(fieldSchema, needsCodec, col, i, columnName, true);
        }
      } else if (col) {
        encodedVal = encodeBinaryCell(fieldSchema, needsCodec, col, i, columnName, false);
      }

      allValues.push(encodedVal);
      if (encodedVal !== null) {
        dataLength += encodedVal.length;
        if (nullBitmap !== undefined) {
          nullBitmap[outIdx >>> 3] |= 1 << (outIdx & 7);
        }
      } else {
        nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, outIdx);
        nullCount++;
      }
      outIdx++;
    }
  }

  const offsets = new Int32Array(totalRows + 1);
  const data = new Uint8Array(dataLength);
  let dataOffset = 0;
  for (let i = 0; i < totalRows; i++) {
    offsets[i] = dataOffset;
    const val = allValues[i];
    if (val !== null && val !== undefined) {
      data.set(val, dataOffset);
      dataOffset += val.length;
    }
  }
  offsets[totalRows] = dataOffset;

  const batch = new (batchType(BINARY_TYPE))({
    type: BINARY_TYPE,
    length: totalRows,
    nullCount,
    validity: nullCount > 0 && nullBitmap !== undefined ? nullBitmap : EMPTY_VALIDITY,
    offsets,
    values: data,
  });
  return { column: new Column([batch]), nullCount };
}

/**
 * Append Arrow columns for schema fields shared by user and system schema entries:
 * enum, category, text, number, bigUint64, boolean, and binary.
 */
export function appendSchemaFieldColumns(
  buffers: AnySpanBuffer[],
  totalRows: number,
  schemaFields: readonly ColumnEntry[],
  fields: string[],
  vectors: Column<unknown>[],
  enumLookup: SchemaEnumLookupDescriptor,
  borrowChunks: boolean,
): void {
  for (let s = 0; s < schemaFields.length; s++) {
    const entry = schemaFields[s];
    if (entry === undefined) continue;
    const [fieldName, fieldSchema] = entry;
    const lmaoType = laneOfField(fieldSchema);
    const arrowFieldName = getArrowFieldName(fieldName);
    const columnName = fieldName;

    if (lmaoType === 'enum') {
      const descriptor = enumLookup.byField[fieldName];
      if (!descriptor) throw new TypeError(`Enum lookup missing for field '${fieldName}'`);
      const enumValues = descriptor.values;
      const indexArrayCtor = descriptor.indexArrayConstructor;
      const arrowIndexType = indexTypeForCount(enumValues.length);
      const allIndices = new indexArrayCtor(totalRows);
      let offset = 0;
      for (let i = 0; i < buffers.length; i++) {
        const buf = buffers[i];
        if (buf === undefined) continue;
        const count = buf._writeIndex;
        const column = buf.getColumnIfAllocated(columnName);
        if (column && column instanceof indexArrayCtor) {
          allIndices.set(column.subarray(0, count), offset);
        }
        offset += count;
      }

      const { nullBitmap, nullCount } = concatenateNullBitmaps(buffers, columnName);
      const enumDict = createUtf8DictionaryType(arrowIndexType);
      fields.push(arrowFieldName);

      vectors.push(
        makeArrowColumn({
          type: enumDict.type,
          length: totalRows,
          nullCount,
          values: allIndices,
          validity: nullBitmap,
          dictionary: makeArrowColumn({
            type: enumDict.valueType,
            length: enumValues.length,
            nullCount: 0,
            offsets: descriptor.utf8.offsets,
            values: descriptor.utf8.data,
          }),
        }),
      );
    } else if (lmaoType === 'category') {
      const maskTransform = fieldSchema.hints.mask;
      const {
        dictionary: dictValues,
        indices,
        arrowIndexType,
        nullBitmap,
        nullCount,
      } = buildSortedCategoryDictionary(buffers, columnName, maskTransform);

      const categoryDict = createUtf8DictionaryType(arrowIndexType);
      fields.push(arrowFieldName);
      const { data: categoryUtf8Data, offsets: categoryUtf8Offsets } = globalUtf8Cache.encodeMany(dictValues);

      vectors.push(
        makeArrowColumn({
          type: categoryDict.type,
          length: totalRows,
          nullCount,
          values: indices,
          validity: nullBitmap,
          dictionary: makeArrowColumn({
            type: categoryDict.valueType,
            length: dictValues.length,
            nullCount: 0,
            offsets: categoryUtf8Offsets,
            values: categoryUtf8Data,
          }),
        }),
      );
    } else if (lmaoType === 'text') {
      const maskTransform = fieldSchema.hints.mask;
      const result = buildTextDictionary(buffers, columnName, maskTransform);
      if (result) {
        const { dictionary: dictValues, indices, arrowIndexType, nullBitmap, nullCount } = result;
        const textDict = createUtf8DictionaryType(arrowIndexType);
        fields.push(arrowFieldName);
        const { data: textUtf8Data, offsets: textUtf8Offsets } = globalUtf8Cache.encodeMany(dictValues);

        vectors.push(
          makeArrowColumn({
            type: textDict.type,
            length: totalRows,
            nullCount,
            values: indices,
            validity: nullBitmap,
            dictionary: makeArrowColumn({
              type: textDict.valueType,
              length: dictValues.length,
              nullCount: 0,
              offsets: textUtf8Offsets,
              values: textUtf8Data,
            }),
          }),
        );
      }
    } else if (lmaoType === 'number') {
      fields.push(arrowFieldName);
      let borrowed: Column<unknown>[] | undefined = borrowChunks ? [] : undefined;
      if (borrowed !== undefined) {
        for (let i = 0; i < buffers.length; i++) {
          const buffer = buffers[i];
          if (buffer === undefined) continue;
          const column = buffer.getColumnIfAllocated(columnName);
          const validity = buffer.getNullsIfAllocated(columnName);
          if (!(column instanceof Float64Array) || !(validity instanceof Uint8Array)) {
            borrowed = undefined;
            break;
          }
          borrowed.push(
            makeArrowColumn({
              type: FLOAT64_TYPE,
              length: buffer._writeIndex,
              nullCount: countNullsKernel(validity, buffer._writeIndex),
              values: column.subarray(0, buffer._writeIndex),
              validity: validity.subarray(0, bitmapByteLenKernel(buffer._writeIndex)),
            }),
          );
        }
      }
      if (borrowed !== undefined) {
        vectors.push(combineColumnChunks(borrowed));
      } else {
        const allValues = new Float64Array(totalRows);
        let offset = 0;
        for (let i = 0; i < buffers.length; i++) {
          const buffer = buffers[i];
          if (buffer === undefined) continue;
          const count = buffer._writeIndex;
          const column = buffer.getColumnIfAllocated(columnName);
          if (column instanceof Float64Array) {
            allValues.set(column.subarray(0, count), offset);
          }
          offset += count;
        }
        const { nullBitmap, nullCount } = concatenateNullBitmaps(buffers, columnName);
        vectors.push(
          makeArrowColumn({
            type: FLOAT64_TYPE,
            length: totalRows,
            nullCount,
            values: allValues,
            validity: nullBitmap,
          }),
        );
      }
    } else if (lmaoType === 'boolean') {
      const allValues = new Uint8Array(Math.ceil(totalRows / 8));
      let rowOffset = 0;
      for (let i = 0; i < buffers.length; i++) {
        const buf = buffers[i];
        if (buf === undefined) continue;
        const count = buf._writeIndex;
        const column = buf.getColumnIfAllocated(columnName);
        if (column instanceof Uint8Array && count > 0) {
          copyBits(allValues, rowOffset, column, 0, count);
        }
        rowOffset += count;
      }

      const { nullBitmap, nullCount } = concatenateNullBitmaps(buffers, columnName);
      fields.push(arrowFieldName);
      vectors.push(
        makeArrowColumn({
          type: BOOL_TYPE,
          length: totalRows,
          nullCount,
          values: allValues,
          validity: nullBitmap,
        }),
      );
    } else if (lmaoType === 'bigUint64') {
      fields.push(arrowFieldName);
      const allValues = new BigUint64Array(totalRows);
      let offset = 0;
      for (let i = 0; i < buffers.length; i++) {
        const buf = buffers[i];
        if (buf === undefined) continue;
        const count = buf._writeIndex;
        const column = buf.getColumnIfAllocated(columnName);
        if (column instanceof BigUint64Array) {
          allValues.set(column.subarray(0, count), offset);
        }
        offset += count;
      }
      const { nullBitmap, nullCount } = concatenateNullBitmaps(buffers, columnName);
      vectors.push(
        makeArrowColumn({
          type: UINT64_TYPE,
          length: totalRows,
          nullCount,
          values: allValues,
          validity: nullBitmap,
        }),
      );
    } else if (lmaoType === 'binary') {
      const { column } = buildBinaryColumnFromBuffers(buffers, columnName, totalRows, fieldSchema);
      fields.push(arrowFieldName);
      vectors.push(column);
    }
  }
}

/**
 * Convert multiple buffers into matching field names and Arrow vectors using per-batch dictionaries.
 */
export function convertBuffersToColumns(buffers: AnySpanBuffer[], borrowChunks = false): BuiltMetadataColumns {
  const firstBuf = buffers[0];
  if (firstBuf === undefined) return { fields: [], vectors: [] };

  let totalRows = 0;
  for (let i = 0; i < buffers.length; i++) {
    totalRows += buffers[i]?._writeIndex ?? 0;
  }
  if (totalRows === 0) return { fields: [], vectors: [] };

  const schema: LogSchema = firstBuf._logSchema;
  const enumLookup = resolveEnumLookupDescriptor(schema);
  const fields: string[] = [];
  const vectors: Column<unknown>[] = [];

  const borrowEntryTypes = canBorrowEntryTypeChunks(buffers, borrowChunks);
  const messageResult = buildMessageColumn(buffers, totalRows, undefined, !borrowEntryTypes);
  appendMetadataColumns(buffers, totalRows, fields, vectors, borrowChunks, messageResult.entryTypeIndices);

  fields.push('message');
  vectors.push(messageResult.column);

  const { userColumns } = getPartitionedSchemaColumns(schema);
  if (userColumns.length > 0) {
    appendSchemaFieldColumns(buffers, totalRows, userColumns, fields, vectors, enumLookup, borrowChunks);
  }
  const sysCols = populatedSystemSchemaFields(buffers, schema);
  if (sysCols.length > 0) {
    appendSchemaFieldColumns(buffers, totalRows, sysCols, fields, vectors, enumLookup, borrowChunks);
  }

  return { fields, vectors };
}
