import type { Aspect, MinByteLength, NonEmpty } from '@smoothbricks/aspects';
// Single-pass zero-double-copy Apache Arrow IPC v5 Stream & File encoder with lazy dictionary snapshots.
// Zero external runtime dependencies, zero `node:*` imports.
import { align8Kernel, bitmapByteLenKernel, bytesEqualSliceKernel } from '../kernels.js';
import {
  ARROW_MAGIC_BYTES,
  type ArrowColumnData,
  type ArrowIntIndexKind,
  type ArrowRecordBatch,
  type ArrowSchema,
  buildFooterBytes,
  buildMessageBytes,
  buildRecordBatchTable,
  buildSchemaTable,
  decodeUtf8Range,
  type EncodedBufferDesc,
  type EncodedFieldNode,
  type FileBlockEntry,
  FlatBufferBuilder,
  MSG_HEADER_DICTIONARY_BATCH,
  MSG_HEADER_RECORD_BATCH,
  MSG_HEADER_SCHEMA,
} from './flatbuffers.js';

const EMPTY_BYTES = new Uint8Array(0);
const EOS_MARKER = new Uint8Array([0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00]);
const SHARED_FB = new FlatBufferBuilder(2048);

interface PlannedMessage {
  readonly metaBytes: Uint8Array;
  readonly alignedMetaLen: number;
  readonly metaDataLength: number; // 8 + alignedMetaLen
  readonly bodyParts: readonly Uint8Array[];
  readonly bodyLength: number;
  readonly totalLength: number;
}

function planMessage(metaBytes: Uint8Array, bodyParts: readonly Uint8Array[], bodyLength: number): PlannedMessage {
  const alignedMetaLen = align8Kernel(metaBytes.length | 0);
  const metaDataLength = (8 + alignedMetaLen) | 0;
  return {
    metaBytes,
    alignedMetaLen,
    metaDataLength,
    bodyParts,
    bodyLength,
    totalLength: (metaDataLength + bodyLength) | 0,
  };
}

function writePlannedMessage(out: Uint8Array, dv: DataView, startPos: number, msg: PlannedMessage): number {
  dv.setUint32(startPos, 0xffffffff, true);
  dv.setInt32(startPos + 4, msg.alignedMetaLen, true);
  out.set(msg.metaBytes, startPos + 8);
  let pos = startPos + msg.metaDataLength;
  const parts = msg.bodyParts;
  for (let i = 0; i < parts.length; i += 1) {
    const part = parts[i];
    if (part !== undefined && part.byteLength > 0) {
      out.set(part, pos);
      pos += align8Kernel(part.byteLength | 0);
    }
  }
  return startPos + msg.totalLength;
}

function planSchemaMessage(schema: ArrowSchema): PlannedMessage {
  SHARED_FB.reset();
  const schemaOff = buildSchemaTable(SHARED_FB, schema);
  const meta = buildMessageBytes(MSG_HEADER_SCHEMA, schemaOff, SHARED_FB, 0);
  return planMessage(meta, [], 0);
}

/**
 * Encode only the encapsulated Arrow IPC Schema message (useful for byte-identical schema stability checks).
 */
export function encodeSchemaIpcMessage(schema: ArrowSchema): Uint8Array {
  const msg = planSchemaMessage(schema);
  const out = new Uint8Array(msg.totalLength);
  writePlannedMessage(out, new DataView(out.buffer), 0, msg);
  return out;
}

function planDictionaryBatchMessage(
  dictId: number,
  length: number,
  offsets: Int32Array,
  dataBytes: Uint8Array,
  isDelta = false,
): PlannedMessage {
  const offsetsByteLen = (length + 1) * 4;
  const offsetsBytes = new Uint8Array(offsets.buffer, offsets.byteOffset, offsetsByteLen);
  const offAligned = align8Kernel(offsetsByteLen | 0);
  const dataByteLen = dataBytes.byteLength;
  const bodyLength = (offAligned + align8Kernel(dataByteLen | 0)) | 0;

  const buffers: EncodedBufferDesc[] = [
    { offset: 0, length: 0 },
    { offset: 0, length: offsetsByteLen },
    { offset: offAligned, length: dataByteLen },
  ];
  const parts: Uint8Array[] = [offsetsBytes, dataBytes];

  SHARED_FB.reset();
  const nodes: EncodedFieldNode[] = [{ length, nullCount: 0 }];
  const rbOff = buildRecordBatchTable(SHARED_FB, length, nodes, buffers);
  SHARED_FB.startObject(3);
  SHARED_FB.addFieldInt64(0, BigInt(dictId), 0n);
  SHARED_FB.addFieldOffset(1, rbOff);
  SHARED_FB.addFieldBool(2, isDelta, false);
  const dictBatchOff = SHARED_FB.endObject();
  const meta = buildMessageBytes(MSG_HEADER_DICTIONARY_BATCH, dictBatchOff, SHARED_FB, bodyLength);
  return planMessage(meta, parts, bodyLength);
}

function planRecordBatchMessage(batch: ArrowRecordBatch): PlannedMessage {
  const colCount = batch.columns.length;
  const nodes: EncodedFieldNode[] = [];
  const buffers: EncodedBufferDesc[] = [];
  const parts: Uint8Array[] = [];
  let cursor = 0;

  const pushBuf = (bytes: Uint8Array): void => {
    const bl = bytes.byteLength;
    buffers.push({ offset: cursor, length: bl });
    if (bl > 0) {
      parts.push(bytes);
      cursor += align8Kernel(bl | 0);
    }
  };

  for (let i = 0; i < colCount; i += 1) {
    const col = batch.columns[i];
    if (col === undefined) continue;
    nodes.push({ length: col.length, nullCount: col.nullCount });

    if (col.nullCount > 0 && col.validity !== null) {
      const bmpLen = bitmapByteLenKernel(col.length | 0);
      pushBuf(col.validity.byteLength === bmpLen ? col.validity : col.validity.subarray(0, bmpLen));
    } else {
      buffers.push({ offset: cursor, length: 0 });
    }

    const kind = col.field.type.kind;
    if (kind === 'utf8' || kind === 'binary') {
      const offArr = col.offsets ?? new Int32Array(col.length + 1);
      const offBytes = new Uint8Array(offArr.buffer, offArr.byteOffset, (col.length + 1) * 4);
      pushBuf(offBytes);
      pushBuf(col.dataBytes ?? EMPTY_BYTES);
    } else if (kind === 'large_utf8') {
      const offArr = col.largeOffsets ?? new BigInt64Array(col.length + 1);
      const offBytes = new Uint8Array(offArr.buffer, offArr.byteOffset, (col.length + 1) * 8);
      pushBuf(offBytes);
      pushBuf(col.dataBytes ?? EMPTY_BYTES);
    } else if (kind === 'fixed_size_binary') {
      const bw = col.field.type.byteWidth;
      const needBytes = col.length * bw;
      const data = col.dataBytes ?? new Uint8Array(needBytes);
      pushBuf(data.byteLength === needBytes ? data : data.subarray(0, needBytes));
    } else if (kind === 'bool') {
      const bmpLen = bitmapByteLenKernel(col.length | 0);
      const vals =
        col.values instanceof Uint8Array
          ? col.values.byteLength === bmpLen
            ? col.values
            : col.values.subarray(0, bmpLen)
          : new Uint8Array(bmpLen);
      pushBuf(vals);
    } else {
      const vals = col.values;
      if (vals === undefined) {
        buffers.push({ offset: cursor, length: 0 });
      } else {
        const byteWidth = vals.BYTES_PER_ELEMENT;
        pushBuf(new Uint8Array(vals.buffer, vals.byteOffset, col.length * byteWidth));
      }
    }
  }

  SHARED_FB.reset();
  const rbOff = buildRecordBatchTable(SHARED_FB, batch.numRows, nodes, buffers);
  const meta = buildMessageBytes(MSG_HEADER_RECORD_BATCH, rbOff, SHARED_FB, cursor);
  return planMessage(meta, parts, cursor);
}

interface EmittedDictState {
  readonly length: number;
  readonly offsets: Int32Array;
  readonly dataBytes: Uint8Array;
  valueToIndex: Map<string, number> | null;
}

function borrowDictState(dict: {
  readonly length: number;
  readonly offsets: Int32Array;
  readonly dataBytes: Uint8Array;
}): EmittedDictState {
  const n = dict.length;
  const endByte = dict.offsets[n] ?? 0;
  return {
    length: n,
    offsets: dict.offsets.length === n + 1 ? dict.offsets : dict.offsets.subarray(0, n + 1),
    dataBytes: dict.dataBytes.byteLength === endByte ? dict.dataBytes : dict.dataBytes.subarray(0, endByte),
    valueToIndex: null,
  };
}

function ensureDictValueMap(state: EmittedDictState): Map<string, number> {
  if (state.valueToIndex !== null) {
    return state.valueToIndex;
  }
  const map = new Map<string, number>();
  const n = state.length;
  const offs = state.offsets;
  const bytes = state.dataBytes;
  for (let i = 0; i < n; i += 1) {
    const s = decodeUtf8Range(bytes, offs[i] ?? 0, offs[i + 1] ?? 0);
    if (!map.has(s)) {
      map.set(s, i);
    }
  }
  state.valueToIndex = map;
  return map;
}

function dictPrefixEquals(
  prev: EmittedDictState,
  cur: { readonly length: number; readonly offsets: Int32Array; readonly dataBytes: Uint8Array },
): boolean {
  if (cur.length < prev.length) return false;
  if (prev.offsets === cur.offsets && prev.dataBytes === cur.dataBytes) return true;
  for (let i = 0; i <= prev.length; i += 1) {
    if (prev.offsets[i] !== cur.offsets[i]) return false;
  }
  const endByte = prev.offsets[prev.length] ?? 0;
  return bytesEqualSliceKernel(prev.dataBytes, 0, cur.dataBytes, 0, endByte) !== 0;
}

function dictExactEquals(
  prev: EmittedDictState,
  cur: { readonly length: number; readonly offsets: Int32Array; readonly dataBytes: Uint8Array },
): boolean {
  return prev.length === cur.length && dictPrefixEquals(prev, cur);
}

function maxDictionaryLengthForIndex(indexType: ArrowIntIndexKind): number {
  switch (indexType) {
    case 'int8':
      return 128;
    case 'uint8':
      return 256;
    case 'int16':
      return 32_768;
    case 'uint16':
      return 65_536;
    case 'int32':
      return 2_147_483_648;
    case 'uint32':
      return 4_294_967_296;
  }
}

function assertDictionaryFitsIndexType(dictId: number, indexType: ArrowIntIndexKind, length: number): void {
  const maxLen = maxDictionaryLengthForIndex(indexType);
  if (length > maxLen) {
    throw new RangeError(
      `Arrow IPC dictionary id=${dictId} cumulative length ${length} exceeds ${indexType} capacity (${maxLen})`,
    );
  }
}

function remapDictionaryIndices(
  col: ArrowColumnData,
  indexType: ArrowIntIndexKind,
  remap: Int32Array,
): ArrowColumnData {
  const values = col.values;
  if (values === undefined) return col;
  const maxLen = maxDictionaryLengthForIndex(indexType);
  const n = col.length;
  let remapped: Int8Array | Int16Array | Int32Array | Uint8Array | Uint16Array | Uint32Array;
  switch (indexType) {
    case 'int8':
      remapped = new Int8Array(n);
      break;
    case 'int16':
      remapped = new Int16Array(n);
      break;
    case 'int32':
      remapped = new Int32Array(n);
      break;
    case 'uint8':
      remapped = new Uint8Array(n);
      break;
    case 'uint16':
      remapped = new Uint16Array(n);
      break;
    case 'uint32':
      remapped = new Uint32Array(n);
      break;
  }
  for (let i = 0; i < n; i += 1) {
    if (col.validity !== null && (((col.validity[i >>> 3] ?? 0) >>> (i & 7)) & 1) === 0) {
      remapped[i] = 0;
    } else {
      const oldIdx = Number(values[i]);
      const newIdx = oldIdx >= 0 && oldIdx < remap.length ? (remap[oldIdx] ?? oldIdx) : oldIdx;
      if (newIdx < 0 || newIdx >= maxLen) {
        throw new RangeError(
          `Arrow IPC remapped dictionary index ${newIdx} exceeds ${indexType} range [0, ${maxLen - 1}]`,
        );
      }
      remapped[i] = newIdx;
    }
  }
  return {
    ...col,
    values: remapped,
  };
}

/**
 * Encode `schema` and zero or more `batches` into a valid Apache Arrow IPC Stream in a single output allocation.
 */
export function encodeRecordBatchesToIpcStream(
  schema: ArrowSchema,
  batches: readonly ArrowRecordBatch[],
  includeEos = true,
): Uint8Array {
  const frames: PlannedMessage[] = [];
  const schemaMsg = planSchemaMessage(schema);
  frames.push(schemaMsg);
  let totalBytes = schemaMsg.totalLength;

  const emittedDicts = new Map<number, EmittedDictState>();

  for (let b = 0; b < batches.length; b += 1) {
    const batch = batches[b];
    if (batch === undefined) continue;
    for (let c = 0; c < batch.columns.length; c += 1) {
      const col = batch.columns[c];
      if (col !== undefined && col.field.type.kind === 'dictionary' && col.dictionary !== undefined) {
        const dictId = col.field.type.id;
        assertDictionaryFitsIndexType(dictId, col.field.type.indexType, col.dictionary.length);
        const prev = emittedDicts.get(dictId);
        if (prev === undefined || !dictExactEquals(prev, col.dictionary)) {
          const dMsg = planDictionaryBatchMessage(
            dictId,
            col.dictionary.length,
            col.dictionary.offsets,
            col.dictionary.dataBytes,
            false,
          );
          frames.push(dMsg);
          totalBytes += dMsg.totalLength;
          emittedDicts.set(dictId, borrowDictState(col.dictionary));
        }
      }
    }
    const rbMsg = planRecordBatchMessage(batch);
    frames.push(rbMsg);
    totalBytes += rbMsg.totalLength;
  }

  if (includeEos) {
    totalBytes += EOS_MARKER.byteLength;
  }

  const out = new Uint8Array(totalBytes);
  const dv = new DataView(out.buffer);
  let pos = 0;
  for (let i = 0; i < frames.length; i += 1) {
    const f = frames[i];
    if (f !== undefined) {
      pos = writePlannedMessage(out, dv, pos, f);
    }
  }
  if (includeEos) {
    out.set(EOS_MARKER, pos);
  }
  return out;
}

/**
 * Encode `schema` and zero or more `batches` into a valid Apache Arrow IPC File (`ARROW1` magic + footer)
 * in a single output allocation.
 */
/** @establish MinByteLength, NonEmpty */
function isArrowFileOutput(bytes: Uint8Array): bytes is Aspect<Uint8Array, MinByteLength<18> | NonEmpty> {
  return bytes.byteLength >= 18;
}

export function encodeRecordBatchesToIpcFile(
  schema: ArrowSchema,
  batches: readonly ArrowRecordBatch[],
): Aspect<Uint8Array, MinByteLength<18> | NonEmpty> {
  const frames: PlannedMessage[] = [];
  let offset = 8; // 6B "ARROW1" + 2B zero pad

  const schemaMsg = planSchemaMessage(schema);
  frames.push(schemaMsg);
  offset += schemaMsg.totalLength;

  const dictBlocks: FileBlockEntry[] = [];
  const rbBlocks: FileBlockEntry[] = [];
  const emittedDicts = new Map<number, EmittedDictState>();

  for (let b = 0; b < batches.length; b += 1) {
    const batch = batches[b];
    if (batch === undefined) continue;
    let effectiveCols: ArrowColumnData[] | null = null;
    for (let c = 0; c < batch.columns.length; c += 1) {
      const col = batch.columns[c];
      if (col !== undefined && col.field.type.kind === 'dictionary' && col.dictionary !== undefined) {
        const dictId = col.field.type.id;
        const indexType = col.field.type.indexType;
        assertDictionaryFitsIndexType(dictId, indexType, col.dictionary.length);
        const prev = emittedDicts.get(dictId);
        if (prev === undefined) {
          const dMsg = planDictionaryBatchMessage(
            dictId,
            col.dictionary.length,
            col.dictionary.offsets,
            col.dictionary.dataBytes,
            false,
          );
          dictBlocks.push({
            offset,
            metaDataLength: dMsg.metaDataLength,
            bodyLength: dMsg.bodyLength,
          });
          frames.push(dMsg);
          offset += dMsg.totalLength;
          emittedDicts.set(dictId, borrowDictState(col.dictionary));
        } else if (dictExactEquals(prev, col.dictionary)) {
          // Exact byte-for-byte match: no dictionary batch needed
        } else if (col.dictionary.length > prev.length && dictPrefixEquals(prev, col.dictionary)) {
          const deltaCount = col.dictionary.length - prev.length;
          const baseByte = col.dictionary.offsets[prev.length] ?? 0;
          const endByte = col.dictionary.offsets[col.dictionary.length] ?? baseByte;
          const deltaOffsets = new Int32Array(deltaCount + 1);
          for (let k = 0; k <= deltaCount; k += 1) {
            deltaOffsets[k] = (col.dictionary.offsets[prev.length + k] ?? baseByte) - baseByte;
          }
          const deltaBytes = col.dictionary.dataBytes.subarray(baseByte, endByte);
          const dMsg = planDictionaryBatchMessage(dictId, deltaCount, deltaOffsets, deltaBytes, true);
          dictBlocks.push({
            offset,
            metaDataLength: dMsg.metaDataLength,
            bodyLength: dMsg.bodyLength,
          });
          frames.push(dMsg);
          offset += dMsg.totalLength;
          const nextState = borrowDictState(col.dictionary);
          nextState.valueToIndex = prev.valueToIndex;
          emittedDicts.set(dictId, nextState);
        } else {
          const maxLen = maxDictionaryLengthForIndex(indexType);
          const remap = new Int32Array(col.dictionary.length);
          const addedSlices: Uint8Array[] = [];
          const nextValueToIndex = new Map<string, number>(ensureDictValueMap(prev));
          let nextIdx = prev.length;
          let addedBytesLen = 0;
          for (let i = 0; i < col.dictionary.length; i += 1) {
            const sStart = col.dictionary.offsets[i] ?? 0;
            const sEnd = col.dictionary.offsets[i + 1] ?? sStart;
            const slice = col.dictionary.dataBytes.subarray(sStart, sEnd);
            const s = decodeUtf8Range(slice, 0, slice.byteLength);
            const existing = nextValueToIndex.get(s);
            if (existing !== undefined) {
              remap[i] = existing;
            } else {
              if (nextIdx >= maxLen) {
                throw new RangeError(
                  `Arrow IPC dictionary id=${dictId} cumulative length ${nextIdx + 1} exceeds ${indexType} capacity (${maxLen})`,
                );
              }
              remap[i] = nextIdx;
              nextValueToIndex.set(s, nextIdx);
              nextIdx += 1;
              addedSlices.push(slice);
              addedBytesLen += slice.byteLength;
            }
          }
          if (addedSlices.length > 0) {
            const deltaOffsets = new Int32Array(addedSlices.length + 1);
            const deltaBytes = new Uint8Array(addedBytesLen);
            let p = 0;
            for (let k = 0; k < addedSlices.length; k += 1) {
              const sl = addedSlices[k];
              deltaOffsets[k] = p;
              if (sl !== undefined) {
                deltaBytes.set(sl, p);
                p += sl.byteLength;
              }
            }
            deltaOffsets[addedSlices.length] = p;
            const dMsg = planDictionaryBatchMessage(dictId, addedSlices.length, deltaOffsets, deltaBytes, true);
            dictBlocks.push({
              offset,
              metaDataLength: dMsg.metaDataLength,
              bodyLength: dMsg.bodyLength,
            });
            frames.push(dMsg);
            offset += dMsg.totalLength;

            const mergedOffsets = new Int32Array(nextIdx + 1);
            mergedOffsets.set(prev.offsets, 0);
            const prevEndByte = prev.offsets[prev.length] ?? 0;
            for (let k = 1; k <= addedSlices.length; k += 1) {
              mergedOffsets[prev.length + k] = prevEndByte + (deltaOffsets[k] ?? 0);
            }
            const mergedData = new Uint8Array(prevEndByte + addedBytesLen);
            mergedData.set(prev.dataBytes.subarray(0, prevEndByte), 0);
            mergedData.set(deltaBytes, prevEndByte);
            emittedDicts.set(dictId, {
              length: nextIdx,
              offsets: mergedOffsets,
              dataBytes: mergedData,
              valueToIndex: nextValueToIndex,
            });
          }
          if (effectiveCols === null) {
            effectiveCols = batch.columns.slice();
          }
          effectiveCols[c] = remapDictionaryIndices(col, col.field.type.indexType, remap);
        }
      }
    }
    const effectiveBatch: ArrowRecordBatch =
      effectiveCols === null ? batch : { schema: batch.schema, numRows: batch.numRows, columns: effectiveCols };
    const rbMsg = planRecordBatchMessage(effectiveBatch);
    rbBlocks.push({
      offset,
      metaDataLength: rbMsg.metaDataLength,
      bodyLength: rbMsg.bodyLength,
    });
    frames.push(rbMsg);
    offset += rbMsg.totalLength;
  }

  const eosPos = offset;
  offset += EOS_MARKER.byteLength;

  const footerBytes = buildFooterBytes(schema, dictBlocks, rbBlocks, SHARED_FB);
  const footerPos = offset;
  const trailerPos = footerPos + footerBytes.byteLength;
  const totalBytes = trailerPos + 10;

  const out = new Uint8Array(totalBytes);
  const dv = new DataView(out.buffer);
  out.set(ARROW_MAGIC_BYTES, 0);

  let pos = 8;
  for (let i = 0; i < frames.length; i += 1) {
    const f = frames[i];
    if (f !== undefined) {
      pos = writePlannedMessage(out, dv, pos, f);
    }
  }
  out.set(EOS_MARKER, eosPos);
  out.set(footerBytes, footerPos);
  dv.setInt32(trailerPos, footerBytes.byteLength, true);
  out.set(ARROW_MAGIC_BYTES, trailerPos + 4);
  if (!isArrowFileOutput(out)) {
    throw new RangeError('Arrow IPC file envelope shorter than 18 bytes');
  }
  return out;
}
