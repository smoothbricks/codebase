// Portable TypeScript Apache Arrow IPC Stream + File writer & reader.
//
// Zero external runtime dependencies, zero `node:*` imports.
// Encodes and decodes Apache Arrow IPC v5 (MetadataVersion::V5) continuation-framed
// streams (`0xffffffff` + metadata_size + FlatBuffers Message + 8-byte aligned body + EOS)
// and Arrow IPC files (`ARROW1\0\0` + messages + Footer + footer_size + `ARROW1`).
//
// Schema stability guarantee: every column's Arrow type follows strictly from its declaration
// (`dict_u32` always emits `Dictionary<UInt32, Utf8>`, `utf8` always emits plain `Utf8`,
// `entry_type` always emits `Dictionary<UInt8, Utf8>`, `timestamp_ns` emits
// `Timestamp(Nanosecond, "UTC")`), so repeated flushes of one declaration produce
// byte-identical Arrow Schema messages regardless of batch size or cardinality.
//
// Strict bounds, alignment, FlatBuffers pointer, and truncation checks return typed
// `ArrowResult<T>` values and never throw on corrupt or truncated input. Live-tail
// stream decoding cleanly stops at the last complete batch before a torn tail.

import { ENTRY_TYPE_NAMES, type SpanArena } from './arena.js';
import {
  ARROW_MAGIC_BYTES,
  type ArrowColumnData,
  type ArrowField,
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
  UTF8_ENCODER,
} from './ipc/flatbuffers.js';
import {
  align8Kernel,
  bitmapByteLenKernel,
  bytesEqualSliceKernel,
  getValidityBitKernel,
  sliceValidityBitmapKernel,
} from './kernels.js';

export {
  type ArrowColumnData,
  type ArrowDataType,
  type ArrowDecodeOptions,
  type ArrowDecodeResult,
  type ArrowField,
  type ArrowIntIndexKind,
  type ArrowIpcError,
  type ArrowIpcErrorCode,
  type ArrowRecordBatch,
  type ArrowResult,
  type ArrowSchema,
  getBigIntValue,
  getBoolValue,
  getFixedBinaryValue,
  getNumberValue,
  getUtf8Value,
  isColumnNull,
} from './ipc/flatbuffers.js';
export { countValidityNulls, decodeArrowIpcAuto, decodeArrowIpcFile, decodeArrowIpcStream } from './ipc/decode.js';

interface EncapsulatedMessage {
  readonly bytes: Uint8Array;
  readonly metaDataLength: number; // includes 8B continuation + metaSize prefix
  readonly bodyLength: number;
}

function frameEncapsulatedMessage(metaBytes: Uint8Array, bodyParts: readonly Uint8Array[]): EncapsulatedMessage {
  const alignedMetaLen = align8Kernel(metaBytes.length | 0);
  let bodyLen = 0;
  for (let i = 0; i < bodyParts.length; i += 1) {
    bodyLen += align8Kernel(bodyParts[i].byteLength | 0);
  }
  const metaDataLength = 8 + alignedMetaLen;
  const totalLen = metaDataLength + bodyLen;
  const out = new Uint8Array(totalLen);
  const dv = new DataView(out.buffer);
  dv.setUint32(0, 0xffffffff, true);
  dv.setInt32(4, alignedMetaLen, true);
  out.set(metaBytes, 8);
  let pos = metaDataLength;
  for (let i = 0; i < bodyParts.length; i += 1) {
    const part = bodyParts[i];
    if (part.byteLength > 0) {
      out.set(part, pos);
    }
    pos += align8Kernel(part.byteLength | 0);
  }
  return { bytes: out, metaDataLength, bodyLength: bodyLen };
}

/**
 * Encode only the encapsulated Arrow IPC Schema message (useful for byte-identical schema stability checks).
 */
export function encodeSchemaIpcMessage(schema: ArrowSchema): Uint8Array {
  return encodeSchemaMessage(schema).bytes;
}

function encodeSchemaMessage(schema: ArrowSchema): EncapsulatedMessage {
  const fb = new FlatBufferBuilder(512);
  const schemaOff = buildSchemaTable(fb, schema);
  const meta = buildMessageBytes(MSG_HEADER_SCHEMA, schemaOff, fb, 0);
  return frameEncapsulatedMessage(meta, []);
}

function encodeDictionaryBatchMessage(
  dictId: number,
  length: number,
  offsets: Int32Array,
  dataBytes: Uint8Array,
  isDelta = false,
): EncapsulatedMessage {
  const offsetsBytes = new Uint8Array(offsets.buffer, offsets.byteOffset, (length + 1) * 4);
  const buffers: EncodedBufferDesc[] = [];
  const parts: Uint8Array[] = [];
  let cursor = 0;

  // Buffer 0: validity (empty -> all valid)
  buffers.push({ offset: cursor, length: 0 });
  parts.push(new Uint8Array(0));

  // Buffer 1: int32 offsets
  buffers.push({ offset: cursor, length: offsetsBytes.byteLength });
  parts.push(offsetsBytes);
  cursor += align8Kernel(offsetsBytes.byteLength | 0);

  // Buffer 2: UTF-8 byte data
  buffers.push({ offset: cursor, length: dataBytes.byteLength });
  parts.push(dataBytes);
  cursor += align8Kernel(dataBytes.byteLength | 0);

  const fb = new FlatBufferBuilder(256);
  const rbOff = buildRecordBatchTable(fb, length, [{ length, nullCount: 0 }], buffers);
  fb.startObject(3);
  fb.addFieldInt64(0, BigInt(dictId), 0n);
  fb.addFieldOffset(1, rbOff);
  fb.addFieldBool(2, isDelta, false);
  const dictBatchOff = fb.endObject();
  const meta = buildMessageBytes(MSG_HEADER_DICTIONARY_BATCH, dictBatchOff, fb, cursor);
  return frameEncapsulatedMessage(meta, parts);
}

function encodeRecordBatchMessage(batch: ArrowRecordBatch): EncapsulatedMessage {
  const nodes: EncodedFieldNode[] = [];
  const buffers: EncodedBufferDesc[] = [];
  const parts: Uint8Array[] = [];
  let cursor = 0;

  const pushBuf = (bytes: Uint8Array): void => {
    buffers.push({ offset: cursor, length: bytes.byteLength });
    parts.push(bytes);
    cursor += align8Kernel(bytes.byteLength | 0);
  };

  for (let i = 0; i < batch.columns.length; i += 1) {
    const col = batch.columns[i];
    nodes.push({ length: col.length, nullCount: col.nullCount });

    // Validity buffer (empty when nullCount === 0)
    if (col.nullCount > 0 && col.validity !== null) {
      const bmpLen = bitmapByteLenKernel(col.length | 0);
      pushBuf(col.validity.subarray(0, bmpLen));
    } else {
      pushBuf(new Uint8Array(0));
    }

    const kind = col.field.type.kind;
    if (kind === 'utf8' || kind === 'binary') {
      const offArr = col.offsets ?? new Int32Array(col.length + 1);
      const offBytes = new Uint8Array(offArr.buffer, offArr.byteOffset, (col.length + 1) * 4);
      const data = col.dataBytes ?? new Uint8Array(0);
      pushBuf(offBytes);
      pushBuf(data);
    } else if (kind === 'large_utf8') {
      const offArr = col.largeOffsets ?? new BigInt64Array(col.length + 1);
      const offBytes = new Uint8Array(offArr.buffer, offArr.byteOffset, (col.length + 1) * 8);
      const data = col.dataBytes ?? new Uint8Array(0);
      pushBuf(offBytes);
      pushBuf(data);
    } else if (kind === 'fixed_size_binary') {
      const bw = col.field.type.byteWidth;
      const data = col.dataBytes ?? new Uint8Array(col.length * bw);
      pushBuf(data.subarray(0, col.length * bw));
    } else if (kind === 'bool') {
      const bmpLen = bitmapByteLenKernel(col.length | 0);
      const vals = col.values instanceof Uint8Array ? col.values.subarray(0, bmpLen) : new Uint8Array(bmpLen);
      pushBuf(vals);
    } else {
      const vals = col.values;
      if (vals === undefined) {
        pushBuf(new Uint8Array(0));
      } else {
        const byteWidth = vals.BYTES_PER_ELEMENT;
        const valBytes = new Uint8Array(vals.buffer, vals.byteOffset, col.length * byteWidth);
        pushBuf(valBytes);
      }
    }
  }

  const fb = new FlatBufferBuilder(512);
  const rbOff = buildRecordBatchTable(fb, batch.numRows, nodes, buffers);
  const meta = buildMessageBytes(MSG_HEADER_RECORD_BATCH, rbOff, fb, cursor);
  return frameEncapsulatedMessage(meta, parts);
}

// ── High-Level IPC Stream & File Encoders ────────────────────────────────────

function concatUint8Arrays(chunks: readonly Uint8Array[]): Uint8Array {
  let total = 0;
  for (let i = 0; i < chunks.length; i += 1) {
    total += chunks[i].byteLength;
  }
  const out = new Uint8Array(total);
  let pos = 0;
  for (let i = 0; i < chunks.length; i += 1) {
    out.set(chunks[i], pos);
    pos += chunks[i].byteLength;
  }
  return out;
}

const EOS_MARKER = new Uint8Array([0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00]);

/**
 * Encode `schema` and zero or more `batches` into a valid Apache Arrow IPC Stream.
 * Automatically emits `DictionaryBatch` frames before any `RecordBatch` that defines/updates dictionaries.
 */
interface EmittedDictState {
  readonly length: number;
  readonly offsets: Int32Array;
  readonly dataBytes: Uint8Array;
  readonly valueToIndex: Map<string, number>;
}

function snapshotDictState(dict: {
  readonly length: number;
  readonly offsets: Int32Array;
  readonly dataBytes: Uint8Array;
}): EmittedDictState {
  const n = dict.length;
  const endByte = dict.offsets[n];
  const offsets = dict.offsets.slice(0, n + 1);
  const dataBytes = dict.dataBytes.slice(0, endByte);
  const valueToIndex = new Map<string, number>();
  for (let i = 0; i < n; i += 1) {
    const s = decodeUtf8Range(dataBytes, offsets[i] ?? 0, offsets[i + 1] ?? 0);
    if (!valueToIndex.has(s)) {
      valueToIndex.set(s, i);
    }
  }
  return { length: n, offsets, dataBytes, valueToIndex };
}

function dictPrefixEquals(
  prev: EmittedDictState,
  cur: { readonly length: number; readonly offsets: Int32Array; readonly dataBytes: Uint8Array },
): boolean {
  if (cur.length < prev.length) return false;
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
      const newIdx = oldIdx >= 0 && oldIdx < remap.length ? remap[oldIdx] : oldIdx;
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

export function encodeRecordBatchesToIpcStream(
  schema: ArrowSchema,
  batches: readonly ArrowRecordBatch[],
  includeEos = true,
): Uint8Array {
  const chunks: Uint8Array[] = [];
  chunks.push(encodeSchemaMessage(schema).bytes);

  const emittedDicts = new Map<number, EmittedDictState>();
  for (let b = 0; b < batches.length; b += 1) {
    const batch = batches[b];
    for (let c = 0; c < batch.columns.length; c += 1) {
      const col = batch.columns[c];
      if (col.field.type.kind === 'dictionary' && col.dictionary !== undefined) {
        const dictId = col.field.type.id;
        assertDictionaryFitsIndexType(dictId, col.field.type.indexType, col.dictionary.length);
        const prev = emittedDicts.get(dictId);
        // Emit non-delta replacement DictionaryBatch whenever dictionary content differs byte-for-byte
        if (prev === undefined || !dictExactEquals(prev, col.dictionary)) {
          chunks.push(
            encodeDictionaryBatchMessage(
              dictId,
              col.dictionary.length,
              col.dictionary.offsets,
              col.dictionary.dataBytes,
              false,
            ).bytes,
          );
          emittedDicts.set(dictId, snapshotDictState(col.dictionary));
        }
      }
    }
    chunks.push(encodeRecordBatchMessage(batch).bytes);
  }
  if (includeEos) {
    chunks.push(EOS_MARKER);
  }
  return concatUint8Arrays(chunks);
}

/**
 * Encode `schema` and zero or more `batches` into a valid Apache Arrow IPC File (`ARROW1` magic + footer).
 */
export function encodeRecordBatchesToIpcFile(schema: ArrowSchema, batches: readonly ArrowRecordBatch[]): Uint8Array {
  const chunks: Uint8Array[] = [];
  const header = new Uint8Array(8);
  header.set(ARROW_MAGIC_BYTES, 0);
  chunks.push(header);
  let offset = 8;

  // Schema message right after header (also supports stream-scanning recovery from offset 8!)
  const schemaMsg = encodeSchemaMessage(schema);
  chunks.push(schemaMsg.bytes);
  offset += schemaMsg.bytes.byteLength;

  const dictBlocks: FileBlockEntry[] = [];
  const rbBlocks: FileBlockEntry[] = [];
  const emittedDicts = new Map<number, EmittedDictState>();

  for (let b = 0; b < batches.length; b += 1) {
    const batch = batches[b];
    let effectiveCols: ArrowColumnData[] | null = null;
    for (let c = 0; c < batch.columns.length; c += 1) {
      const col = batch.columns[c];
      if (col.field.type.kind === 'dictionary' && col.dictionary !== undefined) {
        const dictId = col.field.type.id;
        const indexType = col.field.type.indexType;
        assertDictionaryFitsIndexType(dictId, indexType, col.dictionary.length);
        const prev = emittedDicts.get(dictId);
        if (prev === undefined) {
          const dMsg = encodeDictionaryBatchMessage(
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
          chunks.push(dMsg.bytes);
          offset += dMsg.bytes.byteLength;
          emittedDicts.set(dictId, snapshotDictState(col.dictionary));
        } else if (dictExactEquals(prev, col.dictionary)) {
          // Exact byte-for-byte match: no dictionary batch needed
        } else if (col.dictionary.length > prev.length && dictPrefixEquals(prev, col.dictionary)) {
          // Strict prefix extension: emit Arrow delta dictionary batch
          const deltaCount = col.dictionary.length - prev.length;
          const baseByte = col.dictionary.offsets[prev.length];
          const endByte = col.dictionary.offsets[col.dictionary.length];
          const deltaOffsets = new Int32Array(deltaCount + 1);
          for (let k = 0; k <= deltaCount; k += 1) {
            deltaOffsets[k] = col.dictionary.offsets[prev.length + k] - baseByte;
          }
          const deltaBytes = col.dictionary.dataBytes.subarray(baseByte, endByte);
          const dMsg = encodeDictionaryBatchMessage(dictId, deltaCount, deltaOffsets, deltaBytes, true);
          dictBlocks.push({
            offset,
            metaDataLength: dMsg.metaDataLength,
            bodyLength: dMsg.bodyLength,
          });
          chunks.push(dMsg.bytes);
          offset += dMsg.bytes.byteLength;
          emittedDicts.set(dictId, snapshotDictState(col.dictionary));
        } else {
          // Divergent or same-length replacement dictionary in IPC File format:
          // Arrow IPC Files share one cumulative dictionary per dictId across all record batches,
          // so append unseen entries via a delta DictionaryBatch and remap this batch's indices.
          const maxLen = maxDictionaryLengthForIndex(indexType);
          const remap = new Int32Array(col.dictionary.length);
          const addedSlices: Uint8Array[] = [];
          const nextValueToIndex = new Map<string, number>(prev.valueToIndex);
          let nextIdx = prev.length;
          let addedBytesLen = 0;
          for (let i = 0; i < col.dictionary.length; i += 1) {
            const slice = col.dictionary.dataBytes.subarray(col.dictionary.offsets[i], col.dictionary.offsets[i + 1]);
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
              deltaOffsets[k] = p;
              deltaBytes.set(addedSlices[k], p);
              p += addedSlices[k].byteLength;
            }
            deltaOffsets[addedSlices.length] = p;
            const dMsg = encodeDictionaryBatchMessage(dictId, addedSlices.length, deltaOffsets, deltaBytes, true);
            dictBlocks.push({
              offset,
              metaDataLength: dMsg.metaDataLength,
              bodyLength: dMsg.bodyLength,
            });
            chunks.push(dMsg.bytes);
            offset += dMsg.bytes.byteLength;

            const mergedOffsets = new Int32Array(nextIdx + 1);
            mergedOffsets.set(prev.offsets, 0);
            const prevEndByte = prev.offsets[prev.length];
            for (let k = 1; k <= addedSlices.length; k += 1) {
              mergedOffsets[prev.length + k] = prevEndByte + deltaOffsets[k];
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
    const rbMsg = encodeRecordBatchMessage(effectiveBatch);
    rbBlocks.push({
      offset,
      metaDataLength: rbMsg.metaDataLength,
      bodyLength: rbMsg.bodyLength,
    });
    chunks.push(rbMsg.bytes);
    offset += rbMsg.bytes.byteLength;
  }

  // EOS marker before footer (standard Arrow IPC File v5)
  chunks.push(EOS_MARKER);
  offset += EOS_MARKER.byteLength;

  const footerBytes = buildFooterBytes(schema, dictBlocks, rbBlocks);
  chunks.push(footerBytes);

  const trailer = new Uint8Array(10);
  const trailerDv = new DataView(trailer.buffer);
  trailerDv.setInt32(0, footerBytes.byteLength, true);
  trailer.set(ARROW_MAGIC_BYTES, 4);
  chunks.push(trailer);

  return concatUint8Arrays(chunks);
}

// ── Direct Arena-to-RecordBatch & Arena-to-IPC Encoding (Zero JS-Object Rows) ─

function buildEntryTypeDictionary(): {
  readonly offsets: Int32Array;
  readonly dataBytes: Uint8Array;
  readonly length: number;
} {
  const n = ENTRY_TYPE_NAMES.length;
  const offsets = new Int32Array(n + 1);
  const encoded: Uint8Array[] = [];
  let total = 0;
  for (let i = 0; i < n; i += 1) {
    const b = UTF8_ENCODER.encode(ENTRY_TYPE_NAMES[i]);
    encoded.push(b);
    total += b.byteLength;
    offsets[i + 1] = total;
  }
  const dataBytes = new Uint8Array(total);
  for (let i = 0; i < n; i += 1) {
    dataBytes.set(encoded[i], offsets[i]);
  }
  return { offsets, dataBytes, length: n };
}

/** The entry-type dictionary values. Private to this module: every exported batch carries its own copy. */
const ENTRY_TYPE_DICT = buildEntryTypeDictionary();

/**
 * Snapshot a slice `[startRow .. endRow)` of a `SpanArena` directly into an owned columnar
 * `ArrowRecordBatch` matching the canonical LMAO schema (flush phase).
 * Copies all typed array slices and both dictionaries (the interned strings and the entry-type
 * names), so an exported batch shares no buffer with the arena or with another batch: it is safe
 * to hold, and to mutate, across later arena writes, flushes, `compactAfterFlush()` calls and exports.
 */
export function arenaSliceToRecordBatch(arena: SpanArena, startRow = 0, endRow = arena.rowCount): ArrowRecordBatch {
  const s = startRow | 0;
  const e = endRow | 0;
  const n = Math.max(0, (e - s) | 0);
  const bmpBytes = bitmapByteLenKernel(n);

  // Dictionary IDs: 0=trace_id, 1=entry_type, 2=package_name, 3=package_file, 4=git_sha, 5=message, 6+=dict attrs
  const sharedDict = {
    offsets: arena.strings.offsets.slice(0, arena.strings.count + 1),
    dataBytes: arena.strings.bytes.slice(0, arena.strings.byteLen),
    length: arena.strings.count,
  };

  const fields: ArrowField[] = [
    { name: 'timestamp', type: { kind: 'timestamp', unit: 'ns' }, nullable: false },
    { name: 'trace_id', type: { kind: 'dictionary', id: 0, indexType: 'uint32', valueType: 'utf8' }, nullable: false },
    { name: 'thread_id', type: { kind: 'uint64' }, nullable: false },
    { name: 'span_id', type: { kind: 'uint32' }, nullable: false },
    { name: 'parent_thread_id', type: { kind: 'uint64' }, nullable: true },
    { name: 'parent_span_id', type: { kind: 'uint32' }, nullable: true },
    { name: 'entry_type', type: { kind: 'dictionary', id: 1, indexType: 'uint8', valueType: 'utf8' }, nullable: false },
    {
      name: 'package_name',
      type: { kind: 'dictionary', id: 2, indexType: 'uint32', valueType: 'utf8' },
      nullable: true,
    },
    {
      name: 'package_file',
      type: { kind: 'dictionary', id: 3, indexType: 'uint32', valueType: 'utf8' },
      nullable: true,
    },
    { name: 'git_sha', type: { kind: 'dictionary', id: 4, indexType: 'uint32', valueType: 'utf8' }, nullable: true },
    { name: 'message', type: { kind: 'dictionary', id: 5, indexType: 'uint32', valueType: 'utf8' }, nullable: true },
    { name: 'line', type: { kind: 'uint32' }, nullable: false },
  ];

  const parentValidSlice = new Uint8Array(bmpBytes);
  const parentNulls = sliceValidityBitmapKernel(arena.parentValid, s, n, parentValidSlice);

  const pkgNameValidSlice = new Uint8Array(bmpBytes);
  const pkgNameNulls = sliceValidityBitmapKernel(arena.packageNameValid, s, n, pkgNameValidSlice);

  const pkgFileValidSlice = new Uint8Array(bmpBytes);
  const pkgFileNulls = sliceValidityBitmapKernel(arena.packageFileValid, s, n, pkgFileValidSlice);

  const gitShaValidSlice = new Uint8Array(bmpBytes);
  const gitShaNulls = sliceValidityBitmapKernel(arena.gitShaValid, s, n, gitShaValidSlice);

  const msgValidSlice = new Uint8Array(bmpBytes);
  const msgNulls = sliceValidityBitmapKernel(arena.messageValid, s, n, msgValidSlice);

  const columns: ArrowColumnData[] = [
    {
      field: fields[0],
      length: n,
      nullCount: 0,
      validity: null,
      values: arena.timestamps.slice(s, e),
    },
    {
      field: fields[1],
      length: n,
      nullCount: 0,
      validity: null,
      values: arena.traceIdIds.slice(s, e),
      dictionary: sharedDict,
    },
    {
      field: fields[2],
      length: n,
      nullCount: 0,
      validity: null,
      values: arena.threadIds.slice(s, e),
    },
    {
      field: fields[3],
      length: n,
      nullCount: 0,
      validity: null,
      values: arena.spanIds.slice(s, e),
    },
    {
      field: fields[4],
      length: n,
      nullCount: parentNulls,
      validity: parentNulls > 0 ? parentValidSlice : null,
      values: arena.parentThreadIds.slice(s, e),
    },
    {
      field: fields[5],
      length: n,
      nullCount: parentNulls,
      validity: parentNulls > 0 ? parentValidSlice : null,
      values: arena.parentSpanIds.slice(s, e),
    },
    {
      field: fields[6],
      length: n,
      nullCount: 0,
      validity: null,
      values: arena.entryTypes.slice(s, e),
      dictionary: {
        offsets: ENTRY_TYPE_DICT.offsets.slice(),
        dataBytes: ENTRY_TYPE_DICT.dataBytes.slice(),
        length: ENTRY_TYPE_DICT.length,
      },
    },
    {
      field: fields[7],
      length: n,
      nullCount: pkgNameNulls,
      validity: pkgNameNulls > 0 ? pkgNameValidSlice : null,
      values: arena.packageNameIds.slice(s, e),
      dictionary: sharedDict,
    },
    {
      field: fields[8],
      length: n,
      nullCount: pkgFileNulls,
      validity: pkgFileNulls > 0 ? pkgFileValidSlice : null,
      values: arena.packageFileIds.slice(s, e),
      dictionary: sharedDict,
    },
    {
      field: fields[9],
      length: n,
      nullCount: gitShaNulls,
      validity: gitShaNulls > 0 ? gitShaValidSlice : null,
      values: arena.gitShaIds.slice(s, e),
      dictionary: sharedDict,
    },
    {
      field: fields[10],
      length: n,
      nullCount: msgNulls,
      validity: msgNulls > 0 ? msgValidSlice : null,
      values: arena.messageIds.slice(s, e),
      dictionary: sharedDict,
    },
    {
      field: fields[11],
      length: n,
      nullCount: 0,
      validity: null,
      values: arena.lines.slice(s, e),
    },
  ];

  // Append arena attribute columns as owned copies from flat slabs
  let nextDictId = 6;
  for (let i = 0; i < arena.attrColumns.length; i += 1) {
    const attr = arena.attrColumns[i];
    const attrValidSlice = new Uint8Array(bmpBytes);
    const attrNulls = sliceValidityBitmapKernel(attr.valid, s, n, attrValidSlice);
    const validity = attrNulls > 0 ? attrValidSlice : null;

    switch (attr.kind) {
      case 'dict_u32': {
        const f: ArrowField = {
          name: attr.name,
          type: { kind: 'dictionary', id: nextDictId, indexType: 'uint32', valueType: 'utf8' },
          nullable: true,
        };
        nextDictId += 1;
        fields.push(f);
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          values: attr.u32Values ? attr.u32Values.slice(s, e) : new Uint32Array(n),
          dictionary: sharedDict,
        });
        break;
      }
      case 'utf8': {
        const f: ArrowField = { name: attr.name, type: { kind: 'utf8' }, nullable: true };
        fields.push(f);
        const offsets = new Int32Array(n + 1);
        let totalBytes = 0;
        const ids = attr.u32Values;
        for (let r = 0; r < n; r += 1) {
          if (ids !== undefined && getValidityBitKernel(attrValidSlice, r) !== 0) {
            const sid = ids[s + r] | 0;
            totalBytes += (arena.strings.offsets[sid + 1] - arena.strings.offsets[sid]) | 0;
          }
          offsets[r + 1] = totalBytes;
        }
        const dataBytes = new Uint8Array(totalBytes);
        let pos = 0;
        for (let r = 0; r < n; r += 1) {
          if (ids !== undefined && getValidityBitKernel(attrValidSlice, r) !== 0) {
            const sid = ids[s + r] | 0;
            const slice = arena.strings.bytesOf(sid);
            dataBytes.set(slice, pos);
            pos += slice.byteLength;
          }
        }
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          offsets,
          dataBytes,
        });
        break;
      }
      case 'f64': {
        const f: ArrowField = { name: attr.name, type: { kind: 'float64' }, nullable: true };
        fields.push(f);
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          values: attr.f64Values ? attr.f64Values.slice(s, e) : new Float64Array(n),
        });
        break;
      }
      case 'i64': {
        const f: ArrowField = { name: attr.name, type: { kind: 'int64' }, nullable: true };
        fields.push(f);
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          values: attr.i64Values ? attr.i64Values.slice(s, e) : new BigInt64Array(n),
        });
        break;
      }
      case 'timestamp_ns': {
        const f: ArrowField = {
          name: attr.name,
          type: { kind: 'timestamp', unit: 'ns', timezone: 'UTC' },
          nullable: true,
        };
        fields.push(f);
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          values: attr.i64Values ? attr.i64Values.slice(s, e) : new BigInt64Array(n),
        });
        break;
      }
      case 'u32': {
        const f: ArrowField = { name: attr.name, type: { kind: 'uint32' }, nullable: true };
        fields.push(f);
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          values: attr.u32Values ? attr.u32Values.slice(s, e) : new Uint32Array(n),
        });
        break;
      }
      case 'bool': {
        const f: ArrowField = { name: attr.name, type: { kind: 'bool' }, nullable: true };
        fields.push(f);
        const boolSlice = new Uint8Array(bmpBytes);
        if (attr.boolBitmap !== undefined) {
          sliceValidityBitmapKernel(attr.boolBitmap, s, n, boolSlice);
        }
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          values: boolSlice,
        });
        break;
      }
      case 'fixed_binary': {
        const f: ArrowField = {
          name: attr.name,
          type: { kind: 'fixed_size_binary', byteWidth: attr.byteWidth },
          nullable: true,
        };
        fields.push(f);
        columns.push({
          field: f,
          length: n,
          nullCount: attrNulls,
          validity,
          dataBytes: attr.fixedBytes
            ? attr.fixedBytes.slice(s * attr.byteWidth, e * attr.byteWidth)
            : new Uint8Array(n * attr.byteWidth),
        });
        break;
      }
    }
  }

  return { schema: { fields }, numRows: n, columns };
}

/** Encode a `SpanArena` slice directly to an Apache Arrow IPC Stream. */
export function encodeArenaToIpcStream(
  arena: SpanArena,
  startRow = 0,
  endRow = arena.rowCount,
  includeEos = true,
): Uint8Array {
  const batch = arenaSliceToRecordBatch(arena, startRow, endRow);
  return encodeRecordBatchesToIpcStream(batch.schema, [batch], includeEos);
}

/** Encode a `SpanArena` slice directly to an Apache Arrow IPC File (`ARROW1` magic + footer). */
export function encodeArenaToIpcFile(arena: SpanArena, startRow = 0, endRow = arena.rowCount): Uint8Array {
  const batch = arenaSliceToRecordBatch(arena, startRow, endRow);
  return encodeRecordBatchesToIpcFile(batch.schema, [batch]);
}
