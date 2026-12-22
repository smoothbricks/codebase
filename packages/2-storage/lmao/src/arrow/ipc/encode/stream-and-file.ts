// Single-allocation Apache Arrow IPC v5 Stream & File encoders backed by slab frame planning.
// Zero external runtime dependencies, zero `node:*` imports.

import type { Aspect, MinByteLength, NonEmpty } from '@smoothbricks/aspects';
import { ARROW_MAGIC_BYTES, type ArrowColumnData, type ArrowRecordBatch, type ArrowSchema } from '../flatbuffers.js';
import {
  assertDictionaryFitsIndexType,
  borrowDictState,
  dictExactEquals,
  dictPrefixEquals,
  getEmittedDictState,
  reconcileFileDictionaryDelta,
  resetDictTracker,
  setEmittedDictState,
} from './dict-tracker.js';
import {
  buildPlannedFileFooterView,
  EOS_MARKER,
  frameTotalLengthAt,
  planDictionaryBatchFrame,
  planRecordBatchFrame,
  planSchemaFrame,
  recordDictFileBlock,
  recordRbFileBlock,
  resetEncodePlanArena,
  writePlannedFrames,
} from './message-planner.js';

/**
 * Encode `schema` and zero or more `batches` into a valid Apache Arrow IPC Stream in a single output allocation.
 */
export function encodeRecordBatchesToIpcStream(
  schema: ArrowSchema,
  batches: readonly ArrowRecordBatch[],
  includeEos = true,
): Uint8Array {
  resetEncodePlanArena();
  resetDictTracker();
  try {
    const schemaFrame = planSchemaFrame(schema);
    let totalBytes = frameTotalLengthAt(schemaFrame);

    for (let b = 0; b < batches.length; b += 1) {
      const batch = batches[b];
      if (batch === undefined) continue;
      const cols = batch.columns;
      for (let c = 0; c < cols.length; c += 1) {
        const col = cols[c];
        if (col !== undefined && col.field.type.kind === 'dictionary' && col.dictionary !== undefined) {
          const dictId = col.field.type.id;
          assertDictionaryFitsIndexType(dictId, col.field.type.indexType, col.dictionary.length);
          const prev = getEmittedDictState(dictId);
          if (prev === undefined || !dictExactEquals(prev, col.dictionary)) {
            const dFrame = planDictionaryBatchFrame(
              dictId,
              col.dictionary.length,
              col.dictionary.offsets,
              col.dictionary.dataBytes,
              false,
            );
            totalBytes += frameTotalLengthAt(dFrame);
            setEmittedDictState(dictId, borrowDictState(col.dictionary));
          }
        }
      }
      const rbFrame = planRecordBatchFrame(batch);
      totalBytes += frameTotalLengthAt(rbFrame);
    }

    if (includeEos) {
      totalBytes += EOS_MARKER.byteLength;
    }

    const out = new Uint8Array(totalBytes);
    const dv = new DataView(out.buffer);
    const pos = writePlannedFrames(out, dv, 0);
    if (includeEos) {
      out.set(EOS_MARKER, pos);
    }
    return out;
  } finally {
    resetEncodePlanArena();
    resetDictTracker();
  }
}

/** @establish MinByteLength, NonEmpty */
function isArrowFileOutput(bytes: Uint8Array): bytes is Aspect<Uint8Array, MinByteLength<18> | NonEmpty> {
  return bytes.byteLength >= 18;
}

/**
 * Encode `schema` and zero or more `batches` into a valid Apache Arrow IPC File (`ARROW1` magic + footer)
 * in a single output allocation.
 */
export function encodeRecordBatchesToIpcFile(
  schema: ArrowSchema,
  batches: readonly ArrowRecordBatch[],
): Aspect<Uint8Array, MinByteLength<18> | NonEmpty> {
  resetEncodePlanArena();
  resetDictTracker();
  try {
    let offset = 8; // 6B "ARROW1" + 2B zero pad
    const schemaFrame = planSchemaFrame(schema, true);
    offset += frameTotalLengthAt(schemaFrame);

    for (let b = 0; b < batches.length; b += 1) {
      const batch = batches[b];
      if (batch === undefined) continue;
      let effectiveCols: ArrowColumnData[] | null = null;
      const cols = batch.columns;
      for (let c = 0; c < cols.length; c += 1) {
        const col = cols[c];
        if (col !== undefined && col.field.type.kind === 'dictionary' && col.dictionary !== undefined) {
          const dict = col.dictionary;
          const dictId = col.field.type.id;
          const indexType = col.field.type.indexType;
          assertDictionaryFitsIndexType(dictId, indexType, dict.length);
          const prev = getEmittedDictState(dictId);
          if (prev === undefined) {
            const dFrame = planDictionaryBatchFrame(dictId, dict.length, dict.offsets, dict.dataBytes, false);
            recordDictFileBlock(offset, dFrame);
            offset += frameTotalLengthAt(dFrame);
            setEmittedDictState(dictId, borrowDictState(dict));
          } else if (dictExactEquals(prev, dict)) {
            // Exact byte-for-byte match: no dictionary batch needed
          } else if (dict.length > prev.length && dictPrefixEquals(prev, dict)) {
            const deltaCount = dict.length - prev.length;
            const baseByte = dict.offsets[prev.length] ?? 0;
            const endByte = dict.offsets[dict.length] ?? baseByte;
            const deltaOffsets = new Int32Array(deltaCount + 1);
            for (let k = 0; k <= deltaCount; k += 1) {
              deltaOffsets[k] = (dict.offsets[prev.length + k] ?? baseByte) - baseByte;
            }
            const deltaBytes = dict.dataBytes.subarray(baseByte, endByte);
            const dFrame = planDictionaryBatchFrame(dictId, deltaCount, deltaOffsets, deltaBytes, true);
            recordDictFileBlock(offset, dFrame);
            offset += frameTotalLengthAt(dFrame);
            const nextState = borrowDictState(dict);
            nextState.valueToIndex = prev.valueToIndex;
            setEmittedDictState(dictId, nextState);
          } else {
            const reconciled = reconcileFileDictionaryDelta(col, dictId, indexType, prev, dict, offset);
            offset = reconciled.nextOffset;
            if (effectiveCols === null) {
              effectiveCols = cols.slice();
            }
            effectiveCols[c] = reconciled.remappedCol;
          }
        }
      }
      const effectiveBatch: ArrowRecordBatch =
        effectiveCols === null ? batch : { schema: batch.schema, numRows: batch.numRows, columns: effectiveCols };
      const rbFrame = planRecordBatchFrame(effectiveBatch);
      recordRbFileBlock(offset, rbFrame);
      offset += frameTotalLengthAt(rbFrame);
    }

    const eosPos = offset;
    offset += EOS_MARKER.byteLength;

    const footerView = buildPlannedFileFooterView(schema);
    const footerByteLen = footerView.byteLength;
    const footerPos = offset;
    const trailerPos = footerPos + footerByteLen;
    const totalBytes = trailerPos + 10;

    const out = new Uint8Array(totalBytes);
    const dv = new DataView(out.buffer);
    out.set(ARROW_MAGIC_BYTES, 0);
    writePlannedFrames(out, dv, 8);
    out.set(EOS_MARKER, eosPos);
    out.set(footerView, footerPos);
    dv.setInt32(trailerPos, footerByteLen, true);
    out.set(ARROW_MAGIC_BYTES, trailerPos + 4);
    if (!isArrowFileOutput(out)) {
      throw new RangeError('Arrow IPC file envelope shorter than 18 bytes');
    }
    return out;
  } finally {
    resetEncodePlanArena();
    resetDictTracker();
  }
}
