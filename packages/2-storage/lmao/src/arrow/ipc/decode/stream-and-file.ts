// Apache Arrow IPC v5 Stream, File, and Auto-Detecting Decoders with single-DataView reader reuse,
// reusable multi-batch projection plans, and zero-allocation Footer Block vector traversal.
// Zero `node:*` imports.

import type { Int32 } from '@smoothbricks/aspects';
import {
  countNullsKernel,
  IPC_ERR_INVALID_ALIGNMENT,
  IPC_ERR_INVALID_CONTINUATION,
  IPC_ERR_INVALID_FOOTER,
  IPC_ERR_INVALID_MAGIC,
  IPC_ERR_NEGATIVE_META_LEN,
  IPC_ERR_TRUNCATED_HEADER,
  IPC_ERR_TRUNCATED_METADATA,
  validateArrowFileMagicKernel,
  validateIpcFrameHeaderKernel,
} from '../../kernels.js';
import {
  type ArrowDecodeOptions,
  type ArrowDecodeResult,
  arrowErr,
  type ArrowIpcError,
  arrowOk,
  type ArrowRecordBatch,
  type ArrowResult,
  type ArrowSchema,
  type FileBlockEntry,
  FlatBufferReader,
  MSG_HEADER_DICTIONARY_BATCH,
  MSG_HEADER_RECORD_BATCH,
  MSG_HEADER_SCHEMA,
} from '../flatbuffers.js';
import { type DecodedDict, decodeDictionaryBatch, decodeRecordBatchWithPlan } from './batch-decoder.js';
import { type CompiledDecodePlan, compileDecodePlan, decodeSchemaTable } from './schema-decoder.js';

const SHARED_READER = new FlatBufferReader();
const TWO_POW_32 = 4_294_967_296;
const SHARED_BLOCK: FileBlockEntry = { offset: 0, metaDataLength: 0, bodyLength: 0 };

function readDvSafeInt64(dv: DataView, absPos: number): number {
  const hi = dv.getInt32(absPos + 4, true);
  const lo = dv.getUint32(absPos, true);
  return hi === 0 ? lo : hi * TWO_POW_32 + lo;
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
 */
export function decodeArrowIpcStream(
  bytes: Uint8Array,
  options: ArrowDecodeOptions = {},
  startOffset = 0,
): ArrowResult<ArrowDecodeResult> {
  const dv = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const fb = SHARED_READER;
  let offset = startOffset | 0;
  let schema: ArrowSchema | null = null;
  let plan: CompiledDecodePlan | null = null;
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
      offset += 8;
      break;
    }

    const metaStart = offset + 8;
    const metaEnd = metaStart + hdrRes;
    fb.resetWindow(bytes, dv, metaStart, hdrRes);
    const root = fb.rootTable();
    if (root === null) {
      return arrowErr('INVALID_FLATBUFFER', `corrupt Message FlatBuffer at offset ${offset}`, offset);
    }
    const headerType = fb.getUint8(root, 1, 0);
    const headerTable = fb.getTable(root, 2);
    const bodyLen = fb.getSafeInt64(root, 3, 0);
    if (bodyLen < 0 || bodyLen > bytes.byteLength) {
      if (schema !== null && bodyLen > bytes.byteLength - metaEnd && bodyLen < 1 << 30) {
        return arrowOk({
          format: 'stream',
          schema,
          batches,
          bytesConsumed: offset,
          truncatedTail: true,
          tailError: {
            code: 'TRUNCATED_BODY',
            message: `truncated IPC message body at offset ${offset}: need ${bodyLen} bytes`,
            offset,
          },
        });
      }
      return arrowErr('INVALID_FLATBUFFER', `invalid Message bodyLength=${bodyLen} at offset ${offset}`, offset);
    }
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
      plan = compileDecodePlan(schema, options.includedColumns);
    } else if (headerType === MSG_HEADER_DICTIONARY_BATCH) {
      if (schema === null) {
        return arrowErr('INVALID_SCHEMA', `DictionaryBatch arrived before Schema at offset ${offset}`, offset);
      }
      const dictRes = decodeDictionaryBatch(fb, headerTable, body, dictionaries);
      if (!dictRes.ok) return dictRes;
    } else if (headerType === MSG_HEADER_RECORD_BATCH) {
      if (plan === null) {
        return arrowErr('INVALID_SCHEMA', `RecordBatch arrived before Schema at offset ${offset}`, offset);
      }
      const rbRes = decodeRecordBatchWithPlan(plan, fb, headerTable, body, dictionaries);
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

function locateBlockVector(
  fb: FlatBufferReader,
  footerRoot: number,
  footerStart: number,
  fieldIdx: number,
  dv: DataView,
): { readonly absDataPos: number; readonly count: number; readonly err: ArrowIpcError | null } {
  const vecPos = fb.getVectorDataPos(footerRoot, fieldIdx);
  if (vecPos < 0) return { absDataPos: 0, count: 0, err: null };
  const vecLen = fb.readUint32At(vecPos);
  const dataPos = vecPos + 4;
  if (dataPos + vecLen * 24 > fb.len) {
    return {
      absDataPos: 0,
      count: 0,
      err: { code: 'INVALID_FOOTER', message: 'Footer Block vector exceeds FlatBuffer bounds' },
    };
  }
  const absDataPos = footerStart + dataPos;
  for (let i = 0; i < vecLen; i += 1) {
    const p = absDataPos + i * 24;
    const off = readDvSafeInt64(dv, p);
    const metaLen = dv.getInt32(p + 8, true);
    const bodyLen = readDvSafeInt64(dv, p + 16);
    if (off < 8 || metaLen < 8 || bodyLen < 0 || off + metaLen + bodyLen > footerStart) {
      return {
        absDataPos: 0,
        count: 0,
        err: {
          code: 'BUFFER_OUT_OF_BOUNDS',
          message: `Footer Block[${i}] out of bounds (off=${off}, meta=${metaLen}, body=${bodyLen})`,
        },
      };
    }
  }
  return { absDataPos, count: vecLen, err: null };
}

function bindBlockIntoReader(
  bytes: Uint8Array,
  dv: DataView,
  fb: FlatBufferReader,
  block: FileBlockEntry,
): { readonly headerType: number; readonly headerTable: number; readonly err: ArrowIpcError | null } {
  const off = block.offset;
  const cont = dv.getInt32(off, true);
  const metaOff = cont === -1 ? off + 8 : off + 4;
  const metaSize = cont === -1 ? dv.getInt32(off + 4, true) : cont;
  if (metaSize <= 0 || metaOff + metaSize > off + block.metaDataLength) {
    return {
      headerType: 0,
      headerTable: 0,
      err: {
        code: 'INVALID_FLATBUFFER',
        message: `block metadata length ${metaSize} invalid at offset ${off}`,
        offset: off,
      },
    };
  }
  fb.resetWindow(bytes, dv, metaOff, metaSize);
  const root = fb.rootTable();
  if (root === null) {
    return {
      headerType: 0,
      headerTable: 0,
      err: { code: 'INVALID_FLATBUFFER', message: `corrupt block Message FlatBuffer at offset ${off}`, offset: off },
    };
  }
  const headerType = fb.getUint8(root, 1, 0);
  const headerTable = fb.getTable(root, 2);
  if (headerTable === null) {
    return {
      headerType: 0,
      headerTable: 0,
      err: { code: 'INVALID_FLATBUFFER', message: `block Message missing header table at offset ${off}`, offset: off },
    };
  }
  return { headerType, headerTable, err: null };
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
  const fb = SHARED_READER;
  fb.resetWindow(bytes, dv, footerStart, footerSize);
  const footerRoot = fb.rootTable();
  if (footerRoot === null) {
    return arrowErr('INVALID_FOOTER', 'corrupt Arrow IPC Footer FlatBuffer');
  }
  const schemaTable = fb.getTable(footerRoot, 1);
  if (schemaTable === null) {
    return arrowErr('INVALID_FOOTER', 'Arrow IPC Footer missing Schema table');
  }
  const schemaRes = decodeSchemaTable(fb, schemaTable);
  if (!schemaRes.ok) return schemaRes;
  const schema = schemaRes.value;

  const dictVec = locateBlockVector(fb, footerRoot, footerStart, 2, dv);
  if (dictVec.err !== null) return { ok: false, error: dictVec.err };
  const rbVec = locateBlockVector(fb, footerRoot, footerStart, 3, dv);
  if (rbVec.err !== null) return { ok: false, error: rbVec.err };

  const plan = compileDecodePlan(schema, options.includedColumns);
  const dictionaries = new Map<number, DecodedDict>();
  const batches: ArrowRecordBatch[] = [];
  const blk: { offset: number; metaDataLength: number; bodyLength: number } = {
    offset: SHARED_BLOCK.offset,
    metaDataLength: SHARED_BLOCK.metaDataLength,
    bodyLength: SHARED_BLOCK.bodyLength,
  };

  for (let i = 0; i < dictVec.count; i += 1) {
    const p = dictVec.absDataPos + i * 24;
    blk.offset = readDvSafeInt64(dv, p);
    blk.metaDataLength = dv.getInt32(p + 8, true);
    blk.bodyLength = readDvSafeInt64(dv, p + 16);
    const bound = bindBlockIntoReader(bytes, dv, fb, blk);
    if (bound.err !== null) return { ok: false, error: bound.err };
    if (bound.headerType !== MSG_HEADER_DICTIONARY_BATCH) {
      return arrowErr('INVALID_FOOTER', `Footer dictionary block ${i} is not a DictionaryBatch`);
    }
    const bodyStart = blk.offset + blk.metaDataLength;
    const dRes = decodeDictionaryBatch(
      fb,
      bound.headerTable,
      bytes.subarray(bodyStart, bodyStart + blk.bodyLength),
      dictionaries,
    );
    if (!dRes.ok) return dRes;
  }

  for (let i = 0; i < rbVec.count; i += 1) {
    const p = rbVec.absDataPos + i * 24;
    blk.offset = readDvSafeInt64(dv, p);
    blk.metaDataLength = dv.getInt32(p + 8, true);
    blk.bodyLength = readDvSafeInt64(dv, p + 16);
    const bound = bindBlockIntoReader(bytes, dv, fb, blk);
    if (bound.err !== null) return { ok: false, error: bound.err };
    if (bound.headerType !== MSG_HEADER_RECORD_BATCH) {
      return arrowErr('INVALID_FOOTER', `Footer recordBatch block ${i} is not a RecordBatch`);
    }
    const bodyStart = blk.offset + blk.metaDataLength;
    const rbRes = decodeRecordBatchWithPlan(
      plan,
      fb,
      bound.headerTable,
      bytes.subarray(bodyStart, bodyStart + blk.bodyLength),
      dictionaries,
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
 * incremental Arrow IPC File whose footer was truncated mid-append).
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

export function countValidityNulls(bitmap: Uint8Array, rowCount: number): number {
  return countNullsKernel(bitmap, rowCount | 0);
}
