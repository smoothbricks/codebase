// Apache Arrow IPC v5 Stream, File, and Auto-Detecting Decoders with single-DataView reader reuse.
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
import { type DecodedDict, decodeDictionaryBatch, decodeRecordBatch, decodeSchemaTable } from './schema-and-columns.js';

const SHARED_READER = new FlatBufferReader();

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

  const readBlockList = (fieldIdx: number): ArrowResult<FileBlockEntry[]> => {
    const vecPos = fb.getVectorDataPos(footerRoot, fieldIdx);
    if (vecPos < 0) return arrowOk([]);
    const vecLen = fb.readUint32At(vecPos);
    const dataPos = vecPos + 4;
    if (dataPos + vecLen * 24 > fb.len) {
      return arrowErr('INVALID_FOOTER', 'Footer Block vector exceeds FlatBuffer bounds');
    }
    const out: FileBlockEntry[] = [];
    for (let i = 0; i < vecLen; i += 1) {
      const p = dataPos + i * 24;
      const off = fb.readSafeInt64At(p);
      const metaLen = fb.readInt32At(p + 8);
      const bodyLen = fb.readSafeInt64At(p + 16);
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

  const bindBlockMessage = (
    block: FileBlockEntry,
  ): ArrowResult<{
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
    fb.resetWindow(bytes, dv, metaOff, metaSize);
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
    return arrowOk({ headerType, headerTable, body });
  };

  for (let i = 0; i < dictBlocksRes.value.length; i += 1) {
    const blk = dictBlocksRes.value[i];
    if (blk === undefined) continue;
    const parsed = bindBlockMessage(blk);
    if (!parsed.ok) return parsed;
    if (parsed.value.headerType !== MSG_HEADER_DICTIONARY_BATCH) {
      return arrowErr('INVALID_FOOTER', `Footer dictionary block ${i} is not a DictionaryBatch`);
    }
    const dRes = decodeDictionaryBatch(fb, parsed.value.headerTable, parsed.value.body, dictionaries);
    if (!dRes.ok) return dRes;
  }

  for (let i = 0; i < rbBlocksRes.value.length; i += 1) {
    const blk = rbBlocksRes.value[i];
    if (blk === undefined) continue;
    const parsed = bindBlockMessage(blk);
    if (!parsed.ok) return parsed;
    if (parsed.value.headerType !== MSG_HEADER_RECORD_BATCH) {
      return arrowErr('INVALID_FOOTER', `Footer recordBatch block ${i} is not a RecordBatch`);
    }
    const rbRes = decodeRecordBatch(
      schema,
      fb,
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
