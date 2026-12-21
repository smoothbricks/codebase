// Portable TypeScript Apache Arrow IPC Stream + File codec barrel (`src/arrow/ipc/*`).
// Zero external runtime dependencies, zero `node:*` imports.

export { arenaSliceToRecordBatch, encodeArenaToIpcFile, encodeArenaToIpcStream } from './ipc/arena-bridge.js';
export { countValidityNulls, decodeArrowIpcAuto, decodeArrowIpcFile, decodeArrowIpcStream } from './ipc/decode.js';
export { encodeRecordBatchesToIpcFile, encodeRecordBatchesToIpcStream, encodeSchemaIpcMessage } from './ipc/encode.js';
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
