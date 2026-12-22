// Barrel export for slab-planned Apache Arrow IPC v5 Stream & File encoders (`./encode/*`).
export { encodeSchemaIpcMessage } from './encode/message-planner.js';
export { encodeRecordBatchesToIpcFile, encodeRecordBatchesToIpcStream } from './encode/stream-and-file.js';
