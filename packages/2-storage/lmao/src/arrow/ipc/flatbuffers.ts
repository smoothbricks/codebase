// Barrel re-exporting Arrow IPC v5 data model, zero-copy accessors, and FlatBuffers codec (`./flatbuffers/*`).
export { FlatBufferBuilder, FlatBufferReader } from './flatbuffers/codec.js';
export * from './flatbuffers/model.js';
export {
  buildFooterBytes,
  buildMessageBytes,
  buildRecordBatchTable,
  buildSchemaTable,
} from './flatbuffers/schema-builders.js';
