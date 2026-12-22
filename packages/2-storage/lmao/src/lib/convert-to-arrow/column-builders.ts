/**
 * Shared Arrow column and single-batch column-list builders for SpanBuffer conversion.
 *
 * Modularized into `./column-builders/`:
 * - `layout-and-scope.ts`: cached Flechette scalar singletons, schema partition cache, and scope readers
 * - `message-column.ts`: buffer-hoisted `packed-row-headers` / local / global message column builder
 * - `identity-and-meta.ts`: single-pass identity, timestamp, entry_type, and shared-zero metadata dictionary builders
 * - `schema-columns.ts`: binary, enum, category, text, numeric, boolean, and `convertBuffersToColumns` assembly
 */

export {
  buildEntryTypeColumn,
  buildNonDictIdentityColumns,
  buildPerBufferDictColumn,
  buildTimestampColumn,
  canBorrowEntryTypeChunks,
} from './column-builders/identity-and-meta.js';
export {
  type BuiltArrowColumn,
  type BuiltMessageColumn,
  type BuiltMetadataColumns,
  ensureValidPrefixBitmap,
  getBooleanScopeValue,
  getNumberScopeValue,
  getStringScopeValue,
  indexTypeForCount,
  laneOfField,
  populatedSystemSchemaFields,
  type RemapsByBuffer,
  resolveColumnName,
} from './column-builders/layout-and-scope.js';
export { buildMessageColumn } from './column-builders/message-column.js';
export {
  appendSchemaFieldColumns,
  buildBinaryColumnFromBuffers,
  convertBuffersToColumns,
} from './column-builders/schema-columns.js';
