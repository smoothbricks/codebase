/**
 * Barrel export for single-walk SpanBuffer tree conversion to Arrow columns
 * with shared dictionaries and word/byte-at-a-time SWAR scope-attribute filling.
 */

export { type BuiltSpanTreeColumns, convertSpanTreeToColumns } from './shared-dict-table/convert-tree.js';
