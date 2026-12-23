/**
 * Barrel export for Pass-2 shared-dictionary and typed-lane user attribute
 * Arrow column materializers (`./user-columns/*`).
 */

export { appendUserSchemaColumns } from './user-columns/enum-u64-and-dispatch.js';
export type { PlannedUserColumn } from './user-columns/string-dict-columns.js';
