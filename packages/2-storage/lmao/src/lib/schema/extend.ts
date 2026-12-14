/**
 * Schema extension utilities for composing tag attribute schemas
 *
 * This enables building complex schemas from smaller, reusable pieces:
 * - Base attributes (requestId, userId, etc.)
 * - HTTP-specific attributes (httpStatus, httpMethod, etc.)
 * - Database-specific attributes (dbQuery, dbDuration, etc.)
 * - Custom domain attributes
 */

import { LogSchema } from './LogSchema.js';
import type { SchemaFields } from './types.js';

export function extendSchema<T extends SchemaFields, U extends SchemaFields>(
  base: LogSchema<T>,
  extension: U,
): LogSchema<T & U>;
export function extendSchema<T extends SchemaFields, U extends SchemaFields>(base: T, extension: U): T & U;

/**
 * Merge two log schemas with conflict detection.
 *
 * Performs a shallow merge preserving field declaration order and validates that
 * extension field names do not conflict with existing base fields. When `base` is
 * a `LogSchema`, returns a new `LogSchema` preserving `base.library`.
 *
 * @example
 * ```typescript
 * const base = defineLogSchema({ requestId: S.category() });
 * const combined = extendSchema(base, {
 *   httpStatus: S.number(),
 *   httpMethod: S.enum(['GET', 'POST']),
 * });
 * ```
 *
 * @param base - Base log schema (`LogSchema` or plain fields record)
 * @param extension - Additional attributes to add
 * @returns Merged schema
 * @throws Error if field names conflict
 */
export function extendSchema<U extends SchemaFields>(
  base: LogSchema | SchemaFields,
  extension: U,
): LogSchema | SchemaFields {
  const isLog = base instanceof LogSchema;
  const baseFields = isLog ? base.fields : base;
  const baseKeyList = isLog ? base._columnNames : Object.keys(baseFields);
  const baseKeys = new Set<string>(baseKeyList);
  const extensionKeyList = Object.keys(extension);

  for (const key of extensionKeyList) {
    if (baseKeys.has(key)) {
      throw new Error(
        `Schema conflict: attribute '${key}' already exists in base schema. ` +
          `Base schema has: ${baseKeyList.join(', ')}`,
      );
    }
  }

  const merged: SchemaFields = {};
  for (const key of baseKeyList) {
    merged[key] = baseFields[key];
  }
  for (const key of extensionKeyList) {
    merged[key] = extension[key];
  }
  if (isLog) {
    return new LogSchema(merged, base.library);
  }
  return merged;
}
