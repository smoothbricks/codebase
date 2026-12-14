/**
 * LogSchema class for logging-specific schema functionality
 *
 * Implements the ColumnSchema shape from arrow-builder directly (without generic class inheritance so
 * static TypeScript compilers such as `scriptc` can lower `LogSchema` without erased generic base layouts)
 * and carries the owning library name under which a field's identity is written.
 */

import type { ColumnEntry, ColumnSchema } from '@smoothbricks/arrow-builder';
import type { SchemaFields } from './types.js';

/** The library name of a log schema that names none: it traces, and publishes no field list. */
export const UNNAMED_LIBRARY = 'log';

/**
 * LogSchema class - columnar log schema with owning library identity.
 *
 * To compose or extend a schema with additional fields, use `extendSchema(base, extension)`.
 *
 * @template T - The schema fields type (SchemaFields)
 */
export class LogSchema<T extends SchemaFields = SchemaFields> implements ColumnSchema<T> {
  /** The schema fields object - readonly reference with exact type */
  readonly fields: T;

  /** Cached column names (computed once at construction) */
  readonly _columnNames: readonly string[];

  /** Cached column entries as [columnName, field] tuples */
  readonly _columns: readonly ColumnEntry[];

  /** The library whose fields these are. */
  readonly library: string;

  constructor(fields: T, library: string = UNNAMED_LIBRARY) {
    this.fields = fields;
    this._columnNames = Object.keys(fields);
    this._columns = this._columnNames.map((name): ColumnEntry => [name, fields[name]]);
    this.library = library;
  }

  /** Number of columns in the schema */
  get _columnCount(): number {
    return this._columnNames.length;
  }

  /**
   * Check if this is a LogSchema instance
   *
   * Used for type guards and instanceof checks
   */
  static isLogSchema(value: unknown): value is LogSchema {
    return value instanceof LogSchema;
  }
}

/**
 * Type guard to check if a value is a LogSchema instance
 *
 * @param value - Value to check
 * @returns True if value is a LogSchema instance
 */
export function isLogSchema(value: unknown): value is LogSchema {
  return LogSchema.isLogSchema(value);
}
