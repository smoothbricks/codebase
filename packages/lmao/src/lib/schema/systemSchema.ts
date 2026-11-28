/**
 * System schema - base columns that all modules inherit
 *
 * Per specs/lmao/01h_entry_types_and_logging_primitives.md and 01f_arrow_table_structure.md:
 * - These columns are available in all traces regardless of user schema
 * - The `message` column is UNIFIED for span names, log message templates, exception messages, result messages, and feature flag names
 */

import type {
  EagerCategorySchema,
  LazyCategorySchema,
  LazyNumberSchema,
  LazyTextSchema,
  LazyU64Schema,
} from '@smoothbricks/arrow-builder';
import { S as ArrowS } from '@smoothbricks/arrow-builder';
import { type DefinedLogSchema, defineLogSchema } from './defineLogSchema.js';
import { type Field, LogSchema } from './types.js';

export * from '../../../crates/lmao-core/schema/systemSchema.js';

/**
 * System schema field type - explicit type to avoid Sury's internal brand symbol leaking.
 */
export interface SystemSchemaFieldTypes extends Record<string, Field> {
  message: EagerCategorySchema;
  line: LazyNumberSchema;
  error_code: LazyCategorySchema;
  retry_attempt: LazyNumberSchema;
  retry_delay_ms: LazyNumberSchema;
  exception_stack: LazyTextSchema;
  ff_value: LazyCategorySchema;
  uint64_value: LazyU64Schema;
}

// Use arrow-builder's S directly (not lmao's wrapped version) to get clean types
// that don't include the flag builder methods - this avoids type inference issues.
const messageSchema: EagerCategorySchema = ArrowS.category().eager();
const lineSchema: LazyNumberSchema = ArrowS.number();
const errorCodeSchema: LazyCategorySchema = ArrowS.category();
const retryAttemptSchema: LazyNumberSchema = ArrowS.number();
const retryDelayMsSchema: LazyNumberSchema = ArrowS.number();
const exceptionStackSchema: LazyTextSchema = ArrowS.text();
const ffValueSchema: LazyCategorySchema = ArrowS.category();
const uint64ValueSchema: LazyU64Schema = ArrowS.u64();

/**
 * Raw system schema fields object.
 * Using explicit type annotation to ensure proper type inference.
 */
/**
 * System schema field names - used to filter out system fields when processing user schema
 * These fields are handled separately in Arrow conversion and should not be included
 * in the user attribute columns.
 */
export const SYSTEM_SCHEMA_FIELD_NAMES = new Set([
  'message',
  'line',
  'error_code',
  'retry_attempt',
  'retry_delay_ms',
  'exception_stack',
  'ff_value',
  'uint64_value',
]);

/**
 * Reserved system column names - these correspond to Arrow table columns and cannot be
 * used as user schema field names because they conflict with SpanBuffer properties.
 */
export const RESERVED_SYSTEM_COLUMN_NAMES = new Set([
  // Arrow table columns (exact names)
  'trace_id',
  'thread_id',
  'span_id',
  'parent_thread_id',
  'parent_span_id',
  'timestamp',
  'entry_type',
]);

const systemSchemaFields: SystemSchemaFieldTypes = {
  /**
   * Unified message column - serves different purposes based on entry type.
   *
   * Per specs/lmao/01h_entry_types_and_logging_primitives.md:
   * - span-start, span-ok, span-err: Span name (e.g., 'create-user')
   * - span-exception: Exception message (e.g., 'Connection timeout')
   * - info, debug, warn, error, trace: Log message TEMPLATE (e.g., 'User ${userId} created')
   * - ff-access, ff-usage: Feature flag name (e.g., 'darkMode')
   * - tag: Span name (same as span lifecycle entries)
   *
   * Uses S.category().eager() because:
   * - Message is ALWAYS written for every entry type (span name, log message, etc.)
   * - Eager allocation eliminates null bitmap overhead (never null)
   * - Span names repeat across many traces
   * - Log templates repeat (only values differ)
   * - Flag names repeat across evaluations
   * - Exception messages often repeat (same error types)
   * - String interning provides excellent compression
   *
   * NOTE: Log messages are FORMAT STRINGS, NOT interpolated! The template is stored
   * verbatim, and values go in their own typed columns for queryability.
   */
  message: messageSchema,

  /**
   * Source code line number for this entry.
   *
   * Per specs/lmao/01c_context_flow_and_op_wrappers.md "Line Number System":
   * - Uint16 column (max 65535 lines per file)
   * - TypeScript transformer injects line numbers at compile time
   * - No runtime overhead - just a method call with literal number
   * - Value of 0 means "line number not set"
   *
   * Used for:
   * - Linking trace entries back to source code
   * - Debugging and error analysis
   * - IDE integration for "jump to line"
   */
  line: lineSchema,

  // Error handling
  error_code: errorCodeSchema,
  retry_attempt: retryAttemptSchema,
  retry_delay_ms: retryDelayMsSchema,
  exception_stack: exceptionStackSchema,

  // Feature flags (ffName is now part of unified `message` column)
  ff_value: ffValueSchema, // Can be boolean, string, or number as string

  /**
   * uint64 value column for metrics and user .uint64() API.
   *
   * Per specs/lmao/01f_arrow_table_structure.md:
   * - Metric values (counts, durations in nanoseconds)
   * - User large integers via .uint64() fluent method
   * - Sparse data (only rows that need uint64)
   *
   * Uses S.u64() (lazy BigUint64Array) because:
   * - Most trace rows don't have a uint64 value
   * - Only metrics rows and entries where .uint64() is called
   * - Zero overhead for rows that don't use it
   */
  uint64_value: uint64ValueSchema,
};

/**
 * Base system schema that all modules inherit.
 * Wrapped with defineLogSchema for validation and extension support.
 */
export const systemSchema: DefinedLogSchema<SystemSchemaFieldTypes> = defineLogSchema(systemSchemaFields);

/**
 * Merge system schema with user schema
 * System columns are always included, user schema extends them
 *
 * Warns if user schema conflicts with system schema fields or reserved column names.
 */
export function mergeWithSystemSchema<T extends Record<string, unknown>>(userSchema: T): SystemSchemaFieldTypes & T {
  // Check for conflicts between user schema and system schema
  // Use fieldNames to get only actual field names, not ColumnSchema properties or methods
  const systemKeys = new Set(systemSchema._columnNames);
  const reservedKeys = RESERVED_SYSTEM_COLUMN_NAMES;
  const userKeys = userSchema instanceof LogSchema ? userSchema._columnNames : Object.keys(userSchema);
  const userFields = userSchema instanceof LogSchema ? userSchema.fields : userSchema;

  const conflictingSystemKeys = userKeys.filter((key) => {
    // Only check if it's a schema field (not a method like validate/parse/extend)
    const value = userFields[key];
    return systemKeys.has(key) && typeof value !== 'function';
  });

  const conflictingReservedKeys = userKeys.filter((key) => {
    const value = userFields[key];
    return reservedKeys.has(key) && typeof value !== 'function';
  });

  if (conflictingSystemKeys.length > 0) {
    throw new Error(
      `User schema conflicts with system schema fields: ${conflictingSystemKeys.join(', ')}\n` +
        'System schema fields are reserved and cannot be overridden.\n' +
        `System fields: ${Array.from(systemKeys).join(', ')}`,
    );
  }

  if (conflictingReservedKeys.length > 0) {
    throw new Error(
      `User schema cannot include reserved system column names: ${conflictingReservedKeys.join(', ')}\n` +
        '   These names conflict with SpanBuffer properties that correspond to Arrow table columns.\n' +
        `   Reserved names: ${Array.from(reservedKeys).join(', ')}`,
    );
  }

  // Spread .fields to get the actual schema field definitions
  // (spreading systemSchema directly would spread class instance properties like _fieldNames, not schema fields)
  const merged: SystemSchemaFieldTypes & T = {
    ...systemSchema.fields,
    ...userFields,
  };
  return merged;
}
