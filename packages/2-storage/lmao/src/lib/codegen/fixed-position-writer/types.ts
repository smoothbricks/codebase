import type { SchemaEnumLookupDescriptor } from '../../enumMetadata.js';
import type { InferSchema, LogSchema } from '../../schema/types.js';
import type { TimestampAppendPrimitive } from '../../traceRoot.js';
import type { AnySpanBuffer } from '../../types.js';

/** Extension methods injected into a generated fixed-position writer class. */
export interface FixedPositionWriterExtension {
  methods?: string;
}

/**
 * TagWriter interface - fluent setter API for span-start attributes (row 0)
 */
export type TagWriter<T extends LogSchema> = {
  /**
   * Bulk set multiple attributes at once.
   */
  with(attributes: Partial<InferSchema<T>>): TagWriter<T>;
  /**
   * Set the reserved `uint64_value` column for this span-start row.
   */
  uint64_value(value: bigint): TagWriter<T>;
} & {
  /**
   * Individual attribute setters - each returns `this` for chaining.
   */
  [K in keyof InferSchema<T>]: (value: InferSchema<T>[K]) => TagWriter<T>;
};

/** SpanContext-owned hot writer state shared by logger, tag, and result writers. */
export interface WriterState {
  /** Immutable span root used by fixed row 0/1 writers. */
  readonly _spanBuffer: AnySpanBuffer;
  /** Mutable active buffer used by append writers and updated on overflow. */
  _buffer: AnySpanBuffer;
  /** Plan-bound timestamp append operand retained by the SpanContext. */
  readonly _appendLogEntry: TimestampAppendPrimitive;
  readonly _physicalLayoutPlan: {
    readonly ResultWriterClass: ResultWriterConstructor;
    readonly enumLookup: SchemaEnumLookupDescriptor;
  };
  /** Append one dynamic row, centralizing overflow and active-buffer updates. */
  _appendWriterEntry(entryType: number): number;
}

/** Result-row writer with schema-specific fluent setters. */
export type ResultWriter<T extends LogSchema, R = unknown, E = unknown> = {
  /** Phantom parameters preserve the public generic contract without duplicating result values. */
  readonly _resultType?: R;
  readonly _errorType?: E;
  with(attributes: Partial<InferSchema<T>>): ResultWriter<T, R, E>;
  message(text: string): ResultWriter<T, R, E>;
  line(lineNumber: number): ResultWriter<T, R, E>;
  uint64_value(value: bigint): ResultWriter<T, R, E>;
} & {
  // WHY exclude the open string index: a wildcard schema cannot promise every
  // named setter. That signature collides with the writer's own methods and
  // makes concrete Ok/Err values invariant through their private cached writer.
  // System methods win over schema fields at runtime; reflect that here too.
  [
    K in keyof InferSchema<T> as string extends K
      ? never
      : K extends 'with' | 'message' | 'line' | 'uint64_value' | '_resultType' | '_errorType'
        ? never
        : K
  ]: (value: InferSchema<T>[K]) => ResultWriter<T, R, E>;
};

export type TagWriterConstructor<T extends LogSchema> = new (state: WriterState) => TagWriter<T>;

export type ResultWriterConstructor = new <T extends LogSchema = LogSchema, R = unknown, E = unknown>(
  state: WriterState,
) => ResultWriter<T, R, E>;
