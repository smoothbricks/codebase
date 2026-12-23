import type { StorageLane } from '@smoothbricks/arrow-builder';
import type { EnumLookupDescriptor, SchemaEnumLookupDescriptor } from '../../enumMetadata.js';
import type { MessageLayoutFamily, MessagePhysicalLayout } from '../../runtimeHint.js';
import type { VocabularyGeneration } from '../../vocabularyRegistry.js';

/** Structural type of SPAN_LOGGER_HELPERS (kept local to avoid an import cycle). */
export interface SpanLoggerRuntimeHelpers {
  normalizeOperationalTemplate: (template: string) => string;
  setNullBit: (bitmap: Uint8Array, idx: number) => void;
  decodeVocabularyMessage: (generation: VocabularyGeneration, denseIndex: number) => string;
  fillNullBitmapRange: (bitmap: Uint8Array, startIdx: number, endIdx: number) => void;
  fillBooleanBitmapRange: (bitmap: Uint8Array, startIdx: number, endIdx: number, value: boolean) => void;
}

/**
 * How a schema column's storage is allocated and guarded (mirrors
 * arrow-builder's ColumnAccessMode for the state-bound writer surface):
 * - eager: allocated in the buffer constructor, no null bitmap
 * - preallocated: allocated in the buffer constructor WITH a null bitmap
 * - lazy: allocated on first public-getter access
 */
export type SpanLoggerColumnMode = 'eager' | 'preallocated' | 'lazy';

/** One schema column of the SpanLogger plan. */
export interface SpanLoggerColumnPlan {
  readonly name: string;
  readonly schemaType: StorageLane | undefined;
  readonly mode: SpanLoggerColumnMode;
}

/**
 * Pure-data description of one generated SpanLogger class, shared by the
 * compiled renderer and this closure materializer.
 */
export interface SpanLoggerPlan {
  readonly columns: readonly SpanLoggerColumnPlan[];
  readonly messageLayoutFamily: MessageLayoutFamily;
  readonly messagePhysicalLayout: MessagePhysicalLayout;
  readonly helpers: SpanLoggerRuntimeHelpers;
  readonly enumLookup: SchemaEnumLookupDescriptor;
}

export type EnumEncodeFn = EnumLookupDescriptor['encode'];

export type NumericColumnLane = Float64Array | Int32Array | Uint32Array | Uint16Array | Uint8Array | number[];
export type BigIntColumnLane = BigUint64Array | BigInt64Array | bigint[];
export type StringColumnLane = (string | null | undefined)[];
export type BinaryColumnLane = (Uint8Array | object | string | number | boolean | bigint | null | undefined)[];

/** Concrete closed view of fixed system and message lanes on a SpanBuffer. */
export interface SpanBufferView {
  _writeIndex: number;
  _capacity: number;
  _scopeValues?: object;
  _vocabularyGeneration: VocabularyGeneration;
  readonly _isThreadView?: true;
  message?: (pos: number, val: string) => unknown;
  line?: (pos: number, val: number) => unknown;
  _commitStaticTemplate?: (fakeIndex: number, vocabularyIndex: number) => void;
  _writeLogSystemField?: (name: string, fakeIndex: number, value: string | bigint | null | undefined) => void;
  message_values?: (string | null | undefined)[];
  _messageIds?: Uint8Array | Uint16Array | Uint32Array;
  _logHeaders?: Uint32Array;
  _rowHeaders?: Uint32Array;
  line_values?: Float64Array | number[];
  line_nulls?: Uint8Array;
  error_code_values?: (string | null | undefined)[];
  error_code_nulls?: Uint8Array;
  exception_stack_values?: (string | null | undefined)[];
  exception_stack_nulls?: Uint8Array;
  ff_value_values?: (string | null | undefined)[];
  ff_value_nulls?: Uint8Array;
  uint64_value_values?: BigUint64Array | bigint[];
  uint64_value_nulls?: Uint8Array;
}

/** The SpanContext-owned writer state every generated method dereferences. */
export interface WriterStateView {
  _buffer: SpanBufferView;
  readonly _physicalLayoutPlan: { encodeLocalMessage(vocabularyIndex: number): number };
  _appendWriterEntry(entryType: number): number;
}

/** Structural view of a closure-composed logger instance used by closures. */
export interface LoggerInstance {
  _state: WriterStateView;
  with?: (this: LoggerInstance, attributes: object) => LoggerInstance;
}

export interface CallableLaneGetter<L> {
  call(thisArg: SpanBufferView): L;
}

export interface CallableBufferColumnSetter {
  call<V>(thisArg: SpanBufferView, pos: number, val: V): unknown;
}

export const METHOD_DESCRIPTOR = { writable: true, configurable: true, enumerable: false } as const;
export const ACCESSOR_DESCRIPTOR = { configurable: true, enumerable: false } as const;

export function bitmapOf(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) return value;
  throw new TypeError('Expected a Uint8Array bitmap lane');
}

export function numericLaneOf(value: unknown): NumericColumnLane {
  if (
    value instanceof Float64Array ||
    value instanceof Uint8Array ||
    value instanceof Uint16Array ||
    value instanceof Uint32Array ||
    value instanceof Int32Array ||
    Array.isArray(value)
  ) {
    return value;
  }
  throw new TypeError('Expected a numeric column lane');
}

export function bigIntLaneOf(value: unknown): BigIntColumnLane {
  if (value instanceof BigUint64Array || value instanceof BigInt64Array || Array.isArray(value)) {
    return value;
  }
  throw new TypeError('Expected a BigUint64 column lane');
}

export function stringLaneOf(value: unknown): StringColumnLane {
  if (Array.isArray(value)) return value;
  throw new TypeError('Expected a string array column lane');
}

export function binaryLaneOf(value: unknown): BinaryColumnLane {
  if (Array.isArray(value)) return value;
  throw new TypeError('Expected an array column lane');
}
