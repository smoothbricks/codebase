/**
 * Public facade and TypeScript types for `SpanLogger` runtime code generation
 * (`./span-logger-generator/*`).
 */

import { resolveEnumLookupDescriptor, type SchemaEnumLookupDescriptor } from '../enumMetadata.js';
import type { MessageLayoutFamily, MessagePhysicalLayout } from '../runtimeHint.js';
import type { InferSchema, LogSchema } from '../schema/types.js';
import type { AnySpanBuffer } from '../types.js';
import type { WriterState } from './fixedPositionWriterGenerator.js';
import { lookupOrBuildSpanLoggerClass } from './span-logger-generator/compile-and-cache.js';
import { SPAN_LOGGER_HELPERS } from './span-logger-generator/helpers.js';

export { SPAN_LOGGER_HELPERS };

export interface BaseSpanLogger<T extends LogSchema> {
  info(message: string): FluentLogEntry<T>;
  info(template: string, fields: Partial<InferSchema<T>>): FluentLogEntry<T>;
  debug(message: string): FluentLogEntry<T>;
  warn(message: string): FluentLogEntry<T>;
  warn(template: string, fields: Partial<InferSchema<T>>): FluentLogEntry<T>;
  error(message: string): FluentLogEntry<T>;
  error(template: string, fields: Partial<InferSchema<T>>): FluentLogEntry<T>;
  trace(message: string): FluentLogEntry<T>;
}

export type FluentLogEntry<T extends LogSchema> = {
  with(attributes: Partial<InferSchema<T>>): FluentLogEntry<T>;
  line(lineNumber: number): FluentLogEntry<T>;
  error_code(code: string): FluentLogEntry<T>;
  exception_stack(stack: string): FluentLogEntry<T>;
  ff_value(value: string): FluentLogEntry<T>;
  uint64_value(value: bigint): FluentLogEntry<T>;
  info(message: string): FluentLogEntry<T>;
  info(template: string, fields: Partial<InferSchema<T>>): FluentLogEntry<T>;
  debug(message: string): FluentLogEntry<T>;
  warn(message: string): FluentLogEntry<T>;
  warn(template: string, fields: Partial<InferSchema<T>>): FluentLogEntry<T>;
  error(message: string): FluentLogEntry<T>;
  error(template: string, fields: Partial<InferSchema<T>>): FluentLogEntry<T>;
  trace(message: string): FluentLogEntry<T>;
} & {
  [K in keyof InferSchema<T>]: (value: InferSchema<T>[K]) => FluentLogEntry<T>;
};

export type SpanLoggerImpl<T extends LogSchema> = {
  info(message: string): FluentLogEntry<T>;
  info(template: string, fields: Partial<InferSchema<T>>): FluentLogEntry<T>;
  debug(message: string): FluentLogEntry<T>;
  warn(message: string): FluentLogEntry<T>;
  warn(template: string, fields: Partial<InferSchema<T>>): FluentLogEntry<T>;
  error(message: string): FluentLogEntry<T>;
  error(template: string, fields: Partial<InferSchema<T>>): FluentLogEntry<T>;
  trace(message: string): FluentLogEntry<T>;
  _infoTemplate(vocabularyIndex: number): FluentLogEntry<T>;
  _debugTemplate(vocabularyIndex: number): FluentLogEntry<T>;
  _warnTemplate(vocabularyIndex: number): FluentLogEntry<T>;
  _errorTemplate(vocabularyIndex: number): FluentLogEntry<T>;
  _traceTemplate(vocabularyIndex: number): FluentLogEntry<T>;
  readonly scope: AnySpanBuffer['_scopeValues'];
  _setScope(attributes: ScopeUpdate<T>): void;
  _prefillScopedAttributesOn(buffer: AnySpanBuffer): void;
} & {
  [K in keyof InferSchema<T>]: (value: InferSchema<T>[K]) => FluentLogEntry<T>;
};

export type SpanLoggerConstructor<T extends LogSchema> = new (state: WriterState) => SpanLoggerImpl<T>;

export type ScopeUpdate<T extends LogSchema> = {
  [K in keyof InferSchema<T>]?: InferSchema<T>[K] | null;
};

/**
 * @establish Verifies that the materialized value is a SpanLogger constructor function.
 */
function isSpanLoggerConstructor<T extends LogSchema>(value: unknown): value is SpanLoggerConstructor<T> {
  return typeof value === 'function';
}

export function createSpanLoggerClass<T extends LogSchema>(
  schema: T,
  messageLayoutFamily: MessageLayoutFamily = 'mixed',
  messagePhysicalLayout: MessagePhysicalLayout = 'current',
  eagerColumns: readonly string[] = [],
  enumLookup: SchemaEnumLookupDescriptor = resolveEnumLookupDescriptor(schema),
): SpanLoggerConstructor<T> {
  const ctor = lookupOrBuildSpanLoggerClass(
    schema,
    messageLayoutFamily,
    messagePhysicalLayout,
    eagerColumns,
    enumLookup,
  );
  if (!isSpanLoggerConstructor<T>(ctor)) {
    throw new Error('Invalid cached SpanLogger constructor');
  }
  return ctor;
}

export function createSpanLogger<T extends LogSchema>(schema: T, state: WriterState): SpanLoggerImpl<T> {
  return new (createSpanLoggerClass(schema))(state);
}
