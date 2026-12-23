/**
 * Out-of-constructor bound capability factories and fast prototype-cached
 * runtime guards for `SpanContext`.
 *
 * Moving bound closure allocation out of `SpanContextImpl.constructor` prevents
 * JSC/V8 from emitting `op_create_lexical_environment` inside the constructor
 * body when `hasScope` or `hasResult` is disabled, and avoids capturing unused
 * constructor parameters when enabled.
 */

import type { WriterState } from '../codegen/fixedPositionWriterGenerator.js';
import type { ScopeUpdate } from '../codegen/spanLoggerGenerator.js';
import { Blocked } from '../errors/Blocked.js';
import type { ErrResult, OkResult } from '../result.js';
import type { LogSchema } from '../schema/types.js';
import { extractSpanIdentity } from '../traceId.js';
import type { SpanBuffer } from '../types.js';
import { isThreadSpanView } from '../wasm/threadSpanView.js';
import { SPAN_CONTEXT_MARKER, SpanContextBase } from './base-class.js';

export interface OkResultConstructor<T extends LogSchema> {
  new <V>(value: V, writerState: WriterState): OkResult<V, T>;
}

export interface ErrResultConstructor<T extends LogSchema> {
  new <E>(error: E, writerState: WriterState): ErrResult<E, T>;
}

export interface ScopeCapableLogger<T extends LogSchema> {
  _setScope(attributes: ScopeUpdate<T> | Record<never, never>): void;
}

/** @establish Coerces a plan-returned child context carrier to a non-null object. */
export function ensureContextCarrier<V>(value: V, self: object): object {
  if (Object.is(value, self)) return self;
  if (value === undefined) return {};
  if (value === null || typeof value !== 'object') {
    throw new TypeError(
      `Child context builder expected object or undefined, got ${value === null ? 'object' : typeof value}`,
    );
  }
  return value;
}

export function createBoundSetScopeFn<T extends LogSchema>(
  host: { readonly _spanBuffer: SpanBuffer<T> },
  spanLogger: ScopeCapableLogger<T>,
): (attributes: ScopeUpdate<T> | null) => void {
  const emptyScope: Record<never, never> = {};
  return (attributes: ScopeUpdate<T> | null): void => {
    const resolved = attributes ?? emptyScope;
    spanLogger._setScope(resolved);
    const spanBuffer = host._spanBuffer;
    if (isThreadSpanView(spanBuffer)) {
      spanBuffer.syncScope(resolved);
    }
  };
}

export function createBoundOkFn<T extends LogSchema>(
  host: WriterState,
  OkClass: OkResultConstructor<T>,
): <V>(value: V) => OkResult<V, T> {
  return <V>(value: V): OkResult<V, T> => new OkClass<V>(value, host);
}

export function createBoundErrFn<T extends LogSchema>(
  host: WriterState & { readonly _spanBuffer: SpanBuffer<T> },
  ErrClass: ErrResultConstructor<T>,
): <E>(error: E) => ErrResult<E, T> {
  return <E>(error: E): ErrResult<E, T> => {
    if (error instanceof Blocked && error.origin === undefined) {
      error.bindOrigin(extractSpanIdentity(host._spanBuffer));
    }
    return new ErrClass<E>(error, host);
  };
}

let lastSpanContextProto: object | null = null;

/** @establish Checks whether an arbitrary value carries the `SpanContextBase` prototype or `SPAN_CONTEXT_MARKER` brand. */
export function hasSpanContextBrand(value: unknown): boolean {
  if (typeof value !== 'object' || value === null) return false;
  const proto = Reflect.getPrototypeOf(value);
  if (proto !== null && proto === lastSpanContextProto) return true;
  if (
    value instanceof SpanContextBase ||
    (SPAN_CONTEXT_MARKER in value && Reflect.get(value, SPAN_CONTEXT_MARKER) === true)
  ) {
    if (proto !== null && proto !== Object.prototype && Reflect.get(proto, SPAN_CONTEXT_MARKER) === true) {
      lastSpanContextProto = proto;
    }
    return true;
  }
  return false;
}
