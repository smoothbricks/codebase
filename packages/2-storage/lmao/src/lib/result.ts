/**
 * Public facade and variance-preserving conditional inference types for `Ok`,
 * `Err`, `Result`, schema-bound row-1 result setters, and `defineCodeError`
 * (`./result/*`).
 */

import { type CodeErrorClass, type CodeErrorInstance, defineCodeError, errorCodeOf } from './result/code-error.js';
import {
  Err,
  Ok,
  SPAN_COMPLETION_OWNER_ERROR,
  type TaggedError,
  type TaggedErrorConstructor,
} from './result/ok-and-err.js';
import {
  type ErrClassConstructor,
  getResultClasses,
  type OkClassConstructor,
  type ResultClasses,
} from './result/schema-classes.js';
import type { InferSchema, LogSchema } from './schema/types.js';

export {
  type CodeErrorClass,
  type CodeErrorInstance,
  defineCodeError,
  Err,
  type ErrClassConstructor,
  errorCodeOf,
  getResultClasses,
  Ok,
  type OkClassConstructor,
  type ResultClasses,
  SPAN_COMPLETION_OWNER_ERROR,
  type TaggedError,
  type TaggedErrorConstructor,
};

/** Union type for Result. Invocation ownership is checked at runtime. */
export type Result<V, E, T extends LogSchema = LogSchema> = Ok<V, T> | Err<E, T>;

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- inference wildcard by design.
export type InferResult<S, E> = Result<S, E, any>;

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- inference wildcard by design.
export type AnyResult = Result<any, any, any>;

// eslint-disable-next-line @typescript-eslint/no-empty-object-type, @typescript-eslint/no-wrapper-object-types -- Enumerate Object protocol keys, not wrapper values.
type ResultMember = keyof Ok<unknown> | keyof Err<unknown> | keyof Object | 'then' | `_${string}`;

export type OkResult<V, T extends LogSchema = LogSchema> = {
  with(attributes: Partial<InferSchema<T>>): OkResult<V, T>;
  message(text: string): OkResult<V, T>;
  line(lineNumber: number): OkResult<V, T>;
  uint64_value(value: bigint): OkResult<V, T>;
  map<U>(fn: (value: V) => U): OkResult<U, T>;
  mapErr<F>(fn: (error: never) => F): OkResult<V, T>;
  flatMap<R extends AnyResult>(fn: (value: V) => R): R;
} & Ok<V, T> & {
    [K in keyof InferSchema<T> as string extends K ? never : K extends ResultMember ? never : K]: (
      value: InferSchema<T>[K],
    ) => OkResult<V, T>;
  };

export type ErrResult<E, T extends LogSchema = LogSchema> = {
  with(attributes: Partial<InferSchema<T>>): ErrResult<E, T>;
  message(text: string): ErrResult<E, T>;
  line(lineNumber: number): ErrResult<E, T>;
  uint64_value(value: bigint): ErrResult<E, T>;
  map<U>(fn: (value: never) => U): ErrResult<E, T>;
  mapErr<F>(fn: (error: E) => F): ErrResult<F, T>;
  flatMap<U, F>(fn: (value: never) => Result<U, F>): ErrResult<E, T>;
} & Err<E, T> & {
    [K in keyof InferSchema<T> as string extends K ? never : K extends ResultMember ? never : K]: (
      value: InferSchema<T>[K],
    ) => ErrResult<E, T>;
  };

export type ResultSuccess<R> = R extends InferResult<infer S, unknown> ? S : never;
export type PromiseResultSuccess<R> = R extends Promise<InferResult<infer S, unknown>> ? S : never;
export type ExtractSuccess<R> = ResultSuccess<R> | PromiseResultSuccess<R>;
export type ResultError<R> = R extends InferResult<unknown, infer E> ? E : never;
export type PromiseResultError<R> = R extends Promise<InferResult<unknown, infer E>> ? E : never;
export type ExtractError<R> = ResultError<R> | PromiseResultError<R>;
