/**
 * `Ok<V, T>` and `Err<E, T>` result classes with fixed-row-1 fluent completion
 * writers and single-lookup prototype/predicate error discrimination.
 */

import type { ResultWriter, WriterState } from '../codegen/fixedPositionWriterGenerator.js';
import type { Result } from '../result.js';
import type { InferSchema, LogSchema } from '../schema/types.js';
import type { CodeErrorClass, CodeErrorInstance } from './code-error.js';

export interface TaggedError<Tag extends string = string> {
  readonly _tag: Tag;
}

export interface TaggedErrorConstructor<T extends TaggedError = TaggedError> {
  readonly _tag: T['_tag'];
  readonly prototype: T;
  readonly [Symbol.hasInstance]: (value: unknown) => boolean;
}

type OkJson<V> = { ok: true; value: V };
type ErrJson<E> = { ok: false; error: E };

export type ErrPredicate<E> = (error: E) => boolean;
export type ErrClassMatcher = (abstract new (...args: never[]) => unknown) & { readonly prototype?: unknown };
export interface CodeErrorPrototypeMatcher {
  readonly prototype: { readonly code: string };
}
export type ErrMatcher<E> =
  TaggedErrorConstructor<TaggedError> | CodeErrorPrototypeMatcher | ErrClassMatcher | ErrPredicate<E>;

type BoundResultWriter<T extends LogSchema, R, E> = ResultWriter<T, R, E>;

function ensureResultWriter<T extends LogSchema, R, E>(
  writer: BoundResultWriter<T, R, E> | undefined,
  state: WriterState | undefined,
): BoundResultWriter<T, R, E> | undefined {
  if (writer || !state) return writer;
  return new state._physicalLayoutPlan.ResultWriterClass<T, R, E>(state);
}

/**
 * @establish Distinguishes plain arrow/function predicates from class/tagged constructors
 * via a single direct `.prototype` property read (zero `Reflect.get`).
 */
function isErrPredicate<E>(value: ErrMatcher<E>): value is ErrPredicate<E> {
  const proto: unknown = value.prototype;
  return proto === undefined || proto === Function.prototype;
}

export const SPAN_COMPLETION_OWNER_ERROR = 'Span callback must return its own ctx.ok() or ctx.err() result';

export class Ok<V, T extends LogSchema = LogSchema> {
  readonly value: V;
  protected readonly _state: WriterState | undefined;
  declare private _writer: BoundResultWriter<T, V, never> | undefined;

  constructor(value: V, state?: WriterState) {
    this.value = value;
    this._state = state;
  }

  _assertOwner(owner: object): void {
    if (this._state !== owner) {
      throw new TypeError(SPAN_COMPLETION_OWNER_ERROR);
    }
  }

  private _resultWriter(): BoundResultWriter<T, V, never> | undefined {
    const writer = ensureResultWriter<T, V, never>(this._writer, this._state);
    if (writer) this._writer = writer;
    return writer;
  }

  get success(): true {
    return true;
  }

  get _tag(): 'ok' {
    return 'ok';
  }

  /** @establish Always narrows `Ok` instances to `Ok<V, T>`. */
  isOk(): this is Ok<V, T> {
    return true;
  }

  isErr(): false;
  isErr<Tag extends TaggedError>(_Tag: TaggedErrorConstructor<Tag>): false;
  isErr<Code extends string, Fields extends object>(_CodeErr: CodeErrorClass<Code, Fields>): false;
  isErr(_predicate?: unknown): false {
    return false;
  }

  get maybeValue(): V {
    return this.value;
  }

  get maybeError(): undefined {
    return undefined;
  }

  map<U>(fn: (value: V) => U): Ok<U, T> {
    return new Ok<U, T>(fn(this.value), this._state);
  }

  mapErr<F>(_fn: (error: never) => F): Ok<V, T> {
    return this;
  }

  flatMap<U, F>(fn: (value: V) => Result<U, F, T>): Result<U, F, T> {
    return fn(this.value);
  }

  unwrapOr<U>(_defaultValue: U): V {
    return this.value;
  }

  unwrapOrElse<U>(_fn: (error: never) => U): V {
    return this.value;
  }

  match<U>(handlers: { ok: (value: V) => U; err: (error: never) => U }): U {
    return handlers.ok(this.value);
  }

  with(attributes: Partial<InferSchema<T>>): this {
    this._resultWriter()?.with(attributes);
    return this;
  }

  message(text: string): this {
    this._resultWriter()?.message(text);
    return this;
  }

  line(lineNumber: number): this {
    this._resultWriter()?.line(lineNumber);
    return this;
  }

  [Symbol.for('nodejs.util.inspect.custom')](): OkJson<V> {
    return { ok: true, value: this.value };
  }

  toJSON(): OkJson<V> {
    return { ok: true, value: this.value };
  }
}

export class Err<E, T extends LogSchema = LogSchema> {
  readonly error: E;
  protected readonly _state: WriterState | undefined;
  declare private _writer: BoundResultWriter<T, never, E> | undefined;

  constructor(error: E, state?: WriterState) {
    this.error = error;
    this._state = state;
  }

  _assertOwner(owner: object): void {
    if (this._state !== owner) {
      throw new TypeError(SPAN_COMPLETION_OWNER_ERROR);
    }
  }

  private _resultWriter(): BoundResultWriter<T, never, E> | undefined {
    const writer = ensureResultWriter<T, never, E>(this._writer, this._state);
    if (writer) this._writer = writer;
    return writer;
  }

  get success(): false {
    return false;
  }

  get _tag(): 'err' {
    return 'err';
  }

  isOk(): false {
    return false;
  }

  /** @establish Always narrows `Err` instances to `Err<E, T>`. */
  isErr(): this is Err<E, T>;
  /** @establish Narrows `Err` instances matching `instanceof Tag`. */
  isErr<Tag extends TaggedError>(Tag: TaggedErrorConstructor<Tag>): this is Err<Tag, T>;
  /** @establish Narrows `Err` instances matching `instanceof CodeErr`. */
  isErr<Code extends string, Fields extends object>(
    CodeErr: CodeErrorClass<Code, Fields>,
  ): this is Err<E & CodeErrorInstance<Code, Fields> & Fields, T>;
  /** @establish Narrows `Err` instances matching `instanceof Class`. */
  isErr<C extends abstract new (...args: never[]) => unknown>(Class: C): this is Err<InstanceType<C>, T>;
  isErr(predicate: (error: E) => boolean): boolean;
  isErr<Tag extends TaggedError, Code extends string, Fields extends object>(
    tagOrPredicate?: TaggedErrorConstructor<Tag> | CodeErrorClass<Code, Fields> | ErrClassMatcher | ErrPredicate<E>,
  ): boolean {
    if (tagOrPredicate === undefined) return true;
    if (isErrPredicate(tagOrPredicate)) {
      return tagOrPredicate(this.error);
    }
    return this.error instanceof tagOrPredicate;
  }

  get maybeValue(): undefined {
    return undefined;
  }

  get maybeError(): E {
    return this.error;
  }

  map<U>(_fn: (value: never) => U): Err<E, T> {
    return this;
  }

  mapErr<F>(fn: (error: E) => F): Err<F, T> {
    return new Err<F, T>(fn(this.error), this._state);
  }

  flatMap<U, F>(_fn: (value: never) => Result<U, F>): Err<E, T> {
    return this;
  }

  unwrapOr<U>(defaultValue: U): U {
    return defaultValue;
  }

  unwrapOrElse<U>(fn: (error: E) => U): U {
    return fn(this.error);
  }

  match<U>(handlers: { ok: (value: never) => U; err: (error: E) => U }): U {
    return handlers.err(this.error);
  }

  with(attributes: Partial<InferSchema<T>>): this {
    this._resultWriter()?.with(attributes);
    return this;
  }

  message(text: string): this {
    this._resultWriter()?.message(text);
    return this;
  }

  line(lineNumber: number): this {
    this._resultWriter()?.line(lineNumber);
    return this;
  }

  [Symbol.for('nodejs.util.inspect.custom')](): ErrJson<E> {
    return { ok: false, error: this.error };
  }

  toJSON(): ErrJson<E> {
    return { ok: false, error: this.error };
  }
}
