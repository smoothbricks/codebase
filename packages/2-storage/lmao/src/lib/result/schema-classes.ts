/**
 * Schema-bound `OkClass` / `ErrClass` row-1 fluent setter synthesis with 1-slot
 * monomorphic MRU caching and single-time construction verification.
 */

import type { ResultWriterConstructor, WriterState } from '../codegen/fixedPositionWriterGenerator.js';
import type { AnyResult, ErrResult, OkResult } from '../result.js';
import type { LogSchema } from '../schema/types.js';
import { Err, Ok } from './ok-and-err.js';

export type { AnyResult };

export type OkClassConstructor<T extends LogSchema> = new <V>(value: V, state: WriterState) => OkResult<V, T>;
export type ErrClassConstructor<T extends LogSchema> = new <E>(error: E, state: WriterState) => ErrResult<E, T>;

export interface ResultClasses<T extends LogSchema> {
  readonly OkClass: OkClassConstructor<T>;
  readonly ErrClass: ErrClassConstructor<T>;
}

/**
 * @establish Verifies newly synthesized schema-bound `OkClass`/`ErrClass` pairs once
 * on construction (cached pairs skip repeated `Reflect.get` and `instanceof` checks).
 */
function isResultClasses<T extends LogSchema>(value: {
  OkClass: unknown;
  ErrClass: unknown;
}): value is ResultClasses<T> {
  const ok = value.OkClass;
  const err = value.ErrClass;
  return (
    typeof ok === 'function' && ok.prototype instanceof Ok && typeof err === 'function' && err.prototype instanceof Err
  );
}

const resultClassCache = new WeakMap<ResultWriterConstructor, ResultClasses<LogSchema>>();
let lastWriterClass: ResultWriterConstructor | undefined;
let lastResultClasses: ResultClasses<LogSchema> | undefined;

/**
 * @establish Narrows a verified schema-bound `ResultClasses` cache entry to `T`.
 */
function narrowCachedResultClasses<T extends LogSchema>(cached: ResultClasses<LogSchema>): cached is ResultClasses<T> {
  return cached.OkClass.prototype instanceof Ok;
}

export function getResultClasses<T extends LogSchema>(WriterClass: ResultWriterConstructor): ResultClasses<T> {
  if (WriterClass === lastWriterClass && lastResultClasses !== undefined) {
    if (narrowCachedResultClasses<T>(lastResultClasses)) return lastResultClasses;
  }

  let classes = resultClassCache.get(WriterClass);
  if (!classes) {
    class SchemaOk<V> extends Ok<V, T> {
      declare protected readonly _state: WriterState;

      constructor(value: V, state: WriterState) {
        super(value, state);
      }

      override map<U>(fn: (value: V) => U): SchemaOk<U> {
        return new SchemaOk(fn(this.value), this._state);
      }
    }

    class SchemaErr<E> extends Err<E, T> {
      declare protected readonly _state: WriterState;

      constructor(error: E, state: WriterState) {
        super(error, state);
      }

      override mapErr<F>(fn: (error: E) => F): SchemaErr<F> {
        return new SchemaErr(fn(this.error), this._state);
      }
    }

    const descriptors = Object.getOwnPropertyDescriptors(WriterClass.prototype);
    for (const name of Object.keys(descriptors)) {
      if (
        name === 'constructor' ||
        name === 'then' ||
        name === 'value' ||
        name === 'error' ||
        name.startsWith('_') ||
        ((name in Ok.prototype || name in Err.prototype) && name !== 'with' && name !== 'message' && name !== 'line')
      ) {
        delete descriptors[name];
      }
    }
    Object.defineProperties(SchemaOk.prototype, descriptors);
    Object.defineProperties(SchemaErr.prototype, descriptors);
    const pair = { OkClass: SchemaOk, ErrClass: SchemaErr };
    if (!isResultClasses<LogSchema>(pair)) {
      throw new TypeError('Invalid schema-bound Ok/Err constructor pair');
    }
    classes = pair;
    resultClassCache.set(WriterClass, classes);
  }

  lastWriterClass = WriterClass;
  lastResultClasses = classes;
  if (!narrowCachedResultClasses<T>(classes)) {
    throw new TypeError('Invalid schema-bound Ok/Err constructor pair');
  }
  return classes;
}
