/**
 * Callable `defineCodeError(code)` factory with hidden-class backing constructor
 * (`this === undefined` fast path) and single-property-read `errorCodeOf(error)`.
 */

export interface CodeErrorInstance<Code extends string, _Fields extends object> {
  readonly code: Code;
}

export interface CodeErrorClass<Code extends string, Fields extends object> {
  (fields: Fields): CodeErrorInstance<Code, Fields> & Fields;
  readonly prototype: { readonly code: Code };
}

interface ErrorCodeCarrier {
  readonly code?: unknown;
  readonly _tag?: unknown;
}

export function defineCodeError<Code extends string>(code: Code) {
  return <Fields extends object = Record<string, never>>(): CodeErrorClass<Code, Fields> => {
    class BackingCodeError implements CodeErrorInstance<Code, Fields> {
      declare readonly code: Code;
    }

    Object.defineProperty(BackingCodeError.prototype, 'code', {
      value: code,
      writable: false,
      enumerable: true,
      configurable: false,
    });

    const CodeError: CodeErrorClass<Code, Fields> = function (
      this: (CodeErrorInstance<Code, Fields> & Fields) | undefined,
      fields: Fields,
    ): CodeErrorInstance<Code, Fields> & Fields {
      if (this === undefined || !(this instanceof CodeError)) {
        return Object.assign(new BackingCodeError(), fields);
      }
      return Object.assign(this, fields);
    };

    Object.defineProperty(CodeError, 'prototype', {
      value: BackingCodeError.prototype,
      writable: false,
    });

    return CodeError;
  };
}

/**
 * Extracts `error.code` or `error._tag` in a single direct property access per field
 * (avoiding double prototype walks from `'code' in error && typeof error.code === 'string'`).
 */
export function errorCodeOf(error: unknown): string | undefined {
  if (error === null || typeof error !== 'object') return undefined;
  const carrier: ErrorCodeCarrier = error;
  const code = carrier.code;
  if (typeof code === 'string') return code;
  const tag = carrier._tag;
  if (typeof tag === 'string') return tag;
  return undefined;
}
