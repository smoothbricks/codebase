/**
 * Package metadata constants and checked boundary admission helpers.
 *
 * Admission helpers always execute a genuine runtime predicate — this module
 * intentionally provides no unchecked cast or brand-forging escape hatch.
 */

/** Canonical package specifier for `@smoothbricks/aspects`. */
export const ASPECT_PACKAGE_NAME = '@smoothbricks/aspects';

/** Specification version of the aspect brand and admission contract. */
export const ASPECT_SPEC_VERSION = 1;

/** @establish A sound runtime predicate narrowing `T` to an aspect-bearing subtype `U`. */
export type AspectGuard<T, U extends T> = (value: T) => value is U;

/**
 * Checked boundary admission helper.
 *
 * Evaluates `guard(value)` at runtime and returns the narrowed value `U` on
 * success, or throws a `RangeError` on failure. Never performs an unchecked cast.
 */
export function assertAspect<T, U extends T>(
  value: T,
  guard: AspectGuard<T, U>,
  message = 'Aspect admission check failed',
): U {
  if (!guard(value)) {
    throw new RangeError(message);
  }
  return value;
}

/**
 * Non-throwing checked boundary admission helper.
 *
 * Evaluates `guard(value)` at runtime and returns the narrowed value `U`,
 * or `undefined` if the predicate does not hold.
 */
export function narrowAspect<T, U extends T>(value: T, guard: AspectGuard<T, U>): U | undefined {
  if (!guard(value)) {
    return undefined;
  }
  return value;
}

/** Structured diagnostic payload returned by total aspect validation on failure. */
export interface AspectValidationError<Code extends string = string> {
  readonly code: Code;
  readonly operation: string;
  readonly subject: string;
  readonly message: string;
}

/** Successful outcome of a total boundary validation returning an aspect-branded value. */
export interface AspectOk<T> {
  readonly ok: true;
  readonly value: T;
}

/** Failed outcome of a total boundary validation carrying structured error diagnostics. */
export interface AspectErr<Code extends string = string> {
  readonly ok: false;
  readonly error: AspectValidationError<Code>;
}

/** Total discriminated-union validation result (zero exceptions, zero dependencies). */
export type AspectResult<T, Code extends string = string> = AspectOk<T> | AspectErr<Code>;

/**
 * Total non-throwing checked boundary admission helper returning a typed `AspectResult`.
 *
 * Evaluates `guard(value)` at runtime and returns `{ ok: true, value }` on success,
 * or `{ ok: false, error }` with structured diagnostic fields on failure.
 */
export function validateAspect<T, U extends T, Code extends string = string>(
  value: T,
  guard: AspectGuard<T, U>,
  error: AspectValidationError<Code>,
): AspectResult<U, Code> {
  if (!guard(value)) {
    return { ok: false, error };
  }
  return { ok: true, value };
}
