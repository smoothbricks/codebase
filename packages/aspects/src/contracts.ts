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

/** A sound runtime predicate narrowing `T` to an aspect-bearing subtype `U`. */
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
