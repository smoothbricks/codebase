import type { CheckFree, NoThrow, Steady } from '@smoothbricks/aspects';

/**
 * Branded timestamp types for compile-time safety between precision domains.
 *
 * All timestamps are native JS primitives (bigint or number) with phantom type brands.
 * No runtime overhead -- branding is purely a TypeScript construct.
 */

// Inline Brand to avoid circular dependencies.
// Phantom brand pattern for compile-time safety.
declare const __brand: unique symbol;
type Brand<T, B> = T & { readonly [__brand]: B };

/** @checkfree */
function brandBigint<B>(value: bigint): NoThrow<CheckFree<Steady<Brand<bigint, B>>>>;
function brandBigint(value: bigint): bigint {
  return value;
}

/** @checkfree */
function brandNumber<B>(value: number): NoThrow<CheckFree<Steady<Brand<number, B>>>>;
function brandNumber(value: number): number {
  return value;
}

/** Bigint microseconds since epoch -- canonical timestamp */
export type EpochMicros = Brand<bigint, 'EpochMicros'>;

/** Constructor. Currency-style: `EpochMicros(value)` */
/** @checkfree */
export function EpochMicros(value: bigint): NoThrow<CheckFree<Steady<EpochMicros>>> {
  return brandBigint<'EpochMicros'>(value);
}

/** Bigint nanoseconds since epoch -- the unit of an Arrow `Timestamp(ns)` and of a span's clock */
export type EpochNanos = Brand<bigint, 'EpochNanos'>;

/** Constructor */
/** @checkfree */
export function EpochNanos(value: bigint): NoThrow<CheckFree<Steady<EpochNanos>>> {
  return brandBigint<'EpochNanos'>(value);
}
/** Number milliseconds since epoch -- JS Date.getTime() domain */
export type EpochMillis = Brand<number, 'EpochMillis'>;

/** Constructor */
/** @checkfree */
export function EpochMillis(value: number): NoThrow<CheckFree<Steady<EpochMillis>>> {
  return brandNumber<'EpochMillis'>(value);
}

/** Number seconds since epoch -- the Unix `time_t` domain */
export type EpochSeconds = Brand<number, 'EpochSeconds'>;

/** Constructor */
/** @checkfree */
export function EpochSeconds(value: number): NoThrow<CheckFree<Steady<EpochSeconds>>> {
  return brandNumber<'EpochSeconds'>(value);
}
