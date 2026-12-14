/**
 * Scalar numeric domain aliases, integer aspect tags, and function claim wrappers.
 *
 * Re-exports standard `@scriptc/types` contract aliases (`Int32`, `NoThrow`,
 * `Immutable`, `Acyclic`, `AcyclicObject`, `ProgramLifetime`) so `scriptc`
 * follows the alias provenance natively without any compiler-side coupling.
 * All definitions are pure type-level contracts with zero runtime footprint.
 */

export type { Acyclic, AcyclicObject, Immutable, Int32, NoThrow, ProgramLifetime } from '@scriptc/types';

import type { Aspect } from './brands.js';

// ── Additional Scalar Domain Aliases ─────────────────────────────────────────

/** Unsigned 32-bit integer (`0..4294967295`). */
export type UInt32 = number;

/** Signed 64-bit integer represented as `bigint`. */
export type Int64 = bigint;

/** Unsigned 64-bit integer represented as `bigint`. */
export type UInt64 = bigint;

/** Non-negative exact IEEE-754 safe integer (`0..Number.MAX_SAFE_INTEGER`). */
export type SafeUInt53 = number;

// ── Numeric Refinement Aspect Tags ───────────────────────────────────────────

/** Proves an integer divisor or magnitude is strictly non-zero (`v !== 0`). */
export type NonZero = 'NonZero';

/** Proves a numeric value is non-negative (`v >= 0`). */
export type NonNegative = 'NonNegative';

/** Nominal domain tag distinguishing byte counts from other non-negative safe integers. */
export type ByteCountTag = 'ByteCount';

/** Nominal domain tag distinguishing millisecond durations from other non-negative safe integers. */
export type DurationMsTag = 'DurationMs';

/** Non-negative exact IEEE-754 safe-integer byte count (`0 <= v <= Number.MAX_SAFE_INTEGER`). */
export type ByteCount = Aspect<SafeUInt53, NonNegative | ByteCountTag>;

/** Strictly positive exact IEEE-754 safe-integer byte count (`1 <= v <= Number.MAX_SAFE_INTEGER`). */
export type NonZeroByteCount = Aspect<SafeUInt53, NonNegative | NonZero | ByteCountTag>;

/** Non-negative exact IEEE-754 safe-integer duration in milliseconds (`0 <= v <= Number.MAX_SAFE_INTEGER`). */
export type DurationMs = Aspect<SafeUInt53, NonNegative | DurationMsTag>;

/** Strictly positive exact IEEE-754 safe-integer duration in milliseconds (`1 <= v <= Number.MAX_SAFE_INTEGER`). */
export type NonZeroDurationMs = Aspect<SafeUInt53, NonNegative | NonZero | DurationMsTag>;

/**
 * Verifies that `value` is a non-negative exact safe integer byte count
 * (`0 <= value <= Number.MAX_SAFE_INTEGER`).
 *
 * @establish NonNegative, ByteCount
 */
export function isByteCount(value: number): value is ByteCount {
  return Number.isSafeInteger(value) && value >= 0;
}

/**
 * Verifies that `value` is a strictly positive exact safe integer byte count
 * (`1 <= value <= Number.MAX_SAFE_INTEGER`).
 *
 * @establish NonNegative, NonZero, ByteCount
 */
export function isNonZeroByteCount(value: number): value is NonZeroByteCount {
  return Number.isSafeInteger(value) && value > 0;
}

/**
 * Verifies that `value` is a non-negative exact safe integer duration in milliseconds
 * (`0 <= value <= Number.MAX_SAFE_INTEGER`).
 *
 * @establish NonNegative, DurationMs
 */
export function isDurationMs(value: number): value is DurationMs {
  return Number.isSafeInteger(value) && value >= 0;
}

/**
 * Verifies that `value` is a strictly positive exact safe integer duration in milliseconds
 * (`1 <= value <= Number.MAX_SAFE_INTEGER`).
 *
 * @establish NonNegative, NonZero, DurationMs
 */
export function isNonZeroDurationMs(value: number): value is NonZeroDurationMs {
  return Number.isSafeInteger(value) && value > 0;
}

/**
 * Verifies that `value` is an `Int32` inside the closed interval `[min, max]`.
 *
 * @establish BoundedInt
 */
export function isBoundedInt<Min extends number, Max extends number>(
  value: number,
  min: Min,
  max: Max,
): value is Aspect<number, BoundedInt<Min, Max>> {
  return (value | 0) === value && (min | 0) === min && (max | 0) === max && value >= min && value <= max;
}

/** Proves an integer lies within the closed interval `[Min, Max]`. */
export type BoundedInt<Min extends number, Max extends number> = `BoundedInt(${Min},${Max})`;

/** Proves an unsigned integer fits in `W` bits (`0 <= v < 2^W`). */
export type BitWidth<W extends number> = `BitWidth(${W})`;

/** Proves residual bit width after factoring out constant bits is at most `W` bits. */
export type ResidualBitWidth<W extends number> = `ResidualBitWidth(${W})`;

// ── Additional Function Claim Return Wrappers ────────────────────────────────

/** Return-type claim wrapper: every index, slice, and conversion is statically proven in-bounds. */
export type CheckFree<T> = T;

/** Return-type claim wrapper: steady-state path performs zero heap allocations. */
export type Steady<T> = T;
