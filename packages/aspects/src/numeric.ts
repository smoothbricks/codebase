/**
 * Scalar numeric domain aliases, integer aspect tags, and function claim wrappers.
 *
 * Re-exports standard `@scriptc/types` contract aliases (`Int32`, `NoThrow`,
 * `Immutable`, `Acyclic`, `AcyclicObject`, `ProgramLifetime`) so `scriptc`
 * follows the alias provenance natively without any compiler-side coupling.
 * All definitions are pure type-level contracts with zero runtime footprint.
 */

export type {
  Acyclic,
  AcyclicObject,
  Immutable,
  Int32,
  NoThrow,
  ProgramLifetime,
} from '@scriptc/types';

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
