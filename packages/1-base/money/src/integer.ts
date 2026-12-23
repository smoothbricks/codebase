import type { CheckFree, NoThrow, Steady } from '@smoothbricks/aspects';

/**
 * Exact integer helpers shared by the money modules. An integer amount is a `number` while it is a safe integer and
 * a `bigint` beyond: one spelling per value.
 */

export const SAFE = Number.MAX_SAFE_INTEGER;
const SAFE_N = BigInt(SAFE);
const I64_MIN = -(2n ** 63n);
const I64_MAX = 2n ** 63n - 1n;

/** @checkfree */
export function isSafe(value: number): NoThrow<CheckFree<Steady<boolean>>> {
  return value <= SAFE && value >= -SAFE;
}

/** The one spelling of an integer: a number while safe, a bigint beyond. */
/** @checkfree */
export function canonical(value: bigint): NoThrow<CheckFree<Steady<number | bigint>>> {
  return value <= SAFE_N && value >= -SAFE_N ? Number(value) : value;
}

/** @checkfree */
export function toBig(value: number | bigint): CheckFree<Steady<bigint>> {
  return typeof value === 'bigint' ? value : BigInt(value);
}

/** @checkfree */
export function fitsI64(value: bigint): NoThrow<CheckFree<Steady<boolean>>> {
  return value >= I64_MIN && value <= I64_MAX;
}

/**
 * An integer handed in by typed code, in its one spelling.
 * @throws TypeError for a number that is not an integer: a programmer error, never data (data goes through `money`).
 */
/** @checkfree */
export function integer(value: number | bigint, op: string): CheckFree<Steady<number | bigint>> {
  if (typeof value === 'bigint') return canonical(value);
  if (!Number.isInteger(value)) throw new TypeError(`${op}: ${value} is not an integer`);
  return isSafe(value) ? value : canonical(BigInt(value));
}

const POW10_N: bigint[] = [1n];
/** 10^k as a bigint; k is a scale difference, never negative. */
/** @checkfree */
export function pow10(k: number): CheckFree<bigint> {
  for (let i = POW10_N.length; i <= k; i++) {
    const prev: bigint = POW10_N[i - 1] ?? 1n;
    POW10_N[i] = prev * 10n;
  }
  return POW10_N[k] ?? 10n ** BigInt(k);
}
