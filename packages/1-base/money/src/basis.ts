/**
 * Rate arithmetic in basis precision (`runtimeDecimals + 4`), exact; `roundBasis` is the way back to an amount.
 */

import type { CheckFree, NoThrow, Steady } from '@smoothbricks/aspects';
import { integer, pow10, toBig } from './integer.js';
import { BASIS_EXTRA_DECIMALS } from './rounding.js';
import { type Amount, type Basis, brandBasis, type Rate } from './types.js';

/** The amount in basis units: exact. */
/** @checkfree */
export function toBasis<C extends string>(amount: Amount<C>): CheckFree<Basis<C>> {
  return brandBasis<C>(toBig(amount) * pow10(BASIS_EXTRA_DECIMALS));
}

/** @checkfree */
export function basisAdd<C extends string>(a: Basis<C>, b: Basis<C>): NoThrow<CheckFree<Steady<Basis<C>>>> {
  return brandBasis<C>(a + b);
}

/** @checkfree */
export function basisSubtract<C extends string>(a: Basis<C>, b: Basis<C>): NoThrow<CheckFree<Steady<Basis<C>>>> {
  return brandBasis<C>(a - b);
}

/** @checkfree */
export function basisMultiply<C extends string>(a: Basis<C>, factor: number | bigint): CheckFree<Steady<Basis<C>>> {
  return brandBasis<C>(a * toBig(integer(factor, 'basisMultiply')));
}

/** A basis value from an integer of basis units. */
/** @checkfree */
export function basis<C extends string>(value: number | bigint): CheckFree<Steady<Basis<C>>> {
  return brandBasis<C>(toBig(integer(value, 'basis')));
}

/** A rate times an integer quantity of its unit: exact, in basis units. */
/** @checkfree */
export function applyRate<C extends string>(rate: Rate<C>, quantity: number | bigint): CheckFree<Steady<Basis<C>>> {
  return brandBasis<C>(rate.value * toBig(integer(quantity, 'applyRate')));
}
