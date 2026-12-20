/**
 * Semantic operator, generator, and coarsest-homomorphism byproduct aspect tags
 * and sound runtime admission predicates.
 *
 * Reuses `BitSummary`, `ConstantValue`, `DenseInterval`, `SortedAsc`,
 * `SortedDesc`, and `Stride` from `./bytes.js`. Zero runtime dependencies;
 * all phantom aspect brands erase to zero bytes at emit time, and every
 * admission predicate performs a genuine runtime check.
 */

import type { WithAspect } from './brands.js';
import type { ConstantValue, SortedAsc, SortedDesc, Stride } from './bytes.js';

// ── Semantic Operator Aspect Tags ────────────────────────────────────────────

/** Operator filters elements from an input collection/iterable by a predicate. */
export type FilterOp = 'FilterOp';

/** Operator folds/reduces elements of an input collection/iterable to a scalar. */
export type ReduceOp = 'ReduceOp';

/** Operator transforms each element of an input collection/iterable 1-to-1. */
export type MapOp = 'MapOp';

/** Operator extracts a contiguous slice/subrange from an input sequence. */
export type SliceOp = 'SliceOp';

/** Operator yields up to the first `k` elements of an input sequence. */
export type TakeOp = 'TakeOp';

/** Operator tests membership of a target element in a collection. */
export type IncludesOp = 'IncludesOp';

/** Operator returns the first index of a target element, or `-1` if absent. */
export type IndexOfOp = 'IndexOfOp';

/** Operator returns the first element matching a predicate, or `undefined`. */
export type FindOp = 'FindOp';

/** Operator tests whether every element satisfies a predicate. */
export type EveryOp = 'EveryOp';

/** Operator tests whether any element satisfies a predicate. */
export type SomeOp = 'SomeOp';

/** Operator orders elements according to a comparator. */
export type SortOp = 'SortOp';

// ── Behavioral & Algebraic Property Aspect Tags ──────────────────────────────

/** Function returns a JS generator / iterator protocol object (`function*`). */
export type GeneratorAspect = 'Generator';

/** Operator has no observable side effects and does not mutate its inputs. */
export type Pure = 'Pure';

/** Generator or iterable is guaranteed to terminate in finitely many steps. */
export type Finite = 'Finite';

/** Operator preserves the relative order of surviving elements from its input. */
export type OrderPreserving = 'OrderPreserving';

/** Every emitted element originates unmodified from the input collection. */
export type SubsetOfInput = 'SubsetOfInput';

/** Emitted elements form a contiguous subrange of the input sequence. */
export type ContiguousSubsequence = 'ContiguousSubsequence';

// ── Composite Operator Aspect Bundles ────────────────────────────────────────

/** Pure, order-preserving subset filter (free function or method). */
export type PureFilterOp = FilterOp | Pure | OrderPreserving | SubsetOfInput;

/** Pure, finite, order-preserving subset filter generator (`function*`). */
export type PureFilterGeneratorOp = FilterOp | GeneratorAspect | Pure | Finite | OrderPreserving | SubsetOfInput;

/** Pure fold / reduction operator. */
export type PureReduceOp = ReduceOp | Pure;

/** Pure elementwise map operator. */
export type PureMapOp = MapOp | Pure;

/** Pure contiguous slice operator. */
export type PureSliceOp = SliceOp | Pure | OrderPreserving | SubsetOfInput | ContiguousSubsequence;

/** Pure membership test operator. */
export type PureIncludesOp = IncludesOp | Pure;

/** Pure index lookup operator. */
export type PureIndexOfOp = IndexOfOp | Pure;

// ── Coarsest-Homomorphism & Prefix-Sum Byproduct Aspects ─────────────────────

/** Non-decreasing prefix-sum sequence over non-negative weights. */
export type PrefixSum = 'PrefixSum';

/** Verified `(orAll, andAll)` 32-bit bitwise quotient envelope for an integer sequence. */
export interface BitSummaryQuotient {
  readonly orAll: number;
  readonly andAll: number;
  readonly varyMask: number;
  readonly constVal: number;
}

// ── Sound Runtime Boundary Admission Predicates ──────────────────────────────

/**
 * Sound runtime guard for `Stride(start, step)`: verifies `start` and `step`
 * are safe integers with `step >= 0`, the progression stays within safe
 * integers, and `xs[i] === start + i * step` for every element.
 *
 * @establish Stride, Sorted(asc,self)
 */
export function isStride<T extends readonly number[], Start extends number, Step extends number>(
  xs: T,
  start: Start,
  step: Step,
): xs is WithAspect<T, Stride<Start, Step> | SortedAsc> {
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(step) || step < 0) {
    return false;
  }
  const n = xs.length;
  if (n === 0) return true;
  let expected: number = start;
  for (let i = 0; i < n; i++) {
    if (i > 0) {
      const next = expected + step;
      if (!Number.isSafeInteger(next)) return false;
      expected = next;
    }
    if (xs[i] !== expected) return false;
  }
  return true;
}

/**
 * Sound runtime guard for `ConstantValue`: verifies every element equals `xs[0]`
 * (and is not `NaN`).
 *
 * @establish ConstantValue, Sorted(asc,self), Sorted(desc,self)
 */
export function isConstantRun<T extends readonly number[]>(
  xs: T,
): xs is WithAspect<T, ConstantValue | SortedAsc | SortedDesc> {
  const n = xs.length;
  if (n === 0) return true;
  const first = xs[0];
  if (first === undefined || Number.isNaN(first)) return false;
  for (let i = 1; i < n; i++) {
    if (xs[i] !== first) return false;
  }
  return true;
}

/**
 * Single-pass coarsest-homomorphism `(orAll, andAll)` fold over 32-bit integers.
 * For empty inputs, returns `{ orAll: 0, andAll: 0, varyMask: 0, constVal: 0 }`.
 */
export function computeBitSummary(xs: readonly number[]): BitSummaryQuotient {
  const n = xs.length;
  if (n === 0) {
    return { orAll: 0, andAll: 0, varyMask: 0, constVal: 0 };
  }
  let orAll = 0;
  let andAll = -1;
  for (let i = 0; i < n; i++) {
    const v = (xs[i] ?? 0) | 0;
    orAll |= v;
    andAll &= v;
  }
  const varyMask = (orAll ^ andAll) | 0;
  const constVal = (andAll & ~varyMask) | 0;
  return { orAll, andAll, varyMask, constVal };
}

/**
 * Sound runtime guard for `PrefixSum`: verifies every element is a finite
 * non-negative number in non-decreasing order (`0 <= xs[0] <= xs[1] <= ...`).
 *
 * @establish PrefixSum, Sorted(asc,self)
 */
export function isPrefixSum<T extends readonly number[]>(xs: T): xs is WithAspect<T, PrefixSum | SortedAsc> {
  const n = xs.length;
  if (n === 0) return true;
  let prev = xs[0];
  if (prev === undefined || !Number.isFinite(prev) || prev < 0) return false;
  for (let i = 1; i < n; i++) {
    const cur = xs[i];
    if (cur === undefined || !Number.isFinite(cur) || cur < prev) return false;
    prev = cur;
  }
  return true;
}
