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

/** Operator skips up to the first `k` elements of an input sequence. */
export type DropOp = 'DropOp';

/** Operator reverses element traversal order lazily or without mutating input. */
export type RetroOp = 'RetroOp';

/** Operator samples every `k`-th element (`k >= 1`) of an input sequence. */
export type StrideOp = 'StrideOp';

/** Operator coalesces consecutive or global duplicate elements. */
export type DedupOp = 'DedupOp';

/** Operator yields the longest prefix of elements satisfying a predicate. */
export type TakeWhileOp = 'TakeWhileOp';

/** Operator pairs elements lockstep across two input sequences. */
export type ZipOp = 'ZipOp';

/** Operator concatenates two input sequences sequentially. */
export type ChainOp = 'ChainOp';

/** Operator pairs each element with its 0-based traversal index. */
export type EnumerateOp = 'EnumerateOp';

// ── Alexandrescu DLang Range Capability Aspect Tags ──────────────────────────

/** Single-pass pull cursor (`empty` / `front` / `popFront`). */
export type InputRangeAspect = 'InputRange';

/** Multi-pass range supporting `O(1)` state checkpointing (`save()`). */
export type ForwardRangeAspect = 'ForwardRange';

/** Forward range additionally supporting `O(1)` reverse traversal (`back` / `popBack`). */
export type BidirectionalRangeAspect = 'BidirectionalRange';

/** Bidirectional range supporting `O(1)` indexed lookup (`at(i)`) and `length`. */
export type RandomAccessRangeAspect = 'RandomAccessRange';

/** Random-access range backed by dense contiguous flat storage (e.g. `TypedArray` / dense array slice). */
export type ContiguousRangeAspect = 'ContiguousRange';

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

/** Emitted elements appear in the exact reverse order of the input sequence. */
export type ReverseOrder = 'ReverseOrder';

/** Pure prefix take operator (`take(k)`). */
export type PureTakeOp = TakeOp | Pure | OrderPreserving | SubsetOfInput | ContiguousSubsequence;

/** Pure prefix drop operator (`drop(k)`). */
export type PureDropOp = DropOp | Pure | OrderPreserving | SubsetOfInput | ContiguousSubsequence;

/** Pure reverse-traversal operator (`retro` / `toReversed`). */
export type PureRetroOp = RetroOp | Pure | ReverseOrder | SubsetOfInput;

/** Pure fixed-step stride sampling operator (`stride(k)`, `k >= 1`). */
export type PureStrideOp = StrideOp | Pure | OrderPreserving | SubsetOfInput;

/** Pure duplicate-elimination operator (`dedup`). */
export type PureDedupOp = DedupOp | Pure | OrderPreserving | SubsetOfInput;

/** Pure predicate-prefix operator (`takeWhile`). */
export type PureTakeWhileOp = TakeWhileOp | Pure | OrderPreserving | SubsetOfInput | ContiguousSubsequence;

// ── Alexandrescu Range Capability Bitmask Algebra (Closed-Form UInt32) ───────

export const ASPECT_INPUT = 1 << 0;
export const ASPECT_FORWARD = 1 << 1;
export const ASPECT_BIDIR = 1 << 2;
export const ASPECT_RANDOM_ACCESS = 1 << 3;
export const ASPECT_FINITE = 1 << 4;
export const ASPECT_SORTED_ASC = 1 << 5;
export const ASPECT_SORTED_DESC = 1 << 6;
export const ASPECT_UNIQUE = 1 << 7;
export const ASPECT_CONTIGUOUS = 1 << 8;
export const ASPECT_CONSTANT_RUN = 1 << 9;
export const ASPECT_STRIDE = 1 << 10;
export const ASPECT_DENSE_INTERVAL = 1 << 11;

export const ASPECT_RANDOM_FINITE = ASPECT_INPUT | ASPECT_FORWARD | ASPECT_BIDIR | ASPECT_RANDOM_ACCESS | ASPECT_FINITE;

export const ASPECT_ARRAY_DEFAULT = ASPECT_RANDOM_FINITE | ASPECT_CONTIGUOUS;

export const ASPECT_ARRAY_SORTED_ASC = ASPECT_ARRAY_DEFAULT | ASPECT_SORTED_ASC;

export const ASPECT_ARRAY_SORTED_DESC = ASPECT_ARRAY_DEFAULT | ASPECT_SORTED_DESC;

export const ASPECT_ARRAY_SORTED_UNIQUE = ASPECT_ARRAY_DEFAULT | ASPECT_SORTED_ASC | ASPECT_UNIQUE;

export const ASPECT_ARRAY_CONSTANT_RUN =
  ASPECT_ARRAY_DEFAULT | ASPECT_CONSTANT_RUN | ASPECT_SORTED_ASC | ASPECT_SORTED_DESC | ASPECT_STRIDE;

const RUNTIME_ASPECT_MASKS = new WeakMap<object, number>();

/** Reads pre-validated runtime UInt32 aspect capability bits attached to `target` (0 if untagged), without mutating hidden classes. */
export function getAspectMask(target: object): number {
  return RUNTIME_ASPECT_MASKS.get(target) ?? 0;
}

/** Attaches pre-validated runtime UInt32 aspect capability bits to an immutable/verified collection `target` in O(1) without hidden-class transitions. */
export function tagAspectMask<T extends object>(target: T, mask: number): T {
  const prev = RUNTIME_ASPECT_MASKS.get(target) ?? 0;
  RUNTIME_ASPECT_MASKS.set(target, (prev | mask) >>> 0);
  return target;
}

/** O(1) runtime bitmask test against pre-validated aspect capability bits attached to `target`. */
export function hasAspectMask(target: object, required: number): 0 | 1 {
  return aspectMaskMatches(getAspectMask(target), required);
}

/** Branchless UInt32 bitmask query: returns `1` when all bits in `required` are present, `0` otherwise. */
export function aspectMaskMatches(mask: number, required: number): 0 | 1 {
  return (mask & required) === required ? 1 : 0;
}

/** Capability propagation under `filter`: drops `Bidir | RandomAccess | Contiguous`, preserves `Forward | Finite | Sorted | Unique`. */
export function aspectsAfterFilter(mask: number): number {
  const preserved =
    ASPECT_INPUT | ASPECT_FORWARD | ASPECT_FINITE | ASPECT_SORTED_ASC | ASPECT_SORTED_DESC | ASPECT_UNIQUE;
  return ((mask & preserved) | ASPECT_INPUT) >>> 0;
}

/** Capability propagation under `map`: preserves traversal/finiteness, drops ordering, uniqueness, and contiguity. */
export function aspectsAfterMap(mask: number): number {
  const preserved = ASPECT_INPUT | ASPECT_FORWARD | ASPECT_BIDIR | ASPECT_RANDOM_ACCESS | ASPECT_FINITE;
  return ((mask & preserved) | ASPECT_INPUT) >>> 0;
}

/** Branchless capability propagation under `retro`: swaps `SortedAsc <-> SortedDesc`, drops `Contiguous`, preserves `Bidir | RandomAccess | Finite | Unique`. */
export function aspectsAfterRetro(mask: number): number {
  const base =
    mask & (ASPECT_INPUT | ASPECT_FORWARD | ASPECT_BIDIR | ASPECT_RANDOM_ACCESS | ASPECT_FINITE | ASPECT_UNIQUE);
  const swappedSort = ((mask & ASPECT_SORTED_ASC) << 1) | ((mask & ASPECT_SORTED_DESC) >>> 1);
  return (base | swappedSort | ASPECT_INPUT) >>> 0;
}

/** Capability propagation under `take(k)`: always `Finite`; preserves `RandomAccess | Bidir` when random-access, drops `Contiguous`. */
export function aspectsAfterTake(mask: number): number {
  if ((mask & ASPECT_RANDOM_ACCESS) !== 0) {
    return ((mask | ASPECT_INPUT | ASPECT_FINITE) & ~ASPECT_CONTIGUOUS) >>> 0;
  }
  const preserved = ASPECT_INPUT | ASPECT_FORWARD | ASPECT_SORTED_ASC | ASPECT_SORTED_DESC | ASPECT_UNIQUE;
  return ((mask & preserved) | ASPECT_INPUT | ASPECT_FINITE) >>> 0;
}

/** Capability propagation under `drop(k)`: preserves traversal, ordering, uniqueness, and finiteness; drops `Contiguous` on non-contiguous views unless random-access slice-backed. */
export function aspectsAfterDrop(mask: number): number {
  return (mask | ASPECT_INPUT) >>> 0;
}

/** Capability propagation under `stride(step)` (`step >= 1`): preserves `RandomAccess | Bidir | Finite | Sorted | Unique`, drops `Contiguous`. */
export function aspectsAfterStride(mask: number): number {
  const preserved =
    ASPECT_INPUT |
    ASPECT_FORWARD |
    ASPECT_BIDIR |
    ASPECT_RANDOM_ACCESS |
    ASPECT_FINITE |
    ASPECT_SORTED_ASC |
    ASPECT_SORTED_DESC |
    ASPECT_UNIQUE;
  return ((mask & preserved) | ASPECT_INPUT) >>> 0;
}

/** Capability propagation under `dedup`: identity when already `ASPECT_UNIQUE`; otherwise drops `Bidir | RandomAccess | Contiguous` and mints `ASPECT_UNIQUE`. */
export function aspectsAfterDedup(mask: number): number {
  if ((mask & ASPECT_UNIQUE) !== 0) {
    return (mask | ASPECT_INPUT) >>> 0;
  }
  const preserved = ASPECT_INPUT | ASPECT_FORWARD | ASPECT_FINITE | ASPECT_SORTED_ASC | ASPECT_SORTED_DESC;
  return ((mask & preserved) | ASPECT_INPUT | ASPECT_UNIQUE) >>> 0;
}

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
  const mask = getAspectMask(xs);
  if ((mask & ASPECT_STRIDE) !== 0 && (mask & ASPECT_SORTED_ASC) !== 0) {
    if (xs[0] !== start) return false;
    if (n === 1) return true;
    const second = start + step;
    const last = start + (n - 1) * step;
    return Number.isSafeInteger(last) && xs[1] === second;
  }
  let expected: number = start;
  for (let i = 0; i < n; i++) {
    if (i > 0) {
      const next = expected + step;
      if (!Number.isSafeInteger(next)) return false;
      expected = next;
    }
    if (xs[i] !== expected) return false;
  }
  if (Object.isFrozen(xs)) {
    tagAspectMask(xs, step === 0 ? ASPECT_ARRAY_CONSTANT_RUN : ASPECT_ARRAY_SORTED_ASC | ASPECT_STRIDE | ASPECT_UNIQUE);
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
  if ((getAspectMask(xs) & ASPECT_CONSTANT_RUN) !== 0) return true;
  const n = xs.length;
  if (n === 0) return true;
  const first = xs[0];
  if (first === undefined || Number.isNaN(first)) return false;
  for (let i = 1; i < n; i++) {
    if (xs[i] !== first) return false;
  }
  if (Object.isFrozen(xs)) {
    tagAspectMask(xs, ASPECT_ARRAY_CONSTANT_RUN);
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

// ── Closed-Form O(1) Alexandrescu Aspect-Eliminated Sequence Kernels ─────────

/**
 * Closed-form O(1) Gauss sum over an arithmetic progression `Stride(start, step)`
 * of `count` elements (`sum_{i=0}^{count-1} (start + i * step)`).
 * Divides the even factor of `count * (count - 1)` by 2 before multiplying so
 * intermediate terms never overflow premature of the final safe-integer sum.
 */
export function strideSum(start: number, step: number, count: number): number {
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(step) || !Number.isSafeInteger(count) || count < 0) {
    throw new RangeError('strideSum requires safe integer start, step, and non-negative count');
  }
  if (count === 0) return 0;
  if (count === 1) return start;
  const baseTerm = count * start;
  const triCount = (count & 1) === 0 ? (count / 2) * (count - 1) : count * ((count - 1) / 2);
  const stepTerm = step === 0 ? 0 : triCount * step;
  const total = baseTerm + stepTerm;
  if (
    !Number.isSafeInteger(baseTerm) ||
    !Number.isSafeInteger(triCount) ||
    !Number.isSafeInteger(stepTerm) ||
    !Number.isSafeInteger(total)
  ) {
    throw new RangeError('strideSum result exceeds Number.MAX_SAFE_INTEGER');
  }
  return total;
}

/**
 * Closed-form O(1) first-index lookup over an arithmetic progression
 * `Stride(start, step)` (`step >= 0`) of `count` elements. Returns `-1` if absent.
 */
export function strideIndexOf(start: number, step: number, count: number, target: number): number {
  if (count <= 0 || !Number.isSafeInteger(target)) return -1;
  if (step === 0) return target === start ? 0 : -1;
  if (step < 0 || target < start) return -1;
  const diff = target - start;
  if (!Number.isSafeInteger(diff) || diff % step !== 0) return -1;
  const idx = diff / step;
  return idx < count ? idx : -1;
}

/**
 * Closed-form O(1) membership test (`0 | 1`) over `Stride(start, step)` (`step >= 0`).
 */
export function strideContains(start: number, step: number, count: number, target: number): 0 | 1 {
  return strideIndexOf(start, step, count, target) >= 0 ? 1 : 0;
}

/**
 * Single-instruction O(1) coarsest-homomorphism constant-bit refutation check:
 * returns `0` when `target` is provably absent from any 32-bit integer collection
 * summarized by `quotient`, or `1` when constant bits match.
 */
export function bitSummaryMayContain(quotient: BitSummaryQuotient, target: number): 0 | 1 {
  return ((target | 0) & ~quotient.varyMask) === quotient.constVal ? 1 : 0;
}

/**
 * Closed-form O(1) LPT makespan for `count` uniform tasks of non-negative safe-integer duration `wall`
 * scheduled across `threads` lanes (`ceil(count / clamp(threads, 1..count)) * wall`).
 */
export function uniformLptMakespan(count: number, wall: number, threads: number): number {
  if (
    !Number.isSafeInteger(count) ||
    count < 0 ||
    !Number.isSafeInteger(wall) ||
    wall < 0 ||
    !Number.isSafeInteger(threads)
  ) {
    throw new RangeError(
      'uniformLptMakespan requires non-negative safe integers count, wall, and safe integer threads',
    );
  }
  if (count === 0 || wall === 0) return 0;
  const t = Math.min(Math.max(1, threads), count);
  const perThread = Math.floor((count + t - 1) / t);
  const total = perThread * wall;
  if (!Number.isSafeInteger(total)) {
    throw new RangeError('uniformLptMakespan exceeds Number.MAX_SAFE_INTEGER');
  }
  return total;
}

/**
 * Closed-form O(1) LPT liveness minimum thread count in `1..min(max(1, want), count)`
 * for `count` uniform tasks of non-negative safe-integer duration `wall` under `idleMs`.
 */
export function uniformLptMinimumThreads(count: number, wall: number, want: number, idleMs: number): number {
  if (
    !Number.isSafeInteger(count) ||
    count < 0 ||
    !Number.isSafeInteger(wall) ||
    wall < 0 ||
    !Number.isSafeInteger(want)
  ) {
    throw new RangeError(
      'uniformLptMinimumThreads requires non-negative safe integers count, wall, and safe integer want',
    );
  }
  if (count === 0) return 1;
  const cap = Math.min(Math.max(1, want), count);
  return wall <= idleMs ? 1 : cap;
}

/**
 * Closed-form O(1) fewest threads in `1..min(max(1, want), count)` whose uniform-task LPT makespan
 * meets `targetMs` (or minimizes makespan with smallest-thread tie-breaking when unreachable).
 */
export function uniformLptFewestThreadsWithin(count: number, wall: number, want: number, targetMs: number): number {
  if (
    !Number.isSafeInteger(count) ||
    count < 0 ||
    !Number.isSafeInteger(wall) ||
    wall < 0 ||
    !Number.isSafeInteger(want)
  ) {
    throw new RangeError(
      'uniformLptFewestThreadsWithin requires non-negative safe integers count, wall, and safe integer want',
    );
  }
  if (count === 0 || wall === 0) return 1;
  const cap = Math.min(Math.max(1, want), count);
  if (count * wall <= targetMs) return 1;
  const qMax = targetMs >= wall ? Math.floor(targetMs / wall) : 0;
  if (qMax >= 1) {
    const needed = Math.floor((count + qMax - 1) / qMax);
    if (needed <= cap) return Math.max(1, needed);
  }
  const bestPerThread = Math.floor((count + cap - 1) / cap);
  return Math.max(1, Math.floor((count + bestPerThread - 1) / bestPerThread));
}

/** Canonical non-negative safe-integer arithmetic-progression envelope `start + i * step` (`0 <= i < count`). */
export interface StrideEnvelope {
  readonly start: number;
  readonly step: number;
}

const FROZEN_STRIDE_ENVELOPE = new WeakMap<readonly number[], StrideEnvelope | null>();

/**
 * Infers a canonical non-negative safe-integer arithmetic-progression envelope `{ start, step }`
 * from an ascending or descending dense array `xs`, or returns `null` if `xs` is not an
 * arithmetic progression of non-negative safe integers. Memoizes in O(1) on `Object.isFrozen(xs)`
 * and fast-paths pre-tagged `ASPECT_CONSTANT_RUN` / `ASPECT_STRIDE` arrays in O(1).
 */
export function inferStride(xs: readonly number[]): StrideEnvelope | null {
  const n = xs.length;
  if (n === 0) return { start: 0, step: 0 };
  const mask = getAspectMask(xs);
  if ((mask & ASPECT_CONSTANT_RUN) !== 0) {
    const first = xs[0];
    if (first !== undefined && Number.isSafeInteger(first) && first >= 0) {
      return { start: first, step: 0 };
    }
  }
  if ((mask & ASPECT_STRIDE) !== 0) {
    const a0 = xs[0];
    const last = xs[n - 1];
    if (
      a0 !== undefined &&
      last !== undefined &&
      Number.isSafeInteger(a0) &&
      Number.isSafeInteger(last) &&
      a0 >= 0 &&
      last >= 0
    ) {
      if (n === 1) return { start: a0, step: 0 };
      const a1 = xs[1];
      if (a1 !== undefined && Number.isSafeInteger(a1)) {
        const diff = a1 - a0;
        if (diff >= 0 && (mask & ASPECT_SORTED_ASC) !== 0 && a0 + (n - 1) * diff === last) {
          return { start: a0, step: diff };
        }
        if (diff <= 0 && (mask & ASPECT_SORTED_DESC) !== 0 && last + (n - 1) * -diff === a0) {
          return { start: last, step: -diff };
        }
      }
    }
  }
  const frozen = Object.isFrozen(xs);
  if (frozen && FROZEN_STRIDE_ENVELOPE.has(xs)) {
    return FROZEN_STRIDE_ENVELOPE.get(xs) ?? null;
  }
  const first = xs[0];
  if (first === undefined || !Number.isSafeInteger(first) || first < 0 || !(0 in xs)) {
    if (frozen) FROZEN_STRIDE_ENVELOPE.set(xs, null);
    return null;
  }
  if (n === 1) {
    const env: StrideEnvelope = { start: first, step: 0 };
    if (frozen) {
      tagAspectMask(xs, ASPECT_ARRAY_CONSTANT_RUN);
      FROZEN_STRIDE_ENVELOPE.set(xs, env);
    }
    return env;
  }
  const second = xs[1];
  if (second === undefined || !Number.isSafeInteger(second) || second < 0 || !(1 in xs)) {
    if (frozen) FROZEN_STRIDE_ENVELOPE.set(xs, null);
    return null;
  }
  const signedStep = second - first;
  let prev = second;
  for (let i = 2; i < n; i++) {
    const cur = xs[i];
    if (cur === undefined || !Number.isSafeInteger(cur) || cur < 0 || cur - prev !== signedStep || !(i in xs)) {
      if (frozen) FROZEN_STRIDE_ENVELOPE.set(xs, null);
      return null;
    }
    prev = cur;
  }
  const env: StrideEnvelope = signedStep >= 0 ? { start: first, step: signedStep } : { start: prev, step: -signedStep };
  if (frozen) {
    if (signedStep === 0) {
      tagAspectMask(xs, ASPECT_ARRAY_CONSTANT_RUN);
    } else if (signedStep > 0) {
      tagAspectMask(xs, ASPECT_ARRAY_SORTED_ASC | ASPECT_STRIDE | ASPECT_UNIQUE);
    } else {
      tagAspectMask(xs, ASPECT_ARRAY_SORTED_DESC | ASPECT_STRIDE | ASPECT_UNIQUE);
    }
    FROZEN_STRIDE_ENVELOPE.set(xs, env);
  }
  return env;
}

/**
 * Closed-form O(1) Boustrophedon LPT makespan for `count` arithmetic-progression tasks
 * `start + i * step` (`0 <= i < count`, `start >= 0`, `step >= 0`) scheduled across `threads` lanes.
 */
export function strideLptMakespan(start: number, step: number, count: number, threads: number): number {
  if (
    !Number.isSafeInteger(start) ||
    start < 0 ||
    !Number.isSafeInteger(step) ||
    step < 0 ||
    !Number.isSafeInteger(count) ||
    count < 0 ||
    !Number.isSafeInteger(threads)
  ) {
    throw new RangeError(
      'strideLptMakespan requires non-negative safe integers start, step, count, and safe integer threads',
    );
  }
  if (count === 0) return 0;
  const hi = start + (count - 1) * step;
  if (!Number.isSafeInteger(hi)) {
    throw new RangeError('strideLptMakespan progression exceeds Number.MAX_SAFE_INTEGER');
  }
  if (hi === 0) return 0;
  const t = Math.min(Math.max(1, threads), count);
  const twoT = 2 * t;
  const p = Math.floor(count / twoT);
  const r = count - p * twoT;
  const base = p * (2 * hi - (2 * p * t - 1) * step);
  let total = base;
  if (r > 0) {
    const hiRem = hi - 2 * p * t * step;
    if (r <= t) {
      total = base + hiRem;
    } else {
      const paired = 2 * hiRem - (2 * t - 1) * step;
      total = base + (paired > hiRem ? paired : hiRem);
    }
  }
  if (!Number.isSafeInteger(total)) {
    throw new RangeError('strideLptMakespan exceeds Number.MAX_SAFE_INTEGER');
  }
  return total;
}

/**
 * Closed-form O(1) LPT liveness minimum thread count in `1..min(max(1, want), count)`
 * for `count` arithmetic-progression tasks `start + i * step` under `idleMs`.
 */
export function strideLptMinimumThreads(
  start: number,
  step: number,
  count: number,
  want: number,
  idleMs: number,
): number {
  if (
    !Number.isSafeInteger(start) ||
    start < 0 ||
    !Number.isSafeInteger(step) ||
    step < 0 ||
    !Number.isSafeInteger(count) ||
    count < 0 ||
    !Number.isSafeInteger(want)
  ) {
    throw new RangeError(
      'strideLptMinimumThreads requires non-negative safe integers start, step, count, and safe integer want',
    );
  }
  if (count === 0) return 1;
  const hi = start + (count - 1) * step;
  if (!Number.isSafeInteger(hi)) {
    throw new RangeError('strideLptMinimumThreads progression exceeds Number.MAX_SAFE_INTEGER');
  }
  const cap = Math.min(Math.max(1, want), count);
  if (hi <= idleMs || cap <= 1) return 1;
  if (step === 0 || step > idleMs) return cap;
  const needed = Math.max(2, 1 + Math.ceil((hi - idleMs) / step));
  return needed <= cap ? needed : cap;
}

/**
 * Closed-form O(log(min(want, count))) fewest threads in `1..min(max(1, want), count)`
 * whose arithmetic-progression LPT makespan meets `targetMs` (or minimizes makespan with
 * smallest-thread tie-breaking when unreachable).
 */
function strideMakespanRaw(start: number, step: number, count: number, threads: number): number {
  if (count === 0) return 0;
  const hi = start + (count - 1) * step;
  if (!Number.isSafeInteger(hi)) {
    throw new RangeError('strideLptMakespan progression exceeds Number.MAX_SAFE_INTEGER');
  }
  if (hi === 0) return 0;
  const t = Math.min(Math.max(1, threads), count);
  const twoT = 2 * t;
  const p = Math.floor(count / twoT);
  const r = count - p * twoT;
  const base = p * (2 * hi - (2 * p * t - 1) * step);
  let total = base;
  if (r > 0) {
    const hiRem = hi - 2 * p * t * step;
    if (r <= t) {
      total = base + hiRem;
    } else {
      const paired = 2 * hiRem - (2 * t - 1) * step;
      total = base + (paired > hiRem ? paired : hiRem);
    }
  }
  if (!Number.isSafeInteger(total)) {
    throw new RangeError('strideLptMakespan exceeds Number.MAX_SAFE_INTEGER');
  }
  return total;
}

export function strideLptFewestThreadsWithin(
  start: number,
  step: number,
  count: number,
  want: number,
  targetMs: number,
): number {
  const s0 = start + 0;
  const d0 = step + 0;
  const n0 = count + 0;
  const w0 = want + 0;
  if (
    !Number.isSafeInteger(start) ||
    start < 0 ||
    !Number.isSafeInteger(step) ||
    step < 0 ||
    !Number.isSafeInteger(count) ||
    count < 0 ||
    !Number.isSafeInteger(want)
  ) {
    throw new RangeError(
      'strideLptFewestThreadsWithin requires non-negative safe integers start, step, count, and safe integer want',
    );
  }
  if (n0 === 0) return 1;
  if (d0 === 0) return uniformLptFewestThreadsWithin(n0, s0, w0, targetMs);
  const cap = Math.min(Math.max(1, w0), n0);
  if (cap <= 1) return 1;
  const totalWork = strideSum(s0, d0, n0);
  if (totalWork <= targetMs) return 1;
  const minMakespanAtCap = strideMakespanRaw(s0, d0, n0, cap);
  const effectiveTarget = targetMs >= minMakespanAtCap ? targetMs : minMakespanAtCap;
  let lo = effectiveTarget > 0 ? Math.max(1, Math.min(cap, Math.ceil(totalWork / effectiveTarget))) : 1;
  let hi = cap;
  while (lo < hi) {
    const mid = lo + Math.floor((hi - lo) / 2);
    if (strideMakespanRaw(s0, d0, n0, mid) <= effectiveTarget) {
      hi = mid;
    } else {
      lo = mid + 1;
    }
  }
  return lo;
}
