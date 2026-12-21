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

const FROZEN_BIT_SUMMARIES = new WeakMap<readonly number[], BitSummaryQuotient>();
const EMPTY_BIT_SUMMARY: BitSummaryQuotient = { orAll: 0, andAll: 0, varyMask: 0, constVal: 0 };

function floorSumF64(n0: number, m0: number, a0: number, b0: number): number {
  let n = n0;
  let m = m0;
  let a = a0;
  let b = b0;
  let ans = 0;
  for (;;) {
    if (a >= m) {
      const q = Math.floor(a / m);
      const tri = (n & 1) === 0 ? (n / 2) * (n - 1) : n * ((n - 1) / 2);
      ans += tri * q;
      a %= m;
    }
    if (b >= m) {
      ans += n * Math.floor(b / m);
      b %= m;
    }
    const yMax = a * n + b;
    if (yMax < m) return ans;
    n = Math.floor(yMax / m);
    b = yMax % m;
    const tmp = m;
    m = a;
    a = tmp;
  }
}

function floorSumBig(n0: bigint, m0: bigint, a0: bigint, b0: bigint): bigint {
  let n = n0;
  let m = m0;
  let a = a0;
  let b = b0;
  let ans = 0n;
  for (;;) {
    if (a >= m) {
      ans += ((n * (n - 1n)) >> 1n) * (a / m);
      a %= m;
    }
    if (b >= m) {
      ans += n * (b / m);
      b %= m;
    }
    const yMax = a * n + b;
    if (yMax < m) return ans;
    n = yMax / m;
    b = yMax % m;
    const tmp = m;
    m = a;
    a = tmp;
  }
}

function popcountU32Raw(x0: number): number {
  let x = x0 >>> 0;
  x = (x - ((x >>> 1) & 0x5555_5555)) >>> 0;
  x = ((x & 0x3333_3333) + ((x >>> 2) & 0x3333_3333)) >>> 0;
  return Math.imul(((x + (x >>> 4)) & 0x0f0f_0f0f) >>> 0, 0x0101_0101) >>> 24;
}

const U32_MOD = 0x1_0000_0000;

/**
 * Closed-form O(1) 32-bit unsigned prefix XOR `0 ^ 1 ^ ... ^ (n - 1)` for `0 <= n <= 2^32`.
 * Uses the 4-periodic binary XOR identity (`n mod 4`: `0 -> 0`, `1 -> n - 1`, `2 -> 1`, `3 -> n`).
 */
export function prefixXorU32(n: number): number {
  const n0 = n + 0;
  if (!Number.isSafeInteger(n) || n0 < 0 || n0 > U32_MOD) {
    throw new RangeError('prefixXorU32 requires a safe integer n in 0..2^32');
  }
  return prefixXorU32Raw(n0);
}

function prefixXorU32Raw(n: number): number {
  if (n <= 0 || n === U32_MOD) return 0;
  const r = n & 3;
  if (r === 0) return 0;
  if (r === 1) return (n - 1) >>> 0;
  if (r === 2) return 1;
  return n >>> 0;
}

function unitStepXorU32Raw(start: number, count: number): number {
  const rem = count % U32_MOD;
  if (rem === 0) return 0;
  const s = ((start % U32_MOD) + U32_MOD) % U32_MOD;
  const end = (s + rem) % U32_MOD;
  return (prefixXorU32Raw(end) ^ prefixXorU32Raw(s)) >>> 0;
}

function strideBitStatsRaw(
  start: number,
  step: number,
  count: number,
): { readonly summary: BitSummaryQuotient; readonly popTotal: number; readonly xorAll: number } {
  if (count <= 0) {
    return { summary: EMPTY_BIT_SUMMARY, popTotal: 0, xorAll: 0 };
  }
  if (count === 1 || step === 0) {
    const v = start | 0;
    return {
      summary: { orAll: v, andAll: v, varyMask: 0, constVal: v },
      popTotal: count * popcountU32Raw(v),
      xorAll: (count & 1) !== 0 ? v >>> 0 : 0,
    };
  }
  let orAll = 0;
  let andAll = 0;
  let popTotal = 0;
  let xorAll = 0;
  if (count <= 2_097_151) {
    // Unboxed f64 Euclidean lattice floor-sum for bits 0..30 (m = 2^(k+1) <= 2^31, a*n+b < 2^52)
    for (let k = 0; k <= 30; k++) {
      const h = 2 ** k;
      const m = h * 2;
      const ak = ((step % m) + m) % m;
      const bk = ((start % m) + m) % m;
      const ck = floorSumF64(count, h, ak, bk) - 2 * floorSumF64(count, m, ak, bk);
      const bit = 1 << k;
      if (ck > 0) orAll |= bit;
      if (ck === count) andAll |= bit;
      if (ck % 2 !== 0) xorAll |= bit;
      popTotal += ck;
    }
    const nBig = BigInt(count);
    const h31 = 1n << 31n;
    const m31 = 1n << 32n;
    const a31 = ((BigInt(step) % m31) + m31) % m31;
    const b31 = ((BigInt(start) % m31) + m31) % m31;
    const c31 = Number(floorSumBig(nBig, h31, a31, b31) - 2n * floorSumBig(nBig, m31, a31, b31));
    if (c31 > 0) orAll |= 1 << 31;
    if (c31 === count) andAll |= 1 << 31;
    if (c31 % 2 !== 0) xorAll |= 1 << 31;
    popTotal += c31;
  } else {
    const nBig = BigInt(count);
    const sBig = BigInt(start);
    const dBig = BigInt(step);
    let popBig = 0n;
    for (let k = 0; k < 32; k++) {
      const h = 1n << BigInt(k);
      const m = h << 1n;
      const ak = ((dBig % m) + m) % m;
      const bk = ((sBig % m) + m) % m;
      const ck = floorSumBig(nBig, h, ak, bk) - 2n * floorSumBig(nBig, m, ak, bk);
      const bit = 1 << k;
      if (ck > 0n) orAll |= bit;
      if (ck === nBig) andAll |= bit;
      if ((ck & 1n) !== 0n) xorAll |= bit;
      popBig += ck;
    }
    popTotal = Number(popBig);
  }
  orAll |= 0;
  andAll |= 0;
  const varyMask = (orAll ^ andAll) | 0;
  const constVal = (andAll & ~varyMask) | 0;
  return { summary: { orAll, andAll, varyMask, constVal }, popTotal, xorAll: xorAll >>> 0 };
}

/**
 * Coarsest-homomorphism `(orAll, andAll)` fold over 32-bit integers, with O(1) WeakMap
 * memoization on frozen arrays, O(1) collapse on `ConstantRun`, and O(log^2 2^32)
 * Euclidean lattice floor-sum collapse on `Stride` arrays (`n >= 64`).
 * For empty inputs, returns `{ orAll: 0, andAll: 0, varyMask: 0, constVal: 0 }`.
 */
export function computeBitSummary(xs: readonly number[]): BitSummaryQuotient {
  const n = xs.length;
  if (n === 0) return EMPTY_BIT_SUMMARY;
  const cached = FROZEN_BIT_SUMMARIES.get(xs);
  if (cached !== undefined) return cached;
  const mask = getAspectMask(xs);
  let res: BitSummaryQuotient | null = null;
  if ((mask & ASPECT_CONSTANT_RUN) !== 0) {
    const v = (xs[0] ?? 0) | 0;
    res = { orAll: v, andAll: v, varyMask: 0, constVal: v };
  } else if ((mask & ASPECT_STRIDE) !== 0 && n >= 64) {
    const x0 = xs[0];
    const x1 = xs[1];
    const s0 = (x0 ?? 0) + 0;
    const s1 = (x1 ?? 0) + 0;
    if (x0 !== undefined && x1 !== undefined && Number.isSafeInteger(x0) && Number.isSafeInteger(x1)) {
      res = strideBitStatsRaw(s0, s1 - s0, n).summary;
    }
  }
  if (res === null) {
    let orAll = 0;
    let andAll = -1;
    for (let i = 0; i < n; i++) {
      const v = (xs[i] ?? 0) | 0;
      orAll |= v;
      andAll &= v;
    }
    const varyMask = (orAll ^ andAll) | 0;
    const constVal = (andAll & ~varyMask) | 0;
    res = { orAll, andAll, varyMask, constVal };
  }
  if (Object.isFrozen(xs)) {
    FROZEN_BIT_SUMMARIES.set(xs, res);
  }
  return res;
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

/**
 * Closed-form O(log^2 2^32) coarsest-homomorphism `BitSummaryQuotient` over an arithmetic
 * progression `start + i * step` (`0 <= i < count`) of arbitrary length without materializing elements.
 */
export function strideBitSummary(start: number, step: number, count: number): BitSummaryQuotient {
  const s0 = start + 0;
  const d0 = step + 0;
  const n0 = count + 0;
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(step) || !Number.isSafeInteger(count) || count < 0) {
    throw new RangeError('strideBitSummary requires safe integers start, step, and non-negative safe integer count');
  }
  return strideBitStatsRaw(s0, d0, n0).summary;
}

/**
 * Closed-form O(log^2 2^32) total 32-bit population count `sum_{i=0}^{count-1} popcount((start + i * step) >>> 0)`
 * via Euclidean lattice floor-sums across all 32 bit planes.
 */
export function stridePopcountTotal(start: number, step: number, count: number): number {
  const s0 = start + 0;
  const d0 = step + 0;
  const n0 = count + 0;
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(step) || !Number.isSafeInteger(count) || count < 0) {
    throw new RangeError('stridePopcountTotal requires safe integers start, step, and non-negative safe integer count');
  }
  const tot = strideBitStatsRaw(s0, d0, n0).popTotal;
  if (!Number.isSafeInteger(tot)) {
    throw new RangeError('stridePopcountTotal exceeds Number.MAX_SAFE_INTEGER');
  }
  return tot;
}

const FROZEN_XOR_SUMMARIES = new WeakMap<readonly number[], number>();

/**
 * Closed-form O(1) (on `step === 0` / `|step| === 1`) and O(log^2 2^32) (on general `step`)
 * 32-bit unsigned bitwise XOR `xor_{i=0}^{count-1} ((start + i * step) >>> 0)` over an arithmetic
 * progression without materializing elements.
 */
/**
 * Unboxed f64 parity of `sum_{i=0}^{n-1} floor((a * i + b) / m)` for `0 <= n < 2^32`,
 * `1 <= m <= 2^31`, `0 <= a, b < 2 * m <= 2^32`. Zero BigInt / heap allocations:
 * uses 16-bit split division whenever `a * n + b > 2^52`.
 */
function floorSumMod2U32(n0: number, m0: number, a0: number, b0: number): number {
  let n = n0;
  let m = m0;
  let a = a0;
  let b = b0;
  let parity = 0;
  for (;;) {
    if (a >= m) {
      const qa = Math.floor(a / m);
      // (n * (n - 1) / 2) mod 2 === floor(n / 2) mod 2
      parity ^= Math.floor(n / 2) & qa & 1;
      a -= qa * m;
    }
    if (b >= m) {
      const qb = Math.floor(b / m);
      parity ^= n & qb & 1;
      b -= qb * m;
    }
    if (a === 0) return parity;
    // Compute floor((a * n + b) / m) and (a * n + b) % m without exceeding 2^53
    if (a * n + b <= 4_503_599_627_370_495) {
      const yMax = a * n + b;
      if (yMax < m) return parity;
      const q = Math.floor(yMax / m);
      b = yMax - q * m;
      n = q;
    } else {
      const nHi = Math.floor(n / 65536);
      const nLo = n - nHi * 65536;
      const pHi = a * nHi;
      const qHi = Math.floor(pHi / m);
      const rHi = pHi - qHi * m;
      const pLo = rHi * 65536 + a * nLo + b;
      const qLo = Math.floor(pLo / m);
      const rLo = pLo - qLo * m;
      const q = qHi * 65536 + qLo;
      if (q === 0) return parity;
      n = q;
      b = rLo;
    }
    const tmp = m;
    m = a;
    a = tmp;
  }
}

export function strideXorSummary(start: number, step: number, count: number): number {
  const s0 = start + 0;
  const d0 = step + 0;
  const n0 = count + 0;
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(step) || !Number.isSafeInteger(count) || count < 0) {
    throw new RangeError('strideXorSummary requires safe integers start, step, and non-negative safe integer count');
  }
  if (n0 === 0) return 0;
  if (n0 === 1 || d0 === 0) return (n0 & 1) !== 0 ? s0 >>> 0 : 0;
  // Every full cycle of 2^32 elements in Z/2^32Z XORs identically to 0.
  const nMod = n0 % U32_MOD;
  if (nMod === 0) return 0;
  const sMod = ((s0 % U32_MOD) + U32_MOD) % U32_MOD;
  const dMod = ((d0 % U32_MOD) + U32_MOD) % U32_MOD;
  if (dMod === 0) return (nMod & 1) !== 0 ? sMod >>> 0 : 0;
  if (dMod === 1) return unitStepXorU32Raw(sMod, nMod);
  if (dMod === U32_MOD - 1) {
    const lowMod = (((sMod - nMod + 1) % U32_MOD) + U32_MOD) % U32_MOD;
    return unitStepXorU32Raw(lowMod, nMod);
  }
  // Bit 0 parity: sum_{i=0}^{nMod-1} (sMod + i * dMod) mod 2
  let xorAll = ((nMod & sMod & 1) ^ (Math.floor(nMod / 2) & dMod & 1)) & 1;
  for (let k = 1; k <= 31; k++) {
    const h = 2 ** k;
    const m2 = h * 2;
    const ak = dMod % m2;
    const bk = sMod % m2;
    if (floorSumMod2U32(nMod, h, ak, bk) !== 0) {
      xorAll |= 1 << k;
    }
  }
  return xorAll >>> 0;
}

/**
 * Aspect-dispatched 32-bit unsigned XOR reduction over `xs`:
 * - O(1) WeakMap lookup on frozen arrays
 * - O(1) on `ASPECT_CONSTANT_RUN` and `ASPECT_DENSE_INTERVAL`
 * - O(log^2 2^32) Euclidean floor-sum on `ASPECT_STRIDE` (`n >= 64`)
 * - Single-pass fallback otherwise.
 */
export function computeXorSummary(xs: readonly number[]): number {
  const n = xs.length;
  if (n === 0) return 0;
  const cached = FROZEN_XOR_SUMMARIES.get(xs);
  if (cached !== undefined) return cached;
  const mask = getAspectMask(xs);
  let res: number | null = null;
  if ((mask & ASPECT_CONSTANT_RUN) !== 0) {
    res = (n & 1) !== 0 ? (xs[0] ?? 0) >>> 0 : 0;
  } else if ((mask & ASPECT_DENSE_INTERVAL) !== 0) {
    const x0 = xs[0];
    const s0 = (x0 ?? 0) + 0;
    if (x0 !== undefined && Number.isSafeInteger(x0)) {
      res = unitStepXorU32Raw(s0, n);
    }
  } else if ((mask & ASPECT_STRIDE) !== 0 && n >= 64) {
    const x0 = xs[0];
    const x1 = xs[1];
    const s0 = (x0 ?? 0) + 0;
    const s1 = (x1 ?? 0) + 0;
    if (x0 !== undefined && x1 !== undefined && Number.isSafeInteger(x0) && Number.isSafeInteger(x1)) {
      res = strideXorSummary(s0, s1 - s0, n);
    }
  }
  if (res === null) {
    let acc = 0;
    for (let i = 0; i < n; i++) {
      acc ^= (xs[i] ?? 0) | 0;
    }
    res = acc >>> 0;
  }
  if (Object.isFrozen(xs)) {
    FROZEN_XOR_SUMMARIES.set(xs, res);
  }
  return res;
}

function strideRankRaw(start: number, step: number, count: number, target: number): number {
  if (count === 0 || target <= start) return 0;
  if (step === 0) return count;
  const hi = start + (count - 1) * step;
  if (!Number.isSafeInteger(hi)) {
    throw new RangeError('strideRank progression exceeds Number.MAX_SAFE_INTEGER');
  }
  if (target > hi) return count;
  const ceilTarget = Math.ceil(target);
  if (ceilTarget <= start) return 0;
  if (ceilTarget > hi) return count;
  return Math.floor((ceilTarget - start - 1) / step) + 1;
}

/**
 * Closed-form O(1) order-statistic rank over `Stride(start, step)` (`step >= 0`):
 * returns the exact number of elements in `0..count-1` strictly below `target`.
 */
export function strideRank(start: number, step: number, count: number, target: number): number {
  const s0 = start + 0;
  const d0 = step + 0;
  const n0 = count + 0;
  const t0 = target + 0;
  if (
    !Number.isSafeInteger(start) ||
    !Number.isSafeInteger(step) ||
    step < 0 ||
    !Number.isSafeInteger(count) ||
    count < 0 ||
    Number.isNaN(target)
  ) {
    throw new RangeError('strideRank requires safe integers start, non-negative step and count, and non-NaN target');
  }
  return strideRankRaw(s0, d0, n0, t0);
}

/**
 * Closed-form O(1) lower-bound seek over `Stride(start, step)` (`step >= 0`):
 * returns the least progression member `>= target`, or `null` when every member is `< target`.
 */
export function strideSeek(start: number, step: number, count: number, target: number): number | null {
  const s0 = start + 0;
  const d0 = step + 0;
  const n0 = count + 0;
  const t0 = target + 0;
  if (
    !Number.isSafeInteger(start) ||
    !Number.isSafeInteger(step) ||
    step < 0 ||
    !Number.isSafeInteger(count) ||
    count < 0 ||
    Number.isNaN(target)
  ) {
    throw new RangeError('strideSeek requires safe integers start, non-negative step and count, and non-NaN target');
  }
  const r = strideRankRaw(s0, d0, n0, t0);
  return r < n0 ? s0 + r * d0 : null;
}

function extGcdBig(a0: bigint, b0: bigint): readonly [bigint, bigint, bigint] {
  let oldR = a0;
  let r = b0;
  let oldS = 1n;
  let s = 0n;
  let oldT = 0n;
  let t = 1n;
  while (r !== 0n) {
    const q = oldR / r;
    const nextR = oldR - q * r;
    oldR = r;
    r = nextR;
    const nextS = oldS - q * s;
    oldS = s;
    s = nextS;
    const nextT = oldT - q * t;
    oldT = t;
    t = nextT;
  }
  return [oldR, oldS, oldT];
}

export interface BoundedStrideRange {
  readonly start: number;
  readonly step: number;
  readonly count: number;
}

const EMPTY_STRIDE_ENVELOPE: BoundedStrideRange = { start: 0, step: 0, count: 0 };

/**
 * Closed-form O(log(min(a.step, b.step))) Extended-Euclidean CRT set intersection of two
 * `BoundedStrideRange` progressions (`step >= 0, count >= 0`), returning a canonical deduplicated
 * `BoundedStrideRange` without scanning either progression.
 */
export function strideIntersection(a: BoundedStrideRange, b: BoundedStrideRange): BoundedStrideRange {
  const aStart = a.start + 0;
  const aStep = a.step + 0;
  const aCount = a.count + 0;
  const bStart = b.start + 0;
  const bStep = b.step + 0;
  const bCount = b.count + 0;
  if (
    !Number.isSafeInteger(a.start) ||
    !Number.isSafeInteger(a.step) ||
    a.step < 0 ||
    !Number.isSafeInteger(a.count) ||
    a.count < 0 ||
    !Number.isSafeInteger(b.start) ||
    !Number.isSafeInteger(b.step) ||
    b.step < 0 ||
    !Number.isSafeInteger(b.count) ||
    b.count < 0
  ) {
    throw new RangeError('strideIntersection requires safe-integer StrideEnvelopes with step >= 0 and count >= 0');
  }
  if (aCount === 0 || bCount === 0) return EMPTY_STRIDE_ENVELOPE;
  if (aStep === 0) {
    return strideIndexOf(bStart, bStep, bCount, aStart) >= 0
      ? { start: aStart, step: 0, count: 1 }
      : EMPTY_STRIDE_ENVELOPE;
  }
  if (bStep === 0) {
    return strideIndexOf(aStart, aStep, aCount, bStart) >= 0
      ? { start: bStart, step: 0, count: 1 }
      : EMPTY_STRIDE_ENVELOPE;
  }
  const a0 = BigInt(aStart);
  const da = BigInt(aStep);
  const na = BigInt(aCount);
  const b0 = BigInt(bStart);
  const db = BigInt(bStep);
  const nb = BigInt(bCount);
  const aMax = a0 + (na - 1n) * da;
  const bMax = b0 + (nb - 1n) * db;
  const lo = a0 >= b0 ? a0 : b0;
  const hi = aMax <= bMax ? aMax : bMax;
  if (lo > hi) return EMPTY_STRIDE_ENVELOPE;
  const [g, u] = extGcdBig(da, db);
  const diff = b0 - a0;
  if (diff % g !== 0n) return EMPTY_STRIDE_ENVELOPE;
  const mb = db / g;
  const lcm = da * mb;
  const i0 = ((((diff / g) * u) % mb) + mb) % mb;
  const base = a0 + i0 * da;
  const first = base < lo ? base + ((lo - base + lcm - 1n) / lcm) * lcm : base;
  if (first > hi) return EMPTY_STRIDE_ENVELOPE;
  const cnt = (hi - first) / lcm + 1n;
  if (cnt === 1n) {
    return { start: Number(first), step: 0, count: 1 };
  }
  return { start: Number(first), step: Number(lcm), count: Number(cnt) };
}

// ── Wave 6: Aspect-Dispatched Reductions, Binary-Search Order-Statistics & Native Float64 Sort ──

const FROZEN_SUM_SUMMARIES = new WeakMap<ArrayLike<number>, number>();
const FROZEN_MIN_SUMMARIES = new WeakMap<ArrayLike<number>, number>();
const FROZEN_MAX_SUMMARIES = new WeakMap<ArrayLike<number>, number>();
const FROZEN_POPCOUNT_SUMMARIES = new WeakMap<readonly number[], number>();

function popcountU32Swar(v0: number): number {
  let v = v0 >>> 0;
  v = (v - ((v >>> 1) & 0x55555555)) >>> 0;
  v = ((v & 0x33333333) + ((v >>> 2) & 0x33333333)) >>> 0;
  return (Math.imul((v + (v >>> 4)) & 0x0f0f0f0f, 0x01010101) >>> 24) >>> 0;
}

/**
 * Aspect-dispatched numeric sum over `xs`:
 * - O(1) WeakMap lookup on frozen arrays
 * - O(1) `n * xs[0]` on `ASPECT_CONSTANT_RUN`
 * - O(1) Gauss arithmetic-progression `strideSum` on `ASPECT_DENSE_INTERVAL` and `ASPECT_STRIDE`
 * - Single-pass linear fallback otherwise.
 */
export function computeSum<T extends ArrayLike<number>>(xs: T): number {
  const n = xs.length;
  if (n === 0) return 0;
  const cached = FROZEN_SUM_SUMMARIES.get(xs);
  if (cached !== undefined) return cached;
  const mask = getAspectMask(xs);
  let res: number | null = null;
  if ((mask & ASPECT_CONSTANT_RUN) !== 0) {
    const v = xs[0];
    if (v !== undefined && !Number.isNaN(v)) {
      res = v * n;
    }
  } else if ((mask & ASPECT_DENSE_INTERVAL) !== 0) {
    const x0 = xs[0];
    if (x0 !== undefined && Number.isSafeInteger(x0)) {
      const s = x0 * n + (n % 2 === 0 ? (n / 2) * (n - 1) : n * ((n - 1) / 2));
      if (Number.isSafeInteger(s)) res = s;
    }
  } else if ((mask & ASPECT_STRIDE) !== 0 && n >= 2) {
    const x0 = xs[0];
    const x1 = xs[1];
    if (x0 !== undefined && x1 !== undefined && Number.isSafeInteger(x0) && Number.isSafeInteger(x1)) {
      const step = x1 - x0;
      const halfPairs = n % 2 === 0 ? (n / 2) * (n - 1) : n * ((n - 1) / 2);
      const s = x0 * n + step * halfPairs;
      if (Number.isSafeInteger(s)) res = s;
    }
  }
  if (res === null) {
    let acc = 0;
    for (let i = 0; i < n; i++) {
      acc += xs[i] ?? 0;
    }
    res = acc;
  }
  if (Object.isFrozen(xs)) {
    FROZEN_SUM_SUMMARIES.set(xs, res);
  }
  return res;
}

/**
 * Aspect-dispatched minimum over `xs` (returns `null` on empty input):
 * - O(1) WeakMap lookup on frozen arrays
 * - O(1) endpoint lookup on `ASPECT_CONSTANT_RUN`, `ASPECT_SORTED_ASC`, `ASPECT_SORTED_DESC`, `ASPECT_DENSE_INTERVAL`, and `ASPECT_STRIDE`
 * - Single-pass linear fallback otherwise (propagating `NaN` if encountered).
 */
export function computeMin<T extends ArrayLike<number>>(xs: T): number | null {
  const n = xs.length;
  if (n === 0) return null;
  const cached = FROZEN_MIN_SUMMARIES.get(xs);
  if (cached !== undefined) return cached;
  const mask = getAspectMask(xs);
  let res: number | null = null;
  if ((mask & (ASPECT_CONSTANT_RUN | ASPECT_SORTED_ASC | ASPECT_DENSE_INTERVAL)) !== 0) {
    const first = xs[0];
    const last = xs[n - 1];
    if (first !== undefined && last !== undefined && !Number.isNaN(first) && !Number.isNaN(last)) {
      res = first;
    }
  } else if ((mask & ASPECT_SORTED_DESC) !== 0) {
    const first = xs[0];
    const last = xs[n - 1];
    if (first !== undefined && last !== undefined && !Number.isNaN(first) && !Number.isNaN(last)) {
      res = last;
    }
  } else if ((mask & ASPECT_STRIDE) !== 0) {
    const first = xs[0];
    const last = xs[n - 1];
    if (first !== undefined && last !== undefined && !Number.isNaN(first) && !Number.isNaN(last)) {
      res = first <= last ? first : last;
    }
  }
  if (res === null) {
    let best = xs[0] ?? 0;
    if (Number.isNaN(best)) {
      res = Number.NaN;
    } else {
      for (let i = 1; i < n; i++) {
        const v = xs[i] ?? 0;
        if (Number.isNaN(v)) {
          best = Number.NaN;
          break;
        }
        if (v < best) best = v;
      }
      res = best;
    }
  }
  if (Object.isFrozen(xs)) {
    FROZEN_MIN_SUMMARIES.set(xs, res);
  }
  return res;
}

/**
 * Aspect-dispatched maximum over `xs` (returns `null` on empty input):
 * - O(1) WeakMap lookup on frozen arrays
 * - O(1) endpoint lookup on `ASPECT_CONSTANT_RUN`, `ASPECT_SORTED_ASC`, `ASPECT_SORTED_DESC`, `ASPECT_DENSE_INTERVAL`, and `ASPECT_STRIDE`
 * - Single-pass linear fallback otherwise (propagating `NaN` if encountered).
 */
export function computeMax<T extends ArrayLike<number>>(xs: T): number | null {
  const n = xs.length;
  if (n === 0) return null;
  const cached = FROZEN_MAX_SUMMARIES.get(xs);
  if (cached !== undefined) return cached;
  const mask = getAspectMask(xs);
  let res: number | null = null;
  if ((mask & ASPECT_CONSTANT_RUN) !== 0) {
    const first = xs[0];
    if (first !== undefined && !Number.isNaN(first)) res = first;
  } else if ((mask & (ASPECT_SORTED_ASC | ASPECT_DENSE_INTERVAL)) !== 0) {
    const first = xs[0];
    const last = xs[n - 1];
    if (first !== undefined && last !== undefined && !Number.isNaN(first) && !Number.isNaN(last)) {
      res = last;
    }
  } else if ((mask & ASPECT_SORTED_DESC) !== 0) {
    const first = xs[0];
    const last = xs[n - 1];
    if (first !== undefined && last !== undefined && !Number.isNaN(first) && !Number.isNaN(last)) {
      res = first;
    }
  } else if ((mask & ASPECT_STRIDE) !== 0) {
    const first = xs[0];
    const last = xs[n - 1];
    if (first !== undefined && last !== undefined && !Number.isNaN(first) && !Number.isNaN(last)) {
      res = first >= last ? first : last;
    }
  }
  if (res === null) {
    let best = xs[0] ?? 0;
    if (Number.isNaN(best)) {
      res = Number.NaN;
    } else {
      for (let i = 1; i < n; i++) {
        const v = xs[i] ?? 0;
        if (Number.isNaN(v)) {
          best = Number.NaN;
          break;
        }
        if (v > best) best = v;
      }
      res = best;
    }
  }
  if (Object.isFrozen(xs)) {
    FROZEN_MAX_SUMMARIES.set(xs, res);
  }
  return res;
}

/**
 * Aspect-dispatched 32-bit unsigned total popcount (`sum_i popcount32(xs[i] >>> 0)`):
 * - O(1) WeakMap lookup on frozen arrays
 * - O(1) `n * popcount32(xs[0])` on `ASPECT_CONSTANT_RUN`
 * - O(log^2 2^32) Euclidean floor-sum `stridePopcountTotal` on `ASPECT_DENSE_INTERVAL` and `ASPECT_STRIDE` (`n >= 64`)
 * - 32-bit SWAR single-pass fallback otherwise.
 */
export function computePopcountTotal<T extends readonly number[]>(xs: T): number {
  const n = xs.length;
  if (n === 0) return 0;
  const cached = FROZEN_POPCOUNT_SUMMARIES.get(xs);
  if (cached !== undefined) return cached;
  const mask = getAspectMask(xs);
  let res: number | null = null;
  if ((mask & ASPECT_CONSTANT_RUN) !== 0) {
    res = popcountU32Swar(xs[0] ?? 0) * n;
  } else if ((mask & ASPECT_DENSE_INTERVAL) !== 0 && n >= 64) {
    const x0 = xs[0];
    const s0 = (x0 ?? 0) + 0;
    if (x0 !== undefined && Number.isSafeInteger(x0)) {
      res = strideBitStatsRaw(s0, 1, n).popTotal;
    }
  } else if ((mask & ASPECT_STRIDE) !== 0 && n >= 64) {
    const x0 = xs[0];
    const x1 = xs[1];
    const s0 = (x0 ?? 0) + 0;
    const s1 = (x1 ?? 0) + 0;
    if (x0 !== undefined && x1 !== undefined && Number.isSafeInteger(x0) && Number.isSafeInteger(x1)) {
      res = strideBitStatsRaw(s0, s1 - s0, n).popTotal;
    }
  }
  if (res === null) {
    let total = 0;
    for (let i = 0; i < n; i++) {
      total += popcountU32Swar(xs[i] ?? 0);
    }
    res = total;
  }
  if (Object.isFrozen(xs)) {
    FROZEN_POPCOUNT_SUMMARIES.set(xs, res);
  }
  return res;
}

/**
 * Aspect-dispatched order-statistic rank (exact count of elements in `xs` strictly below `target`):
 * - O(1) on `ASPECT_CONSTANT_RUN`, `ASPECT_DENSE_INTERVAL`, and ascending/descending safe-integer `ASPECT_STRIDE`
 * - O(log N) binary search on `ASPECT_SORTED_ASC` and `ASPECT_SORTED_DESC`
 * - O(N) linear scan fallback otherwise.
 */
export function computeRank<T extends readonly number[]>(xs: T, target: number): number {
  if (Number.isNaN(target)) {
    throw new RangeError('computeRank requires a non-NaN target');
  }
  const n = xs.length;
  if (n === 0) return 0;
  const mask = getAspectMask(xs);
  if ((mask & ASPECT_CONSTANT_RUN) !== 0) {
    const v = xs[0];
    if (v !== undefined && !Number.isNaN(v)) {
      return v < target ? n : 0;
    }
  }
  if ((mask & ASPECT_DENSE_INTERVAL) !== 0) {
    const x0 = xs[0];
    const s0 = (x0 ?? 0) + 0;
    if (x0 !== undefined && Number.isSafeInteger(x0) && Number.isSafeInteger(s0 + (n - 1))) {
      return strideRankRaw(s0, 1, n, target);
    }
  }
  if ((mask & ASPECT_STRIDE) !== 0 && n >= 2) {
    const x0 = xs[0];
    const x1 = xs[1];
    const s0 = (x0 ?? 0) + 0;
    const s1 = (x1 ?? 0) + 0;
    if (x0 !== undefined && x1 !== undefined && Number.isSafeInteger(x0) && Number.isSafeInteger(x1)) {
      const step = s1 - s0;
      const lastVal = s0 + (n - 1) * step;
      const lastNum = lastVal + 0;
      if (Number.isSafeInteger(lastVal)) {
        if (step >= 0) {
          return strideRankRaw(s0, step, n, target);
        }
        return strideRankRaw(lastNum, -step, n, target);
      }
    }
  }
  if ((mask & ASPECT_SORTED_ASC) !== 0) {
    const last = xs[n - 1];
    if (last !== undefined && !Number.isNaN(last)) {
      let lo = 0;
      let hi = n;
      while (lo < hi) {
        const mid = (lo + hi) >>> 1;
        if ((xs[mid] ?? 0) < target) lo = mid + 1;
        else hi = mid;
      }
      return lo;
    }
  }
  if ((mask & ASPECT_SORTED_DESC) !== 0) {
    const first = xs[0];
    const last = xs[n - 1];
    if (first !== undefined && last !== undefined && !Number.isNaN(first) && !Number.isNaN(last)) {
      // Elements are descending: find first index `lo` where `xs[lo] < target`; count is `n - lo`.
      let lo = 0;
      let hi = n;
      while (lo < hi) {
        const mid = (lo + hi) >>> 1;
        if ((xs[mid] ?? 0) >= target) lo = mid + 1;
        else hi = mid;
      }
      return n - lo;
    }
  }
  let count = 0;
  for (let i = 0; i < n; i++) {
    const v = xs[i];
    if (v !== undefined && v < target) count += 1;
  }
  return count;
}

/**
 * Aspect-dispatched lower-bound seek (least member in `xs` `>= target`, or `null` if none exists):
 * - O(1) on `ASPECT_CONSTANT_RUN`, `ASPECT_DENSE_INTERVAL`, and ascending/descending safe-integer `ASPECT_STRIDE`
 * - O(log N) binary search on `ASPECT_SORTED_ASC` and `ASPECT_SORTED_DESC`
 * - O(N) linear scan fallback otherwise.
 */
export function computeSeek<T extends readonly number[]>(xs: T, target: number): number | null {
  if (Number.isNaN(target)) {
    throw new RangeError('computeSeek requires a non-NaN target');
  }
  const n = xs.length;
  if (n === 0) return null;
  const mask = getAspectMask(xs);
  if ((mask & ASPECT_CONSTANT_RUN) !== 0) {
    const v = xs[0];
    if (v !== undefined && !Number.isNaN(v)) {
      return v >= target ? v : null;
    }
  }
  if ((mask & ASPECT_DENSE_INTERVAL) !== 0) {
    const x0 = xs[0];
    const s0 = (x0 ?? 0) + 0;
    if (x0 !== undefined && Number.isSafeInteger(x0) && Number.isSafeInteger(s0 + (n - 1))) {
      const r = strideRankRaw(s0, 1, n, target);
      return r < n ? s0 + r : null;
    }
  }
  if ((mask & ASPECT_STRIDE) !== 0 && n >= 2) {
    const x0 = xs[0];
    const x1 = xs[1];
    const s0 = (x0 ?? 0) + 0;
    const s1 = (x1 ?? 0) + 0;
    if (x0 !== undefined && x1 !== undefined && Number.isSafeInteger(x0) && Number.isSafeInteger(x1)) {
      const step = s1 - s0;
      const lastVal = s0 + (n - 1) * step;
      const lastNum = lastVal + 0;
      if (Number.isSafeInteger(lastVal)) {
        if (step >= 0) {
          const r = strideRankRaw(s0, step, n, target);
          return r < n ? s0 + r * step : null;
        }
        const absStep = -step;
        const r = strideRankRaw(lastNum, absStep, n, target);
        return r < n ? lastNum + r * absStep : null;
      }
    }
  }
  if ((mask & ASPECT_SORTED_ASC) !== 0) {
    const last = xs[n - 1];
    if (last !== undefined && !Number.isNaN(last)) {
      let lo = 0;
      let hi = n;
      while (lo < hi) {
        const mid = (lo + hi) >>> 1;
        if ((xs[mid] ?? 0) < target) lo = mid + 1;
        else hi = mid;
      }
      return lo < n ? (xs[lo] ?? null) : null;
    }
  }
  if ((mask & ASPECT_SORTED_DESC) !== 0) {
    const first = xs[0];
    const last = xs[n - 1];
    if (first !== undefined && last !== undefined && !Number.isNaN(first) && !Number.isNaN(last)) {
      // Last index `lo - 1` where `xs[idx] >= target` holds the least value >= target.
      let lo = 0;
      let hi = n;
      while (lo < hi) {
        const mid = (lo + hi) >>> 1;
        if ((xs[mid] ?? 0) >= target) lo = mid + 1;
        else hi = mid;
      }
      return lo > 0 ? (xs[lo - 1] ?? null) : null;
    }
  }
  let best: number | null = null;
  for (let i = 0; i < n; i++) {
    const v = xs[i];
    if (v !== undefined && v >= target && (best === null || v < best)) {
      best = v;
    }
  }
  return best;
}

function sortNumericAscRaw(xs: number[]): { readonly hasNaN: boolean; readonly allEqual: boolean } {
  const n = xs.length;
  if (n <= 1) {
    return { hasNaN: n === 1 && Number.isNaN(xs[0] ?? 0), allEqual: n === 0 || !Number.isNaN(xs[0] ?? 0) };
  }
  const mask = getAspectMask(xs);
  if (Object.isFrozen(xs) && (mask & (ASPECT_SORTED_ASC | ASPECT_CONSTANT_RUN)) !== 0) {
    return { hasNaN: false, allEqual: (mask & ASPECT_CONSTANT_RUN) !== 0 };
  }
  let prev = xs[0] ?? 0;
  let hasNaN = Number.isNaN(prev);
  let nonDecreasing = !hasNaN;
  let allEqual = !hasNaN;
  for (let i = 1; i < n; i++) {
    const cur = xs[i] ?? 0;
    if (Number.isNaN(cur)) {
      hasNaN = true;
      nonDecreasing = false;
      allEqual = false;
      break;
    }
    if (cur < prev) {
      nonDecreasing = false;
      allEqual = false;
    } else if (cur !== prev) {
      allEqual = false;
    }
    prev = cur;
  }
  if (allEqual || nonDecreasing) {
    return { hasNaN: false, allEqual };
  }
  if (!hasNaN && n >= 32) {
    const f64 = new Float64Array(n);
    for (let i = 0; i < n; i++) {
      f64[i] = xs[i] ?? 0;
    }
    f64.sort();
    for (let i = 0; i < n; i++) {
      xs[i] = f64[i] ?? 0;
    }
    return { hasNaN: false, allEqual: false };
  }
  xs.sort((a, b) => a - b);
  return { hasNaN, allEqual: false };
}

/**
 * Sorts a mutable numeric array `xs` ascending in-place:
 * - O(N) single-pass early return when `xs` is already non-decreasing
 * - Native C++ `Float64Array.prototype.sort()` (zero JS comparator callbacks) for `n >= 32` when `NaN`-free.
 * Does not attach a persistent runtime WeakMap mask to unfrozen arrays so subsequent mutations stay sound;
 * use `freezeSortedNumericAsc` when sealing an array for O(1) downstream `computeQuantileLinear`/`computeMax`.
 *
 * @establish Sorted(asc,self)
 */
export function sortNumericAscInPlace<T extends number[]>(xs: T): WithAspect<T, SortedAsc>;
export function sortNumericAscInPlace<T extends number[]>(xs: T): T {
  sortNumericAscRaw(xs);
  return xs;
}

/**
 * Sorts `xs` ascending in-place, freezes `xs`, and attaches `ASPECT_ARRAY_CONSTANT_RUN` (when uniform)
 * or `ASPECT_ARRAY_SORTED_ASC` so all downstream `computeMin`/`computeMax`/`computeQuantileLinear`/`computeRank`
 * queries collapse to O(1) or O(log N) while remaining 100% mutation-proof.
 *
 * @establish Sorted(asc,self)
 */
export function freezeSortedNumericAsc(xs: number[]): WithAspect<readonly number[], SortedAsc>;
export function freezeSortedNumericAsc(xs: number[]): readonly number[] {
  const { hasNaN, allEqual } = sortNumericAscRaw(xs);
  const frozen = Object.freeze(xs);
  if (!hasNaN) {
    tagAspectMask(frozen, allEqual ? ASPECT_ARRAY_CONSTANT_RUN : ASPECT_ARRAY_SORTED_ASC);
  }
  return frozen;
}

/**
 * Aspect-dispatched linear-interpolation quantile (`q` in `[0, 1]`, returns `null` on empty input):
 * - O(1) on `ASPECT_CONSTANT_RUN`, `ASPECT_DENSE_INTERVAL`, `ASPECT_STRIDE`, `ASPECT_SORTED_ASC`, and `ASPECT_SORTED_DESC`
 * - Native C++ `Float64Array.prototype.sort()` copy fallback on unsorted inputs without mutating `xs`.
 */
export function computeQuantileLinear<T extends ArrayLike<number>>(xs: T, q: number): number | null {
  if (!(q >= 0 && q <= 1)) {
    throw new RangeError('computeQuantileLinear requires q in [0, 1]');
  }
  const n = xs.length;
  if (n === 0) return null;
  if (n === 1) return xs[0] ?? null;
  const pos = (n - 1) * q;
  const lo = Math.floor(pos);
  const hi = Math.ceil(pos);
  const frac = pos - lo;
  const mask = getAspectMask(xs);
  if ((mask & ASPECT_CONSTANT_RUN) !== 0) {
    const v = xs[0];
    if (v !== undefined && !Number.isNaN(v)) return v;
  }
  if ((mask & ASPECT_DENSE_INTERVAL) !== 0) {
    const x0 = xs[0];
    if (x0 !== undefined && Number.isSafeInteger(x0)) {
      return x0 + pos;
    }
  }
  if ((mask & ASPECT_STRIDE) !== 0) {
    const x0 = xs[0];
    const x1 = xs[1];
    if (x0 !== undefined && x1 !== undefined && !Number.isNaN(x0) && !Number.isNaN(x1)) {
      const step = x1 - x0;
      if (step >= 0) {
        return x0 + pos * step;
      }
      const minVal = x0 + (n - 1) * step;
      return minVal + pos * -step;
    }
  }
  if ((mask & ASPECT_SORTED_ASC) !== 0) {
    const vLo = xs[lo] ?? 0;
    const vHi = xs[hi] ?? 0;
    return lo === hi ? vLo : vLo + (vHi - vLo) * frac;
  }
  if ((mask & ASPECT_SORTED_DESC) !== 0) {
    const vLo = xs[n - 1 - lo] ?? 0;
    const vHi = xs[n - 1 - hi] ?? 0;
    return lo === hi ? vLo : vLo + (vHi - vLo) * frac;
  }
  const buf = new Float64Array(n);
  for (let i = 0; i < n; i++) {
    buf[i] = xs[i] ?? 0;
  }
  buf.sort();
  const vLo = buf[lo] ?? 0;
  const vHi = buf[hi] ?? 0;
  return lo === hi ? vLo : vLo + (vHi - vLo) * frac;
}

/**
 * Copies `xs` into a contiguous unboxed `Float64Array` sorted ascending via native C++ `TypedArray.prototype.sort()`
 * (skipping sort in O(N) when already non-decreasing), without invoking JS comparator callbacks or `Object.freeze`
 * property-descriptor walks.
 *
 * @establish Sorted(asc,self)
 */
export function toSortedFloat64Asc<T extends ArrayLike<number>>(xs: T): WithAspect<Float64Array, SortedAsc>;
export function toSortedFloat64Asc<T extends ArrayLike<number>>(xs: T): Float64Array {
  const n = xs.length;
  const out = new Float64Array(n);
  if (n === 0) return out;
  let prev = xs[0] ?? 0;
  out[0] = prev;
  let nonDecreasing = !Number.isNaN(prev);
  for (let i = 1; i < n; i++) {
    const cur = xs[i] ?? 0;
    out[i] = cur;
    if (Number.isNaN(cur) || cur < prev) {
      nonDecreasing = false;
    }
    prev = cur;
  }
  if (!nonDecreasing) {
    out.sort();
  }
  return out;
}
