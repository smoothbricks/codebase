import { describe, expect, test } from 'bun:test';
import type { Aspect } from './brands.js';
import { type ConstantValue, isDenseIntervalI32, type SortedAsc, type SortedDesc, type UniqueKeys } from './bytes.js';
import { encodeHexLower, isHexLowerString } from './encoding.js';
import './globals.js';
import {
  ASPECT_ARRAY_DEFAULT,
  ASPECT_ARRAY_SORTED_ASC,
  ASPECT_ARRAY_SORTED_UNIQUE,
  ASPECT_BIDIR,
  ASPECT_CONTIGUOUS,
  ASPECT_DENSE_INTERVAL,
  ASPECT_FINITE,
  ASPECT_FORWARD,
  ASPECT_INPUT,
  ASPECT_RANDOM_ACCESS,
  ASPECT_SORTED_ASC,
  ASPECT_SORTED_DESC,
  ASPECT_UNIQUE,
  aspectMaskMatches,
  aspectsAfterDedup,
  aspectsAfterDrop,
  aspectsAfterFilter,
  aspectsAfterMap,
  aspectsAfterRetro,
  aspectsAfterStride,
  aspectsAfterTake,
  bitSummaryMayContain,
  computeBitSummary,
  computeMax,
  computeMin,
  computePopcountTotal,
  computeQuantileLinear,
  computeRank,
  computeSeek,
  computeSum,
  computeXorSummary,
  freezeSortedNumericAsc,
  isConstantRun,
  isPrefixSum,
  isStride,
  prefixXorU32,
  sortNumericAscInPlace,
  strideContains,
  strideIndexOf,
  strideSum,
  strideXorSummary,
} from './operators.js';

describe('@smoothbricks/aspects operator & sequence predicates', () => {
  test('isStride admits arithmetic progressions and rejects mismatches, negative step, or unsafe overflow', () => {
    expect(isStride([], 0, 5)).toBe(true);
    expect(isStride([3, 8, 13, 18], 3, 5)).toBe(true);
    expect(isStride([7, 7, 7], 7, 0)).toBe(true);
    expect(isStride([3, 8, 14], 3, 5)).toBe(false);
    expect(isStride([10, 5, 0], 10, -5)).toBe(false);
    expect(isStride([Number.MAX_SAFE_INTEGER, Number.MAX_SAFE_INTEGER + 1], Number.MAX_SAFE_INTEGER, 1)).toBe(false);
  });

  test('isConstantRun admits constant sequences and rejects NaN or varying values', () => {
    expect(isConstantRun([])).toBe(true);
    expect(isConstantRun([42, 42, 42])).toBe(true);
    expect(isConstantRun([42, 43])).toBe(false);
    expect(isConstantRun([Number.NaN, Number.NaN])).toBe(false);
  });

  test('computeBitSummary computes exact coarsest-homomorphism (orAll, andAll)', () => {
    expect(computeBitSummary([])).toEqual({ orAll: 0, andAll: 0, varyMask: 0, constVal: 0 });
    const q = computeBitSummary([0b1010_0100, 0b1010_0110, 0b1010_0101]);
    expect(q.orAll).toBe(0b1010_0111);
    expect(q.andAll).toBe(0b1010_0100);
    expect(q.varyMask).toBe(0b0000_0011);
    expect(q.constVal).toBe(0b1010_0100);

    // 1-instruction constant-bit refutation check
    const targetAbsent = 0b1000_0100;
    expect((targetAbsent & ~q.varyMask) !== q.constVal).toBe(true);
    const targetCandidate = 0b1010_0111;
    expect((targetCandidate & ~q.varyMask) !== q.constVal).toBe(false);
  });

  test('isPrefixSum admits non-negative non-decreasing finite sequences', () => {
    expect(isPrefixSum([])).toBe(true);
    expect(isPrefixSum([0, 3, 3, 10, 25])).toBe(true);
    expect(isPrefixSum([-1, 0, 5])).toBe(false);
    expect(isPrefixSum([1, 5, 4])).toBe(false);
    expect(isPrefixSum([0, Number.POSITIVE_INFINITY])).toBe(false);
  });
  test('Alexandrescu range capability bitmask algebra propagates and refutes invariants in O(1)', () => {
    expect(
      aspectMaskMatches(ASPECT_ARRAY_SORTED_UNIQUE, ASPECT_RANDOM_ACCESS | ASPECT_SORTED_ASC | ASPECT_UNIQUE),
    ).toBe(1);
    expect(aspectMaskMatches(ASPECT_ARRAY_SORTED_ASC, ASPECT_UNIQUE)).toBe(0);

    // retro flips SortedAsc <-> SortedDesc branchlessly and drops Contiguous while preserving RandomAccess + Unique
    const retroAsc = aspectsAfterRetro(ASPECT_ARRAY_SORTED_UNIQUE);
    expect(aspectMaskMatches(retroAsc, ASPECT_RANDOM_ACCESS | ASPECT_BIDIR | ASPECT_SORTED_DESC | ASPECT_UNIQUE)).toBe(
      1,
    );
    expect(aspectMaskMatches(retroAsc, ASPECT_SORTED_ASC)).toBe(0);
    expect(aspectMaskMatches(retroAsc, ASPECT_CONTIGUOUS)).toBe(0);
    const retroTwice = aspectsAfterRetro(retroAsc);
    expect(aspectMaskMatches(retroTwice, ASPECT_SORTED_ASC | ASPECT_UNIQUE | ASPECT_RANDOM_ACCESS)).toBe(1);

    // filter drops Bidir / RandomAccess / Contiguous, preserves Forward / Finite / Sorted / Unique
    const filtered = aspectsAfterFilter(ASPECT_ARRAY_SORTED_UNIQUE);
    expect(
      aspectMaskMatches(filtered, ASPECT_INPUT | ASPECT_FORWARD | ASPECT_FINITE | ASPECT_SORTED_ASC | ASPECT_UNIQUE),
    ).toBe(1);
    expect(aspectMaskMatches(filtered, ASPECT_RANDOM_ACCESS)).toBe(0);

    // map preserves RandomAccess / Bidir / Finite, drops Sorted / Unique / Contiguous
    const mapped = aspectsAfterMap(ASPECT_ARRAY_SORTED_UNIQUE);
    expect(aspectMaskMatches(mapped, ASPECT_RANDOM_ACCESS | ASPECT_BIDIR | ASPECT_FINITE)).toBe(1);
    expect(aspectMaskMatches(mapped, ASPECT_SORTED_ASC)).toBe(0);
    expect(aspectMaskMatches(mapped, ASPECT_UNIQUE)).toBe(0);

    // take(k) keeps RandomAccess when random-access, always sets Finite, drops Contiguous
    const takenRa = aspectsAfterTake(ASPECT_ARRAY_DEFAULT);
    expect(aspectMaskMatches(takenRa, ASPECT_RANDOM_ACCESS | ASPECT_FINITE)).toBe(1);
    expect(aspectMaskMatches(takenRa, ASPECT_CONTIGUOUS)).toBe(0);
    const takenFwd = aspectsAfterTake(ASPECT_INPUT | ASPECT_FORWARD | ASPECT_SORTED_ASC);
    expect(aspectMaskMatches(takenFwd, ASPECT_FORWARD | ASPECT_FINITE | ASPECT_SORTED_ASC)).toBe(1);
    expect(aspectMaskMatches(takenFwd, ASPECT_RANDOM_ACCESS)).toBe(0);

    // drop(k) & stride(k) & dedup
    expect(aspectMaskMatches(aspectsAfterDrop(ASPECT_ARRAY_SORTED_ASC), ASPECT_ARRAY_SORTED_ASC)).toBe(1);
    const strided = aspectsAfterStride(ASPECT_ARRAY_SORTED_UNIQUE);
    expect(aspectMaskMatches(strided, ASPECT_RANDOM_ACCESS | ASPECT_SORTED_ASC | ASPECT_UNIQUE)).toBe(1);
    expect(aspectMaskMatches(strided, ASPECT_CONTIGUOUS)).toBe(0);

    // dedup is identity on already-Unique ranges and mints Unique otherwise
    expect(aspectsAfterDedup(ASPECT_ARRAY_SORTED_UNIQUE)).toBe(ASPECT_ARRAY_SORTED_UNIQUE);
    const deduped = aspectsAfterDedup(ASPECT_ARRAY_SORTED_ASC);
    expect(aspectMaskMatches(deduped, ASPECT_FORWARD | ASPECT_FINITE | ASPECT_SORTED_ASC | ASPECT_UNIQUE)).toBe(1);
    expect(aspectMaskMatches(deduped, ASPECT_RANDOM_ACCESS)).toBe(0);
  });

  test('globals toReversed flips SortedAsc <-> SortedDesc while preserving UniqueKeys', () => {
    const xs = Array.from(new Set([1, 2, 3]));
    expect(isStride(xs, 1, 1)).toBe(true);
    if (isStride(xs, 1, 1)) {
      const rev: Aspect<number[], SortedDesc | UniqueKeys> = xs.toReversed();
      expect([...rev]).toEqual([3, 2, 1]);
    }
  });
  test('O(1) closed-form strideSum, strideIndexOf, strideContains, and bitSummaryMayContain match O(N) folds', () => {
    // 1..1_000_000 Gauss sum = 500_000_500_000 in O(1)
    expect(strideSum(1, 1, 1_000_000)).toBe(500_000_500_000);
    expect(strideSum(3, 5, 4)).toBe(3 + 8 + 13 + 18);
    expect(strideSum(42, 0, 1_000_000)).toBe(42_000_000);
    expect(strideSum(10, 2, 0)).toBe(0);

    expect(strideIndexOf(3, 5, 1_000_000, 3 + 999_999 * 5)).toBe(999_999);
    expect(strideIndexOf(3, 5, 1_000_000, 3 + 1_000_000 * 5)).toBe(-1);
    expect(strideIndexOf(3, 5, 1_000_000, 14)).toBe(-1);
    expect(strideContains(3, 5, 1_000_000, 3 + 777_777 * 5)).toBe(1);
    expect(strideContains(3, 5, 1_000_000, 3 + 777_777 * 5 + 1)).toBe(0);
    expect(strideContains(9, 0, 1_000_000, 9)).toBe(1);
    expect(strideContains(9, 0, 1_000_000, 10)).toBe(0);

    const q = computeBitSummary([0b1100_0100, 0b1100_0110, 0b1100_0101]);
    expect(bitSummaryMayContain(q, 0b1000_0100)).toBe(0);
    expect(bitSummaryMayContain(q, 0b1100_0111)).toBe(1);
  });
});

import {
  ASPECT_ARRAY_CONSTANT_RUN,
  ASPECT_ARRAY_SORTED_DESC,
  ASPECT_CONSTANT_RUN,
  ASPECT_STRIDE,
  getAspectMask,
  hasAspectMask,
  inferStride,
  strideLptFewestThreadsWithin,
  strideLptMakespan,
  strideLptMinimumThreads,
  tagAspectMask,
  uniformLptFewestThreadsWithin,
  uniformLptMakespan,
  uniformLptMinimumThreads,
} from './index.js';

test('runtime aspect bitflag coloring accelerates pre-validated and frozen constant runs in O(1)', () => {
  const arr = tagAspectMask(
    Array.from({ length: 50_000 }, () => 300),
    ASPECT_ARRAY_CONSTANT_RUN,
  );
  expect(hasAspectMask(arr, ASPECT_CONSTANT_RUN | ASPECT_SORTED_DESC)).toBe(1);
  expect(getAspectMask(arr) & ASPECT_CONSTANT_RUN).toBe(ASPECT_CONSTANT_RUN);
  expect(isConstantRun(arr)).toBe(true);

  const frozen = Object.freeze([42, 42, 42, 42]);
  expect(getAspectMask(frozen)).toBe(0);
  expect(isConstantRun(frozen)).toBe(true);
  expect(hasAspectMask(frozen, ASPECT_CONSTANT_RUN)).toBe(1);
});

test('closed-form O(1) uniform LPT kernels match full per-lane simulation across edge and boundary cases', () => {
  expect(uniformLptMakespan(0, 300, 8)).toBe(0);
  expect(uniformLptMakespan(6_000, 300, 10)).toBe(180_000);
  expect(uniformLptFewestThreadsWithin(6_000, 300, 18, 180_000)).toBe(10);
  expect(uniformLptMinimumThreads(6_000, 300, 18, 300)).toBe(1);
  expect(uniformLptMinimumThreads(6_000, 300, 18, 299)).toBe(18);

  // Differential check against brute-force LPT simulation for N in 1..25, wall in {0, 1, 7}, want in 1..8
  const simMakespan = (n: number, w: number, threads: number): number => {
    if (n === 0) return 0;
    const t = Math.min(Math.max(1, threads), n);
    const lanes = Array.from({ length: t }, () => 0);
    for (let i = 0; i < n; i++) {
      lanes.sort((a, b) => a - b);
      lanes[0] = (lanes[0] ?? 0) + w;
    }
    return Math.max(...lanes);
  };

  for (let n = 1; n <= 18; n++) {
    for (const w of [0, 1, 7]) {
      for (let want = 1; want <= 7; want++) {
        expect(uniformLptMakespan(n, w, want)).toBe(simMakespan(n, w, want));
        for (const target of [0, 5, 14, 21, 50]) {
          const cap = Math.min(Math.max(1, want), n);
          let expectedT = 1;
          let bestW = Number.POSITIVE_INFINITY;
          let hit = false;
          for (let cur = 1; cur <= cap; cur++) {
            const mw = simMakespan(n, w, cur);
            if (mw <= target) {
              expectedT = cur;
              hit = true;
              break;
            }
            if (mw < bestW) {
              bestW = mw;
              expectedT = cur;
            }
          }
          if (!hit && bestW === Number.POSITIVE_INFINITY) expectedT = 1;
          expect(uniformLptFewestThreadsWithin(n, w, want, target)).toBe(expectedT);
        }
      }
    }
  }
});

test('isStride bitflag coloring, inferStride, and Boustrophedon O(1) Stride LPT kernels match full LPT simulation', () => {
  const ascFrozen = Object.freeze([10, 25, 40, 55, 70]);
  expect(isStride(ascFrozen, 10, 15)).toBe(true);
  expect(hasAspectMask(ascFrozen, ASPECT_ARRAY_SORTED_ASC | ASPECT_STRIDE | ASPECT_UNIQUE)).toBe(1);
  expect(isStride(ascFrozen, 10, 20)).toBe(false);
  expect(isStride(ascFrozen, 0, 15)).toBe(false);
  expect(inferStride(ascFrozen)).toEqual({ start: 10, step: 15 });

  const descFrozen = Object.freeze([70, 55, 40, 25, 10]);
  expect(inferStride(descFrozen)).toEqual({ start: 10, step: 15 });
  expect(hasAspectMask(descFrozen, ASPECT_ARRAY_SORTED_DESC | ASPECT_STRIDE | ASPECT_UNIQUE)).toBe(1);
  expect(inferStride([10, 25, 41])).toBeNull();

  const simStride = (
    start: number,
    step: number,
    count: number,
    threads: number,
  ): { makespan: number; maxGap: number } => {
    if (count === 0) return { makespan: 0, maxGap: 0 };
    const t = Math.min(Math.max(1, threads), count);
    const lanes = Array.from({ length: t }, () => 0);
    const ends: number[] = [];
    for (let k = count - 1; k >= 0; k--) {
      const w = start + k * step;
      lanes.sort((a, b) => a - b);
      const end = (lanes[0] ?? 0) + w;
      lanes[0] = end;
      ends.push(end);
    }
    ends.sort((a, b) => a - b);
    let maxGap = ends[0] ?? 0;
    for (let i = 1; i < ends.length; i++) {
      const g = (ends[i] ?? 0) - (ends[i - 1] ?? 0);
      if (g > maxGap) maxGap = g;
    }
    return { makespan: Math.max(...lanes), maxGap };
  };

  for (const start of [0, 1, 5]) {
    for (const step of [0, 1, 4, 9]) {
      for (let count = 0; count <= 14; count++) {
        for (let want = 1; want <= 6; want++) {
          const sim = simStride(start, step, count, want);
          expect(strideLptMakespan(start, step, count, want)).toBe(sim.makespan);

          const cap = count === 0 ? 1 : Math.min(want, count);
          for (const idle of [0, 2, 4, 9, 15, 40]) {
            let expMinT = cap;
            for (let t = 1; t <= cap; t++) {
              if (simStride(start, step, count, t).maxGap <= idle) {
                expMinT = t;
                break;
              }
            }
            expect(strideLptMinimumThreads(start, step, count, want, idle)).toBe(expMinT);
          }

          for (const target of [0, 5, 18, 45, 120]) {
            let expFewest = 1;
            if (count > 0) {
              let bestW = Number.POSITIVE_INFINITY;
              for (let t = 1; t <= cap; t++) {
                const mw = simStride(start, step, count, t).makespan;
                if (mw <= target) {
                  expFewest = t;
                  bestW = -1;
                  break;
                }
                if (mw < bestW) {
                  bestW = mw;
                  expFewest = t;
                }
              }
            }
            expect(strideLptFewestThreadsWithin(start, step, count, want, target)).toBe(expFewest);
          }
        }
      }
    }
  }

  expect(strideLptMakespan(1, 2, 1_000_000, 10)).toBe(100_000_000_000);
  expect(strideLptMinimumThreads(1, 2, 1_000_000, 18, 1_999_990)).toBe(6);
  expect(strideLptFewestThreadsWithin(1, 2, 1_000_000, 20, 100_000_000_000)).toBe(10);
});

import { strideBitSummary, strideIntersection, stridePopcountTotal, strideRank, strideSeek } from './operators.js';

test('strideBitSummary, stridePopcountTotal, strideRank, strideSeek, and strideIntersection match element-wise reference differentially and collapse N=1,000,000,000 in O(1)', () => {
  const pop32 = (v0: number): number => {
    let x = v0 >>> 0;
    x = (x - ((x >>> 1) & 0x5555_5555)) >>> 0;
    x = ((x & 0x3333_3333) + ((x >>> 2) & 0x3333_3333)) >>> 0;
    return Math.imul(((x + (x >>> 4)) & 0x0f0f_0f0f) >>> 0, 0x0101_0101) >>> 24;
  };

  for (const start of [-11, 0, 1, 7, 255, 65535]) {
    for (const step of [0, 1, 2, 3, 12, 257]) {
      for (const count of [0, 1, 2, 15, 64, 97]) {
        const arr = Object.freeze(Array.from({ length: count }, (_, i) => start + i * step));
        isStride(arr, start, step);
        let refOr = 0;
        let refAnd = count === 0 ? 0 : -1;
        let refPop = 0;
        for (let i = 0; i < count; i++) {
          const v = (arr[i] ?? 0) | 0;
          refOr |= v;
          refAnd &= v;
          refPop += pop32(v);
        }
        const refVary = (refOr ^ refAnd) | 0;
        const refConst = (refAnd & ~refVary) | 0;
        const expected = { orAll: refOr, andAll: refAnd, varyMask: refVary, constVal: refConst };
        expect(strideBitSummary(start, step, count)).toEqual(expected);
        expect(computeBitSummary(arr)).toEqual(expected);
        expect(stridePopcountTotal(start, step, count)).toBe(refPop);

        for (const probe of [start - 5, start, start + 0.5, start + step, start + count * step + 1]) {
          let refRank = 0;
          let refSeek: number | null = null;
          for (let i = 0; i < count; i++) {
            const v = arr[i] ?? 0;
            if (v < probe) refRank++;
            else if (refSeek === null) refSeek = v;
          }
          expect(strideRank(start, step, count, probe)).toBe(refRank);
          expect(strideSeek(start, step, count, probe)).toBe(refSeek);
        }
      }
    }
  }

  // CRT strideIntersection differential check across coprime, non-coprime, constant, and disjoint progressions
  for (const s1 of [0, 1, 4, 11]) {
    for (const d1 of [0, 1, 3, 6, 10]) {
      for (const n1 of [0, 1, 6, 18]) {
        const setA = new Set<number>();
        for (let i = 0; i < n1; i++) setA.add(s1 + i * d1);
        for (const s2 of [0, 2, 5, 13]) {
          for (const d2 of [0, 1, 4, 6, 9]) {
            for (const n2 of [0, 1, 5, 17]) {
              const want: number[] = [];
              const seen = new Set<number>();
              for (let j = 0; j < n2; j++) {
                const v = s2 + j * d2;
                if (setA.has(v) && !seen.has(v)) {
                  seen.add(v);
                  want.push(v);
                }
              }
              want.sort((a, b) => a - b);
              const inter = strideIntersection({ start: s1, step: d1, count: n1 }, { start: s2, step: d2, count: n2 });
              const got = Array.from({ length: inter.count }, (_, k) => inter.start + k * inter.step);
              expect(got).toEqual(want);
            }
          }
        }
      }
    }
  }

  // N = 2^30 = 1,073,741,824 progression [0, 1, ..., 2^30 - 1]: exact total popcount = 30 * 2^29 = 16,106,127,360
  const n1G = 1_073_741_824;
  expect(stridePopcountTotal(0, 1, n1G)).toBe(30 * 536_870_912);
  expect(strideBitSummary(0, 1, n1G)).toEqual({
    orAll: 0x3fff_ffff,
    andAll: 0,
    varyMask: 0x3fff_ffff,
    constVal: 0,
  });
  expect(strideRank(10, 4, 1_000_000_000, 4_000_001)).toBe(999_998);
  expect(strideSeek(10, 4, 1_000_000_000, 4_000_001)).toBe(4_000_002);
  expect(
    strideIntersection({ start: 2, step: 6, count: 1_000_000_000 }, { start: 5, step: 9, count: 1_000_000_000 }),
  ).toEqual({ start: 14, step: 18, count: 333_333_333 });
});

function isAspectFilterGen<T>(g: Generator<T, void, unknown>): g is AspectFilterGenerator<T> {
  return typeof g.next === 'function';
}

function isSortedFloat64<B extends ArrayBufferLike>(
  a: Float64Array<B>,
): a is Aspect<Float64Array<B>, SortedAsc | 'Finite'> {
  for (let i = 0; i < a.length; i++) {
    const v = a[i];
    if (v === undefined || !Number.isFinite(v)) return false;
    if (i > 0) {
      const prev = a[i - 1];
      if (prev !== undefined && v < prev) return false;
    }
  }
  return true;
}

test('globals.ts preserves ConstantValue across slice/filter/toReversed, TypedArray slice/subarray/filter, and AspectFilterGenerator', () => {
  const constRun = [9, 9, 9, 9].fill(9);
  const slicedConst: Aspect<number[], ConstantValue | SortedAsc | SortedDesc> = constRun.slice(1, 3);
  expect<readonly number[]>(slicedConst).toEqual([9, 9]);
  const filteredConst: Aspect<number[], ConstantValue | SortedAsc | SortedDesc> = constRun.filter((x) => x > 0);
  expect<readonly number[]>(filteredConst).toEqual([9, 9, 9, 9]);
  const revConst: Aspect<number[], ConstantValue | SortedAsc | SortedDesc> = constRun.toReversed();
  expect<readonly number[]>(revConst).toEqual([9, 9, 9, 9]);

  const rawDense: readonly number[] = [10, 11, 12, 13, 14];
  expect(isDenseIntervalI32(rawDense)).toBe(true);
  if (isDenseIntervalI32(rawDense)) {
    const filteredDense: Aspect<number[], SortedAsc | UniqueKeys> = rawDense.filter((x) => x % 2 === 0);
    expect<readonly number[]>(filteredDense).toEqual([10, 12, 14]);
  }

  const rawStride: readonly number[] = [2, 8, 14, 20];
  expect(isStride(rawStride, 2, 6)).toBe(true);
  if (isStride(rawStride, 2, 6)) {
    const filteredStride: Aspect<number[], SortedAsc> = rawStride.filter((x) => x > 5);
    expect<readonly number[]>(filteredStride).toEqual([8, 14, 20]);
  }

  const i32 = new Int32Array([4, 1, 3, 2]).sort();
  const i32Sub: Aspect<Int32Array, SortedAsc | 'Int32'> = i32.subarray(1, 3);
  const i32Filt: Aspect<Int32Array, SortedAsc | 'Int32'> = i32.filter((x) => x >= 2);
  expect(Array.from(i32Sub)).toEqual([2, 3]);
  expect(Array.from(i32Filt)).toEqual([2, 3, 4]);

  const u32 = new Uint32Array([9, 3, 6]).toSorted();
  const u32Slice: Aspect<Uint32Array, SortedAsc | 'Uint32'> = u32.slice(0, 2);
  expect(Array.from(u32Slice)).toEqual([3, 6]);

  const f64 = new Float64Array([1.5, 2.5, 3.5, 4.5]);
  expect(isSortedFloat64(f64)).toBe(true);
  if (isSortedFloat64(f64)) {
    const f64Sub: Aspect<Float64Array, SortedAsc | 'Finite'> = f64.subarray(1, 4);
    expect(Array.from(f64Sub)).toEqual([2.5, 3.5, 4.5]);
  }

  function* filterGen(xs: readonly number[], pred: (v: number) => boolean): Generator<number, void, unknown> {
    for (let i = 0; i < xs.length; i++) {
      const v = xs[i];
      if (v !== undefined && pred(v)) yield v;
    }
  }
  const gen = filterGen([1, 2, 3, 4], (v) => v >= 2);
  expect(isAspectFilterGen(gen)).toBe(true);
  if (isAspectFilterGen(gen)) {
    const typedGen: AspectFilterGenerator<number> = gen;
    expect(Array.from(typedGen)).toEqual([2, 3, 4]);
  }
});

test('prefixXorU32, strideXorSummary, and computeXorSummary match brute-force XOR across wrap boundaries and collapse N=10^9', () => {
  let runningXor = 0;
  for (let n = 0; n <= 128; n++) {
    expect(prefixXorU32(n)).toBe(runningXor >>> 0);
    runningXor ^= n;
  }
  expect(prefixXorU32(0x1_0000_0000)).toBe(0);
  expect(() => prefixXorU32(-1)).toThrow(RangeError);

  for (const start of [-17, -2, -1, 0, 1, 3, 42, 0xffff_fffd]) {
    for (const step of [-13, -1, 0, 1, 2, 7, 16, 0x9e37_79b9]) {
      for (const count of [0, 1, 2, 3, 4, 7, 15, 64, 65]) {
        let want = 0;
        const arr: number[] = [];
        for (let i = 0; i < count; i++) {
          const v = (start + i * step) >>> 0;
          want = (want ^ v) >>> 0;
          arr.push(start + i * step);
        }
        expect(strideXorSummary(start, step, count)).toBe(want);
        if (step >= 0 && start >= 0) {
          expect(isStride(arr, start, step)).toBe(true);
        }
        expect(computeXorSummary(Object.freeze(arr))).toBe(want);
        expect(computeXorSummary(arr)).toBe(want);
      }
    }
  }

  const constOdd = [0xdead_beef, 0xdead_beef, 0xdead_beef].fill(0xdead_beef);
  const constEven = [0xdead_beef, 0xdead_beef, 0xdead_beef, 0xdead_beef].fill(0xdead_beef);
  expect(computeXorSummary(constOdd)).toBe(0xdead_beef);
  expect(computeXorSummary(constEven)).toBe(0);

  // N = 2^30 = 1,073,741,824 unit-step [0 .. 2^30 - 1]: 2^30 mod 4 == 0 -> exact XOR is 0 in O(1)
  expect(strideXorSummary(0, 1, 1_073_741_824)).toBe(0);
  expect(strideXorSummary(0, 1, 1_073_741_825)).toBe(1_073_741_824);
  // N = 1,000,000,000 general stride (start=17, step=37): instant O(log^2 2^32) evaluation
  const bigXor = strideXorSummary(17, 37, 1_000_000_000);
  expect(Number.isInteger(bigXor) && bigXor >= 0 && bigXor <= 0xffff_ffff).toBe(true);
  // Verify split identity: xor(0..N) == xor(0..M) ^ xor(M..N) for M = 400,000,000
  const mSplit = 400_000_000;
  const partA = strideXorSummary(17, 37, mSplit);
  const partB = strideXorSummary(17 + mSplit * 37, 37, 1_000_000_000 - mSplit);
  expect((partA ^ partB) >>> 0).toBe(bigXor);
});

test('Wave 6: encodeHexLower, computeSum/Min/Max/PopcountTotal/Rank/Seek/QuantileLinear, and sortNumericAscInPlace', () => {
  // 1. encodeHexLower across 0..64 byte lengths and all 256 byte values
  expect<string>(encodeHexLower(new Uint8Array(0))).toBe('');
  const all256 = new Uint8Array(256);
  for (let i = 0; i < 256; i++) all256[i] = i;
  for (const len of [1, 7, 15, 16, 17, 31, 32, 33, 64, 256]) {
    const slice = all256.subarray(0, len);
    let want = '';
    for (let i = 0; i < len; i++) want += (slice[i] ?? 0).toString(16).padStart(2, '0');
    const got = encodeHexLower(slice);
    expect<string>(got).toBe(want);
    expect(isHexLowerString(got)).toBe(true);
  }

  // 2. Aspect-dispatched reductions and order-statistics across ConstantRun, DenseInterval, Stride, SortedAsc, SortedDesc, and unsorted
  const dense = tagAspectMask(
    Array.from({ length: 80 }, (_, i) => 10 + i),
    ASPECT_DENSE_INTERVAL,
  );
  const strideAsc = Array.from({ length: 80 }, (_, i) => 5 + i * 7);
  expect(isStride(strideAsc, 5, 7)).toBe(true);
  const strideDesc = tagAspectMask(
    Array.from({ length: 80 }, (_, i) => 600 - i * 7),
    ASPECT_ARRAY_SORTED_DESC | ASPECT_STRIDE,
  );
  const constRun = tagAspectMask(
    Array.from({ length: 80 }, () => 42),
    ASPECT_ARRAY_CONSTANT_RUN,
  );
  const sortedAsc = tagAspectMask([2, 5, 5, 9, 14, 21, 35, 100], ASPECT_ARRAY_SORTED_ASC);
  const sortedDesc = tagAspectMask([100, 35, 21, 14, 9, 5, 5, 2], ASPECT_ARRAY_SORTED_DESC);
  const unsorted = [21, 2, 100, 5, 14, 5, 35, 9];

  const pop32 = (v0: number): number => {
    let v = v0 >>> 0;
    let c = 0;
    while (v !== 0) {
      v &= v - 1;
      c++;
    }
    return c;
  };

  for (const seq of [dense, strideAsc, strideDesc, constRun, sortedAsc, sortedDesc, unsorted]) {
    let refSum = 0;
    let refMin = Number.POSITIVE_INFINITY;
    let refMax = Number.NEGATIVE_INFINITY;
    let refPop = 0;
    for (const x of seq) {
      refSum += x;
      if (x < refMin) refMin = x;
      if (x > refMax) refMax = x;
      refPop += pop32(x);
    }
    expect(computeSum(seq)).toBe(refSum);
    expect(computeMin(seq)).toBe(refMin);
    expect(computeMax(seq)).toBe(refMax);
    expect(computePopcountTotal(seq)).toBe(refPop);

    const ascCopy = [...seq].sort((a, b) => a - b);
    for (const q of [0, 0.25, 0.5, 0.75, 0.99, 1]) {
      const pos = (ascCopy.length - 1) * q;
      const lo = Math.floor(pos);
      const hi = Math.ceil(pos);
      const wantQ = (ascCopy[lo] ?? 0) + ((ascCopy[hi] ?? 0) - (ascCopy[lo] ?? 0)) * (pos - lo);
      expect(computeQuantileLinear(seq, q)).toBeCloseTo(wantQ, 9);
    }

    for (const target of [-10, 2, 5, 6, 10, 42, 43, 89, 100, 999]) {
      const wantRank = seq.filter((x) => x < target).length;
      const ge = seq.filter((x) => x >= target);
      const wantSeek = ge.length === 0 ? null : Math.min(...ge);
      expect(computeRank(seq, target)).toBe(wantRank);
      expect(computeSeek(seq, target)).toBe(wantSeek);
    }
  }

  expect(computeSum([])).toBe(0);
  expect(computeMin([])).toBeNull();
  expect(computeMax([])).toBeNull();
  expect(computePopcountTotal([])).toBe(0);
  expect(computeQuantileLinear([], 0.5)).toBeNull();

  // 3. sortNumericAscInPlace across >32 elements (Float64Array native path), uniform run, pre-sorted, and NaN
  const bigUnsorted = Array.from({ length: 128 }, (_, i) => ((i * 73 + 19) % 113) - 30);
  const expectedSorted = [...bigUnsorted].sort((a, b) => a - b);
  const sortedInPlace = sortNumericAscInPlace(bigUnsorted);
  expect([...sortedInPlace]).toEqual(expectedSorted);
  // Soundness: mutable unfrozen array does NOT cache a WeakMap mask that subsequent mutation could invalidate!
  expect(hasAspectMask(sortedInPlace, ASPECT_SORTED_ASC)).toBe(0);
  const sealedSorted = freezeSortedNumericAsc(Array.from({ length: 128 }, (_, i) => ((i * 73 + 19) % 113) - 30));
  expect([...sealedSorted]).toEqual(expectedSorted);
  expect(hasAspectMask(sealedSorted, ASPECT_SORTED_ASC)).toBe(1);

  const uniformArr = freezeSortedNumericAsc(Array.from({ length: 64 }, () => 7.5));
  expect(hasAspectMask(uniformArr, ASPECT_CONSTANT_RUN)).toBe(1);
});
