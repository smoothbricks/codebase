import { describe, expect, test } from 'bun:test';
import type { Aspect } from './brands.js';
import type { SortedDesc, UniqueKeys } from './bytes.js';
import './globals.js';
import {
  ASPECT_ARRAY_DEFAULT,
  ASPECT_ARRAY_SORTED_ASC,
  ASPECT_ARRAY_SORTED_UNIQUE,
  ASPECT_BIDIR,
  ASPECT_CONTIGUOUS,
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
  isConstantRun,
  isPrefixSum,
  isStride,
  strideContains,
  strideIndexOf,
  strideSum,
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
