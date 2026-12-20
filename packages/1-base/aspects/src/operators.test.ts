import { describe, expect, test } from 'bun:test';
import { computeBitSummary, isConstantRun, isPrefixSum, isStride } from './operators.js';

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
});
