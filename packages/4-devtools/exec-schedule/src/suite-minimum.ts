import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import type { Acyclic, CheckFree, Immutable } from '@smoothbricks/aspects';
import {
  fewest_threads_within,
  type List,
  NIL,
  suite_minimum,
  suite_wall,
  whole_suite_minimum,
} from './pool-kernel.js';

/**
 * Whole-suite LPT makespan and minimum-thread calculations backed directly by the Bend2-proven
 * `pool-kernel`, with proven O(1) closed-form ConstantRun/Stride boustrophedon collapse,
 * O(log W) binary-searched Stride deadline sizing, and zero-allocation Float64Array binary
 * min-heap LPT evaluation for general heterogeneous safe-integer suites.
 */

export const DEFAULT_TEST_RESULTS_FILE = 'test-results.ndjson';

const MAX_KERNEL_NAT = 281_474_976_710_656; // 2 ** 48
const MAX_KERNEL_NAT_BIG = 281_474_976_710_656n;

interface SafeStride extends Acyclic {
  readonly start: number;
  readonly step: number;
  readonly count: number;
}

const ZERO_STRIDE: Immutable<SafeStride> = { start: 0, step: 0, count: 0 };
const EMPTY_F64 = new Float64Array(0);
const FROZEN_STRIDE_CACHE = new WeakMap<readonly number[], SafeStride | null>();

/**
 * Infers a dense non-negative safe-integer arithmetic progression (constant `step === 0`,
 * ascending `rawStep > 0`, or descending `rawStep < 0`, normalized to ascending `(start, step)`)
 * whose total work fits `< 2^48`. Memoizes in O(1) on `Object.isFrozen(xs)`.
 */
function inferSafeStride(xs: readonly number[]): SafeStride | null {
  const n = xs.length;
  if (n === 0) return ZERO_STRIDE;
  if (FROZEN_STRIDE_CACHE.has(xs)) {
    return FROZEN_STRIDE_CACHE.get(xs) ?? null;
  }
  const finish = (res: SafeStride | null): SafeStride | null => {
    if (Object.isFrozen(xs)) {
      FROZEN_STRIDE_CACHE.set(xs, res);
    }
    return res;
  };
  const x0 = xs[0];
  if (x0 === undefined || !Number.isSafeInteger(x0) || x0 < 0 || !(0 in xs)) return finish(null);
  if (n === 1) {
    return finish(x0 < MAX_KERNEL_NAT ? { start: x0, step: 0, count: 1 } : null);
  }
  const x1 = xs[1];
  if (x1 === undefined || !Number.isSafeInteger(x1) || x1 < 0 || !(1 in xs)) return finish(null);
  const rawStep = x1 - x0;
  for (let i = 2; i < n; i += 1) {
    if (xs[i] !== x0 + i * rawStep || !(i in xs)) return finish(null);
  }
  const last = x0 + (n - 1) * rawStep;
  if (!Number.isSafeInteger(last) || last < 0) return finish(null);
  const start = rawStep >= 0 ? x0 : last;
  const step = rawStep >= 0 ? rawStep : -rawStep;
  const bn = BigInt(n);
  const totalWork = bn * BigInt(start) + ((bn * (bn - 1n)) / 2n) * BigInt(step);
  if (totalWork >= MAX_KERNEL_NAT_BIG) return finish(null);
  return finish({ start, step, count: n });
}

function closedFormStrideWall(env: SafeStride, threads: number): number {
  const { start, step, count } = env;
  if (count === 0) return 0;
  const t = Math.min(Math.max(1, threads), count);
  if (step === 0) {
    return start === 0 ? 0 : Math.floor((count + t - 1) / t) * start;
  }
  const hi = start + (count - 1) * step;
  if (t === 1) {
    return count * start + ((count * (count - 1)) / 2) * step;
  }
  const pairs = Math.floor(count / (2 * t));
  const rem = count - 2 * pairs * t;
  const baseLoad = pairs === 0 ? 0 : pairs * (2 * hi - (2 * pairs * t - 1) * step);
  if (rem === 0) return baseLoad;
  const hiRem = hi - 2 * pairs * t * step;
  if (rem <= t) return baseLoad + hiRem;
  const foldLoad = 2 * hiRem - (2 * t - 1) * step;
  return baseLoad + (hiRem >= foldLoad ? hiRem : foldLoad);
}

function closedFormStrideMinimum(env: SafeStride, want: number, idleMs: number): number {
  const { start, step, count } = env;
  if (count === 0) return 1;
  const cap = Math.min(Math.max(1, want), count);
  const hi = start + (count - 1) * step;
  if (hi <= idleMs || cap <= 1) return 1;
  if (step === 0 || step > idleMs) return cap;
  const needed = 1 + Math.ceil((hi - idleMs) / step);
  return Math.min(cap, Math.max(2, needed));
}

function closedFormStrideFewestWithin(env: SafeStride, want: number, targetMs: number): number {
  const { start, step, count } = env;
  if (count === 0) return 1;
  const cap = Math.min(Math.max(1, want), count);
  if (cap <= 1) return 1;
  if (step === 0) {
    if (start === 0 || count * start <= targetMs) return 1;
    const qMax = targetMs >= start ? Math.floor(targetMs / start) : 0;
    if (qMax >= 1) {
      const needed = Math.floor((count + qMax - 1) / qMax);
      if (needed <= cap) return Math.max(1, needed);
    }
    const bestPerThread = Math.floor((count + cap - 1) / cap);
    return Math.max(1, Math.floor((count + bestPerThread - 1) / bestPerThread));
  }
  const totalSum = count * start + ((count * (count - 1)) / 2) * step;
  if (totalSum <= targetMs) return 1;
  const minAtCap = closedFormStrideWall(env, cap);
  const effectiveTarget = targetMs >= minAtCap ? targetMs : minAtCap;
  let lo = effectiveTarget > 0 ? Math.max(1, Math.min(cap, Math.ceil(totalSum / effectiveTarget))) : 1;
  let hi = cap;
  while (lo < hi) {
    const mid = lo + Math.floor((hi - lo) / 2);
    if (closedFormStrideWall(env, mid) <= effectiveTarget) {
      hi = mid;
    } else {
      lo = mid + 1;
    }
  }
  return lo;
}

function prepareSafeDescWalls(xs: readonly number[]): Float64Array | null {
  const n = xs.length;
  if (n === 0) return EMPTY_F64;
  const buf = new Float64Array(n);
  let sum = 0;
  let prev = Number.POSITIVE_INFINITY;
  let isDesc = true;
  for (let i = 0; i < n; i += 1) {
    const v = xs[i];
    if (v === undefined || !Number.isSafeInteger(v) || v < 0 || !(i in xs)) return null;
    sum += v;
    if (!(sum < MAX_KERNEL_NAT)) return null;
    if (v > prev) isDesc = false;
    prev = v;
    buf[i] = v;
  }
  if (!isDesc) {
    buf.sort();
    for (let l = 0, r = n - 1; l < r; l += 1, r -= 1) {
      const tmp = buf[l] ?? 0;
      buf[l] = buf[r] ?? 0;
      buf[r] = tmp;
    }
  }
  return buf;
}

function heapSiftDown(heap: Float64Array, size: number, idx0: number): void {
  let idx = idx0;
  const val = heap[idx] ?? 0;
  const half = size >>> 1;
  while (idx < half) {
    let child = (idx << 1) + 1;
    const right = child + 1;
    let childVal = heap[child] ?? 0;
    const rightVal = right < size ? (heap[right] ?? 0) : 0;
    if (right < size && rightVal < childVal) {
      child = right;
      childVal = rightVal;
    }
    if (val <= childVal) break;
    heap[idx] = childVal;
    idx = child;
  }
  heap[idx] = val;
}

function heapLptMakespan(descWalls: Float64Array, threads: number, scratchHeap?: Float64Array): number {
  const n = descWalls.length;
  if (n === 0) return 0;
  const t = Math.min(Math.max(1, threads), n);
  if (t === 1) {
    let sum = 0;
    for (let i = 0; i < n; i += 1) sum += descWalls[i] ?? 0;
    return sum;
  }
  if (t === n) return descWalls[0] ?? 0;
  const heap = scratchHeap !== undefined && scratchHeap.length >= t ? scratchHeap : new Float64Array(t);
  for (let j = 0; j < t; j += 1) {
    heap[j] = descWalls[t - 1 - j] ?? 0;
  }
  for (let i = t; i < n; i += 1) {
    const w = descWalls[i] ?? 0;
    if (w === 0) break;
    heap[0] = (heap[0] ?? 0) + w;
    heapSiftDown(heap, t, 0);
  }
  let maxLoad = 0;
  for (let j = 0; j < t; j += 1) {
    const cur = heap[j] ?? 0;
    if (cur > maxLoad) maxLoad = cur;
  }
  return maxLoad;
}

function heapKeepsFinishing(
  descWalls: Float64Array,
  t: number,
  idleMs: number,
  heapBuf: Float64Array,
  endsBuf: Float64Array,
): boolean {
  const minEnd = descWalls[t - 1] ?? 0;
  if (minEnd > idleMs) return false;
  const n = descWalls.length;
  for (let j = 0; j < t; j += 1) {
    const v = descWalls[t - 1 - j] ?? 0;
    heapBuf[j] = v;
    endsBuf[j] = v;
  }
  for (let i = t; i < n; i += 1) {
    const end = (heapBuf[0] ?? 0) + (descWalls[i] ?? 0);
    endsBuf[i] = end;
    heapBuf[0] = end;
    heapSiftDown(heapBuf, t, 0);
  }
  endsBuf.sort();
  if ((endsBuf[0] ?? 0) > idleMs) return false;
  for (let i = 1; i < n; i += 1) {
    if ((endsBuf[i] ?? 0) - (endsBuf[i - 1] ?? 0) > idleMs) return false;
  }
  return true;
}

function heapSuiteMinimum(descWalls: Float64Array, want: number, idleMs: number): number {
  const n = descWalls.length;
  if (n === 0) return 1;
  const cap = Math.min(Math.max(1, want), n);
  if (cap <= 1) return 1;
  if ((descWalls[cap - 2] ?? 0) > idleMs) return cap;
  let lo = 1;
  let hi = cap - 1;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if ((descWalls[mid - 1] ?? 0) <= idleMs) {
      hi = mid;
    } else {
      lo = mid + 1;
    }
  }
  const heapBuf = new Float64Array(cap);
  const endsBuf = new Float64Array(n);
  for (let t = lo; t < cap; t += 1) {
    if (heapKeepsFinishing(descWalls, t, idleMs, heapBuf, endsBuf)) return t;
  }
  return cap;
}

function heapFewestThreadsWithin(descWalls: Float64Array, want: number, targetMs: number): number {
  const n = descWalls.length;
  if (n === 0) return 1;
  const cap = Math.min(Math.max(1, want), n);
  const heapBuf = new Float64Array(cap);
  let bestT = 1;
  let bestW = Number.POSITIVE_INFINITY;
  for (let t = 1; t <= cap; t += 1) {
    const w = heapLptMakespan(descWalls, t, heapBuf);
    if (w <= targetMs) return t;
    if (w < bestW) {
      bestW = w;
      bestT = t;
    }
  }
  return bestT;
}

export async function readLastWalls(
  directory: string,
  resultsFile = DEFAULT_TEST_RESULTS_FILE,
): Promise<Map<string, number>> {
  let text: string;
  try {
    text = await readFile(join(directory, resultsFile), 'utf8');
  } catch {
    return new Map();
  }
  const walls = new Map<string, number>();
  for (const line of text.split('\n')) {
    if (line === '') continue;
    let row: unknown;
    try {
      row = JSON.parse(line);
    } catch {
      return new Map();
    }
    if (typeof row !== 'object' || row === null || !('durationMs' in row) || !('id' in row)) continue;
    const { id, durationMs: wall } = row;
    if (typeof id === 'string' && typeof wall === 'number' && Number.isFinite(wall) && wall >= 0) walls.set(id, wall);
  }
  return walls;
}

function isAlreadySortedDescDense(xs: readonly number[]): boolean {
  const n = xs.length;
  if (n <= 1) return n === 0 || (0 in xs && xs[0] !== undefined && !Number.isNaN(xs[0]));
  let prev = xs[0];
  if (prev === undefined || Number.isNaN(prev) || !(0 in xs)) return false;
  for (let i = 1; i < n; i += 1) {
    const cur = xs[i];
    if (cur === undefined || Number.isNaN(cur) || cur > prev || !(i in xs)) return false;
    prev = cur;
  }
  return true;
}

function wallsDescList(recordedWallsMs: readonly number[]): List<number> {
  const ordered = isAlreadySortedDescDense(recordedWallsMs)
    ? recordedWallsMs
    : [...recordedWallsMs].sort((a, b) => b - a);
  let list: List<number> = NIL;
  for (let i = ordered.length - 1; i >= 0; i -= 1) {
    const value = ordered[i];
    if (value !== undefined) list = { $: 'Con', head: value, tail: list };
  }
  return list;
}

/** @checkfree */
export function suiteMinimum(recordedWallsMs: readonly number[], want: number, idleMs: number): number {
  const normWant = Math.max(0, Math.floor(want));
  if (Number.isFinite(idleMs) && idleMs >= 0) {
    const stride = inferSafeStride(recordedWallsMs);
    if (stride !== null) {
      return closedFormStrideMinimum(stride, normWant, idleMs);
    }
    const descWalls = prepareSafeDescWalls(recordedWallsMs);
    if (descWalls !== null) {
      return heapSuiteMinimum(descWalls, normWant, idleMs);
    }
  }
  return suite_minimum(wallsDescList(recordedWallsMs), normWant, idleMs);
}

/** @checkfree */
export function suiteWall(recordedWallsMs: readonly number[], threads: number): CheckFree<number> {
  const normThreads = Math.max(0, Math.floor(threads));
  const stride = inferSafeStride(recordedWallsMs);
  if (stride !== null) {
    return closedFormStrideWall(stride, normThreads);
  }
  const descWalls = prepareSafeDescWalls(recordedWallsMs);
  if (descWalls !== null) {
    return heapLptMakespan(descWalls, normThreads);
  }
  return suite_wall(wallsDescList(recordedWallsMs), normThreads);
}

/** @checkfree */
export function fewestThreadsWithin(
  recordedWallsMs: readonly number[],
  want: number,
  targetMs: number,
): CheckFree<number> {
  const normWant = Math.max(0, Math.floor(want));
  if (Number.isFinite(targetMs) && targetMs >= 0) {
    const stride = inferSafeStride(recordedWallsMs);
    if (stride !== null) {
      return closedFormStrideFewestWithin(stride, normWant, targetMs);
    }
    const descWalls = prepareSafeDescWalls(recordedWallsMs);
    if (descWalls !== null) {
      return heapFewestThreadsWithin(descWalls, normWant, targetMs);
    }
  }
  return fewest_threads_within(wallsDescList(recordedWallsMs), normWant, targetMs);
}

export function wholeSuiteMinimum(
  recordedWallsMs: readonly number[],
  want: number,
  idleMs: number | undefined,
  agingMs?: number | null,
): number {
  if (idleMs !== undefined && (!Number.isFinite(idleMs) || idleMs < 0)) {
    throw new RangeError(`idleMs must be a finite non-negative number, got ${String(idleMs)}`);
  }
  if (agingMs !== undefined && agingMs !== null && (!Number.isFinite(agingMs) || agingMs < 0)) {
    throw new RangeError(`agingMs must be a finite non-negative number, got ${String(agingMs)}`);
  }
  if (recordedWallsMs.length === 0 || !Number.isFinite(want) || want <= 1) return 1;
  const normWant = Math.floor(want);
  const n = recordedWallsMs.length;
  const cap = Math.min(normWant, n);
  const stride = inferSafeStride(recordedWallsMs);
  if (stride !== null) {
    const liveMin = idleMs !== undefined ? closedFormStrideMinimum(stride, cap, idleMs) : 1;
    let floorMin = 1;
    if (agingMs !== undefined && agingMs !== null) {
      const targetMs = closedFormStrideWall(stride, cap) + agingMs;
      if (targetMs < MAX_KERNEL_NAT) {
        floorMin = closedFormStrideFewestWithin(stride, cap, targetMs);
      } else {
        return whole_suite_minimum(
          wallsDescList(recordedWallsMs),
          normWant,
          idleMs !== undefined,
          idleMs ?? 0,
          true,
          agingMs,
        );
      }
    }
    return Math.max(liveMin, floorMin);
  }
  const descWalls = prepareSafeDescWalls(recordedWallsMs);
  if (descWalls !== null) {
    const liveMin = idleMs !== undefined ? heapSuiteMinimum(descWalls, cap, idleMs) : 1;
    let floorMin = 1;
    if (agingMs !== undefined && agingMs !== null) {
      const targetMs = heapLptMakespan(descWalls, cap) + agingMs;
      if (targetMs < MAX_KERNEL_NAT) {
        floorMin = heapFewestThreadsWithin(descWalls, cap, targetMs);
      } else {
        return whole_suite_minimum(
          wallsDescList(recordedWallsMs),
          normWant,
          idleMs !== undefined,
          idleMs ?? 0,
          true,
          agingMs,
        );
      }
    }
    return Math.max(liveMin, floorMin);
  }
  return whole_suite_minimum(
    wallsDescList(recordedWallsMs),
    normWant,
    idleMs !== undefined,
    idleMs ?? 0,
    agingMs !== undefined && agingMs !== null,
    agingMs ?? 0,
  );
}
