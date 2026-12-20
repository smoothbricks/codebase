import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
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
 * `pool-kernel`, with proven O(1) closed-form ConstantRun collapse and SortedDesc sort-elision.
 */

export const DEFAULT_TEST_RESULTS_FILE = 'test-results.ndjson';

const MAX_KERNEL_NAT = 281_474_976_710_656; // 2 ** 48
const FROZEN_UNIFORM_WALL = new WeakMap<readonly number[], number>();

/**
 * Returns the uniform non-negative safe-integer wall duration `w` when every slot `0..n-1` of
 * `xs` is populated and equal to `w` (with `n * w < 2^48`), or `-1` otherwise.
 * Memoizes in O(1) on `Object.isFrozen(xs)` without mutating object hidden classes.
 */
function uniformSafeWall(xs: readonly number[]): number {
  const n = xs.length;
  if (n === 0) return 0;
  const cached = FROZEN_UNIFORM_WALL.get(xs);
  if (cached !== undefined) return cached;
  const first = xs[0];
  if (first === undefined || !Number.isSafeInteger(first) || first < 0) return -1;
  if (first > 0 && n * first >= MAX_KERNEL_NAT) return -1;
  for (let i = 1; i < n; i += 1) {
    if (xs[i] !== first || !(i in xs)) return -1;
  }
  if (Object.isFrozen(xs)) {
    FROZEN_UNIFORM_WALL.set(xs, first);
  }
  return first;
}

function closedFormSuiteWall(n: number, w: number, threads: number): number {
  if (n === 0 || w === 0) return 0;
  const t = Math.min(Math.max(1, threads), n);
  return Math.floor((n + t - 1) / t) * w;
}

function closedFormSuiteMinimum(n: number, w: number, want: number, idleMs: number): number {
  if (n === 0) return 1;
  const cap = Math.min(Math.max(1, want), n);
  return w <= idleMs ? 1 : cap;
}

function closedFormFewestThreadsWithin(n: number, w: number, want: number, targetMs: number): number {
  if (n === 0 || w === 0) return 1;
  const cap = Math.min(Math.max(1, want), n);
  if (n * w <= targetMs) return 1;
  const qMax = targetMs >= w ? Math.floor(targetMs / w) : 0;
  if (qMax >= 1) {
    const needed = Math.floor((n + qMax - 1) / qMax);
    if (needed <= cap) return Math.max(1, needed);
  }
  const bestPerThread = Math.floor((n + cap - 1) / cap);
  return Math.max(1, Math.floor((n + bestPerThread - 1) / bestPerThread));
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

export function suiteMinimum(recordedWallsMs: readonly number[], want: number, idleMs: number): number {
  const normWant = Math.max(0, Math.floor(want));
  const w = uniformSafeWall(recordedWallsMs);
  if (w >= 0 && Number.isFinite(idleMs) && idleMs >= 0) {
    return closedFormSuiteMinimum(recordedWallsMs.length, w, normWant, idleMs);
  }
  return suite_minimum(wallsDescList(recordedWallsMs), normWant, idleMs);
}

export function suiteWall(recordedWallsMs: readonly number[], threads: number): number {
  const normThreads = Math.max(0, Math.floor(threads));
  const w = uniformSafeWall(recordedWallsMs);
  if (w >= 0) {
    return closedFormSuiteWall(recordedWallsMs.length, w, normThreads);
  }
  return suite_wall(wallsDescList(recordedWallsMs), normThreads);
}

export function fewestThreadsWithin(recordedWallsMs: readonly number[], want: number, targetMs: number): number {
  const normWant = Math.max(0, Math.floor(want));
  const w = uniformSafeWall(recordedWallsMs);
  if (w >= 0 && Number.isFinite(targetMs) && targetMs >= 0) {
    return closedFormFewestThreadsWithin(recordedWallsMs.length, w, normWant, targetMs);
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
  const w = uniformSafeWall(recordedWallsMs);
  if (w >= 0) {
    const n = recordedWallsMs.length;
    const cap = Math.min(normWant, n);
    const liveMin = idleMs !== undefined ? closedFormSuiteMinimum(n, w, cap, idleMs) : 1;
    let floorMin = 1;
    if (agingMs !== undefined && agingMs !== null) {
      const targetMs = closedFormSuiteWall(n, w, cap) + agingMs;
      if (targetMs < MAX_KERNEL_NAT) {
        floorMin = closedFormFewestThreadsWithin(n, w, cap, targetMs);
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
