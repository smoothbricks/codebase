import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import {
  fewest_threads_within,
  type List,
  NIL,
  suite_minimum,
  suite_wall,
  whole_suite_minimum,
} from './schedule-kernel.js';
import { TEST_RESULTS_FILE } from './test-results.js';

/**
 * The minimum a whole-suite test leaf names on its reservation (specs/cowshed/05_gateway.md, "A minimum for a whole
 * suite"): delegates all LPT makespan and minimum-thread calculations to the Bend2-proven kernel
 * (`schedule-kernel.ts`).
 */

export async function readLastWalls(directory: string): Promise<Map<string, number>> {
  let text: string;
  try {
    text = await readFile(join(directory, TEST_RESULTS_FILE), 'utf8');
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

function wallsDescList(recordedWallsMs: readonly number[]): List<number> {
  const sorted = [...recordedWallsMs].sort((a, b) => b - a);
  let list: List<number> = NIL;
  for (let i = sorted.length - 1; i >= 0; i -= 1) {
    const value = sorted[i];
    if (value !== undefined) list = { $: 'Con', head: value, tail: list };
  }
  return list;
}

export function suiteMinimum(recordedWallsMs: readonly number[], want: number, idleMs: number): number {
  return suite_minimum(wallsDescList(recordedWallsMs), Math.max(0, Math.floor(want)), idleMs);
}

export function suiteWall(recordedWallsMs: readonly number[], threads: number): number {
  return suite_wall(wallsDescList(recordedWallsMs), Math.max(0, Math.floor(threads)));
}

export function fewestThreadsWithin(recordedWallsMs: readonly number[], want: number, targetMs: number): number {
  return fewest_threads_within(wallsDescList(recordedWallsMs), Math.max(0, Math.floor(want)), targetMs);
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
  return whole_suite_minimum(
    wallsDescList(recordedWallsMs),
    Math.floor(want),
    idleMs !== undefined,
    idleMs ?? 0,
    agingMs !== undefined && agingMs !== null,
    agingMs ?? 0,
  );
}
