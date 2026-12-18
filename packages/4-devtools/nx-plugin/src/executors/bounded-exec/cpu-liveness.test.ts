import { describe, expect, it } from 'bun:test';
import {
  cpuProgressThresholdMs,
  cpuSampleIntervalMs,
  measureTreeCpuProgress,
  type TreeCpuEntry,
  type TreeCpuSnapshot,
} from '@smoothbricks/exec-schedule/tree-cpu-progress';
import type { ProcessLineage } from '@smoothbricks/procinfo';
import * as procinfo from '@smoothbricks/procinfo';
import { type CpuLivenessReader, readTreeCpuSnapshot } from './cpu-liveness.js';

const BASE_WALL_US = 1_792_000_000_000_000;
const MS_TO_NS = 1_000_000n;

function snapshot(
  sampledAtAwakeMs: number,
  entries: readonly TreeCpuEntry[],
  sampledAtWallUs = BASE_WALL_US + sampledAtAwakeMs * 1_000,
): TreeCpuSnapshot {
  return {
    sampledAtAwakeMs,
    sampledAtWallUs,
    processes: new Map(entries.map((entry) => [entry.pid, entry])),
  };
}

describe('cpu-liveness pure core', () => {
  it.each<[number, number]>([
    [180_000, 15_000],
    [60_000, 15_000],
    [20_000, 5_000],
    [2_000, 500],
    [400, 250],
  ])('clamps sampling cadence for idleMs=%i to %ims', (idleMs, expected) => {
    expect(cpuSampleIntervalMs(idleMs)).toBe(expected);
  });

  it.each<[number, number]>([
    [0, 100],
    [500, 100],
    [2_000, 100],
    [5_000, 250],
    [15_000, 750],
  ])('computes CPU progress threshold for %ims elapsed as %ims', (elapsedMs, expected) => {
    expect(cpuProgressThresholdMs(elapsedMs)).toBe(expected);
  });

  it.each<[string, TreeCpuSnapshot, TreeCpuSnapshot, { progressed: boolean; gainedMs: number; thresholdMs: number }]>([
    [
      'sleeping process tree with zero CPU delta is stalled',
      snapshot(15_000, [{ pid: 100, startedUs: BASE_WALL_US, cpuNs: 200n * MS_TO_NS }]),
      snapshot(30_000, [{ pid: 100, startedUs: BASE_WALL_US, cpuNs: 200n * MS_TO_NS }]),
      { progressed: false, gainedMs: 0, thresholdMs: 750 },
    ],
    [
      'tiny heartbeat below 5% core threshold does not count as active CPU progress',
      snapshot(15_000, [{ pid: 100, startedUs: BASE_WALL_US, cpuNs: 100n * MS_TO_NS }]),
      snapshot(30_000, [{ pid: 100, startedUs: BASE_WALL_US, cpuNs: 120n * MS_TO_NS }]),
      { progressed: false, gainedMs: 20, thresholdMs: 750 },
    ],
    [
      'active compiler daemons summed across descendants prove progress',
      snapshot(15_000, [
        { pid: 100, startedUs: BASE_WALL_US, cpuNs: 500n * MS_TO_NS },
        { pid: 101, startedUs: BASE_WALL_US, cpuNs: 1_000n * MS_TO_NS },
        { pid: 102, startedUs: BASE_WALL_US, cpuNs: 2_000n * MS_TO_NS },
      ]),
      snapshot(30_000, [
        { pid: 100, startedUs: BASE_WALL_US, cpuNs: 510n * MS_TO_NS },
        { pid: 101, startedUs: BASE_WALL_US, cpuNs: 1_400n * MS_TO_NS },
        { pid: 102, startedUs: BASE_WALL_US, cpuNs: 2_500n * MS_TO_NS },
      ]),
      { progressed: true, gainedMs: 910, thresholdMs: 750 },
    ],
    [
      'newly spawned child worker burning CPU during the interval counts its accumulated CPU',
      snapshot(15_000, [{ pid: 100, startedUs: BASE_WALL_US, cpuNs: 100n * MS_TO_NS }]),
      snapshot(30_000, [
        { pid: 100, startedUs: BASE_WALL_US, cpuNs: 100n * MS_TO_NS },
        { pid: 205, startedUs: BASE_WALL_US + 16_000_000, cpuNs: 1_200n * MS_TO_NS },
      ]),
      { progressed: true, gainedMs: 1_200, thresholdMs: 750 },
    ],
    [
      'reused PID with a newer start timestamp counts as a fresh process',
      snapshot(15_000, [{ pid: 205, startedUs: BASE_WALL_US, cpuNs: 50_000n * MS_TO_NS }]),
      snapshot(30_000, [{ pid: 205, startedUs: BASE_WALL_US + 20_000_000, cpuNs: 900n * MS_TO_NS }]),
      { progressed: true, gainedMs: 900, thresholdMs: 750 },
    ],
    [
      'zero elapsed awake time never fabricates CPU progress',
      snapshot(15_000, [{ pid: 100, startedUs: BASE_WALL_US, cpuNs: 100n * MS_TO_NS }]),
      snapshot(15_000, [{ pid: 100, startedUs: BASE_WALL_US, cpuNs: 5_000n * MS_TO_NS }]),
      { progressed: false, gainedMs: 0, thresholdMs: 100 },
    ],
  ])('%s', (_label, before, after, expected) => {
    expect(measureTreeCpuProgress(before, after)).toMatchObject(expected);
  });

  it('walks descendants and process-group members, skips zombies, and fails closed on reader errors', () => {
    const fakeReader: CpuLivenessReader = {
      processGroups: {
        pids: () => [10, 30],
        members: () => [],
        cpu: () => 0n,
      },
      processLineages: (pids) =>
        pids.flatMap((pid): ProcessLineage[] => {
          if (pid === 10) return [{ pid: 10, ppid: 1, pgid: 10, zombie: false }];
          if (pid === 20) return [{ pid: 20, ppid: 10, pgid: 10, zombie: false }];
          if (pid === 25) return [{ pid: 25, ppid: 10, pgid: 10, zombie: true }];
          if (pid === 30) return [{ pid: 30, ppid: 1, pgid: 10, zombie: false }];
          return [];
        }),
      childPids: (pid) => (pid === 10 ? [20, 25, 999] : []),
      startedUs: (pid) => BASE_WALL_US + pid,
      cpuTimeNs: (pid) => BigInt(pid) * 10n * MS_TO_NS,
    };
    const tree = readTreeCpuSnapshot(fakeReader, 10, 10, 5_000, BASE_WALL_US + 5_000_000);
    expect(tree).not.toBeNull();
    expect([...(tree?.processes.keys() ?? [])].sort((a, b) => a - b)).toEqual([10, 20, 30]);
    expect(tree?.processes.get(20)?.cpuNs).toBe(200n * MS_TO_NS);

    const broken: CpuLivenessReader = {
      ...fakeReader,
      processGroups: null,
      processLineages: () => {
        throw new Error('procinfo unavailable');
      },
    };
    expect(readTreeCpuSnapshot(broken, 10, null, 5_000, BASE_WALL_US)).toBeNull();
  });

  it('reads the current process natively through @smoothbricks/procinfo without spawning ps', () => {
    if (process.platform === 'win32') return;
    const snap = readTreeCpuSnapshot(procinfo, process.pid, null, 1_000, Date.now() * 1_000);
    expect(snap).not.toBeNull();
    const self = snap?.processes.get(process.pid);
    expect(self).toBeDefined();
    expect(self?.startedUs).toBeGreaterThan(0);
    expect((self?.cpuNs ?? -1n) >= 0n).toBe(true);
  });
});
