import type { Acyclic, CheckFree, NoThrow, Steady } from '@smoothbricks/aspects';
import { cpu_progress_threshold_ms, cpu_sample_interval_ms } from './sizing-kernel.js';

/**
 * Pure CPU-progress decision for an idle bound (specs/cowshed/08_testing.md, "Integration tests").
 *
 * An idle bound ends a run that reports nothing, and a multi-process compile or test run can stay silent past it while
 * it burns CPU. Two kernel CPU snapshots of the run's process tree, compared here, say whether the tree gained enough
 * CPU time to count as active. The caller reads the snapshots from the kernel and feeds an active reading to
 * `stepBounds` as `cpu-active`, which extends the idle bound up to the hard `cpuActiveTimeoutMs` ceiling (`bounds.ts`).
 * The thresholds are the Bend2-proven `sizing-kernel` ones.
 */

/** Milliseconds on the awake clock (monotonic, host sleep excluded): an instant or a span of it. */
export type AwakeMs = number & { readonly __unit?: 'awake-ms' };
/** Milliseconds of kernel CPU time summed over a process tree. */
export type CpuMs = number & { readonly __unit?: 'cpu-ms' };

/** Wall-clock slack (microseconds) when classifying a newly spawned process against the prior snapshot's wall time. */
const NEW_PROCESS_SLACK_US = 1_000_000;

export interface TreeCpuEntry extends Acyclic {
  readonly pid: number;
  readonly startedUs: number;
  readonly cpuNs: bigint;
}

export interface TreeCpuSnapshot {
  readonly sampledAtAwakeMs: AwakeMs;
  readonly sampledAtWallUs: number;
  readonly processes: ReadonlyMap<number, TreeCpuEntry>;
}

export interface CpuProgressReading extends Acyclic {
  readonly progressed: boolean;
  readonly gainedMs: CpuMs;
  readonly thresholdMs: CpuMs;
  readonly elapsedAwakeMs: AwakeMs;
}

/** Sampling cadence for an idle bound: one quarter of `idleMs`, clamped to `[250 ms, 15 s]`. */
/** @checkfree */
export function cpuSampleIntervalMs(idleMs: AwakeMs): NoThrow<CheckFree<Steady<AwakeMs>>> {
  return cpu_sample_interval_ms(Math.max(0, Math.floor(idleMs)));
}

/** Least total process-tree CPU time (ms) over `elapsedAwakeMs` that proves active CPU progress. */
/** @checkfree */
export function cpuProgressThresholdMs(elapsedAwakeMs: AwakeMs): CheckFree<Steady<CpuMs>> {
  return cpu_progress_threshold_ms(Math.max(0, elapsedAwakeMs));
}

/**
 * Compare two kernel CPU snapshots of a runner's tree.
 *
 * - A process present in both snapshots with the same `(pid, startedUs)` contributes its positive CPU delta.
 * - A process absent from `before` (or a reused PID with a newer `startedUs`) whose start timestamp falls at or after
 *   `before.sampledAtWallUs` (within `NEW_PROCESS_SLACK_US`) contributes its accumulated CPU time.
 * - Zero or negative awake elapsed time never proves progress (protects against host-sleep edge cases).
 */
/** @checkfree */
export function measureTreeCpuProgress(before: TreeCpuSnapshot, after: TreeCpuSnapshot): CheckFree<CpuProgressReading> {
  const elapsedAwakeMs = Math.max(0, after.sampledAtAwakeMs - before.sampledAtAwakeMs);
  const thresholdMs = cpuProgressThresholdMs(elapsedAwakeMs);
  if (elapsedAwakeMs <= 0) {
    return { progressed: false, gainedMs: 0, thresholdMs, elapsedAwakeMs };
  }
  let gainedNs = 0n;
  for (const [pid, curr] of after.processes) {
    const prev = before.processes.get(pid);
    if (prev !== undefined && prev.startedUs === curr.startedUs) {
      if (curr.cpuNs > prev.cpuNs) {
        gainedNs += curr.cpuNs - prev.cpuNs;
      }
    } else if (curr.startedUs >= before.sampledAtWallUs - NEW_PROCESS_SLACK_US) {
      gainedNs += curr.cpuNs;
    }
  }
  const gainedMs = Number(gainedNs / 1_000n) / 1_000;
  return {
    progressed: gainedMs >= thresholdMs,
    gainedMs,
    thresholdMs,
    elapsedAwakeMs,
  };
}
