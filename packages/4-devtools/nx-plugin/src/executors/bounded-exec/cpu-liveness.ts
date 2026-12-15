import { cpu_progress_threshold_ms, cpu_sample_interval_ms } from '@smoothbricks/exec-schedule/sizing-kernel';
import * as procinfo from '@smoothbricks/procinfo';
import { atClockDeadline } from './awake-clock.js';

/**
 * Native kernel CPU liveness observer for `bounded-exec` (specs/cowshed/08_testing.md, "Integration tests").
 *
 * `idleTimeoutMs` catches genuinely wedged/stalled tasks (zero forward motion, sleeping on a dead socket, lock or
 * stdin). Under heavy host contention, healthy multi-process compiler/test work can stretch past `idleTimeoutMs`
 * without finishing a test yet while actively burning CPU. This module reads the runner's process tree directly from
 * the kernel through `@smoothbricks/procinfo` (never spawning `ps`) so an actively CPU-progressing tree extends
 * `idleTimeoutMs` up to the hard `cpuActiveTimeoutMs` ceiling (`bounds.ts`), while a sleeping hang still expires
 * promptly at `idleTimeoutMs` and a runaway spin-loop still expires at the hard ceiling.
 */

/** Share of one CPU core across the process tree that proves active CPU progress over a sample window. */
export const CPU_LIVENESS_RATIO = 0.05;
/** Floor in milliseconds so tiny timer heartbeats and short windows never count as active CPU progress. */
export const MIN_CPU_LIVENESS_MS = 100;
/** Shortest sampling interval in milliseconds. */
export const MIN_CPU_SAMPLE_INTERVAL_MS = 250;
/** Longest sampling interval in milliseconds (keeps overhead negligible on long runs). */
export const MAX_CPU_SAMPLE_INTERVAL_MS = 15_000;
/** Wall-clock slack (microseconds) when classifying a newly spawned process against the prior snapshot's wall time. */
const NEW_PROCESS_SLACK_US = 1_000_000;

/** The kernel process-fact surface read for CPU liveness; injectable so tests can fake the OS cleanly. */
export type CpuLivenessReader = Pick<
  typeof procinfo,
  'childPids' | 'cpuTimeNs' | 'processGroups' | 'processLineages' | 'startedUs'
>;

export interface TreeCpuEntry {
  readonly pid: number;
  readonly startedUs: number;
  readonly cpuNs: bigint;
}

export interface TreeCpuSnapshot {
  readonly sampledAtAwakeMs: number;
  readonly sampledAtWallUs: number;
  readonly processes: ReadonlyMap<number, TreeCpuEntry>;
}

export interface CpuProgressReading {
  readonly progressed: boolean;
  readonly gainedMs: number;
  readonly thresholdMs: number;
  readonly elapsedAwakeMs: number;
}

/** Sampling cadence for an idle bound: one quarter of `idleMs`, clamped to `[250 ms, 15 s]`. */
export function cpuSampleIntervalMs(idleMs: number): number {
  return cpu_sample_interval_ms(Math.max(0, Math.floor(idleMs)));
}

/** Least total process-tree CPU time (ms) over `elapsedAwakeMs` that proves active CPU progress. */
export function cpuProgressThresholdMs(elapsedAwakeMs: number): number {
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
export function measureTreeCpuProgress(before: TreeCpuSnapshot, after: TreeCpuSnapshot): CpuProgressReading {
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

/**
 * Read a single kernel CPU snapshot of `rootPid`, its descendants, and (where supported) its process group `pgid`.
 * Vanished or exited processes are skipped; a reader-level failure returns `null` (fail-closed: unreadable CPU never
 * fabricates progress).
 */
export function readTreeCpuSnapshot(
  reader: CpuLivenessReader,
  rootPid: number,
  pgid: number | null,
  sampledAtAwakeMs: number,
  sampledAtWallUs: number,
): TreeCpuSnapshot | null {
  try {
    const groups = reader.processGroups;
    const pending = [rootPid, ...(pgid === null || groups === null ? [] : groups.pids(pgid))];
    const seen = new Set<number>();
    const processes = new Map<number, TreeCpuEntry>();
    for (let pid = pending.pop(); pid !== undefined; pid = pending.pop()) {
      if (seen.has(pid)) continue;
      seen.add(pid);
      const [lineage] = reader.processLineages([pid]);
      if (lineage === undefined || lineage.zombie) continue;
      let startedUs: number | null = null;
      let cpuNs: bigint | null = null;
      try {
        startedUs = reader.startedUs(pid);
        cpuNs = reader.cpuTimeNs(pid);
      } catch {
        // Process exited or became uninspectable between listing and reading.
      }
      if (startedUs !== null && cpuNs !== null) {
        processes.set(pid, { pid, startedUs, cpuNs });
      }
      try {
        pending.push(...reader.childPids(pid));
      } catch {
        // Process exited before its children could be listed.
      }
    }
    return { sampledAtAwakeMs, sampledAtWallUs, processes };
  } catch {
    return null;
  }
}

export interface CpuLivenessOptions {
  readonly idleMs: number;
  readonly awakeNow: () => number;
  readonly wallNowUs?: () => number;
  readonly pid: () => number | null;
  readonly pgid: () => number | null;
  readonly over: () => boolean;
  readonly testing: () => boolean;
  readonly canExtend: () => boolean;
  readonly onActive: (atAwakeMs: number) => void;
  readonly reader?: CpuLivenessReader;
}

/** Thin imperative shell over `measureTreeCpuProgress` and `readTreeCpuSnapshot`. */
export class CpuLivenessMonitor {
  readonly #intervalMs: number;
  readonly #reader: CpuLivenessReader;
  readonly #wallNowUs: () => number;
  #previous: TreeCpuSnapshot | null = null;
  #cancelTimer: (() => void) | undefined;
  #stopped = false;

  constructor(private readonly options: CpuLivenessOptions) {
    this.#intervalMs = cpuSampleIntervalMs(options.idleMs);
    this.#reader = options.reader ?? procinfo;
    this.#wallNowUs = options.wallNowUs ?? (() => Date.now() * 1_000);
  }

  /** Arm periodic sampling while an extendable idle bound is active. */
  arm(): void {
    if (this.#stopped || this.options.over() || !this.options.testing() || !this.options.canExtend()) {
      this.#disarm();
      return;
    }
    if (this.#cancelTimer !== undefined) return;
    this.#scheduleNext();
  }

  /** Clear the baseline and timer when a fresh idle interval starts or idle pauses. */
  reset(): void {
    this.#previous = null;
    this.#disarm();
  }

  /** Permanently stop monitoring once the command settles or expires. */
  stop(): void {
    this.#stopped = true;
    this.#previous = null;
    this.#disarm();
  }

  /** Immediate synchronous kernel CPU check before idle expiry so recent CPU progress is never missed. */
  checkNow(): boolean {
    if (this.#stopped || this.options.over() || !this.options.testing() || !this.options.canExtend()) {
      return false;
    }
    return this.#sample(false);
  }

  #disarm(): void {
    this.#cancelTimer?.();
    this.#cancelTimer = undefined;
  }

  #scheduleNext(): void {
    this.#disarm();
    if (this.#stopped || this.options.over() || !this.options.testing() || !this.options.canExtend()) {
      return;
    }
    const targetAwakeMs = this.options.awakeNow() + this.#intervalMs;
    this.#cancelTimer = atClockDeadline(targetAwakeMs, this.options.awakeNow, () => {
      this.#cancelTimer = undefined;
      if (this.#stopped || this.options.over() || !this.options.testing() || !this.options.canExtend()) {
        return;
      }
      this.#sample(true);
      this.#scheduleNext();
    });
  }

  #sample(periodic: boolean): boolean {
    const pid = this.options.pid();
    if (pid === null) return false;
    const snapshot = readTreeCpuSnapshot(
      this.#reader,
      pid,
      this.options.pgid(),
      this.options.awakeNow(),
      this.#wallNowUs(),
    );
    if (snapshot === null) return false;
    if (this.#previous === null) {
      this.#previous = snapshot;
      return false;
    }
    const reading = measureTreeCpuProgress(this.#previous, snapshot);
    if (reading.progressed) {
      this.#previous = snapshot;
      this.options.onActive(snapshot.sampledAtAwakeMs);
      return true;
    }
    if (periodic && reading.elapsedAwakeMs >= this.#intervalMs) {
      this.#previous = snapshot;
    }
    return false;
  }
}
