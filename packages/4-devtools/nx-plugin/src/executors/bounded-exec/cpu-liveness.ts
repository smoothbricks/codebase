import {
  cpuSampleIntervalMs,
  measureTreeCpuProgress,
  type TreeCpuEntry,
  type TreeCpuSnapshot,
} from '@smoothbricks/exec-schedule/tree-cpu-progress';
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

/** The kernel process-fact surface read for CPU liveness; injectable so tests can fake the OS cleanly. */
export type CpuLivenessReader = Pick<
  typeof procinfo,
  'childPids' | 'cpuTimeNs' | 'processGroups' | 'processLineages' | 'startedUs'
>;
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
