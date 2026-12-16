import type { IOType } from 'node:child_process';
import type { Readable } from 'node:stream';
import { fileURLToPath } from 'node:url';
import type { PeakObservationSource } from '@smoothbricks/exec-schedule/admission';
import typia from 'typia';
import { HOST_MEMORY } from './host-memory.js';
import { resolveOnPath } from './runtime-pin.js';

/**
 * A leaf's memory peak (specs/cowshed/05_gateway.md, "Without mbx, every Nx run budgets itself"; 13_telemetry.md, "Job
 * resource peaks"): the largest sum of what the exited command's process tree held side by side, as its waiter
 * (`peak-waiter.ts`) sampled it, never less than the command's rusage `ru_maxrss`, which the waiter also reads. The
 * leaf runs no cgroup of its own, even under a cowshed supervisor, whose subtree of the command is an observed fold
 * inside the job's cgroup (07_api.md, `JobSubtreeHandle`), so the peak is read from the leaf's own tree on Linux and
 * macOS alike. The executor writes it into the task's record, and the task's next run is charged it in its run's pool.
 */

/** The descriptor the waiter reports on: past the lifecycle channel (3), the subtree admission (4) and mbx's grant (5). */
export const PEAK_FD = 6;

/** The waiter's module, in the form this one was loaded in: compiled JavaScript under Nx, TypeScript under Bun. */
const WAITER = fileURLToPath(
  new URL(import.meta.url.endsWith('.ts') ? './peak-waiter.ts' : './peak-waiter.js', import.meta.url),
);

/** Explicit owner-guard retirement verdict reported by `peak-waiter.ts` on `PEAK_FD`. */
export type WaiterOwnerRetirement = { readonly ok: true } | { readonly ok: false; readonly reason: string };

/**
 * One JSON line the waiter writes: the command's pid once it started it, then, once the command ended, its peak in
 * bytes or why it has none, and for lock-guarded runs an explicit `ownerRetired` verdict.
 */
type WaiterLine =
  | { readonly started: number & typia.tags.Type<'uint32'> }
  | { readonly peakBytes: number & typia.tags.Type<'uint64'>; readonly source?: PeakObservationSource }
  | { readonly unmeasured: string }
  | { readonly retireFailed: string }
  | { readonly ownerRetired: WaiterOwnerRetirement };
const isWaiterLine = typia.createEquals<WaiterLine>();

/** A leaf's peak in bytes (with its winning source), or why it went unmeasured. */
export type LeafPeak =
  | { readonly kind: 'measured'; readonly bytes: number; readonly source: PeakObservationSource }
  | { readonly kind: 'unmeasured'; readonly reason: string };

/** The Bun a leaf's waiter runs on, or why its peak goes unmeasured. */
export type PeakWaiter =
  { readonly kind: 'waiter'; readonly runtime: string } | { readonly kind: 'unmeasured'; readonly reason: string };

/**
 * The Bun that runs this executor, else the first `bun` on the executor's own PATH, never one a target's environment
 * names: the programs it runs (the peak waiter, the capture reader) are the executor's, not the command's.
 */
export function executorBun(): string | null {
  return process.versions.bun === undefined ? resolveOnPath('bun', process.env.PATH, process.cwd()) : process.execPath;
}

/** The waiter on {@link executorBun}, or why a leaf's peak goes unmeasured. */
export function peakWaiter(): PeakWaiter {
  if (HOST_MEMORY === null) {
    return { kind: 'unmeasured', reason: `${process.platform} has no reader of a leaf's peak` };
  }
  const runtime = executorBun();
  return runtime === null
    ? { kind: 'unmeasured', reason: 'no bun is on PATH to wait on the command and read its rusage' }
    : { kind: 'waiter', runtime };
}

/**
 * The spawn of `file args` under the waiter on `runtime`. `descriptors` are the command's own past stderr, from fd 3:
 * the waiter passes each one that is not ignored at its own number, and takes `PEAK_FD` for its report. The runtime's
 * config is empty, so no preload a workspace's `bunfig.toml` names runs in the waiter.
 */
export function underWaiter(
  runtime: string,
  file: string,
  args: readonly string[],
  descriptors: readonly IOType[],
): { file: string; args: string[]; stdio: IOType[] } {
  if (descriptors.length > PEAK_FD - 3) {
    throw new RangeError(
      `a leaf's own descriptors end before ${PEAK_FD}, the waiter's report; it names ${descriptors.length + 3}`,
    );
  }
  const passed = descriptors.flatMap((io, at) => (io === 'ignore' ? [] : [at + 3]));
  const padded = Array.from({ length: PEAK_FD - 3 }, (_, at): IOType => descriptors[at] ?? 'ignore');
  return {
    file: runtime,
    args: ['--config=/dev/null', WAITER, String(PEAK_FD), passed.join(','), file, ...args],
    stdio: ['pipe', 'pipe', 'pipe', ...padded, 'pipe'],
  };
}

/** What a leaf's waiter reports on its descriptor. */
export interface WaiterReport {
  /**
   * The command's pid once the waiter started it: the leaf's runner, a member of the group the waiter leads. Null when
   * the waiter ended without naming one.
   */
  readonly started: Promise<number | null>;
  /** Once the waiter ends: the exited command's peak, or why it reported none. */
  readonly peak: Promise<LeafPeak>;
  /** Non-null if the waiter failed to verify owned process-group retirement on exit. */
  readonly retireFailed: Promise<string | null>;
  /**
   * Affirmative owner-guard retirement verdict emitted by `peak-waiter.ts` (`{ ok: true }` or `{ ok: false, reason }`),
   * or `null` if the waiter ended without reporting retirement (e.g. non-guarded run or waiter killed before reporting).
   */
  readonly ownerRetired: Promise<WaiterOwnerRetirement | null>;
}

/** What the waiter reports on `stream`: the command's pid as it starts it, and the command's peak once it ends. */
export function readWaiterReport(stream: Readable | null | undefined): WaiterReport {
  if (stream === null || stream === undefined) {
    return {
      started: Promise.resolve(null),
      peak: Promise.resolve({ kind: 'unmeasured', reason: 'the waiter was started without its report descriptor' }),
      retireFailed: Promise.resolve(null),
      ownerRetired: Promise.resolve(null),
    };
  }
  // `Promise.withResolvers` would read better but needs lib es2024; this package inherits lib es2022 from
  // tsconfig.base.json. The report's close names null at the latest.
  let name!: (pid: number | null) => void;
  const started = new Promise<number | null>((named) => {
    name = named;
  });
  let resolveRetireFailed!: (reason: string | null) => void;
  const retireFailed = new Promise<string | null>((done) => {
    resolveRetireFailed = done;
  });
  let resolveOwnerRetired!: (verdict: WaiterOwnerRetirement | null) => void;
  const ownerRetired = new Promise<WaiterOwnerRetirement | null>((done) => {
    resolveOwnerRetired = done;
  });
  // The waiter's last word: the line after its start, or what was wrong with a line.
  let end: LeafPeak | null = null;
  let retireFailure: string | null = null;
  let ownerRetirement: WaiterOwnerRetirement | null = null;
  const line = (text: string): void => {
    let parsed: unknown;
    try {
      parsed = JSON.parse(text);
    } catch (error) {
      if (!(error instanceof SyntaxError)) throw error;
    }
    if (!isWaiterLine(parsed)) {
      end = { kind: 'unmeasured', reason: `the waiter reported ${JSON.stringify(text)}, which is no peak` };
    } else if ('started' in parsed) {
      name(parsed.started);
    } else if ('retireFailed' in parsed) {
      retireFailure ??= parsed.retireFailed;
    } else if ('ownerRetired' in parsed) {
      ownerRetirement = parsed.ownerRetired;
      if (!parsed.ownerRetired.ok) {
        retireFailure ??= parsed.ownerRetired.reason;
      }
      resolveOwnerRetired(parsed.ownerRetired);
    } else {
      end =
        'peakBytes' in parsed
          ? { kind: 'measured', bytes: parsed.peakBytes, source: parsed.source ?? 'tree' }
          : { kind: 'unmeasured', reason: parsed.unmeasured };
    }
  };
  let pending = '';
  stream.setEncoding('utf8');
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: the report pipe is the waiter's alone (Bun closes every descriptor it does not pass), so it ends when the waiter does, and the executor's bounds end the waiter
  const peak = new Promise<LeafPeak>((settle) => {
    stream.on('data', (chunk: string) => {
      pending += chunk;
      for (let at = pending.indexOf('\n'); at !== -1; at = pending.indexOf('\n')) {
        line(pending.slice(0, at));
        pending = pending.slice(at + 1);
      }
    });
    stream.once('error', (error: Error) => {
      name(null);
      resolveRetireFailed(retireFailure);
      resolveOwnerRetired(ownerRetirement ?? (retireFailure === null ? null : { ok: false, reason: retireFailure }));
      settle({ kind: 'unmeasured', reason: `its report descriptor: ${error.message}` });
    });
    stream.once('close', () => {
      if (pending.trim() !== '') line(pending.trim());
      name(null);
      resolveRetireFailed(retireFailure);
      resolveOwnerRetired(ownerRetirement ?? (retireFailure === null ? null : { ok: false, reason: retireFailure }));
      settle(end ?? { kind: 'unmeasured', reason: 'the waiter ended before it could report the command' });
    });
  });
  return { started, peak, retireFailed, ownerRetired };
}
