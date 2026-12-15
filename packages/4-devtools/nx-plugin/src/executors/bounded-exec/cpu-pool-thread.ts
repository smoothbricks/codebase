import { parentPort, workerData } from 'node:worker_threads';
import { type CloseOutcome, createCpuPool, describeIdle } from './cpu-pool.js';
import { physicalCores } from './host-cores.js';
import type { RunMemory } from './host-memory.js';

/**
 * The thread an Nx run's CPU pool runs on (`run-cpu-pool.ts`; specs/cowshed/05_gateway.md, "Every Nx run budgets
 * itself"). The process that serves a run's pool, the Nx daemon when installed plugins load in it or the Nx CLI without
 * one, hashes tasks and builds the project graph in synchronous calls on its main thread. A pool there writes no
 * heartbeat while one runs, and every runner queued on it fails `SILENT` while it still works. Here the pool's socket,
 * jobserver fifo and heartbeat share an event loop that runs nothing else, so the heartbeat proves that the actor which
 * admits and grants is turning.
 *
 * The thread is started with the pool's count and the run's memory. It says once that the pool serves, with the environment a
 * task inherits, or why it cannot; the host's one message is its close, after which the thread says how the pool closed.
 */

/** What the thread is started with: the run's count, and the run's memory its grants are charged against. */
export interface CpuPoolThreadData {
  readonly tokens: number;
  readonly memory: RunMemory;
  /**
   * When present, the pool grows dynamically as `physicalCores()` increases (e.g. container cpuset
   * expansion): `null` means uncapped by env ceilings, a number caps growth at that ceiling.
   * `undefined` disables dynamic growth (used by deterministic fixed-size tests).
   */
  readonly maxTokens?: number | null;
}

/** What the thread says, in order: the pool serves or failed; after the host's close, how the pool closed. */
export type CpuPoolThreadReport =
  | { readonly kind: 'serving'; readonly environment: Record<string, string> }
  | { readonly kind: 'failed'; readonly error: string }
  | { readonly kind: 'closed'; readonly outcome: CloseOutcome; readonly idle: string | null };

const host = parentPort;
if (host === null) {
  throw new Error('cpu-pool-thread runs as the worker thread run-cpu-pool starts, never as a module of its own');
}
const report = (message: CpuPoolThreadReport): void => host.postMessage(message);
const data: CpuPoolThreadData = workerData;
// The pool lives until its host closes it, or with the thread.
const maxTokens = data.maxTokens;
const refreshCapacity =
  maxTokens === undefined
    ? undefined
    : () => {
        const current = physicalCores();
        return maxTokens === null ? current : Math.min(current, maxTokens);
      };
const made = await createCpuPool(
  data.tokens,
  new Promise<void>(() => {}),
  data.memory,
  undefined,
  undefined,
  refreshCapacity,
);
if (made.ok) {
  const { pool } = made;
  host.once('message', () => {
    void pool.close().then((outcome) => report({ kind: 'closed', outcome, idle: describeIdle(made.summary()) }));
  });
  report({ kind: 'serving', environment: pool.environment });
} else {
  report({ kind: 'failed', error: made.error });
}
