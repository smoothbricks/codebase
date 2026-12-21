import type { MutationReportTool } from './capture.js';

/**
 * A command and the bounds that end it. At least one bound is required: a run with neither would block Nx forever.
 * A test target names only `idleTimeoutMs` (`bounded-test-policy.ts`); `timeoutMs` is for commands that report no
 * tests, whose only progress is exiting.
 */
export type BoundedExecOptions = ShellBoundedExecOptions | NativeBoundedExecOptions;
export type ShellBoundedExecOptions = BoundedExecCommand & BoundedExecBounds & { nativeTest?: undefined };
export type NativeBoundedExecOptions = Omit<
  BoundedExecCommand,
  'command' | 'fixtureCommand' | 'fixtureTimeoutMs' | 'unitsCommand'
> & {
  /** Omit to run nextest directly, or name a launcher that reads this invocation's fixture metadata. */
  command?: string;
  nativeTest: NativeTestOptions;
};

export interface NativeTestOptions {
  /** Cargo package/target/feature/profile selection, passed to nextest's binaries-only build. */
  cargoArgs: readonly string[];
  /** Shared nextest run/list selection, e.g. filterset, partition, profile or ignored mode. */
  selectionArgs?: readonly string[];
  /** Nextest run-only arguments, e.g. fail-fast policy or output options. */
  runArgs?: readonly string[];
}

export type BoundedExecBounds =
  { timeoutMs: number; idleTimeoutMs?: number } | { timeoutMs?: undefined; idleTimeoutMs: number };

export interface BoundedExecCommand {
  command: string;
  cwd?: string;
  /** Output paths (relative to `cwd`) removed recursively before the command runs. */
  cleanOutputs?: string[];
  /** Output directories (relative to `cwd`) ensured with `mkdir -p` before the command runs (after `cleanOutputs`). */
  prepareOutputDirs?: string[];
  /**
   * The mutation tool whose report this run captures (`mutation-report.ts`): a private directory per spawn, named by
   * `BOUNDED_EXEC_MUTATION_REPORT_DIR` inside the executor's scratch, and its report handed to Nx as the execution's
   * `mutationReport` task-result artifact once the run's processes are retired. No declared output is written.
   */
  mutationReport?: MutationReportTool;
  env?: Record<string, string>;
  /** Absolute wall-clock ceiling: a backstop against an unbounded run, not a performance budget. */
  timeoutMs?: number;
  /**
   * Kill the process tree when no test has finished and no progress has been observed for this long (`progress.ts`,
   * `cpu-liveness.ts`). Absent means no progress bound.
   *
   * This is the bound that catches a hang. A sleeping/stalled process tree (0 CPU progress, no finished test, no
   * explicit `moved` record) ends promptly at `idleTimeoutMs`, and the tests still running when it fires are named
   * in the verdict. A process tree actively gaining kernel CPU time (measured natively via `@smoothbricks/procinfo`)
   * extends `idleTimeoutMs` up to `cpuActiveTimeoutMs` (default `3 * idleTimeoutMs`) so CPU-active work stretched by
   * host contention is not falsely killed while runaway spin-loops remain bounded.
   */
  idleTimeoutMs?: number;
  /**
   * Hard awake-time ceiling (ms) for an interval with active process-tree CPU progress but no finished test and no
   * explicit progress-channel `moved` record. Defaults to `3 * idleTimeoutMs` when `idleTimeoutMs` is set. Set equal
   * to `idleTimeoutMs` to disable CPU-active extension. Refused without `idleTimeoutMs` or when less than
   * `idleTimeoutMs`.
   */
  cpuActiveTimeoutMs?: number;
  killAfterMs?: number;

  /**
   * A compiler-fixture producer for `command`: a shell command run first, in the same cwd and environment, inside
   * the run's CPU grant; under mbx's pool before its leaf's reservation, as pooled work whose compilers mbx admits one
   * by one, since a reservation is never held across a build.
   * Its whole life is a lifecycle build interval — the progress bound does not run during it, as it does not run
   * during a `cargo test` build. Its failure fails the run; `command` starts only after it exits 0.
   *
   * It exists for warmth that lives outside Nx outputs (a compiler plugin cache, a Cargo target directory). As a
   * separate `cache: false` prerequisite that warmth was paid even when every consumer then hit the cache, since
   * Nx reaches a cached consumer only after its uncached dependencies; as plain text at the head of `command`
   * its cold minutes would spend the progress bound. Inside the consumer's own task the cache decides: a hit
   * restores the verdict and warms nothing, an execution warms first.
   */
  fixtureCommand?: string;
  /**
   * The fixture segment's own wall-clock ceiling: a build budget, required with `fixtureCommand`. It bounds
   * only the fixture interval, never the command it prepares.
   */
  fixtureTimeoutMs?: number;
  /**
   * A shell command that prints one line per unit `command` runs (a test, a file), run at the end of the fixture
   * segment, under its ceiling; refused without `fixtureCommand`. A leaf that mbx's pool reserves for asks for no more
   * cores than it prints lines, at least one: a run of two slow tests holds two cores, not every core its runner could
   * use. Its failure fails the run before anything is reserved.
   */
  unitsCommand?: string;
  /**
   * The command's tests clone templates into fixtures under the system temporary directory: the executor makes the
   * task's template directory there, names it in `BOUNDED_EXEC_TEMPLATE_DIR`, and removes it when the task ends, as it
   * does the fixture scratch, so no run's templates are left for a sweep. Refused without `fixtureCommand`.
   */
  templateClones?: boolean;
  /**
   * The most threads or processes the command runs at once, which is how many CPU tokens it asks
   * its live parent pool for. Absent, the runner in the command decides:
   * nextest and cargo one per core, `bun test --parallel=N` N, anything else one. The actual grant
   * reaches the command as `BOUNDED_EXEC_CPU_TOKENS` (and on reserved/process leaves bounds child
   * compilers and runtimes via `CARGO_BUILD_JOBS`, `GOMAXPROCS`, `RAYON_NUM_THREADS`,
   * `TOKIO_WORKER_THREADS`, `RUST_TEST_THREADS` and `NEXTEST_TEST_THREADS`), with its sub-pool in
   * `BOUNDED_EXEC_CPU_POOL`.
   */
  parallelism?: number;
  /**
   * Run this task alone in its parent CPU pool (draining sibling leases before starting and holding exclusivity
   * until exit). Intended for dedicated wall-clock benchmark targets so they run on an uncontested host.
   */
  exclusive?: boolean;
  forwardAllArgs?: boolean;
  args?: string | string[];
  __unparsed__?: string[];
}

/**
 * The command line a run of `options` starts: `command`, then `args`, then the arguments Nx forwards from its own
 * command line unless `forwardAllArgs` is false. The executor runs it and graph inference reads its runner from it.
 */
export function boundedCommand(
  options: Pick<BoundedExecCommand, 'command' | 'args' | 'forwardAllArgs' | '__unparsed__'>,
): string {
  const parts = [options.command];
  if (Array.isArray(options.args)) {
    parts.push(...options.args);
  } else if (options.args) {
    parts.push(options.args);
  }
  if (options.forwardAllArgs !== false && options.__unparsed__?.length) {
    parts.push(...options.__unparsed__);
  }
  return parts.join(' ');
}
