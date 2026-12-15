import { shellTokens } from '../../runtime-input-policy.js';
import {
  CPU_TOKENS_ENV,
  type Demand,
  GRANTED_CPUS_ENV,
  grantedSizing,
  invocationSpan,
  type ReservedDemand,
  runnerDemand,
  WANT_ENV,
} from './runner-sizing.js';
import { shellQuote } from './verdict.js';

/**
 * mbx's pool priorities, as `MBX_SCHEDULER_PRIORITY` and a reservation name them: interactive work's `interactive`,
 * which mbx ranks first and decays as its job ages, a gate's `normal`, every other job's `low` (cowshed's
 * `PoolPriority`).
 */
export const MBX_PRIORITIES = ['interactive', 'normal', 'low'] as const;
export type MbxPriority = (typeof MBX_PRIORITIES)[number];

/**
 * mbx's machine-wide pool as a leaf runner meets it (specs/cowshed/05_gateway.md, "Host scheduling", "Parallelism inside
 * a job"). With the mbx capability the canonical environment names the one pool (`MBX_SCHEDULER=1` beside the shared
 * `MBX_CACHE_DIR`), the job's priority in it and, for an interactive job, when the job started, which mbx decays its
 * requests by ("Classes"); that pool is the host's CPU and memory ledger, so no Nx run or leaf serves a pool of its own
 * beside it.
 */
export interface MbxPool {
  readonly priority: MbxPriority;
  /**
   * When an interactive job started, in milliseconds since the Unix epoch (`MBX_SCHEDULER_JOB_STARTED_MS`, which
   * cowshed's supervisor exports and leaves empty for every other class): paired with {@link jobId} in mbx's pool
   * state so mbx decays asks asked 120 s after the job's first admission to `normal` and 240 s after to `low`.
   * Absent, a request does not decay.
   */
  readonly jobStartedMs?: number;
  /**
   * The host-unique id of an interactive job (`MBX_SCHEDULER_JOB_ID`, which cowshed's supervisor exports as
   * `job-<incarnation>-<id>` and leaves empty for every other class), paired with {@link jobStartedMs} to key mbx's
   * first-admission decay clock (specs/cowshed/05_gateway.md, "Classes").
   */
  readonly jobId?: string;
}

/**
 * The pool the environment names, or `null` where the project has no mbx and cowshed's own pools apply unchanged, or
 * where this run is already inside an mbx reservation: whatever holds one hands its work `MBX_SCHED_DISABLE=1` (a
 * reserved leaf's shell, `mbx reserve`, a held cowshed job), and nested non-Cargo work shares the enclosing grant
 * instead of reserving twice (specs/cowshed/05_gateway.md, "Parallelism inside a job"). A second reservation would
 * wait in the pool while its parent holds a grant, so under a full pool the nested leaf queued behind the very work it
 * belongs to.
 */
export function mbxPool(environment: Readonly<NodeJS.ProcessEnv>): MbxPool | null {
  if (environment.MBX_SCHEDULER !== '1' || !environment.MBX_CACHE_DIR || environment.MBX_SCHED_DISABLE === '1') {
    return null;
  }
  const named = MBX_PRIORITIES.find((priority) => priority === environment.MBX_SCHEDULER_PRIORITY);
  const priority = named ?? 'low';
  // Only an interactive request decays, so no other band's request names a start or id its environment happens to hold.
  const started = priority === 'interactive' ? environment.MBX_SCHEDULER_JOB_STARTED_MS : undefined;
  const jobStartedMs = started !== undefined && /^\d+$/.test(started) ? Number(started) : undefined;
  const rawJobId = priority === 'interactive' ? environment.MBX_SCHEDULER_JOB_ID : undefined;
  const jobId = rawJobId !== undefined && rawJobId.length > 0 ? rawJobId : undefined;
  return {
    priority,
    ...(jobStartedMs === undefined ? {} : { jobStartedMs }),
    ...(jobId === undefined ? {} : { jobId }),
  };
}

/**
 * Whether the environment names mbx's pool from inside a hold on it: what a held cowshed job, `mbx reserve`'s command
 * and a reserved leaf's shell see (`MBX_SCHED_DISABLE=1` beside the canonical environment). mbx's test shim still
 * starts every nextest case there, so a run under it may gate its cases (mbx-reservations.ts, `learnHeldGate`).
 */
export function mbxHold(environment: Readonly<NodeJS.ProcessEnv>): boolean {
  return environment.MBX_SCHEDULER === '1' && !!environment.MBX_CACHE_DIR && environment.MBX_SCHED_DISABLE === '1';
}

/**
 * How a leaf enters the pool once. A Cargo leaf that builds runs through mbx, which admits its compilers and supported
 * test work itself, so wrapping it would charge it twice. Any other leaf reserves for its whole run, asking its Nx
 * run's mbx reservation endpoint (mbx-reservations.ts) for at most its runner's count: mbx grants as many of those
 * cores as are free once one is, and the runner runs on the count it is granted (`sizeRunnerToGrant`). That includes a
 * nextest run of test binaries
 * already built (the inferred extracted-archive run, or one from `--archive-file`): it compiles nothing, and beneath a
 * reservation mbx schedules none of its test processes, so they run inside the one grant. Admitted one by one under
 * `MBX_SCHEDULER_TESTS=1`, each queued for a ticket of its own: in a downstream gate on 2026-10-30, codec tests of at
 * most 0.25 s took 73.5 s apiece, and their 121 tests run in 1.18 s unqueued (specs/cowshed/05_gateway.md,
 * "Parallelism inside a job").
 */
export type MbxLeaf =
  | { readonly kind: 'cargo' }
  | {
      readonly kind: 'reserve';
      readonly priority: MbxPriority;
      /** The start of the interactive job the leaf runs for, which its request names ({@link MbxPool.jobStartedMs}). */
      readonly jobStartedMs?: number;
      /** The host-unique id of the interactive job the leaf runs for, which its request names ({@link MbxPool.jobId}). */
      readonly jobId?: string;
      readonly demand: ReservedDemand;
      /**
       * Whether its runner starts every thread of its ask and each case takes a core at the leaf's gate (case-gate.ts):
       * a nextest leaf of a run whose mbx gates its cases. Otherwise its runner is sized to its grant.
       */
      readonly gated: boolean;
    };

/** A leaf mbx's pool reserves for. */
export type ReservedLeaf = Extract<MbxLeaf, { kind: 'reserve' }>;

/** A nextest invocation that runs test binaries already built, from extracted archive metadata or an archive file. */
const PREBUILT_NEXTEST = /(?<![\w-])--(?:binaries-metadata|archive-file)(?=[=\s]|$)/;

/** Whether `command` runs nextest over test binaries already built, which compiles nothing. */
export function runsPrebuiltNextest(command: string): boolean {
  return PREBUILT_NEXTEST.test(command);
}

/**
 * A Vitest or Go test leaf enters no pool, `null` (owner's ruling, 2026-10-31): it holds nothing and runs its own
 * default workers, uncapped. Reserved like any other leaf, it asked for that default, which sizes to the host: Vitest one
 * worker per core but one, Go one package per core. So each held 17 or 18 of an 18-core pool, and mbx's ordered admission
 * kept every reservation queued behind it waiting while the pool drained. On 2026-10-31 a downstream gate ran 4.9 of 18
 * cores busy while 25 of its tasks queued a minute or more, and a gate's Go test leaf waited 401 s for all 18 cores.
 */
export function mbxLeaf(pool: MbxPool, demand: Demand, command: string, testGate: boolean): MbxLeaf | null {
  const reserve = (reserved: ReservedDemand): MbxLeaf => ({
    kind: 'reserve',
    priority: pool.priority,
    ...(pool.jobStartedMs === undefined ? {} : { jobStartedMs: pool.jobStartedMs }),
    ...(pool.jobId === undefined ? {} : { jobId: pool.jobId }),
    demand: reserved,
    gated: testGate && reserved.kind === 'nextest',
  });
  switch (demand.kind) {
    case 'vitest':
    case 'go-test':
    case 'go-build':
    case 'ttsc':
    case 'scriptc':
    case 'zig':
      return null;
    case 'cargo':
    case 'cargo-mutants':
      return { kind: 'cargo' };
    case 'nextest':
      return runsPrebuiltNextest(command) ? reserve(demand) : { kind: 'cargo' };
    case 'bun-parallel':
    case 'stryker':
    case 'process':
      return reserve(demand);
  }
}

/**
 * Whether a run of `command` under mbx's pool is a Cargo leaf: the one leaf whose admission wait the run reads from
 * mbx's activity report and its waiters' native lineage (mbx-queue.ts; specs/cowshed/11_shell.md, "Cargo test-runner
 * boundaries"), through procinfo's `processLineages`. The command alone decides it: the pool's priority, the core
 * count and the environment size a leaf, never its kind.
 */
export function runsAsCargoLeaf(command: string): boolean {
  return mbxLeaf({ priority: 'low' }, runnerDemand(command, undefined, 1, {}), command, false)?.kind === 'cargo';
}

/**
 * The value an in-place runner gives `--target-dir-remap`: smoo-nx-nextest-binaries' answer, quoted. The plugin infers
 * the native helper; a repository's own runner may name its script through bun, which prints the same path.
 */
const INFERRED_TARGET_DIR_REMAP =
  /--target-dir-remap "\$\((?:bun )?[^\s"'$`;&|()<>\\]+\/smoo-nx-nextest-binaries(?:\.js)? target-dir\)"/g;

/**
 * Only a known scheduled execution may stop its idle clock at zero holds. Plain Cargo tests can run doctests;
 * archive-file targets, direct binaries and other runners are not proven scheduled at spawn (11_shell.md,
 * "Cargo test-runner boundaries"). The inferred in-place nextest command is a supported Cargo invocation.
 */
export function mbxIdleGated(leaf: MbxLeaf | null, command: string, environment: Readonly<NodeJS.ProcessEnv>): boolean {
  if (leaf === null) return false;
  if (leaf.kind === 'reserve') return true;
  if (environment.MBX_SCHEDULER_TESTS !== '1') return false;
  if (environment.MBX_SCHEDULER === '0' || environment.MBX_SCHED_DISABLE === '1' || environment.MBX_DISABLE === '1')
    return false;
  // The inferred in-place runner names this checkout's target directory through the plugin's helper: one quoted
  // substitution, the value of `--target-dir-remap`, that prints a path and runs nothing mbx schedules.
  const known = command.replace(INFERRED_TARGET_DIR_REMAP, '--target-dir-remap target');
  // invocationSpan shares the lifecycle mapper's conservative shell-syntax boundary.
  if (/[<>\n\r`\\]/.test(known)) return false;
  if (/[^\S \t]/.test(known)) return false;
  const invocation = /cargo(?:\s+(?:--frozen|--locked|--offline))*\s+(nextest\s+run|test)(?=\s|$)/;
  const found = invocation.exec(known);
  if (found === null || known.slice(0, found.index).trim() !== '') return false;
  let remaining = known.slice(found.index);
  const unquoted = remaining.replace(/"[^"]*"|'[^']*'/g, '');
  if (/[$*?{}~[\]]/.test(unquoted)) return false;
  // Only the inferred command's path templates are known expansions; arbitrary words could supply mbx overrides.
  if (remaining.replace(/\$PWD(?=\/)/g, '').includes('$')) return false;
  for (;;) {
    const leg = invocation.exec(remaining);
    if (leg === null || leg.index !== 0) return false;
    const { argsEnd } = invocationSpan(remaining, invocation);
    const args: string[] = [];
    for (const token of shellTokens(remaining.slice(0, argsEnd), [])) {
      if (token.kind !== 'word') return false;
      if (token.text === '--') break;
      if (token.text.startsWith('$')) return false;
      args.push(token.text);
    }
    if (
      args.some((arg) =>
        /^(?:--(?:config|directory|archive-file)(?:=|$)|--(?:doc|no-run|list|help)(?:=|$)|-C|-h$|\+)/.test(arg),
      )
    ) {
      return false;
    }
    if (
      leg[1] === 'test' &&
      !args.some((arg) => /^--(?:lib|tests|bins|examples|benches|all-targets|test|bin|example|bench)(?:=|$)/.test(arg))
    ) {
      return false;
    }
    const suffix = remaining.slice(argsEnd).trim();
    if (suffix === '') return true;
    const separator = /^(?:&&|\|\||;)\s*/.exec(suffix);
    if (separator === null) return false;
    remaining = suffix.slice(separator[0].length);
  }
}

/**
 * The descriptor between a pooled leaf's shell and its executor. For a Cargo leaf mbx writes one byte on it per
 * admission (g) and permit drop (r), every Cargo descendant inheriting it through MBX_GRANT_FD. A reserved leaf's shell
 * writes the cores it asks for on it, one line, and reads back the count the pool granted (`reservation`).
 */
export const MBX_GRANT_FD = 5;

/**
 * `command` as the shell runs it under its leaf's admission, or as it is for a leaf in no pool (`null`): a reserved
 * leaf asks for its runner's count (`reservation`). A reserved leaf's fixture is never part of `command`
 * (`withReservationAfterFixture`).
 */
export function withMbxLeaf(command: string, leaf: MbxLeaf | null): string {
  if (leaf === null || leaf.kind === 'cargo') {
    return command;
  }
  return `${WANT_ENV}=${leaf.demand.want} && ${reservation(command, leaf)}`;
}

/**
 * A reserved leaf with a `fixture`: the fixture runs first, outside the reservation, as pooled work like any other
 * build, and the leaf asks for its runner's count only once it has exited 0 (specs/cowshed/05_gateway.md, "A leaf's
 * build precedes its reservation"). A reservation holds cores only while its command can use them: a fixture inside
 * one waits on Cargo's build-directory lock holding its grant, and when reserved leaves hold every core the lock's
 * holder, a pooled build whose compiler waits for one, never gets it. A fixture that fails fails the run before
 * anything is reserved.
 */
export function withReservationAfterFixture(fixture: string, command: string, leaf: ReservedLeaf): string {
  return `${fixture} && ${withMbxLeaf(command, leaf)}`;
}
/**
 * A reserved leaf whose `fixture` segment ends by printing one line per unit its `command` runs (`unitsCommand`): the
 * segment runs first, outside the reservation as every fixture does (`withReservationAfterFixture`), and the leaf asks
 * for its units, at most its runner's count and at least one. A segment that fails fails the run before anything is
 * reserved.
 */
export function withCountedReservation(fixture: string, command: string, leaf: ReservedLeaf): string {
  const most = leaf.demand.want;
  const count = `n=0; while IFS= read -r unit; do if [ -n "$unit" ]; then n=$((n + 1)); fi; done; echo "$(( n < 1 ? 1 : n < ${most} ? n : ${most} ))"`;
  return `bounded_exec_units=$(${fixture}) && ${WANT_ENV}=$(printf '%s\\n' "$bounded_exec_units" | { ${count}; }) && ${reservation(command, leaf)}`;
}

/**
 * The reservation of `WANT_ENV` cores, set by the caller, that runs `command` once mbx grants it. The shell asks its
 * executor on `MBX_GRANT_FD`, one line naming the count; the executor asks its run's mbx reservation endpoint and
 * answers the cores granted, one line, or ends the descriptor unanswered when mbx refused, so the read fails and
 * nothing runs (executor.ts). The shell then closes the descriptor, which the command never inherits, gives the command
 * what `mbx reserve` gives its own (`GRANTED_CPUS_ENV`, `MBX_SCHED_DISABLE=1` and an empty `MBX_SCHED_DIR`, preventing
 * re-entrant pool deadlock while holding static cores), bounds the runner and child compiler/runtime concurrency to the
 * grant (`grantedSizing`), says so on stderr and runs the command in the same shell: no process starts for the
 * reservation.
 */
function reservation(command: string, leaf: ReservedLeaf): string {
  const said = `printf 'cowshed: mbx reserve running cpus=%s asked=%s\\n' "$${CPU_TOKENS_ENV}" "$${WANT_ENV}" >&2; `;
  const ask = `printf '%s\\n' "$${WANT_ENV}" >&${MBX_GRANT_FD} && IFS= read -r ${GRANTED_CPUS_ENV} <&${MBX_GRANT_FD} && exec ${MBX_GRANT_FD}>&-`;
  const held = `export ${GRANTED_CPUS_ENV} MBX_SCHED_DISABLE=1 MBX_SCHED_DIR=`;
  return `export ${WANT_ENV} && ${ask} && ${held} && eval ${shellQuote(`${grantedSizing(leaf.demand, leaf.gated)}${said}${command}`)}`;
}

/**
 * The cores a reserved leaf's shell asked for on `MBX_GRANT_FD` (`reservation`): a whole count from one to `most`, the
 * most its runner may ask for; anything else is `null`.
 */
export function askedCores(line: string, most: number): number | null {
  if (!/^[1-9]\d{0,9}$/.test(line)) return null;
  const cores = Number(line);
  return cores <= most ? cores : null;
}
