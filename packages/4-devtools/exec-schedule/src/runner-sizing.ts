import { cap_ceiling, clamp_positive, combine_ceilings, size_grant } from './sizing-kernel.js';

/**
 * Runner parallelism demand inspection and grant-based command/environment sizing backed by the
 * Bend2-proven `sizing-kernel`.
 */

export const BUN_TEST = /(?<=^|[\s;&|()])((?:[^\s;&|()<>'"`\\=]*\/)?bun)\s+test(?=\s|$)/g;
export const NEXTEST_RUN = /(?<=^|[\s;&|()-])nextest\s+run(?=\s|$)/g;
export const GO_TEST_RUNNER = /(?<=^|[\s;&|()])(?:go\s+test|(?:[^\s;&|()<>'"`\\=]*\/)?smoo-nx-go-test-run)(?=\s|$)/;

export type RunnerKind =
  | 'nextest'
  | 'bun-parallel'
  | WorkerFlagKind
  | 'cargo-mutants'
  | 'go-build'
  | 'ttsc'
  | 'scriptc'
  | 'zig'
  | 'cargo'
  | 'process';

export interface TestThreadCeilings {
  readonly rust: number | null;
  readonly nextest: number | null;
}

export interface ConcurrencyCeilings {
  readonly cargo: number | null;
  readonly go: number | null;
  readonly rayon: number | null;
  readonly tokio: number | null;
}

export type Demand =
  | { kind: 'cargo'; want: number; testThreads: TestThreadCeilings }
  | { kind: 'process'; want: number; testThreads: TestThreadCeilings; concurrency?: ConcurrencyCeilings }
  | { kind: 'cargo-mutants'; want: number; jobs: number }
  | { kind: 'nextest'; want: number; concurrency?: ConcurrencyCeilings }
  | { kind: 'bun-parallel'; want: number; concurrency?: ConcurrencyCeilings }
  | { kind: 'stryker'; want: number; concurrency?: ConcurrencyCeilings }
  | { kind: 'vitest'; want: number }
  | { kind: 'go-test'; want: number }
  | { kind: 'go-build'; want: number }
  | { kind: 'ttsc'; want: number }
  | { kind: 'scriptc'; want: number }
  | { kind: 'zig'; want: number };

export type ReservedDemand = Extract<Demand, { kind: 'nextest' | 'bun-parallel' | 'stryker' | 'process' }>;

export const CPU_TOKENS_ENV = 'BOUNDED_EXEC_CPU_TOKENS';
export const GRANTED_CPUS_ENV = 'MBX_RESERVE_CPUS';
export const WANT_ENV = 'BOUNDED_EXEC_CPU_WANT';

const CARGO_BUILD =
  /(?<=^|[\s;&|()])(?:(?:[^\s;&|()<>'"`\\=]*\/)?cargo(?:\s+-\S+)*\s+(?:build|test|check|clippy|rustc|doc|run|nextest\s+archive)|(?:[^\s;&|()<>'"`\\=]*\/)?napi\s+build)(?=\s|$)/;
const GO_BUILD =
  /(?<=^|[\s;&|()])(?:go\s+build|ttsc\s+prepare)(?=\s|$)|(?<=^|[\s;&|()'"`/])(?:smoo-nx-go-test-build(?:\.js)?|smoo-nx-prepare-ttsc-hosts(?:\.js)?|prepare-ttsc-plugin-hosts\.ts)(?=[\s'"`]|$)/;
const TTSC_CMD = /(?<=^|[\s;&|()'"`/])ttsc(?=\s|$)/;
const SCRIPTC_CMD = /(?<=^|[\s;&|()'"`/])scriptc(?=\s|$)/;
const ZIG_CMD = /(?<=^|[\s;&|()'"`/])zig\s+(?:build|cc|c\+\+|test|translate-c)(?=\s|$)/;
const TEST_THREADS = /--test-threads(?:=|\s+)(\d+)/g;
const NO_CAPTURE = /(?<![\w-])--no-?capture(?![\w-])/;
const BUN_PARALLEL = /--parallel(?:=(\d+))?(?=\s|$)/g;
const CARGO_MUTANTS = /(?<=^|[\s;&|()])(?:cargo(?:\s+-\S+)*|cargo-mutants)\s+mutants(?=\s|$)/;
const JOBSERVER_TASKS = /(?<![\w-])--jobserver-tasks(?:=|\s+)(\d+)(?![\w.])/g;
const MUTANTS_JOBS = /(?<![\w-])(?:--jobs(?:=|\s+)|-j(?:=|\s*))(\d+)(?![\w.])/g;
const ZIG_JOBS = /(?<![\w-])-j(\d+)(?![\w.])/g;
const WORKER_COUNT = /^(["']?)(\d+)(%?)\1$/;
const INHERITED_COUNT = /^[1-9]\d*$/;

type WorkerFlagKind = 'stryker' | 'vitest' | 'go-test';

interface WorkerFlag {
  readonly invocation: RegExp;
  readonly flag: RegExp;
  readonly sized: (count: string) => string;
  readonly ownDefault: (cores: number, env: Readonly<NodeJS.ProcessEnv>) => number;
  readonly serial?: RegExp;
}

const WORD = String.raw`("[^"]*"|'[^']*'|\$\([^)]*\)|[^\s;&|()'"]+)`;

const WORKER_FLAGS: Readonly<Record<WorkerFlagKind, WorkerFlag>> = {
  stryker: {
    invocation: /(?<=^|[\s;&|()/])stryker\s+run(?=\s|$)/,
    flag: new RegExp(String.raw`(?<![\w-])(?:--concurrency|-c)(?:=|\s+)${WORD}`, 'g'),
    sized: (count) => `--concurrency=${count}`,
    ownDefault: (cores) => (cores > 4 ? cores - 1 : cores),
  },
  vitest: {
    invocation: /(?<=^|[\s;&|()/])vitest(?:\s+run)?(?=\s|$)/,
    flag: new RegExp(String.raw`(?<![\w-])--max(?:W|-w)orkers(?:=|\s+)${WORD}`, 'g'),
    sized: (count) => `--maxWorkers=${count}`,
    ownDefault: (cores) => Math.max(cores - 1, 1),
    serial: /(?<![\w-])(?:--no-file-parallelism|--file(?:P|-p)arallelism=false)(?![\w-])/,
  },
  'go-test': {
    invocation: GO_TEST_RUNNER,
    flag: new RegExp(String.raw`(?<![\w-])-p(?:=|\s+)${WORD}`, 'g'),
    sized: (count) => `-p=${count}`,
    ownDefault: (cores, env) => parseInheritedTokens(env.GOMAXPROCS) ?? cores,
  },
};

/** @checkfree */
export function runnerDemand(
  command: string,
  declared: number | undefined,
  cores: number,
  inherited: Readonly<NodeJS.ProcessEnv>,
  configured?: Readonly<NodeJS.ProcessEnv>,
): Demand {
  const kind = runnerKind(command);
  const jobs =
    kind === 'cargo-mutants'
      ? (namedCounts(invocationArgs(command, CARGO_MUTANTS), MUTANTS_JOBS).at(-1) ??
        parseInheritedTokens(configured?.CARGO_MUTANTS_JOBS ?? inherited.CARGO_MUTANTS_JOBS) ??
        1)
      : 1;
  const requested = declared ?? ownParallelism(kind, command, cores, jobs, { ...inherited, ...configured });
  const ceiling =
    kind === 'nextest'
      ? inheritedCeiling(inherited.NEXTEST_TEST_THREADS, configured?.NEXTEST_TEST_THREADS)
      : kind === 'cargo'
        ? inheritedCeiling(inherited.CARGO_BUILD_JOBS, configured?.CARGO_BUILD_JOBS)
        : kind === 'go-build' || kind === 'ttsc'
          ? inheritedCeiling(inherited.GOMAXPROCS, configured?.GOMAXPROCS)
          : kind === 'scriptc'
            ? inheritedCeiling(inherited.RAYON_NUM_THREADS, configured?.RAYON_NUM_THREADS)
            : null;
  const want = clamp_positive(Math.max(0, Math.floor(requested)), ceiling ?? 0);
  const concurrency = readConcurrencyCeilings(inherited, configured);
  switch (kind) {
    case 'cargo':
      return {
        kind,
        want,
        testThreads: {
          rust: inheritedCeiling(inherited.RUST_TEST_THREADS, configured?.RUST_TEST_THREADS),
          nextest: inheritedCeiling(inherited.NEXTEST_TEST_THREADS, configured?.NEXTEST_TEST_THREADS),
        },
      };
    case 'process':
      return {
        kind,
        want,
        testThreads: {
          rust: inheritedCeiling(inherited.RUST_TEST_THREADS, configured?.RUST_TEST_THREADS),
          nextest: inheritedCeiling(inherited.NEXTEST_TEST_THREADS, configured?.NEXTEST_TEST_THREADS),
        },
        ...(concurrency === undefined ? {} : { concurrency }),
      };
    case 'cargo-mutants':
      return { kind, want, jobs };
    case 'nextest':
    case 'bun-parallel':
    case 'stryker':
      return { kind, want, ...(concurrency === undefined ? {} : { concurrency }) };
    default:
      return { kind, want };
  }
}

function readConcurrencyCeilings(
  inherited: Readonly<NodeJS.ProcessEnv>,
  configured?: Readonly<NodeJS.ProcessEnv>,
): ConcurrencyCeilings | undefined {
  const cargo = inheritedCeiling(inherited.CARGO_BUILD_JOBS, configured?.CARGO_BUILD_JOBS);
  const go = inheritedCeiling(inherited.GOMAXPROCS, configured?.GOMAXPROCS);
  const rayon = inheritedCeiling(inherited.RAYON_NUM_THREADS, configured?.RAYON_NUM_THREADS);
  const tokio = inheritedCeiling(inherited.TOKIO_WORKER_THREADS, configured?.TOKIO_WORKER_THREADS);
  if (cargo === null && go === null && rayon === null && tokio === null) return undefined;
  return { cargo, go, rayon, tokio };
}

function runnerKind(command: string): RunnerKind {
  if (command.search(NEXTEST_RUN) !== -1) {
    return 'nextest';
  }
  for (const kind of ['stryker', 'vitest', 'go-test'] as const) {
    if (WORKER_FLAGS[kind].invocation.test(command)) {
      return kind;
    }
  }
  if (CARGO_MUTANTS.test(command)) {
    return 'cargo-mutants';
  }
  if (command.search(BUN_TEST) !== -1 && command.search(BUN_PARALLEL) !== -1) {
    return 'bun-parallel';
  }
  if (GO_BUILD.test(command)) {
    return 'go-build';
  }
  if (CARGO_BUILD.test(command)) {
    return 'cargo';
  }
  if (TTSC_CMD.test(command)) {
    return 'ttsc';
  }
  if (SCRIPTC_CMD.test(command)) {
    return 'scriptc';
  }
  if (ZIG_CMD.test(command)) {
    return 'zig';
  }
  return 'process';
}

function ownParallelism(
  kind: RunnerKind,
  command: string,
  cores: number,
  jobs: number,
  env: Readonly<NodeJS.ProcessEnv>,
): number {
  switch (kind) {
    case 'nextest': {
      const named = namedCounts(command, TEST_THREADS);
      return NO_CAPTURE.test(command) ? 1 : named.length > 0 ? Math.max(...named) : cores;
    }
    case 'bun-parallel': {
      const named = namedCounts(command, BUN_PARALLEL);
      return named.length > 0 ? Math.max(...named) : cores;
    }
    case 'stryker':
    case 'vitest':
    case 'go-test': {
      const runner = WORKER_FLAGS[kind];
      const args = invocationArgs(command, runner.invocation);
      if (runner.serial?.test(args)) {
        return 1;
      }
      const named = [...args.matchAll(runner.flag)].flatMap((match) => {
        const count = WORKER_COUNT.exec(match[1] ?? '');
        if (count === null) {
          return [];
        }
        const value = Number(count[2]);
        return [count[3] === '%' ? Math.max(1, Math.min(cores, Math.round((cores * value) / 100))) : value];
      });
      return named.at(-1) ?? runner.ownDefault(cores, env);
    }
    case 'cargo-mutants':
      return Math.max(namedCounts(invocationArgs(command, CARGO_MUTANTS), JOBSERVER_TASKS).at(-1) ?? cores, jobs);
    case 'go-build':
    case 'ttsc':
      return parseInheritedTokens(env.GOMAXPROCS) ?? cores;
    case 'scriptc': {
      const named = namedCounts(invocationArgs(command, SCRIPTC_CMD), MUTANTS_JOBS);
      return named.at(-1) ?? parseInheritedTokens(env.RAYON_NUM_THREADS) ?? cores;
    }
    case 'zig': {
      const named = namedCounts(invocationArgs(command, ZIG_CMD), ZIG_JOBS);
      return named.at(-1) ?? cores;
    }
    case 'cargo':
      return cores;
    case 'process':
      return 1;
  }
}

function namedCounts(text: string, flag: RegExp): number[] {
  return [...text.matchAll(flag)].flatMap((match) => (match[1] === undefined ? [] : [Number(match[1])]));
}

/** @checkfree */
export function invocationSpan(command: string, invocation: RegExp): { end: number; argsEnd: number } {
  const found = invocation.exec(command);
  const end = found === null ? command.length : found.index + found[0].length;
  let quote: string | null = null;
  let substitutions = 0;
  for (let at = end; at < command.length; at += 1) {
    const char = command[at];
    if (quote !== null) {
      quote = char === quote ? null : quote;
    } else if (char === '"' || char === "'") {
      quote = char;
    } else if (char === '$' && command[at + 1] === '(') {
      substitutions += 1;
      at += 1;
    } else if (char === ')' && substitutions > 0) {
      substitutions -= 1;
    } else if (substitutions === 0 && (char === ';' || char === '&' || char === '|' || char === '(' || char === ')')) {
      return { end, argsEnd: at };
    }
  }
  return { end, argsEnd: command.length };
}

function invocationArgs(command: string, invocation: RegExp): string {
  const { end, argsEnd } = invocationSpan(command, invocation);
  return command.slice(end, argsEnd);
}

/** @checkfree */
export function withInvocationFlag(
  command: string,
  invocation: RegExp,
  flag: RegExp,
  value: string,
  add: boolean,
): string {
  const { end, argsEnd } = invocationSpan(command, invocation);
  const args = command.slice(end, argsEnd);
  const sizedArgs = args.search(flag) === -1 && add ? ` ${value}${args}` : args.replace(flag, value);
  return `${command.slice(0, end)}${sizedArgs}${command.slice(argsEnd)}`;
}

/** @checkfree */
export function sizeRunner(
  demand: Demand,
  command: string,
  tokens: number,
  gated = false,
): { command: string; env: Record<string, string> } {
  const runnerCount = size_grant(demand.want, tokens, 0, false);
  const count = String(runnerCount);
  const held = String(tokens);
  switch (demand.kind) {
    case 'nextest':
      return {
        command: command.replace(TEST_THREADS, `--test-threads=${gated ? demand.want : count}`),
        env: { [CPU_TOKENS_ENV]: held, NEXTEST_TEST_THREADS: gated ? String(demand.want) : count },
      };
    case 'bun-parallel':
      return { command: command.replace(BUN_PARALLEL, `--parallel=${count}`), env: { [CPU_TOKENS_ENV]: held } };
    case 'cargo': {
      const { rust, nextest } = demand.testThreads;
      return {
        command,
        env: {
          [CPU_TOKENS_ENV]: held,
          RUST_TEST_THREADS: String(cap_ceiling(runnerCount, rust ?? 0)),
          NEXTEST_TEST_THREADS: String(cap_ceiling(runnerCount, nextest ?? 0)),
        },
      };
    }
    case 'process': {
      const { rust, nextest } = demand.testThreads;
      const concurrency = demand.concurrency;
      return {
        command,
        env: {
          [CPU_TOKENS_ENV]: held,
          RUST_TEST_THREADS: String(cap_ceiling(tokens, rust ?? 0)),
          NEXTEST_TEST_THREADS: String(cap_ceiling(tokens, nextest ?? 0)),
          GOMAXPROCS: String(cap_ceiling(tokens, concurrency?.go ?? 0)),
          RAYON_NUM_THREADS: String(cap_ceiling(tokens, concurrency?.rayon ?? 0)),
          TOKIO_WORKER_THREADS: String(cap_ceiling(tokens, concurrency?.tokio ?? 0)),
        },
      };
    }
    case 'go-build':
    case 'ttsc':
      return { command, env: { [CPU_TOKENS_ENV]: held, GOMAXPROCS: count } };
    case 'scriptc':
      return {
        command: withInvocationFlag(command, SCRIPTC_CMD, MUTANTS_JOBS, `--jobs=${count}`, false),
        env: {
          [CPU_TOKENS_ENV]: held,
          RAYON_NUM_THREADS: count,
          TOKIO_WORKER_THREADS: count,
          GOMAXPROCS: count,
        },
      };
    case 'zig': {
      const isZigBuild = /(?<=^|[\s;&|()'"`/])zig\s+build(?=\s|$)/.test(command);
      return {
        command: isZigBuild
          ? withInvocationFlag(command, /(?<=^|[\s;&|()'"`/])zig\s+build(?=\s|$)/, ZIG_JOBS, `-j${count}`, true)
          : withInvocationFlag(command, ZIG_CMD, ZIG_JOBS, `-j${count}`, false),
        env: { [CPU_TOKENS_ENV]: held },
      };
    }
    case 'stryker':
    case 'vitest':
    case 'go-test': {
      const runner = WORKER_FLAGS[demand.kind];
      return {
        command: withInvocationFlag(command, runner.invocation, runner.flag, runner.sized(count), true),
        env: { [CPU_TOKENS_ENV]: held },
      };
    }
    case 'cargo-mutants': {
      const jobs = Math.min(demand.jobs, runnerCount);
      const share = String(Math.max(1, Math.floor(runnerCount / jobs)));
      const tasks = withInvocationFlag(command, CARGO_MUTANTS, JOBSERVER_TASKS, `--jobserver-tasks=${count}`, true);
      return {
        command: withInvocationFlag(tasks, CARGO_MUTANTS, MUTANTS_JOBS, `--jobs=${jobs}`, false),
        env: {
          [CPU_TOKENS_ENV]: held,
          ...(demand.jobs > 1 ? { CARGO_MUTANTS_JOBS: String(jobs) } : {}),
          CARGO_BUILD_JOBS: share,
          RUST_TEST_THREADS: share,
          NEXTEST_TEST_THREADS: share,
        },
      };
    }
  }
}

/** @checkfree */
export function grantedSizing(demand: ReservedDemand, gated: boolean): string {
  const asked = `$${WANT_ENV}`;
  const named = `$${GRANTED_CPUS_ENV}`;
  const tokens = `$${CPU_TOKENS_ENV}`;
  const atMost = (ceiling: number | null): string =>
    ceiling === null ? `"${tokens}"` : `"$(( ${tokens} < ${ceiling} ? ${tokens} : ${ceiling} ))"`;
  const concurrency = demand.concurrency;
  const statements = [
    `export ${CPU_TOKENS_ENV}="$(( ${named} < ${asked} ? ${named} : ${asked} ))"`,
    `export CARGO_BUILD_JOBS=${atMost(concurrency?.cargo ?? null)}`,
    `export GOMAXPROCS=${atMost(concurrency?.go ?? null)}`,
    `export RAYON_NUM_THREADS=${atMost(concurrency?.rayon ?? null)}`,
    `export TOKIO_WORKER_THREADS=${atMost(concurrency?.tokio ?? null)}`,
  ];
  switch (demand.kind) {
    case 'nextest':
      statements.push(`export NEXTEST_TEST_THREADS="${gated ? asked : tokens}"`);
      break;
    case 'process':
      statements.push(
        `export RUST_TEST_THREADS=${atMost(demand.testThreads.rust)}`,
        `export NEXTEST_TEST_THREADS=${atMost(demand.testThreads.nextest)}`,
      );
      break;
    case 'bun-parallel':
    case 'stryker':
      break;
  }
  return statements.map((statement) => `${statement}; `).join('');
}

/** @checkfree */
export function sizeRunnerToGrant(demand: ReservedDemand, command: string, gated: boolean): string {
  const granted = `\${${CPU_TOKENS_ENV}}`;
  switch (demand.kind) {
    case 'nextest':
      return command.replace(TEST_THREADS, `--test-threads=${gated ? `\${${WANT_ENV}}` : granted}`);
    case 'bun-parallel':
      return command.replace(BUN_PARALLEL, `--parallel=${granted}`);
    case 'stryker': {
      const runner = WORKER_FLAGS.stryker;
      return withInvocationFlag(command, runner.invocation, runner.flag, runner.sized(granted), true);
    }
    case 'process':
      return command;
  }
}

function inheritedCeiling(inherited: string | undefined, configured: string | undefined): number | null {
  const combined = combine_ceilings(parseInheritedTokens(inherited) ?? 0, parseInheritedTokens(configured) ?? 0);
  return combined === 0 ? null : combined;
}

/** @checkfree */
export function parseInheritedTokens(value: string | undefined): number | null {
  if (value === undefined || !INHERITED_COUNT.test(value)) {
    return null;
  }
  const tokens = Number(value);
  return Number.isSafeInteger(tokens) ? tokens : null;
}
