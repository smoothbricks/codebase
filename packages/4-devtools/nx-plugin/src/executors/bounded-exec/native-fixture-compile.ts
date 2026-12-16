import { type IOType, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, realpathSync } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path, { join, relative, resolve } from 'node:path';
import { Readable } from 'node:stream';
import { compile_budget } from '@smoothbricks/exec-schedule/pool-kernel';
import { DEADLINE_PATIENCE, killProcessGroup, signalProcessGroup } from '../../process-group.js';
import { createCpuPool, type FlightOutcome, joinCpuPoolFlight } from './cpu-pool.js';
import { readRunMemory } from './host-memory.js';
import { type LeafPeak, PEAK_FD, peakWaiter, readWaiterReport, underWaiter } from './leaf-peak.js';
import { FIXTURE_DIRECTORY_ENV, FIXTURE_STORE_ENV } from './native-test.js';
import {
  COWSHED_EXECUTABLE_ENV,
  cowshedSubtreeOwner,
  HANDLE_FD,
  readAdmission,
  type SubtreeOwner,
  SUPERVISOR_SOCKET_ENV,
} from './owned-subtree.js';
import { askParentPool, describeGrant } from './parent-grant.js';
import { readLastPeak } from './peak-charge.js';
import {
  estimateMemoryRequest,
  type PeakObservation,
  recordPeakObservation,
  type WorkloadClass,
} from './pool-admission.js';
import type { InheritedCpuPool } from './pool-environment.js';
import { judgeOperationalFailure, judgeRun, taskDirectory, writeRecord } from './verdict.js';

const MIB = 1024 * 1024;
const DEFAULT_KILL_AFTER_MS = 10_000;

export interface CompileBudget {
  readonly want: number;
  readonly charge: number | null;
}

/**
 * Cold prior budget for an unmeasured Rust compile via the proven `compile_budget` kernel
 * (4096 MiB/job = 8 jobs on 32 GiB, 52% memory share capped at 18 GiB). Used only on the first
 * compile before any measured peak exists; once measured, `estimateMemoryRequest` takes over.
 */
export function nativeCompileBudget(cores: number, runMemoryBytes: number | null): CompileBudget {
  const memMib =
    runMemoryBytes === null || !Number.isFinite(runMemoryBytes) || runMemoryBytes <= 0
      ? 0
      : Math.floor(runMemoryBytes / MIB);
  const budget = compile_budget(Math.max(1, Math.floor(cores)), memMib);
  return { want: budget.want, charge: budget.charge_mib > 0 ? budget.charge_mib * MIB : null };
}

function canonicalizePath(targetPath: string): string {
  const abs = resolve(targetPath);
  try {
    return realpathSync(abs);
  } catch {
    return abs;
  }
}

/** Strip a cargo-zigbuild glibc suffix (`x86_64-unknown-linux-gnu.2.17` -> `x86_64-unknown-linux-gnu`). */
function bareCargoTriple(target: string): string {
  const match = /\.\d+\.\d+$/.exec(target);
  return match === null ? target : target.slice(0, match.index);
}

export interface CargoLockSpec {
  readonly buildDirectory: string;
  readonly targetDirectory: string;
  readonly profileDir: string;
  readonly targetTriple?: string | null | undefined;
  readonly sharedBuildDirLock?: boolean | undefined;
}

/**
 * Derive canonical Cargo lock IDs from resolved `(build_directory, target_directory, profile_dir,
 * host/target layout)`. The pool enforces mutual exclusion on these canonical IDs at 0 CPU / 0 RAM
 * for blocked waiters without ever opening Cargo's real `.cargo-build-lock` file.
 */
export function deriveCargoLockIds(spec: CargoLockSpec): readonly string[] {
  const buildDir = canonicalizePath(spec.buildDirectory);
  const targetDir = canonicalizePath(spec.targetDirectory);
  const profile = spec.profileDir.trim() || 'debug';
  const triple = spec.targetTriple ? bareCargoTriple(spec.targetTriple) : null;
  const layout = triple !== null ? `target:${triple}` : 'host';
  const locks = new Set<string>();
  if (spec.sharedBuildDirLock !== false) {
    locks.add(`cargo-build:${buildDir}:${profile}`);
  }
  locks.add(`cargo-layout:${buildDir}:${layout}:${profile}`);
  if (targetDir !== buildDir) {
    locks.add(`cargo-target:${targetDir}:${layout}:${profile}`);
  }
  return [...locks].sort();
}

/** Walk upward from `startDir` (bounded by `workspaceRoot`) to locate the enclosing Cargo workspace root. */
export function findCargoWorkspaceRoot(startDir: string, workspaceRoot: string): string {
  const stopAt = canonicalizePath(workspaceRoot);
  let cur = canonicalizePath(startDir);
  let foundManifestDir: string | null = null;
  for (;;) {
    const manifest = join(cur, 'Cargo.toml');
    if (existsSync(manifest)) {
      foundManifestDir ??= cur;
      try {
        const text = readFileSync(manifest, 'utf8');
        if (/^\s*\[workspace\]/m.test(text)) {
          return cur;
        }
      } catch {
        // Ignore unreadable Cargo.toml and keep walking.
      }
    }
    if (cur === stopAt) break;
    const parent = path.dirname(cur);
    if (parent === cur) break;
    cur = parent;
  }
  return foundManifestDir ?? stopAt;
}

/**
 * Resolve Cargo's effective `(buildDirectory, targetDirectory)` from environment overrides and
 * enclosing Cargo workspace layout without spawning Cargo.
 */
export function resolveCargoDirectories(
  cwd: string,
  workspaceRoot: string,
  env: Readonly<NodeJS.ProcessEnv>,
): { readonly buildDirectory: string; readonly targetDirectory: string; readonly cargoRoot: string } {
  const cargoRoot = findCargoWorkspaceRoot(cwd, workspaceRoot);
  const targetDirectory =
    env.CARGO_TARGET_DIR !== undefined && env.CARGO_TARGET_DIR.trim() !== ''
      ? resolve(cwd, env.CARGO_TARGET_DIR)
      : join(cargoRoot, 'target');
  const buildDirectory =
    env.CARGO_BUILD_BUILD_DIR !== undefined && env.CARGO_BUILD_BUILD_DIR.trim() !== ''
      ? resolve(cwd, env.CARGO_BUILD_BUILD_DIR)
      : targetDirectory;
  return { buildDirectory, targetDirectory, cargoRoot };
}

/** Parse Cargo profile directory (`debug`, `release`, or custom) and optional `--target` from args or shell command. */
export function parseCargoBuildLayout(argsOrCommand: readonly string[] | string): {
  readonly profileDir: string;
  readonly targetTriple: string | null;
} {
  const tokens: readonly string[] =
    typeof argsOrCommand === 'string' ? argsOrCommand.trim().split(/\s+/) : argsOrCommand;
  let profileDir = 'debug';
  let targetTriple: string | null = null;
  for (let i = 0; i < tokens.length; i += 1) {
    const token = tokens[i];
    if (token === undefined) continue;
    if (token === '--release' || token === '-r') {
      profileDir = 'release';
    } else if (token === '--profile') {
      const next = tokens[i + 1];
      if (next !== undefined) {
        profileDir = next === 'dev' || next === 'test' ? 'debug' : next === 'bench' ? 'release' : next;
        i += 1;
      }
    } else if (token.startsWith('--profile=')) {
      const name = token.slice('--profile='.length);
      profileDir = name === 'dev' || name === 'test' ? 'debug' : name === 'bench' ? 'release' : name;
    } else if (token === '--target') {
      const next = tokens[i + 1];
      if (next !== undefined) {
        targetTriple = bareCargoTriple(next);
        i += 1;
      }
    } else if (token.startsWith('--target=')) {
      targetTriple = bareCargoTriple(token.slice('--target='.length));
    }
  }
  return { profileDir, targetTriple };
}

export interface StableCompileIdentity {
  readonly workspaceRoot: string;
  readonly cargoRoot: string;
  readonly compileArgs: readonly string[];
  readonly target?: string | undefined;
  readonly profile?: string | undefined;
  readonly features?: readonly string[] | undefined;
  readonly toolchain?: string | undefined;
}

/**
 * Stable compile cost identity keyed by `(workspace-relative Cargo root, package selection,
 * ordered compile args, target/profile/features, toolchain identity)` — completely decoupled
 * from ephemeral run/flight IDs or host checkout paths.
 */
export function stableCompileCostKey(identity: StableCompileIdentity): string {
  const relRoot = relative(canonicalizePath(identity.workspaceRoot), canonicalizePath(identity.cargoRoot)) || '.';
  const normalizedRoot = relRoot.split(path.sep).join('/');
  const hash = createHash('sha256')
    .update('compile-cost-v1\0')
    .update(normalizedRoot)
    .update('\0')
    .update(JSON.stringify(identity.compileArgs))
    .update('\0')
    .update(identity.target ?? '')
    .update('\0')
    .update(identity.profile ?? '')
    .update('\0')
    .update(JSON.stringify(identity.features ?? []))
    .update('\0')
    .update(identity.toolchain ?? '')
    .digest('hex')
    .slice(0, 24);
  return `compile:${hash}`;
}

function toolchainIdentityFromEnv(env: Readonly<NodeJS.ProcessEnv>): string {
  const parts = [
    env.RUSTUP_TOOLCHAIN ?? '',
    env.CARGO_BUILD_TARGET ?? '',
    env.RUSTFLAGS ?? '',
    `${process.platform}-${process.arch}`,
  ];
  return parts.join('|');
}

export interface MeasuredSpawnTarget {
  readonly file: string;
  readonly args: readonly string[];
  /** Optional stdout line callback (used by `cargo-zigbuild` to parse `compiler-artifact` JSON lines). */
  readonly onStdoutLine?: (line: string) => void;
  /** Optional stderr chunk callback (defaults to forwarding via `appendStderr`). */
  readonly onStderr?: (chunk: string) => void;
}

export interface RunMeasuredCompileOptions {
  readonly label: string;
  readonly workload: WorkloadClass;
  readonly demandJobs: number;
  readonly cwd: string;
  readonly env: Readonly<NodeJS.ProcessEnv>;
  readonly inherited: InheritedCpuPool | null;
  readonly lockIds?: readonly string[] | undefined;
  readonly timeoutMs?: number | undefined;
  readonly killAfterMs?: number | undefined;
  /** Verdict directory where `verdict.json` (and its bounded `peakHistory`) is read and updated. */
  readonly verdictDirectory?: string | undefined;
  /** When true, sets `CARGO_BUILD_JOBS` to the granted token count in addition to the private sub-pool FIFO. */
  readonly setCargoBuildJobs?: boolean | undefined;
  readonly appendStderr: (chunk: string) => void;
  readonly spawnTarget: (env: NodeJS.ProcessEnv) => MeasuredSpawnTarget;
  /** Optional override for tests (replaces child process execution). */
  readonly runCustom?: (env: NodeJS.ProcessEnv) => Promise<{
    readonly exitCode: number;
    readonly signal?: NodeJS.Signals | null;
    readonly peakBytes?: number | null;
    readonly timedOut?: boolean;
  }>;
  /** Optional override for tests (replaces `readRunMemory`). */
  readonly readMemoryBytes?: () => Promise<number | null>;
  /** Optional override for tests (replaces `cowshedSubtreeOwner`). */
  readonly subtreeOwner?: SubtreeOwner | null | undefined;
}

export interface MeasuredCompileResult {
  readonly ok: boolean;
  readonly exitCode: number;
  readonly signal: NodeJS.Signals | null;
  readonly timedOut: boolean;
  readonly error: string | null;
  readonly grantedTokens: number | null;
  readonly wantJobs: number;
  readonly queueWaitMs: number;
  readonly compileMs: number;
  readonly peakBytes: number | null;
  readonly basis: string;
}

function shellEscapeArg(arg: string): string {
  return `'${arg.replaceAll("'", "'\\''")}'`;
}

async function runWithWaiterAndSubtree(
  target: MeasuredSpawnTarget,
  cwd: string,
  env: NodeJS.ProcessEnv,
  timeoutMs: number | undefined,
  killAfterMs: number,
  owner: SubtreeOwner | null,
  appendStderr: (chunk: string) => void,
): Promise<{
  readonly exitCode: number;
  readonly signal: NodeJS.Signals | null;
  readonly peak: LeafPeak;
  readonly timedOut: boolean;
  readonly spawnErrorCode?: string;
  readonly spawnErrorMessage?: string;
}> {
  const waiter = peakWaiter();
  let spawnFile = target.file;
  let spawnArgs = [...target.args];
  const descriptors: IOType[] = [];

  if (owner !== null) {
    const shellCmd = [target.file, ...target.args].map(shellEscapeArg).join(' ');
    const rooted = owner.rootArgv(shellCmd);
    spawnFile = rooted.file;
    spawnArgs = rooted.args;
    // fd 3 unused, fd 4 is HANDLE_FD for `cowshed subtree-root`
    descriptors.push('ignore', 'pipe');
  }

  let stdio: IOType[];
  if (waiter.kind === 'waiter') {
    const wrapped = underWaiter(waiter.runtime, spawnFile, spawnArgs, descriptors);
    spawnFile = wrapped.file;
    spawnArgs = wrapped.args;
    stdio = ['ignore', target.onStdoutLine ? 'pipe' : 'inherit', 'pipe', ...wrapped.stdio.slice(3)];
  } else {
    stdio = ['ignore', target.onStdoutLine ? 'pipe' : 'inherit', 'pipe', ...descriptors];
  }

  const child = spawn(spawnFile, spawnArgs, {
    cwd,
    env,
    detached: process.platform !== 'win32',
    stdio,
  });

  const handleStream = owner !== null ? child.stdio.at(HANDLE_FD) : null;
  const admissionPromise =
    owner !== null ? readAdmission(handleStream instanceof Readable ? handleStream : null) : null;

  const peakStream = waiter.kind === 'waiter' ? child.stdio.at(PEAK_FD) : null;
  const waiterReport =
    waiter.kind === 'waiter' ? readWaiterReport(peakStream instanceof Readable ? peakStream : null) : null;

  let stdoutBuffer = '';
  if (target.onStdoutLine !== undefined && child.stdout !== null) {
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', (chunk: string) => {
      stdoutBuffer += chunk;
      for (let nl = stdoutBuffer.indexOf('\n'); nl !== -1; nl = stdoutBuffer.indexOf('\n')) {
        const line = stdoutBuffer.slice(0, nl);
        stdoutBuffer = stdoutBuffer.slice(nl + 1);
        target.onStdoutLine?.(line);
      }
    });
  }

  if (child.stderr !== null) {
    child.stderr.setEncoding('utf8');
    child.stderr.on('data', (chunk: string) => {
      if (target.onStderr !== undefined) target.onStderr(chunk);
      else appendStderr(chunk);
    });
  }

  let settled = false;
  let timedOut = false;
  let spawnErrorCode: string | undefined;
  let spawnErrorMessage: string | undefined;
  let timeoutHandle: NodeJS.Timeout | undefined;
  let termination: Promise<void> = Promise.resolve();

  let resolveExit!: (status: { code: number | null; signal: NodeJS.Signals | null }) => void;
  const exited = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((done) => {
    resolveExit = done;
  });

  const terminateTree = async (): Promise<void> => {
    const pid = child.pid;
    if (pid !== undefined && process.platform !== 'win32') {
      try {
        signalProcessGroup(pid, 'SIGTERM');
      } catch {
        // Process group already exited.
      }
      if (!settled && killAfterMs > 0) {
        await Promise.race([
          exited,
          new Promise<void>((done) => {
            const grace = setTimeout(done, killAfterMs);
            grace.unref();
          }),
        ]);
      }
      try {
        await killProcessGroup(pid, DEADLINE_PATIENCE, (group) => {
          signalProcessGroup(group, 'SIGKILL');
        });
      } catch {
        // Group already gone.
      }
    } else if (pid !== undefined) {
      try {
        child.kill('SIGTERM');
      } catch {
        // Already exited.
      }
    }
    if (!settled) {
      settled = true;
      resolveExit({ code: 124, signal: 'SIGKILL' });
    }
  };

  if (timeoutMs !== undefined && timeoutMs > 0) {
    timeoutHandle = setTimeout(() => {
      if (settled) return;
      timedOut = true;
      appendStderr(`cowshed: compile timed out after ${timeoutMs}ms; terminating process tree\n`);
      termination = terminateTree();
    }, timeoutMs);
    timeoutHandle.unref();
  }

  child.once('error', (error: NodeJS.ErrnoException) => {
    spawnErrorCode = error.code;
    spawnErrorMessage = error.message;
    if (!settled) {
      settled = true;
      resolveExit({ code: 1, signal: null });
    }
  });

  child.once('close', (code, signal) => {
    if (target.onStdoutLine !== undefined && stdoutBuffer.length > 0) {
      target.onStdoutLine(stdoutBuffer);
      stdoutBuffer = '';
    }
    if (!settled) {
      settled = true;
      resolveExit({ code, signal });
    }
  });

  const status = await exited;
  clearTimeout(timeoutHandle);
  await termination;

  // Always retire the owned subtree BEFORE returning (and BEFORE releasing CPU/lock grants!).
  if (owner !== null && admissionPromise !== null) {
    const admitted = await admissionPromise;
    if (admitted.kind === 'admitted') {
      const retired = await owner.retire(admitted.handle, killAfterMs);
      if (retired.kind === 'failed') {
        appendStderr(`cowshed: could not retire compile subtree: ${retired.detail}\n`);
      } else if (retired.kind === 'refused') {
        appendStderr(`cowshed: supervisor refused compile subtree retirement (${retired.reason})\n`);
      }
    }
  } else if (child.pid !== undefined && process.platform !== 'win32' && timedOut) {
    try {
      await killProcessGroup(child.pid, DEADLINE_PATIENCE, (group) => {
        signalProcessGroup(group, 'SIGKILL');
      });
    } catch {
      // Group already empty.
    }
  }

  const peak: LeafPeak =
    waiterReport !== null
      ? await waiterReport.peak
      : { kind: 'unmeasured', reason: waiter.kind === 'unmeasured' ? waiter.reason : 'no peak waiter' };

  return {
    exitCode: timedOut ? 124 : (status.code ?? (status.signal !== null ? 1 : 0)),
    signal: status.signal,
    peak,
    timedOut,
    spawnErrorCode,
    spawnErrorMessage,
  };
}

/**
 * Shared measured compiler execution helper used by both singleflight native test precompilation
 * and `cargo-zigbuild`:
 * - Reads bounded width observation history from the task/compile `verdict.json` (no second store).
 * - Computes `(wantJobs, taggedMemoryModel, floorBytes)` via `estimateMemoryRequest`.
 * - Requests atomic `(lockIds, wantJobs, memory)` from `cpu-pool` so lock-blocked builds hold 0 CPU & 0 RAM.
 * - Runs the compiler inside a dedicated private sub-pool FIFO under `peak-waiter` + `owned-subtree`.
 * - Retires the owned subtree and closes the sub-pool BEFORE releasing the `cpu-pool` grant.
 * - Writes updated `verdict.json` with bounded `peakHistory` on credible completed runs.
 */
export async function runMeasuredCompile(options: RunMeasuredCompileOptions): Promise<MeasuredCompileResult> {
  const killAfterMs = options.killAfterMs ?? DEFAULT_KILL_AFTER_MS;
  const lastPeak = options.verdictDirectory !== undefined ? await readLastPeak(options.verdictDirectory) : null;
  const history: readonly PeakObservation[] = lastPeak?.ok === true ? lastPeak.history : [];
  const legacyFlatPeakBytes = lastPeak?.ok === true && history.length === 0 ? lastPeak.peakBytes : null;

  const memoryBytes =
    options.readMemoryBytes !== undefined
      ? await options.readMemoryBytes()
      : await readRunMemory().then((reading) => (reading.ok ? reading.memory.bytes : null));

  const estimate = estimateMemoryRequest({
    workload: options.workload,
    demandJobs: options.demandJobs,
    capacityBytes: memoryBytes,
    observations: history,
    legacyFlatPeakBytes,
  });

  const lockIds =
    options.lockIds !== undefined && options.lockIds.length > 0 ? [...new Set(options.lockIds)].sort() : [];
  const askedAt = Date.now();
  const parent = await askParentPool(options.inherited, {
    want: estimate.wantJobs,
    memory: estimate.memory,
    floorBytes: estimate.floorBytes,
    lockIds,
    alone: false,
    task: options.label,
    gated: false,
  });
  for (const said of parent.said) options.appendStderr(said);
  const queueWaitMs = Date.now() - askedAt;

  if (parent.refusal !== null) {
    return {
      ok: false,
      exitCode: 1,
      signal: null,
      timedOut: false,
      error: `cowshed: cpu-pool parent pool refused: ${parent.refusal}`,
      grantedTokens: null,
      wantJobs: estimate.wantJobs,
      queueWaitMs,
      compileMs: 0,
      peakBytes: null,
      basis: estimate.basis,
    };
  }

  const grant = parent.grant;
  if (grant !== null) {
    for (const said of describeGrant(grant, {
      waitedMs: queueWaitMs,
      want: estimate.wantJobs,
      runner: 'cargo',
      charge: grant.charged,
    })) {
      options.appendStderr(said);
    }
  }

  let subPool: Awaited<ReturnType<typeof createCpuPool>> | null = null;
  const compileStartedAt = Date.now();
  let exitCode = 1;
  let signal: NodeJS.Signals | null = null;
  let timedOut = false;
  let peakBytes: number | null = null;
  let spawnError: string | null = null;

  try {
    const compileEnv: NodeJS.ProcessEnv = { ...options.env };
    if (grant !== null) {
      subPool = await createCpuPool(grant.tokens, grant.closed, null);
      if (!subPool.ok) {
        return {
          ok: false,
          exitCode: 1,
          signal: null,
          timedOut: false,
          error: `cowshed: cpu pool unavailable: ${subPool.error}`,
          grantedTokens: grant.tokens,
          wantJobs: estimate.wantJobs,
          queueWaitMs,
          compileMs: 0,
          peakBytes: null,
          basis: estimate.basis,
        };
      }
      Object.assign(compileEnv, subPool.pool.environment);
      if (options.setCargoBuildJobs === true) {
        compileEnv.CARGO_BUILD_JOBS = String(grant.tokens);
      } else {
        delete compileEnv.CARGO_BUILD_JOBS;
      }
    }

    if (options.runCustom !== undefined) {
      const custom = await options.runCustom(compileEnv);
      exitCode = custom.exitCode;
      signal = custom.signal ?? null;
      timedOut = custom.timedOut === true;
      peakBytes = custom.peakBytes ?? null;
    } else {
      const owner: SubtreeOwner | null =
        options.subtreeOwner !== undefined
          ? options.subtreeOwner
          : process.env[SUPERVISOR_SOCKET_ENV] !== undefined
            ? cowshedSubtreeOwner(
                options.env[COWSHED_EXECUTABLE_ENV] ?? process.env[COWSHED_EXECUTABLE_ENV] ?? 'cowshed',
              )
            : null;
      const target = options.spawnTarget(compileEnv);
      const ran = await runWithWaiterAndSubtree(
        target,
        options.cwd,
        compileEnv,
        options.timeoutMs,
        killAfterMs,
        owner,
        options.appendStderr,
      );
      exitCode = ran.exitCode;
      signal = ran.signal;
      timedOut = ran.timedOut;
      peakBytes = ran.peak.kind === 'measured' ? ran.peak.bytes : null;
      if (ran.spawnErrorCode === 'ENOENT') {
        spawnError = `ENOENT: ${ran.spawnErrorMessage ?? target.file}`;
      } else if (ran.spawnErrorMessage !== undefined) {
        spawnError = ran.spawnErrorMessage;
      }
    }
  } finally {
    if (subPool?.ok) {
      await subPool.pool.close();
    }
    grant?.release();
  }

  const compileMs = Date.now() - compileStartedAt;
  const ok = !timedOut && spawnError === null && exitCode === 0;
  const grantedJobs = grant?.tokens ?? null;

  // Record bounded observation history in verdict.json ONLY for credible completed runs.
  if (options.verdictDirectory !== undefined) {
    mkdirSync(options.verdictDirectory, { recursive: true });
    const credibleObservation =
      ok && peakBytes !== null && peakBytes > 0 && grantedJobs !== null && grantedJobs >= 1
        ? ({ jobs: grantedJobs, peakBytes, source: 'tree', enforcedJobs: true } as const)
        : null;
    const nextHistory = recordPeakObservation(history, credibleObservation, credibleObservation !== null);
    const verdict =
      spawnError !== null
        ? judgeOperationalFailure(exitCode, null, { kind: 'executor', message: spawnError })
        : judgeRun({
            exitCode,
            elapsedMs: compileMs,
            expiry: timedOut ? { kind: 'total', limitMs: options.timeoutMs ?? compileMs } : null,
            report: null,
            noSpace: null,
            lockWaits: [],
            cpuRising: [],
          });
    await writeRecord(options.verdictDirectory, {
      task: options.label,
      hash: null,
      verdict,
      ...(grantedJobs !== null ? { cpu: { tokens: grantedJobs, want: estimate.wantJobs, waitedMs: queueWaitMs } } : {}),
      peakBytes,
      ...(nextHistory.length > 0 ? { peakHistory: nextHistory } : {}),
    });
  }

  options.appendStderr(
    `cowshed: measured-compile task=${options.label} basis=${estimate.basis} queue_wait_ms=${queueWaitMs} tokens=${grantedJobs ?? 'ungranted'}/${estimate.wantJobs} cargo_ms=${compileMs} peak_bytes=${peakBytes ?? 'unmeasured'} locks=${lockIds.length}\n`,
  );

  return {
    ok,
    exitCode,
    signal,
    timedOut,
    error:
      spawnError ??
      (timedOut ? `compile timed out after ${options.timeoutMs}ms` : ok ? null : `exited with status ${exitCode}`),
    grantedTokens: grantedJobs,
    wantJobs: estimate.wantJobs,
    queueWaitMs,
    compileMs,
    peakBytes,
    basis: estimate.basis,
  };
}

export interface PrecompileNativeTestOptions {
  readonly workspaceRoot?: string | undefined;
  readonly cwd: string;
  readonly cargoArgs: readonly string[];
  readonly fixtureCommand: string;
  readonly fixtureTimeoutMs: number;
  readonly storeDir: string;
  /** Nx workspace-data directory where stable compile verdict records live (`<workspaceData>/bounded-exec/...`). */
  readonly workspaceDataDir?: string | undefined;
  readonly inherited: InheritedCpuPool;
  readonly cores: number;
  readonly taskId: string | undefined;
  readonly env: Readonly<NodeJS.ProcessEnv>;
  readonly appendStderr: (chunk: string) => void;
  readonly killAfterMs?: number | undefined;
  readonly withdrawn?: AbortSignal | undefined;
  /** Optional override for tests. */
  readonly runCompile?: (env: Readonly<NodeJS.ProcessEnv>, fixtureDir: string) => Promise<number>;
  /** Optional override for tests (returns exit code + optional measured peak). */
  readonly runCompileMeasured?: (
    env: Readonly<NodeJS.ProcessEnv>,
    fixtureDir: string,
  ) => Promise<{ readonly exitCode: number; readonly peakBytes?: number | null; readonly timedOut?: boolean }>;
  /** Optional override for tests. */
  readonly readMemoryBytes?: () => Promise<number | null>;
  /** Optional override for tests. */
  readonly subtreeOwner?: SubtreeOwner | null | undefined;
}

export type PrecompileOutcome =
  | { readonly kind: 'cached' }
  | { readonly kind: 'compiled'; readonly peakBytes: number | null }
  | { readonly kind: 'waited' }
  | { readonly kind: 'absent'; readonly reason: string }
  | { readonly kind: 'failed'; readonly exitCode: number; readonly error: string; readonly timedOut?: boolean };

/**
 * Run-scoped socket singleflight per-crate precompilation for sharded `nativeTest` leaves running
 * under an Nx run's `cpu-pool`.
 *
 * - Singleflight coordination lives inside the `cpu-pool` server (`join-flight` / `complete-flight`):
 *   zero lock polling, zero PID lockfiles, zero success-only `done` stamps.
 * - Waiting followers hold 0 CPU tokens and 0 memory and receive the terminal result immediately
 *   over the socket on leader completion, failure, or leader death.
 * - The leader compiles via `runMeasuredCompile` with stable cost identity (separate from the
 *   ephemeral flight ID), canonical Cargo lock IDs, `peak-waiter`, `owned-subtree` teardown, and
 *   verdict feedback into `peakHistory`.
 */
export async function precompileNativeTestOnce(options: PrecompileNativeTestOptions): Promise<PrecompileOutcome> {
  const workspaceRoot = options.workspaceRoot ?? options.cwd;
  const dirs = resolveCargoDirectories(options.cwd, workspaceRoot, options.env);
  const layout = parseCargoBuildLayout(options.cargoArgs);
  const toolchain = toolchainIdentityFromEnv(options.env);
  const costKey = stableCompileCostKey({
    workspaceRoot,
    cargoRoot: dirs.cargoRoot,
    compileArgs: options.cargoArgs,
    target: layout.targetTriple ?? undefined,
    profile: layout.profileDir,
    toolchain,
  });
  const flightKey = `precompile:${costKey}`;
  const label =
    options.taskId !== undefined ? `${options.taskId}:precompile` : `native-test:${options.cargoArgs.join(' ')}`;

  const joined = await joinCpuPoolFlight(options.inherited, flightKey, label, options.withdrawn);
  if (joined.kind === 'absent') {
    return { kind: 'absent', reason: joined.reason };
  }
  if (joined.kind === 'refused') {
    return { kind: 'failed', exitCode: 1, error: joined.reason };
  }
  if (joined.kind === 'result') {
    if (joined.outcome.status === 'succeeded') {
      return joined.waited ? { kind: 'waited' } : { kind: 'cached' };
    }
    return { kind: 'failed', exitCode: joined.outcome.exitCode, error: joined.outcome.error };
  }

  // Elected leader: execute the measured compile, tear down & release grants BEFORE notifying followers!
  const lockIds = deriveCargoLockIds({
    buildDirectory: dirs.buildDirectory,
    targetDirectory: dirs.targetDirectory,
    profileDir: layout.profileDir,
    targetTriple: layout.targetTriple,
  });
  const verdictDir =
    options.workspaceDataDir !== undefined
      ? taskDirectory(options.workspaceDataDir, costKey)
      : join(options.storeDir, 'verdicts', costKey.replace(/[^a-zA-Z0-9_-]/g, '_'));

  let tempFixture: string | null = null;
  let terminal: FlightOutcome = { status: 'failed', exitCode: 1, error: 'precompile did not finish' };
  let compiledPeakBytes: number | null = null;
  let timedOut = false;

  try {
    tempFixture = await mkdtemp(join(tmpdir(), 'smoo-precompile-'));
    const fixtureDir = tempFixture;
    const baseEnv: NodeJS.ProcessEnv = {
      ...options.env,
      [FIXTURE_DIRECTORY_ENV]: fixtureDir,
      [FIXTURE_STORE_ENV]: options.storeDir,
    };

    const runCompileMeasured = options.runCompileMeasured;
    const runCompile = options.runCompile;
    const result = await runMeasuredCompile({
      label,
      workload: 'rust-precompile',
      demandJobs: options.cores,
      cwd: options.cwd,
      env: baseEnv,
      inherited: options.inherited,
      lockIds,
      timeoutMs: options.fixtureTimeoutMs,
      killAfterMs: options.killAfterMs ?? DEFAULT_KILL_AFTER_MS,
      verdictDirectory: verdictDir,
      setCargoBuildJobs: false,
      appendStderr: options.appendStderr,
      readMemoryBytes: options.readMemoryBytes,
      subtreeOwner: options.subtreeOwner,
      spawnTarget: () => ({
        file: '/bin/sh',
        args: ['-c', options.fixtureCommand],
      }),
      ...(runCompileMeasured !== undefined
        ? {
            runCustom: (compileEnv) => runCompileMeasured(compileEnv, fixtureDir),
          }
        : runCompile !== undefined
          ? {
              runCustom: async (compileEnv) => ({ exitCode: await runCompile(compileEnv, fixtureDir) }),
            }
          : {}),
    });

    compiledPeakBytes = result.peakBytes;
    timedOut = result.timedOut;
    terminal = result.ok
      ? { status: 'succeeded' }
      : {
          status: 'failed',
          exitCode: result.exitCode,
          error: result.error ?? `precompile exited with status ${result.exitCode}`,
        };
  } catch (error) {
    terminal = {
      status: 'failed',
      exitCode: 1,
      error: error instanceof Error ? error.message : String(error),
    };
  } finally {
    if (tempFixture !== null) {
      await rm(tempFixture, { recursive: true, force: true }).catch(() => {});
    }
    await joined.complete(terminal);
  }

  if (terminal.status === 'succeeded') {
    return { kind: 'compiled', peakBytes: compiledPeakBytes };
  }
  return { kind: 'failed', exitCode: terminal.exitCode, error: terminal.error, timedOut };
}
