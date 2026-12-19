import { spawn, spawnSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import type { BigIntStats } from 'node:fs';
import {
  closeSync,
  existsSync,
  lstatSync,
  openSync,
  readdirSync,
  readlinkSync,
  readSync,
  realpathSync,
  statSync,
} from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, isAbsolute, join, resolve } from 'node:path';
import { inspect } from 'node:util';
import type * as NxConfiguration from 'nx/src/config/nx-json';
import type { NxJsonConfiguration } from 'nx/src/config/nx-json';
import type { ProjectGraph, ProjectGraphProjectNode } from 'nx/src/config/project-graph';
import type { Task, TaskGraph } from 'nx/src/config/task-graph';
import type * as NxDaemonClient from 'nx/src/daemon/client/client';
import type * as NxCreateTaskHasher from 'nx/src/hasher/create-task-hasher';
import type * as NxHashTask from 'nx/src/hasher/hash-task';
import type * as NxNative from 'nx/src/native';
import type * as NxTransformObjects from 'nx/src/native/transform-objects';
import type * as NxExecutionHooks from 'nx/src/project-graph/plugins/tasks-execution-hooks';
import type * as NxProjectGraphRuntime from 'nx/src/project-graph/project-graph';
import type * as NxProjectRootMappings from 'nx/src/project-graph/utils/find-project-for-path';
import type * as NxCache from 'nx/src/tasks-runner/cache';
import type * as NxCreateTaskGraph from 'nx/src/tasks-runner/create-task-graph';
import type { TaskResults } from 'nx/src/tasks-runner/life-cycle';
import type * as NxRunCommand from 'nx/src/tasks-runner/run-command';
import type * as NxTaskEnv from 'nx/src/tasks-runner/task-env';
import type * as NxTasksRunnerUtils from 'nx/src/tasks-runner/utils';
import type * as NxCacheDirectory from 'nx/src/utils/cache-directory';
import type * as NxCommandLineUtils from 'nx/src/utils/command-line-utils';
import type { NxArgs } from 'nx/src/utils/command-line-utils';
import type * as NxPackageJson from 'nx/src/utils/package-json';
import type * as NxPerfLogging from 'nx/src/utils/perf-logging';
import type * as NxWorkspaceRoot from 'nx/src/utils/workspace-root';
import { boundedReceiptRuntimes, type ProviderInputProof, type ReceiptEvidence } from './ensure-built-receipt.js';
import {
  type ArtifactWitness,
  censusStart,
  graphInstallationIdentity,
  type GraphWitness,
  installationIdentityOf,
  movedNodes,
  nodeStamp,
  nodesUnchanged,
  type NodeWitness,
  provenInstallationCensus,
  type PublicationSpec,
  readArtifactWitness,
  readGraphWitness,
  recordedInstallationCensus,
  recordedStamp,
  reusableGraph,
  snapshotsEqual,
  type WitnessRole,
  type WorkspaceSnapshot,
  workspaceSnapshot,
  writeWitness,
} from './ensure-built-witness.js';
import { graphInputContractIdentity } from './graph-input-contract.js';
import { managedAssetsRoot } from './managed-assets.js';
import { readProducerReceipt } from './producer-receipts.js';

interface NxRuntimeModules {
  readonly 'nx/src/config/nx-json': typeof NxConfiguration;
  readonly 'nx/src/daemon/client/client': typeof NxDaemonClient;
  readonly 'nx/src/hasher/hash-task': typeof NxHashTask;
  readonly 'nx/src/hasher/create-task-hasher': typeof NxCreateTaskHasher;
  readonly 'nx/src/native': typeof NxNative;
  readonly 'nx/src/native/transform-objects': typeof NxTransformObjects;
  readonly 'nx/src/project-graph/utils/find-project-for-path': typeof NxProjectRootMappings;
  readonly 'nx/src/project-graph/project-graph': typeof NxProjectGraphRuntime;
  readonly 'nx/src/utils/package-json': typeof NxPackageJson;
  readonly 'nx/src/project-graph/plugins/tasks-execution-hooks': typeof NxExecutionHooks;
  readonly 'nx/src/tasks-runner/cache': typeof NxCache;
  readonly 'nx/src/tasks-runner/create-task-graph': typeof NxCreateTaskGraph;
  readonly 'nx/src/tasks-runner/run-command': typeof NxRunCommand;
  readonly 'nx/src/tasks-runner/task-env': typeof NxTaskEnv;
  readonly 'nx/src/tasks-runner/utils': typeof NxTasksRunnerUtils;
  readonly 'nx/src/utils/cache-directory': typeof NxCacheDirectory;
  readonly 'nx/src/utils/command-line-utils': typeof NxCommandLineUtils;
  readonly 'nx/src/utils/perf-logging': typeof NxPerfLogging;
  readonly 'nx/src/utils/workspace-root': typeof NxWorkspaceRoot;
}

type WorkspaceNxRequire = <Specifier extends keyof NxRuntimeModules>(
  specifier: Specifier,
) => NxRuntimeModules[Specifier];

export function createWorkspaceNxRequire(workspaceRoot: string): WorkspaceNxRequire {
  const requireFromWorkspace = createRequire(join(workspaceRoot, 'package.json'));
  return function requireNx<Specifier extends keyof NxRuntimeModules>(
    specifier: Specifier,
  ): NxRuntimeModules[Specifier] {
    return requireFromWorkspace(specifier);
  };
}

/**
 * A `project:target` or `project:target:configuration` selector.
 *
 * Configuration belongs in the selector rather than in a separate option
 * because it is part of the cache key: `app:build` and `app:build:production`
 * are two different tasks with two different hashes.
 */
export interface TargetSelector {
  readonly project: string;
  readonly target: string;
  readonly configuration: string | undefined;
}

/**
 * Why the target could not be replayed from what is already on disk.
 *
 * Every variant names the task that ended the probe: in a dependency graph
 * "something changed" is unactionable, and the useful question is always which
 * of the twelve dependencies moved.
 */
export type MissReason =
  | { readonly kind: 'uncacheable'; readonly taskId: string }
  | { readonly kind: 'unhashable'; readonly taskId: string }
  | { readonly kind: 'not-cached'; readonly taskId: string }
  | { readonly kind: 'cached-failure'; readonly taskId: string; readonly code: number }
  | { readonly kind: 'stale-outputs'; readonly taskId: string }
  | { readonly kind: 'cache-disabled'; readonly taskId: string }
  | { readonly kind: 'no-daemon'; readonly taskId: string };

/** The provider's socket owner refused before any task or daemon client was started. */
export interface WorkspaceSocketFailure {
  readonly kind: 'workspace-socket';
  readonly taskId: string;
  readonly workspaceRoot: string;
  readonly detail: string;
}

export interface EnsureBuiltFailure {
  readonly disposition: 'failed';
  readonly reason: MissReason | WorkspaceSocketFailure;
  readonly exitCode: number;
  readonly signal: NodeJS.Signals | null;
}

/** A precise socket-owner refusal; its task has not run. */
export interface WorkspaceSocketRefusal extends EnsureBuiltFailure {
  readonly reason: WorkspaceSocketFailure;
}

/**
 * `hit` means nothing ran: every task in the graph was a recorded success and
 * every recorded output is still byte-identical on disk, so the artifacts are
 * what a fresh run would produce.
 *
 * `built` means the work was handed to Nx — which may have restored outputs
 * from the local cache rather than recompiled anything. The line `hit` draws is
 * "did this process have to do work", which is what a CLI wrapper needs in
 * order to decide whether to stay quiet. A run writes only to stderr: stdout
 * belongs to whatever the caller goes on to run.
 *
 * `failed` is an operational outcome, not an exception: the provider's socket
 * binding or the target did not succeed. A caller re-raises `signal` when there
 * is one and exits with `exitCode` otherwise, so a Ctrl-C stays a Ctrl-C.
 */
export type EnsureBuiltResult =
  { readonly disposition: 'hit' } | { readonly disposition: 'built'; readonly reason: MissReason } | EnsureBuiltFailure;

export interface EnsureBuiltOptions {
  /** `project:target` or `project:target:configuration`. */
  readonly target: string;
  /**
   * Nx workspace root. Required rather than discovered: a wrapper script knows
   * its own checkout, and inferring from the caller's directory would silently
   * bind whichever workspace they happen to be standing in.
   */
  readonly cwd: string;
  /**
   * How the run that happens on a miss reports progress. `stream` is the
   * default and the only style offered: this facility fronts multi-minute
   * compiles, and Nx's buffered styles emit nothing until a task finishes, so a
   * silent terminal would read as a hang.
   */
  readonly onMiss?: 'stream';
}

export type EnsureBuiltOutputReceipt =
  | { readonly path: string; readonly type: 'file'; readonly mode: number; readonly sha256: string }
  | { readonly path: string; readonly type: 'symlink'; readonly mode: number; readonly linkText: string }
  | {
      readonly path: string;
      readonly type: 'directory';
      readonly mode: number;
      readonly entries: readonly string[];
      readonly sha256: string;
    };

export type EnsureBuiltProducerExpandedInputs = {
  readonly [Key in keyof NxNative.HashInputs]: readonly NxNative.HashInputs[Key][number][];
};
export interface EnsureBuiltProducerFileInput {
  readonly path: string;
  readonly mode: number;
  readonly gitBlob: string;
  readonly sha256: string;
}
export interface EnsureBuiltProducerTaskInputs {
  readonly taskId: string;
  readonly overrides: Readonly<Task['overrides']>;
  readonly declared: readonly NonNullable<
    NonNullable<ProjectGraphProjectNode['data']['targets']>[string]['inputs']
  >[number][];
  readonly expanded: EnsureBuiltProducerExpandedInputs;
  readonly hashDetails: Readonly<NxNative.TaskHashDetails>;
  readonly files: readonly EnsureBuiltProducerFileInput[];
}
/** A tool node recorded in a producer receipt: its content witness, witness roles, and the producer census stamp it was read at. */
export type EnsureBuiltProducerToolNode = EnsureBuiltOutputReceipt & {
  readonly stamp: string;
  readonly roles: readonly WitnessRole[];
};
export interface EnsureBuiltProducerTool {
  readonly kind: 'module' | 'executable';
  readonly name: string;
  readonly from: string;
  readonly path: string;
  readonly physicalPath: string;
  readonly missing: readonly string[];
  readonly resolutions: readonly { readonly name: string; readonly from: string; readonly target: string | null }[];
  /** Declared package publication rules (`files` + `exports`), re-expanded at check time to catch newly matching files. */
  readonly publications?: readonly PublicationSpec[];
  /** Absolute node paths bind the physical closure, including package-owned build-volume aliases. */
  readonly nodes: readonly EnsureBuiltProducerToolNode[];
  readonly sha256: string;
}
export interface EnsureBuiltProducerReceipt {
  readonly version: 2;
  readonly target: string;
  readonly argv: readonly string[];
  readonly trackedTreeClean: true;
  /** Declared runtime/environment identity from actual Nx completion hashes, never a consumer environment hash. */
  readonly environmentIdentity: string;
  readonly inputs: readonly EnsureBuiltProducerTaskInputs[];
  readonly tools: readonly EnsureBuiltProducerTool[];
  /** SHA-256 of the independently censused task/public-output records, never terminal output. */
  readonly outputSha256: string;
  readonly wallTimeMs: number;
}
/** Git provenance covers file inputs only; runtime/env identity remains Nx's current task hash. */
export interface EnsureBuiltReceipt {
  readonly workspaceRoot: string;
  readonly head: string;
  readonly headTree: string;
  readonly fileInputProvenance: 'exact-file-inputs' | 'conservative-provider-source';
  readonly runtimeEnvironmentProvenance: 'nx-task-hash-only';
  readonly producer: EnsureBuiltProducerReceipt;
  readonly tasks: readonly {
    readonly id: string;
    readonly hash: string;
    readonly outputs: readonly EnsureBuiltOutputReceipt[];
  }[];
}

export interface EnsureBuiltProbeFailure {
  readonly disposition: 'failed';
  readonly reason: {
    readonly kind: 'provider-proof';
    readonly taskId: string;
    readonly workspaceRoot: string;
    readonly detail: string;
  };
  readonly exitCode: 1;
  readonly signal: null;
}

export type EnsureBuiltProbeResult =
  | { readonly disposition: 'hit'; readonly receipt: EnsureBuiltReceipt }
  | { readonly disposition: 'miss'; readonly reason: MissReason }
  | EnsureBuiltProbeFailure
  | WorkspaceSocketRefusal;
/** A full hit carries no payload, so it is the same value every time. */
const HIT: EnsureBuiltResult = Object.freeze({ disposition: 'hit' });

const NO_TASK_RESULTS: TaskResults = Object.freeze({});

export function parseTargetSelector(spec: string): TargetSelector | null {
  const parts = spec.split(':');
  if (parts.length < 2 || parts.length > 3) {
    return null;
  }
  for (const part of parts) {
    if (part.length === 0) {
      return null;
    }
  }
  return { project: parts[0], target: parts[1], configuration: parts[2] };
}

export function describeMiss(reason: MissReason): string {
  switch (reason.kind) {
    case 'uncacheable':
      return `${reason.taskId} is not cacheable, so it must run`;
    case 'unhashable':
      return `${reason.taskId} did not produce a task hash`;
    case 'not-cached':
      return `${reason.taskId} has no cached result for its current inputs`;
    case 'cached-failure':
      return `${reason.taskId} last failed with exit code ${reason.code}`;
    case 'stale-outputs':
      return `${reason.taskId} outputs are missing or modified on disk`;
    case 'cache-disabled':
      return `the Nx cache is disabled, so ${reason.taskId} must run`;
    case 'no-daemon':
      return `no Nx daemon serves this workspace, so ${reason.taskId} cannot be checked without running it`;
  }
}

/** A `smoo-nx-exec` command line: the target, the workspace root it names, and the binary to exec with its arguments. */
export interface ExecInvocation {
  readonly target: string;
  /** As given; absent when the wrapper is to find the root at or above the caller's directory. */
  readonly workspaceRoot: string | undefined;
  /** Empty when there is nothing to exec, only the target to make current. */
  readonly command: readonly string[];
}

/** A command line read as an invocation, or the usage mistake it makes. */
export type ExecArguments =
  { readonly ok: true; readonly invocation: ExecInvocation } | { readonly ok: false; readonly usage: string };

/**
 * Read `smoo-nx-exec <project:target[:configuration]> [--workspace-root <dir>]
 * [-- <binary> [args...]]`. A flag may be spelled `--flag value` or
 * `--flag=value`. Without `--` there is nothing to exec: the wrapper builds
 * what is stale and exits, so a caller that only needs the target current pays
 * the probe, not an Nx CLI start that replays every cached task's log.
 */
export function parseExecArguments(argv: readonly string[]): ExecArguments {
  const separator = argv.indexOf('--');
  const command = separator === -1 ? [] : argv.slice(separator + 1);
  if (separator !== -1 && command.length === 0) {
    return { ok: false, usage: 'no binary given after `--`' };
  }
  let target: string | undefined;
  let workspaceRoot: string | undefined;
  // Only leading `--` forms are split at `=`: a value may legitimately contain one.
  const tokens = (separator === -1 ? argv : argv.slice(0, separator)).flatMap((arg) => {
    const equals = arg.startsWith('--') ? arg.indexOf('=') : -1;
    return equals === -1 ? [arg] : [arg.slice(0, equals), arg.slice(equals + 1)];
  });
  for (let index = 0; index < tokens.length; index += 1) {
    const token = tokens[index];
    if (token === '--workspace-root') {
      index += 1;
      if (index === tokens.length) {
        return { ok: false, usage: '--workspace-root needs a directory' };
      }
      workspaceRoot = tokens[index];
    } else if (token.startsWith('-')) {
      return { ok: false, usage: `unknown flag ${token}` };
    } else if (target !== undefined) {
      return { ok: false, usage: `more than one target given: ${target} and ${token}` };
    } else {
      target = token;
    }
  }
  if (target === undefined) {
    return { ok: false, usage: 'no project:target given' };
  }
  if (parseTargetSelector(target) === null) {
    return { ok: false, usage: `'${target}' is not a project:target[:configuration] selector` };
  }
  // `execve` does no PATH lookup, so a bare name would fail as a missing file in
  // the current directory. Say which mistake was made instead.
  if (command.length > 0 && !command[0].includes('/')) {
    return { ok: false, usage: `'${command[0]}' must be a path to the binary, not a name to look up on PATH` };
  }
  return { ok: true, invocation: { target, workspaceRoot, command } };
}

/**
 * The message of whatever `ensureBuilt` rejected with. Nx rejects with plain
 * objects as well as errors (its daemon client's `{ stack, message }`), and
 * `String()` of one is `[object Object]`.
 */
export function describeError(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  if (typeof error === 'object' && error !== null && 'message' in error && typeof error.message === 'string') {
    return error.message;
  }
  return typeof error === 'string'
    ? error
    : inspect(error, { breakLength: Number.POSITIVE_INFINITY, colors: false, depth: 5 });
}

/**
 * First reason the task set cannot be replayed, considering only recorded
 * results — no filesystem access. `null` means every task is a recorded
 * success, and the on-disk check is worth paying for.
 *
 * A cached *failure* counts as a miss even though Nx replays one when
 * `NX_CACHE_FAILURES` is set: this facility exists to hand the process over to
 * a binary, and replaying a failed build would hand over a stale one.
 */
export function firstCacheMiss(
  tasks: readonly Task[],
  cachedCodeByHash: ReadonlyMap<string, number>,
): MissReason | null {
  for (const task of tasks) {
    if (!task.cache) {
      return { kind: 'uncacheable', taskId: task.id };
    }
    // A custom hasher is outside Nx's type guarantees and may return an empty
    // value. Without a hash there is no cache key to query.
    if (!task.hash) {
      return { kind: 'unhashable', taskId: task.id };
    }
    const code = cachedCodeByHash.get(task.hash);
    if (code === undefined) {
      return { kind: 'not-cached', taskId: task.id };
    }
    if (code !== 0) {
      return { kind: 'cached-failure', taskId: task.id, code };
    }
  }
  return null;
}

/**
 * The entries the daemon does not vouch for.
 *
 * `verdicts[index]` is the daemon's verdict for `entries[index]`. A short or
 * ragged array leaves the remainder unvouched rather than cleared: a missing
 * verdict is not a positive one, and being wrong here means exec'ing a binary
 * that was deleted.
 */
export function unvouched<Entry>(entries: readonly Entry[], verdicts: readonly boolean[]): Entry[] {
  return entries.filter((_, index) => verdicts[index] !== true);
}

/**
 * Make sure an Nx target's outputs are on disk, doing as little as possible
 * when they already are.
 *
 * "Already built" is the hot path, because a checkout-local CLI wrapper pays it
 * on every invocation. So it never spawns the `nx` CLI: a native filesystem
 * snapshot refreshes the daemon's inputs, the task hashes and on-disk output
 * verification are daemon round-trips, and the cache lookup is a local SQLite
 * read. Only a miss starts the workspace's `nx` CLI, to run the target.
 *
 * With the daemon disabled there is no probe to make — hashing would have to
 * build the project graph in this process, and no service holds the recorded
 * output hashes to check the working tree against — so the target is handed to
 * the workspace's own `nx` CLI unconditionally.
 */
export async function ensureBuilt(options: EnsureBuiltOptions): Promise<EnsureBuiltResult> {
  return withWorkspaceBinding(options, ensureBuiltInWorkspace);
}

/** The same graph, declared plans and file hashes used to prepare a target. */
export interface PreparedTargetInputs {
  readonly files: readonly NxNative.FileData[];
  /** Name a declared file whose captured identity changed, excluding bytes already known to differ. */
  readonly movedInput: (paths: ReadonlySet<string>, except: ReadonlySet<string>) => string | null;
  readonly plans: Readonly<Record<string, NxNative.HashInputs>>;
}

/** Let an armed observer accept the prepared inputs before Nx hashes or runs the target. */
export async function ensureBuiltWithInputs(
  options: EnsureBuiltOptions,
  additionalTarget: string | undefined,
  accept: (inputs: PreparedTargetInputs) => boolean,
  signal?: AbortSignal,
): Promise<{ readonly disposition: 'deferred' } | EnsureBuiltResult> {
  return withWorkspaceBinding(options, async (workspaceRoot, selector) => {
    const prepared = await prepareWorkspaceProbe(workspaceRoot, selector, 'build');
    if (prepared.kind === 'no-daemon') throw new Error(describeMiss(prepared.reason));
    const { nxJson, projectGraph, requireNx, taskGraph, inputBasis } = prepared;
    const inspector = nativeInputInspector(workspaceRoot, nxJson, projectGraph, inputBasis.context, requireNx);
    if (inspector === null) throw new Error('Nx supplied no native file-input plan');
    const plans = inspector(taskGraph);
    if (additionalTarget !== undefined) {
      const target = parseTargetSelector(additionalTarget);
      if (target === null) throw new Error(`Invalid additional target: ${additionalTarget}`);
      const { createTaskGraph } = requireNx('nx/src/tasks-runner/create-task-graph');
      requireProject(projectGraph, target.project);
      Object.assign(
        plans,
        inspector(
          createTaskGraph(projectGraph, {}, [target.project], [target.target], target.configuration, {}, false),
          plans,
        ),
      );
    }
    const movedInput: PreparedTargetInputs['movedInput'] = (paths, except) => {
      const prefix = `${workspaceRoot}/`;
      const relevant = inputBasis.nodes.filter(({ path }) => {
        if (!path.startsWith(prefix)) return false;
        const file = path.slice(prefix.length);
        return paths.has(file) && !except.has(file);
      });
      return movedNodes(relevant);
    };
    if (!accept({ files: inputBasis.files, plans, movedInput })) return { disposition: 'deferred' };
    return ensurePreparedTarget(workspaceRoot, selector, prepared, signal);
  });
}
/** Read current producer evidence without running tasks or writing producer outputs. */
export async function probeBuilt(options: Pick<EnsureBuiltOptions, 'target' | 'cwd'>): Promise<EnsureBuiltProbeResult> {
  return withWorkspaceBinding(options, probeBuiltInWorkspace);
}

async function withWorkspaceBinding<Result>(
  options: Pick<EnsureBuiltOptions, 'target' | 'cwd'>,
  operation: (workspaceRoot: string, selector: TargetSelector) => Promise<Result>,
): Promise<Result | WorkspaceSocketRefusal> {
  const selector = parseTargetSelector(options.target);
  if (!selector) {
    throw new Error(`ensureBuilt: '${options.target}' is not a project:target[:configuration] selector`);
  }
  // Resolve before chdir so a relative cwd still means what the caller meant.
  const workspaceRoot = resolve(options.cwd);
  const callerCwd = process.cwd();
  const callerEnv = { ...process.env };
  const callerOwnsRoot = callerOwnsWorkspace(callerEnv, callerCwd, workspaceRoot);
  try {
    // Nx's hooks, runtime inputs and hasher see the provider's own workspace.
    process.chdir(workspaceRoot);
    const environment = workspaceEnvironment(callerEnv, workspaceRoot, callerOwnsRoot);
    if (!callerOwnsRoot) {
      const binding = bindWorkspaceSocketDirectory(workspaceRoot, selectorTaskId(selector), environment);
      if (binding !== undefined) {
        if (typeof binding !== 'string') {
          process.stderr.write(`ensureBuilt: ${binding.reason.workspaceRoot}: ${binding.reason.detail}\n`);
          return binding;
        }
        environment.NX_SOCKET_DIR = binding;
      }
    }
    assignEnvironment(process.env, environment);
    return await operation(workspaceRoot, selector);
  } finally {
    // Never lend this provider's cwd, Nx binding or hook-injected environment
    // to the caller or whatever it executes after this operation.
    process.chdir(callerCwd);
    assignEnvironment(process.env, callerEnv);
  }
}

/**
 * Nx's own overrides for where one workspace keeps its daemon socket, daemon
 * record, task database and cache. Each names the state of a single
 * workspace, and Nx takes it literally: a daemon spawned for another root
 * with `NX_SOCKET_DIR` inherited listens on, and on stop deletes, the socket
 * directory of the workspace that exported it; with
 * `NX_WORKSPACE_DATA_DIRECTORY` it reads and overwrites that workspace's
 * daemon record and task database; and the cache has to move with the
 * database or a hit names artifacts the run never wrote.
 */
const WORKSPACE_STATE_ENV_KEYS = [
  'NX_SOCKET_DIR',
  'NX_DAEMON_SOCKET_DIR',
  'NX_WORKSPACE_DATA_DIRECTORY',
  'NX_CACHE_DIRECTORY',
] as const;

/** A socket binding refusal is the existing failed outcome, including the owner's real exit. */
function workspaceSocketRefusal(
  workspaceRoot: string,
  taskId: string,
  detail: string,
  exitCode: number,
  signal: NodeJS.Signals | null,
): WorkspaceSocketRefusal {
  return {
    disposition: 'failed',
    reason: { kind: 'workspace-socket', taskId, workspaceRoot, detail },
    exitCode,
    signal,
  };
}

/**
 * A foreign-root call inside a managed shell asks the same packaged socket
 * owner that shell uses. The owner reads the provider's binding or derives a
 * namespace from its canonical checkout spelling under DEVENV_RUNTIME.
 * Outside a managed shell Nx keeps its normal defaults. No caller socket is reused.
 */
function bindWorkspaceSocketDirectory(
  workspaceRoot: string,
  taskId: string,
  environment: Readonly<NodeJS.ProcessEnv>,
): string | WorkspaceSocketRefusal | undefined {
  const runtime = environment.DEVENV_RUNTIME;
  if (runtime === undefined || runtime === '') return undefined;
  if (!isAbsolute(runtime))
    return workspaceSocketRefusal(
      workspaceRoot,
      taskId,
      'DEVENV_RUNTIME must name the managed shell runtime directory',
      1,
      null,
    );
  const script = join(managedAssetsRoot, 'raw/tooling/direnv/nx-socket-dir.sh');
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: sh sources a repository script that only computes and prints a path; it waits on no other process
  const result = spawnSync('/bin/sh', ['-c', '. "$1" && printf %s "$NX_SOCKET_DIR"', 'sh', script], {
    cwd: workspaceRoot,
    env: { ...environment, PWD: workspaceRoot },
    encoding: 'utf8',
  });
  if (result.error !== undefined)
    return workspaceSocketRefusal(
      workspaceRoot,
      taskId,
      `socket owner could not start: ${result.error.message}; stdout: ${result.stdout}; stderr: ${result.stderr}`,
      1,
      null,
    );
  if (result.status !== 0) {
    return workspaceSocketRefusal(
      workspaceRoot,
      taskId,
      `socket owner ended ${result.signal === null ? `with exit ${result.status}` : `by ${result.signal}`}: ${result.stderr}; stdout: ${result.stdout}`,
      result.status ?? 1,
      result.signal,
    );
  }
  const directory = result.stdout;
  if (directory === '' || !isAbsolute(directory))
    return workspaceSocketRefusal(
      workspaceRoot,
      taskId,
      `socket owner returned no absolute directory: ${directory}; stderr: ${result.stderr}`,
      1,
      null,
    );
  try {
    if (!statSync(directory).isDirectory())
      return workspaceSocketRefusal(
        workspaceRoot,
        taskId,
        `socket owner returned a non-directory: ${directory}; stderr: ${result.stderr}`,
        1,
        null,
      );
  } catch (error) {
    return workspaceSocketRefusal(
      workspaceRoot,
      taskId,
      `socket owner returned an unavailable directory ${directory}: ${error instanceof Error ? error.message : String(error)}; stderr: ${result.stderr}`,
      1,
      null,
    );
  }
  if (result.stderr !== '') process.stderr.write(result.stderr);
  return directory;
}

/**
 * The nearest directory at or above `from` holding an `nx.json`, or null.
 * The marker this wrapper roots a workspace at when `--workspace-root` is
 * not given.
 */
export function findNxWorkspaceRoot(from: string): string | null {
  let directory = from;
  for (;;) {
    if (existsSync(join(directory, 'nx.json'))) {
      return directory;
    }
    const parent = dirname(directory);
    if (parent === directory) {
      return null;
    }
    directory = parent;
  }
}

function isSameDirectory(left: string, right: string): boolean {
  try {
    return realpathSync(left) === realpathSync(right);
  } catch {
    // A path that cannot be resolved cannot be shown to be the same
    // workspace, and "not the same" is the isolating answer.
    return false;
  }
}

/**
 * Whether the environment a caller was launched with belongs to
 * `workspaceRoot`. The caller's workspace is the one its own Nx would bind:
 * `NX_WORKSPACE_ROOT_PATH` when set (relative to where it stands), else the
 * nearest `nx.json` at or above where it stands — none, when it stands in no
 * workspace.
 */
export function callerOwnsWorkspace(
  callerEnv: Readonly<NodeJS.ProcessEnv>,
  callerCwd: string,
  workspaceRoot: string,
): boolean {
  const callerRoot = callerEnv.NX_WORKSPACE_ROOT_PATH
    ? resolve(callerCwd, callerEnv.NX_WORKSPACE_ROOT_PATH)
    : findNxWorkspaceRoot(callerCwd);
  return callerRoot !== null && isSameDirectory(callerRoot, workspaceRoot);
}

/**
 * The environment every Nx this call starts runs under — the daemon client
 * loaded below and the `nx` CLI a miss spawns: the caller's, pointed at
 * `workspaceRoot`, with that workspace's state locations. A caller that was set
 * up for this same root keeps its overrides: they are the owner's cache and
 * sandbox boundary. A caller set up for another root, or for none, passes none
 * of them on, so Nx falls back to the per-root defaults. Nothing is reset or
 * bypassed: the root's own daemon and cache are used as they stand. Every one of
 * them answers from the root's installed Nx (`NX_USE_LOCAL=true`): a daemon
 * otherwise installs `nx@latest` to answer Nx Console's status, and a client
 * without the variable recomputes the daemon's graph.
 */
export function workspaceEnvironment(
  callerEnv: Readonly<NodeJS.ProcessEnv>,
  workspaceRoot: string,
  callerOwnsRoot: boolean,
): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = { ...callerEnv, NX_WORKSPACE_ROOT_PATH: workspaceRoot, NX_USE_LOCAL: 'true' };
  if (!callerOwnsRoot) {
    for (const key of WORKSPACE_STATE_ENV_KEYS) {
      delete env[key];
    }
  }
  return env;
}

/**
 * Make `target` hold exactly the variables of `env`: each one missing from
 * `env` removed, each one different set. Nx reads its configuration from
 * `process.env` in this process, so that is where an environment is put in
 * place, and where the caller's is put back.
 */
export function assignEnvironment(target: NodeJS.ProcessEnv, env: Readonly<NodeJS.ProcessEnv>): void {
  for (const key of Object.keys(target)) {
    if (env[key] === undefined) {
      delete target[key];
    }
  }
  for (const [key, value] of Object.entries(env)) {
    if (value !== undefined && target[key] !== value) {
      target[key] = value;
    }
  }
}

/**
 * An outer Nx task exports its own cache-bypass setting to the process it
 * launches. That setting describes the outer task, not the nested target:
 * inheriting it makes the inner runner refuse cache writes forever. Outside an
 * Nx task child, however, the same variables are the caller's explicit request
 * to force this target to rebuild and remain authoritative.
 */
export function withoutOuterTaskCacheBypass(env: Readonly<NodeJS.ProcessEnv>): NodeJS.ProcessEnv {
  const nested = { ...env };
  if (nested.NX_TASK_TARGET_PROJECT !== undefined || nested.NX_TASK_TARGET_TARGET !== undefined) {
    delete nested.NX_SKIP_NX_CACHE;
    delete nested.NX_DISABLE_NX_CACHE;
  }
  return nested;
}

/**
 * A caller-requested cache bypass is the only miss known before hashing.
 * Workspace changes first refresh the authoritative graph; the probe then
 * decides whether these current inputs have matching artifacts.
 */
export function missBeforeProbe(env: Readonly<NodeJS.ProcessEnv>, taskId: string): MissReason | null {
  if (env.NX_SKIP_NX_CACHE === 'true' || env.NX_DISABLE_NX_CACHE === 'true') {
    return { kind: 'cache-disabled', taskId };
  }
  return null;
}

interface ReadyWorkspaceProbe {
  readonly kind: 'ready';
  readonly nxJson: NxJsonConfiguration;
  readonly nxArgs: NxArgs;
  readonly projectGraph: ProjectGraph;
  readonly taskGraph: TaskGraph;
  readonly tasks: Task[];
  readonly requireNx: WorkspaceNxRequire;
  readonly inputBasis: CurrentGraphBasis;
}

type PreparedWorkspaceProbe =
  ReadyWorkspaceProbe | { readonly kind: 'no-daemon'; readonly reason: Extract<MissReason, { kind: 'no-daemon' }> };

/**
 * The two operations a probe is prepared for. `build` may start the workspace's Nx daemon, as `nx` itself does.
 * `read-only` only connects to a daemon already serving the workspace, and asks it for the authoritative graph:
 * starting one writes the workspace's data directory (`.nx/workspace-data/d`), and a read-only caller may not
 * write it at all — a sandboxed consumer is granted its provider read-only. A daemon that exits between that
 * connection check and the first request is the one window in which Nx's client still starts a successor.
 */
type ProbeOperation = 'build' | 'read-only';

async function prepareWorkspaceProbe(
  workspaceRoot: string,
  selector: TargetSelector,
  operation: ProbeOperation,
): Promise<PreparedWorkspaceProbe> {
  const taskId = selectorTaskId(selector);
  const noDaemon: PreparedWorkspaceProbe = { kind: 'no-daemon', reason: { kind: 'no-daemon', taskId } };
  // This explicit fallback path loads no Nx. The build operation may run the
  // checkout-local CLI; the read-only operation can only report the miss.
  if (process.env.NX_DAEMON === 'false') {
    return noDaemon;
  }
  // Runtime modules always belong to the provider's installed Nx version.
  const requireNx = createWorkspaceNxRequire(workspaceRoot);
  bindWorkspaceRoot(workspaceRoot, requireNx);
  const { daemonClient } = requireNx('nx/src/daemon/client/client');
  if (!daemonClient.enabled()) {
    return noDaemon;
  }
  if (operation === 'read-only' && !(await daemonClient.isServerAvailable())) {
    return noDaemon;
  }
  assignEnvironment(process.env, withoutOuterTaskCacheBypass(process.env));

  const { readNxJson } = requireNx('nx/src/config/nx-json');
  const { splitArgsIntoNxArgsAndOverrides } = requireNx('nx/src/utils/command-line-utils');
  const { setEnvVarsBasedOnArgs } = requireNx('nx/src/tasks-runner/run-command');
  const { createTaskGraph } = requireNx('nx/src/tasks-runner/create-task-graph');
  let nxJson = readNxJson();
  // Both operations key exactly like nx run <selector> --outputStyle=stream.
  const { nxArgs, overrides } = splitArgsIntoNxArgsAndOverrides(
    { targets: [selector.target], configuration: selector.configuration, outputStyle: 'stream' },
    'run-one',
    { printWarnings: false },
    nxJson,
  );
  const loadDotEnvFiles = process.env.NX_LOAD_DOT_ENV_FILES !== 'false';
  setEnvVarsBasedOnArgs(nxArgs, loadDotEnvFiles);

  performance.mark('ensureBuilt:graph:start');
  const inputBasis = await currentProjectGraph(workspaceRoot, nxJson, requireNx, operation === 'read-only');
  const { projectGraph } = inputBasis;
  nxJson = readNxJson();
  requireProject(projectGraph, selector.project);
  const taskGraph = createTaskGraph(
    projectGraph,
    {},
    [selector.project],
    [selector.target],
    selector.configuration,
    overrides,
    false,
  );
  const tasks = Object.values(taskGraph.tasks);
  performance.measure('ensureBuilt:graph', 'ensureBuilt:graph:start');
  return { kind: 'ready', nxJson, nxArgs, projectGraph, taskGraph, tasks, requireNx, inputBasis };
}

async function withTaskHooks<Result>(
  workspaceRoot: string,
  selector: TargetSelector,
  prepared: ReadyWorkspaceProbe,
  operation: (workspaceRoot: string, selector: TargetSelector, prepared: ReadyWorkspaceProbe) => Promise<Result>,
): Promise<Result> {
  const hooks = prepared.requireNx('nx/src/project-graph/plugins/tasks-execution-hooks');
  const runId = randomUUID();
  const startTime = Date.now();
  // Hook-injected env participates in hashing for both real operations.
  await hooks.runPreTasksExecution({
    id: runId,
    workspaceRoot,
    nxJsonConfiguration: prepared.nxJson,
    projectGraph: prepared.projectGraph,
    // This probe executes no tasks; a miss's runner owns its own hook pair.
    taskGraph: { roots: [], tasks: {}, dependencies: {}, continuousDependencies: {} },
    argv: process.argv,
  });
  const result = await operation(workspaceRoot, selector, prepared);
  // Any runner owns its own hook id; this process executed no tasks.
  await hooks.runPostTasksExecution({
    id: runId,
    taskResults: NO_TASK_RESULTS,
    workspaceRoot,
    nxJsonConfiguration: prepared.nxJson,
    argv: process.argv,
    startTime,
    endTime: Date.now(),
  });
  return result;
}

/**
 * `work`, or `withoutDaemon` when the daemon it was using stopped under this client, a lost watcher probe among
 * the causes (specs/cowshed/16_build_volumes.md, "A daemon answers from the files as they are"). Nx's own client tells
 * that rejection apart (`orWithoutDaemon`: the patched client's tag, on an error or on the plain object a daemon
 * rejects with) and turns the daemon off for this process; `work` loaded that client when it reached a daemon.
 */
async function orNoDaemon<Result>(
  workspaceRoot: string,
  work: () => Promise<Result>,
  withoutDaemon: () => Result,
): Promise<Result> {
  try {
    return await work();
  } catch (error) {
    const { daemonClient } = createWorkspaceNxRequire(workspaceRoot)('nx/src/daemon/client/client');
    return daemonClient.orWithoutDaemon(async () => {
      throw error;
    }, withoutDaemon);
  }
}

function noDaemonProbe(selector: TargetSelector): Extract<PreparedWorkspaceProbe, { kind: 'no-daemon' }> {
  return { kind: 'no-daemon', reason: { kind: 'no-daemon', taskId: selectorTaskId(selector) } };
}

async function ensureBuiltInWorkspace(workspaceRoot: string, selector: TargetSelector): Promise<EnsureBuiltResult> {
  const prepared = await orNoDaemon(
    workspaceRoot,
    () => prepareWorkspaceProbe(workspaceRoot, selector, 'build'),
    (): PreparedWorkspaceProbe => noDaemonProbe(selector),
  );
  if (prepared.kind === 'no-daemon') return runViaCli(workspaceRoot, selector, prepared.reason);
  return ensurePreparedTarget(workspaceRoot, selector, prepared);
}

function ensurePreparedTarget(
  workspaceRoot: string,
  selector: TargetSelector,
  prepared: ReadyWorkspaceProbe,
  signal?: AbortSignal,
) {
  return withTaskHooks(workspaceRoot, selector, prepared, (root, target, probe) =>
    buildPreparedTarget(root, target, probe, signal),
  );
}

async function buildPreparedTarget(
  workspaceRoot: string,
  selector: TargetSelector,
  prepared: ReadyWorkspaceProbe,
  signal?: AbortSignal,
): Promise<EnsureBuiltResult> {
  const { nxJson, nxArgs, projectGraph, taskGraph, tasks, requireNx } = prepared;
  performance.mark('ensureBuilt:probe:start');
  const reason =
    missBeforeProbe(process.env, selectorTaskId(selector)) ??
    (await orNoDaemon(
      workspaceRoot,
      () => probe(workspaceRoot, nxJson, nxArgs, projectGraph, taskGraph, tasks, requireNx),
      (): MissReason => noDaemonProbe(selector).reason,
    ));
  performance.measure('ensureBuilt:probe', 'ensureBuilt:probe:start');
  return reason === null ? HIT : runViaCli(workspaceRoot, selector, reason, signal);
}

/**
 * What `probeBuilt` answers from the producer receipt read and, when that
 * refused, any read-only daemon unavailability. A valid receipt always wins
 * without consulting a daemon or the consumer's environment.
 */
export function probeReceiptVerdict(
  workspaceRoot: string,
  taskId: string,
  receipt: ReceiptEvidence<EnsureBuiltReceipt>,
  daemonMiss: Extract<MissReason, { kind: 'no-daemon' }> | null,
): EnsureBuiltProbeResult {
  if (receipt.ok) return { disposition: 'hit', receipt: receipt.value };
  const detail =
    daemonMiss === null
      ? receipt.detail
      : `${receipt.detail}; authoritative graph unavailable: ${describeMiss(daemonMiss)}`;
  return {
    disposition: 'failed',
    reason: { kind: 'provider-proof', taskId, workspaceRoot, detail },
    exitCode: 1,
    signal: null,
  };
}

async function probeBuiltInWorkspace(workspaceRoot: string, selector: TargetSelector): Promise<EnsureBuiltProbeResult> {
  const taskId = selectorTaskId(selector);
  const receipt = readProducerReceipt(workspaceRoot, taskId);
  if (receipt.ok) return probeReceiptVerdict(workspaceRoot, taskId, receipt, null);
  // A failed publication proof asks a serving Nx daemon for the authoritative
  // generation, but never hashes against the consumer environment, starts a
  // provider runner or starts the provider's daemon.
  const prepared = await orNoDaemon(
    workspaceRoot,
    () => prepareWorkspaceProbe(workspaceRoot, selector, 'read-only'),
    (): PreparedWorkspaceProbe => noDaemonProbe(selector),
  );
  const verdict = probeReceiptVerdict(
    workspaceRoot,
    taskId,
    receipt,
    prepared.kind === 'no-daemon' ? prepared.reason : null,
  );
  if (verdict.disposition === 'failed') {
    process.stderr.write(`probeBuilt: ${workspaceRoot}: ${taskId}: ${verdict.reason.detail}\n`);
  }
  return verdict;
}

interface CurrentGraphBasis {
  readonly projectGraph: ProjectGraph;
  readonly context: NxNative.WorkspaceContext;
  readonly files: readonly NxNative.FileData[];
  readonly nodes: readonly NodeWitness[];
}

/** Inspect Nx's own task graph against a file table the caller already owns. */
function nativeInputInspector(
  workspaceRoot: string,
  nxJson: NxJsonConfiguration,
  projectGraph: ProjectGraph,
  context: NxNative.WorkspaceContext,
  requireNx: WorkspaceNxRequire,
):
  | ((
      taskGraph: TaskGraph,
      already?: Readonly<Record<string, NxNative.HashInputs>>,
    ) => Record<string, NxNative.HashInputs>)
  | null {
  const { HashPlanInspector, HashPlanner } = requireNx('nx/src/native');
  const { transformProjectGraphForRust } = requireNx('nx/src/native/transform-objects');
  const { createProjectRootMappings } = requireNx('nx/src/project-graph/utils/find-project-for-path');
  const { externalReferences } = context.getWorkspaceFiles(
    Object.fromEntries(createProjectRootMappings(projectGraph.nodes)),
  );
  if (externalReferences === undefined) return null;
  const planner = new HashPlanner(nxJson, transformProjectGraphForRust(projectGraph));
  const inspector = new HashPlanInspector(
    externalReferences.allWorkspaceFiles,
    externalReferences.projectFiles,
    workspaceRoot,
  );
  return (taskGraph, already = {}) =>
    inspector.inspectInputs(
      planner.getPlansReference(
        Object.keys(taskGraph.tasks).filter((id) => !Object.hasOwn(already, id)),
        taskGraph,
      ),
    );
}
/** Nx's native plan is the FILE selection oracle, not a second glob planner.
 * Config identities skipped by the inspector are included explicitly. A
 * runtime identity is bounded only by the owning toolchain recipe + a declared
 * pin; opaque commands and unavailable native proof categorically refuse.
 */
export function providerInputProof(
  workspaceRoot: string,
  nxJson: NxJsonConfiguration,
  projectGraph: ProjectGraph,
  taskGraph: TaskGraph,
  requireNx: WorkspaceNxRequire,
): ProviderInputProof {
  const { WorkspaceContext } = requireNx('nx/src/native');
  const { workspaceDataDirectoryForWorkspace } = requireNx('nx/src/utils/cache-directory');
  const context = new WorkspaceContext(workspaceRoot, workspaceDataDirectoryForWorkspace(workspaceRoot));
  const inspectInputs = nativeInputInspector(workspaceRoot, nxJson, projectGraph, context, requireNx);
  if (inspectInputs === null) {
    return {
      kind: 'conservative-provider-source',
      files: [],
      inputs: {},
      runtimeSource: { kind: 'opaque', detail: 'Nx supplied no native file-input proof' },
    };
  }
  const inputs = inspectInputs(taskGraph);
  const files = new Set<string>();
  const directories = new Set<string>();
  const projects = new Set<string>();
  function includeProject(name: string): void {
    if (projects.has(name)) return;
    projects.add(name);
    const node = projectGraph.nodes[name];
    if (node === undefined) return;
    directories.add(node.data.root);
    for (const file of ['project.json', 'package.json']) {
      const path = join(node.data.root, file);
      if (existsSync(join(workspaceRoot, path))) files.add(path);
    }
    for (const dependency of projectGraph.dependencies[name] ?? []) includeProject(dependency.target);
  }
  let conservative = false;
  let hasRuntime = false;
  const projectConfigs = Object.fromEntries(
    Object.entries(projectGraph.nodes).map(([name, node]) => [name, node.data]),
  );
  const { getCustomHasher } = requireNx('nx/src/tasks-runner/utils');
  for (const task of Object.values(taskGraph.tasks)) {
    const input = inputs[task.id];
    if (input === undefined || getCustomHasher(task, projectConfigs) !== null) {
      return {
        kind: 'conservative-provider-source',
        files: [...files],
        inputs,
        runtimeSource: { kind: 'opaque', detail: `No complete native FILE/runtime plan for ${task.id}` },
      };
    }
    for (const file of input.files) files.add(file);
    hasRuntime ||= input.runtime.length > 0;
    if (input.runtime.length > 0 || input.environment.length > 0) conservative = true;
    const node = projectGraph.nodes[task.target.project];
    if (node === undefined) throw new Error(`Lost project for receipt ${task.id}`);
    includeProject(node.name);
    const target = node.data.targets?.[task.target.target];
    const options = {
      ...target?.options,
      ...(task.target.configuration === undefined ? {} : target?.configurations?.[task.target.configuration]),
      ...task.overrides,
    };
    if (typeof options.cwd === 'string') {
      directories.add(options.cwd);
      directories.add(options.cwd.replaceAll('{projectRoot}', node.data.root).replaceAll('{workspaceRoot}', '.'));
    }
    for (const name of ['project.json', 'package.json']) {
      const path = join(node.data.root, name);
      if (existsSync(join(workspaceRoot, path))) files.add(path);
    }
  }
  for (const path of [
    'nx.json',
    'package.json',
    'bun.lock',
    'bun.lockb',
    'package-lock.json',
    'pnpm-lock.yaml',
    'yarn.lock',
    'tsconfig.json',
    'tsconfig.base.json',
  ]) {
    if (existsSync(join(workspaceRoot, path))) files.add(path);
  }
  // The graph witness the same probe wrote is the census's hash source: without it every proof re-read every file of
  // the Nx, plugin and TypeScript closure (about 21,000 files), minutes of reads on a loaded host.
  const witness = readGraphWitness(join(workspaceDataDirectoryForWorkspace(workspaceRoot), 'ensure-built-graph.json'));
  const installation = hasRuntime
    ? graphInstallationIdentity(
        workspaceRoot,
        nxJson,
        requireNx('nx/src/utils/package-json').readModulePackageJson,
        requireNx('nx/src/native').expandOutputs,
        graphInputContractIdentity(
          workspaceRoot,
          nxJson,
          workspaceSnapshot(
            workspaceRoot,
            new (requireNx('nx/src/native').WorkspaceContext)(
              workspaceRoot,
              workspaceDataDirectoryForWorkspace(workspaceRoot),
            ),
            undefined,
          ),
        ),
        undefined,
        witness === null ? undefined : recordedInstallationCensus(witness.installation, witness.installationUnproven),
      )
    : null;
  const runtimeSource = boundedReceiptRuntimes(inputs, [...directories], [...files], installation !== null);
  return {
    kind: conservative ? 'conservative-provider-source' : 'exact-file-inputs',
    files: [...files],
    inputs,
    runtimeSource,
  };
}
/** The id Nx gives the task `selector` names, and the one a miss runs. */
export function selectorTaskId(selector: TargetSelector): string {
  return selector.configuration === undefined
    ? `${selector.project}:${selector.target}`
    : `${selector.project}:${selector.target}:${selector.configuration}`;
}

/**
 * Nx computes `workspaceRoot` once, at module load, from
 * `NX_WORKSPACE_ROOT_PATH` or the current directory — and its daemon client is
 * a module-level singleton that reads `nx.json` from that root. So the root has
 * to be bound before the first Nx module loads, which is why this module
 * imports Nx dynamically throughout. A static import at the top of the file
 * would bind the caller's launch directory instead. `ensureBuilt` has already
 * set `NX_WORKSPACE_ROOT_PATH`; this loads Nx and checks it took.
 */
function bindWorkspaceRoot(workspaceRoot: string, requireNx: WorkspaceNxRequire): void {
  if (process.env.NX_PERF_LOGGING === 'true') {
    // Installs Nx's PerformanceObserver, which reports every `performance
    // .measure` this module and Nx itself record. Loading it unconditionally
    // would add an observer to hot paths that never want one.
    requireNx('nx/src/utils/perf-logging');
  }
  const { workspaceRoot: boundRoot } = requireNx('nx/src/utils/workspace-root');
  if (boundRoot !== workspaceRoot) {
    // One process cannot serve two workspaces: the constant and the daemon
    // client singleton are already bound. Say so rather than silently probing
    // the wrong checkout.
    throw new Error(
      `ensureBuilt: Nx is already bound to workspace root ${boundRoot}, cannot switch to ${workspaceRoot}`,
    );
  }
}

/**
 * What an awaited daemon graph generation authorizes once both workspace and
 * installation snapshots around it are known.
 *
 * `publish` means the workspace did not move across the await and the
 * installation closure is proven and unchanged, so the witness may be saved.
 * `accept-without-witness` means the workspace stayed stable, so the graph is
 * current, but an unproved or changed installation forbids saving a witness.
 * `reconcile-successor` means a workspace file changed or moved (including a
 * write/revert with equal final bytes) during the await: no witness is written
 * and the caller must reconcile the daemon's file table and await a successor.
 */
export type GraphGenerationDecision =
  | { readonly kind: 'publish'; readonly witness: GraphWitness }
  | { readonly kind: 'accept-without-witness' }
  | { readonly kind: 'reconcile-successor' };

export interface GraphGenerationInput {
  readonly workspaceRoot: string;
  readonly environment: string;
  readonly before: WorkspaceSnapshot;
  readonly after: WorkspaceSnapshot;
  readonly movedBeforeNode: string | null;
  readonly installation: string | null;
  readonly finalInstallation: string | null;
  readonly finalInstallationUnproven: readonly string[] | null;
  readonly projectGraph: ProjectGraph;
}

export function graphGenerationDecision(input: GraphGenerationInput): GraphGenerationDecision {
  // `after` re-hashed every node whose stamp does not prove it (its ctime alone moved, or `before` read it in the tick
  // it changed in), and snapshotsEqual compares those hashes.
  const stableGeneration = snapshotsEqual(input.before, input.after) && input.movedBeforeNode === null;
  if (!stableGeneration) {
    return { kind: 'reconcile-successor' };
  }
  if (
    input.installation !== null &&
    input.finalInstallationUnproven !== null &&
    input.installation === input.finalInstallation
  ) {
    return {
      kind: 'publish',
      witness: {
        version: 2,
        workspaceRoot: input.workspaceRoot,
        environment: input.environment,
        installation: input.installation,
        installationUnproven: input.finalInstallationUnproven,
        snapshot: input.after,
        projectGraph: input.projectGraph,
      },
    };
  }
  return { kind: 'accept-without-witness' };
}

/** An exact graph-input witness skips graph transfer, never task hashing.
 * Reconcile disk with the daemon BEFORE asking for a graph; publish evidence
 * only when the filesystem and plugin installation stay identical across the
 * awaited authoritative generation. No disk-cache age or existence is proof.
 */
async function currentProjectGraph(
  workspaceRoot: string,
  nxJson: NxJsonConfiguration,
  requireNx: WorkspaceNxRequire,
  forceGraphRpc: boolean,
): Promise<CurrentGraphBasis> {
  const { daemonClient } = requireNx('nx/src/daemon/client/client');
  const { WorkspaceContext, expandOutputs } = requireNx('nx/src/native');
  const { workspaceDataDirectoryForWorkspace } = requireNx('nx/src/utils/cache-directory');
  const packageResolution = requireNx('nx/src/utils/package-json');
  const data = workspaceDataDirectoryForWorkspace(workspaceRoot);
  const witnessPath = join(data, 'ensure-built-graph.json');
  const witness = readGraphWitness(witnessPath);
  const environment = createHash('sha256')
    .update(JSON.stringify(Object.entries(process.env).sort(([left], [right]) => left.localeCompare(right))))
    .digest('hex');
  performance.mark('ensureBuilt:inputs:start');
  // The daemon's file-table RPC is retained even on reuse: task hashing must
  // see writes the watcher has not delivered, independently of graph reuse.
  const daemonFiles = await daemonClient.getWorkspaceContextFileData();
  const beforeContext = new WorkspaceContext(workspaceRoot, data);
  let nodes: readonly NodeWitness[] = [];
  const observeNodes = (observed: readonly NodeWitness[]) => {
    nodes = observed;
  };
  const before = workspaceSnapshot(workspaceRoot, beforeContext, witness?.snapshot, observeNodes);
  const { created, updated, deleted } = workspaceFileChanges(daemonFiles, before.files);
  if (created.length + updated.length + deleted.length > 0) {
    await daemonClient.updateWorkspaceContext(created, updated, deleted);
  }
  performance.measure('ensureBuilt:inputs', 'ensureBuilt:inputs:start');
  // The witness's census is a hash source: a file whose proven stamp has not moved since it was read is not read again.
  const recorded =
    witness === null ? undefined : recordedInstallationCensus(witness.installation, witness.installationUnproven);
  const localInputs = graphInputContractIdentity(workspaceRoot, nxJson, before);
  const census = provenInstallationCensus(
    workspaceRoot,
    nxJson,
    packageResolution.readModulePackageJson,
    expandOutputs,
    localInputs,
    undefined,
    recorded,
  );
  const installation = census === null ? null : installationIdentityOf(census, localInputs);
  const cached = nodesUnchanged(before.nodes)
    ? reusableGraph(witness, workspaceRoot, environment, installation, before)
    : null;
  if (!forceGraphRpc && cached !== null)
    return { projectGraph: cached, context: beforeContext, files: before.files, nodes };
  const { projectGraph } = await daemonClient.getProjectGraphAndSourceMaps();
  const afterContext = new WorkspaceContext(workspaceRoot, data);
  const after = workspaceSnapshot(workspaceRoot, afterContext, before, observeNodes);
  const finalInputs = graphInputContractIdentity(workspaceRoot, nxJson, after);
  const finalCensus = provenInstallationCensus(
    workspaceRoot,
    nxJson,
    packageResolution.readModulePackageJson,
    expandOutputs,
    finalInputs,
    undefined,
    census ?? recorded,
  );
  const finalInstallation = finalCensus === null ? null : installationIdentityOf(finalCensus, finalInputs);
  const decision = graphGenerationDecision({
    workspaceRoot,
    environment,
    before,
    after,
    movedBeforeNode: movedNodes(before.nodes, () => true),
    installation,
    finalInstallation,
    finalInstallationUnproven: finalCensus?.unproven ?? null,
    projectGraph,
  });
  if (decision.kind === 'publish') {
    writeWitness(witnessPath, decision.witness);
  }
  // A write during the await cannot authorize a saved graph. Feed the final
  // snapshot to Nx and await its successor before current task hashing.
  if (decision.kind === 'reconcile-successor') {
    const currentDaemonFiles = await daemonClient.getWorkspaceContextFileData();
    const changes = workspaceFileChanges(currentDaemonFiles, after.files);
    await daemonClient.updateWorkspaceContext(changes.created, changes.updated, changes.deleted);
    return {
      projectGraph: (await daemonClient.getProjectGraphAndSourceMaps()).projectGraph,
      context: afterContext,
      nodes,
      files: after.files,
    };
  }
  return { projectGraph, context: afterContext, files: after.files, nodes };
}

/** How the files on disk differ from the daemon's file table, by workspace-relative path. */
export interface WorkspaceFileChanges {
  readonly created: string[];
  readonly updated: string[];
  readonly deleted: string[];
}

/** Compare the daemon's file table with a snapshot of the disk, both as Nx lists them: path and content hash. */
export function workspaceFileChanges(
  daemonFiles: readonly NxNative.FileData[],
  diskFiles: readonly NxNative.FileData[],
): WorkspaceFileChanges {
  const daemonHashes = new Map<string, string>();
  for (const { file, hash } of daemonFiles) {
    daemonHashes.set(file, hash);
  }
  const created: string[] = [];
  const updated: string[] = [];
  for (const { file, hash } of diskFiles) {
    const daemonHash = daemonHashes.get(file);
    if (daemonHash === undefined) {
      created.push(file);
    } else if (daemonHash !== hash) {
      updated.push(file);
    }
    daemonHashes.delete(file);
  }
  return { created, updated, deleted: [...daemonHashes.keys()] };
}

/** `null` when the target is already built; otherwise the first reason it is not. */
async function probe(
  workspaceRoot: string,
  nxJson: NxJsonConfiguration,
  nxArgs: NxArgs,
  projectGraph: ProjectGraph,
  taskGraph: TaskGraph,
  tasks: Task[],
  requireNx: WorkspaceNxRequire,
  verifyAllArtifacts = false,
): Promise<MissReason | null> {
  const { daemonClient } = requireNx('nx/src/daemon/client/client');
  const { createTaskHasher } = requireNx('nx/src/hasher/create-task-hasher');
  const { getTaskDetails, hashTasks } = requireNx('nx/src/hasher/hash-task');
  const { getTaskSpecificEnv } = requireNx('nx/src/tasks-runner/task-env');
  const { getCache } = requireNx('nx/src/tasks-runner/cache');
  const { getRunnerOptions } = requireNx('nx/src/tasks-runner/run-command');
  const { getExecutorNameForTask } = requireNx('nx/src/tasks-runner/utils');
  const { expandOutputs } = requireNx('nx/src/native');

  // `isCloudDefault: false` because these options are only read here by the
  // hasher, which looks at `selectivelyHashTsConfig`; the cloud credentials the
  // flag would add belong to the cloud runner, and the run path calls Nx's own
  // `getRunner` to obtain them.
  const runnerOptions = getRunnerOptions('default', nxJson, nxArgs, false);
  // Nx's own composition: the daemon's hasher, which continues in this process
  // if the daemon stops under NX_DAEMON_START=never.
  const hasher = createTaskHasher(projectGraph, nxJson, runnerOptions);
  performance.mark('ensureBuilt:hash:start');
  // Every task, each against its own environment — per-project and per-target
  // `.env` files and custom hashers that read env participate in the hash, so
  // one shared environment would compute keys the CLI never wrote.
  //
  // `hashTasksThatDoNotDependOnOutputsOfOtherTasks` is the wrong helper here
  // even though it is what Nx's runner warms up with: it deliberately skips
  // tasks whose inputs include another task's outputs, leaving them unhashed
  // for the orchestrator to hash once their dependencies finish. In a probe,
  // "already built" means those outputs are already final, so hashing them now
  // is both possible and exactly what the cache was keyed on. Skipping them
  // instead would make every graph that uses `dependentTasksOutputFiles` — the
  // normal shape for a multi-package build — permanently miss.
  const perTaskEnvs: Record<string, NodeJS.ProcessEnv> = {};
  for (const task of tasks) {
    perTaskEnvs[task.id] = getTaskSpecificEnv(task, projectGraph);
  }
  await hashTasks(hasher, projectGraph, taskGraph, perTaskEnvs, getTaskDetails(), tasks);
  performance.measure('ensureBuilt:hash', 'ensureBuilt:hash:start');

  const recorded = recordedTasks(tasks, (task) => getExecutorNameForTask(task, projectGraph));

  // Nx's own factory, but deliberately never `init()`ed: that is what makes
  // this a local-only, side-effect-free question. `init()` attaches the remote
  // cache — a network round-trip, and a download is precisely the work this
  // probe exists to detect — and asserts that the cache directory matches the
  // database. Neither matters here: the directory is read only to compare
  // outputs against, and an artifact missing from it is a miss.
  performance.mark('ensureBuilt:cache:start');
  const cache = getCache(runnerOptions);
  const cachedResults = await cache.getBatch(recorded.filter((task) => task.cache && task.hash));
  const cachedCodeByHash = new Map<string, number>();
  for (const [hash, result] of cachedResults) {
    cachedCodeByHash.set(hash, result.code);
  }
  const cacheMiss = firstCacheMiss(recorded, cachedCodeByHash);
  performance.measure('ensureBuilt:cache', 'ensureBuilt:cache:start');
  if (cacheMiss) {
    return cacheMiss;
  }

  // A cache record only proves the task once succeeded with these inputs. The
  // artifact this facility is about — the binary that is about to be exec'd —
  // lives in the working tree, where anything may have deleted or rewritten it
  // since. The daemon answers that cheaply from the output hashes it recorded
  // when Nx last wrote them.
  const claims = outputClaims(tasks);
  performance.mark('ensureBuilt:outputs:start');
  const verdicts = await daemonClient.outputsHashesMatchBatch(claims.map(({ outputs, hash }) => ({ outputs, hash })));
  performance.measure('ensureBuilt:outputs', 'ensureBuilt:outputs:start');
  const doubted = verifyAllArtifacts ? claims : unvouched(claims, verdicts);
  if (doubted.length === 0) {
    return null;
  }

  // Its records are lossy, though, and a lost record is not a changed output.
  // They live in memory, so a restart drops every one. They are kept per
  // collapsed directory (Nx tracks at most three paths per level), so a write
  // anywhere under `packages/` voids a task whose outputs span four projects.
  // And a write the daemon processes more than 2 s after a record erases it,
  // which a daemon busy hashing does to a restore's own writes — so each
  // restore guarantees the next one. What settles the question is what a hit
  // would restore: Nx's own local artifact for this exact hash.
  performance.mark('ensureBuilt:artifacts:start');
  // `recorded` excludes `nx:noop`, so a noop's declared outputs have no
  // artifact here and stay a miss.
  const { workspaceDataDirectoryForWorkspace } = requireNx('nx/src/utils/cache-directory');
  const verdict = compareWithArtifacts(
    workspaceRoot,
    doubted,
    cachedResults,
    expandOutputs,
    join(workspaceDataDirectoryForWorkspace(workspaceRoot), 'ensure-built-outputs.json'),
  );
  if (verdict.kind === 'stale-outputs') {
    return verdict;
  }
  // Re-arm the daemon the way Nx's runner does after restoring outputs, so the
  // next call is back on the cheap path.
  await daemonClient.recordOutputsHashBatch(doubted.map(({ outputs, hash }) => ({ outputs, hash })));
  const movedDuringRecord = firstMovedClaim(verdict.observed);
  performance.measure('ensureBuilt:artifacts', 'ensureBuilt:artifacts:start');
  return movedDuringRecord === null ? null : { kind: 'stale-outputs', taskId: movedDuringRecord };
}

/**
 * The tasks a cache record must answer for. An `nx:noop` task has no command:
 * Nx completes it without spawning anything, and normalizes a command-less
 * target that only names dependencies to one. A cache record would vouch for
 * no work — the tasks it aggregates are in this graph and answer for
 * themselves — so none is required. Demanding one made every call through an
 * uncacheable aggregate hand the whole graph to Nx, which replays each
 * dependency's cached log. Outputs a noop declares are still verified, with
 * every other task's. `executorOf` is Nx's `getExecutorNameForTask` over the
 * project graph.
 */
export function recordedTasks(tasks: readonly Task[], executorOf: (task: Task) => string): Task[] {
  return tasks.filter((task) => executorOf(task) !== 'nx:noop');
}

/** What the working tree must hold: the declared outputs of every hashed task that declares any. */
export function outputClaims(tasks: readonly Task[]): OutputClaim[] {
  const claims: OutputClaim[] = [];
  for (const task of tasks) {
    if (task.outputs.length > 0 && task.hash !== undefined) {
      claims.push({ taskId: task.id, outputs: task.outputs, hash: task.hash });
    }
  }
  return claims;
}

/**
 * Whether restoring every claim from its cache artifact would leave the
 * working tree as it is. `artifacts` maps a hash to its artifact as Nx's local
 * cache lists it (`getBatch`). A working tree that already holds every entry of
 * each artifact is what the restore would leave: `restorable`, with each node
 * compared, so a write after the comparison can still be caught. Anything else
 * — no artifact, a difference, an error while reading, a write while comparing
 * — is the first claim it happened to.
 */
export function compareWithArtifacts(
  workspaceRoot: string,
  claims: readonly OutputClaim[],
  artifacts: ReadonlyMap<string, { readonly outputsPath: string }>,
  expandOutputs: typeof NxNative.expandOutputs,
  witnessPath?: string,
): ArtifactVerdict {
  const binding = JSON.stringify(claims.map((claim) => [claim, artifacts.get(claim.hash)?.outputsPath]));
  const witness = witnessPath === undefined ? null : readArtifactWitness(witnessPath);
  if (
    witness !== null &&
    witness.version === 1 &&
    witness.workspaceRoot === workspaceRoot &&
    witness.claims === binding &&
    witness.nodes.length > 0 &&
    nodesUnchanged(witness.nodes)
  ) {
    try {
      const observed = witness.nodes.map(({ taskId, path }) => ({
        taskId,
        path,
        stats: lstatSync(path, { bigint: true }),
      }));
      // Recheck both node trees after collecting live stats. A read race
      // invalidates optional evidence and returns to the full comparison.
      if (observed.every((node, index) => nodeStamp(node.stats) === witness.nodes[index].stamp)) {
        return { kind: 'restorable', observed };
      }
    } catch (error) {
      if (!isSystemError(error)) throw error;
    }
  }
  // Read before the comparison's first stat: a node it reads in the tick it changed in is recorded unproven.
  const start = censusStart();
  const comparison: ArtifactComparison = {
    expandOutputs,
    left: Buffer.allocUnsafe(COMPARE_CHUNK_BYTES),
    right: Buffer.allocUnsafe(COMPARE_CHUNK_BYTES),
    observed: [],
    realDirectories: new Set(),
  };
  for (const claim of claims) {
    const artifact = artifacts.get(claim.hash);
    if (artifact === undefined || !outputsMatchArtifact(comparison, workspaceRoot, artifact.outputsPath, claim)) {
      return { kind: 'stale-outputs', taskId: claim.taskId };
    }
  }
  const moved = firstMovedClaim(comparison.observed);
  if (moved !== null) return { kind: 'stale-outputs', taskId: moved };
  if (witnessPath !== undefined) {
    const next: ArtifactWitness = {
      version: 1,
      workspaceRoot,
      claims: binding,
      nodes: comparison.observed.map(({ taskId, path, stats }) => ({
        taskId,
        path,
        stamp: recordedStamp(stats, start),
      })),
    };
    writeWitness(witnessPath, next);
  }
  return { kind: 'restorable', observed: comparison.observed };
}

/** What comparing the working tree with the cache artifacts found: the first stale claim, or every node compared. */
export type ArtifactVerdict =
  | { readonly kind: 'stale-outputs'; readonly taskId: string }
  | { readonly kind: 'restorable'; readonly observed: readonly ObservedNode[] };

/** A task's declared outputs, resolved to workspace-relative paths, and the hash they were cached under. */
export interface OutputClaim {
  readonly taskId: string;
  readonly outputs: string[];
  readonly hash: string;
}

/** A working-tree or cache node as compared, so a later write or replacement can be noticed. */
export interface ObservedNode {
  readonly taskId: string;
  readonly path: string;
  readonly stats: BigIntStats;
}

interface ArtifactComparison {
  readonly expandOutputs: typeof NxNative.expandOutputs;
  readonly left: Buffer;
  readonly right: Buffer;
  readonly observed: ObservedNode[];
  /** Workspace directories already proven real (not symlinks) on the way to an entry. */
  readonly realDirectories: Set<string>;
}

/** Read size for byte comparison: large enough to stream a binary quickly, small enough never to load one whole. */
const COMPARE_CHUNK_BYTES = 1 << 20;

/**
 * Whether restoring `claim` from the artifact would leave the working tree as
 * it is.
 *
 * The entries are the ones Nx's restore copies: `expandOutputs` over the
 * artifact root with the task's outputs, globs and negations included. That
 * walk is bounded by the artifact, which holds nothing but outputs, and it
 * needs no reading of the pattern here. A restore replaces each entry whole
 * and touches nothing else, so a working-tree file that matches a glob but is
 * absent from the artifact survives it and is no difference. An output path
 * Nx would refuse to restore (absolute, or climbing out with `..`), an
 * artifact holding no entry at all, and system errors while reading are all
 * misses.
 */
function outputsMatchArtifact(
  comparison: ArtifactComparison,
  workspaceRoot: string,
  artifactRoot: string,
  claim: OutputClaim,
): boolean {
  if (claim.outputs.some((output) => isAbsolute(output) || output.split('/').includes('..'))) {
    return false;
  }
  try {
    const entries = comparison.expandOutputs(artifactRoot, claim.outputs);
    return (
      entries.length > 0 &&
      entries.every(
        (entry) =>
          throughRealDirectories(comparison, claim.taskId, workspaceRoot, entry) &&
          throughRealDirectories(comparison, claim.taskId, artifactRoot, entry) &&
          sameTree(comparison, claim.taskId, join(workspaceRoot, entry), join(artifactRoot, entry)),
      )
    );
  } catch (error) {
    if (isSystemError(error)) {
      return false;
    }
    throw error;
  }
}

/**
 * Whether every directory between the workspace root and `entry` is a real
 * directory. A restore realizes a symlinked parent as a directory, so reading
 * an entry through one would compare bytes the restore does not leave there —
 * and would read the filesystem behind a link.
 */
function throughRealDirectories(comparison: ArtifactComparison, taskId: string, root: string, entry: string): boolean {
  let directory = root;
  for (const segment of ['', ...entry.split('/').slice(0, -1)]) {
    directory = join(directory, segment);
    if (comparison.realDirectories.has(directory)) continue;
    const stats = lstatSync(directory, { bigint: true, throwIfNoEntry: false });
    if (stats?.isDirectory() !== true) return false;
    comparison.observed.push({ taskId, path: directory, stats });
    comparison.realDirectories.add(directory);
  }
  return true;
}

/**
 * Whether `actual` is `expected` as a restore would recreate it: same node
 * type; a symlink by its text, never followed, because the link is what Nx
 * stores and restores; a file by permission bits and bytes; a directory by its
 * entry names and each entry in turn. Every working-tree node compared is
 * observed, so a write during the comparison can be caught afterwards.
 */
function sameTree(comparison: ArtifactComparison, taskId: string, actual: string, expected: string): boolean {
  const actualStats = lstatSync(actual, { bigint: true, throwIfNoEntry: false });
  const expectedStats = lstatSync(expected, { bigint: true, throwIfNoEntry: false });
  if (actualStats === undefined || expectedStats === undefined) {
    return false;
  }
  comparison.observed.push({ taskId, path: actual, stats: actualStats });
  comparison.observed.push({ taskId, path: expected, stats: expectedStats });
  if (expectedStats.isSymbolicLink()) {
    return actualStats.isSymbolicLink() && readlinkSync(actual) === readlinkSync(expected);
  }
  if (expectedStats.isFile()) {
    return (
      actualStats.isFile() &&
      actualStats.size === expectedStats.size &&
      (actualStats.mode & 0o7777n) === (expectedStats.mode & 0o7777n) &&
      sameBytes(comparison, actual, expected, Number(expectedStats.size))
    );
  }
  if (expectedStats.isDirectory()) {
    if (!actualStats.isDirectory()) {
      return false;
    }
    const names = readdirSync(actual).sort();
    const expectedNames = readdirSync(expected).sort();
    if (names.length !== expectedNames.length) {
      return false;
    }
    for (let index = 0; index < names.length; index += 1) {
      if (names[index] !== expectedNames[index]) {
        return false;
      }
    }
    return names.every((name) => sameTree(comparison, taskId, join(actual, name), join(expected, name)));
  }
  return false;
}

/** Byte equality of two files already known to be `size` bytes, streamed through the comparison's buffers. */
function sameBytes(comparison: ArtifactComparison, actual: string, expected: string, size: number): boolean {
  const actualFd = openSync(actual, 'r');
  try {
    const expectedFd = openSync(expected, 'r');
    try {
      for (let offset = 0; offset < size; offset += COMPARE_CHUNK_BYTES) {
        const length = Math.min(COMPARE_CHUNK_BYTES, size - offset);
        // A short read means the file changed length since it was sized.
        if (
          readSync(actualFd, comparison.left, 0, length, offset) !== length ||
          readSync(expectedFd, comparison.right, 0, length, offset) !== length ||
          comparison.left.compare(comparison.right, 0, length, 0, length) !== 0
        ) {
          return false;
        }
      }
      return true;
    } finally {
      closeSync(expectedFd);
    }
  } finally {
    closeSync(actualFd);
  }
}

/**
 * The task owning the first observed node that is no longer the node it was
 * compared as: replaced (device, inode), rewritten (size, mtime) or otherwise
 * touched (mode, ctime).
 */
export function firstMovedClaim(observed: readonly ObservedNode[]): string | null {
  for (const { taskId, path, stats } of observed) {
    let current: BigIntStats | undefined;
    try {
      current = lstatSync(path, { bigint: true, throwIfNoEntry: false });
    } catch (error) {
      if (isSystemError(error)) {
        return taskId;
      }
      throw error;
    }
    if (
      current === undefined ||
      current.dev !== stats.dev ||
      current.ino !== stats.ino ||
      current.mode !== stats.mode ||
      current.size !== stats.size ||
      current.mtimeNs !== stats.mtimeNs ||
      current.ctimeNs !== stats.ctimeNs
    ) {
      return taskId;
    }
  }
  return null;
}

/** An operating-system or native-binding failure, as opposed to a programming error. */
function isSystemError(error: unknown): boolean {
  return error instanceof Error && 'code' in error && typeof error.code === 'string';
}

/**
 * Run the target through the workspace's own `nx`, the invocation whose hashes
 * the probe reproduces, with the child's stdout on this process's stderr.
 *
 * A child, because Nx does not only write through `process.stdout`: its Rust
 * pseudo-terminal and the forked executors it starts with inherited stdio
 * write task output straight to file descriptor 1, and Node cannot point that
 * descriptor elsewhere in its own process. In a child it is simply stderr, so
 * the stdout of a wrapper that goes on to exec a binary carries nothing but
 * that binary's output (`<cli> list | jq` reads only data).
 *
 * Inheriting rather than piping is the other half. The wrapper this facility
 * replaces piped Nx's output so it could read a cache marker out of the log and
 * stay silent on a hit — a text heuristic over ANSI-coloured, format-unstable
 * output. The probe already decided this is no hit, so the output is the run's
 * own, and the child's exit status is forwarded verbatim.
 */
async function runViaCli(
  workspaceRoot: string,
  selector: TargetSelector,
  reason: MissReason,
  abort?: AbortSignal,
): Promise<EnsureBuiltResult> {
  abort?.throwIfAborted();
  const nxCli = join(workspaceRoot, 'node_modules', '.bin', 'nx');
  if (!existsSync(nxCli)) {
    throw new Error(`ensureBuilt: ${describeMiss(reason)}, and ${nxCli} does not exist`);
  }
  const child = spawn(nxCli, ['run', selectorTaskId(selector), '--outputStyle=stream'], {
    cwd: workspaceRoot,
    stdio: ['inherit', 2, 'inherit'],
  });
  // Attach exit/error before registering cancellation. Nx's native tree owner
  // reaches its detached task sessions; Node's spawn signal only kills the root.
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: the nx build of the selector this run needs, with stdio inherited, lasts as long as its work; aborting the signal retires its process tree, and the operator's interrupt or the enclosing runner's bound ends a hung one
  const exited = new Promise<ChildExit>((settle, reject) => {
    child.once('error', reject);
    child.once('exit', (code, signal) => settle({ code, signal }));
  });
  let retiring: Promise<void> | undefined;
  const cancel = () => {
    // `ChildProcess` has not emitted its terminal, so this is its owned root.
    if (child.pid === undefined || child.exitCode !== null || child.signalCode !== null) return;
    const { killProcessTreeGraceful } = createWorkspaceNxRequire(workspaceRoot)('nx/src/native');
    retiring = killProcessTreeGraceful(child.pid, 'SIGTERM');
    // The rejection is owned below, even if Nx has not exited when it lands.
    void retiring.catch(() => undefined);
  };
  abort?.addEventListener('abort', cancel, { once: true });
  if (abort?.aborted) cancel();
  try {
    const exit = await exited;
    await retiring;
    return cliExitOutcome(reason, exit, nxSignalToCode);
  } finally {
    abort?.removeEventListener('abort', cancel);
  }
}

function nxSignalToCode(signal: NodeJS.Signals | null): number {
  switch (signal) {
    case 'SIGHUP':
      return 129;
    case 'SIGINT':
      return 130;
    case 'SIGQUIT':
      return 131;
    case 'SIGTERM':
      return 143;
    default:
      return 128;
  }
}

export interface ChildExit {
  readonly code: number | null;
  readonly signal: NodeJS.Signals | null;
}

/**
 * How a child `nx`'s exit becomes a result.
 *
 * A signal is reported as a signal, not flattened into a code, so the caller
 * can re-raise it: a build stopped by Ctrl-C should leave the wrapper looking
 * killed by Ctrl-C to whatever is watching, not merely unsuccessful. The
 * numeric code comes from Nx's own `signalToCode` so it matches what `nx run`
 * would have exited with.
 */
export function cliExitOutcome(
  reason: MissReason,
  exit: ChildExit,
  signalToCode: (signal: NodeJS.Signals | null) => number,
): EnsureBuiltResult {
  if (exit.signal !== null) {
    return { disposition: 'failed', reason, exitCode: signalToCode(exit.signal), signal: exit.signal };
  }
  if (exit.code !== 0) {
    return { disposition: 'failed', reason, exitCode: exit.code ?? 1, signal: null };
  }
  return { disposition: 'built', reason };
}

function requireProject(projectGraph: ProjectGraph, project: string): ProjectGraphProjectNode {
  const node = projectGraph.nodes[project];
  if (!node) {
    throw new Error(`ensureBuilt: no project named '${project}' in this workspace`);
  }
  return node;
}
