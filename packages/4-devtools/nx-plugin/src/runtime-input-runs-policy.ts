import { spawn, spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { availableParallelism } from 'node:os';
import { join, relative } from 'node:path';
import type { NxJsonConfiguration } from 'nx/src/config/nx-json.js';
import type { ProjectGraph, TargetConfiguration } from 'nx/src/devkit-exports.js';
import { expandNamedInput, getInputs, getNamedInputs } from 'nx/src/hasher/task-hasher.js';
import { createTaskGraph } from 'nx/src/tasks-runner/create-task-graph.js';
import { isRecord } from './type-guards.js';

/** Default per-runtime-input timeout so a hung runtime input cannot hang a gate unnamed. */
export const RUNTIME_INPUT_RUN_TIMEOUT_MS = 60_000;

export interface DeclaredRuntimeInputUse {
  readonly command: string;
  readonly tasks: readonly string[];
  readonly namedInputs: readonly string[];
}

export interface RuntimeInputExecution {
  readonly status: number | null;
  readonly signal: NodeJS.Signals | null;
  readonly timedOut: boolean;
  readonly ms: number;
  readonly stdout: Uint8Array;
  readonly stderr: Uint8Array;
}

export interface SkippedRuntimeInput {
  readonly command: string;
  readonly reasons: readonly string[];
}

export type SkipTargetPredicate = (
  project: string,
  targetName: string,
  target: TargetConfiguration,
) => string | undefined;

/** Default predicate: skips targets declaring `metadata.ungated` (string or `{ kind: string }`). */
export function defaultSkipUngatedTarget(
  _project: string,
  _targetName: string,
  target: TargetConfiguration,
): string | undefined {
  const metadata = target.metadata;
  if (!isRecord(metadata) || metadata.ungated === undefined) return undefined;
  if (typeof metadata.ungated === 'string') return metadata.ungated;
  if (isRecord(metadata.ungated) && typeof metadata.ungated.kind === 'string') return metadata.ungated.kind;
  return 'ungated';
}

/**
 * Collect every distinct runtime input declared across `graph` and `nxJson`, grouped by declaring tasks and named
 * inputs. Commands declared solely by targets for which `skipTarget` returns a reason are reported under `skipped`.
 */
export function collectDeclaredRuntimeInputs(
  graph: ProjectGraph,
  nxJson: NxJsonConfiguration,
  skipTarget: SkipTargetPredicate = defaultSkipUngatedTarget,
): { readonly inputs: DeclaredRuntimeInputUse[]; readonly skipped: SkippedRuntimeInput[] } {
  const declared = new Map<
    string,
    { readonly tasks: Set<string>; readonly namedInputs: Set<string>; readonly skipped: Set<string> }
  >();
  const of = (command: string) => {
    const found = declared.get(command);
    if (found !== undefined) return found;
    const made = { tasks: new Set<string>(), namedInputs: new Set<string>(), skipped: new Set<string>() };
    declared.set(command, made);
    return made;
  };
  const nodes = Object.values(graph.nodes);
  const targets = [...new Set(nodes.flatMap((node) => Object.keys(node.data.targets ?? {})))];
  const tasks = createTaskGraph(graph, {}, Object.keys(graph.nodes), targets, undefined, {}).tasks;
  for (const task of Object.values(tasks)) {
    const targetConfig = graph.nodes[task.target.project]?.data.targets?.[task.target.target];
    const skipReason =
      targetConfig === undefined ? undefined : skipTarget(task.target.project, task.target.target, targetConfig);
    for (const input of getInputs(task, graph, nxJson).selfInputs) {
      if (!('runtime' in input && typeof input.runtime === 'string')) continue;
      if (skipReason !== undefined) of(input.runtime).skipped.add(`${task.id} (${skipReason})`);
      else of(input.runtime).tasks.add(task.id);
    }
  }
  for (const node of nodes) {
    const named = getNamedInputs(nxJson, node);
    for (const name of Object.keys(named)) {
      for (const input of expandNamedInput(name, named)) {
        if ('runtime' in input && typeof input.runtime === 'string') {
          of(input.runtime).namedInputs.add(`${node.name}:${name}`);
        }
      }
    }
  }
  const inputs: DeclaredRuntimeInputUse[] = [];
  const skipped: SkippedRuntimeInput[] = [];
  for (const command of [...declared.keys()].sort()) {
    const by = declared.get(command);
    if (by === undefined) continue;
    if (by.tasks.size === 0 && by.namedInputs.size === 0) {
      skipped.push({ command, reasons: [...by.skipped].sort() });
    } else {
      inputs.push({ command, tasks: [...by.tasks].sort(), namedInputs: [...by.namedInputs].sort() });
    }
  }
  return { inputs, skipped };
}

/** SIGKILL the detached process group led by `pid`. */
export function killProcessGroup(pid: number): 'killed' | 'gone' {
  try {
    process.kill(-pid, 'SIGKILL');
    return 'killed';
  } catch (error) {
    if (error instanceof Error && 'code' in error && (error.code === 'ESRCH' || error.code === 'EPERM')) return 'gone';
    throw error;
  }
}

/** Run `command` under `sh -c` in `cwd` with `env`, killing its detached process group if it outlives `timeoutMs`. */
export function runRuntimeInput(
  command: string,
  env: Readonly<Record<string, string>>,
  cwd: string,
  timeoutMs: number,
): Promise<RuntimeInputExecution> {
  const began = performance.now();
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: settled by the timeoutMs timer armed inside it, which kills the detached process group and destroys stdio on timeout
  return new Promise((done, fail) => {
    const child = spawn('sh', ['-c', command], { cwd, env, detached: true, stdio: ['ignore', 'pipe', 'pipe'] });
    const stdout: Buffer[] = [];
    const stderr: Buffer[] = [];
    child.stdout.on('data', (chunk: Buffer) => stdout.push(chunk));
    child.stderr.on('data', (chunk: Buffer) => stderr.push(chunk));
    let timedOut = false;
    let grace: ReturnType<typeof setTimeout> | undefined;
    const timer = setTimeout(() => {
      if (child.pid === undefined || killProcessGroup(child.pid) === 'killed') {
        timedOut = true;
        return;
      }
      grace = setTimeout(() => {
        timedOut = true;
        child.stdout.destroy();
        child.stderr.destroy();
      }, timeoutMs);
    }, timeoutMs);
    child.on('error', (error) => {
      clearTimeout(timer);
      fail(error);
    });
    child.on('close', (status, signal) => {
      clearTimeout(timer);
      clearTimeout(grace);
      done({
        status,
        signal,
        timedOut,
        ms: Math.round(performance.now() - began),
        stdout: Buffer.concat(stdout),
        stderr: Buffer.concat(stderr),
      });
    });
  });
}

const utf8 = new TextDecoder('utf-8', { fatal: true });

function decodesUtf8(bytes: Uint8Array): boolean {
  try {
    utf8.decode(bytes);
    return true;
  } catch (error) {
    if (error instanceof TypeError) return false;
    throw error;
  }
}

function failureSummary(ran: RuntimeInputExecution, timeoutMs: number): string | undefined {
  if (ran.timedOut) return `did not finish within ${timeoutMs / 1000} s`;
  if (ran.signal !== null) return `was ended by ${ran.signal}`;
  if (ran.status !== 0) return `exited ${ran.status}`;
  if (!decodesUtf8(ran.stdout)) return 'printed stdout that is not UTF-8, which Nx refuses to hash';
  if (!decodesUtf8(ran.stderr)) return 'printed stderr that is not UTF-8, which Nx refuses to hash';
  return undefined;
}

/** Format a refusal for a failed runtime input execution, or undefined when it passes. */
export function runtimeInputRunRefusal(
  input: DeclaredRuntimeInputUse,
  ran: RuntimeInputExecution,
  timeoutMs: number,
): string | undefined {
  const failed = failureSummary(ran, timeoutMs);
  if (failed === undefined) return undefined;
  const stderr = new TextDecoder().decode(ran.stderr).trimEnd();
  const named =
    input.namedInputs.length === 0
      ? ''
      : `; and by named inputs ${input.namedInputs.join(', ')}, which every task reading them through ^ is keyed on`;
  return (
    `\`${input.command}\` ${failed} where the Nx daemon runs it, so task hashing fails; declared by ` +
    `${input.tasks.length} tasks: ${input.tasks.join(', ')}${named}\n` +
    `  stderr: ${stderr === '' ? '(empty)' : stderr.replaceAll('\n', '\n  ')}`
  );
}

export interface RuntimeInputRunsPayload {
  readonly env: Readonly<Record<string, string>>;
  readonly inputs: readonly DeclaredRuntimeInputUse[];
  readonly timeoutMs: number;
}

function isStringList(value: unknown): value is string[] {
  return Array.isArray(value) && value.every((item) => typeof item === 'string');
}

export function parseRuntimeInputRunsPayload(text: string): RuntimeInputRunsPayload {
  const value: unknown = JSON.parse(text);
  const malformed = (why: string) => new Error(`RUNTIME-INPUT-RUN: payload ${why}`);
  if (!isRecord(value)) throw malformed('is not an object');
  if (!('env' in value && 'inputs' in value && 'timeoutMs' in value)) {
    throw malformed('lacks env, inputs or timeoutMs');
  }
  const { env, inputs, timeoutMs } = value;
  if (!isRecord(env)) throw malformed('env is not an object');
  const variables: Record<string, string> = {};
  for (const [name, setting] of Object.entries(env)) {
    if (typeof setting !== 'string') throw malformed(`env ${name} is not a string`);
    variables[name] = setting;
  }
  if (!Array.isArray(inputs)) throw malformed('inputs is not an array');
  const declared = inputs.map((input: unknown): DeclaredRuntimeInputUse => {
    if (
      !isRecord(input) ||
      typeof input.command !== 'string' ||
      !isStringList(input.tasks) ||
      !isStringList(input.namedInputs)
    ) {
      throw malformed('holds an input without string command, tasks, and namedInputs');
    }
    return { command: input.command, tasks: input.tasks, namedInputs: input.namedInputs };
  });
  if (typeof timeoutMs !== 'number' || !(timeoutMs > 0)) throw malformed('timeoutMs is not a positive number');
  return { env: variables, inputs: declared, timeoutMs };
}

export async function runAllRuntimeInputs(
  payload: RuntimeInputRunsPayload,
  cwd: string,
): Promise<{ readonly input: DeclaredRuntimeInputUse; readonly ran: RuntimeInputExecution }[]> {
  const queue = payload.inputs.values();
  const ran = new Map<DeclaredRuntimeInputUse, RuntimeInputExecution>();
  const worker = async () => {
    for (const input of queue)
      ran.set(input, await runRuntimeInput(input.command, payload.env, cwd, payload.timeoutMs));
  };
  await Promise.all(Array.from({ length: Math.min(availableParallelism(), payload.inputs.length) }, worker));
  return payload.inputs.flatMap((input) => {
    const result = ran.get(input);
    return result === undefined ? [] : [{ input, ran: result }];
  });
}

export interface SandboxedClientOptions {
  readonly root: string;
  readonly workspace: string;
  readonly binPath: string;
  readonly jobClass?: string;
  readonly scratchDir?: string;
  readonly timeoutMs?: number;
  readonly skipTarget?: SkipTargetPredicate;
}

/** Client half: collects graph runtime inputs and delegates execution to a cowshed sandboxed job. */
export async function runRuntimeInputsInCowshed(options: SandboxedClientOptions): Promise<number> {
  const { readNxJson } = await import('nx/src/config/nx-json.js');
  const { getDaemonEnv } = await import('nx/src/daemon/client/daemon-environment.js');
  const { createProjectGraphAsync } = await import('nx/src/project-graph/project-graph.js');
  const graph = await createProjectGraphAsync({ exitOnError: false });
  const { inputs, skipped } = collectDeclaredRuntimeInputs(graph, readNxJson(options.root), options.skipTarget);
  const env: Record<string, string> = {};
  for (const [name, setting] of Object.entries({ ...getDaemonEnv(), ...process.env })) {
    if (setting !== undefined) env[name] = setting;
  }
  const payload: RuntimeInputRunsPayload = {
    env,
    inputs,
    timeoutMs: options.timeoutMs ?? RUNTIME_INPUT_RUN_TIMEOUT_MS,
  };
  for (const { command, reasons } of skipped) {
    process.stderr.write(`RUNTIME-INPUT-RUN: skipped \`${command}\`: ${reasons.join(', ')}\n`);
  }
  const scratchBase = join(options.root, options.scratchDir ?? 'tmp');
  mkdirSync(scratchBase, { recursive: true });
  const scratch = mkdtempSync(join(scratchBase, 'runtime-input-runs-'));
  try {
    const file = join(scratch, 'payload.json');
    writeFileSync(file, JSON.stringify(payload));
    // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: cowshed exec runs the bounded sandboxed worker whose inputs each enforce timeoutMs
    const job = spawnSync(
      'cowshed',
      [
        'exec',
        options.workspace,
        '--class',
        options.jobClass ?? 'gate',
        '--stdin-file',
        relative(options.root, file),
        '--',
        process.execPath,
        options.binPath,
        '--sandboxed',
      ],
      { cwd: options.root, stdio: ['ignore', 'inherit', 'inherit'] },
    );
    return job.status ?? 1;
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
}
