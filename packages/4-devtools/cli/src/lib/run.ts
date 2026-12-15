import { spawn } from 'node:child_process';
import { accessSync, constants, existsSync, readFileSync, statSync } from 'node:fs';
import { delimiter, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { $ } from 'bun';

export async function run(
  command: string,
  args: string[],
  cwd: string,
  env?: Record<string, string>,
  unsetEnv?: readonly string[],
): Promise<void> {
  const status = await runStatus(command, args, cwd, false, env, unsetEnv);
  if (status !== 0) {
    throw new Error(`${command} ${args.join(' ')} failed with exit code ${status}`);
  }
}

export async function runStatus(
  command: string,
  args: string[],
  cwd: string,
  quiet = false,
  env?: Record<string, string>,
  unsetEnv?: readonly string[],
): Promise<number> {
  const effectiveEnv = mergeEnv(env, unsetEnv);
  const invocation = resolveCommandInvocation(cwd, command, args, effectiveEnv);
  let shell = $`${invocation.command} ${invocation.args}`.cwd(cwd).nothrow();
  if (env || unsetEnv) {
    shell = shell.env(effectiveEnv);
  }
  const result = quiet ? await shell.quiet() : await shell;
  return result.exitCode;
}

export async function runInteractiveStatus(
  command: string,
  args: string[],
  cwd: string,
  env?: Record<string, string>,
  unsetEnv?: readonly string[],
): Promise<number> {
  const effectiveEnv = mergeEnv(env, unsetEnv);
  const invocation = resolveCommandInvocation(cwd, command, args, effectiveEnv);
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a command the operator's terminal runs (a build, a push, a publish) with its stdio inherited lasts as long as its work; the operator's interrupt or the enclosing runner's bound ends a hung one
  return new Promise((resolve, reject) => {
    const child = spawn(invocation.command, invocation.args, {
      cwd,
      env: effectiveEnv,
      stdio: 'inherit',
    });
    child.on('error', reject);
    child.on('close', (code, signal) => {
      if (signal) {
        reject(new Error(`${command} ${args.join(' ')} terminated by signal ${signal}`));
        return;
      }
      resolve(code ?? 1);
    });
  });
}

/**
 * `runInteractiveStatus` that also keeps what the command wrote to stderr, for
 * diagnosing its failure from its own words. stdin and stdout stay the
 * terminal's, so a command that prompts only on a TTY (npm's OTP and web-auth
 * challenges check stdin and stdout) still prompts; stderr is forwarded live.
 */
export async function runInteractiveCapturingStderr(
  command: string,
  args: string[],
  cwd: string,
  env?: Record<string, string>,
  unsetEnv?: readonly string[],
): Promise<{ exitCode: number; stderr: string }> {
  const effectiveEnv = mergeEnv(env, unsetEnv);
  const invocation = resolveCommandInvocation(cwd, command, args, effectiveEnv);
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a command the operator's terminal runs (a build, a push, a publish) with its stdin and stdout inherited lasts as long as its work; the operator's interrupt or the enclosing runner's bound ends a hung one
  const { promise, resolve, reject } = Promise.withResolvers<{ exitCode: number; stderr: string }>();
  const child = spawn(invocation.command, invocation.args, {
    cwd,
    env: effectiveEnv,
    stdio: ['inherit', 'inherit', 'pipe'],
  });
  const stderr: Buffer[] = [];
  child.stderr.on('data', (chunk: Buffer) => {
    stderr.push(chunk);
    process.stderr.write(chunk);
  });
  child.on('error', reject);
  child.on('close', (code, signal) => {
    if (signal) {
      reject(new Error(`${command} ${args.join(' ')} terminated by signal ${signal}`));
      return;
    }
    resolve({ exitCode: code ?? 1, stderr: Buffer.concat(stderr).toString('utf8') });
  });
  return promise;
}

export async function runResult(
  command: string,
  args: string[],
  cwd: string,
  env?: Record<string, string>,
  unsetEnv?: readonly string[],
): Promise<{ exitCode: number; stdout: string; stderr: string }> {
  const effectiveEnv = mergeEnv(env, unsetEnv);
  const invocation = resolveCommandInvocation(cwd, command, args, effectiveEnv);
  let shell = $`${invocation.command} ${invocation.args}`.cwd(cwd).nothrow().quiet();
  if (env || unsetEnv) {
    shell = shell.env(effectiveEnv);
  }
  const result = await shell;
  return {
    exitCode: result.exitCode,
    stdout: decode(result.stdout),
    stderr: decode(result.stderr),
  };
}

// Captured output MUST survive failure. A non-zero exit whose diagnostics were
// swallowed is unactionable in CI, and Bun's raw `$` is the trap: without
// `.nothrow()` it throws a ShellError whose entire message is "Failed with exit
// code 1" and whose captured stdout/stderr die with it. Anything that needs a
// command's output goes through here instead of a bare `.quiet()`/`.text()`
// template, so the diagnostics reach the log before the error does.
export async function runText(
  command: string,
  args: string[],
  cwd: string,
  env?: Record<string, string>,
  unsetEnv?: readonly string[],
): Promise<string> {
  const result = await runResult(command, args, cwd, env, unsetEnv);
  if (result.exitCode !== 0) {
    printCommandOutput(result.stdout, result.stderr);
    throw new Error(`${command} ${args.join(' ')} failed with exit code ${result.exitCode}`);
  }
  return result.stdout;
}

export function printCommandOutput(stdout: string, stderr: string): void {
  if (stdout.length > 0) {
    console.log(trimTrailingNewline(stdout));
  }
  if (stderr.length > 0) {
    console.error(trimTrailingNewline(stderr));
  }
}

/**
 * This process's environment with `env` overlaid and `unsetEnv` withheld: the one overlay every child the CLI
 * spawns is given. An overlay alone cannot unset a variable this process inherited, so withheld names are
 * deleted after the overlay. The result is a fresh object; `process.env` is never mutated.
 */
export function mergeEnv(env?: Record<string, string>, unsetEnv?: readonly string[]): Record<string, string> {
  const merged: Record<string, string> = {};
  for (const [key, value] of Object.entries(process.env)) {
    if (value !== undefined) {
      merged[key] = value;
    }
  }
  if (env) {
    Object.assign(merged, env);
  }
  if (unsetEnv) {
    for (const name of unsetEnv) {
      delete merged[name];
    }
  }
  return merged;
}

function isExecutableFile(candidate: string): boolean {
  try {
    if (!statSync(candidate).isFile()) {
      return false;
    }
    accessSync(candidate, constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

function sameDirectory(left: string, right: string): boolean {
  if (resolve(left) === resolve(right)) {
    return true;
  }
  try {
    const a = statSync(left);
    const b = statSync(right);
    return a.dev === b.dev && a.ino === b.ino;
  } catch {
    return false;
  }
}

function hasExternalTaskRunner(root: string, env: Readonly<Record<string, string | undefined>>): boolean {
  if (env.SMOO_TASK_RUNNER === 'external') {
    return true;
  }
  const manifestPath = join(root, 'package.json');
  if (!existsSync(manifestPath)) {
    return false;
  }
  try {
    const raw = readFileSync(manifestPath, 'utf8');
    const parsed: unknown = JSON.parse(raw);
    if (parsed !== null && parsed !== undefined) {
      const smoo: unknown = Reflect.get(parsed, 'smoo');
      if (smoo !== null && smoo !== undefined) {
        return Reflect.get(smoo, 'taskRunner') === 'external';
      }
    }
  } catch {
    return false;
  }
  return false;
}

export function resolveCommandInvocation(
  root: string,
  command: string,
  args: string[],
  env: Readonly<Record<string, string | undefined>> = process.env,
): { command: string; args: string[] } {
  if (command.includes('/') || command.includes('\\')) {
    return { command, args };
  }
  const localBin = join(root, 'node_modules', '.bin');
  const localCommand = join(localBin, command);
  // Inside `smoo release`, `SMOO_STOCK_NX=1` forces stock `node_modules/.bin/nx`
  // so release versioning APIs bypass any external task-runner shim on PATH.
  if (command === 'nx' && env.SMOO_STOCK_NX === '1' && existsSync(localCommand)) {
    return { command: localCommand, args };
  }
  const repoToolingCommand = join(root, 'tooling', command);
  if (isExecutableFile(repoToolingCommand)) {
    return { command: repoToolingCommand, args };
  }
  const runnerToolBin = env.RUNNER_TOOL_BIN;
  if (runnerToolBin) {
    const runnerCommand = join(runnerToolBin, command);
    if (isExecutableFile(runnerCommand)) {
      return { command: runnerCommand, args };
    }
  }
  const pathEntries = (env.PATH ?? '').split(delimiter).filter((entry) => entry.length > 0);
  const localBinIndex = pathEntries.findIndex((entry) => sameDirectory(entry, localBin));
  if (localBinIndex > 0) {
    for (const entry of pathEntries.slice(0, localBinIndex)) {
      const candidate = join(entry, command);
      if (isExecutableFile(candidate)) {
        return { command: candidate, args };
      }
    }
  } else if (command === 'nx' && hasExternalTaskRunner(root, env)) {
    // External task runners (`smoo.taskRunner = "external"`) resolve PATH-first even
    // when `node_modules/.bin` is absent from PATH.
    for (const entry of pathEntries) {
      const candidate = join(entry, command);
      if (isExecutableFile(candidate)) {
        return { command: candidate, args };
      }
    }
  }
  if (existsSync(localCommand)) {
    return { command: localCommand, args };
  }
  const bundledCommand = resolveBundledCommand(command);
  if (bundledCommand) {
    return { command: 'bun', args: [bundledCommand, ...args] };
  }
  return { command, args };
}

function resolveBundledCommand(command: string): string | null {
  try {
    if (command === 'sherif') {
      return fileURLToPath(import.meta.resolve('sherif'));
    }
  } catch {
    return null;
  }
  return null;
}

export async function findRepoRoot(): Promise<string> {
  const result = await $`git rev-parse --show-toplevel`.cwd(process.cwd()).quiet().nothrow();
  if (result.exitCode === 0) {
    return decode(result.stdout).trim();
  }
  return process.cwd();
}

export function decode(bytes: Uint8Array): string {
  return new TextDecoder().decode(bytes);
}

function trimTrailingNewline(value: string): string {
  return value.endsWith('\n') ? value.slice(0, -1) : value;
}

/**
 * An expected CLI failure whose diagnostic details have already been rendered for the operator.
 * `reportFatal` prints only its message — never an internal JS stack trace.
 */
export class CliDiagnosticError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'CliDiagnosticError';
  }
}
