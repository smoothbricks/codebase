// Accepted-task publication for declared gates (specs/cowshed/05_gateway.md, "Publication").
// Capture each successful Nx invocation before another overwrites run.json; publish the captured lists only after
// the entire gate passes. Ordinary shed clients remain read-only.

import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { isAbsolute, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const USAGE = 'usage: smoo-nx-publish hashes RUN_JSON SINCE_EPOCH | publish CHECKOUT HASHES_JSON\n';

/** A task hash as the gateway's cache route takes it (05_gateway.md). */
const TASK_HASH = /^[A-Za-z0-9_-]{1,128}$/;

/** Stay well below Linux's 128 KiB per-argument execve(2) limit (`MAX_ARG_STRLEN`) so large land gates never hit E2BIG. */
const MAX_BRIDGE_ARG_BYTES = 64 * 1024;

/** Split a hash list into argv-safe batches while preserving at least one batch (even for empty input). */
export function chunkHashesForArgv(
  hashes: readonly string[],
  maxBytes = MAX_BRIDGE_ARG_BYTES,
): readonly (readonly string[])[] {
  if (hashes.length === 0) return [[]];
  const chunks: string[][] = [];
  let cur: string[] = [];
  let curBytes = 2; // "[]"
  for (const hash of hashes) {
    // Each JSON element costs quotes + hash + comma (upper bound).
    const cost = hash.length + 3;
    if (cur.length > 0 && curBytes + cost > maxBytes) {
      chunks.push(cur);
      cur = [];
      curBytes = 2;
    }
    cur.push(hash);
    curBytes += cost;
  }
  if (cur.length > 0) chunks.push(cur);
  return chunks;
}

function parsePublishCounts(
  stdout: string,
): { readonly published: number; readonly existing: number; readonly skipped: number } | null {
  try {
    const parsed: unknown = JSON.parse(stdout.trim());
    if (
      isRecord(parsed) &&
      typeof parsed.published === 'number' &&
      typeof parsed.existing === 'number' &&
      typeof parsed.skipped === 'number'
    ) {
      return { published: parsed.published, existing: parsed.existing, skipped: parsed.skipped };
    }
  } catch {
    // Fall through to raw stdout passthrough.
  }
  return null;
}
// One cached producer copies the unchanged canonical cowshed scripts outside the TypeScript output tree.
const PUBLISH_ASSETS = fileURLToPath(new URL('../runtime/nx-publish/', import.meta.url));

/** A refusal says why: a malformed summary or hash list is never guessed at. */
export type HashList =
  { readonly kind: 'hashes'; readonly hashes: readonly string[] } | { readonly kind: 'refused'; readonly why: string };

const refusal = (why: string): HashList => ({ kind: 'refused', why });

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isTaskHash(value: unknown): value is string {
  return typeof value === 'string' && TASK_HASH.test(value);
}

/**
 * Why a run summary's `run` is not of the invocation that began at `since` (epoch milliseconds), or undefined when it
 * is. A summary Nx began before the gate is an earlier invocation's: its tasks are not the gate's.
 */
export function staleSummary(run: Record<string, unknown>, since: number): string | undefined {
  const started = run.startTime;
  const startedAt = typeof started === 'string' ? Date.parse(started) : Number.NaN;
  if (Number.isNaN(startedAt)) return `the run summary has no start time: ${JSON.stringify(started)}`;
  if (startedAt >= since) return undefined;
  return `the run summary is of an invocation that began at ${started}, before this gate began at ${new Date(since).toISOString()}`;
}

/**
 * The distinct hashes of the run's succeeded tasks (status 0), in run order, from a summary Nx began at or after
 * `since` (epoch milliseconds). Every task must be well formed, failed or not.
 */
export function succeededHashes(since: number, summaryJson: string): HashList {
  let summary: unknown;
  try {
    summary = JSON.parse(summaryJson);
  } catch (error) {
    return refusal(`the run summary is not JSON: ${errorMessage(error)}`);
  }
  if (!isRecord(summary) || !isRecord(summary.run) || !Array.isArray(summary.tasks)) {
    return refusal('the run summary has no run object or no tasks array');
  }
  const stale = staleSummary(summary.run, since);
  if (stale !== undefined) return refusal(stale);
  const tasks: readonly unknown[] = summary.tasks;
  const hashes = new Set<string>();
  for (const task of tasks) {
    if (!isRecord(task) || typeof task.status !== 'number') {
      return refusal(`the run summary has a task without a numeric status: ${JSON.stringify(task)}`);
    }
    if (!isTaskHash(task.hash)) {
      return refusal(`the run summary has an invalid task hash: ${JSON.stringify(task.hash)}`);
    }
    if (task.status === 0) hashes.add(task.hash);
  }
  return { kind: 'hashes', hashes: [...hashes] };
}

/** The hash list 'hashes' printed: a JSON array of distinct, well-formed task hashes. 'publish' checks it before spawning. */
export function hashList(text: string): HashList {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch (error) {
    return refusal(`the hash list is not JSON: ${errorMessage(error)}`);
  }
  if (!Array.isArray(value) || !value.every(isTaskHash)) {
    return refusal('the hash list is not a JSON array of valid task hashes');
  }
  if (new Set(value).size !== value.length) return refusal('the hash list repeats a task hash');
  return { kind: 'hashes', hashes: value };
}

/** cache_adapter.js first: it defines the cache nx_publish.js calls. Both go to 'node -' as one program. */
function bridgeProgram(): string {
  const adapter = readFileSync(join(PUBLISH_ASSETS, 'cache_adapter.js'), 'utf8');
  const publisher = readFileSync(join(PUBLISH_ASSETS, 'nx_publish.js'), 'utf8');
  return `${adapter}\n${publisher}`;
}

/** Runs the bridge as 'node - ARGS' with the program on stdin. Its stderr is ours; its stdout comes back. */
function runBridge(args: readonly string[]): Promise<{ readonly status: number; readonly stdout: string }> {
  // Read before spawning: a read that threw after the spawn would leave node waiting on a stdin that never closes.
  const program = bridgeProgram();
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: the accepted-result archive command lasts as long as its work; node close/error settles this wait, and the operator's interrupt or the enclosing cowshed job or test-runner lifecycle ends a hung one (05_gateway.md, "Deadlines", "Enforcement")
  return new Promise((resolve, reject) => {
    const child = spawn('node', ['-', ...args], { stdio: ['pipe', 'pipe', 'inherit'] });
    let stdout = '';
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', (chunk: string) => {
      stdout += chunk;
    });
    child.on('error', reject);
    child.on('close', (status, signal) => {
      if (status === null) reject(new Error(`node ended by signal ${String(signal)}`));
      else resolve({ status, stdout });
    });
    child.stdin.on('error', reject);
    child.stdin.end(program);
  });
}

function fail(why: string): number {
  process.stderr.write(`smoo-nx-publish: ${why}\n`);
  return 1;
}

async function main(argv: readonly string[]): Promise<number> {
  const [verb, first, second] = argv;
  if (verb === 'hashes' && argv.length === 3 && first !== undefined && second !== undefined) {
    const since = Number(second);
    if (!Number.isInteger(since)) return fail(`SINCE must be whole epoch seconds, not ${second}`);
    const result = succeededHashes(since * 1000, readFileSync(first, 'utf8'));
    if (result.kind === 'refused') return fail(result.why);
    process.stdout.write(`${JSON.stringify(result.hashes)}\n`);
    return 0;
  }
  if (verb === 'publish' && argv.length === 3 && first !== undefined && second !== undefined) {
    if (!isAbsolute(first)) return fail(`the checkout must be an absolute path, not ${first}`);
    const list = hashList(readFileSync(second, 'utf8'));
    if (list.kind === 'refused') return fail(list.why);
    const chunks = chunkHashesForArgv(list.hashes);
    let published = 0;
    let existing = 0;
    let skipped = 0;
    for (const chunk of chunks) {
      const bridge = await runBridge([first, JSON.stringify(chunk)]);
      if (bridge.status !== 0) {
        process.stdout.write(bridge.stdout);
        return bridge.status;
      }
      const counts = parsePublishCounts(bridge.stdout);
      if (counts === null) {
        process.stdout.write(bridge.stdout);
        return 0;
      }
      published += counts.published;
      existing += counts.existing;
      skipped += counts.skipped;
    }
    process.stdout.write(`${JSON.stringify({ published, existing, skipped })}\n`);
    return 0;
  }
  process.stderr.write(USAGE);
  return 64;
}

/** Run the packaged publisher, returning a failure status and diagnostic for operational refusals. */
export async function runNxPublish(argv: readonly string[]): Promise<number> {
  try {
    return await main(argv);
  } catch (error) {
    return fail(errorMessage(error));
  }
}
