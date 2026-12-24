import { spawn } from 'node:child_process';
import { closeSync, existsSync, openSync, writeSync } from 'node:fs';
import { readFile, rename, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import type { CheckFree } from '@smoothbricks/aspects';
import {
  cargoTargetDirectory,
  childSettled,
  type Materialization,
  missingBinaries,
  NEXTEST_BINARIES_BUILD_ARGS,
  NEXTEST_BINARIES_METADATA,
  NEXTEST_BUILD_KEY,
  readBinariesMetadata,
  readMaterialization,
} from './metadata.js';

const TARGET_BUILD_KEY = 'nextest-build.key';
const TARGET_BUILD_LOCK = 'nextest-build.lock';
const LOCK_POLL_MS = 200;

export async function materializeBinaries(command: readonly string[], cwd: string): Promise<Materialization> {
  const [program, ...args] = command;
  if (program === undefined) throw new Error('no build command to materialize the test binaries with');
  const started = performance.now();
  const child = spawn(program, args, { cwd, stdio: ['ignore', 'ignore', 'pipe'] });
  const chunks: Buffer[] = [];
  child.stderr?.on('data', (chunk: Buffer) => {
    chunks.push(chunk);
    process.stderr.write(chunk);
  });
  const { code, signal } = await childSettled(child, 'close');
  if (code !== 0) {
    throw new Error(
      `${command.join(' ')} ${code === null ? `died of ${String(signal)}` : `exited with status ${String(code)}`}`,
    );
  }
  return readMaterialization(Buffer.concat(chunks).toString('utf8'), performance.now() - started);
}

/** The outcome of ensuring a run's binaries: this build already in place, or built here first. */
export type BinariesReadiness =
  | { readonly kind: 'present'; readonly key: string; readonly count: number; readonly targetDirectory: string }
  | {
      readonly kind: 'materialized';
      readonly key: string;
      /** The build the target directory held before, null when it recorded none. */
      readonly held: string | null;
      readonly count: number;
      readonly absent: number;
      readonly targetDirectory: string;
      readonly build: Materialization;
    };

async function readKey(path: string): Promise<string | null> {
  try {
    const key = (await readFile(path, 'utf8')).trim();
    return key === '' ? null : key;
  } catch (error) {
    if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return null;
    throw error;
  }
}

/** Records that `targetDirectory` holds the build `key` names, replacing the record whole. */
export async function recordBuildKey(targetDirectory: string, key: string): Promise<void> {
  const record = join(targetDirectory, TARGET_BUILD_KEY);
  const staged = `${record}.${process.pid}`;
  await writeFile(staged, `${key}\n`);
  await rename(staged, record);
}

function alive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    // EPERM: a process exists that this one may not signal, as across sandboxes.
    return error instanceof Error && 'code' in error && error.code === 'EPERM';
  }
}

/**
 * Runs `body` holding the target directory's fixture lock, so the fixtures of one checkout's runners rebuild once
 * between them rather than each queueing a redundant pass on Cargo's own lock. A holder that died leaves a lock this
 * takes over. The lock is an economy, not a guarantee: two fixtures that both build are serialized by Cargo and record
 * the same key, so a lost race costs one extra freshness pass and nothing else.
 * A target directory that does not exist yet holds no build, and this never creates it (a managed build volume links it
 * into place): its fixtures build without the lock, and Cargo serializes them.
 */
async function withTargetLock<T>(targetDirectory: string, body: () => Promise<T>): Promise<T> {
  const lock = join(targetDirectory, TARGET_BUILD_LOCK);
  const mine = String(process.pid);
  for (;;) {
    try {
      // Synchronous by necessity: the native helper's runtime lowers no fs.promises.writeFile flag.
      const fd = openSync(lock, 'wx');
      try {
        writeSync(fd, mine);
      } finally {
        closeSync(fd);
      }
      break;
    } catch (error) {
      const code = error instanceof Error && 'code' in error ? error.code : undefined;
      if (code === 'ENOENT') return body();
      if (code !== 'EEXIST') throw error;
    }
    const holder = Number(await readKey(lock));
    if (Number.isInteger(holder) && holder > 0 && !alive(holder)) {
      await rm(lock, { force: true });
      continue;
    }
    await new Promise((resolve) => setTimeout(resolve, LOCK_POLL_MS));
  }
  try {
    return await body();
  } finally {
    if ((await readKey(lock)) === mine) await rm(lock, { force: true });
  }
}

/**
 * Ensures this checkout's target directory holds the build `keyFile` names, with every binary `metadataFile` names: a
 * read and one stat per binary when it does, else `materialize` (the runner's fixture), the same stats again, refusing
 * what is still absent, and the key recorded. A target holding another build is rebuilt even when every path exists.
 */
export async function ensureNextestBinaries(
  metadataFile: string,
  keyFile: string,
  cwd: string,
  materialize: () => Promise<Materialization>,
  targetDirectory: (cwd: string) => Promise<string> = cargoTargetDirectory,
): Promise<BinariesReadiness> {
  const [rawMetadata, key] = await Promise.all([readFile(metadataFile, 'utf8'), readKey(keyFile)]);
  const metadata = readBinariesMetadata(rawMetadata);
  if (key === null) throw new Error(`${keyFile} names no build: run the test build, whose task writes it`);
  const target = await targetDirectory(cwd);
  const count = metadata.binaries.length;
  const targetKeyPath = join(target, TARGET_BUILD_KEY);
  const targetLockPath = join(target, TARGET_BUILD_LOCK);

  // Lock-free warm fast path: recordBuildKey atomically renames TARGET_BUILD_KEY only after
  // every binary is materialized and verified, so when TARGET_BUILD_KEY matches `key`, no lock
  // is active, and all binaries exist, parallel shards avoid serializing on openSync('wx') / 200ms sleeps.
  if (!existsSync(targetLockPath)) {
    const preHeld = await readKey(targetKeyPath);
    if (preHeld === key && !existsSync(targetLockPath)) {
      const preAbsent = await missingBinaries(metadata, target);
      if (preAbsent.length === 0 && !existsSync(targetLockPath)) {
        return { kind: 'present', key, count, targetDirectory: target };
      }
    }
  }

  return withTargetLock(target, async () => {
    const [held, absent] = await Promise.all([readKey(targetKeyPath), missingBinaries(metadata, target)]);
    if (held === key && absent.length === 0) return { kind: 'present', key, count, targetDirectory: target };
    const build = await materialize();
    const still = await missingBinaries(metadata, target);
    if (still.length > 0) {
      throw new Error(
        `${still.length} test binaries are still absent from ${target} after building them, first ${still[0]?.relativePath}: ` +
          `the build does not produce what ${metadataFile} names`,
      );
    }
    await recordBuildKey(target, key);
    return { kind: 'materialized', key, held, count, absent: absent.length, targetDirectory: target, build };
  });
}

/**
 * What a fixture says about one ensure, apart from the run's own output: how long it took and, when it built, what
 * mbx served, loudly when mbx had to compile.
 */
/** @checkfree */
export function describeReadiness(readiness: BinariesReadiness, elapsedMs: number): CheckFree<string[]> {
  const took = `${(elapsedMs / 1000).toFixed(1)}s`;
  if (readiness.kind === 'present') {
    return [
      `build ${readiness.key}: ${readiness.count} test binaries present in ${readiness.targetDirectory}; checked in ${took}`,
    ];
  }
  const { build } = readiness;
  const why =
    readiness.held === readiness.key
      ? `${readiness.absent} of its ${readiness.count} test binaries were absent`
      : `the target held ${readiness.held === null ? 'no recorded build' : `build ${readiness.held}`}`;
  const lines = [
    `build ${readiness.key}: ${why} in ${readiness.targetDirectory}; built it in ${took} (${build.mbx ?? 'no mbx summary'})`,
  ];
  if (build.misses > 0) {
    lines.push(
      `CACHE MISS: mbx compiled ${build.misses} units building the test binaries; the crates cargo built: ${build.crates.join(
        ', ',
      )}`,
    );
  }
  return lines;
}

/**
 * For a script that runs the workspace's test binaries itself, what a runner's fixture does for a runner: ensures
 * this checkout holds the test build, building it with the test build's command under `toolConfigFile` (nextest's
 * `--tool-config-file` value) when it does not, and returns the target directory a run remaps the build's onto.
 */
export async function ensureInPlace(cwd: string, toolConfigFile: string, say: (line: string) => void): Promise<string> {
  const started = performance.now();
  const readiness = await ensureNextestBinaries(
    join(cwd, NEXTEST_BINARIES_METADATA),
    join(cwd, NEXTEST_BUILD_KEY),
    cwd,
    () => {
      const args: string[] = ['cargo', '--frozen'];
      for (const flag of NEXTEST_BINARIES_BUILD_ARGS) args.push(flag);
      args.push('--tool-config-file', toolConfigFile);
      return materializeBinaries(args, cwd);
    },
  );
  for (const line of describeReadiness(readiness, performance.now() - started)) say(line);
  return readiness.targetDirectory;
}
