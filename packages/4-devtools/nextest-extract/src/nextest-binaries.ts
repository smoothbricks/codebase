import { type ChildProcess, spawn } from 'node:child_process';
import { closeSync, existsSync, openSync, writeSync } from 'node:fs';
import { access, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { isAbsolute, join, relative } from 'node:path';
import { stripVTControlCharacters } from 'node:util';
import type { Acyclic, CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';

/**
 * The workspace's test binaries, run in place (nx-plugin README, "cargo-test-build"). The `cargo-test-build` target
 * compiles them with `cargo nextest list --list-type binaries-only --message-format json` (an mbx-cached build) and
 * keeps nextest's reuse-build metadata and its own task hash as its declared outputs, relative to the Cargo workspace
 * root. Every runner executes `cargo nextest run --binaries-metadata … --cargo-metadata …` against the binaries the
 * build left in the Cargo target directory: no archive, no extraction and no copy, which an archive only needs when
 * the binaries are built on one platform and run on another (the cross lanes).
 */
export const NEXTEST_BINARIES_METADATA = '.cache/nextest/binaries-metadata.json';
export const NEXTEST_CARGO_METADATA = '.cache/nextest/cargo-metadata.json';
/**
 * The build's key: the hash of the `cargo-test-build` task that wrote the metadata beside it. A binary's path is cargo's
 * `-C metadata` hash, which ignores source content, so the metadata of an edited tree names the paths an older build
 * left: the key, not the paths, says which build a target directory holds.
 */
export const NEXTEST_BUILD_KEY = '.cache/nextest/build.key';

/** Where a target directory records the key of the build it holds, and the lock its fixtures check it under. */
const TARGET_BUILD_KEY = 'nextest-build.key';
const TARGET_BUILD_LOCK = 'nextest-build.lock';
const LOCK_POLL_MS = 200;

/**
 * The arguments after `cargo --frozen` of the build of the workspace's test binaries, without its tool config: the
 * `cargo-test-build` target's command, every runner's fixture, and every script that runs the binaries itself build
 * the same units, so what a fixture materializes is what the metadata names.
 */
export const NEXTEST_BINARIES_BUILD_ARGS = [
  'nextest',
  'list',
  '--workspace',
  '--list-type',
  'binaries-only',
  '--message-format',
  'json',
  '--user-config-file',
  'none',
] as const;

/**
 * A file the binaries metadata names, by its path relative to the build's target directory: a test binary, or a
 * non-test binary (bin-exe, cdylib) a test runs or loads.
 */
export interface TestBinary extends Acyclic {
  readonly id: string;
  readonly relativePath: string;
}

export interface BinariesMetadata extends Acyclic {
  /** The target directory of the checkout that ran the build, which a run in another checkout remaps from. */
  readonly targetDirectory: string;
  readonly binaries: readonly TestBinary[];
}

function field(value: unknown, key: string): unknown {
  return typeof value === 'object' && value !== null ? Reflect.get(value, key) : undefined;
}

function isCleanSubpath(rel: string): boolean {
  const c0 = rel.charCodeAt(0);
  if (c0 === 47 || c0 === 46) return false;
  return !rel.includes('/.') && !rel.includes('//');
}

function within(targetDirectory: string, targetPrefix: string, id: string, path: string): TestBinary {
  if (path.charCodeAt(0) !== 47) {
    if (path.length > 0 && path.charCodeAt(0) !== 46 && !isAbsolute(path)) {
      return { id, relativePath: path };
    }
  } else if (path.startsWith(targetPrefix)) {
    const fastRel = path.slice(targetPrefix.length);
    if (fastRel.length > 0 && isCleanSubpath(fastRel)) {
      return { id, relativePath: fastRel };
    }
  }
  const relativePath = isAbsolute(path) ? relative(targetDirectory, path) : path;
  if (relativePath === '' || relativePath.startsWith('..') || isAbsolute(relativePath)) {
    throw new Error(`the binaries metadata puts ${id} at ${path}, outside its target directory ${targetDirectory}`);
  }
  return { id, relativePath };
}

/** The metadata `cargo nextest list --list-type binaries-only --message-format json` wrote; refuses another shape. */
/** @checkfree */
export function readBinariesMetadata(text: string): CheckFree<BinariesMetadata> {
  const parsed: unknown = JSON.parse(text);
  const build = field(parsed, 'rust-build-meta');
  const targetDirectory = field(build, 'target-directory');
  const binaries = field(parsed, 'rust-binaries');
  const nonTest = field(build, 'non-test-binaries') ?? {};
  if (typeof targetDirectory !== 'string' || !binaries || !nonTest) {
    throw new Error('the binaries metadata names no rust-build-meta target-directory or rust-binaries');
  }
  const binValues = Object.values(binaries);
  const nonTestGroups = Object.values(nonTest);
  const targetPrefix = targetDirectory.endsWith('/') ? targetDirectory : `${targetDirectory}/`;
  const out: TestBinary[] = [];

  for (let i = 0; i < binValues.length; i++) {
    const binary: unknown = binValues[i];
    const id = field(binary, 'binary-id');
    const path = field(binary, 'binary-path');
    if (typeof id !== 'string' || typeof path !== 'string') {
      throw new Error(`the binaries metadata has a binary with no binary-id or binary-path: ${JSON.stringify(binary)}`);
    }
    out.push(within(targetDirectory, targetPrefix, id, path));
  }
  for (let g = 0; g < nonTestGroups.length; g++) {
    const entries: unknown = nonTestGroups[g];
    if (!Array.isArray(entries)) throw new Error('the binaries metadata has a non-test-binaries entry that is no list');
    for (let j = 0; j < entries.length; j++) {
      const entry: unknown = entries[j];
      const name = field(entry, 'name');
      const kind = field(entry, 'kind');
      const path = field(entry, 'path');
      if (typeof name !== 'string' || typeof kind !== 'string' || typeof path !== 'string') {
        throw new Error(
          `the binaries metadata has a non-test binary with no name, kind or path: ${JSON.stringify(entry)}`,
        );
      }
      out.push(within(targetDirectory, targetPrefix, `${name} (${kind})`, path));
    }
  }
  return { targetDirectory, binaries: out };
}

/** The binaries of `metadata` that `targetDirectory` does not hold. */
export async function missingBinaries(metadata: BinariesMetadata, targetDirectory: string): Promise<TestBinary[]> {
  const list = metadata.binaries;
  const len = list.length;
  if (len === 0) return [];
  const present = await Promise.all(
    list.map((binary) =>
      access(join(targetDirectory, binary.relativePath)).then(
        () => true,
        (error: unknown) => {
          if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return false;
          throw error;
        },
      ),
    ),
  );
  const missing: TestBinary[] = [];
  for (let i = 0; i < len; i++) {
    if (!present[i]) {
      const b = list[i];
      if (b !== undefined) missing.push(b);
    }
  }
  return missing;
}

/** The exit `child` reports on `event`, or its spawn error when it cannot be started at all. */
function childSettled(
  child: ChildProcess,
  event: 'close' | 'exit',
): Promise<{ code: number | null; signal: string | null }> {
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a cargo metadata read or the build that materializes the binaries lasts as long as its work; the enclosing runner's fixture budget ends a hung one
  return new Promise((resolve, reject) => {
    child.once('error', reject);
    if (event === 'close') child.once('close', (code, signal) => resolve({ code, signal }));
    else child.once('exit', (code, signal) => resolve({ code, signal }));
  });
}

/**
 * The Cargo target directory of the workspace in `cwd`, as `cargo metadata` reports it, so a `build.target-dir` in the
 * repository's Cargo config is honoured exactly as every build of the workspace honours it.
 */
export async function cargoTargetDirectory(cwd: string): Promise<string> {
  const args = ['--frozen', 'metadata', '--no-deps', '--format-version', '1'];
  const child = spawn('cargo', args, { cwd, stdio: ['ignore', 'pipe', 'inherit'] });
  const chunks: Buffer[] = [];
  child.stdout?.on('data', (chunk: Buffer) => chunks.push(chunk));
  // 'close', not 'exit': stdout may still hold unread metadata when the process exits.
  const { code, signal } = await childSettled(child, 'close');
  if (code !== 0) {
    throw new Error(
      `cargo ${args.join(' ')} ${code === null ? `died of ${String(signal)}` : `exited with status ${String(code)}`}`,
    );
  }
  const directory = field(JSON.parse(Buffer.concat(chunks).toString('utf8')), 'target_directory');
  if (typeof directory !== 'string' || directory.length === 0)
    throw new Error('cargo metadata named no target_directory');
  return directory;
}

/** What one materializing build reported: its wall time and mbx's summary line, when it printed one. */
export interface Materialization extends Acyclic {
  readonly elapsedMs: number;
  /** mbx's `mbx[cache]: …` summary, null when the build ran without mbx. */
  readonly mbx: string | null;
  /** Compilations mbx could not serve: its `misses` count, 0 without mbx. */
  readonly misses: number;
  /** The crates cargo named while building, in its order. */
  readonly crates: readonly string[];
}

/** @checkfree */
function isAsciiSpace(code: Int32): NoThrow<CheckFree<Steady<boolean>>> {
  return code === 32 || (code >= 9 && code <= 13);
}

function stripLineVt(line: string): string {
  return line.includes('\u001b') ? stripVTControlCharacters(line) : line;
}

/** @checkfree */
function parseMissesCount(mbxLine: string): NoThrow<CheckFree<Steady<Int32>>> {
  const tagIdx: Int32 = mbxLine.indexOf(' misses') | 0;
  if (tagIdx <= 0) return 0;
  let start: Int32 = tagIdx;
  let value: Int32 = 0;
  let place: Int32 = 1;
  while (start > 0) {
    const c: Int32 = mbxLine.charCodeAt((start - 1) | 0) | 0;
    if (c < 48 || c > 57) break;
    value = (value + ((c - 48) | 0) * place) | 0;
    place = (place * 10) | 0;
    start = (start - 1) | 0;
  }
  if (start === tagIdx) return 0;
  return value;
}

/** Reads the materializing build's stderr: mbx's cache summary and the crates cargo named. */
/** @checkfree */
export function readMaterialization(stderr: string, elapsedMs: number): CheckFree<Materialization> {
  let mbx: string | null = null;
  let misses = 0;
  const mbxHit = stderr.indexOf('mbx[cache]:');
  if (mbxHit !== -1) {
    const lineEnd = stderr.indexOf('\n', mbxHit);
    const rawMbx = lineEnd === -1 ? stderr.slice(mbxHit) : stderr.slice(mbxHit, lineEnd);
    const cleanMbx = stripLineVt(rawMbx);
    const cleanStart = cleanMbx.indexOf('mbx[cache]: ');
    if (cleanStart !== -1) {
      mbx = cleanMbx.slice(cleanStart);
      misses = parseMissesCount(mbx);
    }
  }

  const crates: string[] = [];
  const len = stderr.length;
  let searchPos = 0;
  while (searchPos < len) {
    const hit = stderr.indexOf('Compiling', searchPos);
    if (hit === -1) break;
    const prevNl = hit === 0 ? -1 : stderr.lastIndexOf('\n', hit - 1);
    const lineStart = prevNl + 1;
    const nextNl = stderr.indexOf('\n', hit + 9);
    const lineEnd = nextNl === -1 ? len : nextNl;
    const clean = stripLineVt(stderr.slice(lineStart, lineEnd));
    let p = 0;
    const cLen = clean.length;
    while (p < cLen && isAsciiSpace(clean.charCodeAt(p) | 0)) p++;
    if (clean.startsWith('Compiling ', p)) {
      const nameStart = p + 10;
      let nameEnd = nameStart;
      while (nameEnd < cLen && !isAsciiSpace(clean.charCodeAt(nameEnd) | 0)) nameEnd++;
      if (nameEnd > nameStart && clean.charCodeAt(nameEnd) === 32 && clean.charCodeAt(nameEnd + 1) === 118) {
        crates.push(clean.slice(nameStart, nameEnd));
      }
    }
    searchPos = lineEnd + 1;
  }

  return { elapsedMs, mbx, misses, crates };
}

/**
 * Runs the build that materializes the binaries (`command`, the cargo-test-build target's own `cargo nextest list`),
 * passing its stderr through and discarding the metadata it prints, which the runner already holds.
 */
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
    () =>
      materializeBinaries(
        ['cargo', '--frozen', ...NEXTEST_BINARIES_BUILD_ARGS, '--tool-config-file', toolConfigFile],
        cwd,
      ),
  );
  for (const line of describeReadiness(readiness, performance.now() - started)) say(line);
  return readiness.targetDirectory;
}
