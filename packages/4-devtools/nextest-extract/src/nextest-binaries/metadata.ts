import { type ChildProcess, spawn } from 'node:child_process';
import { access } from 'node:fs/promises';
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

/** @establish Boundary JSON field reader for cargo-nextest metadata. */
function field(value: unknown, key: string): unknown {
  // smoo-lint-ignore NO-HANDROLLED-TYPEGUARD -- zero-dependency scriptc AOT boundary JSON reader for cargo-nextest metadata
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
export function childSettled(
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
  const child = spawn('cargo', args, {
    cwd,
    stdio: ['ignore', 'pipe', 'inherit'],
  });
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
