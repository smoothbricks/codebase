import { spawnSync } from 'node:child_process';
/**
 * The input record a build writes beside its outputs: every source file it read, by content.
 *
 * A live developer link runs what its checkout last built. Whether that build is current is a question about bytes,
 * not times: a branch switch or a stash rewrites a file with its own bytes and leaves the outputs current, while a
 * pull changes bytes behind the outputs. So each producer writes `.build-inputs.json` into its output directory as
 * part of its Nx outputs. Nx restores it with those outputs on a cache hit, so it always describes the bytes that
 * built the outputs beside it, and a cached build is enough to make it current again.
 *
 * The record is data, verified by the consumer's link check (managed `tooling/direnv/developer-links.ts`):
 *
 * - `files`: workspace-relative path to the SHA-256 of the bytes the build read;
 * - `complete`: Git pathspecs whose every match is an input, so a source added since the build is noticed. Absent when
 *   the producer only knows the files it read (a Cargo dep-info file lists what rustc opened, and a new module reaches
 *   it only through an edited file that is already listed).
 * - `producer`: the Nx task that wrote the record (`buildInputProducer`), when one did: the target whose cached run
 *   rewrites the outputs beside it. A record a standalone writer made has none.
 * - `cargoLock`: for a Cargo build, the part of `Cargo.lock` it read (`cargoLockInputs`): each package of the build's
 *   dependency closure as the lockfile spells it, to the packages its built dependencies resolved to. The closure is
 *   the one the nx-plugin keys the task on (`buildClosure`, cargo-closure.ts), so an entry of another crate's closure
 *   moves neither the key nor the record. The lockfile is never among `files`.
 *
 * The consumer re-evaluates `complete` with the same `git ls-files` invocation, so both sides agree by construction.
 *
 * Every Cargo producer takes its record from `cargoBuildInputs`: `smoo-nx-build-inputs` after a macOS `napi build` and
 * the cargo-zigbuild executor for a Linux artifact, so the consumer's one check judges both alike.
 */
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, realpathSync, renameSync, writeFileSync } from 'node:fs';
import { join, relative, sep } from 'node:path';
import { dirname as dirnamePosix, join as joinPosix, normalize as normalizePosix } from 'node:path/posix';
import type { Acyclic, CheckFree, NoThrow } from '@smoothbricks/aspects';
import { buildClosure, type CargoClosure, type CargoLockResolve, lockClosure } from './cargo-closure.js';

/** The record's file name inside each output directory. */
export const BUILD_INPUTS_FILE = '.build-inputs.json';

/** The Nx task that wrote a record: its project, its target and the configuration the run named, if any. */
export interface BuildInputProducer extends Acyclic {
  readonly project: string;
  readonly target: string;
  readonly configuration?: string;
}

/**
 * The part of `Cargo.lock` a Cargo build read: `file` is the lockfile, workspace-relative, and `packages` its closure
 * as `lockClosure` spells it. Verified against the lockfile's own text: each package still has its entry, and that
 * entry's dependency list still resolves to each recorded package.
 */
export interface CargoLockInputs extends Acyclic {
  readonly file: string;
  readonly packages: Readonly<Record<string, readonly string[]>>;
}

export interface BuildInputRecord extends Acyclic {
  readonly version: 1;
  readonly files: Readonly<Record<string, string>>;
  readonly complete?: readonly string[];
  readonly producer?: BuildInputProducer;
  readonly cargoLock?: CargoLockInputs;
}

/**
 * Files matching `pathspecs` in the working tree, workspace-relative: tracked and untracked-but-not-ignored, less a
 * tracked file deleted in the working tree (no build reads it; `git ls-files --cached` still lists it). The consumer
 * takes the same list the same way.
 */
function gitLsFilesRawSet(workspaceRoot: string, pathspecs: readonly string[]): Set<string> {
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a local git file listing whose length is its own read of this repository: it asks no remote, and a held index.lock fails it at once rather than waiting, so only the operator's interrupt ends a hung one
  const run = spawnSync(
    'git',
    ['-C', workspaceRoot, 'ls-files', '-z', '--cached', '--others', '--exclude-standard', '--', ...pathspecs],
    { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 },
  );
  if (run.error !== undefined || run.status !== 0) {
    throw new Error(`git ls-files ${pathspecs.join(' ')} in ${workspaceRoot}: ${run.error?.message ?? run.stderr}`);
  }
  const out = new Set<string>();
  const stdout = run.stdout;
  const len = stdout.length;
  let start = 0;
  while (start < len) {
    const nul = stdout.indexOf('\0', start);
    const end = nul < 0 ? len : nul;
    if (end > start) out.add(stdout.slice(start, end));
    start = end + 1;
  }
  return out;
}

export function pathspecFiles(workspaceRoot: string, pathspecs: readonly string[]): string[] {
  const raw = gitLsFilesRawSet(workspaceRoot, pathspecs);
  const existing: string[] = [];
  for (const file of raw) {
    if (existsSync(join(workspaceRoot, file))) existing.push(file);
  }
  return existing.sort();
}

function depInfoFilesWithConfirm(
  trackedCandidates: ReadonlySet<string>,
  depInfo: string,
  confirmTracked?: (file: string) => boolean,
): string[] {
  if (trackedCandidates.size === 0 || depInfo.length === 0) return [];
  let colon = depInfo.indexOf(': ', 0);
  if (colon < 0) return [];

  let trackedBasenames: Set<string> | null = null;
  const byRoot = new Map<string, Set<string>>();
  const seenRaw = new Set<string>();
  const isPosixSep = sep === '/';
  const totalLen = depInfo.length;

  // Jump directly between `: ` dependency-list headers instead of scanning hundreds of trailing `path:\n` lines.
  while (colon >= 0) {
    const nl = depInfo.indexOf('\n', colon + 2);
    const lineEnd = nl < 0 ? totalLen : nl;
    let pos = colon + 2;
    while (pos < lineEnd) {
      while (pos < lineEnd) {
        const ch = depInfo.charCodeAt(pos);
        if (ch !== 32 && ch !== 9 && ch !== 13) break;
        pos += 1;
      }
      if (pos >= lineEnd) break;
      const tokStart = pos;
      let hasBackslash = false;
      while (pos < lineEnd) {
        const ch = depInfo.charCodeAt(pos);
        if (ch === 92) {
          hasBackslash = true;
          pos += pos + 1 < lineEnd ? 2 : 1;
          continue;
        }
        if (ch === 32 || ch === 13) break;
        pos += 1;
      }
      const raw = depInfo.slice(tokStart, pos);
      if (raw.length === 0 || seenRaw.has(raw)) continue;
      seenRaw.add(raw);

      const unescaped = hasBackslash ? raw.replaceAll('\\ ', ' ').trim() : raw.trim();
      if (unescaped.length === 0) continue;
      const slashed = isPosixSep && !hasBackslash ? unescaped : unescaped.split(sep).join('/');
      const needsNorm =
        slashed.includes('//') ||
        slashed.includes('/.') ||
        slashed.startsWith('./') ||
        slashed.startsWith('../') ||
        (slashed.length > 1 && slashed.endsWith('/'));
      const normalized = needsNorm ? normalizePosix(slashed) : slashed;

      if (trackedBasenames === null && seenRaw.size >= 16) {
        trackedBasenames = new Set<string>();
        for (const entry of trackedCandidates) {
          const ls = entry.lastIndexOf('/');
          trackedBasenames.add(ls >= 0 ? entry.slice(ls + 1) : entry);
        }
      }
      if (trackedBasenames !== null) {
        const lastSlash = normalized.lastIndexOf('/');
        const base = lastSlash >= 0 ? normalized.slice(lastSlash + 1) : normalized;
        if (!trackedBasenames.has(base)) continue;
      }

      for (let at = normalized.indexOf('/'); at >= 0; at = normalized.indexOf('/', at + 1)) {
        const file = normalized.slice(at + 1);
        if (!trackedCandidates.has(file)) continue;
        if (confirmTracked !== undefined && !confirmTracked(file)) continue;
        const rootKey = normalized.slice(0, at);
        let files = byRoot.get(rootKey);
        if (files === undefined) {
          files = new Set<string>();
          byRoot.set(rootKey, files);
        }
        files.add(file);
        break;
      }
    }
    if (lineEnd >= totalLen) break;
    colon = depInfo.indexOf(': ', lineEnd + 1);
  }

  let chosen = new Set<string>();
  for (const files of byRoot.values()) if (files.size > chosen.size) chosen = files;
  return [...chosen].sort();
}

/**
 * The workspace files a Cargo dep-info file names, workspace-relative. Dep-info paths are absolute in whichever
 * checkout compiled the artifact, which for a target directory cloned with its checkout is a sibling clone (measured:
 * a shed's `target/` naming another shed's paths), and may climb out of a crate (`src/../../../package.json`).
 * So each path is normalized and split into a clone root and the longest tracked path it ends with, and only paths
 * under the clone root most paths share are taken: a registry file whose tail happens to match a tracked path is not.
 * Paths outside the clone (the registry, the toolchain) are not inputs this checkout can change and are left to
 * `Cargo.lock`.
 */
/** @checkfree */
export function depInfoFiles(tracked: ReadonlySet<string>, depInfo: string): string[] {
  return depInfoFilesWithConfirm(tracked, depInfo);
}

/**
 * The record of `files` (and `complete` pathspecs) as their bytes are now. A producer that knows its inputs before it
 * builds takes this first, so a source edited during the build is recorded with the bytes the build could have read
 * before the edit, and the consumer sees the edit. `producer` is the Nx task that writes it (`buildInputProducer`),
 * and `cargoLock` the lockfile closure of a producer that reads one (`cargoLockInputs`).
 */
/** @checkfree */
export function buildInputRecord(
  workspaceRoot: string,
  files: readonly string[],
  complete?: readonly string[],
  producer?: BuildInputProducer,
  cargoLock?: CargoLockInputs,
): BuildInputRecord {
  const hashed: Record<string, string> = {};
  for (const file of [...new Set(files)].sort()) {
    hashed[file] = createHash('sha256')
      .update(readFileSync(join(workspaceRoot, file)))
      .digest('hex');
  }
  return {
    version: 1,
    files: hashed,
    ...(complete ? { complete: [...complete] } : {}),
    ...(producer ? { producer } : {}),
    ...(cargoLock ? { cargoLock } : {}),
  };
}

/**
 * Writes `record` into `outputDirectory`, replacing any earlier one whole. A record file that already holds exactly this
 * record keeps its file, inode and mtime included: a rebuild of unchanged inputs rewrites nothing in its output.
 */
export function writeBuildInputs(outputDirectory: string, record: BuildInputRecord): void {
  const target = join(outputDirectory, BUILD_INPUTS_FILE);
  const text = `${JSON.stringify(record, null, 2)}\n`;
  if (existsSync(target) && readFileSync(target, 'utf8') === text) return;
  mkdirSync(outputDirectory, { recursive: true });
  const staged = `${target}.${process.pid}`;
  writeFileSync(staged, text);
  renameSync(staged, target);
}

/**
 * The Nx task a producer runs as, from the environment Nx gives every task (`NX_TASK_TARGET_PROJECT`,
 * `NX_TASK_TARGET_TARGET` and, for a run that names one, `NX_TASK_TARGET_CONFIGURATION`), or undefined outside one. The
 * writer's shell passes its own `process.env`: nothing here reads it, so the same environment gives the same record.
 */
/** @checkfree */
export function buildInputProducer(env: Readonly<Record<string, string | undefined>>): BuildInputProducer | undefined {
  const project = env.NX_TASK_TARGET_PROJECT;
  const target = env.NX_TASK_TARGET_TARGET;
  const configuration = env.NX_TASK_TARGET_CONFIGURATION;
  if (!project || !target) return undefined;
  return configuration ? { project, target, configuration } : { project, target };
}

/** A `:(glob)` pathspec for a workspace-relative glob, so `**` means what tsconfig `include` means by it. */
/** @checkfree */
export function globPathspec(workspaceRelativeGlob: string, exclude = false): NoThrow<CheckFree<string>> {
  return `:(${exclude ? 'exclude,' : ''}glob)${workspaceRelativeGlob}`;
}

/** `path` relative to `workspaceRoot` in the record's spelling (forward slashes). */
/** @checkfree */
export function workspacePath(workspaceRoot: string, path: string): string {
  if (sep === '/' && workspaceRoot.startsWith('/') && !workspaceRoot.includes('/.') && !workspaceRoot.includes('//')) {
    if (path === workspaceRoot) return '.';
    const prefix = workspaceRoot.endsWith('/') ? workspaceRoot : `${workspaceRoot}/`;
    if (path.startsWith(prefix)) {
      const sub = path.slice(prefix.length);
      const needsNorm =
        sub.length === 0 ||
        sub === '.' ||
        sub === '..' ||
        sub.includes('//') ||
        sub.includes('/.') ||
        sub.startsWith('./') ||
        sub.startsWith('../') ||
        (sub.length > 1 && sub.endsWith('/'));
      return needsNorm ? normalizePosix(sub) : sub;
    }
  }
  return normalizePosix(relative(workspaceRoot, path).split(sep).join('/'));
}

/** The Git work tree `directory` is in, physically resolved, or null outside one: a build there records nothing. */
export function gitWorkspaceRoot(directory: string): string | null {
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a local git work-tree lookup: it asks no remote, and a held index.lock fails it at once rather than waiting, so only the operator's interrupt ends a hung one
  const run = spawnSync('git', ['-C', directory, 'rev-parse', '--show-toplevel'], { encoding: 'utf8' });
  return run.status === 0 && run.error === undefined ? realpathSync(run.stdout.trim()) : null;
}

/**
 * What `closure` reads of the lockfile of the Cargo workspace `cargo` resolved, for a record of the work tree
 * `workspaceRoot`. Undefined when that work tree holds no such lockfile (an ignored one is no input a checkout shares).
 */
export function cargoLockInputs(
  workspaceRoot: string,
  cargo: CargoLockResolve,
  closure: CargoClosure,
): CargoLockInputs | undefined {
  const file = workspacePath(workspaceRoot, join(cargo.root, 'Cargo.lock'));
  if (pathspecFiles(workspaceRoot, [`:(literal)${file}`]).length === 0) return undefined;
  return { file, packages: lockClosure(cargo, closure) };
}

/**
 * The record of a Cargo build, from the text of the dep-info file rustc wrote for its artifact: the workspace files it
 * names (`depInfoFiles`), the `Cargo.toml` of each crate they belong to, the `Cargo.toml` of every other local crate Cargo built for them (a crate rustc opened no file of still decides, by its manifest, what the lockfile entry beside it resolves; the task key holds the same manifests), the Cargo workspace's own `Cargo.toml`, and
 * the lockfile closure of those crates (`cargoLockInputs`): what Cargo built for them, their own dev-dependencies
 * left out because no test of them was compiled. The caller resolves the facts: `workspaceRoot` is the Git work tree
 * the record's paths are relative to (`gitWorkspaceRoot`) and `cargo` the resolve `cargo metadata --locked` reports
 * for the build's manifest. Null when the dep-info names no file of `workspaceRoot`; a dep-info whose crates the
 * resolve does not hold is another workspace's, which throws. There is no `complete`: a new module reaches the
 * dep-info only through an edited file that is already listed. `producer` is the Nx task that writes the record
 * (`buildInputProducer`).
 *
 * Hashed when called, after the build, the only time rustc's list exists: a source edited during the build is recorded
 * with its new bytes. Nx's own cache key is computed before the build and has the same window.
 */
export function cargoBuildInputs(
  workspaceRoot: string,
  depInfo: string,
  cargo: CargoLockResolve,
  producer?: BuildInputProducer,
): BuildInputRecord | null {
  // List workspace paths once without stat'ing the entire monorepo upfront; verify existence lazily only on hits.
  const rawTracked = gitLsFilesRawSet(workspaceRoot, ['.']);
  const verifiedExists = new Map<string, boolean>();
  const hasTracked = (file: string): boolean => {
    if (!rawTracked.has(file)) return false;
    const cached = verifiedExists.get(file);
    if (cached !== undefined) return cached;
    const ok = existsSync(join(workspaceRoot, file));
    verifiedExists.set(file, ok);
    return ok;
  };

  const sources = depInfoFilesWithConfirm(rawTracked, depInfo, hasTracked);
  if (sources.length === 0) return null;
  const manifests = new Set<string>();
  for (const source of sources) {
    for (let crate = dirnamePosix(source); crate !== '.'; crate = dirnamePosix(crate)) {
      const manifest = joinPosix(crate, 'Cargo.toml');
      if (hasTracked(manifest)) {
        manifests.add(manifest);
        break;
      }
    }
  }
  const localManifestPaths: string[] = [];
  const crateIds: string[] = [];
  for (let i = 0; i < cargo.local.length; i += 1) {
    const pkg = cargo.local[i];
    if (pkg === undefined) continue;
    const relManifest = workspacePath(workspaceRoot, pkg.manifest);
    localManifestPaths.push(relManifest);
    if (manifests.has(relManifest)) crateIds.push(pkg.id);
  }
  if (crateIds.length === 0)
    throw new Error(
      `the Cargo resolve of ${cargo.root} holds no package for the crates the dep-info names (${[...manifests].sort().join(', ')})`,
    );
  const closure = buildClosure(cargo, [], crateIds);
  for (let i = 0; i < cargo.local.length; i += 1) {
    const pkg = cargo.local[i];
    const manifest = localManifestPaths[i];
    if (pkg === undefined || manifest === undefined || !closure.has(pkg.id)) continue;
    if (hasTracked(manifest)) manifests.add(manifest);
  }
  const workspaceManifest = workspacePath(workspaceRoot, join(cargo.root, 'Cargo.toml'));
  if (hasTracked(workspaceManifest)) manifests.add(workspaceManifest);

  const lockFile = workspacePath(workspaceRoot, join(cargo.root, 'Cargo.lock'));
  const lockInputs =
    !lockFile.startsWith('../') && lockFile !== '..'
      ? hasTracked(lockFile)
        ? { file: lockFile, packages: lockClosure(cargo, closure) }
        : undefined
      : cargoLockInputs(workspaceRoot, cargo, closure);

  return buildInputRecord(workspaceRoot, [...sources, ...manifests], undefined, producer, lockInputs);
}
