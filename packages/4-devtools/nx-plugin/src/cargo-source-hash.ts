import { type ChildProcess, type ChildProcessByStdio, execFileSync, spawn, spawnSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { channel } from 'node:diagnostics_channel';
import {
  accessSync,
  constants,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmSync,
  statSync,
  writeFileSync,
  writeSync,
} from 'node:fs';
import { lstat, mkdir, readdir, readFile, readlink, realpath, rename, rm, stat, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { homedir } from 'node:os';
import { basename, delimiter, dirname, isAbsolute, join, posix, relative, resolve, sep } from 'node:path';
import type { Readable } from 'node:stream';
import {
  buildClosure,
  type CargoClosure,
  type CargoEdge,
  cargoEdges,
  type CargoMetadata,
  localPackagesUnder,
  parseCargoMetadata,
  type PinnedCargoPackage,
  pinnedPackages,
} from '@smoothbricks/build-inputs/cargo-closure';
import { CARGO_ANCESTOR_INPUTS } from '@smoothbricks/cargo-retain/cargo-ancestor-inputs';
import type { FileData } from 'nx/src/native/index.js';
import { workspaceDataDirectoryForWorkspace } from 'nx/src/utils/cache-directory.js';
import { CARGO_TOOLCHAIN_PIN_INPUTS } from './cargo-toolchain-policy.js';
import { assertLockFilePath, type LockFilePath } from './lock-file-path.js';
import { describeTeardown, killProcessGroupNow, TEARDOWN_PATIENCE } from './process-group.js';
import { rustTokens } from './rust-tokens.js';
import { isRecord } from './type-guards.js';
import { indexDataDirectory, loadWorkspaceNx } from './workspace-index.js';

const cargoResolveEvents = channel('@smoothbricks/nx-plugin:cargo-resolve');

/** A mutable (path) package in Cargo's locked resolve. Every path is canonical. */
export interface LocalCargoPackage {
  readonly id: string;
  readonly name: string;
  readonly version: string;
  readonly directory: string;
  readonly manifest: string;
  /** Every target's source file: library, binaries, tests, build script. A target may live outside `directory`. */
  readonly sources: readonly string[];
  readonly governingManifest: string;
}

/** What locked, offline `cargo metadata` reports about one Cargo workspace's mutable packages. */
export interface CargoResolve {
  /** The canonical Cargo workspace root. */
  readonly root: string;
  /** The workspace's own members: `root`'s manifest governs each of them. */
  readonly members: ReadonlySet<string>;
  readonly local: readonly LocalCargoPackage[];
  /** Every package Cargo.lock pins (registry, git, alternate registry), by package id. */
  readonly pinned: ReadonlyMap<string, PinnedCargoPackage>;
  /** Every dependency edge by package id, or null when Cargo reported no resolution. */
  readonly edges: ReadonlyMap<string, readonly CargoEdge[]> | null;
}

export interface CargoPathInputsOptions {
  /** Also hash packages inside both the Nx and Cargo workspaces, for custom targets without inferred Cargo inputs. */
  includeWorkspace?: boolean;
  /**
   * Hash only the resolved dependency closure of the local packages whose manifests lie under this directory
   * (resolved like `manifestPath`), instead of every package in the Cargo workspace.
   */
  closure?: string;
}

/**
 * Nx workers handle termination by exiting, so their exit hook kills owned
 * Cargo groups. Standalone callers need signal forwarding after detaching
 * Cargo from the terminal; handlers are installed only where the caller has
 * not already chosen a signal disposition, and removed after the last child.
 * The hooks are in place before the first child is spawned: a child runs as
 * soon as it is spawned, and a signal that reached this process before its
 * hooks would end it on the default action with Cargo's group left running.
 * Uncatchable SIGKILL cannot execute either hook.
 * Each child is kept with what it is called when something is told of it.
 */
const cargoChildren = new Map<ChildProcess, string>();

/**
 * Ends the child's process group, and keeps ending it while the kernel lists members: a member forked as the signal
 * goes out survives it, and one that holds Cargo's output pipe keeps `close` from ever coming, so the call would never
 * settle. Every caller is synchronous, so the child stays unreaped until this returns and the kernel lists it as a
 * member of its own group however dead it is: a group left listed cannot be told from one with a survivor, and is said
 * on stderr as listed, not as running (`describeTeardown`). A kill that fails is said too. Neither is thrown: the
 * callers are ending this process or failing a call, and the failure they carry, the other children still to be ended
 * and the signal still to be given back all come before a diagnostic.
 */
function killCargoChild(child: ChildProcess, command: string): void {
  if (process.platform === 'win32' || child.pid === undefined) {
    child.kill('SIGKILL');
    return;
  }
  try {
    if (killProcessGroupNow(child.pid, TEARDOWN_PATIENCE)) tell(describeTeardown({ command, group: child.pid }));
  } catch (error) {
    tell(`${command} could not be ended: ${error instanceof Error ? error.message : String(error)}`);
  }
}

/**
 * Says `message` on stderr, now: the exit hook and the signal handler run where nothing is awaited. Where stderr is
 * gone there is nobody to tell, and a diagnostic must neither replace the failure it accompanies nor stop the signal
 * being given back.
 */
function tell(message: string): void {
  try {
    writeSync(2, `${message}\n`);
  } catch {
    // Nobody is left to tell.
  }
}

function killCargoChildren(): void {
  for (const [child, command] of cargoChildren) killCargoChild(child, command);
}

type CargoSignal = 'SIGINT' | 'SIGTERM' | 'SIGHUP';
const forwardedSignals = new Set<CargoSignal>();
const cargoSignalHandlers: Record<CargoSignal, () => void> = {
  SIGINT: () => forwardCargoSignal('SIGINT'),
  SIGTERM: () => forwardCargoSignal('SIGTERM'),
  SIGHUP: () => forwardCargoSignal('SIGHUP'),
};

function removeCargoSignalHandlers(): void {
  for (const signal of forwardedSignals) process.removeListener(signal, cargoSignalHandlers[signal]);
  forwardedSignals.clear();
}

/** Ends the children, then gives the signal back so that this process still ends by it, whatever the kill did. */
function forwardCargoSignal(signal: CargoSignal): void {
  try {
    killCargoChildren();
  } finally {
    removeCargoSignalHandlers();
    process.kill(process.pid, signal);
  }
}

function ownCargoChildren(): void {
  process.on('exit', killCargoChildren);
  for (const signal of Object.keys(cargoSignalHandlers)) {
    if (signal !== 'SIGINT' && signal !== 'SIGTERM' && signal !== 'SIGHUP') continue;
    if (process.listenerCount(signal) !== 0) continue;
    process.on(signal, cargoSignalHandlers[signal]);
    forwardedSignals.add(signal);
  }
}

function disownCargoChildren(): void {
  process.removeListener('exit', killCargoChildren);
  removeCargoSignalHandlers();
}

/**
 * Cargo's stdout, or its failure with Cargo's stderr in the message. Not
 * `promisify` from `node:util`: importing that module makes Node probe color
 * support at startup, and with FORCE_COLOR and NO_COLOR both set (an Nx
 * inside an Nx task, in a shell that exports NO_COLOR) it warns on stderr
 * under its own pid, which a runtime input would hash as a new digest on
 * every run.
 */
function runCargo(args: readonly string[], cwd: string, boundMs: number = CARGO_RESOLVE_BOUND_MS): Promise<string> {
  // spawn forwards detached groups; execFile does not. The public ES2022
  // library API requires the constructor form, not Promise.withResolvers.
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: settled by the CARGO_RESOLVE_BOUND_MS timer armed inside it, which ends a cargo held behind another's lock as CargoResolveLockError
  return new Promise((settle, reject) => {
    // Hooks first: a signal caught from here on runs its listener after this
    // synchronous body, by which time the child is in `cargoChildren`.
    if (cargoChildren.size === 0) ownCargoChildren();
    let child: ChildProcessByStdio<null, Readable, Readable>;
    try {
      child = spawn('cargo', args, {
        cwd,
        detached: process.platform !== 'win32',
        stdio: ['ignore', 'pipe', 'pipe'],
      });
    } catch (error) {
      if (cargoChildren.size === 0) disownCargoChildren();
      throw error;
    }
    const command = `cargo ${args.join(' ')}`;
    cargoChildren.set(child, command);
    let stdout = '';
    let stderr = '';
    let stdoutBytes = 0;
    let stderrBytes = 0;
    let failure: Error | undefined;
    const fail = (error: Error): void => {
      failure ??= error;
      killCargoChild(child, command);
    };
    const timer = setTimeout(
      () =>
        fail(
          new Error(
            `cargo ${args.join(' ')} in ${cwd} did not finish within ${boundMs}ms; killed it, ` +
              'because an unbounded Cargo wait hangs every project-graph construction with no output',
          ),
        ),
      boundMs,
    );
    child.stdout.setEncoding('utf8');
    child.stderr.setEncoding('utf8');
    child.stdout.on('data', (chunk: string) => {
      if (failure !== undefined) return;
      stdoutBytes += Buffer.byteLength(chunk);
      if (stdoutBytes > 64 * 1024 * 1024) {
        fail(new Error('Cargo stdout exceeded 64 MiB'));
        return;
      }
      stdout += chunk;
    });
    child.stderr.on('data', (chunk: string) => {
      if (failure !== undefined) return;
      stderrBytes += Buffer.byteLength(chunk);
      if (stderrBytes > 64 * 1024 * 1024) {
        fail(new Error('Cargo stderr exceeded 64 MiB'));
        return;
      }
      stderr += chunk;
    });
    child.on('error', (error) => {
      failure ??= error;
    });
    child.stdout.on('error', fail);
    child.stderr.on('error', fail);
    child.on('close', (code, signal) => {
      clearTimeout(timer);
      cargoChildren.delete(child);
      if (cargoChildren.size === 0) disownCargoChildren();
      if (failure !== undefined) reject(failure);
      else if (code !== 0) {
        reject(new Error(`cargo ${args.join(' ')} failed (${signal ?? code}): ${stderr.trim()}`));
      } else settle(stdout);
    });
  });
}

/** Directories the hash never descends into: build output, VCS and volume metadata, installed packages. */
export const HASH_SKIPPED_DIRECTORIES = [
  'target',
  '.git',
  'node_modules',
  '.nx',
  '.cache',
  '.cowshed',
  '.fseventsd',
  '.TemporaryItems',
  '.Trashes',
  '.Spotlight-V100',
  '.DocumentRevisions-V100',
] as const;

/**
 * Cargo owns resolution, including workspace inheritance, target dependencies,
 * patches, and transitive path dependencies. A locked offline query observes
 * that graph without fetching dependencies or changing the lockfile. Git and
 * registry packages are immutable inputs already identified by Cargo.lock.
 * By default, Nx's in-workspace inputs own workspace packages; includeWorkspace
 * also covers those packages for custom targets without inferred Cargo inputs.
 * `closure` narrows the packages to what the local packages under one
 * directory actually depend on, so an edit to an unrelated workspace member
 * leaves the digest alone.
 *
 * This covers Rust sources, literal compiled-in files and Cargo configuration,
 * matching the plugin's in-workspace Rust inputs. Build scripts' other data/environment inputs remain
 * explicit Nx inputs, just as they are for in-workspace crates. Files git
 * ignores beneath a package are left out, like Nx's own file inputs: a
 * generated source is its producer's output, which the consuming target hashes
 * through `dependentTasksOutputFiles`, and a tree that has not generated it yet
 * must hash like one that has.
 */
// Nx hashes a runtime input's stdout AND stderr. Cargo reports lock contention
// on stderr ("Blocking waiting for file lock on package cache") a
// timing-dependent number of times when Nx hashes many tasks at once, which
// made one unchanged tree produce four different task hashes per run. Cargo's
// stderr is kept for the failure path only, where runCargo includes it in the
// rejected error. Git runs under the same rule.
const CHILD_STDIO: ['ignore', 'pipe', 'pipe'] = ['ignore', 'pipe', 'pipe'];

/**
 * Git reads only the repository, never the operator's home (cowshed
 * `04_sandbox.md`, runtime inputs). A host client's runtime input runs in a
 * workspace's sandboxed daemon with the host's HOME: git dies on the global
 * configuration the sandbox denies, and its global ignore file
 * (`~/.config/git/ignore`, read even without a global configuration) would
 * decide which sources the key covers. Neither belongs to the tree.
 */
const ISOLATED_GIT_ARGS = ['-c', 'core.excludesFile=/dev/null'] as const;

function isolatedGitEnv(): NodeJS.ProcessEnv {
  return { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1' };
}

/** `cause` and each error it was caused by, outermost first: the innermost is usually the one that names the fault. */
function describeCauseChain(cause: unknown): string {
  const links: string[] = [];
  const seen = new Set<unknown>();
  for (let link = cause; link !== undefined && !seen.has(link); link = link instanceof Error ? link.cause : undefined) {
    seen.add(link);
    links.push(
      link instanceof Error
        ? `${link.name}: ${link.message}`
        : typeof link === 'object' && link !== null && 'message' in link
          ? String(link.message)
          : String(link),
    );
  }
  return links.join('; caused by ');
}
/** A Cargo resolution refusal: no stale closure or runtime whole-workspace substitute is safe. */
export class CargoMetadataError extends Error {
  readonly manifestPath: string;

  constructor(manifestPath: string, cause: unknown) {
    const detail = describeCauseChain(cause);
    super(`Locked offline Cargo resolution failed for ${manifestPath}: ${detail}`, { cause });
    this.name = 'CargoMetadataError';
    this.manifestPath = manifestPath;
  }
}

interface ResolveCache {
  readonly key: string;
  readonly cargo: CargoResolve;
}
interface ResolveState {
  ready: Promise<void>;
  cached: ResolveCache | null;
  pending?: { readonly key: string; readonly promise: Promise<CargoResolve> };
}
const resolves = new Map<string, ResolveState>();
// v3 retains each resolve edge's dependency kinds, which decide what Cargo builds for a selected package.
const RESOLVE_CACHE_SCHEMA = 'cargo-resolve-v3';

/**
 * Where one Cargo workspace's resolution is cached: `identity` keys it among this process's flights, and `directory`
 * (under Nx's workspace data) holds its `entry.cache` and its lock. `root` and `manifest` are canonical.
 */
export function cargoResolveCache(
  root: string,
  manifest: string,
): { readonly identity: string; readonly directory: string } {
  const identity = createHash('sha256').update(`${RESOLVE_CACHE_SCHEMA}\0${root}\0${manifest}`).digest('hex');
  return { identity, directory: join(workspaceDataDirectoryForWorkspace(root), 'cargo-resolve', identity) };
}

/**
 * The longest one Cargo child, or one wait for a foreign resolve flight's lock, may take.
 * Both waits sit on every project-graph construction, so an unbounded one is a silent,
 * output-free hang of every gate that resolves the graph (a stopped lock holder, a Cargo
 * process convoy): at the bound the wait fails, naming what it waited on and for how long.
 */
export const CARGO_RESOLVE_BOUND_MS = 300_000;

/**
 * The full manifest SET, not merely the last closure: adding a glob workspace
 * member must invalidate resolution even when Cargo.lock did not change.
 * Graph callers supply Nx's already-current index; standalone hash callers
 * take a fresh native snapshot. File contents below are read directly so an
 * edit within Nx's mtime granularity cannot reuse a stale resolution. Only the
 * index's manifests are read here: its discovered targets key by membership
 * ({@link resolutionKey}).
 */
export function resolutionFiles(
  root: string,
  manifest: string,
  cargo: CargoResolve | null,
  indexed: ReadonlySet<string>,
): ReadonlySet<string> {
  const paths = new Set<string>([manifest]);
  for (const file of indexed) if (isManifest(file)) paths.add(resolve(root, file));
  for (const pkg of cargo?.local ?? []) {
    paths.add(pkg.manifest);
    paths.add(pkg.governingManifest);
  }
  if (cargo !== null) paths.add(join(cargo.root, 'Cargo.toml'));
  const directories = new Set<string>([root]);
  for (const file of paths) directories.add(dirname(file));
  const ancestors = new Set<string>();
  for (const directory of directories) {
    paths.add(join(directory, 'Cargo.lock'));
    for (let ancestor = directory; !ancestors.has(ancestor); ancestor = dirname(ancestor)) {
      ancestors.add(ancestor);
      paths.add(join(ancestor, '.cargo/config'));
      paths.add(join(ancestor, '.cargo/config.toml'));
      paths.add(join(ancestor, 'rust-toolchain'));
      paths.add(join(ancestor, 'rust-toolchain.toml'));
      paths.add(join(ancestor, 'Cargo.toml'));
    }
  }
  for (const pin of CARGO_TOOLCHAIN_PIN_INPUTS) paths.add(pin.replace('{workspaceRoot}', root));
  const cargoHome = resolve(process.env.CARGO_HOME ?? join(homedir(), '.cargo'));
  paths.add(join(cargoHome, 'config'));
  paths.add(join(cargoHome, 'config.toml'));
  return paths;
}

/** Toolchain selection can change even while the declared pin's bytes do not. */
function cargoExecutable(): string {
  for (const directory of (process.env.PATH ?? '').split(delimiter)) {
    const executable = resolve(directory, process.platform === 'win32' ? 'cargo.exe' : 'cargo');
    try {
      accessSync(executable, constants.X_OK);
      return realpathSync.native(executable);
    } catch (error) {
      if (!(
        error instanceof Error &&
        'code' in error &&
        (error.code === 'ENOENT' || error.code === 'EACCES' || error.code === 'ENOTDIR')
      ))
        throw error;
    }
  }
  return '<cargo-not-on-PATH>';
}

/**
 * The rustup home in effect, as the resolution key reads it. `RUSTUP_HOME` unset or empty selects the default,
 * `~/.rustup`, as rustup reads it, so naming the default and leaving it unset are one selection and one key: a
 * sandbox lends the host's home through the variable (its own HOME is private) while a host job sets nothing. With
 * the default selected and no such home on disk there is no rustup home to key, wherever HOME points. Any other
 * selected home is a distinct input whether or not it exists yet: rustup may create and use it.
 */
function rustupHome(): string {
  const home = join(homedir(), '.rustup');
  const selected = process.env.RUSTUP_HOME;
  if (selected && resolve(selected) !== home) return resolve(selected);
  return existsSync(home) ? home : '';
}

export function resolutionKey(
  root: string,
  manifest: string,
  cargo: CargoResolve | null,
  indexed: ReadonlySet<string>,
): string {
  const cargoHome = resolve(process.env.CARGO_HOME ?? join(homedir(), '.cargo'));
  const executable = cargoExecutable();
  const hash = createHash('sha256').update(
    `${RESOLVE_CACHE_SCHEMA}\0${root}\0${manifest}\0${cargoHome}\0${executable}\0${process.env.RUSTUP_TOOLCHAIN ?? ''}\0${rustupHome()}\0`,
  );
  for (const file of [...resolutionFiles(root, manifest, cargo, indexed)].sort()) {
    hash.update(file).update('\0');
    try {
      // Most ancestor inputs are absent. Read first so those paths need no
      // canonical lookup; small resolution files need no per-file async dispatch.
      const bytes = readFileSync(file);
      const canonical = realpathSync.native(file);
      hash.update(`${canonical}\0${bytes.length}\0`).update(bytes);
    } catch (error) {
      if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT')) throw error;
      hash.update('missing');
    }
    hash.update('\0');
  }
  // Which targets Cargo makes of the tree is part of what it resolves (`cargo metadata` lists each with its `src_path`),
  // and what they hold is not: each target path keys by whether it exists, never by its bytes. The paths are the
  // union of the inventory's discovered targets and Cargo's answer, so a target added or removed while Cargo read the
  // tree, or an explicitly declared path that comes or goes, keys an answer apart from the tree it did not see.
  const targets = new Set<string>((cargo?.local ?? []).flatMap((pkg) => pkg.sources));
  for (const file of indexed) if (!isManifest(file)) targets.add(resolve(root, file));
  for (const target of [...targets].sort()) {
    hash
      .update('target\0')
      .update(target)
      .update(existsSync(target) ? '\0present\0' : '\0missing\0');
  }
  return hash.digest('hex');
}

export function cargoFromMetadata(metadata: CargoMetadata): CargoResolve {
  return {
    root: metadata.workspace_root,
    members: new Set(metadata.workspace_members),
    local: metadata.packages
      .filter((pkg) => pkg.source === null)
      .map((pkg) => {
        if (pkg.governing_manifest_path === undefined) throw new Error('Cargo cache omitted a governing manifest');
        return {
          id: pkg.id,
          name: pkg.name,
          version: pkg.version,
          directory: dirname(pkg.manifest_path),
          manifest: pkg.manifest_path,
          sources: pkg.targets.map((target) => target.src_path),
          governingManifest: pkg.governing_manifest_path,
        };
      }),
    pinned: pinnedPackages(metadata),
    edges: cargoEdges(metadata),
  };
}

async function loadResolveCache(file: string): Promise<ResolveCache | null> {
  let content: string;
  try {
    content = await readFile(file, 'utf8');
  } catch (error) {
    if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return null;
    throw error;
  }
  try {
    const newline = content.indexOf('\n');
    const key = content.slice(0, newline);
    if (newline === -1 || !/^[a-f0-9]{64}$/.test(key)) throw new Error('invalid content-key header');
    const metadata = parseCargoMetadata(content.slice(newline + 1));
    return { key, cargo: cargoFromMetadata(metadata) };
  } catch (error) {
    process.stderr.write(
      `@smoothbricks/nx-plugin: discarding corrupt Cargo resolution cache ${file}: ${error instanceof Error ? error.message : String(error)}\n`,
    );
    return null;
  }
}

/**
 * One content-keyed resolution per Cargo workspace, across concurrent graph
 * calls and workers. A bounded child owns Nx's kernel FileLock while the
 * resolution runs; in-process callers join before asking for that lease.
 * A changed key queues behind the old child instead of receiving its stale answer.
 */
export async function readCargoResolve(
  manifestPath: string,
  cwd: string,
  indexed?: ReadonlySet<string>,
  boundMs: number = CARGO_RESOLVE_BOUND_MS,
): Promise<CargoResolve> {
  let manifest = resolve(manifestPath);
  try {
    const root = await realpath(cwd);
    manifest = await realpath(manifest);
    const index = indexed ?? resolutionIndexOf(root);
    const { identity, directory } = cargoResolveCache(root, manifest);
    const file = join(directory, 'entry.cache');
    let state = resolves.get(identity);
    if (state === undefined) {
      const created: ResolveState = { ready: Promise.resolve(), cached: null };
      created.ready = loadResolveCache(file).then((cached) => {
        created.cached = cached;
      });
      resolves.set(identity, created);
      state = created;
      try {
        await created.ready;
      } catch (error) {
        resolves.delete(identity);
        throw error;
      }
    } else await state.ready;
    for (let joined = 0; joined <= 3; joined += 1) {
      const key = resolutionKey(root, manifest, state.cached?.cargo ?? null, index);
      const pending = state.pending;
      if (pending !== undefined) {
        if (joined === 3) break;
        if (cargoResolveEvents.hasSubscribers) cargoResolveEvents.publish({ phase: 'join', manifest });
        try {
          await pending.promise;
        } catch (error) {
          // Sharers of a refused key receive its refusal; a changed key still
          // needs its own resolution after the old flight releases the lock.
          if (pending.key === key) throw error;
        }
        // Re-key every joiner with the discovered paths, including an external
        // manifest edited after the flight's last validation, before publication.
        continue;
      }
      if (state.cached?.key === key) return state.cached.cargo;
      if (joined === 3) break;
      const active = state;
      const promise = resolveAndCache(root, manifest, index, directory, file, active, boundMs);
      active.pending = { key, promise };
      try {
        return await promise;
      } finally {
        if (active.pending?.promise === promise) delete active.pending;
      }
    }
    throw new Error('Cargo resolution inputs kept changing across three consecutive in-flight queries');
  } catch (error) {
    if (error instanceof CargoMetadataError) throw error;
    throw new CargoMetadataError(manifest, error);
  }
}

type CacheParentObservation =
  | { readonly state: 'present'; readonly dev: string; readonly ino: string }
  | { readonly state: 'unavailable'; readonly code: string; readonly detail: string };

async function observeCacheParent(directory: string): Promise<CacheParentObservation> {
  try {
    const parent = await stat(directory, { bigint: true });
    return { state: 'present', dev: parent.dev.toString(), ino: parent.ino.toString() };
  } catch (error) {
    if (!(error instanceof Error)) throw error;
    return {
      state: 'unavailable',
      code: 'code' in error && typeof error.code === 'string' ? error.code : error.name,
      detail: error.message,
    };
  }
}

async function resolveAndCache(
  root: string,
  manifest: string,
  indexed: ReadonlySet<string>,
  directory: string,
  file: string,
  state: ResolveState,
  boundMs: number = CARGO_RESOLVE_BOUND_MS,
): Promise<CargoResolve> {
  if (loadWorkspaceNx(root, 'nx/src/native').IS_WASM)
    throw new Error('Cargo resolution requires the native Nx file lock; a WASM Nx host cannot own Cargo children');
  await mkdir(directory, { recursive: true });
  // A warm cache answers with no lock: reading it and keying it spawns nothing and
  // waits for nobody, so an unchanged workspace never queues behind a foreign flight.
  state.cached = await loadResolveCache(file);
  if (state.cached !== null && state.cached.key === resolutionKey(root, manifest, state.cached.cargo, indexed)) {
    return state.cached.cargo;
  }
  const lockFile = assertLockFilePath(join(directory, 'resolve.lock'));
  const parentBeforeLock = await observeCacheParent(directory);
  const lock = await acquireCargoResolveLock(lockFile, boundMs);
  try {
    // Another worker may have populated it while this worker waited.
    state.cached = await loadResolveCache(file);
    let inputs = state.cached?.cargo ?? null;
    for (let attempt = 0; attempt < 3; attempt += 1) {
      const before = resolutionKey(root, manifest, inputs, indexed);
      if (state.cached?.key === before) return state.cached.cargo;
      const knownFiles = resolutionFiles(root, manifest, inputs, indexed);
      // A filesystem timestamp, not a sandbox's wall clock: a newly
      // discovered external input edited during this flight requires replay.
      await writeFile(lockFile, '');
      const started = (await stat(lockFile)).mtimeMs;
      const metadata = await resolveCargoMetadata(manifest, root, boundMs);
      const cargo = cargoFromMetadata(metadata);
      // Capture the published key before validation. Reading it afterwards
      // could pair a post-edit key with Cargo's pre-edit answer.
      const key = resolutionKey(root, manifest, cargo, indexed);
      let changed = before !== resolutionKey(root, manifest, inputs, indexed);
      for (const added of resolutionFiles(root, manifest, cargo, indexed)) {
        if (knownFiles.has(added)) continue;
        try {
          if ((await stat(added)).mtimeMs >= started) changed = true;
        } catch (error) {
          if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT')) throw error;
        }
      }
      // A target that appeared or vanished while Cargo read the tree, and was back as it was before the key was
      // taken, leaves no trace in the key: the directory that holds it does. Each directory Cargo discovers targets
      // in, and each that holds a known target path, changed during the flight replays it.
      for (const directory of targetDirectories(root, cargo, indexed)) {
        try {
          if ((await stat(directory)).mtimeMs >= started) changed = true;
        } catch (error) {
          if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT')) throw error;
        }
      }
      // A target Cargo answered with that is gone before the key is taken (a root `build.rs` or `src/lib.rs` that came
      // and went) would key its answer under the tree without it: answered again, it leaves the new answer.
      const answered = new Set((inputs?.local ?? []).flatMap((pkg) => pkg.sources));
      for (const source of cargo.local.flatMap((pkg) => pkg.sources)) {
        if (!answered.has(source) && !existsSync(source)) changed = true;
      }
      if (changed) {
        inputs = cargo;
        continue;
      }
      const temporary = `${file}.${process.pid}.${randomUUID()}.tmp`;
      const parentAtTmpOpen = await observeCacheParent(directory);
      try {
        await writeFile(temporary, `${key}\n${JSON.stringify(metadata)}\n`);
        await rename(temporary, file);
      } catch (error) {
        const parentAfterFailure = await observeCacheParent(directory);
        const cause = error instanceof Error ? error.message : String(error);
        throw new Error(
          `Cargo resolution cache publication failed: ${JSON.stringify({ directory, lockFile, temporary, parentBeforeLock, parentAtTmpOpen, parentAfterFailure })}; ${cause}`,
          { cause: error },
        );
      } finally {
        await rm(temporary, { force: true });
      }
      state.cached = { key, cargo };
      return cargo;
    }
    throw new Error('Cargo resolution inputs kept changing during three consecutive locked offline queries');
  } finally {
    await lock.release();
  }
}

/** A failed acquisition names the lock, elapsed wait, and the reaped waiter. */
export class CargoResolveLockError extends Error {
  constructor(
    readonly lockFile: LockFilePath,
    readonly boundMs: number,
    readonly waitedMs: number,
    readonly waiterPid: number | undefined,
  ) {
    super(
      `waited ${waitedMs}ms for the Cargo resolve lock ${lockFile} (bound ${boundMs}ms; holder pid unknown); ` +
        `killed and reaped lock waiter pid ${waiterPid ?? 'unavailable'} because an unbounded wait hangs project-graph construction`,
    );
    this.name = 'CargoResolveLockError';
  }
}

/** What the child that waits for the Cargo resolve lock is called when something is told of it. */
const LOCK_WAITER = 'the Cargo resolve lock waiter';

/**
 * The pinned Nx binding has only blocking acquisition. Isolate that syscall in
 * one child per cold flight so the caller's deadline can kill and reap it.
 * Closing stdin releases a successful lease; warm cache reads spawn no child.
 */
export function acquireCargoResolveLock(
  lockFile: LockFilePath,
  boundMs: number,
): Promise<{ readonly pid: number; release(): Promise<void> }> {
  const nativeModule = createRequire(import.meta.url).resolve('nx/src/native/index.js');
  const program = [
    `const { FileLock } = require(${JSON.stringify(nativeModule)});`,
    `const lock = new FileLock(${JSON.stringify(lockFile)});`,
    'lock.lock();',
    "process.stdout.write('locked\\n');",
    'process.stdin.resume();',
    "process.stdin.on('end', () => { lock.unlock(); process.exit(0); });",
  ].join('\n');
  // The public ES2022 library API requires the constructor form, not Promise.withResolvers.
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: settled by the boundMs timer armed inside it, which ends the lock waiter as CargoResolveLockError
  return new Promise((settle, reject) => {
    const started = performance.now();
    const child = spawn(process.execPath, ['--eval', program], {
      detached: process.platform !== 'win32',
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    let acquired = false;
    let releasing = false;
    let failure: Error | undefined;
    let stdout = '';
    let stderr = '';
    const fail = (error: Error): void => {
      failure ??= error;
      killCargoChild(child, LOCK_WAITER);
    };
    const timer = setTimeout(
      () => fail(new CargoResolveLockError(lockFile, boundMs, Math.ceil(performance.now() - started), child.pid)),
      boundMs,
    );
    // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: the waiter's close after the boundMs timer above settled or killed it; a killed child's close follows its SIGKILL
    const closed = new Promise<void>((finish) => {
      child.on('close', (code, signal) => {
        clearTimeout(timer);
        cargoChildren.delete(child);
        if (cargoChildren.size === 0) {
          process.removeListener('exit', killCargoChildren);
          removeCargoSignalHandlers();
        }
        if (failure === undefined && (!releasing || code !== 0)) {
          failure = new Error(
            `Cargo resolve lock ${lockFile} waiter pid ${child.pid} exited (${signal ?? code}): ${stderr.trim()}`,
          );
        }
        if (!acquired) reject(failure);
        finish();
      });
    });
    child.stdout.setEncoding('utf8');
    child.stderr.setEncoding('utf8');
    child.stdout.on('data', (chunk: string) => {
      stdout += chunk;
      if (failure !== undefined || acquired || stdout !== 'locked\n') return;
      const waitedMs = Math.ceil(performance.now() - started);
      if (waitedMs >= boundMs) {
        fail(new CargoResolveLockError(lockFile, boundMs, waitedMs, child.pid));
        return;
      }
      if (child.pid === undefined) {
        fail(new Error(`Cargo resolve lock ${lockFile} acquired without a child pid`));
        return;
      }
      acquired = true;
      clearTimeout(timer);
      settle({
        pid: child.pid,
        release: async () => {
          releasing = true;
          child.stdin.end();
          await closed;
          if (failure !== undefined) throw failure;
        },
      });
    });
    child.stderr.on('data', (chunk: string) => {
      stderr += chunk;
    });
    child.on('error', fail);
    child.stdin.on('error', fail);
    child.stdout.on('error', fail);
    child.stderr.on('error', fail);
    if (cargoChildren.size === 0) ownCargoChildren();
    cargoChildren.set(child, LOCK_WAITER);
  });
}

async function resolveCargoMetadata(
  manifestPath: string,
  cwd: string,
  boundMs: number = CARGO_RESOLVE_BOUND_MS,
): Promise<CargoMetadata> {
  const stdout = await runCargo(
    ['metadata', '--format-version', '1', '--locked', '--offline', '--manifest-path', manifestPath],
    cwd,
    boundMs,
  );
  const metadata = parseCargoMetadata(stdout);
  metadata.workspace_root = await realpath(metadata.workspace_root);
  const members = new Set(metadata.workspace_members);
  // Sequential: the metadata flight owns every Cargo process it starts,
  // including the one-time governing-workspace lookups for path dependencies.
  for (const pkg of metadata.packages) {
    if (pkg.source !== null) continue;
    pkg.manifest_path = await realpath(pkg.manifest_path);
    for (const target of pkg.targets) target.src_path = await realpath(target.src_path);
    pkg.governing_manifest_path = members.has(pkg.id)
      ? join(metadata.workspace_root, 'Cargo.toml')
      : await realpath(
          (
            await runCargo(
              ['locate-project', '--workspace', '--manifest-path', pkg.manifest_path, '--message-format', 'plain'],
              cwd,
              boundMs,
            )
          ).trim(),
        );
  }
  return metadata;
}

export async function hashCargoPathInputs(
  manifestPath: string,
  workspaceRoot: string,
  options?: CargoPathInputsOptions,
): Promise<string> {
  const root = await realpath(workspaceRoot);
  const cargo = await readCargoResolve(manifestPath, root);
  return hashCargoInputs(cargo, root, options);
}

/** Computes the `cargo-path-inputs-v2` digest over a resolved Cargo workspace without running Cargo. */
export async function hashCargoInputs(
  cargo: CargoResolve,
  workspaceRoot: string,
  options?: CargoPathInputsOptions,
): Promise<string> {
  const root = await realpath(workspaceRoot);
  const members = options?.closure === undefined ? undefined : await dependencyClosure(cargo, resolve(options.closure));
  type InputRole = 'manifest' | 'workspace' | 'ancestor' | 'target' | 'file' | 'link' | 'include';
  const inputKey = (pkg: LocalCargoPackage, role: InputRole, path: string) =>
    JSON.stringify([pkg.name, pkg.version, role, path.split(sep).join('/')]);
  const directories = new Map<string, LocalCargoPackage>();
  interface FileInput {
    readonly file: string;
    readonly key: string;
    readonly order: number;
  }
  const files = new Map<string, FileInput>();
  const compareInputs = (left: FileInput, right: FileInput) =>
    left.key < right.key ? -1 : left.key > right.key ? 1 : left.order - right.order;
  const ancestors = new Set<string>();
  const links = new Map<string, { key: string; target: string }>();
  const packageSources: { file: string; key: string }[] = [];
  // Read shared bytes once. The smallest declared identity makes multiple owners
  // deterministic without using a consuming checkout's mount path as an input.
  const includeFile = (file: string, key: string): FileInput | undefined => {
    const prior = files.get(file);
    if (prior !== undefined && key >= prior.key) return undefined;
    // Rekeying must retain the old Map insertion order for equal v2 identities.
    const input = { file, key, order: prior?.order ?? files.size };
    files.set(file, input);
    return input;
  };
  const packages = [...cargo.local].sort((left, right) =>
    left.name < right.name
      ? -1
      : left.name > right.name
        ? 1
        : left.version < right.version
          ? -1
          : left.version > right.version
            ? 1
            : 0,
  );
  for (const pkg of packages) {
    if (members !== undefined && !members.has(pkg.id)) continue;
    const directory = pkg.directory;
    if (!options?.includeWorkspace) {
      const fromRoot = relative(root, directory);
      const fromCargo = relative(cargo.root, directory);
      if (
        fromRoot !== '..' &&
        !fromRoot.startsWith(`..${sep}`) &&
        !isAbsolute(fromRoot) &&
        fromCargo !== '..' &&
        !fromCargo.startsWith(`..${sep}`) &&
        !isAbsolute(fromCargo) &&
        !fromRoot.split(sep).includes('node_modules')
      )
        continue;
    }
    directories.set(directory, pkg);
    includeFile(pkg.manifest, inputKey(pkg, 'manifest', 'Cargo.toml'));
    includeFile(pkg.governingManifest, inputKey(pkg, 'workspace', 'Cargo.toml'));
    for (const [index, file] of pkg.sources.entries())
      packageSources.push({ file, key: inputKey(pkg, 'target', String(index)) });
    for (
      let ancestor = dirname(directory), depth = 1;
      !ancestors.has(ancestor);
      ancestor = dirname(ancestor), depth += 1
    ) {
      ancestors.add(ancestor);
      for (const name of CARGO_ANCESTOR_INPUTS) {
        const file = join(ancestor, name);
        if (statSync(file, { throwIfNoEntry: false })?.isFile()) {
          includeFile(await realpath(file), inputKey(pkg, 'ancestor', `${depth}/${name}`));
        }
      }
    }
  }
  const ignored = gitIgnoredBeneath([...directories.keys()]);
  for (const { file, key } of packageSources) if (!ignored(file)) includeFile(file, key);
  const skipped: ReadonlySet<string> = new Set(HASH_SKIPPED_DIRECTORIES);
  const visited = new Set<string>();
  async function walk(directory: string, owner: LocalCargoPackage, within: string): Promise<void> {
    const canonical = await realpath(directory);
    if (visited.has(canonical)) return;
    visited.add(canonical);
    for (const entry of await readdir(canonical, { withFileTypes: true })) {
      if (skipped.has(entry.name)) continue;
      const path = join(canonical, entry.name);
      if (ignored(path)) continue;
      const localPath = within === '' ? entry.name : `${within}/${entry.name}`;
      if (entry.isSymbolicLink())
        links.set(path, { key: inputKey(owner, 'link', localPath), target: await readlink(path) });
      const info = entry.isSymbolicLink() ? await lstat(await realpath(path)) : entry;
      if (info.isDirectory()) {
        await walk(path, owner, localPath);
      } else if (
        info.isFile() &&
        (entry.name.endsWith('.rs') ||
          entry.name === 'Cargo.toml' ||
          ((within === '.cargo' || within.endsWith('/.cargo')) &&
            (entry.name === 'config' || entry.name === 'config.toml')))
      ) {
        includeFile(await realpath(path), inputKey(owner, 'file', localPath));
      }
    }
  }
  for (const [directory, owner] of directories) await walk(directory, owner, '');
  interface SourceScan {
    readonly directory: string;
    readonly owner: LocalCargoPackage;
    readonly sources: readonly string[];
    readonly found: Map<string, CompiledCargoInput>;
  }
  const scans = new Map<string, SourceScan>();
  const groups = new Map<string, SourceScan[]>();
  for (const [directory, owner] of directories) {
    const scan: SourceScan = { directory, owner, sources: [...compiledSourceFiles(directory)], found: new Map() };
    for (const source of scan.sources) scans.set(source, scan);
    // Equal package identities can interleave, so their discovery shares one boundary.
    const prefix = `${JSON.stringify([owner.name, owner.version]).slice(0, -1)},`;
    const group = groups.get(prefix);
    if (group === undefined) groups.set(prefix, [scan]);
    else group.push(scan);
  }
  const scheduled = [...files.values()].sort(compareInputs);
  const hash = createHash('sha256');
  hash.update('cargo-path-inputs-v2\0');
  for (const { key, target } of [...links.values()].sort((left, right) =>
    left.key < right.key ? -1 : left.key > right.key ? 1 : 0,
  )) {
    hash.update(key);
    hash.update('\0symlink\0');
    hash.update(target);
    hash.update('\0');
  }
  async function consume(input: FileInput): Promise<void> {
    if (files.get(input.file) !== input) return;
    const bytes = await readFile(input.file);
    const scan = scans.get(input.file);
    if (scan !== undefined) {
      scans.delete(input.file);
      collectCompiledInputs(input.file, includeSpellings(bytes.toString('utf8')), scan.found);
    }
    hash.update(input.key);
    hash.update('\0');
    hash.update(String(bytes.length));
    hash.update('\0');
    hash.update(bytes);
  }
  let next = 0;
  for (const [prefix, group] of [...groups].sort(([left], [right]) => (left < right ? -1 : left > right ? 1 : 0))) {
    // All ordinary sources have a file identity before this package's include identities.
    // Earlier includes may already have consumed a later package's source; only its
    // discovered references survive that boundary, never the source buffer.
    const boundary = `${prefix}"include",`;
    while (next < scheduled.length && scheduled[next].key < boundary) await consume(scheduled[next++]);
    const included: FileInput[] = [];
    for (const scan of group) {
      for (const source of scan.sources) {
        if (!scans.delete(source)) continue;
        // Discovery also visits ignored sources. They have no scheduled identity;
        // if an include alias later names one, preserve the old read-then-hash path.
        collectCompiledInputs(source, includeSpellings(readFileSync(source, 'utf8')), scan.found);
      }
      for (const input of [...scan.found.values()].sort((left, right) =>
        left.file < right.file ? -1 : left.file > right.file ? 1 : 0,
      )) {
        if (ignored(input.file)) continue;
        const accepted = includeFile(
          await realpath(input.file),
          inputKey(scan.owner, 'include', `${relative(scan.directory, input.source)}\0${input.literal}`),
        );
        if (accepted !== undefined) included.push(accepted);
      }
      scan.found.clear();
    }
    for (const input of included.sort(compareInputs)) await consume(input);
    while (next < scheduled.length && scheduled[next].key.startsWith(prefix)) await consume(scheduled[next++]);
  }
  while (next < scheduled.length) await consume(scheduled[next++]);
  return hash.digest('hex');
}

/**
 * What Cargo builds for the local packages under `directory`, as {@link buildClosure} computes it with those packages
 * selected.
 */
export async function dependencyClosure(cargo: CargoResolve, directory: string): Promise<CargoClosure> {
  const base = await realpath(directory);
  const selected = localPackagesUnder(cargo.local, base).map((pkg) => pkg.id);
  if (selected.length === 0) throw new Error(`no local Cargo package lies under ${directory}`);
  return buildClosure(cargo, selected);
}

/**
 * Whether git ignores a path beneath one of the package directories. A
 * package whose own directory is ignored (an installed dependency, say) keeps
 * every file, and a directory outside any git repository ignores nothing.
 */
function gitIgnoredBeneath(directories: readonly string[]): (path: string) => boolean {
  const byRepository = new Map<string, string[]>();
  for (const directory of directories) {
    const repository = gitRepository(directory);
    if (repository === undefined) continue;
    const members = byRepository.get(repository) ?? [];
    members.push(directory);
    byRepository.set(repository, members);
  }
  const files = new Set<string>();
  const trees: string[] = [];
  for (const [repository, members] of byRepository) {
    const relativeMembers = members.map((member) => relative(repository, member) || '.');
    // A package whose own directory git ignores is an installed tree, not a source tree with
    // generated files in it. It also stays out of ls-files, which fails outright on a pathspec
    // inside an ignored directory ("directory entry not superset of prefix").
    const ignoredRoots = new Set(gitCheckIgnore(repository, relativeMembers));
    const sourceRoots = relativeMembers.filter((member) => !ignoredRoots.has(member));
    if (sourceRoots.length === 0) continue;
    const installed = [...ignoredRoots].map((member) => join(repository, member));
    // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a local git file listing whose length is its own read of this repository: it asks no remote, and a held index.lock fails it at once rather than waiting, so only the operator's interrupt ends a hung one
    const listing = execFileSync(
      'git',
      [
        ...ISOLATED_GIT_ARGS,
        '--literal-pathspecs',
        '-C',
        repository,
        'ls-files',
        '-z',
        '--others',
        '--ignored',
        '--exclude-standard',
        '--directory',
        '--',
        ...sourceRoots,
      ],
      { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024, stdio: CHILD_STDIO, env: isolatedGitEnv() },
    );
    for (const entry of listing.split('\0')) {
      if (entry.length === 0) continue;
      const path = join(repository, entry);
      if (!entry.endsWith('/')) {
        files.add(path);
      } else if (!installed.some((member) => member === path || member.startsWith(`${path}${sep}`))) {
        // An ignored directory holding a nested installed package leaves that package whole.
        trees.push(path);
      }
    }
  }
  return (path) => files.has(path) || trees.some((tree) => path === tree || path.startsWith(`${tree}${sep}`));
}

/** The members of `paths` (relative to `repository`) that git ignores, own patterns or an ancestor's. */
function gitCheckIgnore(repository: string, paths: readonly string[]): string[] {
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a local git ignore check of the paths on its stdin: it asks no remote, and a held index.lock fails it at once rather than waiting, so only the operator's interrupt ends a hung one
  const result = spawnSync('git', [...ISOLATED_GIT_ARGS, '-C', repository, 'check-ignore', '-z', '--stdin'], {
    input: `${paths.join('\0')}\0`,
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
    env: isolatedGitEnv(),
  });
  // check-ignore answers 1 when nothing is ignored; only 0 carries a listing.
  if (result.status === 1) return [];
  if (result.status !== 0) {
    throw new Error(`git check-ignore in ${repository} failed (${result.status ?? result.signal}): ${result.stderr}`);
  }
  return result.stdout.split('\0').filter((path) => path.length > 0);
}

/** The canonical top level of the git work tree holding `directory`, or undefined outside any repository. */
function gitRepository(directory: string): string | undefined {
  try {
    // The walk compares realpaths, so git's answer is canonicalized the same way.
    return realpathSync(
      // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a local git work-tree lookup: it asks no remote, and a held index.lock fails it at once rather than waiting, so only the operator's interrupt ends a hung one
      execFileSync('git', [...ISOLATED_GIT_ARGS, '-C', directory, 'rev-parse', '--show-toplevel'], {
        encoding: 'utf8',
        stdio: CHILD_STDIO,
        env: isolatedGitEnv(),
      }).trim(),
    );
  } catch (error) {
    if (
      typeof error === 'object' &&
      error !== null &&
      'status' in error &&
      error.status === 128 &&
      'stderr' in error &&
      String(error.stderr).includes('not a git repository')
    )
      return undefined;
    throw error;
  }
}

/** A compiled-in value, with the source spelling that identifies it across checkouts. */
export interface CompiledCargoInput {
  readonly file: string;
  readonly source: string;
  readonly literal: string;
}

// A tokenized literal macro, never text inside a comment or another string.
const INCLUDE_CLOSERS: Readonly<Record<string, string>> = { '(': ')', '[': ']', '{': '}' };
const INCLUDE_STRING = /^"([^"\\\r\n]*)"$/u;
const INCLUDE_RAW_STRING = /^r(#*)"([\s\S]*)"\1$/u;

function* compiledSourceFiles(root: string): Generator<string> {
  const skipped: readonly string[] = HASH_SKIPPED_DIRECTORIES;
  const scan = [root];
  while (scan.length > 0) {
    const current = scan.pop();
    if (current === undefined || !existsSync(current)) continue;
    for (const entry of readdirSync(current, { withFileTypes: true })) {
      const child = join(current, entry.name);
      if (entry.isDirectory()) {
        if (!skipped.includes(entry.name) && !existsSync(join(child, 'Cargo.toml'))) scan.push(child);
      } else if (entry.isFile() && entry.name.endsWith('.rs')) {
        yield child;
      }
    }
  }
}

/** What a source with no include spells. */
const NO_SPELLINGS: readonly string[] = [];

/** The paths a Rust source's text spells as literal include_str!/include_bytes! arguments. */
function includeSpellings(text: string): readonly string[] {
  if (!text.includes('include_')) return NO_SPELLINGS;
  const spellings: string[] = [];
  const tokens = rustTokens(text);
  for (let index = 0; index < tokens.length; index += 1) {
    if (tokens[index]?.text !== 'include_str' && tokens[index]?.text !== 'include_bytes') continue;
    if (tokens[index + 1]?.text !== '!') continue;
    const closing = INCLUDE_CLOSERS[tokens[index + 2]?.text ?? ''];
    const end = tokens[index + 4]?.text === ',' ? index + 5 : index + 4;
    if (closing === undefined || tokens[end]?.text !== closing) continue;
    // Own the spelling before matching: captures (and RegExp's last-match state)
    // must reference path-sized storage, not a view into the decoded source.
    const literal = Buffer.from(tokens[index + 3]?.text ?? '', 'utf8').toString('utf8');
    const path = INCLUDE_STRING.exec(literal)?.[1] ?? INCLUDE_RAW_STRING.exec(literal)?.[2];
    if (path !== undefined && path !== '') spellings.push(path);
  }
  return spellings;
}

/** Records each existing file `source` spells, keeping the smallest declaring source and spelling per file. */
function collectCompiledInputs(
  source: string,
  spellings: readonly string[],
  found: Map<string, CompiledCargoInput>,
): void {
  for (const path of spellings) {
    const file = resolve(dirname(source), path);
    if (statSync(file, { throwIfNoEntry: false })?.isFile()) {
      const prior = found.get(file);
      if (prior === undefined || source < prior.source || (source === prior.source && path < prior.literal)) {
        found.set(file, { file, source, literal: path });
      }
    }
  }
}

/**
 * The Rust sources and Cargo packages of Nx's workspace file index (.gitignore and .nxignore applied, as for every
 * fileset input), canonical and absolute. A graph computation takes a package's sources and nested packages from
 * here, so it lists no directory and probes no path for a manifest.
 */
export interface CargoSourceIndex {
  /** Every `Cargo.toml` in the index, relative to the workspace root. */
  readonly manifests: ReadonlySet<string>;
  /** Every directory holding an indexed `Cargo.toml`. */
  readonly packageDirectories: ReadonlySet<string>;
  /** Nx's content hash of every indexed `.rs` file. */
  readonly rustSources: ReadonlyMap<string, string>;
  /**
   * What Cargo resolution is keyed on from the index: every manifest, and every `.rs` file Cargo makes a target of by
   * its place in a package (`discoveredTargets`), relative to the workspace root.
   */
  readonly resolution: ReadonlySet<string>;
  /** Every workspace-relative file path present in Nx's file index. */
  readonly allFiles?: ReadonlySet<string>;
}

/**
 * The directories whose listing decides which targets Cargo discovers or answered with: each local package's
 * `src/bin`, `examples`, `tests` and `benches`, and the directory of every known target path below them. A package
 * root and its `src` hold a fixed set of target names (`build.rs`, `src/main.rs`, `src/lib.rs`) beside files every
 * edit rewrites, so they are left to the key's existence check.
 */
function targetDirectories(root: string, cargo: CargoResolve, indexed: ReadonlySet<string>): ReadonlySet<string> {
  const listed = new Set<string>();
  for (const pkg of cargo.local) {
    for (const directory of ['src/bin', 'examples', 'tests', 'benches']) listed.add(join(pkg.directory, directory));
  }
  const directories = new Set<string>(listed);
  const known = [
    ...cargo.local.flatMap((pkg) => pkg.sources),
    ...[...indexed].filter((file) => !isManifest(file)).map((file) => resolve(root, file)),
  ];
  for (const source of known) {
    const directory = dirname(source);
    if (isBelowAny(directory, listed)) {
      directories.add(directory);
    }
  }
  return directories;
}

/** Whether `directory` is one of `tops` or below one, by walking its ancestors once. */
function isBelowAny(directory: string, tops: ReadonlySet<string>): boolean {
  for (let current = directory; ; current = dirname(current)) {
    if (tops.has(current)) return true;
    if (dirname(current) === current) return false;
  }
}
function isManifest(file: string): boolean {
  return file === 'Cargo.toml' || file.endsWith('/Cargo.toml');
}

/**
 * A path, relative to its package's directory, that Cargo makes a target of by layout alone (autobins, autotests,
 * autoexamples, autobenches, the build script): adding or removing such a file changes what `cargo metadata` answers
 * even though no manifest changed.
 */
const DISCOVERED_TARGET =
  /^(?:src\/(?:main|lib)\.rs|build\.rs|src\/bin\/[^/]+(?:\.rs|\/main\.rs)|(?:examples|tests|benches)\/[^/]+(?:\.rs|\/main\.rs))$/;

/**
 * The indexed `.rs` files of `sources` (workspace-relative) that Cargo discovers as targets of a package by layout.
 * Cargo scans a package's `src/bin`, `examples`, `tests` and `benches` without regard to manifests nested below, so a
 * file is a target candidate of every package above it, not only of the nearest.
 */
export function discoveredTargets(manifests: ReadonlySet<string>, sources: Iterable<string>): ReadonlySet<string> {
  const packages = new Set<string>();
  for (const manifest of manifests) packages.add(posix.dirname(manifest));
  const targets = new Set<string>();
  for (const source of sources) {
    for (let directory = posix.dirname(source); ; directory = posix.dirname(directory)) {
      if (packages.has(directory)) {
        const relative = directory === '.' ? source : source.slice(directory.length + 1);
        if (DISCOVERED_TARGET.test(relative)) {
          targets.add(source);
          break;
        }
      }
      if (directory === '.') break;
    }
  }
  return targets;
}

/** The resolution index of a fresh native snapshot, for callers that hold no graph's index. */
export function resolutionIndexOf(root: string): ReadonlySet<string> {
  const { WorkspaceContext } = loadWorkspaceNx(root, 'nx/src/native');
  const context = new WorkspaceContext(root, workspaceDataDirectoryForWorkspace(root));
  const manifests: ReadonlySet<string> = new Set<string>(context.glob(['**/Cargo.toml']));
  return new Set<string>([...manifests, ...discoveredTargets(manifests, context.glob(['**/*.rs']))]);
}

/** {@link CargoSourceIndex} of Nx's file data (workspace-relative paths and content hashes) under the canonical `root`. */
export function cargoSourceIndex(root: string, files: Iterable<FileData>): CargoSourceIndex {
  const manifests = new Set<string>();
  const packageDirectories = new Set<string>();
  const rustSources = new Map<string, string>();
  const rustFiles: string[] = [];
  const allFiles = new Set<string>();
  for (const { file, hash } of files) {
    allFiles.add(file);
    if (isManifest(file)) {
      manifests.add(file);
      packageDirectories.add(dirname(join(root, file)));
    } else if (file.endsWith('.rs')) {
      rustSources.set(join(root, file), hash);
      rustFiles.push(file);
    }
  }
  const resolution = new Set([...manifests, ...discoveredTargets(manifests, rustFiles)]);
  return { manifests, packageDirectories, rustSources, resolution, allFiles };
}

/**
 * The include spellings of every Rust source text scanned, by Nx's content hash of that text: a source whose hash is
 * unchanged is not read again. An entry is kept only when the text read hashes to that hash, so a write Nx's index has
 * not seen yet is scanned but never remembered under the hash of the bytes it replaced. Entries leave when no index
 * holds their hash any longer ({@link retainIncludeScans}); nothing expires by time.
 */
const INCLUDE_SCANS_CACHE_VERSION = 1;
const INCLUDE_SCANS_CACHE_FILE = 'cargo-include-scans.json';

const includeScans = new Map<string, readonly string[]>();
const hydratedIncludeScanDirs = new Set<string>();
const hashArrayByRoot = new Map<string, (input: string[]) => string>();
let includeScansDirty = false;

function workspaceHashArray(root: string): (input: string[]) => string {
  let fn = hashArrayByRoot.get(root);
  if (fn === undefined) {
    const native = loadWorkspaceNx(root, 'nx/src/native');
    fn = (input: string[]) => native.hashArray(input);
    hashArrayByRoot.set(root, fn);
  }
  return fn;
}

/** Hydrate persisted Rust include scans for `workspaceRoot` once per process, keeping only hashes in `index`. */
export function hydrateIncludeScans(workspaceRoot: string, index: CargoSourceIndex): void {
  const dir = indexDataDirectory(workspaceRoot);
  if (hydratedIncludeScanDirs.has(dir)) return;
  hydratedIncludeScanDirs.add(dir);
  const held = new Set(index.rustSources.values());
  let parsed: unknown;
  try {
    parsed = JSON.parse(readFileSync(join(dir, INCLUDE_SCANS_CACHE_FILE), 'utf8'));
  } catch {
    return;
  }
  if (!isRecord(parsed) || parsed.version !== INCLUDE_SCANS_CACHE_VERSION || !Array.isArray(parsed.records)) {
    return;
  }
  for (const record of parsed.records) {
    if (!Array.isArray(record) || record.length !== 2) continue;
    const hash: unknown = record[0];
    const spellings: unknown = record[1];
    if (
      typeof hash !== 'string' ||
      !held.has(hash) ||
      !Array.isArray(spellings) ||
      !spellings.every((s): s is string => typeof s === 'string')
    ) {
      continue;
    }
    includeScans.set(hash, spellings);
  }
}

/** Persist content-hash keyed Rust include scans to workspace-data when updated during this graph pass. */
export function persistIncludeScans(workspaceRoot: string): void {
  if (!includeScansDirty) return;
  includeScansDirty = false;
  const dir = indexDataDirectory(workspaceRoot);
  const cachePath = join(dir, INCLUDE_SCANS_CACHE_FILE);
  const temporary = `${cachePath}.${process.pid}.${Date.now()}.tmp`;
  const records: [string, readonly string[]][] = [];
  for (const [hash, spellings] of includeScans) {
    records.push([hash, spellings]);
  }
  try {
    mkdirSync(dir, { recursive: true });
    writeFileSync(temporary, JSON.stringify({ version: INCLUDE_SCANS_CACHE_VERSION, records }), {
      flag: 'wx',
      mode: 0o600,
    });
    renameSync(temporary, cachePath);
  } catch {
    try {
      rmSync(temporary, { force: true });
    } catch {
      // Disposable cache; a failed write only costs a cold scan next run.
    }
  }
}

/** Forgets the scan of every source text `index` no longer holds. */
export function retainIncludeScans(index: CargoSourceIndex): void {
  const held = new Set(index.rustSources.values());
  for (const hash of includeScans.keys()) {
    if (!held.has(hash)) {
      includeScans.delete(hash);
      includeScansDirty = true;
    }
  }
}

function includeSpellingsOf(root: string, source: string, hash: string): readonly string[] {
  const known = includeScans.get(hash);
  if (known !== undefined) return known;
  const text = readFileSync(source, 'utf8');
  const spellings = includeSpellings(text);
  if (workspaceHashArray(root)([text]) === hash) {
    includeScans.set(hash, spellings);
    includeScansDirty = true;
  }
  return spellings;
}

const SCAN_SKIPPED: ReadonlySet<string> = new Set(HASH_SKIPPED_DIRECTORIES);

const rustSourcesByPackageCache = new WeakMap<
  CargoSourceIndex,
  ReadonlyMap<string, readonly (readonly [string, string])[]>
>();

function getRustSourcesByPackage(index: CargoSourceIndex): ReadonlyMap<string, readonly (readonly [string, string])[]> {
  const cached = rustSourcesByPackageCache.get(index);
  if (cached !== undefined) return cached;
  const byPackage = new Map<string, (readonly [string, string])[]>();
  for (const [source, hash] of index.rustSources) {
    let directory = dirname(source);
    for (;;) {
      if (index.packageDirectories.has(directory)) {
        let list = byPackage.get(directory);
        if (list === undefined) {
          list = [];
          byPackage.set(directory, list);
        }
        list.push([source, hash]);
        break;
      }
      if (SCAN_SKIPPED.has(basename(directory))) break;
      const parent = dirname(directory);
      if (parent === directory) break;
      directory = parent;
    }
  }
  rustSourcesByPackageCache.set(index, byPackage);
  return byPackage;
}

/** The indexed Rust sources of the package at `root`, with their hashes: none beneath a nested package or a skipped directory. */
function* packageRustSources(root: string, index: CargoSourceIndex): Generator<readonly [string, string]> {
  if (index.packageDirectories.has(root)) {
    const entries = getRustSourcesByPackage(index).get(root);
    if (entries !== undefined) yield* entries;
    return;
  }
  const prefix = `${root}${sep}`;
  sources: for (const [source, hash] of index.rustSources) {
    if (!source.startsWith(prefix)) continue;
    for (let directory = dirname(source); directory !== root; directory = dirname(directory)) {
      if (index.packageDirectories.has(directory) || SCAN_SKIPPED.has(basename(directory))) continue sources;
    }
    yield [source, hash];
  }
}

/**
 * Existing literal include_str!/include_bytes! files read by this package's Rust sources, as Nx's file index holds
 * them: a generated (ignored) source is its producer's output and keys a consumer through its dependency outputs.
 * One graph owns the memo; runtime hashing consumes the same discovery alongside source bytes. Nested packages own
 * their sources separately. Computed paths remain explicit inputs.
 */
export function compiledInFiles(
  root: string,
  index: CargoSourceIndex,
  cache: Map<string, CompiledCargoInput[]>,
): CompiledCargoInput[] {
  const cached = cache.get(root);
  if (cached !== undefined) return cached;
  const found = new Map<string, CompiledCargoInput>();
  for (const [source, hash] of packageRustSources(root, index)) {
    collectCompiledInputs(source, includeSpellingsOf(root, source, hash), found);
  }
  const files = [...found.values()].sort((left, right) =>
    left.file < right.file ? -1 : left.file > right.file ? 1 : 0,
  );
  cache.set(root, files);
  return files;
}
