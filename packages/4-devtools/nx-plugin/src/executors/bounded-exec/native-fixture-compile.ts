import { type IOType, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { accessSync, constants, existsSync, lstatSync, mkdirSync, readFileSync, realpathSync, statSync } from 'node:fs';
import { cp, readFile, writeFile } from 'node:fs/promises';
import { homedir } from 'node:os';
import path, { delimiter, isAbsolute, join, relative, resolve } from 'node:path';
import { Readable } from 'node:stream';
import { compile_budget } from '@smoothbricks/exec-schedule/pool-kernel';
import { parse as parseToml } from 'smol-toml';
import typia from 'typia';
import { classifyCargoWorkspaceMember } from '../../cargo-workspace.js';
import { DEADLINE_PATIENCE, describeMembersLeft, killProcessGroup, signalProcessGroup } from '../../process-group.js';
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
  type PeakObservationSource,
  recordPeakObservation,
  type WorkloadClass,
} from './pool-admission.js';
import type { InheritedCpuPool } from './pool-environment.js';
import { updateRecord } from './verdict-writer.js';
import { judgeOperationalFailure, judgeRun, taskDirectory } from './verdict.js';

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

/**
 * Canonicalize `targetPath` even when its leaf does not exist yet (e.g., `target/` before first
 * build) by resolving symlinks on the nearest existing ancestor and joining the remaining segments.
 */
function canonicalizePath(targetPath: string): string {
  const abs = resolve(targetPath);
  try {
    return realpathSync(abs);
  } catch {
    const tail: string[] = [];
    let cur = abs;
    for (;;) {
      const parent = path.dirname(cur);
      if (parent === cur) return abs;
      tail.push(path.basename(cur));
      cur = parent;
      if (existsSync(cur)) {
        try {
          const realParent = realpathSync(cur);
          return join(realParent, ...tail.reverse());
        } catch {
          return abs;
        }
      }
    }
  }
}

/** Minimal POSIX shell word splitter supporting single quotes, double quotes, and backslash escapes. */
export function splitShellArgs(command: string): string[] {
  const words: string[] = [];
  let current = '';
  let inToken = false;
  let quote: "'" | '"' | null = null;
  for (let i = 0; i < command.length; i += 1) {
    const ch = command[i];
    if (ch === undefined) break;
    if (quote === "'") {
      if (ch === "'") {
        quote = null;
      } else {
        current += ch;
      }
      continue;
    }
    if (quote === '"') {
      if (ch === '"') {
        quote = null;
      } else if (ch === '\\' && i + 1 < command.length) {
        const next = command[i + 1];
        if (next === '"' || next === '\\' || next === '$' || next === '`') {
          current += next;
          i += 1;
        } else {
          current += ch;
        }
      } else {
        current += ch;
      }
      continue;
    }
    if (ch === "'" || ch === '"') {
      quote = ch;
      inToken = true;
    } else if (ch === '\\' && i + 1 < command.length) {
      current += command[i + 1] ?? '';
      i += 1;
      inToken = true;
    } else if (/\s/.test(ch)) {
      if (inToken) {
        words.push(current);
        current = '';
        inToken = false;
      }
    } else if (ch === ';' || ch === '&' || ch === '|') {
      if (inToken) {
        words.push(current);
        current = '';
        inToken = false;
      }
      if ((ch === '&' || ch === '|') && command[i + 1] === ch) {
        words.push(ch + ch);
        i += 1;
      } else {
        words.push(ch);
      }
    } else {
      current += ch;
      inToken = true;
    }
  }
  if (inToken) words.push(current);
  return words;
}

/** Strip a cargo-zigbuild glibc suffix (`x86_64-unknown-linux-gnu.2.17` -> `x86_64-unknown-linux-gnu`). */
function bareCargoTriple(target: string): string {
  const match = /\.\d+\.\d+$/.exec(target);
  return match === null ? target : target.slice(0, match.index);
}

interface CargoConfigBuildTable {
  readonly 'target-dir'?: string;
  readonly 'build-dir'?: string;
}

interface CargoConfigDocument {
  readonly build?: CargoConfigBuildTable;
}

const isCargoConfigDocument = typia.createIs<CargoConfigDocument>();

interface CargoManifestDoc {
  readonly package?: {
    readonly workspace?: string;
  };
  readonly workspace?: {
    readonly members?: readonly string[];
    readonly exclude?: readonly string[];
  };
}

const isCargoManifestDoc = typia.createIs<CargoManifestDoc>();

function readCargoManifest(manifestPath: string): CargoManifestDoc {
  let text: string;
  try {
    text = readFileSync(manifestPath, 'utf8');
  } catch (error) {
    throw new Error(
      `cannot read Cargo manifest ${manifestPath}: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
  let parsed: unknown;
  try {
    parsed = parseToml(text);
  } catch (error) {
    throw new Error(
      `invalid TOML in Cargo manifest ${manifestPath}: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
  if (!isCargoManifestDoc(parsed)) {
    throw new Error(`malformed [package]/[workspace] section in Cargo manifest ${manifestPath}`);
  }
  return parsed;
}

interface CargoMetadataDoc {
  readonly packages: readonly { readonly name: string }[];
  readonly workspace_root: string;
  readonly target_directory: string;
  readonly build_directory?: string | undefined;
}

const isCargoMetadataDoc = typia.createIs<CargoMetadataDoc>();

interface BinariesMetadataDoc {
  readonly 'rust-build-meta': {
    readonly 'target-directory': string;
    readonly 'non-test-binaries'?: Readonly<
      Record<string, readonly { readonly name: string; readonly kind: string; readonly path: string }[]>
    >;
  };
  readonly 'rust-binaries': Readonly<Record<string, { readonly 'binary-id': string; readonly 'binary-path': string }>>;
}

const isBinariesMetadataDoc = typia.createIs<BinariesMetadataDoc>();

/**
 * Extract `[build] target-dir` and `[build] build-dir` from `.cargo/config` or `.cargo/config.toml`
 * walking upward from Cargo's invocation `cwd` to the filesystem root (plus `CARGO_HOME` as Cargo's
 * lowest-precedence fallback), resolving relative values against the directory containing `.cargo/`.
 * Per Cargo's documented hierarchical rules, when BOTH `.cargo/config` and `.cargo/config.toml` exist
 * in the same directory, extensionless `.cargo/config` wins! Fails closed on unreadable/malformed TOML.
 */
function readCargoConfigDirs(
  cwd: string,
  env: Readonly<NodeJS.ProcessEnv>,
): { readonly targetDir: string | null; readonly buildDir: string | null } {
  let cur = canonicalizePath(cwd);
  let targetDir: string | null = null;
  let buildDir: string | null = null;
  const visitedDirs = new Set<string>();

  const inspectConfigDir = (configDir: string, resolveBase: string): void => {
    const canonConfigDir = canonicalizePath(configDir);
    if (visitedDirs.has(canonConfigDir)) return;
    visitedDirs.add(canonConfigDir);
    // Per Cargo's documented precedence, extensionless `config` takes precedence over `config.toml`.
    for (const filename of ['config', 'config.toml'] as const) {
      const candidate = join(configDir, filename);
      if (!existsSync(candidate)) continue;
      let text: string;
      try {
        text = readFileSync(candidate, 'utf8');
      } catch (error) {
        throw new Error(
          `cannot read Cargo config ${candidate}: ${error instanceof Error ? error.message : String(error)}`,
        );
      }
      let parsed: unknown;
      try {
        parsed = parseToml(text);
      } catch (error) {
        throw new Error(
          `invalid TOML in Cargo config ${candidate}: ${error instanceof Error ? error.message : String(error)}`,
        );
      }
      if (!isCargoConfigDocument(parsed)) {
        throw new Error(`malformed [build] table in Cargo config ${candidate}`);
      }
      const build = parsed.build;
      if (build !== undefined) {
        if (targetDir === null && build['target-dir'] !== undefined && build['target-dir'].trim() !== '') {
          targetDir = resolve(resolveBase, build['target-dir'].trim());
        }
        if (buildDir === null && build['build-dir'] !== undefined && build['build-dir'].trim() !== '') {
          buildDir = resolve(resolveBase, build['build-dir'].trim());
        }
      }
      break;
    }
  };

  for (;;) {
    inspectConfigDir(join(cur, '.cargo'), cur);
    if (targetDir !== null && buildDir !== null) {
      return { targetDir, buildDir };
    }
    const parent = path.dirname(cur);
    if (parent === cur) break;
    cur = parent;
  }

  const cargoHome =
    env.CARGO_HOME !== undefined && env.CARGO_HOME.trim() !== ''
      ? resolve(cwd, env.CARGO_HOME.trim())
      : join(homedir(), '.cargo');
  inspectConfigDir(cargoHome, cargoHome);
  return { targetDir, buildDir };
}

/**
 * Parse explicit CLI `--config <KEY=VALUE|PATH>` overrides (Cargo evaluates them left-to-right,
 * with later flags overriding earlier ones, and relative paths resolved against `cwd`). Fails
 * closed on unreadable config files or unparseable TOML overrides.
 */
function parseCliConfigDirs(
  cwd: string,
  configArgs: readonly string[],
): { readonly targetDir: string | null; readonly buildDir: string | null } {
  let targetDir: string | null = null;
  let buildDir: string | null = null;
  for (const raw of configArgs) {
    const trimmed = raw.trim();
    if (trimmed.length === 0) continue;
    let text: string;
    let resolveBase = cwd;
    let sourceLabel = `--config ${trimmed}`;
    if (trimmed.includes('=')) {
      text = trimmed;
    } else {
      const filePath = resolve(cwd, trimmed);
      sourceLabel = `--config ${filePath}`;
      // Cargo's `config-relative-paths` rule resolves relative paths inside ANY config file
      // (including explicit `--config <path>`) against the parent of the config file's directory
      // (e.g. `repo/.cargo/ci.toml` -> `repo/`).
      resolveBase = path.dirname(path.dirname(filePath));
      try {
        text = readFileSync(filePath, 'utf8');
      } catch (error) {
        throw new Error(`cannot read ${sourceLabel}: ${error instanceof Error ? error.message : String(error)}`);
      }
    }
    let parsed: unknown;
    try {
      parsed = parseToml(text);
    } catch (error) {
      throw new Error(`invalid TOML in ${sourceLabel}: ${error instanceof Error ? error.message : String(error)}`);
    }
    if (!isCargoConfigDocument(parsed)) {
      throw new Error(`malformed [build] table in ${sourceLabel}`);
    }
    const build = parsed.build;
    if (build !== undefined) {
      if (build['target-dir'] !== undefined && build['target-dir'].trim() !== '') {
        targetDir = resolve(resolveBase, build['target-dir'].trim());
      }
      if (build['build-dir'] !== undefined && build['build-dir'].trim() !== '') {
        buildDir = resolve(resolveBase, build['build-dir'].trim());
      }
    }
  }
  return { targetDir, buildDir };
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
 * host/target layout)`. Always emits BOTH build-directory and target-directory locks so callers
 * sharing a target root with different build roots still serialize cleanly. The pool enforces
 * mutual exclusion on these canonical IDs at 0 CPU / 0 RAM without opening Cargo's own lockfile.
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
  locks.add(`cargo-target:${targetDir}:${layout}:${profile}`);
  return [...locks].sort();
}

/**
 * Locate the enclosing Cargo workspace root respecting `package.workspace` explicit routing and
 * `[workspace] members` / `[workspace] exclude` rules (`smol-toml` + Typia validated). Fails closed
 * on unreadable/invalid manifests or ambiguous workspace membership rather than guessing an ancestor.
 */
export function findCargoWorkspaceRoot(startDir: string, workspaceRoot: string): string {
  const stopAt = canonicalizePath(workspaceRoot);
  let cur = canonicalizePath(startDir);
  let foundManifestDir: string | null = null;

  for (;;) {
    const manifest = join(cur, 'Cargo.toml');
    if (existsSync(manifest)) {
      const doc = readCargoManifest(manifest);
      if (foundManifestDir === null) {
        foundManifestDir = cur;
        if (doc.package?.workspace !== undefined && doc.package.workspace.trim() !== '') {
          const explicitWs = canonicalizePath(resolve(cur, doc.package.workspace.trim()));
          const explicitManifest = join(explicitWs, 'Cargo.toml');
          if (!existsSync(explicitManifest)) {
            throw new Error(`package.workspace in ${manifest} points to missing manifest ${explicitManifest}`);
          }
          const explicitDoc = readCargoManifest(explicitManifest);
          if (explicitDoc.workspace === undefined) {
            throw new Error(`package.workspace in ${manifest} points to ${explicitManifest} which has no [workspace]`);
          }
          return explicitWs;
        }
        if (doc.workspace !== undefined) {
          return cur;
        }
      } else if (doc.workspace !== undefined) {
        const relCrate = relative(cur, foundManifestDir).split(path.sep).join('/');
        // Single authority in `cargo-workspace.ts` (`classifyCargoWorkspaceMember`): handles
        // `[workspace] exclude` (rejecting unsupported `**` globs consistently), explicit
        // `[workspace] members` globs, and implicit in-workspace path dependencies.
        const membership = classifyCargoWorkspaceMember(cur, relCrate);
        if (membership === 'excluded') {
          // Excluded crates own their own target directory rather than the outer workspace's.
          return foundManifestDir;
        }
        if (membership === 'member') {
          return cur;
        }
        throw new Error(
          `ambiguous Cargo workspace membership: ${foundManifestDir} is neither a member (direct or path dependency) nor excluded in ${manifest}`,
        );
      }
    }
    if (cur === stopAt) break;
    const parent = path.dirname(cur);
    if (parent === cur) break;
    cur = parent;
  }
  return foundManifestDir ?? stopAt;
}

export interface CargoDirectoryOverrides {
  readonly manifestPath?: string | null | undefined;
  readonly targetDir?: string | null | undefined;
  readonly configArgs?: readonly string[] | undefined;
}

/**
 * Resolve Cargo's effective `(buildDirectory, targetDirectory, cargoRoot)` honoring CLI overrides
 * (`--manifest-path`, `--target-dir`, `--config`), environment overrides (`CARGO_TARGET_DIR`,
 * `CARGO_BUILD_TARGET_DIR`, `CARGO_BUILD_BUILD_DIR`, `CARGO_BUILD_DIR`), `.cargo/config` /
 * `.cargo/config.toml` walked upward from `cwd`, and enclosing Cargo workspace layout without spawning Cargo.
 */
export function resolveCargoDirectories(
  cwd: string,
  workspaceRoot: string,
  env: Readonly<NodeJS.ProcessEnv>,
  overrides?: CargoDirectoryOverrides,
): { readonly buildDirectory: string; readonly targetDirectory: string; readonly cargoRoot: string } {
  const manifestStartDir =
    overrides?.manifestPath !== undefined && overrides.manifestPath !== null && overrides.manifestPath.trim() !== ''
      ? path.dirname(resolve(cwd, overrides.manifestPath))
      : cwd;
  const cargoRoot = findCargoWorkspaceRoot(manifestStartDir, workspaceRoot);
  // Cargo discovers `.cargo/config` / `.cargo/config.toml` walking upward from `cwd`, NOT the manifest dir.
  const configDirs = readCargoConfigDirs(cwd, env);
  const cliConfigDirs =
    overrides?.configArgs !== undefined && overrides.configArgs.length > 0
      ? parseCliConfigDirs(cwd, overrides.configArgs)
      : { targetDir: null, buildDir: null };
  const envTargetDir =
    env.CARGO_TARGET_DIR !== undefined && env.CARGO_TARGET_DIR.trim() !== ''
      ? resolve(cwd, env.CARGO_TARGET_DIR.trim())
      : env.CARGO_BUILD_TARGET_DIR !== undefined && env.CARGO_BUILD_TARGET_DIR.trim() !== ''
        ? resolve(cwd, env.CARGO_BUILD_TARGET_DIR.trim())
        : null;
  const rawTargetDir =
    overrides?.targetDir !== undefined && overrides.targetDir !== null && overrides.targetDir.trim() !== ''
      ? resolve(cwd, overrides.targetDir)
      : (cliConfigDirs.targetDir ?? envTargetDir ?? configDirs.targetDir ?? join(cargoRoot, 'target'));
  const envBuildDir =
    env.CARGO_BUILD_BUILD_DIR !== undefined && env.CARGO_BUILD_BUILD_DIR.trim() !== ''
      ? resolve(cwd, env.CARGO_BUILD_BUILD_DIR.trim())
      : env.CARGO_BUILD_DIR !== undefined && env.CARGO_BUILD_DIR.trim() !== ''
        ? resolve(cwd, env.CARGO_BUILD_DIR.trim())
        : null;
  const rawBuildDir = cliConfigDirs.buildDir ?? envBuildDir ?? configDirs.buildDir ?? rawTargetDir;
  return {
    buildDirectory: canonicalizePath(rawBuildDir),
    targetDirectory: canonicalizePath(rawTargetDir),
    cargoRoot,
  };
}

/** Parse Cargo profile directory, optional `--target`, `--manifest-path`, `--target-dir`, and `--config` overrides. */
export function parseCargoBuildLayout(argsOrCommand: readonly string[] | string): {
  readonly profileDir: string;
  readonly targetTriple: string | null;
  readonly manifestPath: string | null;
  readonly targetDir: string | null;
  readonly configArgs: readonly string[];
} {
  const tokens: readonly string[] = typeof argsOrCommand === 'string' ? splitShellArgs(argsOrCommand) : argsOrCommand;
  let profileDir = 'debug';
  let targetTriple: string | null = null;
  let manifestPath: string | null = null;
  let targetDir: string | null = null;
  const configArgs: string[] = [];
  for (let i = 0; i < tokens.length; i += 1) {
    const token = tokens[i];
    if (token === undefined) continue;
    // Stop scanning flags once a command separator begins a downstream step (e.g. `&& smoo-nx-build-inputs`).
    if (token === '&&' || token === '||' || token === ';') break;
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
    } else if (token === '--manifest-path') {
      const next = tokens[i + 1];
      if (next !== undefined) {
        manifestPath = next;
        i += 1;
      }
    } else if (token.startsWith('--manifest-path=')) {
      manifestPath = token.slice('--manifest-path='.length);
    } else if (token === '--target-dir') {
      const next = tokens[i + 1];
      if (next !== undefined) {
        targetDir = next;
        i += 1;
      }
    } else if (token.startsWith('--target-dir=')) {
      targetDir = token.slice('--target-dir='.length);
    } else if (token === '--config') {
      const next = tokens[i + 1];
      if (next !== undefined) {
        configArgs.push(next);
        i += 1;
      }
    } else if (token.startsWith('--config=')) {
      configArgs.push(token.slice('--config='.length));
    }
  }
  return { profileDir, targetTriple, manifestPath, targetDir, configArgs };
}

export interface RunFlightIdentity {
  readonly costKey: string;
  readonly cwd: string;
  readonly buildDirectory: string;
  readonly targetDirectory: string;
  readonly storeDir: string;
  readonly fixtureCommand: string;
  readonly cargoExecutable?: string | undefined;
  readonly compileEnvHash?: string | undefined;
}

/**
 * Variables that are strictly per-task scheduling/plumbing metadata or display settings and never
 * alter compiled Cargo/build-script outputs. Every OTHER variable in the effective process
 * environment — including arbitrary `cargo:rerun-if-env-changed=VAR` build-script inputs — is
 * hashed into `compileEnvFingerprint` so differing compiled binaries never alias into one flight!
 */
const FLIGHT_ENV_IGNORED = new Set([
  'CARGO_BUILD_JOBS',
  'CARGO_MAKEFLAGS',
  'MAKEFLAGS',
  'BOUNDED_EXEC_CPU_POOL',
  'BOUNDED_EXEC_CPU_TOKENS',
  'BOUNDED_EXEC_FIXTURE_DIR',
  'BOUNDED_EXEC_OWNER_POOL',
  'BOUNDED_EXEC_OWNER_TOKEN',
  'BOUNDED_EXEC_JUNIT',
  'BOUNDED_EXEC_TEMPLATE_DIR',
  'BOUNDED_EXEC_MUTATION_REPORT',
  'NX_TASK_TARGET_PROJECT',
  'NX_TASK_TARGET_TARGET',
  'NX_TASK_TARGET_CONFIGURATION',
  'NX_TASK_HASH',
  'NX_TASK_ARTIFACTS_DIR',
  'SHLVL',
  '_',
  'PWD',
  'OLDPWD',
  'TERM',
  'COLORTERM',
  'NO_COLOR',
  'FORCE_COLOR',
  'CLICOLOR',
  'CLICOLOR_FORCE',
]);

/**
 * Strip per-task scheduling/display metadata from the compiler child environment so the exact
 * environment passed to the spawned compiler matches `compileEnvFingerprint` with zero discrepancy.
 */
export function sanitizeCompileEnv(env: Readonly<NodeJS.ProcessEnv>): NodeJS.ProcessEnv {
  const sanitized: NodeJS.ProcessEnv = {};
  for (const [key, value] of Object.entries(env)) {
    if (value === undefined || FLIGHT_ENV_IGNORED.has(key)) continue;
    sanitized[key] = value;
  }
  return sanitized;
}

/** Deterministic digest of the full sanitized compile/build-script environment so arbitrary build-script env reads never alias flights. */
export function compileEnvFingerprint(env: Readonly<NodeJS.ProcessEnv>): string {
  const entries: [string, string][] = [];
  for (const [key, value] of Object.entries(sanitizeCompileEnv(env))) {
    if (value === undefined) continue;
    entries.push([key, value]);
  }
  entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
  const hash = createHash('sha256').update('compile-env-v2\0');
  for (const [key, value] of entries) {
    hash.update(key).update('=').update(value).update('\0');
  }
  return hash.digest('hex').slice(0, 24);
}

/** Resolve the first executable `cargo` on `env.PATH` (or `env.CARGO`) so wrapped/overlaid toolchains get distinct flights. */
function resolveCargoExecutable(cwd: string, env: Readonly<NodeJS.ProcessEnv>): string {
  const explicit = env.CARGO;
  if (explicit !== undefined && explicit !== '') {
    return canonicalizePath(resolve(cwd, explicit));
  }
  const binary = process.platform === 'win32' ? 'cargo.exe' : 'cargo';
  const realCwd = canonicalizePath(cwd);
  for (const entry of (env.PATH ?? '').split(delimiter)) {
    const dir = entry === '' ? realCwd : resolve(realCwd, entry);
    const candidate = join(dir, binary);
    try {
      const info = statSync(candidate);
      if (!info.isFile()) continue;
      accessSync(candidate, constants.X_OK);
      return realpathSync.native(candidate);
    } catch {
      // Missing or non-executable candidate on PATH; keep scanning.
    }
  }
  return binary;
}

/**
 * Exact run-local singleflight work identity — separate from the reusable cross-run `costKey` —
 * binding resolved directories, `cwd`, `storeDir`, resolved `cargo` binary, compile-affecting
 * environment variables, and exact `fixtureCommand` so two distinct compilations never coalesce.
 */
export function runFlightKey(identity: RunFlightIdentity): string {
  const hash = createHash('sha256')
    .update('flight-v4\0')
    .update(identity.costKey)
    .update('\0')
    .update(canonicalizePath(identity.cwd))
    .update('\0')
    .update(canonicalizePath(identity.buildDirectory))
    .update('\0')
    .update(canonicalizePath(identity.targetDirectory))
    .update('\0')
    .update(canonicalizePath(identity.storeDir))
    .update('\0')
    .update(identity.cargoExecutable ?? '')
    .update('\0')
    .update(identity.compileEnvHash ?? '')
    .update('\0')
    .update(identity.fixtureCommand)
    .digest('hex')
    .slice(0, 24);
  return `precompile:${hash}`;
}

function rewriteJsonPathPrefix(text: string, fromPrefixes: readonly string[], toPrefix: string): string {
  const parsed: unknown = JSON.parse(text);
  return JSON.stringify(parsed, (_key, value: unknown) => {
    if (typeof value !== 'string') return value;
    for (const prefix of fromPrefixes) {
      if (value === prefix) return toPrefix;
      if (value.startsWith(`${prefix}${path.sep}`) || value.startsWith(`${prefix}/`)) {
        return `${toPrefix}${value.slice(prefix.length)}`;
      }
    }
    return value;
  });
}

/**
 * Materialize an invocation-private copy of a completed flight's fixture directory (`cargo-metadata.json`,
 * `binaries-metadata.json`, and any private promoted executables under `final/`), rewriting any embedded
 * `flightDir/final` paths to `targetDir/final` so each consumer owns and cleans up its own directory.
 */
export async function materializePrivateFixtureDir(sourceDir: string, targetDir: string): Promise<void> {
  await cp(sourceDir, targetDir, { recursive: true, force: true });
  const sourceFinal = join(sourceDir, 'final');
  const realSourceFinal = join(canonicalizePath(sourceDir), 'final');
  const fromPrefixes = sourceFinal === realSourceFinal ? [sourceFinal] : [sourceFinal, realSourceFinal];
  const targetFinal = join(targetDir, 'final');
  for (const jsonName of ['cargo-metadata.json', 'binaries-metadata.json'] as const) {
    const filePath = join(targetDir, jsonName);
    if (!existsSync(filePath)) continue;
    const raw = await readFile(filePath, 'utf8');
    await writeFile(filePath, rewriteJsonPathPrefix(raw, fromPrefixes, targetFinal));
  }
  const layoutPath = join(targetDir, 'layout.toml');
  if (existsSync(layoutPath)) {
    let text = await readFile(layoutPath, 'utf8');
    for (const prefix of fromPrefixes) {
      text = text.replaceAll(JSON.stringify(prefix), JSON.stringify(targetFinal));
    }
    await writeFile(layoutPath, text);
  }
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
  /** Optional cancellation signal (e.g. leader socket loss or SIGINT/SIGTERM) that terminates the compile tree. */
  readonly withdrawn?: AbortSignal | undefined;
  /**
   * Optional hook invoked ONLY on a clean successful compile while the Cargo lock grant is still
   * held (e.g. `cargo-zigbuild` snapshotting its artifact + dep-info before another Cargo build can
   * overwrite the shared target directory). Receives the live cancellation `AbortSignal` which stays
   * active until snapshot completion.
   */
  readonly onBeforeRelease?: (signal: AbortSignal) => Promise<void>;
  /** Optional override for tests (replaces child process execution). */
  readonly runCustom?: (env: NodeJS.ProcessEnv) => Promise<{
    readonly exitCode: number;
    readonly signal?: NodeJS.Signals | null;
    readonly peakBytes?: number | null;
    readonly peakSource?: PeakObservationSource;
    readonly timedOut?: boolean;
  }>;
  /** Optional override for tests (replaces `readRunMemory`). */
  readonly readMemoryBytes?: () => Promise<number | null>;
  /** Optional override for tests (replaces `cowshedSubtreeOwner`). */
  readonly subtreeOwner?: SubtreeOwner | null | undefined;
  /** Optional lifecycle notification fired when the spawned waiter/command process emits `exit`. */
  readonly onProcessExit?: (pid: number | undefined) => void;
  /** Optional timer scheduler for deterministic deadline testing; defaults to `setTimeout` / `clearTimeout`. */
  readonly scheduleTimeout?: (fn: () => void, ms: number) => () => void;
}

export interface MeasuredCompileResult {
  readonly ok: boolean;
  readonly exitCode: number;
  readonly signal: NodeJS.Signals | null;
  readonly timedOut: boolean;
  readonly cancelled: boolean;
  readonly error: string | null;
  readonly grantedTokens: number | null;
  readonly wantJobs: number;
  readonly queueWaitMs: number;
  readonly compileMs: number;
  readonly peakBytes: number | null;
  readonly peakSource: PeakObservationSource | null;
  readonly basis: string;
}

function shellEscapeArg(arg: string): string {
  return `'${arg.replaceAll("'", "'\\''")}'`;
}

const defaultScheduleTimeout = (fn: () => void, ms: number): (() => void) => {
  const handle = setTimeout(fn, ms);
  handle.unref();
  return () => clearTimeout(handle);
};

async function runWithWaiterAndSubtree(
  target: MeasuredSpawnTarget,
  cwd: string,
  env: NodeJS.ProcessEnv,
  timeoutMs: number | undefined,
  killAfterMs: number,
  owner: SubtreeOwner | null,
  appendStderr: (chunk: string) => void,
  cancelSignal?: AbortSignal,
  requireOwnerGuard = false,
  onProcessExit?: (pid: number | undefined) => void,
  scheduleTimeout: (fn: () => void, ms: number) => () => void = defaultScheduleTimeout,
): Promise<{
  readonly exitCode: number;
  readonly signal: NodeJS.Signals | null;
  readonly peak: LeafPeak;
  readonly timedOut: boolean;
  readonly cancelled: boolean;
  readonly retireError: string | null;
  readonly outputError: string | null;
  readonly spawnErrorCode?: string;
  readonly spawnErrorMessage?: string;
}> {
  if (cancelSignal?.aborted === true) {
    return {
      exitCode: 130,
      signal: 'SIGTERM',
      peak: { kind: 'unmeasured', reason: 'compile cancelled before start' },
      timedOut: false,
      cancelled: true,
      retireError: null,
      outputError: null,
    };
  }

  const waiter = peakWaiter();
  if (requireOwnerGuard && waiter.kind !== 'waiter') {
    return {
      exitCode: 1,
      signal: null,
      peak: waiter,
      timedOut: false,
      cancelled: false,
      retireError: null,
      outputError: null,
      spawnErrorMessage: `peak-waiter is unavailable (${waiter.reason}) to enforce Cargo lock owner-guard`,
    };
  }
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
    env: requireOwnerGuard ? { ...env, BOUNDED_EXEC_KILL_AFTER_MS: String(killAfterMs) } : env,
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

  let waiterExited = false;
  let stdioClosed = false;
  let forcedStdioCutoff = false;
  let timedOut = false;
  let cancelled = false;
  let retireError: string | null = null;
  let outputError: string | null = null;
  let spawnErrorCode: string | undefined;
  let spawnErrorMessage: string | undefined;
  let cancelTimeout: (() => void) | undefined;
  let termination: Promise<void> | null = null;

  const flushStdout = (): void => {
    if (target.onStdoutLine !== undefined && stdoutBuffer.length > 0) {
      target.onStdoutLine(stdoutBuffer);
      stdoutBuffer = '';
    }
  };

  let resolveExit!: (status: { code: number | null; signal: NodeJS.Signals | null }) => void;
  const exited = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((done) => {
    resolveExit = done;
  });
  let resolveClosed!: () => void;
  const closed = new Promise<void>((done) => {
    resolveClosed = done;
  });

  const cutoffOpenStdio = (cause: string): void => {
    forcedStdioCutoff = true;
    // Output-stream cutoff is distinct from process-retirement failure: when process retirement
    // itself is verified, locks are cleared cleanly while the compile still fails operationally.
    outputError ??= cause;
    appendStderr(`cowshed: ${cause}\n`);
    stdoutBuffer = '';
    if (!stdioClosed) {
      child.stdout?.destroy();
      child.stderr?.destroy();
      stdioClosed = true;
      resolveClosed();
    }
  };

  const terminateTree = (): Promise<void> => {
    if (termination !== null) return termination;
    termination = (async (): Promise<void> => {
      const waiterPid = child.pid;
      if (waiterExited || waiterPid === undefined) return;
      if (requireOwnerGuard && waiterReport !== null) {
        // Signal `peak-waiter` directly: it serializes cancellation with launch (preventing
        // spawn if still attaching, or escalating `SIGTERM -> killAfterMs -> SIGKILL` and
        // running `retireOwnedSubtree()` if already spawned) without guessing a PID-report timeout.
        try {
          process.kill(waiterPid, 'SIGTERM');
        } catch {
          // Waiter already exited.
        }
        const waiterBudgetMs = Math.max(killAfterMs, 0) + 5_000;
        if (!waiterExited) {
          let graceTimer: NodeJS.Timeout | undefined;
          await Promise.race([
            exited,
            new Promise<void>((done) => {
              graceTimer = setTimeout(done, waiterBudgetMs);
              graceTimer.unref();
            }),
          ]);
          clearTimeout(graceTimer);
        }
        // Only if `peak-waiter` itself failed to exit within the escalation grace (never
        // signalling an already-reaped waiter PID): force-kill the waiter so missing guard
        // acknowledgement taints locks in `cpu-pool`.
        if (!waiterExited) {
          retireError ??= 'owner-guard waiter did not exit after cancellation';
          try {
            process.kill(waiterPid, 'SIGKILL');
          } catch {
            // Waiter exited right before SIGKILL.
          }
        }
        return;
      }
      if (process.platform !== 'win32') {
        try {
          signalProcessGroup(waiterPid, 'SIGTERM');
        } catch {
          // Process group already exited.
        }
        if (!waiterExited && killAfterMs > 0) {
          let graceTimer: NodeJS.Timeout | undefined;
          await Promise.race([
            exited,
            new Promise<void>((done) => {
              graceTimer = setTimeout(done, killAfterMs);
              graceTimer.unref();
            }),
          ]);
          clearTimeout(graceTimer);
        }
        try {
          const membersLeft = await killProcessGroup(waiterPid, DEADLINE_PATIENCE, (group) => {
            signalProcessGroup(group, 'SIGKILL');
          });
          if (membersLeft) {
            retireError ??= describeMembersLeft(waiterPid);
          }
        } catch (error) {
          retireError ??= `failed to kill compile process group ${waiterPid}: ${error instanceof Error ? error.message : String(error)}`;
        }
      } else {
        try {
          child.kill('SIGKILL');
        } catch {
          // Already exited.
        }
      }
    })();
    return termination;
  };

  if (timeoutMs !== undefined && timeoutMs > 0) {
    cancelTimeout = scheduleTimeout(() => {
      if (stdioClosed) return;
      timedOut = true;
      if (waiterExited) {
        cutoffOpenStdio(`output stream remained open after process exit (timed out after ${timeoutMs}ms)`);
        return;
      }
      appendStderr(`cowshed: compile timed out after ${timeoutMs}ms; terminating process tree\n`);
      void terminateTree();
    }, timeoutMs);
  }

  const onCancel = (): void => {
    if (stdioClosed) return;
    cancelled = true;
    if (waiterExited) {
      cutoffOpenStdio('output stream remained open after process exit (cancelled)');
      return;
    }
    appendStderr('cowshed: compile cancelled; terminating process tree\n');
    void terminateTree();
  };
  if (cancelSignal !== undefined) {
    if (cancelSignal.aborted) {
      onCancel();
    } else {
      cancelSignal.addEventListener('abort', onCancel, { once: true });
    }
  }

  child.once('error', (error: NodeJS.ErrnoException) => {
    spawnErrorCode = error.code;
    spawnErrorMessage = error.message;
    if (!waiterExited) {
      waiterExited = true;
      resolveExit({ code: 1, signal: null });
    }
    if (!stdioClosed) {
      stdioClosed = true;
      resolveClosed();
    }
  });

  // Observe process `exit` independently of stdio `close`: a surviving detached descendant keeping
  // `stderr` open MUST NOT block waiter exit detection, supervisor retirement, or lock tainting!
  child.once('exit', (code, signal) => {
    if (!waiterExited) {
      waiterExited = true;
      resolveExit({ code, signal });
      onProcessExit?.(child.pid);
    }
  });

  child.once('close', (code, signal) => {
    if (!forcedStdioCutoff) {
      flushStdout();
    }
    if (!waiterExited) {
      waiterExited = true;
      resolveExit({ code, signal });
    }
    if (!stdioClosed) {
      stdioClosed = true;
      resolveClosed();
    }
  });

  let status: { code: number | null; signal: NodeJS.Signals | null };
  // Keep deadline & cancellation armed all the way through stdio `closed` (EOF) so a lingering
  // writer holding stdout/stderr open after exit is cut off cleanly without signalling a dead PID.
  try {
    status = await exited;
    if (termination !== null) {
      await termination;
    }

    let waiterRetiredOk = false;
    // Always verify owned-subtree retirement BEFORE returning/releasing grants!
    if (owner !== null && admissionPromise !== null) {
      const admitted = await admissionPromise;
      if (admitted.kind === 'admitted') {
        const retired = await owner.retire(admitted.handle, killAfterMs);
        if (retired.kind === 'failed') {
          const msg = `could not retire compile subtree: ${retired.detail}`;
          retireError ??= msg;
          appendStderr(`cowshed: ${msg}\n`);
        } else if (retired.kind === 'refused') {
          const msg = `supervisor refused compile subtree retirement (${retired.reason})`;
          retireError ??= msg;
          appendStderr(`cowshed: ${msg}\n`);
        } else {
          waiterRetiredOk = true;
        }
      } else if (admitted.kind === 'refused') {
        const msg = `supervisor refused compile subtree admission (${admitted.reason})`;
        retireError ??= msg;
        appendStderr(`cowshed: ${msg}\n`);
      } else {
        const msg = `compile subtree admission failed: ${admitted.detail}`;
        retireError ??= msg;
        appendStderr(`cowshed: ${msg}\n`);
      }
    } else if (requireOwnerGuard) {
      // Consume the surviving `peak-waiter`'s affirmative retirement verdict instead of blindly
      // signalling a remembered numeric PGID after the waiter already retired its owned tree
      // (`specs/cowshed/11_shell.md:232-240`). Missing evidence fails closed (tainting locks).
      const waiterRetired = waiterReport === null ? null : await waiterReport.ownerRetired;
      if (waiterRetired === null) {
        const msg = 'owner-guard waiter exited without confirming retirement';
        retireError ??= msg;
        appendStderr(`cowshed: ${msg}\n`);
      } else if (!waiterRetired.ok) {
        retireError ??= waiterRetired.reason;
        appendStderr(`cowshed: ${waiterRetired.reason}\n`);
      } else {
        waiterRetiredOk = true;
      }
    }

    if (waiterReport !== null) {
      const waiterRetireErr = await waiterReport.retireFailed;
      if (waiterRetireErr !== null) {
        retireError ??= waiterRetireErr;
        appendStderr(`cowshed: ${waiterRetireErr}\n`);
      }
    }

    // Drain output streams through real EOF under the armed deadline/cancellation policy whenever
    // retirement is verified (for BOTH exit-0 AND nonzero exits so final diagnostics arrive intact).
    // On unverified retirement, timeout, or cancellation, cut off open streams immediately without
    // flushing truncated partial stdout lines.
    const retirementVerified =
      retireError === null &&
      outputError === null &&
      !timedOut &&
      !cancelled &&
      (!requireOwnerGuard || waiterRetiredOk);
    if (retirementVerified) {
      await closed;
    } else if (!stdioClosed) {
      forcedStdioCutoff = true;
      stdoutBuffer = '';
      child.stdout?.destroy();
      child.stderr?.destroy();
      stdioClosed = true;
      resolveClosed();
    }
  } finally {
    cancelTimeout?.();
    cancelSignal?.removeEventListener('abort', onCancel);
  }

  const peak: LeafPeak =
    waiterReport !== null
      ? await waiterReport.peak
      : { kind: 'unmeasured', reason: waiter.kind === 'unmeasured' ? waiter.reason : 'no peak waiter' };

  return {
    exitCode: timedOut ? 124 : cancelled ? 130 : (status.code ?? (status.signal !== null ? 1 : 0)),
    signal: status.signal,
    peak,
    timedOut,
    cancelled,
    retireError,
    outputError,
    spawnErrorCode,
    spawnErrorMessage,
  };
}

/**
 * Shared measured compiler execution helper used by both singleflight native test precompilation
 * and `cargo-zigbuild`:
 * - Reads bounded width observation history from the task/compile `verdict.json` (no second store),
 *   failing closed on unreadable verdicts or unreadable run memory.
 * - Computes `(wantJobs, taggedMemoryModel, floorBytes)` via `estimateMemoryRequest`.
 * - Requests atomic `(lockIds, wantJobs, memory)` from `cpu-pool` so lock-blocked builds hold 0 CPU & 0 RAM.
 * - Runs the compiler inside a dedicated private sub-pool FIFO under `peak-waiter` + `owned-subtree`.
 * - Cancels the compiler on caller abort or parent grant loss, verifies process-group & owned-subtree
 *   retirement, invokes optional `onBeforeRelease` while holding the Cargo lock, closes the sub-pool,
 *   and ONLY THEN releases the `cpu-pool` grant.
 * - Writes updated `verdict.json` with bounded `peakHistory` ONLY on credible, cleanly-retired runs.
 */
export async function runMeasuredCompile(options: RunMeasuredCompileOptions): Promise<MeasuredCompileResult> {
  const killAfterMs = options.killAfterMs ?? DEFAULT_KILL_AFTER_MS;
  const lastPeak = options.verdictDirectory !== undefined ? await readLastPeak(options.verdictDirectory) : null;
  if (lastPeak !== null && !lastPeak.ok) {
    options.appendStderr(`cowshed: ${lastPeak.error}\n`);
    return {
      ok: false,
      exitCode: 1,
      signal: null,
      timedOut: false,
      cancelled: false,
      error: lastPeak.error,
      grantedTokens: null,
      wantJobs: Math.max(1, Math.floor(options.demandJobs)),
      queueWaitMs: 0,
      compileMs: 0,
      peakBytes: null,
      peakSource: null,
      basis: 'unreadable-verdict',
    };
  }
  const history: readonly PeakObservation[] = lastPeak?.ok === true ? lastPeak.history : [];
  const legacyFlatPeakBytes = lastPeak?.ok === true ? lastPeak.legacyFlatPeakBytes : null;

  let memoryBytes: number | null;
  if (options.readMemoryBytes !== undefined) {
    memoryBytes = await options.readMemoryBytes();
  } else {
    const reading = await readRunMemory();
    if (!reading.ok) {
      if (options.inherited !== null) {
        const msg = `cannot read run memory for measured compile: ${reading.error}`;
        options.appendStderr(`cowshed: ${msg}\n`);
        return {
          ok: false,
          exitCode: 1,
          signal: null,
          timedOut: false,
          cancelled: false,
          error: msg,
          grantedTokens: null,
          wantJobs: Math.max(1, Math.floor(options.demandJobs)),
          queueWaitMs: 0,
          compileMs: 0,
          peakBytes: null,
          peakSource: null,
          basis: 'unreadable-memory',
        };
      }
      memoryBytes = null;
    } else {
      memoryBytes = reading.memory.bytes;
    }
  }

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
    withdrawn: options.withdrawn,
  });
  for (const said of parent.said) options.appendStderr(said);
  const queueWaitMs = Date.now() - askedAt;

  if (options.withdrawn?.aborted === true) {
    parent.grant?.release();
    return {
      ok: false,
      exitCode: 130,
      signal: 'SIGTERM',
      timedOut: false,
      cancelled: true,
      error: 'compile cancelled while waiting for cpu-pool grant',
      grantedTokens: null,
      wantJobs: estimate.wantJobs,
      queueWaitMs,
      compileMs: 0,
      peakBytes: null,
      peakSource: null,
      basis: estimate.basis,
    };
  }

  if (parent.refusal !== null) {
    return {
      ok: false,
      exitCode: 1,
      signal: null,
      timedOut: false,
      cancelled: false,
      error: `cowshed: cpu-pool parent pool refused: ${parent.refusal}`,
      grantedTokens: null,
      wantJobs: estimate.wantJobs,
      queueWaitMs,
      compileMs: 0,
      peakBytes: null,
      peakSource: null,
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

  const cancelController = new AbortController();
  const onWithdrawn = (): void => cancelController.abort();
  if (options.withdrawn !== undefined) {
    if (options.withdrawn.aborted) cancelController.abort();
    else options.withdrawn.addEventListener('abort', onWithdrawn, { once: true });
  }
  let releaseRequested = false;
  let grantLost = false;
  if (grant !== null) {
    void grant.closed.then(() => {
      // Orderly pool accounting shutdown (`grant.isShutdown() === true`) ends accounting, NEVER
      // live work (`specs/cowshed/05_gateway.md`). Only unexpected lease loss cancels the compile!
      if (!releaseRequested && !grant.isShutdown()) {
        grantLost = true;
        cancelController.abort();
      }
    });
  }

  let subPool: Awaited<ReturnType<typeof createCpuPool>> | null = null;
  const compileStartedAt = Date.now();
  let exitCode = 1;
  let signal: NodeJS.Signals | null = null;
  let timedOut = false;
  let cancelled = false;
  let peakBytes: number | null = null;
  let peakSource: PeakObservationSource | null = null;
  let spawnError: string | null = null;
  let retireError: string | null = null;
  let outputError: string | null = null;
  let cleanupError: string | null = null;
  let beforeReleaseError: string | null = null;

  try {
    const compileEnv: NodeJS.ProcessEnv = { ...options.env };
    if (grant !== null) {
      subPool = await createCpuPool(grant.tokens, grant.closed, null);
      if (!subPool.ok) {
        cleanupError = `cowshed: cpu pool unavailable: ${subPool.error}`;
        return {
          ok: false,
          exitCode: 1,
          signal: null,
          timedOut: false,
          cancelled: false,
          error: cleanupError,
          grantedTokens: grant.tokens,
          wantJobs: estimate.wantJobs,
          queueWaitMs,
          compileMs: 0,
          peakBytes: null,
          peakSource: null,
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
      cancelled = cancelController.signal.aborted;
      peakBytes = custom.peakBytes ?? null;
      peakSource = custom.peakBytes !== undefined && custom.peakBytes !== null ? (custom.peakSource ?? 'tree') : null;
    } else {
      const owner: SubtreeOwner | null =
        options.subtreeOwner !== undefined
          ? options.subtreeOwner
          : options.env[SUPERVISOR_SOCKET_ENV] !== undefined
            ? cowshedSubtreeOwner(
                options.env[COWSHED_EXECUTABLE_ENV] ?? process.env[COWSHED_EXECUTABLE_ENV] ?? 'cowshed',
              )
            : null;
      const target = options.spawnTarget(compileEnv);
      const requireOwnerGuard =
        grant !== null && grant.ownerToken !== null && options.inherited !== null && process.platform !== 'win32';
      // When holding an exclusive Cargo lock on a parent cpu-pool, attach `peak-waiter` as the
      // surviving direct parent owner-guard BEFORE spawning the compiler (`11_shell.md`).
      if (requireOwnerGuard && grant !== null && grant.ownerToken !== null && options.inherited !== null) {
        compileEnv.BOUNDED_EXEC_OWNER_POOL = options.inherited.socket;
        compileEnv.BOUNDED_EXEC_OWNER_TOKEN = grant.ownerToken;
      }
      const ran = await runWithWaiterAndSubtree(
        target,
        options.cwd,
        compileEnv,
        options.timeoutMs,
        killAfterMs,
        owner,
        options.appendStderr,
        cancelController.signal,
        requireOwnerGuard,
        options.onProcessExit,
        options.scheduleTimeout,
      );
      exitCode = ran.exitCode;
      signal = ran.signal;
      timedOut = ran.timedOut;
      cancelled = ran.cancelled;
      retireError = ran.retireError;
      outputError = ran.outputError;
      peakBytes = ran.peak.kind === 'measured' ? ran.peak.bytes : null;
      peakSource = ran.peak.kind === 'measured' ? ran.peak.source : null;
      if (ran.spawnErrorCode === 'ENOENT') {
        spawnError = `ENOENT: ${ran.spawnErrorMessage ?? target.file}`;
      } else if (ran.spawnErrorMessage !== undefined) {
        spawnError = ran.spawnErrorMessage;
      }
      // Report verified retirement (or taint locks on survivors!) BEFORE releasing the grant.
      if (grant !== null && grant.ownerToken !== null) {
        if (retireError !== null) {
          await grant.taintLocks?.(retireError);
        } else if (!grantLost && !grant.isShutdown()) {
          const cleared = await grant.clearOwner?.();
          if (cleared === false) {
            cleanupError ??= 'cpu-pool did not acknowledge owner retirement cleanup';
          }
        }
      }
    }

    // Run `onBeforeRelease` (e.g. private artifact + dep-info snapshot) ONLY on clean success while
    // still holding the Cargo lock AND keeping cancellation / grant-loss authoritative throughout!
    if (cancelController.signal.aborted) {
      cancelled = true;
    }
    if (
      options.onBeforeRelease !== undefined &&
      !timedOut &&
      !cancelled &&
      spawnError === null &&
      retireError === null &&
      outputError === null &&
      exitCode === 0
    ) {
      try {
        await options.onBeforeRelease(cancelController.signal);
      } catch (error) {
        beforeReleaseError = error instanceof Error ? error.message : String(error);
      }
      if (cancelController.signal.aborted) {
        cancelled = true;
      }
    }
  } finally {
    options.withdrawn?.removeEventListener('abort', onWithdrawn);
    try {
      if (subPool?.ok) {
        const closed = await subPool.pool.close();
        if (!closed.ok) {
          cleanupError = `cpu sub-pool did not close cleanly: ${closed.error}`;
          options.appendStderr(`cowshed: ${cleanupError}\n`);
        }
      }
    } finally {
      releaseRequested = true;
      grant?.release();
    }
  }

  const compileMs = Date.now() - compileStartedAt;
  const operationalError =
    spawnError ??
    retireError ??
    outputError ??
    cleanupError ??
    beforeReleaseError ??
    (cancelled ? 'precompile cancelled before completion' : null);
  const ok = !timedOut && !cancelled && operationalError === null && exitCode === 0;
  const grantedJobs = grant?.tokens ?? null;

  // Record bounded observation history in verdict.json ONLY for credible, cleanly-retired passed runs.
  if (options.verdictDirectory !== undefined) {
    mkdirSync(options.verdictDirectory, { recursive: true });
    const credibleObservation =
      ok &&
      peakBytes !== null &&
      peakBytes > 0 &&
      peakSource !== null &&
      peakSource !== 'rusage-fallback' &&
      grantedJobs !== null &&
      grantedJobs >= 1
        ? ({ jobs: grantedJobs, peakBytes, source: peakSource, enforcedJobs: true } as const)
        : null;
    const verdict =
      operationalError !== null
        ? judgeOperationalFailure(exitCode, null, { kind: 'executor', message: operationalError })
        : judgeRun({
            exitCode,
            elapsedMs: compileMs,
            expiry: timedOut ? { kind: 'total', limitMs: options.timeoutMs ?? compileMs } : null,
            report: null,
            noSpace: null,
            lockWaits: [],
            cpuRising: [],
          });
    // Serialize read-latest -> merge -> atomic-write per cost-key directory so concurrent or
    // out-of-order completions sharing a cost key preserve EVERY distinct peak width!
    await updateRecord(options.verdictDirectory, (current) => {
      const latestHistory = current?.peakHistory !== undefined ? current.peakHistory : history;
      const nextHistory = recordPeakObservation(latestHistory, credibleObservation, credibleObservation !== null);
      return {
        task: options.label,
        hash: null,
        verdict,
        ...(grantedJobs !== null
          ? { cpu: { tokens: grantedJobs, want: estimate.wantJobs, waitedMs: queueWaitMs } }
          : {}),
        peakBytes,
        // Always persist explicit `peakHistory` (including `[]`) so a first `rusage-fallback` run is
        // never misclassified as a legacy v1 record on the next read.
        peakHistory: nextHistory,
      };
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
    cancelled,
    error:
      operationalError ??
      (timedOut
        ? `compile timed out after ${options.timeoutMs}ms`
        : cancelled
          ? 'compile cancelled'
          : ok
            ? null
            : `exited with status ${exitCode}`),
    grantedTokens: grantedJobs,
    wantJobs: estimate.wantJobs,
    queueWaitMs,
    compileMs,
    peakBytes,
    peakSource,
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
  /** Optional callback fired once a waiting follower subscribes to the active flight on the pool socket. */
  readonly onFollowerSubscribed?: () => void;
}

export type PrecompileOutcome =
  | {
      readonly kind: 'cached';
      readonly fixtureArtifactsDir: string;
      readonly releaseArtifacts: () => Promise<void>;
    }
  | {
      readonly kind: 'compiled';
      readonly peakBytes: number | null;
      readonly fixtureArtifactsDir: string;
      readonly releaseArtifacts: () => Promise<void>;
    }
  | {
      readonly kind: 'waited';
      readonly fixtureArtifactsDir: string;
      readonly releaseArtifacts: () => Promise<void>;
    }
  | { readonly kind: 'absent'; readonly reason: string }
  | { readonly kind: 'failed'; readonly exitCode: number; readonly error: string; readonly timedOut?: boolean };

/**
 * Validate that a precompile flight produced a complete, reusable artifact bundle (non-empty
 * `cargo-metadata.json` + `binaries-metadata.json` and every promoted/test binary referenced by
 * `binaries-metadata.json` present on disk). Never allows a flight to claim success with missing
 * artifacts and silently fall back to running Cargo under a test-sized grant.
 */
function isWithinDirectory(targetDir: string, candidatePath: string): boolean {
  const normTarget = resolve(targetDir);
  const normCandidate = resolve(normTarget, candidatePath);
  const rel = relative(normTarget, normCandidate);
  return rel !== '' && rel !== '..' && !rel.startsWith(`..${path.sep}`) && !isAbsolute(rel);
}

function isRegularFile(filePath: string): boolean {
  try {
    return lstatSync(filePath).isFile();
  } catch {
    return false;
  }
}

function isRealDirectory(dirPath: string): boolean {
  try {
    return lstatSync(dirPath).isDirectory();
  } catch {
    return false;
  }
}

/**
 * Strictly validate that a precompile flight produced a complete, reusable artifact bundle matching
 * `nextest-binaries.ts`: valid `cargo-metadata.json` (`packages`, `workspace_root`, `target_directory`),
 * valid `binaries-metadata.json` (`rust-build-meta.target-directory` + `rust-binaries` map where every
 * entry names a non-empty `binary-id` and existing `binary-path`, and every `non-test-binaries` entry
 * names `name`, `kind`, and existing `path` within `target-directory`), plus `final/` when `layout.toml`
 * is present. Legitimate empty `rust-binaries: {}` suites are allowed.
 */
function validateReusableFixtureArtifacts(
  dir: string,
): { readonly ok: true } | { readonly ok: false; readonly reason: string } {
  const cargoMetaPath = join(dir, 'cargo-metadata.json');
  const binariesMetaPath = join(dir, 'binaries-metadata.json');
  if (!existsSync(cargoMetaPath)) {
    return { ok: false, reason: `precompile flight produced no cargo-metadata.json in ${dir}` };
  }
  if (!existsSync(binariesMetaPath)) {
    return { ok: false, reason: `precompile flight produced no binaries-metadata.json in ${dir}` };
  }
  let parsedCargo: unknown;
  try {
    const cargoRaw = readFileSync(cargoMetaPath, 'utf8').trim();
    if (cargoRaw.length === 0) {
      return { ok: false, reason: `precompile flight wrote empty cargo-metadata.json in ${dir}` };
    }
    parsedCargo = JSON.parse(cargoRaw);
  } catch (error) {
    return {
      ok: false,
      reason: `precompile flight wrote invalid cargo-metadata.json in ${dir}: ${error instanceof Error ? error.message : String(error)}`,
    };
  }
  if (
    !isCargoMetadataDoc(parsedCargo) ||
    parsedCargo.workspace_root.trim() === '' ||
    parsedCargo.target_directory.trim() === ''
  ) {
    return {
      ok: false,
      reason: `precompile flight wrote malformed cargo-metadata.json (requires packages, workspace_root, target_directory) in ${dir}`,
    };
  }
  let parsedBinaries: unknown;
  try {
    const binRaw = readFileSync(binariesMetaPath, 'utf8').trim();
    if (binRaw.length === 0) {
      return { ok: false, reason: `precompile flight wrote empty binaries-metadata.json in ${dir}` };
    }
    parsedBinaries = JSON.parse(binRaw);
  } catch (error) {
    return {
      ok: false,
      reason: `precompile flight wrote invalid binaries-metadata.json in ${dir}: ${error instanceof Error ? error.message : String(error)}`,
    };
  }
  if (!isBinariesMetadataDoc(parsedBinaries)) {
    return {
      ok: false,
      reason: `precompile flight wrote malformed binaries-metadata.json (requires rust-build-meta.target-directory and rust-binaries) in ${dir}`,
    };
  }
  const hasLayoutToml = existsSync(join(dir, 'layout.toml'));
  const finalDir = join(dir, 'final');
  let allowedBuildDir: string | null = null;
  if (hasLayoutToml && !isRealDirectory(finalDir)) {
    return { ok: false, reason: `precompile flight wrote layout.toml without final/ directory exports in ${dir}` };
  }
  const targetDir = parsedBinaries['rust-build-meta']['target-directory'];
  if (targetDir.trim() === '') {
    return { ok: false, reason: `precompile flight wrote empty rust-build-meta.target-directory in ${dir}` };
  }
  if (canonicalizePath(targetDir) !== canonicalizePath(parsedCargo.target_directory)) {
    return {
      ok: false,
      reason: `precompile flight mismatched target-directory (${targetDir}) vs cargo-metadata.json (${parsedCargo.target_directory})`,
    };
  }
  const cargoBuildDir =
    parsedCargo.build_directory !== undefined && parsedCargo.build_directory.trim() !== ''
      ? parsedCargo.build_directory.trim()
      : null;
  if (hasLayoutToml) {
    let realFlightDir: string;
    let realFinalDir: string;
    try {
      realFlightDir = realpathSync(dir);
      realFinalDir = realpathSync(finalDir);
    } catch (error) {
      return {
        ok: false,
        reason: `precompile flight could not resolve final/ directory in ${dir}: ${error instanceof Error ? error.message : String(error)}`,
      };
    }
    if (!isWithinDirectory(realFlightDir, realFinalDir)) {
      return { ok: false, reason: `precompile flight final/ directory ${realFinalDir} escapes ${realFlightDir}` };
    }
    if (canonicalizePath(targetDir) !== canonicalizePath(finalDir)) {
      return {
        ok: false,
        reason: `precompile flight with layout.toml expected target-directory ${finalDir}, got ${targetDir}`,
      };
    }
    let parsedLayout: unknown;
    try {
      parsedLayout = parseToml(readFileSync(join(dir, 'layout.toml'), 'utf8'));
    } catch (error) {
      return {
        ok: false,
        reason: `precompile flight wrote invalid layout.toml in ${dir}: ${error instanceof Error ? error.message : String(error)}`,
      };
    }
    if (!isCargoConfigDocument(parsedLayout) || parsedLayout.build === undefined) {
      return { ok: false, reason: `precompile flight wrote malformed [build] table in layout.toml in ${dir}` };
    }
    const layoutTargetDir = parsedLayout.build['target-dir']?.trim() ?? '';
    const layoutBuildDir = parsedLayout.build['build-dir']?.trim() ?? '';
    if (layoutTargetDir === '' || canonicalizePath(layoutTargetDir) !== canonicalizePath(finalDir)) {
      return {
        ok: false,
        reason: `precompile flight layout.toml target-dir (${layoutTargetDir}) does not match ${finalDir}`,
      };
    }
    if (layoutBuildDir === '' || !isAbsolute(layoutBuildDir)) {
      return {
        ok: false,
        reason: `precompile flight layout.toml requires an absolute build-dir, got ${JSON.stringify(layoutBuildDir)}`,
      };
    }
    if (cargoBuildDir === null || canonicalizePath(layoutBuildDir) !== canonicalizePath(cargoBuildDir)) {
      return {
        ok: false,
        reason: `precompile flight layout.toml build-dir (${layoutBuildDir}) does not match cargo-metadata.json build_directory (${cargoBuildDir ?? 'missing'})`,
      };
    }
    allowedBuildDir = layoutBuildDir;
  } else if (cargoBuildDir !== null) {
    allowedBuildDir = cargoBuildDir;
  }
  const realRootCache = new Map<string, string | null>();
  const resolveRealRoot = (rootDir: string): string | null => {
    const cached = realRootCache.get(rootDir);
    if (cached !== undefined) return cached;
    try {
      const resolved = realpathSync(rootDir);
      if (!statSync(resolved).isDirectory()) {
        realRootCache.set(rootDir, null);
        return null;
      }
      realRootCache.set(rootDir, resolved);
      return resolved;
    } catch {
      realRootCache.set(rootDir, null);
      return null;
    }
  };
  const checkPhysicalBinary = (
    kindLabel: string,
    rawPath: string,
    allowedRoots: readonly string[],
    requireAbsolute: boolean,
  ): { readonly ok: true } | { readonly ok: false; readonly reason: string } => {
    // Reject parent-traversal (`..`) segments BEFORE any lexical resolution so a symlink alias
    // followed by `..` (e.g. `<root>/alias/../other`) can NEVER resolve lexically to a different
    // file than what the OS opens!
    if (rawPath.split(/[\\/]/).includes('..')) {
      return {
        ok: false,
        reason: `precompile flight ${kindLabel} ${rawPath} contains forbidden parent traversal ('..')`,
      };
    }
    if (requireAbsolute && !isAbsolute(rawPath)) {
      return {
        ok: false,
        reason: `precompile flight ${kindLabel} ${rawPath} must be an absolute path`,
      };
    }
    const matchedRoot = allowedRoots.find((root) => isWithinDirectory(root, rawPath));
    if (matchedRoot === undefined) {
      return {
        ok: false,
        reason: `precompile flight placed ${kindLabel} ${rawPath} outside ${allowedRoots.join(' or ')}`,
      };
    }
    // Preserve symlink components verbatim (zero `..` segments verified above).
    const binPath = isAbsolute(rawPath) ? rawPath : join(matchedRoot, rawPath);
    if (!isRegularFile(binPath)) {
      return { ok: false, reason: `precompile flight missing regular file for ${kindLabel} ${binPath}` };
    }
    const realRoot = resolveRealRoot(matchedRoot);
    if (realRoot === null) {
      return { ok: false, reason: `precompile flight artifact root ${matchedRoot} is not a real directory` };
    }
    let realBin: string;
    try {
      realBin = realpathSync(binPath);
    } catch (error) {
      return {
        ok: false,
        reason: `precompile flight could not resolve ${kindLabel} ${binPath}: ${error instanceof Error ? error.message : String(error)}`,
      };
    }
    if (!isWithinDirectory(realRoot, realBin)) {
      return {
        ok: false,
        reason: `precompile flight ${kindLabel} ${binPath} physically escapes ${realRoot} (resolved ${realBin})`,
      };
    }
    return { ok: true };
  };
  const testBinaryRoots =
    allowedBuildDir !== null && canonicalizePath(allowedBuildDir) !== canonicalizePath(targetDir)
      ? [targetDir, allowedBuildDir]
      : [targetDir];
  const nonTest = parsedBinaries['rust-build-meta']['non-test-binaries'];
  if (nonTest !== undefined) {
    for (const entries of Object.values(nonTest)) {
      for (const entry of entries) {
        if (entry.name.trim() === '' || entry.kind.trim() === '' || entry.path.trim() === '') {
          return { ok: false, reason: `precompile flight wrote malformed non-test-binaries entry in ${dir}` };
        }
        const checked = checkPhysicalBinary('promoted binary', entry.path, [targetDir], false);
        if (!checked.ok) return checked;
      }
    }
  }
  for (const entry of Object.values(parsedBinaries['rust-binaries'])) {
    if (entry['binary-id'].trim() === '' || entry['binary-path'].trim() === '') {
      return {
        ok: false,
        reason: `precompile flight wrote rust-binaries entry with empty binary-id or binary-path in ${dir}`,
      };
    }
    const checked = checkPhysicalBinary('test binary', entry['binary-path'], testBinaryRoots, true);
    if (!checked.ok) return checked;
  }
  return { ok: true };
}

/**
 * Run-scoped socket singleflight per-crate precompilation for `nativeTest` leaves running
 * under an Nx run's `cpu-pool`.
 *
 * - Singleflight coordination lives inside the `cpu-pool` server (`join-flight` / `complete-flight`):
 *   zero lock polling, zero PID lockfiles, zero success-only `done` stamps.
 * - Waiting followers hold 0 CPU tokens and 0 memory and receive the terminal result immediately
 *   over the socket on leader completion, failure, or leader death.
 * - Run-local `flightKey` (binding resolved directories, `cwd`, `storeDir`, resolved `cargo`,
 *   compile-affecting environment variables, and exact `fixtureCommand`) is kept distinct from the
 *   cross-run `costKey` (`stableCompileCostKey`).
 * - Compiled fixture artifacts (including private promoted executables under `<flightDir>/final`)
 *   are validated before completing the flight and materialized into each consumer's own private
 *   `BOUNDED_EXEC_FIXTURE_DIR`, so no consumer ever runs Cargo under a test-sized grant.
 */
export async function precompileNativeTestOnce(options: PrecompileNativeTestOptions): Promise<PrecompileOutcome> {
  const workspaceRoot = options.workspaceRoot ?? options.cwd;
  const layout = parseCargoBuildLayout(options.cargoArgs);
  let dirs: ReturnType<typeof resolveCargoDirectories>;
  try {
    dirs = resolveCargoDirectories(options.cwd, workspaceRoot, options.env, {
      manifestPath: layout.manifestPath,
      targetDir: layout.targetDir,
      configArgs: layout.configArgs,
    });
  } catch (error) {
    return {
      kind: 'failed',
      exitCode: 1,
      error: error instanceof Error ? error.message : String(error),
    };
  }
  const sanitizedEnv = sanitizeCompileEnv(options.env);
  const toolchain = toolchainIdentityFromEnv(sanitizedEnv);
  const costKey = stableCompileCostKey({
    workspaceRoot,
    cargoRoot: dirs.cargoRoot,
    compileArgs: options.cargoArgs,
    target: layout.targetTriple ?? undefined,
    profile: layout.profileDir,
    toolchain,
  });
  const flightKey = runFlightKey({
    costKey,
    cwd: options.cwd,
    buildDirectory: dirs.buildDirectory,
    targetDirectory: dirs.targetDirectory,
    storeDir: options.storeDir,
    cargoExecutable: resolveCargoExecutable(options.cwd, sanitizedEnv),
    compileEnvHash: compileEnvFingerprint(sanitizedEnv),
    fixtureCommand: options.fixtureCommand,
  });
  const label =
    options.taskId !== undefined ? `${options.taskId}:precompile` : `native-test:${options.cargoArgs.join(' ')}`;

  const joined = await joinCpuPoolFlight(
    options.inherited,
    flightKey,
    label,
    options.withdrawn,
    undefined,
    options.onFollowerSubscribed,
  );
  if (joined.kind === 'absent') {
    return { kind: 'absent', reason: joined.reason };
  }
  if (joined.kind === 'refused') {
    return { kind: 'failed', exitCode: 1, error: joined.reason };
  }
  if (joined.kind === 'shutdown') {
    return { kind: 'failed', exitCode: 1, error: 'cpu-pool shut down before flight completed' };
  }
  if (joined.kind === 'result') {
    if (joined.flightDir !== undefined && joined.releaseArtifacts !== undefined) {
      const validated = validateReusableFixtureArtifacts(joined.flightDir);
      if (!validated.ok) {
        await joined.releaseArtifacts();
        return { kind: 'failed', exitCode: 1, error: validated.reason };
      }
      return joined.waited
        ? { kind: 'waited', fixtureArtifactsDir: joined.flightDir, releaseArtifacts: joined.releaseArtifacts }
        : { kind: 'cached', fixtureArtifactsDir: joined.flightDir, releaseArtifacts: joined.releaseArtifacts };
    }
    if (joined.outcome.status === 'failed') {
      return { kind: 'failed', exitCode: joined.outcome.exitCode, error: joined.outcome.error };
    }
    return { kind: 'failed', exitCode: 1, error: 'precompile flight succeeded without a pool-owned artifact dir' };
  }

  // Elected leader: execute the measured compile into the pool-owned `joined.flightDir`, tear down
  // and release CPU/lock grants BEFORE notifying followers!
  const flightDir = joined.flightDir;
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

  // Cancel detached compiler if either the caller withdraws OR the leader socket closes unexpectedly.
  const leaderCancel = new AbortController();
  const onWithdrawn = (): void => leaderCancel.abort();
  if (options.withdrawn !== undefined) {
    if (options.withdrawn.aborted) leaderCancel.abort();
    else options.withdrawn.addEventListener('abort', onWithdrawn, { once: true });
  }
  let completionStarting = false;
  void joined.closed.then(() => {
    // Orderly accounting shutdown (`joined.isShutdown()`) never cancels an in-flight compile (`05_gateway.md`).
    if (!completionStarting && !joined.isShutdown()) {
      leaderCancel.abort();
    }
  });

  let terminal: FlightOutcome = { status: 'failed', exitCode: 1, error: 'precompile did not finish' };
  let compiledPeakBytes: number | null = null;
  let timedOut = false;

  try {
    // Never delete or recreate `flightDir` on the client side: the `cpu-pool` server already
    // allocated this fresh pool-owned directory and owns failure/shutdown cleanup.
    const baseEnv: NodeJS.ProcessEnv = {
      ...sanitizedEnv,
      [FIXTURE_DIRECTORY_ENV]: flightDir,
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
      withdrawn: leaderCancel.signal,
      // Validate complete reusable artifact bundle WHILE still holding the compile grant and BEFORE
      // persisting a passed verdict or training `peakHistory`!
      onBeforeRelease: async (signal) => {
        if (signal.aborted) {
          throw new Error('precompile cancelled before artifact validation');
        }
        const validated = validateReusableFixtureArtifacts(flightDir);
        if (!validated.ok) {
          throw new Error(validated.reason);
        }
      },
      spawnTarget: () => ({
        file: '/bin/sh',
        args: ['-c', options.fixtureCommand],
      }),
      ...(runCompileMeasured !== undefined
        ? {
            runCustom: (compileEnv) => runCompileMeasured(compileEnv, flightDir),
          }
        : runCompile !== undefined
          ? {
              runCustom: async (compileEnv) => ({ exitCode: await runCompile(compileEnv, flightDir) }),
            }
          : {}),
    });

    compiledPeakBytes = result.peakBytes;
    timedOut = result.timedOut;
    terminal = result.ok
      ? { status: 'succeeded' }
      : {
          status: 'failed',
          exitCode: result.exitCode !== 0 ? result.exitCode : 1,
          error: result.error ?? `precompile exited with status ${result.exitCode}`,
        };
  } catch (error) {
    terminal = {
      status: 'failed',
      exitCode: 1,
      error: error instanceof Error ? error.message : String(error),
    };
  } finally {
    options.withdrawn?.removeEventListener('abort', onWithdrawn);
    completionStarting = true;
  }

  const ack = await joined.complete(terminal);
  if (!ack.ok && ack.shutdown !== true) {
    await joined.releaseArtifacts();
    return {
      kind: 'failed',
      exitCode: terminal.status === 'failed' ? terminal.exitCode : 1,
      error: terminal.status === 'failed' ? `${terminal.error}; ${ack.reason}` : ack.reason,
      timedOut,
    };
  }

  if (terminal.status === 'succeeded') {
    const validated = validateReusableFixtureArtifacts(flightDir);
    if (!validated.ok) {
      await joined.releaseArtifacts();
      return { kind: 'failed', exitCode: 1, error: validated.reason, timedOut };
    }
    return {
      kind: 'compiled',
      peakBytes: compiledPeakBytes,
      fixtureArtifactsDir: flightDir,
      releaseArtifacts: joined.releaseArtifacts,
    };
  }
  await joined.releaseArtifacts();
  return { kind: 'failed', exitCode: terminal.exitCode, error: terminal.error, timedOut };
}
