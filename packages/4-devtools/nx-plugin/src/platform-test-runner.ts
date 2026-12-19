/**
 * Cross-platform test manifest planner and lightweight native executor.
 *
 * Exported as `@smoothbricks/nx-plugin/platform-test-runner` so both `smoo`-managed
 * CI/publish workflows and local or remote native verification
 * execute the exact same planning and execution code:
 *
 *  1. Linux producer phase (`planPlatformTestManifest`):
 *     Inspects the workspace project graph + collected platform outputs and emits a
 *     deterministic `platform-test-manifest.json` naming:
 *       - cross-compiled `cargo-nextest` archives (`.cache/nextest/archive-<triple>.tar.zst`)
 *       - regular TypeScript / Bun / Node platform test targets (`napi-test`,
 *         `launcher-test`, `cache-advisor-test`, etc.) that exercise prebuilt native
 *         addons or CLIs without invoking compilers or an Nx daemon
 *       - Mach-O / ELF binary verification checks (`file`, `otool -L`, `codesign --verify`)
 *
 *  2. Native test-runtime phase (`runPlatformTestManifest`):
 *     Runs inside the repo's `outputs.testRuntimeProfile` (carrying `bun`, `node`,
 *     `cargo-nextest`, plus any repo-declared `smoo.testRuntime` emulators such as S3
 *     emulators) with zero compilers and zero Nx daemon startup, executing every planned
 *     check and returning a structured `PlatformTestVerdict`.
 */

import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  chmodSync,
  closeSync,
  existsSync,
  lstatSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  readSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import path from 'node:path';
import typia from 'typia';
import { archiveRunnerPlatform, isPlatformCompatible, parseTargetPlatform, platformBase } from './platform-targets.js';

export const PLATFORM_TEST_MANIFEST_FILENAME = 'platform-test-manifest.json';
export const PLATFORM_TEST_CACHE_KEY_PREFIX = 'ptr-v1-';

export type TargetBinaryFormat = 'macho' | 'elf';
export type TargetArch = 'arm64' | 'x64';

export interface PlatformNextestArchiveEntry {
  readonly project: string;
  readonly target: string;
  /** Path to `.tar.zst` archive relative to workspace root. */
  readonly archivePath: string;
  /** Working directory relative to workspace root (default `.`). */
  readonly cwd: string;
  /** Optional nextest tool config path relative to workspace root. */
  readonly toolConfigPath?: string;
  /** Additional arguments forwarded to `cargo-nextest nextest run`. */
  readonly extraArgs?: readonly string[];
  readonly idleTimeoutMs?: number;
  readonly killAfterMs?: number;
  /** Content-addressed remote-cache key for this archive's native pass verdict. */
  readonly cacheKey?: string;
}

export interface PlatformTsTestEntry {
  readonly project: string;
  readonly target: string;
  /** Working directory relative to workspace root. */
  readonly cwd: string;
  /** Shell command to execute (e.g. `bun test ...` or `node ...`). */
  readonly command: string;
  readonly env?: Readonly<Record<string, string>>;
  readonly idleTimeoutMs?: number;
  readonly killAfterMs?: number;
  /** Workspace-relative path to the matched native addon (preserved even if its binary-check is cached). */
  readonly nativeAddonPath?: string;
  /** Content-addressed remote-cache key for this test target's native pass verdict. */
  readonly cacheKey?: string;
}

export interface PlatformGoTestManifestEntry {
  readonly project: string;
  readonly target: string;
  /** Path to `go-tests.json` manifest written by `smoo-nx-go-test-build`, relative to workspace root. */
  readonly manifestPath: string;
  readonly timeoutMs?: number;
  /** Content-addressed remote-cache key for this Go test manifest's native pass verdict. */
  readonly cacheKey?: string;
}

export interface PlatformBinaryCheckEntry {
  /** Binary path relative to workspace root. */
  readonly path: string;
  readonly expectedArch: TargetArch;
  readonly expectedFormat: TargetBinaryFormat;
  /** Optional argv to smoke-execute when running on a matching native host. */
  readonly smokeArgs?: readonly string[];
  /** Content-addressed remote-cache key for this binary check's native pass verdict. */
  readonly cacheKey?: string;
}

export interface PlatformTestManifest {
  readonly version: 1;
  readonly targetTriple: string;
  /** Canonical `<os>-<arch>[@<isa_class>]` platform required by this manifest. */
  readonly targetPlatform?: string;
  readonly targetArch: TargetArch;
  readonly targetFormat: TargetBinaryFormat;
  readonly sourceSha?: string;
  readonly runtimeTag?: string;
  /** Number of items already satisfied by the remote cache during planning. */
  readonly cachedItemCount?: number;
  /** Number of executable test items (nextest/go/ts) already satisfied by remote cache. */
  readonly cachedTestCount?: number;
  readonly nextestArchives: readonly PlatformNextestArchiveEntry[];
  readonly goTestManifests?: readonly PlatformGoTestManifestEntry[];
  readonly tsTests: readonly PlatformTsTestEntry[];
  readonly binaryChecks: readonly PlatformBinaryCheckEntry[];
}

export interface MinimalProjectTargetOptions {
  readonly command?: string;
  readonly cwd?: string;
  readonly env?: Readonly<Record<string, string>>;
  readonly nativeTest?: object | boolean;
  readonly idleTimeoutMs?: number;
  readonly killAfterMs?: number;
}

export interface MinimalProjectTargetMetadata {
  readonly platform?: string;
  readonly runPlatform?: string;
  readonly needsPlatformRunner?: boolean;
  readonly smooTaskKind?: string;
}

export interface MinimalProjectTarget {
  readonly executor?: string;
  readonly options?: MinimalProjectTargetOptions;
  readonly metadata?: MinimalProjectTargetMetadata;
}

export interface MinimalProjectNode {
  readonly root: string;
  readonly targets?: Readonly<Record<string, MinimalProjectTarget>>;
}

export interface PlanPlatformTestManifestInput {
  readonly workspaceRoot: string;
  readonly targetTriple: string;
  readonly projects: Readonly<Record<string, MinimalProjectNode>>;
  /** Project names to include; empty or omitted selects all projects in `projects`. */
  readonly selectedProjects?: readonly string[];
  readonly sourceSha?: string;
  /** Runner OS / environment label folded into per-item cache keys (e.g. `macos-latest`). */
  readonly runtimeTag?: string;
  /** Optional relative paths to cross-built nextest archives to include. */
  readonly nextestArchives?: readonly {
    readonly project: string;
    readonly target?: string;
    readonly archivePath: string;
    readonly cwd?: string;
    readonly toolConfigPath?: string;
    readonly extraArgs?: readonly string[];
  }[];
  /** Optional relative paths to cross-built Go test manifests (`go-tests.json`) to include. */
  readonly goTestManifests?: readonly {
    readonly project: string;
    readonly target?: string;
    readonly manifestPath: string;
  }[];
  /**
   * Optional workspace-relative directories holding materialized platform outputs
   * (e.g. `packages/cowshed/dist/bin/darwin-arm64`) to scan for binary checks.
   */
  readonly binaryRoots?: readonly string[];
}

export interface PlatformTestItemVerdict {
  readonly kind: 'binary-check' | 'nextest-archive' | 'go-test' | 'ts-test';
  readonly id: string;
  readonly ok: boolean;
  readonly durationMs: number;
  readonly exitCode: number | null;
  readonly skipped?: boolean;
  readonly detail?: string;
}

export interface PlatformTestVerdict {
  readonly version: 1;
  readonly ok: boolean;
  readonly targetTriple: string;
  readonly hostPlatform: string;
  readonly hostArch: string;
  readonly durationMs: number;
  readonly items: readonly PlatformTestItemVerdict[];
}

export interface PlatformTestRemoteCacheConfig {
  readonly server: string;
  readonly token?: string;
  readonly timeoutMs?: number;
  readonly concurrency?: number;
}

export interface PrunePlatformTestManifestResult {
  readonly manifest: PlatformTestManifest;
  readonly cacheEnabled: boolean;
  readonly totalItems: number;
  readonly cachedItems: number;
  readonly uncachedItems: number;
}

export interface RunPlatformTestManifestOptions {
  readonly workspaceRoot: string;
  readonly env?: NodeJS.ProcessEnv;
  /** Override host platform/arch/ISA detection (used in unit tests or fleet runners). */
  readonly hostPlatform?: NodeJS.Platform;
  readonly hostArch?: string;
  readonly hostCpu?: string;
  /** Stop immediately on first failing item (default false: run all checks and report full verdict). */
  readonly failFast?: boolean;
  /** Optional path to write JSON verdict report. */
  readonly verdictPath?: string;
  /** Suppress streaming child stdout/stderr (default false). */
  readonly quiet?: boolean;
  /**
   * Allow a manifest carrying binary checks with zero executable tests to pass (default false).
   * Failing closed prevents native verification legs from silently degrading to Mach-O header checks.
   */
  readonly allowBinaryChecksOnly?: boolean;
  /**
   * Remote verdict cache configuration for writeback after each native passing item.
   * Defaults to auto-resolving `NX_SELF_HOSTED_REMOTE_CACHE_SERVER` from `env` / `process.env`.
   * Pass `false` to disable remote cache writes.
   */
  readonly remoteCache?: PlatformTestRemoteCacheConfig | false;
}

const PLATFORM_TS_TEST_TARGETS = new Set([
  'napi-test',
  'launcher-test',
  'cache-advisor-test',
  'native-test',
  'test-native',
]);
const EXCLUDED_TS_TEST_PREFIXES = ['cargo-', 'typecheck', 'lint', 'host-', 'build', 'napi-arm64', 'napi-x64'];

export function parseTargetTripleMeta(triple: string): {
  arch: TargetArch;
  format: TargetBinaryFormat;
  dirName: string;
  os: 'darwin' | 'linux';
  platform: string;
  isaClass?: string;
} {
  const trimmed = triple.trim();
  if (trimmed.startsWith('darwin-') || trimmed.startsWith('linux-')) {
    const parsed = parseTargetPlatform(trimmed);
    const os: 'darwin' | 'linux' = parsed.os === 'darwin' ? 'darwin' : 'linux';
    const arch: TargetArch = parsed.arch === 'arm64' ? 'arm64' : 'x64';
    const format: TargetBinaryFormat = os === 'darwin' ? 'macho' : 'elf';
    const dirName = os === 'darwin' ? `darwin-${arch}` : `linux-${arch}-gnu`;
    return {
      arch,
      format,
      dirName,
      os,
      platform: parsed.canonical,
      ...(parsed.isaClass === undefined ? {} : { isaClass: parsed.isaClass }),
    };
  }
  const atIdx = trimmed.indexOf('@');
  const rawTriple = atIdx === -1 ? trimmed : trimmed.slice(0, atIdx);
  const rawIsa = atIdx === -1 ? undefined : trimmed.slice(atIdx + 1);
  const arch: TargetArch = rawTriple.startsWith('aarch64-') || rawTriple.startsWith('arm64-') ? 'arm64' : 'x64';
  const isDarwin = rawTriple.includes('apple-darwin') || rawTriple.endsWith('-macos');
  const os: 'darwin' | 'linux' = isDarwin ? 'darwin' : 'linux';
  const format: TargetBinaryFormat = isDarwin ? 'macho' : 'elf';
  const dirName = isDarwin ? `darwin-${arch}` : `linux-${arch}-gnu`;
  const basePlatform = archiveRunnerPlatform(rawTriple);
  const resolved =
    basePlatform === rawTriple
      ? parseTargetPlatform(`${os}-${arch}${rawIsa === undefined ? '' : `@${rawIsa}`}`)
      : parseTargetPlatform(rawIsa === undefined ? basePlatform : `${basePlatform}@${rawIsa}`);
  return {
    arch,
    format,
    dirName,
    os,
    platform: resolved.canonical,
    ...(resolved.isaClass === undefined ? {} : { isaClass: resolved.isaClass }),
  };
}

function resolveInterpolatedCwd(rawCwd: string | undefined, projectRoot: string): string {
  if (typeof rawCwd !== 'string' || rawCwd.trim().length === 0) {
    return projectRoot || '.';
  }
  return rawCwd.replaceAll('{projectRoot}', projectRoot).replaceAll('{workspaceRoot}', '.').replace(/^\.\//, '') || '.';
}

function extractStringRecord(
  raw: Readonly<Record<string, string>> | undefined,
): Readonly<Record<string, string>> | undefined {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) return undefined;
  const out: Record<string, string> = {};
  let count = 0;
  for (const [k, v] of Object.entries(raw)) {
    if (typeof v === 'string') {
      out[k] = v;
      count += 1;
    }
  }
  return count > 0 ? out : undefined;
}

function isRunnableTsTestCommand(command: string): boolean {
  const trimmed = command.trim();
  return (
    trimmed.startsWith('bun test') ||
    trimmed.startsWith('node --test') ||
    trimmed.startsWith('node scripts/') ||
    trimmed.startsWith('bun scripts/')
  );
}

const COMPILER_PRELOAD_SPECIFIERS = ['@smoothbricks/validation/bun/preload', '@smoothbricks/lmao/bun/preload'];
const NATIVE_TEST_FIXTURE_ENV = 'BOUNDED_EXEC_FIXTURE_DIR';

/**
 * A target with `options.nativeTest` compiles Rust test binaries via `bounded-exec` and
 * exports `BOUNDED_EXEC_FIXTURE_DIR` to its launcher. In a zero-compiler verification leg
 * that fixture does not exist, so strip explicit test file arguments that require it (while
 * retaining pure addon tests such as `native.test.ts`). Returns `null` when nothing runnable
 * remains.
 */
function adaptNativeTestCommandForRuntimeLeg(workspaceRoot: string, cwd: string, command: string): string | null {
  const tokens = command.trim().split(/\s+/);
  if (tokens[0] !== 'bun' || tokens[1] !== 'test') return null;
  const absCwd = path.resolve(workspaceRoot, cwd);
  const keptFlags: string[] = ['bun', 'test'];
  const keptFiles: string[] = [];
  let sawFileArg = false;
  for (let i = 2; i < tokens.length; i += 1) {
    const token = tokens[i];
    if (token === undefined) continue;
    if (token.startsWith('-')) {
      keptFlags.push(token);
      continue;
    }
    sawFileArg = true;
    const filePath = path.resolve(absCwd, token);
    let requiresFixture = false;
    if (existsSync(filePath)) {
      try {
        requiresFixture = readFileSync(filePath, 'utf8').includes(NATIVE_TEST_FIXTURE_ENV);
      } catch {
        requiresFixture = false;
      }
    }
    if (!requiresFixture) {
      keptFiles.push(token);
    }
  }
  if (!sawFileArg || keptFiles.length === 0) return null;
  return [...keptFlags, ...keptFiles].join(' ');
}

function usesCompilerPreload(workspaceRoot: string, cwd: string, command: string): boolean {
  const trimmed = command.trim();
  if (!trimmed.startsWith('bun test')) return false;
  const configMatch = /--config(?:=|\s+)([^\s'"]+)/.exec(trimmed);
  const absCwd = path.resolve(workspaceRoot, cwd);
  const configPath =
    configMatch?.[1] !== undefined
      ? configMatch[1] === '/dev/null'
        ? null
        : path.resolve(absCwd, configMatch[1])
      : path.join(absCwd, 'bunfig.toml');
  if (configPath === null || !existsSync(configPath)) return false;
  try {
    const uncommented = readFileSync(configPath, 'utf8')
      .split(/\r?\n/)
      .map((line) => line.replace(/#.*$/, ''))
      .join('\n');
    return COMPILER_PRELOAD_SPECIFIERS.some((spec) => uncommented.includes(spec));
  } catch {
    return false;
  }
}

function shouldIncludeTsTestTarget(
  targetName: string,
  target: MinimalProjectTarget,
  targetPlatformBase: string,
  projectHasExplicitPlatformRunners: boolean,
): boolean {
  if (EXCLUDED_TS_TEST_PREFIXES.some((prefix) => targetName.startsWith(prefix))) {
    return false;
  }
  if (target.metadata?.needsPlatformRunner === false) {
    return false;
  }
  const requiredPlatform = target.metadata?.runPlatform ?? target.metadata?.platform;
  if (requiredPlatform !== undefined) {
    try {
      if (!isPlatformCompatible(targetPlatformBase, platformBase(requiredPlatform))) {
        return false;
      }
    } catch {
      // Ignore non-standard platform labels when checking compatibility.
    }
  }
  const command = target.options?.['command'];
  if (typeof command !== 'string' || !/\S/.test(command)) {
    return false;
  }
  if (target.metadata?.needsPlatformRunner === true) {
    // Skip Go cross-test runners here; they are planned via goTestManifests.
    if (targetName.startsWith('go-cross-test-')) return false;
    return true;
  }
  // When a project declares explicit platform-runner targets, keep platform-agnostic `test`
  // on Linux rather than re-running it on a foreign platform runner.
  if (projectHasExplicitPlatformRunners && targetName === 'test') {
    return false;
  }
  if (!isRunnableTsTestCommand(command)) {
    return false;
  }
  if (PLATFORM_TS_TEST_TARGETS.has(targetName)) {
    return true;
  }
  return targetName.endsWith('-test') || targetName.startsWith('test-native') || targetName === 'test';
}

function collectPlatformBinaries(
  workspaceRoot: string,
  scanDirs: readonly string[],
  expectedArch: TargetArch,
  expectedFormat: TargetBinaryFormat,
): PlatformBinaryCheckEntry[] {
  const results: PlatformBinaryCheckEntry[] = [];
  const seen = new Set<string>();

  const walk = (absDir: string): void => {
    if (!existsSync(absDir)) return;
    const entries = readdirSync(absDir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name));
    for (const entry of entries) {
      const absPath = path.join(absDir, entry.name);
      if (entry.isDirectory()) {
        walk(absPath);
        continue;
      }
      if (!entry.isFile()) continue;
      if (
        entry.name.endsWith('.json') ||
        entry.name.endsWith('.d.ts') ||
        entry.name.endsWith('.js') ||
        entry.name.endsWith('.cjs') ||
        entry.name.endsWith('.mjs') ||
        entry.name.endsWith('.map') ||
        entry.name.endsWith('.txt') ||
        entry.name.endsWith('.md')
      ) {
        continue;
      }
      const st = statSync(absPath);
      const isNodeAddon = entry.name.endsWith('.node') || entry.name.endsWith('.dylib') || entry.name.endsWith('.so');
      const isExecutable = (st.mode & 0o111) !== 0;
      if (!isNodeAddon && !isExecutable) continue;
      const rel = path.relative(workspaceRoot, absPath).split(path.sep).join('/');
      if (seen.has(rel)) continue;
      seen.add(rel);
      results.push({ path: rel, expectedArch, expectedFormat });
    }
  };

  for (const relDir of scanDirs) {
    walk(path.resolve(workspaceRoot, relDir));
  }
  return results;
}

const RUNTIME_DIGEST_FILES = [
  'bun.lock',
  'tooling/direnv/devenv.lock',
  'tooling/direnv/devenv.nix',
  'tooling/direnv/devenv.smoo.nix',
  'tooling/direnv/devenv-release.json',
  '.config/nextest.toml',
  'packages/4-devtools/nx-plugin/nextest.toml',
  'packages/6-platform/cowshed/scripts/apfs-test-root.ts',
] as const;

const TS_TEST_HASH_SKIP_DIRS = new Set([
  'node_modules',
  '.cache',
  'target',
  'crates',
  '.git',
  '.nx',
  '.devenv',
  '.cowshed',
]);
const PLATFORM_DIST_DIR_RE = /^(?:darwin|linux|win32)-/;
const DEFAULT_REMOTE_CACHE_HEAD_TIMEOUT_MS = 5_000;
const DEFAULT_REMOTE_CACHE_PUT_TIMEOUT_MS = 10_000;
const DEFAULT_REMOTE_CACHE_CONCURRENCY = 16;

function hashFileSha256(absPath: string): string | null {
  if (!existsSync(absPath)) return null;
  try {
    const st = statSync(absPath);
    if (!st.isFile()) return null;
    return createHash('sha256').update(readFileSync(absPath)).digest('hex');
  } catch {
    return null;
  }
}

function makePlatformTestCacheKey(parts: readonly string[]): string {
  const hash = createHash('sha256');
  for (const part of parts) {
    hash.update(String(part.length));
    hash.update(':');
    hash.update(part);
    hash.update('\0');
  }
  return `${PLATFORM_TEST_CACHE_KEY_PREFIX}${hash.digest('hex')}`;
}

function computeRuntimeEnvironmentDigest(
  workspaceRoot: string,
  targetTriple: string,
  runtimeTag: string | undefined,
): string {
  const hash = createHash('sha256');
  hash.update('platform-test-runner-cache-v1\0');
  hash.update(`triple=${targetTriple}\0`);
  hash.update(`runtimeTag=${runtimeTag ?? ''}\0`);
  for (const rel of RUNTIME_DIGEST_FILES) {
    const digest = hashFileSha256(path.resolve(workspaceRoot, rel));
    if (digest !== null) {
      hash.update(`file=${rel}:${digest}\0`);
    }
  }
  const patchesDir = path.resolve(workspaceRoot, 'patches');
  if (existsSync(patchesDir)) {
    try {
      const patchEntries = readdirSync(patchesDir, { withFileTypes: true })
        .filter((entry) => entry.isFile() && entry.name.endsWith('.patch'))
        .sort((a, b) => a.name.localeCompare(b.name));
      for (const entry of patchEntries) {
        const digest = hashFileSha256(path.join(patchesDir, entry.name));
        if (digest !== null) {
          hash.update(`patch=${entry.name}:${digest}\0`);
        }
      }
    } catch {
      // ignore unreadable patches directory
    }
  }
  return hash.digest('hex');
}

function collectDirectoryFileDigests(
  baseDir: string,
  relPrefix: string,
  skipDirs: ReadonlySet<string>,
  out: string[],
  targetPlatformDir?: string,
): void {
  if (!existsSync(baseDir)) return;
  let entries;
  try {
    entries = readdirSync(baseDir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name));
  } catch {
    return;
  }
  for (const entry of entries) {
    if (entry.name === '.DS_Store') continue;
    const absPath = path.join(baseDir, entry.name);
    const relPath = relPrefix.length > 0 ? `${relPrefix}/${entry.name}` : entry.name;
    if (entry.isDirectory()) {
      if (skipDirs.has(entry.name)) continue;
      if (
        targetPlatformDir !== undefined &&
        PLATFORM_DIST_DIR_RE.test(entry.name) &&
        entry.name !== targetPlatformDir
      ) {
        continue;
      }
      collectDirectoryFileDigests(absPath, relPath, skipDirs, out, targetPlatformDir);
      continue;
    }
    if (!entry.isFile()) continue;
    const digest = hashFileSha256(absPath);
    if (digest !== null) {
      out.push(`${relPath}=${digest}`);
    }
  }
}

function hashProjectDirForVerification(
  workspaceRoot: string,
  projectRoot: string,
  cache: Map<string, string>,
  targetPlatformDir?: string,
): string {
  const cacheKey = `${projectRoot}|${targetPlatformDir ?? ''}`;
  const cached = cache.get(cacheKey);
  if (cached !== undefined) return cached;
  const absRoot = path.resolve(workspaceRoot, projectRoot || '.');
  const entries: string[] = [];
  collectDirectoryFileDigests(absRoot, '', TS_TEST_HASH_SKIP_DIRS, entries, targetPlatformDir);
  const digest = makePlatformTestCacheKey(['project-tree', projectRoot, ...entries]);
  cache.set(cacheKey, digest);
  return digest;
}

function hashWorkspaceDistForVerification(
  workspaceRoot: string,
  projects: Readonly<Record<string, MinimalProjectNode>>,
  targetPlatformDir: string,
): string {
  const entries: string[] = [];
  const seenDistDirs = new Set<string>();
  for (const projectName of Object.keys(projects).sort()) {
    const node = projects[projectName];
    if (node === undefined) continue;
    const projectRoot = node.root.split('\\').join('/').replace(/^\.\//, '').replace(/\/$/, '');
    if (projectRoot.length === 0 || projectRoot === '.') continue;
    const relDist = `${projectRoot}/dist`;
    if (seenDistDirs.has(relDist)) continue;
    seenDistDirs.add(relDist);
    collectDirectoryFileDigests(
      path.resolve(workspaceRoot, relDist),
      relDist,
      TS_TEST_HASH_SKIP_DIRS,
      entries,
      targetPlatformDir,
    );
  }
  return makePlatformTestCacheKey(['workspace-dist', targetPlatformDir, ...entries]);
}

function hashGoTestManifestCacheKey(
  workspaceRoot: string,
  runtimeDigest: string,
  targetTriple: string,
  entry: PlatformGoTestManifestEntry,
  projectRoot: string | undefined,
  projectTreeCache: Map<string, string>,
): string | undefined {
  const absManifest = path.resolve(workspaceRoot, entry.manifestPath);
  const manifestDigest = hashFileSha256(absManifest);
  if (manifestDigest === null) return undefined;
  let raw: unknown;
  try {
    raw = JSON.parse(readFileSync(absManifest, 'utf8'));
  } catch {
    return undefined;
  }
  const checked = validatePrebuiltGoTestsManifest(raw);
  if (!checked.success || checked.data.tests.length === 0) return undefined;
  const baseDir = path.dirname(absManifest);
  const parts: string[] = [
    'go-test',
    runtimeDigest,
    targetTriple,
    entry.project,
    entry.target,
    entry.manifestPath,
    manifestDigest,
  ];
  for (const testBin of checked.data.tests) {
    const binDigest = hashFileSha256(path.resolve(baseDir, testBin.binary));
    if (binDigest === null) return undefined;
    parts.push(`bin:${testBin.importPath}:${testBin.dir}:${binDigest}`);
  }
  if (projectRoot !== undefined) {
    parts.push(`proj:${hashProjectDirForVerification(workspaceRoot, projectRoot, projectTreeCache)}`);
  }
  return makePlatformTestCacheKey(parts);
}

/**
 * Resolves the self-hosted remote cache endpoint from `NX_SELF_HOSTED_REMOTE_CACHE_SERVER`
 * and optional `NX_SELF_HOSTED_REMOTE_CACHE_ACCESS_TOKEN`. Returns `null` when unset or invalid.
 */
export function resolvePlatformTestRemoteCacheConfig(
  env: Readonly<NodeJS.ProcessEnv> = process.env,
): PlatformTestRemoteCacheConfig | null {
  const rawServer = env['NX_SELF_HOSTED_REMOTE_CACHE_SERVER']?.trim();
  if (!rawServer) return null;
  const normalized = rawServer.replace(/\/+$/, '');
  if (!normalized.startsWith('http://') && !normalized.startsWith('https://')) {
    return null;
  }
  const token = env['NX_SELF_HOSTED_REMOTE_CACHE_ACCESS_TOKEN']?.trim();
  return {
    server: normalized,
    ...(token && token.length > 0 ? { token } : {}),
  };
}

function countManifestItems(manifest: PlatformTestManifest): { total: number; executableTests: number } {
  const executableTests =
    manifest.nextestArchives.length + (manifest.goTestManifests?.length ?? 0) + manifest.tsTests.length;
  return {
    total: manifest.binaryChecks.length + executableTests,
    executableTests,
  };
}

async function headRemoteCacheKey(config: PlatformTestRemoteCacheConfig, key: string): Promise<boolean> {
  const url = `${config.server}/v1/cache/${encodeURIComponent(key)}`;
  const headers: Record<string, string> = {};
  if (config.token !== undefined && config.token.length > 0) {
    headers['Authorization'] = `Bearer ${config.token}`;
  }
  try {
    const res = await fetch(url, {
      method: 'HEAD',
      headers,
      signal: AbortSignal.timeout(config.timeoutMs ?? DEFAULT_REMOTE_CACHE_HEAD_TIMEOUT_MS),
    });
    return res.status === 200;
  } catch {
    return false;
  }
}

interface PlatformTestRemoteVerdictPayload {
  readonly v: 1;
  readonly kind: PlatformTestItemVerdict['kind'];
  readonly id: string;
  readonly targetTriple: string;
  readonly hostPlatform: NodeJS.Platform;
  readonly hostArch: string;
  readonly ok: true;
  readonly durationMs: number;
}

async function putRemoteCacheVerdict(
  config: PlatformTestRemoteCacheConfig,
  key: string,
  payload: PlatformTestRemoteVerdictPayload,
): Promise<{ stored: boolean; warning?: string }> {
  const url = `${config.server}/v1/cache/${encodeURIComponent(key)}`;
  const body = Buffer.from(`${JSON.stringify(payload)}\n`, 'utf8');
  const headers: Record<string, string> = {
    'Content-Type': 'application/octet-stream',
    'Content-Length': String(body.byteLength),
  };
  if (config.token !== undefined && config.token.length > 0) {
    headers['Authorization'] = `Bearer ${config.token}`;
  }
  try {
    const res = await fetch(url, {
      method: 'PUT',
      headers,
      body,
      signal: AbortSignal.timeout(config.timeoutMs ?? DEFAULT_REMOTE_CACHE_PUT_TIMEOUT_MS),
    });
    if (res.status === 200 || res.status === 201 || res.status === 204 || res.status === 409) {
      return { stored: true };
    }
    return { stored: false, warning: `HTTP ${String(res.status)}` };
  } catch (error) {
    return { stored: false, warning: error instanceof Error ? error.message : String(error) };
  }
}

async function probeRemoteCacheKeys(
  config: PlatformTestRemoteCacheConfig,
  keys: readonly string[],
): Promise<ReadonlySet<string>> {
  const uniqueKeys = [...new Set(keys)];
  const hits = new Set<string>();
  if (uniqueKeys.length === 0) return hits;
  const concurrency = Math.max(1, Math.min(config.concurrency ?? DEFAULT_REMOTE_CACHE_CONCURRENCY, uniqueKeys.length));
  let cursor = 0;
  const worker = async (): Promise<void> => {
    while (true) {
      const idx = cursor;
      cursor += 1;
      const key = uniqueKeys[idx];
      if (key === undefined) return;
      if (await headRemoteCacheKey(config, key)) {
        hits.add(key);
      }
    }
  };
  await Promise.all(Array.from({ length: concurrency }, () => worker()));
  return hits;
}

/**
 * Queries the remote Nx cache (`HEAD /v1/cache/<cacheKey>`) for every planned item
 * carrying a `cacheKey` and drops already-verified items from the manifest. Fails
 * closed on network/auth errors (treating any non-200 response as a cache miss).
 */
export async function prunePlatformTestManifestWithRemoteCache(
  manifest: PlatformTestManifest,
  options: {
    readonly env?: Readonly<NodeJS.ProcessEnv>;
    readonly remoteCache?: PlatformTestRemoteCacheConfig | null;
  } = {},
): Promise<PrunePlatformTestManifestResult> {
  const before = countManifestItems(manifest);
  const config =
    options.remoteCache !== undefined ? options.remoteCache : resolvePlatformTestRemoteCacheConfig(options.env);
  if (config === null || before.total === 0) {
    return {
      manifest,
      cacheEnabled: config !== null,
      totalItems: before.total,
      cachedItems: manifest.cachedItemCount ?? 0,
      uncachedItems: before.total,
    };
  }

  const keys: string[] = [];
  for (const c of manifest.binaryChecks) {
    if (c.cacheKey !== undefined) keys.push(c.cacheKey);
  }
  for (const a of manifest.nextestArchives) {
    if (a.cacheKey !== undefined) keys.push(a.cacheKey);
  }
  for (const g of manifest.goTestManifests ?? []) {
    if (g.cacheKey !== undefined) keys.push(g.cacheKey);
  }
  for (const t of manifest.tsTests) {
    if (t.cacheKey !== undefined) keys.push(t.cacheKey);
  }

  const hits = await probeRemoteCacheKeys(config, keys);
  const binaryChecks = manifest.binaryChecks.filter((c) => c.cacheKey === undefined || !hits.has(c.cacheKey));
  const nextestArchives = manifest.nextestArchives.filter((a) => a.cacheKey === undefined || !hits.has(a.cacheKey));
  const goTestManifests = (manifest.goTestManifests ?? []).filter(
    (g) => g.cacheKey === undefined || !hits.has(g.cacheKey),
  );
  const tsTests = manifest.tsTests.filter((t) => t.cacheKey === undefined || !hits.has(t.cacheKey));

  const droppedBinary = manifest.binaryChecks.length - binaryChecks.length;
  const droppedNextest = manifest.nextestArchives.length - nextestArchives.length;
  const droppedGo = (manifest.goTestManifests?.length ?? 0) - goTestManifests.length;
  const droppedTs = manifest.tsTests.length - tsTests.length;
  const droppedTests = droppedNextest + droppedGo + droppedTs;
  const droppedTotal = droppedBinary + droppedTests;

  const cachedItemCount = (manifest.cachedItemCount ?? 0) + droppedTotal;
  const cachedTestCount = (manifest.cachedTestCount ?? 0) + droppedTests;
  const pruned: PlatformTestManifest = {
    version: 1,
    targetTriple: manifest.targetTriple,
    targetArch: manifest.targetArch,
    targetFormat: manifest.targetFormat,
    ...(manifest.sourceSha === undefined ? {} : { sourceSha: manifest.sourceSha }),
    ...(manifest.runtimeTag === undefined ? {} : { runtimeTag: manifest.runtimeTag }),
    ...(cachedItemCount > 0 ? { cachedItemCount } : {}),
    ...(cachedTestCount > 0 ? { cachedTestCount } : {}),
    nextestArchives,
    ...(goTestManifests.length === 0 ? {} : { goTestManifests }),
    tsTests,
    binaryChecks,
  };
  const after = countManifestItems(pruned);
  return {
    manifest: pruned,
    cacheEnabled: true,
    totalItems: before.total,
    cachedItems: droppedTotal,
    uncachedItems: after.total,
  };
}

export function planPlatformTestManifest(input: PlanPlatformTestManifestInput): PlatformTestManifest {
  const { arch, format, dirName, os, platform: targetPlatform } = parseTargetTripleMeta(input.targetTriple);
  const targetPlatformBase = platformBase(targetPlatform);
  const baseTriple = input.targetTriple.split('@')[0] ?? input.targetTriple;
  const selectedSet = input.selectedProjects !== undefined ? new Set(input.selectedProjects) : null;

  const projectNames = Object.keys(input.projects)
    .filter((name) => selectedSet === null || selectedSet.has(name))
    .sort();

  const nextestArchives: PlatformNextestArchiveEntry[] = [];
  const seenArchives = new Set<string>();
  const defaultToolConfig = 'packages/4-devtools/nx-plugin/nextest.toml';
  const resolvedDefaultToolConfig = existsSync(path.resolve(input.workspaceRoot, defaultToolConfig))
    ? defaultToolConfig
    : undefined;

  const pushArchiveOrDirectory = (
    project: string,
    archivePathRaw: string,
    cwd: string,
    targetOverride: string | undefined,
    toolConfigOverride: string | undefined,
    extraArgs: readonly string[] | undefined,
  ): void => {
    const rel = archivePathRaw.split('\\').join('/').replace(/\/$/, '');
    const abs = path.resolve(input.workspaceRoot, rel);
    const toolConfigPath = toolConfigOverride ?? resolvedDefaultToolConfig;
    if (existsSync(abs) && statSync(abs).isDirectory()) {
      const files = readdirSync(abs)
        .filter((name) => name.endsWith('.tar.zst'))
        .sort();
      for (const file of files) {
        const entryRel = path.posix.join(rel, file);
        if (seenArchives.has(entryRel)) continue;
        seenArchives.add(entryRel);
        const crateName = file.slice(0, -'.tar.zst'.length);
        nextestArchives.push({
          project,
          target: targetOverride ?? `cargo-cross-test-crate-${crateName}-${baseTriple}`,
          archivePath: entryRel,
          cwd,
          ...(toolConfigPath === undefined ? {} : { toolConfigPath }),
          ...(extraArgs === undefined ? {} : { extraArgs: [...extraArgs] }),
        });
      }
      return;
    }
    if (seenArchives.has(rel)) return;
    seenArchives.add(rel);
    nextestArchives.push({
      project,
      target: targetOverride ?? `cargo-cross-test-${baseTriple}`,
      archivePath: rel,
      cwd,
      ...(toolConfigPath === undefined ? {} : { toolConfigPath }),
      ...(extraArgs === undefined ? {} : { extraArgs: [...extraArgs] }),
    });
  };

  if (input.nextestArchives !== undefined) {
    for (const item of input.nextestArchives) {
      pushArchiveOrDirectory(
        item.project,
        item.archivePath,
        item.cwd ?? '.',
        item.target,
        item.toolConfigPath,
        item.extraArgs,
      );
    }
  } else {
    const defaultArchiveDir = `.cache/nextest/archive-${baseTriple}`;
    const defaultArchive = `.cache/nextest/archive-${baseTriple}.tar.zst`;
    if (existsSync(path.resolve(input.workspaceRoot, defaultArchiveDir))) {
      pushArchiveOrDirectory('@workspace', defaultArchiveDir, '.', undefined, undefined, undefined);
    } else if (existsSync(path.resolve(input.workspaceRoot, defaultArchive))) {
      pushArchiveOrDirectory('@workspace', defaultArchive, '.', undefined, undefined, undefined);
    }
    for (const projectName of projectNames) {
      const node = input.projects[projectName];
      if (node === undefined) continue;
      const projArchiveDir = path.posix.join(node.root || '.', defaultArchiveDir).replace(/^\.\//, '');
      const projArchive = path.posix.join(node.root || '.', defaultArchive).replace(/^\.\//, '');
      if (existsSync(path.resolve(input.workspaceRoot, projArchiveDir))) {
        pushArchiveOrDirectory(projectName, projArchiveDir, node.root || '.', undefined, undefined, undefined);
      } else if (existsSync(path.resolve(input.workspaceRoot, projArchive))) {
        pushArchiveOrDirectory(projectName, projArchive, node.root || '.', undefined, undefined, undefined);
      }
    }
  }

  const goTestManifests: PlatformGoTestManifestEntry[] = [];
  const seenGoManifests = new Set<string>();
  if (input.goTestManifests !== undefined) {
    for (const item of input.goTestManifests) {
      const rel = item.manifestPath.split('\\').join('/');
      if (seenGoManifests.has(rel)) continue;
      seenGoManifests.add(rel);
      goTestManifests.push({
        project: item.project,
        target: item.target ?? `go-cross-test-${baseTriple}`,
        manifestPath: rel,
      });
    }
  } else {
    const defaultGoManifest = `.cache/go-tests-${baseTriple}/go-tests.json`;
    for (const projectName of Object.keys(input.projects).sort()) {
      const node = input.projects[projectName];
      if (node === undefined) continue;
      const rel = path.posix.join(node.root || '.', defaultGoManifest).replace(/^\.\//, '');
      if (!seenGoManifests.has(rel) && existsSync(path.resolve(input.workspaceRoot, rel))) {
        seenGoManifests.add(rel);
        goTestManifests.push({
          project: projectName,
          target: `go-cross-test-${baseTriple}`,
          manifestPath: rel,
        });
      }
    }
  }

  const tsTests: PlatformTsTestEntry[] = [];
  const autoBinaryRoots: string[] = [];

  for (const projectName of projectNames) {
    const node = input.projects[projectName];
    if (node === undefined) continue;
    const projectRoot = node.root.split('\\').join('/').replace(/^\.\//, '');
    autoBinaryRoots.push(
      path.posix.join(projectRoot, 'dist/bin', dirName),
      path.posix.join(projectRoot, 'dist/native', dirName),
    );
    if (os === 'linux') {
      autoBinaryRoots.push(
        path.posix.join(projectRoot, 'dist/bin', `linux-${arch}`),
        path.posix.join(projectRoot, 'dist/native', `linux-${arch}`),
      );
    }
    const targets = node.targets ?? {};
    const projectHasExplicitPlatformRunners = Object.values(targets).some(
      (candidate) => candidate.metadata?.needsPlatformRunner === true,
    );
    for (const targetName of Object.keys(targets).sort()) {
      const target = targets[targetName];
      if (
        target === undefined ||
        !shouldIncludeTsTestTarget(targetName, target, targetPlatformBase, projectHasExplicitPlatformRunners)
      ) {
        continue;
      }
      let command = String(target.options?.['command'] ?? '').trim();
      const cwd = resolveInterpolatedCwd(target.options?.['cwd'], projectRoot);
      if (usesCompilerPreload(input.workspaceRoot, cwd, command)) continue;
      if (target.options?.['nativeTest'] !== undefined) {
        const adapted = adaptNativeTestCommandForRuntimeLeg(input.workspaceRoot, cwd, command);
        if (adapted === null) continue;
        command = adapted;
      }
      const rawEnv = extractStringRecord(target.options?.['env']);
      const env =
        rawEnv === undefined
          ? undefined
          : Object.fromEntries(Object.entries(rawEnv).filter(([k]) => k !== 'NAPI_DEBUG_ADDON'));
      const idleTimeoutMs =
        typeof target.options?.['idleTimeoutMs'] === 'number' ? target.options['idleTimeoutMs'] : undefined;
      const killAfterMs =
        typeof target.options?.['killAfterMs'] === 'number' ? target.options['killAfterMs'] : undefined;
      tsTests.push({
        project: projectName,
        target: targetName,
        cwd,
        command,
        ...(env !== undefined && Object.keys(env).length > 0 ? { env } : {}),
        ...(idleTimeoutMs === undefined ? {} : { idleTimeoutMs }),
        ...(killAfterMs === undefined ? {} : { killAfterMs }),
      });
    }
  }

  const binaryScanDirs = input.binaryRoots !== undefined ? input.binaryRoots : autoBinaryRoots;
  const rawBinaryChecks = collectPlatformBinaries(input.workspaceRoot, binaryScanDirs, arch, format);
  const runtimeDigest = computeRuntimeEnvironmentDigest(input.workspaceRoot, input.targetTriple, input.runtimeTag);
  const projectTreeCache = new Map<string, string>();
  const binaryCheckDigests: string[] = [];

  const binaryChecks: PlatformBinaryCheckEntry[] = rawBinaryChecks.map((check) => {
    const fileDigest = hashFileSha256(path.resolve(input.workspaceRoot, check.path));
    if (fileDigest === null) return check;
    binaryCheckDigests.push(`${check.path}=${fileDigest}`);
    const cacheKey = makePlatformTestCacheKey([
      'binary-check',
      runtimeDigest,
      input.targetTriple,
      check.path,
      check.expectedArch,
      check.expectedFormat,
      JSON.stringify(check.smokeArgs ?? []),
      fileDigest,
    ]);
    return { ...check, cacheKey };
  });

  const hashedNextestArchives: PlatformNextestArchiveEntry[] = nextestArchives.map((entry) => {
    const archiveDigest = hashFileSha256(path.resolve(input.workspaceRoot, entry.archivePath));
    if (archiveDigest === null) return entry;
    const toolConfigDigest =
      entry.toolConfigPath !== undefined
        ? (hashFileSha256(path.resolve(input.workspaceRoot, entry.toolConfigPath)) ?? '')
        : '';
    const cwdNextestConfigDigest =
      hashFileSha256(path.resolve(input.workspaceRoot, entry.cwd, '.config/nextest.toml')) ?? '';
    const cacheKey = makePlatformTestCacheKey([
      'nextest-archive',
      runtimeDigest,
      input.targetTriple,
      entry.project,
      entry.target,
      entry.cwd,
      entry.archivePath,
      entry.toolConfigPath ?? '',
      JSON.stringify(entry.extraArgs ?? []),
      archiveDigest,
      toolConfigDigest,
      cwdNextestConfigDigest,
    ]);
    return { ...entry, cacheKey };
  });

  const hashedGoTestManifests: PlatformGoTestManifestEntry[] = goTestManifests.map((entry) => {
    const node = input.projects[entry.project];
    const cacheKey = hashGoTestManifestCacheKey(
      input.workspaceRoot,
      runtimeDigest,
      input.targetTriple,
      entry,
      node?.root,
      projectTreeCache,
    );
    return cacheKey === undefined ? entry : { ...entry, cacheKey };
  });

  const workspaceDistDigest =
    tsTests.length > 0 ? hashWorkspaceDistForVerification(input.workspaceRoot, input.projects, dirName) : '';
  const extraBinaryDigests = binaryCheckDigests.filter((item) => !item.includes('/dist/'));

  const hashedTsTests: PlatformTsTestEntry[] = tsTests.map((entry) => {
    const node = input.projects[entry.project];
    const projectRoot = (node?.root ?? entry.cwd.replace(/\/src$/, '')).split('\\').join('/').replace(/^\.\//, '');
    const matchingAddon =
      entry.target === 'napi-test'
        ? binaryChecks.find(
            (check) =>
              check.path.endsWith('.node') &&
              (check.path.startsWith(`${projectRoot}/`) ||
                check.path.includes(`/${entry.project}/`) ||
                projectRoot === ''),
          )?.path
        : undefined;
    const matchingAddonDigest =
      matchingAddon !== undefined ? (hashFileSha256(path.resolve(input.workspaceRoot, matchingAddon)) ?? '') : '';
    const projectTreeDigest = hashProjectDirForVerification(
      input.workspaceRoot,
      projectRoot,
      projectTreeCache,
      dirName,
    );
    const cacheKey = makePlatformTestCacheKey([
      'ts-test',
      runtimeDigest,
      input.targetTriple,
      entry.project,
      entry.target,
      entry.cwd,
      entry.command,
      JSON.stringify(entry.env ?? {}),
      matchingAddon ?? '',
      matchingAddonDigest,
      projectTreeDigest,
      workspaceDistDigest,
      ...extraBinaryDigests,
    ]);
    return {
      ...entry,
      ...(matchingAddon === undefined ? {} : { nativeAddonPath: matchingAddon }),
      cacheKey,
    };
  });

  return {
    version: 1,
    targetTriple: input.targetTriple,
    targetPlatform,
    targetArch: arch,
    targetFormat: format,
    ...(input.sourceSha === undefined ? {} : { sourceSha: input.sourceSha }),
    ...(input.runtimeTag === undefined ? {} : { runtimeTag: input.runtimeTag }),
    nextestArchives: hashedNextestArchives,
    ...(hashedGoTestManifests.length === 0 ? {} : { goTestManifests: hashedGoTestManifests }),
    tsTests: hashedTsTests,
    binaryChecks,
  };
}

export function writePlatformTestManifest(filePath: string, manifest: PlatformTestManifest): void {
  mkdirSync(path.dirname(filePath), { recursive: true });
  writeFileSync(filePath, `${JSON.stringify(manifest, null, 2)}\n`, 'utf8');
}

const validatePlatformTestManifest = typia.createValidate<PlatformTestManifest>();

export function readPlatformTestManifest(filePath: string): PlatformTestManifest {
  const raw: unknown = JSON.parse(readFileSync(filePath, 'utf8'));
  const checked = validatePlatformTestManifest(raw);
  if (!checked.success) {
    const details = checked.errors.map((err) => `${err.path}: expected ${err.expected}`).join('; ');
    throw new Error(`${filePath}: invalid platform test manifest (${details})`);
  }
  return checked.data;
}

interface ExecResult {
  readonly exitCode: number | null;
  readonly stdout: string;
  readonly stderr: string;
  readonly durationMs: number;
}

async function execCommand(
  command: string,
  args: readonly string[],
  options: {
    readonly cwd: string;
    readonly env: NodeJS.ProcessEnv;
    readonly captureOutput: boolean;
    readonly quiet: boolean;
    readonly timeoutMs?: number;
  },
): Promise<ExecResult> {
  const start = Date.now();
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: child execution is bounded by options.timeoutMs when set and by the enclosing workflow or remote runner job timeout otherwise
  return new Promise<ExecResult>((resolve) => {
    const child = spawn(command, [...args], {
      cwd: options.cwd,
      env: options.env,
      stdio: options.captureOutput ? ['ignore', 'pipe', 'pipe'] : options.quiet ? 'ignore' : 'inherit',
    });
    let stdout = '';
    let stderr = '';
    if (options.captureOutput) {
      child.stdout?.setEncoding('utf8');
      child.stdout?.on('data', (chunk: string) => {
        stdout += chunk;
      });
      child.stderr?.setEncoding('utf8');
      child.stderr?.on('data', (chunk: string) => {
        stderr += chunk;
      });
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    if (options.timeoutMs !== undefined && options.timeoutMs > 0) {
      timer = setTimeout(() => {
        child.kill('SIGTERM');
      }, options.timeoutMs);
    }
    child.once('error', (err) => {
      if (timer !== undefined) clearTimeout(timer);
      resolve({
        exitCode: 127,
        stdout,
        stderr: `${stderr}${stderr.length > 0 ? '\n' : ''}${err.message}`,
        durationMs: Date.now() - start,
      });
    });
    child.once('close', (code) => {
      if (timer !== undefined) clearTimeout(timer);
      resolve({ exitCode: code, stdout, stderr, durationMs: Date.now() - start });
    });
  });
}

function matchesBinaryHeader(
  fileOutput: string,
  expectedFormat: TargetBinaryFormat,
  expectedArch: TargetArch,
): boolean {
  const lower = fileOutput.toLowerCase();
  if (expectedFormat === 'macho') {
    if (!lower.includes('mach-o')) return false;
    return expectedArch === 'arm64' ? lower.includes('arm64') : lower.includes('x86_64');
  }
  if (!lower.includes('elf')) return false;
  return expectedArch === 'arm64'
    ? lower.includes('aarch64') || lower.includes('arm aarch64')
    : lower.includes('x86-64');
}

async function runBinaryCheck(
  entry: PlatformBinaryCheckEntry,
  workspaceRoot: string,
  env: NodeJS.ProcessEnv,
  hostPlatform: NodeJS.Platform,
  hostArch: string,
  quiet: boolean,
): Promise<PlatformTestItemVerdict> {
  const start = Date.now();
  const absPath = path.resolve(workspaceRoot, entry.path);
  if (!existsSync(absPath)) {
    return {
      kind: 'binary-check',
      id: entry.path,
      ok: false,
      durationMs: Date.now() - start,
      exitCode: 1,
      detail: `missing binary: ${entry.path}`,
    };
  }

  const fileRes = await execCommand('file', ['-b', absPath], {
    cwd: workspaceRoot,
    env,
    captureOutput: true,
    quiet: true,
    timeoutMs: 15_000,
  });
  if (fileRes.exitCode === 0) {
    const desc = fileRes.stdout.trim();
    if (!matchesBinaryHeader(desc, entry.expectedFormat, entry.expectedArch)) {
      return {
        kind: 'binary-check',
        id: entry.path,
        ok: false,
        durationMs: Date.now() - start,
        exitCode: 1,
        detail: `unexpected binary header (${desc}); expected ${entry.expectedFormat}/${entry.expectedArch}`,
      };
    }
  } else {
    const magic = Buffer.alloc(4);
    const fd = openSync(absPath, 'r');
    try {
      readSync(fd, magic, 0, 4, 0);
    } finally {
      closeSync(fd);
    }
    const isMacho =
      (magic[0] === 0xcf && magic[1] === 0xfa && magic[2] === 0xed && magic[3] === 0xfe) ||
      (magic[0] === 0xfe && magic[1] === 0xed && magic[2] === 0xfa && magic[3] === 0xcf);
    const isElf = magic[0] === 0x7f && magic[1] === 0x45 && magic[2] === 0x4c && magic[3] === 0x46;
    if ((entry.expectedFormat === 'macho' && !isMacho) || (entry.expectedFormat === 'elf' && !isElf)) {
      return {
        kind: 'binary-check',
        id: entry.path,
        ok: false,
        durationMs: Date.now() - start,
        exitCode: 1,
        detail: `binary magic mismatch for ${entry.expectedFormat}`,
      };
    }
  }

  if (hostPlatform === 'darwin' && entry.expectedFormat === 'macho') {
    const otoolRes = await execCommand('/usr/bin/otool', ['-L', absPath], {
      cwd: workspaceRoot,
      env,
      captureOutput: true,
      quiet: true,
      timeoutMs: 15_000,
    });
    if (otoolRes.exitCode !== 0) {
      return {
        kind: 'binary-check',
        id: entry.path,
        ok: false,
        durationMs: Date.now() - start,
        exitCode: otoolRes.exitCode,
        detail: `otool -L failed: ${otoolRes.stderr.trim()}`,
      };
    }
    if (otoolRes.stdout.includes('/nix/store/')) {
      return {
        kind: 'binary-check',
        id: entry.path,
        ok: false,
        durationMs: Date.now() - start,
        exitCode: 1,
        detail: `Mach-O binary references /nix/store dylibs:\n${otoolRes.stdout.trim()}`,
      };
    }
    const signRes = await execCommand('/usr/bin/codesign', ['--verify', '--strict', absPath], {
      cwd: workspaceRoot,
      env,
      captureOutput: true,
      quiet: true,
      timeoutMs: 15_000,
    });
    if (signRes.exitCode !== 0) {
      const resign = await execCommand('/usr/bin/codesign', ['--force', '--sign', '-', absPath], {
        cwd: workspaceRoot,
        env,
        captureOutput: true,
        quiet: true,
        timeoutMs: 15_000,
      });
      if (resign.exitCode !== 0) {
        return {
          kind: 'binary-check',
          id: entry.path,
          ok: false,
          durationMs: Date.now() - start,
          exitCode: resign.exitCode,
          detail: `codesign failed: ${resign.stderr.trim()}`,
        };
      }
    }
  }

  const nativeArchMatches =
    (entry.expectedArch === 'arm64' && hostArch === 'arm64') || (entry.expectedArch === 'x64' && hostArch === 'x64');
  const nativeOsMatches =
    (entry.expectedFormat === 'macho' && hostPlatform === 'darwin') ||
    (entry.expectedFormat === 'elf' && hostPlatform === 'linux');

  if (entry.smokeArgs !== undefined && nativeArchMatches && nativeOsMatches) {
    const smoke = await execCommand(absPath, entry.smokeArgs, {
      cwd: workspaceRoot,
      env,
      captureOutput: false,
      quiet,
      timeoutMs: 30_000,
    });
    if (smoke.exitCode !== 0) {
      return {
        kind: 'binary-check',
        id: entry.path,
        ok: false,
        durationMs: Date.now() - start,
        exitCode: smoke.exitCode,
        detail: `smoke command exited ${String(smoke.exitCode)}`,
      };
    }
  }

  return {
    kind: 'binary-check',
    id: entry.path,
    ok: true,
    durationMs: Date.now() - start,
    exitCode: 0,
  };
}

export async function runPlatformTestManifest(
  manifest: PlatformTestManifest,
  options: RunPlatformTestManifestOptions,
): Promise<PlatformTestVerdict> {
  const runStart = Date.now();
  const hostPlatform = options.hostPlatform ?? process.platform;
  const hostArch = options.hostArch ?? process.arch;
  const baseEnv: NodeJS.ProcessEnv = { ...process.env, ...options.env };
  const quiet = options.quiet === true;
  const failFast = options.failFast === true;
  const items: PlatformTestItemVerdict[] = [];

  const log = (msg: string): void => {
    if (!quiet) console.log(msg);
  };
  const remoteCache =
    options.remoteCache === false
      ? null
      : options.remoteCache !== undefined
        ? options.remoteCache
        : resolvePlatformTestRemoteCacheConfig(baseEnv);
  let remoteCacheWarned = false;
  let remoteCacheStoredCount = 0;

  const hostOs = hostPlatform === 'darwin' ? 'darwin' : hostPlatform === 'linux' ? 'linux' : undefined;
  const normalizedHostArch = hostArch === 'arm64' ? 'arm64' : hostArch === 'x64' ? 'x64' : undefined;
  const requiredPlatform = manifest.targetPlatform ?? parseTargetTripleMeta(manifest.targetTriple).platform;
  const workerPlatform =
    hostOs !== undefined && normalizedHostArch !== undefined
      ? options.hostCpu !== undefined && options.hostCpu.trim().length > 0
        ? `${hostOs}-${normalizedHostArch}@${options.hostCpu}`
        : `${hostOs}-${normalizedHostArch}`
      : null;
  const canExecuteNative = workerPlatform !== null && isPlatformCompatible(workerPlatform, requiredPlatform);

  const recordRemoteCachePass = async (
    cacheKey: string | undefined,
    verdict: PlatformTestItemVerdict,
  ): Promise<void> => {
    if (remoteCache === null || !canExecuteNative || cacheKey === undefined || !verdict.ok || verdict.skipped) {
      return;
    }
    const stored = await putRemoteCacheVerdict(remoteCache, cacheKey, {
      v: 1,
      kind: verdict.kind,
      id: verdict.id,
      targetTriple: manifest.targetTriple,
      hostPlatform,
      hostArch,
      ok: true,
      durationMs: verdict.durationMs,
    });
    if (stored.stored) {
      remoteCacheStoredCount += 1;
    } else if (!remoteCacheWarned) {
      remoteCacheWarned = true;
      log(`[platform-test-runner] remote cache write skipped (${stored.warning ?? 'unavailable'}); continuing`);
    }
  };

  const pendingCacheWrites: Promise<void>[] = [];
  const queueRemoteCachePass = (cacheKey: string | undefined, verdict: PlatformTestItemVerdict): void => {
    if (remoteCache === null || cacheKey === undefined || !verdict.ok || verdict.skipped === true) return;
    pendingCacheWrites.push(recordRemoteCachePass(cacheKey, verdict));
  };

  for (const check of manifest.binaryChecks) {
    log(`[platform-test-runner] binary-check ${check.path} (${check.expectedFormat}/${check.expectedArch})`);
    const verdict = await runBinaryCheck(check, options.workspaceRoot, baseEnv, hostPlatform, hostArch, quiet);
    items.push(verdict);
    queueRemoteCachePass(check.cacheKey, verdict);
    if (!verdict.ok && failFast) break;
  }

  const shouldContinue = (): boolean => !failFast || items.every((item) => item.ok);

  if (shouldContinue()) {
    if (canExecuteNative && hostPlatform === 'darwin' && manifest.nextestArchives.length > 0) {
      const sweepSearchSet = new Set<string>();
      const scannedParentDirs = new Set<string>();
      for (const archive of manifest.nextestArchives) {
        const absPath = path.resolve(options.workspaceRoot, archive.archivePath);
        if (existsSync(absPath)) sweepSearchSet.add(absPath);
        const parentDir = path.dirname(absPath);
        if (!scannedParentDirs.has(parentDir)) {
          scannedParentDirs.add(parentDir);
          if (existsSync(parentDir)) {
            try {
              for (const entry of readdirSync(parentDir)) {
                if (entry.endsWith('.tar.zst')) sweepSearchSet.add(path.join(parentDir, entry));
              }
            } catch {
              // ignore unreadable parent dir
            }
          }
        }
      }
      const existingArchives = [...sweepSearchSet];
      if (existingArchives.length > 0) {
        await prepareDarwinNextestRuntime(
          options.workspaceRoot,
          existingArchives,
          manifest.targetTriple,
          baseEnv,
          quiet,
          log,
        );
      }
    }
    const runtimeOnlyByCwd = new Map<string, boolean>();
    for (const archive of manifest.nextestArchives) {
      const id = `${archive.project}:${archive.target}`;
      if (!canExecuteNative) {
        items.push({
          kind: 'nextest-archive',
          id,
          ok: true,
          skipped: true,
          durationMs: 0,
          exitCode: 0,
          detail: `skipped native execution on ${hostPlatform}/${hostArch} for ${manifest.targetTriple}`,
        });
        continue;
      }
      const absArchive = path.resolve(options.workspaceRoot, archive.archivePath);
      if (!existsSync(absArchive)) {
        items.push({
          kind: 'nextest-archive',
          id,
          ok: false,
          durationMs: 0,
          exitCode: 1,
          detail: `missing nextest archive: ${archive.archivePath}`,
        });
        if (failFast) break;
        continue;
      }
      const cwd = path.resolve(options.workspaceRoot, archive.cwd);
      let hasRuntimeOnlyProfile = runtimeOnlyByCwd.get(cwd);
      if (hasRuntimeOnlyProfile === undefined) {
        const nextestConfigPath = path.join(cwd, '.config/nextest.toml');
        hasRuntimeOnlyProfile =
          existsSync(nextestConfigPath) && readFileSync(nextestConfigPath, 'utf8').includes('[profile.runtime-only]');
        runtimeOnlyByCwd.set(cwd, hasRuntimeOnlyProfile);
      }
      // Prebuilt archives run via `cargo-nextest --archive-file` without Cargo driving them (CARGO is unset
      // even when Homebrew puts a `cargo` shim on ambient PATH), so select `runtime-only` whenever declared.
      const useRuntimeOnlyProfile = hasRuntimeOnlyProfile && !(archive.extraArgs ?? []).includes('--profile');
      const args = [
        'nextest',
        'run',
        ...(useRuntimeOnlyProfile ? ['--profile', 'runtime-only'] : []),
        '--archive-file',
        absArchive,
        '--workspace-remap',
        '.',
        '--no-tests=pass',
        '--user-config-file',
        'none',
        ...(archive.toolConfigPath !== undefined
          ? ['--tool-config-file', `smoo:${path.resolve(options.workspaceRoot, archive.toolConfigPath)}`]
          : []),
        ...(archive.extraArgs ?? []),
      ];
      log(`[platform-test-runner] nextest ${id} (${archive.archivePath})`);
      const res = await execCommand('cargo-nextest', args, {
        cwd,
        env: baseEnv,
        captureOutput: false,
        quiet,
        timeoutMs: archive.idleTimeoutMs,
      });
      const nextestVerdict: PlatformTestItemVerdict = {
        kind: 'nextest-archive',
        id,
        ok: res.exitCode === 0,
        durationMs: res.durationMs,
        exitCode: res.exitCode,
        ...(res.exitCode === 0 ? {} : { detail: `cargo-nextest exited with ${String(res.exitCode)}` }),
      };
      items.push(nextestVerdict);
      queueRemoteCachePass(archive.cacheKey, nextestVerdict);
      if (res.exitCode !== 0 && failFast) break;
    }
  }

  if (shouldContinue()) {
    for (const goEntry of manifest.goTestManifests ?? []) {
      const id = `${goEntry.project}:${goEntry.target}`;
      if (!canExecuteNative) {
        items.push({
          kind: 'go-test',
          id,
          ok: true,
          skipped: true,
          durationMs: 0,
          exitCode: 0,
          detail: `skipped native execution on ${hostPlatform}/${hostArch} for ${manifest.targetTriple}`,
        });
        continue;
      }
      const verdict = await runGoTestManifestEntry(goEntry, options.workspaceRoot, baseEnv, quiet, log);
      items.push(verdict);
      queueRemoteCachePass(goEntry.cacheKey, verdict);
      if (!verdict.ok && failFast) break;
    }
  }

  if (shouldContinue()) {
    for (const tsTest of manifest.tsTests) {
      const id = `${tsTest.project}:${tsTest.target}`;
      if (!canExecuteNative) {
        items.push({
          kind: 'ts-test',
          id,
          ok: true,
          skipped: true,
          durationMs: 0,
          exitCode: 0,
          detail: `skipped native execution on ${hostPlatform}/${hostArch} for ${manifest.targetTriple}`,
        });
        continue;
      }
      const cwd = path.resolve(options.workspaceRoot, tsTest.cwd);
      const testEnv: NodeJS.ProcessEnv = { ...baseEnv, ...tsTest.env };
      if (tsTest.target === 'napi-test' && !testEnv['NAPI_RS_NATIVE_LIBRARY_PATH']) {
        const projectRoot = tsTest.cwd.replace(/\/src$/, '');
        const matchingAddonPath =
          tsTest.nativeAddonPath ??
          manifest.binaryChecks.find(
            (check) =>
              check.path.endsWith('.node') &&
              (check.path.startsWith(`${projectRoot}/`) || check.path.includes(`/${tsTest.project}/`)),
          )?.path;
        if (matchingAddonPath !== undefined) {
          testEnv['NAPI_RS_NATIVE_LIBRARY_PATH'] = path.resolve(options.workspaceRoot, matchingAddonPath);
        }
      }
      log(`[platform-test-runner] ts-test ${id} (${tsTest.cwd}): ${tsTest.command}`);
      const res = await execCommand('bash', ['-c', tsTest.command], {
        cwd,
        env: testEnv,
        captureOutput: false,
        quiet,
        timeoutMs: tsTest.idleTimeoutMs,
      });
      const tsVerdict: PlatformTestItemVerdict = {
        kind: 'ts-test',
        id,
        ok: res.exitCode === 0,
        durationMs: res.durationMs,
        exitCode: res.exitCode,
        ...(res.exitCode === 0 ? {} : { detail: `command exited with ${String(res.exitCode)}` }),
      };
      items.push(tsVerdict);
      queueRemoteCachePass(tsTest.cacheKey, tsVerdict);
      if (res.exitCode !== 0 && failFast) break;
    }
  }

  const executableTestCount =
    manifest.nextestArchives.length +
    (manifest.goTestManifests?.length ?? 0) +
    manifest.tsTests.length +
    (manifest.cachedTestCount ?? 0);
  if (
    canExecuteNative &&
    manifest.binaryChecks.length > 0 &&
    executableTestCount === 0 &&
    options.allowBinaryChecksOnly !== true
  ) {
    items.push({
      kind: 'binary-check',
      id: 'platform-test-coverage',
      ok: false,
      durationMs: 0,
      exitCode: 1,
      detail: `refusing binary-check-only verification: ${String(manifest.binaryChecks.length)} binary check(s) planned with 0 executable tests`,
    });
  }

  const verdict: PlatformTestVerdict = {
    version: 1,
    ok: items.every((item) => item.ok),
    targetTriple: manifest.targetTriple,
    hostPlatform,
    hostArch,
    durationMs: Date.now() - runStart,
    items,
  };

  if (pendingCacheWrites.length > 0) {
    await Promise.all(pendingCacheWrites);
  }

  if (remoteCacheStoredCount > 0) {
    log(`[platform-test-runner] stored ${String(remoteCacheStoredCount)} verified pass verdict(s) in remote cache`);
  }
  if (options.verdictPath !== undefined) {
    mkdirSync(path.dirname(options.verdictPath), { recursive: true });
    writeFileSync(options.verdictPath, `${JSON.stringify(verdict, null, 2)}\n`, 'utf8');
  }

  return verdict;
}

export interface ZeroNxCollectedOutputFile {
  readonly path: string;
  readonly size: number;
  readonly mode: number;
  readonly sha256: string;
}

export interface ZeroNxCollectedOutputsManifest {
  readonly version: 4;
  readonly sourceSha: string;
  readonly files: readonly ZeroNxCollectedOutputFile[];
}

const validateCollectedOutputsManifest = typia.createValidate<ZeroNxCollectedOutputsManifest>();

/**
 * Zero-Nx, zero-compiler overlay of `smoo github-ci --collect-outputs` artifact trees.
 * Verifies `manifest.json` `sourceSha`, file sizes, SHA-256 digests, and path confinement
 * before copying files into `workspaceRoot` with their recorded POSIX permissions.
 */
export function applyCollectedOutputsZeroNx(
  workspaceRoot: string,
  directories: readonly string[],
  expectedSourceSha: string,
): number {
  if (directories[0] === undefined) {
    throw new Error('At least one collected output directory is required.');
  }
  if (!/^[0-9a-f]{40}$/i.test(expectedSourceSha)) {
    throw new Error(
      `Expected source SHA must be a 40-character git commit SHA, got ${JSON.stringify(expectedSourceSha)}`,
    );
  }
  const resolvedRoot = path.resolve(workspaceRoot);
  const seenDestinations = new Map<string, string>();
  const createdDirs = new Set<string>();
  let applied = 0;

  for (const dir of directories) {
    const resolvedDir = path.resolve(dir);
    const manifestPath = path.join(resolvedDir, 'manifest.json');
    if (!existsSync(manifestPath)) {
      throw new Error(`Missing collected outputs manifest at ${manifestPath}`);
    }
    const raw: unknown = JSON.parse(readFileSync(manifestPath, 'utf8'));
    const checked = validateCollectedOutputsManifest(raw);
    if (!checked.success) {
      const details = checked.errors.map((err) => `${err.path}: expected ${err.expected}`).join('; ');
      throw new Error(`Invalid collected outputs manifest ${manifestPath}: ${details}`);
    }
    const manifest = checked.data;
    if (manifest.sourceSha !== expectedSourceSha) {
      throw new Error(
        `Collected outputs manifest ${manifestPath} is for SHA ${manifest.sourceSha}, expected ${expectedSourceSha}`,
      );
    }
    const stagedRoot = path.join(resolvedDir, 'workspace');
    for (const file of manifest.files) {
      const normalizedRel = file.path.split('\\').join('/');
      if (normalizedRel.startsWith('/') || normalizedRel.split('/').includes('..') || normalizedRel.length === 0) {
        throw new Error(`Refusing unsafe collected output path ${JSON.stringify(file.path)} in ${manifestPath}`);
      }
      const existingSource = seenDestinations.get(normalizedRel);
      if (existingSource !== undefined && existingSource !== file.sha256) {
        throw new Error(`Conflicting staged output for ${normalizedRel} across collected trees`);
      }
      const srcPath = path.resolve(stagedRoot, normalizedRel);
      if (!srcPath.startsWith(`${stagedRoot}${path.sep}`)) {
        throw new Error(`Staged file escapes artifact root: ${srcPath}`);
      }
      const st = lstatSync(srcPath);
      if (st.isSymbolicLink() || !st.isFile()) {
        throw new Error(`Refusing non-regular staged output ${srcPath}`);
      }
      if (st.size !== file.size) {
        throw new Error(`Size mismatch for ${normalizedRel}: expected ${String(file.size)}, got ${String(st.size)}`);
      }
      const bytes = readFileSync(srcPath);
      const digest = createHash('sha256').update(bytes).digest('hex');
      if (digest !== file.sha256) {
        throw new Error(`SHA-256 mismatch for ${normalizedRel}: expected ${file.sha256}, got ${digest}`);
      }
      const destPath = path.resolve(resolvedRoot, normalizedRel);
      if (!destPath.startsWith(`${resolvedRoot}${path.sep}`)) {
        throw new Error(`Destination path escapes workspace root: ${destPath}`);
      }
      const destDir = path.dirname(destPath);
      if (!createdDirs.has(destDir)) {
        mkdirSync(destDir, { recursive: true });
        createdDirs.add(destDir);
      }
      writeFileSync(destPath, bytes);
      chmodSync(destPath, file.mode & 0o7777);
      seenDestinations.set(normalizedRel, file.sha256);
      applied += 1;
    }
  }
  return applied;
}

export function renderPlatformTestRunnerScript(manifestRelativePath = PLATFORM_TEST_MANIFEST_FILENAME): string {
  return `#!/usr/bin/env bash
# Generated by @smoothbricks/nx-plugin/platform-test-runner.
# Executes cross-compiled nextest archives, regular TS/Bun platform tests, and
# binary verification inside the repo's lightweight testRuntimeProfile.
set -euo pipefail
MANIFEST="\${1:-${manifestRelativePath}}"
exec bun node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-platform-test-runner.js run --manifest "$MANIFEST" "\${@:2}"
`;
}

interface PrebuiltGoTestsManifest {
  readonly version: 1;
  readonly tests: readonly {
    readonly binary: string;
    readonly dir: string;
    readonly importPath: string;
  }[];
}

const validatePrebuiltGoTestsManifest = typia.createValidate<PrebuiltGoTestsManifest>();

async function prepareDarwinNextestRuntime(
  workspaceRoot: string,
  absArchives: readonly string[],
  targetTriple: string,
  env: NodeJS.ProcessEnv,
  quiet: boolean,
  log: (msg: string) => void,
): Promise<void> {
  const apfsRootScript = path.join(workspaceRoot, 'packages/6-platform/cowshed/scripts/apfs-test-root.ts');
  if (existsSync(apfsRootScript)) {
    log('[platform-test-runner] provisioning Darwin APFS test root');
    await execCommand('bun', [apfsRootScript], {
      cwd: path.dirname(path.dirname(apfsRootScript)),
      env,
      captureOutput: false,
      quiet,
      timeoutMs: 60_000,
    });
  }
  const sweepMember = `target/${targetTriple}/debug/cowshed-test-sweep`;
  const sweepDest = path.join(workspaceRoot, 'packages/6-platform/cowshed/.cache/apfs-test-sweep/cowshed-test-sweep');
  if (!existsSync(sweepDest)) {
    for (const absArchive of absArchives) {
      const check = await execCommand('tar', ['-tf', absArchive, sweepMember], {
        cwd: workspaceRoot,
        env,
        captureOutput: true,
        quiet: true,
        timeoutMs: 30_000,
      });
      if (check.exitCode === 0) {
        mkdirSync(path.dirname(sweepDest), { recursive: true });
        const extracted = await execCommand(
          'sh',
          ['-c', 'tar -xOf "$1" "$2" > "$3" && chmod 0755 "$3"', '_', absArchive, sweepMember, sweepDest],
          { cwd: workspaceRoot, env, captureOutput: true, quiet: true, timeoutMs: 30_000 },
        );
        if (extracted.exitCode === 0) {
          log(`[platform-test-runner] extracted ${sweepMember} -> ${path.relative(workspaceRoot, sweepDest)}`);
          break;
        }
      }
    }
  }
  if (existsSync(sweepDest)) {
    env.COWSHED_TEST_SWEEP = sweepDest;
  }
}

async function runGoTestManifestEntry(
  entry: PlatformGoTestManifestEntry,
  workspaceRoot: string,
  env: NodeJS.ProcessEnv,
  quiet: boolean,
  log: (msg: string) => void,
): Promise<PlatformTestItemVerdict> {
  const start = Date.now();
  const id = `${entry.project}:${entry.target}`;
  const absManifest = path.resolve(workspaceRoot, entry.manifestPath);
  if (!existsSync(absManifest)) {
    return {
      kind: 'go-test',
      id,
      ok: false,
      durationMs: Date.now() - start,
      exitCode: 1,
      detail: `missing Go test manifest: ${entry.manifestPath}`,
    };
  }
  const raw: unknown = JSON.parse(readFileSync(absManifest, 'utf8'));
  const checked = validatePrebuiltGoTestsManifest(raw);
  if (!checked.success) {
    return {
      kind: 'go-test',
      id,
      ok: false,
      durationMs: Date.now() - start,
      exitCode: 1,
      detail: `invalid Go test manifest ${entry.manifestPath}`,
    };
  }
  const baseDir = path.dirname(absManifest);
  if (checked.data.tests.length === 0) {
    return {
      kind: 'go-test',
      id,
      ok: false,
      durationMs: Date.now() - start,
      exitCode: 1,
      detail: `Go test manifest ${entry.manifestPath} lists 0 test binaries`,
    };
  }
  for (const testBin of checked.data.tests) {
    const absBin = path.resolve(baseDir, testBin.binary);
    const absDir = path.resolve(baseDir, testBin.dir);
    if (!existsSync(absBin)) {
      return {
        kind: 'go-test',
        id,
        ok: false,
        durationMs: Date.now() - start,
        exitCode: 1,
        detail: `missing Go test binary: ${absBin}`,
      };
    }
    chmodSync(absBin, 0o755);
    log(`[platform-test-runner] go-test ${id} (${testBin.importPath})`);
    const res = await execCommand(absBin, ['-test.v', '-test.timeout=10m'], {
      cwd: absDir,
      env,
      captureOutput: false,
      quiet,
      timeoutMs: entry.timeoutMs ?? 600_000,
    });
    if (res.exitCode !== 0) {
      return {
        kind: 'go-test',
        id,
        ok: false,
        durationMs: Date.now() - start,
        exitCode: res.exitCode,
        detail: `Go test binary ${testBin.importPath} exited with ${String(res.exitCode)}`,
      };
    }
  }
  return {
    kind: 'go-test',
    id,
    ok: true,
    durationMs: Date.now() - start,
    exitCode: 0,
  };
}
