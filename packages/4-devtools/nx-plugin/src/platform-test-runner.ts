/**
 * Cross-platform test manifest planner and lightweight native executor.
 *
 * Exported as `@smoothbricks/nx-plugin/platform-test-runner` so both `smoo`-managed
 * CI/publish workflows and `kilnx` (local or `nxrd`-dispatched remote macOS verification)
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
  copyFileSync,
  existsSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import path from 'node:path';
import typia from 'typia';

export const PLATFORM_TEST_MANIFEST_FILENAME = 'platform-test-manifest.json';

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
}

export interface PlatformGoTestManifestEntry {
  readonly project: string;
  readonly target: string;
  /** Path to `go-tests.json` manifest written by `smoo-nx-go-test-build`, relative to workspace root. */
  readonly manifestPath: string;
  readonly timeoutMs?: number;
}

export interface PlatformBinaryCheckEntry {
  /** Binary path relative to workspace root. */
  readonly path: string;
  readonly expectedArch: TargetArch;
  readonly expectedFormat: TargetBinaryFormat;
  /** Optional argv to smoke-execute when running on a matching native host. */
  readonly smokeArgs?: readonly string[];
}

export interface PlatformTestManifest {
  readonly version: 1;
  readonly targetTriple: string;
  readonly targetArch: TargetArch;
  readonly targetFormat: TargetBinaryFormat;
  readonly sourceSha?: string;
  readonly nextestArchives: readonly PlatformNextestArchiveEntry[];
  readonly goTestManifests?: readonly PlatformGoTestManifestEntry[];
  readonly tsTests: readonly PlatformTsTestEntry[];
  readonly binaryChecks: readonly PlatformBinaryCheckEntry[];
}

export interface MinimalProjectTarget {
  readonly executor?: string;
  readonly options?: Readonly<Record<string, unknown>>;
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

export interface RunPlatformTestManifestOptions {
  readonly workspaceRoot: string;
  readonly env?: NodeJS.ProcessEnv;
  /** Override host platform/arch detection (used in unit tests). */
  readonly hostPlatform?: NodeJS.Platform;
  readonly hostArch?: string;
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
} {
  const arch: TargetArch = triple.startsWith('aarch64-') || triple.startsWith('arm64-') ? 'arm64' : 'x64';
  const isDarwin = triple.includes('apple-darwin') || triple.endsWith('-macos');
  const format: TargetBinaryFormat = isDarwin ? 'macho' : 'elf';
  const dirName = isDarwin ? `darwin-${arch}` : `linux-${arch}-gnu`;
  return { arch, format, dirName };
}

function resolveInterpolatedCwd(rawCwd: unknown, projectRoot: string): string {
  if (typeof rawCwd !== 'string' || rawCwd.trim().length === 0) {
    return projectRoot || '.';
  }
  return rawCwd.replaceAll('{projectRoot}', projectRoot).replaceAll('{workspaceRoot}', '.').replace(/^\.\//, '') || '.';
}

function extractStringRecord(raw: unknown): Readonly<Record<string, string>> | undefined {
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

function shouldIncludeTsTestTarget(targetName: string, target: MinimalProjectTarget): boolean {
  if (EXCLUDED_TS_TEST_PREFIXES.some((prefix) => targetName.startsWith(prefix))) {
    return false;
  }
  const command = target.options?.['command'];
  if (typeof command !== 'string' || !isRunnableTsTestCommand(command)) {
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

export function planPlatformTestManifest(input: PlanPlatformTestManifestInput): PlatformTestManifest {
  const { arch, format, dirName } = parseTargetTripleMeta(input.targetTriple);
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
          target: targetOverride ?? `cargo-cross-test-crate-${crateName}-${input.targetTriple}`,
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
      target: targetOverride ?? `cargo-cross-test-${input.targetTriple}`,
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
    const defaultArchiveDir = `.cache/nextest/archive-${input.targetTriple}`;
    const defaultArchive = `.cache/nextest/archive-${input.targetTriple}.tar.zst`;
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
        target: item.target ?? `go-cross-test-${input.targetTriple}`,
        manifestPath: rel,
      });
    }
  } else {
    const defaultGoManifest = `.cache/go-tests-${input.targetTriple}/go-tests.json`;
    for (const projectName of Object.keys(input.projects).sort()) {
      const node = input.projects[projectName];
      if (node === undefined) continue;
      const rel = path.posix.join(node.root || '.', defaultGoManifest).replace(/^\.\//, '');
      if (!seenGoManifests.has(rel) && existsSync(path.resolve(input.workspaceRoot, rel))) {
        seenGoManifests.add(rel);
        goTestManifests.push({
          project: projectName,
          target: `go-cross-test-${input.targetTriple}`,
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
    const targets = node.targets ?? {};
    for (const targetName of Object.keys(targets).sort()) {
      const target = targets[targetName];
      if (target === undefined || !shouldIncludeTsTestTarget(targetName, target)) continue;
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
  const binaryChecks = collectPlatformBinaries(input.workspaceRoot, binaryScanDirs, arch, format);

  return {
    version: 1,
    targetTriple: input.targetTriple,
    targetArch: arch,
    targetFormat: format,
    ...(input.sourceSha === undefined ? {} : { sourceSha: input.sourceSha }),
    nextestArchives,
    ...(goTestManifests.length === 0 ? {} : { goTestManifests }),
    tsTests,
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
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: child execution is bounded by options.timeoutMs when set and by the enclosing workflow/kilnx job timeout otherwise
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
    const magic = readFileSync(absPath).subarray(0, 4);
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

  for (const check of manifest.binaryChecks) {
    log(`[platform-test-runner] binary-check ${check.path} (${check.expectedFormat}/${check.expectedArch})`);
    const verdict = await runBinaryCheck(check, options.workspaceRoot, baseEnv, hostPlatform, hostArch, quiet);
    items.push(verdict);
    if (!verdict.ok && failFast) break;
  }

  const shouldContinue = (): boolean => !failFast || items.every((item) => item.ok);
  const canExecuteNative =
    ((manifest.targetFormat === 'macho' && hostPlatform === 'darwin') ||
      (manifest.targetFormat === 'elf' && hostPlatform === 'linux')) &&
    ((manifest.targetArch === 'arm64' && hostArch === 'arm64') ||
      (manifest.targetArch === 'x64' && hostArch === 'x64'));

  if (shouldContinue()) {
    if (canExecuteNative && hostPlatform === 'darwin' && manifest.nextestArchives.length > 0) {
      const existingArchives = manifest.nextestArchives
        .map((archive) => path.resolve(options.workspaceRoot, archive.archivePath))
        .filter((absPath) => existsSync(absPath));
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
      const nextestConfigPath = path.join(cwd, '.config/nextest.toml');
      const hasRuntimeOnlyProfile =
        existsSync(nextestConfigPath) && readFileSync(nextestConfigPath, 'utf8').includes('[profile.runtime-only]');
      const cargoOnPath = await isCommandAvailable('cargo', cwd, baseEnv);
      const useRuntimeOnlyProfile =
        hasRuntimeOnlyProfile && !cargoOnPath && !(archive.extraArgs ?? []).includes('--profile');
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
      items.push({
        kind: 'nextest-archive',
        id,
        ok: res.exitCode === 0,
        durationMs: res.durationMs,
        exitCode: res.exitCode,
        ...(res.exitCode === 0 ? {} : { detail: `cargo-nextest exited with ${String(res.exitCode)}` }),
      });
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
        const matchingAddon = manifest.binaryChecks.find(
          (check) =>
            check.path.endsWith('.node') &&
            (check.path.startsWith(`${projectRoot}/`) || check.path.includes(`/${tsTest.project}/`)),
        );
        if (matchingAddon !== undefined) {
          testEnv['NAPI_RS_NATIVE_LIBRARY_PATH'] = path.resolve(options.workspaceRoot, matchingAddon.path);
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
      items.push({
        kind: 'ts-test',
        id,
        ok: res.exitCode === 0,
        durationMs: res.durationMs,
        exitCode: res.exitCode,
        ...(res.exitCode === 0 ? {} : { detail: `command exited with ${String(res.exitCode)}` }),
      });
      if (res.exitCode !== 0 && failFast) break;
    }
  }

  const executableTestCount =
    manifest.nextestArchives.length + (manifest.goTestManifests?.length ?? 0) + manifest.tsTests.length;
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
  if (directories.length === 0) {
    throw new Error('At least one collected output directory is required.');
  }
  if (!/^[0-9a-f]{40}$/i.test(expectedSourceSha)) {
    throw new Error(
      `Expected source SHA must be a 40-character git commit SHA, got ${JSON.stringify(expectedSourceSha)}`,
    );
  }
  const resolvedRoot = path.resolve(workspaceRoot);
  const seenDestinations = new Map<string, string>();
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
      mkdirSync(path.dirname(destPath), { recursive: true });
      copyFileSync(srcPath, destPath);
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

async function isCommandAvailable(command: string, cwd: string, env: NodeJS.ProcessEnv): Promise<boolean> {
  const res = await execCommand('sh', ['-c', `command -v "$1" >/dev/null 2>&1`, '_', command], {
    cwd,
    env,
    captureOutput: true,
    quiet: true,
    timeoutMs: 5_000,
  });
  return res.exitCode === 0;
}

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
