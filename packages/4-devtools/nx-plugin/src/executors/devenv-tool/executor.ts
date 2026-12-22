import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { existsSync, readFileSync, realpathSync } from 'node:fs';
import { mkdir, rm, symlink, writeFile } from 'node:fs/promises';
import { delimiter, dirname, isAbsolute, join, resolve } from 'node:path';
import typia from 'typia';
import type { DevenvToolOptions } from './schema.js';

export interface DevenvToolContext {
  readonly root: string;
}

export interface DevenvToolResult {
  readonly success: boolean;
}

export interface DevenvToolReceipt {
  readonly flakeRef: string;
  readonly attribute: string;
  readonly system: string;
  readonly storePath: string;
  readonly toolchainManifest?: string;
}

export interface DevenvToolRunner {
  nixBuild(installable: string, cwd: string): Promise<string | null>;
  findAmbientScriptcToolchain(env: NodeJS.ProcessEnv): string | null;
}

interface FlakeLockLocked {
  readonly type?: string;
  readonly owner?: string;
  readonly repo?: string;
  readonly rev?: string;
  readonly url?: string;
  readonly path?: string;
}

interface FlakeLockNode {
  readonly inputs?: Readonly<Record<string, string | readonly string[]>>;
  readonly locked?: FlakeLockLocked;
}

interface FlakeLockFile {
  readonly root?: string;
  readonly nodes?: Readonly<Record<string, FlakeLockNode>>;
}

interface ScriptcRuntimePackEntry {
  readonly target: string;
  readonly path: string;
}

interface ScriptcToolchainManifest {
  readonly schema?: string;
  readonly compiler_version?: string;
  readonly target?: string;
  readonly ts7?: string;
  readonly tsc_ts?: string;
  readonly llvm_package?: string;
  readonly runtime_pack?: string;
  readonly runtime_packs?: readonly ScriptcRuntimePackEntry[];
  readonly runtime_sources?: string;
  readonly declarations?: string;
  readonly wasi_node_runner?: string;
  readonly linker?: string;
  readonly linker_args?: readonly string[];
  readonly dsymutil?: string;
}

const parseFlakeLock = typia.json.createIsParse<FlakeLockFile>();
interface RuntimePackManifest {
  readonly package?: string;
  readonly version?: string;
  readonly target?: string | { readonly name?: string };
}

const parseScriptcManifest = typia.json.createIsParse<ScriptcToolchainManifest>();
const parseRuntimePackManifest = typia.json.createIsParse<RuntimePackManifest>();
const parseReceipt = typia.json.createIsParse<DevenvToolReceipt>();

const DEFAULT_LOCK_CANDIDATES = ['tooling/direnv/devenv.lock', 'devenv.lock'] as const;

/** Map Node's `(platform, arch)` to a Nix `system` triple, or `null` when unsupported. */
export function hostNixSystem(
  platform: NodeJS.Platform = process.platform,
  arch: string = process.arch,
): string | null {
  if (platform === 'linux' && arch === 'x64') return 'x86_64-linux';
  if (platform === 'linux' && arch === 'arm64') return 'aarch64-linux';
  if (platform === 'darwin' && arch === 'arm64') return 'aarch64-darwin';
  if (platform === 'darwin' && arch === 'x64') return 'x86_64-darwin';
  return null;
}

/** Resolve the workspace's `devenv.lock` path, returning `null` when none exists. */
export function resolveDevenvLockPath(workspaceRoot: string, lockOverride?: string): string | null {
  if (lockOverride !== undefined && lockOverride.trim() !== '') {
    const candidate = isAbsolute(lockOverride) ? lockOverride : join(workspaceRoot, lockOverride);
    return existsSync(candidate) ? candidate : null;
  }
  for (const rel of DEFAULT_LOCK_CANDIDATES) {
    const candidate = join(workspaceRoot, rel);
    if (existsSync(candidate)) return candidate;
  }
  return null;
}

/** Check whether a `devenv.lock` declares a given root flake input (e.g. `scriptc`). */
export function devenvLockHasInput(lockPath: string, inputName: string): boolean {
  try {
    return resolveDevenvInputFlakeRef(lockPath, inputName) !== null;
  } catch {
    return false;
  }
}

/**
 * Resolve a root input from a Nix `devenv.lock` / `flake.lock` to a concrete pinned flake reference
 * (`github:<owner>/<repo>/<rev>`, `gitlab:...`, `path:...`, or URL).
 */
export function resolveDevenvInputFlakeRef(lockPath: string, inputName: string): string | null {
  const lock = parseFlakeLock(readFileSync(lockPath, 'utf8'));
  if (lock === null || lock.nodes === undefined) return null;
  const rootName = typeof lock.root === 'string' && lock.root !== '' ? lock.root : 'root';
  const rootNode = lock.nodes[rootName];
  if (rootNode?.inputs === undefined) return null;
  const targetRef = rootNode.inputs[inputName];
  const nodeName = typeof targetRef === 'string' ? targetRef : Array.isArray(targetRef) ? targetRef[0] : undefined;
  if (typeof nodeName !== 'string' || nodeName === '') return null;
  const locked = lock.nodes[nodeName]?.locked;
  if (locked === undefined) return null;

  if (locked.type === 'github' && locked.owner && locked.repo && locked.rev) {
    return `github:${locked.owner}/${locked.repo}/${locked.rev}`;
  }
  if (locked.type === 'gitlab' && locked.owner && locked.repo && locked.rev) {
    return `gitlab:${locked.owner}/${locked.repo}/${locked.rev}`;
  }
  if (locked.type === 'path' && locked.path) {
    const baseDir = dirname(lockPath);
    const absPath = isAbsolute(locked.path) ? locked.path : resolve(baseDir, locked.path);
    return `path:${absPath}`;
  }
  if (locked.type === 'git' && locked.url) {
    return locked.rev ? `git+${locked.url}?rev=${locked.rev}` : `git+${locked.url}`;
  }
  if (locked.type === 'tarball' && locked.url) {
    return locked.url;
  }
  return null;
}

/**
 * Locate the ambient `scriptc.json` toolchain manifest from `SCRIPTC_TOOLCHAIN` or by inspecting the
 * Nix `scriptc` / `scriptc-native` wrapper scripts on `PATH`.
 */
export function findAmbientScriptcToolchain(env: NodeJS.ProcessEnv = process.env): string | null {
  const direct = env.SCRIPTC_TOOLCHAIN?.trim();
  if (direct !== undefined && direct !== '' && existsSync(direct)) return direct;

  const pathEnv = env.PATH ?? '';
  for (const dir of pathEnv.split(delimiter)) {
    if (dir === '') continue;
    for (const candidateName of ['scriptc-native', 'scriptc']) {
      const binPath = join(dir, candidateName);
      if (!existsSync(binPath)) continue;
      const manifest = extractToolchainPathFromWrapper(binPath, 0);
      if (manifest !== null && existsSync(manifest)) return manifest;
    }
  }
  return null;
}

function extractToolchainPathFromWrapper(scriptPath: string, depth: number): string | null {
  if (depth > 4) return null;
  const adjacent = join(dirname(scriptPath), 'scriptc.json');
  if (existsSync(adjacent)) return adjacent;
  let resolvedPath = scriptPath;
  try {
    resolvedPath = realpathSync(scriptPath);
    const resolvedAdjacent = join(dirname(resolvedPath), 'scriptc.json');
    if (existsSync(resolvedAdjacent)) return resolvedAdjacent;
  } catch {
    // Keep original path when symlink resolution fails.
  }

  let content: string;
  try {
    content = readFileSync(resolvedPath, 'utf8');
  } catch {
    return null;
  }
  if (!content.startsWith('#!')) return null;

  const toolchainMatch = /SCRIPTC_TOOLCHAIN="\$\{SCRIPTC_TOOLCHAIN:-([^}]+)\}"/u.exec(content);
  if (toolchainMatch?.[1] !== undefined) return toolchainMatch[1];

  const execMatches = [...content.matchAll(/exec\s+"([^"]*scriptc-native[^"]*)"/gu)];
  for (const match of execMatches) {
    const targetPath = match[1];
    if (
      targetPath !== undefined &&
      targetPath !== scriptPath &&
      targetPath !== resolvedPath &&
      existsSync(targetPath)
    ) {
      const found = extractToolchainPathFromWrapper(targetPath, depth + 1);
      if (found !== null) return found;
    }
  }
  return null;
}

function readScriptcManifest(manifestPath: string): ScriptcToolchainManifest | null {
  try {
    return parseScriptcManifest(readFileSync(manifestPath, 'utf8'));
  } catch {
    return null;
  }
}

function scriptcManifestTargetName(target: string): string {
  if (target === 'darwin-arm64') return 'macos-arm64';
  if (target === 'darwin-x64') return 'macos-x64';
  return target;
}

function manifestHasTargetRuntime(manifestPath: string, target: string): boolean {
  const manifest = readScriptcManifest(manifestPath);
  if (manifest?.runtime_packs === undefined) return false;
  const manifestDir = dirname(manifestPath);
  const canonicalTarget = scriptcManifestTargetName(target);
  for (const pack of manifest.runtime_packs) {
    if (pack.target !== target && pack.target !== canonicalTarget) continue;
    const absPackDir = isAbsolute(pack.path) ? pack.path : resolve(manifestDir, pack.path);
    if (existsSync(join(absPackDir, 'runtime-pack.json')) || existsSync(join(absPackDir, 'artifacts'))) {
      return true;
    }
  }
  return false;
}

function rebaseRelativePath(baseDir: string, value: string | undefined): string | undefined {
  if (value === undefined) return undefined;
  return value.startsWith('./') || value.startsWith('../') ? resolve(baseDir, value) : value;
}

async function writeMergedScriptcManifest(
  baseManifestPath: string,
  target: string,
  storePath: string,
  outDir: string,
): Promise<string> {
  const runtimeDir = join(outDir, `runtime-${target}`);
  await rm(runtimeDir, { recursive: true, force: true });
  await mkdir(runtimeDir, { recursive: true });
  let packName = `@scriptc/runtime-${target}`;
  let packVersion = '0.0.0';
  let packTarget = scriptcManifestTargetName(target);
  try {
    const parsedPack = parseRuntimePackManifest(readFileSync(join(storePath, 'runtime-pack.json'), 'utf8'));
    if (parsedPack?.package !== undefined && parsedPack.package.length > 0) packName = parsedPack.package;
    if (parsedPack?.version !== undefined && parsedPack.version.length > 0) packVersion = parsedPack.version;
    const rawTarget = typeof parsedPack?.target === 'string' ? parsedPack.target : parsedPack?.target?.name;
    if (rawTarget !== undefined && rawTarget.length > 0) packTarget = rawTarget;
  } catch {
    // Fall back to default package metadata when runtime-pack.json is absent.
  }
  await writeFile(
    join(runtimeDir, 'package.json'),
    `${JSON.stringify({ name: packName, version: packVersion }, null, 2)}\n`,
  );
  await symlink(join(storePath, 'artifacts'), join(runtimeDir, 'artifacts'));
  await symlink(join(storePath, 'runtime-pack.json'), join(runtimeDir, 'runtime-pack.json'));

  const baseManifest = readScriptcManifest(baseManifestPath) ?? {};
  const baseDir = dirname(baseManifestPath);
  const existingPacks: ScriptcRuntimePackEntry[] = [];
  if (baseManifest.runtime_packs !== undefined) {
    for (const pack of baseManifest.runtime_packs) {
      if (pack.target === target || pack.target === packTarget) continue;
      const absPath = isAbsolute(pack.path) ? pack.path : resolve(baseDir, pack.path);
      existingPacks.push({ target: pack.target, path: absPath });
    }
  }
  existingPacks.push({ target: packTarget, path: `./runtime-${target}` });

  const ts7 = rebaseRelativePath(baseDir, baseManifest.ts7);
  const tscTs = rebaseRelativePath(baseDir, baseManifest.tsc_ts);
  const llvmPackage = rebaseRelativePath(baseDir, baseManifest.llvm_package);
  const runtimePack = rebaseRelativePath(baseDir, baseManifest.runtime_pack);
  const runtimeSources = rebaseRelativePath(baseDir, baseManifest.runtime_sources);
  const declarations = rebaseRelativePath(baseDir, baseManifest.declarations);
  const wasiNodeRunner = rebaseRelativePath(baseDir, baseManifest.wasi_node_runner);

  const merged: ScriptcToolchainManifest = {
    ...baseManifest,
    ...(ts7 === undefined ? {} : { ts7 }),
    ...(tscTs === undefined ? {} : { tsc_ts: tscTs }),
    ...(llvmPackage === undefined ? {} : { llvm_package: llvmPackage }),
    ...(runtimePack === undefined ? {} : { runtime_pack: runtimePack }),
    ...(runtimeSources === undefined ? {} : { runtime_sources: runtimeSources }),
    ...(declarations === undefined ? {} : { declarations }),
    ...(wasiNodeRunner === undefined ? {} : { wasi_node_runner: wasiNodeRunner }),
    runtime_packs: existingPacks,
  };

  const overlayPath = join(outDir, 'scriptc.json');
  await writeFile(overlayPath, `${JSON.stringify(merged, null, 2)}\n`);
  return './scriptc.json';
}

async function defaultNixBuild(installable: string, cwd: string): Promise<string | null> {
  const child = spawn('nix', ['build', '--no-link', '--print-out-paths', installable], {
    cwd,
    stdio: ['ignore', 'pipe', 'inherit'],
    windowsHide: true,
  });
  let stdout = '';
  child.stdout?.setEncoding('utf8');
  child.stdout?.on('data', (chunk: string) => {
    stdout += chunk;
  });
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: nix build duration depends on whether the derivation hits the binary cache or compiles from source; the enclosing Nx / operator timeout bounds it
  await once(child, 'exit');
  if (child.exitCode !== 0 || child.signalCode !== null) return null;
  const firstLine = stdout
    .split(/\r?\n/u)
    .map((line) => line.trim())
    .find((line) => line.length > 0);
  return firstLine ?? null;
}

export async function runDevenvTool(
  options: DevenvToolOptions,
  context: DevenvToolContext,
  runner: DevenvToolRunner = {
    nixBuild: defaultNixBuild,
    findAmbientScriptcToolchain,
  },
  env: NodeJS.ProcessEnv = process.env,
  platform: NodeJS.Platform = process.platform,
  arch: string = process.arch,
): Promise<DevenvToolResult> {
  const system = hostNixSystem(platform, arch);
  if (system === null) {
    console.error(`devenv-tool: unsupported host platform ${platform}/${arch}`);
    return { success: false };
  }
  const lockPath = resolveDevenvLockPath(context.root, options.devenvLock);
  if (lockPath === null) {
    console.error(`devenv-tool: could not locate devenv.lock in ${context.root}`);
    return { success: false };
  }
  const flakeRef = resolveDevenvInputFlakeRef(lockPath, options.input);
  if (flakeRef === null) {
    console.error(`devenv-tool: input "${options.input}" not found in ${lockPath}`);
    return { success: false };
  }

  const outputPath = isAbsolute(options.outputFile) ? options.outputFile : join(context.root, options.outputFile);
  const outDir = dirname(outputPath);
  await mkdir(outDir, { recursive: true });

  if (existsSync(outputPath)) {
    try {
      const existing = parseReceipt(readFileSync(outputPath, 'utf8'));
      if (
        existing !== null &&
        existing.flakeRef === flakeRef &&
        existing.attribute === options.attribute &&
        existing.system === system &&
        (existing.storePath === undefined || existsSync(existing.storePath)) &&
        (options.mode !== 'scriptc-runtime' ||
          (existing.toolchainManifest !== undefined &&
            existsSync(
              isAbsolute(existing.toolchainManifest)
                ? existing.toolchainManifest
                : resolve(outDir, existing.toolchainManifest),
            )))
      ) {
        return { success: true };
      }
    } catch {
      // Re-realize when an existing receipt cannot be read.
    }
  }

  if (options.mode === 'scriptc-runtime') {
    const target = options.scriptcTarget?.trim();
    if (target === undefined || target === '') {
      console.error('devenv-tool: mode "scriptc-runtime" requires scriptcTarget');
      return { success: false };
    }
    const baseManifest = runner.findAmbientScriptcToolchain(env);
    if (baseManifest !== null && manifestHasTargetRuntime(baseManifest, target)) {
      const receipt: DevenvToolReceipt = {
        flakeRef,
        attribute: options.attribute,
        system,
        storePath: dirname(baseManifest),
        toolchainManifest: baseManifest,
      };
      await writeFile(outputPath, `${JSON.stringify(receipt, null, 2)}\n`);
      return { success: true };
    }

    const installable = `${flakeRef}#packages.${system}.${options.attribute}`;
    const storePath = await runner.nixBuild(installable, context.root);
    if (storePath === null) {
      console.error(`devenv-tool: nix build failed for ${installable}`);
      return { success: false };
    }

    const toolchainManifest =
      baseManifest !== null ? await writeMergedScriptcManifest(baseManifest, target, storePath, outDir) : undefined;
    const receipt: DevenvToolReceipt = {
      flakeRef,
      attribute: options.attribute,
      system,
      storePath,
      ...(toolchainManifest === undefined ? {} : { toolchainManifest }),
    };
    await writeFile(outputPath, `${JSON.stringify(receipt, null, 2)}\n`);
    return { success: true };
  }

  const installable = `${flakeRef}#packages.${system}.${options.attribute}`;
  const storePath = await runner.nixBuild(installable, context.root);
  if (storePath === null) {
    console.error(`devenv-tool: nix build failed for ${installable}`);
    return { success: false };
  }
  const receipt: DevenvToolReceipt = {
    flakeRef,
    attribute: options.attribute,
    system,
    storePath,
  };
  await writeFile(outputPath, `${JSON.stringify(receipt, null, 2)}\n`);
  return { success: true };
}

export default function devenvToolExecutor(
  options: DevenvToolOptions,
  context: DevenvToolContext,
): Promise<DevenvToolResult> {
  return runDevenvTool(options, context);
}
