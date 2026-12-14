import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { dirname, join, posix, relative, resolve } from 'node:path';
import typia from 'typia';
import type { PackageExports, PackageJson } from '../lib/json.js';
import { getWorkspacePackages, type PackageInfo, runtimeDependencyFields } from '../lib/workspace.js';

/** Nx tag marking a `private: true` workspace leaf bundled into published `dist/` at pack time. */
const DIST_INTERNAL_TAG = 'dist:internal';

/** Subdirectory under a published package's `dist/` holding bundled `dist:internal` leaves. */
const BUNDLED_INTERNAL_DIR = '_internal';

interface TsconfigOutDirShape {
  readonly compilerOptions?: {
    readonly outDir?: string;
  };
}

const isTsconfigOutDirShape = typia.createIs<TsconfigOutDirShape>();

/** True when `pkg` is a private workspace leaf meant to be bundled into published packages at pack time. */
export function isDistInternalPackage(pkg: Pick<PackageInfo, 'private' | 'tags'>): boolean {
  return pkg.private === true && pkg.tags.includes(DIST_INTERNAL_TAG);
}

export interface DistInternalClosure {
  /** Transitive `dist:internal` workspace leaves reachable from the host package's `dependencies`. */
  readonly internalDeps: readonly PackageInfo[];
  /** Non-workspace runtime dependencies declared by bundled `dist:internal` leaves. */
  readonly hoistedExternalDeps: Readonly<Record<string, string>>;
  /** Publishable workspace dependencies reached transitively through `dist:internal` leaves. */
  readonly transitiveWorkspaceDeps: readonly PackageInfo[];
}

/**
 * Collect the transitive closure of `dist:internal` workspace leaves imported by `manifest.dependencies`,
 * along with any external or publishable workspace dependencies those leaves require at runtime.
 */
export function collectDistInternalClosure(
  root: string,
  manifest: PackageJson,
  workspacePackages: readonly PackageInfo[] = getWorkspacePackages(root),
): DistInternalClosure {
  const byName = new Map(workspacePackages.map((pkg) => [pkg.name, pkg]));
  const internalMap = new Map<string, PackageInfo>();
  const transitiveWorkspaceMap = new Map<string, PackageInfo>();
  const hoistedExternalDeps: Record<string, string> = {};
  const queue: PackageInfo[] = [];

  for (const depName of Object.keys(manifest.dependencies ?? {})) {
    const dep = byName.get(depName);
    if (dep !== undefined && isDistInternalPackage(dep)) {
      internalMap.set(dep.name, dep);
      queue.push(dep);
    }
  }

  let current = queue.pop();
  while (current !== undefined) {
    for (const field of runtimeDependencyFields) {
      const deps = current.json[field];
      if (!deps) continue;
      for (const [depName, range] of Object.entries(deps)) {
        const wsDep = byName.get(depName);
        if (wsDep === undefined) {
          if (field === 'dependencies') {
            const existing = hoistedExternalDeps[depName];
            if (existing !== undefined && existing !== range) {
              throw new Error(
                `${manifest.name ?? 'package'}: bundled dist:internal leaves disagree on external dependency ${depName} (${existing} vs ${range}).`,
              );
            }
            hoistedExternalDeps[depName] = range;
          }
          continue;
        }
        if (isDistInternalPackage(wsDep)) {
          if (!internalMap.has(wsDep.name)) {
            internalMap.set(wsDep.name, wsDep);
            queue.push(wsDep);
          }
        } else if (!wsDep.private) {
          transitiveWorkspaceMap.set(wsDep.name, wsDep);
        } else {
          throw new Error(
            `${manifest.name ?? 'package'}: bundled dist:internal leaf ${current.name} depends on private non-dist:internal package ${wsDep.name}.`,
          );
        }
      }
    }
    current = queue.pop();
  }

  return {
    internalDeps: [...internalMap.values()].sort((a, b) => a.name.localeCompare(b.name)),
    hoistedExternalDeps,
    transitiveWorkspaceDeps: [...transitiveWorkspaceMap.values()].sort((a, b) => a.name.localeCompare(b.name)),
  };
}

/**
 * Return `manifest` with bundled `dist:internal` workspace packages stripped from `dependencies` and any
 * external runtime dependencies of those leaves merged in.
 */
export function stripBundledInternalDependencies(
  manifest: PackageJson,
  closure: DistInternalClosure,
): { manifest: PackageJson; stripped: string[]; hoisted: string[] } {
  if (closure.internalDeps.length === 0) {
    return { manifest, stripped: [], hoisted: [] };
  }
  const internalNames = new Set(closure.internalDeps.map((pkg) => pkg.name));
  const stripped: string[] = [];
  const hoisted: string[] = [];
  const nextDeps: Record<string, string> = {};
  for (const [name, range] of Object.entries(manifest.dependencies ?? {})) {
    if (internalNames.has(name)) {
      stripped.push(name);
      continue;
    }
    nextDeps[name] = range;
  }
  for (const [name, range] of Object.entries(closure.hoistedExternalDeps)) {
    if (nextDeps[name] === undefined) {
      nextDeps[name] = range;
      hoisted.push(`${name}@${range}`);
    }
  }
  for (const wsDep of closure.transitiveWorkspaceDeps) {
    if (nextDeps[wsDep.name] === undefined) {
      nextDeps[wsDep.name] = 'workspace:*';
      hoisted.push(`${wsDep.name}@workspace:*`);
    }
  }
  const updated: PackageJson = { ...manifest };
  if (Object.keys(nextDeps).length > 0) {
    updated.dependencies = nextDeps;
  } else {
    delete updated.dependencies;
  }
  return { manifest: updated, stripped, hoisted };
}

function safeLeafFolder(name: string): string {
  return name.replace(/^@/, '').replace(/[^a-zA-Z0-9._-]+/g, '__');
}

function readPackageDistDir(pkgDir: string): string {
  const libConfig = join(pkgDir, 'tsconfig.lib.json');
  if (existsSync(libConfig)) {
    try {
      const parsed: unknown = Bun.JSONC.parse(readFileSync(libConfig, 'utf8'));
      if (isTsconfigOutDirShape(parsed) && typeof parsed.compilerOptions?.outDir === 'string') {
        const resolved = resolve(pkgDir, parsed.compilerOptions.outDir);
        if (existsSync(resolved)) {
          return resolved;
        }
      }
    } catch {
      // Fall through to conventional dist/ detection.
    }
  }
  const distDir = join(pkgDir, 'dist');
  return distDir;
}

interface SubpathTarget {
  readonly js: string;
  readonly types?: string;
}

function pickRuntimeString(value: PackageExports): string | undefined {
  if (typeof value === 'string') {
    return /\.(?:[mc]?ts|tsx)$/.test(value) && !/\.d\.[mc]?ts$/.test(value) ? undefined : value;
  }
  if (value === null || value === undefined) return undefined;
  for (const condition of ['import', 'default', 'node', 'bun', 'browser', 'require']) {
    const candidate = value[condition];
    if (candidate !== undefined) {
      const picked = pickRuntimeString(candidate);
      if (picked !== undefined) return picked;
    }
  }
  for (const [condition, candidate] of Object.entries(value)) {
    if (condition === 'types' || condition === 'scriptc' || condition === 'development') continue;
    const picked = pickRuntimeString(candidate);
    if (picked !== undefined) return picked;
  }
  return undefined;
}

function pickTypesString(value: PackageExports): string | undefined {
  if (typeof value === 'string') {
    return /\.d\.[mc]?ts$/.test(value) ? value : undefined;
  }
  if (value === null || value === undefined) return undefined;
  if (typeof value.types === 'string') return value.types;
  for (const candidate of Object.values(value)) {
    const picked = pickTypesString(candidate);
    if (picked !== undefined) return picked;
  }
  return undefined;
}

function leafSubpathTargets(pkg: PackageInfo): Map<string, SubpathTarget> {
  const targets = new Map<string, SubpathTarget>();
  const exportsField = pkg.json.exports;
  if (typeof exportsField === 'string') {
    targets.set('.', { js: exportsField, types: pkg.json.types });
  } else if (exportsField !== null && exportsField !== undefined && typeof exportsField === 'object') {
    const entries = Object.entries(exportsField);
    if (entries.some(([key]) => key.startsWith('.'))) {
      for (const [subpath, entry] of entries) {
        if (!subpath.startsWith('.') || subpath === './package.json') continue;
        const js = pickRuntimeString(entry);
        const types = pickTypesString(entry);
        if (js !== undefined) {
          targets.set(subpath, { js, types });
        }
      }
    } else {
      const js = pickRuntimeString(exportsField);
      const types = pickTypesString(exportsField) ?? pkg.json.types;
      if (js !== undefined) {
        targets.set('.', { js, types });
      }
    }
  }
  if (targets.size === 0 && typeof pkg.json.main === 'string') {
    targets.set('.', { js: pkg.json.main, types: pkg.json.types });
  }
  return targets;
}

function toPosix(path: string): string {
  return path.replaceAll('\\', '/');
}

function collectFilesRecursive(dir: string, predicate: (file: string) => boolean): string[] {
  if (!existsSync(dir)) return [];
  const results: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = join(dir, entry.name);
    if (entry.isDirectory()) {
      results.push(...collectFilesRecursive(full, predicate));
    } else if (entry.isFile() && predicate(full)) {
      results.push(full);
    }
  }
  return results;
}

function rewriteModuleSpecifiers(
  content: string,
  filePath: string,
  isDeclaration: boolean,
  specifierToAbsoluteTarget: ReadonlyMap<string, { readonly js: string; readonly types: string }>,
): { content: string; changed: boolean } {
  let changed = false;
  const rewrite = (specifier: string): string => {
    const target = specifierToAbsoluteTarget.get(specifier);
    if (target === undefined) return specifier;
    const dest = isDeclaration ? target.types : target.js;
    let rel = toPosix(relative(dirname(filePath), dest));
    if (!rel.startsWith('.')) {
      rel = `./${rel}`;
    }
    changed = true;
    return rel;
  };

  // Match static import/export `from '...'`, side-effect `import '...'`, dynamic `import('...')`, and `require('...')`.
  const pattern = /(\b(?:from|import)\s*['"])([^'"]+)(['"])|(\b(?:import|require)\s*\(\s*['"])([^'"]+)(['"]\s*\))/g;
  const updated = content.replace(
    pattern,
    (full: string, p1?: string, s1?: string, q1?: string, p2?: string, s2?: string, q2?: string): string => {
      if (p1 !== undefined && s1 !== undefined && q1 !== undefined) {
        const next = rewrite(s1);
        return next === s1 ? full : `${p1}${next}${q1}`;
      }
      if (p2 !== undefined && s2 !== undefined && q2 !== undefined) {
        const next = rewrite(s2);
        return next === s2 ? full : `${p2}${next}${q2}`;
      }
      return full;
    },
  );
  return { content: updated, changed };
}

export interface StagedInternalBundle {
  readonly bundledNames: readonly string[];
  readonly restore: () => void;
}

/**
 * Copy/bundle each `dist:internal` leaf into `<packageDist>/_internal/<leaf>/` and rewrite
 * bare imports in emitted JS and `.d.ts` files under `<packageDist>` to relative paths.
 * Returns a synchronous `restore()` callback that leaves the working tree byte-identical.
 */
export async function stageBundledInternalDeps(
  root: string,
  packageDir: string,
  internalDeps: readonly PackageInfo[],
): Promise<StagedInternalBundle> {
  if (internalDeps.length === 0) {
    return { bundledNames: [], restore: () => undefined };
  }
  const hostDistDir = readPackageDistDir(packageDir);
  if (!existsSync(hostDistDir)) {
    throw new Error(
      `${relative(root, packageDir)}: cannot bundle dist:internal dependencies because built output directory ${relative(root, hostDistDir)} does not exist. Build the package first.`,
    );
  }
  const internalRoot = join(hostDistDir, BUNDLED_INTERNAL_DIR);
  const internalRootExisted = existsSync(internalRoot);
  const modifiedOriginals = new Map<string, string>();
  const createdDirs: string[] = [];

  const restore = (): void => {
    for (const [filePath, original] of modifiedOriginals) {
      writeFileSync(filePath, original, 'utf8');
    }
    for (const dir of [...createdDirs].reverse()) {
      rmSync(dir, { recursive: true, force: true });
    }
    if (!internalRootExisted && existsSync(internalRoot)) {
      rmSync(internalRoot, { recursive: true, force: true });
    }
  };

  try {
    mkdirSync(internalRoot, { recursive: true });
    const specifierMap = new Map<string, { readonly js: string; readonly types: string }>();

    for (const leaf of internalDeps) {
      const leafDir = join(root, leaf.path);
      const leafDistDir = readPackageDistDir(leafDir);
      const destLeafDir = join(internalRoot, safeLeafFolder(leaf.name));
      mkdirSync(destLeafDir, { recursive: true });
      createdDirs.push(destLeafDir);

      if (existsSync(leafDistDir) && statSync(leafDistDir).isDirectory()) {
        cpSync(leafDistDir, destLeafDir, { recursive: true });
        const targets = leafSubpathTargets(leaf);
        for (const [subpath, target] of targets) {
          const specifier = subpath === '.' ? leaf.name : `${leaf.name}/${subpath.replace(/^\.\//, '')}`;
          const jsAbs = resolve(leafDir, target.js);
          const jsRelFromLeafDist = relative(leafDistDir, jsAbs);
          const bundledJs = join(destLeafDir, jsRelFromLeafDist);
          const typesAbs = target.types !== undefined ? resolve(leafDir, target.types) : undefined;
          const bundledTypes = typesAbs !== undefined ? join(destLeafDir, relative(leafDistDir, typesAbs)) : bundledJs;
          specifierMap.set(specifier, { js: bundledJs, types: bundledTypes });
        }
        if (targets.size === 0) {
          const fallbackIndex = join(destLeafDir, 'index.js');
          if (existsSync(fallbackIndex)) {
            const fallbackTypes = existsSync(join(destLeafDir, 'index.d.ts'))
              ? join(destLeafDir, 'index.d.ts')
              : fallbackIndex;
            specifierMap.set(leaf.name, { js: fallbackIndex, types: fallbackTypes });
          }
        }
      } else {
        // Source-only dist:internal leaf: bundle its TypeScript entrypoint with Bun.build into destLeafDir/index.js.
        const entryCandidates = [
          join(leafDir, 'src', 'index.ts'),
          join(leafDir, 'index.ts'),
          join(leafDir, 'src', 'index.js'),
        ];
        const entrypoint = entryCandidates.find((candidate) => existsSync(candidate));
        if (entrypoint === undefined) {
          throw new Error(
            `dist:internal leaf ${leaf.name} (${leaf.path}) has neither built dist/ nor src/index.ts to bundle.`,
          );
        }
        const externals = Object.keys(leaf.json.dependencies ?? {}).filter(
          (depName) => !internalDeps.some((candidate) => candidate.name === depName),
        );
        const buildResult = await Bun.build({
          entrypoints: [entrypoint],
          outdir: destLeafDir,
          target: 'node',
          format: 'esm',
          naming: 'index.js',
          external: externals,
        });
        if (!buildResult.success) {
          const detail = buildResult.logs.map((log) => log.message).join('; ');
          throw new Error(`Failed to bundle dist:internal leaf ${leaf.name}: ${detail}`);
        }
        const bundledJs = join(destLeafDir, 'index.js');
        specifierMap.set(leaf.name, { js: bundledJs, types: bundledJs });
      }
    }

    const distFiles = collectFilesRecursive(hostDistDir, (file) =>
      /\.(?:[mc]?js|d\.[mc]?ts)$/.test(posix.basename(toPosix(file))),
    );
    for (const filePath of distFiles) {
      const original = readFileSync(filePath, 'utf8');
      const isDecl = /\.d\.[mc]?ts$/.test(filePath);
      const rewritten = rewriteModuleSpecifiers(original, filePath, isDecl, specifierMap);
      if (rewritten.changed) {
        const insideInternal = toPosix(relative(internalRoot, filePath));
        const isInsideInternal = !insideInternal.startsWith('..') && insideInternal !== '..';
        if (!isInsideInternal) {
          modifiedOriginals.set(filePath, original);
        }
        writeFileSync(filePath, rewritten.content, 'utf8');
      }
    }

    return {
      bundledNames: internalDeps.map((pkg) => pkg.name),
      restore,
    };
  } catch (error) {
    restore();
    throw error;
  }
}
