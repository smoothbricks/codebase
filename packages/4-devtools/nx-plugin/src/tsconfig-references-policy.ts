import { existsSync, readFileSync } from 'node:fs';
import { join, posix, relative } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { minimatch } from 'minimatch';
import type { Tree } from 'nx/src/devkit-exports.js';
import { getProjects, parseJson } from 'nx/src/devkit-exports.js';
import { isRecord } from './type-guards.js';
import type { NxPolicyIssue } from './workspace-config-policy.js';
import { workspacePackagePatterns } from './workspace-manifest.js';
import { listWorkspacePackageJsonPaths } from './workspace-paths.js';
export { listWildcardWorkspacePackageJsonPaths, listWorkspacePackageJsonPaths } from './workspace-paths.js';

/** Dependency fields whose workspace packages belong in a library's `tsconfig.lib.json` references. */
export const LIB_DEPENDENCY_FIELDS = ['dependencies', 'peerDependencies', 'optionalDependencies'] as const;

/** Dependency fields whose workspace packages belong in a package's `tsconfig.test.json` references. */
export const TEST_DEPENDENCY_FIELDS = [
  'dependencies',
  'devDependencies',
  'peerDependencies',
  'optionalDependencies',
] as const;

export interface WorkspacePackageManifest {
  readonly name: string | null;
  readonly path: string;
  readonly pkg: Record<string, unknown>;
}

/**
 * Minimal read-only JSONC file view shared by both Nx `Tree` renders (`nx sync` / `smoo monorepo update`) and
 * filesystem checks (`smoo monorepo validate` / `check`), so both paths evaluate one exact policy.
 */
export interface TsconfigReader {
  exists(path: string): boolean;
  readJson(path: string): Record<string, unknown> | null;
}

export interface TsconfigReferenceUpdate {
  readonly target: string;
  readonly after: Record<string, unknown>;
  readonly changed: boolean;
}

export interface TsconfigReferencesEvaluation {
  readonly updates: readonly TsconfigReferenceUpdate[];
  readonly issues: readonly NxPolicyIssue[];
}

export function treeTsconfigReader(tree: Tree): TsconfigReader {
  return {
    exists(path) {
      return tree.exists(path);
    },
    readJson(path) {
      const content = tree.read(path, 'utf8');
      if (content === null) return null;
      return parseJsonObject(path, content);
    },
  };
}

export function diskTsconfigReader(root: string): TsconfigReader {
  return {
    exists(path) {
      return existsSync(join(root, path));
    },
    readJson(path) {
      const fullPath = join(root, path);
      if (!existsSync(fullPath)) return null;
      return parseJsonObject(fullPath, readFileSync(fullPath, 'utf8'));
    },
  };
}

/**
 * Parse a tsconfig or package.json as JSONC. A file that exists but cannot be parsed is a configuration error, not an
 * invitation to treat it as absent and overwrite it.
 */
export function parseJsonObject(path: string, content: string): Record<string, unknown> | null {
  try {
    const parsed: unknown = parseJson(content);
    return isRecord(parsed) ? parsed : null;
  } catch (error) {
    throw new Error(`${path} is not valid JSON/JSONC: ${error instanceof Error ? error.message : String(error)}`);
  }
}

/**
 * A tsconfig compiler option as TypeScript sees it: the file's own value, else the nearest base in its `extends` chain
 * (an array extends applies left-to-right, so the last base naming the option wins). Bases that are not relative paths
 * (package configs) are outside the tree and contribute nothing.
 */
export function resolveTsconfigOption(
  reader: TsconfigReader,
  path: string,
  option: string,
  seen: Set<string> = new Set(),
): unknown {
  const normalized = normalizeRelativePath(path);
  if (seen.has(normalized)) return undefined;
  seen.add(normalized);
  if (!reader.exists(normalized)) return undefined;
  const config = reader.readJson(normalized);
  if (!config) return undefined;
  const own = recordProperty(config, 'compilerOptions')?.[option];
  if (own !== undefined) return own;
  const bases = config.extends;
  const baseList = typeof bases === 'string' ? [bases] : Array.isArray(bases) ? bases : [];
  for (let i = baseList.length - 1; i >= 0; i--) {
    const base = baseList[i];
    if (typeof base !== 'string' || !base.startsWith('.')) continue;
    const basePath = posix.join(posix.dirname(normalized), base.endsWith('.json') ? base : `${base}.json`);
    const inherited = resolveTsconfigOption(reader, basePath, option, seen);
    if (inherited !== undefined) return inherited;
  }
  return undefined;
}

export function isCompositeTsconfig(reader: TsconfigReader, path: string): boolean {
  return resolveTsconfigOption(reader, path, 'composite') === true;
}

/**
 * Resolve a workspace package's primary composite project tsconfig path, if any:
 * `tsconfig.lib.json` when it resolves `composite: true`, otherwise `tsconfig.build.json` when it resolves
 * `composite: true`.
 */
export function compositeProjectTsconfigPath(reader: TsconfigReader, packageRoot: string): string | null {
  const libPath = posix.join(packageRoot, 'tsconfig.lib.json');
  if (isCompositeTsconfig(reader, libPath)) return libPath;
  const buildPath = posix.join(packageRoot, 'tsconfig.build.json');
  if (isCompositeTsconfig(reader, buildPath)) return buildPath;
  return null;
}

/**
 * Collect workspace package roots whose primary composite tsconfig is `tsconfig.build.json` (no composite
 * `tsconfig.lib.json`). Only those packages' `tsconfig.build.json` references are managed automatically; manual
 * `tsconfig.build.json` references to external packages or packages with a composite `tsconfig.lib.json` are preserved.
 */
export function collectManagedBuildRoots(
  reader: TsconfigReader,
  workspacePackages: readonly WorkspacePackageManifest[],
): Set<string> {
  const roots = new Set<string>();
  for (const pkg of workspacePackages) {
    const compositePath = compositeProjectTsconfigPath(reader, pkg.path);
    if (compositePath !== null && compositePath.endsWith('/tsconfig.build.json')) {
      roots.add(pkg.path);
    }
  }
  return roots;
}

/**
 * Whether `config` is a TypeScript solution tsconfig: `files: []` and no non-empty `include`. Solution configs only
 * coordinate child projects via `references` and compile no source files of their own.
 */
export function isSolutionTsconfig(config: Record<string, unknown> | null): boolean {
  if (!config) return false;
  if (!Array.isArray(config.files) || config.files.length !== 0) return false;
  return config.include === undefined || (Array.isArray(config.include) && config.include.length === 0);
}

/**
 * Collect relative composite project reference paths (`tsconfig.lib.json`, else `tsconfig.build.json`) for every
 * direct workspace dependency listed in `fields`. Skips self-references and preserves declaration order.
 */
export function collectWorkspaceDependencyReferencePaths(
  reader: TsconfigReader,
  packageRoot: string,
  pkg: Record<string, unknown>,
  packagesByName: ReadonlyMap<string, WorkspacePackageManifest>,
  fields: readonly string[],
): string[] {
  const paths: string[] = [];
  for (const field of fields) {
    const deps = recordProperty(pkg, field);
    if (!deps) continue;
    for (const depName of Object.keys(deps)) {
      const depPkg = packagesByName.get(depName);
      if (!depPkg || depPkg.path === packageRoot) continue;
      const depTsconfig = compositeProjectTsconfigPath(reader, depPkg.path);
      if (depTsconfig === null) continue;
      const refPath = posix.relative(packageRoot, depTsconfig);
      if (!paths.includes(refPath)) paths.push(refPath);
    }
  }
  return paths;
}

export interface ReconcileReferencesOptions {
  readonly desiredPaths: readonly string[];
  readonly canonicalKey: (refPath: string) => string;
  readonly isManagedReference: (refPath: string) => boolean;
}

/**
 * Reconcile a tsconfig's `references` array in place against `desiredPaths`:
 * - Keeps existing references in their existing order when they are unmanaged (manual/custom) OR managed and still desired.
 * - Drops stale managed references and duplicate entries.
 * - Appends missing desired references at the end in `desiredPaths` order (preserving JSONC comments on untouched items).
 * - Leaves an absent `references` property absent when `desiredPaths` is empty.
 */
export function reconcileManagedReferences(
  tsconfig: Record<string, unknown>,
  options: ReconcileReferencesOptions,
): boolean {
  const hadReferences = Object.hasOwn(tsconfig, 'references');
  const rawExisting = tsconfig.references;
  const existing = Array.isArray(rawExisting) ? rawExisting : [];
  const desiredKeys = new Set(options.desiredPaths.map(options.canonicalKey));

  const next: Record<string, unknown>[] = [];
  const seenKeys = new Set<string>();

  for (const entry of existing) {
    if (!isRecord(entry) || typeof entry.path !== 'string') continue;
    const key = options.canonicalKey(entry.path);
    if (seenKeys.has(key)) continue;
    if (options.isManagedReference(entry.path) && !desiredKeys.has(key)) continue;
    seenKeys.add(key);
    next.push({ ...entry });
  }

  for (const desiredPath of options.desiredPaths) {
    const key = options.canonicalKey(desiredPath);
    if (seenKeys.has(key)) continue;
    seenKeys.add(key);
    next.push({ path: desiredPath });
  }

  if (!hadReferences && next.length === 0) return false;
  if (Array.isArray(rawExisting) && isDeepStrictEqual(rawExisting, next)) return false;

  tsconfig.references = next;
  return true;
}

/**
 * Reconcile a package's `tsconfig.lib.json` references against its direct non-dev workspace dependencies.
 * Managed references are those targeting `<workspacePackage>/tsconfig.lib.json` (including self-references, which are
 * removed); custom references such as `../custom-lib/tsconfig.build.json` or `./tsconfig.custom.json` are preserved.
 */
export function applyLibTsconfigReferences(
  tsconfigLib: Record<string, unknown>,
  options: {
    readonly packageRoot: string;
    readonly desiredPaths: readonly string[];
    readonly workspacePackageRoots: ReadonlySet<string>;
    readonly managedBuildRoots?: ReadonlySet<string>;
  },
): boolean {
  const canonicalKey = (refPath: string): string => posix.normalize(posix.join(options.packageRoot, refPath));
  return reconcileManagedReferences(tsconfigLib, {
    desiredPaths: options.desiredPaths,
    canonicalKey,
    isManagedReference(refPath) {
      const target = canonicalKey(refPath);
      const dir = posix.dirname(target);
      if (target.endsWith('/tsconfig.lib.json') && options.workspacePackageRoots.has(dir)) return true;
      if (target.endsWith('/tsconfig.build.json') && options.managedBuildRoots?.has(dir) === true) return true;
      return false;
    },
  });
}

/**
 * Reconcile a package's `tsconfig.test.json` references against its own composite `tsconfig.lib.json` and all direct
 * workspace dependencies (including `devDependencies`), removing stale managed workspace references while preserving
 * custom references.
 */
export function applyTestTsconfigReferences(
  tsconfigTest: Record<string, unknown>,
  options: {
    readonly packageRoot: string;
    readonly desiredPaths: readonly string[];
    readonly workspacePackageRoots: ReadonlySet<string>;
    readonly managedBuildRoots?: ReadonlySet<string>;
  },
): boolean {
  return applyLibTsconfigReferences(tsconfigTest, options);
}

/**
 * Check whether a package's `tsconfig.json` references `./tsconfig.test.json`.
 */
export function projectTsconfigHasTestReference(projectTsconfig: Record<string, unknown> | null): boolean {
  return Boolean(
    projectTsconfig &&
    Array.isArray(projectTsconfig.references) &&
    projectTsconfig.references.some(
      (entry) =>
        isRecord(entry) && typeof entry.path === 'string' && posix.normalize(entry.path) === 'tsconfig.test.json',
    ),
  );
}

/**
 * Reconcile a package's `tsconfig.json`:
 * - Always removes `./tsconfig.test.json` if present (tests are checked with `tsc --noEmit`, never build mode).
 * - When `tsconfig.json` is a solution tsconfig (`files: []`) and the package has a composite `tsconfig.lib.json`,
 *   ensures `./tsconfig.lib.json` is present in `references` while preserving any other references.
 */
export function applyPackageTsconfigReferences(
  projectTsconfig: Record<string, unknown>,
  options: { readonly hasCompositeLib: boolean },
): boolean {
  let changed = false;
  if (projectTsconfigHasTestReference(projectTsconfig)) {
    const references = Array.isArray(projectTsconfig.references) ? projectTsconfig.references : [];
    projectTsconfig.references = references.filter(
      (entry) =>
        !isRecord(entry) || typeof entry.path !== 'string' || posix.normalize(entry.path) !== 'tsconfig.test.json',
    );
    changed = true;
  }

  if (isSolutionTsconfig(projectTsconfig) && options.hasCompositeLib) {
    const refChanged = reconcileManagedReferences(projectTsconfig, {
      desiredPaths: ['./tsconfig.lib.json'],
      canonicalKey: (refPath) => posix.normalize(refPath),
      isManagedReference: () => false,
    });
    changed = refChanged || changed;
  }

  return changed;
}

/**
 * Reconcile the workspace root solution `tsconfig.json` (only when it has `files: []`, no non-empty `include`, and a
 * `references` array):
 * - Ensures every workspace package with `tsconfig.json` and a composite `tsconfig.lib.json` is referenced as
 *   `./<packageRoot>`.
 * - Removes references to workspace packages whose `tsconfig.lib.json` is non-composite, and deleted workspace packages
 *   matching `workspaces` patterns whose `tsconfig.json` no longer exists.
 * - Preserves manual references to non-lib packages (e.g. a standalone composite target `tsconfig.json`) and custom
 *   paths outside workspace patterns.
 */
export function applyRootSolutionTsconfigReferences(
  rootTsconfig: Record<string, unknown>,
  options: {
    readonly desiredPackageRoots: readonly string[];
    readonly managedPackageRoots: ReadonlySet<string>;
    readonly workspacePatterns: readonly string[];
    readonly reader: TsconfigReader;
  },
): boolean {
  if (!isSolutionTsconfig(rootTsconfig) || !Array.isArray(rootTsconfig.references)) return false;

  const desiredPaths = [...options.desiredPackageRoots].sort((a, b) => a.localeCompare(b)).map((dir) => `./${dir}`);
  const canonicalKey = (refPath: string): string => {
    const normalized = posix.normalize(refPath);
    return normalized.endsWith('/tsconfig.json') ? normalized.slice(0, -'/tsconfig.json'.length) : normalized;
  };

  return reconcileManagedReferences(rootTsconfig, {
    desiredPaths,
    canonicalKey,
    isManagedReference(refPath) {
      const key = canonicalKey(refPath);
      if (options.managedPackageRoots.has(key)) return true;
      return (
        matchesWorkspacePatterns(key, options.workspacePatterns) &&
        !options.reader.exists(posix.join(key, 'tsconfig.json'))
      );
    },
  });
}

/**
 * Detect directed project-reference cycles among composite `tsconfig.lib.json` workspace packages via
 * `LIB_DEPENDENCY_FIELDS`. Returns each distinct cycle as an ordered path ending where it started.
 */
export function findCompositeReferenceCycles(
  workspacePackages: readonly WorkspacePackageManifest[],
  reader: TsconfigReader,
): string[][] {
  const compositePackages = workspacePackages.filter((pkg) => compositeProjectTsconfigPath(reader, pkg.path) !== null);
  const packagesByName = new Map<string, WorkspacePackageManifest>();
  for (const pkg of compositePackages) {
    if (pkg.name) packagesByName.set(pkg.name, pkg);
  }

  const adjacency = new Map<string, string[]>();
  for (const pkg of compositePackages) {
    const neighbors: string[] = [];
    for (const field of LIB_DEPENDENCY_FIELDS) {
      const deps = recordProperty(pkg.pkg, field);
      if (!deps) continue;
      for (const depName of Object.keys(deps)) {
        const depPkg = packagesByName.get(depName);
        if (depPkg && depPkg.path !== pkg.path && !neighbors.includes(depPkg.path)) {
          neighbors.push(depPkg.path);
        }
      }
    }
    adjacency.set(pkg.path, neighbors);
  }

  const state = new Map<string, 'visiting' | 'visited'>();
  const stack: string[] = [];
  const cycles: string[][] = [];
  const reportedKeys = new Set<string>();

  function visit(node: string): void {
    state.set(node, 'visiting');
    stack.push(node);
    for (const neighbor of adjacency.get(node) ?? []) {
      const neighborState = state.get(neighbor);
      if (neighborState === 'visiting') {
        const start = stack.indexOf(neighbor);
        const cycle = [...stack.slice(start), neighbor];
        const key = canonicalCycleKey(cycle.slice(0, -1));
        if (!reportedKeys.has(key)) {
          reportedKeys.add(key);
          cycles.push(cycle);
        }
      } else if (neighborState === undefined) {
        visit(neighbor);
      }
    }
    stack.pop();
    state.set(node, 'visited');
  }

  for (const pkg of compositePackages) {
    if (state.get(pkg.path) === undefined) {
      visit(pkg.path);
    }
  }

  return cycles;
}

/**
 * Evaluate the complete TypeScript project-reference policy across a workspace:
 * 1. Every workspace package's `tsconfig.lib.json` (`dependencies`, `peerDependencies`, `optionalDependencies`).
 * 2. Every workspace package's `tsconfig.json` (no `./tsconfig.test.json`, and `./tsconfig.lib.json` on solution configs
 *    with a composite `tsconfig.lib.json`).
 * 3. The workspace root solution `tsconfig.json` (every workspace package with `tsconfig.json` and composite
 *    `tsconfig.lib.json`).
 * 4. Circular reference detection across composite `tsconfig.lib.json` packages.
 *
 * Both the managed-files sync generator and check/validate modes consume this single evaluation.
 */
export function evaluateTsconfigReferences(
  reader: TsconfigReader,
  workspacePackages: readonly WorkspacePackageManifest[],
  workspacePatterns: readonly string[],
): TsconfigReferencesEvaluation {
  const sortedPackages = [...workspacePackages].sort((a, b) => a.path.localeCompare(b.path));
  const workspacePackageRoots = new Set(sortedPackages.map((pkg) => pkg.path));
  const managedBuildRoots = collectManagedBuildRoots(reader, sortedPackages);
  const packagesByName = new Map<string, WorkspacePackageManifest>();
  for (const pkg of sortedPackages) {
    if (pkg.name) packagesByName.set(pkg.name, pkg);
  }

  const updates: TsconfigReferenceUpdate[] = [];
  const issues: NxPolicyIssue[] = [];

  for (const cycle of findCompositeReferenceCycles(sortedPackages, reader)) {
    const first = cycle[0];
    if (first !== undefined) {
      issues.push({
        path: compositeProjectTsconfigPath(reader, first) ?? posix.join(first, 'tsconfig.lib.json'),
        message: `circular TypeScript project reference cycle: ${cycle.join(' -> ')}`,
      });
    }
  }

  const desiredRootPackageRoots: string[] = [];
  const managedRootPackageRoots = new Set<string>();
  for (const pkg of sortedPackages) {
    const libPath = posix.join(pkg.path, 'tsconfig.lib.json');
    const pkgTsconfigPath = posix.join(pkg.path, 'tsconfig.json');
    const hasLib = reader.exists(libPath);
    const hasCompositeLib = hasLib && isCompositeTsconfig(reader, libPath);

    if (hasLib) {
      managedRootPackageRoots.add(pkg.path);
      if (hasCompositeLib && reader.exists(pkgTsconfigPath)) {
        desiredRootPackageRoots.push(pkg.path);
      }

      const libTsconfig = reader.readJson(libPath);
      if (libTsconfig) {
        const desiredPaths = collectWorkspaceDependencyReferencePaths(
          reader,
          pkg.path,
          pkg.pkg,
          packagesByName,
          LIB_DEPENDENCY_FIELDS,
        );
        const beforePaths = referencePathsOf(libTsconfig);
        const after = structuredClone(libTsconfig);
        const changed = applyLibTsconfigReferences(after, {
          packageRoot: pkg.path,
          desiredPaths,
          workspacePackageRoots,
          managedBuildRoots,
        });
        updates.push({ target: libPath, after, changed });
        if (changed) {
          issues.push({
            path: libPath,
            message: describeReferenceDrift(beforePaths, referencePathsOf(after)),
          });
        }
      }
    } else if (managedBuildRoots.has(pkg.path)) {
      const buildPath = posix.join(pkg.path, 'tsconfig.build.json');
      const buildTsconfig = reader.readJson(buildPath);
      if (buildTsconfig) {
        const desiredPaths = collectWorkspaceDependencyReferencePaths(
          reader,
          pkg.path,
          pkg.pkg,
          packagesByName,
          LIB_DEPENDENCY_FIELDS,
        );
        const beforePaths = referencePathsOf(buildTsconfig);
        const after = structuredClone(buildTsconfig);
        const changed = applyLibTsconfigReferences(after, {
          packageRoot: pkg.path,
          desiredPaths,
          workspacePackageRoots,
          managedBuildRoots,
        });
        updates.push({ target: buildPath, after, changed });
        if (changed) {
          issues.push({
            path: buildPath,
            message: describeReferenceDrift(beforePaths, referencePathsOf(after)),
          });
        }
      }
    }

    if (reader.exists(pkgTsconfigPath)) {
      const pkgTsconfig = reader.readJson(pkgTsconfigPath);
      if (pkgTsconfig) {
        const hadTestRef = projectTsconfigHasTestReference(pkgTsconfig);
        const after = structuredClone(pkgTsconfig);
        const changed = applyPackageTsconfigReferences(after, { hasCompositeLib });
        updates.push({ target: pkgTsconfigPath, after, changed });
        if (hadTestRef) {
          issues.push({
            path: pkgTsconfigPath,
            message:
              'must not reference ./tsconfig.test.json. ' +
              'Test typechecking is run by the inferred typecheck-tests target with tsc --noEmit, not TypeScript build mode.',
          });
        }
        if (changed && !hadTestRef) {
          issues.push({
            path: pkgTsconfigPath,
            message: 'solution tsconfig.json must reference ./tsconfig.lib.json; run nx sync or smoo monorepo update',
          });
        } else if (changed && hadTestRef && isSolutionTsconfig(pkgTsconfig) && hasCompositeLib) {
          const hadLibRef =
            Array.isArray(pkgTsconfig.references) &&
            pkgTsconfig.references.some(
              (entry) =>
                isRecord(entry) &&
                typeof entry.path === 'string' &&
                posix.normalize(entry.path) === 'tsconfig.lib.json',
            );
          if (!hadLibRef) {
            issues.push({
              path: pkgTsconfigPath,
              message: 'solution tsconfig.json must reference ./tsconfig.lib.json; run nx sync or smoo monorepo update',
            });
          }
        }
      }
    }
  }

  if (reader.exists('tsconfig.json')) {
    const rootTsconfig = reader.readJson('tsconfig.json');
    if (rootTsconfig && isSolutionTsconfig(rootTsconfig) && Array.isArray(rootTsconfig.references)) {
      const beforePaths = referencePathsOf(rootTsconfig);
      const after = structuredClone(rootTsconfig);
      const changed = applyRootSolutionTsconfigReferences(after, {
        desiredPackageRoots: desiredRootPackageRoots,
        managedPackageRoots: managedRootPackageRoots,
        workspacePatterns,
        reader,
      });
      updates.push({ target: 'tsconfig.json', after, changed });
      if (changed) {
        issues.push({
          path: 'tsconfig.json',
          message: describeReferenceDrift(beforePaths, referencePathsOf(after)),
        });
      }
    }
  }

  return { updates, issues };
}

/** Collect workspace packages from an Nx `Tree` (handling both `workspaces` and `addProjectConfiguration`). */
export function collectWorkspacePackagesFromTree(tree: Tree): {
  readonly packages: WorkspacePackageManifest[];
  readonly patterns: string[];
} {
  const reader = treeTsconfigReader(tree);
  const rootPkg = reader.readJson('package.json');
  const patterns = workspacePackagePatterns(rootPkg?.workspaces) ?? [];
  const packages: WorkspacePackageManifest[] = [];
  const seen = new Set<string>();

  for (const [, config] of getProjects(tree)) {
    const pkgRoot = normalizeRelativePath(config.root);
    if (pkgRoot === '.' || pkgRoot === '' || seen.has(pkgRoot)) continue;
    const pkgPath = posix.join(pkgRoot, 'package.json');
    const pkg = reader.readJson(pkgPath);
    if (!pkg) continue;
    seen.add(pkgRoot);
    packages.push({ name: stringProperty(pkg, 'name'), path: pkgRoot, pkg });
  }

  packages.sort((a, b) => a.path.localeCompare(b.path));
  return { packages, patterns };
}

/** Collect workspace packages from disk using root `package.json#workspaces` (including `!` negations). */
export function collectWorkspacePackagesFromDisk(root: string): {
  readonly packages: WorkspacePackageManifest[];
  readonly patterns: string[];
} {
  const reader = diskTsconfigReader(root);
  const rootPkg = reader.readJson('package.json');
  const patterns = workspacePackagePatterns(rootPkg?.workspaces) ?? [];
  const packageJsonPaths = listWorkspacePackageJsonPaths(root, patterns);
  const packages: WorkspacePackageManifest[] = [];

  for (const packageJsonPath of packageJsonPaths) {
    const relDir = normalizeRelativePath(relative(root, packageJsonPath.slice(0, -'/package.json'.length)));
    if (relDir === '.' || relDir === '') continue;
    const pkg = reader.readJson(posix.join(relDir, 'package.json'));
    if (!pkg) continue;
    packages.push({ name: stringProperty(pkg, 'name'), path: relDir, pkg });
  }

  packages.sort((a, b) => a.path.localeCompare(b.path));
  return { packages, patterns };
}

function matchesWorkspacePatterns(path: string, patterns: readonly string[]): boolean {
  const normalized = normalizeRelativePath(path);
  let matched = false;
  for (const pattern of patterns) {
    if (pattern.startsWith('!')) {
      if (minimatch(normalized, normalizeRelativePath(pattern.slice(1)))) matched = false;
    } else if (minimatch(normalized, normalizeRelativePath(pattern))) {
      matched = true;
    }
  }
  return matched;
}

function canonicalCycleKey(nodes: readonly string[]): string {
  if (nodes.length === 0) return '';
  let minIndex = 0;
  for (let i = 1; i < nodes.length; i++) {
    const candidate = nodes[i];
    const currentMin = nodes[minIndex];
    if (candidate !== undefined && currentMin !== undefined && candidate.localeCompare(currentMin) < 0) {
      minIndex = i;
    }
  }
  return [...nodes.slice(minIndex), ...nodes.slice(0, minIndex)].join(' -> ');
}

function referencePathsOf(config: Record<string, unknown>): string[] {
  if (!Array.isArray(config.references)) return [];
  return config.references.flatMap((entry) => (isRecord(entry) && typeof entry.path === 'string' ? [entry.path] : []));
}

function describeReferenceDrift(before: readonly string[], after: readonly string[]): string {
  const beforeSet = new Set(before);
  const afterSet = new Set(after);
  const missing = after.filter((ref) => !beforeSet.has(ref));
  const stale = before.filter((ref) => !afterSet.has(ref));
  const parts: string[] = [];
  if (missing.length > 0) parts.push(`missing ${missing.join(', ')}`);
  if (stale.length > 0) parts.push(`unexpected ${stale.join(', ')}`);
  const detail = parts.length > 0 ? ` (${parts.join('; ')})` : '';
  return `project references are out of sync with workspace dependencies${detail}; run nx sync or smoo monorepo update`;
}

function normalizeRelativePath(path: string): string {
  const slashed = path.replaceAll('\\', '/');
  const normalized = posix.normalize(slashed);
  return normalized.startsWith('./') ? normalized.slice(2) : normalized;
}

function recordProperty(record: Record<string, unknown> | null, key: string): Record<string, unknown> | null {
  if (!record) return null;
  const value = record[key];
  return isRecord(value) ? value : null;
}

function stringProperty(record: Record<string, unknown>, key: string): string | null {
  const value = record[key];
  return typeof value === 'string' && value.length > 0 ? value : null;
}
