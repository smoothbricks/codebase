#!/usr/bin/env node
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, readdirSync, readFileSync, realpathSync, rmSync } from 'node:fs';
import { dirname, isAbsolute, join, relative, resolve } from 'node:path';
import typia from 'typia';

type PackageExportsValue =
  string | null | readonly PackageExportsValue[] | { readonly [key: string]: PackageExportsValue | undefined };

interface PackageManifest {
  readonly dependencies?: Readonly<Record<string, string>>;
  readonly devDependencies?: Readonly<Record<string, string>>;
  readonly exports?: PackageExportsValue;
}

const isPackageManifest = typia.createIs<PackageManifest>();

// Materializes every ttsc native plugin host binary a package's Bun test suite can
// load through @smoothbricks/validation/bun/preload into TTSC_CACHE_DIR (default
// .cache/ttsc-plugin-hosts), clearing stale host binaries first so the cached Nx
// output directory holds only active hosts.
const SKIP_DIRS = new Set([
  '.cache',
  '.git',
  '.nx',
  '.ttsc',
  '__tests__',
  'dist',
  'dist-test',
  'examples',
  'fixtures',
  'node_modules',
  'target',
  'test-fixtures',
]);
const TSCONFIG_NAMES = new Set(['tsconfig.test.json', 'tsconfig.lib.json', 'tsconfig.json']);

function collectPackageTsconfigs(root: string): string[] {
  const found: string[] = [];
  const visit = (dir: string): void => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      if (entry.isDirectory()) {
        if (SKIP_DIRS.has(entry.name)) continue;
        if (dir !== root && existsSync(join(dir, entry.name, 'package.json'))) continue;
        visit(join(dir, entry.name));
      } else if (entry.isFile() && TSCONFIG_NAMES.has(entry.name)) {
        found.push(join(dir, entry.name));
      }
    }
  };
  visit(root);
  return found.sort();
}

function exportsLiveTypeScript(exportsField: PackageExportsValue | undefined): boolean {
  if (exportsField === undefined || exportsField === null) return false;
  if (typeof exportsField === 'string') {
    return /\.(?:[mc]?ts|tsx)$/.test(exportsField) && !/\.d\.[mc]?ts$/.test(exportsField);
  }
  if (Array.isArray(exportsField)) {
    return exportsField.some((entry) => exportsLiveTypeScript(entry));
  }
  for (const [key, value] of Object.entries(exportsField)) {
    if (key === 'types') continue;
    if (exportsLiveTypeScript(value)) return true;
  }
  return false;
}

function findWorkspaceRoot(start: string): string {
  let current = start;
  while (true) {
    if (existsSync(join(current, 'nx.json'))) return current;
    const parent = dirname(current);
    if (parent === current) return start;
    current = parent;
  }
}

function resolveWorkspaceDepDir(workspaceReal: string, fromDir: string, depName: string): string | null {
  for (const base of [fromDir, workspaceReal]) {
    const candidate = join(base, 'node_modules', depName);
    if (!existsSync(candidate)) continue;
    try {
      const real = realpathSync(candidate);
      const rel = relative(workspaceReal, real).replaceAll('\\', '/');
      if (
        rel === '' ||
        rel === '..' ||
        rel.startsWith('../') ||
        isAbsolute(rel) ||
        rel.split('/').includes('node_modules')
      ) {
        return null;
      }
      return real;
    } catch {
      continue;
    }
  }
  return null;
}

function collectWorkspaceLiveSourceDepConfigs(
  projectRoot: string,
  workspaceRoot: string,
): { cwd: string; tsconfig: string }[] {
  const workspaceReal = realpathSync(workspaceRoot);
  const projectReal = realpathSync(projectRoot);
  const rootManifest = join(projectReal, 'package.json');
  if (!existsSync(rootManifest)) return [];
  const rootParsed: unknown = JSON.parse(readFileSync(rootManifest, 'utf8'));
  if (!isPackageManifest(rootParsed)) return [];
  const queue: { fromDir: string; depName: string }[] = [];
  const enqueueDeps = (fromDir: string, pkg: PackageManifest, includeDev: boolean): void => {
    for (const map of includeDev ? [pkg.dependencies, pkg.devDependencies] : [pkg.dependencies]) {
      if (map !== undefined) {
        for (const depName of Object.keys(map)) queue.push({ fromDir, depName });
      }
    }
  };
  enqueueDeps(projectReal, rootParsed, true);
  const visitedDirs = new Set<string>([projectReal]);
  const extras: { cwd: string; tsconfig: string }[] = [];
  while (queue.length > 0) {
    const next = queue.shift();
    if (next === undefined) continue;
    const depDir = resolveWorkspaceDepDir(workspaceReal, next.fromDir, next.depName);
    if (depDir === null || visitedDirs.has(depDir)) continue;
    visitedDirs.add(depDir);
    const manifest = join(depDir, 'package.json');
    if (!existsSync(manifest)) continue;
    let parsed: unknown;
    try {
      parsed = JSON.parse(readFileSync(manifest, 'utf8'));
    } catch {
      continue;
    }
    if (!isPackageManifest(parsed)) continue;
    enqueueDeps(depDir, parsed, false);
    if (!exportsLiveTypeScript(parsed.exports)) continue;
    const libConfig = join(depDir, 'tsconfig.lib.json');
    const fallbackConfig = join(depDir, 'tsconfig.json');
    if (existsSync(libConfig)) extras.push({ cwd: depDir, tsconfig: 'tsconfig.lib.json' });
    else if (existsSync(fallbackConfig)) extras.push({ cwd: depDir, tsconfig: 'tsconfig.json' });
  }
  return extras.sort((a, b) => a.cwd.localeCompare(b.cwd));
}

const projectRoot = resolve(process.argv[2] ?? '.');
const cacheDir = resolve(projectRoot, process.env.TTSC_CACHE_DIR || '.cache/ttsc-plugin-hosts');
process.env.TTSC_CACHE_DIR = cacheDir;

rmSync(join(cacheDir, 'plugins'), { recursive: true, force: true });
mkdirSync(cacheDir, { recursive: true });

const workspaceRoot = findWorkspaceRoot(projectRoot);
const ttscBin = (() => {
  for (const base of [projectRoot, workspaceRoot]) {
    const candidate = join(base, 'node_modules/.bin/ttsc');
    if (existsSync(candidate)) return candidate;
  }
  return 'ttsc';
})();

const ownConfigs = collectPackageTsconfigs(projectRoot).map((configPath) => ({
  cwd: projectRoot,
  tsconfig: relative(projectRoot, configPath),
}));
const depConfigs = collectWorkspaceLiveSourceDepConfigs(projectRoot, workspaceRoot);

for (const { cwd, tsconfig } of [...ownConfigs, ...depConfigs]) {
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: ttsc prepare compiles Go plugin hosts under the enclosing Nx task bound
  const prepared = spawnSync(ttscBin, ['prepare', '-p', tsconfig], {
    cwd,
    env: { ...process.env, TTSC_CACHE_DIR: cacheDir },
    stdio: 'inherit',
  });
  if (prepared.error) throw prepared.error;
  if (prepared.status !== 0) {
    process.stderr.write(
      `smoo-nx-prepare-ttsc-hosts: ttsc prepare -p ${tsconfig} in ${cwd} exited ${String(prepared.status ?? prepared.signal)}\n`,
    );
    process.exit(prepared.status ?? 1);
  }
}
