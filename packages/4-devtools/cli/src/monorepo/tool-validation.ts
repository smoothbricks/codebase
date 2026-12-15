import { existsSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { managedAssetsRoot } from '@smoothbricks/nx-plugin/managed-assets';
import { managedTtscPatch } from '@smoothbricks/nx-plugin/managed-files/files';
import { workspaceUsesReact } from '@smoothbricks/nx-plugin/workspace-manifest';
import typia from 'typia';
import { cliPackageVersion, isSmoothBricksCodebasePackageName } from '../lib/cli-package.js';
import {
  dependencyVersion,
  ensureDependencyMap,
  readJsonObject,
  setDependencyVersion,
  setPackageStringField,
  setStringProperty,
  sortStringMapInPlace,
  writeJsonObject,
} from '../lib/json.js';
import { describeRemoteHttpTimeout, remoteRequest } from '../lib/remote-http.js';
import { getWorkspacePackageManifests, type PackageJson, readPackageJsonObject } from '../lib/workspace.js';
import { validateAntiSlopTooling } from './anti-slop-validation.js';

export { validateAntiSlopTooling } from './anti-slop-validation.js';

interface RequiredDependency {
  name: string;
  /**
   * Seed used only when the repository has no bun.lock entry yet (a fresh
   * bootstrap). For `pinnedFromLockfile` dependencies the lock, not this value,
   * decides what package.json must say.
   */
  fallbackVersion: string;
  minimumVersion?: string;
  prefix?: string;
  useWorkspaceRangeInCodebase?: boolean;
  /**
   * Exact pin whose value the repository owns. bun.lock is the source of truth:
   * this CLI must not carry a second copy of a version the repo has already
   * resolved, or `smoo monorepo update` silently reverts a deliberate bump.
   */
  pinnedFromLockfile?: boolean;
}

export interface ToolPolicy {
  isSmoothBricksCodebase: boolean;
  toolingPackageName: string;
  /**
   * Exact versions bun.lock resolved, for `pinnedFromLockfile` dependencies and for the tooling package's
   * `@smoothbricks/cli`: what the repository installed, which a commit check holds its manifests to.
   */
  lockedToolVersions: Record<string, string>;
}

export interface ToolContext {
  rootPackage: PackageJson | null;
  policy: ToolPolicy;
}

interface RegistryPackument {
  versions: Record<string, { version?: string }>;
  'dist-tags'?: Record<string, string>;
}

const isRegistryPackument = typia.createIs<RegistryPackument>();

interface CowshedCachesConfig {
  home?: string[];
}

interface CowshedConfig {
  caches?: CowshedCachesConfig;
}

const isCowshedConfig = typia.createIs<CowshedConfig>();
const rootDevDependencies: RequiredDependency[] = [
  { name: '@nx/js', fallbackVersion: '24.1.1', minimumVersion: '24.0.0' },
  {
    name: '@smoothbricks/nx-plugin',
    fallbackVersion: '^0.3.0',
    minimumVersion: '0.3.0',
    prefix: '^',
    useWorkspaceRangeInCodebase: true,
  },
  { name: 'nx', fallbackVersion: '24.1.1', minimumVersion: '24.0.0' },
  // ttsc participates in cache keys and vendors the Go SDK that
  // `smoo monorepo check` matches against devenv's pinned Go, so it is an exact
  // pin the repository owns, read back from bun.lock rather than restated here.
  { name: 'ttsc', fallbackVersion: managedTtscPatch.version, pinnedFromLockfile: true },
  // Nx and typescript-eslint still load the TypeScript JS API (6.x).
  // Emit is delegated to ttsc by the Nx plugin targets; typecheck runs SMOO_TYPECHECK_TSC.
  { name: 'typescript', fallbackVersion: '^6.0.3', minimumVersion: '6.0.0', prefix: '^' },
  // Typecheck, emit, and ttsc plugin hosts run the pinned compiler from devenv.smoo.nix;
  // @typescript/native stays declared under the npm alias form (never unscoped "typescript")
  // so Bun does not shadow the TS6 compiler API package (bun#33834).
  { name: '@typescript/native', fallbackVersion: 'npm:typescript@^7.0.2' },
];

const reactRootDevDependencies: RequiredDependency[] = [
  { name: 'oxlint-plugin-react-doctor', fallbackVersion: '^0.9.23', minimumVersion: '0.9.0', prefix: '^' },
  {
    name: 'eslint-plugin-react-you-might-not-need-an-effect',
    fallbackVersion: '^1.4.0',
    minimumVersion: '1.4.0',
    prefix: '^',
  },
];

const cliPackageName = '@smoothbricks/cli';

// Go, Node and Bun are deliberately absent: ./devenv.smoo.nix supplies them, and
// every repository is required to import it (validateDevenvModuleImport). Go
// comes from the dedicated `nixpkgs-go` input pinned to the patch release ttsc
// vendors, and Node as an explicit major. Requiring them again here made
// `smoo monorepo update` append a bare `go` — which resolves from the default
// channel and reintroduces the `compile: version does not match go tool
// version` skew the pinned input exists to prevent — and a `nodejs_latest`,
// which is the opposite of a pinned fleet-wide runtime. Bun is the managed
// overlay's `pkgs.bun` in the managed package list; a repository that still
// lists `bun` gets that same package, so the entry is neither required nor
// refused.
const requiredDevenvPackages = ['git', 'git-format-staged', 'jq', 'alejandra', 'coreutils', 'gnutar'];
// A repo-owned bare `go` shadows the pinned one on PATH, so it is rejected
// rather than merely not required. Anchored to a package-list entry, never a
// comment that only mentions Go.
const unpinnedGoPackagePattern = /^\s*go\s*(#.*)?$/m;
// No package here any more: a Rust repo carries no compiler cache on its PATH. Cargo's cache is mbx,
// pinned in the repository's own devenv and proven against the mbx installed beside cowshed. Kept as
// an empty list rather than deleted because the shape is the extension point: the next tool a Rust
// repo genuinely must carry belongs here.
const requiredRustDevenvPackages: string[] = [];
const linuxCompilerPackage = 'pkgs.stdenv.cc';
const ignoredNativeManifestDirectories = new Set([
  '.devenv',
  '.direnv',
  '.git',
  '.nx',
  'dist',
  'node_modules',
  'target',
  'vendor',
]);

// Every ttsc registration but the managed one names a release smoo no longer repairs, the rule the Nx patch follows.
function obsoleteTtscPatchKeys(patches: Record<string, string> | undefined): string[] {
  return Object.keys(patches ?? {}).filter((key) => key.startsWith('ttsc@') && key !== managedTtscPatch.key);
}

export async function applyToolConfigDefaults(root: string): Promise<void> {
  const context = readToolContext(root);
  await applyRootPackageToolDefaults(root, context);
  applyCliPinnedPackageDefaults(root);
  await applyToolingPackageDefaults(root, context.policy);
  applyDevenvPackageDefaults(root);
}

/**
 * Pins each root-declared `@smoothbricks/*` package to the version the CLI bun.lock installs uses, so Nx loads the
 * nx-plugin smoo renders with. True when package.json changed, which the next install has to resolve.
 */
export function applyCliPinnedPackageDefaults(root: string): boolean {
  const { rootPackage, policy } = readToolContext(root);
  const skew = cliPinnedPackageSkew(root, rootPackage, policy.toolingPackageName);
  if (!rootPackage || skew.length === 0) {
    return false;
  }
  for (const { field, name, required } of skew) {
    setDependencyVersion(rootPackage, ensureDependencyMap(rootPackage, field), name, required);
  }
  writeJsonObject(join(root, 'package.json'), rootPackage);
  console.log(
    `updated        package.json @smoothbricks packages to the versions @smoothbricks/cli ${skew[0]?.cli} uses`,
  );
  return true;
}

export function validateToolConfig(root: string): number {
  const context = readToolContext(root);
  return (
    validateRootDevDependencies(context.policy, context.rootPackage, root) +
    validateCliPinnedPackages(root) +
    validateTtscPatch(root, context.rootPackage) +
    validateTtscCowshedCache(root) +
    validateToolingPackage(root, context.policy) +
    validateToolingWorkspace(context.rootPackage) +
    validateDevenvPackages(root) +
    validateAntiSlopTooling(root)
  );
}

function requiredRootDevDependencies(root: string | undefined, pkg: PackageJson): RequiredDependency[] {
  const base =
    pkg.smoo?.taskRunner === 'external'
      ? rootDevDependencies.filter((dep) => dep.name !== 'nx' && dep.name !== '@nx/js')
      : rootDevDependencies;
  const memberManifests = root !== undefined ? getWorkspacePackageManifests(root).map((entry) => entry.json) : [];
  if (!workspaceUsesReact(pkg, memberManifests)) {
    return base;
  }
  return [...base, ...reactRootDevDependencies];
}

export async function applyRootDevDependencyDefaults(root: string, context: ToolContext): Promise<void> {
  const pkg = context.rootPackage;
  if (!pkg) {
    return;
  }
  let changed = false;
  const devDependencies = ensureDependencyMap(pkg, 'devDependencies');
  for (const dependency of requiredRootDevDependencies(root, pkg)) {
    const current = dependencyVersion(pkg, 'devDependencies', devDependencies, dependency.name)?.version;
    if (current === undefined || !satisfiesDependencyPolicy(context.policy, current, dependency)) {
      const version = await resolveDependencyVersion(context.policy, dependency);
      changed = setDependencyVersion(pkg, devDependencies, dependency.name, version) || changed;
    }
  }
  // `delete` returns true for an absent key, so an unguarded delete reported
  // "updated" and rewrote package.json on every run — which is why nothing this
  // command wrote was ever scrutinised.
  if (cliPackageName in devDependencies) {
    delete devDependencies[cliPackageName];
    changed = true;
  }
  changed = sortStringMapInPlace(devDependencies) || changed;
  changed = syncTtscPatch(pkg) || changed;
  if (changed) {
    writeJsonObject(join(root, 'package.json'), pkg);
    console.log('updated        package.json workspace tool dependencies');
  } else {
    console.log('unchanged      package.json workspace tool dependencies');
  }
}

async function applyRootPackageToolDefaults(root: string, context: ToolContext): Promise<void> {
  const pkg = context.rootPackage;
  if (!pkg) {
    return;
  }
  let dependencyChanged = false;
  let workspaceChanged = false;
  const devDependencies = ensureDependencyMap(pkg, 'devDependencies');
  for (const dependency of requiredRootDevDependencies(root, pkg)) {
    const current = dependencyVersion(pkg, 'devDependencies', devDependencies, dependency.name)?.version;
    if (current === undefined || !satisfiesDependencyPolicy(context.policy, current, dependency)) {
      const version = await resolveDependencyVersion(context.policy, dependency);
      dependencyChanged = setDependencyVersion(pkg, devDependencies, dependency.name, version) || dependencyChanged;
    }
  }
  if (cliPackageName in devDependencies) {
    delete devDependencies[cliPackageName];
    dependencyChanged = true;
  }
  dependencyChanged = sortStringMapInPlace(devDependencies) || dependencyChanged;
  workspaceChanged = addWorkspacePattern(pkg, 'tooling');
  dependencyChanged = syncTtscPatch(pkg) || dependencyChanged;
  if (dependencyChanged || workspaceChanged) {
    writeJsonObject(join(root, 'package.json'), pkg);
  }
  console.log(
    dependencyChanged
      ? 'updated        package.json workspace tool dependencies'
      : 'unchanged      package.json workspace tool dependencies',
  );
  console.log(
    workspaceChanged
      ? 'updated        package.json tooling workspace'
      : 'unchanged      package.json tooling workspace',
  );
}

/**
 * The tooling package `smoo monorepo update` writes: a consumer's CLI range follows the latest published stable
 * release ([`resolvePublishedCliDependencyRange`]), which the update then installs; the codebase uses its workspace.
 */
export async function applyToolingPackageDefaults(root: string, policy: ToolPolicy): Promise<void> {
  const path = join(root, 'tooling', 'package.json');
  const pkg = readJsonObject(path) ?? { name: policy.toolingPackageName, private: true, dependencies: {} };
  let changed = false;
  changed = setPackageStringField(pkg, 'name', policy.toolingPackageName) || changed;
  if (pkg.private !== true) {
    pkg.private = true;
    changed = true;
  }
  const dependencies = ensureDependencyMap(pkg, 'dependencies');
  const configured = dependencies[cliPackageName];
  const cliRange = policy.isSmoothBricksCodebase
    ? 'workspace:*'
    : await resolvePublishedCliDependencyRange(typeof configured === 'string' ? configured : null);
  changed = setStringProperty(dependencies, cliPackageName, cliRange) || changed;
  if (changed || !existsSync(path)) {
    mkdirSync(dirname(path), { recursive: true });
    writeJsonObject(path, pkg);
    console.log('updated        tooling/package.json tooling dependencies');
  } else {
    console.log('unchanged      tooling/package.json tooling dependencies');
  }
}

export function applyToolingWorkspaceDefault(root: string): void {
  const path = join(root, 'package.json');
  const pkg = readJsonObject(path);
  if (!pkg) {
    return;
  }
  if (addWorkspacePattern(pkg, 'tooling')) {
    writeJsonObject(path, pkg);
    console.log('updated        package.json tooling workspace');
  } else {
    console.log('unchanged      package.json tooling workspace');
  }
}

export function applyDevenvPackageDefaults(root: string): void {
  const path = join(root, 'tooling', 'direnv', 'devenv.nix');
  if (!existsSync(path)) {
    return;
  }
  let content = readFileSync(path, 'utf8');
  let changed = false;
  const compilesRust = workspaceCompilesRust(root);
  const requiredPackages = [...requiredDevenvPackages, ...(compilesRust ? requiredRustDevenvPackages : [])];
  for (const name of requiredPackages) {
    if (hasNixPackage(content, name)) {
      continue;
    }
    const next = addNixPackage(content, name, nixPackageComment(name));
    changed = next !== content || changed;
    content = next;
  }
  if (compilesRust && !hasLinuxCompilerPackage(content)) {
    const next = addLinuxCompilerPackage(content);
    changed = next !== content || changed;
    content = next;
  }
  if (changed) {
    writeFileSync(path, content);
    console.log('updated        tooling/direnv/devenv.nix packages');
  } else {
    console.log('unchanged      tooling/direnv/devenv.nix packages');
  }
}

export function validateRootDevDependencies(
  policy: ToolPolicy,
  rootPackage: PackageJson | null,
  root?: string,
): number {
  const pkg = rootPackage;
  if (!pkg) {
    console.error('package.json not found or invalid');
    return 1;
  }
  const devDependencies = pkg.devDependencies;
  let failures = 0;
  for (const dependency of requiredRootDevDependencies(root, pkg)) {
    const declared = dependencyVersion(pkg, 'devDependencies', devDependencies, dependency.name);
    if (declared === undefined) {
      console.error(`package.json devDependencies.${dependency.name} must be defined`);
      failures++;
    } else if (declared.version === undefined) {
      console.error(
        `package.json devDependencies.${dependency.name} is ${devDependencies?.[dependency.name]}, but ${declared.path} is not defined`,
      );
      failures++;
    } else if (!satisfiesDependencyPolicy(policy, declared.version, dependency)) {
      console.error(
        `package.json ${declared.path} must be ${formatExpectedDependency(policy, dependency)}; found ${declared.version}`,
      );
      failures++;
    }
  }
  if (typeof devDependencies?.[cliPackageName] === 'string') {
    console.error(`package.json devDependencies.${cliPackageName} must move to tooling/package.json dependencies`);
    failures++;
  }
  return failures;
}

function removeObsoleteTtscPatch(pkg: PackageJson): boolean {
  const patchedDependencies = pkg.patchedDependencies;
  const obsolete = obsoleteTtscPatchKeys(patchedDependencies);
  if (!patchedDependencies || obsolete.length === 0) {
    return false;
  }
  for (const key of obsolete) {
    delete patchedDependencies[key];
  }
  if (Object.keys(patchedDependencies).length === 0) {
    delete pkg.patchedDependencies;
  }
  return true;
}

function syncTtscPatch(pkg: PackageJson): boolean {
  let changed = removeObsoleteTtscPatch(pkg);
  if (dependencyVersion(pkg, 'devDependencies', pkg.devDependencies, 'ttsc')?.version === managedTtscPatch.version) {
    const patches = pkg.patchedDependencies ?? {};
    changed = setStringProperty(patches, managedTtscPatch.key, managedTtscPatch.path) || changed;
    pkg.patchedDependencies = patches;
  }
  return changed;
}

// The managed patch is compiler code, not derived configuration: a copy whose bytes differ from the one the installed
// nx-plugin ships builds every TypeScript project with another compiler than the fleet's, so a registered copy must be
// byte-identical to it.
function validateTtscPatch(root: string, rootPackage: PackageJson | null): number {
  const patches = rootPackage?.patchedDependencies;
  let failures = 0;
  for (const key of obsoleteTtscPatchKeys(patches)) {
    console.error(`package.json patchedDependencies.${key} is obsolete; run smoo monorepo update`);
    failures++;
  }
  if (
    rootPackage !== null &&
    dependencyVersion(rootPackage, 'devDependencies', rootPackage.devDependencies, 'ttsc')?.version ===
      managedTtscPatch.version &&
    patches?.[managedTtscPatch.key] !== managedTtscPatch.path
  ) {
    console.error(
      `package.json patchedDependencies.${managedTtscPatch.key} must be ${managedTtscPatch.path}; run smoo monorepo update`,
    );
    failures++;
  } else if (patches?.[managedTtscPatch.key] === managedTtscPatch.path) {
    const managed = join(managedAssetsRoot, 'raw', managedTtscPatch.path);
    const consumer = join(root, managedTtscPatch.path);
    if (!existsSync(consumer) || !readFileSync(consumer).equals(readFileSync(managed))) {
      console.error(
        `${managedTtscPatch.path} is not the managed copy @smoothbricks/nx-plugin ships (${managed}); run smoo monorepo update`,
      );
      failures++;
    }
  }
  return failures;
}

const ttscSharedCacheComponents = ['.cache', 'ttsc'] as const;

function sharesTtscHomeCache(entry: string): boolean {
  if (entry.startsWith('/') || entry.includes('\\')) {
    return false;
  }
  const components: string[] = [];
  for (const part of entry.split('/')) {
    if (part === '' || part === '.') {
      continue;
    }
    if (part === '..') {
      return false;
    }
    components.push(part);
  }
  return (
    components.length > 0 &&
    components.length <= ttscSharedCacheComponents.length &&
    components.every((part, index) => part === ttscSharedCacheComponents[index])
  );
}

/**
 * Decides whether a checkout's tracked `.cowshed.toml` shares `$HOME/.cache/ttsc` when the managed
 * `tooling/direnv/ttsc-env.sh` is present. Returns null when the check passes or does not apply.
 */
export function ttscCowshedCacheFailure(cowshedToml: string | null, hasTtscEnv: boolean): string | null {
  if (!hasTtscEnv || cowshedToml === null) {
    return null;
  }
  let parsed: unknown;
  try {
    parsed = Bun.TOML.parse(cowshedToml);
  } catch (error) {
    const detail = error instanceof Error && error.message ? `: ${error.message}` : '';
    return `.cowshed.toml cannot be parsed as TOML${detail}; fix the TOML syntax before relying on [caches] home validation`;
  }
  if (!isCowshedConfig(parsed)) {
    return '.cowshed.toml [caches] home must be an array of strings; fix the TOML shape before relying on cache sharing validation';
  }
  const home = parsed.caches?.home;
  if (home !== undefined && home.some(sharesTtscHomeCache)) {
    return null;
  }
  const instruction =
    home === undefined ? 'add `[caches] home = [".cache/ttsc"]`' : 'add `".cache/ttsc"` to `[caches] home`';
  return (
    `.cowshed.toml must ${instruction}: tooling/direnv/ttsc-env.sh keeps ttsc's Go build cache under ` +
    '$HOME/.cache/ttsc, and without that declaration every cowshed sandbox gets a private one'
  );
}

export function validateTtscCowshedCache(root: string): number {
  const hasTtscEnv = existsSync(join(root, 'tooling', 'direnv', 'ttsc-env.sh'));
  const configPath = join(root, '.cowshed.toml');
  const cowshedToml = hasTtscEnv && existsSync(configPath) ? readFileSync(configPath, 'utf8') : null;
  const failure = ttscCowshedCacheFailure(cowshedToml, hasTtscEnv);
  if (failure !== null) {
    console.error(failure);
    return 1;
  }
  return 0;
}

export function validateToolingPackage(root: string, policy: ToolPolicy): number {
  const path = join(root, 'tooling', 'package.json');
  const pkg = readJsonObject(path);
  if (!pkg) {
    console.error('tooling/package.json not found or invalid');
    return 1;
  }
  const dependencies = pkg.dependencies;
  let failures = 0;
  const actualName = pkg.name ?? null;
  if (actualName !== policy.toolingPackageName) {
    console.error(`tooling/package.json name must be ${policy.toolingPackageName}`);
    failures++;
  }
  const actualCliRange = dependencies?.[cliPackageName];
  const locked = policy.lockedToolVersions[cliPackageName];
  if (policy.isSmoothBricksCodebase) {
    if (actualCliRange !== 'workspace:*') {
      console.error(`tooling/package.json dependencies.${cliPackageName} must be workspace:*`);
      failures++;
    }
  } else if (locked !== undefined) {
    // The commit check judges what the repository installed: a release the registry serves now, and one whose install
    // fails, is `smoo monorepo update`'s to install, never this check's to require.
    if (actualCliRange !== `^${locked}`) {
      console.error(
        `tooling/package.json dependencies.${cliPackageName} must be ^${locked}, the version bun.lock resolved — change it by installing another release (smoo monorepo update), not by editing package.json alone`,
      );
      failures++;
    }
  } else if (typeof actualCliRange !== 'string' || !/^\^\d+\.\d+\.\d+$/.test(actualCliRange)) {
    console.error(
      `tooling/package.json dependencies.${cliPackageName} must be a caret range of a stable release (^<major>.<minor>.<patch>); bun.lock resolves none yet, so install one with smoo monorepo update`,
    );
    failures++;
  }
  return failures;
}

export function validateToolingWorkspace(rootPackage: PackageJson | null): number {
  const pkg = rootPackage;
  if (!pkg) {
    console.error('package.json not found or invalid');
    return 1;
  }
  if (!hasWorkspacePattern(pkg, 'tooling')) {
    console.error('package.json workspaces must include tooling so tooling/package.json participates in installs');
    return 1;
  }
  return 0;
}

export function validateDevenvPackages(root: string): number {
  const path = join(root, 'tooling', 'direnv', 'devenv.nix');
  if (!existsSync(path)) {
    console.error('tooling/direnv/devenv.nix not found');
    return 1;
  }
  const content = readFileSync(path, 'utf8');
  let failures = 0;
  if (unpinnedGoPackagePattern.test(content)) {
    console.error(
      'tooling/direnv/devenv.nix packages must not include a bare `go`: ./devenv.smoo.nix supplies Go from the ' +
        'pinned nixpkgs-go input, matched to the SDK ttsc vendors. An unqualified `go` resolves from the default ' +
        'channel and shadows it on PATH, which fails as `compile: version does not match go tool version`.',
    );
    failures++;
  }
  const compilesRust = workspaceCompilesRust(root);
  const requiredPackages = [...requiredDevenvPackages, ...(compilesRust ? requiredRustDevenvPackages : [])];
  for (const name of requiredPackages) {
    if (!hasNixPackage(content, name)) {
      console.error(`tooling/direnv/devenv.nix packages must include ${name}`);
      failures++;
    }
  }
  if (compilesRust && !hasLinuxCompilerPackage(content)) {
    console.error(
      'tooling/direnv/devenv.nix packages must include pkgs.stdenv.cc in a Linux-only package block for Rust builds',
    );
    failures++;
  }
  return failures;
}

function addNixPackage(content: string, name: string, comment: string): string {
  const packageLine = `    ${name}${comment ? ` ${comment}` : ''}\n`;
  if (hasNixPackage(content, name)) {
    return content;
  }
  const directPackagesStart = content.indexOf('  packages = with pkgs; [');
  const groupedPackagesStart = content.indexOf('    (with pkgs; [');
  const packagesStart = directPackagesStart === -1 ? groupedPackagesStart : directPackagesStart;
  if (packagesStart === -1) {
    return content;
  }
  const insertAt = content.indexOf('\n', packagesStart) + 1;
  return `${content.slice(0, insertAt)}${packageLine}${content.slice(insertAt)}`;
}

function hasNixPackage(content: string, name: string): boolean {
  // Either complete package satisfies coreutils; do not add a second package (README §Shell Entry).
  const provider = name === 'coreutils' ? 'coreutils(?:-tee)?' : escapeRegex(name);
  return new RegExp(`(^|\\s)${provider}(\\s|#|$)`, 'm').test(content);
}

function workspaceCompilesRust(root: string): boolean {
  return containsCargoManifest(root);
}

function containsCargoManifest(directory: string): boolean {
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    if (entry.isFile() && entry.name === 'Cargo.toml') {
      return true;
    }
    if (
      entry.isDirectory() &&
      entry.name.startsWith('.') === false &&
      ignoredNativeManifestDirectories.has(entry.name) === false &&
      containsCargoManifest(join(directory, entry.name))
    ) {
      return true;
    }
  }
  return false;
}

function hasLinuxCompilerPackage(content: string): boolean {
  const linuxPackages = /\+\+\s+lib\.optionals\s+pkgs\.stdenv\.isLinux\s+\[([\s\S]*?)\]/g;
  return [...content.matchAll(linuxPackages)].some((match) => hasNixPackage(match[1] ?? '', linuxCompilerPackage));
}

function addLinuxCompilerPackage(content: string): string {
  if (hasLinuxCompilerPackage(content)) {
    return content;
  }
  const directStart = content.indexOf('  packages = with pkgs; [');
  if (directStart !== -1) {
    const listEnd = content.indexOf('\n  ];', directStart);
    if (listEnd === -1) {
      return content;
    }
    const listBody = content.slice(directStart + '  packages = with pkgs; ['.length, listEnd);
    const replacement = `  packages =\n    (with pkgs; [${listBody}\n    ])\n    ++ lib.optionals pkgs.stdenv.isLinux [\n      ${linuxCompilerPackage}\n    ];`;
    return `${content.slice(0, directStart)}${replacement}${content.slice(listEnd + '\n  ];'.length)}`;
  }

  const packagesStart = content.indexOf('  packages =');
  const nextOption = content.indexOf('\n\n  ', packagesStart);
  if (packagesStart === -1 || nextOption === -1) {
    return content;
  }
  const terminator = content.lastIndexOf(';', nextOption);
  if (terminator < packagesStart) {
    return content;
  }
  const linuxPackages = `\n    ++ lib.optionals pkgs.stdenv.isLinux [\n      ${linuxCompilerPackage}\n    ]`;
  return `${content.slice(0, terminator)}${linuxPackages}${content.slice(terminator)}`;
}

function nixPackageComment(name: string): string {
  if (name === 'coreutils') {
    return '# Provides fmt for commit message wrapping';
  }
  if (name === 'gnutar') {
    return '# Tarball inspection for package validation';
  }
  if (name === 'git') {
    return '# Git hooks and repository inspection';
  }
  return '';
}

function escapeRegex(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function satisfiesDependencyPolicy(policy: ToolPolicy, version: string, dependency: RequiredDependency): boolean {
  if (workspaceDependencyExpected(policy, dependency)) {
    return version === 'workspace:*';
  }
  // Dual-package native compiler: must stay an npm:typescript@7 alias, never unscoped "typescript".
  if (dependency.name === '@typescript/native') {
    return isTypeScriptNativeAlias(version);
  }
  if (dependency.pinnedFromLockfile === true) {
    return version === expectedPinnedVersion(policy, dependency);
  }
  if (dependency.minimumVersion === undefined) {
    return version === dependency.fallbackVersion;
  }
  const parsed = parseVersion(version);
  const minimum = parseVersion(dependency.minimumVersion);
  if (!parsed || !minimum) {
    return false;
  }
  return compareVersions(parsed, minimum) >= 0;
}

function isTypeScriptNativeAlias(version: string): boolean {
  // Accept npm:typescript@7, npm:typescript@^7.0.2, npm:typescript@~7.0.2, etc.
  return /^npm:typescript@(?:\^|~)?7(?:\.|$)/.test(version.trim());
}

function formatExpectedDependency(policy: ToolPolicy, dependency: RequiredDependency): string {
  if (workspaceDependencyExpected(policy, dependency)) {
    return 'workspace:*';
  }
  if (dependency.name === '@typescript/native') {
    return 'npm:typescript@^7 (npm alias for editors and TypeScript 7 API consumers)';
  }
  if (dependency.pinnedFromLockfile === true) {
    const expected = expectedPinnedVersion(policy, dependency);
    const locked = policy.lockedToolVersions[dependency.name];
    return locked === undefined
      ? `${expected} (no bun.lock entry yet; bootstrap seed)`
      : `${expected}, the version bun.lock resolved — change the pin by installing it, not by editing package.json alone`;
  }
  return dependency.minimumVersion ? `>= ${dependency.minimumVersion}` : dependency.fallbackVersion;
}

export function readToolContext(root: string): ToolContext {
  const rootPackage = readPackageJsonObject(join(root, 'package.json'));
  return { rootPackage, policy: toolPolicy(rootPackage, readLockedToolVersions(root)) };
}

function toolPolicy(rootPackage: PackageJson | null, lockedToolVersions: Record<string, string>): ToolPolicy {
  const name = rootPackage?.name ?? null;
  return {
    isSmoothBricksCodebase: isSmoothBricksCodebasePackageName(name ?? undefined),
    toolingPackageName: toolingPackageName(name),
    lockedToolVersions,
  };
}

/**
 * Exact versions bun.lock resolved for the dependencies the repository pins.
 *
 * A resolved package entry is `"<name>": ["<name>@<version>", …]`, which the
 * dependency maps elsewhere in the lock (`"<name>": "<range>"`) cannot match.
 * Read rather than parsed: bun's text lockfile is JSONC, and lockfile.ts
 * already works over it the same way.
 */
function readLockedToolVersions(root: string): Record<string, string> {
  const lockfilePath = join(root, 'bun.lock');
  if (!existsSync(lockfilePath)) {
    return {};
  }
  const lockfile = readFileSync(lockfilePath, 'utf8');
  const locked: Record<string, string> = {};
  const pinned = rootDevDependencies.filter((dependency) => dependency.pinnedFromLockfile === true);
  for (const name of [...pinned.map((dependency) => dependency.name), cliPackageName]) {
    const escaped = escapeRegex(name);
    const resolved = new RegExp(`"${escaped}":\\s*\\[\\s*"${escaped}@([^"]+)"`).exec(lockfile)?.[1];
    if (resolved !== undefined) {
      locked[name] = resolved;
    }
  }
  return locked;
}

interface BunLockfile {
  packages: Record<string, unknown[]>;
}

interface BunLockPackageMetadata {
  dependencies?: Record<string, string>;
}

const isBunLockfile = typia.createIs<BunLockfile>();
const isBunLockPackageMetadata = typia.createIs<BunLockPackageMetadata>();

/** A root-declared `@smoothbricks/*` package bun.lock resolves to another version than the installed CLI uses. */
interface CliPinnedPackageSkew {
  name: string;
  field: 'dependencies' | 'devDependencies';
  /** Where the root manifest writes the version, as `dependencyVersion` names it. */
  path: string;
  /** The version the root resolves, which Nx loads; undefined when bun.lock resolves none. */
  resolved: string | undefined;
  /** The version the CLI's dependency closure resolves. */
  required: string;
  /** The installed CLI's version. */
  cli: string;
}

/**
 * Each `@smoothbricks/*` package the root manifest declares whose bun.lock root resolution differs from the copy the
 * installed `@smoothbricks/cli` uses (cli → nx-plugin → cowshed …). Nx loads the root's copy: the managed-files sync
 * generator `nx sync:check` runs, and the executors. The CLI renders managed files with its own, so a root behind it
 * calls the files `smoo monorepo update` wrote out of sync. The codebase's workspace CLI has no closure to hold to.
 */
function cliPinnedPackageSkew(
  root: string,
  rootPackage: PackageJson | null,
  toolingPackage: string,
): CliPinnedPackageSkew[] {
  const lockfilePath = join(root, 'bun.lock');
  if (!rootPackage || !existsSync(lockfilePath)) {
    return [];
  }
  const lock: unknown = Bun.JSONC.parse(readFileSync(lockfilePath, 'utf8'));
  if (!isBunLockfile(lock)) {
    throw new Error(`${lockfilePath} has no packages map of bun lock entries`);
  }
  const cliKey = resolveLockKey(lock, toolingPackage, cliPackageName);
  const cli = cliKey === undefined ? undefined : lockedVersion(lock, cliKey, cliPackageName);
  if (cliKey === undefined || cli === undefined) {
    return [];
  }
  const required = new Map<string, string>();
  const pending = [cliKey];
  for (let key = pending.shift(); key !== undefined; key = pending.shift()) {
    const metadata = lock.packages[key]?.[2];
    for (const name of Object.keys(isBunLockPackageMetadata(metadata) ? (metadata.dependencies ?? {}) : {})) {
      const dependencyKey = name.startsWith('@smoothbricks/') ? resolveLockKey(lock, key, name) : undefined;
      const version = dependencyKey === undefined ? undefined : lockedVersion(lock, dependencyKey, name);
      if (dependencyKey !== undefined && version !== undefined && !required.has(name)) {
        required.set(name, version);
        pending.push(dependencyKey);
      }
    }
  }
  const skew: CliPinnedPackageSkew[] = [];
  for (const field of ['dependencies', 'devDependencies'] as const) {
    for (const name of Object.keys(rootPackage[field] ?? {}).sort()) {
      const declared = dependencyVersion(rootPackage, field, rootPackage[field], name);
      const version = required.get(name);
      const resolved = lockedVersion(lock, name, name);
      if (declared !== undefined && version !== undefined && resolved !== version) {
        skew.push({ name, field, path: declared.path, resolved, required: version, cli });
      }
    }
  }
  return skew;
}

/** Node resolution over bun.lock keys: `name` from the package at `from` is its nearest nested copy, else the hoisted one. */
function resolveLockKey(lock: BunLockfile, from: string, name: string): string | undefined {
  const scopes = lockKeyPackageNames(from);
  for (let depth = scopes.length; depth >= 0; depth--) {
    const key = [...scopes.slice(0, depth), name].join('/');
    if (key in lock.packages) {
      return key;
    }
  }
  return undefined;
}

/** The package names a bun.lock key nests, outermost first: `@a/b/c/@d/e` is `@a/b`, `c`, `@d/e`. */
function lockKeyPackageNames(key: string): string[] {
  const segments = key === '' ? [] : key.split('/');
  const names: string[] = [];
  for (let index = 0; index < segments.length; index++) {
    const segment = segments[index] ?? '';
    names.push(segment.startsWith('@') ? `${segment}/${segments[++index] ?? ''}` : segment);
  }
  return names;
}

/** The registry version of `name` the entry at `key` resolves, as bun writes it: `"<name>@<version>"` first. */
function lockedVersion(lock: BunLockfile, key: string, name: string): string | undefined {
  const ident = lock.packages[key]?.[0];
  const version = typeof ident === 'string' && ident.startsWith(`${name}@`) ? ident.slice(name.length + 1) : undefined;
  return version !== undefined && parseVersion(version) !== null ? version : undefined;
}

export function validateCliPinnedPackages(root: string): number {
  const { rootPackage, policy } = readToolContext(root);
  const skew = cliPinnedPackageSkew(root, rootPackage, policy.toolingPackageName);
  for (const { path, resolved, required, cli } of skew) {
    console.error(
      `package.json ${path} resolves ${resolved ?? 'nothing'} in bun.lock, but @smoothbricks/cli ${cli} uses ${required}: Nx loads the root copy, so nx sync renders managed files with another version than smoo does. Run: smoo monorepo update`,
    );
  }
  return skew.length;
}

function expectedPinnedVersion(policy: ToolPolicy, dependency: RequiredDependency): string {
  return policy.lockedToolVersions[dependency.name] ?? dependency.fallbackVersion;
}

function toolingPackageName(rootName: string | null): string {
  const name = rootName;
  const scope = name?.match(/^(@[^/]+)\//)?.[1];
  return scope ? `${scope}/tooling` : 'tooling';
}

function workspaceDependencyExpected(policy: ToolPolicy, dependency: RequiredDependency): boolean {
  return dependency.useWorkspaceRangeInCodebase === true && policy.isSmoothBricksCodebase;
}

async function resolveDependencyVersion(policy: ToolPolicy, dependency: RequiredDependency): Promise<string> {
  if (workspaceDependencyExpected(policy, dependency)) {
    return 'workspace:*';
  }
  if (dependency.pinnedFromLockfile === true) {
    return expectedPinnedVersion(policy, dependency);
  }
  if (!dependency.minimumVersion) {
    return dependency.fallbackVersion;
  }
  const latest = await fetchLatestPatchVersion(dependency.name, dependency.minimumVersion);
  return `${dependency.prefix ?? ''}${latest ?? stripRangePrefix(dependency.fallbackVersion)}`;
}

/**
 * `smoo monorepo update` pins a consumer's `@smoothbricks/cli` to the latest stable release, which it then installs.
 * Prefer npm `dist-tags.latest`. Never write a running `-next` package version into consumer manifests; never leave an
 * older pin just because the running CLI is prerelease. A commit check never asks this: it holds the range to bun.lock.
 */
async function resolvePublishedCliDependencyRange(configuredCliRange: string | null): Promise<string> {
  const latest = await fetchLatestStableVersion(cliPackageName);
  if (latest) {
    return `^${latest}`;
  }
  // Registry unavailable: if the running CLI is a stable publish, use it.
  if (!cliPackageVersion.includes('-')) {
    return `^${cliPackageVersion}`;
  }
  // Linked prerelease + offline down: keep an existing installable stable pin.
  if (configuredCliRange && parseVersion(configuredCliRange)) {
    return configuredCliRange;
  }
  // Last resort: caret of the prerelease base (0.10.5-next.0 → ^0.10.5) so manifests stay valid.
  const base = parseVersion(cliPackageVersion);
  return base ? `^${base.major}.${base.minor}.${base.patch}` : `^${cliPackageVersion}`;
}

async function fetchLatestStableVersion(packageName: string): Promise<string | null> {
  const body = await fetchRegistryPackument(packageName);
  if (body === null) {
    return null;
  }
  const tagged = body['dist-tags']?.latest;
  if (typeof tagged === 'string' && parseVersion(tagged) && !tagged.includes('-')) {
    return tagged;
  }
  let latest: Version | null = null;
  for (const raw of Object.keys(body.versions)) {
    if (raw.includes('-')) {
      continue;
    }
    const version = parseVersion(raw);
    if (!version) {
      continue;
    }
    if (!latest || compareVersions(version, latest) > 0) {
      latest = version;
    }
  }
  return latest ? `${latest.major}.${latest.minor}.${latest.patch}` : null;
}

async function fetchLatestPatchVersion(packageName: string, minimumVersion: string): Promise<string | null> {
  const minorRange = sameMajorMinorRange(minimumVersion);
  const body = await fetchRegistryPackument(packageName);
  if (body === null) {
    return null;
  }
  return latestVersionInSameMajorMinor(Object.keys(body.versions), minorRange);
}

/**
 * The npm registry's abbreviated packument of `packageName`, or null when the registry has none for it or gave no whole
 * answer within the remote-http bound (specs/cowshed/05_gateway.md, "Deadlines"), which says so on stderr: both read
 * as "registry unavailable" to the callers, whose fallback is stated beside each.
 */
async function fetchRegistryPackument(packageName: string): Promise<RegistryPackument | null> {
  const url = `https://registry.npmjs.org/${encodeURIComponent(packageName).replace('%40', '@')}`;
  const answer = await remoteRequest(`read the npm packument of ${packageName}`, url, {
    headers: { accept: 'application/vnd.npm.install-v1+json' },
  });
  if (!answer.ok) {
    console.error(`${describeRemoteHttpTimeout(answer.error)}; the registry counts as unavailable`);
    return null;
  }
  if (!answer.value.ok) {
    return null;
  }
  const body: unknown = JSON.parse(answer.value.body);
  return isRegistryPackument(body) ? body : null;
}

function sameMajorMinorRange(minimumVersion: string): Version | null {
  return parseVersion(minimumVersion);
}

interface Version {
  major: number;
  minor: number;
  patch: number;
}

function parseVersion(version: string): Version | null {
  const match = /^[~^]?(\d+)\.(\d+)\.(\d+)(?:[-+].*)?$/.exec(version.trim());
  if (!match?.[1] || !match[2] || !match[3]) {
    return null;
  }
  return { major: Number(match[1]), minor: Number(match[2]), patch: Number(match[3]) };
}

function latestVersionInSameMajorMinor(versions: string[], minimum: Version | null): string | null {
  if (!minimum) {
    return null;
  }
  let latest: Version | null = null;
  for (const raw of versions) {
    const version = parseVersion(raw);
    if (!version || version.major !== minimum.major || version.minor !== minimum.minor) {
      continue;
    }
    if (compareVersions(version, minimum) < 0) {
      continue;
    }
    if (!latest || compareVersions(version, latest) > 0) {
      latest = version;
    }
  }
  return latest ? `${latest.major}.${latest.minor}.${latest.patch}` : null;
}

function compareVersions(left: Version, right: Version): number {
  return left.major - right.major || left.minor - right.minor || left.patch - right.patch;
}

function stripRangePrefix(version: string): string {
  return version.replace(/^[~^]/, '');
}

function addWorkspacePattern(pkg: PackageJson, pattern: string): boolean {
  const workspaces = pkg.workspaces;
  if (Array.isArray(workspaces)) {
    if (workspaces.includes(pattern)) {
      return false;
    }
    workspaces.push(pattern);
    return true;
  }
  if (workspaces && Array.isArray(workspaces.packages)) {
    if (workspaces.packages.includes(pattern)) {
      return false;
    }
    workspaces.packages.push(pattern);
    return true;
  }
  if (workspaces) {
    // The object form also holds the catalogs; replacing it whole would drop them.
    workspaces.packages = ['packages/*', pattern];
    return true;
  }
  pkg.workspaces = ['packages/*', pattern];
  return true;
}

function hasWorkspacePattern(pkg: PackageJson, pattern: string): boolean {
  const workspaces = pkg.workspaces;
  if (Array.isArray(workspaces)) {
    return workspaces.includes(pattern);
  }
  return Boolean(workspaces && Array.isArray(workspaces.packages) && workspaces.packages.includes(pattern));
}
