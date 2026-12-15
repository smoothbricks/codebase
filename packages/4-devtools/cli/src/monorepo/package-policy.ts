import { type Dirent, existsSync, readdirSync, readFileSync, statSync } from 'node:fs';
import { dirname, join, relative, sep } from 'node:path';
import {
  applyWorkspaceBoundedTestTargetPolicy,
  checkWorkspaceBoundedTestTargetPolicy,
  checkWorkspaceCargoTestReachabilityPolicy,
} from '@smoothbricks/nx-plugin/bounded-test-policy';
import {
  CARGO_CROSS_LINT_TARGET,
  CROSS_CHECK_SCRIPT_COMMAND,
  CROSS_CHECK_SCRIPT_NAME,
} from '@smoothbricks/nx-plugin/cross-check-policy';
import { managedNxPatch } from '@smoothbricks/nx-plugin/managed-files/files';
import {
  applyPackageTargetPolicy,
  checkPackageTargetPolicy,
  type PackageTargetPolicyOptions,
  type ResolvedProjectTargets,
} from '@smoothbricks/nx-plugin/package-target-policy';
import {
  applyReleaseConfigPolicy,
  checkReleaseConfigPolicy,
  SMOO_NX_RELEASE_TAG_PATTERN,
  SMOO_NX_VERSION_ACTIONS,
} from '@smoothbricks/nx-plugin/release-config-policy';
import { resolveTsconfigFileNames, tsconfigOverlap } from '@smoothbricks/nx-plugin/tsconfig-overlap';
import { checkTypecheckTestPolicy } from '@smoothbricks/nx-plugin/typecheck-test-policy';
import {
  applyWorkspaceConfigPolicy,
  checkWorkspaceConfigPolicy,
} from '@smoothbricks/nx-plugin/workspace-config-policy';
import {
  dependencyVersion,
  ensureNx,
  ensurePublishConfig,
  ensureRepositoryObject,
  ensureScripts,
  type PackageExportMap,
  type PackageExports,
  type PackageJson,
  readJsonObject,
  requiredJsonObject,
  setMissingPackageStringField,
  setMissingRepositoryField,
  setNxName,
  setPublishAccess,
  setRepositoryField,
  setStringProperty,
  type StringMap,
  writeJsonObject,
} from '../lib/json.js';
import {
  getWorkspacePackageManifests,
  getWorkspacePackages,
  listPackageJsonRecords,
  listPublicPackages,
  listPublishablePackages,
  packageRepositoryInfo,
  repositoryInfo,
  sameRepositoryAfterNormalization,
  workspaceDependencyFields,
} from '../lib/workspace.js';
import type { ProjectTargets } from '../nx/index.js';
import { isDistInternalPackage } from './bundle-internal-deps.js';

/**
 * Packages that must exist exactly once in a consumer's module graph. A library
 * that lists one as a hard dependency ships a second copy the moment the consumer
 * pins a different range — React then throws "Invalid hook call" from the second
 * copy, and there is no diagnostic pointing at the package that caused it. The
 * only build entitled to own its React is an application (private: true).
 */
const singletonPeerPackages = ['react', 'react-dom'] as const;

export function validateSingletonPeerDependencies(root: string): number {
  let failures = 0;
  for (const pkg of listPublishablePackages(root)) {
    const dependencies = pkg.json.dependencies;
    if (!dependencies) {
      continue;
    }
    for (const name of singletonPeerPackages) {
      if (name in dependencies) {
        console.error(
          `${pkg.path}: dependencies.${name} ships a second ${name} into consumers; declare it in peerDependencies (and devDependencies for the package's own tests)`,
        );
        failures++;
      }
    }
  }
  return failures;
}

export type { PackageTargetPolicyOptions as WorkspaceDependencyDefaultOptions, ResolvedProjectTargets };
export { SMOO_NX_RELEASE_TAG_PATTERN, SMOO_NX_VERSION_ACTIONS };

// Cross-project scopes with no Nx project of their own: release bookkeeping,
// and `deps` — the ecosystem-standard dependency-update scope (Dependabot and
// Renovate both emit it) for lockfile/patch/root-manifest changes.
const extraCommitScopes = ['release', 'deps'];
/** The root `postinstall`: every install ends with `smoo.developerLinks` in place (developer-links.ts). */
export const DECLARED_LINKS_POSTINSTALL = 'bun tooling/direnv/developer-links.ts';
const rootScriptPolicy: Record<string, string> = {
  // The Linux compile gate's developer entry point. Installed by `smoo` into
  // every repo alongside the managed devenv profile it activates, so the fleet
  // rule that devenv equals CI holds for the cross arm too.
  [CROSS_CHECK_SCRIPT_NAME]: CROSS_CHECK_SCRIPT_COMMAND,
  'clean:node_modules': 'rm -rf node_modules && find e* t* p* -type d -name node_modules -print0 | xargs -0 rm -rvf',
  'format:changed': 'git-format-staged --config .git-format-staged.yml --also-unstaged',
  'format:staged': 'git-format-staged --config .git-format-staged.yml',
  lint: 'nx run-many -t lint',
  'lint:fix': 'git-format-staged --config .git-format-staged.yml --unstaged',
  postinstall: DECLARED_LINKS_POSTINSTALL,
};

/**
 * A root script the policy once managed and now removes: `clean` ran every project's inferred `clean` target, which
 * deleted declared outputs file by file. Build state is removed whole instead (cowshed rm, mbx gc), and the target and
 * its executor are gone. Matched by what it runs, so a repository's own `clean` stays its own.
 */
const retiredRootScripts: ReadonlyMap<string, RegExp> = new Map([['clean', /\bnx\s+run-many\s+-t\s+clean\b/]]);

export function applyFixableMonorepoDefaults(root: string): void {
  applyRootScriptDefaults(root);
  applyNxPatchDefaults(root);
  applyNxPluginDefaults(root);
  applyNxProjectNameDefaults(root);
}

export function applyRootScriptDefaults(root: string): void {
  const rootPackagePath = join(root, 'package.json');
  const rootPackage = readJsonObject(rootPackagePath);
  if (!rootPackage) {
    return;
  }
  const scripts = ensureScripts(rootPackage);
  let changed = false;
  for (const [name, command] of Object.entries(rootScriptPolicy)) {
    changed = setStringProperty(scripts, name, command) || changed;
  }
  for (const [name, managed] of retiredRootScripts) {
    const command = scripts[name];
    if (typeof command === 'string' && managed.test(command)) {
      delete scripts[name];
      changed = true;
    }
  }
  const nx = ensureNx(rootPackage);
  if (!Array.isArray(nx.includedScripts) || nx.includedScripts.length !== 0) {
    nx.includedScripts = [];
    changed = true;
  }
  changed = sortRecordInPlace(scripts) || changed;
  if (changed) {
    writeJsonObject(rootPackagePath, rootPackage);
    console.log('updated        package.json root smoo scripts');
  } else {
    console.log('unchanged      package.json root smoo scripts');
  }
}

/** Nx is an ordinary Bun patchedDependency: the override pins the version the patch key names. */
export function applyNxPatchDefaults(root: string): void {
  const rootPackagePath = join(root, 'package.json');
  const rootPackage = readJsonObject(rootPackagePath);
  if (!rootPackage) {
    return;
  }
  const externalRunner = rootPackage.smoo?.taskRunner === 'external';
  const overrides = rootPackage.overrides ?? {};
  const patches = rootPackage.patchedDependencies ?? {};
  let changed = false;
  if (!externalRunner) {
    changed = setStringProperty(overrides, 'nx', managedNxPatch.version) || changed;
    changed = setStringProperty(patches, managedNxPatch.key, managedNxPatch.path) || changed;
  }
  for (const key of Object.keys(patches)) {
    if (key.startsWith('nx@') && key !== managedNxPatch.key) {
      delete patches[key];
      changed = true;
    }
  }
  const developerLinks = rootPackage.smoo?.developerLinks;
  if (developerLinks !== undefined && Object.hasOwn(developerLinks, 'nx')) {
    delete developerLinks.nx;
    changed = true;
  }
  if (!externalRunner || Object.keys(overrides).length > 0) {
    rootPackage.overrides = overrides;
  }
  if (!externalRunner || Object.keys(patches).length > 0) {
    rootPackage.patchedDependencies = patches;
  }
  if (changed) {
    writeJsonObject(rootPackagePath, rootPackage);
    console.log('updated        package.json nx patch policy');
  } else {
    console.log('unchanged      package.json nx patch policy');
  }
}

export function applyNxPluginDefaults(root: string): void {
  if (applyWorkspaceConfigPolicy(root)) {
    console.log('updated        nx.json smoo plugin config');
  } else {
    console.log('unchanged      nx.json smoo plugin config');
  }
}

export function applyPublicPackageDefaults(root: string): void {
  const rootPackage = requiredJsonObject(join(root, 'package.json'));
  const rootLicense = rootPackage.license;
  const rootRepository = repositoryInfo(rootPackage);

  for (const pkg of listPublicPackages(root)) {
    let changed = false;
    const existingRepository = packageRepositoryInfo(pkg);
    if (
      existingRepository &&
      rootRepository &&
      existingRepository.url === rootRepository.url &&
      rootLicense &&
      rootLicense !== 'UNLICENSED'
    ) {
      changed = setMissingPackageStringField(pkg.json, 'license', rootLicense) || changed;
    }
    const publishConfig = ensurePublishConfig(pkg.json);
    changed = setPublishAccess(publishConfig, 'public') || changed;

    if (typeof pkg.json.repository !== 'string') {
      const repository = ensureRepositoryObject(pkg.json);
      changed =
        setRepositoryField(repository, 'type', existingRepository?.type ?? rootRepository?.type ?? 'git') || changed;
      if (existingRepository) {
        changed = setMissingRepositoryField(repository, 'url', existingRepository.url) || changed;
      }
      changed = setRepositoryField(repository, 'directory', pkg.path.replaceAll('\\', '/')) || changed;
    }

    changed = normalizeExportConditionOrder(pkg.json.exports) || changed;
    if (hasDevelopmentSourceExport(pkg.json.exports)) {
      changed = addFileEntry(pkg.json, 'src') || changed;
    }

    if (changed) {
      writeJsonObject(pkg.packageJsonPath, pkg.json);
      console.log(`updated        ${pkg.path}/package.json public metadata`);
    } else {
      console.log(`unchanged      ${pkg.path}/package.json public metadata`);
    }
  }
}

export function applyWorkspaceDependencyDefaults(root: string, options: PackageTargetPolicyOptions = {}): void {
  const workspaceNames = new Set(getWorkspacePackages(root).map((pkg) => pkg.name));
  for (const pkg of listPackageJsonRecords(root)) {
    const changed = fixWorkspaceDependencyRanges(pkg.json, workspaceNames);
    if (changed) {
      writeJsonObject(pkg.packageJsonPath, pkg.json);
      console.log(`updated        ${pkg.path}/package.json workspace dependency ranges`);
    }
  }
  if (applyPackageTargetPolicy(root, options)) {
    console.log('updated        package Nx target policy');
  } else {
    console.log('unchanged      package Nx target policy');
  }
  if (applyWorkspaceBoundedTestTargetPolicy(root, options)) {
    console.log('updated        package test targets bounded execution policy');
  } else {
    console.log('unchanged      package test targets bounded execution policy');
  }
}

export function applyNxReleaseDefaults(root: string): void {
  if (applyReleaseConfigPolicy(root)) {
    console.log('updated        nx.json release config');
  } else {
    console.log('unchanged      nx.json release config');
  }
}

export function applyNxProjectNameDefaults(root: string): void {
  const rootPackage = requiredJsonObject(join(root, 'package.json'));
  const rootName = rootPackage.name;
  if (!rootName) {
    return;
  }
  for (const pkg of getWorkspacePackageManifests(root)) {
    const suggestedName = suggestNxProjectName(rootName, pkg.name);
    if (!suggestedName) {
      continue;
    }
    const nx = ensureNx(pkg.json);
    const changed = setNxName(nx, suggestedName);
    if (changed) {
      writeJsonObject(pkg.packageJsonPath, pkg.json);
      console.log(`updated        ${pkg.path}/package.json nx.name`);
    } else {
      console.log(`unchanged      ${pkg.path}/package.json nx.name`);
    }
  }
}

export function listValidCommitScopes(root: string): ReadonlySet<string> {
  return new Set([...listNxProjectNames(root), ...extraCommitScopes]);
}

export function listNxProjectNames(root: string): string[] {
  const rootPackage = readJsonObject(join(root, 'package.json'));
  const rootName = rootPackage?.name ?? null;
  const names: string[] = [];
  for (const pkg of getWorkspacePackageManifests(root)) {
    const configuredName = pkg.json.nx?.name;
    const suggestedName = rootName ? suggestNxProjectName(rootName, pkg.name) : null;
    if (configuredName) {
      names.push(configuredName);
    } else if (suggestedName) {
      names.push(suggestedName);
    }
  }
  return names;
}

export function validateRootPackagePolicy(root: string): number {
  const rootPackage = readJsonObject(join(root, 'package.json'));
  if (!rootPackage) {
    console.error('package.json not found or invalid');
    return 1;
  }
  let failures = 0;
  if (!rootPackage.name) {
    console.error('package.json must define name');
    failures++;
  }
  if (!rootPackage.license) {
    console.error('package.json must define repo-wide license');
    failures++;
  }
  if (!repositoryInfo(rootPackage)) {
    console.error('package.json must define repository.url');
    failures++;
  }
  failures += validateRootScripts(rootPackage);
  failures += validateRootNxScriptInference(rootPackage);
  failures += validateNxPatchPolicy(rootPackage);
  const packageManager = rootPackage.packageManager;
  if (!packageManager?.startsWith('bun@')) {
    console.error('package.json packageManager must use bun@<version>');
    failures++;
  }
  const bunVersion = packageManager?.startsWith('bun@') ? packageManager.slice('bun@'.length) : null;
  const typesBun = dependencyVersion(rootPackage, 'devDependencies', rootPackage.devDependencies, '@types/bun');
  const typesBunVersion = typesBun?.version;
  // `@types/bun` is published with a Bun release, and the shell's Bun can be ahead of the newest one (a canary, or a
  // release whose types are not out yet). Runtime sync then writes the newest published types, so an exact version
  // older than the Bun is right; a range, or types of a Bun newer than the shell's, is not.
  const exactVersion = /^\d+\.\d+\.\d+$/;
  if (
    !bunVersion ||
    !typesBunVersion ||
    !exactVersion.test(bunVersion) ||
    !exactVersion.test(typesBunVersion) ||
    Bun.semver.order(typesBunVersion, bunVersion) > 0
  ) {
    console.error(
      `package.json ${typesBun?.path ?? 'devDependencies.@types/bun'} must be an exact version no newer than the packageManager bun version`,
    );
    failures++;
  }
  const engines = rootPackage.engines;
  if (!engines?.node) {
    console.error('package.json engines.node must be defined');
    failures++;
  }
  return failures;
}

export function validateNxReleaseConfig(root: string): number {
  let failures = 0;
  for (const issue of checkWorkspaceConfigPolicy(root)) {
    console.error(issue.message);
    failures++;
  }
  for (const issue of checkReleaseConfigPolicy(root)) {
    console.error(issue.message);
    failures++;
  }
  return failures;
}

/**
 * A cached target with no `inputs` anywhere in its resolved configuration is hashed by Nx's native planner
 * over every file under its project root, whatever nx.json's `default` named input excludes: a README edit re-keyed
 * the project's tests and aggregates although `default` leaves Markdown out. Naming `default` (in the target, or in a
 * `targetDefaults` entry for its name) makes the planner honour the named input.
 */
export function validateExplicitTaskInputs(projects: readonly ProjectTargets[]): number {
  let failures = 0;
  for (const project of projects) {
    for (const target of [...project.targets].sort()) {
      if (project.targetCache?.get(target) !== true || project.targetInputs?.has(target) === true) continue;
      console.error(
        `${project.project}:${target}: cached target declares no inputs, so Nx hashes every file under its project root and ignores nx.json's default named input; declare its inputs, or give "${target}" a targetDefaults entry with "inputs": ["default", "^default"]`,
      );
      failures++;
    }
  }
  return failures;
}

/**
 * A target that a cached `nx:noop` aggregate runs from its own project states its `cache`. Nx caches a target only
 * when its configuration or a targetDefaults entry for its name says so, so a suite split under new target names
 * stops caching without a word: nx-plugin's and cli's Bun shards ran on every gate after their `test` became an
 * aggregate (0 cache hits in 8-9 gates each, one shard up to 849 s). An uncached member is
 * validateCacheOnlyAggregatesUncached's to judge; dependency (`^`) and cross-project edges are the other projects' own.
 */
export function validateAggregateMemberCache(projects: readonly ProjectTargets[]): number {
  let failures = 0;
  for (const project of projects) {
    for (const aggregate of [...project.targets].sort()) {
      if (project.targetCache?.get(aggregate) !== true || project.targetExecutors?.get(aggregate) !== 'nx:noop') {
        continue;
      }
      for (const member of project.localTargetDependencies?.get(aggregate) ?? []) {
        if (project.targetCache?.has(member) === true) continue;
        console.error(
          `${project.project}:${member}: the cached aggregate ${project.project}:${aggregate} runs it, but it states no "cache", so Nx never caches it and every run executes it again; state "cache": true with its inputs`,
        );
        failures++;
      }
    }
  }
  return failures;
}

/**
 * `"cache": false` belongs to an aggregate alone: `nx:noop`, or a target that runs nothing and only depends on others
 * (the owner's rule, 2026-10-30). Every target that runs something keys what it reads and writes, so a rerun with
 * unchanged inputs is a cache hit, and a miss is a missing declaration, never a feature. The reasons a target was left
 * uncached each have a declaration instead: a fetch keys on its lockfile, a long-running service is
 * `"continuous": true`, a measurement keys on the code and toolchain it measures, and the host state a target reads
 * is a runtime input. A target that deletes build state file by file (`clean`) has no place at all: build state is
 * removed whole (cowshed rm, mbx gc).
 */
export function validateCacheOnlyAggregatesUncached(projects: readonly ProjectTargets[]): number {
  let failures = 0;
  for (const project of projects) {
    for (const target of [...project.targets].sort()) {
      if (project.targetCache?.get(target) !== false) continue;
      const executor = project.targetExecutors?.get(target);
      const options = project.targetOptions?.get(target);
      const runs =
        executor !== undefined && executor !== 'nx:noop'
          ? executor
          : project.targetScripts?.has(target) === true
            ? 'nx:run-script'
            : options?.command !== undefined || options?.commands !== undefined
              ? 'nx:run-commands'
              : null;
      if (runs === null) continue;
      console.error(
        `${project.project}:${target}: "cache": false on a target that runs ${runs}; only an aggregate (nx:noop, or a target that runs nothing and only depends on others) is uncached. Declare the inputs and outputs of what it runs and cache it: a long-running service is "continuous": true, a fetch keys on its lockfile, and what it reads of the host is a runtime input`,
      );
      failures++;
    }
  }
  return failures;
}

export function validateNxProjectNames(root: string): number {
  const rootPackage = readJsonObject(join(root, 'package.json'));
  const rootName = rootPackage?.name ?? null;
  if (!rootName) {
    return 0;
  }
  let failures = 0;
  for (const pkg of getWorkspacePackageManifests(root)) {
    const suggestedName = suggestNxProjectName(rootName, pkg.name);
    if (!suggestedName) {
      continue;
    }
    const configuredName = pkg.json.nx?.name ?? null;
    if (configuredName !== suggestedName) {
      console.error(
        `${pkg.path}: package.json nx.name must be "${suggestedName}" so fix(${suggestedName}): maps to this project`,
      );
      failures++;
    }
  }
  if (failures === 0) {
    console.log('Nx project names are valid.');
  }
  return failures;
}

export function validatePublicTags(root: string): number {
  let failures = 0;
  for (const pkg of getWorkspacePackages(root)) {
    const hasPublicTag = pkg.tags.includes('npm:public');
    const hasPrivateTag = pkg.tags.includes('npm:private');
    if (pkg.private && (hasPublicTag || hasPrivateTag)) {
      console.error(
        `${pkg.path}: private package must not have a publishable nx tag (private:true means never publish, not publish privately)`,
      );
      failures++;
    }
    if (hasPublicTag && hasPrivateTag) {
      console.error(`${pkg.path}: package must not have both nx tags npm:public and npm:private`);
      failures++;
    }
  }
  if (failures > 0) {
    return failures;
  }
  console.log('Publishable npm tags are valid.');
  return 0;
}

const testFilePattern = /\.(test|spec)\.tsx?$/;

/** Directories that legitimately hold generated/vendored trees a test-file
 * scan must never descend into (cargo target/ alone holds 100k+ files). */
const testScanSkippedDirectories = new Set([
  'node_modules',
  'dist',
  'dist-test',
  'target',
  'coverage',
  'tmp',
  '.git',
  '.devenv',
  '.direnv',
  '.nx',
  '.cache',
  'build',
  'dist-types',
]);

/**
 * Every test file must live under the package's `src/`. The convention is
 * otherwise only encoded generatively — tsconfig.test.json includes are
 * `src/**` and the bounded bun-test targets run with cwd `<package>/src` —
 * so a test file anywhere else is neither typechecked nor executed, with no
 * diagnostic. This check turns that silent gap into a validation failure.
 */
export function validateTestFileLocations(root: string): number {
  let failures = 0;
  for (const pkg of getWorkspacePackages(root)) {
    for (const stray of strayTestFiles(join(root, pkg.path))) {
      console.error(
        `${pkg.projectName}: test file outside src/ is neither typechecked nor run by the bounded test targets: ${stray}`,
      );
      failures++;
    }
  }
  return failures;
}

/**
 * Every TypeScript source file of a package belongs to at most one of its checking tsconfigs: a file that both
 * `tsconfig.lib.json` and `tsconfig.test.json` include is type-checked twice, by `tsc-js`/`typecheck` and by
 * `typecheck-tests`. Each config resolves through TypeScript's own loader. The finding lives here rather than in graph
 * inference, so a consuming workspace whose configs still overlap keeps a project graph to fix them in.
 */
export function validateDisjointTsconfigs(root: string): number {
  let failures = 0;
  for (const pkg of getWorkspacePackages(root)) {
    const projectRoot = join(root, pkg.path);
    const libConfig = join(projectRoot, 'tsconfig.lib.json');
    const testConfig = join(projectRoot, 'tsconfig.test.json');
    if (!existsSync(libConfig) || !existsSync(testConfig)) continue;
    const overlap = tsconfigOverlap({
      projectName: pkg.projectName,
      projectRoot,
      libConfig: 'tsconfig.lib.json',
      testConfig: 'tsconfig.test.json',
      libFiles: resolveTsconfigFileNames(libConfig),
      testFiles: resolveTsconfigFileNames(testConfig),
    });
    if (overlap === undefined) continue;
    console.error(overlap.message);
    failures++;
  }
  return failures;
}

/**
 * No package may hold a `dist-test/` directory.
 *
 * `tsconfig.test.json` is `noEmit`, and the typecheck-test policy already refuses an
 * `outDir` of `dist-test` and a `tsBuildInfoFile` under it, so a `dist-test/` on disk
 * is either output from a configuration since corrected or something emitting outside
 * that policy. Neither is ignorable, because the cost is paid by readers rather than
 * by the emitter: the test loader's ignore list is a hardcoded set of directory NAMES
 * that holds `dist` and not `dist-test`, so every file underneath is walked and hashed
 * on each project load. `target/` reaching 50k files in one package is the same shape
 * at a size that already hurt. A gitignore entry cannot substitute for this check —
 * the loader walks the filesystem, not the index.
 */
export function validateNoStaleTestOutput(root: string): number {
  let failures = 0;
  for (const pkg of getWorkspacePackages(root)) {
    const relativeOutput = join(pkg.path, 'dist-test');
    let present = false;
    try {
      present = statSync(join(root, relativeOutput)).isDirectory();
    } catch {
      continue;
    }
    if (!present) continue;
    console.error(
      `${pkg.projectName}: ${relativeOutput}/ is walked and hashed on every project load because the loader's ignore list only skips the name "dist"; tsconfig.test.json is noEmit, so remove it: rm -rf ${relativeOutput}`,
    );
    failures++;
  }
  return failures;
}

/**
 * Concatenates every manifest and tsconfig the package owns, so wiring evidence is a
 * single searchable string: a path or include-glob the package names is its own.
 */
function wiredConfigText(packagePath: string): string {
  const parts: string[] = [];
  for (const entry of readdirSync(packagePath, { withFileTypes: true })) {
    if (!entry.isFile()) continue;
    if (entry.name === 'package.json' || (entry.name.startsWith('tsconfig') && entry.name.endsWith('.json'))) {
      try {
        parts.push(readFileSync(join(packagePath, entry.name), 'utf8'));
      } catch {
        // A manifest that cannot be read contributes no wiring evidence; the
        // file-level rules below still apply.
      }
    }
  }
  return parts.join('\n');
}

// A test file the package's own configuration already names is neither untyped nor
// unrun: verbatim mentions cover individually-wired suites, and `<dir>/**` covers a
// tsconfig include glob that pulls a whole directory into typecheck. Everything else
// outside src/ keeps the failure the check exists to produce.
function isWired(configText: string, relativePath: string): boolean {
  const posix = relativePath.split(sep).join('/');
  if (configText.includes(posix)) return true;
  if (!posix.includes('/')) {
    for (let dot = posix.indexOf('.'); dot !== -1; dot = posix.indexOf('.', dot + 1)) {
      if (configText.includes(`"*${posix.slice(dot)}"`)) return true;
    }
  }
  let dir = dirname(posix);
  while (dir !== '.') {
    if (configText.includes(`${dir}/**`)) return true;
    const parent = dirname(dir);
    if (parent === dir) break;
    dir = parent;
  }
  return false;
}

function hasOwnTsconfig(directory: string): boolean {
  try {
    for (const entry of readdirSync(directory, { withFileTypes: true })) {
      if (entry.isFile() && entry.name.startsWith('tsconfig') && entry.name.endsWith('.json')) {
        return true;
      }
    }
  } catch {
    return false;
  }
  return false;
}

function strayTestFiles(packagePath: string): string[] {
  const stray: string[] = [];
  const configText = wiredConfigText(packagePath);
  const walk = (directory: string): void => {
    let entries: Dirent[];
    try {
      entries = readdirSync(directory, { withFileTypes: true });
    } catch {
      return;
    }
    for (const entry of entries) {
      const path = join(directory, entry.name);
      if (entry.isDirectory()) {
        // Dot-directories are vendored or machine-local trees (.bun-pin, .runtime,
        // ...): not workspace sources, so their contents say nothing about which test
        // files this package owns.
        if (testScanSkippedDirectories.has(entry.name) || entry.name.startsWith('.')) {
          continue;
        }
        if (directory === packagePath && entry.name === 'src') {
          continue; // src/ is where tests belong.
        }
        // Established layout: top-level test/, tests/, and fixtures/ directories are
        // owned wholesale - the former two by these packages' tsconfig includes and
        // bun-test targets, fixtures because files named *.test.ts there are fixture
        // DATA compiled by gate harnesses, not suites. Retroactively failing them
        // would reclassify every existing suite as a regression without changing
        // what runs.
        if (
          entry.name === 'fixtures' ||
          (directory === packagePath && (entry.name === 'test' || entry.name === 'tests'))
        ) {
          continue;
        }
        // An owned project scope: a subdirectory with its own tsconfig*.json typechecks
        // what it includes, so the package deliberately made it a project of its own.
        if (hasOwnTsconfig(join(directory, entry.name))) {
          continue;
        }
        walk(path);
        continue;
      }
      if (entry.isFile() && testFilePattern.test(entry.name)) {
        const rel = relative(packagePath, path);
        if (isWired(configText, rel)) continue;
        stray.push(rel);
      }
    }
  };
  walk(packagePath);
  return stray;
}

export function validatePublicPackageMetadata(root: string): number {
  const rootPackage = readJsonObject(join(root, 'package.json'));
  const rootRepository = rootPackage ? repositoryInfo(rootPackage) : null;
  let failures = 0;
  for (const pkg of listPublicPackages(root)) {
    if (pkg.private) {
      console.error(`${pkg.path}: npm:public package must not be private`);
      failures++;
    }
    if (!pkg.json.license) {
      console.error(`${pkg.path}: public package must define license`);
      failures++;
    }
    const publishConfig = pkg.json.publishConfig;
    if (publishConfig?.access !== 'public') {
      console.error(`${pkg.path}: public package must define publishConfig.access = public`);
      failures++;
    }
    const repository =
      pkg.json.repository !== null && pkg.json.repository !== undefined && typeof pkg.json.repository !== 'string'
        ? pkg.json.repository
        : null;
    const packageRepository = packageRepositoryInfo(pkg);
    if (!packageRepository) {
      console.error(`${pkg.path}: public package must define repository.url`);
      failures++;
    }
    if (
      rootRepository &&
      packageRepository &&
      packageRepository.url !== rootRepository.url &&
      sameRepositoryAfterNormalization(packageRepository.url, rootRepository.url)
    ) {
      console.error(
        `${pkg.path}: repository.url refers to the root repository but is not an exact match. ` +
          `Use ${rootRepository.url}`,
      );
      failures++;
    }
    if (!repository?.type) {
      console.error(`${pkg.path}: public package must define repository.type`);
      failures++;
    }
    if (!repository || repository.directory !== pkg.path.replaceAll('\\', '/')) {
      console.error(`${pkg.path}: public package repository.directory must be ${pkg.path.replaceAll('\\', '/')}`);
      failures++;
    }
    if (!Array.isArray(pkg.json.files)) {
      console.error(`${pkg.path}: public package must define files`);
      failures++;
    }
    const hasBin =
      typeof pkg.json.bin === 'string' ||
      (pkg.json.bin !== null && pkg.json.bin !== undefined && typeof pkg.json.bin === 'object');
    if (!isPackageExportMap(pkg.json.exports) && !hasBin) {
      console.error(`${pkg.path}: public package must define exports or bin`);
      failures++;
    }
    if (typeof pkg.json.types !== 'string' && !hasBin) {
      console.error(`${pkg.path}: public library package must define types`);
      failures++;
    }
  }
  return failures;
}

export function validateWorkspaceDependencies(root: string, options: PackageTargetPolicyOptions = {}): number {
  let failures = 0;
  failures += validateCiSkipTags(root, options);
  failures += validateCargoCrossLintTargets(root, options);
  const workspacePackages = getWorkspacePackages(root);
  const workspaceByName = new Map(workspacePackages.map((pkg) => [pkg.name, pkg]));
  const publishableNames = new Set(listPublishablePackages(root).map((pkg) => pkg.name));
  for (const pkg of listPackageJsonRecords(root)) {
    for (const field of workspaceDependencyFields) {
      const dependencies = pkg.json[field];
      if (!dependencies) {
        continue;
      }
      for (const [name, range] of Object.entries(dependencies)) {
        const depPkg = workspaceByName.get(name);
        if (depPkg !== undefined && range !== 'workspace:*') {
          console.error(`${pkg.path}: ${field}.${name} must use workspace:*`);
          failures++;
        }
        // A shipped package's runtime dependency must ship through the same
        // release (or be a private dist:internal leaf bundled into dist/ at pack
        // time via dependencies), or every publish pins whatever someone once
        // pushed by hand.
        if (
          field !== 'devDependencies' &&
          publishableNames.has(pkg.name) &&
          depPkg !== undefined &&
          !publishableNames.has(name) &&
          !(field === 'dependencies' && isDistInternalPackage(depPkg))
        ) {
          console.error(
            `${pkg.path}: ${field}.${name} is a workspace package the release never publishes (no npm:public/npm:private/dist:internal tag); tag it, or drop the dependency.`,
          );
          failures++;
        }
      }
    }
  }
  for (const issue of checkPackageTargetPolicy(root, options)) {
    console.error(`${issue.path}: ${issue.message}`);
    failures++;
  }
  for (const issue of checkTypecheckTestPolicy(root)) {
    console.error(`${issue.path}: ${issue.message}`);
    failures++;
  }
  for (const issue of checkWorkspaceBoundedTestTargetPolicy(root, options)) {
    console.error(`${issue.path}: ${issue.message}`);
    failures++;
  }
  for (const issue of checkWorkspaceCargoTestReachabilityPolicy(root, options)) {
    console.error(`${issue.path}: ${issue.message}`);
    failures++;
  }
  if (failures === 0) {
    console.log('Workspace dependency policy is valid.');
  }
  return failures;
}

const ciSkipTagPrefix = 'ci:skip:';
const invalidCiSkipTargetSyntax = /[,*?[\]{}]/;

function validateCiSkipTags(root: string, options: PackageTargetPolicyOptions): number {
  let failures = 0;
  for (const pkg of getWorkspacePackages(root)) {
    const resolved = options.resolvedTargetsByProject?.get(pkg.projectName);
    const resolvedTargets = resolved && 'targets' in resolved ? resolved.targets : resolved;
    for (const tag of pkg.tags) {
      if (tag !== 'ci:skip' && !tag.startsWith(ciSkipTagPrefix)) {
        continue;
      }
      const target = tag.startsWith(ciSkipTagPrefix) ? tag.slice(ciSkipTagPrefix.length) : '';
      if (!target || invalidCiSkipTargetSyntax.test(target)) {
        console.error(`${pkg.path}: nx tag ${tag} must use ci:skip:<target> with one exact Nx target name`);
        failures++;
        continue;
      }
      if (resolvedTargets && !resolvedTargets.has(target)) {
        console.error(`${pkg.path}: nx tag ${tag} names missing Nx target ${target}`);
        failures++;
      }
    }
  }
  return failures;
}

/**
 * Every Cargo workspace must carry the Linux cross-lint target — once, at the
 * project beside its manifest. The plugin infers it there because
 * `cargo clippy --workspace` already lints every member, so member crates
 * carry only the per-crate `cargo-lint-*` targets feeding the `cargo-lint`
 * aggregate, never their own cross target: re-linting the same workspace once
 * per child would only recompile it.
 *
 * An absence therefore means different things by ownership, and the fix
 * differs too: a workspace root missing its own cross target lost the check
 * for the whole workspace (declared away, stale plugin, or no longer
 * recognised as a workspace), while a member whose covering workspace lost it
 * is uncovered from above. Both are reported rather than repaired: guessing
 * would hide which cause applies. A member covered by its owner's cross
 * target passes — demanding a local one could never pass, since inference
 * never creates it.
 *
 * Keyed off `cargo-lint`, the sibling target inferred from the same
 * `[workspace]` Cargo.toml, so this check needs no second opinion about what
 * a Rust project is. The `[workspace]` discriminator is the same one target
 * inference uses.
 */
function validateCargoCrossLintTargets(root: string, options: PackageTargetPolicyOptions): number {
  const resolvedByProject = options.resolvedTargetsByProject;
  // Owner project per repo-relative directory, repository root included: the
  // project beside a Cargo workspace manifest owns that workspace's checks.
  const projectByDir = new Map<string, string>();
  for (const record of listPackageJsonRecords(root)) {
    if (!projectByDir.has(record.path)) {
      projectByDir.set(record.path, record.projectName);
    }
  }
  let failures = 0;
  for (const pkg of getWorkspacePackages(root)) {
    const resolved = resolvedByProject?.get(pkg.projectName);
    const resolvedTargets = resolved && 'targets' in resolved ? resolved.targets : resolved;
    if (!resolvedTargets?.has('cargo-lint') || resolvedTargets.has(CARGO_CROSS_LINT_TARGET)) {
      continue;
    }
    const ownerDir = nearestCargoWorkspaceDir(root, pkg.path);
    const owner = ownerDir === null ? undefined : projectByDir.get(ownerDir);
    const ownerResolved = owner === undefined ? undefined : resolvedByProject?.get(owner);
    const ownerTargets = ownerResolved && 'targets' in ownerResolved ? ownerResolved.targets : ownerResolved;
    if (ownerDir !== null && ownerDir !== pkg.path && ownerTargets?.has(CARGO_CROSS_LINT_TARGET)) {
      continue;
    }
    console.error(
      ownerDir !== null && ownerDir !== pkg.path
        ? `${pkg.path}: no ${CARGO_CROSS_LINT_TARGET} covers this Cargo member: its workspace at ` +
            `${ownerDir === '.' ? 'the repository root' : ownerDir} carries none, so its Linux arm is never compiled. ` +
            `Restore the workspace owner's ${CARGO_CROSS_LINT_TARGET} instead of adding one here: inference owns the workspace check once at its root.`
        : `${pkg.path}: Cargo workspace has cargo-lint but no ${CARGO_CROSS_LINT_TARGET}, so its Linux arm is never compiled. ` +
            `Remove any local ${CARGO_CROSS_LINT_TARGET} override, or rebuild @smoothbricks/nx-plugin if it is stale.`,
    );
    failures++;
  }
  return failures;
}

const CARGO_WORKSPACE_PATTERN = /^\s*\[workspace\]/m;

/**
 * Nearest ancestor of `packageDir` — itself first, repository root last —
 * owning a Cargo workspace manifest. Null when no Cargo workspace covers the
 * package at all.
 */
function nearestCargoWorkspaceDir(root: string, packageDir: string): string | null {
  let dir = packageDir;
  for (;;) {
    let text: string;
    try {
      text = readFileSync(join(root, dir, 'Cargo.toml'), 'utf-8');
    } catch {
      text = '';
    }
    if (CARGO_WORKSPACE_PATTERN.test(text)) {
      return dir;
    }
    if (dir === '.') {
      return null;
    }
    const parent = dirname(dir);
    dir = parent === '' ? '.' : parent;
  }
}

// ---------------------------------------------------------------------------
// Helpers kept in CLI (not Nx-specific)
// ---------------------------------------------------------------------------

function fixWorkspaceDependencyRanges(pkg: PackageJson, workspaceNames: Set<string>): boolean {
  let changed = false;
  for (const field of workspaceDependencyFields) {
    const dependencies = pkg[field];
    if (!dependencies) {
      continue;
    }
    for (const name of Object.keys(dependencies)) {
      if (workspaceNames.has(name) && dependencies[name] !== 'workspace:*') {
        dependencies[name] = 'workspace:*';
        changed = true;
      }
    }
  }
  return changed;
}

function validateRootScripts(rootPackage: PackageJson): number {
  const scripts = rootPackage.scripts;
  let failures = 0;
  for (const [name, command] of Object.entries(rootScriptPolicy)) {
    if (scripts?.[name] !== command) {
      console.error(`package.json scripts.${name} must be ${command}`);
      failures++;
    }
  }
  for (const [name, managed] of retiredRootScripts) {
    const command = scripts?.[name];
    if (typeof command === 'string' && managed.test(command)) {
      console.error(
        `package.json scripts.${name} runs the retired clean target; run smoo monorepo update to remove it`,
      );
      failures++;
    }
  }
  if (scripts && !recordKeysAreSorted(scripts)) {
    console.error(
      'package.json scripts must be sorted alphabetically so root command policy stays stable across fixes.',
    );
    failures++;
  }
  return failures;
}

function validateRootNxScriptInference(rootPackage: PackageJson): number {
  const includedScripts = rootPackage.nx?.includedScripts;
  if (Array.isArray(includedScripts) && includedScripts.length === 0) {
    return 0;
  }
  console.error('package.json nx.includedScripts must be [] so root scripts do not become recursive Nx targets.');
  return 1;
}

function validateNxPatchPolicy(rootPackage: PackageJson): number {
  let failures = 0;
  const externalRunner = rootPackage.smoo?.taskRunner === 'external';
  const patches = rootPackage.patchedDependencies ?? {};
  if (!externalRunner) {
    if (rootPackage.overrides?.nx !== managedNxPatch.version) {
      console.error(`package.json overrides.nx must be ${managedNxPatch.version}; run smoo monorepo update`);
      failures++;
    }
    if (patches[managedNxPatch.key] !== managedNxPatch.path) {
      console.error(
        `package.json patchedDependencies.${managedNxPatch.key} must be ${managedNxPatch.path}; run smoo monorepo update`,
      );
      failures++;
    }
  }
  for (const key of Object.keys(patches)) {
    if (key.startsWith('nx@') && key !== managedNxPatch.key) {
      console.error(`package.json patchedDependencies.${key} is obsolete; run smoo monorepo update`);
      failures++;
    }
  }
  if (rootPackage.smoo?.developerLinks && Object.hasOwn(rootPackage.smoo.developerLinks, 'nx')) {
    console.error(
      'package.json smoo.developerLinks.nx is obsolete: the consumer lockfile and patch own Nx; run smoo monorepo update',
    );
    failures++;
  }
  return failures;
}

function suggestNxProjectName(rootPackageName: string, packageName: string): string | null {
  const rootScope = npmScope(rootPackageName);
  if (!rootScope || npmScope(packageName) !== rootScope) {
    return null;
  }
  return unscopedPackageName(packageName);
}

function npmScope(packageName: string): string | null {
  const match = /^(@[^/]+)\//.exec(packageName);
  return match?.[1] ?? null;
}

function unscopedPackageName(packageName: string): string {
  return packageName.startsWith('@') ? packageName.slice(packageName.indexOf('/') + 1) : packageName;
}

function recordKeysAreSorted(record: StringMap): boolean {
  const keys = Object.keys(record);
  return keys.every((key, index) => index === 0 || (keys[index - 1] ?? '') <= key);
}

function sortRecordInPlace(record: StringMap): boolean {
  if (recordKeysAreSorted(record)) {
    return false;
  }
  const entries = Object.entries(record).sort(([a], [b]) => a.localeCompare(b));
  for (const key of Object.keys(record)) {
    delete record[key];
  }
  for (const [key, value] of entries) {
    record[key] = value;
  }
  return true;
}

function isPackageExportMap(value: PackageExports): value is PackageExportMap {
  return value !== null && value !== undefined && typeof value === 'object';
}
function normalizeExportConditionOrder(value: PackageExports): boolean {
  if (!isPackageExportMap(value)) {
    return false;
  }
  let changed = false;
  for (const child of Object.values(value)) {
    changed = normalizeExportConditionOrder(child) || changed;
  }
  const keys = Object.keys(value);
  if (keys.some((key) => key.startsWith('.'))) {
    return changed;
  }
  if (!keys.includes('scriptc') && !keys.includes('types') && !keys.includes('default')) {
    return changed;
  }
  const ordered = [
    ...(keys.includes('scriptc') ? ['scriptc'] : []),
    ...(keys.includes('types') ? ['types'] : []),
    ...keys.filter((key) => key !== 'scriptc' && key !== 'types' && key !== 'default'),
    ...(keys.includes('default') ? ['default'] : []),
  ];
  if (keys.join('\n') === ordered.join('\n')) {
    return changed;
  }
  const entries = new Map(keys.map((key) => [key, value[key]]));
  for (const key of keys) {
    delete value[key];
  }
  for (const key of ordered) {
    value[key] = entries.get(key);
  }
  return true;
}

function hasDevelopmentSourceExport(value: PackageExports): boolean {
  if (!isPackageExportMap(value)) {
    return false;
  }
  for (const [key, child] of Object.entries(value)) {
    if ((key === 'development' || key === 'bun') && typeof child === 'string' && child.startsWith('./src/')) {
      return true;
    }
    if (hasDevelopmentSourceExport(child)) {
      return true;
    }
  }
  return false;
}

function addFileEntry(pkg: PackageJson, entry: string): boolean {
  const files = pkg.files;
  if (!Array.isArray(files) || files.includes(entry)) {
    return false;
  }
  const firstNegated = files.findIndex((file) => file.startsWith('!'));
  if (firstNegated === -1) {
    files.push(entry);
  } else {
    files.splice(firstNegated, 0, entry);
  }
  return true;
}
