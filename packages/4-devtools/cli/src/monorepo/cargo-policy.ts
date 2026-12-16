import { spawnSync } from 'node:child_process';
import { type Dirent, existsSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from 'node:path';
import {
  CARGO_DEV_PROFILE_REQUIREMENTS,
  type CargoLocalProfile,
  cargoProfileAssignment,
  type CargoProfileScope,
  cargoProfileTable,
} from '@smoothbricks/nx-plugin/cargo-dev-profile';
import {
  CARGO_TOOLCHAIN_NAMED_INPUT,
  carriesCargoToolchain,
  type ReachedInput,
} from '@smoothbricks/nx-plugin/cargo-toolchain-policy';
import {
  cargoCrossTestArchiveTargetName,
  goCrossTestBuildTargetName,
} from '@smoothbricks/nx-plugin/cross-check-policy';
import { carriesGoToolchain, GO_TOOLCHAIN_NAMED_INPUT } from '@smoothbricks/nx-plugin/go-toolchain-policy';
import typia from 'typia';
import { type NxJson, type NxTargetOptions, parseNxJsonText, parsePackageJsonText } from '../lib/json.js';
import type { ProjectTargets } from '../nx/index.js';

type CargoProfileValue = boolean | number | string;

interface CargoProfileSettings {
  inherits?: string;
  incremental?: boolean;
  debug?: CargoProfileValue;
  'split-debuginfo'?: string;
  'trim-paths'?: boolean | string | string[];
}

interface CargoProfile extends CargoProfileSettings {
  package?: Record<string, CargoProfileSettings>;
  'build-override'?: CargoProfileSettings;
}

interface CargoManifest {
  workspace?: {
    members?: string[];
    exclude?: string[];
  };
  package?: {
    name?: string;
    workspace?: string | boolean;
  };
  profile?: Record<string, CargoProfile>;
  // Only the KEYS matter here: a workspace-hack is wired in by name, and every
  // dependency spelling — string, table, inherited — carries the same key.
  dependencies?: Record<string, unknown>;
  'dev-dependencies'?: Record<string, unknown>;
  'build-dependencies'?: Record<string, unknown>;
}

interface CargoConfigTarget {
  linker?: string;
  rustflags?: string[] | string;
}

interface CargoConfigEnvObject {
  value?: string;
  relative?: boolean;
  force?: boolean;
}

interface CargoConfig {
  build?: {
    'target-dir'?: string;
    rustflags?: string[] | string;
    incremental?: boolean;
  };
  target?: Record<string, CargoConfigTarget>;
  host?: CargoConfigTarget;
  env?: Record<string, string | CargoConfigEnvObject>;
  resolver?: {
    'feature-unification'?: string;
  };
  unstable?: {
    'feature-unification'?: boolean;
  };
}

interface RustToolchainFile {
  toolchain?: {
    channel?: string;
  };
}

interface HakariConfig {
  'hakari-package'?: string;
}

interface LoadedManifest {
  path: string;
  directory: string;
  manifest: CargoManifest;
}

interface LoadedConfig {
  path: string;
  config: CargoConfig;
}

// smoo-lint-ignore NO-TYPIA-ON-OPEN-BAG -- Cargo.toml dependency values can be arbitrary string/table/inherited TOML
const validateCargoManifest = typia.createValidate<CargoManifest>();
const validateCargoConfig = typia.createValidate<CargoConfig>();
const validateRustToolchainFile = typia.createValidate<RustToolchainFile>();
const validateHakariConfig = typia.createValidate<HakariConfig>();

/**
 * The one command this policy shells out to, behind a seam. `cargo hakari
 * verify` is the only authority on whether a generated workspace-hack still
 * unifies what the workspace resolves today; nothing in these files can answer
 * that. Tests supply their own so the policy stays runnable without the binary.
 */
export interface CargoHakariShell {
  run(directory: string, args: readonly string[]): { code: number; output: string; missing: boolean };
}

const defaultHakariShell: CargoHakariShell = {
  run(directory, args) {
    // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: cargo hakari resolves the workspace and may wait on Cargo's package-cache lock behind another cargo, which it names on stderr; that cargo's end, or the operator's interrupt, ends the wait
    const result = spawnSync('cargo', ['hakari', ...args], { cwd: directory, encoding: 'utf8' });
    const output = `${result.stdout ?? ''}${result.stderr ?? ''}`.trim();
    // cargo itself exists; a missing subcommand is cargo's own error, not ENOENT.
    const missing =
      (result.error as NodeJS.ErrnoException | undefined)?.code === 'ENOENT' || output.includes('no such command');
    return { code: result.status ?? 1, output, missing };
  },
};

/** Cargo's nightly-only workspace feature unification, and the config that turns it on. */
const RESOLVER_UNIFICATION_BLOCK = [
  '# One feature resolution for the whole workspace. Without it every per-crate',
  '# cargo invocation resolves features for its own selection, so one shared',
  '# dependency is compiled once per selection and no warm target directory is',
  '# reused across crates. Requires the nightly channel the managed devenv',
  '# module pins; on a stable toolchain a cargo-hakari workspace-hack does the',
  '# same job. Both keys are needed: cargo ignores [resolver] without the',
  '# [unstable] opt-in.',
  '[unstable]',
  'feature-unification = true',
  '',
  '[resolver]',
  'feature-unification = "workspace"',
].join('\n');

const SKIPPED_DIRECTORY_NAMES = new Set([
  'node_modules',
  'target',
  '.git',
  'dist',
  '.devenv',
  '.direnv',
  '.venv',
  '.cache',
  '.nx',
]);

const ABSOLUTE_PATH = /\/(?:[A-Za-z0-9._~+@%,-]+(?:\/[A-Za-z0-9._~+@%,-]*)*)/g;
const CARGO_INCREMENTAL_ASSIGNMENT = /\bCARGO_INCREMENTAL\s*(?:=|:=|:)/;
const MANIFEST_DIRECTORY_MACRO = /(?<![\w])(?:option_)?env!\(\s*"CARGO_MANIFEST_DIR"\s*\)/g;
const CARGO_POLICY_IGNORE_MARKER = '# smoo-cargo-policy: ignore';

function report(path: string, message: string): number {
  console.error(`${path}: ${message}`);
  return 1;
}

function isSkippedDirectory(name: string): boolean {
  return SKIPPED_DIRECTORY_NAMES.has(name) || name.startsWith('.');
}
function pathWithin(directory: string, path: string): boolean {
  const relativePath = relative(directory, path);
  return (
    relativePath === '' || (relativePath !== '..' && !relativePath.startsWith(`..${sep}`) && !isAbsolute(relativePath))
  );
}

function discoverIgnoredSubtrees(manifestPaths: string[]): string[] {
  const ignoredDirectories: string[] = [];
  for (const path of manifestPaths) {
    try {
      if (!readFileSync(path, 'utf8').includes(CARGO_POLICY_IGNORE_MARKER)) {
        continue;
      }
    } catch {
      continue;
    }
    const directory = dirname(path);
    if (ignoredDirectories.some((ignored) => pathWithin(ignored, directory))) {
      continue;
    }
    ignoredDirectories.push(directory);
    console.error(
      `${path}: Cargo cache policy skips this manifest and its subtree because of ${CARGO_POLICY_IGNORE_MARKER}; fix the exception by removing the marker when the tree should be linted.`,
    );
  }
  return ignoredDirectories;
}

function filterIgnoredPaths(paths: string[], ignoredDirectories: string[]): string[] {
  return paths.filter((path) => !ignoredDirectories.some((ignored) => pathWithin(ignored, path)));
}

/** Walk repository-owned files without descending into generated, dependency, or hidden trees. */
function discoverFiles(root: string, matches: (name: string) => boolean): string[] {
  const files: string[] = [];

  function visit(directory: string): void {
    for (const entry of readdirSync(directory, { withFileTypes: true })) {
      const path = join(directory, entry.name);
      if (entry.isDirectory()) {
        // `.cargo` is hidden by convention but its config is explicitly part of the policy.
        if (entry.name === '.cargo') {
          const configPath = join(path, 'config.toml');
          if (matches('config.toml') && existsSync(configPath)) {
            files.push(configPath);
          }
          continue;
        }
        if (!isSkippedDirectory(entry.name)) {
          visit(path);
        }
        continue;
      }
      if (entry.isFile() && matches(entry.name)) {
        files.push(path);
      }
    }
  }

  visit(root);
  files.sort();
  return files;
}

function discoverWorkflowFiles(root: string): string[] {
  const directory = join(root, '.github', 'workflows');
  let entries: Dirent[];
  try {
    entries = readdirSync(directory, { withFileTypes: true });
  } catch {
    return [];
  }
  return entries
    .filter((entry) => entry.isFile() && entry.name.endsWith('.yml'))
    .map((entry) => join(directory, entry.name))
    .sort();
}

function loadManifest(path: string): CargoManifest | null {
  try {
    const parsed: unknown = Bun.TOML.parse(readFileSync(path, 'utf8'));
    const validation = validateCargoManifest(parsed);
    if (!validation.success) {
      report(path, 'is not a valid Cargo manifest; fix the TOML shape before relying on Cargo cache policy');
      return null;
    }
    return validation.data;
  } catch {
    report(path, 'cannot be parsed as Cargo.toml; fix the TOML syntax before relying on Cargo cache policy');
    return null;
  }
}

function loadConfig(path: string): CargoConfig | null {
  try {
    const parsed: unknown = Bun.TOML.parse(readFileSync(path, 'utf8'));
    const validation = validateCargoConfig(parsed);
    if (!validation.success) {
      report(path, 'is not a valid Cargo config; fix the TOML shape before relying on Cargo cache policy');
      return null;
    }
    return validation.data;
  } catch {
    report(path, 'cannot be parsed as Cargo config; fix the TOML syntax before relying on Cargo cache policy');
    return null;
  }
}

function globRegExp(pattern: string): RegExp {
  const normalized = pattern.replaceAll('\\', '/').replace(/^\.\//, '').replace(/\/$/, '');
  let source = '^';
  for (let index = 0; index < normalized.length; index += 1) {
    const character = normalized[index];
    if (character === '*') {
      if (normalized[index + 1] === '*') {
        source += '.*';
        index += 1;
      } else {
        source += '[^/]*';
      }
    } else if (character === '?') {
      source += '[^/]';
    } else {
      source += character.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    }
  }
  return new RegExp(`${source}$`);
}

function workspaceContains(root: LoadedManifest, member: LoadedManifest): boolean {
  if (root.directory === member.directory) {
    return false;
  }
  const memberPath = relative(root.directory, member.directory).split(sep).join('/');
  if (memberPath === '' || memberPath === '..' || memberPath.startsWith('../')) {
    return false;
  }
  const members = root.manifest.workspace?.members ?? [];
  const excludes = root.manifest.workspace?.exclude ?? [];
  if (!members.some((pattern) => globRegExp(pattern).test(memberPath))) {
    return false;
  }
  return !excludes.some((pattern) => globRegExp(pattern).test(memberPath));
}

/**
 * The channel that will actually compile this repository.
 *
 * The managed devenv module wins when it exists: devenv resolves the toolchain
 * through rust-overlay and ignores `rust-toolchain.toml` unless
 * `languages.rust.toolchainFile` names it, so a rust-toolchain file beside that
 * module is decoration. Without the module, rustup's file is the answer. With
 * neither, stable is the safe verdict: it is the channel on which the nightly
 * resolver keys silently do nothing.
 */
function isNightlyToolchain(repositoryRoot: string, workspaceDirectory: string): boolean {
  const devenvModule = join(repositoryRoot, 'tooling/direnv/devenv.smoo.nix');
  if (existsSync(devenvModule)) {
    const text = readFileSync(devenvModule, 'utf8');
    const rustIndex = text.indexOf('languages.rust');
    const channel = rustIndex === -1 ? null : /channel\s*=\s*"([^"]+)"/.exec(text.slice(rustIndex))?.[1];
    return channel?.startsWith('nightly') === true;
  }
  for (const directory of [workspaceDirectory, repositoryRoot]) {
    const path = join(directory, 'rust-toolchain.toml');
    if (!existsSync(path)) {
      continue;
    }
    try {
      const validation = validateRustToolchainFile(Bun.TOML.parse(readFileSync(path, 'utf8')));
      return validation.success && validation.data.toolchain?.channel?.startsWith('nightly') === true;
    } catch {
      return false;
    }
  }
  return false;
}

/**
 * Cargo merges `.cargo/config.toml` from the invocation directory upward, with
 * the deepest file winning. Only the configs at or above the workspace root can
 * govern a command run there, so the effective value is the deepest of those.
 */
function effectiveConfigValue<T>(
  configs: LoadedConfig[],
  workspaceDirectory: string,
  read: (config: CargoConfig) => T | undefined,
): T | undefined {
  let deepest: { directory: string; value: T } | null = null;
  for (const loaded of configs) {
    const directory = dirname(dirname(loaded.path));
    if (!pathWithin(directory, workspaceDirectory)) {
      continue;
    }
    const value = read(loaded.config);
    if (value === undefined) {
      continue;
    }
    if (deepest === null || directory.length > deepest.directory.length) {
      deepest = { directory, value };
    }
  }
  return deepest?.value;
}

function workspaceCrates(root: LoadedManifest, manifests: LoadedManifest[]): LoadedManifest[] {
  const members = manifests.filter((manifest) => workspaceContains(root, manifest));
  return root.manifest.package === undefined ? members : [root, ...members];
}

const FEATURE_UNIFICATION_FIX = 'Run: smoo monorepo update';

/**
 * A workspace of two or more crates must resolve features ONCE for all of them.
 *
 * Without that, every per-crate cargo invocation resolves features for its own
 * selection, and one shared dependency is compiled once per selection: the same
 * `nx run cargo-test-<crate>` that should reuse a warm target directory rebuilds
 * its half of the graph instead. Cargo's own mechanism is nightly-only, so a
 * stable toolchain reaches the identical result through a cargo-hakari
 * workspace-hack — a generated crate that depends on the union of features, which
 * every member then depends on.
 *
 * One crate needs neither: there is only one selection to unify.
 */
function featureUnificationPolicy(
  repositoryRoot: string,
  workspaceRoots: LoadedManifest[],
  manifests: LoadedManifest[],
  configs: LoadedConfig[],
  shell: CargoHakariShell,
): number {
  let failures = 0;
  for (const root of workspaceRoots) {
    const crates = workspaceCrates(root, manifests);
    if (crates.length < 2) {
      continue;
    }
    const nightly = isNightlyToolchain(repositoryRoot, root.directory);
    const resolver = effectiveConfigValue(
      configs,
      root.directory,
      (config) => config.resolver?.['feature-unification'],
    );
    const unstable = effectiveConfigValue(
      configs,
      root.directory,
      (config) => config.unstable?.['feature-unification'],
    );
    if (nightly && resolver === 'workspace') {
      if (unstable !== true) {
        failures += report(
          join(root.directory, '.cargo/config.toml'),
          'sets [resolver] feature-unification = "workspace" without [unstable] feature-unification = true, ' +
            `so cargo ignores it and every crate still resolves features on its own. ${FEATURE_UNIFICATION_FIX}`,
        );
      }
      continue;
    }
    if (existsSync(join(root.directory, '.config/hakari.toml'))) {
      failures += hakariWorkspaceHackPolicy(root, crates, shell);
      continue;
    }
    failures += report(
      root.path,
      `workspace of ${crates.length} crates has no workspace-wide feature unification: ${
        nightly
          ? 'add [unstable] feature-unification = true and [resolver] feature-unification = "workspace" to .cargo/config.toml'
          : 'the [resolver] feature-unification key needs the nightly channel, so this stable toolchain needs a ' +
            'cargo-hakari workspace-hack (.config/hakari.toml)'
      }. Every per-crate cargo invocation otherwise recompiles the shared graph for its own feature selection. ${FEATURE_UNIFICATION_FIX}`,
    );
  }
  return failures;
}

function hakariWorkspaceHackPolicy(root: LoadedManifest, crates: LoadedManifest[], shell: CargoHakariShell): number {
  const configPath = join(root.directory, '.config/hakari.toml');
  let hackName: string | undefined;
  try {
    const validation = validateHakariConfig(Bun.TOML.parse(readFileSync(configPath, 'utf8')));
    hackName = validation.success ? validation.data['hakari-package'] : undefined;
  } catch {
    hackName = undefined;
  }
  if (hackName === undefined || hackName.length === 0) {
    return report(configPath, `must declare hakari-package = "<crate>". ${FEATURE_UNIFICATION_FIX}`);
  }
  const hack = crates.find((crate) => crate.manifest.package?.name === hackName);
  if (hack === undefined) {
    return report(
      configPath,
      `names hakari-package "${hackName}", which is not a member of this workspace. ${FEATURE_UNIFICATION_FIX}`,
    );
  }
  const unwired = crates
    .filter((crate) => crate !== hack)
    .filter(
      (crate) =>
        ![crate.manifest.dependencies, crate.manifest['dev-dependencies'], crate.manifest['build-dependencies']].some(
          (table) => table !== undefined && hackName in table,
        ),
    )
    .map((crate) => crate.manifest.package?.name ?? crate.path);
  if (unwired.length > 0) {
    return report(
      root.path,
      `these crates do not depend on "${hackName}", so cargo-hakari cannot unify their features: ` +
        `${unwired.join(', ')}. ${FEATURE_UNIFICATION_FIX}`,
    );
  }
  const verify = shell.run(root.directory, ['verify']);
  if (verify.missing) {
    return report(
      configPath,
      'needs cargo-hakari, which is not installed; the managed devenv module provides it — reload the shell (direnv reload).',
    );
  }
  if (verify.code !== 0) {
    return report(
      root.path,
      `cargo hakari verify rejected the workspace-hack: ${verify.output || 'no output'}. ${FEATURE_UNIFICATION_FIX}`,
    );
  }
  return 0;
}

function isWorkspaceMember(manifest: LoadedManifest, workspaceRoots: LoadedManifest[]): boolean {
  if (manifest.manifest.package?.workspace !== undefined) {
    return true;
  }
  return workspaceRoots.some((workspaceRoot) => workspaceContains(workspaceRoot, manifest));
}

function reportManifestPolicy(manifests: LoadedManifest[], workspaceRoots: LoadedManifest[]): number {
  let failures = 0;
  for (const loaded of manifests) {
    const { manifest } = loaded;
    if (manifest.profile !== undefined) {
      if (isWorkspaceMember(loaded, workspaceRoots)) {
        failures += report(
          loaded.path,
          'contains [profile.*] settings in a workspace member, but Cargo ignores profile tables outside the effective workspace root. Fix it by moving the profile table to the workspace root.',
        );
      }
    }
  }
  return failures;
}

/** Cargo's spellings of one debuginfo level, so `0`, `false` and `"none"` compare equal. */
function debugLevel(value: CargoProfileValue): string {
  switch (value) {
    case 0:
    case false:
    case 'none':
      return 'none';
    case 1:
    case 'limited':
      return 'limited';
    case 2:
    case true:
    case 'full':
      return 'full';
    default:
      return String(value);
  }
}

function profileSettings(
  profiles: CargoManifest['profile'],
  profile: CargoLocalProfile,
  scope: CargoProfileScope,
): CargoProfileSettings | undefined {
  const table = profiles?.[profile];
  switch (scope) {
    case 'members':
      return table;
    case 'dependencies':
      return table?.package?.['*'];
    case 'build-override':
      return table?.['build-override'];
  }
}

/**
 * Every workspace root carries the dev and debugging profiles the generator
 * writes. Profiles live only at the root, so a root without them leaves every
 * member on Cargo's defaults: full DWARF for every dependency, and units that
 * split between build scripts and ordinary code. No opt-out: the requirements
 * are what the dev loop measured, not a preference.
 */
function devProfilePolicy(workspaceRoots: LoadedManifest[]): number {
  let failures = 0;
  for (const root of workspaceRoots) {
    const profiles = root.manifest.profile;
    for (const requirement of CARGO_DEV_PROFILE_REQUIREMENTS) {
      const actual = profileSettings(profiles, requirement.profile, requirement.scope)?.[requirement.key];
      if (
        actual !== undefined &&
        (requirement.key === 'debug'
          ? debugLevel(actual) === debugLevel(requirement.value)
          : actual === requirement.value)
      ) {
        continue;
      }
      const table = cargoProfileTable(requirement.profile, requirement.scope);
      const found = actual === undefined ? 'is missing' : `is ${JSON.stringify(actual)}`;
      failures += report(
        root.path,
        `[${table}] ${requirement.key} ${found}. ${requirement.why} Fix it with:\n[${table}]\n${cargoProfileAssignment(requirement)}`,
      );
    }
    if (profiles?.dev?.incremental === false) {
      failures += report(
        root.path,
        '[profile.dev] sets incremental = false, so every edit recompiles each touched workspace crate from scratch. ' +
          'Dev units stay incremental; shared lanes (test, release) are the ones that set incremental = false. ' +
          'Fix it by deleting incremental = false from [profile.dev].',
      );
    }
  }
  return failures;
}

function resolvedPathIsOutsideRoot(root: string, path: string): boolean {
  const resolved = resolve(root, path);
  const relativePath = relative(root, resolved);
  return (
    relativePath !== '' && (relativePath === '..' || relativePath.startsWith(`..${sep}`) || isAbsolute(relativePath))
  );
}

function absolutePathsIn(value: string): string[] {
  return [...value.matchAll(ABSOLUTE_PATH)].map((match) => match[0]);
}

function rustflags(config: CargoConfig): string[] {
  const values: string[] = [];
  if (config.build?.rustflags !== undefined) {
    values.push(...(Array.isArray(config.build.rustflags) ? config.build.rustflags : [config.build.rustflags]));
  }
  for (const target of Object.values(config.target ?? {})) {
    if (target.rustflags !== undefined) {
      values.push(...(Array.isArray(target.rustflags) ? target.rustflags : [target.rustflags]));
    }
  }
  return values;
}

function configPolicy(loaded: LoadedConfig, repositoryRoot: string): number {
  let failures = 0;
  const { config, path } = loaded;
  const targetDirectory = config.build?.['target-dir'];
  if (targetDirectory !== undefined && resolvedPathIsOutsideRoot(repositoryRoot, targetDirectory)) {
    failures += report(
      path,
      `build.target-dir resolves outside the repository root (${targetDirectory}); an absolute path outside the checkout gives every checkout its own unit identity. Fix it by using a repository-relative target directory.`,
    );
  }

  const linkers: Record<string, CargoConfigTarget> = Object.fromEntries(
    Object.entries(config.target ?? {}).map(([name, target]) => [`target.${name}`, target]),
  );
  if (config.host !== undefined) linkers.host = config.host;
  for (const [section, target] of Object.entries(linkers)) {
    if (
      target.linker !== undefined &&
      (target.linker.includes('/') || target.linker.includes('\\')) &&
      !(isAbsolute(target.linker) && target.linker.startsWith('/nix/store/'))
    ) {
      failures += report(
        path,
        `[${section}] linker is checkout-resolved or mutable (${target.linker}); Cargo hashes it into every unit. Use a bare program on PATH or an immutable /nix/store path, never a repository-relative linker.`,
      );
    }
  }

  for (const value of rustflags(config)) {
    for (const absolutePath of absolutePathsIn(value)) {
      failures += report(
        path,
        `rustflags contains the absolute path ${absolutePath}; an absolute path in a compiler flag is part of every unit's identity, so it pins the units to one checkout. Fix it by using a repository-relative rustflag or removing the absolute path.`,
      );
    }
  }

  for (const [name, value] of Object.entries(config.env ?? {})) {
    const text = typeof value === 'string' ? value : value.value;
    if (text !== undefined && isAbsolute(text) && resolvedPathIsOutsideRoot(repositoryRoot, text)) {
      failures += report(
        path,
        `[env] ${name} is an absolute path outside the repository root (${text}); an absolute path outside the checkout gives every checkout its own unit identity. Fix it by using a repository-relative environment value.`,
      );
    }
  }
  return failures;
}

function packageScriptsSetCargoIncremental(path: string): boolean {
  try {
    const packageJson = parsePackageJsonText(readFileSync(path, 'utf8'));
    return Object.values(packageJson?.scripts ?? {}).some((script) => CARGO_INCREMENTAL_ASSIGNMENT.test(script));
  } catch {
    return false;
  }
}

function reportCargoIncremental(path: string): number {
  return report(
    path,
    "sets CARGO_INCREMENTAL in committed configuration. Fix: leave CARGO_INCREMENTAL unset. incremental compilation is mbx's to manage, and a committed value overrides it for every checkout.",
  );
}
function cargoIncrementalPolicy(
  repositoryRoot: string,
  configs: LoadedConfig[],
  packageJsonPaths: string[],
  justfilePaths: string[],
  ignoredDirectories: string[],
): number {
  let failures = 0;
  const reported = new Set<string>();
  for (const loaded of configs) {
    if (loaded.config.env?.CARGO_INCREMENTAL !== undefined) {
      reported.add(loaded.path);
      failures += reportCargoIncremental(loaded.path);
    }
  }

  const rootPackage = join(repositoryRoot, 'package.json');
  const packagePaths = filterIgnoredPaths([...packageJsonPaths, rootPackage], ignoredDirectories);
  for (const path of packagePaths) {
    if (!reported.has(path) && packageScriptsSetCargoIncremental(path)) {
      reported.add(path);
      failures += reportCargoIncremental(path);
    }
  }

  const workflowPaths = filterIgnoredPaths(discoverWorkflowFiles(repositoryRoot), ignoredDirectories);
  const committedConfigurationPaths = filterIgnoredPaths(
    [...justfilePaths, join(repositoryRoot, 'tooling/direnv/devenv.nix')],
    ignoredDirectories,
  );
  for (const path of [...committedConfigurationPaths, ...workflowPaths]) {
    if (reported.has(path)) {
      continue;
    }
    let text: string;
    try {
      text = readFileSync(path, 'utf8');
    } catch {
      continue;
    }
    if (CARGO_INCREMENTAL_ASSIGNMENT.test(text)) {
      reported.add(path);
      failures += reportCargoIncremental(path);
    }
  }
  return failures;
}

/// Blank out comments and raw-string literals while preserving every newline, so a match's line
/// number is unchanged.
///
/// The rule exists to find the macro COMPILED into a crate. An occurrence inside a comment or a
/// raw string compiles to nothing, and this repository explains the rule by naming the macro in
/// prose — so a raw text scan reports the documentation as the defect it describes.
///
/// String and raw-string states are tracked because a literal may legitimately contain `//`
/// or `/*`; mistaking one for a comment would blank real code and silently lose a finding.
/// Ordinary strings are kept: the macro's own argument is one.
function stripRustComments(text: string): string {
  const out = Array.from(text);
  let index = 0;
  const blank = (from: number, to: number): void => {
    for (let cursor = from; cursor < to; cursor += 1) {
      if (out[cursor] !== '\n') {
        out[cursor] = ' ';
      }
    }
  };
  while (index < text.length) {
    const character = text[index];
    if (character === '"') {
      index += 1;
      while (index < text.length && text[index] !== '"') {
        index += text[index] === '\\' ? 2 : 1;
      }
      index += 1;
      continue;
    }
    if (character === 'r' && (text[index + 1] === '"' || text[index + 1] === '#')) {
      let hashes = 0;
      while (text[index + 1 + hashes] === '#') {
        hashes += 1;
      }
      if (text[index + 1 + hashes] === '"') {
        const terminator = `"${'#'.repeat(hashes)}`;
        const end = text.indexOf(terminator, index + 2 + hashes);
        const stop = end === -1 ? text.length : end + terminator.length;
        blank(index, stop);
        index = stop;
        continue;
      }
    }
    if (character === '/' && text[index + 1] === '/') {
      const end = text.indexOf('\n', index);
      const stop = end === -1 ? text.length : end;
      blank(index, stop);
      index = stop;
      continue;
    }
    if (character === '/' && text[index + 1] === '*') {
      let depth = 1;
      let cursor = index + 2;
      while (cursor < text.length && depth > 0) {
        if (text[cursor] === '/' && text[cursor + 1] === '*') {
          depth += 1;
          cursor += 2;
        } else if (text[cursor] === '*' && text[cursor + 1] === '/') {
          depth -= 1;
          cursor += 2;
        } else {
          cursor += 1;
        }
      }
      blank(index, cursor);
      index = cursor;
      continue;
    }
    index += 1;
  }
  return out.join('');
}

/// Cargo does not fingerprint where the checkout lives, so a cowshed workspace runs the units it
/// inherited from main as they are: a crate that compiled `CARGO_MANIFEST_DIR` in reads main's
/// files from inside the workspace. Tests are the usual offenders (fixtures, sources, corpora),
/// so they are not exempt.
function compiledManifestDirectoryPolicy(repositoryRoot: string, ignoredDirectories: string[]): number {
  let failures = 0;
  for (const path of filterIgnoredPaths(
    discoverFiles(repositoryRoot, (name) => name.endsWith('.rs')),
    ignoredDirectories,
  )) {
    let text: string;
    try {
      text = readFileSync(path, 'utf8');
    } catch {
      continue;
    }
    const code = stripRustComments(text);
    for (const match of code.matchAll(MANIFEST_DIRECTORY_MACRO)) {
      const line = text.slice(0, match.index ?? 0).split('\n').length;
      failures += report(
        `${path}:${line}`,
        'compiles CARGO_MANIFEST_DIR in, and cargo does not fingerprint the checkout path, so a cowshed workspace runs the unit it inherited from main and reads the files of the checkout that compiled it. Fix it by reading the variable at run time — std::env::var_os("CARGO_MANIFEST_DIR"), which cargo and nextest set for every test — and by naming compiled-in files relative to their source, e.g. include_str!("../fixture.txt").',
      );
    }
  }
  return failures;
}

export interface CargoPolicyOptions {
  /** Injected in tests; production shells out to the real `cargo hakari`. */
  shell?: CargoHakariShell;
}

export function validateCargoCachePolicy(root: string, options: CargoPolicyOptions = {}): number {
  const repositoryRoot = resolve(root);
  const discoveredManifestPaths = discoverFiles(repositoryRoot, (name) => name === 'Cargo.toml');
  const ignoredDirectories = discoverIgnoredSubtrees(discoveredManifestPaths);
  const manifestPaths = filterIgnoredPaths(discoveredManifestPaths, ignoredDirectories);
  const configPaths = filterIgnoredPaths(
    discoverFiles(repositoryRoot, (name) => name === 'config.toml').filter(
      (path) => basename(dirname(path)) === '.cargo',
    ),
    ignoredDirectories,
  );
  const packageJsonPaths = filterIgnoredPaths(
    discoverFiles(repositoryRoot, (name) => name === 'package.json'),
    ignoredDirectories,
  );
  const justfilePaths = filterIgnoredPaths(
    discoverFiles(repositoryRoot, (name) => name === 'Justfile' || name === 'justfile'),
    ignoredDirectories,
  );

  let failures = 0;
  const manifests: LoadedManifest[] = [];
  for (const path of manifestPaths) {
    const manifest = loadManifest(path);
    if (manifest === null) {
      failures += 1;
      continue;
    }
    manifests.push({ path, directory: dirname(path), manifest });
  }

  const configs: LoadedConfig[] = [];
  for (const path of configPaths) {
    const config = loadConfig(path);
    if (config === null) {
      failures += 1;
      continue;
    }
    configs.push({ path, config });
  }

  const workspaceRoots = manifests.filter((loaded) => loaded.manifest.workspace !== undefined);
  failures += reportManifestPolicy(manifests, workspaceRoots);
  failures += devProfilePolicy(workspaceRoots);
  failures += featureUnificationPolicy(
    repositoryRoot,
    workspaceRoots,
    manifests,
    configs,
    options.shell ?? defaultHakariShell,
  );
  failures += cargoIncrementalPolicy(repositoryRoot, configs, packageJsonPaths, justfilePaths, ignoredDirectories);
  for (const config of configs) {
    failures += configPolicy(config, repositoryRoot);
  }
  failures += compiledManifestDirectoryPolicy(repositoryRoot, ignoredDirectories);
  return failures;
}

/**
 * A command that compiles or checks Rust, whichever driver spells it: the word `cargo` or a `cargo-<subcommand>`
 * program, each a whole shell word. A file argument that merely begins with `cargo-` (`bun test cargo-git-pins.test.ts`)
 * runs no Rust tool.
 */
const RUNS_CARGO = /(?:^|[\s;&|])cargo(?:-[\w-]+)?(?=$|[\s;&|])|\bnapi build\b/;

const CARGO_TOOLCHAIN_FIX = `Add "${CARGO_TOOLCHAIN_NAMED_INPUT}" to its inputs, or to the named input it uses`;

function commandsOf(options: NxTargetOptions | undefined): string {
  const command: unknown = options?.command;
  const commands: unknown = options?.commands;
  return [
    typeof command === 'string' ? command : '',
    ...(Array.isArray(commands) ? commands.filter((entry) => typeof entry === 'string') : []),
  ].join('\n');
}

/**
 * Every input one declared input list reaches, its named inputs resolved: project definitions take precedence over
 * workspace definitions. A name with no definition stays as written, so an unresolved inference-owned `cargoToolchain`
 * keeps its name, and an explicit definition is judged on what it holds, runtime inputs included. A `^name` entry is
 * the DEPENDENCIES' input, never this target's own, so it reaches nothing here.
 */
function resolveReachedInputs(
  declared: readonly (string | object)[],
  namedInputs: NonNullable<NxJson['namedInputs']>,
  projectNamedInputs: ProjectTargets['namedInputs'],
  seen: Set<string> = new Set(),
): ReachedInput[] {
  const reached: ReachedInput[] = [];
  for (const entry of declared) {
    if (typeof entry !== 'string') {
      if ('runtime' in entry && typeof entry.runtime === 'string') reached.push({ runtime: entry.runtime });
      continue;
    }
    if (entry.startsWith('^')) continue;
    const definition = projectNamedInputs?.[entry] ?? namedInputs[entry];
    if (definition === undefined) {
      reached.push(entry);
      continue;
    }
    if (seen.has(entry)) continue;
    seen.add(entry);
    reached.push(
      ...resolveReachedInputs(
        typeof definition === 'string' ? [definition] : definition,
        namedInputs,
        projectNamedInputs,
        seen,
      ),
    );
  }
  return reached;
}

/**
 * A cached cargo target must hash the toolchain that compiled it.
 *
 * Inference attaches the toolchain identity (the devenv pin and the programs the
 * shell declares) to every cargo target it infers, but a repository that
 * DECLARES `inputs` for one replaces that list wholesale and silently drops it,
 * or restates the lock and drops the programs — the target then survives a
 * toolchain change with a stale verdict, and a pre-push cross-compile probe
 * consults a cache entry that cannot express the change it is probing for.
 * Measured before this policy existed: a one-byte bump to the declared pin left
 * one repository's `cargo-lint-cross` hash unchanged.
 *
 * This is a generated safety property removed by a local override, which no
 * amount of care at the override site will catch on its own, so it is checked
 * against the RESOLVED graph rather than against any one file.
 */
export function validateCargoToolchainInputs(root: string, projects: readonly ProjectTargets[]): number {
  const nxJsonPath = join(resolve(root), 'nx.json');
  const namedInputs = existsSync(nxJsonPath)
    ? (parseNxJsonText(readFileSync(nxJsonPath, 'utf8'))?.namedInputs ?? {})
    : {};
  let failures = 0;
  for (const project of projects) {
    for (const target of [...project.targets].sort()) {
      if (project.targetCache?.get(target) !== true) continue;
      if (!RUNS_CARGO.test(commandsOf(project.targetOptions?.get(target)))) continue;
      const declared = project.targetInputs?.get(target) ?? [];
      const reached = resolveReachedInputs(declared, namedInputs, project.namedInputs);
      if (carriesCargoToolchain(reached)) continue;
      failures += report(
        `${project.project}:${target}`,
        `cached cargo target does not name the toolchain identity, so a change to the toolchain cannot invalidate it: a restated lock cannot carry the programs the shell declares. ${CARGO_TOOLCHAIN_FIX}.`,
      );
    }
  }
  return failures;
}

/**
 * The fix `smoo monorepo update` applies for the policy above: write the
 * nightly resolver configuration, or generate and wire the workspace-hack a
 * stable toolchain needs. Both are idempotent — the second run of either does
 * nothing — because update runs on every repository, not only broken ones.
 */
export function applyCargoFeatureUnification(root: string, options: CargoPolicyOptions = {}): void {
  const repositoryRoot = resolve(root);
  const shell = options.shell ?? defaultHakariShell;
  const discoveredManifestPaths = discoverFiles(repositoryRoot, (name) => name === 'Cargo.toml');
  const manifestPaths = filterIgnoredPaths(discoveredManifestPaths, discoverIgnoredSubtrees(discoveredManifestPaths));
  const manifests: LoadedManifest[] = [];
  for (const path of manifestPaths) {
    const manifest = loadManifest(path);
    if (manifest !== null) {
      manifests.push({ path, directory: dirname(path), manifest });
    }
  }
  for (const root of manifests.filter((loaded) => loaded.manifest.workspace !== undefined)) {
    if (workspaceCrates(root, manifests).length < 2) {
      continue;
    }
    if (isNightlyToolchain(repositoryRoot, root.directory)) {
      writeResolverUnification(root.directory);
      continue;
    }
    const hakariConfig = join(root.directory, '.config/hakari.toml');
    const relativeRoot = relative(repositoryRoot, root.directory) || '.';
    if (!existsSync(hakariConfig)) {
      console.log(`generating     cargo workspace-hack in ${relativeRoot} (cargo hakari init workspace-hack)`);
      runHakari(shell, root.directory, ['init', 'workspace-hack']);
    }
    console.log(`unifying       cargo features in ${relativeRoot} (cargo hakari generate, manage-deps)`);
    runHakari(shell, root.directory, ['generate']);
    runHakari(shell, root.directory, ['manage-deps', '--yes']);
  }
}

function runHakari(shell: CargoHakariShell, directory: string, args: readonly string[]): void {
  const result = shell.run(directory, args);
  if (result.missing) {
    console.error(
      `cargo hakari is not installed, so the workspace-hack in ${directory} was not updated; the managed devenv module provides it — reload the shell (direnv reload).`,
    );
    return;
  }
  if (result.code !== 0) {
    console.error(`cargo hakari ${args.join(' ')} failed in ${directory}: ${result.output || 'no output'}`);
  }
}

/**
 * Append the two keys, never rewrite the file. A `.cargo/config.toml` carries
 * linkers, env and target settings whose ORDER and comments are load-bearing;
 * re-emitting parsed TOML would lose both. If either table already exists with
 * some other content, appending a second one is invalid TOML — so that case is
 * reported for a human instead of being guessed at.
 */
function writeResolverUnification(workspaceDirectory: string): void {
  const path = join(workspaceDirectory, '.cargo/config.toml');
  const existing = existsSync(path) ? readFileSync(path, 'utf8') : null;
  if (existing === null) {
    mkdirSync(dirname(path), { recursive: true });
    writeFileSync(path, `${RESOLVER_UNIFICATION_BLOCK}\n`);
    console.log(`writing        ${path}`);
    return;
  }
  const parsed = loadConfig(path);
  if (parsed === null) {
    return;
  }
  if (parsed.resolver?.['feature-unification'] === 'workspace' && parsed.unstable?.['feature-unification'] === true) {
    return;
  }
  if (parsed.resolver !== undefined || parsed.unstable !== undefined) {
    console.error(
      `${path}: already declares [resolver] or [unstable]; add feature-unification to the existing tables by hand:\n${RESOLVER_UNIFICATION_BLOCK}`,
    );
    return;
  }
  writeFileSync(path, `${existing.replace(/\n*$/, '\n')}\n${RESOLVER_UNIFICATION_BLOCK}\n`);
  console.log(`updating       ${path}`);
}

const DARWIN_CROSS_TRIPLE = 'aarch64-apple-darwin';

/**
 * Every cross-compiled macOS target family in a `linux-cross` workspace must be gated by real
 * native macOS tests — never just a Mach-O header check:
 *   1. `smoo.github.platformProducer.macosVerify` may not be `false`.
 *   2. Any workspace with Rust macOS targets (`cli-*-macos`, `napi-*-macos`, `helper-bin-*-macos`)
 *      must expose `cargo-cross-test-archive-aarch64-apple-darwin` (declared via
 *      `[workspace.metadata.smoothbricks.test] cross-targets = ["aarch64-apple-darwin"]`).
 *   3. Any package with `go-test` must expose `go-cross-test-build-aarch64-apple-darwin`.
 *   4. Any package shipping `scriptc-arm64-macos` must expose a runnable `native-test` target
 *      (running `bun test` or `node --test` without a compiler preload) so macOS exercises the
 *      compiled executable against real inputs.
 */

const RUNS_GO =
  /(?:^|[\s;&|()])go\s+(?:build|test|vet|run|install|generate|list|tool|mod|work|env)\b|\bsmoo-nx-go-test-build(?:\.js)?\b|\bsmoo-nx-prepare-ttsc-hosts(?:\.js)?\b|\bprepare-ttsc-plugin-hosts\.ts\b|\bttsc\s+prepare\b/;

const GO_TOOLCHAIN_FIX = `Add "${GO_TOOLCHAIN_NAMED_INPUT}" to its inputs, or to the named input it uses`;

/**
 * Every cached target that compiles or vets Go code (including `ttsc` native plugin host preparation)
 * must carry the Go toolchain identity (`devenv.lock` + pure-value Go version and target flags).
 */
export function validateGoToolchainInputs(root: string, projects: readonly ProjectTargets[]): number {
  const nxJsonPath = join(resolve(root), 'nx.json');
  const namedInputs = existsSync(nxJsonPath)
    ? (parseNxJsonText(readFileSync(nxJsonPath, 'utf8'))?.namedInputs ?? {})
    : {};
  let failures = 0;
  for (const project of projects) {
    for (const target of [...project.targets].sort()) {
      if (project.targetCache?.get(target) !== true) continue;
      if (!RUNS_GO.test(commandsOf(project.targetOptions?.get(target)))) continue;
      const declared = project.targetInputs?.get(target) ?? [];
      const reached = resolveReachedInputs(declared, namedInputs, project.namedInputs);
      if (carriesGoToolchain(reached)) continue;
      failures += report(
        `${project.project}:${target}`,
        `cached Go target does not name the Go toolchain identity, so a Go compiler or target-flag change cannot invalidate it. ${GO_TOOLCHAIN_FIX}.`,
      );
    }
  }
  return failures;
}

export function validateCrossCompiledTestGating(root: string, projects: readonly ProjectTargets[]): number {
  const rootPkgPath = join(resolve(root), 'package.json');
  if (!existsSync(rootPkgPath)) return 0;
  const rootPkg = parsePackageJsonText(readFileSync(rootPkgPath, 'utf8'));
  const producer = rootPkg?.smoo?.github?.platformProducer;
  if (producer?.kind !== 'linux-cross') return 0;

  const hasMacosTargets = projects.some((p) => [...p.targets].some((t) => t.endsWith('-macos') || t.endsWith('-ios')));
  if (!hasMacosTargets) return 0;

  let failures = 0;
  if (producer.macosVerify === false) {
    failures += report(
      'package.json',
      'smoo.github.platformProducer.macosVerify is false while the workspace ships cross-compiled macOS targets; macOS tests must gate releases.',
    );
  }

  const hasRustMacosTargets = projects.some((p) =>
    [...p.targets].some((t) => /^(?:cli|napi|helper-bin)-.*-macos$/.test(t)),
  );
  const darwinArchiveTarget = cargoCrossTestArchiveTargetName(DARWIN_CROSS_TRIPLE);
  if (hasRustMacosTargets && !projects.some((p) => p.targets.includes(darwinArchiveTarget))) {
    failures += report(
      'Cargo.toml',
      `workspace cross-compiles Rust targets for macOS without ${darwinArchiveTarget}; add [workspace.metadata.smoothbricks.test] cross-targets = ["${DARWIN_CROSS_TRIPLE}"] so macOS Rust tests gate CI and Publish.`,
    );
  }

  const darwinGoTarget = goCrossTestBuildTargetName(DARWIN_CROSS_TRIPLE);
  for (const project of projects) {
    if (project.targets.includes('go-test') && !project.targets.includes(darwinGoTarget)) {
      failures += report(
        project.project,
        `Go package declares go-test without ${darwinGoTarget}; cross-compile Go test binaries so macOS verification executes them.`,
      );
    }
    if (project.targets.includes('scriptc-arm64-macos')) {
      const nativeTest = project.targets.includes('native-test')
        ? project.targetOptions?.get('native-test')
        : undefined;
      const command = commandsOf(nativeTest).trim();
      const runsNativeSuite = command.startsWith('bun test') || command.startsWith('node --test');
      if (!runsNativeSuite) {
        failures += report(
          project.project,
          'package ships scriptc-arm64-macos without a runnable native-test target (bun test / node --test); add a zero-compiler differential native-test target so macOS verifies the compiled binary.',
        );
      }
    }
  }

  return failures;
}
