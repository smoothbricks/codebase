import { existsSync, readdirSync, readFileSync, realpathSync } from 'node:fs';
import { readdir, readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { dirname, isAbsolute, join, posix, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  type CreateDependencies,
  type CreateMetadata,
  type CreateNodesContextV2,
  type CreateNodesResultV2,
  type CreateNodesV2,
  type PostTasksExecution,
  type PreTasksExecution,
  type ProjectGraphExternalNode,
  readJsonFile,
  type TargetConfiguration,
} from 'nx/src/devkit-exports.js';
import { AggregateCreateNodesError } from 'nx/src/project-graph/error-types.js';
import { resolveNxTokensInOptions } from 'nx/src/project-graph/utils/project-configuration/target-merging.js';
import { parse as parseToml } from 'smol-toml';
import typia from 'typia';
import { BOUNDED_TEST_IDLE_TIMEOUT_MS, BOUNDED_TEST_KILL_AFTER_MS } from './bounded-test-policy.js';
import { refuseOverlappingOutputs } from './build-state-output-policy.js';
import { builtOutputLockfileDependencies, builtOutputLockfileNodes } from './built-output-packages.js';
import {
  BUN_LOCK_SCOPE_NAMED_INPUT,
  bunLoadInput,
  bunLoadScopes,
  bunLockDependencies,
  bunLockInput,
  bunLockNode,
  bunLockRuntimeNode,
  bunScopeInput,
  bunVersionAliasDependencies,
  manifestsAbove,
  type PackageLoad,
  refuseUndeclaredImports,
  resolveWorkspaceMemberRoot,
  specifierPackage,
  typescriptLoads,
} from './bun-lock-scope.js';
import {
  CARGO_CLOSURE_INPUT,
  CARGO_LOCK_NODE_PREFIX,
  cargoClosureInputs,
  type CargoClosureSource,
  cargoCrateClosureInputs,
  cargoLockNode,
  cargoLockNodeName,
  indexedCargoSources,
  isCargoLockInput,
  parseCargoCrateClosures,
  resolveCargoClosureSource,
} from './cargo-closure-input.js';
import { cargoFetchCommand, cargoFetchedInput } from './cargo-fetched-input.js';
import { CARGO_PRODUCER_METADATA, postTasksExecution as postCargoRetention } from './cargo-retention-hook.js';
import { persistIncludeScans } from './cargo-source-hash.js';
import { readCargoTestGeneratedInputs } from './cargo-test-generated-inputs.js';
import {
  CARGO_TOOLCHAIN_NAMED_INPUT,
  CARGO_TOOLCHAIN_PIN_INPUTS,
  cargoRuntimeInput,
  cargoToolchainInputs,
} from './cargo-toolchain-policy.js';
import {
  attributeCargoWorkspacePackages,
  type AttributedCargoWorkspacePackage,
  CARGO_TEST_TARGET,
  cargoCrateArchiveSlices,
  type CargoCrossTestTarget,
  type CargoInputsCache,
  cargoPackageTestInputs,
  cargoProducerOutputInputs,
  cargoTestGroupTargetName,
  createCargoInputsCache,
  exceptionalTestFilter,
  EXTERNAL_RUST_CRATES_INPUT,
  listCargoCrossTestTargets,
  listCargoWorkspacePackages,
  NEXTEST_REPO_CONFIG_PATH,
  nextestToolConfigArg,
  PLUGIN_NEXTEST_CONFIG_PATH,
  requireExternalRustCratesInput,
  type SerialTestGroup,
  serialTestGroups,
} from './cargo-workspace.js';
import { compileEnvironment } from './compile-environment.js';
import {
  CARGO_CROSS_LINT_COMMAND,
  CARGO_CROSS_LINT_TARGET,
  CARGO_FETCH_TARGET,
  CARGO_LINT_CLIPPY_COMMAND,
  cargoCrossTestArchiveFile,
  cargoCrossTestArchiveTargetName,
  cargoCrossTestBuildKeyFile,
  cargoCrossTestBuildTargetName,
  cargoCrossTestCrateArchiveTargetName,
  cargoCrossTestCrateTargetName,
  cargoCrossTestTargetName,
  cargoFrozen,
  goCrossTestBuildTargetName,
  runsFrozenCargo,
} from './cross-check-policy.js';
import { type DependencyManifest, directDependencyManifests } from './dependency-manifests.js';
import { eslintConfigClosure } from './eslint-config-closure.js';
import type { EslintFileSet } from './eslint-file-set.js';
import {
  createEslintSourcesCache,
  ESLINT_SOURCES_GLOB,
  eslintSources,
  type EslintSourcesCache,
} from './eslint-sources.js';
import {
  ALL_VERDICTS_EXECUTOR,
  type AllVerdictsOptions,
  ESLINT_SOURCES_TOKEN,
  TIDY_SOURCES_TOKEN,
} from './executors/all-verdicts/schema.js';
import { runsAsCargoLeaf } from './executors/bounded-exec/mbx-pool.js';
import { closeRunReservations, serveRunReservations } from './executors/bounded-exec/mbx-reservations.js';
import { closeRunCpuPool, serveRunCpuPool } from './executors/bounded-exec/run-cpu-pool.js';
import { boundedCommand } from './executors/bounded-exec/schema.js';
import { ffiPathProblem } from './executors/scriptc-native/ffi-paths.js';
import type { ScriptcNativeFfi } from './executors/scriptc-native/schema.js';
import { GO_TOOLCHAIN_NAMED_INPUT, goToolchainInputs } from './go-toolchain-policy.js';
import { extractOxlintJsonJsPlugins } from './managed-files/oxlint-config.js';
import { hashVersionlessCrateManifests } from './manifest-hash.js';
import {
  type CargoTestPiece,
  cargoTestPieces,
  NEXTEST_TIMINGS_PATH,
  readNextestTimings,
  renderCargoTestPiece,
} from './nextest-timings.js';
import {
  postTasksExecution as postProducerReceipts,
  preTasksExecution as preProducerReceipts,
  type ProducerReceiptsOptions,
} from './producer-receipts.js';
import { runtimeInput, scriptcVersionInput, shellWord } from './runtime-input.js';
import { inferredTaskKind, refuseBuildTestDependencies } from './task-graph-policy.js';
import { postTasksExecution as postTaskResults, preTasksExecution as preTaskResults } from './task-results.js';
import { refuseForwardedTestArguments } from './test-arguments-policy.js';
import {
  SHARD_TIMINGS_EXECUTOR,
  SHARD_TIMINGS_TARGET,
  timingsShardedSuite,
  timingsSuiteInputs,
} from './test-timings.js';
import { assertUpstreamBasePrecondition } from './test-walk-policy.js';
import { readTidyHookPatterns, tidyPatternsInput } from './tidy-sources.js';
import {
  nativeToolCommand,
  nativeToolDependsOn,
  type NativeTools,
  pluginBuildDependsOn,
  resolveNativeTools,
} from './tool-bins.js';
import { typecheckRoute } from './typecheck-route.js';
import {
  isBuildOutputTargetName,
  isTestNamespaceTargetName,
  isTestRunnerTargetName,
  RELEASE_CONFIGURATION,
} from './workspace-config-policy.js';
import { globIndexedFiles } from './workspace-index.js';
import { ESLINT_CONFIG_FILES, OXLINT_CONFIG_FILES } from './workspace-manifest.js';

/** Makes a version live and proves it answers; never cached. */
export const DEPLOY_TARGET = 'deploy';
/** The purely file-derived half a deploy needs built first; cached. */
export const DEPLOY_BUILD_TARGET = 'deploy-build';

/** The workspace-wide manifest a release rewrites: the version of every member. */
const RELEASE_REWRITTEN_WORKSPACE_INPUTS = ['{workspaceRoot}/package.json'];
/** Installed patch bytes and pins affect the compiler; Markdown explains them but is not loaded. */
const TYPESCRIPT_PATCH_INPUTS = ['{workspaceRoot}/patches/**/*', '!{workspaceRoot}/patches/**/*.md'];
/**
 * The workspace's own base config, hashed for every TypeScript task whether or
 * not this project's chain reaches it: it is where a workspace puts the options
 * it means to apply to everything, and a project with no TypeScript config of
 * its own has no chain to reach it with.
 */
const WORKSPACE_TSCONFIG_BASE_INPUT = '{workspaceRoot}/tsconfig.base.json';

/**
 * The one pinned native TypeScript compiler `devenv.smoo.nix` builds for typecheck, emit, and the ttsc plugin hosts.
 * Inferred `typecheck` and `typecheck-tests` run it directly unless a direct dependency declares a dialect
 * (typecheck-route.ts), in which case they run `ttsc`; `tsc-js`, every `scriptc-*` target, and explicit plugin-host
 * builds also run `ttsc` over that same compiler (`TTSC_TSGO_BINARY`) and its source (`TTSC_TSGO_SOURCE`).
 *
 * Keyed as an environment value on this store path, which carries the revision, so a compiler bump re-keys every
 * consumer. The compiler's source (`TTSC_TSGO_SOURCE`) needs no second input: it comes from the same derivation as the
 * binary, so this one store path moves with both. The direct typecheck command refuses an unset variable: falling back
 * would check with another compiler under the same key.
 */
const TYPECHECK_COMPILER_ENV = 'SMOO_TYPECHECK_TSC';
const TYPECHECK_COMPILER_INPUT = { env: TYPECHECK_COMPILER_ENV };
/**
 * The named input a project defines as the compiler identity of its inferred `typecheck`: {@link TYPECHECK_COMPILER_INPUT}
 * whenever that target keeps the inferred command (direct or ttsc-routed, since both run the same pinned compiler), and
 * undefined where no `typecheck` is inferred, where it is the noop that delegates to `tsc-js`, or where a declared
 * `typecheck` replaces the command. A workspace whose
 * `targetDefaults.typecheck` replaces the inferred inputs names it and defines the fallback empty in `nx.json` for the
 * rest. Inferred targets (`tsc-js`, `scriptc-*`, `typecheck`, `typecheck-tests`) embed {@link TYPECHECK_COMPILER_INPUT}
 * directly rather than referencing this named input, so an empty workspace fallback or a custom `typecheck` can never
 * silently drop the compiler key on `tsc-js` or `scriptc-*`.
 */
const TYPECHECK_COMPILER_NAMED_INPUT = 'typecheckCompiler';
function typecheckCommand(args: string): string {
  return `"\${${TYPECHECK_COMPILER_ENV}:?is unset, enter the devenv shell (devenv.smoo.nix builds the typecheck compiler)}" ${args}`;
}

/**
 * The Bun the inferred `lint` runs as `bun lint`: the managed Bun devenv.smoo.nix pins for every repository, which is
 * the shell's own `bun` unless a repository builds its runtime Bun itself. A repository's runtime Bun therefore never
 * decides whether or how it lints, and the pin keys every lint by its store path. The command refuses an unset
 * variable: falling back to PATH would lint with another Bun under the same key.
 */
const LINT_BUN_ENV = 'SMOO_LINT_BUN';
const LINT_BUN_INPUT = { env: LINT_BUN_ENV };
function lintBunCommand(args: string): string {
  return `"\${${LINT_BUN_ENV}:?is unset, enter the devenv shell (devenv.smoo.nix fetches the lint Bun)}" ${args}`;
}

/**
 * The pinned tidy binary devenv.smoo.nix fetches for formatting verification in inferred `lint`, keyed by store path.
 * Refuses an unset variable so a missing shell never silently falls back to macOS's HTML `/usr/bin/tidy`.
 */
const TIDY_ENV = 'SMOO_TIDY';
const TIDY_INPUT = { env: TIDY_ENV };
function tidyCommand(args: string): string {
  return `"\${${TIDY_ENV}:?is unset, enter the devenv shell (devenv.smoo.nix fetches tidy)}" ${args}`;
}

/** How one project's typecheck targets run: their command, the compiler input they hash, and what they wait for. */
interface TypecheckTargets {
  readonly command: (args: string) => string;
  readonly inputs: readonly NonNullable<TargetConfiguration['inputs']>[number][];
  readonly dependsOn: readonly string[];
}

/**
 * A project's typecheck targets. A project whose direct dependency declares a dialect typechecks through `ttsc`, whose
 * linked plugin lowers the dialect and withdraws the checker's refusals of it, and waits for the targets the declaring
 * package names to prepare the plugin binaries `ttsc` loads. Every other project runs `SMOO_TYPECHECK_TSC` directly.
 * Both routes execute the same pinned native compiler (`devenv.smoo.nix`), so both carry {@link TYPECHECK_COMPILER_INPUT}.
 */
function typecheckTargets(manifests: readonly DependencyManifest[]): TypecheckTargets {
  const route = typecheckRoute(manifests);
  return route.declaredBy.length === 0
    ? { command: typecheckCommand, inputs: [TYPECHECK_COMPILER_INPUT], dependsOn: [] }
    : { command: (args) => `ttsc ${args}`, inputs: [TYPECHECK_COMPILER_INPUT], dependsOn: route.dependsOn };
}

/**
 * The release-rewritten root manifest hashed by field instead of by byte, for
 * a check that only reads it.
 *
 * A `json` input is hashed by Nx's own hasher, so this costs no process. The
 * lockfile is no file input at all: the packages it resolves reach a task as
 * Nx's own lockfile nodes, the root manifest's through the bun root lock-scope
 * node and the project's through its `^` input, so a release's rewrite of the
 * lockfile's `workspaces` mirror re-keys nothing.
 *
 * No check reads the root's scripts, developer-link configuration or Nx
 * configuration; Nx already hashes the resolved project configuration. Nor
 * does a check read install-only dependency ranges, overrides or catalogs:
 * the bun lock-scope nodes key the installed packages they resolve to, and
 * patch files key the patch bytes. Keeping those pins here would re-key every
 * check on a catalog bump even when a built-output package's bytes agree.
 * Resolution fields (type, imports, exports) and workspace member patterns
 * remain inputs; only the catalogs nested beside those patterns are dropped.
 */
const VERSIONLESS_TOOLCHAIN_MANIFEST_INPUTS = [
  {
    json: '{workspaceRoot}/package.json',
    excludeFields: [
      'version',
      'scripts',
      'smoo',
      'nx',
      'dependencies',
      'devDependencies',
      'optionalDependencies',
      'peerDependencies',
      'overrides',
      'resolutions',
      'patchedDependencies',
      'catalog',
      'catalogs',
      'workspaces.catalog',
      'workspaces.catalogs',
    ],
  },
];

/** A path segment Nx's workspace file map never carries, so a fileset naming it hashes nothing. */
const NODE_MODULES_SEGMENT = /(?:^|\/)node_modules(?:\/|$)/;

/**
 * Every config file whose compiler options decide this project's TypeScript
 * verdicts: the workspace base, plus every file reachable by `extends` from the
 * configs its commands hand to `tsc`.
 *
 * Hashing only the named config is the bug this closes. A workspace whose
 * project configs extend an INTERMEDIATE base — `packages/tsconfig.base.json`
 * extending the root one — hashed the root and the named file and nothing in
 * between, so flipping `noUnusedLocals` in the intermediate left every
 * typecheck, test typecheck and emit serving its previous answer from cache:
 * a pass for sources the compiler would now reject.
 *
 * Fail-closed. An `extends` that resolves to no file throws and names both
 * files, because the only alternative is to drop an ancestor from the hash —
 * which is the silence above. The ancestors this cannot name as a fileset are
 * the two kinds Nx has no fileset for; see {@link configChainInput}.
 */
function typescriptConfigChainInputs(
  configPaths: readonly string[],
  workspaceRoot: string,
  parsedConfigs?: Map<string, unknown>,
): TypescriptConfigChain {
  const chain: TypescriptConfigChainParts = {
    inputs: new Set([WORKSPACE_TSCONFIG_BASE_INPUT]),
    extendsLoads: [],
    transformLoads: [],
  };
  const walked = new Set<string>();
  const cache = parsedConfigs ?? new Map<string, unknown>();
  for (const configPath of configPaths) {
    addTypescriptConfigAncestors(configPath, workspaceRoot, chain, walked, cache);
  }
  return { inputs: [...chain.inputs], extendsLoads: chain.extendsLoads, transformLoads: chain.transformLoads };
}

/** What a project's TypeScript configs make its tasks read: the config files, and the packages they load by name. */
interface TypescriptConfigChain {
  /** Every workspace config of the chains, as an input. */
  readonly inputs: string[];
  /** Each installed config the chains extend, by the package holding it and the directory of the config naming it. */
  readonly extendsLoads: readonly PackageLoad[];
  /** Each transform plugin a workspace config of the chains names (`compilerOptions.plugins[].transform`), which ttsc loads. */
  readonly transformLoads: readonly PackageLoad[];
}

interface TypescriptConfigChainParts {
  readonly inputs: Set<string>;
  readonly extendsLoads: PackageLoad[];
  readonly transformLoads: PackageLoad[];
}

/** The bare transform plugin specifiers one config names (`compilerOptions.plugins[].transform`). */
function readCachedTsconfig(configPath: string, cache: Map<string, unknown>): unknown {
  if (cache.has(configPath)) return cache.get(configPath);
  const config: unknown = readJsonFile(configPath, { expectComments: true });
  cache.set(configPath, config);
  return config;
}

function typescriptTransforms(config: unknown): string[] {
  if (!isRecord(config) || !isRecord(config.compilerOptions) || !Array.isArray(config.compilerOptions.plugins)) {
    return [];
  }
  return config.compilerOptions.plugins.flatMap((plugin: unknown) =>
    isRecord(plugin) && typeof plugin.transform === 'string' && /^[@\w]/u.test(plugin.transform)
      ? [plugin.transform]
      : [],
  );
}

/**
 * One config's ancestors; `walked` both dedupes shared bases and breaks an
 * `extends` cycle.
 *
 * The walk stops at an ancestor Nx cannot hash, because everything reachable
 * from an installed config is installed too: the package holding it is
 * recorded as a load of the extending config's directory, and the lock scope
 * that declares it there keys that whole subtree. Parsing it could only
 * invent failures for a dependency's own chain.
 */
function addTypescriptConfigAncestors(
  configPath: string,
  workspaceRoot: string,
  chain: TypescriptConfigChainParts,
  walked: Set<string>,
  parsedConfigs: Map<string, unknown>,
): void {
  if (walked.has(configPath)) return;
  walked.add(configPath);
  const directory = relative(workspaceRoot, dirname(configPath)).replaceAll('\\', '/') || '.';
  const config = readCachedTsconfig(configPath, parsedConfigs);
  for (const transform of typescriptTransforms(config)) {
    const pkgName = specifierPackage(transform);
    chain.transformLoads.push({ directory, name: pkgName });
    const memberRoot = resolveWorkspaceMemberRoot(workspaceRoot, pkgName);
    if (memberRoot !== null) {
      chain.inputs.add(`{workspaceRoot}/${memberRoot}/package.json`);
      if (existsSync(join(workspaceRoot, memberRoot, 'plugin.cjs'))) {
        chain.inputs.add(`{workspaceRoot}/${memberRoot}/plugin.cjs`);
      }
      if (existsSync(join(workspaceRoot, memberRoot, 'plugin'))) {
        chain.inputs.add(`{workspaceRoot}/${memberRoot}/plugin/**/*`);
        chain.inputs.add(`!{workspaceRoot}/${memberRoot}/plugin/go.work`);
        chain.inputs.add(`!{workspaceRoot}/${memberRoot}/plugin/go.work.sum`);
      }
    }
    if (
      pkgName === '@smoothbricks/ttsc-lint-anti-slop' &&
      existsSync(join(workspaceRoot, '.config/anti-slop-baseline.json'))
    ) {
      chain.inputs.add('{workspaceRoot}/.config/anti-slop-baseline.json');
    }
  }
  for (const specifier of typescriptConfigExtends(configPath, config)) {
    const ancestor = resolveTypescriptConfigExtends(specifier, configPath);
    const input = configChainInput(ancestor, configPath, workspaceRoot);
    if (input === null) {
      if (ancestor.installed) chain.extendsLoads.push({ directory, name: specifierPackage(specifier) });
      continue;
    }
    chain.inputs.add(input);
    addTypescriptConfigAncestors(ancestor.path, workspaceRoot, chain, walked, parsedConfigs);
  }
}

/** What one config extends: a single specifier, or the ordered list TypeScript 5.0 added. */
function typescriptConfigExtends(configPath: string, config: unknown): string[] {
  if (!isRecord(config)) throw new Error(`${configPath} is not a TypeScript configuration object`);
  const extended = config.extends;
  if (extended === undefined) return [];
  const specifiers: unknown[] = Array.isArray(extended) ? extended : [extended];
  return specifiers.map((specifier) => {
    if (typeof specifier !== 'string' || specifier.length === 0) {
      throw new Error(`${configPath}: "extends" must name config files, not ${JSON.stringify(extended)}`);
    }
    return specifier;
  });
}

/** Where one ancestor's bytes live, which is what decides whether Nx can hash them. */
interface ConfigAncestor {
  path: string;
  /**
   * Reached through Node module resolution rather than a path, so a lockfile
   * decides which bytes are there — wherever the installer chose to put them.
   * A workspace member resolved this way is still workspace source; see
   * {@link configChainInput}.
   */
  installed: boolean;
}

/**
 * One `extends` specifier as an absolute path, by TypeScript's own rules: a
 * relative or rooted specifier is a path — with the `.json` extension it may
 * omit — and anything else is a Node specifier resolved from the extending file.
 */
function resolveTypescriptConfigExtends(specifier: string, fromConfigPath: string): ConfigAncestor {
  if (specifier.startsWith('./') || specifier.startsWith('../') || isAbsolute(specifier)) {
    const direct = resolve(dirname(fromConfigPath), specifier);
    const candidates = direct.endsWith('.json') ? [direct] : [direct, `${direct}.json`];
    const found = candidates.find((candidate) => existsSync(candidate));
    if (found !== undefined) return { path: found, installed: false };
    throw new Error(
      `${fromConfigPath}: "extends": "${specifier}" names no file (looked for ${candidates.join(', ')}). ` +
        'Every config in the chain is hashed, so one that cannot be found cannot be left out of the hash either.',
    );
  }
  // A package config may be named by file or bare; TypeScript accepts both.
  const candidates = specifier.endsWith('.json') ? [specifier] : [specifier, `${specifier}/tsconfig.json`];
  const nodeRequire = createRequire(fromConfigPath);
  for (const candidate of candidates) {
    try {
      return { path: nodeRequire.resolve(candidate), installed: true };
    } catch {
      // Not this spelling of the package config; try the next, then refuse.
    }
  }
  throw new Error(
    `${fromConfigPath}: "extends": "${specifier}" resolves to no installed config (tried ${candidates.join(', ')}). ` +
      'Every config in the chain is hashed, so one that cannot be found cannot be left out of the hash either.',
  );
}

/**
 * The fileset name for one ancestor, or `null` when Nx cannot hash that file.
 *
 * Nx hashes workspace files that are not in node_modules, so two ancestor
 * kinds cannot be named — and they are not the same thing:
 *
 *   - a dependency's config: the lockfile entry of the package that holds it
 *     decides which bytes are installed, and the task is keyed on it. Where they sit is the
 *     installer's business — bun keeps them in a global store outside the
 *     workspace entirely — so this is settled by HOW the specifier resolved,
 *     not by where it landed. A workspace member reached through its package
 *     name is workspace source, and is hashed as such.
 *   - a path above the workspace root: nothing hashes it and nothing pins it,
 *     so an edit there really can serve a stale verdict. Said out loud,
 *     because the silent version of exactly that is the bug this walk closes.
 */
function configChainInput(ancestor: ConfigAncestor, fromConfigPath: string, workspaceRoot: string): string | null {
  let relativePath = relative(workspaceRoot, ancestor.path).replaceAll('\\', '/');
  if (relativePath.startsWith('../')) {
    // Node resolves a package to its REAL path, and a workspace root can itself
    // be reached through a symlink (macOS `/var` → `/private/var`): a workspace
    // member then looks like a file above the root. Believe the real root
    // before concluding anything is outside.
    relativePath = relative(realpathSync(workspaceRoot), ancestor.path).replaceAll('\\', '/');
  }
  const outsideWorkspace = relativePath.length === 0 || relativePath.startsWith('../') || isAbsolute(relativePath);
  if (!outsideWorkspace && !NODE_MODULES_SEGMENT.test(relativePath)) return `{workspaceRoot}/${relativePath}`;
  if (!ancestor.installed) {
    process.stderr.write(
      `@smoothbricks/nx-plugin: ${fromConfigPath} extends ${ancestor.path}, which is outside the workspace. ` +
        'Nx hashes workspace files only, so a change to it will not invalidate this project\u2019s TypeScript tasks.\n',
    );
  }
  return null;
}

/**
 * A project's own manifest, hashed without the version a release rewrites.
 *
 * ONLY targets that read source may exclude the raw file. A target that
 * produces a shipped artifact keeps hashing it: Rust embeds its version at
 * compile time through `env!("CARGO_PKG_VERSION")`, so a version-insensitive
 * build hash lets a post-bump `build` hit a pre-bump artifact and ship a
 * binary that reports the previous version. `tsc-js`, `build`, `pack` and
 * every cargo target are therefore left alone.
 */
const VERSIONLESS_PACKAGE_INPUTS = [
  '!{projectRoot}/package.json',
  { json: '{projectRoot}/package.json', excludeFields: ['version'] },
];

/**
 * The root project owns the lockfiles, so its `default` fileset holds each
 * whole, and a check keyed on it re-ran on every dependency change anywhere in
 * the workspace. Its checks name what the lockfiles decide for it instead: the
 * root manifest's bun lock-scope node and, for a root Cargo workspace, the
 * Cargo nodes of its targets. No other project's fileset ever held them.
 */
const ROOT_LOCKFILE_EXCLUSIONS = ['!{projectRoot}/bun.lock', '!{projectRoot}/bun.lockb', '!{projectRoot}/Cargo.lock'];
/**
 * Crate manifests, for the projects that have any.
 *
 * TOML has no `json` input, so this is the one manifest kind the plugin
 * hashes itself — in this process, over bytes it is already reading, during
 * the graph construction that needs the answer.
 *
 * The digest reaches the hash as a literal, with no command behind it. Nx
 * hashes a project's `namedInputs` DEFINITIONS into that project's
 * configuration hash, and that hash is part of every task in the project and
 * of every task that depends on the project — which is exactly the reach the
 * transitive half needs. So the digest is written as an input path that
 * matches no file and is only ever read as a string. It is a positive
 * pattern, never an exclusion: a pattern that matched something unexpected
 * could then only ADD to the hash, never quietly remove a real manifest from
 * it.
 */
const VERSIONLESS_CRATE_EXCLUSION = '!{projectRoot}/**/Cargo.toml';
const VERSIONLESS_CRATE_DIGEST_PREFIX = '{projectRoot}/.versionless-crate-manifests/';

/** Plugin-owned named inputs: a project's `production`/`default` with the manifest versions ignored. */
const VERSIONLESS_PRODUCTION_INPUT = 'versionlessProduction';
const VERSIONLESS_DEFAULT_INPUT = 'versionlessDefault';
/** `json` inputs with `excludeFields` are Nx 23.2; an older hasher rejects the entry outright. */
const JSON_INPUT_MINIMUM_NX = [23, 2] as const;

const TIDY_CONFIG_FILES = ['tidy.json', 'tidy.jsonc', 'tidy.toml'];
/**
 * A config neither `bun lint` nor ESLint's lookup reaches, for the rules only ESLint can run: `bun lint` hands a
 * JavaScript rule no TypeScript program, so a type-directed custom rule is configured here and ESLint is passed the
 * file with `-c`.
 */
const ESLINT_TYPED_CONFIG_FILES = [
  'eslint.typed.config.js',
  'eslint.typed.config.mjs',
  'eslint.typed.config.cjs',
  'eslint.typed.config.ts',
  'eslint.typed.config.mts',
  'eslint.typed.config.cts',
];

/** A typed ESLint config and what it loads: the keys of the one ESLint pass that runs it. */
interface TypedEslintConfig {
  /** The config file, workspace-relative. */
  readonly config: string;
  /** The workspace modules it loads, transitively, workspace-relative and sorted; the config excluded. */
  readonly imports: readonly string[];
  /** The lock scopes of the installed packages those modules load by name, each where its module loads it; sorted. */
  readonly scopes: readonly string[];
}

/** An Oxlint config and what it loads (when TypeScript): the keys of the Oxlint pass that runs it. */
interface OxlintConfig {
  /** The config file, workspace-relative. */
  readonly config: string;
  /** The workspace modules it loads, transitively, workspace-relative and sorted; the config excluded. */
  readonly imports: readonly string[];
  /** The lock scopes of the installed packages those modules load by name, each where its module loads it; sorted. */
  readonly scopes: readonly string[];
}

/** What the lint reads in this workspace and what its configuration loads. */
interface EslintWorkspace {
  /** Whether a legacy `eslint.config.*` file is present at the workspace root. */
  readonly hasEslintConfig: boolean;
  /** Whether the native TypeScript Compiler API typed-AST linter runs in place of ESLint. */
  readonly nativeTypedLinter: 'local-entry' | 'smoo-cli' | null;
  /** The JavaScript, TypeScript and JSON files of Nx's workspace file index: what a config closure may load. */
  readonly indexed: ReadonlySet<string>;
  /** The JavaScript and TypeScript files of Nx's workspace file index. */
  readonly sources: ReadonlySet<string>;
  /** The workspace modules the root configs load, transitively, workspace-relative and sorted; the configs excluded. */
  readonly configImports: readonly string[];
  /** The lock scopes of the installed packages those modules load by name, each where its module loads it; sorted. */
  readonly configScopes: readonly string[];
  /** The typed config each directory asked about holds, `null` for none: each closure is walked once per graph. */
  readonly typedConfigs: Map<string, TypedEslintConfig | null>;
  /** The Oxlint config each directory asked about holds, `null` for none: each closure is walked once per graph. */
  readonly oxlintConfigs: Map<string, OxlintConfig | null>;
  /** Nearest existing `tsconfig.json` at or above each directory asked about, workspace-relative, or `null` for none. */
  readonly nearestTsconfigs: Map<string, string | null>;
  /** Pre-bucketed `src/` file index and memoized TypeScript config host shared across this pass. */
  readonly sourcesCache: EslintSourcesCache;
}

const LOCAL_TYPED_LINTER_ENTRY = 'packages/4-devtools/cli/src/lint/cli-entry.ts';

interface RootCliManifest {
  readonly dependencies?: Readonly<Record<string, string>>;
  readonly devDependencies?: Readonly<Record<string, string>>;
}

const isRootCliManifest = typia.createIs<RootCliManifest>();

function resolveNativeTypedLinter(workspaceRoot: string): 'local-entry' | 'smoo-cli' | null {
  if (existsSync(join(workspaceRoot, LOCAL_TYPED_LINTER_ENTRY))) {
    return 'local-entry';
  }
  const rootManifestPath = join(workspaceRoot, 'package.json');
  if (existsSync(rootManifestPath)) {
    try {
      const rootManifest: unknown = readJsonFile(rootManifestPath);
      if (isRootCliManifest(rootManifest)) {
        if (
          rootManifest.devDependencies?.['@smoothbricks/cli'] !== undefined ||
          rootManifest.dependencies?.['@smoothbricks/cli'] !== undefined
        ) {
          return 'smoo-cli';
        }
      }
    } catch {
      // Ignore unreadable root manifest.
    }
  }
  return null;
}

async function eslintWorkspace(workspaceRoot: string): Promise<EslintWorkspace | null> {
  const configs = ESLINT_CONFIG_FILES.filter((name) => existsSync(join(workspaceRoot, name)));
  const hasEslintConfig = configs.length > 0;
  const nativeTypedLinter = hasEslintConfig ? null : resolveNativeTypedLinter(workspaceRoot);
  const hasRootOxlintConfig = OXLINT_CONFIG_FILES.some((name) => existsSync(join(workspaceRoot, name)));
  if (!hasEslintConfig && nativeTypedLinter === null && !hasRootOxlintConfig) {
    const oxlintFiles = await globIndexedFiles(
      workspaceRoot,
      OXLINT_CONFIG_FILES.map((name) => `**/${name}`),
    );
    if (oxlintFiles.length === 0) return null;
  }
  const indexed = new Set(
    await globIndexedFiles(workspaceRoot, [ESLINT_SOURCES_GLOB, '**/*.json', '**/.oxlintrc.json']),
  );
  const closure = hasEslintConfig
    ? eslintConfigClosure(workspaceRoot, configs, indexed)
    : { files: [], packageLoads: [] };
  const sources = new Set([...indexed].filter((path) => !path.endsWith('.json')));
  return {
    hasEslintConfig,
    nativeTypedLinter,
    indexed,
    sources,
    configImports: closure.files,
    configScopes: hasEslintConfig ? bunLoadScopes(workspaceRoot, closure.packageLoads) : [],
    typedConfigs: new Map(),
    oxlintConfigs: new Map(),
    nearestTsconfigs: new Map(),
    sourcesCache: createEslintSourcesCache(sources),
  };
}

/**
 * The typed config that applies to `projectRoot`: the one in the nearest directory at or above it, as ESLint's own
 * lookup picks a config, or `null`. One config runs, never two: each ESLint pass builds the project's type program, and
 * a project config that wants the workspace's blocks imports them.
 */
function nearestTypedConfig(
  workspaceRoot: string,
  projectRoot: string,
  eslint: EslintWorkspace,
): TypedEslintConfig | null {
  for (const directory of typedConfigDirectories(projectRoot)) {
    let typed = eslint.typedConfigs.get(directory);
    if (typed === undefined) {
      const configs = ESLINT_TYPED_CONFIG_FILES.map((name) => posix.join(directory, name)).filter((path) =>
        eslint.indexed.has(path),
      );
      const [config] = configs;
      if (configs.length > 1) {
        throw new Error(`${configs.join(' and ')} are both the typed ESLint config of ${directory}: keep one`);
      }
      if (config === undefined) {
        typed = null;
      } else {
        const closure = eslintConfigClosure(workspaceRoot, [config], eslint.indexed);
        typed = { config, imports: closure.files, scopes: bunLoadScopes(workspaceRoot, closure.packageLoads) };
      }
      eslint.typedConfigs.set(directory, typed);
    }
    if (typed !== null) return typed;
  }
  return null;
}

/**
 * The Oxlint config that applies to `projectRoot`: the one in the nearest directory at or above it, or `null`.
 * When the config is TypeScript (`oxlint.config.ts`), its transitive imports and lock scopes are computed so any
 * change to a local plugin or helper it loads re-keys the lint target. When the config is JSON (`.oxlintrc.json`),
 * its `jsPlugins` entries are parsed so bare npm specifiers key their `bun.lock` scopes and relative paths key
 * their workspace files.
 */
function nearestOxlintConfig(workspaceRoot: string, projectRoot: string, eslint: EslintWorkspace): OxlintConfig | null {
  for (const directory of typedConfigDirectories(projectRoot)) {
    let oxlint = eslint.oxlintConfigs.get(directory);
    if (oxlint === undefined) {
      const configs = OXLINT_CONFIG_FILES.map((name) => posix.join(directory, name)).filter(
        (candidate) => eslint.indexed.has(candidate) || existsSync(join(workspaceRoot, candidate)),
      );
      const [config] = configs;
      if (configs.length > 1) {
        throw new Error(`${configs.join(' and ')} are both the Oxlint config of ${directory}: keep one`);
      }
      if (config === undefined) {
        oxlint = null;
      } else if (config.endsWith('.ts')) {
        const closure = eslintConfigClosure(workspaceRoot, [config], eslint.indexed);
        oxlint = { config, imports: closure.files, scopes: bunLoadScopes(workspaceRoot, closure.packageLoads) };
      } else {
        oxlint = oxlintJsonConfigClosure(workspaceRoot, config, directory);
      }
      eslint.oxlintConfigs.set(directory, oxlint);
    }
    if (oxlint !== null) return oxlint;
  }
  return null;
}

function oxlintJsonConfigClosure(workspaceRoot: string, config: string, directory: string): OxlintConfig {
  let parsed: unknown;
  try {
    parsed = readJsonFile(join(workspaceRoot, config));
  } catch {
    return { config, imports: [], scopes: [] };
  }
  const { barePackages, relativePaths } = extractOxlintJsonJsPlugins(parsed);
  const imports = new Set<string>();
  for (const relativePath of relativePaths) {
    const resolved = posix.normalize(posix.join(directory, relativePath));
    if (!resolved.startsWith('../') && !posix.isAbsolute(resolved)) {
      imports.add(resolved);
    }
  }
  const packageLoads: PackageLoad[] = barePackages.map((name) => ({ directory, name }));
  return {
    config,
    imports: [...imports].sort(),
    scopes: bunLoadScopes(workspaceRoot, packageLoads),
  };
}

/** `projectRoot`, then each directory above it up to the workspace root (`.`): where a typed config of it can be. */
function typedConfigDirectories(projectRoot: string): string[] {
  const directories: string[] = [];
  for (let directory = posix.normalize(projectRoot); ; directory = posix.dirname(directory)) {
    directories.push(directory);
    if (directory === '.') return directories;
  }
}

/** Nearest existing `tsconfig.json` at or above `directory` in `eslint.indexed`, or `null` when none exists. */
function nearestTsconfig(directory: string, eslint: EslintWorkspace): string | null {
  const normalized = posix.normalize(directory);
  const cached = eslint.nearestTsconfigs.get(normalized);
  if (cached !== undefined) return cached;
  const candidate = posix.join(normalized, 'tsconfig.json');
  const resolved = eslint.indexed.has(candidate)
    ? candidate
    : normalized === '.'
      ? null
      : nearestTsconfig(posix.dirname(normalized), eslint);
  eslint.nearestTsconfigs.set(normalized, resolved);
  return resolved;
}

/** True when workspace-relative `path` lies outside `projectRoot` (so the project's own default input does not key it). */
function isOutsideProjectRoot(path: string, projectRoot: string): boolean {
  const root = posix.normalize(projectRoot);
  if (root === '.') return false;
  return path !== root && !path.startsWith(`${root}/`);
}

/**
 * Inputs for the `tsconfig.json` files the lint Bun's type-aware rules read for `files`: every candidate path outside
 * `projectRoot` from each file's directory up to and including its nearest existing `tsconfig.json`, plus the
 * `extends` chain of every resolved nearest `tsconfig.json` (inside or outside `projectRoot`).
 */
function lintTsconfigInputs(
  files: readonly string[],
  projectRoot: string,
  workspaceRoot: string,
  eslint: EslintWorkspace,
  parsedTsconfigs: Map<string, unknown>,
): string[] {
  const candidates = new Set<string>();
  const resolvedConfigs = new Set<string>();
  for (const file of files) {
    const directory = posix.dirname(file);
    const nearest = nearestTsconfig(directory, eslint);
    for (const ancestor of typedConfigDirectories(directory)) {
      const candidate = posix.join(ancestor, 'tsconfig.json');
      if (isOutsideProjectRoot(candidate, projectRoot)) {
        candidates.add(`{workspaceRoot}/${candidate}`);
      }
      if (candidate === nearest) break;
    }
    if (nearest !== null) {
      resolvedConfigs.add(join(workspaceRoot, nearest));
    }
  }
  const sortedCandidates = [...candidates].sort();
  if (resolvedConfigs.size === 0) return sortedCandidates;
  const chainInputs = typescriptConfigChainInputs([...resolvedConfigs], workspaceRoot, parsedTsconfigs).inputs.filter(
    (input) => !candidates.has(input),
  );
  return [...sortedCandidates, ...chainInputs];
}

type TidyLintMode = 'none' | 'token' | 'project';

function resolveTidyLintMode(workspaceRoot: string): TidyLintMode {
  if (!TIDY_CONFIG_FILES.some((name) => existsSync(join(workspaceRoot, name)))) return 'none';
  return readTidyHookPatterns(workspaceRoot) !== null ? 'token' : 'project';
}

function projectLintCommands(
  projectRoot: string,
  workspaceRoot: string,
  eslint: EslintWorkspace | null,
  tidyMode: TidyLintMode,
  parsedTsconfigs: Map<string, unknown>,
): {
  commands: string[];
  inputs: string[];
  tsconfigInputs: string[];
  eslintFileSet: EslintFileSet | null;
  typed: TypedEslintConfig | null;
  oxlint: OxlintConfig | null;
  hasLintSources: boolean;
  runsTidy: boolean;
  usesTidyToken: boolean;
} {
  const commands: string[] = [];
  const inputs: string[] = [];
  let tsconfigInputs: string[] = [];
  let eslintFileSet: EslintFileSet | null = null;
  let typed: TypedEslintConfig | null = null;
  let oxlint: OxlintConfig | null = null;
  let hasLintSources = false;
  let runsTidy = false;
  let usesTidyToken = false;
  const quote = (path: string) => `'${path.replaceAll("'", "'\"'\"'")}'`;
  if (tidyMode !== 'none') {
    runsTidy = true;
    if (tidyMode === 'token') {
      usesTidyToken = true;
      commands.push(tidyCommand(`check --skip-unknown ${TIDY_SOURCES_TOKEN}`));
    } else {
      commands.push(tidyCommand(`check --skip-unknown ${quote(projectRoot)}`));
    }
  }
  if (eslint !== null) {
    const sources = eslintSources(workspaceRoot, projectRoot, eslint.sources, eslint.sourcesCache);
    inputs.push(...sources.inputs);
    // The commands name no file: a graph the daemon serves past a deletion or an addition would hand the linter a
    // pattern no file matches, or leave a new file unlinted. The all-verdicts executor resolves the token when it runs,
    // and the list beside the command is the file set this graph resolved, for the inspectors that read it.
    if (sources.files.length > 0) {
      hasLintSources = true;
      if (eslint.hasEslintConfig) {
        // Legacy workspace ESLint path (`eslint.config.*`).
        eslintFileSet = {
          command: lintBunCommand(`lint --no-script --type-aware --no-warn-ignored -f stylish ${ESLINT_SOURCES_TOKEN}`),
          files: sources.files,
        };
        commands.push(eslintFileSet.command);
        tsconfigInputs = lintTsconfigInputs(eslintFileSet.files, projectRoot, workspaceRoot, eslint, parsedTsconfigs);
        typed = nearestTypedConfig(workspaceRoot, projectRoot, eslint);
        if (typed !== null) {
          commands.push(
            `eslint --no-config-lookup --no-warn-ignored -c ${quote(typed.config)} ${ESLINT_SOURCES_TOKEN}`,
          );
        }
      } else if (eslint.nativeTypedLinter !== null) {
        // Native TypeScript Compiler API typed-AST lint pass (retires ESLint + eslint-stdout).
        const nativeCommand =
          eslint.nativeTypedLinter === 'local-entry'
            ? `bun ${LOCAL_TYPED_LINTER_ENTRY} --strict-boundaries ${ESLINT_SOURCES_TOKEN}`
            : `smoo lint --strict-boundaries ${ESLINT_SOURCES_TOKEN}`;
        eslintFileSet = {
          command: nativeCommand,
          files: sources.files,
        };
        commands.push(eslintFileSet.command);
        tsconfigInputs = lintTsconfigInputs(eslintFileSet.files, projectRoot, workspaceRoot, eslint, parsedTsconfigs);
      }
      oxlint = nearestOxlintConfig(workspaceRoot, projectRoot, eslint);
      if (oxlint !== null) {
        const command = eslint.hasEslintConfig
          ? `oxlint -A all -A nursery -c ${quote(oxlint.config)} ${ESLINT_SOURCES_TOKEN}`
          : `oxlint -c ${quote(oxlint.config)} ${ESLINT_SOURCES_TOKEN}`;
        commands.push(command);
        if (eslintFileSet === null) {
          eslintFileSet = {
            command,
            files: sources.files,
          };
        }
      }
    }
  }
  return { commands, inputs, tsconfigInputs, eslintFileSet, typed, oxlint, hasLintSources, runsTidy, usesTidyToken };
}

type NapiArchitecture = 'arm64' | 'x64';
type NapiTargetFamily = 'linux' | 'macos';

/** A host's directory under a package's `dist/bin`, as `@smoothbricks/cowshed`'s launcher names it. */
const EXECUTABLE_PLATFORM_DIRECTORY: Readonly<Record<NapiTargetFamily, Readonly<Record<NapiArchitecture, string>>>> = {
  linux: { arm64: 'linux-arm64', x64: 'linux-x64' },
  macos: { arm64: 'darwin-arm64', x64: 'darwin-x64' },
};

interface NapiPlatform {
  architecture: NapiArchitecture;
  targetFamily: NapiTargetFamily;
}

function napiPlatform(platform: NodeJS.Platform, architecture: string): NapiPlatform | null {
  const targetFamily = platform === 'darwin' ? 'macos' : platform === 'linux' ? 'linux' : null;
  const targetArchitecture = architecture === 'arm64' ? 'arm64' : architecture === 'x64' ? 'x64' : null;
  return targetFamily !== null && targetArchitecture !== null
    ? { architecture: targetArchitecture, targetFamily }
    : null;
}

function sameNapiPlatform(left: NapiPlatform, right: NapiPlatform | null): boolean {
  return left.architecture === right?.architecture && left.targetFamily === right.targetFamily;
}

function hostPlatformTargetNames(targetNames: Iterable<string>, hostPlatform: NapiPlatform | null): string[] {
  if (hostPlatform === null) return [];
  const suffix = `-${hostPlatform.architecture}-${hostPlatform.targetFamily}`;
  return [...new Set(targetNames)].filter((name) => name.endsWith(suffix)).sort();
}

/**
 * The reserved suffixes name targets that EMIT an artifact, and the `build`
 * aggregate is a list of those. Handing Nx the raw `*-<family>` globs let it
 * match on suffix alone, and a test runner collides by construction whenever
 * its name ends in a family: `*-js`, `*-web`, `*-html`, `*-css`, `*-android`,
 * `*-native`, `*-napi`, `*-bun`, `*-wasm`.
 *
 * So the rule is the CLASS, not one namespace: a target that RUNS tests is
 * never a build output, however it is spelled. Expanding the families here
 * rather than delegating to Nx's matcher is what makes that expressible, and
 * `package-target-policy` reads the same two predicates to decide whether a
 * hand-declared aggregate is naming an edge this list already produces.
 */
function buildOutputTargetNames(targetNames: Iterable<string>): string[] {
  return [...new Set(targetNames)]
    .filter((name) => isBuildOutputTargetName(name) && !isTestRunnerTargetName(name))
    .sort();
}

//#region smoo!n/rust-output-target-inference
// Cargo workspace inference: a package.json sitting next to a Cargo.toml that
// declares [workspace] gets direct cargo-test/test targets, cargo-lint feeding
// the lint aggregate, mutation (cargo-mutants), and bench. Cargo output families
// use tool-native metadata: N-API comes from package.json napi metadata; Wasm
// comes from [package.metadata.smoothbricks.wasm-bindgen] in a crate manifest.
const CARGO_WORKSPACE_PATTERN = /^\s*\[workspace\]/m;
//#endregion
const CARGO_INPUTS = [
  '{projectRoot}/**/*.rs',
  '{projectRoot}/**/Cargo.toml',
  '{projectRoot}/**/.cargo/config.toml',
  // Shell scripts a `.cargo/config.toml` points at — linker, runner, and rustc wrappers — decide
  // what the compiler produces as surely as the config naming them does. Tracking the config
  // without its shims caches an artifact against a toolchain that has since changed. Only `*.sh`
  // is swept: `scripts/` also holds project tooling that has nothing to do with a cargo build.
  '{projectRoot}/scripts/*.sh',
  '!{projectRoot}/**/target/**',
];
// A Cargo output is a function of Rust sources and the toolchain, not of the
// npm package that ships it. `{projectRoot}/package.json` and the lockfile
// used to be inputs here, and a release bumps exactly those two (the version
// step runs before the build), so every publish recompiled every native
// binary on every platform for a change to a version string. What the N-API
// build really reads is the package's `napi` block (binary name, targets) and
// the `@napi-rs/cli` it runs; those are hashed as such by napiInputs(). The
// locked crates are each cached cargo target's lock-scope node (below).
const CARGO_OUTPUT_INPUTS = CARGO_INPUTS;
/** The lockfiles of crates no resolved Cargo workspace claims, which have no lock-scope node. */
const UNRESOLVED_CARGO_LOCK_INPUT = '{projectRoot}/**/Cargo.lock';
/**
 * The files `cargo-fetch` reads: the manifests and the lock that name the crates, and the Cargo configuration that says
 * where they come from. With the registry's state (cargoFetchedInput) they are its key. Unnamed, Nx plans every file of
 * the project, which for a repository-root project includes its symlinked managed files, and a receipt binds no
 * symlink. That workspace's members belong to other projects, so its globs start at the repository root.
 */
function cargoFetchInputs(projectRoot: string): string[] {
  const base = projectRoot === '.' ? '{workspaceRoot}' : '{projectRoot}';
  return [`${base}/**/Cargo.toml`, `${base}/**/Cargo.lock`, `${base}/**/.cargo/config.toml`, `!${base}/**/target/**`];
}
/** A full cargo-mutants sweep's wall-clock backstop: a sweep takes hours, and a hung one must still end. */
const MUTATION_TIMEOUT_MS = 6 * 60 * 60 * 1000;
// The toolchain half of a cargo task's identity lives in its own module
// because `smoo monorepo validate` reads the same entries to refuse a
// declaration that drops any of them. See cargo-toolchain-policy.ts for why it
// is the declared pin and the shell's declared programs, not the ambient environment.

/** A runtime input that changes when the file's bytes do: the runtime hashes the file itself. */
function fileHashInput(path: string): { runtime: string } {
  return runtimeInput(
    `bun -e 'console.log(new Bun.CryptoHasher("sha256").update(require("node:fs").readFileSync(process.argv[1])).digest("hex"))' ${shellWord(path)}`,
  );
}

/**
 * The bytes of a file that arrives from elsewhere, as a runtime input: their SHA-256, streamed, or `absent`. A task
 * that needs the file fails without it, and Nx caches no failure, so no cached run is keyed on `absent`.
 */
export function arrivedFileHashInput(path: string): { runtime: string } {
  const hash =
    'const file = Bun.file(process.argv[1]); const hash = new Bun.CryptoHasher("sha256"); ' +
    'if (!(await file.exists())) console.log("absent"); ' +
    'else { for await (const chunk of file.stream()) hash.update(chunk); console.log(hash.digest("hex")); }';
  return runtimeInput(`bun -e ${shellWord(hash)} ${shellWord(path)}`);
}
/**
 * One shell command that runs `steps` in order and stops at the first failure.
 *
 * For a step that CONSUMES what an earlier step produces — the test build's
 * metadata needs its directory, `wasm-bindgen` reads the `.wasm` that `cargo build` writes.
 * The order lives in the command because that is the only place a
 * producer-consumer pair inside one task can state it: `nx:run-commands`'
 * `commands` array is a set of independent commands that Nx runs side by side.
 */
function sequence(steps: readonly string[]): string {
  return steps.join(' && ');
}

/**
 * Everything a target actually runs, as one string. `nx:run-commands` accepts
 * either spelling and inference asks four questions of the text — does it run
 * frozen cargo, which tool's version keys its cache, which target directories
 * does it write — so the two shapes collapse here once rather than at each ask.
 */
function targetCommandText(target: TargetConfiguration): string {
  const command: unknown = target.options?.command;
  const commands: unknown = target.options?.commands;
  return [
    typeof command === 'string' ? command : '',
    target.options?.nativeTest === undefined ? '' : 'cargo --frozen nextest list',
    ...(Array.isArray(commands) ? commands.filter((entry) => typeof entry === 'string') : []),
  ].join('\n');
}
/**
 * The N-API build's inputs beyond the Cargo sources: the toolchain identity,
 * the package's `napi` block, which names the binary and the targets, and the
 * resolved version of the npm package that drives the build (the napi CLI on
 * macOS; none on Linux, where devenv's zig and cargo-zigbuild are covered by
 * the identity). Neither the package version nor any other lockfile entry is part
 * of the artifact.
 *
 * The identity is stated here rather than inherited: neither `napi build` nor the
 * `cargo-zigbuild` executor spells `cargo --frozen`, which is how every other
 * cached cargo target acquires its toolchain identity. Without it a `.node`
 * linked against one toolchain hashed equal to the same sources linked against
 * the next one.
 */
function napiInputs(
  projectRoot: string,
  repoRooted: boolean,
  externalDependencies: readonly string[],
): TargetConfiguration['inputs'] {
  // Runtime inputs execute from the workspace root, so the manifest is named
  // by its path from there whichever way the Cargo invocation is rooted.
  const packageJson = `./${posix.join(projectRoot, 'package.json')}`;
  return [
    CARGO_CLOSURE_INPUT,
    '{projectRoot}/scripts/*.sh',
    ...(repoRooted ? ['{workspaceRoot}/scripts/*.sh'] : []),
    ...cargoToolchainInputs(),
    runtimeInput(`bun -e 'console.log(JSON.stringify(require(${JSON.stringify(packageJson)}).napi ?? null))'`),
    { externalDependencies: [...externalDependencies] },
  ];
}

interface NapiTargetConvention extends NapiPlatform {
  outputName: string;
}

const NAPI_TARGET_CONVENTIONS: Readonly<Record<string, NapiTargetConvention>> = {
  'aarch64-apple-darwin': {
    architecture: 'arm64',
    outputName: 'darwin-arm64',
    targetFamily: 'macos',
  },
  'x86_64-apple-darwin': {
    architecture: 'x64',
    outputName: 'darwin-x64',
    targetFamily: 'macos',
  },
  'aarch64-unknown-linux-gnu': {
    architecture: 'arm64',
    outputName: 'linux-arm64-gnu',
    targetFamily: 'linux',
  },
  'x86_64-unknown-linux-gnu': {
    architecture: 'x64',
    outputName: 'linux-x64-gnu',
    targetFamily: 'linux',
  },
};

/**
 * The glibc symbol-version floor every Linux N-API addon links against.
 * cargo-zigbuild reads it from the target triple's suffix
 * (`x86_64-unknown-linux-gnu.2.17`) and links zig's stubs for exactly that
 * glibc, so the floor is this literal on every host rather than whatever glibc
 * the build machine carries. 2.17 is below Node ≥ 18's own 2.28 floor.
 */
const LINUX_GLIBC_FLOOR = '2.17';

/**
 * Cargo's two profiles. A build target's default options compile `dev`, the
 * profile every local build, test and gate shares, so one `target/` holds one
 * set of units; RELEASE_CONFIGURATION compiles `release` for what ships.
 */
type CargoProfile = 'dev' | 'release';

const CARGO_PROFILE_FLAG: Readonly<Record<CargoProfile, string>> = { dev: '', release: ' --release' };
/** The directory under `target/<triple>/` each profile writes. */
const CARGO_PROFILE_OUTPUT_DIR: Readonly<Record<CargoProfile, string>> = { dev: 'debug', release: 'release' };

/**
 * Where a build that ships writes, per profile. Two directories, never one: Nx restores a task's outputs as a tree, so
 * a dev and a release build that share a path replace each other's restore and neither is a cache hit again. A release
 * build writes where its package ships it (`dist/`, which publishes wholesale); a dev build writes under `.cache/`,
 * which no package publishes and no loader mistakes for a release artifact.
 *
 * The target states each profile's directory once, as its `outputDir` option. Its declared output reads that as
 * `{options.outputDir}` (Nx resolves it against the options of the run's configuration) and its command as
 * `{args.outputDir}` (`nx:run-commands` fills it from the same option), so neither holds a copy that could drift.
 */
const OUTPUT_DIR_OPTION = '{options.outputDir}';
const OUTPUT_DIR_ARGUMENT = '{args.outputDir}';
/** Dev builds of N-API addons (one subdirectory per platform, beside `host`) and of wasm-bindgen's modules. */
const NATIVE_DEV_DIRECTORY = '.cache/native-dev';
const WASM_DEV_DIRECTORY = '.cache/wasm-dev';

/** An addon's directory per profile: `dist/native/<name>` ships, `.cache/native-dev/<name>` is for local builds. */
function nativeOutputPaths(name: string): Readonly<Record<CargoProfile, string>> {
  return { dev: `${NATIVE_DEV_DIRECTORY}/${name}`, release: `dist/native/${name}` };
}

/**
 * Cargo's default target directory for a crate, relative to the command's cwd:
 * `target/` beside the workspace root that owns the crate, or beside the
 * crate's own manifest when no workspace claims it. Naming it rather than
 * passing `--target-dir` keeps the wasm build in the directory every other
 * build of the same workspace writes.
 */
function cargoWasmTargetDirectory(
  projectRoot: string,
  config: ResolvedCargoWasmConfig,
  repoRooted: boolean,
  cargoWorkspace: CargoWorkspace | undefined,
): string {
  const cwd = repoRooted ? '.' : projectRoot;
  const crateDir = posix.join(cwd, posix.dirname(config.manifestPath));
  const owner = cargoWorkspace?.packages.some(
    (plan) => posix.join(cargoWorkspace.projectRoot, plan.package.dir) === crateDir,
  )
    ? cargoWorkspace.projectRoot
    : crateDir;
  return posix.relative(cwd, posix.join(owner, 'target'));
}

function createCargoWasmTarget(
  projectRoot: string,
  config: ResolvedCargoWasmConfig,
  repoRooted: boolean,
  cargoTargetDirectory: string,
): TargetConfiguration {
  const outputDirectory = repoRooted ? posix.join(projectRoot, OUTPUT_DIR_ARGUMENT) : OUTPUT_DIR_ARGUMENT;
  const cargoSelection = repoRooted ? `-p ${config.cargoPackage}` : `--manifest-path ${config.manifestPath}`;
  const buildCommand = (profile: CargoProfile): string =>
    sequence([
      cargoFrozen(`build${CARGO_PROFILE_FLAG[profile]} --target wasm32-unknown-unknown ${cargoSelection}`),
      ...config.targets.map(
        ({ bindgenTarget, outputName }) =>
          `wasm-bindgen --target ${bindgenTarget} --out-dir ${outputDirectory}/${outputName} ` +
          `${cargoTargetDirectory}/wasm32-unknown-unknown/${CARGO_PROFILE_OUTPUT_DIR[profile]}/${config.libraryName}.wasm`,
      ),
    ]);
  return {
    executor: 'nx:run-commands',
    metadata: CARGO_PRODUCER_METADATA,
    cache: true,
    dependsOn: ['^build'],
    inputs: repoRooted
      ? [CARGO_CLOSURE_INPUT, '{workspaceRoot}/scripts/*.sh', '{projectRoot}/scripts/*.sh']
      : CARGO_OUTPUT_INPUTS,
    outputs: [`{projectRoot}/${OUTPUT_DIR_OPTION}/`],
    options: {
      command: buildCommand('dev'),
      cwd: repoRooted ? '.' : projectRoot,
      outputDir: WASM_DEV_DIRECTORY,
    },
    configurations: {
      [RELEASE_CONFIGURATION]: { command: buildCommand('release'), outputDir: config.outputDirectory },
    },
  };
}

/**
 * The record writer's bytes, for a target that runs it after its build, where this workspace builds it: the writer
 * decides the `.build-inputs.json` the target's outputs hold, so a change to what a record states re-keys the target
 * and no cache hit restores a record in the old form. An installed writer is its package's, keyed as the package.
 */
function buildInputsToolInputs(
  nativeTools: NativeTools | null,
): { dependentTasksOutputFiles: string; transitive: false }[] {
  return nativeTools !== null && nativeToolDependsOn(nativeTools, 'build-inputs').length > 0
    ? [{ dependentTasksOutputFiles: `**/dist/bin/${nativeTools.platform}/smoo-nx-build-inputs`, transitive: false }]
    : [];
}
/**
 * One foreign triple's test archive, and the target that EXECUTES it.
 *
 * The one place a test archive exists: binaries built on one platform and run
 * on another travel as a file, while a same-platform run executes
 * its selected Cargo test binaries where they were built. Same tool config
 * layering and `--workspace-remap .` on the run as the in-place runners;
 * `--target <triple>` and an archive file per triple, because those archives
 * coexist as declared Nx outputs and one path for two triples would let a
 * restored cache serve the wrong machine's binaries.
 *
 * `cargo-nextest` where every other cargo target spells `cargo --frozen`, and
 * that is measured, not stylistic: cargo overwrites `CARGO` with its own path
 * for every subcommand it launches, so `cargo nextest` erases the cross cargo
 * driver a repository exports through `CARGO` — the only seam nextest has for
 * one. Invoking `cargo-nextest` directly leaves that driver intact, and
 * `--frozen` moves onto nextest, which forwards it to both inner cargo calls
 * (measured: `metadata … --frozen` and `test --no-run … --frozen`).
 *
 * The archive target therefore states `CARGO_FETCH_TARGET` and the toolchain
 * inputs itself: both are otherwise attached by matching the
 * `cargo --frozen` prefix in a command, and this command does not carry it.
 *
 * The RUNNER declares no dependency on the archive. That is the whole point of
 * splitting the pair: it runs on a machine where the triple is native and the
 * archive arrived as a file, so a dependency edge would ask that machine to
 * cross-build what it was sent. It is cached on the archive's own bytes, the
 * binaries it runs, never on the sources: a key of sources would vouch for
 * binaries this machine did not build. It is also the one cargo target that
 * needs no cargo: `nextest run --archive-file` extracts prebuilt binaries and
 * never invokes cargo (measured, zero invocations).
 */
async function createCargoCrossTestTargets(
  workspaceRoot: string,
  cargoWorkspace: CargoWorkspace,
  toolConfig: string,
  crossTarget: CargoCrossTestTarget,
  archiveInputs: NonNullable<TargetConfiguration['inputs']>,
  pluginInstalled: boolean,
  projectName: string,
  pluginProject: string | undefined,
): Promise<Record<string, TargetConfiguration>> {
  const projectRoot = cargoWorkspace.projectRoot;
  const { target: triple, cargo } = crossTarget;
  const archiveExecutor = 'nx:run-commands';
  const runExecutor = '@smoothbricks/nx-plugin:bounded-exec';
  const archiveHelperRel = posix.join(
    posix.relative(projectRoot, '.'),
    'node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-cross-test-archive.js',
  );
  const pluginDep =
    pluginProject !== undefined && pluginProject !== projectName
      ? [{ projects: [pluginProject], target: 'build' }]
      : [];

  const makeFallbackArchiveTarget = (
    archiveFile: string,
    selectionFlag: string,
    inputs: NonNullable<TargetConfiguration['inputs']>,
    extraDependsOn: TargetConfiguration['dependsOn'],
    lockNodes: string[],
  ) => {
    const archiveCommand = sequence([
      `mkdir -p ${posix.dirname(archiveFile)}`,
      `cargo-nextest nextest archive ${selectionFlag} --target ${triple} --frozen ` +
        `--archive-file ${archiveFile} --user-config-file none ${toolConfig}`,
    ]);
    return {
      executor: archiveExecutor,
      metadata: CARGO_PRODUCER_METADATA,
      cache: true,
      inputs: [
        ...inputs,
        ...cargoToolchainInputs(),
        ...(cargo === undefined ? [] : [`{projectRoot}/${cargo}`]),
        cargoRuntimeInput(projectRoot, 'rustc -vV && cargo -V && cargo nextest --version'),
        {
          externalDependencies: cargoCommandNpmPackages({ executor: archiveExecutor }, archiveCommand, pluginInstalled),
        },
        ...(lockNodes.length > 0 ? [{ externalDependencies: lockNodes }] : []),
      ],
      outputs: [`{projectRoot}/${archiveFile}`],
      dependsOn: [CARGO_FETCH_TARGET, ...(extraDependsOn ?? [])],
      options: {
        command: archiveCommand,
        cwd: projectRoot,
        ...(cargo === undefined ? {} : { env: { CARGO: cargo } }),
      },
    };
  };

  const makeRunnerTarget = (archiveFile: string, lockNode: string) => {
    const runCommand =
      `cargo-nextest nextest run --archive-file ${archiveFile} --workspace-remap . ` +
      `--no-tests=pass --user-config-file none ${toolConfig}`;
    return {
      executor: runExecutor,
      cache: true,
      inputs: [
        arrivedFileHashInput(posix.join(projectRoot, archiveFile)),
        `{projectRoot}/${NEXTEST_REPO_CONFIG_PATH}`,
        fileHashInput(PLUGIN_NEXTEST_CONFIG_PATH),
        ...cargoToolchainInputs(),
        cargoRuntimeInput(projectRoot, 'cargo-nextest nextest --version'),
        { externalDependencies: cargoCommandNpmPackages({ executor: runExecutor }, runCommand, pluginInstalled) },
        { externalDependencies: [lockNode] },
      ],
      outputs: [],
      dependsOn: [],
      options: {
        command: runCommand,
        cwd: projectRoot,
        idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
      },
    };
  };

  const plans = [...cargoWorkspace.packages].sort((left, right) => left.package.name.localeCompare(right.package.name));
  if (plans.length === 0) {
    const archiveFile = cargoCrossTestArchiveFile(triple);
    return {
      [cargoCrossTestArchiveTargetName(triple)]: makeFallbackArchiveTarget(
        archiveFile,
        '--workspace',
        archiveInputs,
        undefined,
        [cargoLockNodeName(projectRoot)],
      ),
      [cargoCrossTestTargetName(triple)]: makeRunnerTarget(archiveFile, cargoLockNodeName(projectRoot)),
    };
  }

  // Two-stage zero-lock cross-test archiving:
  //   1. `cargo-cross-test-build-<triple>` compiles every workspace test binary in ONE multicore
  //      Cargo invocation across all CPU cores (eliminating per-slice `target/.cargo-lock` contention)
  //      and writes a 64-byte deterministic build key beside the compiled metadata in `target/`.
  //   2. Per-slice `cargo-cross-test-crate-archive-<slice>-<triple>` leaves pack each slice's
  //      `.tar.zst` in parallel with zero Cargo invocations (falling back to `cargo-nextest archive`
  //      only if `target/` lacks a matching build key or custom `archive.include` is configured).
  const buildTargetName = cargoCrossTestBuildTargetName(triple);
  const keyFile = cargoCrossTestBuildKeyFile(triple);
  const buildCommand = `node ${archiveHelperRel} build --triple ${triple} --key-file ${keyFile} ${toolConfig}`;

  const makeBuildTarget = () => ({
    executor: archiveExecutor,
    metadata: CARGO_PRODUCER_METADATA,
    cache: true,
    inputs: [
      ...archiveInputs,
      ...cargoToolchainInputs(),
      ...(cargo === undefined ? [] : [`{projectRoot}/${cargo}`]),
      cargoRuntimeInput(projectRoot, 'rustc -vV && cargo -V && cargo nextest --version'),
      {
        externalDependencies: cargoCommandNpmPackages({ executor: archiveExecutor }, buildCommand, pluginInstalled),
      },
      { externalDependencies: [cargoLockNodeName(projectRoot)] },
    ],
    outputs: [`{projectRoot}/${keyFile}`],
    dependsOn: [CARGO_FETCH_TARGET, ...pluginDep],
    options: {
      command: buildCommand,
      cwd: projectRoot,
      ...(cargo === undefined ? {} : { env: { CARGO: cargo } }),
    },
  });

  const makePackTarget = (
    pkgName: string,
    archiveFile: string,
    sliceFlags: readonly string[],
    inputs: NonNullable<TargetConfiguration['inputs']>,
    extraDependsOn: TargetConfiguration['dependsOn'],
  ) => {
    const flags = sliceFlags.length > 0 ? ` ${sliceFlags.join(' ')}` : '';
    const packCommand =
      `node ${archiveHelperRel} pack --triple ${triple} --package ${pkgName} ` +
      `--key-file ${keyFile} --archive-file ${archiveFile}${flags} ${toolConfig}`;
    return {
      executor: archiveExecutor,
      metadata: CARGO_PRODUCER_METADATA,
      cache: true,
      inputs: [
        ...inputs,
        ...cargoToolchainInputs(),
        ...(cargo === undefined ? [] : [`{projectRoot}/${cargo}`]),
        cargoRuntimeInput(projectRoot, 'rustc -vV && cargo -V && cargo nextest --version'),
        {
          externalDependencies: cargoCommandNpmPackages({ executor: archiveExecutor }, packCommand, pluginInstalled),
        },
      ],
      outputs: [`{projectRoot}/${archiveFile}`],
      dependsOn: [CARGO_FETCH_TARGET, buildTargetName, ...pluginDep, ...(extraDependsOn ?? [])],
      options: {
        command: packCommand,
        cwd: projectRoot,
        ...(cargo === undefined ? {} : { env: { CARGO: cargo } }),
      },
    };
  };

  const out: Record<
    string,
    | ReturnType<typeof makeBuildTarget>
    | ReturnType<typeof makePackTarget>
    | ReturnType<typeof makeRunnerTarget>
    | {
        executor: string;
        cache: boolean;
        inputs: { externalDependencies: string[] }[];
        outputs: string[];
        dependsOn: string[];
      }
  > = {};
  out[buildTargetName] = makeBuildTarget();
  const leafArchiveNames: string[] = [];
  const leafRunnerNames: string[] = [];
  const absoluteCargoRoot = join(workspaceRoot, projectRoot);
  for (const plan of plans) {
    const pkgName = plan.package.name;
    const reads = await cargoTestRunnerInputs(workspaceRoot, cargoWorkspace, [plan.package.dir]);
    const lockNode = cargoLockNodeName(posix.join(projectRoot, plan.package.dir));
    const slices = cargoCrateArchiveSlices(absoluteCargoRoot, plan.package.dir, pkgName);
    for (const slice of slices) {
      const archiveFile = cargoCrossTestArchiveFile(triple, slice.id);
      const leafArchiveName = cargoCrossTestCrateArchiveTargetName(slice.id, triple);
      const leafRunnerName = cargoCrossTestCrateTargetName(slice.id, triple);
      const sliceFlags = [
        ...(slice.lib ? ['--lib'] : []),
        ...(slice.bins ? ['--bins'] : []),
        ...slice.tests.flatMap((name) => ['--test', name]),
      ];
      out[leafArchiveName] = makePackTarget(pkgName, archiveFile, sliceFlags, reads.inputs, reads.dependsOn);
      out[leafRunnerName] = makeRunnerTarget(archiveFile, lockNode);
      leafArchiveNames.push(leafArchiveName);
      leafRunnerNames.push(leafRunnerName);
    }
  }
  out[cargoCrossTestArchiveTargetName(triple)] = {
    executor: 'nx:noop',
    cache: true,
    inputs: [{ externalDependencies: [] }],
    outputs: [],
    dependsOn: leafArchiveNames,
  };
  out[cargoCrossTestTargetName(triple)] = {
    executor: 'nx:noop',
    cache: true,
    inputs: [{ externalDependencies: [] }],
    outputs: [],
    dependsOn: leafRunnerNames,
  };
  return out;
}

function createCargoTestTarget(projectRoot: string): TargetConfiguration {
  return {
    executor: '@smoothbricks/nx-plugin:bounded-exec',
    metadata: CARGO_PRODUCER_METADATA,
    cache: true,
    inputs: CARGO_INPUTS,
    options: {
      command: cargoFrozen('test --workspace'),
      cwd: projectRoot,
      idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
      killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
    },
  };
}

const PLUGIN_NEXTEST_CONFIG = fileURLToPath(new URL('../nextest.toml', import.meta.url));
/**
 * The nextest run-wrapper a serial group names to bound each test's code time.
 * The group's target hashes it, so changing the wrapper reruns the group.
 */
const PLUGIN_NEXTEST_CODE_BOUND = fileURLToPath(new URL('../src/nextest-code-bound.ts', import.meta.url));

const PLUGIN_PACKAGE = '@smoothbricks/nx-plugin';
/**
 * Whether this plugin's code was loaded from an installed npm package: a path
 * through `node_modules`. Not enough alone to name it as an
 * `externalDependencies` entry ({@link pluginInstalledIn}).
 */
const PLUGIN_LOADED_FROM_NODE_MODULES = fileURLToPath(new URL('..', import.meta.url))
  .split(sep)
  .includes('node_modules');

const workspaceProjectPlugins = new Map<string, boolean>();

/**
 * Whether the workspace at `workspaceRoot` runs this plugin as an installed npm package, whose lockfile node an
 * `externalDependencies` entry can name. In the repository that develops it the plugin is a workspace project: the
 * workspace's own `node_modules/@smoothbricks/nx-plugin` resolves to a directory of the workspace outside every
 * `node_modules`, and Nx refuses a workspace project named as an `externalDependencies` entry ("could not be
 * found"), whatever path this process loaded the plugin's code through. A daemon of that repository did load it
 * through one with `node_modules` in it, and every cargo target it inferred afterwards named the plugin, so a gate
 * refused the graph.
 */
export function pluginInstalledIn(
  workspaceRoot: string,
  loadedFromNodeModules = PLUGIN_LOADED_FROM_NODE_MODULES,
): boolean {
  if (!loadedFromNodeModules) return false;
  let workspaceProject = workspaceProjectPlugins.get(workspaceRoot);
  if (workspaceProject === undefined) {
    let linked: string | null = null;
    try {
      linked = relative(realpathSync(workspaceRoot), realpathSync(join(workspaceRoot, 'node_modules', PLUGIN_PACKAGE)));
    } catch {
      // No such package in the workspace: whatever runs the plugin, it is not a project of this workspace.
    }
    workspaceProject =
      linked !== null &&
      linked !== '' &&
      !isAbsolute(linked) &&
      linked !== '..' &&
      !linked.startsWith(`..${sep}`) &&
      !linked.split(sep).includes('node_modules');
    workspaceProjectPlugins.set(workspaceRoot, workspaceProject);
  }
  return !workspaceProject;
}
/**
 * The npm packages a cached cargo target runs, for its `externalDependencies`.
 * Cargo runs none. A target this plugin's executor runs, or whose command reads
 * the installed plugin's files (the nextest tool config, the test-binaries
 * helper), runs the plugin. Without the input Nx keys every task whose
 * executor is not an `@nx/` one on every package in the lockfile, so a
 * lockfile-only commit re-ran every cargo verdict.
 */
export function cargoCommandNpmPackages(
  target: TargetConfiguration,
  commandText: string,
  installed: boolean,
): string[] {
  const runsPlugin =
    target.executor?.startsWith(`${PLUGIN_PACKAGE}:`) === true ||
    commandText.includes(`node_modules/${PLUGIN_PACKAGE}/`);
  return installed && runsPlugin ? [PLUGIN_PACKAGE] : [];
}

/**
 * How far the versionless manifest treatment reaches in this workspace.
 *
 * The JSON half costs nothing: Nx hashes a `json` input in its own hasher.
 * `null` means even that is off, because the running Nx predates the input
 * type and would reject the entry rather than ignore it — the plugin is
 * published, so an older consumer gets today's inputs instead of a broken
 * hash.
 *
 * The crate half asks nothing of the workspace at all. The digest is computed
 * right here, in the process that is already reading those manifests, and
 * rides into the project's named inputs as a literal — so there is no command
 * to install and nothing to look for before the treatment is safe to declare.
 */
interface VersionlessManifestPolicy {
  /**
   * Whether a dependency's manifests can be hashed versionlessly too.
   *
   * `{ input, dependencies: true }` resolves the named input in EACH
   * dependency's own context, and Nx throws when a dependency has no
   * definition for it. A project this plugin never inferred — a project.json
   * project with no package.json — has none, so the transitive half is only
   * safe once nx.json defines the name workspace-wide. That definition is what
   * a consumer opts in with; without it the dependency half stays `^production`.
   */
  transitive: boolean;
}

function versionlessManifestPolicy(context: CreateNodesContextV2): VersionlessManifestPolicy | null {
  if (!supportsJsonInputs()) return null;
  return { transitive: context.nxJsonConfiguration.namedInputs?.[VERSIONLESS_PRODUCTION_INPUT] !== undefined };
}

/**
 * The crate manifests' exclusion and the digest that stands in for them, or
 * nothing at all when this process cannot read them.
 *
 * Fail-closed, and the only direction that is safe: excluding the manifests
 * with no digest replacing them would stop a real dependency change from
 * invalidating anything, and neither Nx nor this plugin would say a word.
 * Handing back the empty list leaves the raw manifests in the fileset — one
 * cache miss per release, which is what the workspace has today.
 */
async function versionlessCrateInputs(
  projectRoot: string,
  workspaceRoot: string,
  indexedManifests?: ReadonlySet<string>,
): Promise<string[]> {
  try {
    const digest = await hashVersionlessCrateManifests(projectRoot, workspaceRoot, indexedManifests);
    return [VERSIONLESS_CRATE_EXCLUSION, `${VERSIONLESS_CRATE_DIGEST_PREFIX}${digest}`];
  } catch (error) {
    // Out loud: a silent degrade here reads as "the release stopped costing a
    // rebuild", which is the same thing a wrong hash reads as.
    process.stderr.write(
      `@smoothbricks/nx-plugin: hashing the crate manifests under ${projectRoot} failed (${
        error instanceof Error ? error.message : String(error)
      }); hashing them raw instead, so a release invalidates this project's checks.\n`,
    );
    return [];
  }
}

/**
 * Whether the Nx that is RUNNING understands a `json` input. Read from the
 * loaded module rather than the workspace, because that is the hasher which
 * will receive the entry.
 */
function supportsJsonInputs(): boolean {
  const version = readJsonFile<{ version?: unknown }>(
    createRequire(import.meta.url).resolve('nx/package.json'),
  ).version;
  if (typeof version !== 'string') return false;
  const [major = 0, minor = 0] = version.split('.', 2).map(Number);
  const [minimumMajor, minimumMinor] = JSON_INPUT_MINIMUM_NX;
  return major > minimumMajor || (major === minimumMajor && minor >= minimumMinor);
}

type CreateNodesHandler = CreateNodesV2[1];

/**
 * Whether this plugin's latest node pass in this process threw. Nx then keeps a partial graph, reports the pass's
 * error and still calls `createMetadata`, with no sign that the graph is partial. The graph policies judge final
 * graphs: on a partial one, targets this plugin never inferred take Nx's fallback outputs and edges, and a refusal
 * there names faults the workspace does not have, after the error that caused them.
 */
let nodePassFailed = false;

function createNodesHandler(hostPlatform: NapiPlatform | null): CreateNodesHandler {
  const infer: CreateNodesHandler = async (projectConfigurationFiles, options, context) => {
    const results: CreateNodesResultV2 = [];
    const errors: Array<[file: string | null, error: Error]> = [];
    let cargoWorkspaces: CargoWorkspace[];
    let eslint: EslintWorkspace | null;
    let nativeTools: NativeTools | null;
    let lockfileNodes: Record<string, ProjectGraphExternalNode>;
    try {
      const generatedBy = isRecord(options) ? options.cargoTestGeneratedBy : undefined;
      if (generatedBy !== undefined && typeof generatedBy !== 'string') {
        throw new Error('cargoTestGeneratedBy must name an existing project:target');
      }
      cargoWorkspaces = await resolveCargoWorkspaces(
        projectConfigurationFiles,
        context.workspaceRoot,
        hostPlatform,
        generatedBy,
      );
      eslint = await eslintWorkspace(context.workspaceRoot);
      nativeTools =
        hostPlatform === null
          ? null
          : await resolveNativeTools(
              context.workspaceRoot,
              projectConfigurationFiles,
              EXECUTABLE_PLATFORM_DIRECTORY[hostPlatform.targetFamily][hostPlatform.architecture],
              scriptcTargetName(hostPlatform),
            );
      lockfileNodes = builtOutputLockfileNodes(options, context);
    } catch (error) {
      throw new AggregateCreateNodesError([[null, error instanceof Error ? error : new Error(String(error))]], results);
    }
    const versionless = versionlessManifestPolicy(context);
    const tidyMode = resolveTidyLintMode(context.workspaceRoot);
    const hasBunToolchainNamedInput = context.nxJsonConfiguration.namedInputs?.bunToolchain !== undefined;
    const parsedTsconfigs = new Map<string, unknown>();

    await Promise.all(
      projectConfigurationFiles.map(async (packageJsonPath) => {
        try {
          if (isManagedPackageJsonSource(packageJsonPath) || isBuildOutputPackageJson(packageJsonPath)) {
            // smoo monorepo managed raw/templates are source copies, not projects.
            // Dogfood trees symlink live paths here; discovering both doubles names.
            // A package.json a build wrote (napi's platform dirs, dist, cargo's
            // target, a package cache) is an artifact, never a project: inferring
            // one races every task that rebuilds the graph against the build that
            // is writing it, and a name collision drops the real project.
            results.push([packageJsonPath, {}]);
            return;
          }
          results.push([
            packageJsonPath,
            await createProjectTargets(
              packageJsonPath,
              context.workspaceRoot,
              hostPlatform,
              nativeTools,
              cargoWorkspaces,
              eslint,
              versionless,
              tidyMode,
              hasBunToolchainNamedInput,
              parsedTsconfigs,
            ),
          ]);
        } catch (error) {
          errors.push([packageJsonPath, error instanceof Error ? error : new Error(String(error))]);
        }
      }),
    );

    // The root manifest's result carries the lockfile's package nodes, as it carries the root's lock-scope node.
    if (Object.keys(lockfileNodes).length > 0) {
      const rootIndex = results.findIndex(([file]) => file === 'package.json');
      const rootResult = results[rootIndex];
      if (rootResult === undefined) {
        errors.push([
          null,
          new Error('builtOutputPackages needs a root package.json to publish the lockfile nodes on'),
        ]);
      } else {
        const [file, result] = rootResult;
        results[rootIndex] = [file, { ...result, externalNodes: { ...lockfileNodes, ...result.externalNodes } }];
      }
    }
    if (cargoWorkspaces.length > 0) {
      persistIncludeScans(context.workspaceRoot);
    }
    if (errors.length > 0) {
      throw new AggregateCreateNodesError(errors, results);
    }

    return results;
  };

  return async (...args) => {
    try {
      const results = await infer(...args);
      nodePassFailed = false;
      return results;
    } catch (error) {
      nodePassFailed = true;
      throw error;
    }
  };
}

export function createNodesV2ForPlatform(platform: NodeJS.Platform, architecture: string): CreateNodesV2 {
  return ['**/package.json', createNodesHandler(napiPlatform(platform, architecture))];
}

export const createNodesV2: CreateNodesV2 = [
  '**/package.json',
  (...args) => createNodesHandler(napiPlatform(process.platform, process.arch))(...args),
];

function isManagedPackageJsonSource(packageJsonPath: string): boolean {
  const normalized = packageJsonPath.replaceAll('\\', '/');
  return normalized.includes('/managed/raw/') || normalized.includes('/managed/templates/');
}

/** Directories only builds write into; a package.json found under one is an output. */
const BUILD_OUTPUT_SEGMENTS = ['/node_modules/', '/dist/', '/target/', '/.cache/', '/.nx/'];

function isBuildOutputPackageJson(packageJsonPath: string): boolean {
  const normalized = `/${packageJsonPath.replaceAll('\\', '/')}`;
  return BUILD_OUTPUT_SEGMENTS.some((segment) => normalized.includes(segment));
}

/**
 * Nx accepts one pre/post task-hook pair per plugin. Two independent observers share it: the controller's task-results
 * hint and the opt-in producer completion receipts. Each sees the same options and run context; neither reads the
 * other's output. The hint is recorded first so a producer-receipt bug cannot cost the controller its evidence. The
 * pair also serves a run that inherits no CPU pool its own, which every task inherits (`run-cpu-pool.ts`), and closes
 * it when the run ends, and a run with mbx's pool its mbx reservation endpoint (`mbx-reservations.ts`), which it ends then too. Last, once every task has finished, the post hook starts the reclaim of the
 * superseded Cargo unit generations of each Cargo workspace the run built into, in a process of its own, never on
 * Nx's thread (`@smoothbricks/cargo-retain`).
 */
export const preTasksExecution: PreTasksExecution<ProducerReceiptsOptions> = async (options, context) => {
  const forwarded = refuseForwardedTestArguments(Object.values(context.taskGraph.tasks), context.argv);
  if (!forwarded.ok) throw forwarded.error;
  // Before any task is hashed: a workspace that declares the test-walk check
  // must be able to name its upstream base, or the run fails with that reason.
  assertUpstreamBasePrecondition(context.workspaceRoot);
  preTaskResults(options, context);
  await preProducerReceipts(options, context);
  await serveRunCpuPool(context);
  await serveRunReservations(context);
};
export const postTasksExecution: PostTasksExecution<ProducerReceiptsOptions> = async (options, context) => {
  await postTaskResults(options, context);
  await postProducerReceipts(options, context);
  await closeRunCpuPool(context);
  await closeRunReservations(context);
  await postCargoRetention(options, context);
};

/**
 * The lock-scope nodes' edges: each bun node's to the packages and members its manifest resolves; and, for a workspace
 * that names built-output packages, the lockfile's package edges (`built-output-packages.ts`).
 */
export const createDependencies: CreateDependencies = (options, context) => [
  ...bunLockDependencies(context),
  ...builtOutputLockfileDependencies(options, context),
  ...bunVersionAliasDependencies(context.externalNodes ?? {}),
];

/**
 * Nx invokes this only after merging inferred/declarative targets and every plugin's project dependencies.
 * When this plugin's own node pass failed, Nx keeps a partial graph whose targets take Nx's fallback outputs,
 * so the hook leaves that pass's error as the only report.
 */
export const createMetadata: CreateMetadata = (graph, _options, context) => {
  if (nodePassFailed) return {};
  refuseOverlappingOutputs(graph, context.workspaceRoot);
  refuseBuildTestDependencies(graph, context.workspaceRoot);
  refuseUndeclaredImports(graph);
  return {};
};

export default { createNodesV2, createDependencies, createMetadata, postTasksExecution, preTasksExecution };

interface PackageJson {
  bin?: unknown;
  dependencies?: Record<string, unknown>;
  devDependencies?: Record<string, unknown>;
  name?: string;
  napi?: Record<string, unknown>;
  /** npm's own "never published" flag, which is what makes a package a deployable target rather than a library. */
  private?: boolean;
  /** Native entry overrides (`entries`) and the C the executables call (`ffi`). */
  scriptc?: unknown;
  scripts?: Record<string, unknown>;
  nx?: {
    name?: string;
    metadata?: Record<string, unknown>;
    targets?: Record<string, unknown>;
  };
}

function packageBinOutputs(packageJson: PackageJson, packageJsonPath: string): string[] {
  return [...new Set(packageBinEntries(packageJson, packageJsonPath).values())];
}

/** `package.json#bin` as npm links it: each command's name and executable path; a lone path is the unscoped package's. */
function packageBinEntries(packageJson: PackageJson, packageJsonPath: string): Map<string, string> {
  if (packageJson.bin === undefined) {
    return new Map();
  }
  if (typeof packageJson.bin === 'string') {
    if (packageJson.bin.length === 0) {
      throw new Error(`${packageJsonPath}: bin must not be empty`);
    }
    return new Map([[(packageJson.name ?? '').replace(/^@[^/]*\//, ''), packageJson.bin]]);
  }
  if (!isRecord(packageJson.bin)) {
    throw new Error(`${packageJsonPath}: bin must be a string or an object of executable paths`);
  }
  const entries = new Map<string, string>();
  for (const [name, output] of Object.entries(packageJson.bin)) {
    if (typeof output !== 'string' || output.length === 0) {
      throw new Error(`${packageJsonPath}: bin.${name} must be a non-empty executable path`);
    }
    entries.set(name, output);
  }
  return entries;
}

/** Resolve declared bins and optional package-root-relative native overrides to emit-root-relative modules. */
export function scriptcBinModules(
  bins: ReadonlyMap<string, string>,
  scriptc: unknown,
  packageJsonPath: string,
  javascriptRoot: string,
): Record<string, string> {
  const modulePath = (name: string, entry: string, field: string): string => {
    const emitted = posix.normalize(entry);
    if (!/^[\w.-]+$/.test(name) || !emitted.startsWith(`${javascriptRoot}/`) || !emitted.endsWith('.js')) {
      throw new Error(
        `${packageJsonPath}: ${field} must name JavaScript tsc-js emits under ${javascriptRoot}/ (it is ${entry})`,
      );
    }
    return emitted.slice(javascriptRoot.length + 1);
  };
  const modules: Record<string, string> = Object.fromEntries(bins);
  for (const [name, entry] of bins) {
    modules[name] = modulePath(name, entry, `bin.${name}`);
  }
  if (scriptc === undefined) return modules;
  if (!isRecord(scriptc) || Array.isArray(scriptc)) {
    throw new Error(`${packageJsonPath}: scriptc must be an object`);
  }
  const overrides = scriptc.entries;
  if (overrides === undefined) return modules;
  if (!isRecord(overrides) || Array.isArray(overrides)) {
    throw new Error(`${packageJsonPath}: scriptc.entries must be an object mapping declared bin names to module paths`);
  }
  for (const [name, entry] of Object.entries(overrides)) {
    if (!bins.has(name)) {
      throw new Error(
        `${packageJsonPath}: scriptc.entries.${name} is not declared in bin; entries cannot add executables`,
      );
    }
    if (typeof entry !== 'string' || entry.length === 0) {
      throw new Error(`${packageJsonPath}: scriptc.entries.${name} must be a non-empty module path`);
    }
    modules[name] = modulePath(name, entry, `scriptc.entries.${name}`);
  }
  return modules;
}

/**
 * Every platform a scriptc package ships an executable for, with the triple `SCRIPTC_TARGET` names for it. Linux
 * executables are static musl, as cowshed's CLI is, so one file runs on every distribution.
 */
const SCRIPTC_PLATFORMS: readonly (NapiPlatform & { readonly triple: string })[] = [
  { architecture: 'arm64', targetFamily: 'macos', triple: 'aarch64-macos' },
  { architecture: 'x64', targetFamily: 'macos', triple: 'x86_64-macos' },
  { architecture: 'arm64', targetFamily: 'linux', triple: 'aarch64-linux-musl' },
  { architecture: 'x64', targetFamily: 'linux', triple: 'x86_64-linux-musl' },
];

/**
 * `package.json#scriptc.ffi`: the C a package's executables call through scriptc's FFI, which every platform run stages
 * beside the emitted JavaScript and builds for its triple. Absent for a package that calls no C.
 */
function scriptcFfi(packageJson: PackageJson, packageJsonPath: string): ScriptcNativeFfi | undefined {
  if (packageJson.scriptc === undefined || (isRecord(packageJson.scriptc) && packageJson.scriptc.ffi === undefined)) {
    return undefined;
  }
  const refusal = (what: string): Error =>
    new Error(
      `${packageJsonPath}: scriptc.ffi ${what}; it is { "manifest": "<ffi.json>", "declarations": ` +
        '{ "<source .d.ts>": "<path beside the emitted JavaScript>" }, "sources": ["<C file>"] }',
    );
  const ffi = isRecord(packageJson.scriptc) ? packageJson.scriptc.ffi : undefined;
  if (!isRecord(ffi)) {
    throw refusal('must be an object');
  }
  const { manifest, declarations, sources } = ffi;
  if (typeof manifest !== 'string' || manifest.length === 0) {
    throw refusal('needs a manifest path');
  }
  if (!isRecord(declarations)) {
    throw refusal('needs declarations mapping each source file to its staged path');
  }
  const staged: Record<string, string> = {};
  for (const [source, destination] of Object.entries(declarations)) {
    if (typeof destination !== 'string') {
      throw refusal(`needs declarations mapping each source file to its staged path (${source} is not)`);
    }
    staged[source] = destination;
  }
  if (!Array.isArray(sources)) {
    throw refusal('needs sources, a list of C files');
  }
  const files: string[] = [];
  for (const source of sources) {
    if (typeof source !== 'string') {
      throw refusal('needs sources, a list of C files');
    }
    files.push(source);
  }
  const declared = { manifest, declarations: staged, sources: files };
  const problem = ffiPathProblem(declared);
  if (problem !== undefined) {
    throw refusal(problem);
  }
  return declared;
}

/** The files a target's FFI is built from: change one and every platform's executable is stale. */
function scriptcFfiInputs(ffi: ScriptcNativeFfi | undefined): string[] {
  return ffi === undefined
    ? []
    : [ffi.manifest, ...Object.keys(ffi.declarations), ...ffi.sources].map((path) => `{projectRoot}/${path}`);
}

/** The scriptc target writing `platform`'s executables; its suffix is the platform family the publish legs select. */
function scriptcTargetName(platform: NapiPlatform): string {
  return `scriptc-${platform.architecture}-${platform.targetFamily}`;
}

/**
 * `scriptc-<arch>-<family>`, one per platform in SCRIPTC_PLATFORMS: each `package.json#bin` entry compiled by scriptc
 * to the executable `dist/bin/<platform>/<name>`, from the transformed JavaScript the run itself emits from
 * `tsconfig.lib.json` into private staging, never from `tsc-js`'s output: a platform target's closure stays in its
 * family (package-target-policy.ts) and the four are collected on different hosts, so none depends on a sibling or
 * shares an output with another. A package opts in by declaring `package.json#scriptc` (an object; `{}` when default
 * entries and no FFI suffice), and runs the devenv-pinned `scriptc` on `PATH` keyed by `devenv.lock` and
 * `scriptc --version`. Every host builds every platform the same way, `SCRIPTC_TARGET=<triple>` with zig as the C
 * compiler, so a target's output does not depend on the host that built it, and like every platform target the host's
 * own joins `build` while the publish legs build the rest. The bins name JavaScript below `dist/` beside `bin/`
 * (`dist/ts`), so `tsc-js`'s output and the executables are disjoint.
 */
function scriptcPlatformTargets(
  packageJson: PackageJson,
  packageJsonPath: string,
  projectRoot: string,
  libTsconfigPath: string,
  toolchainInputs: NonNullable<TargetConfiguration['inputs']>,
): Record<string, TargetConfiguration> {
  if (packageJson.scriptc === undefined) {
    return {};
  }
  if (!isRecord(packageJson.scriptc) || Array.isArray(packageJson.scriptc)) {
    throw new Error(`${packageJsonPath}: scriptc must be an object`);
  }
  const javascriptRoot = typescriptOutDir(libTsconfigPath, packageJsonPath);
  const [outputRoot, below] = javascriptRoot?.split('/') ?? [];
  if (javascriptRoot === null || outputRoot !== 'dist' || below === undefined || below === 'bin') {
    throw new Error(
      `${packageJsonPath}: a scriptc package emits its JavaScript below dist/ beside dist/bin; ` +
        `set tsconfig.lib.json compilerOptions.outDir to "dist/ts" (it is ${JSON.stringify(javascriptRoot)})`,
    );
  }
  const entries = packageBinEntries(packageJson, packageJsonPath);
  if (entries.size === 0) {
    throw new Error(`${packageJsonPath}: a scriptc package names the executables it compiles in bin`);
  }
  const modules = scriptcBinModules(entries, packageJson.scriptc, packageJsonPath, javascriptRoot);
  const ffi = scriptcFfi(packageJson, packageJsonPath);
  const targets: Record<string, TargetConfiguration> = {};
  for (const platform of SCRIPTC_PLATFORMS) {
    const outputDirectory = `dist/bin/${EXECUTABLE_PLATFORM_DIRECTORY[platform.targetFamily][platform.architecture]}`;
    targets[scriptcTargetName(platform)] = {
      executor: '@smoothbricks/nx-plugin:scriptc-native',
      cache: true,
      inputs: [
        'production',
        '^production',
        ...toolchainInputs,
        '{projectRoot}/tsconfig.lib.json',
        ...CARGO_TOOLCHAIN_PIN_INPUTS,
        scriptcVersionInput(),
        ...scriptcFfiInputs(ffi),
      ],
      outputs: [...entries.keys()].map((name) => `{projectRoot}/${outputDirectory}/${name}`),
      // The emit type-checks against its dependencies' emitted JavaScript, as tsc-js does.
      dependsOn: ['^*-js'],
      options: {
        cwd: projectRoot,
        tsConfig: 'tsconfig.lib.json',
        triple: platform.triple,
        outputDirectory,
        entries: modules,
        ...(ffi === undefined ? {} : { ffi }),
      },
    };
  }
  return targets;
}

/**
 * The deployment manifests wrangler itself looks for, in its own precedence
 * order. Finding one is HALF the detection: a published library ships one to
 * document a Durable Object binding for its consumers, and that manifest is
 * structurally indistinguishable from a deployable worker's — same `name`,
 * `main` and `compatibility_date`. So presence alone cannot mean deployable,
 * and the other half is `private: true` below.
 *
 * Deploy POLICY is deliberately NOT read from the manifest. `smoo.wrangler.stages`
 * belongs to the CLI, which reads it to decide which secrets a stage requires; a
 * second copy in the graph would disagree the first time a stage was added. And
 * which stages CI actually runs is the four-way tag vocabulary in the CLI's
 * `deploy-tags.ts` — every stage, staging only, excluded, production-on-push —
 * that a flag here could express exactly one of. So a private wrangler project
 * gets the target, and the tags alone decide what CI deploys.
 *
 * A worker deployed by some other mechanism declares its own `options.command`,
 * which replaces this one; the tag is what CI reads either way.
 */
const WRANGLER_CONFIG_FILES = ['wrangler.jsonc', 'wrangler.json', 'wrangler.toml'];

/**
 * ONE target that deploys whichever stage it is handed (`--stage`), never a configuration
 * per stage. Pull-request stages are `prN` for unbounded N, so an enumerated
 * `configurations` map cannot describe the surface that actually exists, and a
 * project carrying both spellings would have two ways to say one thing.
 *
 * No `stage-deploy-target` tag either, deliberately: that tag is the repository's
 * statement that CI deploys this project on every stage, and only the repository
 * can make it. A plugin that tagged what it inferred would enrol every private
 * wrangler project in CI deploys by writing the policy it is supposed to read.
 */
const WRANGLER_DEPLOY_EXECUTOR = '@smoothbricks/nx-plugin:wrangler-deploy';

/**
 * What a deploy uploads: the project's files and its build half's output. Nx keys the
 * `--stage` override with them, so the hash is the artifact and the stage.
 */
const WRANGLER_DEPLOY_INPUTS: NonNullable<TargetConfiguration['inputs']> = [
  'default',
  '^default',
  { dependentTasksOutputFiles: '**/*', transitive: false },
];

async function createProjectTargets(
  packageJsonPath: string,
  workspaceRoot: string,
  hostPlatform: NapiPlatform | null,
  nativeTools: NativeTools | null,
  cargoWorkspaces: readonly CargoWorkspace[],
  eslint: EslintWorkspace | null,
  versionless: VersionlessManifestPolicy | null,
  tidyMode: TidyLintMode,
  hasBunToolchainNamedInput: boolean,
  parsedTsconfigs: Map<string, unknown>,
) {
  const projectRoot = dirname(packageJsonPath);
  const absoluteProjectRoot = join(workspaceRoot, projectRoot);
  const packageJson = await readPackageJson(join(workspaceRoot, packageJsonPath));
  const dependencyManifests = directDependencyManifests(join(workspaceRoot, packageJsonPath), [
    ...Object.keys(packageJson.dependencies ?? {}),
    ...Object.keys(packageJson.devDependencies ?? {}),
  ]);
  const typecheck = typecheckTargets(dependencyManifests);
  // The environment a direct dependency's ttsc plugin lowers by (compile-environment.ts): the emitted JavaScript is a
  // function of it, so every target whose output is the transformed compile hashes it. A check never is.
  const compileEnvInputs = compileEnvironment(dependencyManifests).map((name) => ({ env: name }));
  const projectName = packageJson.nx?.name ?? packageJson.name;
  if (typeof projectName !== 'string' || projectName.length === 0) {
    throw new Error(`${packageJsonPath} must declare a non-empty package or nx project name`);
  }
  const targets: Record<string, TargetConfiguration> = {};
  const validationTargets: string[] = [];
  const libTsconfigPath = join(absoluteProjectRoot, 'tsconfig.lib.json');
  const hasLibTsconfig = existsSync(libTsconfigPath);
  const testTsconfigPath = join(absoluteProjectRoot, 'tsconfig.test.json');
  const hasTestTsconfig = existsSync(testTsconfigPath);
  const cargoTomlPath = join(absoluteProjectRoot, 'Cargo.toml');
  const isCargoWorkspace =
    existsSync(cargoTomlPath) && CARGO_WORKSPACE_PATTERN.test(await readFile(cargoTomlPath, 'utf-8'));
  const cargoWorkspace =
    cargoWorkspaces.find((workspace) => workspace.projectRoot === projectRoot) ??
    cargoWorkspaces.find((workspace) => workspace.packages.some((plan) => plan.package.projectRoot === projectRoot));
  const cargoPackagePlans = cargoWorkspace?.packages.filter((plan) => plan.package.projectRoot === projectRoot) ?? [];
  const isCargoWorkspaceRoot = cargoWorkspace?.projectRoot === projectRoot;
  const isCargoProject = cargoWorkspace !== undefined;
  const repoRootPackages = cargoWorkspace?.projectRoot === '.' ? cargoPackagePlans.map((plan) => plan.package) : [];
  const isRepoRootedCargoProject = cargoWorkspace?.projectRoot === '.';
  // What a check that only READS the manifests hashes instead of their raw
  // bytes. Each piece degrades to today's input on its own: an Nx without
  // `json` inputs gets no treatment at all; crate manifests this process
  // cannot read stay raw; no workspace-wide named input leaves the
  // transitive half `^production`.
  const hasCrateManifests = isCargoProject || existsSync(cargoTomlPath);
  const crateInputs =
    versionless !== null && hasCrateManifests
      ? await versionlessCrateInputs(projectRoot, workspaceRoot, cargoWorkspaces[0]?.closureSource.indexed)
      : [];
  const versionlessProjectInputs =
    versionless === null
      ? []
      : [
          ...(projectRoot === '.'
            ? ['!{projectRoot}/package.json', ...VERSIONLESS_TOOLCHAIN_MANIFEST_INPUTS]
            : VERSIONLESS_PACKAGE_INPUTS),
          ...crateInputs,
          ...(projectRoot === '.' ? ROOT_LOCKFILE_EXCLUSIONS : []),
        ];
  // Narrow each TypeScript target's `extends` inputs to the config its command actually loads:
  // `tsc-js` / `typecheck` read only `tsconfig.lib.json`, `typecheck-tests` reads only `tsconfig.test.json`,
  // and `lint` reads the union of both so a test-only base tsconfig edit never invalidates `tsc-js`.
  const libConfigChain = typescriptConfigChainInputs(
    hasLibTsconfig ? [libTsconfigPath] : [],
    workspaceRoot,
    parsedTsconfigs,
  );
  const testConfigChain = typescriptConfigChainInputs(
    hasTestTsconfig ? [testTsconfigPath] : [],
    workspaceRoot,
    parsedTsconfigs,
  );
  const allConfigChain = typescriptConfigChainInputs(
    [...(hasLibTsconfig ? [libTsconfigPath] : []), ...(hasTestTsconfig ? [testTsconfigPath] : [])],
    workspaceRoot,
    parsedTsconfigs,
  );
  const manifests = manifestsAbove(workspaceRoot, projectRoot);
  const rootManifests = manifests.filter((manifest) => manifest.root === '.');
  const baseTsLoadScopes = bunLoadInput(manifests, typescriptLoads(manifests)).externalDependencies;
  const libCheckScopes = [...baseTsLoadScopes, ...bunLoadScopes(workspaceRoot, libConfigChain.extendsLoads)];
  const testCheckScopes = [...baseTsLoadScopes, ...bunLoadScopes(workspaceRoot, testConfigChain.extendsLoads)];
  const allCheckScopes = [...baseTsLoadScopes, ...bunLoadScopes(workspaceRoot, allConfigChain.extendsLoads)];
  const libCheckScopeInput = bunScopeInput(projectRoot, libCheckScopes);
  const testCheckScopeInput = bunScopeInput(projectRoot, testCheckScopes);
  const allCheckScopeInput = bunScopeInput(projectRoot, allCheckScopes);
  const libEmitScopeInput = bunScopeInput(
    projectRoot,
    libCheckScopes,
    bunLoadInput(manifests, ['typescript']).externalDependencies,
    bunLoadInput(rootManifests, ['ttsc', '@typescript/native']).externalDependencies,
    bunLoadScopes(workspaceRoot, libConfigChain.transformLoads),
  );
  const toolchainInputs = [
    ...RELEASE_REWRITTEN_WORKSPACE_INPUTS,
    libEmitScopeInput,
    ...TYPESCRIPT_PATCH_INPUTS,
    ...libConfigChain.inputs,
  ];
  const libCheckInputs =
    versionless === null
      ? toolchainInputs
      : [
          ...TYPESCRIPT_PATCH_INPUTS,
          ...libConfigChain.inputs,
          ...VERSIONLESS_TOOLCHAIN_MANIFEST_INPUTS,
          libCheckScopeInput,
        ];
  const testCheckInputs =
    versionless === null
      ? [
          ...RELEASE_REWRITTEN_WORKSPACE_INPUTS,
          bunScopeInput(
            projectRoot,
            testCheckScopes,
            bunLoadInput(manifests, ['typescript']).externalDependencies,
            bunLoadInput(rootManifests, ['ttsc', '@typescript/native']).externalDependencies,
            bunLoadScopes(workspaceRoot, testConfigChain.transformLoads),
          ),
          ...TYPESCRIPT_PATCH_INPUTS,
          ...testConfigChain.inputs,
        ]
      : [
          ...TYPESCRIPT_PATCH_INPUTS,
          ...testConfigChain.inputs,
          ...VERSIONLESS_TOOLCHAIN_MANIFEST_INPUTS,
          testCheckScopeInput,
        ];
  const checkInputs =
    versionless === null
      ? [
          ...RELEASE_REWRITTEN_WORKSPACE_INPUTS,
          bunScopeInput(
            projectRoot,
            allCheckScopes,
            bunLoadInput(manifests, ['typescript']).externalDependencies,
            bunLoadInput(rootManifests, ['ttsc', '@typescript/native']).externalDependencies,
            bunLoadScopes(workspaceRoot, allConfigChain.transformLoads),
          ),
          ...TYPESCRIPT_PATCH_INPUTS,
          ...allConfigChain.inputs,
        ]
      : [
          ...TYPESCRIPT_PATCH_INPUTS,
          ...allConfigChain.inputs,
          ...VERSIONLESS_TOOLCHAIN_MANIFEST_INPUTS,
          allCheckScopeInput,
        ];
  const selfProduction = versionless === null ? 'production' : VERSIONLESS_PRODUCTION_INPUT;
  const selfDefault = versionless === null ? 'default' : VERSIONLESS_DEFAULT_INPUT;
  const dependencyProduction =
    versionless?.transitive === true
      ? { input: VERSIONLESS_PRODUCTION_INPUT, dependencies: true as const }
      : '^production';
  const napiConfig = resolveNapiConfig(
    packageJson,
    packageJsonPath,
    absoluteProjectRoot,
    isCargoWorkspace,
    repoRootPackages,
  );
  const declaredTargets = packageJson.nx?.targets ?? {};
  const cargoWasmConfig = await resolveCargoWasmConfig(
    absoluteProjectRoot,
    packageJsonPath,
    workspaceRoot,
    repoRootPackages,
  );
  const inferCargoWasm = cargoWasmConfig !== null && !('cargo-wasm' in declaredTargets);
  const hasOrdinaryBuildOutputTarget =
    hasLibTsconfig || napiConfig !== null || cargoWasmConfig !== null || declaresPackageLocalBuildOutput(packageJson);
  const isDeployableWranglerProject =
    packageJson.private === true && WRANGLER_CONFIG_FILES.some((file) => existsSync(join(absoluteProjectRoot, file)));

  if (hasLibTsconfig) {
    const libOutDir = typescriptOutDir(libTsconfigPath, packageJsonPath);
    const executableOutputs = packageBinOutputs(packageJson, packageJsonPath).filter((bin) =>
      typescriptEmitWrites(libOutDir, bin),
    );
    // Dependency packages may publish bundled entries that raw tsc does not produce.
    // Build every JavaScript output lane before resolving package exports, without pulling
    // unrelated Wasm, N-API, native, or web outputs onto the compiler critical path.
    //
    // One transformer-aware compiler emits JavaScript and declarations.
    targets['tsc-js'] = {
      executor: '@smoothbricks/nx-plugin:typescript-emit',
      cache: true,
      inputs: [
        'production',
        '^production',
        ...toolchainInputs,
        TYPECHECK_COMPILER_INPUT,
        ...compileEnvInputs,
        '{projectRoot}/tsconfig.lib.json',
      ],
      outputs: inferTypescriptOutputs(libOutDir),
      dependsOn: ['^*-js', ...(cargoWasmConfig ? ['cargo-wasm'] : [])],
      options: {
        ...(executableOutputs.length > 0 ? { executableOutputs } : {}),
        tsConfig: 'tsconfig.lib.json',
        cwd: projectRoot,
      },
    };
    targets.typecheck = replacesInferredCommand(
      declaredTargets['tsc-js'],
      '@smoothbricks/nx-plugin:typescript-emit',
      'tsConfig',
    )
      ? {
          executor: 'nx:run-commands',
          cache: true,
          inputs: [
            selfProduction,
            dependencyProduction,
            ...libCheckInputs,
            ...typecheck.inputs,
            '{projectRoot}/tsconfig.lib.json',
          ],
          outputs: [],
          dependsOn: ['^*-js', ...(cargoWasmConfig ? ['cargo-wasm'] : []), ...typecheck.dependsOn],
          options: {
            command: typecheck.command('-p tsconfig.lib.json --noEmit'),
            cwd: projectRoot,
          },
        }
      : {
          // It runs nothing and reads nothing: tsc-js, which it depends on, checks tsconfig.lib.json and keys what it
          // reads. A cached target with no inputs at all is hashed over every file under its project root, so it says
          // so with an empty list.
          executor: 'nx:noop',
          inputs: [],
          dependsOn: ['tsc-js'],
        };
    Object.assign(
      targets,
      scriptcPlatformTargets(packageJson, packageJsonPath, projectRoot, libTsconfigPath, [
        ...toolchainInputs,
        TYPECHECK_COMPILER_INPUT,
        ...compileEnvInputs,
      ]),
    );
  }

  if (hasTestTsconfig) {
    targets['typecheck-tests'] = {
      executor: 'nx:run-commands',
      cache: true,
      inputs: [
        selfDefault,
        dependencyProduction,
        ...testCheckInputs,
        ...typecheck.inputs,
        '{projectRoot}/tsconfig.test.json',
      ],
      dependsOn: ['^*-js', ...(cargoWasmConfig ? ['cargo-wasm'] : []), 'typecheck', ...typecheck.dependsOn],
      options: {
        command: typecheck.command('-p tsconfig.test.json --noEmit'),
        cwd: projectRoot,
      },
    };
    targets['typecheck-tests:watch'] = {
      executor: 'nx:run-commands',
      continuous: true,
      options: {
        command: typecheck.command('-p tsconfig.test.json --noEmit --watch'),
        cwd: projectRoot,
      },
    };
    const inferredTestWatchCommand = inferTestWatchCommand(packageJson);
    if (inferredTestWatchCommand) {
      targets['test-watch'] = {
        executor: 'nx:run-commands',
        continuous: true,
        dependsOn: ['typecheck-tests'],
        options: {
          command: inferredTestWatchCommand,
          cwd: projectRoot,
        },
      };
    }
    validationTargets.push('typecheck-tests');
  } else if (hasLibTsconfig) {
    validationTargets.push('typecheck');
  }

  if (inferCargoWasm && cargoWasmConfig) {
    targets['cargo-wasm'] = createCargoWasmTarget(
      projectRoot,
      cargoWasmConfig,
      isRepoRootedCargoProject,
      cargoWasmTargetDirectory(projectRoot, cargoWasmConfig, isRepoRootedCargoProject, cargoWorkspace),
    );
  }

  if (napiConfig) {
    Object.assign(
      targets,
      createNapiTargets(projectRoot, napiConfig, hostPlatform, nativeTools, isRepoRootedCargoProject),
    );
    if (
      !('napi-test' in (packageJson.nx?.targets ?? {})) &&
      existsSync(join(absoluteProjectRoot, 'src/native.test.ts'))
    ) {
      targets['napi-test'] = createNapiTestTarget(
        projectRoot,
        existsSync(join(absoluteProjectRoot, 'bunfig.napi-test.toml')),
      );
    }
  }

  const goModule = discoverGoModule(absoluteProjectRoot);
  if (goModule !== null) {
    const goCwd = goModule.goDir === '' ? projectRoot : posix.join(projectRoot, goModule.goDir);
    const goPrefix = goModule.goDir === '' ? '{projectRoot}' : `{projectRoot}/${goModule.goDir}`;
    const goWorkHelperRel = posix.join(
      posix.relative(goCwd, '.'),
      'node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-ttsc-go-work.js',
    );
    const prepGoWork = goModule.needsTtscGoWork ? `node ${goWorkHelperRel} . && ` : '';
    const pluginInstalled = pluginInstalledIn(workspaceRoot);
    const goInputs: NonNullable<TargetConfiguration['inputs']> = [
      `${goPrefix}/**/*.go`,
      ...(goModule.usesCgo ? [`${goPrefix}/**/*.c`, `${goPrefix}/**/*.h`] : []),
      `${goPrefix}/go.mod`,
      `${goPrefix}/go.sum`,
      ...(!goModule.needsTtscGoWork ? [`${goPrefix}/go.work`, `${goPrefix}/go.work.sum`] : []),
      ...(goModule.referencesNodeModulesTtsc
        ? [bunLockInput(projectRoot), '{workspaceRoot}/patches/**/*', '!{workspaceRoot}/patches/**/*.md']
        : []),
      ...(goModule.needsTtscGoWork
        ? pluginInstalled
          ? [{ externalDependencies: [PLUGIN_PACKAGE] }]
          : [{ dependentTasksOutputFiles: '**/dist/bin/smoo-nx-ttsc-go-work.js', transitive: false as const }]
        : []),
      ...goToolchainInputs(),
    ];
    targets['go-vet'] = {
      executor: '@smoothbricks/nx-plugin:bounded-exec',
      cache: true,
      inputs: [...goInputs],
      outputs: [],
      options: {
        command: `${prepGoWork}go vet ./...`,
        cwd: goCwd,
        timeoutMs: 600000,
        killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
      },
    };
    validationTargets.push('go-vet');
    if (goModule.hasGoTests) {
      targets['go-test'] = {
        executor: '@smoothbricks/nx-plugin:bounded-exec',
        cache: true,
        inputs: [...goInputs],
        outputs: [],
        options: {
          command: `${prepGoWork}go test ./...`,
          cwd: goCwd,
          idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
        },
      };
      if ('test' in declaredTargets) {
        targets.test = {
          ...targets.test,
          dependsOn: [...new Set([...(targets.test?.dependsOn ?? []), 'go-test'])],
        };
      } else if (typeof packageJson.scripts?.test !== 'string') {
        targets.test = {
          executor: 'nx:noop',
          cache: true,
          inputs: [{ externalDependencies: [] }],
          outputs: [],
          dependsOn: [...new Set([...(targets.test?.dependsOn ?? []), 'go-test'])],
        };
      }
      if (!goModule.usesCgo) {
        const darwinTriple = 'aarch64-apple-darwin';
        const goTestBuildHelperRel = posix.join(
          posix.relative(goCwd, '.'),
          'node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-go-test-build.js',
        );
        const crossOutRel = posix.join(posix.relative(goCwd, projectRoot) || '.', `.cache/go-tests-${darwinTriple}`);
        targets[goCrossTestBuildTargetName(darwinTriple)] = {
          executor: '@smoothbricks/nx-plugin:bounded-exec',
          cache: true,
          inputs: [
            ...goInputs,
            ...(pluginInstalled
              ? goModule.needsTtscGoWork
                ? []
                : [{ externalDependencies: [PLUGIN_PACKAGE] }]
              : [{ dependentTasksOutputFiles: '**/dist/bin/smoo-nx-go-test-build.js', transitive: false as const }]),
          ],
          outputs: [`{projectRoot}/.cache/go-tests-${darwinTriple}`],
          options: {
            command: `${prepGoWork}node ${goTestBuildHelperRel} ${crossOutRel} ./...`,
            cwd: goCwd,
            env: {
              GOOS: 'darwin',
              GOARCH: 'arm64',
              CGO_ENABLED: '0',
            },
            timeoutMs: 600000,
            killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
          },
          metadata: {
            ungated: {
              kind: 'ci',
              workflow: ['.github', 'workflows', 'ci.yml'].join('/'),
            },
          },
        };
      }
    }
  }

  // Cargo members belong to the deepest containing Nx project. Workspace-wide
  // prerequisites belong once to the project beside the workspace manifest.
  //
  // Every cargo tool target below is inferred unconditionally, INCLUDING when
  // the package already declares that key in `nx.targets`. Nx merges a
  // package-local declaration over an inference plugin's target one layer
  // later — the precedence order is specified plugins → target defaults →
  // default plugins, and the package.json reader is a default plugin — so a
  // declaration only has to name the fields it changes:
  //
  //   - `executor`, `cache`, `inputs`, `outputs`, `dependsOn`: the declared
  //     value REPLACES the inferred one, and every field the declaration omits
  //     is inherited from here.
  //   - `options` and `configurations`: merged key by key with declared keys
  //     winning, unless the declaration names a different executor — then its
  //     options mean something else and replace them wholesale.
  //   - `"dependsOn": ["...", "extra"]` expands the inferred list at the
  //     token's position. That is how a package ADDS an edge.
  //
  // Skipping inference for a declared key — what this used to do — is what made
  // a one-line addition catastrophic: `nx.targets['cargo-test'] = { dependsOn:
  // [...] }` left nothing to merge onto, and Nx normalizes a bare `dependsOn`
  // to `executor: nx:noop` with empty options. That is the worst kind of green:
  // `cargo-test` reaches its dependencies and runs no test binary.
  // `checkWorkspaceCargoTestReachabilityPolicy` fails that shape, but the fix is
  // to leave a base for the declaration to land on.
  //
  // The overlay is deliberately NOT re-implemented here. Applying it in this
  // plugin as well would expand a `"..."` spread twice — once against the
  // inferred list here, once when Nx merges the same declaration over this
  // result — duplicating the very edges the spread exists to add.
  //
  // `dependsOn` REPLACES rather than unions. These lists state what each target
  // consumes — the fetched registry, the test build, the debug addon — and a
  // package that must re-route one (build its artifact ahead of the test run,
  // or drop an unwanted producer) can only say
  // so by replacing the list; a union would make every inferred edge
  // unremovable and a corrected order unrepresentable.
  // Additive intent already has a spelling (`"..."` above), so a plugin-local
  // additive key would be a second convention beside a working one.
  //
  // The output families (`cargo-wasm`, `napi-*`) stay all-or-nothing: the
  // package decides whether that target EXISTS. The `test` aggregate is inferred
  // for cargo workspaces that do not declare it. A declared `test` gets only a
  // dependsOn base of `^build`/`build` so TypeScript packages that omit dependsOn
  // keep those edges now that targetDefaults.test.dependsOn is forbidden — it
  // replaced inferred cargo-test rather than merging.
  const ownsCargoWorkspaceTargets = isCargoWorkspaceRoot;
  if (ownsCargoWorkspaceTargets && cargoWorkspace) {
    const cargoWorkspaceRoot = cargoWorkspace.projectRoot;
    const workspaceInputs = [
      ...new Set(
        (
          await Promise.all(
            cargoWorkspace.packages.map((plan) =>
              cargoPackageTestInputs({
                workspaceRoot,
                absoluteProjectRoot: join(workspaceRoot, cargoWorkspaceRoot),
                memberDir: plan.package.dir,
                cache: cargoWorkspace.inputsCache,
                cargo: cargoWorkspace.closureSource.cargo,
                sources: cargoWorkspace.closureSource.sources,
              }),
            ),
          )
        ).flat(),
      ),
    ];
    // Generated crate sources (wire codecs, vocabularies, fixtures) and
    // compiled-in files are often gitignored and invisible to nx's file
    // hasher; they reach these targets as the outputs of the targets a
    // repository adds to `dependsOn`. Hashing those outputs here means a
    // repository never has to restate `inputs` to add them - and a restated
    // `inputs` REPLACES this union with the root project's `default`, which
    // owns no crate file, so the test build then cache-hits against edited
    // crates while every per-crate test reruns on the stale binary. Only the
    // outputs under the union's own file sets are hashed
    // (`cargoProducerOutputInputs`): a compile reads nothing else, and a
    // producer's TypeScript output outside every crate keys no Rust build.
    const closureInputs = workspaceInputs.length > 0 ? workspaceInputs : CARGO_INPUTS;
    const workspaceCargoInputs: TargetConfiguration['inputs'] = [
      ...closureInputs,
      ...cargoProducerOutputInputs(closureInputs, cargoWorkspaceRoot),
    ];
    // One archive per declared foreign triple, from the same inputs and the
    // same repository nextest config, whose `archive.include` decides what an
    // archive CONTAINS: it is the workspace's test binaries for another
    // machine, so a change that invalidates the host build must invalidate
    // every cross archive.
    for (const crossTarget of listCargoCrossTestTargets(join(workspaceRoot, cargoWorkspaceRoot))) {
      Object.assign(
        targets,
        await createCargoCrossTestTargets(
          workspaceRoot,
          cargoWorkspace,
          nextestToolConfigArg(cargoWorkspaceRoot),
          crossTarget,
          [...workspaceCargoInputs, `{projectRoot}/${NEXTEST_REPO_CONFIG_PATH}`],
          pluginInstalledIn(workspaceRoot),
          projectName,
          nativeTools?.plugin,
        ),
      );
    }
    // The root owns each serial runner, whose fixture and key cover the packages its filter can select.
    for (const group of cargoWorkspace.serialGroups) {
      const members = serialGroupMembers(cargoWorkspace, group);
      targets[cargoTestGroupTargetName(group.group)] = cargoTestGroupTarget(
        cargoWorkspace,
        await cargoTestRunnerInputs(
          workspaceRoot,
          cargoWorkspace,
          members.map(({ dir }) => dir),
        ),
        group,
        members,
      );
    }
    // Every project's crate pieces. The serial groups' runners are the gate's (`test`, below), so
    // `cargo-test` is the ordinary suite alone and a run of it never reaches a group's real-image tests.
    const aggregateDependencies = cargoWorkspace.packages.flatMap((plan) =>
      plan.pieces.map((piece) =>
        cargoTargetDependency(projectName, {
          projectName: plan.package.projectName,
          targetName: piece.targetName,
        }),
      ),
    );
    targets[CARGO_TEST_TARGET] =
      aggregateDependencies.length > 0
        ? { executor: 'nx:noop', cache: true, outputs: [], dependsOn: aggregateDependencies }
        : createCargoTestTarget(cargoWorkspaceRoot);
    // One clippy over the whole workspace. Clippy of a crate is a check build
    // of its closure; a target dir per crate compiled every shared dependency
    // once per crate (49 closures, 11 GiB on one repository) and no per-crate
    // cache hit ever repaid that. The workspace inputs are exactly the union of
    // every crate's, so the verdict caches on the same key set the test build
    // does. Non-root packages depend on this target. Its target dir is its own
    // (CARGO_LINT_CLIPPY_COMMAND, ./cross-check-policy.ts): Cargo flocks one
    // directory per invocation, and a workspace clippy holding the dev build's
    // `target/` queued the test build and every dev build behind it.
    targets['cargo-lint'] = {
      executor: 'nx:run-commands',
      metadata: CARGO_PRODUCER_METADATA,
      cache: true,
      inputs: workspaceCargoInputs,
      outputs: [],
      options: {
        commands: ['cargo fmt --all --check', CARGO_LINT_CLIPPY_COMMAND],
        cwd: cargoWorkspaceRoot,
      },
    };
    validationTargets.push('cargo-lint');
    // The Linux arm of `cargo-lint`, as its own target. Rationale for the name,
    // the command and the absent cross test leg lives in ./cross-check-policy.ts.
    //
    // Inferred rather than declared package-locally: the rule reserving
    // package-local declaration for output families (`cargo-wasm`, `cargo-napi`)
    // governs targets that PRODUCE artifacts, where "does this package ship this
    // artifact" is a packaging decision no crate manifest can answer. This target
    // emits nothing — clippy type-checks and discards — so it belongs with
    // cargo-lint and cargo-test on the inferred validation side. Repository-root
    // workspaces own it once at the root because `--workspace` already checks
    // every member.
    //
    // The discriminator for "has cross-platform Rust" is deliberately the same
    // `[workspace]` Cargo.toml that already grants cargo-lint, NOT a scan of
    // sources for `cfg` arms and NOT an opt-in flag. A source scan looks more
    // precise and is strictly worse: target-specific code arrives through
    // DEPENDENCIES as well as own source, which no scan of this repo's files can
    // see, so it would silently skip projects — today's bug in a new costume. An
    // opt-in flag has the same failure mode by construction. Every Rust project is
    // in scope because CI compiles every Rust project on Linux; a project that
    // genuinely cannot cross-compile overrides the target by declaring it with
    // `executor: nx:noop`, which is a visible edit to its package.json rather
    // than a silent absence.
    //
    // Deliberately NOT pushed to validationTargets: joining the lint aggregate
    // would make `bun run lint` — and CI's own Linux lint, already native — on a
    // macOS host demand the zig toolchain that the devenv profile keeps opt-in.
    targets[CARGO_CROSS_LINT_TARGET] = {
      executor: 'nx:run-commands',
      metadata: CARGO_PRODUCER_METADATA,
      cache: true,
      inputs: workspaceCargoInputs,
      outputs: [],
      options: {
        command: CARGO_CROSS_LINT_COMMAND,
        cwd: cargoWorkspaceRoot,
      },
    };
    // Mutation runs are minutes-to-hours and never part of build/lint. Cached on the code and toolchain they mutate
    // and on cargo-mutants' configuration, with the report as the output: an unchanged tree mutates nothing new.
    // CI runs these per-PR via `cargo mutants --in-diff` (see mutants.toml docs).
    // bounded-exec sizes cargo-mutants' own jobserver to its CPU grant (its `cargo-mutants` runner kind), which
    // otherwise starts one task per core whatever else runs on the host. It reports no test bounded-exec can read as
    // progress, so its bound is a wall-clock backstop, not a performance budget.
    targets.mutation = {
      executor: '@smoothbricks/nx-plugin:bounded-exec',
      metadata: CARGO_PRODUCER_METADATA,
      cache: true,
      inputs: [...workspaceCargoInputs, '{projectRoot}/**/.cargo/mutants.toml'],
      outputs: [`{workspaceRoot}/${posix.join(cargoWorkspaceRoot, 'mutants.out')}`],
      options: { command: cargoFrozen('mutants --workspace'), cwd: cargoWorkspaceRoot, timeoutMs: MUTATION_TIMEOUT_MS },
    };
    // Cached on the code and toolchain it measures: a rerun with unchanged inputs measures nothing new.
    targets.bench = {
      executor: 'nx:run-commands',
      metadata: CARGO_PRODUCER_METADATA,
      cache: true,
      inputs: workspaceCargoInputs,
      options: { command: cargoFrozen('bench --workspace'), cwd: cargoWorkspaceRoot },
    };
  }

  if (cargoWorkspace) {
    const packageTargetNames = await addCargoTestTargets(targets, projectRoot, workspaceRoot, cargoWorkspace);
    // Serial-group runners belong to the workspace root, outside inferred ordinary tests. Explicit repository
    // aggregates can reach them; their own inputs decide whether each runner executes or replays from cache.
    if (!isCargoWorkspaceRoot) {
      targets[CARGO_TEST_TARGET] = {
        executor: 'nx:noop',
        cache: true,
        outputs: [],
        dependsOn: packageTargetNames,
      };
    }
    if (!isCargoWorkspaceRoot && cargoPackagePlans.length > 0) {
      // The workspace root runs clippy for every member; a package owning
      // crates validates through that one verdict.
      targets['cargo-lint'] = {
        executor: 'nx:noop',
        cache: true,
        outputs: [],
        dependsOn: [
          cargoTargetDependency(projectName, {
            projectName: cargoWorkspace.rootProjectName,
            targetName: 'cargo-lint',
          }),
        ],
      };
      validationTargets.push('cargo-lint');
    }
    if (!targets.test && !('test' in declaredTargets) && typeof packageJson.scripts?.test !== 'string') {
      targets.test = {
        executor: 'nx:noop',
        cache: true,
        // Ordinary tests never infer an edge to a serial group; host aggregates are explicit repository config.
        dependsOn: [CARGO_TEST_TARGET],
      };
    }
    for (const name of [CARGO_TEST_TARGET, 'test']) {
      const target = targets[name];
      if (target?.executor === 'nx:noop') {
        target.outputs = [];
      }
    }
  }

  if (('test' in declaredTargets || typeof packageJson.scripts?.test === 'string') && targets.test === undefined) {
    targets.test = {
      dependsOn: ['^build', 'build'],
    };
  }
  for (const name of Object.keys(declaredTargets)) {
    if (name === 'test' || !isTestNamespaceTargetName(name) || targets[name] !== undefined) continue;
    targets[name] = { dependsOn: ['^build', 'build'] };
  }

  // Every `cargoFrozen` command needs a registry cache holding the whole locked
  // graph, and offline cargo checks that at RESOLUTION — so a dev-dependency no
  // build ever downloaded takes down `cargo --frozen build` just as surely as
  // `cargo --frozen test`. On an ephemeral runner the only thing that had been
  // populating that cache was a preceding NON-frozen `napi build`, which
  // downloads normal dependencies and never dev-dependencies; a workspace no
  // platform target reaches got nothing at all. `cargo-fetch` states the
  // precondition instead of inheriting it from another target's side effects.
  //
  // Derived from the command text rather than a curated list of target names:
  // the fact that makes a target need this is that it runs frozen cargo, so a
  // frozen target added later is covered without anyone remembering to. The edge
  // goes on EVERY frozen target, so re-routing one target's `dependsOn` cannot
  // strip another's precondition.
  // Package-rooted workspaces fetch beside their package.json; members of a
  // repository-root workspace all depend on the root project's one fetch.
  //
  // A package that REPLACES one of these `dependsOn` lists drops the edge with
  // it (see the merge rules above) and gets its cold-cache failure back; `"..."`
  // keeps it.
  for (const [name, declaration] of Object.entries(declaredTargets)) {
    if (!isRecord(declaration) || declaration.executor !== '@smoothbricks/nx-plugin:bounded-exec') continue;
    const options = declaration.options;
    if (!isRecord(options) || !isRecord(options.nativeTest)) continue;
    targets[name] ??= {};
    const target = targets[name];
    target.executor = '@smoothbricks/nx-plugin:bounded-exec';
    target.cache ??= true;
    target.metadata = { ...target.metadata, ...CARGO_PRODUCER_METADATA, smooTaskKind: 'test' };
    target.inputs ??= [
      'cargoClosure',
      `{workspaceRoot}/${posix.join(cargoWorkspace?.projectRoot ?? projectRoot, NEXTEST_REPO_CONFIG_PATH)}`,
      fileHashInput(PLUGIN_NEXTEST_CONFIG_PATH),
    ];
    target.options = { ...target.options, ...options };
  }
  const frozenCargoManifests = new Set<string>();
  if (isCargoWorkspace) {
    frozenCargoManifests.add('Cargo.toml');
  }
  if (inferCargoWasm && cargoWasmConfig && !isRepoRootedCargoProject) {
    frozenCargoManifests.add(cargoWasmConfig.manifestPath);
  }
  if (frozenCargoManifests.size > 0) {
    targets[CARGO_FETCH_TARGET] = {
      executor: 'nx:run-commands',
      // The download lands in CARGO_HOME, outside the workspace, so nothing is
      // a workspace output; the registry's state reaches the key instead
      // (cargoFetchedInput), and a hit never stands for a crate it lacks.
      cache: true,
      inputs: [...cargoFetchInputs(projectRoot), cargoFetchedInput(projectRoot, [...frozenCargoManifests].sort())],
      outputs: [],
      options: {
        // One fetch per manifest, independent of the others: Cargo's own
        // package-cache lock arbitrates the CARGO_HOME they share.
        commands: [...frozenCargoManifests].sort().map(cargoFetchCommand),
        cwd: projectRoot,
      },
    };
    for (const [name, target] of Object.entries(targets)) {
      if (name === CARGO_FETCH_TARGET) {
        continue;
      }
      const text = targetCommandText(target);
      if (runsFrozenCargo(text)) {
        target.dependsOn = [CARGO_FETCH_TARGET, ...(target.dependsOn ?? [])];
      }
    }
  } else if (cargoWorkspace) {
    const rootFetch = cargoTargetDependency(projectName, {
      projectName: cargoWorkspace.rootProjectName,
      targetName: CARGO_FETCH_TARGET,
    });
    for (const target of Object.values(targets)) {
      const text = targetCommandText(target);
      if (runsFrozenCargo(text)) {
        target.dependsOn = [rootFetch, ...(target.dependsOn ?? [])];
      }
    }
  }

  // Cache verdicts and dedicated artifacts, never Cargo's shared mutable build
  // directories. Resolve tool versions from the command's actual directory.
  // Name the npm packages the command runs (cargoCommandNpmPackages) unless
  // the target already does, and the Cargo.lock entries its crates reach (the
  // lock-scope node of the directory it runs in) unless its inputs already do.
  for (const [name, target] of Object.entries(targets)) {
    const text = targetCommandText(target);
    // `cargo-fetch` runs cargo unfrozen, as the one task that may reach the network, and is keyed like the rest.
    if (!runsFrozenCargo(text) && name !== CARGO_FETCH_TARGET) continue;
    target.outputs ??= [];
    if (!target.cache) continue;
    const cwd: unknown = target.options?.cwd;
    const versions = name.startsWith('cargo-lint')
      ? ` && cargo clippy -V${name === CARGO_CROSS_LINT_TARGET ? '' : ' && cargo fmt --version'}`
      : text.includes('nextest ')
        ? ' && cargo nextest --version'
        : text.includes('mutants ')
          ? ' && cargo mutants --version'
          : '';
    const inputs = target.inputs ?? CARGO_INPUTS;
    const namesPackages = inputs.some(
      (input) => typeof input === 'object' && 'externalDependencies' in input && !isCargoLockInput(input),
    );
    const namesLock = inputs.some((input) => input === CARGO_CLOSURE_INPUT || isCargoLockInput(input));
    // Nx expands tokens in options, not in a runtime input synthesized from an option.
    const lockDirectory =
      typeof cwd === 'string'
        ? resolveNxTokensInOptions({ cwd }, { root: projectRoot, name: projectName }, name).cwd || '.'
        : projectRoot;
    target.inputs = [
      ...inputs,
      ...cargoToolchainInputs(),
      ...(target.options?.nativeTest === undefined ? [] : [{ env: 'CARGO_BUILD_TARGET' }, { env: 'NEXTEST_PROFILE' }]),
      cargoRuntimeInput(lockDirectory, `rustc -vV && cargo -V${versions}`),
      ...(namesPackages
        ? []
        : [{ externalDependencies: cargoCommandNpmPackages(target, text, pluginInstalledIn(workspaceRoot)) }]),
      ...(namesLock
        ? []
        : cargoSourcesUnder(lockDirectory, cargoWorkspaces).length > 0
          ? [{ externalDependencies: [cargoLockNodeName(lockDirectory)] }]
          : // No project-rooted Cargo workspace claims these crates, so the plugin holds no resolve to scope.
            [UNRESOLVED_CARGO_LOCK_INPUT]),
    ];
  }

  // The inferring host's own platform binaries join the aggregate `build`;
  // publish still owns foreign platforms.
  const hostPlatformBinaries = hostPlatformTargetNames(
    [...Object.keys(declaredTargets), ...Object.keys(targets)],
    hostPlatform,
  );

  // `<tool>-native` is the host's own build of one tool, so a test that runs it names one edge: `cli-native` is the
  // declared `cli-<arch>-<family>` build for this machine, `napi-native` the addon (this host's platform target, or
  // cargo-napi where no configured triple is this machine's), and scriptc-native its host executable producer.
  // Each is picked from hostPlatformBinaries by the same
  // suffix rule, its family name `-native` joins it to `build`, and it states no outputs. It runs nothing, so it
  // states `cache: false`; a cached aggregate would need inputs of its own. A host with no such producer gets no
  // aggregate, and inference makes no test depend on one.
  const hostBuilds: Record<string, string[]> = {
    'scriptc-native': hostPlatformBinaries.filter((name) => name.startsWith('scriptc-')),
    'cli-native': hostPlatformBinaries.filter((name) => name.startsWith('cli-')),
    'napi-native': targets['cargo-napi']
      ? ['cargo-napi']
      : hostPlatformBinaries.filter((name) => name.startsWith('napi-')),
  };
  for (const [name, dependsOn] of Object.entries(hostBuilds)) {
    if (dependsOn.length > 0) {
      targets[name] = {
        executor: 'nx:noop',
        cache: false,
        outputs: [],
        dependsOn,
        configurations: { production: {} },
      };
    }
  }

  // A deploy is cached only while its stage serves what it would deploy; the build half beside it
  // always is.
  //
  // Nx's cache answers "did this exact input set already produce an output". A deploy's real
  // question is "is this exact version live", and the two agree only until someone rolls back:
  // the workspace is then unchanged, so the hash is unchanged. No input repairs that. A `runtime`
  // input cannot even learn WHICH STAGE is being deployed (Nx hashes runtime inputs with the env
  // from `getTaskSpecificEnv`, which excludes the task coordinates, and input strings never
  // interpolate `{args.*}`), and hashing the live tag in would never converge, because the
  // deployed version is tagged with the hash. An executor's custom hasher is the one Nx API that
  // sees `task.overrides`, so `wrangler-deploy`'s asks the question: it hashes the artifact and the
  // stage, answers that hash only while the stage serves the version tagged with it, and otherwise
  // adds a nonce, so the run misses and deploys (executors/wrangler-deploy/hasher.ts). The run
  // still tags the artifact's version, so the next hash, with that version live, is the artifact's
  // own: `deploy-stage` finds it live and changes nothing, and Nx caches that answer.
  //
  // So the target is split along the line the question falls on. `deploy-build` is purely
  // file-derived — build the artifact and whatever the build registers. `deploy` checks live state
  // on every run, in its hasher, and a cache hit replays only a deploy that would change nothing.
  // That is what lets ordering be an ordinary `dependsOn: ["<other>:deploy"]` edge at any depth,
  // and it is why such an edge must point at `deploy` and not at `deploy-build`: a dependent has
  // to re-check liveness, not inherit someone else's build.
  //
  // Both are bases for a package-local declaration to land on, per the merge rules above: a
  // declaration naming `cache`, `inputs` or `dependsOn` REPLACES what is set here and inherits
  // everything it does not name, while Nx's `"..."` token expands to the inferred list at its
  // position. So a project adding a cross-project edge writes
  // `"dependsOn": ["...", "backend:deploy"]` and keeps both the edge below and this executor —
  // measured, not assumed, against an inferred base.
  //
  // `deploy` is INFERRED for a private wrangler project rather than patched onto a hand-written
  // one. The executor is a constant of the convention, not of the project: every consumer wrote
  // the same `nx:run-commands` wrapper around `smoo wrangler deploy-stage`. `private: true` is the second half of the
  // detection: a PUBLISHED package's wrangler manifest documents a binding for its consumers,
  // so inferring a deploy from it would put a live `wrangler deploy` of someone's documentation
  // one `nx run-many -t deploy` away. A published package that really is deployed declares
  // `deploy` itself. `deploy-build` stays declaration-driven in the other direction, because
  // only the project knows what building it means — the plugin supplies its POLICY (cache
  // honestly) and nothing else.
  if (DEPLOY_BUILD_TARGET in declaredTargets) {
    targets[DEPLOY_BUILD_TARGET] = { cache: true };
  }
  if (isDeployableWranglerProject) {
    // Naming only an edge that exists is tidiness, not a guard: Nx tolerates a `dependsOn` on a
    // target the project lacks — measured, the task just runs alone — and a wrangler worker can
    // legitimately have no build at all, since wrangler bundles its own TypeScript. Pointing at a
    // target that is not there would only make `nx graph` claim a prerequisite nothing satisfies.
    const fileDerivedHalf =
      DEPLOY_BUILD_TARGET in declaredTargets
        ? DEPLOY_BUILD_TARGET
        : hasOrdinaryBuildOutputTarget || 'build' in declaredTargets
          ? 'build'
          : null;
    targets[DEPLOY_TARGET] = {
      executor: WRANGLER_DEPLOY_EXECUTOR,
      cache: true,
      inputs: WRANGLER_DEPLOY_INPUTS,
      outputs: [],
      ...(fileDerivedHalf === null ? {} : { dependsOn: [fileDerivedHalf] }),
      options: {},
    };
  }

  // Empty `outputs`, deliberately and explicitly: this aggregate runs no
  // command, so every file under dist belongs to the concrete target that
  // emitted it. Claiming `{projectRoot}/dist` here would cache the children's
  // bytes a second time under the aggregate's hash, and would make `smoo
  // github-ci nx-run-many --collect-outputs` attribute to `build` whatever sits
  // under dist — including platform-target artifacts the collect excludes on
  // purpose and stale artifacts of targets that never ran. Two collected trees
  // then claim one binary and `apply-outputs` rejects the overlap. Omitting the
  // key is not the same thing: Nx gives a `build` or `prepare` target without
  // `outputs` its legacy defaults (`{projectRoot}/dist`, `/build`, `/public`,
  // `dist/{projectRoot}`), so a cache hit on the aggregate — whose key does
  // not move when only a child's own inputs do — restored the children's
  // previous dist over what they had just emitted. `lint` and `test` are
  // aggregates on the same terms. Same reason nx.json must not put `outputs` in
  // targetDefaults.build (see validateBuildTargetDefault).
  if (hasOrdinaryBuildOutputTarget) {
    targets.build = {
      executor: 'nx:noop',
      cache: true,
      outputs: [],
      // One edge per target, in the order the sources are listed.
      dependsOn: [
        ...new Set([
          '^build',
          ...buildOutputTargetNames([...Object.keys(declaredTargets), ...Object.keys(targets)]),
          ...hostPlatformBinaries,
        ]),
      ],
    };
  }
  if (targets['typecheck-tests']) {
    if (hasLibTsconfig) {
      // Test configs may resolve both upstream workspace declarations and the
      // package's own `./index.js` through dist, so upstream `*-js` lanes and the
      // current-project declaration output are rebuilt first, even when a package
      // overrides `tsc-js` or `typecheck`.
      targets['typecheck-tests'].dependsOn = ['^*-js', 'tsc-js', 'typecheck', ...typecheck.dependsOn];
    } else if (targets.build) {
      // Even when a package overrides `build` and drops `^build`, test typechecking
      // still requires upstream `*-js` declaration outputs first.
      targets['typecheck-tests'].dependsOn = ['^*-js', 'build', ...typecheck.dependsOn];
    }
  }

  // A Bun suite that `--shard` splits and a `--timings` manifest balances gets a
  // check, which `lint` depends on, that the manifest names every file the
  // shards run: Bun charges an unnamed file the median, and unnamed files
  // cluster into one shard. Cached on the manifests, the bunfig and the names
  // Bun's discovery would find, which include gitignored files no file input keys.
  const sharded = timingsShardedSuite(projectRoot, declaredTargets);
  if (!sharded.ok) {
    throw new Error(`${packageJsonPath}: ${sharded.error}`);
  }
  if (sharded.suite !== null) {
    targets[SHARD_TIMINGS_TARGET] = {
      executor: SHARD_TIMINGS_EXECUTOR,
      cache: true,
      inputs: [
        ...timingsSuiteInputs(sharded.suite),
        { externalDependencies: pluginInstalledIn(workspaceRoot) ? [PLUGIN_PACKAGE] : [] },
      ],
      outputs: [],
      options: { cwd: sharded.suite.cwd, args: sharded.suite.args },
    };
    validationTargets.push(SHARD_TIMINGS_TARGET);
  }

  const {
    commands: lintCommands,
    inputs: lintProgramInputs,
    tsconfigInputs: lintTsconfig,
    eslintFileSet,
    typed: typedLint,
    oxlint: oxlintLint,
    hasLintSources,
    runsTidy,
    usesTidyToken,
  } = projectLintCommands(projectRoot, workspaceRoot, eslint, tidyMode, parsedTsconfigs);
  // The typed ESLint pass runs from the root's node_modules/.bin, and each linter loads the packages its
  // configs name; the jiti that reads a TypeScript config's loads is ESLint's.
  const runsEslint = eslintFileSet !== null && eslint?.hasEslintConfig === true;
  const runsNativeTypedLinter =
    eslintFileSet !== null && eslint?.hasEslintConfig !== true && eslint?.nativeTypedLinter !== null;
  const lintScopes = [
    ...bunLoadInput(rootManifests, [...(runsEslint ? ['eslint'] : [])]).externalDependencies,
    ...(runsEslint ? (eslint?.configScopes ?? []) : []),
    ...(typedLint?.scopes ?? []),
    ...(oxlintLint?.scopes ?? []),
  ];
  // Every lint tool reaches its own verdict in one run: run-commands would end the
  // other tools once one fails, and their findings would surface a run later.
  if (validationTargets.length > 0 || lintCommands.length > 0) {
    targets.lint = {
      executor: lintCommands.length > 0 ? ALL_VERDICTS_EXECUTOR : 'nx:noop',
      ...(eslintFileSet === null ? {} : { metadata: { eslintFileSet } }),
      cache: true,
      dependsOn: validationTargets,
      outputs: [],
      inputs: [
        selfDefault,
        dependencyProduction,
        ...checkInputs,
        ...lintProgramInputs,
        ...[...TIDY_CONFIG_FILES, ...(runsEslint ? ESLINT_CONFIG_FILES : [])].flatMap((name) => [
          `{workspaceRoot}/${name}`,
          `{projectRoot}/${name}`,
        ]),
        ...(runsTidy ? [tidyPatternsInput(), TIDY_INPUT] : []),
        ...(runsNativeTypedLinter && eslint?.nativeTypedLinter === 'local-entry'
          ? ['{workspaceRoot}/packages/4-devtools/cli/src/lint/**/*.ts']
          : []),
        ...(eslint?.configImports ?? []).map((path) => `{workspaceRoot}/${path}`),
        // Every path a typed config of this project can have, whether or not a file is there: one added or removed
        // re-keys the lint, and a sibling project's keys nothing here. Then what the selected one loads.
        ...(runsEslint ? typedConfigDirectories(projectRoot) : []).flatMap((directory) =>
          ESLINT_TYPED_CONFIG_FILES.map((name) => `{workspaceRoot}/${posix.join(directory, name)}`),
        ),
        ...(typedLint?.imports ?? [])
          .filter((path) => !ESLINT_CONFIG_FILES.includes(path) && eslint?.configImports.includes(path) !== true)
          .map((path) => `{workspaceRoot}/${path}`),
        // Every path an Oxlint config of this project can have, whether or not a file is there: adding or removing
        // `.oxlintrc.json` or `oxlint.config.ts` re-keys the lint without churning Rust-only projects.
        ...(hasLintSources ? typedConfigDirectories(projectRoot) : []).flatMap((directory) =>
          OXLINT_CONFIG_FILES.map((name) => `{workspaceRoot}/${posix.join(directory, name)}`),
        ),
        ...(oxlintLint?.imports ?? [])
          .filter(
            (path) =>
              !ESLINT_CONFIG_FILES.includes(path) &&
              eslint?.configImports.includes(path) !== true &&
              typedLint?.imports.includes(path) !== true,
          )
          .map((path) => `{workspaceRoot}/${path}`),
        ...(lintScopes.length > 0 ? [bunScopeInput(projectRoot, lintScopes)] : []),
        // Legacy bun lint binary input only when ESLint config mode is active.
        ...(runsEslint ? [LINT_BUN_INPUT] : []),
        // Oxlint binary on PATH (from devenv), keyed by its reported version when an Oxlint config applies.
        ...(oxlintLint !== null ? [runtimeInput('oxlint --version')] : []),
        // The type-aware linter reads the nearest tsconfig.json above each linted file and its `extends` chain.
        ...lintTsconfig,
      ],
      ...(lintCommands.length > 0
        ? {
            options: {
              commands: lintCommands,
              cwd: '.',
              ...(eslintFileSet === null ? {} : { eslintProjectRoot: projectRoot }),
              ...(usesTidyToken ? { tidyProjectRoot: projectRoot } : {}),
            } satisfies AllVerdictsOptions,
          }
        : {}),
    };
  }

  // A Linux leaf's peak waiter (its tree's children), an idle-bounded run's hang snapshot, the Darwin Node idle clock and the Cargo admission observer
  // load the local procinfo addon (`childPids` and the other per-process facts, `awakeTimeMs`, `processLineages`). They
  // can fail a run but do not change a passing command, so none keys its bytes (README,
  // "Bounded exec key"). Declarations retain these prerequisites with Nx's ordinary "..." merge token. The wall-only
  // release-check judges already built shipping artifacts and remains dependency-free.
  const addonProducers = nativeToolDependsOn(nativeTools, 'procinfo');
  if (addonProducers.length > 0) {
    const isProcinfoProject = addonProducers.some((dep) => {
      if (typeof dep !== 'object' || dep === null || !('projects' in dep)) return false;
      const projects = dep.projects;
      return Array.isArray(projects) ? projects.includes(projectName) : projects === projectName;
    });
    for (const name of new Set([...Object.keys(targets), ...Object.keys(declaredTargets)])) {
      const declared = declaredTargets[name];
      const executor =
        isRecord(declared) && declared.executor !== undefined ? declared.executor : targets[name]?.executor;
      if (executor !== '@smoothbricks/nx-plugin:bounded-exec' || name === 'release-check') continue;
      // The procinfo addon producer's own napi build targets cannot depend on procinfo:napi-native (circular).
      if (isProcinfoProject && (name === 'cargo-napi' || name.startsWith('napi-'))) continue;
      const runs = [...targetOptionSets(declared), ...targetOptionSets(targets[name])];
      const needsAddon = runs.some(
        (options) =>
          options.nativeTest !== undefined ||
          runsAsCargoLeaf(boundedCommandLine(options) ?? '') ||
          typeof options.idleTimeoutMs === 'number' ||
          hostPlatform?.targetFamily === 'linux',
      );
      if (!needsAddon) continue;
      // Nx discards an incompatible executor's inferred configuration; only the runtime prerequisites belong below it.
      if (targets[name]?.executor !== undefined && targets[name]?.executor !== executor) targets[name] = {};
      targets[name] ??= {};
      const target = targets[name];
      target.dependsOn = [...(target.dependsOn ?? []), ...addonProducers];
    }
  }

  // The package's addon loader reads napi-debug's dev-profile addon when NAPI_DEBUG_ADDON=1 (createNapiTestTarget), so
  // a target whose run sets it, in its declaration or its inference, runs after that build and keys the addon it writes.
  if (targets['napi-debug'] !== undefined) {
    for (const name of new Set([...Object.keys(targets), ...Object.keys(declaredTargets)])) {
      const declared = declaredTargets[name];
      const runs = [...targetOptionSets(declared), ...targetOptionSets(targets[name])];
      if (!runs.some((options) => isRecord(options.env) && options.env.NAPI_DEBUG_ADDON === '1')) continue;
      const executor =
        isRecord(declared) && declared.executor !== undefined ? declared.executor : targets[name]?.executor;
      // Nx discards an incompatible executor's inferred configuration; only the addon prerequisite belongs below it.
      if (targets[name]?.executor !== undefined && targets[name]?.executor !== executor) {
        targets[name] = {};
      }
      targets[name] ??= {};
      const target = targets[name];
      const named = [
        ...(target.dependsOn ?? []),
        ...(isRecord(declared) && Array.isArray(declared.dependsOn) ? declared.dependsOn : []),
      ];
      if (!named.includes('napi-debug')) {
        target.dependsOn = [...(target.dependsOn ?? []), 'napi-debug'];
      }
      const inputs =
        target.inputs ?? (isRecord(declared) && Array.isArray(declared.inputs) ? [] : ['default', '^production']);
      target.inputs = [...inputs, { dependentTasksOutputFiles: '**/*.node', transitive: false }];
    }
  }

  // Bun test targets that load @smoothbricks/validation/bun/preload (directly or via lmao/cli preload)
  // transform live TypeScript through ttsc native Go plugin hosts. Infer one cached `ttsc-plugin-hosts`
  // producer per such package and wire each preloaded Bun test target to depend on it and read its
  // `.cache/ttsc-plugin-hosts` directory, eliminating cold inline Go compilation during test progress bounds.
  const ttscPreloadedTests: { name: string; effectiveCwd: string }[] = [];
  for (const name of new Set([...Object.keys(targets), ...Object.keys(declaredTargets)])) {
    if (name === 'ttsc-plugin-hosts' || name.startsWith('ttsc-plugin-hosts-') || name === 'release-check') continue;
    const runs: TargetOptionObject[] = [];
    const declared = declaredTargets[name];
    if (isTargetWithOptions(declared)) {
      if (declared.options !== undefined) runs.push(declared.options);
      if (declared.configurations !== undefined) runs.push(...Object.values(declared.configurations));
    }
    const inferred = targets[name];
    if (inferred !== undefined) {
      if (isTargetOptionObject(inferred.options)) runs.push(inferred.options);
      if (inferred.configurations !== undefined) {
        for (const cfg of Object.values(inferred.configurations)) {
          if (isTargetOptionObject(cfg)) runs.push(cfg);
        }
      }
    }
    for (const options of runs) {
      if (typeof options.command !== 'string') continue;
      const command = boundedCommand({
        command: options.command,
        args:
          typeof options.args === 'string' ? options.args : options.args !== undefined ? [...options.args] : undefined,
      });
      const rawCwd = options.cwd;
      const effectiveCwd =
        typeof rawCwd === 'string'
          ? resolveNxTokensInOptions({ cwd: rawCwd }, { root: projectRoot, name: projectName }, name).cwd || '.'
          : projectRoot;
      if (bunTestCommandLoadsTtscPreload(command, workspaceRoot, effectiveCwd)) {
        ttscPreloadedTests.push({ name, effectiveCwd });
        break;
      }
    }
  }
  if (ttscPreloadedTests.length > 0) {
    const declaredHostTarget = declaredTargets['ttsc-plugin-hosts'];
    const keepsSplitHostAggregate =
      isDeclaredTargetSummary(declaredHostTarget) && declaredHostTarget.executor === 'nx:noop';
    if (!keepsSplitHostAggregate) {
      const hostConfigPaths = collectPackageHostTsconfigPaths(absoluteProjectRoot);
      const hostChain: TypescriptConfigChainParts = { inputs: new Set(), extendsLoads: [], transformLoads: [] };
      const hostWalked = new Set<string>();
      for (const configPath of hostConfigPaths) {
        const relConfig = relative(workspaceRoot, configPath).replaceAll('\\', '/');
        hostChain.inputs.add(`{workspaceRoot}/${relConfig}`);
        addTypescriptConfigAncestors(configPath, workspaceRoot, hostChain, hostWalked, parsedTsconfigs);
      }
      const depQueue = [
        ...Object.keys(packageJson.dependencies ?? {}),
        ...Object.keys(packageJson.devDependencies ?? {}),
      ];
      const seenDeps = new Set<string>();
      while (depQueue.length > 0) {
        const depName = depQueue.shift();
        if (depName === undefined || seenDeps.has(depName)) continue;
        seenDeps.add(depName);
        const memberRoot = resolveWorkspaceMemberRoot(workspaceRoot, depName);
        if (memberRoot === null || memberRoot === projectRoot) continue;
        const memberPkgPath = join(workspaceRoot, memberRoot, 'package.json');
        if (!existsSync(memberPkgPath)) continue;
        const memberPkg: unknown = readJsonFile(memberPkgPath);
        if (!isLiveSourcePackageManifest(memberPkg)) continue;
        if (memberPkg.dependencies !== undefined) {
          for (const transitive of Object.keys(memberPkg.dependencies)) depQueue.push(transitive);
        }
        if (!packageExportsLiveTypeScript(memberPkg.exports)) continue;
        hostChain.inputs.add(`{workspaceRoot}/${memberRoot}/package.json`);
        for (const candidateName of ['tsconfig.lib.json', 'tsconfig.json']) {
          const candidateAbs = join(workspaceRoot, memberRoot, candidateName);
          if (existsSync(candidateAbs)) {
            hostChain.inputs.add(`{workspaceRoot}/${memberRoot}/${candidateName}`);
            addTypescriptConfigAncestors(candidateAbs, workspaceRoot, hostChain, hostWalked, parsedTsconfigs);
            break;
          }
        }
      }
      const pluginInstalled = pluginInstalledIn(workspaceRoot);
      const prepareHelperRel = posix.join(
        posix.relative(projectRoot, '.'),
        'node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-prepare-ttsc-hosts.js',
      );
      const pluginEdge =
        !pluginInstalled && packageJson.name !== '@smoothbricks/nx-plugin' && nativeTools?.plugin !== undefined
          ? [{ projects: [nativeTools.plugin], target: 'build' }]
          : [];
      targets['ttsc-plugin-hosts'] = {
        executor: 'nx:run-commands',
        cache: true,
        metadata: { smooTaskKind: 'test' },
        inputs: [
          '{projectRoot}/package.json',
          ...hostChain.inputs,
          ...(hasBunToolchainNamedInput
            ? ['bunToolchain']
            : [bunLockInput('.'), '{workspaceRoot}/patches/**/*', '!{workspaceRoot}/patches/**/*.md']),
          ...goToolchainInputs(),
          TYPECHECK_COMPILER_INPUT,
          ...(hasBunToolchainNamedInput || projectRoot !== '.' ? [bunLockInput(projectRoot)] : []),
          ...(pluginInstalled
            ? [{ externalDependencies: [PLUGIN_PACKAGE] }]
            : [{ dependentTasksOutputFiles: '**/dist/bin/smoo-nx-prepare-ttsc-hosts.js', transitive: false as const }]),
        ],
        outputs: ['{projectRoot}/.cache/ttsc-plugin-hosts/plugins/*/plugin'],
        ...(pluginEdge.length > 0 ? { dependsOn: pluginEdge } : {}),
        options: {
          command: `node ${prepareHelperRel} .`,
          cwd: projectRoot,
          env: {
            TTSC_CACHE_DIR: '.cache/ttsc-plugin-hosts',
          },
        },
      };
    }
    for (const { name, effectiveCwd } of ttscPreloadedTests) {
      const declared = declaredTargets[name];
      const declaredSummary = isDeclaredTargetSummary(declared) ? declared : undefined;
      const executor = declaredSummary?.executor !== undefined ? declaredSummary.executor : targets[name]?.executor;
      if (targets[name]?.executor !== undefined && targets[name]?.executor !== executor) {
        targets[name] = {};
      }
      targets[name] ??= {};
      const target = targets[name];
      const namedDeps = [...(target.dependsOn ?? []), ...(declaredSummary?.dependsOn ?? [])];
      if (!namedDeps.includes('ttsc-plugin-hosts')) {
        target.dependsOn = [...(target.dependsOn ?? []), 'ttsc-plugin-hosts'];
      }
      const relCacheDir = posix.join(posix.relative(effectiveCwd, projectRoot) || '.', '.cache/ttsc-plugin-hosts');
      const existingEnv = isStringEnvMap(target.options?.env) ? target.options.env : {};
      if (existingEnv.TTSC_CACHE_DIR === undefined) {
        target.options = {
          ...target.options,
          env: {
            ...existingEnv,
            TTSC_CACHE_DIR: relCacheDir,
          },
        };
      }
    }
  }

  // A plugin executor is a file the workspace plugin's own build writes, so a target that starts before that build
  // ends loads the dist a previous build left: one without the executors the plugin gained since (a Linux CLI
  // target failed "Could not resolve ./dist/executors/cargo-zigbuild/executor.js" in a checkout restored from a
  // cache that predated it). Every such target of every project but the plugin takes the one edge, so no executor
  // needs its own: the executors that build the plugin (the bootstrap ones) take none, the plugin's own targets
  // are ordered by its own graph, and release-check stays dependency-free (specs/cowshed/06_cli.md,
  // `release-check`). Declarations that replace `dependsOn` keep it with Nx's "..." token.
  if (packageJson.name !== '@smoothbricks/nx-plugin') {
    for (const name of new Set([...Object.keys(targets), ...Object.keys(declaredTargets)])) {
      if (name === 'release-check') continue;
      const declared = declaredTargets[name];
      const executor =
        isRecord(declared) && declared.executor !== undefined ? declared.executor : targets[name]?.executor;
      const edge = pluginBuildDependsOn(nativeTools, executor);
      if (edge.length === 0) continue;
      // Nx discards an incompatible executor's inferred configuration; only the edge belongs below it.
      if (targets[name]?.executor !== undefined && targets[name]?.executor !== executor) {
        targets[name] = {};
      }
      targets[name] ??= {};
      const target = targets[name];
      const present = new Set((target.dependsOn ?? []).map((dependency) => JSON.stringify(dependency)));
      target.dependsOn = [
        ...(target.dependsOn ?? []),
        ...edge.filter((dependency) => !present.has(JSON.stringify(dependency))),
      ];
    }
  }
  // Publish each inferred target's semantic kind (`inferredTaskKind`) as metadata. Nx merges metadata beneath a
  // declaration, so the final graph still says which tasks are build and which are test work after a package rewrites
  // one. Fresh objects: `CARGO_PRODUCER_METADATA` is shared by every producer.
  for (const [name, target] of Object.entries(targets)) {
    const kind = inferredTaskKind(name);
    if (kind !== undefined) {
      target.metadata = { ...target.metadata, smooTaskKind: kind };
    }
  }

  // The inferred typecheck's compiler, named only where its command is the one inferred here: a declared typecheck
  // that runs another command runs something this inference does not know.
  const typecheckCompilerInputs =
    targets.typecheck === undefined ||
    targets.typecheck.executor !== 'nx:run-commands' ||
    replacesInferredCommand(declaredTargets.typecheck, targets.typecheck.executor)
      ? []
      : typecheck.inputs;
  // A declared target REPLACES the inferred input list, pin included, so a
  // repository that hand-writes `inputs` for a cargo target silently loses its
  // toolchain identity. Name the identity once here so such a declaration can
  // reference it as `cargoToolchain` instead of restating entries that could
  // drift from the plugin; `smoo monorepo validate` refuses a cached cargo
  // target that does not reach it. Defined only for projects that
  // HAVE cargo targets: a project's namedInputs definitions are hashed into
  // its configuration hash, so defining it everywhere would invalidate every
  // task in the repository to serve projects that can never reference it.
  const namedInputs: Record<string, NonNullable<TargetConfiguration['inputs']>> = {
    [BUN_LOCK_SCOPE_NAMED_INPUT]: [bunLockInput(projectRoot)],
    ...(typecheckCompilerInputs.length === 0 ? {} : { [TYPECHECK_COMPILER_NAMED_INPUT]: [...typecheckCompilerInputs] }),
    ...(versionless === null
      ? {}
      : {
          [VERSIONLESS_PRODUCTION_INPUT]: ['production', ...versionlessProjectInputs],
          [VERSIONLESS_DEFAULT_INPUT]: ['default', ...versionlessProjectInputs],
        }),
    ...([...Object.keys(targets), ...Object.keys(declaredTargets)].some(
      (name) => name.startsWith('cargo-') || name.startsWith('napi-'),
    )
      ? { [CARGO_TOOLCHAIN_NAMED_INPUT]: cargoToolchainInputs() }
      : {}),
    ...(goModule !== null ||
    [...Object.keys(targets), ...Object.keys(declaredTargets)].some(
      (name) => name.startsWith('go-') || name === 'ttsc-plugin-hosts' || name.startsWith('ttsc-plugin-hosts-'),
    )
      ? { [GO_TOOLCHAIN_NAMED_INPUT]: goToolchainInputs() }
      : {}),
  };
  // A custom Cargo target names this instead of a hand-kept crate list or a
  // per-project runtime command: Cargo decides the closure once per graph
  // computation and Nx hashes its files from its own index. Defined for a
  // project with a workspace crate under its root — the same projects the
  // `--closure <projectRoot>` command could describe.
  const closureSources = cargoSourcesUnder(projectRoot, cargoWorkspaces);
  if (closureSources.length > 0) {
    namedInputs[CARGO_CLOSURE_INPUT] = await cargoClosureInputs(projectRoot, closureSources);
  }
  // Per-crate Cargo closures declared in `nx.metadata.cargoCrateClosures` reuse the Cargo resolves already computed
  // for this graph pass (zero duplicate `cargo metadata` invocations) and fail closed on unknown crates or mutable
  // path dependencies outside the Nx workspace.
  const rawCrateClosures = isRecord(packageJson.nx?.metadata) ? packageJson.nx.metadata.cargoCrateClosures : undefined;
  if (rawCrateClosures !== undefined) {
    const parsedClosures = parseCargoCrateClosures(rawCrateClosures, packageJsonPath);
    if (!parsedClosures.ok) {
      throw new Error(parsedClosures.reason);
    }
    const allCargoSources = cargoWorkspaces.map((workspace) => workspace.closureSource);
    for (const [inputName, spec] of Object.entries(parsedClosures.value)) {
      if (inputName in namedInputs) {
        throw new Error(
          `${packageJsonPath}: cargoCrateClosures key "${inputName}" collides with an inferred namedInput`,
        );
      }
      namedInputs[inputName] = await cargoCrateClosureInputs(projectRoot, spec, allCargoSources, closureSources);
    }
  }
  const externalNodes = await lockScopeNodes(
    projectRoot,
    [
      ...Object.values(targets).map((target) => target.inputs),
      ...Object.values(declaredTargets).map((target) => (isRecord(target) ? target.inputs : undefined)),
      ...Object.values(namedInputs),
    ],
    cargoWorkspaces,
  );
  return {
    ...(Object.keys(externalNodes).length === 0 ? {} : { externalNodes }),
    projects: {
      [projectRoot]: {
        name: projectName,
        targets,
        // A named input is what `{ input, dependencies: true }` resolves in
        // each DEPENDENCY's own context, so the dependency half needs one to
        // exist per project. A `json` path interpolates `{projectRoot}` per
        // project, but a `runtime` command does NOT — it reaches the shell
        // literally — so a crate digest can only name its own root from here.
        // Nx resolves a named input from the project first and nx.json second,
        // so a workspace-wide definition still covers projects this plugin
        // never inferred.
        ...(Object.keys(namedInputs).length === 0 ? {} : { namedInputs }),
      },
    },
  };
}

/** The Cargo resolves with a workspace crate under `directory`: the ones its crates' closure and lock scope cover. */
function cargoSourcesUnder(directory: string, cargoWorkspaces: readonly CargoWorkspace[]): CargoClosureSource[] {
  return cargoWorkspaces
    .filter((workspace) =>
      workspace.packages.some(({ package: pkg }) => {
        const crate = posix.join(workspace.projectRoot, pkg.dir);
        return directory === '.' || crate === directory || crate.startsWith(`${directory}/`);
      }),
    )
    .map((workspace) => workspace.closureSource);
}

/**
 * The lock-scope nodes a project publishes: its own bun node, and one Cargo
 * node per directory its inputs name, computed from the resolves that cover
 * it. A project names only nodes its own crates' resolves define, so two
 * projects publishing the same node publish the same value.
 */
async function lockScopeNodes(
  projectRoot: string,
  inputLists: readonly unknown[],
  cargoWorkspaces: readonly CargoWorkspace[],
): Promise<Record<string, ProjectGraphExternalNode>> {
  const directories = new Set<string>();
  for (const inputs of inputLists) {
    if (!Array.isArray(inputs)) continue;
    for (const input of inputs) {
      if (!isRecord(input) || !Array.isArray(input.externalDependencies)) continue;
      for (const name of input.externalDependencies) {
        if (typeof name === 'string' && name.startsWith(CARGO_LOCK_NODE_PREFIX)) {
          directories.add(name.slice(CARGO_LOCK_NODE_PREFIX.length));
        }
      }
    }
  }
  const own = bunLockNode(projectRoot);
  const runtime = bunLockRuntimeNode(projectRoot);
  const nodes: Record<string, ProjectGraphExternalNode> = { [own.name]: own, [runtime.name]: runtime };
  for (const node of await Promise.all(
    [...directories].map((directory) => cargoLockNode(directory, cargoSourcesUnder(directory, cargoWorkspaces))),
  )) {
    nodes[node.name] = node;
  }
  return nodes;
}

interface ResolvedCargoWasmConfig {
  cargoPackage: string;
  libraryName: string;
  manifestPath: string;
  outputDirectory: string;
  targets: Array<{ bindgenTarget: string; outputName: string }>;
}

const WASM_BINDGEN_OUTPUT_NAMES: Readonly<Record<string, string>> = {
  bundler: 'bundler',
  deno: 'deno',
  module: 'module',
  'no-modules': 'no-modules',
  nodejs: 'node',
  web: 'web',
};

async function resolveCargoWasmConfig(
  absoluteProjectRoot: string,
  packageJsonPath: string,
  workspaceRoot: string,
  repoRootPackages: readonly AttributedCargoWorkspacePackage[],
): Promise<ResolvedCargoWasmConfig | null> {
  const manifestPaths = repoRootPackages.map((pkg) => posix.join(pkg.dir, 'Cargo.toml'));
  if (manifestPaths.length === 0) {
    manifestPaths.push('Cargo.toml');
    const cratesDirectory = join(absoluteProjectRoot, 'crates');
    if (existsSync(cratesDirectory)) {
      const crateEntries = await readdir(cratesDirectory, { withFileTypes: true });
      for (const entry of crateEntries.sort((left, right) => left.name.localeCompare(right.name))) {
        if (entry.isDirectory()) {
          const manifestPath = posix.join('crates', entry.name, 'Cargo.toml');
          if (existsSync(join(absoluteProjectRoot, manifestPath))) {
            manifestPaths.push(manifestPath);
          }
        }
      }
    }
  }

  const resolved: ResolvedCargoWasmConfig[] = [];
  for (const manifestPath of manifestPaths) {
    const absoluteManifestPath =
      repoRootPackages.length > 0 ? join(workspaceRoot, manifestPath) : join(absoluteProjectRoot, manifestPath);
    if (!existsSync(absoluteManifestPath)) {
      continue;
    }
    const manifest: unknown = parseToml(await readFile(absoluteManifestPath, 'utf-8'));
    const cargoPackage = isRecord(manifest) && isRecord(manifest.package) ? manifest.package : null;
    const metadata = cargoPackage && isRecord(cargoPackage.metadata) ? cargoPackage.metadata : null;
    const smoothbricks = metadata && isRecord(metadata.smoothbricks) ? metadata.smoothbricks : null;
    const rawConfig = smoothbricks && isRecord(smoothbricks['wasm-bindgen']) ? smoothbricks['wasm-bindgen'] : null;
    if (!rawConfig) {
      continue;
    }

    const packageName = cargoPackage?.name;
    if (typeof packageName !== 'string' || !/^[A-Za-z0-9_-]+$/.test(packageName)) {
      throw new Error(`${packageJsonPath}: ${manifestPath} must declare a valid package.name for Wasm inference`);
    }
    const lib = isRecord(manifest) && isRecord(manifest.lib) ? manifest.lib : null;
    const crateTypes = lib?.['crate-type'];
    if (!Array.isArray(crateTypes) || !crateTypes.includes('cdylib')) {
      throw new Error(`${packageJsonPath}: ${manifestPath} Wasm inference requires lib.crate-type to include cdylib`);
    }
    const rawLibraryName = lib?.name ?? packageName.replaceAll('-', '_');
    if (typeof rawLibraryName !== 'string' || !/^[A-Za-z0-9_]+$/.test(rawLibraryName)) {
      throw new Error(`${packageJsonPath}: ${manifestPath} must declare a valid Rust library name`);
    }

    const rawTargets = rawConfig.targets;
    if (!Array.isArray(rawTargets) || rawTargets.length === 0) {
      throw new Error(
        `${packageJsonPath}: ${manifestPath} smoothbricks.wasm-bindgen.targets must be a non-empty string array`,
      );
    }
    const bindgenTargetSet = new Set<string>();
    for (const target of rawTargets) {
      if (typeof target !== 'string') {
        throw new Error(
          `${packageJsonPath}: ${manifestPath} smoothbricks.wasm-bindgen.targets must be a non-empty string array`,
        );
      }
      bindgenTargetSet.add(target);
    }
    const bindgenTargets = [...bindgenTargetSet];
    const targets = bindgenTargets.map((bindgenTarget) => {
      const outputName = WASM_BINDGEN_OUTPUT_NAMES[bindgenTarget];
      if (!outputName) {
        throw new Error(`${packageJsonPath}: ${manifestPath} has unsupported wasm-bindgen target ${bindgenTarget}`);
      }
      return { bindgenTarget, outputName };
    });

    const rawOutputDirectory = rawConfig['out-dir'] ?? 'dist-wasm';
    if (typeof rawOutputDirectory !== 'string' || !/^[A-Za-z0-9._/-]+$/.test(rawOutputDirectory)) {
      throw new Error(
        `${packageJsonPath}: ${manifestPath} smoothbricks.wasm-bindgen.out-dir must be a safe relative path`,
      );
    }
    const outputDirectory = posix.normalize(rawOutputDirectory);
    if (
      outputDirectory === '.' ||
      outputDirectory === '..' ||
      outputDirectory.startsWith('../') ||
      outputDirectory.startsWith('/')
    ) {
      throw new Error(
        `${packageJsonPath}: ${manifestPath} smoothbricks.wasm-bindgen.out-dir must stay inside the project`,
      );
    }

    resolved.push({
      cargoPackage: packageName,
      libraryName: rawLibraryName,
      manifestPath,
      outputDirectory,
      targets,
    });
  }

  if (resolved.length > 1) {
    throw new Error(`${packageJsonPath}: only one Cargo crate may declare smoothbricks.wasm-bindgen metadata`);
  }
  return resolved[0] ?? null;
}

interface ResolvedNapiConfig {
  binaryName: string;
  cargoPackage: string;
  manifestPath: string;
  targets: string[];
}

function inferTypescriptOutputs(outDir: string | null): string[] {
  // No .tsbuildinfo here: the emit executor overlays incremental: false, so
  // tsc-js never writes one and a declared-but-absent output fails the
  // release-candidate output inspection.
  return outDir === null
    ? ['{projectRoot}/dist/**/*.{js,cjs,mjs,jsx,d.ts,d.cts,d.mts}{,.map}']
    : [`{projectRoot}/${outDir}/`];
}

/**
 * Whether the emit `inferTypescriptOutputs(outDir)` declares writes the project-relative `path`: a file beneath
 * outDir, or JavaScript beneath dist for a config that states no outDir. A package bin a second emit, a bundler or Git
 * puts elsewhere is not this emit's: a tsc-js that claimed one stat'ed it on a clean checkout before anything wrote it.
 */
function typescriptEmitWrites(outDir: string | null, path: string): boolean {
  const emitted = posix.normalize(path.replaceAll('\\', '/'));
  return outDir === null
    ? emitted.startsWith('dist/') && /\.(?:[cm]?js|jsx)$/.test(emitted)
    : emitted.startsWith(`${outDir}/`);
}

/** The project-relative `compilerOptions.outDir` the config itself states, or null when it states none. */
function typescriptOutDir(tsconfigPath: string, packageJsonPath: string): string | null {
  const tsconfig: unknown = readJsonFile(tsconfigPath);
  const compilerOptions = isRecord(tsconfig) && isRecord(tsconfig.compilerOptions) ? tsconfig.compilerOptions : null;
  const outDir = compilerOptions?.outDir;
  if (typeof outDir !== 'string' || outDir.length === 0) {
    return null;
  }
  const normalized = posix.normalize(outDir.replaceAll('\\', '/'));
  if (normalized === '.' || normalized === '..' || normalized.startsWith('../') || normalized.startsWith('/')) {
    throw new Error(`${packageJsonPath}: tsconfig.lib.json compilerOptions.outDir must stay inside the project`);
  }
  return normalized.replace(/\/$/, '');
}

function resolveNapiConfig(
  packageJson: PackageJson,
  packageJsonPath: string,
  absoluteProjectRoot: string,
  isCargoWorkspace: boolean,
  repoRootPackages: readonly AttributedCargoWorkspacePackage[],
): ResolvedNapiConfig | null {
  if (!packageJson.napi) {
    return null;
  }
  if (!isCargoWorkspace && repoRootPackages.length === 0) {
    throw new Error(`${packageJsonPath}: napi target inference requires a Cargo workspace containing this project`);
  }

  const binaryName = packageJson.napi.binaryName;
  if (typeof binaryName !== 'string' || !/^[A-Za-z0-9_-]+$/.test(binaryName)) {
    throw new Error(`${packageJsonPath}: napi.binaryName must contain only letters, numbers, hyphens, or underscores`);
  }
  const rawTargets = packageJson.napi.targets;
  if (!Array.isArray(rawTargets) || rawTargets.length === 0) {
    throw new Error(`${packageJsonPath}: napi.targets must be a non-empty array of target triples`);
  }
  const targetSet = new Set<string>();
  for (const target of rawTargets) {
    if (typeof target !== 'string') {
      throw new Error(`${packageJsonPath}: napi.targets must be a non-empty array of target triples`);
    }
    targetSet.add(target);
  }
  const targets = [...targetSet];
  for (const target of targets) {
    if (!NAPI_TARGET_CONVENTIONS[target]) {
      throw new Error(`${packageJsonPath}: unsupported inferred napi target ${target}`);
    }
  }

  const cargoPackage = `${binaryName}-napi`;
  const rootMember = repoRootPackages.find((pkg) => pkg.name === cargoPackage);
  const manifestPath = rootMember ? posix.join(rootMember.dir, 'Cargo.toml') : `crates/${cargoPackage}/Cargo.toml`;
  const absoluteManifestPath = rootMember
    ? join(absoluteProjectRoot, relative(dirname(packageJsonPath), manifestPath))
    : join(absoluteProjectRoot, manifestPath);
  if (!existsSync(absoluteManifestPath)) {
    throw new Error(`${packageJsonPath}: inferred N-API crate is missing at ${manifestPath}`);
  }
  return { binaryName, cargoPackage, manifestPath, targets };
}

function createNapiTargets(
  projectRoot: string,
  config: ResolvedNapiConfig,
  hostPlatform: NapiPlatform | null,
  nativeTools: NativeTools | null,
  repoRooted: boolean,
): Record<string, TargetConfiguration> {
  // napi derives the addon filename ([name]) from the nearest package.json `napi`
  // field starting at the invocation cwd. A repository-root invocation runs where
  // no such field exists, so without an explicit path every repo-rooted build
  // emits index.*.node while the loader resolves binaryName.*.node — a mismatch
  // that stale local artifacts can mask for months.
  const packageJsonPath = repoRooted ? posix.join(projectRoot, 'package.json') : 'package.json';
  const commonCommand = `--manifest-path ${config.manifestPath} --package ${config.cargoPackage} --package-json-path ${packageJsonPath}`;
  const cargoInputs = napiInputs(projectRoot, repoRooted, ['@napi-rs/cli']);
  const cargoCwd = repoRooted ? '.' : projectRoot;
  // A repository-root Cargo invocation runs outside the owning npm package, so
  // Nx's root-only PATH cannot resolve that package's napi CLI.
  const napiCommand = repoRooted ? posix.join(projectRoot, 'node_modules/.bin/napi') : 'napi';
  const outputDir = (projectOutput: string) => (repoRooted ? posix.join(projectRoot, projectOutput) : projectOutput);
  // The directory a run writes into, as its `outputDir` option states it for the run's profile.
  const runOutputDirectory = outputDir(OUTPUT_DIR_ARGUMENT);
  // After a build, the step that writes its input record (build-inputs.ts) into the output directory from the dep-info
  // rustc wrote for the addon (`target/[<triple>/]<profile>/lib<crate>.d`). The record is inside the target's
  // outputs, so Nx restores it with the addon it describes. Relative to the runner's cwd, so the hashed command is
  // the same in every checkout.
  const recordInputs = (triple: string | null, profile: CargoProfile, outputDirectory: string): string => {
    const depInfo = posix.join(
      ...(triple === null ? [] : [triple]),
      CARGO_PROFILE_OUTPUT_DIR[profile],
      `lib${config.cargoPackage.replaceAll('-', '_')}.d`,
    );
    const bin = nativeToolCommand(nativeTools, cargoCwd, 'build-inputs', 'smoo-nx-build-inputs');
    return ` && ${bin} --manifest-path ${config.manifestPath} --dep-info ${depInfo} --output ${outputDirectory}`;
  };
  // The task that builds the executable recordInputs runs, when this workspace builds it.
  const buildInputsTool = nativeToolDependsOn(nativeTools, 'build-inputs');
  const recordedInputs = [...(cargoInputs ?? []), ...buildInputsToolInputs(nativeTools)];
  const targets: Record<string, TargetConfiguration> = {};
  const debugDirectory = '.cache/native-debug';
  for (const triple of config.targets) {
    const convention = NAPI_TARGET_CONVENTIONS[triple];
    if (!convention) {
      throw new Error(`Missing N-API target convention for ${triple}`);
    }
    const targetName = `napi-${convention.architecture}-${convention.targetFamily}`;
    const outputs = nativeOutputPaths(convention.outputName);
    const fileName = `${config.binaryName}.${convention.outputName}.node`;
    if (sameNapiPlatform(convention, hostPlatform)) {
      const source = `${outputs.dev}/${fileName}`;
      const destination = `${debugDirectory}/${fileName}`;
      const staging = `${destination}.partial`;
      targets['napi-debug'] = {
        executor: 'nx:run-commands',
        cache: true,
        // An empty configuration selects the producer's default instead of inheriting `production` from the run.
        dependsOn: [{ target: targetName, configuration: '' }],
        inputs: [
          { externalDependencies: [] },
          { dependentTasksOutputFiles: posix.join(projectRoot, source), transitive: false },
        ],
        outputs: [`{projectRoot}/${destination}`],
        options: {
          cwd: projectRoot,
          command: `mkdir -p ${debugDirectory} && cp ${source} ${staging} && mv -f ${staging} ${destination}`,
        },
      };
    }
    if (convention.targetFamily === 'linux') {
      // Every host builds a Linux addon the same way: devenv's zig through
      // cargo-zigbuild, glibc pinned by the triple suffix. The napi CLI cannot
      // carry that suffix (it looks for the artifact under
      // target/<triple>.2.17/), so the executor names the `.node` itself.
      const nodeFile = (directory: string): string => `{projectRoot}/${directory}/${fileName}`;
      targets[targetName] = {
        executor: '@smoothbricks/nx-plugin:cargo-zigbuild',
        metadata: CARGO_PRODUCER_METADATA,
        cache: true,
        inputs: napiInputs(projectRoot, repoRooted, []),
        // The executor takes no `outputDir`: its `output` file is the one place each profile states where it
        // writes, and the declared output reads the directory holding it from there (`/../`, which Nx's interpolation
        // joins to the parent). The build-input record stamped beside the `.node` file is restored with it.
        outputs: ['{options.output}/../'],
        options: {
          target: `${triple}.${LINUX_GLIBC_FLOOR}`,
          manifestPath: posix.join(cargoCwd, config.manifestPath),
          package: config.cargoPackage,
          output: nodeFile(outputs.dev),
        },
        configurations: { [RELEASE_CONFIGURATION]: { release: true, output: nodeFile(outputs.release) } },
      };
      continue;
    }
    // macOS addons need Apple's SDK, which zig does not carry: the napi CLI
    // drives the host's own toolchain and writes the platform `.d.ts`. Route the
    // compile through bounded-exec so it gets measured memory/lock-group admission,
    // naming the package's own `.bin/napi` directly so PATH cannot shadow it.
    const boundedNapiCommand = repoRooted ? napiCommand : './node_modules/.bin/napi';
    const platformBuild = (profile: CargoProfile): string =>
      `${boundedNapiCommand} build${CARGO_PROFILE_FLAG[profile]} --platform --no-js --dts ${config.binaryName}.${convention.outputName}.d.ts --target ${triple} ${commonCommand} --output-dir ${runOutputDirectory}${recordInputs(triple, profile, runOutputDirectory)}`;
    targets[targetName] = {
      executor: '@smoothbricks/nx-plugin:bounded-exec',
      metadata: CARGO_PRODUCER_METADATA,
      cache: true,
      ...(buildInputsTool.length > 0 ? { dependsOn: buildInputsTool } : {}),
      inputs: recordedInputs,
      outputs: [`{projectRoot}/${OUTPUT_DIR_OPTION}/`],
      options: {
        cwd: cargoCwd,
        command: platformBuild('dev'),
        outputDir: outputs.dev,
        timeoutMs: 1_200_000,
        killAfterMs: 10_000,
      },
      configurations: {
        [RELEASE_CONFIGURATION]: { command: platformBuild('release'), outputDir: outputs.release },
      },
    };
  }

  if (!targets['napi-debug']) {
    // No declared platform target serves this host: retain the direct builds for both checkout consumers.
    targets['napi-debug'] = {
      executor: 'nx:run-commands',
      metadata: CARGO_PRODUCER_METADATA,
      cache: true,
      dependsOn: ['^build'],
      inputs: cargoInputs,
      outputs: [`{projectRoot}/${debugDirectory}/`],
      options: {
        cwd: cargoCwd,
        command: `${napiCommand} build --platform --no-js --dts ${config.binaryName}.napi.d.ts ${commonCommand} --output-dir ${outputDir(debugDirectory)}`,
      },
    };
    const hostBuild = (profile: CargoProfile): string =>
      `${napiCommand} build${CARGO_PROFILE_FLAG[profile]} --platform --no-js --dts ${config.binaryName}.napi.d.ts ${commonCommand} --output-dir ${runOutputDirectory}${recordInputs(null, profile, runOutputDirectory)}`;
    const hostOutputs = nativeOutputPaths('host');
    targets['cargo-napi'] = {
      executor: 'nx:run-commands',
      metadata: CARGO_PRODUCER_METADATA,
      cache: true,
      dependsOn: ['^build', ...buildInputsTool],
      inputs: recordedInputs,
      outputs: [`{projectRoot}/${OUTPUT_DIR_OPTION}/`],
      options: {
        cwd: cargoCwd,
        command: hostBuild('dev'),
        outputDir: hostOutputs.dev,
      },
      configurations: {
        [RELEASE_CONFIGURATION]: { command: hostBuild('release'), outputDir: hostOutputs.release },
      },
    };
  }
  return targets;
}

/** A target's own options and each of its configurations' options, as one declaration or inference states them. */
function targetOptionSets(target: unknown): Record<string, unknown>[] {
  if (!isRecord(target)) return [];
  const configurations = isRecord(target.configurations) ? Object.values(target.configurations) : [];
  return [target.options, ...configurations].filter(isRecord);
}

/** The command line a bounded-exec run with `options` starts (`boundedCommand`), or null when they name no command. */
function boundedCommandLine(options: Record<string, unknown>): string | null {
  const { command, args } = options;
  if (typeof command !== 'string') return null;
  return boundedCommand({
    command,
    args:
      typeof args === 'string'
        ? args
        : Array.isArray(args)
          ? args.filter((arg): arg is string => typeof arg === 'string')
          : undefined,
  });
}

function createNapiTestTarget(projectRoot: string, hasDedicatedBunfig: boolean): TargetConfiguration {
  const configFlag = hasDedicatedBunfig ? ' --config=../bunfig.napi-test.toml' : ' --config=../bunfig.toml';
  return {
    executor: '@smoothbricks/nx-plugin:bounded-exec',
    cache: true,
    // Name only what the suite reads, not `build` with its unrelated host binaries.
    // tsc-js supplies dist/ts; napi-debug supplies the development addon.
    dependsOn: ['cargo-test', 'napi-debug', 'tsc-js', '^build'],
    options: {
      // cwd is src/, not the package root: `bun test <arg>` treats the arg as a
      // FILTER and scans the whole cwd tree for test files, and a Rust
      // package's cargo target/ directory turns that scan into tens of
      // seconds. bun only auto-loads bunfig from the cwd, so the package
      // config is passed explicitly.
      command: `bun test${configFlag} --timeout=0 native.test.ts`,
      cwd: `${projectRoot}/src`,
      // Routes the package's native loader to the napi-debug artifact under
      // .cache/native-debug instead of the packaged dist/native tree.
      env: { NAPI_DEBUG_ADDON: '1' },
      idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
      killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
    },
  };
}

async function readPackageJson(packageJsonPath: string): Promise<PackageJson> {
  const parsed: unknown = JSON.parse(await readFile(packageJsonPath, 'utf-8'));
  if (!isRecord(parsed)) {
    throw new Error(`${packageJsonPath} must contain a JSON object`);
  }
  const rawNx = isRecord(parsed.nx) ? parsed.nx : undefined;
  return {
    ...('bin' in parsed ? { bin: parsed.bin } : {}),
    ...(isRecord(parsed.dependencies) ? { dependencies: parsed.dependencies } : {}),
    ...(isRecord(parsed.devDependencies) ? { devDependencies: parsed.devDependencies } : {}),
    ...(typeof parsed.name === 'string' ? { name: parsed.name } : {}),
    ...(isRecord(parsed.napi) ? { napi: parsed.napi } : {}),
    ...(typeof parsed.private === 'boolean' ? { private: parsed.private } : {}),
    ...('scriptc' in parsed ? { scriptc: parsed.scriptc } : {}),
    ...(isRecord(parsed.scripts) ? { scripts: parsed.scripts } : {}),
    ...(rawNx
      ? {
          nx: {
            ...(typeof rawNx.name === 'string' ? { name: rawNx.name } : {}),
            ...(isRecord(rawNx.metadata) ? { metadata: rawNx.metadata } : {}),
            ...(isRecord(rawNx.targets) ? { targets: rawNx.targets } : {}),
          },
        }
      : {}),
  };
}

interface DiscoveredGoModule {
  /** Directory relative to projectRoot ('' or 'plugin'). */
  readonly goDir: '' | 'plugin';
  readonly needsTtscGoWork: boolean;
  readonly referencesNodeModulesTtsc: boolean;
  readonly hasGoTests: boolean;
  readonly usesCgo: boolean;
}

const GO_SCAN_SKIP_DIRS = new Set([
  '.cache',
  '.git',
  '.nx',
  '.ttsc',
  'dist',
  'dist-test',
  'node_modules',
  'target',
  'vendor',
]);
const TTSC_GO_MOD_HOST = ['github', 'com'].join('.');
const TTSC_GO_MOD_SPEC = [TTSC_GO_MOD_HOST, 'samchon', 'ttsc', 'packages', 'ttsc'].join('/');
const TSGO_SHIM_MOD_SPEC = [TTSC_GO_MOD_HOST, 'microsoft', 'typescript-go', 'shim', ''].join('/');

function discoverGoModule(absoluteProjectRoot: string): DiscoveredGoModule | null {
  const candidates: ('' | 'plugin')[] = ['', 'plugin'];
  const goDir = candidates.find(
    (sub) =>
      existsSync(join(absoluteProjectRoot, sub, 'go.mod')) || existsSync(join(absoluteProjectRoot, sub, 'go.work')),
  );
  if (goDir === undefined) return null;
  const absGoDir = join(absoluteProjectRoot, goDir);
  const goModPath = join(absGoDir, 'go.mod');
  const goModText = existsSync(goModPath) ? readFileSync(goModPath, 'utf8') : '';
  const gitignorePath = join(absGoDir, '.gitignore');
  const gitignoreText = existsSync(gitignorePath) ? readFileSync(gitignorePath, 'utf8') : '';
  const ignoresGoWork = /(?:^|\n)\/?go\.work(?:\s|$)/.test(gitignoreText);
  const mentionsTtscGo = goModText.includes(TTSC_GO_MOD_SPEC) || goModText.includes(TSGO_SHIM_MOD_SPEC);
  const needsTtscGoWork = mentionsTtscGo && !/^\s*replace\s+/m.test(goModText) && (goDir === 'plugin' || ignoresGoWork);
  const goWorkPath = join(absGoDir, 'go.work');
  const trackedGoWorkText = !needsTtscGoWork && existsSync(goWorkPath) ? readFileSync(goWorkPath, 'utf8') : '';
  const referencesNodeModulesTtsc =
    needsTtscGoWork || mentionsTtscGo || trackedGoWorkText.includes('node_modules/ttsc');

  let hasGoTests = false;
  let usesCgo = false;
  const walkGo = (dir: string): void => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      if (entry.isDirectory()) {
        if (GO_SCAN_SKIP_DIRS.has(entry.name)) continue;
        walkGo(join(dir, entry.name));
      } else if (entry.isFile() && entry.name.endsWith('.go')) {
        if (entry.name.endsWith('_test.go')) hasGoTests = true;
        if (!usesCgo) {
          const src = readFileSync(join(dir, entry.name), 'utf8');
          if (/^\s*import\s+"C"/m.test(src) || /import\s*\([^)]*"C"/s.test(src)) {
            usesCgo = true;
          }
        }
      }
    }
  };
  walkGo(absGoDir);
  return { goDir, needsTtscGoWork, referencesNodeModulesTtsc, hasGoTests, usesCgo };
}

const TTSC_PRELOAD_SPEC_PATTERN =
  /(?:validation\/bun\/preload|lmao\/bun\/preload|cli\/bun\/preload|\/bun\/preload\.ts|@ttsc\/unplugin)/;
const TTSC_HOST_TSCONFIG_SKIP_DIRS = new Set([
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
const TTSC_HOST_TSCONFIG_NAMES = new Set(['tsconfig.test.json', 'tsconfig.lib.json', 'tsconfig.json']);

function bunTestCommandLoadsTtscPreload(command: string, workspaceRoot: string, effectiveCwd: string): boolean {
  if (!/\bbun\s+test(?=\s|$)/.test(command)) return false;
  if (
    /--preload(?:=|\s+)\S*(?:validation\/bun\/preload|lmao\/bun\/preload|cli\/bun\/preload|\/bun\/preload\.ts|@ttsc\/unplugin)/.test(
      command,
    )
  ) {
    return true;
  }
  const configMatch = /(?:^|\s)--config(?:=|\s+)([^\s'"]+|'[^']+'|"[^"]+")/.exec(command);
  const rawConfig = configMatch?.[1]?.replace(/^['"]|['"]$/g, '');
  if (rawConfig === '/dev/null') return false;
  const bunfigPath =
    rawConfig !== undefined
      ? resolve(workspaceRoot, effectiveCwd, rawConfig)
      : join(workspaceRoot, effectiveCwd, 'bunfig.toml');
  if (!existsSync(bunfigPath)) return false;
  const activeLines = readFileSync(bunfigPath, 'utf8')
    .split('\n')
    .filter((line) => !line.trimStart().startsWith('#'))
    .join('\n');
  return TTSC_PRELOAD_SPEC_PATTERN.test(activeLines);
}

function collectPackageHostTsconfigPaths(absoluteProjectRoot: string): string[] {
  const found: string[] = [];
  const visit = (dir: string): void => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      if (entry.isDirectory()) {
        if (TTSC_HOST_TSCONFIG_SKIP_DIRS.has(entry.name)) continue;
        if (dir !== absoluteProjectRoot && existsSync(join(dir, entry.name, 'package.json'))) continue;
        visit(join(dir, entry.name));
      } else if (entry.isFile() && TTSC_HOST_TSCONFIG_NAMES.has(entry.name)) {
        found.push(join(dir, entry.name));
      }
    }
  };
  visit(absoluteProjectRoot);
  return found.sort();
}

type PackageExportsValue =
  string | null | readonly PackageExportsValue[] | { readonly [key: string]: PackageExportsValue | undefined };

interface LiveSourcePackageManifest {
  readonly dependencies?: Readonly<Record<string, string>>;
  readonly exports?: PackageExportsValue;
}

interface DeclaredTargetSummary {
  readonly executor?: string;
  readonly dependsOn?: readonly (
    string | { readonly target: string; readonly projects?: string | readonly string[] }
  )[];
}

interface TargetOptionObject {
  readonly command?: string;
  readonly args?: string | readonly string[];
  readonly cwd?: string;
}

interface TargetWithOptions {
  readonly options?: TargetOptionObject;
  readonly configurations?: Readonly<Record<string, TargetOptionObject>>;
}

const isLiveSourcePackageManifest = typia.createIs<LiveSourcePackageManifest>();
const isDeclaredTargetSummary = typia.createIs<DeclaredTargetSummary>();
const isStringEnvMap = typia.createIs<Record<string, string>>();
const isTargetOptionObject = typia.createIs<TargetOptionObject>();
const isTargetWithOptions = typia.createIs<TargetWithOptions>();

function packageExportsLiveTypeScript(exportsField: PackageExportsValue | undefined): boolean {
  if (exportsField === undefined || exportsField === null) return false;
  if (typeof exportsField === 'string') {
    return /\.(?:[mc]?ts|tsx)$/.test(exportsField) && !/\.d\.[mc]?ts$/.test(exportsField);
  }
  if (Array.isArray(exportsField)) {
    return exportsField.some((entry) => packageExportsLiveTypeScript(entry));
  }
  for (const [key, value] of Object.entries(exportsField)) {
    if (key === 'types') continue;
    if (packageExportsLiveTypeScript(value)) return true;
  }
  return false;
}

function inferTestWatchCommand(packageJson: PackageJson): string | null {
  const scriptCommand = packageJson.scripts?.test;
  if (typeof scriptCommand === 'string') {
    const watchCommand = watchCommandFromTestCommand(scriptCommand);
    if (watchCommand) {
      return watchCommand;
    }
  }

  const target = packageJson.nx?.targets?.test;
  if (!isRecord(target)) {
    return null;
  }

  const options = target.options;
  if (!isRecord(options) || typeof options.command !== 'string') {
    return null;
  }

  return watchCommandFromTestCommand(options.command);
}

function watchCommandFromTestCommand(command: string): string | null {
  const parsed = parseEnvPrefixedCommand(command);
  const trimmed = parsed.command.trim();

  if (/^bun\s+test(?:\s|$)/.test(trimmed)) {
    const suffix = trimmed.slice(trimmed.indexOf('test') + 'test'.length).trim();
    return `${parsed.envPrefix}bun test --watch${suffix ? ` ${suffix}` : ''}`;
  }

  if (/^vitest(?:\s+run|\s+--run)?(?:\s|$)/.test(trimmed)) {
    const suffix = trimmed.replace(/^vitest(?:\s+run|\s+--run)?/, '').trim();
    return `${parsed.envPrefix}vitest${suffix ? ` ${suffix}` : ''}`;
  }

  return null;
}

function parseEnvPrefixedCommand(command: string): { command: string; envPrefix: string } {
  const match = /^(?:\s*[A-Za-z_][A-Za-z0-9_]*=(?:"[^"]*"|'[^']*'|\S+)\s+)+/.exec(command);
  if (!match?.[0]) {
    return { command, envPrefix: '' };
  }
  return { command: command.slice(match[0].length), envPrefix: match[0] };
}

/**
 * Whether a target the project declares replaces the command inferred for it, as Nx merges the two: Nx keeps the
 * inferred command under a declaration that names the same executor and no command (one that only adds `dependsOn`
 * or `inputs`), and replaces it under any other executor, a top-level `command` (its run-commands shorthand), or
 * `options.command`/`options.commands`. `configOption` names an option that points the inferred executor at another
 * tsconfig, which replaces the program it checks just as well.
 */
function replacesInferredCommand(
  declared: unknown,
  inferredExecutor: string | undefined,
  configOption?: string,
): boolean {
  if (!isRecord(declared)) return false;
  if (declared.executor !== undefined && declared.executor !== inferredExecutor) return true;
  if (declared.command !== undefined) return true;
  const options = declared.options;
  return (
    isRecord(options) &&
    (options.command !== undefined ||
      options.commands !== undefined ||
      (configOption !== undefined && options[configOption] !== undefined))
  );
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object';
}

function declaresPackageLocalBuildOutput(packageJson: PackageJson): boolean {
  const targets = packageJson.nx?.targets;
  return isRecord(targets) && Object.keys(targets).some(isBuildOutputTargetName);
}

interface CargoTargetRef {
  projectName: string;
  targetName: string;
}

interface CargoPackagePlan {
  package: AttributedCargoWorkspacePackage;
  pieces: CargoTestPiece[];
}

interface CargoWorkspace {
  packages: CargoPackagePlan[];
  rootProjectName: string;
  projectRoot: string;
  /** The repository's serial test groups, each with one runner beside the test build (see `serialTestGroups`). */
  serialGroups: SerialTestGroup[];
  /** One derivation memo for the whole graph computation (see cargoPackageTestInputs). */
  inputsCache: CargoInputsCache;
  /** The content-keyed Cargo resolve, checked before publishing any project's closure. */
  closureSource: CargoClosureSource;
  generatedInputs: ReturnType<typeof readCargoTestGeneratedInputs>;
}

type CargoTargetDependency = NonNullable<TargetConfiguration['dependsOn']>[number];

function cargoTargetDependency(currentProjectName: string, target: CargoTargetRef): CargoTargetDependency {
  return target.projectName === currentProjectName
    ? target.targetName
    : { projects: [target.projectName], target: target.targetName };
}

async function resolveCargoWorkspaces(
  packageJsonPaths: readonly string[],
  workspaceRoot: string,
  hostPlatform: NapiPlatform | null,
  generatedBy: string | undefined,
): Promise<CargoWorkspace[]> {
  const projects: Array<{ name: string; root: string }> = [];
  for (const packageJsonPath of packageJsonPaths) {
    if (isManagedPackageJsonSource(packageJsonPath) || isBuildOutputPackageJson(packageJsonPath)) {
      continue;
    }
    try {
      const packageJson = await readPackageJson(join(workspaceRoot, packageJsonPath));
      const name = packageJson.nx?.name ?? packageJson.name;
      if (typeof name === 'string' && name.length > 0) {
        projects.push({ name, root: dirname(packageJsonPath) });
      }
    } catch {
      // createProjectTargets records the path-specific parse failure below.
    }
  }
  const found: Omit<CargoWorkspace, 'closureSource' | 'generatedInputs'>[] = [];
  for (const rootProject of projects) {
    const absoluteRoot = join(workspaceRoot, rootProject.root);
    const manifest = join(absoluteRoot, 'Cargo.toml');
    if (!existsSync(manifest) || !CARGO_WORKSPACE_PATTERN.test(await readFile(manifest, 'utf-8'))) {
      continue;
    }
    const attributed = attributeCargoWorkspacePackages(
      listCargoWorkspacePackages(absoluteRoot).map((pkg) => ({
        ...pkg,
        dir: posix.join(rootProject.root, pkg.dir),
      })),
      projects,
    ).map((pkg) => ({ ...pkg, dir: posix.relative(rootProject.root, pkg.dir) || '.' }));
    const packages: CargoPackagePlan[] = [];
    const exceptional = exceptionalTestFilter(PLUGIN_NEXTEST_CONFIG);
    // A serial group runs only where its declared cfg holds, macOS. Elsewhere it is not inferred and
    // no piece excludes its tests: nextest does not apply the group there, so the pieces select them.
    const serialGroups =
      hostPlatform?.targetFamily === 'macos'
        ? serialTestGroups(join(workspaceRoot, rootProject.root, NEXTEST_REPO_CONFIG_PATH))
        : [];
    // A serial group's tests belong to that group's one runner, so every per-crate
    // piece excludes them: each test is selected by exactly one target.
    const serialFilters = serialGroups.map((group) => group.filter);
    const timings = readNextestTimings(join(absoluteRoot, NEXTEST_TIMINGS_PATH));
    for (const crate of Object.keys(timings)) {
      if (!attributed.some((pkg) => pkg.name === crate && pkg.testShards > 1)) {
        throw new Error(
          `${posix.join(rootProject.root, NEXTEST_TIMINGS_PATH)} times ${crate}, which is no member of this Cargo ` +
            'workspace that declares smoothbricks.test.shards above 1',
        );
      }
    }
    for (const pkg of attributed) {
      const pieces = cargoTestPieces(pkg.name, pkg.testShards, exceptional, serialFilters, timings[pkg.name] ?? {}).map(
        renderCargoTestPiece,
      );
      packages.push({ package: pkg, pieces });
    }
    found.push({
      packages,
      rootProjectName: rootProject.name,
      projectRoot: rootProject.root,
      inputsCache: createCargoInputsCache(),
      serialGroups,
    });
  }
  if (found.length === 0) return [];
  // Started only once every workspace listed cleanly, so a listing that throws
  // leaves no Cargo process behind.
  const indexedSources = indexedCargoSources(workspaceRoot);
  const generatedInputs = readCargoTestGeneratedInputs(
    workspaceRoot,
    generatedBy,
    new Map(projects.map(({ name, root }) => [name, root])),
  );
  return Promise.all(
    found.map(async (workspace) => ({
      ...workspace,
      generatedInputs,
      closureSource: await resolveCargoClosureSource(
        posix.join(workspace.projectRoot, 'Cargo.toml'),
        workspaceRoot,
        indexedSources,
        workspace.inputsCache.compiledInFiles,
      ),
    })),
  );
}

/**
 * One bounded target per crate; a crate that declares `smoothbricks.test.shards`
 * gets that many ordinary and exceptional shards, so a class of tests with its
 * own time bound never delays an ordinary shard.
 *
 * Each miss builds only the owning crate's test targets. Cargo's shared target directory and mbx share
 * units across pieces; the fixture writes reuse-build metadata only for its own invocation.
 *
 * nextest.toml singles some tests out with an override: a raised `slow-timeout`
 * marks a test whose cost is not the suite's. Those are lifted OUT of the hash
 * into their own hash-partitioned targets and the ordinary shards run the exact
 * complement, so which tests a shard holds stops depending on how the hash
 * happened to fall.
 *
 * The two filtersets are exact complements, so their union is the crate whatever
 * either one matches. Every piece uses `--no-fail-fast`, so one failing test does not stop the rest of its
 * piece, and `--no-tests=pass`: a valid workspace member may expose no nextest tests, a small suite can
 * leave a declared hash shard empty, and platform-specific exceptions may not exist on this host.
 * Manifest discovery proves the package exists and generates the selector from
 * its Cargo name, so accepting an empty run cannot hide a misspelled package.
 *
 * The trade is explicit: a generated target cannot distinguish an intentionally
 * test-less crate from one whose entire suite stopped matching, so both pass.
 * Detecting that regression requires a separate coverage policy rather than
 * making valid empty crates and shards fail execution.
 *
 * The run phase uses the binaries in place and performs no Cargo build.
 */
async function addCargoTestTargets(
  targets: Record<string, TargetConfiguration>,
  projectRoot: string,
  workspaceRoot: string,
  workspace: CargoWorkspace,
): Promise<string[]> {
  const targetNames: string[] = [];
  for (const plan of workspace.packages) {
    if (plan.package.projectRoot !== projectRoot) {
      continue;
    }
    const reads = await cargoTestRunnerInputs(workspaceRoot, workspace, [plan.package.dir]);
    for (const piece of plan.pieces) {
      targetNames.push(piece.targetName);
      targets[piece.targetName] = cargoTestRunnerTarget(workspace, plan.package.name, reads, piece);
    }
  }
  return targetNames;
}

/**
 * The member directories a serial group's runner hashes: the packages its filter is scoped to,
 * or every member when it is not. A scope naming a package that is not a member is a config
 * error, refused rather than hashed as nothing.
 */
function serialGroupMembers(workspace: CargoWorkspace, group: SerialTestGroup): AttributedCargoWorkspacePackage[] {
  if (group.scope.kind === 'workspace') {
    return workspace.packages.map((plan) => plan.package);
  }
  return group.scope.packages.map((name) => {
    const member = workspace.packages.find((plan) => plan.package.name === name);
    if (member === undefined) {
      throw new Error(
        `test-group "${group.group}" selects package(${name}), which is not a member of the Cargo workspace at ` +
          `${workspace.projectRoot || '.'}`,
      );
    }
    return member.package;
  });
}

/**
 * The inputs of the runners that select crates from one cargo workspace: the
 * sources of the crates they select, the manifest of every package the workspace
 * builds, and the repository's nextest config.
 *
 * Workspace-anchored for the reason `cargoPackageTestInputs` gives: a
 * `{projectRoot}` glob hashes only files this project owns, and sibling manifests
 * belong to whichever nested project holds them. A workspace nextest build unifies
 * features across every package it compiles, so a sibling manifest can change a
 * crate's tests without being a path dependency: a member's, and a path package's
 * that reaches the build only as another crate's dev-dependency. Track those
 * manifests, not unrelated sibling sources.
 *
 * The repository's own nextest config layers OVER the plugin's tool config, so it
 * decides timeouts, groups and setup scripts: a cached verdict that ignored it
 * would survive the change that invalidates it.
 */
interface CargoTestReads {
  inputs: NonNullable<TargetConfiguration['inputs']>;
  dependsOn?: TargetConfiguration['dependsOn'];
}
async function cargoTestRunnerInputs(
  workspaceRoot: string,
  workspace: CargoWorkspace,
  memberDirs: readonly string[],
): Promise<CargoTestReads> {
  const inputRoot = posix.join('{workspaceRoot}', workspace.projectRoot);
  const sources = await Promise.all(
    memberDirs.map((memberDir) =>
      cargoPackageTestInputs({
        workspaceRoot,
        absoluteProjectRoot: join(workspaceRoot, workspace.projectRoot),
        memberDir,
        cache: workspace.inputsCache,
        cargo: workspace.closureSource.cargo,
        sources: workspace.closureSource.sources,
      }),
    ),
  );
  // With workspace feature unification a sibling manifest can change this selection's features. Keep those
  // manifests in the key, not unrelated sibling sources.
  const manifests: string[] = [];
  const external = new Map<string, string>();
  for (const pkg of workspace.closureSource.cargo.local) {
    const manifest = relative(workspace.closureSource.root, pkg.manifest);
    if (manifest === '..' || manifest.startsWith(`..${sep}`) || isAbsolute(manifest)) {
      external.set(pkg.name, pkg.directory);
    } else {
      manifests.push(posix.join('{workspaceRoot}', manifest.split(sep).join('/')));
    }
  }
  if (external.size > 0) {
    requireExternalRustCratesInput(workspaceRoot, posix.join(workspace.projectRoot, 'Cargo.toml'), external);
  }
  const sourcesRead = sources.flat();
  const generated = workspace.generatedInputs.forLeaf(sourcesRead, workspace.projectRoot);
  const inputs: CargoTestReads['inputs'] = [
    ...new Set([
      ...sourcesRead,
      ...manifests,
      ...(external.size > 0 ? [EXTERNAL_RUST_CRATES_INPUT] : []),
      posix.join(inputRoot, NEXTEST_REPO_CONFIG_PATH),
    ]),
    ...cargoProducerOutputInputs(sourcesRead, workspace.projectRoot),
    ...generated.inputs,
    fileHashInput(PLUGIN_NEXTEST_CONFIG_PATH),
    // The Cargo.lock entries each selected crate's closure reaches.
    {
      externalDependencies: [
        ...new Set(memberDirs.map((memberDir) => cargoLockNodeName(posix.join(workspace.projectRoot, memberDir)))),
      ],
    },
  ];
  return { inputs, ...(generated.dependsOn.length === 0 ? {} : { dependsOn: generated.dependsOn }) };
}

/** An inferred piece borrows the same native test recipe as an explicitly selected suite. */
function cargoTestRunnerTarget(
  workspace: CargoWorkspace,
  packageName: string,
  reads: CargoTestReads,
  { selector, partition }: CargoTestPiece,
): TargetConfiguration {
  return {
    executor: '@smoothbricks/nx-plugin:bounded-exec',
    metadata: CARGO_PRODUCER_METADATA,
    cache: true,
    ...reads,
    options: {
      cwd: workspace.projectRoot,
      nativeTest: {
        cargoArgs: ['-p', packageName],
        selectionArgs: ['-E', selector, ...(partition === undefined ? [] : ['--partition', partition])],
        runArgs: ['--no-fail-fast', '--no-tests=pass'],
      },
    },
  };
}

/** An explicitly configured serial filter must select at least one test and runs on one CPU token. */
function cargoTestGroupTarget(
  workspace: CargoWorkspace,
  reads: CargoTestReads,
  group: SerialTestGroup,
  members: readonly AttributedCargoWorkspacePackage[],
): TargetConfiguration {
  return {
    executor: '@smoothbricks/nx-plugin:bounded-exec',
    metadata: CARGO_PRODUCER_METADATA,
    cache: true,
    ...reads,
    inputs: [...reads.inputs, fileHashInput(PLUGIN_NEXTEST_CODE_BOUND)],
    options: {
      cwd: workspace.projectRoot,
      nativeTest: {
        cargoArgs: group.scope.kind === 'workspace' ? ['--workspace'] : members.flatMap(({ name }) => ['-p', name]),
        selectionArgs: ['-E', group.filter],
        runArgs: ['--no-fail-fast'],
      },
      parallelism: 1,
    },
  };
}
