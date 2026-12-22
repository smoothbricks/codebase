import { existsSync, realpathSync } from 'node:fs';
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
  type ProjectGraph,
  type ProjectGraphExternalNode,
  readJsonFile,
  type TargetConfiguration,
} from 'nx/src/devkit-exports.js';
import { AggregateCreateNodesError } from 'nx/src/project-graph/error-types.js';
import { resolveNxTokensInOptions } from 'nx/src/project-graph/utils/project-configuration/target-merging.js';
import { parse as parseToml } from 'smol-toml';
import typia from 'typia';
import {
  applyWorkspaceArtifactInference,
  applyWorkspaceArtifactInferenceAsync,
  type ArtifactInferenceBackend,
  type ArtifactMemoCache,
  type ArtifactOutputMatcher,
  DEFAULT_JS_ARTIFACT_INFERENCE_BACKEND,
  getArtifactInferenceBackend,
  type OutputProducerEntry,
  type ProducerOutputTarget,
  registerArtifactInferenceBackend,
  resetArtifactInferenceBackend,
} from './artifact-inference.js';
export {
  type ArtifactInferenceBackend,
  type ArtifactMemoCache,
  type ArtifactOutputMatcher,
  applyWorkspaceArtifactInference,
  applyWorkspaceArtifactInferenceAsync,
  DEFAULT_JS_ARTIFACT_INFERENCE_BACKEND,
  getArtifactInferenceBackend,
  type OutputProducerEntry,
  type ProducerOutputTarget,
  registerArtifactInferenceBackend,
  resetArtifactInferenceBackend,
};
import { refuseOverlappingOutputs } from './build-state-output-policy.js';
import { builtOutputLockfileDependencies, builtOutputLockfileNodes } from './built-output-packages.js';
import {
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
  cargoClosureInputs,
  type CargoClosureSource,
  cargoCrateClosureInputs,
  cargoLockNode,
  cargoLockNodeName,
  indexedCargoSources,
  parseCargoCrateClosures,
  resolveCargoClosureSource,
} from './cargo-closure-input.js';
import { postTasksExecution as postCargoRetention } from './cargo-retention-hook.js';
import { persistIncludeScans } from './cargo-source-hash.js';
import { readCargoTestGeneratedInputs } from './cargo-test-generated-inputs.js';
import {
  attributeCargoWorkspacePackages,
  type AttributedCargoWorkspacePackage,
  cargoCrateArchiveSlices,
  type CargoInputsCache,
  cargoPackagesTestInputs,
  cargoProducerOutputInputs,
  createCargoInputsCache,
  exceptionalTestFilter,
  listCargoCrossTestTargets,
  listCargoWorkspacePackages,
  nextestToolConfigArg,
  requireExternalRustCratesInput,
  type SerialTestGroup,
  serialTestGroups,
} from './cargo-workspace.js';
import { compileEnvironment } from './compile-environment.js';
import { goCrossTestTripleFromBuildTarget } from './cross-check-policy.js';
import { type DependencyManifest, directDependencyManifests } from './dependency-manifests.js';
import { eslintConfigClosure } from './eslint-config-closure.js';
import {
  createEslintSourcesCache,
  ESLINT_SOURCES_GLOB,
  eslintSources,
  type EslintSourcesCache,
} from './eslint-sources.js';
import { closeRunReservations, serveRunReservations } from './executors/bounded-exec/mbx-reservations.js';
import { closeRunCpuPool, serveRunCpuPool } from './executors/bounded-exec/run-cpu-pool.js';
import { devenvLockHasInput } from './executors/devenv-tool/executor.js';
import { ffiPathProblem } from './executors/scriptc-native/ffi-paths.js';
import {
  cargoCommandNpmPackages,
  createCargoCrossTestTargets,
  detectTtscPreloadedTestTargets,
  discoverAuxiliaryTsconfigsFromFs,
  discoverGoModuleFromFs,
  finalizeProjectInference,
  inferAuxiliaryTsconfigArtifactRoles,
  inferAuxiliaryTypescriptTargets,
  inferCargoWorkspaceTargets,
  inferGoTargets,
  inferLintTarget,
  inferStscLeafTargets,
  inferTestNamespaceDefaults,
  inferTtscPluginHostsTarget,
  inferTypescriptTargets,
  isBuildOutputPackageJson,
  isManagedPackageJsonSource,
  isOutsideProjectRoot,
  planProjectLintCommands,
  replacesDeclaredTargetCommand,
  resolveHostPlatform,
  sameHostPlatform,
  scriptcTargetName,
  type StscLeafTargetSpec,
  type StscMetadataConfig,
  typecheckCommand,
  typedConfigDirectories,
  validateInferredNativeTestOverride,
  watchCommandFromTestCommand,
} from './inference.js';
import { extractOxlintJsonJsPlugins } from './managed-files/oxlint-config.js';
import { hashVersionlessCrateManifests } from './manifest-hash.js';
import {
  BOUNDED_EXEC_EXECUTOR,
  BOUNDED_TEST_IDLE_TIMEOUT_MS,
  BOUNDED_TEST_KILL_AFTER_MS,
  type CanonicalIsaClass,
  CARGO_INPUTS,
  CARGO_OUTPUT_INPUTS,
  CARGO_PRODUCER_METADATA,
  CARGO_PROFILE_FLAG,
  CARGO_PROFILE_OUTPUT_DIR,
  CARGO_TOOLCHAIN_PIN_INPUTS,
  CARGO_WORKSPACE_PATTERN,
  cargoFetchedInput,
  cargoFrozen,
  type CargoPackageReadPlan,
  type CargoProfile,
  type CargoSerialGroupReadPlan,
  type CargoTestReadSpec,
  cargoToolchainInputs,
  type CargoWorkspaceReadPlan,
  type DeclaredNativeTestOptions,
  type DeclaredTargetFacts,
  type DeclaredTargetOptionFacts,
  DEPLOY_BUILD_TARGET,
  DEPLOY_TARGET,
  detectHostCanonicalPlatform,
  ESLINT_CONFIG_FILES,
  ESLINT_TYPED_CONFIG_FILES,
  EXECUTABLE_PLATFORM_DIRECTORY,
  EXTERNAL_RUST_CRATES_INPUT,
  fileHashInput,
  hostPlatformInput,
  type InferredTargetConfig,
  isBuildOutputTargetName,
  type LintSubConfigFacts,
  LINUX_GLIBC_FLOOR,
  LOCAL_TYPED_LINTER_ENTRY,
  NAPI_TARGET_CONVENTIONS,
  type NapiPlatform,
  type NativeTestOptions,
  NEXTEST_REPO_CONFIG_PATH,
  OXLINT_CONFIG_FILES,
  type PlannedLintCommands,
  platformBinDirectory,
  PLUGIN_NEXTEST_CONFIG_PATH,
  PLUGIN_PACKAGE,
  RELEASE_CONFIGURATION,
  RELEASE_REWRITTEN_WORKSPACE_INPUTS,
  resolvePackagePlatforms,
  ROOT_LOCKFILE_EXCLUSIONS,
  runtimeInput,
  SCRIPTC_PLATFORMS,
  type ScriptcNativeFfi,
  scriptcVersionInput,
  shellWord,
  type TargetOptionsSpec,
  type TaskDependencySpec,
  type TaskInputSpec,
  TIDY_CONFIG_FILES,
  type TidyLintMode,
  TYPECHECK_COMPILER_INPUT,
  type TypecheckCommandPlan,
  TYPESCRIPT_EMIT_EXECUTOR,
  TYPESCRIPT_PATCH_INPUTS,
  VERSIONLESS_CRATE_DIGEST_PREFIX,
  VERSIONLESS_CRATE_EXCLUSION,
  VERSIONLESS_DEFAULT_INPUT,
  VERSIONLESS_PACKAGE_INPUTS,
  VERSIONLESS_PRODUCTION_INPUT,
  WORKSPACE_TSCONFIG_BASE_INPUT,
  WRANGLER_CONFIG_FILES,
  WRANGLER_DEPLOY_EXECUTOR,
  WRANGLER_DEPLOY_INPUTS,
} from './model.js';
import {
  type CargoTestPiece,
  cargoTestPieces,
  NEXTEST_TIMINGS_PATH,
  readNextestTimings,
  renderCargoTestPiece,
} from './nextest-timings.js';
import { archiveRunnerPlatform, parseTargetPlatform, platformBase } from './platform-targets.js';
import {
  postTasksExecution as postProducerReceipts,
  preTasksExecution as preProducerReceipts,
  type ProducerReceiptsOptions,
} from './producer-receipts.js';
import { refuseBuildTestDependencies } from './task-graph-policy.js';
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
import { nativeToolCommand, nativeToolDependsOn, type NativeTools, resolveNativeTools } from './tool-bins.js';
import { createNodeWorkspaceFs, discoverTtscHostPlanNode } from './ttsc-host-node.js';
import { typecheckRoute } from './typecheck-route.js';
import { globIndexedFiles, indexedFileData } from './workspace-index.js';

export { prepareTaskOutputs } from './executors/output-prep.js';
export {
  cargoCommandNpmPackages,
  DEPLOY_BUILD_TARGET,
  DEPLOY_TARGET,
  discoverAuxiliaryTsconfigsFromFs,
  inferAuxiliaryTsconfigArtifactRoles,
  inferAuxiliaryTypescriptTargets,
  inferStscLeafTargets,
};

type RawRunCommandEntry = string | { readonly command: string };

interface RawDepEdgeShape {
  readonly target: string;
  readonly projects?: string | readonly string[];
}

interface RawExecutorHolder {
  readonly executor: string;
}

interface RawCommandHolder {
  readonly command: string;
}

interface RawDependsOnHolder {
  readonly dependsOn: readonly (string | RawDepEdgeShape)[];
}

interface RawInputsHolder {
  readonly inputs: readonly TaskInputSpec[];
}

interface RawOptionCommandHolder {
  readonly command: string;
}

interface RawOptionCommandsHolder {
  readonly commands: readonly RawRunCommandEntry[];
}

interface RawOptionArgsHolder {
  readonly args: string | readonly string[];
}

interface RawOptionCwdHolder {
  readonly cwd: string;
}

interface RawOptionTsConfigHolder {
  readonly tsConfig: string;
}

interface RawOptionEnvHolder {
  readonly env: Readonly<Record<string, string>>;
}

interface RawOptionNapiDebugHolder {
  readonly env: { readonly NAPI_DEBUG_ADDON: '1' };
}

interface RawOptionNativeTestHolder {
  readonly nativeTest: NativeTestOptions;
}

interface RawOptionIdleTimeoutHolder {
  readonly idleTimeoutMs: number;
}

interface RawOptionTimeoutHolder {
  readonly timeoutMs: number;
}

interface RawOptionCpuActiveTimeoutHolder {
  readonly cpuActiveTimeoutMs: number;
}

interface RawOptionKillAfterHolder {
  readonly killAfterMs: number;
}

interface RawOptionParallelismHolder {
  readonly parallelism: number;
}

interface RawOptionExclusiveHolder {
  readonly exclusive: boolean;
}

interface RawOptionForwardAllArgsHolder {
  readonly forwardAllArgs: boolean;
}

interface RawOptionTemplateClonesHolder {
  readonly templateClones: boolean;
}

type JsonPrimitive = string | number | boolean | null;
type JsonValue = JsonPrimitive | readonly JsonValue[] | JsonObject;
interface JsonObject {
  readonly [key: string]: JsonValue | undefined;
}

interface RawTargetOptionsField {
  readonly options: JsonObject;
}

interface RawTargetConfigurationsField {
  readonly configurations: Readonly<Record<string, JsonValue | undefined>>;
}

const isJsonObject = typia.createIs<JsonObject>();
const isPlatforms = typia.createIs<string[]>();
const isRawExecutorHolder = typia.createIs<RawExecutorHolder>();
const isRawCommandHolder = typia.createIs<RawCommandHolder>();
const isRawDependsOnHolder = typia.createIs<RawDependsOnHolder>();
const isRawInputsHolder = typia.createIs<RawInputsHolder>();
const isRawTargetOptionsField = typia.createIs<RawTargetOptionsField>();
const isRawTargetConfigurationsField = typia.createIs<RawTargetConfigurationsField>();
const isRawOptionCommandHolder = typia.createIs<RawOptionCommandHolder>();
const isStscMetadataConfig = typia.createIs<StscMetadataConfig>();
const isStscLeafTargetMap = typia.createIs<Readonly<Record<string, StscLeafTargetSpec>>>();
const isRawOptionCommandsHolder = typia.createIs<RawOptionCommandsHolder>();
const isRawOptionArgsHolder = typia.createIs<RawOptionArgsHolder>();
const isRawOptionCwdHolder = typia.createIs<RawOptionCwdHolder>();
const isRawOptionTsConfigHolder = typia.createIs<RawOptionTsConfigHolder>();
const isRawOptionEnvHolder = typia.createIs<RawOptionEnvHolder>();
const isRawOptionNapiDebugHolder = typia.createIs<RawOptionNapiDebugHolder>();
const isRawOptionNativeTestHolder = typia.createIs<RawOptionNativeTestHolder>();
const isRawOptionIdleTimeoutHolder = typia.createIs<RawOptionIdleTimeoutHolder>();
const isRawOptionTimeoutHolder = typia.createIs<RawOptionTimeoutHolder>();
const isRawOptionCpuActiveTimeoutHolder = typia.createIs<RawOptionCpuActiveTimeoutHolder>();
const isRawOptionKillAfterHolder = typia.createIs<RawOptionKillAfterHolder>();
const isRawOptionParallelismHolder = typia.createIs<RawOptionParallelismHolder>();
const isRawOptionExclusiveHolder = typia.createIs<RawOptionExclusiveHolder>();
const isRawOptionForwardAllArgsHolder = typia.createIs<RawOptionForwardAllArgsHolder>();
const isRawOptionTemplateClonesHolder = typia.createIs<RawOptionTemplateClonesHolder>();

function normalizeRawCommands(commands: readonly RawRunCommandEntry[]): string[] {
  return commands.map((entry) => (typeof entry === 'string' ? entry : entry.command));
}

function extractDeclaredOptionFacts(rawOpt: JsonObject): DeclaredTargetOptionFacts {
  const command = isRawOptionCommandHolder(rawOpt) ? rawOpt.command : undefined;
  const commands = isRawOptionCommandsHolder(rawOpt) ? normalizeRawCommands(rawOpt.commands) : undefined;
  const args = isRawOptionArgsHolder(rawOpt)
    ? typeof rawOpt.args === 'string'
      ? rawOpt.args
      : [...rawOpt.args]
    : undefined;
  const cwd = isRawOptionCwdHolder(rawOpt) ? rawOpt.cwd : undefined;
  const malformedCwd = 'cwd' in rawOpt && rawOpt.cwd !== undefined && cwd === undefined;
  const tsConfig = isRawOptionTsConfigHolder(rawOpt) ? rawOpt.tsConfig : undefined;
  const env = isRawOptionEnvHolder(rawOpt) ? { ...rawOpt.env } : undefined;
  const hasNativeTest = isRawOptionNativeTestHolder(rawOpt);
  const nativeTest = hasNativeTest ? rawOpt.nativeTest : undefined;
  const malformedNativeTest = 'nativeTest' in rawOpt && rawOpt.nativeTest !== undefined && !hasNativeTest;
  const hasIdleTimeout = isRawOptionIdleTimeoutHolder(rawOpt);
  const hasNapiDebugEnv = isRawOptionNapiDebugHolder(rawOpt);
  return {
    ...(command !== undefined ? { command } : {}),
    ...(commands !== undefined ? { commands } : {}),
    ...(args !== undefined ? { args } : {}),
    ...(cwd !== undefined ? { cwd } : {}),
    ...(malformedCwd ? { malformedCwd: true } : {}),
    ...(tsConfig !== undefined ? { tsConfig } : {}),
    ...(env !== undefined ? { env } : {}),
    ...(hasNativeTest ? { hasNativeTest: true } : {}),
    ...(nativeTest !== undefined ? { nativeTest } : {}),
    ...(malformedNativeTest ? { malformedNativeTest: true } : {}),
    ...(hasIdleTimeout ? { hasIdleTimeout: true } : {}),
    ...(hasNapiDebugEnv ? { hasNapiDebugEnv: true } : {}),
  };
}

function extractDeclaredNativeTestOptions(rawOpt: JsonObject): DeclaredNativeTestOptions | undefined {
  if (!isRawOptionNativeTestHolder(rawOpt)) return undefined;
  return {
    nativeTest: rawOpt.nativeTest,
    ...(isRawOptionCommandHolder(rawOpt) ? { command: rawOpt.command } : {}),
    ...(isRawOptionCwdHolder(rawOpt) ? { cwd: rawOpt.cwd } : {}),
    ...(isRawOptionEnvHolder(rawOpt) ? { env: { ...rawOpt.env } } : {}),
    ...(isRawOptionParallelismHolder(rawOpt) ? { parallelism: rawOpt.parallelism } : {}),
    ...(isRawOptionIdleTimeoutHolder(rawOpt) ? { idleTimeoutMs: rawOpt.idleTimeoutMs } : {}),
    ...(isRawOptionTimeoutHolder(rawOpt) ? { timeoutMs: rawOpt.timeoutMs } : {}),
    ...(isRawOptionCpuActiveTimeoutHolder(rawOpt) ? { cpuActiveTimeoutMs: rawOpt.cpuActiveTimeoutMs } : {}),
    ...(isRawOptionKillAfterHolder(rawOpt) ? { killAfterMs: rawOpt.killAfterMs } : {}),
    ...(isRawOptionExclusiveHolder(rawOpt) ? { exclusive: rawOpt.exclusive } : {}),
    ...(isRawOptionForwardAllArgsHolder(rawOpt) ? { forwardAllArgs: rawOpt.forwardAllArgs } : {}),
    ...(isRawOptionArgsHolder(rawOpt)
      ? { args: typeof rawOpt.args === 'string' ? rawOpt.args : [...rawOpt.args] }
      : {}),
    ...(isRawOptionTemplateClonesHolder(rawOpt) ? { templateClones: rawOpt.templateClones } : {}),
  };
}

function summarizeDeclaredTargets(packageJson: PackageJson): Record<string, DeclaredTargetFacts> {
  const declaredTargets = packageJson.nx?.targets;
  if (declaredTargets === undefined) return {};
  const summary: Record<string, DeclaredTargetFacts> = {};
  for (const [name, raw] of Object.entries(declaredTargets)) {
    const executor = isRawExecutorHolder(raw) ? raw.executor : undefined;
    const command = isRawCommandHolder(raw) ? raw.command : undefined;
    let dependsOn: TaskDependencySpec[] | undefined;
    if (isRawDependsOnHolder(raw)) {
      dependsOn = [];
      for (const entry of raw.dependsOn) {
        if (typeof entry === 'string') dependsOn.push(entry);
        else {
          dependsOn.push({
            target: entry.target,
            ...(entry.projects !== undefined
              ? { projects: typeof entry.projects === 'string' ? entry.projects : [...entry.projects] }
              : {}),
          });
        }
      }
    }
    const hasDeclaredInputs = isRawInputsHolder(raw);
    const inputs: TaskInputSpec[] | undefined = hasDeclaredInputs ? [...raw.inputs] : undefined;
    const rawOptions = isRawTargetOptionsField(raw) ? raw.options : undefined;
    const options = rawOptions === undefined ? undefined : extractDeclaredOptionFacts(rawOptions);
    const nativeTestOptions = rawOptions === undefined ? undefined : extractDeclaredNativeTestOptions(rawOptions);
    const configurations: Record<string, DeclaredTargetOptionFacts> = {};
    if (isRawTargetConfigurationsField(raw)) {
      for (const [cfgName, cfgRaw] of Object.entries(raw.configurations)) {
        if (isJsonObject(cfgRaw)) {
          configurations[cfgName] = extractDeclaredOptionFacts(cfgRaw);
        }
      }
    }
    const outputs: string[] = [];
    if (isJsonObject(raw) && Array.isArray(raw.outputs)) {
      for (const output of raw.outputs) if (typeof output === 'string') outputs.push(output);
    }
    const nativeTriple =
      rawOptions === undefined
        ? undefined
        : typeof rawOptions.target === 'string'
          ? rawOptions.target
          : typeof rawOptions.triple === 'string'
            ? rawOptions.triple
            : undefined;
    summary[name] = {
      ...(isJsonObject(raw) && isJsonObject(raw.metadata) && typeof raw.metadata.platform === 'string'
        ? { platform: raw.metadata.platform }
        : {}),
      ...(executor !== undefined ? { executor } : {}),
      ...(command !== undefined ? { command } : {}),
      ...(outputs.length > 0 ? { outputs } : {}),
      ...(nativeTriple !== undefined ? { nativeTriple } : {}),
      ...(dependsOn !== undefined ? { dependsOn } : {}),
      ...(inputs !== undefined ? { inputs } : {}),
      ...(hasDeclaredInputs ? { hasDeclaredInputs: true } : {}),
      ...(options !== undefined ? { options } : {}),
      ...(nativeTestOptions !== undefined ? { nativeTestOptions } : {}),
      ...(Object.keys(configurations).length > 0 ? { configurations } : {}),
    };
  }
  return summary;
}

/**
 * A project's typecheck targets. A project whose direct dependency declares a dialect typechecks through `ttsc`, whose
 * linked plugin lowers the dialect and withdraws the checker's refusals of it, and waits for the targets the declaring
 * package names to prepare the plugin binaries `ttsc` loads. Every other project runs `SMOO_TYPECHECK_TSC` directly.
 * Both routes execute the same pinned native compiler (`devenv.smoo.nix`), so both carry {@link TYPECHECK_COMPILER_INPUT}.
 */
function typecheckTargets(manifests: readonly DependencyManifest[]): TypecheckCommandPlan {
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

/** `json` inputs with `excludeFields` are Nx 23.2; an older hasher rejects the entry outright. */
const JSON_INPUT_MINIMUM_NX = [23, 2] as const;

type TypedEslintConfig = LintSubConfigFacts;
type OxlintConfig = LintSubConfigFacts;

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
): PlannedLintCommands {
  const sources =
    eslint === null
      ? { files: [], inputs: [] }
      : eslintSources(workspaceRoot, projectRoot, eslint.sources, eslint.sourcesCache);
  const hasEslintConfig = eslint?.hasEslintConfig === true;
  const nativeTypedLinter = eslint?.nativeTypedLinter ?? null;
  const tsconfigInputs =
    eslint !== null && sources.files.length > 0 && (hasEslintConfig || nativeTypedLinter !== null)
      ? lintTsconfigInputs(sources.files, projectRoot, workspaceRoot, eslint, parsedTsconfigs)
      : [];
  const typedConfig =
    eslint !== null && sources.files.length > 0 && hasEslintConfig
      ? nearestTypedConfig(workspaceRoot, projectRoot, eslint)
      : null;
  const oxlintConfig =
    eslint !== null && sources.files.length > 0 ? nearestOxlintConfig(workspaceRoot, projectRoot, eslint) : null;
  return planProjectLintCommands({
    projectRoot,
    tidyMode,
    sourceFiles: sources.files,
    sourceInputs: sources.inputs,
    hasEslintConfig,
    nativeTypedLinter,
    typedConfig,
    oxlintConfig,
    tsconfigInputs,
  });
}
// The toolchain half of a cargo task's identity lives in its own module
// because `smoo monorepo validate` reads the same entries to refuse a
// declaration that drops any of them. See cargo-toolchain-policy.ts for why it
// is the declared pin and the shell's declared programs, not the ambient environment.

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
): InferredTargetConfig {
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
      : [...CARGO_OUTPUT_INPUTS],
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

const PLUGIN_NEXTEST_CONFIG = fileURLToPath(new URL('../nextest.toml', import.meta.url));
/**
 * The nextest run-wrapper a serial group names to bound each test's code time.
 * The group's target hashes it, so changing the wrapper reruns the group.
 */
const PLUGIN_NEXTEST_CODE_BOUND = fileURLToPath(new URL('../src/nextest-code-bound.ts', import.meta.url));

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
    let workspacePlatforms: string[] = [];
    try {
      const generatedBy = isRecord(options) ? options.cargoTestGeneratedBy : undefined;
      if (generatedBy !== undefined && typeof generatedBy !== 'string') {
        throw new Error('cargoTestGeneratedBy must name an existing project:target');
      }
      workspacePlatforms = await readWorkspacePlatforms(context.workspaceRoot, options);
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
              scriptcTargetName({ architecture: hostPlatform.architecture, targetFamily: hostPlatform.targetFamily }),
            );
      lockfileNodes = builtOutputLockfileNodes(options, context);
    } catch (error) {
      throw new AggregateCreateNodesError([[null, error instanceof Error ? error : new Error(String(error))]], results);
    }
    const versionless = versionlessManifestPolicy(context);
    const tidyMode = resolveTidyLintMode(context.workspaceRoot);
    const hasBunToolchainNamedInput = context.nxJsonConfiguration.namedInputs?.bunToolchain !== undefined;
    const parsedTsconfigs = new Map<string, unknown>();
    const nativeTestExpectations = new Map<string, InferredNativeTestExpectation>();
    let rootProjectName: string | null = null;
    if (existsSync(join(context.workspaceRoot, 'package.json'))) {
      try {
        const rootPkg = await readPackageJson(join(context.workspaceRoot, 'package.json'));
        const candidateName = rootPkg.nx?.name ?? rootPkg.name;
        if (typeof candidateName === 'string' && candidateName.length > 0) rootProjectName = candidateName;
      } catch {
        // Ignore unreadable root manifest here; createProjectTargets surfaces parse errors.
      }
    }
    const devenvScriptc = detectDevenvScriptcContext(context.workspaceRoot, rootProjectName);
    const indexedAuxiliaryTsconfigs = new Map<string, string[]>();
    for (const relPath of await globIndexedFiles(context.workspaceRoot, ['**/tsconfig.*.json'])) {
      const dir = dirname(relPath);
      const list = indexedAuxiliaryTsconfigs.get(dir);
      const slash = relPath.lastIndexOf('/');
      const name = slash === -1 ? relPath : relPath.slice(slash + 1);
      if (list === undefined) {
        indexedAuxiliaryTsconfigs.set(dir, [name]);
      } else {
        list.push(name);
      }
    }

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
              nativeTestExpectations,
              workspacePlatforms,
              devenvScriptc,
              indexedAuxiliaryTsconfigs,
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
    inferredNativeTestExpectations.set(realpathSync(context.workspaceRoot), nativeTestExpectations);

    return applyWorkspaceArtifactInferenceAsync(context.workspaceRoot, results, () =>
      indexedFileData(context.workspaceRoot),
    );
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

export function createNodesV2ForPlatform(
  platform: NodeJS.Platform,
  architecture: string,
  isaClass?: CanonicalIsaClass,
): CreateNodesV2 {
  return ['**/package.json', createNodesHandler(resolveHostPlatform(platform, architecture, isaClass))];
}

function detectHostPlatformForProcess(): NapiPlatform | null {
  const detected = detectHostCanonicalPlatform();
  const isaClass = detected === null ? undefined : parseTargetPlatform(detected).isaClass;
  return resolveHostPlatform(process.platform, process.arch, isaClass);
}

export const createNodesV2: CreateNodesV2 = [
  '**/package.json',
  (...args) => createNodesHandler(detectHostPlatformForProcess())(...args),
];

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

interface InferredNativeTestExpectation {
  readonly cargoArgs: readonly string[];
  readonly cwd: string | undefined;
}

const inferredNativeTestExpectations = new Map<string, Map<string, InferredNativeTestExpectation>>();

/**
 * Post-merge guard enforcing that `project.json` or `targetDefaults` overrides on inferred
 * Cargo `bounded-exec` runners cannot silently diverge from the inferred package selection or
 * Cargo workspace `cwd`.
 */
function refuseDivergentNativeTestOverrides(graph: ProjectGraph, workspaceRoot: string): void {
  const expectations = inferredNativeTestExpectations.get(realpathSync(workspaceRoot));
  if (expectations === undefined || expectations.size === 0) return;
  for (const node of Object.values(graph.nodes)) {
    const projectRoot = node.data.root;
    const projectName = node.name;
    for (const [targetName, target] of Object.entries(node.data.targets ?? {})) {
      const expected = expectations.get(`${projectRoot}:${targetName}`);
      if (expected === undefined || target.executor !== BOUNDED_EXEC_EXECUTOR) continue;
      const resolveCwd = (rawCwd: string, name: string): string =>
        resolveNxTokensInOptions({ cwd: rawCwd }, { root: projectRoot, name: projectName }, name).cwd || '.';
      const rawOptions = isRawTargetOptionsField(target) ? target.options : undefined;
      const optionFacts = rawOptions === undefined ? undefined : extractDeclaredOptionFacts(rawOptions);
      validateInferredNativeTestOverride({
        projectRoot,
        targetName,
        location: 'options',
        inferredCargoArgs: expected.cargoArgs,
        inferredCwd: expected.cwd,
        overrideNativeTest: optionFacts?.nativeTest,
        overrideCwd: optionFacts?.cwd,
        malformedNativeTest: optionFacts?.malformedNativeTest,
        malformedCwd: optionFacts?.malformedCwd,
        resolveCwd,
      });
      if (isRawTargetConfigurationsField(target)) {
        for (const [cfgName, cfgRaw] of Object.entries(target.configurations)) {
          if (!isJsonObject(cfgRaw)) continue;
          const cfgFacts = extractDeclaredOptionFacts(cfgRaw);
          validateInferredNativeTestOverride({
            projectRoot,
            targetName,
            location: `configurations.${cfgName}`,
            inferredCargoArgs: expected.cargoArgs,
            inferredCwd: expected.cwd,
            overrideNativeTest: cfgFacts.nativeTest,
            overrideCwd: cfgFacts.cwd,
            malformedNativeTest: cfgFacts.malformedNativeTest,
            malformedCwd: cfgFacts.malformedCwd,
            resolveCwd,
          });
        }
      }
    }
  }
}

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
  refuseDivergentNativeTestOverrides(graph, context.workspaceRoot);
  return {};
};

export default { createNodesV2, createDependencies, createMetadata, postTasksExecution, preTasksExecution };

export interface PackagePlatformTestSpec {
  readonly platform?: string;
  readonly platforms?: readonly string[];
  readonly buildTarget?: string;
  readonly buildCommand?: string;
  readonly buildOutputs?: readonly string[];
  readonly command?: string;
  readonly kind?: 'rust' | 'go' | 'scriptc' | 'ts';
}

interface PackageJson {
  platforms?: string[];
  platformTests?: Record<string, PackagePlatformTestSpec>;
  smoo?: {
    platforms?: string[];
  };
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
async function readWorkspacePlatforms(workspaceRoot: string, options: unknown): Promise<string[]> {
  if (isJsonObject(options) && options.platforms !== undefined) {
    if (!isPlatforms(options.platforms)) {
      throw new Error('@smoothbricks/nx-plugin: options.platforms must be an array of concrete platform strings');
    }
    return resolvePackagePlatforms(options.platforms);
  }
  const rootPackageJsonPath = join(workspaceRoot, 'package.json');
  if (!existsSync(rootPackageJsonPath)) return [];
  const rootPkg = await readPackageJson(rootPackageJsonPath);
  const raw = rootPkg.smoo?.platforms;
  if (raw === undefined) return [];
  if (!isPlatforms(raw)) {
    throw new Error('package.json: smoo.platforms must be an array of concrete platform strings');
  }
  return resolvePackagePlatforms(raw);
}

const SCRIPTC_TRIPLE_TO_RUNTIME_TARGET: Readonly<Record<string, string>> = {
  'aarch64-macos': 'darwin-arm64',
  'x86_64-macos': 'darwin-x64',
  'aarch64-apple-darwin': 'darwin-arm64',
  'x86_64-apple-darwin': 'darwin-x64',
  'aarch64-linux-musl': 'linux-arm64-musl',
  'aarch64-linux-gnu': 'linux-arm64-gnu',
  'x86_64-linux-musl': 'linux-x64-musl',
  'x86_64-linux-gnu': 'linux-x64-gnu',
};

const ALL_SCRIPTC_RUNTIME_TARGETS = [
  'darwin-arm64',
  'darwin-x64',
  'linux-arm64-musl',
  'linux-arm64-gnu',
  'linux-x64-musl',
  'linux-x64-gnu',
] as const;

interface DevenvScriptcContext {
  readonly lockFileRel: string;
  readonly rootProjectName: string;
}

function detectDevenvScriptcContext(
  workspaceRoot: string,
  rootProjectName: string | null,
): DevenvScriptcContext | null {
  if (rootProjectName === null) return null;
  for (const rel of ['tooling/direnv/devenv.lock', 'devenv.lock']) {
    const abs = join(workspaceRoot, rel);
    if (existsSync(abs) && devenvLockHasInput(abs, 'scriptc')) {
      return { lockFileRel: rel, rootProjectName };
    }
  }
  return null;
}

function hostDefaultScriptcRuntimeTarget(hostPlatform: NapiPlatform | null): string | null {
  if (hostPlatform === null) return null;
  if (hostPlatform.targetFamily === 'macos') {
    return hostPlatform.architecture === 'arm64' ? 'darwin-arm64' : 'darwin-x64';
  }
  if (hostPlatform.targetFamily === 'linux') {
    return hostPlatform.architecture === 'arm64' ? 'linux-arm64-gnu' : 'linux-x64-gnu';
  }
  return null;
}

function devenvScriptcRuntimeTargets(
  devenvScriptc: DevenvScriptcContext,
  pluginInstalled: boolean,
): Record<string, InferredTargetConfig> {
  const targets: Record<string, InferredTargetConfig> = {};
  for (const runtimeTarget of ALL_SCRIPTC_RUNTIME_TARGETS) {
    const outputFile = `.cache/devenv-tools/scriptc-runtime-${runtimeTarget}/receipt.json`;
    targets[`devenv-tool-scriptc-runtime-${runtimeTarget}`] = pluginInstalled
      ? {
          executor: '@smoothbricks/nx-plugin:devenv-tool',
          cache: true,
          inputs: [
            `{workspaceRoot}/${devenvScriptc.lockFileRel}`,
            { externalDependencies: [PLUGIN_PACKAGE] },
            hostPlatformInput(),
            scriptcVersionInput(),
          ],
          outputs: [`{workspaceRoot}/.cache/devenv-tools/scriptc-runtime-${runtimeTarget}`],
          options: {
            input: 'scriptc',
            attribute: `runtime-${runtimeTarget}`,
            outputFile,
            devenvLock: devenvScriptc.lockFileRel,
            mode: 'scriptc-runtime',
            scriptcTarget: runtimeTarget,
          },
        }
      : {
          executor: 'nx:run-commands',
          cache: true,
          inputs: [
            `{workspaceRoot}/${devenvScriptc.lockFileRel}`,
            '{workspaceRoot}/packages/4-devtools/nx-plugin/src/executors/devenv-tool/**',
            hostPlatformInput(),
            scriptcVersionInput(),
          ],
          outputs: [`{workspaceRoot}/.cache/devenv-tools/scriptc-runtime-${runtimeTarget}`],
          options: {
            command: [
              'node',
              'packages/4-devtools/nx-plugin/dist/executors/devenv-tool/cli.js',
              '--input',
              'scriptc',
              '--attribute',
              `runtime-${runtimeTarget}`,
              '--output-file',
              outputFile,
              '--devenv-lock',
              devenvScriptc.lockFileRel,
              '--mode',
              'scriptc-runtime',
              '--scriptc-target',
              runtimeTarget,
            ].join(' '),
            cwd: '{workspaceRoot}',
          },
        };
  }
  return targets;
}

function scriptcPlatformTargets(
  packageJson: PackageJson,
  packageJsonPath: string,
  projectRoot: string,
  libTsconfigPath: string,
  toolchainInputs: readonly TaskInputSpec[],
  effectivePlatforms: readonly string[] = [],
  hostPlatform: NapiPlatform | null = null,
  devenvScriptc: DevenvScriptcContext | null = null,
): Record<string, InferredTargetConfig> {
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
  const targets: Record<string, InferredTargetConfig> = {};
  const specs: Array<{
    readonly base: (typeof SCRIPTC_PLATFORMS)[number];
    readonly canonical: string;
    readonly isaClass?: CanonicalIsaClass;
  }> = [];

  if (effectivePlatforms.length > 0) {
    for (const rawPlatform of effectivePlatforms) {
      const parsed = parseTargetPlatform(rawPlatform);
      const targetFamily = parsed.os === 'darwin' ? 'macos' : parsed.os === 'linux' ? 'linux' : null;
      const base = SCRIPTC_PLATFORMS.find(
        (candidate) => candidate.targetFamily === targetFamily && candidate.architecture === parsed.arch,
      );
      if (base === undefined) continue;
      specs.push({
        base,
        canonical: parsed.canonical,
        ...(parsed.isaClass === undefined ? {} : { isaClass: parsed.isaClass }),
      });
    }
  } else {
    for (const base of SCRIPTC_PLATFORMS) {
      const canonical = EXECUTABLE_PLATFORM_DIRECTORY[base.targetFamily][base.architecture];
      specs.push({ base, canonical });
    }
  }

  const hostDefaultRuntime = hostDefaultScriptcRuntimeTarget(hostPlatform);
  for (const spec of specs) {
    const outputDirectory = `dist/bin/${platformBinDirectory(spec.canonical)}`;
    const targetCpu = spec.isaClass !== undefined && spec.isaClass !== 'baseline' ? spec.isaClass : undefined;
    const runtimeTarget = SCRIPTC_TRIPLE_TO_RUNTIME_TARGET[spec.base.triple];
    const needsOnDemandRuntime =
      devenvScriptc !== null && runtimeTarget !== undefined && runtimeTarget !== hostDefaultRuntime;
    const toolchainReceipt = needsOnDemandRuntime
      ? `.cache/devenv-tools/scriptc-runtime-${runtimeTarget}/receipt.json`
      : undefined;
    targets[scriptcTargetName(spec.base, spec.isaClass)] = {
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
      // Cross-platform targets also wait on their on-demand devenv-tool runtime realization.
      dependsOn: needsOnDemandRuntime
        ? [
            '^*-js',
            {
              target: `devenv-tool-scriptc-runtime-${runtimeTarget}`,
              projects: [devenvScriptc.rootProjectName],
            },
          ]
        : ['^*-js'],
      options: {
        cwd: projectRoot,
        tsConfig: 'tsconfig.lib.json',
        triple: spec.base.triple,
        outputDirectory,
        entries: modules,
        ...(targetCpu === undefined ? {} : { targetCpu }),
        ...(toolchainReceipt === undefined ? {} : { toolchainReceipt }),
        ...(ffi === undefined ? {} : { ffi }),
      },
    };
  }
  return targets;
}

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
  nativeTestExpectations: Map<string, InferredNativeTestExpectation>,
  workspacePlatforms: readonly string[] = [],
  devenvScriptc: DevenvScriptcContext | null = null,
  indexedAuxiliaryTsconfigs: ReadonlyMap<string, readonly string[]> | null = null,
) {
  const projectRoot = dirname(packageJsonPath);
  const absoluteProjectRoot = join(workspaceRoot, projectRoot);
  const packageJson = await readPackageJson(join(workspaceRoot, packageJsonPath));
  const declaredPackagePlatforms = packageJson.smoo?.platforms ?? packageJson.platforms;
  const effectivePlatforms = resolvePackagePlatforms(workspacePlatforms, declaredPackagePlatforms);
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
  const targets: Record<string, InferredTargetConfig> = {};
  const validationTargets: string[] = [];
  const libTsconfigFile = existsSync(join(absoluteProjectRoot, 'tsconfig.lib.json'))
    ? 'tsconfig.lib.json'
    : existsSync(join(absoluteProjectRoot, 'tsconfig.build.json'))
      ? 'tsconfig.build.json'
      : null;
  const hasLibTsconfig = libTsconfigFile !== null;
  const libTsconfigPath = join(absoluteProjectRoot, libTsconfigFile ?? 'tsconfig.lib.json');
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
  const declaredTargetFacts = summarizeDeclaredTargets(packageJson);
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

  const fs = createNodeWorkspaceFs(workspaceRoot);
  const libOutDir = hasLibTsconfig ? typescriptOutDir(libTsconfigPath, packageJsonPath) : null;
  const usesCompilerPlugins =
    typecheck.dependsOn.length > 0 ||
    'typia' in (packageJson.dependencies ?? {}) ||
    'typia' in (packageJson.devDependencies ?? {}) ||
    libConfigChain.transformLoads.length > 0;
  const hasScriptcOverlay =
    hasLibTsconfig &&
    (libOutDir === 'dist' || libOutDir === 'dist-node') &&
    existsSync(join(absoluteProjectRoot, 'src', '@scriptc'));
  const usesRunCommandsTscJs = hasScriptcOverlay || (libTsconfigFile === 'tsconfig.build.json' && !usesCompilerPlugins);
  const replacesTscJsCommand =
    hasLibTsconfig &&
    (usesRunCommandsTscJs
      ? replacesDeclaredTargetCommand(declaredTargetFacts['tsc-js'], 'nx:run-commands')
      : replacesDeclaredTargetCommand(declaredTargetFacts['tsc-js'], TYPESCRIPT_EMIT_EXECUTOR, 'tsConfig'));
  const tsInference = inferTypescriptTargets({
    projectRoot,
    hasLibTsconfig,
    hasTestTsconfig,
    libOutDir,
    binOutputs: hasLibTsconfig ? packageBinOutputs(packageJson, packageJsonPath) : [],
    hasCargoWasm: cargoWasmConfig !== null,
    replacesTscJsCommand,
    selfProduction,
    selfDefault,
    dependencyProduction,
    toolchainInputs,
    libCheckInputs,
    testCheckInputs,
    compileEnvInputs,
    typecheck,
    testWatchCommand: hasTestTsconfig ? inferTestWatchCommand(packageJson) : null,
  });
  if (hasLibTsconfig && libTsconfigFile !== null && (libTsconfigFile !== 'tsconfig.lib.json' || hasScriptcOverlay)) {
    const declaredBuild = isRecord(declaredTargets.build) ? declaredTargets.build : null;
    const hasConcreteDeclaredBuild =
      declaredBuild !== null &&
      declaredBuild.executor !== 'nx:noop' &&
      (typeof declaredBuild.executor === 'string' || typeof declaredBuild.command === 'string');
    const hasDeclaredBuildJs = declaredTargets['build-js'] !== undefined;
    const suppressBuildTsconfigTscJs =
      libTsconfigFile === 'tsconfig.build.json' && (hasDeclaredBuildJs || hasConcreteDeclaredBuild);
    if (suppressBuildTsconfigTscJs) {
      delete tsInference.targets['tsc-js'];
    }
    const inferredTscJs = tsInference.targets['tsc-js'];
    if (inferredTscJs !== undefined) {
      const inputs = (inferredTscJs.inputs ?? []).map((input) =>
        input === '{projectRoot}/tsconfig.lib.json' ? `{projectRoot}/${libTsconfigFile}` : input,
      );
      const outputs = [...(inferredTscJs.outputs ?? [])];
      if (hasScriptcOverlay && libOutDir !== null) {
        const overlayOut = `{projectRoot}/${libOutDir}/@scriptc/**/*`;
        if (!outputs.includes(overlayOut)) outputs.push(overlayOut);
      }
      const dependsOn = [...(inferredTscJs.dependsOn ?? []), ...(usesCompilerPlugins ? typecheck.dependsOn : [])];
      if (usesRunCommandsTscJs) {
        const emitCmd = usesCompilerPlugins ? `ttsc -p ${libTsconfigFile}` : typecheckCommand(`-p ${libTsconfigFile}`);
        const command =
          hasScriptcOverlay && libOutDir !== null
            ? `${emitCmd} && rm -rf ${libOutDir}/@scriptc && cp -R src/@scriptc ${libOutDir}/@scriptc`
            : emitCmd;
        tsInference.targets['tsc-js'] = {
          executor: 'nx:run-commands',
          cache: true,
          inputs,
          outputs,
          dependsOn: [...new Set(dependsOn)],
          options: {
            command,
            cwd: projectRoot,
          },
        };
      } else {
        tsInference.targets['tsc-js'] = {
          ...inferredTscJs,
          inputs,
          outputs,
          dependsOn: [...new Set(dependsOn)],
          options: {
            ...(inferredTscJs.options !== undefined && 'executableOutputs' in inferredTscJs.options
              ? { executableOutputs: inferredTscJs.options.executableOutputs }
              : {}),
            tsConfig: libTsconfigFile,
            cwd: projectRoot,
          },
        };
      }
    }
    const inferredTypecheck = tsInference.targets.typecheck;
    if (
      inferredTypecheck !== undefined &&
      libTsconfigFile !== 'tsconfig.lib.json' &&
      inferredTypecheck.executor === 'nx:run-commands'
    ) {
      tsInference.targets.typecheck = {
        ...inferredTypecheck,
        inputs: (inferredTypecheck.inputs ?? []).map((input) =>
          input === '{projectRoot}/tsconfig.lib.json' ? `{projectRoot}/${libTsconfigFile}` : input,
        ),
        options: {
          ...inferredTypecheck.options,
          command: typecheck.command(`-p ${libTsconfigFile} --noEmit`),
        },
      };
    }
  }
  Object.assign(targets, tsInference.targets);
  validationTargets.push(...tsInference.validationTargets);
  const auxiliaryTsconfigs = discoverAuxiliaryTsconfigsFromFs(
    fs,
    projectRoot,
    libTsconfigFile === null ? [] : [libTsconfigFile],
    indexedAuxiliaryTsconfigs === null ? undefined : (indexedAuxiliaryTsconfigs.get(projectRoot) ?? []),
  );
  if (auxiliaryTsconfigs.length > 0) {
    const claimedOutputPaths: string[] = [];
    const appendOutputs = (rawOutputs: readonly string[] | undefined, outputDir?: string): void => {
      if (rawOutputs === undefined) return;
      for (const entry of rawOutputs) {
        claimedOutputPaths.push(
          outputDir !== undefined
            ? entry.replaceAll('{options.outputDir}', outputDir.trim().replaceAll('\\', '/').replace(/\/$/, ''))
            : entry,
        );
      }
    };
    const appendUnknownOutputs = (rawOutputs: unknown, outputDir?: string): void => {
      if (!Array.isArray(rawOutputs)) return;
      for (const entry of rawOutputs) {
        if (typeof entry !== 'string') continue;
        claimedOutputPaths.push(
          outputDir !== undefined
            ? entry.replaceAll('{options.outputDir}', outputDir.trim().replaceAll('\\', '/').replace(/\/$/, ''))
            : entry,
        );
      }
    };
    const optionOutputDir = (
      options: TargetOptionsSpec | Partial<TargetOptionsSpec> | undefined,
    ): string | undefined =>
      options !== undefined && 'outputDir' in options && typeof options.outputDir === 'string'
        ? options.outputDir
        : undefined;
    for (const rawTarget of Object.values(declaredTargets)) {
      if (!isRecord(rawTarget)) continue;
      const topOutDir =
        isRecord(rawTarget.options) && typeof rawTarget.options.outputDir === 'string'
          ? rawTarget.options.outputDir
          : undefined;
      appendUnknownOutputs(rawTarget.outputs, topOutDir);
      if (isRecord(rawTarget.configurations)) {
        for (const cfg of Object.values(rawTarget.configurations)) {
          if (!isRecord(cfg)) continue;
          const cfgOutDir =
            isRecord(cfg.options) && typeof cfg.options.outputDir === 'string' ? cfg.options.outputDir : topOutDir;
          appendUnknownOutputs(cfg.outputs ?? rawTarget.outputs, cfgOutDir);
        }
      }
    }
    for (const inferred of Object.values(targets)) {
      const topOutDir = optionOutputDir(inferred.options);
      appendOutputs(inferred.outputs, topOutDir);
      if (inferred.configurations !== undefined) {
        for (const cfg of Object.values(inferred.configurations)) {
          appendOutputs(inferred.outputs, optionOutputDir(cfg) ?? topOutDir);
        }
      }
    }
    const auxiliaryTargets = inferAuxiliaryTypescriptTargets({
      projectRoot,
      configs: auxiliaryTsconfigs,
      hasCargoWasm: cargoWasmConfig !== null,
      toolchainInputs,
      compileEnvInputs,
      ...(usesCompilerPlugins ? { extraDependsOn: typecheck.dependsOn } : {}),
      declaredTargetNames: new Set([...Object.keys(declaredTargets), ...Object.keys(targets)]),
      claimedOutputPaths,
    });
    Object.assign(targets, auxiliaryTargets);
  }
  if (isRecord(packageJson.nx?.metadata)) {
    const rawStsc = packageJson.nx.metadata.stsc;
    const normalizedStsc: StscMetadataConfig | null = isStscMetadataConfig(rawStsc)
      ? rawStsc
      : isStscLeafTargetMap(rawStsc)
        ? { targets: rawStsc }
        : null;
    if (normalizedStsc !== null) {
      const stscTargets = inferStscLeafTargets({
        projectRoot,
        stscMetadata: normalizedStsc,
        declaredTargetNames: new Set([...Object.keys(declaredTargets), ...Object.keys(targets)]),
      });
      Object.assign(targets, stscTargets);
    }
  }
  if (projectRoot === '.' && devenvScriptc !== null) {
    Object.assign(targets, devenvScriptcRuntimeTargets(devenvScriptc, pluginInstalledIn(workspaceRoot)));
  }
  if (hasLibTsconfig) {
    Object.assign(
      targets,
      scriptcPlatformTargets(
        packageJson,
        packageJsonPath,
        projectRoot,
        libTsconfigPath,
        [...toolchainInputs, TYPECHECK_COMPILER_INPUT, ...compileEnvInputs],
        effectivePlatforms,
        hostPlatform,
        devenvScriptc,
      ),
    );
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

  const goModule = discoverGoModuleFromFs(fs, projectRoot);
  if (goModule !== null) {
    const goInference = inferGoTargets({
      projectRoot,
      goModule,
      pluginInstalled: pluginInstalledIn(workspaceRoot),
      hasDeclaredTestTarget: 'test' in declaredTargets,
      hasTestScript: typeof packageJson.scripts?.test === 'string',
      existingTestDependsOn: targets.test?.dependsOn,
      bunLockInput: bunLockInput(projectRoot),
    });
    for (const [name, config] of Object.entries(goInference.targets)) {
      targets[name] = name === 'test' && targets.test !== undefined ? { ...targets.test, ...config } : config;
    }
    validationTargets.push(...goInference.validationTargets);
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
  if (cargoWorkspace) {
    const cargoReadPlan = await buildCargoWorkspaceReadPlan(workspaceRoot, cargoWorkspace);
    if (isCargoWorkspaceRoot) {
      for (const crossTarget of listCargoCrossTestTargets(join(workspaceRoot, cargoWorkspace.projectRoot))) {
        Object.assign(
          targets,
          createCargoCrossTestTargets(
            (dir, name) => cargoCrateArchiveSlices(join(workspaceRoot, cargoWorkspace.projectRoot), dir, name),
            arrivedFileHashInput,
            cargoReadPlan,
            nextestToolConfigArg(cargoWorkspace.projectRoot),
            crossTarget,
            pluginInstalledIn(workspaceRoot),
          ),
        );
      }
    }
    const cargoInference = inferCargoWorkspaceTargets({
      projectName,
      projectRoot,
      isCargoWorkspaceRoot,
      readPlan: cargoReadPlan,
      hasDeclaredTestTarget: 'test' in declaredTargets,
      hasTestScript: typeof packageJson.scripts?.test === 'string',
      hasExistingTestTarget: targets.test !== undefined,
    });
    for (const [name, target] of Object.entries(cargoInference.targets)) {
      if (
        target.executor === BOUNDED_EXEC_EXECUTOR &&
        target.options !== undefined &&
        'nativeTest' in target.options &&
        target.options.nativeTest !== undefined
      ) {
        nativeTestExpectations.set(`${projectRoot}:${name}`, {
          cargoArgs: [...target.options.nativeTest.cargoArgs],
          cwd: 'cwd' in target.options && typeof target.options.cwd === 'string' ? target.options.cwd : undefined,
        });
      }
    }
    Object.assign(targets, cargoInference.targets);
    validationTargets.push(...cargoInference.validationTargets);
  }

  Object.assign(
    targets,
    inferTestNamespaceDefaults(
      Object.keys(declaredTargets),
      new Set(Object.keys(targets)),
      typeof packageJson.scripts?.test === 'string',
    ),
  );

  const frozenCargoManifests = new Set<string>();
  if (isCargoWorkspace) {
    frozenCargoManifests.add('Cargo.toml');
  }
  if (inferCargoWasm && cargoWasmConfig && !isRepoRootedCargoProject) {
    frozenCargoManifests.add(cargoWasmConfig.manifestPath);
  }

  if (DEPLOY_BUILD_TARGET in declaredTargets) {
    targets[DEPLOY_BUILD_TARGET] = { cache: true };
  }
  if (isDeployableWranglerProject) {
    const fileDerivedHalf =
      DEPLOY_BUILD_TARGET in declaredTargets
        ? DEPLOY_BUILD_TARGET
        : hasOrdinaryBuildOutputTarget || 'build' in declaredTargets
          ? 'build'
          : null;
    targets[DEPLOY_TARGET] = {
      executor: WRANGLER_DEPLOY_EXECUTOR,
      cache: true,
      inputs: [...WRANGLER_DEPLOY_INPUTS],
      outputs: [],
      ...(fileDerivedHalf === null ? {} : { dependsOn: [fileDerivedHalf] }),
      options: {},
    };
  }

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
      options: { cwd: sharded.suite.cwd, args: [...sharded.suite.args] },
    };
    validationTargets.push(SHARD_TIMINGS_TARGET);
  }

  const plannedLint = projectLintCommands(projectRoot, workspaceRoot, eslint, tidyMode, parsedTsconfigs);
  const runsEslint = plannedLint.eslintFileSet !== null && eslint?.hasEslintConfig === true;
  const lintScopes = [
    ...bunLoadInput(rootManifests, [...(runsEslint ? ['eslint'] : [])]).externalDependencies,
    ...(runsEslint ? (eslint?.configScopes ?? []) : []),
    ...(plannedLint.typed?.scopes ?? []),
    ...(plannedLint.oxlint?.scopes ?? []),
  ];
  const inferredLint = inferLintTarget({
    projectRoot,
    validationTargets,
    planned: plannedLint,
    hasEslintConfig: eslint?.hasEslintConfig === true,
    nativeTypedLinter: eslint?.nativeTypedLinter ?? null,
    rootConfigImports: eslint?.configImports ?? [],
    selfDefault,
    dependencyProduction,
    checkInputs,
    tidyPatternsInput: plannedLint.runsTidy ? tidyPatternsInput() : null,
    lintScopeInput: lintScopes.length > 0 ? bunScopeInput(projectRoot, lintScopes) : null,
  });
  if (inferredLint !== null) {
    targets.lint = inferredLint;
  }

  const resolveTaskCwd = (rawCwd: string, targetName: string): string =>
    resolveNxTokensInOptions({ cwd: rawCwd }, { root: projectRoot, name: projectName }, targetName).cwd || '.';
  const ttscPreloadedTests = detectTtscPreloadedTestTargets(
    fs,
    projectRoot,
    targets,
    declaredTargetFacts,
    resolveTaskCwd,
  );
  const hostPlan = ttscPreloadedTests.length > 0 ? discoverTtscHostPlanNode(workspaceRoot, projectRoot) : null;
  const ttscDependencyProjects: string[] = [];
  for (const dir of hostPlan?.dependencyDirs ?? []) {
    const manifest = await readPackageJson(join(workspaceRoot, dir, 'package.json'));
    const name = manifest.nx?.name ?? manifest.name;
    if (name !== undefined) ttscDependencyProjects.push(name);
  }
  let ttscHostTarget: InferredTargetConfig | null = null;
  if (hostPlan !== null && declaredTargetFacts['ttsc-plugin-hosts']?.executor !== 'nx:noop') {
    const hostChain: TypescriptConfigChainParts = { inputs: new Set(), extendsLoads: [], transformLoads: [] };
    const hostWalked = new Set<string>();
    for (const pkgPath of hostPlan.liveDepPackageJsons) {
      hostChain.inputs.add(`{workspaceRoot}/${pkgPath}`);
    }
    for (const entry of [...hostPlan.ownConfigs, ...hostPlan.depConfigs]) {
      hostChain.inputs.add(`{workspaceRoot}/${entry.workspacePath}`);
      addTypescriptConfigAncestors(
        join(workspaceRoot, entry.workspacePath),
        workspaceRoot,
        hostChain,
        hostWalked,
        parsedTsconfigs,
      );
    }
    const pluginInstalled = pluginInstalledIn(workspaceRoot);
    const pluginEdge =
      !pluginInstalled && packageJson.name !== '@smoothbricks/nx-plugin' && nativeTools?.plugin !== undefined
        ? [{ projects: [nativeTools.plugin], target: 'build' }]
        : [];
    ttscHostTarget = inferTtscPluginHostsTarget({
      projectRoot,
      hostConfigInputs: [...hostChain.inputs],
      hasBunToolchainNamedInput,
      rootBunLockInput: bunLockInput('.'),
      projectBunLockInput: bunLockInput(projectRoot),
      pluginInstalled,
      pluginDependsOn: pluginEdge,
    });
  }

  const closureSources = cargoSourcesUnder(projectRoot, cargoWorkspaces);
  const cargoClosureInputsList =
    closureSources.length > 0 ? await cargoClosureInputs(projectRoot, closureSources) : null;
  const crateClosureNamedInputs: Record<string, readonly TaskInputSpec[]> = {};
  const rawCrateClosures = isRecord(packageJson.nx?.metadata) ? packageJson.nx.metadata.cargoCrateClosures : undefined;
  if (rawCrateClosures !== undefined) {
    const parsedClosures = parseCargoCrateClosures(rawCrateClosures, packageJsonPath);
    if (!parsedClosures.ok) {
      throw new Error(parsedClosures.reason);
    }
    const allCargoSources = cargoWorkspaces.map((workspace) => workspace.closureSource);
    for (const [inputName, spec] of Object.entries(parsedClosures.value)) {
      crateClosureNamedInputs[inputName] = await cargoCrateClosureInputs(
        projectRoot,
        spec,
        allCargoSources,
        closureSources,
      );
    }
  }
  const sortedFrozenManifests = [...frozenCargoManifests].sort();
  const finalized = finalizeProjectInference({
    ...(effectivePlatforms.length > 0 ? { platforms: effectivePlatforms } : {}),
    projectName,
    projectRoot,
    packageName: packageJson.name,
    packageJsonPath,
    pluginProjectName: nativeTools?.plugin,
    procinfoDependsOn: nativeToolDependsOn(nativeTools, 'procinfo'),
    cargoWorkspaceProjectRoot: cargoWorkspace?.projectRoot ?? null,
    pluginNextestConfigInput: fileHashInput(PLUGIN_NEXTEST_CONFIG_PATH),
    targets,
    declaredTargets: declaredTargetFacts,
    hostPlatform,
    hasLibTsconfig,
    hasOrdinaryBuildOutputTarget,
    typecheckDependsOn: typecheck.dependsOn,
    typecheckCompilerInputs: typecheck.inputs,
    cargo: {
      projectName,
      projectRoot,
      frozenCargoManifests: sortedFrozenManifests,
      cargoFetchedRuntimeInput:
        sortedFrozenManifests.length > 0 ? cargoFetchedInput(projectRoot, sortedFrozenManifests) : null,
      cargoWorkspaceRootProjectName: cargoWorkspace?.rootProjectName ?? null,
      pluginInstalled: pluginInstalledIn(workspaceRoot),
      hasCargoSourcesUnder: (lockDirectory) => cargoSourcesUnder(lockDirectory, cargoWorkspaces).some(() => true),
      resolveLockDirectory: resolveTaskCwd,
    },
    ttscPreloadedTests,
    ttscHostTarget,
    ttscDependencyProjects,
    hasGoModule: goModule !== null,
    projectBunLockInput: bunLockInput(projectRoot),
    versionlessProjectInputs: versionless === null ? null : versionlessProjectInputs,
    cargoClosureInputs: cargoClosureInputsList,
    ...(Object.keys(crateClosureNamedInputs).length > 0 ? { crateClosureNamedInputs } : {}),
  });

  const targetsWithPlatformSplit = applyPlatformTestInference({
    targets: finalized.targets,
    projectRoot,
    platforms: packageJson.platforms,
    platformTests: packageJson.platformTests,
    pluginInstalled: pluginInstalledIn(workspaceRoot),
  });
  const externalNodes = await lockScopeNodes(projectRoot, finalized.referencedCargoLockDirectories, cargoWorkspaces);
  return {
    ...(Object.keys(externalNodes).length === 0 ? {} : { externalNodes }),
    projects: {
      [projectRoot]: {
        name: projectName,
        targets: targetsWithPlatformSplit,
        ...(Object.keys(finalized.namedInputs).length === 0 ? {} : { namedInputs: finalized.namedInputs }),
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
  directories: readonly string[],
  cargoWorkspaces: readonly CargoWorkspace[],
): Promise<Record<string, ProjectGraphExternalNode>> {
  const own = bunLockNode(projectRoot);
  const runtime = bunLockRuntimeNode(projectRoot);
  const nodes: Record<string, ProjectGraphExternalNode> = { [own.name]: own, [runtime.name]: runtime };
  for (const node of await Promise.all(
    [...new Set(directories)].map((directory) =>
      cargoLockNode(directory, cargoSourcesUnder(directory, cargoWorkspaces)),
    ),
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
): Record<string, InferredTargetConfig> {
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
  const targets: Record<string, InferredTargetConfig> = {};
  const debugDirectory = '.cache/native-debug';
  for (const triple of config.targets) {
    const convention = NAPI_TARGET_CONVENTIONS[triple];
    if (!convention) {
      throw new Error(`Missing N-API target convention for ${triple}`);
    }
    const targetName = `napi-${convention.architecture}-${convention.targetFamily}`;
    const outputs = nativeOutputPaths(convention.outputName);
    const fileName = `${config.binaryName}.${convention.outputName}.node`;
    if (sameHostPlatform(convention, hostPlatform)) {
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

function createNapiTestTarget(projectRoot: string, hasDedicatedBunfig: boolean): InferredTargetConfig {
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
  const platforms = isJsonObject(parsed.smoo) ? parsed.smoo.platforms : undefined;
  if (platforms !== undefined && !isPlatforms(platforms)) {
    throw new Error(`${packageJsonPath}: smoo.platforms must be a list of platform names`);
  }
  const rawPlatformTests = isJsonObject(parsed.smoo) ? parsed.smoo.platformTests : undefined;
  const platformTests = parsePackagePlatformTests(rawPlatformTests, packageJsonPath);
  return {
    ...(platforms !== undefined ? { platforms } : {}),
    ...(platformTests !== undefined ? { platformTests } : {}),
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

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object';
}

function declaresPackageLocalBuildOutput(packageJson: PackageJson): boolean {
  const targets = packageJson.nx?.targets;
  return isRecord(targets) && Object.keys(targets).some(isBuildOutputTargetName);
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
  /** Single cached unified read-plan per Cargo workspace for root, cross-build, and member targets. */
  readPlan?: Promise<CargoWorkspaceReadPlan>;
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

function buildCargoWorkspaceReadPlan(
  workspaceRoot: string,
  workspace: CargoWorkspace,
): Promise<CargoWorkspaceReadPlan> {
  if (workspace.readPlan !== undefined) return workspace.readPlan;
  workspace.readPlan = (async () => {
    const cargoWorkspaceRoot = workspace.projectRoot;
    const allMemberDirs = workspace.packages.map((plan) => plan.package.dir);
    const workspaceManifests = workspace.closureSource.cargo.local.map((pkg) => pkg.manifest);
    let workspaceInputs =
      allMemberDirs.length > 0
        ? await cargoPackagesTestInputs({
            workspaceRoot,
            absoluteProjectRoot: join(workspaceRoot, cargoWorkspaceRoot),
            memberDirs: allMemberDirs,
            cache: workspace.inputsCache,
            cargo: workspace.closureSource.cargo,
            sources: workspace.closureSource.sources,
            preservedFiles: workspaceManifests,
          })
        : [];
    let closureInputs = workspaceInputs.length > 0 ? workspaceInputs : [...CARGO_INPUTS];
    let workspaceGenerated = workspace.generatedInputs.forLeaf(closureInputs, cargoWorkspaceRoot);
    const workspaceGeneratedFiles = workspaceGenerated.inputs.flatMap((input) =>
      typeof input === 'string' && input.startsWith('{workspaceRoot}/')
        ? [join(workspace.closureSource.root, input.slice('{workspaceRoot}/'.length))]
        : [],
    );
    if (allMemberDirs.length > 0 && workspaceGeneratedFiles.length > 0) {
      workspaceInputs = await cargoPackagesTestInputs({
        workspaceRoot,
        absoluteProjectRoot: join(workspaceRoot, cargoWorkspaceRoot),
        memberDirs: allMemberDirs,
        cache: workspace.inputsCache,
        cargo: workspace.closureSource.cargo,
        sources: workspace.closureSource.sources,
        preservedFiles: [...workspaceManifests, ...workspaceGeneratedFiles],
      });
      closureInputs = workspaceInputs.length > 0 ? workspaceInputs : [...CARGO_INPUTS];
      workspaceGenerated = workspace.generatedInputs.forLeaf(closureInputs, cargoWorkspaceRoot);
    }
    const workspaceCargoReads: CargoTestReadSpec = {
      inputs: [
        ...closureInputs,
        ...cargoProducerOutputInputs(closureInputs, cargoWorkspaceRoot),
        ...workspaceGenerated.inputs,
      ],
      ...(workspaceGenerated.dependsOn.length === 0 ? {} : { dependsOn: workspaceGenerated.dependsOn }),
    };
    const serialGroups: CargoSerialGroupReadPlan[] = await Promise.all(
      workspace.serialGroups.map(async (group) => {
        const members = serialGroupMembers(workspace, group);
        const reads = await cargoTestRunnerInputs(
          workspaceRoot,
          workspace,
          members.map(({ dir }) => dir),
        );
        return {
          group: {
            group: group.group,
            filter: group.filter,
            scopeKind: group.scope.kind,
            memberNames: members.map(({ name }) => name),
            memberDirs: members.map(({ dir }) => dir),
          },
          reads,
        };
      }),
    );
    const packages: CargoPackageReadPlan[] = await Promise.all(
      workspace.packages.map(async (plan) => ({
        packageName: plan.package.name,
        dir: plan.package.dir,
        projectName: plan.package.projectName,
        projectRoot: plan.package.projectRoot,
        pieces: plan.pieces,
        reads: await cargoTestRunnerInputs(workspaceRoot, workspace, [plan.package.dir]),
      })),
    );
    return {
      projectRoot: cargoWorkspaceRoot,
      rootProjectName: workspace.rootProjectName,
      packages,
      serialGroups,
      workspaceCargoReads,
      nextestCodeBoundInput: fileHashInput(PLUGIN_NEXTEST_CODE_BOUND),
    };
  })();
  return workspace.readPlan;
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
async function cargoTestRunnerInputs(
  workspaceRoot: string,
  workspace: CargoWorkspace,
  memberDirs: readonly string[],
): Promise<CargoTestReadSpec> {
  const inputRoot = posix.join('{workspaceRoot}', workspace.projectRoot);
  const workspaceManifests = workspace.closureSource.cargo.local.map((pkg) => pkg.manifest);
  let sourcesRead = await cargoPackagesTestInputs({
    workspaceRoot,
    absoluteProjectRoot: join(workspaceRoot, workspace.projectRoot),
    memberDirs,
    cache: workspace.inputsCache,
    cargo: workspace.closureSource.cargo,
    sources: workspace.closureSource.sources,
    preservedFiles: workspaceManifests,
  });
  let generated = workspace.generatedInputs.forLeaf(sourcesRead, workspace.projectRoot);
  // Protect any declared build-script read files (e.g. a build.rs reading a file inside
  // an unselected nested crate) BEFORE emitting final exclusions so negative globs never
  // suppress them or mask matching producer outputs.
  const generatedReadFiles = generated.inputs.flatMap((input) =>
    typeof input === 'string' && input.startsWith('{workspaceRoot}/')
      ? [join(workspace.closureSource.root, input.slice('{workspaceRoot}/'.length))]
      : [],
  );
  if (generatedReadFiles.length > 0) {
    sourcesRead = await cargoPackagesTestInputs({
      workspaceRoot,
      absoluteProjectRoot: join(workspaceRoot, workspace.projectRoot),
      memberDirs,
      cache: workspace.inputsCache,
      cargo: workspace.closureSource.cargo,
      sources: workspace.closureSource.sources,
      preservedFiles: [...workspaceManifests, ...generatedReadFiles],
    });
    generated = workspace.generatedInputs.forLeaf(sourcesRead, workspace.projectRoot);
  }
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
  const inputs: TaskInputSpec[] = [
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

type PlatformAwareTargetConfig = InferredTargetConfig & {
  metadata?: InferredTargetConfig['metadata'] & {
    runPlatform?: string;
    needsPlatformRunner?: boolean;
  };
};

const SCRIPTC_CROSS_TEST_BUILD_NAMED_RE =
  /^scriptc-cross-test-build-(.+)-((?:aarch64|x86_64)-(?:apple-darwin|unknown-linux-(?:gnu|musl)))$/;
const SCRIPTC_CROSS_TEST_BUILD_PLAIN_RE =
  /^scriptc-cross-test-build-((?:aarch64|x86_64)-(?:apple-darwin|unknown-linux-(?:gnu|musl)))$/;
const CARGO_CROSS_TEST_CRATE_RUNNER_RE =
  /^cargo-cross-test-(?:run|crate)-(?!archive-)(.+)-((?:aarch64|x86_64)-(?:apple-darwin|unknown-linux-(?:gnu|musl)))$/;
const CARGO_CROSS_TEST_AGG_RUNNER_RE =
  /^cargo-cross-test-((?:aarch64|x86_64)-(?:apple-darwin|unknown-linux-(?:gnu|musl)))$/;

function parsePackagePlatformTests(
  raw: unknown,
  packageJsonPath: string,
): Record<string, PackagePlatformTestSpec> | undefined {
  if (raw === undefined) return undefined;
  if (!isJsonObject(raw)) {
    throw new Error(`${packageJsonPath}: smoo.platformTests must be a JSON object`);
  }
  const result: Record<string, PackagePlatformTestSpec> = {};
  for (const [suiteName, value] of Object.entries(raw)) {
    if (!isJsonObject(value)) {
      throw new Error(`${packageJsonPath}: smoo.platformTests.${suiteName} must be an object`);
    }
    const platform = value.platform;
    if (platform !== undefined && typeof platform !== 'string') {
      throw new Error(`${packageJsonPath}: smoo.platformTests.${suiteName}.platform must be a string`);
    }
    const platforms = value.platforms;
    if (platforms !== undefined && !isPlatforms(platforms)) {
      throw new Error(`${packageJsonPath}: smoo.platformTests.${suiteName}.platforms must be a list of platform names`);
    }
    const buildTarget = value.buildTarget;
    if (buildTarget !== undefined && typeof buildTarget !== 'string') {
      throw new Error(`${packageJsonPath}: smoo.platformTests.${suiteName}.buildTarget must be a string`);
    }
    const buildCommand = value.buildCommand;
    if (buildCommand !== undefined && typeof buildCommand !== 'string') {
      throw new Error(`${packageJsonPath}: smoo.platformTests.${suiteName}.buildCommand must be a string`);
    }
    let buildOutputs: string[] | undefined;
    if (value.buildOutputs !== undefined) {
      if (!Array.isArray(value.buildOutputs)) {
        throw new Error(`${packageJsonPath}: smoo.platformTests.${suiteName}.buildOutputs must be a list of strings`);
      }
      buildOutputs = [];
      for (const entry of value.buildOutputs) {
        if (typeof entry !== 'string') {
          throw new Error(`${packageJsonPath}: smoo.platformTests.${suiteName}.buildOutputs must be a list of strings`);
        }
        buildOutputs.push(entry);
      }
    }
    const command = value.command;
    if (command !== undefined && typeof command !== 'string') {
      throw new Error(`${packageJsonPath}: smoo.platformTests.${suiteName}.command must be a string`);
    }
    const kind = value.kind;
    if (kind !== undefined && kind !== 'rust' && kind !== 'go' && kind !== 'scriptc' && kind !== 'ts') {
      throw new Error(`${packageJsonPath}: smoo.platformTests.${suiteName}.kind must be rust, go, scriptc, or ts`);
    }
    result[suiteName] = {
      ...(platform === undefined ? {} : { platform }),
      ...(platforms === undefined ? {} : { platforms }),
      ...(buildTarget === undefined ? {} : { buildTarget }),
      ...(buildCommand === undefined ? {} : { buildCommand }),
      ...(buildOutputs === undefined ? {} : { buildOutputs }),
      ...(command === undefined ? {} : { command }),
      ...(kind === undefined ? {} : { kind }),
    };
  }
  return Object.keys(result).length > 0 ? result : undefined;
}

function stripProjectRootPrefix(outputPath: string): string {
  return outputPath.replace(/^\{projectRoot\}\//, '');
}

function isOsSpecificTestTargetName(targetName: string): boolean {
  if (targetName === 'test-native' || targetName === 'native-test' || targetName === 'napi-test') return true;
  if (targetName.endsWith('-macos-test') || targetName.endsWith('-linux-test')) return true;
  if (
    (targetName.startsWith('test-') || targetName.includes('-test-')) &&
    (targetName.endsWith('-macos') || targetName.endsWith('-ios') || targetName.endsWith('-linux'))
  ) {
    return true;
  }
  return false;
}

/**
 * Fine-grained build-vs-platform-test-run inference hook:
 * - Stamps `metadata.runPlatform` and `metadata.needsPlatformRunner = true` on Cargo cross-test
 *   crate/aggregate runners and OS-specific native test targets while keeping platform-agnostic
 *   `test` targets on Linux.
 * - Infers thin `test-runtime-only` runner leaves for `go-cross-test-build-<triple>`,
 *   `scriptc-cross-test-build-[<suite>-]<triple>`, and declared `smoo.platformTests` entries with
 *   `dependsOn: [<exact-cross-build-leaf>]` and zero compiler inputs.
 */
export function applyPlatformTestInference(input: {
  readonly targets: Record<string, InferredTargetConfig>;
  readonly projectRoot: string;
  readonly platforms?: readonly string[];
  readonly platformTests?: Readonly<Record<string, PackagePlatformTestSpec>>;
  readonly pluginInstalled: boolean;
}): Record<string, PlatformAwareTargetConfig> {
  const out: Record<string, PlatformAwareTargetConfig> = {};
  for (const [name, target] of Object.entries(input.targets)) {
    out[name] = { ...target, ...(target.metadata === undefined ? {} : { metadata: { ...target.metadata } }) };
  }

  const goRunHelperRel = input.pluginInstalled
    ? 'node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-go-test-run.js'
    : 'packages/4-devtools/nx-plugin/dist/bin/smoo-nx-go-test-run.js';

  for (const [name, target] of Object.entries(input.targets)) {
    // 1. Cargo cross-test crate & aggregate runners.
    const crateMatch = CARGO_CROSS_TEST_CRATE_RUNNER_RE.exec(name);
    const cargoTriple = crateMatch?.[2] ?? CARGO_CROSS_TEST_AGG_RUNNER_RE.exec(name)?.[1] ?? null;
    if (cargoTriple !== null) {
      const runPlatform = platformBase(archiveRunnerPlatform(cargoTriple));
      out[name] = {
        ...out[name],
        metadata: {
          ...out[name]?.metadata,
          platform: out[name]?.metadata?.platform ?? runPlatform,
          runPlatform,
          needsPlatformRunner: true,
        },
      };
      continue;
    }

    // 2. Go cross-test build leaves -> thin platform-runner leaf with zero Go compiler inputs.
    const goTriple = goCrossTestTripleFromBuildTarget(name);
    if (goTriple !== null) {
      const runnerName = `go-cross-test-${goTriple}`;
      const runPlatform = platformBase(archiveRunnerPlatform(goTriple));
      const manifestRel = `.cache/go-tests-${goTriple}/go-tests.json`;
      if (out[runnerName] === undefined) {
        out[runnerName] = {
          executor: BOUNDED_EXEC_EXECUTOR,
          cache: true,
          dependsOn: [name],
          inputs: [{ dependentTasksOutputFiles: `.cache/go-tests-${goTriple}/**`, transitive: false }],
          outputs: [],
          metadata: {
            platform: runPlatform,
            runPlatform,
            needsPlatformRunner: true,
            smooTaskKind: 'test',
          },
          options: {
            command: `node ${goRunHelperRel} --manifest ${manifestRel}`,
            cwd: input.projectRoot,
            idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
            killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
          },
        };
      } else {
        out[runnerName] = {
          ...out[runnerName],
          metadata: {
            ...out[runnerName].metadata,
            platform: out[runnerName].metadata?.platform ?? runPlatform,
            runPlatform,
            needsPlatformRunner: true,
          },
        };
      }
      continue;
    }

    // 3. scriptc cross-test build leaves -> thin platform-runner leaf with zero scriptc compiler inputs.
    const namedScriptc = SCRIPTC_CROSS_TEST_BUILD_NAMED_RE.exec(name);
    const plainScriptc = namedScriptc === null ? SCRIPTC_CROSS_TEST_BUILD_PLAIN_RE.exec(name) : null;
    const scriptcTriple = namedScriptc?.[2] ?? plainScriptc?.[1] ?? null;
    if (scriptcTriple !== null) {
      const suite = namedScriptc?.[1];
      const runnerName =
        suite === undefined ? `scriptc-cross-test-${scriptcTriple}` : `scriptc-cross-test-${suite}-${scriptcTriple}`;
      const runPlatform = platformBase(archiveRunnerPlatform(scriptcTriple));
      const buildOutputs = target.outputs ?? [];
      const runtimeInputs =
        buildOutputs.length > 0
          ? buildOutputs.map((entry) => ({
              dependentTasksOutputFiles: stripProjectRootPrefix(entry),
              transitive: false,
            }))
          : [{ dependentTasksOutputFiles: `.cache/scriptc-tests-${scriptcTriple}/**`, transitive: false }];
      const firstBinary =
        buildOutputs.length > 0
          ? `./${stripProjectRootPrefix(buildOutputs[0] ?? '')}`
          : `./.cache/scriptc-tests-${scriptcTriple}/${suite ?? 'test'}`;
      if (out[runnerName] === undefined) {
        out[runnerName] = {
          executor: BOUNDED_EXEC_EXECUTOR,
          cache: true,
          dependsOn: [name],
          inputs: runtimeInputs,
          outputs: [],
          metadata: {
            platform: runPlatform,
            runPlatform,
            needsPlatformRunner: true,
            smooTaskKind: 'test',
          },
          options: {
            command: firstBinary,
            cwd: input.projectRoot,
            idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
            killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
          },
        };
      } else {
        out[runnerName] = {
          ...out[runnerName],
          metadata: {
            ...out[runnerName].metadata,
            platform: out[runnerName].metadata?.platform ?? runPlatform,
            runPlatform,
            needsPlatformRunner: true,
          },
        };
      }
      continue;
    }

    // 4. Existing OS-specific native/platform test targets (never platform-agnostic `test`).
    if (isOsSpecificTestTargetName(name)) {
      const resolvedPlatform = target.metadata?.platform ?? input.platforms?.[0];
      if (resolvedPlatform !== undefined) {
        const runPlatform = platformBase(resolvedPlatform);
        out[name] = {
          ...out[name],
          metadata: {
            ...out[name]?.metadata,
            platform: resolvedPlatform,
            runPlatform,
            needsPlatformRunner: true,
          },
        };
      }
    }
  }

  // 5. Declared `smoo.platformTests` suites -> optional cross-build leaf + thin platform-runner leaf.
  if (input.platformTests !== undefined) {
    for (const [suiteName, spec] of Object.entries(input.platformTests)) {
      const rawPlatforms =
        spec.platforms !== undefined && spec.platforms.length > 0
          ? spec.platforms
          : spec.platform !== undefined
            ? [spec.platform]
            : (input.platforms ?? []);
      const canonicalPlatforms = rawPlatforms.map((entry) => parseTargetPlatform(entry).canonical);
      for (const canonicalPlatform of canonicalPlatforms) {
        const base = platformBase(canonicalPlatform);
        const runnerName = canonicalPlatforms.length === 1 ? suiteName : `${suiteName}-${base}`;
        let buildLeafName = spec.buildTarget;
        if (buildLeafName === undefined && spec.buildCommand !== undefined) {
          buildLeafName = `${runnerName}-build`;
          if (out[buildLeafName] === undefined) {
            out[buildLeafName] = {
              executor: BOUNDED_EXEC_EXECUTOR,
              cache: true,
              inputs: ['production', '^production'],
              outputs: (spec.buildOutputs ?? []).map((entry) =>
                entry.startsWith('{projectRoot}/') ? entry : `{projectRoot}/${entry}`,
              ),
              metadata: {
                platform: canonicalPlatform,
                smooTaskKind: 'build',
              },
              options: {
                command: spec.buildCommand,
                cwd: input.projectRoot,
                idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
                killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
              },
            };
          }
        }
        const buildOutputs =
          spec.buildOutputs ?? (buildLeafName !== undefined ? (out[buildLeafName]?.outputs ?? []) : []);
        const runtimeInputs =
          buildOutputs.length > 0
            ? buildOutputs.map((entry) => ({
                dependentTasksOutputFiles: stripProjectRootPrefix(entry),
                transitive: false,
              }))
            : [{ dependentTasksOutputFiles: '**/dist/**', transitive: false }];
        if (out[runnerName] === undefined) {
          out[runnerName] = {
            executor: BOUNDED_EXEC_EXECUTOR,
            cache: true,
            dependsOn: buildLeafName === undefined ? [] : [buildLeafName],
            inputs: runtimeInputs,
            outputs: [],
            metadata: {
              platform: canonicalPlatform,
              runPlatform: base,
              needsPlatformRunner: true,
              smooTaskKind: 'test',
            },
            options: {
              ...(spec.command === undefined ? {} : { command: spec.command }),
              cwd: input.projectRoot,
              idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
              killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
            },
          };
        } else {
          out[runnerName] = {
            ...out[runnerName],
            ...(buildLeafName !== undefined && (out[runnerName].dependsOn?.length ?? 0) === 0
              ? { dependsOn: [buildLeafName] }
              : {}),
            metadata: {
              ...out[runnerName].metadata,
              platform: canonicalPlatform,
              runPlatform: base,
              needsPlatformRunner: true,
            },
          };
        }
      }
    }
  }

  return out;
}
