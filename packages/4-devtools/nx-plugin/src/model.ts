/**
 * Canonical, runtime-free target model and policy constants shared by
 * `@smoothbricks/nx-plugin` and downstream consumers (including static TypeScript
 * compilers resolving the `"scriptc"` export condition).
 *
 * This module deliberately imports no `@nx/devkit`, `nx/*`, `node:*`, `typia`, or
 * TOML parser runtime code. Every target shape it defines is structurally
 * assignable to Nx's `TargetConfiguration` without casts.
 */

import { cargoCrossTestTargetName } from './cross-check-policy.js';
import type { AllVerdictsOptions } from './executors/all-verdicts/schema.js';
import type { BoundedExecOptions, NativeTestOptions } from './executors/bounded-exec/schema.js';
import type { DevenvToolOptions } from './executors/devenv-tool/schema.js';
import type { ScriptcNativeOptions } from './executors/scriptc-native/schema.js';
import type { TypeScriptEmitOptions } from './executors/typescript-emit/schema.js';

export { cargoFetchCommand, cargoFetchedInput } from './cargo-fetched-input.js';
export {
  CARGO_TOOLCHAIN_NAMED_INPUT,
  CARGO_TOOLCHAIN_PIN_INPUTS,
  cargoRuntimeInput,
  cargoToolchainInputs,
  cargoToolchainPathsInput,
  carriesCargoToolchain,
  type ReachedInput,
} from './cargo-toolchain-policy.js';
export {
  CARGO_CROSS_LINT_COMMAND,
  CARGO_CROSS_LINT_TARGET,
  cargoCrossLintClippyCommand,
  cargoCrossLintPackageTargetName,
  cargoLintPackageTargetName,
  CARGO_FETCH_TARGET,
  CARGO_FROZEN_PREFIX,
  CARGO_LINT_CLIPPY_COMMAND,
  cargoLintClippyCommand,
  cargoLintFmtCommand,
  CARGO_LINUX_TRIPLE,
  cargoCrossTestArchiveFile,
  cargoCrossTestArchiveTargetName,
  cargoCrossTestCrateArchiveTargetName,
  cargoCrossTestCrateTargetName,
  cargoCrossTestTargetName,
  cargoFrozen,
  goCrossTestBuildTargetName,
  isCargoCrossTestArchiveTarget,
  runsFrozenCargo,
} from './cross-check-policy.js';
export {
  ALL_VERDICTS_EXECUTOR,
  type AllVerdictsOptions,
  ESLINT_SOURCES_TOKEN,
  TIDY_SOURCES_TOKEN,
} from './executors/all-verdicts/schema.js';
export {
  boundedCommand,
  type BoundedExecBounds,
  type BoundedExecCommand,
  type BoundedExecOptions,
  type NativeBoundedExecOptions,
  type NativeTestOptions,
  type ShellBoundedExecOptions,
} from './executors/bounded-exec/schema.js';
export type { ScriptcNativeFfi, ScriptcNativeOptions } from './executors/scriptc-native/schema.js';
export type { TypeScriptEmitOptions } from './executors/typescript-emit/schema.js';
export {
  carriesGoToolchain,
  GO_TOOLCHAIN_NAMED_INPUT,
  GO_TOOLCHAIN_PIN_INPUTS,
  GO_TOOLCHAIN_RUNTIME_COMMAND,
  goToolchainInputs,
  goToolchainRuntimeInput,
} from './go-toolchain-policy.js';
export {
  archiveRunnerPlatform,
  type CanonicalIsaClass,
  canonicalizeTargetCpu,
  defaultPortableTargetCpu,
  detectHostCanonicalPlatform,
  formatTargetPlatform,
  isPlatformCompatible,
  isaTierRank,
  isaTierSuffix,
  LINUX_PLATFORM_TARGET_GLOBS,
  MACOS_PLATFORM_TARGET_GLOBS,
  parseTargetNamePlatform,
  parseTargetPlatform,
  PLATFORM_TARGET_GLOBS,
  platformBase,
  platformBinDirectory,
  platformTargetSuffix,
  RELEASE_CONFIGURATION,
  resolvePackagePlatforms,
  resolveTargetPlatform,
} from './platform-targets.js';
import type { CanonicalIsaClass } from './platform-targets.js';
export {
  hostPlatformInput,
  RUNTIME_INPUT_SCRIPT,
  runtimeInput,
  scriptcVersionInput,
  shellWord,
} from './runtime-input.js';
import { runtimeInput as makeRuntimeInput, shellWord as makeShellWord } from './runtime-input.js';

/** A runtime input that changes when the file's bytes do: the runtime hashes the file itself. */
export function fileHashInput(path: string): { runtime: string } {
  return makeRuntimeInput(
    `bun -e 'console.log(new Bun.CryptoHasher("sha256").update(require("node:fs").readFileSync(process.argv[1])).digest("hex"))' ${makeShellWord(path)}`,
  );
}
export { BOUNDED_TEST_IDLE_TIMEOUT_MS, BOUNDED_TEST_KILL_AFTER_MS } from './test-backstop.js';

export const PLUGIN_PACKAGE = '@smoothbricks/nx-plugin';
export const BOUNDED_EXEC_EXECUTOR = '@smoothbricks/nx-plugin:bounded-exec';
export const TYPESCRIPT_EMIT_EXECUTOR = '@smoothbricks/nx-plugin:typescript-emit';
export const CARGO_ZIGBUILD_EXECUTOR = '@smoothbricks/nx-plugin:cargo-zigbuild';
export const SCRIPTC_NATIVE_EXECUTOR = '@smoothbricks/nx-plugin:scriptc-native';
export const WRANGLER_DEPLOY_EXECUTOR = '@smoothbricks/nx-plugin:wrangler-deploy';

/** Makes a version live and proves it answers; never cached. */
export const DEPLOY_TARGET = 'deploy';
/** The purely file-derived half a deploy needs built first; cached. */
export const DEPLOY_BUILD_TARGET = 'deploy-build';

export const CARGO_TEST_TARGET = 'cargo-test';
export const CARGO_TEST_BUILD_TARGET = 'cargo-test-build';
export const CARGO_TEST_EXCEPTIONS_SUFFIX = 'exceptions';
export const CARGO_TEST_GROUP_PREFIX = 'cargo-test-group-';
export const CARGO_CLOSURE_INPUT = 'cargoClosure';
export const CARGO_LOCK_NODE_PREFIX = 'cargo-lock:';
export const BUN_LOCK_SCOPE_NAMED_INPUT = 'bunLockScope';
export const EXTERNAL_RUST_CRATES_INPUT = 'externalRustCrates';
export const PLUGIN_NEXTEST_CONFIG_PATH = 'node_modules/@smoothbricks/nx-plugin/nextest.toml';
export const NEXTEST_REPO_CONFIG_PATH = '.config/nextest.toml';

/**
 * The metadata the plugin puts on every target it infers that builds, checks or tests into a Cargo
 * target directory. Only an executed task carrying it starts a retention pass: a fetch, a lint of
 * another language or a cache-restored replay wrote nothing there.
 */
export const CARGO_PRODUCER_METADATA = { cargoProducer: true } as const;

export const CARGO_WORKSPACE_PATTERN = /^\s*\[workspace\]/m;

export const CARGO_INPUTS: readonly string[] = [
  '{projectRoot}/**/*.rs',
  '{projectRoot}/**/Cargo.toml',
  '{projectRoot}/**/.cargo/config.toml',
  '{projectRoot}/scripts/*.sh',
  '!{projectRoot}/**/target/**',
];

export const CARGO_OUTPUT_INPUTS: readonly string[] = CARGO_INPUTS;
export const UNRESOLVED_CARGO_LOCK_INPUT = '{projectRoot}/**/Cargo.lock';

/** A full cargo-mutants sweep's wall-clock backstop: a sweep takes hours, and a hung one must still end. */
export const MUTATION_TIMEOUT_MS = 6 * 60 * 60 * 1000;

export const TYPECHECK_COMPILER_ENV = 'SMOO_TYPECHECK_TSC';
export const TYPECHECK_COMPILER_INPUT = { env: TYPECHECK_COMPILER_ENV } as const;
export const TYPECHECK_COMPILER_NAMED_INPUT = 'typecheckCompiler';

export const LINT_BUN_ENV = 'SMOO_LINT_BUN';
export const LINT_BUN_INPUT = { env: LINT_BUN_ENV } as const;

export const TIDY_ENV = 'SMOO_TIDY';
export const TIDY_INPUT = { env: TIDY_ENV } as const;

export const RELEASE_REWRITTEN_WORKSPACE_INPUTS: readonly string[] = ['{workspaceRoot}/package.json'];
export const TYPESCRIPT_PATCH_INPUTS: readonly string[] = [
  '{workspaceRoot}/patches/**/*',
  '!{workspaceRoot}/patches/**/*.md',
];
export const WORKSPACE_TSCONFIG_BASE_INPUT = '{workspaceRoot}/tsconfig.base.json';

export const VERSIONLESS_PACKAGE_INPUTS: readonly TaskInputSpec[] = [
  '!{projectRoot}/package.json',
  { json: '{projectRoot}/package.json', excludeFields: ['version'] },
];

export const ROOT_LOCKFILE_EXCLUSIONS: readonly string[] = [
  '!{projectRoot}/bun.lock',
  '!{projectRoot}/bun.lockb',
  '!{projectRoot}/Cargo.lock',
];

export const VERSIONLESS_CRATE_EXCLUSION = '!{projectRoot}/**/Cargo.toml';
export const VERSIONLESS_CRATE_DIGEST_PREFIX = '{projectRoot}/.versionless-crate-manifests/';
export const VERSIONLESS_PRODUCTION_INPUT = 'versionlessProduction';
export const VERSIONLESS_DEFAULT_INPUT = 'versionlessDefault';

export const TIDY_CONFIG_FILES: readonly string[] = ['tidy.json', 'tidy.jsonc', 'tidy.toml'];

/** Flat-config ESLint filenames recognized across workspace target inference, managed files, and validation. */
export const ESLINT_CONFIG_FILES: readonly string[] = [
  'eslint.config.js',
  'eslint.config.mjs',
  'eslint.config.cjs',
  'eslint.config.ts',
  'eslint.config.mts',
  'eslint.config.cts',
];

export const ESLINT_TYPED_CONFIG_FILES: readonly string[] = [
  'eslint.typed.config.js',
  'eslint.typed.config.mjs',
  'eslint.typed.config.cjs',
  'eslint.typed.config.ts',
  'eslint.typed.config.mts',
  'eslint.typed.config.cts',
];

/** Oxlint config filenames recognized across workspace target inference and anti-slop validation. */
export const OXLINT_CONFIG_FILES = ['.oxlintrc.json', 'oxlint.config.ts'] as const;

export const LOCAL_TYPED_LINTER_ENTRY = 'packages/4-devtools/cli/src/lint/cli-entry.ts';

/** Directories only builds write into; a package.json found under one is an output. */
export const BUILD_OUTPUT_SEGMENTS: readonly string[] = ['/node_modules/', '/dist/', '/target/', '/.cache/', '/.nx/'];

export const WRANGLER_CONFIG_FILES: readonly string[] = ['wrangler.jsonc', 'wrangler.json', 'wrangler.toml'];

export const WRANGLER_DEPLOY_INPUTS: readonly TaskInputSpec[] = [
  'default',
  '^default',
  { dependentTasksOutputFiles: '**/*', transitive: false },
];

export const BUILD_OUTPUT_DEPENDENCIES = [
  '*-js',
  '*-web',
  '*-html',
  '*-css',
  '*-android',
  '*-native',
  '*-napi',
  '*-bun',
  '*-wasm',
] as const;

/**
 * The exact inputs an `nx:noop` aggregate takes: none of its project's files and no external dependencies.
 */
export const NOOP_TARGET_INPUTS = [{ externalDependencies: [] as string[] }] as const;

const buildOutputTargetSuffixes = BUILD_OUTPUT_DEPENDENCIES.map((glob) => glob.slice(1));
const CARGO_CROSS_TEST_NAMESPACE = cargoCrossTestTargetName('');

export function isBuildOutputTargetName(name: string): boolean {
  if (name.startsWith('cargo-lint-')) return false;
  return buildOutputTargetSuffixes.some((suffix) => name.endsWith(suffix));
}

export function isTestNamespaceTargetName(name: string): boolean {
  return (
    name === 'test' || name.startsWith('test-') || name.startsWith('test:') || name.startsWith(`${CARGO_TEST_TARGET}-`)
  );
}

export function isTestRunnerTargetName(name: string): boolean {
  return isTestNamespaceTargetName(name) || name.endsWith('-test') || name.startsWith(CARGO_CROSS_TEST_NAMESPACE);
}

/** The semantic kind inference already knows, retained through Nx target merging. */
export type TaskKind = 'build' | 'test';

export function inferredTaskKind(name: string): TaskKind | undefined {
  if (isTestRunnerTargetName(name)) return 'test';
  return name === 'build' || isBuildOutputTargetName(name) ? 'build' : undefined;
}

export const GO_SCAN_SKIP_DIRS: ReadonlySet<string> = new Set([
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

export const TTSC_GO_MOD_HOST = ['github', 'com'].join('.');
export const TTSC_GO_MOD_SPEC = [TTSC_GO_MOD_HOST, 'samchon', 'ttsc', 'packages', 'ttsc'].join('/');
export const TSGO_SHIM_MOD_SPEC = [TTSC_GO_MOD_HOST, 'microsoft', 'typescript-go', 'shim', ''].join('/');

export const TTSC_PRELOAD_SPEC_PATTERN =
  /(?:validation\/bun\/preload|lmao\/bun\/preload|cli\/bun\/preload|\/bun\/preload\.ts|@ttsc\/unplugin)/;

export const TTSC_HOST_TSCONFIG_SKIP_DIRS: ReadonlySet<string> = new Set([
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

export const TTSC_HOST_TSCONFIG_NAMES: ReadonlySet<string> = new Set([
  'tsconfig.test.json',
  'tsconfig.lib.json',
  'tsconfig.json',
]);

export type NapiArchitecture = 'arm64' | 'x64';
export type NapiTargetFamily = 'linux' | 'macos';

export interface NapiPlatform {
  readonly architecture: NapiArchitecture;
  readonly targetFamily: NapiTargetFamily;
  /** Canonical host LLVM ISA equivalence class when detected or specified (e.g. `apple-m5`, `x86-64-v3`). */
  readonly isaClass?: CanonicalIsaClass;
}

export interface NapiTargetConvention extends NapiPlatform {
  readonly outputName: string;
}

/** A host's directory under a package's `dist/bin`, as `@smoothbricks/cowshed`'s launcher names it. */
export const EXECUTABLE_PLATFORM_DIRECTORY: Readonly<
  Record<NapiTargetFamily, Readonly<Record<NapiArchitecture, string>>>
> = {
  linux: { arm64: 'linux-arm64', x64: 'linux-x64' },
  macos: { arm64: 'darwin-arm64', x64: 'darwin-x64' },
};

export const NAPI_TARGET_CONVENTIONS: Readonly<Record<string, NapiTargetConvention>> = {
  'aarch64-apple-darwin': { architecture: 'arm64', outputName: 'darwin-arm64', targetFamily: 'macos' },
  'x86_64-apple-darwin': { architecture: 'x64', outputName: 'darwin-x64', targetFamily: 'macos' },
  'aarch64-unknown-linux-gnu': { architecture: 'arm64', outputName: 'linux-arm64-gnu', targetFamily: 'linux' },
  'x86_64-unknown-linux-gnu': { architecture: 'x64', outputName: 'linux-x64-gnu', targetFamily: 'linux' },
};

export const SCRIPTC_PLATFORMS: readonly (NapiPlatform & { readonly triple: string })[] = [
  { architecture: 'arm64', targetFamily: 'macos', triple: 'aarch64-macos' },
  { architecture: 'x64', targetFamily: 'macos', triple: 'x86_64-macos' },
  { architecture: 'arm64', targetFamily: 'linux', triple: 'aarch64-linux-musl' },
  { architecture: 'x64', targetFamily: 'linux', triple: 'x86_64-linux-musl' },
];

export const LINUX_GLIBC_FLOOR = '2.17';

export type CargoProfile = 'dev' | 'release';
export const CARGO_PROFILE_FLAG: Readonly<Record<CargoProfile, string>> = { dev: '', release: ' --release' };
export const CARGO_PROFILE_OUTPUT_DIR: Readonly<Record<CargoProfile, string>> = { dev: 'debug', release: 'release' };

/**
 * Pure input specification matching Nx's `InputDefinition | string` union without importing `nx/*`.
 */
export type TaskInputSpec =
  | string
  | { input: string; projects: string | string[]; dependencies?: boolean; always?: boolean }
  | { input: string; dependencies: true; always?: boolean }
  | { input: string; always?: boolean }
  | { fileset: string; includeIgnored?: boolean; always?: boolean }
  | { fileset: string; dependencies: true; includeIgnored?: boolean; always?: boolean }
  | { runtime: string }
  | { externalDependencies: string[] }
  | { dependentTasksOutputFiles: string; transitive?: boolean }
  | { env: string }
  | { workingDirectory: 'relative' | 'absolute' }
  | { json: string; excludeFields?: string[]; fields?: string[] };

/**
 * Pure target dependency edge matching Nx's `TargetDependencyConfig | string` union without importing `nx/*`.
 */
export type TaskDependencySpec =
  | string
  | {
      projects?: string[] | string;
      dependencies?: boolean;
      target: string;
      params?: 'ignore' | 'forward';
      options?: 'ignore' | 'forward';
      inputs?: boolean;
      waitFor?: 'started' | 'ready';
      configuration?: string;
    };

export interface RunCommandsOptions {
  command?: string;
  commands?: string[];
  cwd?: string;
  env?: Record<string, string>;
  outputDir?: string;
}

export interface CargoZigbuildOptions {
  target: string;
  manifestPath: string;
  package: string;
  output: string;
  release?: boolean;
}

export interface ShardTimingsTargetOptions {
  cwd: string;
  args: string[];
}

export type TargetOptionsSpec =
  | RunCommandsOptions
  | BoundedExecOptions
  | TypeScriptEmitOptions
  | AllVerdictsOptions
  | ScriptcNativeOptions
  | DevenvToolOptions
  | CargoZigbuildOptions
  | ShardTimingsTargetOptions;

export interface EslintFileSetMetadata {
  readonly command: string;
  readonly files: readonly string[];
}

export interface UngatedTargetMetadata {
  readonly kind: 'ci';
  readonly workflow: string;
}

export type TargetArtifactRole = 'codegen' | 'ts-types' | 'native-lib' | 'wasm' | 'cli-bin';

export interface AuxiliaryTsconfigSpec {
  readonly role: string;
  readonly configFile: string;
  readonly outDir: string;
  readonly artifactRoles: readonly TargetArtifactRole[];
}

export interface AuxiliaryTsconfigInferenceFacts {
  readonly projectRoot: string;
  readonly configs: readonly AuxiliaryTsconfigSpec[];
  readonly hasCargoWasm?: boolean;
  readonly toolchainInputs: readonly TaskInputSpec[];
  readonly compileEnvInputs: readonly TaskInputSpec[];
  readonly extraDependsOn?: readonly TaskDependencySpec[];
  readonly declaredTargetNames?: ReadonlySet<string>;
  readonly claimedOutputPaths?: readonly string[];
}

export interface InferredTargetMetadata {
  artifactRoles?: readonly TargetArtifactRole[];
  platform?: string;
  targetTriple?: string;
  /**
   * Workspace paths the target's command executes (`../../3-compiler/stsc/.bin/stsc lint` executes
   * `packages/3-compiler/stsc/.bin/stsc`). A dependency that builds one of them is a tool of this target: it is built
   * for whichever platform runs the target, and its native output does not bind this target's platform.
   */
  executes?: readonly string[];
  description?: string;
  cargoProducer?: boolean;
  smooTaskKind?: TaskKind;
  eslintFileSet?: EslintFileSetMetadata;
  ungated?: UngatedTargetMetadata;
}

/**
 * Canonical inferred target configuration produced by `@smoothbricks/nx-plugin/inference`.
 * Structurally assignable to Nx's `TargetConfiguration` with zero casts.
 */
export interface InferredTargetConfig<TOptions extends TargetOptionsSpec = TargetOptionsSpec> {
  executor?: string;
  command?: string;
  cache?: boolean;
  continuous?: boolean;
  inputs?: TaskInputSpec[];
  outputs?: string[];
  dependsOn?: TaskDependencySpec[];
  options?: TOptions;
  configurations?: Record<string, Partial<TOptions>>;
  metadata?: InferredTargetMetadata;
}

export type NamedInputsMap = Record<string, TaskInputSpec[]>;

export interface InferredProjectConfig {
  readonly name: string;
  readonly targets: Record<string, InferredTargetConfig>;
  readonly namedInputs?: NamedInputsMap;
}

/** Pure directory entry returned by {@link WorkspaceFs.readdir}. */
export interface WorkspaceDirEntry {
  readonly name: string;
  readonly isDirectory: boolean;
  readonly isFile: boolean;
}

/**
 * Pure workspace-relative filesystem interface injected into inference functions so
 * static compilers and tests can run target inference without `node:fs`.
 * All paths are workspace-relative POSIX paths (using `.` for workspace root).
 */
export interface WorkspaceFs {
  exists(workspaceRelPath: string): boolean;
  readText(workspaceRelPath: string): string;
  readdir(workspaceRelPath: string): readonly WorkspaceDirEntry[];
}

export interface GoModuleDiscovery {
  /** Directory relative to projectRoot ('' or 'plugin'). */
  readonly goDir: '' | 'plugin';
  readonly needsTtscGoWork: boolean;
  readonly referencesNodeModulesTtsc: boolean;
  readonly hasGoTests: boolean;
  readonly usesCgo: boolean;
}

export interface GoTargetInferenceInput {
  readonly projectRoot: string;
  readonly goModule: GoModuleDiscovery;
  readonly pluginInstalled: boolean;
  readonly hasDeclaredTestTarget: boolean;
  readonly hasTestScript: boolean;
  readonly existingTestDependsOn?: readonly TaskDependencySpec[];
  readonly bunLockInput: TaskInputSpec;
}

export interface CargoTargetRef {
  readonly projectName: string;
  readonly targetName: string;
}

export interface CargoPieceSpec {
  readonly targetName: string;
  readonly selector: string;
  readonly partition?: string;
}

export interface CargoSerialGroupSpec {
  readonly group: string;
  readonly filter: string;
  readonly scopeKind: 'workspace' | 'packages';
  readonly memberNames: readonly string[];
  readonly memberDirs: readonly string[];
}

export interface CargoTestReadSpec {
  readonly inputs: readonly TaskInputSpec[];
  readonly dependsOn?: readonly TaskDependencySpec[];
}

export interface CargoPackageReadPlan {
  readonly packageName: string;
  readonly dir: string;
  readonly projectName: string;
  readonly projectRoot: string;
  readonly pieces: readonly CargoPieceSpec[];
  /** Per-crate test inputs & generator edges computed once for the workspace read-plan. */
  readonly reads: CargoTestReadSpec;
}

export interface CargoSerialGroupReadPlan {
  readonly group: CargoSerialGroupSpec;
  readonly reads: CargoTestReadSpec;
}

/**
 * Unified Cargo workspace read-plan shared by root and member target inference:
 * every crate's inputs, pieces, serial groups, and workspace-wide closure inputs
 * are resolved once and fed into pure target builders with zero duplicate walks.
 */
export interface CargoWorkspaceReadPlan {
  readonly projectRoot: string;
  readonly rootProjectName: string;
  readonly packages: readonly CargoPackageReadPlan[];
  readonly serialGroups: readonly CargoSerialGroupReadPlan[];
  /** Unified workspace-wide compile inputs and generator edges (from unioned crate closures + generated reads). */
  readonly workspaceCargoReads: CargoTestReadSpec;
  readonly nextestCodeBoundInput: TaskInputSpec;
}

export interface CargoMemberTargetInferenceInput {
  readonly projectName: string;
  readonly projectRoot: string;
  readonly isCargoWorkspaceRoot: boolean;
  readonly readPlan: CargoWorkspaceReadPlan;
  readonly hasDeclaredTestTarget: boolean;
  readonly hasTestScript: boolean;
  readonly hasExistingTestTarget: boolean;
}

export interface CargoFetchTargetInferenceInput {
  readonly projectRoot: string;
  readonly manifests: readonly string[];
  readonly fetchedRuntimeInput: TaskInputSpec;
}

export interface TypecheckCommandPlan {
  readonly command: (args: string) => string;
  readonly inputs: readonly TaskInputSpec[];
  readonly dependsOn: readonly string[];
}

export interface TsProjectInferenceFacts {
  readonly projectRoot: string;
  readonly hasLibTsconfig: boolean;
  readonly hasTestTsconfig: boolean;
  readonly libOutDir: string | null;
  readonly binOutputs: readonly string[];
  readonly hasCargoWasm: boolean;
  readonly replacesTscJsCommand: boolean;
  readonly selfProduction: TaskInputSpec;
  readonly selfDefault: TaskInputSpec;
  readonly dependencyProduction: TaskInputSpec;
  readonly toolchainInputs: readonly TaskInputSpec[];
  readonly libCheckInputs: readonly TaskInputSpec[];
  readonly testCheckInputs: readonly TaskInputSpec[];
  readonly compileEnvInputs: readonly TaskInputSpec[];
  readonly typecheck: TypecheckCommandPlan;
  readonly testWatchCommand: string | null;
}

export type TidyLintMode = 'none' | 'token' | 'project';
export type NativeTypedLinterKind = 'local-entry' | 'smoo-cli' | null;

export interface LintSubConfigFacts {
  readonly config: string;
  readonly imports: readonly string[];
  readonly scopes: readonly string[];
}

export interface LintCommandFacts {
  readonly projectRoot: string;
  readonly tidyMode: TidyLintMode;
  readonly sourceFiles: readonly string[];
  readonly sourceInputs: readonly string[];
  readonly hasEslintConfig: boolean;
  readonly nativeTypedLinter: NativeTypedLinterKind;
  readonly typedConfig: LintSubConfigFacts | null;
  readonly oxlintConfig: LintSubConfigFacts | null;
  readonly tsconfigInputs: readonly string[];
}

export interface PlannedLintCommands {
  readonly commands: string[];
  readonly inputs: string[];
  readonly tsconfigInputs: string[];
  readonly eslintFileSet: EslintFileSetMetadata | null;
  readonly typed: LintSubConfigFacts | null;
  readonly oxlint: LintSubConfigFacts | null;
  readonly hasLintSources: boolean;
  readonly runsTidy: boolean;
  readonly usesTidyToken: boolean;
}

export interface LintTargetInferenceFacts {
  readonly projectRoot: string;
  readonly validationTargets: readonly string[];
  readonly planned: PlannedLintCommands;
  readonly hasEslintConfig: boolean;
  readonly nativeTypedLinter: NativeTypedLinterKind;
  readonly rootConfigImports: readonly string[];
  readonly selfDefault: TaskInputSpec;
  readonly dependencyProduction: TaskInputSpec;
  readonly checkInputs: readonly TaskInputSpec[];
  readonly tidyPatternsInput: TaskInputSpec | null;
  readonly lintScopeInput: TaskInputSpec | null;
}

export interface TtscHostInferenceFacts {
  readonly projectRoot: string;
  readonly hostConfigInputs: readonly string[];
  readonly hasBunToolchainNamedInput: boolean;
  readonly rootBunLockInput: TaskInputSpec;
  readonly projectBunLockInput: TaskInputSpec;
  readonly pluginInstalled: boolean;
  readonly pluginDependsOn: readonly TaskDependencySpec[];
}

export type PackageExportsValue =
  string | null | readonly PackageExportsValue[] | { readonly [key: string]: PackageExportsValue | undefined };

export interface BuildAggregateFacts {
  readonly declaredTargetNames: readonly string[];
  readonly inferredTargetNames: readonly string[];
  readonly hostPlatform: NapiPlatform | null;
}

export interface TtscHostConfigEntry {
  readonly cwd: string;
  readonly tsconfig: string;
  readonly workspacePath: string;
}

export interface TtscHostDiscoveryPlan {
  readonly ownConfigs: readonly TtscHostConfigEntry[];
  readonly depConfigs: readonly TtscHostConfigEntry[];
  readonly liveDepPackageJsons: readonly string[];
  /** Every workspace package directory the walk reached, in walk order: the package roots a ttsc compile of this project lists. */
  readonly dependencyDirs: readonly string[];
}

export interface TtscPreloadedTestBinding {
  readonly name: string;
  readonly effectiveCwd: string;
}

export interface DeclaredNativeTestOptions {
  readonly nativeTest: NativeTestOptions;
  readonly command?: string;
  readonly cwd?: string;
  readonly env?: Readonly<Record<string, string>>;
  readonly parallelism?: number;
  readonly idleTimeoutMs?: number;
  readonly timeoutMs?: number;
  readonly cpuActiveTimeoutMs?: number;
  readonly killAfterMs?: number;
  readonly exclusive?: boolean;
  readonly forwardAllArgs?: boolean;
  readonly args?: string | readonly string[];
  readonly templateClones?: boolean;
}

export interface DeclaredTargetOptionFacts {
  readonly command?: string;
  readonly commands?: readonly string[];
  readonly args?: string | readonly string[];
  readonly cwd?: string;
  readonly tsConfig?: string;
  readonly env?: Readonly<Record<string, string>>;
  readonly hasNativeTest?: boolean;
  readonly nativeTest?: NativeTestOptions;
  readonly malformedNativeTest?: boolean;
  readonly malformedCwd?: boolean;
  readonly hasIdleTimeout?: boolean;
  readonly hasNapiDebugEnv?: boolean;
}

export interface DeclaredTargetFacts {
  readonly platform?: string;
  readonly executor?: string;
  readonly command?: string;
  readonly dependsOn?: readonly TaskDependencySpec[];
  readonly inputs?: readonly TaskInputSpec[];
  readonly hasDeclaredInputs?: boolean;
  readonly options?: DeclaredTargetOptionFacts;
  readonly nativeTestOptions?: DeclaredNativeTestOptions;
  readonly configurations?: Readonly<Record<string, DeclaredTargetOptionFacts>>;
  /** Declared `outputs`: a native build declares what it leaves behind. */
  readonly outputs?: readonly string[];
  /** The triple a native executor builds for (`cargo-zigbuild` `target`, `scriptc-native` `triple`). */
  readonly nativeTriple?: string;
}

export interface CargoTargetFinalizationFacts {
  readonly projectName: string;
  readonly projectRoot: string;
  readonly frozenCargoManifests: readonly string[];
  readonly cargoFetchedRuntimeInput: TaskInputSpec | null;
  readonly cargoWorkspaceRootProjectName: string | null;
  readonly pluginInstalled: boolean;
  readonly hasCargoSourcesUnder: (lockDirectory: string) => boolean;
  readonly resolveLockDirectory: (rawCwd: string, targetName: string) => string;
}

export interface ProjectNamedInputsFacts {
  readonly projectRoot: string;
  readonly packageJsonPath?: string;
  readonly targets: Readonly<Record<string, InferredTargetConfig>>;
  readonly declaredTargetNames: readonly string[];
  readonly declaredTypecheck: DeclaredTargetFacts | undefined;
  readonly projectBunLockInput: TaskInputSpec;
  readonly typecheckCompilerInputs: readonly TaskInputSpec[];
  readonly versionlessProjectInputs: readonly TaskInputSpec[] | null;
  readonly hasGoModule: boolean;
  readonly cargoClosureInputs: readonly TaskInputSpec[] | null;
  readonly crateClosureNamedInputs?: Readonly<Record<string, readonly TaskInputSpec[]>>;
}

export interface FinalizeProjectInferenceFacts {
  readonly platforms?: readonly string[];
  readonly projectName: string;
  readonly projectRoot: string;
  readonly packageName?: string;
  readonly packageJsonPath?: string;
  readonly pluginProjectName?: string;
  readonly procinfoDependsOn?: readonly TaskDependencySpec[];
  readonly cargoWorkspaceProjectRoot?: string | null;
  readonly pluginNextestConfigInput?: TaskInputSpec;
  readonly targets: Record<string, InferredTargetConfig>;
  readonly declaredTargets: Readonly<Record<string, DeclaredTargetFacts>>;
  readonly hostPlatform: NapiPlatform | null;
  readonly hasLibTsconfig: boolean;
  readonly hasOrdinaryBuildOutputTarget: boolean;
  readonly typecheckDependsOn: readonly string[];
  readonly typecheckCompilerInputs: readonly TaskInputSpec[];
  readonly cargo: CargoTargetFinalizationFacts;
  readonly ttscPreloadedTests: readonly TtscPreloadedTestBinding[];
  readonly ttscHostTarget: InferredTargetConfig | null;
  /** The Nx projects of {@link TtscHostDiscoveryPlan.dependencyDirs}, empty when the project has no preloaded test. */
  readonly ttscDependencyProjects: readonly string[];
  readonly hasGoModule: boolean;
  readonly projectBunLockInput: TaskInputSpec;
  readonly versionlessProjectInputs: readonly TaskInputSpec[] | null;
  readonly cargoClosureInputs: readonly TaskInputSpec[] | null;
  readonly crateClosureNamedInputs?: Readonly<Record<string, readonly TaskInputSpec[]>>;
}

export interface FinalizedProjectInference {
  readonly targets: Record<string, InferredTargetConfig>;
  readonly namedInputs: NamedInputsMap;
  readonly referencedCargoLockDirectories: string[];
}

export interface HostNativeTargetFacts {
  readonly declaredTargetNames: readonly string[];
  readonly inferredTargetNames: readonly string[];
  readonly hostPlatform: NapiPlatform | null;
  readonly hasCargoNapi: boolean;
}
