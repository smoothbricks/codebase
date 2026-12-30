/**
 * Canonical, runtime-free target inference planners shared by `@smoothbricks/nx-plugin`
 * and downstream consumers (including static TypeScript compilers resolving the `"scriptc"`
 * export condition).
 *
 * Every function in this module is pure: zero `@nx/devkit`, `nx/*`, `node:*`, `typia`, or
 * external runtime dependencies. Filesystem queries go through the injected {@link WorkspaceFs}
 * interface so host plugins, static compilers, and unit tests all run the exact same logic.
 */

import { runnerDemand } from '@smoothbricks/exec-schedule/runner-sizing';
type CargoCrateArchiveSlice = {
  readonly id: string;
  readonly lib: boolean;
  readonly bins: boolean;
  readonly tests: readonly string[];
};
import {
  ALL_VERDICTS_EXECUTOR,
  type AllVerdictsOptions,
  archiveRunnerPlatform,
  type AuxiliaryTsconfigInferenceFacts,
  type AuxiliaryTsconfigSpec,
  BOUNDED_EXEC_EXECUTOR,
  BOUNDED_TEST_IDLE_TIMEOUT_MS,
  BOUNDED_TEST_KILL_AFTER_MS,
  boundedCommand,
  BUILD_OUTPUT_SEGMENTS,
  type BuildAggregateFacts,
  BUN_LOCK_SCOPE_NAMED_INPUT,
  type CanonicalIsaClass,
  CARGO_CLOSURE_INPUT,
  CARGO_CROSS_LINT_COMMAND,
  CARGO_CROSS_LINT_TARGET,
  CARGO_FETCH_TARGET,
  CARGO_INPUTS,
  CARGO_LINT_CLIPPY_COMMAND,
  CARGO_LOCK_NODE_PREFIX,
  CARGO_PRODUCER_METADATA,
  CARGO_TEST_GROUP_PREFIX,
  CARGO_TEST_TARGET,
  CARGO_TOOLCHAIN_NAMED_INPUT,
  CARGO_ZIGBUILD_EXECUTOR,
  cargoCrossLintClippyCommand,
  cargoCrossLintPackageTargetName,
  cargoCrossTestArchiveFile,
  cargoCrossTestArchiveTargetName,
  cargoCrossTestCrateArchiveTargetName,
  cargoCrossTestCrateTargetName,
  cargoCrossTestTargetName,
  cargoFetchCommand,
  type CargoFetchTargetInferenceInput,
  cargoFrozen,
  cargoLintClippyCommand,
  cargoLintFmtCommand,
  cargoLintPackageTargetName,
  type CargoMemberTargetInferenceInput,
  type CargoPieceSpec,
  cargoRuntimeInput,
  type CargoSerialGroupSpec,
  type CargoTargetFinalizationFacts,
  type CargoTargetRef,
  type CargoTestReadSpec,
  cargoToolchainInputs,
  type CargoWorkspaceReadPlan,
  type DeclaredNativeTestOptions,
  type DeclaredTargetFacts,
  type DeclaredTargetOptionFacts,
  defaultPortableTargetCpu,
  ESLINT_CONFIG_FILES,
  ESLINT_SOURCES_TOKEN,
  ESLINT_TYPED_CONFIG_FILES,
  fileHashInput,
  type FinalizedProjectInference,
  type FinalizeProjectInferenceFacts,
  formatTargetPlatform,
  GO_SCAN_SKIP_DIRS,
  GO_TOOLCHAIN_NAMED_INPUT,
  goCrossTestBuildTargetName,
  type GoModuleDiscovery,
  type GoTargetInferenceInput,
  goToolchainInputs,
  type HostNativeTargetFacts,
  type InferredTargetConfig,
  inferredTaskKind,
  isaTierRank,
  isaTierSuffix,
  isBuildOutputTargetName,
  isPlatformCompatible,
  isTestNamespaceTargetName,
  isTestRunnerTargetName,
  LINT_BUN_ENV,
  LINT_BUN_INPUT,
  type LintCommandFacts,
  type LintTargetInferenceFacts,
  LOCAL_TYPED_LINTER_ENTRY,
  MUTATION_TIMEOUT_MS,
  type NamedInputsMap,
  type NapiPlatform,
  type NativeBoundedExecOptions,
  type NativeTestOptions,
  NEXTEST_REPO_CONFIG_PATH,
  OXLINT_CONFIG_FILES,
  type PackageExportsValue,
  parseTargetNamePlatform,
  type PlannedLintCommands,
  PLUGIN_NEXTEST_CONFIG_PATH,
  PLUGIN_PACKAGE,
  type ProjectNamedInputsFacts,
  resolveTargetPlatform,
  type RunCommandsOptions,
  runsFrozenCargo,
  runtimeInput,
  SCRIPTC_NATIVE_EXECUTOR,
  type TargetArtifactRole,
  type TargetOptionsSpec,
  type TaskDependencySpec,
  type TaskInputSpec,
  TIDY_CONFIG_FILES,
  TIDY_ENV,
  TIDY_INPUT,
  TIDY_SOURCES_TOKEN,
  TSGO_SHIM_MOD_SPEC,
  type TsProjectInferenceFacts,
  TTSC_GO_MOD_SPEC,
  TTSC_HOST_TSCONFIG_NAMES,
  TTSC_HOST_TSCONFIG_SKIP_DIRS,
  TTSC_PRELOAD_SPEC_PATTERN,
  type TtscHostConfigEntry,
  type TtscHostDiscoveryPlan,
  type TtscHostInferenceFacts,
  type TtscPreloadedTestBinding,
  TYPECHECK_COMPILER_ENV,
  TYPECHECK_COMPILER_INPUT,
  TYPECHECK_COMPILER_NAMED_INPUT,
  TYPESCRIPT_EMIT_EXECUTOR,
  UNRESOLVED_CARGO_LOCK_INPUT,
  VERSIONLESS_DEFAULT_INPUT,
  VERSIONLESS_PRODUCTION_INPUT,
  type WorkspaceFs,
} from './model.js';

/** Pure POSIX path normalization matching `node:path.posix.normalize` (never rewrites literal backslashes). */
export function posixNormalize(input: string): string {
  if (input === '') return '.';
  const isAbsolute = input.startsWith('/');
  const trailingSlash = input.length > 1 && input.endsWith('/');
  const parts = input.split('/');
  const stack: string[] = [];
  for (const part of parts) {
    if (part === '' || part === '.') continue;
    if (part === '..') {
      if (stack.length > 0 && stack[stack.length - 1] !== '..') {
        stack.pop();
      } else if (!isAbsolute) {
        stack.push('..');
      }
    } else {
      stack.push(part);
    }
  }
  const joined = stack.join('/');
  if (isAbsolute) {
    return joined === '' ? '/' : `/${joined}${trailingSlash ? '/' : ''}`;
  }
  if (joined === '') {
    return trailingSlash ? './' : '.';
  }
  return `${joined}${trailingSlash ? '/' : ''}`;
}

/** Pure POSIX path join matching `node:path.posix.join`. */
export function posixJoin(...segments: readonly string[]): string {
  const nonEmpty = segments.filter((segment) => segment.length > 0);
  if (nonEmpty.length === 0) return '.';
  return posixNormalize(nonEmpty.join('/'));
}

/** Pure POSIX dirname matching `node:path.posix.dirname` (preserves literal backslashes and internal separators). */
export function posixDirname(input: string): string {
  if (input.length === 0) return '.';
  const hasRoot = input.charCodeAt(0) === 47;
  let end = -1;
  let matchedSlash = true;
  for (let i = input.length - 1; i >= 1; i -= 1) {
    if (input.charCodeAt(i) === 47) {
      if (!matchedSlash) {
        end = i;
        break;
      }
    } else {
      matchedSlash = false;
    }
  }
  if (end === -1) return hasRoot ? '/' : '.';
  if (hasRoot && end === 1) return '//';
  return input.slice(0, end);
}

/** Pure POSIX relative path computation matching `node:path.posix.relative` for workspace-relative or absolute paths. */
export function posixRelative(from: string, to: string): string {
  const fromNorm = posixNormalize(from).replace(/\/$/, '');
  const toNorm = posixNormalize(to).replace(/\/$/, '');
  if (fromNorm === toNorm) return '';
  const fromParts = fromNorm === '.' || fromNorm === '/' ? [] : fromNorm.split('/').filter((part) => part !== '');
  const toParts = toNorm === '.' || toNorm === '/' ? [] : toNorm.split('/').filter((part) => part !== '');
  let common = 0;
  while (common < fromParts.length && common < toParts.length && fromParts[common] === toParts[common]) {
    common += 1;
  }
  const ups: string[] = [];
  for (let index = common; index < fromParts.length; index += 1) {
    ups.push('..');
  }
  return [...ups, ...toParts.slice(common)].join('/');
}

/** Single-quote a POSIX shell argument safely. */
export function shellSingleQuote(value: string): string {
  return `'${value.replaceAll("'", "'\"'\"'")}'`;
}

export function isManagedPackageJsonSource(packageJsonPath: string): boolean {
  const normalized = packageJsonPath.replaceAll('\\', '/');
  return normalized.includes('/managed/raw/') || normalized.includes('/managed/templates/');
}

export function isBuildOutputPackageJson(packageJsonPath: string): boolean {
  const normalized = `/${packageJsonPath.replaceAll('\\', '/')}`;
  return BUILD_OUTPUT_SEGMENTS.some((segment) => normalized.includes(segment));
}

export function resolveHostPlatform(
  platform: string,
  architecture: string,
  isaClass?: CanonicalIsaClass,
): NapiPlatform | null {
  const targetFamily = platform === 'darwin' ? 'macos' : platform === 'linux' ? 'linux' : null;
  const targetArchitecture = architecture === 'arm64' ? 'arm64' : architecture === 'x64' ? 'x64' : null;
  return targetFamily !== null && targetArchitecture !== null
    ? {
        architecture: targetArchitecture,
        targetFamily,
        ...(isaClass === undefined ? {} : { isaClass }),
      }
    : null;
}

/** The platform tag of a host, as targets and workers name it. */
export function hostPlatformTag(host: NapiPlatform): string {
  return `${host.targetFamily === 'macos' ? 'darwin' : 'linux'}-${host.architecture}`;
}

/** What a native build reads to know where its output runs; the command and the executor's triple. */
export interface NativeBuildFacts {
  readonly executor?: string;
  readonly command?: string;
  readonly triple?: string;
}

const CARGO_NATIVE_BUILD =
  /(?:^|\s)cargo(?:\s+\+\S+)?\s+(?:build|rustc|zigbuild)(?:\s|$)|(?:^|\s)cargo-zigbuild\s+build(?:\s|$)/u;
const STSC_NATIVE_BUILD = /(?:^|[\s/])(?:stsc|scriptc)\s+build(?:\s|$)/u;
const GO_NATIVE_BUILD = /(?:^|\s)go\s+build(?:\s|$)/u;
const BUN_COMPILE = /(?:^|\s)bun\s+build\s(?:.*\s)?--compile(?:\s|=|$)/u;

function flagValue(segment: string, flag: string): string | undefined {
  const match = new RegExp(`(?:^|\\s)${flag}(?:=|\\s+)(\\S+)`, 'u').exec(segment);
  return match?.[1];
}

/** The platform a target triple's binaries run on; a WebAssembly triple is portable. */
function triplePlatform(triple: string, host: string): string | undefined {
  if (triple.includes('$')) return host;
  return triple.startsWith('wasm') ? undefined : archiveRunnerPlatform(triple);
}

function segmentNativePlatform(segment: string, host: string): string | undefined {
  if (CARGO_NATIVE_BUILD.test(segment)) {
    const triple = flagValue(segment, '--target');
    return triple === undefined ? host : triplePlatform(triple, host);
  }
  if (STSC_NATIVE_BUILD.test(segment)) {
    const emit = flagValue(segment, '--emit');
    if (emit === 'wasm' || emit === 'js') return undefined;
    const triple = flagValue(segment, '--target') ?? /(?:^|\s)SCRIPTC_TARGET=(\S+)/u.exec(segment)?.[1];
    return triple === undefined ? host : triplePlatform(triple, host);
  }
  if (GO_NATIVE_BUILD.test(segment)) {
    const goos = /(?:^|\s)GOOS=(\S+)/u.exec(segment)?.[1];
    const goarch = /(?:^|\s)GOARCH=(\S+)/u.exec(segment)?.[1];
    if (goos === undefined && goarch === undefined) return host;
    if (goos === 'js' || goos === 'wasip1') return undefined;
    const [hostOs, hostArch] = host.split('-');
    return `${goos ?? hostOs}-${goarch === undefined ? hostArch : goarch === 'amd64' ? 'x64' : goarch}`;
  }
  if (BUN_COMPILE.test(segment)) {
    const target = flagValue(segment, '--target');
    return target?.startsWith('bun-') ? target.slice('bun-'.length).replace(/-(?:baseline|modern|musl)$/u, '') : host;
  }
  return undefined;
}

/**
 * What a target's outputs are for when it builds native code: the triple its build names, else
 * the platform of the host this graph is inferred on. `undefined` when it builds no native output
 * (a command that compiles nothing native); a triple computed at run time may be the host's.
 * Ask it only for a target that declares outputs: one that leaves none produces nothing OS-native.
 * A host-native part binds the whole output to the host; outputs for two named foreign platforms
 * from one command are refused: one target, one platform.
 */
export function nativeOutputPlatform(facts: NativeBuildFacts, host: string): string | undefined {
  if (facts.executor === CARGO_ZIGBUILD_EXECUTOR || facts.executor === SCRIPTC_NATIVE_EXECUTOR) {
    return facts.triple === undefined ? host : triplePlatform(facts.triple, host);
  }
  if (facts.command === undefined) return undefined;
  const platforms = new Set<string>();
  for (const segment of facts.command.split(/&&|\|\||;|\n/u)) {
    const named = segmentNativePlatform(segment.trim(), host);
    if (named !== undefined) platforms.add(named);
  }
  // Foreign outputs are the same wherever they are cross-built; a host-native one is not.
  if (platforms.has(host)) return host;
  if (platforms.size <= 1) {
    for (const platform of platforms) return platform;
    return undefined;
  }
  throw new Error(
    `builds native outputs for ${[...platforms].sort().join(' and ')}; split it into one target per platform`,
  );
}

/**
 * The workspace paths a command executes: each step's program when it names a path inside the workspace, resolved
 * from `cwd` (workspace-relative). A command whose steps run no workspace path (a profile tool, a `sh scripts/x.sh`
 * wrapper whose own steps are hidden) executes none.
 */
export function executedWorkspacePaths(command: string, cwd: string): string[] {
  const executed: string[] = [];
  for (const segment of command.split(/&&|\|\||;|\n/u)) {
    const program = segment
      .trim()
      .split(/\s+/u)
      .find((word) => !/^[A-Za-z_][A-Za-z0-9_]*=/u.test(word));
    const path = (program ?? '').replace(/^['"]|['"]$/gu, '');
    if (!path.includes('/') || path.startsWith('/') || path.includes('$')) continue;
    const resolved = posixJoin(cwd, path);
    if (!resolved.startsWith('../') && !executed.includes(resolved)) executed.push(resolved);
  }
  return executed;
}

export function sameHostPlatform(left: NapiPlatform, right: NapiPlatform | null): boolean {
  return left.architecture === right?.architecture && left.targetFamily === right?.targetFamily;
}

/** The scriptc target writing `platform`'s executables; explicit non-baseline ISA tiers append `-<tier>`. */
export function scriptcTargetName(platform: NapiPlatform, isaClass?: CanonicalIsaClass): string {
  const tier = isaTierSuffix(isaClass ?? platform.isaClass);
  const base = `scriptc-${platform.architecture}-${platform.targetFamily}`;
  return tier === '' ? base : `${base}-${tier}`;
}

/**
 * Resolve host-native targets for local dev/CLI builds (`cli-native`, `scriptc-native`, `build`).
 * Resolves `"host"` strictly to ONE concrete target per prefix (e.g. `cli-arm64-macos-m5` on M5 Max,
 * falling back to portable `cli-arm64-macos` when no matching ISA tier exists — never compiling
 * both `m1` and `m5` during local dev).
 */
export function inferHostPlatformTargetNames(
  targetNames: Iterable<string>,
  hostPlatform: NapiPlatform | null,
): string[] {
  if (hostPlatform === null) return [];
  const hostOs = hostPlatform.targetFamily === 'macos' ? 'darwin' : 'linux';
  const hostBase = `${hostOs}-${hostPlatform.architecture}`;
  const hostIsa = hostPlatform.isaClass ?? defaultPortableTargetCpu(hostBase);
  const hostCanonical = formatTargetPlatform(hostBase, hostIsa);

  const byPrefix = new Map<string, Array<{ readonly name: string; readonly isa: CanonicalIsaClass }>>();
  for (const name of new Set(targetNames)) {
    const parsed = parseTargetNamePlatform(name);
    if (
      parsed === null ||
      parsed.targetFamily !== hostPlatform.targetFamily ||
      parsed.arch !== hostPlatform.architecture
    ) {
      continue;
    }
    const targetIsa = parsed.isaClass ?? defaultPortableTargetCpu(hostBase);
    const targetCanonical = formatTargetPlatform(hostBase, targetIsa);
    if (!isPlatformCompatible(hostCanonical, targetCanonical)) {
      continue;
    }
    const group = byPrefix.get(parsed.prefix) ?? [];
    group.push({ name, isa: targetIsa });
    byPrefix.set(parsed.prefix, group);
  }

  const chosen: string[] = [];
  for (const candidates of byPrefix.values()) {
    candidates.sort((left, right) => {
      const leftExact = left.isa === hostIsa ? 1 : 0;
      const rightExact = right.isa === hostIsa ? 1 : 0;
      if (leftExact !== rightExact) return rightExact - leftExact;
      const rankDiff = isaTierRank(right.isa) - isaTierRank(left.isa);
      if (rankDiff !== 0) return rankDiff;
      return left.name.localeCompare(right.name);
    });
    const best = candidates[0];
    if (best !== undefined) chosen.push(best.name);
  }
  return chosen.sort();
}

export function inferBuildOutputTargetNames(targetNames: Iterable<string>): string[] {
  return [...new Set(targetNames)]
    .filter((name) => isBuildOutputTargetName(name) && !isTestRunnerTargetName(name))
    .sort();
}

/**
 * Canonical `bounded-exec` progress-bound defaults for test targets (idle timeout + kill grace).
 */
export function boundedTestDefaults(): { readonly idleTimeoutMs: number; readonly killAfterMs: number } {
  return {
    idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
    killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
  };
}

/**
 * Canonical `bounded-exec` wall-clock timeout defaults for non-test bounded commands.
 */
export function boundedTimeoutDefaults(timeoutMs: number): {
  readonly timeoutMs: number;
  readonly killAfterMs: number;
} {
  return {
    timeoutMs,
    killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
  };
}

export function typecheckCommand(args: string): string {
  return `"\${${TYPECHECK_COMPILER_ENV}:?is unset, enter the devenv shell (devenv.smoo.nix builds the typecheck compiler)}" ${args}`;
}

export function lintBunCommand(args: string): string {
  return `"\${${LINT_BUN_ENV}:?is unset, enter the devenv shell (devenv.smoo.nix fetches the lint Bun)}" ${args}`;
}

export function tidyCommand(args: string): string {
  return `"\${${TIDY_ENV}:?is unset, enter the devenv shell (devenv.smoo.nix fetches tidy)}" ${args}`;
}

/**
 * The files `cargo-fetch` reads: manifests, lockfiles, and `.cargo/config.toml` excluding `target/`.
 */
export function cargoFetchInputs(projectRoot: string): string[] {
  const base = projectRoot === '.' ? '{workspaceRoot}' : '{projectRoot}';
  return [`${base}/**/Cargo.toml`, `${base}/**/Cargo.lock`, `${base}/**/.cargo/config.toml`, `!${base}/**/target/**`];
}

/**
 * Extra Cargo tool version subcommands appended to `rustc -vV && cargo -V` for runtime hashing.
 */
export function cargoRuntimeVersionSuffix(targetName: string, commandText: string): string {
  if (targetName.startsWith('cargo-lint')) {
    const isCross = targetName === CARGO_CROSS_LINT_TARGET || targetName.startsWith(`${CARGO_CROSS_LINT_TARGET}-`);
    return ` && cargo clippy -V${isCross ? '' : ' && cargo fmt --version'}`;
  }
  if (commandText.includes('nextest ')) {
    return ' && cargo nextest --version';
  }
  if (commandText.includes('mutants ')) {
    return ' && cargo mutants --version';
  }
  return '';
}

export function inferTypescriptOutputs(outDir: string | null): string[] {
  return outDir === null
    ? ['{projectRoot}/dist/**/*.{js,cjs,mjs,jsx,d.ts,d.cts,d.mts}{,.map}']
    : [`{projectRoot}/${outDir}/`];
}

export function typescriptEmitWrites(outDir: string | null, filePath: string): boolean {
  const emitted = posixNormalize(filePath.replaceAll('\\', '/'));
  return outDir === null
    ? emitted.startsWith('dist/') && /\.(?:[cm]?js|jsx)$/.test(emitted)
    : emitted.startsWith(`${outDir}/`);
}

export function parseEnvPrefixedCommand(command: string): { command: string; envPrefix: string } {
  const match = /^(?:\s*[A-Za-z_][A-Za-z0-9_]*=(?:"[^"]*"|'[^']*'|\S+)\s+)+/.exec(command);
  if (!match?.[0]) {
    return { command, envPrefix: '' };
  }
  return { command: command.slice(match[0].length), envPrefix: match[0] };
}

export function watchCommandFromTestCommand(command: string): string | null {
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

/**
 * Infer canonical TypeScript emit, typecheck, test-typecheck, and watch targets from pure project facts.
 */
export function inferTypescriptTargets(facts: TsProjectInferenceFacts): {
  readonly targets: Record<string, InferredTargetConfig>;
  readonly validationTargets: string[];
} {
  const targets: Record<string, InferredTargetConfig> = {};
  const validationTargets: string[] = [];

  if (facts.hasLibTsconfig) {
    const executableOutputs = facts.binOutputs.filter((bin) => typescriptEmitWrites(facts.libOutDir, bin));
    targets['tsc-js'] = {
      executor: TYPESCRIPT_EMIT_EXECUTOR,
      cache: true,
      inputs: [
        'production',
        '^production',
        ...facts.toolchainInputs,
        TYPECHECK_COMPILER_INPUT,
        ...facts.compileEnvInputs,
        '{projectRoot}/tsconfig.lib.json',
      ],
      outputs: inferTypescriptOutputs(facts.libOutDir),
      dependsOn: ['^*-js', ...(facts.hasCargoWasm ? ['cargo-wasm'] : [])],
      options: {
        ...(executableOutputs.length > 0 ? { executableOutputs } : {}),
        tsConfig: 'tsconfig.lib.json',
        cwd: facts.projectRoot,
      },
    };
    targets.typecheck = facts.replacesTscJsCommand
      ? {
          executor: 'nx:run-commands',
          cache: true,
          inputs: [
            facts.selfProduction,
            facts.dependencyProduction,
            ...facts.libCheckInputs,
            ...facts.typecheck.inputs,
            '{projectRoot}/tsconfig.lib.json',
          ],
          outputs: [],
          dependsOn: ['^*-js', ...(facts.hasCargoWasm ? ['cargo-wasm'] : []), ...facts.typecheck.dependsOn],
          options: {
            command: facts.typecheck.command('-p tsconfig.lib.json --noEmit'),
            cwd: facts.projectRoot,
          },
        }
      : {
          executor: 'nx:noop',
          inputs: [],
          dependsOn: ['tsc-js'],
        };
  }

  if (facts.hasTestTsconfig) {
    targets['typecheck-tests'] = {
      executor: 'nx:run-commands',
      cache: true,
      inputs: [
        facts.selfDefault,
        facts.dependencyProduction,
        ...facts.testCheckInputs,
        ...facts.typecheck.inputs,
        '{projectRoot}/tsconfig.test.json',
      ],
      dependsOn: ['^*-js', ...(facts.hasCargoWasm ? ['cargo-wasm'] : []), 'typecheck', ...facts.typecheck.dependsOn],
      options: {
        command: facts.typecheck.command('-p tsconfig.test.json --noEmit'),
        cwd: facts.projectRoot,
      },
    };
    targets['typecheck-tests:watch'] = {
      executor: 'nx:run-commands',
      continuous: true,
      options: {
        command: facts.typecheck.command('-p tsconfig.test.json --noEmit --watch'),
        cwd: facts.projectRoot,
      },
    };
    if (facts.testWatchCommand !== null) {
      targets['test-watch'] = {
        executor: 'nx:run-commands',
        continuous: true,
        dependsOn: ['typecheck-tests'],
        options: {
          command: facts.testWatchCommand,
          cwd: facts.projectRoot,
        },
      };
    }
    validationTargets.push('typecheck-tests');
  } else if (facts.hasLibTsconfig) {
    validationTargets.push('typecheck');
  }

  return { targets, validationTargets };
}

const RESERVED_AUXILIARY_TSCONFIG_ROLES: ReadonlySet<string> = new Set([
  'lib',
  'test',
  'tests',
  'spec',
  'typecheck',
  'eslint',
  'base',
]);

const CODEGEN_TSCONFIG_ROLE_RE =
  /^(?:.*[-_.])?(?:manifest|validator|validators|codegen|schema|gen|generated)(?:[-_.].*)?$/i;

function stripJsoncForTsconfig(raw: string): string {
  let out = '';
  let inString = false;
  let escape = false;
  let i = 0;
  while (i < raw.length) {
    const ch = raw.charAt(i);
    if (inString) {
      out += ch;
      if (escape) {
        escape = false;
      } else if (ch === '\\') {
        escape = true;
      } else if (ch === '"') {
        inString = false;
      }
      i++;
      continue;
    }
    if (ch === '"') {
      inString = true;
      out += ch;
      i++;
      continue;
    }
    if (ch === '/' && raw.charAt(i + 1) === '/') {
      i += 2;
      while (i < raw.length && raw.charAt(i) !== '\n') i++;
      continue;
    }
    if (ch === '/' && raw.charAt(i + 1) === '*') {
      i += 2;
      while (i < raw.length && !(raw.charAt(i) === '*' && raw.charAt(i + 1) === '/')) i++;
      i += 2;
      continue;
    }
    out += ch;
    i++;
  }
  return out.replace(/,(\s*[}\]])/g, '$1');
}

interface ParsedAuxiliaryTsconfig {
  readonly outDir: string;
}

function parseAuxiliaryTsconfig(rawJson: string): ParsedAuxiliaryTsconfig | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(stripJsoncForTsconfig(rawJson));
  } catch {
    return null;
  }
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) return null;
  const compilerOptions: unknown = Reflect.get(parsed, 'compilerOptions');
  if (compilerOptions === null || typeof compilerOptions !== 'object' || Array.isArray(compilerOptions)) {
    return null;
  }
  if (Reflect.get(compilerOptions, 'noEmit') === true) return null;
  const rawOutDir: unknown = Reflect.get(compilerOptions, 'outDir');
  if (typeof rawOutDir !== 'string' || rawOutDir.trim().length === 0) return null;
  const normalized = posixNormalize(rawOutDir.trim().replaceAll('\\', '/')).replace(/\/$/, '');
  if (
    normalized.length === 0 ||
    normalized === '.' ||
    normalized === '..' ||
    normalized.startsWith('../') ||
    normalized.startsWith('/')
  ) {
    return null;
  }
  return { outDir: normalized };
}

/**
 * Infer artifact roles for an auxiliary `tsconfig.<role>.json` emit target.
 */
export function inferAuxiliaryTsconfigArtifactRoles(role: string): readonly TargetArtifactRole[] {
  return CODEGEN_TSCONFIG_ROLE_RE.test(role) ? ['ts-types', 'codegen'] : ['ts-types'];
}

/**
 * Discover auxiliary emit `tsconfig.<role>.json` files under `projectRoot` via {@link WorkspaceFs}.
 * Skips reserved roles (`lib`, `test`, `spec`, `typecheck`, `eslint`, `base`), any config in
 * `excludeFiles` (such as the active `libTsconfigFile`), `noEmit: true` configs, and configs
 * without a safe project-local `compilerOptions.outDir`.
 */
export function discoverAuxiliaryTsconfigsFromFs(
  fs: WorkspaceFs,
  projectRoot: string,
  excludeFiles: readonly string[] = [],
  knownFiles?: readonly string[],
): AuxiliaryTsconfigSpec[] {
  let entries: readonly { readonly name: string; readonly isFile: boolean }[];
  if (knownFiles !== undefined) {
    entries = knownFiles.map((name) => ({ name, isFile: true }));
  } else {
    try {
      entries = fs.readdir(projectRoot);
    } catch {
      return [];
    }
  }
  const excluded = new Set(excludeFiles);
  const specs: AuxiliaryTsconfigSpec[] = [];
  for (const entry of entries) {
    if (!entry.isFile) continue;
    if (excluded.has(entry.name)) continue;
    const match = /^tsconfig\.([A-Za-z0-9._-]+)\.json$/.exec(entry.name);
    const role = match?.[1];
    if (role === undefined || RESERVED_AUXILIARY_TSCONFIG_ROLES.has(role)) continue;
    let rawText: string;
    try {
      rawText = fs.readText(posixJoin(projectRoot, entry.name));
    } catch {
      continue;
    }
    const parsedTsconfig = parseAuxiliaryTsconfig(rawText);
    if (parsedTsconfig === null) continue;
    specs.push({
      role,
      configFile: entry.name,
      outDir: parsedTsconfig.outDir,
      artifactRoles: inferAuxiliaryTsconfigArtifactRoles(role),
    });
  }
  specs.sort((a, b) => a.role.localeCompare(b.role));
  return specs;
}

interface NormalizedOutputPrefix {
  readonly prefix: string;
}

function parseProjectOutputPrefix(
  projectRoot: string,
  rawOutput: string,
  outputDir?: string,
): NormalizedOutputPrefix | null {
  const trimmed = rawOutput.trim();
  if (trimmed.length === 0 || trimmed.startsWith('!')) return null;
  let value = trimmed.replaceAll('\\', '/');
  if (outputDir !== undefined) {
    const normOutDir = outputDir.trim().replaceAll('\\', '/').replace(/\/$/, '');
    value = value.replaceAll('{options.outputDir}', normOutDir);
  }
  const normalizedRoot = posixNormalize(projectRoot.replaceAll('\\', '/')).replace(/\/$/, '');
  if (value === '{projectRoot}') return null;
  if (value.startsWith('{projectRoot}/')) {
    value = value.slice('{projectRoot}/'.length);
  } else if (value.startsWith('{workspaceRoot}/')) {
    value = value.slice('{workspaceRoot}/'.length);
    if (normalizedRoot !== '.' && normalizedRoot.length > 0) {
      if (value === normalizedRoot) return null;
      if (!value.startsWith(`${normalizedRoot}/`)) return null;
      value = value.slice(normalizedRoot.length + 1);
    }
  }
  const metaIdx = value.search(/[*?[{]/);
  if (metaIdx !== -1) {
    value = value.slice(0, metaIdx);
  }
  const normalized = posixNormalize(value).replace(/\/$/, '');
  if (
    normalized.length === 0 ||
    normalized === '.' ||
    normalized === '..' ||
    normalized.startsWith('../') ||
    normalized.startsWith('/')
  ) {
    return null;
  }
  return { prefix: normalized };
}

function projectOutputPathsOverlap(a: string, b: string): boolean {
  return a === b || a.startsWith(`${b}/`) || b.startsWith(`${a}/`);
}

/**
 * Infer cached `tsc-<role>` emit leaf targets for auxiliary `tsconfig.<role>.json` configs so
 * downstream codegen/validator scripts can `dependsOn` the leaf instead of chaining `ttsc && bun`.
 */
export function inferAuxiliaryTypescriptTargets(
  facts: AuxiliaryTsconfigInferenceFacts,
): Record<string, InferredTargetConfig> {
  const claimed: string[] = [];
  for (const raw of facts.claimedOutputPaths ?? []) {
    const parsed = parseProjectOutputPrefix(facts.projectRoot, raw);
    if (parsed !== null) claimed.push(parsed.prefix);
  }
  const targets: Record<string, InferredTargetConfig> = {};
  for (const spec of facts.configs) {
    const targetName = `tsc-${spec.role}`;
    if (facts.declaredTargetNames?.has(targetName)) continue;
    const specOut = parseProjectOutputPrefix(facts.projectRoot, `{projectRoot}/${spec.outDir}`);
    if (specOut === null) continue;
    let overlapsSibling = false;
    for (const other of facts.configs) {
      if (other.role === spec.role) continue;
      const otherOut = parseProjectOutputPrefix(facts.projectRoot, `{projectRoot}/${other.outDir}`);
      if (otherOut !== null && projectOutputPathsOverlap(specOut.prefix, otherOut.prefix)) {
        overlapsSibling = true;
        break;
      }
    }
    if (overlapsSibling) continue;
    if (claimed.some((existing) => projectOutputPathsOverlap(specOut.prefix, existing))) continue;
    targets[targetName] = {
      executor: TYPESCRIPT_EMIT_EXECUTOR,
      cache: true,
      inputs: [
        'production',
        '^production',
        ...facts.toolchainInputs,
        TYPECHECK_COMPILER_INPUT,
        ...facts.compileEnvInputs,
        `{projectRoot}/${spec.configFile}`,
      ],
      outputs: inferTypescriptOutputs(spec.outDir),
      dependsOn: ['^*-js', ...(facts.hasCargoWasm === true ? ['cargo-wasm'] : []), ...(facts.extraDependsOn ?? [])],
      metadata: {
        artifactRoles: spec.artifactRoles,
      },
      options: {
        tsConfig: spec.configFile,
        cwd: facts.projectRoot,
      },
    };
  }
  return targets;
}

export {
  inferStscLeafTargets,
  type StscLeafInferenceFacts,
  type StscLeafKind,
  type StscLeafTargetSpec,
  type StscMetadataConfig,
  type StscMetadataInput,
} from './stsc-inference.js';

/**
 * Pure Go module discovery over {@link WorkspaceFs}.
 */
export function discoverGoModuleFromFs(fs: WorkspaceFs, projectRoot: string): GoModuleDiscovery | null {
  const candidates: readonly ('' | 'plugin')[] = ['', 'plugin'];
  const goDir = candidates.find((sub) => {
    const dir = sub === '' ? projectRoot : posixJoin(projectRoot, sub);
    return fs.exists(posixJoin(dir, 'go.mod')) || fs.exists(posixJoin(dir, 'go.work'));
  });
  if (goDir === undefined) return null;

  const relGoDir = goDir === '' ? projectRoot : posixJoin(projectRoot, goDir);
  const goModPath = posixJoin(relGoDir, 'go.mod');
  const goModText = fs.exists(goModPath) ? fs.readText(goModPath) : '';
  const gitignorePath = posixJoin(relGoDir, '.gitignore');
  const gitignoreText = fs.exists(gitignorePath) ? fs.readText(gitignorePath) : '';
  const ignoresGoWork = /(?:^|\n)\/?go\.work(?:\s|$)/.test(gitignoreText);
  const mentionsTtscGo = goModText.includes(TTSC_GO_MOD_SPEC) || goModText.includes(TSGO_SHIM_MOD_SPEC);
  const needsTtscGoWork = mentionsTtscGo && !/^\s*replace\s+/m.test(goModText) && (goDir === 'plugin' || ignoresGoWork);
  const goWorkPath = posixJoin(relGoDir, 'go.work');
  const trackedGoWorkText = !needsTtscGoWork && fs.exists(goWorkPath) ? fs.readText(goWorkPath) : '';
  const referencesNodeModulesTtsc =
    needsTtscGoWork || mentionsTtscGo || trackedGoWorkText.includes('node_modules/ttsc');

  let hasGoTests = false;
  let usesCgo = false;
  const walkGo = (dir: string): void => {
    if (hasGoTests && usesCgo) return;
    for (const entry of fs.readdir(dir)) {
      if (hasGoTests && usesCgo) return;
      if (entry.isDirectory) {
        if (GO_SCAN_SKIP_DIRS.has(entry.name)) continue;
        walkGo(posixJoin(dir, entry.name));
      } else if (entry.isFile && entry.name.endsWith('.go')) {
        if (entry.name.endsWith('_test.go')) hasGoTests = true;
        if (!usesCgo) {
          const src = fs.readText(posixJoin(dir, entry.name));
          if (src.includes('"C"') && (/^\s*import\s+"C"/m.test(src) || /import\s*\([^)]*"C"/s.test(src))) {
            usesCgo = true;
          }
        }
      }
    }
  };
  walkGo(relGoDir);
  return { goDir, needsTtscGoWork, referencesNodeModulesTtsc, hasGoTests, usesCgo };
}

/**
 * Pure Go target inference (`go-vet`, `go-test`, optional `test` aggregate edge, and pure-Go cross test build).
 */
export function inferGoTargets(input: GoTargetInferenceInput): {
  readonly targets: Record<string, InferredTargetConfig>;
  readonly validationTargets: string[];
} {
  const { projectRoot, goModule, pluginInstalled } = input;
  const targets: Record<string, InferredTargetConfig> = {};
  const validationTargets: string[] = [];

  const goCwd = goModule.goDir === '' ? projectRoot : posixJoin(projectRoot, goModule.goDir);
  const goPrefix = goModule.goDir === '' ? '{projectRoot}' : `{projectRoot}/${goModule.goDir}`;
  const goWorkHelperRel = posixJoin(
    posixRelative(goCwd, '.'),
    'node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-ttsc-go-work.js',
  );
  const prepGoWork = goModule.needsTtscGoWork ? `node ${goWorkHelperRel} . && ` : '';
  const goInputs: TaskInputSpec[] = [
    `${goPrefix}/**/*.go`,
    ...(goModule.usesCgo ? [`${goPrefix}/**/*.c`, `${goPrefix}/**/*.h`] : []),
    `${goPrefix}/go.mod`,
    `${goPrefix}/go.sum`,
    ...(!goModule.needsTtscGoWork ? [`${goPrefix}/go.work`, `${goPrefix}/go.work.sum`] : []),
    ...(goModule.referencesNodeModulesTtsc
      ? [input.bunLockInput, '{workspaceRoot}/patches/**/*', '!{workspaceRoot}/patches/**/*.md']
      : []),
    ...(goModule.needsTtscGoWork
      ? pluginInstalled
        ? [{ externalDependencies: [PLUGIN_PACKAGE] }]
        : [{ dependentTasksOutputFiles: '**/dist/bin/smoo-nx-ttsc-go-work.js', transitive: false }]
      : []),
    ...goToolchainInputs(),
  ];

  targets['go-vet'] = {
    executor: BOUNDED_EXEC_EXECUTOR,
    cache: true,
    inputs: [...goInputs],
    outputs: [],
    options: {
      command: `${prepGoWork}go vet ./...`,
      cwd: goCwd,
      ...boundedTimeoutDefaults(600000),
    },
  };
  validationTargets.push('go-vet');

  if (goModule.hasGoTests) {
    targets['go-test'] = {
      executor: BOUNDED_EXEC_EXECUTOR,
      cache: true,
      inputs: [...goInputs],
      outputs: [],
      options: {
        command: `${prepGoWork}go test ./...`,
        cwd: goCwd,
        ...boundedTestDefaults(),
      },
    };
    const mergedTestDependsOn = [...new Set([...(input.existingTestDependsOn ?? []), 'go-test'])];
    if (input.hasDeclaredTestTarget) {
      targets.test = { dependsOn: mergedTestDependsOn };
    } else if (!input.hasTestScript) {
      targets.test = {
        executor: 'nx:noop',
        cache: true,
        inputs: [{ externalDependencies: [] }],
        outputs: [],
        dependsOn: mergedTestDependsOn,
      };
    }
    if (!goModule.usesCgo) {
      const darwinTriple = 'aarch64-apple-darwin';
      const goTestBuildHelperRel = posixJoin(
        posixRelative(goCwd, '.'),
        'node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-go-test-build.js',
      );
      const crossOutRel = posixJoin(posixRelative(goCwd, projectRoot) || '.', `.cache/go-tests-${darwinTriple}`);
      targets[goCrossTestBuildTargetName(darwinTriple)] = {
        executor: BOUNDED_EXEC_EXECUTOR,
        cache: true,
        inputs: [
          ...goInputs,
          ...(pluginInstalled
            ? goModule.needsTtscGoWork
              ? []
              : [{ externalDependencies: [PLUGIN_PACKAGE] }]
            : [{ dependentTasksOutputFiles: '**/dist/bin/smoo-nx-go-test-build.js', transitive: false }]),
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
          ...boundedTimeoutDefaults(600000),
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

  return { targets, validationTargets };
}

export function cargoTargetDependency(currentProjectName: string, target: CargoTargetRef): TaskDependencySpec {
  return target.projectName === currentProjectName
    ? target.targetName
    : { projects: [target.projectName], target: target.targetName };
}

export function createCargoTestTarget(projectRoot: string): InferredTargetConfig {
  return {
    executor: BOUNDED_EXEC_EXECUTOR,
    metadata: CARGO_PRODUCER_METADATA,
    cache: true,
    inputs: [...CARGO_INPUTS],
    options: {
      command: cargoFrozen('test --workspace'),
      cwd: projectRoot,
      ...boundedTestDefaults(),
    },
  };
}

export function createCargoTestRunnerTarget(
  cargoWorkspaceRoot: string,
  packageName: string,
  reads: CargoTestReadSpec,
  piece: CargoPieceSpec,
): InferredTargetConfig {
  return {
    executor: BOUNDED_EXEC_EXECUTOR,
    metadata: CARGO_PRODUCER_METADATA,
    cache: true,
    inputs: [...reads.inputs],
    ...(reads.dependsOn !== undefined && reads.dependsOn.length > 0 ? { dependsOn: [...reads.dependsOn] } : {}),
    options: {
      cwd: cargoWorkspaceRoot,
      nativeTest: {
        cargoArgs: ['-p', packageName],
        selectionArgs: [
          '-E',
          piece.selector,
          ...(piece.partition === undefined ? [] : ['--partition', piece.partition]),
        ],
        runArgs: ['--no-fail-fast', '--no-tests=pass'],
      },
    },
  };
}

export function createCargoTestGroupTarget(
  cargoWorkspaceRoot: string,
  reads: CargoTestReadSpec,
  group: CargoSerialGroupSpec,
  nextestCodeBoundInput: TaskInputSpec,
): InferredTargetConfig {
  return {
    executor: BOUNDED_EXEC_EXECUTOR,
    metadata: CARGO_PRODUCER_METADATA,
    cache: true,
    inputs: [...reads.inputs, nextestCodeBoundInput],
    ...(reads.dependsOn !== undefined && reads.dependsOn.length > 0 ? { dependsOn: [...reads.dependsOn] } : {}),
    options: {
      cwd: cargoWorkspaceRoot,
      nativeTest: {
        cargoArgs:
          group.scopeKind === 'workspace' ? ['--workspace'] : group.memberNames.flatMap((name) => ['-p', name]),
        selectionArgs: ['-E', group.filter],
        runArgs: ['--no-fail-fast'],
      },
      parallelism: 1,
    },
  };
}

/**
 * Pure Cargo workspace & member target inference driven by the unified {@link CargoWorkspaceReadPlan}.
 */
export function inferCargoWorkspaceTargets(input: CargoMemberTargetInferenceInput): {
  readonly targets: Record<string, InferredTargetConfig>;
  readonly validationTargets: string[];
} {
  const { projectName, projectRoot, isCargoWorkspaceRoot, readPlan } = input;
  const targets: Record<string, InferredTargetConfig> = {};
  const validationTargets: string[] = [];
  const cargoWorkspaceRoot = readPlan.projectRoot;

  if (isCargoWorkspaceRoot) {
    for (const serialPlan of readPlan.serialGroups) {
      targets[`${CARGO_TEST_GROUP_PREFIX}${serialPlan.group.group}`] = createCargoTestGroupTarget(
        cargoWorkspaceRoot,
        serialPlan.reads,
        serialPlan.group,
        readPlan.nextestCodeBoundInput,
      );
    }

    const aggregateDependencies = readPlan.packages.flatMap((plan) =>
      plan.pieces.map((piece) =>
        cargoTargetDependency(projectName, {
          projectName: plan.projectName,
          targetName: piece.targetName,
        }),
      ),
    );
    targets[CARGO_TEST_TARGET] =
      aggregateDependencies.length > 0
        ? { executor: 'nx:noop', cache: true, outputs: [], dependsOn: aggregateDependencies }
        : createCargoTestTarget(cargoWorkspaceRoot);

    const workspaceDeps =
      readPlan.workspaceCargoReads.dependsOn !== undefined && readPlan.workspaceCargoReads.dependsOn.length > 0
        ? { dependsOn: [...readPlan.workspaceCargoReads.dependsOn] }
        : {};

    const memberLintProjectSet = new Set<string>();
    let rootOwnedCount = 0;
    for (const plan of readPlan.packages) {
      if (plan.projectRoot === projectRoot) {
        rootOwnedCount += 1;
      } else {
        memberLintProjectSet.add(plan.projectName);
      }
    }
    const memberLintProjects = Array.from(memberLintProjectSet).sort();
    if (rootOwnedCount === 0 && memberLintProjects.length > 0) {
      targets['cargo-lint'] = {
        executor: 'nx:noop',
        cache: true,
        inputs: [{ externalDependencies: [] }],
        outputs: [],
        dependsOn: memberLintProjects.map((memberProject) =>
          cargoTargetDependency(projectName, {
            projectName: memberProject,
            targetName: 'cargo-lint',
          }),
        ),
      };
    } else if (rootOwnedCount === 0) {
      const rootLintOptions: RunCommandsOptions = {
        commands: ['cargo fmt --all --check', CARGO_LINT_CLIPPY_COMMAND],
        cwd: cargoWorkspaceRoot,
      };
      targets['cargo-lint'] = {
        executor: 'nx:run-commands',
        metadata: CARGO_PRODUCER_METADATA,
        cache: true,
        inputs: [...readPlan.workspaceCargoReads.inputs],
        outputs: [],
        ...workspaceDeps,
        options: rootLintOptions,
      };
      validationTargets.push('cargo-lint');
    }

    if (rootOwnedCount === 0 && memberLintProjects.length > 0) {
      targets[CARGO_CROSS_LINT_TARGET] = {
        executor: 'nx:noop',
        cache: true,
        inputs: [{ externalDependencies: [] }],
        outputs: [],
        dependsOn: memberLintProjects.map((memberProject) =>
          cargoTargetDependency(projectName, {
            projectName: memberProject,
            targetName: CARGO_CROSS_LINT_TARGET,
          }),
        ),
      };
    } else if (rootOwnedCount === 0) {
      targets[CARGO_CROSS_LINT_TARGET] = {
        executor: 'nx:run-commands',
        metadata: CARGO_PRODUCER_METADATA,
        cache: true,
        inputs: [...readPlan.workspaceCargoReads.inputs],
        outputs: [],
        ...workspaceDeps,
        options: {
          command: CARGO_CROSS_LINT_COMMAND,
          cwd: cargoWorkspaceRoot,
        },
      };
    }

    targets.mutation = {
      executor: BOUNDED_EXEC_EXECUTOR,
      metadata: CARGO_PRODUCER_METADATA,
      cache: true,
      inputs: [...readPlan.workspaceCargoReads.inputs, '{projectRoot}/**/.cargo/mutants.toml'],
      outputs: [`{workspaceRoot}/${posixJoin(cargoWorkspaceRoot, 'mutants.out')}`],
      ...workspaceDeps,
      options: { command: cargoFrozen('mutants --workspace'), cwd: cargoWorkspaceRoot, timeoutMs: MUTATION_TIMEOUT_MS },
    };

    targets.bench = {
      executor: 'nx:run-commands',
      metadata: CARGO_PRODUCER_METADATA,
      cache: true,
      inputs: [...readPlan.workspaceCargoReads.inputs],
      ...workspaceDeps,
      options: { command: cargoFrozen('bench --workspace'), cwd: cargoWorkspaceRoot },
    };
  }

  const ownedPackages = readPlan.packages.filter((plan) => plan.projectRoot === projectRoot);
  const packageTargetNames: string[] = [];
  for (const plan of ownedPackages) {
    for (const piece of plan.pieces) {
      packageTargetNames.push(piece.targetName);
      targets[piece.targetName] = createCargoTestRunnerTarget(cargoWorkspaceRoot, plan.packageName, plan.reads, piece);
    }
  }

  if (!isCargoWorkspaceRoot) {
    targets[CARGO_TEST_TARGET] = {
      executor: 'nx:noop',
      cache: true,
      outputs: [],
      dependsOn: packageTargetNames,
    };
  }
  if (ownedPackages.length > 0) {
    const workspaceClippy =
      cargoWorkspaceRoot === '.' ? '{workspaceRoot}/clippy.toml' : `{workspaceRoot}/${cargoWorkspaceRoot}/clippy.toml`;
    const dedupeInputs = (specs: readonly TaskInputSpec[]): TaskInputSpec[] => {
      const seen = new Set<string>();
      const out: TaskInputSpec[] = [];
      for (const spec of specs) {
        const key = typeof spec === 'string' ? `s:${spec}` : `j:${JSON.stringify(spec)}`;
        if (seen.has(key)) continue;
        seen.add(key);
        out.push(spec);
      }
      return out;
    };
    const dedupeDeps = (deps: readonly TaskDependencySpec[]): TaskDependencySpec[] => {
      const seen = new Set<string>();
      const out: TaskDependencySpec[] = [];
      for (const dep of deps) {
        const key = typeof dep === 'string' ? `s:${dep}` : `j:${JSON.stringify(dep)}`;
        if (seen.has(key)) continue;
        seen.add(key);
        out.push(dep);
      }
      return out;
    };
    const singleWorkspaceScope = isCargoWorkspaceRoot && ownedPackages.length === readPlan.packages.length;

    if (singleWorkspaceScope || ownedPackages.length === 1) {
      const ownedNames = Array.from(new Set(ownedPackages.map((plan) => plan.packageName))).sort();
      const lintInputs = dedupeInputs([
        ...ownedPackages.flatMap((plan) => plan.reads.inputs),
        workspaceClippy,
        '{projectRoot}/**/clippy.toml',
      ]);
      const lintDeps = dedupeDeps(ownedPackages.flatMap((plan) => plan.reads.dependsOn ?? []));
      const fmtCmd = singleWorkspaceScope ? 'cargo fmt --all --check' : cargoLintFmtCommand(ownedNames);
      const clippyCmd = singleWorkspaceScope ? CARGO_LINT_CLIPPY_COMMAND : cargoLintClippyCommand(ownedNames);
      const cargoLintOptions: RunCommandsOptions = {
        commands: [fmtCmd, clippyCmd],
        cwd: cargoWorkspaceRoot,
      };
      targets['cargo-lint'] = {
        executor: 'nx:run-commands',
        metadata: CARGO_PRODUCER_METADATA,
        cache: true,
        inputs: lintInputs,
        outputs: [],
        ...(lintDeps.length > 0 ? { dependsOn: lintDeps } : {}),
        options: cargoLintOptions,
      };
      const crossCmd = singleWorkspaceScope ? CARGO_CROSS_LINT_COMMAND : cargoCrossLintClippyCommand(ownedNames);
      const crossInputs = singleWorkspaceScope ? [...readPlan.workspaceCargoReads.inputs] : lintInputs;
      const crossDeps = singleWorkspaceScope ? (readPlan.workspaceCargoReads.dependsOn ?? []) : lintDeps;
      targets[CARGO_CROSS_LINT_TARGET] = {
        executor: 'nx:run-commands',
        metadata: CARGO_PRODUCER_METADATA,
        cache: true,
        inputs: [...crossInputs],
        outputs: [],
        ...(crossDeps.length > 0 ? { dependsOn: [...crossDeps] } : {}),
        options: {
          command: crossCmd,
          cwd: cargoWorkspaceRoot,
        },
      };
      validationTargets.push('cargo-lint');
    } else {
      // Multi-crate project in a Cargo workspace: emit one fine-grained cacheable lint + cross-lint
      // target per crate keyed strictly on that crate's closure, with aggregate noop parents.
      const sortedPlans = [...ownedPackages].sort((a, b) => a.packageName.localeCompare(b.packageName));
      const crateLintTargets: string[] = [];
      const crateCrossTargets: string[] = [];
      for (const plan of sortedPlans) {
        const crateInputs = dedupeInputs([...plan.reads.inputs, workspaceClippy, '{projectRoot}/**/clippy.toml']);
        const crateDeps = dedupeDeps(plan.reads.dependsOn ?? []);
        const lintTargetName = cargoLintPackageTargetName(plan.packageName);
        const crossTargetName = cargoCrossLintPackageTargetName(plan.packageName);
        crateLintTargets.push(lintTargetName);
        crateCrossTargets.push(crossTargetName);
        const crateLintOptions: RunCommandsOptions = {
          commands: [cargoLintFmtCommand([plan.packageName]), cargoLintClippyCommand([plan.packageName])],
          cwd: cargoWorkspaceRoot,
        };
        targets[lintTargetName] = {
          executor: 'nx:run-commands',
          metadata: CARGO_PRODUCER_METADATA,
          cache: true,
          inputs: crateInputs,
          outputs: [],
          ...(crateDeps.length > 0 ? { dependsOn: crateDeps } : {}),
          options: crateLintOptions,
        };
        targets[crossTargetName] = {
          executor: 'nx:run-commands',
          metadata: CARGO_PRODUCER_METADATA,
          cache: true,
          inputs: crateInputs,
          outputs: [],
          ...(crateDeps.length > 0 ? { dependsOn: crateDeps } : {}),
          options: {
            command: cargoCrossLintClippyCommand([plan.packageName]),
            cwd: cargoWorkspaceRoot,
          },
        };
      }
      targets['cargo-lint'] = {
        executor: 'nx:noop',
        cache: true,
        inputs: [{ externalDependencies: [] }],
        outputs: [],
        dependsOn: crateLintTargets,
      };
      targets[CARGO_CROSS_LINT_TARGET] = {
        executor: 'nx:noop',
        cache: true,
        inputs: [{ externalDependencies: [] }],
        outputs: [],
        dependsOn: crateCrossTargets,
      };
      validationTargets.push('cargo-lint');
    }
  }
  if (!input.hasExistingTestTarget && !input.hasDeclaredTestTarget && !input.hasTestScript) {
    targets.test = {
      executor: 'nx:noop',
      cache: true,
      outputs: [],
      dependsOn: [CARGO_TEST_TARGET],
    };
  }

  return { targets, validationTargets };
}

export function inferCargoFetchTarget(input: CargoFetchTargetInferenceInput): InferredTargetConfig {
  const sortedManifests = [...input.manifests].sort();
  const options: RunCommandsOptions = {
    commands: sortedManifests.map(cargoFetchCommand),
    cwd: input.projectRoot,
  };
  return {
    executor: 'nx:run-commands',
    cache: true,
    inputs: [...cargoFetchInputs(input.projectRoot), input.fetchedRuntimeInput],
    outputs: [],
    options,
  };
}

/**
 * Pure check whether a Bun test command loads a ttsc Bun preload (via `--preload` or `bunfig.toml`).
 */
export function bunTestCommandLoadsTtscPreloadFromFs(fs: WorkspaceFs, command: string, effectiveCwd: string): boolean {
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
      ? rawConfig.startsWith('/')
        ? posixNormalize(rawConfig)
        : posixJoin(effectiveCwd, rawConfig)
      : posixJoin(effectiveCwd, 'bunfig.toml');
  if (!fs.exists(bunfigPath)) return false;
  const activeLines = fs
    .readText(bunfigPath)
    .split('\n')
    .filter((line) => !line.trimStart().startsWith('#'))
    .join('\n');
  return TTSC_PRELOAD_SPEC_PATTERN.test(activeLines);
}

/**
 * Pure walk over {@link WorkspaceFs} collecting package-local host tsconfigs (`tsconfig.json`, `tsconfig.lib.json`, `tsconfig.test.json`)
 * without crossing into nested workspace packages or ignored directories.
 */
function isNestedWorkspaceProjectFromFs(fs: WorkspaceFs, dir: string): boolean {
  return fs.exists(posixJoin(dir, 'package.json')) || fs.exists(posixJoin(dir, 'project.json'));
}

export function collectPackageHostTsconfigPathsFromFs(fs: WorkspaceFs, projectRoot: string): string[] {
  const found: string[] = [];
  const normalizedRoot = posixNormalize(projectRoot);
  const visit = (dir: string): void => {
    for (const entry of fs.readdir(dir)) {
      if (entry.isDirectory) {
        if (TTSC_HOST_TSCONFIG_SKIP_DIRS.has(entry.name)) continue;
        const childDir = posixJoin(dir, entry.name);
        if (dir !== normalizedRoot && isNestedWorkspaceProjectFromFs(fs, childDir)) continue;
        visit(childDir);
      } else if (entry.isFile && TTSC_HOST_TSCONFIG_NAMES.has(entry.name)) {
        found.push(posixJoin(dir, entry.name));
      }
    }
  };
  visit(normalizedRoot);
  return found.sort();
}

/**
 * Pure walk over {@link WorkspaceFs} collecting library/root host tsconfigs (`tsconfig.lib.json`
 * preferred over `tsconfig.json` per directory, matching `@smoothbricks/validation/bun/preload`'s
 * `LIB_FIRST` resolution) inside a live-TypeScript workspace dependency without crossing into
 * nested workspace packages/projects or ignored directories.
 */
export function collectLiveDepHostTsconfigPathsFromFs(fs: WorkspaceFs, depRoot: string): string[] {
  const found: string[] = [];
  const normalizedRoot = posixNormalize(depRoot);
  const visit = (dir: string): void => {
    let hasLibConfig = false;
    let hasRootConfig = false;
    for (const entry of fs.readdir(dir)) {
      if (entry.isDirectory) {
        if (TTSC_HOST_TSCONFIG_SKIP_DIRS.has(entry.name)) continue;
        const childDir = posixJoin(dir, entry.name);
        if (dir !== normalizedRoot && isNestedWorkspaceProjectFromFs(fs, childDir)) continue;
        visit(childDir);
      } else if (entry.isFile) {
        if (entry.name === 'tsconfig.lib.json') hasLibConfig = true;
        else if (entry.name === 'tsconfig.json') hasRootConfig = true;
      }
    }
    if (hasLibConfig) {
      found.push(posixJoin(dir, 'tsconfig.lib.json'));
    } else if (hasRootConfig) {
      found.push(posixJoin(dir, 'tsconfig.json'));
    }
  };
  visit(normalizedRoot);
  return found.sort();
}

/** @establish Array.isArray proves the array arm of the exports union; its elements are exports values. */
function isPackageExportsArray(value: PackageExportsValue): value is readonly PackageExportsValue[] {
  return Array.isArray(value);
}
export function packageExportsLiveTypeScript(exportsField: PackageExportsValue | undefined): boolean {
  if (exportsField === undefined || exportsField === null) return false;
  if (typeof exportsField === 'string') {
    return /\.(?:[mc]?ts|tsx)$/.test(exportsField) && !/\.d\.[mc]?ts$/.test(exportsField);
  }
  if (isPackageExportsArray(exportsField)) {
    return exportsField.some((entry) => packageExportsLiveTypeScript(entry));
  }
  for (const key of Object.keys(exportsField)) {
    if (key === 'types') continue;
    if (packageExportsLiveTypeScript(exportsField[key])) return true;
  }
  return false;
}

function readStringMapField(source: object, key: string): Record<string, string> | undefined {
  if (!(key in source)) return undefined;
  const value: unknown = Reflect.get(source, key);
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return undefined;
  const out: Record<string, string> = {};
  for (const [entryKey, entryValue] of Object.entries(value)) {
    if (typeof entryValue === 'string') {
      out[entryKey] = entryValue;
    }
  }
  return out;
}

function parseExportsFieldValue(value: unknown): PackageExportsValue | undefined {
  if (value === undefined) return undefined;
  if (value === null || typeof value === 'string') return value;
  if (Array.isArray(value)) {
    const items: PackageExportsValue[] = [];
    for (const item of value) {
      const parsed = parseExportsFieldValue(item);
      if (parsed !== undefined) items.push(parsed);
    }
    return items;
  }
  if (typeof value === 'object') {
    const record: Record<string, PackageExportsValue | undefined> = {};
    for (const [key, entry] of Object.entries(value)) {
      record[key] = parseExportsFieldValue(entry);
    }
    return record;
  }
  return undefined;
}

function parsePackageManifestForTtsc(text: string): {
  readonly dependencies?: Readonly<Record<string, string>>;
  readonly devDependencies?: Readonly<Record<string, string>>;
  readonly exports?: PackageExportsValue;
} | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return null;
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return null;
  return {
    dependencies: readStringMapField(parsed, 'dependencies'),
    devDependencies: readStringMapField(parsed, 'devDependencies'),
    exports: 'exports' in parsed ? parseExportsFieldValue(Reflect.get(parsed, 'exports')) : undefined,
  };
}

/**
 * Single canonical ttsc plugin-host discovery planner shared by `@smoothbricks/nx-plugin`
 * inference (`index.ts`), `smoo-nx-prepare-ttsc-hosts.ts`, and downstream static consumers.
 * Resolves workspace dependencies from each importer first (`resolveWorkspaceDepDir(fromDir, depName)`)
 * and deduplicates visited directories by physical workspace-relative path.
 */
export function discoverTtscHostPlanFromFs(
  fs: WorkspaceFs,
  projectRoot: string,
  resolveWorkspaceDepDir: (fromDir: string, depName: string) => string | null,
): TtscHostDiscoveryPlan {
  const normalizedProjectRoot = posixNormalize(projectRoot);
  const ownConfigs: TtscHostConfigEntry[] = collectPackageHostTsconfigPathsFromFs(fs, normalizedProjectRoot).map(
    (workspacePath) => ({
      cwd: normalizedProjectRoot,
      tsconfig: posixRelative(normalizedProjectRoot, workspacePath),
      workspacePath,
    }),
  );

  const depConfigs: TtscHostConfigEntry[] = [];
  const liveDepPackageJsons: string[] = [];
  const dependencyDirs: string[] = [];
  const rootManifestPath = posixJoin(normalizedProjectRoot, 'package.json');
  if (!fs.exists(rootManifestPath)) {
    return { ownConfigs, depConfigs, liveDepPackageJsons, dependencyDirs };
  }
  const rootManifest = parsePackageManifestForTtsc(fs.readText(rootManifestPath));
  if (rootManifest === null) {
    return { ownConfigs, depConfigs, liveDepPackageJsons, dependencyDirs };
  }

  const queue: { fromDir: string; depName: string }[] = [];
  const enqueue = (fromDir: string, map: Readonly<Record<string, string>> | undefined): void => {
    if (map === undefined) return;
    for (const depName of Object.keys(map)) {
      queue.push({ fromDir, depName });
    }
  };
  enqueue(normalizedProjectRoot, rootManifest.dependencies);
  enqueue(normalizedProjectRoot, rootManifest.devDependencies);

  const visitedDirs = new Set<string>([normalizedProjectRoot]);
  while (queue.length > 0) {
    const next = queue.shift();
    if (next === undefined) continue;
    const rawDepDir = resolveWorkspaceDepDir(next.fromDir, next.depName);
    if (rawDepDir === null) continue;
    const depDir = posixNormalize(rawDepDir);
    if (visitedDirs.has(depDir)) continue;
    visitedDirs.add(depDir);

    const depManifestPath = posixJoin(depDir, 'package.json');
    if (!fs.exists(depManifestPath)) continue;
    const depManifest = parsePackageManifestForTtsc(fs.readText(depManifestPath));
    if (depManifest === null) continue;
    dependencyDirs.push(depDir);
    enqueue(depDir, depManifest.dependencies);
    if (!packageExportsLiveTypeScript(depManifest.exports)) continue;

    liveDepPackageJsons.push(depManifestPath);
    for (const candidatePath of collectLiveDepHostTsconfigPathsFromFs(fs, depDir)) {
      depConfigs.push({
        cwd: depDir,
        tsconfig: posixRelative(depDir, candidatePath),
        workspacePath: candidatePath,
      });
    }
  }

  depConfigs.sort((left, right) =>
    left.cwd < right.cwd
      ? -1
      : left.cwd > right.cwd
        ? 1
        : left.tsconfig < right.tsconfig
          ? -1
          : left.tsconfig > right.tsconfig
            ? 1
            : 0,
  );
  liveDepPackageJsons.sort((left, right) => (left < right ? -1 : left > right ? 1 : 0));
  return { ownConfigs, depConfigs, liveDepPackageJsons, dependencyDirs };
}

/**
 * Exact emitted JS runtime closure loaded by `node .../smoo-nx-prepare-ttsc-hosts.js` in a
 * workspace that owns `@smoothbricks/nx-plugin`. Keying this exact set (rather than all of
 * `dist/**`) guarantees any change to the launcher or its imported helpers invalidates
 * `ttsc-plugin-hosts` while unrelated executor/plugin edits remain cache hits.
 */
export const TTSC_PREPARE_HOST_OUTPUT_GLOBS: readonly string[] = [
  '**/dist/bin/smoo-nx-prepare-ttsc-hosts.js',
  '**/dist/ttsc-host-node.js',
  '**/dist/ttsc-host-prepare.js',
  '**/dist/inference.js',
  '**/dist/model.js',
  '**/dist/cross-check-policy.js',
  '**/dist/cargo-fetched-input.js',
  '**/dist/cargo-toolchain-policy.js',
  '**/dist/go-toolchain-policy.js',
  '**/dist/platform-targets.js',
  '**/dist/runtime-input.js',
  '**/dist/test-backstop.js',
  '**/dist/executors/all-verdicts/schema.js',
  '**/dist/executors/bounded-exec/schema.js',
  '**/dist/host-cores.js',
  '**/dist/runner-sizing.js',
  '**/dist/sizing-kernel.js',
  '**/dist/stsc-inference.js',
];

/**
 * Pure inference of the cached `ttsc-plugin-hosts` producer target.
 */
export function inferTtscPluginHostsTarget(facts: TtscHostInferenceFacts): InferredTargetConfig {
  const prepareHelperRel = posixJoin(
    posixRelative(facts.projectRoot, '.'),
    'node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-prepare-ttsc-hosts.js',
  );
  return {
    executor: 'nx:run-commands',
    cache: true,
    metadata: { smooTaskKind: 'test' },
    inputs: [
      '{projectRoot}/package.json',
      ...facts.hostConfigInputs,
      ...(facts.hasBunToolchainNamedInput
        ? ['bunToolchain']
        : [facts.rootBunLockInput, '{workspaceRoot}/patches/**/*', '!{workspaceRoot}/patches/**/*.md']),
      ...goToolchainInputs(),
      TYPECHECK_COMPILER_INPUT,
      ...(facts.hasBunToolchainNamedInput || facts.projectRoot !== '.' ? [facts.projectBunLockInput] : []),
      ...(facts.pluginInstalled
        ? [{ externalDependencies: [PLUGIN_PACKAGE] }]
        : TTSC_PREPARE_HOST_OUTPUT_GLOBS.map((glob) => ({
            dependentTasksOutputFiles: glob,
            transitive: true as const,
          }))),
    ],
    outputs: ['{projectRoot}/.cache/ttsc-plugin-hosts/plugins/*/plugin'],
    ...(facts.pluginDependsOn.length > 0 ? { dependsOn: [...facts.pluginDependsOn] } : {}),
    options: {
      command: `node ${prepareHelperRel} .`,
      cwd: facts.projectRoot,
      env: {
        TTSC_CACHE_DIR: '.cache/ttsc-plugin-hosts',
      },
    },
  };
}

/**
 * Compute the relative `TTSC_CACHE_DIR` value for a preloaded Bun test running from `effectiveCwd`.
 */
export function ttscPluginHostsCacheDirForCwd(projectRoot: string, effectiveCwd: string): string {
  return posixJoin(posixRelative(effectiveCwd, projectRoot) || '.', '.cache/ttsc-plugin-hosts');
}

/** `projectRoot`, then each directory above it up to the workspace root (`.`): where a typed/Oxlint config can live. */
export function typedConfigDirectories(projectRoot: string): string[] {
  if (projectRoot.startsWith('/')) {
    throw new Error(
      `typedConfigDirectories requires a workspace-relative projectRoot, got absolute path ${projectRoot}`,
    );
  }
  const directories: string[] = [];
  for (let directory = posixNormalize(projectRoot); ;) {
    directories.push(directory);
    if (directory === '.') return directories;
    const next = posixDirname(directory);
    if (next === directory) return directories;
    directory = next;
  }
}

/** True when workspace-relative `filePath` lies outside `projectRoot`. */
export function isOutsideProjectRoot(filePath: string, projectRoot: string): boolean {
  const root = posixNormalize(projectRoot);
  if (root === '.') return false;
  return filePath !== root && !filePath.startsWith(`${root}/`);
}

/**
 * Pure lint command planner (`tidy`, ESLint, native typed linter, and Oxlint).
 */
export function planProjectLintCommands(facts: LintCommandFacts): PlannedLintCommands {
  const commands: string[] = [];
  const inputs: string[] = [...facts.sourceInputs];
  let tsconfigInputs: string[] = [];
  let eslintFileSet: PlannedLintCommands['eslintFileSet'] = null;
  let typed: PlannedLintCommands['typed'] = null;
  let oxlint: PlannedLintCommands['oxlint'] = null;
  let hasLintSources = false;
  let runsTidy = false;
  let usesTidyToken = false;

  if (facts.tidyMode !== 'none') {
    runsTidy = true;
    if (facts.tidyMode === 'token') {
      usesTidyToken = true;
      commands.push(tidyCommand(`check --skip-unknown ${TIDY_SOURCES_TOKEN}`));
    } else {
      commands.push(tidyCommand(`check --skip-unknown ${shellSingleQuote(facts.projectRoot)}`));
    }
  }

  if (facts.sourceFiles.length > 0) {
    hasLintSources = true;
    if (facts.hasEslintConfig) {
      eslintFileSet = {
        command: lintBunCommand(`lint --no-script --type-aware --no-warn-ignored -f stylish ${ESLINT_SOURCES_TOKEN}`),
        files: facts.sourceFiles,
      };
      commands.push(eslintFileSet.command);
      tsconfigInputs = [...facts.tsconfigInputs];
      typed = facts.typedConfig;
      if (typed !== null) {
        commands.push(
          `eslint --no-config-lookup --no-warn-ignored -c ${shellSingleQuote(typed.config)} ${ESLINT_SOURCES_TOKEN}`,
        );
      }
    } else if (facts.nativeTypedLinter !== null) {
      const nativeCommand =
        facts.nativeTypedLinter === 'local-entry'
          ? `bun ${LOCAL_TYPED_LINTER_ENTRY} --strict-boundaries ${ESLINT_SOURCES_TOKEN}`
          : `smoo lint --strict-boundaries ${ESLINT_SOURCES_TOKEN}`;
      eslintFileSet = {
        command: nativeCommand,
        files: facts.sourceFiles,
      };
      commands.push(eslintFileSet.command);
      tsconfigInputs = [...facts.tsconfigInputs];
    }
    oxlint = facts.oxlintConfig;
    if (oxlint !== null) {
      const command = facts.hasEslintConfig
        ? `oxlint -A all -A nursery -c ${shellSingleQuote(oxlint.config)} ${ESLINT_SOURCES_TOKEN}`
        : `oxlint -c ${shellSingleQuote(oxlint.config)} ${ESLINT_SOURCES_TOKEN}`;
      commands.push(command);
      if (eslintFileSet === null) {
        eslintFileSet = {
          command,
          files: facts.sourceFiles,
        };
      }
    }
  }

  return { commands, inputs, tsconfigInputs, eslintFileSet, typed, oxlint, hasLintSources, runsTidy, usesTidyToken };
}

/**
 * Pure `lint` target builder combining validation targets, lint commands, and exact cache inputs.
 */
export function inferLintTarget(facts: LintTargetInferenceFacts): InferredTargetConfig | null {
  const { planned, validationTargets } = facts;
  if (validationTargets.length === 0 && planned.commands.length === 0) {
    return null;
  }
  const runsEslint = planned.eslintFileSet !== null && facts.hasEslintConfig;
  const runsNativeTypedLinter =
    planned.eslintFileSet !== null && !facts.hasEslintConfig && facts.nativeTypedLinter !== null;

  const inputs: TaskInputSpec[] = [
    facts.selfDefault,
    facts.dependencyProduction,
    ...facts.checkInputs,
    ...planned.inputs,
    ...[...TIDY_CONFIG_FILES, ...(runsEslint ? ESLINT_CONFIG_FILES : [])].flatMap((name) => [
      `{workspaceRoot}/${name}`,
      `{projectRoot}/${name}`,
    ]),
    ...(planned.runsTidy && facts.tidyPatternsInput !== null ? [facts.tidyPatternsInput, TIDY_INPUT] : []),
    ...(runsNativeTypedLinter && facts.nativeTypedLinter === 'local-entry'
      ? ['{workspaceRoot}/packages/4-devtools/cli/src/lint/**/*.ts']
      : []),
    ...facts.rootConfigImports.map((filePath) => `{workspaceRoot}/${filePath}`),
    ...(runsEslint ? typedConfigDirectories(facts.projectRoot) : []).flatMap((directory) =>
      ESLINT_TYPED_CONFIG_FILES.map((name) => `{workspaceRoot}/${posixJoin(directory, name)}`),
    ),
    ...(planned.typed?.imports ?? [])
      .filter((filePath) => !ESLINT_CONFIG_FILES.includes(filePath) && !facts.rootConfigImports.includes(filePath))
      .map((filePath) => `{workspaceRoot}/${filePath}`),
    ...(planned.hasLintSources ? typedConfigDirectories(facts.projectRoot) : []).flatMap((directory) =>
      OXLINT_CONFIG_FILES.map((name) => `{workspaceRoot}/${posixJoin(directory, name)}`),
    ),
    ...(planned.oxlint?.imports ?? [])
      .filter(
        (filePath) =>
          !ESLINT_CONFIG_FILES.includes(filePath) &&
          !facts.rootConfigImports.includes(filePath) &&
          planned.typed?.imports.includes(filePath) !== true,
      )
      .map((filePath) => `{workspaceRoot}/${filePath}`),
    ...(facts.lintScopeInput !== null ? [facts.lintScopeInput] : []),
    ...(runsEslint ? [LINT_BUN_INPUT] : []),
    ...(planned.oxlint !== null ? [runtimeInput('oxlint --version')] : []),
    ...planned.tsconfigInputs,
  ];

  const options: AllVerdictsOptions | undefined =
    planned.commands.length > 0
      ? {
          commands: planned.commands,
          cwd: '.',
          ...(planned.eslintFileSet === null ? {} : { eslintProjectRoot: facts.projectRoot }),
          ...(planned.usesTidyToken ? { tidyProjectRoot: facts.projectRoot } : {}),
        }
      : undefined;

  return {
    executor: planned.commands.length > 0 ? ALL_VERDICTS_EXECUTOR : 'nx:noop',
    ...(planned.eslintFileSet === null ? {} : { metadata: { eslintFileSet: planned.eslintFileSet } }),
    cache: true,
    dependsOn: [...validationTargets],
    outputs: [],
    inputs,
    ...(options === undefined ? {} : { options }),
  };
}

/**
 * Pure inference of host-native alias targets (`scriptc-native`, `cli-native`, `napi-native`).
 */
export function inferHostNativeTargets(facts: HostNativeTargetFacts): Record<string, InferredTargetConfig> {
  const hostPlatformBinaries = inferHostPlatformTargetNames(
    [...facts.declaredTargetNames, ...facts.inferredTargetNames],
    facts.hostPlatform,
  );
  const hostBuilds: Readonly<Record<string, string[]>> = {
    'scriptc-native': hostPlatformBinaries.filter((name) => name.startsWith('scriptc-')),
    'cli-native': hostPlatformBinaries.filter((name) => name.startsWith('cli-')),
    'napi-native': facts.hasCargoNapi
      ? ['cargo-napi']
      : hostPlatformBinaries.filter((name) => name.startsWith('napi-')),
  };
  const targets: Record<string, InferredTargetConfig> = {};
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
  return targets;
}

/**
 * Pure inference of the `build` `nx:noop` aggregate target.
 */
export function inferBuildAggregateTarget(facts: BuildAggregateFacts): InferredTargetConfig {
  const allNames = [...facts.declaredTargetNames, ...facts.inferredTargetNames];
  const hostPlatformBinaries = inferHostPlatformTargetNames(allNames, facts.hostPlatform);
  return {
    executor: 'nx:noop',
    cache: true,
    outputs: [],
    dependsOn: [...new Set(['^build', ...inferBuildOutputTargetNames(allNames), ...hostPlatformBinaries])],
  };
}

/**
 * Pure inference of default `dependsOn: ['^build', 'build']` bases for declared `test` and `test-*` / `test:*` targets.
 */
export function inferTestNamespaceDefaults(
  declaredTargetNames: readonly string[],
  existingTargetNames: ReadonlySet<string>,
  hasTestScript: boolean,
): Record<string, InferredTargetConfig> {
  const targets: Record<string, InferredTargetConfig> = {};
  if ((declaredTargetNames.includes('test') || hasTestScript) && !existingTargetNames.has('test')) {
    targets.test = { dependsOn: ['^build', 'build'] };
  }
  for (const name of declaredTargetNames) {
    if (name === 'test' || !isTestNamespaceTargetName(name) || existingTargetNames.has(name)) continue;
    targets[name] = { dependsOn: ['^build', 'build'] };
  }
  return targets;
}

/**
 * Stamp `metadata.smooTaskKind` onto each target whose name implies a semantic build or test kind,
 * creating fresh metadata objects so shared constants (such as `CARGO_PRODUCER_METADATA`) are never mutated.
 */
export function applyInferredTaskKindMetadata(
  targets: Record<string, { metadata?: { description?: string; smooTaskKind?: 'build' | 'test' } }>,
): void {
  for (const [name, target] of Object.entries(targets)) {
    const kind = inferredTaskKind(name);
    if (kind !== undefined) {
      target.metadata = { ...target.metadata, smooTaskKind: kind };
    }
  }
}

/** The lock-scope node for the crates under `directory`, workspace-relative (`.` for the root). */
export function cargoLockNodeName(directory: string): string {
  return `${CARGO_LOCK_NODE_PREFIX}${posixNormalize(directory === '' ? '.' : directory)}`;
}

/** True when `input` names only Cargo lock-scope nodes (`cargo-lock:*`). */
export function isCargoLockInput(input: TaskInputSpec): boolean {
  if (typeof input === 'string' || !('externalDependencies' in input)) return false;
  let count = 0;
  for (const name of input.externalDependencies) {
    if (!name.startsWith(CARGO_LOCK_NODE_PREFIX)) return false;
    count += 1;
  }
  return count > 0;
}

/**
 * Everything a target actually runs, as one string. Collapses `options.command`, `options.commands`,
 * and `options.nativeTest` once for every frozen-cargo, runtime-version, and npm-package query.
 */
export function targetCommandText(target: { readonly options?: TargetOptionsSpec }): string {
  const options = target.options;
  if (options === undefined) return '';
  const parts: string[] = [];
  if ('command' in options && typeof options.command === 'string') {
    parts.push(options.command);
  }
  if ('nativeTest' in options && options.nativeTest !== undefined) {
    parts.push('cargo --frozen nextest list');
  }
  if ('commands' in options && options.commands !== undefined) {
    for (const entry of options.commands) {
      parts.push(entry);
    }
  }
  return parts.join('\n');
}

/**
 * The npm packages a cached cargo target runs, for its `externalDependencies`.
 */
export function cargoCommandNpmPackages(
  target: { readonly executor?: string },
  commandText: string,
  installed: boolean,
): string[] {
  const runsPlugin =
    target.executor?.startsWith(`${PLUGIN_PACKAGE}:`) === true ||
    commandText.includes(`node_modules/${PLUGIN_PACKAGE}/`);
  return installed && runsPlugin ? [PLUGIN_PACKAGE] : [];
}

/**
 * Whether a declared target replaces the command inferred for it.
 */
export function replacesDeclaredTargetCommand(
  declared: DeclaredTargetFacts | undefined,
  inferredExecutor: string | undefined,
  configOption?: 'tsConfig',
): boolean {
  if (declared === undefined) return false;
  if (declared.executor !== undefined && declared.executor !== inferredExecutor) return true;
  if (declared.command !== undefined) return true;
  const options = declared.options;
  return (
    options !== undefined &&
    (options.command !== undefined ||
      options.commands !== undefined ||
      (configOption === 'tsConfig' && options.tsConfig !== undefined))
  );
}

const PREBUILT_NEXTEST_PATTERN = /(?<![\w-])--(?:binaries-metadata|archive-file)(?=[=\s]|$)/;

/**
 * Pure Cargo-leaf classification shared by inference finalization and bounded-exec scheduling:
 * backed directly by `@smoothbricks/exec-schedule/runner-sizing`.
 */
export function runsAsCargoLeafCommand(command: string): boolean {
  const demand = runnerDemand(command, undefined, 1, {});
  return (
    demand.kind === 'cargo' ||
    demand.kind === 'cargo-mutants' ||
    (demand.kind === 'nextest' && !PREBUILT_NEXTEST_PATTERN.test(command))
  );
}

/** Plugin executors the plugin's own build runs: they load from a prior dist, so none can wait for `plugin:build`. */
export const BOOTSTRAP_PLUGIN_EXECUTORS: ReadonlySet<string> = new Set([
  TYPESCRIPT_EMIT_EXECUTOR,
  SCRIPTC_NATIVE_EXECUTOR,
]);

/**
 * Pure prerequisite edge ensuring a workspace-owned plugin's executors are built before any
 * non-bootstrap plugin executor runs.
 */
export function pluginBuildDependsOnForProject(
  pluginProjectName: string | undefined,
  executor: string | undefined,
): TaskDependencySpec[] {
  if (pluginProjectName === undefined || executor === undefined) return [];
  if (!executor.startsWith(`${PLUGIN_PACKAGE}:`) || BOOTSTRAP_PLUGIN_EXECUTORS.has(executor)) return [];
  return [{ projects: [pluginProjectName], target: 'build' }];
}

/**
 * Merge compatible inferred bounded-exec options (such as `cwd`, `parallelism`, `idleTimeoutMs`,
 * `killAfterMs`, and `env`) beneath a declared `nativeTest` override so declaring `nativeTest`
 * never silently discards inferred workspace `cwd` or serial-group `parallelism: 1`.
 */
export function mergeNativeTestTargetOptions(
  inferred: TargetOptionsSpec | undefined,
  declared: DeclaredNativeTestOptions,
): NativeBoundedExecOptions {
  const inferredNativeCommand =
    inferred !== undefined && 'nativeTest' in inferred && inferred.nativeTest !== undefined
      ? inferred.command
      : undefined;
  const inferredCwd = inferred !== undefined && 'cwd' in inferred ? inferred.cwd : undefined;
  const inferredEnv = inferred !== undefined && 'env' in inferred ? inferred.env : undefined;
  const inferredParallelism = inferred !== undefined && 'parallelism' in inferred ? inferred.parallelism : undefined;
  const inferredIdleTimeoutMs =
    inferred !== undefined && 'idleTimeoutMs' in inferred ? inferred.idleTimeoutMs : undefined;
  const inferredTimeoutMs = inferred !== undefined && 'timeoutMs' in inferred ? inferred.timeoutMs : undefined;
  const inferredCpuActiveTimeoutMs =
    inferred !== undefined && 'cpuActiveTimeoutMs' in inferred ? inferred.cpuActiveTimeoutMs : undefined;
  const inferredKillAfterMs = inferred !== undefined && 'killAfterMs' in inferred ? inferred.killAfterMs : undefined;
  const inferredExclusive = inferred !== undefined && 'exclusive' in inferred ? inferred.exclusive : undefined;
  const inferredForwardAllArgs =
    inferred !== undefined && 'forwardAllArgs' in inferred ? inferred.forwardAllArgs : undefined;
  const inferredArgs = inferred !== undefined && 'args' in inferred ? inferred.args : undefined;
  const inferredTemplateClones =
    inferred !== undefined && 'templateClones' in inferred ? inferred.templateClones : undefined;
  const mergedEnv =
    inferredEnv !== undefined || declared.env !== undefined ? { ...inferredEnv, ...declared.env } : undefined;
  const effectiveCommand = declared.command ?? inferredNativeCommand;
  const effectiveCwd = declared.cwd ?? inferredCwd;
  const effectiveParallelism = declared.parallelism ?? inferredParallelism;
  const effectiveIdleTimeoutMs = declared.idleTimeoutMs ?? inferredIdleTimeoutMs;
  const effectiveTimeoutMs = declared.timeoutMs ?? inferredTimeoutMs;
  const effectiveCpuActiveTimeoutMs = declared.cpuActiveTimeoutMs ?? inferredCpuActiveTimeoutMs;
  const effectiveKillAfterMs = declared.killAfterMs ?? inferredKillAfterMs;
  const effectiveExclusive = declared.exclusive ?? inferredExclusive;
  const effectiveForwardAllArgs = declared.forwardAllArgs ?? inferredForwardAllArgs;
  const effectiveArgs =
    declared.args !== undefined
      ? typeof declared.args === 'string'
        ? declared.args
        : [...declared.args]
      : inferredArgs;
  const effectiveTemplateClones = declared.templateClones ?? inferredTemplateClones;
  return {
    nativeTest: declared.nativeTest,
    ...(effectiveCommand === undefined ? {} : { command: effectiveCommand }),
    ...(effectiveCwd === undefined ? {} : { cwd: effectiveCwd }),
    ...(mergedEnv === undefined ? {} : { env: mergedEnv }),
    ...(effectiveParallelism === undefined ? {} : { parallelism: effectiveParallelism }),
    ...(effectiveIdleTimeoutMs === undefined ? {} : { idleTimeoutMs: effectiveIdleTimeoutMs }),
    ...(effectiveTimeoutMs === undefined ? {} : { timeoutMs: effectiveTimeoutMs }),
    ...(effectiveCpuActiveTimeoutMs === undefined ? {} : { cpuActiveTimeoutMs: effectiveCpuActiveTimeoutMs }),
    ...(effectiveKillAfterMs === undefined ? {} : { killAfterMs: effectiveKillAfterMs }),
    ...(effectiveExclusive === undefined ? {} : { exclusive: effectiveExclusive }),
    ...(effectiveForwardAllArgs === undefined ? {} : { forwardAllArgs: effectiveForwardAllArgs }),
    ...(effectiveArgs === undefined ? {} : { args: effectiveArgs }),
    ...(effectiveTemplateClones === undefined ? {} : { templateClones: effectiveTemplateClones }),
  };
}

interface CargoPackageSelection {
  readonly valid: boolean;
  readonly workspace: boolean;
  readonly packages: readonly string[];
  readonly excludes: readonly string[];
  readonly manifestPaths: readonly string[];
}

function extractCargoPackageSelection(cargoArgs: readonly string[]): CargoPackageSelection {
  let workspace = false;
  const packages = new Set<string>();
  const excludes = new Set<string>();
  const manifestPaths = new Set<string>();
  for (let index = 0; index < cargoArgs.length; index += 1) {
    const arg = cargoArgs[index];
    if (arg === undefined || arg === '--') break;
    if (arg === '--workspace' || arg === '--all') {
      workspace = true;
      continue;
    }
    if (arg === '-p' || arg === '--package') {
      const value = cargoArgs[index + 1];
      if (value === undefined || value.startsWith('-')) {
        return { valid: false, workspace, packages: [], excludes: [], manifestPaths: [] };
      }
      packages.add(value);
      index += 1;
      continue;
    }
    if (arg.startsWith('--package=')) {
      const value = arg.slice('--package='.length);
      if (value.length === 0) return { valid: false, workspace, packages: [], excludes: [], manifestPaths: [] };
      packages.add(value);
      continue;
    }
    if (arg.startsWith('-p=') || (arg.startsWith('-p') && arg.length > 2)) {
      const value = arg.startsWith('-p=') ? arg.slice(3) : arg.slice(2);
      if (value.length === 0) return { valid: false, workspace, packages: [], excludes: [], manifestPaths: [] };
      packages.add(value);
      continue;
    }
    if (arg === '--exclude') {
      const value = cargoArgs[index + 1];
      if (value === undefined || value.startsWith('-')) {
        return { valid: false, workspace, packages: [], excludes: [], manifestPaths: [] };
      }
      excludes.add(value);
      index += 1;
      continue;
    }
    if (arg.startsWith('--exclude=')) {
      const value = arg.slice('--exclude='.length);
      if (value.length === 0) return { valid: false, workspace, packages: [], excludes: [], manifestPaths: [] };
      excludes.add(value);
      continue;
    }
    if (arg === '--manifest-path') {
      const value = cargoArgs[index + 1];
      if (value === undefined || value.startsWith('-')) {
        return { valid: false, workspace, packages: [], excludes: [], manifestPaths: [] };
      }
      manifestPaths.add(value);
      index += 1;
      continue;
    }
    if (arg.startsWith('--manifest-path=')) {
      const value = arg.slice('--manifest-path='.length);
      if (value.length === 0) return { valid: false, workspace, packages: [], excludes: [], manifestPaths: [] };
      manifestPaths.add(value);
      continue;
    }
  }
  return {
    valid: true,
    workspace,
    packages: [...packages].sort(),
    excludes: [...excludes].sort(),
    manifestPaths: [...manifestPaths].sort(),
  };
}

function sameCargoPackageSelection(left: CargoPackageSelection, right: CargoPackageSelection): boolean {
  return (
    left.valid &&
    right.valid &&
    left.workspace === right.workspace &&
    left.packages.length === right.packages.length &&
    left.packages.every((pkg, idx) => pkg === right.packages[idx]) &&
    left.excludes.length === right.excludes.length &&
    left.excludes.every((pkg, idx) => pkg === right.excludes[idx]) &&
    left.manifestPaths.length === right.manifestPaths.length &&
    left.manifestPaths.every((path, idx) => path === right.manifestPaths[idx])
  );
}

function describeCargoPackageSelection(selection: CargoPackageSelection): string {
  if (!selection.valid) return '<malformed package selection>';
  const parts: string[] = [];
  if (selection.workspace) parts.push('--workspace');
  for (const pkg of selection.packages) parts.push(`-p ${pkg}`);
  for (const pkg of selection.excludes) parts.push(`--exclude ${pkg}`);
  for (const path of selection.manifestPaths) parts.push(`--manifest-path ${path}`);
  return parts.length === 0 ? '<default workspace members>' : parts.join(' ');
}

/**
 * Canonical workspace-relative directory identity for `cwd` equivalence (`.` === `./`,
 * `packages/demo` === `packages/demo/`). Preserves leading `/` for root paths while stripping
 * non-root trailing slashes.
 */
export function normalizeDirectoryIdentity(dir: string): string {
  let normalized = posixNormalize(dir);
  while (normalized.length > 1 && normalized.endsWith('/')) {
    normalized = normalized.slice(0, -1);
  }
  return normalized === '' ? '.' : normalized;
}

export interface ValidateInferredNativeTestOverrideInput {
  readonly projectRoot: string;
  readonly targetName: string;
  readonly location: string;
  readonly inferredCargoArgs: readonly string[];
  readonly inferredCwd: string | undefined;
  readonly overrideNativeTest: NativeTestOptions | undefined;
  readonly overrideCwd: string | undefined;
  readonly malformedNativeTest?: boolean;
  readonly malformedCwd?: boolean;
  readonly resolveCwd?: (rawCwd: string, targetName: string) => string;
}

/**
 * Shared validator enforcing that an override (from `package.json`, `project.json`, or
 * `targetDefaults`, in base `options` or any `configurations.<name>`) does not diverge from an
 * inferred Cargo runner's package selection or Cargo workspace `cwd`.
 */
export function validateInferredNativeTestOverride(input: ValidateInferredNativeTestOverrideInput): void {
  const {
    projectRoot,
    targetName,
    location,
    inferredCargoArgs,
    inferredCwd,
    overrideNativeTest,
    overrideCwd,
    malformedNativeTest,
    malformedCwd,
  } = input;
  const resolveCwd = input.resolveCwd ?? ((rawCwd: string) => rawCwd);
  if (malformedNativeTest === true) {
    throw new Error(
      `${projectRoot}: target "${targetName}" (${location}) declares malformed nativeTest options on an inferred ` +
        'Cargo runner; supply a valid nativeTest object matching the inferred package selection or declare a separate custom target name',
    );
  }
  if (malformedCwd === true) {
    throw new Error(
      `${projectRoot}: target "${targetName}" (${location}) declares a non-string cwd on an inferred Cargo runner; ` +
        'keep the inferred Cargo workspace cwd or declare a separate custom target name',
    );
  }
  if (overrideNativeTest !== undefined) {
    const inferredSelection = extractCargoPackageSelection(inferredCargoArgs);
    const declaredSelection = extractCargoPackageSelection(overrideNativeTest.cargoArgs);
    if (!sameCargoPackageSelection(inferredSelection, declaredSelection)) {
      throw new Error(
        `${projectRoot}: target "${targetName}" (${location}) overrides nativeTest.cargoArgs package selection ` +
          `(${describeCargoPackageSelection(declaredSelection)}) in a way that diverges from the inferred ` +
          `runner's Cargo closure (${describeCargoPackageSelection(inferredSelection)}); keep the inferred ` +
          'package selection or declare a separate custom target name so cache inputs and lock scopes stay sound',
      );
    }
  }
  if (overrideCwd !== undefined && inferredCwd !== undefined) {
    const normalizedInferredCwd = normalizeDirectoryIdentity(inferredCwd);
    const resolvedOverrideCwd = normalizeDirectoryIdentity(resolveCwd(overrideCwd, targetName) || '.');
    if (resolvedOverrideCwd !== normalizedInferredCwd) {
      throw new Error(
        `${projectRoot}: target "${targetName}" (${location}) overrides cwd to "${resolvedOverrideCwd}", which ` +
          `diverges from the inferred Cargo runner workspace "${normalizedInferredCwd}"; keep the inferred cwd or ` +
          'declare a separate custom target name so cache inputs and lock scopes stay sound',
      );
    }
  }
}

/**
 * Pure merge pass for declared `bounded-exec` targets carrying `options.nativeTest`, preserving
 * compatible inferred options (`cwd`, `parallelism`, bounds, `env`), refusing package-selection
 * or Cargo-workspace `cwd` changes (whether base or configuration-level, and whether `executor`
 * is explicit or inherited) that would leave an inferred runner's Cargo closure stale, and
 * falling back to Cargo closure + nextest config inputs when no inputs were inferred.
 */
export function applyDeclaredNativeTestTargets(
  targets: Record<string, InferredTargetConfig>,
  declaredTargets: Readonly<Record<string, DeclaredTargetFacts>>,
  projectRoot: string,
  cargoWorkspaceProjectRoot: string | null,
  pluginNextestConfigInput?: TaskInputSpec,
  resolveCwd: (rawCwd: string, targetName: string) => string = (rawCwd) => rawCwd,
): void {
  for (const [name, declared] of Object.entries(declaredTargets)) {
    const existingTarget = targets[name];
    const effectiveExecutor = declared.executor ?? existingTarget?.executor;
    if (effectiveExecutor !== BOUNDED_EXEC_EXECUTOR) continue;
    const inferredNativeTest =
      existingTarget?.options !== undefined &&
      'nativeTest' in existingTarget.options &&
      existingTarget.options.nativeTest !== undefined
        ? existingTarget.options.nativeTest
        : undefined;
    const inferredCwd =
      existingTarget?.options !== undefined &&
      'cwd' in existingTarget.options &&
      typeof existingTarget.options.cwd === 'string'
        ? existingTarget.options.cwd
        : undefined;
    if (inferredNativeTest !== undefined) {
      validateInferredNativeTestOverride({
        projectRoot,
        targetName: name,
        location: 'options',
        inferredCargoArgs: inferredNativeTest.cargoArgs,
        inferredCwd,
        overrideNativeTest: declared.nativeTestOptions?.nativeTest ?? declared.options?.nativeTest,
        overrideCwd: declared.nativeTestOptions?.cwd ?? declared.options?.cwd,
        malformedNativeTest: declared.options?.malformedNativeTest,
        malformedCwd: declared.options?.malformedCwd,
        resolveCwd,
      });
      if (declared.configurations !== undefined) {
        for (const [cfgName, cfgFacts] of Object.entries(declared.configurations)) {
          validateInferredNativeTestOverride({
            projectRoot,
            targetName: name,
            location: `configurations.${cfgName}`,
            inferredCargoArgs: inferredNativeTest.cargoArgs,
            inferredCwd,
            overrideNativeTest: cfgFacts.nativeTest,
            overrideCwd: cfgFacts.cwd,
            malformedNativeTest: cfgFacts.malformedNativeTest,
            malformedCwd: cfgFacts.malformedCwd,
            resolveCwd,
          });
        }
      }
    }
    if (declared.nativeTestOptions === undefined) continue;
    targets[name] ??= {};
    const target = targets[name];
    target.executor = BOUNDED_EXEC_EXECUTOR;
    target.cache ??= true;
    target.metadata = { ...target.metadata, ...CARGO_PRODUCER_METADATA, smooTaskKind: 'test' };
    target.inputs ??= [
      CARGO_CLOSURE_INPUT,
      `{workspaceRoot}/${posixJoin(cargoWorkspaceProjectRoot ?? projectRoot, NEXTEST_REPO_CONFIG_PATH)}`,
      pluginNextestConfigInput ?? fileHashInput(PLUGIN_NEXTEST_CONFIG_PATH),
    ];
    target.options = mergeNativeTestTargetOptions(target.options, declared.nativeTestOptions);
  }
}

function extractOptionFactsFromSpec(
  raw: TargetOptionsSpec | Partial<TargetOptionsSpec> | undefined,
): DeclaredTargetOptionFacts | null {
  if (raw === undefined) return null;
  const command = 'command' in raw && typeof raw.command === 'string' ? raw.command : undefined;
  const args = 'args' in raw && (typeof raw.args === 'string' || Array.isArray(raw.args)) ? raw.args : undefined;
  const cwd = 'cwd' in raw && typeof raw.cwd === 'string' ? raw.cwd : undefined;
  const env = 'env' in raw && raw.env !== undefined ? raw.env : undefined;
  const hasNativeTest = 'nativeTest' in raw && raw.nativeTest !== undefined;
  const hasIdleTimeout = 'idleTimeoutMs' in raw && typeof raw.idleTimeoutMs === 'number';
  const hasNapiDebugEnv = env?.NAPI_DEBUG_ADDON === '1';
  return {
    ...(command !== undefined ? { command } : {}),
    ...(args !== undefined ? { args } : {}),
    ...(cwd !== undefined ? { cwd } : {}),
    ...(env !== undefined ? { env } : {}),
    ...(hasNativeTest ? { hasNativeTest: true } : {}),
    ...(hasIdleTimeout ? { hasIdleTimeout: true } : {}),
    ...(hasNapiDebugEnv ? { hasNapiDebugEnv: true } : {}),
  };
}

function boundedCommandFromOptionFacts(options: DeclaredTargetOptionFacts): string | null {
  if (typeof options.command !== 'string') return null;
  return boundedCommand({
    command: options.command,
    args: typeof options.args === 'string' ? options.args : options.args !== undefined ? [...options.args] : undefined,
  });
}

/**
 * Pure wiring of workspace-owned `procinfo` addon producer edges onto every `bounded-exec` target
 * that needs native process lineage or liveness inspection.
 */
export function wireProcinfoAddonConsumers(
  targets: Record<string, InferredTargetConfig>,
  declaredTargets: Readonly<Record<string, DeclaredTargetFacts>>,
  projectName: string,
  hostPlatform: NapiPlatform | null,
  procinfoDependsOn: readonly TaskDependencySpec[],
): void {
  if (procinfoDependsOn.length === 0) return;
  const isProcinfoProject = procinfoDependsOn.some((dep) => {
    if (typeof dep !== 'object' || dep === null) return false;
    const projects = dep.projects;
    return Array.isArray(projects) ? projects.includes(projectName) : projects === projectName;
  });
  for (const name of new Set([...Object.keys(targets), ...Object.keys(declaredTargets)])) {
    const declared = declaredTargets[name];
    const executor = declared?.executor !== undefined ? declared.executor : targets[name]?.executor;
    if (executor !== BOUNDED_EXEC_EXECUTOR || name === 'release-check') continue;
    if (isProcinfoProject && (name === 'cargo-napi' || name.startsWith('napi-'))) continue;
    const runs = collectOptionRuns(declared, targets[name]);
    const needsAddon = runs.some(
      (options) =>
        options.hasNativeTest === true ||
        runsAsCargoLeafCommand(boundedCommandFromOptionFacts(options) ?? '') ||
        options.hasIdleTimeout === true ||
        hostPlatform?.targetFamily === 'linux',
    );
    if (!needsAddon) continue;
    if (targets[name]?.executor !== undefined && targets[name]?.executor !== executor) targets[name] = {};
    targets[name] ??= {};
    const target = targets[name];
    target.dependsOn = [...(target.dependsOn ?? []), ...procinfoDependsOn];
  }
}

/**
 * Pure wiring of local `napi-debug` addon producer dependency and output-file input onto targets
 * declaring `NAPI_DEBUG_ADDON=1`.
 */
export function wireNapiDebugConsumers(
  targets: Record<string, InferredTargetConfig>,
  declaredTargets: Readonly<Record<string, DeclaredTargetFacts>>,
): void {
  if (targets['napi-debug'] === undefined) return;
  for (const name of new Set([...Object.keys(targets), ...Object.keys(declaredTargets)])) {
    const declared = declaredTargets[name];
    const runs = collectOptionRuns(declared, targets[name]);
    if (!runs.some((options) => options.hasNapiDebugEnv === true || options.env?.NAPI_DEBUG_ADDON === '1')) continue;
    const executor = declared?.executor !== undefined ? declared.executor : targets[name]?.executor;
    if (targets[name]?.executor !== undefined && targets[name]?.executor !== executor) {
      targets[name] = {};
    }
    targets[name] ??= {};
    const target = targets[name];
    const named = [...(target.dependsOn ?? []), ...(declared?.dependsOn ?? [])];
    if (!named.includes('napi-debug')) {
      target.dependsOn = [...(target.dependsOn ?? []), 'napi-debug'];
    }
    const inputs = target.inputs ?? (declared?.hasDeclaredInputs === true ? [] : ['default', '^production']);
    target.inputs = [...inputs, { dependentTasksOutputFiles: '**/*.node', transitive: false }];
  }
}

/**
 * Pure wiring of workspace-owned plugin build prerequisites onto every target running a
 * non-bootstrap `@smoothbricks/nx-plugin:*` executor.
 */
export function wirePluginBuildDependencies(
  targets: Record<string, InferredTargetConfig>,
  declaredTargets: Readonly<Record<string, DeclaredTargetFacts>>,
  packageName: string | undefined,
  pluginProjectName: string | undefined,
): void {
  if (packageName === PLUGIN_PACKAGE || pluginProjectName === undefined) return;
  for (const name of new Set([...Object.keys(targets), ...Object.keys(declaredTargets)])) {
    if (name === 'release-check') continue;
    const declared = declaredTargets[name];
    const executor = declared?.executor !== undefined ? declared.executor : targets[name]?.executor;
    const edge = pluginBuildDependsOnForProject(pluginProjectName, executor);
    if (edge.length === 0) continue;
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

function collectOptionRuns(
  declared: DeclaredTargetFacts | undefined,
  inferred: InferredTargetConfig | undefined,
): DeclaredTargetOptionFacts[] {
  const runs: DeclaredTargetOptionFacts[] = [];
  if (declared !== undefined) {
    if (declared.options !== undefined) runs.push(declared.options);
    if (declared.configurations !== undefined) runs.push(...Object.values(declared.configurations));
  }
  if (inferred !== undefined) {
    const inferredOpts = extractOptionFactsFromSpec(inferred.options);
    if (inferredOpts !== null) runs.push(inferredOpts);
    if (inferred.configurations !== undefined) {
      for (const cfg of Object.values(inferred.configurations)) {
        const cfgOpts = extractOptionFactsFromSpec(cfg);
        if (cfgOpts !== null) runs.push(cfgOpts);
      }
    }
  }
  return runs;
}

/**
 * Pure detection of Bun test targets that load a ttsc preload (via CLI flag or `bunfig.toml`).
 */
export function detectTtscPreloadedTestTargets(
  fs: WorkspaceFs,
  projectRoot: string,
  targets: Readonly<Record<string, InferredTargetConfig>>,
  declaredTargets: Readonly<Record<string, DeclaredTargetFacts>>,
  resolveCwd: (rawCwd: string, targetName: string) => string,
): TtscPreloadedTestBinding[] {
  const preloaded: TtscPreloadedTestBinding[] = [];
  for (const name of new Set([...Object.keys(targets), ...Object.keys(declaredTargets)])) {
    if (name === 'ttsc-plugin-hosts' || name.startsWith('ttsc-plugin-hosts-') || name === 'release-check') continue;
    for (const options of collectOptionRuns(declaredTargets[name], targets[name])) {
      if (typeof options.command !== 'string') continue;
      const command = boundedCommand({
        command: options.command,
        args:
          typeof options.args === 'string' ? options.args : options.args !== undefined ? [...options.args] : undefined,
      });
      const effectiveCwd = typeof options.cwd === 'string' ? resolveCwd(options.cwd, name) || '.' : projectRoot;
      if (bunTestCommandLoadsTtscPreloadFromFs(fs, command, effectiveCwd)) {
        preloaded.push({ name, effectiveCwd });
        break;
      }
    }
  }
  return preloaded;
}

/**
 * Pure Cargo finalization pass: creates `cargo-fetch` when `frozenCargoManifests` is non-empty,
 * wires the fetch prerequisite onto every frozen Cargo target, and appends Cargo toolchain,
 * profile env, runtime version, npm-package, and lock-scope inputs onto every cached Cargo target.
 */
export function finalizeCargoTargets(
  targets: Record<string, InferredTargetConfig>,
  facts: CargoTargetFinalizationFacts,
): void {
  if (facts.frozenCargoManifests.length > 0 && facts.cargoFetchedRuntimeInput !== null) {
    const sortedManifests = [...facts.frozenCargoManifests].sort();
    targets[CARGO_FETCH_TARGET] = inferCargoFetchTarget({
      projectRoot: facts.projectRoot,
      manifests: sortedManifests,
      fetchedRuntimeInput: facts.cargoFetchedRuntimeInput,
    });
    for (const [name, target] of Object.entries(targets)) {
      if (name === CARGO_FETCH_TARGET) continue;
      if (runsFrozenCargo(targetCommandText(target))) {
        target.dependsOn = [CARGO_FETCH_TARGET, ...(target.dependsOn ?? [])];
      }
    }
  } else if (facts.cargoWorkspaceRootProjectName !== null) {
    const rootFetch = cargoTargetDependency(facts.projectName, {
      projectName: facts.cargoWorkspaceRootProjectName,
      targetName: CARGO_FETCH_TARGET,
    });
    for (const target of Object.values(targets)) {
      if (runsFrozenCargo(targetCommandText(target))) {
        target.dependsOn = [rootFetch, ...(target.dependsOn ?? [])];
      }
    }
  }

  for (const [name, target] of Object.entries(targets)) {
    const text = targetCommandText(target);
    if (!runsFrozenCargo(text) && name !== CARGO_FETCH_TARGET) continue;
    target.outputs ??= [];
    if (!target.cache) continue;
    const rawOptions = target.options;
    const cwd = rawOptions !== undefined && 'cwd' in rawOptions ? rawOptions.cwd : undefined;
    const hasNativeTest = rawOptions !== undefined && 'nativeTest' in rawOptions && rawOptions.nativeTest !== undefined;
    const versions = cargoRuntimeVersionSuffix(name, text);
    const inputs = target.inputs ?? [...CARGO_INPUTS];
    const namesPackages = inputs.some(
      (input) => typeof input === 'object' && 'externalDependencies' in input && !isCargoLockInput(input),
    );
    const namesLock = inputs.some((input) => input === CARGO_CLOSURE_INPUT || isCargoLockInput(input));
    const lockDirectory = typeof cwd === 'string' ? facts.resolveLockDirectory(cwd, name) || '.' : facts.projectRoot;
    target.inputs = [
      ...inputs,
      ...cargoToolchainInputs(),
      ...(hasNativeTest ? [{ env: 'CARGO_BUILD_TARGET' }, { env: 'NEXTEST_PROFILE' }] : []),
      cargoRuntimeInput(lockDirectory, `rustc -vV && cargo -V${versions}`),
      ...(namesPackages
        ? []
        : [{ externalDependencies: cargoCommandNpmPackages(target, text, facts.pluginInstalled) }]),
      ...(namesLock
        ? []
        : facts.hasCargoSourcesUnder(lockDirectory)
          ? [{ externalDependencies: [cargoLockNodeName(lockDirectory)] }]
          : [UNRESOLVED_CARGO_LOCK_INPUT]),
    ];
  }
}

/**
 * Pure finalization of `typecheck-tests.dependsOn` once `tsc-js` / `build` targets are known.
 */
export function finalizeTypecheckTestsDependencies(
  targets: Record<string, InferredTargetConfig>,
  hasLibTsconfig: boolean,
  typecheckDependsOn: readonly string[],
): void {
  if (targets['typecheck-tests'] === undefined) return;
  if (hasLibTsconfig) {
    targets['typecheck-tests'].dependsOn = ['^*-js', 'tsc-js', 'typecheck', ...typecheckDependsOn];
  } else if (targets.build !== undefined) {
    targets['typecheck-tests'].dependsOn = ['^*-js', 'build', ...typecheckDependsOn];
  }
}

/**
 * Pure wiring of `ttsc-plugin-hosts` and each preloaded Bun test target's dependency and `TTSC_CACHE_DIR`.
 *
 * A preloaded test depends on its own project's hosts, which it loads, and on the hosts of every workspace package its
 * compile reaches (`dependencyProjects`, transitively): its ttsc compile lists the root of each, where that package's hosts
 * task writes `.cache/ttsc-plugin-hosts`, and ttsc refuses a generation whose listings moved while it compiled
 * (`TtscUnstableGenerationError`, "graph/accessible-entries-changed").
 */
export function wireTtscPreloadedTestTargets(
  targets: Record<string, InferredTargetConfig>,
  declaredTargets: Readonly<Record<string, DeclaredTargetFacts>>,
  projectRoot: string,
  preloadedTests: readonly TtscPreloadedTestBinding[],
  hostTarget: InferredTargetConfig | null,
  dependencyProjects: readonly string[],
  projectName?: string,
): void {
  if (preloadedTests.length === 0) return;
  const declaredHostTarget = declaredTargets['ttsc-plugin-hosts'];
  const keepsSplitHostAggregate = declaredHostTarget?.executor === 'nx:noop';
  if (!keepsSplitHostAggregate && hostTarget !== null) {
    targets['ttsc-plugin-hosts'] = hostTarget;
  }
  // Include the project itself alongside its workspace dependency closure once outside the loop so Nx
  // never rejects `{ projects: [...], target: 'ttsc-plugin-hosts' }` when every dependency lacks a hosts target.
  const depHostProjects =
    dependencyProjects.length === 0
      ? null
      : projectName !== undefined && !dependencyProjects.includes(projectName)
        ? [projectName, ...dependencyProjects]
        : [...dependencyProjects];
  for (const { name, effectiveCwd } of preloadedTests) {
    const declaredSummary = declaredTargets[name];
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
    if (depHostProjects !== null) {
      target.dependsOn = [...(target.dependsOn ?? []), { projects: [...depHostProjects], target: 'ttsc-plugin-hosts' }];
    }
    const relCacheDir = ttscPluginHostsCacheDirForCwd(projectRoot, effectiveCwd);
    const rawOptions = target.options;
    const existingEnv =
      rawOptions !== undefined && 'env' in rawOptions && rawOptions.env !== undefined ? rawOptions.env : {};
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

/**
 * Pure project-level `namedInputs` builder (`bunLockScope`, `typecheckCompiler`, versionless inputs,
 * `cargoToolchain`, `goToolchain`, `cargoClosure`, and declared per-crate `cargoCrateClosures`).
 */
export function inferProjectNamedInputs(facts: ProjectNamedInputsFacts): NamedInputsMap {
  const allTargetNames = [...Object.keys(facts.targets), ...facts.declaredTargetNames];
  const typecheckCompilerInputs =
    facts.targets.typecheck === undefined ||
    facts.targets.typecheck.executor !== 'nx:run-commands' ||
    replacesDeclaredTargetCommand(facts.declaredTypecheck, facts.targets.typecheck.executor)
      ? []
      : facts.typecheckCompilerInputs;
  const namedInputs: NamedInputsMap = {
    [BUN_LOCK_SCOPE_NAMED_INPUT]: [facts.projectBunLockInput],
    ...(typecheckCompilerInputs.length === 0 ? {} : { [TYPECHECK_COMPILER_NAMED_INPUT]: [...typecheckCompilerInputs] }),
    ...(facts.versionlessProjectInputs === null
      ? {}
      : {
          [VERSIONLESS_PRODUCTION_INPUT]: ['production', ...facts.versionlessProjectInputs],
          [VERSIONLESS_DEFAULT_INPUT]: ['default', ...facts.versionlessProjectInputs],
        }),
    ...(allTargetNames.some((name) => name.startsWith('cargo-') || name.startsWith('napi-'))
      ? { [CARGO_TOOLCHAIN_NAMED_INPUT]: cargoToolchainInputs() }
      : {}),
    ...(facts.hasGoModule ||
    allTargetNames.some(
      (name) => name.startsWith('go-') || name === 'ttsc-plugin-hosts' || name.startsWith('ttsc-plugin-hosts-'),
    )
      ? { [GO_TOOLCHAIN_NAMED_INPUT]: goToolchainInputs() }
      : {}),
    ...(facts.cargoClosureInputs === null ? {} : { [CARGO_CLOSURE_INPUT]: [...facts.cargoClosureInputs] }),
  };
  if (facts.crateClosureNamedInputs !== undefined) {
    const manifestPath = facts.packageJsonPath ?? posixJoin(facts.projectRoot, 'package.json');
    for (const [inputName, crateInputsList] of Object.entries(facts.crateClosureNamedInputs)) {
      if (inputName in namedInputs) {
        throw new Error(`${manifestPath}: cargoCrateClosures key "${inputName}" collides with an inferred namedInput`);
      }
      namedInputs[inputName] = [...crateInputsList];
    }
  }
  return namedInputs;
}

/**
 * Pure extraction of every `cargo-lock:<dir>` directory referenced across target inputs and named inputs.
 */
export function collectReferencedCargoLockDirectories(
  inputLists: readonly (readonly TaskInputSpec[] | undefined)[],
): string[] {
  const directories = new Set<string>();
  for (const inputs of inputLists) {
    if (inputs === undefined) continue;
    for (const input of inputs) {
      if (typeof input !== 'object' || input === null || !('externalDependencies' in input)) continue;
      for (const name of input.externalDependencies) {
        if (name.startsWith(CARGO_LOCK_NODE_PREFIX)) {
          directories.add(name.slice(CARGO_LOCK_NODE_PREFIX.length));
        }
      }
    }
  }
  return [...directories].sort();
}

/**
 * Complete shared pure finalization pass over a project's assembled targets and acquired facts.
 * Runs declared `nativeTest` option merging, `procinfo` addon and `napi-debug` consumer wiring,
 * Cargo fetch/toolchain/lock wiring, host-native aliases, build aggregate, `typecheck-tests`
 * dependency wiring, `ttsc-plugin-hosts` consumer wiring, semantic task-kind metadata,
 * workspace-owned plugin prerequisites, project `namedInputs` (including per-crate closures),
 * and referenced Cargo lock-scope directories in one canonical order.
 */
export function finalizeProjectInference(facts: FinalizeProjectInferenceFacts): FinalizedProjectInference {
  const { targets, declaredTargets } = facts;
  const declaredTargetNames = Object.keys(declaredTargets);

  applyDeclaredNativeTestTargets(
    targets,
    declaredTargets,
    facts.projectRoot,
    facts.cargoWorkspaceProjectRoot ?? null,
    facts.pluginNextestConfigInput,
    facts.cargo.resolveLockDirectory,
  );

  wireProcinfoAddonConsumers(
    targets,
    declaredTargets,
    facts.projectName,
    facts.hostPlatform,
    facts.procinfoDependsOn ?? [],
  );

  wireNapiDebugConsumers(targets, declaredTargets);

  finalizeCargoTargets(targets, facts.cargo);

  Object.assign(
    targets,
    inferHostNativeTargets({
      declaredTargetNames,
      inferredTargetNames: Object.keys(targets),
      hostPlatform: facts.hostPlatform,
      hasCargoNapi: targets['cargo-napi'] !== undefined,
    }),
  );

  if (facts.hasOrdinaryBuildOutputTarget) {
    targets.build = inferBuildAggregateTarget({
      declaredTargetNames,
      inferredTargetNames: Object.keys(targets),
      hostPlatform: facts.hostPlatform,
    });
  }

  finalizeTypecheckTestsDependencies(targets, facts.hasLibTsconfig, facts.typecheckDependsOn);

  wireTtscPreloadedTestTargets(
    targets,
    declaredTargets,
    facts.projectRoot,
    facts.ttscPreloadedTests,
    facts.ttscHostTarget,
    facts.ttscDependencyProjects,
    facts.projectName,
  );

  const host = facts.hostPlatform === null ? undefined : hostPlatformTag(facts.hostPlatform);
  for (const name of new Set([...Object.keys(targets), ...declaredTargetNames])) {
    const target = targets[name];
    const declared = declaredTargets[name];
    const inferredOptions = target?.options;
    const platform =
      resolveTargetPlatform(name, declared?.platform ?? target?.metadata?.platform, facts.platforms) ??
      (host === undefined || (declared?.outputs ?? target?.outputs ?? []).length === 0
        ? undefined
        : nativeOutputPlatform(
            {
              executor: declared?.executor ?? target?.executor,
              command:
                declared?.command ??
                declared?.options?.command ??
                (inferredOptions !== undefined && 'command' in inferredOptions ? inferredOptions.command : undefined),
              triple:
                declared?.nativeTriple ??
                (inferredOptions !== undefined && 'triple' in inferredOptions
                  ? inferredOptions.triple
                  : inferredOptions !== undefined && 'target' in inferredOptions
                    ? inferredOptions.target
                    : undefined),
            },
            host,
          ));
    const command =
      declared?.command ??
      declared?.options?.command ??
      (inferredOptions !== undefined && 'command' in inferredOptions ? inferredOptions.command : undefined);
    const rawCwd =
      declared?.options?.cwd ??
      (inferredOptions !== undefined && 'cwd' in inferredOptions && typeof inferredOptions.cwd === 'string'
        ? inferredOptions.cwd
        : '');
    const executes =
      command === undefined ? [] : executedWorkspacePaths(command, rawCwd.replace('{projectRoot}', facts.projectRoot));
    if (platform !== undefined || executes.length > 0) {
      targets[name] = {
        ...target,
        metadata: {
          ...target?.metadata,
          ...(platform !== undefined ? { platform } : {}),
          ...(executes.length > 0 ? { executes } : {}),
        },
      };
    }
  }
  applyInferredTaskKindMetadata(targets);

  wirePluginBuildDependencies(targets, declaredTargets, facts.packageName, facts.pluginProjectName);

  const namedInputs = inferProjectNamedInputs({
    projectRoot: facts.projectRoot,
    packageJsonPath: facts.packageJsonPath,
    targets,
    declaredTargetNames,
    declaredTypecheck: declaredTargets.typecheck,
    projectBunLockInput: facts.projectBunLockInput,
    typecheckCompilerInputs: facts.typecheckCompilerInputs,
    versionlessProjectInputs: facts.versionlessProjectInputs,
    hasGoModule: facts.hasGoModule,
    cargoClosureInputs: facts.cargoClosureInputs,
    crateClosureNamedInputs: facts.crateClosureNamedInputs,
  });

  const referencedCargoLockDirectories = collectReferencedCargoLockDirectories([
    ...Object.values(targets).map((target) => target.inputs),
    ...Object.values(declaredTargets).map((target) => target.inputs),
    ...Object.values(namedInputs),
  ]);

  return { targets, namedInputs, referencedCargoLockDirectories };
}

/**
 * One triple's test archives, and the targets that EXECUTE them.
 *
 * Cargo tests split into an archive build and a run on the target OS: the archive
 * build runs anywhere its triple can be compiled (a Darwin archive on Linux
 * through the sealed darwinCross SDK), and the run executes the archived binaries
 * where the triple is native. Each slice of a crate (see `planCargoArchiveSlices`)
 * is one `cargo-nextest nextest archive` whose tarball is the target's declared
 * output, so it caches and travels on its own. Same tool config layering and
 * `--workspace-remap .` on the run as the in-place runners; `--target <triple>`
 * and an archive file per triple, because those archives coexist as declared Nx
 * outputs and one path for two triples would let a restored cache serve the wrong
 * machine's binaries.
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
 * The RUNNER depends on its archive and is keyed on the archive's bytes, the
 * binaries it runs, never on the sources: a key of sources would vouch for
 * binaries this machine did not build. Two inputs say so, one per way the
 * archive comes. As its dependency's output, which makes Nx hash the runner
 * only after the archive is built. As the file's own bytes, because CI runs the
 * runner with task dependencies excluded on the machine the archive arrived on,
 * and Nx hashes no outputs of a dependency it excluded. It is also the one cargo
 * target that needs no cargo: `nextest run --archive-file` extracts prebuilt
 * binaries and never invokes cargo (measured, zero invocations).
 */
export function createCargoCrossTestTargets(
  slicesFor: (
    dir: string,
    name: string,
  ) => readonly {
    readonly id: string;
    readonly lib: boolean;
    readonly bins: boolean;
    readonly tests: readonly string[];
  }[],
  arrivedFileHashInput: (file: string) => { runtime: string },
  readPlan: CargoWorkspaceReadPlan,
  toolConfig: string,
  crossTarget: { readonly target: string; readonly cargo?: string },
  pluginInstalled: boolean,
): Record<string, InferredTargetConfig> {
  const projectRoot = readPlan.projectRoot;
  const { target: triple, cargo } = crossTarget;
  const archiveExecutor = 'nx:run-commands';
  const runExecutor = BOUNDED_EXEC_EXECUTOR;

  const makeArchiveTarget = (
    archiveFile: string,
    selectionFlags: string,
    inputs: readonly TaskInputSpec[],
    extraDependsOn: readonly TaskDependencySpec[],
    /** The lock reach the inputs lack: a crate's closure inputs already name its lock scope. */
    lockInputs: readonly TaskInputSpec[],
  ): InferredTargetConfig => {
    const archiveCommand = [
      `mkdir -p ${posixDirname(archiveFile)}`,
      `cargo-nextest nextest archive ${selectionFlags} --target ${triple} --frozen ` +
        `--archive-file ${archiveFile} --user-config-file none ${toolConfig}`,
    ].join(' && ');
    return {
      executor: archiveExecutor,
      metadata: { ...CARGO_PRODUCER_METADATA, platform: archiveRunnerPlatform(triple), targetTriple: triple },
      cache: true,
      inputs: [
        ...inputs,
        `{projectRoot}/${NEXTEST_REPO_CONFIG_PATH}`,
        ...cargoToolchainInputs(),
        ...(cargo === undefined ? [] : [`{projectRoot}/${cargo}`]),
        cargoRuntimeInput(projectRoot, 'rustc -vV && cargo -V && cargo nextest --version'),
        {
          externalDependencies: cargoCommandNpmPackages({ executor: archiveExecutor }, archiveCommand, pluginInstalled),
        },
        ...lockInputs,
      ],
      outputs: [`{projectRoot}/${archiveFile}`],
      dependsOn: [CARGO_FETCH_TARGET, ...extraDependsOn],
      options: {
        command: archiveCommand,
        cwd: projectRoot,
        ...(cargo === undefined ? {} : { env: { CARGO: cargo } }),
      },
    };
  };

  const makeRunnerTarget = (archiveFile: string, archiveTarget: string, lockNode: string): InferredTargetConfig => {
    const runCommand =
      `cargo-nextest nextest run --archive-file ${archiveFile} --workspace-remap . ` +
      `--no-tests=pass --user-config-file none ${toolConfig}`;
    return {
      executor: runExecutor,
      metadata: { platform: archiveRunnerPlatform(triple) },
      cache: true,
      inputs: [
        // The dependency's output defers Nx's hash until the archive is built (nx hash-task.js
        // readsDependencyOutputs); the file's bytes key the run when CI excludes that dependency.
        { dependentTasksOutputFiles: posixJoin(projectRoot, archiveFile), transitive: false },
        arrivedFileHashInput(posixJoin(projectRoot, archiveFile)),
        `{projectRoot}/${NEXTEST_REPO_CONFIG_PATH}`,
        fileHashInput(PLUGIN_NEXTEST_CONFIG_PATH),
        ...cargoToolchainInputs(),
        cargoRuntimeInput(projectRoot, 'cargo-nextest nextest --version'),
        { externalDependencies: cargoCommandNpmPackages({ executor: runExecutor }, runCommand, pluginInstalled) },
        { externalDependencies: [lockNode] },
      ],
      outputs: [],
      dependsOn: [archiveTarget],
      options: {
        command: runCommand,
        cwd: projectRoot,
        idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
      },
    };
  };

  const plans = [...readPlan.packages].sort((left, right) => left.packageName.localeCompare(right.packageName));
  if (plans.length === 0) {
    const archiveFile = cargoCrossTestArchiveFile(triple);
    const archiveTarget = cargoCrossTestArchiveTargetName(triple);
    const lockNode = cargoLockNodeName(projectRoot);
    return {
      [archiveTarget]: makeArchiveTarget(
        archiveFile,
        '--workspace',
        readPlan.workspaceCargoReads.inputs,
        readPlan.workspaceCargoReads.dependsOn ?? [],
        [{ externalDependencies: [lockNode] }],
      ),
      [cargoCrossTestTargetName(triple)]: makeRunnerTarget(archiveFile, archiveTarget, lockNode),
    };
  }

  const out: Record<string, InferredTargetConfig> = {};
  const leafArchiveNames: string[] = [];
  const leafRunnerNames: string[] = [];
  for (const plan of plans) {
    const pkgName = plan.packageName;
    const lockNode = cargoLockNodeName(posixJoin(projectRoot, plan.dir));
    // invariant[QUAD-NESTED-LOOP; bound <= 16]: a crate splits into a few slices of its integration tests
    for (const slice of slicesFor(plan.dir, pkgName)) {
      const archiveFile = cargoCrossTestArchiveFile(triple, slice.id);
      const leafArchiveName = cargoCrossTestCrateArchiveTargetName(slice.id, triple);
      const leafRunnerName = cargoCrossTestCrateTargetName(slice.id, triple);
      const selection = [
        `--package ${pkgName}`,
        ...(slice.lib ? ['--lib'] : []),
        ...(slice.bins ? ['--bins'] : []),
        ...slice.tests.map((name) => `--test ${name}`),
      ].join(' ');
      out[leafArchiveName] = makeArchiveTarget(
        archiveFile,
        selection,
        plan.reads.inputs,
        plan.reads.dependsOn ?? [],
        [],
      );
      out[leafRunnerName] = makeRunnerTarget(archiveFile, leafArchiveName, lockNode);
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
const MAX_INTEGRATION_TESTS_PER_ARCHIVE = 3;
const SPLIT_CRATE_INTEGRATION_TEST_THRESHOLD = 4;
export function planCargoArchiveSlices(facts: {
  readonly packageName: string;
  readonly tests: readonly string[];
  readonly hasLib: boolean;
  readonly hasBins: boolean;
  readonly isProcMacro?: boolean;
}): CargoCrateArchiveSlice[] {
  const { packageName, hasBins } = facts;
  const isProcMacro = facts.isProcMacro === true;
  // Cargo always compiles a proc-macro crate's [lib] unit tests for the host triple,
  // never `--target <triple>`, so archiving `--lib` (or bare `--package`) into a foreign
  // target archive packs an unexecutable host binary.
  const hasLib = !isProcMacro && facts.hasLib;
  const sortedTests = [...facts.tests].sort();
  if (isProcMacro) {
    if (!hasBins && sortedTests.length === 0) return [];
    if (sortedTests.length <= SPLIT_CRATE_INTEGRATION_TEST_THRESHOLD) {
      return [{ id: packageName, lib: false, bins: hasBins, tests: sortedTests }];
    }
  }
  const wholeCrate: CargoCrateArchiveSlice = {
    id: packageName,
    lib: false,
    bins: false,
    tests: [],
  };
  if (sortedTests.length <= SPLIT_CRATE_INTEGRATION_TEST_THRESHOLD) return [wholeCrate];
  const slices: CargoCrateArchiveSlice[] = [];
  // When a split crate also declares `[[bin]]` targets (e.g. `test = false` helper binaries
  // spawned by unit tests), Cargo only builds non-test package binaries when at least one
  // `--test <name>` target is selected; `--lib --bins` alone omits them from the archive.
  let remainingTests = sortedTests;
  if (hasLib || hasBins) {
    const firstTest = hasBins ? remainingTests[0] : undefined;
    const pairedTests = firstTest !== undefined ? [firstTest] : [];
    if (pairedTests.length > 0) remainingTests = remainingTests.slice(1);
    slices.push({
      id: `${packageName}-lib`,
      lib: hasLib,
      bins: hasBins,
      tests: pairedTests,
    });
  }
  for (let index = 0; index < remainingTests.length; index += MAX_INTEGRATION_TESTS_PER_ARCHIVE) {
    const chunk = remainingTests.slice(index, index + MAX_INTEGRATION_TESTS_PER_ARCHIVE);
    const part = Math.floor(index / MAX_INTEGRATION_TESTS_PER_ARCHIVE) + 1;
    slices.push({
      id: `${packageName}-tests${part}`,
      lib: false,
      bins: false,
      tests: chunk,
    });
  }
  return slices.length > 0 ? slices : [wholeCrate];
}
