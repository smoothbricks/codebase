/**
 * Canonical, runtime-free target inference planners shared by `@smoothbricks/nx-plugin`
 * and downstream consumers (including static TypeScript compilers resolving the `"scriptc"`
 * export condition).
 *
 * Every function in this module is pure: zero `@nx/devkit`, `nx/*`, `node:*`, `typia`, or
 * external runtime dependencies. Filesystem queries go through the injected {@link WorkspaceFs}
 * interface so host plugins, static compilers, and unit tests all run the exact same logic.
 */

import {
  ALL_VERDICTS_EXECUTOR,
  type AllVerdictsOptions,
  BOUNDED_EXEC_EXECUTOR,
  BOUNDED_TEST_IDLE_TIMEOUT_MS,
  BOUNDED_TEST_KILL_AFTER_MS,
  BUILD_OUTPUT_SEGMENTS,
  type BuildAggregateFacts,
  CARGO_CROSS_LINT_COMMAND,
  CARGO_CROSS_LINT_TARGET,
  CARGO_INPUTS,
  CARGO_LINT_CLIPPY_COMMAND,
  CARGO_PRODUCER_METADATA,
  CARGO_TEST_GROUP_PREFIX,
  CARGO_TEST_TARGET,
  cargoFetchCommand,
  type CargoFetchTargetInferenceInput,
  cargoFrozen,
  type CargoMemberTargetInferenceInput,
  type CargoPieceSpec,
  type CargoSerialGroupSpec,
  type CargoTargetRef,
  type CargoTestReadSpec,
  type CargoWorkspaceReadPlan,
  ESLINT_CONFIG_FILES,
  ESLINT_SOURCES_TOKEN,
  ESLINT_TYPED_CONFIG_FILES,
  GO_SCAN_SKIP_DIRS,
  goCrossTestBuildTargetName,
  type GoModuleDiscovery,
  type GoTargetInferenceInput,
  goToolchainInputs,
  type HostNativeTargetFacts,
  type InferredTargetConfig,
  inferredTaskKind,
  isBuildOutputTargetName,
  isTestNamespaceTargetName,
  isTestRunnerTargetName,
  LINT_BUN_ENV,
  LINT_BUN_INPUT,
  type LintCommandFacts,
  type LintTargetInferenceFacts,
  LOCAL_TYPED_LINTER_ENTRY,
  MUTATION_TIMEOUT_MS,
  type NapiPlatform,
  OXLINT_CONFIG_FILES,
  type PackageExportsValue,
  type PlannedLintCommands,
  PLUGIN_PACKAGE,
  runtimeInput,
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
  type TtscHostInferenceFacts,
  TYPECHECK_COMPILER_ENV,
  TYPECHECK_COMPILER_INPUT,
  TYPESCRIPT_EMIT_EXECUTOR,
  type WorkspaceFs,
} from './model.js';

/** Pure POSIX path normalization matching `node:path.posix.normalize` for workspace-relative and absolute paths. */
export function posixNormalize(input: string): string {
  const replaced = input.replaceAll('\\', '/');
  if (replaced === '') return '.';
  const isAbsolute = replaced.startsWith('/');
  const trailingSlash = replaced.length > 1 && replaced.endsWith('/');
  const parts = replaced.split('/');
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

/** Pure POSIX dirname matching `node:path.posix.dirname`. */
export function posixDirname(input: string): string {
  const replaced = input.replaceAll('\\', '/');
  if (replaced.length === 0) return '.';
  let end = replaced.length;
  while (end > 1 && replaced.charCodeAt(end - 1) === 47) {
    end -= 1;
  }
  const slash = replaced.lastIndexOf('/', end - 1);
  if (slash === -1) return '.';
  if (slash === 0) return '/';
  let rootEnd = slash;
  while (rootEnd > 1 && replaced.charCodeAt(rootEnd - 1) === 47) {
    rootEnd -= 1;
  }
  return replaced.slice(0, rootEnd);
}

/** Pure POSIX relative path computation matching `node:path.posix.relative` for workspace-relative paths. */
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

export function resolveHostPlatform(platform: string, architecture: string): NapiPlatform | null {
  const targetFamily = platform === 'darwin' ? 'macos' : platform === 'linux' ? 'linux' : null;
  const targetArchitecture = architecture === 'arm64' ? 'arm64' : architecture === 'x64' ? 'x64' : null;
  return targetFamily !== null && targetArchitecture !== null
    ? { architecture: targetArchitecture, targetFamily }
    : null;
}

export function sameHostPlatform(left: NapiPlatform, right: NapiPlatform | null): boolean {
  return left.architecture === right?.architecture && left.targetFamily === right.targetFamily;
}

/** The scriptc target writing `platform`'s executables; its suffix is the platform family the publish legs select. */
export function scriptcTargetName(platform: NapiPlatform): string {
  return `scriptc-${platform.architecture}-${platform.targetFamily}`;
}

export function inferHostPlatformTargetNames(
  targetNames: Iterable<string>,
  hostPlatform: NapiPlatform | null,
): string[] {
  if (hostPlatform === null) return [];
  const suffix = `-${hostPlatform.architecture}-${hostPlatform.targetFamily}`;
  return [...new Set(targetNames)].filter((name) => name.endsWith(suffix)).sort();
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
    return ` && cargo clippy -V${targetName === CARGO_CROSS_LINT_TARGET ? '' : ' && cargo fmt --version'}`;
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
    for (const entry of fs.readdir(dir)) {
      if (entry.isDirectory) {
        if (GO_SCAN_SKIP_DIRS.has(entry.name)) continue;
        walkGo(posixJoin(dir, entry.name));
      } else if (entry.isFile && entry.name.endsWith('.go')) {
        if (entry.name.endsWith('_test.go')) hasGoTests = true;
        if (!usesCgo) {
          const src = fs.readText(posixJoin(dir, entry.name));
          if (/^\s*import\s+"C"/m.test(src) || /import\s*\([^)]*"C"/s.test(src)) {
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

    targets['cargo-lint'] = {
      executor: 'nx:run-commands',
      metadata: CARGO_PRODUCER_METADATA,
      cache: true,
      inputs: [...readPlan.workspaceCargoInputs],
      outputs: [],
      options: {
        commands: ['cargo fmt --all --check', CARGO_LINT_CLIPPY_COMMAND],
        cwd: cargoWorkspaceRoot,
      },
    };
    validationTargets.push('cargo-lint');

    targets[CARGO_CROSS_LINT_TARGET] = {
      executor: 'nx:run-commands',
      metadata: CARGO_PRODUCER_METADATA,
      cache: true,
      inputs: [...readPlan.workspaceCargoInputs],
      outputs: [],
      options: {
        command: CARGO_CROSS_LINT_COMMAND,
        cwd: cargoWorkspaceRoot,
      },
    };

    targets.mutation = {
      executor: BOUNDED_EXEC_EXECUTOR,
      metadata: CARGO_PRODUCER_METADATA,
      cache: true,
      inputs: [...readPlan.workspaceCargoInputs, '{projectRoot}/**/.cargo/mutants.toml'],
      outputs: [`{workspaceRoot}/${posixJoin(cargoWorkspaceRoot, 'mutants.out')}`],
      options: { command: cargoFrozen('mutants --workspace'), cwd: cargoWorkspaceRoot, timeoutMs: MUTATION_TIMEOUT_MS },
    };

    targets.bench = {
      executor: 'nx:run-commands',
      metadata: CARGO_PRODUCER_METADATA,
      cache: true,
      inputs: [...readPlan.workspaceCargoInputs],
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
  if (!isCargoWorkspaceRoot && ownedPackages.length > 0) {
    targets['cargo-lint'] = {
      executor: 'nx:noop',
      cache: true,
      outputs: [],
      dependsOn: [
        cargoTargetDependency(projectName, {
          projectName: readPlan.rootProjectName,
          targetName: 'cargo-lint',
        }),
      ],
    };
    validationTargets.push('cargo-lint');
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
  return {
    executor: 'nx:run-commands',
    cache: true,
    inputs: [...cargoFetchInputs(input.projectRoot), input.fetchedRuntimeInput],
    outputs: [],
    options: {
      commands: sortedManifests.map(cargoFetchCommand),
      cwd: input.projectRoot,
    },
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
export function collectPackageHostTsconfigPathsFromFs(fs: WorkspaceFs, projectRoot: string): string[] {
  const found: string[] = [];
  const normalizedRoot = posixNormalize(projectRoot);
  const visit = (dir: string): void => {
    for (const entry of fs.readdir(dir)) {
      if (entry.isDirectory) {
        if (TTSC_HOST_TSCONFIG_SKIP_DIRS.has(entry.name)) continue;
        const childDir = posixJoin(dir, entry.name);
        if (dir !== normalizedRoot && fs.exists(posixJoin(childDir, 'package.json'))) continue;
        visit(childDir);
      } else if (entry.isFile && TTSC_HOST_TSCONFIG_NAMES.has(entry.name)) {
        found.push(posixJoin(dir, entry.name));
      }
    }
  };
  visit(normalizedRoot);
  return found.sort();
}

export function packageExportsLiveTypeScript(exportsField: PackageExportsValue | undefined): boolean {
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
        : [{ dependentTasksOutputFiles: '**/dist/bin/smoo-nx-prepare-ttsc-hosts.js', transitive: false }]),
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
  const directories: string[] = [];
  for (let directory = posixNormalize(projectRoot); ; directory = posixDirname(directory)) {
    directories.push(directory);
    if (directory === '.') return directories;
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
