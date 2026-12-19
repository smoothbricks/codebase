import { describe, expect, it } from 'bun:test';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, posix, resolve } from 'node:path';
import { useFixtureCargoHome } from '@smoothbricks/cargo-retain/testing/fixture-cargo-home';
import type { ProjectGraph } from 'nx/src/config/project-graph.js';
import { NativeTaskHasherImpl } from 'nx/src/hasher/native-task-hasher-impl.js';
import { filterUsingGlobPatterns } from 'nx/src/hasher/task-hasher.js';
import { WorkspaceContext } from 'nx/src/native/index.js';
import { createTaskGraph } from 'nx/src/tasks-runner/create-task-graph.js';
import typia from 'typia';
import { prepareCargoFixture } from './__tests__/cargo-fixture.js';
import { cargoClosureInputs, cargoCrateClosureInputs, indexedCargoSources } from './cargo-closure-input.js';
import { readCargoResolve, resolutionIndexOf } from './cargo-source-hash.js';
import { cargoPackagesTestInputs, cargoProducerOutputInputs, nextestToolConfigArg } from './cargo-workspace.js';
import { arrivedFileHashInput, createMetadata, createNodesV2ForPlatform, pluginInstalledIn } from './index.js';
import {
  applyDeclaredNativeTestTargets,
  boundedTestDefaults,
  boundedTimeoutDefaults,
  bunTestCommandLoadsTtscPreloadFromFs,
  cargoFetchInputs,
  cargoRuntimeVersionSuffix,
  collectLiveDepHostTsconfigPathsFromFs,
  collectPackageHostTsconfigPathsFromFs,
  createCargoTestArchiveTargets,
  detectTtscPreloadedTestTargets,
  discoverGoModuleFromFs,
  discoverTtscHostPlanFromFs,
  executedWorkspacePaths,
  finalizeProjectInference,
  inferBuildAggregateTarget,
  inferCargoFetchTarget,
  inferCargoWorkspaceTargets,
  inferGoTargets,
  inferHostNativeTargets,
  inferLintTarget,
  inferTestNamespaceDefaults,
  inferTtscPluginHostsTarget,
  inferTypescriptOutputs,
  inferTypescriptTargets,
  isBuildOutputPackageJson,
  isManagedPackageJsonSource,
  nativeOutputPlatform,
  packageExportsLiveTypeScript,
  planProjectLintCommands,
  posixDirname,
  posixJoin,
  posixNormalize,
  posixRelative,
  resolveHostPlatform,
  TTSC_PREPARE_HOST_OUTPUT_GLOBS,
  ttscPluginHostsCacheDirForCwd,
  typecheckCommand,
  typedConfigDirectories,
  typescriptEmitWrites,
  watchCommandFromTestCommand,
} from './inference.js';
import { hashVersionlessCrateManifests } from './manifest-hash.js';
import {
  ALL_VERDICTS_EXECUTOR,
  BOUNDED_EXEC_EXECUTOR,
  BOUNDED_TEST_IDLE_TIMEOUT_MS,
  BOUNDED_TEST_KILL_AFTER_MS,
  BUN_LOCK_SCOPE_NAMED_INPUT,
  CARGO_CLOSURE_INPUT,
  CARGO_CROSS_LINT_TARGET,
  CARGO_FETCH_TARGET,
  CARGO_PRODUCER_METADATA,
  CARGO_TEST_GROUP_PREFIX,
  CARGO_TEST_TARGET,
  CARGO_TOOLCHAIN_NAMED_INPUT,
  cargoCrossTestCrateArchiveTargetName,
  cargoFetchedInput,
  type CargoWorkspaceReadPlan,
  type DeclaredTargetFacts,
  ESLINT_SOURCES_TOKEN,
  fileHashInput,
  GO_TOOLCHAIN_NAMED_INPUT,
  goCrossTestBuildTargetName,
  goToolchainInputs,
  type InferredTargetConfig,
  NEXTEST_REPO_CONFIG_PATH,
  PLUGIN_NEXTEST_CONFIG_PATH,
  PLUGIN_PACKAGE,
  RELEASE_REWRITTEN_WORKSPACE_INPUTS,
  runtimeInput,
  TIDY_SOURCES_TOKEN,
  TYPECHECK_COMPILER_INPUT,
  TYPESCRIPT_EMIT_EXECUTOR,
  TYPESCRIPT_PATCH_INPUTS,
  WORKSPACE_TSCONFIG_BASE_INPUT,
  type WorkspaceDirEntry,
  type WorkspaceFs,
} from './model.js';

useFixtureCargoHome();

function memoryWorkspaceFs(files: Readonly<Record<string, string>>): WorkspaceFs {
  const normalizedFiles = new Map<string, string>();
  const dirs = new Set<string>(['.']);
  for (const [rawPath, content] of Object.entries(files)) {
    const filePath = posixNormalize(rawPath);
    normalizedFiles.set(filePath, content);
    let current = posixDirname(filePath);
    while (true) {
      dirs.add(current);
      if (current === '.' || current === '/') break;
      current = posixDirname(current);
    }
  }
  return {
    exists: (workspaceRelPath) => {
      const key = posixNormalize(workspaceRelPath);
      return normalizedFiles.has(key) || dirs.has(key);
    },
    readText: (workspaceRelPath) => {
      const key = posixNormalize(workspaceRelPath);
      const value = normalizedFiles.get(key);
      if (value === undefined) throw new Error(`ENOENT: ${key}`);
      return value;
    },
    readdir: (workspaceRelPath) => {
      const dir = posixNormalize(workspaceRelPath);
      const entries = new Map<string, WorkspaceDirEntry>();
      const prefix = dir === '.' ? '' : `${dir}/`;
      for (const filePath of normalizedFiles.keys()) {
        if (!filePath.startsWith(prefix)) continue;
        const rest = filePath.slice(prefix.length);
        const slash = rest.indexOf('/');
        if (slash === -1) {
          entries.set(rest, { name: rest, isDirectory: false, isFile: true });
        } else {
          const childDir = rest.slice(0, slash);
          entries.set(childDir, { name: childDir, isDirectory: true, isFile: false });
        }
      }
      return [...entries.values()].sort((left, right) => left.name.localeCompare(right.name));
    },
  };
}

function collectTransitiveImportSpecifiers(entryFiles: readonly string[]): {
  readonly external: string[];
  readonly visited: string[];
} {
  const visited = new Set<string>();
  const external = new Set<string>();
  const queue = [...entryFiles];
  const specifierPattern = /(?:import|export)\s+(?:type\s+)?(?:[\s\S]*?\s+from\s+)?['"]([^'"]+)['"]/g;
  while (queue.length > 0) {
    const current = queue.shift();
    if (current === undefined || visited.has(current)) continue;
    visited.add(current);
    const source = readFileSync(current, 'utf8');
    for (const match of source.matchAll(specifierPattern)) {
      const spec = match[1];
      if (spec === undefined) continue;
      if (spec.startsWith('./') || spec.startsWith('../')) {
        const candidateTs = resolve(dirname(current), spec.replace(/\.js$/, '.ts'));
        if (existsSync(candidateTs)) {
          queue.push(candidateTs);
        }
      } else {
        external.add(spec);
      }
    }
  }
  return {
    external: [...external].sort(),
    visited: [...visited].sort(),
  };
}

/** The shell command an inferred target runs ('' when it runs none). */
function commandOf(target: InferredTargetConfig | undefined): string {
  const options = target?.options;
  return options !== undefined && 'command' in options && typeof options.command === 'string' ? options.command : '';
}
describe('@smoothbricks/nx-plugin/model and /inference contracts', () => {
  it('keeps model.ts and inference.ts 100% free of @nx/devkit, nx/*, node:*, typia, and smol-toml imports', () => {
    const srcDir = resolve(import.meta.dir);
    const execScheduleRunnerSizing = resolve(srcDir, '../../exec-schedule/src/runner-sizing.ts');
    const { external, visited } = collectTransitiveImportSpecifiers([
      join(srcDir, 'model.ts'),
      join(srcDir, 'inference.ts'),
      execScheduleRunnerSizing,
    ]);
    expect(visited.length).toBeGreaterThanOrEqual(3);
    expect(external).toEqual(['@smoothbricks/exec-schedule/runner-sizing']);

    const packageJson = typia.assert<{
      exports: Record<string, string | Record<string, string>>;
    }>(JSON.parse(readFileSync(resolve(srcDir, '../package.json'), 'utf8')));
    for (const subpath of ['./model', './inference'] as const) {
      const entry = packageJson.exports[subpath];
      expect(typeof entry).toBe('object');
      if (typeof entry !== 'object' || entry === null) {
        throw new Error(`expected object export for ${subpath}`);
      }
      expect(Object.keys(entry)[0]).toBe('scriptc');
      expect(entry.scriptc).toBe(`./src/${subpath.slice(2)}.ts`);
      expect(entry.types).toBe(`./dist/${subpath.slice(2)}.d.ts`);
      expect(entry.import).toBe(`./dist/${subpath.slice(2)}.js`);
      expect(entry.default).toBe(`./dist/${subpath.slice(2)}.js`);
    }
  });

  it('matches node:path.posix across pure POSIX path helpers including repeated separators, backslashes, and absolute paths', () => {
    const samples = [
      '',
      '.',
      '/',
      '///',
      './a/b',
      'a/b/../c',
      'a//b',
      'a//b/',
      'a//b/c',
      'a//b/c/',
      '//a//b',
      '///a',
      'a///',
      '/abs/x/../y',
      'a\\b\\c',
      'a\\b/c',
      'a/b\\c',
    ];
    for (const sample of samples) {
      expect(posixNormalize(sample), `normalize(${JSON.stringify(sample)})`).toBe(posix.normalize(sample));
      expect(posixDirname(sample), `dirname(${JSON.stringify(sample)})`).toBe(posix.dirname(sample));
    }
    expect(posixJoin('packages/app', 'plugin', 'go.mod')).toBe(posix.join('packages/app', 'plugin', 'go.mod'));
    expect(posixJoin('.', 'tsconfig.lib.json')).toBe(posix.join('.', 'tsconfig.lib.json'));
    expect(posixJoin('a\\b', 'c')).toBe(posix.join('a\\b', 'c'));
    expect(posixRelative('packages/app/plugin', '.')).toBe(posix.relative('packages/app/plugin', '.'));
    expect(posixRelative('packages/app/src', 'packages/app')).toBe(posix.relative('packages/app/src', 'packages/app'));
    expect(posixRelative('/abs/a/b', '/abs/a/c')).toBe(posix.relative('/abs/a/b', '/abs/a/c'));
    expect(posixRelative('packages/app', 'packages/app')).toBe('');

    expect(typedConfigDirectories('packages/a/b')).toEqual(['packages/a/b', 'packages/a', 'packages', '.']);
    expect(() => typedConfigDirectories('/abs/project')).toThrow(/workspace-relative/);

    expect(isManagedPackageJsonSource('packages/nx-plugin/managed/raw/package.json')).toBe(true);
    expect(isBuildOutputPackageJson('packages/app/dist/package.json')).toBe(true);
    expect(isBuildOutputPackageJson('packages/app/package.json')).toBe(false);
  });

  it('infers pure Go, cgo, and ttsc plugin Go targets through WorkspaceFs', () => {
    const pureGoFs = memoryWorkspaceFs({
      'packages/tool/go.mod': 'module example.com/tool\n\ngo 1.24\n',
      'packages/tool/main.go': 'package main\nfunc main() {}\n',
      'packages/tool/main_test.go': 'package main\nimport "testing"\nfunc TestOk(t *testing.T) {}\n',
    });
    const pureGo = discoverGoModuleFromFs(pureGoFs, 'packages/tool');
    expect(pureGo).toEqual({
      goDir: '',
      needsTtscGoWork: false,
      referencesNodeModulesTtsc: false,
      hasGoTests: true,
      usesCgo: false,
    });
    if (pureGo === null) throw new Error('expected pureGo discovery');
    const goPlan = inferGoTargets({
      projectRoot: 'packages/tool',
      goModule: pureGo,
      pluginInstalled: false,
      hasDeclaredTestTarget: false,
      hasTestScript: false,
      bunLockInput: { externalDependencies: ['bun-lock:packages/tool'] },
    });
    expect(goPlan.validationTargets).toEqual(['go-vet']);
    expect(goPlan.targets['go-vet']?.executor).toBe(BOUNDED_EXEC_EXECUTOR);
    expect(goPlan.targets['go-test']?.options).toEqual({
      command: 'go test ./...',
      cwd: 'packages/tool',
      ...boundedTestDefaults(),
    });
    expect(goPlan.targets.test?.dependsOn).toEqual(['go-test']);
    expect(goPlan.targets[goCrossTestBuildTargetName('aarch64-apple-darwin')]?.outputs).toEqual([
      '{projectRoot}/.cache/go-tests-aarch64-apple-darwin',
    ]);

    const cgoFs = memoryWorkspaceFs({
      'packages/cgo/plugin/go.mod': 'module example.com/p\nrequire github.com/samchon/ttsc/packages/ttsc v0.0.0\n',
      'packages/cgo/plugin/bridge.go': 'package plugin\nimport "C"\n',
      'packages/cgo/plugin/bridge_test.go': 'package plugin\n',
    });
    const cgoDiscovery = discoverGoModuleFromFs(cgoFs, 'packages/cgo');
    expect(cgoDiscovery).toEqual({
      goDir: 'plugin',
      needsTtscGoWork: true,
      referencesNodeModulesTtsc: true,
      hasGoTests: true,
      usesCgo: true,
    });
    if (cgoDiscovery === null) throw new Error('expected cgo discovery');
    const cgoPlan = inferGoTargets({
      projectRoot: 'packages/cgo',
      goModule: cgoDiscovery,
      pluginInstalled: true,
      hasDeclaredTestTarget: true,
      hasTestScript: true,
      bunLockInput: { externalDependencies: ['bun-lock:packages/cgo'] },
    });
    expect(cgoPlan.targets[goCrossTestBuildTargetName('aarch64-apple-darwin')]).toBeUndefined();
    expect(cgoPlan.targets['go-vet']?.inputs).toContain('{projectRoot}/plugin/**/*.c');
    expect(cgoPlan.targets['go-vet']?.inputs).toContainEqual({ externalDependencies: [PLUGIN_PACKAGE] });
    expect(cgoPlan.targets.test).toEqual({ dependsOn: ['go-test'] });
  });

  it('plans unified Cargo workspace root and member targets from one CargoWorkspaceReadPlan', () => {
    const readPlan: CargoWorkspaceReadPlan = {
      projectRoot: '.',
      rootProjectName: '@example/root',
      packages: [
        {
          packageName: 'core-crate',
          dir: 'packages/core/crates/core',
          projectName: 'core',
          projectRoot: 'packages/core',
          pieces: [
            { targetName: 'cargo-test-core-crate-shard1', selector: 'all()', partition: 'hash:1/2' },
            { targetName: 'cargo-test-core-crate-shard2', selector: 'all()', partition: 'hash:2/2' },
          ],
          reads: {
            inputs: ['{workspaceRoot}/packages/core/crates/core/**/*.rs'],
            dependsOn: [{ projects: ['codegen'], target: 'generate' }],
          },
        },
      ],
      serialGroups: [
        {
          group: {
            group: 'host-exclusive',
            filter: 'test(/exclusive/)',
            scopeKind: 'packages',
            memberNames: ['core-crate'],
            memberDirs: ['packages/core/crates/core'],
          },
          reads: { inputs: ['{workspaceRoot}/packages/core/crates/core/**/*.rs'] },
        },
      ],
      workspaceCargoReads: {
        inputs: ['{workspaceRoot}/packages/core/crates/core/**/*.rs'],
        dependsOn: [{ projects: ['codegen'], target: 'generate' }],
      },
      nextestCodeBoundInput: runtimeInput('echo bound-hash'),
    };

    const rootPlan = inferCargoWorkspaceTargets({
      projectName: '@example/root',
      projectRoot: '.',
      isCargoWorkspaceRoot: true,
      readPlan,
      hasDeclaredTestTarget: false,
      hasTestScript: false,
      hasExistingTestTarget: false,
      hostTests: {
        triple: 'aarch64-apple-darwin',
        toolConfig: '--tool-config-file "smoo:$PWD/nextest.toml"',
        pluginInstalled: false,
        arrivedFileHashInput: (file) => runtimeInput(`hash ${file}`),
      },
    });
    expect(rootPlan.validationTargets).toEqual([]);
    expect(rootPlan.targets[CARGO_TEST_TARGET]?.dependsOn).toEqual([
      { projects: ['core'], target: 'cargo-test-core-crate-shard1' },
      { projects: ['core'], target: 'cargo-test-core-crate-shard2' },
    ]);
    // A serial group runs its group's host archive, one test at a time.
    const group = rootPlan.targets[`${CARGO_TEST_GROUP_PREFIX}host-exclusive`];
    expect(group?.dependsOn).toEqual(['cargo-cross-test-crate-archive-group-host-exclusive-aarch64-apple-darwin']);
    expect(group?.options).toMatchObject({ cwd: '.', parallelism: 1 });
    expect(commandOf(group)).toContain(
      "--archive-file .cache/nextest/archive-aarch64-apple-darwin/group-host-exclusive.tar.zst --workspace-remap . -E 'test(/exclusive/)' --no-fail-fast",
    );
    expect(rootPlan.targets[CARGO_CROSS_LINT_TARGET]?.metadata).toEqual(CARGO_PRODUCER_METADATA);
    expect(rootPlan.targets[CARGO_CROSS_LINT_TARGET]?.dependsOn).toEqual([
      { projects: ['codegen'], target: 'generate' },
    ]);
    expect(rootPlan.targets['cargo-lint']?.executor).toBe('nx:noop');
    expect(rootPlan.targets['cargo-lint']?.dependsOn).toEqual([{ projects: ['core'], target: 'cargo-lint' }]);
    expect(rootPlan.targets.mutation?.executor).toBe(BOUNDED_EXEC_EXECUTOR);
    expect(rootPlan.targets.mutation?.dependsOn).toEqual([{ projects: ['codegen'], target: 'generate' }]);
    expect(rootPlan.targets.bench?.executor).toBe('nx:run-commands');
    expect(rootPlan.targets.bench?.dependsOn).toEqual([{ projects: ['codegen'], target: 'generate' }]);

    const finalizedRoot = finalizeProjectInference({
      projectName: '@example/root',
      projectRoot: '.',
      targets: { ...rootPlan.targets },
      declaredTargets: {},
      hostPlatform: resolveHostPlatform('darwin', 'arm64'),
      hasLibTsconfig: false,
      hasOrdinaryBuildOutputTarget: false,
      typecheckDependsOn: [],
      typecheckCompilerInputs: [],
      cargo: {
        projectName: '@example/root',
        projectRoot: '.',
        frozenCargoManifests: ['Cargo.toml'],
        cargoFetchedRuntimeInput: cargoFetchedInput('.', ['Cargo.toml']),
        cargoWorkspaceRootProjectName: '@example/root',
        pluginInstalled: false,
        hasCargoSourcesUnder: () => true,
        resolveLockDirectory: (cwd) => cwd,
      },
      ttscPreloadedTests: [],
      ttscHostTarget: null,
      hasGoModule: false,
      projectBunLockInput: { externalDependencies: ['bun-lock:.'] },
      versionlessProjectInputs: null,
      cargoClosureInputs: null,
    });
    expect(finalizedRoot.targets[CARGO_FETCH_TARGET]).toBeDefined();
    expect(finalizedRoot.targets['cargo-lint']?.dependsOn).toEqual([{ projects: ['core'], target: 'cargo-lint' }]);
    expect(finalizedRoot.targets[`${CARGO_TEST_GROUP_PREFIX}host-exclusive`]?.inputs).toContainEqual({
      env: 'NEXTEST_PROFILE',
    });
    expect(finalizedRoot.namedInputs[CARGO_TOOLCHAIN_NAMED_INPUT]).toBeDefined();
    expect(finalizedRoot.referencedCargoLockDirectories).toEqual(['.']);

    const memberPlan = inferCargoWorkspaceTargets({
      projectName: 'core',
      projectRoot: 'packages/core',
      isCargoWorkspaceRoot: false,
      readPlan,
      hasDeclaredTestTarget: false,
      hasTestScript: false,
      hasExistingTestTarget: false,
      hostTests: {
        triple: 'aarch64-apple-darwin',
        toolConfig: '--tool-config-file "smoo:$PWD/nextest.toml"',
        pluginInstalled: false,
        arrivedFileHashInput: (file) => runtimeInput(`hash ${file}`),
      },
    });
    expect(memberPlan.validationTargets).toEqual(['cargo-lint']);
    // A member's test piece runs its package's host archive, built on the workspace root, under its own name.
    const shard1 = memberPlan.targets['cargo-test-core-crate-shard1'];
    expect(shard1?.dependsOn).toEqual([
      { projects: ['@example/root'], target: 'cargo-cross-test-crate-archive-core-crate-aarch64-apple-darwin' },
    ]);
    expect(shard1?.metadata).toEqual({ platform: 'darwin-arm64' });
    expect(commandOf(shard1)).toContain("-E 'all()' --partition hash:1/2 --no-fail-fast --no-tests=pass");
    expect(memberPlan.targets[CARGO_TEST_TARGET]?.dependsOn).toEqual([
      'cargo-test-core-crate-shard1',
      'cargo-test-core-crate-shard2',
    ]);
    expect(memberPlan.targets['cargo-lint']?.executor).toBe('nx:run-commands');
    expect(memberPlan.targets['cargo-lint']?.options).toMatchObject({
      cwd: '.',
      commands: ['cargo fmt --check -p core-crate', expect.stringContaining('clippy -p core-crate --all-targets')],
    });
    expect(memberPlan.targets['cargo-lint']?.dependsOn).toEqual([{ projects: ['codegen'], target: 'generate' }]);
    expect(memberPlan.targets.test?.dependsOn).toEqual([CARGO_TEST_TARGET]);

    const fetchTarget = inferCargoFetchTarget({
      projectRoot: '.',
      manifests: ['packages/wasm/Cargo.toml', 'Cargo.toml'],
      fetchedRuntimeInput: runtimeInput('echo fetched'),
    });
    expect(fetchTarget.inputs).toEqual([...cargoFetchInputs('.'), runtimeInput('echo fetched')]);
    expect(fetchTarget.options).toEqual({
      commands: ['cargo fetch --locked', 'cargo fetch --locked --manifest-path packages/wasm/Cargo.toml'],
      cwd: '.',
    });
    expect(cargoRuntimeVersionSuffix('cargo-lint', '')).toBe(' && cargo clippy -V && cargo fmt --version');
    expect(cargoRuntimeVersionSuffix(CARGO_CROSS_LINT_TARGET, '')).toBe(' && cargo clippy -V');
    expect(cargoRuntimeVersionSuffix(CARGO_FETCH_TARGET, 'cargo nextest list')).toBe(' && cargo nextest --version');
  });

  it('archives each package and serial group once per triple and runs each test piece from its archive', () => {
    const readPlan: CargoWorkspaceReadPlan = {
      projectRoot: '.',
      rootProjectName: '@example/root',
      packages: [
        {
          packageName: 'core-crate',
          dir: 'packages/core/crates/core',
          projectName: 'core',
          projectRoot: 'packages/core',
          pieces: [
            { targetName: 'cargo-test-core-crate-shard1', selector: 'not test(/exclusive/)', partition: 'hash:1/2' },
            { targetName: 'cargo-test-core-crate-shard2', selector: 'not test(/exclusive/)', partition: 'hash:2/2' },
          ],
          reads: {
            inputs: ['{workspaceRoot}/packages/core/crates/core/**/*.rs'],
            dependsOn: [{ projects: ['codegen'], target: 'generate' }],
          },
        },
      ],
      serialGroups: [
        {
          group: {
            group: 'host-exclusive',
            filter: 'test(/exclusive/)',
            scopeKind: 'packages',
            memberNames: ['core-crate'],
            memberDirs: ['packages/core/crates/core'],
          },
          reads: { inputs: ['{workspaceRoot}/packages/core/crates/core/**/*.rs'] },
        },
      ],
      workspaceCargoReads: { inputs: [], dependsOn: [] },
      nextestCodeBoundInput: runtimeInput('echo bound-hash'),
    };
    const facts = {
      triple: 'aarch64-apple-darwin',
      toolConfig: '--tool-config-file "smoo:$PWD/nextest.toml"',
      pluginInstalled: false,
      arrivedFileHashInput: (file: string) => runtimeInput(`hash ${file}`),
    };
    // Inferred on a linux host: aarch64-apple-darwin is a cross triple with runners of its own.
    const targets = createCargoTestArchiveTargets(readPlan, facts, undefined, 'x86_64-unknown-linux-gnu');
    const archive = targets['cargo-cross-test-crate-archive-core-crate-aarch64-apple-darwin'];
    expect(archive?.outputs).toEqual(['{projectRoot}/.cache/nextest/archive-aarch64-apple-darwin/core-crate.tar.zst']);
    expect(archive?.metadata).toMatchObject({ platform: 'darwin-arm64', targetTriple: 'aarch64-apple-darwin' });
    expect(archive?.dependsOn).toEqual(['cargo-fetch', { projects: ['codegen'], target: 'generate' }]);
    expect(commandOf(archive)).toContain(
      'cargo-nextest nextest archive --package core-crate --target aarch64-apple-darwin --frozen',
    );
    // One archive per package serves every piece of it: each piece selects its tests and partition at run time.
    const shard2 = targets['cargo-cross-test-run-core-crate-shard2-aarch64-apple-darwin'];
    expect(shard2?.dependsOn).toEqual(['cargo-cross-test-crate-archive-core-crate-aarch64-apple-darwin']);
    expect(commandOf(shard2)).toContain(
      "--archive-file .cache/nextest/archive-aarch64-apple-darwin/core-crate.tar.zst --workspace-remap . -E 'not test(/exclusive/)' --partition hash:2/2 --no-fail-fast --no-tests=pass",
    );
    expect(shard2?.inputs).toContainEqual({ env: 'NEXTEST_PROFILE' });
    expect(shard2?.metadata).toEqual({ platform: 'darwin-arm64' });
    // A serial group runs on its host alone, outside every aggregate: a cross triple neither archives nor runs it.
    expect(Object.keys(targets).filter((name) => name.includes('group-host-exclusive'))).toEqual([]);
    expect(targets['cargo-cross-test-aarch64-apple-darwin']?.dependsOn).toEqual([
      'cargo-cross-test-run-core-crate-shard1-aarch64-apple-darwin',
      'cargo-cross-test-run-core-crate-shard2-aarch64-apple-darwin',
    ]);
    // Inferred on the mac itself: the same archives, run by the host's own test pieces, so nothing builds twice.
    const onHost = createCargoTestArchiveTargets(readPlan, facts, undefined, 'aarch64-apple-darwin');
    expect(Object.keys(onHost).filter((name) => name.startsWith('cargo-cross-test-run-'))).toEqual([]);
    expect(onHost['cargo-cross-test-crate-archive-core-crate-aarch64-apple-darwin']).toEqual(
      targets['cargo-cross-test-crate-archive-core-crate-aarch64-apple-darwin'],
    );
    // The host archives the group once for its own group target, and the aggregate, like cargo-test, leaves it out.
    expect(commandOf(onHost['cargo-cross-test-crate-archive-group-host-exclusive-aarch64-apple-darwin'])).toContain(
      'nextest archive --package core-crate --target aarch64-apple-darwin',
    );
    expect(onHost['cargo-cross-test-archive-aarch64-apple-darwin']?.dependsOn).toEqual([
      'cargo-cross-test-crate-archive-core-crate-aarch64-apple-darwin',
    ]);
    expect(onHost['cargo-cross-test-aarch64-apple-darwin']?.dependsOn).toEqual([
      { projects: ['core'], target: 'cargo-test-core-crate-shard1' },
      { projects: ['core'], target: 'cargo-test-core-crate-shard2' },
    ]);
  });

  it('infers TypeScript, watch, ttsc plugin hosts, lint, host-native, and build targets purely', () => {
    expect(inferTypescriptOutputs(null)).toEqual(['{projectRoot}/dist/**/*.{js,cjs,mjs,jsx,d.ts,d.cts,d.mts}{,.map}']);
    expect(inferTypescriptOutputs('dist/ts')).toEqual(['{projectRoot}/dist/ts/']);
    expect(typescriptEmitWrites('dist/ts', 'dist/ts/bin/cli.js')).toBe(true);
    expect(typescriptEmitWrites('dist/ts', 'dist/other/cli.js')).toBe(false);
    expect(watchCommandFromTestCommand('FOO=1 bun test --timeout=0 src')).toBe(
      'FOO=1 bun test --watch --timeout=0 src',
    );
    expect(watchCommandFromTestCommand('vitest run src/a.test.ts')).toBe('vitest src/a.test.ts');

    const tsPlan = inferTypescriptTargets({
      projectRoot: 'packages/app',
      hasLibTsconfig: true,
      hasTestTsconfig: true,
      libOutDir: 'dist/ts',
      binOutputs: ['dist/ts/bin/app.js', 'scripts/raw.sh'],
      hasCargoWasm: false,
      replacesTscJsCommand: false,
      selfProduction: 'production',
      selfDefault: 'default',
      dependencyProduction: '^production',
      toolchainInputs: ['{workspaceRoot}/tsconfig.base.json'],
      libCheckInputs: [],
      testCheckInputs: [],
      compileEnvInputs: [],
      typecheck: { command: typecheckCommand, inputs: [TYPECHECK_COMPILER_INPUT], dependsOn: [] },
      testWatchCommand: watchCommandFromTestCommand('bun test --timeout=0'),
    });
    expect(tsPlan.validationTargets).toEqual(['typecheck-tests']);
    expect(tsPlan.targets['tsc-js']?.executor).toBe(TYPESCRIPT_EMIT_EXECUTOR);
    expect(tsPlan.targets['tsc-js']?.options).toEqual({
      executableOutputs: ['dist/ts/bin/app.js'],
      tsConfig: 'tsconfig.lib.json',
      cwd: 'packages/app',
    });
    expect(tsPlan.targets.typecheck).toEqual({ executor: 'nx:noop', inputs: [], dependsOn: ['tsc-js'] });
    expect(tsPlan.targets['test-watch']?.options).toEqual({
      command: 'bun test --watch --timeout=0',
      cwd: 'packages/app',
    });

    const ttscFs = memoryWorkspaceFs({
      'packages/app/bunfig.toml': '[test]\npreload = ["@smoothbricks/validation/bun/preload"]\n',
      'packages/app/tsconfig.lib.json': '{}',
      'packages/app/tsconfig.test.json': '{}',
      'packages/app/sub/tsconfig.json': '{}',
      'packages/app/sub/nested/package.json': '{}',
      'packages/app/sub/nested/tsconfig.json': '{}',
      'packages/app/sub/nested-project/project.json': '{}',
      'packages/app/sub/nested-project/tsconfig.json': '{}',
      'packages/app/.cache/tsconfig.json': '{}',
      'packages/app/package.json': JSON.stringify({
        name: '@test/app',
        dependencies: { '@test/dep': 'workspace:*' },
      }),
      'packages/dep/package.json': JSON.stringify({
        name: '@test/dep',
        exports: { '.': { development: './src/index.ts', default: './dist/index.js' } },
      }),
      'packages/dep/tsconfig.json': '{}',
      'packages/dep/tsconfig.lib.json': '{}',
      'packages/dep/tsconfig.test.json': '{}',
      'packages/dep/managed/raw/tsconfig.lib.json': '{}',
      'packages/dep/scripts/consumer/project.json': '{}',
      'packages/dep/scripts/consumer/tsconfig.json': '{}',
    });
    expect(bunTestCommandLoadsTtscPreloadFromFs(ttscFs, 'bun test --timeout=0', 'packages/app')).toBe(true);
    expect(
      bunTestCommandLoadsTtscPreloadFromFs(ttscFs, 'bun test --config=/dev/null --timeout=0', 'packages/app'),
    ).toBe(false);
    expect(collectPackageHostTsconfigPathsFromFs(ttscFs, 'packages/app')).toEqual([
      'packages/app/sub/tsconfig.json',
      'packages/app/tsconfig.lib.json',
      'packages/app/tsconfig.test.json',
    ]);
    expect(collectLiveDepHostTsconfigPathsFromFs(ttscFs, 'packages/dep')).toEqual([
      'packages/dep/managed/raw/tsconfig.lib.json',
      'packages/dep/tsconfig.lib.json',
    ]);
    expect(
      discoverTtscHostPlanFromFs(ttscFs, 'packages/app', (fromDir, depName) =>
        fromDir === 'packages/app' && depName === '@test/dep' ? 'packages/dep' : null,
      ).depConfigs,
    ).toEqual([
      {
        cwd: 'packages/dep',
        tsconfig: 'managed/raw/tsconfig.lib.json',
        workspacePath: 'packages/dep/managed/raw/tsconfig.lib.json',
      },
      {
        cwd: 'packages/dep',
        tsconfig: 'tsconfig.lib.json',
        workspacePath: 'packages/dep/tsconfig.lib.json',
      },
    ]);
    expect(packageExportsLiveTypeScript({ scriptc: './src/index.ts', types: './dist/index.d.ts' })).toBe(true);
    expect(packageExportsLiveTypeScript({ types: './dist/index.d.ts', import: './dist/index.js' })).toBe(false);
    expect(ttscPluginHostsCacheDirForCwd('packages/app', 'packages/app/src')).toBe('../.cache/ttsc-plugin-hosts');

    const hostTarget = inferTtscPluginHostsTarget({
      projectRoot: 'packages/app',
      hostConfigInputs: ['{workspaceRoot}/packages/app/tsconfig.lib.json'],
      hasBunToolchainNamedInput: true,
      rootBunLockInput: { externalDependencies: ['bun-lock:.'] },
      projectBunLockInput: { externalDependencies: ['bun-lock:packages/app'] },
      pluginInstalled: false,
      pluginDependsOn: [{ projects: ['nx-plugin'], target: 'build' }],
    });
    expect(hostTarget.outputs).toEqual(['{projectRoot}/.cache/ttsc-plugin-hosts/plugins/*/plugin']);
    expect(hostTarget.inputs).toContain('bunToolchain');
    expect(hostTarget.inputs).toContain(TYPECHECK_COMPILER_INPUT);
    for (const goInput of goToolchainInputs()) {
      expect(hostTarget.inputs).toContainEqual(goInput);
    }

    const plannedLint = planProjectLintCommands({
      projectRoot: 'packages/app',
      tidyMode: 'token',
      sourceFiles: ['packages/app/src/index.ts'],
      sourceInputs: ['{projectRoot}/tsconfig.test.json'],
      hasEslintConfig: false,
      nativeTypedLinter: 'smoo-cli',
      typedConfig: null,
      oxlintConfig: { config: '.oxlintrc.json', imports: [], scopes: [] },
      tsconfigInputs: ['{workspaceRoot}/tsconfig.base.json'],
    });
    expect(plannedLint.commands).toEqual([
      `"\${SMOO_TIDY:?is unset, enter the devenv shell (devenv.smoo.nix fetches tidy)}" check --skip-unknown ${TIDY_SOURCES_TOKEN}`,
      `smoo lint --strict-boundaries ${ESLINT_SOURCES_TOKEN}`,
      `oxlint -c '.oxlintrc.json' ${ESLINT_SOURCES_TOKEN}`,
    ]);
    const lintTarget = inferLintTarget({
      projectRoot: 'packages/app',
      validationTargets: ['typecheck-tests'],
      planned: plannedLint,
      hasEslintConfig: false,
      nativeTypedLinter: 'smoo-cli',
      rootConfigImports: [],
      selfDefault: 'default',
      dependencyProduction: '^production',
      checkInputs: [],
      tidyPatternsInput: runtimeInput('echo tidy'),
      lintScopeInput: null,
    });
    expect(lintTarget?.executor).toBe(ALL_VERDICTS_EXECUTOR);
    expect(lintTarget?.dependsOn).toEqual(['typecheck-tests']);
    expect(lintTarget?.inputs).toContainEqual(runtimeInput('oxlint --version'));

    const darwinArm64 = resolveHostPlatform('darwin', 'arm64');
    const hostNative = inferHostNativeTargets({
      declaredTargetNames: ['cli-arm64-macos', 'cli-x64-linux'],
      inferredTargetNames: ['scriptc-arm64-macos', 'napi-arm64-macos'],
      hostPlatform: darwinArm64,
      hasCargoNapi: false,
    });
    expect(hostNative['cli-native']?.dependsOn).toEqual(['cli-arm64-macos']);
    expect(hostNative['scriptc-native']?.dependsOn).toEqual(['scriptc-arm64-macos']);
    expect(hostNative['napi-native']?.dependsOn).toEqual(['napi-arm64-macos']);

    const buildAgg = inferBuildAggregateTarget({
      declaredTargetNames: ['cli-arm64-macos', 'test-bun'],
      inferredTargetNames: ['tsc-js', 'cli-native'],
      hostPlatform: darwinArm64,
    });
    expect(buildAgg.dependsOn).toEqual(['^build', 'cli-native', 'tsc-js', 'cli-arm64-macos']);

    expect(inferTestNamespaceDefaults(['test', 'test-unit', 'build'], new Set(['build']), false)).toEqual({
      test: { dependsOn: ['^build', 'build'] },
      'test-unit': { dependsOn: ['^build', 'build'] },
    });
    expect(boundedTimeoutDefaults(600000)).toEqual({
      timeoutMs: 600000,
      killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
    });
    expect(boundedTestDefaults()).toEqual({
      idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
      killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
    });
  });

  it('maintains full targets, namedInputs, and edge parity between pure planners + finalizeProjectInference and createNodesV2', async () => {
    const workspaceRoot = mkdtempSync(join(tmpdir(), 'sb-inference-parity-'));
    try {
      mkdirSync(join(workspaceRoot, 'packages/demo/src'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'packages/demo/crates/core/src'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'packages/demo/node_modules/@parity'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'packages/live-dep/src'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'packages/nx-plugin'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'packages/procinfo'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'node_modules/@smoothbricks'), { recursive: true });
      writeFileSync(
        join(workspaceRoot, 'package.json'),
        JSON.stringify({ name: '@parity/root', private: true, workspaces: ['packages/*'] }),
      );
      writeFileSync(join(workspaceRoot, 'tsconfig.base.json'), JSON.stringify({ compilerOptions: { strict: true } }));
      writeFileSync(
        join(workspaceRoot, 'packages/nx-plugin/package.json'),
        JSON.stringify({ name: '@smoothbricks/nx-plugin', nx: { name: 'nx-plugin' } }),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/nx-plugin/runtime-input.sh'),
        readFileSync(resolve(import.meta.dir, '../runtime-input.sh'), 'utf8'),
      );
      writeFileSync(join(workspaceRoot, 'packages/nx-plugin/nextest.toml'), '[profile.default]\n');
      writeFileSync(
        join(workspaceRoot, 'packages/procinfo/package.json'),
        JSON.stringify({ name: '@smoothbricks/procinfo', nx: { name: 'procinfo' } }),
      );
      symlinkSync(
        join(workspaceRoot, 'packages/nx-plugin'),
        join(workspaceRoot, 'node_modules/@smoothbricks/nx-plugin'),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/live-dep/package.json'),
        JSON.stringify({
          name: '@parity/live-dep',
          exports: { '.': './src/index.ts' },
        }),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/live-dep/tsconfig.lib.json'),
        JSON.stringify({ extends: '../../tsconfig.base.json' }),
      );
      writeFileSync(join(workspaceRoot, 'packages/live-dep/src/index.ts'), 'export const dep = 1;\n');
      // Link live-dep ONLY under packages/demo/node_modules (not at workspace root) to prove importer-first resolution.
      symlinkSync(
        join(workspaceRoot, 'packages/live-dep'),
        join(workspaceRoot, 'packages/demo/node_modules/@parity/live-dep'),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/demo/Cargo.toml'),
        '[workspace]\nresolver = "2"\nmembers = ["crates/core"]\n',
      );
      writeFileSync(
        join(workspaceRoot, 'packages/demo/crates/core/Cargo.toml'),
        '[package]\nname = "core"\nversion = "0.1.0"\nedition = "2021"\n',
      );
      writeFileSync(join(workspaceRoot, 'packages/demo/crates/core/src/lib.rs'), 'pub fn core() -> i32 { 1 }\n');
      writeFileSync(
        join(workspaceRoot, 'packages/demo/package.json'),
        JSON.stringify({
          name: '@parity/demo',
          bin: { demo: 'dist/ts/bin/demo.js' },
          dependencies: { '@parity/live-dep': 'workspace:*' },
          scripts: { test: 'bun test --timeout=0' },
          nx: {
            metadata: {
              cargoCrateClosures: {
                coreClosure: { packages: ['core'] },
              },
            },
            targets: {
              test: {
                executor: BOUNDED_EXEC_EXECUTOR,
                options: {
                  command: 'bun test --timeout=0',
                  cwd: '{projectRoot}',
                  idleTimeoutMs: 60000,
                },
              },
            },
          },
        }),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/demo/bunfig.toml'),
        '[test]\npreload = ["@smoothbricks/validation/bun/preload"]\n',
      );
      writeFileSync(
        join(workspaceRoot, 'packages/demo/tsconfig.lib.json'),
        JSON.stringify({ extends: '../../tsconfig.base.json', compilerOptions: { outDir: 'dist/ts' } }),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/demo/tsconfig.test.json'),
        JSON.stringify({ extends: '../../tsconfig.base.json' }),
      );
      writeFileSync(join(workspaceRoot, 'packages/demo/src/index.ts'), 'export const answer = 42;\n');
      writeFileSync(join(workspaceRoot, 'packages/demo/go.mod'), 'module example.com/demo\n\ngo 1.24\n');
      writeFileSync(join(workspaceRoot, 'packages/demo/demo.go'), 'package demo\n');
      writeFileSync(
        join(workspaceRoot, 'packages/demo/demo_test.go'),
        'package demo\nimport "testing"\nfunc TestA(t *testing.T) {}\n',
      );
      await prepareCargoFixture(join(workspaceRoot, 'packages/demo'));

      const [, createNodes] = createNodesV2ForPlatform('darwin', 'arm64');
      const results = await createNodes(
        [
          'package.json',
          'packages/demo/package.json',
          'packages/live-dep/package.json',
          'packages/nx-plugin/package.json',
          'packages/procinfo/package.json',
        ],
        {},
        {
          workspaceRoot,
          nxJsonConfiguration: {},
        },
      );
      const demoProject = results.find(([file]) => file === 'packages/demo/package.json')?.[1].projects?.[
        'packages/demo'
      ];
      expect(demoProject).toBeDefined();

      // Importer-only live-TS workspace dependency is discovered and keyed on ttsc-plugin-hosts!
      expect(demoProject?.targets?.['ttsc-plugin-hosts']?.inputs).toContain(
        '{workspaceRoot}/packages/live-dep/package.json',
      );
      expect(demoProject?.targets?.['ttsc-plugin-hosts']?.inputs).toContain(
        '{workspaceRoot}/packages/live-dep/tsconfig.lib.json',
      );
      // Workspace-owned plugin & procinfo edges and per-crate namedInputs are wired!
      expect(demoProject?.targets?.test?.dependsOn).toContainEqual({ projects: ['procinfo'], target: 'napi-native' });
      expect(demoProject?.targets?.test?.dependsOn).toContainEqual({ projects: ['nx-plugin'], target: 'build' });
      expect(demoProject?.targets?.['cargo-test-core']?.dependsOn).toContainEqual({
        projects: ['procinfo'],
        target: 'napi-native',
      });
      expect(demoProject?.targets?.['cargo-test-core']?.dependsOn).toContainEqual({
        projects: ['nx-plugin'],
        target: 'build',
      });
      expect(demoProject?.namedInputs?.coreClosure).toBeDefined();

      // Reconstruct the exact same project purely through @smoothbricks/nx-plugin/inference planners + finalizeProjectInference!
      const pureFs = memoryWorkspaceFs({
        'package.json': readFileSync(join(workspaceRoot, 'package.json'), 'utf8'),
        'tsconfig.base.json': readFileSync(join(workspaceRoot, 'tsconfig.base.json'), 'utf8'),
        'packages/live-dep/package.json': readFileSync(join(workspaceRoot, 'packages/live-dep/package.json'), 'utf8'),
        'packages/live-dep/tsconfig.lib.json': readFileSync(
          join(workspaceRoot, 'packages/live-dep/tsconfig.lib.json'),
          'utf8',
        ),
        'packages/demo/package.json': readFileSync(join(workspaceRoot, 'packages/demo/package.json'), 'utf8'),
        'packages/demo/bunfig.toml': readFileSync(join(workspaceRoot, 'packages/demo/bunfig.toml'), 'utf8'),
        'packages/demo/tsconfig.lib.json': readFileSync(join(workspaceRoot, 'packages/demo/tsconfig.lib.json'), 'utf8'),
        'packages/demo/tsconfig.test.json': readFileSync(
          join(workspaceRoot, 'packages/demo/tsconfig.test.json'),
          'utf8',
        ),
        'packages/demo/go.mod': readFileSync(join(workspaceRoot, 'packages/demo/go.mod'), 'utf8'),
        'packages/demo/demo.go': readFileSync(join(workspaceRoot, 'packages/demo/demo.go'), 'utf8'),
        'packages/demo/demo_test.go': readFileSync(join(workspaceRoot, 'packages/demo/demo_test.go'), 'utf8'),
      });
      const hostPlan = discoverTtscHostPlanFromFs(pureFs, 'packages/demo', (fromDir, depName) =>
        fromDir === 'packages/demo' && depName === '@parity/live-dep' ? 'packages/live-dep' : null,
      );
      expect(hostPlan.liveDepPackageJsons).toEqual(['packages/live-dep/package.json']);
      expect(hostPlan.depConfigs).toEqual([
        {
          cwd: 'packages/live-dep',
          tsconfig: 'tsconfig.lib.json',
          workspacePath: 'packages/live-dep/tsconfig.lib.json',
        },
      ]);

      const demoBunLock = { externalDependencies: ['bun-lock:packages/demo'] };
      const rootBunLock = { externalDependencies: ['bun-lock:.'] };
      const demoCrateHash = await hashVersionlessCrateManifests('packages/demo', workspaceRoot);
      const versionlessPackageInputs = [
        '!{projectRoot}/package.json',
        { json: '{projectRoot}/package.json', excludeFields: ['version'] },
        ...(demoCrateHash === null
          ? []
          : ['!{projectRoot}/**/Cargo.toml', `{projectRoot}/.versionless-crate-manifests/${demoCrateHash}`]),
      ];
      const versionlessRootManifestInput = {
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
      };
      const checkInputs = [
        ...TYPESCRIPT_PATCH_INPUTS,
        WORKSPACE_TSCONFIG_BASE_INPUT,
        versionlessRootManifestInput,
        demoBunLock,
      ];
      const toolchainInputs = [
        ...RELEASE_REWRITTEN_WORKSPACE_INPUTS,
        demoBunLock,
        ...TYPESCRIPT_PATCH_INPUTS,
        WORKSPACE_TSCONFIG_BASE_INPUT,
      ];
      const tsPlan = inferTypescriptTargets({
        projectRoot: 'packages/demo',
        hasLibTsconfig: true,
        hasTestTsconfig: true,
        libOutDir: 'dist/ts',
        binOutputs: ['dist/ts/bin/demo.js'],
        hasCargoWasm: false,
        replacesTscJsCommand: false,
        selfProduction: 'versionlessProduction',
        selfDefault: 'versionlessDefault',
        dependencyProduction: '^production',
        toolchainInputs,
        libCheckInputs: checkInputs,
        testCheckInputs: checkInputs,
        compileEnvInputs: [],
        typecheck: { command: typecheckCommand, inputs: [TYPECHECK_COMPILER_INPUT], dependsOn: [] },
        testWatchCommand: 'bun test --watch --timeout=0',
      });
      const goDiscovery = discoverGoModuleFromFs(pureFs, 'packages/demo');
      if (goDiscovery === null) throw new Error('expected go discovery');
      const goPlan = inferGoTargets({
        projectRoot: 'packages/demo',
        goModule: goDiscovery,
        pluginInstalled: false,
        hasDeclaredTestTarget: true,
        hasTestScript: true,
        bunLockInput: demoBunLock,
      });

      const sources = await indexedCargoSources(workspaceRoot);
      const demoCargoRoot = join(workspaceRoot, 'packages/demo');
      const cargoResolve = await readCargoResolve(
        join(demoCargoRoot, 'Cargo.toml'),
        workspaceRoot,
        resolutionIndexOf(workspaceRoot),
      );
      const closureSource = {
        manifest: 'packages/demo/Cargo.toml',
        workspaceRoot,
        root: realpathSync(workspaceRoot),
        cargo: cargoResolve,
        indexed: new Set(['packages/demo/Cargo.toml', 'packages/demo/crates/core/Cargo.toml']),
        sources,
        compiledFilesCache: new Map(),
      };
      const coreInputs = await cargoPackagesTestInputs({
        workspaceRoot,
        absoluteProjectRoot: demoCargoRoot,
        memberDirs: ['crates/core'],
        cargo: cargoResolve,
        sources,
      });
      const demoCargoLock = { externalDependencies: ['cargo-lock:packages/demo/crates/core'] };
      const pluginNextestInput = fileHashInput(PLUGIN_NEXTEST_CONFIG_PATH);
      const workspaceCargoReads = {
        inputs: [...coreInputs, ...cargoProducerOutputInputs(coreInputs, 'packages/demo')],
      };
      const coreReads = {
        inputs: [
          ...new Set([
            ...coreInputs,
            '{workspaceRoot}/packages/demo/crates/core/Cargo.toml',
            `{workspaceRoot}/packages/demo/${NEXTEST_REPO_CONFIG_PATH}`,
          ]),
          ...cargoProducerOutputInputs(coreInputs, 'packages/demo'),
          pluginNextestInput,
          demoCargoLock,
        ],
      };
      const cargoReadPlan: CargoWorkspaceReadPlan = {
        projectRoot: 'packages/demo',
        rootProjectName: '@parity/demo',
        workspaceCargoReads,
        nextestCodeBoundInput: fileHashInput(resolve(import.meta.dir, 'nextest-code-bound.ts')),
        packages: [
          {
            packageName: 'core',
            dir: 'crates/core',
            projectName: '@parity/demo',
            projectRoot: 'packages/demo',
            pieces: [{ targetName: 'cargo-test-core', selector: 'package(core)' }],
            reads: coreReads,
          },
        ],
        serialGroups: [],
      };
      const cargoPlan = inferCargoWorkspaceTargets({
        projectName: '@parity/demo',
        projectRoot: 'packages/demo',
        isCargoWorkspaceRoot: true,
        readPlan: cargoReadPlan,
        hasDeclaredTestTarget: true,
        hasTestScript: true,
        hasExistingTestTarget: false,
        hostTests: {
          triple: 'aarch64-apple-darwin',
          toolConfig: nextestToolConfigArg('packages/demo'),
          pluginInstalled: pluginInstalledIn(workspaceRoot),
          arrivedFileHashInput,
        },
      });
      const declaredFacts = {
        test: {
          executor: BOUNDED_EXEC_EXECUTOR,
          options: { command: 'bun test --timeout=0', cwd: '{projectRoot}', hasIdleTimeout: true },
        },
      };
      const hostTestFacts = {
        triple: 'aarch64-apple-darwin',
        toolConfig: nextestToolConfigArg('packages/demo'),
        pluginInstalled: pluginInstalledIn(workspaceRoot),
        arrivedFileHashInput,
      };
      const assembled = {
        ...tsPlan.targets,
        ...goPlan.targets,
        ...createCargoTestArchiveTargets(cargoReadPlan, hostTestFacts, undefined, 'aarch64-apple-darwin'),
        ...cargoPlan.targets,
      };
      const lintTarget = inferLintTarget({
        projectRoot: 'packages/demo',
        validationTargets: [...tsPlan.validationTargets, ...goPlan.validationTargets, ...cargoPlan.validationTargets],
        planned: planProjectLintCommands({
          projectRoot: 'packages/demo',
          tidyMode: 'none',
          sourceFiles: [],
          sourceInputs: [],
          hasEslintConfig: false,
          nativeTypedLinter: null,
          typedConfig: null,
          oxlintConfig: null,
          tsconfigInputs: [],
        }),
        hasEslintConfig: false,
        nativeTypedLinter: null,
        rootConfigImports: [],
        selfDefault: 'versionlessDefault',
        dependencyProduction: '^production',
        checkInputs,
        tidyPatternsInput: null,
        lintScopeInput: null,
      });
      if (lintTarget !== null) assembled.lint = lintTarget;

      const preloadedTests = detectTtscPreloadedTestTargets(
        pureFs,
        'packages/demo',
        assembled,
        declaredFacts,
        (rawCwd) => rawCwd.replace('{projectRoot}', 'packages/demo'),
      );
      const ttscHostTarget = inferTtscPluginHostsTarget({
        projectRoot: 'packages/demo',
        hostConfigInputs: [
          '{workspaceRoot}/packages/live-dep/package.json',
          '{workspaceRoot}/packages/demo/tsconfig.lib.json',
          WORKSPACE_TSCONFIG_BASE_INPUT,
          '{workspaceRoot}/packages/demo/tsconfig.test.json',
          '{workspaceRoot}/packages/live-dep/tsconfig.lib.json',
        ],
        hasBunToolchainNamedInput: false,
        rootBunLockInput: rootBunLock,
        projectBunLockInput: demoBunLock,
        pluginInstalled: false,
        pluginDependsOn: [{ projects: ['nx-plugin'], target: 'build' }],
      });
      const demoCargoClosure = await cargoClosureInputs('packages/demo', [closureSource]);
      const coreCrateClosure = await cargoCrateClosureInputs(
        'packages/demo',
        { packages: ['core'], includeDev: false },
        [closureSource],
        [closureSource],
      );
      const finalized = finalizeProjectInference({
        projectName: '@parity/demo',
        projectRoot: 'packages/demo',
        packageName: '@parity/demo',
        packageJsonPath: 'packages/demo/package.json',
        pluginProjectName: 'nx-plugin',
        procinfoDependsOn: [{ projects: ['procinfo'], target: 'napi-native' }],
        cargoWorkspaceProjectRoot: 'packages/demo',
        pluginNextestConfigInput: pluginNextestInput,
        targets: assembled,
        declaredTargets: declaredFacts,
        hostPlatform: resolveHostPlatform('darwin', 'arm64'),
        hasLibTsconfig: true,
        hasOrdinaryBuildOutputTarget: true,
        typecheckDependsOn: [],
        typecheckCompilerInputs: [TYPECHECK_COMPILER_INPUT],
        cargo: {
          projectName: '@parity/demo',
          projectRoot: 'packages/demo',
          frozenCargoManifests: ['Cargo.toml'],
          cargoFetchedRuntimeInput: cargoFetchedInput('packages/demo', ['Cargo.toml']),
          cargoWorkspaceRootProjectName: '@parity/demo',
          pluginInstalled: false,
          hasCargoSourcesUnder: (lockDir) => lockDir === 'packages/demo',
          resolveLockDirectory: (cwd) => cwd,
        },
        ttscPreloadedTests: preloadedTests,
        ttscHostTarget,
        hasGoModule: true,
        projectBunLockInput: demoBunLock,
        versionlessProjectInputs: versionlessPackageInputs,
        cargoClosureInputs: demoCargoClosure,
        crateClosureNamedInputs: { coreClosure: coreCrateClosure },
      });

      // COMPLETE targets map AND COMPLETE namedInputs map must match createNodesV2 identically!
      expect(demoProject?.targets).toEqual(finalized.targets);
      expect(demoProject?.namedInputs).toEqual(finalized.namedInputs);
      expect(finalized.namedInputs[BUN_LOCK_SCOPE_NAMED_INPUT]).toEqual([demoBunLock]);
      expect(finalized.namedInputs[GO_TOOLCHAIN_NAMED_INPUT]).toEqual(goToolchainInputs());
      expect(finalized.namedInputs[CARGO_CLOSURE_INPUT]).toEqual(demoCargoClosure);
      expect(finalized.namedInputs.coreClosure).toEqual(coreCrateClosure);
    } finally {
      rmSync(workspaceRoot, { recursive: true, force: true });
    }
  });

  it('preserves real typecheck when tsc-js overrides with nx:run-commands object command entries and extra options', async () => {
    const workspaceRoot = mkdtempSync(join(tmpdir(), 'sb-tsc-js-cmd-obj-'));
    try {
      mkdirSync(join(workspaceRoot, 'packages/custom/src'), { recursive: true });
      writeFileSync(
        join(workspaceRoot, 'package.json'),
        JSON.stringify({ name: '@cmdobj/root', private: true, workspaces: ['packages/*'] }),
      );
      writeFileSync(join(workspaceRoot, 'tsconfig.base.json'), JSON.stringify({ compilerOptions: { strict: true } }));
      writeFileSync(
        join(workspaceRoot, 'packages/custom/tsconfig.lib.json'),
        JSON.stringify({ extends: '../../tsconfig.base.json', compilerOptions: { outDir: 'dist' } }),
      );
      writeFileSync(join(workspaceRoot, 'packages/custom/src/index.ts'), 'export const x = 1;\n');
      writeFileSync(
        join(workspaceRoot, 'packages/custom/package.json'),
        JSON.stringify({
          name: '@cmdobj/custom',
          nx: {
            targets: {
              'tsc-js': {
                executor: 'nx:run-commands',
                options: {
                  commands: [{ command: 'custom-emit', forwardAllArgs: false }],
                  parallel: false,
                },
              },
            },
          },
        }),
      );

      const [, createNodes] = createNodesV2ForPlatform('darwin', 'arm64');
      const results = await createNodes(
        ['package.json', 'packages/custom/package.json'],
        {},
        { workspaceRoot, nxJsonConfiguration: {} },
      );
      const customProject = results.find(([file]) => file === 'packages/custom/package.json')?.[1].projects?.[
        'packages/custom'
      ];
      expect(customProject?.targets?.typecheck?.executor).toBe('nx:run-commands');
      expect(customProject?.targets?.typecheck?.options).toMatchObject({
        command: expect.stringContaining('--noEmit'),
      });
    } finally {
      rmSync(workspaceRoot, { recursive: true, force: true });
    }
  });

  it('builds a package declared features into its archive and runs its declared selection from it', async () => {
    const workspaceRoot = mkdtempSync(join(tmpdir(), 'sb-cargo-test-declared-'));
    try {
      mkdirSync(join(workspaceRoot, 'packages/nested-cargo/.config'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'packages/nested-cargo/crates/normal-crate/src'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'packages/nested-cargo/crates/serial-crate/src'), { recursive: true });
      writeFileSync(
        join(workspaceRoot, 'package.json'),
        JSON.stringify({ name: '@merge/root', private: true, workspaces: ['packages/*'] }),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/nested-cargo/Cargo.toml'),
        '[workspace]\nresolver = "2"\nmembers = ["crates/normal-crate", "crates/serial-crate"]\n',
      );
      writeFileSync(
        join(workspaceRoot, 'packages/nested-cargo/.config/nextest.toml'),
        [
          '[test-groups.real-apfs]',
          'max-threads = 1',
          '',
          '[[profile.default.overrides]]',
          'platform = \'cfg(target_os="macos")\'',
          'filter = "package(serial-crate)"',
          'test-group = "real-apfs"',
          '',
        ].join('\n'),
      );
      for (const crate of ['normal-crate', 'serial-crate']) {
        writeFileSync(
          join(workspaceRoot, `packages/nested-cargo/crates/${crate}/Cargo.toml`),
          `[package]\nname = "${crate}"\nversion = "0.1.0"\nedition = "2021"\n`,
        );
        writeFileSync(join(workspaceRoot, `packages/nested-cargo/crates/${crate}/src/lib.rs`), 'pub fn f() {}\n');
      }
      writeFileSync(
        join(workspaceRoot, 'packages/nested-cargo/package.json'),
        JSON.stringify({
          name: '@merge/nested-cargo',
          nx: {
            targets: {
              'cargo-test-normal-crate': {
                metadata: {
                  cargoTest: {
                    features: ['--all-features'],
                    selection: ['-E', 'package(normal-crate) & not test(/slow/)'],
                    run: ['--no-fail-fast'],
                  },
                },
              },
            },
          },
        }),
      );
      await prepareCargoFixture(join(workspaceRoot, 'packages/nested-cargo'));

      const [, createNodes] = createNodesV2ForPlatform('darwin', 'arm64');
      const results = await createNodes(
        ['package.json', 'packages/nested-cargo/package.json'],
        {},
        { workspaceRoot, nxJsonConfiguration: {} },
      );
      const targets =
        results.find(([file]) => file === 'packages/nested-cargo/package.json')?.[1].projects?.['packages/nested-cargo']
          ?.targets ?? {};
      const commandOf = (name: string) => String(targets[name]?.options?.command ?? '');
      // The declared features build into the package's archive, for every host that infers it.
      expect(commandOf('cargo-cross-test-crate-archive-normal-crate-aarch64-apple-darwin')).toContain(
        'nextest archive --package normal-crate --all-features --target aarch64-apple-darwin --frozen',
      );
      expect(targets['cargo-cross-test-crate-archive-normal-crate-aarch64-apple-darwin']?.outputs).toEqual([
        '{projectRoot}/.cache/nextest/archive-aarch64-apple-darwin/normal-crate.tar.zst',
      ]);
      // A package that declares nothing archives and runs as inferred.
      expect(commandOf('cargo-cross-test-crate-archive-serial-crate-aarch64-apple-darwin')).toContain(
        'nextest archive --package serial-crate --target aarch64-apple-darwin',
      );
      expect(commandOf('cargo-test-serial-crate')).toContain('--no-fail-fast --no-tests=pass');
      // The piece keeps its name and the cargo workspace cwd, and runs the declared selection and run flags.
      expect(targets['cargo-test-normal-crate']?.options).toMatchObject({ cwd: 'packages/nested-cargo' });
      expect(commandOf('cargo-test-normal-crate')).toContain(
        "--workspace-remap . -E 'package(normal-crate) & not test(/slow/)' --no-fail-fast --user-config-file none",
      );
      // The serial group still runs one test at a time, from its group's archive.
      expect(targets['cargo-test-group-real-apfs']?.options).toMatchObject({
        cwd: 'packages/nested-cargo',
        parallelism: 1,
      });
      expect(targets['cargo-test-group-real-apfs']?.dependsOn).toEqual([
        'cargo-cross-test-crate-archive-group-real-apfs-aarch64-apple-darwin',
      ]);
      // After the merge: a nativeTest a project.json or targetDefaults puts on a piece is refused by name.
      const merged = (piece: NonNullable<(typeof targets)[string]>): ProjectGraph => ({
        nodes: {
          '@merge/nested-cargo': {
            name: '@merge/nested-cargo',
            type: 'lib',
            data: {
              root: 'packages/nested-cargo',
              name: '@merge/nested-cargo',
              targets: { ...targets, 'cargo-test-normal-crate': piece },
            },
          },
        },
        externalNodes: {},
        dependencies: { '@merge/nested-cargo': [] },
      });
      const piece = targets['cargo-test-normal-crate'];
      if (piece === undefined) throw new Error('cargo-test-normal-crate was not inferred');
      const metadataCtx = { workspaceRoot, nxJsonConfiguration: {} };
      const refusal = 'declares nativeTest on an inferred cargo test piece';
      expect(createMetadata(merged(piece), {}, metadataCtx)).toEqual({});
      expect(() =>
        createMetadata(
          merged({ ...piece, options: { ...piece.options, nativeTest: { cargoArgs: ['-p', 'normal-crate'] } } }),
          {},
          metadataCtx,
        ),
      ).toThrow(`"cargo-test-normal-crate" (options) ${refusal}`);
      expect(() =>
        createMetadata(
          merged({ ...piece, configurations: { ci: { nativeTest: { cargoArgs: ['-p', 'normal-crate'] } } } }),
          {},
          metadataCtx,
        ),
      ).toThrow(`"cargo-test-normal-crate" (configurations.ci) ${refusal}`);
    } finally {
      rmSync(workspaceRoot, { recursive: true, force: true });
    }
  });

  it('refuses a nativeTest declared on an inferred piece, in options or a configuration, and keeps it on a custom target', () => {
    const inferredPiece = (): Record<string, InferredTargetConfig> => ({
      'cargo-test-a': {
        executor: BOUNDED_EXEC_EXECUTOR,
        cache: true,
        options: { command: 'cargo-nextest nextest run --archive-file .cache/nextest/archive-x/a.tar.zst', cwd: '.' },
      },
    });
    const merge = (declared: Readonly<Record<string, DeclaredTargetFacts>>) => () =>
      applyDeclaredNativeTestTargets(inferredPiece(), declared, '.', '.');
    const refusal = 'declares nativeTest on an inferred cargo test piece';
    const nativeTest = { cargoArgs: ['-p', 'a'] };
    expect(merge({ 'cargo-test-a': { nativeTestOptions: { nativeTest } } })).toThrow(
      `"cargo-test-a" (options) ${refusal}`,
    );
    expect(merge({ 'cargo-test-a': { configurations: { alt: { nativeTest } } } })).toThrow(
      `"cargo-test-a" (configurations.alt) ${refusal}`,
    );
    expect(merge({ 'cargo-test-a': { configurations: { alt: { malformedNativeTest: true } } } })).toThrow(
      `"cargo-test-a" (configurations.alt) ${refusal}`,
    );
    // A declared metadata.cargoTest is how a package shapes its piece: no nativeTest, nothing refused.
    expect(merge({ 'cargo-test-a': {} })).not.toThrow();
    // A custom test target of its own name keeps the nativeTest fixture contract.
    const custom = inferredPiece();
    applyDeclaredNativeTestTargets(
      custom,
      { 'napi-test': { executor: BOUNDED_EXEC_EXECUTOR, nativeTestOptions: { nativeTest } } },
      '.',
      '.',
    );
    expect(custom['napi-test']?.options).toMatchObject({ nativeTest });
    expect(custom['napi-test']?.executor).toBe(BOUNDED_EXEC_EXECUTOR);
    expect(custom['cargo-test-a']?.options).not.toHaveProperty('nativeTest');
  });

  it('preserves in-tree and deep include_str! reads, declared build-script reads, and manifests inside unselected crate A/B on final serial runner', async () => {
    const workspaceRoot = mkdtempSync(join(tmpdir(), 'sb-serial-deep-include-'));
    try {
      mkdirSync(join(workspaceRoot, '.cargo'), { recursive: true });
      mkdirSync(join(workspaceRoot, '.config'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'codegen'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'crates/a/src'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'crates/a/b/src'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'crates/a/b/c/src'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'crates/a/b/d/src'), { recursive: true });
      // Literal `build.target-dir` containing glob metacharacters (`crates/[a]`):
      // must NOT emit `!crates/[a]/**`, which would exclude real sibling crate `crates/a`!
      writeFileSync(join(workspaceRoot, '.cargo/config.toml'), '[build]\ntarget-dir = "crates/[a]"\n');
      writeFileSync(
        join(workspaceRoot, 'package.json'),
        JSON.stringify({
          name: 'repo',
          private: true,
          workspaces: ['codegen'],
          nx: {
            targets: {
              'generated-sources': {
                executor: 'nx:noop',
                dependsOn: ['tools:gen'],
                metadata: {
                  cargoTestReads: {
                    'crates/a/build.rs': ['crates/a/b/gen.txt'],
                  },
                },
              },
            },
          },
        }),
      );
      writeFileSync(join(workspaceRoot, 'codegen/package.json'), JSON.stringify({ name: 'tools', private: true }));
      writeFileSync(
        join(workspaceRoot, 'codegen/project.json'),
        JSON.stringify({
          targets: {
            gen: { outputs: ['{workspaceRoot}/crates/a/b/gen.txt'] },
          },
        }),
      );
      writeFileSync(
        join(workspaceRoot, 'Cargo.toml'),
        '[workspace]\nresolver = "2"\nmembers = ["crates/a", "crates/a/b", "crates/a/b/c", "crates/a/b/d"]\n',
      );
      writeFileSync(
        join(workspaceRoot, '.config/nextest.toml'),
        [
          '[test-groups.real-apfs]',
          'max-threads = 1',
          '',
          '[[profile.default.overrides]]',
          'platform = \'cfg(target_os="macos")\'',
          'filter = "package(a) | package(c)"',
          'test-group = "real-apfs"',
          '',
        ].join('\n'),
      );
      writeFileSync(
        join(workspaceRoot, 'crates/a/Cargo.toml'),
        '[package]\nname = "a"\nversion = "0.1.0"\nedition = "2021"\n',
      );
      writeFileSync(join(workspaceRoot, 'crates/a/build.rs'), 'fn main() {}\n');
      // In-tree include crossing from A directly into unselected nested crate A/b!
      writeFileSync(
        join(workspaceRoot, 'crates/a/src/lib.rs'),
        'pub const IN_TREE: &str = include_str!("../b/in-tree-schema.txt");\n',
      );
      writeFileSync(
        join(workspaceRoot, 'crates/a/b/Cargo.toml'),
        '[package]\nname = "b"\nversion = "0.1.0"\nedition = "2021"\n',
      );
      writeFileSync(join(workspaceRoot, 'crates/a/b/in-tree-schema.txt'), 'in-tree-v1\n');
      writeFileSync(join(workspaceRoot, 'crates/a/b/schema.txt'), 'schema-v1\n');
      writeFileSync(join(workspaceRoot, 'crates/a/b/gen.txt'), 'gen-v1\n');
      // Unrelated sibling whose literal filename uses glob metacharacters (`[g]en.txt`):
      // must NOT produce `!crates/a/b/[g]en.txt` that would match protected `crates/a/b/gen.txt`!
      writeFileSync(join(workspaceRoot, 'crates/a/b/[g]en.txt'), 'bracket-sibling\n');
      writeFileSync(join(workspaceRoot, 'crates/a/b/extra.txt'), 'unrelated\n');
      writeFileSync(join(workspaceRoot, 'crates/a/b/src/lib.rs'), 'pub fn b() {}\n');
      writeFileSync(
        join(workspaceRoot, 'crates/a/b/c/Cargo.toml'),
        '[package]\nname = "c"\nversion = "0.1.0"\nedition = "2021"\n',
      );
      writeFileSync(
        join(workspaceRoot, 'crates/a/b/c/src/lib.rs'),
        'pub const SCHEMA: &str = include_str!("../../schema.txt");\n',
      );
      writeFileSync(
        join(workspaceRoot, 'crates/a/b/d/Cargo.toml'),
        '[package]\nname = "d"\nversion = "0.1.0"\nedition = "2021"\n',
      );
      writeFileSync(join(workspaceRoot, 'crates/a/b/d/src/lib.rs'), 'pub fn d() {}\n');
      await prepareCargoFixture(workspaceRoot);

      const [, createNodes] = createNodesV2ForPlatform('darwin', 'arm64');
      const results = await createNodes(
        ['package.json', 'codegen/package.json'],
        { cargoTestGeneratedBy: 'repo:generated-sources' },
        { workspaceRoot, nxJsonConfiguration: {} },
      );
      // The group's host archive builds what its serial run executes: it carries the group's reads and generators.
      const serialRunner = results.find(([file]) => file === 'package.json')?.[1].projects?.['.']?.targets?.[
        'cargo-cross-test-crate-archive-group-real-apfs-aarch64-apple-darwin'
      ];
      expect(serialRunner).toBeDefined();
      expect(serialRunner?.dependsOn).toContain('tools:gen');

      const nxPatterns = (serialRunner?.inputs ?? []).flatMap((input) =>
        typeof input === 'string' && input.includes('{workspaceRoot}/') ? [input.replace('{workspaceRoot}/', '')] : [],
      );
      const workspaceFiles = [
        'crates/a/Cargo.toml',
        'crates/a/build.rs',
        'crates/a/src/lib.rs',
        'crates/a/b/Cargo.toml',
        'crates/a/b/in-tree-schema.txt',
        'crates/a/b/schema.txt',
        'crates/a/b/gen.txt',
        'crates/a/b/[g]en.txt',
        'crates/a/b/extra.txt',
        'crates/a/b/src/lib.rs',
        'crates/a/b/c/Cargo.toml',
        'crates/a/b/c/src/lib.rs',
        'crates/a/b/d/Cargo.toml',
        'crates/a/b/d/src/lib.rs',
      ].map((file) => ({ file, hash: 'h' }));
      const matched = filterUsingGlobPatterns('.', workspaceFiles, nxPatterns)
        .map((entry) => entry.file)
        .sort();
      expect(nxPatterns).not.toContain('!crates/[a]/**');
      expect(nxPatterns).not.toContain('!crates/a/b/[g]en.txt');
      expect(matched).toContain('crates/a/b/in-tree-schema.txt');
      expect(matched).toContain('crates/a/b/gen.txt');
      expect(matched).toContain('crates/a/b/schema.txt');
      expect(matched).toContain('crates/a/b/Cargo.toml');
      expect(matched).toContain('crates/a/src/lib.rs');
      expect(matched).toContain('crates/a/b/c/src/lib.rs');
      expect(matched).not.toContain('crates/a/b/src/lib.rs');
      expect(matched).not.toContain('crates/a/b/extra.txt');
      expect(matched).not.toContain('crates/a/b/d/src/lib.rs');
    } finally {
      rmSync(workspaceRoot, { recursive: true, force: true });
    }
  });

  it('keys ttsc-plugin-hosts on the exact emitted helper closure (missing on helper edits, hitting on unrelated executor edits)', async () => {
    // Derived-closure proof: TTSC_PREPARE_HOST_OUTPUT_GLOBS matches the exact transitive runtime ESM imports
    // of src/bin/smoo-nx-prepare-ttsc-hosts.ts (neither missing a reached module nor carrying stale entries).
    const srcDir = resolve(import.meta.dir);
    const execScheduleSrcDir = resolve(srcDir, '../../exec-schedule/src');
    const runtimeVisited = new Set<string>();
    const queue = [join(srcDir, 'bin/smoo-nx-prepare-ttsc-hosts.ts')];
    const runtimeImportPattern = /(?:import|export)\s+(?!type\b)(?:[\s\S]*?\s+from\s+)?['"]([^'"]+)['"]/g;
    while (queue.length > 0) {
      const current = queue.shift();
      if (current === undefined || runtimeVisited.has(current)) continue;
      runtimeVisited.add(current);
      const source = readFileSync(current, 'utf8');
      for (const match of source.matchAll(runtimeImportPattern)) {
        const spec = match[1];
        if (spec === undefined || spec.startsWith('node:')) continue;
        if (spec === '@smoothbricks/exec-schedule/runner-sizing') {
          const target = join(execScheduleSrcDir, 'runner-sizing.ts');
          if (!existsSync(target)) throw new Error(`Missing workspace runtime source target: ${target}`);
          queue.push(target);
        } else if (spec === '@smoothbricks/exec-schedule/host-cores') {
          const target = join(execScheduleSrcDir, 'host-cores.ts');
          if (!existsSync(target)) throw new Error(`Missing workspace runtime source target: ${target}`);
          queue.push(target);
        } else if (spec.startsWith('./') || spec.startsWith('../')) {
          const target = resolve(dirname(current), spec.replace(/\.js$/, '.ts'));
          if (!existsSync(target)) throw new Error(`Unresolved relative source import "${spec}" from ${current}`);
          queue.push(target);
        } else {
          throw new Error(`Unexpected bare runtime source import "${spec}" from ${current}`);
        }
      }
    }
    const derivedGlobs = [...runtimeVisited]
      .map((absPath) => {
        const rel = absPath.startsWith(`${srcDir}/`)
          ? absPath.slice(srcDir.length + 1)
          : absPath.slice(execScheduleSrcDir.length + 1);
        return `**/dist/${rel.replace(/\.ts$/, '.js')}`;
      })
      .sort();
    expect([...TTSC_PREPARE_HOST_OUTPUT_GLOBS].sort()).toEqual(derivedGlobs);

    // Unconditionally prove against the actual emitted JS import graph in `dist/` (built before test via `tsc-js`).
    const distDir = resolve(srcDir, '../dist');
    const execScheduleDistDir = resolve(srcDir, '../../exec-schedule/dist');
    const emittedEntry = join(distDir, 'bin/smoo-nx-prepare-ttsc-hosts.js');
    expect(existsSync(emittedEntry)).toBe(true);
    const emittedVisited = new Set<string>();
    const emittedQueue = [emittedEntry];
    const jsImportPattern = /(?:import|export)\s+(?:[\s\S]*?\s+from\s+)?['"]([^'"]+)['"]/g;
    while (emittedQueue.length > 0) {
      const current = emittedQueue.shift();
      if (current === undefined || emittedVisited.has(current)) continue;
      emittedVisited.add(current);
      const js = readFileSync(current, 'utf8');
      for (const match of js.matchAll(jsImportPattern)) {
        const spec = match[1];
        if (spec === undefined || spec.startsWith('node:')) continue;
        if (spec === '@smoothbricks/exec-schedule/runner-sizing') {
          const target = join(execScheduleDistDir, 'runner-sizing.js');
          if (!existsSync(target)) throw new Error(`Missing emitted workspace import target: ${target}`);
          emittedQueue.push(target);
        } else if (spec === '@smoothbricks/exec-schedule/host-cores') {
          const target = join(execScheduleDistDir, 'host-cores.js');
          if (!existsSync(target)) throw new Error(`Missing emitted workspace import target: ${target}`);
          emittedQueue.push(target);
        } else if (spec.startsWith('./') || spec.startsWith('../')) {
          const target = resolve(dirname(current), spec);
          if (!existsSync(target)) throw new Error(`Unresolved relative emitted import "${spec}" from ${current}`);
          emittedQueue.push(target);
        } else {
          throw new Error(`Unexpected bare runtime emitted import "${spec}" from ${current}`);
        }
      }
    }
    const emittedGlobs = [...emittedVisited]
      .map((absPath) => {
        const rel = absPath.startsWith(`${distDir}/`)
          ? absPath.slice(distDir.length + 1)
          : absPath.slice(execScheduleDistDir.length + 1);
        return `**/dist/${rel}`;
      })
      .sort();
    expect([...TTSC_PREPARE_HOST_OUTPUT_GLOBS].sort()).toEqual(emittedGlobs);

    const workspaceRoot = mkdtempSync(join(tmpdir(), 'sb-ttsc-host-helper-hash-'));
    try {
      mkdirSync(join(workspaceRoot, 'packages/nx-plugin/dist/bin'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'packages/nx-plugin/dist/executors/bounded-exec'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'packages/nx-plugin/src'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'packages/app/src'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'node_modules/@smoothbricks'), { recursive: true });
      writeFileSync(
        join(workspaceRoot, 'package.json'),
        JSON.stringify({ name: '@helperhash/root', private: true, workspaces: ['packages/*'] }),
      );
      writeFileSync(join(workspaceRoot, 'tsconfig.base.json'), JSON.stringify({ compilerOptions: { strict: true } }));
      writeFileSync(
        join(workspaceRoot, 'packages/nx-plugin/package.json'),
        JSON.stringify({ name: '@smoothbricks/nx-plugin', nx: { name: 'nx-plugin' } }),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/nx-plugin/runtime-input.sh'),
        readFileSync(resolve(import.meta.dir, '../runtime-input.sh'), 'utf8'),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/nx-plugin/tsconfig.lib.json'),
        JSON.stringify({ extends: '../../tsconfig.base.json', compilerOptions: { outDir: 'dist' } }),
      );
      writeFileSync(join(workspaceRoot, 'packages/nx-plugin/src/index.ts'), 'export const plugin = 1;\n');
      writeFileSync(
        join(workspaceRoot, 'packages/nx-plugin/dist/bin/smoo-nx-prepare-ttsc-hosts.js'),
        'import { discoverTtscHostPlanNode } from "../ttsc-host-node.js"; import { prepareTtscConfigsIntoCache } from "../ttsc-host-prepare.js"; console.log(discoverTtscHostPlanNode, prepareTtscConfigsIntoCache);\n',
      );
      writeFileSync(
        join(workspaceRoot, 'packages/nx-plugin/dist/ttsc-host-node.js'),
        'import { discoverTtscHostPlanFromFs } from "./inference.js"; export const discoverTtscHostPlanNode = () => discoverTtscHostPlanFromFs;\n',
      );
      writeFileSync(
        join(workspaceRoot, 'packages/nx-plugin/dist/ttsc-host-prepare.js'),
        'export const prepareTtscConfigsIntoCache = () => "v1";\n',
      );
      writeFileSync(
        join(workspaceRoot, 'packages/nx-plugin/dist/inference.js'),
        'export const discoverTtscHostPlanFromFs = () => "v1";\n',
      );
      writeFileSync(
        join(workspaceRoot, 'packages/nx-plugin/dist/executors/bounded-exec/executor.js'),
        'export const unrelatedExecutor = "v1";\n',
      );
      symlinkSync(
        join(workspaceRoot, 'packages/nx-plugin'),
        join(workspaceRoot, 'node_modules/@smoothbricks/nx-plugin'),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/app/package.json'),
        JSON.stringify({
          name: '@helperhash/app',
          nx: {
            name: 'app',
            targets: {
              test: {
                executor: BOUNDED_EXEC_EXECUTOR,
                options: { command: 'bun test --timeout=0', cwd: '{projectRoot}' },
              },
            },
          },
        }),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/app/bunfig.toml'),
        '[test]\npreload = ["@smoothbricks/validation/bun/preload"]\n',
      );
      writeFileSync(
        join(workspaceRoot, 'packages/app/tsconfig.test.json'),
        JSON.stringify({ extends: '../../tsconfig.base.json' }),
      );
      writeFileSync(join(workspaceRoot, 'packages/app/src/app.test.ts'), 'export {};\n');

      const [, createNodes] = createNodesV2ForPlatform('darwin', 'arm64');
      const results = await createNodes(
        ['package.json', 'packages/nx-plugin/package.json', 'packages/app/package.json'],
        {},
        { workspaceRoot, nxJsonConfiguration: {} },
      );
      const pluginProject = results.find(([file]) => file === 'packages/nx-plugin/package.json')?.[1].projects?.[
        'packages/nx-plugin'
      ];
      const appProject = results.find(([file]) => file === 'packages/app/package.json')?.[1].projects?.['packages/app'];
      expect(pluginProject?.targets?.['tsc-js']?.outputs).toEqual(['{projectRoot}/dist/']);
      expect(appProject?.targets?.['ttsc-plugin-hosts']?.dependsOn).toEqual([
        { projects: ['nx-plugin'], target: 'build' },
      ]);
      expect(appProject?.targets?.['ttsc-plugin-hosts']?.inputs).toContainEqual({
        dependentTasksOutputFiles: '**/dist/ttsc-host-node.js',
        transitive: true,
      });
      expect(appProject?.targets?.['ttsc-plugin-hosts']?.inputs).not.toContainEqual({
        dependentTasksOutputFiles: '**/dist/**/*.js',
        transitive: true,
      });

      // Hash through Nx's real task hasher with `app:ttsc-plugin-hosts -> nx-plugin:build -> nx-plugin:tsc-js`.
      const projectGraph: ProjectGraph = {
        nodes: {
          'nx-plugin': {
            name: 'nx-plugin',
            type: 'lib',
            data: {
              root: 'packages/nx-plugin',
              name: 'nx-plugin',
              targets: pluginProject?.targets ?? {},
            },
          },
          app: {
            name: 'app',
            type: 'lib',
            data: {
              root: 'packages/app',
              name: 'app',
              targets: appProject?.targets ?? {},
            },
          },
        },
        externalNodes: {
          'bun-lock:.': { type: 'npm', name: 'bun-lock:.', data: { version: '1', packageName: 'bun-lock:.' } },
          'bun-lock:packages/app': {
            type: 'npm',
            name: 'bun-lock:packages/app',
            data: { version: '1', packageName: 'bun-lock:packages/app' },
          },
        },
        dependencies: { 'nx-plugin': [], app: [] },
      };
      const taskGraph = createTaskGraph(projectGraph, {}, ['app'], ['ttsc-plugin-hosts'], undefined, {});
      expect(Object.keys(taskGraph.tasks).sort()).toEqual([
        'app:ttsc-plugin-hosts',
        'nx-plugin:build',
        'nx-plugin:tsc-js',
      ]);
      const hashPrepareTask = async (): Promise<string> => {
        const context = new WorkspaceContext(workspaceRoot, join(workspaceRoot, '.nx/workspace-data'));
        const workspaceFiles = context.getWorkspaceFiles({
          'packages/nx-plugin': 'nx-plugin',
          'packages/app': 'app',
        });
        const refs = workspaceFiles.externalReferences;
        if (refs === undefined) throw new Error('expected externalReferences');
        const hasher = new NativeTaskHasherImpl(workspaceRoot, {}, projectGraph, refs, {
          selectivelyHashTsConfig: false,
        });
        const [hashed] = await hasher.hashTasks(
          [taskGraph.tasks['app:ttsc-plugin-hosts']],
          taskGraph,
          { 'app:ttsc-plugin-hosts': process.env },
          workspaceRoot,
        );
        return hashed?.value ?? '';
      };

      const hash1 = await hashPrepareTask();
      expect(hash1.length).toBeGreaterThan(0);

      // Required HIT: editing an unrelated emitted executor file must NOT change app:ttsc-plugin-hosts hash!
      writeFileSync(
        join(workspaceRoot, 'packages/nx-plugin/dist/executors/bounded-exec/executor.js'),
        'export const unrelatedExecutor = "v2";\n',
      );
      const hashUnrelated = await hashPrepareTask();
      expect(hashUnrelated).toBe(hash1);

      // Required MISS: modify ONLY dist/ttsc-host-node.js (leaving launcher untouched!).
      writeFileSync(
        join(workspaceRoot, 'packages/nx-plugin/dist/ttsc-host-node.js'),
        'import { discoverTtscHostPlanFromFs } from "./inference.js"; export const discoverTtscHostPlanNode = () => [discoverTtscHostPlanFromFs, "v2"];\n',
      );
      const hash2 = await hashPrepareTask();
      expect(hash2).not.toBe(hash1);

      // Required MISS: modify ONLY dist/inference.js (leaving launcher and ttsc-host-node.js untouched!).
      writeFileSync(
        join(workspaceRoot, 'packages/nx-plugin/dist/inference.js'),
        'export const discoverTtscHostPlanFromFs = () => "v2";\n',
      );
      const hash3 = await hashPrepareTask();
      expect(hash3).not.toBe(hash2);
      expect(hash3).not.toBe(hash1);
    } finally {
      rmSync(workspaceRoot, { recursive: true, force: true });
    }
  });

  it('propagates scoped generated Cargo reads to workspace compiles while keeping unrelated leaf keys unchanged', async () => {
    const workspaceRoot = mkdtempSync(join(tmpdir(), 'sb-cargo-gen-workspace-'));
    try {
      mkdirSync(join(workspaceRoot, 'crates/reader/src'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'crates/other/src'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'codegen'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'shared'), { recursive: true });
      writeFileSync(
        join(workspaceRoot, 'package.json'),
        JSON.stringify({
          name: 'repo',
          private: true,
          workspaces: ['codegen'],
          nx: {
            targets: {
              'generated-sources': {
                executor: 'nx:noop',
                dependsOn: ['tools:codec'],
                metadata: { cargoTestReads: { 'crates/reader/build.rs': ['shared/wire.js'] } },
              },
            },
          },
        }),
      );
      writeFileSync(join(workspaceRoot, 'codegen/package.json'), JSON.stringify({ name: 'tools', private: true }));
      writeFileSync(
        join(workspaceRoot, 'codegen/project.json'),
        JSON.stringify({
          targets: {
            codec: { outputs: ['{workspaceRoot}/shared/wire.js'] },
          },
        }),
      );
      writeFileSync(
        join(workspaceRoot, 'Cargo.toml'),
        [
          '[workspace]',
          'resolver = "2"',
          'members = ["crates/reader", "crates/other"]',
          '[workspace.metadata.smoothbricks.test]',
          'cross-targets = ["aarch64-unknown-linux-gnu"]',
          '',
        ].join('\n'),
      );
      writeFileSync(
        join(workspaceRoot, 'crates/reader/Cargo.toml'),
        '[package]\nname = "reader"\nversion = "0.1.0"\nedition = "2021"\n',
      );
      writeFileSync(join(workspaceRoot, 'crates/reader/build.rs'), 'fn main() {}\n');
      writeFileSync(join(workspaceRoot, 'crates/reader/src/lib.rs'), 'pub fn r() {}\n');
      writeFileSync(
        join(workspaceRoot, 'crates/other/Cargo.toml'),
        '[package]\nname = "other"\nversion = "0.1.0"\nedition = "2021"\n',
      );
      writeFileSync(join(workspaceRoot, 'crates/other/src/lib.rs'), 'pub fn o() {}\n');
      writeFileSync(join(workspaceRoot, 'shared/wire.js'), 'export const wire = 1;\n');
      await prepareCargoFixture(workspaceRoot);

      const [, createNodes] = createNodesV2ForPlatform('darwin', 'arm64');
      const results = await createNodes(
        ['package.json', 'codegen/package.json'],
        { cargoTestGeneratedBy: 'repo:generated-sources' },
        { workspaceRoot, nxJsonConfiguration: {} },
      );
      const rootTargets = results.find(([file]) => file === 'package.json')?.[1].projects?.['.']?.targets;
      expect(rootTargets).toBeDefined();

      const crossBuild = rootTargets?.[cargoCrossTestCrateArchiveTargetName('reader', 'aarch64-unknown-linux-gnu')];
      const workspaceCompileTargets = [
        crossBuild,
        rootTargets?.['cargo-lint'],
        rootTargets?.[CARGO_CROSS_LINT_TARGET],
        rootTargets?.mutation,
        rootTargets?.bench,
        // The reader's host archive (this mac's own tests) builds with the same generated reads.
        rootTargets?.[cargoCrossTestCrateArchiveTargetName('reader', 'aarch64-apple-darwin')],
      ];
      for (const target of workspaceCompileTargets) {
        expect(target?.dependsOn).toContain('tools:codec');
        expect(target?.inputs).toContain('{workspaceRoot}/shared/wire.js');
        expect(target?.inputs).toContainEqual({ dependentTasksOutputFiles: 'shared/wire.js', transitive: false });
      }
      // Unrelated crate leaf stays unaffected by reader's generated input!
      const otherHostArchive = rootTargets?.[cargoCrossTestCrateArchiveTargetName('other', 'aarch64-apple-darwin')];
      expect(otherHostArchive?.dependsOn).not.toContain('tools:codec');
      expect(otherHostArchive?.inputs).not.toContain('{workspaceRoot}/shared/wire.js');
      expect(
        rootTargets?.[cargoCrossTestCrateArchiveTargetName('other', 'aarch64-unknown-linux-gnu')]?.dependsOn,
      ).not.toContain('tools:codec');
    } finally {
      rmSync(workspaceRoot, { recursive: true, force: true });
    }
  });
});

describe('nativeOutputPlatform', () => {
  const host = 'darwin-arm64';
  const of = (command: string) => nativeOutputPlatform({ command }, host);

  it('is the inferring host for a native build that names no target', () => {
    expect(of('mkdir -p dist && ../../stsc/.bin/stsc build src/cli.ts --emit=exe --out dist/cli')).toBe(host);
    expect(of('cargo build --release -p tool')).toBe(host);
    expect(of('go build -o dist/tool ./cmd/tool')).toBe(host);
    expect(of('bun build --compile src/cli.ts --outfile dist/cli')).toBe(host);
    // A triple computed at run time may be the host's.
    expect(of('for t in a b; do SCRIPTC_TARGET=$t scriptc build src/a.ts -o out/$t.o; done')).toBe(host);
  });

  it('is the platform a named triple runs on', () => {
    expect(of('cargo zigbuild --release --target aarch64-unknown-linux-gnu')).toBe('linux-arm64');
    expect(of('SCRIPTC_TARGET=x86_64-linux-musl scriptc build src/a.ts -o a.o')).toBe('linux-x64');
    expect(of('GOOS=linux GOARCH=amd64 go build ./cmd/tool')).toBe('linux-x64');
    expect(of('bun build --compile --target=bun-linux-arm64 src/cli.ts')).toBe('linux-arm64');
    expect(
      nativeOutputPlatform(
        { executor: '@smoothbricks/nx-plugin:scriptc-native', triple: 'aarch64-apple-darwin' },
        'linux-x64',
      ),
    ).toBe('darwin-arm64');
  });

  it('binds a build with a host-native part to the host', () => {
    expect(of('cargo build && cargo zigbuild --target x86_64-unknown-linux-gnu')).toBe(host);
  });

  it('is nothing for WebAssembly, JavaScript or a command that compiles nothing native', () => {
    expect(of('stsc build src/lib.ts --emit=wasm --out lib.wasm')).toBeUndefined();
    expect(of('cargo build --target wasm32-unknown-unknown')).toBeUndefined();
    expect(of('tsc -p tsconfig.build.json && cp -R src/@scriptc dist')).toBeUndefined();
  });

  it('refuses one command that builds for two named foreign platforms', () => {
    expect(() =>
      of('cargo zigbuild --target aarch64-unknown-linux-gnu && cargo zigbuild --target x86_64-unknown-linux-gnu'),
    ).toThrow('builds native outputs for linux-arm64 and linux-x64');
  });
});

describe('executedWorkspacePaths', () => {
  it('is each step program that names a workspace path, resolved from the cwd', () => {
    expect(executedWorkspacePaths('../../3-compiler/stsc/.bin/stsc lint src', 'packages/4-devtools/kilnx')).toEqual([
      'packages/3-compiler/stsc/.bin/stsc',
    ]);
    expect(executedWorkspacePaths('mkdir -p out && FOO=1 "./dist/bin/tool" check', 'packages/a')).toEqual([
      'packages/a/dist/bin/tool',
    ]);
  });

  it('is nothing for profile tools, variables, absolute paths and hidden script steps', () => {
    expect(executedWorkspacePaths('sh scripts/build.sh', 'packages/stsc')).toEqual([]);
    expect(executedWorkspacePaths('"${SMOO_TYPECHECK_TSC}" -p tsconfig.json', 'packages/a')).toEqual([]);
    expect(executedWorkspacePaths('cargo build --release && /usr/bin/env true', 'packages/a')).toEqual([]);
  });
});
