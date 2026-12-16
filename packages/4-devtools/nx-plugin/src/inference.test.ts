import { describe, expect, it } from 'bun:test';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, posix, resolve } from 'node:path';
import typia from 'typia';
import { createNodesV2ForPlatform } from './index.js';
import {
  applyInferredTaskKindMetadata,
  boundedTestDefaults,
  boundedTimeoutDefaults,
  bunTestCommandLoadsTtscPreloadFromFs,
  cargoFetchInputs,
  cargoRuntimeVersionSuffix,
  collectPackageHostTsconfigPathsFromFs,
  discoverGoModuleFromFs,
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
  packageExportsLiveTypeScript,
  planProjectLintCommands,
  posixDirname,
  posixJoin,
  posixNormalize,
  posixRelative,
  resolveHostPlatform,
  ttscPluginHostsCacheDirForCwd,
  typecheckCommand,
  typescriptEmitWrites,
  watchCommandFromTestCommand,
} from './inference.js';
import {
  ALL_VERDICTS_EXECUTOR,
  BOUNDED_EXEC_EXECUTOR,
  BOUNDED_TEST_IDLE_TIMEOUT_MS,
  BOUNDED_TEST_KILL_AFTER_MS,
  CARGO_CROSS_LINT_TARGET,
  CARGO_FETCH_TARGET,
  CARGO_PRODUCER_METADATA,
  CARGO_TEST_GROUP_PREFIX,
  CARGO_TEST_TARGET,
  type CargoWorkspaceReadPlan,
  ESLINT_SOURCES_TOKEN,
  goCrossTestBuildTargetName,
  goToolchainInputs,
  PLUGIN_PACKAGE,
  runtimeInput,
  TIDY_SOURCES_TOKEN,
  TYPECHECK_COMPILER_INPUT,
  TYPESCRIPT_EMIT_EXECUTOR,
  type WorkspaceDirEntry,
  type WorkspaceFs,
} from './model.js';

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

describe('@smoothbricks/nx-plugin/model and /inference contracts', () => {
  it('keeps model.ts and inference.ts 100% free of @nx/devkit, nx/*, node:*, typia, and smol-toml imports', () => {
    const srcDir = resolve(import.meta.dir);
    const { external, visited } = collectTransitiveImportSpecifiers([
      join(srcDir, 'model.ts'),
      join(srcDir, 'inference.ts'),
    ]);
    expect(visited.length).toBeGreaterThanOrEqual(2);
    expect(external).toEqual([]);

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

  it('matches node:path.posix across pure POSIX path helpers', () => {
    const normalizeCases = ['', '.', './a/b', 'a/b/../c', 'a//b/c/', '/abs/x/../y', 'a\\b\\c'];
    for (const sample of normalizeCases) {
      expect(posixNormalize(sample)).toBe(posix.normalize(sample.replaceAll('\\', '/')));
    }
    expect(posixJoin('packages/app', 'plugin', 'go.mod')).toBe(posix.join('packages/app', 'plugin', 'go.mod'));
    expect(posixJoin('.', 'tsconfig.lib.json')).toBe(posix.join('.', 'tsconfig.lib.json'));
    expect(posixDirname('packages/app/src/index.ts')).toBe(posix.dirname('packages/app/src/index.ts'));
    expect(posixDirname('tsconfig.json')).toBe(posix.dirname('tsconfig.json'));
    expect(posixRelative('packages/app/plugin', '.')).toBe(posix.relative('packages/app/plugin', '.'));
    expect(posixRelative('packages/app/src', 'packages/app')).toBe(posix.relative('packages/app/src', 'packages/app'));
    expect(posixRelative('packages/app', 'packages/app')).toBe('');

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
      workspaceCargoInputs: ['{workspaceRoot}/packages/core/crates/core/**/*.rs'],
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
    });
    expect(rootPlan.validationTargets).toEqual(['cargo-lint']);
    expect(rootPlan.targets[CARGO_TEST_TARGET]?.dependsOn).toEqual([
      { projects: ['core'], target: 'cargo-test-core-crate-shard1' },
      { projects: ['core'], target: 'cargo-test-core-crate-shard2' },
    ]);
    expect(rootPlan.targets[`${CARGO_TEST_GROUP_PREFIX}host-exclusive`]?.options).toEqual({
      cwd: '.',
      nativeTest: {
        cargoArgs: ['-p', 'core-crate'],
        selectionArgs: ['-E', 'test(/exclusive/)'],
        runArgs: ['--no-fail-fast'],
      },
      parallelism: 1,
    });
    expect(rootPlan.targets[CARGO_CROSS_LINT_TARGET]?.metadata).toEqual(CARGO_PRODUCER_METADATA);
    expect(rootPlan.targets.mutation?.executor).toBe(BOUNDED_EXEC_EXECUTOR);
    expect(rootPlan.targets.bench?.executor).toBe('nx:run-commands');

    const memberPlan = inferCargoWorkspaceTargets({
      projectName: 'core',
      projectRoot: 'packages/core',
      isCargoWorkspaceRoot: false,
      readPlan,
      hasDeclaredTestTarget: false,
      hasTestScript: false,
      hasExistingTestTarget: false,
    });
    expect(memberPlan.validationTargets).toEqual(['cargo-lint']);
    expect(memberPlan.targets['cargo-test-core-crate-shard1']?.dependsOn).toEqual([
      { projects: ['codegen'], target: 'generate' },
    ]);
    expect(memberPlan.targets[CARGO_TEST_TARGET]?.dependsOn).toEqual([
      'cargo-test-core-crate-shard1',
      'cargo-test-core-crate-shard2',
    ]);
    expect(memberPlan.targets['cargo-lint']?.dependsOn).toEqual([
      { projects: ['@example/root'], target: 'cargo-lint' },
    ]);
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
      'packages/app/.cache/tsconfig.json': '{}',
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

  it('maintains parity between pure inference planners and createNodesV2 on a real workspace fixture', async () => {
    const workspaceRoot = mkdtempSync(join(tmpdir(), 'sb-inference-parity-'));
    try {
      mkdirSync(join(workspaceRoot, 'packages/demo/src'), { recursive: true });
      writeFileSync(
        join(workspaceRoot, 'package.json'),
        JSON.stringify({ name: '@parity/root', private: true, workspaces: ['packages/*'] }),
      );
      writeFileSync(join(workspaceRoot, 'tsconfig.base.json'), JSON.stringify({ compilerOptions: { strict: true } }));
      writeFileSync(
        join(workspaceRoot, 'packages/demo/package.json'),
        JSON.stringify({
          name: '@parity/demo',
          bin: { demo: 'dist/ts/bin/demo.js' },
          scripts: { test: 'bun test --timeout=0' },
        }),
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

      const [, createNodes] = createNodesV2ForPlatform('darwin', 'arm64');
      const results = await createNodes(
        ['package.json', 'packages/demo/package.json'],
        {},
        {
          workspaceRoot,
          nxJsonConfiguration: {},
        },
      );
      const demoResult = results.find(([file]) => file === 'packages/demo/package.json');
      const demoTargets = demoResult?.[1].projects?.['packages/demo']?.targets;
      expect(demoTargets).toBeDefined();

      const pureGo = inferGoTargets({
        projectRoot: 'packages/demo',
        goModule: {
          goDir: '',
          needsTtscGoWork: false,
          referencesNodeModulesTtsc: false,
          hasGoTests: true,
          usesCgo: false,
        },
        pluginInstalled: false,
        hasDeclaredTestTarget: false,
        hasTestScript: true,
        bunLockInput: { externalDependencies: ['bun-lock:packages/demo'] },
      });
      applyInferredTaskKindMetadata(pureGo.targets);
      expect(demoTargets?.['go-vet']).toEqual(pureGo.targets['go-vet']);
      expect(demoTargets?.['go-test']).toEqual(pureGo.targets['go-test']);
      expect(demoTargets?.[goCrossTestBuildTargetName('aarch64-apple-darwin')]).toEqual(
        pureGo.targets[goCrossTestBuildTargetName('aarch64-apple-darwin')],
      );
      expect(demoTargets?.['tsc-js']?.outputs).toEqual(inferTypescriptOutputs('dist/ts'));
      expect(demoTargets?.['tsc-js']?.options).toEqual({
        executableOutputs: ['dist/ts/bin/demo.js'],
        tsConfig: 'tsconfig.lib.json',
        cwd: 'packages/demo',
      });
      expect(demoTargets?.['test-watch']?.options).toEqual({
        command: 'bun test --watch --timeout=0',
        cwd: 'packages/demo',
      });
      expect(demoTargets?.build?.dependsOn).toEqual(['^build', 'tsc-js']);
    } finally {
      rmSync(workspaceRoot, { recursive: true, force: true });
    }
  });
});
