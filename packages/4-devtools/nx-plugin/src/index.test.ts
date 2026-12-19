/* eslint-disable no-template-curly-in-string -- Test fixtures assert literal shell or template expressions. */
import { describe, expect, it } from 'bun:test';
import { execFileSync } from 'node:child_process';
import { mkdir, mkdtemp, readFile, realpath, rm, symlink, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { dirname, join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';
import { useFixtureCargoHome } from '@smoothbricks/cargo-retain/testing/fixture-cargo-home';
import { isEslintFileSet } from '@smoothbricks/nx-plugin/eslint-file-set';
import type {
  CreateNodesContextV2,
  CreateNodesV2,
  ProjectGraph,
  ProjectGraphProjectNode,
  TargetConfiguration,
} from 'nx/src/devkit-exports.js';
import { matchGlobPaths, WorkspaceContext } from 'nx/src/native/index.js';
import { AggregateCreateNodesError } from 'nx/src/project-graph/error-types.js';
import { mergeTargetConfigurations } from 'nx/src/project-graph/utils/project-configuration-utils.js';
import { createTargetDefaultsResults } from 'nx/src/project-graph/utils/project-configuration/target-defaults.js';
import { resolveNxTokensInOptions } from 'nx/src/project-graph/utils/project-configuration/target-merging.js';
import { createTaskGraph } from 'nx/src/tasks-runner/create-task-graph.js';
import { findCycles } from 'nx/src/tasks-runner/task-graph-utils.js';
import { getOutputsForTargetAndConfiguration } from 'nx/src/tasks-runner/utils.js';
import { resetWorkspaceContext } from 'nx/src/utils/workspace-context.js';
import { parseJsonConfigFileContent, readConfigFile, sys as typescriptSys } from 'typescript';
import { type CargoFixtureOptions, prepareCargoFixture } from './__tests__/cargo-fixture.js';
import { runtimeInputValue } from './__tests__/runtime-input.js';
import { BOUNDED_TEST_IDLE_TIMEOUT_MS } from './bounded-test-policy.js';
import { OutputOverlapError, refuseOverlappingOutputs } from './build-state-output-policy.js';
import { CARGO_CLOSURE_INPUT, isCargoLockInput } from './cargo-closure-input.js';
import { CARGO_PRODUCER_METADATA } from './cargo-retention-hook.js';
import { NIX_STORE_ROOT } from './cargo-toolchain-paths.js';
import {
  CARGO_TOOLCHAIN_NAMED_INPUT,
  CARGO_TOOLCHAIN_PIN_INPUTS,
  cargoToolchainInputs,
} from './cargo-toolchain-policy.js';
import { exceptionalTestFilter, packageNameFromCargoTestTarget } from './cargo-workspace.js';
import { CARGO_CROSS_LINT_COMMAND, CARGO_CROSS_LINT_TARGET, CARGO_LINT_CLIPPY_COMMAND } from './cross-check-policy.js';
import { ALL_VERDICTS_EXECUTOR } from './executors/all-verdicts/schema.js';
import {
  arrivedFileHashInput,
  cargoCommandNpmPackages,
  createMetadata,
  createNodesV2,
  createNodesV2ForPlatform,
  pluginInstalledIn,
  scriptcBinModules,
} from './index.js';
import { runtimeInput, scriptcVersionInput } from './runtime-input.js';
import { bunTestFileNamesInput } from './test-timings.js';
import { GIT_FORMAT_STAGED_FILE, tidyPatternsInput } from './tidy-sources.js';
import { nativeToolDependsOn, resolveNativeTools } from './tool-bins.js';
import { isRecord } from './type-guards.js';
import { applyWorkspaceConfig, isTestRunnerTargetName, RELEASE_CONFIGURATION } from './workspace-config-policy.js';

useFixtureCargoHome();

/** The inferring host's directory under a tool package's dist/bin, the one inferred commands run a tool from. */
const HOST_TOOLS = `${process.platform === 'darwin' ? 'darwin' : 'linux'}-${process.arch}`;
const BUN_LINT_COMMAND =
  '"${SMOO_LINT_BUN:?is unset, enter the devenv shell (devenv.smoo.nix fetches the lint Bun)}" lint --no-script --type-aware --no-warn-ignored -f stylish {eslintSources}';
const TIDY_CHECK_PREFIX =
  '"${SMOO_TIDY:?is unset, enter the devenv shell (devenv.smoo.nix fetches tidy)}" check --skip-unknown';

const [, rawInferTargets] = createNodesV2;
const inferTargets: typeof rawInferTargets = async (files, options, context) => {
  await prepareCargoFixture(context.workspaceRoot);
  return inferFixture(rawInferTargets, files, options, context);
};

async function inferFixture(handler: CreateNodesV2[1], ...args: Parameters<CreateNodesV2[1]>) {
  try {
    return await handler(...args);
  } catch (error) {
    reportInferenceFailure(error);
  }
}

/** Bun abbreviates AggregateCreateNodesError.errors; keep each owning file and cause visible without changing its type. */
function reportInferenceFailure(error: unknown): never {
  if (error instanceof AggregateCreateNodesError) {
    error.message = [
      error.message,
      ...error.errors.map(([file, cause]) => `${file ?? '<workspace>'}: ${cause.stack ?? cause.message}`),
    ].join('\n');
  }
  throw error;
}
describe('@smoothbricks/nx-plugin inferred targets', () => {
  it('never lets a cache hit on the build aggregate restore its children’s dist', async () => {
    const workspace = await createWorkspace();
    // The emitter keys on one input outside its project, as a transform or toolchain does. The
    // aggregate hashes only the project, so a toolchain change moves the emitter's key and not the
    // aggregate's: the aggregate replays from cache right after the emitter reran.
    const emit: TargetConfiguration = {
      executor: 'nx:run-commands',
      cache: true,
      inputs: ['{projectRoot}/source.txt', '{workspaceRoot}/toolchain.txt'],
      outputs: ['{projectRoot}/dist/'],
      options: { command: 'mkdir -p dist && cat source.txt ../../toolchain.txt > dist/app.js', cwd: '{projectRoot}' },
    };
    const declared = { 'emit-js': emit };
    try {
      await workspace.write(
        'packages/app/package.json',
        JSON.stringify({ name: 'app', private: true, nx: { targets: declared } }),
      );
      const targets = await inferProjectTargets(workspace, 'packages/app/package.json');
      const build = resolveDeclaredOverInferred(targets, declared, 'build');
      expect(build?.dependsOn).toContain('emit-js');
      expect(build?.cache).toBe(true);
      if (build === undefined) throw new Error('app infers no build aggregate over emit-js');

      // A replay restores exactly what Nx resolves as the task's outputs. Left without `outputs`, a
      // `build` target gets Nx's legacy defaults, `{projectRoot}/dist` among them, and the replay
      // puts back the dist the emitter wrote on the run that last produced the aggregate's key.
      const app: ProjectGraphProjectNode = {
        name: 'app',
        type: 'lib',
        data: { root: 'packages/app', targets: { build, 'emit-js': emit } },
      };
      expect(getOutputsForTargetAndConfiguration({ project: 'app', target: 'build' }, {}, app)).toEqual([]);
      expect(getOutputsForTargetAndConfiguration({ project: 'app', target: 'emit-js' }, {}, app)).toEqual([
        'packages/app/dist',
      ]);
    } finally {
      await workspace.cleanup();
    }
  });

  it('names standalone package projects from package metadata', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'specs/prototype/package.json',
        '{"name":"standalone-package","nx":{"name":"standalone-project"}}\n',
      );
      await workspace.write('specs/package-fallback/package.json', '{"name":"package-fallback"}\n');

      const explicit = await inferProject(workspace, 'specs/prototype/package.json');
      const fallback = await inferProject(workspace, 'specs/package-fallback/package.json');

      expect(explicit?.name).toBe('standalone-project');
      expect(explicit?.targets).toEqual({});
      expect(fallback?.name).toBe('package-fallback');
      expect(fallback?.targets).toEqual({});
    } finally {
      await workspace.cleanup();
    }
  });

  it('skips smoo managed raw package.json sources as projects', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'packages/nx-plugin/managed/raw/tooling/typescript-api/package.json',
        '{"name":"@smoothbricks/typescript-api","private":true}\n',
      );
      await workspace.write(
        'tooling/typescript-api/package.json',
        '{"name":"@smoothbricks/typescript-api","private":true}\n',
      );

      const managed = await inferTargets(
        ['packages/nx-plugin/managed/raw/tooling/typescript-api/package.json'],
        undefined,
        workspace.context,
      );
      expect(managed[0]?.[1]).toEqual({});

      const live = await inferProject(workspace, 'tooling/typescript-api/package.json');
      expect(live?.name).toBe('@smoothbricks/typescript-api');
    } finally {
      await workspace.cleanup();
    }
  });

  it('never infers a project from a package.json a build wrote', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/cowshed/package.json', '{"name":"cowshed","private":true}\n');
      // napi's platform build, a dist tree, cargo's target dir, a package cache: every
      // one of these is written by a task, and a graph recomputed while it is being
      // written must not see a second `cowshed` and drop the real one.
      const outputs = [
        'packages/cowshed/.cache/native-debug/package.json',
        'packages/cowshed/dist/npm/linux-x64-gnu/package.json',
        'packages/cowshed/target/debug/build/x/out/package.json',
        'packages/cowshed/node_modules/dep/package.json',
      ];
      for (const path of outputs) {
        await workspace.write(path, '{"name":"cowshed","private":true}\n');
      }

      const inferred = await inferTargets(outputs, undefined, workspace.context);
      for (const [, result] of inferred) {
        expect(result).toEqual({});
      }
      const live = await inferProject(workspace, 'packages/cowshed/package.json');
      expect(live?.name).toBe('cowshed');
    } finally {
      await workspace.cleanup();
    }
  });

  it('keys installed patch data and pins without keying patch documentation', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/example/package.json', '{"name":"example","scripts":{"test":"bun test"}}\n');
      await workspace.write('packages/example/tsconfig.lib.json', '{}\n');
      await workspace.write('packages/example/tsconfig.test.json', '{}\n');
      await workspace.write('patches/nx.patch', 'patch-one\n');
      await workspace.write('patches/compiler/PIN', 'revision-one\n');
      await workspace.write('patches/compiler/VERSION', 'version-one\n');
      await workspace.write('patches/README.md', 'documentation-one\n');
      await workspace.write('patches/compiler/notes.md', 'nested documentation-one\n');
      await workspace.write('packages/unrelated/source.ts', 'export const value = 1;\n');
      const targets = await inferProjectTargets(workspace, 'packages/example/package.json');
      const context = new WorkspaceContext(
        workspace.context.workspaceRoot,
        join(workspace.context.workspaceRoot, '.nx/patch-input-context'),
      );
      for (const name of ['tsc-js', 'typecheck-tests', 'lint']) {
        const inputs = targets[name]?.inputs ?? [];
        const patchInputs = inputs.filter(
          (input): input is string => typeof input === 'string' && input.includes('{workspaceRoot}/patches/'),
        );
        expect(patchInputs.length).toBeGreaterThan(0);
        const positive = patchInputs
          .filter((input) => !input.startsWith('!'))
          .map((input) => input.slice('{workspaceRoot}/'.length));
        const negative = patchInputs
          .filter((input) => input.startsWith('!'))
          .map((input) => input.slice('!{workspaceRoot}/'.length));
        expect(context.glob(positive, negative).sort()).toEqual([
          'patches/compiler/PIN',
          'patches/compiler/VERSION',
          'patches/nx.patch',
        ]);
        const before = context.hashFilesMatchingGlob(positive, negative);
        await workspace.write('patches/README.md', `${name} docs\n`);
        await workspace.write('patches/compiler/notes.md', `${name} nested docs\n`);
        await workspace.write('packages/unrelated/source.ts', `export const value = ${name.length};\n`);
        context.incrementalUpdate(
          ['patches/README.md', 'patches/compiler/notes.md', 'packages/unrelated/source.ts'],
          [],
        );
        expect(context.hashFilesMatchingGlob(positive, negative)).toBe(before);
        let previous = before;
        for (const file of ['patches/nx.patch', 'patches/compiler/PIN', 'patches/compiler/VERSION']) {
          await workspace.write(file, `${name} changed ${file}\n`);
          context.incrementalUpdate([file], []);
          const changed = context.hashFilesMatchingGlob(positive, negative);
          expect(changed).not.toBe(previous);
          previous = changed;
        }
      }
    } finally {
      await workspace.cleanup();
    }
  });

  it('uses the transformer-aware compiler for emit and validation', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'packages/example/package.json',
        '{"name":"example","bin":{"example":"./dist/bin/example.js"},"scripts":{"test":"bun test --pass-with-no-tests"}}\n',
      );
      await workspace.write('packages/example/tsconfig.lib.json', '{}\n');
      await workspace.write('packages/example/tsconfig.test.json', '{}\n');

      const targets = await inferProjectTargets(workspace, 'packages/example/package.json');

      expect(targets['tsc-js']?.executor).toBe('@smoothbricks/nx-plugin:typescript-emit');
      expect(targets['tsc-js']?.options).toEqual({
        executableOutputs: ['./dist/bin/example.js'],
        tsConfig: 'tsconfig.lib.json',
        cwd: 'packages/example',
      });
      const toolchainInputs = [
        '{workspaceRoot}/package.json',
        { externalDependencies: ['bun-lock:packages/example'] },
        '{workspaceRoot}/patches/**/*',
        '!{workspaceRoot}/patches/**/*.md',
        '{workspaceRoot}/tsconfig.base.json',
      ];
      // An emit is a shipped artifact: it hashes the raw manifests, so a
      // version bump reruns it rather than restoring a stale one.
      expect(targets['tsc-js']?.inputs).toEqual([
        'production',
        '^production',
        ...toolchainInputs,
        { env: 'SMOO_TYPECHECK_TSC' },
        '{projectRoot}/tsconfig.lib.json',
      ]);
      expect(targets['tsc-js']?.outputs).toEqual(['{projectRoot}/dist/**/*.{js,cjs,mjs,jsx,d.ts,d.cts,d.mts}{,.map}']);
      // Where `tsc-js` is inferred, `typecheck` delegates to it without re-checking the lib program.
      expect(targets.typecheck).toEqual({ executor: 'nx:noop', inputs: [], dependsOn: ['tsc-js'] });
      // `typecheck-tests` runs the compiler devenv.smoo.nix pins (SMOO_TYPECHECK_TSC) itself, not through
      // ttsc, whose auto-loaded transform plugins would check with their own compiler; and it refuses
      // to fall back to another when the shell does not provide it.
      const typecheckCompiler =
        '"${SMOO_TYPECHECK_TSC:?is unset, enter the devenv shell (devenv.smoo.nix builds the typecheck compiler)}"';
      const checkToolchainInputs = [
        '{workspaceRoot}/patches/**/*',
        '!{workspaceRoot}/patches/**/*.md',
        '{workspaceRoot}/tsconfig.base.json',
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
        { externalDependencies: ['bun-lock:packages/example'] },
      ];
      expect(targets.build?.executor).toBe('nx:noop');
      expect(targets.build?.cache).toBe(true);
      expect(targets.build?.dependsOn).toEqual(['^build', 'tsc-js']);

      expect(targets['typecheck-tests']?.executor).toBe('nx:run-commands');
      expect(targets['typecheck-tests']?.cache).toBe(true);
      expect(targets['typecheck-tests']?.dependsOn).toEqual(['^*-js', 'tsc-js', 'typecheck']);
      expect(targets['typecheck-tests']?.options).toMatchObject({
        command: `${typecheckCompiler} -p tsconfig.test.json --noEmit`,
        cwd: 'packages/example',
      });
      expect(targets['typecheck-tests']?.inputs).toEqual([
        'versionlessDefault',
        '^production',
        ...checkToolchainInputs,
        { env: 'SMOO_TYPECHECK_TSC' },
        '{projectRoot}/tsconfig.test.json',
      ]);

      expect(targets['typecheck-tests:watch']?.executor).toBe('nx:run-commands');
      expect(targets['typecheck-tests:watch']?.continuous).toBe(true);
      expect(targets['typecheck-tests:watch']?.options).toMatchObject({
        command: `${typecheckCompiler} -p tsconfig.test.json --noEmit --watch`,
        cwd: 'packages/example',
      });

      expect(targets['test-watch']?.executor).toBe('nx:run-commands');
      expect(targets['test-watch']?.continuous).toBe(true);
      expect(targets['test-watch']?.dependsOn).toEqual(['typecheck-tests']);
      expect(targets['test-watch']?.options).toMatchObject({
        command: 'bun test --watch --pass-with-no-tests',
        cwd: 'packages/example',
      });

      expect(targets.lint?.cache).toBe(true);
      expect(targets.lint?.dependsOn).toEqual(['typecheck-tests']);
      expect(targets.lint?.inputs).toContain('^production');
    } finally {
      await workspace.cleanup();
    }
  });

  it('keys each package its TypeScript tools load by the scope declaring it, and no root tooling a member never loads', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'package.json',
        JSON.stringify({
          name: 'root',
          private: true,
          devDependencies: {
            '@nx/expo': '24.0.3',
            '@types/bun': '1.4.4',
            '@typescript/native': 'npm:typescript@^7.0.2',
            tslib: '^2.8.1',
            ttsc: '0.34.1',
            typescript: '^6.0.3',
          },
        }),
      );
      await workspace.write(
        'packages/example/package.json',
        JSON.stringify({ name: 'example', devDependencies: { typescript: '^6.0.3', typia: '14.0.6' } }),
      );
      await workspace.write(
        'packages/example/tsconfig.lib.json',
        JSON.stringify({
          compilerOptions: { plugins: [{ transform: 'typia/lib/transform' }, { transform: 'unlinked' }] },
        }),
      );
      await workspace.write('packages/example/tsconfig.test.json', '{}\n');

      const targets = await inferProjectTargets(workspace, 'packages/example/package.json');
      const own = 'bun-lock:packages/example';
      // The member's own typescript and typia are its node's; a transform no manifest declares loads nothing.
      expect(externalDependencies(targets['tsc-js'])).toEqual([
        [own, '@types/bun', '@typescript/native', 'tslib', 'ttsc'],
      ]);
      expect(targets.typecheck).toEqual({ executor: 'nx:noop', inputs: [], dependsOn: ['tsc-js'] });
      for (const name of ['typecheck-tests', 'lint']) {
        expect(externalDependencies(targets[name])).toEqual([[own, '@types/bun', 'tslib']]);
      }
    } finally {
      await workspace.cleanup();
    }
  });

  it('keys lint on the ESLint the root installs and each package its configs load, by the scope declaring it', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'package.json',
        JSON.stringify({
          name: 'root',
          private: true,
          devDependencies: { '@nx/expo': '24.0.3', eslint: '^9.39.1', 'eslint-plugin-review': '1.0.0' },
        }),
      );
      await workspace.write(
        'node_modules/eslint-plugin-review/package.json',
        '{"name":"eslint-plugin-review","main":"index.cjs"}\n',
      );
      await workspace.write('node_modules/eslint-plugin-review/index.cjs', 'module.exports = {};\n');
      await workspace.write(
        'eslint.config.mjs',
        "import review from 'eslint-plugin-review';\nexport default [review];\n",
      );
      await workspace.write('packages/example/package.json', '{"name":"example"}\n');
      await workspace.write('packages/example/src/index.ts', 'export const value = 1;\n');

      const { lint } = await inferProjectTargets(workspace, 'packages/example/package.json');
      expect(lint?.options?.commands).toEqual([BUN_LINT_COMMAND]);
      expect(externalDependencies(lint)).toContainEqual([
        'bun-lock:packages/example',
        'eslint',
        'eslint-plugin-review',
      ]);
      expect(externalDependencies(lint).flat()).not.toContain('@nx/expo');
    } finally {
      await workspace.cleanup();
    }
  });

  it('typechecks through ttsc a project whose direct dependency declares a dialect, after the targets it names', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'packages/example/package.json',
        '{"name":"example","dependencies":{"dialect":"1.0.0"},"devDependencies":{"plain":"1.0.0"}}\n',
      );
      await workspace.write('packages/example/tsconfig.lib.json', '{}\n');
      await workspace.write('packages/example/tsconfig.test.json', '{}\n');
      await workspace.write(
        'packages/example/node_modules/dialect/package.json',
        '{"name":"dialect","smoo":{"typecheck":{"compiler":"ttsc","dependsOn":["tools:plugins"]}}}\n',
      );
      await workspace.write('packages/example/node_modules/plain/package.json', '{"name":"plain"}\n');

      const project = await inferProject(workspace, 'packages/example/package.json');
      const targets = project?.targets ?? {};

      // When `tsc-js` is inferred, `typecheck` delegates to `tsc-js` (which already runs the dialect plugins).
      expect(targets.typecheck).toEqual({ executor: 'nx:noop', inputs: [], dependsOn: ['tsc-js'] });
      // The noop runs no compiler, so the project names no native compiler identity.
      expect(project?.namedInputs).not.toHaveProperty('typecheckCompiler');
      expect(targets['typecheck-tests']?.options).toMatchObject({ command: 'ttsc -p tsconfig.test.json --noEmit' });
      expect(targets['typecheck-tests']?.inputs).toContainEqual({ env: 'SMOO_TYPECHECK_TSC' });
      expect(targets['typecheck-tests']?.dependsOn).toEqual(['^*-js', 'tsc-js', 'typecheck', 'tools:plugins']);
      expect(targets['typecheck-tests:watch']?.options).toMatchObject({
        command: 'ttsc -p tsconfig.test.json --noEmit --watch',
      });

      // When the project declares its own `tsc-js`, `typecheck` stays on the dialect ttsc route.
      await workspace.write(
        'packages/example/package.json',
        JSON.stringify({
          name: 'example',
          dependencies: { dialect: '1.0.0' },
          devDependencies: { plain: '1.0.0' },
          nx: { targets: { 'tsc-js': { executor: 'nx:noop' } } },
        }),
      );
      const customProject = await inferProject(workspace, 'packages/example/package.json');
      const customTargets = customProject?.targets ?? {};
      expect(customTargets.typecheck?.options).toMatchObject({ command: 'ttsc -p tsconfig.lib.json --noEmit' });
      expect(customTargets.typecheck?.dependsOn).toEqual(['^*-js', 'tools:plugins']);
      // The routed typecheck runs ttsc over the same pinned native compiler, so it carries the same compiler key.
      expect(customTargets.typecheck?.inputs).toContainEqual({ env: 'SMOO_TYPECHECK_TSC' });
      expect(customProject?.namedInputs?.typecheckCompiler).toEqual([{ env: 'SMOO_TYPECHECK_TSC' }]);
    } finally {
      await workspace.cleanup();
    }
  });

  it('names the native typecheck compiler only where the command Nx runs is the inferred one', async () => {
    const cases: readonly (readonly [declared: Record<string, unknown>, named: boolean])[] = [
      [{ inputs: ['...', '{projectRoot}/extra.json'] }, true],
      [{ executor: 'nx:run-commands' }, true],
      [{ executor: 'nx:noop' }, false],
      [{ command: 'tsc -p tsconfig.json --noEmit' }, false],
      [{ options: { command: 'tsc -p tsconfig.json --noEmit' } }, false],
      [{ options: { commands: ['tsc -p tsconfig.json --noEmit'] } }, false],
    ];
    for (const [declared, named] of cases) {
      const workspace = await createWorkspace();
      try {
        await workspace.write(
          'packages/example/package.json',
          `${JSON.stringify({ name: 'example', nx: { targets: { 'tsc-js': { executor: 'nx:noop' }, typecheck: declared } } })}\n`,
        );
        await workspace.write('packages/example/tsconfig.lib.json', '{}\n');

        const project = await inferProject(workspace, 'packages/example/package.json');

        // The inferred target always names the compiler; only a declaration that keeps its command keeps that key.
        expect(project?.targets?.typecheck?.inputs).toContainEqual({ env: 'SMOO_TYPECHECK_TSC' });
        // Even when a declared custom typecheck omits typecheckCompiler, tsc-js still keys the pinned compiler directly.
        expect(project?.targets?.['tsc-js']?.inputs).toContainEqual({ env: 'SMOO_TYPECHECK_TSC' });
        expect([declared, project?.namedInputs?.typecheckCompiler]).toEqual([
          declared,
          named ? [{ env: 'SMOO_TYPECHECK_TSC' }] : undefined,
        ]);
      } finally {
        await workspace.cleanup();
      }
    }
  });

  it('adds no compiler key to a project with no TypeScript emit or typecheck', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/plain/package.json', '{"name":"plain","scripts":{"build":"echo ok"}}\n');
      await workspace.write('packages/plain/src/index.js', 'export const value = 1;\n');

      const project = await inferProject(workspace, 'packages/plain/package.json');
      const targets = project?.targets ?? {};

      expect(targets['tsc-js']).toBeUndefined();
      expect(targets.typecheck).toBeUndefined();
      expect(targets['typecheck-tests']).toBeUndefined();
      expect(project?.namedInputs).not.toHaveProperty('typecheckCompiler');
      for (const target of Object.values(targets)) {
        expect(target.inputs ?? []).not.toContainEqual({ env: 'SMOO_TYPECHECK_TSC' });
      }
    } finally {
      await workspace.cleanup();
    }
  });

  it('refuses a dependency whose dialect declaration has another shape, by its manifest', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/example/package.json', '{"name":"example","dependencies":{"dialect":"1.0.0"}}\n');
      await workspace.write('packages/example/tsconfig.lib.json', '{}\n');
      await workspace.write(
        'packages/example/node_modules/dialect/package.json',
        '{"name":"dialect","smoo":{"typecheck":{"compiler":"tsc","dependsOn":[]}}}\n',
      );

      await expect(inferProjectTargets(workspace, 'packages/example/package.json')).rejects.toThrow(
        /node_modules\/dialect\/package\.json: smoo\.typecheck must be .*\$input\.smoo\.typecheck\.compiler expected "ttsc"/,
      );
    } finally {
      await workspace.cleanup();
    }
  });

  it('hashes the environment a direct dependency declares its plugin lowers by into the transformed emit only', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'packages/example/package.json',
        '{"name":"example","dependencies":{"lowering":"1.0.0"},"devDependencies":{"also-lowering":"1.0.0"}}\n',
      );
      await workspace.write('packages/example/tsconfig.lib.json', '{}\n');
      await workspace.write(
        'packages/example/node_modules/lowering/package.json',
        '{"name":"lowering","smoo":{"compileEnv":["NODE_ENV"]}}\n',
      );
      await workspace.write(
        'packages/example/node_modules/also-lowering/package.json',
        '{"name":"also-lowering","smoo":{"compileEnv":["NODE_ENV","LOWERING_MODE"]}}\n',
      );

      const targets = await inferProjectTargets(workspace, 'packages/example/package.json');

      const environment = targets['tsc-js']?.inputs?.filter((input) => typeof input === 'object' && 'env' in input);
      expect(environment).toEqual([{ env: 'SMOO_TYPECHECK_TSC' }, { env: 'NODE_ENV' }, { env: 'LOWERING_MODE' }]);
      expect(targets.typecheck).toEqual({ executor: 'nx:noop', inputs: [], dependsOn: ['tsc-js'] });
    } finally {
      await workspace.cleanup();
    }
  });

  it('refuses a dependency whose compile-environment declaration has another shape, by its manifest', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'packages/example/package.json',
        '{"name":"example","dependencies":{"lowering":"1.0.0"}}\n',
      );
      await workspace.write('packages/example/tsconfig.lib.json', '{}\n');
      await workspace.write(
        'packages/example/node_modules/lowering/package.json',
        '{"name":"lowering","smoo":{"compileEnv":"NODE_ENV"}}\n',
      );

      await expect(inferProjectTargets(workspace, 'packages/example/package.json')).rejects.toThrow(
        /node_modules\/lowering\/package\.json: smoo\.compileEnv must be/,
      );
    } finally {
      await workspace.cleanup();
    }
  });
  it('makes executable only the bins its own emit writes', async () => {
    const workspace = await createWorkspace();
    try {
      // A bin under outDir is tsc-js's. One in a sibling directory that shares its prefix (bundled by another
      // target) or a checked-in launcher is not this emit's to make executable.
      await workspace.write(
        'packages/example/package.json',
        '{"name":"example","bin":{"example":"./dist/bin/example.js","bundled":"./dist-bin/cli.js","launcher":"./bin/example"}}\n',
      );
      await workspace.write('packages/example/tsconfig.lib.json', '{"compilerOptions":{"outDir":"dist"}}\n');
      expect((await inferProjectTargets(workspace, 'packages/example/package.json'))['tsc-js']?.options).toEqual({
        executableOutputs: ['./dist/bin/example.js'],
        tsConfig: 'tsconfig.lib.json',
        cwd: 'packages/example',
      });

      // tsc-js emits declarations into dist-types while a declared build, run after it, emits the bin into dist. A
      // clean checkout runs tsc-js first, so a tsc-js that claimed the bin stat'ed a file nothing had written yet.
      await workspace.write('packages/example/package.json', '{"name":"example","bin":{"example":"./dist/cli.js"}}\n');
      await workspace.write('packages/example/tsconfig.lib.json', '{"compilerOptions":{"outDir":"dist-types"}}\n');
      expect((await inferProjectTargets(workspace, 'packages/example/package.json'))['tsc-js']?.options).toEqual({
        tsConfig: 'tsconfig.lib.json',
        cwd: 'packages/example',
      });

      // A config that states no outDir is declared to emit JavaScript beneath dist; nothing else is its to claim.
      await workspace.write(
        'packages/example/package.json',
        '{"name":"example","bin":{"example":"./dist/bin/example.js","native":"./dist/bin/native","launcher":"./bin/example"}}\n',
      );
      await workspace.write('packages/example/tsconfig.lib.json', '{}\n');
      expect((await inferProjectTargets(workspace, 'packages/example/package.json'))['tsc-js']?.options).toEqual({
        executableOutputs: ['./dist/bin/example.js'],
        tsConfig: 'tsconfig.lib.json',
        cwd: 'packages/example',
      });
    } finally {
      await workspace.cleanup();
    }
  });

  describe('scriptc bin module selection', () => {
    const bins = new Map([
      ['tool', './dist/ts/node-cli.js'],
      ['other', 'dist/ts/bin/other.js'],
    ]);
    const defaults = { tool: 'node-cli.js', other: 'bin/other.js' };
    it.each([
      ['absent scriptc', undefined, defaults],
      ['empty scriptc', {}, defaults],
      ['empty overrides', { entries: {} }, defaults],
      ['FFI only', { ffi: {} }, defaults],
      [
        'partial override',
        { entries: { tool: './dist/ts/bin/native-cli.js' } },
        { ...defaults, tool: 'bin/native-cli.js' },
      ],
      [
        'normalized override',
        { entries: { tool: 'dist/ts/bin/../native-cli.js' } },
        { ...defaults, tool: 'native-cli.js' },
      ],
      [
        'both overrides',
        { entries: { tool: 'dist/ts/a.js', other: './dist/ts/b.js' } },
        { tool: 'a.js', other: 'b.js' },
      ],
    ] as const)('%s', (_name, scriptc, expected) => {
      expect(scriptcBinModules(bins, scriptc, 'package.json', 'dist/ts')).toEqual(expected);
    });

    it.each([
      ['null scriptc', null, 'scriptc must be an object'],
      ['array scriptc', [], 'scriptc must be an object'],
      ['string scriptc', 'native-cli.js', 'scriptc must be an object'],
      ['null map', { entries: null }, 'scriptc.entries must be an object'],
      ['array map', { entries: [] }, 'scriptc.entries must be an object'],
      ['string map', { entries: 'dist/ts/native-cli.js' }, 'scriptc.entries must be an object'],
      ['unknown name', { entries: { added: 'dist/ts/native-cli.js' } }, 'scriptc.entries.added is not declared in bin'],
      ['empty value', { entries: { tool: '' } }, 'scriptc.entries.tool must be a non-empty module path'],
      ['null value', { entries: { tool: null } }, 'scriptc.entries.tool must be a non-empty module path'],
      ['number value', { entries: { tool: 7 } }, 'scriptc.entries.tool must be a non-empty module path'],
      ['object value', { entries: { tool: {} } }, 'scriptc.entries.tool must be a non-empty module path'],
      ['absolute path', { entries: { tool: '/dist/ts/native-cli.js' } }, 'scriptc.entries.tool must name JavaScript'],
      [
        'outside project',
        { entries: { tool: '../dist/ts/native-cli.js' } },
        'scriptc.entries.tool must name JavaScript',
      ],
      [
        'outside outDir',
        { entries: { tool: 'dist/ts/../native-cli.js' } },
        'scriptc.entries.tool must name JavaScript',
      ],
      ['native output', { entries: { tool: 'dist/bin/native-cli.js' } }, 'scriptc.entries.tool must name JavaScript'],
      [
        'outDir prefix',
        { entries: { tool: 'dist/ts-other/native-cli.js' } },
        'scriptc.entries.tool must name JavaScript',
      ],
      [
        'TypeScript source',
        { entries: { tool: 'dist/ts/native-cli.ts' } },
        'scriptc.entries.tool must name JavaScript',
      ],
    ] as const)('refuses %s', (_name, scriptc, message) => {
      expect(() => scriptcBinModules(bins, scriptc, 'package.json', 'dist/ts')).toThrow(`package.json: ${message}`);
    });

    it.each([
      ['default', undefined, 'node-cli.js'],
      ['override', { entries: { ['__proto__']: './dist/ts/native-cli.js' } }, 'native-cli.js'],
    ] as const)('keeps __proto__ as an own module property with %s selection', (_name, scriptc, expected) => {
      const modules = scriptcBinModules(
        new Map([['__proto__', './dist/ts/node-cli.js']]),
        scriptc,
        'package.json',
        'dist/ts',
      );
      expect(Object.hasOwn(modules, '__proto__')).toBe(true);
      expect(Object.keys(modules)).toEqual(['__proto__']);
      // eslint-disable-next-line no-proto -- Deliberately asserts __proto__ own-key preservation.
      expect(modules['__proto__']).toBe(expected);
    });

    it('validates public bin paths even when their native modules are overridden', () => {
      expect(() =>
        scriptcBinModules(
          new Map([['tool', 'outside/node-cli.js']]),
          { entries: { tool: 'dist/ts/native-cli.js' } },
          'package.json',
          'dist/ts',
        ),
      ).toThrow('package.json: bin.tool must name JavaScript tsc-js emits under dist/ts/');
    });
  });

  it('compiles the bins of a scriptc package into dist/bin/<platform>, one target per platform', async () => {
    const workspace = await createWorkspace();
    try {
      const manifest = {
        name: '@scope/tool',
        bin: { 'smoo-nx-tool': './dist/ts/bin/smoo-nx-tool.js' },
        scriptc: {},
      };
      const libTsconfig = '{"compilerOptions":{"rootDir":"src","outDir":"dist/ts"}}\n';
      await workspace.write('packages/tool/package.json', JSON.stringify(manifest));
      await workspace.write('packages/tool/tsconfig.lib.json', libTsconfig);
      await workspace.write('packages/plain/package.json', JSON.stringify({ ...manifest, scriptc: undefined }));
      await workspace.write('packages/plain/tsconfig.lib.json', libTsconfig);

      const mac = await inferProjectTargets(
        workspace,
        'packages/tool/package.json',
        createNodesV2ForPlatform('darwin', 'arm64'),
      );
      const platforms = [
        ['scriptc-arm64-macos', 'aarch64-macos', 'darwin-arm64'],
        ['scriptc-x64-macos', 'x86_64-macos', 'darwin-x64'],
        ['scriptc-arm64-linux', 'aarch64-linux-musl', 'linux-arm64'],
        ['scriptc-x64-linux', 'x86_64-linux-musl', 'linux-x64'],
      ] as const;
      for (const [name, triple, directory] of platforms) {
        expect(mac[name]).toMatchObject({
          executor: '@smoothbricks/nx-plugin:scriptc-native',
          cache: true,
          // A platform target's closure stays in its family (package-target-policy): no tsc-js sibling.
          dependsOn: ['^*-js'],
          outputs: [`{projectRoot}/dist/bin/${directory}/smoo-nx-tool`],
          options: {
            cwd: 'packages/tool',
            tsConfig: 'tsconfig.lib.json',
            triple,
            outputDirectory: `dist/bin/${directory}`,
            entries: { 'smoo-nx-tool': 'bin/smoo-nx-tool.js' },
          },
        });
        for (const pin of CARGO_TOOLCHAIN_PIN_INPUTS) expect(mac[name]?.inputs).toContain(pin);
        expect(mac[name]?.inputs).toContainEqual(scriptcVersionInput());
        expect(mac[name]?.inputs).toContainEqual({ env: 'SMOO_TYPECHECK_TSC' });
      }
      expect(mac['tsc-js']?.outputs).toEqual(['{projectRoot}/dist/ts/']);
      // Only the host's own platform joins build; the publish legs build the rest by family.
      expect(mac.build?.dependsOn).toContain('scriptc-arm64-macos');
      expect(mac['scriptc-native']).toMatchObject({
        executor: 'nx:noop',
        cache: false,
        outputs: [],
        dependsOn: ['scriptc-arm64-macos'],
      });
      expect(mac.build?.dependsOn).not.toContain('scriptc-x64-macos');
      const linux = await inferProjectTargets(
        workspace,
        'packages/tool/package.json',
        createNodesV2ForPlatform('linux', 'x64'),
      );
      // Every host infers the same four targets: a target's output does not depend on who built it.
      for (const [name] of platforms) expect(linux[name]).toEqual(mac[name]);
      expect(linux.build?.dependsOn).toContain('scriptc-x64-linux');
      expect(linux['scriptc-native']?.dependsOn).toEqual(['scriptc-x64-linux']);
      expect(linux.build?.dependsOn).not.toContain('scriptc-arm64-macos');
      await workspace.write(
        'packages/tool/package.json',
        JSON.stringify({ ...manifest, scriptc: { entries: { 'smoo-nx-tool': './dist/ts/native-cli.js' } } }),
      );
      const overridden = await inferProjectTargets(workspace, 'packages/tool/package.json');
      for (const [name] of platforms) {
        expect(overridden[name]).toEqual({
          ...mac[name],
          options: { ...mac[name]?.options, entries: { 'smoo-nx-tool': 'native-cli.js' } },
        });
      }
      expect(overridden['tsc-js']).toEqual(mac['tsc-js']);
      expect(Object.keys(await inferProjectTargets(workspace, 'packages/plain/package.json'))).not.toContainEqual(
        expect.stringMatching(/^scriptc-/),
      );

      const refusal = async (): Promise<string | undefined> => {
        const failure = await inferProjectTargets(workspace, 'packages/tool/package.json').then(
          () => undefined,
          (error: unknown) => error,
        );
        if (!(failure instanceof AggregateCreateNodesError)) {
          throw new Error(`expected AggregateCreateNodesError, got ${String(failure)}`);
        }
        return failure.errors[0]?.[1]?.message;
      };
      // Unknown entry overrides and malformed scriptc declarations are refused by name.
      await workspace.write(
        'packages/tool/package.json',
        JSON.stringify({ ...manifest, scriptc: { entries: { added: 'dist/ts/native-cli.js' } } }),
      );
      expect(await refusal()).toContain('scriptc.entries.added is not declared in bin; entries cannot add executables');
      await workspace.write('packages/tool/package.json', JSON.stringify({ ...manifest, scriptc: true }));
      expect(await refusal()).toContain('scriptc must be an object');
      // Emitting into dist/ itself would put the JavaScript and the executables in one output.
      await workspace.write('packages/tool/package.json', JSON.stringify(manifest));
      await workspace.write(
        'packages/tool/tsconfig.lib.json',
        '{"compilerOptions":{"rootDir":"src","outDir":"dist"}}\n',
      );
      expect(await refusal()).toMatch(/set tsconfig\.lib\.json compilerOptions\.outDir to "dist\/ts" \(it is "dist"\)/);
    } finally {
      await workspace.cleanup();
    }
  });

  it("hands a scriptc package's FFI to every platform target and hashes the files it is built from", async () => {
    const workspace = await createWorkspace();
    try {
      const ffi = { manifest: 'ffi.json', declarations: { 'src/ffi.d.ts': 'ffi.d.ts' }, sources: ['native/lock.c'] };
      const manifest = {
        name: '@scope/tool',
        bin: { 'smoo-nx-tool': './dist/ts/bin/smoo-nx-tool.js' },
        scriptc: { ffi, entries: { 'smoo-nx-tool': './dist/ts/native-cli.js' } },
      };
      await workspace.write(
        'packages/tool/tsconfig.lib.json',
        '{"compilerOptions":{"rootDir":"src","outDir":"dist/ts"}}\n',
      );
      await workspace.write('packages/tool/package.json', JSON.stringify(manifest));
      const targets = await inferProjectTargets(workspace, 'packages/tool/package.json');
      const names = ['scriptc-arm64-macos', 'scriptc-x64-macos', 'scriptc-arm64-linux', 'scriptc-x64-linux'];
      for (const name of names) {
        expect(targets[name]?.options).toMatchObject({ ffi, entries: { 'smoo-nx-tool': 'native-cli.js' } });
        // Change the manifest, a declaration or a C source and the executable is stale.
        for (const input of ['{projectRoot}/ffi.json', '{projectRoot}/src/ffi.d.ts', '{projectRoot}/native/lock.c']) {
          expect(targets[name]?.inputs).toContain(input);
        }
      }
      // A package that declares no FFI passes no option and no extra input.
      await workspace.write('packages/tool/package.json', JSON.stringify({ ...manifest, scriptc: {} }));
      const plain = await inferProjectTargets(workspace, 'packages/tool/package.json');
      for (const name of names) {
        expect(plain[name]?.options).not.toHaveProperty('ffi');
        expect(plain[name]?.inputs).not.toContain('{projectRoot}/ffi.json');
      }
      const refusal = async (scriptc: unknown): Promise<string | undefined> => {
        await workspace.write('packages/tool/package.json', JSON.stringify({ ...manifest, scriptc }));
        const failure = await inferProjectTargets(workspace, 'packages/tool/package.json').then(
          () => undefined,
          (error: unknown) => error,
        );
        if (!(failure instanceof AggregateCreateNodesError)) {
          throw new Error(`expected AggregateCreateNodesError, got ${String(failure)}`);
        }
        return failure.errors[0]?.[1]?.message;
      };
      expect(await refusal({ ffi: { ...ffi, manifest: 7 } })).toMatch(/scriptc\.ffi needs a manifest path/);
      expect(await refusal({ ffi: { ...ffi, declarations: { 'src/ffi.d.ts': 7 } } })).toMatch(
        /scriptc\.ffi needs declarations mapping each source file to its staged path \(src\/ffi\.d\.ts is not\)/,
      );
      expect(await refusal({ ffi: { ...ffi, sources: 'native/lock.c' } })).toMatch(
        /scriptc\.ffi needs sources, a list of C files/,
      );
      expect(await refusal({ ffi: { ...ffi, sources: ['../outside.c'] } })).toMatch(
        /scriptc\.ffi names "\.\.\/outside\.c", which is not a path beneath the project/,
      );
      expect(await refusal({ ffi: { ...ffi, declarations: { 'src/ffi.d.ts': '/tmp/ffi.d.ts' } } })).toMatch(
        /scriptc\.ffi names "\/tmp\/ffi\.d\.ts", which is not a path beneath the emitted JavaScript's root/,
      );
      expect(await refusal({ ffi: null })).toMatch(/scriptc\.ffi must be an object/);
    } finally {
      await workspace.cleanup();
    }
  });
  it('hashes the manifests without their versions for checks, raw for artifacts', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/example/package.json', '{"name":"example"}\n');
      await workspace.write('packages/example/tsconfig.lib.json', '{}\n');
      await workspace.write('packages/example/tsconfig.test.json', '{}\n');

      const project = await inferProjectWithNxJson(workspace, 'packages/example/package.json', {
        namedInputs: { versionlessProduction: ['production'] },
      });
      const targets = project?.targets ?? {};
      const checkToolchain = [
        '{workspaceRoot}/patches/**/*',
        '!{workspaceRoot}/patches/**/*.md',
        '{workspaceRoot}/tsconfig.base.json',
        // Hashed by Nx itself: a `json` input costs no process, and neither
        // does the crate digest that replaces the manifests below.
        // The root manifest's install pins, scripts, smoo and nx sections are read by no check: an
        // edit to a script or a developer link must not re-key every lint and typecheck.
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
        { externalDependencies: ['bun-lock:packages/example'] },
      ];

      // No crate manifest in this project, so no crate digest is declared at
      // all — nothing is hashed that nothing reads.
      expect(project?.namedInputs).toEqual({
        // Every package.json project names its own lock scope for workspace-wide inputs.
        bunLockScope: [{ externalDependencies: ['bun-lock:packages/example'] }],
        versionlessProduction: [
          'production',
          '!{projectRoot}/package.json',
          { json: '{projectRoot}/package.json', excludeFields: ['version'] },
        ],
        versionlessDefault: [
          'default',
          '!{projectRoot}/package.json',
          { json: '{projectRoot}/package.json', excludeFields: ['version'] },
        ],
      });
      expect(targets.typecheck).toEqual({ executor: 'nx:noop', inputs: [], dependsOn: ['tsc-js'] });
      expect(targets['typecheck-tests']?.inputs).toEqual([
        'versionlessDefault',
        { input: 'versionlessProduction', dependencies: true },
        ...checkToolchain,
        { env: 'SMOO_TYPECHECK_TSC' },
        '{projectRoot}/tsconfig.test.json',
      ]);
      expect(targets.lint?.inputs).toEqual([
        'versionlessDefault',
        { input: 'versionlessProduction', dependencies: true },
        ...checkToolchain,
        ...['tidy.json', 'tidy.jsonc', 'tidy.toml'].flatMap((name) => [
          `{workspaceRoot}/${name}`,
          `{projectRoot}/${name}`,
        ]),
      ]);

      // The guard this whole treatment lives or dies on. A declaration emit is
      // a shipped artifact, and a crate compiled beside it embeds its version
      // through `env!("CARGO_PKG_VERSION")`, so an artifact target that stopped
      // hashing the raw manifests could hit a pre-bump entry and publish a
      // binary reporting the previous version.
      expect(targets['tsc-js']?.inputs).toEqual([
        'production',
        '^production',
        '{workspaceRoot}/package.json',
        { externalDependencies: ['bun-lock:packages/example'] },
        '{workspaceRoot}/patches/**/*',
        '!{workspaceRoot}/patches/**/*.md',
        '{workspaceRoot}/tsconfig.base.json',
        { env: 'SMOO_TYPECHECK_TSC' },
        '{projectRoot}/tsconfig.lib.json',
      ]);
    } finally {
      await workspace.cleanup();
    }
  });

  it('excludes root install pins from checks, but retains fields their resolvers read', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('package.json', '{"name":"root"}\n');
      await workspace.write('tsconfig.lib.json', '{}\n');
      await workspace.write('tsconfig.test.json', '{}\n');
      await workspace.write('packages/example/package.json', '{"name":"example"}\n');
      await workspace.write('packages/example/tsconfig.lib.json', '{}\n');
      await workspace.write('packages/example/tsconfig.test.json', '{}\n');
      // Nx owns JSON field hashing. Exercise the inferred closure, not a second implementation of its hasher.
      const installOnly = [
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
      ];
      const readByChecks = ['type', 'imports', 'exports', 'workspaces', 'workspaces.packages', 'packageManager'];
      for (const path of ['package.json', 'packages/example/package.json']) {
        const project = await inferProjectWithNxJson(workspace, path, {});
        for (const name of ['lint', 'typecheck-tests']) {
          const inputs = project?.targets?.[name]?.inputs ?? [];
          expect(inputs).not.toContain('{workspaceRoot}/package.json');
          const manifest = inputs.find(
            (input) => typeof input === 'object' && 'json' in input && input.json === '{workspaceRoot}/package.json',
          );
          if (manifest === undefined || typeof manifest !== 'object' || !('excludeFields' in manifest)) {
            throw new Error(`${path}:${name} has no field-scoped root manifest input`);
          }
          for (const field of installOnly) expect(manifest.excludeFields, `${path}:${name}:${field}`).toContain(field);
          for (const field of readByChecks)
            expect(manifest.excludeFields, `${path}:${name}:${field}`).not.toContain(field);
        }
        // The root's own default/production would otherwise reintroduce the same pin through its project manifest.
        if (path === 'package.json') {
          for (const name of ['versionlessDefault', 'versionlessProduction']) {
            const manifests = (project?.namedInputs?.[name] ?? []).filter(
              (input) => typeof input === 'object' && 'json' in input,
            );
            expect(manifests).toHaveLength(1);
            const manifest = manifests[0];
            if (manifest === undefined || !('excludeFields' in manifest)) {
              throw new Error(`${name} has no field-scoped root manifest input`);
            }
            for (const field of installOnly) expect(manifest.excludeFields, `${name}:${field}`).toContain(field);
            for (const field of readByChecks) expect(manifest.excludeFields, `${name}:${field}`).not.toContain(field);
          }
        }
      }
    } finally {
      await workspace.cleanup();
    }
  });
  it('keeps the lockfiles out of the root versionless inputs, and names none in a member', async () => {
    const workspace = await createWorkspace();
    try {
      // The root's {projectRoot} is the whole workspace, so its versionless
      // inputs would reach the lockfiles the lock-scope nodes already key on.
      // A member's {projectRoot} holds no lockfile, so it names none.
      await workspace.write('package.json', '{"name":"root","nx":{"targets":{"tsc-js":{"executor":"nx:noop"}}}}\n');
      await workspace.write('tsconfig.lib.json', '{}\n');
      await workspace.write('packages/example/package.json', '{"name":"example"}\n');
      await workspace.write('packages/example/tsconfig.lib.json', '{}\n');

      const root = await inferProjectWithNxJson(workspace, 'package.json', {});
      const member = await inferProjectWithNxJson(workspace, 'packages/example/package.json', {});
      const lockfiles = ['!{projectRoot}/bun.lock', '!{projectRoot}/bun.lockb', '!{projectRoot}/Cargo.lock'];
      expect(root?.targets?.typecheck?.inputs).toContain('versionlessProduction');
      for (const name of ['versionlessProduction', 'versionlessDefault']) {
        expect(root?.namedInputs?.[name]?.slice(-lockfiles.length)).toEqual(lockfiles);
        const memberInputs = member?.namedInputs?.[name];
        expect(memberInputs).toBeDefined();
        for (const lockfile of lockfiles) {
          expect(memberInputs).not.toContain(lockfile);
        }
      }
    } finally {
      await workspace.cleanup();
    }
  });

  it('hashes crate manifests into a digest, only where crates exist', async () => {
    const workspace = await createWorkspace();
    try {
      const manifest = (version: string) =>
        `[package]\nname = "rust-example"\nversion = "${version}"\n\n[dependencies]\nserde = { version = "1.0.200" }\n`;
      await workspace.write('packages/rust/package.json', '{"name":"rust-example"}\n');
      await workspace.write('packages/rust/tsconfig.lib.json', '{}\n');
      await workspace.write('packages/rust/Cargo.toml', manifest('0.1.0'));
      const production = async () =>
        (await inferProjectWithNxJson(workspace, 'packages/rust/package.json', {}))?.namedInputs?.versionlessProduction;

      const baseline = await production();

      // TOML has no `json` input, so this is the one manifest kind the plugin
      // hashes itself. There is no command behind it: the value IS the input,
      // and Nx hashes it through the project configuration.
      expect(baseline).toEqual([
        'production',
        '!{projectRoot}/package.json',
        { json: '{projectRoot}/package.json', excludeFields: ['version'] },
        '!{projectRoot}/**/Cargo.toml',
        expect.stringMatching(/^\{projectRoot\}\/\.versionless-crate-manifests\/[0-9a-f]{64}$/),
      ]);

      // What the digest exists for: the release moves the crate's own version
      // and nothing else, so the input a check hashes must not move with it.
      await workspace.write('packages/rust/Cargo.toml', manifest('9.9.9'));
      expect(await production()).toEqual(baseline);

      // And a dependency really changing must still reach the hash, or the
      // exclusion above would be hiding it.
      await workspace.write('packages/rust/Cargo.toml', manifest('0.1.0').replace('1.0.200', '1.0.201'));
      expect(await production()).not.toEqual(baseline);
    } finally {
      await workspace.cleanup();
    }
  });

  it('keeps the dependency half raw until the workspace defines the named input', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'packages/example/package.json',
        '{"name":"example","nx":{"targets":{"tsc-js":{"executor":"nx:noop"}}}}\n',
      );
      await workspace.write('packages/example/tsconfig.lib.json', '{}\n');

      // `{ input, dependencies: true }` resolves the name in each dependency's
      // own context and Nx throws when one has no definition for it. A
      // project.json project this plugin never inferred has none, so the
      // transitive half waits for the workspace-wide definition that covers it.
      const targets = (await inferProjectWithNxJson(workspace, 'packages/example/package.json', {}))?.targets ?? {};

      expect(targets.typecheck?.inputs).toEqual([
        'versionlessProduction',
        '^production',
        '{workspaceRoot}/patches/**/*',
        '!{workspaceRoot}/patches/**/*.md',
        '{workspaceRoot}/tsconfig.base.json',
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
        { externalDependencies: ['bun-lock:packages/example'] },
        { env: 'SMOO_TYPECHECK_TSC' },
        '{projectRoot}/tsconfig.lib.json',
      ]);
    } finally {
      await workspace.cleanup();
    }
  });

  it('hashes every tsconfig the extends chain reaches, not just the one the command names', async () => {
    const workspace = await createWorkspace();
    try {
      // The shape that made this a silent cache hit: the options a check
      // resolves live one file ABOVE the config its command names.
      await workspace.write('tsconfig.base.json', '{"compilerOptions":{"strict":true}}\n');
      await workspace.write(
        'packages/tsconfig.base.json',
        '{"extends":"../tsconfig.base.json","compilerOptions":{"noUnusedLocals":true}}\n',
      );
      await workspace.write('packages/example/package.json', '{"name":"example"}\n');
      await workspace.write('packages/example/tsconfig.lib.json', '{"extends":"../tsconfig.base.json"}\n');
      // A deeper chain reached from the other config, named without the
      // extension TypeScript lets a specifier omit.
      await workspace.write('packages/example/tsconfig.strict.json', '{"extends":"../tsconfig.base"}\n');
      await workspace.write('packages/example/tsconfig.test.json', '{"extends":"./tsconfig.strict.json"}\n');

      const targets = await inferProjectTargets(workspace, 'packages/example/package.json');

      // Each compile target hashes only the extends chain of the tsconfig it actually loads;
      // lint hashes the union of both.
      const libConfigChain = ['{workspaceRoot}/tsconfig.base.json', '{workspaceRoot}/packages/tsconfig.base.json'];
      const testConfigChain = [
        '{workspaceRoot}/tsconfig.base.json',
        '{workspaceRoot}/packages/example/tsconfig.strict.json',
        '{workspaceRoot}/packages/tsconfig.base.json',
      ];
      const checkToolchain = [
        '{workspaceRoot}/patches/**/*',
        '!{workspaceRoot}/patches/**/*.md',
        ...testConfigChain,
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
        { externalDependencies: ['bun-lock:packages/example'] },
      ];
      expect(targets.typecheck).toEqual({ executor: 'nx:noop', inputs: [], dependsOn: ['tsc-js'] });
      expect(targets['typecheck-tests']?.inputs).toEqual([
        'versionlessDefault',
        '^production',
        ...checkToolchain,
        { env: 'SMOO_TYPECHECK_TSC' },
        '{projectRoot}/tsconfig.test.json',
      ]);
      // tsc-js narrows its extends inputs to tsconfig.lib.json alone (excluding tsconfig.strict.json).
      expect(targets['tsc-js']?.inputs).toEqual([
        'production',
        '^production',
        '{workspaceRoot}/package.json',
        { externalDependencies: ['bun-lock:packages/example'] },
        '{workspaceRoot}/patches/**/*',
        '!{workspaceRoot}/patches/**/*.md',
        ...libConfigChain,
        { env: 'SMOO_TYPECHECK_TSC' },
        '{projectRoot}/tsconfig.lib.json',
      ]);
      expect(targets['tsc-js']?.inputs).not.toContain('{workspaceRoot}/packages/example/tsconfig.strict.json');
      // Typed lint runs over both library and test programs, so its verdict moves with the union.
      expect(targets.lint?.inputs).toEqual(expect.arrayContaining(testConfigChain));
    } finally {
      await workspace.cleanup();
    }
  });

  it('refuses a project whose tsconfig extends a file that is not there', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/example/package.json', '{"name":"example"}\n');
      await workspace.write('packages/example/tsconfig.lib.json', '{"extends":"../tsconfig.base.json"}\n');

      // Fail-closed, and the only safe direction: an ancestor left out of the
      // hash is a cached verdict nobody can invalidate. Nx wraps a createNodes
      // throw, so the reason lives in the nested error.
      const failure = await inferProjectTargets(workspace, 'packages/example/package.json').then(
        () => undefined,
        (error: unknown) => error,
      );
      if (!(failure instanceof AggregateCreateNodesError)) {
        throw new Error(`expected AggregateCreateNodesError, got ${String(failure)}`);
      }
      expect(failure.errors[0]?.[1]?.message).toMatch(/"extends": "\.\.\/tsconfig\.base\.json" names no file/);
    } finally {
      await workspace.cleanup();
    }
  });

  it('walks an extends cycle once, and leaves an installed config to the lockfile wherever it is stored', async () => {
    const workspace = await createWorkspace();
    // WHERE an installed config's bytes sit is the installer's business: bun
    // keeps them in a global store and points node_modules at it, so this one
    // is outside the workspace entirely.
    const store = await mkdtemp(join(tmpdir(), 'smoothbricks-nx-plugin-store-'));
    try {
      await workspace.write('tsconfig.base.json', '{"compilerOptions":{"strict":true}}\n');
      await workspace.write(
        'packages/example/package.json',
        '{"name":"example","nx":{"targets":{"tsc-js":{"executor":"nx:noop"}}}}\n',
      );
      // TypeScript rejects a cycle; this walk must terminate on one anyway,
      // with both files hashed.
      await workspace.write('packages/example/tsconfig.lib.json', '{"extends":"./tsconfig.cycle.json"}\n');
      await workspace.write('packages/example/tsconfig.cycle.json', '{"extends":"./tsconfig.lib.json"}\n');
      // Which bytes are in that store is pinned by the lockfile and the root
      // manifest, both already inputs; naming the path would hash nothing.
      await writeFile(join(store, 'package.json'), '{"name":"@fixture/tsconfig"}\n');
      await writeFile(join(store, 'tsconfig.json'), '{"compilerOptions":{"noUnusedLocals":true}}\n');
      await mkdir(join(workspace.context.workspaceRoot, 'node_modules/@fixture'), { recursive: true });
      await symlink(store, join(workspace.context.workspaceRoot, 'node_modules/@fixture/tsconfig'), 'dir');
      await workspace.write('packages/example/tsconfig.test.json', '{"extends":"@fixture/tsconfig/tsconfig.json"}\n');

      const { result: targets, stderr } = await withCapturedStderr(() =>
        inferProjectTargets(workspace, 'packages/example/package.json'),
      );
      const inputs = targets.typecheck?.inputs ?? [];

      expect(inputs).toEqual([
        'versionlessProduction',
        '^production',
        '{workspaceRoot}/patches/**/*',
        '!{workspaceRoot}/patches/**/*.md',
        '{workspaceRoot}/tsconfig.base.json',
        '{workspaceRoot}/packages/example/tsconfig.cycle.json',
        '{workspaceRoot}/packages/example/tsconfig.lib.json',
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
        { externalDependencies: ['bun-lock:packages/example'] },
        { env: 'SMOO_TYPECHECK_TSC' },
        '{projectRoot}/tsconfig.lib.json',
      ]);
      expect(JSON.stringify(inputs)).not.toContain('node_modules');
      // And silently, because nothing was lost. The noisy version of this fires
      // on every graph build in a workspace that installs one Expo package.
      expect(stderr).toBe('');
    } finally {
      await rm(store, { recursive: true, force: true });
      await workspace.cleanup();
    }
  });

  it("hashes a workspace member's config reached through its package name", async () => {
    const workspace = await createWorkspace();
    try {
      const root = workspace.context.workspaceRoot;
      await workspace.write('tsconfig.base.json', '{"compilerOptions":{"strict":true}}\n');
      // The other half of that judgement: a package name can resolve to
      // workspace SOURCE, which no lockfile pins. Dropping it would be the
      // original bug wearing a package name.
      await workspace.write('packages/tsconfig/package.json', '{"name":"@fixture/tsconfig"}\n');
      await workspace.write(
        'packages/tsconfig/base.json',
        '{"extends":"../../tsconfig.base.json","compilerOptions":{"noUnusedLocals":true}}\n',
      );
      await mkdir(join(root, 'node_modules/@fixture'), { recursive: true });
      await symlink(join(root, 'packages/tsconfig'), join(root, 'node_modules/@fixture/tsconfig'), 'dir');
      await workspace.write(
        'packages/example/package.json',
        '{"name":"example","nx":{"targets":{"tsc-js":{"executor":"nx:noop"}}}}\n',
      );
      await workspace.write('packages/example/tsconfig.lib.json', '{"extends":"@fixture/tsconfig/base.json"}\n');

      const { result: targets, stderr } = await withCapturedStderr(() =>
        inferProjectTargets(workspace, 'packages/example/package.json'),
      );

      expect(targets.typecheck?.inputs).toEqual([
        'versionlessProduction',
        '^production',
        '{workspaceRoot}/patches/**/*',
        '!{workspaceRoot}/patches/**/*.md',
        '{workspaceRoot}/tsconfig.base.json',
        '{workspaceRoot}/packages/tsconfig/base.json',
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
        { externalDependencies: ['bun-lock:packages/example'] },
        { env: 'SMOO_TYPECHECK_TSC' },
        '{projectRoot}/tsconfig.lib.json',
      ]);
      expect(stderr).toBe('');
    } finally {
      await workspace.cleanup();
    }
  });

  it('says so when an extends chain leaves the workspace, where nothing can hash it', async () => {
    const workspace = await createWorkspace();
    const outside = await mkdtemp(join(tmpdir(), 'smoothbricks-nx-plugin-outside-'));
    try {
      await writeFile(join(outside, 'tsconfig.base.json'), '{"compilerOptions":{"noUnusedLocals":true}}\n');
      await workspace.write(
        'packages/example/package.json',
        '{"name":"example","nx":{"targets":{"tsc-js":{"executor":"nx:noop"}}}}\n',
      );
      await workspace.write(
        'packages/example/tsconfig.lib.json',
        `${JSON.stringify({ extends: join(outside, 'tsconfig.base.json') })}\n`,
      );

      const { result: targets, stderr } = await withCapturedStderr(() =>
        inferProjectTargets(workspace, 'packages/example/package.json'),
      );

      // Nx hashes workspace files only, and no lockfile pins this one either,
      // so the verdict really can go stale. A silent drop here is the bug this
      // walk exists to close, so it is said out loud instead.
      expect(stderr).toContain(join(outside, 'tsconfig.base.json'));
      expect(stderr).toContain('outside the workspace');
      expect(targets.typecheck?.inputs).toEqual([
        'versionlessProduction',
        '^production',
        '{workspaceRoot}/patches/**/*',
        '!{workspaceRoot}/patches/**/*.md',
        '{workspaceRoot}/tsconfig.base.json',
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
        { externalDependencies: ['bun-lock:packages/example'] },
        { env: 'SMOO_TYPECHECK_TSC' },
        '{projectRoot}/tsconfig.lib.json',
      ]);
    } finally {
      await rm(outside, { recursive: true, force: true });
      await workspace.cleanup();
    }
  });

  it('rebuilds current library declarations before test typechecking after clean', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/example/package.json', '{"name":"example"}\n');
      await workspace.write('packages/example/tsconfig.lib.json', '{}\n');
      await workspace.write('packages/example/tsconfig.test.json', '{}\n');

      const targets = await inferProjectTargets(workspace, 'packages/example/package.json');

      expect(targets['typecheck-tests']?.dependsOn).toEqual(['^*-js', 'tsc-js', 'typecheck']);
    } finally {
      await workspace.cleanup();
    }
  });

  it('infers vitest watch targets from explicit test commands', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'packages/example/package.json',
        '{"name":"example","scripts":{"test":"vitest run --coverage"}}\n',
      );
      await workspace.write('packages/example/tsconfig.test.json', '{}\n');

      const targets = await inferProjectTargets(workspace, 'packages/example/package.json');

      expect(targets['test-watch']?.continuous).toBe(true);
      expect(targets['test-watch']?.options).toMatchObject({
        command: 'vitest --coverage',
        cwd: 'packages/example',
      });
    } finally {
      await workspace.cleanup();
    }
  });

  it('makes lint check that the timing manifest names every file a timings-sharded Bun suite runs', async () => {
    const workspace = await createWorkspace();
    try {
      const shard = (n: number) => ({
        executor: '@smoothbricks/nx-plugin:bounded-exec',
        options: { command: `bun test --timings=test-timings.json --shard=${n}/2`, cwd: '{projectRoot}' },
      });
      await workspace.write(
        'packages/sharded/package.json',
        JSON.stringify({ name: 'sharded', nx: { targets: { 'test-a': shard(1), 'test-b': shard(2) } } }),
      );
      await workspace.write(
        'packages/counted/package.json',
        JSON.stringify({
          name: 'counted',
          nx: { targets: { 'test-a': { options: { command: 'bun test --shard=1/1', cwd: '{projectRoot}' } } } },
        }),
      );

      const sharded = await inferProjectTargets(workspace, 'packages/sharded/package.json');
      const counted = await inferProjectTargets(workspace, 'packages/counted/package.json');

      expect(sharded['shard-timings']).toEqual({
        executor: '@smoothbricks/nx-plugin:shard-timings',
        cache: true,
        // The manifest and bunfig it reads, and the names Bun's discovery would find, gitignored files included.
        inputs: [
          '{workspaceRoot}/packages/sharded/test-timings.json',
          '{workspaceRoot}/packages/sharded/bunfig.toml',
          bunTestFileNamesInput('packages/sharded'),
          { externalDependencies: [] },
        ],
        outputs: [],
        options: { cwd: 'packages/sharded', args: ['--timings=test-timings.json'] },
      });
      expect(sharded.lint?.dependsOn).toEqual(['shard-timings']);
      expect(counted['shard-timings']).toBeUndefined();
      expect(counted.lint).toBeUndefined();
    } finally {
      await workspace.cleanup();
    }
  });

  it('infers aggregate build for package-local output targets without owning them', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'packages/tsdown/package.json',
        JSON.stringify({ name: 'tsdown', nx: { targets: { 'tsdown-js': { executor: 'nx:run-commands' } } } }),
      );

      const targets = await inferProjectTargets(workspace, 'packages/tsdown/package.json');

      expect(targets['tsc-js']).toBeUndefined();
      expect(targets['tsdown-js']).toBeUndefined();
      expect(targets.build?.executor).toBe('nx:noop');
      expect(targets.build?.dependsOn).toEqual(['^build', 'tsdown-js']);
    } finally {
      await workspace.cleanup();
    }
  });

  it('keeps a test runner out of the aggregate build however its name ends', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'packages/suites/package.json',
        JSON.stringify({
          name: 'suites',
          nx: {
            targets: {
              // A runner reading as "tool=test, output=bun". Suffix alone would
              // sweep it into `build`, which is a serialized test suite behind
              // every consumer's build.
              'test-bun': { executor: 'nx:run-commands' },
              'test-watch': { executor: 'nx:run-commands' },
              // A real emitter in the same family, to prove the exclusion is
              // the test-runner class and not the family itself.
              'bundle-bun': { executor: 'nx:run-commands' },
              // A suite named for what it tests is test work as well, and states its own producers: inference gives it no
              // `test` prerequisites, which only the `test-<variant>` runners take.
              'launcher-test': { executor: 'nx:run-commands' },
            },
          },
        }),
      );

      const targets = await inferProjectTargets(workspace, 'packages/suites/package.json');

      expect(targets.build?.dependsOn).toEqual(['^build', 'bundle-bun']);
      expect(targets['launcher-test']).toBeUndefined();
      // The variants take `test`'s prerequisites, and inference states that they are test work, whatever their suffix.
      expect(targets['test-bun']).toEqual({ dependsOn: ['^build', 'build'], metadata: { smooTaskKind: 'test' } });
      expect(targets['test-watch']).toEqual({ dependsOn: ['^build', 'build'], metadata: { smooTaskKind: 'test' } });
      expectBuildNamesNoTestWork(targets);
    } finally {
      await workspace.cleanup();
    }
  });

  it('keeps platform-only output families out of the ordinary aggregate build', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'packages/platform/package.json',
        JSON.stringify({
          name: 'platform',
          nx: {
            targets: {
              'bundle-ios': { executor: 'nx:run-commands' },
              'bundle-macos': { executor: 'nx:run-commands' },
              'bundle-linux': { executor: 'nx:run-commands' },
            },
          },
        }),
      );

      const targets = await inferProjectTargets(workspace, 'packages/platform/package.json');

      expect(targets.build).toBeUndefined();
      expect(targets['bundle-ios']?.metadata).toMatchObject({ platform: 'darwin-any' });
      expect(targets['bundle-macos']?.metadata).toMatchObject({ platform: 'darwin-any' });
      expect(targets['bundle-linux']?.metadata).toMatchObject({ platform: 'linux-any' });
      // A platform suffix is not an output family, so `bundle-ios`/`-macos`/`-linux`
      // give this project nothing for `build` to aggregate.
    } finally {
      await workspace.cleanup();
    }
  });

  it('orders Darwin idle runs and Cargo leaves after the manifest-owned procinfo addon producer, keys none of their bytes, adds no JavaScript compile edge, and never loads the addon', async () => {
    const workspace = await createWorkspace();
    const bounded: TargetConfiguration = {
      executor: '@smoothbricks/nx-plugin:bounded-exec',
      cache: true,
      dependsOn: ['...', 'prepare'],
      inputs: ['...', '{projectRoot}/checks.ts'],
      options: { command: 'bun test --timeout=0', idleTimeoutMs: 180000 },
    };
    const pluginTargets: Record<string, TargetConfiguration> = { check: bounded };
    const ownerTargets: Record<string, TargetConfiguration> = {
      lint: bounded,
      // A wall-bound run reads neither Node's idle clock nor mbx's activity report.
      'wall-check': { ...bounded, options: { command: 'check-wall', timeoutMs: 120_000 }, dependsOn: ['...'] },
      // procinfo's build is JavaScript only: no native producer sits in it.
      build: { dependsOn: ['^build', 'tsc-js'] },
      'release-check': { executor: '@smoothbricks/nx-plugin:bounded-exec', cache: false },
      // A Cargo leaf also loads procinfo's process lineage while it waits for admission.
      'cargo-check': { ...bounded, options: { command: 'cargo test -p procinfo-napi', idleTimeoutMs: 180000 } },
      // The package's loader reads napi-debug's addon under NAPI_DEBUG_ADDON=1.
      'host-napi-test': {
        ...bounded,
        options: { command: 'bun test host.napi.test.ts', env: { NAPI_DEBUG_ADDON: '1' }, idleTimeoutMs: 180000 },
      },
    };
    const projects = [
      { file: 'package.json', name: 'workspace', targets: {}, manifest: { name: 'workspace' } },
      {
        file: 'tools/nx-plugin/package.json',
        name: 'graph-plugin',
        targets: pluginTargets,
        manifest: { name: '@smoothbricks/nx-plugin', nx: { name: 'graph-plugin', targets: pluginTargets } },
      },
      {
        file: 'tools/procinfo/package.json',
        name: 'procinfo-owner',
        targets: ownerTargets,
        manifest: {
          name: '@smoothbricks/procinfo',
          nx: { name: 'procinfo-owner', targets: ownerTargets },
          napi: { binaryName: 'procinfo', targets: ['aarch64-apple-darwin'] },
          exports: { '.': { types: './dist/ts/index.d.ts', default: './dist/ts/index.js' } },
        },
      },
      {
        file: 'services/worker/package.json',
        name: 'worker',
        targets: { check: bounded },
        manifest: { name: '@fixture/worker', nx: { name: 'worker', targets: { check: bounded } } },
      },
    ];
    try {
      const root = workspace.context.workspaceRoot;
      for (const project of projects) await workspace.write(project.file, JSON.stringify(project.manifest));
      await workspace.write(
        'tools/procinfo/src/index.ts',
        'throw new Error("graph inference loaded the addon entry");\n',
      );
      for (const dir of ['tools/nx-plugin', 'tools/procinfo']) {
        await workspace.write(`${dir}/tsconfig.lib.json`, '{"compilerOptions":{"rootDir":"src","outDir":"dist/ts"}}\n');
      }
      await workspace.write('tools/nx-plugin/tsconfig.test.json', '{}\n');
      await workspace.write(
        'Cargo.toml',
        '[workspace]\nmembers = ["tools/procinfo/crates/*", "services/worker/crates/*"]\n',
      );
      await workspace.write(
        'tools/procinfo/crates/procinfo-napi/Cargo.toml',
        '[package]\nname = "procinfo-napi"\n\n[lib]\ncrate-type = ["cdylib"]\n',
      );
      await workspace.write(
        'services/worker/crates/worker-core/Cargo.toml',
        '[package]\nname = "worker-core"\n\n[package.metadata.smoothbricks.test]\nshards = 2\n',
      );
      await workspace.write(
        '.config/nextest.toml',
        [
          '[test-groups.exclusive]',
          'max-threads = 1',
          '',
          ...serialOverride('package(worker-core) and test(/exclusive/)', 'exclusive'),
        ].join('\n'),
      );
      await mkdir(join(root, 'node_modules/@smoothbricks'), { recursive: true });
      await symlink(join(root, 'tools/nx-plugin'), join(root, 'node_modules/@smoothbricks/nx-plugin'), 'dir');
      const files = projects.map((project) => project.file);
      const tools = await resolveNativeTools(
        root,
        [...files, 'tools/procinfo/package.json'],
        'darwin-arm64',
        'scriptc-arm64-macos',
      );
      expect([...tools.projects]).toEqual([['procinfo', 'procinfo-owner']]);
      const addon = nativeToolDependsOn(tools, 'procinfo')[0];
      expect(addon).toEqual({ projects: ['procinfo-owner'], target: 'napi-native' });
      await prepareCargoFixture(root);
      resetWorkspaceContext();
      const [, infer] = createNodesV2ForPlatform('darwin', 'arm64');
      const results = await inferFixture(infer, files, undefined, workspace.context);
      const nodes: Record<string, ProjectGraphProjectNode> = {};
      for (const project of projects) {
        const inferred =
          results.find(([file]) => file === project.file)?.[1].projects?.[dirname(project.file)]?.targets ?? {};
        const declared: Record<string, TargetConfiguration> = project.targets;
        const targets = Object.fromEntries(
          [...new Set([...Object.keys(inferred), ...Object.keys(declared)])].map((name) => [
            name,
            mergeTargetConfigurations(declared[name] ?? {}, inferred[name] ?? {}),
          ]),
        );
        nodes[project.name] = { name: project.name, type: 'lib', data: { root: dirname(project.file), targets } };
      }
      // The plugin's `@smoothbricks/procinfo` dependency is an ordinary package edge: nothing excludes it from caret builds.
      const graph: ProjectGraph = {
        nodes,
        dependencies: {
          workspace: [],
          'graph-plugin': [{ source: 'graph-plugin', target: 'procinfo-owner', type: 'static' }],
          'procinfo-owner': [],
          worker: [],
        },
      };
      const expectedRunners = ['cargo-test-worker-core-shard1', 'cargo-test-worker-core-shard2'];
      for (const name of expectedRunners)
        expect(nodes.worker?.data.targets?.[name]?.executor).toBe('@smoothbricks/nx-plugin:bounded-exec');
      expect(nodes.workspace?.data.targets?.['cargo-test-group-exclusive']?.executor).toBe(
        '@smoothbricks/nx-plugin:bounded-exec',
      );
      const cargoLeaves = new Set(['procinfo-owner:cargo-check', 'workspace:mutation']);
      for (const node of Object.values(nodes)) {
        for (const [name, target] of Object.entries(node.data.targets ?? {})) {
          if (target.executor !== '@smoothbricks/nx-plugin:bounded-exec' || name === 'release-check') continue;
          const id = `${node.name}:${name}`;
          const tasks = createTaskGraph(graph, {}, [node.name], [name], undefined, {});
          expect(findCycles(tasks)).toBeNull();
          const direct = (tasks.dependencies[id] ?? []).map((edge) => edge.id);
          const readsAddon =
            cargoLeaves.has(id) ||
            target.options?.nativeTest !== undefined ||
            typeof target.options?.idleTimeoutMs === 'number';
          expect(direct.includes('procinfo-owner:napi-native'), id).toBe(readsAddon);
          expect(
            direct.filter((dependency) => dependency.includes('lineage')),
            id,
          ).toEqual([]);
          expect(
            target.dependsOn?.filter((dependency) => JSON.stringify(dependency) === JSON.stringify(addon)) ?? [],
            id,
          ).toHaveLength(readsAddon ? 1 : 0);
          expect(target.inputs ?? [], id).not.toContainEqual({
            dependentTasksOutputFiles: '**/*.node',
            transitive: true,
          });
          expect(JSON.stringify(target.dependsOn ?? []), id).not.toMatch(/lineage/);
          expect(JSON.stringify(target.inputs ?? []), id).not.toMatch(/lineage/);
          expect(target.inputs ?? [], id).not.toContain('{workspaceRoot}/**/*.rs');
        }
      }
      // A wall-bound target takes no observer edge: the addon build never sits in front of it. Its one precondition is
      // the plugin build its executor runs from.
      const wallCheck = createTaskGraph(graph, {}, ['procinfo-owner'], ['wall-check'], undefined, {});
      expect(findCycles(wallCheck)).toBeNull();
      expect(Object.keys(wallCheck.tasks)).not.toContain('procinfo-owner:napi-native');
      expect(wallCheck.dependencies['procinfo-owner:wall-check']?.map((edge) => edge.id)).toEqual([
        'graph-plugin:build',
      ]);
      const hostNapi = nodes['procinfo-owner']?.data.targets?.['host-napi-test'];
      expect(hostNapi?.dependsOn).toContain('napi-debug');
      expect(hostNapi?.inputs).toContainEqual({ dependentTasksOutputFiles: '**/*.node', transitive: false });
      expect(hostNapi?.inputs).toContain('{projectRoot}/checks.ts');
      const hostNapiTasks = createTaskGraph(graph, {}, ['procinfo-owner'], ['host-napi-test'], undefined, {});
      expect(hostNapiTasks.dependencies['procinfo-owner:host-napi-test']?.map((edge) => edge.id)).toContain(
        'procinfo-owner:napi-debug',
      );
      const plugin = nodes['graph-plugin']?.data.targets ?? {};
      // The plugin's compile and typecheck reach procinfo's tsc-js through the package edge alone: they take neither
      // the addon nor a producer of their own.
      expect(plugin['tsc-js']?.dependsOn).toContain('^*-js');
      expect(plugin.typecheck?.dependsOn).toEqual(['tsc-js']);
      for (const name of ['tsc-js', 'typecheck', 'typecheck-tests']) {
        expect(plugin[name]?.dependsOn ?? [], name).not.toContainEqual(addon);
        expect(JSON.stringify(plugin[name]?.dependsOn ?? []), name).not.toMatch(/lineage/);
        expect(JSON.stringify(plugin[name]?.inputs ?? []), name).not.toMatch(/lineage/);
      }
      const pluginCompile = createTaskGraph(graph, {}, ['graph-plugin'], ['tsc-js'], undefined, {});
      expect(findCycles(pluginCompile)).toBeNull();
      expect(pluginCompile.dependencies['graph-plugin:tsc-js']?.map((edge) => edge.id)).toContain(
        'procinfo-owner:tsc-js',
      );
      expect(Object.keys(pluginCompile.tasks)).not.toContain('procinfo-owner:napi-native');
      expect(plugin.check?.dependsOn).toContain('prepare');
      expect(plugin.check?.inputs).toContain('{projectRoot}/checks.ts');
      expect(plugin.check?.inputs).not.toContain('default');
      const owner = nodes['procinfo-owner']?.data.targets ?? {};
      expect(owner['napi-native']?.outputs).toEqual([]);
      expect(owner['napi-native']?.dependsOn).toEqual(['napi-arm64-macos']);
      expect(owner['napi-arm64-macos']?.outputs).toEqual(['{projectRoot}/{options.outputDir}/']);
      expect(owner['napi-arm64-macos']?.options?.outputDir).toBe('.cache/native-dev/darwin-arm64');
      expect(owner['tsc-js']?.dependsOn ?? []).not.toContainEqual(addon);
      expect(owner['tsc-js']?.dependsOn ?? []).not.toContain('napi-native');
      expect(owner['release-check']?.dependsOn).toBeUndefined();
      expect(owner.build?.dependsOn).toEqual(['^build', 'tsc-js']);
      const build = createTaskGraph(graph, {}, ['procinfo-owner'], ['build'], undefined, {});
      expect(findCycles(build)).toBeNull();
      expect(Object.keys(build.tasks)).not.toContain('procinfo-owner:napi-native');
      expect(Object.keys(build.tasks)).toContain('procinfo-owner:tsc-js');
    } finally {
      await workspace.cleanup();
    }
  });

  it('orders every Linux bounded run after the procinfo addon producer: the hang snapshot and the peak waiter read the tree through it', async () => {
    const workspace = await createWorkspace();
    const idle: TargetConfiguration = {
      executor: '@smoothbricks/nx-plugin:bounded-exec',
      cache: true,
      options: { command: 'bun test --timeout=0', idleTimeoutMs: 180000 },
    };
    const ownerTargets: Record<string, TargetConfiguration> = {
      check: idle,
      'wall-check': { ...idle, options: { command: 'check-wall', timeoutMs: 120_000 } },
      build: { dependsOn: ['^build', 'tsc-js'] },
    };
    try {
      const root = workspace.context.workspaceRoot;
      const files = ['package.json', 'tools/nx-plugin/package.json', 'tools/procinfo/package.json'];
      await workspace.write('package.json', JSON.stringify({ name: 'workspace' }));
      await workspace.write(
        'tools/nx-plugin/package.json',
        JSON.stringify({ name: '@smoothbricks/nx-plugin', nx: { name: 'graph-plugin' } }),
      );
      await workspace.write(
        'tools/procinfo/package.json',
        JSON.stringify({
          name: '@smoothbricks/procinfo',
          nx: { name: 'procinfo-owner', targets: ownerTargets },
          napi: { binaryName: 'procinfo', targets: ['x86_64-unknown-linux-gnu'] },
          exports: { '.': { types: './dist/ts/index.d.ts', default: './dist/ts/index.js' } },
        }),
      );
      for (const dir of ['tools/nx-plugin', 'tools/procinfo']) {
        await workspace.write(`${dir}/tsconfig.lib.json`, '{"compilerOptions":{"rootDir":"src","outDir":"dist/ts"}}\n');
      }
      await workspace.write('Cargo.toml', '[workspace]\nmembers = ["tools/procinfo/crates/*"]\n');
      await workspace.write(
        'tools/procinfo/crates/procinfo-napi/Cargo.toml',
        '[package]\nname = "procinfo-napi"\n\n[lib]\ncrate-type = ["cdylib"]\n',
      );
      await mkdir(join(root, 'node_modules/@smoothbricks'), { recursive: true });
      await symlink(join(root, 'tools/nx-plugin'), join(root, 'node_modules/@smoothbricks/nx-plugin'), 'dir');
      await prepareCargoFixture(root);
      resetWorkspaceContext();
      const [, infer] = createNodesV2ForPlatform('linux', 'x64');
      const results = await inferFixture(infer, files, undefined, workspace.context);
      const targets = results.find(([file]) => file === 'tools/procinfo/package.json')?.[1].projects?.['tools/procinfo']
        ?.targets;
      const addon = { projects: ['procinfo-owner'], target: 'napi-native' };
      expect(targets?.check?.dependsOn).toContainEqual(addon);
      // A wall-bound leaf has no hang snapshot, but its peak waiter walks its tree through procinfo's childPids.
      expect(targets?.['wall-check']?.dependsOn).toContainEqual(addon);
    } finally {
      await workspace.cleanup();
    }
  });
  it('adds no local procinfo producer for an installed plugin even when the workspace has an unrelated procinfo project', async () => {
    const workspace = await createWorkspace();
    try {
      const root = workspace.context.workspaceRoot;
      await workspace.write(
        'app/package.json',
        JSON.stringify({
          name: 'app',
          nx: {
            targets: {
              check: { executor: '@smoothbricks/nx-plugin:bounded-exec' },
            },
          },
        }),
      );
      await workspace.write(
        'tools/procinfo/package.json',
        '{"name":"@smoothbricks/procinfo","nx":{"name":"unrelated-owner"}}\n',
      );
      await workspace.write(
        'node_modules/.fixture/@smoothbricks/nx-plugin/package.json',
        '{"name":"@smoothbricks/nx-plugin"}\n',
      );
      await workspace.write(
        'node_modules/.fixture/@smoothbricks/procinfo/package.json',
        '{"name":"@smoothbricks/procinfo"}\n',
      );
      await mkdir(join(root, 'node_modules/@smoothbricks'), { recursive: true });
      await symlink(
        join(root, 'node_modules/.fixture/@smoothbricks/nx-plugin'),
        join(root, 'node_modules/@smoothbricks/nx-plugin'),
        'dir',
      );
      const files = ['app/package.json', 'tools/procinfo/package.json'];
      const tools = await resolveNativeTools(root, files, 'darwin-arm64', 'scriptc-arm64-macos');
      expect(tools.projects.size).toBe(0);
      expect(nativeToolDependsOn(tools, 'procinfo')).toEqual([]);
      const [, infer] = createNodesV2ForPlatform('darwin', 'arm64');
      const results = await inferFixture(infer, files, undefined, workspace.context);
      expect(results.find(([file]) => file === 'app/package.json')?.[1].projects?.app?.targets?.check).toBeUndefined();
    } finally {
      await workspace.cleanup();
    }
  });

  it('a failed node pass leaves its own error as the only report, and the next clean pass judges overlaps again', async () => {
    const workspace = await createWorkspace();
    const graph: ProjectGraph = {
      nodes: {
        a: {
          name: 'a',
          type: 'lib',
          data: {
            root: 'packages/a',
            targets: {
              build: {},
              bundle: { outputs: ['{projectRoot}/dist/a.js'] },
            },
          },
        },
      },
      dependencies: {},
    };
    const [, infer] = createNodesV2ForPlatform('darwin', 'arm64');
    const metadataContext = { workspaceRoot: workspace.context.workspaceRoot, nxJsonConfiguration: {} };
    try {
      let failure: unknown;
      try {
        await infer([], { cargoTestGeneratedBy: 42 }, workspace.context);
      } catch (error) {
        failure = error;
      }
      if (!(failure instanceof AggregateCreateNodesError)) {
        throw new Error(`expected AggregateCreateNodesError, got ${String(failure)}`);
      }
      expect(failure.errors[0]?.[1]?.message).toBe('cargoTestGeneratedBy must name an existing project:target');
      expect(createMetadata(graph, undefined, metadataContext)).toEqual({});

      await infer([], undefined, workspace.context);
      expect(() => createMetadata(graph, undefined, metadataContext)).toThrow(OutputOverlapError);
    } finally {
      await workspace.cleanup();
    }
  });

  //#region smoo/nx-plugin!n/executor-build-edge
  it("orders each plugin executor target after the workspace plugin's own build, except the executors that build it", async () => {
    const workspace = await createWorkspace();
    const bounded: TargetConfiguration = {
      executor: '@smoothbricks/nx-plugin:bounded-exec',
      cache: true,
      options: { command: 'true', idleTimeoutMs: 1000 },
    };
    const emit: TargetConfiguration = {
      executor: '@smoothbricks/nx-plugin:typescript-emit',
      cache: true,
      options: { tsConfig: 'tsconfig.lib.json', cwd: '.' },
    };
    // The executor is a file the plugin's own build writes: a checkout whose dist predates it has none to load.
    const zigbuild: TargetConfiguration = {
      executor: '@smoothbricks/nx-plugin:cargo-zigbuild',
      cache: true,
      options: {
        target: 'x86_64-unknown-linux-musl',
        manifestPath: '{projectRoot}/Cargo.toml',
        output: '{projectRoot}/.cache/bin/tool',
      },
    };
    const pluginTargets: Record<string, TargetConfiguration> = {
      'own-check': bounded,
      emit,
      build: { executor: 'nx:noop', dependsOn: ['emit'] },
    };
    const toolTargets: Record<string, TargetConfiguration> = {
      'cli-x64-linux': zigbuild,
      emit,
      report: { executor: '@smoothbricks/nx-plugin:shard-timings', options: {} },
    };
    const projects = [
      { file: 'package.json', name: 'workspace', targets: {}, manifest: { name: 'workspace' } },
      {
        file: 'tools/nx-plugin/package.json',
        name: 'graph-plugin',
        targets: pluginTargets,
        manifest: { name: '@smoothbricks/nx-plugin', nx: { name: 'graph-plugin', targets: pluginTargets } },
      },
      {
        file: 'tools/tool/package.json',
        name: 'tool',
        targets: toolTargets,
        manifest: { name: '@fixture/tool', nx: { name: 'tool', targets: toolTargets } },
      },
      {
        file: 'services/worker/package.json',
        name: 'worker',
        targets: { check: bounded },
        manifest: { name: '@fixture/worker', nx: { name: 'worker', targets: { check: bounded } } },
      },
    ];
    try {
      const root = workspace.context.workspaceRoot;
      for (const project of projects) await workspace.write(project.file, JSON.stringify(project.manifest));
      await mkdir(join(root, 'node_modules/@smoothbricks'), { recursive: true });
      await symlink(join(root, 'tools/nx-plugin'), join(root, 'node_modules/@smoothbricks/nx-plugin'), 'dir');
      resetWorkspaceContext();
      const [, infer] = createNodesV2ForPlatform('darwin', 'arm64');
      const files = projects.map((project) => project.file);
      const results = await inferFixture(infer, files, undefined, workspace.context);
      const nodes: Record<string, ProjectGraphProjectNode> = {};
      for (const project of projects) {
        const inferred =
          results.find(([file]) => file === project.file)?.[1].projects?.[dirname(project.file)]?.targets ?? {};
        const declared: Record<string, TargetConfiguration> = project.targets;
        const targets = Object.fromEntries(
          [...new Set([...Object.keys(inferred), ...Object.keys(declared)])].map((name) => [
            name,
            mergeTargetConfigurations(declared[name] ?? {}, inferred[name] ?? {}),
          ]),
        );
        nodes[project.name] = { name: project.name, type: 'lib', data: { root: dirname(project.file), targets } };
      }
      const graph: ProjectGraph = {
        nodes,
        dependencies: Object.fromEntries(projects.map((project) => [project.name, []])),
      };
      const edge = { projects: ['graph-plugin'], target: 'build' };
      const targetOf = (project: string, name: string) => nodes[project]?.data.targets?.[name];
      for (const [project, name] of [
        ['tool', 'cli-x64-linux'],
        ['tool', 'report'],
        ['worker', 'check'],
      ] as const) {
        expect(targetOf(project, name)?.dependsOn, `${project}:${name}`).toContainEqual(edge);
        expect(
          targetOf(project, name)?.dependsOn?.filter(
            (dependency) => JSON.stringify(dependency) === JSON.stringify(edge),
          ),
        ).toHaveLength(1);
      }
      // The executors that build the plugin cannot wait for its build, and the plugin's own targets are its own.
      for (const [project, name] of [
        ['tool', 'emit'],
        ['graph-plugin', 'emit'],
        ['graph-plugin', 'own-check'],
      ] as const) {
        expect(targetOf(project, name)?.dependsOn ?? [], `${project}:${name}`).not.toContainEqual(edge);
      }
      const zig = createTaskGraph(graph, {}, ['tool'], ['cli-x64-linux'], undefined, {});
      expect(findCycles(zig)).toBeNull();
      expect(Object.keys(zig.tasks)).toContain('graph-plugin:build');
      const build = createTaskGraph(graph, {}, ['graph-plugin'], ['build'], undefined, {});
      expect(findCycles(build)).toBeNull();
      expect(Object.keys(build.tasks)).not.toContain('tool:cli-x64-linux');
    } finally {
      await workspace.cleanup();
    }
  });

  it('adds no plugin build edge where the plugin is an installed package, not a project', async () => {
    const workspace = await createWorkspace();
    try {
      const root = workspace.context.workspaceRoot;
      await workspace.write(
        'app/package.json',
        JSON.stringify({
          name: 'app',
          nx: {
            targets: {
              'cli-x64-linux': {
                executor: '@smoothbricks/nx-plugin:cargo-zigbuild',
                options: { target: 'x86_64-unknown-linux-musl', manifestPath: 'Cargo.toml', output: 'out' },
              },
            },
          },
        }),
      );
      await workspace.write(
        'node_modules/.fixture/@smoothbricks/nx-plugin/package.json',
        '{"name":"@smoothbricks/nx-plugin"}\n',
      );
      await mkdir(join(root, 'node_modules/@smoothbricks'), { recursive: true });
      await symlink(
        join(root, 'node_modules/.fixture/@smoothbricks/nx-plugin'),
        join(root, 'node_modules/@smoothbricks/nx-plugin'),
        'dir',
      );
      resetWorkspaceContext();
      const [, infer] = createNodesV2ForPlatform('darwin', 'arm64');
      const results = await inferFixture(infer, ['app/package.json'], undefined, workspace.context);
      expect(
        results.find(([file]) => file === 'app/package.json')?.[1].projects?.app?.targets?.['cli-x64-linux']?.dependsOn,
      ).toBeUndefined();
    } finally {
      await workspace.cleanup();
    }
  });
  //#endregion smoo/nx-plugin!n/executor-build-edge
  //#region smoo!n/rust-output-target-inference
  it('infers generic cargo workspace targets without any rust output targets', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/ferris/package.json', '{"name":"ferris"}\n');
      await workspace.write(
        'packages/ferris/Cargo.toml',
        '[workspace]\nmembers = ["crates/ferris-core", "crates/ferris-wasm"]\n\n[profile.wasm-release]\ninherits = "release"\n',
      );
      await workspace.write('packages/ferris/crates/ferris-core/Cargo.toml', '[package]\nname = "ferris-core"\n');
      await workspace.write(
        'packages/ferris/crates/ferris-wasm/Cargo.toml',
        '[package]\nname = "ferris-wasm"\n\n[lib]\ncrate-type = ["cdylib", "rlib"]\n',
      );

      // Smoke: proves graph inference is wired to real `cargo metadata` rather than only seeded recordings.
      const targets = await inferProjectTargets(workspace, 'packages/ferris/package.json', undefined, {
        liveCargo: true,
      });

      // Even a cdylib crate named *-wasm infers no cargo-wasm: rust output
      // targets are declared package-locally, never derived from crate metadata.
      expect(targets['cargo-wasm']).toBeUndefined();
      expect(targets['cargo-napi']).toBeUndefined();
      expect(targets['cargo-sweep']).toBeUndefined();
      // The retention preview reads this machine's disk, not the commit: it is the cargo-retain tool, not a target.
      expect(targets['cargo-retention']).toBeUndefined();
      // Cached on the lock and the manifests, and on whether the registry holds the locked graph: an incomplete
      // registry gives a fresh key, so a cache hit never reports success over crates that are not there.
      expect(targets['cargo-fetch']?.cache).toBe(true);
      expect(targets['cargo-fetch']?.outputs).toEqual([]);
      expect(targets['cargo-fetch']?.options).toEqual({
        commands: ['cargo fetch --locked'],
        cwd: 'packages/ferris',
      });
      expect(targets['cargo-fetch']?.inputs?.slice(0, 4)).toEqual([
        '{projectRoot}/**/Cargo.toml',
        '{projectRoot}/**/Cargo.lock',
        '{projectRoot}/**/.cargo/config.toml',
        '!{projectRoot}/**/target/**',
      ]);
      const fetched = targets['cargo-fetch']?.inputs?.[4];
      expect(typeof fetched === 'object' && 'runtime' in fetched ? fetched.runtime : '').toContain(
        'cargo fetch --locked --offline',
      );
      // Every frozen cargo command carries the edge: offline cargo fails at
      // resolution, so each one needs the locked graph downloaded before it runs.
      for (const name of ['cargo-lint', CARGO_CROSS_LINT_TARGET, 'mutation', 'bench']) {
        expect(targets[name]?.dependsOn).toContain('cargo-fetch');
      }
      // Retention starts after the tasks that build into the target directory, named by this metadata, and no other.
      for (const name of ['cargo-lint', CARGO_CROSS_LINT_TARGET, 'mutation', 'bench']) {
        expect(targets[name]?.metadata).toEqual(CARGO_PRODUCER_METADATA);
      }
      expect(targets['cargo-fetch']?.metadata).toBeUndefined();
      // The test build compiles the tests, so it is test work as well as a producer, and says so beside the marker.
      // A test piece runs its package's archive: no cargo, on the host it is for.
      expect(targets['cargo-test-ferris-core']?.metadata).toEqual({ platform: 'darwin-arm64', smooTaskKind: 'test' });
      // Build and test work state their kind and nothing else does: the final graph reads it from here, a crate named
      // `ferris-wasm` included, whose runner ends in a build family.
      expect(
        Object.fromEntries(
          Object.entries(targets).flatMap(([name, target]) =>
            target.metadata?.smooTaskKind === undefined ? [] : [[name, target.metadata.smooTaskKind]],
          ),
        ),
      ).toEqual({
        // The host's own archives build test binaries: test work, as the pieces that run them are.
        'cargo-cross-test-aarch64-apple-darwin': 'test',
        'cargo-cross-test-archive-aarch64-apple-darwin': 'test',
        'cargo-cross-test-crate-archive-ferris-core-aarch64-apple-darwin': 'test',
        'cargo-cross-test-crate-archive-ferris-wasm-aarch64-apple-darwin': 'test',
        'cargo-test-ferris-core': 'test',
        'cargo-test-ferris-wasm': 'test',
        'cargo-test': 'test',
        test: 'test',
      });
      // The test build and the lints hash every crate's sources AND the outputs of the targets they depend on that a
      // compile can read: generated crate inputs are gitignored, so a repository that had to restate `inputs` to add
      // them replaced the crate union with the root's `default` and shipped a stale test build to every per-crate
      // test. A producer's output outside every closure file set (a TypeScript package's dist) keys none of them.
      // Nx's own matcher for `dependentTasksOutputFiles` (`matchGlobPaths`, the one `--check` uses) decides.
      const producerOutputs = [
        ['packages/ferris/crates/ferris-core/src/generated.rs', true],
        ['packages/ferris/crates/ferris-wasm/fixtures/corpus.json', true],
        ['packages/ferris/Cargo.toml', true],
        ['packages/ferris/dist/ts/index.js', false],
        ['packages/web/dist/generated.ts', false],
      ] as const;
      for (const name of ['cargo-lint', CARGO_CROSS_LINT_TARGET]) {
        const inputs = targets[name]?.inputs ?? [];
        expect(inputs).toContain('{workspaceRoot}/packages/ferris/crates/ferris-core/**/*');
        expect(inputs).not.toContainEqual({ dependentTasksOutputFiles: '**/*', transitive: false });
        const globs = inputs.flatMap((input) =>
          typeof input === 'object' && 'dependentTasksOutputFiles' in input ? [input.dependentTasksOutputFiles] : [],
        );
        for (const [path, keyed] of producerOutputs) {
          expect(matchGlobPaths(globs, [path])[0], `${name} ${path}`).toBe(keyed);
        }
      }
      // The test build is the one test compile; no uncached `--no-run` warm-up compiles the same units again.
      expect(targets['cargo-test-compile']).toBeUndefined();
      expect(targets['cargo-test']?.executor).toBe('nx:noop');
      expect(targets['cargo-test-archive']).toBeUndefined();
      expect(targets['cargo-test-build']).toBeUndefined();
      // Tests compile the dev profile only. Nx forwards a run's configuration
      // down every edge to each target that has it, so a release configuration
      // here would make a release `build` compile test binaries nobody runs.
      for (const name of ['cargo-test', 'cargo-test-ferris-core', 'test']) {
        expect(targets[name]).toBeDefined();
        expect(targets[name]?.configurations?.[RELEASE_CONFIGURATION]).toBeUndefined();
      }
      expect(targets['cargo-test-ferris-core']?.dependsOn).toEqual([
        'cargo-cross-test-crate-archive-ferris-core-aarch64-apple-darwin',
      ]);
      expect(targets['cargo-test-ferris-wasm']?.dependsOn).toEqual([
        'cargo-cross-test-crate-archive-ferris-wasm-aarch64-apple-darwin',
      ]);
      expect(targets['cargo-test-ferris-core']).toMatchObject({
        cache: true,
        outputs: [],
        options: { cwd: 'packages/ferris' },
      });
      expect(String(targets['cargo-test-ferris-core']?.options?.command)).toContain(
        "--archive-file .cache/nextest/archive-aarch64-apple-darwin/ferris-core.tar.zst --workspace-remap . -E 'package(ferris-core)' --no-fail-fast --no-tests=pass",
      );
      // The package's archive builds what its pieces run: it reads the crate's closure.
      const ferrisCoreArchive = targets['cargo-cross-test-crate-archive-ferris-core-aarch64-apple-darwin'];
      expect(ferrisCoreArchive?.dependsOn).toEqual(['cargo-fetch']);
      expect(targets['cargo-test-ferris-core']?.inputs).toContain(
        '{workspaceRoot}/packages/ferris/.config/nextest.toml',
      );
      expect(ferrisCoreArchive?.inputs).toEqual(
        expect.arrayContaining([
          '{workspaceRoot}/packages/ferris/Cargo.toml',
          { externalDependencies: ['cargo-lock:packages/ferris/crates/ferris-core'] },
          '{workspaceRoot}/packages/ferris/crates/ferris-core/**/*',
        ]),
      );
      expect(ferrisCoreArchive?.inputs).not.toContain('{workspaceRoot}/packages/ferris/crates/ferris-wasm/**/*');
      expect(ferrisCoreArchive?.inputs).not.toContain('{workspaceRoot}/packages/ferris/Cargo.lock');
      // One clippy for the workspace, in a target dir of its own: sharing the
      // dev build's `target/` queued the test build behind clippy's build lock.
      const [fmt, clippy] = targets['cargo-lint']?.options?.commands ?? [];
      expect(fmt).toBe('cargo fmt --all --check');
      expect(clippy).toBe(CARGO_LINT_CLIPPY_COMMAND);
      expect(clippy).toMatch(/^cargo --frozen clippy --workspace --all-targets /);
      expect(clippy).toContain(' --target-dir target/cargo-lint ');
      expect(targets['cargo-lint']?.options?.cwd).toBe('packages/ferris');
      expect(targets['cargo-lint']?.cache).toBe(true);
      expect(targets['cargo-lint']?.outputs).toEqual([]);
      expect(targets['cargo-lint']?.inputs).toEqual(
        expect.arrayContaining([
          '{workspaceRoot}/packages/ferris/crates/ferris-core/**/*',
          '{workspaceRoot}/packages/ferris/crates/ferris-wasm/**/*',
        ]),
      );
      expect(targets.lint?.dependsOn).toEqual(['cargo-lint']);
      expect(targets[CARGO_CROSS_LINT_TARGET]?.options).toMatchObject({
        command: CARGO_CROSS_LINT_COMMAND,
        cwd: 'packages/ferris',
      });
      expect(targets[CARGO_CROSS_LINT_TARGET]?.cache).toBe(true);
      expect(targets.lint?.dependsOn).not.toContain(CARGO_CROSS_LINT_TARGET);
      expect(targets.test?.executor).toBe('nx:noop');
      expect(targets.test?.dependsOn).toEqual(['cargo-test']);
      // Keyed on the code and toolchain it mutates, with the report it writes as its output.
      expect(targets.mutation?.cache).toBe(true);
      expect(targets.mutation?.outputs).toEqual(['{workspaceRoot}/packages/ferris/mutants.out']);
      expect(targets.mutation?.inputs).toContain('{projectRoot}/**/.cargo/mutants.toml');
      expect(JSON.stringify(targets.mutation?.inputs)).toContain('cargo mutants --version');
      expect(targets.bench?.cache).toBe(true);
      // On bounded-exec, so cargo-mutants' own per-core jobserver is sized to a CPU grant.
      expect(targets.mutation?.executor).toBe('@smoothbricks/nx-plugin:bounded-exec');
      expect(targets.mutation?.options).toMatchObject({
        command: 'cargo --frozen mutants --workspace',
        timeoutMs: 6 * 60 * 60 * 1000,
      });
      expect(targets.bench?.options).toMatchObject({ command: 'cargo --frozen bench --workspace' });
      expectNoSchedulerThrottle(targets);
    } finally {
      await workspace.cleanup();
    }
  });

  it('keeps Rust-only lint source-aware after migrating defaults without replacing mixed or custom lint', async () => {
    const workspace = await createWorkspace();
    const root = 'packages/ferris';
    const defaults = {
      targetDefaults: {
        lint: {
          executor: 'nx:run-commands',
          options: { commands: ['biome check {projectRoot}', 'eslint {projectRoot}/src'] },
        },
      },
    };
    applyWorkspaceConfig(defaults);
    const resolveLint = (targets: Record<string, TargetConfiguration>, declared: TargetConfiguration = {}) => {
      let lint = targets.lint ?? {};
      const synthesized = createTargetDefaultsResults(
        { [root]: { root, targets } },
        { [root]: { root, targets: { lint: declared } } },
        defaults,
      );
      for (const [, , result] of synthesized) {
        const target = result.projects?.[root]?.targets?.lint;
        if (target) lint = mergeTargetConfigurations(target, lint);
      }
      return mergeTargetConfigurations(declared, lint);
    };
    try {
      await workspace.write('tidy.json', '{}\n');
      await workspace.write('eslint.config.mjs', 'export default [{ files: ["**/*.ts"] }];\n');
      await workspace.write(`${root}/package.json`, '{"name":"ferris"}\n');
      await workspace.write(`${root}/Cargo.toml`, '[workspace]\nmembers = ["crates/core"]\n');
      await workspace.write(`${root}/crates/core/Cargo.toml`, '[package]\nname = "ferris-core"\n');
      const tidy = `${TIDY_CHECK_PREFIX} '${root}'`;
      const rust = await inferProjectTargets(workspace, `${root}/package.json`);
      const rustLint = resolveLint(rust);
      expect(rustLint.executor).toBe(ALL_VERDICTS_EXECUTOR);
      expect(rustLint.dependsOn).toEqual(['cargo-lint']);
      expect(rustLint.options?.commands).toEqual([tidy]);
      expect(rust.lint?.inputs).toContainEqual({ env: 'SMOO_TIDY' });
      // Keyed on the tidy patterns it reads, never on the whole hook file a repository's other tables share.
      expect(rust.lint?.inputs).toContainEqual(tidyPatternsInput());
      expect(rust.lint?.inputs).not.toContain(`{workspaceRoot}/${GIT_FORMAT_STAGED_FILE}`);
      expect(rust.lint?.inputs).not.toContainEqual({ env: 'SMOO_LINT_BUN' });

      // A JavaScript source gives a project its ESLint command the moment the graph sees it, with no tsconfig to
      // announce it.
      await workspace.write(`${root}/src/check.js`, 'debugger;\n');
      const javaScript = await inferProjectTargets(workspace, `${root}/package.json`);
      const withJavaScript = resolveLint(javaScript);
      expect(withJavaScript.executor).toBe(ALL_VERDICTS_EXECUTOR);
      expect(withJavaScript.dependsOn).toEqual(['cargo-lint']);
      expect(withJavaScript.options?.commands).toEqual([tidy, BUN_LINT_COMMAND]);
      expect(withJavaScript.options?.eslintProjectRoot).toBe(root);
      expect(javaScript.lint?.metadata?.eslintFileSet.files).toEqual([`${root}/src/check.js`]);

      const custom = { executor: 'nx:run-commands', options: { command: 'custom-linter package.json' } };
      await workspace.write(
        `${root}/package.json`,
        JSON.stringify({ name: 'ferris', nx: { targets: { lint: custom } } }),
      );
      const declared = await inferProjectTargets(workspace, `${root}/package.json`);
      expect(resolveLint(declared, custom).options?.command).toBe(custom.options.command);

      await workspace.write(`${root}/package.json`, '{"name":"ferris"}\n');
      await workspace.write(`${root}/tsconfig.lib.json`, '{"compilerOptions":{"outDir":"dist"}}\n');
      await workspace.write(`${root}/src/index.ts`, 'export const value = 1;\n');
      const mixed = await inferProjectTargets(workspace, `${root}/package.json`);
      expect(resolveLint(mixed).options?.commands).toEqual([tidy, BUN_LINT_COMMAND]);
      expect(mixed.lint?.metadata?.eslintFileSet.files).toEqual([`${root}/src/check.js`, `${root}/src/index.ts`]);
      expectNoSchedulerThrottle(mixed);
    } finally {
      await workspace.cleanup();
    }
  });

  it('lints the declared test program outside src and keys its sources and inherited declaration', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('eslint.config.mjs', 'export default [{ files: ["**/*.ts"] }];\n');
      await workspace.write('packages/example/package.json', '{"name":"example"}\n');
      await workspace.write(
        'packages/test-base.json',
        JSON.stringify({
          include: ['\u0024{configDir}/tests/**/*.ts'],
          exclude: ['\u0024{configDir}/tests/excluded.ts'],
          files: ['contract/schema.d.ts'],
        }),
      );
      await workspace.write('packages/example/tsconfig.test.json', '{"extends":"../test-base.json"}\n');
      await workspace.write('packages/example/src/index.ts', 'export const value = 1;\n');
      await workspace.write('packages/example/tests/check.test.ts', 'export const check = 1;\n');
      await workspace.write('packages/example/tests/helper.ts', 'export const helper = 1;\n');
      await workspace.write('packages/example/tests/excluded.ts', 'export const excluded = 1;\n');
      await workspace.write('packages/example/other/stray.test.ts', 'export const stray = 1;\n');
      await workspace.write('packages/contract/schema.d.ts', 'export interface Contract { value: number }\n');

      const { lint } = await inferProjectTargets(workspace, 'packages/example/package.json');
      expect(lint?.options?.commands).toEqual([BUN_LINT_COMMAND]);
      expect(lint?.options?.eslintProjectRoot).toBe('packages/example');
      expect(lint?.metadata?.eslintFileSet).toEqual({
        command: lint?.options?.commands?.[0],
        files: [
          'packages/contract/schema.d.ts',
          'packages/example/src/index.ts',
          'packages/example/tests/check.test.ts',
          'packages/example/tests/helper.ts',
        ],
      });
      expect(isEslintFileSet(lint?.metadata?.eslintFileSet)).toBe(true);
      expect(isEslintFileSet({ command: 'eslint invalid', files: [null] })).toBe(false);
      // The directory its include pattern walks is keyed as a glob, so a program file added later is keyed with no
      // graph naming it; the file its declaration names is keyed by name. Nothing the declaration does not select is.
      expect(lint?.inputs).toEqual(
        expect.arrayContaining([
          '{projectRoot}/tsconfig.test.json',
          '{workspaceRoot}/packages/test-base.json',
          '{workspaceRoot}/packages/contract/schema.d.ts',
          '{workspaceRoot}/packages/example/tests/**/*.{js,jsx,cjs,mjs,ts,tsx,cts,mts}',
        ]),
      );
      expect(hashes(lint, 'packages/example/tests/added.test.ts')).toBe(true);
      expect(hashes(lint, 'packages/example/other/stray.test.ts')).toBe(false);
    } finally {
      await workspace.cleanup();
    }
  });

  it('records and keys only the sources Nx indexes, never ignored files a build left on disk', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('eslint.config.mjs', 'export default [{ files: ["**/*.ts"] }];\n');
      // Generated outputs one build wrote and a fresh checkout lacks: a root ignore, a
      // project-level one, and an .nxignore, the three ways Nx keeps a file out of its index.
      await workspace.write('.gitignore', 'packages/example/src/generated/\n');
      await workspace.write('packages/example/.gitignore', '*.generated.ts\n');
      await workspace.write('.nxignore', 'packages/example/tests/nx-ignored.ts\n');
      await workspace.write('packages/example/package.json', '{"name":"example"}\n');
      await workspace.write('packages/example/tsconfig.test.json', '{"include":["tests/**/*.ts"]}\n');
      await workspace.write('packages/example/src/index.ts', 'export const value = 1;\n');
      await workspace.write('packages/example/src/generated/schemas.gen.ts', 'export const schemas = 1;\n');
      await workspace.write('packages/example/src/catalog.generated.ts', 'export const catalog = 1;\n');
      await workspace.write('packages/example/tests/check.test.ts', 'export const check = 1;\n');
      await workspace.write('packages/example/tests/helpers/catalog.generated.ts', 'export const c = 1;\n');
      await workspace.write('packages/example/tests/nx-ignored.ts', 'export const ignored = 1;\n');

      const { lint } = await inferProjectTargets(workspace, 'packages/example/package.json');
      const files = ['packages/example/src/index.ts', 'packages/example/tests/check.test.ts'];
      expect(lint?.metadata?.eslintFileSet).toEqual({
        command: BUN_LINT_COMMAND,
        files,
      });
      expect(lint?.options?.commands).toEqual([lint?.metadata?.eslintFileSet.command]);
      // The tests directory is keyed as a glob; the index, which holds no ignored file, decides what it hashes. The
      // project's typed-config and Oxlint-config candidates are keyed beside it and are no program file.
      const programInputs = (lint?.inputs ?? []).filter(
        (input): input is string =>
          typeof input === 'string' &&
          input.startsWith('{workspaceRoot}/packages/example/') &&
          !input.includes('/eslint.typed.config.') &&
          !input.endsWith('/.oxlintrc.json') &&
          !input.endsWith('/oxlint.config.ts'),
      );
      expect(programInputs).toEqual(['{workspaceRoot}/packages/example/tests/**/*.{js,jsx,cjs,mjs,ts,tsx,cts,mts}']);
    } finally {
      await workspace.cleanup();
    }
  });

  it('names no source in the lint command, so a file deleted or added after the graph is computed leaves it correct', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('eslint.config.mjs', 'export default [{ files: ["**/*.ts"] }];\n');
      await workspace.write('packages/example/package.json', '{"name":"example"}\n');
      await workspace.write('packages/example/src/index.ts', 'export const value = 1;\n');
      await workspace.write('packages/example/src/probe.test.ts', 'export const probe = 1;\n');
      const computed = await inferProjectTargets(workspace, 'packages/example/package.json');

      // A graph the daemon goes on serving after a deletion and an addition its watcher never reported: what its
      // lint target holds must still be what a graph computed now holds.
      await rm(join(workspace.context.workspaceRoot, 'packages/example/src/probe.test.ts'));
      await workspace.write('packages/example/src/added.ts', 'export const added = 1;\n');
      const current = await inferProjectTargets(workspace, 'packages/example/package.json');

      expect(JSON.stringify(computed.lint?.options)).not.toContain('probe.test.ts');
      expect(current.lint?.options).toEqual(computed.lint?.options);
      // The metadata inspectors read is the file set of the graph that wrote it, and it is not part of the command.
      expect(computed.lint?.metadata?.eslintFileSet.files).toEqual([
        'packages/example/src/index.ts',
        'packages/example/src/probe.test.ts',
      ]);
      expect(current.lint?.metadata?.eslintFileSet.files).toEqual([
        'packages/example/src/added.ts',
        'packages/example/src/index.ts',
      ]);
    } finally {
      await workspace.cleanup();
    }
  });

  it('adds one ESLint pass over the nearest typed config, only to the projects it applies to', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('eslint.config.mjs', 'export default [{ files: ["**/*.ts"] }];\n');
      for (const name of ['owner', 'plain']) {
        await workspace.write(`packages/${name}/package.json`, `{"name":"${name}"}\n`);
        await workspace.write(`packages/${name}/src/index.ts`, 'export const value = 1;\n');
      }
      const typedPass = (config: string) =>
        `eslint --no-config-lookup --no-warn-ignored -c '${config}' {eslintSources}`;

      // No typed config anywhere: bun lint runs the workspace config, and no ESLint process starts.
      const untyped = await inferProjectTargets(workspace, 'packages/plain/package.json');
      expect(untyped.lint?.options?.commands).toEqual([BUN_LINT_COMMAND]);
      // Every path a typed config of this project can have is keyed before one exists, each name in each directory
      // from the project up to the workspace root: adding or removing one re-keys the lint. A sibling's is not.
      for (const candidate of [
        'eslint.typed.config.ts',
        'packages/eslint.typed.config.mjs',
        'packages/plain/eslint.typed.config.cts',
      ]) {
        expect({ candidate, keyed: hashes(untyped.lint, candidate) }).toEqual({ candidate, keyed: true });
      }
      expect(hashes(untyped.lint, 'packages/owner/eslint.typed.config.ts')).toBe(false);
      // The linter is the pinned lint Bun binary: a moved pin re-runs the lint.
      expect(untyped.lint?.inputs).toContainEqual({ env: 'SMOO_LINT_BUN' });

      // A project's own typed config adds the pass to that project alone, keyed on the config and what it loads.
      const ownerConfig = 'packages/owner/eslint.typed.config.mjs';
      await workspace.write(ownerConfig, "import { rule } from './lint/rule.mjs';\nexport default [rule];\n");
      await workspace.write('packages/owner/lint/rule.mjs', 'export const rule = {};\n');
      await workspace.write('packages/owner/lint/unloaded.mjs', 'export const unloaded = {};\n');
      const owner = await inferProjectTargets(workspace, 'packages/owner/package.json');
      expect(owner.lint?.options?.commands).toEqual([BUN_LINT_COMMAND, typedPass(ownerConfig)]);
      expect(owner.lint?.options?.eslintProjectRoot).toBe('packages/owner');
      expect(owner.lint?.metadata?.eslintFileSet.command).toBe(BUN_LINT_COMMAND);
      expect(owner.lint?.inputs).toEqual(
        expect.arrayContaining([`{workspaceRoot}/${ownerConfig}`, '{workspaceRoot}/packages/owner/lint/rule.mjs']),
      );
      expect(owner.lint?.inputs).not.toContain('{workspaceRoot}/packages/owner/lint/unloaded.mjs');
      const plain = await inferProjectTargets(workspace, 'packages/plain/package.json');
      expect(plain.lint?.options?.commands).toEqual([BUN_LINT_COMMAND]);
      expect(plain.lint?.inputs).not.toContain(`{workspaceRoot}/${ownerConfig}`);

      // A workspace-root typed config applies to every project with none nearer; the nearest one wins, alone.
      await workspace.write(
        'eslint.typed.config.mjs',
        "import { rule } from './tooling/checks/typed-rule.mjs';\nexport default [rule];\n",
      );
      await workspace.write('tooling/checks/package.json', '{"type":"module"}\n');
      await workspace.write('tooling/checks/typed-rule.mjs', 'export const rule = {};\n');
      const rooted = await inferProjectTargets(workspace, 'packages/plain/package.json');
      expect(rooted.lint?.options?.commands).toEqual([BUN_LINT_COMMAND, typedPass('eslint.typed.config.mjs')]);
      expect(rooted.lint?.inputs).toContain('{workspaceRoot}/eslint.typed.config.mjs');
      expect(keyedTooling(rooted.lint)).toEqual(['tooling/checks/package.json', 'tooling/checks/typed-rule.mjs']);
      const nearest = await inferProjectTargets(workspace, 'packages/owner/package.json');
      expect(nearest.lint?.options?.commands).toEqual([BUN_LINT_COMMAND, typedPass(ownerConfig)]);
      // The root's path stays a candidate of this project (removing its own config makes the root's apply), but what
      // the root's config loads is not this lint's.
      expect(nearest.lint?.inputs).toContain('{workspaceRoot}/eslint.typed.config.mjs');
      expect(keyedTooling(nearest.lint)).toEqual([]);
    } finally {
      await workspace.cleanup();
    }
  });

  it('adds one PATH-resolved Oxlint pass over the nearest .oxlintrc.json or oxlint.config.ts alongside tidy and bun lint', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('tidy.json', '{}\n');
      await workspace.write('eslint.config.mjs', 'export default [{ files: ["**/*.ts"] }];\n');
      for (const name of ['owner', 'plain']) {
        await workspace.write(`packages/${name}/package.json`, `{"name":"${name}"}\n`);
        await workspace.write(`packages/${name}/src/index.ts`, 'export const value = 1;\n');
      }
      const oxlintVersion = runtimeInput('oxlint --version');
      const oxlintPass = (config: string) => `oxlint -A all -A nursery -c '${config}' {eslintSources}`;

      // No Oxlint config anywhere: tidy and bun lint run, and oxlint is absent from commands and inputs.
      const withoutOxlint = await inferProjectTargets(workspace, 'packages/plain/package.json');
      expect(withoutOxlint.lint?.options?.commands).toEqual([
        `${TIDY_CHECK_PREFIX} 'packages/plain'`,
        BUN_LINT_COMMAND,
      ]);
      expect(withoutOxlint.lint?.inputs).not.toContainEqual(oxlintVersion);
      expect(withoutOxlint.lint?.inputs).not.toContainEqual({ env: 'SMOO_OXLINT' });
      for (const candidate of [
        '.oxlintrc.json',
        'oxlint.config.ts',
        'packages/.oxlintrc.json',
        'packages/plain/.oxlintrc.json',
        'packages/plain/oxlint.config.ts',
      ]) {
        expect({ candidate, keyed: hashes(withoutOxlint.lint, candidate) }).toEqual({ candidate, keyed: true });
      }
      expect(hashes(withoutOxlint.lint, 'packages/owner/.oxlintrc.json')).toBe(false);

      // A project's own .oxlintrc.json adds the Oxlint pass (with built-in categories disabled beside bun lint)
      // and runtimeInput('oxlint --version') to that project alone, with no SMOO_OXLINT env var.
      const ownerConfig = 'packages/owner/.oxlintrc.json';
      await workspace.write(ownerConfig, '{"rules":{}}\n');
      const owner = await inferProjectTargets(workspace, 'packages/owner/package.json');
      expect(owner.lint?.options?.commands).toEqual([
        `${TIDY_CHECK_PREFIX} 'packages/owner'`,
        BUN_LINT_COMMAND,
        oxlintPass(ownerConfig),
      ]);
      expect(owner.lint?.options?.eslintProjectRoot).toBe('packages/owner');
      expect(owner.lint?.inputs).toContainEqual(oxlintVersion);
      expect(owner.lint?.inputs).not.toContainEqual({ env: 'SMOO_OXLINT' });
      expect(owner.lint?.inputs).toContain(`{workspaceRoot}/${ownerConfig}`);
      const plain = await inferProjectTargets(workspace, 'packages/plain/package.json');
      expect(plain.lint?.options?.commands).toEqual([`${TIDY_CHECK_PREFIX} 'packages/plain'`, BUN_LINT_COMMAND]);
      expect(plain.lint?.inputs).not.toContainEqual(oxlintVersion);
      expect(plain.lint?.inputs).not.toContainEqual({ env: 'SMOO_OXLINT' });

      // A workspace-root oxlint.config.ts applies to every project with none nearer, keying its imports; nearest wins.
      await mkdir(join(workspace.context.workspaceRoot, 'node_modules'), { recursive: true });
      await symlink(JITI_DIRECTORY, join(workspace.context.workspaceRoot, 'node_modules/jiti'));
      await workspace.write(
        'oxlint.config.ts',
        "import { plugin } from './tooling/checks/oxlint-plugin.mjs';\nexport default { jsPlugins: [plugin] };\n",
      );
      await workspace.write('tooling/checks/package.json', '{"type":"module"}\n');
      await workspace.write('tooling/checks/oxlint-plugin.mjs', 'export const plugin = {};\n');
      const rooted = await inferProjectTargets(workspace, 'packages/plain/package.json');
      expect(rooted.lint?.options?.commands).toEqual([
        `${TIDY_CHECK_PREFIX} 'packages/plain'`,
        BUN_LINT_COMMAND,
        oxlintPass('oxlint.config.ts'),
      ]);
      expect(rooted.lint?.inputs).toContainEqual(oxlintVersion);
      expect(rooted.lint?.inputs).not.toContainEqual({ env: 'SMOO_OXLINT' });
      expect(rooted.lint?.inputs).toContain('{workspaceRoot}/oxlint.config.ts');
      expect(keyedTooling(rooted.lint)).toEqual(['tooling/checks/oxlint-plugin.mjs', 'tooling/checks/package.json']);
      const nearest = await inferProjectTargets(workspace, 'packages/owner/package.json');
      expect(nearest.lint?.options?.commands).toEqual([
        `${TIDY_CHECK_PREFIX} 'packages/owner'`,
        BUN_LINT_COMMAND,
        oxlintPass(ownerConfig),
      ]);
      expect(nearest.lint?.inputs).toContainEqual(oxlintVersion);
      expect(nearest.lint?.inputs).not.toContainEqual({ env: 'SMOO_OXLINT' });
      expect(keyedTooling(nearest.lint)).toEqual([]);
    } finally {
      await workspace.cleanup();
    }
  });

  it('infers Oxlint lint targets even in workspaces with no eslint.config.*', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('.oxlintrc.json', '{"rules":{}}\n');
      await workspace.write('packages/app/package.json', '{"name":"app"}\n');
      await workspace.write('packages/app/src/index.ts', 'export const value = 1;\n');
      const targets = await inferProjectTargets(workspace, 'packages/app/package.json');
      expect(targets.lint?.options?.commands).toEqual(["oxlint -c '.oxlintrc.json' {eslintSources}"]);
      expect(targets.lint?.options?.eslintProjectRoot).toBe('packages/app');
      expect(targets.lint?.inputs).toContainEqual(runtimeInput('oxlint --version'));
      expect(targets.lint?.inputs).not.toContainEqual({ env: 'SMOO_OXLINT' });
      expect(targets.lint?.inputs).not.toContainEqual({ env: 'SMOO_LINT_BUN' });
    } finally {
      await workspace.cleanup();
    }
  });

  it('keys .oxlintrc.json jsPlugins on bun.lock scopes for bare npm specifiers and workspace files for relative paths', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'package.json',
        `${JSON.stringify({
          name: 'root',
          private: true,
          devDependencies: {
            'oxlint-plugin-react-doctor': '^0.9.23',
            'eslint-plugin-react-you-might-not-need-an-effect': '^1.4.0',
          },
        })}\n`,
      );
      await workspace.write(
        '.oxlintrc.json',
        `${JSON.stringify({
          jsPlugins: [
            'oxlint-plugin-react-doctor',
            {
              name: 'react-you-might-not-need-an-effect',
              specifier: 'eslint-plugin-react-you-might-not-need-an-effect',
            },
            './tooling/checks/local-plugin.mjs',
            { name: 'local-obj', specifier: './tooling/checks/local-object-plugin.mjs' },
          ],
          rules: {},
        })}\n`,
      );
      await workspace.write('tooling/checks/local-plugin.mjs', 'export default {};\n');
      await workspace.write('tooling/checks/local-object-plugin.mjs', 'export default {};\n');
      await workspace.write('packages/app/package.json', '{"name":"app"}\n');
      await workspace.write('packages/app/src/index.ts', 'export const value = 1;\n');

      const targets = await inferProjectTargets(workspace, 'packages/app/package.json');
      expect(targets.lint?.inputs).toContainEqual({
        externalDependencies: [
          'bun-lock:packages/app',
          'eslint-plugin-react-you-might-not-need-an-effect',
          'oxlint-plugin-react-doctor',
        ],
      });
      expect(targets.lint?.inputs).toContain('{workspaceRoot}/tooling/checks/local-plugin.mjs');
      expect(targets.lint?.inputs).toContain('{workspaceRoot}/tooling/checks/local-object-plugin.mjs');
    } finally {
      await workspace.cleanup();
    }
  });

  it('keys external nearest tsconfig.json files and their extends chains for bun lint type-aware runs', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('eslint.config.mjs', 'export default [{ files: ["**/*.ts"] }];\n');
      await workspace.write('tsconfig.shared.json', '{}\n');
      await workspace.write('tsconfig.base.json', '{"extends":"./tsconfig.shared.json"}\n');
      await workspace.write('tsconfig.json', '{"extends":"./tsconfig.base.json"}\n');

      // (1) Project with no tsconfig.json of its own: falls through to workspace root tsconfig.json and its chain.
      await workspace.write('packages/no-tsconfig/package.json', '{"name":"no-tsconfig"}\n');
      await workspace.write('packages/no-tsconfig/src/index.ts', 'export const value = 1;\n');

      // (2) Project whose tsconfig.test.json includes a file in a sibling directory with its own tsconfig.json.
      await workspace.write('packages/sibling/tsconfig.json', '{}\n');
      await workspace.write('packages/sibling/tests/shared.ts', 'export const shared = 1;\n');
      await workspace.write('packages/consumer/package.json', '{"name":"consumer"}\n');
      await workspace.write('packages/consumer/tsconfig.json', '{}\n');
      await workspace.write('packages/consumer/tsconfig.test.json', '{"include":["../sibling/tests/**/*.ts"]}\n');
      await workspace.write('packages/consumer/src/index.ts', 'export const value = 1;\n');

      // (3) Project with its own tsconfig.json extending ../../tsconfig.base.json and only src files: selfDefault
      // covers its own tsconfig.json so no external tsconfig.json candidate is added, while its extends chain is keyed.
      await workspace.write('packages/own/package.json', '{"name":"own"}\n');
      await workspace.write('packages/own/tsconfig.json', '{"extends":"../../tsconfig.base.json"}\n');
      await workspace.write('packages/own/src/index.ts', 'export const value = 1;\n');

      const noTsconfig = await inferProjectTargets(workspace, 'packages/no-tsconfig/package.json');
      expect(noTsconfig.lint?.inputs).toEqual(
        expect.arrayContaining([
          '{workspaceRoot}/packages/tsconfig.json',
          '{workspaceRoot}/tsconfig.json',
          '{workspaceRoot}/tsconfig.base.json',
          '{workspaceRoot}/tsconfig.shared.json',
        ]),
      );

      const consumer = await inferProjectTargets(workspace, 'packages/consumer/package.json');
      expect(consumer.lint?.inputs).toContain('{workspaceRoot}/packages/sibling/tsconfig.json');
      expect(consumer.lint?.inputs).toContain('{workspaceRoot}/packages/sibling/tests/tsconfig.json');
      expect(consumer.lint?.inputs).not.toContain('{workspaceRoot}/tsconfig.json');

      const own = await inferProjectTargets(workspace, 'packages/own/package.json');
      expect(own.lint?.inputs).toEqual(
        expect.arrayContaining(['{workspaceRoot}/tsconfig.base.json', '{workspaceRoot}/tsconfig.shared.json']),
      );
      const ownTsconfigInputs = (own.lint?.inputs ?? []).filter(
        (input): input is string =>
          typeof input === 'string' &&
          input.startsWith('{workspaceRoot}/') &&
          (input === '{workspaceRoot}/tsconfig.json' || input.endsWith('/tsconfig.json')),
      );
      expect(ownTsconfigInputs).toEqual([]);
    } finally {
      await workspace.cleanup();
    }
  });
  it('keys exactly the workspace files jiti loads for a TypeScript ESLint config', async () => {
    const workspace = await createWorkspace();
    try {
      await writeConfigLoadFixture(workspace);
      await workspace.write(
        'eslint.config.ts',
        [
          "import { rule } from './tooling/checks/rule.js';",
          "import dirpkg from './tooling/checks/dirpkg';",
          "import review from '@review/rules';",
          // Erased: a declaration-only module, and a binding used only as a type.
          "import type { RuleName } from './tooling/checks/config-types';",
          "import { Helper } from './tooling/checks/helper';",
          "import { shared } from './tooling/shared';",
          'const helper: Helper | null = null;',
          "const lazy = await import('./tooling/checks/lazy');",
          'export default [rule, dirpkg, review, shared, lazy, helper] as RuleName[];',
          '',
        ].join('\n'),
      );
      await workspace.write('tooling/checks/config-types.d.ts', 'export type RuleName = unknown;\n');
      await workspace.write('tooling/checks/helper.ts', 'export interface Helper { readonly name: string }\n');
      await workspace.write('tooling/checks/lazy.ts', 'export const lazy = 4;\n');
      await workspace.write('tooling/shared.ts', 'export const shared = 1;\n');

      const { lint } = await inferProjectTargets(workspace, 'packages/example/package.json');
      const loaded = await loaderLoads(workspace, 'eslint.config.ts');
      expect(loaded).toEqual([
        'tooling/checks/dirpkg/actual.cjs',
        'tooling/checks/lazy.ts',
        'tooling/checks/rule.js',
        'tooling/checks/rules/index.cjs',
        'tooling/shared.ts',
      ]);
      expect(keyedTooling(lint)).toEqual(
        [
          ...loaded,
          'tooling/checks/dirpkg/package.json',
          'tooling/checks/package.json',
          'tooling/checks/rules/package.json',
        ].sort(),
      );
      expect(hashes(lint, 'eslint.config.ts')).toBe(true);
    } finally {
      await workspace.cleanup();
    }
  });

  it('hands the process back its stack-trace globals after jiti compiles a TypeScript ESLint config', async () => {
    const workspace = await createWorkspace();
    try {
      await writeConfigLoadFixture(workspace);
      await workspace.write(
        'eslint.config.ts',
        "import { shared } from './tooling/shared';\nexport default [shared];\n",
      );
      await workspace.write('tooling/shared.ts', 'export const shared = 1;\n');
      const { prepareStackTrace, stackTraceLimit } = Error;

      const { lint } = await inferProjectTargets(workspace, 'packages/example/package.json');

      expect(keyedTooling(lint)).toEqual(['tooling/shared.ts']);
      expect(Error.prepareStackTrace).toBe(prepareStackTrace);
      expect(Error.stackTraceLimit).toBe(stackTraceLimit);
      // follow-redirects' error types capture onto objects that are not Errors;
      // under Bun a Babel wrapper left installed makes this capture throw.
      const target: { stack?: string } = {};
      Error.captureStackTrace(target);
      expect(typeof target.stack).toBe('string');
    } finally {
      await workspace.cleanup();
    }
  });

  it('keys exactly the workspace files Node loads for a JavaScript ESLint config', async () => {
    const configs = {
      'eslint.config.cjs': {
        source: [
          "const { rule } = require('./tooling/checks/rule.js');",
          "const dirpkg = require('./tooling/checks/dirpkg');",
          "const review = require('@review/rules');",
          'module.exports = [rule, dirpkg, review];',
          '',
        ].join('\n'),
        manifests: [
          'tooling/checks/dirpkg/package.json',
          'tooling/checks/package.json',
          'tooling/checks/rules/package.json',
        ],
      },
      'eslint.config.mjs': {
        source: [
          "import { rule } from './tooling/checks/rule.js';",
          "import dirpkg from './tooling/checks/dirpkg/actual.cjs';",
          "import review from '@review/rules';",
          'export default [rule, dirpkg, review];',
          '',
        ].join('\n'),
        manifests: [
          'tooling/checks/dirpkg/package.json',
          'tooling/checks/package.json',
          'tooling/checks/rules/package.json',
        ],
      },
    };
    for (const [config, { source, manifests }] of Object.entries(configs)) {
      const workspace = await createWorkspace();
      try {
        await writeConfigLoadFixture(workspace);
        await workspace.write(config, source);

        const { lint } = await inferProjectTargets(workspace, 'packages/example/package.json');
        const loaded = await loaderLoads(workspace, config);
        expect(loaded).toEqual([
          'tooling/checks/dirpkg/actual.cjs',
          'tooling/checks/rule.js',
          'tooling/checks/rules/index.cjs',
        ]);
        expect(keyedTooling(lint)).toEqual([...loaded, ...manifests].sort());
      } finally {
        await workspace.cleanup();
      }
    }
  });

  it('refuses an ESLint config load it cannot key, naming the config, the module and the load', async () => {
    const refusals = {
      // A transitive import no file answers.
      'eslint.config.ts': {
        files: {
          'eslint.config.ts': "import { rule } from './tooling/checks/rule.ts';\nexport default [rule];\n",
          'tooling/checks/rule.ts': "export { rule } from './missing-helper';\n",
        },
        reason:
          /eslint\.config\.ts loads tooling\/checks\/rule\.ts, which imports '\.\/missing-helper', which names no file jiti resolves/,
      },
      // A require whose specifier is computed: Node loads it, nothing names it.
      'eslint.config.cjs': {
        files: {
          'eslint.config.cjs': "const name = './tooling/checks/rule.js';\nmodule.exports = require(name);\n",
        },
        reason: /eslint\.config\.cjs loads a module it computes at runtime \(require\(name\)\)/,
      },
      // A dynamic import jiti loads from a template.
      'eslint.config.mts': {
        files: {
          'eslint.config.mts':
            "const name = 'lazy';\nexport default await import('./tooling/checks/' + name + '.ts');\n",
        },
        reason: /eslint\.config\.mts loads a module it computes at runtime/,
      },
    };
    for (const { files, reason } of Object.values(refusals)) {
      const workspace = await createWorkspace();
      try {
        await writeConfigLoadFixture(workspace);
        for (const [path, contents] of Object.entries(files)) await workspace.write(path, contents);

        // Nx wraps a createNodes throw in AggregateCreateNodesError, so the reason is in the nested error.
        const failure = await inferProjectTargets(workspace, 'packages/example/package.json').then(
          () => undefined,
          (error: unknown) => error,
        );
        if (!(failure instanceof AggregateCreateNodesError)) {
          throw new Error(`expected AggregateCreateNodesError, got ${String(failure)}`);
        }
        expect(failure.errors[0]?.[1]?.message).toMatch(reason);
      } finally {
        await workspace.cleanup();
      }
    }
  });

  it('refuses every loader form Node loads through but the source does not spell as a call', async () => {
    // Each form loads tooling/checks/rule.js under real Node; none is a `require('…')` call.
    const forms = {
      dot: ["module.exports = module.require('./tooling/checks/rule.js');", '(module.require)'],
      bracket: ["module.exports = module['require']('./tooling/checks/rule.js');", "(module['require'])"],
      'computed bracket': [
        "const key = 'require';\nmodule.exports = module[key]('./tooling/checks/rule.js');",
        '(module[key])',
      ],
      call: ["module.exports = require.call(null, './tooling/checks/rule.js');", '(require.call)'],
      apply: ["module.exports = require.apply(null, ['./tooling/checks/rule.js']);", '(require.apply)'],
      bind: ["module.exports = require.bind(null)('./tooling/checks/rule.js');", '(require.bind)'],
      destructuring: [
        "const { require: load } = module;\nmodule.exports = load.call(module, './tooling/checks/rule.js');",
        '(require: load)',
      ],
      alias: ["const load = require;\nmodule.exports = load('./tooling/checks/rule.js');", '(load = require)'],
    };
    for (const [form, [source, load]] of Object.entries(forms)) {
      const workspace = await createWorkspace();
      try {
        await writeConfigLoadFixture(workspace);
        await workspace.write('eslint.config.cjs', `${source}\n`);
        expect({ form, loaded: await loaderLoads(workspace, 'eslint.config.cjs') }).toEqual({
          form,
          loaded: ['tooling/checks/rule.js'],
        });

        // Nx wraps a createNodes throw in AggregateCreateNodesError, so the reason is in the nested error.
        const failure = await inferProjectTargets(workspace, 'packages/example/package.json').then(
          () => undefined,
          (error: unknown) => error,
        );
        if (!(failure instanceof AggregateCreateNodesError)) {
          throw new Error(`${form}: expected AggregateCreateNodesError, got ${String(failure)}`);
        }
        expect({ form, message: failure.errors[0]?.[1]?.message }).toEqual({
          form,
          message: expect.stringContaining(`eslint.config.cjs loads a module it computes at runtime ${load}`),
        });
      } finally {
        await workspace.cleanup();
      }
    }
  });

  it('attributes one repository-root Cargo workspace across package projects', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('package.json', '{"name":"@fixture/codebase"}\n');
      await workspace.write('packages/runtime/package.json', '{"name":"@fixture/runtime","nx":{"name":"runtime"}}\n');
      await workspace.write('packages/wasm/package.json', '{"name":"@fixture/wasm","nx":{"name":"wasm"}}\n');
      await workspace.write(
        'packages/native/package.json',
        JSON.stringify({
          name: '@fixture/native',
          nx: { name: 'native' },
          napi: {
            binaryName: 'native',
            targets: ['aarch64-apple-darwin'],
          },
        }),
      );
      await workspace.write(
        'Cargo.toml',
        [
          '[workspace]',
          'members = ["packages/runtime/crates/*", "packages/wasm", "packages/native/crates/*"]',
          '',
        ].join('\n'),
      );
      await workspace.write(
        'packages/runtime/crates/runtime-core/Cargo.toml',
        '[package]\nname = "runtime-core"\n\n[package.metadata.smoothbricks.test]\nshards = 2\n',
      );
      await workspace.write(
        'packages/wasm/Cargo.toml',
        [
          '[package]',
          'name = "runtime-wasm"',
          '',
          '[lib]',
          'crate-type = ["cdylib", "rlib"]',
          '',
          '[package.metadata.smoothbricks.wasm-bindgen]',
          'targets = ["web"]',
          '',
        ].join('\n'),
      );
      await workspace.write(
        'packages/native/crates/native-napi/Cargo.toml',
        '[package]\nname = "native-napi"\n\n[lib]\ncrate-type = ["cdylib"]\n',
      );

      const inferred = await inferTargets(
        ['package.json', 'packages/runtime/package.json', 'packages/wasm/package.json', 'packages/native/package.json'],
        undefined,
        workspace.context,
      );
      const projects = new Map(inferred.flatMap(([, result]) => Object.entries(result.projects ?? {})));
      const root = projects.get('.')?.targets ?? {};
      const runtime = projects.get('packages/runtime')?.targets ?? {};
      const wasm = projects.get('packages/wasm')?.targets ?? {};
      const native = projects.get('packages/native')?.targets ?? {};
      const rootProject = '@fixture/codebase';
      const rootFetch = { projects: [rootProject], target: 'cargo-fetch' };
      expect(root['cargo-test-build']).toBeUndefined();
      expect(root['cargo-fetch']?.options).toEqual({
        commands: ['cargo fetch --locked'],
        cwd: '.',
      });
      // A repository-root workspace's members belong to other projects, so its fetch reads from the repository root.
      expect(root['cargo-fetch']?.inputs?.slice(0, 4)).toEqual([
        '{workspaceRoot}/**/Cargo.toml',
        '{workspaceRoot}/**/Cargo.lock',
        '{workspaceRoot}/**/.cargo/config.toml',
        '!{workspaceRoot}/**/target/**',
      ]);
      // The root aggregates per-package cargo-lint targets; root lint does not run clippy for untouched crates.
      expect(root['cargo-lint']?.executor).toBe('nx:noop');
      expect(root['cargo-lint']?.dependsOn).toEqual(
        expect.arrayContaining([
          { projects: ['runtime'], target: 'cargo-lint' },
          { projects: ['native'], target: 'cargo-lint' },
          { projects: ['wasm'], target: 'cargo-lint' },
        ]),
      );
      expect(root['cargo-test']?.dependsOn).toHaveLength(6);

      for (const name of ['shard1', 'shard2', 'exceptions-shard1', 'exceptions-shard2']) {
        expect(runtime[`cargo-test-runtime-core-${name}`]).toMatchObject({
          dependsOn: [{ ...rootFetch, target: 'cargo-cross-test-crate-archive-runtime-core-aarch64-apple-darwin' }],
          options: { cwd: '.' },
        });
      }
      expect(nativeSelection(native['cargo-test-native-napi'])).toContain('--no-tests=pass');
      expect(runtime['cargo-test']?.dependsOn).toEqual([
        'cargo-test-runtime-core-shard1',
        'cargo-test-runtime-core-shard2',
        'cargo-test-runtime-core-exceptions-shard1',
        'cargo-test-runtime-core-exceptions-shard2',
      ]);
      // Each package owning crates lints only its own crates, depending on root cargo-fetch.
      expect(runtime['cargo-lint']?.executor).toBe('nx:run-commands');
      expect(runtime['cargo-lint']?.options?.cwd).toBe('.');
      expect(String(runtime['cargo-lint']?.options?.commands?.[0])).toBe('cargo fmt --check -p runtime-core');
      expect(String(runtime['cargo-lint']?.options?.commands?.[1])).toContain('clippy -p runtime-core --all-targets');
      expect(runtime['cargo-lint']?.dependsOn).toContainEqual(rootFetch);
      expect(runtime.lint?.dependsOn).toEqual(['cargo-lint']);
      expect(runtime['cargo-lint-runtime-core']).toBeUndefined();
      expect(runtime.clean).toBeUndefined();

      expect(wasm['cargo-test-runtime-wasm']?.dependsOn).toEqual([
        { ...rootFetch, target: 'cargo-cross-test-crate-archive-runtime-wasm-aarch64-apple-darwin' },
      ]);
      expect(wasm['cargo-wasm']?.inputs).toContain(CARGO_CLOSURE_INPUT);
      expect(wasm['cargo-wasm']?.inputs).not.toContain('{workspaceRoot}/**/*.rs');
      expect(wasm['cargo-wasm']?.options).toMatchObject({ cwd: '.' });
      // Dev by default, in the workspace's own `target/`; only the release
      // configuration compiles, and binds, the release artifact. Each profile writes its own directory, which the
      // command reads from the option the declared output reads.
      expect(wasm['cargo-wasm']?.options?.command).toBe(
        [
          'cargo --frozen build --target wasm32-unknown-unknown -p runtime-wasm',
          'wasm-bindgen --target web --out-dir packages/wasm/{args.outputDir}/web target/wasm32-unknown-unknown/debug/runtime_wasm.wasm',
        ].join(' && '),
      );
      expect(wasm['cargo-wasm']?.options?.outputDir).toBe('.cache/wasm-dev');
      expect(wasm['cargo-wasm']?.options?.commands).toBeUndefined();
      expect(wasm['cargo-wasm']?.configurations?.[RELEASE_CONFIGURATION]).toEqual({
        command: [
          'cargo --frozen build --release --target wasm32-unknown-unknown -p runtime-wasm',
          'wasm-bindgen --target web --out-dir packages/wasm/{args.outputDir}/web target/wasm32-unknown-unknown/release/runtime_wasm.wasm',
        ].join(' && '),
        outputDir: 'dist-wasm',
      });
      expect(wasm['cargo-wasm']?.outputs).toEqual(['{projectRoot}/{options.outputDir}/']);
      expect(wasm['cargo-wasm']?.dependsOn).toEqual([rootFetch, '^build']);
      // The aggregate build names its outputs, never the test build's.
      expect(wasm.build?.dependsOn).toEqual(['^build', 'cargo-wasm']);

      // A crate whose project also builds the debug cdylib takes no napi-debug edge: no test binary loads that addon
      // (only a target that sets NAPI_DEBUG_ADDON=1 does, through the package's loader).
      expect(native['cargo-test-native-napi']?.dependsOn).toEqual([
        { ...rootFetch, target: 'cargo-cross-test-crate-archive-native-napi-aarch64-apple-darwin' },
      ]);
      // The platform addon build keys on the package's napi block and the napi CLI's version, never on the package
      // version or the whole lockfile: a release bumps both before it builds, and that must not recompile native code.
      const napiInputs = native['napi-arm64-macos']?.inputs ?? [];
      expect(napiInputs).toContainEqual({ externalDependencies: ['@napi-rs/cli'] });
      expect(
        napiInputs.some((input) => typeof input === 'object' && 'runtime' in input && input.runtime.includes('.napi')),
      ).toBe(true);
      for (const [name, target] of Object.entries(native)) {
        if (!name.startsWith('napi-') || name === 'napi-debug' || target.cache !== true) continue;
        expect(target.inputs).toContain(CARGO_CLOSURE_INPUT);
        expect(target.inputs).not.toContain('{workspaceRoot}/**/*.rs');
        expect(target.inputs).toEqual(expect.arrayContaining(cargoToolchainInputs()));
      }
      const nativeClosure = projects.get('packages/native')?.namedInputs?.[CARGO_CLOSURE_INPUT] ?? [];
      expect(nativeClosure).toContain(
        '{workspaceRoot}/packages/native/crates/native-napi/**/{*.rs,Cargo.toml,.cargo/config,.cargo/config.toml}',
      );
      expect(nativeClosure.some((input) => typeof input === 'string' && input.includes('packages/runtime'))).toBe(
        false,
      );
      expect(napiInputs).not.toContain('{workspaceRoot}/bun.lock');
      expect(napiInputs.some((input) => typeof input === 'string' && input.endsWith('/package.json'))).toBe(false);
      // ... and on the toolchain identity, which it must state itself: `napi build`
      // compiles with the pinned rustc but never spells `cargo --frozen`, so
      // the sweep that gives every other cargo target its identity skips it.
      expect(napiInputs).toEqual(expect.arrayContaining(cargoToolchainInputs()));
      const platformBuild = (release: string): string =>
        `packages/native/node_modules/.bin/napi build${release} --platform --no-js --dts native.darwin-arm64.d.ts --target aarch64-apple-darwin --manifest-path packages/native/crates/native-napi/Cargo.toml --package native-napi --package-json-path packages/native/package.json --output-dir packages/native/{args.outputDir} && node_modules/@smoothbricks/nx-plugin/../build-inputs/dist/bin/${HOST_TOOLS}/smoo-nx-build-inputs --manifest-path packages/native/crates/native-napi/Cargo.toml --dep-info aarch64-apple-darwin/${release === '' ? 'debug' : 'release'}/libnative_napi.d --output packages/native/{args.outputDir}`;
      expect(native['napi-arm64-macos']?.options).toMatchObject({
        cwd: '.',
        command: platformBuild(''),
        outputDir: '.cache/native-dev/darwin-arm64',
      });
      expect(native['napi-arm64-macos']?.configurations?.[RELEASE_CONFIGURATION]).toEqual({
        command: platformBuild(' --release'),
        outputDir: 'dist/native/darwin-arm64',
      });
      expect(native['napi-arm64-macos']?.outputs).toEqual(['{projectRoot}/{options.outputDir}/']);
      expect(native.build?.dependsOn).not.toContainEqual({ projects: [rootProject], target: 'cargo-test-build' });
      expectBuildNamesNoTestWork(native);
      for (const inferred of [root, runtime, wasm, native]) {
        expectNoSchedulerThrottle(inferred);
      }
    } finally {
      await workspace.cleanup();
    }
  });

  it('keeps root packages, nested workspaces and multiple owned crates in their own lint graph', async () => {
    const workspace = await createWorkspace();
    const declared: Record<string, TargetConfiguration> = {
      'cargo-lint': { dependsOn: ['...', 'prepare-check'] },
      lint: { dependsOn: ['cargo-lint', 'custom-check'] },
    };
    try {
      await workspace.write('package.json', '{"name":"outer-root"}\n');
      await workspace.write(
        'Cargo.toml',
        '[workspace]\nmembers = ["packages/group/crates/*"]\nexclude = ["nested"]\n\n[package]\nname = "host-core"\n',
      );
      await workspace.write(
        'packages/group/package.json',
        JSON.stringify({ name: 'group', nx: { targets: declared } }),
      );
      await workspace.write('packages/group/tsconfig.lib.json', '{}\n');
      await workspace.write('packages/group/crates/alpha/Cargo.toml', '[package]\nname = "alpha-core"\n');
      await workspace.write('packages/group/crates/beta/Cargo.toml', '[package]\nname = "beta-wasm"\n');
      await workspace.write('nested/package.json', '{"name":"inner-root"}\n');
      await workspace.write(
        'nested/Cargo.toml',
        '[workspace]\nmembers = ["modules/leaf"]\n\n[package]\nname = "inner-host"\n',
      );
      await workspace.write('nested/modules/leaf/package.json', '{"name":"inner-leaf-project"}\n');
      await workspace.write('nested/modules/leaf/Cargo.toml', '[package]\nname = "inner-leaf"\n');
      const inferred = await inferTargets(
        ['package.json', 'packages/group/package.json', 'nested/package.json', 'nested/modules/leaf/package.json'],
        undefined,
        workspace.context,
      );
      const projects = new Map(inferred.flatMap(([, result]) => Object.entries(result.projects ?? {})));
      const outer = projects.get('.')?.targets ?? {};
      const group = projects.get('packages/group')?.targets ?? {};
      const inner = projects.get('nested')?.targets ?? {};
      const leaf = projects.get('nested/modules/leaf')?.targets ?? {};
      // Each package owning Cargo crates lints only its own crates; workspace-anchored inputs
      // stay scoped to each package's crate closure instead of coupling the whole workspace.
      expect(outer['cargo-lint']?.options?.cwd).toBe('.');
      expect(String(outer['cargo-lint']?.options?.commands?.[1])).toContain('clippy -p host-core --all-targets');
      expect(group['cargo-lint']?.options?.cwd).toBe('.');
      expect(String(group['cargo-lint']?.options?.commands?.[1])).toContain(
        'clippy -p alpha-core -p beta-wasm --all-targets',
      );
      expect(group['cargo-lint']?.inputs).toEqual(
        expect.arrayContaining([
          '{workspaceRoot}/packages/group/crates/alpha/**/*',
          '{workspaceRoot}/packages/group/crates/beta/**/*',
        ]),
      );
      expect(group['cargo-lint']?.dependsOn).toContainEqual({ projects: ['outer-root'], target: 'cargo-fetch' });
      expect(group.build?.dependsOn).toEqual(['^build', 'tsc-js']);
      expect(outer['cargo-lint-host-core']).toBeUndefined();
      expect(inner['cargo-lint']?.options).toMatchObject({ cwd: 'nested' });
      expect(String(inner['cargo-lint']?.options?.commands?.[1])).toContain('clippy -p inner-host --all-targets');
      expect(inner['cargo-lint']?.inputs).toContain('{workspaceRoot}/nested/**/*');
      expect(inner['cargo-lint']?.inputs).not.toContain('{workspaceRoot}/packages/group/crates/alpha/**/*');
      expect(leaf['cargo-lint']?.options).toMatchObject({ cwd: 'nested' });
      expect(String(leaf['cargo-lint']?.options?.commands?.[1])).toContain('clippy -p inner-leaf --all-targets');
      expect(leaf['cargo-lint']?.inputs).toContain('{workspaceRoot}/nested/modules/leaf/**/*');
      expect(leaf['cargo-lint']?.dependsOn).toContainEqual({ projects: ['inner-root'], target: 'cargo-fetch' });
      expect(leaf['cargo-lint-inner-leaf']).toBeUndefined();
      expect(leaf['cargo-test-inner-leaf']?.options?.cwd).toBe('nested');
      expect(leaf['cargo-test-inner-leaf']?.dependsOn).toEqual([
        { projects: ['inner-root'], target: 'cargo-cross-test-crate-archive-inner-leaf-aarch64-apple-darwin' },
      ]);
      expect(resolveDeclaredOverInferred(group, declared, 'cargo-lint')).toMatchObject({
        executor: 'nx:run-commands',
        cache: true,
        outputs: [],
        dependsOn: [{ projects: ['outer-root'], target: 'cargo-fetch' }, 'prepare-check'],
      });
      expect(resolveDeclaredOverInferred(group, declared, 'lint')?.dependsOn).toEqual(['cargo-lint', 'custom-check']);
    } finally {
      await workspace.cleanup();
    }
  });

  it('keys every cached cargo target on the declared toolchain pin', async () => {
    const workspace = await createWorkspace();
    try {
      await writeCargoIdentityFixture(workspace);
      const targets = await inferProjectTargets(workspace, 'packages/ferris/package.json');
      const cached = cachedCargoTargets(targets);

      // Named, so a family that stops being cached — or a new one that starts —
      // shows up here rather than silently leaving the sweep below empty.
      expect(cached.map(([name]) => name).sort()).toEqual([
        'bench',
        'cargo-cross-test-crate-archive-ferris-core-aarch64-apple-darwin',
        'cargo-fetch',
        'cargo-lint',
        'cargo-lint-cross',
        // On the host's own triple the piece is the archive's run.
        'cargo-test-ferris-core',
        'mutation',
      ]);
      // An SDK or toolchain change must invalidate every one of them. The pin
      // is the only thing in the identity that can see one, and it is declared
      // at both fleet locations because a fileset matching nothing is free.
      for (const [name, target] of cached) {
        const declared = (target.inputs ?? []).filter(
          (input) => typeof input === 'string' && input.endsWith('devenv.lock'),
        );
        expect([name, declared]).toEqual([
          name,
          ['{workspaceRoot}/devenv.lock', '{workspaceRoot}/tooling/direnv/devenv.lock'],
        ]);
      }
    } finally {
      await workspace.cleanup();
    }
  });

  // The name a repository's declaration uses to reach the identity stands for exactly what inference attaches, and
  // every cached cargo input list carries it: the cross archive and the lints as much as the host archive. One entry
  // is a runtime input, which no fileset assertion would see go missing.
  it('names the whole toolchain identity as cargoToolchain and carries it on every cached cargo target', async () => {
    const workspace = await createWorkspace();
    try {
      await writeCargoIdentityFixture(workspace);
      const identity = cargoToolchainInputs();
      expect(identity.some((entry) => typeof entry === 'object')).toBe(true);
      const project = await inferProject(workspace, 'packages/ferris/package.json');
      expect(project?.namedInputs?.[CARGO_TOOLCHAIN_NAMED_INPUT]).toEqual(identity);
      const cached = cachedCargoTargets(project?.targets ?? {});
      expect(cached.length).toBeGreaterThan(0);
      for (const [name, target] of cached) {
        expect({ name, inputs: target.inputs }).toMatchObject({ inputs: expect.arrayContaining(identity) });
      }
    } finally {
      await workspace.cleanup();
    }
  });

  it('names the canonical toolchain for a declared-only Cargo fixture producer', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'packages/fixture/package.json',
        JSON.stringify({
          name: 'fixture',
          nx: {
            targets: {
              'cargo-stream-archive': {
                executor: 'nx:run-commands',
                cache: true,
                inputs: [CARGO_TOOLCHAIN_NAMED_INPUT],
                options: { command: 'cargo nextest archive --manifest-path test-fixtures/Cargo.toml' },
              },
            },
          },
        }),
      );
      const project = await inferProject(workspace, 'packages/fixture/package.json');
      expect(project?.namedInputs?.[CARGO_TOOLCHAIN_NAMED_INPUT]).toEqual(cargoToolchainInputs());
      expect(project?.targets?.['cargo-test-build']).toBeUndefined();
    } finally {
      await workspace.cleanup();
    }
  });

  it('hashes a declared native test from its resolved options cwd', async () => {
    const workspace = await createWorkspace();
    const root = workspace.context.workspaceRoot;
    const project = 'packages/ferris';
    try {
      await writeCargoIdentityFixture(workspace);
      await workspace.write(
        `${project}/package.json`,
        JSON.stringify({
          name: 'ferris',
          nx: {
            targets: {
              'native-attachment': {
                executor: '@smoothbricks/nx-plugin:bounded-exec',
                options: { cwd: '{projectRoot}/src', nativeTest: { cargoArgs: ['-p', 'ferris-core'] } },
              },
            },
          },
        }),
      );
      await mkdir(join(root, project, 'src'));
      const targets = await inferProjectTargets(workspace, `${project}/package.json`);
      const versions = targets['native-attachment']?.inputs?.find(
        (input) => typeof input === 'object' && 'runtime' in input && input.runtime.includes('cargo nextest --version'),
      );
      if (typeof versions !== 'object' || !('runtime' in versions))
        throw new Error('missing native Cargo version input');
      await mkdir(join(root, 'node_modules/@smoothbricks'), { recursive: true });
      await symlink(fileURLToPath(new URL('..', import.meta.url)), join(root, 'node_modules/@smoothbricks/nx-plugin'));
      expect(await runtimeInputValue(versions.runtime, root)).toMatch(/cargo-nextest/);
    } finally {
      await workspace.cleanup();
    }
  });
  // Without an `externalDependencies` input Nx keys a task whose executor is
  // not an `@nx/` one on every package in the lockfile, so a lockfile-only
  // commit re-ran every cargo verdict (measured in a consumer: every cargo-test-*
  // runner and the test build re-keyed on a one-integrity bun.lock edit). Here
  // the plugin is this repository's workspace project, which Nx refuses as an
  // external dependency, so each target names no npm package: its lockfile reach is one Cargo.lock scope node.
  it('keys every cached cargo target on the npm packages it runs, not the lockfile', async () => {
    const workspace = await createWorkspace();
    try {
      await writeCargoIdentityFixture(workspace);
      const targets = await inferProjectTargets(workspace, 'packages/ferris/package.json');
      const cached = cachedCargoTargets(targets);
      expect(cached.length).toBeGreaterThan(0);
      for (const [name, target] of cached) {
        const named = (target.inputs ?? []).filter(
          (input) => typeof input === 'object' && 'externalDependencies' in input && !isCargoLockInput(input),
        );
        expect([name, named]).toEqual([name, [{ externalDependencies: [] }]]);
        // The lockfile reaches each target through exactly one input: the Cargo.lock
        // scope node it names, or the closure input that names it.
        const lockReaches = (target.inputs ?? []).filter(
          (input) => input === CARGO_CLOSURE_INPUT || isCargoLockInput(input),
        );
        expect([name, lockReaches.length]).toEqual([name, 1]);
      }
    } finally {
      await workspace.cleanup();
    }
  });

  it('names the installed plugin for a cargo target that runs its executor or files, and nothing for cargo alone', () => {
    const plugin = 'node_modules/.bun/@smoothbricks+nx-plugin@0.4.26/node_modules/@smoothbricks/nx-plugin';
    const runner = { executor: '@smoothbricks/nx-plugin:bounded-exec' };
    const build = `cargo --frozen nextest list --workspace --list-type binaries-only --tool-config-file "smoo:$PWD/${plugin}/nextest.toml"`;
    const clippy = CARGO_LINT_CLIPPY_COMMAND;
    expect(cargoCommandNpmPackages(runner, 'cargo --frozen nextest run', true)).toEqual(['@smoothbricks/nx-plugin']);
    expect(cargoCommandNpmPackages({ executor: 'nx:run-commands' }, build, true)).toEqual(['@smoothbricks/nx-plugin']);
    expect(cargoCommandNpmPackages({ executor: 'nx:run-commands' }, clippy, true)).toEqual([]);
    expect(cargoCommandNpmPackages(runner, build, false)).toEqual([]);
  });

  it('names itself an external dependency only where it is no project of the workspace, however its code was loaded', async () => {
    const base = await realpath(await mkdtemp(join(tmpdir(), 'plugin-installed-')));
    try {
      // The repository that develops the plugin: its own link resolves into the workspace, outside node_modules.
      const developing = join(base, 'developing');
      await mkdir(join(developing, 'packages/nx-plugin'), { recursive: true });
      await mkdir(join(developing, 'node_modules/@smoothbricks'), { recursive: true });
      await symlink('../../packages/nx-plugin', join(developing, 'node_modules/@smoothbricks/nx-plugin'));
      expect(pluginInstalledIn(developing, true)).toBe(false);
      // A consumer: the link resolves into Bun's store, or to another checkout.
      const consumer = join(base, 'consumer');
      const store = join(
        consumer,
        'node_modules/.bun/@smoothbricks+nx-plugin@0.5.7/node_modules/@smoothbricks/nx-plugin',
      );
      await mkdir(store, { recursive: true });
      await mkdir(join(consumer, 'node_modules/@smoothbricks'), { recursive: true });
      await symlink(store, join(consumer, 'node_modules/@smoothbricks/nx-plugin'));
      expect(pluginInstalledIn(consumer, true)).toBe(true);
      const linking = join(base, 'linking');
      await mkdir(join(linking, 'node_modules/@smoothbricks'), { recursive: true });
      await symlink(join(developing, 'packages/nx-plugin'), join(linking, 'node_modules/@smoothbricks/nx-plugin'));
      expect(pluginInstalledIn(linking, true)).toBe(true);
      // Code loaded from no node_modules path keeps the earlier rule: not installed.
      expect(pluginInstalledIn(join(base, 'unloaded'), false)).toBe(false);
    } finally {
      await rm(base, { recursive: true, force: true });
    }
  });

  // The property that decides whether Rust can ever use a shared cache. A cargo
  // target's identity used to include a dump of the ambient cargo environment,
  // whose values are absolute `/nix/store/…` and per-checkout devenv state
  // paths: no two machines agreed, and the same target hashed differently in a
  // bare shell and inside a devenv profile, which made the pre-push
  // cross-compile probe unsatisfiable by construction.
  //
  // A Nix store object is the one absolute path that is portable: it is named by the hash of everything it was
  // built from, so one shell names the same object on every machine of a platform, bare or in a profile (the
  // programs input of cargo-toolchain-paths.ts yields only these). Any other absolute path in a value is a machine's.
  //
  // The runtime value AND its command declaration must be portable: Nx also
  // hashes the owning project's target configuration.
  it('hashes no machine-local value into a cached cargo target', async () => {
    const workspace = await createWorkspace();
    try {
      await writeCargoIdentityFixture(workspace);
      const targets = await inferProjectTargets(workspace, 'packages/ferris/package.json');
      // Installed the way a consumer links it, so the inputs find the wrapper they name. After
      // inference, whose fixture walk would follow the link.
      await mkdir(join(workspace.context.workspaceRoot, 'node_modules/@smoothbricks'), { recursive: true });
      await symlink(
        fileURLToPath(new URL('..', import.meta.url)),
        join(workspace.context.workspaceRoot, 'node_modules/@smoothbricks/nx-plugin'),
      );
      const offenders: string[] = [];
      const values = new Map<string, Promise<string>>();
      for (const [name, target] of cachedCargoTargets(targets)) {
        for (const input of target.inputs ?? []) {
          if (typeof input === 'string') {
            if (!WORKSPACE_ANCHORED_INPUT.test(input)) offenders.push(`${name}: fileset ${input}`);
            continue;
          }
          if ('env' in input && input.env !== 'CARGO_BUILD_TARGET' && input.env !== 'NEXTEST_PROFILE') {
            offenders.push(`${name}: environment input ${String(input.env)}`);
          }
          if (!('runtime' in input)) continue;
          if (input.runtime.includes(fileURLToPath(new URL('..', import.meta.url)))) {
            offenders.push(`${name}: runtime command names the plugin checkout`);
          }
          const pending =
            values.get(input.runtime) ?? runtimeInputValue(input.runtime, workspace.context.workspaceRoot);
          values.set(input.runtime, pending);
          const value = (await pending).replaceAll(STORE_OBJECT, '');
          const rooted = PATH_OUTSIDE_WORKSPACE.exec(value);
          if (rooted) offenders.push(`${name}: runtime input yields ${rooted[0].trim()} — from ${input.runtime}`);
        }
      }
      expect(offenders).toEqual([]);
    } finally {
      await workspace.cleanup();
    }
  });

  // A consumer links the plugin from a checkout of its own, outside the
  // workspace, and its forks sit at different depths. Nx hashes a project's
  // configuration into every task of that project and of its dependents, so
  // the configuration must not know how deep the workspace is: measured, a
  // `../` count in the tool config path re-keyed 118 tasks of a fork of a warm
  // main.
  it('infers byte-identical cargo targets for a workspace at any depth', async () => {
    const parent = await realpath(await mkdtemp(join(tmpdir(), 'smoothbricks-nx-plugin-depth-')));
    const plugin = fileURLToPath(new URL('..', import.meta.url));
    const pluginNextestConfig = await readFile(join(plugin, 'nextest.toml'), 'utf8');
    try {
      const inferred: string[] = [];
      for (const dir of [parent, join(parent, 'a/b/c')]) {
        await mkdir(dir, { recursive: true });
        const workspace = await createWorkspace(dir);
        const root = workspace.context.workspaceRoot;
        await writeCargoIdentityFixture(workspace);
        const project = await inferProject(workspace, 'packages/ferris/package.json');
        // Installed the way a consumer links it: a checkout outside the
        // workspace. After inference, whose fixture walk would follow it.
        await mkdir(join(root, 'node_modules/@smoothbricks'), { recursive: true });
        await symlink(plugin, join(root, 'node_modules/@smoothbricks/nx-plugin'));
        // Stable is not enough: from where each command runs, the spelling
        // must name the config the plugin ships.
        const configured: string[] = [];
        for (const [name, target] of cachedCargoTargets(project?.targets ?? {})) {
          const named = /--tool-config-file "smoo:\$PWD\/([^"]+)"/.exec(String(target.options?.command));
          if (!named?.[1]) continue;
          configured.push(name);
          const config = await readFile(join(root, String(target.options?.cwd), named[1]), 'utf8');
          expect([name, config]).toEqual([name, pluginNextestConfig]);
        }
        expect(configured.sort()).toEqual([
          'cargo-cross-test-crate-archive-ferris-core-aarch64-apple-darwin',
          'cargo-test-ferris-core',
        ]);
        inferred.push(JSON.stringify(project, null, 2));
      }
      expect(inferred[1]).toBe(inferred[0]);
    } finally {
      await rm(parent, { recursive: true, force: true });
    }
  });

  it('scopes each per-crate cargo-test command to exactly one package', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/ferris/package.json', '{"name":"ferris"}\n');
      await workspace.write(
        'packages/ferris/Cargo.toml',
        '[workspace]\nmembers = ["crates/ferris-core", "crates/ferris-wasm"]\n',
      );
      await workspace.write('packages/ferris/crates/ferris-core/Cargo.toml', '[package]\nname = "ferris-core"\n');
      await workspace.write('packages/ferris/crates/ferris-wasm/Cargo.toml', '[package]\nname = "ferris-wasm"\n');

      const targets = await inferProjectTargets(workspace, 'packages/ferris/package.json');

      for (const crate of ['ferris-core', 'ferris-wasm']) {
        // Each piece runs its own package's archive, built by exactly that package's `--package`.
        expect(targets[`cargo-test-${crate}`]?.dependsOn).toEqual([
          `cargo-cross-test-crate-archive-${crate}-aarch64-apple-darwin`,
        ]);
        expect(nativeSelection(targets[`cargo-test-${crate}`])).toContain(`-E 'package(${crate})'`);
        expect(
          String(targets[`cargo-cross-test-crate-archive-${crate}-aarch64-apple-darwin`]?.options?.command),
        ).toContain(`nextest archive --package ${crate} --target aarch64-apple-darwin`);
      }
      expect(targets['cargo-test']?.dependsOn).toEqual(['cargo-test-ferris-core', 'cargo-test-ferris-wasm']);
    } finally {
      await workspace.cleanup();
    }
  });

  it('infers a cached Cargo Wasm build directly from crate metadata', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/git-do/package.json', '{"name":"git-do"}\n');
      await workspace.write(
        'packages/git-do/crates/git-do/Cargo.toml',
        [
          '[package]',
          'name = "git-do"',
          '',
          '[lib]',
          'name = "gitoxide_engine"',
          'crate-type = ["cdylib", "rlib"]',
          '',
          '[package.metadata.smoothbricks.wasm-bindgen]',
          'targets = ["nodejs", "web"]',
          'out-dir = "generated/wasm"',
          '',
        ].join('\n'),
      );
      await workspace.write('packages/git-do/tsconfig.lib.json', '{"compilerOptions":{"outDir":"dist"}}\n');

      const targets = await inferProjectTargets(workspace, 'packages/git-do/package.json');

      // A release bumps package.json and the lockfile before it builds; neither
      // is part of a wasm artifact, so neither may be an input.
      expect(targets['cargo-wasm']?.inputs).not.toContain('{projectRoot}/package.json');
      expect(targets['cargo-wasm']?.inputs).not.toContain('{workspaceRoot}/bun.lock');
      expect(targets['cargo-wasm']).toMatchObject({
        executor: 'nx:run-commands',
        cache: true,
        dependsOn: ['cargo-fetch', '^build'],
        inputs: expect.arrayContaining(['{projectRoot}/**/*.rs', '{projectRoot}/**/Cargo.toml']),
        // One declaration for both profiles: Nx reads it against the options of the run's configuration.
        outputs: ['{projectRoot}/{options.outputDir}/'],
        options: {
          command: [
            'cargo --frozen build --target wasm32-unknown-unknown --manifest-path crates/git-do/Cargo.toml',
            'wasm-bindgen --target nodejs --out-dir {args.outputDir}/node crates/git-do/target/wasm32-unknown-unknown/debug/gitoxide_engine.wasm',
            'wasm-bindgen --target web --out-dir {args.outputDir}/web crates/git-do/target/wasm32-unknown-unknown/debug/gitoxide_engine.wasm',
          ].join(' && '),
          cwd: 'packages/git-do',
          // A dev build never writes where the package ships; only the release configuration writes the crate's `out-dir`.
          outputDir: '.cache/wasm-dev',
        },
      });
      // No workspace claims the crate, so cargo's default target dir is the one
      // beside its own manifest, and the release configuration reads the
      // release artifact from it.
      expect(targets['cargo-wasm']?.options?.commands).toBeUndefined();
      expect(targets['cargo-wasm']?.configurations?.[RELEASE_CONFIGURATION]).toEqual({
        command: [
          'cargo --frozen build --release --target wasm32-unknown-unknown --manifest-path crates/git-do/Cargo.toml',
          'wasm-bindgen --target nodejs --out-dir {args.outputDir}/node crates/git-do/target/wasm32-unknown-unknown/release/gitoxide_engine.wasm',
          'wasm-bindgen --target web --out-dir {args.outputDir}/web crates/git-do/target/wasm32-unknown-unknown/release/gitoxide_engine.wasm',
        ].join(' && '),
        outputDir: 'generated/wasm',
      });
      // A wasm-bindgen crate in a nested Cargo workspace still needs its locked
      // graph downloaded, and the project root is not a member of it, so the
      // fetch names the crate manifest instead of relying on cwd.
      expect(targets['cargo-fetch']?.options).toEqual({
        commands: ['cargo fetch --locked --manifest-path crates/git-do/Cargo.toml'],
        cwd: 'packages/git-do',
      });
      expect(targets['tsc-js']?.dependsOn).toEqual(['^*-js', 'cargo-wasm']);
      expect(targets.typecheck?.dependsOn).toEqual(['tsc-js']);
      expect(targets.build?.dependsOn).toEqual(['^build', 'cargo-wasm', 'tsc-js']);
      // A nested crate manifest is enough for output inference, but not for
      // workspace-wide cargo-test/lint policy.
      expect(targets['cargo-test']).toBeUndefined();
      expect(targets['cargo-lint']).toBeUndefined();
      expectNoSchedulerThrottle(targets);
      expectNoOverlappingOutputs(workspace.context.workspaceRoot, 'packages/git-do', targets);
      expectBuildNamesNoTestWork(targets);
      // Build work states its kind beside the producer marker; typecheck is neither build nor test.
      expect(targets['cargo-wasm']?.metadata).toEqual({ ...CARGO_PRODUCER_METADATA, smooTaskKind: 'build' });
      expect(targets['tsc-js']?.metadata).toEqual({ smooTaskKind: 'build' });
      expect(targets.build?.metadata).toEqual({ smooTaskKind: 'build' });
      expect(targets.typecheck?.metadata).toBeUndefined();
    } finally {
      await workspace.cleanup();
    }
  });

  it('infers disjoint host and release targets from canonical N-API metadata', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'packages/cowshed/package.json',
        JSON.stringify({
          name: 'cowshed',
          scripts: { test: 'nx run cowshed:test --outputStyle=stream' },
          nx: {
            targets: {
              'cli-arm64-macos': { executor: 'nx:run-commands', options: { command: 'true' } },
              'cli-x64-linux': { executor: 'nx:run-commands', options: { command: 'true' } },
            },
          },
          napi: {
            binaryName: 'cowshed',
            targets: [
              'aarch64-apple-darwin',
              'x86_64-apple-darwin',
              'aarch64-unknown-linux-gnu',
              'x86_64-unknown-linux-gnu',
            ],
          },
        }),
      );
      await workspace.write('packages/cowshed/Cargo.toml', '[workspace]\nmembers = ["crates/cowshed-napi"]\n');
      await workspace.write(
        'packages/cowshed/crates/cowshed-napi/Cargo.toml',
        '[package]\nname = "cowshed-napi"\n\n[lib]\ncrate-type = ["cdylib"]\n',
      );
      await workspace.write(
        'packages/cowshed/tsconfig.lib.json',
        '{"compilerOptions":{"outDir":"dist/ts","tsBuildInfoFile":"dist/ts/tsconfig.lib.tsbuildinfo"}}\n',
      );
      await workspace.write('packages/cowshed/src/native.test.ts', 'export {};\n');

      const targets = await inferProjectTargets(workspace, 'packages/cowshed/package.json');

      expect(targets['cargo-wasm']).toBeUndefined();
      expect(targets['tsc-js']?.outputs).toEqual(['{projectRoot}/dist/ts/']);
      // This fixture declares all four supported triples, so on EVERY supported
      // runner the host's own triple is present and native: the host provider is
      // that platform target and `cargo-napi` is never inferred. Tying the native
      // regime to `-macos` asserted a macOS-only model and failed on Linux with
      // zero host providers found. The dedicated `cargo-napi` regime is covered
      // below against a platform no declared triple can serve, which reaches it
      // on every runner instead of only on Linux.
      const hostOs = process.platform === 'darwin' ? 'macos' : process.platform === 'linux' ? 'linux' : null;
      const hostArch = process.arch === 'arm64' ? 'arm64' : process.arch === 'x64' ? 'x64' : null;
      const hostSuffix = hostOs !== null && hostArch !== null ? `-${hostArch}-${hostOs}` : null;
      expect(hostSuffix).not.toBeNull();
      expect(targets[`napi${hostSuffix}`]).toBeDefined();
      expect(targets['cargo-napi']).toBeUndefined();

      // A host no declared triple serves infers the dedicated host build. Here the host is darwin-arm64 and the
      // package declares Linux addons alone.
      const linuxOnly = await readFile(join(workspace.context.workspaceRoot, 'packages/cowshed/package.json'), 'utf8');
      const manifest: unknown = JSON.parse(linuxOnly);
      if (!isRecord(manifest) || !isRecord(manifest.napi))
        throw new Error('the cowshed fixture manifest declares no napi block');
      manifest.napi.targets = ['aarch64-unknown-linux-gnu', 'x86_64-unknown-linux-gnu'];
      await workspace.write('packages/cowshed/package.json', JSON.stringify(manifest));
      const unservedHostTargets = await inferProjectTargets(
        workspace,
        'packages/cowshed/package.json',
        createNodesV2ForPlatform('darwin', 'arm64'),
      );
      const buildInputs =
        '../../node_modules/@smoothbricks/nx-plugin/../build-inputs/dist/bin/darwin-arm64/smoo-nx-build-inputs';
      expect(unservedHostTargets['cargo-napi']).toMatchObject({
        executor: 'nx:run-commands',
        cache: true,
        // The dedicated host build consumes only its dependencies' outputs; it is
        // not ordered behind the test compile.
        dependsOn: ['^build'],
        outputs: ['{projectRoot}/{options.outputDir}/'],
        options: {
          cwd: 'packages/cowshed',
          command: `napi build --platform --no-js --dts cowshed.napi.d.ts --manifest-path crates/cowshed-napi/Cargo.toml --package cowshed-napi --package-json-path package.json --output-dir {args.outputDir} && ${buildInputs} --manifest-path crates/cowshed-napi/Cargo.toml --dep-info debug/libcowshed_napi.d --output {args.outputDir}`,
          // A local build never writes where the package ships its addon.
          outputDir: '.cache/native-dev/host',
        },
        configurations: {
          [RELEASE_CONFIGURATION]: {
            command: `napi build --release --platform --no-js --dts cowshed.napi.d.ts --manifest-path crates/cowshed-napi/Cargo.toml --package cowshed-napi --package-json-path package.json --output-dir {args.outputDir} && ${buildInputs} --manifest-path crates/cowshed-napi/Cargo.toml --dep-info release/libcowshed_napi.d --output {args.outputDir}`,
            outputDir: 'dist/native/host',
          },
        },
      });
      expect(unservedHostTargets.build?.dependsOn).toEqual([
        '^build',
        'cargo-napi',
        'cli-native',
        'napi-native',
        'tsc-js',
        'cli-arm64-macos',
      ]);
      // The host's own builds, picked by the same suffix rule as the platform binaries: the declared CLI build, and the
      // dedicated host addon build where no declared triple is this machine's. Neither states outputs of its own.
      expect(unservedHostTargets['cli-native']).toEqual({
        executor: 'nx:noop',
        cache: false,
        outputs: [],
        dependsOn: ['cli-arm64-macos'],
        configurations: { production: {} },
        metadata: { smooTaskKind: 'build' },
      });
      expect(unservedHostTargets['napi-native']).toEqual({
        executor: 'nx:noop',
        cache: false,
        outputs: [],
        dependsOn: ['cargo-napi'],
        configurations: { production: {} },
        metadata: { smooTaskKind: 'build' },
      });
      // It runs the build-inputs binary its native dependency builds for this host: a tool, not an embedded output.
      expect(unservedHostTargets['cargo-napi']?.metadata).toEqual({
        ...CARGO_PRODUCER_METADATA,
        smooTaskKind: 'build',
        executes: [
          expect.stringMatching(/^node_modules\/@smoothbricks\/build-inputs\/dist\/bin\/[^/]+\/smoo-nx-build-inputs$/),
        ],
      });
      //#region smoo/nx-plugin!n/debug-addon-staging
      expect(unservedHostTargets['napi-debug']).toMatchObject({
        executor: 'nx:run-commands',
        cache: true,
        dependsOn: ['^build'],
        outputs: ['{projectRoot}/.cache/native-debug/'],
        options: {
          cwd: 'packages/cowshed',
          command:
            'napi build --platform --no-js --dts cowshed.napi.d.ts --manifest-path crates/cowshed-napi/Cargo.toml --package cowshed-napi --package-json-path package.json --output-dir .cache/native-debug',
        },
      });
      //#endregion smoo/nx-plugin!n/debug-addon-staging
      expectNoOverlappingOutputs(workspace.context.workspaceRoot, 'packages/cowshed', unservedHostTargets);
      // A platform no scriptc platform covers has no build-inputs executable for the napi commands to run.
      const unservedFailure = await inferProjectTargets(
        workspace,
        'packages/cowshed/package.json',
        createNodesV2ForPlatform('win32', 'x64'),
      ).then(
        () => undefined,
        (error: unknown) => error,
      );
      if (!(unservedFailure instanceof AggregateCreateNodesError)) {
        throw new Error(`expected AggregateCreateNodesError, got ${String(unservedFailure)}`);
      }
      expect(unservedFailure.errors[0]?.[1]?.message).toMatch(
        /ships smoo-nx-build-inputs for darwin-arm64, darwin-x64, linux-arm64 and linux-x64 only/,
      );
      await workspace.write('packages/cowshed/package.json', linuxOnly);
      expect(targets['napi-arm64-macos']?.outputs).toEqual(['{projectRoot}/{options.outputDir}/']);
      expect(targets['napi-arm64-macos']?.options?.outputDir).toBe('.cache/native-dev/darwin-arm64');
      // Every local build compiles dev into its own directory; only the release configuration ships. The command
      // reads that directory from the option the declared output reads.
      const darwinArm64Build = (release: string): string =>
        `./node_modules/.bin/napi build${release} --platform --no-js --dts cowshed.darwin-arm64.d.ts --target aarch64-apple-darwin --manifest-path crates/cowshed-napi/Cargo.toml --package cowshed-napi --package-json-path package.json --output-dir {args.outputDir} && ../../node_modules/@smoothbricks/nx-plugin/../build-inputs/dist/bin/${HOST_TOOLS}/smoo-nx-build-inputs --manifest-path crates/cowshed-napi/Cargo.toml --dep-info aarch64-apple-darwin/${release === '' ? 'debug' : 'release'}/libcowshed_napi.d --output {args.outputDir}`;
      expect(targets['napi-arm64-macos']?.options).toMatchObject({ command: darwinArm64Build('') });
      expect(targets['napi-arm64-macos']?.configurations?.[RELEASE_CONFIGURATION]).toEqual({
        command: darwinArm64Build(' --release'),
        outputDir: 'dist/native/darwin-arm64',
      });
      expect(targets['napi-arm64-macos']?.options?.env).toBeUndefined();
      // No cargo-test-build edge here, on ANY host: the platform build consumes
      // nothing from it, and a platform target's dependency closure may only reach
      // its own family (`validatePlatformTargetDependencies`).
      expect(targets['napi-arm64-macos']?.dependsOn).toBeUndefined();
      // Every host infers the SAME Linux addon target: devenv's zig through the
      // cargo-zigbuild executor, glibc pinned by the triple suffix. There is no
      // native-versus-cross branch to diverge on, so forcing a Linux host and a
      // macOS host must yield byte-identical Linux targets, and neither may
      // carry a compiler environment or a toolchain prerequisite.
      const linuxX64Targets = await inferProjectTargets(
        workspace,
        'packages/cowshed/package.json',
        createNodesV2ForPlatform('linux', 'x64'),
      );
      const darwinArm64Targets = await inferProjectTargets(
        workspace,
        'packages/cowshed/package.json',
        createNodesV2ForPlatform('darwin', 'arm64'),
      );
      expect(darwinArm64Targets['napi-x64-linux']).toMatchObject({
        executor: '@smoothbricks/nx-plugin:cargo-zigbuild',
        cache: true,
        // The executor takes no `outputDir`, so each profile states its destination in the executor's `output` file
        // and the declared output reads the directory holding it from there, beside the build-input record.
        outputs: ['{options.output}/../'],
        options: {
          target: 'x86_64-unknown-linux-gnu.2.17',
          manifestPath: 'packages/cowshed/crates/cowshed-napi/Cargo.toml',
          package: 'cowshed-napi',
          output: '{projectRoot}/.cache/native-dev/linux-x64-gnu/cowshed.linux-x64-gnu.node',
        },
        configurations: {
          [RELEASE_CONFIGURATION]: {
            release: true,
            output: '{projectRoot}/dist/native/linux-x64-gnu/cowshed.linux-x64-gnu.node',
          },
        },
      });
      expect(darwinArm64Targets['napi-arm64-linux']?.options).toMatchObject({
        target: 'aarch64-unknown-linux-gnu.2.17',
        output: '{projectRoot}/.cache/native-dev/linux-arm64-gnu/cowshed.linux-arm64-gnu.node',
      });
      for (const suffix of ['arm64-linux', 'x64-linux']) {
        expect(linuxX64Targets[`napi-${suffix}`]).toEqual(darwinArm64Targets[`napi-${suffix}`]);
        expect(darwinArm64Targets[`napi-${suffix}`]?.dependsOn).toBeUndefined();
      }
      for (const inferred of [linuxX64Targets, darwinArm64Targets]) {
        expect(Object.keys(inferred).filter((name) => name.startsWith('napi-toolchain-'))).toEqual([]);
        expect(inferred['napi-debug']?.options?.env).toBeUndefined();
        expectNoOverlappingOutputs(workspace.context.workspaceRoot, 'packages/cowshed', inferred);
        for (const suffix of ['arm64-macos', 'x64-macos']) {
          expect(inferred[`napi-${suffix}`]?.options?.command).toContain('napi build');
          expect(inferred[`napi-${suffix}`]?.options?.env).toBeUndefined();
        }
      }
      // The aggregate build pulls in exactly the inferring host's
      // platform-suffixed targets (publish still owns foreign platforms), and
      // no test work at all: the test build and every RUNNER are reached through `test`. Both hosts are asserted here so the
      // expectation does not depend on which machine runs the suite: the
      // previous form read `process.platform`, and the macOS answer was the only
      // one anyone checked.
      for (const [inferred, hostSuffix] of [
        [linuxX64Targets, '-x64-linux'],
        [darwinArm64Targets, '-arm64-macos'],
      ] as const) {
        const hostNapiTargets = [
          'cli-arm64-macos',
          'cli-x64-linux',
          'napi-arm64-macos',
          'napi-x64-macos',
          'napi-arm64-linux',
          'napi-x64-linux',
        ]
          .filter((name) => name.endsWith(hostSuffix))
          .sort();
        expect(hostNapiTargets.length).toBeGreaterThan(0);
        // `cli-native` and `napi-native` pick the host's own builds, and their family name `-native` joins them to
        // `build`: the declared CLI build, and the addon platform target this machine runs.
        expect(inferred['cli-native']?.dependsOn).toEqual([`cli${hostSuffix}`]);
        expect(inferred['napi-native']?.dependsOn).toEqual([`napi${hostSuffix}`]);
        //#region smoo/nx-plugin!n/debug-addon-staging
        const producer = `napi${hostSuffix}`;
        const fileName = hostSuffix === '-x64-linux' ? 'cowshed.linux-x64-gnu.node' : 'cowshed.darwin-arm64.node';
        const developmentDir = hostSuffix === '-x64-linux' ? 'linux-x64-gnu' : 'darwin-arm64';
        const source = `packages/cowshed/.cache/native-dev/${developmentDir}/${fileName}`;
        expect(inferred['napi-debug']).toMatchObject({
          cache: true,
          inputs: [{ externalDependencies: [] }, { dependentTasksOutputFiles: source, transitive: false }],
          outputs: [`{projectRoot}/.cache/native-debug/${fileName}`],
        });
        const graph: ProjectGraph = {
          nodes: { cowshed: { name: 'cowshed', type: 'lib', data: { root: 'packages/cowshed', targets: inferred } } },
          dependencies: {},
        };
        const debug = 'cowshed:napi-debug';
        const development = `cowshed:${producer}`;
        const shipping = `${development}:${RELEASE_CONFIGURATION}`;
        const local = createTaskGraph(graph, {}, ['cowshed'], ['napi-native', 'napi-debug'], undefined, {});
        expect(findCycles(local)).toBeNull();
        expect(local.dependencies[debug]?.map((edge) => edge.id)).toEqual([development]);
        expect(local.dependencies['cowshed:napi-native']?.map((edge) => edge.id)).toEqual([development]);
        expect(local.tasks[shipping]).toBeUndefined();
        const mixed = createTaskGraph(graph, {}, ['cowshed'], ['napi-native', 'napi-debug'], RELEASE_CONFIGURATION, {});
        expect(findCycles(mixed)).toBeNull();
        expect(mixed.dependencies[debug]?.map((edge) => edge.id)).toEqual([development]);
        expect(mixed.dependencies[`cowshed:napi-native:${RELEASE_CONFIGURATION}`]?.map((edge) => edge.id)).toEqual([
          shipping,
        ]);
        //#endregion smoo/nx-plugin!n/debug-addon-staging
        expect(inferred.build?.dependsOn).toEqual([
          '^build',
          'cli-native',
          'napi-native',
          'tsc-js',
          ...hostNapiTargets,
        ]);
        // Crate `cowshed-napi` names its bounded runner `cargo-test-cowshed-napi`;
        // the retired `*-napi` output-family glob matched it on suffix alone and
        // put the whole cargo test suite inside `nx run-many -t build`.
        expect(inferred['cargo-test-cowshed-napi']).toBeDefined();
        expectBuildNamesNoTestWork(inferred);
        for (const dependency of inferred.build?.dependsOn ?? []) {
          if (typeof dependency === 'string' && /-(?:arm64|x64)-(?:macos|linux)$/.test(dependency)) {
            expect(dependency.endsWith(hostSuffix)).toBe(true);
          }
        }
      }
      // A host with no declared CLI build gets no `cli-native`; its addon aggregate still finds this platform's target.
      const linuxArm64Targets = await inferProjectTargets(
        workspace,
        'packages/cowshed/package.json',
        createNodesV2ForPlatform('linux', 'arm64'),
      );
      expect(linuxArm64Targets['cli-native']).toBeUndefined();
      expect(linuxArm64Targets['napi-native']?.dependsOn).toEqual(['napi-arm64-linux']);
      expect(linuxArm64Targets.build?.dependsOn).toEqual(['^build', 'napi-native', 'tsc-js', 'napi-arm64-linux']);
      expect(targets['cargo-test']?.dependsOn).toEqual(['cargo-test-cowshed-napi']);
      expect(targets['cargo-test-cowshed-napi']?.dependsOn).toEqual([
        'cargo-cross-test-crate-archive-cowshed-napi-aarch64-apple-darwin',
      ]);
      expect(
        String(targets['cargo-cross-test-crate-archive-cowshed-napi-aarch64-apple-darwin']?.options?.command),
      ).toContain('nextest archive --package cowshed-napi');
      expect(targets['napi-test']).toMatchObject({
        executor: '@smoothbricks/nx-plugin:bounded-exec',
        cache: true,
        dependsOn: ['cargo-test', 'napi-debug', 'tsc-js', '^build'],
        options: {
          command: 'bun test --config=../bunfig.toml --timeout=0 native.test.ts',
          cwd: 'packages/cowshed/src',
          env: { NAPI_DEBUG_ADDON: '1' },
          idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          killAfterMs: 10000,
        },
      });
      expectNoSchedulerThrottle(targets);
      await workspace.write('packages/cowshed/bunfig.napi-test.toml', '[test]\n');
      const targetsWithDedicatedBunfig = await inferProjectTargets(workspace, 'packages/cowshed/package.json');
      expect(targetsWithDedicatedBunfig['napi-test']?.options?.command).toBe(
        'bun test --config=../bunfig.napi-test.toml --timeout=0 native.test.ts',
      );
    } finally {
      await workspace.cleanup();
    }
  });

  it('keeps an explicit package-local cargo-wasm target singular and feeding the aggregate build', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'packages/columine/package.json',
        JSON.stringify({
          name: 'columine',
          nx: {
            targets: {
              'cargo-wasm': { executor: 'nx:run-commands', outputs: ['{projectRoot}/dist/**/*.wasm'] },
            },
          },
        }),
      );
      await workspace.write(
        'packages/columine/Cargo.toml',
        '[workspace]\nmembers = ["crates/columine-wasm"]\n\n[profile.wasm-release]\ninherits = "release"\n',
      );
      await workspace.write(
        'packages/columine/crates/columine-wasm/Cargo.toml',
        '[package]\nname = "columine-wasm"\n\n[lib]\ncrate-type = ["cdylib", "rlib"]\n\n[package.metadata.smoothbricks.wasm-bindgen]\ntargets = ["web"]\n',
      );

      const targets = await inferProjectTargets(workspace, 'packages/columine/package.json');

      // The declared target stays the only cargo-wasm: inference never emits a
      // duplicate for Nx to merge, even with a cdylib *-wasm member crate present.
      expect(targets['cargo-wasm']).toBeUndefined();
      // Its declared *-wasm output-family name feeds the aggregate build by concrete
      // name; the cargo workspace's test build is test work and stays out of it.
      expect(targets.build?.executor).toBe('nx:noop');
      expect(targets.build?.dependsOn).toEqual(['^build', 'cargo-wasm']);
    } finally {
      await workspace.cleanup();
    }
  });

  it('binds the wasm a package workspace member writes into that workspace target dir', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/columine/package.json', '{"name":"columine"}\n');
      await workspace.write('packages/columine/Cargo.toml', '[workspace]\nmembers = ["crates/columine-wasm"]\n');
      await workspace.write(
        'packages/columine/crates/columine-wasm/Cargo.toml',
        '[package]\nname = "columine-wasm"\n\n[lib]\ncrate-type = ["cdylib", "rlib"]\n\n[package.metadata.smoothbricks.wasm-bindgen]\ntargets = ["web"]\n',
      );

      const targets = await inferProjectTargets(workspace, 'packages/columine/package.json');

      // Cargo writes a member's artifacts under its workspace root, not beside
      // the member's manifest, so the bindgen input is read from there.
      expect(targets['cargo-wasm']?.options?.command).toBe(
        [
          'cargo --frozen build --target wasm32-unknown-unknown --manifest-path crates/columine-wasm/Cargo.toml',
          'wasm-bindgen --target web --out-dir {args.outputDir}/web target/wasm32-unknown-unknown/debug/columine_wasm.wasm',
        ].join(' && '),
      );
    } finally {
      await workspace.cleanup();
    }
  });

  it('partitions ordinary, exceptional and measured tests into disjoint shards of the same declared count', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/rusty/package.json', '{"name":"rusty"}\n');
      await workspace.write(
        'packages/rusty/Cargo.toml',
        '[workspace]\nmembers = ["crates/big", "crates/small", "crates/timed"]\n',
      );
      await workspace.write(
        'packages/rusty/crates/big/Cargo.toml',
        '[package]\nname = "big"\n\n[package.metadata.smoothbricks.test]\nshards = 3\n',
      );
      await workspace.write('packages/rusty/crates/small/Cargo.toml', '[package]\nname = "small"\n');
      await workspace.write(
        'packages/rusty/crates/timed/Cargo.toml',
        '[package]\nname = "timed"\n\n[package.metadata.smoothbricks.test]\nshards = 3\n',
      );
      const timings = 'packages/rusty/.config/nextest-timings.json';
      await workspace.write(timings, '{"timed":{"slow::a":9000,"slow::b":5000,"slow::c":4000,"slow::d":3000}}\n');

      const targets = await inferProjectTargets(workspace, 'packages/rusty/package.json');

      // An unsharded crate keeps the bare name and takes no --partition, so
      // declaring nothing is exactly the old single-target behaviour.
      expect(nativeSelection(targets['cargo-test-small'])).toBe("-E 'package(small)' --no-fail-fast --no-tests=pass");
      // The shards partition the crate MINUS the classes nextest.toml singles
      // out, i of N. Those are lifted out because a test carrying a raised
      // slow-timeout costs what the suite does not — the compile-fail test
      // rustc's a fixture for 25.6s on a cold target dir against 1.8s warm.
      const exceptional = exceptionalTestFilter(fileURLToPath(new URL('../nextest.toml', import.meta.url)));
      if (exceptional === null) {
        throw new Error('nextest.toml declares no overrides; this test asserts the pin that protects them');
      }
      for (const index of [1, 2, 3]) {
        expect(nativeSelection(targets[`cargo-test-big-shard${index}`])).toContain(
          `-E 'package(big) and not (${exceptional})' --partition hash:${index}/3 --no-fail-fast --no-tests=pass`,
        );
        expect(targets[`cargo-test-big-shard${index}`]?.options).not.toHaveProperty('timeoutMs');
      }
      // Exceptional partitions are the exact complement, hashed by the same
      // declared count; each keeps the full bounded window.
      for (const index of [1, 2, 3]) {
        const name = `cargo-test-big-exceptions-shard${index}`;
        expect(nativeSelection(targets[name])).toContain(
          `-E 'package(big) and (${exceptional})' --partition hash:${index}/3 --no-fail-fast --no-tests=pass`,
        );
        expect(packageNameFromCargoTestTarget(name)).toBe('big');
      }
      expect(targets['cargo-test-big-exceptions']).toBeUndefined();
      // An unsharded crate needs no pin: its whole suite is already one run.
      expect(targets['cargo-test-small-exceptions']).toBeUndefined();
      expect(targets['cargo-test-big']).toBeUndefined();
      // Every piece reaches the aggregate, and they all hang off the one
      // test build: a run executes its binaries in place and writes
      // nothing to cargo's target/, so no piece waits on another.
      expect(targets['cargo-test']?.dependsOn).toEqual([
        'cargo-test-big-shard1',
        'cargo-test-big-shard2',
        'cargo-test-big-shard3',
        'cargo-test-big-exceptions-shard1',
        'cargo-test-big-exceptions-shard2',
        'cargo-test-big-exceptions-shard3',
        'cargo-test-small',
        'cargo-test-timed-shard1',
        'cargo-test-timed-shard2',
        'cargo-test-timed-shard3',
        'cargo-test-timed-exceptions-shard1',
        'cargo-test-timed-exceptions-shard2',
        'cargo-test-timed-exceptions-shard3',
      ]);
      for (const name of [
        'cargo-test-big-shard1',
        'cargo-test-big-shard2',
        'cargo-test-big-shard3',
        'cargo-test-big-exceptions-shard1',
        'cargo-test-big-exceptions-shard2',
        'cargo-test-big-exceptions-shard3',
        'cargo-test-small',
      ]) {
        // Every piece of a crate runs that crate's one archive.
        expect(targets[name]?.dependsOn).toEqual([
          `cargo-cross-test-crate-archive-${name.startsWith('cargo-test-small') ? 'small' : 'big'}-aarch64-apple-darwin`,
        ]);
      }
      // Pieces of one crate share its inputs: they are one suite, split only to
      // fit the bound, so any change to the crate invalidates all of them.
      expect(targets['cargo-test-big-shard2']?.inputs).toEqual(targets['cargo-test-big-shard1']?.inputs);
      expect(targets['cargo-test-big-exceptions-shard1']?.inputs).toEqual(targets['cargo-test-big-shard1']?.inputs);
      // Exceptional pieces fan out like the ordinary ones: nothing is exclusive.
      expectNoSchedulerThrottle(targets);

      // A crate the timing manifest measures hashes only what it does not name; its exception shards
      // take the named tests longest first onto the least-loaded shard (a; b; then c and d, as c left
      // the third shard lightest), and the last also takes the exceptional tests it does not name.
      const named = 'test(=slow::a) or test(=slow::b) or test(=slow::c) or test(=slow::d)';
      for (const index of [1, 2, 3]) {
        expect(nativeSelection(targets[`cargo-test-timed-shard${index}`])).toContain(
          `-E 'package(timed) and not ((${exceptional}) or (${named}))' --partition hash:${index}/3 --no-fail-fast`,
        );
      }
      for (const [index, own] of [
        [1, 'test(=slow::a)'],
        [2, 'test(=slow::b)'],
        [3, `test(=slow::c) or test(=slow::d)) or ((${exceptional}) and not (${named})`],
      ] as const) {
        expect(nativeSelection(targets[`cargo-test-timed-exceptions-shard${index}`])).toContain(
          `-E 'package(timed) and ((${own}))' --no-fail-fast --no-tests=pass`,
        );
      }

      // The manifest may only time a crate that shards, by test paths a filter names literally.
      for (const [manifest, refusal] of [
        ['{"small":{"slow::a":9000}}', /times small, which is no member of this Cargo workspace that declares/],
        ['{"timed":{"slow(a)":9000}}', /timed names "slow\(a\)", which is not a Rust test path/],
      ] as const) {
        await workspace.write(timings, manifest);
        const failure = await inferProjectTargets(workspace, 'packages/rusty/package.json').then(
          () => undefined,
          (error: unknown) => error,
        );
        if (!(failure instanceof AggregateCreateNodesError)) {
          throw new Error(`${manifest}: expected AggregateCreateNodesError, got ${String(failure)}`);
        }
        expect(failure.errors[0]?.[1]?.message).toMatch(refusal);
      }
    } finally {
      await workspace.cleanup();
    }
  });

  it('runs the serial test group once, unpartitioned, and excludes its tests from every crate piece on macOS', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/rusty/package.json', '{"name":"rusty"}\n');
      await workspace.write('packages/rusty/Cargo.toml', '[workspace]\nmembers = ["crates/big", "crates/small"]\n');
      await workspace.write(
        'packages/rusty/crates/big/Cargo.toml',
        '[package]\nname = "big"\n\n[package.metadata.smoothbricks.test]\nshards = 3\n',
      );
      await workspace.write('packages/rusty/crates/small/Cargo.toml', '[package]\nname = "small"\n');
      await workspace.write(
        'packages/rusty/.config/nextest.toml',
        [
          '[test-groups.real-apfs]',
          'max-threads = 1',
          '',
          '[[profile.default.overrides]]',
          "filter = 'test(/real_apfs_/)'",
          `platform = 'cfg(target_os="macos")'`,
          "test-group = 'real-apfs'",
          '',
        ].join('\n'),
      );

      const macos = await inferProjectTargets(
        workspace,
        'packages/rusty/package.json',
        createNodesV2ForPlatform('darwin', 'arm64'),
      );
      const serial = '(test(/real_apfs_/))';
      const group = macos['cargo-test-group-real-apfs'];
      // One runner for the workspace, owned by the cargo root beside the test build it executes: a progress bound and no
      // ceiling like every test target, one CPU token, no partition and no thread flag. A filter that selects
      // nothing fails the run.
      expect(group?.executor).toBe('@smoothbricks/nx-plugin:bounded-exec');
      expect(group?.dependsOn).toEqual(['cargo-cross-test-crate-archive-group-real-apfs-aarch64-apple-darwin']);
      expect(
        String(macos['cargo-cross-test-crate-archive-group-real-apfs-aarch64-apple-darwin']?.options?.command),
      ).toContain('nextest archive --workspace --target aarch64-apple-darwin');
      expect(nativeSelection(group)).toBe(`-E '${serial}' --no-fail-fast`);
      expect(group?.options).not.toHaveProperty('timeoutMs');
      expect(group?.options?.parallelism).toBe(1);
      expect(group?.inputs).toContain('{workspaceRoot}/packages/rusty/.config/nextest.toml');
      expect(JSON.stringify(group?.inputs)).toContain('nextest-code-bound.ts');
      expect(JSON.stringify(macos['cargo-test-small']?.inputs)).not.toContain('nextest-code-bound.ts');
      expect(nativeSelection(group)).not.toMatch(/--partition|test-threads|max-fail/);

      // Every crate piece excludes the group's tests, so each test is selected by exactly one target.
      const exceptional = exceptionalTestFilter(fileURLToPath(new URL('../nextest.toml', import.meta.url)));
      if (exceptional === null) {
        throw new Error('nextest.toml declares no overrides; this test asserts the pin that protects them');
      }
      expect(nativeSelection(macos['cargo-test-small'])).toContain(
        `-E 'package(small) and not ((test(/real_apfs_/)))' --no-fail-fast --no-tests=pass`,
      );
      for (const index of [1, 2, 3]) {
        expect(nativeSelection(macos[`cargo-test-big-shard${index}`])).toContain(
          `-E 'package(big) and not (${exceptional}) and not ((test(/real_apfs_/)))' --partition hash:${index}/3 --no-fail-fast --no-tests=pass`,
        );
        expect(nativeSelection(macos[`cargo-test-big-exceptions-shard${index}`])).toContain(
          `-E 'package(big) and (${exceptional}) and not ((test(/real_apfs_/)))' --partition hash:${index}/3 --no-fail-fast --no-tests=pass`,
        );
      }
      // `cargo-test` and `test` are the ordinary suite alone: neither infers an edge to the group.
      expect(macos['cargo-test']?.dependsOn).not.toContain('cargo-test-group-real-apfs');
      expect(macos.test?.dependsOn).toEqual(['cargo-test']);

      // Off macOS nextest applies the group nowhere, so it is not inferred and no piece excludes its tests.
      const linux = await inferProjectTargets(
        workspace,
        'packages/rusty/package.json',
        createNodesV2ForPlatform('linux', 'x64'),
      );
      expect(linux['cargo-test-group-real-apfs']).toBeUndefined();
      expect(nativeSelection(linux['cargo-test-small'])).toContain(
        `-E 'package(small)' --no-fail-fast --no-tests=pass`,
      );
      expect(linux['cargo-test']?.dependsOn).not.toContain('cargo-test-group-real-apfs');
      expect(linux.test?.dependsOn).toEqual(['cargo-test']);
    } finally {
      await workspace.cleanup();
    }
  });

  it("scopes each serial group's runner inputs to its packages and their closure, and keeps an unscoped group workspace-wide", async () => {
    const workspace = await createWorkspace();
    try {
      await writeApfsSplitFixture(workspace, [
        ...APFS_SPLIT_GROUPS,
        '[test-groups.wide]',
        'max-threads = 1',
        '',
        ...serialOverride('test(/wide_/)', 'wide'),
      ]);
      const root = (await inferApfsSplit(workspace)).get('.') ?? {};
      // A group's archive builds what its serial run executes: the archive is keyed on the closure.
      const device = root['cargo-cross-test-crate-archive-group-real-apfs-aarch64-apple-darwin'];
      const host = root['cargo-cross-test-crate-archive-group-real-apfs-host-aarch64-apple-darwin'];
      const wide = root['cargo-cross-test-crate-archive-group-wide-aarch64-apple-darwin'];

      // A group scoped to packages hashes those crates and every crate they link, and no other.
      expect(hashedCrates(device)).toEqual(['cowshed-apfs', 'cowshed-apfs-tests', 'cowshed-os']);
      expect(hashedCrates(host)).toEqual(['cowshed-apfs', 'cowshed-cli', 'cowshed-core', 'cowshed-os']);
      // A filter scoped to no package keeps every member's tree, as the test build hashes them.
      expect(hashedCrates(wide)).toEqual([
        'cowshed-apfs',
        'cowshed-apfs-tests',
        'cowshed-cli',
        'cowshed-core',
        'cowshed-os',
        'lmao-core',
      ]);

      // The proof as the three cases it makes. An unrelated crate reruns neither scoped group. A scenario
      // edit reruns the device group alone: the scenarios are a crate of their own that no host crate
      // depends on. A change to the production substrate, or to what it links, reruns both, because the
      // host crates link it too. Nothing here excludes a tests tree, and the test support every real-image
      // binary compiles in stays hashed for both groups.
      const hashedBy = (path: string) => ({
        device: hashes(device, path),
        host: hashes(host, path),
        wide: hashes(wide, path),
      });
      expect(hashedBy('packages/lmao/crates/lmao-core/src/lib.rs')).toEqual({ device: false, host: false, wide: true });
      expect(hashedBy('packages/cowshed/crates/cowshed-apfs-tests/src/tests.rs')).toEqual({
        device: true,
        host: false,
        wide: true,
      });
      expect(hashedBy('packages/cowshed/crates/cowshed-core/src/lib.rs')).toEqual({
        device: false,
        host: true,
        wide: true,
      });
      expect(hashedBy('packages/cowshed/crates/cowshed-cli/src/lib.rs')).toEqual({
        device: false,
        host: true,
        wide: true,
      });
      for (const shared of [
        'packages/cowshed/crates/cowshed-apfs/src/lib.rs',
        'packages/cowshed/crates/cowshed-apfs/tests/support/blank_image.rs',
        'packages/cowshed/crates/cowshed-os/src/lib.rs',
      ]) {
        expect(hashedBy(shared), shared).toEqual({ device: true, host: true, wide: true });
      }
      for (const group of [device, host]) {
        const exclusions = (group?.inputs ?? []).filter(
          (input): input is string => typeof input === 'string' && input.startsWith('!'),
        );
        expect(exclusions.filter((input) => /\btests?\b/.test(input))).toEqual([]);
      }

      // Every scoped group's archive still hashes every member manifest and the repository's nextest config, and
      // its run hashes the run-wrapper its tests are bounded by: those decide a verdict whichever crates it selects.
      for (const group of [device, host, wide]) {
        expect(group?.inputs).toContain('{workspaceRoot}/packages/lmao/crates/lmao-core/Cargo.toml');
        expect(group?.inputs).toContain('{workspaceRoot}/.config/nextest.toml');
      }
      for (const name of ['real-apfs', 'real-apfs-host', 'wide']) {
        expect(JSON.stringify(root[`cargo-test-group-${name}`]?.inputs)).toContain('nextest-code-bound.ts');
      }
    } finally {
      await workspace.cleanup();
    }
  });

  // A runner keyed every closure crate's dev-dependencies, though Cargo builds a dependency for its library alone,
  // so a dependency's test helper re-keyed every crate above it (35 of 87 runners in one downstream workspace).
  it("keys a crate's runner on every crate its dependencies link, and on their dev-dependencies' manifests alone", async () => {
    const workspace = await createWorkspace();
    try {
      await writeApfsSplitFixture(workspace, APFS_SPLIT_GROUPS);
      // cowshed-core tests with lmao-core; cowshed-cli links cowshed-core.
      await workspace.write(
        'packages/cowshed/crates/cowshed-core/Cargo.toml',
        [
          '[package]',
          'name = "cowshed-core"',
          '',
          '[dependencies]',
          'cowshed-apfs = { path = "../cowshed-apfs" }',
          'cowshed-os = { path = "../cowshed-os" }',
          '',
          '[dev-dependencies]',
          'lmao-core = { path = "../../../lmao/crates/lmao-core" }',
          '',
        ].join('\n'),
      );
      // A crate's archive builds what its pieces run: the archive is keyed on what the crate links.
      const root = (await inferApfsSplit(workspace)).get('.') ?? {};
      const cli = root['cargo-cross-test-crate-archive-cowshed-cli-aarch64-apple-darwin'];
      const core = root['cargo-cross-test-crate-archive-cowshed-core-aarch64-apple-darwin'];

      expect(hashedCrates(cli)).toEqual(['cowshed-apfs', 'cowshed-cli', 'cowshed-core', 'cowshed-os']);
      expect(hashedCrates(core)).toEqual(['cowshed-apfs', 'cowshed-core', 'cowshed-os', 'lmao-core']);
      const hashedBy = (path: string) => ({ cli: hashes(cli, path), core: hashes(core, path) });
      // An edit to the dependency's test helper reruns that dependency's tests alone.
      expect(hashedBy('packages/lmao/crates/lmao-core/src/lib.rs')).toEqual({ cli: false, core: true });
      // An edit to a crate the dependency links reruns both.
      expect(hashedBy('packages/cowshed/crates/cowshed-os/src/lib.rs')).toEqual({ cli: true, core: true });
      expect(hashedBy('packages/cowshed/crates/cowshed-core/src/lib.rs')).toEqual({ cli: true, core: true });
      // The helper's manifest stays in both keys: the workspace test build unifies its features into every binary.
      for (const runner of [cli, core]) {
        expect(runner?.inputs).toContain('{workspaceRoot}/packages/lmao/crates/lmao-core/Cargo.toml');
      }
    } finally {
      await workspace.cleanup();
    }
  });

  // A path package outside the Nx workspace that only some member's tests build is no fileset, yet the workspace
  // test build unifies its manifest's features into every test binary, and a runner's key does not follow the build's
  // outputs. Every runner therefore names the repository's runtime hash of external sources.
  it('keys every runner on externalRustCrates while the workspace builds a path package outside Nx', async () => {
    const outside = await realpath(await mkdtemp(join(tmpdir(), 'smoothbricks-nx-plugin-outside-')));
    const workspace = await createWorkspace(outside);
    try {
      await writeApfsSplitFixture(workspace, APFS_SPLIT_GROUPS);
      await workspace.write('nx.json', JSON.stringify({ namedInputs: { externalRustCrates: [] } }));
      await mkdir(join(outside, 'external/src'), { recursive: true });
      await writeFile(join(outside, 'external/Cargo.toml'), '[package]\nname = "external"\n\n[workspace]\n');
      await writeFile(join(outside, 'external/src/lib.rs'), '');
      // Only cowshed-core's tests build it.
      await workspace.write(
        'packages/cowshed/crates/cowshed-core/Cargo.toml',
        [
          '[package]',
          'name = "cowshed-core"',
          '',
          '[dependencies]',
          'cowshed-apfs = { path = "../cowshed-apfs" }',
          'cowshed-os = { path = "../cowshed-os" }',
          '',
          '[dev-dependencies]',
          `external = { path = ${JSON.stringify(join(outside, 'external'))} }`,
          '',
        ].join('\n'),
      );
      // Each crate's archive is built with the workspace test build's unified features: each keys the outside crate.
      const root = (await inferApfsSplit(workspace)).get('.') ?? {};
      const runners = {
        cli: root['cargo-cross-test-crate-archive-cowshed-cli-aarch64-apple-darwin'],
        core: root['cargo-cross-test-crate-archive-cowshed-core-aarch64-apple-darwin'],
        lmao: root['cargo-cross-test-crate-archive-lmao-core-aarch64-apple-darwin'],
      };
      for (const [name, runner] of Object.entries(runners)) {
        expect(runner?.inputs, name).toContain('externalRustCrates');
      }
    } finally {
      await rm(outside, { recursive: true, force: true });
    }
  });
  it('refuses a serial group scoped to a package that is not a member of the Cargo workspace', async () => {
    const workspace = await createWorkspace();
    try {
      await writeApfsSplitFixture(workspace, [
        '[test-groups.real-apfs]',
        'max-threads = 1',
        '',
        ...serialOverride('package(cowshed-missing) and test(/real_apfs_/)', 'real-apfs'),
      ]);
      // Nx wraps a createNodes throw in AggregateCreateNodesError, so the reason is in the nested error.
      const failure = await inferApfsSplit(workspace).then(
        () => undefined,
        (error: unknown) => error,
      );
      if (!(failure instanceof AggregateCreateNodesError)) {
        throw new Error(`expected AggregateCreateNodesError, got ${String(failure)}`);
      }
      expect(failure.errors[0]?.[1]?.message).toMatch(
        /test-group "real-apfs" selects package\(cowshed-missing\), which is not a member of the Cargo workspace/,
      );
    } finally {
      await workspace.cleanup();
    }
  });

  it('keeps cargo-test and test to the ordinary suite, so no gate of the root or a member reaches a serial group', async () => {
    const workspace = await createWorkspace();
    try {
      await writeApfsSplitFixture(workspace, APFS_SPLIT_GROUPS);
      const macos = await inferApfsSplit(workspace);
      const root = macos.get('.') ?? {};
      const cowshed = macos.get('packages/cowshed') ?? {};
      const lmao = macos.get('packages/lmao') ?? {};

      // `cargo-test` is the ordinary suite alone, whichever project owns the aggregate.
      expect(root['cargo-test']?.dependsOn).toEqual([
        { projects: ['cowshed'], target: 'cargo-test-cowshed-apfs' },
        { projects: ['cowshed'], target: 'cargo-test-cowshed-apfs-tests' },
        { projects: ['cowshed'], target: 'cargo-test-cowshed-cli' },
        { projects: ['cowshed'], target: 'cargo-test-cowshed-core' },
        { projects: ['cowshed'], target: 'cargo-test-cowshed-os' },
        { projects: ['lmao'], target: 'cargo-test-lmao-core' },
      ]);
      expect(cowshed['cargo-test']?.dependsOn).toEqual([
        'cargo-test-cowshed-apfs',
        'cargo-test-cowshed-apfs-tests',
        'cargo-test-cowshed-cli',
        'cargo-test-cowshed-core',
        'cargo-test-cowshed-os',
      ]);
      expect(lmao['cargo-test']?.dependsOn).toEqual(['cargo-test-lmao-core']);

      // Ordinary test inference excludes serial groups at both the root and every member. Explicit repository
      // host aggregates, not inference, own those edges.
      for (const targets of [root, cowshed, lmao]) {
        expect(targets.test?.dependsOn).toEqual(['cargo-test']);
      }

      // Inference orders nothing between the groups: that edge is the repository's explicit config.
      for (const group of ['real-apfs', 'real-apfs-host']) {
        expect(root[`cargo-test-group-${group}`]?.dependsOn).toEqual([
          `cargo-cross-test-crate-archive-group-${group}-aarch64-apple-darwin`,
        ]);
      }

      // Every crate piece, scoped to a package the groups hold or not, excludes both groups' tests.
      const exclusion =
        'not ((package(cowshed-apfs-tests) and test(/real_apfs_/)) or ' +
        '(package(cowshed-core) and (test(/real_apfs_/) or binary(apfs_native_macos))) or ' +
        '(package(cowshed-cli) and test(/real_apfs_/)))';
      const pieces: ReadonlyArray<readonly [TargetConfiguration | undefined, string]> = [
        [cowshed['cargo-test-cowshed-apfs'], 'cowshed-apfs'],
        [cowshed['cargo-test-cowshed-apfs-tests'], 'cowshed-apfs-tests'],
        [lmao['cargo-test-lmao-core'], 'lmao-core'],
      ];
      for (const [piece, crate] of pieces) {
        expect(nativeSelection(piece), crate).toContain(
          `-E 'package(${crate}) and ${exclusion}' --no-fail-fast --no-tests=pass`,
        );
      }

      // Off macOS the groups are not inferred at all, and the gate is the same ordinary suite.
      const linux = await inferApfsSplit(workspace, createNodesV2ForPlatform('linux', 'x64'));
      expect(linux.get('.')?.test?.dependsOn).toEqual(['cargo-test']);
      expect(linux.get('packages/cowshed')?.test?.dependsOn).toEqual(['cargo-test']);
      expect(linux.get('.')?.['cargo-test-group-real-apfs-host']).toBeUndefined();
    } finally {
      await workspace.cleanup();
    }
  });

  it('runs the host group after the device group through the explicit targetDefaults edge, and no test gate runs either', async () => {
    const workspace = await createWorkspace();
    try {
      await writeApfsSplitFixture(workspace, APFS_SPLIT_GROUPS);
      const macos = await inferApfsSplit(workspace);
      const rootProject = '@fixture/codebase';
      const rootTargets = macos.get('.') ?? {};

      // The edge as the repository's nx.json states it. Nx expands `...` to the inferred list, so the
      // test build and the locked fetch stay ahead of the host group beside the device group.
      const nxJson = {
        targetDefaults: { 'cargo-test-group-real-apfs-host': { dependsOn: ['...', 'cargo-test-group-real-apfs'] } },
      };
      let host = rootTargets['cargo-test-group-real-apfs-host'] ?? {};
      for (const [, , result] of createTargetDefaultsResults(
        { '.': { root: '.', targets: rootTargets } },
        {},
        nxJson,
      )) {
        const target = result.projects?.['.']?.targets?.['cargo-test-group-real-apfs-host'];
        if (target) host = mergeTargetConfigurations(target, host);
      }
      expect(host.dependsOn).toEqual([
        'cargo-cross-test-crate-archive-group-real-apfs-host-aarch64-apple-darwin',
        'cargo-test-group-real-apfs',
      ]);

      const nodes: Record<string, ProjectGraphProjectNode> = {
        [rootProject]: {
          name: rootProject,
          type: 'app',
          data: { root: '.', targets: { ...rootTargets, 'cargo-test-group-real-apfs-host': host } },
        },
        cowshed: {
          name: 'cowshed',
          type: 'lib',
          data: { root: 'packages/cowshed', targets: macos.get('packages/cowshed') ?? {} },
        },
        lmao: {
          name: 'lmao',
          type: 'lib',
          data: { root: 'packages/lmao', targets: macos.get('packages/lmao') ?? {} },
        },
      };
      const graph: ProjectGraph = { nodes, dependencies: { [rootProject]: [], cowshed: [], lmao: [] } };
      const task = (project: string, target: string): string => `${project}:${target}`;
      // Every task `from` waits on, directly or through the tasks it waits on.
      const reached = (dependencies: Record<string, readonly { readonly id: string }[]>, from: string): string[] => {
        const seen = new Set<string>();
        const pending = [from];
        while (pending.length > 0) {
          const next = pending.pop();
          if (next === undefined || seen.has(next)) continue;
          seen.add(next);
          pending.push(...(dependencies[next] ?? []).map((edge) => edge.id));
        }
        return [...seen];
      };
      const groupsReached = (
        dependencies: Record<string, readonly { readonly id: string }[]>,
        from: string,
      ): string[] => reached(dependencies, from).filter((id) => id.includes(':cargo-test-group-'));
      const device = task(rootProject, 'cargo-test-group-real-apfs');
      const hosted = task(rootProject, 'cargo-test-group-real-apfs-host');

      // The task graph `nx run-many -t test` runs reaches neither group, from the root or from a member.
      for (const project of [rootProject, 'cowshed']) {
        const gate = createTaskGraph(graph, {}, [project], ['test'], undefined, {});
        expect(groupsReached(gate.dependencies, task(project, 'test'))).toEqual([]);
      }

      // When a run selects both groups, the host starts only once the device group is done, so two real-image
      // runners never overlap, and the device group waits on no other group.
      const named = createTaskGraph(
        graph,
        {},
        [rootProject],
        ['test', 'cargo-test-group-real-apfs', 'cargo-test-group-real-apfs-host'],
        undefined,
        {},
      );
      expect(named.dependencies[hosted]?.map((edge) => edge.id)).toContain(device);
      expect(groupsReached(named.dependencies, device)).toEqual([device]);
      expect(groupsReached(named.dependencies, task(rootProject, 'test'))).toEqual([]);
    } finally {
      await workspace.cleanup();
    }
  });

  it('rejects a shard count that cannot describe a partition', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/rusty/package.json', '{"name":"rusty"}\n');
      await workspace.write('packages/rusty/Cargo.toml', '[workspace]\nmembers = ["crates/big"]\n');
      await workspace.write(
        'packages/rusty/crates/big/Cargo.toml',
        '[package]\nname = "big"\n\n[package.metadata.smoothbricks.test]\nshards = 0\n',
      );

      // Nx wraps a createNodes throw in AggregateCreateNodesError, so the
      // reason a maintainer needs is in the nested error, not the top message.
      const failure = await inferProjectTargets(workspace, 'packages/rusty/package.json').then(
        () => undefined,
        (error: unknown) => error,
      );
      if (!(failure instanceof AggregateCreateNodesError)) {
        throw new Error(`expected AggregateCreateNodesError, got ${String(failure)}`);
      }
      expect(failure.errors[0]?.[1]?.message).toMatch(/smoothbricks\.test\.shards must be an integer >= 1, got 0/);
    } finally {
      await workspace.cleanup();
    }
  });

  it('lets explicit nx.targets suppress output and aggregate inference, and skips non-workspace Cargo.toml', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'packages/custom/package.json',
        '{"name":"custom","nx":{"targets":{"cargo-wasm":{"options":{"command":"custom"}},"test":{}}}}\n',
      );
      await workspace.write('packages/custom/Cargo.toml', '[workspace]\nmembers = ["crates/x-wasm"]\n');
      await workspace.write(
        'packages/custom/crates/x-wasm/Cargo.toml',
        '[package]\nname = "x-wasm"\n\n[lib]\ncrate-type = ["cdylib"]\n',
      );

      const targets = await inferProjectTargets(workspace, 'packages/custom/package.json');
      expect(targets['cargo-wasm']).toBeUndefined();
      expect(targets.test).toEqual({ dependsOn: ['^build', 'build'], metadata: { smooTaskKind: 'test' } });
      expect(targets['cargo-test']).toBeDefined();

      // A member crate's own Cargo.toml (no [workspace]) infers nothing.
      await workspace.write('packages/member/package.json', '{"name":"member"}\n');
      await workspace.write('packages/member/Cargo.toml', '[package]\nname = "member"\n');
      const memberTargets = await inferProjectTargets(workspace, 'packages/member/package.json');
      expect(memberTargets).toEqual({});
    } finally {
      await workspace.cleanup();
    }
  });

  it('gives a declared TypeScript test the ^build/build dependsOn base targetDefaults must not supply', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write(
        'packages/money/package.json',
        JSON.stringify({
          name: 'money',
          nx: {
            targets: {
              test: {
                executor: '@smoothbricks/nx-plugin:bounded-exec',
                options: { command: 'bun test', cwd: '{projectRoot}' },
              },
            },
          },
        }),
      );
      await workspace.write('packages/money/tsconfig.lib.json', '{}\n');

      const targets = await inferProjectTargets(workspace, 'packages/money/package.json');
      expect(targets.test).toEqual({ dependsOn: ['^build', 'build'], metadata: { smooTaskKind: 'test' } });
      expect(targets['cargo-test']).toBeUndefined();
    } finally {
      await workspace.cleanup();
    }
  });

  it('keeps inferring a cargo target the package partially declares', async () => {
    const workspace = await createWorkspace();
    const declared: Record<string, TargetConfiguration> = {
      // One added edge per target. Everything that makes each target do its job
      // — executor, options, inputs, cache — must survive the declaration
      // instead of being replaced wholesale by it.
      'cargo-test': { dependsOn: ['cargo-test-ferris-core', 'cargo-wasm'] },
      // A piece runs its archive: a package adds to its dependsOn with `...`, keeping that edge.
      'cargo-test-ferris-core': { dependsOn: ['...', 'cargo-wasm'] },
      'cargo-lint': { inputs: ['{projectRoot}/clippy.toml'] },
      mutation: { options: { command: 'cargo mutants --in-diff' } },
      bench: { cache: true },
    };
    try {
      await workspace.write(
        'packages/ferris/package.json',
        JSON.stringify({ name: 'ferris', nx: { targets: declared } }),
      );
      await workspace.write('packages/ferris/Cargo.toml', '[workspace]\nmembers = ["crates/ferris-core"]\n');
      await workspace.write('packages/ferris/crates/ferris-core/Cargo.toml', '[package]\nname = "ferris-core"\n');

      const targets = await inferProjectTargets(workspace, 'packages/ferris/package.json');

      // The aggregate stays a no-op that reaches bounded crate runners. A
      // partial declaration must keep that inferred base, not erase the chain.
      expect(targets['cargo-test']?.executor).toBe('nx:noop');
      expect(targets['cargo-test-ferris-core']?.executor).toBe('@smoothbricks/nx-plugin:bounded-exec');
      expect(targets['cargo-lint']?.options).toMatchObject({
        commands: ['cargo fmt --all --check', CARGO_LINT_CLIPPY_COMMAND],
      });

      const cargoTest = resolveDeclaredOverInferred(targets, declared, 'cargo-test');
      expect(cargoTest?.executor).toBe('nx:noop');
      expect(cargoTest?.cache).toBe(true);
      expect(cargoTest?.dependsOn).toEqual(['cargo-test-ferris-core', 'cargo-wasm']);
      expect(cargoTest?.options).toBeUndefined();
      expect(nativeSelection(targets['cargo-test-ferris-core'])).toContain("-E 'package(ferris-core)'");
      const piece = resolveDeclaredOverInferred(targets, declared, 'cargo-test-ferris-core');
      expect(piece?.executor).toBe('@smoothbricks/nx-plugin:bounded-exec');
      expect(piece?.dependsOn).toEqual([
        'cargo-cross-test-crate-archive-ferris-core-aarch64-apple-darwin',
        'cargo-wasm',
      ]);
      expect(String(piece?.options?.command)).toContain(
        'nextest run --archive-file .cache/nextest/archive-aarch64-apple-darwin/ferris-core.tar.zst',
      );

      // A declared array replaces the inferred one; the command it guards stays.
      const cargoLint = resolveDeclaredOverInferred(targets, declared, 'cargo-lint');
      expect(cargoLint?.inputs).toEqual(['{projectRoot}/clippy.toml']);
      expect(cargoLint?.options).toMatchObject({
        commands: ['cargo fmt --all --check', CARGO_LINT_CLIPPY_COMMAND],
      });

      // `options` merges key by key, so a declared command overrides only itself.
      const mutation = resolveDeclaredOverInferred(targets, declared, 'mutation');
      expect(mutation?.options).toEqual({
        command: 'cargo mutants --in-diff',
        cwd: 'packages/ferris',
        timeoutMs: 6 * 60 * 60 * 1000,
      });
      expect(mutation?.executor).toBe('@smoothbricks/nx-plugin:bounded-exec');
      expect(mutation?.cache).toBe(true);

      const bench = resolveDeclaredOverInferred(targets, declared, 'bench');
      expect(bench?.cache).toBe(true);
      expect(bench?.options).toMatchObject({ command: 'cargo --frozen bench --workspace' });
    } finally {
      await workspace.cleanup();
    }
  });

  it('lets a declared dependsOn spread expand the inferred cargo chain', async () => {
    const workspace = await createWorkspace();
    // Additive intent has Nx's own spelling: `'...'` expands the inferred list
    // at the token, so an added edge keeps the inferred cargo edges.
    const declared: Record<string, TargetConfiguration> = {
      'cargo-test': { dependsOn: ['...', 'cargo-wasm'] },
    };
    try {
      await workspace.write(
        'packages/ferris/package.json',
        JSON.stringify({ name: 'ferris', nx: { targets: declared } }),
      );
      await workspace.write('packages/ferris/Cargo.toml', '[workspace]\nmembers = ["crates/ferris-core"]\n');
      await workspace.write('packages/ferris/crates/ferris-core/Cargo.toml', '[package]\nname = "ferris-core"\n');

      const targets = await inferProjectTargets(workspace, 'packages/ferris/package.json');

      // The spread expands exactly once, against the single inferred base this
      // plugin emits — re-implementing the overlay here would double it.
      const cargoTest = resolveDeclaredOverInferred(targets, declared, 'cargo-test');
      expect(cargoTest?.dependsOn).toEqual(['cargo-test-ferris-core', 'cargo-wasm']);
      expect(cargoTest?.executor).toBe('nx:noop');
    } finally {
      await workspace.cleanup();
    }
  });

  it('gives a private wrangler project a cached deploy, keyed on its artifact and stage, behind its build half', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/site/package.json', '{"name":"site","private":true}\n');
      await workspace.write('packages/site/wrangler.toml', 'name = "site"\n');
      const targets = await inferProjectTargets(workspace, 'packages/site/package.json');

      // One target taking a stage, never a configuration per stage: pull-request stages are
      // `prN` for unbounded N, so `--configuration` could not name the stage that matters most.
      // The executor's hasher keys it on the artifact and the stage, and misses unless the stage
      // serves that artifact's version, so a rollback is never answered from the cache.
      expect(targets.deploy?.executor).toBe('@smoothbricks/nx-plugin:wrangler-deploy');
      expect(targets.deploy?.options).toEqual({});
      expect(targets.deploy?.cache).toBe(true);
      expect(targets.deploy?.inputs).toEqual([
        'default',
        '^default',
        { dependentTasksOutputFiles: '**/*', transitive: false },
      ]);
      expect(targets.deploy?.outputs).toEqual([]);
      // No build half of any kind here, so no edge is claimed: wrangler bundles its own
      // TypeScript, so a worker with neither `build` nor `deploy-build` is legitimate.
      expect(targets.deploy?.dependsOn).toBeUndefined();
    } finally {
      await workspace.cleanup();
    }
  });

  it('infers no deploy for a PUBLISHED package whose wrangler manifest documents a binding', async () => {
    const workspace = await createWorkspace();
    try {
      // The shape that regressed a consumer: a library published to npm that ships a wrangler
      // manifest so consumers can declare the Durable Object binding it implements. Structurally
      // identical to a worker's, so only the manifest's own `private` flag tells them apart.
      await workspace.write(
        'packages/acme-cloudflare/package.json',
        '{"name":"@acme/cloudflare","nx":{"tags":["npm:private"]}}\n',
      );
      await workspace.write(
        'packages/acme-cloudflare/wrangler.toml',
        '# Wrangler configuration for @acme/cloudflare Durable Object\nname = "acme-cloudflare"\nmain = "src/index.ts"\ncompatibility_date = "2025-01-01"\n',
      );
      const targets = await inferProjectTargets(workspace, 'packages/acme-cloudflare/package.json');

      expect(Object.keys(targets)).not.toContain('deploy');
    } finally {
      await workspace.cleanup();
    }
  });

  it('points an inferred deploy at the declared deploy-build, and caches that half', async () => {
    const workspace = await createWorkspace();
    const declared = {
      'deploy-build': { executor: 'nx:run-commands', options: { command: 'bun tooling/build-site.ts' } },
    };
    try {
      await workspace.write(
        'packages/site/package.json',
        JSON.stringify({ name: 'site', private: true, nx: { targets: declared } }),
      );
      await workspace.write('packages/site/wrangler.toml', 'name = "site"\n');
      const targets = await inferProjectTargets(workspace, 'packages/site/package.json');

      expect(targets.deploy?.dependsOn).toEqual(['deploy-build']);
      // Only the project knows what building it means, so the plugin supplies the policy for
      // that half and nothing else.
      expect(resolveDeclaredOverInferred(targets, declared, 'deploy-build')?.cache).toBe(true);
      expect(resolveDeclaredOverInferred(targets, declared, 'deploy-build')?.options).toEqual({
        command: 'bun tooling/build-site.ts',
      });
    } finally {
      await workspace.cleanup();
    }
  });

  it('falls back to the aggregate build when a wrangler project emits one', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/site/package.json', '{"name":"site","private":true}\n');
      await workspace.write('packages/site/wrangler.toml', 'name = "site"\n');
      // tsconfig.lib.json is what puts an emitting target, and so the `build` aggregate, on a project.
      await workspace.write('packages/site/tsconfig.lib.json', '{}\n');
      const targets = await inferProjectTargets(workspace, 'packages/site/package.json');

      expect(targets.build).toBeDefined();
      expect(targets.deploy?.dependsOn).toEqual(['build']);
    } finally {
      await workspace.cleanup();
    }
  });

  it('lets a dependsOn-only declaration add a cross-project edge without restating the command', async () => {
    const workspace = await createWorkspace();
    // The whole point of inferring: ordering is expressed in Nx's own vocabulary, and the
    // consumer never retypes the command, cwd, cache or outputs to get it.
    const declared: Record<string, TargetConfiguration> = {
      deploy: { dependsOn: ['...', { projects: ['backend'], target: 'deploy', params: 'forward' }] },
    };
    try {
      await workspace.write(
        'packages/site/package.json',
        JSON.stringify({ name: 'site', private: true, nx: { targets: declared } }),
      );
      await workspace.write('packages/site/wrangler.toml', 'name = "site"\n');
      await workspace.write('packages/site/tsconfig.lib.json', '{}\n');
      const targets = await inferProjectTargets(workspace, 'packages/site/package.json');

      const deploy = resolveDeclaredOverInferred(targets, declared, 'deploy');
      // `...` expands to the inferred list at its position, so the inferred build edge survives
      // beside the declared one.
      expect(deploy?.dependsOn).toEqual(['build', { projects: ['backend'], target: 'deploy', params: 'forward' }]);
      expect(deploy?.executor).toBe('@smoothbricks/nx-plugin:wrangler-deploy');
      expect(deploy?.options).toEqual({});
      expect(deploy?.cache).toBe(true);
      expect(deploy?.outputs).toEqual([]);
    } finally {
      await workspace.cleanup();
    }
  });

  it('infers no deploy for a project with no wrangler manifest', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/lib/package.json', '{"name":"plain-lib"}\n');
      const targets = await inferProjectTargets(workspace, 'packages/lib/package.json');

      expect(Object.keys(targets)).not.toContain('deploy');
      expect(Object.keys(targets)).not.toContain('deploy-build');
    } finally {
      await workspace.cleanup();
    }
  });

  it('orders a three-project chain of INFERRED deploys through one run-many', async () => {
    const workspace = await createWorkspace();
    // c is deepest: a's deploy calls into b's, b's calls into c's. No project declares a deploy
    // target — each only has a wrangler manifest and, where it needs ordering, the edge. Nothing
    // here says "round one" or "round two", and no project knows the depth.
    const chain: Record<string, string[]> = { a: ['b:deploy'], b: ['c:deploy'], c: [] };
    try {
      const nodes: Record<string, ProjectGraphProjectNode> = {};
      for (const [name, edges] of Object.entries(chain)) {
        const declared: Record<string, TargetConfiguration> =
          edges.length > 0 ? { deploy: { dependsOn: ['...', ...edges] } } : {};
        await workspace.write(`packages/${name}/wrangler.toml`, `name = "${name}"\n`);
        await workspace.write(
          `packages/${name}/package.json`,
          JSON.stringify({ name, private: true, nx: { targets: declared } }),
        );
        const targets = await inferProjectTargets(workspace, `packages/${name}/package.json`);
        const deploy = resolveDeclaredOverInferred(targets, declared, 'deploy');
        // The edge rides on the inferred target: its executor still carries the run.
        expect(deploy?.executor).toBe('@smoothbricks/nx-plugin:wrangler-deploy');
        if (deploy === undefined) throw new Error(`${name} infers no deploy`);
        nodes[name] = { name, type: 'app', data: { root: `packages/${name}`, targets: { ...targets, deploy } } };
      }
      const graph: ProjectGraph = { nodes, dependencies: { a: [], b: [], c: [] } };

      // The task graph `nx run-many -t deploy --projects=a,b,c` runs: Nx starts a task only once
      // every task it depends on has finished, so this is the order.
      const tasks = createTaskGraph(graph, {}, ['a', 'b', 'c'], ['deploy'], undefined, { stage: 'staging' });
      expect(tasks.dependencies).toEqual({
        'a:deploy': [{ id: 'b:deploy' }],
        'b:deploy': [{ id: 'c:deploy' }],
        'c:deploy': [],
      });
      expect(tasks.roots).toEqual(['c:deploy']);
    } finally {
      await workspace.cleanup();
    }
  });

  it('archives a declared foreign triple beside the host test build, and runs it without building', async () => {
    // Inferred on a linux host, aarch64-apple-darwin is a foreign triple with runners of its own.
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/ferris/package.json', '{"name":"ferris"}\n');
      await workspace.write(
        'packages/ferris/Cargo.toml',
        '[workspace]\nmembers = ["crates/ferris-core"]\n\n' +
          '[workspace.metadata.smoothbricks.test]\n' +
          'cross-targets = [{ target = "aarch64-apple-darwin", cargo = "scripts/cargo-for-nextest.sh" }]\n',
      );
      await workspace.write('packages/ferris/crates/ferris-core/Cargo.toml', '[package]\nname = "ferris-core"\n');
      await workspace.write('packages/ferris/scripts/cargo-for-nextest.sh', '#!/bin/sh\nexec cargo "$@"\n');

      const targets = await inferProjectTargets(
        workspace,
        'packages/ferris/package.json',
        createNodesV2ForPlatform('linux', 'x64'),
      );
      const archiveAgg = targets['cargo-cross-test-archive-aarch64-apple-darwin'];
      const runAgg = targets['cargo-cross-test-aarch64-apple-darwin'];
      const archive = targets['cargo-cross-test-crate-archive-ferris-core-aarch64-apple-darwin'];
      const run = targets['cargo-cross-test-run-ferris-core-aarch64-apple-darwin'];
      expect(run?.metadata).toMatchObject({ platform: 'darwin-arm64' });
      expect(archive?.metadata).toMatchObject({ cargoProducer: true, targetTriple: 'aarch64-apple-darwin' });

      // Aggregates are lightweight nx:noop targets fanning out to per-crate leaves so
      // every cached archive stays well below the 100 MB remote-cache payload ceiling.
      expect(archiveAgg).toMatchObject({
        executor: 'nx:noop',
        cache: true,
        inputs: [{ externalDependencies: [] }],
        outputs: [],
        dependsOn: ['cargo-cross-test-crate-archive-ferris-core-aarch64-apple-darwin'],
      });
      expect(runAgg).toMatchObject({
        executor: 'nx:noop',
        cache: true,
        inputs: [{ externalDependencies: [] }],
        outputs: [],
        dependsOn: ['cargo-cross-test-run-ferris-core-aarch64-apple-darwin'],
      });

      // A distinct per-crate archive file, declared as this leaf target's output: the host
      // test build's metadata must survive a cross build and each crate caches independently.
      expect(archive?.outputs).toEqual([
        '{projectRoot}/.cache/nextest/archive-aarch64-apple-darwin/ferris-core.tar.zst',
      ]);
      expect(targets['cargo-test-ferris-core']?.outputs).toEqual([]);
      expect(archive?.cache).toBe(true);
      // Scoped to the crate's own lock-scope node, not the whole workspace.
      expect(archive?.inputs).toContainEqual({
        externalDependencies: ['cargo-lock:packages/ferris/crates/ferris-core'],
      });
      expect(archive?.inputs).toContain('{projectRoot}/scripts/cargo-for-nextest.sh');
      expect(archive?.options?.env).toEqual({ CARGO: 'scripts/cargo-for-nextest.sh' });
      // The runner needs no driver: it never invokes cargo at all.
      expect(run?.options?.env).toBeUndefined();
      // Keyed on the archive's own bytes, the bytes it runs, and the nextest configuration it runs them under: as its
      // dependency's output, which Nx hashes only once the archive is built, and as the file that arrived when CI
      // excludes that dependency.
      expect(run?.cache).toBe(true);
      expect(run?.outputs).toEqual([]);
      expect(run?.inputs).toContainEqual({
        dependentTasksOutputFiles: 'packages/ferris/.cache/nextest/archive-aarch64-apple-darwin/ferris-core.tar.zst',
        transitive: false,
      });
      expect(run?.inputs).toContainEqual(
        arrivedFileHashInput('packages/ferris/.cache/nextest/archive-aarch64-apple-darwin/ferris-core.tar.zst'),
      );
      expect(run?.inputs).toContain('{workspaceRoot}/packages/ferris/.config/nextest.toml');
      expect(archive?.options?.commands).toBeUndefined();
      // One plugin-owned nextest archive per slice: its tarball is the declared output, cached and shipped alone.
      expect(String(archive?.options?.command)).toMatch(
        /^mkdir -p \.cache\/nextest\/archive-aarch64-apple-darwin && cargo-nextest nextest archive --package ferris-core --target aarch64-apple-darwin --frozen --archive-file \.cache\/nextest\/archive-aarch64-apple-darwin\/ferris-core\.tar\.zst --user-config-file none --tool-config-file "smoo:\$PWD\/.*nextest\.toml"$/,
      );
      expect(archive?.configurations?.[RELEASE_CONFIGURATION]).toBeUndefined();
      expect(run?.configurations?.[RELEASE_CONFIGURATION]).toBeUndefined();
      // It reads the nextest configuration (archive.include) and is for darwin-arm64, built wherever darwinCross is.
      expect(archive?.inputs).toContain('{projectRoot}/.config/nextest.toml');
      expect(archive?.metadata).toMatchObject({ platform: 'darwin-arm64' });
      expect(archive?.executor).toBe('nx:run-commands');
      expect(archive?.dependsOn).toEqual(['cargo-fetch']);
      expect(run?.dependsOn).toEqual(['cargo-cross-test-crate-archive-ferris-core-aarch64-apple-darwin']);
      expect(String(run?.options?.command)).toMatch(
        /^cargo-nextest nextest run --archive-file \.cache\/nextest\/archive-aarch64-apple-darwin\/ferris-core\.tar\.zst --workspace-remap \. -E 'package\(ferris-core\)' --no-fail-fast --no-tests=pass --user-config-file none --tool-config-file "smoo:\$PWD\/.*nextest\.toml"$/,
      );
      expect(run?.executor).toBe('@smoothbricks/nx-plugin:bounded-exec');
      // Not a crate in `cargo-test-*`: neither aggregate nor leaf may land in
      // that namespace or join the host test / build aggregates.
      expect(packageNameFromCargoTestTarget('cargo-cross-test-archive-aarch64-apple-darwin')).toBeNull();
      expect(packageNameFromCargoTestTarget('cargo-cross-test-aarch64-apple-darwin')).toBeNull();
      expect(
        packageNameFromCargoTestTarget('cargo-cross-test-crate-archive-ferris-core-aarch64-apple-darwin'),
      ).toBeNull();
      expect(packageNameFromCargoTestTarget('cargo-cross-test-run-ferris-core-aarch64-apple-darwin')).toBeNull();
      expect(targets['cargo-test']?.dependsOn).toEqual(['cargo-test-ferris-core']);
      expect(targets.build?.dependsOn ?? []).not.toContain('cargo-cross-test-archive-aarch64-apple-darwin');
      expect(targets.build?.dependsOn ?? []).not.toContain(
        'cargo-cross-test-crate-archive-ferris-core-aarch64-apple-darwin',
      );
      expectNoSchedulerThrottle(targets);
    } finally {
      await workspace.cleanup();
    }
  });

  it('archives an integration-heavy crate whole, one archive per package and triple', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/ferris/package.json', '{"name":"ferris"}\n');
      await workspace.write(
        'packages/ferris/Cargo.toml',
        '[workspace]\nmembers = ["crates/ferris-core"]\n\n' +
          '[workspace.metadata.smoothbricks.test]\n' +
          'cross-targets = [{ target = "aarch64-apple-darwin", cargo = "scripts/cargo-for-nextest.sh" }]\n',
      );
      await workspace.write('packages/ferris/crates/ferris-core/Cargo.toml', '[package]\nname = "ferris-core"\n');
      await workspace.write('packages/ferris/scripts/cargo-for-nextest.sh', '#!/bin/sh\nexec cargo "$@"\n');
      await workspace.write('packages/ferris/crates/ferris-core/src/lib.rs', 'pub fn x() -> u32 { 1 }\n');
      for (const name of ['a', 'b', 'c', 'd', 'e']) {
        await workspace.write(`packages/ferris/crates/ferris-core/tests/${name}.rs`, '#[test] fn ok() {}\n');
      }

      const targets = await inferProjectTargets(workspace, 'packages/ferris/package.json');
      const agg = targets['cargo-cross-test-archive-aarch64-apple-darwin'];
      // Every piece of the package runs one archive of it: its five integration tests build into that archive.
      expect(agg?.dependsOn).toEqual(['cargo-cross-test-crate-archive-ferris-core-aarch64-apple-darwin']);
      expect(
        String(targets['cargo-cross-test-crate-archive-ferris-core-aarch64-apple-darwin']?.options?.command),
      ).toContain(
        '--package ferris-core --target aarch64-apple-darwin --frozen --archive-file .cache/nextest/archive-aarch64-apple-darwin/ferris-core.tar.zst',
      );
      expect(targets['cargo-cross-test-crate-archive-ferris-core-lib-aarch64-apple-darwin']).toBeUndefined();
      expect(targets['cargo-cross-test-crate-archive-ferris-core-tests1-aarch64-apple-darwin']).toBeUndefined();
      expect(targets['cargo-test-ferris-core']?.dependsOn).toEqual([
        'cargo-cross-test-crate-archive-ferris-core-aarch64-apple-darwin',
      ]);
    } finally {
      await workspace.cleanup();
    }
  });

  it('refuses a cross-targets declaration that cannot name a target or a file', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/ferris/package.json', '{"name":"ferris"}\n');
      await workspace.write(
        'packages/ferris/Cargo.toml',
        '[workspace]\nmembers = ["crates/ferris-core"]\n\n' +
          '[workspace.metadata.smoothbricks.test]\ncross-targets = ["aarch64 apple darwin; rm -rf /"]\n',
      );
      await workspace.write('packages/ferris/crates/ferris-core/Cargo.toml', '[package]\nname = "ferris-core"\n');

      const failure = await inferProjectTargets(workspace, 'packages/ferris/package.json').then(
        () => undefined,
        (error: unknown) => error,
      );
      if (!(failure instanceof AggregateCreateNodesError)) {
        throw new Error(`expected AggregateCreateNodesError, got ${String(failure)}`);
      }
      expect(failure.errors[0]?.[1]?.message).toMatch(/cross-targets entries must be target triples like/);
    } finally {
      await workspace.cleanup();
    }
  });

  it('checks every TypeScript source file under exactly one inferred target when both lib and test configs exist', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/example/package.json', '{"name":"example"}\n');
      await workspace.write(
        'packages/example/tsconfig.lib.json',
        JSON.stringify({
          compilerOptions: { rootDir: 'src', outDir: 'dist', types: [] },
          include: ['src/**/*.ts'],
          exclude: ['src/**/*.test.ts', 'src/**/__tests__/**', 'src/test-suite-tracer.ts'],
        }),
      );
      await workspace.write(
        'packages/example/tsconfig.test.json',
        JSON.stringify({
          compilerOptions: { noEmit: true, types: [] },
          include: ['src/**/*.test.ts', 'src/test-suite-tracer.ts'],
          references: [{ path: './tsconfig.lib.json' }],
        }),
      );
      const sourceFiles = ['src/index.ts', 'src/helper.ts', 'src/index.test.ts', 'src/test-suite-tracer.ts'];
      for (const file of sourceFiles) {
        await workspace.write(`packages/example/${file}`, 'export const ok = 1;\n');
      }

      const project = await inferProject(workspace, 'packages/example/package.json');
      const targets = project?.targets ?? {};

      // `typecheck` delegates to `tsc-js`: it reads nothing (an empty input list) and runs no command of its own.
      expect(targets.typecheck).toEqual({ executor: 'nx:noop', inputs: [], dependsOn: ['tsc-js'] });
      expect(targets.typecheck?.options).toBeUndefined();
      expect(project?.namedInputs).not.toHaveProperty('typecheckCompiler');

      // Map every non-noop checking target to the file set its tsconfig resolves.
      const projectDir = join(workspace.context.workspaceRoot, 'packages/example');
      const resolveConfigFiles = (configName: string): string[] => {
        const configPath = join(projectDir, configName);
        const readResult = readConfigFile(configPath, typescriptSys.readFile);
        const parsed = parseJsonConfigFileContent(readResult.config, typescriptSys, projectDir);
        return parsed.fileNames.map((file) => relative(projectDir, file)).sort();
      };

      const checkedByTarget = new Map<string, string[]>();
      for (const [name, target] of Object.entries(targets)) {
        if (target.executor === 'nx:noop') continue;
        if (name === 'tsc-js') {
          const tsConfig = typeof target.options?.tsConfig === 'string' ? target.options.tsConfig : '';
          checkedByTarget.set(name, resolveConfigFiles(tsConfig));
        } else if (name === 'typecheck' || name === 'typecheck-tests') {
          const command = typeof target.options?.command === 'string' ? target.options.command : '';
          const match = /-p\s+(\S+)/.exec(command);
          if (match?.[1]) checkedByTarget.set(name, resolveConfigFiles(match[1]));
        }
      }

      expect([...checkedByTarget.keys()].sort()).toEqual(['tsc-js', 'typecheck-tests']);
      const seen = new Map<string, string[]>();
      for (const [targetName, files] of checkedByTarget) {
        for (const file of files) {
          const owners = seen.get(file) ?? [];
          owners.push(targetName);
          seen.set(file, owners);
        }
      }
      // Disjoint: every file belongs to at most one checking target.
      for (const [file, owners] of seen) {
        expect(owners, file).toHaveLength(1);
      }
      // Complete: every `.ts` file in the project is checked by one target.
      expect([...seen.keys()].sort()).toEqual([...sourceFiles].sort());
    } finally {
      await workspace.cleanup();
    }
  });

  it('keeps real typecheck for an emit-less project and for a project that declares its own tsc-js', async () => {
    const workspace = await createWorkspace();
    try {
      // Emit-less project: test config only, no tsconfig.lib.json.
      await workspace.write('packages/emitless/package.json', '{"name":"emitless"}\n');
      await workspace.write(
        'packages/emitless/tsconfig.test.json',
        JSON.stringify({ compilerOptions: { noEmit: true, types: [] }, include: ['src/**/*.test.ts'] }),
      );
      await workspace.write('packages/emitless/src/index.test.ts', 'export const ok = 1;\n');

      const emitless = await inferProject(workspace, 'packages/emitless/package.json');
      expect(emitless?.targets?.['tsc-js']).toBeUndefined();
      expect(emitless?.targets?.typecheck).toBeUndefined();
      expect(emitless?.targets?.['typecheck-tests']?.executor).toBe('nx:run-commands');
      expect(emitless?.targets?.['typecheck-tests']?.dependsOn).toEqual(['^*-js', 'typecheck']);
      expect(emitless?.targets?.['typecheck-tests']?.options?.command).toContain('-p tsconfig.test.json --noEmit');

      // Project with tsconfig.lib.json that declares its own tsc-js keeps the real inferred typecheck.
      await workspace.write(
        'packages/custom-emit/package.json',
        JSON.stringify({
          name: 'custom-emit',
          nx: { targets: { 'tsc-js': { executor: 'nx:run-commands', options: { command: 'true' } } } },
        }),
      );
      await workspace.write(
        'packages/custom-emit/tsconfig.lib.json',
        JSON.stringify({ compilerOptions: { rootDir: 'src', outDir: 'dist', types: [] }, include: ['src/**/*.ts'] }),
      );
      await workspace.write('packages/custom-emit/src/index.ts', 'export const ok = 1;\n');

      const custom = await inferProject(workspace, 'packages/custom-emit/package.json');
      expect(custom?.targets?.typecheck?.executor).toBe('nx:run-commands');
      expect(custom?.targets?.typecheck?.options?.command).toContain('-p tsconfig.lib.json --noEmit');
      expect(custom?.targets?.typecheck?.inputs).toContainEqual({ env: 'SMOO_TYPECHECK_TSC' });
      expect(custom?.namedInputs?.typecheckCompiler).toEqual([{ env: 'SMOO_TYPECHECK_TSC' }]);

      // A tsc-js declaration that only adds dependsOn keeps the inferred emit (Nx merges it), so typecheck defers to it.
      await workspace.write(
        'packages/extends-emit/package.json',
        JSON.stringify({ name: 'extends-emit', nx: { targets: { 'tsc-js': { dependsOn: ['...', 'prepare'] } } } }),
      );
      await workspace.write(
        'packages/extends-emit/tsconfig.lib.json',
        JSON.stringify({ compilerOptions: { rootDir: 'src', outDir: 'dist', types: [] }, include: ['src/**/*.ts'] }),
      );
      await workspace.write('packages/extends-emit/src/index.ts', 'export const ok = 1;\n');
      const extending = await inferProject(workspace, 'packages/extends-emit/package.json');
      expect(extending?.targets?.typecheck).toEqual({ executor: 'nx:noop', inputs: [], dependsOn: ['tsc-js'] });

      // One that points the inferred emit at another tsconfig checks another program, so the real typecheck stays.
      await workspace.write(
        'packages/other-config/package.json',
        JSON.stringify({
          name: 'other-config',
          nx: { targets: { 'tsc-js': { options: { tsConfig: 'tsconfig.build.json' } } } },
        }),
      );
      await workspace.write(
        'packages/other-config/tsconfig.lib.json',
        JSON.stringify({ compilerOptions: { rootDir: 'src', outDir: 'dist', types: [] }, include: ['src/**/*.ts'] }),
      );
      await workspace.write('packages/other-config/src/index.ts', 'export const ok = 1;\n');
      const otherConfig = await inferProject(workspace, 'packages/other-config/package.json');
      expect(otherConfig?.targets?.typecheck?.options?.command).toContain('-p tsconfig.lib.json --noEmit');
    } finally {
      await workspace.cleanup();
    }
  });

  it('infers both checking targets for a project whose tsconfig.lib.json and tsconfig.test.json include the same file', async () => {
    const workspace = await createWorkspace();
    try {
      await workspace.write('packages/overlap/package.json', '{"name":"overlap"}\n');
      await workspace.write(
        'packages/overlap/tsconfig.lib.json',
        JSON.stringify({
          compilerOptions: { rootDir: 'src', outDir: 'dist', types: [] },
          include: ['src/**/*.ts'],
          exclude: ['src/**/*.test.ts'],
        }),
      );
      await workspace.write(
        'packages/overlap/tsconfig.test.json',
        JSON.stringify({
          compilerOptions: { noEmit: true, types: [] },
          include: ['src/**/*.test.ts', 'src/test-suite-tracer.ts'],
        }),
      );
      await workspace.write('packages/overlap/src/index.ts', 'export const ok = 1;\n');
      await workspace.write('packages/overlap/src/index.test.ts', 'export const ok = 1;\n');
      await workspace.write('packages/overlap/src/test-suite-tracer.ts', 'export const tracer = 1;\n');

      // The overlap is smoo monorepo check's finding (validateDisjointTsconfigs), never a graph-time refusal: a
      // consuming workspace whose configs still overlap keeps a project graph to fix them in.
      const targets = await inferProjectTargets(workspace, 'packages/overlap/package.json');
      expect(targets['tsc-js']).toBeDefined();
      expect(targets['typecheck-tests']).toBeDefined();
    } finally {
      await workspace.cleanup();
    }
  });
  //#endregion
});

async function createWorkspace(parent = tmpdir()): Promise<WorkspaceFixture> {
  // Canonical, because macOS puts the temp directory behind a /private symlink
  // and a daemon never sees an edit made under a root named through one.
  const root = await realpath(await mkdtemp(join(parent, 'smoothbricks-nx-plugin-')));

  return {
    context: {
      workspaceRoot: root,
      nxJsonConfiguration: {},
    },
    async write(filePath: string, contents: string): Promise<void> {
      const absolutePath = join(root, filePath);
      await mkdir(dirname(absolutePath), { recursive: true });
      await writeFile(absolutePath, contents);
    },
    async cleanup(): Promise<void> {
      await rm(root, { recursive: true, force: true });
    },
  };
}

interface WorkspaceFixture {
  context: CreateNodesContextV2;
  write(filePath: string, contents: string): Promise<void>;
  cleanup(): Promise<void>;
}

/**
 * What inference told the operator while it ran. The plugin degrades out loud
 * — a hash it cannot make complete is a cache verdict nobody can invalidate —
 * so the stream is part of its behavior, not decoration.
 */
async function withCapturedStderr<T>(run: () => Promise<T>): Promise<{ result: T; stderr: string }> {
  const original = process.stderr.write.bind(process.stderr);
  let stderr = '';
  process.stderr.write = (chunk: string | Uint8Array) => {
    stderr += typeof chunk === 'string' ? chunk : new TextDecoder().decode(chunk);
    return true;
  };
  try {
    return { result: await run(), stderr };
  } finally {
    process.stderr.write = original;
  }
}

/**
 * A fileset Nx resolves against the workspace, or a named input nx.json
 * declares. Anything else is a path this machine happens to have.
 */
const WORKSPACE_ANCHORED_INPUT = /^!?(?:\{(?:projectRoot|workspaceRoot)\}\/|\^?[A-Za-z][\w-]*$)/;

/** A path rooted outside the workspace, wherever it appears in a hashed value. */
const PATH_OUTSIDE_WORKSPACE = /(?:^|[^\w.\-~])(\/[\w.-]+\/[\w.-]+)/;

/** A Nix store object: the store root, a 32-character hash, then the object's name. */
const STORE_OBJECT = new RegExp(`${NIX_STORE_ROOT}/[0-9a-z]{32}-[^\\s/]+`, 'g');

/**
 * One Cargo workspace producing every cached cargo target family inference can
 * make: the host test build, a per-crate run, both lint verdicts, and — through
 * the `cross-targets` declaration — the foreign-triple archive, which states
 * its own inputs instead of receiving them from the `cargo --frozen` sweep.
 */
async function writeCargoIdentityFixture(workspace: WorkspaceFixture): Promise<void> {
  await workspace.write('packages/ferris/package.json', '{"name":"ferris"}\n');
  await workspace.write(
    'packages/ferris/Cargo.toml',
    '[workspace]\nmembers = ["crates/ferris-core"]\n\n' +
      '[workspace.metadata.smoothbricks.test]\n' +
      'cross-targets = [{ target = "aarch64-apple-darwin", cargo = "scripts/cargo-for-nextest.sh" }]\n',
  );
  await workspace.write('packages/ferris/crates/ferris-core/Cargo.toml', '[package]\nname = "ferris-core"\n');
  await workspace.write('packages/ferris/scripts/cargo-for-nextest.sh', '#!/bin/sh\nexec cargo "$@"\n');
}

/**
 * The targets a cache verdict can be wrong about: cached, and running cargo.
 * Derived rather than listed, so a new cargo family joins these assertions the
 * day it is inferred instead of the day someone remembers to add it.
 */
function cachedCargoTargets(targets: Record<string, TargetConfiguration>): [string, TargetConfiguration][] {
  return Object.entries(targets).filter(([, target]) => {
    const command: unknown = target.options?.command;
    const commands: unknown = target.options?.commands;
    const text = [
      typeof command === 'string' ? command : '',
      ...(Array.isArray(commands) ? commands.filter((entry) => typeof entry === 'string') : []),
    ].join('\n');
    return target.cache === true && (target.options?.nativeTest !== undefined || /\bcargo/.test(text));
  });
}

async function inferProject(
  workspace: WorkspaceFixture,
  packageJsonPath: string,
  // A darwin-arm64 host unless a test names another: what a host archives and runs for itself is the host's own.
  createNodes: CreateNodesV2 = createNodesV2ForPlatform('darwin', 'arm64'),
  cargoFixture?: CargoFixtureOptions,
) {
  const [, infer] = createNodes;
  await prepareCargoFixture(workspace.context.workspaceRoot, cargoFixture);
  // Each inference indexes the tree as it is now, as a fresh Nx process would: the
  // in-process workspace context otherwise keeps the files of the first inference.
  resetWorkspaceContext();
  const result = await inferFixture(infer, [packageJsonPath], undefined, workspace.context);
  return result[0]?.[1].projects?.[dirname(packageJsonPath)];
}

/**
 * Inference against a chosen nx.json. The versionless manifest inputs reach as
 * far as the workspace's own `namedInputs` allow, so the workspace
 * configuration is an input to inference and not a constant of the fixture.
 */
async function inferProjectWithNxJson(
  workspace: WorkspaceFixture,
  packageJsonPath: string,
  nxJsonConfiguration: CreateNodesContextV2['nxJsonConfiguration'],
) {
  const [, infer] = createNodesV2;
  await prepareCargoFixture(workspace.context.workspaceRoot);
  resetWorkspaceContext();
  const result = await inferFixture(infer, [packageJsonPath], undefined, {
    workspaceRoot: workspace.context.workspaceRoot,
    nxJsonConfiguration,
  });
  return result[0]?.[1].projects?.[dirname(packageJsonPath)];
}

async function inferProjectTargets(
  workspace: WorkspaceFixture,
  packageJsonPath: string,
  createNodes?: CreateNodesV2,
  cargoFixture?: CargoFixtureOptions,
): Promise<Record<string, TargetConfiguration>> {
  return (await inferProject(workspace, packageJsonPath, createNodes, cargoFixture))?.targets ?? {};
}

/**
 * The configuration Nx resolves for a target this plugin infers and the package
 * also declares. Nx merges a package-local `nx.targets` entry over an inference
 * plugin's target one layer later — the precedence order is specified plugins →
 * target defaults → default plugins, and the package.json reader is a default
 * plugin — so composing with the same merge function the graph uses makes these
 * assertions the resolved configuration rather than a guess about it.
 */
function resolveDeclaredOverInferred(
  targets: Record<string, TargetConfiguration>,
  declared: Record<string, TargetConfiguration>,
  name: string,
): TargetConfiguration | undefined {
  const inferred = targets[name];
  return inferred && mergeTargetConfigurations(declared[name] ?? {}, inferred);
}

/**
 * How a cargo test command is scoped to one crate, split into the three facts
 * that can independently go wrong.
 *
 * `--binaries-metadata` must be present: the runner executes binaries one
 * workspace test build (`cargo nextest list --workspace`) already built, so a per-crate
 * run cannot compile anything. Narrowing comes from the nextest filterset,
/** Render the selected argv for readable assertions about the exact filters. */
function nativeSelection(target: TargetConfiguration | undefined): string {
  // What a test piece runs from its package archive: its selection and run flags, between the remap and the config.
  const command: unknown = target?.options?.command;
  if (typeof command !== 'string') return '';
  const from = command.indexOf('--workspace-remap . ');
  const to = command.indexOf(' --user-config-file');
  return from < 0 || to < 0 ? '' : command.slice(from + '--workspace-remap . '.length, to);
}

/**
 * Inference never throttles the scheduler: no target is exclusive and no
 * run-commands target is run one command at a time. A pair that really is
 * producer and consumer is one `&&` command; everything else is left to Nx and
 * to the locks Cargo owns.
 */
function expectNoSchedulerThrottle(targets: Record<string, TargetConfiguration>): void {
  for (const [name, target] of Object.entries(targets)) {
    expect(target.parallelism, `${name} parallelism`).toBeUndefined();
    expect(target.options?.parallel, `${name} options.parallel`).toBeUndefined();
  }
}

/** The target a `dependsOn` entry names, whichever of Nx's spellings it uses. */
function dependencyTarget(dependency: NonNullable<TargetConfiguration['dependsOn']>[number]): string {
  return typeof dependency === 'string' ? dependency : dependency.target;
}

/** The aggregate build names no test work, in either spelling of an edge: tests consume builds, never the reverse. */
function expectBuildNamesNoTestWork(targets: Record<string, TargetConfiguration>): void {
  for (const dependency of targets.build?.dependsOn ?? []) {
    expect(isTestRunnerTargetName(dependencyTarget(dependency)), `build dependsOn ${JSON.stringify(dependency)}`).toBe(
      false,
    );
  }
}

/**
 * The plugin's own overlap policy accepts these inferred targets. Each is normalized as Nx's project graph normalizes it
 * (tokens in its options and in its configurations' options), so `{options.*}` outputs resolve per configuration through
 * Nx's own interpolation, and every configuration of every target is judged as a producer of its own.
 */
function expectNoOverlappingOutputs(
  workspaceRoot: string,
  projectRoot: string,
  targets: Record<string, TargetConfiguration>,
): void {
  const project = { name: 'p', root: projectRoot };
  const normalized: Record<string, TargetConfiguration> = {};
  for (const [name, target] of Object.entries(targets)) {
    const configurations: Record<string, Record<string, unknown>> = {};
    for (const [configuration, options] of Object.entries(target.configurations ?? {})) {
      configurations[configuration] = resolveNxTokensInOptions(options, project, `${name}:${configuration}`);
    }
    normalized[name] = {
      ...target,
      options: resolveNxTokensInOptions(target.options ?? {}, project, name),
      configurations,
    };
  }
  const graph: ProjectGraph = {
    nodes: { p: { name: 'p', type: 'lib', data: { root: projectRoot, targets: normalized } } },
    dependencies: {},
  };
  expect(() => refuseOverlappingOutputs(graph, workspaceRoot)).not.toThrow();
}

/** A default-profile override that puts the tests `filter` selects in `group`, on the platform serial groups run on. */
function serialOverride(filter: string, group: string): string[] {
  return [
    '[[profile.default.overrides]]',
    `filter = '${filter}'`,
    `platform = 'cfg(target_os="macos")'`,
    `test-group = '${group}'`,
    '',
  ];
}

/** The real-image split in miniature: a device group over one crate, a host group over the two crates above it. */
const APFS_SPLIT_GROUPS: readonly string[] = [
  '[test-groups.real-apfs]',
  'max-threads = 1',
  '',
  '[test-groups.real-apfs-host]',
  'max-threads = 1',
  '',
  ...serialOverride('package(cowshed-apfs-tests) and test(/real_apfs_/)', 'real-apfs'),
  ...serialOverride('package(cowshed-core) and (test(/real_apfs_/) or binary(apfs_native_macos))', 'real-apfs-host'),
  ...serialOverride('package(cowshed-cli) and test(/real_apfs_/)', 'real-apfs-host'),
];

/**
 * A repository-root Cargo workspace with two projects: `cowshed` holds the production device layer (`cowshed-apfs`,
 * which links `cowshed-os` and carries the test support the crates above it compile in), the real-image scenarios in a
 * crate of their own (`cowshed-apfs-tests`, which nothing depends on) and the host crates, and `lmao` holds a crate no
 * group can reach. `nextest` is the repository's `.config/nextest.toml`.
 */
async function writeApfsSplitFixture(workspace: WorkspaceFixture, nextest: readonly string[]): Promise<void> {
  const crate = (
    project: string,
    name: string,
    dependencies: readonly string[] = [],
    section: 'dependencies' | 'dev-dependencies' = 'dependencies',
  ): Promise<void> =>
    workspace.write(
      `packages/${project}/crates/${name}/Cargo.toml`,
      [
        '[package]',
        `name = "${name}"`,
        ...(dependencies.length === 0
          ? []
          : ['', `[${section}]`, ...dependencies.map((dependency) => `${dependency} = { path = "../${dependency}" }`)]),
        '',
      ].join('\n'),
    );
  await workspace.write('package.json', '{"name":"@fixture/codebase"}\n');
  await workspace.write('packages/cowshed/package.json', '{"name":"@fixture/cowshed","nx":{"name":"cowshed"}}\n');
  await workspace.write('packages/lmao/package.json', '{"name":"@fixture/lmao","nx":{"name":"lmao"}}\n');
  await workspace.write('Cargo.toml', '[workspace]\nmembers = ["packages/*/crates/*"]\n');
  await crate('cowshed', 'cowshed-os');
  await crate('cowshed', 'cowshed-apfs', ['cowshed-os']);
  await crate('cowshed', 'cowshed-apfs-tests', ['cowshed-apfs', 'cowshed-os'], 'dev-dependencies');
  await crate('cowshed', 'cowshed-core', ['cowshed-apfs', 'cowshed-os']);
  await crate('cowshed', 'cowshed-cli', ['cowshed-core']);
  await crate('lmao', 'lmao-core');
  await workspace.write(
    'packages/cowshed/crates/cowshed-apfs/tests/support/blank_image.rs',
    '// shared test support\n',
  );
  await workspace.write('.config/nextest.toml', nextest.join('\n'));
}

/** Inference over the split fixture's three projects in the one call Nx makes: project root to inferred targets. */
async function inferApfsSplit(
  workspace: WorkspaceFixture,
  createNodes: CreateNodesV2 = createNodesV2ForPlatform('darwin', 'arm64'),
): Promise<Map<string, Record<string, TargetConfiguration>>> {
  const [, infer] = createNodes;
  await prepareCargoFixture(workspace.context.workspaceRoot);
  resetWorkspaceContext();
  const inferred = await infer(
    ['package.json', 'packages/cowshed/package.json', 'packages/lmao/package.json'],
    undefined,
    workspace.context,
  );
  return new Map(
    inferred.flatMap(([, result]) =>
      Object.entries(result.projects ?? {}).map(([root, project]): [string, Record<string, TargetConfiguration>] => [
        root,
        project.targets ?? {},
      ]),
    ),
  );
}

/** The crates whose whole tree a target hashes: one `{workspaceRoot}/…/crates/<crate>/**\/*` fileset each. */
function hashedCrates(target: TargetConfiguration | undefined): string[] {
  const crates = (target?.inputs ?? []).flatMap((input) =>
    typeof input === 'string'
      ? (/^\{workspaceRoot\}\/packages\/[^/]+\/crates\/([^/]+)\/\*\*\/\*$/.exec(input)?.[1] ?? [])
      : [],
  );
  return [...new Set(crates)].sort((left, right) => left.localeCompare(right));
}

/** Whether Nx would hash `path` (workspace-relative) under the `{workspaceRoot}` filesets of `target`'s inputs. */
function hashes(target: TargetConfiguration | undefined, path: string): boolean {
  const filesets = (target?.inputs ?? []).flatMap((input) =>
    typeof input === 'string' && input.includes('{workspaceRoot}') ? [input] : [],
  );
  const matches = (fileset: string): boolean => new Bun.Glob(fileset.replace('{workspaceRoot}/', '')).match(path);
  return (
    filesets.some((input) => !input.startsWith('!') && matches(input)) &&
    !filesets.some((input) => input.startsWith('!') && matches(input.slice(1)))
  );
}

/** This repository's jiti, linked into config fixtures so TypeScript config-closure tests exercise the real loader. */
const JITI_DIRECTORY = dirname(createRequire(import.meta.url).resolve('jiti/package.json'));

/**
 * A project linted with a legacy ESLint config, and the rule-module shapes an
 * ESLint config can reach beside files it must not key: a `.js` module with a
 * TypeScript sibling that imports a missing file, a directory entered through
 * its manifest's `main`, and a workspace member a package name reaches through
 * `node_modules`. One file beside the rule modules that no config loaded
 * re-keyed 44 lint targets of a downstream workspace in one land.
 */
async function writeConfigLoadFixture(workspace: WorkspaceFixture): Promise<void> {
  const root = workspace.context.workspaceRoot;
  await workspace.write('packages/example/package.json', '{"name":"example"}\n');
  await workspace.write('packages/example/src/index.ts', 'export const value = 1;\n');
  // Decides that rule.js and lazy.ts load as CommonJS; a `type` change changes what the config gets.
  await workspace.write('tooling/checks/package.json', '{"type":"commonjs"}\n');
  await workspace.write('tooling/checks/rule.js', 'exports.rule = 1;\n');
  await workspace.write('tooling/checks/rule.ts', "import './missing-unused';\nexport const rule = 0;\n");
  await workspace.write('tooling/checks/dirpkg/package.json', '{"name":"dirpkg","main":"actual.cjs"}\n');
  await workspace.write('tooling/checks/dirpkg/actual.cjs', 'module.exports = 2;\n');
  await workspace.write('tooling/checks/rules/package.json', '{"name":"@review/rules","main":"index.cjs"}\n');
  await workspace.write('tooling/checks/rules/index.cjs', 'module.exports = 3;\n');
  await workspace.write('tooling/checks/darwin-native-archive.fixtures.ts', 'export const fixture = 1;\n');
  await mkdir(join(root, 'node_modules/@review'), { recursive: true });
  await symlink('../../tooling/checks/rules', join(root, 'node_modules/@review/rules'));
  await symlink(JITI_DIRECTORY, join(root, 'node_modules/jiti'));
}

/**
 * Loads `config` the way ESLint 10 does under Node (jiti for TypeScript, a
 * native `import()` otherwise) and prints every file the loader read as a
 * module: jiti's module cache, or Node's load hook.
 */
const CONFIG_LOADER_ORACLE = `import { createRequire, registerHooks } from 'node:module';
import { fileURLToPath, pathToFileURL } from 'node:url';
const config = process.argv[1];
const loaded = new Set();
if (/\\.[mc]?ts$/.test(config)) {
  const require = createRequire(config);
  await require('jiti').createJiti(config, { moduleCache: true, fsCache: false }).import(config);
  for (const file of Object.keys(require.cache)) loaded.add(file);
} else {
  registerHooks({
    load(url, context, nextLoad) {
      if (url.startsWith('file:')) loaded.add(fileURLToPath(url));
      return nextLoad(url, context);
    },
  });
  await import(pathToFileURL(config).href);
}
console.log(JSON.stringify([...loaded]));`;

/** The workspace files outside `node_modules`, the config excluded, that the real loader loads for `config`. */
async function loaderLoads(workspace: WorkspaceFixture, config: string): Promise<string[]> {
  const root = workspace.context.workspaceRoot;
  const output = execFileSync('node', ['--input-type=module', '--eval', CONFIG_LOADER_ORACLE, join(root, config)], {
    encoding: 'utf8',
  });
  const files: unknown = JSON.parse(output);
  if (!Array.isArray(files)) throw new Error(`config loader oracle printed ${output}`);
  const loaded = await Promise.all(
    files.map(async (file) => (typeof file === 'string' ? relative(root, await realpath(file)) : String(file))),
  );
  return loaded
    .filter((file) => file !== config && !file.startsWith('../') && !file.split('/').includes('node_modules'))
    .sort();
}

/** The `tooling/` files `lint` keys by name. */
/** Each `externalDependencies` input of a target, in order. */
function externalDependencies(target: TargetConfiguration | undefined): string[][] {
  return (target?.inputs ?? []).flatMap((input) =>
    typeof input === 'object' && 'externalDependencies' in input ? [[...input.externalDependencies]] : [],
  );
}
function keyedTooling(lint: TargetConfiguration | undefined): string[] {
  return (lint?.inputs ?? [])
    .flatMap((input) =>
      typeof input === 'string' && input.startsWith('{workspaceRoot}/tooling/')
        ? [input.slice('{workspaceRoot}/'.length)]
        : [],
    )
    .sort();
}
