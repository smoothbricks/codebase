import { describe, expect, it } from 'bun:test';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { readJson, writeJson } from 'nx/src/devkit-exports.js';
import { createTreeWithEmptyWorkspace } from 'nx/src/devkit-testing-exports.js';
import {
  applyWorkspaceConfig,
  applyWorkspaceConfigPolicy,
  applyWorkspaceConfigTree,
  BUILD_OUTPUT_DEPENDENCIES,
  checkWorkspaceConfig,
  checkWorkspaceConfigPolicy,
  checkWorkspaceConfigTree,
  isBuildOutputTargetName,
  isTestNamespaceTargetName,
  isTestRunnerTargetName,
  LINUX_PLATFORM_TARGET_GLOBS,
  MACOS_PLATFORM_TARGET_GLOBS,
  PLATFORM_TARGET_GLOBS,
} from './workspace-config-policy.js';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function validNxJson(): Record<string, unknown> {
  return {
    cacheDirectory: '.nx/cache',
    plugins: ['@smoothbricks/nx-plugin'],
    sync: { globalGenerators: ['@smoothbricks/nx-plugin:managed-files'] },
    targetDefaults: validTargetDefaults(),
    namedInputs: validNamedInputs(),
  };
}

function validTargetDefaults(): Record<string, unknown> {
  return {
    build: { cache: true },
  };
}

const MARKDOWN = '!{projectRoot}/**/*.md';

function validNamedInputs(): Record<string, unknown> {
  return {
    default: ['{projectRoot}/**/*', MARKDOWN],
    production: [
      '{projectRoot}/src/**/*',
      '{projectRoot}/package.json',
      '!{projectRoot}/**/__tests__/**',
      '!{projectRoot}/**/*.test.*',
      '!{projectRoot}/**/*.spec.*',
      MARKDOWN,
    ],
  };
}

function validPlugins(): unknown[] {
  return ['@smoothbricks/nx-plugin'];
}

// ---------------------------------------------------------------------------
// Layer 1: Pure core function tests
// ---------------------------------------------------------------------------

describe('target family conventions', () => {
  it('separates platform-only families from ordinary build outputs', () => {
    expect(MACOS_PLATFORM_TARGET_GLOBS).toEqual(['*-macos', '*-ios']);
    expect(LINUX_PLATFORM_TARGET_GLOBS).toEqual(['*-linux']);
    expect(PLATFORM_TARGET_GLOBS).toEqual(['*-macos', '*-ios', '*-linux']);
    expect(BUILD_OUTPUT_DEPENDENCIES).toEqual([
      '*-js',
      '*-web',
      '*-html',
      '*-css',
      '*-android',
      '*-native',
      '*-napi',
      '*-bun',
      '*-wasm',
    ]);
  });

  it('classifies the runners and compilations of tests as test work, however their names end', () => {
    // The `test` namespace: `test`, its variants, and the plugin's own `cargo-test-<…>` targets, the test build among them.
    const namespace = [
      'test',
      'test-shard1',
      'test:unit',
      'cargo-test-ferris-core',
      'cargo-test-build',
      'cargo-test-group-real-apfs',
    ];
    for (const name of namespace) {
      expect(isTestNamespaceTargetName(name), name).toBe(true);
      expect(isTestRunnerTargetName(name), name).toBe(true);
    }
    // A suite named for what it tests (the plugin's `cargo-test` aggregate among them) and a foreign triple's archive and
    // runner are test work too, outside the namespace whose declared runners take `test`'s build prerequisites.
    const suitesAndCross = [
      'cargo-test',
      'napi-test',
      'launcher-test',
      'cargo-cross-test-archive-aarch64-apple-darwin',
      'cargo-cross-test-aarch64-apple-darwin',
    ];
    for (const name of suitesAndCross) {
      expect(isTestNamespaceTargetName(name), name).toBe(false);
      expect(isTestRunnerTargetName(name), name).toBe(true);
    }
    // Builds, their aggregates and the checks of test files are not test work: `typecheck-tests` runs no test.
    const notTestWork = [
      'build',
      'tsc-js',
      'cargo-wasm',
      'cargo-napi',
      'cli-native',
      'napi-native',
      'napi-arm64-macos',
      'napi-debug',
      'typecheck',
      'typecheck-tests',
      'typecheck-tests:watch',
      'cargo-lint',
      'cargo-lint-cross',
      'cargo-fetch',
      'testbed-js',
    ];
    for (const name of notTestWork) {
      expect(isTestRunnerTargetName(name), name).toBe(false);
    }
    // A runner whose name ends in a build family is still test work: the class, not the family, decides.
    const collisions = [
      'test-bun',
      'cargo-test-ferris-js',
      'cargo-test-ferris-wasm',
      'cargo-cross-test-aarch64-linux-android',
    ];
    for (const name of collisions) {
      expect(isBuildOutputTargetName(name), name).toBe(true);
      expect(isTestRunnerTargetName(name), name).toBe(true);
    }
  });
});

describe('pure core: checkWorkspaceConfig', () => {
  it('returns no issues for valid config', () => {
    const issues = checkWorkspaceConfig(validNxJson());
    expect(issues).toEqual([]);
  });

  it('uses nx.json as path in issues', () => {
    const issues = checkWorkspaceConfig({});
    for (const issue of issues) {
      expect(issue.path).toBe('nx.json');
    }
  });

  it('detects missing plugins', () => {
    const issues = checkWorkspaceConfig({
      cacheDirectory: '.nx/cache',
      plugins: [],
      targetDefaults: validTargetDefaults(),
      namedInputs: validNamedInputs(),
    });
    expect(issues.length).toBe(1);
    expect(issues.some((i) => i.message.includes('plugins must include @smoothbricks/nx-plugin'))).toBe(true);
  });

  it('detects colon target defaults', () => {
    const issues = checkWorkspaceConfig({
      ...validNxJson(),
      targetDefaults: {
        ...validTargetDefaults(),
        'build:wasm': { cache: true },
      },
    });
    expect(issues.some((i) => i.message.includes('build:wasm'))).toBe(true);
    expect(issues.some((i) => i.message.includes('must not use colon target names'))).toBe(true);
  });

  it('rejects static test typecheck defaults that override per-project inference', () => {
    const issues = checkWorkspaceConfig({
      ...validNxJson(),
      targetDefaults: {
        ...validTargetDefaults(),
        'typecheck-tests': {
          dependsOn: ['typecheck'],
          options: { command: 'ttsc -p tsconfig.test.json --noEmit' },
        },
      },
    });

    expect(
      issues.some((issue) => issue.message.includes('targetDefaults.typecheck-tests must not be configured')),
    ).toBe(true);
  });

  it('detects native TypeScript inference', () => {
    const issues = checkWorkspaceConfig({
      plugins: ['@nx/js/typescript', '@smoothbricks/nx-plugin'],
      targetDefaults: validTargetDefaults(),
      namedInputs: validNamedInputs(),
    });
    expect(issues.some((issue) => issue.message.includes('plugins must not configure @nx/js/typescript'))).toBe(true);
  });

  it('detects imprecise production inputs', () => {
    const issues = checkWorkspaceConfig({
      plugins: validPlugins(),
      targetDefaults: validTargetDefaults(),
      namedInputs: {
        ...validNamedInputs(),
        production: ['default'],
      },
    });
    expect(issues.some((i) => i.message.includes('enumerate precise production inputs'))).toBe(true);
  });

  // A consumer's production named {projectRoot}/crates/**/*: one Rust integration test re-keyed 237 TypeScript tasks.
  it('refuses Rust crate sources in production', () => {
    for (const input of [
      '{projectRoot}/crates/**/*',
      '{projectRoot}/src/**/*.rs',
      '{projectRoot}/Cargo.toml',
      '{projectRoot}/crates/core/Cargo.toml',
    ]) {
      const nxJson = {
        ...validNxJson(),
        namedInputs: { ...validNamedInputs(), production: ['{projectRoot}/src/**/*', input, MARKDOWN] },
      };
      expect(checkWorkspaceConfig(nxJson).map((issue) => issue.message)).toEqual([
        `namedInputs.production must not name Rust crate sources (${input}): TypeScript targets see Rust only as the producer target's outputs (dependsOn + dependentTasksOutputFiles); a target that reads crate source as text names it in its own inputs; cargo targets are keyed by cargoClosure.`,
      ]);
    }
    const excluded = {
      ...validNxJson(),
      namedInputs: {
        ...validNamedInputs(),
        production: ['{projectRoot}/src/**/*', '!{projectRoot}/**/*.rs', MARKDOWN],
      },
    };
    expect(checkWorkspaceConfig(excluded)).toEqual([]);
  });

  it('detects missing build cache', () => {
    const issues = checkWorkspaceConfig({
      plugins: validPlugins(),
      targetDefaults: {
        build: { cache: false },
      },
      namedInputs: validNamedInputs(),
    });
    expect(issues.some((i) => i.message.includes('build.cache must be true'))).toBe(true);
    expect(issues.some((i) => i.message.includes('build.outputs'))).toBe(false);
  });

  it('rejects a build outputs default that would clobber the inferred aggregate', () => {
    const issues = checkWorkspaceConfig({
      plugins: validPlugins(),
      targetDefaults: {
        ...validTargetDefaults(),
        build: { cache: true, outputs: ['{projectRoot}/dist/'] },
      },
      namedInputs: validNamedInputs(),
    });
    expect(issues.some((i) => i.message.includes('targetDefaults.build.outputs must not be set'))).toBe(true);
  });

  it('rejects a build dependsOn default that would clobber the inferred aggregate', () => {
    const issues = checkWorkspaceConfig({
      plugins: validPlugins(),
      targetDefaults: {
        ...validTargetDefaults(),
        build: { cache: true, dependsOn: ['^build'] },
      },
      namedInputs: validNamedInputs(),
    });
    expect(issues.some((i) => i.message.includes('targetDefaults.build.dependsOn must not be set'))).toBe(true);
  });

  it('rejects a test dependsOn default that would clobber inferred cargo-test', () => {
    const issues = checkWorkspaceConfig({
      plugins: validPlugins(),
      targetDefaults: {
        ...validTargetDefaults(),
        test: { cache: true, dependsOn: ['^build', 'build'] },
      },
      namedInputs: validNamedInputs(),
    });
    expect(issues.some((i) => i.message.includes('targetDefaults.test.dependsOn must not be set'))).toBe(true);
  });

  it('accepts absent or custom non-CI shared globals', () => {
    for (const globals of [undefined, [], ['{workspaceRoot}/config/shared.json']]) {
      const nxJson = validNxJson();
      nxJson.namedInputs = {
        ...validNamedInputs(),
        ...(globals === undefined
          ? {}
          : { default: ['{projectRoot}/**/*', 'sharedGlobals', MARKDOWN], sharedGlobals: globals }),
      };
      expect(checkWorkspaceConfig(nxJson)).toEqual([]);
    }
  });

  it('rejects CI-only shared globals in default but allows explicit workflow inputs', () => {
    const nxJson = validNxJson();
    nxJson.namedInputs = {
      ...validNamedInputs(),
      default: ['{projectRoot}/**/*', 'sharedGlobals'],
      sharedGlobals: ['{workspaceRoot}/.github/workflows/ci.yml'],
    };
    expect(checkWorkspaceConfig(nxJson).some((issue) => issue.message.includes('CI-only sharedGlobals'))).toBe(true);
    nxJson.namedInputs = {
      ...validNamedInputs(),
      sharedGlobals: ['{workspaceRoot}/.github/workflows/ci.yml'],
    };
    nxJson.targetDefaults = { ...validTargetDefaults(), workflowLint: { inputs: ['sharedGlobals'] } };
    expect(checkWorkspaceConfig(nxJson)).toEqual([]);
  });

  it("requires the checkout's own Nx cache directory", () => {
    for (const cacheDirectory of [undefined, '/tmp/nx-cache', '.cache/nx']) {
      const issues = checkWorkspaceConfig({ ...validNxJson(), cacheDirectory });
      expect(issues.map((issue) => issue.message)).toEqual([
        'cacheDirectory must be ".nx/cache". ' +
          "Without it Nx keeps the task cache and its database in a per-user ~/.nx/<id> shared by every checkout, not in the checkout's own .nx.",
      ]);
    }
  });
});

describe('pure core: applyWorkspaceConfig', () => {
  it("sets the checkout's own Nx cache directory, once", () => {
    for (const cacheDirectory of [undefined, '/tmp/nx-cache']) {
      const nxJson: Record<string, unknown> = { ...validNxJson(), cacheDirectory };
      expect(applyWorkspaceConfig(nxJson)).toBe(true);
      expect(nxJson.cacheDirectory).toBe('.nx/cache');
      expect(checkWorkspaceConfig(nxJson)).toEqual([]);
      expect(applyWorkspaceConfig(nxJson)).toBe(false);
    }
  });

  it('removes workspace-wide lint commands while preserving shared cache policy', () => {
    const nxJson = {
      ...validNxJson(),
      targetDefaults: {
        ...validTargetDefaults(),
        lint: {
          cache: true,
          executor: 'nx:run-commands',
          dependsOn: ['typecheck-tests', 'cargo-lint'],
          inputs: ['default'],
          outputs: ['dist/'],
          options: { command: 'eslint packages/*/src' },
        },
      },
    };
    expect(checkWorkspaceConfig(nxJson).some((issue) => issue.message.includes('targetDefaults.lint.'))).toBe(true);
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    expect(nxJson.targetDefaults.lint).toMatchObject({ cache: true });
    expect(Object.keys(nxJson.targetDefaults.lint)).toEqual(['cache']);
    expect(checkWorkspaceConfig(nxJson)).toEqual([]);
    expect(applyWorkspaceConfig(nxJson)).toBe(false);
  });

  it('preserves lint input extensions that retain inferred inputs and dependency declarations', () => {
    const inputs = ['...', '^production', '{workspaceRoot}/tooling/lint-extra/**/*'];
    const nxJson = {
      ...validNxJson(),
      targetDefaults: { ...validTargetDefaults(), lint: { cache: true, inputs } },
    };
    expect(checkWorkspaceConfig(nxJson)).toEqual([]);
    expect(applyWorkspaceConfig(nxJson)).toBe(false);
    expect(nxJson.targetDefaults.lint.inputs).toEqual(inputs);
    for (const invalidInputs of [['^production'], ['...', 'default'], ['default', '^production']]) {
      const invalid = {
        ...validNxJson(),
        targetDefaults: { ...validTargetDefaults(), lint: { cache: true, inputs: invalidInputs } },
      };
      expect(checkWorkspaceConfig(invalid).some((issue) => issue.message.includes('targetDefaults.lint.inputs'))).toBe(
        true,
      );
      expect(applyWorkspaceConfig(invalid)).toBe(true);
      expect(Object.keys(invalid.targetDefaults.lint)).toEqual(['cache']);
    }
  });

  it('returns false for already-valid config', () => {
    const nxJson = validNxJson();
    expect(applyWorkspaceConfig(nxJson)).toBe(false);
  });

  it('strips a build outputs default so the inferred aggregate claims nothing', () => {
    const nxJson = {
      ...validNxJson(),
      targetDefaults: {
        ...validTargetDefaults(),
        build: { cache: true, outputs: ['{projectRoot}/dist/', '{projectRoot}/dist-node/'] },
      },
    };
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    const build = expectRecord(expectRecord(nxJson.targetDefaults).build);
    expect(build).toEqual({ cache: true });
  });

  it('strips a build dependsOn default so the inferred host-aware edge survives', () => {
    const nxJson = {
      ...validNxJson(),
      targetDefaults: {
        ...validTargetDefaults(),
        build: { cache: true, dependsOn: ['^build'] },
      },
    };
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    const build = expectRecord(expectRecord(nxJson.targetDefaults).build);
    expect(build).toEqual({ cache: true });
  });

  it('strips a test dependsOn default so inferred cargo-test survives', () => {
    const nxJson = {
      ...validNxJson(),
      targetDefaults: {
        ...validTargetDefaults(),
        test: { cache: true, dependsOn: ['^build', 'build'] },
      },
    };
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    const test = expectRecord(expectRecord(nxJson.targetDefaults).test);
    expect(test).toEqual({ cache: true });
  });

  it('fixes missing plugins', () => {
    const nxJson: Record<string, unknown> = {
      plugins: [],
      targetDefaults: validTargetDefaults(),
      namedInputs: validNamedInputs(),
    };
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    const pluginNames = readPluginNames(nxJson.plugins);
    expect(pluginNames).not.toContain('@nx/js/typescript');
    expect(pluginNames).toContain('@smoothbricks/nx-plugin');
  });

  it('keeps configured plugin entries and their order through two policy runs', () => {
    const configured = {
      plugin: '@smoothbricks/nx-plugin',
      options: { custom: { owner: 'declared-owner', enabled: true } },
      include: ['packages/owned/**'],
      exclude: ['packages/foreign/**'],
    };
    const scoped = { ...configured, include: ['targets/owned/**'] };
    const plugins = ['example:before', configured, scoped, 'example:after'];
    const original = JSON.stringify(plugins);
    const nxJson = { ...validNxJson(), plugins };
    expect(applyWorkspaceConfig(nxJson)).toBe(false);
    expect(JSON.stringify(nxJson.plugins)).toBe(original);
    expect(nxJson.plugins[1]).toBe(configured);
    expect(nxJson.plugins[2]).toBe(scoped);
    expect(applyWorkspaceConfig(nxJson)).toBe(false);
    expect(JSON.stringify(nxJson.plugins)).toBe(original);
  });

  it('removes colon target defaults', () => {
    const nxJson = {
      ...validNxJson(),
      targetDefaults: {
        ...validTargetDefaults(),
        'build:wasm': { cache: true },
      },
    };
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    expect(expectRecord(nxJson.targetDefaults)['build:wasm']).toBeUndefined();
  });

  it('removes static test typecheck defaults so inference owns clean-output prerequisites', () => {
    const nxJson = {
      ...validNxJson(),
      targetDefaults: {
        ...validTargetDefaults(),
        'typecheck-tests': {
          dependsOn: ['typecheck'],
          options: { command: 'ttsc -p tsconfig.test.json --noEmit' },
        },
      },
    };

    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    expect(expectRecord(nxJson.targetDefaults)['typecheck-tests']).toBeUndefined();
  });

  it('fixes imprecise production inputs', () => {
    const nxJson: Record<string, unknown> = {
      plugins: validPlugins(),
      targetDefaults: validTargetDefaults(),
      namedInputs: {
        ...validNamedInputs(),
        production: ['default', '{projectRoot}/**/*'],
      },
    };
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    const namedInputs = expectRecord(nxJson.namedInputs);
    expect(namedInputs.production).toEqual([
      '{projectRoot}/src/**/*',
      '{projectRoot}/package.json',
      '!{projectRoot}/**/__tests__/**',
      '!{projectRoot}/**/*.test.*',
      '!{projectRoot}/**/*.spec.*',
      MARKDOWN,
    ]);
  });

  it('strips Rust crate sources from production and keeps its other inputs', () => {
    const nxJson: Record<string, unknown> = {
      ...validNxJson(),
      namedInputs: {
        ...validNamedInputs(),
        production: ['{projectRoot}/src/**/*', '{projectRoot}/crates/**/*', '{projectRoot}/package.json', MARKDOWN],
      },
    };
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    expect(expectRecord(nxJson.namedInputs).production).toEqual([
      '{projectRoot}/src/**/*',
      '{projectRoot}/package.json',
      MARKDOWN,
    ]);
    expect(checkWorkspaceConfig(nxJson)).toEqual([]);
    expect(applyWorkspaceConfig(nxJson)).toBe(false);

    const rustOnly: Record<string, unknown> = {
      ...validNxJson(),
      namedInputs: {
        ...validNamedInputs(),
        production: ['{projectRoot}/src/**/*.rs', '{projectRoot}/Cargo.toml', MARKDOWN],
      },
    };
    expect(applyWorkspaceConfig(rustOnly)).toBe(true);
    expect(rustOnly.namedInputs).toEqual(validNamedInputs());
  });

  // A README or spec edit re-keyed every task of its project and, through `^default`/`^production`, of every
  // project depending on it: 39 tasks for one package README in this repository.
  it('keeps Markdown out of default and production, appending the exclusion to custom definitions', () => {
    const nxJson = validNxJson();
    nxJson.namedInputs = {
      default: ['{projectRoot}/**/*', 'custom'],
      production: ['{projectRoot}/src/**/*.py', '{projectRoot}/pyproject.toml'],
      custom: ['{workspaceRoot}/config/shared.json'],
    };
    expect(checkWorkspaceConfig(nxJson).map((issue) => issue.message)).toEqual([
      "namedInputs.default must exclude {projectRoot}/**/*.md: Markdown is no task's input unless a target names it.",
      "namedInputs.production must exclude {projectRoot}/**/*.md: Markdown is no task's input unless a target names it.",
    ]);
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    expect(nxJson.namedInputs).toEqual({
      default: ['{projectRoot}/**/*', 'custom', MARKDOWN],
      production: ['{projectRoot}/src/**/*.py', '{projectRoot}/pyproject.toml', MARKDOWN],
      custom: ['{workspaceRoot}/config/shared.json'],
    });
    expect(applyWorkspaceConfig(nxJson)).toBe(false);
    expect(checkWorkspaceConfig(nxJson)).toEqual([]);

    const fresh: Record<string, unknown> = { plugins: validPlugins(), targetDefaults: validTargetDefaults() };
    applyWorkspaceConfig(fresh);
    expect(fresh.namedInputs).toEqual(validNamedInputs());
  });

  it('accepts custom precise production inputs unchanged', () => {
    const nxJson: Record<string, unknown> = {
      ...validNxJson(),
      namedInputs: {
        ...validNamedInputs(),
        production: [
          '{projectRoot}/src/**/*.py',
          '{projectRoot}/pyproject.toml',
          { json: '{projectRoot}/package.json', excludeFields: ['nx'] },
          '!{projectRoot}/**/*.test.*',
          MARKDOWN,
        ],
      },
    };
    expect(applyWorkspaceConfig(nxJson)).toBe(false);
  });
  it('migrates only a CI-only sharedGlobals reference and retains explicit workflow targets', () => {
    const nxJson = validNxJson();
    nxJson.namedInputs = {
      ...validNamedInputs(),
      default: ['{projectRoot}/**/*', 'sharedGlobals', 'custom', MARKDOWN],
      sharedGlobals: ['{workspaceRoot}/.github/workflows/ci.yml'],
      custom: ['{workspaceRoot}/config/shared.json'],
      lint: ['sharedGlobals'],
    };
    nxJson.targetDefaults = { ...validTargetDefaults(), workflowLint: { inputs: ['sharedGlobals'] } };
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    expect(expectRecord(nxJson.namedInputs)).toEqual({
      ...validNamedInputs(),
      default: ['{projectRoot}/**/*', 'custom', MARKDOWN],
      sharedGlobals: ['{workspaceRoot}/.github/workflows/ci.yml'],
      custom: ['{workspaceRoot}/config/shared.json'],
      lint: ['sharedGlobals'],
    });
    expect(expectRecord(nxJson.targetDefaults).workflowLint).toEqual({ inputs: ['sharedGlobals'] });
    expect(expectRecord(nxJson.namedInputs).lint).toEqual(['sharedGlobals']);
    expect(applyWorkspaceConfig(nxJson)).toBe(false);
    expect(checkWorkspaceConfig(nxJson)).toEqual([]);
  });

  it('preserves a custom non-CI sharedGlobals definition and its default reference', () => {
    const nxJson = validNxJson();
    nxJson.namedInputs = {
      ...validNamedInputs(),
      default: ['{projectRoot}/**/*', 'sharedGlobals', MARKDOWN],
      sharedGlobals: ['{workspaceRoot}/config/shared.json'],
    };
    expect(applyWorkspaceConfig(nxJson)).toBe(false);
    expect(expectRecord(nxJson.namedInputs).sharedGlobals).toEqual(['{workspaceRoot}/config/shared.json']);
    expect(expectRecord(nxJson.namedInputs).default).toEqual(['{projectRoot}/**/*', 'sharedGlobals', MARKDOWN]);
  });
});

// ---------------------------------------------------------------------------
// Layer 2: Tree-based function tests
// ---------------------------------------------------------------------------

describe("pure core: Nx 24's list form of a target default", () => {
  /** A catch-all build entry: no filter, so it applies to every build target, and it caches. */
  function catchAllBuild(): Record<string, unknown> {
    return { '//': 'Default outputs are TS emit.', cache: true, inputs: ['default', '^production'] };
  }

  /** An entry only nx:noop builds take. */
  function noopBuild(): Record<string, unknown> {
    return {
      '//': 'An nx:noop build runs nothing.',
      filter: { executor: 'nx:noop' },
      inputs: [{ externalDependencies: [] }],
    };
  }

  /** The list-form defaults a consumer wrote for build, test, lint and two targets the policy does not own. */
  function listFormNxJson(build: Record<string, unknown>[]): Record<string, unknown> {
    return {
      ...validNxJson(),
      targetDefaults: {
        '*': [{ '//': 'every target', filter: { executor: 'nx:run-commands' }, inputs: ['...', 'bunToolchain'] }],
        build,
        'tsc-js': [{ '//': 'emit', dependsOn: ['^tsc-js'], inputs: ['production'] }, noopBuild()],
        test: [
          { '//': 'tests', cache: true, inputs: ['default', '^production'] },
          { filter: { executor: '@smoothbricks/nx-plugin:bounded-exec' }, inputs: ['...', 'nxBoundedExec'] },
          { filter: { executor: 'nx:noop' }, inputs: [{ externalDependencies: [] }] },
        ],
        lint: [
          { '//': 'type-aware lint', cache: true, inputs: ['...', '^production', 'nxPluginReach'] },
          { '//': 'verdicts', filter: { executor: '@smoothbricks/nx-plugin:all-verdicts' }, inputs: ['...', 'v'] },
          { '//': 'noop lint', filter: { executor: 'nx:noop' }, inputs: [{ externalDependencies: [] }] },
        ],
      },
    };
  }

  it('validates the list form clean and leaves it byte-identical through update', () => {
    const nxJson = listFormNxJson([catchAllBuild(), noopBuild()]);
    const before = JSON.stringify(nxJson);
    expect(checkWorkspaceConfig(nxJson)).toEqual([]);
    expect(applyWorkspaceConfig(nxJson)).toBe(false);
    expect(JSON.stringify(nxJson)).toBe(before);
  });

  it('reports an entry that sets outputs and removes that member alone', () => {
    const withOutputs = { ...noopBuild(), outputs: ['{projectRoot}/dist'] };
    const nxJson = listFormNxJson([catchAllBuild(), withOutputs]);
    expect(checkWorkspaceConfig(nxJson).map((issue) => issue.message)).toEqual([
      'targetDefaults.build.outputs must not be set; @smoothbricks/nx-plugin infers the build aggregate',
    ]);
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    expect(expectRecord(nxJson.targetDefaults).build).toEqual([catchAllBuild(), noopBuild()]);
  });

  it('requires the cache of the entries that apply to every build, and adds a catch-all entry when none exists', () => {
    const nxJson = listFormNxJson([noopBuild()]);
    expect(checkWorkspaceConfig(nxJson).map((issue) => issue.message)).toEqual([
      'targetDefaults.build.cache must be true in an entry without a filter',
    ]);
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    expect(expectRecord(nxJson.targetDefaults).build).toEqual([noopBuild(), { cache: true }]);
    expect(checkWorkspaceConfig(nxJson)).toEqual([]);
  });

  it('reports a filtered entry whose cache is not true and removes that member alone', () => {
    const nxJson = listFormNxJson([catchAllBuild(), { ...noopBuild(), cache: null }]);
    expect(checkWorkspaceConfig(nxJson).map((issue) => issue.message)).toEqual([
      'targetDefaults.build.cache must be true in every entry that sets it',
    ]);
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    expect(expectRecord(nxJson.targetDefaults).build).toEqual([catchAllBuild(), noopBuild()]);
  });

  it('reports and removes a test dependsOn in any entry, and a lint entry that drops the inferred inputs', () => {
    const nxJson = listFormNxJson([catchAllBuild(), noopBuild()]);
    const defaults = expectRecord(nxJson.targetDefaults);
    const filteredTest = { filter: { executor: 'nx:noop' }, dependsOn: ['^build'] };
    const filteredLint = { filter: { executor: '@smoothbricks/nx-plugin:all-verdicts' }, inputs: ['default'] };
    defaults.test = [{ cache: true }, filteredTest];
    defaults.lint = [{ cache: true }, filteredLint];
    expect(checkWorkspaceConfig(nxJson).map((issue) => issue.message)).toEqual([
      'targetDefaults.test.dependsOn must not be set; @smoothbricks/nx-plugin infers the test aggregate',
      'targetDefaults.lint.inputs must not be set; @smoothbricks/nx-plugin infers lint from project sources',
    ]);
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    expect(defaults.test).toEqual([{ cache: true }, { filter: { executor: 'nx:noop' } }]);
    expect(defaults.lint).toEqual([{ cache: true }, { filter: { executor: '@smoothbricks/nx-plugin:all-verdicts' } }]);
  });

  it('refuses "..." or leaked inputs on nx:noop build, test, and lint defaults and rewrites them to [{ externalDependencies: [] }]', () => {
    const leakingNoop = () => ({ filter: { executor: 'nx:noop' }, inputs: ['...', { externalDependencies: [] }] });
    const nxJson = listFormNxJson([catchAllBuild(), leakingNoop()]);
    const defaults = expectRecord(nxJson.targetDefaults);
    defaults.test = [{ cache: true, inputs: ['default', '^production'] }, leakingNoop()];
    defaults.lint = [{ cache: true }, leakingNoop()];
    expect(checkWorkspaceConfig(nxJson).map((issue) => issue.message)).toEqual([
      'targetDefaults.build nx:noop entry inputs must be [{ "externalDependencies": [] }] without "..." or other inputs',
      'targetDefaults.test nx:noop entry inputs must be [{ "externalDependencies": [] }] without "..." or other inputs',
      'targetDefaults.lint nx:noop entry inputs must be [{ "externalDependencies": [] }] without "..." or other inputs',
    ]);
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    expect(defaults.build).toEqual([
      catchAllBuild(),
      { filter: { executor: 'nx:noop' }, inputs: [{ externalDependencies: [] }] },
    ]);
    expect(defaults.test).toEqual([
      { cache: true, inputs: ['default', '^production'] },
      { filter: { executor: 'nx:noop' }, inputs: [{ externalDependencies: [] }] },
    ]);
    expect(defaults.lint).toEqual([
      { cache: true },
      { filter: { executor: 'nx:noop' }, inputs: [{ externalDependencies: [] }] },
    ]);
    expect(checkWorkspaceConfig(nxJson)).toEqual([]);
  });

  it('refuses a target default that is neither an object nor a list of objects, and leaves it as written', () => {
    for (const build of ['build', [catchAllBuild(), 'noop']]) {
      const nxJson = { ...validNxJson(), targetDefaults: { build } };
      expect(checkWorkspaceConfig(nxJson).map((issue) => issue.message)).toEqual([
        'targetDefaults.build must be an object or a list of objects; smoo does not rewrite it',
      ]);
      applyWorkspaceConfig(nxJson);
      expect(expectRecord(nxJson.targetDefaults).build).toEqual(build);
    }
  });

  it('refuses a targetDefaults that is not an object and leaves it as written', () => {
    const nxJson = { ...validNxJson(), targetDefaults: [] };
    expect(checkWorkspaceConfig(nxJson).map((issue) => issue.message)).toEqual([
      'targetDefaults must be an object; smoo does not rewrite it',
      'targetDefaults.build.cache must be true',
    ]);
    applyWorkspaceConfig(nxJson);
    expect(nxJson.targetDefaults).toEqual([]);
  });

  it('removes only the list entries that name the retired clean executor', () => {
    const kept = { filter: { executor: 'nx:noop' }, inputs: [] };
    const nxJson = listFormNxJson([catchAllBuild(), noopBuild()]);
    const defaults = expectRecord(nxJson.targetDefaults);
    defaults.clean = [{ executor: '@smoothbricks/nx-plugin:clean-outputs' }, kept];
    expect(checkWorkspaceConfig(nxJson).map((issue) => issue.message)).toEqual([
      'targetDefaults.clean names the retired @smoothbricks/nx-plugin:clean-outputs; run smoo monorepo update to remove it',
    ]);
    expect(applyWorkspaceConfig(nxJson)).toBe(true);
    expect(defaults.clean).toEqual([kept]);
  });
});
describe('Tree: checkWorkspaceConfigTree', () => {
  it('returns issue when nx.json missing', () => {
    const tree = createTreeWithEmptyWorkspace();
    // createTreeWithEmptyWorkspace creates an nx.json, remove it
    tree.delete('nx.json');
    const issues = checkWorkspaceConfigTree(tree);
    expect(issues).toHaveLength(1);
    expect(issues[0].message).toBe('nx.json not found');
  });

  it('detects missing plugins', () => {
    const tree = createTreeWithEmptyWorkspace();
    writeJson(tree, 'nx.json', {
      cacheDirectory: '.nx/cache',
      plugins: [],
      targetDefaults: validTargetDefaults(),
      namedInputs: validNamedInputs(),
    });

    const issues = checkWorkspaceConfigTree(tree);
    expect(issues.length).toBe(1);
    expect(issues.some((i) => i.message.includes('plugins must include @smoothbricks/nx-plugin'))).toBe(true);
  });

  it('returns no issues for valid config', () => {
    const tree = createTreeWithEmptyWorkspace();
    writeJson(tree, 'nx.json', validNxJson());

    expect(checkWorkspaceConfigTree(tree)).toEqual([]);
  });
});

describe('Tree: applyWorkspaceConfigTree', () => {
  it('returns false when nx.json missing', () => {
    const tree = createTreeWithEmptyWorkspace();
    tree.delete('nx.json');
    expect(applyWorkspaceConfigTree(tree)).toBe(false);
  });

  it('fixes missing plugins and writes back to tree', () => {
    const tree = createTreeWithEmptyWorkspace();
    writeJson(tree, 'nx.json', {
      plugins: [],
      targetDefaults: validTargetDefaults(),
      namedInputs: validNamedInputs(),
    });

    expect(applyWorkspaceConfigTree(tree)).toBe(true);

    const nxJson = readJson(tree, 'nx.json');
    const pluginNames = readPluginNames(nxJson.plugins);
    expect(pluginNames).not.toContain('@nx/js/typescript');
    expect(pluginNames).toContain('@smoothbricks/nx-plugin');

    // Tree version now passes check
    expect(checkWorkspaceConfigTree(tree)).toEqual([]);
  });

  it('preserves configured plugin options and filters in the real Nx tree through two updates', () => {
    const tree = createTreeWithEmptyWorkspace();
    const configured = {
      plugin: '@smoothbricks/nx-plugin',
      options: { custom: { owner: 'declared-owner', enabled: true } },
      include: ['packages/owned/**'],
      exclude: ['packages/foreign/**'],
    };
    const plugins = ['example:before', configured, 'example:after'];
    writeJson(tree, 'nx.json', { ...validNxJson(), plugins });
    const original = tree.read('nx.json', 'utf8');
    expect(applyWorkspaceConfigTree(tree)).toBe(false);
    expect(applyWorkspaceConfigTree(tree)).toBe(false);
    expect(tree.read('nx.json', 'utf8')).toBe(original);
    expect(readJson(tree, 'nx.json').plugins).toEqual(plugins);
  });

  it('does not serialize an unchanged raw JSONC configuration or remove its comments', () => {
    const tree = createTreeWithEmptyWorkspace();
    const configured = {
      plugin: '@smoothbricks/nx-plugin',
      options: { custom: { owner: 'declared-owner', enabled: true } },
      include: ['packages/owned/**'],
      exclude: ['packages/foreign/**'],
    };
    const raw = JSON.stringify({ ...validNxJson(), plugins: [configured] }, null, 2).replace(
      '"plugin":',
      '/* scoped plugin options must remain authored */ "plugin":',
    );
    tree.write('nx.json', `${raw}\n`);
    const original = tree.read('nx.json', 'utf8');
    expect(applyWorkspaceConfigTree(tree)).toBe(false);
    expect(applyWorkspaceConfigTree(tree)).toBe(false);
    expect(tree.read('nx.json', 'utf8')).toBe(original);
  });

  it('reports malformed plugin values and never replaces them with a default entry', () => {
    for (const plugins of [
      null,
      'not-an-array',
      [{ plugin: 42 }],
      [{ plugin: '@smoothbricks/nx-plugin', include: 42 }],
    ]) {
      const nxJson = { ...validNxJson(), plugins };
      const original = JSON.stringify(plugins);
      expect(checkWorkspaceConfig(nxJson).some((issue) => issue.message.startsWith('plugins is malformed:'))).toBe(
        true,
      );
      expect(applyWorkspaceConfig(nxJson)).toBe(false);
      expect(JSON.stringify(nxJson.plugins)).toBe(original);
    }
  });

  it('returns false when config already valid', () => {
    const tree = createTreeWithEmptyWorkspace();
    writeJson(tree, 'nx.json', validNxJson());

    expect(applyWorkspaceConfigTree(tree)).toBe(false);
  });

  it('fixes build target defaults via tree', () => {
    const tree = createTreeWithEmptyWorkspace();
    writeJson(tree, 'nx.json', {
      plugins: validPlugins(),
      targetDefaults: { build: { cache: false, outputs: ['{projectRoot}/dist/'] } },
      namedInputs: validNamedInputs(),
    });

    expect(applyWorkspaceConfigTree(tree)).toBe(true);

    const nxJson = readJson(tree, 'nx.json');
    expect(expectRecord(nxJson.targetDefaults).build).toEqual({ cache: true });
    expect(expectRecord(nxJson.targetDefaults).clean).toBeUndefined();
  });

  it('refuses and removes the retired clean target default', () => {
    const nxJson: Record<string, unknown> = {
      plugins: validPlugins(),
      targetDefaults: {
        ...validTargetDefaults(),
        clean: { executor: '@smoothbricks/nx-plugin:clean-outputs', cache: false },
      },
      namedInputs: validNamedInputs(),
    };
    expect(checkWorkspaceConfig(nxJson).map((issue) => issue.message)).toContain(
      'targetDefaults.clean names the retired @smoothbricks/nx-plugin:clean-outputs; run smoo monorepo update to remove it',
    );

    expect(applyWorkspaceConfig(nxJson)).toBe(true);

    expect(nxJson.targetDefaults).toEqual(validTargetDefaults());
  });
});

// ---------------------------------------------------------------------------
// Layer 3: Filesystem wrapper integration test
// ---------------------------------------------------------------------------

describe('filesystem: checkWorkspaceConfigPolicy / applyWorkspaceConfigPolicy', () => {
  it('round-trips check/apply on real temp directory', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-ws-policy-'));
    try {
      await writeJsonFile(join(root, 'nx.json'), {
        plugins: [],
        targetDefaults: {
          build: { cache: false },
          'typecheck-tests': {
            dependsOn: ['typecheck'],
            options: { command: 'ttsc -p tsconfig.test.json --noEmit' },
          },
        },
        namedInputs: validNamedInputs(),
      });

      const issues = checkWorkspaceConfigPolicy(root);
      expect(issues.length).toBeGreaterThan(0);
      // Filesystem wrapper uses absolute paths
      expect(issues[0].path).toBe(join(root, 'nx.json'));

      expect(applyWorkspaceConfigPolicy(root)).toBe(true);

      const nxJson = expectRecord(JSON.parse(await readFile(join(root, 'nx.json'), 'utf8')));
      const pluginNames = readPluginNames(nxJson.plugins);
      expect(pluginNames).not.toContain('@nx/js/typescript');
      expect(expectRecord(nxJson.targetDefaults)['typecheck-tests']).toBeUndefined();
      expect(nxJson.cacheDirectory).toBe('.nx/cache');

      // No issues after fix
      expect(checkWorkspaceConfigPolicy(root)).toEqual([]);
      expect(applyWorkspaceConfigPolicy(root)).toBe(false);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('reports issue when nx.json is missing', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-ws-policy-'));
    try {
      const issues = checkWorkspaceConfigPolicy(root);
      expect(issues).toHaveLength(1);
      expect(issues[0].message).toBe('nx.json not found or invalid');

      expect(applyWorkspaceConfigPolicy(root)).toBe(false);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

// ---------------------------------------------------------------------------
// Test-local file helper (for filesystem integration tests only)
// ---------------------------------------------------------------------------

async function writeJsonFile(path: string, value: unknown): Promise<void> {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, `${JSON.stringify(value, null, 2)}\n`);
}

function expectRecord(value: unknown): Record<string, unknown> {
  if (!isRecord(value)) {
    throw new Error('expected object');
  }
  return value;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function readPluginNames(value: unknown): unknown[] {
  if (!Array.isArray(value)) {
    throw new Error('expected plugins array');
  }
  const plugins: unknown[] = value;
  return plugins.map((plugin) => (typeof plugin === 'string' ? plugin : expectRecord(plugin).plugin));
}

describe('managed-file sync registration', () => {
  it('preserves other generators and is idempotent', () => {
    const nxJson = { sync: { applyChanges: true, globalGenerators: ['example:sync'] } };
    applyWorkspaceConfig(nxJson);
    expect(nxJson.sync).toEqual({
      applyChanges: true,
      globalGenerators: ['example:sync', '@smoothbricks/nx-plugin:managed-files'],
    });
    expect(applyWorkspaceConfig(nxJson)).toBe(false);
  });
});
