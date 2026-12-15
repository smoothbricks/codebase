import { afterEach, describe, expect, it, spyOn } from 'bun:test';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import {
  BOUNDED_TEST_EXECUTOR,
  BOUNDED_TEST_IDLE_TIMEOUT_MS,
  BOUNDED_TEST_KILL_AFTER_MS,
  BUN_TEST_TIMEOUT_FLAG as TIMEOUT_FLAG,
} from '@smoothbricks/nx-plugin/bounded-test-policy';
import { CROSS_CHECK_SCRIPT_COMMAND } from '@smoothbricks/nx-plugin/cross-check-policy';
import { generateManagedFiles } from '@smoothbricks/nx-plugin/managed-files/generator';
import { FsTree } from 'nx/src/generators/tree.js';
import { listPublicPackages, listPublishablePackages } from '../lib/workspace.js';
import { projectTargetsFromNxProjects } from '../nx/index.js';
import { validateCommitMessage } from './commit-msg.js';
import { finishManagedFiles } from './managed-fs.js';
import {
  applyFixableMonorepoDefaults,
  applyNxPatchDefaults,
  applyNxPluginDefaults,
  applyNxProjectNameDefaults,
  applyPublicPackageDefaults,
  applyRootScriptDefaults,
  applyWorkspaceDependencyDefaults,
  listValidCommitScopes,
  validateAggregateMemberCache,
  validateCacheOnlyAggregatesUncached,
  validateDisjointTsconfigs,
  validateExplicitTaskInputs,
  validateNoStaleTestOutput,
  validateNxProjectNames,
  validateNxReleaseConfig,
  validatePublicTags,
  validateRootPackagePolicy,
  validateSingletonPeerDependencies,
  validateTestFileLocations,
  validateWorkspaceDependencies,
} from './package-policy.js';

async function reconcileManagedFiles(root: string): Promise<void> {
  const tree = new FsTree(root, false);
  finishManagedFiles(root, tree, await generateManagedFiles(tree, {}), 'update');
}

const buildOutputDependencies = [
  '^build',
  '*-js',
  '*-web',
  '*-html',
  '*-css',
  '*-android',
  '*-native',
  '*-napi',
  '*-bun',
  '*-wasm',
];

// Nx hashes a cached target that names no inputs over every file under its project root, ignoring nx.json's
// `default`: with Markdown excluded there, a README edit still re-keyed the project's tests and aggregates.
describe('cached targets name their inputs', () => {
  afterEach(() => {
    console.error = originalConsoleError;
  });

  it('refuses a cached target that leaves its inputs to Nx, and nothing else', () => {
    const errors = captureConsoleErrors();
    const failures = validateExplicitTaskInputs([
      {
        project: 'app',
        targets: ['build', 'lint', 'serve', 'test'],
        targetCache: new Map([
          ['build', true],
          ['lint', true],
          ['serve', false],
          ['test', true],
        ]),
        // An empty inputs list is still explicitly declared.
        targetInputs: new Map([
          ['build', ['default', '^default']],
          ['lint', []],
        ]),
      },
    ]);
    expect(failures).toBe(1);
    expect(errors).toEqual([
      'app:test: cached target declares no inputs, so Nx hashes every file under its project root and ignores nx.json\'s default named input; declare its inputs, or give "test" a targetDefaults entry with "inputs": ["default", "^default"]',
    ]);
  });
});

describe('cached aggregates run cached members', () => {
  afterEach(() => {
    console.error = originalConsoleError;
  });

  it('refuses a member of a cached aggregate that states no cache, and nothing else', () => {
    const run = 'bounded-exec';
    // Every edge form Nx accepts, through the projection the validator reads in production. Local members, which
    // this policy judges: `app:unit-a`, `{ projects: ['app'] }`, and the patterns `unit-@(c|d)` and `test-shard*`.
    // Not local: `^typecheck` and `{ dependencies: true }` are the dependencies' targets, `{ projects: ['other'] }`
    // is another project's.
    const projects = projectTargetsFromNxProjects({
      app: {
        root: 'packages/app',
        targets: {
          bench: { executor: run },
          build: { executor: run },
          lint: { executor: run },
          serve: { executor: 'nx:noop', cache: false, dependsOn: ['bench'] },
          test: {
            executor: 'nx:noop',
            cache: true,
            dependsOn: [
              '^typecheck',
              { target: 'build', dependencies: true },
              { target: 'lint', projects: ['other'] },
              'app:unit-a',
              { target: 'unit-b', projects: ['app'] },
              'unit-@(c|d)',
              'test-shard*',
              'test-host',
            ],
          },
          'test-host': { executor: run, cache: false },
          'test-shard1': { executor: run },
          'test-shard2': { executor: run, cache: true, dependsOn: ['warm'] },
          typecheck: { executor: run },
          'unit-a': { executor: run },
          'unit-b': { executor: run },
          'unit-c': { executor: run },
          'unit-d': { executor: run, cache: true },
          warm: { executor: run },
        },
      },
      other: { root: 'packages/other', targets: { lint: { executor: run } } },
    });
    expect(projects.find((project) => project.project === 'app')?.localTargetDependencies?.get('test')).toEqual([
      'unit-a',
      'unit-b',
      'unit-c',
      'unit-d',
      'test-shard1',
      'test-shard2',
      'test-host',
    ]);
    const errors = captureConsoleErrors();
    expect(validateAggregateMemberCache(projects)).toBe(4);
    const refusal = (member: string) =>
      `app:${member}: the cached aggregate app:test runs it, but it states no "cache", so Nx never caches it and every run executes it again; state "cache": true with its inputs`;
    expect(errors).toEqual(['unit-a', 'unit-b', 'unit-c', 'test-shard1'].map(refusal));
  });
});

describe('only aggregates are uncached', () => {
  afterEach(() => {
    console.error = originalConsoleError;
  });

  it('refuses an uncached target that runs work, and passes aggregates and cached targets', () => {
    const projects = projectTargetsFromNxProjects({
      app: {
        root: 'packages/app',
        targets: {
          bench: { executor: 'nx:run-commands', cache: false, options: { command: 'cargo bench' } },
          build: { executor: 'nx:run-commands', cache: true, options: { command: 'tsc' } },
          'cli-native': { executor: 'nx:noop', cache: false, dependsOn: ['build'] },
          deploy: {
            executor: 'nx:run-commands',
            cache: false,
            options: { command: 'smoo wrangler deploy-stage --stage {args.stage}' },
          },
          clean: { executor: '@smoothbricks/nx-plugin:clean-outputs', cache: false },
          lint: { executor: 'nx:run-script', cache: false, options: { script: 'lint' } },
          serve: { executor: 'nx:run-commands', cache: false, options: { command: 'vite' } },
          test: { cache: false, dependsOn: ['build'] },
        },
      },
    });
    const errors = captureConsoleErrors();
    expect(validateCacheOnlyAggregatesUncached(projects)).toBe(5);
    const refusal = (target: string, executor: string) =>
      `app:${target}: "cache": false on a target that runs ${executor}; only an aggregate (nx:noop, or a target that runs nothing and only depends on others) is uncached. Declare the inputs and outputs of what it runs and cache it: a long-running service is "continuous": true, a fetch keys on its lockfile, and what it reads of the host is a runtime input`;
    expect(errors).toEqual([
      refusal('bench', 'nx:run-commands'),
      refusal('clean', '@smoothbricks/nx-plugin:clean-outputs'),
      // A wrangler deploy is no exception: the plugin's own is cached, keyed on its artifact and stage.
      refusal('deploy', 'nx:run-commands'),
      refusal('lint', 'nx:run-script'),
      refusal('serve', 'nx:run-commands'),
    ]);
  });
});

describe('root smoo monorepo policy', () => {
  afterEach(() => {
    console.error = originalConsoleError;
  });

  it('fixes root scripts and Nx plugin defaults', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      await writeJson(
        join(root, 'package.json'),
        validRootPackage({ scripts: { lint: 'nx affected -t lint' }, nx: {} }),
      );
      await writeJson(join(root, 'nx.json'), validNxJson());

      expect(validateRootPackagePolicy(root)).toBe(10);
      expect(validateNxReleaseConfig(root)).toBe(7);

      applyFixableMonorepoDefaults(root);

      const rootPackage = await readJson(join(root, 'package.json'));
      const nxJson = await readJson(join(root, 'nx.json'));
      expect(rootPackage.scripts).toEqual({
        'check:linux': CROSS_CHECK_SCRIPT_COMMAND,
        'clean:node_modules':
          'rm -rf node_modules && find e* t* p* -type d -name node_modules -print0 | xargs -0 rm -rvf',
        'format:changed': 'git-format-staged --config .git-format-staged.yml --also-unstaged',
        'format:staged': 'git-format-staged --config .git-format-staged.yml',
        lint: 'nx run-many -t lint',
        'lint:fix': 'git-format-staged --config .git-format-staged.yml --unstaged',
        postinstall: 'bun tooling/direnv/developer-links.ts',
      });
      expect(rootPackage).toMatchObject({ nx: { includedScripts: [] } });
      expect(rootPackage.overrides).toEqual({ nx: '24.1.1' });
      expect(rootPackage.patchedDependencies).toEqual({ 'nx@24.1.1': 'patches/nx@24.1.1.patch' });
      expect(nxJson.namedInputs).toEqual(validNamedInputs());
      expect(nxJson.targetDefaults).toEqual(validTargetDefaults());
      expect(nxJson.plugins).toEqual(['@smoothbricks/nx-plugin']);
      expect(nxJson.cacheDirectory).toBe('.nx/cache');
      expect(validateRootPackagePolicy(root)).toBe(0);
      expect(validateNxReleaseConfig(root)).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  // The managed `clean` ran every project's inferred `clean` target, which deleted declared outputs file by file; an
  // older form also ended with `nx reset`. Build state is removed whole instead (cowshed rm, mbx gc).
  it.each([
    ['nx run-many -t clean', false],
    ['nx run-many -t clean; nx reset', false],
    ['bun scripts/tidy.ts', true],
  ] as const)('removes a root clean script that runs %s unless the repository owns it', async (clean, kept) => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      await writeJson(join(root, 'package.json'), validRootPackage({ scripts: { clean } }));
      const errors = captureConsoleErrors();

      validateRootPackagePolicy(root);
      expect(
        errors.includes(
          'package.json scripts.clean runs the retired clean target; run smoo monorepo update to remove it',
        ),
      ).toBe(!kept);

      applyRootScriptDefaults(root);

      const { scripts } = await readJson(join(root, 'package.json'));
      if (kept) expect(scripts).toMatchObject({ clean });
      else expect(scripts).not.toHaveProperty('clean');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('accepts the newest published @types/bun under a Bun whose own types are not published', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      const refusal =
        'package.json devDependencies.@types/bun must be an exact version no newer than the packageManager bun version';
      const errorsWith = async (packageManager: string, typesBun: string): Promise<string[]> => {
        await writeJson(
          join(root, 'package.json'),
          validRootPackage({ packageManager, devDependencies: { '@types/bun': typesBun } }),
        );
        const errors = captureConsoleErrors();
        validateRootPackagePolicy(root);
        return errors;
      };

      // The managed shell's canary reports 1.4.6 while 1.4.5 is the newest @types/bun: what runtime sync writes.
      expect(await errorsWith('bun@1.4.6', '1.4.5')).not.toContain(refusal);
      expect(await errorsWith('bun@1.4.6', '1.4.6')).not.toContain(refusal);
      // Types of a Bun newer than the shell's declare what it does not have, and a range names no one version.
      expect(await errorsWith('bun@1.4.6', '1.4.7')).toContain(refusal);
      expect(await errorsWith('bun@1.4.6', '^1.4.5')).toContain(refusal);
      // A declaration that names no exact Bun leaves nothing to compare the types with: reported, not thrown.
      expect(await errorsWith('bun@^1.4.6', '1.4.5')).toContain(refusal);
      expect(await errorsWith('bun@latest', '1.4.5')).toContain(refusal);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('writes the managed Nx patch policy into a root config that lacks it', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      await writeJson(join(root, 'package.json'), validRootPackage());
      const errors = captureConsoleErrors();

      validateRootPackagePolicy(root);
      expect(errors).toContain('package.json overrides.nx must be 24.1.1; run smoo monorepo update');
      expect(errors).toContain(
        'package.json patchedDependencies.nx@24.1.1 must be patches/nx@24.1.1.patch; run smoo monorepo update',
      );

      applyNxPatchDefaults(root);

      const rootPackage = await readJson(join(root, 'package.json'));
      expect(rootPackage.overrides).toEqual({ nx: '24.1.1' });
      expect(rootPackage.patchedDependencies).toEqual({ 'nx@24.1.1': 'patches/nx@24.1.1.patch' });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('migrates a served Nx override and repairs drifted Nx patches, keeping unrelated entries', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      await writeJson(
        join(root, 'package.json'),
        validRootPackage({
          overrides: {
            typia: '14.0.6',
            '@nx/js': '24.1.1',
            nx: 'https://example.com/releases/nx-24.1.1.tgz',
          },
          smoo: {
            developerLinks: {
              nx: '../provider/.cache/patched-nx/package',
              '@smoothbricks/lmao': '../provider/packages/lmao',
            },
          },
          patchedDependencies: {
            '@nx/js@24.1.1': 'patches/@nx%2Fjs@24.1.1.patch',
            'nx@24.0.3': 'patches/nx@24.0.3.patch',
            'nx@24.1.1': 'patches/nx@24.1.1.old.patch',
          },
        }),
      );
      const errors = captureConsoleErrors();

      validateRootPackagePolicy(root);
      expect(errors).toContain('package.json overrides.nx must be 24.1.1; run smoo monorepo update');
      expect(errors).toContain(
        'package.json patchedDependencies.nx@24.1.1 must be patches/nx@24.1.1.patch; run smoo monorepo update',
      );
      expect(errors).toContain('package.json patchedDependencies.nx@24.0.3 is obsolete; run smoo monorepo update');
      expect(errors).toContain(
        'package.json smoo.developerLinks.nx is obsolete: the consumer lockfile and patch own Nx; run smoo monorepo update',
      );

      applyNxPatchDefaults(root);

      const rootPackage = await readJson(join(root, 'package.json'));
      expect(rootPackage.overrides).toEqual({ typia: '14.0.6', '@nx/js': '24.1.1', nx: '24.1.1' });
      expect(rootPackage.smoo).toEqual({
        developerLinks: { '@smoothbricks/lmao': '../provider/packages/lmao' },
      });
      expect(rootPackage.patchedDependencies).toEqual({
        '@nx/js@24.1.1': 'patches/@nx%2Fjs@24.1.1.patch',
        'nx@24.1.1': 'patches/nx@24.1.1.patch',
      });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('leaves an already managed Nx patch policy byte-identical on reapply', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      await writeJson(join(root, 'package.json'), validRootPackage());
      applyNxPatchDefaults(root);
      const packagePath = join(root, 'package.json');
      const before = await readFile(packagePath, 'utf8');
      const errors = captureConsoleErrors();

      applyNxPatchDefaults(root);
      validateRootPackagePolicy(root);

      expect(await readFile(packagePath, 'utf8')).toBe(before);
      const nxErrors = errors.filter(
        (line) => line.includes('overrides.nx') || line.includes('patchedDependencies.nx@'),
      );
      expect(nxErrors).toEqual([]);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('skips required overrides.nx and patchedDependencies.nx when smoo.taskRunner is external', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      await writeJson(
        join(root, 'package.json'),
        validRootPackage({
          smoo: { taskRunner: 'external' },
          overrides: {},
          patchedDependencies: {},
        }),
      );
      const errors = captureConsoleErrors();

      validateRootPackagePolicy(root);
      const nxErrors = errors.filter(
        (line) => line.includes('overrides.nx') || line.includes('patchedDependencies.nx@'),
      );
      expect(nxErrors).toEqual([]);

      applyNxPatchDefaults(root);
      const rootPackage = await readJson(join(root, 'package.json'));
      expect(rootPackage.overrides).toEqual({});
      expect(rootPackage.patchedDependencies).toEqual({});
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('rejects broad production named inputs and fixes them precisely', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      await writeJson(join(root, 'package.json'), validRootPackage());
      await writeJson(join(root, 'nx.json'), {
        ...validConfiguredNxJson(),
        namedInputs: {
          default: ['{projectRoot}/**/*', '!{projectRoot}/**/*.md'],
          production: ['default', '{projectRoot}/**/*'],
        },
      });
      const errors = captureConsoleErrors();

      expect(validateNxReleaseConfig(root)).toBe(1);
      expect(errors.join('\n')).toContain('namedInputs.production must enumerate precise production inputs');

      applyNxPluginDefaults(root);

      const nxJson = await readJson(join(root, 'nx.json'));
      expect(nxJson.namedInputs).toEqual(validNamedInputs());
      expect(validateNxReleaseConfig(root)).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('migrates CI-only default inputs without discarding explicit workflow or custom named inputs', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      await writeJson(join(root, 'package.json'), validRootPackage());
      await writeJson(join(root, 'nx.json'), {
        ...validConfiguredNxJson(),
        namedInputs: {
          ...validNamedInputs(),
          default: ['{projectRoot}/**/*', 'sharedGlobals', 'custom', '!{projectRoot}/**/*.md'],
          sharedGlobals: ['{workspaceRoot}/.github/workflows/ci.yml'],
          custom: ['{workspaceRoot}/config/shared.json'],
        },
        targetDefaults: {
          ...validTargetDefaults(),
          workflowLint: { inputs: ['sharedGlobals'] },
        },
      });
      const errors = captureConsoleErrors();
      expect(validateNxReleaseConfig(root)).toBe(1);
      expect(errors.join('\n')).toContain('CI-only sharedGlobals');
      applyNxPluginDefaults(root);
      const nxJson = await readJson(join(root, 'nx.json'));
      expect(nxJson.namedInputs).toEqual(
        expect.objectContaining({
          default: ['{projectRoot}/**/*', 'custom', '!{projectRoot}/**/*.md'],
          sharedGlobals: ['{workspaceRoot}/.github/workflows/ci.yml'],
          custom: ['{workspaceRoot}/config/shared.json'],
        }),
      );
      expect(nxJson.targetDefaults).toEqual(
        expect.objectContaining({
          workflowLint: expect.objectContaining({ inputs: ['sharedGlobals'] }),
        }),
      );
      expect(validateNxReleaseConfig(root)).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('leaves committed nx.json unchanged through the shared prebuild and update defaults', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      await writeJson(join(root, 'package.json'), validRootPackage());
      const nxJsonPath = join(root, 'nx.json');
      const committed = await readFile(join(import.meta.dir, '../../../../../nx.json'), 'utf8');
      await writeFile(nxJsonPath, committed);
      applyFixableMonorepoDefaults(root);
      expect(await readFile(nxJsonPath, 'utf8')).toBe(committed);
      expect(validateNxReleaseConfig(root)).toBe(0);
      applyFixableMonorepoDefaults(root);
      expect(await readFile(nxJsonPath, 'utf8')).toBe(committed);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
  it('accepts custom precise production named inputs for non-TypeScript tools', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      await writeJson(join(root, 'package.json'), validRootPackage());
      await writeJson(join(root, 'nx.json'), {
        ...validConfiguredNxJson(),
        namedInputs: {
          default: ['{projectRoot}/**/*', '!{projectRoot}/**/*.md'],
          production: ['{projectRoot}/pyproject.toml', '{projectRoot}/python/**/*.py', '!{projectRoot}/**/*.md'],
        },
      });

      expect(validateNxReleaseConfig(root)).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('refuses Rust crate sources in production and removes them on update', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      await writeJson(join(root, 'package.json'), validRootPackage());
      await writeJson(join(root, 'nx.json'), {
        ...validConfiguredNxJson(),
        namedInputs: {
          default: ['{projectRoot}/**/*', '!{projectRoot}/**/*.md'],
          production: [
            '{projectRoot}/src/**/*',
            '{projectRoot}/crates/**/*',
            '{projectRoot}/Cargo.toml',
            '{projectRoot}/package.json',
            '!{projectRoot}/**/*.md',
          ],
        },
      });
      const errors = captureConsoleErrors();

      expect(validateNxReleaseConfig(root)).toBe(1);
      expect(errors.join('\n')).toContain(
        'namedInputs.production must not name Rust crate sources ({projectRoot}/crates/**/*, {projectRoot}/Cargo.toml)',
      );

      applyNxPluginDefaults(root);

      const nxJson = await readJson(join(root, 'nx.json'));
      expect(nxJson.namedInputs).toEqual({
        default: ['{projectRoot}/**/*', '!{projectRoot}/**/*.md'],
        production: ['{projectRoot}/src/**/*', '{projectRoot}/package.json', '!{projectRoot}/**/*.md'],
      });
      expect(validateNxReleaseConfig(root)).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('rejects all colon-style Nx target defaults', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      await writeJson(join(root, 'package.json'), validRootPackage());
      await writeJson(join(root, 'nx.json'), {
        ...validConfiguredNxJson(),
        targetDefaults: {
          'build:wasm': {},
          'lint:fix': {},
        },
      });

      expect(validateNxReleaseConfig(root)).toBe(3);

      applyFixableMonorepoDefaults(root);

      const nxJson = await readJson(join(root, 'nx.json'));
      expect(nxJson.targetDefaults).toEqual(validTargetDefaults());
      expect(validateNxReleaseConfig(root)).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('explains SmoothBricks Nx plugin conventions when nx.json is not configured', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      await writeJson(join(root, 'package.json'), validRootPackage());
      await writeJson(join(root, 'nx.json'), {
        ...validConfiguredNxJson(),
        plugins: [],
      });
      const errors = captureConsoleErrors();

      expect(validateNxReleaseConfig(root)).toBe(1);

      expect(errors.join('\n')).toContain('Smoo relies on this plugin to infer convention targets');
      expect(errors.join('\n')).not.toContain('Fix:');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('rejects the official Nx TypeScript plugin because it bypasses ttsc transforms', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      await writeJson(join(root, 'package.json'), validRootPackage());
      await writeJson(join(root, 'nx.json'), {
        ...validConfiguredNxJson(),
        plugins: [
          {
            plugin: '@nx/js/typescript',
            options: { build: { targetName: 'build', configName: 'tsconfig.lib.json' } },
          },
          '@smoothbricks/nx-plugin',
        ],
      });
      const errors = captureConsoleErrors();

      expect(validateNxReleaseConfig(root)).toBe(1);

      expect(errors.join('\n')).toContain('plugins must not configure @nx/js/typescript');
      expect(errors.join('\n')).toContain('Smoo owns transformer-aware TypeScript targets');
      expect(errors.join('\n')).not.toContain('Fix:');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

describe('disjoint tsconfig policy', () => {
  afterEach(() => {
    console.error = originalConsoleError;
  });

  it('finds a package whose tsconfig.lib.json and tsconfig.test.json include the same file', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [{ dir: 'app', name: '@smoothbricks/app' }],
    });
    try {
      const app = join(root, 'packages/app');
      await writeSource(join(app, 'src/index.ts'));
      await writeSource(join(app, 'src/index.test.ts'));
      await writeSource(join(app, 'src/test-suite-tracer.ts'));
      const lib = { compilerOptions: { types: [] }, include: ['src/**/*.ts'], exclude: ['src/**/*.test.ts'] };
      await writeFile(join(app, 'tsconfig.lib.json'), JSON.stringify(lib));
      await writeFile(
        join(app, 'tsconfig.test.json'),
        JSON.stringify({ compilerOptions: { types: [] }, include: ['src/**/*.test.ts'] }),
      );
      expect(validateDisjointTsconfigs(root)).toBe(0);

      await writeFile(
        join(app, 'tsconfig.test.json'),
        JSON.stringify({ compilerOptions: { types: [] }, include: ['src/**/*.test.ts', 'src/test-suite-tracer.ts'] }),
      );
      const errors = captureConsoleErrors();
      expect(validateDisjointTsconfigs(root)).toBe(1);
      expect(errors.join('\\n')).toContain('src/test-suite-tracer.ts');
      expect(errors.join('\\n')).toContain('exclude each shared file');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

describe('test file location policy', () => {
  afterEach(() => {
    console.error = originalConsoleError;
  });

  it('fails test files outside src/ and skips generated trees', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [{ dir: 'app', name: '@smoothbricks/app' }],
    });
    try {
      const app = join(root, 'packages/app');
      // Allowed: anywhere under src/.
      await writeSource(join(app, 'src/deep/feature.test.ts'));
      // Ignored: generated/vendored trees are never scanned.
      await writeSource(join(app, 'target/debug/build/foo/out/stray.test.ts'));
      await writeSource(join(app, 'node_modules/dep/dep.test.ts'));
      await writeSource(join(app, 'dist/bundled.test.ts'));
      expect(validateTestFileLocations(root)).toBe(0);

      // Stray: neither typechecked (tsconfig.test.json includes src/** only)
      // nor run (bounded bun-test targets scan from src/).
      await writeSource(join(app, 'scripts/helper.test.ts'));
      await writeSource(join(app, 'stray.spec.tsx'));
      const errors = captureConsoleErrors();
      expect(validateTestFileLocations(root)).toBe(2);
      expect(errors.join('\n')).toContain('scripts/helper.test.ts');
      expect(errors.join('\n')).toContain('stray.spec.tsx');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('accepts test files covered by root and ancestor globs', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [{ dir: 'app', name: '@smoothbricks/app' }],
    });
    try {
      const app = join(root, 'packages/app');
      await writeFile(join(app, 'tsconfig.json'), JSON.stringify({ include: ['*.ts', 'conformance/**/*.ts'] }));
      await writeSource(join(app, 'root-contract.test.ts'));
      await writeSource(join(app, 'conformance/src/contract.test.ts'));

      expect(validateTestFileLocations(root)).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

describe('stale test output policy', () => {
  afterEach(() => {
    console.error = originalConsoleError;
  });

  it('fails a package holding dist-test and names the removal', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        { dir: 'app', name: '@smoothbricks/app' },
        { dir: 'lib', name: '@smoothbricks/lib' },
      ],
    });
    try {
      expect(validateNoStaleTestOutput(root)).toBe(0);

      // Emitted output, not a config: tsconfig.test.json is noEmit, so nothing
      // should have written this and the loader walks it regardless of gitignore.
      await writeSource(join(root, 'packages/app/dist-test/monorepo/index.js'));
      const errors = captureConsoleErrors();
      expect(validateNoStaleTestOutput(root)).toBe(1);
      expect(errors.join('\n')).toContain('packages/app/dist-test');
      expect(errors.join('\n')).toContain('rm -rf packages/app/dist-test');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

describe('publishable npm tag policy', () => {
  afterEach(() => {
    console.error = originalConsoleError;
  });

  it('accepts one publishable tag per public package and selects both classes for release', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        { dir: 'cli', name: '@smoothbricks/cli', nx: { tags: ['npm:public'] } },
        { dir: 'agent', name: '@smoothbricks/agent', nx: { tags: ['npm:private'] } },
        { dir: 'tool', name: '@smoothbricks/tool' },
      ],
    });
    try {
      expect(validatePublicTags(root)).toBe(0);
      expect(
        listPublishablePackages(root)
          .map((pkg) => pkg.name)
          .sort(),
      ).toEqual(['@smoothbricks/agent', '@smoothbricks/cli']);
      expect(listPublicPackages(root).map((pkg) => pkg.name)).toEqual(['@smoothbricks/cli']);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('rejects both publishable tags on one package', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [{ dir: 'cli', name: '@smoothbricks/cli', nx: { tags: ['npm:public', 'npm:private'] } }],
    });
    try {
      const errors = captureConsoleErrors();
      expect(validatePublicTags(root)).toBe(1);
      expect(errors.join('\n')).toContain('both nx tags npm:public and npm:private');
      expect(listPublishablePackages(root)).toEqual([]);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('rejects private:true packages carrying either publishable tag', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        { dir: 'quiet', name: '@smoothbricks/quiet', private: true, nx: { tags: ['npm:private'] } },
        { dir: 'loud', name: '@smoothbricks/loud', private: true, nx: { tags: ['npm:public'] } },
      ],
    });
    try {
      const errors = captureConsoleErrors();
      expect(validatePublicTags(root)).toBe(2);
      expect(errors.join('\n')).toContain('private:true means never publish');
      expect(listPublishablePackages(root)).toEqual([]);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

describe('singleton peer dependency policy', () => {
  afterEach(() => {
    console.error = originalConsoleError;
  });

  it("refuses react in a publishable package's dependencies but not in an application's", async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        { dir: 'ui', name: '@smoothbricks/ui', dependencies: { react: '^19.2.8' }, nx: { tags: ['npm:public'] } },
        {
          dir: 'widgets',
          name: '@smoothbricks/widgets',
          dependencies: { 'react-dom': '^19.2.8' },
          nx: { tags: ['npm:private'] },
        },
        { dir: 'app', name: '@smoothbricks/app', private: true, dependencies: { react: '^19.2.8' } },
      ],
    });
    try {
      const errors = captureConsoleErrors();
      expect(validateSingletonPeerDependencies(root)).toBe(2);
      const report = errors.join('\n');
      expect(report).toContain('packages/ui: dependencies.react');
      expect(report).toContain('packages/widgets: dependencies.react-dom');
      expect(report).not.toContain('packages/app');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

async function writeSource(path: string): Promise<void> {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, 'export {};\n');
}

describe('Nx project name policy', () => {
  it('fixes same-scope packages without touching external or unscoped packages', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        { dir: 'cli', name: '@smoothbricks/cli', nx: { tags: ['npm:public'] } },
        { dir: 'external', name: '@external/thing' },
        { dir: 'tool', name: 'eslint-stdout' },
      ],
    });
    try {
      expect(validateNxProjectNames(root)).toBe(1);

      applyNxProjectNameDefaults(root);

      const cli = JSON.parse(await readFile(join(root, 'packages/cli/package.json'), 'utf8'));
      const external = JSON.parse(await readFile(join(root, 'packages/external/package.json'), 'utf8'));
      const tool = JSON.parse(await readFile(join(root, 'packages/tool/package.json'), 'utf8'));
      expect(cli.nx).toEqual({ tags: ['npm:public'], name: 'cli' });
      expect(external.nx).toBeUndefined();
      expect(tool.nx).toBeUndefined();
      expect(validateNxProjectNames(root)).toBe(0);
      expect(listValidCommitScopes(root)).toEqual(new Set(['cli', 'release', 'deps']));
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('accepts private unversioned workspace projects as commit scopes', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [{ dir: 'tooling', name: '@smoothbricks/tooling', private: true, version: null }],
    });
    try {
      expect(validateNxProjectNames(root)).toBe(1);

      applyNxProjectNameDefaults(root);

      const tooling = JSON.parse(await readFile(join(root, 'packages/tooling/package.json'), 'utf8'));
      expect(tooling.version).toBeUndefined();
      expect(tooling.nx).toEqual({ name: 'tooling' });
      expect(validateNxProjectNames(root)).toBe(0);
      expect(listValidCommitScopes(root)).toEqual(new Set(['release', 'deps', 'tooling']));
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('uses nx.name from an exact workspace package as the commit scope', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@smoothbricks/codebase',
        version: '0.0.0',
        private: true,
        workspaces: ['tooling'],
      });
      await writeJson(join(root, 'tooling/package.json'), {
        name: '@smoothbricks/internal-tooling',
        private: true,
        nx: { name: 'tooling' },
      });

      const validScopes = listValidCommitScopes(root);
      expect(validScopes).toEqual(new Set(['release', 'deps', 'tooling']));
      expect(validateCommitMessage('fix(tooling): repair tooling\n', { validScopes })).toBeNull();
      // `deps` is the ecosystem-standard dependency-update scope (Dependabot,
      // Renovate) for changes that belong to no single Nx project.
      expect(validateCommitMessage('chore(deps): bump bun-types\n', { validScopes })).toBeNull();
      expect(validateCommitMessage('fix(internal-tooling): repair tooling\n', { validScopes })).toContain(
        'Invalid conventional commit scope',
      );
      expect(validateCommitMessage('fix(arbitrary): repair tooling\n', { validScopes })).toContain(
        'Invalid conventional commit scope',
      );
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

describe('published packages depend only on published workspace packages', () => {
  it('rejects a runtime dependency on an untagged workspace package and accepts it as a devDependency', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        { dir: 'client', name: '@smoothbricks/client', nx: { name: 'client' } },
        {
          dir: 'sdk',
          name: '@smoothbricks/sdk',
          nx: { name: 'sdk', tags: ['npm:private'] },
          dependencies: { '@smoothbricks/client': 'workspace:*' },
        },
        {
          dir: 'tools',
          name: '@smoothbricks/tools',
          nx: { name: 'tools', tags: ['npm:private'] },
          devDependencies: { '@smoothbricks/client': 'workspace:*' },
        },
      ],
    });
    try {
      const errors = captureConsoleErrors();
      expect(validateWorkspaceDependencies(root)).toBe(1);
      expect(errors.join('\n')).toContain(
        'packages/sdk: dependencies.@smoothbricks/client is a workspace package the release never publishes',
      );
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('accepts a private dist:internal workspace leaf in dependencies of a publishable package', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        {
          dir: 'leaf',
          name: '@smoothbricks/leaf',
          private: true,
          nx: { name: 'leaf', tags: ['dist:internal'] },
        },
        {
          dir: 'sdk',
          name: '@smoothbricks/sdk',
          nx: { name: 'sdk', tags: ['npm:public'] },
          dependencies: { '@smoothbricks/leaf': 'workspace:*' },
        },
      ],
    });
    try {
      const errors = captureConsoleErrors();
      expect(validateWorkspaceDependencies(root)).toBe(0);
      expect(errors).toEqual([]);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

describe('workspace package script policy', () => {
  it('rejects all colon-style package Nx targets', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        {
          dir: 'native',
          name: '@smoothbricks/native',
          nx: { name: 'native', targets: { 'build:ts': {}, 'lint:fix': {} } },
        },
      ],
    });
    try {
      expect(validateWorkspaceDependencies(root)).toBe(2);

      const resolvedTargetsByProject = new Map([['native', new Set(['build', 'tsc-js', 'tsdown-js'])]]);
      applyWorkspaceDependencyDefaults(root, { resolvedTargetsByProject });

      const native = await readJson(join(root, 'packages/native/package.json'));
      expect(native.nx).toEqual({ name: 'native', targets: {} });
      expect(validateWorkspaceDependencies(root)).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('migrates colon build target aliases before removing colon targets', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        { dir: 'lib', name: '@smoothbricks/lib', nx: { name: 'lib' } },
        {
          dir: 'native',
          name: '@smoothbricks/native',
          dependencies: { '@smoothbricks/lib': 'workspace:*' },
          scripts: {
            'build:custom': 'nx run native:build:custom',
            'build:bundle': 'nx run native:build:bundle',
            'build:ts': 'nx run native:build:ts',
          },
          nx: {
            name: 'native',
            targets: {
              build: { dependsOn: ['^build', 'build:ts', 'build:bundle', 'build:custom'] },
              'build:custom': {},
              'build:bundle': {
                executor: 'nx:run-commands',
                options: { command: 'tsdown', cwd: '{projectRoot}' },
              },
              'build:ts': {
                executor: 'nx:run-commands',
                options: { command: 'tsc --build tsconfig.lib.json', cwd: '{projectRoot}' },
              },
            },
          },
        },
      ],
    });
    try {
      await writeJson(join(root, 'packages/native/tsconfig.lib.json'), {});
      expect(validateWorkspaceDependencies(root)).toBe(6);

      const resolvedTargetsByProject = new Map([['native', new Set(['build', 'custom', 'tsc-js', 'tsdown-js'])]]);
      applyWorkspaceDependencyDefaults(root, { resolvedTargetsByProject });

      const native = await readJson(join(root, 'packages/native/package.json'));
      expect(native.scripts).toEqual({
        'build:custom': 'nx run native:custom',
        'build:bundle': 'nx run native:tsdown-js',
        'build:ts': 'nx run native:tsc-js',
      });
      expect(native.nx).toEqual({
        name: 'native',
        targets: {
          build: { dependsOn: ['^build', 'tsc-js', 'tsdown-js', 'custom'] },
        },
      });
      expect(validateWorkspaceDependencies(root, { resolvedTargetsByProject })).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('keeps noop aggregate build targets when they contain unresolved dependency wiring', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        {
          dir: 'native',
          name: '@smoothbricks/native',
          nx: {
            name: 'native',
            targets: {
              build: { executor: 'nx:noop', dependsOn: ['^build', 'tsc-js', 'tsdown-js', 'custom'] },
            },
          },
        },
      ],
    });
    try {
      await writeJson(join(root, 'packages/native/tsconfig.lib.json'), {});
      const resolvedTargetsByProject = new Map([['native', { targets: new Set(['build', 'tsc-js', 'tsdown-js']) }]]);

      applyWorkspaceDependencyDefaults(root, { resolvedTargetsByProject });

      const native = await readJson(join(root, 'packages/native/package.json'));
      expect(native.nx).toEqual({
        name: 'native',
        targets: {
          build: { executor: 'nx:noop', dependsOn: ['^build', 'tsc-js', 'tsdown-js', 'custom'] },
        },
      });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('keeps non-noop build targets even when their dependencies are resolved', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        {
          dir: 'native',
          name: '@smoothbricks/native',
          nx: {
            name: 'native',
            targets: {
              build: {
                executor: 'nx:run-commands',
                options: { command: 'tsdown', cwd: '{projectRoot}' },
                dependsOn: ['^build', 'tsdown-js'],
              },
            },
          },
        },
      ],
    });
    try {
      const resolvedTargetsByProject = new Map([['native', { targets: new Set(['build', 'tsdown-js']) }]]);

      applyWorkspaceDependencyDefaults(root, { resolvedTargetsByProject });

      const native = await readJson(join(root, 'packages/native/package.json'));
      expect(native.nx).toEqual({
        name: 'native',
        targets: {
          build: {
            executor: 'nx:run-commands',
            options: { command: 'tsdown', cwd: '{projectRoot}' },
            dependsOn: ['^build', 'tsdown-js'],
          },
        },
      });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('removes noop aggregate build targets whose dependencies inference already produces', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        {
          dir: 'native',
          name: '@smoothbricks/native',
          nx: {
            name: 'native',
            targets: {
              build: { executor: 'nx:noop', dependsOn: ['^build', 'tsc-js', 'tsdown-js'] },
            },
          },
        },
      ],
    });
    try {
      const resolvedTargetsByProject = new Map([['native', { targets: new Set(['build', 'tsc-js', 'tsdown-js']) }]]);

      applyWorkspaceDependencyDefaults(root, { resolvedTargetsByProject });

      const native = await readJson(join(root, 'packages/native/package.json'));
      expect(native.nx).toEqual({ name: 'native', targets: {} });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  /**
   * The downstream regression: a runtime host declares its build aggregate because
   * inference cannot reach the producers it needs — its own `build-cli`, and
   * sibling targets that are not named `build`, so `^build` never visits them,
   * and are outside the `*-js|*-web|…` output family, so the inferred aggregate
   * never collects them either. Nx replaces a named property of an inferred
   * target with the declared one, so the resolved graph echoes the declaration
   * straight back; comparing a declaration against that echo says "redundant"
   * about every hand-written aggregate and deletes the only thing that ordered
   * the build. `tsc-js` is in the list on purpose: one inferable entry beside
   * two that are not must still keep the whole block.
   */
  it('keeps noop build aggregates that name edges inference cannot produce', async () => {
    const declaredBuild = {
      executor: 'nx:noop',
      cache: true,
      dependsOn: ['build-cli', 'runtime-bun:runtime', 'tsc-js'],
    };
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        { dir: 'runtime-bun', name: '@example/runtime-bun', nx: { name: 'runtime-bun' } },
        {
          dir: 'runtime-host',
          name: '@example/runtime-host',
          nx: { name: 'runtime-host', targets: { build: declaredBuild } },
        },
      ],
    });
    try {
      const resolvedTargetsByProject = new Map([
        ['runtime-bun', { targets: new Set(['build', 'runtime', 'tsc-js']) }],
        ['runtime-host', { targets: new Set(['build', 'build-cli', 'tsc-js']) }],
      ]);

      applyWorkspaceDependencyDefaults(root, { resolvedTargetsByProject });

      const host = await readJson(join(root, 'packages/runtime-host/package.json'));
      expect(host.nx).toEqual({ name: 'runtime-host', targets: { build: declaredBuild } });
      expect(validateWorkspaceDependencies(root, { resolvedTargetsByProject })).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('accepts wildcard aggregate build dependencies', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        {
          dir: 'native',
          name: '@smoothbricks/native',
          nx: {
            name: 'native',
            targets: {
              build: { executor: 'nx:noop', dependsOn: buildOutputDependencies },
            },
          },
        },
      ],
    });
    try {
      expect(validateWorkspaceDependencies(root)).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('removes noop aggregate build targets when wildcard dependencies match resolved Nx plugin output', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        {
          dir: 'native',
          name: '@smoothbricks/native',
          nx: {
            name: 'native',
            targets: {
              build: { executor: 'nx:noop', dependsOn: buildOutputDependencies },
            },
          },
        },
      ],
    });
    try {
      const resolvedTargetsByProject = new Map([['native', { targets: new Set(['build', 'tsc-js', 'tsdown-js']) }]]);

      applyWorkspaceDependencyDefaults(root, { resolvedTargetsByProject });

      const native = await readJson(join(root, 'packages/native/package.json'));
      expect(native.nx).toEqual({ name: 'native', targets: {} });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('preserves explicit repo-local output targets with cache metadata', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        {
          dir: 'bundled',
          name: '@smoothbricks/bundled',
          nx: {
            name: 'bundled',
            targets: {
              build: { executor: 'nx:noop', dependsOn: buildOutputDependencies },
              'tsdown-js': {
                executor: 'nx:run-commands',
                cache: true,
                inputs: ['production', '^production'],
                outputs: ['{projectRoot}/dist/'],
                options: { command: 'tsdown', cwd: '{projectRoot}' },
              },
            },
          },
        },
      ],
    });
    try {
      expect(validateWorkspaceDependencies(root)).toBe(0);

      applyWorkspaceDependencyDefaults(root);

      const bundled = await readJson(join(root, 'packages/bundled/package.json'));
      expect(bundled).toMatchObject({
        nx: {
          targets: {
            build: { dependsOn: buildOutputDependencies },
            'tsdown-js': {
              executor: 'nx:run-commands',
              cache: true,
              inputs: ['production', '^production'],
              outputs: ['{projectRoot}/dist/'],
              options: { command: 'tsdown', cwd: '{projectRoot}' },
            },
          },
        },
      });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('rejects old test tsconfig output for packages with test runners', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        {
          dir: 'native',
          name: '@smoothbricks/native',
          nx: {
            name: 'native',
            targets: {
              test: {
                executor: BOUNDED_TEST_EXECUTOR,
                options: {
                  command: `bun test ${TIMEOUT_FLAG}`,
                  cwd: '{projectRoot}',
                  idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
                  killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
                },
              },
            },
          },
          scripts: { test: 'nx run native:test --outputStyle=stream' },
        },
      ],
    });
    try {
      await writeJson(join(root, 'packages/native/tsconfig.test.json'), {
        compilerOptions: {
          composite: true,
          declaration: true,
          declarationMap: true,
          outDir: 'dist-test',
          tsBuildInfoFile: 'dist-test/tsconfig.test.tsbuildinfo',
        },
      });

      expect(validateWorkspaceDependencies(root)).toBe(6);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  // The reconcile family shares one workspace and one reconcile pass. The validator prints one finding per failure and
  // names the package each belongs to, so the pre-repair findings are grouped per package and every count is asserted.
  // The drift package joins after that count is taken, since its own pre-repair count was never asserted.
  it('creates and repairs test typecheck configs for every test-runner shape in one workspace', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        { dir: 'lib', name: '@smoothbricks/lib', nx: { name: 'lib' } },
        { dir: 'bun-tests', name: '@smoothbricks/bun-tests', scripts: { test: 'bun test --pass-with-no-tests' } },
        { dir: 'vitest', name: '@smoothbricks/vitest', scripts: { test: 'vitest run' } },
        {
          dir: 'nx-bun',
          name: '@smoothbricks/nx-bun',
          nx: {
            name: 'nx-bun',
            targets: {
              test: { executor: 'nx:run-commands', options: { command: 'bun test', cwd: '{projectRoot}' } },
            },
          },
        },
        {
          dir: 'app',
          name: '@smoothbricks/app',
          dependencies: { '@smoothbricks/lib': '^0.0.0' },
          scripts: {
            dev: 'astro dev',
            serve: 'vite dev --host 0.0.0.0',
            test: 'bun test --pass-with-no-tests',
            build: 'wrangler build --outdir dist',
            deploy: 'wrangler deploy',
            astro: 'astro',
          },
          nx: { name: 'app' },
        },
        {
          dir: 'external-app',
          name: '@external/app',
          dependencies: { '@smoothbricks/lib': 'workspace:*' },
          scripts: { test: 'bun test --pass-with-no-tests' },
          nx: { targets: {} },
        },
      ],
    });
    try {
      await writeJson(join(root, 'packages/bun-tests/tsconfig.json'), {
        files: [],
        include: [],
        references: [{ path: './tsconfig.lib.json' }, { path: './tsconfig.test.json' }],
      });
      await writeJson(join(root, 'packages/bun-tests/tsconfig.lib.json'), {
        extends: '../../tsconfig.base.json',
        compilerOptions: { baseUrl: '.', rootDir: 'src', types: ['node'], outDir: 'dist' },
      });
      await writeJson(join(root, 'packages/vitest/tsconfig.lib.json'), {
        extends: '../../tsconfig.base.json',
        compilerOptions: { baseUrl: '.', rootDir: 'src', outDir: 'dist' },
      });
      const { failures: preRepairFailures, findings: preRepairFindings } = captureValidatorFindings(() =>
        validateWorkspaceDependencies(root),
      );
      const preRepairByPackage = { lib: 0, 'bun-tests': 3, vitest: 2, 'nx-bun': 2, app: 7, 'external-app': 3 };
      expect(countFindingsByPackage(preRepairFindings, Object.keys(preRepairByPackage))).toEqual(preRepairByPackage);
      expect(preRepairFindings).toHaveLength(preRepairFailures);
      expect(preRepairFailures).toBe(Object.values(preRepairByPackage).reduce((total, count) => total + count, 0));

      await writeWorkspacePackage(root, { dir: 'drift', name: '@smoothbricks/drift', scripts: { test: 'bun test' } });
      await writeJson(join(root, 'packages/drift/tsconfig.lib.json'), {
        extends: '../../tsconfig.base.json',
        compilerOptions: { rootDir: 'src' },
      });

      await reconcileManagedFiles(root);
      applyWorkspaceDependencyDefaults(root);
      expect(validateWorkspaceDependencies(root)).toBe(0);

      const testTsconfig = await readJson(join(root, 'packages/bun-tests/tsconfig.test.json'));
      expect(testTsconfig).toEqual({
        extends: '../../tsconfig.base.json',
        compilerOptions: {
          baseUrl: '.',
          composite: false,
          declaration: false,
          declarationMap: false,
          emitDeclarationOnly: false,
          noEmit: true,
          types: ['bun'],
        },
        include: [
          'src/**/*.test.ts',
          'src/**/*.spec.ts',
          'src/**/__tests__/**/*.ts',
          'src/**/__tests__/**/*.tsx',
          'src/test-suite-tracer.ts',
        ],
        references: [{ path: './tsconfig.lib.json' }],
      });
      const projectTsconfig = await readJson(join(root, 'packages/bun-tests/tsconfig.json'));
      expect(projectTsconfig.references).toEqual([{ path: './tsconfig.lib.json' }]);
      const firstPackage = await readFile(join(root, 'packages/bun-tests/package.json'), 'utf8');
      const firstProjectConfig = await readFile(join(root, 'packages/bun-tests/tsconfig.json'), 'utf8');
      const firstTestConfig = await readFile(join(root, 'packages/bun-tests/tsconfig.test.json'), 'utf8');

      const vitestTestConfig = await readJson(join(root, 'packages/vitest/tsconfig.test.json'));
      expect(vitestTestConfig).toMatchObject({ compilerOptions: { noEmit: true } });
      expect(vitestTestConfig).not.toMatchObject({ compilerOptions: { types: expect.anything() } });

      const nxBunTestConfig = await readJson(join(root, 'packages/nx-bun/tsconfig.test.json'));
      expect(nxBunTestConfig.compilerOptions).toMatchObject({ noEmit: true, types: ['bun'] });

      const app = await readJson(join(root, 'packages/app/package.json'));
      expect(app.dependencies).toEqual({ '@smoothbricks/lib': 'workspace:*' });
      expect(app.scripts).toEqual({
        dev: 'nx run app:dev --outputStyle=dynamic-legacy',
        serve: 'nx run app:serve --outputStyle=dynamic-legacy',
        test: 'nx run app:test --outputStyle=stream',
        build: 'nx run app:build',
        deploy: 'wrangler deploy',
        astro: 'astro',
      });
      expect(app.nx).toEqual({
        name: 'app',
        targets: {
          dev: {
            executor: 'nx:run-commands',
            dependsOn: ['^build'],
            continuous: true,
            options: { command: 'astro dev', cwd: '{projectRoot}' },
          },
          serve: {
            executor: 'nx:run-commands',
            dependsOn: ['^build'],
            continuous: true,
            options: { command: 'vite dev --host 0.0.0.0', cwd: '{projectRoot}' },
          },
          test: {
            executor: BOUNDED_TEST_EXECUTOR,
            options: {
              command: `bun test ${TIMEOUT_FLAG} --pass-with-no-tests`,
              cwd: '{projectRoot}',
              idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
              killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
            },
          },
          build: {
            executor: 'nx:run-commands',
            dependsOn: ['^build'],
            options: { command: 'wrangler build --outdir dist', cwd: '{projectRoot}' },
          },
        },
      });

      const externalApp = await readJson(join(root, 'packages/external-app/package.json'));
      expect(externalApp.scripts).toEqual({ test: 'nx run @external/app:test --outputStyle=stream' });
      expect(externalApp.nx).toEqual({
        name: '@external/app',
        targets: {
          test: {
            executor: BOUNDED_TEST_EXECUTOR,
            options: {
              command: `bun test ${TIMEOUT_FLAG} --pass-with-no-tests`,
              cwd: '{projectRoot}',
              idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
              killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
            },
          },
        },
      });

      await writeJson(join(root, 'packages/drift/tsconfig.lib.json'), {
        extends: '../../tsconfig.base.json',
        compilerOptions: { rootDir: 'src', lib: ['es2024'] },
      });
      expect(validateWorkspaceDependencies(root)).toBe(1);

      await reconcileManagedFiles(root);
      applyWorkspaceDependencyDefaults(root);
      expect(await readFile(join(root, 'packages/bun-tests/package.json'), 'utf8')).toBe(firstPackage);
      expect(await readFile(join(root, 'packages/bun-tests/tsconfig.json'), 'utf8')).toBe(firstProjectConfig);
      expect(await readFile(join(root, 'packages/bun-tests/tsconfig.test.json'), 'utf8')).toBe(firstTestConfig);
      const repaired = await readJson(join(root, 'packages/drift/tsconfig.test.json'));
      expect(repaired).toMatchObject({ compilerOptions: { lib: ['es2024'] } });
      expect(validateWorkspaceDependencies(root)).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('does not require tsconfig.test.json for other test runners but still requires bounded execution', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [{ dir: 'app', name: '@smoothbricks/app', scripts: { test: 'node --test' } }],
    });
    try {
      expect(validateWorkspaceDependencies(root)).toBe(1);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('accepts a noEmit test tsconfig', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [{ dir: 'native', name: '@smoothbricks/native', nx: { name: 'native', targets: { lint: {} } } }],
    });
    try {
      await writeJson(join(root, 'packages/native/tsconfig.test.json'), { compilerOptions: { noEmit: true } });

      expect(validateWorkspaceDependencies(root)).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('requires a test script or target when test files exist', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [{ dir: 'app', name: '@smoothbricks/app' }],
    });
    try {
      await mkdir(join(root, 'packages/app/src'), { recursive: true });
      await writeFile(join(root, 'packages/app/src/example.test.ts'), 'export const testValue = true;\n');

      expect(validateWorkspaceDependencies(root)).toBe(1);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('rejects Nx target commands that recurse through package scripts', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        { dir: 'lib', name: '@smoothbricks/lib', nx: { name: 'lib' } },
        {
          dir: 'app',
          name: '@smoothbricks/app',
          dependencies: { '@smoothbricks/lib': 'workspace:*' },
          scripts: { test: 'nx run app:test --outputStyle=stream' },
          nx: {
            name: 'app',
            targets: {
              test: {
                executor: BOUNDED_TEST_EXECUTOR,
                options: {
                  command: 'bun run test',
                  cwd: '{projectRoot}',
                  idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
                  killAfterMs: BOUNDED_TEST_KILL_AFTER_MS,
                },
              },
            },
          },
        },
      ],
    });
    try {
      expect(validateWorkspaceDependencies(root)).toBe(1);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('moves simple leading environment assignments into Nx target options', async () => {
    const root = await createWorkspace({
      rootName: '@smoothbricks/codebase',
      packages: [
        { dir: 'lib', name: '@smoothbricks/lib', nx: { name: 'lib' } },
        {
          dir: 'website',
          name: '@smoothbricks/website',
          dependencies: { '@smoothbricks/lib': 'workspace:*' },
          scripts: {
            dev: "NODE_OPTIONS='--import=extensionless/register' astro dev",
            build: 'astro build',
            preview: "NODE_OPTIONS='--import=extensionless/register' astro preview",
            astro: 'astro',
          },
          nx: { name: 'website' },
        },
      ],
    });
    try {
      applyWorkspaceDependencyDefaults(root);

      const website = await readJson(join(root, 'packages/website/package.json'));
      expect(website.scripts).toEqual({
        dev: 'nx run website:dev --outputStyle=dynamic-legacy',
        build: 'nx run website:build',
        preview: 'nx run website:preview --outputStyle=stream',
        astro: 'astro',
      });
      expect(website.nx).toEqual({
        name: 'website',
        targets: {
          dev: {
            executor: 'nx:run-commands',
            dependsOn: ['^build'],
            continuous: true,
            options: {
              command: 'astro dev',
              cwd: '{projectRoot}',
              env: { NODE_OPTIONS: '--import=extensionless/register' },
            },
          },
          build: {
            executor: 'nx:run-commands',
            dependsOn: ['^build'],
            options: { command: 'astro build', cwd: '{projectRoot}' },
          },
          preview: {
            executor: 'nx:run-commands',
            dependsOn: ['build'],
            continuous: true,
            options: {
              command: 'astro preview',
              cwd: '{projectRoot}',
              env: { NODE_OPTIONS: '--import=extensionless/register' },
            },
          },
        },
      });
      expect(validateWorkspaceDependencies(root)).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('validates generic CI skip tags against resolved project targets', async () => {
    const root = await createWorkspace({
      rootName: '@fixture/root',
      packages: [
        {
          dir: 'worker',
          name: '@fixture/worker',
          nx: { name: 'worker', tags: ['ci:skip:test', 'ci:skip:test.integration'], targets: {} },
        },
      ],
    });
    try {
      const resolvedTargetsByProject = new Map([['worker', new Set(['build', 'test', 'test.integration'])]]);
      expect(validateWorkspaceDependencies(root, { resolvedTargetsByProject })).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('rejects malformed and missing-target CI skip tags', async () => {
    const root = await createWorkspace({
      rootName: '@fixture/root',
      packages: [
        {
          dir: 'malformed',
          name: '@fixture/malformed',
          nx: { name: 'malformed', tags: ['ci:skip:'], targets: {} },
        },
        {
          dir: 'missing',
          name: '@fixture/missing',
          nx: { name: 'missing', tags: ['ci:skip:test'], targets: {} },
        },
      ],
    });
    const errors = captureConsoleErrors();
    try {
      const resolvedTargetsByProject = new Map([
        ['malformed', new Set(['test'])],
        ['missing', new Set(['build'])],
      ]);
      expect(validateWorkspaceDependencies(root, { resolvedTargetsByProject })).toBe(2);
      expect(errors).toContain(
        'packages/malformed: nx tag ci:skip: must use ci:skip:<target> with one exact Nx target name',
      );
      expect(errors).toContain('packages/missing: nx tag ci:skip:test names missing Nx target test');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('accepts a Cargo workspace that carries the Linux cross-lint target', async () => {
    const root = await createWorkspace({
      rootName: '@fixture/root',
      packages: [{ dir: 'ferris', name: '@fixture/ferris', nx: { name: 'ferris', targets: {} } }],
      files: { 'packages/ferris/Cargo.toml': '[workspace]\n' },
    });
    try {
      const resolvedTargetsByProject = new Map([['ferris', new Set(['cargo-lint', 'cargo-lint-cross', 'test'])]]);
      expect(validateWorkspaceDependencies(root, { resolvedTargetsByProject })).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('rejects a Cargo workspace whose Linux arm is never compiled', async () => {
    // The gate is only a gate while every Rust project actually carries it. A
    // project that loses the target keeps passing `nx lint` on macOS and stops
    // being checked against the platform CI validates on — silently, which is the
    // defect class the target exists to end.
    const root = await createWorkspace({
      rootName: '@fixture/root',
      packages: [{ dir: 'ferris', name: '@fixture/ferris', nx: { name: 'ferris', targets: {} } }],
      files: { 'packages/ferris/Cargo.toml': '[workspace]\n' },
    });
    const errors = captureConsoleErrors();
    try {
      const resolvedTargetsByProject = new Map([['ferris', new Set(['cargo-lint', 'test'])]]);
      expect(validateWorkspaceDependencies(root, { resolvedTargetsByProject })).toBe(1);
      expect(errors.some((error) => error.includes('its Linux arm is never compiled'))).toBe(true);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('accepts member crates covered by the root workspace cross check', async () => {
    // Inference owns cargo-lint-cross once at the Cargo workspace root because
    // `cargo clippy --workspace` already lints every member. A member wrapper
    // carries cargo-lint but never its own cross target, so owner coverage
    // must pass.
    const root = await createWorkspace({
      rootName: '@fixture/root',
      packages: [{ dir: 'ferris', name: '@fixture/ferris', nx: { name: 'ferris', targets: {} } }],
      files: { 'Cargo.toml': '[workspace]\nmembers = ["packages/ferris/crates/*"]\n' },
    });
    try {
      const resolvedTargetsByProject = new Map([
        ['@fixture/root', new Set(['cargo-lint', 'cargo-lint-cross'])],
        ['ferris', new Set(['cargo-lint'])],
      ]);
      expect(validateWorkspaceDependencies(root, { resolvedTargetsByProject })).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('rejects member crates when the covering workspace loses its cross target', async () => {
    // The companion to the coverage acceptance above: the member passes
    // because the owner carries the check, so losing it at the owner must
    // fail the member rather than silently uncover it.
    const root = await createWorkspace({
      rootName: '@fixture/root',
      packages: [{ dir: 'ferris', name: '@fixture/ferris', nx: { name: 'ferris', targets: {} } }],
      files: { 'Cargo.toml': '[workspace]\nmembers = ["packages/ferris/crates/*"]\n' },
    });
    const errors = captureConsoleErrors();
    try {
      const resolvedTargetsByProject = new Map([
        ['@fixture/root', new Set(['cargo-lint'])],
        ['ferris', new Set(['cargo-lint'])],
      ]);
      expect(validateWorkspaceDependencies(root, { resolvedTargetsByProject })).toBe(1);
      expect(errors.some((error) => error.includes('packages/ferris'))).toBe(true);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('rejects a nested workspace without its own cross target while the root is covered', async () => {
    // A nested independent workspace is its own coverage owner: the root
    // check passing must not excuse it. This is what stops the owner lookup
    // from degrading into skipping every child while some cross exists.
    const root = await createWorkspace({
      rootName: '@fixture/root',
      packages: [{ dir: 'nested', name: '@fixture/nested', nx: { name: 'nested', targets: {} } }],
      files: {
        'Cargo.toml': '[workspace]\nmembers = ["packages/nested/crates/*"]\n',
        'packages/nested/Cargo.toml': '[workspace]\n',
      },
    });
    const errors = captureConsoleErrors();
    try {
      const resolvedTargetsByProject = new Map([
        ['@fixture/root', new Set(['cargo-lint', 'cargo-lint-cross'])],
        ['nested', new Set(['cargo-lint'])],
      ]);
      expect(validateWorkspaceDependencies(root, { resolvedTargetsByProject })).toBe(1);
      expect(errors.some((error) => error.includes('packages/nested'))).toBe(true);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('accepts a nested workspace carrying its own cross target', async () => {
    const root = await createWorkspace({
      rootName: '@fixture/root',
      packages: [{ dir: 'nested', name: '@fixture/nested', nx: { name: 'nested', targets: {} } }],
      files: {
        'Cargo.toml': '[workspace]\nmembers = ["packages/nested/crates/*"]\n',
        'packages/nested/Cargo.toml': '[workspace]\n',
      },
    });
    try {
      const resolvedTargetsByProject = new Map([
        ['@fixture/root', new Set(['cargo-lint', 'cargo-lint-cross'])],
        ['nested', new Set(['cargo-lint', 'cargo-lint-cross'])],
      ]);
      expect(validateWorkspaceDependencies(root, { resolvedTargetsByProject })).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('leaves projects without Cargo alone', async () => {
    // Keyed off cargo-lint, so a TypeScript-only project must not be asked for a
    // cross-compile target it has no Rust for.
    const root = await createWorkspace({
      rootName: '@fixture/root',
      packages: [{ dir: 'web', name: '@fixture/web', nx: { name: 'web', targets: {} } }],
    });
    try {
      const resolvedTargetsByProject = new Map([['web', new Set(['build', 'lint', 'test'])]]);
      expect(validateWorkspaceDependencies(root, { resolvedTargetsByProject })).toBe(0);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('keeps scriptc before types in public package export conditions', async () => {
    const root = await createWorkspace({
      rootName: '@fixture/root',
      packages: [],
    });
    try {
      const pkgPath = join(root, 'packages/lib/package.json');
      await writeJson(pkgPath, {
        name: '@fixture/lib',
        version: '0.1.0',
        exports: {
          '.': {
            default: './dist/index.js',
            types: './dist/index.d.ts',
            import: './dist/index.js',
            scriptc: './src/index.ts',
          },
        },
        nx: { name: 'lib', tags: ['npm:public'] },
      });

      applyPublicPackageDefaults(root);

      const updated = await readJson(pkgPath);
      expect(JSON.stringify(updated.exports)).toBe(
        JSON.stringify({
          '.': {
            scriptc: './src/index.ts',
            types: './dist/index.d.ts',
            import: './dist/index.js',
            default: './dist/index.js',
          },
        }),
      );
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

type WorkspacePackage = {
  dir: string;
  name: string;
  private?: boolean;
  version?: string | null;
  dependencies?: Record<string, string>;
  devDependencies?: Record<string, string>;
  scripts?: Record<string, string>;
  nx?: Record<string, unknown>;
};

async function createWorkspace(input: {
  rootName: string;
  packages: WorkspacePackage[];
  files?: Record<string, string>;
}): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), 'smoo-package-policy-'));
  // Library programs are composite by inheritance, as in a real workspace.
  await writeJson(join(root, 'tsconfig.base.json'), { compilerOptions: { composite: true } });
  await writeJson(join(root, 'package.json'), {
    name: input.rootName,
    version: '0.0.0',
    private: true,
    workspaces: ['packages/*'],
  });
  for (const pkg of input.packages) {
    await writeWorkspacePackage(root, pkg);
  }
  for (const [relativePath, content] of Object.entries(input.files ?? {})) {
    const absolutePath = join(root, relativePath);
    await mkdir(dirname(absolutePath), { recursive: true });
    await writeFile(absolutePath, content);
  }
  return root;
}

// Writes one package into an existing workspace root, so a fixture can grow between reconciles.
async function writeWorkspacePackage(root: string, pkg: WorkspacePackage): Promise<void> {
  await writeJson(join(root, `packages/${pkg.dir}/package.json`), {
    name: pkg.name,
    ...(pkg.version === null ? {} : { version: pkg.version ?? '0.0.0' }),
    ...(pkg.private === undefined ? {} : { private: pkg.private }),
    ...(pkg.dependencies ? { dependencies: pkg.dependencies } : {}),
    ...(pkg.devDependencies ? { devDependencies: pkg.devDependencies } : {}),
    ...(pkg.scripts ? { scripts: pkg.scripts } : {}),
    ...(pkg.nx ? { nx: pkg.nx } : {}),
  });
  // A package that runs a test runner has a suite: the typecheck-test policy refuses a
  // test program that selects no file, so a fixture without one is not a realistic package.
  if (/\b(?:bun test|vitest)\b/.test(JSON.stringify({ scripts: pkg.scripts, nx: pkg.nx }))) {
    await mkdir(join(root, `packages/${pkg.dir}/src`), { recursive: true });
    await writeFile(join(root, `packages/${pkg.dir}/src/index.test.ts`), 'export {};\n');
  }
}

async function readJson(path: string): Promise<Record<string, unknown>> {
  return JSON.parse(await readFile(path, 'utf8'));
}

const originalConsoleError = console.error;

function captureConsoleErrors(): string[] {
  const errors: string[] = [];
  spyOn(console, 'error').mockImplementation((...args: unknown[]) => {
    errors.push(args.join(' '));
  });
  return errors;
}

/**
 * Runs a validator that reports each failure as one console.error line, and returns its count with those lines.
 * The spy is restored here, so a silenced console never leaks into the next test.
 */
function captureValidatorFindings(validate: () => number): { failures: number; findings: string[] } {
  const findings = captureConsoleErrors();
  try {
    return { failures: validate(), findings };
  } finally {
    console.error = originalConsoleError;
  }
}

/** Counts findings per package directory: a finding names its package as `packages/<dir>:` or inside `packages/<dir>/`. */
function countFindingsByPackage(findings: readonly string[], dirs: readonly string[]): Record<string, number> {
  const counts: Record<string, number> = {};
  for (const dir of dirs) {
    const markers = [`packages/${dir}:`, `packages/${dir}/`];
    counts[dir] = findings.filter((finding) => markers.some((marker) => finding.includes(marker))).length;
  }
  return counts;
}

function validRootPackage(extra: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    name: '@smoothbricks/codebase',
    version: '0.0.0',
    private: true,
    license: 'MIT',
    repository: { type: 'git', url: 'git+https://github.com/smoothbricks/codebase.git' },
    packageManager: 'bun@1.3.13',
    engines: { node: '>=24.0.0' },
    devDependencies: { '@types/bun': '1.3.13' },
    nx: { includedScripts: [] },
    workspaces: ['packages/*'],
    ...extra,
  };
}

function validNxJson(): Record<string, unknown> {
  return {
    namedInputs: {
      default: ['{projectRoot}/**/*'],
      production: ['default'],
    },
    targetDefaults: {
      'lint:fix': { executor: 'nx:run-commands' },
    },
    plugins: [
      {
        plugin: '@nx/js/typescript',
        options: {
          typecheck: { targetName: 'typecheck' },
          build: { targetName: 'build', configName: 'tsconfig.lib.json' },
        },
      },
    ],
    release: {
      projectsRelationship: 'independent',
      version: {
        specifierSource: 'conventional-commits',
        currentVersionResolver: 'git-tag',
        fallbackCurrentVersionResolver: 'disk',
        versionActions: '@smoothbricks/nx-plugin/version-actions',
      },
      releaseTag: { pattern: '{projectName}@{version}' },
      changelog: {
        automaticFromRef: true,
        workspaceChangelog: false,
        projectChangelogs: {
          createRelease: false,
          file: false,
          renderOptions: { authors: true, applyUsernameToAuthors: true },
        },
      },
    },
  };
}

function validConfiguredNxJson(): Record<string, unknown> {
  return {
    ...validNxJson(),
    cacheDirectory: '.nx/cache',
    namedInputs: validNamedInputs(),
    targetDefaults: validTargetDefaults(),
    plugins: ['@smoothbricks/nx-plugin'],
  };
}

function validTargetDefaults(): Record<string, unknown> {
  return {
    build: { cache: true },
  };
}

function validNamedInputs(): Record<string, unknown> {
  return {
    default: ['{projectRoot}/**/*', '!{projectRoot}/**/*.md'],
    production: [
      '{projectRoot}/src/**/*',
      '{projectRoot}/package.json',
      '!{projectRoot}/**/__tests__/**',
      '!{projectRoot}/**/*.test.*',
      '!{projectRoot}/**/*.spec.*',
      '!{projectRoot}/**/*.md',
    ],
  };
}

async function writeJson(path: string, value: Record<string, unknown>): Promise<void> {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, `${JSON.stringify(value, null, 2)}\n`);
}
