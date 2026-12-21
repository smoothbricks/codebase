import { beforeEach, describe, expect, it } from 'bun:test';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { addProjectConfiguration, readJson, type Tree } from 'nx/src/devkit-exports.js';
import { createTreeWithEmptyWorkspace } from 'nx/src/devkit-testing-exports.js';
import {
  applyPackageTargetPolicy,
  applyPackageTargetPolicyTree,
  applyPackageTargets,
  checkPackageTargetPolicy,
  checkPackageTargetPolicyTree,
  checkPackageTargets,
  NO_SERIAL_HEAVY_TARGET_CHAIN,
  nxRunAlias,
  packageNxProjectName,
  type ResolvedProjectTargets,
} from './package-target-policy.js';
import { NO_SERIAL_HEAVY_TARGET_CHAIN, validateSerialHeavyTargetChain } from './serial-heavy-chain-policy.js';

describe('package target policy', () => {
  it('reads the object form of workspaces, catalogs beside it, as it reads the array', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-pkg-target-'));
    try {
      await writeJson(join(root, 'packages/app/package.json'), {
        name: '@scope/app',
        nx: {
          name: 'app',
          targets: {
            'build:ts': {
              executor: 'nx:run-commands',
              options: { command: 'tsc --build tsconfig.lib.json', cwd: '{projectRoot}' },
            },
          },
        },
      });
      await writeJson(join(root, 'package.json'), { name: '@scope/root', private: true, workspaces: ['packages/*'] });
      const arrayIssues = checkPackageTargetPolicy(root);
      await writeJson(join(root, 'package.json'), {
        name: '@scope/root',
        private: true,
        workspaces: { packages: ['packages/*'], catalog: { typescript: '^6.0.3' } },
      });

      expect(arrayIssues.length).toBeGreaterThan(0);
      expect(checkPackageTargetPolicy(root)).toEqual(arrayIssues);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
  it('rejects colon-style package Nx targets', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-pkg-target-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@scope/root',
        private: true,
        workspaces: ['packages/*'],
      });
      await writeJson(join(root, 'packages/app/package.json'), {
        name: '@scope/app',
        nx: {
          name: 'app',
          targets: {
            'build:ts': {
              executor: 'nx:run-commands',
              options: { command: 'tsc --build tsconfig.lib.json', cwd: '{projectRoot}' },
            },
            'lint:fix': {
              executor: 'nx:run-commands',
              options: { command: 'biome check --apply', cwd: '{projectRoot}' },
            },
          },
        },
      });

      const issues = checkPackageTargetPolicy(root);
      expect(issues.length).toBeGreaterThanOrEqual(2);
      expect(issues.some((i) => i.message.includes('build:ts') && i.message.includes('colon target names'))).toBe(true);
      expect(issues.some((i) => i.message.includes('lint:fix') && i.message.includes('colon target names'))).toBe(true);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('migrates colon build targets to tool-output names', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-pkg-target-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@scope/root',
        private: true,
        workspaces: ['packages/*'],
      });
      await writeJson(join(root, 'packages/lib/package.json'), {
        name: '@scope/lib',
        dependencies: { '@scope/other': 'workspace:*' },
        scripts: {
          'build:ts': 'nx run lib:build:ts',
        },
        nx: {
          name: 'lib',
          targets: {
            'build:ts': {
              executor: 'nx:run-commands',
              options: { command: 'tsc --build tsconfig.lib.json', cwd: '{projectRoot}' },
            },
            build: {
              executor: 'nx:noop',
              dependsOn: ['^build', 'build:ts'],
            },
          },
        },
      });
      await writeJson(join(root, 'packages/other/package.json'), {
        name: '@scope/other',
      });

      expect(applyPackageTargetPolicy(root)).toBe(true);

      const lib = JSON.parse(await readFile(join(root, 'packages/lib/package.json'), 'utf8'));
      const targets = lib.nx.targets;
      // build:ts should be renamed to tsc-js
      expect(targets['build:ts']).toBeUndefined();
      expect(targets['tsc-js']).toBeDefined();
      expect(targets['tsc-js'].options.command).toBe('tsc --build tsconfig.lib.json');
      // dependsOn in build target should be updated
      expect(targets.build.dependsOn).toContain('tsc-js');
      expect(targets.build.dependsOn).not.toContain('build:ts');
      // scripts should be updated
      expect(lib.scripts['build:ts']).toBe('nx run lib:tsc-js');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('preserves cross-project dependsOn references in apply and check', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-pkg-target-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@scope/root',
        private: true,
        workspaces: ['packages/*'],
      });
      await writeJson(join(root, 'packages/lib/package.json'), {
        name: '@scope/lib',
        dependencies: { '@scope/schema': 'workspace:*' },
        nx: {
          name: 'lib',
          targets: {
            // `wire-schema:build` is Nx's project:target syntax pointing at a real
            // sibling project; only its suffix collides with this project's own
            // `build`, which is exactly what the legacy colon-name migration used
            // to swallow.
            build: {
              executor: 'nx:run-commands',
              options: { command: 'tsc --build tsconfig.lib.json', cwd: '{projectRoot}' },
              dependsOn: ['^build', 'wire-schema:build'],
            },
          },
        },
      });
      await writeJson(join(root, 'packages/schema/package.json'), {
        name: '@scope/schema',
        nx: {
          name: 'wire-schema',
          targets: {
            build: {
              executor: 'nx:run-commands',
              options: { command: 'bun run emit.ts', cwd: '{projectRoot}' },
            },
          },
        },
      });

      applyPackageTargetPolicy(root);

      const lib = JSON.parse(await readFile(join(root, 'packages/lib/package.json'), 'utf8'));
      expect(lib.nx.targets.build.dependsOn).toEqual(['^build', 'wire-schema:build']);
      const issues = checkPackageTargetPolicy(root);
      expect(issues.filter((issue) => issue.message.includes('wire-schema:build'))).toEqual([]);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('removes noop aggregate build targets matching resolved plugin output', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-pkg-target-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@scope/root',
        private: true,
        workspaces: ['packages/*'],
      });
      await writeJson(join(root, 'packages/lib/package.json'), {
        name: '@scope/lib',
        nx: {
          name: 'lib',
          targets: {
            build: {
              executor: 'nx:noop',
              dependsOn: ['^build', '*-js'],
            },
          },
        },
      });

      const resolvedTargetsByProject = new Map<string, ResolvedProjectTargets>([
        ['lib', { targets: new Set(['build', 'tsc-js']) }],
      ]);

      expect(applyPackageTargetPolicy(root, { resolvedTargetsByProject })).toBe(true);

      const lib = JSON.parse(await readFile(join(root, 'packages/lib/package.json'), 'utf8'));
      expect(lib.nx.targets.build).toBeUndefined();
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('keeps non-noop build targets even when dependsOn matches', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-pkg-target-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@scope/root',
        private: true,
        workspaces: ['packages/*'],
      });
      await writeJson(join(root, 'packages/lib/package.json'), {
        name: '@scope/lib',
        nx: {
          name: 'lib',
          targets: {
            build: {
              executor: 'nx:run-commands',
              dependsOn: ['^build', '*-js'],
              options: { command: 'echo build', cwd: '{projectRoot}' },
            },
          },
        },
      });

      const resolvedTargetsByProject = new Map<string, ResolvedProjectTargets>([
        ['lib', { targets: new Set(['build', 'tsc-js']) }],
      ]);

      expect(applyPackageTargetPolicy(root, { resolvedTargetsByProject })).toBe(false);

      const lib = JSON.parse(await readFile(join(root, 'packages/lib/package.json'), 'utf8'));
      expect(lib.nx.targets.build).toBeDefined();
      expect(lib.nx.targets.build.options.command).toBe('echo build');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('rewrites safe scripts into Nx aliases', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-pkg-target-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@scope/root',
        private: true,
        workspaces: ['packages/*'],
      });
      await writeJson(join(root, 'packages/web/package.json'), {
        name: '@scope/web',
        dependencies: { '@scope/lib': 'workspace:*' },
        scripts: {
          dev: 'astro dev',
          build: 'astro build',
        },
        nx: { name: 'web' },
      });
      await writeJson(join(root, 'packages/lib/package.json'), {
        name: '@scope/lib',
      });

      expect(applyPackageTargetPolicy(root)).toBe(true);

      const web = JSON.parse(await readFile(join(root, 'packages/web/package.json'), 'utf8'));
      // Vite/Astro dev servers render best with dynamic legacy output.
      expect(web.scripts.dev).toBe('nx run web:dev --outputStyle=dynamic-legacy');
      // build script should become an Nx alias without streaming flags
      expect(web.scripts.build).toBe('nx run web:build');
      // nx.targets.dev should be created with continuous flag
      expect(web.nx.targets.dev.continuous).toBe(true);
      expect(web.nx.targets.dev.executor).toBe('nx:run-commands');
      expect(web.nx.targets.dev.options.command).toBe('astro dev');
      // nx.targets.build should be created
      expect(web.nx.targets.build.executor).toBe('nx:run-commands');
      expect(web.nx.targets.build.options.command).toBe('astro build');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('rejects recursive script commands', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-pkg-target-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@scope/root',
        private: true,
        workspaces: ['packages/*'],
      });
      await writeJson(join(root, 'packages/app/package.json'), {
        name: '@scope/app',
        dependencies: { '@scope/lib': 'workspace:*' },
        scripts: {
          dev: 'nx run app:dev --outputStyle=stream',
        },
        nx: {
          name: 'app',
          targets: {
            dev: {
              executor: 'nx:run-commands',
              dependsOn: ['^build'],
              continuous: true,
              options: { command: 'bun run dev', cwd: '{projectRoot}' },
            },
          },
        },
      });
      await writeJson(join(root, 'packages/lib/package.json'), {
        name: '@scope/lib',
      });

      const issues = checkPackageTargetPolicy(root);
      expect(issues.some((i) => i.message.includes('options.command must not call scripts.dev'))).toBe(true);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('removes self-recursive scripts using resolved Nx target metadata', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-pkg-target-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@scope/root',
        private: true,
        workspaces: ['packages/*'],
      });
      await writeJson(join(root, 'packages/app/package.json'), {
        name: '@scope/app',
        dependencies: { '@scope/lib': 'workspace:*' },
        scripts: {
          build: 'nx run app:build',
          test: 'bun test',
        },
        nx: {
          name: 'app',
          targets: {
            'tsdown-js': {
              executor: 'nx:run-commands',
              options: { command: 'tsdown', cwd: '{projectRoot}' },
            },
          },
        },
      });
      await writeJson(join(root, 'packages/lib/package.json'), {
        name: '@scope/lib',
      });
      const resolvedTargetsByProject = new Map<string, ResolvedProjectTargets>([
        [
          'app',
          {
            targets: new Set(['build', 'test', 'tsdown-js']),
            targetExecutors: new Map([
              ['build', 'nx:run-script'],
              ['test', 'nx:run-script'],
              ['tsdown-js', 'nx:run-commands'],
            ]),
            targetScripts: new Map([
              ['build', 'build'],
              ['test', 'test'],
            ]),
          },
        ],
      ]);

      const issues = checkPackageTargetPolicy(root, { resolvedTargetsByProject });
      expect(issues.some((i) => i.message.includes('scripts.build recursively delegates'))).toBe(true);
      expect(applyPackageTargetPolicy(root, { resolvedTargetsByProject })).toBe(true);

      const app = JSON.parse(await readFile(join(root, 'packages/app/package.json'), 'utf8'));
      expect(app.scripts.build).toBeUndefined();
      expect(app.scripts.test).toBe('bun test');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('keeps self-alias scripts when resolved target comes from project configuration', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-pkg-target-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@scope/root',
        private: true,
        workspaces: ['packages/*'],
      });
      await writeJson(join(root, 'packages/app/package.json'), {
        name: '@scope/app',
        dependencies: { '@scope/lib': 'workspace:*' },
        scripts: {
          build: 'nx run app:build',
        },
        nx: { name: 'app' },
      });
      await writeJson(join(root, 'packages/lib/package.json'), {
        name: '@scope/lib',
      });
      const resolvedTargetsByProject = new Map<string, ResolvedProjectTargets>([
        [
          'app',
          {
            targets: new Set(['build']),
            targetExecutors: new Map([['build', 'nx:run-commands']]),
          },
        ],
      ]);

      expect(applyPackageTargetPolicy(root, { resolvedTargetsByProject })).toBe(false);

      const app = JSON.parse(await readFile(join(root, 'packages/app/package.json'), 'utf8'));
      expect(app.scripts.build).toBe('nx run app:build');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('accepts stream output style on non-continuous nx aliases', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-pkg-target-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@scope/root',
        private: true,
        workspaces: ['packages/*'],
      });
      await writeJson(join(root, 'packages/app/package.json'), {
        name: '@scope/app',
        dependencies: { '@scope/lib': 'workspace:*' },
        scripts: {
          deploy: 'nx run app:deploy:production --outputStyle=stream',
        },
        nx: {
          name: 'app',
          targets: {
            deploy: {
              executor: 'nx:run-commands',
              options: { command: 'wrangler deploy --env production', cwd: '{projectRoot}' },
              configurations: {
                production: { command: 'wrangler deploy --env production' },
              },
            },
          },
        },
      });
      await writeJson(join(root, 'packages/lib/package.json'), {
        name: '@scope/lib',
      });

      const issues = checkPackageTargetPolicy(root);
      expect(issues.some((i) => i.message.includes('scripts.deploy must delegate'))).toBe(false);
      expect(applyPackageTargetPolicy(root)).toBe(false);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('moves env assignments into target options', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-pkg-target-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@scope/root',
        private: true,
        workspaces: ['packages/*'],
      });
      await writeJson(join(root, 'packages/web/package.json'), {
        name: '@scope/web',
        dependencies: { '@scope/lib': 'workspace:*' },
        scripts: {
          dev: "NODE_OPTIONS='--max-old-space-size=4096' astro dev",
        },
        nx: { name: 'web' },
      });
      await writeJson(join(root, 'packages/lib/package.json'), {
        name: '@scope/lib',
      });

      expect(applyPackageTargetPolicy(root)).toBe(true);

      const web = JSON.parse(await readFile(join(root, 'packages/web/package.json'), 'utf8'));
      expect(web.nx.targets.dev.options.command).toBe('astro dev');
      expect(web.nx.targets.dev.options.env).toEqual({ NODE_OPTIONS: '--max-old-space-size=4096' });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('requires test entrypoint when test files exist', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-pkg-target-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@scope/root',
        private: true,
        workspaces: ['packages/*'],
      });
      const pkgDir = join(root, 'packages/lib');
      const srcDir = join(pkgDir, 'src');
      await mkdir(srcDir, { recursive: true });
      await writeJson(join(pkgDir, 'package.json'), {
        name: '@scope/lib',
        nx: { name: 'lib' },
      });
      // Create a test file without a scripts.test entry
      await writeFile(join(srcDir, 'example.test.ts'), 'import { test } from "bun:test";\n');

      const issues = checkPackageTargetPolicy(root);
      expect(issues.some((i) => i.message.includes('test files require scripts.test or nx.targets.test'))).toBe(true);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('accepts wildcard aggregate build dependencies', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoothbricks-pkg-target-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@scope/root',
        private: true,
        workspaces: ['packages/*'],
      });
      await writeJson(join(root, 'packages/lib/package.json'), {
        name: '@scope/lib',
        nx: {
          name: 'lib',
          targets: {
            build: {
              executor: 'nx:noop',
              dependsOn: ['^build', '*-js', '*-wasm'],
            },
          },
        },
      });

      const issues = checkPackageTargetPolicy(root);
      // No issue about missing targets for wildcard dependencies
      const buildIssues = issues.filter((i) => i.message.includes('dependsOn references missing target'));
      expect(buildIssues).toEqual([]);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

describe('per-package checkPackageTargets', () => {
  it('detects colon target names', () => {
    const pkg = {
      nx: {
        name: 'lib',
        targets: {
          'build:ts': { executor: 'nx:run-commands', options: { command: 'tsc' } },
        },
      },
    };
    const issues = checkPackageTargets(pkg, 'packages/lib');
    expect(issues.some((i) => i.message.includes('build:ts') && i.message.includes('colon'))).toBe(true);
  });

  it('accepts the Nx inferred-target merge marker', () => {
    const pkg = {
      nx: {
        name: 'lib',
        targets: {
          build: { dependsOn: ['...', 'rust-dist'] },
        },
      },
    };

    expect(checkPackageTargets(pkg, 'packages/lib', new Set(['build', 'rust-dist']))).toEqual([]);
  });
});

describe('per-package applyPackageTargets', () => {
  it('limits JavaScript output targets to dependency JavaScript outputs', () => {
    const pkg: Record<string, unknown> = {
      name: '@scope/lib',
      dependencies: { '@scope/other': 'workspace:*' },
      scripts: { compile: 'tsdown' },
      nx: { name: 'lib' },
    };
    const workspaceNames = new Set(['@scope/lib', '@scope/other']);

    expect(applyPackageTargets(pkg, 'packages/lib', workspaceNames)).toBe(true);
    const nx = pkg.nx;
    if (!isRecord(nx) || !isRecord(nx.targets) || !isRecord(nx.targets['tsdown-js'])) {
      throw new Error('expected generated tsdown-js target');
    }
    expect(nx.targets['tsdown-js'].dependsOn).toEqual(['^*-js']);
  });

  it('migrates colon targets and rewrites scripts', () => {
    const pkg: Record<string, unknown> = {
      name: '@scope/lib',
      dependencies: { '@scope/other': 'workspace:*' },
      scripts: {
        'build:ts': 'nx run lib:build:ts',
      },
      nx: {
        name: 'lib',
        targets: {
          'build:ts': {
            executor: 'nx:run-commands',
            options: { command: 'tsc --build tsconfig.lib.json', cwd: '{projectRoot}' },
          },
        },
      },
    };
    const workspaceNames = new Set(['@scope/lib', '@scope/other']);
    expect(applyPackageTargets(pkg, 'packages/lib', workspaceNames)).toBe(true);
    const nx = pkg.nx;
    if (!isRecord(nx) || !isRecord(nx.targets)) {
      throw new Error('expected generated Nx targets');
    }
    const targets = nx.targets;
    expect(targets['build:ts']).toBeUndefined();
    expect(targets['tsc-js']).toBeDefined();
  });
});

describe('nxRunAlias', () => {
  it('generates streaming flags for continuous targets', () => {
    expect(nxRunAlias('app', 'dev', true)).toBe('nx run app:dev --outputStyle=stream');
  });

  it('uses dynamic legacy output for Astro and Vite dev targets', () => {
    expect(nxRunAlias('app', 'dev', true, 'astro dev')).toBe('nx run app:dev --outputStyle=dynamic-legacy');
    expect(nxRunAlias('app', 'serve', true, 'vite dev --host 0.0.0.0')).toBe(
      'nx run app:serve --outputStyle=dynamic-legacy',
    );
  });

  it('generates plain alias for non-continuous targets', () => {
    expect(nxRunAlias('app', 'build', false)).toBe('nx run app:build');
  });

  it('delegates test targets to boundedTestScriptAlias', () => {
    expect(nxRunAlias('app', 'test', false)).toBe('nx run app:test --outputStyle=stream');
  });
});

describe('packageNxProjectName', () => {
  it('returns nx.name when present', () => {
    expect(packageNxProjectName({ nx: { name: 'my-lib' } })).toBe('my-lib');
  });

  it('falls back to package name', () => {
    expect(packageNxProjectName({ name: '@scope/my-lib' })).toBe('@scope/my-lib');
  });

  it('returns null for anonymous packages', () => {
    expect(packageNxProjectName({})).toBeNull();
  });
});

// ---------------------------------------------------------------------------
// Tree-based tests
// ---------------------------------------------------------------------------

function addProject(tree: Tree, name: string, root: string, options: { keepProjectJson?: boolean } = {}): void {
  addProjectConfiguration(tree, name, {
    root,
    sourceRoot: `${root}/src`,
    projectType: 'library',
    targets: {},
  });
  if (!options.keepProjectJson && tree.exists(`${root}/project.json`)) {
    tree.delete(`${root}/project.json`);
  }
}

function writeJsonFile(tree: Tree, filePath: string, value: unknown): void {
  tree.write(filePath, `${JSON.stringify(value, null, 2)}\n`);
}

describe('checkPackageTargetPolicyTree', () => {
  let tree: Tree;

  beforeEach(() => {
    tree = createTreeWithEmptyWorkspace();
  });

  it('detects colon-style Nx targets', () => {
    addProject(tree, 'app', 'packages/app');
    writeJsonFile(tree, 'packages/app/package.json', {
      name: '@scope/app',
      nx: {
        name: 'app',
        targets: {
          'build:ts': {
            executor: 'nx:run-commands',
            options: { command: 'tsc --build tsconfig.lib.json', cwd: '{projectRoot}' },
          },
          'lint:fix': {
            executor: 'nx:run-commands',
            options: { command: 'biome check --apply', cwd: '{projectRoot}' },
          },
        },
      },
    });

    const issues = checkPackageTargetPolicyTree(tree);
    expect(issues.length).toBeGreaterThanOrEqual(2);
    expect(issues.some((i) => i.message.includes('build:ts') && i.message.includes('colon target names'))).toBe(true);
    expect(issues.some((i) => i.message.includes('lint:fix') && i.message.includes('colon target names'))).toBe(true);
  });

  it('requires test entrypoint when test files exist', () => {
    addProject(tree, 'lib', 'packages/lib');
    writeJsonFile(tree, 'packages/lib/package.json', {
      name: '@scope/lib',
      nx: { name: 'lib' },
    });
    tree.write('packages/lib/src/example.test.ts', 'import { test } from "bun:test";\n');

    const issues = checkPackageTargetPolicyTree(tree);
    expect(issues.some((i) => i.message.includes('test files require scripts.test or nx.targets.test'))).toBe(true);
  });

  it('accepts packages with test entrypoint', () => {
    addProject(tree, 'lib', 'packages/lib');
    writeJsonFile(tree, 'packages/lib/package.json', {
      name: '@scope/lib',
      scripts: { test: 'bun test' },
      nx: { name: 'lib' },
    });
    tree.write('packages/lib/src/example.test.ts', 'import { test } from "bun:test";\n');

    const issues = checkPackageTargetPolicyTree(tree);
    expect(issues.filter((i) => i.message.includes('test files require'))).toEqual([]);
  });

  it('does not read test files out of build output or dot-directories', () => {
    addProject(tree, 'lib', 'packages/lib');
    writeJsonFile(tree, 'packages/lib/package.json', {
      name: '@scope/lib',
      nx: { name: 'lib' },
    });
    // Stale emit, cargo's tree and a runtime cache all carry test-shaped files; none is a
    // source the package must wire a test target for.
    tree.write('packages/lib/dist-test/example.test.js', 'export {};\n');
    tree.write('packages/lib/target/debug/build/example.test.ts', 'export {};\n');
    tree.write('packages/lib/.runtime/cache-pin/test/example.test.ts', 'export {};\n');

    const issues = checkPackageTargetPolicyTree(tree);
    expect(issues.filter((i) => i.message.includes('test files require'))).toEqual([]);
  });

  it('accepts wildcard aggregate build dependencies', () => {
    addProject(tree, 'lib', 'packages/lib');
    writeJsonFile(tree, 'packages/lib/package.json', {
      name: '@scope/lib',
      nx: {
        name: 'lib',
        targets: {
          build: {
            executor: 'nx:noop',
            dependsOn: ['^build', '*-js', '*-wasm'],
          },
        },
      },
    });

    const issues = checkPackageTargetPolicyTree(tree);
    const buildIssues = issues.filter((i) => i.message.includes('dependsOn references missing target'));
    expect(buildIssues).toEqual([]);
  });

  it('accepts platform-only target families without an ordinary build aggregate', () => {
    addProject(tree, 'native', 'packages/native');
    writeJsonFile(tree, 'packages/native/package.json', {
      name: '@scope/native',
      nx: { name: 'native' },
    });
    const resolvedTargetsByProject = new Map<string, ResolvedProjectTargets>([
      [
        'native',
        {
          targets: new Set(['bundle-ios', 'prepare-macos', 'bundle-linux']),
          targetDependencies: new Map([
            ['bundle-ios', ['prepare-macos', '^build']],
            ['prepare-macos', []],
            ['bundle-linux', ['^build']],
          ]),
        },
      ],
    ]);

    expect(checkPackageTargetPolicyTree(tree, { resolvedTargetsByProject })).toEqual([]);
  });

  it('rejects cross-family dependencies in resolved platform target closures', () => {
    addProject(tree, 'native', 'packages/native');
    writeJsonFile(tree, 'packages/native/package.json', {
      name: '@scope/native',
      nx: { name: 'native' },
    });
    const resolvedTargetsByProject = new Map<string, ResolvedProjectTargets>([
      [
        'native',
        {
          targets: new Set(['bundle-ios', 'prepare-macos', 'compile-js', 'bundle-linux']),
          targetDependencies: new Map([
            ['bundle-ios', ['prepare-macos', '^build']],
            ['prepare-macos', ['compile-js']],
            ['bundle-linux', ['bundle-ios']],
          ]),
        },
      ],
    ]);

    const issues = checkPackageTargetPolicyTree(tree, { resolvedTargetsByProject });

    expect(
      issues.some(
        (issue) =>
          issue.message.includes('platform target bundle-ios dependency closure') &&
          issue.message.includes('non-macos sibling target compile-js'),
      ),
    ).toBe(true);
    expect(
      issues.some(
        (issue) =>
          issue.message.includes('platform target bundle-linux dependency closure') &&
          issue.message.includes('non-linux sibling target bundle-ios'),
      ),
    ).toBe(true);
    expect(issues.some((issue) => issue.message.includes('non-macos sibling target prepare-macos'))).toBe(false);
  });

  it('rejects recursive script commands', () => {
    addProject(tree, 'app', 'packages/app');
    addProject(tree, 'lib', 'packages/lib');
    writeJsonFile(tree, 'packages/app/package.json', {
      name: '@scope/app',
      dependencies: { '@scope/lib': 'workspace:*' },
      scripts: {
        dev: 'nx run app:dev --outputStyle=stream',
      },
      nx: {
        name: 'app',
        targets: {
          dev: {
            executor: 'nx:run-commands',
            dependsOn: ['^build'],
            continuous: true,
            options: { command: 'bun run dev', cwd: '{projectRoot}' },
          },
        },
      },
    });
    writeJsonFile(tree, 'packages/lib/package.json', {
      name: '@scope/lib',
      nx: { name: 'lib' },
    });

    const issues = checkPackageTargetPolicyTree(tree);
    expect(issues.some((i) => i.message.includes('options.command must not call scripts.dev'))).toBe(true);
  });
});

describe('applyPackageTargetPolicyTree', () => {
  let tree: Tree;

  beforeEach(() => {
    tree = createTreeWithEmptyWorkspace();
  });

  it('migrates colon build targets to tool-output names', () => {
    addProject(tree, 'lib', 'packages/lib');
    addProject(tree, 'other', 'packages/other');
    writeJsonFile(tree, 'packages/lib/package.json', {
      name: '@scope/lib',
      dependencies: { '@scope/other': 'workspace:*' },
      scripts: {
        'build:ts': 'nx run lib:build:ts',
      },
      nx: {
        name: 'lib',
        targets: {
          'build:ts': {
            executor: 'nx:run-commands',
            options: { command: 'tsc --build tsconfig.lib.json', cwd: '{projectRoot}' },
          },
          build: {
            executor: 'nx:noop',
            dependsOn: ['^build', 'build:ts'],
          },
        },
      },
    });
    writeJsonFile(tree, 'packages/other/package.json', {
      name: '@scope/other',
    });

    expect(applyPackageTargetPolicyTree(tree)).toBe(true);

    const lib = readJson(tree, 'packages/lib/package.json');
    const targets = lib.nx.targets;
    expect(targets['build:ts']).toBeUndefined();
    expect(targets['tsc-js']).toBeDefined();
    expect(targets['tsc-js'].options.command).toBe('tsc --build tsconfig.lib.json');
    expect(targets.build.dependsOn).toContain('tsc-js');
    expect(targets.build.dependsOn).not.toContain('build:ts');
    expect(lib.scripts['build:ts']).toBe('nx run lib:tsc-js');
  });

  it('removes noop aggregate build targets matching resolved plugin output', () => {
    addProject(tree, 'lib', 'packages/lib');
    writeJsonFile(tree, 'packages/lib/package.json', {
      name: '@scope/lib',
      nx: {
        name: 'lib',
        targets: {
          build: {
            executor: 'nx:noop',
            dependsOn: ['^build', '*-js'],
          },
        },
      },
    });

    const resolvedTargetsByProject = new Map<string, ResolvedProjectTargets>([
      ['lib', { targets: new Set(['build', 'tsc-js']) }],
    ]);

    expect(applyPackageTargetPolicyTree(tree, { resolvedTargetsByProject })).toBe(true);

    const lib = readJson(tree, 'packages/lib/package.json');
    expect(lib.nx.targets.build).toBeUndefined();
  });

  it('keeps non-noop build targets even when dependsOn matches', () => {
    addProject(tree, 'lib', 'packages/lib');
    writeJsonFile(tree, 'packages/lib/package.json', {
      name: '@scope/lib',
      nx: {
        name: 'lib',
        targets: {
          build: {
            executor: 'nx:run-commands',
            dependsOn: ['^build', '*-js'],
            options: { command: 'echo build', cwd: '{projectRoot}' },
          },
        },
      },
    });

    const resolvedTargetsByProject = new Map<string, ResolvedProjectTargets>([
      ['lib', { targets: new Set(['build', 'tsc-js']) }],
    ]);

    expect(applyPackageTargetPolicyTree(tree, { resolvedTargetsByProject })).toBe(false);

    const lib = readJson(tree, 'packages/lib/package.json');
    expect(lib.nx.targets.build).toBeDefined();
    expect(lib.nx.targets.build.options.command).toBe('echo build');
  });

  it('rewrites safe scripts into Nx aliases', () => {
    addProject(tree, 'web', 'packages/web');
    addProject(tree, 'lib', 'packages/lib');
    writeJsonFile(tree, 'packages/web/package.json', {
      name: '@scope/web',
      dependencies: { '@scope/lib': 'workspace:*' },
      scripts: {
        dev: 'astro dev',
        build: 'astro build',
      },
      nx: { name: 'web' },
    });
    writeJsonFile(tree, 'packages/lib/package.json', {
      name: '@scope/lib',
      nx: { name: 'lib' },
    });

    expect(applyPackageTargetPolicyTree(tree)).toBe(true);

    const web = readJson(tree, 'packages/web/package.json');
    expect(web.scripts.dev).toBe('nx run web:dev --outputStyle=dynamic-legacy');
    expect(web.scripts.build).toBe('nx run web:build');
    expect(web.nx.targets.dev.continuous).toBe(true);
    expect(web.nx.targets.dev.executor).toBe('nx:run-commands');
    expect(web.nx.targets.dev.options.command).toBe('astro dev');
    expect(web.nx.targets.build.executor).toBe('nx:run-commands');
    expect(web.nx.targets.build.options.command).toBe('astro build');
  });

  it('moves env assignments into target options', () => {
    addProject(tree, 'web', 'packages/web');
    addProject(tree, 'lib', 'packages/lib');
    writeJsonFile(tree, 'packages/web/package.json', {
      name: '@scope/web',
      dependencies: { '@scope/lib': 'workspace:*' },
      scripts: {
        dev: "NODE_OPTIONS='--max-old-space-size=4096' astro dev",
      },
      nx: { name: 'web' },
    });
    writeJsonFile(tree, 'packages/lib/package.json', {
      name: '@scope/lib',
      nx: { name: 'lib' },
    });

    expect(applyPackageTargetPolicyTree(tree)).toBe(true);

    const web = readJson(tree, 'packages/web/package.json');
    expect(web.nx.targets.dev.options.command).toBe('astro dev');
    expect(web.nx.targets.dev.options.env).toEqual({ NODE_OPTIONS: '--max-old-space-size=4096' });
  });

  it('returns false when no changes needed', () => {
    addProject(tree, 'lib', 'packages/lib');
    writeJsonFile(tree, 'packages/lib/package.json', {
      name: '@scope/lib',
      nx: { name: 'lib' },
    });

    expect(applyPackageTargetPolicyTree(tree)).toBe(false);
  });

  it('skips projects without package.json', () => {
    addProject(tree, 'native', 'packages/native', { keepProjectJson: true });
    // No package.json written — should not throw
    expect(applyPackageTargetPolicyTree(tree)).toBe(false);
  });
});

describe('NO_SERIAL_HEAVY_TARGET_CHAIN policy', () => {
  it('rejects serial && and ; chains of independent heavy compiler/codegen/test invocations', () => {
    const cases: Array<{ name: string; executor: string; command: string }> = [
      {
        name: 'scriptc build &&',
        executor: 'nx:run-commands',
        command:
          'mkdir -p dist && scriptc build src/a.ts --emit=obj --out dist/a.o && scriptc build src/b.ts --emit=obj --out dist/b.o',
      },
      {
        name: 'scriptc build ;',
        executor: 'nx:run-commands',
        command: 'set -eu; scriptc build src/a.ts --out dist/a.o; scriptc build src/b.ts --out dist/b.o',
      },
      {
        name: 'bend-emit &&',
        executor: 'nx:run-commands',
        command:
          'bun node_modules/.bin/bend-emit laws/a.bend --sts-module src/a.gen.ts && bun node_modules/.bin/bend-emit laws/b.bend --sts-module src/b.gen.ts',
      },
      {
        name: 'tsc &&',
        executor: 'nx:run-commands',
        command: 'rm -rf dist && tsc -p tsconfig.a.json && tsc -p tsconfig.b.json',
      },
      {
        name: 'bun test && on bounded-exec',
        executor: '@smoothbricks/nx-plugin:bounded-exec',
        command: 'bun test --timeout=0 && bun test --timeout=0 ./src/isolated.test.ts',
      },
      {
        name: 'zig cc && go build',
        executor: 'nx:run-commands',
        command: 'zig cc -c src/a.c -o dist/a.o && go build ./cmd/app',
      },
    ];

    for (const testCase of cases) {
      const issues = checkPackageTargets(
        {
          name: '@scope/pkg',
          nx: {
            name: 'pkg',
            targets: {
              build: {
                executor: testCase.executor,
                options: { command: testCase.command, cwd: '{projectRoot}' },
              },
            },
          },
        },
        'packages/pkg',
      );
      expect(issues, testCase.name).toHaveLength(1);
      expect(issues[0]?.message, testCase.name).toContain(NO_SERIAL_HEAVY_TARGET_CHAIN);
      expect(issues[0]?.message, testCase.name).toContain('nx:noop');
    }
  });

  it('rejects serial shell loops wrapping heavy invocations', () => {
    const issues = checkPackageTargets(
      {
        name: '@scope/pkg',
        nx: {
          name: 'pkg',
          targets: {
            build: {
              executor: 'nx:run-commands',
              options: {
                command:
                  'set -eu; for target in a b c; do scriptc build src/$target.ts --emit=obj --out dist/$target.o; done',
                cwd: '{projectRoot}',
              },
            },
          },
        },
      },
      'packages/pkg',
    );
    expect(issues).toHaveLength(1);
    expect(issues[0]?.message).toContain(NO_SERIAL_HEAVY_TARGET_CHAIN);
    expect(issues[0]?.message).toContain('serial shell loop');
  });

  it('rejects options.commands with parallel: false chaining heavy invocations', () => {
    const issues = checkPackageTargets(
      {
        name: '@scope/pkg',
        nx: {
          name: 'pkg',
          targets: {
            build: {
              executor: 'nx:run-commands',
              options: {
                parallel: false,
                commands: ['cargo build -p crate-a', 'cargo build -p crate-b'],
                cwd: '{projectRoot}',
              },
            },
          },
        },
      },
      'packages/pkg',
    );
    expect(issues).toHaveLength(1);
    expect(issues[0]?.message).toContain(NO_SERIAL_HEAVY_TARGET_CHAIN);
  });

  it('allows valid single-command stage-and-mv wrappers, data-dependent pipelines, mutually exclusive if/else, and parallel commands', () => {
    const issues = checkPackageTargets(
      {
        name: '@scope/pkg',
        nx: {
          name: 'pkg',
          targets: {
            stageAndMv: {
              executor: 'nx:run-commands',
              options: {
                command:
                  'set -eu; stage=$(mktemp -d); trap "rm -rf \\\\"$stage\\\\"" EXIT; mkdir -p dist; scriptc build src/a.ts --emit=obj --out "$stage/a.o" && llvm-ar rcs "$stage/liba.a" "$stage/a.o" && mv -f "$stage/liba.a" dist/liba.a',
                cwd: '{projectRoot}',
              },
            },
            dataDependent: {
              executor: 'nx:run-commands',
              options: {
                command:
                  'mkdir -p dist && scriptc build src/kernel.ts --emit=llvm --out dist/kernel.ll && custom-clang -O3 -c dist/kernel.ll -o dist/kernel.o',
                cwd: '{projectRoot}',
              },
            },
            branching: {
              executor: 'nx:run-commands',
              options: {
                command:
                  'set -eu; if [ "$(uname -s)" = "Darwin" ]; then env -u SCRIPTC_TARGET scriptc build src/native.ts --out dist/a.o; else SCRIPTC_CODEGEN_THREADS=1 scriptc build src/native.ts --out dist/a.o; fi; llvm-ar rcs dist/liba.a dist/a.o',
                cwd: '{projectRoot}',
              },
            },
            lightweightCopyLoop: {
              executor: 'nx:run-commands',
              options: {
                command: 'set -eu; cargo build -p a -p b; for bin in a b; do cp target/debug/$bin dist/$bin; done',
                cwd: '{projectRoot}',
              },
            },
            parallelCommands: {
              executor: 'nx:run-commands',
              options: {
                parallel: true,
                commands: ['tsc -p tsconfig.a.json', 'tsc -p tsconfig.b.json'],
                cwd: '{projectRoot}',
              },
            },
            aggregate: {
              executor: 'nx:noop',
              dependsOn: ['stageAndMv', 'dataDependent'],
            },
          },
        },
      },
      'packages/pkg',
    );
    expect(issues).toEqual([]);
  });

  it('rejects serial heavy invocations hidden behind shell variable aliases', () => {
    const issues = checkPackageTargets(
      {
        name: '@scope/pkg',
        nx: {
          targets: {
            build: {
              executor: 'nx:run-commands',
              options: {
                command:
                  'set -euo pipefail; bin=node_modules/.bin/scriptc; "$bin" build src/a.ts --emit=obj --out dist/a.o; "$bin" build src/b.ts --emit=obj --out dist/b.o',
                cwd: '{projectRoot}',
              },
            },
          },
        },
      },
      'packages/pkg',
    );
    expect(issues).toHaveLength(1);
    expect(issues[0]?.message).toContain(NO_SERIAL_HEAVY_TARGET_CHAIN);
    expect(issues[0]?.message).toContain('scriptc build, scriptc build');
  });

  it('allows a single variable-aliased heavy invocation with archive and emit', () => {
    const issues = checkPackageTargets(
      {
        name: '@scope/pkg',
        nx: {
          targets: {
            build: {
              executor: 'nx:run-commands',
              options: {
                command:
                  'set -euo pipefail; bin=node_modules/.bin/scriptc; "$bin" build src/a.ts --emit=obj --out dist/a.o; llvm-ar rcs dist/liba.a dist/a.o; "$bin" check src/a.ts',
                cwd: '{projectRoot}',
              },
            },
          },
        },
      },
      'packages/pkg',
    );
    expect(issues).toEqual([]);
  });
});

async function writeJson(path: string, value: unknown): Promise<void> {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, `${JSON.stringify(value, null, 2)}\n`);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

describe('NO_SERIAL_HEAVY_TARGET_CHAIN tightened compile+run and multi-bun policy', () => {
  it('rejects compiler + script/test chains with actionable leaf target + dependsOn split hints', () => {
    const ttscManifestIssues = validateSerialHeavyTargetChain(
      {
        executor: 'nx:run-commands',
        options: {
          command: 'ttsc -p tsconfig.wire-corpus-manifest.json --emit && bun --config=/dev/null src/generate.ts',
        },
      },
      'packages/wire/package.json',
      'generate-wire-corpus',
    );
    expect(ttscManifestIssues).toHaveLength(1);
    expect(ttscManifestIssues[0]?.message).toContain(NO_SERIAL_HEAVY_TARGET_CHAIN);
    expect(ttscManifestIssues[0]?.message).toContain('tsc-wire-corpus-manifest');
    expect(ttscManifestIssues[0]?.message).toContain('dependsOn');
    expect(ttscManifestIssues[0]?.message).toContain('nx:noop');

    const compileRunCases: Array<{ readonly name: string; readonly command: string }> = [
      {
        name: 'stsc + node',
        command: 'stsc build src/kernel.ts --emit=obj --out dist/kernel.o && node scripts/post.mjs',
      },
      {
        name: 'cargo + sh',
        command: 'cargo build --release && sh scripts/package.sh',
      },
      {
        name: 'rustc + bun',
        command: 'rustc src/main.rs -o dist/main && bun scripts/verify.ts',
      },
      {
        name: 'tsc + bash',
        command: 'tsc -p tsconfig.producer-validators.json && bash scripts/gen.sh',
      },
      {
        name: 'go build + bun',
        command: 'go build ./... && bun scripts/check.ts',
      },
      {
        name: 'zig cc + node',
        command: 'zig cc -c src/a.c -o dist/a.o && node scripts/wrap.mjs',
      },
      {
        name: 'bend-emit + bun',
        command: 'bend-emit src/k.bend --ts-module dist/k.ts && bun scripts/check.ts',
      },
      {
        name: 'semicolon ttsc + bun',
        command: 'ttsc -p tsconfig.tree.json --emit; bun src/run.ts',
      },
    ];

    for (const testCase of compileRunCases) {
      const issues = validateSerialHeavyTargetChain(
        {
          executor: '@smoothbricks/nx-plugin:bounded-exec',
          options: { command: testCase.command },
        },
        'packages/example/package.json',
        'build',
      );
      expect(issues, testCase.name).toHaveLength(1);
      expect(issues[0]?.message, testCase.name).toContain(NO_SERIAL_HEAVY_TARGET_CHAIN);
      expect(issues[0]?.message, testCase.name).toContain('dependsOn');
      expect(issues[0]?.message, testCase.name).toContain('nx:noop');
    }
  });

  it('rejects serial multi-bun script and test chains while allowing single script or compiler invocations', () => {
    const multiBunCases: Array<{ readonly name: string; readonly command: string }> = [
      { name: 'two bun scripts &&', command: 'bun src/step1.ts && bun src/step2.ts' },
      { name: 'two bun test &&', command: 'bun test src/a.test.ts && bun test src/b.test.ts' },
      { name: 'bun script then bun test ;', command: 'bun src/gen.ts; bun test src/gen.test.ts' },
    ];

    for (const testCase of multiBunCases) {
      const issues = validateSerialHeavyTargetChain(
        {
          executor: 'nx:run-commands',
          options: { command: testCase.command },
        },
        'packages/example/package.json',
        'test',
      );
      expect(issues, testCase.name).toHaveLength(1);
      expect(issues[0]?.message, testCase.name).toContain(NO_SERIAL_HEAVY_TARGET_CHAIN);
      expect(issues[0]?.message, testCase.name).toContain('nx:noop');
    }

    const allowedSingleCommands: readonly string[] = [
      'bun --config=/dev/null src/generate.ts',
      'node scripts/generate.mjs',
      'sh scripts/copy-assets.sh',
      'ttsc -p tsconfig.wire-corpus-manifest.json --emit',
      'stsc build src/kernel.ts --emit=obj --out dist/kernel.o',
    ];

    for (const command of allowedSingleCommands) {
      const issues = validateSerialHeavyTargetChain(
        {
          executor: 'nx:run-commands',
          options: { command },
        },
        'packages/example/package.json',
        'leaf',
      );
      expect(issues, command).toEqual([]);
    }
  });
});
