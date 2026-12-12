import { afterEach, describe, expect, it } from 'bun:test';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { addProjectConfiguration, parseJson, readJson, type Tree, writeJson } from 'nx/src/devkit-exports.js';
import { createTreeWithEmptyWorkspace } from 'nx/src/devkit-testing-exports.js';
import { flushChanges, FsTree } from 'nx/src/generators/tree.js';
import { generateManagedFiles } from './managed-files/generator.js';
import { inspectManagedPaths } from './managed-files/paths.js';
import { assertNoManagedConflicts, stageManagedFiles } from './managed-files/tree.js';
import {
  applyLibTsconfigReferences,
  applyPackageTsconfigReferences,
  applyRootSolutionTsconfigReferences,
  findCompositeReferenceCycles,
  isSolutionTsconfig,
  resolveTsconfigOption,
  treeTsconfigReader,
} from './tsconfig-references-policy.js';
import {
  checkTypecheckTestPolicy,
  checkTypecheckTestPolicyTree,
  renderTypecheckTestFiles,
  treeSourceListing,
} from './typecheck-test-policy.js';

const temporaryRoots: string[] = [];
afterEach(async () => {
  for (const root of temporaryRoots.splice(0)) {
    await rm(root, { recursive: true, force: true });
  }
});

async function makeTempWorkspace(): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), 'smoo-tsconfig-refs-'));
  temporaryRoots.push(root);
  await writeFile(join(root, 'tidy.json'), '{"width":120,"indent":2,"eol":"lf"}\n');
  return root;
}

async function writeJsonFs(path: string, value: unknown): Promise<void> {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, `${JSON.stringify(value, null, 2)}\n`);
}

async function readJsonFs(path: string): Promise<Record<string, unknown>> {
  return parseJson<Record<string, unknown>>(await readFile(path, 'utf8'));
}

function applyPolicyTree(tree: Tree): boolean {
  const results = stageManagedFiles(tree, renderTypecheckTestFiles(tree, treeSourceListing(tree)));
  assertNoManagedConflicts(results);
  return results.some((result) => result.action === 'created' || result.action === 'updated');
}

function applyPolicyDisk(root: string): boolean {
  const tree = new FsTree(root, false);
  const files = renderTypecheckTestFiles(tree, treeSourceListing(tree));
  const results = stageManagedFiles(
    tree,
    files,
    inspectManagedPaths(
      root,
      files.map((file) => file.target),
    ),
  );
  assertNoManagedConflicts(results);
  const changes = tree.listChanges();
  flushChanges(root, changes);
  return changes.length > 0;
}

// ---------------------------------------------------------------------------
// Layer 1: Pure core helpers
// ---------------------------------------------------------------------------

describe('tsconfig-references-policy core helpers', () => {
  it('resolves composite through single and array extends chains without looping on cycles', () => {
    const tree = createTreeWithEmptyWorkspace();
    writeJson(tree, 'tsconfig.base.json', { compilerOptions: { composite: true } });
    writeJson(tree, 'tsconfig.no-composite.json', { compilerOptions: { composite: false } });
    writeJson(tree, 'packages/inherited/tsconfig.lib.json', { extends: '../../tsconfig.base' });
    writeJson(tree, 'packages/overridden/tsconfig.lib.json', {
      extends: ['../../tsconfig.base.json', '../../tsconfig.no-composite.json'],
    });
    writeJson(tree, 'packages/re-enabled/tsconfig.lib.json', {
      extends: ['../../tsconfig.no-composite.json', '../../tsconfig.base.json'],
    });
    writeJson(tree, 'packages/cycle-a/tsconfig.lib.json', { extends: '../cycle-b/tsconfig.lib.json' });
    writeJson(tree, 'packages/cycle-b/tsconfig.lib.json', { extends: '../cycle-a/tsconfig.lib.json' });

    const reader = treeTsconfigReader(tree);
    expect(resolveTsconfigOption(reader, 'packages/inherited/tsconfig.lib.json', 'composite')).toBe(true);
    expect(resolveTsconfigOption(reader, 'packages/overridden/tsconfig.lib.json', 'composite')).toBe(false);
    expect(resolveTsconfigOption(reader, 'packages/re-enabled/tsconfig.lib.json', 'composite')).toBe(true);
    expect(resolveTsconfigOption(reader, 'packages/cycle-a/tsconfig.lib.json', 'composite')).toBeUndefined();
  });

  it('distinguishes solution tsconfigs from source-compiling tsconfigs', () => {
    expect(isSolutionTsconfig({ files: [], references: [] })).toBe(true);
    expect(isSolutionTsconfig({ files: [], include: [], references: [{ path: './tsconfig.lib.json' }] })).toBe(true);
    expect(isSolutionTsconfig({ include: ['src/**/*'], references: [] })).toBe(false);
    expect(isSolutionTsconfig({ files: ['src/index.ts'], references: [] })).toBe(false);
    expect(isSolutionTsconfig({ files: [], include: ['src/**/*.ts'] })).toBe(false);
  });

  it('reconciles lib references while preserving custom non-tsconfig.lib.json references and removing stale ones', () => {
    const tsconfigLib: Record<string, unknown> = {
      extends: '../../tsconfig.base.json',
      references: [
        { path: '../kept/tsconfig.lib.json' },
        { path: '../removed/tsconfig.lib.json' },
        { path: '../custom-lib/tsconfig.build.json' },
        { path: './tsconfig.lib.json' },
        { path: './tsconfig.prelude.json' },
      ],
    };

    const changed = applyLibTsconfigReferences(tsconfigLib, {
      packageRoot: 'packages/app',
      desiredPaths: ['../kept/tsconfig.lib.json', '../added/tsconfig.lib.json'],
      workspacePackageRoots: new Set(['packages/app', 'packages/kept', 'packages/removed', 'packages/added']),
    });

    expect(changed).toBe(true);
    expect(tsconfigLib.references).toEqual([
      { path: '../kept/tsconfig.lib.json' },
      { path: '../custom-lib/tsconfig.build.json' },
      { path: './tsconfig.prelude.json' },
      { path: '../added/tsconfig.lib.json' },
    ]);

    // Second call is idempotent
    expect(
      applyLibTsconfigReferences(tsconfigLib, {
        packageRoot: 'packages/app',
        desiredPaths: ['../kept/tsconfig.lib.json', '../added/tsconfig.lib.json'],
        workspacePackageRoots: new Set(['packages/app', 'packages/kept', 'packages/removed', 'packages/added']),
      }),
    ).toBe(false);
  });

  it('does not invent a references array on tsconfig.lib.json when none are needed', () => {
    const tsconfigLib: Record<string, unknown> = { extends: '../../tsconfig.base.json' };
    expect(
      applyLibTsconfigReferences(tsconfigLib, {
        packageRoot: 'packages/leaf',
        desiredPaths: [],
        workspacePackageRoots: new Set(['packages/leaf']),
      }),
    ).toBe(false);
    expect(Object.hasOwn(tsconfigLib, 'references')).toBe(false);
  });

  it('reconciles package solution tsconfig.json without touching non-solution configs', () => {
    const solution: Record<string, unknown> = {
      files: [],
      include: [],
      references: [{ path: './tsconfig.test.json' }, { path: './tsconfig.node.json' }],
    };
    expect(applyPackageTsconfigReferences(solution, { hasCompositeLib: true })).toBe(true);
    expect(solution.references).toEqual([{ path: './tsconfig.node.json' }, { path: './tsconfig.lib.json' }]);
    expect(applyPackageTsconfigReferences(solution, { hasCompositeLib: true })).toBe(false);

    const nonSolution: Record<string, unknown> = {
      extends: '../../tsconfig.base.json',
      include: ['src/**/*'],
      references: [{ path: '../dep' }],
    };
    expect(applyPackageTsconfigReferences(nonSolution, { hasCompositeLib: true })).toBe(false);
    expect(nonSolution.references).toEqual([{ path: '../dep' }]);
  });

  it('reconciles root solution tsconfig.json while preserving manual non-lib and custom references', () => {
    const tree = createTreeWithEmptyWorkspace();
    writeJson(tree, 'targets/worker/tsconfig.json', { compilerOptions: { composite: true } });
    const rootTsconfig: Record<string, unknown> = {
      extends: './tsconfig.base.json',
      files: [],
      references: [
        { path: './packages/a' },
        { path: './packages/non-composite' },
        { path: './packages/deleted' },
        { path: './targets/worker' },
        { path: './tools/tsconfig.custom.json' },
      ],
    };

    const changed = applyRootSolutionTsconfigReferences(rootTsconfig, {
      desiredPackageRoots: ['packages/a', 'packages/b'],
      managedPackageRoots: new Set(['packages/a', 'packages/b', 'packages/non-composite']),
      workspacePatterns: ['packages/*', 'targets/*'],
      reader: treeTsconfigReader(tree),
    });

    expect(changed).toBe(true);
    expect(rootTsconfig.references).toEqual([
      { path: './packages/a' },
      { path: './targets/worker' },
      { path: './tools/tsconfig.custom.json' },
      { path: './packages/b' },
    ]);
  });

  it('detects circular prod dependency cycles among composite packages', () => {
    const tree = createTreeWithEmptyWorkspace();
    writeJson(tree, 'tsconfig.base.json', { compilerOptions: { composite: true } });
    writeJson(tree, 'packages/a/tsconfig.lib.json', { extends: '../../tsconfig.base.json' });
    writeJson(tree, 'packages/b/tsconfig.lib.json', { extends: '../../tsconfig.base.json' });

    const cycles = findCompositeReferenceCycles(
      [
        { name: '@scope/a', path: 'packages/a', pkg: { dependencies: { '@scope/b': 'workspace:*' } } },
        { name: '@scope/b', path: 'packages/b', pkg: { dependencies: { '@scope/a': 'workspace:*' } } },
      ],
      treeTsconfigReader(tree),
    );
    expect(cycles).toEqual([['packages/a', 'packages/b', 'packages/a']]);
  });
});

// ---------------------------------------------------------------------------
// Layer 2: Tree-based end-to-end policy tests
// ---------------------------------------------------------------------------

describe('automatic TS project-reference synchronization (Tree)', () => {
  it('syncs dependencies, peerDependencies, and optionalDependencies into tsconfig.lib.json while keeping devDependencies in tsconfig.test.json only', () => {
    const tree = createTreeWithEmptyWorkspace();
    writeJson(tree, 'package.json', { name: '@scope/root', workspaces: ['packages/*'] });
    writeJson(tree, 'tsconfig.base.json', { compilerOptions: { composite: true } });
    writeJson(tree, 'tsconfig.json', { extends: './tsconfig.base.json', files: [], references: [] });

    for (const name of ['core', 'peer', 'opt', 'test-utils', 'non-comp', 'app']) {
      addProjectConfiguration(tree, name, { root: `packages/${name}`, targets: {} });
      if (tree.exists(`packages/${name}/project.json`)) tree.delete(`packages/${name}/project.json`);
    }

    // devDependencies cycle: core devDepends on test-utils, while test-utils depends on core.
    // Keeping devDependencies out of tsconfig.lib.json prevents any library reference cycle!
    writeJson(tree, 'packages/core/package.json', {
      name: '@scope/core',
      scripts: { test: 'bun test' },
      devDependencies: { '@scope/test-utils': 'workspace:*' },
      nx: { name: 'core' },
    });
    writeJson(tree, 'packages/core/tsconfig.json', { files: [], include: [], references: [] });
    writeJson(tree, 'packages/core/tsconfig.lib.json', { extends: '../../tsconfig.base.json' });
    tree.write('packages/core/src/core.test.ts', 'export {};\n');

    writeJson(tree, 'packages/test-utils/package.json', {
      name: '@scope/test-utils',
      dependencies: { '@scope/core': 'workspace:*' },
      nx: { name: 'test-utils' },
    });
    writeJson(tree, 'packages/test-utils/tsconfig.json', {
      files: [],
      include: [],
      references: [{ path: './tsconfig.lib.json' }],
    });
    writeJson(tree, 'packages/test-utils/tsconfig.lib.json', { extends: '../../tsconfig.base.json' });

    writeJson(tree, 'packages/peer/package.json', { name: '@scope/peer', nx: { name: 'peer' } });
    writeJson(tree, 'packages/peer/tsconfig.json', {
      files: [],
      include: [],
      references: [{ path: './tsconfig.lib.json' }],
    });
    writeJson(tree, 'packages/peer/tsconfig.lib.json', { extends: '../../tsconfig.base.json' });

    writeJson(tree, 'packages/opt/package.json', { name: '@scope/opt', nx: { name: 'opt' } });
    writeJson(tree, 'packages/opt/tsconfig.json', {
      files: [],
      include: [],
      references: [{ path: './tsconfig.lib.json' }],
    });
    writeJson(tree, 'packages/opt/tsconfig.lib.json', { extends: '../../tsconfig.base.json' });

    writeJson(tree, 'packages/non-comp/package.json', { name: '@scope/non-comp', nx: { name: 'non-comp' } });
    writeJson(tree, 'packages/non-comp/tsconfig.json', {
      files: [],
      include: [],
      references: [{ path: './tsconfig.lib.json' }],
    });
    writeJson(tree, 'packages/non-comp/tsconfig.lib.json', {
      extends: '../../tsconfig.base.json',
      compilerOptions: { composite: false },
    });

    writeJson(tree, 'packages/app/package.json', {
      name: '@scope/app',
      scripts: { test: 'bun test' },
      dependencies: { '@scope/core': 'workspace:*', '@scope/non-comp': 'workspace:*' },
      peerDependencies: { '@scope/peer': 'workspace:*' },
      optionalDependencies: { '@scope/opt': 'workspace:*' },
      devDependencies: { '@scope/test-utils': 'workspace:*' },
      nx: { name: 'app' },
    });
    writeJson(tree, 'packages/app/tsconfig.json', {
      files: [],
      include: [],
      references: [{ path: './tsconfig.lib.json' }, { path: './tsconfig.test.json' }],
    });
    writeJson(tree, 'packages/app/tsconfig.lib.json', {
      extends: '../../tsconfig.base.json',
      references: [{ path: '../test-utils/tsconfig.lib.json' }, { path: '../custom/tsconfig.build.json' }],
    });
    tree.write('packages/app/src/app.test.ts', 'export {};\n');

    // Before sync: check reports drift across lib, solution, and root configs (and zero cycles!)
    const beforeIssues = checkTypecheckTestPolicyTree(tree);
    expect(beforeIssues.some((issue) => issue.path === 'packages/app/tsconfig.lib.json')).toBe(true);
    expect(beforeIssues.some((issue) => issue.path === 'packages/core/tsconfig.json')).toBe(true);
    expect(beforeIssues.some((issue) => issue.path === 'packages/app/tsconfig.json')).toBe(true);
    expect(beforeIssues.some((issue) => issue.path === 'tsconfig.json')).toBe(true);
    expect(beforeIssues.some((issue) => issue.message.includes('circular'))).toBe(false);

    // Apply sync
    expect(applyPolicyTree(tree)).toBe(true);

    // app/tsconfig.lib.json: custom ref preserved, devDep removed, prod/peer/opt added, non-composite skipped
    expect(readJson<Record<string, unknown>>(tree, 'packages/app/tsconfig.lib.json').references).toEqual([
      { path: '../custom/tsconfig.build.json' },
      { path: '../core/tsconfig.lib.json' },
      { path: '../peer/tsconfig.lib.json' },
      { path: '../opt/tsconfig.lib.json' },
    ]);

    // app/tsconfig.test.json: includes own lib + prod + devDeps, skips non-composite
    expect(readJson<Record<string, unknown>>(tree, 'packages/app/tsconfig.test.json').references).toEqual([
      { path: './tsconfig.lib.json' },
      { path: '../core/tsconfig.lib.json' },
      { path: '../test-utils/tsconfig.lib.json' },
      { path: '../peer/tsconfig.lib.json' },
      { path: '../opt/tsconfig.lib.json' },
    ]);

    // core/tsconfig.lib.json: no devDep reference (no cycle!)
    expect(readJson<Record<string, unknown>>(tree, 'packages/core/tsconfig.lib.json').references).toBeUndefined();
    // core/tsconfig.test.json: has both own lib and devDep test-utils
    expect(readJson<Record<string, unknown>>(tree, 'packages/core/tsconfig.test.json').references).toEqual([
      { path: './tsconfig.lib.json' },
      { path: '../test-utils/tsconfig.lib.json' },
    ]);
    // test-utils/tsconfig.lib.json: references core
    expect(readJson<Record<string, unknown>>(tree, 'packages/test-utils/tsconfig.lib.json').references).toEqual([
      { path: '../core/tsconfig.lib.json' },
    ]);

    // core/tsconfig.json gained ./tsconfig.lib.json; app/tsconfig.json dropped ./tsconfig.test.json
    expect(readJson<Record<string, unknown>>(tree, 'packages/core/tsconfig.json').references).toEqual([
      { path: './tsconfig.lib.json' },
    ]);
    expect(readJson<Record<string, unknown>>(tree, 'packages/app/tsconfig.json').references).toEqual([
      { path: './tsconfig.lib.json' },
    ]);

    // Root tsconfig.json references every composite workspace package, excluding non-comp
    expect(readJson<Record<string, unknown>>(tree, 'tsconfig.json').references).toEqual([
      { path: './packages/app' },
      { path: './packages/core' },
      { path: './packages/opt' },
      { path: './packages/peer' },
      { path: './packages/test-utils' },
    ]);

    // Clean check and idempotent second run
    expect(checkTypecheckTestPolicyTree(tree)).toEqual([]);
    expect(applyPolicyTree(tree)).toBe(false);
  });

  it('removes stale references when a workspace dependency is removed from package.json', () => {
    const tree = createTreeWithEmptyWorkspace();
    writeJson(tree, 'package.json', { name: '@scope/root', workspaces: ['packages/*'] });
    writeJson(tree, 'tsconfig.base.json', { compilerOptions: { composite: true } });

    for (const name of ['lib-a', 'lib-b', 'app']) {
      addProjectConfiguration(tree, name, { root: `packages/${name}`, targets: {} });
      if (tree.exists(`packages/${name}/project.json`)) tree.delete(`packages/${name}/project.json`);
      writeJson(tree, `packages/${name}/tsconfig.lib.json`, { extends: '../../tsconfig.base.json' });
    }
    writeJson(tree, 'packages/lib-a/package.json', { name: '@scope/lib-a', nx: { name: 'lib-a' } });
    writeJson(tree, 'packages/lib-b/package.json', { name: '@scope/lib-b', nx: { name: 'lib-b' } });
    writeJson(tree, 'packages/app/package.json', {
      name: '@scope/app',
      scripts: { test: 'bun test' },
      dependencies: { '@scope/lib-a': 'workspace:*', '@scope/lib-b': 'workspace:*' },
      nx: { name: 'app' },
    });
    tree.write('packages/app/src/app.test.ts', 'export {};\n');

    expect(applyPolicyTree(tree)).toBe(true);
    expect(readJson<Record<string, unknown>>(tree, 'packages/app/tsconfig.lib.json').references).toEqual([
      { path: '../lib-a/tsconfig.lib.json' },
      { path: '../lib-b/tsconfig.lib.json' },
    ]);
    expect(readJson<Record<string, unknown>>(tree, 'packages/app/tsconfig.test.json').references).toEqual([
      { path: './tsconfig.lib.json' },
      { path: '../lib-a/tsconfig.lib.json' },
      { path: '../lib-b/tsconfig.lib.json' },
    ]);

    // Remove @scope/lib-a from package.json
    writeJson(tree, 'packages/app/package.json', {
      name: '@scope/app',
      scripts: { test: 'bun test' },
      dependencies: { '@scope/lib-b': 'workspace:*' },
      nx: { name: 'app' },
    });

    expect(checkTypecheckTestPolicyTree(tree).some((issue) => issue.path === 'packages/app/tsconfig.lib.json')).toBe(
      true,
    );
    expect(applyPolicyTree(tree)).toBe(true);
    expect(readJson<Record<string, unknown>>(tree, 'packages/app/tsconfig.lib.json').references).toEqual([
      { path: '../lib-b/tsconfig.lib.json' },
    ]);
    expect(readJson<Record<string, unknown>>(tree, 'packages/app/tsconfig.test.json').references).toEqual([
      { path: './tsconfig.lib.json' },
      { path: '../lib-b/tsconfig.lib.json' },
    ]);
    expect(checkTypecheckTestPolicyTree(tree)).toEqual([]);
    expect(applyPolicyTree(tree)).toBe(false);
  });
});

// ---------------------------------------------------------------------------
// Layer 3: Disk-based check/validate parity, JSONC comments, and generator integration
// ---------------------------------------------------------------------------

describe('automatic TS project-reference synchronization (Disk & managed-files generator)', () => {
  it('agrees between checkTypecheckTestPolicy (validate/check) and generateManagedFiles (nx sync / update), preserving JSONC comments and staying idempotent', async () => {
    const root = await makeTempWorkspace();
    await writeJsonFs(join(root, 'package.json'), {
      name: '@scope/root',
      workspaces: ['packages/*', '!packages/ignored', 'targets/*'],
    });
    await writeJsonFs(join(root, 'nx.json'), {});
    await writeJsonFs(join(root, 'tsconfig.base.json'), { compilerOptions: { composite: true } });
    await writeFile(
      join(root, 'tsconfig.json'),
      [
        '{',
        '  // Workspace solution config',
        '  "extends": "./tsconfig.base.json",',
        '  "files": [],',
        '  "references": [',
        '    { "path": "./targets/standalone" },',
        '    { "path": "./packages/deleted-pkg" }',
        '  ]',
        '}',
        '',
      ].join('\n'),
    );

    await writeJsonFs(join(root, 'targets/standalone/package.json'), { name: '@scope/standalone' });
    await writeJsonFs(join(root, 'targets/standalone/tsconfig.json'), {
      extends: '../../tsconfig.base.json',
      include: ['src/**/*'],
    });

    await writeJsonFs(join(root, 'packages/ignored/package.json'), { name: '@scope/ignored' });
    await writeJsonFs(join(root, 'packages/ignored/tsconfig.json'), {
      files: [],
      references: [{ path: './tsconfig.lib.json' }],
    });
    await writeJsonFs(join(root, 'packages/ignored/tsconfig.lib.json'), { extends: '../../tsconfig.base.json' });

    await writeJsonFs(join(root, 'packages/lib/package.json'), { name: '@scope/lib', nx: { name: 'lib' } });
    await writeJsonFs(join(root, 'packages/lib/tsconfig.json'), {
      files: [],
      include: [],
      references: [{ path: './tsconfig.lib.json' }],
    });
    await writeJsonFs(join(root, 'packages/lib/tsconfig.lib.json'), { extends: '../../tsconfig.base.json' });

    await writeJsonFs(join(root, 'packages/app/package.json'), {
      name: '@scope/app',
      dependencies: { '@scope/lib': 'workspace:*' },
      nx: { name: 'app' },
    });
    await writeJsonFs(join(root, 'packages/app/tsconfig.json'), {
      files: [],
      include: [],
      references: [{ path: './tsconfig.lib.json' }],
    });
    await writeFile(
      join(root, 'packages/app/tsconfig.lib.json'),
      [
        '{',
        '  // Keep this comment intact across reference sync',
        '  "extends": "../../tsconfig.base.json",',
        '  "references": [',
        '    // Custom non-lib reference must survive',
        '    { "path": "../custom-lib/tsconfig.build.json" }',
        '  ]',
        '}',
        '',
      ].join('\n'),
    );

    // Check mode reports both app/tsconfig.lib.json and root tsconfig.json drift
    const beforeIssues = checkTypecheckTestPolicy(root);
    expect(beforeIssues.map((issue) => issue.path)).toEqual([
      join(root, 'packages/app/tsconfig.lib.json'),
      join(root, 'tsconfig.json'),
    ]);

    // Run through the full managed-files generator (same path as `nx sync` and `smoo monorepo update`)
    const tree = new FsTree(root, false);
    const results = await generateManagedFiles(tree, {
      lib: { root: 'packages/lib', targets: {} },
      app: { root: 'packages/app', targets: {} },
    });
    assertNoManagedConflicts(results);
    flushChanges(root, tree.listChanges());

    // Comments survived in both files
    const appLibText = await readFile(join(root, 'packages/app/tsconfig.lib.json'), 'utf8');
    expect(appLibText).toContain('// Keep this comment intact across reference sync');
    expect(appLibText).toContain('// Custom non-lib reference must survive');
    expect(parseJson<Record<string, unknown>>(appLibText).references).toEqual([
      { path: '../custom-lib/tsconfig.build.json' },
      { path: '../lib/tsconfig.lib.json' },
    ]);

    const rootText = await readFile(join(root, 'tsconfig.json'), 'utf8');
    expect(rootText).toContain('// Workspace solution config');
    expect(parseJson<Record<string, unknown>>(rootText).references).toEqual([
      { path: './targets/standalone' },
      { path: './packages/app' },
      { path: './packages/lib' },
    ]);

    // Check mode is now 100% green, and a second sync changes nothing
    expect(checkTypecheckTestPolicy(root)).toEqual([]);
    expect(applyPolicyDisk(root)).toBe(false);
    expect(await readFile(join(root, 'packages/app/tsconfig.lib.json'), 'utf8')).toBe(appLibText);
    expect(await readFile(join(root, 'tsconfig.json'), 'utf8')).toBe(rootText);
  });

  it('reports prod-dependency reference cycles in disk check mode', async () => {
    const root = await makeTempWorkspace();
    await writeJsonFs(join(root, 'package.json'), { name: '@scope/root', workspaces: ['packages/*'] });
    await writeJsonFs(join(root, 'tsconfig.base.json'), { compilerOptions: { composite: true } });
    await writeJsonFs(join(root, 'packages/a/package.json'), {
      name: '@scope/a',
      dependencies: { '@scope/b': 'workspace:*' },
    });
    await writeJsonFs(join(root, 'packages/a/tsconfig.lib.json'), {
      extends: '../../tsconfig.base.json',
      references: [{ path: '../b/tsconfig.lib.json' }],
    });
    await writeJsonFs(join(root, 'packages/b/package.json'), {
      name: '@scope/b',
      dependencies: { '@scope/a': 'workspace:*' },
    });
    await writeJsonFs(join(root, 'packages/b/tsconfig.lib.json'), {
      extends: '../../tsconfig.base.json',
      references: [{ path: '../a/tsconfig.lib.json' }],
    });

    const issues = checkTypecheckTestPolicy(root);
    expect(issues).toHaveLength(1);
    expect(issues[0]?.message).toContain('circular TypeScript project reference cycle');
    expect(issues[0]?.message).toContain('packages/a -> packages/b -> packages/a');
  });

  it('leaves non-solution root tsconfig.json untouched', async () => {
    const root = await makeTempWorkspace();
    await writeJsonFs(join(root, 'package.json'), { name: '@scope/root', workspaces: ['packages/*'] });
    await writeJsonFs(join(root, 'tsconfig.base.json'), { compilerOptions: { composite: true } });
    await writeJsonFs(join(root, 'tsconfig.json'), {
      extends: './tsconfig.base.json',
      include: ['scripts/**/*.ts'],
    });
    await writeJsonFs(join(root, 'packages/lib/package.json'), { name: '@scope/lib' });
    await writeJsonFs(join(root, 'packages/lib/tsconfig.json'), {
      files: [],
      references: [{ path: './tsconfig.lib.json' }],
    });
    await writeJsonFs(join(root, 'packages/lib/tsconfig.lib.json'), { extends: '../../tsconfig.base.json' });

    expect(checkTypecheckTestPolicy(root)).toEqual([]);
    expect(applyPolicyDisk(root)).toBe(false);
    expect(await readJsonFs(join(root, 'tsconfig.json'))).toEqual({
      extends: './tsconfig.base.json',
      include: ['scripts/**/*.ts'],
    });
  });

  it('syncs composite tsconfig.build.json workspace dependencies into lib, build, and test tsconfigs', async () => {
    const root = await makeTempWorkspace();
    await writeJsonFs(join(root, 'package.json'), { name: '@scope/root', workspaces: ['packages/*'] });
    await writeJsonFs(join(root, 'tsconfig.base.json'), { compilerOptions: { composite: true } });

    await writeJsonFs(join(root, 'packages/leaf/package.json'), { name: '@scope/leaf' });
    await writeJsonFs(join(root, 'packages/leaf/tsconfig.build.json'), { extends: '../../tsconfig.base.json' });

    await writeJsonFs(join(root, 'packages/mid/package.json'), {
      name: '@scope/mid',
      dependencies: { '@scope/leaf': 'workspace:*' },
    });
    await writeJsonFs(join(root, 'packages/mid/tsconfig.build.json'), { extends: '../../tsconfig.base.json' });

    await writeJsonFs(join(root, 'packages/app/package.json'), {
      name: '@scope/app',
      dependencies: { '@scope/mid': 'workspace:*' },
      devDependencies: { '@scope/leaf': 'workspace:*' },
      scripts: { test: 'bun test' },
    });
    await writeJsonFs(join(root, 'packages/app/tsconfig.json'), {
      files: [],
      references: [{ path: './tsconfig.lib.json' }],
    });
    await writeJsonFs(join(root, 'packages/app/tsconfig.lib.json'), {
      extends: '../../tsconfig.base.json',
      references: [{ path: '../leaf/tsconfig.build.json' }],
    });
    await writeJsonFs(join(root, 'packages/app/tsconfig.test.json'), {
      extends: '../../tsconfig.base.json',
      compilerOptions: {
        composite: false,
        declaration: false,
        declarationMap: false,
        emitDeclarationOnly: false,
        noEmit: true,
        types: ['bun'],
      },
      include: ['src/**/*.test.ts'],
    });
    await mkdir(join(root, 'packages/app/src'), { recursive: true });
    await writeFile(join(root, 'packages/app/src/app.test.ts'), 'export {};\n');

    const beforeIssues = checkTypecheckTestPolicy(root);
    expect(beforeIssues.some((issue) => issue.path === join(root, 'packages/mid/tsconfig.build.json'))).toBe(true);
    expect(beforeIssues.some((issue) => issue.path === join(root, 'packages/app/tsconfig.lib.json'))).toBe(true);
    expect(beforeIssues.some((issue) => issue.path === join(root, 'packages/app/tsconfig.test.json'))).toBe(true);

    const tree = new FsTree(root, false);
    const results = await generateManagedFiles(tree, {
      leaf: { root: 'packages/leaf', targets: {} },
      mid: { root: 'packages/mid', targets: {} },
      app: { root: 'packages/app', targets: { test: { options: { command: 'bun test' } } } },
    });
    assertNoManagedConflicts(results);
    flushChanges(root, tree.listChanges());

    expect((await readJsonFs(join(root, 'packages/mid/tsconfig.build.json'))).references).toEqual([
      { path: '../leaf/tsconfig.build.json' },
    ]);
    // Stale devDep build ref removed, direct prod build ref added
    expect((await readJsonFs(join(root, 'packages/app/tsconfig.lib.json'))).references).toEqual([
      { path: '../mid/tsconfig.build.json' },
    ]);
    expect((await readJsonFs(join(root, 'packages/app/tsconfig.test.json'))).references).toEqual([
      { path: './tsconfig.lib.json' },
      { path: '../mid/tsconfig.build.json' },
      { path: '../leaf/tsconfig.build.json' },
    ]);

    expect(checkTypecheckTestPolicy(root)).toEqual([]);
  });
});
