import { describe, expect, it } from 'bun:test';
import { mkdir, mkdtemp, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { NxJsonConfiguration, ProjectGraph } from 'nx/src/devkit-exports.js';
import {
  declaredDeveloperLinks,
  judgeLinkStates,
  LINKED_CLOSURE_INPUT,
  linkedClosureInputs,
  linkedPackageFilesDigest,
  linkedPackageInputs,
  linkedPackageScopeFaults,
  type LinkedPackageSpec,
  linkedPackagesReached,
  lockEntryInput,
  publishedPackageFiles,
  UndeclaredLinkError,
  UnkeyedLockEntryError,
} from './linked-package-policy.js';

describe('linked-package-policy', () => {
  const pkgSpec: LinkedPackageSpec = {
    name: '@scope/lib',
    input: 'linkedLibSources',
    namedIn: ['default', 'production'],
  };

  it('judges pinned vs declared states and refuses undeclared symlinks and unkeyable lock entries', () => {
    expect(declaredDeveloperLinks({ smoo: { developerLinks: { '@scope/lib': '../lib' } } })).toEqual(
      new Set(['@scope/lib']),
    );

    const pinned = judgeLinkStates({
      manifest: '/repo/package.json',
      declared: new Set(),
      bindings: new Map([
        ['@scope/lib', new Map([['.', { kind: 'store', install: 'node_modules/.bun/lib', version: '1.0.0' }]])],
      ]),
      lockfile: '/repo/bun.lock',
      lockKeys: new Set(['@scope/lib']),
      lockEntryPackages: new Set(['@scope/lib']),
    });
    expect(pinned.kind).toBe('keyed');
    if (pinned.kind === 'keyed') {
      expect(linkedPackageInputs([pkgSpec], pinned.states)).toEqual({
        linkedLibSources: [lockEntryInput('@scope/lib')],
      });
      expect(linkedClosureInputs([pkgSpec], pinned.states)).toEqual({
        [LINKED_CLOSURE_INPUT]: [{ externalDependencies: ['npm:@scope/lib@1.0.0'] }],
      });
    }

    const undeclared = judgeLinkStates({
      manifest: '/repo/package.json',
      declared: new Set(),
      bindings: new Map([['@scope/lib', new Map([['.', { kind: 'link', target: '/other/lib' }]])]]),
      lockfile: '/repo/bun.lock',
      lockKeys: new Set(['@scope/lib']),
      lockEntryPackages: new Set(['@scope/lib']),
    });
    expect(undeclared.kind).toBe('refused');
    if (undeclared.kind === 'refused') expect(undeclared.error).toBeInstanceOf(UndeclaredLinkError);

    const missingLock = judgeLinkStates({
      manifest: '/repo/package.json',
      declared: new Set(),
      bindings: new Map([
        ['@scope/lib', new Map([['.', { kind: 'store', install: 'node_modules/.bun/lib', version: '1.0.0' }]])],
      ]),
      lockfile: '/repo/bun.lock',
      lockKeys: new Set(),
      lockEntryPackages: new Set(['@scope/lib']),
    });
    expect(missingLock.kind).toBe('refused');
    if (missingLock.kind === 'refused') expect(missingLock.error).toBeInstanceOf(UnkeyedLockEntryError);
  });

  it('computes transitive manifest reachability and flags missing carrying inputs or undeclared importers', () => {
    const manifests = new Map([
      ['packages/a/package.json', { name: 'a', dependencies: new Set(['b']) }],
      ['packages/b/package.json', { name: 'b', dependencies: new Set(['@scope/lib']) }],
      ['packages/c/package.json', { name: 'c', dependencies: new Set<string>() }],
    ]);
    const reached = linkedPackagesReached(manifests, new Set(['@scope/lib']));
    expect(reached.get('packages/a/package.json')).toEqual(new Set(['@scope/lib']));
    expect(reached.get('packages/c/package.json')).toEqual(new Set());

    const states = new Map([['@scope/lib', { kind: 'declared' as const }]]);
    const graph: ProjectGraph = {
      nodes: {
        a: {
          name: 'a',
          type: 'lib',
          data: {
            root: 'packages/a',
            namedInputs: {
              ...linkedPackageInputs([pkgSpec], states),
              ...linkedClosureInputs([pkgSpec], states),
              production: ['{projectRoot}/src/**/*'],
            },
          },
        },
        c: { name: 'c', type: 'lib', data: { root: 'packages/c', namedInputs: {} } },
      },
      dependencies: {
        a: [{ source: 'a', target: 'npm:@scope/lib@1.0.0', type: 'static' }],
        c: [],
      },
    };
    const nx: NxJsonConfiguration = {
      namedInputs: {
        default: ['{projectRoot}/**/*', 'linkedLibSources'],
        production: ['{projectRoot}/src/**/*', 'linkedLibSources'],
      },
    };
    const faults = linkedPackageScopeFaults(
      [pkgSpec],
      states,
      graph,
      nx,
      new Map([['@scope/lib', ['packages/c/src/index.ts']]]),
      new Map([
        ['a', { name: 'a', dependencies: new Set(['@scope/lib']) }],
        ['c', { name: 'c', dependencies: new Set() }],
      ]),
    );
    expect(faults.some((f) => f.includes('`production` input does not name `linkedLibSources`'))).toBe(true);
    expect(faults.some((f) => f.includes('packages/c/src/index.ts imports @scope/lib'))).toBe(true);
  });

  it('hashes published files of a linked package across workspace scopes', async () => {
    const root = await mkdtemp(join(tmpdir(), 'linked-pkg-files-'));
    try {
      const workspace = join(root, 'ws');
      const external = join(root, 'external-lib');
      await mkdir(join(external, 'dist'), { recursive: true });
      await writeFile(
        join(external, 'package.json'),
        JSON.stringify({ name: '@scope/lib', files: ['dist', '!dist/*.map'] }),
      );
      await writeFile(join(external, 'dist/index.js'), 'export const v = 1;\n');
      await writeFile(join(external, 'dist/index.js.map'), '{}');
      await writeFile(join(external, 'README.md'), 'not published');
      expect(publishedPackageFiles(external)).toEqual(['dist/index.js', 'package.json']);

      await mkdir(join(workspace, 'node_modules/@scope'), { recursive: true });
      await writeFile(join(workspace, 'package.json'), JSON.stringify({ name: 'ws', workspaces: [] }));
      await symlink(external, join(workspace, 'node_modules/@scope/lib'), 'dir');

      const before = linkedPackageFilesDigest(workspace, ['@scope/lib']);
      await writeFile(join(external, 'README.md'), 'still ignored');
      expect(linkedPackageFilesDigest(workspace, ['@scope/lib'])).toBe(before);
      await writeFile(join(external, 'dist/index.js'), 'export const v = 2;\n');
      expect(linkedPackageFilesDigest(workspace, ['@scope/lib'])).not.toBe(before);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});
