import { describe, expect, it } from 'bun:test';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import typia from 'typia';
import { runResult } from '../lib/run.js';
import { getWorkspacePackages } from '../lib/workspace.js';
import { assertPackedArtifact, packReleaseTarball, resolvePackClosure } from '../release/pack.js';
import { readPackedPackageJson } from './packed-manifest.js';

function createDistInternalWorkspace(): { root: string; cleanup: () => void } {
  const root = mkdtempSync(join(tmpdir(), 'smoo-dist-internal-'));
  writeFileSync(
    join(root, 'package.json'),
    `${JSON.stringify(
      {
        name: 'fixture-root',
        version: '0.0.0',
        private: true,
        repository: { type: 'git', url: 'https://github.com/example/fixture.git' },
        workspaces: ['packages/*/*'],
      },
      null,
      2,
    )}\n`,
  );

  // Private dist:internal leaf package
  const leafDir = join(root, 'packages/1-base/internal-leaf');
  mkdirSync(join(leafDir, 'dist'), { recursive: true });
  writeFileSync(
    join(leafDir, 'package.json'),
    `${JSON.stringify(
      {
        name: '@fixture/internal-leaf',
        version: '0.0.0',
        private: true,
        type: 'module',
        repository: {
          type: 'git',
          url: 'https://github.com/example/fixture.git',
          directory: 'packages/1-base/internal-leaf',
        },
        exports: {
          '.': {
            types: './dist/index.d.ts',
            import: './dist/index.js',
            default: './dist/index.js',
          },
          './helper': {
            types: './dist/helper.d.ts',
            import: './dist/helper.js',
            default: './dist/helper.js',
          },
        },
        dependencies: {
          'external-runtime-dep': '^1.2.3',
        },
        nx: {
          name: 'internal-leaf',
          tags: ['dist:internal'],
        },
      },
      null,
      2,
    )}\n`,
  );
  writeFileSync(join(leafDir, 'dist/index.js'), 'export const leafValue = 42;\n');
  writeFileSync(join(leafDir, 'dist/index.d.ts'), 'export declare const leafValue: number;\n');
  writeFileSync(join(leafDir, 'dist/helper.js'), 'export function doubleLeaf(n) { return n * 2; }\n');
  writeFileSync(join(leafDir, 'dist/helper.d.ts'), 'export declare function doubleLeaf(n: number): number;\n');

  // Public consumer package importing the dist:internal leaf
  const hostDir = join(root, 'packages/2-storage/public-host');
  mkdirSync(join(hostDir, 'dist'), { recursive: true });
  writeFileSync(
    join(hostDir, 'package.json'),
    `${JSON.stringify(
      {
        name: '@fixture/public-host',
        version: '1.0.0',
        type: 'module',
        repository: {
          type: 'git',
          url: 'https://github.com/example/fixture.git',
          directory: 'packages/2-storage/public-host',
        },
        exports: {
          '.': {
            types: './dist/index.d.ts',
            import: './dist/index.js',
            default: './dist/index.js',
          },
        },
        files: ['dist'],
        dependencies: {
          '@fixture/internal-leaf': 'workspace:*',
        },
        nx: {
          name: 'public-host',
          tags: ['npm:public'],
        },
      },
      null,
      2,
    )}\n`,
  );
  writeFileSync(
    join(hostDir, 'dist/index.js'),
    "import { leafValue } from '@fixture/internal-leaf';\nimport { doubleLeaf } from '@fixture/internal-leaf/helper';\nexport const answer = doubleLeaf(leafValue);\n",
  );
  writeFileSync(
    join(hostDir, 'dist/index.d.ts'),
    "import type { leafValue } from '@fixture/internal-leaf';\nexport declare const answer: typeof leafValue;\n",
  );

  return {
    root,
    cleanup: () => rmSync(root, { recursive: true, force: true }),
  };
}

describe('dist:internal pack-time bundling', () => {
  it('bundles dist:internal leaves into dist/, strips them from packed dependencies, passes publint, and restores the tree', async () => {
    const { root, cleanup } = createDistInternalWorkspace();
    const extractDir = mkdtempSync(join(tmpdir(), 'smoo-dist-internal-extract-'));
    try {
      const closure = resolvePackClosure(root, 'public-host');
      // dist:internal leaf is bundled, never included in the npm publish closure.
      expect(closure.map((pkg) => pkg.name)).toEqual(['@fixture/public-host']);

      const hostPkg = getWorkspacePackages(root).find((pkg) => pkg.name === '@fixture/public-host');
      expect(hostPkg).toBeDefined();
      if (!hostPkg) return;

      const hostDistIndex = join(root, hostPkg.path, 'dist/index.js');
      const hostManifestPath = join(root, hostPkg.path, 'package.json');
      const originalIndex = readFileSync(hostDistIndex, 'utf8');
      const originalManifest = readFileSync(hostManifestPath, 'utf8');

      const { tarball, cleanup: cleanupTarball } = await packReleaseTarball(
        root,
        hostPkg,
        {},
        {
          loadProjects: async () => ({}),
          runNx: async () => undefined,
        },
      );
      try {
        // Working tree is restored cleanly after packing.
        expect(readFileSync(hostDistIndex, 'utf8')).toBe(originalIndex);
        expect(readFileSync(hostManifestPath, 'utf8')).toBe(originalManifest);
        expect(existsSync(join(root, hostPkg.path, 'dist/_internal'))).toBe(false);

        // Packed manifest strips dist:internal and hoists the leaf's external runtime dependency.
        const packedManifest = await readPackedPackageJson(root, tarball, hostPkg.name);
        expect(packedManifest.dependencies?.['@fixture/internal-leaf']).toBeUndefined();
        expect(packedManifest.dependencies?.['external-runtime-dep']).toBe('^1.2.3');

        // publint + post-pack artifact verification passes on the tarball.
        await assertPackedArtifact(root, tarball, hostPkg);

        // Extracted tarball executes standalone without node_modules and rewrites `.d.ts` imports to `.js` (nodenext).
        const extracted = await runResult('tar', ['-xzf', tarball, '-C', extractDir], root);
        expect(extracted.exitCode).toBe(0);
        const packedDts = readFileSync(join(extractDir, 'package/dist/index.d.ts'), 'utf8');
        expect(packedDts).toContain('./_internal/fixture__internal-leaf/index.js');
        expect(packedDts).not.toContain('.d.ts');
        const loadedModule: unknown = await import(join(extractDir, 'package/dist/index.js'));
        const loaded = typia.assert<{ readonly answer: number }>(loadedModule);
        expect(loaded.answer).toBe(84);
      } finally {
        await cleanupTarball();
      }
    } finally {
      cleanup();
      rmSync(extractDir, { recursive: true, force: true });
    }
  });
});
