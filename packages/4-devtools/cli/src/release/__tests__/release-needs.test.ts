import { expect, it } from 'bun:test';
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { releaseNeeds } from '../release-needs.js';
import { withFixtureRepo } from './helpers/fixture-repo.js';

it('names what a published manifest asks for: all four fields, and what a bundled leaf brings in', async () => {
  await withFixtureRepo(async (root) => {
    await writeManifest(root, '.', { name: 'root', private: true, workspaces: ['packages/*'] });
    await writeManifest(root, 'packages/cli', {
      name: '@scope/cli',
      dependencies: { '@scope/api': 'workspace:*', '@scope/leaf': 'workspace:*' },
      devDependencies: { '@scope/astro': 'workspace:*' },
      peerDependencies: { '@scope/ui': 'workspace:*' },
      optionalDependencies: { '@scope/native': 'workspace:*' },
    });
    await writeManifest(root, 'packages/leaf', {
      name: '@scope/leaf',
      private: true,
      dependencies: { '@scope/hoisted': 'workspace:*' },
      nx: { tags: ['dist:internal'] },
    });
    await writeManifest(root, 'packages/hoisted', { name: '@scope/hoisted' });

    const needs = releaseNeeds(root, [{ name: '@scope/cli' }, { name: '@scope/hoisted' }]);

    expect([...(needs.get('@scope/cli') ?? [])].sort()).toEqual([
      '@scope/api',
      '@scope/astro',
      '@scope/hoisted',
      '@scope/leaf',
      '@scope/native',
      '@scope/ui',
    ]);
    expect(needs.get('@scope/hoisted')).toEqual([]);
  });
});

async function writeManifest(root: string, path: string, manifest: object): Promise<void> {
  await mkdir(join(root, path), { recursive: true });
  await writeFile(join(root, path, 'package.json'), JSON.stringify({ version: '1.0.0', ...manifest }));
}
