import { describe, expect, it } from 'bun:test';
import { mkdir, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { collectOwnedReleaseTagRecords } from '../core.js';
import { clearPackageJsonAtRefCache, readPackageJsonAtRef } from '../git-package-json.js';
import {
  git,
  gitIsAncestor,
  gitOutput,
  gitReleaseTagsByCreatorDate,
  tag,
  withFixtureRepo,
  writePackage,
} from './helpers/fixture-repo.js';

describe('readPackageJsonAtRef', () => {
  it('resolves a package manifest across a workspace directory relayering by package name', async () => {
    clearPackageJsonAtRefCache();
    await withFixtureRepo(async (root) => {
      await writePackage(root, '@scope/arrow-builder', 'packages/arrow-builder', '0.2.1');
      // Add an unrelated test fixture manifest with the same name under __tests__ to ensure workspace filtering ignores it.
      await mkdir(join(root, 'packages/other/src/__tests__/arrow-builder'), { recursive: true });
      await writeFile(
        join(root, 'packages/other/src/__tests__/arrow-builder/package.json'),
        `${JSON.stringify({ name: '@scope/arrow-builder', version: '9.9.9' }, null, 2)}\n`,
      );
      await git(root, ['add', '.']);
      await git(root, ['commit', '-m', 'release 0.2.1 before relayering']);
      const tagSha = await gitOutput(root, ['rev-parse', 'HEAD']);
      await tag(root, 'arrow-builder@0.2.1', '2026-01-01T00:00:00Z');

      // Relayer packages/* -> packages/*/*
      await rm(join(root, 'packages/arrow-builder'), { recursive: true, force: true });
      await writePackage(root, '@scope/arrow-builder', 'packages/2-storage/arrow-builder', '0.2.1');
      await writeFile(
        join(root, 'package.json'),
        `${JSON.stringify({ name: '@scope/monorepo', private: true, workspaces: ['packages/*/*'] }, null, 2)}\n`,
      );
      await git(root, ['add', '-A']);
      await git(root, ['commit', '-m', 'refactor: relayer into 1..9 folders']);
      const headSha = await gitOutput(root, ['rev-parse', 'HEAD']);

      const resolved = await readPackageJsonAtRef(
        root,
        tagSha,
        'packages/2-storage/arrow-builder',
        '@scope/arrow-builder',
      );
      expect(resolved?.name).toBe('@scope/arrow-builder');
      expect(resolved?.version).toBe('0.2.1');

      const records = await collectOwnedReleaseTagRecords(
        [{ name: '@scope/arrow-builder', projectName: 'arrow-builder', path: 'packages/2-storage/arrow-builder' }],
        headSha,
        {
          listReleaseTagsByCreatorDate: () => gitReleaseTagsByCreatorDate(root),
          isAncestor: (ancestor, descendant) => gitIsAncestor(root, ancestor, descendant),
          packageVersionAtRef: async (packagePath, ref, packageName) =>
            (await readPackageJsonAtRef(root, ref, packagePath, packageName))?.version ?? null,
          durableTagState: async () => ({ npmPublished: true, githubReleaseExists: true }),
        },
      );
      expect(records).toHaveLength(1);
      expect(records[0]?.tag).toBe('arrow-builder@0.2.1');
      expect(records[0]?.pkg.version).toBe('0.2.1');
    });
  });

  it('still rejects a tag whose version mismatches the manifest at its historical path', async () => {
    clearPackageJsonAtRefCache();
    await withFixtureRepo(async (root) => {
      await writePackage(root, '@scope/arrow-builder', 'packages/arrow-builder', '0.2.0');
      await git(root, ['add', '.']);
      await git(root, ['commit', '-m', 'wrong version at tag']);
      await tag(root, 'arrow-builder@0.2.1', '2026-01-01T00:00:00Z');

      await rm(join(root, 'packages/arrow-builder'), { recursive: true, force: true });
      await writePackage(root, '@scope/arrow-builder', 'packages/2-storage/arrow-builder', '0.2.1');
      await git(root, ['add', '-A']);
      await git(root, ['commit', '-m', 'relayer']);
      const headSha = await gitOutput(root, ['rev-parse', 'HEAD']);

      await expect(
        collectOwnedReleaseTagRecords(
          [{ name: '@scope/arrow-builder', projectName: 'arrow-builder', path: 'packages/2-storage/arrow-builder' }],
          headSha,
          {
            listReleaseTagsByCreatorDate: () => gitReleaseTagsByCreatorDate(root),
            isAncestor: (ancestor, descendant) => gitIsAncestor(root, ancestor, descendant),
            packageVersionAtRef: async (packagePath, ref, packageName) =>
              (await readPackageJsonAtRef(root, ref, packagePath, packageName))?.version ?? null,
            durableTagState: async () => ({ npmPublished: true, githubReleaseExists: true }),
          },
        ),
      ).rejects.toThrow(/has version 0\.2\.0\./);
    });
  });
});
