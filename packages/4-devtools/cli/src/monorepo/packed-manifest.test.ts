import { describe, expect, it } from 'bun:test';
import { mkdir, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { listPublishablePackages, readPackageJson, workspaceDependencyFields } from '../lib/workspace.js';
import { git } from '../release/__tests__/helpers/fixture-repo.js';
import { withPackWorkspace } from '../release/__tests__/helpers/pack-workspace.js';
import { bunBinary, withPrivateNpmFixture } from '../release/__tests__/helpers/private-registry.js';
import {
  readPackedPackageJson,
  validatePackedDependencyFreshness,
  validatePackedDeveloperLinkDependencies,
  validatePackedWorkspaceDependencies,
} from './packed-manifest.js';

const HELPER = '@priv.test/internal';

function untaggedRefusal(field: string): string {
  return `packages/beta: packed ${field}.${HELPER} pins 0.0.0, which no release tagged (internal@0.0.0); release internal in the same run.`;
}

describe('packed runtime dependency freshness', () => {
  // One pack covers every dependency field: each validator walks all of them in a single call.
  it('converts a private helper in each dependency field and refuses only untagged runtime pins', async () => {
    await withPackWorkspace(async (root) => {
      const manifestPath = join(root, 'packages/beta/package.json');
      const manifest = readPackageJson(manifestPath);
      if (!manifest) throw new Error('fixture beta manifest is missing');
      for (const field of workspaceDependencyFields) {
        manifest.json[field] = { [HELPER]: 'workspace:*' };
      }
      await writeFile(manifestPath, `${JSON.stringify(manifest.json, null, 2)}\n`);
      const source = listPublishablePackages(root).find((pkg) => pkg.projectName === 'beta');
      if (!source) throw new Error('fixture beta publisher is missing');
      const tarball = join(root, 'beta.tgz');
      const packed = await Bun.$`${bunBinary()} pm pack --filename ${tarball} --ignore-scripts --quiet`
        .cwd(join(root, source.path))
        .quiet()
        .nothrow();
      expect(packed.exitCode, packed.stderr.toString()).toBe(0);
      const packedManifest = await readPackedPackageJson(root, tarball, source.name);

      // devDependencies: converted to the workspace version and never demanded a publication.
      expect(source.json.devDependencies?.[HELPER]).toBe('workspace:*');
      expect(packedManifest.devDependencies?.[HELPER]).toBe('0.0.0');
      expect(validatePackedWorkspaceDependencies(root, source, packedManifest, { mode: 'install' })).toEqual([]);
      // Runtime fields: the untagged pin is refused in each of them, and nothing else is refused.
      expect(await validatePackedDependencyFreshness(root, source, packedManifest)).toEqual([
        untaggedRefusal('dependencies'),
        untaggedRefusal('optionalDependencies'),
        untaggedRefusal('peerDependencies'),
      ]);
    });
  });

  it('refuses a tagged pin the registry does not hold, unless the run repairs pending releases first', async () => {
    await withPrivateNpmFixture(async (fixture) => {
      await withPackWorkspace(
        async (root) => {
          // Registry reads land on the loopback public stand-in, which holds nothing.
          await writeFile(join(root, '.npmrc'), `registry=${fixture.publicRegistry.registry}\n`);
          await git(root, ['add', '.npmrc']);
          await git(root, ['commit', '-qm', 'read the loopback registry']);
          // lib@1.0.0 is tagged at HEAD, so app's pin on it is fresh: what a publish that failed after tagging leaves.
          await git(root, ['tag', 'lib@1.0.0']);
          const source = listPublishablePackages(root).find((pkg) => pkg.projectName === 'app');
          if (!source) throw new Error('fixture app publisher is missing');
          const tarball = join(root, 'app.tgz');
          const packed = await Bun.$`${bunBinary()} pm pack --filename ${tarball} --ignore-scripts --quiet`
            .cwd(join(root, source.path))
            .quiet()
            .nothrow();
          expect(packed.exitCode, packed.stderr.toString()).toBe(0);
          const packedManifest = await readPackedPackageJson(root, tarball, source.name);
          expect(await validatePackedDependencyFreshness(root, source, packedManifest)).toEqual([
            'packages/app: packed dependencies.@pub.test/lib pins 1.0.0, which the registry does not hold; publish lib@1.0.0 first (release repair-pending) or release lib in the same run.',
          ]);
          expect(await validatePackedDependencyFreshness(root, source, packedManifest, [], true)).toEqual([]);
        },
        {
          packages: [
            { name: '@pub.test/lib', projectName: 'lib', path: 'packages/lib', version: '1.0.0', tags: ['npm:public'] },
            {
              name: '@pub.test/app',
              projectName: 'app',
              path: 'packages/app',
              version: '2.0.0',
              tags: ['npm:public'],
              dependencies: { '@pub.test/lib': 'workspace:*' },
            },
          ],
        },
      );
    });
  });

  it('refuses to publish a runtime pin on a dependency that has no stable release', async () => {
    await withPackWorkspace(
      async (root) => {
        const source = listPublishablePackages(root).find((pkg) => pkg.projectName === 'app');
        if (!source) throw new Error('fixture app publisher is missing');
        const tarball = join(root, 'app.tgz');
        const packed = await Bun.$`${bunBinary()} pm pack --filename ${tarball} --ignore-scripts --quiet`
          .cwd(join(root, source.path))
          .quiet()
          .nothrow();
        expect(packed.exitCode, packed.stderr.toString()).toBe(0);
        const packedManifest = await readPackedPackageJson(root, tarball, source.name);
        expect(packedManifest.dependencies?.['@pub.test/lib']).toBe('0.0.1-next.0');
        expect(validatePackedWorkspaceDependencies(root, source, packedManifest, { mode: 'install' })).toEqual([]);
        expect(validatePackedWorkspaceDependencies(root, source, packedManifest, { mode: 'publish' })).toEqual([
          'packages/app: packed dependencies.@pub.test/lib would ship 0.0.1-next.0, a workspace-internal -next version no registry holds: lib has no stable release. Release lib in the same run (name it in --projects).',
        ]);
      },
      {
        packages: [
          {
            name: '@pub.test/lib',
            projectName: 'lib',
            path: 'packages/lib',
            version: '0.0.1-next.0',
            tags: ['npm:public'],
          },
          {
            name: '@pub.test/app',
            projectName: 'app',
            path: 'packages/app',
            version: '2.0.0',
            tags: ['npm:public'],
            dependencies: { '@pub.test/lib': 'workspace:*' },
          },
        ],
      },
    );
  });

  it('refuses publishable packages whose smoo.developerLinks runtime dependencies are bootstrap stubs, unpublished on npm, or stale against the linked provider', async () => {
    await withPrivateNpmFixture(async (fixture) => {
      await withPackWorkspace(
        async (root) => {
          await writeFile(join(root, '.npmrc'), `registry=${fixture.publicRegistry.registry}\n`);
          const providerRoot = join(dirname(root), 'provider');
          const providerPkgDir = join(providerRoot, 'packages/sched');
          await mkdir(join(providerPkgDir, 'src'), { recursive: true });
          await git(providerRoot, ['init', '--initial-branch=main']);
          await git(providerRoot, ['config', 'user.name', 'Test']);
          await git(providerRoot, ['config', 'user.email', 'test@example.com']);
          await git(providerRoot, ['config', 'commit.gpgsign', 'false']);
          await writeFile(
            join(providerPkgDir, 'package.json'),
            `${JSON.stringify({ name: '@ext.test/sched', version: '0.1.0', files: ['src'], nx: { name: 'sched' } }, null, 2)}\n`,
          );
          await writeFile(join(providerPkgDir, 'src/index.ts'), 'export const v = 1;\n');
          await git(providerRoot, ['add', '.']);
          await git(providerRoot, ['commit', '-qm', 'feat(sched): v0.1.0']);
          await git(providerRoot, ['tag', 'sched@0.1.0']);

          const rootPkgPath = join(root, 'package.json');
          const rootPkg = readPackageJson(rootPkgPath);
          if (!rootPkg) throw new Error('missing root manifest');
          rootPkg.json.smoo = {
            developerLinks: {
              '@ext.test/sched': '../provider/packages/sched',
            },
          };
          await writeFile(rootPkgPath, `${JSON.stringify(rootPkg.json, null, 2)}\n`);

          const source = listPublishablePackages(root).find((pkg) => pkg.projectName === 'app');
          if (!source) throw new Error('fixture app publisher is missing');

          // 1. Bootstrap stub version 0.0.0-bootstrap.0 is refused
          const bootstrapPacked = {
            name: '@pub.test/app',
            version: '1.0.0',
            dependencies: { '@ext.test/sched': '0.0.0-bootstrap.0' },
          };
          expect(validatePackedWorkspaceDependencies(root, source, bootstrapPacked, { mode: 'install' })[0]).toContain(
            'placeholder or workspace-internal version',
          );
          expect((await validatePackedDeveloperLinkDependencies(root, source, bootstrapPacked))[0]).toContain(
            'not a real npm release',
          );

          // 2. Real semver 0.1.0 not yet published on the npm registry is refused
          const releasedPacked = {
            name: '@pub.test/app',
            version: '1.0.0',
            dependencies: { '@ext.test/sched': '0.1.0' },
          };
          expect(await validatePackedDeveloperLinkDependencies(root, source, releasedPacked)).toEqual([
            'packages/app: packed dependencies.@ext.test/sched (declared in smoo.developerLinks) pins 0.1.0, but @ext.test/sched@0.1.0 is not published on the npm registry; publish @ext.test/sched first.',
          ]);

          // 3. Once published on npm at 0.1.0 and matching tag sched@0.1.0, validation passes
          await fixture.publicRegistry.publishPackage({ name: '@ext.test/sched', version: '0.1.0' });
          expect(await validatePackedDeveloperLinkDependencies(root, source, releasedPacked)).toEqual([]);

          // 4. Unreleased source change in linked provider since sched@0.1.0 refuses publish
          await writeFile(join(providerPkgDir, 'src/index.ts'), 'export const v = 2;\n');
          await git(providerRoot, ['add', '.']);
          await git(providerRoot, ['commit', '-qm', 'feat(sched): unreleased change']);
          expect((await validatePackedDeveloperLinkDependencies(root, source, releasedPacked))[0]).toContain(
            'has unreleased changes since sched@0.1.0',
          );
        },
        {
          packages: [
            {
              name: '@pub.test/app',
              projectName: 'app',
              path: 'packages/app',
              version: '1.0.0',
              tags: ['npm:public'],
            },
          ],
        },
      );
    });
  });
});
