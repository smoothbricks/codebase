import { afterEach, beforeEach, describe, expect, it } from 'bun:test';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  ciPushBranches,
  dependencyVersion,
  type PackageJson,
  readSmooGithub,
  setDependencyVersion,
  workspacePackagePatterns,
  writeJsonObject,
} from './json.js';

describe('workspacePackagePatterns', () => {
  it('reads the array and the object form alike, and nothing else', () => {
    expect(workspacePackagePatterns(['packages/*', 'tooling'])).toEqual(['packages/*', 'tooling']);
    expect(workspacePackagePatterns({ packages: ['packages/*'], catalog: { zod: '^4.0.0' } })).toEqual(['packages/*']);
    expect(workspacePackagePatterns({ catalog: { zod: '^4.0.0' } })).toBeUndefined();
    expect(workspacePackagePatterns(undefined)).toBeUndefined();
  });
});

describe('dependencyVersion through root catalogs', () => {
  const members = { zod: 'catalog:', react: 'catalog:ui', vitest: '^4.1.0' };

  it('resolves a catalog: value where Bun reads it, and a literal as itself', () => {
    const root: PackageJson = {
      workspaces: { packages: ['packages/*'], catalog: { zod: '^4.0.0' }, catalogs: { ui: { react: '19.2.8' } } },
    };
    expect(dependencyVersion(root, 'dependencies', members, 'zod')).toEqual({
      version: '^4.0.0',
      path: 'workspaces.catalog.zod',
    });
    expect(dependencyVersion(root, 'dependencies', members, 'react')).toEqual({
      version: '19.2.8',
      path: 'workspaces.catalogs.ui.react',
    });
    expect(dependencyVersion(root, 'dependencies', { zod: 'catalog:default' }, 'zod')?.version).toBe('^4.0.0');
    expect(dependencyVersion(root, 'dependencies', members, 'vitest')).toEqual({
      version: '^4.1.0',
      path: 'dependencies.vitest',
    });
    expect(dependencyVersion(root, 'dependencies', members, 'absent')).toBeUndefined();
  });

  it('reads the top-level catalogs only while workspaces holds none, as bun install 1.4.3 and 1.4.4 do', () => {
    const topLevel: PackageJson = { workspaces: { packages: ['packages/*'] }, catalog: { zod: '^3.0.0' } };
    expect(dependencyVersion(topLevel, 'dependencies', members, 'zod')).toEqual({
      version: '^3.0.0',
      path: 'catalog.zod',
    });
    const shadowed: PackageJson = {
      workspaces: { packages: ['packages/*'], catalog: { other: '1.0.0' } },
      catalog: { zod: '^3.0.0' },
    };
    expect(dependencyVersion(shadowed, 'dependencies', members, 'zod')).toEqual({
      version: undefined,
      path: 'workspaces.catalog.zod',
    });
  });

  it('writes a repaired version into the catalog entry and keeps the reference', () => {
    const root: PackageJson = { workspaces: { packages: ['packages/*'], catalog: { zod: '^3.0.0' } } };
    const dependencies = { zod: 'catalog:', react: 'catalog:ui', vitest: '^4.0.0' };
    expect(setDependencyVersion(root, dependencies, 'zod', '^4.0.0')).toBe(true);
    expect(setDependencyVersion(root, dependencies, 'zod', '^4.0.0')).toBe(false);
    expect(setDependencyVersion(root, dependencies, 'react', '19.2.8')).toBe(true);
    expect(setDependencyVersion(root, dependencies, 'vitest', '^4.1.0')).toBe(true);
    expect(dependencies).toEqual({ zod: 'catalog:', react: 'catalog:ui', vitest: '^4.1.0' });
    expect(root.workspaces).toEqual({
      packages: ['packages/*'],
      catalog: { zod: '^4.0.0' },
      catalogs: { ui: { react: '19.2.8' } },
    });
  });

  it('keeps dependency keys alphabetically sorted when inserting a new entry', () => {
    const root: PackageJson = {};
    const dependencies: Record<string, string> = {
      '@types/node': 'catalog:',
      verdaccio: '6.8.0',
    };
    expect(setDependencyVersion(root, dependencies, 'oxlint-plugin-react-doctor', '^0.9.23')).toBe(true);
    expect(setDependencyVersion(root, dependencies, 'eslint-plugin-react-you-might-not-need-an-effect', '^1.4.0')).toBe(
      true,
    );
    expect(Object.keys(dependencies)).toEqual([
      '@types/node',
      'eslint-plugin-react-you-might-not-need-an-effect',
      'oxlint-plugin-react-doctor',
      'verdaccio',
    ]);
  });
});

describe('ciPushBranches', () => {
  it('reads the configured branches in order, the first being the staging one', () => {
    expect(ciPushBranches({ pushBranches: ['private', 'release'] })).toEqual(['private', 'release']);
  });

  it('falls back to main when no branch is configured', () => {
    expect(ciPushBranches(undefined)).toEqual(['main']);
    expect(ciPushBranches({})).toEqual(['main']);
  });
});

describe('readSmooGithub', () => {
  let root: string;

  beforeEach(async () => {
    root = await mkdtemp(join(tmpdir(), 'smoo-github-'));
  });

  afterEach(async () => {
    await rm(root, { recursive: true, force: true });
  });

  it('returns nothing when there is no package.json or no smoo.github block', async () => {
    expect(readSmooGithub(root)).toBeUndefined();

    await writeFile(join(root, 'package.json'), JSON.stringify({ name: 'repo', smoo: {} }));
    expect(readSmooGithub(root)).toBeUndefined();
  });

  it('reads the block from a manifest that would not pass as a package (no version)', async () => {
    await writeFile(
      join(root, 'package.json'),
      JSON.stringify({
        name: 'repo',
        smoo: { github: { pushBranches: ['private'], environments: { staging: 'st' } } },
      }),
    );

    expect(readSmooGithub(root)).toEqual({ pushBranches: ['private'], environments: { staging: 'st' } });
  });

  it('names the offending path instead of silently dropping the whole block', async () => {
    await writeFile(
      join(root, 'package.json'),
      JSON.stringify({ name: 'repo', version: '1.0.0', smoo: { github: { deploySecrets: { API_TOKEN: 1 } } } }),
    );

    expect(() => readSmooGithub(root)).toThrow(
      /^package\.json is invalid: smoo\.github\.deploySecrets\.API_TOKEN: expected /,
    );
  });

  it('names a wrong value outside the block too, since the manifest is validated as a whole', async () => {
    await writeFile(join(root, 'package.json'), JSON.stringify({ name: 5, smoo: { github: {} } }));

    expect(() => readSmooGithub(root)).toThrow(/^package\.json is invalid: name: expected \(string \| undefined\)/);
  });

  it('names the file when it is not JSON at all', async () => {
    await writeFile(join(root, 'package.json'), '{');

    expect(() => readSmooGithub(root)).toThrow(`${join(root, 'package.json')} is not valid JSON: `);
  });
});

describe('readSmooGithub value validation', () => {
  let root: string;

  const write = async (manifest: object): Promise<void> => {
    await writeFile(join(root, 'package.json'), JSON.stringify(manifest));
  };

  beforeEach(async () => {
    root = await mkdtemp(join(tmpdir(), 'smoo-github-values-'));
  });

  afterEach(async () => {
    await rm(root, { recursive: true, force: true });
  });

  it('names an explicitly empty pushBranches instead of silently falling back to main', async () => {
    await write({ name: 'repo', smoo: { github: { pushBranches: [] } } });
    expect(() => readSmooGithub(root)).toThrow(/smoo\.github\.pushBranches/);
  });

  it('names a blank branch entry, which would render an unusable workflow trigger', async () => {
    await write({ name: 'repo', smoo: { github: { pushBranches: ['', 'main'] } } });
    expect(() => readSmooGithub(root)).toThrow(/smoo\.github\.pushBranches/);
  });

  it('names a secret reference GitHub could never resolve', async () => {
    await write({
      name: 'repo',
      smoo: { github: { deploySecrets: { API_TOKEN: 'GITHUB_TOKEN' } } },
    });
    expect(() => readSmooGithub(root)).toThrow(/smoo\.github\.deploySecrets\.API_TOKEN/);
  });

  it('accepts a secret reference whose name merely embeds GITHUB_', async () => {
    await write({
      name: 'repo',
      smoo: { github: { deploySecrets: { GITHUB_CLIENT_SECRET: 'SMOO_GITHUB_CLIENT_SECRET' } } },
    });
    expect(readSmooGithub(root)).toEqual({
      deploySecrets: { GITHUB_CLIENT_SECRET: 'SMOO_GITHUB_CLIENT_SECRET' },
    });
  });

  it('names a preview URL template that would publish one URL for every pull request', async () => {
    await write({
      name: 'repo',
      smoo: { github: { previewUrls: ['https://app.example.test'] } },
    });
    expect(() => readSmooGithub(root)).toThrow(/smoo\.github\.previewUrls/);
  });

  it('accepts valid push branches, secret maps, and preview templates together', async () => {
    await write({
      name: 'repo',
      smoo: {
        github: {
          pushBranches: ['private', 'release'],
          deploySecrets: { API_TOKEN: 'SMOO_API_TOKEN' },
          e2eSecrets: { CONTROL_TOKEN: 'SMOO_CONTROL_TOKEN' },
          previewUrls: ['https://app.{stage}.example.test'],
        },
      },
    });
    expect(readSmooGithub(root)).toEqual({
      pushBranches: ['private', 'release'],
      deploySecrets: { API_TOKEN: 'SMOO_API_TOKEN' },
      e2eSecrets: { CONTROL_TOKEN: 'SMOO_CONTROL_TOKEN' },
      previewUrls: ['https://app.{stage}.example.test'],
    });
  });
});

describe('writeJsonObject', () => {
  it("writes the bytes the repository's commit hook leaves, under the repository's own tidy configuration", async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-write-json-'));
    try {
      await writeFile(join(root, 'tidy.json'), '{"width":120,"indent":2,"eol":"lf"}\n');

      // JSON.stringify expands every array; tidy keeps this one on a line, so a hook-less commit
      // of the stringified bytes would fail `tidy check`.
      writeJsonObject(join(root, 'nx.json'), { plugins: ['@smoothbricks/nx-plugin'] });

      expect(await readFile(join(root, 'nx.json'), 'utf8')).toBe('{\n  "plugins": ["@smoothbricks/nx-plugin"]\n}\n');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});
