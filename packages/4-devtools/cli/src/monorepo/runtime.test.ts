import { describe, expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { PackageJson } from '../lib/json.js';
import { runtimeTypesRangeForPublishedVersions, runtimeVersionsFromPath, validateRuntimePins } from './runtime.js';

describe('runtimeVersionsFromPath', () => {
  test("reads the shell's runtimes, never the checkout's devenv profile link", async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-runtime-'));
    try {
      // The link any activation of the checkout re-points; here it names another evaluation's runtimes.
      const linked = join(root, 'tooling/direnv/.devenv/profile/bin');
      await mkdir(linked, { recursive: true });
      for (const name of ['bun', 'node']) {
        await writeFile(join(linked, name), "#!/bin/sh\nprintf '9.9.9\\n'\n", { mode: 0o755 });
      }
      const node = spawnSync('node', ['--version'], { encoding: 'utf8' });
      expect(node.status).toBe(0);
      expect(await runtimeVersionsFromPath(root)).toEqual({
        node: node.stdout.trim().replace(/^v/, ''),
        bun: Bun.version,
      });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

describe('runtimeTypesRangeForPublishedVersions', () => {
  test('anchors a caret range at the newest published version in the installed Node major', () => {
    expect(
      runtimeTypesRangeForPublishedVersions('@types/node', '24.12.0', 'major', ['24.0.0', '24.12.4', '25.9.1']),
    ).toBe('^24.12.4');
  });

  test('rejects fallback types from a different Node major', () => {
    expect(() =>
      runtimeTypesRangeForPublishedVersions('@types/node', '26.0.0', 'major', ['24.12.4', '25.9.0', '25.9.1']),
    ).toThrow('runtime major 26');
  });

  test('uses the installed Bun version when @types/bun has published it', () => {
    expect(runtimeTypesRangeForPublishedVersions('@types/bun', '1.3.14', 'exact', ['1.3.13', '1.3.14'])).toBe('1.3.14');
  });

  test('falls back to latest published @types/bun when the Bun version is unpublished', () => {
    expect(runtimeTypesRangeForPublishedVersions('@types/bun', '1.3.15', 'exact', ['1.3.13', '1.3.14'])).toBe('1.3.14');
  });

  test('ignores non-stable version strings when choosing the same-major anchor', () => {
    expect(
      runtimeTypesRangeForPublishedVersions('@types/node', '26.0.0', 'major', ['25.9.1', '26.0.2', '26.1.0-beta.1']),
    ).toBe('^26.0.2');
  });
});

describe('validateRuntimePins', () => {
  const runtime = { node: '24.16.0', bun: '1.4.2' };
  const aligned = () => ({
    engines: { node: '>=24.0.0' },
    packageManager: 'bun@1.4.2',
    devDependencies: { '@types/node': '^24.13.0' },
  });

  test('accepts caret ranges anchored at any patch or minor in the PATH Node major', () => {
    for (const version of ['^24.0.3', '^24.13.0']) {
      const pkg = aligned();
      pkg.devDependencies['@types/node'] = version;
      expect(validateRuntimePins(pkg, runtime)).toBe(0);
    }
  });

  test('fails when @types/node tracks a different major than the PATH node', () => {
    const pkg = aligned();
    pkg.devDependencies['@types/node'] = '^26.1.1';
    expect(validateRuntimePins(pkg, runtime)).toBe(1);
  });

  test('rejects exact and tilde @types/node pins even when the major matches', () => {
    for (const version of ['24.13.0', '~24.13.0']) {
      const pkg = aligned();
      pkg.devDependencies['@types/node'] = version;
      expect(validateRuntimePins(pkg, runtime)).toBe(1);
    }
  });

  test('fails engines.node and packageManager drift against the PATH runtimes', () => {
    const pkg = aligned();
    pkg.engines.node = '>=22.0.0';
    pkg.packageManager = 'bun@1.2.0';
    expect(validateRuntimePins(pkg, runtime)).toBe(2);
  });

  test('judges a catalog: @types/node by the catalog entry Bun installs', () => {
    const pkg: PackageJson = {
      ...aligned(),
      workspaces: { packages: ['packages/*'], catalog: { '@types/node': '^24.13.0' } },
      devDependencies: { '@types/node': 'catalog:' },
    };
    expect(validateRuntimePins(pkg, runtime)).toBe(0);
    pkg.workspaces = { packages: ['packages/*'], catalog: { '@types/node': '^26.1.1' } };
    expect(validateRuntimePins(pkg, runtime)).toBe(1);
  });

  test('fails a missing @types/node pin', () => {
    const pkg: PackageJson = aligned();
    pkg.devDependencies = {};
    expect(validateRuntimePins(pkg, runtime)).toBe(1);
  });

  test('refuses a PATH bun below the pack-resolution floor even when pins align', () => {
    for (const bun of ['1.4.0', '1.3.14']) {
      const pkg = aligned();
      pkg.packageManager = `bun@${bun}`;
      expect(validateRuntimePins(pkg, { node: '24.16.0', bun })).toBe(1);
    }
  });

  test('accepts a PATH bun at or above the pack-resolution floor', () => {
    for (const bun of ['1.4.2', '1.5.0']) {
      const pkg = aligned();
      pkg.packageManager = `bun@${bun}`;
      expect(validateRuntimePins(pkg, { node: '24.16.0', bun })).toBe(0);
    }
  });

  test('strips valid SemVer build metadata in validateRuntimePins and runtimeTypesRangeForPublishedVersions', () => {
    const pkg = aligned();
    pkg.packageManager = 'bun@1.4.6';
    expect(validateRuntimePins(pkg, { node: '24.16.0', bun: '1.4.6+d82a8a7b9.f6d3508a2894' })).toBe(0);
    expect(validateRuntimePins(pkg, { node: '24.16.0', bun: '1.4.2+abc.def' })).toBe(1);
    expect(validateRuntimePins(pkg, { node: '24.16.0', bun: '1.4.0+abc.def' })).toBe(2);
    expect(validateRuntimePins(pkg, { node: '24.16.0', bun: '1.4.6+' })).toBe(1);
    expect(validateRuntimePins(pkg, { node: '24.16.0', bun: '1.4.6+a..b' })).toBe(1);
    expect(
      runtimeTypesRangeForPublishedVersions('@types/bun', '1.4.6+d82a8a7b9.f6d3508a2894', 'exact', ['1.4.5', '1.4.6']),
    ).toBe('1.4.6');
  });
});
