import { afterEach, describe, expect, it } from 'bun:test';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  type DevenvToolReceipt,
  findAmbientScriptcToolchain,
  hostNixSystem,
  resolveDevenvInputFlakeRef,
  runDevenvTool,
} from './executor.js';

const tempDirs: string[] = [];

function makeTempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), 'devenv-tool-test-'));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) rmSync(dir, { recursive: true, force: true });
  }
});

describe('devenv-tool executor', () => {
  it('maps host platforms to Nix system triples', () => {
    expect(hostNixSystem('linux', 'x64')).toBe('x86_64-linux');
    expect(hostNixSystem('linux', 'arm64')).toBe('aarch64-linux');
    expect(hostNixSystem('darwin', 'arm64')).toBe('aarch64-darwin');
    expect(hostNixSystem('darwin', 'x64')).toBe('x86_64-darwin');
    expect(hostNixSystem('win32', 'x64')).toBeNull();
  });

  it('resolves pinned github and path flake refs from devenv.lock', () => {
    const root = makeTempDir();
    const lockDir = join(root, 'tooling', 'direnv');
    mkdirSync(lockDir, { recursive: true });
    const lockPath = join(lockDir, 'devenv.lock');
    writeFileSync(
      lockPath,
      JSON.stringify({
        root: 'root',
        nodes: {
          root: { inputs: { scriptc: 'scriptc', localTool: 'localTool' } },
          scriptc: {
            locked: {
              type: 'github',
              owner: 'smoothbricks',
              repo: 'scriptc',
              rev: '0123456789abcdef',
            },
          },
          localTool: {
            locked: {
              type: 'path',
              path: '../../tools/local',
            },
          },
        },
      }),
    );

    expect(resolveDevenvInputFlakeRef(lockPath, 'scriptc')).toBe('github:smoothbricks/scriptc/0123456789abcdef');
    expect(resolveDevenvInputFlakeRef(lockPath, 'localTool')).toBe(`path:${join(root, 'tools', 'local')}`);
    expect(resolveDevenvInputFlakeRef(lockPath, 'missing')).toBeNull();
  });

  it('skips nix build when ambient scriptc toolchain already provides the requested runtime pack', async () => {
    const root = makeTempDir();
    mkdirSync(join(root, 'tooling', 'direnv'), { recursive: true });
    writeFileSync(
      join(root, 'tooling', 'direnv', 'devenv.lock'),
      JSON.stringify({
        root: 'root',
        nodes: {
          root: { inputs: { scriptc: 'scriptc' } },
          scriptc: { locked: { type: 'github', owner: 'smoothbricks', repo: 'scriptc', rev: 'deadbeef' } },
        },
      }),
    );

    const baseDir = join(root, 'ambient-scriptc');
    mkdirSync(join(baseDir, 'bin'), { recursive: true });
    mkdirSync(join(baseDir, 'lib', 'runtime-darwin-arm64', 'artifacts'), { recursive: true });
    const baseManifest = join(baseDir, 'bin', 'scriptc.json');
    writeFileSync(
      baseManifest,
      JSON.stringify({
        runtime_packs: [{ target: 'darwin-arm64', path: '../lib/runtime-darwin-arm64' }],
      }),
    );

    let nixBuildCalls = 0;
    const result = await runDevenvTool(
      {
        input: 'scriptc',
        attribute: 'runtime-darwin-arm64',
        outputFile: '.cache/devenv-tools/scriptc-runtime-darwin-arm64/receipt.json',
        mode: 'scriptc-runtime',
        scriptcTarget: 'darwin-arm64',
      },
      { root },
      {
        nixBuild: async () => {
          nixBuildCalls += 1;
          return null;
        },
        findAmbientScriptcToolchain: () => baseManifest,
      },
      {},
      'linux',
      'x64',
    );

    expect(result.success).toBe(true);
    expect(nixBuildCalls).toBe(0);
    const receipt: DevenvToolReceipt = JSON.parse(
      readFileSync(join(root, '.cache/devenv-tools/scriptc-runtime-darwin-arm64/receipt.json'), 'utf8'),
    );
    expect(receipt.toolchainManifest).toBe(baseManifest);
  });

  it('realizes missing cross runtime on demand and writes merged scriptc.json overlay', async () => {
    const root = makeTempDir();
    mkdirSync(join(root, 'tooling', 'direnv'), { recursive: true });
    writeFileSync(
      join(root, 'tooling', 'direnv', 'devenv.lock'),
      JSON.stringify({
        root: 'root',
        nodes: {
          root: { inputs: { scriptc: 'scriptc' } },
          scriptc: { locked: { type: 'github', owner: 'smoothbricks', repo: 'scriptc', rev: 'cafebabe' } },
        },
      }),
    );

    const baseDir = join(root, 'ambient-scriptc');
    mkdirSync(join(baseDir, 'bin'), { recursive: true });
    mkdirSync(join(baseDir, 'lib', 'runtime-linux-x64-gnu', 'artifacts'), { recursive: true });
    const baseManifest = join(baseDir, 'bin', 'scriptc.json');
    writeFileSync(
      baseManifest,
      JSON.stringify({
        ts7: '../lib/typescript/lib/tsc',
        runtime_packs: [{ target: 'linux-x64-gnu', path: '../lib/runtime-linux-x64-gnu' }],
      }),
    );

    const fakeStore = join(root, 'fake-nix-store-darwin-arm64');
    mkdirSync(join(fakeStore, 'artifacts'), { recursive: true });
    writeFileSync(join(fakeStore, 'runtime-pack.json'), JSON.stringify({ target: 'darwin-arm64' }));

    const seenInstallables: string[] = [];
    const result = await runDevenvTool(
      {
        input: 'scriptc',
        attribute: 'runtime-darwin-arm64',
        outputFile: '.cache/devenv-tools/scriptc-runtime-darwin-arm64/receipt.json',
        mode: 'scriptc-runtime',
        scriptcTarget: 'darwin-arm64',
      },
      { root },
      {
        nixBuild: async (installable) => {
          seenInstallables.push(installable);
          return fakeStore;
        },
        findAmbientScriptcToolchain: () => baseManifest,
      },
      {},
      'linux',
      'x64',
    );

    expect(result.success).toBe(true);
    expect(seenInstallables).toEqual([
      'github:smoothbricks/scriptc/cafebabe#packages.x86_64-linux.runtime-darwin-arm64',
    ]);
    const receipt: DevenvToolReceipt = JSON.parse(
      readFileSync(join(root, '.cache/devenv-tools/scriptc-runtime-darwin-arm64/receipt.json'), 'utf8'),
    );
    expect(receipt.storePath).toBe(fakeStore);
    expect(receipt.toolchainManifest).toBe('./scriptc.json');
    const resolvedManifest = join(root, '.cache/devenv-tools/scriptc-runtime-darwin-arm64/scriptc.json');
    expect(existsSync(resolvedManifest)).toBe(true);
    const merged: {
      ts7: string;
      runtime_packs: Array<{ target: string; path: string }>;
    } = JSON.parse(readFileSync(resolvedManifest, 'utf8'));
    expect(merged.ts7).toBe(join(baseDir, 'lib', 'typescript', 'lib', 'tsc'));
    expect(merged.runtime_packs.map((p) => p.target)).toEqual(['linux-x64-gnu', 'darwin-arm64']);
    expect(merged.runtime_packs[1]?.path).toBe('./runtime-darwin-arm64');
  });

  it('uses structured runtime-pack.json target.name (e.g. macos-arm64) in merged scriptc.json', async () => {
    const root = makeTempDir();
    mkdirSync(join(root, 'tooling', 'direnv'), { recursive: true });
    writeFileSync(
      join(root, 'tooling', 'direnv', 'devenv.lock'),
      JSON.stringify({
        root: 'root',
        nodes: {
          root: { inputs: { scriptc: 'scriptc' } },
          scriptc: { locked: { type: 'github', owner: 'smoothbricks', repo: 'scriptc', rev: 'cafebabe' } },
        },
      }),
    );

    const baseDir = join(root, 'ambient-scriptc');
    mkdirSync(join(baseDir, 'bin'), { recursive: true });
    mkdirSync(join(baseDir, 'lib', 'runtime-linux-x64-gnu', 'artifacts'), { recursive: true });
    const baseManifest = join(baseDir, 'bin', 'scriptc.json');
    writeFileSync(
      baseManifest,
      JSON.stringify({
        runtime_packs: [{ target: 'linux-x64-gnu', path: '../lib/runtime-linux-x64-gnu' }],
      }),
    );

    const fakeStore = join(root, 'fake-nix-store-darwin-arm64-v1');
    mkdirSync(join(fakeStore, 'artifacts'), { recursive: true });
    writeFileSync(
      join(fakeStore, 'runtime-pack.json'),
      JSON.stringify({
        package: '@scriptc/runtime-darwin-arm64',
        version: '0.5.2',
        target: { name: 'macos-arm64', llvm_triple: 'arm64-apple-macosx14.0.0' },
      }),
    );

    const result = await runDevenvTool(
      {
        input: 'scriptc',
        attribute: 'runtime-darwin-arm64',
        outputFile: '.cache/devenv-tools/scriptc-runtime-darwin-arm64/receipt.json',
        mode: 'scriptc-runtime',
        scriptcTarget: 'darwin-arm64',
      },
      { root },
      {
        nixBuild: async () => fakeStore,
        findAmbientScriptcToolchain: () => baseManifest,
      },
      {},
      'linux',
      'x64',
    );

    expect(result.success).toBe(true);
    const resolvedManifest = join(root, '.cache/devenv-tools/scriptc-runtime-darwin-arm64/scriptc.json');
    const merged: {
      runtime_packs: Array<{ target: string; path: string }>;
    } = JSON.parse(readFileSync(resolvedManifest, 'utf8'));
    expect(merged.runtime_packs.map((p) => p.target)).toEqual(['linux-x64-gnu', 'macos-arm64']);
    expect(merged.runtime_packs[1]?.path).toBe('./runtime-darwin-arm64');
  });

  it('discovers ambient scriptc.json from wrapper scripts on PATH', () => {
    const root = makeTempDir();
    const binDir = join(root, 'bin');
    mkdirSync(binDir, { recursive: true });
    const manifestPath = join(root, 'scriptc.json');
    writeFileSync(manifestPath, '{}');
    writeFileSync(
      join(binDir, 'scriptc-native'),
      `#!/bin/sh\nexport SCRIPTC_TOOLCHAIN="\${SCRIPTC_TOOLCHAIN:-${manifestPath}}"\nexec /bin/true\n`,
    );
    expect(findAmbientScriptcToolchain({ PATH: binDir })).toBe(manifestPath);
  });
});
