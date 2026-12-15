import { describe, expect, it } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { existsSync } from 'node:fs';
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const PACKAGE_DIR = dirname(dirname(dirname(fileURLToPath(import.meta.url))));
const NATIVE_CLI = join(PACKAGE_DIR, 'dist', 'bin', `${process.platform}-${process.arch}`, 'smoo-nx-nextest-binaries');
const NODE_CLI = join(PACKAGE_DIR, 'dist', 'ts', 'bin', 'smoo-nx-nextest-binaries.js');

async function installCargoMetadataStub(binDir: string, targetDir: string): Promise<void> {
  await mkdir(binDir, { recursive: true });
  const stub = join(binDir, 'cargo');
  await writeFile(stub, `#!/bin/sh\nprintf '{"target_directory":%s}\\n' '${JSON.stringify(targetDir)}'\n`);
  await chmod(stub, 0o755);
}

describe('smoo-nx-nextest-binaries native scriptc binary parity', () => {
  it('matches the Node CLI on target-dir, record, and usage without a real Cargo toolchain', async () => {
    expect(existsSync(NATIVE_CLI)).toBe(true);
    expect(existsSync(NODE_CLI)).toBe(true);

    const usageNative = spawnSync(NATIVE_CLI, [], { encoding: 'utf8' });
    const usageNode = spawnSync(process.execPath, [NODE_CLI], { encoding: 'utf8' });
    if (usageNative.error) throw usageNative.error;
    if (usageNode.error) throw usageNode.error;
    expect(usageNative.status).toBe(2);
    expect(usageNative.status).toBe(usageNode.status);
    expect(usageNative.stderr).toBe(usageNode.stderr);

    const root = await mkdtemp(join(tmpdir(), 'nextest-extract-native-'));
    try {
      const targetNative = join(root, 'target-native');
      const targetNode = join(root, 'target-node');
      const stubBinNative = join(root, 'bin-native');
      const stubBinNode = join(root, 'bin-node');
      await mkdir(targetNative, { recursive: true });
      await mkdir(targetNode, { recursive: true });
      await installCargoMetadataStub(stubBinNative, targetNative);
      await installCargoMetadataStub(stubBinNode, targetNode);

      const keyFile = join(root, 'build.key');
      await writeFile(keyFile, 'native-parity-key-v1\n');

      const basePath = process.env.PATH ?? '';
      const envNative = { ...process.env, PATH: `${stubBinNative}:${basePath}` };
      const envNode = { ...process.env, PATH: `${stubBinNode}:${basePath}` };

      const tdNative = spawnSync(NATIVE_CLI, ['target-dir'], { cwd: root, env: envNative, encoding: 'utf8' });
      const tdNode = spawnSync(process.execPath, [NODE_CLI, 'target-dir'], {
        cwd: root,
        env: envNode,
        encoding: 'utf8',
      });
      if (tdNative.error) throw tdNative.error;
      if (tdNode.error) throw tdNode.error;
      expect(tdNative.status).toBe(0);
      expect(tdNode.status).toBe(0);
      expect(tdNative.stdout.trim()).toBe(targetNative);
      expect(tdNode.stdout.trim()).toBe(targetNode);

      const recNative = spawnSync(NATIVE_CLI, ['record', keyFile], { cwd: root, env: envNative, encoding: 'utf8' });
      const recNode = spawnSync(process.execPath, [NODE_CLI, 'record', keyFile], {
        cwd: root,
        env: envNode,
        encoding: 'utf8',
      });
      if (recNative.error) throw recNative.error;
      if (recNode.error) throw recNode.error;
      expect(recNative.status).toBe(0);
      expect(recNode.status).toBe(0);

      const recordedNative = await readFile(join(targetNative, 'nextest-build.key'), 'utf8');
      const recordedNode = await readFile(join(targetNode, 'nextest-build.key'), 'utf8');
      expect(recordedNative).toBe(recordedNode);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});
