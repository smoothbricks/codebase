import { describe, expect, it } from 'bun:test';
import { execFileSync, spawnSync } from 'node:child_process';
import { existsSync } from 'node:fs';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const PACKAGE_DIR = dirname(dirname(dirname(fileURLToPath(import.meta.url))));
const NATIVE_CLI = join(PACKAGE_DIR, 'dist', 'bin', `${process.platform}-${process.arch}`, 'smoo-nx-build-inputs');
const NODE_CLI = join(PACKAGE_DIR, 'dist', 'ts', 'bin', 'smoo-nx-build-inputs.js');
const GIT_IDENTITY = ['-c', 'user.name=Test', '-c', 'user.email=test@example.com'];

describe('smoo-nx-build-inputs native scriptc binary parity', () => {
  it('matches the Node CLI on --input recording and usage errors without Cargo', async () => {
    expect(existsSync(NATIVE_CLI)).toBe(true);
    expect(existsSync(NODE_CLI)).toBe(true);

    const usageNative = spawnSync(NATIVE_CLI, [], { encoding: 'utf8' });
    const usageNode = spawnSync(process.execPath, [NODE_CLI], { encoding: 'utf8' });
    if (usageNative.error) throw usageNative.error;
    if (usageNode.error) throw usageNode.error;
    expect(usageNative.status).toBe(2);
    expect(usageNative.status).toBe(usageNode.status);
    expect(usageNative.stderr).toBe(usageNode.stderr);

    const root = await mkdtemp(join(tmpdir(), 'build-inputs-native-'));
    try {
      execFileSync('git', ['-C', root, 'init', '-q'], { stdio: 'pipe' });
      await writeFile(join(root, 'input.txt'), 'hello native\n');
      execFileSync('git', ['-C', root, ...GIT_IDENTITY, 'add', 'input.txt'], { stdio: 'pipe' });
      execFileSync('git', ['-C', root, ...GIT_IDENTITY, 'commit', '-q', '-m', 'init'], { stdio: 'pipe' });
      const outNative = join(root, 'out-native');
      const outNode = join(root, 'out-node');
      await mkdir(outNative, { recursive: true });
      await mkdir(outNode, { recursive: true });

      const nativeRun = spawnSync(NATIVE_CLI, ['--input', 'input.txt', '--output', outNative], {
        cwd: root,
        encoding: 'utf8',
      });
      const nodeRun = spawnSync(process.execPath, [NODE_CLI, '--input', 'input.txt', '--output', outNode], {
        cwd: root,
        encoding: 'utf8',
      });
      if (nativeRun.error) throw nativeRun.error;
      if (nodeRun.error) throw nodeRun.error;
      expect(nativeRun.status).toBe(0);
      expect(nodeRun.status).toBe(0);
      expect(nativeRun.stderr).toBe(nodeRun.stderr);

      const nativeRecord = await readFile(join(outNative, '.build-inputs.json'), 'utf8');
      const nodeRecord = await readFile(join(outNode, '.build-inputs.json'), 'utf8');
      expect(nativeRecord).toBe(nodeRecord);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});
