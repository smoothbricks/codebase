import { describe, expect, it } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { existsSync } from 'node:fs';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const PACKAGE_DIR = dirname(dirname(dirname(fileURLToPath(import.meta.url))));
const NATIVE_CLI = join(PACKAGE_DIR, 'dist', 'bin', `${process.platform}-${process.arch}`, 'smoo-nx-failures');
const NODE_CLI = join(PACKAGE_DIR, 'dist', 'ts', 'bin', 'smoo-nx-failures.js');

function runBoth(args: readonly string[]): {
  readonly native: { readonly status: number | null; readonly stdout: string; readonly stderr: string };
  readonly node: { readonly status: number | null; readonly stdout: string; readonly stderr: string };
} {
  const native = spawnSync(NATIVE_CLI, args, { encoding: 'utf8' });
  const node = spawnSync(process.execPath, [NODE_CLI, ...args], { encoding: 'utf8' });
  if (native.error) throw native.error;
  if (node.error) throw node.error;
  return {
    native: { status: native.status, stdout: native.stdout, stderr: native.stderr },
    node: { status: node.status, stdout: node.stdout, stderr: node.stderr },
  };
}

describe('smoo-nx-failures native scriptc binary parity', () => {
  it('matches the Node CLI byte-for-byte on failure logs and usage errors', async () => {
    expect(existsSync(NATIVE_CLI)).toBe(true);
    expect(existsSync(NODE_CLI)).toBe(true);

    const usage = runBoth([]);
    expect(usage.native).toEqual(usage.node);
    expect(usage.native.status).toBe(64);

    const dir = await mkdtemp(join(tmpdir(), 'failure-summary-native-'));
    try {
      const logPath = join(dir, 'run.log');
      await writeFile(
        logPath,
        [
          '> nx run demo:test',
          '(pass) ok [1.00ms]',
          '(fail) broken [2.00ms]',
          'error: expect(received).toBe(expected)',
          'Expected: 1',
          'Received: 2',
          '',
          'NX   Running target test for project demo failed',
          '',
          'Failed tasks:',
          '- demo:test',
        ].join('\n'),
      );
      const summary = runBoth([logPath]);
      expect(summary.native).toEqual(summary.node);
      expect(summary.native.status).toBe(0);
      expect(summary.native.stdout).toContain('demo:test');
      expect(summary.native.stdout).toContain('Expected: 1');
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
});
