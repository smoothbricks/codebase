import { describe, expect, it } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { existsSync } from 'node:fs';
import { chmod, mkdir, mkdtemp, rm, utimes, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const PACKAGE_DIR = dirname(dirname(dirname(fileURLToPath(import.meta.url))));
const NATIVE_CLI = join(PACKAGE_DIR, 'dist', 'bin', `${process.platform}-${process.arch}`, 'smoo-nx-cargo-retain');
const NODE_CLI = join(PACKAGE_DIR, 'dist', 'ts', 'node-cli.js');

const CACHEDIR_TAG = 'Signature: 8a477f597d28d172789f06886806bc55\n';

async function installCargoMetadataStub(binDir: string, workspaceRoot: string, targetDir: string): Promise<void> {
  await mkdir(binDir, { recursive: true });
  const stub = join(binDir, 'cargo');
  const payload = JSON.stringify({ workspace_root: workspaceRoot, target_directory: targetDir, packages: [] });
  await writeFile(stub, `#!/bin/sh\nprintf '%s\\n' '${payload}'\n`);
  await chmod(stub, 0o755);
}

async function createSyntheticCargoWorkspace(root: string): Promise<string> {
  const target = join(root, 'target');
  const buildDir = join(target, 'debug', 'build', 'demo');
  const oldFp = join(buildDir, '0000000000000001', 'fingerprint');
  const newFp = join(buildDir, '0000000000000002', 'fingerprint');
  await mkdir(oldFp, { recursive: true });
  await mkdir(newFp, { recursive: true });
  await writeFile(join(root, 'Cargo.toml'), '[workspace]\nmembers = []\n');
  await writeFile(join(target, 'CACHEDIR.TAG'), CACHEDIR_TAG);
  await writeFile(join(target, 'debug', '.cargo-lock'), '');
  await writeFile(join(target, 'debug', '.cargo-build-lock'), '');

  const fingerprintJson = (meta: string): string =>
    JSON.stringify({
      rustc: 1,
      features: '[]',
      declared_features: '[]',
      target: 1,
      profile: 1,
      path: 1,
      deps: [],
      local: [{ CheckDepInfo: { dep_info: `debug/build/demo/${meta}/fingerprint/dep-lib-demo` } }],
      rustflags: [],
      config: 1,
      compile_kind: 0,
    });

  await writeFile(join(oldFp, 'lib-demo.json'), fingerprintJson('0000000000000001'));
  await writeFile(join(oldFp, 'lib-demo'), '1111111111111111');
  await writeFile(join(oldFp, 'lib-demo.timestamp'), 'old');
  await writeFile(join(newFp, 'lib-demo.json'), fingerprintJson('0000000000000002'));
  await writeFile(join(newFp, 'lib-demo'), '2222222222222222');
  await writeFile(join(newFp, 'lib-demo.timestamp'), 'new');

  const oldDate = new Date(Date.now() - 5 * 24 * 60 * 60 * 1000);
  for (const name of ['lib-demo.json', 'lib-demo', 'lib-demo.timestamp']) {
    await utimes(join(oldFp, name), oldDate, oldDate);
  }
  return target;
}

describe('smoo-nx-cargo-retain native scriptc + flock FFI runtime parity', () => {
  it('matches the Node CLI on usage and synthetic retention with flock FFI without a real Cargo toolchain', async () => {
    expect(existsSync(NATIVE_CLI)).toBe(true);
    expect(existsSync(NODE_CLI)).toBe(true);

    const usageNative = spawnSync(NATIVE_CLI, ['--bogus-flag'], { encoding: 'utf8' });
    const usageNode = spawnSync(process.execPath, [NODE_CLI, '--bogus-flag'], { encoding: 'utf8' });
    if (usageNative.error) throw usageNative.error;
    if (usageNode.error) throw usageNode.error;
    expect(usageNative.status).toBe(2);
    expect(usageNative.status).toBe(usageNode.status);
    expect(usageNative.stderr).toBe(usageNode.stderr);

    const root = await mkdtemp(join(tmpdir(), 'cargo-retain-runtime-'));
    try {
      const wsNative = join(root, 'ws-native');
      const wsNode = join(root, 'ws-node');
      const targetNative = await createSyntheticCargoWorkspace(wsNative);
      const targetNode = await createSyntheticCargoWorkspace(wsNode);
      const binNative = join(root, 'bin-native');
      const binNode = join(root, 'bin-node');
      await installCargoMetadataStub(binNative, wsNative, targetNative);
      await installCargoMetadataStub(binNode, wsNode, targetNode);

      const envBase = Object.fromEntries(
        Object.entries(process.env).filter(([k]) => k !== 'CARGO_TARGET_DIR' && k !== 'CARGO_BUILD_DIR'),
      );
      const basePath = process.env.PATH ?? '';
      const runNative = spawnSync(NATIVE_CLI, ['--apply', wsNative], {
        env: { ...envBase, PATH: `${binNative}:${basePath}` },
        encoding: 'utf8',
      });
      const runNode = spawnSync(process.execPath, [NODE_CLI, '--apply', wsNode], {
        env: { ...envBase, PATH: `${binNode}:${basePath}` },
        encoding: 'utf8',
      });
      if (runNative.error) throw runNative.error;
      if (runNode.error) throw runNode.error;
      expect(runNative.status).toBe(0);
      expect(runNode.status).toBe(0);
      expect(runNative.stderr.replaceAll(wsNative, '<ws>')).toBe(runNode.stderr.replaceAll(wsNode, '<ws>'));
      expect(existsSync(join(targetNative, 'debug', 'build', 'demo', '0000000000000001'))).toBe(false);
      expect(existsSync(join(targetNative, 'debug', 'build', 'demo', '0000000000000002'))).toBe(true);
      expect(existsSync(join(targetNode, 'debug', 'build', 'demo', '0000000000000001'))).toBe(false);
      expect(existsSync(join(targetNode, 'debug', 'build', 'demo', '0000000000000002'))).toBe(true);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});
