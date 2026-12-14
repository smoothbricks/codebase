import { describe, expect, test } from 'bun:test';
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import typia from 'typia';
import {
  planPlatformTestManifest,
  readPlatformTestManifest,
  renderPlatformTestRunnerScript,
  runPlatformTestManifest,
  writePlatformTestManifest,
} from './platform-test-runner.js';

describe('@smoothbricks/nx-plugin/platform-test-runner', () => {
  test('plans Mach-O binary checks, nextest archives, and regular TS/Bun platform test targets', () => {
    const root = mkdtempSync(path.join(tmpdir(), 'smoo-ptr-plan-'));
    try {
      const binDir = path.join(root, 'packages/cowshed/dist/bin/darwin-arm64');
      const nativeDir = path.join(root, 'packages/procinfo/dist/native/darwin-arm64');
      const archiveDir = path.join(root, '.cache/nextest');
      mkdirSync(binDir, { recursive: true });
      mkdirSync(nativeDir, { recursive: true });
      mkdirSync(archiveDir, { recursive: true });

      const cliBin = path.join(binDir, 'cowshed');
      writeFileSync(cliBin, Buffer.from([0xcf, 0xfa, 0xed, 0xfe, 0x00]));
      chmodSync(cliBin, 0o755);
      writeFileSync(path.join(binDir, '.build-inputs.json'), '{}');
      writeFileSync(path.join(nativeDir, 'procinfo.darwin-arm64.node'), Buffer.from([0xcf, 0xfa, 0xed, 0xfe, 0x00]));
      writeFileSync(path.join(archiveDir, 'archive-aarch64-apple-darwin.tar.zst'), 'archive-bytes');

      const manifest = planPlatformTestManifest({
        workspaceRoot: root,
        targetTriple: 'aarch64-apple-darwin',
        sourceSha: 'abc1234',
        projects: {
          cowshed: {
            root: 'packages/cowshed',
            targets: {
              'napi-test': {
                executor: '@smoothbricks/nx-plugin:bounded-exec',
                options: {
                  command: 'bun test --timeout=0 native.test.ts',
                  cwd: '{projectRoot}/src',
                  env: { NAPI_DEBUG_ADDON: '1', EXTRA_FLAG: 'yes' },
                },
              },
              'launcher-test': {
                executor: '@smoothbricks/nx-plugin:bounded-exec',
                options: { command: 'bun test --timeout=0 launcher.test.ts', cwd: '{projectRoot}/src' },
              },
              'cargo-test': {
                executor: '@smoothbricks/nx-plugin:bounded-exec',
                options: { command: 'cargo --frozen nextest run', cwd: '{projectRoot}' },
              },
              'typecheck-tests': {
                executor: 'nx:run-commands',
                options: { command: 'tsc --noEmit', cwd: '{projectRoot}' },
              },
            },
          },
          procinfo: {
            root: 'packages/procinfo',
            targets: {
              'napi-test': {
                executor: '@smoothbricks/nx-plugin:bounded-exec',
                options: { command: 'bun test src/native.test.ts', cwd: '{projectRoot}' },
              },
            },
          },
        },
      });

      expect(manifest.version).toBe(1);
      expect(manifest.targetTriple).toBe('aarch64-apple-darwin');
      expect(manifest.targetArch).toBe('arm64');
      expect(manifest.targetFormat).toBe('macho');
      expect(manifest.nextestArchives).toHaveLength(1);
      expect(manifest.nextestArchives[0]?.archivePath).toBe('.cache/nextest/archive-aarch64-apple-darwin.tar.zst');

      expect(manifest.tsTests.map((t) => `${t.project}:${t.target}`)).toEqual([
        'cowshed:launcher-test',
        'cowshed:napi-test',
        'procinfo:napi-test',
      ]);
      const cowshedNapi = manifest.tsTests.find((t) => t.project === 'cowshed' && t.target === 'napi-test');
      expect(cowshedNapi?.cwd).toBe('packages/cowshed/src');
      expect(cowshedNapi?.env).toEqual({ EXTRA_FLAG: 'yes' });

      expect(manifest.binaryChecks.map((b) => b.path)).toEqual([
        'packages/cowshed/dist/bin/darwin-arm64/cowshed',
        'packages/procinfo/dist/native/darwin-arm64/procinfo.darwin-arm64.node',
      ]);

      const manifestFile = path.join(root, 'out/platform-test-manifest.json');
      writePlatformTestManifest(manifestFile, manifest);
      expect(readPlatformTestManifest(manifestFile)).toEqual(manifest);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('executes regular TS/Bun tests inside ambient testRuntime env and writes structured verdict JSON', async () => {
    const root = mkdtempSync(path.join(tmpdir(), 'smoo-ptr-run-'));
    try {
      const pkgDir = path.join(root, 'packages/demo');
      mkdirSync(pkgDir, { recursive: true });
      writeFileSync(
        path.join(pkgDir, 'demo.test.ts'),
        `import { expect, test } from 'bun:test';\ntest('sees testRuntime emulator env', () => { expect(process.env.DEMO_S3_EMULATOR).toBe('local-s3-emulator:9000'); });\n`,
      );
      const verdictPath = path.join(root, 'verdict.json');
      const verdict = await runPlatformTestManifest(
        {
          version: 1,
          targetTriple: process.arch === 'arm64' ? 'aarch64-unknown-linux-gnu' : 'x86_64-unknown-linux-gnu',
          targetArch: process.arch === 'arm64' ? 'arm64' : 'x64',
          targetFormat: 'elf',
          nextestArchives: [],
          binaryChecks: [],
          tsTests: [
            {
              project: 'demo',
              target: 'napi-test',
              cwd: 'packages/demo',
              command: 'bun test demo.test.ts',
            },
          ],
        },
        {
          workspaceRoot: root,
          env: { DEMO_S3_EMULATOR: 'local-s3-emulator:9000' },
          verdictPath,
          quiet: true,
        },
      );
      expect(verdict.ok).toBe(true);
      expect(verdict.items).toHaveLength(1);
      expect(verdict.items[0]?.ok).toBe(true);
      const written = typia.assert<{ ok: boolean }>(JSON.parse(readFileSync(verdictPath, 'utf8')));
      expect(written.ok).toBe(true);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('skips native execution gracefully when manifest target differs from host and renders standalone script', async () => {
    const root = mkdtempSync(path.join(tmpdir(), 'smoo-ptr-skip-'));
    try {
      const verdict = await runPlatformTestManifest(
        {
          version: 1,
          targetTriple: 'aarch64-apple-darwin',
          targetArch: 'arm64',
          targetFormat: 'macho',
          nextestArchives: [
            { project: 'cowshed', target: 'cargo-cross-test', archivePath: '.cache/a.tar.zst', cwd: '.' },
          ],
          tsTests: [{ project: 'cowshed', target: 'napi-test', cwd: '.', command: 'bun test' }],
          binaryChecks: [],
        },
        {
          workspaceRoot: root,
          hostPlatform: 'linux',
          hostArch: 'x64',
          quiet: true,
        },
      );
      expect(verdict.ok).toBe(true);
      expect(verdict.items.every((i) => i.skipped === true)).toBe(true);
      expect(renderPlatformTestRunnerScript('custom.json')).toContain(
        'smoo-nx-platform-test-runner.js run --manifest "$MANIFEST"',
      );
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});
