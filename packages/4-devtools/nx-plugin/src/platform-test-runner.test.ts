import { describe, expect, test } from 'bun:test';
import { createHash } from 'node:crypto';
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import typia from 'typia';
import {
  applyCollectedOutputsZeroNx,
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

  test('strips BOUNDED_EXEC_FIXTURE_DIR-only files from nativeTest-backed bun test targets while keeping pure addon tests', () => {
    const root = mkdtempSync(path.join(tmpdir(), 'smoo-ptr-native-fixture-'));
    try {
      mkdirSync(path.join(root, 'packages/demo/src'), { recursive: true });
      writeFileSync(path.join(root, 'packages/demo/src/native.test.ts'), 'export const ok = true;\n');
      writeFileSync(
        path.join(root, 'packages/demo/src/attachment.napi.test.ts'),
        'const dir = process.env.BOUNDED_EXEC_FIXTURE_DIR;\n',
      );
      const manifest = planPlatformTestManifest({
        workspaceRoot: root,
        targetTriple: 'aarch64-apple-darwin',
        projects: {
          demo: {
            root: 'packages/demo',
            targets: {
              'napi-test': {
                executor: '@smoothbricks/nx-plugin:bounded-exec',
                options: {
                  command:
                    'bun test --config=../bunfig.napi-test.toml --timeout=0 native.test.ts attachment.napi.test.ts',
                  cwd: '{projectRoot}/src',
                  nativeTest: { cargoArgs: ['-p', 'demo'] },
                },
              },
              'host-only-test': {
                executor: '@smoothbricks/nx-plugin:bounded-exec',
                options: {
                  command: 'bun test attachment.napi.test.ts',
                  cwd: '{projectRoot}/src',
                  nativeTest: { cargoArgs: ['-p', 'demo'] },
                },
              },
            },
          },
        },
      });
      expect(manifest.tsTests).toEqual([
        {
          project: 'demo',
          target: 'napi-test',
          cwd: 'packages/demo/src',
          command: 'bun test --config=../bunfig.napi-test.toml --timeout=0 native.test.ts',
        },
      ]);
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

  test('applyCollectedOutputsZeroNx verifies manifest digests and rejects mismatches or escapes', () => {
    const root = mkdtempSync(path.join(tmpdir(), 'smoo-ptr-apply-'));
    try {
      const workspace = path.join(root, 'ws');
      const artifact = path.join(root, 'artifact');
      const staged = path.join(artifact, 'workspace/packages/4-devtools/procinfo/dist/native/darwin-arm64');
      mkdirSync(workspace, { recursive: true });
      mkdirSync(staged, { recursive: true });
      const payload = Buffer.from('macho-addon-bytes');
      const sha256 = createHash('sha256').update(payload).digest('hex');
      const rel = 'packages/4-devtools/procinfo/dist/native/darwin-arm64/procinfo.darwin-arm64.node';
      writeFileSync(path.join(artifact, 'workspace', rel), payload);
      const sourceSha = 'a'.repeat(40);
      writeFileSync(
        path.join(artifact, 'manifest.json'),
        JSON.stringify({
          version: 4,
          sourceSha,
          packageVersions: {},
          files: [
            {
              project: 'procinfo',
              target: 'napi-arm64-macos',
              output: 'dist/',
              path: rel,
              size: payload.length,
              mode: 0o644,
              sha256,
            },
          ],
        }),
      );

      const applied = applyCollectedOutputsZeroNx(workspace, [artifact], sourceSha);
      expect(applied).toBe(1);
      expect(readFileSync(path.join(workspace, rel))).toEqual(payload);

      expect(() => applyCollectedOutputsZeroNx(workspace, [artifact], 'b'.repeat(40))).toThrow(/expected/);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('injects NAPI_RS_NATIVE_LIBRARY_PATH for napi-test when a matching .node addon is in binaryChecks', async () => {
    const root = mkdtempSync(path.join(tmpdir(), 'smoo-ptr-napi-env-'));
    try {
      const pkgSrc = path.join(root, 'packages/4-devtools/procinfo/src');
      const addonDir = path.join(root, 'packages/4-devtools/procinfo/dist/native/linux-x64-gnu');
      mkdirSync(pkgSrc, { recursive: true });
      mkdirSync(addonDir, { recursive: true });
      const addonPath = path.join(addonDir, 'procinfo.linux-x64-gnu.node');
      writeFileSync(addonPath, 'stub');
      writeFileSync(
        path.join(pkgSrc, 'native.test.ts'),
        `import { expect, test } from 'bun:test';
test('gets NAPI_RS_NATIVE_LIBRARY_PATH', () => {
  expect(process.env.NAPI_RS_NATIVE_LIBRARY_PATH).toBe(${JSON.stringify(addonPath)});
});
`,
      );
      const isArm64 = process.arch === 'arm64';
      const verdict = await runPlatformTestManifest(
        {
          version: 1,
          targetTriple: isArm64 ? 'aarch64-unknown-linux-gnu' : 'x86_64-unknown-linux-gnu',
          targetArch: isArm64 ? 'arm64' : 'x64',
          targetFormat: 'elf',
          nextestArchives: [],
          binaryChecks: [
            {
              path: 'packages/4-devtools/procinfo/dist/native/linux-x64-gnu/procinfo.linux-x64-gnu.node',
              expectedArch: isArm64 ? 'arm64' : 'x64',
              expectedFormat: 'elf',
            },
          ],
          tsTests: [
            {
              project: 'procinfo',
              target: 'napi-test',
              cwd: 'packages/4-devtools/procinfo/src',
              command: 'bun test native.test.ts',
            },
          ],
        },
        { workspaceRoot: root, quiet: true },
      );
      const tsItem = verdict.items.find((i) => i.kind === 'ts-test');
      expect(tsItem?.ok).toBe(true);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('ignores commented compiler preload lines in bunfig.toml, includes native-test, and fails closed on binary-check-only manifests', async () => {
    const root = mkdtempSync(path.join(tmpdir(), 'smoo-ptr-comments-'));
    try {
      const pkgDir = path.join(root, 'packages/tool');
      const binDir = path.join(pkgDir, 'dist/bin/linux-x64');
      mkdirSync(binDir, { recursive: true });
      writeFileSync(
        path.join(pkgDir, 'bunfig.toml'),
        '[test]\n# No preload: previously used @smoothbricks/validation/bun/preload\n',
      );
      const binPath = path.join(binDir, 'demo-bin');
      writeFileSync(binPath, Buffer.from([0x7f, 0x45, 0x4c, 0x46, 0x02]));
      chmodSync(binPath, 0o755);

      const planned = planPlatformTestManifest({
        workspaceRoot: root,
        targetTriple: 'x86_64-unknown-linux-gnu',
        projects: {
          tool: {
            root: 'packages/tool',
            targets: {
              test: { options: { command: 'bun test --timeout=0', cwd: '{projectRoot}' } },
              'native-test': {
                options: {
                  command: 'bun test --config=/dev/null --timeout=0 ./src/__tests__/native.ts',
                  cwd: '{projectRoot}',
                },
              },
            },
          },
        },
      });
      expect(planned.tsTests.map((t) => t.target)).toEqual(['native-test', 'test']);

      const headerOnly = planPlatformTestManifest({
        workspaceRoot: root,
        targetTriple: 'x86_64-unknown-linux-gnu',
        binaryRoots: ['packages/tool/dist/bin/linux-x64'],
        projects: { tool: { root: 'packages/tool', targets: {} } },
      });
      expect(headerOnly.binaryChecks).toHaveLength(1);
      expect(headerOnly.tsTests).toHaveLength(0);
      const verdict = await runPlatformTestManifest(headerOnly, {
        workspaceRoot: root,
        hostPlatform: 'linux',
        hostArch: 'x64',
        quiet: true,
      });
      expect(verdict.ok).toBe(false);
      expect(verdict.items.some((i) => i.id === 'platform-test-coverage' && !i.ok)).toBe(true);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('expands a per-crate nextest archive directory into sorted per-crate manifest entries', () => {
    const root = mkdtempSync(path.join(tmpdir(), 'smoo-ptr-dir-'));
    try {
      const archiveDir = path.join(root, '.cache/nextest/archive-aarch64-apple-darwin');
      mkdirSync(archiveDir, { recursive: true });
      writeFileSync(path.join(archiveDir, 'zeta.tar.zst'), 'z');
      writeFileSync(path.join(archiveDir, 'alpha.tar.zst'), 'a');
      writeFileSync(path.join(archiveDir, 'ignore.txt'), 'not an archive');

      const manifest = planPlatformTestManifest({
        workspaceRoot: root,
        targetTriple: 'aarch64-apple-darwin',
        projects: {},
        nextestArchives: [{ project: '@workspace', archivePath: '.cache/nextest/archive-aarch64-apple-darwin' }],
      });

      expect(
        manifest.nextestArchives.map((entry) => ({ target: entry.target, archivePath: entry.archivePath })),
      ).toEqual([
        {
          target: 'cargo-cross-test-crate-alpha-aarch64-apple-darwin',
          archivePath: '.cache/nextest/archive-aarch64-apple-darwin/alpha.tar.zst',
        },
        {
          target: 'cargo-cross-test-crate-zeta-aarch64-apple-darwin',
          archivePath: '.cache/nextest/archive-aarch64-apple-darwin/zeta.tar.zst',
        },
      ]);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('executes cross-built goTestManifests directly without invoking the go toolchain', async () => {
    const root = mkdtempSync(path.join(tmpdir(), 'smoo-ptr-go-'));
    try {
      const goDir = path.join(root, 'packages/go-mod/.cache/go-tests-x86_64-unknown-linux-gnu');
      const pkgDir = path.join(root, 'packages/go-mod/plugin/driver');
      mkdirSync(goDir, { recursive: true });
      mkdirSync(pkgDir, { recursive: true });
      const fakeBin = path.join(goDir, 'demo.test');
      writeFileSync(fakeBin, '#!/bin/sh\nexit 0\n');
      chmodSync(fakeBin, 0o755);
      writeFileSync(
        path.join(goDir, 'go-tests.json'),
        JSON.stringify({
          version: 1,
          tests: [{ binary: 'demo.test', dir: '../../plugin/driver', importPath: 'demo/driver' }],
        }),
      );
      const planned = planPlatformTestManifest({
        workspaceRoot: root,
        targetTriple: 'x86_64-unknown-linux-gnu',
        projects: { 'go-mod': { root: 'packages/go-mod', targets: {} } },
      });
      expect(planned.goTestManifests).toHaveLength(1);
      const verdict = await runPlatformTestManifest(planned, {
        workspaceRoot: root,
        hostPlatform: 'linux',
        hostArch: 'x64',
        quiet: true,
      });
      expect(verdict.ok).toBe(true);
      expect(verdict.items).toEqual([
        expect.objectContaining({ kind: 'go-test', id: 'go-mod:go-cross-test-x86_64-unknown-linux-gnu', ok: true }),
      ]);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});
