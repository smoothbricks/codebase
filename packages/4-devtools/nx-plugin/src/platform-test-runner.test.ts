import { describe, expect, test } from 'bun:test';
import { createHash } from 'node:crypto';
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import typia from 'typia';
import {
  applyCollectedOutputsZeroNx,
  planPlatformTestManifest,
  PLATFORM_TEST_CACHE_KEY_PREFIX,
  prunePlatformTestManifestWithRemoteCache,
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
        expect.objectContaining({
          project: 'demo',
          target: 'napi-test',
          cwd: 'packages/demo/src',
          command: 'bun test --config=../bunfig.napi-test.toml --timeout=0 native.test.ts',
        }),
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

  test('prunes already-verified items via remote cache HEAD, writes back passing verdicts via PUT, and re-runs only mutated items', async () => {
    const root = mkdtempSync(path.join(tmpdir(), 'smoo-ptr-remote-cache-'));
    const store = new Map<string, Uint8Array>();
    let headCount = 0;
    let putCount = 0;
    const server = Bun.serve({
      port: 0,
      hostname: '127.0.0.1',
      async fetch(req) {
        if (req.method === 'HEAD') {
          headCount += 1;
        }
        if (req.headers.get('authorization') !== 'Bearer test-token') {
          return new Response('unauthorized', { status: 401 });
        }
        const url = new URL(req.url);
        const match = /^\/v1\/cache\/([A-Za-z0-9_-]+)$/.exec(url.pathname);
        if (!match?.[1]) return new Response('bad key', { status: 400 });
        const key = match[1];
        if (req.method === 'HEAD') {
          return new Response(null, { status: store.has(key) ? 200 : 404 });
        }
        if (req.method === 'PUT') {
          putCount += 1;
          if (store.has(key)) return new Response('exists', { status: 409 });
          store.set(key, new Uint8Array(await req.arrayBuffer()));
          return new Response('ok', { status: 200 });
        }
        return new Response('method not allowed', { status: 405 });
      },
    });
    try {
      const goDirA = path.join(root, 'packages/go-a/.cache/go-tests-x86_64-unknown-linux-gnu');
      const goDirB = path.join(root, 'packages/go-b/.cache/go-tests-x86_64-unknown-linux-gnu');
      mkdirSync(goDirA, { recursive: true });
      mkdirSync(goDirB, { recursive: true });
      const binA = path.join(goDirA, 'a.test');
      const binB = path.join(goDirB, 'b.test');
      writeFileSync(binA, '#!/bin/sh\nexit 0\n');
      writeFileSync(binB, '#!/bin/sh\nexit 0\n');
      chmodSync(binA, 0o755);
      chmodSync(binB, 0o755);
      writeFileSync(
        path.join(goDirA, 'go-tests.json'),
        JSON.stringify({ version: 1, tests: [{ binary: 'a.test', dir: '.', importPath: 'demo/a' }] }),
      );
      writeFileSync(
        path.join(goDirB, 'go-tests.json'),
        JSON.stringify({ version: 1, tests: [{ binary: 'b.test', dir: '.', importPath: 'demo/b' }] }),
      );

      const remoteEnv: NodeJS.ProcessEnv = {
        NX_SELF_HOSTED_REMOTE_CACHE_SERVER: server.url.origin,
        NX_SELF_HOSTED_REMOTE_CACHE_ACCESS_TOKEN: 'test-token',
      };
      const projects = {
        'go-a': { root: 'packages/go-a', targets: {} },
        'go-b': { root: 'packages/go-b', targets: {} },
      };

      // 1. Cold plan: both items have cacheKey and 0 are cached.
      const plan1 = planPlatformTestManifest({
        workspaceRoot: root,
        targetTriple: 'x86_64-unknown-linux-gnu',
        runtimeTag: 'linux-test-v1',
        projects,
      });
      expect(plan1.goTestManifests).toHaveLength(2);
      for (const entry of plan1.goTestManifests ?? []) {
        expect(entry.cacheKey?.startsWith(PLATFORM_TEST_CACHE_KEY_PREFIX)).toBe(true);
      }
      const pruned1 = await prunePlatformTestManifestWithRemoteCache(plan1, { env: remoteEnv });
      expect(pruned1.cacheEnabled).toBe(true);
      expect(pruned1.cachedItems).toBe(0);
      expect(pruned1.uncachedItems).toBe(2);

      // 2. Native run executes both items and PUTs both pass verdicts to the remote cache.
      const verdict1 = await runPlatformTestManifest(pruned1.manifest, {
        workspaceRoot: root,
        hostPlatform: 'linux',
        hostArch: 'x64',
        env: remoteEnv,
        quiet: true,
      });
      expect(verdict1.ok).toBe(true);
      expect(verdict1.items).toHaveLength(2);
      expect(putCount).toBe(2);
      expect(store.size).toBe(2);

      // 3. Warm plan with identical inputs: 100% cached -> 0 items left to run!
      const plan2 = planPlatformTestManifest({
        workspaceRoot: root,
        targetTriple: 'x86_64-unknown-linux-gnu',
        runtimeTag: 'linux-test-v1',
        projects,
      });
      const pruned2 = await prunePlatformTestManifestWithRemoteCache(plan2, { env: remoteEnv });
      expect(pruned2.cachedItems).toBe(2);
      expect(pruned2.uncachedItems).toBe(0);
      expect(pruned2.manifest.goTestManifests).toBeUndefined();
      expect(pruned2.manifest.cachedItemCount).toBe(2);
      expect(pruned2.manifest.cachedTestCount).toBe(2);

      // 4. Mutate only go-b -> only go-b is uncached; go-a stays skipped!
      writeFileSync(binB, '#!/bin/sh\n# v2\nexit 0\n');
      chmodSync(binB, 0o755);
      const plan3 = planPlatformTestManifest({
        workspaceRoot: root,
        targetTriple: 'x86_64-unknown-linux-gnu',
        runtimeTag: 'linux-test-v1',
        projects,
      });
      const pruned3 = await prunePlatformTestManifestWithRemoteCache(plan3, { env: remoteEnv });
      expect(pruned3.cachedItems).toBe(1);
      expect(pruned3.uncachedItems).toBe(1);
      expect(pruned3.manifest.goTestManifests?.map((g) => g.project)).toEqual(['go-b']);

      const verdict3 = await runPlatformTestManifest(pruned3.manifest, {
        workspaceRoot: root,
        hostPlatform: 'linux',
        hostArch: 'x64',
        env: remoteEnv,
        quiet: true,
      });
      expect(verdict3.ok).toBe(true);
      expect(verdict3.items.map((i) => i.id)).toEqual(['go-b:go-cross-test-x86_64-unknown-linux-gnu']);
      expect(store.size).toBe(3);

      // 5. Auth failure / read-only token fails closed on plan (runs all) and never fails run on PUT 401.
      const badEnv: NodeJS.ProcessEnv = {
        NX_SELF_HOSTED_REMOTE_CACHE_SERVER: server.url.origin,
        NX_SELF_HOSTED_REMOTE_CACHE_ACCESS_TOKEN: 'wrong-token',
      };
      const prunedFailClosed = await prunePlatformTestManifestWithRemoteCache(plan3, { env: badEnv });
      expect(prunedFailClosed.cachedItems).toBe(0);
      expect(prunedFailClosed.uncachedItems).toBe(2);
      const verdictFailClosed = await runPlatformTestManifest(prunedFailClosed.manifest, {
        workspaceRoot: root,
        hostPlatform: 'linux',
        hostArch: 'x64',
        env: badEnv,
        quiet: true,
      });
      expect(verdictFailClosed.ok).toBe(true);
      expect(headCount).toBeGreaterThanOrEqual(8);
    } finally {
      await server.stop(true);
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('re-keys ts-test verdicts on bun.lock, patches/*.patch, upstream workspace dist/, and dotfiles while ignoring foreign-platform dist bins and selectedProjects subsets', () => {
    const root = mkdtempSync(path.join(tmpdir(), 'smoo-ptr-ts-key-soundness-'));
    try {
      mkdirSync(path.join(root, 'patches'), { recursive: true });
      mkdirSync(path.join(root, 'packages/1-base/aspects/dist'), { recursive: true });
      mkdirSync(path.join(root, 'packages/4-devtools/demo/src'), { recursive: true });
      mkdirSync(path.join(root, 'packages/4-devtools/demo/dist/bin/darwin-arm64'), { recursive: true });
      mkdirSync(path.join(root, 'packages/4-devtools/demo/dist/bin/linux-x64'), { recursive: true });
      mkdirSync(path.join(root, 'packages/4-devtools/other/dist/bin/darwin-arm64'), { recursive: true });

      writeFileSync(path.join(root, 'bun.lock'), 'lock-v1\n');
      writeFileSync(path.join(root, 'patches/demo@1.0.0.patch'), 'patch-v1\n');
      writeFileSync(path.join(root, 'packages/1-base/aspects/dist/index.js'), 'export const v = 1;\n');
      writeFileSync(path.join(root, 'packages/4-devtools/demo/src/demo.test.ts'), 'export {};\n');
      writeFileSync(path.join(root, 'packages/4-devtools/demo/.env.test'), 'A=1\n');
      const darwinBin = path.join(root, 'packages/4-devtools/demo/dist/bin/darwin-arm64/demo');
      const linuxBin = path.join(root, 'packages/4-devtools/demo/dist/bin/linux-x64/demo');
      const otherBin = path.join(root, 'packages/4-devtools/other/dist/bin/darwin-arm64/other');
      writeFileSync(darwinBin, 'darwin-v1');
      writeFileSync(linuxBin, 'linux-v1');
      writeFileSync(otherBin, 'other-v1');
      chmodSync(darwinBin, 0o755);
      chmodSync(linuxBin, 0o755);
      chmodSync(otherBin, 0o755);

      const projects = {
        aspects: { root: 'packages/1-base/aspects', targets: {} },
        demo: {
          root: 'packages/4-devtools/demo',
          targets: { test: { options: { command: 'bun test --timeout=0' } } },
        },
        other: { root: 'packages/4-devtools/other', targets: {} },
      };

      const keyFor = (selectedProjects?: readonly string[]) =>
        planPlatformTestManifest({
          workspaceRoot: root,
          targetTriple: 'aarch64-apple-darwin',
          runtimeTag: 'macos-latest',
          projects,
          ...(selectedProjects === undefined ? {} : { selectedProjects }),
        }).tsTests[0]?.cacheKey;

      const baseKey = keyFor();
      expect(baseKey?.startsWith(PLATFORM_TEST_CACHE_KEY_PREFIX)).toBe(true);
      // CI (all projects) and Publish (--projects demo) must produce identical ts-test keys.
      expect(keyFor(['demo'])).toBe(baseKey);

      // Foreign-platform dist/bin/linux-x64 changes must NOT perturb darwin-arm64 keys.
      writeFileSync(linuxBin, 'linux-v2');
      expect(keyFor()).toBe(baseKey);

      // Upstream workspace dist/ change MUST re-key demo:test.
      writeFileSync(path.join(root, 'packages/1-base/aspects/dist/index.js'), 'export const v = 2;\n');
      const afterUpstreamDist = keyFor();
      expect(afterUpstreamDist).not.toBe(baseKey);

      // bun.lock change MUST re-key demo:test.
      writeFileSync(path.join(root, 'bun.lock'), 'lock-v2\n');
      const afterLock = keyFor();
      expect(afterLock).not.toBe(afterUpstreamDist);

      // patches/*.patch change MUST re-key demo:test.
      writeFileSync(path.join(root, 'patches/demo@1.0.0.patch'), 'patch-v2\n');
      const afterPatch = keyFor();
      expect(afterPatch).not.toBe(afterLock);

      // Dotfile inside project root MUST re-key demo:test.
      writeFileSync(path.join(root, 'packages/4-devtools/demo/.env.test'), 'A=2\n');
      const afterDotfile = keyFor();
      expect(afterDotfile).not.toBe(afterPatch);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('excludes platform-agnostic test targets and mismatched OS targets when explicit platform runners exist', () => {
    const root = mkdtempSync(path.join(tmpdir(), 'smoo-ptr-split-'));
    try {
      mkdirSync(path.join(root, 'packages/demo/src'), { recursive: true });
      const manifest = planPlatformTestManifest({
        workspaceRoot: root,
        targetTriple: 'aarch64-apple-darwin',
        projects: {
          demo: {
            root: 'packages/demo',
            targets: {
              test: {
                executor: '@smoothbricks/nx-plugin:bounded-exec',
                options: { command: 'bun test src/pure.test.ts', cwd: 'packages/demo' },
                metadata: { smooTaskKind: 'test' },
              },
              'apfs-darwin': {
                executor: '@smoothbricks/nx-plugin:bounded-exec',
                options: { command: './dist/test-bin/darwin-arm64/apfs-test', cwd: 'packages/demo' },
                metadata: { platform: 'darwin-arm64', runPlatform: 'darwin-arm64', needsPlatformRunner: true },
              },
              'cgroups-linux': {
                executor: '@smoothbricks/nx-plugin:bounded-exec',
                options: { command: './dist/test-bin/linux-x64/cgroups-test', cwd: 'packages/demo' },
                metadata: { platform: 'linux-x64', runPlatform: 'linux-x64', needsPlatformRunner: true },
              },
            },
          },
        },
      });
      expect(manifest.targetPlatform).toBe('darwin-arm64');
      expect(manifest.tsTests.map((t) => t.target)).toEqual(['apfs-darwin']);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test('supports symmetrical linux-x64 and linux-arm64 split execution with ISA compatibility gating', async () => {
    const root = mkdtempSync(path.join(tmpdir(), 'smoo-ptr-linux-'));
    try {
      mkdirSync(path.join(root, 'packages/demo/dist/bin/linux-arm64'), { recursive: true });
      mkdirSync(path.join(root, 'packages/demo/.cache/nextest/archive-aarch64-unknown-linux-gnu'), { recursive: true });
      writeFileSync(
        path.join(root, 'packages/demo/.cache/nextest/archive-aarch64-unknown-linux-gnu/core.tar.zst'),
        'fake-archive',
      );
      const linuxArmManifest = planPlatformTestManifest({
        workspaceRoot: root,
        targetTriple: 'aarch64-unknown-linux-gnu@neoverse-n2',
        projects: {
          demo: {
            root: 'packages/demo',
            targets: {
              'linux-suite': {
                executor: '@smoothbricks/nx-plugin:bounded-exec',
                options: { command: 'node -e "process.exit(0)"', cwd: 'packages/demo' },
                metadata: { platform: 'linux-arm64', runPlatform: 'linux-arm64', needsPlatformRunner: true },
              },
            },
          },
        },
      });
      expect(linuxArmManifest.targetPlatform).toBe('linux-arm64@neoverse-n2');
      expect(linuxArmManifest.targetArch).toBe('arm64');
      expect(linuxArmManifest.targetFormat).toBe('elf');
      expect(linuxArmManifest.nextestArchives.map((a) => a.target)).toEqual([
        'cargo-cross-test-crate-core-aarch64-unknown-linux-gnu',
      ]);
      expect(linuxArmManifest.tsTests.map((t) => t.target)).toEqual(['linux-suite']);

      const linuxX64Manifest = planPlatformTestManifest({
        workspaceRoot: root,
        targetTriple: 'linux-x64@x86-64-v3',
        projects: {
          demo: {
            root: 'packages/demo',
            targets: {
              'linux-x64-suite': {
                executor: '@smoothbricks/nx-plugin:bounded-exec',
                options: { command: 'node -e "process.exit(0)"', cwd: 'packages/demo' },
                metadata: { platform: 'linux-x64', runPlatform: 'linux-x64', needsPlatformRunner: true },
              },
            },
          },
        },
      });
      expect(linuxX64Manifest.targetPlatform).toBe('linux-x64@x86-64-v3');
      expect(linuxX64Manifest.targetArch).toBe('x64');
      expect(linuxX64Manifest.targetFormat).toBe('elf');

      // Incompatible ISA (x86-64-v2 worker cannot run x86-64-v3 manifest): skips gracefully.
      const skippedVerdict = await runPlatformTestManifest(linuxX64Manifest, {
        workspaceRoot: root,
        hostPlatform: 'linux',
        hostArch: 'x64',
        hostCpu: 'x86-64-v2',
        quiet: true,
        remoteCache: false,
      });
      expect(skippedVerdict.ok).toBe(true);
      expect(skippedVerdict.items[0]?.skipped).toBe(true);

      // Compatible ISA (x86-64-v4 worker executes x86-64-v3 manifest natively).
      const runVerdict = await runPlatformTestManifest(linuxX64Manifest, {
        workspaceRoot: root,
        hostPlatform: 'linux',
        hostArch: 'x64',
        hostCpu: 'x86-64-v4',
        quiet: true,
        remoteCache: false,
      });
      expect(runVerdict.ok).toBe(true);
      expect(runVerdict.items[0]?.skipped).toBeUndefined();
      expect(runVerdict.items[0]?.ok).toBe(true);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});
