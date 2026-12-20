import { describe, expect, it } from 'bun:test';
import {
  chmodSync,
  existsSync,
  linkSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createCpuPool, takeParentCpuTokens } from './executors/bounded-exec/cpu-pool.js';
import { readInheritedCpuPool } from './executors/bounded-exec/pool-environment.js';
import {
  acquireTtscPrepareLease,
  prepareTtscConfigsIntoCache,
  publishPreparedPluginBinary,
} from './ttsc-host-prepare.js';

const GIB = 1024 ** 3;
const NEVER = new Promise<void>(() => undefined);
const PLUGIN_HASH = '3b434050ec66fab96dca9b54aae29f8d';

describe('ttsc-host-prepare cold CPU/memory pool coordination and cross-package deduplication', () => {
  it('scales GOMAXPROCS to fit remaining pool memory, serializes same-workspace prepares at 0 CPU/RAM, and lets unrelated tasks backfill', async () => {
    const scratch = mkdtempSync(join(tmpdir(), 'sb-ttsc-prepare-pool-'));
    const created = await createCpuPool(8, NEVER, {
      bytes: 10 * GIB,
      source: 'cgroup',
    });
    if (!created.ok) throw new Error(created.error);
    try {
      const poolEnv = created.pool.environment;
      const inherited = readInheritedCpuPool(poolEnv);
      if (inherited === null) throw new Error('expected inherited pool');

      // 10 GiB capacity fits 2 jobs at 4 GiB/job (8 GiB charged), scaling down from want=4 -> tokens=2!
      const first = await acquireTtscPrepareLease(scratch, poolEnv, 'cli:ttsc-plugin-hosts');
      expect(first.grantedFromPool).toBe(true);
      expect(first.tokens).toBe(2);

      // Second concurrent ttsc-plugin-hosts on the SAME workspace waits on `ttsc-plugins:<hash>`
      // holding 0 CPU tokens and 0 RAM, so an unrelated 2-token, 1 GiB Bun test behind it does NOT block!
      let secondResolved = false;
      const secondPromise = acquireTtscPrepareLease(scratch, poolEnv, 'validation:ttsc-plugin-hosts').then((lease) => {
        secondResolved = true;
        return lease;
      });

      const unrelated = await takeParentCpuTokens(inherited, 2, 1 * GIB, { task: 'unrelated:test' });
      expect(unrelated.granted).toBe(true);
      if (!unrelated.granted) throw new Error(unrelated.reason);
      expect(unrelated.tokens).toBe(2);
      expect(secondResolved).toBe(false);

      // Release first ttsc prepare -> second acquires immediately (fitting 2 tokens into remaining 9 GiB).
      first.release();
      const second = await secondPromise;
      expect(second.grantedFromPool).toBe(true);
      expect(second.tokens).toBe(2);

      second.release();
      unrelated.release();
    } finally {
      await created.pool.close();
      rmSync(scratch, { recursive: true, force: true });
    }
  });

  it('compiles once into shared .cache/ttsc-plugins under granted GOMAXPROCS and publishes regular-file binaries into each package cache', async () => {
    const scratch = mkdtempSync(join(tmpdir(), 'sb-ttsc-prepare-dedup-'));
    const created = await createCpuPool(8, NEVER, {
      bytes: 12 * GIB,
      source: 'cgroup',
    });
    if (!created.ok) throw new Error(created.error);
    try {
      const pkgA = join(scratch, 'packages/pkg-a');
      const pkgB = join(scratch, 'packages/pkg-b');
      mkdirSync(pkgA, { recursive: true });
      mkdirSync(pkgB, { recursive: true });
      writeFileSync(join(pkgA, 'tsconfig.lib.json'), '{}');
      writeFileSync(join(pkgB, 'tsconfig.lib.json'), '{}');

      // Stand-in ttsc binary recording each actual cold build into build-log.txt when staging lacks the binary.
      const buildLog = join(scratch, 'build-log.txt');
      const fakeTtsc = join(scratch, 'fake-ttsc.mjs');
      writeFileSync(
        fakeTtsc,
        [
          '#!/usr/bin/env node',
          'import fs from "node:fs";',
          'import path from "node:path";',
          'const cacheDir = path.resolve(process.env.TTSC_CACHE_DIR);',
          `const binPath = path.join(cacheDir, "plugins", ${JSON.stringify(PLUGIN_HASH)}, "plugin");`,
          'if (!fs.existsSync(binPath)) {',
          '  fs.mkdirSync(path.dirname(binPath), { recursive: true });',
          '  fs.writeFileSync(binPath, `compiled-gomaxprocs=${process.env.GOMAXPROCS}\\n`, { mode: 0o755 });',
          `  fs.appendFileSync(${JSON.stringify(buildLog)}, \`build gomaxprocs=\${process.env.GOMAXPROCS}\\n\`);`,
          '}',
          'process.stdout.write(`ttsc: prepared ${binPath}\\n`);',
        ].join('\n'),
      );
      chmodSync(fakeTtsc, 0o755);

      // Plant a stale plugin binary in pkgA's destination cache to verify stale pruning.
      const staleDir = join(pkgA, '.cache/ttsc-plugin-hosts/plugins/00000000000000000000000000000000');
      mkdirSync(staleDir, { recursive: true });
      writeFileSync(join(staleDir, 'plugin'), 'stale');

      // 12 GiB pool -> 3 tokens granted at 4 GiB/job. Run pkg-a and pkg-b concurrently!
      const env = { ...process.env, ...created.pool.environment };
      delete env.GOMAXPROCS;
      const [outA, outB] = await Promise.all([
        prepareTtscConfigsIntoCache({
          workspaceReal: scratch,
          destCacheDir: join(pkgA, '.cache/ttsc-plugin-hosts'),
          ttscBin: fakeTtsc,
          entries: [{ cwd: pkgA, tsconfig: 'tsconfig.lib.json' }],
          env,
          taskLabel: 'pkg-a:ttsc-plugin-hosts',
        }),
        prepareTtscConfigsIntoCache({
          workspaceReal: scratch,
          destCacheDir: join(pkgB, '.cache/ttsc-plugin-hosts'),
          ttscBin: fakeTtsc,
          entries: [{ cwd: pkgB, tsconfig: 'tsconfig.lib.json' }],
          env,
          taskLabel: 'pkg-b:ttsc-plugin-hosts',
        }),
      ]);

      const expectedA = join(pkgA, '.cache/ttsc-plugin-hosts/plugins', PLUGIN_HASH, 'plugin');
      const expectedB = join(pkgB, '.cache/ttsc-plugin-hosts/plugins', PLUGIN_HASH, 'plugin');
      expect(outA).toEqual([expectedA]);
      expect(outB).toEqual([expectedB]);
      expect(existsSync(staleDir)).toBe(false);

      // Built ONCE across both concurrent packages with GOMAXPROCS=3!
      expect(readFileSync(buildLog, 'utf8').trim().split('\n')).toEqual(['build gomaxprocs=3']);
      expect(readFileSync(expectedA, 'utf8')).toBe('compiled-gomaxprocs=3\n');
      expect(readFileSync(expectedB, 'utf8')).toBe('compiled-gomaxprocs=3\n');

      // Published outputs are regular files (never symlinks) so Nx caches real bytes.
      // Hardlinked inodes are required whenever link(2) is permitted; Seatbelt sandboxes deny
      // file-link (EPERM), where ttsc-host-prepare falls back to copying identical executable bytes.
      const statA = lstatSync(expectedA);
      const statB = lstatSync(expectedB);
      expect(statA.isFile()).toBe(true);
      expect(statA.isSymbolicLink()).toBe(false);
      expect(statB.isFile()).toBe(true);
      expect(statB.isSymbolicLink()).toBe(false);
      const probeSrc = join(scratch, 'link-probe-src');
      const probeDst = join(scratch, 'link-probe-dst');
      writeFileSync(probeSrc, 'p');
      let hardlinksAllowed = true;
      try {
        linkSync(probeSrc, probeDst);
      } catch (err) {
        if (typeof err !== 'object' || err === null || !('code' in err) || err.code !== 'EPERM') throw err;
        hardlinksAllowed = false;
      }
      if (hardlinksAllowed) {
        expect(statA.ino).toBe(statB.ino);
      } else {
        expect(readFileSync(expectedA)).toEqual(readFileSync(expectedB));
        expect(statA.mode & 0o111).not.toBe(0);
        expect(statB.mode & 0o111).not.toBe(0);
      }
    } finally {
      await created.pool.close();
      rmSync(scratch, { recursive: true, force: true });
    }
  });

  it('stamps .last-used in staging cache on publish and lets disjoint lockScope groups compile in parallel when RAM allows', async () => {
    const scratch = mkdtempSync(join(tmpdir(), 'sb-ttsc-prepare-scope-'));
    const created = await createCpuPool(8, NEVER, {
      bytes: 32 * GIB,
      source: 'cgroup',
    });
    if (!created.ok) throw new Error(created.error);
    try {
      const poolEnv = created.pool.environment;
      const ownLease = await acquireTtscPrepareLease(scratch, poolEnv, 'nx-plugin:ttsc-plugin-hosts-own');
      const sideOutputLease = await acquireTtscPrepareLease(
        scratch,
        poolEnv,
        'nx-plugin:ttsc-plugin-hosts-side-output',
        'side-output',
      );
      expect(ownLease.grantedFromPool).toBe(true);
      expect(sideOutputLease.grantedFromPool).toBe(true);
      sideOutputLease.release();
      ownLease.release();

      const stagingPluginDir = join(scratch, '.cache', 'ttsc-plugins', 'plugins', PLUGIN_HASH);
      mkdirSync(stagingPluginDir, { recursive: true });
      const srcBin = join(stagingPluginDir, 'plugin');
      writeFileSync(srcBin, '#!/bin/sh\nexit 0\n');
      chmodSync(srcBin, 0o755);
      writeFileSync(join(stagingPluginDir, '.last-used'), '1000\n');

      const beforeMs = Date.now();
      publishPreparedPluginBinary(srcBin, join(scratch, 'dest', 'plugins', PLUGIN_HASH, 'plugin'));
      const stamped = Number(readFileSync(join(stagingPluginDir, '.last-used'), 'utf8').trim());
      expect(stamped).toBeGreaterThanOrEqual(beforeMs);
    } finally {
      await created.pool.close();
      rmSync(scratch, { recursive: true, force: true });
    }
  });
});
