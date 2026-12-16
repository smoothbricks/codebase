import { describe, expect, it } from 'bun:test';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createCpuPool } from './cpu-pool.js';
import {
  deriveCargoLockIds,
  nativeCompileBudget,
  precompileNativeTestOnce,
  runMeasuredCompile,
} from './native-fixture-compile.js';
import { readInheritedCpuPool } from './pool-environment.js';

const GIB = 1024 * 1024 * 1024;

describe('native-fixture-compile singleflight precompilation', () => {
  it('bounds compile parallelism and memory charge to fit container memory via the proven kernel', () => {
    const MIB = 1024 * 1024;
    // 32 GiB container with 18 vCPUs: 8 rustc jobs, 52% charge (~16.64 GiB) so two heavy sharded crates do not stack.
    expect(nativeCompileBudget(18, 32 * GIB)).toEqual({
      want: 8,
      charge: Math.floor((32 * 1024 * 52) / 100) * MIB,
    });
    // 128 GiB workstation with 32 cores: 32 rustc jobs, 18 GiB cap.
    expect(nativeCompileBudget(32, 128 * GIB)).toEqual({
      want: 32,
      charge: 18 * GIB,
    });
    // Narrow core count still caps jobs below memory-derived parallelism.
    expect(nativeCompileBudget(2, 32 * GIB)).toEqual({
      want: 2,
      charge: Math.floor((32 * 1024 * 52) / 100) * MIB,
    });
  });

  it('derives canonical Cargo lock IDs that share the build-dir lock per profile and separate distinct profiles/target dirs', () => {
    const helperArm = deriveCargoLockIds({
      buildDirectory: '/repo/target',
      targetDirectory: '/repo/target',
      profileDir: 'release',
      targetTriple: 'aarch64-unknown-linux-gnu.2.17',
    });
    const cliX64 = deriveCargoLockIds({
      buildDirectory: '/repo/target',
      targetDirectory: '/repo/target',
      profileDir: 'release',
      targetTriple: 'x86_64-unknown-linux-gnu.2.17',
    });
    const debugBuild = deriveCargoLockIds({
      buildDirectory: '/repo/target',
      targetDirectory: '/repo/target',
      profileDir: 'debug',
      targetTriple: 'x86_64-unknown-linux-gnu.2.17',
    });
    const separateTargetDir = deriveCargoLockIds({
      buildDirectory: '/repo/target-alt',
      targetDirectory: '/repo/target-alt',
      profileDir: 'release',
      targetTriple: 'x86_64-unknown-linux-gnu.2.17',
    });
    // helperArm and cliX64 share the release build-dir lock.
    expect(helperArm.some((id) => cliX64.includes(id))).toBe(true);
    // debug profile and separate target dir are completely disjoint from release.
    expect(helperArm.some((id) => debugBuild.includes(id))).toBe(false);
    expect(helperArm.some((id) => separateTargetDir.includes(id))).toBe(false);
  });

  it('compiles once via cpu-pool socket singleflight while followers hold no CPU tokens and caches terminal outcome', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-precompile-test-'));
    const made = await createCpuPool(4, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
    expect(made.ok).toBe(true);
    if (!made.ok) return;
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    try {
      let compiles = 0;
      let observedCargoMakeflags: string | undefined;
      const leaderEntered = Promise.withResolvers<void>();
      const releaseLeader = Promise.withResolvers<void>();

      const runOne = (shard: number) =>
        precompileNativeTestOnce({
          cwd: store,
          workspaceRoot: store,
          workspaceDataDir: store,
          cargoArgs: ['-p', 'cowshed-core'],
          fixtureCommand: 'true',
          fixtureTimeoutMs: 60_000,
          storeDir: store,
          inherited,
          cores: 4,
          taskId: `cowshed:shard${shard}`,
          env: {},
          appendStderr: () => {},
          readMemoryBytes: async () => 32 * GIB,
          runCompileMeasured: async (env) => {
            compiles += 1;
            observedCargoMakeflags = env.CARGO_MAKEFLAGS;
            leaderEntered.resolve();
            await releaseLeader.promise;
            return { exitCode: 0, peakBytes: 6 * GIB };
          },
        });

      const first = runOne(1);
      await leaderEntered.promise;
      // Start three sibling followers while leader is actively compiling.
      const followers = [runOne(2), runOne(3), runOne(4)];
      releaseLeader.resolve();
      const outcomes = await Promise.all([first, ...followers]);
      expect(compiles).toBe(1);
      expect(observedCargoMakeflags).toMatch(/^-j --jobserver-auth=fifo:/);
      expect(outcomes[0]).toEqual({ kind: 'compiled', peakBytes: 6 * GIB });
      expect(outcomes.slice(1).every((o) => o.kind === 'waited' || o.kind === 'cached')).toBe(true);

      // A later sibling in the same run hits the retained flight result immediately without recompiling.
      const later = await runOne(5);
      expect(later.kind).toBe('cached');
      expect(compiles).toBe(1);
    } finally {
      await made.pool.close();
      rmSync(store, { recursive: true, force: true });
    }
  });

  it('propagates real compile failures to waiting and late siblings without recompiling', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-precompile-fail-'));
    const made = await createCpuPool(4, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
    expect(made.ok).toBe(true);
    if (!made.ok) return;
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    try {
      let compiles = 0;
      const leaderEntered = Promise.withResolvers<void>();
      const releaseLeader = Promise.withResolvers<void>();

      const runOne = (shard: number) =>
        precompileNativeTestOnce({
          cwd: store,
          workspaceRoot: store,
          workspaceDataDir: store,
          cargoArgs: ['-p', 'cowshed-broken'],
          fixtureCommand: 'false',
          fixtureTimeoutMs: 60_000,
          storeDir: store,
          inherited,
          cores: 4,
          taskId: `cowshed:shard${shard}`,
          env: {},
          appendStderr: () => {},
          readMemoryBytes: async () => 32 * GIB,
          runCompile: async () => {
            compiles += 1;
            leaderEntered.resolve();
            await releaseLeader.promise;
            return 101;
          },
        });

      const first = runOne(1);
      await leaderEntered.promise;
      const second = runOne(2);
      releaseLeader.resolve();
      const [o1, o2] = await Promise.all([first, second]);
      expect(compiles).toBe(1);
      expect(o1).toMatchObject({ kind: 'failed', exitCode: 101 });
      expect(o2).toMatchObject({ kind: 'failed', exitCode: 101 });

      // Late caller also gets the retained failure without re-running.
      const late = await runOne(3);
      expect(late).toMatchObject({ kind: 'failed', exitCode: 101 });
      expect(compiles).toBe(1);
    } finally {
      await made.pool.close();
      rmSync(store, { recursive: true, force: true });
    }
  });

  it('records measured peakHistory into verdict.json and switches from cold prior to learned model on next run', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-precompile-learn-'));
    const verdictDir = join(store, 'verdict');
    const made = await createCpuPool(8, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
    expect(made.ok).toBe(true);
    if (!made.ok) return;
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    try {
      const first = await runMeasuredCompile({
        label: 'rust-crate:precompile',
        workload: 'rust-precompile',
        demandJobs: 8,
        cwd: store,
        env: {},
        inherited,
        lockIds: ['cargo:test-learn'],
        timeoutMs: 30_000,
        verdictDirectory: verdictDir,
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        spawnTarget: () => ({ file: '/bin/sh', args: ['-c', 'true'] }),
        runCustom: async () => ({ exitCode: 0, peakBytes: 7 * GIB }),
      });
      expect(first.ok).toBe(true);
      expect(first.basis).toBe('cold-rust');

      const second = await runMeasuredCompile({
        label: 'rust-crate:precompile',
        workload: 'rust-precompile',
        demandJobs: 8,
        cwd: store,
        env: {},
        inherited,
        lockIds: ['cargo:test-learn'],
        timeoutMs: 30_000,
        verdictDirectory: verdictDir,
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        spawnTarget: () => ({ file: '/bin/sh', args: ['-c', 'true'] }),
        runCustom: async () => ({ exitCode: 0, peakBytes: 7 * GIB }),
      });
      expect(second.ok).toBe(true);
      expect(second.basis).toBe('single-point');
    } finally {
      await made.pool.close();
      rmSync(store, { recursive: true, force: true });
    }
  });

  it('terminates and reaps a timed-out compile with a TERM-ignoring descendant before returning', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-precompile-timeout-'));
    const pidFile = join(store, 'descendant.pid');
    const made = await createCpuPool(2, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
    expect(made.ok).toBe(true);
    if (!made.ok) return;
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    try {
      const result = await runMeasuredCompile({
        label: 'rust-crate:timeout',
        workload: 'rust-precompile',
        demandJobs: 2,
        cwd: store,
        env: { PATH: process.env.PATH },
        inherited,
        lockIds: ['cargo:test-timeout'],
        timeoutMs: 250,
        killAfterMs: 150,
        verdictDirectory: join(store, 'verdict'),
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        spawnTarget: () => ({
          file: '/bin/sh',
          args: ['-c', `trap '' TERM; (trap '' TERM; sleep 60) & echo $! > ${JSON.stringify(pidFile)}; wait`],
        }),
      });
      expect(result.ok).toBe(false);
      expect(result.timedOut).toBe(true);
      if (existsSync(pidFile)) {
        const descendantPid = Number(readFileSync(pidFile, 'utf8').trim());
        if (Number.isSafeInteger(descendantPid) && descendantPid > 0) {
          let alive = true;
          try {
            process.kill(descendantPid, 0);
          } catch {
            alive = false;
          }
          expect(alive).toBe(false);
        }
      }
    } finally {
      await made.pool.close();
      rmSync(store, { recursive: true, force: true });
    }
  });
});
