import { describe, expect, it } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { open } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createCpuPool, takeParentCpuTokens } from './cpu-pool.js';
import {
  deriveCargoLockIds,
  nativeCompileBudget,
  parseCargoBuildLayout,
  precompileNativeTestOnce,
  resolveCargoDirectories,
  runFlightKey,
  runMeasuredCompile,
  splitShellArgs,
  stableCompileCostKey,
} from './native-fixture-compile.js';
import { readLastPeak } from './peak-charge.js';
import { readInheritedCpuPool } from './pool-environment.js';
import { VERDICT_FILE } from './verdict.js';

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
      expect(outcomes[0]).toEqual({ kind: 'compiled', peakBytes: 6 * GIB, fixtureArtifactsDir: null });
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

  it('terminates and reaps a timed-out compile with a TERM-ignoring descendant BEFORE releasing the conflicting lock', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-precompile-timeout-'));
    const readyFifo = join(store, 'ready.fifo');
    expect(spawnSync('mkfifo', [readyFifo]).status).toBe(0);
    const made = await createCpuPool(2, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
    expect(made.ok).toBe(true);
    if (!made.ok) return;
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    try {
      const lockId = 'cargo:test-timeout-retire';
      const compilePromise = runMeasuredCompile({
        label: 'rust-crate:timeout',
        workload: 'rust-precompile',
        demandJobs: 2,
        cwd: store,
        env: { PATH: process.env.PATH },
        inherited,
        lockIds: [lockId],
        timeoutMs: 600,
        killAfterMs: 150,
        verdictDirectory: join(store, 'verdict'),
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        spawnTarget: () => ({
          file: '/bin/sh',
          args: [
            '-c',
            `trap '' TERM; (trap '' TERM; exec sleep 60) & child_pid=$!; printf "%s\\n" "$child_pid" > ${JSON.stringify(readyFifo)}; wait`,
          ],
        }),
      });

      // Unconditionally await descendant readiness from the FIFO before the timeout fires!
      const fifoHandle = await open(readyFifo, 'r');
      const pidText = await fifoHandle.readFile('utf8');
      await fifoHandle.close();
      const descendantPid = Number(pidText.trim());
      expect(Number.isSafeInteger(descendantPid) && descendantPid > 0).toBe(true);

      // Queue a conflicting lock waiter while the timed-out compile still owns the lock.
      let descendantAliveWhenNextLockGranted = true;
      const nextGrantPromise = takeParentCpuTokens(inherited, 1, null, {
        task: 'conflicting-next',
        lockIds: [lockId],
      }).then((grant) => {
        try {
          process.kill(descendantPid, 0);
          descendantAliveWhenNextLockGranted = true;
        } catch {
          descendantAliveWhenNextLockGranted = false;
        }
        if (grant.granted) grant.release();
        return grant;
      });

      const [result, nextGrant] = await Promise.all([compilePromise, nextGrantPromise]);
      expect(result.ok).toBe(false);
      expect(result.timedOut).toBe(true);
      expect(nextGrant.granted).toBe(true);
      // Descendant MUST already be reaped BEFORE the conflicting lock grant was released!
      expect(descendantAliveWhenNextLockGranted).toBe(false);
    } finally {
      await made.pool.close();
      rmSync(store, { recursive: true, force: true });
    }
  });

  it('cancels a running compiler on withdrawn AbortSignal and fails cleanly without training on failed subtree retirement', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-precompile-cancel-'));
    const readyFifo = join(store, 'cancel.fifo');
    expect(spawnSync('mkfifo', [readyFifo]).status).toBe(0);
    const made = await createCpuPool(2, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
    expect(made.ok).toBe(true);
    if (!made.ok) return;
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    try {
      const cancel = new AbortController();
      const compilePromise = runMeasuredCompile({
        label: 'rust-crate:cancel',
        workload: 'rust-precompile',
        demandJobs: 2,
        cwd: store,
        env: { PATH: process.env.PATH },
        inherited,
        lockIds: ['cargo:test-cancel'],
        timeoutMs: 30_000,
        killAfterMs: 100,
        withdrawn: cancel.signal,
        verdictDirectory: join(store, 'verdict-cancel'),
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        spawnTarget: () => ({
          file: '/bin/sh',
          args: [
            '-c',
            `trap '' TERM; (trap '' TERM; exec sleep 60) & printf "%s\\n" "$!" > ${JSON.stringify(readyFifo)}; wait`,
          ],
        }),
      });
      const fifoHandle = await open(readyFifo, 'r');
      const pidText = await fifoHandle.readFile('utf8');
      await fifoHandle.close();
      const childPid = Number(pidText.trim());
      expect(Number.isSafeInteger(childPid) && childPid > 0).toBe(true);
      cancel.abort();
      const cancelled = await compilePromise;
      expect(cancelled.ok).toBe(false);
      expect(cancelled.cancelled).toBe(true);
      let alive = true;
      try {
        process.kill(childPid, 0);
      } catch {
        alive = false;
      }
      expect(alive).toBe(false);

      // Failed owned-subtree retirement MUST fail operationally (ok: false) and NEVER train peakHistory!
      const retireVerdictDir = join(store, 'verdict-retire');
      const retireFail = await runMeasuredCompile({
        label: 'rust-crate:retire-fail',
        workload: 'rust-precompile',
        demandJobs: 2,
        cwd: store,
        env: { PATH: process.env.PATH },
        inherited,
        lockIds: ['cargo:test-retire-fail'],
        timeoutMs: 10_000,
        killAfterMs: 100,
        verdictDirectory: retireVerdictDir,
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        subtreeOwner: {
          rootArgv: (cmd) => ({
            file: '/bin/sh',
            args: [
              '-c',
              `printf '{"kind":"admitted","handle":{"id":"h1"}}\\n' >&4; exec /bin/sh -c ${JSON.stringify(cmd)}`,
            ],
          }),
          retire: async () => ({ kind: 'failed', detail: 'simulated retire failure' }),
        },
        spawnTarget: () => ({ file: '/bin/sh', args: ['-c', 'true'] }),
      });
      expect(retireFail.ok).toBe(false);
      expect(retireFail.error).toContain('simulated retire failure');
      const recorded = await readLastPeak(retireVerdictDir);
      expect(recorded.ok).toBe(true);
      if (recorded.ok) {
        expect(recorded.history).toEqual([]);
      }
    } finally {
      await made.pool.close();
      rmSync(store, { recursive: true, force: true });
    }
  });

  it('resolves Cargo lock/flight identity from quoted argv, .cargo/config.toml, and symlinked non-existent target dirs, and fails closed on corrupt verdicts', async () => {
    const root = mkdtempSync(join(tmpdir(), 'smoo-cargo-id-'));
    const realWs = join(root, 'real-ws');
    const linkWs = join(root, 'link-ws');
    mkdirSync(join(realWs, '.cargo'), { recursive: true });
    mkdirSync(join(realWs, 'crates', 'app'), { recursive: true });
    writeFileSync(join(realWs, 'Cargo.toml'), '[workspace]\nmembers = ["crates/app"]\n');
    writeFileSync(join(realWs, '.cargo', 'config.toml'), '[build]\ntarget-dir = "custom-target"\n');
    symlinkSync(realWs, linkWs);
    try {
      // Quoted shell args with `--target-dir` and `--manifest-path` (ignoring downstream `&& ...` flags).
      expect(splitShellArgs(`napi build --release --target-dir "out dir/t" && other --profile dev`)).toEqual([
        'napi',
        'build',
        '--release',
        '--target-dir',
        'out dir/t',
        '&&',
        'other',
        '--profile',
        'dev',
      ]);
      const parsed = parseCargoBuildLayout(
        `./node_modules/.bin/napi build --release --manifest-path "crates/app/Cargo.toml" --target aarch64-apple-darwin && smoo-nx-build-inputs --profile dev`,
      );
      expect(parsed).toEqual({
        profileDir: 'release',
        targetTriple: 'aarch64-apple-darwin',
        manifestPath: 'crates/app/Cargo.toml',
        targetDir: null,
      });

      // Even before `custom-target` exists, symlinked workspace and real workspace canonicalize to IDENTICAL lock IDs!
      const dirsReal = resolveCargoDirectories(join(realWs, 'crates', 'app'), realWs, {});
      const dirsLink = resolveCargoDirectories(join(linkWs, 'crates', 'app'), linkWs, {});
      expect(dirsReal.targetDirectory).toBe(dirsLink.targetDirectory);
      expect(dirsReal.targetDirectory.endsWith('/custom-target')).toBe(true);
      expect(
        deriveCargoLockIds({
          buildDirectory: dirsReal.buildDirectory,
          targetDirectory: dirsReal.targetDirectory,
          profileDir: 'release',
        }),
      ).toEqual(
        deriveCargoLockIds({
          buildDirectory: dirsLink.buildDirectory,
          targetDirectory: dirsLink.targetDirectory,
          profileDir: 'release',
        }),
      );

      // Run-local flightKey separates distinct work items even when costKey matches!
      const cost = stableCompileCostKey({
        workspaceRoot: realWs,
        cargoRoot: realWs,
        compileArgs: ['-p', 'app'],
        profile: 'debug',
      });
      const f1 = runFlightKey({
        costKey: cost,
        cwd: realWs,
        buildDirectory: dirsReal.buildDirectory,
        targetDirectory: dirsReal.targetDirectory,
        storeDir: join(realWs, 'store'),
        fixtureCommand: 'cmd-a',
      });
      const f2 = runFlightKey({
        costKey: cost,
        cwd: realWs,
        buildDirectory: dirsReal.buildDirectory,
        targetDirectory: dirsReal.targetDirectory,
        storeDir: join(realWs, 'store'),
        fixtureCommand: 'cmd-b',
      });
      expect(f1).not.toBe(f2);

      // Corrupt verdict.json fails closed instead of silently dropping history.
      const badVerdictDir = join(root, 'bad-verdict');
      mkdirSync(badVerdictDir, { recursive: true });
      writeFileSync(join(badVerdictDir, VERDICT_FILE), '{corrupt');
      const made = await createCpuPool(2, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
      expect(made.ok).toBe(true);
      if (!made.ok) return;
      const inherited = readInheritedCpuPool(made.pool.environment);
      try {
        const refused = await runMeasuredCompile({
          label: 'rust-crate:corrupt',
          workload: 'rust-precompile',
          demandJobs: 2,
          cwd: realWs,
          env: {},
          inherited,
          verdictDirectory: badVerdictDir,
          appendStderr: () => {},
          readMemoryBytes: async () => 32 * GIB,
          spawnTarget: () => ({ file: '/bin/sh', args: ['-c', 'true'] }),
        });
        expect(refused.ok).toBe(false);
        expect(refused.basis).toBe('unreadable-verdict');
      } finally {
        await made.pool.close();
      }
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});
