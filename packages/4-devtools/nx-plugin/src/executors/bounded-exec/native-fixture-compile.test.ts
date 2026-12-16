import { describe, expect, it } from 'bun:test';
import { spawn } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createCpuPool, takeParentCpuTokens } from './cpu-pool.js';
import { holdLease } from './gateway-lease.js';
import { CpuLeaseWait } from './lease-wait.js';
import {
  compileEnvFingerprint,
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
    // Two callers with different build roots sharing one target root STILL intersect on `cargo-target:`.
    const sharedTargetDiffBuild = deriveCargoLockIds({
      buildDirectory: '/repo/build-alt',
      targetDirectory: '/repo/target',
      profileDir: 'release',
      targetTriple: 'aarch64-unknown-linux-gnu.2.17',
    });
    expect(helperArm.some((id) => sharedTargetDiffBuild.includes(id))).toBe(true);
    // debug profile and separate target dir are completely disjoint from release.
    expect(helperArm.some((id) => debugBuild.includes(id))).toBe(false);
    expect(helperArm.some((id) => separateTargetDir.includes(id))).toBe(false);
  });

  it('compiles once via cpu-pool socket singleflight while followers hold no CPU tokens, validates complete artifacts, and fails closed when artifacts are missing', async () => {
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
          runCompileMeasured: async (env, fixtureDir) => {
            compiles += 1;
            observedCargoMakeflags = env.CARGO_MAKEFLAGS;
            leaderEntered.resolve();
            await releaseLeader.promise;
            writeFileSync(
              join(fixtureDir, 'cargo-metadata.json'),
              JSON.stringify({ packages: [], workspace_root: store, target_directory: join(store, 'target') }),
            );
            writeFileSync(
              join(fixtureDir, 'binaries-metadata.json'),
              JSON.stringify({ 'rust-build-meta': { 'target-directory': join(store, 'target') }, 'rust-binaries': {} }),
            );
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
      const leaderOutcome = outcomes[0];
      expect(leaderOutcome?.kind).toBe('compiled');
      if (leaderOutcome?.kind === 'compiled') {
        expect(leaderOutcome.peakBytes).toBe(6 * GIB);
        expect(typeof leaderOutcome.fixtureArtifactsDir).toBe('string');
        expect(existsSync(join(leaderOutcome.fixtureArtifactsDir, 'binaries-metadata.json'))).toBe(true);
      }
      expect(
        outcomes
          .slice(1)
          .every((o) => (o.kind === 'waited' || o.kind === 'cached') && typeof o.fixtureArtifactsDir === 'string'),
      ).toBe(true);

      // A later sibling in the same run hits the retained flight result immediately without recompiling.
      const later = await runOne(5);
      expect(later.kind).toBe('cached');
      expect(compiles).toBe(1);

      // A flight that exits 0 without writing valid fixture artifacts MUST fail closed BEFORE persisting
      // a passed verdict or training `peakHistory`!
      const missingCostKey = stableCompileCostKey({
        workspaceRoot: store,
        cargoRoot: store,
        compileArgs: ['-p', 'cowshed-missing-artifacts'],
        profile: 'debug',
        toolchain: `|||${process.platform}-${process.arch}`,
      });
      const incomplete = await precompileNativeTestOnce({
        cwd: store,
        workspaceRoot: store,
        workspaceDataDir: store,
        cargoArgs: ['-p', 'cowshed-missing-artifacts'],
        fixtureCommand: 'true',
        fixtureTimeoutMs: 60_000,
        storeDir: store,
        inherited,
        cores: 4,
        taskId: 'cowshed:missing',
        env: {},
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        runCompileMeasured: async () => ({ exitCode: 0, peakBytes: 2 * GIB }),
      });
      expect(incomplete.kind).toBe('failed');
      if (incomplete.kind === 'failed') {
        expect(incomplete.error).toContain('cargo-metadata.json');
      }
      const missingVerdict = await readLastPeak(join(store, 'bounded-exec', encodeURIComponent(missingCostKey)));
      expect(missingVerdict.ok).toBe(true);
      if (missingVerdict.ok) {
        expect(missingVerdict.history).toEqual([]);
      }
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

  it('terminates and reaps a timed-out compile with a TERM-ignoring descendant BEFORE releasing the conflicting lock (without blocking FIFO hangs)', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-precompile-timeout-'));
    const made = await createCpuPool(2, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
    expect(made.ok).toBe(true);
    if (!made.ok) return;
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    try {
      const lockId = 'cargo:test-timeout-retire';
      const ready = Promise.withResolvers<number>();
      const compilePromise = runMeasuredCompile({
        label: 'rust-crate:timeout',
        workload: 'rust-precompile',
        demandJobs: 2,
        cwd: store,
        env: { PATH: process.env.PATH },
        inherited,
        lockIds: [lockId],
        timeoutMs: 1_500,
        killAfterMs: 150,
        verdictDirectory: join(store, 'verdict'),
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        spawnTarget: () => ({
          file: '/bin/sh',
          args: [
            '-c',
            `trap '' TERM; (trap '' TERM; exec sleep 60) & child_pid=$!; printf "READY:%s\\n" "$child_pid"; wait`,
          ],
          onStdoutLine: (line) => {
            if (line.startsWith('READY:')) {
              ready.resolve(Number(line.slice('READY:'.length).trim()));
            }
          },
        }),
      });

      // Race readiness against compilePromise so an early child exit immediately fails instead of hanging!
      const descendantPid = await Promise.race([
        ready.promise,
        compilePromise.then((res) => {
          throw new Error(`compile exited before descendant readiness: ${res.error ?? res.exitCode}`);
        }),
      ]);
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

  it('cancels queued/running compilers on withdrawn AbortSignal, keeps cancellation authoritative through snapshot, and fails cleanly on failed subtree retirement', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-precompile-cancel-'));
    const made = await createCpuPool(2, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
    expect(made.ok).toBe(true);
    if (!made.ok) return;
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    try {
      // 1) Withdrawing a QUEUED compile removes it immediately without waiting for the lock holder.
      const blocker = await takeParentCpuTokens(inherited, 1, null, {
        task: 'blocker',
        lockIds: ['cargo:queued-cancel'],
      });
      expect(blocker.granted).toBe(true);
      if (!blocker.granted) return;
      const queuedCancel = new AbortController();
      const queuedCompile = runMeasuredCompile({
        label: 'rust-crate:queued-cancel',
        workload: 'rust-precompile',
        demandJobs: 2,
        cwd: store,
        env: { PATH: process.env.PATH },
        inherited,
        lockIds: ['cargo:queued-cancel'],
        timeoutMs: 30_000,
        withdrawn: queuedCancel.signal,
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        spawnTarget: () => ({ file: '/bin/sh', args: ['-c', 'true'] }),
      });
      queuedCancel.abort();
      const queuedOutcome = await queuedCompile;
      expect(queuedOutcome.ok).toBe(false);
      expect(queuedOutcome.cancelled).toBe(true);
      blocker.release();
      await blocker.closed;

      // 2) Withdrawing a RUNNING compile terminates and reaps its TERM-ignoring descendant.
      const cancel = new AbortController();
      const ready = Promise.withResolvers<number>();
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
          args: ['-c', `trap '' TERM; (trap '' TERM; exec sleep 60) & printf "READY:%s\\n" "$!"; wait`],
          onStdoutLine: (line) => {
            if (line.startsWith('READY:')) {
              ready.resolve(Number(line.slice('READY:'.length).trim()));
            }
          },
        }),
      });
      const childPid = await Promise.race([
        ready.promise,
        compilePromise.then((res) => {
          throw new Error(`compile exited before readiness: ${res.error ?? res.exitCode}`);
        }),
      ]);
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

      // 3) Cancellation / grant loss DURING onBeforeRelease snapshot MUST stay authoritative and abort!
      const snapCancel = new AbortController();
      let snapshotInvoked = false;
      const snapRes = await runMeasuredCompile({
        label: 'rust-crate:snap-cancel',
        workload: 'rust-precompile',
        demandJobs: 2,
        cwd: store,
        env: { PATH: process.env.PATH },
        inherited,
        lockIds: ['cargo:test-snap-cancel'],
        timeoutMs: 10_000,
        withdrawn: snapCancel.signal,
        subtreeOwner: null,
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        spawnTarget: () => ({ file: '/bin/sh', args: ['-c', 'true'] }),
        onBeforeRelease: async (signal) => {
          snapshotInvoked = true;
          snapCancel.abort();
          expect(signal.aborted).toBe(true);
        },
      });
      expect(snapshotInvoked).toBe(true);
      expect(snapRes.ok).toBe(false);
      expect(snapRes.cancelled).toBe(true);

      // 4) Failed owned-subtree retirement MUST fail operationally (ok: false) and NEVER train peakHistory!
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

  it('retires detached compiler descendants BEFORE releasing Cargo locks when the actual executor process receives SIGKILL', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-sigkill-holder-'));
    const made = await createCpuPool(4, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
    expect(made.ok).toBe(true);
    if (!made.ok) return;
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    const lockId = 'cargo:test-sigkill-retire';
    const modulePath = fileURLToPath(
      new URL('../../../dist/executors/bounded-exec/native-fixture-compile.js', import.meta.url),
    );
    const poolEnvModulePath = fileURLToPath(
      new URL('../../../dist/executors/bounded-exec/pool-environment.js', import.meta.url),
    );
    try {
      const driverScript = `
        import { runMeasuredCompile } from ${JSON.stringify(modulePath)};
        import { readInheritedCpuPool } from ${JSON.stringify(poolEnvModulePath)};
        const inherited = readInheritedCpuPool(process.env);
        await runMeasuredCompile({
          label: 'killed-holder',
          workload: 'rust-precompile',
          demandJobs: 2,
          cwd: ${JSON.stringify(store)},
          env: process.env,
          inherited,
          lockIds: [${JSON.stringify(lockId)}],
          timeoutMs: 60_000,
          subtreeOwner: null,
          appendStderr: () => {},
          readMemoryBytes: async () => ${32 * GIB},
          spawnTarget: () => ({
            file: '/bin/sh',
            args: ['-c', "trap '' TERM; (trap '' TERM; exec sleep 60) & printf 'DESC:%s\\\\n' \\"$!\\"; wait"],
            onStdoutLine: (line) => { if (line.startsWith('DESC:')) process.stdout.write(line + '\\n'); },
          }),
        });
      `;
      const holderProc = spawn(process.execPath, ['-e', driverScript], {
        cwd: store,
        env: { ...process.env, ...made.pool.environment },
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      const ready = Promise.withResolvers<number>();
      let stdoutBuf = '';
      let stderrBuf = '';
      holderProc.stdout.setEncoding('utf8');
      holderProc.stdout.on('data', (chunk: string) => {
        stdoutBuf += chunk;
        for (const line of stdoutBuf.split('\n')) {
          if (line.startsWith('DESC:')) {
            ready.resolve(Number(line.slice('DESC:'.length).trim()));
          }
        }
      });
      holderProc.stderr.setEncoding('utf8');
      holderProc.stderr.on('data', (chunk: string) => {
        stderrBuf += chunk;
      });
      const holderExited = new Promise<void>((done) => holderProc.once('close', () => done()));
      const descendantPid = await Promise.race([
        ready.promise,
        holderExited.then(() => {
          throw new Error(`holder process exited before spawning descendant: ${stderrBuf}`);
        }),
      ]);
      expect(Number.isSafeInteger(descendantPid) && descendantPid > 0).toBe(true);

      // Queue a conflicting Cargo build on the same lock while holder is alive.
      let descendantAliveWhenConflictingGranted = true;
      const conflictingQueued = Promise.withResolvers<void>();
      const conflictingGrant = holdLease(
        inherited.socket,
        { op: 'cpu-pool', version: 2, want: 1, task: 'conflicting-after-sigkill', lockIds: [lockId] },
        'conflicting-after-sigkill',
        new CpuLeaseWait(),
        () => conflictingQueued.resolve(),
      ).then((grant) => {
        try {
          process.kill(descendantPid, 0);
          descendantAliveWhenConflictingGranted = true;
        } catch {
          descendantAliveWhenConflictingGranted = false;
        }
        if (grant.granted) grant.release();
        return grant;
      });

      // Wait until the pool actor has queued our conflicting waiter (and registered the PGID), then SIGKILL the executor!
      await conflictingQueued.promise;
      holderProc.kill('SIGKILL');
      await holderExited;
      const next = await conflictingGrant;
      expect(next.granted).toBe(true);
      // Detached compiler descendant MUST be dead BEFORE the conflicting Cargo build received the lock!
      expect(descendantAliveWhenConflictingGranted).toBe(false);
    } finally {
      await made.pool.close();
      rmSync(store, { recursive: true, force: true });
    }
  });

  it('persists empty v2 peakHistory after a first rusage-fallback run and never fabricates legacy provenance on reread', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-fallback-provenance-'));
    const verdictDir = join(store, 'verdict');
    const made = await createCpuPool(4, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
    expect(made.ok).toBe(true);
    if (!made.ok) return;
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    try {
      const first = await runMeasuredCompile({
        label: 'rust-crate:fallback',
        workload: 'rust-precompile',
        demandJobs: 4,
        cwd: store,
        env: {},
        inherited,
        lockIds: ['cargo:test-fallback'],
        timeoutMs: 30_000,
        verdictDirectory: verdictDir,
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        spawnTarget: () => ({ file: '/bin/sh', args: ['-c', 'true'] }),
        runCustom: async () => ({ exitCode: 0, peakBytes: 5 * GIB, peakSource: 'rusage-fallback' }),
      });
      expect(first.ok).toBe(true);
      expect(first.basis).toBe('cold-rust');

      // Disk round-trip MUST NOT synthesize a `tree`/`enforcedJobs: true` entry or legacy flat charge!
      const reread = await readLastPeak(verdictDir);
      expect(reread.ok).toBe(true);
      if (reread.ok) {
        expect(reread.history).toEqual([]);
        expect(reread.legacyFlatPeakBytes).toBeNull();
      }

      // Second run stays on `cold-rust` rather than falsely switching to `single-point` or `legacy-flat`.
      const second = await runMeasuredCompile({
        label: 'rust-crate:fallback',
        workload: 'rust-precompile',
        demandJobs: 4,
        cwd: store,
        env: {},
        inherited,
        lockIds: ['cargo:test-fallback'],
        timeoutMs: 30_000,
        verdictDirectory: verdictDir,
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        spawnTarget: () => ({ file: '/bin/sh', args: ['-c', 'true'] }),
        runCustom: async () => ({ exitCode: 0, peakBytes: 5 * GIB, peakSource: 'tree' }),
      });
      expect(second.ok).toBe(true);
      expect(second.basis).toBe('cold-rust');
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
        configArgs: [],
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
        compileEnvHash: compileEnvFingerprint({ CARGO_ENCODED_RUSTFLAGS: '-Copt-level=2' }),
        fixtureCommand: 'cmd-a',
      });
      const f2 = runFlightKey({
        costKey: cost,
        cwd: realWs,
        buildDirectory: dirsReal.buildDirectory,
        targetDirectory: dirsReal.targetDirectory,
        storeDir: join(realWs, 'store'),
        compileEnvHash: compileEnvFingerprint({ CARGO_ENCODED_RUSTFLAGS: '-Copt-level=3' }),
        fixtureCommand: 'cmd-a',
      });
      expect(f1).not.toBe(f2);
      // Arbitrary build-script env vars (`cargo:rerun-if-env-changed=CUSTOM_VAR`) MUST change flight identity,
      // while benign per-task plumbing vars (`NX_TASK_HASH`, `CARGO_BUILD_JOBS`) MUST NOT fragment flights!
      expect(compileEnvFingerprint({ CUSTOM_BUILD_SCRIPT_VAR: 'alpha' })).not.toBe(
        compileEnvFingerprint({ CUSTOM_BUILD_SCRIPT_VAR: 'beta' }),
      );
      expect(
        compileEnvFingerprint({ CUSTOM_BUILD_SCRIPT_VAR: 'alpha', NX_TASK_HASH: 'h1', CARGO_BUILD_JOBS: '2' }),
      ).toBe(compileEnvFingerprint({ CUSTOM_BUILD_SCRIPT_VAR: 'alpha', NX_TASK_HASH: 'h2', CARGO_BUILD_JOBS: '8' }));

      // Per Cargo docs, when BOTH `.cargo/config` and `.cargo/config.toml` exist in the same dir,
      // extensionless `.cargo/config` MUST win!
      const bothConfigsCwd = join(root, 'both-configs');
      mkdirSync(join(bothConfigsCwd, '.cargo'), { recursive: true });
      writeFileSync(join(bothConfigsCwd, '.cargo', 'config'), '[build]\ntarget-dir = "extensionless-wins"\n');
      writeFileSync(join(bothConfigsCwd, '.cargo', 'config.toml'), '[build]\ntarget-dir = "toml-loses"\n');
      const bothDirs = resolveCargoDirectories(bothConfigsCwd, realWs, {});
      expect(bothDirs.targetDirectory.endsWith('/extensionless-wins')).toBe(true);

      // Explicit `--config build.target-dir="..."` CLI override overrides `.cargo/config`!
      const cliLayout = parseCargoBuildLayout(`cargo build --config 'build.target-dir="cli-config-target"'`);
      expect(cliLayout.configArgs).toEqual(['build.target-dir="cli-config-target"']);
      const cliDirs = resolveCargoDirectories(bothConfigsCwd, realWs, {}, { configArgs: cliLayout.configArgs });
      expect(cliDirs.targetDirectory.endsWith('/cli-config-target')).toBe(true);

      // Dotted TOML keys (`build.target-dir = "..."`) discovered upward from cwd even with external `--manifest-path`!
      const dottedCwd = join(root, 'dotted-cwd');
      mkdirSync(join(dottedCwd, '.cargo'), { recursive: true });
      writeFileSync(join(dottedCwd, '.cargo', 'config.toml'), 'build.target-dir = "dotted-target"\n');
      const dottedDirs = resolveCargoDirectories(dottedCwd, realWs, {}, { manifestPath: join(realWs, 'Cargo.toml') });
      expect(dottedDirs.targetDirectory.endsWith('/dotted-target')).toBe(true);
      // Malformed `.cargo/config.toml` MUST fail closed!
      const brokenCwd = join(root, 'broken-cwd');
      mkdirSync(join(brokenCwd, '.cargo'), { recursive: true });
      writeFileSync(join(brokenCwd, '.cargo', 'config.toml'), '[build\ntarget-dir = "oops"\n');
      expect(() => resolveCargoDirectories(brokenCwd, realWs, {})).toThrow(/invalid TOML in Cargo config/);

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
