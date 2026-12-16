import { describe, expect, it } from 'bun:test';
import { spawn } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, realpathSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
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
      await Promise.race([
        leaderEntered.promise,
        first.then((o) => {
          throw new Error(`first flight settled before entering leader compile: ${JSON.stringify(o)}`);
        }),
      ]);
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

      // Verify build-script env hygiene end-to-end: stripped per-task vars (`NX_TASK_HASH`, `NO_COLOR`)
      // MUST NOT reach the compiler child, while changing a custom build-script env var MUST run a separate compile!
      const envObserved: NodeJS.ProcessEnv[] = [];
      const envRun = (env: NodeJS.ProcessEnv) =>
        precompileNativeTestOnce({
          cwd: store,
          workspaceRoot: store,
          workspaceDataDir: store,
          cargoArgs: ['-p', 'cowshed-env-hygiene'],
          fixtureCommand: 'true',
          fixtureTimeoutMs: 60_000,
          storeDir: store,
          inherited,
          cores: 4,
          taskId: 'cowshed:env',
          env,
          appendStderr: () => {},
          readMemoryBytes: async () => 32 * GIB,
          runCompileMeasured: async (childEnv, fixtureDir) => {
            envObserved.push({ ...childEnv });
            writeFileSync(
              join(fixtureDir, 'cargo-metadata.json'),
              JSON.stringify({ packages: [], workspace_root: store, target_directory: join(store, 'target') }),
            );
            writeFileSync(
              join(fixtureDir, 'binaries-metadata.json'),
              JSON.stringify({ 'rust-build-meta': { 'target-directory': join(store, 'target') }, 'rust-binaries': {} }),
            );
            return { exitCode: 0, peakBytes: 2 * GIB };
          },
        });
      const envA1 = await envRun({ CUSTOM_BUILD_SCRIPT_VAR: 'alpha', NX_TASK_HASH: 'hash-1', NO_COLOR: '1' });
      const envA2 = await envRun({ CUSTOM_BUILD_SCRIPT_VAR: 'alpha', NX_TASK_HASH: 'hash-2', NO_COLOR: '0' });
      const envB1 = await envRun({ CUSTOM_BUILD_SCRIPT_VAR: 'beta', NX_TASK_HASH: 'hash-1' });
      expect(envA1.kind).toBe('compiled');
      expect(envA2.kind).toBe('cached');
      expect(envB1.kind).toBe('compiled');
      expect(envObserved).toHaveLength(2);
      expect(envObserved[0]?.NX_TASK_HASH).toBeUndefined();
      expect(envObserved[0]?.NO_COLOR).toBeUndefined();
      expect(envObserved[0]?.CUSTOM_BUILD_SCRIPT_VAR).toBe('alpha');
      expect(envObserved[1]?.CUSTOM_BUILD_SCRIPT_VAR).toBe('beta');

      // A flight that exits 0 without writing valid fixture artifacts OR places a directory where a binary
      // is expected MUST fail closed with NON-ZERO exitCode BEFORE persisting a passed verdict or peakHistory!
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
        expect(incomplete.exitCode).not.toBe(0);
        expect(incomplete.error).toContain('cargo-metadata.json');
      }
      const missingVerdict = await readLastPeak(join(store, 'bounded-exec', encodeURIComponent(missingCostKey)));
      expect(missingVerdict.ok).toBe(true);
      if (missingVerdict.ok) {
        expect(missingVerdict.history).toEqual([]);
      }

      // Directory posing as a test binary MUST fail artifact validation with non-zero exitCode!
      const dirAsBin = await precompileNativeTestOnce({
        cwd: store,
        workspaceRoot: store,
        workspaceDataDir: store,
        cargoArgs: ['-p', 'cowshed-dir-as-bin'],
        fixtureCommand: 'true',
        fixtureTimeoutMs: 60_000,
        storeDir: store,
        inherited,
        cores: 4,
        taskId: 'cowshed:dir-as-bin',
        env: {},
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        runCompileMeasured: async (_env, fixtureDir) => {
          const fakeTarget = join(store, 'target-dir-as-bin');
          const dirInsteadOfBin = join(fakeTarget, 'debug', 'fake-test-bin');
          mkdirSync(dirInsteadOfBin, { recursive: true });
          writeFileSync(
            join(fixtureDir, 'cargo-metadata.json'),
            JSON.stringify({ packages: [], workspace_root: store, target_directory: fakeTarget }),
          );
          writeFileSync(
            join(fixtureDir, 'binaries-metadata.json'),
            JSON.stringify({
              'rust-build-meta': { 'target-directory': fakeTarget },
              'rust-binaries': {
                'pkg::test': { 'binary-id': 'pkg::test', 'binary-path': dirInsteadOfBin },
              },
            }),
          );
          return { exitCode: 0, peakBytes: 2 * GIB };
        },
      });
      expect(dirAsBin.kind).toBe('failed');
      if (dirAsBin.kind === 'failed') {
        expect(dirAsBin.exitCode).not.toBe(0);
        expect(dirAsBin.error).toContain('regular file');
      }

      // Mismatched `target-directory` between cargo-metadata.json and binaries-metadata.json MUST fail closed!
      const mismatchedTarget = await precompileNativeTestOnce({
        cwd: store,
        workspaceRoot: store,
        workspaceDataDir: store,
        cargoArgs: ['-p', 'cowshed-mismatched-target'],
        fixtureCommand: 'true',
        fixtureTimeoutMs: 60_000,
        storeDir: store,
        inherited,
        cores: 4,
        taskId: 'cowshed:mismatched-target',
        env: {},
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        runCompileMeasured: async (_env, fixtureDir) => {
          writeFileSync(
            join(fixtureDir, 'cargo-metadata.json'),
            JSON.stringify({ packages: [], workspace_root: store, target_directory: join(store, 'target-a') }),
          );
          writeFileSync(
            join(fixtureDir, 'binaries-metadata.json'),
            JSON.stringify({
              'rust-build-meta': { 'target-directory': join(store, 'target-b') },
              'rust-binaries': {},
            }),
          );
          return { exitCode: 0, peakBytes: 2 * GIB };
        },
      });
      expect(mismatchedTarget.kind).toBe('failed');
      if (mismatchedTarget.kind === 'failed') {
        expect(mismatchedTarget.exitCode).not.toBe(0);
        expect(mismatchedTarget.error).toContain('mismatched target-directory');
      }

      // Intermediate directory symlink escaping outside `target-directory` MUST fail physical containment with ZERO peakHistory!
      const escapedCostKey = stableCompileCostKey({
        workspaceRoot: store,
        cargoRoot: store,
        compileArgs: ['-p', 'cowshed-escaped-symlink'],
        profile: 'debug',
        toolchain: `|||${process.platform}-${process.arch}`,
      });
      const escapedSymlink = await precompileNativeTestOnce({
        cwd: store,
        workspaceRoot: store,
        workspaceDataDir: store,
        cargoArgs: ['-p', 'cowshed-escaped-symlink'],
        fixtureCommand: 'true',
        fixtureTimeoutMs: 60_000,
        storeDir: store,
        inherited,
        cores: 4,
        taskId: 'cowshed:escaped-symlink',
        env: {},
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        runCompileMeasured: async (_env, fixtureDir) => {
          const fakeTarget = join(store, 'target-escaped');
          const outsideDir = join(store, 'outside-secret');
          mkdirSync(fakeTarget, { recursive: true });
          mkdirSync(outsideDir, { recursive: true });
          writeFileSync(join(outsideDir, 'evil-bin'), 'ELF');
          symlinkSync(outsideDir, join(fakeTarget, 'debug'));
          writeFileSync(
            join(fixtureDir, 'cargo-metadata.json'),
            JSON.stringify({ packages: [], workspace_root: store, target_directory: fakeTarget }),
          );
          writeFileSync(
            join(fixtureDir, 'binaries-metadata.json'),
            JSON.stringify({
              'rust-build-meta': { 'target-directory': fakeTarget },
              'rust-binaries': {
                'pkg::escaped': { 'binary-id': 'pkg::escaped', 'binary-path': join(fakeTarget, 'debug', 'evil-bin') },
              },
            }),
          );
          return { exitCode: 0, peakBytes: 2 * GIB };
        },
      });
      expect(escapedSymlink.kind).toBe('failed');
      if (escapedSymlink.kind === 'failed') {
        expect(escapedSymlink.exitCode).not.toBe(0);
        expect(escapedSymlink.error).toContain('physically escapes');
      }
      const escapedVerdict = await readLastPeak(join(store, 'bounded-exec', encodeURIComponent(escapedCostKey)));
      expect(escapedVerdict.ok).toBe(true);
      if (escapedVerdict.ok) {
        expect(escapedVerdict.history).toEqual([]);
      }

      // Private `layout.toml` split mode: promoted `non-test-binaries` live inside `<flight>/final` (`target-dir`)
      // while test `rust-binaries` live inside `build-dir` (`cargo-metadata.json`'s `build_directory`).
      const splitOk = await precompileNativeTestOnce({
        cwd: store,
        workspaceRoot: store,
        workspaceDataDir: store,
        cargoArgs: ['-p', 'cowshed-layout-split-ok'],
        fixtureCommand: 'true',
        fixtureTimeoutMs: 60_000,
        storeDir: store,
        inherited,
        cores: 4,
        taskId: 'cowshed:layout-split-ok',
        env: {},
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        runCompileMeasured: async (_env, fixtureDir) => {
          const finalDir = join(fixtureDir, 'final');
          const sharedBuildDir = join(store, 'shared-build-dir');
          mkdirSync(join(finalDir, 'debug'), { recursive: true });
          mkdirSync(join(sharedBuildDir, 'debug', 'deps'), { recursive: true });
          const promotedBin = join(finalDir, 'debug', 'tool-bin');
          const testBin = join(sharedBuildDir, 'debug', 'deps', 'beta-test');
          writeFileSync(promotedBin, 'ELF');
          writeFileSync(testBin, 'ELF');
          writeFileSync(
            join(fixtureDir, 'layout.toml'),
            `[build]\nbuild-dir = ${JSON.stringify(sharedBuildDir)}\ntarget-dir = ${JSON.stringify(finalDir)}\n`,
          );
          writeFileSync(
            join(fixtureDir, 'cargo-metadata.json'),
            JSON.stringify({
              packages: [],
              workspace_root: store,
              target_directory: finalDir,
              build_directory: sharedBuildDir,
            }),
          );
          writeFileSync(
            join(fixtureDir, 'binaries-metadata.json'),
            JSON.stringify({
              'rust-build-meta': {
                'target-directory': finalDir,
                'non-test-binaries': {
                  pkg: [{ name: 'tool-bin', kind: 'bin', path: promotedBin }],
                },
              },
              'rust-binaries': {
                'pkg::beta': { 'binary-id': 'pkg::beta', 'binary-path': testBin },
              },
            }),
          );
          return { exitCode: 0, peakBytes: 2 * GIB };
        },
      });
      expect(splitOk.kind).toBe('compiled');

      // Mismatched `layout.toml` `build-dir` vs `cargo-metadata.json` `build_directory` MUST fail closed!
      const splitMismatch = await precompileNativeTestOnce({
        cwd: store,
        workspaceRoot: store,
        workspaceDataDir: store,
        cargoArgs: ['-p', 'cowshed-layout-split-mismatch'],
        fixtureCommand: 'true',
        fixtureTimeoutMs: 60_000,
        storeDir: store,
        inherited,
        cores: 4,
        taskId: 'cowshed:layout-split-mismatch',
        env: {},
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        runCompileMeasured: async (_env, fixtureDir) => {
          const finalDir = join(fixtureDir, 'final');
          const buildDirA = join(store, 'build-a');
          const buildDirB = join(store, 'build-b');
          mkdirSync(finalDir, { recursive: true });
          mkdirSync(buildDirA, { recursive: true });
          mkdirSync(buildDirB, { recursive: true });
          writeFileSync(
            join(fixtureDir, 'layout.toml'),
            `[build]\nbuild-dir = ${JSON.stringify(buildDirA)}\ntarget-dir = ${JSON.stringify(finalDir)}\n`,
          );
          writeFileSync(
            join(fixtureDir, 'cargo-metadata.json'),
            JSON.stringify({
              packages: [],
              workspace_root: store,
              target_directory: finalDir,
              build_directory: buildDirB,
            }),
          );
          writeFileSync(
            join(fixtureDir, 'binaries-metadata.json'),
            JSON.stringify({
              'rust-build-meta': { 'target-directory': finalDir },
              'rust-binaries': {},
            }),
          );
          return { exitCode: 0, peakBytes: 2 * GIB };
        },
      });
      expect(splitMismatch.kind).toBe('failed');
      if (splitMismatch.kind === 'failed') {
        expect(splitMismatch.error).toContain('layout.toml build-dir');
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
      await Promise.race([
        leaderEntered.promise,
        first.then((o) => {
          throw new Error(`first failing flight settled before entering leader compile: ${JSON.stringify(o)}`);
        }),
      ]);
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
    let holderProc: ReturnType<typeof spawn> | null = null;
    let descendantPid = 0;
    let descendantDead = false;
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
      holderProc = spawn(process.execPath, ['-e', driverScript], {
        cwd: store,
        env: { ...process.env, ...made.pool.environment },
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      const ready = Promise.withResolvers<number>();
      let stdoutBuf = '';
      let stderrBuf = '';
      holderProc.stdout?.setEncoding('utf8');
      holderProc.stdout?.on('data', (chunk: string) => {
        stdoutBuf += chunk;
        for (const line of stdoutBuf.split('\n')) {
          if (line.startsWith('DESC:')) {
            ready.resolve(Number(line.slice('DESC:'.length).trim()));
          }
        }
      });
      holderProc.stderr?.setEncoding('utf8');
      holderProc.stderr?.on('data', (chunk: string) => {
        stderrBuf += chunk;
      });
      const holderExited = new Promise<void>((done) => holderProc?.once('close', () => done()));
      descendantPid = await Promise.race([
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
          descendantDead = true;
        }
        if (grant.granted) grant.release();
        return grant;
      });

      // Race conflictingQueued against conflictingGrant so an early refusal/error never hangs!
      await Promise.race([
        conflictingQueued.promise,
        conflictingGrant.then((g) => {
          throw new Error(`conflicting waiter settled before queueing: ${JSON.stringify(g)}`);
        }),
      ]);
      holderProc.kill('SIGKILL');
      await holderExited;
      const next = await conflictingGrant;
      expect(next.granted).toBe(true);
      // Detached compiler descendant MUST be dead BEFORE the conflicting Cargo build received the lock!
      expect(descendantAliveWhenConflictingGranted).toBe(false);
    } finally {
      try {
        if (holderProc !== null && holderProc.exitCode === null) holderProc.kill('SIGKILL');
      } catch {
        // Already exited.
      }
      if (descendantPid > 0 && !descendantDead) {
        try {
          process.kill(descendantPid, 'SIGKILL');
        } catch {
          // Already reaped.
        }
      }
      await made.pool.close();
      rmSync(store, { recursive: true, force: true });
    }
  });

  it('retires ordinary napi build Cargo lock descendants on executor SIGKILL and graceful SIGTERM before releasing the lock', async () => {
    for (const signalToSend of ['SIGKILL', 'SIGTERM'] as const) {
      const store = mkdtempSync(join(tmpdir(), `smoo-${signalToSend.toLowerCase()}-napi-`));
      mkdirSync(join(store, 'node_modules', '.bin'), { recursive: true });
      writeFileSync(join(store, 'Cargo.toml'), '[workspace]\nmembers = []\n');
      const fakeNapi = join(store, 'node_modules', '.bin', 'napi');
      writeFileSync(
        fakeNapi,
        `#!/bin/sh\ntrap '' TERM\n(trap '' TERM; exec sleep 60) &\nprintf 'NAPI_DESC:%s\\n' "$!"\nwait\n`,
        { mode: 0o755 },
      );
      const made = await createCpuPool(4, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
      expect(made.ok).toBe(true);
      if (!made.ok) return;
      const inherited = readInheritedCpuPool(made.pool.environment);
      if (inherited === null) throw new Error('expected inherited pool');
      const dirs = resolveCargoDirectories(store, store, {});
      const expectedLocks = deriveCargoLockIds({
        buildDirectory: dirs.buildDirectory,
        targetDirectory: dirs.targetDirectory,
        profileDir: 'release',
      });
      const executorModulePath = fileURLToPath(
        new URL('../../../dist/executors/bounded-exec/executor.js', import.meta.url),
      );
      let holderProc: ReturnType<typeof spawn> | null = null;
      let descendantPid = 0;
      let descendantDead = false;
      try {
        const driverScript = `
          import boundedExec from ${JSON.stringify(executorModulePath)};
          await boundedExec(
            {
              command: './node_modules/.bin/napi build --release',
              cwd: ${JSON.stringify(store)},
              timeoutMs: 60000,
              killAfterMs: 150,
            },
            { root: ${JSON.stringify(store)}, projectName: 'addon', targetName: 'napi-arm64-macos' },
          );
        `;
        holderProc = spawn(process.execPath, ['-e', driverScript], {
          cwd: store,
          env: { ...process.env, ...made.pool.environment },
          stdio: ['ignore', 'pipe', 'pipe'],
        });
        const ready = Promise.withResolvers<number>();
        let stdoutBuf = '';
        let stderrBuf = '';
        holderProc.stdout?.setEncoding('utf8');
        holderProc.stdout?.on('data', (chunk: string) => {
          stdoutBuf += chunk;
          for (const line of stdoutBuf.split('\n')) {
            if (line.startsWith('NAPI_DESC:')) {
              ready.resolve(Number(line.slice('NAPI_DESC:'.length).trim()));
            }
          }
        });
        holderProc.stderr?.setEncoding('utf8');
        holderProc.stderr?.on('data', (chunk: string) => {
          stderrBuf += chunk;
        });
        const holderExited = new Promise<void>((done) => holderProc?.once('close', () => done()));
        descendantPid = await Promise.race([
          ready.promise,
          holderExited.then(() => {
            throw new Error(`napi executor exited before spawning descendant: ${stderrBuf}`);
          }),
        ]);
        expect(Number.isSafeInteger(descendantPid) && descendantPid > 0).toBe(true);

        let descendantAliveWhenConflictingGranted = true;
        const conflictingQueued = Promise.withResolvers<void>();
        const conflictingGrant = holdLease(
          inherited.socket,
          {
            op: 'cpu-pool',
            version: 2,
            want: 1,
            task: `conflicting-napi-${signalToSend}`,
            lockIds: [...expectedLocks],
          },
          `conflicting-napi-${signalToSend}`,
          new CpuLeaseWait(),
          () => conflictingQueued.resolve(),
        ).then((grant) => {
          try {
            process.kill(descendantPid, 0);
            descendantAliveWhenConflictingGranted = true;
          } catch {
            descendantAliveWhenConflictingGranted = false;
            descendantDead = true;
          }
          if (grant.granted) grant.release();
          return grant;
        });

        await Promise.race([
          conflictingQueued.promise,
          conflictingGrant.then((g) => {
            throw new Error(`conflicting napi waiter settled before queueing: ${JSON.stringify(g)}`);
          }),
        ]);
        holderProc.kill(signalToSend);
        await holderExited;
        const next = await conflictingGrant;
        expect(next.granted).toBe(true);
        // On BOTH SIGKILL AND graceful SIGTERM, the TERM-ignoring descendant MUST be dead BEFORE lock release!
        expect(descendantAliveWhenConflictingGranted).toBe(false);
      } finally {
        try {
          if (holderProc !== null && holderProc.exitCode === null) holderProc.kill('SIGKILL');
        } catch {
          // Already exited.
        }
        if (descendantPid > 0 && !descendantDead) {
          try {
            process.kill(descendantPid, 'SIGKILL');
          } catch {
            // Already reaped.
          }
        }
        await made.pool.close();
        rmSync(store, { recursive: true, force: true });
      }
    }
  });

  it('lets live flight leader and follower finish cleanly across orderly pool.close() shutdown while explicit AbortSignal cancels', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-flight-shutdown-'));
    const made = await createCpuPool(4, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
    expect(made.ok).toBe(true);
    if (!made.ok) return;
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    try {
      const leaderEntered = Promise.withResolvers<void>();
      const releaseLeader = Promise.withResolvers<void>();
      const writeBundle = (fixtureDir: string): void => {
        const t = join(store, 'target');
        writeFileSync(
          join(fixtureDir, 'cargo-metadata.json'),
          JSON.stringify({ packages: [], workspace_root: store, target_directory: t }),
        );
        writeFileSync(
          join(fixtureDir, 'binaries-metadata.json'),
          JSON.stringify({ 'rust-build-meta': { 'target-directory': t }, 'rust-binaries': {} }),
        );
      };

      const leader = precompileNativeTestOnce({
        cwd: store,
        workspaceRoot: store,
        workspaceDataDir: store,
        cargoArgs: ['-p', 'cowshed-orderly-shutdown'],
        fixtureCommand: 'true',
        fixtureTimeoutMs: 60_000,
        storeDir: store,
        inherited,
        cores: 4,
        taskId: 'cowshed:leader',
        env: {},
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        runCompileMeasured: async (_env, fixtureDir) => {
          leaderEntered.resolve();
          await releaseLeader.promise;
          writeBundle(fixtureDir);
          return { exitCode: 0, peakBytes: 2 * GIB };
        },
      });
      await Promise.race([
        leaderEntered.promise,
        leader.then((o) => {
          throw new Error(`leader settled early: ${JSON.stringify(o)}`);
        }),
      ]);

      const followerSubscribed = Promise.withResolvers<void>();
      const follower = precompileNativeTestOnce({
        cwd: store,
        workspaceRoot: store,
        workspaceDataDir: store,
        cargoArgs: ['-p', 'cowshed-orderly-shutdown'],
        fixtureCommand: 'true',
        fixtureTimeoutMs: 60_000,
        storeDir: store,
        inherited,
        cores: 4,
        taskId: 'cowshed:follower',
        env: {},
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        onFollowerSubscribed: () => followerSubscribed.resolve(),
        runCompileMeasured: async (_env, fixtureDir) => {
          writeBundle(fixtureDir);
          return { exitCode: 0, peakBytes: 2 * GIB };
        },
      });
      await Promise.race([
        followerSubscribed.promise,
        follower.then((o) => {
          throw new Error(`follower settled before subscribing: ${JSON.stringify(o)}`);
        }),
      ]);

      // Trigger orderly accounting shutdown while BOTH leader and follower are active!
      const closed = await made.pool.close();
      expect(closed).toEqual({ ok: true });

      // Release leader after pool closed -> leader finishes cleanly with intact flight artifacts,
      // and follower completes cleanly via standalone fallback!
      releaseLeader.resolve();
      const [leaderOutcome, followerOutcome] = await Promise.all([leader, follower]);
      expect(leaderOutcome.kind).toBe('compiled');
      if (leaderOutcome.kind === 'compiled') {
        expect(existsSync(join(leaderOutcome.fixtureArtifactsDir, 'binaries-metadata.json'))).toBe(true);
      }
      expect(followerOutcome.kind).toBe('compiled');
      if (followerOutcome.kind === 'compiled') {
        expect(existsSync(join(followerOutcome.fixtureArtifactsDir, 'binaries-metadata.json'))).toBe(true);
      }

      // Contrast: explicit `AbortSignal` withdrawal MUST cancel cleanly instead of succeeding!
      const made2 = await createCpuPool(4, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
      expect(made2.ok).toBe(true);
      if (!made2.ok) return;
      const inherited2 = readInheritedCpuPool(made2.pool.environment);
      if (inherited2 === null) throw new Error('expected inherited pool');
      try {
        const withdraw = new AbortController();
        withdraw.abort();
        const withdrawnOutcome = await precompileNativeTestOnce({
          cwd: store,
          workspaceRoot: store,
          workspaceDataDir: store,
          cargoArgs: ['-p', 'cowshed-withdrawn-contrast'],
          fixtureCommand: 'true',
          fixtureTimeoutMs: 60_000,
          storeDir: store,
          inherited: inherited2,
          cores: 4,
          taskId: 'cowshed:withdrawn',
          env: {},
          withdrawn: withdraw.signal,
          appendStderr: () => {},
          readMemoryBytes: async () => 32 * GIB,
          runCompileMeasured: async () => ({ exitCode: 0, peakBytes: 2 * GIB }),
        });
        expect(withdrawnOutcome.kind).toBe('failed');
      } finally {
        await made2.pool.close();
      }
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

      // Explicit inline `--config build.target-dir="..."` and file `--config .cargo/ci.toml` MUST resolve
      // relative paths identically per Cargo's `config-relative-paths` rule (`dirname(dirname(file))`)!
      const cliLayout = parseCargoBuildLayout(`cargo build --config 'build.target-dir="cli-config-target"'`);
      expect(cliLayout.configArgs).toEqual(['build.target-dir="cli-config-target"']);
      const cliDirs = resolveCargoDirectories(bothConfigsCwd, realWs, {}, { configArgs: cliLayout.configArgs });
      expect(cliDirs.targetDirectory.endsWith('/cli-config-target')).toBe(true);

      writeFileSync(join(bothConfigsCwd, '.cargo', 'ci.toml'), '[build]\ntarget-dir = "cli-config-target"\n');
      const fileLayout = parseCargoBuildLayout(`cargo build --config .cargo/ci.toml`);
      const fileDirs = resolveCargoDirectories(bothConfigsCwd, realWs, {}, { configArgs: fileLayout.configArgs });
      expect(fileDirs.targetDirectory).toBe(cliDirs.targetDirectory);
      expect(
        deriveCargoLockIds({
          buildDirectory: fileDirs.buildDirectory,
          targetDirectory: fileDirs.targetDirectory,
          profileDir: 'debug',
        }),
      ).toEqual(
        deriveCargoLockIds({
          buildDirectory: cliDirs.buildDirectory,
          targetDirectory: cliDirs.targetDirectory,
          profileDir: 'debug',
        }),
      );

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

      // Workspace discovery respects `[workspace] exclude`, explicit `package.workspace`, and fails closed on ambiguity!
      const wsRoot = join(root, 'ws-rules');
      const excludedCrate = join(wsRoot, 'excluded', 'standalone');
      const routedCrate = join(wsRoot, 'other', 'routed');
      const ambiguousCrate = join(wsRoot, 'unlisted', 'mystery');
      mkdirSync(excludedCrate, { recursive: true });
      mkdirSync(routedCrate, { recursive: true });
      mkdirSync(ambiguousCrate, { recursive: true });
      writeFileSync(join(wsRoot, 'Cargo.toml'), '[workspace]\nmembers = ["crates/*"]\nexclude = ["excluded/*"]\n');
      writeFileSync(join(excludedCrate, 'Cargo.toml'), '[package]\nname = "standalone"\nversion = "0.1.0"\n');
      writeFileSync(
        join(routedCrate, 'Cargo.toml'),
        '[package]\nname = "routed"\nversion = "0.1.0"\nworkspace = "../.."\n',
      );
      writeFileSync(join(ambiguousCrate, 'Cargo.toml'), '[package]\nname = "mystery"\nversion = "0.1.0"\n');
      const excludedDirs = resolveCargoDirectories(excludedCrate, wsRoot, {});
      expect(excludedDirs.cargoRoot).toBe(realpathSync(excludedCrate));
      expect(excludedDirs.targetDirectory).toBe(join(realpathSync(excludedCrate), 'target'));
      const routedDirs = resolveCargoDirectories(routedCrate, wsRoot, {});
      expect(routedDirs.cargoRoot).toBe(realpathSync(wsRoot));
      expect(routedDirs.targetDirectory).toBe(join(realpathSync(wsRoot), 'target'));
      expect(() => resolveCargoDirectories(ambiguousCrate, wsRoot, {})).toThrow(/ambiguous Cargo workspace membership/);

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
