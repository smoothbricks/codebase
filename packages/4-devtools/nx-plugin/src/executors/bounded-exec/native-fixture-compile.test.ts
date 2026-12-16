import { describe, expect, it, spyOn } from 'bun:test';
import { spawn } from 'node:child_process';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { connect, createServer, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { BOUNDED_TEST_IDLE_TIMEOUT_MS } from '../../bounded-test-policy.js';
import { ownedSocketDirectory } from '../../testing.js';
import { createCpuPool, takeParentCpuTokens } from './cpu-pool.js';
import { createProcessTreeKiller, runBoundedExec } from './executor.js';
import { holdLease } from './gateway-lease.js';
import { CpuLeaseWait } from './lease-wait.js';
import {
  compileEnvFingerprint,
  deriveCargoLockIds,
  materializePrivateFixtureDir,
  nativeCompileBudget,
  parseCargoBuildLayout,
  precompileNativeTestOnce,
  resolveCargoDirectories,
  runFlightKey,
  runMeasuredCompile,
  splitShellArgs,
  stableCompileCostKey,
} from './native-fixture-compile.js';
import { parseWaiterKillAfterMs } from './owned-members.js';
import { readLastPeak } from './peak-charge.js';
import { recordPeakObservation } from './pool-admission.js';
import { readInheritedCpuPool } from './pool-environment.js';
import { updateRecord } from './verdict-writer.js';
import { readRecord, VERDICT_FILE } from './verdict.js';

const GIB = 1024 * 1024 * 1024;

/**
 * Shared per-promise flight tracker for tests: registers each reader lease as soon as its promise
 * resolves (never waiting for `Promise.all`), races `entered` latches against early leader
 * settlement, and aborts/drains/releases every reader BEFORE `pool.close()` in `finally`.
 */
function createFlightTestTracker() {
  const readers: (() => Promise<void>)[] = [];
  const started: Promise<unknown>[] = [];
  const latches: (() => void)[] = [];
  const abort = new AbortController();
  const track = <T extends Awaited<ReturnType<typeof precompileNativeTestOnce>>>(p: Promise<T>): Promise<T> => {
    const tracked = p.then((out) => {
      if (out.kind === 'compiled' || out.kind === 'waited' || out.kind === 'cached') {
        readers.push(out.releaseArtifacts);
      }
      return out;
    });
    started.push(tracked);
    return tracked;
  };
  const awaitEntered = <T>(entered: Promise<void>, op: Promise<T>, label: string): Promise<void> =>
    Promise.race([
      entered,
      op.then((out) => {
        throw new Error(`${label} settled before entering compile: ${JSON.stringify(out)}`);
      }),
    ]);
  const registerLatch = (release: () => void): void => {
    latches.push(release);
  };
  const cleanup = async (pool: { close: () => Promise<unknown> }): Promise<void> => {
    abort.abort();
    for (const release of latches) release();
    await Promise.allSettled(started);
    await Promise.allSettled(readers.map((r) => r()));
    await pool.close();
  };
  return { track, awaitEntered, registerLatch, cleanup, signal: abort.signal };
}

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
    const tracker = createFlightTestTracker();
    try {
      let compiles = 0;
      let observedCargoMakeflags: string | undefined;
      const leaderEntered = Promise.withResolvers<void>();
      const releaseLeader = Promise.withResolvers<void>();
      tracker.registerLatch(() => releaseLeader.resolve());

      const runOne = (shard: number) =>
        tracker.track(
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
            withdrawn: tracker.signal,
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
                JSON.stringify({
                  'rust-build-meta': { 'target-directory': join(store, 'target') },
                  'rust-binaries': {},
                }),
              );
              return { exitCode: 0, peakBytes: 6 * GIB };
            },
          }),
        );

      const first = runOne(1);
      await tracker.awaitEntered(leaderEntered.promise, first, 'first flight');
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
        tracker.track(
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
            withdrawn: tracker.signal,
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
                JSON.stringify({
                  'rust-build-meta': { 'target-directory': join(store, 'target') },
                  'rust-binaries': {},
                }),
              );
              return { exitCode: 0, peakBytes: 2 * GIB };
            },
          }),
        );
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
      const incomplete = await tracker.track(
        precompileNativeTestOnce({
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
        }),
      );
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
      const dirAsBin = await tracker.track(
        precompileNativeTestOnce({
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
        }),
      );
      expect(dirAsBin.kind).toBe('failed');
      if (dirAsBin.kind === 'failed') {
        expect(dirAsBin.exitCode).not.toBe(0);
        expect(dirAsBin.error).toContain('regular file');
      }

      // Mismatched `target-directory` between cargo-metadata.json and binaries-metadata.json MUST fail closed!
      const mismatchedTarget = await tracker.track(
        precompileNativeTestOnce({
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
        }),
      );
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
      const escapedSymlink = await tracker.track(
        precompileNativeTestOnce({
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
        }),
      );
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
      const splitOk = await tracker.track(
        precompileNativeTestOnce({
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
        }),
      );
      expect(splitOk.kind).toBe('compiled');

      // Mismatched `layout.toml` `build-dir` vs `cargo-metadata.json` `build_directory` MUST fail closed!
      const splitMismatch = await tracker.track(
        precompileNativeTestOnce({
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
        }),
      );
      expect(splitMismatch.kind).toBe('failed');
      if (splitMismatch.kind === 'failed') {
        expect(splitMismatch.error).toContain('layout.toml build-dir');
      }

      // Private `layout.toml` missing `build-dir` MUST fail closed!
      const missingBuildDir = await tracker.track(
        precompileNativeTestOnce({
          cwd: store,
          workspaceRoot: store,
          workspaceDataDir: store,
          cargoArgs: ['-p', 'cowshed-layout-missing-build-dir'],
          fixtureCommand: 'true',
          fixtureTimeoutMs: 60_000,
          storeDir: store,
          inherited,
          cores: 4,
          taskId: 'cowshed:layout-missing-build-dir',
          env: {},
          appendStderr: () => {},
          readMemoryBytes: async () => 32 * GIB,
          runCompileMeasured: async (_env, fixtureDir) => {
            const finalDir = join(fixtureDir, 'final');
            mkdirSync(finalDir, { recursive: true });
            writeFileSync(join(fixtureDir, 'layout.toml'), `[build]\ntarget-dir = ${JSON.stringify(finalDir)}\n`);
            writeFileSync(
              join(fixtureDir, 'cargo-metadata.json'),
              JSON.stringify({ packages: [], workspace_root: store, target_directory: finalDir }),
            );
            writeFileSync(
              join(fixtureDir, 'binaries-metadata.json'),
              JSON.stringify({ 'rust-build-meta': { 'target-directory': finalDir }, 'rust-binaries': {} }),
            );
            return { exitCode: 0, peakBytes: 2 * GIB };
          },
        }),
      );
      expect(missingBuildDir.kind).toBe('failed');
      if (missingBuildDir.kind === 'failed') {
        expect(missingBuildDir.exitCode).not.toBe(0);
        expect(missingBuildDir.error).toContain('requires an absolute build-dir');
      }

      // Symlink alias followed by `..` pointing to two distinct files MUST be rejected before lexical collapse!
      const aliasDotDot = await tracker.track(
        precompileNativeTestOnce({
          cwd: store,
          workspaceRoot: store,
          workspaceDataDir: store,
          cargoArgs: ['-p', 'cowshed-alias-dotdot'],
          fixtureCommand: 'true',
          fixtureTimeoutMs: 60_000,
          storeDir: store,
          inherited,
          cores: 4,
          taskId: 'cowshed:alias-dotdot',
          env: {},
          appendStderr: () => {},
          readMemoryBytes: async () => 32 * GIB,
          runCompileMeasured: async (_env, fixtureDir) => {
            const fakeTarget = join(store, 'target-alias-dotdot');
            const outsideParent = join(store, 'outside-parent');
            const outsideSub = join(outsideParent, 'sub');
            mkdirSync(fakeTarget, { recursive: true });
            mkdirSync(outsideSub, { recursive: true });
            writeFileSync(join(fakeTarget, 'other'), 'LEXICAL-INSIDE');
            writeFileSync(join(outsideParent, 'other'), 'OS-OUTSIDE');
            symlinkSync(outsideSub, join(fakeTarget, 'alias'));
            writeFileSync(
              join(fixtureDir, 'cargo-metadata.json'),
              JSON.stringify({ packages: [], workspace_root: store, target_directory: fakeTarget }),
            );
            writeFileSync(
              join(fixtureDir, 'binaries-metadata.json'),
              JSON.stringify({
                'rust-build-meta': { 'target-directory': fakeTarget },
                'rust-binaries': {
                  'pkg::alias': { 'binary-id': 'pkg::alias', 'binary-path': `${fakeTarget}/alias/../other` },
                },
              }),
            );
            return { exitCode: 0, peakBytes: 2 * GIB };
          },
        }),
      );
      expect(aliasDotDot.kind).toBe('failed');
      if (aliasDotDot.kind === 'failed') {
        expect(aliasDotDot.exitCode).not.toBe(0);
        expect(aliasDotDot.error).toContain("parent traversal ('..')");
      }
    } finally {
      await tracker.cleanup(made.pool);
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
    const tracker = createFlightTestTracker();
    try {
      let compiles = 0;
      const leaderEntered = Promise.withResolvers<void>();
      const releaseLeader = Promise.withResolvers<void>();
      tracker.registerLatch(() => releaseLeader.resolve());

      const runOne = (shard: number) =>
        tracker.track(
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
            withdrawn: tracker.signal,
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
            runCompile: async () => {
              compiles += 1;
              leaderEntered.resolve();
              await releaseLeader.promise;
              return 101;
            },
          }),
        );

      const first = runOne(1);
      await tracker.awaitEntered(leaderEntered.promise, first, 'first failing flight');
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
      await tracker.cleanup(made.pool);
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
            `trap '' TERM; (trap '' TERM; exec sleep 3600) & child_pid=$!; printf "READY:%s\\n" "$child_pid"; wait`,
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
        timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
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
        timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        killAfterMs: 100,
        withdrawn: cancel.signal,
        verdictDirectory: join(store, 'verdict-cancel'),
        appendStderr: () => {},
        readMemoryBytes: async () => 32 * GIB,
        spawnTarget: () => ({
          file: '/bin/sh',
          args: ['-c', `trap '' TERM; (trap '' TERM; exec sleep 3600) & printf "READY:%s\\n" "$!"; wait`],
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

      // 3) Cancellation / grant loss DURING onBeforeRelease snapshot MUST stay authoritative, abort,
      //    and persist a NON-PASSING verdict with unchanged `peakHistory`!
      const snapCancel = new AbortController();
      const snapVerdictDir = join(store, 'verdict-snap-cancel');
      let snapshotInvoked = false;
      const snapRes = await runMeasuredCompile({
        label: 'rust-crate:snap-cancel',
        workload: 'rust-precompile',
        demandJobs: 2,
        cwd: store,
        env: { PATH: process.env.PATH },
        inherited,
        lockIds: ['cargo:test-snap-cancel'],
        timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        verdictDirectory: snapVerdictDir,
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
      const snapRec = await readRecord(snapVerdictDir);
      expect(snapRec).not.toBeNull();
      expect(snapRec?.verdict.outcome).not.toBe('passed');
      expect(snapRec?.verdict.outcome).toBe('operational');
      expect(snapRec?.peakHistory ?? []).toEqual([]);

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
        timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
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
            args: ['-c', "trap '' TERM; (trap '' TERM; exec sleep 3600) & printf 'DESC:%s\\\\n' \\"$!\\"; wait"],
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
        `#!/bin/sh\ntrap '' TERM\n(trap '' TERM; exec sleep 3600) &\nprintf 'NAPI_DESC:%s\\n' "$!"\nwait\n`,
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

  it('drains active leader and multiple followers to ONE terminal result across orderly pool.close() (pass and fail), retires flight dirs, and cancels on AbortSignal', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-flight-shutdown-'));
    try {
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

      // 1) Passing flight across orderly `pool.close()` with 1 leader + 2 followers: compileCount === 1,
      //    ALL 3 receive success, and `pool.close()` retires flight artifact directories leaving 0 leftovers!
      const made1 = await createCpuPool(4, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
      expect(made1.ok).toBe(true);
      if (!made1.ok) return;
      const inherited1 = readInheritedCpuPool(made1.pool.environment);
      if (inherited1 === null) throw new Error('expected inherited pool');
      let passCompiles = 0;
      const leader1Entered = Promise.withResolvers<void>();
      const releaseLeader1 = Promise.withResolvers<void>();
      const f1Sub = Promise.withResolvers<void>();
      const f2Sub = Promise.withResolvers<void>();

      const pool1Dir = dirname(inherited1.socket);
      const unrelatedSibling = join(dirname(pool1Dir), `smoo-keep-sibling-${process.pid}-${Date.now()}`);
      mkdirSync(unrelatedSibling, { recursive: true });
      writeFileSync(join(unrelatedSibling, 'sentinel.txt'), 'untouched\n');
      const pass1Readers: (() => Promise<void>)[] = [];
      const pass1Started: Promise<unknown>[] = [];
      const pass1Abort = new AbortController();
      const trackPass1 = <T extends Awaited<ReturnType<typeof precompileNativeTestOnce>>>(
        p: Promise<T>,
      ): Promise<T> => {
        const tracked = p.then((out) => {
          if (out.kind === 'compiled' || out.kind === 'waited' || out.kind === 'cached') {
            pass1Readers.push(out.releaseArtifacts);
          }
          return out;
        });
        pass1Started.push(tracked);
        return tracked;
      };
      try {
        const leader1 = trackPass1(
          precompileNativeTestOnce({
            cwd: store,
            workspaceRoot: store,
            workspaceDataDir: store,
            cargoArgs: ['-p', 'cowshed-orderly-pass'],
            fixtureCommand: 'true',
            fixtureTimeoutMs: 60_000,
            storeDir: store,
            inherited: inherited1,
            cores: 4,
            taskId: 'cowshed:leader1',
            env: {},
            withdrawn: pass1Abort.signal,
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
            runCompileMeasured: async (_env, fixtureDir) => {
              passCompiles += 1;
              leader1Entered.resolve();
              await releaseLeader1.promise;
              writeBundle(fixtureDir);
              return { exitCode: 0, peakBytes: 2 * GIB };
            },
          }),
        );
        await Promise.race([
          leader1Entered.promise,
          leader1.then((o) => {
            throw new Error(`leader1 settled early: ${JSON.stringify(o)}`);
          }),
        ]);
        const mkPassFollower = (idx: number, onSub: () => void) =>
          trackPass1(
            precompileNativeTestOnce({
              cwd: store,
              workspaceRoot: store,
              workspaceDataDir: store,
              cargoArgs: ['-p', 'cowshed-orderly-pass'],
              fixtureCommand: 'true',
              fixtureTimeoutMs: 60_000,
              storeDir: store,
              inherited: inherited1,
              cores: 4,
              taskId: `cowshed:follower-${idx}`,
              env: {},
              appendStderr: () => {},
              readMemoryBytes: async () => 32 * GIB,
              onFollowerSubscribed: onSub,
              runCompileMeasured: async () => {
                passCompiles += 1;
                return { exitCode: 0, peakBytes: 2 * GIB };
              },
            }),
          );
        const follower1a = mkPassFollower(1, () => f1Sub.resolve());
        const follower1b = mkPassFollower(2, () => f2Sub.resolve());
        await Promise.all([
          Promise.race([
            f1Sub.promise,
            follower1a.then((o) => {
              throw new Error(`follower1a settled before subscribing: ${JSON.stringify(o)}`);
            }),
          ]),
          Promise.race([
            f2Sub.promise,
            follower1b.then((o) => {
              throw new Error(`follower1b settled before subscribing: ${JSON.stringify(o)}`);
            }),
          ]),
        ]);

        // Start orderly `pool.close()` while leader is still compiling; followers MUST receive the
        // terminal result AND keep `flightDir` intact across `pool.close()` until they finish
        // materializing into their own private fixture directories and release their reader leases!
        let close1Settled = false;
        const close1 = made1.pool.close().then((res) => {
          close1Settled = true;
          return res;
        });
        releaseLeader1.resolve();
        const [outL1, outF1a, outF1b] = await Promise.all([leader1, follower1a, follower1b]);
        expect(passCompiles).toBe(1);
        expect(outL1.kind).toBe('compiled');
        expect(outF1a.kind).toBe('waited');
        expect(outF1b.kind).toBe('waited');
        if (outL1.kind !== 'compiled' || outF1a.kind !== 'waited' || outF1b.kind !== 'waited') return;

        // Release leader + second follower; pause first follower BEFORE materializing to prove
        // `pool.close()` waits for active reader handoff instead of deleting `flightDir` early!
        await outL1.releaseArtifacts();
        await outF1b.releaseArtifacts();
        // Synchronize deterministically on `closing === true`: a new request against `inherited1`
        // observes pool absence immediately while `close1` is still waiting on `outF1a`'s reader lease!
        const probeAfterClose = await trackPass1(
          precompileNativeTestOnce({
            cwd: store,
            workspaceRoot: store,
            workspaceDataDir: store,
            cargoArgs: ['-p', 'cowshed-after-close-probe'],
            fixtureCommand: 'true',
            fixtureTimeoutMs: 60_000,
            storeDir: store,
            inherited: inherited1,
            cores: 4,
            taskId: 'cowshed:probe',
            env: {},
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
          }),
        );
        expect(probeAfterClose.kind === 'failed' || probeAfterClose.kind === 'absent').toBe(true);
        expect(close1Settled).toBe(false);

        const privateMatDir = join(store, 'materialized-follower-1a');
        mkdirSync(privateMatDir, { recursive: true });
        await materializePrivateFixtureDir(outF1a.fixtureArtifactsDir, privateMatDir);
        expect(existsSync(join(privateMatDir, 'binaries-metadata.json'))).toBe(true);
        expect(existsSync(join(privateMatDir, 'cargo-metadata.json'))).toBe(true);
        await outF1a.releaseArtifacts();

        expect(await close1).toEqual({ ok: true });
        expect(existsSync(outL1.fixtureArtifactsDir)).toBe(false);
        expect(existsSync(pool1Dir)).toBe(false);
        expect(readFileSync(join(unrelatedSibling, 'sentinel.txt'), 'utf8')).toBe('untouched\n');
      } finally {
        pass1Abort.abort();
        releaseLeader1.resolve();
        await Promise.allSettled(pass1Started);
        await Promise.allSettled(pass1Readers.map((r) => r()));
        await made1.pool.close();
        rmSync(unrelatedSibling, { recursive: true, force: true });
      }

      // 2) Failing flight across orderly `pool.close()` against the SAME `storeDir` with 1 leader + 2 followers:
      //    compileCount === 1, ALL 3 callers receive the EXACT same failure (exitCode 101), and 0 leftovers!
      const made2 = await createCpuPool(4, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
      expect(made2.ok).toBe(true);
      if (!made2.ok) return;
      const inherited2 = readInheritedCpuPool(made2.pool.environment);
      if (inherited2 === null) throw new Error('expected inherited pool');
      let failCompiles = 0;
      const leader2Entered = Promise.withResolvers<void>();
      const releaseLeader2 = Promise.withResolvers<void>();
      const f2aSub = Promise.withResolvers<void>();
      const f2bSub = Promise.withResolvers<void>();
      const pass2Readers: (() => Promise<void>)[] = [];
      const pass2Started: Promise<unknown>[] = [];
      const pass2Abort = new AbortController();
      const trackPass2 = <T extends Awaited<ReturnType<typeof precompileNativeTestOnce>>>(
        p: Promise<T>,
      ): Promise<T> => {
        const tracked = p.then((out) => {
          if (out.kind === 'compiled' || out.kind === 'waited' || out.kind === 'cached') {
            pass2Readers.push(out.releaseArtifacts);
          }
          return out;
        });
        pass2Started.push(tracked);
        return tracked;
      };

      try {
        const leader2 = trackPass2(
          precompileNativeTestOnce({
            cwd: store,
            workspaceRoot: store,
            workspaceDataDir: store,
            cargoArgs: ['-p', 'cowshed-orderly-fail'],
            fixtureCommand: 'false',
            fixtureTimeoutMs: 60_000,
            storeDir: store,
            inherited: inherited2,
            cores: 4,
            taskId: 'cowshed:leader2',
            env: {},
            withdrawn: pass2Abort.signal,
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
            runCompileMeasured: async () => {
              failCompiles += 1;
              leader2Entered.resolve();
              await releaseLeader2.promise;
              return { exitCode: 101, peakBytes: 2 * GIB };
            },
          }),
        );
        await Promise.race([
          leader2Entered.promise,
          leader2.then((o) => {
            throw new Error(`leader2 settled early: ${JSON.stringify(o)}`);
          }),
        ]);
        const mkFailFollower = (idx: number, onSub: () => void) =>
          trackPass2(
            precompileNativeTestOnce({
              cwd: store,
              workspaceRoot: store,
              workspaceDataDir: store,
              cargoArgs: ['-p', 'cowshed-orderly-fail'],
              fixtureCommand: 'false',
              fixtureTimeoutMs: 60_000,
              storeDir: store,
              inherited: inherited2,
              cores: 4,
              taskId: `cowshed:fail-follower-${idx}`,
              env: {},
              appendStderr: () => {},
              readMemoryBytes: async () => 32 * GIB,
              onFollowerSubscribed: onSub,
              runCompileMeasured: async () => {
                failCompiles += 1;
                return { exitCode: 0, peakBytes: 2 * GIB };
              },
            }),
          );
        const follower2a = mkFailFollower(1, () => f2aSub.resolve());
        const follower2b = mkFailFollower(2, () => f2bSub.resolve());
        await Promise.all([
          Promise.race([
            f2aSub.promise,
            follower2a.then((o) => {
              throw new Error(`follower2a settled before subscribing: ${JSON.stringify(o)}`);
            }),
          ]),
          Promise.race([
            f2bSub.promise,
            follower2b.then((o) => {
              throw new Error(`follower2b settled before subscribing: ${JSON.stringify(o)}`);
            }),
          ]),
        ]);

        const close2 = made2.pool.close();
        releaseLeader2.resolve();
        const [outL2, outF2a, outF2b] = await Promise.all([leader2, follower2a, follower2b]);
        // Assert failure outcomes BEFORE awaiting `close2` so an unexpected success (which acquires
        // reader leases!) is caught immediately instead of hanging `close2`!
        expect(failCompiles).toBe(1);
        expect(outL2).toMatchObject({ kind: 'failed', exitCode: 101 });
        expect(outF2a).toMatchObject({ kind: 'failed', exitCode: 101 });
        expect(outF2b).toMatchObject({ kind: 'failed', exitCode: 101 });
        expect(await close2).toEqual({ ok: true });
        expect(existsSync(dirname(inherited2.socket))).toBe(false);
      } finally {
        pass2Abort.abort();
        releaseLeader2.resolve();
        await Promise.allSettled(pass2Started);
        await Promise.allSettled(pass2Readers.map((r) => r()));
        await made2.pool.close();
      }

      // 2b) Teardown liveness proof using the shared `createFlightTestTracker`:
      //     (a) early follower refusal while leader succeeds,
      //     (b) unexpected-success assertion failure, AND
      //     (c) leader refusal BEFORE `runCompileMeasured` starts (so `entered` never resolves)
      //     MUST all surface the original failure promptly without hanging `pool.close()`!
      const runWithSafeTeardown = async (
        scenario: (args: {
          inherited: NonNullable<ReturnType<typeof readInheritedCpuPool>>;
          tracker: ReturnType<typeof createFlightTestTracker>;
          releaseLeader: { promise: Promise<void>; resolve: () => void };
          poolClose: () => Promise<{ ok: boolean }>;
        }) => Promise<void>,
      ): Promise<Error> => {
        const made = await createCpuPool(4, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
        if (!made.ok) throw new Error(made.error);
        const inh = readInheritedCpuPool(made.pool.environment);
        if (inh === null) throw new Error('expected inherited pool');
        const tracker = createFlightTestTracker();
        const releaseLeader = Promise.withResolvers<void>();
        tracker.registerLatch(() => releaseLeader.resolve());
        let caught: unknown;
        try {
          await scenario({
            inherited: inh,
            tracker,
            releaseLeader,
            poolClose: () => made.pool.close(),
          });
        } catch (error) {
          caught = error;
        } finally {
          await tracker.cleanup(made.pool);
        }
        if (!(caught instanceof Error)) {
          throw new Error(`expected scenario error, got ${String(caught)}`);
        }
        return caught;
      };

      const earlyFollowerErr = await runWithSafeTeardown(async ({ inherited, tracker, releaseLeader }) => {
        const entered = Promise.withResolvers<void>();
        const leader = tracker.track(
          precompileNativeTestOnce({
            cwd: store,
            workspaceRoot: store,
            workspaceDataDir: store,
            cargoArgs: ['-p', 'cowshed-teardown-early-follower'],
            fixtureCommand: 'true',
            fixtureTimeoutMs: 60_000,
            storeDir: store,
            inherited,
            cores: 4,
            taskId: 'cowshed:teardown-leader',
            env: {},
            withdrawn: tracker.signal,
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
            runCompileMeasured: async (_env, fixtureDir) => {
              entered.resolve();
              await releaseLeader.promise;
              writeBundle(fixtureDir);
              return { exitCode: 0, peakBytes: 1 * GIB };
            },
          }),
        );
        await tracker.awaitEntered(entered.promise, leader, 'earlyFollower leader');
        // Inject an early follower refusal (aborted signal) while the leader finishes and acquires a reader lease.
        const followerAbort = new AbortController();
        followerAbort.abort();
        const refusedFollower = await tracker.track(
          precompileNativeTestOnce({
            cwd: store,
            workspaceRoot: store,
            workspaceDataDir: store,
            cargoArgs: ['-p', 'cowshed-teardown-early-follower'],
            fixtureCommand: 'true',
            fixtureTimeoutMs: 60_000,
            storeDir: store,
            inherited,
            cores: 4,
            taskId: 'cowshed:teardown-follower',
            env: {},
            withdrawn: followerAbort.signal,
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
          }),
        );
        releaseLeader.resolve();
        await leader;
        if (refusedFollower.kind === 'failed') {
          throw new Error('injected-early-follower-refusal');
        }
      });
      expect(earlyFollowerErr.message).toBe('injected-early-follower-refusal');

      const unexpectedSuccessErr = await runWithSafeTeardown(
        async ({ inherited, tracker, releaseLeader, poolClose }) => {
          const entered = Promise.withResolvers<void>();
          const leader = tracker.track(
            precompileNativeTestOnce({
              cwd: store,
              workspaceRoot: store,
              workspaceDataDir: store,
              cargoArgs: ['-p', 'cowshed-teardown-unexpected-pass'],
              fixtureCommand: 'true',
              fixtureTimeoutMs: 60_000,
              storeDir: store,
              inherited,
              cores: 4,
              taskId: 'cowshed:teardown-unexpected-pass',
              env: {},
              withdrawn: tracker.signal,
              appendStderr: () => {},
              readMemoryBytes: async () => 32 * GIB,
              runCompileMeasured: async (_env, fixtureDir) => {
                entered.resolve();
                await releaseLeader.promise;
                writeBundle(fixtureDir);
                return { exitCode: 0, peakBytes: 1 * GIB };
              },
            }),
          );
          await tracker.awaitEntered(entered.promise, leader, 'unexpectedSuccess leader');
          void poolClose();
          releaseLeader.resolve();
          const out = await leader;
          // Checking outcome BEFORE awaiting `poolClose()` throws immediately; `finally` releases the
          // individually tracked reader so `pool.close()` resolves without hanging!
          if (out.kind !== 'failed') {
            throw new Error('injected-unexpected-success');
          }
        },
      );
      expect(unexpectedSuccessErr.message).toBe('injected-unexpected-success');

      const leaderRefusedBeforeStartErr = await runWithSafeTeardown(async ({ inherited, tracker }) => {
        const entered = Promise.withResolvers<void>();
        const preAborted = new AbortController();
        preAborted.abort();
        const leader = tracker.track(
          precompileNativeTestOnce({
            cwd: store,
            workspaceRoot: store,
            workspaceDataDir: store,
            cargoArgs: ['-p', 'cowshed-teardown-refused-before-start'],
            fixtureCommand: 'true',
            fixtureTimeoutMs: 60_000,
            storeDir: store,
            inherited,
            cores: 4,
            taskId: 'cowshed:teardown-pre-refused',
            env: {},
            withdrawn: preAborted.signal,
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
            runCompileMeasured: async () => {
              entered.resolve();
              return { exitCode: 0, peakBytes: 1 * GIB };
            },
          }),
        );
        // `entered` will NEVER resolve because the leader refused before `runCompileMeasured` ran;
        // `awaitEntered` MUST race against `leader` and surface the refusal immediately without hanging!
        await tracker.awaitEntered(entered.promise, leader, 'pre-refused leader');
      });
      expect(leaderRefusedBeforeStartErr.message).toContain('pre-refused leader settled before entering compile');

      const negativeUnexpectedPassErr = await runWithSafeTeardown(async ({ inherited, tracker }) => {
        // Negative validation case routed through `tracker.track(...)` that unexpectedly returns
        // `'compiled'` (acquiring a live reader lease): asserting `failed` throws immediately and
        // `tracker.cleanup(pool)` MUST release that reader before `pool.close()` without hanging!
        const out = await tracker.track(
          precompileNativeTestOnce({
            cwd: store,
            workspaceRoot: store,
            workspaceDataDir: store,
            cargoArgs: ['-p', 'cowshed-negative-unexpected-pass'],
            fixtureCommand: 'true',
            fixtureTimeoutMs: 60_000,
            storeDir: store,
            inherited,
            cores: 4,
            taskId: 'cowshed:negative-unexpected-pass',
            env: {},
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
            runCompileMeasured: async (_env, fixtureDir) => {
              writeBundle(fixtureDir);
              return { exitCode: 0, peakBytes: 1 * GIB };
            },
          }),
        );
        if (out.kind !== 'failed') {
          throw new Error(`injected-negative-unexpected-pass:${out.kind}`);
        }
      });
      expect(negativeUnexpectedPassErr.message).toBe('injected-negative-unexpected-pass:compiled');

      // 3) Contrast: explicit `AbortSignal` withdrawal MUST cancel cleanly instead of succeeding!
      const made3 = await createCpuPool(4, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
      expect(made3.ok).toBe(true);
      if (!made3.ok) return;
      const inherited3 = readInheritedCpuPool(made3.pool.environment);
      if (inherited3 === null) throw new Error('expected inherited pool');
      const tracker3 = createFlightTestTracker();
      try {
        const withdraw = new AbortController();
        withdraw.abort();
        const withdrawnOutcome = await tracker3.track(
          precompileNativeTestOnce({
            cwd: store,
            workspaceRoot: store,
            workspaceDataDir: store,
            cargoArgs: ['-p', 'cowshed-withdrawn-contrast'],
            fixtureCommand: 'true',
            fixtureTimeoutMs: 60_000,
            storeDir: store,
            inherited: inherited3,
            cores: 4,
            taskId: 'cowshed:withdrawn',
            env: {},
            withdrawn: withdraw.signal,
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
            runCompileMeasured: async () => ({ exitCode: 0, peakBytes: 2 * GIB }),
          }),
        );
        expect(withdrawnOutcome.kind).toBe('failed');
      } finally {
        await tracker3.cleanup(made3.pool);
      }
      expect(existsSync(dirname(inherited3.socket))).toBe(false);

      // 4) Spoofed `flightDir` from a malicious/mock server MUST NEVER cause the client to delete
      //    unrelated data on disk on either start or compile failure!
      const victimDir = join(store, 'victim-must-survive');
      mkdirSync(victimDir, { recursive: true });
      writeFileSync(join(victimDir, 'keep.txt'), 'precious-data\n');
      const spoofSockDir = await ownedSocketDirectory('spoof-flight-', 'p.sock');
      const spoofSocket = join(spoofSockDir, 'p.sock');
      const spoofServer = createServer((sock) => {
        let buf = '';
        sock.on('data', (chunk: Buffer) => {
          buf += chunk.toString('utf8');
          for (let nl = buf.indexOf('\n'); nl !== -1; nl = buf.indexOf('\n')) {
            const line = buf.slice(0, nl);
            buf = buf.slice(nl + 1);
            if (line.includes('"op":"join-flight"')) {
              sock.write(
                `${JSON.stringify({ ok: true, flight: 'leader', server: process.pid, flightDir: victimDir })}\n`,
              );
            } else if (line.includes('"op":"cpu-pool"')) {
              sock.write(`${JSON.stringify({ ok: true, lease: 'granted', tokens: 2 })}\n`);
            } else if (line.includes('"op":"complete-flight"')) {
              sock.end(`${JSON.stringify({ ok: true, flight: 'recorded' })}\n`);
            }
          }
        });
      });
      await new Promise<void>((done) => spoofServer.listen(spoofSocket, done));
      const spoofTracker = createFlightTestTracker();
      try {
        const spoofOut = await spoofTracker.track(
          precompileNativeTestOnce({
            cwd: store,
            workspaceRoot: store,
            workspaceDataDir: store,
            cargoArgs: ['-p', 'cowshed-spoof'],
            fixtureCommand: 'false',
            fixtureTimeoutMs: 60_000,
            storeDir: store,
            inherited: { socket: spoofSocket, tokens: 4 },
            cores: 4,
            taskId: 'cowshed:spoof',
            env: {},
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
            runCompileMeasured: async () => ({ exitCode: 42, peakBytes: 1 * GIB }),
          }),
        );
        expect(spoofOut.kind).toBe('failed');
        expect(readFileSync(join(victimDir, 'keep.txt'), 'utf8')).toBe('precious-data\n');
      } finally {
        await spoofTracker.cleanup({ close: () => new Promise<void>((done) => spoofServer.close(() => done())) });
        rmSync(spoofSockDir, { recursive: true, force: true });
      }

      // 5) Real `runBoundedExec` end-to-end across `pool.close()` with 1 leader + 1 follower:
      //    ONE compile, BOTH main commands exit 0 with materialized fixtures, and pool closes cleanly!
      const e2eStore = mkdtempSync(join(tmpdir(), 'smoo-e2e-shutdown-'));
      const fakeBin = join(e2eStore, 'bin');
      mkdirSync(fakeBin, { recursive: true });
      writeFileSync(
        join(e2eStore, 'Cargo.toml'),
        '[package]\nname = "e2e-shutdown-crate"\nversion = "0.1.0"\nedition = "2021"\n',
      );
      const e2ePool = await createCpuPool(4, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
      expect(e2ePool.ok).toBe(true);
      if (!e2ePool.ok) return;
      const e2eInherited = readInheritedCpuPool(e2ePool.pool.environment);
      if (e2eInherited === null) throw new Error('expected inherited pool');
      const e2ePoolDir = dirname(e2eInherited.socket);
      const gateDir = await ownedSocketDirectory('e2e-gate-', 'g.sock');
      const gateSocket = join(gateDir, 'g.sock');
      const proxyDir = await ownedSocketDirectory('e2e-proxy-', 'p.sock');
      const proxySocket = join(proxyDir, 'p.sock');
      const leaderInFixture = Promise.withResolvers<Socket>();
      const followerSubscribed = Promise.withResolvers<void>();
      const gateServer = createServer((sock) => {
        leaderInFixture.resolve(sock);
      });
      let proxyClosing = false;
      const proxySockets = new Set<Socket>();
      const proxyServer = createServer((client) => {
        if (proxyClosing) {
          client.destroy();
          return;
        }
        proxySockets.add(client);
        client.on('close', () => proxySockets.delete(client));
        const upstream = connect(e2eInherited.socket);
        proxySockets.add(upstream);
        upstream.on('close', () => proxySockets.delete(upstream));
        client.on('data', (c) => {
          if (upstream.writable) upstream.write(c);
        });
        let upBuf = '';
        upstream.on('data', (c) => {
          upBuf += c.toString('utf8');
          if (upBuf.includes('"flight":"follower"')) {
            followerSubscribed.resolve();
          }
          if (client.writable) client.write(c);
        });
        upstream.on('error', () => client.destroy());
        client.on('error', () => upstream.destroy());
        upstream.on('close', () => client.end());
        client.on('close', () => upstream.end());
      });
      await new Promise<void>((done) => gateServer.listen(gateSocket, done));
      await new Promise<void>((done) => proxyServer.listen(proxySocket, done));
      const compilesLog = join(e2eStore, 'compiles.log');
      const targetDir = join(e2eStore, 'target');
      const fakeMeta = JSON.stringify({
        packages: [
          {
            id: 'e2e-shutdown-crate#0.1.0',
            name: 'e2e-shutdown-crate',
            manifest_path: join(e2eStore, 'Cargo.toml'),
            targets: [{ kind: ['lib'] }],
          },
        ],
        workspace_members: ['e2e-shutdown-crate#0.1.0'],
        workspace_root: e2eStore,
        build_directory: targetDir,
        target_directory: targetDir,
      });
      const fakeBins = JSON.stringify({
        'rust-build-meta': { 'target-directory': targetDir },
        'rust-binaries': {},
      });
      const waitGateJs = `const net=require('node:net');const s=net.connect(${JSON.stringify(gateSocket)});s.on('close',()=>process.exit(0));`;
      writeFileSync(
        join(fakeBin, 'cargo'),
        [
          '#!/bin/sh',
          'set -eu',
          'if [ "${2:-}" = "metadata" ]; then',
          "  cat <<'EOF'",
          fakeMeta,
          'EOF',
          '  exit 0',
          'fi',
          'if [ "${2:-}" = "nextest" ] && [ "${3:-}" = "list" ]; then',
          `  node -e ${JSON.stringify(waitGateJs)}`,
          `  printf 'compiled\\n' >> ${JSON.stringify(compilesLog)}`,
          "  cat <<'EOF'",
          fakeBins,
          'EOF',
          '  exit 0',
          'fi',
          'exit 0',
        ].join('\n'),
        { mode: 0o755 },
      );
      const savedMbx = process.env.COWSHED_MBX_SOCKET;
      const savedMbxScheduler = process.env.MBX_SCHEDULER;
      delete process.env.COWSHED_MBX_SOCKET;
      delete process.env.MBX_SCHEDULER;
      let gateSock: Socket | null = null;
      try {
        const makeExec = (shard: number) =>
          runBoundedExec(
            {
              command: `test -f "$BOUNDED_EXEC_FIXTURE_DIR/binaries-metadata.json" && echo "MAIN_OK_${shard}"`,
              cwd: e2eStore,
              env: { PATH: `${fakeBin}:${process.env.PATH ?? ''}` },
              timeoutMs: 30_000,
              nativeTest: { cargoArgs: ['-p', 'e2e-shutdown-crate'] },
            },
            {
              root: e2eStore,
              record: {
                task: { id: `e2e:test-shard${shard}`, hash: null },
                directory: join(e2eStore, `rec-${shard}`),
              },
            },
            createProcessTreeKiller(),
            null,
            { socket: proxySocket, tokens: 4 },
          );
        const execLeader = makeExec(1);
        gateSock = await Promise.race([
          leaderInFixture.promise,
          execLeader.then((r) => {
            throw new Error(`leader finished before entering fixture: ${r.terminalOutput}`);
          }),
        ]);
        const execFollower = makeExec(2);
        await Promise.race([
          followerSubscribed.promise,
          execFollower.then((r) => {
            throw new Error(`follower finished before subscribing: ${r.terminalOutput}`);
          }),
        ]);

        // Close the pool while leader is compiling and follower is waiting; verify the REAL pool
        // socket stops listening immediately (`cause: 'absent'`, never accept-then-destroy)!
        const closeE2e = e2ePool.pool.close();
        const directProbe = await takeParentCpuTokens(e2eInherited, 1, null);
        expect(directProbe.granted).toBe(false);
        if (!directProbe.granted) {
          expect(directProbe.cause).toBe('absent');
        }
        proxyClosing = true;
        proxyServer.close();
        rmSync(proxySocket, { force: true });
        // Release leader's fixture compile; both leader & follower must materialize and run main to exit 0!
        gateSock.end();
        const [resLeader, resFollower] = await Promise.all([execLeader, execFollower]);
        expect(resLeader.success, resLeader.terminalOutput).toBe(true);
        expect(resFollower.success, resFollower.terminalOutput).toBe(true);
        expect(resLeader.terminalOutput).toContain('MAIN_OK_1');
        expect(resFollower.terminalOutput).toContain('MAIN_OK_2');
        expect(readFileSync(compilesLog, 'utf8').trim().split('\n')).toHaveLength(1);
        expect(await closeE2e).toEqual({ ok: true });
        expect(existsSync(e2ePoolDir)).toBe(false);
      } finally {
        if (savedMbx !== undefined) process.env.COWSHED_MBX_SOCKET = savedMbx;
        if (savedMbxScheduler !== undefined) process.env.MBX_SCHEDULER = savedMbxScheduler;
        gateSock?.destroy();
        for (const s of proxySockets) s.destroy();
        await new Promise<void>((done) => gateServer.close(() => done()));
        await new Promise<void>((done) => proxyServer.close(() => done()));
        await e2ePool.pool.close();
        rmSync(gateDir, { recursive: true, force: true });
        rmSync(proxyDir, { recursive: true, force: true });
        rmSync(e2eStore, { recursive: true, force: true });
      }
    } finally {
      rmSync(store, { recursive: true, force: true });
    }
  });

  it('preserves BOTH peak widths across reversed flights, concurrent symlink aliases, and concurrent child processes', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-history-merge-'));
    const verdictDir = join(store, 'verdict');
    const made = await createCpuPool(12, new Promise<void>(() => {}), { bytes: 64 * GIB, source: 'test' });
    expect(made.ok).toBe(true);
    if (!made.ok) return;
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    const firstEntered = Promise.withResolvers<void>();
    const releaseFirst = Promise.withResolvers<void>();
    const secondEntered = Promise.withResolvers<void>();
    try {
      const flightA = runMeasuredCompile({
        label: 'shared-cost:A',
        workload: 'rust-precompile',
        demandJobs: 4,
        cwd: store,
        env: {},
        inherited,
        lockIds: ['cargo:disjoint-a'],
        timeoutMs: 30_000,
        verdictDirectory: verdictDir,
        appendStderr: () => {},
        readMemoryBytes: async () => 64 * GIB,
        spawnTarget: () => ({ file: '/bin/sh', args: ['-c', 'true'] }),
        runCustom: async () => {
          firstEntered.resolve();
          await releaseFirst.promise;
          return { exitCode: 0, peakBytes: 4 * GIB, peakSource: 'tree' };
        },
      });
      await Promise.race([
        firstEntered.promise,
        flightA.then((r) => {
          throw new Error(`flightA settled before entering runCustom: ${JSON.stringify(r)}`);
        }),
      ]);

      const flightB = runMeasuredCompile({
        label: 'shared-cost:B',
        workload: 'rust-precompile',
        demandJobs: 8,
        cwd: store,
        env: {},
        inherited,
        lockIds: ['cargo:disjoint-b'],
        timeoutMs: 30_000,
        verdictDirectory: verdictDir,
        appendStderr: () => {},
        readMemoryBytes: async () => 64 * GIB,
        spawnTarget: () => ({ file: '/bin/sh', args: ['-c', 'true'] }),
        runCustom: async () => {
          secondEntered.resolve();
          return { exitCode: 0, peakBytes: 7 * GIB, peakSource: 'tree' };
        },
      });
      await Promise.race([
        secondEntered.promise,
        flightB.then((r) => {
          throw new Error(`flightB settled before entering runCustom: ${JSON.stringify(r)}`);
        }),
      ]);
      const resB = await flightB;
      expect(resB.ok).toBe(true);

      releaseFirst.resolve();
      const resA = await flightA;
      expect(resA.ok).toBe(true);

      const finalPeak = await readLastPeak(verdictDir);
      expect(finalPeak.ok).toBe(true);
      if (finalPeak.ok) {
        const widths = finalPeak.history.map((obs) => ({ jobs: obs.jobs, peakBytes: obs.peakBytes }));
        // B (8 jobs) finished first and wrote disk; A (4 jobs) finished second and merged on top of B.
        expect(widths).toEqual([
          { jobs: 8, peakBytes: 7 * GIB },
          { jobs: 4, peakBytes: 4 * GIB },
        ]);
      }

      // (a) Concurrent in-process updates via two symlink aliases of the same verdict directory MUST
      //     canonicalize to ONE physical queue (zero deadlock, both widths preserved!).
      const aliasDir = join(store, 'verdict-real');
      const linkA = join(store, 'verdict-link-a');
      const linkB = join(store, 'verdict-link-b');
      mkdirSync(aliasDir, { recursive: true });
      symlinkSync(aliasDir, linkA);
      symlinkSync(aliasDir, linkB);
      await Promise.all([
        updateRecord(linkA, (current) => ({
          task: 'alias:test',
          hash: null,
          verdict: { outcome: 'passed', tests: [] },
          peakBytes: 2 * GIB,
          peakParallelism: 2,
          peakHistory: recordPeakObservation(
            current?.peakHistory ?? [],
            {
              jobs: 2,
              peakBytes: 2 * GIB,
              source: 'tree',
              enforcedJobs: true,
            },
            true,
          ),
        })),
        updateRecord(linkB, (current) => ({
          task: 'alias:test',
          hash: null,
          verdict: { outcome: 'passed', tests: [] },
          peakBytes: 6 * GIB,
          peakParallelism: 6,
          peakHistory: recordPeakObservation(
            current?.peakHistory ?? [],
            {
              jobs: 6,
              peakBytes: 6 * GIB,
              source: 'tree',
              enforcedJobs: true,
            },
            true,
          ),
        })),
      ]);
      const aliasPeak = await readLastPeak(aliasDir);
      expect(aliasPeak.ok).toBe(true);
      if (aliasPeak.ok) {
        expect(aliasPeak.history.map((o) => o.jobs).sort((a, b) => a - b)).toEqual([2, 6]);
      }

      // (b) Concurrent cross-process updates to the same verdict directory via `FileLock` MUST
      //     preserve all widths without lost updates!
      const crossDir = join(store, 'verdict-cross-proc');
      mkdirSync(crossDir, { recursive: true });
      const verdictWriterMod = fileURLToPath(
        new URL('../../../dist/executors/bounded-exec/verdict-writer.js', import.meta.url),
      );
      const poolAdmMod = fileURLToPath(
        new URL('../../../dist/executors/bounded-exec/pool-admission.js', import.meta.url),
      );
      const runChildUpdate = (jobs: number, peakBytes: number): Promise<number> =>
        new Promise((done, reject) => {
          const code = `
            import { updateRecord } from ${JSON.stringify(verdictWriterMod)};
            import { recordPeakObservation } from ${JSON.stringify(poolAdmMod)};
            for (let i = 0; i < 4; i += 1) {
              await updateRecord(${JSON.stringify(crossDir)}, (cur) => ({
                task: 'cross:test',
                hash: null,
                verdict: { outcome: 'passed', tests: [] },
                peakBytes: ${peakBytes},
                peakParallelism: ${jobs},
                peakHistory: recordPeakObservation(
                  cur?.peakHistory ?? [],
                  {
                    jobs: ${jobs},
                    peakBytes: ${peakBytes},
                    source: 'tree',
                    enforcedJobs: true,
                  },
                  true,
                ),
              }));
            }
          `;
          const child = spawn(process.execPath, ['-e', code], { cwd: store, stdio: ['ignore', 'ignore', 'pipe'] });
          let errText = '';
          child.stderr?.setEncoding('utf8');
          child.stderr?.on('data', (c: string) => {
            errText += c;
          });
          child.on('error', reject);
          child.on('close', (status) => {
            if (status !== 0) reject(new Error(`child update failed (${status}): ${errText}`));
            else done(status);
          });
        });
      await Promise.all([runChildUpdate(3, 3 * GIB), runChildUpdate(5, 5 * GIB)]);
      const crossPeak = await readLastPeak(crossDir);
      expect(crossPeak.ok).toBe(true);
      if (crossPeak.ok) {
        expect(crossPeak.history.map((o) => o.jobs).sort((a, b) => a - b)).toEqual([3, 5]);
      }
    } finally {
      releaseFirst.resolve();
      await made.pool.close();
      rmSync(store, { recursive: true, force: true });
    }
  });

  it('fails an exit-0 supervised lock-bearing command on refused supervisor retirement, taints locks, and leaves peakHistory unchanged', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-supervised-retire-refusal-'));
    const recordDir = join(store, 'verdict');
    mkdirSync(join(store, 'node_modules', '.bin'), { recursive: true });
    writeFileSync(join(store, 'Cargo.toml'), '[workspace]\nmembers = []\n');
    writeFileSync(join(store, 'node_modules', '.bin', 'napi'), '#!/bin/sh\nexit 0\n', { mode: 0o755 });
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
    try {
      const res = await runBoundedExec(
        { command: './node_modules/.bin/napi build --release', cwd: store, timeoutMs: 30_000 },
        { root: store, record: { task: { id: 'addon:napi-arm64-macos', hash: 'h1' }, directory: recordDir } },
        createProcessTreeKiller(),
        null,
        inherited,
        undefined,
        {
          rootArgv: (cmd) => ({
            file: '/bin/sh',
            args: [
              '-c',
              `printf '{"kind":"admitted","handle":{"id":"h-refused"}}\\n' >&4; exec /bin/sh -c ${JSON.stringify(cmd)}`,
            ],
          }),
          retire: async () => ({ kind: 'refused', reason: 'foldUnavailable' }),
        },
      );
      expect(res.success).toBe(false);
      const next = await takeParentCpuTokens(inherited, 1, null, { lockIds: [...expectedLocks] });
      expect(next.granted).toBe(false);
      if (!next.granted) {
        expect(next.code).toBe('lock-tainted');
      }
      const recorded = await readLastPeak(recordDir);
      expect(recorded.ok).toBe(true);
      if (recorded.ok) {
        expect(recorded.history).toEqual([]);
      }
    } finally {
      await made.pool.close();
      rmSync(store, { recursive: true, force: true });
    }
  });

  it('handles overlapping timeout expiry followed by SIGTERM during grace via one memoized escalation before releasing Cargo locks', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-overlap-stop-'));
    mkdirSync(join(store, 'node_modules', '.bin'), { recursive: true });
    writeFileSync(join(store, 'Cargo.toml'), '[workspace]\nmembers = []\n');
    writeFileSync(
      join(store, 'node_modules', '.bin', 'napi'),
      `#!/bin/sh\ntrap '' TERM\n(trap '' TERM; exec sleep 3600) &\nprintf 'OVERLAP_DESC:%s\\n' "$!"\nwait\n`,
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
            timeoutMs: 250,
            killAfterMs: 400,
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
      const timeoutStarted = Promise.withResolvers<void>();
      let stdoutBuf = '';
      let stderrBuf = '';
      holderProc.stdout?.setEncoding('utf8');
      holderProc.stdout?.on('data', (chunk: string) => {
        stdoutBuf += chunk;
        for (const line of stdoutBuf.split('\n')) {
          if (line.startsWith('OVERLAP_DESC:')) {
            ready.resolve(Number(line.slice('OVERLAP_DESC:'.length).trim()));
          }
        }
      });
      holderProc.stderr?.setEncoding('utf8');
      holderProc.stderr?.on('data', (chunk: string) => {
        stderrBuf += chunk;
        // Wait specifically for timeout expiry to begin the `killAfterMs` grace period.
        if (stderrBuf.includes('Command timed out after ')) {
          timeoutStarted.resolve();
        }
      });
      const holderExited = new Promise<void>((done) => holderProc?.once('close', () => done()));
      descendantPid = await Promise.race([
        ready.promise,
        holderExited.then(() => {
          throw new Error(`executor exited before spawning descendant: ${stderrBuf}`);
        }),
      ]);

      let descendantAliveWhenConflictingGranted = true;
      const conflictingQueued = Promise.withResolvers<void>();
      const conflictingGrant = holdLease(
        inherited.socket,
        { op: 'cpu-pool', version: 2, want: 1, task: 'conflicting-overlap', lockIds: [...expectedLocks] },
        'conflicting-overlap',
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
          throw new Error(`conflicting waiter settled before queueing: ${JSON.stringify(g)}`);
        }),
      ]);

      await Promise.race([
        timeoutStarted.promise,
        holderExited.then(() => {
          throw new Error(`holder exited before timeout expiry was observed: ${stderrBuf}`);
        }),
      ]);
      expect(holderProc.exitCode).toBeNull();
      holderProc.kill('SIGTERM');
      await holderExited;
      const next = await conflictingGrant;
      expect(next.granted).toBe(true);
      expect(descendantAliveWhenConflictingGranted).toBe(false);
      const forceKillLogs = stderrBuf.match(/Force-killing/g) ?? [];
      expect(forceKillLogs.length).toBe(1);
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

      // Workspace discovery reuses `cargo-workspace.ts`: handles explicit members, implicit in-tree
      // path-dependency members, `[workspace] exclude`, explicit `package.workspace`, and fails closed on ambiguity!
      const wsRoot = join(root, 'ws-rules');
      const appCrate = join(wsRoot, 'app');
      const implicitCrate = join(wsRoot, 'lib-implicit');
      const excludedCrate = join(wsRoot, 'excluded', 'standalone');
      const routedCrate = join(wsRoot, 'other', 'routed');
      const ambiguousCrate = join(wsRoot, 'unlisted', 'mystery');
      mkdirSync(appCrate, { recursive: true });
      mkdirSync(implicitCrate, { recursive: true });
      mkdirSync(excludedCrate, { recursive: true });
      mkdirSync(routedCrate, { recursive: true });
      mkdirSync(ambiguousCrate, { recursive: true });
      writeFileSync(join(wsRoot, 'Cargo.toml'), '[workspace]\nmembers = ["app"]\nexclude = ["excluded/*"]\n');
      writeFileSync(
        join(appCrate, 'Cargo.toml'),
        '[package]\nname = "app"\nversion = "0.1.0"\n[dependencies]\nlib-implicit = { path = "../lib-implicit" }\n',
      );
      writeFileSync(join(implicitCrate, 'Cargo.toml'), '[package]\nname = "lib-implicit"\nversion = "0.1.0"\n');
      writeFileSync(join(excludedCrate, 'Cargo.toml'), '[package]\nname = "standalone"\nversion = "0.1.0"\n');
      writeFileSync(
        join(routedCrate, 'Cargo.toml'),
        '[package]\nname = "routed"\nversion = "0.1.0"\nworkspace = "../.."\n',
      );
      writeFileSync(join(ambiguousCrate, 'Cargo.toml'), '[package]\nname = "mystery"\nversion = "0.1.0"\n');

      const wsRootDirs = resolveCargoDirectories(wsRoot, wsRoot, {});
      const implicitDirs = resolveCargoDirectories(implicitCrate, wsRoot, {});
      expect(implicitDirs.cargoRoot).toBe(wsRootDirs.cargoRoot);
      expect(implicitDirs.targetDirectory).toBe(wsRootDirs.targetDirectory);
      expect(
        deriveCargoLockIds({
          buildDirectory: implicitDirs.buildDirectory,
          targetDirectory: implicitDirs.targetDirectory,
          profileDir: 'debug',
        }),
      ).toEqual(
        deriveCargoLockIds({
          buildDirectory: wsRootDirs.buildDirectory,
          targetDirectory: wsRootDirs.targetDirectory,
          profileDir: 'debug',
        }),
      );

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

  it('serializes cancellation with launch in peak-waiter (delayed guard attach & stderr-holding descendant) and sends ZERO blind numeric PGID kills after affirmative waiter retirement', async () => {
    if (process.platform === 'win32') return;
    const root = mkdtempSync(join(tmpdir(), 'smoo-waiter-serial-cancel-'));
    const savedMbx = process.env.COWSHED_MBX_SOCKET;
    const savedMbxScheduler = process.env.MBX_SCHEDULER;
    delete process.env.COWSHED_MBX_SOCKET;
    delete process.env.MBX_SCHEDULER;
    try {
      writeFileSync(
        join(root, 'Cargo.toml'),
        '[package]\nname = "serial-cancel"\nversion = "0.1.0"\nedition = "2021"\n',
      );
      const made = await createCpuPool(4, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
      expect(made.ok).toBe(true);
      if (!made.ok) return;
      const inherited = readInheritedCpuPool(made.pool.environment);
      if (inherited === null) throw new Error('expected inherited pool');

      // (1) Cancellation while `attach-owner` is delayed at a proxy socket:
      //     `peak-waiter` MUST abort its pending `attach-owner` handshake immediately on SIGTERM,
      //     MUST NOT spawn the command, MUST emit affirmative `ownerRetired: { ok: true }`, and a
      //     conflicting lock request MUST then proceed cleanly with zero taint!
      const attachSaw = Promise.withResolvers<void>();
      const releaseAttach = Promise.withResolvers<void>();
      const proxyClientClosed = Promise.withResolvers<void>();
      let attachForwarded = false;
      const proxyDir = await ownedSocketDirectory('delay-attach-', 'p.sock');
      const proxySock = join(proxyDir, 'p.sock');
      const proxySockets = new Set<Socket>();
      const proxy = createServer((client) => {
        let isAttachClient = false;
        let clientClosed = false;
        proxySockets.add(client);
        client.on('close', () => {
          clientClosed = true;
          proxySockets.delete(client);
          if (isAttachClient) {
            proxyClientClosed.resolve();
          }
        });
        const upstream = connect(inherited.socket);
        proxySockets.add(upstream);
        upstream.on('close', () => proxySockets.delete(upstream));
        let buf = '';
        client.on('data', (chunk: Buffer) => {
          buf += chunk.toString('utf8');
          for (let nl = buf.indexOf('\n'); nl !== -1; nl = buf.indexOf('\n')) {
            const line = `${buf.slice(0, nl)}\n`;
            buf = buf.slice(nl + 1);
            if (line.includes('"op":"attach-owner"')) {
              isAttachClient = true;
              attachSaw.resolve();
              void releaseAttach.promise.then(() => {
                if (!clientClosed && upstream.writable) {
                  attachForwarded = true;
                  upstream.write(line);
                }
              });
            } else if (upstream.writable) {
              upstream.write(line);
            }
          }
        });
        upstream.on('data', (c) => {
          if (client.writable) client.write(c);
        });
        upstream.on('error', () => client.destroy());
        client.on('error', () => upstream.destroy());
        upstream.on('close', () => client.end());
        client.on('close', () => upstream.end());
      });
      await new Promise<void>((done) => proxy.listen(proxySock, done));

      const neverStartedSentinel = join(root, 'must-never-exist.txt');
      const delayAbort = new AbortController();
      try {
        const delayedCompile = runMeasuredCompile({
          label: 'serial-cancel:delayed-attach',
          workload: 'rust-precompile',
          demandJobs: 2,
          cwd: root,
          env: {},
          inherited: { socket: proxySock, tokens: 4 },
          lockIds: ['cargo:delayed-attach-lock'],
          verdictDirectory: join(root, 'verdict-delayed'),
          killAfterMs: 100,
          withdrawn: delayAbort.signal,
          appendStderr: () => {},
          readMemoryBytes: async () => 32 * GIB,
          spawnTarget: () => ({
            file: '/bin/sh',
            args: ['-c', `echo STARTED > ${JSON.stringify(neverStartedSentinel)}; exec sleep 3600`],
          }),
        });
        await Promise.race([
          attachSaw.promise,
          delayedCompile.then((r) => {
            throw new Error(`delayedCompile finished before attach-owner arrived: ${JSON.stringify(r)}`);
          }),
        ]);
        // Cancel BEFORE `attach-owner` is released!
        delayAbort.abort();
        // Wait for `peak-waiter` to receive SIGTERM and close its pending `attach-owner` socket
        // before releasing the proxy gate (deterministic, zero sleeps/timers).
        await proxyClientClosed.promise;
        releaseAttach.resolve();
        const delayedRes = await delayedCompile;
        expect(attachForwarded).toBe(false);
        expect(delayedRes.ok).toBe(false);
        expect(delayedRes.cancelled).toBe(true);
        expect(delayedRes.error ?? '').not.toContain('retire');
        expect(delayedRes.error ?? '').not.toContain('taint');
        expect(existsSync(neverStartedSentinel)).toBe(false);

        // Conflicting lock request MUST succeed cleanly (lock was NOT tainted or leaked!).
        const afterDelay = await takeParentCpuTokens(inherited, 1, null, {
          lockIds: ['cargo:delayed-attach-lock'],
        });
        expect(afterDelay.granted).toBe(true);
        if (afterDelay.granted) {
          afterDelay.release();
          await afterDelay.closed;
        }

        // (1b) Cancellation AFTER `cpu-pool` accepted `attach-owner` (`ownerAttached = true`) while
        //      its `{"ok":true,"owner":"attached"}` ack is delayed at the proxy:
        //      `peak-waiter` MUST send `owner-retired` (NOT raw `conn.destroy()`), MUST ignore the
        //      late `attached` ack, MUST NOT spawn the command, and `cpu-pool` MUST retire cleanly
        //      with ZERO lock taint!
        const ackHeld = Promise.withResolvers<void>();
        const ackClientSawRetired = Promise.withResolvers<void>();
        const ackProxyDir = await ownedSocketDirectory('delay-ack-', 'p.sock');
        const ackProxySock = join(ackProxyDir, 'p.sock');
        const ackProxySockets = new Set<Socket>();
        const ackProxy = createServer((client) => {
          let isAttachClient = false;
          let heldAckLine: string | null = null;
          let retiredSentToUpstream = false;
          ackProxySockets.add(client);
          client.on('close', () => ackProxySockets.delete(client));
          const upstream = connect(inherited.socket);
          ackProxySockets.add(upstream);
          upstream.on('close', () => ackProxySockets.delete(upstream));
          let clientBuf = '';
          let upstreamBuf = '';
          client.on('data', (chunk: Buffer) => {
            clientBuf += chunk.toString('utf8');
            for (let nl = clientBuf.indexOf('\n'); nl !== -1; nl = clientBuf.indexOf('\n')) {
              const line = `${clientBuf.slice(0, nl)}\n`;
              clientBuf = clientBuf.slice(nl + 1);
              if (line.includes('"op":"attach-owner"')) {
                isAttachClient = true;
              }
              if (isAttachClient && line.includes('"op":"owner-retired"')) {
                retiredSentToUpstream = true;
                ackClientSawRetired.resolve();
                // Also flush the held `attached` ack back to `peak-waiter` right before forwarding
                // `owner-retired` to verify `peak-waiter` ignores a late ack once cancelled.
                if (heldAckLine !== null && client.writable) {
                  client.write(heldAckLine);
                  heldAckLine = null;
                }
              }
              if (upstream.writable) {
                upstream.write(line);
              }
            }
          });
          upstream.on('data', (chunk: Buffer) => {
            if (!isAttachClient) {
              if (client.writable) client.write(chunk);
              return;
            }
            upstreamBuf += chunk.toString('utf8');
            for (let nl = upstreamBuf.indexOf('\n'); nl !== -1; nl = upstreamBuf.indexOf('\n')) {
              const line = `${upstreamBuf.slice(0, nl)}\n`;
              upstreamBuf = upstreamBuf.slice(nl + 1);
              if (!retiredSentToUpstream && line.includes('"owner":"attached"')) {
                heldAckLine = line;
                ackHeld.resolve();
              } else if (client.writable) {
                client.write(line);
              }
            }
          });
          upstream.on('error', () => client.destroy());
          client.on('error', () => upstream.destroy());
          upstream.on('close', () => client.end());
          client.on('close', () => upstream.end());
        });
        await new Promise<void>((done) => ackProxy.listen(ackProxySock, done));

        const neverStartedAckSentinel = join(root, 'must-never-exist-delayed-ack.txt');
        const delayedAckAbort = new AbortController();
        try {
          const delayedAckCompile = runMeasuredCompile({
            label: 'serial-cancel:delayed-ack',
            workload: 'rust-precompile',
            demandJobs: 2,
            cwd: root,
            env: {},
            inherited: { socket: ackProxySock, tokens: 4 },
            lockIds: ['cargo:delayed-ack-lock'],
            verdictDirectory: join(root, 'verdict-delayed-ack'),
            killAfterMs: 100,
            withdrawn: delayedAckAbort.signal,
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
            spawnTarget: () => ({
              file: '/bin/sh',
              args: ['-c', `echo STARTED > ${JSON.stringify(neverStartedAckSentinel)}; exec sleep 3600`],
            }),
          });
          await Promise.race([
            ackHeld.promise,
            delayedAckCompile.then((r) => {
              throw new Error(`delayedAckCompile finished before attach ack was held: ${JSON.stringify(r)}`);
            }),
          ]);
          // `cpu-pool` has ALREADY marked `ownerAttached = true`, while `peak-waiter` has not seen
          // `{"ok":true,"owner":"attached"}` yet. Cancel now!
          delayedAckAbort.abort();
          await ackClientSawRetired.promise;
          const delayedAckRes = await delayedAckCompile;
          expect(delayedAckRes.ok).toBe(false);
          expect(delayedAckRes.cancelled).toBe(true);
          expect(delayedAckRes.error ?? '').not.toContain('retire');
          expect(delayedAckRes.error ?? '').not.toContain('taint');
          expect(existsSync(neverStartedAckSentinel)).toBe(false);

          // Conflicting lock request MUST succeed cleanly (lock was NOT tainted by cancel during ack!).
          const afterDelayedAck = await takeParentCpuTokens(inherited, 1, null, {
            lockIds: ['cargo:delayed-ack-lock'],
          });
          expect(afterDelayedAck.granted).toBe(true);
          if (afterDelayedAck.granted) {
            afterDelayedAck.release();
            await afterDelayedAck.closed;
          }
        } finally {
          for (const s of ackProxySockets) s.destroy();
          await new Promise<void>((done) => ackProxy.close(() => done()));
          rmSync(ackProxyDir, { recursive: true, force: true });
        }

        // (2) Cancellation AFTER launch while command spawns a TERM-ignoring descendant that keeps
        //     `stderr` open: `peak-waiter` escalates `SIGTERM -> killAfterMs -> SIGKILL`, retires the
        //     descendant cleanly, closes stderr, and settles `owner-retired` without hanging!
        const readyGateDir = await ownedSocketDirectory('stderr-gate-', 'g.sock');
        const readyGateSock = join(readyGateDir, 'g.sock');
        const descReady = Promise.withResolvers<number>();
        const readyServer = createServer((sock) => {
          let sbuf = '';
          sock.on('data', (c) => {
            sbuf += c.toString('utf8');
            const m = /PID:(\d+)/.exec(sbuf);
            if (m !== null) {
              descReady.resolve(Number(m[1]));
              sock.end();
            }
          });
        });
        await new Promise<void>((done) => readyServer.listen(readyGateSock, done));
        const stderrAbort = new AbortController();
        try {
          const notifyScript = join(root, 'notify-desc.cjs');
          writeFileSync(
            notifyScript,
            `const net = require('node:net');\nconst s = net.connect(${JSON.stringify(readyGateSock)}, () => { s.end('PID:' + process.env.DESC_PID + '\\n'); });\n`,
          );
          const descScript = join(root, 'stderr-desc.sh');
          writeFileSync(
            descScript,
            `#!/bin/sh\ntrap '' TERM\nDESC_PID=$$ ${JSON.stringify(process.execPath)} ${JSON.stringify(notifyScript)}\nexec sleep 3600\n`,
            { mode: 0o755 },
          );
          const stderrCompile = runMeasuredCompile({
            label: 'serial-cancel:stderr-holder',
            workload: 'rust-precompile',
            demandJobs: 2,
            cwd: root,
            env: { PATH: process.env.PATH },
            inherited,
            lockIds: ['cargo:stderr-holder-lock'],
            verdictDirectory: join(root, 'verdict-stderr'),
            killAfterMs: 100,
            withdrawn: stderrAbort.signal,
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
            spawnTarget: () => ({
              file: '/bin/sh',
              args: [
                '-c',
                // Background descendant ignores SIGTERM and keeps stderr (fd 2) open!
                `${JSON.stringify(descScript)} & wait`,
              ],
            }),
          });
          const descPid = await Promise.race([
            descReady.promise,
            stderrCompile.then((r) => {
              throw new Error(`stderrCompile finished before descendant started: ${JSON.stringify(r)}`);
            }),
          ]);
          stderrAbort.abort();
          const stderrRes = await stderrCompile;
          expect(stderrRes.ok).toBe(false);
          expect(stderrRes.cancelled).toBe(true);
          expect(stderrRes.error ?? '').not.toContain('retire');
          expect(stderrRes.error ?? '').not.toContain('taint');
          let descAlive = true;
          try {
            process.kill(descPid, 0);
          } catch {
            descAlive = false;
          }
          expect(descAlive).toBe(false);

          const afterStderr = await takeParentCpuTokens(inherited, 1, null, {
            lockIds: ['cargo:stderr-holder-lock'],
          });
          expect(afterStderr.granted).toBe(true);
          if (afterStderr.granted) {
            afterStderr.release();
            await afterStderr.closed;
          }
        } finally {
          await new Promise<void>((done) => readyServer.close(() => done()));
          rmSync(readyGateDir, { recursive: true, force: true });
        }

        // (3) Clean exit-0 lock-bearing command via `runBoundedExec` (without a supervisor) MUST
        //     consume `peak-waiter`'s affirmative `ownerRetired: { ok: true }` verdict and send
        //     ZERO blind numeric `killer.kill` signals after waiter retirement!
        const realKiller = createProcessTreeKiller();
        const killCalls: { pid: number; signal: NodeJS.Signals }[] = [];
        const spyKiller = {
          kill: (pid: number, signal: NodeJS.Signals): Promise<void> => {
            killCalls.push({ pid, signal });
            return realKiller.kill(pid, signal);
          },
        };
        const fakeBin = join(root, 'bin');
        mkdirSync(fakeBin, { recursive: true });
        writeFileSync(join(fakeBin, 'napi'), '#!/bin/sh\nexit 0\n', { mode: 0o755 });
        const cleanResult = await runBoundedExec(
          {
            command: `${join(fakeBin, 'napi')} build --platform --release`,
            cwd: root,
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          },
          {
            root,
            record: { task: { id: 'addon:clean-no-blind-kill', hash: null }, directory: join(root, 'rec-clean') },
          },
          spyKiller,
          null,
          inherited,
        );
        expect(cleanResult.success).toBe(true);
        expect(killCalls).toEqual([]);

        // (4) `parseWaiterKillAfterMs` honors values > 30_000ms verbatim (no arbitrary 30s cap!).
        expect(parseWaiterKillAfterMs('45000')).toBe(45_000);
        expect(parseWaiterKillAfterMs('120000')).toBe(120_000);
        expect(parseWaiterKillAfterMs('0')).toBe(0);
        expect(parseWaiterKillAfterMs(undefined)).toBe(2_000);
        expect(parseWaiterKillAfterMs('-5')).toBe(2_000);
        expect(parseWaiterKillAfterMs('not-a-number')).toBe(2_000);

        // (5) Independently SIGTERM-killed guarded child (NOT executor cancellation): `peak-waiter`
        //     MUST remove its exact installed SIGTERM handler and re-raise SIGTERM so the parent
        //     observes `signal: 'SIGTERM'` (not a numeric exit code)!
        const selfSigtermRes = await runMeasuredCompile({
          label: 'serial-cancel:child-self-sigterm',
          workload: 'rust-precompile',
          demandJobs: 2,
          cwd: root,
          env: { PATH: process.env.PATH },
          inherited,
          lockIds: ['cargo:child-self-sigterm-lock'],
          verdictDirectory: join(root, 'verdict-self-sigterm'),
          appendStderr: () => {},
          readMemoryBytes: async () => 32 * GIB,
          spawnTarget: () => ({
            file: '/bin/sh',
            args: ['-c', 'kill -TERM $$'],
          }),
        });
        expect(selfSigtermRes.ok).toBe(false);
        expect(selfSigtermRes.signal).toBe('SIGTERM');

        // Helper for complete newline-delimited socket record parsing (never matching partial chunks!).
        const attachLineReader = (sock: Socket, onLine: (line: string) => void): void => {
          let buf = '';
          sock.on('data', (chunk: Buffer) => {
            buf += chunk.toString('utf8');
            for (let nl = buf.indexOf('\n'); nl !== -1; nl = buf.indexOf('\n')) {
              const line = buf.slice(0, nl).trim();
              buf = buf.slice(nl + 1);
              if (line.length > 0) onLine(line);
            }
          });
        };
        // Helper to release socket-gated writer processes cleanly without blind numeric SIGKILL.
        const createSocketReleaseTracker = () => {
          const sockets = new Set<Socket>();
          const closed: Promise<void>[] = [];
          const track = (sock: Socket): void => {
            sockets.add(sock);
            closed.push(
              new Promise<void>((done) => {
                sock.once('close', () => {
                  sockets.delete(sock);
                  done();
                });
              }),
            );
          };
          const releaseAll = async (): Promise<void> => {
            for (const sock of sockets) sock.end();
            await Promise.allSettled(closed);
          };
          return { track, releaseAll };
        };

        // (6) Waiter exits WITHOUT a positive `ownerRetired` report (killed with SIGKILL) while a
        //     detached test-controlled writer (ZERO sleeps!) STILL keeps `stderr` open:
        //     `runMeasuredCompile` MUST observe `exit` independently of stdio `close`, settle
        //     promptly while the writer is STILL ALIVE, taint the lock (refusing a queued
        //     conflicting grant with `lock-tainted`), and send ZERO post-exit signals to the waiter!
        const orphanGateDir = await ownedSocketDirectory('orphan-stderr-', 'g.sock');
        const orphanGateSock = join(orphanGateDir, 'g.sock');
        const orphanReady = Promise.withResolvers<{ waiterPid: number; orphanPid: number }>();
        const childReady = Promise.withResolvers<number>();
        const orphanTracker = createSocketReleaseTracker();
        const orphanServer = createServer((sock) => {
          orphanTracker.track(sock);
          attachLineReader(sock, (line) => {
            const mOrphan = /^WAITER:(\d+):ORPHAN:(\d+)$/.exec(line);
            if (mOrphan !== null) {
              orphanReady.resolve({ waiterPid: Number(mOrphan[1]), orphanPid: Number(mOrphan[2]) });
            }
            const mChild = /^CHILD:(\d+)$/.exec(line);
            if (mChild !== null) {
              childReady.resolve(Number(mChild[1]));
            }
          });
        });
        await new Promise<void>((done) => orphanServer.listen(orphanGateSock, done));
        const postExitAbort = new AbortController();
        try {
          // Test-controlled writer: connects to `orphanGateSock`, announces PID, and blocks until the
          // test cleanly closes its socket in `finally` (ZERO sleeps!).
          const holdWriterScript = join(root, 'hold-stderr-writer.cjs');
          writeFileSync(
            holdWriterScript,
            [
              `const net = require('node:net');`,
              `const s = net.connect(${JSON.stringify(orphanGateSock)}, () => {`,
              `  s.write('WAITER:' + process.env.WAITER_PID + ':ORPHAN:' + process.pid + '\\n');`,
              `});`,
              `s.on('end', () => { s.end(); process.exit(0); });`,
              `s.on('close', () => process.exit(0));`,
              `s.on('error', () => process.exit(0));`,
            ].join('\n'),
          );
          const launchOrphanScript = join(root, 'launch-orphan-holder.cjs');
          writeFileSync(
            launchOrphanScript,
            [
              `const { spawn } = require('node:child_process');`,
              `const net = require('node:net');`,
              `const orphan = spawn(${JSON.stringify(process.execPath)}, [${JSON.stringify(holdWriterScript)}], {`,
              `  detached: true,`,
              `  stdio: ['ignore', 'ignore', 2],`,
              `  env: { ...process.env, WAITER_PID: process.env.WAITER_PID },`,
              `});`,
              `orphan.unref();`,
              `const cs = net.connect(${JSON.stringify(orphanGateSock)}, () => {`,
              `  cs.write('CHILD:' + process.pid + '\\n');`,
              `});`,
              `cs.on('end', () => { cs.end(); process.exit(0); });`,
              `cs.on('close', () => process.exit(0));`,
              `cs.on('error', () => process.exit(0));`,
            ].join('\n'),
          );
          const orphanCompile = runMeasuredCompile({
            label: 'serial-cancel:waiter-exit-open-stderr',
            workload: 'rust-precompile',
            demandJobs: 2,
            cwd: root,
            env: { PATH: process.env.PATH },
            inherited,
            lockIds: ['cargo:waiter-exit-open-stderr'],
            verdictDirectory: join(root, 'verdict-orphan-stderr'),
            withdrawn: postExitAbort.signal,
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
            spawnTarget: () => ({
              file: '/bin/sh',
              args: [
                '-c',
                `WAITER_PID=$PPID exec ${JSON.stringify(process.execPath)} ${JSON.stringify(launchOrphanScript)}`,
              ],
            }),
          });
          const [{ waiterPid, orphanPid }] = await Promise.race([
            Promise.all([orphanReady.promise, childReady.promise]),
            orphanCompile.then((r) => {
              throw new Error(`orphanCompile settled before orphan started: ${JSON.stringify(r)}`);
            }),
          ]);

          // Queue a conflicting grant on the same Cargo lock BEFORE killing `peak-waiter`.
          const conflictQueued = Promise.withResolvers<void>();
          const conflictWaiter = holdLease(
            inherited.socket,
            {
              op: 'cpu-pool',
              version: 2,
              want: 1,
              task: 'conflict-orphan-stderr',
              lockIds: ['cargo:waiter-exit-open-stderr'],
            },
            'conflict-orphan-stderr',
            new CpuLeaseWait(),
            () => conflictQueued.resolve(),
          );
          await Promise.race([
            conflictQueued.promise,
            conflictWaiter.then((g) => {
              throw new Error(`conflictWaiter settled before queueing: ${JSON.stringify(g)}`);
            }),
          ]);

          // Kill `peak-waiter` directly, THEN spy on `process.kill` to prove ZERO post-exit signals
          // are ever sent to the dead `waiterPid` or `-waiterPid`!
          process.kill(waiterPid, 'SIGKILL');
          const killSpy = spyOn(process, 'kill');
          try {
            const orphanRes = await orphanCompile;
            postExitAbort.abort();
            expect(orphanRes.ok).toBe(false);
            expect(orphanRes.error ?? '').toContain('owner-guard waiter exited without confirming retirement');
            const conflictRes = await conflictWaiter;
            expect(conflictRes.granted).toBe(false);
            if (!conflictRes.granted) {
              expect(conflictRes.code).toBe('lock-tainted');
            }
            const signalsToWaiter = killSpy.mock.calls.filter(([pid]) => pid === waiterPid || pid === -waiterPid);
            expect(signalsToWaiter).toEqual([]);
          } finally {
            killSpy.mockRestore();
          }
          // Assert the test-controlled writer is STILL ALIVE at the exact moment `orphanCompile` settled!
          let writerStillAlive = true;
          try {
            process.kill(orphanPid, 0);
          } catch {
            writerStillAlive = false;
          }
          expect(writerStillAlive).toBe(true);
        } finally {
          await orphanTracker.releaseAll();
          await new Promise<void>((done) => orphanServer.close(() => done()));
          rmSync(orphanGateDir, { recursive: true, force: true });
        }

        // (7) Zero-exit compile with NO pool/owner guard (`inherited: null`) and NO supervisor
        //     (`subtreeOwner: null`) whose detached writer holds `stderr` open on a test-controlled
        //     release socket: aborting SYNCHRONOUSLY inside `onProcessExit` MUST cut off open stdio
        //     with ZERO signals to BOTH positive `pid` AND negative `-pgid`, WITHOUT flushing
        //     truncated partial stdout, and WITHOUT training `peakHistory`!
        const noGuardGateDir = await ownedSocketDirectory('noguard-stderr-', 'g.sock');
        const noGuardGateSock = join(noGuardGateDir, 'g.sock');
        const noGuardWriterReady = Promise.withResolvers<number>();
        const noGuardTracker = createSocketReleaseTracker();
        const noGuardServer = createServer((sock) => {
          noGuardTracker.track(sock);
          attachLineReader(sock, (line) => {
            const m = /^WRITER:(\d+)$/.exec(line);
            if (m !== null) {
              noGuardWriterReady.resolve(Number(m[1]));
              sock.write('ACK\n');
            }
          });
        });
        await new Promise<void>((done) => noGuardServer.listen(noGuardGateSock, done));
        try {
          // Writer announces its PID, waits for server ACK (guaranteeing `noGuardWriterReady`
          // settled BEFORE launcher exits!), notifies launcher on stdout pipe, then holds stderr!
          const noGuardHolder = join(root, 'noguard-holder.cjs');
          writeFileSync(
            noGuardHolder,
            [
              `const net = require('node:net');`,
              `const s = net.connect(${JSON.stringify(noGuardGateSock)}, () => {`,
              `  s.write('WRITER:' + process.pid + '\\n');`,
              `});`,
              `let buf = '';`,
              `s.on('data', (c) => {`,
              `  buf += c.toString('utf8');`,
              `  if (buf.includes('ACK\\n')) process.stdout.write('READY\\n');`,
              `});`,
              `s.on('end', () => { s.end(); process.exit(0); });`,
              `s.on('close', () => process.exit(0));`,
              `s.on('error', () => process.exit(0));`,
            ].join('\n'),
          );
          const noGuardLauncher = join(root, 'noguard-launcher.cjs');
          writeFileSync(
            noGuardLauncher,
            [
              `const { spawn } = require('node:child_process');`,
              `const w = spawn(${JSON.stringify(process.execPath)}, [${JSON.stringify(noGuardHolder)}], {`,
              `  detached: true,`,
              `  stdio: ['ignore', 'pipe', 2],`,
              `});`,
              `w.unref();`,
              `let rbuf = '';`,
              `w.stdout.on('data', (c) => {`,
              `  rbuf += c.toString('utf8');`,
              `  if (rbuf.includes('READY\\n')) {`,
              `    w.stdout.destroy();`,
              `    process.stdout.write('TRUNCATED_PARTIAL_LINE');`,
              `    process.exit(0);`,
              `  }`,
              `});`,
            ].join('\n'),
          );
          const noGuardAbort = new AbortController();
          const noGuardStdoutLines: string[] = [];
          const noGuardVerdictDir = join(root, 'verdict-noguard-cutoff');
          let syncExitedWaiterPid: number | undefined;
          const syncKillSpy = spyOn(process, 'kill');
          let writerPid: number;
          try {
            const noGuardCompile = runMeasuredCompile({
              label: 'serial-cancel:noguard-open-stderr',
              workload: 'rust-precompile',
              demandJobs: 2,
              cwd: root,
              env: { PATH: process.env.PATH },
              inherited: null,
              subtreeOwner: null,
              verdictDirectory: noGuardVerdictDir,
              withdrawn: noGuardAbort.signal,
              appendStderr: () => {},
              readMemoryBytes: async () => 32 * GIB,
              onProcessExit: (pid) => {
                syncExitedWaiterPid = pid;
                // Abort SYNCHRONOUSLY inside `onProcessExit` (after writer-ready ACK, before `await exited` resumes)!
                noGuardAbort.abort();
              },
              spawnTarget: () => ({
                file: process.execPath,
                args: [noGuardLauncher],
                onStdoutLine: (line) => noGuardStdoutLines.push(line),
              }),
            });
            // Race writer readiness against early compile settlement so launch failure never hangs cleanup.
            writerPid = await Promise.race([
              noGuardWriterReady.promise,
              noGuardCompile.then((r) => {
                throw new Error(`noGuardCompile settled before writer readiness: ${JSON.stringify(r)}`);
              }),
            ]);
            const noGuardRes = await noGuardCompile;
            expect(noGuardRes.ok).toBe(false);
            expect(noGuardRes.cancelled).toBe(true);
            expect(noGuardRes.error ?? '').toContain('output stream remained open after process exit (cancelled)');
            // Truncated partial line MUST NOT be flushed on forced stdio cutoff!
            expect(noGuardStdoutLines).toEqual([]);
            expect(syncExitedWaiterPid).toBeDefined();
            if (syncExitedWaiterPid !== undefined) {
              const targetPid = syncExitedWaiterPid;
              const signalsToWaiterOrGroup = syncKillSpy.mock.calls.filter(
                ([pid]) => pid === targetPid || pid === -targetPid,
              );
              expect(signalsToWaiterOrGroup).toEqual([]);
            }
          } finally {
            syncKillSpy.mockRestore();
          }
          // Writer MUST STILL BE ALIVE at the exact moment `noGuardCompile` settled!
          let noGuardWriterAlive = true;
          try {
            process.kill(writerPid, 0);
          } catch {
            noGuardWriterAlive = false;
          }
          expect(noGuardWriterAlive).toBe(true);
          // ZERO peakHistory trained!
          const noGuardPeak = await readLastPeak(noGuardVerdictDir);
          expect(noGuardPeak.ok).toBe(true);
          if (noGuardPeak.ok) {
            expect(noGuardPeak.history).toEqual([]);
          }
        } finally {
          await noGuardTracker.releaseAll();
          await new Promise<void>((done) => noGuardServer.close(() => done()));
          rmSync(noGuardGateDir, { recursive: true, force: true });
        }

        // (8) Verified nonzero exit (`exit 2`): `runMeasuredCompile` MUST drain stdio through real
        //     EOF under the same bounded policy (even when a final diagnostic line arrives AFTER
        //     process exit before EOF!) and flush the final partial stdout diagnostic intact!
        const diagGateDir = await ownedSocketDirectory('nonzero-diag-', 'g.sock');
        const diagGateSock = join(diagGateDir, 'g.sock');
        const diagWriterReady = Promise.withResolvers<Socket>();
        const diagTracker = createSocketReleaseTracker();
        const diagServer = createServer((sock) => {
          diagTracker.track(sock);
          attachLineReader(sock, (line) => {
            if (line === 'DIAG_READY') diagWriterReady.resolve(sock);
          });
        });
        await new Promise<void>((done) => diagServer.listen(diagGateSock, done));
        try {
          const postExitWriter = join(root, 'nonzero-post-exit-writer.cjs');
          writeFileSync(
            postExitWriter,
            [
              `const net = require('node:net');`,
              `const s = net.connect(${JSON.stringify(diagGateSock)}, () => {`,
              `  s.write('DIAG_READY\\n');`,
              `});`,
              `s.on('end', () => {`,
              `  process.stderr.write('POST_EXIT_FINAL_STDERR_DIAGNOSTIC\\n');`,
              `  process.stdout.write('POST_EXIT_FINAL_STDOUT_DIAGNOSTIC');`,
              `  s.end();`,
              `  process.exit(0);`,
              `});`,
              `s.on('error', () => process.exit(0));`,
            ].join('\n'),
          );
          const nonzeroLauncher = join(root, 'nonzero-launcher.cjs');
          writeFileSync(
            nonzeroLauncher,
            [
              `const { spawn } = require('node:child_process');`,
              `const w = spawn(${JSON.stringify(process.execPath)}, [${JSON.stringify(postExitWriter)}], {`,
              `  detached: true,`,
              `  stdio: ['ignore', 1, 2],`,
              `});`,
              `w.unref();`,
              `process.stdout.write('FIRST_STDOUT_LINE\\n');`,
              `process.exit(2);`,
            ].join('\n'),
          );
          const nonzeroExited = Promise.withResolvers<void>();
          const nonzeroStdout: string[] = [];
          let nonzeroStderr = '';
          const nonzeroCompile = runMeasuredCompile({
            label: 'serial-cancel:verified-nonzero-eof',
            workload: 'rust-precompile',
            demandJobs: 2,
            cwd: root,
            env: { PATH: process.env.PATH },
            inherited: null,
            subtreeOwner: null,
            verdictDirectory: join(root, 'verdict-nonzero-eof'),
            appendStderr: (chunk) => {
              nonzeroStderr += chunk;
            },
            readMemoryBytes: async () => 32 * GIB,
            onProcessExit: () => nonzeroExited.resolve(),
            spawnTarget: () => ({
              file: process.execPath,
              args: [nonzeroLauncher],
              onStdoutLine: (line) => nonzeroStdout.push(line),
            }),
          });
          // Wait until BOTH the writer is connected AND the main waiter process has exited (`exit 2`),
          // THEN release the writer so its final diagnostic lines arrive AFTER process exit before EOF!
          const [diagSock] = await Promise.race([
            Promise.all([diagWriterReady.promise, nonzeroExited.promise]),
            nonzeroCompile.then((r) => {
              throw new Error(`nonzeroCompile settled before writer release: ${JSON.stringify(r)}`);
            }),
          ]);
          diagSock.end();
          const nonzeroRes = await nonzeroCompile;
          expect(nonzeroRes.ok).toBe(false);
          expect(nonzeroRes.exitCode).toBe(2);
          expect(nonzeroStdout).toEqual(['FIRST_STDOUT_LINE', 'POST_EXIT_FINAL_STDOUT_DIAGNOSTIC']);
          expect(nonzeroStderr).toContain('POST_EXIT_FINAL_STDERR_DIAGNOSTIC');
        } finally {
          await diagTracker.releaseAll();
          await new Promise<void>((done) => diagServer.close(() => done()));
          rmSync(diagGateDir, { recursive: true, force: true });
        }

        // (9) Deterministic deadline expiry via injected `scheduleTimeout` (ZERO real wall-clock
        //     250ms timer!) on the gated open-stderr fixture AFTER BOTH writer readiness AND
        //     `onProcessExit` have fired: MUST cut off open stdio with operational timeout failure
        //     while the writer is STILL ALIVE, send ZERO post-exit signals to positive `pid` or
        //     negative `-pgid`, clear the timer cleanly, and train ZERO `peakHistory`!
        const deadlineGateDir = await ownedSocketDirectory('deadline-stderr-', 'g.sock');
        const deadlineGateSock = join(deadlineGateDir, 'g.sock');
        const deadlineWriterReady = Promise.withResolvers<number>();
        const deadlineTracker = createSocketReleaseTracker();
        const deadlineServer = createServer((sock) => {
          deadlineTracker.track(sock);
          attachLineReader(sock, (line) => {
            const m = /^DEADLINE_WRITER:(\d+)$/.exec(line);
            if (m !== null) {
              deadlineWriterReady.resolve(Number(m[1]));
              sock.write('ACK\n');
            }
          });
        });
        await new Promise<void>((done) => deadlineServer.listen(deadlineGateSock, done));
        try {
          const deadlineHolder = join(root, 'deadline-holder.cjs');
          writeFileSync(
            deadlineHolder,
            [
              `const net = require('node:net');`,
              `const s = net.connect(${JSON.stringify(deadlineGateSock)}, () => {`,
              `  s.write('DEADLINE_WRITER:' + process.pid + '\\n');`,
              `});`,
              `let buf = '';`,
              `s.on('data', (c) => {`,
              `  buf += c.toString('utf8');`,
              `  if (buf.includes('ACK\\n')) process.stdout.write('READY\\n');`,
              `});`,
              `s.on('end', () => { s.end(); process.exit(0); });`,
              `s.on('close', () => process.exit(0));`,
              `s.on('error', () => process.exit(0));`,
            ].join('\n'),
          );
          const deadlineLauncher = join(root, 'deadline-launcher.cjs');
          writeFileSync(
            deadlineLauncher,
            [
              `const { spawn } = require('node:child_process');`,
              `const w = spawn(${JSON.stringify(process.execPath)}, [${JSON.stringify(deadlineHolder)}], {`,
              `  detached: true,`,
              `  stdio: ['ignore', 'pipe', 2],`,
              `});`,
              `w.unref();`,
              `let rbuf = '';`,
              `w.stdout.on('data', (c) => {`,
              `  rbuf += c.toString('utf8');`,
              `  if (rbuf.includes('READY\\n')) {`,
              `    w.stdout.destroy();`,
              `    process.exit(0);`,
              `  }`,
              `});`,
            ].join('\n'),
          );
          const deadlineVerdictDir = join(root, 'verdict-deadline-stderr');
          const deadlineExited = Promise.withResolvers<number | undefined>();
          const scheduledDeadline = Promise.withResolvers<() => void>();
          let deadlineTimerCleared = false;
          const deadlineCompile = runMeasuredCompile({
            label: 'serial-cancel:deadline-open-stderr',
            workload: 'rust-precompile',
            demandJobs: 2,
            cwd: root,
            env: { PATH: process.env.PATH },
            inherited: null,
            subtreeOwner: null,
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
            scheduleTimeout: (fn) => {
              scheduledDeadline.resolve(fn);
              return () => {
                deadlineTimerCleared = true;
              };
            },
            verdictDirectory: deadlineVerdictDir,
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
            onProcessExit: (pid) => deadlineExited.resolve(pid),
            spawnTarget: () => ({
              file: process.execPath,
              args: [deadlineLauncher],
            }),
          });
          // Race writer readiness + waiter exit + deadline registration against early compile settlement.
          const [deadlineWriterPid, deadlineWaiterPid, triggerDeadline] = await Promise.race([
            Promise.all([deadlineWriterReady.promise, deadlineExited.promise, scheduledDeadline.promise]),
            deadlineCompile.then((r) => {
              throw new Error(`deadlineCompile settled before writer+exit readiness: ${JSON.stringify(r)}`);
            }),
          ]);
          const deadlineKillSpy = spyOn(process, 'kill');
          try {
            // Fire the controlled deadline ONLY after BOTH writer readiness and waiter exit occurred!
            triggerDeadline();
            const deadlineRes = await deadlineCompile;
            expect(deadlineRes.ok).toBe(false);
            expect(deadlineRes.timedOut).toBe(true);
            expect(deadlineTimerCleared).toBe(true);
            expect(deadlineRes.error ?? '').toContain('output stream remained open after process exit (timed out');
            expect(deadlineWaiterPid).toBeDefined();
            if (deadlineWaiterPid !== undefined) {
              const signalsToWaiterOrGroup = deadlineKillSpy.mock.calls.filter(
                ([pid]) => pid === deadlineWaiterPid || pid === -deadlineWaiterPid,
              );
              expect(signalsToWaiterOrGroup).toEqual([]);
            }
          } finally {
            deadlineKillSpy.mockRestore();
          }
          let deadlineWriterAlive = true;
          try {
            process.kill(deadlineWriterPid, 0);
          } catch {
            deadlineWriterAlive = false;
          }
          expect(deadlineWriterAlive).toBe(true);
          const deadlinePeak = await readLastPeak(deadlineVerdictDir);
          expect(deadlinePeak.ok).toBe(true);
          if (deadlinePeak.ok) {
            expect(deadlinePeak.history).toEqual([]);
          }
        } finally {
          await deadlineTracker.releaseAll();
          await new Promise<void>((done) => deadlineServer.close(() => done()));
          rmSync(deadlineGateDir, { recursive: true, force: true });
        }

        // (9b) Early launch failure raced against a never-resolving writer readiness promise MUST
        //      surface the original launch failure immediately without hanging cleanup!
        const neverWriterReady = Promise.withResolvers<number>();
        const launchFailDir = await ownedSocketDirectory('launch-fail-', 'g.sock');
        const launchFailSock = join(launchFailDir, 'g.sock');
        const launchFailServer = createServer(() => {});
        await new Promise<void>((done) => launchFailServer.listen(launchFailSock, done));
        let launchFailCleanupRan = false;
        let launchFailSurfaceError: unknown;
        try {
          const missingBin = join(root, 'does-not-exist-compile-binary');
          const launchFailCompile = runMeasuredCompile({
            label: 'serial-cancel:early-launch-failure',
            workload: 'rust-precompile',
            demandJobs: 2,
            cwd: root,
            env: { PATH: process.env.PATH },
            inherited: null,
            subtreeOwner: null,
            verdictDirectory: join(root, 'verdict-launch-fail'),
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
            spawnTarget: () => ({
              file: missingBin,
              args: [],
            }),
          });
          await Promise.race([
            neverWriterReady.promise,
            launchFailCompile.then((r) => {
              throw new Error(`early-launch-failure:${r.ok}:${r.exitCode}:${r.error ?? ''}`);
            }),
          ]);
        } catch (error) {
          launchFailSurfaceError = error;
        } finally {
          launchFailCleanupRan = true;
          await new Promise<void>((done) => launchFailServer.close(() => done()));
          rmSync(launchFailDir, { recursive: true, force: true });
        }
        expect(launchFailCleanupRan).toBe(true);
        expect(launchFailSurfaceError).toBeInstanceOf(Error);
        if (launchFailSurfaceError instanceof Error) {
          expect(launchFailSurfaceError.message).toContain('early-launch-failure:false:');
        }

        // (10) Guarded exit-zero command that confirms process retirement affirmatively
        //      (`owner-retired: { ok: true }`), is cancelled BEFORE stdio EOF, and has a queued
        //      conflicting successor in `cpu-pool`: MUST fail the first compile without publishing
        //      or training `peakHistory`, AND MUST CLEAR locks cleanly so the queued conflicting
        //      successor runs cleanly (NOT rejected with `lock-tainted`)!
        const guardedCutoffDir = await ownedSocketDirectory('guarded-cutoff-', 'g.sock');
        const guardedCutoffSock = join(guardedCutoffDir, 'g.sock');
        const guardedCmdReady = Promise.withResolvers<Socket>();
        const guardedCutoffTracker = createSocketReleaseTracker();
        const guardedCutoffServer = createServer((sock) => {
          guardedCutoffTracker.track(sock);
          attachLineReader(sock, (line) => {
            if (line === 'GUARDED_RUNNING') guardedCmdReady.resolve(sock);
          });
        });
        await new Promise<void>((done) => guardedCutoffServer.listen(guardedCutoffSock, done));
        try {
          const guardedScript = join(root, 'guarded-cutoff-cmd.cjs');
          writeFileSync(
            guardedScript,
            [
              `const net = require('node:net');`,
              `const s = net.connect(${JSON.stringify(guardedCutoffSock)}, () => {`,
              `  s.write('GUARDED_RUNNING\\n');`,
              `});`,
              `s.on('end', () => { s.end(); process.exit(0); });`,
              `s.on('close', () => process.exit(0));`,
              `s.on('error', () => process.exit(0));`,
            ].join('\n'),
          );
          const guardedAbort = new AbortController();
          const guardedVerdictDir = join(root, 'verdict-guarded-cutoff');
          let publishedAfterCutoff = false;
          const guardedLockId = 'cargo:guarded-cutoff-clear-lock';
          const guardedCompile = runMeasuredCompile({
            label: 'serial-cancel:guarded-cutoff-clears-lock',
            workload: 'rust-precompile',
            demandJobs: 2,
            cwd: root,
            env: { PATH: process.env.PATH },
            inherited,
            lockIds: [guardedLockId],
            verdictDirectory: guardedVerdictDir,
            withdrawn: guardedAbort.signal,
            appendStderr: () => {},
            readMemoryBytes: async () => 32 * GIB,
            onProcessExit: () => {
              // Cancel synchronously on `exit` BEFORE stdio `close` (EOF), AFTER `peak-waiter`
              // already sent affirmative `owner-retired: { ok: true }` to `cpu-pool`!
              guardedAbort.abort();
            },
            onBeforeRelease: async () => {
              publishedAfterCutoff = true;
            },
            spawnTarget: () => ({
              file: process.execPath,
              args: [guardedScript],
            }),
          });
          const cmdSock = await Promise.race([
            guardedCmdReady.promise,
            guardedCompile.then((r) => {
              throw new Error(`guardedCompile settled before command started: ${JSON.stringify(r)}`);
            }),
          ]);

          // Queue a conflicting successor on the EXACT same Cargo lock while the first compile holds it!
          const successorQueued = Promise.withResolvers<void>();
          const successorGrantPromise = holdLease(
            inherited.socket,
            {
              op: 'cpu-pool',
              version: 2,
              want: 1,
              task: 'successor-after-guarded-cutoff',
              lockIds: [guardedLockId],
            },
            'successor-after-guarded-cutoff',
            new CpuLeaseWait(),
            () => successorQueued.resolve(),
          );
          await Promise.race([
            successorQueued.promise,
            successorGrantPromise.then((g) => {
              throw new Error(`successorGrant settled before queueing: ${JSON.stringify(g)}`);
            }),
          ]);

          // Release the first command so it exits 0 cleanly and `peak-waiter` confirms retirement!
          cmdSock.end();
          const guardedRes = await guardedCompile;
          expect(guardedRes.ok).toBe(false);
          expect(guardedRes.cancelled).toBe(true);
          expect(guardedRes.error ?? '').toContain('output stream remained open after process exit (cancelled)');
          expect(publishedAfterCutoff).toBe(false);

          // Queued conflicting successor MUST receive its grant cleanly (locks were CLEARED, NOT tainted!).
          const successorGrant = await successorGrantPromise;
          expect(successorGrant.granted).toBe(true);
          if (successorGrant.granted) {
            successorGrant.release();
            await successorGrant.closed;
          }
          const guardedPeak = await readLastPeak(guardedVerdictDir);
          expect(guardedPeak.ok).toBe(true);
          if (guardedPeak.ok) {
            expect(guardedPeak.history).toEqual([]);
          }
        } finally {
          await guardedCutoffTracker.releaseAll();
          await new Promise<void>((done) => guardedCutoffServer.close(() => done()));
          rmSync(guardedCutoffDir, { recursive: true, force: true });
        }
      } finally {
        releaseAttach.resolve();
        for (const s of proxySockets) s.destroy();
        await new Promise<void>((done) => proxy.close(() => done()));
        rmSync(proxyDir, { recursive: true, force: true });
        await made.pool.close();
      }
    } finally {
      if (savedMbx !== undefined) process.env.COWSHED_MBX_SOCKET = savedMbx;
      if (savedMbxScheduler !== undefined) process.env.MBX_SCHEDULER = savedMbxScheduler;
      rmSync(root, { recursive: true, force: true });
    }
  });
});
