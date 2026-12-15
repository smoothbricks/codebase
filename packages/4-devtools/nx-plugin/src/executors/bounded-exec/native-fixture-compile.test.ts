import { describe, expect, it } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createCpuPool } from './cpu-pool.js';
import { nativeCompileBudget, precompileNativeTestOnce } from './native-fixture-compile.js';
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

  it('compiles once across concurrent sibling shards while waiters hold no CPU tokens', async () => {
    const store = mkdtempSync(join(tmpdir(), 'smoo-precompile-test-'));
    const made = await createCpuPool(4, new Promise<void>(() => {}), { bytes: 32 * GIB, source: 'test' });
    expect(made.ok).toBe(true);
    if (!made.ok) return;
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    try {
      let compiles = 0;
      let waitingSiblings = 0;
      let observedCargoMakeflags: string | undefined;
      const allWaiting = Promise.withResolvers<void>();
      const compileDone = Promise.withResolvers<void>();

      const runOne = (shard: number) =>
        precompileNativeTestOnce({
          cwd: store,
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
          waitPoll: async () => {
            waitingSiblings += 1;
            if (waitingSiblings === 3) allWaiting.resolve();
            await compileDone.promise;
          },
          runCompile: async (env) => {
            compiles += 1;
            observedCargoMakeflags = env.CARGO_MAKEFLAGS;
            await allWaiting.promise;
            return 0;
          },
        });

      const pending = [runOne(1), runOne(2), runOne(3), runOne(4)];
      // Wait for all 3 losers to reach the lock wait, then let the winner finish and stamp `done`.
      await allWaiting.promise;
      // Release the poll gate right after the winner resolves so losers observe `done` on their next check.
      void pending[0]?.then(() => compileDone.resolve());
      void pending[1]?.then(() => compileDone.resolve());
      void pending[2]?.then(() => compileDone.resolve());
      void pending[3]?.then(() => compileDone.resolve());
      const outcomes = await Promise.all(pending);
      expect(compiles).toBe(1);
      expect(observedCargoMakeflags).toMatch(/^-j --jobserver-auth=fifo:/);
      expect(outcomes.filter((o) => o.kind === 'compiled')).toHaveLength(1);
      expect(outcomes.filter((o) => o.kind === 'waited' || o.kind === 'cached')).toHaveLength(3);

      // A later sibling in the same run hits the done stamp immediately without compiling.
      const later = await runOne(5);
      expect(later.kind).toBe('cached');
      expect(compiles).toBe(1);
    } finally {
      await made.pool.close();
      rmSync(store, { recursive: true, force: true });
    }
  });
});
