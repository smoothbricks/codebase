import { describe, expect, it } from 'bun:test';
import fc from 'fast-check';
import {
  cap,
  cpuOnly,
  downstreamWorld,
  EXACT,
  GiB,
  judge,
  learnedWithLocks,
  learnedWithLocksRetry,
  liveHeadroom,
  liveHeadroomRetry,
  MiB,
  type Policy,
  recordedAt,
  type Regime,
  scaled,
  scaledRetry,
  scaledWith,
  type SimLeaf,
  simulate,
  type SimWorld,
  today,
} from './__tests__/pool-sim.js';
import { admit, type MemoryLedger, type PoolAsk } from './pool-admission.js';

/**
 * The run pool judged as a simulation (`__tests__/pool-sim.ts`): random runs on a virtual clock, the real `admit`
 * deciding, and a model of what each leaf truly holds, which the kernel judges and the pool can only estimate. What the
 * pool claims is that the leaves it has granted never hold more than the run's memory. That is a property of the pool
 * together with the records it is told, so each property names the records it assumes.
 */

const SEED = 20261103;

const capacities = fc.constantFrom(16 * GiB, 32 * GiB, 64 * GiB);

function leafArb(cores: number, regime: Regime): fc.Arbitrary<SimLeaf> {
  return fc
    .record({
      workers: fc.boolean(),
      baseMiB: fc.integer({ min: 300, max: 6144 }),
      perWorkerMiB: fc.integer({ min: 64, max: 1024 }),
      want: fc.integer({ min: 2, max: Math.max(2, cores - 1) }),
      work: fc.integer({ min: 5, max: 1500 }),
      recordAt: fc.integer({ min: 1, max: 32 }),
      roll: fc.double({ min: 0, max: 1, noNaN: true }),
      growth: regime.stale === 1 ? fc.constant(1) : fc.double({ min: 1, max: regime.stale, noNaN: true }),
    })
    .map((raw): SimLeaf => {
      // A `bun test` process is one worker of fixed size; a Vitest run is a worker per token, each its own process.
      const bare = {
        name: 'leaf',
        want: raw.workers ? raw.want : 1,
        work: raw.workers ? raw.work : Math.min(raw.work, 120),
        base: raw.baseMiB * MiB,
        perWorker: raw.workers ? raw.perWorkerMiB * MiB : 0,
        growth: raw.growth,
        record: null,
      };
      const measuredAt = Math.min(raw.recordAt, bare.want);
      return { ...bare, record: raw.roll < regime.missing ? null : recordedAt(bare, measuredAt) };
    });
}

function worldArb(regime: Regime): fc.Arbitrary<SimWorld> {
  return fc
    .tuple(capacities, fc.integer({ min: 4, max: 32 }))
    .chain(([capacity, cores]) =>
      fc
        .array(leafArb(cores, regime), { minLength: 1, maxLength: 40 })
        .map((leaves) => ({ capacity, cores, baseline: regime.baseline, leaves })),
    );
}

const GiBs = (bytes: number): string => `${(bytes / GiB).toFixed(1)} GiB`;

/** The pool's claim: the leaves it granted never held more than the run's memory. */
function holdsTheRun(policy: Policy, regime: Regime): fc.IPropertyWithHooks<[SimWorld]> {
  return fc.property(worldArb(regime), (world) => {
    const outcome = simulate(policy, world);
    expect(
      outcome.overshoot,
      `${policy.name}: ${world.leaves.length} leaves on ${world.cores} cores held ${GiBs(outcome.peak)} of ${GiBs(world.capacity)}`,
    ).toBe(0);
  });
}

describe('a run pool over the simulation', () => {
  it('matches the proven exclusive-oversize flat-charge reference when no peak names a parallelism', () => {
    // Flat asks follow the proven Bend2 kernel: normal requests take min(want, free) when held + memory <= capacity;
    // an oversized request (memory > capacity) takes 1 token exclusively when holders === 0 && held === 0 and blocks neighbors.
    const admitRef = <Ask extends { want: number; memory: number }>(
      queue: readonly Ask[],
      available: number,
      memory: MemoryLedger | null,
    ): {
      grants: { request: Ask; tokens: number; oversized: boolean }[];
      waiting: 'cpu' | 'memory' | 'alone' | null;
    } => {
      const grants: { request: Ask; tokens: number; oversized: boolean }[] = [];
      let free = available;
      let held = memory?.held ?? 0;
      let holders = 0;
      let aloneHeld = false;
      for (const request of queue) {
        if (aloneHeld) return { grants, waiting: 'memory' };
        const oversized = memory !== null && request.memory > memory.capacity;
        if (memory !== null && held + request.memory > memory.capacity && !(oversized && holders === 0 && held === 0)) {
          return { grants, waiting: 'memory' };
        }
        const tokens = oversized ? (free > 0 ? 1 : 0) : Math.min(request.want, free);
        if (tokens === 0) return { grants, waiting: 'cpu' };
        free -= tokens;
        held += request.memory;
        holders += 1;
        grants.push({ request, tokens, oversized });
        if (oversized) aloneHeld = true;
      }
      return { grants, waiting: null };
    };
    const ask = fc.record({ want: fc.integer({ min: 1, max: 8 }), memory: fc.integer({ min: 0, max: 40 }) });
    const ledger = fc.option(
      fc.record({ capacity: fc.integer({ min: 1, max: 40 }), held: fc.integer({ min: 0, max: 40 }) }),
      {
        nil: null,
      },
    );
    fc.assert(
      fc.property(
        fc.array(ask, { maxLength: 8 }),
        fc.integer({ min: 0, max: 16 }),
        ledger,
        (queue, available, memory) => {
          const ours = admit<PoolAsk>(queue, available, memory);
          const ref = admitRef(queue, available, memory);
          expect(ours.waiting).toBe(ref.waiting);
          expect(ours.grants.map(({ request, tokens, oversized }) => ({ request, tokens, oversized }))).toEqual(
            ref.grants,
          );
        },
      ),
      { seed: SEED, numRuns: 500 },
    );
  });

  it("never holds the leaves past the run's memory when its records are exact, charging each peak per worker", () => {
    fc.assert(holdsTheRun(scaled, EXACT), { seed: SEED, numRuns: 200 });
  });

  it("holds the leaves past the run's memory when its records are exact but a leaf is lent more workers than its peak was measured on", () => {
    // SmoothBricks main charges the peak whatever the leaf is lent: a Vitest run recorded on one worker is charged for one.
    expect(() => fc.assert(holdsTheRun(today, EXACT), { seed: SEED, numRuns: 200 })).toThrow(/Counterexample/);
  });

  it('lends the Vitest leaf of CI run 621 what its record can carry: main 22 of 31 workers, the per-worker charge fewer', () => {
    // CI run 621, 2026-11-03, 32 GiB container: the pool held four `bun test` leaves charged 3.19, 4.20, 3.42 and 5.20 GB
    // when a downstream package's Vitest run, whose record is 3.42 GB, asked for 31 tokens and was lent 22. The log does not
    // say how many workers its record was measured on, so every count it may have been is tried.
    const held = 3_185_790_976 + 4_197_408_768 + 3_416_981_504 + 5_203_169_280;
    const lent = (parallelism: number | undefined): number =>
      admit<PoolAsk>([{ want: 31, memory: 3_420_061_696, parallelism }], 22, { capacity: 32 * GiB, held }).grants[0]
        ?.tokens ?? 0;
    expect(lent(undefined)).toBe(22);
    expect([1, 2, 4, 8, 22, 31].map(lent)).toEqual([5, 10, 21, 22, 22, 22]);
  });

  describe('on runs shaped like the downstream test step', () => {
    const worlds = (regime: Regime): SimWorld[] =>
      Array.from({ length: 40 }, (_, seed) => downstreamWorld(seed + 1, regime));
    const overCommitted = (policy: Policy, regime: Regime): number => judge(policy, worlds(regime)).overCommitted;

    it("reproduces the kills: CPU tokens alone hold the leaves past the run's memory in every run", () => {
      expect(overCommitted(cpuOnly, EXACT)).toBe(1);
    });

    it("holds the leaves past the run's memory in nearly every run under main's flat charge, and in none per worker", () => {
      expect(overCommitted(today, EXACT)).toBeGreaterThan(0.8);
      expect(overCommitted(scaled, EXACT)).toBe(0);
    });

    it('leaves a leaf with no record, a suite that has grown and what lies outside the leaves unprotected', () => {
      expect(overCommitted(scaled, { ...EXACT, missing: 0.3 })).toBe(1);
      expect(overCommitted(scaled, { ...EXACT, stale: 1.3 })).toBe(1);
      // The pool admits against all of the run's memory, so anything outside the leaves is held past it.
      expect(overCommitted(scaled, { ...EXACT, baseline: 2 * GiB })).toBe(1);
    });

    it('is closed in part by charging a leaf with no record and by admitting against less than all of the memory', () => {
      const guarded = scaledWith(4 * GiB, 0.9);
      expect(overCommitted(guarded, { ...EXACT, missing: 0.3 })).toBeLessThan(
        overCommitted(scaled, { ...EXACT, missing: 0.3 }),
      );
      expect(overCommitted(guarded, { ...EXACT, baseline: 2 * GiB })).toBeLessThan(
        overCommitted(scaled, { ...EXACT, baseline: 2 * GiB }),
      );
    });

    const ramped = (regime: Regime): SimWorld[] =>
      Array.from({ length: 40 }, (_, seed) => downstreamWorld(seed + 1, regime, 20));

    it('does not see a leaf that has not ramped: live-headroom admission alone holds the leaves past the run on exact records', () => {
      expect(judge(scaled, ramped(EXACT)).overCommitted).toBe(0);
      expect(judge(liveHeadroom, ramped(EXACT)).overCommitted).toBe(1);
    });

    it('sees what lies outside the leaves, when the leaves are resident at the instant it decides', () => {
      expect(judge(liveHeadroom, worlds({ ...EXACT, baseline: 2 * GiB })).overCommitted).toBe(0);
    });

    it('ends no run in failure when a killed leaf runs again alone, but the kernel still kills one in every run', () => {
      const exact = judge(scaled, ramped(EXACT)).meanMakespan;
      for (const regime of [
        { ...EXACT, missing: 0.3 },
        { ...EXACT, stale: 1.3 },
        { ...EXACT, baseline: 2 * GiB },
      ]) {
        const plain = judge(scaled, ramped(regime));
        expect(plain.failed).toBe(1);
        for (const retried of [judge(scaledRetry, ramped(regime)), judge(liveHeadroomRetry, ramped(regime))]) {
          expect(retried.killed).toBe(1);
          expect(retried.failed).toBe(0);
          // Alone means nothing else runs: the run takes much longer than on exact records.
          expect(retried.meanMakespan).toBeGreaterThan(1.3 * exact);
        }
      }
    });
  });

  describe('acceptance replays: cold-to-learned estimator and lock-set exclusivity', () => {
    it('drops the 17.87 GiB flat pin once a 32 GiB Rust precompile is measured at 6/8 vs 8/8 workers', () => {
      const rustLeaf = (name: string, measured: boolean): SimLeaf => ({
        name,
        want: 8,
        work: 480,
        base: 2.5 * GiB,
        perWorker: 0.75 * GiB,
        growth: 1,
        record: measured ? { peak: Math.round(8.5 * GiB), parallelism: 8 } : null,
        workload: 'rust-precompile',
        history: measured
          ? [
              { jobs: 6, peakBytes: Math.round(7.0 * GiB), source: 'tree', enforcedJobs: true },
              { jobs: 8, peakBytes: Math.round(8.5 * GiB), source: 'tree', enforcedJobs: true },
            ]
          : [],
        lockIds: [`cargo:${name}`],
        serialFraction: 0.25,
      });
      const coldWorld: SimWorld = {
        capacity: 32 * GiB,
        cores: 16,
        baseline: 0,
        leaves: [rustLeaf('crate-a', false), rustLeaf('crate-b', false)],
      };
      const learnedWorld: SimWorld = {
        capacity: 32 * GiB,
        cores: 16,
        baseline: 0,
        leaves: [rustLeaf('crate-a', true), rustLeaf('crate-b', true)],
      };
      const cold = simulate(learnedWithLocks, coldWorld);
      const learned = simulate(learnedWithLocks, learnedWorld);
      // Cold prior charges 52% (~16.64 GiB) so two unknown compiles serialize safely with zero overshoot.
      expect(cold.overshoot).toBe(0);
      expect(cold.grants['crate-a']?.charge ?? 0).toBeGreaterThanOrEqual(16 * GiB);
      // Once measured at 6 and 8 jobs, upper-envelope affine drops the flat pin (~9.56 GiB each at 8 jobs),
      // so both disjoint crates run concurrently at 8/8 with zero overshoot and nearly 2x faster makespan!
      expect(learned.overshoot).toBe(0);
      expect(learned.lockOverlaps).toBe(0);
      const learnedGrants = [learned.grants['crate-a'], learned.grants['crate-b']];
      expect(learnedGrants.map((g) => g?.tokens)).toEqual([8, 8]);
      for (const grant of learnedGrants) {
        expect(grant?.charge ?? Infinity).toBeLessThan(11 * GiB);
      }
      expect(learned.makespan).toBeLessThan(cold.makespan * 0.65);
    });

    it('admits both Go targets simultaneously at bounded 4+4 (~21.25 GB) instead of 32-34 GB single-worker extrapolation across both 0% and 20% serial regimes', () => {
      // Evidence from 34.36 GB container: two Go targets with 1-worker historical peaks of 2.696 GB and 2.618 GB,
      // evaluated under BOTH 0% serial (pure parallel) and 20% serial (Amdahl) regimes.
      const GB = 1_000_000_000;
      for (const serialFraction of [0, 0.2] as const) {
        const world: SimWorld = {
          capacity: Math.round(34.36 * GB),
          cores: 16,
          baseline: 0,
          leaves: [
            {
              name: 'go-a',
              want: 16,
              work: 400,
              base: Math.round(2.196 * GB),
              perWorker: Math.round(0.5 * GB),
              growth: 1,
              record: { peak: Math.round(2.696 * GB), parallelism: 1 },
              history: [{ jobs: 1, peakBytes: Math.round(2.696 * GB), source: 'tree', enforcedJobs: true }],
              workload: 'go-compile',
              serialFraction,
            },
            {
              name: 'go-b',
              want: 16,
              work: 400,
              base: Math.round(2.118 * GB),
              perWorker: Math.round(0.5 * GB),
              growth: 1,
              record: { peak: Math.round(2.618 * GB), parallelism: 1 },
              history: [{ jobs: 1, peakBytes: Math.round(2.618 * GB), source: 'tree', enforcedJobs: true }],
              workload: 'go-compile',
              serialFraction,
            },
          ],
        };
        const oldScaled = simulate(scaled, world);
        const improved = simulate(learnedWithLocks, world);

        // Under old `scaled`, the first Go target extrapolates 1 -> 12 workers (~32.35 GB), starving the second until it finishes!
        expect(oldScaled.grants['go-a']?.charge ?? 0).toBeGreaterThan(30 * GB);
        expect(oldScaled.grants['go-b']?.start ?? 0).toBeGreaterThan(0);

        // Under `learnedWithLocks`, 1-point cap bounds each to max(4, 2*1) = 4 workers (~10.78 GB + ~10.47 GB = ~21.25 GB),
        // admitting BOTH simultaneously at t=0 with zero overshoot, zero kills, and strictly faster makespan on 20% serial
        // (and simultaneous 4+4 admission with zero starvation on 0% serial too).
        expect(improved.overshoot).toBe(0);
        expect(improved.kills).toBe(0);
        expect(improved.runnableFifo).toBe(true);
        const goGrants = [improved.grants['go-a'], improved.grants['go-b']];
        expect(goGrants.map((g) => g?.tokens)).toEqual([4, 4]);
        expect(goGrants.every((g) => g?.start === 0)).toBe(true);
        const totalCharged = goGrants.reduce((sum, g) => sum + (g?.charge ?? 0), 0);
        expect(totalCharged).toBeLessThan(22 * GB);
        expect(totalCharged).toBeGreaterThan(20 * GB);
        if (serialFraction > 0) {
          // Under realistic 20% serial fraction, simultaneous 4+4 is strictly faster than serialized 12-worker runs.
          expect(improved.makespan).toBeLessThan(oldScaled.makespan);
        } else {
          // Under 0% serial (ideal linear parallel speedup), bounding single-point Go to 4 workers trades
          // single-target peak parallelism (~100 vs ~66.7 simulated units) to eliminate 32+ GB starvation
          // and admit both Go targets simultaneously within 22 GB.
          expect(improved.makespan).toBe(100);
          expect(oldScaled.makespan).toBeLessThan(improved.makespan);
        }
      }
    });

    it('replays observed start order of 9-core publish run 49758520416 with counterfactual capacity shrink (9 -> 11 -> 9) proving 9/2/7 lock contention vs 9/9/9 lock-aware scheduling', () => {
      // Observed start order from publish run 49758520416 / job 153287305534:
      // - t=0   (09:09:07): cowshed:cli-arm64-linux starts on 9/9 release lock.
      // - t=52  (09:09:59): cowshed:cli-x64-linux arrives; temporary pool growth 9 -> 11 leaves 2 spare tokens
      //                     (under lock-unaware admission it takes a stranded 2/9 grant overlapping the release lock).
      // - t=238 (09:13:05): cowshed:helper-bin-arm64 arrives while capacity shrinks back 11 -> 9 (counterfactual
      //                     shrink test: under lock-unaware admission it starts at t=260 on 7/9 while cli-x64-linux
      //                     still holds its 2 stranded tokens; in the observed run, helper-bin-arm64 received 9/9
      //                     once 9 tokens were free).
      // Task start offsets (0s, 52s, 238s) match the observed run; capacity timeline (9 -> 11 -> 9) and work units
      // are modeled to exercise both growth and shrink under lock contention.
      const releaseLock = ['cargo:workspace:/repo:target:/repo/target:profile:release'];
      const world: SimWorld = {
        capacity: 32 * GiB,
        cores: 9,
        capacityChanges: [
          { at: 52, cores: 11 },
          { at: 238, cores: 9 },
        ],
        baseline: 0,
        leaves: [
          {
            name: 'cli-arm64-linux',
            want: 9,
            work: 900,
            base: 2 * GiB,
            perWorker: 400 * MiB,
            growth: 1,
            record: { peak: Math.round(5.6 * GiB), parallelism: 9 },
            history: [
              { jobs: 4, peakBytes: Math.round(3.6 * GiB), source: 'tree', enforcedJobs: true },
              { jobs: 9, peakBytes: Math.round(5.6 * GiB), source: 'tree', enforcedJobs: true },
            ],
            workload: 'rust-precompile',
            lockIds: releaseLock,
            serialFraction: 0.2,
            arriveAt: 0,
          },
          {
            name: 'cli-x64-linux',
            want: 9,
            work: 900,
            base: 2 * GiB,
            perWorker: 400 * MiB,
            growth: 1,
            record: { peak: Math.round(5.6 * GiB), parallelism: 9 },
            history: [
              { jobs: 4, peakBytes: Math.round(3.6 * GiB), source: 'tree', enforcedJobs: true },
              { jobs: 9, peakBytes: Math.round(5.6 * GiB), source: 'tree', enforcedJobs: true },
            ],
            workload: 'rust-precompile',
            lockIds: releaseLock,
            serialFraction: 0.2,
            arriveAt: 52,
          },
          {
            name: 'helper-bin-arm64',
            want: 9,
            work: 900,
            base: 2 * GiB,
            perWorker: 400 * MiB,
            growth: 1,
            record: { peak: Math.round(5.6 * GiB), parallelism: 9 },
            history: [
              { jobs: 4, peakBytes: Math.round(3.6 * GiB), source: 'tree', enforcedJobs: true },
              { jobs: 9, peakBytes: Math.round(5.6 * GiB), source: 'tree', enforcedJobs: true },
            ],
            workload: 'rust-precompile',
            lockIds: releaseLock,
            serialFraction: 0.2,
            arriveAt: 238,
          },
        ],
      };

      const oldCpuOnly = simulate(cpuOnly, world);
      const improved = simulate(learnedWithLocks, world);

      // Lock-unaware admission strands cli-x64-linux on 2/9 at t=52 overlapping cli-arm64-linux,
      // and after the 11 -> 9 capacity shrink at t=238, helper-bin-arm64 waits until cli-arm64-linux ends
      // and gets only 7/9 while cli-x64-linux still holds its 2 stranded tokens!
      expect(oldCpuOnly.grants['cli-arm64-linux']?.tokens).toBe(9);
      expect(oldCpuOnly.grants['cli-x64-linux']?.tokens).toBe(2);
      expect(oldCpuOnly.grants['cli-x64-linux']?.start).toBe(52);
      expect(oldCpuOnly.grants['helper-bin-arm64']?.tokens).toBe(7);
      expect(oldCpuOnly.grants['helper-bin-arm64']?.start).toBe(oldCpuOnly.grants['cli-arm64-linux']?.end);
      expect(oldCpuOnly.lockOverlaps).toBeGreaterThan(0);

      // Lock-aware admission gives every release build full 9/9 in FIFO order with 0 lock overlaps and faster makespan!
      expect(improved.overshoot).toBe(0);
      expect(improved.lockOverlaps).toBe(0);
      expect(improved.runnableFifo).toBe(true);
      expect(improved.grants['cli-arm64-linux']?.tokens).toBe(9);
      expect(improved.grants['cli-x64-linux']?.tokens).toBe(9);
      expect(improved.grants['helper-bin-arm64']?.tokens).toBe(9);
      expect(improved.grants['cli-x64-linux']?.start).toBeGreaterThanOrEqual(
        improved.grants['cli-arm64-linux']?.end ?? 0,
      );
      expect(improved.grants['helper-bin-arm64']?.start).toBeGreaterThanOrEqual(
        improved.grants['cli-x64-linux']?.end ?? 0,
      );
      expect(improved.makespan).toBeLessThan(oldCpuOnly.makespan * 0.8);
    });

    it('synthetic control: helper-first 9-core release lock contention with disjoint peer admission and post-completion capacity change', () => {
      // Synthetic control (helper-first order + disjoint debug peer + late t=2000 capacityChange that must not extend makespan).
      const releaseLock = ['cargo:workspace:/repo:target:/repo/target:profile:release'];
      const debugLock = ['cargo:workspace:/repo:target:/repo/target:profile:debug'];
      const world: SimWorld = {
        capacity: 32 * GiB,
        cores: 9,
        capacityChanges: [
          { at: 10, cores: 11 },
          { at: 2000, cores: 18 }, // Later change after completion must NEVER extend makespan!
        ],
        baseline: 0,
        leaves: [
          {
            name: 'helper-bin-arm64',
            want: 9,
            work: 900,
            base: 2 * GiB,
            perWorker: 400 * MiB,
            growth: 1,
            record: { peak: Math.round(5.6 * GiB), parallelism: 9 },
            history: [
              { jobs: 4, peakBytes: Math.round(3.6 * GiB), source: 'tree', enforcedJobs: true },
              { jobs: 9, peakBytes: Math.round(5.6 * GiB), source: 'tree', enforcedJobs: true },
            ],
            workload: 'rust-precompile',
            lockIds: releaseLock,
            serialFraction: 0.2,
            arriveAt: 0,
          },
          {
            name: 'cli-x64-linux',
            want: 9,
            work: 900,
            base: 2 * GiB,
            perWorker: 400 * MiB,
            growth: 1,
            record: { peak: Math.round(5.6 * GiB), parallelism: 9 },
            history: [
              { jobs: 4, peakBytes: Math.round(3.6 * GiB), source: 'tree', enforcedJobs: true },
              { jobs: 9, peakBytes: Math.round(5.6 * GiB), source: 'tree', enforcedJobs: true },
            ],
            workload: 'rust-precompile',
            lockIds: releaseLock,
            serialFraction: 0.2,
            arriveAt: 10,
          },
          {
            name: 'disjoint-peer',
            want: 2,
            work: 200,
            base: 1.5 * GiB,
            perWorker: 300 * MiB,
            growth: 1,
            record: { peak: Math.round(2.1 * GiB), parallelism: 2 },
            history: [{ jobs: 2, peakBytes: Math.round(2.1 * GiB), source: 'tree', enforcedJobs: true }],
            workload: 'rust-precompile',
            lockIds: debugLock,
            serialFraction: 0.2,
            arriveAt: 10,
          },
        ],
      };

      const oldCpuOnly = simulate(cpuOnly, world);
      const improved = simulate(learnedWithLocks, world);

      // Old lock-unaware pool gave cli-x64-linux a stranded 2/9 grant at t=10, overlapping helper-bin-arm64 on the lock!
      const oldCli = oldCpuOnly.grants['cli-x64-linux'];
      expect(oldCli?.tokens).toBe(2);
      expect(oldCpuOnly.lockOverlaps).toBeGreaterThan(0);

      // New lock-aware pool skips lock-blocked cli-x64-linux (0 CPU / 0 RAM), admits disjoint-peer immediately at t=10,
      // and grants cli-x64-linux full 9/9 once helper-bin-arm64 releases! Also stops BEFORE t=2000 capacityChange!
      const newHelper = improved.grants['helper-bin-arm64'];
      const newPeer = improved.grants['disjoint-peer'];
      const newCli = improved.grants['cli-x64-linux'];
      expect(improved.overshoot).toBe(0);
      expect(improved.lockOverlaps).toBe(0);
      expect(improved.runnableFifo).toBe(true);
      expect(newHelper?.tokens).toBe(9);
      expect(newPeer?.tokens).toBe(2);
      expect(newPeer?.start).toBe(10);
      expect(newCli?.tokens).toBe(9);
      expect(newCli?.start).toBeGreaterThanOrEqual(newHelper?.end ?? 0);
      expect(improved.makespan).toBeLessThan(1000);
      expect(improved.makespan).toBeLessThan(oldCpuOnly.makespan * 0.7);
    });

    it('synthetic control: handles disjoint builds, late simultaneous link peaks, and external baseline pressure cleanly', () => {
      const world: SimWorld = {
        capacity: 16 * GiB,
        cores: 16,
        baseline: 3 * GiB,
        leaves: [
          {
            name: 'late-linker-a',
            want: 8,
            work: 200,
            base: 7 * GiB,
            perWorker: 256 * MiB,
            growth: 1.4,
            record: { peak: 3 * GiB, parallelism: 4 },
            history: [{ jobs: 4, peakBytes: 3 * GiB, source: 'tree', enforcedJobs: true }],
            workload: 'rust-precompile',
            lockIds: ['cargo:a'],
            serialFraction: 0.35,
            ramp: 25,
          },
          {
            name: 'late-linker-b',
            want: 8,
            work: 200,
            base: 7 * GiB,
            perWorker: 256 * MiB,
            growth: 1.4,
            record: { peak: 3 * GiB, parallelism: 4 },
            history: [{ jobs: 4, peakBytes: 3 * GiB, source: 'tree', enforcedJobs: true }],
            workload: 'rust-precompile',
            lockIds: ['cargo:b'],
            serialFraction: 0.35,
            ramp: 25,
          },
        ],
      };
      const noRetry = simulate(learnedWithLocks, world);
      const outcome = simulate(learnedWithLocksRetry, world);
      expect(noRetry.kills).toBeGreaterThan(0);
      expect(noRetry.failed).toBeGreaterThan(0);
      expect(outcome.failed).toBe(0);
      expect(outcome.starved).toBe(false);
      expect(outcome.lockOverlaps).toBe(0);
      expect(outcome.runnableFifo).toBe(true);
    });

    it('synthetic control: supports timed arrivals, dynamic pool growth, and pre-exit peak sampling', () => {
      // Leaf A arrives at t=0 on a 4-core pool; leaf B arrives at t=10; pool grows to 8 cores at t=20;
      // leaf A ramps linearly right up to its exit instant (ramp === duration) so pre-exit sampling catches its peak.
      const world: SimWorld = {
        capacity: 16 * GiB,
        cores: 4,
        baseline: 0,
        capacityChanges: [{ at: 20, cores: 8 }],
        leaves: [
          {
            name: 'early',
            want: 4,
            work: 200,
            base: 10 * GiB,
            perWorker: 0,
            growth: 1,
            record: { peak: 10 * GiB, parallelism: 4 },
            history: [{ jobs: 4, peakBytes: 10 * GiB, source: 'tree', enforcedJobs: true }],
            workload: 'rust-precompile',
            lockIds: ['cargo:a'],
            ramp: 50,
            arriveAt: 0,
          },
          {
            name: 'delayed',
            want: 4,
            work: 120,
            base: 4 * GiB,
            perWorker: 0,
            growth: 1,
            record: { peak: 4 * GiB, parallelism: 4 },
            history: [{ jobs: 4, peakBytes: 4 * GiB, source: 'tree', enforcedJobs: true }],
            workload: 'rust-precompile',
            lockIds: ['cargo:b'],
            arriveAt: 10,
          },
        ],
      };
      const outcome = simulate(learnedWithLocks, world);
      expect(outcome.starved).toBe(false);
      expect(outcome.runnableFifo).toBe(true);
      expect(outcome.lockOverlaps).toBe(0);
      // Delayed leaf arrived at t=10 when all 4 cores were held, and was admitted immediately when cores grew to 8 at t=20!
      expect(outcome.grants['delayed']?.start).toBe(20);
      // Pre-exit peak sampling saw early's full 10 GiB + delayed's 4 GiB = 14 GiB at t=50 before early exited!
      expect(outcome.peak).toBe(14 * GiB);
    });
  });

  describe('whatever the records say', () => {
    const regimes: Regime[] = [
      EXACT,
      { missing: 0.3, stale: 1, baseline: 0 },
      { missing: 0, stale: 1.5, baseline: 0 },
      { missing: 0, stale: 1, baseline: 2 * GiB },
    ];
    const policies = [
      cpuOnly,
      today,
      scaled,
      learnedWithLocks,
      learnedWithLocksRetry,
      cap(4),
      cap(8),
      liveHeadroom,
      scaledRetry,
      liveHeadroomRetry,
    ];
    for (const policy of policies) {
      it(`${policy.name}: every leaf runs, in the order it asked`, () => {
        for (const regime of regimes) {
          fc.assert(
            fc.property(worldArb(regime), (world) => {
              const outcome = simulate(policy, world);
              expect(outcome.starved).toBe(false);
              expect(outcome.fifo).toBe(true);
              expect(outcome.runnableFifo).toBe(true);
            }),
            { seed: SEED, numRuns: 40 },
          );
        }
      });
    }

    it('learnedWithLocks: random lock-aware queues preserve ordered runnable-prefix FIFO with zero lock overlaps', () => {
      const lockPool = ['lock:a', 'lock:b', 'lock:c'] as const;
      const lockedWorldArb = worldArb(EXACT).chain((world) =>
        fc
          .array(fc.subarray([...lockPool], { minLength: 0, maxLength: 2 }), {
            minLength: world.leaves.length,
            maxLength: world.leaves.length,
          })
          .map((lockSets) => ({
            ...world,
            leaves: world.leaves.map((leaf, index) => ({
              ...leaf,
              lockIds: lockSets[index] ?? [],
            })),
          })),
      );
      fc.assert(
        fc.property(lockedWorldArb, (world) => {
          const outcome = simulate(learnedWithLocks, world);
          expect(outcome.starved).toBe(false);
          expect(outcome.lockOverlaps).toBe(0);
          expect(outcome.runnableFifo).toBe(true);
        }),
        { seed: SEED, numRuns: 60 },
      );
    });
  });
});
