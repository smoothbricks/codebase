import { describe, expect, it } from 'bun:test';
import fc from 'fast-check';
import {
  admit,
  admitBackfill,
  admitKib,
  affineMemory,
  chargeAt,
  chargeAtKib,
  estimateMemoryRequest,
  flatMemory,
  IdleBesideStarved,
  KIB,
  type MemoryLedger,
  type PeakObservation,
  place,
  type PoolAsk,
  proportionalMemory,
  recordPeakObservation,
  releaseHeldGrant,
  tokensFittingKib,
} from './admission.js';
import {
  admissionWaitMs,
  earliestBound,
  effectiveCpuActiveMs,
  NO_ADMISSION_WAIT,
  stepAdmissionWait,
  stepBounds,
  UNARMED,
} from './bounds.js';
import * as flightKernel from './flight-kernel.js';
import { parseLinuxPhysicalCores, physicalCores } from './host-cores.js';
import {
  type FileRead,
  linuxLiveUsage,
  linuxPeakBytes,
  linuxResidentUsage,
  linuxRunMemory,
  parseCgroupMemoryMaxBytes,
  parseLinuxPsi,
  parseZfsArcstats,
  readLeafCgroupStats,
  readLinuxEffectiveMemory,
} from './host-memory-linux.js';
import { killedFromOutside } from './memory-retry.js';
import * as poolKernel from './pool-kernel.js';
import * as retirementKernel from './retirement-kernel.js';
import { runnerDemand, sizeRunner } from './runner-sizing.js';
import * as sizingKernel from './sizing-kernel.js';
import { admitStaging } from './staging-gate.js';
import { fewestThreadsWithin, suiteMinimum, suiteWall, wholeSuiteMinimum } from './suite-minimum.js';

const GiB = 1024 ** 3;
const TiB = 1024 ** 4;

describe('disjoint proven kernels', () => {
  it('exports disjoint proven laws for sizing-kernel, pool-kernel, flight-kernel, and retirement-kernel', () => {
    const sets = [
      { name: 'sizing', laws: new Set(sizingKernel.BEND_PROVEN_LAWS), expected: 17 },
      { name: 'pool', laws: new Set(poolKernel.BEND_PROVEN_LAWS), expected: 33 },
      { name: 'flight', laws: new Set(flightKernel.BEND_PROVEN_LAWS), expected: 14 },
      { name: 'retirement', laws: new Set(retirementKernel.BEND_PROVEN_LAWS), expected: 11 },
    ];
    for (const { laws, expected } of sets) {
      expect(laws.size).toBe(expected);
    }
    for (let i = 0; i < sets.length; i++) {
      for (let j = i + 1; j < sets.length; j++) {
        for (const law of sets[i]?.laws ?? []) {
          expect(sets[j]?.laws.has(law)).toBe(false);
        }
      }
    }
    expect(flightKernel.BEND_NEGATIVE_CHECKS).toHaveLength(14);
    expect(retirementKernel.BEND_NEGATIVE_CHECKS).toHaveLength(11);
  });
});

describe('KiB-normalized admission, affine scaling, and WaitMemory backfill', () => {
  it('handles multi-TiB hosts without 48-bit Nat overflow in chargeAt / admit', () => {
    const queue: PoolAsk[] = [
      { want: 64, memory: 8 * GiB, parallelism: 1 },
      { want: 64, memory: 8 * GiB, parallelism: 1 },
    ];
    const result = admit(queue, 128, { capacity: 4 * TiB, held: 0 });
    expect(result.waiting).toBeNull();
    expect(result.grants.map((g) => ({ tokens: g.tokens, charge: g.charge }))).toEqual([
      { tokens: 64, charge: 512 * GiB },
      { tokens: 64, charge: 512 * GiB },
    ]);
    expect(chargeAt({ want: 64, memory: 8 * GiB, parallelism: 1 }, 64)).toBe(512 * GiB);
  });

  it('supports explicit tagged Flat, Proportional, and Affine memory models with floorKiB', () => {
    const affineAsk: PoolAsk = {
      want: 16,
      memory: affineMemory(2 * GiB, 512 * 1024 * 1024),
    };
    expect(chargeAt(affineAsk, 4)).toBe(4 * GiB);
    expect(tokensFittingKib({ want: 16, memory: affineMemory(2 * 1024 * 1024, 512 * 1024) }, 16, 4 * 1024 * 1024)).toBe(
      4,
    );
    expect(chargeAtKib({ want: 4, memory: proportionalMemory(1000, 2) }, 4)).toBe(2000);
    // Zero-slope affine and zero-peak proportional are safe without division.
    expect(tokensFittingKib({ want: 8, memory: affineMemory(100, 0) }, 8, 100)).toBe(8);
    expect(tokensFittingKib({ want: 8, memory: affineMemory(100, 0) }, 8, 99)).toBe(0);
    expect(tokensFittingKib({ want: 8, memory: proportionalMemory(0, 4) }, 8, 0)).toBe(8);
    // Floor raises C(k) and blocks when room < floor.
    expect(chargeAtKib({ want: 4, memory: flatMemory(500), floor: 800 }, 2)).toBe(800);
    expect(tokensFittingKib({ want: 4, memory: flatMemory(500), floor: 800 }, 4, 799)).toBe(0);
    expect(tokensFittingKib({ want: 4, memory: flatMemory(500), floor: 800 }, 4, 800)).toBe(4);

    const res = admit([affineAsk], 16, { capacity: 5 * GiB, held: 0 });
    expect(res.waiting).toBeNull();
    expect(res.grants).toHaveLength(1);
    expect(res.grants[0]?.tokens).toBe(6);
    expect(res.grants[0]?.charge).toBe(5 * GiB);
  });

  it('enforces lock-set exclusivity without blocking disjoint peers behind the lock waiter', () => {
    const cargoA: PoolAsk = { want: 9, memory: flatMemory(4 * GiB), lockIds: ['cargo:/repo/target/release'] };
    const cargoB: PoolAsk = { want: 9, memory: flatMemory(4 * GiB), lockIds: ['cargo:/repo/target/release'] };
    const disjoint: PoolAsk = { want: 2, memory: flatMemory(1 * GiB), lockIds: ['cargo:/other/target/release'] };

    // While cargoA holds the lock, cargoB is skipped (0 CPU, 0 RAM) and disjoint peer behind it IS admitted.
    const res = admit(
      [cargoB, disjoint],
      4,
      { capacity: 32 * GiB, held: 4 * GiB },
      {
        holders: 1,
        alone: false,
        locks: new Set(['cargo:/repo/target/release']),
      },
    );
    expect(res.waiting).toBe('lock');
    expect(res.grants).toHaveLength(1);
    expect(res.grants[0]?.index).toBe(1);
    expect(res.grants[0]?.request).toBe(disjoint);
    expect(res.grants[0]?.tokens).toBe(2);

    // Within one admission pass, two conflicting lock holders never admit together.
    const batch = admit([cargoA, cargoB, disjoint], 16, { capacity: 32 * GiB, held: 0 });
    expect(batch.grants.map((g) => g.index)).toEqual([0, 2]);
    expect(batch.waiting).toBe('lock');

    // A lock-skipped head NEVER masks a CPU wakeup needed by a runnable disjoint peer behind it.
    const cpuWake = admit(
      [cargoB, disjoint],
      0,
      { capacity: 32 * GiB, held: 4 * GiB },
      { holders: 1, alone: false, locks: new Set(['cargo:/repo/target/release']) },
    );
    expect(cpuWake.grants).toEqual([]);
    expect(cpuWake.waiting).toBe('lock');
    expect(cpuWake.needsCpu).toBe(true);

    // A lock-skipped ordinary leaf preserves the lending barrier: no lent case behind it is granted.
    const lentCase: PoolAsk = { want: 1, memory: flatMemory(0), lend: true, left: 500 };
    const lendBarrier = admit(
      [cargoB, lentCase],
      4,
      { capacity: 32 * GiB, held: 4 * GiB },
      { holders: 1, alone: false, locks: new Set(['cargo:/repo/target/release']) },
      true,
    );
    expect(lendBarrier.grants).toEqual([]);
    expect(lendBarrier.waiting).toBe('lock');
  });

  it('never overflows 48-bit Nat arithmetic on extreme valid uint32/uint64 inputs and keeps absent release exact', () => {
    const huge = Number.MAX_SAFE_INTEGER;
    const maxU32 = 4_294_967_295;
    const propAsk: PoolAsk = { want: maxU32, memory: proportionalMemory(huge, maxU32), floor: huge, left: huge };
    const affAsk: PoolAsk = { want: maxU32, memory: affineMemory(huge, huge), floor: huge, left: huge };
    const flatAsk: PoolAsk = { want: maxU32, memory: flatMemory(huge), floor: huge, left: huge };
    const extremeQueue: PoolAsk[] = [propAsk, affAsk, flatAsk];
    expect(() => admit(extremeQueue, 64, { capacity: huge, held: 0 })).not.toThrow();
    expect(() => admitKib(extremeQueue, 64, { capacity: huge, held: 0 })).not.toThrow();
    expect(() => chargeAt(propAsk, maxU32)).not.toThrow();
    expect(() => chargeAtKib(affAsk, maxU32)).not.toThrow();
    expect(() => tokensFittingKib(propAsk, maxU32, huge)).not.toThrow();
    expect(() => place(extremeQueue, propAsk)).not.toThrow();

    // Absent-ID release is a true exact no-op: unrelated holder bytes are never rounded!
    const exactHolders = [{ id: 1, tokens: 2, charge: 1_048_577, exclusive: false }];
    const absent = releaseHeldGrant(99, 2, 1_048_577, exactHolders);
    expect(absent).toEqual({ released: false, free: 2, held: 1_048_577, holders: exactHolders });
    // Present release under 16 TiB is also 1-byte exact.
    const presentHolders = [
      { id: 1, tokens: 2, charge: 1_048_577, exclusive: false },
      { id: 2, tokens: 2, charge: 2_000_003, exclusive: false },
    ];
    const released = releaseHeldGrant(1, 0, 3_048_580, presentHolders);
    expect(released).toEqual({
      released: true,
      free: 2,
      held: 2_000_003,
      holders: [{ id: 2, tokens: 2, charge: 2_000_003, exclusive: false }],
    });
  });

  it('excludes rusage-fallback and unenforced observations from affine fitting and fails closed on null Rust capacity', () => {
    const withFallback = estimateMemoryRequest({
      workload: 'rust-build',
      demandJobs: 8,
      capacityBytes: 32 * GiB,
      observations: [
        { jobs: 2, peakBytes: 4 * GiB, source: 'tree', enforcedJobs: true },
        { jobs: 8, peakBytes: 2 * GiB, source: 'rusage-fallback', enforcedJobs: true },
        { jobs: 6, peakBytes: 3 * GiB, source: 'tree', enforcedJobs: false },
      ],
    });
    // Only the single credible enforced `tree` point survives -> single-point, NOT affine-envelope!
    expect(withFallback.basis).toBe('single-point');
    expect(
      recordPeakObservation([], { jobs: 4, peakBytes: 4 * GiB, source: 'rusage-fallback', enforcedJobs: true }, true),
    ).toEqual([]);

    // Null capacity on cold Rust compile fails closed (conservative 18 GiB, never 0 bytes).
    const noCap = estimateMemoryRequest({
      workload: 'rust-precompile',
      demandJobs: 8,
      capacityBytes: null,
      observations: [],
    });
    expect(noCap.basis).toBe('cold-rust');
    expect(noCap.memory).toEqual(flatMemory(18 * GiB));

    // Path-qualified napi build commands classify as cargo runners (not process).
    expect(
      runnerDemand('packages/native/node_modules/.bin/napi build --release --platform', undefined, 8, {}).kind,
    ).toBe('cargo');
    expect(runnerDemand('./node_modules/.bin/napi build --bin cowshed --release', undefined, 8, {}).kind).toBe('cargo');
    expect(
      runnerDemand(
        'node ../../../node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-prepare-ttsc-hosts.js .',
        undefined,
        16,
        {},
      ),
    ).toEqual({ kind: 'go-build', want: 16 });
    expect(runnerDemand('bun src/__tests__/prepare-ttsc-plugin-hosts.ts --group typia', undefined, 16, {})).toEqual({
      kind: 'go-build',
      want: 16,
    });
    expect(runnerDemand('ttsc prepare -p tsconfig.lib.json', undefined, 16, {})).toEqual({
      kind: 'go-build',
      want: 16,
    });
  });

  it('enforces exclusive oversize (1 job only on empty holder set) and release-once accounting', () => {
    const huge: PoolAsk = { want: 8, memory: flatMemory(40 * GiB) };
    const tiny: PoolAsk = { want: 1, memory: flatMemory(0) };

    // Non-empty holder set (even 0-byte holder) blocks oversized request.
    const blocked = admit([huge], 8, { capacity: 32 * GiB, held: 0 }, { holders: 1, alone: false });
    expect(blocked.grants).toEqual([]);
    expect(blocked.waiting).toBe('memory');

    // Empty holder set allows 1 job and blocks neighbors until release.
    const alone = admit([huge, tiny], 8, { capacity: 32 * GiB, held: 0 }, { holders: 0, alone: false });
    expect(alone.grants).toHaveLength(1);
    expect(alone.grants[0]).toMatchObject({ index: 0, tokens: 1, charge: 40 * GiB, oversized: true });
    expect(alone.waiting).toBe('memory');

    // Release-once returns tokens and charge exactly once.
    const holders = [{ id: 7, tokens: 4, charge: 8 * GiB, exclusive: false }];
    const first = releaseHeldGrant(7, 4, 8 * GiB, holders);
    expect(first).toEqual({ released: true, free: 8, held: 0, holders: [] });
    const second = releaseHeldGrant(7, first.free, first.held, first.holders);
    expect(second).toEqual({ released: false, free: 8, held: 0, holders: [] });
  });

  it('implements cold -> single-point -> upper-envelope affine learned workload estimation', () => {
    // 1. Cold Rust precompile on 32 GiB / 8 cores: 8 jobs, flat min(52% cap, 18 GiB).
    const coldRust = estimateMemoryRequest({
      workload: 'rust-precompile',
      demandJobs: 8,
      capacityBytes: 32 * GiB,
      observations: [],
    });
    expect(coldRust.basis).toBe('cold-rust');
    expect(coldRust.wantJobs).toBe(8);
    expect(coldRust.memory).toEqual(flatMemory(Math.floor((32 * 1024 * 52) / 100) * 1024 * 1024));

    // Once Rust precompile has 1 credible measurement (6 jobs -> 5.4 GiB), no 17.87 GiB flat pin.
    const measuredRust = estimateMemoryRequest({
      workload: 'rust-precompile',
      demandJobs: 8,
      capacityBytes: 32 * GiB,
      observations: [{ jobs: 6, peakBytes: Math.round(5.4 * GiB), source: 'tree', enforcedJobs: true }],
    });
    expect(measuredRust.basis).toBe('single-point');
    expect(measuredRust.wantJobs).toBe(8);
    expect(chargeAt({ want: measuredRust.wantJobs, memory: measuredRust.memory }, 8)).toBeLessThan(8 * GiB);

    // 2. Cold Go compile: <= 4 jobs at 4 GiB/job.
    const coldGo = estimateMemoryRequest({
      workload: 'go-compile',
      demandJobs: 16,
      capacityBytes: 34_360_000_000,
      observations: [],
    });
    expect(coldGo).toEqual({
      wantJobs: 4,
      memory: affineMemory(0, 4 * GiB),
      floorBytes: 0,
      basis: 'cold-go',
    });

    // 3. Go 1-worker historical peaks (2.696 GB and 2.618 GB) -> bounded 4+4 (21.25 GB total, both fit on 34.36 GB).
    const go1 = estimateMemoryRequest({
      workload: 'go-compile',
      demandJobs: 16,
      capacityBytes: 34_360_000_000,
      observations: [{ jobs: 1, peakBytes: 2_696_000_000, source: 'tree', enforcedJobs: true }],
    });
    const go2 = estimateMemoryRequest({
      workload: 'go-compile',
      demandJobs: 16,
      capacityBytes: 34_360_000_000,
      observations: [{ jobs: 1, peakBytes: 2_618_000_000, source: 'tree', enforcedJobs: true }],
    });
    expect(go1.wantJobs).toBe(4);
    expect(go2.wantJobs).toBe(4);
    const goAdmit = admit(
      [
        { want: go1.wantJobs, memory: go1.memory, floor: go1.floorBytes },
        { want: go2.wantJobs, memory: go2.memory, floor: go2.floorBytes },
      ],
      16,
      { capacity: 34_360_000_000, held: 0 },
    );
    expect(goAdmit.grants).toHaveLength(2);
    expect(goAdmit.grants.map((g) => g.tokens)).toEqual([4, 4]);
    const totalGoCharge = goAdmit.grants.reduce((sum, g) => sum + g.charge, 0);
    expect(totalGoCharge).toBeLessThan(21_500_000_000);

    // 4. 2+ comparable widths -> upper-envelope affine fit with 9/8 headroom and 2x width cap.
    const history: readonly PeakObservation[] = [
      { jobs: 2, peakBytes: 2 * GiB, source: 'tree', enforcedJobs: true },
      { jobs: 4, peakBytes: 4 * GiB, source: 'tree', enforcedJobs: true },
      { jobs: 6, peakBytes: 4 * GiB, source: 'tree', enforcedJobs: true },
    ];
    // rawS = ceil((4 - 2) GiB / 4) = 0.5 GiB; residuals at 2,4,6: 1 GiB, 2 GiB, 1 GiB -> rawB = 2 GiB.
    // With 9/8 headroom: B = 2.25 GiB, S = 0.5625 GiB; want capped at 2 * 6 = 12.
    const fitted = estimateMemoryRequest({
      workload: 'rust-build',
      demandJobs: 32,
      capacityBytes: 64 * GiB,
      observations: history,
    });
    expect(fitted.basis).toBe('affine-envelope');
    expect(fitted.wantJobs).toBe(12);
    expect(fitted.memory).toEqual(affineMemory((2 * GiB * 9) / 8, (0.5 * GiB * 9) / 8));

    // Never trains on non-credible or missing observations; keeps bounded distinct widths.
    let h: readonly PeakObservation[] = [];
    h = recordPeakObservation(h, { jobs: 1, peakBytes: 1024, source: 'tree', enforcedJobs: true }, false);
    expect(h).toEqual([]);
    for (let j = 1; j <= 10; j += 1) {
      h = recordPeakObservation(h, { jobs: j, peakBytes: j * GiB, source: 'tree', enforcedJobs: true }, true);
    }
    expect(h).toHaveLength(8);
    expect(h[0]?.jobs).toBe(3);
  });

  it('defaults to strict FIFO on WaitMemory and backfills smaller requests only when allowBackfill=true', () => {
    const queue: PoolAsk[] = [
      { want: 1, memory: 6 * GiB },
      { want: 1, memory: 2 * GiB },
      { want: 1, memory: 1 * GiB },
    ];
    const ledger: MemoryLedger = { capacity: 8 * GiB, held: 4 * GiB };

    const fifo = admit(queue, 8, ledger);
    expect(fifo.grants).toHaveLength(0);
    expect(fifo.waiting).toBe('memory');

    const backfilled = admitBackfill(queue, 8, ledger);
    expect(backfilled.waiting).toBe('memory');
    expect(backfilled.grants.map((g) => g.request)).toEqual([queue[1], queue[2]]);
    expect(backfilled.grants.reduce((sum, g) => sum + g.charge, 0)).toBe(3 * GiB);
  });

  it('keeps WaitAlone strictly exclusive even when allowBackfill=true', () => {
    const aloneHead: PoolAsk = { want: 2, memory: 0, alone: true };
    const small: PoolAsk = { want: 1, memory: 0 };

    const blockedByHold = admitBackfill([small], 8, null, { holders: 1, alone: true });
    expect(blockedByHold.grants).toEqual([]);
    expect(blockedByHold.waiting).toBe('alone');

    const blockedHead = admitBackfill([aloneHead, small], 8, null, { holders: 1, alone: false });
    expect(blockedHead.grants).toEqual([]);
    expect(blockedHead.waiting).toBe('alone');

    const grantedHead = admitBackfill([aloneHead, small], 8, null, { holders: 0, alone: false });
    expect(grantedHead.grants.map((g) => g.request)).toEqual([aloneHead]);
    expect(grantedHead.waiting).toBe('alone');
  });

  it('conserves CPU tokens and respects KiB capacity over random queues with and without backfill', () => {
    const askArb = fc.record({
      want: fc.integer({ min: 1, max: 6 }),
      memory: fc.integer({ min: 0, max: 32 }),
      alone: fc.boolean(),
      lend: fc.boolean(),
      left: fc.integer({ min: 0, max: 500 }),
    });
    fc.assert(
      fc.property(
        fc.array(askArb, { maxLength: 16 }),
        fc.integer({ min: 0, max: 12 }),
        fc.integer({ min: 1, max: 32 }),
        fc.boolean(),
        (arrivals, free, cap, backfill) => {
          const queue: PoolAsk[] = [];
          for (const a of arrivals) {
            queue.splice(place(queue, a), 0, a);
          }
          const res = admitKib(queue, free, { capacity: cap, held: 0 }, { holders: 0, alone: false }, true, backfill);
          const used = res.grants.reduce((s, g) => s + g.tokens, 0);
          expect(used).toBeLessThanOrEqual(free);
          const idle = new IdleBesideStarved(0);
          idle.observe(10, free - used, res.waiting !== null);
          expect(idle.tokenMs(20)).toBeGreaterThanOrEqual(0);
        },
      ),
      { seed: 20261215 },
    );
  });
});

describe('staging-gate decoupled I/O slots', () => {
  it('admits staging asks independently of CPU tokens and conserves slots and KiB memory', () => {
    const asks = [
      { slots: 2, memoryKib: 1024 },
      { slots: 2, memoryKib: 2048 },
      { slots: 1, memoryKib: 512 },
    ];
    const r1 = admitStaging(asks, 3, { capacityKib: 4096, heldKib: 0 });
    expect(r1.grants).toHaveLength(1);
    expect(r1.freeSlots).toBe(1);
    expect(r1.heldKib).toBe(1024);
    expect(r1.waiting).toBe('slots');

    const r2 = admitStaging(asks, 8, { capacityKib: 2500, heldKib: 0 });
    expect(r2.grants).toHaveLength(1);
    expect(r2.freeSlots).toBe(6);
    expect(r2.waiting).toBe('memory');
  });
});

describe('runner-sizing for ttsc, scriptc, and zig multi-core runners', () => {
  it('classifies and sizes ttsc, scriptc, and zig invocations cleanly', () => {
    const ttsc = runnerDemand('ttsc -p tsconfig.lib.json --emit', undefined, 16, { GOMAXPROCS: '8' });
    expect(ttsc).toEqual({ kind: 'ttsc', want: 8 });
    expect(sizeRunner(ttsc, 'ttsc -p tsconfig.lib.json --emit', 4)).toEqual({
      command: 'ttsc -p tsconfig.lib.json --emit',
      env: { BOUNDED_EXEC_CPU_TOKENS: '4', GOMAXPROCS: '4' },
    });

    const scriptc = runnerDemand('scriptc build --jobs=12 src/main.ts', undefined, 16, {});
    expect(scriptc).toEqual({ kind: 'scriptc', want: 12 });
    expect(sizeRunner(scriptc, 'scriptc build --jobs=12 src/main.ts', 6)).toEqual({
      command: 'scriptc build --jobs=6 src/main.ts',
      env: {
        BOUNDED_EXEC_CPU_TOKENS: '6',
        RAYON_NUM_THREADS: '6',
        TOKIO_WORKER_THREADS: '6',
        GOMAXPROCS: '6',
      },
    });

    const zig = runnerDemand('zig build -Doptimize=ReleaseFast', undefined, 16, {});
    expect(zig).toEqual({ kind: 'zig', want: 16 });
    expect(sizeRunner(zig, 'zig build -Doptimize=ReleaseFast', 5)).toEqual({
      command: 'zig build -j5 -Doptimize=ReleaseFast',
      env: { BOUNDED_EXEC_CPU_TOKENS: '5' },
    });
  });
});

describe('bounds, memory-retry, and suite-minimum', () => {
  it('evaluates bounds transitions, outside OOM detection, and hoisted LPT suite minimum', () => {
    expect(effectiveCpuActiveMs({ idleMs: 1000 })).toBe(3000);
    const armed = stepBounds(
      UNARMED,
      { idleMs: 1000, totalMs: 5000 },
      {
        kind: 'spawn',
        at: 100,
        wallAt: 200,
        testing: true,
        fixture: false,
        queued: false,
        fixtureFirst: false,
      },
    );
    expect(earliestBound(armed, 100, 200)).toEqual({ kind: 'idle', remainingMs: 1000 });

    const waiting = stepAdmissionWait(NO_ADMISSION_WAIT, { kind: 'snapshot', at: 10, waiting: true });
    const stopped = stepAdmissionWait(waiting, { kind: 'stop', at: 35 });
    expect(admissionWaitMs(stopped, 999)).toBe(25);

    expect(killedFromOutside({ sentSignal: false, bounded: false, exitSignal: 'SIGKILL', code: 137 })).toBe(true);
    expect(killedFromOutside({ sentSignal: true, bounded: false, exitSignal: 'SIGKILL', code: 137 })).toBe(false);

    const manyShort = new Array<number>(6_000).fill(300);
    expect(suiteWall(manyShort, 18)).toBe(100_200);
    expect(suiteMinimum(manyShort, 18, 180_000)).toBe(1);
    expect(fewestThreadsWithin(manyShort, 18, 130_200)).toBe(14);
    expect(wholeSuiteMinimum(manyShort, 18, 180_000, 30_000)).toBe(14);
  });
});

describe('host-cores and host-memory-linux', () => {
  it('parses physical cores excluding hyperthreads and clamps to logical availability', () => {
    const cpuinfo = Array.from(
      { length: 16 },
      (_, i) => `processor\t: ${i}\nphysical id\t: 0\ncore id\t: ${i % 8}\ncpu cores\t: 8\n`,
    ).join('\n');
    expect(parseLinuxPhysicalCores(cpuinfo)).toBe(8);
    expect(physicalCores({ platform: 'linux', logical: 16, readCpuinfo: () => cpuinfo })).toBe(8);
    expect(physicalCores({ platform: 'linux', logical: 4, readCpuinfo: () => cpuinfo })).toBe(4);
  });

  it('parses cgroup v2 limits, ZFS ARC, PSI pressure, effective memory, and leaf cgroup stats', async () => {
    expect(parseCgroupMemoryMaxBytes('max\n')).toBeNull();
    expect(parseCgroupMemoryMaxBytes('9223372036854771712\n')).toBeNull();
    expect(parseCgroupMemoryMaxBytes(`${16 * GiB}\n`)).toBe(BigInt(16 * GiB));

    const arc = parseZfsArcstats('name type data\nsize 4 21474836480\nc_min 4 4294967296\n');
    expect(arc).toEqual({
      sizeBytes: 20 * GiB,
      cMinBytes: 4 * GiB,
      reclaimableBytes: 16 * GiB,
    });

    const psi = parseLinuxPsi(
      'some avg10=10.00 avg60=5.00 avg300=1.00 total=12345\nfull avg10=5.00 avg60=2.00 avg300=0.50 total=6789\n',
    );
    expect(psi?.some.avg10).toBe(10);
    expect(psi?.full?.avg10).toBe(5);

    const files: Record<string, string> = {
      '/proc/meminfo': `MemTotal:       ${64 * 1024 * 1024} kB\nMemAvailable:   ${16 * 1024 * 1024} kB\nAnonPages:      ${10 * 1024 * 1024} kB\nShmem:          ${1 * 1024 * 1024} kB\n`,
      '/proc/self/cgroup': '0::/job-1\n',
      '/proc/self/mountinfo': '30 24 0:26 / /sys/fs/cgroup rw,nosuid - cgroup2 cgroup2 rw\n',
      '/sys/fs/cgroup/job-1/memory.max': `${48 * GiB}\n`,
      '/sys/fs/cgroup/job-1/memory.current': `${8 * GiB}\n`,
      '/sys/fs/cgroup/job-1/memory.stat': `anon ${6 * GiB}\nshmem ${1 * GiB}\n`,
      '/proc/spl/kstat/zfs/arcstats': `size 4 ${20 * GiB}\nc_min 4 ${4 * GiB}\n`,
      '/proc/pressure/memory':
        'some avg10=10.00 avg60=0.00 avg300=0.00 total=100\nfull avg10=5.00 avg60=0.00 avg300=0.00 total=50\n',
      '/proc/pressure/cpu': 'some avg10=2.50 avg60=1.00 avg300=0.50 total=400\n',
      '/proc/42/status': 'Name:\tbun\nVmRSS:\t  512 kB\n',
      '/sys/fs/cgroup/leaf/memory.peak': '2048000\n',
      '/sys/fs/cgroup/leaf/memory.current': '1024000\n',
      '/sys/fs/cgroup/leaf/memory.events': 'low 0\nhigh 1\nmax 2\noom 1\noom_kill 1\n',
      '/sys/fs/cgroup/leaf/cpu.stat':
        'usage_usec 9000\nuser_usec 6000\nsystem_usec 3000\nnr_throttled 2\nthrottled_usec 400\n',
      '/sys/fs/cgroup/leaf/io.stat':
        '259:0 rbytes=1000 wbytes=2000 rios=10 wios=20\n259:1 rbytes=500 wbytes=300 rios=5 wios=3\n',
    };
    const readSync = (p: string): FileRead =>
      files[p] === undefined ? { ok: false, code: 'ENOENT', message: 'missing' } : { ok: true, text: files[p] };
    const readAsync = async (p: string): Promise<FileRead> => readSync(p);

    const runMem = await linuxRunMemory(readAsync);
    expect(runMem).toEqual({ ok: true, memory: { bytes: 48 * GiB, source: '/sys/fs/cgroup/job-1/memory.max' } });
    expect(linuxLiveUsage(readSync, '/sys/fs/cgroup/job-1/memory.max')).toEqual({
      ok: true,
      usage: { anon: 6 * GiB, shmem: 1 * GiB, source: '/sys/fs/cgroup/job-1/memory.stat' },
    });
    expect(linuxResidentUsage(readSync, 42)).toEqual({ ok: true, bytes: 512 * KIB, source: '/proc/42/status' });
    expect(linuxPeakBytes(1024, '1.3.9')).toBe(1024 * KIB);
    expect(linuxPeakBytes(1024, '1.4.6')).toBe(1024);

    const effective = await readLinuxEffectiveMemory(readAsync);
    expect(effective).not.toBeNull();
    // hostPool = min(64 GiB, 16 GiB avail + 16 GiB ZFS reclaimable) = 32 GiB; cgroupHeadroom = 40 GiB -> raw = 32 GiB
    // penalty = (5*2 + 10*0.5)/100 = 0.15 -> pressureFactor = 0.85
    expect(effective?.pressureFactor).toBeCloseTo(0.85, 6);
    expect(effective?.effectiveAvailableBytes).toBe(Math.floor(32 * GiB * 0.85));

    const leaf = readLeafCgroupStats('/sys/fs/cgroup/leaf', readSync);
    expect(leaf).toEqual({
      memoryPeakBytes: 2_048_000,
      memoryCurrentBytes: 1_024_000,
      oomKillCount: 1,
      oomCount: 1,
      cpuUsageUsec: 9000,
      cpuUserUsec: 6000,
      cpuSystemUsec: 3000,
      cpuNrThrottled: 2,
      cpuThrottledUsec: 400,
      ioReadBytes: 1500,
      ioWriteBytes: 2300,
      ioReadOps: 15,
      ioWriteOps: 23,
    });
  });
});

describe('KiB APIs exact fit vs unrounded BigInt oracle and non-credible provenance rejection', () => {
  const oracleCharge = (ask: PoolAsk, tokens: bigint): bigint => {
    if (tokens <= 0n) return 0n;
    const floor = BigInt(Math.max(0, Math.floor(ask.floor ?? 0)));
    const mem = ask.memory;
    let raw: bigint;
    if (typeof mem === 'number') {
      const bytes = BigInt(Math.max(0, Math.floor(mem)));
      const par = Math.max(0, Math.floor(ask.parallelism ?? 0));
      if (par >= 1) {
        const m = BigInt(par);
        const scaled = (bytes * tokens + m - 1n) / m;
        raw = scaled > bytes ? scaled : bytes;
      } else {
        raw = bytes;
      }
    } else if (mem.kind === 'flat') {
      raw = BigInt(Math.max(0, Math.floor(mem.bytes)));
    } else if (mem.kind === 'proportional') {
      const p = BigInt(Math.max(0, Math.floor(mem.peakBytes)));
      const m = BigInt(Math.max(1, Math.floor(mem.measuredJobs)));
      const scaled = (p * tokens + m - 1n) / m;
      raw = scaled > p ? scaled : p;
    } else {
      raw = BigInt(Math.max(0, Math.floor(mem.baseBytes))) + BigInt(Math.max(0, Math.floor(mem.perJobBytes))) * tokens;
    }
    return raw > floor ? raw : floor;
  };

  const oracleFit = (ask: PoolAsk, most: bigint, room: bigint): bigint => {
    if (most <= 0n) return 0n;
    const floor = BigInt(Math.max(0, Math.floor(ask.floor ?? 0)));
    if (room < floor) return 0n;
    const mem = ask.memory;
    if (typeof mem === 'number') {
      const bytes = BigInt(Math.max(0, Math.floor(mem)));
      const par = Math.max(0, Math.floor(ask.parallelism ?? 0));
      if (par >= 1) {
        if (bytes === 0n) return most;
        if (room < bytes) return 0n;
        const fit = (room * BigInt(par)) / bytes;
        return fit < most ? fit : most;
      }
      return bytes <= room ? most : 0n;
    }
    if (mem.kind === 'flat') {
      return BigInt(Math.max(0, Math.floor(mem.bytes))) <= room ? most : 0n;
    }
    if (mem.kind === 'proportional') {
      const p = BigInt(Math.max(0, Math.floor(mem.peakBytes)));
      if (p === 0n) return most;
      if (room < p) return 0n;
      const fit = (room * BigInt(Math.max(1, Math.floor(mem.measuredJobs)))) / p;
      return fit < most ? fit : most;
    }
    const b = BigInt(Math.max(0, Math.floor(mem.baseBytes)));
    if (room < b) return 0n;
    const s = BigInt(Math.max(0, Math.floor(mem.perJobBytes)));
    if (s === 0n) return most;
    const fit = (room - b) / s;
    return fit < most ? fit : most;
  };

  it('never byte-normalizes KiB inputs: exact 1,048,577 KiB flat fits 4 jobs in 1,048,577 KiB room without oversize', () => {
    const ask: PoolAsk = { want: 4, memory: flatMemory(1_048_577) };
    expect(chargeAtKib(ask, 4)).toBe(1_048_577);
    expect(tokensFittingKib(ask, 4, 1_048_577)).toBe(4);
    const res = admitKib([ask], 4, { capacity: 1_048_577, held: 0 });
    expect(res.grants).toHaveLength(1);
    expect(res.grants[0]?.tokens).toBe(4);
    expect(res.grants[0]?.charge).toBe(1_048_577);
    expect(res.grants[0]?.oversized).toBe(false);
    expect(res.waiting).toBeNull();
  });

  it('matches exact unrounded BigInt oracle across small, MiB-threshold, and uint64/MAX_SAFE_INTEGER boundaries', () => {
    // Scalar helpers with `tokens !== ask.want` MUST guard on the actual scalar width (not `ask.want`)!
    const hugePropAsk: PoolAsk = { want: 1, memory: proportionalMemory(2 ** 43, 1) };
    expect(chargeAtKib(hugePropAsk, 64)).toBe(2 ** 49);
    expect(tokensFittingKib(hugePropAsk, 64, 2 ** 49)).toBe(64);
    expect(tokensFittingKib(hugePropAsk, 64, 2 ** 49 - 1)).toBe(63);

    // Multi-holder release across the 2^44 boundary MUST preserve exact unrounded `held === sum(holders)` with zero drift!
    const boundaryHolders = [
      { id: 1, tokens: 2, charge: 2 ** 44 + 1, exclusive: false },
      { id: 2, tokens: 1, charge: 1, exclusive: false },
    ];
    const releasedFirst = releaseHeldGrant(1, 0, 2 ** 44 + 2, boundaryHolders);
    expect(releasedFirst.released).toBe(true);
    expect(releasedFirst.free).toBe(2);
    expect(releasedFirst.held).toBe(1);
    expect(releasedFirst.holders).toEqual([{ id: 2, tokens: 1, charge: 1, exclusive: false }]);
    const releasedSecond = releaseHeldGrant(2, releasedFirst.free, releasedFirst.held, releasedFirst.holders);
    expect(releasedSecond.released).toBe(true);
    expect(releasedSecond.free).toBe(3);
    expect(releasedSecond.held).toBe(0);
    expect(releasedSecond.holders).toEqual([]);

    const exactCases: readonly { ask: PoolAsk; most: number; room: number }[] = [
      { ask: { want: 4, memory: flatMemory(1_048_577) }, most: 4, room: 1_048_577 },
      { ask: { want: 4, memory: flatMemory(1_048_577) }, most: 4, room: 1_048_576 },
      { ask: { want: 8, memory: proportionalMemory(1_048_577, 2) }, most: 8, room: 2_097_154 },
      { ask: { want: 8, memory: affineMemory(1_048_577, 524_289) }, most: 8, room: 3_145_733 },
      { ask: { want: 1_000_000, memory: proportionalMemory(0x1_0000_0000, 3) }, most: 1_000_000, room: 0x10_0000_0000 },
      {
        ask: { want: 1_000_000, memory: affineMemory(1_000_000_000_000, 1_000_000) },
        most: 1_000_000,
        room: 2_000_000_000_000,
      },
    ];
    const maxSafe = BigInt(Number.MAX_SAFE_INTEGER);
    for (const c of exactCases) {
      const expectedFit = oracleFit(c.ask, BigInt(c.most), BigInt(c.room));
      expect(tokensFittingKib(c.ask, c.most, c.room)).toBe(Number(expectedFit > maxSafe ? maxSafe : expectedFit));
      const expectedCharge = oracleCharge(c.ask, BigInt(c.most));
      expect(chargeAtKib(c.ask, c.most)).toBe(Number(expectedCharge > maxSafe ? maxSafe : expectedCharge));
      const adm = admitKib([c.ask], c.most, { capacity: c.room, held: 0 });
      if (expectedFit > 0n) {
        expect(adm.grants).toHaveLength(1);
        expect(adm.grants[0]?.tokens).toBe(Number(expectedFit));
        expect(adm.grants[0]?.oversized).toBe(false);
        const grantedCharge = oracleCharge(c.ask, expectedFit);
        expect(adm.grants[0]?.charge).toBe(Number(grantedCharge > maxSafe ? maxSafe : grantedCharge));
      } else {
        expect(adm.grants).toHaveLength(1);
        expect(adm.grants[0]?.tokens).toBe(1);
        expect(adm.grants[0]?.oversized).toBe(true);
      }
    }

    // Extreme > 2^44 inputs match the exact BigInt oracle on tokens, charge, AND oversized via the single proven Bend2 kernel!
    const extremeScalar = { want: 4, memory: flatMemory(Number.MAX_SAFE_INTEGER) };
    expect(tokensFittingKib(extremeScalar, 4, Number.MAX_SAFE_INTEGER)).toBe(4);
    expect(tokensFittingKib(extremeScalar, 4, Number.MAX_SAFE_INTEGER - 1)).toBe(0);
    expect(chargeAtKib(extremeScalar, 4)).toBe(Number.MAX_SAFE_INTEGER);
    const extremeAdm = admitKib([extremeScalar], 4, { capacity: Number.MAX_SAFE_INTEGER, held: 0 });
    expect(extremeAdm.grants).toHaveLength(1);
    expect(extremeAdm.grants[0]?.tokens).toBe(4);
    expect(extremeAdm.grants[0]?.oversized).toBe(false);
    expect(extremeAdm.grants[0]?.charge).toBe(Number.MAX_SAFE_INTEGER);
    const extremeOver = admitKib([extremeScalar], 4, { capacity: Number.MAX_SAFE_INTEGER - 1, held: 0 });
    expect(extremeOver.grants).toHaveLength(1);
    expect(extremeOver.grants[0]?.tokens).toBe(1);
    expect(extremeOver.grants[0]?.oversized).toBe(true);
    expect(extremeOver.grants[0]?.charge).toBe(Number.MAX_SAFE_INTEGER);

    // Multi-request wide batch: lock-blocked head + two concurrent huge grants + lending barrier stay exact!
    const hugeHalf = Math.floor(Number.MAX_SAFE_INTEGER / 2);
    const wideBatch = admitKib(
      [
        { want: 2, memory: flatMemory(hugeHalf), lockIds: ['L'] },
        { want: 3, memory: flatMemory(hugeHalf), lockIds: ['A'] },
        { want: 3, memory: flatMemory(hugeHalf), lockIds: ['B'] },
        { want: 1, memory: flatMemory(0), lend: true, left: 100 },
      ],
      8,
      { capacity: hugeHalf * 2, held: 0 },
      { holders: 1, alone: false, locks: ['L'] },
      true,
    );
    expect(
      wideBatch.grants.map((g) => ({ idx: g.index, tokens: g.tokens, charge: g.charge, over: g.oversized })),
    ).toEqual([
      { idx: 1, tokens: 3, charge: hugeHalf, over: false },
      { idx: 2, tokens: 3, charge: hugeHalf, over: false },
    ]);
    expect(wideBatch.waiting).toBe('lock');
    expect(wideBatch.needsCpu).toBe(false);

    // Exact wide backfill counterexample (`bounded_exec_schedule.bend`): A is skipped for memory (`WaitMemory`),
    // B backfills taking lock X; the batch MUST retain the FIRST wait reason (`'memory'`, NOT `'lock'`)
    // and match the unscaled Bend2 kernel identically on `grants`, `waiting`, and `needsCpu`!
    const hugeCap = 2 ** 45;
    const wideBackfill = admitKib(
      [
        { want: 1, memory: flatMemory(hugeCap), lockIds: ['X'] },
        { want: 1, memory: flatMemory(1), lockIds: ['X'] },
      ],
      2,
      { capacity: hugeCap, held: 1 },
      { holders: 1, alone: false },
      true,
      true,
    );
    const smallRef = admitKib(
      [
        { want: 1, memory: flatMemory(100), lockIds: ['X'] },
        { want: 1, memory: flatMemory(1), lockIds: ['X'] },
      ],
      2,
      { capacity: 100, held: 1 },
      { holders: 1, alone: false },
      true,
      true,
    );
    expect(wideBackfill.grants.map((g) => ({ idx: g.index, tokens: g.tokens, charge: g.charge }))).toEqual(
      smallRef.grants.map((g) => ({ idx: g.index, tokens: g.tokens, charge: g.charge })),
    );
    expect(wideBackfill.waiting).toBe('memory');
    expect(wideBackfill.waiting).toBe(smallRef.waiting);
    expect(wideBackfill.needsCpu).toBe(smallRef.needsCpu);

    // Mixed wide batch with skipped memory head + backfill grant + trailing CPU-starved peer preserves BOTH
    // `waiting === 'memory'` AND `needsCpu === true`, matching the exact small-scale Bend2 kernel!
    const wideMixed = admitKib(
      [
        { want: 1, memory: flatMemory(hugeCap), lockIds: ['X'] },
        { want: 2, memory: flatMemory(1), lockIds: ['X'] },
        { want: 1, memory: flatMemory(1), lockIds: ['Y'] },
      ],
      2,
      { capacity: hugeCap, held: 1 },
      { holders: 1, alone: false },
      true,
      true,
    );
    const smallMixedRef = admitKib(
      [
        { want: 1, memory: flatMemory(100), lockIds: ['X'] },
        { want: 2, memory: flatMemory(1), lockIds: ['X'] },
        { want: 1, memory: flatMemory(1), lockIds: ['Y'] },
      ],
      2,
      { capacity: 100, held: 1 },
      { holders: 1, alone: false },
      true,
      true,
    );
    expect(wideMixed.grants.map((g) => ({ idx: g.index, tokens: g.tokens }))).toEqual(
      smallMixedRef.grants.map((g) => ({ idx: g.index, tokens: g.tokens })),
    );
    expect(wideMixed.waiting).toBe('memory');
    expect(wideMixed.waiting).toBe(smallMixedRef.waiting);
    expect(wideMixed.needsCpu).toBe(true);
    expect(wideMixed.needsCpu).toBe(smallMixedRef.needsCpu);

    // Bend2 parity on memory-backfilled `lend`: `(memory-blocked lend, fitting ordinary, trailing lend)`
    // MUST disable lending after the memory backfill just like the narrow Bend2 kernel!
    const wideBackfillLend = admitKib(
      [
        { want: 1, memory: flatMemory(hugeCap), lend: true, left: 200 },
        { want: 1, memory: flatMemory(1) },
        { want: 1, memory: flatMemory(0), lend: true, left: 100 },
      ],
      4,
      { capacity: hugeCap, held: 1 },
      { holders: 1, alone: false },
      true,
      true,
    );
    const smallBackfillLend = admitKib(
      [
        { want: 1, memory: flatMemory(100), lend: true, left: 200 },
        { want: 1, memory: flatMemory(1) },
        { want: 1, memory: flatMemory(0), lend: true, left: 100 },
      ],
      4,
      { capacity: 100, held: 1 },
      { holders: 1, alone: false },
      true,
      true,
    );
    expect(wideBackfillLend.grants.map((g) => ({ idx: g.index, tokens: g.tokens }))).toEqual(
      smallBackfillLend.grants.map((g) => ({ idx: g.index, tokens: g.tokens })),
    );
    expect(wideBackfillLend.grants.map((g) => g.index)).toEqual([1]);
    expect(wideBackfillLend.waiting).toBe(smallBackfillLend.waiting);
    expect(wideBackfillLend.needsCpu).toBe(smallBackfillLend.needsCpu);

    // Lock-first parity: when a `lend` conflicts on BOTH an already-held lock X AND memory,
    // Bend2 checks locks BEFORE memory (`WaitLock` skip, NOT memory backfill), so `lendable`
    // stays true and BOTH the fitting ordinary request AND the trailing `lend` are granted!
    const wideLockBeforeMem = admitKib(
      [
        { want: 1, memory: flatMemory(hugeCap), lockIds: ['X'], lend: true, left: 200 },
        { want: 1, memory: flatMemory(1) },
        { want: 1, memory: flatMemory(0), lend: true, left: 100 },
      ],
      4,
      { capacity: hugeCap, held: 1 },
      { holders: 1, alone: false, locks: new Set(['X']) },
      true,
      true,
    );
    const smallLockBeforeMem = admitKib(
      [
        { want: 1, memory: flatMemory(100), lockIds: ['X'], lend: true, left: 200 },
        { want: 1, memory: flatMemory(1) },
        { want: 1, memory: flatMemory(0), lend: true, left: 100 },
      ],
      4,
      { capacity: 100, held: 1 },
      { holders: 1, alone: false, locks: new Set(['X']) },
      true,
      true,
    );
    expect(wideLockBeforeMem.grants.map((g) => ({ idx: g.index, tokens: g.tokens }))).toEqual(
      smallLockBeforeMem.grants.map((g) => ({ idx: g.index, tokens: g.tokens })),
    );
    expect(wideLockBeforeMem.grants.map((g) => g.index)).toEqual([1, 2]);
    expect(wideLockBeforeMem.waiting).toBe('lock');
    expect(wideLockBeforeMem.waiting).toBe(smallLockBeforeMem.waiting);
    expect(wideLockBeforeMem.needsCpu).toBe(smallLockBeforeMem.needsCpu);

    const exactScaleArb = fc.integer({ min: 0, max: 5_000_000 });
    const exactModelArb = fc.oneof(
      exactScaleArb.map((b) => flatMemory(b)),
      fc.tuple(exactScaleArb, fc.integer({ min: 1, max: 64 })).map(([p, m]) => proportionalMemory(p, m)),
      fc.tuple(exactScaleArb, fc.integer({ min: 0, max: 100_000 })).map(([b, s]) => affineMemory(b, s)),
    );
    fc.assert(
      fc.property(
        exactModelArb,
        fc.integer({ min: 0, max: 5_000_000 }),
        fc.integer({ min: 1, max: 64 }),
        exactScaleArb,
        (memory, floor, most, room) => {
          const ask: PoolAsk = { want: most, memory, floor };
          const expFit = oracleFit(ask, BigInt(most), BigInt(room));
          const expCharge = oracleCharge(ask, BigInt(most));
          expect(tokensFittingKib(ask, most, room)).toBe(Number(expFit > maxSafe ? maxSafe : expFit));
          expect(chargeAtKib(ask, most)).toBe(Number(expCharge > maxSafe ? maxSafe : expCharge));
          const adm = admitKib([ask], most, { capacity: room, held: 0 });
          const c1 = oracleCharge(ask, 1n);
          if (expFit > 0n) {
            expect(adm.grants[0]?.tokens).toBe(Number(expFit));
            expect(adm.grants[0]?.oversized).toBe(false);
          } else if (c1 > BigInt(room)) {
            expect(adm.grants[0]?.tokens).toBe(1);
            expect(adm.grants[0]?.oversized).toBe(true);
          }
        },
      ),
      { seed: 20261216, numRuns: 200 },
    );

    // Scalar exactness property across the full 2^44..2^52 range including mismatched `want !== most`.
    const hugeScaleArb = fc.integer({ min: 0x0fff_0000_0000, max: 0x0010_0000_0000_0000 });
    const hugeModelArb = fc.oneof(
      hugeScaleArb.map((b) => flatMemory(b)),
      fc.tuple(hugeScaleArb, fc.integer({ min: 1, max: 64 })).map(([p, m]) => proportionalMemory(p, m)),
      fc.tuple(hugeScaleArb, fc.integer({ min: 0, max: 100_000_000 })).map(([b, s]) => affineMemory(b, s)),
    );
    fc.assert(
      fc.property(
        hugeModelArb,
        fc.integer({ min: 0, max: 5_000_000 }),
        fc.integer({ min: 1, max: 64 }),
        fc.integer({ min: 1, max: 64 }),
        hugeScaleArb,
        (memory, floor, want, most, room) => {
          const ask: PoolAsk = { want, memory, floor };
          const expFit = oracleFit(ask, BigInt(most), BigInt(room));
          const expCharge = oracleCharge(ask, BigInt(most));
          expect(tokensFittingKib(ask, most, room)).toBe(Number(expFit > maxSafe ? maxSafe : expFit));
          expect(chargeAtKib(ask, most)).toBe(Number(expCharge > maxSafe ? maxSafe : expCharge));
          // Prove `admitKib` matches the exact unrounded BigInt oracle on tokens, charge, AND oversized across 2^44..2^52!
          const adm = admitKib([ask], most, { capacity: room, held: 0 });
          const effMost = BigInt(Math.min(want, most));
          const admFit = oracleFit(ask, effMost, BigInt(room));
          const c1 = oracleCharge(ask, 1n);
          if (admFit > 0n) {
            expect(adm.grants).toHaveLength(1);
            expect(adm.grants[0]?.tokens).toBe(Number(admFit));
            expect(adm.grants[0]?.oversized).toBe(false);
            const admCharge = oracleCharge(ask, admFit);
            expect(adm.grants[0]?.charge).toBe(Number(admCharge > maxSafe ? maxSafe : admCharge));
          } else if (c1 > BigInt(room)) {
            expect(adm.grants).toHaveLength(1);
            expect(adm.grants[0]?.tokens).toBe(1);
            expect(adm.grants[0]?.oversized).toBe(true);
            expect(adm.grants[0]?.charge).toBe(Number(c1 > maxSafe ? maxSafe : c1));
          } else {
            expect(adm.grants).toHaveLength(0);
          }
        },
      ),
      { seed: 20261217, numRuns: 100 },
    );
  });

  it('rejects unenforced and rusage-fallback samples before insertion and never promotes them to flat fallback', () => {
    const enforced = recordPeakObservation(
      [],
      { jobs: 4, peakBytes: 4 * GiB, source: 'tree', enforcedJobs: true },
      true,
    );
    expect(enforced).toHaveLength(1);
    // Unenforced observation at the same width MUST NOT overwrite the enforced observation.
    const afterUnenforced = recordPeakObservation(
      enforced,
      { jobs: 4, peakBytes: 9 * GiB, source: 'tree', enforcedJobs: false },
      true,
    );
    expect(afterUnenforced).toEqual(enforced);
    // Fallback observation MUST NOT be recorded either.
    const afterFallback = recordPeakObservation(
      enforced,
      { jobs: 8, peakBytes: 12 * GiB, source: 'rusage-fallback', enforcedJobs: true },
      true,
    );
    expect(afterFallback).toEqual(enforced);
    // Only unenforced / fallback observations in history must fall back to cold prior, never legacy-flat!
    const est = estimateMemoryRequest({
      workload: 'rust-build',
      demandJobs: 8,
      capacityBytes: 32 * GiB,
      observations: [{ jobs: 4, peakBytes: 2 * GiB, source: 'tree', enforcedJobs: false }],
    });
    expect(est.basis).toBe('cold-rust');
  });
});

describe('Bend2 proven singleflight_drain kernel (flight-kernel)', () => {
  const allPhases: readonly flightKernel.FlightPhase[] = [
    { $: 'FlightAbsent' },
    { $: 'FlightRunning' },
    { $: 'FlightSucceeded' },
    { $: 'FlightFailed' },
  ];

  it('enforces singleflight join dispatch, accounting conservation, and closing rejection across all phases', () => {
    const closingState: flightKernel.PoolLifecycleState = {
      $: 'PoolLifecycleState',
      closing: true,
      runningFlights: 2,
      activeReaders: 3,
    };
    for (const phase of allPhases) {
      expect(flightKernel.flight_join_step(closingState, phase)).toEqual({
        $: 'FlightJoinResult',
        state: closingState,
        action: { $: 'JoinRejectClosing' },
      });
    }

    const openState: flightKernel.PoolLifecycleState = {
      $: 'PoolLifecycleState',
      closing: false,
      runningFlights: 1,
      activeReaders: 2,
    };
    expect(flightKernel.flight_join_step(openState, { $: 'FlightAbsent' })).toEqual({
      $: 'FlightJoinResult',
      state: { $: 'PoolLifecycleState', closing: false, runningFlights: 2, activeReaders: 2 },
      action: { $: 'JoinAsLeader' },
    });
    expect(flightKernel.flight_join_step(openState, { $: 'FlightRunning' })).toEqual({
      $: 'FlightJoinResult',
      state: openState,
      action: { $: 'JoinAsFollower' },
    });
    expect(flightKernel.flight_join_step(openState, { $: 'FlightSucceeded' })).toEqual({
      $: 'FlightJoinResult',
      state: { $: 'PoolLifecycleState', closing: false, runningFlights: 1, activeReaders: 3 },
      action: { $: 'JoinCacheHitReader' },
    });
    expect(flightKernel.flight_join_step(openState, { $: 'FlightFailed' })).toEqual({
      $: 'FlightJoinResult',
      state: openState,
      action: { $: 'JoinCacheHitFailed' },
    });
  });

  it('prevents directory deletion until shutdown, running flights, and active readers all drain cleanly', () => {
    const initial: flightKernel.PoolLifecycleState = {
      $: 'PoolLifecycleState',
      closing: false,
      runningFlights: 0,
      activeReaders: 0,
    };
    const joined = flightKernel.flight_join_step(initial, { $: 'FlightAbsent' });
    expect(joined.action).toEqual({ $: 'JoinAsLeader' });
    const running = joined.state;
    expect(running).toEqual({
      $: 'PoolLifecycleState',
      closing: false,
      runningFlights: 1,
      activeReaders: 0,
    });
    expect(flightKernel.pool_can_delete_dir(running)).toBe(false);

    // Shutdown begins while flight is running: counts are preserved and dir cannot be deleted.
    const closingRunning = flightKernel.pool_begin_shutdown(running);
    expect(closingRunning).toEqual({
      $: 'PoolLifecycleState',
      closing: true,
      runningFlights: 1,
      activeReaders: 0,
    });
    expect(flightKernel.pool_can_delete_dir(closingRunning)).toBe(false);

    // Leader completes with 2 followers: atomically reserves 3 reader leases BEFORE releasing runningFlights.
    // Zero window where (runningFlights == 0, activeReaders == 0) while leader/followers copy!
    const afterSuccess = flightKernel.flight_complete_step(closingRunning, true, 2);
    expect(afterSuccess).toEqual({
      $: 'PoolLifecycleState',
      closing: true,
      runningFlights: 0,
      activeReaders: 3,
    });
    expect(flightKernel.pool_can_delete_dir(afterSuccess)).toBe(false);

    // Releasing readers one by one enables deletion ONLY on the final release.
    const r2 = flightKernel.flight_release_reader_step(afterSuccess);
    expect(r2.activeReaders).toBe(2);
    expect(flightKernel.pool_can_delete_dir(r2)).toBe(false);
    const r1 = flightKernel.flight_release_reader_step(r2);
    expect(r1.activeReaders).toBe(1);
    expect(flightKernel.pool_can_delete_dir(r1)).toBe(false);
    const r0 = flightKernel.flight_release_reader_step(r1);
    expect(r0.activeReaders).toBe(0);
    expect(flightKernel.pool_can_delete_dir(r0)).toBe(true);

    // Extra release saturates safely at 0.
    expect(flightKernel.flight_release_reader_step(r0)).toEqual(r0);

    // Failed flight adds zero readers and enables deletion immediately when closing with no other work.
    const afterFailure = flightKernel.flight_complete_step(closingRunning, false, 5);
    expect(afterFailure).toEqual({
      $: 'PoolLifecycleState',
      closing: true,
      runningFlights: 0,
      activeReaders: 0,
    });
    expect(flightKernel.pool_can_delete_dir(afterFailure)).toBe(true);
  });

  it('conserves running flights and reader leases across full stateful (join, follower, complete, disconnect, release, shutdown) sequences', () => {
    type Op =
      | { readonly kind: 'join'; readonly key: string }
      | { readonly kind: 'follower-disconnect'; readonly key: string }
      | { readonly kind: 'complete'; readonly key: string; readonly succeeded: boolean }
      | { readonly kind: 'release-reader' }
      | { readonly kind: 'shutdown' };

    const keyArb = fc.constantFrom('k1', 'k2', 'k3');
    const opArb: fc.Arbitrary<Op> = fc.oneof(
      fc.record({ kind: fc.constant('join' as const), key: keyArb }),
      fc.record({ kind: fc.constant('follower-disconnect' as const), key: keyArb }),
      fc.record({ kind: fc.constant('complete' as const), key: keyArb, succeeded: fc.boolean() }),
      fc.constant({ kind: 'release-reader' as const }),
      fc.constant({ kind: 'shutdown' as const }),
    );

    fc.assert(
      fc.property(fc.array(opArb, { minLength: 1, maxLength: 50 }), (ops) => {
        let state: flightKernel.PoolLifecycleState = {
          $: 'PoolLifecycleState',
          closing: false,
          runningFlights: 0,
          activeReaders: 0,
        };
        const flights = new Map<string, { status: 'running' | 'succeeded' | 'failed'; followers: number }>();
        let liveReaders = 0;

        const runningCount = (): number => {
          let count = 0;
          for (const flight of flights.values()) {
            if (flight.status === 'running') count += 1;
          }
          return count;
        };

        for (const op of ops) {
          if (op.kind === 'join') {
            const existing = flights.get(op.key);
            const phase: flightKernel.FlightPhase =
              existing === undefined
                ? { $: 'FlightAbsent' }
                : existing.status === 'running'
                  ? { $: 'FlightRunning' }
                  : existing.status === 'succeeded'
                    ? { $: 'FlightSucceeded' }
                    : { $: 'FlightFailed' };
            const res = flightKernel.flight_join_step(state, phase);
            state = res.state;
            if (res.action.$ === 'JoinAsLeader') {
              flights.set(op.key, { status: 'running', followers: 0 });
            } else if (res.action.$ === 'JoinAsFollower') {
              if (existing !== undefined) existing.followers += 1;
            } else if (res.action.$ === 'JoinCacheHitReader') {
              liveReaders += 1;
            }
          } else if (op.kind === 'follower-disconnect') {
            const existing = flights.get(op.key);
            if (existing !== undefined && existing.status === 'running' && existing.followers > 0) {
              existing.followers -= 1;
            }
          } else if (op.kind === 'complete') {
            const existing = flights.get(op.key);
            if (existing !== undefined && existing.status === 'running') {
              const followers = existing.followers;
              existing.followers = 0;
              existing.status = op.succeeded ? 'succeeded' : 'failed';
              state = flightKernel.flight_complete_step(state, op.succeeded, followers);
              if (op.succeeded) liveReaders += 1 + followers;
            }
          } else if (op.kind === 'release-reader') {
            if (liveReaders > 0) {
              liveReaders -= 1;
              state = flightKernel.flight_release_reader_step(state);
            }
          } else {
            state = flightKernel.pool_begin_shutdown(state);
          }

          expect(state.runningFlights).toBe(runningCount());
          expect(state.activeReaders).toBe(liveReaders);
          expect(flightKernel.pool_can_delete_dir(state)).toBe(
            state.closing && runningCount() === 0 && liveReaders === 0,
          );
        }

        // Drain any remaining flights and readers after shutdown and confirm deletion unlocks at the exact end.
        state = flightKernel.pool_begin_shutdown(state);
        for (const flight of flights.values()) {
          if (flight.status === 'running') {
            const followers = flight.followers;
            flight.followers = 0;
            flight.status = 'succeeded';
            state = flightKernel.flight_complete_step(state, true, followers);
            liveReaders += 1 + followers;
          }
        }
        while (liveReaders > 0) {
          expect(flightKernel.pool_can_delete_dir(state)).toBe(false);
          liveReaders -= 1;
          state = flightKernel.flight_release_reader_step(state);
        }
        expect(state.runningFlights).toBe(0);
        expect(state.activeReaders).toBe(0);
        expect(flightKernel.pool_can_delete_dir(state)).toBe(true);
      }),
      { seed: 20261218, numRuns: 200 },
    );
  });
});

describe('Bend2 proven owned_retirement kernel (retirement-kernel)', () => {
  const allBirths: readonly retirementKernel.ParentBirthStatus[] = [
    { $: 'BirthUnchanged' },
    { $: 'BirthRecycled' },
    { $: 'BirthDisappeared' },
  ];
  const allDecisions: readonly retirementKernel.ChildExpansionDecision[] = [
    { $: 'AdmitChildren' },
    { $: 'DiscardRecycled' },
    { $: 'RecordUnresolvedGap' },
  ];

  it('enforces PID-birth fenced parent expansion across all status combinations', () => {
    for (const postBirth of allBirths) {
      for (const hasChildren of [false, true]) {
        expect(retirementKernel.evaluate_parent_expansion(false, postBirth, hasChildren)).toEqual({
          $: 'DiscardRecycled',
        });
      }
    }
    for (const preBirthOk of [false, true]) {
      for (const hasChildren of [false, true]) {
        expect(retirementKernel.evaluate_parent_expansion(preBirthOk, { $: 'BirthRecycled' }, hasChildren)).toEqual({
          $: 'DiscardRecycled',
        });
      }
    }
    expect(retirementKernel.evaluate_parent_expansion(true, { $: 'BirthUnchanged' }, false)).toEqual({
      $: 'AdmitChildren',
    });
    expect(retirementKernel.evaluate_parent_expansion(true, { $: 'BirthUnchanged' }, true)).toEqual({
      $: 'AdmitChildren',
    });
    expect(retirementKernel.evaluate_parent_expansion(true, { $: 'BirthDisappeared' }, true)).toEqual({
      $: 'RecordUnresolvedGap',
    });
    expect(retirementKernel.evaluate_parent_expansion(true, { $: 'BirthDisappeared' }, false)).toEqual({
      $: 'DiscardRecycled',
    });
  });

  it('keeps observation gaps strictly monotone, introduces gaps on probe/expansion failure, and taints on missing guard ack', () => {
    for (const priorGap of [false, true]) {
      for (const decision of allDecisions) {
        expect(retirementKernel.merge_observation_gap(priorGap, decision, true)).toBe(true);
      }
      for (const probeFailed of [false, true]) {
        expect(retirementKernel.merge_observation_gap(priorGap, { $: 'RecordUnresolvedGap' }, probeFailed)).toBe(true);
      }
    }
    for (const decision of allDecisions) {
      for (const probeFailed of [false, true]) {
        expect(retirementKernel.merge_observation_gap(true, decision, probeFailed)).toBe(true);
      }
    }
    expect(retirementKernel.merge_observation_gap(false, { $: 'AdmitChildren' }, false)).toBe(false);
    expect(retirementKernel.merge_observation_gap(false, { $: 'DiscardRecycled' }, false)).toBe(false);

    expect(retirementKernel.decide_lock_retirement(0, 0, false, false, true)).toEqual({ $: 'ClearOwner' });
    expect(retirementKernel.decide_lock_retirement(0, 0, false, false, false)).toEqual({ $: 'TaintLocks' });
    expect(retirementKernel.decide_lock_retirement(0, 0, false, true, true)).toEqual({ $: 'ClearOwner' });
    expect(retirementKernel.decide_lock_retirement(0, 0, false, true, false)).toEqual({ $: 'ClearOwner' });
    expect(retirementKernel.decide_lock_retirement(0, 0, true, true, false)).toEqual({ $: 'ClearOwner' });
    expect(retirementKernel.decide_lock_retirement(0, 0, true, false, true)).toEqual({ $: 'TaintLocks' });
    expect(retirementKernel.decide_lock_retirement(1, 0, false, true, true)).toEqual({ $: 'TaintLocks' });
    expect(retirementKernel.decide_lock_retirement(0, 1, false, true, true)).toEqual({ $: 'TaintLocks' });
  });

  it('holds all ownership retirement invariants across arbitrary survivor counts, gap, supervisor, and guard-ack flags', () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 0, max: 100 }),
        fc.integer({ min: 0, max: 100 }),
        fc.boolean(),
        fc.boolean(),
        fc.boolean(),
        (inGroup, outsideGroup, gap, proved, guardAck) => {
          const verdict = retirementKernel.decide_lock_retirement(inGroup, outsideGroup, gap, proved, guardAck);
          const shouldClear = inGroup === 0 && outsideGroup === 0 && (proved || (!gap && guardAck));
          expect(verdict).toEqual(shouldClear ? { $: 'ClearOwner' } : { $: 'TaintLocks' });
        },
      ),
      { seed: 20261219, numRuns: 200 },
    );
  });
});

describe('closed-form ConstantRun O(1) LPT collapse in suite-minimum', () => {
  it('matches pool-kernel differentially across uniform counts, walls, thread caps, idleMs, and agingMs and collapses N=1,000,000 in O(1)', () => {
    for (let n = 0; n <= 16; n += 1) {
      for (const w of [0, 1, 5, 300]) {
        const arr = Array.from({ length: n }, () => w);
        let list: poolKernel.List<number> = poolKernel.NIL;
        for (let i = 0; i < n; i += 1) list = { $: 'Con', head: w, tail: list };
        for (const want of [0, 1, 2, 5, 20]) {
          expect(suiteWall(arr, want)).toBe(poolKernel.suite_wall(list, want));
          for (const idle of [0, 4, 5, 300, 1000]) {
            expect(suiteMinimum(arr, want, idle)).toBe(poolKernel.suite_minimum(list, want, idle));
          }
          for (const target of [0, 3, 5, 15, 300, 1200]) {
            expect(fewestThreadsWithin(arr, want, target)).toBe(poolKernel.fewest_threads_within(list, want, target));
          }
          if (n > 0 && want > 1) {
            expect(wholeSuiteMinimum(arr, want, 5, 10)).toBe(
              poolKernel.whole_suite_minimum(list, want, true, 5, true, 10),
            );
          }
        }
      }
    }

    // N = 1,000,000 uniform tasks (would allocate O(N^2) = 10^12 cons cells without O(1) collapse)
    const millionUniform = Array.from({ length: 1_000_000 }, () => 300);
    expect(suiteWall(millionUniform, 20)).toBe(50_000 * 300);
    expect(suiteMinimum(millionUniform, 20, 300)).toBe(1);
    expect(suiteMinimum(millionUniform, 20, 299)).toBe(20);
    expect(fewestThreadsWithin(millionUniform, 64, 6_000_000)).toBe(50);
    expect(wholeSuiteMinimum(millionUniform, 64, 180_000, 300_000)).toBe(61);
  });
});

describe('Wave 3: closed-form Stride O(1) LPT, Float64Array min-heap heterogeneous LPT, and 100k Record-TRMC admission', () => {
  const toDescKernelList = (xs: readonly number[]): poolKernel.List<number> => {
    const desc = [...xs].sort((a, b) => b - a);
    let list: poolKernel.List<number> = poolKernel.NIL;
    for (let i = desc.length - 1; i >= 0; i -= 1) {
      const v = desc[i];
      if (v !== undefined) list = { $: 'Con', head: v, tail: list };
    }
    return list;
  };

  it('matches pool-kernel differentially across ascending and descending Stride progressions and collapses N=1,000,000 in O(1)', () => {
    for (const start of [0, 1, 5, 17]) {
      for (const step of [1, 3, 10]) {
        for (let n = 1; n <= 17; n += 1) {
          const asc = Object.freeze(Array.from({ length: n }, (_, i) => start + i * step));
          const desc = Object.freeze(Array.from({ length: n }, (_, i) => start + (n - 1 - i) * step));
          const kList = toDescKernelList(asc);
          for (const want of [1, 2, 3, 4, 7, 16]) {
            expect(suiteWall(asc, want)).toBe(poolKernel.suite_wall(kList, want));
            expect(suiteWall(desc, want)).toBe(poolKernel.suite_wall(kList, want));
            const hi = start + (n - 1) * step;
            for (const idle of [0, step - 1, step, Math.floor(hi / 2), hi - 1, hi]) {
              if (idle < 0) continue;
              expect(suiteMinimum(asc, want, idle)).toBe(poolKernel.suite_minimum(kList, want, idle));
              expect(suiteMinimum(desc, want, idle)).toBe(poolKernel.suite_minimum(kList, want, idle));
            }
            for (const target of [0, hi, hi * 2, hi * 4]) {
              expect(fewestThreadsWithin(asc, want, target)).toBe(
                poolKernel.fewest_threads_within(kList, want, target),
              );
              expect(fewestThreadsWithin(desc, want, target)).toBe(
                poolKernel.fewest_threads_within(kList, want, target),
              );
            }
            if (want > 1) {
              expect(wholeSuiteMinimum(asc, want, step + 2, step)).toBe(
                poolKernel.whole_suite_minimum(kList, want, true, step + 2, true, step),
              );
            }
          }
        }
      }
    }

    // N = 1,000,000 strided durations 10, 12, ..., 2,000,008 (total sum = 1,000,009,000,000 < 2^48)
    const millionStride = Object.freeze(Array.from({ length: 1_000_000 }, (_, i) => 10 + i * 2));
    expect(suiteWall(millionStride, 20)).toBe(50_000_450_000);
    expect(suiteMinimum(millionStride, 64, 1_999_988)).toBe(11);
    expect(fewestThreadsWithin(millionStride, 64, 50_000_450_000)).toBe(20);
    expect(wholeSuiteMinimum(millionStride, 64, 1_999_988, 35_000_000_000)).toBe(20);
  });

  it('matches pool-kernel differentially across heterogeneous non-Stride suites and Graham non-monotone anomaly inputs', () => {
    // Classic Graham (1969) LPT non-monotone anomaly: makespan(3) = 12 < makespan(4) = 13
    const graham = [7, 6, 5, 5, 4, 3, 3, 3];
    const grahamList = toDescKernelList(graham);
    for (let t = 1; t <= 8; t += 1) {
      expect(suiteWall(graham, t)).toBe(poolKernel.suite_wall(grahamList, t));
    }
    for (let target = 0; target <= 40; target += 1) {
      expect(fewestThreadsWithin(graham, 4, target)).toBe(poolKernel.fewest_threads_within(grahamList, 4, target));
    }

    fc.assert(
      fc.property(
        fc.array(fc.integer({ min: 0, max: 250 }), { minLength: 0, maxLength: 24 }),
        fc.integer({ min: 0, max: 16 }),
        fc.integer({ min: 0, max: 300 }),
        fc.integer({ min: 0, max: 800 }),
        (walls, want, idle, target) => {
          const kList = toDescKernelList(walls);
          expect(suiteWall(walls, want)).toBe(poolKernel.suite_wall(kList, want));
          expect(suiteMinimum(walls, want, idle)).toBe(poolKernel.suite_minimum(kList, want, idle));
          expect(fewestThreadsWithin(walls, want, target)).toBe(poolKernel.fewest_threads_within(kList, want, target));
          if (walls.length > 0 && want > 1) {
            expect(wholeSuiteMinimum(walls, want, idle, target)).toBe(
              poolKernel.whole_suite_minimum(kList, want, true, idle, true, target),
            );
          }
        },
      ),
      { seed: 20261221, numRuns: 200 },
    );
  });

  it('executes 100,000-entry admit, admitStaging, and releaseHeldGrant queues in O(1) stack via Record-TRMC', () => {
    const N = 100_000;
    const stagingAsks = Array.from({ length: N }, (_, i) => ({ slots: 1, memoryKib: i % 2 }));
    const stagingRes = admitStaging(stagingAsks, N, { capacityKib: N, heldKib: 0 });
    expect(stagingRes.grants).toHaveLength(N);
    expect(stagingRes.freeSlots).toBe(0);
    expect(stagingRes.heldKib).toBe(N / 2);
    expect(stagingRes.waiting).toBeNull();

    const poolAsks: PoolAsk[] = Array.from({ length: N }, () => ({ want: 1, memory: flatMemory(1024) }));
    const adm = admit(poolAsks, N, { capacity: N * 1024, held: 0 });
    expect(adm.grants).toHaveLength(N);
    expect(adm.waiting).toBeNull();

    const holders = Array.from({ length: N }, (_, i) => ({
      id: i + 1,
      tokens: 1,
      charge: 1024,
      exclusive: false,
    }));
    const rel = releaseHeldGrant(N, 0, N * 1024, holders);
    expect(rel.released).toBe(true);
    expect(rel.free).toBe(1);
    expect(rel.held).toBe((N - 1) * 1024);
    expect(rel.holders).toHaveLength(N - 1);
  });
});
