import {
  admit,
  estimateMemoryRequest,
  flatMemory,
  type PeakObservation,
  type PoolAsk,
  type WorkloadClass,
} from '../pool-admission.js';

/**
 * A run's leaves against its CPU pool, as a discrete-event simulation on a virtual clock (specs/cowshed/05_gateway.md,
 * "Without mbx, every Nx run budgets itself"). Pure: a leaf is numbers (its work, what it truly holds at a count of
 * workers, what its record says, optional lock IDs, serial/link phases, and memory ramp) and time jumps from one event
 * to the next, so nothing is spawned or slept on and a whole run replays in microseconds.
 */

export const MiB = 1024 ** 2;
export const GiB = 1024 ** 3;

/** What a leaf's last run recorded: what it held at its peak, and the workers it was lent then. */
export interface SimRecord {
  readonly peak: number;
  readonly parallelism: number;
}

/**
 * One leaf. Lent `w` workers it holds `(base + perWorker × w) × growth` bytes at its peak.
 * If `serialFraction` is set (0..1), the parallel portion `work * (1 - serialFraction)` scales as `1 / w`
 * while the serial/link phase `work * serialFraction` runs at fixed wall time regardless of `w`.
 * If `lockIds` is set, two leaves with intersecting lock IDs contend on the same external lock (e.g. Cargo's
 * build lock): without lock-set admission they overlap while the second sleeps holding its CPU grant!
 */
export interface SimLeaf {
  readonly name: string;
  readonly want: number;
  readonly work: number;
  readonly base: number;
  readonly perWorker: number;
  readonly growth: number;
  readonly record: SimRecord | null;
  readonly history?: readonly PeakObservation[];
  readonly workload?: WorkloadClass;
  readonly lockIds?: readonly string[];
  /** Fraction of `work` spent in a non-parallel serial/link phase (default 0). */
  readonly serialFraction?: number;
  /** Optional per-leaf ramp override in virtual seconds (e.g. late peak during linking). */
  readonly ramp?: number;
  /** Optional virtual arrival time in seconds (default 0). */
  readonly arriveAt?: number;
}

/** Dynamic pool core capacity change at a virtual timestamp. */
export interface SimCapacityChange {
  readonly at: number;
  readonly cores: number;
}

/** The run: its memory (the cgroup's limit), its cores (the pool's tokens), what is outside every leaf, and the leaves. */
export interface SimWorld {
  readonly capacity: number;
  readonly cores: number;
  /** Bytes held by what no leaf is charged for: Nx itself, the runner, a tmpfs. */
  readonly baseline: number;
  readonly leaves: readonly SimLeaf[];
  /** Seconds a granted leaf takes to reach its peak, from nothing; 0 (the default): it holds its peak from its start. */
  readonly ramp?: number;
  /** Optional dynamic core-count changes during the run (e.g. host vCPU restore). */
  readonly capacityChanges?: readonly SimCapacityChange[];
}

/** What a leaf truly holds when it is lent `workers`. */
export function truthAt(leaf: SimLeaf, workers: number): number {
  return Math.round((leaf.base + leaf.perWorker * workers) * leaf.growth);
}

/** The record a run leaves when the leaf was lent `parallelism` workers and its suite held what it does at `growth` 1. */
export function recordedAt(leaf: SimLeaf, parallelism: number): SimRecord {
  return { peak: Math.round(leaf.base + leaf.perWorker * parallelism), parallelism };
}

/** How a run is admitted: its `--parallel` slots, whether its pool charges memory, and the ask a leaf sends. */
export interface Policy {
  readonly name: string;
  readonly slots: (cores: number) => number;
  readonly charges: boolean;
  /** The share of the run's memory the pool admits against; the leaves are judged against all of it. */
  readonly budget: number;
  /** Admit by what the run holds live, not by the charges of the leaves holding grants. */
  readonly live?: boolean;
  /** A leaf the kernel killed runs again once, alone, instead of failing the run. */
  readonly retry?: boolean;
  /** Whether the policy passes canonical `lockIds` to the pool for lock-set exclusivity. */
  readonly lockAware?: boolean;
  readonly ask: (leaf: SimLeaf, world: SimWorld) => PoolAsk;
}

/** Before memory admission (nx-plugin 0.7.5 and earlier): CPU tokens only, every target side by side. */
export const cpuOnly: Policy = {
  name: 'cpu tokens only',
  slots: (cores) => cores,
  charges: false,
  budget: 1,
  ask: (leaf) => ({ want: leaf.want, memory: 0 }),
};

/** Flat peak charging: a leaf is charged its last recorded peak, whatever it is lent now. */
export const today: Policy = {
  name: 'charge the last peak (main)',
  slots: (cores) => cores,
  charges: true,
  budget: 1,
  ask: (leaf) => ({ want: leaf.want, memory: leaf.record?.peak ?? 0 }),
};

/** The pool with the parallelism its peak was measured under, charged in proportion to the workers lent. */
export const scaled: Policy = {
  name: 'charge the peak per worker',
  slots: (cores) => cores,
  charges: true,
  budget: 1,
  ask: (leaf) =>
    leaf.record === null
      ? { want: leaf.want, memory: 0 }
      : { want: leaf.want, memory: leaf.record.peak, parallelism: leaf.record.parallelism },
};

/** Cold -> learned workload estimator + canonical lock-set exclusivity. */
export const learnedWithLocks: Policy = {
  name: 'learned estimator + lock-set exclusivity',
  slots: (cores) => cores,
  charges: true,
  budget: 1,
  lockAware: true,
  ask: (leaf, world) => {
    const observations: readonly PeakObservation[] =
      leaf.history !== undefined
        ? leaf.history
        : leaf.record !== null
          ? [{ jobs: leaf.record.parallelism, peakBytes: leaf.record.peak, source: 'tree', enforcedJobs: true }]
          : [];
    const est = estimateMemoryRequest({
      workload: leaf.workload ?? 'general',
      demandJobs: leaf.want,
      capacityBytes: world.capacity,
      observations,
    });
    return {
      want: est.wantJobs,
      memory: est.basis === 'cold-general' ? flatMemory(0) : est.memory,
      floor: est.floorBytes,
      lockIds: leaf.lockIds,
    };
  },
};

/** Learned estimator + lock-set exclusivity + OOM alone retry. */
export const learnedWithLocksRetry: Policy = {
  ...learnedWithLocks,
  name: 'learned estimator + lock-set exclusivity + retry',
  retry: true,
};

/**
 * The pool charging the peak per worker, with two sensitivities the pool has no such knob for: a leaf with no record is
 * charged `unrecorded` bytes instead of nothing, and the pool admits against `budget` of the run's memory instead of all of it.
 */
export const scaledWith = (unrecorded: number, budget: number): Policy => ({
  name: `charge the peak per worker, ${(unrecorded / GiB).toFixed(0)} GiB unrecorded, ${Math.round(budget * 100)}% budget`,
  slots: (cores) => cores,
  charges: true,
  budget,
  ask: (leaf) =>
    leaf.record === null
      ? { want: leaf.want, memory: unrecorded }
      : { want: leaf.want, memory: leaf.record.peak, parallelism: leaf.record.parallelism },
});

/** No memory accounting: Nx runs at most `slots` targets side by side (`--parallel=slots`). */
export const cap = (slots: number): Policy => ({
  name: `--parallel=${slots}`,
  slots: () => slots,
  charges: false,
  budget: 1,
  ask: (leaf) => ({ want: leaf.want, memory: 0 }),
});

/**
 * Live-headroom admission: a leaf is admitted while its charge, per worker, fits under the run's memory less what the run
 * holds when the pool decides.
 */
export const liveHeadroom: Policy = {
  name: 'live headroom',
  slots: (cores) => cores,
  charges: false,
  budget: 1,
  live: true,
  ask: scaled.ask,
};

/** The per-worker charge, and a leaf the kernel killed runs again once, alone, instead of failing the run. */
export const scaledRetry: Policy = { ...scaled, name: 'per worker + a killed leaf runs again alone', retry: true };

/** Live-headroom admission, and a leaf the kernel killed runs again once, alone. */
export const liveHeadroomRetry: Policy = {
  ...liveHeadroom,
  name: 'live headroom + a killed leaf runs again alone',
  retry: true,
};

export interface LeafGrantSummary {
  readonly tokens: number;
  readonly charge: number;
  readonly start: number;
  readonly end: number;
  readonly lockOverlapTime: number;
}

/** What a run came to. */
export interface Outcome {
  /** The most bytes the leaves and the baseline held beyond the run's memory at any instant, before the kernel acted. */
  readonly overshoot: number;
  /** The most bytes they held at any instant, before the kernel acted. */
  readonly peak: number;
  /** Virtual seconds until the last leaf ended or was killed for good. */
  readonly makespan: number;
  /** A leaf waited for ever: the pool's queue held it while nothing ran. */
  readonly starved: boolean;
  /** Every grant went to the leaf that had waited longest (excluding alone retries and lock-skipped peers). */
  readonly fifo: boolean;
  /** Among runnable (non-lock-blocked, non-alone) queued leaves, grants never bypassed an earlier runnable waiter. */
  readonly runnableFifo: boolean;
  /** Leaves the kernel killed for memory, a leaf killed again counted again. */
  readonly kills: number;
  /** Leaves that ended killed with no run left: the run fails. */
  readonly failed: number;
  /** Number of grants admitted while another active holder owned an intersecting `lockId`. */
  readonly lockOverlaps: number;
  /** Per-leaf grant details recorded at execution. */
  readonly grants: Readonly<Record<string, LeafGrantSummary>>;
}

interface Queued extends PoolAsk {
  readonly id: number;
  readonly leaf: SimLeaf;
  readonly order: number;
  /** A leaf the kernel killed, run again: granted ahead of everything, and only when nothing else runs. */
  readonly alone: boolean;
}

interface Running {
  readonly queued: Queued;
  readonly tokens: number;
  readonly charge: number;
  readonly oversized: boolean;
  readonly truth: number;
  readonly ramp: number;
  readonly start: number;
  readonly workStart: number;
  readonly end: number;
  readonly lockOverlapTime: number;
}

/** Run `world` under `policy`. */
export function simulate(policy: Policy, world: SimWorld): Outcome {
  const defaultRamp = world.ramp ?? 0;
  const pending = [...world.leaves];
  const pendingChanges = [...(world.capacityChanges ?? [])].sort((a, b) => a.at - b.at);
  const queue: Queued[] = [];
  let running: Running[] = [];
  const heldLocks = new Set<string>();
  let now = 0;
  let currentCores = world.cores;
  const freeTokens = (): number => Math.max(0, currentCores - running.reduce((sum, leaf) => sum + leaf.tokens, 0));
  let held = 0;
  let slotsUsed = 0;
  let arrived = 0;
  let nextId = 1;
  let lastGranted = -1;
  let fifo = true;
  let runnableFifo = true;
  let peak = 0;
  let kills = 0;
  let failed = 0;
  let lockOverlaps = 0;
  const grantsRecord: Record<string, LeafGrantSummary> = {};
  let slots = policy.slots(world.cores);

  const heldNow = (leaf: Running): number => {
    if (now < leaf.workStart) return 0;
    const active = now - leaf.workStart;
    return leaf.ramp === 0 ? leaf.truth : Math.round(leaf.truth * Math.min(1, active / leaf.ramp));
  };
  const live = (): number => world.baseline + running.reduce((sum, leaf) => sum + heldNow(leaf), 0);

  const applyCapacityChanges = (): void => {
    while (pendingChanges.length > 0 && (pendingChanges[0]?.at ?? Infinity) <= now) {
      const change = pendingChanges.shift();
      if (change === undefined) break;
      if (change.cores !== currentCores && change.cores >= 1) {
        currentCores = change.cores;
        slots = policy.slots(currentCores);
      }
    }
  };

  const start = (): void => {
    while (slotsUsed < slots) {
      const idx = pending.findIndex((leaf) => (leaf.arriveAt ?? 0) <= now);
      if (idx === -1) return;
      const leaf = pending.splice(idx, 1)[0];
      if (leaf === undefined) return;
      slotsUsed += 1;
      const asked = policy.ask(leaf, world);
      queue.push({
        ...asked,
        lockIds: policy.lockAware === true ? asked.lockIds : undefined,
        id: nextId,
        leaf,
        order: arrived,
        alone: false,
      });
      nextId += 1;
      arrived += 1;
    }
  };

  const durationFor = (leaf: SimLeaf, tokens: number): number => {
    const sf = Math.max(0, Math.min(1, leaf.serialFraction ?? 0));
    const parallelPart = (leaf.work * (1 - sf)) / tokens;
    const serialPart = leaf.work * sf;
    return parallelPart + serialPart;
  };

  const grant = (request: Queued, tokens: number, charge: number, oversized: boolean): void => {
    if (!request.alone && policy.lockAware !== true) {
      if (request.order < lastGranted) fifo = false;
      lastGranted = request.order;
    }
    held += charge;
    // Physical lock contention: if another running leaf already holds one of `leaf.lockIds`,
    // this leaf sleeps on the external lock (e.g. Cargo's `.cargo-build-lock`) while holding its
    // CPU grant until the conflicting holder finishes!
    const leafLocks = request.leaf.lockIds ?? [];
    let blockedUntil = now;
    if (leafLocks.length > 0) {
      const lockSet = new Set(leafLocks);
      for (const active of running) {
        const activeLocks = active.queued.leaf.lockIds ?? [];
        if (activeLocks.some((l) => lockSet.has(l))) {
          blockedUntil = Math.max(blockedUntil, active.end);
        }
      }
    }
    const overlap = Math.max(0, blockedUntil - now);
    if (overlap > 0) {
      lockOverlaps += 1;
    }
    if (policy.lockAware === true && request.lockIds !== undefined) {
      for (const lock of request.lockIds) heldLocks.add(lock);
    }
    const runDuration = durationFor(request.leaf, tokens);
    const end = blockedUntil + runDuration;
    const leafRamp = request.leaf.ramp ?? defaultRamp;
    running.push({
      queued: request,
      tokens,
      charge,
      oversized,
      truth: truthAt(request.leaf, tokens),
      ramp: leafRamp,
      start: now,
      workStart: blockedUntil,
      end,
      lockOverlapTime: overlap,
    });
    grantsRecord[request.leaf.name] = { tokens, charge, start: now, end, lockOverlapTime: overlap };
  };

  const ledger = (retry: boolean): { capacity: number; held: number } | null =>
    policy.charges || retry ? { capacity: world.capacity * policy.budget, held: policy.charges ? held : 0 } : null;

  const drain = (): void => {
    const holding = {
      holders: running.length,
      alone: running.some((leaf) => leaf.queued.alone || leaf.oversized),
      locks: policy.lockAware === true ? heldLocks : undefined,
    };
    if (policy.live && queue[0]?.alone !== true && !holding.alone) {
      const resident = live();
      let granted = 0;
      let charged = 0;
      for (let next = queue[0]; next !== undefined && !next.alone; next = queue[0]) {
        const room = world.capacity - resident - charged;
        const alone = running.length === 0 && granted === 0;
        const askMem = typeof next.memory === 'number' ? next.memory : 0;
        if (askMem > room && !alone) return;
        const [fit] = admit([next], freeTokens(), { capacity: askMem > room ? world.capacity : room, held: 0 }).grants;
        if (fit === undefined) return;
        grant(next, fit.tokens, fit.charge, fit.oversized);
        queue.shift();
        granted += 1;
        charged += fit.charge;
        if (fit.oversized) return;
      }
      return;
    }
    const admission = admit(queue, freeTokens(), ledger(queue[0]?.alone === true), holding);
    if (admission.grants.length > 0) {
      // Verify ordered runnable-prefix FIFO:
      // 1) grants in this batch appear in strictly increasing queue order (never granting a later entry before an earlier one),
      // 2) no non-alone granted leaf bypassed an earlier runnable (non-lock-blocked) non-alone waiter.
      const queuePos = new Map<number, number>();
      for (let i = 0; i < queue.length; i += 1) {
        const q = queue[i];
        if (q !== undefined) queuePos.set(q.id, i);
      }
      const grantedSet = new Set(admission.grants.map((g) => g.request.id));
      const seenLocks = new Set(heldLocks);
      let prevBatchPos = -1;
      for (const granted of admission.grants) {
        const pos = queuePos.get(granted.request.id) ?? -1;
        if (pos <= prevBatchPos) {
          runnableFifo = false;
        }
        prevBatchPos = pos;
        if (!granted.request.alone) {
          for (const earlier of queue) {
            if (earlier.id === granted.request.id) break;
            if (grantedSet.has(earlier.id) || earlier.alone) continue;
            const blockedByLock =
              policy.lockAware === true &&
              earlier.lockIds !== undefined &&
              earlier.lockIds.some((l) => seenLocks.has(l));
            if (!blockedByLock) {
              runnableFifo = false;
            }
          }
        }
        if (policy.lockAware === true && granted.request.lockIds !== undefined) {
          for (const l of granted.request.lockIds) seenLocks.add(l);
        }
      }
      // Remove granted entries by request ID (never prefix splice!), preserving lock-blocked waiters.
      for (let at = queue.length - 1; at >= 0; at -= 1) {
        const entry = queue[at];
        if (entry !== undefined && grantedSet.has(entry.id)) {
          queue.splice(at, 1);
        }
      }
      for (const { request, tokens, charge, oversized } of admission.grants) {
        grant(request, tokens, charge, oversized);
      }
    }
  };

  const releaseLeafLocks = (leaf: Running): void => {
    if (policy.lockAware === true && leaf.queued.lockIds !== undefined) {
      for (const lock of leaf.queued.lockIds) heldLocks.delete(lock);
    }
  };

  const settle = (): boolean => {
    let total = live();
    peak = Math.max(peak, total);
    let killed = false;
    while (total > world.capacity) {
      let victim: Running | undefined;
      for (const leaf of running) {
        if (victim === undefined || heldNow(leaf) > heldNow(victim)) victim = leaf;
      }
      if (victim === undefined) break;
      const dead = victim;
      running = running.filter((leaf) => leaf !== dead);
      held -= dead.charge;
      releaseLeafLocks(dead);
      kills += 1;
      killed = true;
      if (policy.retry && !dead.queued.alone) {
        queue.unshift({ ...dead.queued, alone: true });
      } else {
        failed += 1;
        slotsUsed -= 1;
      }
      total = live();
    }
    return killed;
  };

  const step = (): void => {
    do {
      applyCapacityChanges();
      start();
      drain();
    } while (settle());
  };

  step();
  for (;;) {
    // Stop as soon as all work is complete so a later capacityChange never extends makespan.
    if (running.length === 0 && pending.length === 0 && queue.length === 0) break;
    const nextTimes: number[] = [];
    for (const leaf of running) {
      nextTimes.push(leaf.end);
      if (leaf.workStart > now) nextTimes.push(leaf.workStart);
      if (leaf.workStart + leaf.ramp > now) nextTimes.push(leaf.workStart + leaf.ramp);
    }
    for (const leaf of pending) {
      const arrival = leaf.arriveAt ?? 0;
      if (arrival > now) nextTimes.push(arrival);
    }
    for (const change of pendingChanges) {
      if (change.at > now) nextTimes.push(change.at);
    }
    if (nextTimes.length === 0) break;
    const next = Math.min(...nextTimes);
    now = next;
    // Sample peak / kernel OOM AT `now = next` BEFORE removing finishing leaves so a peak reached
    // right at a leaf's exit instant (e.g. ramp === duration) is never missed!
    settle();
    const ended = running.filter((leaf) => leaf.end <= next);
    running = running.filter((leaf) => leaf.end > next);
    for (const leaf of ended) {
      held -= leaf.charge;
      releaseLeafLocks(leaf);
      slotsUsed -= 1;
    }
    step();
  }
  return {
    overshoot: Math.max(0, peak - world.capacity),
    peak,
    makespan: now,
    starved: queue.length > 0 || pending.length > 0,
    fifo,
    runnableFifo,
    kills,
    failed,
    lockOverlaps,
    grants: grantsRecord,
  };
}

/** What a run's records are like: the share of leaves with none, how much more a suite holds than it did, the baseline. */
export interface Regime {
  readonly missing: number;
  readonly stale: number;
  readonly baseline: number;
}

/** Every leaf has a record, and it is what the leaf held when it was last lent as many workers as it records. */
export const EXACT: Regime = { missing: 0, stale: 1, baseline: 0 };

function random(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let mixed = Math.imul(state ^ (state >>> 15), 1 | state);
    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed;
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4294967296;
  };
}

/**
 * A run shaped like the downstream repository's test step on its 32 vCPU, 32 GiB runner.
 */
export function downstreamWorld(seed: number, regime: Regime, ramp = 0): SimWorld {
  const next = random(seed);
  const between = (low: number, high: number): number => low + next() * (high - low);
  const leaves: SimLeaf[] = [];
  const add = (leaf: Omit<SimLeaf, 'record' | 'growth'>): void => {
    const measuredAt = [1, 2, 4, 8, 22, 31].filter((workers) => workers <= leaf.want);
    const at = measuredAt[Math.floor(next() * measuredAt.length)] ?? 1;
    const bare = { ...leaf, growth: regime.stale === 1 ? 1 : between(1, regime.stale), record: null };
    leaves.push({ ...bare, record: next() < regime.missing ? null : recordedAt(bare, at) });
  };
  for (let at = 0; at < 125; at += 1) {
    const large = next() < 0.3;
    add({
      name: `bun-${at}`,
      want: 1,
      work: between(5, 150),
      base: Math.round((large ? between(2.5, 5.5) : between(0.5, 2)) * GiB),
      perWorker: 0,
    });
  }
  for (let at = 0; at < 4; at += 1) {
    add({
      name: `vitest-${at}`,
      want: 31,
      work: between(300, 1500),
      base: Math.round(between(0.5, 1.5) * GiB),
      perWorker: Math.round(between(0.1, 0.4) * GiB),
    });
  }
  for (let at = leaves.length - 1; at > 0; at -= 1) {
    const swap = Math.floor(next() * (at + 1));
    const held = leaves[at];
    const other = leaves[swap];
    if (held !== undefined && other !== undefined) {
      leaves[at] = other;
      leaves[swap] = held;
    }
  }
  return { capacity: 32 * GiB, cores: 32, baseline: regime.baseline, ramp, leaves };
}

/** What a policy came to over many runs. */
export interface Judgement {
  readonly policy: string;
  readonly overCommitted: number;
  readonly meanOvershootGiB: number;
  readonly killed: number;
  readonly failed: number;
  readonly meanPeakGiB: number;
  readonly meanMakespan: number;
  readonly starved: number;
}

/** Judge `policy` on the runs `worlds` makes. */
export function judge(policy: Policy, worlds: readonly SimWorld[]): Judgement {
  const outcomes = worlds.map((world) => simulate(policy, world));
  const over = outcomes.filter((outcome) => outcome.overshoot > 0);
  const share = (count: number): number => count / outcomes.length;
  const mean = (values: readonly number[]): number =>
    values.length === 0 ? 0 : values.reduce((sum, value) => sum + value, 0) / values.length;
  return {
    policy: policy.name,
    overCommitted: share(over.length),
    meanOvershootGiB: mean(over.map((outcome) => outcome.overshoot / GiB)),
    killed: share(outcomes.filter((outcome) => outcome.kills > 0).length),
    failed: share(outcomes.filter((outcome) => outcome.failed > 0).length),
    meanPeakGiB: mean(outcomes.map((outcome) => outcome.peak / GiB)),
    meanMakespan: mean(outcomes.map((outcome) => outcome.makespan)),
    starved: outcomes.filter((outcome) => outcome.starved).length,
  };
}
