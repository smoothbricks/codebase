import {
  admit_queue,
  type Ask as KernelAsk,
  charge_at,
  compile_budget,
  type Holder as KernelHolder,
  type List,
  type MemoryModel as KernelMemoryModel,
  NIL,
  place_index,
  release_holder,
  tokens_fitting,
  type WaitReason,
} from './pool-kernel.js';

/**
 * Pool admission, explicit tagged memory models (Flat / Proportional / Affine), lock-set
 * exclusivity, release-once holder accounting, queue placement, cold->learned workload estimation,
 * and starved-idle accounting backed directly by the Bend2-proven `pool-kernel`.
 */

export const KIB = 1024;
const MIB = 1024 * 1024;
const GIB = 1024 * 1024 * 1024;
const BYTE_NORMALIZATION_THRESHOLD = 1024 * 1024;
const MAX_OBSERVED_WIDTHS = 8;
/** Safe upper bound for any single operand passed into Bend2's 48-bit Nat kernel (`2^44 - 1`). */
const MAX_KERNEL_NAT = 0x0000_0fff_ffff_ffff;
/** Safe upper bound for `val * jobs` products inside `charge_at` / `tokens_fitting` (`2^45`). */
const MAX_KERNEL_PRODUCT = 0x0000_2000_0000_0000;

/** Explicit tagged memory model for pool admission (replaces the old `per_token === 0` overload). */
export type MemoryModel =
  | { readonly kind: 'flat'; readonly bytes: number }
  | { readonly kind: 'proportional'; readonly peakBytes: number; readonly measuredJobs: number }
  | { readonly kind: 'affine'; readonly baseBytes: number; readonly perJobBytes: number };

export function flatMemory(bytes: number): MemoryModel {
  return { kind: 'flat', bytes: Math.max(0, Math.floor(bytes)) };
}

export function proportionalMemory(peakBytes: number, measuredJobs: number): MemoryModel {
  return {
    kind: 'proportional',
    peakBytes: Math.max(0, Math.floor(peakBytes)),
    measuredJobs: Math.max(1, Math.floor(measuredJobs)),
  };
}

export function affineMemory(baseBytes: number, perJobBytes: number): MemoryModel {
  return {
    kind: 'affine',
    baseBytes: Math.max(0, Math.floor(baseBytes)),
    perJobBytes: Math.max(0, Math.floor(perJobBytes)),
  };
}

export interface PoolAsk {
  readonly want: number;
  /** Explicit tagged memory model, or legacy flat/proportional byte count. */
  readonly memory: MemoryModel | number;
  /** Used only when `memory` is a bare byte number (maps to `proportionalMemory`). */
  readonly parallelism?: number | undefined;
  /** Optional lower memory charge floor (bytes in byte APIs, KiB in `*Kib` APIs). */
  readonly floor?: number | undefined;
  /** Canonical lock IDs this request holds exclusively for the duration of its grant. */
  readonly lockIds?: readonly string[] | undefined;
  readonly alone?: boolean | undefined;
  readonly gated?: boolean | undefined;
  readonly lend?: boolean | undefined;
  readonly left?: number | undefined;
}

export interface Holding {
  readonly holders: number;
  readonly alone: boolean;
  /** Canonical lock IDs currently held by active grants. */
  readonly locks?: ReadonlySet<string> | readonly string[] | undefined;
}

const NOTHING_HELD: Holding = { holders: 0, alone: false };

export interface MemoryLedger {
  readonly capacity: number;
  readonly held: number;
}

export interface PoolGrant<Ask extends PoolAsk> {
  /** Zero-based index of the granted entry in the input `queue` (for ID-based removal, never prefix splice). */
  readonly index: number;
  readonly request: Ask;
  readonly tokens: number;
  readonly charge: number;
  readonly oversized: boolean;
}

export interface Admission<Ask extends PoolAsk> {
  readonly grants: readonly PoolGrant<Ask>[];
  readonly waiting: 'cpu' | 'memory' | 'alone' | 'settle' | 'lock' | null;
  /** True whenever at least one runnable queued waiter stopped on CPU availability (needs FIFO wakeup). */
  readonly needsCpu: boolean;
}

export interface HeldGrant {
  readonly id: number;
  readonly tokens: number;
  readonly charge: number;
  readonly exclusive: boolean;
}

export interface ReleaseGrantResult {
  readonly released: boolean;
  readonly free: number;
  readonly held: number;
  readonly holders: readonly HeldGrant[];
}

const toNonNegInt = (value: number | undefined): number =>
  value === undefined || !Number.isFinite(value) || value <= 0 ? 0 : Math.floor(value);

const ceilUnits = (value: number | undefined, unit: number): number => {
  if (value === undefined || !Number.isFinite(value) || value <= 0) return 0;
  return unit === 1 ? Math.floor(value) : Math.ceil(value / unit);
};

const floorUnits = (value: number | undefined, unit: number): number => {
  if (value === undefined || !Number.isFinite(value) || value <= 0) return 0;
  return unit === 1 ? Math.floor(value) : Math.floor(value / unit);
};

/** Normalize a `PoolAsk`'s `memory` (and optional legacy `parallelism`) into the explicit tagged `MemoryModel`. */
export function resolveMemoryModel(ask: Pick<PoolAsk, 'memory' | 'parallelism'>): MemoryModel {
  if (typeof ask.memory === 'object') {
    return ask.memory;
  }
  const bytes = toNonNegInt(ask.memory);
  const measured = toNonNegInt(ask.parallelism);
  return measured >= 1 ? { kind: 'proportional', peakBytes: bytes, measuredJobs: measured } : { kind: 'flat', bytes };
}

function modelMaxValue(model: MemoryModel): number {
  switch (model.kind) {
    case 'flat':
      return model.bytes;
    case 'proportional':
      return model.peakBytes;
    case 'affine':
      return Math.max(model.baseBytes, model.perJobBytes);
  }
}

function chooseSafeUnit(
  queue: readonly PoolAsk[],
  memory: MemoryLedger | null,
  maxJobs: number,
  initialUnit: number,
): number {
  let maxVal = memory === null ? 0 : Math.max(toNonNegInt(memory.capacity), toNonNegInt(memory.held));
  for (const req of queue) {
    maxVal = Math.max(maxVal, modelMaxValue(resolveMemoryModel(req)), toNonNegInt(req.floor));
  }
  const jobFactor = Math.max(1, Math.min(toNonNegInt(maxJobs), MAX_KERNEL_NAT));
  let unit = initialUnit;
  if (unit === 1 && maxVal >= BYTE_NORMALIZATION_THRESHOLD) {
    unit = KIB;
  }
  // Grow `unit` by powers of 2 until every operand and `val * jobFactor` product fits comfortably below 2^48.
  while (
    unit < Number.MAX_SAFE_INTEGER / 2 &&
    (Math.ceil(maxVal / unit) > MAX_KERNEL_NAT || Math.ceil(maxVal / unit) * jobFactor > MAX_KERNEL_PRODUCT)
  ) {
    unit *= 2;
  }
  return unit;
}

function toKernelMemory(model: MemoryModel, unit: number, maxEffectiveJobs: number): KernelMemoryModel {
  switch (model.kind) {
    case 'flat':
      return { $: 'MemFlat', kib: Math.min(ceilUnits(model.bytes, unit), MAX_KERNEL_NAT) };
    case 'proportional': {
      const peak = Math.min(ceilUnits(model.peakBytes, unit), MAX_KERNEL_NAT);
      const measured = Math.max(1, toNonNegInt(model.measuredJobs));
      // Mathematically exact reduction: for all `1 <= k <= maxEffectiveJobs <= measured`,
      // `max(peak, ceil(peak * k / measured)) == peak`, eliminating unbounded `measured` overflows.
      if (measured >= maxEffectiveJobs) {
        return { $: 'MemFlat', kib: peak };
      }
      return {
        $: 'MemProportional',
        peak_kib: peak,
        measured,
      };
    }
    case 'affine':
      return {
        $: 'MemAffine',
        base_kib: Math.min(ceilUnits(model.baseBytes, unit), MAX_KERNEL_NAT),
        per_job_kib: Math.min(ceilUnits(model.perJobBytes, unit), MAX_KERNEL_NAT),
      };
  }
}

function toNatList(values: readonly number[]): List<number> {
  let list: List<number> = NIL;
  for (let i = values.length - 1; i >= 0; i -= 1) {
    const v = values[i];
    if (v === undefined) continue;
    list = { $: 'Con', head: v, tail: list };
  }
  return list;
}

function encodeLocks(
  queue: readonly PoolAsk[],
  heldLocks: ReadonlySet<string> | readonly string[] | undefined,
): { readonly held: List<number>; readonly perAsk: readonly List<number>[] } {
  const intern = new Map<string, number>();
  const idOf = (lock: string): number => {
    const existing = intern.get(lock);
    if (existing !== undefined) return existing;
    const next = intern.size;
    intern.set(lock, next);
    return next;
  };
  const heldIds: number[] = [];
  if (heldLocks !== undefined) {
    for (const lock of heldLocks) {
      heldIds.push(idOf(lock));
    }
  }
  const perAsk: List<number>[] = queue.map((req) => {
    if (req.lockIds === undefined || req.lockIds.length === 0) return NIL;
    const ids: number[] = [];
    for (const lock of req.lockIds) {
      ids.push(idOf(lock));
    }
    return toNatList(ids);
  });
  return { held: toNatList(heldIds), perAsk };
}

function toKernelList<Ask extends PoolAsk>(
  queue: readonly Ask[],
  unit: number,
  maxEffectiveJobs: number,
  perAskLocks?: readonly List<number>[],
): List<KernelAsk> {
  let list: List<KernelAsk> = NIL;
  for (let i = queue.length - 1; i >= 0; i -= 1) {
    const req = queue[i];
    if (req === undefined) continue;
    const rawWant = toNonNegInt(req.want);
    const boundedWant = rawWant === 0 ? 0 : Math.min(rawWant, Math.max(1, maxEffectiveJobs));
    list = {
      $: 'Con',
      head: {
        $: 'Ask',
        id: i,
        want: boundedWant,
        memory: toKernelMemory(resolveMemoryModel(req), unit, Math.max(1, boundedWant)),
        floor_kib: Math.min(ceilUnits(req.floor, unit), MAX_KERNEL_NAT),
        lock_set: perAskLocks?.[i] ?? NIL,
        alone: req.alone === true,
        gated: req.gated === true,
        lend: req.lend === true,
        left: Math.min(toNonNegInt(req.left), MAX_KERNEL_NAT),
      },
      tail: list,
    };
  }
  return list;
}

function mapWaitReason(reason: WaitReason): Admission<PoolAsk>['waiting'] {
  switch (reason.$) {
    case 'WaitNone':
      return null;
    case 'WaitCpu':
      return 'cpu';
    case 'WaitMemory':
      return 'memory';
    case 'WaitAlone':
      return 'alone';
    case 'WaitSettle':
      return 'settle';
    case 'WaitLock':
      return 'lock';
  }
}

/** Memory charged in KiB when `ask` (fields interpreted in KiB) is lent `tokens`. */
export function chargeAtKib(ask: PoolAsk, tokens: number): number {
  const k = Math.min(toNonNegInt(tokens), MAX_KERNEL_NAT);
  const unit = chooseSafeUnit([ask], null, Math.max(1, k), 1);
  return (
    charge_at(
      toKernelMemory(resolveMemoryModel(ask), unit, Math.max(1, k)),
      Math.min(ceilUnits(ask.floor, unit), MAX_KERNEL_NAT),
      k,
    ) * unit
  );
}

/** Maximum tokens up to `most` fitting in `roomKib` KiB (ask fields in KiB). */
export function tokensFittingKib(ask: PoolAsk, most: number, roomKib: number): number {
  const m = Math.min(toNonNegInt(most), MAX_KERNEL_NAT);
  const room = toNonNegInt(roomKib);
  const unit = chooseSafeUnit([ask], { capacity: room, held: 0 }, Math.max(1, m), 1);
  return tokens_fitting(
    toKernelMemory(resolveMemoryModel(ask), unit, Math.max(1, m)),
    Math.min(ceilUnits(ask.floor, unit), MAX_KERNEL_NAT),
    m,
    Math.min(floorUnits(room, unit), MAX_KERNEL_NAT),
  );
}

/** Direct KiB-native pool admission (fields on `queue` and `memory` already in KiB). */
export function admitKib<Ask extends PoolAsk>(
  queue: readonly Ask[],
  available: number,
  memory: MemoryLedger | null,
  holding: Holding = NOTHING_HELD,
  lendable = true,
  allowBackfill = false,
): Admission<Ask> {
  const avail = Math.min(toNonNegInt(available), MAX_KERNEL_NAT);
  const maxJobs = Math.max(1, avail);
  const unit = chooseSafeUnit(queue, memory, maxJobs, 1);
  const { held: heldLocks, perAsk } = encodeLocks(queue, holding.locks);
  const result = admit_queue(
    toKernelList(queue, unit, maxJobs, perAsk),
    avail,
    memory !== null,
    memory === null ? 0 : Math.min(floorUnits(memory.capacity, unit), MAX_KERNEL_NAT),
    memory === null ? 0 : Math.min(ceilUnits(memory.held, unit), MAX_KERNEL_NAT),
    Math.min(toNonNegInt(holding.holders), MAX_KERNEL_NAT),
    holding.alone,
    heldLocks,
    lendable,
    allowBackfill,
  );
  const grants: PoolGrant<Ask>[] = [];
  for (let node = result.grants; node.$ === 'Con'; node = node.tail) {
    const request = queue[node.head.id];
    if (request === undefined) continue;
    grants.push({
      index: node.head.id,
      request,
      tokens: node.head.tokens,
      charge: node.head.charge_kib * unit,
      oversized: node.head.oversized,
    });
  }
  return { grants, waiting: mapWaitReason(result.waiting), needsCpu: result.needs_cpu };
}

/**
 * The bytes `ask` is charged when it is lent `tokens`. Dynamically scales large byte quantities
 * before invoking the proven `charge_at` kernel so products never overflow 48-bit Nat arithmetic.
 */
export function chargeAt(ask: PoolAsk, tokens: number): number {
  const k = Math.min(toNonNegInt(tokens), MAX_KERNEL_NAT);
  const unit = chooseSafeUnit([ask], null, Math.max(1, k), 1);
  return (
    charge_at(
      toKernelMemory(resolveMemoryModel(ask), unit, Math.max(1, k)),
      Math.min(ceilUnits(ask.floor, unit), MAX_KERNEL_NAT),
      k,
    ) * unit
  );
}

/**
 * CPU + memory + lock-set pool admission via the proven `admit_queue` kernel. Lock-blocked waiters
 * are skipped while holding 0 CPU and 0 RAM so runnable disjoint peers can proceed; defaults to
 * strict FIFO on `WaitMemory` (`allowBackfill = false`). Dynamically scales large byte quantities
 * so no valid finite input can overflow 48-bit Nat arithmetic.
 */
export function admit<Ask extends PoolAsk>(
  queue: readonly Ask[],
  available: number,
  memory: MemoryLedger | null,
  holding: Holding = NOTHING_HELD,
  lendable = true,
  allowBackfill = false,
): Admission<Ask> {
  const avail = Math.min(toNonNegInt(available), MAX_KERNEL_NAT);
  const maxJobs = Math.max(1, avail);
  const unit = chooseSafeUnit(queue, memory, maxJobs, 1);
  const { held: heldLocks, perAsk } = encodeLocks(queue, holding.locks);
  const result = admit_queue(
    toKernelList(queue, unit, maxJobs, perAsk),
    avail,
    memory !== null,
    memory === null ? 0 : Math.min(floorUnits(memory.capacity, unit), MAX_KERNEL_NAT),
    memory === null ? 0 : Math.min(ceilUnits(memory.held, unit), MAX_KERNEL_NAT),
    Math.min(toNonNegInt(holding.holders), MAX_KERNEL_NAT),
    holding.alone,
    heldLocks,
    lendable,
    allowBackfill,
  );
  const grants: PoolGrant<Ask>[] = [];
  for (let node = result.grants; node.$ === 'Con'; node = node.tail) {
    const request = queue[node.head.id];
    if (request === undefined) continue;
    grants.push({
      index: node.head.id,
      request,
      tokens: node.head.tokens,
      charge: node.head.charge_kib * unit,
      oversized: node.head.oversized,
    });
  }
  return { grants, waiting: mapWaitReason(result.waiting), needsCpu: result.needs_cpu };
}

/** Work-conserving `WaitMemory` backfill admission (`allowBackfill = true`; `WaitAlone` remains exclusive). */
export function admitBackfill<Ask extends PoolAsk>(
  queue: readonly Ask[],
  available: number,
  memory: MemoryLedger | null,
  holding: Holding = NOTHING_HELD,
  lendable = true,
): Admission<Ask> {
  return admit(queue, available, memory, holding, lendable, true);
}

/**
 * Release a single holder at most once via the proven `release_holder` kernel.
 * Preserves exact byte counts with zero rounding when the released ID is absent or while all byte
 * values fit within 44-bit kernel Nat range (up to 16 TiB).
 */
export function releaseHeldGrant(
  id: number,
  free: number,
  held: number,
  holders: readonly HeldGrant[],
): ReleaseGrantResult {
  const targetId = toNonNegInt(id);
  if (!holders.some((h) => toNonNegInt(h.id) === targetId)) {
    return { released: false, free, held, holders };
  }
  let maxCharge = toNonNegInt(held);
  for (const h of holders) {
    maxCharge = Math.max(maxCharge, toNonNegInt(h.charge));
  }
  let unit = 1;
  while (unit < Number.MAX_SAFE_INTEGER / 2 && Math.ceil(maxCharge / unit) > MAX_KERNEL_NAT) {
    unit *= 2;
  }
  let list: List<KernelHolder> = NIL;
  for (let i = holders.length - 1; i >= 0; i -= 1) {
    const h = holders[i];
    if (h === undefined) continue;
    list = {
      $: 'Con',
      head: {
        $: 'Holder',
        id: toNonNegInt(h.id),
        tokens: Math.min(toNonNegInt(h.tokens), MAX_KERNEL_NAT),
        charge_kib: Math.min(ceilUnits(h.charge, unit), MAX_KERNEL_NAT),
        exclusive: h.exclusive,
      },
      tail: list,
    };
  }
  const res = release_holder(
    targetId,
    Math.min(toNonNegInt(free), MAX_KERNEL_NAT),
    Math.min(ceilUnits(held, unit), MAX_KERNEL_NAT),
    list,
  );
  const remaining: HeldGrant[] = [];
  for (let node = res.holders; node.$ === 'Con'; node = node.tail) {
    remaining.push({
      id: node.head.id,
      tokens: node.head.tokens,
      charge: node.head.charge_kib * unit,
      exclusive: node.head.exclusive,
    });
  }
  return {
    released: res.released,
    free: res.free,
    held: res.held_kib * unit,
    holders: remaining,
  };
}

/** Queue insertion position via the proven `place_index` kernel. */
export function place(queue: readonly PoolAsk[], ask: PoolAsk): number {
  return place_index(
    toKernelList(queue, 1, 1),
    ask.alone === true,
    ask.lend === true,
    Math.min(toNonNegInt(ask.left), MAX_KERNEL_NAT),
  );
}

// --- Cold -> Learned Workload Memory Estimator -------------------------------------------

export type PeakObservationSource = 'tree' | 'rusage' | 'rusage-fallback';

export interface PeakObservation {
  readonly jobs: number;
  readonly peakBytes: number;
  readonly source: PeakObservationSource;
  readonly enforcedJobs: boolean;
}

export type WorkloadClass = 'rust-precompile' | 'rust-build' | 'go-compile' | 'general';

export interface EstimateMemoryInput {
  readonly workload: WorkloadClass;
  readonly demandJobs: number;
  readonly capacityBytes: number | null;
  readonly observations: readonly PeakObservation[];
  /** Legacy fallback when a verdict predates `peakHistory` and recorded only a bare flat peak. */
  readonly legacyFlatPeakBytes?: number | null | undefined;
}

export interface EstimatedMemoryRequest {
  readonly wantJobs: number;
  readonly memory: MemoryModel;
  readonly floorBytes: number;
  readonly basis: 'cold-rust' | 'cold-go' | 'cold-general' | 'legacy-flat' | 'single-point' | 'affine-envelope';
}

/**
 * Append a credible observation into a bounded history (at most {@link MAX_OBSERVED_WIDTHS}
 * distinct job widths, retaining the most recent credible observation for each width).
 * Rejects missing samples (`peakBytes <= 0`), non-positive widths, or non-credible runs.
 */
export function recordPeakObservation(
  history: readonly PeakObservation[],
  sample: PeakObservation | null,
  credible: boolean,
): readonly PeakObservation[] {
  if (!credible || sample === null || sample.source === 'rusage-fallback') {
    return history;
  }
  const jobs = Math.floor(sample.jobs);
  const peakBytes = Math.floor(sample.peakBytes);
  if (!Number.isSafeInteger(jobs) || jobs < 1 || !Number.isSafeInteger(peakBytes) || peakBytes <= 0) {
    return history;
  }
  const nextEntry: PeakObservation = {
    jobs,
    peakBytes,
    source: sample.source,
    enforcedJobs: sample.enforcedJobs,
  };
  const filtered = history.filter((entry) => entry.jobs !== jobs);
  filtered.push(nextEntry);
  return filtered.length > MAX_OBSERVED_WIDTHS ? filtered.slice(filtered.length - MAX_OBSERVED_WIDTHS) : filtered;
}

/** Exact integer `ceil(bytes * 9 / 8)` headroom without floating-point precision loss. */
function withNineEighthsHeadroom(bytes: number): number {
  if (!Number.isFinite(bytes) || bytes <= 0) return 0;
  const whole = Math.ceil(bytes);
  return Math.floor((whole * 9 + 7) / 8);
}

/**
 * Derive `(wantJobs, memory, floorBytes)` for a workload from its bounded observation history:
 * - 0 credible observations:
 *   - `rust-precompile` / `rust-build`: cold prior only on first compile (`maxJobs = max(1, floor(capacity / 4 GiB))`,
 *     flat `min(52% capacity, 18 GiB)` via `compile_budget`).
 *   - `go-compile`: cold prior `<= 4` jobs at `4 GiB/job` (no sacrificial probe build).
 *   - `general`: unrecorded (`0` bytes, full `demandJobs`).
 * - 1 credible distinct width `(m, P)`:
 *   - Cap next request width at `min(demandJobs, max(4, 2 * m))` with proportional charging inside
 *     that capped range (so `m=1, P=2.65 GB` asks at most `k=4` -> `10.6 GB`, never `34 GB`).
 * - 2+ comparable distinct widths (`enforcedJobs === true`):
 *   - Upper-envelope affine fit: `S = max(0, ceil((P_high - P_low) / (k_high - k_low)))`,
 *     `B = max(0, max_i(P_i - S * k_i))`, apply `9/8` headroom rounding each term up separately,
 *     and cap extrapolation at `2 * k_high` (never extrapolating `S = 0` indefinitely).
 */
export function estimateMemoryRequest(input: EstimateMemoryInput): EstimatedMemoryRequest {
  const demand = Math.max(1, Math.floor(input.demandJobs));
  const capacity =
    input.capacityBytes !== null && Number.isFinite(input.capacityBytes) && input.capacityBytes > 0
      ? Math.floor(input.capacityBytes)
      : null;

  // Keep only credible width-enforced points (never `rusage-fallback` or borrowed/unenforced runs),
  // deduplicated by width (most recent wins).
  const byWidth = new Map<number, PeakObservation>();
  for (const obs of input.observations) {
    if (
      obs.enforcedJobs &&
      obs.source !== 'rusage-fallback' &&
      Number.isSafeInteger(obs.jobs) &&
      obs.jobs >= 1 &&
      Number.isSafeInteger(obs.peakBytes) &&
      obs.peakBytes > 0
    ) {
      byWidth.set(obs.jobs, obs);
    }
  }
  const comparable = [...byWidth.values()].sort((a, b) => a.jobs - b.jobs);

  if (comparable.length >= 2) {
    const low = comparable[0];
    const high = comparable[comparable.length - 1];
    if (low !== undefined && high !== undefined && high.jobs > low.jobs) {
      const rawSlope =
        high.peakBytes > low.peakBytes ? Math.ceil((high.peakBytes - low.peakBytes) / (high.jobs - low.jobs)) : 0;
      let rawBase = 0;
      for (const obs of comparable) {
        const residual = obs.peakBytes - rawSlope * obs.jobs;
        if (residual > rawBase) rawBase = residual;
      }
      const baseBytes = withNineEighthsHeadroom(rawBase);
      const perJobBytes = withNineEighthsHeadroom(rawSlope);
      const wantJobs = Math.max(1, Math.min(demand, 2 * high.jobs));
      return {
        wantJobs,
        memory: affineMemory(baseBytes, perJobBytes),
        floorBytes: 0,
        basis: 'affine-envelope',
      };
    }
  }

  if (comparable.length === 1) {
    const only = comparable[0];
    if (only !== undefined) {
      const capWidth = Math.max(4, 2 * only.jobs);
      return {
        wantJobs: Math.max(1, Math.min(demand, capWidth)),
        memory: proportionalMemory(only.peakBytes, only.jobs),
        floorBytes: 0,
        basis: 'single-point',
      };
    }
  }

  // Fallback for an unenforced observation or legacy flat peak record without parallelism.
  const unenforced = input.observations.find((obs) => Number.isSafeInteger(obs.peakBytes) && obs.peakBytes > 0);
  const legacyPeak =
    unenforced?.peakBytes ??
    (input.legacyFlatPeakBytes !== null &&
    input.legacyFlatPeakBytes !== undefined &&
    Number.isSafeInteger(input.legacyFlatPeakBytes) &&
    input.legacyFlatPeakBytes > 0
      ? input.legacyFlatPeakBytes
      : null);
  if (legacyPeak !== null) {
    return {
      wantJobs: demand,
      memory: flatMemory(legacyPeak),
      floorBytes: 0,
      basis: 'legacy-flat',
    };
  }

  // Cold priors (0 credible points).
  if (input.workload === 'rust-precompile' || input.workload === 'rust-build') {
    if (capacity === null) {
      // Fail closed conservatively if memory capacity was not provided rather than charging 0 bytes.
      return {
        wantJobs: Math.max(1, Math.min(demand, 4)),
        memory: flatMemory(18 * GIB),
        floorBytes: 0,
        basis: 'cold-rust',
      };
    }
    const memMib = Math.floor(capacity / MIB);
    const budget = compile_budget(demand, memMib);
    return {
      wantJobs: Math.max(1, Math.min(demand, budget.want)),
      memory: flatMemory(budget.charge_mib > 0 ? budget.charge_mib * MIB : 0),
      floorBytes: 0,
      basis: 'cold-rust',
    };
  }
  if (input.workload === 'go-compile') {
    return {
      wantJobs: Math.max(1, Math.min(demand, 4)),
      memory: affineMemory(0, 4 * GIB),
      floorBytes: 0,
      basis: 'cold-go',
    };
  }
  return {
    wantJobs: demand,
    memory: flatMemory(0),
    floorBytes: 0,
    basis: 'cold-general',
  };
}

/** The token-time a pool's tokens stood idle beside a starved hold. */
export class IdleBesideStarved {
  #at: number;
  #idle = 0;
  #starved = false;
  #tokenMs = 0;

  constructor(now: number) {
    this.#at = now;
  }

  observe(now: number, idle: number, starved: boolean): void {
    this.#tokenMs = this.tokenMs(now);
    this.#at = now;
    this.#idle = idle;
    this.#starved = starved;
  }

  tokenMs(now: number): number {
    return this.#tokenMs + (this.#starved ? this.#idle * (now - this.#at) : 0);
  }
}
