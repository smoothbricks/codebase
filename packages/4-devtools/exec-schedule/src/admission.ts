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
const MAX_OBSERVED_WIDTHS = 8;
/** Safe upper bound for any single operand passed into Bend2's 48-bit Nat kernel (`2^44 - 1`). */
const MAX_KERNEL_NAT = 0x0000_0fff_ffff_ffff;
const MAX_KERNEL_NAT_BIG = BigInt(MAX_KERNEL_NAT);
/** Safe upper bound for `val * jobs` products inside `charge_at` / `tokens_fitting` (`2^45`). */
const MAX_KERNEL_PRODUCT_BIG = BigInt(0x0000_2000_0000_0000);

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

/** Normalize a `PoolAsk`'s `memory` (and optional legacy `parallelism`) into the explicit tagged `MemoryModel`. */
export function resolveMemoryModel(ask: Pick<PoolAsk, 'memory' | 'parallelism'>): MemoryModel {
  if (typeof ask.memory === 'object') {
    return ask.memory;
  }
  const bytes = toNonNegInt(ask.memory);
  const measured = toNonNegInt(ask.parallelism);
  return measured >= 1 ? { kind: 'proportional', peakBytes: bytes, measuredJobs: measured } : { kind: 'flat', bytes };
}

function toNonNegBigInt(value: number | undefined): bigint {
  if (value === undefined || !Number.isFinite(value) || value <= 0) return 0n;
  return BigInt(Math.floor(value));
}

function clampBigToNumber(value: bigint): number {
  const max = BigInt(Number.MAX_SAFE_INTEGER);
  return value > max ? Number.MAX_SAFE_INTEGER : Number(value);
}

/**
 * Check whether a single scalar `charge_at` or `tokens_fitting` call fits cleanly in Bend2's
 * 48-bit Nat bounds at `unit = 1` using the ACTUAL supplied `width` (never clamped by `ask.want`).
 */
function fitsKernelExactScalar(model: MemoryModel, floor: number | undefined, width: number, room?: number): boolean {
  if (width > MAX_KERNEL_NAT) return false;
  const widthBig = BigInt(Math.max(1, width));
  const floorBig = toNonNegBigInt(floor);
  const roomBig = room === undefined ? 0n : toNonNegBigInt(room);
  if (floorBig > MAX_KERNEL_NAT_BIG || roomBig > MAX_KERNEL_NAT_BIG) return false;
  switch (model.kind) {
    case 'flat':
      return toNonNegBigInt(model.bytes) <= MAX_KERNEL_NAT_BIG;
    case 'proportional': {
      const peakBig = toNonNegBigInt(model.peakBytes);
      const measuredBig = BigInt(Math.max(1, toNonNegInt(model.measuredJobs)));
      if (peakBig > MAX_KERNEL_NAT_BIG) return false;
      if (measuredBig < widthBig) {
        if (measuredBig > MAX_KERNEL_NAT_BIG) return false;
        if (peakBig * widthBig > MAX_KERNEL_PRODUCT_BIG) return false;
        if (roomBig * measuredBig > MAX_KERNEL_PRODUCT_BIG) return false;
      }
      return true;
    }
    case 'affine': {
      const baseBig = toNonNegBigInt(model.baseBytes);
      const perJobBig = toNonNegBigInt(model.perJobBytes);
      if (baseBig > MAX_KERNEL_NAT_BIG || perJobBig > MAX_KERNEL_NAT_BIG) return false;
      return baseBig + perJobBig * widthBig <= MAX_KERNEL_NAT_BIG;
    }
  }
}

/**
 * True when every operand and every intermediate product (`peak * k`, `room * measured`,
 * `base + perJob * k`, `min_kib + held`) fits cleanly inside Bend2's 48-bit Nat arithmetic at
 * exact `unit = 1` (zero rounding).
 */
function fitsKernelExact(queue: readonly PoolAsk[], memory: MemoryLedger | null, maxJobs: number): boolean {
  if (maxJobs > MAX_KERNEL_NAT) return false;
  const jobsBig = BigInt(Math.max(1, maxJobs));
  const capBig = memory === null ? 0n : toNonNegBigInt(memory.capacity);
  const heldBig = memory === null ? 0n : toNonNegBigInt(memory.held);
  if (capBig > MAX_KERNEL_NAT_BIG || heldBig > MAX_KERNEL_NAT_BIG) return false;
  const roomBig = capBig > heldBig ? capBig - heldBig : 0n;
  for (const req of queue) {
    const floorBig = toNonNegBigInt(req.floor);
    const leftBig = toNonNegBigInt(req.left);
    if (floorBig > MAX_KERNEL_NAT_BIG || leftBig > MAX_KERNEL_NAT_BIG) return false;
    const rawWant = toNonNegBigInt(req.want);
    const effJobsBig = rawWant === 0n ? 1n : rawWant < jobsBig ? rawWant : jobsBig;
    const model = resolveMemoryModel(req);
    switch (model.kind) {
      case 'flat': {
        const flatBig = toNonNegBigInt(model.bytes);
        if (flatBig > MAX_KERNEL_NAT_BIG || flatBig + heldBig > MAX_KERNEL_NAT_BIG) return false;
        break;
      }
      case 'proportional': {
        const peakBig = toNonNegBigInt(model.peakBytes);
        const measuredBig = BigInt(Math.max(1, toNonNegInt(model.measuredJobs)));
        if (peakBig > MAX_KERNEL_NAT_BIG || peakBig + heldBig > MAX_KERNEL_NAT_BIG) return false;
        if (measuredBig < effJobsBig) {
          if (measuredBig > MAX_KERNEL_NAT_BIG) return false;
          if (peakBig * effJobsBig > MAX_KERNEL_PRODUCT_BIG) return false;
          if (roomBig * measuredBig > MAX_KERNEL_PRODUCT_BIG) return false;
        }
        break;
      }
      case 'affine': {
        const baseBig = toNonNegBigInt(model.baseBytes);
        const perJobBig = toNonNegBigInt(model.perJobBytes);
        if (baseBig > MAX_KERNEL_NAT_BIG || perJobBig > MAX_KERNEL_NAT_BIG) return false;
        const maxCharge = baseBig + perJobBig * effJobsBig;
        if (maxCharge > MAX_KERNEL_NAT_BIG || maxCharge + heldBig > MAX_KERNEL_NAT_BIG) return false;
        break;
      }
    }
    if (floorBig + heldBig > MAX_KERNEL_NAT_BIG) return false;
  }
  return true;
}

/** Exact arbitrary-precision `charge_at` mirroring `specs/cowshed/laws/bounded_exec_schedule.bend`. */
function chargeAtBig(model: MemoryModel, floor: bigint, tokens: bigint): bigint {
  if (tokens <= 0n) return 0n;
  let raw: bigint;
  switch (model.kind) {
    case 'flat':
      raw = toNonNegBigInt(model.bytes);
      break;
    case 'proportional': {
      const peak = toNonNegBigInt(model.peakBytes);
      const measured = BigInt(Math.max(1, toNonNegInt(model.measuredJobs)));
      const scaled = (peak * tokens + measured - 1n) / measured;
      raw = scaled > peak ? scaled : peak;
      break;
    }
    case 'affine':
      raw = toNonNegBigInt(model.baseBytes) + toNonNegBigInt(model.perJobBytes) * tokens;
      break;
  }
  return raw > floor ? raw : floor;
}

/** Exact arbitrary-precision `tokens_fitting` mirroring `specs/cowshed/laws/bounded_exec_schedule.bend`. */
function tokensFittingBig(model: MemoryModel, floor: bigint, most: bigint, room: bigint): bigint {
  if (most <= 0n || room < floor) return 0n;
  switch (model.kind) {
    case 'flat': {
      const flat = toNonNegBigInt(model.bytes);
      return flat <= room ? most : 0n;
    }
    case 'proportional': {
      const peak = toNonNegBigInt(model.peakBytes);
      if (peak === 0n) return most;
      if (room < peak) return 0n;
      const measured = BigInt(Math.max(1, toNonNegInt(model.measuredJobs)));
      const fit = (room * measured) / peak;
      return fit < most ? fit : most;
    }
    case 'affine': {
      const base = toNonNegBigInt(model.baseBytes);
      if (room < base) return 0n;
      const slope = toNonNegBigInt(model.perJobBytes);
      if (slope === 0n) return most;
      const fit = (room - base) / slope;
      return fit < most ? fit : most;
    }
  }
}

function toKernelMemory(model: MemoryModel, maxEffectiveJobs: number): KernelMemoryModel {
  switch (model.kind) {
    case 'flat':
      return { $: 'MemFlat', kib: Math.min(toNonNegInt(model.bytes), MAX_KERNEL_NAT) };
    case 'proportional': {
      const peak = Math.min(toNonNegInt(model.peakBytes), MAX_KERNEL_NAT);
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
        base_kib: Math.min(toNonNegInt(model.baseBytes), MAX_KERNEL_NAT),
        per_job_kib: Math.min(toNonNegInt(model.perJobBytes), MAX_KERNEL_NAT),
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
    if (Array.isArray(heldLocks)) {
      for (let i = 0; i < heldLocks.length; i += 1) {
        const lock = heldLocks[i];
        if (lock !== undefined) heldIds.push(idOf(lock));
      }
    } else {
      for (const lock of heldLocks) {
        heldIds.push(idOf(lock));
      }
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
        memory: toKernelMemory(resolveMemoryModel(req), Math.max(1, boundedWant)),
        floor_kib: Math.min(toNonNegInt(req.floor), MAX_KERNEL_NAT),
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

/** Memory charged in KiB when `ask` (fields interpreted in KiB) is lent `tokens`. Exact with zero byte normalization. */
export function chargeAtKib(ask: PoolAsk, tokens: number): number {
  const k = toNonNegInt(tokens);
  if (k <= 0) return 0;
  const model = resolveMemoryModel(ask);
  if (fitsKernelExactScalar(model, ask.floor, k)) {
    return charge_at(toKernelMemory(model, k), toNonNegInt(ask.floor), k);
  }
  return clampBigToNumber(chargeAtBig(model, toNonNegBigInt(ask.floor), BigInt(k)));
}

/** Maximum tokens up to `most` fitting in `roomKib` KiB (ask fields in KiB). Exact with zero byte normalization. */
export function tokensFittingKib(ask: PoolAsk, most: number, roomKib: number): number {
  const m = toNonNegInt(most);
  const room = toNonNegInt(roomKib);
  if (m <= 0) return 0;
  const model = resolveMemoryModel(ask);
  if (fitsKernelExactScalar(model, ask.floor, m, room)) {
    return tokens_fitting(toKernelMemory(model, m), toNonNegInt(ask.floor), m, room);
  }
  return clampBigToNumber(tokensFittingBig(model, toNonNegBigInt(ask.floor), BigInt(m), BigInt(room)));
}

/**
 * Exact step-wise projection into the SAME proven Bend2 `admit_queue` kernel when an input exceeds
 * 48-bit Nat bounds (`> 16 PiB`). Each iteration projects every remaining ask's exact BigInt
 * `(oversized, mem_blocked, fit)` into a lossless 2-bit memory surrogate (`cap=2, held=0|1`) so
 * `admit_queue` remains the sole queue-policy authority (locks, alone, settle, lending barrier,
 * backfill, `first_wait`, `needs_cpu`) with zero rounding error on `tokens`, `charge`, or `oversized`.
 */
function admitWideViaKernel<Ask extends PoolAsk>(
  queue: readonly Ask[],
  available: number,
  memory: MemoryLedger | null,
  holding: Holding,
  lendable: boolean,
  allowBackfill: boolean,
): Admission<Ask> {
  const hasMem = memory !== null;
  const capBig = memory === null ? 0n : toNonNegBigInt(memory.capacity);
  let heldBig = memory === null ? 0n : toNonNegBigInt(memory.held);
  let free = Math.min(toNonNegInt(available), MAX_KERNEL_NAT);
  let holders = Math.min(toNonNegInt(holding.holders), MAX_KERNEL_NAT);
  const alone = holding.alone;
  const activeLocks = new Set<string>(holding.locks ?? []);
  let remaining = queue.map((request, index) => ({ index, request }));
  let currentLendable = lendable;
  let firstWait: Admission<Ask>['waiting'] = null;
  let needsCpu = false;
  const grants: PoolGrant<Ask>[] = [];

  for (;;) {
    if (remaining.length === 0) {
      return { grants, waiting: firstWait, needsCpu };
    }
    const { held: heldLocksList, perAsk } = encodeLocks(
      remaining.map((entry) => entry.request),
      activeLocks,
    );
    const surrogateCap = hasMem ? 2 : 0;
    const surrogateHeld = hasMem && heldBig > 0n ? 1 : 0;
    const roomBig = capBig > heldBig ? capBig - heldBig : 0n;
    const freeBig = BigInt(free);

    const surrogateAsks: KernelAsk[] = remaining.map((entry, i) => {
      const req = entry.request;
      const rawWant = toNonNegInt(req.want);
      const boundedWant = Math.min(rawWant, MAX_KERNEL_NAT);
      let surrogateMem: KernelMemoryModel = { $: 'MemFlat', kib: 0 };
      let surrogateWant = boundedWant;
      if (hasMem) {
        const model = resolveMemoryModel(req);
        const floorBig = toNonNegBigInt(req.floor);
        const c1 = chargeAtBig(model, floorBig, 1n);
        if (c1 > capBig) {
          // Exact oversized: `3 > cap(2)` triggers `admit_queue`'s exclusive empty-pool rule.
          surrogateMem = { $: 'MemFlat', kib: 3 };
        } else if (c1 + heldBig > capBig) {
          // Exact memory-blocked (not oversized -> `heldBig > 0` so `2 + held(1) = 3 > cap(2)`).
          surrogateMem = { $: 'MemFlat', kib: 2 };
        } else if (free > 0 && rawWant > 0) {
          const mostBig = BigInt(Math.min(boundedWant, free));
          const fitBig = tokensFittingBig(model, floorBig, mostBig, roomBig);
          surrogateWant = Number(fitBig < freeBig ? fitBig : freeBig);
        }
      }
      return {
        $: 'Ask',
        id: i,
        want: surrogateWant,
        memory: surrogateMem,
        floor_kib: 0,
        lock_set: perAsk[i] ?? NIL,
        alone: req.alone === true,
        gated: req.gated === true,
        lend: req.lend === true,
        left: Math.min(toNonNegInt(req.left), MAX_KERNEL_NAT),
      };
    });

    let list: List<KernelAsk> = NIL;
    for (let i = surrogateAsks.length - 1; i >= 0; i -= 1) {
      const ask = surrogateAsks[i];
      if (ask !== undefined) list = { $: 'Con', head: ask, tail: list };
    }

    const result = admit_queue(
      list,
      free,
      hasMem,
      surrogateCap,
      surrogateHeld,
      holders,
      alone,
      heldLocksList,
      currentLendable,
      allowBackfill,
    );
    if (result.grants.$ !== 'Con') {
      return {
        grants,
        waiting: firstWait ?? mapWaitReason(result.waiting),
        needsCpu: needsCpu || result.needs_cpu,
      };
    }
    const first = result.grants.head;
    const picked = remaining[first.id];
    if (picked === undefined) {
      return {
        grants,
        waiting: firstWait ?? mapWaitReason(result.waiting),
        needsCpu: needsCpu || result.needs_cpu,
      };
    }
    // Preserve the exact skipped-prefix state (`firstWait` and lending barrier) per
    // `bounded_exec_schedule.bend:615-644` WITHOUT re-evaluating skipped entries against later grants!
    // Query `admit_queue` directly on each skipped surrogate so Bend2's exact check order
    // (locks checked BEFORE memory) determines whether a skipped lend was lock-skipped (keeping
    // `currentLendable`) vs memory-backfilled (disabling `currentLendable`).
    if (first.id > 0) {
      for (let s = 0; s < first.id && (firstWait === null || currentLendable); s += 1) {
        const skippedReq = remaining[s]?.request;
        const skippedSurrogate = surrogateAsks[s];
        if (skippedSurrogate === undefined) continue;
        const skipRes = admit_queue(
          { $: 'Con', head: skippedSurrogate, tail: NIL },
          free,
          hasMem,
          surrogateCap,
          surrogateHeld,
          holders,
          alone,
          heldLocksList,
          currentLendable,
          allowBackfill,
        );
        const skipWait = mapWaitReason(skipRes.waiting);
        if (firstWait === null) {
          firstWait = skipWait;
        }
        if (skippedReq?.lend !== true || (allowBackfill && skipWait === 'memory')) {
          currentLendable = false;
        }
      }
    }
    const chargeBig = hasMem
      ? chargeAtBig(resolveMemoryModel(picked.request), toNonNegBigInt(picked.request.floor), BigInt(first.tokens))
      : 0n;
    grants.push({
      index: picked.index,
      request: picked.request,
      tokens: first.tokens,
      charge: clampBigToNumber(chargeBig),
      oversized: first.oversized,
    });
    if (picked.request.alone === true || first.oversized) {
      // `admit_queue` sets `stop_after = true` after an alone or oversized grant, preserving any
      // earlier skipped prefix wait reason (`firstWait`) ahead of the stop reason.
      return {
        grants,
        waiting: firstWait ?? mapWaitReason(result.waiting),
        needsCpu: needsCpu || result.needs_cpu,
      };
    }
    free = Math.max(0, free - first.tokens);
    heldBig += chargeBig;
    holders += 1;
    if (picked.request.lockIds !== undefined) {
      for (const lock of picked.request.lockIds) activeLocks.add(lock);
    }
    // Advance strictly past the granted entry (single left-to-right pass matching `admit_queue`).
    remaining = remaining.slice(first.id + 1);
  }
}

/**
 * Direct KiB-native pool admission backed exclusively by the proven Bend2 `admit_queue` kernel
 * (single queue-policy authority). Runs directly at exact `unit = 1` for all values within 48-bit
 * Nat bounds (up to 16 PiB), and projects exact BigInt fits into the same proven `admit_queue`
 * kernel above 48-bit Nat bounds so `tokens`, `charge`, and `oversized` are 100% exact everywhere.
 */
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
  if (!fitsKernelExact(queue, memory, maxJobs)) {
    return admitWideViaKernel(queue, avail, memory, holding, lendable, allowBackfill);
  }
  const { held: heldLocks, perAsk } = encodeLocks(queue, holding.locks);
  const capExact = memory === null ? 0 : toNonNegInt(memory.capacity);
  const heldExact = memory === null ? 0 : toNonNegInt(memory.held);
  const result = admit_queue(
    toKernelList(queue, maxJobs, perAsk),
    avail,
    memory !== null,
    capExact,
    heldExact,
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
      charge: memory === null ? 0 : node.head.charge_kib,
      oversized: node.head.oversized,
    });
  }
  return { grants, waiting: mapWaitReason(result.waiting), needsCpu: result.needs_cpu };
}

/**
 * The bytes `ask` is charged when it is lent `tokens`. Routes exact representable values through
 * the proven `charge_at` kernel and uses exact arbitrary-precision arithmetic above 48-bit Nat bounds.
 */
export function chargeAt(ask: PoolAsk, tokens: number): number {
  return chargeAtKib(ask, tokens);
}

/**
 * CPU + memory + lock-set pool admission via the proven `admit_queue` kernel. Lock-blocked waiters
 * are skipped while holding 0 CPU and 0 RAM so runnable disjoint peers can proceed; defaults to
 * strict FIFO on `WaitMemory` (`allowBackfill = false`). Exact across all representable values, with
 * exact `BigInt` overflow arithmetic above 48-bit Nat bounds so no valid frame can ever throw.
 */
export function admit<Ask extends PoolAsk>(
  queue: readonly Ask[],
  available: number,
  memory: MemoryLedger | null,
  holding: Holding = NOTHING_HELD,
  lendable = true,
  allowBackfill = false,
): Admission<Ask> {
  return admitKib(queue, available, memory, holding, lendable, allowBackfill);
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
 * Preserves exact unrounded charge subtraction across ALL safe-integer magnitudes (including
 * across the `2^44` boundary) so `held` and `sum(holders.charge)` never drift by rounding.
 */
export function releaseHeldGrant(
  id: number,
  free: number,
  held: number,
  holders: readonly HeldGrant[],
): ReleaseGrantResult {
  const targetId = toNonNegInt(id);
  const target = holders.find((h) => toNonNegInt(h.id) === targetId);
  if (target === undefined) {
    return { released: false, free, held, holders };
  }
  const allFitExact =
    toNonNegInt(held) <= MAX_KERNEL_NAT && holders.every((h) => toNonNegInt(h.charge) <= MAX_KERNEL_NAT);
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
        charge_kib: allFitExact ? toNonNegInt(h.charge) : 0,
        exclusive: h.exclusive,
      },
      tail: list,
    };
  }
  const res = release_holder(
    targetId,
    Math.min(toNonNegInt(free), MAX_KERNEL_NAT),
    allFitExact ? toNonNegInt(held) : 0,
    list,
  );
  if (allFitExact) {
    const remaining: HeldGrant[] = [];
    for (let node = res.holders; node.$ === 'Con'; node = node.tail) {
      remaining.push({
        id: node.head.id,
        tokens: node.head.tokens,
        charge: node.head.charge_kib,
        exclusive: node.head.exclusive,
      });
    }
    return {
      released: res.released,
      free: res.free,
      held: res.held_kib,
      holders: remaining,
    };
  }
  // Exact BigInt subtraction for > 2^44 charges while the proven `release_holder` kernel owns
  // release-once membership and CPU token restoration (zero rounding drift between held and holders).
  const remainingIds = new Set<number>();
  for (let node = res.holders; node.$ === 'Con'; node = node.tail) {
    remainingIds.add(node.head.id);
  }
  const remaining = holders.filter((h) => remainingIds.has(toNonNegInt(h.id)));
  const heldBig = toNonNegBigInt(held);
  const targetChargeBig = toNonNegBigInt(target.charge);
  const nextHeldBig = heldBig > targetChargeBig ? heldBig - targetChargeBig : 0n;
  return {
    released: res.released,
    free: res.free,
    held: clampBigToNumber(nextHeldBig),
    holders: remaining,
  };
}

/** Queue insertion position via the proven `place_index` kernel. */
export function place(queue: readonly PoolAsk[], ask: PoolAsk): number {
  return place_index(
    toKernelList(queue, 1),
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
  if (!credible || sample === null || sample.source === 'rusage-fallback' || !sample.enforcedJobs) {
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
    enforcedJobs: true,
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

  // Legacy flat fallback ONLY when a pre-v2 passed verdict predated `peakHistory` and carried no
  // width history; never promote unenforced or `rusage-fallback` observations to a flat charge.
  const legacyPeak =
    input.legacyFlatPeakBytes !== null &&
    input.legacyFlatPeakBytes !== undefined &&
    Number.isSafeInteger(input.legacyFlatPeakBytes) &&
    input.legacyFlatPeakBytes > 0
      ? input.legacyFlatPeakBytes
      : null;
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
