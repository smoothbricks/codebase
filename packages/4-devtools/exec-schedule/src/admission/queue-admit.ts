import type { CheckFree, Immutable, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
/**
 * Single-pass fused pool admission, wide >48-bit surrogate projection, release-once holder accounting,
 * and zero-MemoryModel-allocation queue placement backed by Bend2 `pool-kernel`.
 */
import {
  admit_queue,
  type Ask as KernelAsk,
  type Holder as KernelHolder,
  type List,
  type MemoryModel as KernelMemoryModel,
  NIL,
  place_index,
  release_holder,
  type WaitReason,
} from '../pool-kernel.js';
import {
  chargeAtBig,
  clampBigToNumber,
  MAX_KERNEL_NAT,
  modelFitsKernelExactInQueue,
  tokensFittingBig,
  toKernelMemory,
  toNonNegBigInt,
} from './exact-bounds.js';
import {
  type Admission,
  type HeldGrant,
  type Holding,
  type MemoryLedger,
  NOTHING_HELD,
  type PoolAsk,
  type PoolGrant,
  type ReleaseGrantResult,
  resolveMemoryModel,
  toNonNegNum,
} from './types.js';

const PLACEMENT_DUMMY_MEM: Immutable<KernelMemoryModel> = { $: 'MemFlat', kib: 0 };

/** @checkfree */
function toNatList(values: readonly number[]): NoThrow<CheckFree<List<number>>> {
  let list: List<number> = NIL;
  for (let i: Int32 = (values.length - 1) | 0; i >= 0; i = (i - 1) | 0) {
    const v = values[i];
    if (v === undefined) continue;
    list = { $: 'Con', head: v, tail: list };
  }
  return list;
}

function encodeLocks(
  queue: readonly PoolAsk[],
  heldLocks: Set<string> | readonly string[] | undefined,
): { readonly held: List<number>; readonly perAsk: readonly List<number>[] } {
  const intern = new Map<string, number>();
  const idOf = (lock: string): number => {
    const existing = intern.get(lock);
    if (existing !== undefined) return existing;
    const next = intern.size;
    intern.set(lock, next);
    return next;
  };
  let heldList: List<number> = NIL;
  if (heldLocks !== undefined) {
    const heldIds: number[] = [];
    if (heldLocks instanceof Set) {
      for (const lock of heldLocks) heldIds.push(idOf(lock));
    } else {
      for (let i = 0; i < heldLocks.length; i += 1) {
        const lock = heldLocks[i];
        if (lock !== undefined) heldIds.push(idOf(lock));
      }
    }
    heldList = toNatList(heldIds);
  }
  const perAsk: List<number>[] = [];
  for (let i = 0; i < queue.length; i += 1) {
    const req = queue[i];
    const locks = req?.lockIds;
    if (locks === undefined || locks.length === 0) {
      perAsk.push(NIL);
    } else {
      let node: List<number> = NIL;
      // Intern in forward order to keep lock numbering deterministic, then build cons list backward.
      const ids: number[] = [];
      for (let j = 0; j < locks.length; j += 1) {
        const lk = locks[j];
        if (lk !== undefined) ids.push(idOf(lk));
      }
      for (let j = ids.length - 1; j >= 0; j -= 1) {
        const idVal = ids[j];
        if (idVal !== undefined) node = { $: 'Con', head: idVal, tail: node };
      }
      perAsk.push(node);
    }
  }
  return { held: heldList, perAsk };
}

/** @checkfree */
function mapWaitReason(reason: WaitReason): CheckFree<Steady<Admission<PoolAsk>['waiting']>> {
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

/**
 * Exact step-wise projection into the SAME proven Bend2 `admit_queue` kernel when an input exceeds
 * 48-bit Nat bounds (`> 16 PiB`).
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
  let free = Math.min(toNonNegNum(available), MAX_KERNEL_NAT);
  let holders = Math.min(toNonNegNum(holding.holders ?? 0), MAX_KERNEL_NAT);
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
      const rawWant = toNonNegNum(req.want);
      const boundedWant = Math.min(rawWant, MAX_KERNEL_NAT);
      let surrogateMem: KernelMemoryModel = PLACEMENT_DUMMY_MEM;
      let surrogateWant = boundedWant;
      if (hasMem) {
        const model = resolveMemoryModel(req);
        const floorBig = toNonNegBigInt(req.floor);
        const c1 = chargeAtBig(model, floorBig, 1n);
        if (c1 > capBig) {
          surrogateMem = { $: 'MemFlat', kib: 3 };
        } else if (c1 + heldBig > capBig) {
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
        left: Math.min(toNonNegNum(req.left ?? 0), MAX_KERNEL_NAT),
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
    remaining = remaining.slice(first.id + 1);
  }
}

/**
 * Direct KiB-native pool admission backed exclusively by the proven Bend2 `admit_queue` kernel.
 * Fuses exact 48-bit bounds checking, lock detection, and `List<KernelAsk>` construction into a
 * single zero-BigInt, zero-Map pass on lock-free queues.
 */
/** @checkfree */
export function admitKib<Ask extends PoolAsk>(
  queue: readonly Ask[],
  available: number,
  memory: MemoryLedger | null,
  holding: Holding = NOTHING_HELD,
  lendable = true,
  allowBackfill = false,
): Admission<Ask> {
  const qLen = queue.length;
  if (qLen === 0) {
    return { grants: [], waiting: null, needsCpu: false };
  }
  const avail = Math.min(toNonNegNum(available), MAX_KERNEL_NAT);
  const maxJobs = avail >= 1 ? avail : 1;
  const capExact = memory === null ? 0 : toNonNegNum(memory.capacity);
  const heldExact = memory === null ? 0 : toNonNegNum(memory.held);
  if (capExact > MAX_KERNEL_NAT || heldExact > MAX_KERNEL_NAT) {
    return admitWideViaKernel(queue, avail, memory, holding, lendable, allowBackfill);
  }
  const roomExact = capExact > heldExact ? capExact - heldExact : 0;

  let anyLocks =
    holding.locks !== undefined && (holding.locks instanceof Set ? holding.locks.size > 0 : holding.locks.length > 0);
  if (!anyLocks) {
    for (let i = 0; i < qLen; i += 1) {
      const locks = queue[i]?.lockIds;
      if (locks !== undefined && locks.length > 0) {
        anyLocks = true;
        break;
      }
    }
  }

  let heldLocks: List<number> = NIL;
  let perAskLocks: readonly List<number>[] | undefined;
  if (anyLocks) {
    const encoded = encodeLocks(queue, holding.locks);
    heldLocks = encoded.held;
    perAskLocks = encoded.perAsk;
  }

  let kernelQueue: List<KernelAsk> = NIL;
  for (let i = qLen - 1; i >= 0; i -= 1) {
    const req = queue[i];
    if (req === undefined) continue;
    const rawWant = toNonNegNum(req.want);
    const floorInt = toNonNegNum(req.floor ?? 0);
    const leftInt = toNonNegNum(req.left ?? 0);
    const effJobs = rawWant === 0 ? 1 : rawWant < maxJobs ? rawWant : maxJobs;
    const model = resolveMemoryModel(req);
    if (!modelFitsKernelExactInQueue(model, floorInt, leftInt, effJobs, heldExact, roomExact)) {
      return admitWideViaKernel(queue, avail, memory, holding, lendable, allowBackfill);
    }
    const boundedWant = rawWant === 0 ? 0 : rawWant < maxJobs ? rawWant : maxJobs;
    kernelQueue = {
      $: 'Con',
      head: {
        $: 'Ask',
        id: i,
        want: boundedWant,
        memory: toKernelMemory(model, effJobs),
        floor_kib: floorInt,
        lock_set: perAskLocks !== undefined ? (perAskLocks[i] ?? NIL) : NIL,
        alone: req.alone === true,
        gated: req.gated === true,
        lend: req.lend === true,
        left: leftInt,
      },
      tail: kernelQueue,
    };
  }

  const result = admit_queue(
    kernelQueue,
    avail,
    memory !== null,
    capExact,
    heldExact,
    Math.min(toNonNegNum(holding.holders ?? 0), MAX_KERNEL_NAT),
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

/** CPU + memory + lock-set pool admission via the proven `admit_queue` kernel. */
/** @checkfree */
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
/** @checkfree */
export function admitBackfill<Ask extends PoolAsk>(
  queue: readonly Ask[],
  available: number,
  memory: MemoryLedger | null,
  holding: Holding = NOTHING_HELD,
  lendable = true,
): Admission<Ask> {
  return admitKib(queue, available, memory, holding, lendable, true);
}

/**
 * Release a single holder at most once via the proven `release_holder` kernel.
 */
/** @checkfree */
export function releaseHeldGrant(
  id: number,
  free: number,
  held: number,
  holders: readonly HeldGrant[],
): ReleaseGrantResult {
  const targetId = toNonNegNum(id);
  let target: HeldGrant | undefined;
  let allFitExact = toNonNegNum(held) <= MAX_KERNEL_NAT;
  for (let i = 0; i < holders.length; i += 1) {
    const h = holders[i];
    if (h === undefined) continue;
    if (target === undefined && toNonNegNum(h.id) === targetId) {
      target = h;
    }
    if (allFitExact && toNonNegNum(h.charge) > MAX_KERNEL_NAT) {
      allFitExact = false;
    }
  }
  if (target === undefined) {
    return { released: false, free, held, holders };
  }
  let list: List<KernelHolder> = NIL;
  for (let i = holders.length - 1; i >= 0; i -= 1) {
    const h = holders[i];
    if (h === undefined) continue;
    list = {
      $: 'Con',
      head: {
        $: 'Holder',
        id: toNonNegNum(h.id),
        tokens: Math.min(toNonNegNum(h.tokens), MAX_KERNEL_NAT),
        charge_kib: allFitExact ? toNonNegNum(h.charge) : 0,
        exclusive: h.exclusive,
      },
      tail: list,
    };
  }
  const res = release_holder(
    targetId,
    Math.min(toNonNegNum(free), MAX_KERNEL_NAT),
    allFitExact ? toNonNegNum(held) : 0,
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
  const remainingIds = new Set<number>();
  for (let node = res.holders; node.$ === 'Con'; node = node.tail) {
    remainingIds.add(node.head.id);
  }
  const remaining = holders.filter((h) => remainingIds.has(toNonNegNum(h.id)));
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

/** Queue insertion position via the proven `place_index` kernel without per-item MemoryModel allocations. */
export function place(queue: readonly PoolAsk[], ask: PoolAsk): number {
  let list: List<KernelAsk> = NIL;
  for (let i = queue.length - 1; i >= 0; i -= 1) {
    const req = queue[i];
    if (req === undefined) continue;
    list = {
      $: 'Con',
      head: {
        $: 'Ask',
        id: i,
        want: 1,
        memory: PLACEMENT_DUMMY_MEM,
        floor_kib: 0,
        lock_set: NIL,
        alone: req.alone === true,
        gated: req.gated === true,
        lend: req.lend === true,
        left: Math.min(toNonNegNum(req.left ?? 0), MAX_KERNEL_NAT),
      },
      tail: list,
    };
  }
  return place_index(list, ask.alone === true, ask.lend === true, Math.min(toNonNegNum(ask.left ?? 0), MAX_KERNEL_NAT));
}
