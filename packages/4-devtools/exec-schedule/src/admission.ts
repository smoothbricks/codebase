import {
  admit_queue,
  type Ask as KernelAsk,
  charge_at,
  type List,
  NIL,
  place_index,
  tokens_fitting,
  type WaitReason,
} from './pool-kernel.js';

/**
 * Pool admission, KiB-normalized memory scaling (proportional and affine), queue placement, and
 * starved-idle accounting backed directly by the Bend2-proven `pool-kernel`.
 */

export const KIB = 1024;
const BYTE_NORMALIZATION_THRESHOLD = 1024 * 1024;

export interface PoolAsk {
  readonly want: number;
  readonly memory: number;
  readonly parallelism?: number | undefined;
  /** Optional affine base memory (bytes in byte APIs, KiB in `*Kib` APIs). */
  readonly baseMemory?: number | undefined;
  /** Optional affine marginal memory per granted token (when > 0, overrides proportional scaling). */
  readonly perTokenMemory?: number | undefined;
  readonly alone?: boolean | undefined;
  readonly lend?: boolean | undefined;
  readonly left?: number | undefined;
}

export interface Holding {
  readonly holders: number;
  readonly alone: boolean;
}

const NOTHING_HELD: Holding = { holders: 0, alone: false };

export interface MemoryLedger {
  readonly capacity: number;
  readonly held: number;
}

export interface PoolGrant<Ask extends PoolAsk> {
  readonly request: Ask;
  readonly tokens: number;
  readonly charge: number;
  readonly oversized: boolean;
}

export interface Admission<Ask extends PoolAsk> {
  readonly grants: readonly PoolGrant<Ask>[];
  readonly waiting: 'cpu' | 'memory' | 'alone' | 'settle' | null;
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

function chooseByteUnit(queue: readonly PoolAsk[], memory: MemoryLedger | null): number {
  let maxVal = memory === null ? 0 : Math.max(memory.capacity, memory.held);
  for (const req of queue) {
    maxVal = Math.max(maxVal, req.memory, req.baseMemory ?? 0, req.perTokenMemory ?? 0);
  }
  return maxVal >= BYTE_NORMALIZATION_THRESHOLD ? KIB : 1;
}

function toKernelList<Ask extends PoolAsk>(queue: readonly Ask[], unit: number): List<KernelAsk> {
  let list: List<KernelAsk> = NIL;
  for (let i = queue.length - 1; i >= 0; i -= 1) {
    const req = queue[i];
    if (req === undefined) continue;
    list = {
      $: 'Con',
      head: {
        $: 'Ask',
        id: i,
        want: toNonNegInt(req.want),
        peak_kib: ceilUnits(req.memory, unit),
        measured: toNonNegInt(req.parallelism),
        base_kib: ceilUnits(req.baseMemory, unit),
        per_token_kib: ceilUnits(req.perTokenMemory, unit),
        alone: req.alone === true,
        lend: req.lend === true,
        left: toNonNegInt(req.left),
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
  }
}

/** Memory charged in KiB when `ask` (fields interpreted in KiB) is lent `tokens`. */
export function chargeAtKib(ask: PoolAsk, tokens: number): number {
  return charge_at(
    toNonNegInt(ask.memory),
    toNonNegInt(ask.parallelism),
    toNonNegInt(ask.baseMemory),
    toNonNegInt(ask.perTokenMemory),
    toNonNegInt(tokens),
  );
}

/** Maximum tokens up to `most` fitting in `roomKib` KiB (ask fields in KiB). */
export function tokensFittingKib(ask: PoolAsk, most: number, roomKib: number): number {
  return tokens_fitting(
    toNonNegInt(ask.memory),
    toNonNegInt(ask.parallelism),
    toNonNegInt(ask.baseMemory),
    toNonNegInt(ask.perTokenMemory),
    toNonNegInt(most),
    toNonNegInt(roomKib),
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
  const result = admit_queue(
    toKernelList(queue, 1),
    toNonNegInt(available),
    memory !== null,
    memory === null ? 0 : toNonNegInt(memory.capacity),
    memory === null ? 0 : toNonNegInt(memory.held),
    toNonNegInt(holding.holders),
    holding.alone,
    lendable,
    allowBackfill,
  );
  const grants: PoolGrant<Ask>[] = [];
  for (let node = result.grants; node.$ === 'Con'; node = node.tail) {
    const request = queue[node.head.id];
    if (request === undefined) continue;
    grants.push({
      request,
      tokens: node.head.tokens,
      charge: node.head.charge_kib,
      oversized: node.head.oversized,
    });
  }
  return { grants, waiting: mapWaitReason(result.waiting) };
}

/**
 * The bytes `ask` is charged when it is lent `tokens`. Normalizes multi-MiB byte quantities to KiB
 * before invoking the proven `charge_at` kernel so products never overflow 48-bit Nat arithmetic.
 */
export function chargeAt(ask: PoolAsk, tokens: number): number {
  const unit = chooseByteUnit([ask], null);
  return (
    charge_at(
      ceilUnits(ask.memory, unit),
      toNonNegInt(ask.parallelism),
      ceilUnits(ask.baseMemory, unit),
      ceilUnits(ask.perTokenMemory, unit),
      toNonNegInt(tokens),
    ) * unit
  );
}

/**
 * CPU + memory pool admission via the proven `admit_queue` kernel. Defaults to strict FIFO
 * (`allowBackfill = false`). Normalizes byte ledgers >= 1 MiB to KiB automatically.
 */
export function admit<Ask extends PoolAsk>(
  queue: readonly Ask[],
  available: number,
  memory: MemoryLedger | null,
  holding: Holding = NOTHING_HELD,
  lendable = true,
  allowBackfill = false,
): Admission<Ask> {
  const unit = chooseByteUnit(queue, memory);
  const result = admit_queue(
    toKernelList(queue, unit),
    toNonNegInt(available),
    memory !== null,
    memory === null ? 0 : floorUnits(memory.capacity, unit),
    memory === null ? 0 : ceilUnits(memory.held, unit),
    toNonNegInt(holding.holders),
    holding.alone,
    lendable,
    allowBackfill,
  );
  const grants: PoolGrant<Ask>[] = [];
  for (let node = result.grants; node.$ === 'Con'; node = node.tail) {
    const request = queue[node.head.id];
    if (request === undefined) continue;
    grants.push({
      request,
      tokens: node.head.tokens,
      charge: node.head.charge_kib * unit,
      oversized: node.head.oversized,
    });
  }
  return { grants, waiting: mapWaitReason(result.waiting) };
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

/** Queue insertion position via the proven `place_index` kernel. */
export function place(queue: readonly PoolAsk[], ask: PoolAsk): number {
  return place_index(toKernelList(queue, 1), ask.alone === true, ask.lend === true, toNonNegInt(ask.left));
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
