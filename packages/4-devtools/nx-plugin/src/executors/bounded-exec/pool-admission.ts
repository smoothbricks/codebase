import {
  admit_queue,
  type Ask as KernelAsk,
  charge_at,
  type List,
  NIL,
  place_index,
  type WaitReason,
} from './schedule-kernel.js';

/**
 * The admission decision of a CPU pool (`cpu-pool.ts`; specs/cowshed/05_gateway.md, "Without mbx, every Nx run budgets
 * itself"): delegates all admission, memory-scaling, and queue-placement math directly to the Bend2-proven kernel
 * emitted from `specs/cowshed/laws/bounded_exec_schedule.bend` (`schedule-kernel.ts`).
 */

export interface PoolAsk {
  readonly want: number;
  readonly memory: number;
  readonly parallelism?: number | undefined;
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

function toKernelList<Ask extends PoolAsk>(queue: readonly Ask[]): List<KernelAsk> {
  let list: List<KernelAsk> = NIL;
  for (let i = queue.length - 1; i >= 0; i -= 1) {
    const req = queue[i];
    if (req === undefined) continue;
    list = {
      $: 'Con',
      head: {
        $: 'Ask',
        id: i,
        want: Math.max(0, Math.floor(req.want)),
        peak: Math.max(0, Math.floor(req.memory)),
        measured: req.parallelism === undefined ? 0 : Math.max(0, Math.floor(req.parallelism)),
        alone: req.alone === true,
        lend: req.lend === true,
        left: Math.max(0, Math.floor(req.left ?? 0)),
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

/** The bytes `ask` is charged when it is lent `tokens`: proven `charge_at` kernel. */
export function chargeAt(ask: PoolAsk, tokens: number): number {
  return charge_at(
    Math.max(0, Math.floor(ask.memory)),
    ask.parallelism === undefined ? 0 : Math.max(0, Math.floor(ask.parallelism)),
    Math.max(0, Math.floor(tokens)),
  );
}

/** FIFO CPU + memory admission via the proven `admit_queue` kernel. */
export function admit<Ask extends PoolAsk>(
  queue: readonly Ask[],
  available: number,
  memory: MemoryLedger | null,
  holding: Holding = NOTHING_HELD,
  lendable = true,
): Admission<Ask> {
  const result = admit_queue(
    toKernelList(queue),
    Math.max(0, Math.floor(available)),
    memory !== null,
    memory === null ? 0 : Math.max(0, Math.floor(memory.capacity)),
    memory === null ? 0 : Math.max(0, Math.floor(memory.held)),
    Math.max(0, Math.floor(holding.holders)),
    holding.alone,
    lendable,
  );
  const grants: PoolGrant<Ask>[] = [];
  for (let node = result.grants; node.$ === 'Con'; node = node.tail) {
    const request = queue[node.head.id];
    if (request === undefined) continue;
    grants.push({
      request,
      tokens: node.head.tokens,
      charge: node.head.charge,
      oversized: node.head.oversized,
    });
  }
  return { grants, waiting: mapWaitReason(result.waiting) };
}

/** Queue insertion position via the proven `place_index` kernel. */
export function place(queue: readonly PoolAsk[], ask: PoolAsk): number {
  return place_index(
    toKernelList(queue),
    ask.alone === true,
    ask.lend === true,
    Math.max(0, Math.floor(ask.left ?? 0)),
  );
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
