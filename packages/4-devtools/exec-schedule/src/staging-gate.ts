import type { Acyclic, CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
import { type List, NIL, type StageAsk as KernelStageAsk, type StageWait, staging_slots_grant } from './pool-kernel.js';

/**
 * Pre-execution I/O staging slot gate decoupled from compute CPU grants, backed directly by the
 * Bend2-proven `staging_slots_grant` kernel (`pool-kernel.ts`).
 */

export interface StagingAsk extends Acyclic {
  readonly slots: number;
  readonly memoryKib?: number | undefined;
}

export interface StagingGrant<Ask extends StagingAsk> extends Acyclic {
  readonly request: Ask;
  readonly slots: number;
  readonly memoryKib: number;
}

export interface StagingLedger extends Acyclic {
  readonly capacityKib: number;
  readonly heldKib: number;
}

export interface StagingAdmission<Ask extends StagingAsk> extends Acyclic {
  readonly grants: readonly StagingGrant<Ask>[];
  readonly waiting: 'slots' | 'memory' | null;
  readonly freeSlots: number;
  readonly heldKib: number;
}

const nonNegInt = (value: number | undefined): number =>
  value === undefined || !Number.isFinite(value) || value <= 0 ? 0 : Math.floor(value);

/** @checkfree */
function mapStageWait(wait: StageWait): NoThrow<CheckFree<Steady<StagingAdmission<StagingAsk>['waiting']>>> {
  switch (wait.$) {
    case 'StageWaitNone':
      return null;
    case 'StageWaitSlots':
      return 'slots';
    case 'StageWaitMemory':
      return 'memory';
  }
}

/** Admit FIFO pre-execution I/O staging asks without consuming compute CPU tokens. */
/** @checkfree */
export function admitStaging<Ask extends StagingAsk>(
  queue: readonly Ask[],
  freeSlots: number,
  memory: StagingLedger | null = null,
): CheckFree<StagingAdmission<Ask>> {
  let list: List<KernelStageAsk> = NIL;
  for (let i: Int32 = (queue.length - 1) | 0; i >= 0; i = (i - 1) | 0) {
    const req = queue[i];
    if (req === undefined) continue;
    list = {
      $: 'Con',
      head: {
        $: 'StageAsk',
        id: i,
        slots: nonNegInt(req.slots),
        mem_kib: nonNegInt(req.memoryKib),
      },
      tail: list,
    };
  }
  const result = staging_slots_grant(
    list,
    nonNegInt(freeSlots),
    memory !== null,
    memory === null ? 0 : nonNegInt(memory.capacityKib),
    memory === null ? 0 : nonNegInt(memory.heldKib),
  );
  const grants: StagingGrant<Ask>[] = [];
  for (let node = result.grants; node.$ === 'Con'; node = node.tail) {
    const request = queue[node.head.id];
    if (request === undefined) continue;
    grants.push({
      request,
      slots: node.head.slots,
      memoryKib: node.head.mem_kib,
    });
  }
  return {
    grants,
    waiting: mapStageWait(result.waiting),
    freeSlots: result.free_slots,
    heldKib: result.held_kib,
  };
}
