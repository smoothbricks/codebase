/**
 * The admission decision of a CPU pool (`cpu-pool.ts`; specs/cowshed/05_gateway.md, "Without mbx, every Nx run budgets
 * itself"): re-exported from `@smoothbricks/exec-schedule/admission` (backed by the output-neutral Bend2-proven
 * `pool-kernel`).
 */
export {
  type Admission,
  admit,
  admitBackfill,
  admitKib,
  chargeAt,
  chargeAtKib,
  type Holding,
  IdleBesideStarved,
  type MemoryLedger,
  place,
  type PoolAsk,
  type PoolGrant,
  tokensFittingKib,
} from '@smoothbricks/exec-schedule/admission';
