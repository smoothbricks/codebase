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
  affineMemory,
  chargeAt,
  chargeAtKib,
  type EstimatedMemoryRequest,
  type EstimateMemoryInput,
  estimateMemoryRequest,
  flatMemory,
  type HeldGrant,
  type Holding,
  IdleBesideStarved,
  KIB,
  type MemoryLedger,
  type MemoryModel,
  type PeakObservation,
  type PeakObservationSource,
  place,
  type PoolAsk,
  type PoolGrant,
  proportionalMemory,
  recordPeakObservation,
  type ReleaseGrantResult,
  releaseHeldGrant,
  resolveMemoryModel,
  tokensFittingKib,
  type WorkloadClass,
} from '@smoothbricks/exec-schedule/admission';
