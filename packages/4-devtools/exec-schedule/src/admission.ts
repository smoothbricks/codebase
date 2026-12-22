/**
 * Pool admission barrel re-exporting types, exact bounds, single-pass queue admission, and workload estimation.
 */

export {
  type EstimatedMemoryRequest,
  type EstimateMemoryInput,
  estimateMemoryRequest,
  type PeakObservation,
  type PeakObservationSource,
  recordPeakObservation,
  type WorkloadClass,
} from './admission/estimator.js';
export { chargeAt, chargeAtKib, tokensFittingKib } from './admission/exact-bounds.js';
export { admit, admitBackfill, admitKib, place, releaseHeldGrant } from './admission/queue-admit.js';
export {
  type Admission,
  affineMemory,
  flatMemory,
  type HeldGrant,
  type Holding,
  IdleBesideStarved,
  KIB,
  type MemoryLedger,
  type MemoryModel,
  type PoolAsk,
  type PoolGrant,
  proportionalMemory,
  type ReleaseGrantResult,
  resolveMemoryModel,
} from './admission/types.js';
