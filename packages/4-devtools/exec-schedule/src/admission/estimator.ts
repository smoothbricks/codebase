import type { Acyclic, CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
/**
 * Cold -> Learned workload memory estimator with zero-Map small-array width deduplication.
 */
import { compile_budget } from '../pool-kernel.js';
import { affineMemory, flatMemory, GIB, type MemoryModel, MIB, proportionalMemory } from './types.js';

const MAX_OBSERVED_WIDTHS = 8;

export type PeakObservationSource = 'tree' | 'rusage' | 'rusage-fallback';

export interface PeakObservation extends Acyclic {
  readonly jobs: number;
  readonly peakBytes: number;
  readonly source: PeakObservationSource;
  readonly enforcedJobs: boolean;
}

export type WorkloadClass = 'rust-precompile' | 'rust-build' | 'go-compile' | 'general';

export interface EstimateMemoryInput extends Acyclic {
  readonly workload: WorkloadClass;
  readonly demandJobs: number;
  readonly capacityBytes: number | null;
  readonly observations: readonly PeakObservation[];
  /** Legacy fallback when a verdict predates `peakHistory` and recorded only a bare flat peak. */
  readonly legacyFlatPeakBytes?: number | null | undefined;
}

export interface EstimatedMemoryRequest extends Acyclic {
  readonly wantJobs: number;
  readonly memory: MemoryModel;
  readonly floorBytes: number;
  readonly basis: 'cold-rust' | 'cold-go' | 'cold-general' | 'legacy-flat' | 'single-point' | 'affine-envelope';
}

/**
 * Append a credible observation into a bounded history (at most {@link MAX_OBSERVED_WIDTHS}
 * distinct job widths, retaining the most recent credible observation for each width).
 */
/** @checkfree */
export function recordPeakObservation(
  history: readonly PeakObservation[],
  sample: PeakObservation | null,
  credible: boolean,
): NoThrow<CheckFree<readonly PeakObservation[]>> {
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
  const filtered: PeakObservation[] = [];
  for (let i: Int32 = 0; i < history.length; i = (i + 1) | 0) {
    const entry = history[i];
    if (entry !== undefined && entry.jobs !== jobs) filtered.push(entry);
  }
  filtered.push(nextEntry);
  return filtered.length > MAX_OBSERVED_WIDTHS ? filtered.slice(filtered.length - MAX_OBSERVED_WIDTHS) : filtered;
}

/** Exact integer `ceil(bytes * 9 / 8)` headroom without floating-point precision loss. */
/** @checkfree */
function withNineEighthsHeadroom(bytes: number): NoThrow<CheckFree<Steady<number>>> {
  if (!Number.isFinite(bytes) || bytes <= 0) return 0;
  const whole = Math.ceil(bytes);
  return Math.floor((whole * 9 + 7) / 8);
}

/**
 * Derive `(wantJobs, memory, floorBytes)` for a workload from its bounded observation history.
 */
/** @checkfree */
export function estimateMemoryRequest(input: EstimateMemoryInput): CheckFree<EstimatedMemoryRequest> {
  const demand = Math.max(1, Math.floor(input.demandJobs));
  const capacity =
    input.capacityBytes !== null && Number.isFinite(input.capacityBytes) && input.capacityBytes > 0
      ? Math.floor(input.capacityBytes)
      : null;

  // Zero-Map flat deduplication + insertion sort by ascending `jobs` (bounded small history).
  const comparable: PeakObservation[] = [];
  const obsList = input.observations;
  for (let i: Int32 = 0; i < obsList.length; i = (i + 1) | 0) {
    const obs = obsList[i];
    if (
      obs === undefined ||
      !obs.enforcedJobs ||
      obs.source === 'rusage-fallback' ||
      !Number.isSafeInteger(obs.jobs) ||
      obs.jobs < 1 ||
      !Number.isSafeInteger(obs.peakBytes) ||
      obs.peakBytes <= 0
    ) {
      continue;
    }
    let replaced = false;
    for (let j = 0; j < comparable.length; j += 1) {
      if (comparable[j]?.jobs === obs.jobs) {
        comparable[j] = obs;
        replaced = true;
        break;
      }
    }
    if (!replaced) {
      let pos = comparable.length;
      comparable.push(obs);
      while (pos > 0) {
        const prev = comparable[pos - 1];
        if (prev === undefined || prev.jobs <= obs.jobs) break;
        comparable[pos] = prev;
        comparable[pos - 1] = obs;
        pos -= 1;
      }
    }
  }

  if (comparable.length >= 2) {
    const low = comparable[0];
    const high = comparable[comparable.length - 1];
    if (low !== undefined && high !== undefined && high.jobs > low.jobs) {
      const rawSlope =
        high.peakBytes > low.peakBytes ? Math.ceil((high.peakBytes - low.peakBytes) / (high.jobs - low.jobs)) : 0;
      let rawBase = 0;
      for (let i = 0; i < comparable.length; i += 1) {
        const obs = comparable[i];
        if (obs === undefined) continue;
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

  if (input.workload === 'rust-precompile' || input.workload === 'rust-build') {
    if (capacity === null) {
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
