import type { Acyclic, CheckFree, Immutable, NoThrow, Steady } from '@smoothbricks/aspects';
import {
  type AdmEvent,
  admission_wait_ms,
  type AdmWait,
  type BoundEvt,
  type BoundLimits as KernelBoundLimits,
  type BoundsState,
  effective_cpu_active_ms,
  type OptNat,
  step_admission_wait,
  step_bounds,
} from './sizing-kernel.js';

/**
 * Pure timeout-bounds and admission-wait state machines backed directly by the Bend2-proven
 * `sizing-kernel`.
 */

export const DEFAULT_CPU_ACTIVE_MULTIPLIER = 3;

export interface BoundLimits extends Acyclic {
  readonly idleMs?: number;
  readonly cpuActiveMs?: number;
  readonly fixtureMs?: number;
  readonly totalMs?: number;
}

export interface Bounds extends Acyclic {
  readonly idle: number | null;
  readonly cpuActiveCeiling: number | null;
  readonly cpuActiveRemaining: number | null;
  readonly cpuExtended: boolean;
  readonly fixture: number | null;
  readonly total: number | null;
  readonly queued: boolean;
  readonly holds: number | null;
  readonly idleRemaining: number | null;
  readonly admissionWaiting: boolean;
}

export type BoundKind = 'idle' | 'fixture' | 'total';

export type BoundEvent =
  | {
      readonly kind: 'spawn';
      readonly at: number;
      readonly wallAt: number;
      readonly testing: boolean;
      readonly fixture: boolean;
      readonly queued: boolean;
      readonly fixtureFirst: boolean;
    }
  | {
      readonly kind: 'granted';
      readonly at: number;
      readonly wallAt: number;
      readonly testing: boolean;
      readonly fixture: boolean;
    }
  | { readonly kind: 'released'; readonly at: number }
  | { readonly kind: 'admission-queue'; readonly at: number; readonly waiting: boolean; readonly testing: boolean }
  | {
      readonly kind: 'progress';
      readonly at: number;
      readonly testing: boolean;
      readonly wasTesting: boolean;
      readonly finished: boolean;
    }
  | { readonly kind: 'reported'; readonly at: number; readonly testing: boolean }
  | { readonly kind: 'cpu-active'; readonly at: number; readonly testing: boolean }
  | { readonly kind: 'fixture-done' };

export const UNARMED: Immutable<Bounds> = {
  idle: null,
  cpuActiveCeiling: null,
  cpuActiveRemaining: null,
  cpuExtended: false,
  fixture: null,
  total: null,
  queued: false,
  admissionWaiting: false,
  holds: null,
  idleRemaining: null,
};

const OPT_NONE: Immutable<OptNat> = { $: 'OptNone' };
function toOpt(value: number | null | undefined): OptNat {
  return value == null ? OPT_NONE : { $: 'OptSome', v: value };
}
function fromOpt(opt: OptNat): number | null {
  return 'v' in opt ? opt.v : null;
}

/** @checkfree */
export function effectiveCpuActiveMs(limits: BoundLimits): CheckFree<number | null> {
  return fromOpt(effective_cpu_active_ms(toOpt(limits.idleMs), toOpt(limits.cpuActiveMs)));
}

function toKernelEvent(event: BoundEvent): BoundEvt {
  switch (event.kind) {
    case 'spawn':
      return {
        $: 'EvSpawn',
        at: event.at,
        wall_at: event.wallAt,
        testing: event.testing,
        fixture: event.fixture,
        queued: event.queued,
        fixture_first: event.fixtureFirst,
      };
    case 'granted':
      return {
        $: 'EvGranted',
        at: event.at,
        wall_at: event.wallAt,
        testing: event.testing,
        fixture: event.fixture,
      };
    case 'released':
      return { $: 'EvReleased', at: event.at };
    case 'admission-queue':
      return { $: 'EvAdmissionQueue', at: event.at, waiting: event.waiting, testing: event.testing };
    case 'progress':
      return {
        $: 'EvProgress',
        at: event.at,
        testing: event.testing,
        was_testing: event.wasTesting,
        finished: event.finished,
      };
    case 'reported':
      return { $: 'EvReported', at: event.at, testing: event.testing };
    case 'cpu-active':
      return { $: 'EvCpuActive', at: event.at, testing: event.testing };
    case 'fixture-done':
      return { $: 'EvFixtureDone' };
  }
}

/** @checkfree */
export function stepBounds(bounds: Bounds, limits: BoundLimits, event: BoundEvent): CheckFree<Bounds> {
  const kState: BoundsState = {
    $: 'BoundsState',
    idle: toOpt(bounds.idle),
    cpu_active_ceiling: toOpt(bounds.cpuActiveCeiling),
    cpu_active_remaining: toOpt(bounds.cpuActiveRemaining),
    cpu_extended: bounds.cpuExtended,
    fixture: toOpt(bounds.fixture),
    total: toOpt(bounds.total),
    queued: bounds.queued,
    holds: toOpt(bounds.holds),
    idle_remaining: toOpt(bounds.idleRemaining),
    admission_waiting: bounds.admissionWaiting,
  };
  const kLimits: KernelBoundLimits = {
    $: 'BoundLimits',
    idle_ms: toOpt(limits.idleMs),
    cpu_active_ms: toOpt(limits.cpuActiveMs),
    fixture_ms: toOpt(limits.fixtureMs),
    total_ms: toOpt(limits.totalMs),
  };
  const next = step_bounds(kState, kLimits, toKernelEvent(event));
  return {
    idle: fromOpt(next.idle),
    cpuActiveCeiling: fromOpt(next.cpu_active_ceiling),
    cpuActiveRemaining: fromOpt(next.cpu_active_remaining),
    cpuExtended: next.cpu_extended,
    fixture: fromOpt(next.fixture),
    total: fromOpt(next.total),
    queued: next.queued,
    holds: fromOpt(next.holds),
    idleRemaining: fromOpt(next.idle_remaining),
    admissionWaiting: next.admission_waiting,
  };
}

/** The bound that expires first, or `null` when none is armed. A tie names total, then fixture, then idle. */
/** @checkfree */
export function earliestBound(
  bounds: Bounds,
  awakeNow: number,
  wallNow: number,
): NoThrow<CheckFree<{ readonly kind: BoundKind; readonly remainingMs: number } | null>> {
  let bestKind: BoundKind | null = null;
  let bestRem = 0;
  if (bounds.total !== null) {
    bestKind = 'total';
    bestRem = bounds.total - wallNow;
  }
  if (bounds.fixture !== null) {
    const rem = bounds.fixture - wallNow;
    if (bestKind === null || rem < bestRem) {
      bestKind = 'fixture';
      bestRem = rem;
    }
  }
  if (bounds.idle !== null) {
    const rem = bounds.idle - awakeNow;
    if (bestKind === null || rem < bestRem) {
      bestKind = 'idle';
      bestRem = rem;
    }
  }
  return bestKind === null ? null : { kind: bestKind, remainingMs: bestRem };
}

export type AdmissionWait =
  | { readonly kind: 'observing'; readonly since: number | null; readonly waitedMs: number }
  | { readonly kind: 'stopped'; readonly waitedMs: number };

export type AdmissionWaitEvent =
  | { readonly kind: 'snapshot'; readonly at: number; readonly waiting: boolean }
  | { readonly kind: 'stop'; readonly at: number };

export const NO_ADMISSION_WAIT: Immutable<AdmissionWait> = { kind: 'observing', since: null, waitedMs: 0 };

function toKernelWait(wait: AdmissionWait): AdmWait {
  return wait.kind === 'stopped'
    ? { $: 'AdmStopped', waited_ms: wait.waitedMs }
    : { $: 'AdmObserving', since: toOpt(wait.since), waited_ms: wait.waitedMs };
}

/** @checkfree */
export function admissionWaitMs(wait: AdmissionWait, at: number): CheckFree<Steady<number>> {
  return admission_wait_ms(toKernelWait(wait), at);
}

/** @checkfree */
export function stepAdmissionWait(wait: AdmissionWait, event: AdmissionWaitEvent): CheckFree<AdmissionWait> {
  const kEvent: AdmEvent =
    event.kind === 'stop' ? { $: 'AdmStop', at: event.at } : { $: 'AdmSnap', at: event.at, waiting: event.waiting };
  const next = step_admission_wait(toKernelWait(wait), kEvent);
  return next.$ === 'AdmStopped'
    ? { kind: 'stopped', waitedMs: next.waited_ms }
    : { kind: 'observing', since: fromOpt(next.since), waitedMs: next.waited_ms };
}
