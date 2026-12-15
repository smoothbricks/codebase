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
} from './schedule-kernel.js';

/**
 * Which of a run's bounds is armed, and when each expires: delegates all state transitions to the
 * Bend2-proven kernel emitted from `specs/cowshed/laws/bounded_exec_schedule.bend` (`schedule-kernel.ts`).
 */

export const DEFAULT_CPU_ACTIVE_MULTIPLIER = 3;

export interface BoundLimits {
  readonly idleMs?: number;
  readonly cpuActiveMs?: number;
  readonly fixtureMs?: number;
  readonly totalMs?: number;
}

export interface Bounds {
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

export const UNARMED: Bounds = {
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

const OPT_NONE: OptNat = { $: 'OptNone' };
const toOpt = (value: number | null | undefined): OptNat => (value == null ? OPT_NONE : { $: 'OptSome', v: value });
const fromOpt = (opt: OptNat): number | null => (opt.$ === 'OptSome' ? opt.v : null);

export function effectiveCpuActiveMs(limits: BoundLimits): number | null {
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

export function stepBounds(bounds: Bounds, limits: BoundLimits, event: BoundEvent): Bounds {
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

/** The bound that expires first, or `null` when none is armed. A tie names the total, then the fixture, then idle. */
export function earliestBound(
  bounds: Bounds,
  awakeNow: number,
  wallNow: number,
): { readonly kind: BoundKind; readonly remainingMs: number } | null {
  let earliest: { kind: BoundKind; remainingMs: number } | null = null;
  for (const kind of ['total', 'fixture', 'idle'] as const) {
    const at = bounds[kind];
    if (at === null) continue;
    const remainingMs = at - (kind === 'idle' ? awakeNow : wallNow);
    if (earliest === null || remainingMs < earliest.remainingMs) earliest = { kind, remainingMs };
  }
  return earliest;
}

export type AdmissionWait =
  | { readonly kind: 'observing'; readonly since: number | null; readonly waitedMs: number }
  | { readonly kind: 'stopped'; readonly waitedMs: number };

export type AdmissionWaitEvent =
  | { readonly kind: 'snapshot'; readonly at: number; readonly waiting: boolean }
  | { readonly kind: 'stop'; readonly at: number };

export const NO_ADMISSION_WAIT: AdmissionWait = { kind: 'observing', since: null, waitedMs: 0 };

function toKernelWait(wait: AdmissionWait): AdmWait {
  return wait.kind === 'stopped'
    ? { $: 'AdmStopped', waited_ms: wait.waitedMs }
    : { $: 'AdmObserving', since: toOpt(wait.since), waited_ms: wait.waitedMs };
}

export function admissionWaitMs(wait: AdmissionWait, at: number): number {
  return admission_wait_ms(toKernelWait(wait), at);
}

export function stepAdmissionWait(wait: AdmissionWait, event: AdmissionWaitEvent): AdmissionWait {
  const kEvent: AdmEvent =
    event.kind === 'stop' ? { $: 'AdmStop', at: event.at } : { $: 'AdmSnap', at: event.at, waiting: event.waiting };
  const next = step_admission_wait(toKernelWait(wait), kEvent);
  return next.$ === 'AdmStopped'
    ? { kind: 'stopped', waitedMs: next.waited_ms }
    : { kind: 'observing', since: fromOpt(next.since), waitedMs: next.waited_ms };
}
