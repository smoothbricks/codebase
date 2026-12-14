/**
 * Which of a run's bounds is armed, and when each expires: the decision bounded-exec's timers carry out, kept here as
 * a pure function of the run's events and the times they happened at, so a table can test it with no clock and no
 * process (verdict.ts says why the bounds are separate).
 *
 * - A scheduled leaf arms nothing until its first grant, but for a fixture that runs before its reservation, whose
 *   ceiling starts at spawn. Later zero-hold intervals pause only the idle budget.
 * - Any explicitly queued task process pauses idle, including alongside held grants; ceilings keep running.
 * - The fixture ceiling ends with its segment. The idle clock also stops outside the testing lifecycle.
 * - Finished tests reset both the idle bound and its CPU-active ceiling whether their release byte arrived before or
 *   after their output, and so does progress a running test reports on the run's progress channel (progress-channel.ts).
 * - Observed kernel CPU progress (`cpu-active`, cpu-liveness.ts) extends the idle bound up to the hard CPU-active
 *   ceiling (`cpuActiveMs`, defaulting to `DEFAULT_CPU_ACTIVE_MULTIPLIER * idleMs`), preventing false hang kills on
 *   CPU-active work under contention while still bounding sleeping hangs at `idleMs` and runaway spin-loops at the
 *   hard ceiling.
 */

/** Default hard awake ceiling for CPU-only progress without a finished test or explicit progress record. */
export const DEFAULT_CPU_ACTIVE_MULTIPLIER = 3;

/** The limits a run was given, in milliseconds; an absent one never expires. */
export interface BoundLimits {
  readonly idleMs?: number;
  /** Hard awake ceiling for CPU-only progress; defaults to `DEFAULT_CPU_ACTIVE_MULTIPLIER * idleMs` when `idleMs` is set. */
  readonly cpuActiveMs?: number;
  readonly fixtureMs?: number;
  readonly totalMs?: number;
}

/** The effective hard CPU-active ceiling for `limits`, or `null` when no idle bound is configured. */
export function effectiveCpuActiveMs(limits: BoundLimits): number | null {
  if (limits.idleMs === undefined) return null;
  return Math.max(limits.idleMs, limits.cpuActiveMs ?? limits.idleMs * DEFAULT_CPU_ACTIVE_MULTIPLIER);
}

/**
 * When each armed bound expires: idle and its CPU-active ceiling on the awake clock, fixture and total on the wall
 * clock. A null bound is not armed. A queued run waits for its pool's grant, so only a fixture started at spawn can
 * have a ceiling then.
 */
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
  /**
   * The command started; `testing` is the lifecycle's answer then, `fixture` whether a supervised fixture leads it,
   * `queued` whether mbx schedules this leaf, as known before spawn, and `fixtureFirst` whether that fixture runs
   * before the leaf's reservation (every reserved leaf's does), so its ceiling starts now, not at the grant.
   */
  | {
      readonly kind: 'spawn';
      readonly at: number;
      readonly wallAt: number;
      readonly testing: boolean;
      readonly fixture: boolean;
      readonly queued: boolean;
      readonly fixtureFirst: boolean;
    }
  /** Each admission begins a hold; the first one starts the queued leaf's ceilings. */
  | {
      readonly kind: 'granted';
      readonly at: number;
      readonly wallAt: number;
      readonly testing: boolean;
      readonly fixture: boolean;
    }
  | { readonly kind: 'released'; readonly at: number }
  /** A successful public snapshot proved whether a live task process is queued; `at` is completion, not poll start. */
  | { readonly kind: 'admission-queue'; readonly at: number; readonly waiting: boolean; readonly testing: boolean }
  /**
   * The runner's state may have moved: a test finished (`finished`), a phase changed, or the lifecycle failed.
   * `wasTesting` is the answer before the event, `testing` the answer after it.
   */
  | {
      readonly kind: 'progress';
      readonly at: number;
      readonly testing: boolean;
      readonly wasTesting: boolean;
      readonly finished: boolean;
    }
  /**
   * A running test reported progress on the run's progress channel: it restarts the idle bound as a finished test
   * does, and moves no phase, so `testing` is the answer before and after it.
   */
  | { readonly kind: 'reported'; readonly at: number; readonly testing: boolean }
  /**
   * Kernel CPU sampling observed active process-tree CPU progress: extends an armed idle bound up to
   * `cpuActiveCeiling` without resetting that hard ceiling.
   */
  | { readonly kind: 'cpu-active'; readonly at: number; readonly testing: boolean }
  /** The fixture's segment ended: its ceiling no longer applies. */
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

/** The bounds a command arms when it starts running. */
function armed(limits: BoundLimits, event: Extract<BoundEvent, { kind: 'spawn' | 'granted' }>): Bounds {
  const maxCpu = effectiveCpuActiveMs(limits);
  return {
    idle: event.testing && limits.idleMs !== undefined ? event.at + limits.idleMs : null,
    cpuActiveCeiling: event.testing && maxCpu !== null ? event.at + maxCpu : null,
    cpuActiveRemaining: maxCpu,
    cpuExtended: false,
    fixture: event.fixture && limits.fixtureMs !== undefined ? event.wallAt + limits.fixtureMs : null,
    total: limits.totalMs !== undefined ? event.wallAt + limits.totalMs : null,
    queued: false,
    admissionWaiting: false,
    holds: null,
    idleRemaining: limits.idleMs ?? null,
  };
}

/** The bounds after `event`. */
export function stepBounds(bounds: Bounds, limits: BoundLimits, event: BoundEvent): Bounds {
  const maxCpu = effectiveCpuActiveMs(limits);
  switch (event.kind) {
    case 'spawn':
      return event.queued
        ? {
            ...UNARMED,
            queued: true,
            holds: 0,
            idleRemaining: limits.idleMs ?? null,
            cpuActiveRemaining: maxCpu,
            fixture: event.fixtureFirst && limits.fixtureMs !== undefined ? event.wallAt + limits.fixtureMs : null,
          }
        : armed(limits, event);
    case 'granted': {
      if (bounds.holds === null) return bounds;
      if (bounds.queued) {
        const admitted = armed(limits, event);
        return {
          ...admitted,
          holds: 1,
          admissionWaiting: bounds.admissionWaiting,
          idle: bounds.admissionWaiting ? null : admitted.idle,
          cpuActiveCeiling: bounds.admissionWaiting ? null : admitted.cpuActiveCeiling,
        };
      }
      const resume = bounds.holds === 0 && !bounds.admissionWaiting && event.testing;
      return {
        ...bounds,
        holds: bounds.holds + 1,
        idle: resume && bounds.idleRemaining !== null ? event.at + bounds.idleRemaining : bounds.idle,
        cpuActiveCeiling:
          resume && bounds.cpuActiveRemaining !== null ? event.at + bounds.cpuActiveRemaining : bounds.cpuActiveCeiling,
      };
    }
    case 'admission-queue': {
      if (bounds.admissionWaiting === event.waiting) return bounds;
      if (event.waiting) {
        return {
          ...bounds,
          admissionWaiting: true,
          idle: null,
          idleRemaining: bounds.idle === null ? bounds.idleRemaining : Math.max(0, bounds.idle - event.at),
          cpuActiveCeiling: null,
          cpuActiveRemaining:
            bounds.cpuActiveCeiling === null
              ? bounds.cpuActiveRemaining
              : Math.max(0, bounds.cpuActiveCeiling - event.at),
        };
      }
      const resume = !bounds.queued && bounds.holds !== 0 && event.testing;
      return {
        ...bounds,
        admissionWaiting: false,
        idle: resume && bounds.idleRemaining !== null ? event.at + bounds.idleRemaining : null,
        cpuActiveCeiling: resume && bounds.cpuActiveRemaining !== null ? event.at + bounds.cpuActiveRemaining : null,
      };
    }
    case 'released': {
      if (bounds.holds === null || bounds.holds === 0) return bounds;
      if (bounds.holds > 1) return { ...bounds, holds: bounds.holds - 1 };
      return {
        ...bounds,
        holds: 0,
        idle: null,
        idleRemaining: bounds.idle === null ? bounds.idleRemaining : Math.max(0, bounds.idle - event.at),
        cpuActiveCeiling: null,
        cpuActiveRemaining:
          bounds.cpuActiveCeiling === null
            ? bounds.cpuActiveRemaining
            : Math.max(0, bounds.cpuActiveCeiling - event.at),
      };
    }
    case 'progress':
    case 'reported': {
      const moved = event.kind === 'reported' || event.finished;
      if (bounds.queued) {
        return moved
          ? { ...bounds, idleRemaining: limits.idleMs ?? null, cpuActiveRemaining: maxCpu, cpuExtended: false }
          : bounds;
      }
      if (!event.testing) {
        return {
          ...bounds,
          idle: null,
          idleRemaining: limits.idleMs ?? null,
          cpuActiveCeiling: null,
          cpuActiveRemaining: maxCpu,
          cpuExtended: false,
        };
      }
      const restart = moved || (event.kind === 'progress' && !event.wasTesting);
      if (!restart || limits.idleMs === undefined) return bounds;
      const paused = bounds.holds === 0 || bounds.admissionWaiting;
      return {
        ...bounds,
        idle: paused ? null : event.at + limits.idleMs,
        idleRemaining: limits.idleMs,
        cpuActiveCeiling: paused || maxCpu === null ? null : event.at + maxCpu,
        cpuActiveRemaining: maxCpu,
        cpuExtended: false,
      };
    }
    case 'cpu-active': {
      if (
        bounds.queued ||
        !event.testing ||
        bounds.holds === 0 ||
        bounds.admissionWaiting ||
        bounds.idle === null ||
        limits.idleMs === undefined
      ) {
        return bounds;
      }
      const ceiling = bounds.cpuActiveCeiling ?? event.at + limits.idleMs;
      const extended = Math.min(event.at + limits.idleMs, ceiling);
      if (extended <= bounds.idle) return bounds;
      return {
        ...bounds,
        idle: extended,
        idleRemaining: Math.max(0, extended - event.at),
        cpuExtended: true,
      };
    }
    case 'fixture-done':
      return { ...bounds, fixture: null };
  }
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

/** Observed queue duration on a monotonic clock; stopping closes its interval permanently, before cleanup begins. */
export type AdmissionWait =
  | { readonly kind: 'observing'; readonly since: number | null; readonly waitedMs: number }
  | { readonly kind: 'stopped'; readonly waitedMs: number };

export type AdmissionWaitEvent =
  | { readonly kind: 'snapshot'; readonly at: number; readonly waiting: boolean }
  | { readonly kind: 'stop'; readonly at: number };

export const NO_ADMISSION_WAIT: AdmissionWait = { kind: 'observing', since: null, waitedMs: 0 };

/** Read the observed duration, not the time later spent tearing down the command or reading its report. */
export function admissionWaitMs(wait: AdmissionWait, at: number): number {
  return wait.waitedMs + (wait.kind === 'observing' && wait.since !== null ? at - wait.since : 0);
}

/** A successful completed observation opens/closes an interval; terminal/cancellation stops freeze it. */
export function stepAdmissionWait(wait: AdmissionWait, event: AdmissionWaitEvent): AdmissionWait {
  if (wait.kind === 'stopped') return wait;
  if (event.kind === 'stop') return { kind: 'stopped', waitedMs: admissionWaitMs(wait, event.at) };
  if (event.waiting) return wait.since === null ? { ...wait, since: event.at } : wait;
  return wait.since === null ? wait : { kind: 'observing', since: null, waitedMs: admissionWaitMs(wait, event.at) };
}
