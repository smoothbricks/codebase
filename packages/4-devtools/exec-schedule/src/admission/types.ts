import type { Acyclic, CheckFree, Immutable, NoThrow, Steady } from '@smoothbricks/aspects';
/**
 * Pool admission domain types, explicit tagged memory models, and starved-idle token-time tracking.
 */

export const KIB = 1024;
export const MIB = 1024 * 1024;
export const GIB = 1024 * 1024 * 1024;

/** Explicit tagged memory model for pool admission (replaces the old `per_token === 0` overload). */
type __FlatMemoryModel = Acyclic<{ readonly kind: 'flat'; readonly bytes: number }>;
type __ProportionalMemoryModel = Acyclic<{
  readonly kind: 'proportional';
  readonly peakBytes: number;
  readonly measuredJobs: number;
}>;
type __AffineMemoryModel = Acyclic<{
  readonly kind: 'affine';
  readonly baseBytes: number;
  readonly perJobBytes: number;
}>;

export type MemoryModel = __FlatMemoryModel | __ProportionalMemoryModel | __AffineMemoryModel;

/** @checkfree */
export function flatMemory(bytes: number): NoThrow<CheckFree<MemoryModel>> {
  return { kind: 'flat', bytes: Math.max(0, Math.floor(bytes)) };
}

/** @checkfree */
export function proportionalMemory(peakBytes: number, measuredJobs: number): NoThrow<CheckFree<MemoryModel>> {
  return {
    kind: 'proportional',
    peakBytes: Math.max(0, Math.floor(peakBytes)),
    measuredJobs: Math.max(1, Math.floor(measuredJobs)),
  };
}

/** @checkfree */
export function affineMemory(baseBytes: number, perJobBytes: number): NoThrow<CheckFree<MemoryModel>> {
  return {
    kind: 'affine',
    baseBytes: Math.max(0, Math.floor(baseBytes)),
    perJobBytes: Math.max(0, Math.floor(perJobBytes)),
  };
}

export interface PoolAsk {
  readonly want: number;
  /** Explicit tagged memory model, or legacy flat/proportional byte count. */
  readonly memory: MemoryModel | number;
  /** Used only when `memory` is a bare byte number (maps to `proportionalMemory`). */
  readonly parallelism?: number | undefined;
  /** Optional lower memory charge floor (bytes in byte APIs, KiB in `*Kib` APIs). */
  readonly floor?: number | undefined;
  /** Canonical lock IDs this request holds exclusively for the duration of its grant. */
  readonly lockIds?: readonly string[] | undefined;
  readonly alone?: boolean | undefined;
  readonly gated?: boolean | undefined;
  readonly lend?: boolean | undefined;
  readonly left?: number | undefined;
}

export interface Holding {
  readonly holders: number;
  readonly alone: boolean;
  /** Canonical lock IDs currently held by active grants. */
  readonly locks?: Set<string> | readonly string[] | undefined;
}

export const NOTHING_HELD: Immutable<{ readonly holders: number; readonly alone: boolean }> = {
  holders: 0,
  alone: false,
};

export interface MemoryLedger extends Acyclic {
  readonly capacity: number;
  readonly held: number;
}

export interface PoolGrant<Ask extends PoolAsk> extends Acyclic {
  /** Zero-based index of the granted entry in the input `queue` (for ID-based removal, never prefix splice). */
  readonly index: number;
  readonly request: Ask;
  readonly tokens: number;
  readonly charge: number;
  readonly oversized: boolean;
}

export interface Admission<Ask extends PoolAsk> extends Acyclic {
  readonly grants: readonly PoolGrant<Ask>[];
  readonly waiting: 'cpu' | 'memory' | 'alone' | 'settle' | 'lock' | null;
  /** True whenever at least one runnable queued waiter stopped on CPU availability (needs FIFO wakeup). */
  readonly needsCpu: boolean;
}

export interface HeldGrant extends Acyclic {
  readonly id: number;
  readonly tokens: number;
  readonly charge: number;
  readonly exclusive: boolean;
}

export interface ReleaseGrantResult extends Acyclic {
  readonly released: boolean;
  readonly free: number;
  readonly held: number;
  readonly holders: readonly HeldGrant[];
}

/** @checkfree */
export function toNonNegInt(value: number | undefined): NoThrow<CheckFree<Steady<number>>> {
  return value === undefined || !Number.isFinite(value) || value <= 0 ? 0 : Math.floor(value);
}

/** Normalize a `PoolAsk`'s `memory` (and optional legacy `parallelism`) into the explicit tagged `MemoryModel`. */
/** @checkfree */
export function resolveMemoryModel(ask: Pick<PoolAsk, 'memory' | 'parallelism'>): CheckFree<MemoryModel> {
  if (typeof ask.memory === 'object') {
    return ask.memory;
  }
  const bytes = toNonNegInt(ask.memory);
  const measured = toNonNegInt(ask.parallelism);
  return measured >= 1 ? { kind: 'proportional', peakBytes: bytes, measuredJobs: measured } : { kind: 'flat', bytes };
}

/** The token-time a pool's tokens stood idle beside a starved hold. */
export class IdleBesideStarved implements Acyclic {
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

  /** @checkfree */
  tokenMs(now: number): NoThrow<CheckFree<Steady<number>>> {
    return this.#tokenMs + (this.#starved ? this.#idle * (now - this.#at) : 0);
  }
}
