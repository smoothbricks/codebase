import type { CheckFree, Immutable, NoThrow, Steady } from '@smoothbricks/aspects';
/**
 * Zero-BigInt IEEE-754 exact 48-bit Bend2 Nat bounds checks and arbitrary-precision BigInt fallback math.
 */
import { charge_at, type MemoryModel as KernelMemoryModel, tokens_fitting } from '../pool-kernel.js';
import { type MemoryModel, type PoolAsk, resolveMemoryModel, toNonNegNum } from './types.js';

/** Safe upper bound for any single operand passed into Bend2's 48-bit Nat kernel (`2^44 - 1`). */
export const MAX_KERNEL_NAT = 0x0000_0fff_ffff_ffff;
/** Safe upper bound for `val * jobs` products inside `charge_at` / `tokens_fitting` (`2^45`). */
const MAX_KERNEL_PRODUCT = 0x0000_2000_0000_0000;
const MAX_SAFE_BIG = BigInt(Number.MAX_SAFE_INTEGER);

export function toNonNegBigInt(value: number | undefined): bigint {
  if (value === undefined || !Number.isFinite(value) || value <= 0) return 0n;
  return BigInt(Math.floor(value));
}

/** @checkfree */
export function clampBigToNumber(value: bigint): NoThrow<CheckFree<Steady<number>>> {
  return value > MAX_SAFE_BIG ? Number.MAX_SAFE_INTEGER : Number(value);
}

/**
 * Exact non-overflowing check for `a * b <= 2^45` across all integers `0 <= a, b <= MAX_KERNEL_NAT` (`< 2^44`)
 * using pure IEEE-754 double arithmetic with zero `BigInt` allocations.
 */
/** @checkfree */
function productFitsKernel(a: number, b: number): NoThrow<CheckFree<Steady<boolean>>> {
  if (a === 0 || b === 0) return true;
  if (a <= 512 || b <= 512) return a * b <= MAX_KERNEL_PRODUCT;
  if (b > Math.ceil(MAX_KERNEL_PRODUCT / a)) return false;
  return a * b <= MAX_KERNEL_PRODUCT;
}

/**
 * Check whether a single scalar `charge_at` or `tokens_fitting` call fits cleanly in Bend2's
 * 48-bit Nat bounds at `unit = 1` using pure integer IEEE-754 checks (zero `BigInt` allocations).
 */
/** @checkfree */
export function fitsKernelExactScalar(
  model: MemoryModel,
  floorInt: number,
  width: number,
  roomInt: number,
): NoThrow<CheckFree<Steady<boolean>>> {
  if (width > MAX_KERNEL_NAT) return false;
  const effWidth = width >= 1 ? width : 1;
  if (floorInt > MAX_KERNEL_NAT || roomInt > MAX_KERNEL_NAT) return false;
  switch (model.kind) {
    case 'flat':
      return toNonNegNum(model.bytes) <= MAX_KERNEL_NAT;
    case 'proportional': {
      const peak = toNonNegNum(model.peakBytes);
      if (peak > MAX_KERNEL_NAT) return false;
      const measuredRaw = toNonNegNum(model.measuredJobs);
      const measured = measuredRaw >= 1 ? measuredRaw : 1;
      if (measured < effWidth) {
        if (measured > MAX_KERNEL_NAT) return false;
        if (!productFitsKernel(peak, effWidth)) return false;
        if (!productFitsKernel(roomInt, measured)) return false;
      }
      return true;
    }
    default: {
      const base = toNonNegNum(model.baseBytes);
      const perJob = toNonNegNum(model.perJobBytes);
      if (base > MAX_KERNEL_NAT || perJob > MAX_KERNEL_NAT) return false;
      if (!productFitsKernel(perJob, effWidth)) return false;
      return base + perJob * effWidth <= MAX_KERNEL_NAT;
    }
  }
}

/**
 * Single-ask exactness check inside `admitKib` using pure IEEE-754 integer arithmetic (zero `BigInt`s).
 * Assumes `0 <= held <= MAX_KERNEL_NAT`, `0 <= room <= MAX_KERNEL_NAT`, and `1 <= maxJobs <= MAX_KERNEL_NAT`.
 */
export function modelFitsKernelExactInQueue(
  model: MemoryModel,
  floorInt: number,
  leftInt: number,
  effJobs: number,
  heldInt: number,
  roomInt: number,
): boolean {
  if (floorInt > MAX_KERNEL_NAT || leftInt > MAX_KERNEL_NAT || floorInt + heldInt > MAX_KERNEL_NAT) {
    return false;
  }
  switch (model.kind) {
    case 'flat': {
      const flat = toNonNegNum(model.bytes);
      return flat <= MAX_KERNEL_NAT && flat + heldInt <= MAX_KERNEL_NAT;
    }
    case 'proportional': {
      const peak = toNonNegNum(model.peakBytes);
      if (peak > MAX_KERNEL_NAT || peak + heldInt > MAX_KERNEL_NAT) return false;
      const measuredRaw = toNonNegNum(model.measuredJobs);
      const measured = measuredRaw >= 1 ? measuredRaw : 1;
      if (measured < effJobs) {
        if (measured > MAX_KERNEL_NAT) return false;
        if (!productFitsKernel(peak, effJobs)) return false;
        if (!productFitsKernel(roomInt, measured)) return false;
      }
      return true;
    }
    case 'affine': {
      const base = toNonNegNum(model.baseBytes);
      const perJob = toNonNegNum(model.perJobBytes);
      if (base > MAX_KERNEL_NAT || perJob > MAX_KERNEL_NAT) return false;
      if (!productFitsKernel(perJob, effJobs)) return false;
      const maxCharge = base + perJob * effJobs;
      return maxCharge <= MAX_KERNEL_NAT && maxCharge + heldInt <= MAX_KERNEL_NAT;
    }
  }
}

/** Exact arbitrary-precision `charge_at` mirroring `specs/cowshed/laws/bounded_exec_schedule.bend`. */
export function chargeAtBig(model: MemoryModel, floor: bigint, tokens: bigint): bigint {
  if (tokens <= 0n) return 0n;
  let raw: bigint;
  switch (model.kind) {
    case 'flat':
      raw = toNonNegBigInt(model.bytes);
      break;
    case 'proportional': {
      const peak = toNonNegBigInt(model.peakBytes);
      const measured = BigInt(Math.max(1, toNonNegNum(model.measuredJobs)));
      const scaled = (peak * tokens + measured - 1n) / measured;
      raw = scaled > peak ? scaled : peak;
      break;
    }
    case 'affine':
      raw = toNonNegBigInt(model.baseBytes) + toNonNegBigInt(model.perJobBytes) * tokens;
      break;
  }
  return raw > floor ? raw : floor;
}

/** Exact arbitrary-precision `tokens_fitting` mirroring `specs/cowshed/laws/bounded_exec_schedule.bend`. */
export function tokensFittingBig(model: MemoryModel, floor: bigint, most: bigint, room: bigint): bigint {
  if (most <= 0n || room < floor) return 0n;
  switch (model.kind) {
    case 'flat': {
      const flat = toNonNegBigInt(model.bytes);
      return flat <= room ? most : 0n;
    }
    case 'proportional': {
      const peak = toNonNegBigInt(model.peakBytes);
      if (peak === 0n) return most;
      if (room < peak) return 0n;
      const measured = BigInt(Math.max(1, toNonNegNum(model.measuredJobs)));
      const fit = (room * measured) / peak;
      return fit < most ? fit : most;
    }
    case 'affine': {
      const base = toNonNegBigInt(model.baseBytes);
      if (room < base) return 0n;
      const slope = toNonNegBigInt(model.perJobBytes);
      if (slope === 0n) return most;
      const fit = (room - base) / slope;
      return fit < most ? fit : most;
    }
  }
}

const ZERO_FLAT_KERNEL_MEM: Immutable<KernelMemoryModel> = { $: 'MemFlat', kib: 0 };

export function toKernelMemory(model: MemoryModel, maxEffectiveJobs: number): KernelMemoryModel {
  switch (model.kind) {
    case 'flat': {
      const kib = Math.min(toNonNegNum(model.bytes), MAX_KERNEL_NAT);
      return kib === 0 ? ZERO_FLAT_KERNEL_MEM : { $: 'MemFlat', kib };
    }
    case 'proportional': {
      const peak = Math.min(toNonNegNum(model.peakBytes), MAX_KERNEL_NAT);
      if (peak === 0) return ZERO_FLAT_KERNEL_MEM;
      const measured = Math.max(1, toNonNegNum(model.measuredJobs));
      if (measured >= maxEffectiveJobs) {
        return { $: 'MemFlat', kib: peak };
      }
      return {
        $: 'MemProportional',
        peak_kib: peak,
        measured,
      };
    }
    case 'affine':
      return {
        $: 'MemAffine',
        base_kib: Math.min(toNonNegNum(model.baseBytes), MAX_KERNEL_NAT),
        per_job_kib: Math.min(toNonNegNum(model.perJobBytes), MAX_KERNEL_NAT),
      };
  }
}

/** Memory charged in KiB when `ask` (fields interpreted in KiB) is lent `tokens`. Exact with zero byte normalization. */
/** @checkfree */
export function chargeAtKib(ask: PoolAsk, tokens: number): number {
  const k = toNonNegNum(tokens);
  if (k <= 0) return 0;
  const model = resolveMemoryModel(ask);
  const floorInt = toNonNegNum(ask.floor ?? 0);
  if (fitsKernelExactScalar(model, floorInt, k, 0)) {
    return charge_at(toKernelMemory(model, k), floorInt, k);
  }
  return clampBigToNumber(chargeAtBig(model, toNonNegBigInt(ask.floor), BigInt(k)));
}

/** Maximum tokens up to `most` fitting in `roomKib` KiB (ask fields in KiB). Exact with zero byte normalization. */
/** @checkfree */
export function tokensFittingKib(ask: PoolAsk, most: number, roomKib: number): number {
  const m = toNonNegNum(most);
  const room = toNonNegNum(roomKib);
  if (m <= 0) return 0;
  const model = resolveMemoryModel(ask);
  const floorInt = toNonNegNum(ask.floor ?? 0);
  if (fitsKernelExactScalar(model, floorInt, m, room)) {
    return tokens_fitting(toKernelMemory(model, m), floorInt, m, room);
  }
  return clampBigToNumber(tokensFittingBig(model, toNonNegBigInt(ask.floor), BigInt(m), BigInt(room)));
}

/**
 * The bytes `ask` is charged when it is lent `tokens`. Routes exact representable values through
 * the proven `charge_at` kernel and uses exact arbitrary-precision arithmetic above 48-bit Nat bounds.
 */
/** @checkfree */
export function chargeAt(ask: PoolAsk, tokens: number): number {
  return chargeAtKib(ask, tokens);
}
