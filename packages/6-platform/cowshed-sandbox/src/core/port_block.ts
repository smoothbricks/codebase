// CoWShed macOS/Linux port-block grammar, candidate enumeration, and O(1) ctz32 occupancy bitset.
// Mirrors `cowshed-gateway-types/src/session.rs` and `cowshed-core/src/metadata.rs`.
// 100% pure static-tier STS, zero throws, zero Map/Set.

import type { Int32, NoThrow } from '@scriptc/types';
import { err, ok, type Result } from './result.js';

/** Start of the macOS workspace port range (below the 49152..=65535 kernel ephemeral range). */
export const MACOS_PORT_MIN: Int32 = 32768;

/** End (inclusive) of the macOS workspace port range. */
export const MACOS_PORT_MAX: Int32 = 49151;

/** Start of the macOS fixture partition (`45056..=49151`), disjoint from production host blocks. */
export const MACOS_FIXTURE_PORT_MIN: Int32 = 45056;

/** Total ports in the macOS fixture partition (4096 = 64 blocks of 64). */
export const MACOS_FIXTURE_PORTS: Int32 = (MACOS_PORT_MAX - MACOS_FIXTURE_PORT_MIN + 1) | 0;

/** Default size of a newly allocated macOS workspace port block. */
export const NEW_PORT_BLOCK_SIZE: Int32 = 64;

/** Fixed loopback port of the per-workspace Linux netns connector. */
export const LINUX_CONNECTOR_PORT: Int32 = 7644;

/** Allocation partition: `'host'` (`32768..=45055`) or `'fixture'` (`45056..=49151`). */
export type PortAllocation = 'host' | 'fixture';

/** Contiguous power-of-two aligned port block `[base, base + size - 1]`. */
export interface PortBlock {
  readonly base: number;
  readonly size: number;
}

export interface InvalidPortBlockError {
  readonly code: 'InvalidPortBlock';
  readonly base: number;
  readonly size: number;
  readonly message: string;
}

/**
 * Count trailing zero bits in a 32-bit integer (returns `0..32`).
 * Lowers directly to hardware `rbit+clz` / `tzcnt`.
 */
export function ctz32(x: Int32): NoThrow<Int32> {
  const u: Int32 = x | 0;
  if (u === 0) {
    return 32;
  }
  return (31 - Math.clz32(u & -u)) | 0;
}

/**
 * A port block is `size` contiguous ports from `base`, where `size` is a power of two >= 2,
 * `base` is aligned to `size`, and `base + size - 1 <= 65535`.
 */
export function isPortBlock(base: number, size: number): NoThrow<boolean> {
  if (!Number.isInteger(base) || !Number.isInteger(size)) {
    return false;
  }
  const b: Int32 = base | 0;
  const s: Int32 = size | 0;
  if (b < 0 || b > 65535 || s < 2 || s > 65536) {
    return false;
  }
  if ((s & (s - 1)) !== 0) {
    return false;
  }
  if (b % s !== 0) {
    return false;
  }
  return ((b + s - 1) | 0) <= 65535;
}

/** A macOS workspace port block additionally lies inside `MACOS_PORT_MIN..=MACOS_PORT_MAX`. */
export function isMacosPortBlock(base: number, size: number): NoThrow<boolean> {
  if (!isPortBlock(base, size)) {
    return false;
  }
  const b: Int32 = base | 0;
  const s: Int32 = size | 0;
  return b >= MACOS_PORT_MIN && ((b + s - 1) | 0) <= MACOS_PORT_MAX;
}

export function createPortBlock(base: number, size: number): Result<PortBlock, InvalidPortBlockError> {
  if (!isPortBlock(base, size)) {
    return err({
      code: 'InvalidPortBlock',
      base: base | 0,
      size: size | 0,
      message: `invalid port block at ${String(base)} with size ${String(size)}; a block is a power-of-two number of ports, at least 2, with its base aligned to its size`,
    });
  }
  return ok({ base: base | 0, size: size | 0 });
}

export function portBlockLast(block: PortBlock): Int32 {
  return (block.base + block.size - 1) | 0;
}

export function portBlockOverlaps(left: PortBlock, right: PortBlock): boolean {
  return left.base <= portBlockLast(right) && right.base <= portBlockLast(left);
}

export function portAllocationStart(allocation: PortAllocation): NoThrow<Int32> {
  return allocation === 'host' ? MACOS_PORT_MIN : MACOS_FIXTURE_PORT_MIN;
}

export function portAllocationEnd(allocation: PortAllocation): NoThrow<Int32> {
  return allocation === 'host' ? (MACOS_FIXTURE_PORT_MIN - 1) | 0 : MACOS_PORT_MAX;
}

export function portAllocationContains(allocation: PortAllocation, block: PortBlock): boolean {
  if (!isMacosPortBlock(block.base, block.size)) {
    return false;
  }
  const start: Int32 = portAllocationStart(allocation);
  const end: Int32 = portAllocationEnd(allocation);
  return block.base >= start && portBlockLast(block) <= end;
}

export function portBlockPorts(block: PortBlock): Result<readonly number[], InvalidPortBlockError> {
  if (!isPortBlock(block.base, block.size)) {
    return err({
      code: 'InvalidPortBlock',
      base: block.base | 0,
      size: block.size | 0,
      message: `invalid port block at ${String(block.base)} with size ${String(block.size)}`,
    });
  }
  const out: number[] = [];
  const end: Int32 = portBlockLast(block);
  for (let p: Int32 = block.base | 0; p <= end; p = (p + 1) | 0) {
    out.push(p);
  }
  return ok(out);
}

/**
 * Every aligned block of `size` (default `NEW_PORT_BLOCK_SIZE = 64`) in the macOS allocation partition,
 * ordered lowest-base first.
 */
export function macosPortBlockCandidates(
  allocation: PortAllocation,
  size: Int32 = NEW_PORT_BLOCK_SIZE,
): readonly PortBlock[] {
  const start: Int32 = portAllocationStart(allocation);
  const end: Int32 = portAllocationEnd(allocation);
  const s: Int32 = size | 0;
  if (!portAllocationContains(allocation, { base: start, size: s })) {
    return [];
  }
  const out: PortBlock[] = [];
  const lastBase: Int32 = (end - (s - 1)) | 0;
  for (let base: Int32 = start; base <= lastBase; base = (base + s) | 0) {
    out.push({ base, size: s });
  }
  return out;
}

/**
 * Fixed `Uint32Array` occupancy bitset backed by `ctz32` for O(1)-per-word free-slot
 * allocation and release (zero Map/Set, zero heap allocation after init).
 */
export class PortBlockBitset {
  readonly capacity: Int32;
  readonly words: Uint32Array;
  private occupied: Int32;

  constructor(capacity: Int32) {
    const cap: Int32 = capacity > 0 ? capacity | 0 : 0;
    this.capacity = cap;
    const wordCount: Int32 = ((cap + 31) >>> 5) | 0;
    this.words = new Uint32Array(wordCount);
    this.occupied = 0;
  }

  /** Number of currently occupied slots. */
  occupiedCount(): NoThrow<Int32> {
    return this.occupied;
  }

  /** True if `slot` is in bounds and currently marked occupied. */
  isOccupied(slot: Int32): NoThrow<boolean> {
    const s: Int32 = slot | 0;
    if (s < 0 || s >= this.capacity) {
      return false;
    }
    const wordIdx: Int32 = s >>> 5;
    const bit: Int32 = 1 << (s & 31);
    return ((this.words[wordIdx] | 0) & bit) !== 0;
  }

  /** Mark `slot` as occupied. Returns `true` if it transitioned from free -> occupied. */
  markOccupied(slot: Int32): NoThrow<boolean> {
    const s: Int32 = slot | 0;
    if (s < 0 || s >= this.capacity) {
      return false;
    }
    const wordIdx: Int32 = s >>> 5;
    const bit: Int32 = 1 << (s & 31);
    const prev: Int32 = this.words[wordIdx] | 0;
    if ((prev & bit) !== 0) {
      return false;
    }
    this.words[wordIdx] = (prev | bit) >>> 0;
    this.occupied = (this.occupied + 1) | 0;
    return true;
  }

  /** Release `slot`. Returns `true` if it transitioned from occupied -> free. */
  release(slot: Int32): NoThrow<boolean> {
    const s: Int32 = slot | 0;
    if (s < 0 || s >= this.capacity) {
      return false;
    }
    const wordIdx: Int32 = s >>> 5;
    const bit: Int32 = 1 << (s & 31);
    const prev: Int32 = this.words[wordIdx] | 0;
    if ((prev & bit) === 0) {
      return false;
    }
    this.words[wordIdx] = (prev & ~bit) >>> 0;
    this.occupied = (this.occupied - 1) | 0;
    return true;
  }

  /**
   * Find the lowest-index free slot using `ctz32` on the inverted occupancy word, mark it occupied,
   * and return its slot index, or `-1` if all slots are occupied.
   */
  allocateFirstFree(): NoThrow<Int32> {
    const wordCount: Int32 = this.words.length | 0;
    for (let w: Int32 = 0; w < wordCount; w = (w + 1) | 0) {
      const occ: Int32 = this.words[w] | 0;
      let freeMask: Int32 = ~occ;
      const base: Int32 = (w << 5) | 0;
      const rem: Int32 = (this.capacity - base) | 0;
      if (rem < 32) {
        freeMask = freeMask & (((1 << rem) - 1) | 0);
      }
      if (freeMask !== 0) {
        const bit: Int32 = ctz32(freeMask) | 0;
        const slot: Int32 = (base + bit) | 0;
        if (slot < this.capacity) {
          this.words[w] = (occ | (1 << bit)) >>> 0;
          this.occupied = (this.occupied + 1) | 0;
          return slot;
        }
      }
    }
    return -1;
  }

  /**
   * Find the highest-index free slot (scanning words from the top down), mark it occupied,
   * and return its slot index, or `-1` if all slots are occupied.
   */
  allocateLastFree(): NoThrow<Int32> {
    const wordCount: Int32 = this.words.length | 0;
    for (let w: Int32 = (wordCount - 1) | 0; w >= 0; w = (w - 1) | 0) {
      const occ: Int32 = this.words[w] | 0;
      let freeMask: Int32 = ~occ;
      const base: Int32 = (w << 5) | 0;
      const rem: Int32 = (this.capacity - base) | 0;
      if (rem < 32) {
        freeMask = freeMask & (((1 << rem) - 1) | 0);
      }
      if (freeMask !== 0) {
        const bit: Int32 = (31 - Math.clz32(freeMask)) | 0;
        const slot: Int32 = (base + bit) | 0;
        if (slot < this.capacity) {
          this.words[w] = (occ | (1 << bit)) >>> 0;
          this.occupied = (this.occupied + 1) | 0;
          return slot;
        }
      }
    }
    return -1;
  }

  /** Clear all occupancy bits. */
  clear(): NoThrow<void> {
    const wordCount: Int32 = this.words.length | 0;
    for (let w: Int32 = 0; w < wordCount; w = (w + 1) | 0) {
      this.words[w] = 0;
    }
    this.occupied = 0;
  }
}
