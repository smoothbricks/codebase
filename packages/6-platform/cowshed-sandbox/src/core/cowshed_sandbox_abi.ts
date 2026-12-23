// Pure zero-allocation CheckFree Scoped TypeScript ABI for `@smoothbricks/cowshed-sandbox`.
// Strictly CheckFree + NoThrow, zero module-level mutable state, zero heap allocations.

import type { CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';

export const ABI_MACOS_PORT_MIN: Int32 = 32768;
export const ABI_MACOS_PORT_MAX: Int32 = 49151;
export const ABI_MACOS_FIXTURE_PORT_MIN: Int32 = 45056;
export const ABI_NEW_PORT_BLOCK_SIZE: Int32 = 64;
export const ABI_LINUX_CONNECTOR_PORT: Int32 = 7644;

export const ABI_OK: Int32 = 0;
export const ABI_ERR_OUT_OF_BOUNDS: Int32 = -1;
export const ABI_ERR_NOT_ABSOLUTE: Int32 = -2;
export const ABI_ERR_NOT_CANONICAL: Int32 = -3;
export const ABI_ERR_CONTAINS_NUL: Int32 = -4;

/**
 * Validate a port block `(base, size)`: returns `1` if `size >= 2`, power of two, `base` aligned to `size`,
 * and `0 <= base <= base + size - 1 <= 65535`; returns `0` otherwise.
 *
 * @steady @checkfree @nothrow
 */
export function validate_port_block(base: Int32, size: Int32): NoThrow<CheckFree<Steady<Int32>>> {
  const b: Int32 = base | 0;
  const s: Int32 = size | 0;
  if (b < 0 || b > 65535 || s < 2 || s > 65536) {
    return 0;
  }
  if ((s & (s - 1)) !== 0) {
    return 0;
  }
  if ((b & (s - 1)) !== 0) {
    return 0;
  }
  if (((b + s - 1) | 0) > 65535) {
    return 0;
  }
  return 1;
}

/**
 * Validate a macOS port block inside `32768..=49151`: returns `1` if valid, `0` otherwise.
 *
 * @steady @checkfree @nothrow
 */
export function validate_macos_port_block(base: Int32, size: Int32): NoThrow<CheckFree<Steady<Int32>>> {
  const b: Int32 = base | 0;
  const s: Int32 = size | 0;
  if (validate_port_block(b, s) === 0) {
    return 0;
  }
  if (b < ABI_MACOS_PORT_MIN || ((b + s - 1) | 0) > ABI_MACOS_PORT_MAX) {
    return 0;
  }
  return 1;
}

/**
 * Validate a UTF-8 POSIX path slice `buf[off .. off + len)` as absolute, lexically canonical, and NUL-free.
 * Returns `ABI_OK (0)` if valid, or a negative `ABI_ERR_*` code.
 *
 * @steady @checkfree @nothrow
 */
export function validate_sandbox_path_utf8(buf: Uint8Array, off: Int32, len: Int32): NoThrow<CheckFree<Steady<Int32>>> {
  const o: Int32 = off | 0;
  const l: Int32 = len | 0;
  const bufLen: Int32 = buf.length | 0;
  if (o < 0 || l < 0 || ((o + l) | 0) > bufLen) {
    return ABI_ERR_OUT_OF_BOUNDS;
  }
  if (l === 0) {
    return ABI_ERR_NOT_ABSOLUTE;
  }
  if (o >= buf.length) {
    return ABI_ERR_OUT_OF_BOUNDS;
  }
  if ((buf[o] | 0) !== 0x2f) {
    return ABI_ERR_NOT_ABSOLUTE;
  }
  if (l === 1) {
    return ABI_OK;
  }
  const end: Int32 = (o + l) | 0;
  let segLen: Int32 = 0;
  let segAllDots: Int32 = 1;
  let invalidCanonical: Int32 = 0;
  for (let i: Int32 = (o + 1) | 0; i < end; i = (i + 1) | 0) {
    if (i < 0 || i >= buf.length) {
      return ABI_ERR_OUT_OF_BOUNDS;
    }
    const b: Int32 = buf[i] | 0;
    if (b === 0) {
      return ABI_ERR_CONTAINS_NUL;
    }
    if (b === 0x2f) {
      if (segLen === 0 || ((segLen === 1 || segLen === 2) && segAllDots === 1)) {
        invalidCanonical = 1;
      }
      segLen = 0;
      segAllDots = 1;
    } else {
      segLen = (segLen + 1) | 0;
      if (b !== 0x2e) {
        segAllDots = 0;
      }
    }
  }
  if (invalidCanonical !== 0 || segLen === 0 || ((segLen === 1 || segLen === 2) && segAllDots === 1)) {
    return ABI_ERR_NOT_CANONICAL;
  }
  return ABI_OK;
}

/**
 * Component-wise path prefix check `pathBuf[pathOff..pathOff+pathLen)` starts with `pfxBuf[pfxOff..pfxOff+pfxLen)`.
 *
 * @steady @checkfree @nothrow
 */
function utf8StartsWithChecked(
  pathBuf: Uint8Array,
  pathOff: Int32,
  pathLen: Int32,
  pfxBuf: Uint8Array,
  pfxOff: Int32,
  pfxLen: Int32,
): NoThrow<CheckFree<Steady<Int32>>> {
  const po: Int32 = pathOff | 0;
  const pl: Int32 = pathLen | 0;
  const xo: Int32 = pfxOff | 0;
  const xl: Int32 = pfxLen | 0;
  if (po < 0 || pl <= 0 || po >= pathBuf.length || ((po + pl) | 0) > pathBuf.length) {
    return 0;
  }
  if (xo < 0 || xl <= 0 || xo >= pfxBuf.length || ((xo + xl) | 0) > pfxBuf.length) {
    return 0;
  }
  if (xl === 1 && (pfxBuf[xo] | 0) === 0x2f) {
    return (pathBuf[po] | 0) === 0x2f ? 1 : 0;
  }
  if (pl < xl) {
    return 0;
  }
  for (let i: Int32 = 0; i < xl; i = (i + 1) | 0) {
    const pi: Int32 = (po + i) | 0;
    const xi: Int32 = (xo + i) | 0;
    if (pi < 0 || pi >= pathBuf.length || xi < 0 || xi >= pfxBuf.length) {
      return 0;
    }
    if ((pathBuf[pi] | 0) !== (pfxBuf[xi] | 0)) {
      return 0;
    }
  }
  if (pl === xl) {
    return 1;
  }
  const sepIdx: Int32 = (po + xl) | 0;
  if (sepIdx < 0 || sepIdx >= pathBuf.length) {
    return 0;
  }
  return (pathBuf[sepIdx] | 0) === 0x2f ? 1 : 0;
}

/**
 * Component-wise intersection check between two canonical UTF-8 POSIX paths.
 * Returns `1` if either path equals or is a prefix of the other, `0` if disjoint, or `ABI_ERR_OUT_OF_BOUNDS (-1)`.
 *
 * @steady @checkfree @nothrow
 */
export function paths_intersect_utf8(
  leftBuf: Uint8Array,
  leftOff: Int32,
  leftLen: Int32,
  rightBuf: Uint8Array,
  rightOff: Int32,
  rightLen: Int32,
): NoThrow<CheckFree<Steady<Int32>>> {
  const lo: Int32 = leftOff | 0;
  const ll: Int32 = leftLen | 0;
  const ro: Int32 = rightOff | 0;
  const rl: Int32 = rightLen | 0;
  if (lo < 0 || ll < 0 || ((lo + ll) | 0) > (leftBuf.length | 0)) {
    return ABI_ERR_OUT_OF_BOUNDS;
  }
  if (ro < 0 || rl < 0 || ((ro + rl) | 0) > (rightBuf.length | 0)) {
    return ABI_ERR_OUT_OF_BOUNDS;
  }
  if (ll === 0 || rl === 0) {
    return 0;
  }
  if (utf8StartsWithChecked(leftBuf, lo, ll, rightBuf, ro, rl) !== 0) {
    return 1;
  }
  if (utf8StartsWithChecked(rightBuf, ro, rl, leftBuf, lo, ll) !== 0) {
    return 1;
  }
  return 0;
}
