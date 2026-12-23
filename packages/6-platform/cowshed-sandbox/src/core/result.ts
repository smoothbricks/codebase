// Pure static-tier STS Result<T, E>, UTF-8, and hex utilities for `@smoothbricks/cowshed-sandbox`.
// Zero Node I/O, zero throws, zero Map/Set.

import type { Acyclic, CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';

export type OkResult<T> = Acyclic<{ readonly ok: true; readonly value: T }>;
export type ErrResult<E> = Acyclic<{ readonly ok: false; readonly error: E }>;
export type Result<T, E> = OkResult<T> | ErrResult<E>;

/** @checkfree */
export function ok<T, E = never>(value: T): NoThrow<CheckFree<Result<T, E>>> {
  return { ok: true, value };
}

/** @checkfree */
export function err<E, T = never>(error: E): NoThrow<CheckFree<Result<T, E>>> {
  return { ok: false, error };
}

/**
 * Pure UTF-8 encoder (UTF-16 JS string -> Uint8Array), handling BMP and surrogate pairs.
 *
 * @checkfree
 */
export function utf8Encode(text: string): CheckFree<Uint8Array> {
  const len: Int32 = text.length | 0;
  let byteLen: Int32 = 0;
  for (let i: Int32 = 0; i < len; i = (i + 1) | 0) {
    const c: Int32 = text.charCodeAt(i) | 0;
    if (c < 0x80) {
      byteLen = (byteLen + 1) | 0;
    } else if (c < 0x800) {
      byteLen = (byteLen + 2) | 0;
    } else if (c >= 0xd800 && c <= 0xdbff && ((i + 1) | 0) < len) {
      const lo: Int32 = text.charCodeAt((i + 1) | 0) | 0;
      if (lo >= 0xdc00 && lo <= 0xdfff) {
        byteLen = (byteLen + 4) | 0;
        i = (i + 1) | 0;
      } else {
        byteLen = (byteLen + 3) | 0;
      }
    } else {
      byteLen = (byteLen + 3) | 0;
    }
  }
  const out = new Uint8Array(byteLen);
  let pos: Int32 = 0;
  for (let i: Int32 = 0; i < len; i = (i + 1) | 0) {
    const c: Int32 = text.charCodeAt(i) | 0;
    if (c < 0x80) {
      if (pos >= 0 && pos < out.length) {
        out[pos] = c;
      }
      pos = (pos + 1) | 0;
    } else if (c < 0x800) {
      const p1: Int32 = (pos + 1) | 0;
      if (pos >= 0 && pos < out.length && p1 >= 0 && p1 < out.length) {
        out[pos] = 0xc0 | (c >> 6);
        out[p1] = 0x80 | (c & 0x3f);
      }
      pos = (pos + 2) | 0;
    } else if (c >= 0xd800 && c <= 0xdbff && ((i + 1) | 0) < len) {
      const lo: Int32 = text.charCodeAt((i + 1) | 0) | 0;
      if (lo >= 0xdc00 && lo <= 0xdfff) {
        const cp: Int32 = (0x10000 + (((c - 0xd800) << 10) | (lo - 0xdc00))) | 0;
        const p1: Int32 = (pos + 1) | 0;
        const p2: Int32 = (pos + 2) | 0;
        const p3: Int32 = (pos + 3) | 0;
        if (
          pos >= 0 &&
          pos < out.length &&
          p1 >= 0 &&
          p1 < out.length &&
          p2 >= 0 &&
          p2 < out.length &&
          p3 >= 0 &&
          p3 < out.length
        ) {
          out[pos] = 0xf0 | (cp >> 18);
          out[p1] = 0x80 | ((cp >> 12) & 0x3f);
          out[p2] = 0x80 | ((cp >> 6) & 0x3f);
          out[p3] = 0x80 | (cp & 0x3f);
        }
        pos = (pos + 4) | 0;
        i = (i + 1) | 0;
      } else {
        const p1: Int32 = (pos + 1) | 0;
        const p2: Int32 = (pos + 2) | 0;
        if (pos >= 0 && pos < out.length && p1 >= 0 && p1 < out.length && p2 >= 0 && p2 < out.length) {
          out[pos] = 0xef;
          out[p1] = 0xbf;
          out[p2] = 0xbd;
        }
        pos = (pos + 3) | 0;
      }
    } else {
      const p1: Int32 = (pos + 1) | 0;
      const p2: Int32 = (pos + 2) | 0;
      if (pos >= 0 && pos < out.length && p1 >= 0 && p1 < out.length && p2 >= 0 && p2 < out.length) {
        out[pos] = 0xe0 | (c >> 12);
        out[p1] = 0x80 | ((c >> 6) & 0x3f);
        out[p2] = 0x80 | (c & 0x3f);
      }
      pos = (pos + 3) | 0;
    }
  }
  return out;
}

/**
 * Lexicographical unsigned-byte comparison on two UTF-8 byte arrays: `-1`, `0`, or `1`.
 *
 * @checkfree
 */
export function compareUtf8Bytes(a: Uint8Array, b: Uint8Array): NoThrow<CheckFree<Steady<Int32>>> {
  const la: Int32 = a.length | 0;
  const lb: Int32 = b.length | 0;
  const limit: Int32 = la < lb ? la : lb;
  for (let i: Int32 = 0; i < limit; i = (i + 1) | 0) {
    if (i < 0 || i >= a.length || i >= b.length) break;
    const ba: Int32 = a[i] | 0;
    const bb: Int32 = b[i] | 0;
    if (ba !== bb) {
      return ba < bb ? -1 : 1;
    }
  }
  if (la === lb) return 0;
  return la < lb ? -1 : 1;
}

/**
 * Zero-allocation in-place UTF-8 byte-order comparison on two UTF-16 strings: `-1`, `0`, or `1`.
 * Decodes scalar code points on demand so surrogate pairs (`U+10000..U+10FFFF`) and `U+E000..U+FFFF`
 * compare in exact UTF-8 byte order matching `compareUtf8Bytes(utf8Encode(a), utf8Encode(b))`.
 *
 * @checkfree
 */
export function compareStringsUtf8(a: string, b: string): NoThrow<CheckFree<Steady<Int32>>> {
  if (a === b) return 0;
  const la: Int32 = a.length | 0;
  const lb: Int32 = b.length | 0;
  let ia: Int32 = 0;
  let ib: Int32 = 0;
  while (ia < la && ib < lb) {
    let ca: Int32 = a.charCodeAt(ia) | 0;
    let cb: Int32 = b.charCodeAt(ib) | 0;
    if (ca === cb && (ca < 0xd800 || ca > 0xdbff)) {
      ia = (ia + 1) | 0;
      ib = (ib + 1) | 0;
      continue;
    }
    let stepA: Int32 = 1;
    if (ca >= 0xd800 && ca <= 0xdbff && ((ia + 1) | 0) < la) {
      const loA: Int32 = a.charCodeAt((ia + 1) | 0) | 0;
      if (loA >= 0xdc00 && loA <= 0xdfff) {
        ca = (0x10000 + (((ca - 0xd800) << 10) | (loA - 0xdc00))) | 0;
        stepA = 2;
      } else {
        ca = 0xfffd;
      }
    }
    let stepB: Int32 = 1;
    if (cb >= 0xd800 && cb <= 0xdbff && ((ib + 1) | 0) < lb) {
      const loB: Int32 = b.charCodeAt((ib + 1) | 0) | 0;
      if (loB >= 0xdc00 && loB <= 0xdfff) {
        cb = (0x10000 + (((cb - 0xd800) << 10) | (loB - 0xdc00))) | 0;
        stepB = 2;
      } else {
        cb = 0xfffd;
      }
    }
    if (ca !== cb) {
      return ca < cb ? -1 : 1;
    }
    ia = (ia + stepA) | 0;
    ib = (ib + stepB) | 0;
  }
  if (ia === la && ib === lb) return 0;
  return ia === la ? -1 : 1;
}

const SHELL_GAPS = new Int32Array([701, 301, 132, 57, 23, 10, 4, 1]);

/**
 * Zero-allocation in-place UTF-8 string sort without closure callback dispatch.
 *
 * @checkfree
 */
export function sortStringsUtf8InPlace(items: string[]): CheckFree<Steady<void>> {
  const n: Int32 = items.length | 0;
  if (n <= 1) return;
  for (let gi: Int32 = 0; gi < SHELL_GAPS.length; gi = (gi + 1) | 0) {
    if (gi < 0 || gi >= SHELL_GAPS.length) break;
    const gap: Int32 = SHELL_GAPS[gi] | 0;
    if (gap >= n) continue;
    for (let i: Int32 = gap; i < n; i = (i + 1) | 0) {
      const temp = items[i];
      if (temp === undefined) continue;
      let j: Int32 = i;
      while (j >= gap) {
        const prev = items[(j - gap) | 0];
        if (prev === undefined || compareStringsUtf8(prev, temp) <= 0) break;
        items[j] = prev;
        j = (j - gap) | 0;
      }
      items[j] = temp;
    }
  }
}

const HEX_CHARS = '0123456789abcdef';

/**
 * Encode `bytes[0..count]` as lowercase hexadecimal.
 *
 * @checkfree
 */
export function hexLower(bytes: Uint8Array, count: number = bytes.length): NoThrow<CheckFree<string>> {
  const c: Int32 = count | 0;
  const limit: Int32 = c < (bytes.length | 0) ? c : bytes.length | 0;
  let out = '';
  for (let i: Int32 = 0; i < limit; i = (i + 1) | 0) {
    if (i < 0 || i >= bytes.length) break;
    const b: Int32 = bytes[i] | 0;
    out += HEX_CHARS.charAt((b >>> 4) & 0xf) + HEX_CHARS.charAt(b & 0xf);
  }
  return out;
}
