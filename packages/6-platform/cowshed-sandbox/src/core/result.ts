// Pure static-tier STS Result<T, E>, UTF-8, and hex utilities for `@smoothbricks/cowshed-sandbox`.
// Zero Node I/O, zero throws, zero Map/Set.

import type { Int32, NoThrow } from '@scriptc/types';

export type Result<T, E> = { readonly ok: true; readonly value: T } | { readonly ok: false; readonly error: E };

export function ok<T, E = never>(value: T): NoThrow<Result<T, E>> {
  return { ok: true, value };
}

export function err<E, T = never>(error: E): NoThrow<Result<T, E>> {
  return { ok: false, error };
}

/**
 * Pure UTF-8 encoder (UTF-16 JS string -> Uint8Array), handling BMP and surrogate pairs.
 */
export function utf8Encode(text: string): Uint8Array {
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
      out[pos] = c;
      pos = (pos + 1) | 0;
    } else if (c < 0x800) {
      out[pos] = 0xc0 | (c >> 6);
      out[(pos + 1) | 0] = 0x80 | (c & 0x3f);
      pos = (pos + 2) | 0;
    } else if (c >= 0xd800 && c <= 0xdbff && ((i + 1) | 0) < len) {
      const lo: Int32 = text.charCodeAt((i + 1) | 0) | 0;
      if (lo >= 0xdc00 && lo <= 0xdfff) {
        const cp: Int32 = (0x10000 + (((c - 0xd800) << 10) | (lo - 0xdc00))) | 0;
        out[pos] = 0xf0 | (cp >> 18);
        out[(pos + 1) | 0] = 0x80 | ((cp >> 12) & 0x3f);
        out[(pos + 2) | 0] = 0x80 | ((cp >> 6) & 0x3f);
        out[(pos + 3) | 0] = 0x80 | (cp & 0x3f);
        pos = (pos + 4) | 0;
        i = (i + 1) | 0;
      } else {
        out[pos] = 0xef;
        out[(pos + 1) | 0] = 0xbf;
        out[(pos + 2) | 0] = 0xbd;
        pos = (pos + 3) | 0;
      }
    } else {
      out[pos] = 0xe0 | (c >> 12);
      out[(pos + 1) | 0] = 0x80 | ((c >> 6) & 0x3f);
      out[(pos + 2) | 0] = 0x80 | (c & 0x3f);
      pos = (pos + 3) | 0;
    }
  }
  return out;
}

/** Lexicographical unsigned-byte comparison on two UTF-8 byte arrays: `-1`, `0`, or `1`. */
export function compareUtf8Bytes(a: Uint8Array, b: Uint8Array): Int32 {
  const la: Int32 = a.length | 0;
  const lb: Int32 = b.length | 0;
  const limit: Int32 = la < lb ? la : lb;
  for (let i: Int32 = 0; i < limit; i = (i + 1) | 0) {
    const ba: Int32 = a[i] | 0;
    const bb: Int32 = b[i] | 0;
    if (ba !== bb) {
      return ba < bb ? -1 : 1;
    }
  }
  if (la === lb) return 0;
  return la < lb ? -1 : 1;
}

/** Lexicographical UTF-8 byte-order comparison on two strings: `-1`, `0`, or `1`. */
export function compareStringsUtf8(a: string, b: string): Int32 {
  if (a === b) return 0;
  return compareUtf8Bytes(utf8Encode(a), utf8Encode(b));
}

const HEX_CHARS = '0123456789abcdef';

/**
 * Encode `bytes[0..count]` as lowercase hexadecimal.
 */
export function hexLower(bytes: Uint8Array, count: number = bytes.length): string {
  const c: Int32 = count | 0;
  const limit: Int32 = c < (bytes.length | 0) ? c : bytes.length | 0;
  let out = '';
  for (let i: Int32 = 0; i < limit; i = (i + 1) | 0) {
    const b: Int32 = bytes[i] | 0;
    out += HEX_CHARS.charAt((b >>> 4) & 0xf) + HEX_CHARS.charAt(b & 0xf);
  }
  return out;
}
