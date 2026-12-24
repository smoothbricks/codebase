/**
 * Parse Duration - Zero-regex, zero-slice single-pass ASCII duration string parser.
 *
 * Parses human-readable duration strings into milliseconds.
 */

import type { CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
import type { DurationString, Milliseconds } from './types.js';

function invalidDuration(duration: string): never {
  throw new Error(
    `Invalid duration format: "${duration}". Expected "N unit" (e.g., "5 minutes", "24 hours", "100 ms")`,
  );
}

/** @checkfree */
function matchAsciiCi(str: string, start: Int32, targetLower: string): NoThrow<CheckFree<Steady<boolean>>> {
  const tLen: Int32 = targetLower.length;
  if (((str.length - start) | 0) !== tLen) return false;
  for (let i: Int32 = 0; i < tLen; i = (i + 1) | 0) {
    if ((str.charCodeAt((start + i) | 0) | 0x20) !== targetLower.charCodeAt(i)) return false;
  }
  return true;
}

/** @checkfree */
function unitScaleMs(str: string, start: Int32): NoThrow<CheckFree<Steady<Int32>>> {
  const len: Int32 = (str.length - start) | 0;
  if (len <= 0) return -1;
  const c0: Int32 = str.charCodeAt(start) | 0x20;
  switch (c0) {
    case 0x6d: // 'm'
      if (len === 1) return 60_000;
      if (len === 2 && (str.charCodeAt((start + 1) | 0) | 0x20) === 0x73) {
        return 1; // 'ms'
      }
      if (len === 3 && matchAsciiCi(str, start, 'min')) return 60_000;
      if (len === 6 && matchAsciiCi(str, start, 'minute')) return 60_000;
      if (len === 7 && matchAsciiCi(str, start, 'minutes')) return 60_000;
      if (len === 11 && matchAsciiCi(str, start, 'millisecond')) return 1;
      if (len === 12 && matchAsciiCi(str, start, 'milliseconds')) return 1;
      return -1;
    case 0x73: // 's'
      if (len === 1) return 1_000;
      if (len === 6 && matchAsciiCi(str, start, 'second')) return 1_000;
      if (len === 7 && matchAsciiCi(str, start, 'seconds')) return 1_000;
      return -1;
    case 0x68: // 'h'
      if (len === 1) return 3_600_000;
      if (len === 4 && matchAsciiCi(str, start, 'hour')) return 3_600_000;
      if (len === 5 && matchAsciiCi(str, start, 'hours')) return 3_600_000;
      return -1;
    case 0x64: // 'd'
      if (len === 1) return 86_400_000;
      if (len === 3 && matchAsciiCi(str, start, 'day')) return 86_400_000;
      if (len === 4 && matchAsciiCi(str, start, 'days')) return 86_400_000;
      return -1;
    case 0x77: // 'w'
      if (len === 1) return 604_800_000;
      if (len === 4 && matchAsciiCi(str, start, 'week')) return 604_800_000;
      if (len === 5 && matchAsciiCi(str, start, 'weeks')) return 604_800_000;
      return -1;
    default:
      return -1;
  }
}

/** @checkfree */
function isUnicodeSpace(code: Int32): NoThrow<CheckFree<Steady<boolean>>> {
  if (code <= 0x20) return code === 0x20 || (code >= 0x09 && code <= 0x0d);
  if (code < 0xa0) return false;
  return (
    code === 0xa0 ||
    code === 0xfeff ||
    code === 0x1680 ||
    (code >= 0x2000 && code <= 0x200a) ||
    code === 0x2028 ||
    code === 0x2029 ||
    code === 0x202f ||
    code === 0x205f ||
    code === 0x3000
  );
}

/**
 * Parse duration string to milliseconds.
 *
 * Supports: "N ms", "N milliseconds", "N seconds", "N minutes", "N hours", "N days", "N weeks"
 */
/** @checkfree */
export function parseDuration(duration: DurationString): CheckFree<Steady<Milliseconds>> {
  const n: Int32 = duration.length;
  if (n < 2) invalidDuration(duration);

  let i: Int32 = 0;
  let sigAcc = 0;
  let intDigits: Int32 = 0;
  while (i < n) {
    const d: Int32 = (duration.charCodeAt(i) - 0x30) | 0;
    if (d < 0 || d > 9) break;
    if (intDigits < 15) sigAcc = sigAcc * 10 + d;
    intDigits = (intDigits + 1) | 0;
    i = (i + 1) | 0;
  }
  if (intDigits === 0) invalidDuration(duration);

  let hasDecimal = false;
  let totalDigits: Int32 = intDigits;
  let fracScale = 1;
  if (i < n && duration.charCodeAt(i) === 0x2e) {
    hasDecimal = true;
    i = (i + 1) | 0;
    let fracDigits: Int32 = 0;
    while (i < n) {
      const d: Int32 = (duration.charCodeAt(i) - 0x30) | 0;
      if (d < 0 || d > 9) break;
      if (totalDigits < 15) {
        sigAcc = sigAcc * 10 + d;
        fracScale *= 10;
      }
      totalDigits = (totalDigits + 1) | 0;
      fracDigits = (fracDigits + 1) | 0;
      i = (i + 1) | 0;
    }
    if (fracDigits === 0) invalidDuration(duration);
  }

  const numEnd: Int32 = i;
  while (i < n && isUnicodeSpace(duration.charCodeAt(i) | 0)) {
    i = (i + 1) | 0;
  }

  const scale: Int32 = unitScaleMs(duration, i);
  if (scale < 0) invalidDuration(duration);

  const value =
    totalDigits <= 15 ? (hasDecimal ? sigAcc / fracScale : sigAcc) : Number.parseFloat(duration.slice(0, numEnd));
  return value * scale;
}
