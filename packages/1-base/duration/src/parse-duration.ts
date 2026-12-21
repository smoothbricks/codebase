/**
 * Parse Duration - Zero-regex single-pass ASCII duration string parser.
 *
 * Parses human-readable duration strings into milliseconds.
 */

import type { DurationString, Milliseconds } from './types.js';

function invalidDuration(duration: string): never {
  throw new Error(
    `Invalid duration format: "${duration}". Expected "N unit" (e.g., "5 minutes", "24 hours", "100 ms")`,
  );
}

function matchAsciiCi(str: string, start: number, targetLower: string): boolean {
  if (str.length - start !== targetLower.length) return false;
  for (let i = 0; i < targetLower.length; i++) {
    if ((str.charCodeAt(start + i) | 0x20) !== targetLower.charCodeAt(i)) return false;
  }
  return true;
}

function unitScaleMs(str: string, start: number): number {
  const len = str.length - start;
  if (len <= 0) return -1;
  const c0 = str.charCodeAt(start) | 0x20;
  switch (c0) {
    case 0x6d: // 'm'
      if (len === 1) return 60_000;
      if (len === 2 && (str.charCodeAt(start + 1) | 0x20) === 0x73) return 1; // 'ms'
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

function isUnicodeSpace(code: number): boolean {
  return (
    code === 0x20 ||
    (code >= 0x09 && code <= 0x0d) ||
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
export function parseDuration(duration: DurationString): Milliseconds {
  const n = duration.length;
  if (n < 2) invalidDuration(duration);

  let i = 0;
  let intAcc = 0;
  let intDigits = 0;
  while (i < n) {
    const d = duration.charCodeAt(i) - 0x30;
    if (d < 0 || d > 9) break;
    if (intDigits < 15) intAcc = intAcc * 10 + d;
    intDigits++;
    i++;
  }
  if (intDigits === 0) invalidDuration(duration);

  let hasDecimal = false;
  if (i < n && duration.charCodeAt(i) === 0x2e) {
    hasDecimal = true;
    i++;
    let fracDigits = 0;
    while (i < n) {
      const d = duration.charCodeAt(i) - 0x30;
      if (d < 0 || d > 9) break;
      fracDigits++;
      i++;
    }
    if (fracDigits === 0) invalidDuration(duration);
  }

  const numEnd = i;
  while (i < n && isUnicodeSpace(duration.charCodeAt(i))) {
    i++;
  }

  const scale = unitScaleMs(duration, i);
  if (scale < 0) invalidDuration(duration);

  const value = !hasDecimal && intDigits <= 15 ? intAcc : Number.parseFloat(duration.slice(0, numEnd));
  return value * scale;
}
