import type { CheckFree } from '@smoothbricks/aspects';
import { hashTextLimbs, MAX_JSON_DEPTH, quoteJsonString } from './exact-json.js';
import type { FingerprintLocalEntry, ParsedFingerprintRecord } from './types.js';

interface FastCursor {
  readonly text: string;
  readonly cleanStrings: boolean;
  at: number;
  nextBs: number;
  lo32: number;
  hi32: number;
}

interface CanonicalField {
  readonly key: string;
  readonly canonical: string;
}

const MAX_U32 = 0xffff_ffff;
const TWO_POW_32 = 4294967296;
// eslint-disable-next-line no-control-regex
const CTRL_OR_SURROGATE_RE = /[\u0000-\u001f\ud800-\udfff]/;

function skipSpace(c: FastCursor): void {
  const text = c.text;
  const len = text.length;
  let at = c.at;
  while (at < len) {
    const code = text.charCodeAt(at);
    if (code !== 0x20 && code !== 0x09 && code !== 0x0a && code !== 0x0d) break;
    at += 1;
  }
  c.at = at;
}

function isCanonicalEscape(esc: number): boolean {
  return esc === 0x22 || esc === 0x5c || esc === 0x62 || esc === 0x66 || esc === 0x6e || esc === 0x72 || esc === 0x74;
}

/**
 * If `c.cleanStrings` holds and no backslash lies before the closing `"`, returns the closing `"` index in O(1) SIMD `indexOf`;
 * otherwise returns `-1` so the caller runs the escape-aware loop.
 */
function tryUnescapedQuoteEnd(c: FastCursor, afterOpenQuote: number): number {
  if (!c.cleanStrings) return -1;
  const text = c.text;
  const qEnd = text.indexOf('"', afterOpenQuote);
  if (qEnd === -1) return -2;
  let nextBs = c.nextBs;
  if (nextBs !== -1 && nextBs < afterOpenQuote) {
    nextBs = text.indexOf('\\', afterOpenQuote);
    c.nextBs = nextBs;
  }
  if (nextBs !== -1 && nextBs < qEnd) return -1;
  return qEnd;
}

/** Decode a JSON string at `c.at` (must start at `"`), returning `null` on malformed input. */
function readDecodedString(c: FastCursor): string | null {
  const text = c.text;
  const start = c.at;
  if (text.charCodeAt(start) !== 0x22) return null;
  const fastEnd = tryUnescapedQuoteEnd(c, start + 1);
  if (fastEnd >= 0) {
    c.at = fastEnd + 1;
    return text.slice(start + 1, fastEnd);
  }
  if (fastEnd === -2) return null;
  const len = text.length;
  let at = start + 1;
  let hasEscapeOrSpecial = false;
  while (at < len) {
    const code = text.charCodeAt(at);
    if (code === 0x22) {
      c.at = at + 1;
      if (!hasEscapeOrSpecial) return text.slice(start + 1, at);
      try {
        const parsed: unknown = JSON.parse(text.slice(start, c.at));
        return typeof parsed === 'string' ? parsed : null;
      } catch {
        return null;
      }
    }
    if (code === 0x5c) {
      hasEscapeOrSpecial = true;
      at += 2;
    } else {
      if (code < 0x20) return null;
      at += 1;
    }
  }
  return null;
}

/**
 * Scan a JSON string at `c.at` and return its canonical `'s"..."'` form directly without decoding
 * whenever only canonical escapes (`\"`, `\\`, `\b`, `\f`, `\n`, `\r`, `\t`) and non-surrogate chars `>= 0x20` appear.
 */
function readCanonicalString(c: FastCursor): string | null {
  const text = c.text;
  const start = c.at;
  if (text.charCodeAt(start) !== 0x22) return null;
  const fastEnd = tryUnescapedQuoteEnd(c, start + 1);
  if (fastEnd >= 0) {
    c.at = fastEnd + 1;
    return `s${text.slice(start, fastEnd + 1)}`;
  }
  if (fastEnd === -2) return null;
  const len = text.length;
  let at = start + 1;
  let needsParse = false;
  while (at < len) {
    const code = text.charCodeAt(at);
    if (code === 0x22) {
      c.at = at + 1;
      if (!needsParse) return `s${text.slice(start, c.at)}`;
      try {
        const parsed: unknown = JSON.parse(text.slice(start, c.at));
        return typeof parsed === 'string' ? `s${quoteJsonString(parsed)}` : null;
      } catch {
        return null;
      }
    }
    if (code === 0x5c) {
      if (at + 1 >= len) return null;
      if (!isCanonicalEscape(text.charCodeAt(at + 1))) needsParse = true;
      at += 2;
    } else {
      if (code < 0x20) return null;
      if (code >= 0xd800 && code <= 0xdfff) needsParse = true;
      at += 1;
    }
  }
  return null;
}

/** Validate and skip a JSON string in place with zero allocation when clean. */
function skipValidString(c: FastCursor): boolean {
  const text = c.text;
  const start = c.at;
  if (text.charCodeAt(start) !== 0x22) return false;
  const fastEnd = tryUnescapedQuoteEnd(c, start + 1);
  if (fastEnd >= 0) {
    c.at = fastEnd + 1;
    return true;
  }
  if (fastEnd === -2) return false;
  const len = text.length;
  let at = start + 1;
  let needsParse = false;
  while (at < len) {
    const code = text.charCodeAt(at);
    if (code === 0x22) {
      c.at = at + 1;
      if (!needsParse) return true;
      try {
        return typeof JSON.parse(text.slice(start, c.at)) === 'string';
      } catch {
        return false;
      }
    }
    if (code === 0x5c) {
      if (at + 1 >= len) return false;
      if (!isCanonicalEscape(text.charCodeAt(at + 1))) needsParse = true;
      at += 2;
    } else {
      if (code < 0x20) return false;
      at += 1;
    }
  }
  return false;
}

/** Scan an exact JSON integer and return its canonical `'n...'` representation (`-0` -> `'n0'`) without `BigInt`. */
function readCanonicalInteger(c: FastCursor): string | null {
  const text = c.text;
  const len = text.length;
  const start = c.at;
  let at = start;
  const neg = text.charCodeAt(at) === 0x2d;
  if (neg) at += 1;
  const digitStart = at;
  while (at < len) {
    const code = text.charCodeAt(at);
    if (code < 0x30 || code > 0x39) break;
    at += 1;
  }
  const next = text.charCodeAt(at);
  if (next === 0x2e || next === 0x65 || next === 0x45) return null;
  const digitLen = at - digitStart;
  if (digitLen === 0) return null;
  if (digitLen > 1 && text.charCodeAt(digitStart) === 0x30) return null;
  c.at = at;
  if (neg && digitLen === 1 && text.charCodeAt(digitStart) === 0x30) return 'n0';
  return `n${text.slice(start, at)}`;
}

/** Parse a `uint64` JSON integer (`0 <= x <= 2^64 - 1`) into `(c.lo32, c.hi32)` with zero `BigInt` allocation. */
function readU64Limbs(c: FastCursor): boolean {
  const text = c.text;
  const len = text.length;
  const start = c.at;
  let at = start;
  let lo = 0;
  let hi = 0;
  while (at < len) {
    const code = text.charCodeAt(at);
    if (code < 0x30 || code > 0x39) break;
    const d = code - 0x30;
    const loProd = lo * 10 + d;
    lo = loProd >>> 0;
    const carry = Math.floor(loProd / TWO_POW_32);
    const hiProd = hi * 10 + carry;
    if (hiProd > MAX_U32) return false;
    hi = hiProd >>> 0;
    at += 1;
  }
  const next = text.charCodeAt(at);
  if (next === 0x2e || next === 0x65 || next === 0x45) return false;
  const digitLen = at - start;
  if (digitLen === 0 || (digitLen > 1 && text.charCodeAt(start) === 0x30)) return false;
  c.at = at;
  c.lo32 = lo;
  c.hi32 = hi;
  return true;
}

/** Validate and skip any ExactJson value in place with zero heap allocation on scalars/arrays/objects. */
function skipExactValue(c: FastCursor, depth: number): boolean {
  if (depth >= MAX_JSON_DEPTH) return false;
  skipSpace(c);
  const text = c.text;
  const code = text.charCodeAt(c.at);
  switch (code) {
    case 0x22:
      return skipValidString(c);
    case 0x74:
      if (!text.startsWith('true', c.at)) return false;
      c.at += 4;
      return true;
    case 0x66:
      if (!text.startsWith('false', c.at)) return false;
      c.at += 5;
      return true;
    case 0x6e:
      if (!text.startsWith('null', c.at)) return false;
      c.at += 4;
      return true;
    case 0x5b: {
      c.at += 1;
      skipSpace(c);
      if (text.charCodeAt(c.at) === 0x5d) {
        c.at += 1;
        return true;
      }
      for (;;) {
        if (!skipExactValue(c, depth + 1)) return false;
        skipSpace(c);
        const next = text.charCodeAt(c.at);
        c.at += 1;
        if (next === 0x5d) return true;
        if (next !== 0x2c) return false;
      }
    }
    case 0x7b: {
      c.at += 1;
      skipSpace(c);
      if (text.charCodeAt(c.at) === 0x7d) {
        c.at += 1;
        return true;
      }
      for (;;) {
        skipSpace(c);
        if (!skipValidString(c)) return false;
        skipSpace(c);
        if (text.charCodeAt(c.at) !== 0x3a) return false;
        c.at += 1;
        if (!skipExactValue(c, depth + 1)) return false;
        skipSpace(c);
        const next = text.charCodeAt(c.at);
        c.at += 1;
        if (next === 0x7d) return true;
        if (next !== 0x2c) return false;
      }
    }
    default:
      return (code === 0x2d || (code >= 0x30 && code <= 0x39)) && readCanonicalInteger(c) !== null;
  }
}

/** Stream-canonicalize an identity field value directly from `c.text`; bails (`null`) on nested objects. */
function readCanonicalValue(c: FastCursor, depth: number): string | null {
  if (depth >= MAX_JSON_DEPTH) return null;
  skipSpace(c);
  const text = c.text;
  const code = text.charCodeAt(c.at);
  switch (code) {
    case 0x22:
      return readCanonicalString(c);
    case 0x74:
      if (!text.startsWith('true', c.at)) return null;
      c.at += 4;
      return 'btrue';
    case 0x66:
      if (!text.startsWith('false', c.at)) return null;
      c.at += 5;
      return 'bfalse';
    case 0x6e:
      if (!text.startsWith('null', c.at)) return null;
      c.at += 4;
      return 'z';
    case 0x5b: {
      c.at += 1;
      skipSpace(c);
      if (text.charCodeAt(c.at) === 0x5d) {
        c.at += 1;
        return '[]';
      }
      const parts: string[] = ['['];
      let first = true;
      for (;;) {
        const item = readCanonicalValue(c, depth + 1);
        if (item === null) return null;
        if (!first) parts.push(',');
        first = false;
        parts.push(item);
        skipSpace(c);
        const next = text.charCodeAt(c.at);
        c.at += 1;
        if (next === 0x5d) {
          parts.push(']');
          return parts.join('');
        }
        if (next !== 0x2c) return null;
      }
    }
    default:
      if (code === 0x2d || (code >= 0x30 && code <= 0x39)) return readCanonicalInteger(c);
      return null;
  }
}

/** Stream-canonicalize `rustflags` while stripping `"--sysroot" <next>` and `"--sysroot=..."` in place. */
function readCanonicalRustflags(c: FastCursor): string | null {
  skipSpace(c);
  const text = c.text;
  if (text.charCodeAt(c.at) !== 0x5b) return readCanonicalValue(c, 1);
  c.at += 1;
  skipSpace(c);
  if (text.charCodeAt(c.at) === 0x5d) {
    c.at += 1;
    return '[]';
  }
  const parts: string[] = ['['];
  let first = true;
  let dropNext = false;
  for (;;) {
    skipSpace(c);
    let elide = false;
    let itemCanonical: string | null = null;
    if (dropNext) {
      if (!skipExactValue(c, 2)) return null;
      dropNext = false;
      elide = true;
    } else if (text.charCodeAt(c.at) === 0x22) {
      const saved = c.at;
      const str = readDecodedString(c);
      if (str === null) return null;
      if (str === '--sysroot') {
        dropNext = true;
        elide = true;
      } else if (str.startsWith('--sysroot=')) {
        elide = true;
      } else if (c.cleanStrings && (c.nextBs === -1 || c.nextBs > c.at)) {
        itemCanonical = `s${text.slice(saved, c.at)}`;
      } else {
        c.at = saved;
        itemCanonical = readCanonicalString(c);
        if (itemCanonical === null) return null;
      }
    } else {
      itemCanonical = readCanonicalValue(c, 2);
      if (itemCanonical === null) return null;
    }
    if (!elide && itemCanonical !== null) {
      if (!first) parts.push(',');
      first = false;
      parts.push(itemCanonical);
    }
    skipSpace(c);
    const next = text.charCodeAt(c.at);
    c.at += 1;
    if (next === 0x5d) {
      parts.push(']');
      return parts.join('');
    }
    if (next !== 0x2c) return null;
  }
}

function readDepsArray(c: FastCursor): { readonly hash: string; readonly name: string }[] | null {
  skipSpace(c);
  const text = c.text;
  if (text.charCodeAt(c.at) !== 0x5b) return null;
  c.at += 1;
  const deps: { readonly hash: string; readonly name: string }[] = [];
  skipSpace(c);
  if (text.charCodeAt(c.at) === 0x5d) {
    c.at += 1;
    return deps;
  }
  for (;;) {
    skipSpace(c);
    if (text.charCodeAt(c.at) !== 0x5b) return null;
    c.at += 1;
    skipSpace(c);
    if (!readU64Limbs(c)) return null;
    skipSpace(c);
    if (text.charCodeAt(c.at) !== 0x2c) return null;
    c.at += 1;
    skipSpace(c);
    const name = readDecodedString(c);
    if (name === null) return null;
    skipSpace(c);
    if (text.charCodeAt(c.at) !== 0x2c) return null;
    c.at += 1;
    skipSpace(c);
    if (text.startsWith('true', c.at)) c.at += 4;
    else if (text.startsWith('false', c.at)) c.at += 5;
    else return null;
    skipSpace(c);
    if (text.charCodeAt(c.at) !== 0x2c) return null;
    c.at += 1;
    skipSpace(c);
    if (!readU64Limbs(c)) return null;
    const hash = hashTextLimbs(c.lo32, c.hi32);
    skipSpace(c);
    if (text.charCodeAt(c.at) !== 0x5d) return null;
    c.at += 1;
    deps.push({ hash, name });
    skipSpace(c);
    const next = text.charCodeAt(c.at);
    c.at += 1;
    if (next === 0x5d) return deps;
    if (next !== 0x2c) return null;
  }
}

function readSingleStringPropObject(c: FastCursor, requiredKey: string): string | null {
  skipSpace(c);
  const text = c.text;
  if (text.charCodeAt(c.at) !== 0x7b) return null;
  c.at += 1;
  skipSpace(c);
  if (text.charCodeAt(c.at) === 0x7d) return null;
  let found: string | null = null;
  const seen: string[] = [];
  for (;;) {
    skipSpace(c);
    const k = readDecodedString(c);
    if (k === null || k === '__proto__' || seen.includes(k)) return null;
    seen.push(k);
    skipSpace(c);
    if (text.charCodeAt(c.at) !== 0x3a) return null;
    c.at += 1;
    if (k === requiredKey) {
      skipSpace(c);
      const val = readDecodedString(c);
      if (val === null) return null;
      found = val;
    } else if (!skipExactValue(c, 3)) {
      return null;
    }
    skipSpace(c);
    const next = text.charCodeAt(c.at);
    c.at += 1;
    if (next === 0x7d) return found;
    if (next !== 0x2c) return null;
  }
}

function validateRerunIfEnvChanged(c: FastCursor): boolean {
  skipSpace(c);
  const text = c.text;
  if (text.charCodeAt(c.at) !== 0x7b) return false;
  c.at += 1;
  skipSpace(c);
  if (text.charCodeAt(c.at) === 0x7d) return false;
  let hasVar = false;
  let hasVal = false;
  const seen: string[] = [];
  for (;;) {
    skipSpace(c);
    const k = readDecodedString(c);
    if (k === null || k === '__proto__' || seen.includes(k)) return false;
    seen.push(k);
    skipSpace(c);
    if (text.charCodeAt(c.at) !== 0x3a) return false;
    c.at += 1;
    if (k === 'var') {
      skipSpace(c);
      if (!skipValidString(c)) return false;
      hasVar = true;
    } else if (k === 'val') {
      skipSpace(c);
      if (text.startsWith('null', c.at)) c.at += 4;
      else if (!skipValidString(c)) return false;
      hasVal = true;
    } else if (!skipExactValue(c, 3)) {
      return false;
    }
    skipSpace(c);
    const next = text.charCodeAt(c.at);
    c.at += 1;
    if (next === 0x7d) return hasVar && hasVal;
    if (next !== 0x2c) return false;
  }
}

function readLocalArray(c: FastCursor): FingerprintLocalEntry[] | null {
  skipSpace(c);
  const text = c.text;
  if (text.charCodeAt(c.at) !== 0x5b) return null;
  c.at += 1;
  const witnesses: FingerprintLocalEntry[] = [];
  skipSpace(c);
  if (text.charCodeAt(c.at) === 0x5d) {
    c.at += 1;
    return witnesses;
  }
  for (;;) {
    skipSpace(c);
    // Zero-slice fast jump for single-property `{"Precalculated":"..."}` (95%+ of Cargo `local` items)
    if (text.startsWith('{"Precalculated":"', c.at)) {
      const valEnd = tryUnescapedQuoteEnd(c, c.at + 18);
      if (valEnd >= 0 && text.charCodeAt(valEnd + 1) === 0x7d) {
        c.at = valEnd + 2;
        skipSpace(c);
        const next = text.charCodeAt(c.at);
        c.at += 1;
        if (next === 0x5d) return witnesses;
        if (next !== 0x2c) return null;
        continue;
      }
    }
    if (text.charCodeAt(c.at) !== 0x7b) return null;
    c.at += 1;
    skipSpace(c);
    if (text.charCodeAt(c.at) === 0x7d) {
      c.at += 1;
    } else {
      let depInfo: string | undefined;
      let rerunOut: string | undefined;
      const seen: string[] = [];
      for (;;) {
        skipSpace(c);
        const k = readDecodedString(c);
        if (k === null || k === '__proto__' || seen.includes(k)) return null;
        seen.push(k);
        skipSpace(c);
        if (text.charCodeAt(c.at) !== 0x3a) return null;
        c.at += 1;
        if (k === 'CheckDepInfo') {
          const v = readSingleStringPropObject(c, 'dep_info');
          if (v === null) return null;
          depInfo = v;
        } else if (k === 'RerunIfChanged') {
          const v = readSingleStringPropObject(c, 'output');
          if (v === null) return null;
          rerunOut = v;
        } else if (k === 'RerunIfEnvChanged') {
          if (!validateRerunIfEnvChanged(c)) return null;
        } else if (!skipExactValue(c, 2)) {
          return null;
        }
        skipSpace(c);
        const innerNext = text.charCodeAt(c.at);
        c.at += 1;
        if (innerNext === 0x7d) break;
        if (innerNext !== 0x2c) return null;
      }
      if (depInfo !== undefined || rerunOut !== undefined) {
        witnesses.push({
          ...(depInfo !== undefined ? { CheckDepInfo: { dep_info: depInfo } } : {}),
          ...(rerunOut !== undefined ? { RerunIfChanged: { output: rerunOut } } : {}),
        });
      }
    }
    skipSpace(c);
    const next = text.charCodeAt(c.at);
    c.at += 1;
    if (next === 0x5d) return witnesses;
    if (next !== 0x2c) return null;
  }
}

/**
 * Single-pass zero-DOM / zero-`BigInt` Cargo fingerprint scanner.
 * Returns `null` on malformed inputs, duplicate keys, `__proto__`, or nested identity objects
 * so the caller falls back cleanly to `readCargoFingerprint` with identical error reporting.
 *
 * @param {string} pkg
 * @param {string} kind
 * @param {string} text
 */
/** @checkfree */
export function scanCargoFingerprintFast(
  pkg: string,
  kind: string,
  text: string,
): CheckFree<ParsedFingerprintRecord | null> {
  let trimEnd = text.length;
  while (trimEnd > 0) {
    const ch = text.charCodeAt(trimEnd - 1);
    if (ch !== 0x20 && ch !== 0x09 && ch !== 0x0a && ch !== 0x0d) break;
    trimEnd -= 1;
  }
  const cleanStrings = !CTRL_OR_SURROGATE_RE.test(trimEnd === text.length ? text : text.slice(0, trimEnd));
  const c: FastCursor = {
    text,
    cleanStrings,
    at: 0,
    nextBs: cleanStrings ? text.indexOf('\\', 0) : -1,
    lo32: 0,
    hi32: 0,
  };
  skipSpace(c);
  if (text.charCodeAt(c.at) !== 0x7b) return null;
  c.at += 1;
  skipSpace(c);
  if (text.charCodeAt(c.at) === 0x7d) return null; // missing required `deps`

  const seenTopKeys: string[] = [];
  const fields: CanonicalField[] = [];
  let deps: { readonly hash: string; readonly name: string }[] | null = null;
  let localWitnesses: FingerprintLocalEntry[] | undefined;

  for (;;) {
    skipSpace(c);
    const key = readDecodedString(c);
    if (key === null || key === '__proto__' || seenTopKeys.includes(key)) return null;
    seenTopKeys.push(key);
    skipSpace(c);
    if (text.charCodeAt(c.at) !== 0x3a) return null;
    c.at += 1;

    if (key === 'deps') {
      const parsedDeps = readDepsArray(c);
      if (parsedDeps === null) return null;
      deps = parsedDeps;
    } else if (key === 'local') {
      skipSpace(c);
      if (text.startsWith('undefined', c.at)) return null;
      const parsedLocal = readLocalArray(c);
      if (parsedLocal === null) return null;
      if (parsedLocal.length > 0) localWitnesses = parsedLocal;
    } else if (key === 'rustc') {
      if (!skipExactValue(c, 1)) return null;
    } else {
      const canonical = key === 'rustflags' ? readCanonicalRustflags(c) : readCanonicalValue(c, 1);
      if (canonical === null) return null;
      fields.push({ key, canonical });
    }

    skipSpace(c);
    const next = text.charCodeAt(c.at);
    c.at += 1;
    if (next === 0x7d) break;
    if (next !== 0x2c) return null;
  }

  if (deps === null) return null;
  skipSpace(c);
  if (c.at !== text.length) return null;

  fields.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
  const parts: string[] = [quoteJsonString(pkg), '\u0000', quoteJsonString(kind)];
  for (let i = 0; i < fields.length; i += 1) {
    const f = fields[i];
    if (f !== undefined) {
      parts.push('\u0000', quoteJsonString(f.key), '=', f.canonical);
    }
  }
  return {
    identity: parts.join(''),
    deps,
    ...(localWitnesses !== undefined ? { local: localWitnesses } : {}),
  };
}
