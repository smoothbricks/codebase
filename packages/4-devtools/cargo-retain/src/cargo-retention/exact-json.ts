import type { Acyclic, CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
import { describeCause, type Result } from '../errors.js';

export type ExactJsonValue = null | boolean | bigint | string | ExactJsonValue[] | ExactJsonObject;

export interface ExactJsonObject {
  [key: string]: ExactJsonValue;
}

interface JsonReader extends Acyclic {
  readonly text: string;
  at: number;
}

export const MAX_JSON_DEPTH = 64;
const INTEGER = /^-?(?:0|[1-9]\d*)$/;
const NOT_IDENTITY: ReadonlySet<string> = new Set(['deps', 'local', 'rustc']);

const HEX_DIGITS = '0123456789abcdef';
const HEX_LUT: readonly string[] = Array.from(
  { length: 256 },
  (_, b) => (HEX_DIGITS[b >>> 4] ?? '0') + (HEX_DIGITS[b & 15] ?? '0'),
);

/**
 * ECMA-262 exact `JSON.stringify` fast path for strings: printable ASCII (`0x20..0x7e`) without `"` or `\`
 * wraps directly in quotes without runtime `JSON.stringify` dispatch; all other strings delegate to `JSON.stringify`.
 */
/** @checkfree */
export function quoteJsonString(s: string): CheckFree<string> {
  const len = s.length;
  for (let i = 0; i < len; i += 1) {
    const code = s.charCodeAt(i);
    if (code < 0x20 || code > 0x7e || code === 0x22 || code === 0x5c) {
      return JSON.stringify(s);
    }
  }
  return `"${s}"`;
}

/** Fast 16-char lowercase ASCII hex check matching `/^[0-9a-f]{16}$/` without RegExp dispatch. */
/** @checkfree @establish Ascii, HexLower, NonEmpty */
export function isHex16(s: string): NoThrow<CheckFree<Steady<boolean>>> {
  if (s.length !== 16) return false;
  for (let i: Int32 = 0; i < 16; i = (i + 1) | 0) {
    const c: Int32 = s.charCodeAt(i) | 0;
    const ok = (c >= 0x30 && c <= 0x39) || (c >= 0x61 && c <= 0x66);
    if (!ok) return false;
  }
  return true;
}

function jsonError(reader: JsonReader, what: string): Error {
  return new Error(`${what} at offset ${reader.at}`);
}

function skipJsonSpace(reader: JsonReader): void {
  const text = reader.text;
  const len = text.length;
  let at = reader.at;
  while (at < len) {
    const code = text.charCodeAt(at);
    if (code !== 0x20 && code !== 0x09 && code !== 0x0a && code !== 0x0d) break;
    at += 1;
  }
  reader.at = at;
}

/** The string at the cursor: unescaped printable strings slice directly; escapes/control bytes defer to `JSON.parse`. */
function readJsonString(reader: JsonReader): string {
  const start = reader.at;
  const text = reader.text;
  const len = text.length;
  let at = start + 1;
  let needsParse = false;
  while (at < len) {
    const code = text.charCodeAt(at);
    if (code === 0x22) {
      reader.at = at + 1;
      if (!needsParse) return text.slice(start + 1, at);
      const decoded: unknown = JSON.parse(text.slice(start, reader.at));
      if (typeof decoded !== 'string') throw jsonError(reader, 'a string was expected');
      return decoded;
    }
    if (code === 0x5c) {
      needsParse = true;
      at += 2;
    } else {
      if (code < 0x20) needsParse = true;
      at += 1;
    }
  }
  reader.at = at;
  throw jsonError(reader, 'a string is not closed');
}

function readJsonInteger(reader: JsonReader): bigint {
  const text = reader.text;
  const len = text.length;
  const start = reader.at;
  let at = start;
  const neg = text.charCodeAt(at) === 0x2d;
  if (neg) at += 1;
  const digitStart = at;
  let acc = 0;
  while (at < len) {
    const code = text.charCodeAt(at);
    if (code < 0x30 || code > 0x39) break;
    if (at - digitStart < 15) acc = acc * 10 + (code - 0x30);
    at += 1;
  }
  reader.at = at;
  const next = text.charCodeAt(at);
  if (next === 0x2e || next === 0x65 || next === 0x45) throw jsonError(reader, 'a non-integer number');
  const digitLen = at - digitStart;
  if (digitLen === 0 || (digitLen > 1 && text.charCodeAt(digitStart) === 0x30)) {
    const digits = text.slice(start, at);
    if (!INTEGER.test(digits)) throw jsonError(reader, `a malformed number ${digits}`);
  }
  if (digitLen <= 15) {
    return BigInt(neg ? -acc : acc);
  }
  return BigInt(text.slice(start, at));
}

function readJsonLiteral(reader: JsonReader, word: string, value: boolean | null): boolean | null {
  if (!reader.text.startsWith(word, reader.at)) throw jsonError(reader, 'an unexpected character');
  reader.at += word.length;
  return value;
}

function readJsonArray(reader: JsonReader, depth: number): ExactJsonValue[] {
  reader.at += 1;
  const items: ExactJsonValue[] = [];
  skipJsonSpace(reader);
  if (reader.text.charCodeAt(reader.at) === 0x5d) {
    reader.at += 1;
    return items;
  }
  for (;;) {
    items.push(readJsonValue(reader, depth + 1));
    skipJsonSpace(reader);
    const next = reader.text.charCodeAt(reader.at);
    reader.at += 1;
    if (next === 0x5d) return items;
    if (next !== 0x2c) throw jsonError(reader, 'a comma or a closing bracket was expected');
  }
}

/** A later duplicate of a name wins, as in `JSON.parse`; `__proto__` stays a normal own property without tuple churn. */
function readJsonObject(reader: JsonReader, depth: number): ExactJsonObject {
  reader.at += 1;
  const obj: ExactJsonObject = {};
  skipJsonSpace(reader);
  if (reader.text.charCodeAt(reader.at) === 0x7d) {
    reader.at += 1;
    return obj;
  }
  for (;;) {
    skipJsonSpace(reader);
    if (reader.text.charCodeAt(reader.at) !== 0x22) throw jsonError(reader, 'a property name was expected');
    const name = readJsonString(reader);
    skipJsonSpace(reader);
    if (reader.text.charCodeAt(reader.at) !== 0x3a) throw jsonError(reader, 'a colon was expected');
    reader.at += 1;
    const val = readJsonValue(reader, depth + 1);
    if (name === '__proto__') {
      Object.defineProperty(obj, name, {
        value: val,
        writable: true,
        enumerable: true,
        configurable: true,
      });
    } else {
      obj[name] = val;
    }
    skipJsonSpace(reader);
    const next = reader.text.charCodeAt(reader.at);
    reader.at += 1;
    if (next === 0x7d) return obj;
    if (next !== 0x2c) throw jsonError(reader, 'a comma or a closing brace was expected');
  }
}

function readJsonValue(reader: JsonReader, depth: number): ExactJsonValue {
  if (depth >= MAX_JSON_DEPTH) throw jsonError(reader, 'nesting is too deep');
  skipJsonSpace(reader);
  const code = reader.text.charCodeAt(reader.at);
  switch (code) {
    case 0x7b:
      return readJsonObject(reader, depth);
    case 0x5b:
      return readJsonArray(reader, depth);
    case 0x22:
      return readJsonString(reader);
    case 0x74:
      return readJsonLiteral(reader, 'true', true);
    case 0x66:
      return readJsonLiteral(reader, 'false', false);
    case 0x6e:
      return readJsonLiteral(reader, 'null', null);
    default:
      if (code === 0x2d || (code >= 0x30 && code <= 0x39)) return readJsonInteger(reader);
      throw jsonError(reader, 'an unexpected character');
  }
}

/**
 * The JSON document in `text` with every number a bigint; a non-integer number or any malformed text is an error.
 *
 * @param {string} text
 */
/** @checkfree */
export function parseExactJson(text: string): Result<unknown, string> {
  const reader: JsonReader = { text, at: 0 };
  try {
    const value = readJsonValue(reader, 0);
    skipJsonSpace(reader);
    if (reader.at !== text.length) throw jsonError(reader, 'unexpected text after the document');
    return { ok: true, value };
  } catch (error) {
    return { ok: false, error: describeCause(error) };
  }
}

/** Append tagged canonical text into `parts` without intermediate per-array/per-object `.map(...).join(...)` allocations. */
function appendCanonical(parts: string[], value: unknown): void {
  switch (typeof value) {
    case 'bigint':
      parts.push(`n${value}`);
      return;
    case 'string':
      parts.push(`s${quoteJsonString(value)}`);
      return;
    case 'boolean':
      parts.push(`b${value}`);
      return;
    case 'object': {
      if (value === null) {
        parts.push('z');
        return;
      }
      if (Array.isArray(value)) {
        parts.push('[');
        for (let i = 0; i < value.length; i += 1) {
          if (i > 0) parts.push(',');
          appendCanonical(parts, value[i]);
        }
        parts.push(']');
        return;
      }
      const keys = Object.keys(value).sort();
      parts.push('{');
      for (let i = 0; i < keys.length; i += 1) {
        const key = keys[i];
        if (key === undefined) continue;
        if (i > 0) parts.push(',');
        parts.push(`${quoteJsonString(key)}:`);
        appendCanonical(parts, Reflect.get(value, key));
      }
      parts.push('}');
      return;
    }
    default:
      throw new Error(`a JSON value cannot be ${typeof value}`);
  }
}

/** `rustflags` without the `--sysroot <path>` (or `--sysroot=<path>`) that names the toolchain it ran against. */
function withoutSysroot(flags: readonly unknown[]): readonly unknown[] {
  let hasSysroot = false;
  for (let i = 0; i < flags.length; i += 1) {
    const flag = flags[i];
    if (flag === '--sysroot' || (typeof flag === 'string' && flag.startsWith('--sysroot='))) {
      hasSysroot = true;
      break;
    }
  }
  if (!hasSysroot) return flags;
  const kept: unknown[] = [];
  for (let index = 0; index < flags.length; index += 1) {
    const flag = flags[index];
    if (flag === '--sysroot') index += 1;
    else if (typeof flag !== 'string' || !flag.startsWith('--sysroot=')) kept.push(flag);
  }
  return kept;
}

/**
 * Package, kind and every fingerprint field but its edges (`deps`), its source state (`local`) and its toolchain
 * (`rustc`, and the sysroot in `rustflags`).
 *
 * @param {string} pkg
 * @param {string} kind
 */
/** @checkfree */
export function computeFingerprintIdentity(pkg: string, kind: string, fingerprint: object): string {
  const rawKeys = Object.keys(fingerprint);
  const fields: string[] = [];
  for (let i = 0; i < rawKeys.length; i += 1) {
    const k = rawKeys[i];
    if (k !== undefined && !NOT_IDENTITY.has(k)) fields.push(k);
  }
  fields.sort();
  const parts: string[] = [quoteJsonString(pkg), '\u0000', quoteJsonString(kind)];
  for (let i = 0; i < fields.length; i += 1) {
    const field = fields[i];
    if (field === undefined) continue;
    const value: unknown = Reflect.get(fingerprint, field);
    const normalized = field === 'rustflags' && Array.isArray(value) ? withoutSysroot(value) : value;
    parts.push('\u0000', quoteJsonString(field), '=');
    appendCanonical(parts, normalized);
  }
  return parts.join('');
}

/** Encode two unsigned 32-bit limbs `(lo32, hi32)` of a 64-bit integer into Cargo's 16-char LE hex. */
/** @checkfree */
export function hashTextLimbs(lo: number, hi: number): string {
  return (
    (HEX_LUT[lo & 0xff] ?? '00') +
    (HEX_LUT[(lo >>> 8) & 0xff] ?? '00') +
    (HEX_LUT[(lo >>> 16) & 0xff] ?? '00') +
    (HEX_LUT[(lo >>> 24) & 0xff] ?? '00') +
    (HEX_LUT[hi & 0xff] ?? '00') +
    (HEX_LUT[(hi >>> 8) & 0xff] ?? '00') +
    (HEX_LUT[(hi >>> 16) & 0xff] ?? '00') +
    (HEX_LUT[(hi >>> 24) & 0xff] ?? '00')
  );
}

/** The hash file's spelling of a fingerprint hash: its little-endian bytes in hex (Cargo's `util::to_hex`). */
/** @checkfree */
export function hashText(hash: bigint): string {
  const lo = Number(hash & 0xffff_ffffn) >>> 0;
  const hi = Number((hash >> 32n) & 0xffff_ffffn) >>> 0;
  return hashTextLimbs(lo, hi);
}
