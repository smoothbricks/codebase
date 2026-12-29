/**
 * Representation, wire-encoding, canonicality, injectivity, and path-safety
 * aspects with sound, fail-closed, zero-allocation boundary admission predicates.
 *
 * Carrying `RawBytes` and `EncodedText<Format>` lets compilers and static
 * analyzers detect redundant format-conversion cycles
 * (`R1 -> EncodedText<F> -> R1` across hex, base64, base64url, base32, nix32,
 * JSON, EDN, UTF-8, or custom codecs) and internal representation detours
 * (`RawBytes -> EncodedText<F>` used solely as a Map/Set key or `===` operand)
 * without hardcoding codec function names.
 *
 * Carrying `CanonicalEncoding` proves that two serialized values of the same
 * schema are semantically equal iff their raw bytes/digests are equal, allowing
 * byte/digest comparison without re-parsing.
 *
 * Carrying `InjectiveEncoding` and `NoNulBytes` prevents delimiter/path key
 * aliasing in composite keys, C-string FFI, and content-addressed storage.
 */

import type { Aspect, WithAspect } from './brands.js';
import type { Ascii, HexLower, NoAsciiUpper, NoC0Control, NoJsonEscape, NoPercentOrPlus, Utf8 } from './bytes.js';
import { assertAspect } from './contracts.js';
import type { NonEmpty } from './memory.js';

// ── Representation & Format Aspect Tags ──────────────────────────────────────

/**
 * Value is in its canonical in-memory binary representation (no text decoding
 * required prior to hashing, byte comparison, or binary radix-tree keying).
 */
export type RawBytes = 'RawBytes';

/**
 * Parameterized representation tag marking a string whose role is a textual
 * transport encoding of binary or structured data (`'hex'`, `'base64'`,
 * `'base64url'`, `'base32'`, `'nix32'`, `'utf8'`, `'json'`, `'edn'`, `'toml'`,
 * `'uri'`, or a domain codec name).
 */
export type EncodedText<Format extends string = string> = string extends Format
  ? 'EncodedText'
  : 'EncodedText' | `EncodedText(${Format})`;

/** Standard lowercase or canonical hexadecimal text encoding. */
export type HexEncoded = EncodedText<'hex'>;

/** Standard RFC 4648 §4 padded Base64 text encoding. */
export type Base64Encoded = EncodedText<'base64'>;

/** RFC 4648 §5 unpadded URL-safe Base64 text encoding. */
export type Base64UrlEncoded = EncodedText<'base64url'>;

/** RFC 4648 §6 unpadded lowercase Base32 text encoding. */
export type Base32Encoded = EncodedText<'base32'>;

/** Nix base32 text encoding (`0123456789abcdfghijklmnpqrsvwxyz`). */
export type Nix32Encoded = EncodedText<'nix32'>;

/** UTF-8 textual encoding of a byte buffer. */
export type Utf8Encoded = EncodedText<'utf8'>;

/** JSON text serialization of a structured value. */
export type JsonEncoded = EncodedText<'json'>;

/** EDN text serialization of a structured value. */
export type EdnEncoded = EncodedText<'edn'>;

/** URI-formatted reference string (e.g. `store://b3:...`, `https://...`). */
export type UriEncoded = EncodedText<'uri'>;

// ── Canonicality, Injectivity & Safety Aspect Tags ───────────────────────────

/**
 * Serialization is canonical: every logical value in the schema has a unique
 * byte/text representation (e.g. RFC 8785 JCS JSON, canonical binary encodings, lowercase hex,
 * canonical RFC 4648 base64 with zeroed trailing pad bits).
 * Enables raw byte or cryptographic digest equality without re-parsing.
 */
export type CanonicalEncoding = 'CanonicalEncoding';

/**
 * Framing/encoding is injective (collision-free and delimiter-safe): distinct
 * logical inputs never encode to identical bytes/strings (e.g. length-prefixed
 * frames, NUL-delimited `NoNulBytes` tuples, escaped segments).
 */
export type InjectiveEncoding = 'InjectiveEncoding';

/**
 * Value or computation is deterministic: independent of wall-clock time,
 * hash-table iteration order, host paths, or non-seeded randomness.
 */
export type Deterministic = 'Deterministic';

/**
 * Sequence contains no NUL (`0x00`) bytes or UTF-16 `U+0000` code units.
 * Safe for C-string FFI, POSIX path syscalls, and NUL-separated composite keys.
 */
export type NoNulBytes = 'NoNulBytes';

/**
 * Non-empty normalized POSIX relative path: no leading `/`, no trailing `/`,
 * no `\\`, no `//`, no `.` or `..` segments, no C0 controls, and no NUL bytes.
 * Immune to path traversal and redundant-slash key aliasing.
 */
export type NormalizedRelPath = 'NormalizedRelPath';

// ── Canonical Branded Value Types ────────────────────────────────────────────

/** Even-length canonical lowercase hexadecimal text. */
export type HexLowerString = Aspect<
  string,
  | HexEncoded
  | HexLower
  | CanonicalEncoding
  | InjectiveEncoding
  | Ascii
  | Utf8
  | NoAsciiUpper
  | NoC0Control
  | NoNulBytes
  | NoPercentOrPlus
  | NoJsonEscape
>;

/** Strict canonical RFC 4648 §4 padded Base64 text (zeroed trailing pad bits). */
export type Base64String = Aspect<
  string,
  Base64Encoded | CanonicalEncoding | InjectiveEncoding | Ascii | Utf8 | NoC0Control | NoNulBytes | NoJsonEscape
>;

/** Strict canonical RFC 4648 §5 unpadded URL-safe Base64 text (zeroed trailing pad bits). */
export type Base64UrlString = Aspect<
  string,
  | Base64UrlEncoded
  | CanonicalEncoding
  | InjectiveEncoding
  | Ascii
  | Utf8
  | NoC0Control
  | NoNulBytes
  | NoPercentOrPlus
  | NoJsonEscape
>;

/** Strict canonical RFC 4648 §6 unpadded lowercase Base32 text (zeroed trailing pad bits). */
export type Base32LowerString = Aspect<
  string,
  | Base32Encoded
  | CanonicalEncoding
  | InjectiveEncoding
  | Ascii
  | Utf8
  | NoAsciiUpper
  | NoC0Control
  | NoNulBytes
  | NoPercentOrPlus
  | NoJsonEscape
>;

/** Strict Nix base32 text (`0123456789abcdfghijklmnpqrsvwxyz`, excluding `e`, `o`, `t`, `u`). */
export type Nix32String = Aspect<
  string,
  | Nix32Encoded
  | CanonicalEncoding
  | InjectiveEncoding
  | Ascii
  | Utf8
  | NoAsciiUpper
  | NoC0Control
  | NoNulBytes
  | NoPercentOrPlus
  | NoJsonEscape
>;

/** Canonical raw binary payload (`Uint8Array` carrying `RawBytes` and `CanonicalEncoding`). */
export type CanonicalBytes = Aspect<Uint8Array, RawBytes | CanonicalEncoding>;

/** Canonical JSON text serialization (`JsonEncoded` + `CanonicalEncoding` + `Utf8`). */
export type CanonicalJsonString = Aspect<string, JsonEncoded | CanonicalEncoding | Utf8>;

/** Non-empty normalized POSIX relative path carrying traversal-free and NUL-free proofs. */
export type NormalizedRelPathString = Aspect<string, NormalizedRelPath | NonEmpty | NoNulBytes | NoC0Control>;

// ── Sound Fail-Closed Boundary Admission Predicates ──────────────────────────

function decodeBase64Sextet(c: number): number {
  if (c >= 0x41 && c <= 0x5a) return c - 0x41; // A-Z -> 0..25
  if (c >= 0x61 && c <= 0x7a) return c - 0x61 + 26; // a-z -> 26..51
  if (c >= 0x30 && c <= 0x39) return c - 0x30 + 52; // 0-9 -> 52..61
  if (c === 0x2b) return 62; // '+'
  if (c === 0x2f) return 63; // '/'
  return -1;
}

function decodeBase64UrlSextet(c: number): number {
  if (c >= 0x41 && c <= 0x5a) return c - 0x41; // A-Z -> 0..25
  if (c >= 0x61 && c <= 0x7a) return c - 0x61 + 26; // a-z -> 26..51
  if (c >= 0x30 && c <= 0x39) return c - 0x30 + 52; // 0-9 -> 52..61
  if (c === 0x2d) return 62; // '-'
  if (c === 0x5f) return 63; // '_'
  return -1;
}

function decodeBase32LowerQuintet(c: number): number {
  if (c >= 0x61 && c <= 0x7a) return c - 0x61; // a-z -> 0..25
  if (c >= 0x32 && c <= 0x37) return c - 0x32 + 26; // 2-7 -> 26..31
  return -1;
}

function isHexLowerChar(c: number): boolean {
  return (c >= 0x30 && c <= 0x39) || (c >= 0x61 && c <= 0x66);
}

function isBase64Char(c: number): boolean {
  return (
    (c >= 0x41 && c <= 0x5a) || // A-Z
    (c >= 0x61 && c <= 0x7a) || // a-z
    (c >= 0x30 && c <= 0x39) || // 0-9
    c === 0x2b || // '+'
    c === 0x2f // '/'
  );
}

function isBase64UrlChar(c: number): boolean {
  return (
    (c >= 0x41 && c <= 0x5a) || // A-Z
    (c >= 0x61 && c <= 0x7a) || // a-z
    (c >= 0x30 && c <= 0x39) || // 0-9
    c === 0x2d || // '-'
    c === 0x5f // '_'
  );
}

function isBase32LowerChar(c: number): boolean {
  return (c >= 0x61 && c <= 0x7a) || (c >= 0x32 && c <= 0x37);
}

function isNix32Char(c: number): boolean {
  return (c >= 0x30 && c <= 0x39) || (c >= 0x61 && c <= 0x7a && c !== 0x65 && c !== 0x6f && c !== 0x74 && c !== 0x75);
}

/**
 * Verifies that `value` is even-length canonical lowercase hexadecimal text
 * (`'0'..'9'` or `'a'..'f'`). Empty string is valid (encodes 0 bytes).
 *
 * @establish EncodedText(hex), HexLower, CanonicalEncoding, InjectiveEncoding, Ascii, Utf8, NoAsciiUpper, NoC0Control, NoNulBytes, NoPercentOrPlus, NoJsonEscape
 */
export function isHexLowerString(value: string): value is HexLowerString {
  const len = value.length;
  if ((len & 1) !== 0) return false;
  for (let i = 0; i < len; i += 1) {
    if (!isHexLowerChar(value.charCodeAt(i))) return false;
  }
  return true;
}

/**
 * Verifies that `value` is strict canonical RFC 4648 §4 padded Base64 text:
 * - length is a multiple of 4
 * - `=` padding appears only at the last 1 or 2 positions
 * - unused trailing pad bits in the final data sextet are zero (RFC 4648 §3.5)
 *
 * @establish EncodedText(base64), CanonicalEncoding, InjectiveEncoding, Ascii, Utf8, NoC0Control, NoNulBytes, NoJsonEscape
 */
export function isBase64String(value: string): value is Base64String {
  const len = value.length;
  if ((len & 3) !== 0) return false;
  if (len === 0) return true;

  let pad = 0;
  if (value.charCodeAt(len - 1) === 0x3d) {
    pad = 1;
    if (value.charCodeAt(len - 2) === 0x3d) {
      pad = 2;
    }
  }
  let checkEnd = len;
  if (pad > 0) {
    const lastDataIdx = len - pad - 1;
    const lastVal = decodeBase64Sextet(value.charCodeAt(lastDataIdx));
    if (lastVal < 0) return false;
    if (pad === 1 && (lastVal & 0x03) !== 0) return false;
    if (pad === 2 && (lastVal & 0x0f) !== 0) return false;
    checkEnd = lastDataIdx;
  }
  for (let i = 0; i < checkEnd; i += 1) {
    if (!isBase64Char(value.charCodeAt(i))) return false;
  }
  return true;
}

/**
 * Verifies that `value` is strict canonical RFC 4648 §5 unpadded Base64url text:
 * - alphabet `[A-Za-z0-9-_]`, no `=` padding
 * - `len % 4 !== 1`
 * - unused trailing pad bits in the final sextet are zero
 *
 * @establish EncodedText(base64url), CanonicalEncoding, InjectiveEncoding, Ascii, Utf8, NoC0Control, NoNulBytes, NoPercentOrPlus, NoJsonEscape
 */
export function isBase64UrlString(value: string): value is Base64UrlString {
  const len = value.length;
  const rem = len & 3;
  if (rem === 1) return false;
  if (len === 0) return true;
  let checkEnd = len;
  if (rem !== 0) {
    const lastVal = decodeBase64UrlSextet(value.charCodeAt(len - 1));
    if (lastVal < 0) return false;
    if (rem === 2 && (lastVal & 0x0f) !== 0) return false;
    if (rem === 3 && (lastVal & 0x03) !== 0) return false;
    checkEnd = len - 1;
  }
  for (let i = 0; i < checkEnd; i += 1) {
    if (!isBase64UrlChar(value.charCodeAt(i))) return false;
  }
  return true;
}

/**
 * Verifies that `value` is strict canonical RFC 4648 §6 unpadded lowercase Base32 text:
 * - alphabet `[a-z2-7]`, no `=` padding
 * - valid block remainder (`len % 8` in `{0, 2, 4, 5, 7}`)
 * - unused trailing pad bits in the final quintet are zero
 *
 * @establish EncodedText(base32), CanonicalEncoding, InjectiveEncoding, Ascii, Utf8, NoAsciiUpper, NoC0Control, NoNulBytes, NoPercentOrPlus, NoJsonEscape
 */
export function isBase32LowerString(value: string): value is Base32LowerString {
  const len = value.length;
  const rem = len & 7;
  if (rem === 1 || rem === 3 || rem === 6) return false;
  if (len === 0) return true;
  let checkEnd = len;
  if (rem !== 0) {
    const lastVal = decodeBase32LowerQuintet(value.charCodeAt(len - 1));
    if (lastVal < 0) return false;
    // Unused low bits: rem=2 -> 2 bits (0x03), rem=4 -> 4 bits (0x0f), rem=5 -> 1 bit (0x01), rem=7 -> 3 bits (0x07)
    const mask = rem === 2 ? 0x03 : rem === 4 ? 0x0f : rem === 5 ? 0x01 : 0x07;
    if ((lastVal & mask) !== 0) return false;
    checkEnd = len - 1;
  }
  for (let i = 0; i < checkEnd; i += 1) {
    if (!isBase32LowerChar(value.charCodeAt(i))) return false;
  }
  return true;
}

/**
 * Verifies that `value` uses strictly the Nix base32 alphabet
 * (`0123456789abcdfghijklmnpqrsvwxyz` — lowercase alphanumeric excluding `e`, `o`, `t`, `u`).
 *
 * @establish EncodedText(nix32), CanonicalEncoding, InjectiveEncoding, Ascii, Utf8, NoAsciiUpper, NoC0Control, NoNulBytes, NoPercentOrPlus, NoJsonEscape
 */
export function isNix32String(value: string): value is Nix32String {
  const len = value.length;
  for (let i = 0; i < len; i += 1) {
    if (!isNix32Char(value.charCodeAt(i))) return false;
  }
  return true;
}

/**
 * Verifies that `bytes` contains no `0x00` (NUL) byte.
 *
 * @establish NoNulBytes
 */
export function isNoNulBytes<T extends Uint8Array>(bytes: T): bytes is WithAspect<T, NoNulBytes> {
  return bytes.indexOf(0) === -1;
}

/**
 * Verifies that `value` contains no `U+0000` (NUL) code unit.
 *
 * @establish NoNulBytes
 */
export function isNoNulString(value: string): value is Aspect<string, NoNulBytes> {
  return value.indexOf('\0') === -1;
}

/**
 * Verifies that `value` is a non-empty normalized POSIX relative path:
 * - no leading `/` or trailing `/`
 * - no backslash (`\\`) or repeated slash (`//`)
 * - no `.` or `..` path segments
 * - no NUL (`0x00`) or C0/DEL control code units (`< 0x20` or `0x7f`)
 *
 * @establish NormalizedRelPath, NonEmpty, NoNulBytes, NoC0Control
 */
export function isNormalizedRelPath(value: string): value is NormalizedRelPathString {
  const len = value.length;
  if (len === 0) return false;
  if (value.charCodeAt(0) === 0x2f || value.charCodeAt(len - 1) === 0x2f) return false;

  let segStart = 0;
  for (let i = 0; i <= len; i += 1) {
    const isEnd = i === len;
    const c = isEnd ? 0x2f : value.charCodeAt(i);
    if (!isEnd) {
      if (c < 0x20 || c === 0x7f || c === 0x5c) return false;
    }
    if (c === 0x2f) {
      const segLen = i - segStart;
      if (segLen === 0) return false; // catches "//"
      if (segLen === 1 && value.charCodeAt(segStart) === 0x2e) return false; // "."
      if (segLen === 2 && value.charCodeAt(segStart) === 0x2e && value.charCodeAt(segStart + 1) === 0x2e) {
        return false; // ".."
      }
      segStart = i + 1;
    }
  }
  return true;
}

// ── Checked Admission Helpers ────────────────────────────────────────────────

/** Checked admission helper returning `HexLowerString` or throwing `RangeError`. */
export function asHexLowerString(value: string, message = 'Expected canonical lowercase hex string'): HexLowerString {
  return assertAspect(value, isHexLowerString, message);
}

/** Checked admission helper returning `Base64String` or throwing `RangeError`. */
export function asBase64String(value: string, message = 'Expected canonical padded Base64 string'): Base64String {
  return assertAspect(value, isBase64String, message);
}

/** Checked admission helper returning `Base64UrlString` or throwing `RangeError`. */
export function asBase64UrlString(
  value: string,
  message = 'Expected canonical unpadded Base64url string',
): Base64UrlString {
  return assertAspect(value, isBase64UrlString, message);
}

/** Checked admission helper returning `Base32LowerString` or throwing `RangeError`. */
export function asBase32LowerString(
  value: string,
  message = 'Expected canonical unpadded lowercase Base32 string',
): Base32LowerString {
  return assertAspect(value, isBase32LowerString, message);
}

/** Checked admission helper returning `Nix32String` or throwing `RangeError`. */
export function asNix32String(value: string, message = 'Expected canonical Nix32 string'): Nix32String {
  return assertAspect(value, isNix32String, message);
}

const HEX_DIGITS_LOWER = '0123456789abcdef';
const HEX_BYTE_LOWER: readonly string[] = Array.from(
  { length: 256 },
  (_, byte) => `${HEX_DIGITS_LOWER[byte >>> 4]}${HEX_DIGITS_LOWER[byte & 0xf]}`,
);

/**
 * Zero-padStart canonical lowercase hexadecimal encoder using a 256-entry 2-char lookup table,
 * with unrolled O(1) 16-byte (W3C 128-bit TraceId / UUID) and 32-byte (256-bit digest) fast paths
 * and 4-byte unrolled loop for general buffers. Directly establishes `HexLowerString`.
 *
 * @establish EncodedText(hex), HexLower, CanonicalEncoding, InjectiveEncoding, Ascii, Utf8, NoAsciiUpper, NoC0Control, NoNulBytes, NoPercentOrPlus, NoJsonEscape
 */
export function encodeHexLower(bytes: Uint8Array): HexLowerString;
export function encodeHexLower(bytes: Uint8Array): string {
  const len = bytes.byteLength;
  if (len === 0) return '';
  if (len === 16) {
    return (
      (HEX_BYTE_LOWER[bytes[0] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[1] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[2] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[3] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[4] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[5] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[6] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[7] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[8] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[9] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[10] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[11] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[12] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[13] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[14] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[15] ?? 0] ?? '')
    );
  }
  if (len === 32) {
    return (
      (HEX_BYTE_LOWER[bytes[0] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[1] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[2] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[3] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[4] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[5] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[6] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[7] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[8] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[9] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[10] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[11] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[12] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[13] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[14] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[15] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[16] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[17] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[18] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[19] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[20] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[21] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[22] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[23] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[24] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[25] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[26] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[27] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[28] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[29] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[30] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[31] ?? 0] ?? '')
    );
  }
  let out = '';
  let i = 0;
  const end4 = len - 3;
  while (i < end4) {
    out +=
      (HEX_BYTE_LOWER[bytes[i] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[i + 1] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[i + 2] ?? 0] ?? '') +
      (HEX_BYTE_LOWER[bytes[i + 3] ?? 0] ?? '');
    i += 4;
  }
  while (i < len) {
    out += HEX_BYTE_LOWER[bytes[i] ?? 0] ?? '';
    i += 1;
  }
  return out;
}

/** Checked admission helper returning `NormalizedRelPathString` or throwing `RangeError`. */
export function asNormalizedRelPath(
  value: string,
  message = 'Expected normalized POSIX relative path',
): NormalizedRelPathString {
  return assertAspect(value, isNormalizedRelPath, message);
}
