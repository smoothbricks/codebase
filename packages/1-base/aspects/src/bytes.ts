/**
 * Byte-class & ordering aspect tags and sound runtime boundary admission predicates.
 *
 * Every runtime predicate performs a complete, fail-closed verification of the
 * claimed property before narrowing the type — never an unchecked cast.
 */

import type { Aspect, WithAspect } from './brands.js';
import type { MinByteLength, NonEmpty, Pow2Length } from './memory.js';
import type { NonZero } from './numeric.js';

// ── Byte-Class Aspect Tags ───────────────────────────────────────────────────

/** Every byte is strictly `< 0x80` (7-bit ASCII). Implies `Utf8`. */
export type Ascii = 'Ascii';

/** Bytes form a valid UTF-8 sequence. */
export type Utf8 = 'Utf8';

/** Every byte is lowercase hexadecimal (`'0'..'9'` or `'a'..'f'`). Implies `Ascii`, `Utf8`, `NoAsciiUpper`, `NoC0Control`. */
export type HexLower = 'HexLower';

/** No byte lies in `0x41..0x5a` (`'A'..'Z'`). Byte-level check, not Unicode case folding. */
export type NoAsciiUpper = 'NoAsciiUpper';

/** No byte is a C0 control byte (`0x00..0x1f`) or DEL (`0x7f`). */
export type NoC0Control = 'NoC0Control';

/** No byte is `'%'` (`0x25`) or `'+'` (`0x2b`). Implied by `HexLower`. */
export type NoPercentOrPlus = 'NoPercentOrPlus';

/** No byte requires JSON string escaping (`'\\'` `0x5c`, `'"'` `0x22`, or C0 `< 0x20`). Implied by `HexLower`. */
export type NoJsonEscape = 'NoJsonEscape';

// ── Ordering & Summary Aspect Tags ───────────────────────────────────────────

/** Sort direction parameter for parameterized ordering aspects. */
export type SortOrder = 'asc' | 'desc';

/**
 * Parameterized ordering aspect: sequence is sorted by comparator/key `Key` in `Order`
 * (`'asc'` non-decreasing or `'desc'` non-increasing).
 */
export type Sorted<Order extends SortOrder = 'asc', Key extends string = 'self'> = `Sorted(${Order},${Key})`;

/**
 * Parameterized strict ordering aspect: strictly monotone by `Key` in `Order`.
 * Implies `Sorted<Order, Key>` and `UniqueKeys`.
 */
export type StrictlySorted<
  Order extends SortOrder = 'asc',
  Key extends string = 'self',
> = `StrictlySorted(${Order},${Key})`;

/** Sequence is sorted in non-decreasing (ascending) order: `xs[i - 1] <= xs[i]`. */
export type SortedAsc = Sorted<'asc'>;

/** Sequence is sorted in non-increasing (descending) order: `xs[i - 1] >= xs[i]`. */
export type SortedDesc = Sorted<'desc'>;

/** Sequence contains no duplicate keys. */
export type UniqueKeys = 'UniqueKeys';

/** Function or sequence is monotone with respect to its domain order. */
export type Monotone = 'Monotone';

/** Every element equals one constant value (residual width 0). */
export type ConstantValue = 'ConstantValue';

/** Block carries a verified quotient/range summary envelope. */
export type BlockQuotientSummary = 'BlockQuotientSummary';

// ── Sound Runtime Boundary Admission Predicates ──────────────────────────────

/**
 * Verifies that every byte in `bytes` is 7-bit ASCII (`< 0x80`).
 * An empty byte slice vacuously satisfies `Ascii` (and `Utf8`), without implying `NonEmpty`.
 *
 * @establish Ascii, Utf8
 */
export function isAsciiBytes<T extends Uint8Array>(bytes: T): bytes is WithAspect<T, Ascii | Utf8> {
  for (let i = 0; i < bytes.length; i++) {
    if ((bytes[i] & 0x80) !== 0) {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that every code unit in `value` is 7-bit ASCII (`< 0x80`).
 * An empty string vacuously satisfies `Ascii` (and `Utf8`), without implying `NonEmpty`.
 *
 * @establish Ascii, Utf8
 */
export function isAsciiString(value: string): value is Aspect<string, Ascii | Utf8> {
  for (let i = 0; i < value.length; i++) {
    if (value.charCodeAt(i) >= 0x80) {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that every byte in `bytes` is lowercase ASCII hexadecimal:
 * `0x30..0x39` (`'0'..'9'`) or `0x61..0x66` (`'a'..'f'`).
 * Implies `Ascii`, `Utf8`, `NoAsciiUpper`, `NoC0Control`, `NoPercentOrPlus`, and `NoJsonEscape`.
 *
 * @establish HexLower, Ascii, Utf8, NoAsciiUpper, NoC0Control, NoPercentOrPlus, NoJsonEscape
 */
export function isHexLowerBytes<T extends Uint8Array>(
  bytes: T,
): bytes is WithAspect<T, HexLower | Ascii | Utf8 | NoAsciiUpper | NoC0Control | NoPercentOrPlus | NoJsonEscape> {
  for (let i = 0; i < bytes.length; i++) {
    const b = bytes[i];
    const isDigit = b >= 0x30 && b <= 0x39;
    const isLowerHex = b >= 0x61 && b <= 0x66;
    if (!isDigit && !isLowerHex) {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that no byte in `bytes` is an ASCII uppercase letter (`0x41..0x5a`, `'A'..'Z'`).
 * Non-ASCII bytes (such as UTF-8 multi-byte sequences) are permitted because this
 * predicate classifies raw ASCII uppercase bytes only.
 *
 * @establish NoAsciiUpper
 */
export function isNoAsciiUpperBytes<T extends Uint8Array>(bytes: T): bytes is WithAspect<T, NoAsciiUpper> {
  for (let i = 0; i < bytes.length; i++) {
    const b = bytes[i];
    if (b >= 0x41 && b <= 0x5a) {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that no byte in `bytes` is a C0 control byte (`0x00..0x1f`) or DEL (`0x7f`).
 *
 * @establish NoC0Control
 */
export function isNoC0ControlBytes<T extends Uint8Array>(bytes: T): bytes is WithAspect<T, NoC0Control> {
  for (let i = 0; i < bytes.length; i++) {
    const b = bytes[i];
    if (b <= 0x1f || b === 0x7f) {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that no byte in `bytes` is `'%'` (`0x25`) or `'+'` (`0x2b`).
 *
 * @establish NoPercentOrPlus
 */
export function isNoPercentOrPlusBytes<T extends Uint8Array>(bytes: T): bytes is WithAspect<T, NoPercentOrPlus> {
  for (let i = 0; i < bytes.length; i++) {
    const b = bytes[i];
    if (b === 0x25 || b === 0x2b) {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that no byte in `bytes` requires RFC 8259 JSON string escaping
 * (`'"'` `0x22`, `'\\'` `0x5c`, or C0 control bytes `0x00..0x1f`).
 *
 * @establish NoJsonEscape
 */
export function isNoJsonEscapeBytes<T extends Uint8Array>(bytes: T): bytes is WithAspect<T, NoJsonEscape> {
  for (let i = 0; i < bytes.length; i++) {
    const b = bytes[i];
    if (b <= 0x1f || b === 0x22 || b === 0x5c) {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that `value` contains no characters requiring RFC 8259 JSON string escaping
 * (`'"'` `0x22`, `'\\'` `0x5c`, C0 control code units `0x00..0x1f`) and no lone UTF-16
 * surrogates (`0xd800..0xdfff` unpaired). Valid surrogate pairs are accepted.
 *
 * @establish NoJsonEscape, Utf8
 */
export function isNoJsonEscapeString(value: string): value is Aspect<string, NoJsonEscape | Utf8> {
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i);
    if (c <= 0x1f || c === 0x22 || c === 0x5c) {
      return false;
    }
    if (c >= 0xd800 && c <= 0xdbff) {
      if (i + 1 >= value.length) {
        return false;
      }
      const next = value.charCodeAt(i + 1);
      if (next < 0xdc00 || next > 0xdfff) {
        return false;
      }
      i++;
    } else if (c >= 0xdc00 && c <= 0xdfff) {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that `minBytes` is a non-negative safe integer and `view.byteLength >= minBytes`.
 * Always measures bytes (`byteLength`), never TypedArray element counts.
 *
 * @establish MinByteLength
 */
export function hasMinByteLength<T extends ArrayBufferView, N extends number>(
  view: T,
  minBytes: N,
): view is WithAspect<T, MinByteLength<N>> {
  if (!Number.isSafeInteger(minBytes) || minBytes < 0) {
    return false;
  }
  return view.byteLength >= minBytes;
}

/**
 * Verifies that `value.length` is a positive safe-integer power of two (`1, 2, 4, 8, ...`).
 * Rejects `0`, negative numbers, non-integers, `NaN`, and `Infinity`.
 * Implies `NonEmpty`.
 *
 * @establish Pow2Length, NonEmpty
 */
export function isPow2Length<T extends ArrayLike<unknown>>(value: T): value is WithAspect<T, Pow2Length | NonEmpty> {
  const len = value.length;
  if (!Number.isSafeInteger(len) || len <= 0) {
    return false;
  }
  if (len <= 0x8000_0000) {
    return (len & (len - 1)) === 0;
  }
  const big = BigInt(len);
  return (big & (big - 1n)) === 0n;
}

/**
 * Verifies that `value` is a non-zero signed 32-bit integer (`-2147483648..2147483647`, `!== 0`).
 * Rejects `0`, `-0`, `NaN`, `Infinity`, `-Infinity`, fractional numbers, and out-of-range integers.
 *
 * @establish NonZero
 */
export function isNonZeroI32(value: number): value is Aspect<number, NonZero> {
  return value !== 0 && (value | 0) === value;
}

/**
 * Verifies that `values` is sorted in non-decreasing unsigned 32-bit order (`values[i - 1] <= values[i]`).
 * Empty and singleton arrays are vacuously sorted; duplicate adjacent values are permitted.
 *
 * @establish SortedAsc
 */
export function isSortedAscU32<T extends Uint32Array>(values: T): values is WithAspect<T, SortedAsc> {
  for (let i = 1; i < values.length; i++) {
    if (values[i - 1] > values[i]) {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that `values` is strictly ascending in unsigned 32-bit order (`values[i - 1] < values[i]`).
 * Rejects both unsorted and duplicate values; establishes `StrictlySorted<'asc'>`, `SortedAsc`, and `UniqueKeys`.
 *
 * @establish StrictlySorted(asc,self), Sorted(asc,self), UniqueKeys
 */
export function isStrictlySortedAscU32<T extends Uint32Array>(
  values: T,
): values is WithAspect<T, StrictlySorted<'asc'> | SortedAsc | UniqueKeys> {
  for (let i = 1; i < values.length; i++) {
    if (values[i - 1] >= values[i]) {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that `values` is sorted in non-increasing unsigned 32-bit order (`values[i - 1] >= values[i]`).
 * Empty and singleton arrays are vacuously sorted; duplicate adjacent values are permitted.
 *
 * @establish Sorted(desc,self)
 */
export function isSortedDescU32<T extends Uint32Array>(values: T): values is WithAspect<T, SortedDesc> {
  for (let i = 1; i < values.length; i++) {
    if (values[i - 1] < values[i]) {
      return false;
    }
  }
  return true;
}
