/**
 * Byte-class & ordering aspect tags and sound runtime boundary admission predicates.
 *
 * Every runtime predicate performs a complete, fail-closed verification of the
 * claimed property before narrowing the type — never an unchecked cast.
 */

import type { Aspect, WithAspect } from './brands.js';
import type { ExactByteLength, MinByteLength, NonEmpty, Pow2Length } from './memory.js';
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

/** Non-empty ASCII decimal digits (`'0'..'9'`, `0x30..0x39`). Implies `NonEmpty`, `Ascii`, `Utf8`, `NoAsciiUpper`, `NoC0Control`, `NoPercentOrPlus`, `NoPercent`, `NoJsonEscape`. */
export type AsciiDigits = 'AsciiDigits';

/** No byte is a backslash (`'\\'`, `0x5c`). Useful for POSIX path fast paths that elide separator rewriting. */
export type NoBackslash = 'NoBackslash';

/** No byte is a POSIX glob metacharacter (`'*'`, `'?'`, `'{'`, `'['`, `']'`). */
export type NoGlobMeta = 'NoGlobMeta';

/** No byte is `'%'` (`0x25`). Implied by `NoPercentOrPlus`, `HexLower`, and `AsciiDigits`. */
export type NoPercent = 'NoPercent';

/** No byte is `'?'` (`0x3f`) or `'#'` (`0x23`). Useful for URL pathname fast paths that elide query/fragment splitting. */
export type NoQueryOrFragment = 'NoQueryOrFragment';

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

/** Coarsest-homomorphism (orAll, andAll) 32-bit bit-summary quotient envelope. */
export type BitSummary<
  OrAll extends number = number,
  AndAll extends number = number,
> = `BitSummary(${OrAll},${AndAll})`;

/** Sequence forms a contiguous dense integer interval: `xs[i] === xs[0] + i`. */
export type DenseInterval = 'DenseInterval';

/** Sequence forms a constant-stride arithmetic progression: `xs[i] === base + i * step`. */
export type Stride<Base extends number = number, Step extends number = number> = `Stride(${Base},${Step})`;

// ── Sound Runtime Boundary Admission Predicates ──────────────────────────────

const nativeIsWellFormed: ((value: string) => boolean) | undefined = (() => {
  const desc = Object.getOwnPropertyDescriptor(String.prototype, 'isWellFormed');
  if (desc === undefined || typeof desc.value !== 'function') {
    return undefined;
  }
  const fn: (this: string) => boolean = desc.value;
  return (value: string): boolean => fn.call(value);
})();

/**
 * Verifies that every byte in `bytes` is 7-bit ASCII (`< 0x80`).
 * An empty byte slice vacuously satisfies `Ascii` (and `Utf8`), without implying `NonEmpty`.
 *
 * @establish Ascii, Utf8
 */
export function isAsciiBytes<T extends Uint8Array>(bytes: T): bytes is WithAspect<T, Ascii | Utf8> {
  const len = bytes.length;
  let i = 0;
  const n4 = len - 3;
  while (i < n4) {
    if (((bytes[i] | bytes[i + 1] | bytes[i + 2] | bytes[i + 3]) & 0x80) !== 0) {
      return false;
    }
    i += 4;
  }
  while (i < len) {
    if ((bytes[i] & 0x80) !== 0) {
      return false;
    }
    i += 1;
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
  const len = value.length;
  let i = 0;
  const n4 = len - 3;
  while (i < n4) {
    if ((value.charCodeAt(i) | value.charCodeAt(i + 1) | value.charCodeAt(i + 2) | value.charCodeAt(i + 3)) > 0x7f) {
      return false;
    }
    i += 4;
  }
  while (i < len) {
    if (value.charCodeAt(i) > 0x7f) {
      return false;
    }
    i += 1;
  }
  return true;
}

/**
 * Verifies that `bytes` is a strictly valid RFC 3629 UTF-8 byte sequence.
 * Rejects overlong encodings, UTF-16 surrogate code points (`U+D800..U+DFFF`),
 * code points above `U+10FFFF`, invalid continuation bytes, and truncated
 * multi-byte sequences. An empty byte slice vacuously satisfies `Utf8`.
 *
 * @establish Utf8
 */
export function isUtf8Bytes<T extends Uint8Array>(bytes: T): bytes is WithAspect<T, Utf8> {
  const len = bytes.length;
  let i = 0;
  while (i < len) {
    while (i + 4 <= len && ((bytes[i] | bytes[i + 1] | bytes[i + 2] | bytes[i + 3]) & 0x80) === 0) {
      i += 4;
    }
    if (i >= len) {
      break;
    }
    const b0 = bytes[i];
    if (b0 < 0x80) {
      i += 1;
    } else if (b0 >= 0xc2 && b0 <= 0xdf) {
      if (i + 1 >= len || (bytes[i + 1] & 0xc0) !== 0x80) {
        return false;
      }
      i += 2;
    } else if (b0 >= 0xe0 && b0 <= 0xef) {
      if (i + 2 >= len) {
        return false;
      }
      const b1 = bytes[i + 1];
      const b2 = bytes[i + 2];
      if ((b2 & 0xc0) !== 0x80) {
        return false;
      }
      if (b0 === 0xe0) {
        if (b1 < 0xa0 || b1 > 0xbf) {
          return false;
        }
      } else if (b0 === 0xed) {
        if (b1 < 0x80 || b1 > 0x9f) {
          return false;
        }
      } else if ((b1 & 0xc0) !== 0x80) {
        return false;
      }
      i += 3;
    } else if (b0 >= 0xf0 && b0 <= 0xf4) {
      if (i + 3 >= len) {
        return false;
      }
      const b1 = bytes[i + 1];
      const b2 = bytes[i + 2];
      const b3 = bytes[i + 3];
      if ((b2 & 0xc0) !== 0x80 || (b3 & 0xc0) !== 0x80) {
        return false;
      }
      if (b0 === 0xf0) {
        if (b1 < 0x90 || b1 > 0xbf) {
          return false;
        }
      } else if (b0 === 0xf4) {
        if (b1 < 0x80 || b1 > 0x8f) {
          return false;
        }
      } else if ((b1 & 0xc0) !== 0x80) {
        return false;
      }
      i += 4;
    } else {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that `value` is well-formed UTF-16 (encodable losslessly as UTF-8):
 * rejects lone high surrogates (`0xD800..0xDBFF` not followed by `0xDC00..0xDFFF`)
 * and lone low surrogates (`0xDC00..0xDFFF`). An empty string vacuously satisfies `Utf8`.
 *
 * @establish Utf8
 */
export function isValidUtf16String(value: string): value is Aspect<string, Utf8> {
  if (nativeIsWellFormed !== undefined) {
    return nativeIsWellFormed(value);
  }
  const len = value.length;
  for (let i = 0; i < len; i++) {
    const c = value.charCodeAt(i);
    if (c >= 0xd800 && c <= 0xdbff) {
      if (i + 1 >= len) {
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
 * Verifies that no code unit in `value` is an ASCII uppercase letter (`0x41..0x5a`, `'A'..'Z'`).
 * Non-ASCII code units are permitted because this predicate classifies ASCII uppercase code units only.
 *
 * @establish NoAsciiUpper
 */
export function isNoAsciiUpperString(value: string): value is Aspect<string, NoAsciiUpper> {
  const len = value.length;
  for (let i = 0; i < len; i += 1) {
    const c = value.charCodeAt(i);
    if (c >= 0x41 && c <= 0x5a) {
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
 * Verifies that no code unit in `value` is a C0 control code unit (`< 0x20`) or DEL (`0x7f`).
 *
 * @establish NoC0Control
 */
export function isNoC0ControlString(value: string): value is Aspect<string, NoC0Control> {
  const len = value.length;
  for (let i = 0; i < len; i += 1) {
    const c = value.charCodeAt(i);
    if (c <= 0x1f || c === 0x7f) {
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
  return bytes.indexOf(0x25) === -1 && bytes.indexOf(0x2b) === -1;
}

/**
 * Verifies that no code unit in `value` is `'%'` (`0x25`) or `'+'` (`0x2b`).
 *
 * @establish NoPercentOrPlus
 */
export function isNoPercentOrPlusString(value: string): value is Aspect<string, NoPercentOrPlus> {
  return value.indexOf('%') === -1 && value.indexOf('+') === -1;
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
  const len = value.length;
  for (let i = 0; i < len; i += 1) {
    const c = value.charCodeAt(i);
    if (c <= 0x1f || c === 0x22 || c === 0x5c) {
      return false;
    }
    if (c >= 0xd800 && c <= 0xdfff) {
      if (c > 0xdbff || i + 1 >= len) {
        return false;
      }
      const next = value.charCodeAt(i + 1);
      if (next < 0xdc00 || next > 0xdfff) {
        return false;
      }
      i += 1;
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
/**
 * Verifies that `value` is non-empty ASCII decimal digits (`'0'..'9'`, `0x30..0x39`).
 *
 * @establish AsciiDigits, NonEmpty, Ascii, Utf8, NoAsciiUpper, NoC0Control, NoPercentOrPlus, NoPercent, NoJsonEscape
 */
export function isAsciiDigitsString(
  value: string,
): value is Aspect<
  string,
  AsciiDigits | NonEmpty | Ascii | Utf8 | NoAsciiUpper | NoC0Control | NoPercentOrPlus | NoPercent | NoJsonEscape
> {
  const len = value.length;
  if (len === 0) {
    return false;
  }
  for (let i = 0; i < len; i += 1) {
    const c = value.charCodeAt(i);
    if (c < 0x30 || c > 0x39) {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that `bytes` is non-empty ASCII decimal digits (`0x30..0x39`).
 *
 * @establish AsciiDigits, NonEmpty, Ascii, Utf8, NoAsciiUpper, NoC0Control, NoPercentOrPlus, NoPercent, NoJsonEscape
 */
export function isAsciiDigitsBytes<T extends Uint8Array>(
  bytes: T,
): bytes is WithAspect<
  T,
  AsciiDigits | NonEmpty | Ascii | Utf8 | NoAsciiUpper | NoC0Control | NoPercentOrPlus | NoPercent | NoJsonEscape
> {
  const len = bytes.length;
  if (len === 0) {
    return false;
  }
  for (let i = 0; i < len; i += 1) {
    const b = bytes[i];
    if (b < 0x30 || b > 0x39) {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that no code unit in `value` is a backslash (`'\\'`, `0x5c`).
 *
 * @establish NoBackslash
 */
export function isNoBackslashString(value: string): value is Aspect<string, NoBackslash> {
  return value.indexOf('\\') === -1;
}

/**
 * Verifies that no byte in `bytes` is a backslash (`'\\'`, `0x5c`).
 *
 * @establish NoBackslash
 */
export function isNoBackslashBytes<T extends Uint8Array>(bytes: T): bytes is WithAspect<T, NoBackslash> {
  return bytes.indexOf(0x5c) === -1;
}

/**
 * Verifies that no code unit in `value` is a POSIX glob metacharacter (`'*'`, `'?'`, `'{'`, `'['`, `']'`).
 *
 * @establish NoGlobMeta
 */
export function isNoGlobMetaString(value: string): value is Aspect<string, NoGlobMeta> {
  const len = value.length;
  for (let i = 0; i < len; i += 1) {
    const c = value.charCodeAt(i);
    if (c === 0x2a || c === 0x3f || c === 0x7b || c === 0x5b || c === 0x5d) {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that no byte in `bytes` is a POSIX glob metacharacter (`'*'`, `'?'`, `'{'`, `'['`, `']'`).
 *
 * @establish NoGlobMeta
 */
export function isNoGlobMetaBytes<T extends Uint8Array>(bytes: T): bytes is WithAspect<T, NoGlobMeta> {
  const len = bytes.length;
  for (let i = 0; i < len; i += 1) {
    const b = bytes[i];
    if (b === 0x2a || b === 0x3f || b === 0x7b || b === 0x5b || b === 0x5d) {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that no code unit in `value` is `'%'` (`0x25`).
 *
 * @establish NoPercent
 */
export function isNoPercentString(value: string): value is Aspect<string, NoPercent> {
  return value.indexOf('%') === -1;
}

/**
 * Verifies that no byte in `bytes` is `'%'` (`0x25`).
 *
 * @establish NoPercent
 */
export function isNoPercentBytes<T extends Uint8Array>(bytes: T): bytes is WithAspect<T, NoPercent> {
  return bytes.indexOf(0x25) === -1;
}

/**
 * Verifies that no code unit in `value` is `'?'` (`0x3f`) or `'#'` (`0x23`).
 *
 * @establish NoQueryOrFragment
 */
export function isNoQueryOrFragmentString(value: string): value is Aspect<string, NoQueryOrFragment> {
  return value.indexOf('?') === -1 && value.indexOf('#') === -1;
}

/**
 * Verifies that no byte in `bytes` is `'?'` (`0x3f`) or `'#'` (`0x23`).
 *
 * @establish NoQueryOrFragment
 */
export function isNoQueryOrFragmentBytes<T extends Uint8Array>(bytes: T): bytes is WithAspect<T, NoQueryOrFragment> {
  return bytes.indexOf(0x3f) === -1 && bytes.indexOf(0x23) === -1;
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
 * Verifies that `expectedBytes` is a non-negative safe integer and `view.byteLength === expectedBytes`.
 * Always measures bytes (`byteLength`), never TypedArray element counts.
 *
 * @establish ExactByteLength
 */
export function hasExactByteLength<T extends ArrayBufferView, N extends number>(
  view: T,
  expectedBytes: N,
): view is WithAspect<T, ExactByteLength<N>> {
  if (!Number.isSafeInteger(expectedBytes) || expectedBytes < 0) {
    return false;
  }
  return view.byteLength === expectedBytes;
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
 * Verifies that `value` has at least one element (`value.length > 0`).
 *
 * @establish NonEmpty
 */
export function isNonEmpty<T extends ArrayLike<unknown>>(value: T): value is WithAspect<T, NonEmpty> {
  return value.length > 0;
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

/**
 * Verifies that every element in `values` is a 32-bit signed integer and that
 * the array's exact bitwise OR/AND fold matches `(orAll, andAll)` (or is empty
 * with valid int32 summary parameters).
 *
 * @establish BitSummary, BlockQuotientSummary
 */
export function hasBitSummaryI32<T extends ArrayLike<number>, OrAll extends number, AndAll extends number>(
  values: T,
  orAll: OrAll,
  andAll: AndAll,
): values is WithAspect<T, BitSummary<OrAll, AndAll> | BlockQuotientSummary> {
  if ((orAll | 0) !== orAll || (andAll | 0) !== andAll) {
    return false;
  }
  const n = values.length;
  if (n === 0) {
    return true;
  }
  let accOr = 0;
  let accAnd = -1;
  for (let i = 0; i < n; i++) {
    const v = values[i];
    if (typeof v !== 'number' || (v | 0) !== v) {
      return false;
    }
    accOr = accOr | v | 0;
    accAnd = (accAnd & v) | 0;
  }
  return accOr === (orAll | 0) && accAnd === (andAll | 0);
}

/**
 * Verifies that `values` is a contiguous dense 32-bit integer interval
 * (`values[i] === values[i - 1] + 1`).
 *
 * @establish DenseInterval, Sorted(asc,self), StrictlySorted(asc,self), UniqueKeys
 */
export function isDenseIntervalI32<T extends ArrayLike<number>>(
  values: T,
): values is WithAspect<T, DenseInterval | SortedAsc | StrictlySorted<'asc'> | UniqueKeys> {
  const n = values.length;
  if (n === 0) {
    return true;
  }
  const first = values[0];
  if (typeof first !== 'number' || (first | 0) !== first) {
    return false;
  }
  let prev = first;
  for (let i = 1; i < n; i++) {
    const v = values[i];
    if (typeof v !== 'number' || (v | 0) !== v || v !== prev + 1) {
      return false;
    }
    prev = v;
  }
  return true;
}
