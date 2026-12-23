import type { CheckFree, NoThrow, Steady } from '@smoothbricks/aspects';

/**
 * StringInterner - Pre-encoded UTF-8 bytes keyed by JS string.
 *
 * Used to avoid repeated UTF-8 encoding for known strings (enums, module names).
 * The interner is a simple Map - no wrapper class needed.
 */

//#region smoo/lmao!n/buffer-perf-interner
const encoder = new TextEncoder();

/** Global interner instance for pre-encoded UTF-8 */
const strings = new Map<string, Uint8Array>();

/**
 * Intern a string - returns pre-encoded UTF-8 bytes.
 * If already interned, returns cached bytes.
 * If not, encodes and caches.
 */
/** @checkfree */
export function intern(str: string): CheckFree<Uint8Array> {
  let utf8 = strings.get(str);
  if (!utf8) {
    utf8 = encoder.encode(str);
    strings.set(str, utf8);
  }
  return utf8;
}

/**
 * Get pre-encoded UTF-8 if already interned, undefined otherwise.
 */
/** @checkfree */
export function getInterned(str: string): NoThrow<CheckFree<Steady<Uint8Array | undefined>>> {
  return strings.get(str);
}

/**
 * Check if a string is interned.
 */
/** @checkfree */
export function isInterned(str: string): NoThrow<CheckFree<Steady<boolean>>> {
  return strings.has(str);
}

/**
 * Get the number of interned strings.
 */
/** @checkfree */
export function internedCount(): NoThrow<CheckFree<Steady<number>>> {
  return strings.size;
}

/**
 * Clear all interned strings (mainly for testing).
 */
/** @checkfree */
export function clearInterned(): NoThrow<CheckFree<Steady<void>>> {
  strings.clear();
}
//#endregion smoo/lmao!n/buffer-perf-interner
