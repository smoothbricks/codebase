/**
 * Authentication-token aspect tags, branded types, and pure zero-regex runtime
 * boundary admission predicates.
 */

import type { Aspect } from './brands.js';
import type { Ascii, NoC0Control, NoJsonEscape, Utf8 } from './bytes.js';
import type { NonEmpty } from './memory.js';

// ── Auth Aspect Tags ─────────────────────────────────────────────────────────

/** Syntactically valid 3-segment base64url compact JWS/JWT (`header.payload.signature`). */
export type CompactJws = 'CompactJws';

// ── Branded Value Types ──────────────────────────────────────────────────────

/** Valid compact 3-segment base64url JWT string (`header.payload.signature`). */
export type JwtToken = Aspect<string, Ascii | Utf8 | NoC0Control | NoJsonEscape | NonEmpty | CompactJws>;

// ── Helpers ──────────────────────────────────────────────────────────────────

function isBase64UrlChar(code: number): boolean {
  return (
    (code >= 0x41 && code <= 0x5a) ||
    (code >= 0x61 && code <= 0x7a) ||
    (code >= 0x30 && code <= 0x39) ||
    code === 0x2d || // '-'
    code === 0x5f // '_'
  );
}

// ── Sound Runtime Boundary Admission Predicates ──────────────────────────────

/**
 * Verifies that `value` is a 3-segment base64url compact JWT (`header.payload.signature`).
 * Every segment must be non-empty and contain only RFC 4648 §5 unpadded base64url
 * characters (`A-Z`, `a-z`, `0-9`, `-`, `_`).
 *
 * @establish Ascii, Utf8, NoC0Control, NoJsonEscape, NonEmpty, CompactJws
 */
export function isJwtToken(value: string): value is JwtToken {
  const dot1 = value.indexOf('.');
  if (dot1 <= 0) return false;
  const dot2 = value.indexOf('.', dot1 + 1);
  if (dot2 <= dot1 + 1 || dot2 >= value.length - 1) return false;
  if (value.indexOf('.', dot2 + 1) !== -1) return false;
  for (let i = 0; i < value.length; i += 1) {
    if (i === dot1 || i === dot2) continue;
    if (!isBase64UrlChar(value.charCodeAt(i))) return false;
  }
  return true;
}
