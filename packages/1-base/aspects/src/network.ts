/**
 * Standard network and SemVer aspect brands and pure zero-regex runtime
 * boundary admission predicates.
 */

import type { Aspect } from './brands.js';
import type { Ascii, NoAsciiUpper, NoC0Control, NoJsonEscape, Utf8 } from './bytes.js';
import type { NonEmpty } from './memory.js';
import type { BoundedInt, NonZero } from './numeric.js';

// ── Network & Version Aspect Tags ────────────────────────────────────────────

/** TCP/UDP port outside the WHATWG Fetch browser-blocked port list. */
export type UnblockedPort = 'UnblockedPort';

/** Valid RFC lowercase DNS subdomain(s) under `.localhost`. */
export type SafeSubdomain = 'SafeSubdomain';

/** Syntactically valid HTTPS URL with non-empty host and no whitespace/control bytes. */
export type ValidHttpsUrl = 'ValidHttpsUrl';

/** Syntactically valid Semantic Version (`MAJOR.MINOR.PATCH[-prerelease][+build]`). */
export type ValidSemVer = 'ValidSemVer';

// ── Branded Value Types ──────────────────────────────────────────────────────

/** Valid non-zero TCP/UDP port (`1..65535`). */
export type NetworkPort = Aspect<number, BoundedInt<1, 65535> | NonZero>;

/** Alias for a valid non-zero loopback port (`1..65535`). */
export type LoopbackPort = NetworkPort;

/** Valid TCP/UDP port (`1..65535`) proven outside the browser-blocked port set. */
export type UnblockedNetworkPort = Aspect<number, BoundedInt<1, 65535> | NonZero | UnblockedPort>;

/** Valid lowercase `*.localhost` hostname safe for local reverse proxies and JSON/TLS SNI. */
export type LocalhostHostname = Aspect<
  string,
  Ascii | Utf8 | NoAsciiUpper | NoC0Control | NoJsonEscape | NonEmpty | SafeSubdomain
>;

/** Valid HTTPS URL string with no whitespace or control bytes. */
export type HttpsUrl = Aspect<string, Ascii | Utf8 | NoC0Control | NonEmpty | ValidHttpsUrl>;

/** Valid Semantic Version string (`MAJOR.MINOR.PATCH[-pre][+build]`). */
export type SemVer = Aspect<string, Ascii | Utf8 | NoC0Control | NoJsonEscape | NonEmpty | ValidSemVer>;

// ── WHATWG Fetch Browser-Blocked Ports (Sorted Ascending for Binary Search) ─

const BROWSER_BLOCKED_PORTS: readonly number[] = [
  1, 7, 9, 11, 13, 15, 17, 19, 20, 21, 22, 23, 25, 37, 42, 43, 53, 69, 77, 79, 87, 95, 101, 102, 103, 104, 109, 110,
  111, 113, 115, 117, 119, 123, 135, 137, 139, 143, 161, 179, 389, 427, 465, 512, 513, 514, 515, 526, 530, 531, 532,
  540, 548, 554, 556, 563, 587, 601, 636, 989, 990, 993, 995, 1719, 1720, 1723, 2049, 3659, 4045, 4190, 5060, 5061,
  6000, 6566, 6665, 6666, 6667, 6668, 6669, 6697, 10080,
];

function isBrowserBlockedPort(port: NetworkPort): boolean {
  let lo = 0;
  let hi = BROWSER_BLOCKED_PORTS.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    const candidate = BROWSER_BLOCKED_PORTS[mid];
    if (candidate === port) {
      return true;
    }
    if (candidate < port) {
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  return false;
}

function isDigit(code: number): boolean {
  return code >= 0x30 && code <= 0x39;
}

function isLowerAlphaNum(code: number): boolean {
  return (code >= 0x61 && code <= 0x7a) || isDigit(code);
}

function isAlphaNum(code: number): boolean {
  return (code >= 0x41 && code <= 0x5a) || (code >= 0x61 && code <= 0x7a) || isDigit(code);
}

function isHexChar(code: number): boolean {
  return isDigit(code) || (code >= 0x41 && code <= 0x46) || (code >= 0x61 && code <= 0x66);
}

function isRegNameChar(code: number): boolean {
  // RFC 3986 reg-name / hostname characters without delimiters or forbidden host code points.
  return (
    isAlphaNum(code) ||
    code === 0x2d || // '-'
    code === 0x2e || // '.'
    code === 0x5f || // '_'
    code === 0x7e // '~'
  );
}

// invariant: internal URL port-slice validator called only from @establish isHttpsUrl
function isValidPortSlice(value: string, start: number, end: number): boolean {
  const len = end - start;
  if (len < 1 || len > 5) return false;
  let port = 0;
  for (let i = start; i < end; i += 1) {
    const c = value.charCodeAt(i);
    if (!isDigit(c)) return false;
    port = port * 10 + (c - 0x30);
  }
  return port >= 1 && port <= 65_535;
}

function isSemVerIdentChar(code: number): boolean {
  return (code >= 0x41 && code <= 0x5a) || (code >= 0x61 && code <= 0x7a) || isDigit(code) || code === 0x2d;
}

function isNonNegativeIntSegment(value: string, start: number, end: number): boolean {
  if (end <= start) return false;
  if (end - start > 1 && value.charCodeAt(start) === 0x30) return false;
  for (let i = start; i < end; i += 1) {
    if (!isDigit(value.charCodeAt(i))) return false;
  }
  return true;
}

// ── Sound Runtime Boundary Admission Predicates ──────────────────────────────

/**
 * Verifies that `value` is an integer TCP/UDP port in `1..65535`.
 *
 * @establish BoundedInt(1,65535), NonZero
 */
export function isNetworkPort(value: number): value is NetworkPort {
  return (value | 0) === value && value >= 1 && value <= 65_535;
}

/**
 * Verifies that `port` is a valid TCP/UDP port (`1..65535`) outside the WHATWG Fetch
 * browser-blocked port list. Accepts both an unbranded `number` and an already-admitted
 * `NetworkPort`.
 *
 * @establish BoundedInt(1,65535), NonZero, UnblockedPort
 */
export function isUnblockedPort(port: number): port is UnblockedNetworkPort {
  return isNetworkPort(port) && !isBrowserBlockedPort(port);
}

/**
 * Verifies that `value` is a valid lowercase `*.localhost` hostname with RFC-valid labels
 * (1..63 chars each, `[a-z0-9-]`, no leading/trailing hyphens, total length <= 253).
 *
 * @establish Ascii, Utf8, NoAsciiUpper, NoC0Control, NoJsonEscape, NonEmpty, SafeSubdomain
 */
export function isLocalhostHostname(value: string): value is LocalhostHostname {
  const suffix = '.localhost';
  if (value.length <= suffix.length || value.length > 253 || !value.endsWith(suffix)) {
    return false;
  }
  const subEnd = value.length - suffix.length;
  let labelStart = 0;
  for (let i = 0; i <= subEnd; i += 1) {
    if (i === subEnd || value.charCodeAt(i) === 0x2e) {
      const labelLen = i - labelStart;
      if (labelLen < 1 || labelLen > 63) return false;
      if (!isLowerAlphaNum(value.charCodeAt(labelStart)) || !isLowerAlphaNum(value.charCodeAt(i - 1))) {
        return false;
      }
      for (let j = labelStart + 1; j < i - 1; j += 1) {
        const c = value.charCodeAt(j);
        if (!isLowerAlphaNum(c) && c !== 0x2d) return false;
      }
      labelStart = i + 1;
    }
  }
  return true;
}

const HTTPS_SCHEME = 'https:' + '//';

/**
 * Verifies that `value` is an ASCII HTTPS URL with a valid non-empty authority host
 * (reg-name/IPv4 or bracketed IPv6, optional valid `1..65535` port) and no whitespace
 * or C0/DEL control characters.
 *
 * @establish Ascii, Utf8, NoC0Control, NonEmpty, ValidHttpsUrl
 */
export function isHttpsUrl(value: string): value is HttpsUrl {
  if (!value.startsWith(HTTPS_SCHEME) || value.length <= HTTPS_SCHEME.length) {
    return false;
  }
  let authorityEnd = value.length;
  for (let i = HTTPS_SCHEME.length; i < value.length; i += 1) {
    const c = value.charCodeAt(i);
    if (c <= 0x20 || c >= 0x7f) return false;
    if (authorityEnd === value.length && (c === 0x2f || c === 0x3f || c === 0x23)) {
      authorityEnd = i;
    }
  }
  if (authorityEnd <= HTTPS_SCHEME.length) return false;

  // Locate optional userinfo separator `@` and reject backslashes in authority.
  let hostStart = HTTPS_SCHEME.length;
  for (let i = HTTPS_SCHEME.length; i < authorityEnd; i += 1) {
    const c = value.charCodeAt(i);
    if (c === 0x5c) return false; // '\' forbidden in authority
    if (c === 0x40) {
      hostStart = i + 1;
    }
  }
  if (hostStart >= authorityEnd) return false;

  // Bracketed IPv6 literal host (`[::1]` or `[::1]:8443`).
  if (value.charCodeAt(hostStart) === 0x5b) {
    let closeBracket = -1;
    let colonCount = 0;
    for (let i = hostStart + 1; i < authorityEnd; i += 1) {
      const c = value.charCodeAt(i);
      if (c === 0x5d) {
        closeBracket = i;
        break;
      }
      if (c === 0x3a) {
        colonCount += 1;
      } else if (!isHexChar(c) && c !== 0x2e) {
        return false;
      }
    }
    if (closeBracket <= hostStart + 2 || colonCount < 2) return false;
    if (closeBracket + 1 === authorityEnd) return true;
    if (value.charCodeAt(closeBracket + 1) !== 0x3a) return false;
    return isValidPortSlice(value, closeBracket + 2, authorityEnd);
  }

  // Reg-name / IPv4 host with optional `:port`.
  let hostEnd = authorityEnd;
  for (let i = hostStart; i < authorityEnd; i += 1) {
    if (value.charCodeAt(i) === 0x3a) {
      hostEnd = i;
      break;
    }
  }
  if (hostEnd <= hostStart) return false;
  if (hostEnd < authorityEnd && !isValidPortSlice(value, hostEnd + 1, authorityEnd)) {
    return false;
  }

  let hasAlphaNum = false;
  if (value.charCodeAt(hostStart) === 0x2e) return false;
  for (let i = hostStart; i < hostEnd; i += 1) {
    const c = value.charCodeAt(i);
    if (!isRegNameChar(c)) return false;
    if (c === 0x2e && i > hostStart && value.charCodeAt(i - 1) === 0x2e) return false;
    if (isAlphaNum(c)) hasAlphaNum = true;
  }
  return hasAlphaNum;
}

/**
 * Verifies that `value` conforms to SemVer 2.0.0 (`MAJOR.MINOR.PATCH[-prerelease][+build]`).
 *
 * @establish Ascii, Utf8, NoC0Control, NoJsonEscape, NonEmpty, ValidSemVer
 */
export function isSemVer(value: string): value is SemVer {
  if (value.length === 0) return false;
  const plusIdx = value.indexOf('+');
  const mainAndPre = plusIdx === -1 ? value : value.slice(0, plusIdx);
  if (plusIdx !== -1) {
    const build = value.slice(plusIdx + 1);
    if (build.length === 0) return false;
    let start = 0;
    for (let i = 0; i <= build.length; i += 1) {
      if (i === build.length || build.charCodeAt(i) === 0x2e) {
        if (i === start) return false;
        for (let j = start; j < i; j += 1) {
          if (!isSemVerIdentChar(build.charCodeAt(j))) return false;
        }
        start = i + 1;
      }
    }
  }

  const dashIdx = mainAndPre.indexOf('-');
  const core = dashIdx === -1 ? mainAndPre : mainAndPre.slice(0, dashIdx);
  if (dashIdx !== -1) {
    const pre = mainAndPre.slice(dashIdx + 1);
    if (pre.length === 0) return false;
    let start = 0;
    for (let i = 0; i <= pre.length; i += 1) {
      if (i === pre.length || pre.charCodeAt(i) === 0x2e) {
        if (i === start) return false;
        let allDigits = true;
        for (let j = start; j < i; j += 1) {
          const c = pre.charCodeAt(j);
          if (!isSemVerIdentChar(c)) return false;
          if (!isDigit(c)) allDigits = false;
        }
        if (allDigits && i - start > 1 && pre.charCodeAt(start) === 0x30) return false;
        start = i + 1;
      }
    }
  }

  const dot1 = core.indexOf('.');
  if (dot1 <= 0) return false;
  const dot2 = core.indexOf('.', dot1 + 1);
  if (dot2 <= dot1 + 1 || core.indexOf('.', dot2 + 1) !== -1) return false;
  return (
    isNonNegativeIntSegment(core, 0, dot1) &&
    isNonNegativeIntSegment(core, dot1 + 1, dot2) &&
    isNonNegativeIntSegment(core, dot2 + 1, core.length)
  );
}
