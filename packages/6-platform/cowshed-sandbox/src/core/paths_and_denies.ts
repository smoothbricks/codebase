// Pure POSIX path canonicalization, intersection checks, hard denies, sorted path dedupe,
// and SHA-256 workspace runtime-link naming for `@smoothbricks/cowshed-sandbox`.
// 100% pure static-tier STS, zero Node I/O, zero throws, zero Map/Set.

import type { Acyclic, CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
import { err, hexLower, ok, type Result, sortStringsUtf8InPlace, utf8Encode } from './result.js';
import { sha256 } from './sha256.js';

/** Machine-global CoWShed evidence & store root. */
export const COWSHED_ROOT = '/private/cowshed';

/** Machine-global CoWShed store volume root. */
export const COWSHED_STORE_ROOT = '/private/cowshed/store';

/** Host HOME secret directory subtrees denied unconditionally in Layer 4. */
export const HOST_SECRET_SUBPATHS: readonly string[] = ['.ssh', '.gnupg', '.aws', '.config/gh', 'Library/Keychains'];

/** Host HOME secret files denied unconditionally in Layer 4. */
export const HOST_SECRET_LITERALS: readonly string[] = [
  '.netrc',
  '.npmrc',
  '.pypirc',
  '.cargo/config.toml',
  '.cargo/config',
  '.cargo/credentials.toml',
  '.cargo/credentials',
  '.gradle/gradle.properties',
];

export interface InvalidPathError extends Acyclic {
  readonly code: 'InvalidPath';
  readonly path: string;
  readonly reason: string;
  readonly message: string;
}

/** @checkfree */
export function invalidPathErr(path: string, reason: string): CheckFree<InvalidPathError> {
  return {
    code: 'InvalidPath',
    path,
    reason,
    message: `invalid sandbox path ${path}: ${reason}`,
  };
}

/** Join two POSIX path segments without producing duplicate slashes. */
/** @checkfree */
export function joinPosix(base: string, rel: string): CheckFree<string> {
  if (base.length === 0) return rel;
  if (rel.length === 0) return base;
  const baseEndsSlash = base.charCodeAt((base.length - 1) | 0) === 0x2f;
  const relStartsSlash = rel.charCodeAt(0) === 0x2f;
  if (baseEndsSlash && relStartsSlash) {
    return base + rel.slice(1);
  }
  if (!baseEndsSlash && !relStartsSlash) {
    return `${base}/${rel}`;
  }
  return base + rel;
}

/**
 * Resolve `.` and `..` lexically on an absolute POSIX path.
 * Returns `null` if `path` is relative, empty, contains NUL, or traverses above `/`.
 */
/** @checkfree */
export function canonicalLexicalAbsolute(path: string): CheckFree<string | null> {
  const len: Int32 = path.length | 0;
  if (len === 0 || path.charCodeAt(0) !== 0x2f) {
    return null;
  }
  const parts: string[] = [];
  let segStart: Int32 = 1;
  for (let i: Int32 = 1; i <= len; i = (i + 1) | 0) {
    const ch: Int32 = i < len ? path.charCodeAt(i) | 0 : 0x2f;
    if (ch === 0) {
      return null;
    }
    if (ch === 0x2f) {
      const segLen: Int32 = (i - segStart) | 0;
      if (segLen > 0) {
        const seg = path.slice(segStart, i);
        if (seg === '.') {
          // Skip current-directory segment.
        } else if (seg === '..') {
          if (parts.length === 0) {
            return null;
          }
          parts.pop();
        } else {
          parts.push(seg);
        }
      }
      segStart = (i + 1) | 0;
    }
  }
  if (parts.length === 0) {
    return '/';
  }
  let out = '';
  for (let i: Int32 = 0; i < (parts.length | 0); i = (i + 1) | 0) {
    out += `/${parts[i]}`;
  }
  return out;
}

/**
 * True iff `path` is absolute, NUL-free, has no trailing slash (except `/`),
 * no duplicate slashes, and no `.` or `..` segments.
 */
/** @checkfree */
export function isLexicallyCanonical(path: string): NoThrow<CheckFree<Steady<boolean>>> {
  const len: Int32 = path.length | 0;
  if (len === 0 || path.charCodeAt(0) !== 0x2f) {
    return false;
  }
  if (len === 1) {
    return true;
  }
  if (path.charCodeAt((len - 1) | 0) === 0x2f) {
    return false;
  }
  let segStart: Int32 = 1;
  for (let i: Int32 = 1; i <= len; i = (i + 1) | 0) {
    const ch: Int32 = i < len ? path.charCodeAt(i) | 0 : 0x2f;
    if (ch === 0) {
      return false;
    }
    if (ch === 0x2f) {
      const segLen: Int32 = (i - segStart) | 0;
      if (segLen === 0) {
        return false;
      }
      if (segLen === 1 && path.charCodeAt(segStart) === 0x2e) {
        return false;
      }
      if (segLen === 2 && path.charCodeAt(segStart) === 0x2e && path.charCodeAt((segStart + 1) | 0) === 0x2e) {
        return false;
      }
      segStart = (i + 1) | 0;
    }
  }
  return true;
}

/**
 * Validate a sandbox path: must be absolute, lexically canonical, and NUL-free.
 */
/** @checkfree */
export function validateSandboxPath(path: string): CheckFree<Result<string, InvalidPathError>> {
  const len: Int32 = path.length | 0;
  if (len === 0 || (path.charCodeAt(0) | 0) !== 0x2f) {
    return err(invalidPathErr(path, 'path is not absolute'));
  }
  if (len === 1) {
    return ok(path);
  }
  let nonCanonical = (path.charCodeAt((len - 1) | 0) | 0) === 0x2f;
  let segStart: Int32 = 1;
  for (let i: Int32 = 1; i <= len; i = (i + 1) | 0) {
    const ch: Int32 = i < len ? path.charCodeAt(i) | 0 : 0x2f;
    if (ch === 0) {
      return err(invalidPathErr(path, 'path contains NUL'));
    }
    if (ch === 0x2f) {
      const segLen: Int32 = (i - segStart) | 0;
      if (segLen === 0) {
        nonCanonical = true;
      } else if (segLen === 1 && (path.charCodeAt(segStart) | 0) === 0x2e) {
        nonCanonical = true;
      } else if (
        segLen === 2 &&
        (path.charCodeAt(segStart) | 0) === 0x2e &&
        (path.charCodeAt((segStart + 1) | 0) | 0) === 0x2e
      ) {
        nonCanonical = true;
      }
      segStart = (i + 1) | 0;
    }
  }
  if (nonCanonical) {
    return err(invalidPathErr(path, 'path is not canonical'));
  }
  return ok(path);
}

/**
 * Validate a workspace-relative deny path (non-empty, relative, no `.`, no `..`, no empty segments, no NUL).
 */
/** @checkfree */
export function validateRelativeDenyPath(relative: string): CheckFree<Result<string, InvalidPathError>> {
  const len: Int32 = relative.length | 0;
  if (len === 0 || relative.charCodeAt(0) === 0x2f || relative.charCodeAt((len - 1) | 0) === 0x2f) {
    return err(invalidPathErr(relative, 'workspace deny must be relative without traversal'));
  }
  let segStart: Int32 = 0;
  for (let i: Int32 = 0; i <= len; i = (i + 1) | 0) {
    const ch: Int32 = i < len ? relative.charCodeAt(i) | 0 : 0x2f;
    if (ch === 0) {
      return err(invalidPathErr(relative, 'workspace deny must be relative without traversal'));
    }
    if (ch === 0x2f) {
      const segLen: Int32 = (i - segStart) | 0;
      if (segLen === 0) {
        return err(invalidPathErr(relative, 'workspace deny must be relative without traversal'));
      }
      if (segLen === 1 && relative.charCodeAt(segStart) === 0x2e) {
        return err(invalidPathErr(relative, 'workspace deny must be relative without traversal'));
      }
      if (segLen === 2 && relative.charCodeAt(segStart) === 0x2e && relative.charCodeAt((segStart + 1) | 0) === 0x2e) {
        return err(invalidPathErr(relative, 'workspace deny must be relative without traversal'));
      }
      segStart = (i + 1) | 0;
    }
  }
  return ok(relative);
}

/**
 * Component-wise path prefix check on canonical absolute POSIX paths.
 * `/a/b` starts with `/a` and `/`, while `/ab` does NOT start with `/a`.
 */
/** @checkfree */
export function pathStartsWith(path: string, prefix: string): CheckFree<Steady<boolean>> {
  if (prefix === '/') {
    return path.length > 0 && path.charCodeAt(0) === 0x2f;
  }
  const pLen: Int32 = prefix.length | 0;
  const len: Int32 = path.length | 0;
  if (len < pLen) {
    return false;
  }
  for (let i: Int32 = 0; i < pLen; i = (i + 1) | 0) {
    if (path.charCodeAt(i) !== prefix.charCodeAt(i)) {
      return false;
    }
  }
  return len === pLen || path.charCodeAt(pLen) === 0x2f;
}

/** True iff `left` equals, contains, or is contained by `right` (component-wise). */
/** @checkfree */
export function pathsIntersect(left: string, right: string): CheckFree<Steady<boolean>> {
  return pathStartsWith(left, right) || pathStartsWith(right, left);
}

/** Strip a component-wise prefix from `path`; returns `''` if equal, relative suffix if beneath, or `null`. */
/** @checkfree */
export function stripPathPrefix(path: string, prefix: string): CheckFree<string | null> {
  if (!pathStartsWith(path, prefix)) {
    return null;
  }
  if (path.length === prefix.length) {
    return '';
  }
  if (prefix === '/') {
    return path.slice(1);
  }
  return path.slice((prefix.length + 1) | 0);
}

/** Return the final path component, or `null` for `/`. */
/** @checkfree */
export function pathFileName(path: string): CheckFree<string | null> {
  const len: Int32 = path.length | 0;
  if (len === 0 || (len === 1 && path.charCodeAt(0) === 0x2f)) {
    return null;
  }
  let end: Int32 = len;
  while (end > 1 && path.charCodeAt((end - 1) | 0) === 0x2f) {
    end = (end - 1) | 0;
  }
  if (end === 1 && path.charCodeAt(0) === 0x2f) {
    return null;
  }
  let slash: Int32 = -1;
  for (let i: Int32 = (end - 1) | 0; i >= 0; i = (i - 1) | 0) {
    if (path.charCodeAt(i) === 0x2f) {
      slash = i;
      break;
    }
  }
  if (slash < 0) {
    return path.slice(0, end);
  }
  return path.slice((slash + 1) | 0, end);
}

/** Return parent directory of a canonical absolute POSIX path, or `null` for `/`. */
/** @checkfree */
export function pathParent(path: string): CheckFree<string | null> {
  const len: Int32 = path.length | 0;
  if (len === 0 || (len === 1 && path.charCodeAt(0) === 0x2f)) {
    return null;
  }
  let end: Int32 = len;
  while (end > 1 && path.charCodeAt((end - 1) | 0) === 0x2f) {
    end = (end - 1) | 0;
  }
  let slash: Int32 = -1;
  for (let i: Int32 = (end - 1) | 0; i >= 0; i = (i - 1) | 0) {
    if (path.charCodeAt(i) === 0x2f) {
      slash = i;
      break;
    }
  }
  if (slash < 0) return null;
  if (slash === 0) return '/';
  return path.slice(0, slash);
}

/**
 * Return `[path, parent, ..., '/']` in order matching Rust's `Path::ancestors()`.
 */
/** @checkfree */
export function pathAncestors(path: string): CheckFree<readonly string[]> {
  const out: string[] = [];
  let cur: string | null = path;
  while (cur !== null) {
    out.push(cur);
    cur = pathParent(cur);
  }
  return out;
}

/**
 * Deduplicate and sort `paths` in strict ascending UTF-8 lexicographical order
 * (zero `new Set`, zero `new Map`).
 */
/** @checkfree */
export function dedupeSortedPaths(paths: readonly string[]): CheckFree<readonly string[]> {
  const count: Int32 = paths.length | 0;
  if (count === 0) {
    return [];
  }
  if (count === 1) {
    return [paths[0]];
  }
  const sorted: string[] = [];
  for (let i: Int32 = 0; i < count; i = (i + 1) | 0) {
    sorted.push(paths[i]);
  }
  sortStringsUtf8InPlace(sorted);
  const out: string[] = [sorted[0]];
  for (let i: Int32 = 1; i < count; i = (i + 1) | 0) {
    const cur = sorted[i];
    if (cur !== out[(out.length - 1) | 0]) {
      out.push(cur);
    }
  }
  return out;
}

/** Default per-user workspace mount root beneath `hostHome`. */
/** @checkfree */
export function defaultMountRoot(hostHome: string): CheckFree<string> {
  return joinPosix(hostHome, '.cowshed/mnt');
}

/** CoWShed's own controller state directories beneath `hostHome` (never shared as caches). */
/** @checkfree */
export function controllerStatePaths(hostHome: string): CheckFree<readonly string[]> {
  return [
    joinPosix(hostHome, 'Library/Application Support/dev.cowshed'),
    joinPosix(hostHome, 'Library/Caches/dev.cowshed'),
  ];
}

/**
 * Build the sorted, deduplicated hard-deny set for a workspace:
 * `COWSHED_ROOT`, `mountRoot`, all `HOST_SECRET_SUBPATHS`, all `HOST_SECRET_LITERALS`,
 * plus any `additionalDenies`. Every path is validated fail-closed.
 */
/** @checkfree */
export function hardDenies(
  hostHome: string,
  mountRoot: string,
  additionalDenies: readonly string[] = [],
): CheckFree<Result<readonly string[], InvalidPathError>> {
  const homeCheck = validateSandboxPath(hostHome);
  if (!homeCheck.ok) return homeCheck;
  const mountCheck = validateSandboxPath(mountRoot);
  if (!mountCheck.ok) return mountCheck;

  const raw: string[] = [COWSHED_ROOT, mountRoot];
  for (let i: Int32 = 0; i < (HOST_SECRET_SUBPATHS.length | 0); i = (i + 1) | 0) {
    raw.push(joinPosix(hostHome, HOST_SECRET_SUBPATHS[i]));
  }
  for (let i: Int32 = 0; i < (HOST_SECRET_LITERALS.length | 0); i = (i + 1) | 0) {
    raw.push(joinPosix(hostHome, HOST_SECRET_LITERALS[i]));
  }
  for (let i: Int32 = 0; i < (additionalDenies.length | 0); i = (i + 1) | 0) {
    const check = validateSandboxPath(additionalDenies[i]);
    if (!check.ok) return check;
    raw.push(additionalDenies[i]);
  }
  for (let i: Int32 = 0; i < (raw.length | 0); i = (i + 1) | 0) {
    const check = validateSandboxPath(raw[i]);
    if (!check.ok) return check;
  }
  return ok(dedupeSortedPaths(raw));
}

/**
 * Deterministic short runtime symlink path `/tmp/cs-<12 hex>` derived from SHA-256 of
 * `workspaceMount`, matching `cowshed-core/src/sandbox.rs::workspace_runtime_link` byte-for-byte.
 */
/** @checkfree */
export function workspaceRuntimeLink(workspaceMount: string): CheckFree<string> {
  const digest = sha256(utf8Encode(workspaceMount));
  return `/tmp/cs-${hexLower(digest, 6)}`;
}

/**
 * Mode-specific runtime symlink path: read-only jobs append `-ro` so their generic rendezvous
 * directory stays isolated from read-write jobs.
 */
/** @checkfree */
export function sandboxRuntimeLink(workspaceMount: string, mode: 'read-only' | 'read-write'): CheckFree<string> {
  const base = workspaceRuntimeLink(workspaceMount);
  return mode === 'read-only' ? `${base}-ro` : base;
}
