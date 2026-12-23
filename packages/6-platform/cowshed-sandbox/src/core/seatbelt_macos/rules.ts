// SBPL rule formatting, fast-path string escaping, and twin expansion for `@smoothbricks/cowshed-sandbox`.
// 100% pure static-tier STS, zero Node I/O, zero throws, zero Map/Set.

import type { Acyclic, CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
import {
  invalidPathErr,
  joinPosix,
  pathAncestors,
  pathStartsWith,
  stripPathPrefix,
  validateSandboxPath,
} from '../paths_and_denies.js';
import type { CapabilityGrant, RunSandboxMode, SandboxError, SandboxProfileRole } from '../policy.js';
import { err, ok, type Result } from '../result.js';

export const PROCESS_STATUS_EXEC = '(allow process-exec (literal "/bin/ps") (with no-sandbox))';
export const GIT_DEVELOPER_DIR = '/var/select/developer_dir';
export const BUILD_VOLUME_PARAM = 'BUILD_VOLUME';
export const SCRATCH_DIR_PARAM = 'SCRATCH_DIR';
export const SCRATCH_PARENT_PARAM = 'SCRATCH_PARENT';
export const FIXTURE_PARENT = '/private/tmp';
export const FIXTURE_PREFIX = 'cx';

export const IMMUTABLE_SYSTEM_ROOTS: readonly string[] = [
  '/Applications',
  '/Library',
  '/System',
  '/bin',
  '/nix/store',
  '/opt',
  '/private/var/select',
  '/sbin',
  '/usr',
  '/var/select',
];

export const PROTECTED_WORKSPACE_METADATA_FILES: readonly string[] = [
  '.cowshed/workspace.json',
  '.cowshed/ca.crt',
  '.cowshed/token',
  '.cowshed/env',
  '.cowshed/git-fetch.gitconfig',
  '.cowshed/git-identity.gitconfig',
];

export const SHELL_HOST_DIRECTORY = '.cowshed/shell-host';

export interface SeatbeltProfile extends Acyclic {
  readonly text: string;
  readonly buildVolume: string | null;
  readonly scratch: boolean;
}

export interface SeatbeltRenderOptions extends Acyclic {
  readonly scratch?: boolean;
}

export interface ProfileText {
  text: string;
  readonly execFollowsRead: boolean;
}

/** @checkfree */
export function escapeSbplString(raw: string): CheckFree<string> {
  const len: Int32 = raw.length | 0;
  let needsEscape = false;
  for (let i: Int32 = 0; i < len; i = (i + 1) | 0) {
    const c: Int32 = raw.charCodeAt(i) | 0;
    if (c === 0x5c || c === 0x22) {
      needsEscape = true;
      break;
    }
  }
  if (!needsEscape) {
    return raw;
  }
  let out = '';
  for (let i: Int32 = 0; i < len; i = (i + 1) | 0) {
    const ch = raw.charAt(i);
    if (ch === '\\') {
      out += '\\\\';
    } else if (ch === '"') {
      out += '\\"';
    } else {
      out += ch;
    }
  }
  return out;
}

/** @checkfree */
export function sbplPath(path: string): CheckFree<Result<string, SandboxError>> {
  const check = validateSandboxPath(path);
  if (!check.ok) return check;
  return ok(escapeSbplString(path));
}

const WILDCARD_READ_TOKEN = 'file-read*';

/** @checkfree */
function namesContainWildcardRead(names: string): NoThrow<CheckFree<Steady<boolean>>> {
  if (names === WILDCARD_READ_TOKEN) return true;
  const len: Int32 = names.length | 0;
  let start: Int32 = 0;
  for (let i: Int32 = 0; i <= len; i = (i + 1) | 0) {
    const c: Int32 = i < len ? names.charCodeAt(i) | 0 : 0x20;
    if (c === 0x20 || c === 0x09) {
      if (((i - start) | 0) === 10) {
        let match = true;
        for (let k: Int32 = 0; k < 10; k = (k + 1) | 0) {
          if ((names.charCodeAt((start + k) | 0) | 0) !== (WILDCARD_READ_TOKEN.charCodeAt(k) | 0)) {
            match = false;
            break;
          }
        }
        if (match) return true;
      }
      start = (i + 1) | 0;
    }
  }
  return false;
}

/** @checkfree */
export function pushLine(profile: ProfileText, line: string): CheckFree<void> {
  profile.text += `${line}\n`;
  const splitIdx: Int32 = line.indexOf(' (') | 0;
  if (splitIdx < 0) {
    return;
  }
  const operations = line.slice(0, splitIdx);
  const filters = line.slice((splitIdx + 2) | 0);
  const spIdx: Int32 = operations.indexOf(' ') | 0;
  if (spIdx < 0) {
    return;
  }
  const effect = operations.slice(0, spIdx);
  const names = operations.slice((spIdx + 1) | 0);
  const wildcard = namesContainWildcardRead(names);
  if (wildcard) {
    profile.text += `${effect} file-read-data (${filters}\n`;
  }
  if (profile.execFollowsRead && (wildcard || names === 'file-read-data')) {
    profile.text += `${effect} process-exec (${filters}\n`;
  }
}

/** @checkfree */
export function pushSubpathRule(
  profile: ProfileText,
  operation: string,
  path: string,
): CheckFree<Result<true, SandboxError>> {
  const escaped = sbplPath(path);
  if (!escaped.ok) return escaped;
  pushLine(profile, `(${operation} (subpath "${escaped.value}"))`);
  return ok(true);
}

/** @checkfree */
export function pushLiteralRule(
  profile: ProfileText,
  operation: string,
  path: string,
): CheckFree<Result<true, SandboxError>> {
  const escaped = sbplPath(path);
  if (!escaped.ok) return escaped;
  pushLine(profile, `(${operation} (literal "${escaped.value}"))`);
  return ok(true);
}

/** @checkfree */
export function pushExactAndSubpathRule(
  profile: ProfileText,
  operation: string,
  path: string,
): CheckFree<Result<true, SandboxError>> {
  const escaped = sbplPath(path);
  if (!escaped.ok) return escaped;
  pushLine(profile, `(${operation} (literal "${escaped.value}") (subpath "${escaped.value}"))`);
  return ok(true);
}

/** @checkfree */
export function pushReadableAncestors(profile: ProfileText, path: string): CheckFree<Result<true, SandboxError>> {
  const ancestors = pathAncestors(path);
  for (let i: Int32 = 0; i < (ancestors.length | 0); i = (i + 1) | 0) {
    const res = pushLiteralRule(profile, 'allow file-read*', ancestors[i]);
    if (!res.ok) return res;
  }
  return ok(true);
}

/** @checkfree */
export function pushMetadataAncestors(
  profile: ProfileText,
  path: string,
  skipSelf: boolean,
): CheckFree<Result<true, SandboxError>> {
  const ancestors = pathAncestors(path);
  const start: Int32 = skipSelf ? 1 : 0;
  for (let i: Int32 = start; i < (ancestors.length | 0); i = (i + 1) | 0) {
    const res = pushLiteralRule(profile, 'allow file-read-metadata', ancestors[i]);
    if (!res.ok) return res;
  }
  return ok(true);
}

/** @checkfree */
export function pushCapabilityGrant(
  profile: ProfileText,
  home: string,
  grant: CapabilityGrant,
): CheckFree<Result<true, SandboxError>> {
  const ancestors = pathAncestors(grant.path);
  for (let i: Int32 = 1; i < (ancestors.length | 0); i = (i + 1) | 0) {
    const ancestor = ancestors[i];
    const op = pathStartsWith(ancestor, home) ? 'allow file-read-metadata' : 'allow file-read*';
    const res = pushLiteralRule(profile, op, ancestor);
    if (!res.ok) return res;
  }
  const op =
    grant.access === 'read-metadata'
      ? 'allow file-read-metadata'
      : grant.access === 'read'
        ? 'allow file-read*'
        : 'allow file-read* file-write*';
  if (grant.scope === 'literal') {
    return pushLiteralRule(profile, op, grant.path);
  }
  return pushSubpathRule(profile, op, grant.path);
}

/** @checkfree */
export function pushFixtureRootRules(profile: ProfileText): NoThrow<CheckFree<void>> {
  const root = `^${FIXTURE_PARENT}/${FIXTURE_PREFIX}[0-9]+-[A-Za-z0-9][A-Za-z0-9]`;
  const lock = `${FIXTURE_PARENT}/${FIXTURE_PREFIX}sweep.lock`;
  pushLine(profile, `(allow file-read* file-write* (regex #"${root}(/|$)") (literal "${lock}"))`);
  pushLine(
    profile,
    `(allow network-bind network-inbound network-outbound (local unix-socket (path-regex #"${root}/")) (remote unix-socket (path-regex #"${root}/")))`,
  );
}

/** @checkfree */
function volumeExpression(volume: string, path: string): CheckFree<Result<string, SandboxError>> {
  const check = validateSandboxPath(path);
  if (!check.ok) return check;
  const param = `(param "${BUILD_VOLUME_PARAM}")`;
  const rel = stripPathPrefix(path, volume);
  if (rel === null) {
    return err(invalidPathErr(path, 'a build volume rule must name a path inside the build volume'));
  }
  if (rel.length === 0) {
    return ok(param);
  }
  return ok(`(string-append ${param} "/${escapeSbplString(rel)}")`);
}

/** @checkfree */
export function pushVolumeExactAndSubpathRule(
  profile: ProfileText,
  operation: string,
  volume: string,
  path: string,
): CheckFree<Result<true, SandboxError>> {
  const expr = volumeExpression(volume, path);
  if (!expr.ok) return expr;
  pushLine(profile, `(${operation} (literal ${expr.value}) (subpath ${expr.value}))`);
  return ok(true);
}

/** @checkfree */
export function sbplListContains(items: readonly string[], needle: string): CheckFree<Steady<boolean>> {
  for (let i: Int32 = 0; i < (items.length | 0); i = (i + 1) | 0) {
    if (items[i] === needle) return true;
  }
  return false;
}

/** @checkfree */
export function pushWorkspaceRelativeDenies(
  profile: ProfileText,
  workspaceMount: string,
  relatives: readonly string[],
  operations: string,
): CheckFree<Result<true, SandboxError>> {
  for (let i: Int32 = 0; i < (relatives.length | 0); i = (i + 1) | 0) {
    const relative = relatives[i];
    let current = workspaceMount;
    const len: Int32 = relative.length | 0;
    let segStart: Int32 = 0;
    for (let j: Int32 = 0; j <= len; j = (j + 1) | 0) {
      if (j === len || relative.charCodeAt(j) === 0x2f) {
        if (j > segStart) {
          current = joinPosix(current, relative.slice(segStart, j));
          const unlinkRes = pushLiteralRule(profile, 'deny file-write-unlink', current);
          if (!unlinkRes.ok) return unlinkRes;
        }
        segStart = (j + 1) | 0;
      }
    }
    const targetRes = pushExactAndSubpathRule(profile, operations, joinPosix(workspaceMount, relative));
    if (!targetRes.ok) return targetRes;
  }
  return ok(true);
}

/** @checkfree */
export function pushTerminalLayer4Denies(
  profile: ProfileText,
  secretDenies: readonly string[],
  workspaceMount: string,
  execTempDir: string,
  mode: RunSandboxMode,
  role: SandboxProfileRole,
): CheckFree<Result<true, SandboxError>> {
  for (let i: Int32 = 0; i < (secretDenies.length | 0); i = (i + 1) | 0) {
    const res = pushExactAndSubpathRule(profile, 'deny file-read* file-write*', secretDenies[i]);
    if (!res.ok) return res;
  }
  for (let i: Int32 = 0; i < (PROTECTED_WORKSPACE_METADATA_FILES.length | 0); i = (i + 1) | 0) {
    const res = pushLiteralRule(
      profile,
      'deny file-write*',
      joinPosix(workspaceMount, PROTECTED_WORKSPACE_METADATA_FILES[i]),
    );
    if (!res.ok) return res;
  }
  const shellHostRes = pushExactAndSubpathRule(
    profile,
    'deny file-write*',
    joinPosix(workspaceMount, SHELL_HOST_DIRECTORY),
  );
  if (!shellHostRes.ok) return shellHostRes;

  const workspaceMetadata = joinPosix(workspaceMount, '.cowshed');
  const jobArtifacts = joinPosix(workspaceMetadata, 'job');
  if (role === 'trusted-supervisor') {
    const supRes = pushExactAndSubpathRule(profile, 'allow file-write*', jobArtifacts);
    if (!supRes.ok) return supRes;
  } else {
    const metaNarrowRes = pushLiteralRule(profile, 'deny file-write-create file-write-unlink', workspaceMetadata);
    if (!metaNarrowRes.ok) return metaNarrowRes;
    const jobNarrowRes = pushExactAndSubpathRule(profile, 'deny file-write*', jobArtifacts);
    if (!jobNarrowRes.ok) return jobNarrowRes;
    const toolRoot = mode === 'read-only' ? joinPosix(execTempDir, 'tools') : joinPosix(workspaceMetadata, 'tools');
    const toolNarrowRes = pushExactAndSubpathRule(profile, 'deny file-write*', toolRoot);
    if (!toolNarrowRes.ok) return toolNarrowRes;
  }
  return ok(true);
}
