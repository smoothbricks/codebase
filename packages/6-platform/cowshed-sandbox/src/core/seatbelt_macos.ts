// Deterministic 4-layer macOS Seatbelt (SBPL) renderer for `@smoothbricks/cowshed-sandbox`.
// Mirrors `cowshed-core/src/sandbox/macos.rs` and `specs/cowshed/04_sandbox.md`.
// 100% pure static-tier STS, zero Node I/O, zero throws, zero Map/Set.

import type { Int32 } from '@scriptc/types';
import {
  COWSHED_ROOT,
  invalidPathErr,
  joinPosix,
  pathAncestors,
  pathFileName,
  pathParent,
  pathsIntersect,
  pathStartsWith,
  sandboxRuntimeLink,
  stripPathPrefix,
  validateSandboxPath,
  workspaceRuntimeLink,
} from './paths_and_denies.js';
import {
  buildProfilePolicy,
  type CapabilityGrant,
  heldPortBlocks,
  type ProfilePolicy,
  type SandboxConfig,
  type SandboxError,
  type SandboxProfileRole,
} from './policy.js';
import { portBlockLast } from './port_block.js';
import { err, ok, type Result } from './result.js';

export const PROCESS_STATUS_EXEC = '(allow process-exec (literal "/bin/ps") (with no-sandbox))';
export const GIT_DEVELOPER_DIR = '/var/select/developer_dir';
export const BUILD_VOLUME_PARAM = 'BUILD_VOLUME';
export const SCRATCH_DIR_PARAM = 'SCRATCH_DIR';
export const SCRATCH_PARENT_PARAM = 'SCRATCH_PARENT';
export const FIXTURE_PARENT = '/private/tmp';
export const FIXTURE_PREFIX = 'cx';

const IMMUTABLE_SYSTEM_ROOTS: readonly string[] = [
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

const PROTECTED_WORKSPACE_METADATA_FILES: readonly string[] = [
  '.cowshed/workspace.json',
  '.cowshed/ca.crt',
  '.cowshed/token',
  '.cowshed/env',
  '.cowshed/git-fetch.gitconfig',
  '.cowshed/git-identity.gitconfig',
];

const SHELL_HOST_DIRECTORY = '.cowshed/shell-host';

export interface SeatbeltProfile {
  readonly text: string;
  readonly buildVolume: string | null;
  readonly scratch: boolean;
}

export interface SeatbeltRenderOptions {
  readonly scratch?: boolean;
}

interface ProfileText {
  text: string;
  readonly execFollowsRead: boolean;
}

function escapeSbplString(raw: string): string {
  let out = '';
  const len: Int32 = raw.length | 0;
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

function sbplPath(path: string): Result<string, SandboxError> {
  const check = validateSandboxPath(path);
  if (!check.ok) return check;
  return ok(escapeSbplString(path));
}

function namesContainWildcardRead(names: string): boolean {
  const len: Int32 = names.length | 0;
  let start: Int32 = 0;
  for (let i: Int32 = 0; i <= len; i = (i + 1) | 0) {
    const isSpace = i === len || names.charCodeAt(i) === 0x20 || names.charCodeAt(i) === 0x09;
    if (isSpace) {
      if (i > start && names.slice(start, i) === 'file-read*') {
        return true;
      }
      start = (i + 1) | 0;
    }
  }
  return false;
}

/**
 * Append one SBPL line and emit its operation-specificity twins:
 * - Every `file-read*` rule gets an explicit `file-read-data` twin.
 * - When `execFollowsRead` is true, every `file-read*` or `file-read-data` rule gets a `process-exec` twin.
 */
function pushLine(profile: ProfileText, line: string): void {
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

function pushSubpathRule(profile: ProfileText, operation: string, path: string): Result<true, SandboxError> {
  const escaped = sbplPath(path);
  if (!escaped.ok) return escaped;
  pushLine(profile, `(${operation} (subpath "${escaped.value}"))`);
  return ok(true);
}

function pushLiteralRule(profile: ProfileText, operation: string, path: string): Result<true, SandboxError> {
  const escaped = sbplPath(path);
  if (!escaped.ok) return escaped;
  pushLine(profile, `(${operation} (literal "${escaped.value}"))`);
  return ok(true);
}

function pushExactAndSubpathRule(profile: ProfileText, operation: string, path: string): Result<true, SandboxError> {
  const escaped = sbplPath(path);
  if (!escaped.ok) return escaped;
  pushLine(profile, `(${operation} (literal "${escaped.value}") (subpath "${escaped.value}"))`);
  return ok(true);
}

function pushReadableAncestors(profile: ProfileText, path: string): Result<true, SandboxError> {
  const ancestors = pathAncestors(path);
  for (let i: Int32 = 0; i < (ancestors.length | 0); i = (i + 1) | 0) {
    const res = pushLiteralRule(profile, 'allow file-read*', ancestors[i]);
    if (!res.ok) return res;
  }
  return ok(true);
}

function pushMetadataAncestors(profile: ProfileText, path: string, skipSelf: boolean): Result<true, SandboxError> {
  const ancestors = pathAncestors(path);
  const start: Int32 = skipSelf ? 1 : 0;
  for (let i: Int32 = start; i < (ancestors.length | 0); i = (i + 1) | 0) {
    const res = pushLiteralRule(profile, 'allow file-read-metadata', ancestors[i]);
    if (!res.ok) return res;
  }
  return ok(true);
}

function pushCapabilityGrant(profile: ProfileText, home: string, grant: CapabilityGrant): Result<true, SandboxError> {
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

function pushFixtureRootRules(profile: ProfileText): void {
  const root = `^${FIXTURE_PARENT}/${FIXTURE_PREFIX}[0-9]+-[A-Za-z0-9][A-Za-z0-9]`;
  const lock = `${FIXTURE_PARENT}/${FIXTURE_PREFIX}sweep.lock`;
  pushLine(profile, `(allow file-read* file-write* (regex #"${root}(/|$)") (literal "${lock}"))`);
  pushLine(
    profile,
    `(allow network-bind network-inbound network-outbound (local unix-socket (path-regex #"${root}/")) (remote unix-socket (path-regex #"${root}/")))`,
  );
}

function volumeExpression(volume: string, path: string): Result<string, SandboxError> {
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

function pushVolumeExactAndSubpathRule(
  profile: ProfileText,
  operation: string,
  volume: string,
  path: string,
): Result<true, SandboxError> {
  const expr = volumeExpression(volume, path);
  if (!expr.ok) return expr;
  pushLine(profile, `(${operation} (literal ${expr.value}) (subpath ${expr.value}))`);
  return ok(true);
}

function listContains(items: readonly string[], needle: string): boolean {
  for (let i: Int32 = 0; i < (items.length | 0); i = (i + 1) | 0) {
    if (items[i] === needle) return true;
  }
  return false;
}

function pushWorkspaceRelativeDenies(
  profile: ProfileText,
  workspaceMount: string,
  relatives: readonly string[],
  operations: string,
): Result<true, SandboxError> {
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

/**
 * Render a validated `ProfilePolicy` into a deterministic 4-layer macOS Seatbelt SBPL program.
 */
export function renderSeatbeltPolicy(
  policy: ProfilePolicy,
  options?: SeatbeltRenderOptions,
): Result<SeatbeltProfile, SandboxError> {
  const config = policy.config;
  const role = policy.role;
  const scratch = options?.scratch === true;
  const isGitRole = role === 'git-discovery' || role === 'git-discovery-git-only';

  const profile: ProfileText = {
    text: '',
    execFollowsRead: role !== 'git-discovery-git-only',
  };

  // ── Layer 1: Closed baseline + system/kernel/IPC/network/user grants ──────
  pushLine(profile, '(version 1)');
  pushLine(profile, '(deny default)');
  pushLine(profile, '(deny file-link)');

  if (!isGitRole) {
    pushLine(profile, '(allow file-read-data (subpath "/"))');
    const homeDenyRes = pushSubpathRule(profile, 'deny file-read*', config.home);
    if (!homeDenyRes.ok) return homeDenyRes;
  } else {
    const nullRes = pushLiteralRule(profile, 'allow file-read*', '/dev/null');
    if (!nullRes.ok) return nullRes;
  }

  const randRes = pushLiteralRule(profile, 'allow file-read*', '/dev/random');
  if (!randRes.ok) return randRes;
  const urandRes = pushLiteralRule(profile, 'allow file-read*', '/dev/urandom');
  if (!urandRes.ok) return urandRes;

  for (let i: Int32 = 0; i < (IMMUTABLE_SYSTEM_ROOTS.length | 0); i = (i + 1) | 0) {
    const root = IMMUTABLE_SYSTEM_ROOTS[i];
    const rootRes = pushExactAndSubpathRule(profile, 'allow file-read*', root);
    if (!rootRes.ok) return rootRes;
    const ancRes = pushReadableAncestors(profile, root);
    if (!ancRes.ok) return ancRes;
  }

  if (role === 'git-discovery-git-only') {
    pushLine(profile, '(allow process-fork)');
    const devRoots: string[] = [GIT_DEVELOPER_DIR];
    if (config.gitDeveloperDirResolved !== undefined && config.gitDeveloperDirResolved !== GIT_DEVELOPER_DIR) {
      const check = validateSandboxPath(config.gitDeveloperDirResolved);
      if (!check.ok) return check;
      devRoots.push(config.gitDeveloperDirResolved);
    }
    for (let i: Int32 = 0; i < (devRoots.length | 0); i = (i + 1) | 0) {
      const root = devRoots[i];
      const gitBinRes = pushLiteralRule(profile, 'allow process-exec', joinPosix(root, 'usr/bin/git'));
      if (!gitBinRes.ok) return gitBinRes;
      const gitCoreRes = pushSubpathRule(profile, 'allow process-exec', joinPosix(root, 'usr/libexec/git-core'));
      if (!gitCoreRes.ok) return gitCoreRes;
    }
  } else {
    pushLine(profile, '(allow process-fork)');
    pushLine(profile, PROCESS_STATUS_EXEC);
  }

  pushLine(profile, '(allow file-map-executable)');
  pushLine(profile, '(allow sysctl-read)');
  pushLine(profile, '(allow pseudo-tty)');
  pushLine(profile, '(allow process-info* (target same-sandbox))');
  pushLine(profile, '(allow signal (target same-sandbox))');
  pushLine(profile, '(allow mach-priv-task-port (target same-sandbox))');
  pushLine(profile, '(allow mach-lookup (global-name "com.apple.FSEvents"))');
  pushLine(profile, '(allow mach-lookup (global-name "com.apple.system.opendirectoryd.libinfo"))');
  pushLine(profile, '(allow ipc-posix-shm-write-create ipc-posix-shm-write-unlink (ipc-posix-name-prefix "/ctm-"))');

  for (let i: Int32 = 0; i < (policy.sockets.length | 0); i = (i + 1) | 0) {
    const escaped = sbplPath(policy.sockets[i]);
    if (!escaped.ok) return escaped;
    pushLine(profile, `(allow network-outbound (remote unix-socket (path-literal "${escaped.value}")))`);
  }

  pushLine(profile, '(allow network-bind network-inbound (local tcp "localhost:*"))');

  const runtimeLink = sandboxRuntimeLink(config.workspaceMount, config.mode);
  const privateRuntimeLink = `/private${runtimeLink}`;
  const socketTrees: string[] = [];
  if (config.mode === 'read-write') {
    socketTrees.push(config.workspaceMount);
  }
  socketTrees.push(config.execTempDir);
  socketTrees.push(runtimeLink);
  socketTrees.push(privateRuntimeLink);
  for (let i: Int32 = 0; i < (socketTrees.length | 0); i = (i + 1) | 0) {
    const escaped = sbplPath(socketTrees[i]);
    if (!escaped.ok) return escaped;
    pushLine(
      profile,
      `(allow network-bind network-inbound network-outbound (local unix-socket (path-prefix "${escaped.value}/")) (remote unix-socket (path-prefix "${escaped.value}/")))`,
    );
  }

  if (scratch) {
    pushLine(
      profile,
      `(allow network-bind network-inbound network-outbound (local unix-socket (path-prefix (string-append (param "${SCRATCH_DIR_PARAM}") "/"))) (remote unix-socket (path-prefix (string-append (param "${SCRATCH_DIR_PARAM}") "/"))))`,
    );
  }

  if (config.grants.loopbackAny) {
    pushLine(profile, '(allow network-outbound (remote tcp "localhost:*"))');
  } else {
    const blocks = heldPortBlocks(config);
    for (let i: Int32 = 0; i < (blocks.length | 0); i = (i + 1) | 0) {
      const block = blocks[i];
      const end: Int32 = portBlockLast(block);
      for (let port: Int32 = block.base | 0; port <= end; port = (port + 1) | 0) {
        pushLine(profile, `(allow network-outbound (remote tcp "localhost:${String(port)}"))`);
      }
    }
  }

  if (!isGitRole && config.installedCowshedBinary !== undefined) {
    if (config.installedCowshedStableLink !== undefined) {
      const stableMeta = pushMetadataAncestors(profile, config.installedCowshedStableLink, false);
      if (!stableMeta.ok) return stableMeta;
    }
    const instMeta = pushMetadataAncestors(profile, config.installedCowshedBinary, false);
    if (!instMeta.ok) return instMeta;
    const instRead = pushLiteralRule(profile, 'allow file-read*', config.installedCowshedBinary);
    if (!instRead.ok) return instRead;
  }

  for (let i: Int32 = 0; i < (policy.readGrants.length | 0); i = (i + 1) | 0) {
    const res = pushSubpathRule(profile, 'allow file-read*', policy.readGrants[i]);
    if (!res.ok) return res;
  }
  for (let i: Int32 = 0; i < (policy.writeGrants.length | 0); i = (i + 1) | 0) {
    const res = pushSubpathRule(profile, 'allow file-read* file-write*', policy.writeGrants[i]);
    if (!res.ok) return res;
  }

  // ── Layer 2: Volume-wide CoWShed & mount-root denies ──────────────────────
  const cowshedDenyRes = pushSubpathRule(profile, 'deny file-read* file-write*', COWSHED_ROOT);
  if (!cowshedDenyRes.ok) return cowshedDenyRes;
  const mountRootDenyRes = pushSubpathRule(profile, 'deny file-read* file-write*', config.mountRoot);
  if (!mountRootDenyRes.ok) return mountRootDenyRes;

  // ── Layer 3: Scoped carve-backs, ancestors, workspace, execTempDir, fixtures ─
  const wsAncRes = pushReadableAncestors(profile, config.workspaceMount);
  if (!wsAncRes.ok) return wsAncRes;

  for (let i: Int32 = 0; i < (policy.readGrants.length | 0); i = (i + 1) | 0) {
    const res = pushReadableAncestors(profile, policy.readGrants[i]);
    if (!res.ok) return res;
  }
  for (let i: Int32 = 0; i < (policy.writeGrants.length | 0); i = (i + 1) | 0) {
    const res = pushReadableAncestors(profile, policy.writeGrants[i]);
    if (!res.ok) return res;
  }

  if (config.shedLinks !== undefined) {
    for (let i: Int32 = 0; i < (config.shedLinks.length | 0); i = (i + 1) | 0) {
      const link = config.shedLinks[i];
      let matched = false;
      for (let j: Int32 = 0; j < (policy.readGrants.length | 0); j = (j + 1) | 0) {
        if (pathsIntersect(link.target, policy.readGrants[j])) {
          matched = true;
          break;
        }
      }
      if (!matched) {
        for (let j: Int32 = 0; j < (policy.writeGrants.length | 0); j = (j + 1) | 0) {
          if (pathsIntersect(link.target, policy.writeGrants[j])) {
            matched = true;
            break;
          }
        }
      }
      if (matched) {
        const res = pushReadableAncestors(profile, link.link);
        if (!res.ok) return res;
      }
    }
  }

  for (let i: Int32 = 0; i < (policy.sockets.length | 0); i = (i + 1) | 0) {
    const res = pushReadableAncestors(profile, policy.sockets[i]);
    if (!res.ok) return res;
  }

  if (config.cpuPoolDirectory !== undefined) {
    const metaRes = pushMetadataAncestors(profile, config.cpuPoolDirectory, true);
    if (!metaRes.ok) return metaRes;
    const escaped = sbplPath(config.cpuPoolDirectory);
    if (!escaped.ok) return escaped;
    pushLine(profile, `(allow file-read-metadata (subpath "${escaped.value}"))`);
    pushLine(
      profile,
      `(allow file-read-data file-write-data (require-all (subpath "${escaped.value}") (vnode-type FIFO)))`,
    );
  }

  if (!isGitRole && config.buildCacheReadOnly !== undefined) {
    const metaRes = pushMetadataAncestors(profile, config.buildCacheReadOnly, true);
    if (!metaRes.ok) return metaRes;
    const subRes = pushSubpathRule(profile, 'allow file-read*', config.buildCacheReadOnly);
    if (!subRes.ok) return subRes;
  }

  if (config.sharedCaches !== undefined) {
    for (let i: Int32 = 0; i < (config.sharedCaches.length | 0); i = (i + 1) | 0) {
      const cache = config.sharedCaches[i];
      const res = pushCapabilityGrant(profile, config.home, {
        path: cache.path,
        scope: 'subtree',
        access: cache.access,
      });
      if (!res.ok) return res;
    }
  }
  if (config.capabilityGrants !== undefined) {
    for (let i: Int32 = 0; i < (config.capabilityGrants.length | 0); i = (i + 1) | 0) {
      const res = pushCapabilityGrant(profile, config.home, config.capabilityGrants[i]);
      if (!res.ok) return res;
    }
  }

  if (config.buildVolumeMount !== undefined) {
    const volParent = pathParent(config.buildVolumeMount);
    if (volParent !== null) {
      const ancRes = pushReadableAncestors(profile, volParent);
      if (!ancRes.ok) return ancRes;
    }
    const volRes = pushVolumeExactAndSubpathRule(
      profile,
      'allow file-read* file-write*',
      config.buildVolumeMount,
      config.buildVolumeMount,
    );
    if (!volRes.ok) return volRes;
  }

  const wsReadRes = pushSubpathRule(profile, 'allow file-read*', config.workspaceMount);
  if (!wsReadRes.ok) return wsReadRes;
  if (config.mode === 'read-write') {
    const wsWriteRes = pushSubpathRule(profile, 'allow file-write*', config.workspaceMount);
    if (!wsWriteRes.ok) return wsWriteRes;
  }

  const denyWriteRes = pushWorkspaceRelativeDenies(
    profile,
    config.workspaceMount,
    config.grants.denyWrite,
    'deny file-write*',
  );
  if (!denyWriteRes.ok) return denyWriteRes;
  const denyRes = pushWorkspaceRelativeDenies(
    profile,
    config.workspaceMount,
    config.grants.deny,
    'deny file-read* file-write*',
  );
  if (!denyRes.ok) return denyRes;

  const additionalDenies = config.additionalDenies ?? [];
  const policyDenies: string[] = [];
  const secretDenies: string[] = [];
  for (let i: Int32 = 0; i < (policy.hardDenies.length | 0); i = (i + 1) | 0) {
    const deny = policy.hardDenies[i];
    if (deny === COWSHED_ROOT || deny === config.mountRoot) {
      continue;
    }
    if (listContains(additionalDenies, deny)) {
      policyDenies.push(deny);
    } else {
      secretDenies.push(deny);
    }
  }

  for (let i: Int32 = 0; i < (policyDenies.length | 0); i = (i + 1) | 0) {
    const res = pushExactAndSubpathRule(profile, 'deny file-read* file-write*', policyDenies[i]);
    if (!res.ok) return res;
  }

  if (config.gitWorktreeRepository !== undefined) {
    const ancRes = pushReadableAncestors(profile, config.gitWorktreeRepository);
    if (!ancRes.ok) return ancRes;
    const repoRes = pushExactAndSubpathRule(profile, 'allow file-read* file-write*', config.gitWorktreeRepository);
    if (!repoRes.ok) return repoRes;
  }

  const tmpReadRes = pushSubpathRule(profile, 'allow file-read*', config.execTempDir);
  if (!tmpReadRes.ok) return tmpReadRes;
  const escapedTmp = sbplPath(config.execTempDir);
  if (!escapedTmp.ok) return escapedTmp;
  pushLine(profile, `(allow file-write* (subpath "${escapedTmp.value}") (literal "/dev/null"))`);
  const nullMetaRes = pushLiteralRule(profile, 'allow file-read-metadata', '/dev/null');
  if (!nullMetaRes.ok) return nullMetaRes;
  const stdinMetaRes = pushLiteralRule(profile, 'allow file-read-metadata', '/dev/stdin');
  if (!stdinMetaRes.ok) return stdinMetaRes;
  const stdoutMetaRes = pushLiteralRule(profile, 'allow file-read-metadata', '/dev/stdout');
  if (!stdoutMetaRes.ok) return stdoutMetaRes;
  const stderrMetaRes = pushLiteralRule(profile, 'allow file-read-metadata', '/dev/stderr');
  if (!stderrMetaRes.ok) return stderrMetaRes;
  const fdRes = pushSubpathRule(profile, 'allow file-read* file-write*', '/dev/fd');
  if (!fdRes.ok) return fdRes;
  const tmpAncRes = pushReadableAncestors(profile, config.execTempDir);
  if (!tmpAncRes.ok) return tmpAncRes;

  if (scratch) {
    pushLine(profile, `(deny file-read* file-write* (subpath (param "${SCRATCH_PARENT_PARAM}")))`);
    pushLine(profile, `(allow file-read* file-write* (subpath (param "${SCRATCH_DIR_PARAM}")))`);
    pushLine(profile, `(allow file-read-metadata (literal (param "${SCRATCH_PARENT_PARAM}")))`);
  }

  if (config.sharedDaemonDirectories !== undefined && config.sharedDaemonDirectories.length > 0) {
    const sharedAlias = workspaceRuntimeLink(config.workspaceMount);
    const sharedRuntime = joinPosix(config.workspaceMount, '.cowshed/run');
    for (let i: Int32 = 0; i < (config.sharedDaemonDirectories.length | 0); i = (i + 1) | 0) {
      const alias = config.sharedDaemonDirectories[i];
      const rel = stripPathPrefix(alias, sharedAlias);
      if (rel === null) continue;
      const aliasCheck = validateSandboxPath(alias);
      if (!aliasCheck.ok) return aliasCheck;
      if (rel.length === 0) {
        return err(invalidPathErr(alias, 'a shared daemon grant must name a leaf below its runtime root'));
      }
      const directory = joinPosix(sharedRuntime, rel);
      const ancRes = pushReadableAncestors(profile, directory);
      if (!ancRes.ok) return ancRes;
      const rwRes = pushSubpathRule(profile, 'allow file-read* file-write*', directory);
      if (!rwRes.ok) return rwRes;
      const canonicalAlias = `/private${alias}`;
      const sockTrees: readonly string[] = [directory, alias, canonicalAlias];
      for (let j: Int32 = 0; j < (sockTrees.length | 0); j = (j + 1) | 0) {
        const esc = sbplPath(sockTrees[j]);
        if (!esc.ok) return esc;
        pushLine(
          profile,
          `(allow network-bind network-inbound network-outbound (local unix-socket (path-prefix "${esc.value}/")) (remote unix-socket (path-prefix "${esc.value}/")))`,
        );
      }
      const m1 = pushLiteralRule(profile, 'allow file-read-metadata', sharedAlias);
      if (!m1.ok) return m1;
      const m2 = pushLiteralRule(profile, 'allow file-read-metadata', `/private${sharedAlias}`);
      if (!m2.ok) return m2;
    }
  }

  const runtimeName = pathFileName(runtimeLink);
  const tmpRoots: readonly string[] = ['/tmp', '/private/tmp'];
  for (let i: Int32 = 0; i < (tmpRoots.length | 0); i = (i + 1) | 0) {
    const tmpRoot = tmpRoots[i];
    const tmpMeta = pushLiteralRule(profile, 'allow file-read-metadata', tmpRoot);
    if (!tmpMeta.ok) return tmpMeta;
    if (runtimeName !== null) {
      const linkMeta = pushLiteralRule(profile, 'allow file-read-metadata', joinPosix(tmpRoot, runtimeName));
      if (!linkMeta.ok) return linkMeta;
    }
  }

  if (!isGitRole) {
    pushFixtureRootRules(profile);
  }

  // ── Layer 4 (TERMINAL — NOTHING MAY FOLLOW THIS LAYER) ────────────────────
  for (let i: Int32 = 0; i < (secretDenies.length | 0); i = (i + 1) | 0) {
    const res = pushExactAndSubpathRule(profile, 'deny file-read* file-write*', secretDenies[i]);
    if (!res.ok) return res;
  }

  for (let i: Int32 = 0; i < (PROTECTED_WORKSPACE_METADATA_FILES.length | 0); i = (i + 1) | 0) {
    const res = pushLiteralRule(
      profile,
      'deny file-write*',
      joinPosix(config.workspaceMount, PROTECTED_WORKSPACE_METADATA_FILES[i]),
    );
    if (!res.ok) return res;
  }
  const shellHostRes = pushExactAndSubpathRule(
    profile,
    'deny file-write*',
    joinPosix(config.workspaceMount, SHELL_HOST_DIRECTORY),
  );
  if (!shellHostRes.ok) return shellHostRes;

  const workspaceMetadata = joinPosix(config.workspaceMount, '.cowshed');
  const jobArtifacts = joinPosix(workspaceMetadata, 'job');
  if (role === 'trusted-supervisor') {
    const supRes = pushExactAndSubpathRule(profile, 'allow file-write*', jobArtifacts);
    if (!supRes.ok) return supRes;
  } else {
    const metaNarrowRes = pushLiteralRule(profile, 'deny file-write-create file-write-unlink', workspaceMetadata);
    if (!metaNarrowRes.ok) return metaNarrowRes;
    const jobNarrowRes = pushExactAndSubpathRule(profile, 'deny file-write*', jobArtifacts);
    if (!jobNarrowRes.ok) return jobNarrowRes;
    const toolRoot =
      config.mode === 'read-only' ? joinPosix(config.execTempDir, 'tools') : joinPosix(workspaceMetadata, 'tools');
    const toolNarrowRes = pushExactAndSubpathRule(profile, 'deny file-write*', toolRoot);
    if (!toolNarrowRes.ok) return toolNarrowRes;
  }

  return ok({
    text: profile.text,
    buildVolume: config.buildVolumeMount ?? null,
    scratch,
  });
}

/** Validate `SandboxConfig` and render its deterministic 4-layer macOS SBPL profile. */
export function renderSeatbeltProfile(
  config: SandboxConfig,
  role: SandboxProfileRole = 'executed-child',
  options?: SeatbeltRenderOptions,
): Result<SeatbeltProfile, SandboxError> {
  const policyRes = buildProfilePolicy(config, role);
  if (!policyRes.ok) return policyRes;
  return renderSeatbeltPolicy(policyRes.value, options);
}
