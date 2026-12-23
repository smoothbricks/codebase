// Pure ProfilePolicy -> Linux Landlock + mount-namespace JSON Profile compiler.
// Mirrors `cowshed-core/src/sandbox/linux.rs` and `cowshed-core/src/sandbox/linux/profile.rs`.
// 100% pure static-tier STS, zero Node I/O, zero throws, zero Map/Set.

import type { Acyclic, CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
import {
  COWSHED_ROOT,
  dedupeSortedPaths,
  invalidPathErr,
  joinPosix,
  pathStartsWith,
  stripPathPrefix,
  validateSandboxPath,
  workspaceRuntimeLink,
} from '../paths_and_denies.js';
import {
  buildProfilePolicy,
  type GrantAccess,
  grantIntersectsDenyErr,
  type ProfilePolicy,
  type SandboxConfig,
  type SandboxError,
  type SandboxProfileRole,
} from '../policy.js';
import { compareStringsUtf8, err, ok, type Result } from '../result.js';

export const LINUX_SANDBOX_BUILD_ID = 'sts0000000000001';

export const LINUX_SYSTEM_ROOTS: readonly string[] = [
  '/bin',
  '/etc',
  '/lib',
  '/lib32',
  '/lib64',
  '/nix/store',
  '/opt',
  '/proc',
  '/sbin',
  '/sys',
  '/usr',
];

export const LINUX_GIT_ROOTS: readonly string[] = [
  '/bin',
  '/lib',
  '/lib32',
  '/lib64',
  '/nix/store',
  '/opt',
  '/sbin',
  '/usr',
];

export const LINUX_READ_DEVICES: readonly string[] = ['/dev/random', '/dev/urandom', '/dev/zero'];
export const LINUX_CONTROL_DEVICES: readonly string[] = ['/dev/null', '/dev/ptmx', '/dev/tty'];
export const LINUX_TERMINALS_ROOT = '/dev/pts';

export type LinuxAccess = 'read' | 'read-dir' | 'read-write' | 'files' | 'device';
export type LinuxScope = 'subtree' | 'literal';
export type LinuxExecAuthority = 'follows-read' | 'launched-program';

export interface LinuxRule extends Acyclic {
  readonly path: string;
  readonly scope: LinuxScope;
  readonly access: LinuxAccess;
}

export interface LinuxProfile extends Acyclic {
  readonly build: string;
  readonly exec: LinuxExecAuthority;
  readonly rules: readonly LinuxRule[];
  readonly build_volume: boolean;
  readonly scratch_dir: boolean;
  readonly masks: readonly string[];
  readonly deny: readonly string[];
  readonly deny_write: readonly string[];
  readonly sockets: readonly string[];
  readonly gateway: string | null;
}

export interface LinuxCompileOptions extends Acyclic {
  readonly scratch?: boolean;
  readonly buildId?: string;
  readonly gatewaySocket?: string | null;
}

/**
 * Return `paths` sorted, deduplicated, and stripped of any path that lies beneath an earlier kept ancestor.
 */
/** @checkfree */
export function outermostPaths(paths: readonly string[]): CheckFree<readonly string[]> {
  const sorted = dedupeSortedPaths(paths);
  const n: Int32 = sorted.length | 0;
  if (n === 0) return [];
  if (sorted[0] === '/') return ['/'];
  const kept: string[] = [];
  for (let i: Int32 = 0; i < n; i = (i + 1) | 0) {
    const candidate = sorted[i];
    const candLen: Int32 = candidate.length | 0;
    const candLead: Int32 = candLen > 1 ? candidate.charCodeAt(1) | 0 : -1;
    let covered = false;
    for (let j: Int32 = (kept.length - 1) | 0; j >= 0; j = (j - 1) | 0) {
      const anc = kept[j];
      const ancLen: Int32 = anc.length | 0;
      const ancLead: Int32 = ancLen > 1 ? anc.charCodeAt(1) | 0 : -1;
      if (ancLead < candLead) {
        break;
      }
      if (ancLen < candLen && pathStartsWith(candidate, anc)) {
        covered = true;
        break;
      }
    }
    if (!covered) {
      kept.push(candidate);
    }
  }
  return kept;
}

/** @checkfree */
function listContains(items: readonly string[], needle: string): CheckFree<Steady<boolean>> {
  for (let i: Int32 = 0; i < (items.length | 0); i = (i + 1) | 0) {
    if (items[i] === needle) return true;
  }
  return false;
}

/**
 * Union-only Landlock rule collector:
 * - Drops a rule covered by any active deny (`pathStartsWith(path, deny)`).
 * - Refuses `GrantIntersectsDeny` if a `subtree` grant would enclose a deny (`pathStartsWith(deny, path)`).
 */
export class LinuxRules {
  readonly items: LinuxRule[] = [];

  /** @checkfree */
  admit(
    path: string,
    scope: LinuxScope,
    access: LinuxAccess,
    denies: readonly string[],
  ): CheckFree<Result<true, SandboxError>> {
    for (let i: Int32 = 0; i < (denies.length | 0); i = (i + 1) | 0) {
      if (pathStartsWith(path, denies[i])) {
        return ok(true);
      }
    }
    if (scope === 'subtree') {
      for (let i: Int32 = 0; i < (denies.length | 0); i = (i + 1) | 0) {
        if (pathStartsWith(denies[i], path)) {
          return err(grantIntersectsDenyErr(path, denies[i]));
        }
      }
    }
    this.items.push({ path, scope, access });
    return ok(true);
  }
}

/** @checkfree */
function mapGrantAccess(access: GrantAccess): NoThrow<CheckFree<Steady<LinuxAccess | null>>> {
  if (access === 'read-metadata') return null;
  if (access === 'read') return 'read';
  return 'read-write';
}

const RULE_SHELL_GAPS = new Int32Array([701, 301, 132, 57, 23, 10, 4, 1]);

/** @checkfree */
function compareLinuxRules(a: LinuxRule, b: LinuxRule): CheckFree<Steady<Int32>> {
  const pc = compareStringsUtf8(a.path, b.path);
  if (pc !== 0) return pc;
  const sc = compareStringsUtf8(a.scope, b.scope);
  if (sc !== 0) return sc;
  return compareStringsUtf8(a.access, b.access);
}

/** @checkfree */
function sortLinuxRulesInPlace(items: LinuxRule[]): CheckFree<Steady<void>> {
  const n: Int32 = items.length | 0;
  if (n <= 1) return;
  for (let gi: Int32 = 0; gi < 8; gi = (gi + 1) | 0) {
    const gap: Int32 = RULE_SHELL_GAPS[gi] | 0;
    if (gap >= n) continue;
    for (let i: Int32 = gap; i < n; i = (i + 1) | 0) {
      const temp = items[i];
      let j: Int32 = i;
      while (j >= gap && compareLinuxRules(items[(j - gap) | 0], temp) > 0) {
        items[j] = items[(j - gap) | 0];
        j = (j - gap) | 0;
      }
      items[j] = temp;
    }
  }
}

/** @checkfree */
function dedupeSortedRules(rules: readonly LinuxRule[]): CheckFree<readonly LinuxRule[]> {
  const count: Int32 = rules.length | 0;
  if (count === 0) return [];
  if (count === 1) return [rules[0]];
  const sorted: LinuxRule[] = [];
  for (let i: Int32 = 0; i < count; i = (i + 1) | 0) {
    sorted.push(rules[i]);
  }
  sortLinuxRulesInPlace(sorted);
  const out: LinuxRule[] = [sorted[0]];
  for (let i: Int32 = 1; i < count; i = (i + 1) | 0) {
    const cur = sorted[i];
    const prev = out[(out.length - 1) | 0];
    if (cur.path !== prev.path || cur.scope !== prev.scope || cur.access !== prev.access) {
      out.push(cur);
    }
  }
  return out;
}

/**
 * Compile a validated `ProfilePolicy` into its union-only Linux Landlock + mount-namespace `LinuxProfile`.
 */
/** @checkfree */
export function compileLinuxPolicy(
  policy: ProfilePolicy,
  options?: LinuxCompileOptions,
): CheckFree<Result<LinuxProfile, SandboxError>> {
  const config = policy.config;
  const isGit = policy.role === 'git-discovery' || policy.role === 'git-discovery-git-only';
  const scratch = options?.scratch === true;

  const rawDeny: string[] = [];
  for (let i: Int32 = 0; i < (config.grants.deny.length | 0); i = (i + 1) | 0) {
    rawDeny.push(joinPosix(config.workspaceMount, config.grants.deny[i]));
  }
  const denyPaths = outermostPaths(rawDeny);

  const rawDenyWrite: string[] = [];
  for (let i: Int32 = 0; i < (config.grants.denyWrite.length | 0); i = (i + 1) | 0) {
    const full = joinPosix(config.workspaceMount, config.grants.denyWrite[i]);
    let coveredByDeny = false;
    for (let j: Int32 = 0; j < (denyPaths.length | 0); j = (j + 1) | 0) {
      if (pathStartsWith(full, denyPaths[j])) {
        coveredByDeny = true;
        break;
      }
    }
    if (!coveredByDeny) {
      rawDenyWrite.push(full);
    }
  }
  const denyWritePaths = outermostPaths(rawDenyWrite);

  const everyDeny = policy.hardDenies;
  const additionalDenies = config.additionalDenies ?? [];
  const policyAndSecrets: string[] = [];
  const secrets: string[] = [];
  for (let i: Int32 = 0; i < (everyDeny.length | 0); i = (i + 1) | 0) {
    const d = everyDeny[i];
    if (d === COWSHED_ROOT || d === config.mountRoot) {
      continue;
    }
    policyAndSecrets.push(d);
    if (!listContains(additionalDenies, d)) {
      secrets.push(d);
    }
  }

  const rules = new LinuxRules();

  if (!isGit && config.nixCapabilityActive === true) {
    rules.items.push({ path: '/', scope: 'subtree', access: 'read-dir' });
  }

  const systemRoots = isGit ? LINUX_GIT_ROOTS : LINUX_SYSTEM_ROOTS;
  for (let i: Int32 = 0; i < (systemRoots.length | 0); i = (i + 1) | 0) {
    const res = rules.admit(systemRoots[i], 'subtree', 'read', everyDeny);
    if (!res.ok) return res;
  }

  if (!isGit && config.installedCowshedStableLink !== undefined) {
    const res = rules.admit(config.installedCowshedStableLink, 'literal', 'read', everyDeny);
    if (!res.ok) return res;
  }

  for (let i: Int32 = 0; i < (policy.readGrants.length | 0); i = (i + 1) | 0) {
    const res = rules.admit(policy.readGrants[i], 'subtree', 'read', everyDeny);
    if (!res.ok) return res;
  }
  for (let i: Int32 = 0; i < (policy.writeGrants.length | 0); i = (i + 1) | 0) {
    const res = rules.admit(policy.writeGrants[i], 'subtree', 'read-write', everyDeny);
    if (!res.ok) return res;
  }

  if (config.cpuPoolDirectory !== undefined) {
    const res = rules.admit(config.cpuPoolDirectory, 'subtree', 'files', policyAndSecrets);
    if (!res.ok) return res;
  }
  if (!isGit && config.buildCacheReadOnly !== undefined) {
    const res = rules.admit(config.buildCacheReadOnly, 'subtree', 'read', policyAndSecrets);
    if (!res.ok) return res;
  }
  if (config.sharedCaches !== undefined) {
    for (let i: Int32 = 0; i < (config.sharedCaches.length | 0); i = (i + 1) | 0) {
      const cache = config.sharedCaches[i];
      const access = mapGrantAccess(cache.access);
      if (access !== null) {
        const res = rules.admit(cache.path, 'subtree', access, policyAndSecrets);
        if (!res.ok) return res;
      }
    }
  }
  if (config.capabilityGrants !== undefined) {
    for (let i: Int32 = 0; i < (config.capabilityGrants.length | 0); i = (i + 1) | 0) {
      const grant = config.capabilityGrants[i];
      const access = mapGrantAccess(grant.access);
      if (access !== null) {
        const res = rules.admit(grant.path, grant.scope, access, policyAndSecrets);
        if (!res.ok) return res;
      }
    }
  }

  const wsAccess: LinuxAccess = config.mode === 'read-only' ? 'read' : 'read-write';
  const wsRes = rules.admit(config.workspaceMount, 'subtree', wsAccess, policyAndSecrets);
  if (!wsRes.ok) return wsRes;

  if (config.gitWorktreeRepository !== undefined) {
    const res = rules.admit(config.gitWorktreeRepository, 'subtree', 'read-write', secrets);
    if (!res.ok) return res;
  }

  const tmpRes = rules.admit(config.execTempDir, 'subtree', 'read-write', secrets);
  if (!tmpRes.ok) return tmpRes;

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
      const res = rules.admit(joinPosix(sharedRuntime, rel), 'subtree', 'read-write', secrets);
      if (!res.ok) return res;
    }
  }

  for (let i: Int32 = 0; i < (LINUX_READ_DEVICES.length | 0); i = (i + 1) | 0) {
    const res = rules.admit(LINUX_READ_DEVICES[i], 'literal', 'read', secrets);
    if (!res.ok) return res;
  }
  for (let i: Int32 = 0; i < (LINUX_CONTROL_DEVICES.length | 0); i = (i + 1) | 0) {
    const res = rules.admit(LINUX_CONTROL_DEVICES[i], 'literal', 'device', secrets);
    if (!res.ok) return res;
  }
  const termRes = rules.admit(LINUX_TERMINALS_ROOT, 'subtree', 'device', secrets);
  if (!termRes.ok) return termRes;

  const sortedRules = dedupeSortedRules(rules.items);
  const masks: string[] = [];
  if (config.storeRoot !== undefined) {
    masks.push(joinPosix(config.storeRoot, 'run'));
  }

  return ok({
    build: options?.buildId ?? LINUX_SANDBOX_BUILD_ID,
    exec: policy.role === 'git-discovery-git-only' ? 'launched-program' : 'follows-read',
    rules: sortedRules,
    build_volume: config.buildVolumeMount !== undefined,
    scratch_dir: scratch,
    masks,
    deny: denyPaths,
    deny_write: denyWritePaths,
    sockets: policy.sockets,
    gateway: options?.gatewaySocket ?? null,
  });
}

/** Validate `SandboxConfig` and compile its Linux Landlock + mount-namespace `LinuxProfile`. */
/** @checkfree */
export function compileLinuxProfile(
  config: SandboxConfig,
  role: SandboxProfileRole = 'executed-child',
  options?: LinuxCompileOptions,
): CheckFree<Result<LinuxProfile, SandboxError>> {
  const policyRes = buildProfilePolicy(config, role);
  if (!policyRes.ok) return policyRes;
  return compileLinuxPolicy(policyRes.value, options);
}
