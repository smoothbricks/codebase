// CoWShed sandbox policy types and fail-closed validation (`validateSandboxConfig`).
// Mirrors `cowshed-core/src/sandbox.rs`.
// 100% pure static-tier STS, zero Node I/O, zero throws, zero Map/Set.

import type { Acyclic, CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
import {
  controllerStatePaths,
  COWSHED_ROOT,
  dedupeSortedPaths,
  hardDenies,
  invalidPathErr,
  type InvalidPathError,
  pathsIntersect,
  pathStartsWith,
  validateRelativeDenyPath,
  validateSandboxPath,
} from './paths_and_denies.js';
import { type InvalidPortBlockError, isPortBlock, type PortBlock } from './port_block.js';
import { err, ok, type Result } from './result.js';

export type RunSandboxMode = 'read-only' | 'read-write';

export type SandboxProfileRole = 'trusted-supervisor' | 'executed-child' | 'git-discovery' | 'git-discovery-git-only';

export type GrantAccess = 'read-metadata' | 'read' | 'read-write';

export type GrantScope = 'literal' | 'subtree';

export interface CapabilityGrant extends Acyclic {
  readonly path: string;
  readonly scope: GrantScope;
  readonly access: GrantAccess;
}

export interface SharedCacheGrant extends Acyclic {
  readonly path: string;
  readonly access: GrantAccess;
}

export interface EgressGrant extends Acyclic {
  readonly host: string;
  readonly ports: readonly number[];
}

export interface ShedLink extends Acyclic {
  readonly link: string;
  readonly target: string;
}

export interface SandboxGrants extends Acyclic {
  readonly read: readonly string[];
  readonly write: readonly string[];
  /** Workspace-relative paths no job may write. */
  readonly denyWrite: readonly string[];
  /** Workspace-relative paths no job may read or write. */
  readonly deny: readonly string[];
  /** Host egress grants (enforced by gateway, not Seatbelt/Landlock). */
  readonly egress: readonly EgressGrant[];
  /** Outbound loopback TCP to every port instead of only held port blocks. */
  readonly loopbackAny: boolean;
}

export interface SandboxConfig extends Acyclic {
  readonly home: string;
  /** Host-configured root containing every project workspace mount tree. */
  readonly mountRoot: string;
  readonly workspaceMount: string;
  readonly execTempDir: string;
  readonly storeRoot?: string;
  readonly portBlock?: PortBlock;
  readonly retainedPortBlocks?: readonly PortBlock[];
  readonly mode: RunSandboxMode;
  readonly grants: SandboxGrants;
  readonly allowedUnixSockets?: readonly string[];
  readonly additionalDenies?: readonly string[];
  readonly shedLinks?: readonly ShedLink[];
  readonly cpuPoolDirectory?: string;
  readonly gitWorktreeRepository?: string;
  readonly mainMount?: string;
  readonly buildVolumeMount?: string;
  readonly buildCacheReadOnly?: string;
  readonly installedCowshedBinary?: string;
  readonly installedCowshedStableLink?: string;
  readonly capabilityGrants?: readonly CapabilityGrant[];
  readonly sharedCaches?: readonly SharedCacheGrant[];
  readonly sharedDaemonDirectories?: readonly string[];
  readonly nixCapabilityActive?: boolean;
  readonly gitDeveloperDirResolved?: string;
}

export interface GrantIntersectsDenyError extends Acyclic {
  readonly code: 'GrantIntersectsDeny';
  readonly grant: string;
  readonly deny: string;
  readonly message: string;
}

export interface UnsafeLoaderPathError extends Acyclic {
  readonly code: 'UnsafeLoaderPath';
  readonly path: string;
  readonly message: string;
}

export type SandboxError = InvalidPortBlockError | InvalidPathError | GrantIntersectsDenyError | UnsafeLoaderPathError;

/** @checkfree */
export function grantIntersectsDenyErr(grant: string, deny: string): CheckFree<GrantIntersectsDenyError> {
  return {
    code: 'GrantIntersectsDeny',
    grant,
    deny,
    message: `grant ${grant} intersects protected path ${deny}`,
  };
}

/** Validated and normalized policy consumed by both the macOS SBPL and Linux Landlock compilers. */
export interface ProfilePolicy extends Acyclic {
  readonly config: SandboxConfig;
  readonly role: SandboxProfileRole;
  readonly hardDenies: readonly string[];
  readonly readGrants: readonly string[];
  readonly writeGrants: readonly string[];
  readonly sockets: readonly string[];
}

/** @checkfree */
export function createEmptyGrants(loopbackAny = false): NoThrow<CheckFree<SandboxGrants>> {
  return {
    read: [],
    write: [],
    denyWrite: [],
    deny: [],
    egress: [],
    loopbackAny,
  };
}

/** Current port block (if any) followed by every retained port block. */
/** @checkfree */
export function heldPortBlocks(config: SandboxConfig): CheckFree<readonly PortBlock[]> {
  const out: PortBlock[] = [];
  if (config.portBlock !== undefined) {
    out.push(config.portBlock);
  }
  if (config.retainedPortBlocks !== undefined) {
    const retained = config.retainedPortBlocks;
    for (let i: Int32 = 0; i < (retained.length | 0); i = (i + 1) | 0) {
      out.push(retained[i]);
    }
  }
  return out;
}

/** @checkfree */
function validateAndNormalizePaths(paths: readonly string[]): CheckFree<Result<readonly string[], InvalidPathError>> {
  for (let i: Int32 = 0; i < (paths.length | 0); i = (i + 1) | 0) {
    const check = validateSandboxPath(paths[i]);
    if (!check.ok) return check;
  }
  return ok(dedupeSortedPaths(paths));
}

/** @checkfree */
function listContains(items: readonly string[], needle: string): CheckFree<Steady<boolean>> {
  for (let i: Int32 = 0; i < (items.length | 0); i = (i + 1) | 0) {
    if (items[i] === needle) return true;
  }
  return false;
}

/**
 * Validate every path, port block, workspace-relative deny, and grant/deny intersection boundary
 * fail-closed, returning the normalized `ProfilePolicy`.
 */
/** @checkfree */
export function buildProfilePolicy(
  config: SandboxConfig,
  role: SandboxProfileRole = 'executed-child',
): CheckFree<Result<ProfilePolicy, SandboxError>> {
  const homeCheck = validateSandboxPath(config.home);
  if (!homeCheck.ok) return homeCheck;
  const mountRootCheck = validateSandboxPath(config.mountRoot);
  if (!mountRootCheck.ok) return mountRootCheck;
  const wsCheck = validateSandboxPath(config.workspaceMount);
  if (!wsCheck.ok) return wsCheck;
  const tmpCheck = validateSandboxPath(config.execTempDir);
  if (!tmpCheck.ok) return tmpCheck;

  if (config.storeRoot !== undefined) {
    const storeCheck = validateSandboxPath(config.storeRoot);
    if (!storeCheck.ok) return storeCheck;
  }
  if (config.mainMount !== undefined) {
    const mainCheck = validateSandboxPath(config.mainMount);
    if (!mainCheck.ok) return mainCheck;
  }
  if (config.gitWorktreeRepository !== undefined) {
    const repoCheck = validateSandboxPath(config.gitWorktreeRepository);
    if (!repoCheck.ok) return repoCheck;
  }
  if (config.cpuPoolDirectory !== undefined) {
    const poolCheck = validateSandboxPath(config.cpuPoolDirectory);
    if (!poolCheck.ok) return poolCheck;
  }
  if (config.installedCowshedBinary !== undefined) {
    const binCheck = validateSandboxPath(config.installedCowshedBinary);
    if (!binCheck.ok) return binCheck;
  }
  if (config.installedCowshedStableLink !== undefined) {
    const linkCheck = validateSandboxPath(config.installedCowshedStableLink);
    if (!linkCheck.ok) return linkCheck;
  }

  const blocks = heldPortBlocks(config);
  for (let i: Int32 = 0; i < (blocks.length | 0); i = (i + 1) | 0) {
    const block = blocks[i];
    if (!isPortBlock(block.base, block.size)) {
      return err({
        code: 'InvalidPortBlock',
        base: block.base | 0,
        size: block.size | 0,
        message: `invalid macOS port block at ${String(block.base)} with size ${String(block.size)}; a block is a power-of-two number of ports, at least 2, with its base aligned to its size`,
      });
    }
  }

  if (config.buildVolumeMount !== undefined) {
    const volCheck = validateSandboxPath(config.buildVolumeMount);
    if (!volCheck.ok) return volCheck;
    if (pathsIntersect(config.buildVolumeMount, config.workspaceMount)) {
      return err(invalidPathErr(config.buildVolumeMount, 'a build volume must be outside the source workspace'));
    }
  }
  if (config.buildCacheReadOnly !== undefined) {
    const cacheCheck = validateSandboxPath(config.buildCacheReadOnly);
    if (!cacheCheck.ok) return cacheCheck;
    if (pathsIntersect(config.buildCacheReadOnly, config.workspaceMount)) {
      return err(
        invalidPathErr(config.buildCacheReadOnly, 'a read-only build cache must be outside the source workspace'),
      );
    }
    if (config.storeRoot !== undefined && pathsIntersect(config.buildCacheReadOnly, config.storeRoot)) {
      return err(grantIntersectsDenyErr(config.buildCacheReadOnly, config.storeRoot));
    }
  }

  const additionalDenies = config.additionalDenies ?? [];
  const hardDeniesRes = hardDenies(config.home, config.mountRoot, additionalDenies);
  if (!hardDeniesRes.ok) return hardDeniesRes;
  const denies = hardDeniesRes.value;

  if (config.buildVolumeMount !== undefined) {
    for (let i: Int32 = 0; i < (denies.length | 0); i = (i + 1) | 0) {
      const boundary = denies[i];
      const isStoreOrMount = boundary === COWSHED_ROOT || boundary === config.mountRoot;
      if (
        (!isStoreOrMount || listContains(additionalDenies, boundary)) &&
        pathsIntersect(config.buildVolumeMount, boundary)
      ) {
        return err(grantIntersectsDenyErr(config.buildVolumeMount, boundary));
      }
    }
  }
  if (config.buildCacheReadOnly !== undefined) {
    for (let i: Int32 = 0; i < (denies.length | 0); i = (i + 1) | 0) {
      const boundary = denies[i];
      if (pathsIntersect(config.buildCacheReadOnly, boundary)) {
        return err(grantIntersectsDenyErr(config.buildCacheReadOnly, boundary));
      }
    }
  }

  const readGrantsRes = validateAndNormalizePaths(config.grants.read);
  if (!readGrantsRes.ok) return readGrantsRes;
  const writeGrantsRes = validateAndNormalizePaths(config.grants.write);
  if (!writeGrantsRes.ok) return writeGrantsRes;
  const socketsRes = validateAndNormalizePaths(config.allowedUnixSockets ?? []);
  if (!socketsRes.ok) return socketsRes;

  for (let i: Int32 = 0; i < (config.grants.denyWrite.length | 0); i = (i + 1) | 0) {
    const check = validateRelativeDenyPath(config.grants.denyWrite[i]);
    if (!check.ok) return check;
  }
  for (let i: Int32 = 0; i < (config.grants.deny.length | 0); i = (i + 1) | 0) {
    const check = validateRelativeDenyPath(config.grants.deny[i]);
    if (!check.ok) return check;
  }

  if (config.shedLinks !== undefined) {
    for (let i: Int32 = 0; i < (config.shedLinks.length | 0); i = (i + 1) | 0) {
      const linkCheck = validateSandboxPath(config.shedLinks[i].link);
      if (!linkCheck.ok) return linkCheck;
      const targetCheck = validateSandboxPath(config.shedLinks[i].target);
      if (!targetCheck.ok) return targetCheck;
    }
  }

  const readGrants = readGrantsRes.value;
  for (let i: Int32 = 0; i < (readGrants.length | 0); i = (i + 1) | 0) {
    const grant = readGrants[i];
    for (let j: Int32 = 0; j < (denies.length | 0); j = (j + 1) | 0) {
      if (pathsIntersect(grant, denies[j])) {
        return err(grantIntersectsDenyErr(grant, denies[j]));
      }
    }
  }
  const writeGrants = writeGrantsRes.value;
  for (let i: Int32 = 0; i < (writeGrants.length | 0); i = (i + 1) | 0) {
    const grant = writeGrants[i];
    for (let j: Int32 = 0; j < (denies.length | 0); j = (j + 1) | 0) {
      if (pathsIntersect(grant, denies[j])) {
        return err(grantIntersectsDenyErr(grant, denies[j]));
      }
    }
  }

  const capGrants = config.capabilityGrants ?? [];
  for (let i: Int32 = 0; i < (capGrants.length | 0); i = (i + 1) | 0) {
    const grant = capGrants[i];
    const check = validateSandboxPath(grant.path);
    if (!check.ok) return check;
    if (grant.path === config.home) {
      return err(invalidPathErr(grant.path, 'a capability grant beneath HOME must be strictly beneath it'));
    }
    for (let j: Int32 = 0; j < (denies.length | 0); j = (j + 1) | 0) {
      if (pathStartsWith(grant.path, denies[j])) {
        return err(grantIntersectsDenyErr(grant.path, denies[j]));
      }
    }
  }

  const sharedCaches = config.sharedCaches ?? [];
  const ctrlState = controllerStatePaths(config.home);
  for (let i: Int32 = 0; i < (sharedCaches.length | 0); i = (i + 1) | 0) {
    const cache = sharedCaches[i];
    const check = validateSandboxPath(cache.path);
    if (!check.ok) return check;
    if (cache.path === config.home || !pathStartsWith(cache.path, config.home)) {
      return err(invalidPathErr(cache.path, 'a shared cache must lie strictly beneath HOME'));
    }
    for (let j: Int32 = 0; j < (denies.length | 0); j = (j + 1) | 0) {
      if (pathsIntersect(cache.path, denies[j])) {
        return err(grantIntersectsDenyErr(cache.path, denies[j]));
      }
    }
    for (let j: Int32 = 0; j < (ctrlState.length | 0); j = (j + 1) | 0) {
      if (pathsIntersect(cache.path, ctrlState[j])) {
        return err(grantIntersectsDenyErr(cache.path, ctrlState[j]));
      }
    }
  }

  return ok({
    config,
    role,
    hardDenies: denies,
    readGrants,
    writeGrants,
    sockets: socketsRes.value,
  });
}

/** Validate `SandboxConfig` for an executed child (fail-closed). */
/** @checkfree */
export function validateSandboxConfig(config: SandboxConfig): CheckFree<Result<ProfilePolicy, SandboxError>> {
  return buildProfilePolicy(config, 'executed-child');
}
