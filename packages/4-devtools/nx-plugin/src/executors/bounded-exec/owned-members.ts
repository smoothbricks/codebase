import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { childPids, processGroups, startedUs } from '@smoothbricks/procinfo';

/**
 * Process membership and birth-identity inspection for `peak-waiter.ts` (`specs/cowshed/11_shell.md`,
 * "Process identity and signal ownership").
 *
 * Never treats an unavailable or unreadable kernel membership query as an empty process set on ANY
 * platform (Darwin or Linux): fails closed so the owning `cpu-pool` taints conflicting locks instead
 * of releasing them while descendants may survive. Tracks each discovered process's immutable kernel
 * birth timestamp (`startedUs`), re-checks previously observed `knownBirths` even after the root
 * leader exits, and verifies birth identity immediately before signalling so PID reuse cannot hit
 * an unrelated process.
 */

export interface OwnedMemberProbes {
  readonly platform: NodeJS.Platform;
  readonly groupPids: ((pgid: number) => number[]) | null;
  readonly childPids: (pid: number) => number[];
  readonly startedUs: (pid: number) => number | null;
}

/**
 * Enumerate every live process whose kernel `pgrp` matches `pgid` by reading `<procRoot>/<pid>/stat`
 * on Linux (where `@smoothbricks/procinfo` does not expose `processGroups`). Ignores transient
 * `ENOENT`/`ESRCH` as individual processes exit during the scan, and throws on unreadable `procRoot`
 * so callers fail closed.
 */
export function readLinuxProcGroupPids(pgid: number, procRoot = '/proc'): number[] {
  const entries = readdirSync(procRoot);
  const members: number[] = [];
  for (const name of entries) {
    if (!/^\d+$/.test(name)) continue;
    const pid = Number(name);
    if (!Number.isSafeInteger(pid) || pid <= 0) continue;
    let statText: string;
    try {
      statText = readFileSync(join(procRoot, name, 'stat'), 'utf8');
    } catch (error) {
      const code = error instanceof Error && 'code' in error ? Reflect.get(error, 'code') : undefined;
      if (code === 'ENOENT' || code === 'ESRCH') {
        continue;
      }
      throw error;
    }
    const closeParen = statText.lastIndexOf(')');
    if (closeParen === -1) continue;
    // Fields after `)`: [0]=state, [1]=ppid, [2]=pgrp
    const rest = statText
      .slice(closeParen + 1)
      .trim()
      .split(/\s+/);
    const pgrp = Number(rest[2]);
    if (Number.isSafeInteger(pgrp) && pgrp === pgid) {
      members.push(pid);
    }
  }
  return members;
}

const hostGroupPids = processGroups;
export const HOST_OWNED_MEMBER_PROBES: OwnedMemberProbes = {
  platform: process.platform,
  groupPids:
    hostGroupPids !== null
      ? (pgid: number) => hostGroupPids.pids(pgid)
      : process.platform === 'linux'
        ? (pgid: number) => readLinuxProcGroupPids(pgid)
        : null,
  childPids: (pid: number) => childPids(pid),
  startedUs: (pid: number) => startedUs(pid),
};

export interface VerifiedOwnedMember {
  readonly pid: number;
  readonly birthUs: number;
}

export type OwnedMembersOutcome =
  | { readonly ok: true; readonly members: readonly VerifiedOwnedMember[] }
  | { readonly ok: false; readonly reason: string };

export interface CollectOwnedMembersInput {
  readonly selfPid: number;
  readonly rootPid: number;
  readonly childAlive: boolean;
  readonly rootBirthUs: number | null;
  readonly knownBirths: Map<number, number>;
  readonly probes?: OwnedMemberProbes | undefined;
}

function describeError(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/**
 * Enumerate every live process belonging to `selfPid`'s process group, descending from `rootPid`, or
 * previously recorded in `knownBirths`, validating immutable birth identity (`startedUs`) and failing
 * closed whenever group enumeration or kernel probes are unavailable or fail.
 */
export function collectOwnedMembers(input: CollectOwnedMembersInput): OwnedMembersOutcome {
  const probes = input.probes ?? HOST_OWNED_MEMBER_PROBES;

  // Fail closed on ALL platforms if process-group enumeration is unavailable: never assume empty
  // because reparented descendants can outlive an exited root leader (`11_shell.md`).
  if (probes.groupPids === null) {
    return {
      ok: false,
      reason: `membership-unreadable: process group membership probe is unavailable on ${probes.platform}`,
    };
  }
  let group: number[];
  try {
    group = probes.groupPids(input.selfPid);
  } catch (error) {
    return {
      ok: false,
      reason: `membership-unreadable: could not read process group ${input.selfPid}: ${describeError(error)}`,
    };
  }

  const verifiedByPid = new Map<number, VerifiedOwnedMember>();
  const visited = new Set<number>([input.selfPid]);
  const stack: VerifiedOwnedMember[] = [];

  // Validate a candidate PID's birth identity BEFORE admitting it or walking its children!
  // If a remembered PID was recycled by the OS, reject it immediately so its new unrelated children
  // are NEVER expanded or admitted into the owned process set.
  const admitIfOwned = (pid: number): { readonly ok: true } | { readonly ok: false; readonly reason: string } => {
    if (visited.has(pid)) return { ok: true };
    visited.add(pid);
    let birth: number | null;
    try {
      birth = probes.startedUs(pid);
    } catch (error) {
      return {
        ok: false,
        reason: `membership-unreadable: could not read birth identity for pid ${pid}: ${describeError(error)}`,
      };
    }
    if (birth === null) return { ok: true };
    if (pid === input.rootPid && input.rootBirthUs !== null && birth !== input.rootBirthUs) {
      return { ok: true };
    }
    const prior = input.knownBirths.get(pid);
    if (prior !== undefined) {
      if (prior !== birth) return { ok: true };
    } else {
      input.knownBirths.set(pid, birth);
    }
    const member: VerifiedOwnedMember = { pid, birthUs: birth };
    verifiedByPid.set(pid, member);
    stack.push(member);
    return { ok: true };
  };

  // Seed initial candidates ONLY through `admitIfOwned` (identity checked BEFORE any expansion!).
  const initialSeeds: number[] = [];
  if (input.childAlive) initialSeeds.push(input.rootPid);
  for (const pid of group) {
    if (pid !== input.selfPid) initialSeeds.push(pid);
  }
  for (const pid of input.knownBirths.keys()) {
    if (pid !== input.selfPid) initialSeeds.push(pid);
  }
  for (const pid of initialSeeds) {
    const admitted = admitIfOwned(pid);
    if (!admitted.ok) return admitted;
  }

  while (stack.length > 0) {
    const cur = stack.pop();
    if (cur === undefined) continue;
    let children: number[];
    try {
      children = probes.childPids(cur.pid);
    } catch (error) {
      // Distinguish a transient exited descendant from a real kernel probe failure.
      let aliveBirth: number | null;
      try {
        aliveBirth = probes.startedUs(cur.pid);
      } catch (birthError) {
        return {
          ok: false,
          reason: `membership-unreadable: could not inspect child processes of ${cur.pid}: ${describeError(error)} (birth check failed: ${describeError(birthError)})`,
        };
      }
      if ((cur.pid === input.rootPid && input.childAlive) || aliveBirth === cur.birthUs) {
        return {
          ok: false,
          reason: `membership-unreadable: could not read child processes of ${cur.pid}: ${describeError(error)}`,
        };
      }
      continue;
    }
    // Re-check parent birth identity after reading `childPids` so a mid-read PID recycle discards unrelated children!
    let postBirth: number | null;
    try {
      postBirth = probes.startedUs(cur.pid);
    } catch (error) {
      return {
        ok: false,
        reason: `membership-unreadable: could not re-verify birth identity for pid ${cur.pid}: ${describeError(error)}`,
      };
    }
    if (postBirth !== null && postBirth !== cur.birthUs) {
      verifiedByPid.delete(cur.pid);
      continue;
    }
    for (const descendant of children) {
      const admitted = admitIfOwned(descendant);
      if (!admitted.ok) return admitted;
    }
  }

  return { ok: true, members: [...verifiedByPid.values()] };
}

/** Re-verify `pid`'s immutable birth timestamp immediately before signalling it (guards against PID reuse). */
export function signalVerifiedMember(
  member: VerifiedOwnedMember,
  signal: NodeJS.Signals,
  startedUsProbe: (pid: number) => number | null = HOST_OWNED_MEMBER_PROBES.startedUs,
): void {
  let currentBirth: number | null;
  try {
    currentBirth = startedUsProbe(member.pid);
  } catch {
    return;
  }
  if (currentBirth === null || currentBirth !== member.birthUs) {
    return;
  }
  try {
    process.kill(member.pid, signal);
  } catch {
    // Process exited between birth check and kill.
  }
}
