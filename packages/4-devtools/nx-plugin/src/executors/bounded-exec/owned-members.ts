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
  const candidatePids = new Set<number>();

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
  for (const pid of group) {
    if (pid !== input.selfPid) candidatePids.add(pid);
  }
  // Always re-verify previously observed owned descendants even after the root leader exits.
  for (const pid of input.knownBirths.keys()) {
    if (pid !== input.selfPid) candidatePids.add(pid);
  }

  const stack: number[] = input.childAlive ? [input.rootPid, ...candidatePids] : [...candidatePids];
  const visited = new Set<number>([input.selfPid]);
  while (stack.length > 0) {
    const cur = stack.pop();
    if (cur === undefined || visited.has(cur)) continue;
    visited.add(cur);
    candidatePids.add(cur);
    let children: number[];
    try {
      children = probes.childPids(cur);
    } catch (error) {
      // Distinguish a transient exited descendant from a real kernel probe failure.
      let aliveBirth: number | null;
      try {
        aliveBirth = probes.startedUs(cur);
      } catch (birthError) {
        return {
          ok: false,
          reason: `membership-unreadable: could not inspect child processes of ${cur}: ${describeError(error)} (birth check failed: ${describeError(birthError)})`,
        };
      }
      if ((cur === input.rootPid && input.childAlive) || aliveBirth !== null) {
        return {
          ok: false,
          reason: `membership-unreadable: could not read child processes of ${cur}: ${describeError(error)}`,
        };
      }
      continue;
    }
    for (const descendant of children) {
      if (!visited.has(descendant)) stack.push(descendant);
    }
  }

  const verified: VerifiedOwnedMember[] = [];
  for (const pid of candidatePids) {
    let birth: number | null;
    try {
      birth = probes.startedUs(pid);
    } catch (error) {
      return {
        ok: false,
        reason: `membership-unreadable: could not read birth identity for pid ${pid}: ${describeError(error)}`,
      };
    }
    if (birth === null) continue;
    if (pid === input.rootPid && input.rootBirthUs !== null && birth !== input.rootBirthUs) {
      continue;
    }
    const prior = input.knownBirths.get(pid);
    if (prior !== undefined) {
      if (prior !== birth) continue;
    } else {
      input.knownBirths.set(pid, birth);
    }
    verified.push({ pid, birthUs: birth });
  }
  return { ok: true, members: verified };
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
