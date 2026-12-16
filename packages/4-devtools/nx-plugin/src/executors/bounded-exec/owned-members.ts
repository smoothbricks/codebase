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
  | { readonly ok: false; readonly reason: string; readonly transient?: boolean };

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

function walkOwnedMembers(
  input: CollectOwnedMembersInput,
  probes: OwnedMemberProbes,
  group: readonly number[],
): OwnedMembersOutcome {
  const verifiedByPid = new Map<number, VerifiedOwnedMember>();
  const visited = new Set<number>([input.selfPid]);
  const stack: VerifiedOwnedMember[] = [];

  // Validate a candidate PID's birth identity BEFORE admitting it or walking its children!
  // Evict dead or recycled PIDs from `knownBirths` so the map never grows monotonically and
  // a recycled PID's new unrelated children are NEVER expanded or admitted.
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
    if (birth === null) {
      input.knownBirths.delete(pid);
      return { ok: true };
    }
    if (pid === input.rootPid && input.rootBirthUs !== null && birth !== input.rootBirthUs) {
      input.knownBirths.delete(pid);
      return { ok: true };
    }
    const prior = input.knownBirths.get(pid);
    if (prior !== undefined) {
      if (prior !== birth) {
        input.knownBirths.delete(pid);
        return { ok: true };
      }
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
      verifiedByPid.delete(cur.pid);
      input.knownBirths.delete(cur.pid);
      continue;
    }
    // Re-check parent birth identity after reading `childPids` so a mid-read exit or PID recycle
    // NEVER blindly admits unverified children!
    let postBirth: number | null;
    try {
      postBirth = probes.startedUs(cur.pid);
    } catch (error) {
      return {
        ok: false,
        reason: `membership-unreadable: could not re-verify birth identity for pid ${cur.pid}: ${describeError(error)}`,
      };
    }
    if (postBirth === null) {
      verifiedByPid.delete(cur.pid);
      input.knownBirths.delete(cur.pid);
      return {
        ok: false,
        transient: true,
        reason: `parent-disappeared: parent pid ${cur.pid} exited mid-enumeration while reading children`,
      };
    }
    if (postBirth !== cur.birthUs) {
      verifiedByPid.delete(cur.pid);
      input.knownBirths.delete(cur.pid);
      continue;
    }
    for (const descendant of children) {
      const admitted = admitIfOwned(descendant);
      if (!admitted.ok) return admitted;
    }
  }

  return { ok: true, members: [...verifiedByPid.values()] };
}

/**
 * Lightweight live-sampling descendant retention: walks only `rootPid` and previously tracked
 * `knownBirths` via `childPids` + `startedUs` (O(tree size), avoiding a full Linux `/proc` process
 * table scan every 250ms) while evicting dead identities and surfacing observation errors.
 */
export function retainDescendantBirths(input: CollectOwnedMembersInput): OwnedMembersOutcome {
  const probes = input.probes ?? HOST_OWNED_MEMBER_PROBES;
  return walkOwnedMembers(input, probes, []);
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

  return walkOwnedMembers(input, probes, group);
}

export interface RetireOwnedMembersInput {
  readonly selfPid: number;
  readonly rootPid: number;
  readonly isChildAlive: () => boolean;
  readonly rootBirthUs: number | null;
  readonly knownBirths: Map<number, number>;
  readonly probes?: OwnedMemberProbes | undefined;
  readonly maxRounds: number;
  readonly pauseMs: number;
  readonly signalMember?: (member: VerifiedOwnedMember, signal: NodeJS.Signals) => void;
  readonly signalRoot?: () => void;
}

export type RetireOwnedMembersResult = { readonly ok: true } | { readonly ok: false; readonly reason: string };

/**
 * Kill and verify retirement of every in-group AND outside-group (`knownBirths`) descendant of an
 * owned command. Retries transient `parent-disappeared` observation gaps within `maxRounds`, fails
 * closed immediately on non-transient probe errors, and reports failure if any member survives.
 */
export async function retireOwnedMembers(input: RetireOwnedMembersInput): Promise<RetireOwnedMembersResult> {
  const probes = input.probes ?? HOST_OWNED_MEMBER_PROBES;
  const doSignal =
    input.signalMember ??
    ((member: VerifiedOwnedMember, sig: NodeJS.Signals) => signalVerifiedMember(member, sig, probes.startedUs));
  let lastTransientReason: string | null = null;
  for (let round = 0; round <= input.maxRounds; round += 1) {
    const childAlive = input.isChildAlive();
    const inspected = collectOwnedMembers({
      selfPid: input.selfPid,
      rootPid: input.rootPid,
      childAlive,
      rootBirthUs: input.rootBirthUs,
      knownBirths: input.knownBirths,
      probes,
    });
    if (!inspected.ok) {
      if (childAlive) {
        if (input.signalRoot !== undefined) {
          input.signalRoot();
        } else if (input.rootBirthUs !== null) {
          doSignal({ pid: input.rootPid, birthUs: input.rootBirthUs }, 'SIGKILL');
        }
      }
      if (inspected.transient === true && round < input.maxRounds) {
        lastTransientReason = inspected.reason;
        await new Promise<void>((done) => setTimeout(done, input.pauseMs));
        continue;
      }
      return { ok: false, reason: inspected.reason };
    }
    lastTransientReason = null;
    if (!childAlive && inspected.members.length === 0) {
      return { ok: true };
    }
    for (const member of inspected.members) {
      doSignal(member, 'SIGKILL');
    }
    if (childAlive) {
      if (input.signalRoot !== undefined) {
        input.signalRoot();
      } else if (input.rootBirthUs !== null) {
        doSignal({ pid: input.rootPid, birthUs: input.rootBirthUs }, 'SIGKILL');
      }
    }
    if (round >= input.maxRounds) {
      const survivors = inspected.members.map((m) => m.pid);
      if (childAlive && !survivors.includes(input.rootPid)) survivors.unshift(input.rootPid);
      return {
        ok: false,
        reason: `members-left in group ${input.selfPid}: [${survivors.join(', ')}]`,
      };
    }
    await new Promise<void>((done) => setTimeout(done, input.pauseMs));
  }
  return { ok: false, reason: lastTransientReason ?? `members-left in group ${input.selfPid}` };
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
