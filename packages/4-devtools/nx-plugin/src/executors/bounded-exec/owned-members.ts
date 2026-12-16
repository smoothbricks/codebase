import { childPids, processGroups, startedUs } from '@smoothbricks/procinfo';

/**
 * Process membership and birth-identity inspection for `peak-waiter.ts` (`specs/cowshed/11_shell.md`,
 * "Process identity and signal ownership").
 *
 * Never treats an unreadable kernel membership query as an empty process set: fails closed so the
 * owning `cpu-pool` taints conflicting locks instead of releasing them while descendants may survive.
 * Tracks each discovered process's immutable kernel birth timestamp (`startedUs`) and verifies it
 * immediately before signalling so PID reuse can never signal an unrelated process.
 */

export interface OwnedMemberProbes {
  readonly platform: NodeJS.Platform;
  readonly groupPids: ((pgid: number) => number[]) | null;
  readonly childPids: (pid: number) => number[];
  readonly startedUs: (pid: number) => number | null;
}

const hostGroupPids = processGroups;
export const HOST_OWNED_MEMBER_PROBES: OwnedMemberProbes = {
  platform: process.platform,
  groupPids: hostGroupPids === null ? null : (pgid: number) => hostGroupPids.pids(pgid),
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
 * Enumerate every live process belonging to `selfPid`'s process group or descending from `rootPid`,
 * validating immutable birth identity (`startedUs`) and failing closed on unreadable kernel probes.
 */
export function collectOwnedMembers(input: CollectOwnedMembersInput): OwnedMembersOutcome {
  const probes = input.probes ?? HOST_OWNED_MEMBER_PROBES;
  const candidatePids = new Set<number>();

  if (probes.platform === 'darwin' && probes.groupPids === null) {
    return { ok: false, reason: 'process group membership probe is unavailable on darwin' };
  }
  if (probes.groupPids !== null) {
    let group: number[];
    try {
      group = probes.groupPids(input.selfPid);
    } catch (error) {
      return { ok: false, reason: `could not read process group ${input.selfPid}: ${describeError(error)}` };
    }
    for (const pid of group) {
      if (pid !== input.selfPid) candidatePids.add(pid);
    }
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
          reason: `could not inspect child processes of ${cur}: ${describeError(error)} (birth check failed: ${describeError(birthError)})`,
        };
      }
      if ((cur === input.rootPid && input.childAlive) || aliveBirth !== null) {
        return { ok: false, reason: `could not read child processes of ${cur}: ${describeError(error)}` };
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
      return { ok: false, reason: `could not read birth identity for pid ${pid}: ${describeError(error)}` };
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
