import { execFileSync } from 'node:child_process';
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import {
  type ChildExpansionDecision,
  decide_lock_retirement,
  evaluate_parent_expansion,
  merge_observation_gap,
  type ParentBirthStatus,
} from '@smoothbricks/exec-schedule';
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

interface LinuxProcStatRow {
  readonly pid: number;
  readonly ppid: number;
  readonly pgrp: number;
  readonly startTicks: number | null;
}

function readLinuxProcStat(pid: number, procRoot = '/proc'): LinuxProcStatRow | null {
  let statText: string;
  try {
    statText = readFileSync(join(procRoot, String(pid), 'stat'), 'utf8');
  } catch (error) {
    const code = error instanceof Error && 'code' in error ? Reflect.get(error, 'code') : undefined;
    if (code === 'ENOENT' || code === 'ESRCH') {
      return null;
    }
    throw error;
  }
  const closeParen = statText.lastIndexOf(')');
  if (closeParen === -1) return null;
  // Fields after `)`: [0]=state, [1]=ppid, [2]=pgrp, ..., [19]=starttime (field 22 of /proc/[pid]/stat)
  const rest = statText
    .slice(closeParen + 1)
    .trim()
    .split(/\s+/);
  const ppid = Number(rest[1]);
  const pgrp = Number(rest[2]);
  if (!Number.isSafeInteger(ppid) || !Number.isSafeInteger(pgrp)) {
    return null;
  }
  const rawStart = rest[19];
  const startTicks = rawStart !== undefined && Number.isSafeInteger(Number(rawStart)) ? Number(rawStart) : null;
  return { pid, ppid, pgrp, startTicks };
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
    const row = readLinuxProcStat(pid, procRoot);
    if (row !== null && row.pgrp === pgid) {
      members.push(pid);
    }
  }
  return members;
}

function readLinuxProcChildPids(parentPid: number, procRoot = '/proc'): number[] {
  const taskDir = join(procRoot, String(parentPid), 'task');
  try {
    const tasks = readdirSync(taskDir);
    const children = new Set<number>();
    let readAnyChildrenFile = false;
    for (const tid of tasks) {
      try {
        const text = readFileSync(join(taskDir, tid, 'children'), 'utf8').trim();
        readAnyChildrenFile = true;
        if (text === '') continue;
        for (const token of text.split(/\s+/)) {
          const cid = Number(token);
          if (Number.isSafeInteger(cid) && cid > 0) children.add(cid);
        }
      } catch (error) {
        const code = error instanceof Error && 'code' in error ? Reflect.get(error, 'code') : undefined;
        if (code === 'ENOENT' || code === 'ESRCH') continue;
        throw error;
      }
    }
    if (readAnyChildrenFile) return [...children];
  } catch (error) {
    const code = error instanceof Error && 'code' in error ? Reflect.get(error, 'code') : undefined;
    if (code === 'ENOENT' || code === 'ESRCH') return [];
  }
  const entries = readdirSync(procRoot);
  const children: number[] = [];
  for (const name of entries) {
    if (!/^\d+$/.test(name)) continue;
    const pid = Number(name);
    if (!Number.isSafeInteger(pid) || pid <= 0) continue;
    const row = readLinuxProcStat(pid, procRoot);
    if (row !== null && row.ppid === parentPid) {
      children.push(pid);
    }
  }
  return children;
}

function createLinuxBootstrapProbes(procRoot = '/proc'): OwnedMemberProbes {
  return {
    platform: 'linux',
    groupPids: (pgid: number) => readLinuxProcGroupPids(pgid, procRoot),
    childPids: (pid: number) => readLinuxProcChildPids(pid, procRoot),
    startedUs: (pid: number) => {
      const row = readLinuxProcStat(pid, procRoot);
      if (row === null) return null;
      if (row.startTicks === null) {
        throw new Error(`could not parse starttime in ${join(procRoot, String(pid), 'stat')}`);
      }
      return row.startTicks;
    },
  };
}

interface DarwinPsRow {
  readonly pid: number;
  readonly ppid: number;
  readonly pgid: number;
  readonly birthUs: number;
}

function parseDarwinLstartUs(lstart: string): number {
  const normalized = lstart.trim().replace(/\s+/g, ' ');
  const ms = Date.parse(`${normalized} UTC`);
  if (!Number.isFinite(ms)) {
    throw new Error(`could not parse macOS ps lstart timestamp: ${JSON.stringify(lstart)}`);
  }
  return Math.trunc(ms) * 1000;
}

function readDarwinPsTable(): DarwinPsRow[] {
  const out = execFileSync('ps', ['-Ao', 'pid=,ppid=,pgid=,lstart='], {
    encoding: 'utf8',
    env: { ...process.env, LC_ALL: 'C', TZ: 'UTC' },
    maxBuffer: 16 * 1024 * 1024,
    timeout: 5_000,
  });
  const rows: DarwinPsRow[] = [];
  for (const rawLine of out.split('\n')) {
    const line = rawLine.trim();
    if (line.length === 0) continue;
    const match = /^(\d+)\s+(\d+)\s+(\d+)\s+(.+)$/.exec(line);
    if (match === null) continue;
    const pid = Number(match[1]);
    const ppid = Number(match[2]);
    const pgid = Number(match[3]);
    const lstart = match[4];
    if (
      !Number.isSafeInteger(pid) ||
      !Number.isSafeInteger(ppid) ||
      !Number.isSafeInteger(pgid) ||
      lstart === undefined
    ) {
      continue;
    }
    rows.push({ pid, ppid, pgid, birthUs: parseDarwinLstartUs(lstart) });
  }
  return rows;
}

function readDarwinPsStartedUs(pid: number): number | null {
  try {
    const out = execFileSync('ps', ['-o', 'lstart=', '-p', String(pid)], {
      encoding: 'utf8',
      env: { ...process.env, LC_ALL: 'C', TZ: 'UTC' },
      timeout: 5_000,
    }).trim();
    if (out.length === 0) return null;
    return parseDarwinLstartUs(out);
  } catch (error) {
    const status = error instanceof Error && 'status' in error ? Reflect.get(error, 'status') : undefined;
    const stdout = error instanceof Error && 'stdout' in error ? Reflect.get(error, 'stdout') : undefined;
    if (status === 1 && (stdout === undefined || String(stdout).trim() === '')) {
      return null;
    }
    throw error;
  }
}

function createDarwinBootstrapProbes(): OwnedMemberProbes {
  return {
    platform: 'darwin',
    groupPids: (pgid: number) =>
      readDarwinPsTable()
        .filter((r) => r.pgid === pgid)
        .map((r) => r.pid),
    childPids: (pid: number) =>
      readDarwinPsTable()
        .filter((r) => r.ppid === pid)
        .map((r) => r.pid),
    startedUs: (pid: number) => readDarwinPsStartedUs(pid),
  };
}

function isProcinfoAddonUnavailable(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  if (error.message.includes('Could not load procinfo.') || error.message.includes('procinfo ships no addon')) {
    return true;
  }
  const cause = 'cause' in error ? Reflect.get(error, 'cause') : undefined;
  const causeCode = cause instanceof Error && 'code' in cause ? Reflect.get(cause, 'code') : undefined;
  return causeCode === 'MODULE_NOT_FOUND' || causeCode === 'ERR_DLOPEN_FAILED' || causeCode === 'ENOENT';
}

export interface ProcinfoAdapter {
  readonly groupPids: ((pgid: number) => number[]) | null;
  readonly childPids: (pid: number) => number[];
  readonly startedUs: (pid: number) => number | null;
}

/**
 * Construct host process-membership probes backed by `@smoothbricks/procinfo` when its native addon
 * is built, and falling back cleanly to an independent OS-native bootstrap probe (`/proc` on Linux,
 * `ps` on macOS) during cold checkouts (e.g. while building `procinfo:napi-*` itself). Still fails
 * closed if the OS-native probe fails or if the platform has no supported probe.
 */
const defaultProcessGroups = processGroups;

export function createHostOwnedMemberProbes(
  platform: NodeJS.Platform = process.platform,
  adapter: ProcinfoAdapter = {
    groupPids: defaultProcessGroups !== null ? (pgid: number) => defaultProcessGroups.pids(pgid) : null,
    childPids: (pid: number) => childPids(pid),
    startedUs: (pid: number) => startedUs(pid),
  },
): OwnedMemberProbes {
  let fallback: OwnedMemberProbes | null = null;
  const getBootstrap = (): OwnedMemberProbes | null => {
    if (fallback !== null) return fallback;
    if (platform === 'linux') {
      fallback = createLinuxBootstrapProbes();
      return fallback;
    }
    if (platform === 'darwin') {
      fallback = createDarwinBootstrapProbes();
      return fallback;
    }
    return null;
  };
  let useBootstrap = false;
  const runWithBootstrap = <T>(primary: () => T, secondary: (boot: OwnedMemberProbes) => T): T => {
    if (useBootstrap) {
      const boot = getBootstrap();
      if (boot === null) {
        throw new Error(`no OS-native process bootstrap probe is available on ${platform}`);
      }
      return secondary(boot);
    }
    try {
      return primary();
    } catch (error) {
      if (isProcinfoAddonUnavailable(error)) {
        const boot = getBootstrap();
        if (boot !== null) {
          useBootstrap = true;
          return secondary(boot);
        }
      }
      throw error;
    }
  };
  return {
    platform,
    groupPids:
      platform === 'linux' || platform === 'darwin' || adapter.groupPids !== null
        ? (pgid: number) =>
            runWithBootstrap(
              () => {
                if (adapter.groupPids !== null) return adapter.groupPids(pgid);
                if (platform === 'linux') return readLinuxProcGroupPids(pgid);
                throw new Error(`process group membership probe is unavailable on ${platform}`);
              },
              (boot) => {
                if (boot.groupPids === null) {
                  throw new Error(`process group membership bootstrap probe is unavailable on ${platform}`);
                }
                return boot.groupPids(pgid);
              },
            )
        : null,
    childPids: (pid: number) =>
      runWithBootstrap(
        () => adapter.childPids(pid),
        (boot) => boot.childPids(pid),
      ),
    startedUs: (pid: number) =>
      runWithBootstrap(
        () => adapter.startedUs(pid),
        (boot) => boot.startedUs(pid),
      ),
  };
}

export const HOST_OWNED_MEMBER_PROBES: OwnedMemberProbes = createHostOwnedMemberProbes();

export interface VerifiedOwnedMember {
  readonly pid: number;
  readonly birthUs: number;
}

export type OwnedMembersOutcome =
  | {
      readonly ok: true;
      readonly members: readonly VerifiedOwnedMember[];
      readonly inGroupSurvivors: number;
      readonly outsideGroupSurvivors: number;
      readonly stepDecision: ChildExpansionDecision;
      readonly probeFailed: boolean;
    }
  | {
      readonly ok: false;
      readonly reason: string;
      readonly inGroupSurvivors: number;
      readonly outsideGroupSurvivors: number;
      readonly stepDecision: ChildExpansionDecision;
      readonly probeFailed: boolean;
    };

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
  const inGroupSet = new Set<number>(group);
  const stack: VerifiedOwnedMember[] = [];
  let lastDecision: ChildExpansionDecision = { $: 'AdmitChildren' };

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
    const prior = input.knownBirths.get(pid);
    const rootMismatch = pid === input.rootPid && input.rootBirthUs !== null && birth !== input.rootBirthUs;
    const priorMismatch = prior !== undefined && prior !== birth;
    if (rootMismatch || priorMismatch) {
      // Proven law (`invalid_prebirth_never_admits`): reject recycled PID before expanding children.
      lastDecision = evaluate_parent_expansion(false, { $: 'BirthRecycled' }, false);
      input.knownBirths.delete(pid);
      return { ok: true };
    }
    if (prior === undefined) {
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
    if (!admitted.ok) {
      return {
        ok: false,
        reason: admitted.reason,
        inGroupSurvivors: 0,
        outsideGroupSurvivors: 0,
        stepDecision: lastDecision,
        probeFailed: true,
      };
    }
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
          inGroupSurvivors: 0,
          outsideGroupSurvivors: 0,
          stepDecision: lastDecision,
          probeFailed: true,
        };
      }
      if ((cur.pid === input.rootPid && input.childAlive) || aliveBirth === cur.birthUs) {
        return {
          ok: false,
          reason: `membership-unreadable: could not read child processes of ${cur.pid}: ${describeError(error)}`,
          inGroupSurvivors: 0,
          outsideGroupSurvivors: 0,
          stepDecision: lastDecision,
          probeFailed: true,
        };
      }
      verifiedByPid.delete(cur.pid);
      input.knownBirths.delete(cur.pid);
      continue;
    }
    // Re-check parent birth identity after reading `childPids` via the Bend2-proven
    // `evaluate_parent_expansion` kernel so a recycled or disappeared parent NEVER admits unverified children!
    let postBirth: number | null;
    try {
      postBirth = probes.startedUs(cur.pid);
    } catch (error) {
      return {
        ok: false,
        reason: `membership-unreadable: could not re-verify birth identity for pid ${cur.pid}: ${describeError(error)}`,
        inGroupSurvivors: 0,
        outsideGroupSurvivors: 0,
        stepDecision: lastDecision,
        probeFailed: true,
      };
    }
    const postStatus: ParentBirthStatus =
      postBirth === null
        ? { $: 'BirthDisappeared' }
        : postBirth !== cur.birthUs
          ? { $: 'BirthRecycled' }
          : { $: 'BirthUnchanged' };
    const decision = evaluate_parent_expansion(true, postStatus, children.length > 0);
    lastDecision = decision;
    switch (decision.$) {
      case 'RecordUnresolvedGap': {
        verifiedByPid.delete(cur.pid);
        input.knownBirths.delete(cur.pid);
        return {
          ok: false,
          reason: `unresolved-observation-gap: parent pid ${cur.pid} exited mid-enumeration while reading children`,
          inGroupSurvivors: 0,
          outsideGroupSurvivors: 0,
          stepDecision: decision,
          probeFailed: false,
        };
      }
      case 'DiscardRecycled': {
        verifiedByPid.delete(cur.pid);
        input.knownBirths.delete(cur.pid);
        continue;
      }
      case 'AdmitChildren': {
        for (const descendant of children) {
          const admitted = admitIfOwned(descendant);
          if (!admitted.ok) {
            return {
              ok: false,
              reason: admitted.reason,
              inGroupSurvivors: 0,
              outsideGroupSurvivors: 0,
              stepDecision: decision,
              probeFailed: true,
            };
          }
        }
        break;
      }
    }
  }

  const members = [...verifiedByPid.values()];
  let inGroupSurvivors = 0;
  let outsideGroupSurvivors = 0;
  for (const member of members) {
    if (inGroupSet.has(member.pid)) inGroupSurvivors += 1;
    else outsideGroupSurvivors += 1;
  }
  return {
    ok: true,
    members,
    inGroupSurvivors,
    outsideGroupSurvivors,
    stepDecision: lastDecision,
    probeFailed: false,
  };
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
      inGroupSurvivors: 0,
      outsideGroupSurvivors: 0,
      stepDecision: { $: 'AdmitChildren' },
      probeFailed: true,
    };
  }
  let group: number[];
  try {
    group = probes.groupPids(input.selfPid);
  } catch (error) {
    return {
      ok: false,
      reason: `membership-unreadable: could not read process group ${input.selfPid}: ${describeError(error)}`,
      inGroupSurvivors: 0,
      outsideGroupSurvivors: 0,
      stepDecision: { $: 'AdmitChildren' },
      probeFailed: true,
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
 * owned command, governed by the Bend2-proven `evaluate_parent_expansion`, `merge_observation_gap`,
 * and `decide_lock_retirement` kernels. Fails closed immediately on ANY membership probe failure or
 * unresolved observation gap (never signalling unverified children or turning an empty retry after a
 * disappearing parent into clean success), and reports failure if any member survives.
 */
export async function retireOwnedMembers(input: RetireOwnedMembersInput): Promise<RetireOwnedMembersResult> {
  const probes = input.probes ?? HOST_OWNED_MEMBER_PROBES;
  const doSignal =
    input.signalMember ??
    ((member: VerifiedOwnedMember, sig: NodeJS.Signals) => signalVerifiedMember(member, sig, probes.startedUs));
  let observationGap = false;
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
    observationGap = merge_observation_gap(observationGap, inspected.stepDecision, inspected.probeFailed);
    if (!inspected.ok) {
      if (childAlive) {
        if (input.signalRoot !== undefined) {
          input.signalRoot();
        } else if (input.rootBirthUs !== null) {
          doSignal({ pid: input.rootPid, birthUs: input.rootBirthUs }, 'SIGKILL');
        }
      }
      return { ok: false, reason: inspected.reason };
    }
    const inGroupCount = inspected.inGroupSurvivors + (childAlive ? 1 : 0);
    const verdict = decide_lock_retirement(inGroupCount, inspected.outsideGroupSurvivors, observationGap, false);
    if (verdict.$ === 'ClearOwner') {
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
  return { ok: false, reason: `members-left in group ${input.selfPid}` };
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
