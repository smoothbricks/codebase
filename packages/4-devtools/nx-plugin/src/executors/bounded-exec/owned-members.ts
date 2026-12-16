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
 * Never treats an unavailable, malformed, or unreadable kernel membership query as an empty process
 * set or a confirmed disappearance on ANY platform (Darwin or Linux): every probe returns a
 * discriminated `{ kind: 'ok' | 'gone' | 'error' }` result so malformed rows and probe failures feed
 * directly into the Bend2-proven `merge_observation_gap` + `decide_lock_retirement` kernels and
 * taint conflicting locks instead of releasing them while descendants may survive.
 */

/** Default grace period `peak-waiter.ts` gives a guarded command after `SIGTERM` before escalating to `SIGKILL`. */
export const DEFAULT_WAITER_KILL_AFTER_MS = 2_000;

/**
 * Parse `BOUNDED_EXEC_KILL_AFTER_MS` for `peak-waiter.ts`: honors any finite non-negative
 * millisecond grace period verbatim (matching `schema.json` and `executor.ts`, with no arbitrary cap).
 */
export function parseWaiterKillAfterMs(raw: string | undefined): number {
  if (raw === undefined || raw.trim() === '') return DEFAULT_WAITER_KILL_AFTER_MS;
  const parsed = Number(raw);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : DEFAULT_WAITER_KILL_AFTER_MS;
}

/** Birth timestamp precision: `'us'` = kernel monotonic / microsecond identity; `'s'` = coarse whole-second `ps lstart`. */
export type BirthPrecision = 'us' | 's';

export interface BirthIdentity {
  readonly birthUs: number;
  readonly precision: BirthPrecision;
}

export type BirthProbeResult =
  | { readonly kind: 'ok'; readonly birthUs: number; readonly precision: BirthPrecision }
  | { readonly kind: 'gone' }
  | { readonly kind: 'error'; readonly reason: string };

export type PidListProbeResult =
  | { readonly kind: 'ok'; readonly pids: readonly number[] }
  | { readonly kind: 'gone' }
  | { readonly kind: 'error'; readonly reason: string };

export interface OwnedMemberProbes {
  readonly platform: NodeJS.Platform;
  /** Optional per-pass snapshot hook so OS bootstrap probes (e.g. Darwin `ps`) take ONE snapshot per pass. */
  readonly beginPass?: () => OwnedMemberProbes;
  /** True when `groupPids` is answered from the same snapshot as `childPids` at zero extra scan cost. */
  readonly cheapGroupInPass?: boolean;
  readonly groupPids: ((pgid: number) => PidListProbeResult) | null;
  readonly childPids: (pid: number) => PidListProbeResult;
  readonly startedUs: (pid: number) => BirthProbeResult;
}

interface LinuxProcStatRow {
  readonly pid: number;
  readonly ppid: number;
  readonly pgrp: number;
  readonly startTicks: number;
}

type LinuxProcStatResult =
  | { readonly kind: 'ok'; readonly row: LinuxProcStatRow }
  | { readonly kind: 'gone' }
  | { readonly kind: 'error'; readonly reason: string };

function describeError(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function readLinuxProcStat(pid: number, procRoot = '/proc'): LinuxProcStatResult {
  const statPath = join(procRoot, String(pid), 'stat');
  let statText: string;
  try {
    statText = readFileSync(statPath, 'utf8');
  } catch (error) {
    const code = error instanceof Error && 'code' in error ? Reflect.get(error, 'code') : undefined;
    if (code === 'ENOENT' || code === 'ESRCH') {
      return { kind: 'gone' };
    }
    return { kind: 'error', reason: `could not read ${statPath}: ${describeError(error)}` };
  }
  const closeParen = statText.lastIndexOf(')');
  if (closeParen === -1) {
    return { kind: 'error', reason: `malformed-proc-row: missing ')' in ${statPath}` };
  }
  // Fields after `)`: [0]=state, [1]=ppid, [2]=pgrp, ..., [19]=starttime (field 22 of /proc/[pid]/stat)
  const rest = statText
    .slice(closeParen + 1)
    .trim()
    .split(/\s+/);
  const rawPpid = rest[1];
  const rawPgrp = rest[2];
  const rawStart = rest[19];
  if (
    rawPpid === undefined ||
    rawPgrp === undefined ||
    rawStart === undefined ||
    !/^\d+$/.test(rawPpid) ||
    !/^\d+$/.test(rawPgrp) ||
    !/^\d+$/.test(rawStart)
  ) {
    return { kind: 'error', reason: `malformed-proc-row: invalid ppid/pgrp/starttime fields in ${statPath}` };
  }
  const ppid = Number(rawPpid);
  const pgrp = Number(rawPgrp);
  const startTicks = Number(rawStart);
  if (!Number.isSafeInteger(ppid) || !Number.isSafeInteger(pgrp) || !Number.isSafeInteger(startTicks)) {
    return { kind: 'error', reason: `malformed-proc-row: out-of-range numeric fields in ${statPath}` };
  }
  return { kind: 'ok', row: { pid, ppid, pgrp, startTicks } };
}

/**
 * Enumerate every live process whose kernel `pgrp` matches `pgid` by reading `<procRoot>/<pid>/stat`
 * on Linux (where `@smoothbricks/procinfo` does not expose `processGroups`). Ignores ONLY confirmed
 * disappearances (`ENOENT`/`ESRCH`), and fails closed on unreadable `procRoot` OR any malformed
 * `/proc/<pid>/stat` row (`malformed-proc-row`).
 */
export function readLinuxProcGroupPids(pgid: number, procRoot = '/proc'): PidListProbeResult {
  let entries: string[];
  try {
    entries = readdirSync(procRoot);
  } catch (error) {
    return { kind: 'error', reason: `could not list ${procRoot}: ${describeError(error)}` };
  }
  const members: number[] = [];
  for (const name of entries) {
    if (!/^\d+$/.test(name)) continue;
    const pid = Number(name);
    if (!Number.isSafeInteger(pid) || pid <= 0) continue;
    const stat = readLinuxProcStat(pid, procRoot);
    if (stat.kind === 'error') {
      return stat;
    }
    if (stat.kind === 'ok' && stat.row.pgrp === pgid) {
      members.push(pid);
    }
  }
  return { kind: 'ok', pids: members };
}

function readLinuxProcChildPids(parentPid: number, procRoot = '/proc'): PidListProbeResult {
  const taskDir = join(procRoot, String(parentPid), 'task');
  try {
    const tasks = readdirSync(taskDir);
    const children = new Set<number>();
    let readAnyChildrenFile = false;
    for (const tid of tasks) {
      const childrenPath = join(taskDir, tid, 'children');
      try {
        const text = readFileSync(childrenPath, 'utf8').trim();
        readAnyChildrenFile = true;
        if (text === '') continue;
        for (const token of text.split(/\s+/)) {
          if (!/^\d+$/.test(token)) {
            return {
              kind: 'error',
              reason: `malformed-proc-row: non-numeric child pid ${JSON.stringify(token)} in ${childrenPath}`,
            };
          }
          const cid = Number(token);
          if (!Number.isSafeInteger(cid) || cid <= 0) {
            return {
              kind: 'error',
              reason: `malformed-proc-row: invalid child pid ${JSON.stringify(token)} in ${childrenPath}`,
            };
          }
          children.add(cid);
        }
      } catch (error) {
        const code = error instanceof Error && 'code' in error ? Reflect.get(error, 'code') : undefined;
        if (code === 'ENOENT' || code === 'ESRCH') continue;
        return { kind: 'error', reason: `could not read ${childrenPath}: ${describeError(error)}` };
      }
    }
    if (readAnyChildrenFile) return { kind: 'ok', pids: [...children] };
  } catch (error) {
    const code = error instanceof Error && 'code' in error ? Reflect.get(error, 'code') : undefined;
    if (code === 'ENOENT' || code === 'ESRCH') return { kind: 'gone' };
    return { kind: 'error', reason: `could not list ${taskDir}: ${describeError(error)}` };
  }
  let entries: string[];
  try {
    entries = readdirSync(procRoot);
  } catch (error) {
    return { kind: 'error', reason: `could not list ${procRoot}: ${describeError(error)}` };
  }
  const children: number[] = [];
  for (const name of entries) {
    if (!/^\d+$/.test(name)) continue;
    const pid = Number(name);
    if (!Number.isSafeInteger(pid) || pid <= 0) continue;
    const stat = readLinuxProcStat(pid, procRoot);
    if (stat.kind === 'error') return stat;
    if (stat.kind === 'ok' && stat.row.ppid === parentPid) {
      children.push(pid);
    }
  }
  return { kind: 'ok', pids: children };
}

export function createLinuxBootstrapProbes(procRoot = '/proc'): OwnedMemberProbes {
  return {
    platform: 'linux',
    groupPids: (pgid: number) => readLinuxProcGroupPids(pgid, procRoot),
    childPids: (pid: number) => readLinuxProcChildPids(pid, procRoot),
    startedUs: (pid: number): BirthProbeResult => {
      const stat = readLinuxProcStat(pid, procRoot);
      if (stat.kind === 'gone') return { kind: 'gone' };
      if (stat.kind === 'error') return stat;
      return { kind: 'ok', birthUs: stat.row.startTicks, precision: 'us' };
    },
  };
}

export interface DarwinPsRow {
  readonly pid: number;
  readonly ppid: number;
  readonly pgid: number;
  readonly birthUs: number;
}

export type DarwinPsTableResult =
  { readonly ok: true; readonly rows: readonly DarwinPsRow[] } | { readonly ok: false; readonly reason: string };

function parseDarwinLstartUs(
  lstart: string,
): { readonly ok: true; readonly birthUs: number } | { readonly ok: false; readonly reason: string } {
  const normalized = lstart.trim().replace(/\s+/g, ' ');
  const ms = Date.parse(`${normalized} UTC`);
  if (!Number.isFinite(ms)) {
    return { ok: false, reason: `malformed-proc-row: unparseable macOS ps lstart timestamp ${JSON.stringify(lstart)}` };
  }
  return { ok: true, birthUs: Math.trunc(ms) * 1000 };
}

/**
 * Parse `ps -Ao pid=,ppid=,pgid=,lstart=` stdout strictly: NEVER silently skips malformed rows,
 * returning `{ ok: false, reason: 'malformed-proc-row: ...' }` so callers fail closed into
 * `observationGap`.
 */
export function parseDarwinPsTable(stdout: string): DarwinPsTableResult {
  const rows: DarwinPsRow[] = [];
  for (const rawLine of stdout.split('\n')) {
    const line = rawLine.trim();
    if (line.length === 0) continue;
    const match = /^(\d+)\s+(\d+)\s+(\d+)\s+(.+)$/.exec(line);
    if (match === null) {
      return { ok: false, reason: `malformed-proc-row: unparseable macOS ps row ${JSON.stringify(line)}` };
    }
    const pid = Number(match[1]);
    const ppid = Number(match[2]);
    const pgid = Number(match[3]);
    const lstart = match[4];
    if (
      !Number.isSafeInteger(pid) ||
      pid <= 0 ||
      !Number.isSafeInteger(ppid) ||
      !Number.isSafeInteger(pgid) ||
      lstart === undefined
    ) {
      return { ok: false, reason: `malformed-proc-row: out-of-range macOS ps row ${JSON.stringify(line)}` };
    }
    const parsedLstart = parseDarwinLstartUs(lstart);
    if (!parsedLstart.ok) return parsedLstart;
    rows.push({ pid, ppid, pgid, birthUs: parsedLstart.birthUs });
  }
  return { ok: true, rows };
}

function readDarwinPsTable(): DarwinPsTableResult {
  let out: string;
  try {
    out = execFileSync('ps', ['-Ao', 'pid=,ppid=,pgid=,lstart='], {
      encoding: 'utf8',
      env: { ...process.env, LC_ALL: 'C', TZ: 'UTC' },
      maxBuffer: 16 * 1024 * 1024,
      timeout: 5_000,
    });
  } catch (error) {
    return { ok: false, reason: `could not read macOS ps process table: ${describeError(error)}` };
  }
  return parseDarwinPsTable(out);
}

function buildDarwinSnapshotProbes(table: DarwinPsTableResult): OwnedMemberProbes {
  if (!table.ok) {
    const err = { kind: 'error' as const, reason: table.reason };
    return {
      platform: 'darwin',
      cheapGroupInPass: true,
      groupPids: () => err,
      childPids: () => err,
      startedUs: () => err,
    };
  }
  const byPid = new Map<number, DarwinPsRow>();
  const byPgid = new Map<number, number[]>();
  const byPpid = new Map<number, number[]>();
  for (const row of table.rows) {
    byPid.set(row.pid, row);
    const grp = byPgid.get(row.pgid);
    if (grp !== undefined) grp.push(row.pid);
    else byPgid.set(row.pgid, [row.pid]);
    const ch = byPpid.get(row.ppid);
    if (ch !== undefined) ch.push(row.pid);
    else byPpid.set(row.ppid, [row.pid]);
  }
  return {
    platform: 'darwin',
    cheapGroupInPass: true,
    groupPids: (pgid: number): PidListProbeResult => ({ kind: 'ok', pids: byPgid.get(pgid) ?? [] }),
    childPids: (pid: number): PidListProbeResult =>
      byPid.has(pid) ? { kind: 'ok', pids: byPpid.get(pid) ?? [] } : { kind: 'gone' },
    startedUs: (pid: number): BirthProbeResult => {
      const row = byPid.get(pid);
      return row === undefined ? { kind: 'gone' } : { kind: 'ok', birthUs: row.birthUs, precision: 's' };
    },
  };
}

/**
 * Darwin OS-native bootstrap probes backed by ONE `ps -Ao pid=,ppid=,pgid=,lstart=` snapshot per pass
 * (`beginPass`), exposing honest whole-second `precision: 's'` birth granularity.
 */
export function createDarwinBootstrapProbes(
  readTable: () => DarwinPsTableResult = readDarwinPsTable,
): OwnedMemberProbes {
  return {
    platform: 'darwin',
    cheapGroupInPass: true,
    beginPass: () => buildDarwinSnapshotProbes(readTable()),
    groupPids: (pgid: number) =>
      buildDarwinSnapshotProbes(readTable()).groupPids?.(pgid) ?? { kind: 'error', reason: 'groupPids unavailable' },
    childPids: (pid: number) => buildDarwinSnapshotProbes(readTable()).childPids(pid),
    startedUs: (pid: number) => buildDarwinSnapshotProbes(readTable()).startedUs(pid),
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

const defaultProcessGroups = processGroups;

/**
 * Construct host process-membership probes backed by `@smoothbricks/procinfo` when its native addon
 * is built, and falling back cleanly to an independent OS-native bootstrap probe (`/proc` on Linux,
 * single-snapshot `ps` on macOS) during cold checkouts (e.g. while building `procinfo:napi-*`
 * itself). Still fails closed if the OS-native probe fails or returns malformed rows.
 */
export function createHostOwnedMemberProbes(
  platform: NodeJS.Platform = process.platform,
  adapter: ProcinfoAdapter = {
    groupPids: defaultProcessGroups !== null ? (pgid: number) => defaultProcessGroups.pids(pgid) : null,
    childPids: (pid: number) => childPids(pid),
    startedUs: (pid: number) => startedUs(pid),
  },
  darwinTableReader?: () => DarwinPsTableResult,
): OwnedMemberProbes {
  let fallback: OwnedMemberProbes | null = null;
  const getBootstrap = (): OwnedMemberProbes | null => {
    if (fallback !== null) return fallback;
    if (platform === 'linux') {
      fallback = createLinuxBootstrapProbes();
      return fallback;
    }
    if (platform === 'darwin') {
      fallback = createDarwinBootstrapProbes(darwinTableReader);
      return fallback;
    }
    return null;
  };
  // Long-lived state holds ONLY the selected backend choice — NEVER a cached process snapshot!
  let backend: 'procinfo' | 'linux-proc' | 'darwin-ps' = 'procinfo';
  const selectBootstrapBackend = (): OwnedMemberProbes | null => {
    const boot = getBootstrap();
    if (boot === null) return null;
    backend = platform === 'linux' ? 'linux-proc' : 'darwin-ps';
    return boot;
  };
  const makeProbes = (scopedPass: boolean, initialPassBoot: OwnedMemberProbes | null): OwnedMemberProbes => {
    // Only a short-lived `beginPass()` instance caches a single pass snapshot; standalone calls on
    // the long-lived base probe always read fresh state.
    let passBoot: OwnedMemberProbes | null = scopedPass ? initialPassBoot : null;
    const resolveBootstrap = (): OwnedMemberProbes | null => {
      const boot = selectBootstrapBackend();
      if (boot === null) return null;
      if (!scopedPass) return boot;
      passBoot ??= boot.beginPass !== undefined ? boot.beginPass() : boot;
      return passBoot;
    };
    const runWithBootstrap = <T extends { readonly kind: 'ok' | 'gone' | 'error' }>(
      primary: () => T,
      secondary: (boot: OwnedMemberProbes) => T,
      onError: (reason: string) => T,
    ): T => {
      if (backend !== 'procinfo') {
        const boot = resolveBootstrap();
        if (boot === null) {
          return onError(`no OS-native process bootstrap probe is available on ${platform}`);
        }
        return secondary(boot);
      }
      try {
        return primary();
      } catch (error) {
        if (isProcinfoAddonUnavailable(error)) {
          const boot = resolveBootstrap();
          if (boot !== null) {
            return secondary(boot);
          }
        }
        return onError(describeError(error));
      }
    };
    return {
      platform,
      get cheapGroupInPass(): boolean {
        return backend === 'darwin-ps';
      },
      beginPass: () => {
        if (backend !== 'procinfo') {
          const boot = getBootstrap();
          return makeProbes(true, boot?.beginPass !== undefined ? boot.beginPass() : boot);
        }
        return makeProbes(true, null);
      },
      groupPids:
        platform === 'linux' || platform === 'darwin' || adapter.groupPids !== null
          ? (pgid: number): PidListProbeResult =>
              runWithBootstrap<PidListProbeResult>(
                () => {
                  if (adapter.groupPids !== null) return { kind: 'ok', pids: adapter.groupPids(pgid) };
                  if (platform === 'linux') return readLinuxProcGroupPids(pgid);
                  return { kind: 'error', reason: `process group membership probe is unavailable on ${platform}` };
                },
                (boot) =>
                  boot.groupPids === null
                    ? {
                        kind: 'error',
                        reason: `process group membership bootstrap probe is unavailable on ${platform}`,
                      }
                    : boot.groupPids(pgid),
                (reason) => ({ kind: 'error', reason }),
              )
          : null,
      childPids: (pid: number): PidListProbeResult =>
        runWithBootstrap<PidListProbeResult>(
          () => ({ kind: 'ok', pids: adapter.childPids(pid) }),
          (boot) => boot.childPids(pid),
          (reason) => ({ kind: 'error', reason }),
        ),
      startedUs: (pid: number): BirthProbeResult =>
        runWithBootstrap<BirthProbeResult>(
          () => {
            const birthUs = adapter.startedUs(pid);
            return birthUs === null ? { kind: 'gone' } : { kind: 'ok', birthUs, precision: 'us' };
          },
          (boot) => boot.startedUs(pid),
          (reason) => ({ kind: 'error', reason }),
        ),
    };
  };
  return makeProbes(false, null);
}

export const HOST_OWNED_MEMBER_PROBES: OwnedMemberProbes = createHostOwnedMemberProbes();

export interface VerifiedOwnedMember {
  readonly pid: number;
  readonly birthUs: number;
  readonly precision: BirthPrecision;
  readonly inGroup: boolean;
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
  /** Process group ID of the owned command tree; defaults to `selfPid`. */
  readonly groupPid?: number | undefined;
  readonly rootPid: number;
  readonly childAlive: boolean;
  readonly rootBirth: BirthIdentity | null;
  readonly knownBirths: Map<number, BirthIdentity>;
  readonly probes?: OwnedMemberProbes | undefined;
}

function sameWholeSecond(aUs: number, bUs: number): boolean {
  return Math.floor(aUs / 1_000_000) === Math.floor(bUs / 1_000_000);
}

type BirthComparison = 'match' | 'recycled' | 'ambiguous-coarse';

function compareBirthIdentity(
  expected: BirthIdentity,
  observed: BirthIdentity,
  unreapedDirectRoot: boolean,
  inOwnedGroup: boolean,
): BirthComparison {
  if (unreapedDirectRoot) {
    // POSIX guarantees an unreaped direct child PID cannot be recycled before `waitpid`.
    if (expected.precision === 'us' && observed.precision === 'us') {
      return expected.birthUs === observed.birthUs ? 'match' : 'recycled';
    }
    return sameWholeSecond(expected.birthUs, observed.birthUs) ? 'match' : 'recycled';
  }
  if (expected.precision === 'us' && observed.precision === 'us') {
    return expected.birthUs === observed.birthUs ? 'match' : 'recycled';
  }
  // At least one side only has whole-second `ps lstart` precision.
  if (!sameWholeSecond(expected.birthUs, observed.birthUs)) {
    return 'recycled';
  }
  // Same whole-second bucket: if the process is STILL inside our owned process group, group
  // membership confirms ownership; outside our process group, whole-second `lstart` CANNOT
  // distinguish our former descendant from a recycled PID started within the same second.
  return inOwnedGroup ? 'match' : 'ambiguous-coarse';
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
    const birthRes = probes.startedUs(pid);
    if (birthRes.kind === 'error') {
      return {
        ok: false,
        reason: `membership-unreadable: could not read birth identity for pid ${pid}: ${birthRes.reason}`,
      };
    }
    if (birthRes.kind === 'gone') {
      input.knownBirths.delete(pid);
      return { ok: true };
    }
    const observed: BirthIdentity = { birthUs: birthRes.birthUs, precision: birthRes.precision };
    const inGroup = inGroupSet.has(pid);
    const unreapedRoot = pid === input.rootPid && input.childAlive;
    const prior = input.knownBirths.get(pid);

    if (pid === input.rootPid && input.rootBirth !== null) {
      const cmp = compareBirthIdentity(input.rootBirth, observed, unreapedRoot, inGroup);
      if (cmp === 'ambiguous-coarse') {
        return {
          ok: false,
          reason: `ambiguous-birth-precision: pid ${pid} matched root birth only at 1-second lstart resolution outside owned group`,
        };
      }
      if (cmp === 'recycled') {
        lastDecision = evaluate_parent_expansion(false, { $: 'BirthRecycled' }, false);
        input.knownBirths.delete(pid);
        return { ok: true };
      }
    }
    if (prior !== undefined) {
      const cmp = compareBirthIdentity(prior, observed, unreapedRoot, inGroup);
      if (cmp === 'ambiguous-coarse') {
        return {
          ok: false,
          reason: `ambiguous-birth-precision: pid ${pid} matched prior birth only at 1-second lstart resolution outside owned group`,
        };
      }
      if (cmp === 'recycled') {
        // Proven law (`invalid_prebirth_never_admits`): reject recycled PID before expanding children.
        lastDecision = evaluate_parent_expansion(false, { $: 'BirthRecycled' }, false);
        input.knownBirths.delete(pid);
        return { ok: true };
      }
    } else {
      input.knownBirths.set(pid, observed);
    }
    const member: VerifiedOwnedMember = {
      pid,
      birthUs: observed.birthUs,
      precision: observed.precision,
      inGroup,
    };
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
    const childRes = probes.childPids(cur.pid);
    if (childRes.kind === 'error') {
      // Distinguish a transient exited descendant from a real kernel probe failure.
      const aliveRes = probes.startedUs(cur.pid);
      if (aliveRes.kind === 'error') {
        return {
          ok: false,
          reason: `membership-unreadable: could not inspect child processes of ${cur.pid}: ${childRes.reason} (birth check failed: ${aliveRes.reason})`,
          inGroupSurvivors: 0,
          outsideGroupSurvivors: 0,
          stepDecision: lastDecision,
          probeFailed: true,
        };
      }
      const unreapedRoot = cur.pid === input.rootPid && input.childAlive;
      const stillSame =
        aliveRes.kind === 'ok' &&
        compareBirthIdentity(
          { birthUs: cur.birthUs, precision: cur.precision },
          { birthUs: aliveRes.birthUs, precision: aliveRes.precision },
          unreapedRoot,
          cur.inGroup,
        ) !== 'recycled';
      if (unreapedRoot || stillSame) {
        return {
          ok: false,
          reason: `membership-unreadable: could not read child processes of ${cur.pid}: ${childRes.reason}`,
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
    if (childRes.kind === 'gone') {
      verifiedByPid.delete(cur.pid);
      input.knownBirths.delete(cur.pid);
      continue;
    }
    const children = childRes.pids;
    // Re-check parent birth identity after reading `childPids` via the Bend2-proven
    // `evaluate_parent_expansion` kernel so a recycled or disappeared parent NEVER admits unverified children!
    const postRes = probes.startedUs(cur.pid);
    if (postRes.kind === 'error') {
      return {
        ok: false,
        reason: `membership-unreadable: could not re-verify birth identity for pid ${cur.pid}: ${postRes.reason}`,
        inGroupSurvivors: 0,
        outsideGroupSurvivors: 0,
        stepDecision: lastDecision,
        probeFailed: true,
      };
    }
    let postStatus: ParentBirthStatus;
    if (postRes.kind === 'gone') {
      postStatus = { $: 'BirthDisappeared' };
    } else {
      const unreapedRoot = cur.pid === input.rootPid && input.childAlive;
      const cmp = compareBirthIdentity(
        { birthUs: cur.birthUs, precision: cur.precision },
        { birthUs: postRes.birthUs, precision: postRes.precision },
        unreapedRoot,
        cur.inGroup,
      );
      if (cmp === 'ambiguous-coarse' && children.length > 0) {
        return {
          ok: false,
          reason: `ambiguous-birth-precision: parent pid ${cur.pid} cannot prove unchanged identity at 1-second resolution before admitting children`,
          inGroupSurvivors: 0,
          outsideGroupSurvivors: 0,
          stepDecision: { $: 'RecordUnresolvedGap' },
          probeFailed: true,
        };
      }
      postStatus = cmp === 'recycled' ? { $: 'BirthRecycled' } : { $: 'BirthUnchanged' };
    }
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
 * Lightweight live-sampling descendant retention: walks `rootPid` and previously tracked
 * `knownBirths` via `childPids` + `startedUs` (O(tree size), avoiding a full Linux `/proc` process
 * table scan every 250ms) while taking at most ONE Darwin `ps` snapshot per pass when in bootstrap
 * fallback mode.
 */
export function retainDescendantBirths(input: CollectOwnedMembersInput): OwnedMembersOutcome {
  const baseProbes = input.probes ?? HOST_OWNED_MEMBER_PROBES;
  const probes = baseProbes.beginPass !== undefined ? baseProbes.beginPass() : baseProbes;
  const groupPid = input.groupPid ?? input.selfPid;
  let group: readonly number[] = [];
  if (probes.cheapGroupInPass && probes.groupPids !== null) {
    const groupRes = probes.groupPids(groupPid);
    if (groupRes.kind === 'error') {
      return {
        ok: false,
        reason: `membership-unreadable: could not read process group ${groupPid}: ${groupRes.reason}`,
        inGroupSurvivors: 0,
        outsideGroupSurvivors: 0,
        stepDecision: { $: 'AdmitChildren' },
        probeFailed: true,
      };
    }
    if (groupRes.kind === 'ok') {
      group = groupRes.pids;
    }
  }
  return walkOwnedMembers(input, probes, group);
}

/**
 * Enumerate every live process belonging to `groupPid`'s (default `selfPid`'s) process group,
 * descending from `rootPid`, or previously recorded in `knownBirths`, validating immutable birth
 * identity (`startedUs`) and failing closed whenever group enumeration or kernel probes are
 * unavailable, malformed, or ambiguous at whole-second resolution.
 */
export function collectOwnedMembers(input: CollectOwnedMembersInput): OwnedMembersOutcome {
  const baseProbes = input.probes ?? HOST_OWNED_MEMBER_PROBES;
  const probes = baseProbes.beginPass !== undefined ? baseProbes.beginPass() : baseProbes;
  const groupPid = input.groupPid ?? input.selfPid;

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
  const groupRes = probes.groupPids(groupPid);
  if (groupRes.kind === 'error') {
    return {
      ok: false,
      reason: `membership-unreadable: could not read process group ${groupPid}: ${groupRes.reason}`,
      inGroupSurvivors: 0,
      outsideGroupSurvivors: 0,
      stepDecision: { $: 'AdmitChildren' },
      probeFailed: true,
    };
  }
  const group = groupRes.kind === 'ok' ? groupRes.pids : [];
  return walkOwnedMembers(input, probes, group);
}

export interface RetireOwnedMembersInput {
  readonly selfPid: number;
  readonly groupPid?: number | undefined;
  readonly rootPid: number;
  readonly isChildAlive: () => boolean;
  readonly rootBirth: BirthIdentity | null;
  readonly knownBirths: Map<number, BirthIdentity>;
  readonly probes?: OwnedMemberProbes | undefined;
  readonly maxRounds: number;
  readonly pauseMs: number;
  readonly signalMember?: (member: VerifiedOwnedMember, signal: NodeJS.Signals) => void;
  readonly signalRoot?: () => void;
  readonly killProcess?: (pid: number, signal: NodeJS.Signals) => void;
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
  const groupPid = input.groupPid ?? input.selfPid;
  const doSignal =
    input.signalMember ??
    ((member: VerifiedOwnedMember, sig: NodeJS.Signals) =>
      signalVerifiedMember(member, sig, probes, groupPid, input.killProcess));
  let observationGap = false;
  for (let round = 0; round <= input.maxRounds; round += 1) {
    const childAlive = input.isChildAlive();
    const inspected = collectOwnedMembers({
      selfPid: input.selfPid,
      groupPid,
      rootPid: input.rootPid,
      childAlive,
      rootBirth: input.rootBirth,
      knownBirths: input.knownBirths,
      probes,
    });
    observationGap = merge_observation_gap(observationGap, inspected.stepDecision, inspected.probeFailed);
    if (!inspected.ok) {
      if (childAlive) {
        if (input.signalRoot !== undefined) {
          input.signalRoot();
        } else if (input.rootBirth !== null) {
          doSignal(
            {
              pid: input.rootPid,
              birthUs: input.rootBirth.birthUs,
              precision: input.rootBirth.precision,
              inGroup: true,
            },
            'SIGKILL',
          );
        }
      }
      return { ok: false, reason: inspected.reason };
    }
    const inGroupCount = inspected.inGroupSurvivors + (childAlive ? 1 : 0);
    const verdict = decide_lock_retirement(inGroupCount, inspected.outsideGroupSurvivors, observationGap, false, true);
    if (verdict.$ === 'ClearOwner') {
      return { ok: true };
    }
    for (const member of inspected.members) {
      doSignal(member, 'SIGKILL');
    }
    if (childAlive) {
      if (input.signalRoot !== undefined) {
        input.signalRoot();
      } else if (input.rootBirth !== null) {
        doSignal(
          { pid: input.rootPid, birthUs: input.rootBirth.birthUs, precision: input.rootBirth.precision, inGroup: true },
          'SIGKILL',
        );
      }
    }
    if (round >= input.maxRounds) {
      const survivors = inspected.members.map((m) => m.pid);
      if (childAlive && !survivors.includes(input.rootPid)) survivors.unshift(input.rootPid);
      return {
        ok: false,
        reason: `members-left in group ${groupPid}: [${survivors.join(', ')}]`,
      };
    }
    await new Promise<void>((done) => setTimeout(done, input.pauseMs));
  }
  return { ok: false, reason: `members-left in group ${groupPid}` };
}

const defaultKillProcess = (pid: number, signal: NodeJS.Signals): void => {
  process.kill(pid, signal);
};

/**
 * Re-verify `pid`'s current birth identity AND (when coarse 1-second `ps lstart` precision applies)
 * current process-group membership together from a single fresh snapshot immediately before
 * signalling it (guards against PID reuse and stale group membership). Refuses to signal an
 * outside-group or group-changed PID whose birth was verified only at coarse 1-second granularity.
 */
export function signalVerifiedMember(
  member: VerifiedOwnedMember,
  signal: NodeJS.Signals,
  probes: OwnedMemberProbes = HOST_OWNED_MEMBER_PROBES,
  groupPid?: number,
  killProcess: (pid: number, sig: NodeJS.Signals) => void = defaultKillProcess,
): boolean {
  const fresh = probes.beginPass !== undefined ? probes.beginPass() : probes;
  const current = fresh.startedUs(member.pid);
  if (current.kind !== 'ok') {
    return false;
  }
  let currentInGroup = false;
  if (member.precision === 's' || current.precision === 's') {
    if (groupPid === undefined || fresh.groupPids === null) {
      return false;
    }
    const groupRes = fresh.groupPids(groupPid);
    if (groupRes.kind !== 'ok') {
      return false;
    }
    currentInGroup = groupRes.pids.includes(member.pid);
  } else {
    currentInGroup = member.inGroup;
  }
  const cmp = compareBirthIdentity(
    { birthUs: member.birthUs, precision: member.precision },
    { birthUs: current.birthUs, precision: current.precision },
    false,
    currentInGroup,
  );
  if (cmp !== 'match') {
    return false;
  }
  try {
    killProcess(member.pid, signal);
    return true;
  } catch {
    // Process exited between birth check and kill.
    return false;
  }
}
