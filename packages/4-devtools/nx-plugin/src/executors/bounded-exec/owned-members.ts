import { execFileSync } from 'node:child_process';
import { readdirSync, readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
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
 * Parse `ps -o pid=,ppid=,pgid=,lstart= -p <pid>` stdout strictly: NEVER silently skips malformed
 * rows, returning `{ ok: false, reason: 'malformed-proc-row: ...' }` so callers fail closed into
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

/**
 * Parse newline-delimited PIDs from scoped `pgrep -g <pgid>` or `pgrep -P <pid>` output strictly:
 * rejects any non-integer or out-of-range line so callers fail closed into `observationGap`.
 */
export function parsePgrepPids(stdout: string): PidListProbeResult {
  const pids: number[] = [];
  for (const rawLine of stdout.split('\n')) {
    const line = rawLine.trim();
    if (line.length === 0) continue;
    if (!/^\d+$/.test(line)) {
      return { kind: 'error', reason: `malformed-proc-row: invalid macOS pgrep pid ${JSON.stringify(line)}` };
    }
    const pid = Number(line);
    if (!Number.isSafeInteger(pid) || pid <= 0) {
      return { kind: 'error', reason: `malformed-proc-row: out-of-range macOS pgrep pid ${JSON.stringify(line)}` };
    }
    pids.push(pid);
  }
  return { kind: 'ok', pids };
}

function readExecExit(
  error: unknown,
): { readonly status: number | null; readonly stdout: string; readonly stderr: string } | null {
  if (!(error instanceof Error)) return null;
  const rawStatus = 'status' in error ? Reflect.get(error, 'status') : undefined;
  const status = typeof rawStatus === 'number' ? rawStatus : null;
  const rawStdout = 'stdout' in error ? Reflect.get(error, 'stdout') : undefined;
  const rawStderr = 'stderr' in error ? Reflect.get(error, 'stderr') : undefined;
  const stdout =
    typeof rawStdout === 'string' ? rawStdout : Buffer.isBuffer(rawStdout) ? rawStdout.toString('utf8') : '';
  const stderr =
    typeof rawStderr === 'string' ? rawStderr : Buffer.isBuffer(rawStderr) ? rawStderr.toString('utf8') : '';
  return { status, stdout, stderr };
}

const DARWIN_PROBE_ENV = (): NodeJS.ProcessEnv => ({
  ...process.env,
  COMMAND_MODE: 'unix2003',
  LC_ALL: 'C',
  TZ: 'UTC',
});

/** `PROC_PIDTBSDINFO` flavor for `proc_pidinfo`; `sizeof(struct proc_bsdinfo)` is 136 bytes on macOS LP64. */
const PROC_PIDTBSDINFO = 3;
const PROC_BSDINFO_BYTES = 136;
const PROC_BSDINFO_START_SEC_OFFSET = 120;
const PROC_BSDINFO_START_USEC_OFFSET = 128;
const DARWIN_ESRCH = 3;
const MAX_LIBPROC_PID_BUFFER_LEN = 0x0400_0000;

export interface DarwinLibprocListCall {
  readonly count: number;
  readonly errno: number;
}

export interface DarwinLibprocPidInfoCall {
  readonly written: number;
  readonly errno: number;
}

/**
 * Low-level Darwin `libproc` syscall surface with atomic per-call `errno` capture, matching
 * `@smoothbricks/procinfo`'s `listed_pids` and `bsd_info` contract 1:1.
 */
export interface DarwinLibprocApi {
  readonly listGroup: (pgid: number, buf: Int32Array) => DarwinLibprocListCall;
  readonly listChildren: (pid: number, buf: Int32Array) => DarwinLibprocListCall;
  readonly pidBsdInfo: (pid: number, buf: Uint8Array) => DarwinLibprocPidInfoCall;
}

/**
 * Build strictly scoped Darwin probes on top of an atomic-`errno` `DarwinLibprocApi`:
 * - `count <= 0` returns empty ONLY when `count === 0 && errno === 0` (so `EPERM` etc. NEVER masquerade as empty).
 * - Rejects any returned PID `<= 0` with `malformed-proc-row`.
 * - `startedUs` returns `{ kind: 'gone' }` ONLY when `proc_pidinfo` itself reports `errno === ESRCH (3)`.
 * - `childPids` distinguishes gone vs childless ONLY after `count === 0 && errno === 0`, using `startedUs`'s own `ESRCH`.
 */
export function createDarwinLibprocProbes(api: DarwinLibprocApi): DarwinScopedProbes {
  let pidBuf = new Int32Array(32);
  const bsdBuf = new Uint8Array(PROC_BSDINFO_BYTES);
  const bsdView = new DataView(bsdBuf.buffer, bsdBuf.byteOffset, bsdBuf.byteLength);

  const listPids = (kind: 'group' | 'child', target: number): PidListProbeResult => {
    const label = kind === 'group' ? 'proc_listpgrppids' : 'proc_listchildpids';
    for (;;) {
      const { count, errno } = kind === 'group' ? api.listGroup(target, pidBuf) : api.listChildren(target, pidBuf);
      if (count <= 0) {
        if (count === 0 && errno === 0) {
          return { kind: 'ok', pids: [] };
        }
        return { kind: 'error', reason: `${label}(${target}) failed (count=${count}, errno=${errno})` };
      }
      if (count < pidBuf.length) {
        const pids = Array.from(pidBuf.subarray(0, count));
        for (const pid of pids) {
          if (!Number.isSafeInteger(pid) || pid <= 0) {
            return {
              kind: 'error',
              reason: `malformed-proc-row: ${label}(${target}) returned invalid pid ${String(pid)}`,
            };
          }
        }
        return { kind: 'ok', pids };
      }
      const nextLen = pidBuf.length * 2;
      if (nextLen > MAX_LIBPROC_PID_BUFFER_LEN) {
        return { kind: 'error', reason: `${label}(${target}) buffer overflowed` };
      }
      pidBuf = new Int32Array(nextLen);
    }
  };

  const startedUs = (pid: number): BirthProbeResult => {
    bsdBuf.fill(0);
    const { written, errno } = api.pidBsdInfo(pid, bsdBuf);
    if (written === PROC_BSDINFO_BYTES) {
      const sec = bsdView.getBigUint64(PROC_BSDINFO_START_SEC_OFFSET, true);
      const usec = bsdView.getBigUint64(PROC_BSDINFO_START_USEC_OFFSET, true);
      const birthUs = Number(sec * 1_000_000n + usec);
      if (!Number.isSafeInteger(birthUs) || birthUs < 0) {
        return { kind: 'error', reason: `malformed-proc-row: out-of-range libproc start time for pid ${pid}` };
      }
      return { kind: 'ok', birthUs, precision: 'us' };
    }
    if (written > 0) {
      return {
        kind: 'error',
        reason: `malformed-proc-row: proc_pidinfo(${pid}) returned ${written} bytes, expected ${PROC_BSDINFO_BYTES}`,
      };
    }
    if (errno === DARWIN_ESRCH) {
      return { kind: 'gone' };
    }
    return { kind: 'error', reason: `proc_pidinfo(${pid}) failed (written=${written}, errno=${errno})` };
  };

  return {
    groupPids: (pgid: number): PidListProbeResult => listPids('group', pgid),
    childPids: (pid: number): PidListProbeResult => {
      const res = listPids('child', pid);
      if (res.kind !== 'ok' || res.pids.length > 0) return res;
      const birth = startedUs(pid);
      if (birth.kind === 'gone') return { kind: 'gone' };
      if (birth.kind === 'error') return birth;
      return { kind: 'ok', pids: [] };
    },
    startedUs,
  };
}

let cachedDarwinLibprocApi: DarwinLibprocApi | null | undefined;

function loadDarwinLibprocApi(): DarwinLibprocApi | null {
  if (cachedDarwinLibprocApi !== undefined) return cachedDarwinLibprocApi;
  let rawFfi: unknown;
  try {
    const req = createRequire(import.meta.url);
    const bunFfi = 'bun:ffi';
    rawFfi = req(bunFfi);
  } catch {
    cachedDarwinLibprocApi = null;
    return null;
  }
  if (typeof rawFfi !== 'object' || rawFfi === null) {
    cachedDarwinLibprocApi = null;
    return null;
  }
  const cc: unknown = Reflect.get(rawFfi, 'cc');
  const ptr: unknown = Reflect.get(rawFfi, 'ptr');
  if (typeof cc !== 'function' || typeof ptr !== 'function') {
    cachedDarwinLibprocApi = null;
    return null;
  }

  let opened: unknown;
  try {
    const shimPath = fileURLToPath(new URL('../../../runtime/darwin-libproc-shim.c', import.meta.url));
    opened = cc({
      source: shimPath,
      library: ['proc'],
      symbols: {
        lp_list_pgrp: { args: ['i32', 'ptr', 'i32', 'ptr'], returns: 'i32' },
        lp_list_child: { args: ['i32', 'ptr', 'i32', 'ptr'], returns: 'i32' },
        lp_pidinfo: { args: ['i32', 'i32', 'u64', 'ptr', 'i32', 'ptr'], returns: 'i32' },
      },
    });
  } catch {
    cachedDarwinLibprocApi = null;
    return null;
  }
  if (typeof opened !== 'object' || opened === null) {
    cachedDarwinLibprocApi = null;
    return null;
  }
  const symbols: unknown = Reflect.get(opened, 'symbols');
  if (typeof symbols !== 'object' || symbols === null) {
    cachedDarwinLibprocApi = null;
    return null;
  }
  const listGroup: unknown = Reflect.get(symbols, 'lp_list_pgrp');
  const listChild: unknown = Reflect.get(symbols, 'lp_list_child');
  const pidInfo: unknown = Reflect.get(symbols, 'lp_pidinfo');
  if (typeof listGroup !== 'function' || typeof listChild !== 'function' || typeof pidInfo !== 'function') {
    cachedDarwinLibprocApi = null;
    return null;
  }

  const errnoBuf = new Int32Array(1);
  const readAddress = (view: ArrayBufferView): number | null => {
    const addr: unknown = ptr(view);
    return typeof addr === 'number' ? addr : null;
  };

  const invokeList = (kind: 'group' | 'child', target: number, buf: Int32Array): DarwinLibprocListCall => {
    const bufAddr = readAddress(buf);
    const errAddr = readAddress(errnoBuf);
    if (bufAddr === null || errAddr === null) return { count: -1, errno: -1 };
    errnoBuf[0] = 0;
    const count: unknown =
      kind === 'group'
        ? listGroup(target, bufAddr, buf.byteLength, errAddr)
        : listChild(target, bufAddr, buf.byteLength, errAddr);
    return { count: typeof count === 'number' ? count : -1, errno: errnoBuf[0] ?? -1 };
  };

  cachedDarwinLibprocApi = {
    listGroup: (pgid, buf) => invokeList('group', pgid, buf),
    listChildren: (pid, buf) => invokeList('child', pid, buf),
    pidBsdInfo: (pid, buf) => {
      const bufAddr = readAddress(buf);
      const errAddr = readAddress(errnoBuf);
      if (bufAddr === null || errAddr === null) return { written: -1, errno: -1 };
      errnoBuf[0] = 0;
      // Argument `1n` matches `procinfo` (`findzomb = 1`) so exited-but-unreaped zombies are read too.
      const written: unknown = pidInfo(pid, PROC_PIDTBSDINFO, 1n, bufAddr, buf.byteLength, errAddr);
      return { written: typeof written === 'number' ? written : -1, errno: errnoBuf[0] ?? -1 };
    },
  };
  return cachedDarwinLibprocApi;
}

function execDarwinPsGroup(pgid: number): string {
  return execFileSync('ps', ['-o', 'pid=,ppid=,pgid=,lstart=', '-g', String(pgid)], {
    encoding: 'utf8',
    env: DARWIN_PROBE_ENV(),
    maxBuffer: 4 * 1024 * 1024,
    timeout: 5_000,
  });
}

/**
 * Enumerate live PIDs in macOS process group `pgid` via `COMMAND_MODE=unix2003 ps -g <pgid>`,
 * validating that every returned row actually belongs to `pgid`.
 */
export function readDarwinGroupPids(
  pgid: number,
  runPs: (targetPgid: number) => string = execDarwinPsGroup,
): PidListProbeResult {
  let out: string;
  try {
    out = runPs(pgid);
  } catch (error) {
    const exit = readExecExit(error);
    if (exit !== null && exit.status === 1 && exit.stdout.trim() === '' && exit.stderr.trim() === '') {
      return { kind: 'ok', pids: [] };
    }
    return { kind: 'error', reason: `could not read macOS process group ${pgid}: ${describeError(error)}` };
  }
  const parsed = parseDarwinPsTable(out);
  if (!parsed.ok) return { kind: 'error', reason: parsed.reason };
  for (const row of parsed.rows) {
    if (row.pgid !== pgid) {
      return {
        kind: 'error',
        reason: `malformed-proc-row: macOS ps -g ${pgid} returned pid ${row.pid} with mismatched pgid ${row.pgid}`,
      };
    }
  }
  return { kind: 'ok', pids: parsed.rows.map((row) => row.pid) };
}

function readDarwinPsPid(pid: number): BirthProbeResult {
  let out: string;
  try {
    out = execFileSync('ps', ['-o', 'pid=,ppid=,pgid=,lstart=', '-p', String(pid)], {
      encoding: 'utf8',
      env: DARWIN_PROBE_ENV(),
      maxBuffer: 1024 * 1024,
      timeout: 5_000,
    });
  } catch (error) {
    const exit = readExecExit(error);
    if (exit !== null && exit.status === 1 && exit.stdout.trim() === '' && exit.stderr.trim() === '') {
      return { kind: 'gone' };
    }
    return { kind: 'error', reason: `could not read macOS ps for pid ${pid}: ${describeError(error)}` };
  }
  const parsed = parseDarwinPsTable(out);
  if (!parsed.ok) return { kind: 'error', reason: parsed.reason };
  if (parsed.rows.length === 0) return { kind: 'gone' };
  const row = parsed.rows[0];
  if (parsed.rows.length !== 1 || row === undefined || row.pid !== pid) {
    return {
      kind: 'error',
      reason: `malformed-proc-row: unexpected macOS ps -p ${pid} row count (${parsed.rows.length})`,
    };
  }
  return { kind: 'ok', birthUs: row.birthUs, precision: 's' };
}

function readDarwinChildPids(pid: number, readPidBirth: (targetPid: number) => BirthProbeResult): PidListProbeResult {
  let out: string;
  try {
    out = execFileSync('pgrep', ['-P', String(pid)], {
      encoding: 'utf8',
      env: DARWIN_PROBE_ENV(),
      maxBuffer: 4 * 1024 * 1024,
      timeout: 5_000,
    });
  } catch (error) {
    const exit = readExecExit(error);
    if (exit !== null && exit.status === 1 && exit.stdout.trim() === '' && exit.stderr.trim() === '') {
      const birth = readPidBirth(pid);
      if (birth.kind === 'gone') return { kind: 'gone' };
      if (birth.kind === 'error') return birth;
      return { kind: 'ok', pids: [] };
    }
    return { kind: 'error', reason: `could not read macOS child processes of pid ${pid}: ${describeError(error)}` };
  }
  return parsePgrepPids(out);
}

/**
 * Strictly scoped per-PID/PGID macOS OS probes (native `libproc` with atomic `errno` when on Bun,
 * else scoped `COMMAND_MODE=unix2003 ps -g`/`ps -p`/`pgrep -P`), never scanning unrelated host processes.
 */
export interface DarwinScopedProbes {
  readonly groupPids: (pgid: number) => PidListProbeResult;
  readonly childPids: (pid: number) => PidListProbeResult;
  readonly startedUs: (pid: number) => BirthProbeResult;
}

function createDarwinOsProbes(): DarwinScopedProbes {
  const api = loadDarwinLibprocApi();
  if (api !== null) return createDarwinLibprocProbes(api);
  return {
    groupPids: (pgid: number) => readDarwinGroupPids(pgid),
    childPids: (pid: number) => readDarwinChildPids(pid, readDarwinPsPid),
    startedUs: (pid: number) => readDarwinPsPid(pid),
  };
}

function buildDarwinPassProbes(scoped: DarwinScopedProbes): OwnedMemberProbes {
  const groupCache = new Map<number, PidListProbeResult>();
  const childCache = new Map<number, PidListProbeResult>();
  const birthCache = new Map<number, BirthProbeResult>();
  return {
    platform: 'darwin',
    cheapGroupInPass: true,
    groupPids: (pgid: number): PidListProbeResult => {
      const cached = groupCache.get(pgid);
      if (cached !== undefined) return cached;
      const res = scoped.groupPids(pgid);
      groupCache.set(pgid, res);
      return res;
    },
    childPids: (pid: number): PidListProbeResult => {
      const cached = childCache.get(pid);
      if (cached !== undefined) return cached;
      const res = scoped.childPids(pid);
      childCache.set(pid, res);
      // Invalidate any pre-read birth for `pid` so the caller's post-read `startedUs(pid)`
      // genuinely re-verifies that `pid` did not disappear or recycle while reading its children.
      birthCache.delete(pid);
      return res;
    },
    startedUs: (pid: number): BirthProbeResult => {
      const cached = birthCache.get(pid);
      if (cached !== undefined) return cached;
      const res = scoped.startedUs(pid);
      birthCache.set(pid, res);
      return res;
    },
  };
}

/**
 * Darwin OS-native bootstrap probes backed by strictly scoped `pgrep -g`, `pgrep -P`, and
 * `ps -o pid=,ppid=,pgid=,lstart= -p <pid>` calls memoized per pass (`beginPass`), exposing honest
 * whole-second `precision: 's'` birth granularity with zero host-wide process census.
 */
export function createDarwinBootstrapProbes(scoped: DarwinScopedProbes = createDarwinOsProbes()): OwnedMemberProbes {
  return {
    platform: 'darwin',
    cheapGroupInPass: true,
    beginPass: () => buildDarwinPassProbes(scoped),
    groupPids: (pgid: number) => scoped.groupPids(pgid),
    childPids: (pid: number) => scoped.childPids(pid),
    startedUs: (pid: number) => scoped.startedUs(pid),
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
 * strictly scoped `pgrep -g`/`pgrep -P`/`ps -p` on macOS) during cold checkouts (e.g. while
 * building `procinfo:napi-*` itself). Still fails closed if the OS-native probe fails or returns
 * malformed rows.
 */
export function createHostOwnedMemberProbes(
  platform: NodeJS.Platform = process.platform,
  adapter: ProcinfoAdapter = {
    groupPids: defaultProcessGroups !== null ? (pgid: number) => defaultProcessGroups.pids(pgid) : null,
    childPids: (pid: number) => childPids(pid),
    startedUs: (pid: number) => startedUs(pid),
  },
  darwinScoped?: DarwinScopedProbes,
): OwnedMemberProbes {
  let fallback: OwnedMemberProbes | null = null;
  const getBootstrap = (): OwnedMemberProbes | null => {
    if (fallback !== null) return fallback;
    if (platform === 'linux') {
      fallback = createLinuxBootstrapProbes();
      return fallback;
    }
    if (platform === 'darwin') {
      fallback = createDarwinBootstrapProbes(darwinScoped);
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
