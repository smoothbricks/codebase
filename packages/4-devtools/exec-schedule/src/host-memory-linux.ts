import { readFileSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { posix } from 'node:path';
import type { Acyclic } from '@smoothbricks/aspects';

/**
 * Zero-subprocess Linux host and cgroup v2 memory/telemetry readers:
 * - Ancestor cgroup v2 `memory.max` bounded by `/proc/meminfo` `MemTotal`.
 * - Live `anon + shmem` from cgroup `memory.stat` or `/proc/meminfo`.
 * - Effective available memory incorporating ZFS reclaimable ARC (`/proc/spl/kstat/zfs/arcstats`)
 *   and Linux `/proc/pressure/{cpu,memory}` PSI pressure damping.
 * - Leaf cgroup v2 telemetry reader (`memory.peak`, `memory.current`, `memory.events` `oom_kill`,
 *   `cpu.stat`, `io.stat`).
 */

const MEMINFO = '/proc/meminfo';
const CGROUP = '/proc/self/cgroup';
const MOUNTINFO = '/proc/self/mountinfo';
const ZFS_ARCSTATS = '/proc/spl/kstat/zfs/arcstats';
const PSI_CPU = '/proc/pressure/cpu';
const PSI_MEMORY = '/proc/pressure/memory';
const CGROUP_UNLIMITED_SENTINEL = 1_125_899_906_842_624n; // 1 PiB

export type FileRead =
  | { readonly ok: true; readonly text: string }
  | { readonly ok: false; readonly code: string; readonly message: string };

export interface LiveUsage extends Acyclic {
  readonly anon: number;
  readonly shmem: number;
  readonly source: string;
}

export type LiveUsageReading =
  { readonly ok: true; readonly usage: LiveUsage } | { readonly ok: false; readonly reason: string };

export type ResidentUsageReading =
  | { readonly ok: true; readonly bytes: number; readonly source: string }
  | { readonly ok: false; readonly reason: string };

export interface RunMemory extends Acyclic {
  readonly bytes: number;
  readonly source: string;
}

export interface RunMemoryError extends Acyclic {
  readonly operation: 'read-run-memory';
  readonly code: 'unreadable' | 'malformed' | 'unmounted' | 'unsupported-platform';
  readonly subject: string;
  readonly cause: string;
}

export type RunMemoryReading =
  { readonly ok: true; readonly memory: RunMemory } | { readonly ok: false; readonly error: RunMemoryError };

export interface PsiWindow extends Acyclic {
  readonly avg10: number;
  readonly avg60: number;
  readonly avg300: number;
  readonly totalUsec: number;
}

export interface PsiMetrics extends Acyclic {
  readonly some: PsiWindow;
  readonly full: PsiWindow | null;
}

export interface ZfsArcMemory extends Acyclic {
  readonly sizeBytes: number;
  readonly cMinBytes: number;
  readonly reclaimableBytes: number;
}

export interface EffectiveMemoryReading extends Acyclic {
  readonly memTotalBytes: number;
  readonly memAvailableBytes: number;
  readonly zfsReclaimableBytes: number;
  readonly cgroupLimitBytes: number | null;
  readonly cgroupCurrentBytes: number | null;
  readonly memoryPsi: PsiMetrics | null;
  readonly cpuPsi: PsiMetrics | null;
  readonly pressureFactor: number;
  readonly effectiveAvailableBytes: number;
}

export interface LeafCgroupStats {
  readonly memoryPeakBytes: number | null;
  readonly memoryCurrentBytes: number | null;
  readonly oomKillCount: number;
  readonly oomCount: number;
  readonly cpuUsageUsec: number | null;
  readonly cpuUserUsec: number | null;
  readonly cpuSystemUsec: number | null;
  readonly cpuNrThrottled: number | null;
  readonly cpuThrottledUsec: number | null;
  readonly ioReadBytes: number;
  readonly ioWriteBytes: number;
  readonly ioReadOps: number;
  readonly ioWriteOps: number;
}

const failed = (code: RunMemoryError['code'], subject: string, cause: string): RunMemoryReading => ({
  ok: false,
  error: { operation: 'read-run-memory', code, subject, cause },
});
const unreadable = (subject: string, read: Extract<FileRead, { ok: false }>): RunMemoryReading =>
  failed('unreadable', subject, `${read.code}: ${read.message}`);

const decodeOctal = (field: string): string =>
  field.replace(/\\([0-7]{3})/g, (_, octal: string) => String.fromCharCode(Number.parseInt(octal, 8)));

function cgroup2Mounts(mountinfo: string): { root: string; point: string }[] {
  const mounts: { root: string; point: string }[] = [];
  for (const line of mountinfo.split('\n')) {
    if (line.length === 0) continue;
    const fields = line.split(' ');
    const separator = fields.indexOf('-');
    if (separator !== -1 && separator + 1 < fields.length && fields.length > 4 && fields[separator + 1] === 'cgroup2') {
      const root = fields[3];
      const point = fields[4];
      if (root !== undefined && point !== undefined) {
        mounts.push({ root: decodeOctal(root), point: decodeOctal(point) });
      }
    }
  }
  return mounts;
}

/** Parse a cgroup v2/v1 memory limit string (`max` or >= 1 PiB sentinel -> `null`). */
export function parseCgroupMemoryMaxBytes(raw: string): bigint | null {
  const match = /^\s*(\d+)\s*$/.exec(raw);
  if (match?.[1] === undefined) return null;
  const val = BigInt(match[1]);
  if (val <= 0n || val >= CGROUP_UNLIMITED_SENTINEL) return null;
  return val;
}

export async function readLinuxFile(path: string): Promise<FileRead> {
  try {
    return { ok: true, text: await readFile(path, 'utf8') };
  } catch (error) {
    const code = error instanceof Error && 'code' in error && typeof error.code === 'string' ? error.code : 'EIO';
    return { ok: false, code, message: error instanceof Error ? error.message : String(error) };
  }
}

export function readLinuxFileSync(path: string): FileRead {
  try {
    return { ok: true, text: readFileSync(path, 'utf8') };
  } catch (error) {
    const code = error instanceof Error && 'code' in error && typeof error.code === 'string' ? error.code : 'EIO';
    return { ok: false, code, message: error instanceof Error ? error.message : String(error) };
  }
}

/** Least of `/proc/meminfo` `MemTotal` and every finite ancestor cgroup v2 `memory.max`. */
export async function linuxRunMemory(
  read: (path: string) => Promise<FileRead> = readLinuxFile,
): Promise<RunMemoryReading> {
  const meminfo = await read(MEMINFO);
  if (!meminfo.ok) return unreadable(MEMINFO, meminfo);
  const total = /^MemTotal:\s+(\d+) kB$/m.exec(meminfo.text)?.[1];
  if (total === undefined) return failed('malformed', MEMINFO, 'it names no MemTotal in kB');
  let least: RunMemory = { bytes: Number(total) * 1024, source: `${MEMINFO} MemTotal` };
  const cgroups = await read(CGROUP);
  if (!cgroups.ok) return unreadable(CGROUP, cgroups);
  const path = /^0::(\/.*)$/m.exec(cgroups.text)?.[1];
  if (path === undefined) {
    return { ok: true, memory: least };
  }
  const mounts = await read(MOUNTINFO);
  if (!mounts.ok) return unreadable(MOUNTINFO, mounts);
  const cgroupMounts = cgroup2Mounts(mounts.text);
  if (cgroupMounts.length === 0) {
    return { ok: true, memory: least };
  }
  const mount = cgroupMounts.find(({ root }) => root === '/' || path === root || path.startsWith(`${root}/`));
  if (mount === undefined) {
    return failed('unmounted', path, `${MOUNTINFO} lists no cgroup2 mount that shows the run's cgroup`);
  }
  const top = posix.resolve(mount.point);
  const own = posix.resolve(top, `.${mount.root === '/' ? path : path.slice(mount.root.length)}`);
  if (own !== top && !own.startsWith(`${top}/`)) {
    return failed('unmounted', path, `the run's cgroup lies outside the cgroup2 mount at ${top}`);
  }
  for (let directory = own; ;) {
    const file = posix.join(directory, 'memory.max');
    const limit = await read(file);
    if (limit.ok) {
      const value = limit.text.trim();
      if (value !== 'max') {
        if (!/^\d+$/.test(value)) {
          return failed('malformed', file, `it holds ${JSON.stringify(value)}, not max or bytes`);
        }
        if (BigInt(value) < BigInt(least.bytes)) least = { bytes: Number(value), source: file };
      }
    } else if (limit.code !== 'ENOENT') {
      return unreadable(file, limit);
    }
    if (directory === top) break;
    directory = posix.dirname(directory);
  }
  return { ok: true, memory: least };
}

/** Live `anon` and `shmem` from a cgroup's `memory.stat` or `/proc/meminfo`. */
export function linuxLiveUsage(read: (path: string) => FileRead, bound: string): LiveUsageReading {
  const cgroupLimit = '/memory.max';
  if (bound.endsWith(cgroupLimit)) {
    const file = `${bound.slice(0, -cgroupLimit.length)}/memory.stat`;
    const stat = read(file);
    if (!stat.ok) return { ok: false, reason: `${file}: ${stat.code}: ${stat.message}` };
    const [anon, shmem] = [/^anon (\d+)$/m.exec(stat.text)?.[1], /^shmem (\d+)$/m.exec(stat.text)?.[1]];
    return anon === undefined || shmem === undefined
      ? { ok: false, reason: `${file} names no anon and shmem in bytes` }
      : { ok: true, usage: { anon: Number(anon), shmem: Number(shmem), source: file } };
  }
  if (bound === `${MEMINFO} MemTotal`) {
    const info = read(MEMINFO);
    if (!info.ok) return { ok: false, reason: `${MEMINFO}: ${info.code}: ${info.message}` };
    const [anon, shmem] = [
      /^AnonPages:\s+(\d+) kB$/m.exec(info.text)?.[1],
      /^Shmem:\s+(\d+) kB$/m.exec(info.text)?.[1],
    ];
    return anon === undefined || shmem === undefined
      ? { ok: false, reason: `${MEMINFO} names no AnonPages and Shmem in kB` }
      : { ok: true, usage: { anon: Number(anon) * 1024, shmem: Number(shmem) * 1024, source: MEMINFO } };
  }
  return { ok: false, reason: `${bound} is no cgroup memory.max or meminfo bound` };
}

/** Single-process `VmRSS` from `/proc/<pid>/status`. */
export function linuxResidentUsage(read: (path: string) => FileRead, pid: number): ResidentUsageReading {
  const source = `/proc/${pid}/status`;
  const status = read(source);
  if (!status.ok) return { ok: false, reason: `${source}: ${status.code}: ${status.message}` };
  const kib = /^VmRSS:\s+(\d+) kB$/m.exec(status.text)?.[1];
  return kib === undefined
    ? { ok: false, reason: `${source} names no VmRSS in kB` }
    : { ok: true, bytes: Number(kib) * 1024, source };
}

/** Bun before 1.4.0 reports Linux's `ru_maxrss` in KiB; from 1.4.0 it reports bytes. */
export function linuxPeakBytes(maxRss: number, bunVersion: string): number {
  const version = /^(\d+)\.(\d+)\./.exec(bunVersion);
  if (version === null) {
    throw new Error(`Bun names its version ${JSON.stringify(bunVersion)}, which is no semver`);
  }
  const [major, minor] = [Number(version[1]), Number(version[2])];
  return major < 1 || (major === 1 && minor < 4) ? maxRss * 1024 : maxRss;
}

/** Parse `/proc/spl/kstat/zfs/arcstats` for current ARC size and reclaimable headroom (`max(0, size - c_min)`). */
export function parseZfsArcstats(text: string): ZfsArcMemory | null {
  const sizeStr = /^size\s+\d+\s+(\d+)\s*$/m.exec(text)?.[1];
  const cMinStr = /^c_min\s+\d+\s+(\d+)\s*$/m.exec(text)?.[1];
  if (sizeStr === undefined || cMinStr === undefined) return null;
  const sizeBytes = Number(sizeStr);
  const cMinBytes = Number(cMinStr);
  if (!Number.isFinite(sizeBytes) || !Number.isFinite(cMinBytes)) return null;
  return {
    sizeBytes,
    cMinBytes,
    reclaimableBytes: Math.max(0, sizeBytes - cMinBytes),
  };
}

function parsePsiLine(text: string, prefix: 'some' | 'full'): PsiWindow | null {
  const match = new RegExp(
    `^${prefix}\\s+avg10=([0-9.]+)\\s+avg60=([0-9.]+)\\s+avg300=([0-9.]+)\\s+total=(\\d+)`,
    'm',
  ).exec(text);
  if (match === null) return null;
  return {
    avg10: Number(match[1]),
    avg60: Number(match[2]),
    avg300: Number(match[3]),
    totalUsec: Number(match[4]),
  };
}

/** Parse Linux `/proc/pressure/{cpu,memory}` PSI metrics. */
export function parseLinuxPsi(text: string): PsiMetrics | null {
  const some = parsePsiLine(text, 'some');
  if (some === null) return null;
  return { some, full: parsePsiLine(text, 'full') };
}

/**
 * Compute effective available memory on Linux by combining `/proc/meminfo` `MemAvailable`,
 * ZFS reclaimable ARC (`size - c_min`), cgroup v2 headroom (`memory.max - memory.current`),
 * and PSI memory/CPU pressure damping (linearly reducing headroom when `memory.full.avg10` or
 * `memory.some.avg10` indicates kernel thrashing).
 */
export async function readLinuxEffectiveMemory(
  read: (path: string) => Promise<FileRead> = readLinuxFile,
): Promise<EffectiveMemoryReading | null> {
  const meminfo = await read(MEMINFO);
  if (!meminfo.ok) return null;
  const totalKib = /^MemTotal:\s+(\d+) kB$/m.exec(meminfo.text)?.[1];
  const availKib = /^MemAvailable:\s+(\d+) kB$/m.exec(meminfo.text)?.[1];
  if (totalKib === undefined || availKib === undefined) return null;
  const memTotalBytes = Number(totalKib) * 1024;
  const memAvailableBytes = Number(availKib) * 1024;

  const [arcRead, memPsiRead, cpuPsiRead, runMem] = await Promise.all([
    read(ZFS_ARCSTATS),
    read(PSI_MEMORY),
    read(PSI_CPU),
    linuxRunMemory(read),
  ]);
  const zfsArc = arcRead.ok ? parseZfsArcstats(arcRead.text) : null;
  const zfsReclaimableBytes = zfsArc?.reclaimableBytes ?? 0;
  const memoryPsi = memPsiRead.ok ? parseLinuxPsi(memPsiRead.text) : null;
  const cpuPsi = cpuPsiRead.ok ? parseLinuxPsi(cpuPsiRead.text) : null;

  let cgroupLimitBytes: number | null = null;
  let cgroupCurrentBytes: number | null = null;
  if (runMem.ok && runMem.memory.source.endsWith('/memory.max')) {
    cgroupLimitBytes = runMem.memory.bytes;
    const cgDir = runMem.memory.source.slice(0, -'/memory.max'.length);
    const curRead = await read(`${cgDir}/memory.current`);
    if (curRead.ok && /^\d+$/.test(curRead.text.trim())) {
      cgroupCurrentBytes = Number(curRead.text.trim());
    }
  }

  const hostPool = Math.min(memTotalBytes, memAvailableBytes + zfsReclaimableBytes);
  const cgroupHeadroom =
    cgroupLimitBytes !== null && cgroupCurrentBytes !== null
      ? Math.max(0, cgroupLimitBytes - cgroupCurrentBytes)
      : (cgroupLimitBytes ?? hostPool);
  const rawHeadroom = Math.min(hostPool, cgroupHeadroom);

  // Damp headroom smoothly under active memory thrashing (PSI full avg10 weighted 2x, some avg10 0.5x).
  const fullAvg10 = memoryPsi?.full?.avg10 ?? 0;
  const someAvg10 = memoryPsi?.some.avg10 ?? 0;
  const penalty = Math.min(0.85, (fullAvg10 * 2 + someAvg10 * 0.5) / 100);
  const pressureFactor = Math.max(0.15, 1 - penalty);
  const effectiveAvailableBytes = Math.floor(rawHeadroom * pressureFactor);

  return {
    memTotalBytes,
    memAvailableBytes,
    zfsReclaimableBytes,
    cgroupLimitBytes,
    cgroupCurrentBytes,
    memoryPsi,
    cpuPsi,
    pressureFactor,
    effectiveAvailableBytes,
  };
}

function parseSingleUint(read: FileRead): number | null {
  if (!read.ok) return null;
  const trimmed = read.text.trim();
  return /^\d+$/.test(trimmed) ? Number(trimmed) : null;
}

function parseKeyedUint(text: string, key: string): number | null {
  const match = new RegExp(`^${key}\\s+(\\d+)\\s*$`, 'm').exec(text);
  return match?.[1] === undefined ? null : Number(match[1]);
}

/**
 * Zero-subprocess leaf cgroup v2 telemetry reader: reads `memory.peak`, `memory.current`,
 * `memory.events` (`oom_kill`, `oom`), `cpu.stat`, and `io.stat` directly from `cgroupDir`.
 */
export function readLeafCgroupStats(
  cgroupDir: string,
  read: (path: string) => FileRead = readLinuxFileSync,
): LeafCgroupStats {
  const peak = parseSingleUint(read(posix.join(cgroupDir, 'memory.peak')));
  const current = parseSingleUint(read(posix.join(cgroupDir, 'memory.current')));
  const eventsRead = read(posix.join(cgroupDir, 'memory.events'));
  const cpuRead = read(posix.join(cgroupDir, 'cpu.stat'));
  const ioRead = read(posix.join(cgroupDir, 'io.stat'));

  let ioReadBytes = 0;
  let ioWriteBytes = 0;
  let ioReadOps = 0;
  let ioWriteOps = 0;
  if (ioRead.ok) {
    for (const line of ioRead.text.split('\n')) {
      const rb = /\brbytes=(\d+)/.exec(line)?.[1];
      const wb = /\bwbytes=(\d+)/.exec(line)?.[1];
      const ri = /\brios=(\d+)/.exec(line)?.[1];
      const wi = /\bwios=(\d+)/.exec(line)?.[1];
      if (rb !== undefined) ioReadBytes += Number(rb);
      if (wb !== undefined) ioWriteBytes += Number(wb);
      if (ri !== undefined) ioReadOps += Number(ri);
      if (wi !== undefined) ioWriteOps += Number(wi);
    }
  }

  return {
    memoryPeakBytes: peak,
    memoryCurrentBytes: current,
    oomKillCount: eventsRead.ok ? (parseKeyedUint(eventsRead.text, 'oom_kill') ?? 0) : 0,
    oomCount: eventsRead.ok ? (parseKeyedUint(eventsRead.text, 'oom') ?? 0) : 0,
    cpuUsageUsec: cpuRead.ok ? parseKeyedUint(cpuRead.text, 'usage_usec') : null,
    cpuUserUsec: cpuRead.ok ? parseKeyedUint(cpuRead.text, 'user_usec') : null,
    cpuSystemUsec: cpuRead.ok ? parseKeyedUint(cpuRead.text, 'system_usec') : null,
    cpuNrThrottled: cpuRead.ok ? parseKeyedUint(cpuRead.text, 'nr_throttled') : null,
    cpuThrottledUsec: cpuRead.ok ? parseKeyedUint(cpuRead.text, 'throttled_usec') : null,
    ioReadBytes,
    ioWriteBytes,
    ioReadOps,
    ioWriteOps,
  };
}
