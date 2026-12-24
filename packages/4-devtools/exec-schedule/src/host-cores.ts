import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { availableParallelism } from 'node:os';
import type { CheckFree, Int32, NoThrow } from '@smoothbricks/aspects';

const CPUINFO = '/proc/cpuinfo';
const SYSFS_CPU_DIR = '/sys/devices/system/cpu';

/**
 * Physical CPU cores described by Linux `/proc/cpuinfo`, excluding SMT/hyperthreads.
 * Returns `null` when the kernel does not report core topology (e.g. minimal ARM64/VM cpuinfo).
 */
/** @checkfree */
function parseTrimmedUint(line: string, start: Int32, end: Int32): NoThrow<CheckFree<Int32>> {
  let lo: Int32 = start;
  let hi: Int32 = end;
  while (lo < hi) {
    const ch: Int32 = line.charCodeAt(lo) | 0;
    if (ch !== 32 && ch !== 9 && ch !== 13) break;
    lo = (lo + 1) | 0;
  }
  while (hi > lo) {
    const ch: Int32 = line.charCodeAt((hi - 1) | 0) | 0;
    if (ch !== 32 && ch !== 9 && ch !== 13) break;
    hi = (hi - 1) | 0;
  }
  if (lo >= hi) return -1;
  let acc = 0;
  for (let i: Int32 = lo; i < hi; i = (i + 1) | 0) {
    const d: Int32 = ((line.charCodeAt(i) | 0) - 48) | 0;
    if (d < 0 || d > 9) return -1;
    acc = acc * 10 + d;
    if (acc > 0x3fffffff) return -1;
  }
  return acc | 0;
}

/** @checkfree */
function matchKeyBeforeColon(src: string, lineStart: Int32, colonIdx: Int32, key: string): NoThrow<CheckFree<boolean>> {
  let lo: Int32 = lineStart;
  while (lo < colonIdx) {
    const ch: Int32 = src.charCodeAt(lo) | 0;
    if (ch !== 32 && ch !== 9) break;
    lo = (lo + 1) | 0;
  }
  let hi: Int32 = colonIdx;
  while (hi > lo) {
    const ch: Int32 = src.charCodeAt((hi - 1) | 0) | 0;
    if (ch !== 32 && ch !== 9) break;
    hi = (hi - 1) | 0;
  }
  const kLen: Int32 = key.length | 0;
  if (((hi - lo) | 0) !== kLen) return false;
  for (let i: Int32 = 0; i < kLen; i = (i + 1) | 0) {
    if ((src.charCodeAt((lo + i) | 0) | 0) !== (key.charCodeAt(i) | 0)) return false;
  }
  return true;
}

/** @checkfree */
export function parseLinuxPhysicalCores(cpuinfo: string): NoThrow<CheckFree<number | null>> {
  const corePairs = new Set<string>();
  const socketCores = new Map<number, number>();
  const len: Int32 = cpuinfo.length | 0;
  let pos: Int32 = 0;
  let physicalId: Int32 = -1;
  let coreId: Int32 = -1;
  let cpuCores: Int32 = -1;

  const flushStanza = (): void => {
    if (physicalId >= 0 && coreId >= 0) corePairs.add(`${physicalId}:${coreId}`);
    if (physicalId >= 0 && cpuCores > 0) socketCores.set(physicalId, cpuCores);
    physicalId = -1;
    coreId = -1;
    cpuCores = -1;
  };

  while (pos <= len) {
    let nl: Int32 = cpuinfo.indexOf('\n', pos) | 0;
    if (nl < 0) nl = len;
    let isBlank = true;
    for (let i: Int32 = pos; i < nl; i = (i + 1) | 0) {
      const ch: Int32 = cpuinfo.charCodeAt(i) | 0;
      if (ch !== 32 && ch !== 9 && ch !== 13) {
        isBlank = false;
        break;
      }
    }
    if (isBlank) {
      flushStanza();
    } else {
      const colon: Int32 = cpuinfo.indexOf(':', pos) | 0;
      if (colon >= pos && colon < nl) {
        const val: Int32 = parseTrimmedUint(cpuinfo, (colon + 1) | 0, nl);
        if (val >= 0) {
          if (matchKeyBeforeColon(cpuinfo, pos, colon, 'physical id')) physicalId = val;
          else if (matchKeyBeforeColon(cpuinfo, pos, colon, 'core id')) coreId = val;
          else if (matchKeyBeforeColon(cpuinfo, pos, colon, 'cpu cores')) cpuCores = val;
        }
      }
    }
    if (nl >= len) break;
    pos = (nl + 1) | 0;
  }
  flushStanza();

  let socketTotal = 0;
  for (const count of socketCores.values()) socketTotal += count;
  const physical = Math.max(corePairs.size, socketTotal);
  return physical > 0 ? physical : null;
}

/**
 * Count unique `(physical_package_id, core_id)` pairs under `/sys/devices/system/cpu`.
 * Returns `null` when sysfs topology is absent or unreadable.
 */
export function readLinuxSysfsPhysicalCores(): number | null {
  if (!existsSync(SYSFS_CPU_DIR)) return null;
  try {
    const entries = readdirSync(SYSFS_CPU_DIR);
    const seen = new Set<string>();
    for (const name of entries) {
      if (!/^cpu\d+$/.test(name)) continue;
      try {
        const coreRaw = readFileSync(`${SYSFS_CPU_DIR}/${name}/topology/core_id`, 'utf8').trim();
        if (!/^\d+$/.test(coreRaw)) continue;
        let pkgRaw = '0';
        try {
          const parsedPkg = readFileSync(`${SYSFS_CPU_DIR}/${name}/topology/physical_package_id`, 'utf8').trim();
          if (/^\d+$/.test(parsedPkg)) pkgRaw = parsedPkg;
        } catch {
          // Single-socket kernels may omit physical_package_id.
        }
        seen.add(`${pkgRaw}:${coreRaw}`);
      } catch {
        // Offline or virtual CPU without topology files.
      }
    }
    return seen.size > 0 ? seen.size : null;
  } catch {
    return null;
  }
}

function readCpuinfoSync(): string | null {
  try {
    return readFileSync(CPUINFO, 'utf8');
  } catch {
    return null;
  }
}

let cachedLinuxPhysicalTopology: number | null | undefined;

function readStaticLinuxPhysicalTopology(): number | null {
  if (cachedLinuxPhysicalTopology !== undefined) {
    return cachedLinuxPhysicalTopology;
  }
  const sysfs = readLinuxSysfsPhysicalCores();
  const cpuinfo = readCpuinfoSync();
  const parsedCpuinfo = cpuinfo === null ? null : parseLinuxPhysicalCores(cpuinfo);
  cachedLinuxPhysicalTopology =
    sysfs !== null && parsedCpuinfo !== null ? Math.max(sysfs, parsedCpuinfo) : (sysfs ?? parsedCpuinfo);
  return cachedLinuxPhysicalTopology;
}

export interface PhysicalCoresOptions {
  readonly platform?: NodeJS.Platform;
  readonly logical?: number;
  readonly readCpuinfo?: () => string | null;
  readonly readSysfsCores?: () => number | null;
}

/**
 * Physical core count for CPU pool and runner sizing, clamped to `os.availableParallelism()` so
 * cpuset/affinity ceilings narrower than physical cores are respected while hyperthreads on SMT
 * Linux hosts are not double-counted as independent cores.
 *
 * Host physical core topology is cached once per process/worker so hot-path callers (such as
 * dynamic container cpuset checks) pay only a single `os.availableParallelism()` syscall instead
 * of hundreds of synchronous sysfs reads.
 */
export function physicalCores(options?: PhysicalCoresOptions): number {
  const logical = Math.max(1, options?.logical ?? availableParallelism());
  if ((options?.platform ?? process.platform) !== 'linux') {
    return logical;
  }
  if (options?.readCpuinfo !== undefined) {
    const cpuinfo = options.readCpuinfo();
    if (cpuinfo === null) return logical;
    const physical = parseLinuxPhysicalCores(cpuinfo);
    return physical === null ? logical : Math.min(physical, logical);
  }
  if (options?.readSysfsCores !== undefined) {
    const sysfs = options.readSysfsCores();
    const cpuinfo = readCpuinfoSync();
    const parsedCpuinfo = cpuinfo === null ? null : parseLinuxPhysicalCores(cpuinfo);
    const physical =
      sysfs !== null && parsedCpuinfo !== null ? Math.max(sysfs, parsedCpuinfo) : (sysfs ?? parsedCpuinfo);
    return physical === null ? logical : Math.min(physical, logical);
  }
  const physical = readStaticLinuxPhysicalTopology();
  return physical === null ? logical : Math.min(physical, logical);
}
