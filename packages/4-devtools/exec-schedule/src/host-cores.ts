import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { availableParallelism } from 'node:os';
import type { CheckFree, NoThrow } from '@smoothbricks/aspects';

const CPUINFO = '/proc/cpuinfo';
const SYSFS_CPU_DIR = '/sys/devices/system/cpu';

/**
 * Physical CPU cores described by Linux `/proc/cpuinfo`, excluding SMT/hyperthreads.
 * Returns `null` when the kernel does not report core topology (e.g. minimal ARM64/VM cpuinfo).
 */
/** @checkfree */
export function parseLinuxPhysicalCores(cpuinfo: string): NoThrow<CheckFree<number | null>> {
  const corePairs = new Set<string>();
  const socketCores = new Map<string, number>();

  for (const stanza of cpuinfo.split(/\n\s*\n/)) {
    const physicalId = /^physical id\s*:\s*(\d+)\s*$/m.exec(stanza)?.[1];
    const coreId = /^core id\s*:\s*(\d+)\s*$/m.exec(stanza)?.[1];
    const cpuCores = /^cpu cores\s*:\s*(\d+)\s*$/m.exec(stanza)?.[1];
    if (physicalId !== undefined && coreId !== undefined) {
      corePairs.add(`${physicalId}:${coreId}`);
    }
    if (physicalId !== undefined && cpuCores !== undefined) {
      const count = Number(cpuCores);
      if (Number.isSafeInteger(count) && count > 0) {
        socketCores.set(physicalId, count);
      }
    }
  }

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
