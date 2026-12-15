import { readFileSync } from 'node:fs';
import { availableParallelism } from 'node:os';

const CPUINFO = '/proc/cpuinfo';

/**
 * Physical CPU cores described by Linux `/proc/cpuinfo`, excluding SMT/hyperthreads.
 * Returns `null` when the kernel does not report core topology (e.g. minimal ARM64/VM cpuinfo).
 */
export function parseLinuxPhysicalCores(cpuinfo: string): number | null {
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
  // Inside Linux containers with LXCFS (e.g. Incus `limits.cpu`), `/proc/cpuinfo`
  // exposes only the transient cpuset subset of logical CPUs (often sibling HT pairs
  // from one socket), making `corePairs.size` half the container's allotted vCPUs
  // while `cpu cores` still reports the socket's real physical core count. Taking
  // the max before clamping by `availableParallelism()` preserves bare-metal SMT
  // deduplication (32 physical on 64-thread host) without halving container vCPUs.
  const physical = Math.max(corePairs.size, socketTotal);
  return physical > 0 ? physical : null;
}

function readCpuinfoSync(): string | null {
  try {
    return readFileSync(CPUINFO, 'utf8');
  } catch {
    return null;
  }
}

export interface PhysicalCoresOptions {
  readonly platform?: NodeJS.Platform;
  readonly logical?: number;
  readonly readCpuinfo?: () => string | null;
}

/**
 * Physical core count for CPU pool and runner sizing, clamped to `os.availableParallelism()` so
 * cpuset/affinity ceilings narrower than physical cores are respected while hyperthreads on SMT
 * Linux hosts are not double-counted as independent cores.
 */
export function physicalCores(options?: PhysicalCoresOptions): number {
  const logical = Math.max(1, options?.logical ?? availableParallelism());
  if ((options?.platform ?? process.platform) !== 'linux') {
    return logical;
  }
  const cpuinfo = (options?.readCpuinfo ?? readCpuinfoSync)();
  if (cpuinfo === null) return logical;
  const physical = parseLinuxPhysicalCores(cpuinfo);
  return physical === null ? logical : Math.min(physical, logical);
}
