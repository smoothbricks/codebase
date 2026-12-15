import { readFile } from 'node:fs/promises';
import {
  type FileRead,
  linuxLiveUsage,
  linuxPeakBytes,
  linuxResidentUsage,
  linuxRunMemory,
  readLinuxFile,
  readLinuxFileSync,
} from '@smoothbricks/exec-schedule/host-memory-linux';
import { childPids } from '../../process-children.js';
import type { HostMemory } from './host-memory.js';

export { type FileRead, linuxLiveUsage, linuxResidentUsage, linuxRunMemory };

async function treeResidentBytes(root: number): Promise<number> {
  const seen = new Set<number>();
  let level = [root];
  let total = 0;
  while (level.length > 0) {
    const members = level.filter((pid) => !seen.has(pid));
    for (const pid of members) seen.add(pid);
    const [resident, children] = await Promise.all([Promise.all(members.map(residentBytes)), childPids(members)]);
    total += resident.reduce((sum, bytes) => sum + bytes, 0);
    level = children;
  }
  return total;
}

async function residentBytes(pid: number): Promise<number> {
  let status: string;
  try {
    status = await readFile(`/proc/${pid}/status`, 'utf8');
  } catch (error) {
    if (error instanceof Error && 'code' in error && (error.code === 'ENOENT' || error.code === 'ESRCH')) return 0;
    throw error;
  }
  const kib = /^VmRSS:\s+(\d+) kB$/m.exec(status)?.[1];
  return kib === undefined ? 0 : Number(kib) * 1024;
}

export const linuxMemory: HostMemory = {
  readRunMemory: () => linuxRunMemory(readLinuxFile),
  peakBytes: linuxPeakBytes,
  treeResidentBytes,
  residentUsage: (pid) => linuxResidentUsage(readLinuxFileSync, pid),
  liveUsage: (bound) => linuxLiveUsage(readLinuxFileSync, bound),
};
