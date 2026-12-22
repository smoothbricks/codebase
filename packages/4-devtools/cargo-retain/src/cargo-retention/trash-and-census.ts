import { randomUUID } from 'node:crypto';
import { closeSync, lstatSync, openSync, readdirSync, rmSync, statfsSync, writeSync } from 'node:fs';
import { lstat, mkdir, readdir, readFile, rename, rmdir, unlink } from 'node:fs/promises';
import { join } from 'node:path';
import { describeCause, errorCode, type Result } from '../errors.js';
import {
  type Bytes,
  type CountedInode,
  MANIFEST_NAME,
  type Moved,
  PRESSURE_PERCENT,
  type Reclaimable,
  type ReclaimReason,
  type Retained,
  type RetentionError,
  SECTOR,
  TRASH,
  type TrashManifest,
  validateManifest,
} from './types.js';

/**
 * Create `path`, failing if it exists, and write `text` into it.
 *
 * @param {string} path
 * @param {string} text
 */
export function writeNew(path: string, text: string): void {
  const fd = openSync(path, 'wx');
  try {
    writeSync(fd, text);
  } finally {
    closeSync(fd);
  }
}

/**
 * @param {string} path
 */
export async function lstatOrUndefined(path: string) {
  try {
    return await lstat(path);
  } catch (error) {
    if (errorCode(error) === 'ENOENT') return undefined;
    throw error;
  }
}

/**
 * @param {string} path
 */
export async function isFile(path: string): Promise<boolean> {
  return (await lstatOrUndefined(path))?.isFile() === true;
}

/**
 * @param {string} operation
 * @param {string} path
 */
export function ioError(operation: string, path: string, error: unknown): RetentionError {
  return { kind: 'io', operation, path, detail: describeCause(error) };
}

/**
 * Pre-unlink snapshot that folds `nlink === 1` files directly into `unsharedBytes` with zero
 * `${dev}:${ino}` string, `{ seen, nlink, blocks }` object, or `Map` allocations unless `linked` holds prior shared inodes.
 */
interface FastTreeCensus {
  readonly unsharedBytes: number;
  readonly sharedInodes: Map<string, CountedInode>;
  readonly unsharedKeysToClear: readonly string[];
}

/**
 * @param {string} path
 */
export function censusTreeFast(path: string, linked?: ReadonlyMap<string, number>): FastTreeCensus {
  const sharedInodes = new Map<string, CountedInode>();
  const unsharedKeysToClear: string[] = [];
  const checkLinked = linked !== undefined && linked.size > 0;
  const rootStats = lstatSync(path);
  if (!rootStats.isDirectory()) {
    if (rootStats.nlink === 1) {
      if (checkLinked) {
        const key = `${rootStats.dev}:${rootStats.ino}`;
        if (linked.has(key)) unsharedKeysToClear.push(key);
      }
      return { unsharedBytes: rootStats.blocks * SECTOR, sharedInodes, unsharedKeysToClear };
    }
    const key = `${rootStats.dev}:${rootStats.ino}`;
    sharedInodes.set(key, { seen: 1, nlink: rootStats.nlink, blocks: rootStats.blocks });
    return { unsharedBytes: 0, sharedInodes, unsharedKeysToClear };
  }
  let unsharedBytes = 0;
  const dirStack: string[] = [path];
  while (dirStack.length > 0) {
    const current = dirStack.pop();
    if (current === undefined) break;
    const entries = readdirSync(current, { withFileTypes: true });
    for (let i = entries.length - 1; i >= 0; i -= 1) {
      const dirent = entries[i];
      if (dirent === undefined) continue;
      const childPath = join(current, dirent.name);
      if (dirent.isDirectory()) {
        dirStack.push(childPath);
        continue;
      }
      const stats = lstatSync(childPath);
      if (stats.isDirectory()) {
        dirStack.push(childPath);
        continue;
      }
      if (stats.nlink === 1) {
        unsharedBytes += stats.blocks * SECTOR;
        if (checkLinked) {
          const key = `${stats.dev}:${stats.ino}`;
          if (linked.has(key)) unsharedKeysToClear.push(key);
        }
        continue;
      }
      const key = `${stats.dev}:${stats.ino}`;
      const known = sharedInodes.get(key);
      if (known === undefined) sharedInodes.set(key, { seen: 1, nlink: stats.nlink, blocks: stats.blocks });
      else known.seen += 1;
    }
  }
  return { unsharedBytes, sharedInodes, unsharedKeysToClear };
}

export function commitFastCensus(census: FastTreeCensus, linked?: Map<string, number>): Bytes {
  if (linked !== undefined) {
    for (let i = 0; i < census.unsharedKeysToClear.length; i += 1) {
      const key = census.unsharedKeysToClear[i];
      if (key !== undefined) linked.delete(key);
    }
  }
  if (census.sharedInodes.size === 0) {
    return { bytes: census.unsharedBytes, linkedBytes: 0 };
  }
  const shared = accountInodes(census.sharedInodes, linked);
  return { bytes: census.unsharedBytes + shared.bytes, linkedBytes: shared.linkedBytes };
}

/**
 * @param {string} path
 */
export function measureTreeBytes(path: string): Bytes {
  return commitFastCensus(censusTreeFast(path));
}

/**
 * Bytes that unlinking this census frees or leaves linked elsewhere, counting each inode once.
 * Preview omits the pass ledger; after successful removal the shell supplies it, so a later
 * generation's last link removes the inode from the pass's still-linked total.
 */
export function accountInodes(
  inodes: ReadonlyMap<string, Readonly<CountedInode>>,
  linked?: Map<string, number>,
): Bytes {
  let bytes = 0;
  let linkedBytes = 0;
  for (const [key, inode] of inodes) {
    const allocated = inode.blocks * SECTOR;
    if (inode.seen >= inode.nlink) {
      bytes += allocated;
      linked?.delete(key);
    } else {
      linkedBytes += allocated;
      linked?.set(key, allocated);
    }
  }
  return { bytes, linkedBytes };
}

/**
 * A generation's device and inode as the trash manifest spells them, or `undefined` when a double cannot hold either
 * exactly: the manifest proves a generation by those digits, so a rounded number proves nothing.
 *
 * @param {number} dev
 * @param {number} ino
 */
export function exactIdentity(dev: number, ino: number): { readonly dev: string; readonly ino: string } | undefined {
  return Number.isSafeInteger(dev) && Number.isSafeInteger(ino) ? { dev: String(dev), ino: String(ino) } : undefined;
}

/**
 * One native recursive removal, outside the Cargo hold; publish accounting only after it succeeds.
 *
 * @param {string} path
 */
function removeTree(path: string, expected: Moved, linked: Map<string, number>): Result<Bytes, 'unproven-trash-entry'> {
  const stats = lstatSync(path);
  const identity = exactIdentity(stats.dev, stats.ino);
  if (!stats.isDirectory() || identity?.dev !== expected.dev || identity?.ino !== expected.ino) {
    return { ok: false, error: 'unproven-trash-entry' };
  }
  const census = censusTreeFast(path, linked);
  rmSync(path, { recursive: true });
  return { ok: true, value: commitFastCensus(census, linked) };
}

/**
 * Whether the volume holding `path` is under {@link PRESSURE_PERCENT} free; a volume that cannot be read is not.
 *
 * @param {string} path
 */
export function underPressure(path: string): boolean {
  try {
    const space = statfsSync(path);
    return space.bavail * 100 < space.blocks * PRESSURE_PERCENT;
  } catch {
    return false;
  }
}

/**
 * Under the Cargo hold: manifest first, then each rename, so every trash entry has a proven origin.
 *
 * @param {string} profile
 * @param {readonly { readonly path: string; readonly reason: string }[]} victims
 */
export async function moveToTrash(
  profile: string,
  victims: readonly { readonly path: string; readonly reason: ReclaimReason }[],
): Promise<Result<'moved' | 'no-space', RetentionError>> {
  const trash = join(profile, TRASH);
  try {
    const trashStats = await lstatOrUndefined(trash);
    if (trashStats === undefined) await mkdir(trash);
    else if (!trashStats.isDirectory()) {
      return { ok: false, error: { kind: 'io', operation: 'use trash', path: trash, detail: 'not a directory' } };
    }
    const pass = randomUUID();
    const entries: Moved[] = [];
    for (let i = 0; i < victims.length; i += 1) {
      const victim = victims[i];
      if (victim === undefined) continue;
      const victimStats = await lstat(victim.path);
      const identity = exactIdentity(victimStats.dev, victimStats.ino);
      if (identity === undefined) {
        const detail = 'its device or inode number is not an exact integer';
        return {
          ok: false,
          error: { kind: 'io', operation: 'identify superseded generation', path: victim.path, detail },
        };
      }
      entries.push({ from: victim.path, ...identity, reason: victim.reason });
    }
    const manifest: TrashManifest = { version: 1, entries };
    writeNew(join(trash, `${pass}.json`), JSON.stringify(manifest));
    await mkdir(join(trash, pass));
    for (let index = 0; index < entries.length; index += 1) {
      const entry = entries[index];
      if (entry === undefined) continue;
      await rename(entry.from, join(trash, pass, String(index)));
    }
    return { ok: true, value: 'moved' };
  } catch (error) {
    if (errorCode(error) === 'ENOSPC') return { ok: true, value: 'no-space' };
    return { ok: false, error: ioError('move superseded generations to trash', trash, error) };
  }
}

export interface Purged {
  readonly reclaimed: readonly Reclaimable[];
  readonly retained: readonly Retained[];
}

/**
 * Under the retention lock: delete every trash entry a manifest proves this selector moved
 * (a real directory with the manifest's device and inode), whichever pass moved it.
 *
 * @param {string} profile
 */
export async function purgeTrash(
  profile: string,
  linked: Map<string, number>,
): Promise<Result<Purged, RetentionError>> {
  const trash = join(profile, TRASH);
  const reclaimed: Reclaimable[] = [];
  const retained: Retained[] = [];
  const retainedPaths = new Set<string>();
  try {
    const trashStats = await lstatOrUndefined(trash);
    if (trashStats === undefined) return { ok: true, value: { reclaimed, retained } };
    if (!trashStats.isDirectory()) {
      return { ok: true, value: { reclaimed, retained: [{ path: trash, reason: 'unproven-trash-entry' }] } };
    }
    const names = await readdir(trash);
    const proven = new Set<string>();
    for (let nIdx = 0; nIdx < names.length; nIdx += 1) {
      const name = names[nIdx];
      if (name === undefined) continue;
      const id = MANIFEST_NAME.exec(name)?.[1];
      if (id === undefined) continue;
      const manifestPath = join(trash, name);
      const passDir = join(trash, id);
      if (!(await isFile(manifestPath)) || (await lstatOrUndefined(passDir))?.isDirectory() !== true) continue;
      let parsed: unknown;
      try {
        parsed = JSON.parse(await readFile(manifestPath, 'utf8'));
      } catch {
        continue;
      }
      const manifest = validateManifest(parsed);
      if (!manifest.success) continue;
      proven.add(name).add(id);
      const manifestEntries = manifest.data.entries;
      for (let index = 0; index < manifestEntries.length; index += 1) {
        const entry = manifestEntries[index];
        if (entry === undefined) continue;
        const moved = join(passDir, String(index));
        const stats = await lstatOrUndefined(moved);
        if (stats === undefined) continue;
        const identity = exactIdentity(stats.dev, stats.ino);
        if (!stats.isDirectory() || identity?.dev !== entry.dev || identity?.ino !== entry.ino) {
          retained.push({
            path: moved,
            reason: 'unproven-trash-entry',
            detail: `not the generation moved from ${entry.from}`,
          });
          retainedPaths.add(moved);
          continue;
        }
        const removed = removeTree(moved, entry, linked);
        if (!removed.ok) {
          retained.push({ path: moved, reason: removed.error, detail: `not the generation moved from ${entry.from}` });
          retainedPaths.add(moved);
          continue;
        }
        reclaimed.push({ path: entry.from, ...removed.value, reason: entry.reason ?? 'superseded-generation' });
      }
      const left = await readdir(passDir);
      for (let lIdx = 0; lIdx < left.length; lIdx += 1) {
        const leftName = left[lIdx];
        if (leftName === undefined) continue;
        const path = join(passDir, leftName);
        if (!retainedPaths.has(path)) {
          retained.push({ path, reason: 'unproven-trash-entry', detail: 'not in its manifest' });
          retainedPaths.add(path);
        }
      }
      if (left.length === 0) {
        await rmdir(passDir);
        await unlink(manifestPath);
      }
    }
    for (let nIdx = 0; nIdx < names.length; nIdx += 1) {
      const name = names[nIdx];
      if (name !== undefined && !proven.has(name)) {
        retained.push({ path: join(trash, name), reason: 'unproven-trash-entry' });
      }
    }
    if ((await readdir(trash)).length === 0) await rmdir(trash);
    return { ok: true, value: { reclaimed, retained } };
  } catch (error) {
    return { ok: false, error: ioError('purge trash', trash, error) };
  }
}
