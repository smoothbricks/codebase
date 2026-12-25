#!/usr/bin/env bun
/**
 * Kernel flock(2) exclusive file-lock helper for pre-install direnv/bootstrap scripts.
 *
 * Runs before workspace packages are installed (zero workspace dependencies).
 * Uses blocking flock(LOCK_EX) with EINTR retry and never deletes the lock file on release:
 * the kernel releases the lock automatically when the holder exits or is killed, so no PID
 * file, polling loop, or stale-lock reaping is ever needed.
 *
 * CLI usage (for shell scripts):
 *   bun tooling/direnv/file-lock.ts <lock-path> [--wait-message <msg>] -- <cmd> [args...]
 */
import { dlopen, FFIType, read as ffiRead } from 'bun:ffi';
import { spawnSync } from 'node:child_process';
import { closeSync, fstatSync, mkdirSync, openSync } from 'node:fs';
import { type FileHandle, mkdir as mkdirAsync, open as openAsync } from 'node:fs/promises';
import { constants as osConstants } from 'node:os';
import path from 'node:path';
import { getSystemErrorName } from 'node:util';

export type FileLockTarget = string;

export function asFileLockTarget(raw: string): FileLockTarget {
  const trimmed = raw.trim();
  if (trimmed.length === 0) {
    throw new Error('file-lock: lock target must be non-empty');
  }
  return path.resolve(trimmed);
}

export interface FileLockOptions {
  /** Called once if the initial non-blocking try sees the lock is currently held. */
  readonly onWait?: () => void;
}

const LOCK_EX = 2;
const LOCK_NB = 4;

type FlockFn = (fd: number, flags: number) => number;
type ReadErrnoFn = () => number | null;

let cachedFlock: FlockFn | null = null;
let cachedReadErrno: ReadErrnoFn | null = null;

function initFlockBindings(): { readonly flock: FlockFn; readonly readErrno: ReadErrnoFn } {
  if (cachedFlock !== null && cachedReadErrno !== null) {
    return { flock: cachedFlock, readErrno: cachedReadErrno };
  }
  const isDarwin = process.platform === 'darwin';
  const libcPath = isDarwin ? '/usr/lib/libSystem.B.dylib' : 'libc.so.6';
  const lib = isDarwin
    ? dlopen(libcPath, {
        flock: { args: [FFIType.i32, FFIType.i32], returns: FFIType.i32 },
        __error: { args: [], returns: FFIType.ptr },
      })
    : dlopen(libcPath, {
        flock: { args: [FFIType.i32, FFIType.i32], returns: FFIType.i32 },
        __errno_location: { args: [], returns: FFIType.ptr },
      });
  cachedFlock = (fd: number, flags: number) => lib.symbols.flock(fd, flags);
  cachedReadErrno = () => {
    const loc = '__error' in lib.symbols ? lib.symbols.__error() : lib.symbols.__errno_location();
    if (loc === null || typeof loc === 'bigint') return null;
    return ffiRead.i32(loc, 0);
  };
  return { flock: cachedFlock, readErrno: cachedReadErrno };
}

function formatErrno(code: number | null): string {
  if (code === null) return 'unknown';
  try {
    return `${getSystemErrorName(-code)} (${code})`;
  } catch {
    return String(code);
  }
}

function makeDirectoryTargetError(target: FileLockTarget): NodeJS.ErrnoException {
  const err = new Error(`file-lock: EISDIR: lock target is a directory: ${target}`) as NodeJS.ErrnoException;
  err.code = 'EISDIR';
  return err;
}

function lockDescriptor(fd: number, target: FileLockTarget, options?: FileLockOptions): void {
  const { flock, readErrno } = initFlockBindings();
  while (flock(fd, LOCK_EX | LOCK_NB) !== 0) {
    const code = readErrno();
    if (code === osConstants.errno.EINTR) continue;
    if (code === osConstants.errno.EWOULDBLOCK || code === osConstants.errno.EAGAIN) {
      options?.onWait?.();
      while (flock(fd, LOCK_EX) !== 0) {
        const waitCode = readErrno();
        if (waitCode === osConstants.errno.EINTR) continue;
        throw new Error(`flock(LOCK_EX) failed on ${target} (errno=${formatErrno(waitCode)})`);
      }
      return;
    }
    throw new Error(`flock(LOCK_EX|LOCK_NB) failed on ${target} (errno=${formatErrno(code)})`);
  }
}

function openLockFileSync(target: FileLockTarget): number {
  let fd: number;
  try {
    fd = openSync(target, 'r');
  } catch (error) {
    if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT')) throw error;
    mkdirSync(path.dirname(target), { recursive: true });
    fd = openSync(target, 'a');
  }
  if (fstatSync(fd).isDirectory()) {
    closeSync(fd);
    throw makeDirectoryTargetError(target);
  }
  return fd;
}

async function openLockFileAsync(target: FileLockTarget): Promise<FileHandle> {
  let handle: FileHandle;
  try {
    handle = await openAsync(target, 'r');
  } catch (error) {
    if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT')) throw error;
    await mkdirAsync(path.dirname(target), { recursive: true });
    handle = await openAsync(target, 'a');
  }
  if ((await handle.stat()).isDirectory()) {
    await handle.close();
    throw makeDirectoryTargetError(target);
  }
  return handle;
}

export function withFileLock<T>(target: FileLockTarget, options: FileLockOptions | undefined, run: () => T): T {
  const fd = openLockFileSync(target);
  try {
    lockDescriptor(fd, target, options);
    return run();
  } finally {
    closeSync(fd);
  }
}

export async function withFileLockAsync<T>(
  target: FileLockTarget,
  options: FileLockOptions | undefined,
  run: () => Promise<T>,
): Promise<T> {
  const handle = await openLockFileAsync(target);
  try {
    lockDescriptor(handle.fd, target, options);
    return await run();
  } finally {
    await handle.close();
  }
}

if (import.meta.main) {
  const argv = process.argv.slice(2);
  const sep = argv.indexOf('--');
  if (sep < 1 || sep + 1 >= argv.length) {
    console.error('usage: file-lock.ts <lock-path> [--wait-message <msg>] -- <cmd> [args...]');
    process.exit(2);
  }
  const rawTarget = argv[0];
  if (rawTarget === undefined) {
    process.exit(2);
  }
  const target = asFileLockTarget(rawTarget);
  let waitMessage: string | undefined;
  for (let i = 1; i < sep; i += 1) {
    if (argv[i] === '--wait-message' && i + 1 < sep) {
      waitMessage = argv[i + 1];
      i += 1;
    } else {
      console.error(`file-lock: unknown option ${argv[i]}`);
      process.exit(2);
    }
  }
  const cmd = argv[sep + 1];
  if (cmd === undefined) {
    process.exit(2);
  }
  const args = argv.slice(sep + 2);
  const result = withFileLock(
    target,
    waitMessage !== undefined ? { onWait: () => process.stderr.write(`${waitMessage}\n`) } : undefined,
    () => spawnSync(cmd, args, { stdio: 'inherit' }),
  );
  if (result.error !== undefined) {
    console.error(`file-lock: failed to run ${cmd}: ${result.error.message}`);
    process.exit(127);
  }
  if (result.signal !== null) {
    const sigNum = osConstants.signals[result.signal];
    process.exit(typeof sigNum === 'number' ? 128 + sigNum : 1);
  }
  process.exit(result.status ?? 1);
}
