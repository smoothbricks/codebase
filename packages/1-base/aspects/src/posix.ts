/**
 * Zero-cost aspect-branded POSIX handle & argument types and sound runtime
 * admission predicates.
 *
 * The structural phantom brand `PosixBrand<Tags>` matches `@scriptc/experimental`
 * POSIX intrinsics verbatim so handles admitted in `@smoothbricks/aspects` pass
 * directly into `@scriptc/experimental` intrinsics and vice versa with zero casts.
 *
 * Every runtime admission helper executes a genuine, zero-allocation runtime
 * predicate — never an unchecked cast or brand-forging escape hatch.
 */

import { assertAspect } from './contracts.js';

// ── Shared Structural Phantom Brand ──────────────────────────────────────────

/**
 * Shared structural phantom brand interface matching `@scriptc/experimental` verbatim.
 *
 * All brands are 100% erased at emit time (zero runtime bytes, zero wrapper objects,
 * zero allocations). Required properties implement covariant set inclusion: holding
 * more tags (e.g. `'PosixFd' | 'UnixSocketFd'`) satisfies a requirement for fewer
 * (`'PosixFd'`), while holding fewer or disjoint tags is a compile-time error.
 */
export interface PosixBrand<Tags extends string> {
  readonly __hts_posix_brand: { readonly [K in Tags]: true };
}

// ── Branded POSIX Handle & Argument Types ────────────────────────────────────

/** Valid non-negative POSIX file descriptor (`0..0x7fffffff`). */
export type PosixFd = number & PosixBrand<'PosixFd'>;

/** Connected Unix domain socket file descriptor (`PosixFd` subtype). */
export type UnixSocketFd = number & PosixBrand<'PosixFd' | 'UnixSocketFd'>;

/** Listening Unix domain socket file descriptor (`PosixFd` subtype). */
export type UnixListenerFd = number & PosixBrand<'PosixFd' | 'UnixListenerFd'>;

/** Shared-memory file descriptor (`PosixFd` subtype, e.g. `memfd_create` / `shm_open`). */
export type SharedMemFd = number & PosixBrand<'PosixFd' | 'SharedMemFd'>;

/** Advisory file-lock file descriptor (`PosixFd` subtype, e.g. `flock`). */
export type LockFd = number & PosixBrand<'PosixFd' | 'LockFd'>;

/** Process file descriptor (`PosixFd` subtype, e.g. `pidfd_open`). */
export type PidFd = number & PosixBrand<'PosixFd' | 'PidFd'>;

/** Valid positive POSIX child process identifier (`1..0x7fffffff`). */
export type ChildPid = number & PosixBrand<'ChildPid'>;

/** Valid POSIX signal number (`1..64`). */
export type PosixSignal = number & PosixBrand<'PosixSignal'>;

/** Non-empty absolute POSIX filesystem path starting with `'/'` and containing no NUL (`'\0'`) byte. */
export type PosixAbsPath = string & PosixBrand<'AbsPath' | 'NoNul'>;

/** Shared `mmap(MAP_SHARED)` byte view. */
export type MmapSharedView = Uint8Array & PosixBrand<'MmapShared'>;

// ── Sound Runtime Admission Guards & Checked Narrowing Helpers ───────────────

/**
 * Returns `true` iff `n` is an integer in `[0, 0x7fffffff]`.
 */
export function isNonNegativeInt32(n: number): boolean {
  return Number.isInteger(n) && n >= 0 && n <= 0x7fffffff;
}

/**
 * Verifies that `n` is a valid non-negative POSIX file descriptor (`0..0x7fffffff`).
 *
 * @establish PosixFd
 */
export function isPosixFd(n: number): n is PosixFd {
  return isNonNegativeInt32(n);
}

/**
 * Non-throwing checked admission for `PosixFd`. Returns `n` narrowed to `PosixFd`,
 * or `undefined` if `n` is not an integer in `[0, 0x7fffffff]`.
 */
export function asPosixFd(n: number): PosixFd | undefined {
  return isPosixFd(n) ? n : undefined;
}

/**
 * Verifies that `n` is a valid non-negative file descriptor integer and admits it
 * as a `UnixSocketFd`.
 *
 * @establish PosixFd, UnixSocketFd
 */
export function isUnixSocketFd(n: number): n is UnixSocketFd {
  return isNonNegativeInt32(n);
}

/**
 * Non-throwing checked admission for `UnixSocketFd`. Returns `n` narrowed to
 * `UnixSocketFd`, or `undefined` if `n` is not an integer in `[0, 0x7fffffff]`.
 */
export function asUnixSocketFd(n: number): UnixSocketFd | undefined {
  return isUnixSocketFd(n) ? n : undefined;
}

/**
 * Verifies that `n` is a valid non-negative file descriptor integer and admits it
 * as a `UnixListenerFd`.
 *
 * @establish PosixFd, UnixListenerFd
 */
export function isUnixListenerFd(n: number): n is UnixListenerFd {
  return isNonNegativeInt32(n);
}

/**
 * Non-throwing checked admission for `UnixListenerFd`. Returns `n` narrowed to
 * `UnixListenerFd`, or `undefined` if `n` is not an integer in `[0, 0x7fffffff]`.
 */
export function asUnixListenerFd(n: number): UnixListenerFd | undefined {
  return isUnixListenerFd(n) ? n : undefined;
}

/**
 * Verifies that `n` is a valid non-negative file descriptor integer and admits it
 * as a `SharedMemFd`.
 *
 * @establish PosixFd, SharedMemFd
 */
export function isSharedMemFd(n: number): n is SharedMemFd {
  return isNonNegativeInt32(n);
}

/**
 * Non-throwing checked admission for `SharedMemFd`. Returns `n` narrowed to
 * `SharedMemFd`, or `undefined` if `n` is not an integer in `[0, 0x7fffffff]`.
 */
export function asSharedMemFd(n: number): SharedMemFd | undefined {
  return isSharedMemFd(n) ? n : undefined;
}

/**
 * Verifies that `n` is a valid non-negative file descriptor integer and admits it
 * as a `LockFd`.
 *
 * @establish PosixFd, LockFd
 */
export function isLockFd(n: number): n is LockFd {
  return isNonNegativeInt32(n);
}

/**
 * Non-throwing checked admission for `LockFd`. Returns `n` narrowed to `LockFd`,
 * or `undefined` if `n` is not an integer in `[0, 0x7fffffff]`.
 */
export function asLockFd(n: number): LockFd | undefined {
  return isLockFd(n) ? n : undefined;
}

/**
 * Verifies that `n` is a valid non-negative file descriptor integer and admits it
 * as a `PidFd`.
 *
 * @establish PosixFd, PidFd
 */
export function isPidFd(n: number): n is PidFd {
  return isNonNegativeInt32(n);
}

/**
 * Non-throwing checked admission for `PidFd`. Returns `n` narrowed to `PidFd`,
 * or `undefined` if `n` is not an integer in `[0, 0x7fffffff]`.
 */
export function asPidFd(n: number): PidFd | undefined {
  return isPidFd(n) ? n : undefined;
}

/**
 * Verifies that `n` is a valid positive POSIX child process identifier (`1..0x7fffffff`).
 *
 * @establish ChildPid
 */
export function isChildPid(n: number): n is ChildPid {
  return Number.isInteger(n) && n >= 1 && n <= 0x7fffffff;
}

/**
 * Non-throwing checked admission for `ChildPid`. Returns `n` narrowed to `ChildPid`,
 * or `undefined` if `n` is not an integer in `[1, 0x7fffffff]`.
 */
export function asChildPid(n: number): ChildPid | undefined {
  return isChildPid(n) ? n : undefined;
}

/**
 * Verifies that `n` is a valid POSIX signal number (`1..64`).
 *
 * @establish PosixSignal
 */
export function isPosixSignal(n: number): n is PosixSignal {
  return Number.isInteger(n) && n >= 1 && n <= 64;
}

/**
 * Non-throwing checked admission for `PosixSignal`. Returns `n` narrowed to
 * `PosixSignal`, or `undefined` if `n` is not an integer in `[1, 64]`.
 */
export function asPosixSignal(n: number): PosixSignal | undefined {
  return isPosixSignal(n) ? n : undefined;
}

/**
 * Verifies that `s` is a non-empty absolute POSIX path beginning with `'/'`
 * and containing no embedded NUL (`'\0'`) byte.
 *
 * @establish AbsPath, NoNul
 */
export function isPosixAbsPath(s: string): s is PosixAbsPath {
  return s.length > 0 && s.charCodeAt(0) === 47 && !s.includes('\0');
}

/**
 * Non-throwing checked admission for `PosixAbsPath`. Returns `s` narrowed to
 * `PosixAbsPath`, or `undefined` if `s` is empty, relative, or contains `'\0'`.
 */
export function asPosixAbsPath(s: string): PosixAbsPath | undefined {
  return isPosixAbsPath(s) ? s : undefined;
}

// ── Standard Branded POSIX Constants ─────────────────────────────────────────

/** Standard input file descriptor (`0`). */
export const POSIX_STDIN_FD: PosixFd = assertAspect(0, isPosixFd, 'POSIX_STDIN_FD must be a valid PosixFd');

/** Standard output file descriptor (`1`). */
export const POSIX_STDOUT_FD: PosixFd = assertAspect(1, isPosixFd, 'POSIX_STDOUT_FD must be a valid PosixFd');

/** Standard error file descriptor (`2`). */
export const POSIX_STDERR_FD: PosixFd = assertAspect(2, isPosixFd, 'POSIX_STDERR_FD must be a valid PosixFd');

/** POSIX `SIGHUP` signal (`1`). */
export const POSIX_SIGHUP: PosixSignal = assertAspect(1, isPosixSignal, 'POSIX_SIGHUP must be a valid PosixSignal');

/** POSIX `SIGINT` signal (`2`). */
export const POSIX_SIGINT: PosixSignal = assertAspect(2, isPosixSignal, 'POSIX_SIGINT must be a valid PosixSignal');

/** POSIX `SIGKILL` signal (`9`). */
export const POSIX_SIGKILL: PosixSignal = assertAspect(9, isPosixSignal, 'POSIX_SIGKILL must be a valid PosixSignal');

/** POSIX `SIGUSR1` signal (`10`). */
export const POSIX_SIGUSR1: PosixSignal = assertAspect(10, isPosixSignal, 'POSIX_SIGUSR1 must be a valid PosixSignal');

/** POSIX `SIGTERM` signal (`15`). */
export const POSIX_SIGTERM: PosixSignal = assertAspect(15, isPosixSignal, 'POSIX_SIGTERM must be a valid PosixSignal');
