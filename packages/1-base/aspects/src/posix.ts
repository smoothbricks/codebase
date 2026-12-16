/**
 * Pure compile-time aspect-branded POSIX handle & argument types (zero runtime footprint).
 *
 * The structural phantom brand `PosixBrand<Tags>` matches `@scriptc/experimental`
 * POSIX intrinsics verbatim so branded handles flow between `@smoothbricks/aspects`
 * and `@scriptc/experimental` with zero casts and zero runtime bytes.
 *
 * All runtime POSIX syscalls, target-OS constants (`POSIX_STDIN_FD`, `POSIX_SIGTERM`,
 * `POSIX_SIGUSR1`, etc.), and kernel-verified admissions (`posixVerify*`, `posixAbsPath`,
 * `posixIsOk`, `posixIsErr`) live in `@scriptc/experimental`.
 */

import type { Int32 } from './numeric.js';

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

/** Branded negative POSIX `-errno` error code (`-0x80000000..-1`, `Int32 < 0` at runtime). */
export type PosixErrno = Int32 & PosixBrand<'PosixErrno'>;

/** Valid open POSIX file descriptor (`0..0x7fffffff`, `Int32` at runtime). */
export type PosixFd = Int32 & PosixBrand<'PosixFd'>;

/**
 * Connected Unix domain stream socket descriptor (`PosixFd` subtype).
 * Minted solely at its syscall / OS-leaf boundary (`@scriptc/experimental`).
 */
export type UnixSocketFd = Int32 & PosixBrand<'PosixFd' | 'UnixSocketFd'>;

/**
 * Bound/listening Unix domain socket descriptor (`PosixFd` subtype).
 * Minted solely at its syscall / OS-leaf boundary (`@scriptc/experimental`).
 */
export type UnixListenerFd = Int32 & PosixBrand<'PosixFd' | 'UnixListenerFd'>;

/**
 * Anonymous shared-memory file descriptor (`PosixFd` subtype, e.g. `memfd_create` / `shm_open`).
 * Minted solely at its syscall / OS-leaf boundary (`@scriptc/experimental`).
 */
export type SharedMemFd = Int32 & PosixBrand<'PosixFd' | 'SharedMemFd'>;

/**
 * Advisory file-lock file descriptor (`PosixFd` subtype, e.g. `flock`).
 * Minted solely at its syscall / OS-leaf boundary (`@scriptc/experimental`).
 */
export type LockFd = Int32 & PosixBrand<'PosixFd' | 'LockFd'>;

/**
 * Process file descriptor (`PosixFd` subtype, e.g. `pidfd_open`).
 * Minted solely at its syscall / OS-leaf boundary (`@scriptc/experimental`).
 */
export type PidFd = Int32 & PosixBrand<'PosixFd' | 'PidFd'>;

/**
 * Spawned child process identifier (`Int32` at runtime).
 * Minted solely at its syscall / OS-leaf boundary (`@scriptc/experimental`).
 */
export type ChildPid = Int32 & PosixBrand<'ChildPid'>;

/** Valid POSIX signal number (`Int32` at runtime). */
export type PosixSignal = Int32 & PosixBrand<'PosixSignal'>;

/** Non-empty absolute POSIX filesystem path starting with `'/'` and containing no NUL (`'\0'`) byte. */
export type PosixAbsPath = string & PosixBrand<'AbsPath' | 'NoNul'>;

/**
 * Shared `mmap(MAP_SHARED)` byte view.
 * Minted solely at its syscall / OS-leaf boundary (`@scriptc/experimental`).
 */
export type MmapSharedView = Uint8Array & PosixBrand<'MmapShared'>;
