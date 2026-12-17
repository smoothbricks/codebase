/**
 * Zero-cost aspect-branded POSIX handle & argument types and sound, portable
 * value-invariant admission predicates.
 *
 * The structural phantom brand `PosixBrand<Tags>` matches `@scriptc/experimental`
 * POSIX intrinsics verbatim so handles admitted in `@smoothbricks/aspects` pass
 * directly into `@scriptc/experimental` intrinsics and vice versa with zero casts.
 *
 * Soundness & portability boundary:
 * - Pure predicates here admit ONLY sound, OS-independent value invariants
 *   (`PosixFd` integer range, `PosixAbsPath` syntax, and the 7 universally
 *   portable POSIX signal numbers identical across Linux, macOS, and BSD).
 * - Specialized kernel resource & ownership handles (`UnixSocketFd`,
 *   `UnixListenerFd`, `UnixDgramFd`, `TcpListenerFd`, `EventFd`,
 *   `SharedMemFd`, `LockFd`, `PidFd`, `ChildPid`, `MmapSharedView`) carry
 *   OS/kernel provenance and are minted ONLY at their syscall / OS-leaf
 *   boundaries (such as `@scriptc/experimental`), never by pure numeric
 *   predicates.
 * - Target-OS-varying signal numbers such as `SIGUSR1` (`10` on Linux, `30` on
 *   Darwin) are intentionally omitted here and provided by target-aware OS
 *   layers (`@scriptc/experimental`).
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

/** Branded negative POSIX `-errno` error code (`-0x80000000..-1`, signed 32-bit integer `< 0` at runtime). */
export type PosixErrno = number & PosixBrand<'PosixErrno'>;

/** Valid non-negative POSIX file descriptor (`0..0x7fffffff`, signed 32-bit integer at runtime). */
export type PosixFd = number & PosixBrand<'PosixFd'>;

/**
 * Connected Unix domain stream socket descriptor (`PosixFd` subtype).
 * Minted solely at its syscall / OS-leaf boundary, never by a pure numeric predicate.
 */
export type UnixSocketFd = number & PosixBrand<'PosixFd' | 'UnixSocketFd'>;

/**
 * Bound/listening Unix domain socket descriptor (`PosixFd` subtype).
 * Minted solely at its syscall / OS-leaf boundary, never by a pure numeric predicate.
 */
export type UnixListenerFd = number & PosixBrand<'PosixFd' | 'UnixListenerFd'>;

/**
 * Unix domain datagram socket descriptor (`PosixFd` subtype, e.g. `AF_UNIX SOCK_DGRAM`).
 * Minted solely at its syscall / OS-leaf boundary, never by a pure numeric predicate.
 */
export type UnixDgramFd = number & PosixBrand<'PosixFd' | 'UnixDgramFd'>;

/**
 * Bound/listening TCP socket descriptor (`PosixFd` subtype, `AF_INET` or `AF_INET6` `SOCK_STREAM`).
 * Minted solely at its syscall / OS-leaf boundary, never by a pure numeric predicate.
 */
export type TcpListenerFd = number & PosixBrand<'PosixFd' | 'TcpListenerFd'>;

/**
 * Linux `eventfd(2)` counter descriptor (`PosixFd` subtype).
 * Minted solely at its syscall / OS-leaf boundary, never by a pure numeric predicate.
 */
export type EventFd = number & PosixBrand<'PosixFd' | 'EventFd'>;

/**
 * Anonymous shared-memory file descriptor (`PosixFd` subtype, e.g. `memfd_create` / `shm_open`).
 * Minted solely at its syscall / OS-leaf boundary, never by a pure numeric predicate.
 */
export type SharedMemFd = number & PosixBrand<'PosixFd' | 'SharedMemFd'>;

/**
 * Advisory file-lock file descriptor (`PosixFd` subtype, e.g. `flock`).
 * Minted solely at its syscall / OS-leaf boundary, never by a pure numeric predicate.
 */
export type LockFd = number & PosixBrand<'PosixFd' | 'LockFd'>;

/**
 * Process file descriptor (`PosixFd` subtype, e.g. `pidfd_open`).
 * Minted solely at its syscall / OS-leaf boundary, never by a pure numeric predicate.
 */
export type PidFd = number & PosixBrand<'PosixFd' | 'PidFd'>;

/**
 * Spawned child process identifier (signed 32-bit integer at runtime).
 * Minted solely at its syscall / OS-leaf boundary, never by a pure numeric predicate.
 */
export type ChildPid = number & PosixBrand<'ChildPid'>;

/** Valid POSIX signal number (signed 32-bit integer at runtime). */
export type PosixSignal = number & PosixBrand<'PosixSignal'>;

/**
 * Universally portable POSIX signal number identical across Linux, macOS, and BSD
 * (`1` SIGHUP, `2` SIGINT, `3` SIGQUIT, `9` SIGKILL, `13` SIGPIPE, `14` SIGALRM,
 * `15` SIGTERM). Covariant subtype of `PosixSignal`.
 */
export type PortablePosixSignal = number & PosixBrand<'PosixSignal' | 'PortablePosixSignal'>;

/** Non-empty absolute POSIX filesystem path starting with `'/'` and containing no NUL (`'\0'`) byte. */
export type PosixAbsPath = string & PosixBrand<'AbsPath' | 'NoNul'>;

/**
 * Shared `mmap(MAP_SHARED)` byte view.
 * Minted solely at its syscall / OS-leaf boundary, never by a pure predicate.
 */
export type MmapSharedView = Uint8Array & PosixBrand<'MmapShared'>;

// ── Sound Portable Value-Invariant Admission Guards & Narrowing Helpers ──────

/**
 * Returns `true` iff `n` is an integer in `[0, 0x7fffffff]`.
 */
export function isNonNegativeInt32(n: number): boolean {
  return Number.isInteger(n) && n >= 0 && n <= 0x7fffffff;
}

/**
 * Verifies that `n` is a valid non-negative POSIX file descriptor integer (`0..0x7fffffff`).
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

/**
 * Verifies that `n` is one of the 7 universally portable POSIX signal numbers
 * identical across Linux, macOS, and BSD:
 * `1` (`SIGHUP`), `2` (`SIGINT`), `3` (`SIGQUIT`), `9` (`SIGKILL`),
 * `13` (`SIGPIPE`), `14` (`SIGALRM`), `15` (`SIGTERM`).
 *
 * Narrows to `PortablePosixSignal` (a covariant subtype of `PosixSignal`), so a
 * `false` branch over `PosixSignal` preserves non-portable signals such as
 * target-OS `SIGUSR1` instead of eliminating `PosixSignal` to `never`.
 *
 * @establish PosixSignal, PortablePosixSignal
 */
export function isPortablePosixSignal(n: number): n is PortablePosixSignal {
  return n === 1 || n === 2 || n === 3 || n === 9 || n === 13 || n === 14 || n === 15;
}

// ── Universally Portable Branded POSIX Constants ─────────────────────────────

/** Standard input file descriptor (`0`). */
export const POSIX_STDIN_FD: PosixFd = assertAspect(0, isPosixFd, 'POSIX_STDIN_FD must be a valid PosixFd');

/** Standard output file descriptor (`1`). */
export const POSIX_STDOUT_FD: PosixFd = assertAspect(1, isPosixFd, 'POSIX_STDOUT_FD must be a valid PosixFd');

/** Standard error file descriptor (`2`). */
export const POSIX_STDERR_FD: PosixFd = assertAspect(2, isPosixFd, 'POSIX_STDERR_FD must be a valid PosixFd');

/** Universally portable POSIX `SIGHUP` signal (`1`, identical across Linux, macOS, and BSD). */
export const POSIX_SIGHUP: PortablePosixSignal = assertAspect(
  1,
  isPortablePosixSignal,
  'POSIX_SIGHUP must be a PortablePosixSignal',
);

/** Universally portable POSIX `SIGINT` signal (`2`, identical across Linux, macOS, and BSD). */
export const POSIX_SIGINT: PortablePosixSignal = assertAspect(
  2,
  isPortablePosixSignal,
  'POSIX_SIGINT must be a PortablePosixSignal',
);

/** Universally portable POSIX `SIGQUIT` signal (`3`, identical across Linux, macOS, and BSD). */
export const POSIX_SIGQUIT: PortablePosixSignal = assertAspect(
  3,
  isPortablePosixSignal,
  'POSIX_SIGQUIT must be a PortablePosixSignal',
);

/** Universally portable POSIX `SIGKILL` signal (`9`, identical across Linux, macOS, and BSD). */
export const POSIX_SIGKILL: PortablePosixSignal = assertAspect(
  9,
  isPortablePosixSignal,
  'POSIX_SIGKILL must be a PortablePosixSignal',
);

/** Universally portable POSIX `SIGPIPE` signal (`13`, identical across Linux, macOS, and BSD). */
export const POSIX_SIGPIPE: PortablePosixSignal = assertAspect(
  13,
  isPortablePosixSignal,
  'POSIX_SIGPIPE must be a PortablePosixSignal',
);

/** Universally portable POSIX `SIGALRM` signal (`14`, identical across Linux, macOS, and BSD). */
export const POSIX_SIGALRM: PortablePosixSignal = assertAspect(
  14,
  isPortablePosixSignal,
  'POSIX_SIGALRM must be a PortablePosixSignal',
);

/** Universally portable POSIX `SIGTERM` signal (`15`, identical across Linux, macOS, and BSD). */
export const POSIX_SIGTERM: PortablePosixSignal = assertAspect(
  15,
  isPortablePosixSignal,
  'POSIX_SIGTERM must be a PortablePosixSignal',
);
