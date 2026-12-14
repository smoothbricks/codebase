import { linuxCLibrary } from './open-beneath.linux.js';
import type { PathWakerHooks } from './path-watch.js';

const BUN_FFI = 'bun:ffi';
const IN_CLOEXEC = 0o2000000;
const IN_MODIFY = 0x2;
const IN_MOVED_FROM = 0x40;
const IN_MOVED_TO = 0x80;
const IN_CREATE = 0x100;
const IN_DELETE = 0x200;
const IN_DELETE_SELF = 0x400;
const IN_MOVE_SELF = 0x800;
const IN_IGNORED = 0x8000;
const GONE = IN_DELETE_SELF | IN_MOVE_SELF | IN_IGNORED;
const POLLIN = 0x1;
const POLLHUP = 0x10;
const EINTR = 4;

interface BunFfi {
  dlopen(path: string, symbols: Record<string, { args: string[]; returns: string }>): { symbols: unknown };
  ptr(view: ArrayBufferView): number;
  readonly read: { i32(address: number, offset: number): number };
}

interface LinuxSymbols {
  inotify_init1(flags: number): number;
  inotify_add_watch(fd: number, path: number, mask: number): number;
  poll(fds: number, nfds: number, timeout: number): number;
  read(fd: number, buf: number, count: number): bigint;
  __errno_location(): number | bigint | null;
}

function isBunFfi(module: unknown): module is BunFfi {
  return (
    typeof module === 'object' &&
    module !== null &&
    'dlopen' in module &&
    typeof module.dlopen === 'function' &&
    'ptr' in module &&
    typeof module.ptr === 'function' &&
    'read' in module &&
    typeof module.read === 'object' &&
    module.read !== null &&
    'i32' in module.read &&
    typeof module.read.i32 === 'function'
  );
}

function isLinuxSymbols(symbols: unknown): symbols is LinuxSymbols {
  return (
    typeof symbols === 'object' &&
    symbols !== null &&
    'inotify_init1' in symbols &&
    typeof symbols.inotify_init1 === 'function' &&
    'inotify_add_watch' in symbols &&
    typeof symbols.inotify_add_watch === 'function' &&
    'poll' in symbols &&
    typeof symbols.poll === 'function' &&
    'read' in symbols &&
    typeof symbols.read === 'function' &&
    '__errno_location' in symbols &&
    typeof symbols.__errno_location === 'function'
  );
}

/**
 * Linux: an inotify watch on `path` multiplexed via `poll` with stdin so the waker exits immediately when its parent
 * closes stdin or dies.
 */
export async function wakeOnLinux(path: string, hooks: PathWakerHooks): Promise<never> {
  const ffi: unknown = await import(BUN_FFI);
  if (!isBunFfi(ffi)) hooks.fail(`${BUN_FFI} names no dlopen, ptr and read`);
  let symbols: LinuxSymbols | null = null;
  const failures: string[] = [];
  for (const name of linuxCLibrary.names) {
    try {
      const opened = ffi.dlopen(name, {
        inotify_init1: { args: ['i32'], returns: 'i32' },
        inotify_add_watch: { args: ['i32', 'ptr', 'u32'], returns: 'i32' },
        poll: { args: ['ptr', 'u64', 'i32'], returns: 'i32' },
        read: { args: ['i32', 'ptr', 'u64'], returns: 'i64' },
        __errno_location: { args: [], returns: 'ptr' },
      });
      if (isLinuxSymbols(opened.symbols)) {
        symbols = opened.symbols;
        break;
      }
      failures.push(`${name}: missing inotify/poll symbols`);
    } catch (error) {
      failures.push(`${name}: ${error instanceof Error ? error.message : String(error)}`);
    }
  }
  if (symbols === null) hooks.fail(`could not load Linux C library (${failures.join('; ')})`);
  const libc = symbols;
  const errno = (): number => {
    const location = libc.__errno_location();
    if (typeof location !== 'number') hooks.fail(`libc returned errno location ${String(location)}`);
    return ffi.read.i32(location, 0);
  };
  const fd = libc.inotify_init1(IN_CLOEXEC);
  if (fd < 0) hooks.armFailed('inotify_init1', errno());
  const mask = IN_MODIFY | IN_MOVED_FROM | IN_MOVED_TO | IN_CREATE | IN_DELETE | IN_DELETE_SELF | IN_MOVE_SELF;
  const pathBuf = Buffer.from(`${path}\0`);
  if (libc.inotify_add_watch(fd, ffi.ptr(pathBuf), mask) < 0) hooks.armFailed('inotify_add_watch', errno());
  // Two struct pollfd entries (8 bytes each): i32 fd, i16 events, i16 revents.
  const pollFds = new Uint8Array(16);
  const pollView = new DataView(pollFds.buffer);
  pollView.setInt32(0, fd, true);
  pollView.setInt16(4, POLLIN, true);
  pollView.setInt32(8, 0, true);
  pollView.setInt16(12, POLLIN | POLLHUP, true);
  // Room for at least one struct inotify_event (wd i32, mask u32, cookie u32, len u32) with a NAME_MAX name.
  const events = new Uint8Array(4096);
  const fields = new DataView(events.buffer);
  for (;;) {
    hooks.wake();
    pollView.setInt16(6, 0, true);
    pollView.setInt16(14, 0, true);
    let ready = libc.poll(ffi.ptr(pollFds), 2, -1);
    while (ready < 0) {
      const failed = errno();
      if (failed !== EINTR) hooks.fail(`poll on ${path} failed with errno ${failed}`);
      ready = libc.poll(ffi.ptr(pollFds), 2, -1);
    }
    if (pollView.getInt16(14, true) !== 0) {
      process.exit(0);
    }
    let length = libc.read(fd, ffi.ptr(events), events.length);
    while (length < 0n) {
      const failed = errno();
      if (failed !== EINTR) hooks.fail(`reading inotify for ${path} failed with errno ${failed}`);
      length = libc.read(fd, ffi.ptr(events), events.length);
    }
    for (let offset = 0; offset < Number(length); offset += 16 + fields.getUint32(offset + 12, true)) {
      if ((fields.getUint32(offset + 4, true) & GONE) !== 0) {
        hooks.wake();
        hooks.fail(`${path} was deleted or moved`);
      }
    }
  }
}
