import { darwinCLibrary } from './open-beneath.darwin.js';
import type { PathWakerHooks } from './path-watch.js';

const BUN_FFI = 'bun:ffi';
const O_EVTONLY = 0x8000;
const O_CLOEXEC = 0x1000000;
const EVFILT_READ = -1;
const EVFILT_VNODE = -4;
const EV_ADD = 0x1;
const EV_CLEAR = 0x20;
const NOTE_DELETE = 0x1;
const NOTE_WRITE = 0x2;
const NOTE_EXTEND = 0x4;
const NOTE_RENAME = 0x20;
const NOTE_REVOKE = 0x40;
const GONE = NOTE_DELETE | NOTE_RENAME | NOTE_REVOKE;
const EINTR = 4;

interface BunFfi {
  dlopen(path: string, symbols: Record<string, { args: string[]; returns: string }>): { symbols: unknown };
  ptr(view: ArrayBufferView): number;
  readonly read: { i32(address: number, offset: number): number };
}

interface DarwinSymbols {
  open(path: number, flags: number): number;
  kqueue(): number;
  kevent(kq: number, changelist: number, nchanges: number, eventlist: number, nevents: number, timeout: number): number;
  __error(): number | bigint | null;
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

function isDarwinSymbols(symbols: unknown): symbols is DarwinSymbols {
  return (
    typeof symbols === 'object' &&
    symbols !== null &&
    'open' in symbols &&
    typeof symbols.open === 'function' &&
    'kqueue' in symbols &&
    typeof symbols.kqueue === 'function' &&
    'kevent' in symbols &&
    typeof symbols.kevent === 'function' &&
    '__error' in symbols &&
    typeof symbols.__error === 'function'
  );
}

/**
 * Darwin: kqueue EVFILT_VNODE on `path` (opened `O_EVTONLY` so it never holds a RAM volume busy) plus `EVFILT_READ` on
 * stdin so the waker exits immediately when its parent closes stdin or dies.
 */
export async function wakeOnDarwin(path: string, hooks: PathWakerHooks): Promise<never> {
  const ffi: unknown = await import(BUN_FFI);
  if (!isBunFfi(ffi)) hooks.fail(`${BUN_FFI} names no dlopen, ptr and read`);
  const library = darwinCLibrary.names[0];
  if (library === undefined) hooks.fail('darwinCLibrary names no C library');
  const { symbols } = ffi.dlopen(library, {
    open: { args: ['ptr', 'i32'], returns: 'i32' },
    kqueue: { args: [], returns: 'i32' },
    kevent: { args: ['i32', 'ptr', 'i32', 'ptr', 'i32', 'ptr'], returns: 'i32' },
    __error: { args: [], returns: 'ptr' },
  });
  if (!isDarwinSymbols(symbols)) hooks.fail(`${library} opened without open, kqueue, kevent and __error`);
  const errno = (): number => {
    const location = symbols.__error();
    if (typeof location !== 'number') hooks.fail(`libc returned errno location ${String(location)}`);
    return ffi.read.i32(location, 0);
  };
  const pathBuf = Buffer.from(`${path}\0`);
  const fd = symbols.open(ffi.ptr(pathBuf), O_EVTONLY | O_CLOEXEC);
  if (fd < 0) hooks.armFailed('open', errno());
  const kq = symbols.kqueue();
  if (kq < 0) hooks.armFailed('kqueue', errno());
  // Two struct kevent entries (32 bytes each): ident u64, filter i16, flags u16, fflags u32, data i64, udata ptr.
  const changes = new Uint8Array(64);
  const changeView = new DataView(changes.buffer);
  changeView.setBigUint64(0, BigInt(fd), true);
  changeView.setInt16(8, EVFILT_VNODE, true);
  changeView.setUint16(10, EV_ADD | EV_CLEAR, true);
  changeView.setUint32(12, NOTE_WRITE | NOTE_EXTEND | GONE, true);
  changeView.setBigUint64(32, 0n, true);
  changeView.setInt16(40, EVFILT_READ, true);
  changeView.setUint16(42, EV_ADD | EV_CLEAR, true);
  if (symbols.kevent(kq, ffi.ptr(changes), 2, 0, 0, 0) < 0) hooks.armFailed('kevent', errno());
  const event = new Uint8Array(32);
  const eventView = new DataView(event.buffer);
  for (;;) {
    hooks.wake();
    let count = symbols.kevent(kq, 0, 0, ffi.ptr(event), 1, 0);
    while (count < 0) {
      const failed = errno();
      if (failed !== EINTR) hooks.fail(`kevent on ${path} failed with errno ${failed}`);
      count = symbols.kevent(kq, 0, 0, ffi.ptr(event), 1, 0);
    }
    if (eventView.getInt16(8, true) === EVFILT_READ) {
      process.exit(0);
    }
    if ((eventView.getUint32(12, true) & GONE) !== 0) {
      hooks.wake();
      hooks.fail(`${path} was deleted, renamed or revoked`);
    }
  }
}
