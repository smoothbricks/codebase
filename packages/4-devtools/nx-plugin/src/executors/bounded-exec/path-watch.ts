import { spawn } from 'node:child_process';
import { realpathSync, writeSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { getSystemErrorName } from 'node:util';
import { wakeOnDarwin } from './path-watch.darwin.js';
import { wakeOnLinux } from './path-watch.linux.js';

/** This module run as a program is the kernel waker `armPathWatch` spawns. */
const WAKER = fileURLToPath(import.meta.url);
/** The waker's exit status when it could not arm its watch; its stderr is then one `<syscall> <errno>` line. */
const ARM_FAILED = 3;
const ARM_SYSCALLS = ['open', 'kqueue', 'kevent', 'inotify_init1', 'inotify_add_watch'] as const;
export type ArmSyscall = (typeof ARM_SYSCALLS)[number];
const ARM_FAILURE = new RegExp(`^(${ARM_SYSCALLS.join('|')}) (\\d+)\\n$`);
const WAKE = new Uint8Array([10]);

/** Platform waker callbacks: write a wakeup byte, report arming failure, or report a post-arm failure. */
export interface PathWakerHooks {
  readonly wake: () => void;
  readonly armFailed: (syscall: ArmSyscall, errno: number) => never;
  readonly fail: (message: string) => never;
}

/** The waker could not ask the kernel to watch `path`: the wait would have had nothing to wake it. */
export class WakerArmError extends Error {
  readonly path: string;
  readonly syscall: ArmSyscall;
  readonly errno: number;

  constructor(path: string, syscall: ArmSyscall, errno: number) {
    super(`cannot watch ${path}: ${syscall} failed with ${getSystemErrorName(-errno)} (errno ${errno})`);
    this.name = 'WakerArmError';
    this.path = path;
    this.syscall = syscall;
    this.errno = errno;
  }
}

export interface PathWatch {
  stop(): Promise<void>;
}

export interface PathWatchHandlers {
  readonly onChange: () => void;
  readonly onClose?: (error: Error) => void;
}

const WAKERS: Partial<Record<NodeJS.Platform, (path: string, hooks: PathWakerHooks) => Promise<never>>> = {
  darwin: wakeOnDarwin,
  linux: wakeOnLinux,
};

/**
 * Arm a kernel path watch on `path` (kqueue `EVFILT_VNODE` on `O_EVTONLY` on macOS, `inotify` on Linux) and resolve
 * only once the kernel watch is armed, never using Bun's FSEvents-backed `fs.watch`. Every subsequent kernel change
 * calls `handlers.onChange`. Callers should judge the current state once after `armPathWatch` resolves so changes made
 * before or concurrently with arming are always seen.
 */
export function armPathWatch(path: string, handlers: PathWatchHandlers, signal?: AbortSignal): Promise<PathWatch> {
  if (signal?.aborted) {
    return Promise.reject(signal.reason);
  }
  const waker = spawn(process.execPath, ['--config=/dev/null', WAKER, path], { stdio: ['pipe', 'pipe', 'pipe'] });
  waker.stdin.on('error', () => undefined);

  let armed = false;
  let stopped = false;
  let stderr = '';
  waker.stderr.setEncoding('utf8').on('data', (text: string) => {
    stderr += text;
  });

  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: stop() closes the waker's stdin and signals this process's own child, so the waker exits promptly and the kernel reaps it
  const closed = new Promise<void>((resolve) => {
    waker.once('error', () => resolve());
    waker.once('close', () => resolve());
  });

  const stop = async (): Promise<void> => {
    stopped = true;
    waker.stdin.end();
    if (waker.exitCode === null && waker.signalCode === null) {
      waker.kill();
    }
    await closed;
  };
  const handle: PathWatch = { stop };

  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: the waker is this process's own child executing local open/kqueue or inotify syscalls and immediately writes one armed byte or exits with its errno; an AbortSignal also stops and reaps it
  return new Promise<PathWatch>((resolve, reject) => {
    const onArmAbort = (): void => {
      void stop().finally(() => reject(signal?.reason));
    };
    signal?.addEventListener('abort', onArmAbort, { once: true });

    waker.stdout.on('data', () => {
      if (stopped) return;
      if (!armed) {
        armed = true;
        signal?.removeEventListener('abort', onArmAbort);
        resolve(handle);
        return;
      }
      handlers.onChange();
    });

    waker.once('error', (error) => {
      signal?.removeEventListener('abort', onArmAbort);
      if (!armed) {
        reject(error);
      } else if (!stopped) {
        handlers.onClose?.(error);
      }
    });

    waker.once('close', (code, exitSignal) => {
      signal?.removeEventListener('abort', onArmAbort);
      const unarmed = code === ARM_FAILED ? ARM_FAILURE.exec(stderr) : null;
      const syscall = ARM_SYSCALLS.find((name) => name === unarmed?.[1]);
      const error =
        syscall === undefined
          ? new Error(`the waker on ${path} ended (${code ?? exitSignal}) before the wait was over: ${stderr}`)
          : new WakerArmError(path, syscall, Number(unarmed?.[2]));
      if (!armed) {
        reject(error);
      } else if (!stopped) {
        handlers.onClose?.(error);
      }
    });
  });
}

function isMainEntry(): boolean {
  const entry = process.argv[1];
  if (entry === undefined) {
    return false;
  }
  try {
    return realpathSync(entry) === realpathSync(WAKER);
  } catch {
    return false;
  }
}

if (isMainEntry()) {
  const [target] = process.argv.slice(2);
  if (target === undefined) {
    writeSync(2, `usage: ${process.execPath} ${WAKER} <path>\n`);
    process.exit(1);
  }
  const fail = (message: string): never => {
    writeSync(2, `${message}\n`);
    process.exit(1);
  };
  const armFailed = (syscall: ArmSyscall, errno: number): never => {
    writeSync(2, `${syscall} ${errno}\n`);
    process.exit(ARM_FAILED);
  };
  const wake = (): void => {
    try {
      writeSync(1, WAKE);
    } catch (error) {
      fail(`cannot wake the wait on ${target}: ${error instanceof Error ? error.message : String(error)}`);
    }
  };
  const run = WAKERS[process.platform];
  if (run === undefined) {
    fail(`no kernel waker for ${process.platform}`);
  } else {
    await run(target, { wake, armFailed, fail });
  }
}
