import { armPathWatch, type PathWatch, WakerArmError } from './executors/bounded-exec/path-watch.js';

export { WakerArmError };

/**
 * Resolves with the first value `find` returns other than null. `find` judges the whole state once the kernel watches
 * `path` and again after every change it reports there, so a change made before the watch exists is still seen. Each
 * judgment runs alone: a change reported while one runs brings another once it ends. For a directory a change is an
 * entry added, removed or renamed; for a file, a write to it.
 *
 * The watch is the shared kernel waker (`../executors/bounded-exec/path-watch.ts`) holding a kqueue EVFILT_VNODE watch
 * on darwin or an inotify watch on linux, which prints one byte once armed and one after every event. Bun's fs.watch is
 * not used: on darwin it is one FSEvents stream per process, started since-now after the call returns and restarted
 * whenever a watcher is added or removed, and it lost 3 of 200 single creates in a watched directory. Neither is
 * `tail -F`: GNU tail polls once a second on darwin, and no tail follows a directory.
 *
 * The wait ends on a kernel event, never on a timer; one that never comes is the leg's no-progress bound to report. It
 * fails with `WakerArmError` when the watch cannot be armed, with the waker's stderr when the waker ends first, with
 * what `find` throws, and with `signal`'s reason once it aborts. The waker is stopped and its close awaited, and a
 * judgment in flight is joined, before this settles, so neither outlives the wait.
 */
export async function whenFound<T>(
  path: string,
  find: () => T | null | Promise<T | null>,
  signal?: AbortSignal,
): Promise<T> {
  signal?.throwIfAborted();
  let resolveOutcome: (value: T) => void = () => {};
  let rejectOutcome: (reason?: unknown) => void = () => {};
  const outcomePromise = new Promise<T>((res, rej) => {
    resolveOutcome = res;
    rejectOutcome = rej;
  });
  const outcome = { promise: outcomePromise, resolve: resolveOutcome, reject: rejectOutcome };
  let settled = false;
  const resolve = (found: T): void => {
    settled = true;
    outcome.resolve(found);
  };
  const reject = (error: unknown): void => {
    settled = true;
    outcome.reject(error);
  };
  // The judgment in flight, if any: the wait joins it before it settles, so no `find` still reads its fixture after.
  let judging: Promise<void> | null = null;
  let again = false;
  const judge = async (): Promise<void> => {
    try {
      do {
        again = false;
        const found = await find();
        if (found !== null) resolve(found);
      } while (again && !settled);
    } catch (error) {
      reject(error);
    } finally {
      judging = null;
    }
  };
  const trigger = (): void => {
    if (settled) return;
    if (judging === null) judging = judge();
    else again = true;
  };
  const aborted = (): void => reject(signal?.reason);
  let watch: PathWatch | null = null;
  try {
    watch = await armPathWatch(path, { onChange: trigger, onClose: reject }, signal);
    signal?.throwIfAborted();
    signal?.addEventListener('abort', aborted, { once: true });
    trigger();
    return await outcome.promise;
  } finally {
    signal?.removeEventListener('abort', aborted);
    if (watch !== null) {
      await watch.stop();
    }
    await judging;
  }
}

/** `whenFound` for a condition: resolves once `ready` holds. */
export async function whenChanged(
  path: string,
  ready: () => boolean | Promise<boolean>,
  signal?: AbortSignal,
): Promise<void> {
  await whenFound(path, async () => ((await ready()) ? true : null), signal);
}
