import { writeSync } from 'node:fs';
import { connect, type Socket } from 'node:net';
import { startedUs } from '@smoothbricks/procinfo';
import { DEADLINE_PATIENCE, judgeReap } from '../../process-group.js';
import { HOST_MEMORY } from './host-memory.js';
import { collectOwnedMembers, signalVerifiedMember } from './owned-members.js';

/**
 * The waiter a leaf's command runs under (`leaf-peak.ts`; specs/cowshed/13_telemetry.md, "Job resource peaks"). Started
 * on Bun as `bun --config=/dev/null peak-waiter.js <report fd> <fds> <file> [args…]`, it spawns `file args` with its
 * own stdin, stdout and stderr and each descriptor `fds` names (comma-separated) at its own number, writes the
 * command's pid to the report descriptor, waits for the command, writes its peak there, each as one JSON line, and
 * ends as the command did: with its exit code, or with its signal raised on itself.
 *
 * When `BOUNDED_EXEC_OWNER_POOL` and `BOUNDED_EXEC_OWNER_TOKEN` are set (for lock-guarded measured compiles), the
 * waiter acts as the surviving direct parent holding the unreaped child's process identity (`11_shell.md`): it
 * attaches to the `cpu-pool` owner-guard protocol BEFORE spawning the compiler (so holder death before attach prevents
 * the compiler from ever starting), and on an unexpected holder-death `{"op":"retire"}` command kills and reaps its
 * own direct child and every group/descendant member via `@smoothbricks/procinfo` before replying `owner-retired`.
 */

interface BunSubprocess {
  readonly exited: Promise<number>;
  readonly exitCode: number | null;
  readonly signalCode: NodeJS.Signals | null;
  readonly pid: number;
  resourceUsage(): { readonly maxRSS: number } | undefined;
}

/** The two Bun APIs the waiter uses. */
interface BunSpawner {
  readonly version: string;
  spawn(argv: string[], options: { stdio: (number | 'inherit' | 'ignore')[] }): BunSubprocess;
}

function isBunSpawner(runtime: unknown): runtime is BunSpawner {
  return (
    typeof runtime === 'object' &&
    runtime !== null &&
    'spawn' in runtime &&
    typeof runtime.spawn === 'function' &&
    'version' in runtime &&
    typeof runtime.version === 'string'
  );
}

/** How often, in ms, the waiter sums what its command's tree holds while the command runs. */
const SAMPLE_MS = 250;
const OWNER_POOL_ENV = 'BOUNDED_EXEC_OWNER_POOL';
const OWNER_TOKEN_ENV = 'BOUNDED_EXEC_OWNER_TOKEN';
const IGNORED = ['SIGINT', 'SIGTERM', 'SIGHUP'] as const;
const bun: unknown = Reflect.get(globalThis, 'Bun');
const [reportFd, list, file, ...args] = process.argv.slice(2);
if (!isBunSpawner(bun) || HOST_MEMORY === null || reportFd === undefined || list === undefined || file === undefined) {
  throw new Error('peak-waiter runs on Bun, on Linux or macOS, as `peak-waiter.js <report fd> <fds> <file> [args…]`');
}
const memory = HOST_MEMORY;
const report = (
  line:
    | { started: number }
    | { peakBytes: number; source: 'tree' | 'rusage' | 'rusage-fallback' }
    | { unmeasured: string }
    | { retireFailed: string },
): void => {
  try {
    writeSync(Number(reportFd), `${JSON.stringify(line)}\n`);
  } catch {
    // The executor that would read the report is gone.
  }
};

const ownerPoolSocket = process.env[OWNER_POOL_ENV];
const ownerToken = process.env[OWNER_TOKEN_ENV];
delete process.env[OWNER_POOL_ENV];
delete process.env[OWNER_TOKEN_ENV];

interface OwnerGuardConnection {
  readonly socket: Socket;
  onRetire(handler: () => void): void;
  sendRetired(ok: boolean, detail?: string): Promise<void>;
}

async function attachOwnerGuard(socketPath: string, token: string): Promise<OwnerGuardConnection | null> {
  return new Promise<OwnerGuardConnection | null>((resolve) => {
    // smoo-lint-ignore WAIT-CONNECT -- WHY unbounded: connect and attach-owner handshake are bounded by the 5s timer below, and the attached owner-guard socket lives until child exit or cpu-pool close
    const conn = connect(socketPath);
    let attached = false;
    let settled = false;
    let buffered = '';
    let retireHandler: (() => void) | null = null;
    let retirePending = false;
    const done = (value: OwnerGuardConnection | null): void => {
      if (settled) return;
      settled = true;
      resolve(value);
    };
    const timer = setTimeout(() => {
      conn.destroy();
      done(null);
    }, 5_000);
    timer.unref();
    conn.on('connect', () => {
      conn.write(`${JSON.stringify({ op: 'attach-owner', version: 2, ownerToken: token })}\n`);
    });
    conn.on('data', (chunk: Buffer) => {
      buffered += chunk.toString('utf8');
      for (let nl = buffered.indexOf('\n'); nl !== -1; nl = buffered.indexOf('\n')) {
        const line = buffered.slice(0, nl);
        buffered = buffered.slice(nl + 1);
        const trimmed = line.trim();
        if (!attached) {
          clearTimeout(timer);
          if (trimmed === '{"ok":true,"owner":"attached"}') {
            attached = true;
            const guard: OwnerGuardConnection = {
              socket: conn,
              onRetire(handler) {
                retireHandler = handler;
                if (retirePending) {
                  retirePending = false;
                  handler();
                }
              },
              sendRetired(ok, detail) {
                return new Promise<void>((sent) => {
                  if (conn.destroyed || !conn.writable) {
                    sent();
                    return;
                  }
                  const msg = ok
                    ? { op: 'owner-retired', version: 2, ok: true }
                    : { op: 'owner-retired', version: 2, ok: false, ...(detail === undefined ? {} : { detail }) };
                  const ackTimer = setTimeout(() => {
                    conn.destroy();
                    sent();
                  }, 5_000);
                  ackTimer.unref();
                  conn.once('close', () => {
                    clearTimeout(ackTimer);
                    sent();
                  });
                  conn.end(`${JSON.stringify(msg)}\n`);
                });
              },
            };
            done(guard);
          } else {
            conn.destroy();
            done(null);
          }
          continue;
        }
        if (trimmed === '{"op":"retire"}') {
          if (retireHandler !== null) retireHandler();
          else retirePending = true;
        }
      }
    });
    conn.on('error', () => {
      clearTimeout(timer);
      done(null);
    });
    conn.on('close', () => {
      clearTimeout(timer);
      done(null);
    });
  });
}

let ownerGuard: OwnerGuardConnection | null = null;
if (ownerPoolSocket !== undefined && ownerPoolSocket !== '' && ownerToken !== undefined && ownerToken !== '') {
  ownerGuard = await attachOwnerGuard(ownerPoolSocket, ownerToken);
  if (ownerGuard === null) {
    report({ unmeasured: 'owner-guard attach to cpu-pool was refused before spawn' });
    writeSync(2, 'bounded-exec: owner-guard attach to cpu-pool failed; refusing to start compile\n');
    process.exit(1);
  }
}

const passed = list === '' ? [] : list.split(',').map(Number);
const stdio: (number | 'inherit' | 'ignore')[] = ['inherit', 'inherit', 'inherit'];
for (let fd = 3; fd <= Math.max(2, ...passed); fd += 1) stdio.push(passed.includes(fd) ? fd : 'ignore');
const ignore = (): void => {};
for (const signal of IGNORED) process.on(signal, ignore);
let child: BunSubprocess;
try {
  child = bun.spawn([file, ...args], { stdio });
} catch (error) {
  const reason = error instanceof Error ? error.message : String(error);
  await ownerGuard?.sendRetired(true);
  report({ unmeasured: `the command did not start: ${reason}` });
  writeSync(2, `bounded-exec: could not start ${file}: ${reason}\n`);
  process.exit(1);
}
report({ started: child.pid });
const root = child.pid;
const knownBirths = new Map<number, number>();
let rootBirthUs: number | null = null;
try {
  rootBirthUs = startedUs(root);
  if (rootBirthUs !== null) {
    knownBirths.set(root, rootBirthUs);
  }
} catch {
  // Birth probe will be re-checked fail-closed during retirement inspection.
}

let childExited = false;
void child.exited.then(() => {
  childExited = true;
});
const retainOwnedBirths = (): void => {
  if (ownerGuard === null) return;
  collectOwnedMembers({
    selfPid: process.pid,
    rootPid: root,
    childAlive: !childExited,
    rootBirthUs,
    knownBirths,
  });
};
// Retain initial descendant births right at launch (not just at shutdown) so descendants that
// later leave the process group stay tracked in `knownBirths` (`11_shell.md`).
retainOwnedBirths();

let retirePromise: Promise<void> | null = null;
const retireOwnedSubtree = (): Promise<void> => {
  if (retirePromise !== null) return retirePromise;
  retirePromise = (async (): Promise<void> => {
    // Kill the direct unreaped child AND every birth-verified process in our owned group/tree
    // (except ourselves) before reaping; fail closed if membership inspection fails!
    for (let round = 0; ; round += 1) {
      const inspected = collectOwnedMembers({
        selfPid: process.pid,
        rootPid: root,
        childAlive: !childExited,
        rootBirthUs,
        knownBirths,
      });
      if (!inspected.ok) {
        if (!childExited) {
          if (rootBirthUs !== null) {
            signalVerifiedMember({ pid: root, birthUs: rootBirthUs }, 'SIGKILL');
          } else {
            try {
              process.kill(root, 'SIGKILL');
            } catch {
              // Direct unreaped child already exited.
            }
          }
        }
        report({ retireFailed: inspected.reason });
        await ownerGuard?.sendRetired(false, inspected.reason);
        return;
      }
      for (const member of inspected.members) {
        signalVerifiedMember(member, 'SIGKILL');
      }
      if (!childExited) {
        if (rootBirthUs !== null) {
          signalVerifiedMember({ pid: root, birthUs: rootBirthUs }, 'SIGKILL');
        } else {
          try {
            process.kill(root, 'SIGKILL');
          } catch {
            // Child already exited.
          }
        }
      }
      const verdict = judgeReap({
        round,
        patience: DEADLINE_PATIENCE,
        members: !childExited || inspected.members.length > 0,
      });
      if (verdict.kind === 'empty') {
        await child.exited;
        const postExit = collectOwnedMembers({
          selfPid: process.pid,
          rootPid: root,
          childAlive: false,
          rootBirthUs,
          knownBirths,
        });
        if (!postExit.ok) {
          report({ retireFailed: postExit.reason });
          await ownerGuard?.sendRetired(false, postExit.reason);
        } else if (postExit.members.length > 0) {
          const msg = `members-left in group ${process.pid}: [${postExit.members.map((m) => m.pid).join(', ')}]`;
          report({ retireFailed: msg });
          await ownerGuard?.sendRetired(false, msg);
        } else {
          await ownerGuard?.sendRetired(true);
        }
        return;
      }
      if (verdict.kind === 'members-left') {
        const msg = `members-left in group ${process.pid}: [${inspected.members.map((m) => m.pid).join(', ')}]`;
        report({ retireFailed: msg });
        await ownerGuard?.sendRetired(false, msg);
        return;
      }
      await new Promise<void>((done) => setTimeout(done, DEADLINE_PATIENCE.pauseMs));
    }
  })();
  return retirePromise;
};

let retireRequested = false;
ownerGuard?.onRetire(() => {
  retireRequested = true;
  void retireOwnedSubtree().finally(() => {
    process.exit(137);
  });
});

let treePeak = 0;
let treeSampled = false;
let unreadTree: string | null = null;
let reading: Promise<void> | null = null;
const sample = async (): Promise<void> => {
  retainOwnedBirths();
  try {
    treePeak = Math.max(treePeak, await memory.treeResidentBytes(root));
    treeSampled = true;
  } catch (error) {
    unreadTree ??= error instanceof Error ? error.message : String(error);
  }
};
// A read still running when the next period starts takes that period too: reads of one tree never overlap.
const sampler = setInterval(() => {
  reading ??= sample().finally(() => {
    reading = null;
  });
}, SAMPLE_MS);
await child.exited;
clearInterval(sampler);
await reading;
if (retireRequested && retirePromise !== null) {
  await retirePromise;
  process.exit(137);
}
if (unreadTree !== null) {
  writeSync(
    2,
    `bounded-exec: the command tree's resident sum could not be read (${unreadTree}); its peak is the larger of what was read and its largest process's ru_maxrss\n`,
  );
}
const usage = child.resourceUsage();
if (usage === undefined) {
  report({ unmeasured: 'Bun read no resource usage for the exited command' });
} else {
  const rusageBytes = memory.peakBytes(usage.maxRSS, bun.version);
  const peakBytes = Math.max(treePeak, rusageBytes);
  const source: 'tree' | 'rusage' | 'rusage-fallback' =
    unreadTree !== null ? 'rusage-fallback' : treeSampled && treePeak >= rusageBytes ? 'tree' : 'rusage';
  report({ peakBytes, source });
}
if (ownerGuard !== null) {
  const inspected = collectOwnedMembers({
    selfPid: process.pid,
    rootPid: root,
    childAlive: false,
    rootBirthUs,
    knownBirths,
  });
  if (!inspected.ok) {
    report({ retireFailed: inspected.reason });
    await ownerGuard.sendRetired(false, inspected.reason);
    writeSync(2, `bounded-exec: owner retirement check failed (${inspected.reason}); tainting locks\n`);
    process.exit(1);
  }
  if (inspected.members.length === 0) {
    await ownerGuard.sendRetired(true);
  }
  // If leftovers remain, leave retirement verification to the live executor (which sends `clear-owner` or `taint-locks`).
}
if (child.signalCode !== null) {
  for (const signal of IGNORED) process.removeListener(signal, ignore);
  process.kill(process.pid, child.signalCode);
}
process.exit(child.exitCode ?? 1);
