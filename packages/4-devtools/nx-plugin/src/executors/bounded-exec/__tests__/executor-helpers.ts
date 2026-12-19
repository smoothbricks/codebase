import { afterAll, afterEach, beforeAll, expect } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { access, mkdir, mkdtemp, open, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { outsideTreesTmpdir } from '@smoothbricks/cargo-retain/testing/outside-trees';
import { standInCowshed, type StandInMode } from '../../../__tests__/stand-in-cowshed.js';
import { processGroupHasMembers } from '../../../process-group.js';
import { ownedSocketDirectory, processesOf } from '../../../testing.js';
import { TEST_GATE_SERVED_ENV } from '../case-gate.js';
import { type CpuPool, createCpuPool } from '../cpu-pool.js';
import {
  type BoundedExecContext,
  createProcessTreeKiller,
  type ProcessTreeKiller,
  type TempVolume,
} from '../executor.js';
import { MBX_AGING_MS_ENV, RESERVATIONS_ENV, RESERVATIONS_UNSERVED_ENV } from '../mbx-reservations.js';
import { cowshedSubtreeOwner, type SubtreeOwner } from '../owned-subtree.js';
import { CPU_POOL_ENV, type InheritedCpuPool, readInheritedCpuPool } from '../pool-environment.js';
import { type RamTempAcquisition, type RamTempError, type RamTempLease, type Result } from '../ram-temp.js';
import { CPU_TOKENS_ENV } from '../runner-sizing.js';
import { type TempVolumeSpace } from '../verdict.js';

const workspaces: string[] = [];
const ownedProcessGroups = new Set<number>();
const originalStdoutWrite = process.stdout.write;
const originalStderrWrite = process.stderr.write;

/**
 * The first line of a long-lived fixture: its process group, which the test owns from then on. afterEach kills every
 * owned group, so a test that fails or is aborted mid-run leaves none of its fixture behind.
 */
const OWNED_GROUP_LINE =
  "console.log('owned-pgid=' + require('node:child_process').execFileSync('ps', ['-o', 'pgid=', '-p', String(process.pid)], { encoding: 'utf8' }).trim());";
/** A fixture's lifeline: bounded-exec holds the write end of its stdin, so a test runner that dies ends it too. */
const LIFELINE = "process.stdin.on('end', () => process.exit(0));\nprocess.stdin.resume();";

/** A run's stdout reader that owns the group its fixture names on its first line ({@link OWNED_GROUP_LINE}). */
function ownFixtureGroup(owned: { group?: number }): (chunk: string) => void {
  return (chunk) => {
    const named = /owned-pgid=(\d+)/.exec(chunk)?.[1];
    if (named === undefined || owned.group !== undefined) return;
    owned.group = Number(named);
    ownedProcessGroups.add(owned.group);
  };
}

/** The run is over: its fixture's group is empty, and the test gives up its claim before the pgid can be reused. */
function releaseFixtureGroup(owned: { group?: number }): void {
  if (owned.group === undefined) throw new Error('the fixture never named its process group');
  expect(processGroupHasMembers(owned.group)).toBe(false);
  ownedProcessGroups.delete(owned.group);
}

/** What the nextest cases declare as `parallelism`, and so what they ask: the suite runs under no inherited ceiling. */
const nextestWant = 8;

/**
 * Every sizing variable a holder exports to its command (specs/cowshed/05_gateway.md, "Runners are sized to the count",
 * "Cargo reads its holder's jobserver"). This suite's own process runs under them when a gate's `bounded-exec` started
 * and the executor reads them as inherited ceilings and pool beside the ones its cases construct, so the suite clears
 * them (specs/cowshed/08_testing.md: fixtures clear every inherited sizing variable before they set their own).
 * `MBX_SCHEDULER` is the switch of mbx's one pool (mbx-pool.ts): under a gate job's canonical mbx environment it would
 * reserve every leaf a case runs on its run's endpoint, and no case here is about that pool. `MBX_SCHED_DISABLE` is what
 * a reservation hands its work: a gate's leaf that runs this suite reserved, so the suite would read itself as nested
 * inside a grant (mbxPool), and the case about mbx's pool builds its
 * own. `MBX_SCHEDULER_PRIORITY` is the job's priority in that pool: a gate job carries `normal`, and the case about the
 * pool asserts the priority of a job that names none. `MBX_RESERVATIONS_SOCKET` is the endpoint of the Nx run that ran
 * this suite: a case about mbx's pool serves its own. `BOUNDED_EXEC_RESERVATIONS_UNSERVED` is why that run served none,
 * which a case about a run without an endpoint sets itself.
 */
const INHERITED_SIZING_ENV = [
  CPU_POOL_ENV,
  CPU_TOKENS_ENV,
  'NEXTEST_TEST_THREADS',
  'RUST_TEST_THREADS',
  'CARGO_BUILD_JOBS',
  'GOMAXPROCS',
  'RAYON_NUM_THREADS',
  'TOKIO_WORKER_THREADS',
  'CARGO_MAKEFLAGS',
  'MAKEFLAGS',
  'MFLAGS',
  'MBX_SCHEDULER',
  'MBX_SCHED_DISABLE',
  'MBX_SCHEDULER_PRIORITY',
  RESERVATIONS_ENV,
  RESERVATIONS_UNSERVED_ENV,
  TEST_GATE_SERVED_ENV,
  MBX_AGING_MS_ENV,
] as const;
const inheritedSizing = INHERITED_SIZING_ENV.map((name) => [name, process.env[name]] as const);

/**
 * Prints the budget variables it sees, then what a grandchild sees: a command's environment reaches its descendants,
 * so a budget that leaked past its grant shows on both lines.
 */
const BUDGET_PROBE = `const { execFileSync } = require('node:child_process');
const read = 'JSON.stringify([process.env.${CPU_POOL_ENV} ?? null, process.env.${CPU_TOKENS_ENV} ?? null])';
console.log(JSON.stringify([process.env.${CPU_POOL_ENV} ?? null, process.env.${CPU_TOKENS_ENV} ?? null]));
console.log(execFileSync('node', ['-p', read]).toString().trim());
`;

export function registerBoundedExecHooks(): void {
  beforeAll(() => {
    for (const name of INHERITED_SIZING_ENV) {
      delete process.env[name];
    }
  });

  afterAll(() => {
    for (const [name, value] of inheritedSizing) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  });

  afterEach(async () => {
    process.stdout.write = originalStdoutWrite;
    process.stderr.write = originalStderrWrite;
    for (const pid of ownedProcessGroups) {
      try {
        process.kill(-pid, 'SIGKILL');
      } catch (cause) {
        const code = cause instanceof Error && 'code' in cause ? cause.code : undefined;
        if (code !== 'ESRCH') {
          throw new Error(`cleanup owned readiness process group pgid=${pid} failed`, { cause });
        }
      } finally {
        ownedProcessGroups.delete(pid);
      }
    }
    await Promise.all(workspaces.splice(0).map((workspace) => rm(workspace, { recursive: true, force: true })));
  });
}

interface WorkspaceFixture {
  root: string;
  context: BoundedExecContext;
  write(filePath: string, contents: string): Promise<void>;
}

/** Everything written to the FIFO at `path` until its last writer closes it. */
async function readToEnd(path: string): Promise<string> {
  const handle = await open(path, 'r');
  try {
    return await handle.readFile('utf8');
  } finally {
    await handle.close();
  }
}

/** Reuses the real killer, delaying delivery (not the bound) until the named fixture is armed. */
function armedKiller(subject: string, ready: (pid: number) => Promise<void>) {
  const real = createProcessTreeKiller();
  const calls: NodeJS.Signals[] = [];
  const delivered: Array<{ pid: number; signal: NodeJS.Signals }> = [];
  let armed: Promise<void> | undefined;
  let group: number | undefined;
  return {
    calls,
    delivered,
    killer: {
      async kill(pid: number, signal: NodeJS.Signals) {
        group = pid;
        ownedProcessGroups.add(pid);
        armed ??= ready(pid);
        await armed;
        calls.push(signal);
        delivered.push({ pid, signal });
        await real.kill(pid, signal);
      },
    } satisfies ProcessTreeKiller,
    async armed() {
      expect(armed, `${subject}: readiness was never requested before timeout signal delivery`).toBeDefined();
      // The executor tolerates killer errors; re-await here so a failed readiness assertion cannot be swallowed.
      await armed;
    },
    /** Called only after leader exit and EOF from every descendant's inherited lifetime writer. */
    release() {
      if (group === undefined) throw new Error(`${subject}: no process group was armed`);
      ownedProcessGroups.delete(group);
    },
  };
}

/** A complete readiness line identifies a live member of the executor's own process group. */
async function armedPid(path: string, pgid: number, subject: string): Promise<number> {
  const text = await readToEnd(path);
  const match = /^ready pid=(\d+)\n$/.exec(text);
  const pid = Number(match?.[1]);
  const detail = `${subject}: ready=${JSON.stringify(text)} fifo=${path} pid=${pid} expected pgid=${pgid}`;
  expect(Number.isSafeInteger(pid) && pid > 0, `${detail}; state=unobserved (invalid readiness PID)`).toBe(true);
  // Bare `ps` through PATH: NixOS has no /bin/ps, and a failed spawn leaves stdout null.
  const observed = spawnSync('ps', ['-o', 'pid=,ppid=,pgid=,stat=', '-p', String(pid)], { encoding: 'utf8' });
  const observedStdout = observed.stdout ?? '';
  const state = `${detail}; state=${observedStdout.trim()} status=${observed.status} stderr=${observed.stderr} error=${observed.error}`;
  expect(observed.status, state).toBe(0);
  const [seenPid, , seenGroup, stat] = observedStdout.trim().split(/\s+/);
  expect(Number(seenPid), state).toBe(pid);
  expect(Number(seenGroup), state).toBe(pgid);
  expect(stat !== undefined && !stat.startsWith('Z'), state).toBe(true);
  return pid;
}

/**
 * A command that ignores SIGTERM, a disposition its `tail` inherits, and never exits on its own, so only the escalation
 * can end it; and `armed`, which resolves once it ignores SIGTERM. A killer that awaits `armed` before the graceful
 * signal sends it to a command that cannot die of it: a bound that fires before the command's shell has even run
 * `trap` (a 250 ms timer lost that race in a loaded gate) ends it on the default disposition, and the escalation under
 * test never runs. The command's FIFO write waits for the reader, so the announcement can neither precede the trap nor
 * be missed.
 */
function ignoresTerm(root: string): { command: string; armed: () => Promise<void> } {
  const fifo = join(root, 'armed.fifo');
  expect(spawnSync('mkfifo', [fifo]).status).toBe(0);
  return {
    command: `sh -c 'trap "" TERM; echo armed > "$0"; exec tail -f /dev/null' '${fifo}'`,
    armed: async () => {
      expect(await readToEnd(fifo)).toBe('armed\n');
    },
  };
}

async function createWorkspace(parent: string = tmpdir()): Promise<WorkspaceFixture> {
  const root = await mkdtemp(join(parent, 'smoothbricks-bounded-exec-'));
  workspaces.push(root);
  return {
    root,
    context: { root },
    async write(filePath: string, contents: string): Promise<void> {
      const absolutePath = join(root, filePath);
      await mkdir(dirname(absolutePath), { recursive: true });
      await writeFile(absolutePath, contents);
    },
  };
}

function leaseAt(directory: string): RamTempLease {
  return { directory, mountpoint: dirname(directory), attach: 'scripted attach', registryEntry: '0x1' };
}

/**
 * A temp volume whose answers are fixed, recording which handles were recorded, which leases released, each release
 * marked `(kept)` when its scratch was to be archived, and when space was read.
 */
function scriptedVolume(
  acquisition: Result<RamTempAcquisition, RamTempError>,
  full: RamTempError | null = null,
  space: TempVolumeSpace | null = null,
  ordinaryParent: string | null = null,
  mountpoint = '/unused-scripted-ram-mount',
): TempVolume & { released: string[]; order: string[] } {
  const released: string[] = [];
  const order: string[] = [];
  return {
    mountpoint,
    released,
    order,
    acquire: () => Promise.resolve(acquisition),
    get ordinaryParent(): string {
      if (ordinaryParent === null) {
        throw new Error('the scripted volume was built without an ordinary parent to answer');
      }
      return ordinaryParent;
    },
    record(lease, handle) {
      order.push(`record ${lease.directory} ${JSON.stringify(handle)}`);
      return Promise.resolve({ ok: true, value: undefined });
    },
    release(lease, keep) {
      released.push(lease.directory);
      order.push(`release ${lease.directory}${keep ? ' (kept)' : ''}`);
      return Promise.resolve({ ok: true, value: keep ? [`${lease.directory} archived by the scripted volume`] : [] });
    },
    fullness: () => Promise.resolve(full),
    space(lease) {
      order.push('space');
      if (space === null) {
        throw new Error(`the scripted volume holding ${lease.directory} was built without a space reading to answer`);
      }
      return Promise.resolve(space);
    },
  };
}

/** The command's owner: the installed cowshed's subtree verbs, answered by a stand-in that speaks their wire shapes. */
async function standInOwner(
  root: string,
  mode: StandInMode = { admission: 'admitted', retire: 'retire' },
): Promise<SubtreeOwner> {
  return cowshedSubtreeOwner(await standInCowshed(join(root, `stand-in-${mode.admission}-${mode.retire}`), mode));
}

/** Which of `pids` still run, a zombie counting as exited: a reparented one waits on its reaper, not on anything here. */
async function live(pids: readonly number[]): Promise<number[]> {
  const listed = await processesOf(pids);
  return pids.filter((pid) => listed.some((entry) => entry.pid === pid && !entry.stat.startsWith('Z')));
}

function captureWrite(chunks: string[], onChunk?: (text: string) => void): typeof process.stdout.write {
  return ((
    chunk: string | Uint8Array,
    encodingOrCallback?: BufferEncoding | ((error?: Error | null) => void),
    callback?: (error?: Error | null) => void,
  ) => {
    const text = chunk.toString();
    chunks.push(text);
    onChunk?.(text);
    const cb = typeof encodingOrCallback === 'function' ? encodingOrCallback : callback;
    cb?.();
    return true;
  }) as typeof process.stdout.write;
}

async function exists(path: string): Promise<boolean> {
  try {
    await access(path);
    return true;
  } catch {
    return false;
  }
}

/**
 * A parent's CPU pool of `tokens`, open while `body` runs. Its upstream never closes on its own. It charges its grants
 * against `memory` bytes, as a run's own pool does, or none, as a sub-pool.
 */
async function withPool<T>(
  tokens: number,
  body: (pool: CpuPool) => Promise<T>,
  memory: number | null = null,
): Promise<T> {
  const created = await createCpuPool(
    tokens,
    new Promise<void>(() => {}),
    memory === null ? null : { bytes: memory, source: 'a test run' },
    undefined,
    // A test's pool lends at once: the settle time is the pool's own table (cpu-pool.test.ts).
    { settleMs: 0, now: () => performance.now() },
  );
  if (!created.ok) {
    throw new Error(`cpu pool: ${created.error}`);
  }
  let result: { ok: true; value: T } | { ok: false; error: unknown };
  try {
    result = { ok: true, value: await body(created.pool) };
  } catch (error) {
    result = { ok: false, error };
  }
  const outcome = await created.pool.close();
  if (!outcome.ok) {
    const failure = new Error(`cpu pool did not close: ${outcome.error}`);
    throw result.ok ? failure : new AggregateError([result.error, failure], 'CPU pool body and cleanup failed');
  }
  if (!result.ok) throw result.error;
  return result.value;
}

/** The descriptor a run under `pool` inherits: the pool's own environment, read back the way a child reads it. */
function inheritedFrom(pool: CpuPool): InheritedCpuPool {
  const parent = readInheritedCpuPool(pool.environment);
  if (parent === null) {
    throw new Error('the pool environment names no endpoint');
  }
  return parent;
}

/**
 * A pool that grants every request one token at once and keeps the requests it was sent, in order: what a leaf asks of
 * its parent pool, read from the other side of the socket.
 */
interface FakePoolRequest {
  op?: string;
  want?: number;
  gated?: boolean;
  lend?: boolean;
  left?: number;
  task?: string;
  alone?: boolean;
}

async function fakePool(): Promise<{
  inherited: InheritedCpuPool;
  requests: FakePoolRequest[];
  close: () => Promise<void>;
}> {
  const directory = await ownedSocketDirectory('fake-pool-', 'p.sock');
  const socket = join(directory, 'p.sock');
  const requests: FakePoolRequest[] = [];
  const connections = new Set<Socket>();
  const server = createServer((connection) => {
    connections.add(connection);
    connection.on('close', () => connections.delete(connection));
    connection.on('error', () => connection.destroy());
    connection.once('data', (chunk) => {
      requests.push(JSON.parse(chunk.toString()));
      connection.write('{"ok":true,"lease":"queued","server":1}\n{"ok":true,"lease":"granted","tokens":1}\n');
    });
  });
  await new Promise<void>((listening) => server.listen(socket, listening));
  return {
    inherited: { socket, tokens: 1 },
    requests,
    close: async () => {
      for (const connection of connections) connection.destroy();
      await new Promise<void>((closed) => server.close(() => closed()));
      await rm(directory, { recursive: true, force: true });
    },
  };
}

/** The count a pool of `tokens` lends a run that wants `want`: min(want, tokens). */
function lentCount(want: number, tokens: number): number {
  return Math.min(want, tokens);
}

/**
 * Every path belongs to this fixture. Its ordinary parent, which the scripted volume names, lies outside every Git work
 * tree and Cargo workspace; its root is granted even when the suite inherits a RAM TMPDIR.
 */
async function withOrdinaryTempWorkspace(
  body: (workspace: WorkspaceFixture, ordinary: string) => Promise<void>,
): Promise<void> {
  const workspace = await createWorkspace(
    process.env.COWSHED_RUNTIME_LINK ?? (process.platform === 'darwin' ? '/private/tmp' : '/tmp'),
  );
  const inherited = process.env.TMPDIR;
  const ordinary = await mkdtemp(join(outsideTreesTmpdir(), 'bounded-exec-ordinary-'));
  workspaces.push(ordinary);
  const legacy = join(workspace.root, 'ram3');
  await workspace.write('ram3/.smoo-ram', 'legacy-volume-name\n');
  await workspace.write('ram3/existing', 'leave these bytes untouched\n');
  await workspace.write(
    'temp-probe.js',
    [
      "const fs = require('node:fs');",
      "const path = require('node:path');",
      'const directory = process.env.TMPDIR;',
      "fs.writeFileSync('observed-tmpdir', directory);",
      "fs.writeFileSync(path.join(directory, 'command-evidence'), 'command evidence\\n');",
      "console.log('actual-tmpdir=' + directory);",
      'process.exit(Number(process.env.PROBE_EXIT_CODE ?? 0));',
      '',
    ].join('\n'),
  );
  process.env.TMPDIR = legacy;
  try {
    await body(workspace, ordinary);
    expect((await readdir(legacy)).sort()).toEqual(['.smoo-ram', 'existing']);
    expect(await readFile(join(legacy, '.smoo-ram'), 'utf8')).toBe('legacy-volume-name\n');
    expect(await readFile(join(legacy, 'existing'), 'utf8')).toBe('leave these bytes untouched\n');
  } finally {
    if (inherited === undefined) delete process.env.TMPDIR;
    else process.env.TMPDIR = inherited;
  }
}

export {
  BUDGET_PROBE,
  INHERITED_SIZING_ENV,
  LIFELINE,
  OWNED_GROUP_LINE,
  armedKiller,
  armedPid,
  captureWrite,
  createWorkspace,
  exists,
  fakePool,
  ignoresTerm,
  inheritedFrom,
  inheritedSizing,
  leaseAt,
  lentCount,
  live,
  nextestWant,
  originalStderrWrite,
  originalStdoutWrite,
  ownFixtureGroup,
  ownedProcessGroups,
  readToEnd,
  releaseFixtureGroup,
  scriptedVolume,
  standInOwner,
  withOrdinaryTempWorkspace,
  withPool,
  workspaces,
};
export type { WorkspaceFixture };
