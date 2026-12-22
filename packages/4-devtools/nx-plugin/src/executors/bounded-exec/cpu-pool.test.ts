import { afterEach, describe, expect, it, jest } from 'bun:test';
import { spawn } from 'node:child_process';
import {
  chmodSync,
  closeSync,
  constants,
  existsSync,
  mkdirSync,
  openSync,
  readdirSync,
  readSync,
  rmSync,
  statSync,
  writeSync,
} from 'node:fs';
import { writeFile } from 'node:fs/promises';
import { connect, createServer, type Socket } from 'node:net';
import { dirname, join } from 'node:path';
import { createInterface } from 'node:readline';
import typia from 'typia';
import { ownedSocketDirectory, socketNamespace } from '../../testing.js';
import { type CpuPool, createCpuPool, joinCpuPoolFlight, takeParentCpuTokens, type TokenGrant } from './cpu-pool.js';
import { type CpuLeaseProgress, type CpuLeaseQueued, HEARTBEAT_MS } from './lease-wait.js';
import {
  type BirthIdentity,
  collectOwnedMembers,
  createDarwinBootstrapProbes,
  createDarwinLibprocProbes,
  createHostOwnedMemberProbes,
  createLinuxBootstrapProbes,
  type DarwinScopedProbes,
  parseDarwinPsTable,
  parsePgrepPids,
  readDarwinGroupPids,
  readLinuxProcGroupPids,
  retireOwnedMembers,
  signalVerifiedMember,
} from './owned-members.js';
import { flatMemory } from './pool-admission.js';
import { CPU_POOL_ENV, type InheritedCpuPool, readInheritedCpuPool } from './pool-environment.js';
import { CPU_TOKENS_ENV } from './runner-sizing.js';

/** The pool's replies as the wire carries them, one line each. */
type PoolReply =
  | CpuLeaseProgress
  | CpuLeaseQueued
  | { ok: true; lease: 'granted'; tokens: number; charged?: number; ownerToken?: string }
  | { ok: true; owner: 'attached' | 'retired' | 'cleared' | 'tainted' }
  | { ok: true; shutdown: true }
  | { op: 'retire' }
  | { ok: true; flight: 'leader'; server: number; flightDir: string }
  | { ok: true; flight: 'follower'; server: number }
  | { ok: true; flight: 'recorded' }
  | { ok: true; flight: 'released' }
  | { ok: true; flight: 'result'; status: 'succeeded'; flightDir: string }
  | { ok: true; flight: 'result'; status: 'failed'; exitCode: number; error: string }
  | { ok: false; code: 'invalid-request' | 'lock-tainted'; error: string };

const parseReply = typia.json.createAssertParse<PoolReply>();

type Granted = Extract<TokenGrant, { granted: true }>;

/** A raw child connection: its replies come one line at a time, and `closed` resolves when it ends. */
interface Child {
  readonly socket: Socket;
  readonly closed: Promise<void>;
  next(): Promise<PoolReply>;
}

interface Opened {
  readonly pool: CpuPool;
  readonly parent: InheritedCpuPool;
}

const NEVER: Promise<void> = new Promise<void>(() => {});
const QUEUED: PoolReply = { ok: true, lease: 'queued', server: process.pid };
const pools: CpuPool[] = [];
const sockets: Socket[] = [];
const directories: string[] = [];
// Descriptors a test opened on a pool's jobserver fifo, as a make-protocol client does.
const descriptors: number[] = [];

afterEach(async () => {
  for (const socket of sockets.splice(0)) {
    socket.destroy();
  }
  for (const fd of descriptors.splice(0)) {
    closeSync(fd);
  }
  for (const pool of pools.splice(0)) {
    // Every pool a test leaves open is closed here, and its outcome is asserted, not dropped.
    expect(await pool.close()).toEqual({ ok: true });
  }
  for (const directory of directories.splice(0)) {
    rmSync(directory, { recursive: true, force: true });
  }
});

/** Make a pool of `tokens` and read its endpoint back through the same path a child uses. */
async function openPool(tokens: number, closed: Promise<void> = NEVER): Promise<Opened> {
  const made = await createCpuPool(tokens, closed, null);
  if (!made.ok) {
    throw new Error(made.error);
  }
  pools.push(made.pool);
  const parent = readInheritedCpuPool(made.pool.environment);
  if (parent === null) {
    throw new Error('the pool environment names no endpoint');
  }
  return { pool: made.pool, parent };
}

/** A granted lease for a child that the pool must admit: a refusal here is a test failure. */
async function takeOrThrow(parent: InheritedCpuPool, want: number): Promise<Granted> {
  const grant = await takeParentCpuTokens(parent, want, null);
  if (!grant.granted) {
    throw new Error(`the pool refused ${want} tokens: ${grant.reason}`);
  }
  return grant;
}

/**
 * The count a child is granted for `want`. The grant is released and its close awaited before
 * returning, so the next ask starts from the pool as this one left it.
 */
async function grantedFor(parent: InheritedCpuPool, want: number): Promise<number> {
  const grant = await takeParentCpuTokens(parent, want, null);
  if (!grant.granted) {
    throw new Error(`the pool refused ${want} tokens: ${grant.reason}`);
  }
  grant.release();
  await grant.closed;
  return grant.tokens;
}

/**
 * `call`'s result, made with this process's socket namespace moved to `namespace`, as `testing.test.ts` moves it: with
 * the Nx and Cowshed roots set aside, only the temp directory is left to fall back to. The shared namespace also holds
 * every concurrent run's pools, so a listing of it says nothing about one call; a private one holds only that call's.
 */
async function inSocketNamespace<T>(namespace: string, call: () => Promise<T>): Promise<T> {
  const outer = Object.fromEntries(
    ['NX_SOCKET_DIR', 'COWSHED_RUNTIME_LINK', 'TMPDIR'].map((name) => [name, process.env[name]]),
  );
  delete process.env.NX_SOCKET_DIR;
  delete process.env.COWSHED_RUNTIME_LINK;
  process.env.TMPDIR = namespace;
  try {
    expect(socketNamespace().directory).toBe(namespace);
    return await call();
  } finally {
    for (const [name, value] of Object.entries(outer)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }
}

/**
 * A raw child: connects, writes `request` as its one line, and reads the replies. The child's
 * socket errors are recorded and surfaced by `next()`, never dropped.
 */
function childOf(endpoint: string, request: string): Child {
  const socket = connect(endpoint);
  sockets.push(socket);
  socket.setEncoding('utf8');
  const lines: string[] = [];
  let buffered = '';
  let ended = false;
  let failure: Error | undefined;
  let wake: (() => void) | undefined;
  const rouse = (): void => {
    const resume = wake;
    wake = undefined;
    resume?.();
  };
  socket.on('connect', () => {
    socket.write(`${request}\n`);
  });
  socket.on('data', (chunk: string) => {
    buffered += chunk;
    for (let newline = buffered.indexOf('\n'); newline !== -1; newline = buffered.indexOf('\n')) {
      lines.push(buffered.slice(0, newline));
      buffered = buffered.slice(newline + 1);
    }
    rouse();
  });
  socket.on('error', (error: Error) => {
    failure = error;
    rouse();
  });
  const closed = new Promise<void>((resolve) => {
    socket.once('close', () => {
      ended = true;
      rouse();
      resolve();
    });
  });
  return {
    socket,
    closed,
    async next(): Promise<PoolReply> {
      for (;;) {
        const line = lines.shift();
        if (line !== undefined) {
          const reply = parseReply(line);
          if ('progress' in reply) continue;
          return reply;
        }
        if (ended) {
          throw (
            failure ?? new Error(`the pool closed before replying to ${request.slice(0, 80)} (${request.length} bytes)`)
          );
        }
        await new Promise<void>((resolve) => {
          wake = resolve;
        });
      }
    },
  };
}

/** Read a child process's stdout until `marker` has been printed. */
async function untilLine(stream: ReadableStream<Uint8Array>, marker: string): Promise<void> {
  const reader = stream.getReader();
  const decoder = new TextDecoder();
  let text = '';
  while (!text.includes(marker)) {
    const next = await reader.read();
    if (next.done) {
      throw new Error(`the child exited before printing ${marker}: ${text}`);
    }
    text += decoder.decode(next.value, { stream: true });
  }
  reader.releaseLock();
}

/** The fifo a pool's environment names for Cargo and make, which name the same one. */
function jobserverFifo(pool: CpuPool): string {
  const flags = pool.environment.CARGO_MAKEFLAGS ?? '';
  expect(pool.environment.MAKEFLAGS).toBe(flags);
  const named = /^-j --jobserver-auth=fifo:(\/\S+)$/.exec(flags)?.[1];
  if (named === undefined) {
    throw new Error(`the pool names no jobserver fifo: ${JSON.stringify(pool.environment)}`);
  }
  return named;
}

/**
 * A make-protocol client of `fifo`, opened read-write as Cargo opens it, and non-blocking here so that `take` reads
 * what the fifo holds now and an empty fifo reads 0.
 */
function jobserverClient(fifo: string): { take(most: number): number; give(count: number): void } {
  const fd = openSync(fifo, constants.O_RDWR | constants.O_NONBLOCK);
  descriptors.push(fd);
  return {
    take(most) {
      try {
        return readSync(fd, Buffer.alloc(most), 0, most, null);
      } catch (error) {
        if (error instanceof Error && 'code' in error && error.code === 'EAGAIN') return 0;
        throw error;
      }
    },
    give(count) {
      expect(writeSync(fd, Buffer.alloc(count, '+'))).toBe(count);
    },
  };
}

/** Wait for `count` token bytes in `fifo` and take them, as a blocked Cargo does; resolves to the count it took. */
async function awaitTokens(fifo: string, count: number): Promise<number> {
  const fd = openSync(fifo, constants.O_RDONLY | constants.O_NONBLOCK);
  const reader = Bun.file(fd).stream().getReader();
  let taken = 0;
  try {
    while (taken < count) {
      const chunk = await reader.read();
      if (chunk.done) break;
      taken += chunk.value.byteLength;
    }
  } finally {
    await reader.cancel();
    closeSync(fd);
  }
  return taken;
}

describe('the parent-held CPU pool', () => {
  it('admits queued children first-in, first-out, each at most its want', async () => {
    const { parent } = await openPool(4);
    const a = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 3 }));
    expect(await a.next()).toEqual(QUEUED);
    expect(await a.next()).toEqual({ ok: true, lease: 'granted', tokens: 3 });
    const b = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 2 }));
    expect(await b.next()).toEqual(QUEUED);
    expect(await b.next()).toEqual({ ok: true, lease: 'granted', tokens: 1 });
    const c = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 2 }));
    expect(await c.next()).toEqual(QUEUED);
    const d = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 3 }));
    expect(await d.next()).toEqual(QUEUED);
    a.socket.destroy();
    expect(await c.next()).toEqual({ ok: true, lease: 'granted', tokens: 2 });
    expect(await d.next()).toEqual({ ok: true, lease: 'granted', tokens: 1 });
  });

  it('never grants more than the pool holds, and admits queued siblings in arrival order', async () => {
    const { parent } = await openPool(4);
    const request = JSON.stringify({ op: 'cpu-pool', want: 2 });
    const one = childOf(parent.socket, request);
    expect(await one.next()).toEqual(QUEUED);
    expect(await one.next()).toEqual({ ok: true, lease: 'granted', tokens: 2 });
    const two = childOf(parent.socket, request);
    expect(await two.next()).toEqual(QUEUED);
    expect(await two.next()).toEqual({ ok: true, lease: 'granted', tokens: 2 });
    // Two siblings of two hold all four tokens: each later sibling queues, and holds nothing.
    const third = childOf(parent.socket, request);
    expect(await third.next()).toEqual(QUEUED);
    const fourth = childOf(parent.socket, request);
    expect(await fourth.next()).toEqual(QUEUED);
    const fifth = childOf(parent.socket, request);
    expect(await fifth.next()).toEqual(QUEUED);
    const sixth = childOf(parent.socket, request);
    expect(await sixth.next()).toEqual(QUEUED);
    one.socket.destroy();
    expect(await third.next()).toEqual({ ok: true, lease: 'granted', tokens: 2 });
    two.socket.destroy();
    expect(await fourth.next()).toEqual({ ok: true, lease: 'granted', tokens: 2 });
    third.socket.destroy();
    expect(await fifth.next()).toEqual({ ok: true, lease: 'granted', tokens: 2 });
    fourth.socket.destroy();
    expect(await sixth.next()).toEqual({ ok: true, lease: 'granted', tokens: 2 });
  });

  it('drops a queued child that closes, and still admits the next child', async () => {
    const { parent } = await openPool(4);
    const holder = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 4 }));
    expect(await holder.next()).toEqual(QUEUED);
    expect(await holder.next()).toEqual({ ok: true, lease: 'granted', tokens: 4 });
    const queued = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 2 }));
    expect(await queued.next()).toEqual(QUEUED);
    queued.socket.destroy();
    await queued.closed;
    // The server may process the two closes in either order: a dropped waiter is never granted, so
    // the next child gets its tokens in both orders.
    holder.socket.destroy();
    const next = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 2 }));
    expect(await next.next()).toEqual(QUEUED);
    expect(await next.next()).toEqual({ ok: true, lease: 'granted', tokens: 2 });
  });

  //#region smoo/cowshed!n/a-case-starts-on-a-core
  it("grants a lent request only when no leaf's request waits: a leaf that asks after it is granted first", async () => {
    const { parent } = await openPool(1);
    const granted: PoolReply = { ok: true, lease: 'granted', tokens: 1 };
    const holder = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 1 }));
    expect(await holder.next()).toEqual(QUEUED);
    expect(await holder.next()).toEqual(granted);
    const lent = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 1, lend: true }));
    expect(await lent.next()).toEqual(QUEUED);
    const leaf = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 1 }));
    expect(await leaf.next()).toEqual(QUEUED);
    holder.socket.destroy();
    expect(await leaf.next()).toEqual(granted);
    leaf.socket.destroy();
    expect(await lent.next()).toEqual(granted);
  });

  it('refuses a lent request for more than one token', async () => {
    const { parent } = await openPool(2);
    const lent = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 2, lend: true }));
    expect(await lent.next()).toMatchObject({ ok: false, code: 'invalid-request' });
  });

  it('lends a freed token to the waiting case whose leaf has the most work left', async () => {
    const { parent } = await openPool(1);
    const granted: PoolReply = { ok: true, lease: 'granted', tokens: 1 };
    const lend = (left: number) =>
      childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 1, lend: true, left }));
    const holder = lend(0);
    expect(await holder.next()).toEqual(QUEUED);
    expect(await holder.next()).toEqual(granted);
    const short = lend(10);
    expect(await short.next()).toEqual(QUEUED);
    const long = lend(500);
    expect(await long.next()).toEqual(QUEUED);
    holder.socket.destroy();
    expect(await long.next()).toEqual(granted);
    long.socket.destroy();
    expect(await short.next()).toEqual(granted);
  });

  it('leaves the token a leaf returns to the next leaf for the settle time: a case that waited before it is lent none', async () => {
    const made = await createCpuPool(1, NEVER, null, undefined, { settleMs: 3_600_000, now: () => performance.now() });
    if (!made.ok) throw new Error(made.error);
    pools.push(made.pool);
    const parent = readInheritedCpuPool(made.pool.environment);
    if (parent === null) throw new Error('the pool environment names no endpoint');
    const leaf = JSON.stringify({ op: 'cpu-pool', want: 1 });
    const holder = childOf(parent.socket, leaf);
    expect(await holder.next()).toEqual(QUEUED);
    expect(await holder.next()).toEqual({ ok: true, lease: 'granted', tokens: 1 });
    const waiting = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 1, lend: true }));
    expect(await waiting.next()).toEqual(QUEUED);
    holder.socket.destroy();
    await holder.closed;
    const next = childOf(parent.socket, leaf);
    expect(await next.next()).toEqual(QUEUED);
    const first = await Promise.race([waiting.next().then(() => 'the case'), next.next().then(() => 'the next leaf')]);
    expect(first).toBe('the next leaf');
  });

  it('says how long tokens stood idle beside a leaf granted fewer than it asked', async () => {
    const clock = { now: 0 };
    const made = await createCpuPool(4, NEVER, null, undefined, { settleMs: 0, now: () => clock.now });
    if (!made.ok) throw new Error(made.error);
    pools.push(made.pool);
    const parent = readInheritedCpuPool(made.pool.environment);
    if (parent === null) throw new Error('the pool environment names no endpoint');
    const ask = (request: Record<string, unknown>) =>
      childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', ...request }));
    const wide = ask({ want: 3 });
    expect(await wide.next()).toEqual(QUEUED);
    expect(await wide.next()).toEqual({ ok: true, lease: 'granted', tokens: 3 });
    const starved = ask({ want: 4 });
    expect(await starved.next()).toEqual(QUEUED);
    expect(await starved.next()).toEqual({ ok: true, lease: 'granted', tokens: 1 });
    // Ten seconds with every token held, then the wide leaf ends: three tokens free beside the starved one, of which
    // a case takes one, so two stand idle for the twenty seconds that follow.
    clock.now = 10_000;
    wide.socket.destroy();
    const lentCase = ask({ want: 1, lend: true });
    expect(await lentCase.next()).toEqual(QUEUED);
    expect(await lentCase.next()).toEqual({ ok: true, lease: 'granted', tokens: 1 });
    clock.now = 30_000;
    lentCase.socket.destroy();
    starved.socket.destroy();
    const after = ask({ want: 4 });
    expect(await after.next()).toEqual(QUEUED);
    expect(await after.next()).toEqual({ ok: true, lease: 'granted', tokens: 4 });
    expect(made.summary()).toEqual({ idleBesideStarvedMs: 2 * 20_000, starved: 1, lent: 1 });
    expect(await made.pool.close()).toEqual({ ok: true });
    clock.now = 60_000;
    expect(made.summary()).toEqual({ idleBesideStarvedMs: 2 * 20_000, starved: 1, lent: 1 });
  });
  //#endregion smoo/cowshed!n/a-case-starts-on-a-core

  it('heartbeats a queued child on its actor every heartbeat until a holder returns the token', async () => {
    jest.useFakeTimers();
    try {
      const { parent } = await openPool(1);
      const holder = await takeOrThrow(parent, 1);
      const child = connect(parent.socket);
      sockets.push(child);
      const lines = createInterface({ input: child })[Symbol.asyncIterator]();
      child.once('connect', () => child.write('{"op":"cpu-pool","want":1}\n'));
      expect((await lines.next()).value).toBe(`{"ok":true,"lease":"queued","server":${process.pid}}`);
      const progress = lines.next();
      jest.advanceTimersByTime(HEARTBEAT_MS);
      expect((await progress).value).toBe('{"ok":true,"progress":1}');
      holder.release();
      expect((await lines.next()).value).toBe('{"ok":true,"lease":"granted","tokens":1}');
    } finally {
      jest.useRealTimers();
    }
  });

  it("returns a SIGKILLed holder's tokens to its queued sibling", async () => {
    const { parent } = await openPool(4);
    // A plain Node-API child: it needs no typia transform, and SIGKILL closes its socket as a crash does.
    // Its connected socket keeps the child alive, so it needs no timer.
    const holder = Bun.spawn(
      [
        process.execPath,
        '-e',
        `
        const { connect } = require('node:net');
        const socket = connect(${JSON.stringify(parent.socket)});
        socket.on('connect', () => socket.write('{"op":"cpu-pool","want":2}\\n'));
        socket.on('data', (chunk) => process.stdout.write(chunk));
        `,
      ],
      { stdout: 'pipe', stderr: 'inherit' },
    );
    try {
      await untilLine(holder.stdout, '"granted"');
      const filler = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 2 }));
      expect(await filler.next()).toEqual(QUEUED);
      expect(await filler.next()).toEqual({ ok: true, lease: 'granted', tokens: 2 });
      const sibling = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 2 }));
      expect(await sibling.next()).toEqual(QUEUED);
      holder.kill('SIGKILL');
      await holder.exited;
      expect(await sibling.next()).toEqual({ ok: true, lease: 'granted', tokens: 2 });
    } finally {
      holder.kill('SIGKILL');
      await holder.exited;
    }
  });

  it('treats a dead or non-socket endpoint as absent, and a malformed endpoint as no pool', async () => {
    const { pool, parent } = await openPool(2);
    expect(await pool.close()).toEqual({ ok: true });
    expect(await takeParentCpuTokens(parent, 1, null)).toMatchObject({ granted: false, cause: 'absent' });

    const stale = await ownedSocketDirectory('cpu-stale-', 'p.sock');
    directories.push(stale);
    await writeFile(join(stale, 'p.sock'), 'not a socket');
    expect(await takeParentCpuTokens({ socket: join(stale, 'p.sock'), tokens: 2 }, 1, null)).toMatchObject({
      granted: false,
      cause: 'absent',
    });

    expect(readInheritedCpuPool({ [CPU_POOL_ENV]: 'a\0b', [CPU_TOKENS_ENV]: '2' })).toBeNull();
    expect(await takeParentCpuTokens({ socket: 'a\0b', tokens: 2 }, 1, null)).toMatchObject({
      granted: false,
      cause: 'other',
    });
    expect(readInheritedCpuPool({ [CPU_POOL_ENV]: '', [CPU_TOKENS_ENV]: '2' })).toBeNull();
    expect(readInheritedCpuPool({ [CPU_POOL_ENV]: '/tmp/p.sock' })).toBeNull();
    expect(readInheritedCpuPool({ [CPU_TOKENS_ENV]: '4' })).toBeNull();
  });

  it('names its endpoint, count and jobserver fifo in private owned paths, and removes them on close', async () => {
    const made = await createCpuPool(3, NEVER, null);
    if (!made.ok) {
      throw new Error(made.error);
    }
    pools.push(made.pool);
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) {
      throw new Error('the pool environment names no endpoint');
    }
    expect(inherited.tokens).toBe(3);
    expect(made.pool.environment[CPU_TOKENS_ENV]).toBe('3');
    expect(statSync(dirname(inherited.socket)).mode & 0o777).toBe(0o700);
    expect(statSync(inherited.socket).mode & 0o777).toBe(0o600);
    // The jobserver fifo lies beside the socket, as private, and holds the pool's tokens but the implicit first.
    const fifo = jobserverFifo(made.pool);
    expect(dirname(fifo)).toBe(dirname(inherited.socket));
    expect(statSync(fifo).isFIFO()).toBe(true);
    expect(statSync(fifo).mode & 0o777).toBe(0o600);
    const cargo = jobserverClient(fifo);
    expect(cargo.take(3)).toBe(2);
    cargo.give(2);
    expect(await made.pool.close()).toEqual({ ok: true });
    expect(await made.pool.close()).toEqual({ ok: true });
    expect(existsSync(fifo)).toBe(false);
    expect(existsSync(dirname(inherited.socket))).toBe(false);
  });

  it('refuses each malformed request, and keeps admitting valid ones', async () => {
    const { parent } = await openPool(2);
    const malformed = [
      'not json',
      '{"op":"other","want":1}',
      '{"op":"cpu-pool","want":0}',
      '{"op":"cpu-pool","want":1.5}',
      // A grant never grows, so `grow` is a field like any other this pool does not read.
      '{"op":"cpu-pool","want":1,"grow":true}',
      'x'.repeat(5000),
      'x'.repeat(1024 * 1024),
    ];
    for (const line of malformed) {
      const refused = childOf(parent.socket, line);
      expect(await refused.next()).toMatchObject({ ok: false, code: 'invalid-request' });
    }
    expect((await takeOrThrow(parent, 2)).tokens).toBe(2);
  });

  it('destroys a granted child that sends a second request, returning its tokens', async () => {
    const { parent } = await openPool(2);
    const first = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 2 }));
    expect(await first.next()).toEqual(QUEUED);
    expect(await first.next()).toEqual({ ok: true, lease: 'granted', tokens: 2 });
    first.socket.write(`${JSON.stringify({ op: 'cpu-pool', want: 1 })}\n`);
    await first.closed;
    expect((await takeOrThrow(parent, 2)).tokens).toBe(2);
  });

  it('makes release idempotent, closes the connection, and grants again', async () => {
    const { parent } = await openPool(2);
    const grant = await takeOrThrow(parent, 2);
    grant.release();
    grant.release();
    await grant.closed;
    expect((await takeOrThrow(parent, 2)).tokens).toBe(2);
  });

  it('closes a lent pool and its grandchildren when the upstream grant closes', async () => {
    const upstream = await openPool(4);
    const lent = await takeOrThrow(upstream.parent, 2);
    const sub = await openPool(lent.tokens, lent.closed);
    const grandchild = await takeParentCpuTokens(sub.parent, 2, null);
    if (!grandchild.granted) {
      throw new Error(`the sub-pool refused its grandchild: ${grandchild.reason}`);
    }
    // The grandchild asks its whole want and the sub-pool grants all it was lent.
    expect(grandchild.tokens).toBe(2);

    expect(await upstream.pool.close()).toEqual({ ok: true });
    await lent.closed;
    await grandchild.closed;
    expect(await sub.pool.close()).toEqual({ ok: true });
    expect(existsSync(dirname(sub.parent.socket))).toBe(false);
    expect(await takeParentCpuTokens(sub.parent, 1, null)).toMatchObject({ granted: false, cause: 'absent' });
    expect(await takeParentCpuTokens(upstream.parent, 1, null)).toMatchObject({ granted: false, cause: 'absent' });
  });

  it('asks for its own want whatever count it inherited, and the grant follows that ask', async () => {
    const cases = [
      { want: 1, inherited: 8, tokens: 1 },
      { want: 8, inherited: 2, tokens: 8 },
      { want: 8, inherited: 8, tokens: 8 },
      { want: 3, inherited: 1, tokens: 3 },
    ];
    for (const check of cases) {
      // A fresh full pool isolates each ask from delivery of the previous client's close event.
      const { parent } = await openPool(8);
      expect(await grantedFor({ socket: parent.socket, tokens: check.inherited }, check.want)).toBe(check.tokens);
    }
  });

  it('never grants more than the live pool holds, even when the inherited count claims more', async () => {
    const { parent } = await openPool(2);
    // The child asks 8, but the live pool holds 2 and grants 2.
    expect(await grantedFor({ socket: parent.socket, tokens: 8 }, 8)).toBe(2);
  });

  it('reports a teardown that cannot remove its directory, and reports the same outcome on every close', async () => {
    const made = await createCpuPool(2, NEVER, null);
    if (!made.ok) {
      throw new Error(made.error);
    }
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) {
      throw new Error('the pool environment names no endpoint');
    }
    const directory = dirname(inherited.socket);
    directories.push(directory);
    // A nonempty subdirectory no one may read makes recursive removal fail on real files, not a stub.
    const stuck = join(directory, 'stuck');
    mkdirSync(stuck);
    await writeFile(join(stuck, 'held'), 'owned cleanup witness');
    chmodSync(stuck, 0o000);
    try {
      const first = await made.pool.close();
      expect(first).toMatchObject({ ok: false, error: expect.stringContaining('its directory was not removed') });
      expect(await made.pool.close()).toEqual(first);
    } finally {
      if (existsSync(stuck)) chmodSync(stuck, 0o700);
    }
  });

  it('makes no pool when its grant closes during setup, and refuses a non-positive count', async () => {
    // Made in the shared namespace, the private one keeps the pool's socket short and where the sandbox admits it.
    const namespace = await ownedSocketDirectory('cpu-ns-', join('cpu-pool-XXXXXX', 'p.sock'));
    directories.push(namespace);
    const made = await inSocketNamespace(namespace, () => createCpuPool(2, Promise.resolve(), null));
    // This refusal comes only after the pool listens, so the call made its directory, and it left nothing behind.
    expect(made).toEqual({
      ok: false,
      error: 'the grant that lends this CPU pool closed while the pool was being made',
    });
    expect(readdirSync(namespace)).toEqual([]);
    await expect(createCpuPool(0, NEVER, null)).rejects.toBeInstanceOf(RangeError);
  });

  it('grows dynamically when refreshCapacity reports newly available cores and wakes queued waiters', async () => {
    let availableCores = 1;
    const closed = new Promise<void>(() => {});
    const made = await createCpuPool(1, closed, null, undefined, undefined, () => availableCores);
    expect(made.ok).toBe(true);
    if (!made.ok) return;
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    try {
      const first = childOf(inherited.socket, JSON.stringify({ op: 'cpu-pool', want: 1 }));
      expect(await first.next()).toEqual(QUEUED);
      expect(await first.next()).toEqual({ ok: true, lease: 'granted', tokens: 1 });
      const second = childOf(inherited.socket, JSON.stringify({ op: 'cpu-pool', want: 2 }));
      expect(await second.next()).toEqual(QUEUED);
      // Simulate Incus restoring vCPUs mid-run: next drain (triggered by a third arrival or heartbeat)
      // expands the fifo and admits the waiting leaf with the newly freed tokens.
      availableCores = 3;
      const third = childOf(inherited.socket, JSON.stringify({ op: 'cpu-pool', want: 1 }));
      expect(await third.next()).toEqual(QUEUED);
      expect(await second.next()).toEqual({ ok: true, lease: 'granted', tokens: 2 });
      first.socket.destroy();
      expect(await third.next()).toEqual({ ok: true, lease: 'granted', tokens: 1 });
      second.socket.destroy();
      third.socket.destroy();
    } finally {
      await made.pool.close();
    }
  });

  it("lends a 1-token pool's implicit slot to a socket child, since its fifo holds no byte", async () => {
    const { pool, parent } = await openPool(1);
    expect(jobserverClient(jobserverFifo(pool)).take(1)).toBe(0);
    // The holder is not using its own token while it waits on this child: lending it is what avoids the deadlock.
    const first = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 2 }));
    expect(await first.next()).toEqual(QUEUED);
    expect(await first.next()).toEqual({ ok: true, lease: 'granted', tokens: 1 });
    const second = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 1 }));
    expect(await second.next()).toEqual(QUEUED);
    first.socket.destroy();
    expect(await second.next()).toEqual({ ok: true, lease: 'granted', tokens: 1 });
  });

  it('grants no byte a fifo reader holds, and wakes its queued head when the reader writes it back', async () => {
    const { pool, parent } = await openPool(2);
    const cargo = jobserverClient(jobserverFifo(pool));
    // Cargo takes the fifo's one byte: only the implicit slot is left to lend.
    expect(cargo.take(1)).toBe(1);
    const first = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 2 }));
    expect(await first.next()).toEqual(QUEUED);
    expect(await first.next()).toEqual({ ok: true, lease: 'granted', tokens: 1 });
    const second = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 1 }));
    expect(await second.next()).toEqual(QUEUED);
    const third = childOf(parent.socket, JSON.stringify({ op: 'cpu-pool', want: 1 }));
    expect(await third.next()).toEqual(QUEUED);
    // No socket child releases anything: only the fifo turning readable can wake the head, and it takes the byte.
    cargo.give(1);
    expect(await second.next()).toEqual({ ok: true, lease: 'granted', tokens: 1 });
    // The implicit slot goes back with the first child, to the next in line.
    first.socket.destroy();
    expect(await third.next()).toEqual({ ok: true, lease: 'granted', tokens: 1 });
  });

  it("writes a released child's bytes back to the fifo, where Cargo and the next child both find them", async () => {
    const { pool, parent } = await openPool(3);
    const fifo = jobserverFifo(pool);
    const cargo = jobserverClient(fifo);
    const holder = await takeOrThrow(parent, 3);
    expect(holder.tokens).toBe(3);
    // The grant took both bytes and the implicit slot: the fifo is empty while it holds them.
    expect(cargo.take(2)).toBe(0);
    holder.release();
    await holder.closed;
    // The pool hears the close after the child does; a waiting reader takes the two bytes it writes back.
    expect(await awaitTokens(fifo, 2)).toBe(2);
    cargo.give(2);
    expect(await grantedFor(parent, 3)).toBe(3);
  });
});

describe("a run's CPU pool says what it grants", () => {
  /** Every stderr line this process writes while `body` runs. */
  async function stderrDuring(body: () => Promise<void>): Promise<string> {
    const write = process.stderr.write;
    let said = '';
    process.stderr.write = ((chunk: string | Uint8Array, ...rest: unknown[]) => {
      said += String(chunk);
      return Reflect.apply(write, process.stderr, [chunk, ...rest]);
    }) as typeof process.stderr.write;
    try {
      await body();
    } finally {
      process.stderr.write = write;
    }
    return said;
  }

  it('names the leaf, its charge, what the holders are charged of the run, and what the bound holds live', async () => {
    const made = await createCpuPool(2, NEVER, { bytes: 100, source: 'a test run' }, () => ({
      ok: true,
      usage: { anon: 30, shmem: 5, source: 'a test cgroup' },
    }));
    if (!made.ok) throw new Error(made.error);
    pools.push(made.pool);
    const parent = readInheritedCpuPool(made.pool.environment);
    if (parent === null) throw new Error('the pool environment names no endpoint');
    const said = await stderrDuring(async () => {
      const first = await takeParentCpuTokens(parent, 1, 40, { task: 'app:test' });
      const second = await takeParentCpuTokens(parent, 1, 25);
      expect(first.granted && second.granted).toBe(true);
      if (first.granted) first.release();
      if (second.granted) second.release();
    });
    expect(said).toContain(
      'granted app:test 1 of 1 tokens charged 40 bytes: holders charged 40 of 100 bytes, live anon+shmem 35 bytes (anon 30, shmem 5, a test cgroup)',
    );
    expect(said).toContain('granted a leaf 1 of 1 tokens charged 25 bytes: holders charged 65 of 100 bytes');
  });

  it('says that the live memory could not be read, and why, rather than leaving it out', async () => {
    const made = await createCpuPool(2, NEVER, { bytes: 100, source: 'a test run' }, () => ({
      ok: false,
      reason: 'EACCES: permission denied',
    }));
    if (!made.ok) throw new Error(made.error);
    pools.push(made.pool);
    const parent = readInheritedCpuPool(made.pool.environment);
    if (parent === null) throw new Error('the pool environment names no endpoint');
    const said = await stderrDuring(async () => {
      const grant = await takeParentCpuTokens(parent, 1, 40, { task: 'app:test' });
      expect(grant.granted).toBe(true);
      if (grant.granted) grant.release();
    });
    expect(said).toContain('live anon+shmem unread (EACCES: permission denied)');
  });

  it('says nothing of a sub-pool, which charges no memory', async () => {
    const made = await createCpuPool(2, NEVER, null);
    if (!made.ok) throw new Error(made.error);
    pools.push(made.pool);
    const parent = readInheritedCpuPool(made.pool.environment);
    if (parent === null) throw new Error('the pool environment names no endpoint');
    const said = await stderrDuring(async () => {
      const grant = await takeParentCpuTokens(parent, 1, null, { task: 'app:test' });
      expect(grant.granted).toBe(true);
      if (grant.granted) grant.release();
    });
    expect(said).not.toContain('granted');
  });
});

describe('protocol v2, lock-set exclusivity, exclusive oversize, and socket singleflight', () => {
  it('rejects unknown protocol versions and mixed v1/v2 fields', async () => {
    const { parent } = await openPool(4);
    const badRequests = [
      JSON.stringify({ op: 'cpu-pool', version: 3, want: 1 }),
      JSON.stringify({ op: 'cpu-pool', version: 0, want: 1 }),
      JSON.stringify({ op: 'cpu-pool', version: 1, want: 1, lockIds: ['cargo:release'] }),
      JSON.stringify({ op: 'cpu-pool', version: 1, want: 1, floorKiB: 1024 }),
      JSON.stringify({ op: 'cpu-pool', version: 2, want: 1, memory: { kind: 'flat', kiB: 10 }, parallelism: 2 }),
      JSON.stringify({ op: 'join-flight', version: 3, flightKey: 'k' }),
    ];
    for (const req of badRequests) {
      const refused = childOf(parent.socket, req);
      expect(await refused.next()).toMatchObject({ ok: false, code: 'invalid-request' });
    }
    expect((await takeOrThrow(parent, 2)).tokens).toBe(2);
  });

  it('removes granted entries by ID so lock-blocked waiters hold 0 CPU/RAM while disjoint peers proceed', async () => {
    const made = await createCpuPool(8, NEVER, { bytes: 1000, source: 'test' });
    if (!made.ok) throw new Error(made.error);
    pools.push(made.pool);
    const parent = readInheritedCpuPool(made.pool.environment);
    if (parent === null) throw new Error('expected inherited pool');

    // Holder A holds lock 'cargo:release' with 4 tokens and 200 bytes.
    const holderA = await takeParentCpuTokens(parent, 4, flatMemory(200), {
      task: 'helper-arm64',
      lockIds: ['cargo:release'],
    });
    expect(holderA.granted).toBe(true);
    if (!holderA.granted) return;

    // Waiter B wants the same lock 'cargo:release' — it must wait at 0 CPU / 0 RAM!
    const waiterB = takeParentCpuTokens(parent, 4, flatMemory(200), {
      task: 'cli-x64',
      lockIds: ['cargo:release'],
    });
    // Waiter C arrives BEHIND B with a disjoint lock 'cargo:debug' — ID-based removal must admit C immediately!
    const disjointC = await takeParentCpuTokens(parent, 4, flatMemory(200), {
      task: 'napi-debug',
      lockIds: ['cargo:debug'],
    });
    expect(disjointC.granted).toBe(true);
    if (!disjointC.granted) return;
    expect(disjointC.tokens).toBe(4);

    // Release holder A -> waiter B now acquires its full 4 tokens!
    holderA.release();
    await holderA.closed;
    const grantB = await waiterB;
    expect(grantB.granted).toBe(true);
    if (grantB.granted) {
      expect(grantB.tokens).toBe(4);
      grantB.release();
      await grantB.closed;
    }
    disjointC.release();
    await disjointC.closed;
  });

  it('grants an oversized request 1 token exclusively when empty and blocks even 0-memory neighbors until release', async () => {
    const made = await createCpuPool(4, NEVER, { bytes: 100, source: 'test' });
    if (!made.ok) throw new Error(made.error);
    pools.push(made.pool);
    const parent = readInheritedCpuPool(made.pool.environment);
    if (parent === null) throw new Error('expected inherited pool');

    const huge = await takeParentCpuTokens(parent, 4, flatMemory(400), { task: 'huge' });
    expect(huge.granted).toBe(true);
    if (!huge.granted) return;
    expect(huge.tokens).toBe(1);
    expect(huge.oversized).toEqual({ memory: 100 });

    // A 0-memory neighbor behind the oversized holder must remain queued until the oversized holder releases.
    const neighbor = childOf(
      parent.socket,
      JSON.stringify({ op: 'cpu-pool', version: 2, want: 1, memory: { kind: 'flat', bytes: 0 } }),
    );
    expect(await neighbor.next()).toEqual(QUEUED);
    huge.release();
    await huge.closed;
    expect(await neighbor.next()).toMatchObject({ ok: true, lease: 'granted', tokens: 1 });
  });

  it('coordinates run-scoped singleflight over the pool socket: success, retained failure, leader death, and follower cancellation', async () => {
    const { parent } = await openPool(2);

    // 1. Leader succeeds -> waiting follower wakes immediately, late caller gets retained result.
    const leader1 = await joinCpuPoolFlight(parent, 'flight:ok', 'shard1');
    expect(leader1.kind).toBe('leader');
    if (leader1.kind !== 'leader') return;

    const rawFollower = childOf(
      parent.socket,
      JSON.stringify({ op: 'join-flight', version: 2, flightKey: 'flight:ok', task: 'shard2-raw' }),
    );
    expect(await rawFollower.next()).toEqual({ ok: true, flight: 'follower', server: process.pid });

    // Follower cancellation does not disturb leader or other followers.
    const abortCtrl = new AbortController();
    const cancelledPromise = joinCpuPoolFlight(parent, 'flight:ok', 'shard-cancel', abortCtrl.signal);
    abortCtrl.abort();
    const cancelled = await cancelledPromise;
    expect(cancelled.kind).toBe('refused');

    await leader1.complete({ status: 'succeeded' });
    expect(await rawFollower.next()).toEqual({
      ok: true,
      flight: 'result',
      status: 'succeeded',
      flightDir: leader1.flightDir,
    });

    const late1 = await joinCpuPoolFlight(parent, 'flight:ok', 'shard3');
    expect(late1).toMatchObject({
      kind: 'result',
      outcome: { status: 'succeeded' },
      waited: false,
      flightDir: leader1.flightDir,
    });
    // Release all reader leases on flight:ok so pool shutdown drains cleanly.
    await leader1.releaseArtifacts();
    if (late1.kind === 'result' && late1.releaseArtifacts !== undefined) {
      await late1.releaseArtifacts();
    }
    rawFollower.socket.write(`${JSON.stringify({ op: 'release-flight', version: 2, flightKey: 'flight:ok' })}\n`);
    expect(await rawFollower.next()).toEqual({ ok: true, flight: 'released' });

    // 2. Leader fails -> waiting follower and late caller both receive retained failure.
    const leader2 = await joinCpuPoolFlight(parent, 'flight:fail', 'shard1');
    expect(leader2.kind).toBe('leader');
    if (leader2.kind !== 'leader') return;
    const rawFailFollower = childOf(
      parent.socket,
      JSON.stringify({ op: 'join-flight', version: 2, flightKey: 'flight:fail', task: 'shard2-raw' }),
    );
    expect(await rawFailFollower.next()).toEqual({ ok: true, flight: 'follower', server: process.pid });
    await leader2.complete({ status: 'failed', exitCode: 101, error: 'rustc failed' });
    expect(await rawFailFollower.next()).toEqual({
      ok: true,
      flight: 'result',
      status: 'failed',
      exitCode: 101,
      error: 'rustc failed',
    });
    const late2 = await joinCpuPoolFlight(parent, 'flight:fail', 'shard3');
    expect(late2).toEqual({
      kind: 'result',
      outcome: { status: 'failed', exitCode: 101, error: 'rustc failed' },
      waited: false,
    });

    // 3. Leader disconnects before completing -> waiting follower wakes immediately with failure.
    const leader3 = await joinCpuPoolFlight(parent, 'flight:crash', 'shard1');
    expect(leader3.kind).toBe('leader');
    if (leader3.kind !== 'leader') return;
    const rawCrashFollower = childOf(
      parent.socket,
      JSON.stringify({ op: 'join-flight', version: 2, flightKey: 'flight:crash', task: 'shard2-raw' }),
    );
    expect(await rawCrashFollower.next()).toEqual({ ok: true, flight: 'follower', server: process.pid });
    leader3.abort();
    expect(await rawCrashFollower.next()).toMatchObject({ ok: true, flight: 'result', status: 'failed' });
    const late3 = await joinCpuPoolFlight(parent, 'flight:crash', 'shard3');
    expect(late3.kind).toBe('result');
    if (late3.kind === 'result') {
      expect(late3.outcome.status).toBe('failed');
    }
  });

  it('never strands followers when a flight leader sends a malformed, oversized, wrong-version, or wrong-key completion frame', async () => {
    const { parent } = await openPool(2);
    const badFrames = [
      { key: 'flight:bad-json', frame: 'not-json' },
      { key: 'flight:bad-oversize', frame: 'x'.repeat(5000) },
      {
        key: 'flight:bad-version',
        frame: JSON.stringify({
          op: 'complete-flight',
          version: 99,
          flightKey: 'flight:bad-version',
          status: 'succeeded',
        }),
      },
      {
        key: 'flight:bad-key',
        frame: JSON.stringify({ op: 'complete-flight', version: 2, flightKey: 'flight:other', status: 'succeeded' }),
      },
    ];
    for (const tc of badFrames) {
      const leaderRaw = childOf(
        parent.socket,
        JSON.stringify({ op: 'join-flight', version: 2, flightKey: tc.key, task: 'leader' }),
      );
      expect(await leaderRaw.next()).toMatchObject({ ok: true, flight: 'leader' });
      const followerRaw = childOf(
        parent.socket,
        JSON.stringify({ op: 'join-flight', version: 2, flightKey: tc.key, task: 'follower' }),
      );
      expect(await followerRaw.next()).toEqual({ ok: true, flight: 'follower', server: process.pid });

      // Leader sends bad second frame -> refused AND waiting follower MUST immediately wake with failure!
      leaderRaw.socket.write(`${tc.frame}\n`);
      expect(await leaderRaw.next()).toMatchObject({ ok: false, code: 'invalid-request' });
      expect(await followerRaw.next()).toMatchObject({ ok: true, flight: 'result', status: 'failed' });

      // Late joiner ALSO receives the retained failed result immediately instead of becoming a fresh leader or hanging!
      const late = await joinCpuPoolFlight(parent, tc.key, 'late');
      expect(late).toMatchObject({ kind: 'result', outcome: { status: 'failed' }, waited: false });
    }
  });

  it('bounds multibyte UTF-8 completion errors within MAX_REQUEST_BYTES and reports explicit ack failure when server closes', async () => {
    const { parent } = await openPool(2);
    const leader1 = await joinCpuPoolFlight(parent, 'flight:utf8', 'leader');
    expect(leader1.kind).toBe('leader');
    if (leader1.kind !== 'leader') return;
    const hugeMultibyteError = '🔥💥エラー'.repeat(1200);
    const ack1 = await leader1.complete({ status: 'failed', exitCode: 101, error: hugeMultibyteError });
    expect(ack1).toEqual({ ok: true });
    const late1 = await joinCpuPoolFlight(parent, 'flight:utf8', 'late');
    expect(late1.kind).toBe('result');
    if (late1.kind === 'result') {
      expect(late1.outcome.status).toBe('failed');
    }

    // If a server closes the socket before completion ack arrives, complete() returns { ok: false } instead of silently succeeding!
    const dropDir = await ownedSocketDirectory('drop-ack-', 'p.sock');
    const dropSocket = join(dropDir, 'p.sock');
    const dropServer = createServer((sock) => {
      let sentLeader = false;
      sock.on('data', () => {
        if (!sentLeader) {
          sentLeader = true;
          sock.write(
            `${JSON.stringify({ ok: true, flight: 'leader', server: process.pid, flightDir: join(dropDir, 'f') })}\n`,
          );
        } else {
          // Close without sending `{"ok":true,"flight":"recorded"}`!
          sock.destroy();
        }
      });
    });
    await new Promise<void>((done) => dropServer.listen(dropSocket, done));
    try {
      const leader2 = await joinCpuPoolFlight({ socket: dropSocket, tokens: 2 }, 'flight:lost-ack', 'leader');
      expect(leader2.kind).toBe('leader');
      if (leader2.kind === 'leader') {
        const ack2 = await leader2.complete({ status: 'succeeded' });
        expect(ack2.ok).toBe(false);
      }
    } finally {
      await new Promise<void>((done) => dropServer.close(() => done()));
      rmSync(dropDir, { recursive: true, force: true });
    }
  });

  it('wakes a runnable disjoint peer via FIFO token return while a lock-blocked head waits, and preserves the lending barrier', async () => {
    const { pool, parent } = await openPool(2);
    const fifo = jobserverFifo(pool);
    const cargo = jobserverClient(fifo);
    // Outside FIFO reader holds the 1 fifo token; only the implicit slot (1 token) remains free.
    expect(cargo.take(1)).toBe(1);

    // Holder A takes the implicit slot + lock L.
    const holderA = await takeParentCpuTokens(parent, 1, null, { task: 'holder-A', lockIds: ['lock:L'] });
    expect(holderA.granted).toBe(true);
    if (!holderA.granted) return;

    // Waiter B wants lock L (lock-blocked behind A).
    const waiterB = childOf(
      parent.socket,
      JSON.stringify({ op: 'cpu-pool', version: 2, want: 1, lockIds: ['lock:L'], task: 'waiter-B' }),
    );
    expect(await waiterB.next()).toEqual(QUEUED);

    // Disjoint waiter C arrives behind B with a disjoint lock, needing CPU (0 tokens free).
    const disjointC = childOf(
      parent.socket,
      JSON.stringify({ op: 'cpu-pool', version: 2, want: 1, lockIds: ['lock:D'], task: 'disjoint-C' }),
    );
    expect(await disjointC.next()).toEqual(QUEUED);

    // Return ONLY the outside FIFO byte while holder A STILL holds lock L!
    // Because `needsCpu` stayed true despite B's WaitLock skip, C MUST wake immediately!
    cargo.give(1);
    expect(await disjointC.next()).toMatchObject({
      ok: true,
      lease: 'granted',
      tokens: 1,
      ownerToken: expect.any(String),
    });

    // Now test lending barrier: release C so 1 token is free while B is still lock-blocked behind A;
    // a lent case behind B MUST NOT be granted while ordinary waiter B waits!
    disjointC.socket.destroy();
    await disjointC.closed;
    const lentCase = childOf(
      parent.socket,
      JSON.stringify({ op: 'cpu-pool', version: 2, want: 1, lend: true, left: 500 }),
    );
    expect(await lentCase.next()).toEqual(QUEUED);
    // Release A -> B takes the freed token & lock L BEFORE the lent case gets anything!
    holderA.release();
    await holderA.closed;
    expect(await waiterB.next()).toMatchObject({
      ok: true,
      lease: 'granted',
      tokens: 1,
      ownerToken: expect.any(String),
    });
    waiterB.socket.destroy();
    await waiterB.closed;
    expect(await lentCase.next()).toEqual({ ok: true, lease: 'granted', tokens: 1 });
  });

  it('survives valid extreme uint32/uint64 v2 boundary frames without crashing the pool actor', async () => {
    const made = await createCpuPool(4, NEVER, { bytes: 32 * 1024 ** 3, source: 'test' });
    if (!made.ok) throw new Error(made.error);
    pools.push(made.pool);
    const parent = readInheritedCpuPool(made.pool.environment);
    if (parent === null) throw new Error('expected inherited pool');

    // Extreme floorKiB past MAX_SAFE_INTEGER/1024 -> cleanly refused as invalid-request.
    const badFloor = childOf(
      parent.socket,
      JSON.stringify({ op: 'cpu-pool', version: 2, want: 1, floorKiB: Number.MAX_SAFE_INTEGER }),
    );
    expect(await badFloor.next()).toMatchObject({ ok: false, code: 'invalid-request' });

    // Extreme valid uint32 want & measuredJobs + huge uint64 memory -> handled safely without throwing!
    const maxU32 = 4_294_967_295;
    const extremeProp = childOf(
      parent.socket,
      JSON.stringify({
        op: 'cpu-pool',
        version: 2,
        want: maxU32,
        memory: { kind: 'proportional', peakBytes: Number.MAX_SAFE_INTEGER, measuredJobs: maxU32 },
      }),
    );
    expect(await extremeProp.next()).toEqual(QUEUED);
    expect(await extremeProp.next()).toMatchObject({ ok: true, lease: 'granted', tokens: 1 });
    extremeProp.socket.destroy();
    await extremeProp.closed;

    // A healthy subsequent request proves the pool actor survived completely intact.
    const healthy = await takeParentCpuTokens(parent, 2, flatMemory(1024 * 1024), { task: 'healthy-after-boundary' });
    expect(healthy.granted).toBe(true);
    if (healthy.granted) {
      expect(healthy.tokens).toBe(2);
      healthy.release();
      await healthy.closed;
    }
  });

  it('releases tokens, memory, and locks ONCE when a holding socket sends an oversized or multi-line control frame', async () => {
    const made = await createCpuPool(4, NEVER, { bytes: 8 * 1024 ** 3, source: 'test' });
    if (!made.ok) throw new Error(made.error);
    pools.push(made.pool);
    const parent = readInheritedCpuPool(made.pool.environment);
    if (parent === null) throw new Error('expected inherited pool');

    for (const [label, badFrame] of [
      ['oversized', `${'x'.repeat(5000)}\n`],
      ['multi-line', '{"op":"a"}\n{"op":"b"}\n'],
    ] as const) {
      const lock = `cargo:framing-${label}`;
      const holder = childOf(
        parent.socket,
        JSON.stringify({
          op: 'cpu-pool',
          version: 2,
          want: 4,
          memory: { kind: 'flat', bytes: 6 * 1024 ** 3 },
          lockIds: [lock],
        }),
      );
      expect(await holder.next()).toEqual(QUEUED);
      expect(await holder.next()).toMatchObject({ ok: true, lease: 'granted', tokens: 4, charged: 6 * 1024 ** 3 });

      const queuedWaiter = childOf(
        parent.socket,
        JSON.stringify({
          op: 'cpu-pool',
          version: 2,
          want: 4,
          memory: { kind: 'flat', bytes: 6 * 1024 ** 3 },
          lockIds: [lock],
        }),
      );
      expect(await queuedWaiter.next()).toEqual(QUEUED);

      // Sending a bad framing payload on the holding socket MUST destroy it and route through the
      // SINGLE close path, restoring all 4 tokens, 6 GiB memory, and the lock so queuedWaiter proceeds!
      holder.socket.write(badFrame);
      await holder.closed;
      expect(await queuedWaiter.next()).toMatchObject({
        ok: true,
        lease: 'granted',
        tokens: 4,
        charged: 6 * 1024 ** 3,
      });
      queuedWaiter.socket.destroy();
      await queuedWaiter.closed;
    }
  });

  it('refuses attach-owner after holder death and keeps locks tainted when retirement reports survivors', async () => {
    const made = await createCpuPool(4, NEVER, { bytes: 8 * 1024 ** 3, source: 'test' });
    if (!made.ok) throw new Error(made.error);
    pools.push(made.pool);
    const parent = readInheritedCpuPool(made.pool.environment);
    if (parent === null) throw new Error('expected inherited pool');

    // 1) Holder closes BEFORE guard attaches -> attach-owner MUST be refused so compiler never starts!
    const deadHolder = await takeParentCpuTokens(parent, 1, null, { lockIds: ['cargo:pre-attach-death'] });
    expect(deadHolder.granted).toBe(true);
    if (!deadHolder.granted || deadHolder.ownerToken === null) return;
    const staleToken = deadHolder.ownerToken;
    deadHolder.release();
    await deadHolder.closed;
    const lateGuard = childOf(
      parent.socket,
      JSON.stringify({ op: 'attach-owner', version: 2, ownerToken: staleToken }),
    );
    expect(await lateGuard.next()).toMatchObject({ ok: false, code: 'invalid-request' });

    // 2) Attached guard reports survivors (`ok: false`) on unexpected holder death -> lock stays TAINTED,
    //    conflicting lock waiter is NOT granted, while a disjoint lock request IS granted!
    const taintedLock = 'cargo:tainted-survivors';
    const holder = await takeParentCpuTokens(parent, 1, null, { lockIds: [taintedLock] });
    expect(holder.granted).toBe(true);
    if (!holder.granted || holder.ownerToken === null) return;
    const guard = childOf(
      parent.socket,
      JSON.stringify({ op: 'attach-owner', version: 2, ownerToken: holder.ownerToken }),
    );
    expect(await guard.next()).toEqual({ ok: true, owner: 'attached' });

    const conflicting = childOf(
      parent.socket,
      JSON.stringify({ op: 'cpu-pool', version: 2, want: 1, lockIds: [taintedLock] }),
    );
    expect(await conflicting.next()).toEqual(QUEUED);

    // Unexpected holder close triggers `{"op":"retire"}` to the guard.
    holder.release();
    await holder.closed;
    expect(await guard.next()).toEqual({ op: 'retire' });

    // Guard reports survivors (`ok: false`) -> pool taints `taintedLock`, IMMEDIATELY refuses the queued
    // conflicting waiter and any future conflicting request, while disjoint work still succeeds!
    guard.socket.write(`${JSON.stringify({ op: 'owner-retired', version: 2, ok: false, detail: 'members-left' })}\n`);
    expect(await guard.next()).toEqual({ ok: true, owner: 'tainted' });
    expect(await conflicting.next()).toMatchObject({
      ok: false,
      code: 'lock-tainted',
      error: expect.stringContaining('members-left'),
    });
    await conflicting.closed;

    const incomingConflicting = await takeParentCpuTokens(parent, 1, null, { lockIds: [taintedLock] });
    expect(incomingConflicting.granted).toBe(false);
    if (!incomingConflicting.granted) {
      expect(incomingConflicting.code).toBe('lock-tainted');
      expect(incomingConflicting.reason).toContain('members-left');
    }

    // A disjoint lock request STILL succeeds immediately.
    const disjoint = await takeParentCpuTokens(parent, 1, null, { lockIds: ['cargo:disjoint-healthy'] });
    expect(disjoint.granted).toBe(true);
    if (disjoint.granted) {
      disjoint.release();
      await disjoint.closed;
    }
  });

  it('resolves pool shutdown promptly when close() runs mid-retirement before the owner guard replies', async () => {
    const made = await createCpuPool(2, NEVER, { bytes: 8 * 1024 ** 3, source: 'test' });
    if (!made.ok) throw new Error(made.error);
    const parent = readInheritedCpuPool(made.pool.environment);
    if (parent === null) throw new Error('expected inherited pool');

    const holder = await takeParentCpuTokens(parent, 1, null, { lockIds: ['cargo:mid-retire-shutdown'] });
    expect(holder.granted).toBe(true);
    if (!holder.granted || holder.ownerToken === null) return;
    const guard = childOf(
      parent.socket,
      JSON.stringify({ op: 'attach-owner', version: 2, ownerToken: holder.ownerToken }),
    );
    expect(await guard.next()).toEqual({ ok: true, owner: 'attached' });

    // Trigger retirement and wait until the pool sends `{"op":"retire"}`.
    holder.release();
    await holder.closed;
    expect(await guard.next()).toEqual({ op: 'retire' });

    // Now invoke `pool.close()` BEFORE the guard sends `owner-retired`: shutdown MUST settle cleanly and never hang!
    const outcome = await made.pool.close();
    expect(outcome).toEqual({ ok: true });
    await guard.closed;
  });

  it('fails closed in collectOwnedMembers when membership probes fail and ignores PID-reused entries', async () => {
    const us = (birthUs: number): BirthIdentity => ({ birthUs, precision: 'us' });
    const knownBirths = new Map<number, BirthIdentity>([[200, us(1_000_000)]]);
    // Unreadable group probe MUST fail closed (`ok: false`, `probeFailed: true`), never returning empty!
    const failedGroup = collectOwnedMembers({
      selfPid: 100,
      rootPid: 200,
      childAlive: true,
      rootBirth: us(1_000_000),
      knownBirths,
      probes: {
        platform: 'darwin',
        groupPids: () => ({ kind: 'error', reason: 'EPERM reading process group' }),
        childPids: () => ({ kind: 'ok', pids: [] }),
        startedUs: () => ({ kind: 'ok', birthUs: 1_000_000, precision: 'us' }),
      },
    });
    expect(failedGroup.ok).toBe(false);
    expect(failedGroup.probeFailed).toBe(true);
    if (!failedGroup.ok) {
      expect(failedGroup.reason).toContain('EPERM');
    }

    // Reused PID (different birth timestamp) MUST NOT be returned OR have its unrelated children expanded,
    // and its stale identity MUST be evicted from `knownBirths`!
    const reused = collectOwnedMembers({
      selfPid: 100,
      rootPid: 200,
      childAlive: false,
      rootBirth: us(1_000_000),
      knownBirths,
      probes: {
        platform: 'darwin',
        groupPids: () => ({ kind: 'ok', pids: [200, 300] }),
        childPids: (pid) => ({ kind: 'ok', pids: pid === 200 ? [999] : [] }),
        startedUs: (pid) =>
          pid === 200
            ? { kind: 'ok', birthUs: 9_999_999, precision: 'us' }
            : pid === 999
              ? { kind: 'ok', birthUs: 9_999_999, precision: 'us' }
              : { kind: 'ok', birthUs: 2_000_000, precision: 'us' },
      },
    });
    expect(reused).toMatchObject({
      ok: true,
      members: [{ pid: 300, birthUs: 2_000_000, precision: 'us', inGroup: true }],
    });
    expect(knownBirths.has(200)).toBe(false);
    expect(knownBirths.has(999)).toBe(false);

    // Dead PID (`kind: 'gone'`) MUST be evicted from `knownBirths` so it never grows monotonically.
    const deadEvict = new Map<number, BirthIdentity>([
      [501, us(5_000_000)],
      [502, us(5_100_000)],
    ]);
    const evictRes = collectOwnedMembers({
      selfPid: 100,
      rootPid: 200,
      childAlive: false,
      rootBirth: us(1_000_000),
      knownBirths: deadEvict,
      probes: {
        platform: 'darwin',
        groupPids: () => ({ kind: 'ok', pids: [] }),
        childPids: () => ({ kind: 'ok', pids: [] }),
        startedUs: (pid) => (pid === 502 ? { kind: 'ok', birthUs: 5_100_000, precision: 'us' } : { kind: 'gone' }),
      },
    });
    expect(evictRes).toMatchObject({ ok: true, members: [{ pid: 502, birthUs: 5_100_000 }] });
    expect(deadEvict.has(501)).toBe(false);
    expect(deadEvict.has(502)).toBe(true);

    // Parent disappearing mid-enumeration (`startedUs` ok before `childPids`, `gone` after) while
    // returning an outside-group child ID MUST fail closed as a persistent `unresolved-observation-gap`
    // even if a subsequent group probe would look empty — NEVER returning clean success OR signalling
    // the unverified child!
    let parentReads = 0;
    let groupCalls = 0;
    const gapBirths = new Map<number, BirthIdentity>();
    const signalledGap: number[] = [];
    const gapRetire = await retireOwnedMembers({
      selfPid: 100,
      rootPid: 200,
      isChildAlive: () => groupCalls === 0,
      rootBirth: us(1_000_000),
      knownBirths: gapBirths,
      maxRounds: 3,
      pauseMs: 1,
      probes: {
        platform: 'darwin',
        groupPids: () => {
          groupCalls += 1;
          // Round 1 sees parent 200; round 2 would look empty because child 888 left the group!
          return { kind: 'ok', pids: groupCalls === 1 ? [200] : [] };
        },
        childPids: (pid) => ({ kind: 'ok', pids: pid === 200 ? [888] : [] }),
        startedUs: (pid) => {
          if (pid === 200) {
            parentReads += 1;
            return parentReads === 1 ? { kind: 'ok', birthUs: 1_000_000, precision: 'us' } : { kind: 'gone' };
          }
          return pid === 888 ? { kind: 'ok', birthUs: 8_000_000, precision: 'us' } : { kind: 'gone' };
        },
      },
      signalMember: (member) => {
        signalledGap.push(member.pid);
      },
    });
    expect(gapRetire.ok).toBe(false);
    if (!gapRetire.ok) {
      expect(gapRetire.reason).toContain('unresolved-observation-gap');
    }
    expect(gapBirths.has(888)).toBe(false);
    expect(signalledGap).not.toContain(888);

    // Probe failure AFTER a previously valid reading MUST feed into `observationGap` and fail closed
    // (never silently evicting as `gone`!).
    let secondReadCount = 0;
    const afterValidBirths = new Map<number, BirthIdentity>([[410, us(4_100_000)]]);
    const afterValidRetire = await retireOwnedMembers({
      selfPid: 100,
      rootPid: 200,
      isChildAlive: () => false,
      rootBirth: us(1_000_000),
      knownBirths: afterValidBirths,
      maxRounds: 3,
      pauseMs: 1,
      probes: {
        platform: 'linux',
        groupPids: () => ({ kind: 'ok', pids: [] }),
        childPids: () => ({ kind: 'ok', pids: [] }),
        startedUs: (pid) => {
          if (pid !== 410) return { kind: 'gone' };
          secondReadCount += 1;
          return secondReadCount === 1
            ? { kind: 'ok', birthUs: 4_100_000, precision: 'us' }
            : { kind: 'error', reason: 'EACCES reading /proc/410/stat' };
        },
      },
      signalMember: () => {},
    });
    expect(afterValidRetire.ok).toBe(false);
    if (!afterValidRetire.ok) {
      expect(afterValidRetire.reason).toContain('EACCES');
    }
    expect(afterValidBirths.has(410)).toBe(true);

    // Whole-second `precision: 's'` fallback (Darwin `ps lstart`) MUST fail closed when verifying a
    // remembered outside-group PID whose birth falls in the same 1-second bucket (cannot distinguish
    // two lives in the same second) and MUST NOT signal that PID!
    const coarseBirths = new Map<number, BirthIdentity>([[610, { birthUs: 1_700_000_000_000_000, precision: 's' }]]);
    const coarseSignalled: number[] = [];
    const coarseRetire = await retireOwnedMembers({
      selfPid: 100,
      rootPid: 200,
      isChildAlive: () => false,
      rootBirth: { birthUs: 1_700_000_000_000_000, precision: 's' },
      knownBirths: coarseBirths,
      maxRounds: 2,
      pauseMs: 1,
      probes: {
        platform: 'darwin',
        groupPids: () => ({ kind: 'ok', pids: [] }),
        childPids: () => ({ kind: 'ok', pids: [] }),
        startedUs: (pid) =>
          pid === 610 ? { kind: 'ok', birthUs: 1_700_000_000_000_000, precision: 's' } : { kind: 'gone' },
      },
      signalMember: (member) => {
        coarseSignalled.push(member.pid);
      },
    });
    expect(coarseRetire.ok).toBe(false);
    if (!coarseRetire.ok) {
      expect(coarseRetire.reason).toContain('ambiguous-birth-precision');
    }
    expect(coarseSignalled).toEqual([]);

    // Darwin bootstrap `parseDarwinPsTable`, `parsePgrepPids`, and scoped `createDarwinBootstrapProbes`:
    // (a) malformed `ps -p` or `pgrep` rows MUST fail closed (`malformed-proc-row`, feeding into `probeFailed: true`),
    // (b) per-pass memoization queries each held PGID/parent at most once per `collectOwnedMembers` pass,
    //     while still re-checking `startedUs(pid)` after reading non-empty children!
    const malformedPs = parseDarwinPsTable('101 1 101 Mon Dec 16 10:00:00 2026\nCORRUPT LINE\n');
    expect(malformedPs.ok).toBe(false);
    if (!malformedPs.ok) {
      expect(malformedPs.reason).toContain('malformed-proc-row');
    }
    const malformedPgrep = parsePgrepPids('201\nNOT_A_PID\n');
    expect(malformedPgrep.kind).toBe('error');
    if (malformedPgrep.kind === 'error') {
      expect(malformedPgrep.reason).toContain('malformed-proc-row');
    }
    const scopedFromRows = (rowsFn: () => ReturnType<typeof parseDarwinPsTable>): DarwinScopedProbes => ({
      groupPids: (pgid) => {
        const parsed = rowsFn();
        if (!parsed.ok) return { kind: 'error', reason: parsed.reason };
        return { kind: 'ok', pids: parsed.rows.filter((r) => r.pgid === pgid).map((r) => r.pid) };
      },
      childPids: (pid) => {
        const parsed = rowsFn();
        if (!parsed.ok) return { kind: 'error', reason: parsed.reason };
        if (!parsed.rows.some((r) => r.pid === pid)) return { kind: 'gone' };
        return { kind: 'ok', pids: parsed.rows.filter((r) => r.ppid === pid).map((r) => r.pid) };
      },
      startedUs: (pid) => {
        const parsed = rowsFn();
        if (!parsed.ok) return { kind: 'error', reason: parsed.reason };
        const row = parsed.rows.find((r) => r.pid === pid);
        return row === undefined ? { kind: 'gone' } : { kind: 'ok', birthUs: row.birthUs, precision: 's' };
      },
    });
    const staticRows = parseDarwinPsTable(
      [
        '200 100 200 Mon Dec 16 10:00:00 2026',
        '201 200 200 Mon Dec 16 10:00:01 2026',
        '202 201 200 Mon Dec 16 10:00:02 2026',
      ].join('\n'),
    );
    let darwinGroupCalls = 0;
    const darwinChildCalls = new Map<number, number>();
    const staticScoped = scopedFromRows(() => staticRows);
    const darwinSinglePass = createDarwinBootstrapProbes({
      groupPids: (pgid) => {
        darwinGroupCalls += 1;
        return staticScoped.groupPids(pgid);
      },
      childPids: (pid) => {
        darwinChildCalls.set(pid, (darwinChildCalls.get(pid) ?? 0) + 1);
        return staticScoped.childPids(pid);
      },
      startedUs: (pid) => staticScoped.startedUs(pid),
    });
    const darwinWalk = collectOwnedMembers({
      selfPid: 100,
      groupPid: 200,
      rootPid: 200,
      childAlive: true,
      rootBirth: null,
      knownBirths: new Map(),
      probes: darwinSinglePass,
    });
    expect(darwinWalk.ok).toBe(true);
    expect(darwinGroupCalls).toBe(1);
    expect([...darwinChildCalls.values()].every((count) => count === 1)).toBe(true);
    if (darwinWalk.ok) {
      expect(darwinWalk.members.map((m) => m.pid).sort((a, b) => a - b)).toEqual([200, 201, 202]);
    }
    const darwinMalformedProbes = createDarwinBootstrapProbes(
      scopedFromRows(() => parseDarwinPsTable('200 100 200 NOT_A_DATE_ROW\n')),
    );
    const darwinBadWalk = collectOwnedMembers({
      selfPid: 100,
      groupPid: 200,
      rootPid: 200,
      childAlive: false,
      rootBirth: null,
      knownBirths: new Map(),
      probes: darwinMalformedProbes,
    });
    expect(darwinBadWalk.ok).toBe(false);
    expect(darwinBadWalk.probeFailed).toBe(true);
    if (!darwinBadWalk.ok) {
      expect(darwinBadWalk.reason).toContain('malformed-proc-row');
    }

    // Long-lived cold Darwin `createHostOwnedMemberProbes` MUST NOT cache launch-time state across passes:
    // (a) A child spawned AFTER launch-time `startedUs(root)` MUST be discovered and signalled via the
    //     default `signalVerifiedMember` path (never reusing stale launch state!).
    // (b) A group change between census and pre-signal verification under coarse 1-second `ps lstart`
    //     precision MUST refuse to signal the group-changed PID!
    const missingAddonErr = (): never => {
      const cause = Object.assign(new Error('Cannot find module procinfo.node'), { code: 'MODULE_NOT_FOUND' });
      throw new Error('Could not load procinfo.darwin-arm64.node from .cache/native-dev.', { cause });
    };
    let mockRootAlive = true;
    let mockChildSpawned = false;
    let mockChildAlive = true;
    const coldDarwinProbes = createHostOwnedMemberProbes(
      'darwin',
      {
        groupPids: () => missingAddonErr(),
        childPids: () => missingAddonErr(),
        startedUs: () => missingAddonErr(),
      },
      scopedFromRows(() => {
        const lines: string[] = [];
        if (mockRootAlive) lines.push('200 100 200 Mon Dec 16 10:00:00 2026');
        if (mockChildSpawned && mockChildAlive) lines.push('201 200 200 Mon Dec 16 10:00:01 2026');
        return parseDarwinPsTable(lines.join('\n'));
      }),
    );
    // Launch-time standalone lookup sees ONLY root 200.
    const launchRoot = coldDarwinProbes.startedUs(200);
    expect(launchRoot.kind).toBe('ok');
    const launchRootBirth: BirthIdentity | null =
      launchRoot.kind === 'ok' ? { birthUs: launchRoot.birthUs, precision: launchRoot.precision } : null;
    // Child 201 spawns AFTER launch!
    mockChildSpawned = true;
    const defaultSignalled: number[] = [];
    const postLaunchRetire = await retireOwnedMembers({
      selfPid: 100,
      groupPid: 200,
      rootPid: 200,
      isChildAlive: () => mockRootAlive,
      rootBirth: launchRootBirth,
      knownBirths: new Map(launchRootBirth !== null ? [[200, launchRootBirth]] : []),
      probes: coldDarwinProbes,
      maxRounds: 4,
      pauseMs: 1,
      killProcess: (pid) => {
        defaultSignalled.push(pid);
        if (pid === 200) mockRootAlive = false;
        if (pid === 201) mockChildAlive = false;
      },
    });
    expect(postLaunchRetire).toEqual({ ok: true });
    expect(defaultSignalled).toContain(200);
    expect(defaultSignalled).toContain(201);

    // Group change between census and pre-signal verification under coarse 1-second `ps lstart`:
    // census saw pid 201 in group 200, then before signalling pid 201 moved to group 999 -> MUST refuse!
    let groupChangedPgid = 200;
    const groupChangeProbes = createDarwinBootstrapProbes(
      scopedFromRows(() => parseDarwinPsTable(`201 1 ${groupChangedPgid} Mon Dec 16 10:00:01 2026\n`)),
    );
    const beforeChange = collectOwnedMembers({
      selfPid: 100,
      groupPid: 200,
      rootPid: 200,
      childAlive: false,
      rootBirth: null,
      knownBirths: new Map(),
      probes: groupChangeProbes,
    });
    expect(beforeChange.ok).toBe(true);
    if (beforeChange.ok) {
      const target = beforeChange.members.find((m) => m.pid === 201);
      expect(target).toBeDefined();
      if (target !== undefined) {
        groupChangedPgid = 999;
        const staleGroupSignals: number[] = [];
        const sent = signalVerifiedMember(target, 'SIGKILL', groupChangeProbes, 200, (pid) => {
          staleGroupSignals.push(pid);
        });
        expect(sent).toBe(false);
        expect(staleGroupSignals).toEqual([]);
      }
    }

    // Cold `procinfo` bootstrap fallback: when `@smoothbricks/procinfo` throws a missing-addon error
    // (e.g. cold checkout building `procinfo:napi-*` itself), `createHostOwnedMemberProbes` falls back
    // to the OS-native probe (`ps` on macOS / `/proc` on Linux), discovers real descendants, and retires
    // them cleanly!
    if (process.platform === 'darwin' || process.platform === 'linux') {
      const missingAddon = (): never => {
        const cause = Object.assign(new Error('Cannot find module procinfo.node'), { code: 'MODULE_NOT_FOUND' });
        throw new Error('Could not load procinfo.darwin-arm64.node from .cache/native-dev.', { cause });
      };
      const bootProbes = createHostOwnedMemberProbes(process.platform, {
        groupPids: () => missingAddon(),
        childPids: () => missingAddon(),
        startedUs: () => missingAddon(),
      });
      const child = spawn('/bin/sh', ['-c', 'sleep 30 & echo "DESC:$!"; wait'], {
        detached: true,
        stdio: ['ignore', 'pipe', 'ignore'],
      });
      let childAlive = true;
      const childClosed = new Promise<void>((done) =>
        child.once('close', () => {
          childAlive = false;
          done();
        }),
      );
      let descPid = 0;
      let descConfirmedDead = false;
      try {
        descPid = await new Promise<number>((resolve, reject) => {
          let buf = '';
          child.stdout?.setEncoding('utf8');
          child.stdout?.on('data', (chunk: string) => {
            buf += chunk;
            const m = /DESC:(\d+)/.exec(buf);
            if (m !== null) resolve(Number(m[1]));
          });
          void childClosed.then(() => reject(new Error('child exited before printing DESC')));
        });
        const rootPid = child.pid;
        if (rootPid === undefined) throw new Error('missing child pid');
        const rootBirthRes = bootProbes.startedUs(rootPid);
        expect(rootBirthRes.kind).toBe('ok');
        const rootBirth: BirthIdentity | null =
          rootBirthRes.kind === 'ok' ? { birthUs: rootBirthRes.birthUs, precision: rootBirthRes.precision } : null;
        const bootBirths = new Map<number, BirthIdentity>();
        if (rootBirth !== null) bootBirths.set(rootPid, rootBirth);
        const found = collectOwnedMembers({
          selfPid: rootPid,
          groupPid: rootPid,
          rootPid,
          childAlive: true,
          rootBirth,
          knownBirths: bootBirths,
          probes: bootProbes,
        });
        expect(found.ok).toBe(true);
        if (found.ok) {
          expect(found.members.some((m) => m.pid === descPid)).toBe(true);
        }
        const retired = await retireOwnedMembers({
          selfPid: rootPid,
          groupPid: rootPid,
          rootPid,
          isChildAlive: () => childAlive,
          rootBirth,
          knownBirths: bootBirths,
          probes: bootProbes,
          maxRounds: 20,
          pauseMs: 25,
          signalRoot: () => {
            try {
              process.kill(-rootPid, 'SIGKILL');
            } catch {
              // Already exited.
            }
          },
        });
        expect(retired).toEqual({ ok: true });
        await childClosed;
        let descStillAlive = true;
        try {
          process.kill(descPid, 0);
        } catch {
          descStillAlive = false;
          descConfirmedDead = true;
        }
        expect(descStillAlive).toBe(false);
      } finally {
        if (child.pid !== undefined && childAlive) {
          try {
            process.kill(-child.pid, 'SIGKILL');
          } catch {
            // Already dead.
          }
        }
        if (descPid > 0 && !descConfirmedDead) {
          try {
            process.kill(descPid, 'SIGKILL');
          } catch {
            // Already dead.
          }
        }
      }
    }

    // Atomic `errno` contract for Darwin `libproc` (`createDarwinLibprocProbes`):
    // - `count === 0, errno === 0` is empty; `count === 0, errno === 1 (EPERM)` MUST fail closed
    //   and prevent `ClearOwner` in `retireOwnedMembers` for BOTH `groupPids` and `childPids`!
    // - Returned PID `<= 0` MUST fail closed (`malformed-proc-row`).
    // - `proc_pidinfo` `written === 0, errno === 3 (ESRCH)` is `gone`; `errno === 1 (EPERM)` is `error`.
    const writeBsdBirth = (buf: Uint8Array, sec: bigint, usec: bigint): { written: number; errno: number } => {
      const dv = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
      dv.setBigUint64(120, sec, true);
      dv.setBigUint64(128, usec, true);
      return { written: 136, errno: 0 };
    };
    const lpEmptyOk = createDarwinLibprocProbes({
      listGroup: () => ({ count: 0, errno: 0 }),
      listChildren: () => ({ count: 0, errno: 0 }),
      pidBsdInfo: (pid, buf) => (pid === 200 ? writeBsdBirth(buf, 1000n, 250n) : { written: 0, errno: 3 }),
    });
    expect(lpEmptyOk.groupPids(200)).toEqual({ kind: 'ok', pids: [] });
    expect(lpEmptyOk.childPids(200)).toEqual({ kind: 'ok', pids: [] });
    expect(lpEmptyOk.childPids(201)).toEqual({ kind: 'gone' });
    expect(lpEmptyOk.startedUs(200)).toEqual({ kind: 'ok', birthUs: 1_000_000_250, precision: 'us' });
    expect(lpEmptyOk.startedUs(201)).toEqual({ kind: 'gone' });

    const lpGroupEperm = createDarwinLibprocProbes({
      listGroup: () => ({ count: 0, errno: 1 }),
      listChildren: () => ({ count: 0, errno: 0 }),
      pidBsdInfo: () => ({ written: 0, errno: 3 }),
    });
    expect(lpGroupEperm.groupPids(200).kind).toBe('error');
    const retireOnGroupEperm = await retireOwnedMembers({
      selfPid: 100,
      groupPid: 200,
      rootPid: 200,
      isChildAlive: () => false,
      rootBirth: us(1_000_000_250),
      knownBirths: new Map(),
      maxRounds: 2,
      pauseMs: 1,
      probes: createDarwinBootstrapProbes(lpGroupEperm),
      signalMember: () => {},
    });
    expect(retireOnGroupEperm.ok).toBe(false);
    if (!retireOnGroupEperm.ok) {
      expect(retireOnGroupEperm.reason).toContain('errno=1');
    }

    const lpChildEperm = createDarwinLibprocProbes({
      listGroup: (_pgid, buf) => {
        buf[0] = 200;
        return { count: 1, errno: 0 };
      },
      listChildren: () => ({ count: 0, errno: 1 }),
      pidBsdInfo: (pid, buf) => (pid === 200 ? writeBsdBirth(buf, 1000n, 250n) : { written: 0, errno: 3 }),
    });
    expect(lpChildEperm.childPids(200).kind).toBe('error');
    const retireOnChildEperm = await retireOwnedMembers({
      selfPid: 100,
      groupPid: 200,
      rootPid: 200,
      isChildAlive: () => false,
      rootBirth: us(1_000_000_250),
      knownBirths: new Map([[200, us(1_000_000_250)]]),
      maxRounds: 2,
      pauseMs: 1,
      probes: createDarwinBootstrapProbes(lpChildEperm),
      signalMember: () => {},
    });
    expect(retireOnChildEperm.ok).toBe(false);
    if (!retireOnChildEperm.ok) {
      expect(retireOnChildEperm.reason).toContain('errno=1');
    }

    // Even when a surviving group member exits (`ESRCH`) OR recycles (different birth) right after
    // `childPids` returns `EPERM`, failed child enumeration MUST remain an observation gap
    // (refusing `ClearOwner`) AND send ZERO signals to any recycled PID!
    let goneAfterEpermCalls = 0;
    const signalledGoneAfterEperm: number[] = [];
    const lpChildEpermThenGone = createDarwinLibprocProbes({
      listGroup: (_pgid, buf) => {
        buf[0] = 205;
        return { count: 1, errno: 0 };
      },
      listChildren: () => ({ count: 0, errno: 1 }),
      pidBsdInfo: (pid, buf) => {
        if (pid !== 205) return { written: 0, errno: 3 };
        goneAfterEpermCalls += 1;
        return goneAfterEpermCalls === 1 ? writeBsdBirth(buf, 1000n, 250n) : { written: 0, errno: 3 };
      },
    });
    const retireEpermThenGone = await retireOwnedMembers({
      selfPid: 100,
      groupPid: 200,
      rootPid: 200,
      isChildAlive: () => false,
      rootBirth: us(1_000_000_000),
      knownBirths: new Map(),
      maxRounds: 2,
      pauseMs: 1,
      probes: createDarwinBootstrapProbes(lpChildEpermThenGone),
      signalMember: (member) => {
        signalledGoneAfterEperm.push(member.pid);
      },
    });
    expect(retireEpermThenGone.ok).toBe(false);
    if (!retireEpermThenGone.ok) {
      expect(retireEpermThenGone.reason).toContain('errno=1');
    }
    expect(signalledGoneAfterEperm).toEqual([]);

    let recycledAfterEpermCalls = 0;
    const signalledRecycledAfterEperm: number[] = [];
    const lpChildEpermThenRecycled = createDarwinLibprocProbes({
      listGroup: (_pgid, buf) => {
        buf[0] = 206;
        return { count: 1, errno: 0 };
      },
      listChildren: () => ({ count: 0, errno: 1 }),
      pidBsdInfo: (pid, buf) => {
        if (pid !== 206) return { written: 0, errno: 3 };
        recycledAfterEpermCalls += 1;
        return recycledAfterEpermCalls === 1 ? writeBsdBirth(buf, 1000n, 250n) : writeBsdBirth(buf, 2000n, 999n);
      },
    });
    const retireEpermThenRecycled = await retireOwnedMembers({
      selfPid: 100,
      groupPid: 200,
      rootPid: 200,
      isChildAlive: () => false,
      rootBirth: us(1_000_000_000),
      knownBirths: new Map(),
      maxRounds: 2,
      pauseMs: 1,
      probes: createDarwinBootstrapProbes(lpChildEpermThenRecycled),
      signalMember: (member) => {
        signalledRecycledAfterEperm.push(member.pid);
      },
    });
    expect(retireEpermThenRecycled.ok).toBe(false);
    if (!retireEpermThenRecycled.ok) {
      expect(retireEpermThenRecycled.reason).toContain('errno=1');
    }
    expect(signalledRecycledAfterEperm).toEqual([]);

    const lpBadPid = createDarwinLibprocProbes({
      listGroup: (_pgid, buf) => {
        buf[0] = 201;
        buf[1] = 0;
        return { count: 2, errno: 0 };
      },
      listChildren: (_pid, buf) => {
        buf[0] = -4;
        return { count: 1, errno: 0 };
      },
      pidBsdInfo: () => ({ written: 0, errno: 1 }),
    });
    const badGroupPidRes = lpBadPid.groupPids(200);
    expect(badGroupPidRes.kind).toBe('error');
    if (badGroupPidRes.kind === 'error') {
      expect(badGroupPidRes.reason).toContain('malformed-proc-row');
    }
    const badChildPidRes = lpBadPid.childPids(200);
    expect(badChildPidRes.kind).toBe('error');
    if (badChildPidRes.kind === 'error') {
      expect(badChildPidRes.reason).toContain('malformed-proc-row');
    }
    const epermPidInfoRes = lpBadPid.startedUs(1);
    expect(epermPidInfoRes.kind).toBe('error');
    if (epermPidInfoRes.kind === 'error') {
      expect(epermPidInfoRes.reason).toContain('errno=1');
    }

    // Darwin `readDarwinGroupPids` rejects mismatched `row.pgid !== pgid` rows AND forces
    // `COMMAND_MODE=unix2003` so an inherited `COMMAND_MODE=legacy` still finds surviving members
    // of a leaderless process group!
    const mismatchedPgidRes = readDarwinGroupPids(200, () => '201 1 999 Mon Dec 16 10:00:01 2026\n');
    expect(mismatchedPgidRes.kind).toBe('error');
    if (mismatchedPgidRes.kind === 'error') {
      expect(mismatchedPgidRes.reason).toContain('mismatched pgid');
    }
    if (process.platform === 'darwin') {
      const runLeaderlessGroupFixture = async (
        memberScript: string,
        onReady: (leaderPid: number, memberPid: number) => void,
        onGateDir?: (dir: string) => void,
      ): Promise<void> => {
        const gateDir = await ownedSocketDirectory('leaderless-grp-', 'g.sock');
        onGateDir?.(gateDir);
        const gateSock = join(gateDir, 'g.sock');
        const activeSockets: Socket[] = [];
        let openSockets = 0;
        let readySettled = false;
        const memberReady = Promise.withResolvers<number>();
        const allSocketsClosed = Promise.withResolvers<void>();
        const rejectReady = (error: Error): void => {
          if (readySettled) return;
          readySettled = true;
          memberReady.reject(error);
        };
        const gateServer = createServer((conn) => {
          activeSockets.push(conn);
          openSockets += 1;
          let buf = '';
          conn.setEncoding('utf8');
          conn.on('data', (chunk: string) => {
            if (readySettled) return;
            buf += chunk;
            const nl = buf.indexOf('\n');
            if (nl === -1) return;
            const line = buf.slice(0, nl);
            const match = /^READY:(\d+)$/.exec(line);
            if (match !== null) {
              readySettled = true;
              conn.write('ACK\n');
              memberReady.resolve(Number(match[1]));
            } else {
              rejectReady(new Error(`unexpected readiness line: ${JSON.stringify(line)}`));
            }
          });
          conn.once('close', () => {
            rejectReady(new Error('member closed socket before sending complete READY record'));
            openSockets -= 1;
            if (openSockets === 0) allSocketsClosed.resolve();
          });
        });
        await new Promise<void>((resolve, reject) => {
          gateServer.once('error', reject);
          gateServer.listen(gateSock, () => resolve());
        });
        const leaderScript = [
          "import { spawn } from 'node:child_process';",
          "const child = spawn(process.execPath, ['--config=/dev/null', '-e', process.argv[1], process.argv[2]], { stdio: ['ignore', 'pipe', 'ignore'] });",
          'let out = "";',
          "child.stdout.setEncoding('utf8');",
          "child.stdout.on('data', (chunk) => { out += chunk; if (out.includes('ACKED\\n')) process.exit(0); });",
          "child.once('error', () => process.exit(2));",
          "child.once('exit', (code) => process.exit(code && code !== 0 ? code : 1));",
        ].join(' ');
        const leader = spawn(process.execPath, ['--config=/dev/null', '-e', leaderScript, memberScript, gateSock], {
          detached: true,
          stdio: 'ignore',
        });
        const leaderClosed = new Promise<number | null>((done) => {
          leader.once('error', () => {
            rejectReady(new Error('failed to spawn detached leader'));
            done(1);
          });
          leader.once('close', (code, signal) => {
            rejectReady(new Error(`leader exited (${String(code)}/${String(signal)}) before member sent READY`));
            done(code);
          });
        });
        try {
          const [survivingMemberPid, leaderExit] = await Promise.all([memberReady.promise, leaderClosed]);
          if (leaderExit !== 0) {
            throw new Error(`detached leader exited non-zero (${String(leaderExit)})`);
          }
          const leaderPid = leader.pid;
          if (leaderPid === undefined) throw new Error('missing leader pid');
          onReady(leaderPid, survivingMemberPid);
        } finally {
          if (activeSockets.length > 0) {
            for (const sock of activeSockets) sock.end();
            if (openSockets > 0) await allSocketsClosed.promise;
          }
          await leaderClosed;
          await new Promise<void>((done) => gateServer.close(() => done()));
          rmSync(gateDir, { recursive: true, force: true });
        }
      };

      const validMemberScript = [
        "import { connect } from 'node:net';",
        'const sock = connect(process.argv[1]);',
        'let reply = "";',
        "sock.setEncoding('utf8');",
        "sock.once('connect', () => sock.write('READY:' + String(process.pid) + '\\n'));",
        "sock.on('data', (chunk) => { reply += chunk; if (reply.includes('ACK\\n')) process.stdout.write('ACKED\\n'); });",
        "sock.once('end', () => process.exit(0));",
        "sock.once('close', () => process.exit(0));",
        "sock.once('error', () => process.exit(1));",
      ].join(' ');

      const priorCommandMode = process.env.COMMAND_MODE;
      try {
        await runLeaderlessGroupFixture(validMemberScript, (leaderPid, survivingMemberPid) => {
          process.env.COMMAND_MODE = 'legacy';
          const leaderlessGroup = readDarwinGroupPids(leaderPid);
          expect(leaderlessGroup.kind).toBe('ok');
          if (leaderlessGroup.kind === 'ok') {
            expect(leaderlessGroup.pids).toContain(survivingMemberPid);
          }
        });
      } finally {
        if (priorCommandMode === undefined) delete process.env.COMMAND_MODE;
        else process.env.COMMAND_MODE = priorCommandMode;
      }

      // Fast failure-before-READY case: premature member socket close / non-zero exit settles
      // with an error promptly and runs cleanup without hanging!
      const failingMemberScript = [
        "import { connect } from 'node:net';",
        'const sock = connect(process.argv[1]);',
        "sock.once('connect', () => { sock.end(); process.exit(7); });",
        "sock.once('error', () => process.exit(7));",
      ].join(' ');
      let prematureFailure: unknown = null;
      let failedGateDir = '';
      try {
        await runLeaderlessGroupFixture(
          failingMemberScript,
          () => {},
          (dir) => {
            failedGateDir = dir;
          },
        );
      } catch (error) {
        prematureFailure = error;
      }
      expect(prematureFailure).toBeInstanceOf(Error);
      expect(failedGateDir.length).toBeGreaterThan(0);
      expect(existsSync(failedGateDir)).toBe(false);
    }

    // Known live descendant outside an otherwise empty process group (`groupPids` returns `[]`) MUST
    // be signalled & retired by `retireOwnedMembers`, and MUST fail closed if it survives!
    let outsideAlive = true;
    const signalledOutside: number[] = [];
    const outsideBirths = new Map<number, BirthIdentity>([[600, us(6_000_000)]]);
    const retiredOutside = await retireOwnedMembers({
      selfPid: 100,
      rootPid: 200,
      isChildAlive: () => false,
      rootBirth: us(1_000_000),
      knownBirths: outsideBirths,
      maxRounds: 3,
      pauseMs: 1,
      probes: {
        platform: 'linux',
        groupPids: () => ({ kind: 'ok', pids: [] }),
        childPids: () => ({ kind: 'ok', pids: [] }),
        startedUs: (pid) =>
          pid === 600 && outsideAlive ? { kind: 'ok', birthUs: 6_000_000, precision: 'us' } : { kind: 'gone' },
      },
      signalMember: (member) => {
        signalledOutside.push(member.pid);
        if (member.pid === 600) outsideAlive = false;
      },
    });
    expect(retiredOutside).toEqual({ ok: true });
    expect(signalledOutside).toEqual([600]);
    expect(outsideBirths.has(600)).toBe(false);

    // If the outside-group descendant refuses to die, `retireOwnedMembers` fails closed with `members-left`.
    const stubbornBirths = new Map<number, BirthIdentity>([[700, us(7_000_000)]]);
    const stubbornRes = await retireOwnedMembers({
      selfPid: 100,
      rootPid: 200,
      isChildAlive: () => false,
      rootBirth: us(1_000_000),
      knownBirths: stubbornBirths,
      maxRounds: 2,
      pauseMs: 1,
      probes: {
        platform: 'linux',
        groupPids: () => ({ kind: 'ok', pids: [] }),
        childPids: () => ({ kind: 'ok', pids: [] }),
        startedUs: (pid) => (pid === 700 ? { kind: 'ok', birthUs: 7_000_000, precision: 'us' } : { kind: 'gone' }),
      },
      signalMember: () => {},
    });
    expect(stubbornRes.ok).toBe(false);
    if (!stubbornRes.ok) {
      expect(stubbornRes.reason).toContain('members-left');
      expect(stubbornRes.reason).toContain('700');
    }

    // Unavailable group enumeration on Linux MUST fail closed (`ok: false`), never assuming empty!
    const linuxNoGroup = collectOwnedMembers({
      selfPid: 100,
      rootPid: 200,
      childAlive: false,
      rootBirth: us(1_000_000),
      knownBirths: new Map(),
      probes: {
        platform: 'linux',
        groupPids: null,
        childPids: () => ({ kind: 'ok', pids: [] }),
        startedUs: () => ({ kind: 'gone' }),
      },
    });
    expect(linuxNoGroup.ok).toBe(false);
    if (!linuxNoGroup.ok) {
      expect(linuxNoGroup.reason).toContain('membership-unreadable');
    }

    // Root exited (`childAlive: false`) with a live reparented member in the group (`pgrp` match)
    // AND a surviving member tracked in `knownBirths` MUST both be reported!
    const trackedBirths = new Map<number, BirthIdentity>([
      [200, us(1_000_000)],
      [450, us(4_500_000)],
    ]);
    const postRootExit = collectOwnedMembers({
      selfPid: 100,
      rootPid: 200,
      childAlive: false,
      rootBirth: us(1_000_000),
      knownBirths: trackedBirths,
      probes: {
        platform: 'linux',
        groupPids: () => ({ kind: 'ok', pids: [350] }),
        childPids: () => ({ kind: 'ok', pids: [] }),
        startedUs: (pid) =>
          pid === 350
            ? { kind: 'ok', birthUs: 3_500_000, precision: 'us' }
            : pid === 450
              ? { kind: 'ok', birthUs: 4_500_000, precision: 'us' }
              : { kind: 'gone' },
      },
    });
    expect(postRootExit.ok).toBe(true);
    if (postRootExit.ok) {
      expect(postRootExit.members.map((m) => m.pid).sort((a, b) => a - b)).toEqual([350, 450]);
    }

    // Synthetic Linux `/proc/<pid>/stat` parsing handles spaces/parens in comm, matches exact `pgrp`,
    // and FAILS CLOSED (`malformed-proc-row`, `probeFailed: true`) on malformed `/proc/<pid>/stat` lines!
    const fakeProc = await ownedSocketDirectory('fake-proc-', 'stat');
    mkdirSync(join(fakeProc, '101'), { recursive: true });
    mkdirSync(join(fakeProc, '202'), { recursive: true });
    mkdirSync(join(fakeProc, '303'), { recursive: true });
    const tailFields = '0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 12345';
    await writeFile(join(fakeProc, '101', 'stat'), `101 (my (weird) proc) S 1 777 777 ${tailFields}\n`);
    await writeFile(join(fakeProc, '202', 'stat'), `202 (other) S 1 888 888 ${tailFields}\n`);
    await writeFile(join(fakeProc, '303', 'stat'), `303 (child) R 101 777 777 ${tailFields}\n`);
    try {
      const goodProc = readLinuxProcGroupPids(777, fakeProc);
      expect(goodProc.kind).toBe('ok');
      if (goodProc.kind === 'ok') {
        expect([...goodProc.pids].sort((a, b) => a - b)).toEqual([101, 303]);
      }
      // Inject a malformed `/proc/404/stat` row (missing `)` / fields) -> MUST fail closed, never skip as gone!
      mkdirSync(join(fakeProc, '404'), { recursive: true });
      await writeFile(join(fakeProc, '404', 'stat'), '404 CORRUPT_NO_PAREN\n');
      const badProc = readLinuxProcGroupPids(777, fakeProc);
      expect(badProc.kind).toBe('error');
      if (badProc.kind === 'error') {
        expect(badProc.reason).toContain('malformed-proc-row');
      }
      const badLinuxWalk = collectOwnedMembers({
        selfPid: 100,
        groupPid: 777,
        rootPid: 101,
        childAlive: false,
        rootBirth: null,
        knownBirths: new Map(),
        probes: createLinuxBootstrapProbes(fakeProc),
      });
      expect(badLinuxWalk.ok).toBe(false);
      expect(badLinuxWalk.probeFailed).toBe(true);
      if (!badLinuxWalk.ok) {
        expect(badLinuxWalk.reason).toContain('malformed-proc-row');
      }
    } finally {
      rmSync(fakeProc, { recursive: true, force: true });
    }
  });

  it('taints locks and refuses clear-owner + queued conflicting grants when an attached owner guard disconnects unacknowledged', async () => {
    const made = await createCpuPool(4, NEVER, { bytes: 8 * 1024 ** 3, source: 'test' });
    if (!made.ok) throw new Error(made.error);
    pools.push(made.pool);
    const parent = readInheritedCpuPool(made.pool.environment);
    if (parent === null) throw new Error('expected inherited pool');

    const lockId = 'cargo:guard-disconnect-taint';
    const holder = await takeParentCpuTokens(parent, 1, null, { lockIds: [lockId] });
    expect(holder.granted).toBe(true);
    if (!holder.granted || holder.ownerToken === null) return;

    // Attach owner guard (simulating `peak-waiter` owning a command with an outside-group child).
    const guard = childOf(
      parent.socket,
      JSON.stringify({ op: 'attach-owner', version: 2, ownerToken: holder.ownerToken }),
    );
    expect(await guard.next()).toEqual({ ok: true, owner: 'attached' });

    // Queue a conflicting grant on the same Cargo lock.
    const waiter = childOf(
      parent.socket,
      JSON.stringify({
        op: 'cpu-pool',
        version: 2,
        want: 1,
        memory: { kind: 'flat', bytes: 0 },
        lockIds: [lockId],
      }),
    );
    expect(await waiter.next()).toMatchObject({ ok: true, lease: 'queued' });

    // Simulate forced waiter/guard disconnect BEFORE sending affirmative `owner-retired: { ok: true }`:
    // the pool MUST taint immediately, refuse the queued conflicting waiter with `lock-tainted`,
    // and refuse `clear-owner` from the still-alive holder (`missing_guard_ack_always_taints`)!
    guard.socket.destroy();
    await guard.closed;

    const waiterReply = await waiter.next();
    expect(waiterReply).toMatchObject({ ok: false, code: 'lock-tainted' });
    expect(await holder.clearOwner?.()).toBe(false);

    // Even after the holder releases its socket, a fresh conflicting request MUST still be refused!
    holder.release();
    await holder.closed;
    const afterRelease = childOf(
      parent.socket,
      JSON.stringify({
        op: 'cpu-pool',
        version: 2,
        want: 1,
        memory: { kind: 'flat', bytes: 0 },
        lockIds: [lockId],
      }),
    );
    expect(await afterRelease.next()).toMatchObject({ ok: false, code: 'lock-tainted' });
    await afterRelease.closed;
  });

  it('refuses clear-owner once a guard taints the grant and coerces zero exitCode on failed complete-flight', async () => {
    const made = await createCpuPool(4, NEVER, { bytes: 8 * 1024 ** 3, source: 'test' });
    if (!made.ok) throw new Error(made.error);
    pools.push(made.pool);
    const parent = readInheritedCpuPool(made.pool.environment);
    if (parent === null) throw new Error('expected inherited pool');

    // Guard reports `owner-retired: ok: false` while holder is STILL alive -> subsequent `clear-owner` MUST be refused!
    const holder = await takeParentCpuTokens(parent, 1, null, { lockIds: ['cargo:refuse-clear-after-taint'] });
    expect(holder.granted).toBe(true);
    if (!holder.granted || holder.ownerToken === null) return;
    const guard = childOf(
      parent.socket,
      JSON.stringify({ op: 'attach-owner', version: 2, ownerToken: holder.ownerToken }),
    );
    expect(await guard.next()).toEqual({ ok: true, owner: 'attached' });
    guard.socket.write(
      `${JSON.stringify({ op: 'owner-retired', version: 2, ok: false, detail: 'membership-unreadable' })}\n`,
    );
    expect(await guard.next()).toEqual({ ok: true, owner: 'tainted' });
    const cleared = await holder.clearOwner?.();
    expect(cleared).toBe(false);
    holder.release();
    await holder.closed;

    // Failed `complete-flight` with `exitCode: 0` on the wire MUST coerce to non-zero `exitCode: 1`!
    const leader = childOf(
      parent.socket,
      JSON.stringify({ op: 'join-flight', version: 2, flightKey: 'flight:zero-exit-fail' }),
    );
    expect(await leader.next()).toMatchObject({ ok: true, flight: 'leader' });
    const follower = childOf(
      parent.socket,
      JSON.stringify({ op: 'join-flight', version: 2, flightKey: 'flight:zero-exit-fail' }),
    );
    expect(await follower.next()).toMatchObject({ ok: true, flight: 'follower' });
    leader.socket.write(
      `${JSON.stringify({
        op: 'complete-flight',
        version: 2,
        flightKey: 'flight:zero-exit-fail',
        status: 'failed',
        exitCode: 0,
        error: 'validation failed',
      })}\n`,
    );
    expect(await leader.next()).toEqual({ ok: true, flight: 'recorded' });
    expect(await follower.next()).toEqual({
      ok: true,
      flight: 'result',
      status: 'failed',
      exitCode: 1,
      error: 'validation failed',
    });
  });

  it('owns flight storage inside the pool directory, rejects overlong keys or client-supplied paths, keeps unrelated siblings untouched, and waits for reader release on close()', async () => {
    const made = await createCpuPool(2, NEVER, { bytes: 8 * 1024 ** 3, source: 'test' });
    if (!made.ok) throw new Error(made.error);
    const parent = readInheritedCpuPool(made.pool.environment);
    if (parent === null) throw new Error('expected inherited pool');
    const poolDir = dirname(parent.socket);
    // Create an unrelated sibling directory beside the pool directory to verify shutdown NEVER touches it.
    const unrelatedSibling = join(dirname(poolDir), `unrelated-sibling-${process.pid}-${Date.now()}`);
    mkdirSync(unrelatedSibling, { recursive: true });
    await writeFile(join(unrelatedSibling, 'keep.txt'), 'must-stay\n');
    const acquiredReaders: (() => Promise<void>)[] = [];
    const unfinishedLeaders: (() => void)[] = [];
    try {
      // 1) Overlong flightKey (> 256 chars) is refused explicitly, never truncated.
      const overlong = await joinCpuPoolFlight(parent, 'k'.repeat(257), 'overlong');
      expect(overlong.kind).toBe('refused');

      // 2) Client-supplied extra `artifactDir` field is rejected by strict wire schema.
      const rawBad = childOf(
        parent.socket,
        JSON.stringify({
          op: 'join-flight',
          version: 2,
          flightKey: 'flight:reject-client-dir',
          artifactDir: unrelatedSibling,
        }),
      );
      expect(await rawBad.next()).toMatchObject({ ok: false, code: 'invalid-request' });

      // 3) Pool allocates its own flightDir under poolDir/flights and keeps it intact across `close()`
      //    until BOTH leader and paused follower explicitly release their reader leases!
      const leader = await joinCpuPoolFlight(parent, 'flight:reader-handoff', 'leader');
      expect(leader.kind).toBe('leader');
      if (leader.kind !== 'leader') return;
      let leaderDone = false;
      unfinishedLeaders.push(() => {
        if (!leaderDone) leader.abort();
      });
      acquiredReaders.push(() => leader.releaseArtifacts());
      expect(leader.flightDir.startsWith(join(poolDir, 'flights'))).toBe(true);
      await writeFile(join(leader.flightDir, 'artifact.bin'), 'payload-v1');

      const followerSub = Promise.withResolvers<void>();
      const followerPromise = joinCpuPoolFlight(parent, 'flight:reader-handoff', 'follower', undefined, undefined, () =>
        followerSub.resolve(),
      );
      await Promise.race([
        followerSub.promise,
        followerPromise.then((res) => {
          throw new Error(`follower settled before subscribing: ${JSON.stringify(res)}`);
        }),
      ]);
      expect(await leader.complete({ status: 'succeeded' })).toEqual({ ok: true });
      leaderDone = true;
      const follower = await followerPromise;
      expect(follower.kind).toBe('result');
      if (follower.kind !== 'result' || follower.flightDir === undefined || follower.releaseArtifacts === undefined) {
        return;
      }
      acquiredReaders.push(() => follower.releaseArtifacts());
      expect(follower.flightDir).toBe(leader.flightDir);

      // Leader releases early; follower holds its reader lease across `pool.close()`.
      await leader.releaseArtifacts();
      let closeSettled = false;
      const closePromise = made.pool.close().then((res) => {
        closeSettled = true;
        return res;
      });
      // Synchronize deterministically on `closing === true`: a new join request observes pool absence
      // immediately while `close()` is still waiting on the paused follower's reader lease!
      const afterClose = await joinCpuPoolFlight(parent, 'flight:after-close-probe', 'probe');
      expect(afterClose.kind === 'refused' || afterClose.kind === 'absent').toBe(true);
      expect(closeSettled).toBe(false);
      // Follower can still read its intact artifact while `close()` waits!
      expect(existsSync(join(follower.flightDir, 'artifact.bin'))).toBe(true);

      // Once follower finishes materializing and releases its lease, `close()` completes cleanly and
      // removes ONLY the pool's own directory, leaving `unrelatedSibling` completely intact!
      await follower.releaseArtifacts();
      expect(await closePromise).toEqual({ ok: true });
      expect(existsSync(leader.flightDir)).toBe(false);
      expect(existsSync(poolDir)).toBe(false);
      expect(existsSync(join(unrelatedSibling, 'keep.txt'))).toBe(true);

      // 4) Cleanup hygiene proof: injecting an error while a paused reader lease is held releases
      //    readers in `finally` BEFORE `pool.close()` so the original error surfaces without hanging!
      const madeErr = await createCpuPool(2, NEVER, { bytes: 8 * 1024 ** 3, source: 'test' });
      if (!madeErr.ok) throw new Error(madeErr.error);
      const errParent = readInheritedCpuPool(madeErr.pool.environment);
      if (errParent === null) throw new Error('expected inherited pool');
      const errReaders: (() => Promise<void>)[] = [];
      let caught: Error | null = null;
      try {
        try {
          const errLeader = await joinCpuPoolFlight(errParent, 'flight:err-cleanup', 'leader');
          if (errLeader.kind !== 'leader') throw new Error('expected leader');
          errReaders.push(() => errLeader.releaseArtifacts());
          await errLeader.complete({ status: 'succeeded' });
          throw new Error('injected-assertion-failure-while-holding-reader');
        } finally {
          await Promise.allSettled(errReaders.map((r) => r()));
          expect(await madeErr.pool.close()).toEqual({ ok: true });
        }
      } catch (error) {
        caught = error instanceof Error ? error : new Error(String(error));
      }
      expect(caught?.message).toBe('injected-assertion-failure-while-holding-reader');
    } finally {
      for (const abortLeader of unfinishedLeaders) abortLeader();
      await Promise.allSettled(acquiredReaders.map((r) => r()));
      await made.pool.close();
      rmSync(unrelatedSibling, { recursive: true, force: true });
    }
  });

  it('accounts for live baseline anon+shmem, uncharged live growth, and whole-host meminfo reserve without deadlocking oversized tasks', async () => {
    let liveAnon = 300;
    const made = await createCpuPool(4, NEVER, { bytes: 1000, source: '/proc/meminfo MemTotal' }, () => ({
      ok: true,
      usage: { anon: liveAnon, shmem: 0, source: '/proc/meminfo' },
    }));
    if (!made.ok) throw new Error(made.error);
    pools.push(made.pool);
    const parent = readInheritedCpuPool(made.pool.environment);
    if (parent === null) throw new Error('expected inherited pool');

    // Capacity 1000 - 10% hostReserve (100) - baseline (300) = 600 available.
    const first = await takeParentCpuTokens(parent, 1, flatMemory(400), { task: 'shard:1' });
    expect(first.granted).toBe(true);
    if (!first.granted) return;

    // A second 300-byte shard (400 + 300 = 700 > 600) must queue until first releases.
    const second = childOf(
      parent.socket,
      JSON.stringify({ op: 'cpu-pool', version: 2, want: 1, memory: { kind: 'flat', bytes: 300 }, task: 'shard:2' }),
    );
    expect(await second.next()).toEqual(QUEUED);

    first.release();
    await first.closed;
    expect(await second.next()).toMatchObject({ ok: true, lease: 'granted', tokens: 1, charged: 300 });

    // Uncharged live growth (e.g., 0-byte tasks pushing liveAnon to 800 while held=300 -> unchargedLive=500 -> cap=400)
    // queues a 200-byte peer (300 + 200 = 500 > 400) until second releases.
    liveAnon = 800;
    const third = childOf(
      parent.socket,
      JSON.stringify({ op: 'cpu-pool', version: 2, want: 1, memory: { kind: 'flat', bytes: 200 }, task: 'shard:3' }),
    );
    expect(await third.next()).toEqual(QUEUED);

    second.socket.destroy();
    await second.closed;
    expect(await third.next()).toMatchObject({ ok: true, lease: 'granted', tokens: 1, charged: 200 });
    third.socket.destroy();
    await third.closed;

    // Even when a single task exceeds remaining effective capacity (700 > 1000 - 100 - 800 = 100),
    // it is admitted exclusively when holders === 0 rather than deadlocking.
    const big = await takeParentCpuTokens(parent, 1, flatMemory(700), { task: 'shard:big' });
    expect(big.granted).toBe(true);
    if (big.granted) {
      big.release();
      await big.closed;
    }
  });
});
