import { execFile } from 'node:child_process';
import { closeSync, constants, openSync, readSync, writeSync } from 'node:fs';
import { chmod, rm } from 'node:fs/promises';
import { createServer, type Server, Socket } from 'node:net';
import { join } from 'node:path';
import { promisify } from 'node:util';
import typia from 'typia';
import { ownedSocketDirectory } from '../../testing.js';
import type { CaseCore } from './case-gate.js';
import { holdLease, type Unleased } from './gateway-lease.js';
import { type LiveUsageReading, readLiveUsage, type RunMemory } from './host-memory.js';
import { type CpuLeaseProgress, type CpuLeaseQueued, CpuLeaseWait, HEARTBEAT_MS } from './lease-wait.js';
import { admit, IdleBesideStarved, place } from './pool-admission.js';
import { type InheritedCpuPool, poolEnvironment } from './pool-environment.js';

/**
 * A CPU pool: the tokens a process lends the runners it starts, held live rather than inherited as a
 * bare count (specs/cowshed/05_gateway.md, "Host scheduling", "Parallelism inside a job"). An Nx run
 * serves one on a thread of its own (`run-cpu-pool.ts`), and every granted bounded-exec serves a
 * sub-pool of its grant to its own descendants, so the runners of one build tree together stay
 * within the tree's count.
 *
 * The pool is a private Unix socket in a directory the process owns: the directory 0700, the socket
 * 0600. A child asks it for a count with one request line, in `holdLease`'s framing. The pool
 * answers `queued` at once and `granted` when the child reaches the head of its FIFO queue. A grant
 * lasts while its connection does, so a child that dies returns its tokens with its socket. A pool
 * grants only from its own count, and a pool whose upstream grant has gone grants nothing.
 *
 * A run's own pool also charges memory (`pool-admission.ts`; specs/cowshed/05_gateway.md, "Without mbx, every Nx run
 * budgets itself"). A request names its task's last recorded peak as `memory`, in bytes, and is granted only while
 * the charges of the leaves holding grants and its own fit the run's memory; a request that names none is charged
 * nothing, as mbx's omitted `--memory` is. A sub-pool charges no memory: its holder's charge covers its tree.
 *
 * The same count is a GNU make jobserver fifo beside the socket, mode 0600, which Cargo, its build
 * scripts and every nested `cargo` read through `CARGO_MAKEFLAGS`/`MAKEFLAGS` (specs/cowshed/05_gateway.md,
 * "Cargo reads its holder's jobserver"). A pool of `g` holds `g − 1` token bytes there; the holder's own
 * command holds the implicit first token. A socket grant takes fifo bytes first and that implicit slot last,
 * which the holder is not using while it waits on the child it lends it to; release writes the bytes back and
 * frees the slot. A Cargo reading the fifo and a nested runner holding a socket grant so share one count.
 */

/** A running pool: the environment a child inherits to reach it, and how to close it. */
export interface CpuPool {
  /** The endpoint, the count the pool actually holds, and its make jobserver fifo. */
  readonly environment: Record<string, string>;
  /**
   * Refuses new grants, ends every child connection, drains and closes the jobserver fifo, and removes the pool's
   * directory with the fifo in it. The outcome is cached: every call, and an upstream-loss close, returns the first
   * close's outcome. A failed cleanup is an `ok: false` value, never a rejection.
   */
  close(): Promise<CloseOutcome>;
}

/** What a pool says when it closes: the token-time idle beside starved holds, and the grants that made them. */
export interface PoolSummary {
  /** Token-milliseconds no socket grant held while a hold was starved (pool-admission.ts, `IdleBesideStarved`). */
  readonly idleBesideStarvedMs: number;
  /** Leaves granted fewer tokens than they asked, whether gated or not. */
  readonly starved: number;
  /** Lent tokens granted, one per test case. */
  readonly lent: number;
}

/** When a pool lends: its clock, and how long after a leaf's grant returns it grants no lent request. */
export interface Lending {
  readonly settleMs: number;
  readonly now: () => number;
}

/**
 * The settle time (specs/cowshed/05_gateway.md, "Without mbx, every Nx run budgets itself"): Nx starts a run's next
 * task when one ends, and that task's leaf takes what its predecessor freed before any case is lent it.
 */
const LEND_SETTLE_MS = 3_000;
const LENDING: Lending = { settleMs: LEND_SETTLE_MS, now: () => performance.now() };

/** The line a run's pool says of `summary` when it closes; null for a pool that starved no leaf and lent nothing. */
export function describeIdle(summary: PoolSummary): string | null {
  return summary.starved === 0 && summary.lent === 0
    ? null
    : `cowshed: cpu-pool idle beside_starved_core_s=${(summary.idleBesideStarvedMs / 1000).toFixed(3)} starved=${summary.starved} lent=${summary.lent}\n`;
}

export type CloseOutcome = { ok: true } | { ok: false; error: string };

/**
 * The one line a child sends: a count of whole tokens, at least one, and the bytes it is charged, its task's last
 * recorded memory peak, with the tokens it was lent when that peak was measured. A child whose task has no recorded peak
 * names none: it is charged nothing. A peak with no tokens is charged flat.
 */
interface CpuPoolRequest {
  op: 'cpu-pool';
  want: number & typia.tags.Type<'uint32'> & typia.tags.Minimum<1>;
  memory?: number & typia.tags.Type<'uint64'>;
  parallelism?: number & typia.tags.Type<'uint32'> & typia.tags.Minimum<1>;
  task?: string & typia.tags.MaxLength<256>;
  alone?: boolean;
  /** One token for one test case of a leaf that holds a grant: granted only while no other request waits. */
  lend?: boolean;
  /** A lent request's leaf's predicted work left, in ms. */
  left?: number & typia.tags.Type<'uint64'>;
  /** A leaf whose cases each ask for a token of their own (`lend`): what it lacks of its ask is not idle beside it. */
  gated?: boolean;
}

/** A grant whose charge alone exceeds the run's memory, made while nothing else held memory: the run's memory. */
export interface Oversized {
  readonly memory: number & typia.tags.Type<'uint64'>;
}

/** The pool's answers, in `holdLease`'s framing. */
type CpuPoolReply =
  | CpuLeaseProgress
  | CpuLeaseQueued
  | { ok: true; lease: 'granted'; tokens: number; oversized?: Oversized; charged?: number }
  | { ok: false; code: 'invalid-request'; error: string };

/** Exactly a request's fields: any other field is an invalid request. */
const isRequest = typia.createEquals<CpuPoolRequest>();
const stringifyReply = typia.json.createStringify<CpuPoolReply>();

/** A request over this many bytes is refused as `invalid-request` (specs/cowshed/05_gateway.md, "Wire"). */
const MAX_REQUEST_BYTES = 4096;
/** The refusal for a request too long to be one line, or a chunk that cannot be one. */
const TOO_LONG = `a request is one line of at most ${MAX_REQUEST_BYTES} bytes`;
/** The one empty buffer every connection starts from, so a request never copies a buffer it does not need. */
const EMPTY: Buffer = Buffer.alloc(0);
const POOL_DIRECTORY = 'cpu-pool-';
const POOL_SOCKET = 'p.sock';
/** The jobserver fifo's name beside the socket; the directory's random name is what makes the path unguessable. */
const POOL_FIFO = 'j';
/** The byte make's protocol writes for a token. Any byte read is one token; the pool writes this one back. */
const TOKEN = 0x2b;
const CLOSED_WHILE_MADE = 'the grant that lends this CPU pool closed while the pool was being made';
const run = promisify(execFile);

/**
 * A child's phase. Tokens are owed back only while `holding`: the bytes it took from the jobserver fifo, and whether it
 * holds the pool's implicit slot. A queued child holds nothing.
 */
type Phase =
  | { readonly kind: 'reading' }
  | { readonly kind: 'queued' }
  | {
      readonly kind: 'holding';
      readonly bytes: number;
      readonly slot: boolean;
      readonly memory: number;
      readonly alone: boolean;
      readonly tokens: number;
      readonly starved: boolean;
      readonly lend: boolean;
    }
  | { readonly kind: 'done' };

/** A child connection and what the pool owes it. Its grant, or its place in line, ends with the connection. */
interface Child {
  readonly socket: Socket;
  phase: Phase;
}

/** A queued child, the count it asked for, the bytes it is charged, the tokens that charge was measured under, its task. */
interface Waiter {
  readonly child: Child;
  readonly want: number;
  readonly memory: number;
  readonly parallelism?: number | undefined;
  readonly task?: string | undefined;
  readonly alone?: boolean | undefined;
  readonly lend?: boolean | undefined;
  readonly left?: number | undefined;
  readonly gated?: boolean | undefined;
}

/** One framed reply line. The newline is the framing; every reply goes through here. */
const frame = (reply: CpuPoolReply): string => `${stringifyReply(reply)}\n`;

/**
 * Tokens a parent pool lent, held until released, or why there are none. `charged` is the bytes the pool charged the
 * grant, null from a pool that charges none. `oversized` names the run's memory when the child's charge alone exceeds
 * it and it was granted because nothing else held memory. `closed` resolves when the grant's connection closes, however
 * it closes, so a sub-pool built on the grant ends with it.
 */
export type TokenGrant =
  | {
      granted: true;
      tokens: number;
      charged: number | null;
      oversized: Oversized | null;
      release: () => void;
      closed: Promise<void>;
    }
  | Unleased;

const isOversized = typia.createEquals<Oversized>();

/** What a leaf tells the pool beyond its count and its charge. */
export interface AskContext {
  /** The tokens the task was lent when its recorded peak was measured. */
  readonly parallelism?: number | undefined;
  /** The Nx task the leaf runs, named in the pool's line for the grant. */
  readonly task?: string | undefined;
  /** The kernel killed the command for memory: it is run again, granted only while nothing else holds a grant. */
  readonly alone?: boolean | undefined;
  /** Its cases each ask the pool for a token of their own. */
  readonly gated?: boolean | undefined;
}

/**
 * Ask the immediate parent pool for `want` tokens, charged `memory` bytes: the task's last recorded peak, or null when
 * it has none. `context.parallelism` is the tokens the task was lent when that peak was measured; the pool charges the
 * peak in proportion to the tokens it lends now when that is more, and lends fewer when the run's memory holds no more.
 * The inherited count does not bound the ask: a pool grants at most what it holds. A granted lease is the child's local
 * allocation: its connection is the grant, and closing it returns only that allocation. An absent endpoint grants
 * nothing and refuses nothing; a connected endpoint's refusal or protocol failure must fail admission rather than run
 * the child beside its parent's count.
 */
export async function takeParentCpuTokens(
  parent: InheritedCpuPool,
  want: number,
  memory: number | null,
  context: AskContext = {},
): Promise<TokenGrant> {
  const { parallelism, task, alone, gated } = context;
  if (!Number.isSafeInteger(want) || want < 1) {
    throw new RangeError(`a child asks its parent pool for a positive count, not ${want} (pool ${parent.tokens})`);
  }
  if (memory !== null && (!Number.isSafeInteger(memory) || memory < 0)) {
    throw new RangeError(`a child is charged a whole number of bytes, not ${memory}`);
  }
  if (parallelism !== undefined && (!Number.isSafeInteger(parallelism) || parallelism < 1)) {
    throw new RangeError(`a child's charge is measured under a positive count of tokens, not ${parallelism}`);
  }
  if (parent.socket.length === 0 || parent.socket.includes('\0')) {
    return {
      granted: false,
      cause: 'other',
      reason: `the parent CPU pool's endpoint ${JSON.stringify(parent.socket)} is not a socket path`,
    };
  }
  const request = {
    op: 'cpu-pool',
    want,
    ...(memory === null ? {} : { memory, ...(parallelism === undefined ? {} : { parallelism }) }),
    ...(task === undefined ? {} : { task }),
    ...(alone === true ? { alone: true } : {}),
    ...(gated === true ? { gated: true } : {}),
  };
  const lease = await holdLease(parent.socket, request, 'the parent CPU pool', new CpuLeaseWait());
  if (!lease.granted) {
    return lease;
  }
  const { tokens, oversized, charged } = lease.answer;
  if (typeof tokens !== 'number' || !Number.isInteger(tokens) || tokens < 1 || tokens > want) {
    lease.release();
    return {
      granted: false,
      cause: 'other',
      reason: `the parent CPU pool granted ${JSON.stringify(tokens)} tokens for ${want}`,
    };
  }
  if (oversized !== undefined && !isOversized(oversized)) {
    lease.release();
    return {
      granted: false,
      cause: 'other',
      reason: `the parent CPU pool named its memory ${JSON.stringify(oversized)} in a grant, which is no byte count`,
    };
  }
  if (charged !== undefined && !(typeof charged === 'number' && Number.isSafeInteger(charged) && charged >= 0)) {
    lease.release();
    return {
      granted: false,
      cause: 'other',
      reason: `the parent CPU pool charged ${JSON.stringify(charged)} in a grant, which is no byte count`,
    };
  }
  return {
    granted: true,
    tokens,
    charged: charged ?? null,
    oversized: oversized ?? null,
    release: lease.release,
    closed: lease.closed,
  };
}

/**
 * One token of `parent` asked for one test case of a leaf that holds a grant of it, named `task` in the request
 * (specs/cowshed/05_gateway.md, "A case starts on a core", Inside a hold). The pool grants it only while no other
 * request waits. `release` gives the token back, or withdraws the request while it waits. A pool that refuses, falls
 * silent or is gone grants nothing: the case waits for a token of its leaf's own grant.
 */
export function lendParentToken(parent: InheritedCpuPool, task: string, left: number): CaseCore {
  const withdrawn = new AbortController();
  const lease = holdLease(
    parent.socket,
    { op: 'cpu-pool', want: 1, lend: true, left: Math.max(0, Math.round(left)), task: task.slice(0, MAX_TASK_LENGTH) },
    'the parent CPU pool',
    new CpuLeaseWait(),
    undefined,
    withdrawn.signal,
  );
  let released = false;
  return {
    granted: lease.then((held) => held.granted && !released),
    release: () => {
      if (released) return;
      released = true;
      withdrawn.abort();
      void lease.then((held) => {
        if (held.granted) held.release();
      });
    },
  };
}

/** A request's `task` is at most this long (`CpuPoolRequest`). */
const MAX_TASK_LENGTH = 256;
/** A thrown value's message. */
const describe = (error: unknown): string => (error instanceof Error ? error.message : String(error));

/** Write `count` token bytes to the fifo's descriptor; a short write throws. The fifo holds a pipe buffer of them. */
function writeTokens(fd: number, count: number): void {
  if (count === 0) {
    return;
  }
  const written = writeSync(fd, Buffer.alloc(count, TOKEN));
  if (written !== count) {
    throw new Error(`it took ${written} of ${count} token bytes`);
  }
}

/** Up to `most` token bytes read from the fifo's non-blocking descriptor: 0 when it is empty. */
function readTokens(fd: number, into: Buffer, most: number): number {
  try {
    return readSync(fd, into, 0, Math.min(most, into.length), null);
  } catch (error) {
    const code = error instanceof Error && 'code' in error ? error.code : undefined;
    if (code === 'EAGAIN' || code === 'EWOULDBLOCK') {
      return 0;
    }
    throw error;
  }
}

/**
 * Make the jobserver fifo at `path`, mode 0600, holding `bytes` tokens. Node has no mkfifo, so the system's `mkfifo`
 * makes it. The pool keeps it open read-write and non-blocking: the fifo always has a writer, so its bytes outlive
 * every client that opens and closes it, and the pool's own reads and writes never block.
 */
async function makeJobserverFifo(
  path: string,
  bytes: number,
): Promise<{ ok: true; fd: number } | { ok: false; error: string }> {
  try {
    await run('mkfifo', ['-m', '600', path]);
  } catch (error) {
    return { ok: false, error: `the CPU pool's jobserver fifo could not be made: ${describe(error)}` };
  }
  let fd: number;
  try {
    fd = openSync(path, constants.O_RDWR | constants.O_NONBLOCK);
  } catch (error) {
    return { ok: false, error: `the CPU pool's jobserver fifo could not be opened: ${describe(error)}` };
  }
  try {
    writeTokens(fd, bytes);
  } catch (error) {
    const failure = `the CPU pool's jobserver fifo did not take its ${bytes} tokens: ${describe(error)}`;
    try {
      closeSync(fd);
    } catch (closing) {
      return { ok: false, error: `${failure}; its descriptor did not close: ${describe(closing)}` };
    }
    return { ok: false, error: failure };
  }
  return { ok: true, fd };
}

/** The one Bun API the readability wait uses: a descriptor read as Bun's own poll-driven byte stream. */
interface BunFileStreams {
  file(fd: number): { stream(): ReadableStream<Uint8Array> };
}

function isBunFileStreams(runtime: unknown): runtime is BunFileStreams {
  return typeof runtime === 'object' && runtime !== null && 'file' in runtime && typeof runtime.file === 'function';
}

const bunRuntime: unknown = Reflect.get(globalThis, 'Bun');
/** Bun's file streams when this process runs on Bun, else null (Node). */
const bunFiles: BunFileStreams | null = isBunFileStreams(bunRuntime) ? bunRuntime : null;

/** A wait for the fifo to become readable, until `stop`. */
interface FifoWatch {
  stop(): void;
}

/**
 * Wait, event-driven, for token bytes in the fifo at `path`: no polling loop and no blocking read on the threadpool.
 * A fresh non-blocking read descriptor is watched by the runtime's event loop. Every byte it reads is taken from the
 * fifo and reaches `took` as tokens in hand, also after `stop`; `stop` leaves unread bytes in the fifo.
 *
 * Node watches the descriptor as a libuv pipe stream (`net.Socket({ fd })`). Bun's `node:net` never reads a fifo, and
 * its `tty` and `fs` read streams leave a blocking read behind that takes the next token after they are destroyed
 * (measured on Bun 1.4.3), so on Bun the wait reads through `Bun.file(fd).stream()`, which polls the descriptor and
 * leaves the fifo untouched when cancelled.
 */
function watchFifo(
  path: string,
  took: (bytes: number) => void,
  failed: (error: string) => void,
): { ok: true; watch: FifoWatch } | { ok: false; error: string } {
  let fd: number;
  try {
    fd = openSync(path, constants.O_RDONLY | constants.O_NONBLOCK);
  } catch (error) {
    return { ok: false, error: describe(error) };
  }
  if (bunFiles !== null) {
    const reader = bunFiles.file(fd).stream().getReader();
    let stopped = false;
    const next = (): void => {
      void reader.read().then(
        (chunk) => {
          if (chunk.done) {
            return;
          }
          took(chunk.value.byteLength);
          if (!stopped) next();
        },
        (error: unknown) => {
          if (!stopped) failed(describe(error));
        },
      );
    };
    next();
    const release = (): void => {
      try {
        closeSync(fd);
      } catch (error) {
        failed(`its watch descriptor did not close: ${describe(error)}`);
      }
    };
    return {
      ok: true,
      watch: {
        stop: () => {
          stopped = true;
          void reader.cancel().then(release, release);
        },
      },
    };
  }
  let reader: Socket;
  try {
    reader = new Socket({ fd, readable: true, writable: false });
  } catch (error) {
    closeSync(fd);
    return { ok: false, error: describe(error) };
  }
  reader.on('data', (chunk: Buffer) => took(chunk.length));
  reader.on('error', (error) => failed(error.message));
  // Destroying the stream closes its descriptor and stops its reads at once.
  return { ok: true, watch: { stop: () => reader.destroy() } };
}

/**
 * Make a pool of `tokens` that lives while `closed` does: when `closed` resolves the pool refuses
 * grants, ends its child connections, drains its jobserver fifo and removes its directory. A run's own
 * pool charges its grants against `memory` and says each grant with what the run's bound holds live
 * (`liveUsage`); a sub-pool charges none (null).
 * Setup failures are values; a non-positive or unsafe count is a programmer bug and throws.
 */
export async function createCpuPool(
  tokens: number,
  closed: Promise<void>,
  memory: RunMemory | null,
  liveUsage: (bound: string) => LiveUsageReading = readLiveUsage,
  lending: Lending = LENDING,
  refreshCapacity?: () => number,
): Promise<{ ok: true; pool: CpuPool; summary: () => PoolSummary } | { ok: false; error: string }> {
  if (!Number.isSafeInteger(tokens) || tokens < 1) {
    throw new RangeError(`a CPU pool holds a positive safe integer of tokens, not ${tokens}`);
  }
  let directory: string;
  try {
    directory = await ownedSocketDirectory(POOL_DIRECTORY, POOL_SOCKET);
  } catch (error) {
    return { ok: false, error: `the CPU pool's directory could not be made: ${describe(error)}` };
  }
  const socketPath = join(directory, POOL_SOCKET);
  const fifoPath = join(directory, POOL_FIFO);
  const fifo = await makeJobserverFifo(fifoPath, tokens - 1);
  if (!fifo.ok) {
    try {
      await rm(directory, { recursive: true, force: true });
    } catch (error) {
      return { ok: false, error: `${fifo.error}; its directory was not removed: ${describe(error)}` };
    }
    return { ok: false, error: fifo.error };
  }
  const jobserver = fifo.fd;
  let capacity = tokens;
  // The pool reads at most what it holds at once: the fifo carries no more of its tokens than that.
  let scratch = Buffer.allocUnsafe(capacity);
  // The holder's implicit first token, while a socket child holds it.
  let slotLent = false;
  // The bytes the children holding grants are charged, against `memory`.
  let heldMemory = 0;
  // The children holding a grant, and whether one of them runs alone.
  let holders = 0;
  let aloneHolder = false;
  // The tokens socket grants hold, the leaves that hold fewer than they asked and take no gate, and what the pool says
  // of both when it closes.
  let heldTokens = 0;
  let starvedHolders = 0;
  let partialGrants = 0;
  let lentGrants = 0;
  const idle = new IdleBesideStarved(lending.now());
  // A leaf return arms this one-shot window. A later leaf return replaces it; a case return does not.
  let settle: NodeJS.Timeout | undefined;
  // The readability wait while the queue's head finds no token, else undefined.
  let watch: FifoWatch | undefined;
  let closing = false;
  let listening = false;
  let shut: Promise<CloseOutcome> | undefined;
  // Every failure the pool records, including one its listener reports while it runs. The outcome reads them.
  const failures: string[] = [];
  const queue: Waiter[] = [];
  const children = new Set<Socket>();
  // This callback runs on the pool's actor, so it proves the same loop that admits and grants is turning.
  let progress = 0;
  const heartbeat = setInterval(() => {
    progress += 1;
    if (syncCapacity()) {
      drain(0);
    }
    for (const { child } of queue) {
      if (child.socket.writable) child.socket.write(frame({ ok: true, progress }));
    }
  }, HEARTBEAT_MS);
  let resolveStarted!: (failure: Error | null) => void;
  const started = new Promise<Error | null>((done) => {
    resolveStarted = done;
  });

  // A fault in the pool's own fifo, said and recorded; the pool then closes, as on a listener failure.
  const fail = (failure: string): void => {
    failures.push(failure);
    process.stderr.write(`bounded-exec: the CPU pool at ${socketPath} failed: ${failure}\n`);
    closeInBackground();
  };

  const returnTokens = (count: number): void => {
    try {
      writeTokens(jobserver, count);
    } catch (error) {
      fail(`its jobserver fifo did not take back ${count} tokens: ${describe(error)}`);
    }
  };

  // In containers whose cpuset expands mid-run as sibling jobs finish (e.g. Incus `limits.cpu`),
  // grow the live pool's jobserver fifo so queued/lending leaves immediately use newly freed cores.
  const syncCapacity = (): boolean => {
    if (closing || refreshCapacity === undefined) return false;
    const next = refreshCapacity();
    if (!Number.isSafeInteger(next) || next <= capacity) return false;
    const added = next - capacity;
    capacity = next;
    scratch = Buffer.allocUnsafe(capacity);
    returnTokens(added);
    return true;
  };

  const stopWatching = (): void => {
    watch?.stop();
    watch = undefined;
  };

  // The head found no token: wake when a holder outside the pool, such as Cargo, writes one back.
  const watchForTokens = (): void => {
    if (watch !== undefined) {
      return;
    }
    const watching = watchFifo(fifoPath, drain, (error) =>
      fail(`its jobserver fifo failed while a child waited for a token: ${error}`),
    );
    if (watching.ok) {
      watch = watching.watch;
    } else {
      fail(`its jobserver fifo could not be watched for a token: ${watching.error}`);
    }
  };

  // FIFO (`admit`): the head takes `min(want, available)` as one grant once any token is available and, in a run's
  // pool, its charge fits beside the holders'; available is the fifo bytes it can read without blocking plus the
  // implicit slot while no child holds it. `arrived` is bytes the readability wait already took. A waiting child holds
  // nothing, so no child waits while it holds tokens another child needs. Whatever bytes are in hand when no head can
  // use them go straight back to the fifo. A head that waits for memory watches the fifo for nothing: only a holder's
  // close frees memory, and that close drains again.
  function drain(arrived: number): void {
    if (closing) {
      stopWatching();
      return;
    }
    if (queue.length > 0) {
      syncCapacity();
    }
    // A child that half-closed or failed while queued leaves the line. Its `close` finds it gone from the queue.
    for (let at = queue.length - 1; at >= 0; at -= 1) {
      if (queue[at]?.child.socket.writable === false) queue.splice(at, 1);
    }
    let inHand = arrived;
    const wanted = Math.min(
      queue.reduce((sum, waiter) => sum + waiter.want, 0),
      scratch.length,
    );
    if (inHand < wanted) {
      try {
        inHand += readTokens(jobserver, scratch, wanted - inHand);
      } catch (error) {
        fail(`its jobserver fifo could not be read: ${describe(error)}`);
        return;
      }
    }
    const admission = admit(
      queue,
      inHand + (slotLent ? 0 : 1),
      memory === null ? null : { capacity: memory.bytes, held: heldMemory },
      { holders, alone: aloneHolder },
      settle === undefined,
    );
    queue.splice(0, admission.grants.length);
    for (const { request, tokens: granted, charge, oversized } of admission.grants) {
      // Fifo bytes first, the implicit slot last.
      const bytes = Math.min(granted, inHand);
      inHand -= bytes;
      const slot = granted > bytes;
      if (slot) slotLent = true;
      heldMemory += charge;
      holders += 1;
      heldTokens += granted;
      const partial = granted < request.want;
      const starved = partial && request.gated !== true;
      if (partial) partialGrants += 1;
      if (starved) starvedHolders += 1;
      if (request.lend === true) lentGrants += 1;
      if (request.alone === true) aloneHolder = true;
      request.child.phase = {
        kind: 'holding',
        bytes,
        slot,
        memory: charge,
        alone: request.alone === true,
        tokens: granted,
        starved,
        lend: request.lend === true,
      };
      request.child.socket.write(
        frame(
          memory === null
            ? { ok: true, lease: 'granted', tokens: granted }
            : oversized
              ? { ok: true, lease: 'granted', tokens: granted, charged: charge, oversized: { memory: memory.bytes } }
              : { ok: true, lease: 'granted', tokens: granted, charged: charge },
        ),
      );

      if (memory !== null && request.lend !== true) {
        const live = liveUsage(memory.source);
        const held = live.ok
          ? `${live.usage.anon + live.usage.shmem} bytes (anon ${live.usage.anon}, shmem ${live.usage.shmem}, ${live.usage.source})`
          : `unread (${live.reason})`;
        process.stderr.write(
          `bounded-exec: the CPU pool at ${socketPath} granted ${request.task ?? 'a leaf'} ${granted} of ${request.want} tokens charged ${charge} bytes: holders charged ${heldMemory} of ${memory.bytes} bytes, live anon+shmem ${held}\n`,
        );
      }
    }
    // Watch the jobserver fifo only when at least one token is held outside socket children (e.g. by
    // Cargo reading the fifo directly). When socket children hold all `capacity` tokens, their own
    // socket `close` handlers wake `drain(0)` directly, avoiding constant fifo fd open/destroy churn.
    if (admission.waiting === 'cpu' && heldTokens < capacity) {
      watchForTokens();
    } else {
      stopWatching();
    }
    returnTokens(inHand);
    idle.observe(lending.now(), Math.max(0, capacity - heldTokens), starvedHolders > 0 || queue.at(-1)?.lend === true);
  }

  const refuse = (child: Child, error: string): void => {
    child.phase = { kind: 'done' };
    child.socket.end(frame({ ok: false, code: 'invalid-request', error }));
  };

  const serve = (socket: Socket): void => {
    if (closing) {
      socket.destroy();
      return;
    }
    const child: Child = { socket, phase: { kind: 'reading' } };
    children.add(socket);
    // The child's own process reports a socket error. Accounting comes from `close`, the one event that
    // reports every way a socket ends.
    socket.on('error', () => socket.destroy());
    socket.on('close', () => {
      children.delete(socket);
      if (child.phase.kind === 'queued') {
        const at = queue.findIndex((waiter) => waiter.child === child);
        if (at !== -1) {
          queue.splice(at, 1);
        }
      } else if (child.phase.kind === 'holding') {
        // A closing pool drains its fifo whole; until then the bytes go back for the next holder.
        if (child.phase.slot) slotLent = false;
        heldMemory -= child.phase.memory;
        holders -= 1;
        heldTokens -= child.phase.tokens;
        if (child.phase.starved) starvedHolders -= 1;
        // What a leaf returns is its successor's first: Nx starts the run's next task as this one ends.
        if (!closing && !child.phase.lend && lending.settleMs > 0) {
          clearTimeout(settle);
          settle = setTimeout(() => {
            settle = undefined;
            drain(0);
          }, lending.settleMs);
          settle.unref();
        }
        if (child.phase.alone) aloneHolder = false;
        if (!closing) returnTokens(child.phase.bytes);
      }
      child.phase = { kind: 'done' };
      drain(0);
    });
    let buffered: Buffer = EMPTY;
    // Refusing releases what the connection buffered: a refused request holds no storage.
    const rejectRequest = (error: string): void => {
      buffered = EMPTY;
      refuse(child, error);
    };
    socket.on('data', (chunk: Buffer) => {
      // A refusal already ended the writable side. Discard remaining request bytes without resetting
      // the socket: an RST here can erase the typed refusal before the peer reads it.
      if (child.phase.kind === 'done') return;
      if (child.phase.kind !== 'reading') {
        // A child that writes past its one request has broken the protocol. Its grant or place in line
        // ends with the connection, and `close` returns whatever it held.
        socket.destroy();
        return;
      }
      // Bound the total before copying: one request is at most MAX_REQUEST_BYTES and its newline, so a
      // larger total is refused without copying any of it, however much one chunk carries.
      if (buffered.length + chunk.length > MAX_REQUEST_BYTES + 1) {
        rejectRequest(TOO_LONG);
        return;
      }
      // The first chunk is the buffer itself: a request that arrives whole is never copied.
      buffered = buffered.length === 0 ? chunk : Buffer.concat([buffered, chunk]);
      const newline = buffered.indexOf(0x0a);
      const lineBytes = newline === -1 ? buffered.length : newline;
      if (lineBytes > MAX_REQUEST_BYTES) {
        rejectRequest(TOO_LONG);
        return;
      }
      if (newline === -1) {
        return;
      }
      if (newline !== buffered.length - 1) {
        rejectRequest('a connection makes one request; this one sent more');
        return;
      }
      const line = buffered.subarray(0, newline).toString('utf8');
      buffered = EMPTY;
      let parsed: unknown;
      try {
        parsed = JSON.parse(line);
      } catch (error) {
        if (!(error instanceof SyntaxError)) throw error;
        parsed = undefined;
      }
      if (!isRequest(parsed)) {
        refuse(
          child,
          'a request is {"op":"cpu-pool","want":<a whole number of tokens, at least 1>,"memory"?:<bytes it is charged>}',
        );
        return;
      }
      if (parsed.lend === true && (parsed.want !== 1 || parsed.memory !== undefined || parsed.alone === true)) {
        refuse(
          child,
          'a lent request is one token for one test case: {"op":"cpu-pool","want":1,"lend":true,"task"?:<its case>}',
        );
        return;
      }
      const request = parsed;
      child.phase = { kind: 'queued' };
      const waiter: Waiter = {
        child,
        want: request.want,
        memory: request.memory ?? 0,
        parallelism: request.parallelism,
        task: request.task,
        alone: request.alone,
        lend: request.lend,
        left: request.left,
        gated: request.gated,
      };
      queue.splice(place(queue, waiter), 0, waiter);
      socket.write(frame({ ok: true, lease: 'queued', server: process.pid }));
      drain(0);
    });
  };

  const server: Server = createServer(serve);

  // Memoized: the first call does the teardown, every later call awaits its outcome. The outcome
  // collects every cleanup failure as text, so the teardown itself never rejects.
  const shutdown = (): Promise<CloseOutcome> => {
    shut ??= (async (): Promise<CloseOutcome> => {
      closing = true;
      clearInterval(heartbeat);
      clearTimeout(settle);
      idle.observe(lending.now(), 0, false);
      stopWatching();
      await started;
      for (const socket of children) {
        socket.destroy();
      }
      if (listening) {
        // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: every accepted socket was destroyed just above, so the server closes without waiting on a peer
        await new Promise<void>((done) => {
          server.close((error) => {
            if (error) {
              failures.push(`its socket did not close: ${error.message}`);
            }
            done();
          });
        });
      }
      // The fifo's bytes are drained before it goes: a Cargo that outlives the pool keeps its descriptor and the tokens
      // it holds, and takes no more.
      try {
        let drained = readTokens(jobserver, scratch, scratch.length);
        while (drained > 0) drained = readTokens(jobserver, scratch, scratch.length);
      } catch (error) {
        failures.push(`its jobserver fifo was not drained: ${describe(error)}`);
      }
      try {
        closeSync(jobserver);
      } catch (error) {
        failures.push(`its jobserver fifo did not close: ${describe(error)}`);
      }
      try {
        await rm(directory, { recursive: true, force: true });
      } catch (error) {
        failures.push(`its directory was not removed: ${describe(error)}`);
      }
      return failures.length === 0
        ? { ok: true }
        : { ok: false, error: `the CPU pool at ${socketPath} did not close cleanly: ${failures.join('; ')}` };
    })();
    return shut;
  };

  // Upstream loss and a server failure close the pool with no caller to return to. A failed close is
  // written to stderr and stays cached for the owner's own `close()`; the callback never rejects.
  const closeInBackground = (): void => {
    void shutdown().then((outcome) => {
      if (!outcome.ok) {
        process.stderr.write(`bounded-exec: ${outcome.error}\n`);
      }
    });
  };

  void closed.then(closeInBackground);

  server.on('error', (error) => {
    if (!listening) {
      resolveStarted(error);
      return;
    }
    // The failure joins the pool's outcome, so the owner's close reports it as an ordinary failure.
    failures.push(`it failed while listening: ${error.message}`);
    process.stderr.write(`bounded-exec: the CPU pool at ${socketPath} failed: ${error.message}\n`);
    closeInBackground();
  });

  server.listen(socketPath, () => {
    listening = true;
    resolveStarted(null);
  });

  const abort = async (reason: string): Promise<{ ok: false; error: string }> => {
    const outcome = await shutdown();
    return { ok: false, error: outcome.ok ? reason : `${reason}; ${outcome.error}` };
  };

  const failure = await started;
  if (failure !== null) {
    return abort(`the CPU pool could not listen at ${socketPath}: ${failure.message}`);
  }
  if (closing) {
    return abort(CLOSED_WHILE_MADE);
  }
  try {
    // Until this runs the socket carries the umask's mode, which is safe: the 0700 directory above it
    // denies every other user the path.
    await chmod(socketPath, 0o600);
  } catch (error) {
    return abort(`the CPU pool's socket could not be made private: ${describe(error)}`);
  }
  if (closing) {
    return abort(CLOSED_WHILE_MADE);
  }
  return {
    ok: true,
    pool: {
      environment: poolEnvironment(socketPath, tokens, fifoPath),
      close: shutdown,
    },
    summary: () => ({
      idleBesideStarvedMs: idle.tokenMs(lending.now()),
      starved: partialGrants,
      lent: lentGrants,
    }),
  };
}
