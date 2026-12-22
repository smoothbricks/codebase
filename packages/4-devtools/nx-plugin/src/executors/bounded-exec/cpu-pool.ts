import { execFile } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { closeSync, constants, mkdirSync, openSync, readSync, rmSync, writeSync } from 'node:fs';
import { chmod, rm } from 'node:fs/promises';
import { connect, createServer, type Server, Socket } from 'node:net';
import { join } from 'node:path';
import { promisify } from 'node:util';
import {
  decide_lock_retirement,
  flight_complete_step,
  flight_join_step,
  flight_release_reader_step,
  type FlightPhase,
  pool_begin_shutdown,
  pool_can_delete_dir,
  type PoolLifecycleState,
} from '@smoothbricks/exec-schedule';
import typia from 'typia';
import { ownedSocketDirectory } from '../../testing.js';
import type { CaseCore } from './case-gate.js';
import { holdLease, type Unleased } from './gateway-lease.js';
import { type LiveUsageReading, readLiveUsage, type RunMemory } from './host-memory.js';
import {
  type CpuLeaseProgress,
  type CpuLeaseQueued,
  CpuLeaseWait,
  type CpuWaitRow,
  HEARTBEAT_MS,
} from './lease-wait.js';
import {
  admit,
  flatMemory,
  type HeldGrant,
  IdleBesideStarved,
  KIB,
  type MemoryModel,
  place,
  proportionalMemory,
  releaseHeldGrant,
} from './pool-admission.js';
import { type InheritedCpuPool, poolEnvironment } from './pool-environment.js';

/**
 * A CPU pool: the tokens a process lends the runners it starts, held live rather than inherited as a
 * bare count (specs/cowshed/05_gateway.md, "Host scheduling", "Parallelism inside a job"). An Nx run
 * serves one on a thread of its own (`run-cpu-pool.ts`), and every granted bounded-exec serves a
 * sub-pool of its grant to its own descendants, so the runners of one build tree together stay
 * within the tree's count.
 *
 * Protocol v2 carries explicit tagged memory models (`flat`, `proportional`, `affine`), optional
 * `floorKiB`, canonical exclusive `lockIds`, and run-scoped socket singleflight (`join-flight` /
 * `complete-flight`). Unknown protocol versions are rejected with `invalid-request`.
 */

export const CPU_POOL_PROTOCOL_VERSION = 2;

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

const LEND_SETTLE_MS = 3_000;
const LENDING: Lending = { settleMs: LEND_SETTLE_MS, now: () => performance.now() };

/** The line a run's pool says of `summary` when it closes; null for a pool that starved no leaf and lent nothing. */
export function describeIdle(summary: PoolSummary): string | null {
  return summary.starved === 0 && summary.lent === 0
    ? null
    : `cowshed: cpu-pool idle beside_starved_core_s=${(summary.idleBesideStarvedMs / 1000).toFixed(3)} starved=${summary.starved} lent=${summary.lent}\n`;
}

export type CloseOutcome = { ok: true } | { ok: false; error: string };

/** Tagged wire representation of `MemoryModel` for protocol v2. */
export type WireMemoryModel =
  | { readonly kind: 'flat'; readonly bytes: number & typia.tags.Type<'uint64'> }
  | {
      readonly kind: 'proportional';
      readonly peakBytes: number & typia.tags.Type<'uint64'>;
      readonly measuredJobs: number & typia.tags.Type<'uint32'> & typia.tags.Minimum<1>;
    }
  | {
      readonly kind: 'affine';
      readonly baseBytes: number & typia.tags.Type<'uint64'>;
      readonly perJobBytes: number & typia.tags.Type<'uint64'>;
    };

/**
 * The one line a child sends for CPU/memory/lock admission. Protocol v2 carries `version: 2`, a
 * tagged `memory` model, optional `floorKiB`, and optional `lockIds`. Legacy v1 requests omit
 * `version` (or send `version: 1`) with numeric `memory` and optional `parallelism`.
 */
interface CpuPoolRequest {
  op: 'cpu-pool';
  version?: number & typia.tags.Type<'uint32'> & typia.tags.Minimum<1>;
  want: number & typia.tags.Type<'uint32'> & typia.tags.Minimum<1>;
  memory?: (number & typia.tags.Type<'uint64'>) | WireMemoryModel;
  parallelism?: number & typia.tags.Type<'uint32'> & typia.tags.Minimum<1>;
  floorKiB?: number & typia.tags.Type<'uint64'>;
  lockIds?: (string & typia.tags.MinLength<1> & typia.tags.MaxLength<512>)[] & typia.tags.MaxItems<32>;
  task?: string & typia.tags.MaxLength<256>;
  alone?: boolean;
  /** One token for one test case of a leaf that holds a grant: granted only while no other request waits. */
  lend?: boolean;
  /** A lent request's leaf's predicted work left, in ms. */
  left?: number & typia.tags.Type<'uint64'>;
  /** A leaf whose cases each ask for a token of their own (`lend`): what it lacks of its ask is not idle beside it. */
  gated?: boolean;
}

/** Run-scoped singleflight join request on the pool socket. */
interface JoinFlightRequest {
  op: 'join-flight';
  version: number & typia.tags.Type<'uint32'> & typia.tags.Minimum<1>;
  flightKey: string & typia.tags.MinLength<1> & typia.tags.MaxLength<256>;
  task?: string & typia.tags.MaxLength<256>;
}

/** Reader release message sent on the open flight socket after materializing flight artifacts. */
interface ReleaseFlightRequest {
  op: 'release-flight';
  version: number & typia.tags.Type<'uint32'> & typia.tags.Minimum<1>;
  flightKey: string & typia.tags.MinLength<1> & typia.tags.MaxLength<256>;
}

/** Leader completion message sent on the same open `join-flight` socket. */
interface CompleteFlightRequest {
  op: 'complete-flight';
  version: number & typia.tags.Type<'uint32'> & typia.tags.Minimum<1>;
  flightKey: string & typia.tags.MinLength<1> & typia.tags.MaxLength<256>;
  status: 'succeeded' | 'failed';
  exitCode?: number & typia.tags.Type<'int32'>;
  error?: string & typia.tags.MaxLength<1024>;
}

/** Surviving parent guard attaching to a lock-bearing grant BEFORE spawning the compiler. */
interface AttachOwnerRequest {
  op: 'attach-owner';
  version: number & typia.tags.Type<'uint32'> & typia.tags.Minimum<1>;
  ownerToken: string & typia.tags.MinLength<1> & typia.tags.MaxLength<128>;
}

/** Surviving parent guard confirming retirement (or survivors) of its owned child process tree. */
interface OwnerRetiredRequest {
  op: 'owner-retired';
  version: number & typia.tags.Type<'uint32'> & typia.tags.Minimum<1>;
  ok: boolean;
  detail?: string & typia.tags.MaxLength<512>;
}

/** Alive grant holder reporting verified local retirement before releasing its grant. */
interface ClearOwnerRequest {
  op: 'clear-owner';
  version: number & typia.tags.Type<'uint32'> & typia.tags.Minimum<1>;
}

/** Alive grant holder reporting failed retirement so conflicting locks stay tainted. */
interface TaintLocksRequest {
  op: 'taint-locks';
  version: number & typia.tags.Type<'uint32'> & typia.tags.Minimum<1>;
  reason: string & typia.tags.MinLength<1> & typia.tags.MaxLength<512>;
}

/** Terminal result of a run-scoped singleflight compile, retained until the pool closes. */
export type FlightOutcome =
  { readonly status: 'succeeded' } | { readonly status: 'failed'; readonly exitCode: number; readonly error: string };

/** A grant whose charge alone exceeds the run's memory, made while nothing else held memory: the run's memory. */
export interface Oversized {
  readonly memory: number & typia.tags.Type<'uint64'>;
}

/** The pool's answers, in `holdLease`'s framing. */
type CpuPoolReply =
  | CpuLeaseProgress
  | CpuLeaseQueued
  | { ok: true; lease: 'granted'; tokens: number; oversized?: Oversized; charged?: number; ownerToken?: string }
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

const isCpuPoolRequest = typia.createEquals<CpuPoolRequest>();
const isJoinFlightRequest = typia.createEquals<JoinFlightRequest>();
const isCompleteFlightRequest = typia.createEquals<CompleteFlightRequest>();
const isReleaseFlightRequest = typia.createEquals<ReleaseFlightRequest>();
const isAttachOwnerRequest = typia.createEquals<AttachOwnerRequest>();
const isOwnerRetiredRequest = typia.createEquals<OwnerRetiredRequest>();
const isClearOwnerRequest = typia.createEquals<ClearOwnerRequest>();
const isTaintLocksRequest = typia.createEquals<TaintLocksRequest>();
const isFlightReply = typia.createEquals<
  | CpuLeaseProgress
  | { ok: true; shutdown: true }
  | { ok: true; flight: 'leader'; server: number; flightDir: string }
  | { ok: true; flight: 'follower'; server: number }
  | { ok: true; flight: 'recorded' }
  | { ok: true; flight: 'released' }
  | { ok: true; flight: 'result'; status: 'succeeded'; flightDir: string }
  | { ok: true; flight: 'result'; status: 'failed'; exitCode: number; error: string }
  | { ok: false; code: 'invalid-request' | 'lock-tainted'; error: string }
>();
const stringifyReply = typia.json.createStringify<CpuPoolReply>();

/** A request over this many bytes is refused as `invalid-request` (specs/cowshed/05_gateway.md, "Wire"). */
const MAX_REQUEST_BYTES = 4096;
/** Maximum `floorKiB` whose byte conversion `floorKiB * KIB` stays within `Number.MAX_SAFE_INTEGER`. */
const MAX_WIRE_FLOOR_KIB = Math.floor(Number.MAX_SAFE_INTEGER / KIB);
const FLIGHT_COMPLETE_ACK_MS = 10_000;
const TOO_LONG = `a request is one line of at most ${MAX_REQUEST_BYTES} bytes`;
const EMPTY: Buffer = Buffer.alloc(0);
const POOL_DIRECTORY = 'cpu-pool-';
const POOL_SOCKET = 'p.sock';
const POOL_FIFO = 'j';
const TOKEN = 0x2b;
const CLOSED_WHILE_MADE = 'the grant that lends this CPU pool closed while the pool was being made';
const run = promisify(execFile);

/**
 * A child's phase. Tokens are owed back only while `holding`: the bytes it took from the jobserver fifo, and whether it
 * holds the pool's implicit slot. A queued or singleflight child holds nothing.
 */
type Phase =
  | { readonly kind: 'reading' }
  | { readonly kind: 'queued'; readonly id: number }
  | {
      readonly kind: 'holding';
      readonly id: number;
      readonly bytes: number;
      readonly slot: boolean;
      readonly memory: number;
      readonly alone: boolean;
      readonly oversized: boolean;
      readonly tokens: number;
      readonly starved: boolean;
      readonly lend: boolean;
      readonly lockIds: readonly string[];
      readonly ownerToken: string | null;
      ownerGuard: Socket | null;
      ownerAttached: boolean;
      ownerGuardLost: boolean;
      ownerRetired: boolean;
      tainted: boolean;
      retirementFailed: string | null;
      awaitingGuardRetire: boolean;
      retireDone?: () => void;
    }
  | {
      readonly kind: 'owner-guard';
      readonly holderPhase: Extract<Phase, { kind: 'holding' }>;
    }
  | { readonly kind: 'flight-leader'; readonly flightKey: string }
  | { readonly kind: 'flight-follower'; readonly flightKey: string }
  | { readonly kind: 'flight-reader'; readonly flightKey: string }
  | { readonly kind: 'done' };

interface Child {
  readonly socket: Socket;
  phase: Phase;
}

interface Waiter {
  readonly id: number;
  readonly child: Child;
  readonly want: number;
  readonly memory: MemoryModel;
  readonly floor?: number | undefined;
  readonly lockIds: readonly string[];
  readonly task?: string | undefined;
  readonly alone?: boolean | undefined;
  readonly lend?: boolean | undefined;
  readonly left?: number | undefined;
  readonly gated?: boolean | undefined;
}

type FlightState =
  | {
      readonly kind: 'running';
      readonly flightDir: string;
      readonly leader: Child;
      readonly followers: Set<Child>;
    }
  | { readonly kind: 'done'; readonly flightDir: string; readonly result: FlightOutcome };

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
      /** Secret token for a surviving parent guard (`peak-waiter`) to attach before spawning a lock-guarded compiler. */
      ownerToken: string | null;
      release: () => void;
      closed: Promise<void>;
      /** True when the pool closed via orderly accounting shutdown (never cancels live work). */
      isShutdown: () => boolean;
      /** Confirm verified local retirement before releasing a lock-guarded grant. */
      clearOwner?: () => Promise<boolean>;
      /** Report unverified retirement / surviving descendants so conflicting locks stay tainted. */
      taintLocks?: (reason: string) => Promise<boolean>;
    }
  | Unleased;

const isOversized = typia.createEquals<Oversized>();

/** What a leaf tells the pool beyond its count and its charge. */
export interface AskContext {
  /** The tokens the task was lent when its recorded peak was measured (used when `memory` is a bare byte count). */
  readonly parallelism?: number | undefined;
  /** Optional lower memory charge floor in bytes (converted to KiB on the wire). */
  readonly floorBytes?: number | undefined;
  /** Canonical exclusive lock IDs held for the duration of the grant. */
  readonly lockIds?: readonly string[] | undefined;
  /** The Nx task the leaf runs, named in the pool's line for the grant. */
  readonly task?: string | undefined;
  /** The kernel killed the command for memory: it is run again, granted only while nothing else holds a grant. */
  readonly alone?: boolean | undefined;
  /** Its cases each ask the pool for a token of their own. */
  readonly gated?: boolean | undefined;
  /** Aborts a queued wait cleanly when the caller cancels before admission. */
  readonly withdrawn?: AbortSignal | undefined;
}

function toWireMemory(
  memory: MemoryModel | number | null,
  parallelism: number | undefined,
): WireMemoryModel | undefined {
  if (memory === null) return undefined;
  if (typeof memory === 'number') {
    if (!Number.isSafeInteger(memory) || memory < 0) {
      throw new RangeError(`a child is charged a whole number of bytes, not ${memory}`);
    }
    if (parallelism !== undefined) {
      if (!Number.isSafeInteger(parallelism) || parallelism < 1) {
        throw new RangeError(`a child's charge is measured under a positive count of tokens, not ${parallelism}`);
      }
      return { kind: 'proportional', peakBytes: memory, measuredJobs: parallelism };
    }
    return { kind: 'flat', bytes: memory };
  }
  switch (memory.kind) {
    case 'flat':
      if (!Number.isSafeInteger(memory.bytes) || memory.bytes < 0) {
        throw new RangeError(`flat memory bytes must be a non-negative safe integer, not ${memory.bytes}`);
      }
      return { kind: 'flat', bytes: memory.bytes };
    case 'proportional':
      if (
        !Number.isSafeInteger(memory.peakBytes) ||
        memory.peakBytes < 0 ||
        !Number.isSafeInteger(memory.measuredJobs) ||
        memory.measuredJobs < 1
      ) {
        throw new RangeError(
          `proportional memory requires non-negative peakBytes and measuredJobs >= 1, not (${memory.peakBytes}, ${memory.measuredJobs})`,
        );
      }
      return { kind: 'proportional', peakBytes: memory.peakBytes, measuredJobs: memory.measuredJobs };
    case 'affine':
      if (
        !Number.isSafeInteger(memory.baseBytes) ||
        memory.baseBytes < 0 ||
        !Number.isSafeInteger(memory.perJobBytes) ||
        memory.perJobBytes < 0
      ) {
        throw new RangeError(
          `affine memory requires non-negative baseBytes and perJobBytes, not (${memory.baseBytes}, ${memory.perJobBytes})`,
        );
      }
      return { kind: 'affine', baseBytes: memory.baseBytes, perJobBytes: memory.perJobBytes };
  }
}

/**
 * Ask the immediate parent pool for `want` tokens using protocol v2 (explicit tagged memory model,
 * optional `floorKiB`, and optional canonical `lockIds`).
 */
export async function takeParentCpuTokens(
  parent: InheritedCpuPool,
  want: number,
  memory: MemoryModel | number | null,
  context: AskContext = {},
): Promise<TokenGrant> {
  const { parallelism, floorBytes, lockIds, task, alone, gated, withdrawn } = context;
  if (!Number.isSafeInteger(want) || want < 1) {
    throw new RangeError(`a child asks its parent pool for a positive count, not ${want} (pool ${parent.tokens})`);
  }
  if (floorBytes !== undefined && (!Number.isSafeInteger(floorBytes) || floorBytes < 0)) {
    throw new RangeError(`a child's floor memory must be a non-negative safe integer, not ${floorBytes}`);
  }
  if (parallelism !== undefined && (!Number.isSafeInteger(parallelism) || parallelism < 1)) {
    throw new RangeError(`a child's charge is measured under a positive count of tokens, not ${parallelism}`);
  }
  const wireMemory = toWireMemory(memory, parallelism);
  if (parent.socket.length === 0 || parent.socket.includes('\0')) {
    return {
      granted: false,
      cause: 'other',
      reason: `the parent CPU pool's endpoint ${JSON.stringify(parent.socket)} is not a socket path`,
    };
  }
  const floorKiB = floorBytes !== undefined && floorBytes > 0 ? Math.ceil(floorBytes / KIB) : undefined;
  const canonicalLocks = lockIds !== undefined && lockIds.length > 0 ? [...new Set(lockIds)].sort() : undefined;
  const request: CpuPoolRequest = {
    op: 'cpu-pool',
    version: CPU_POOL_PROTOCOL_VERSION,
    want,
    ...(wireMemory === undefined ? {} : { memory: wireMemory }),
    ...(floorKiB === undefined ? {} : { floorKiB }),
    ...(canonicalLocks === undefined ? {} : { lockIds: canonicalLocks }),
    ...(task === undefined ? {} : { task: task.slice(0, MAX_TASK_LENGTH) }),
    ...(alone === true ? { alone: true } : {}),
    ...(gated === true ? { gated: true } : {}),
  };
  const lease = await holdLease(
    parent.socket,
    { ...request },
    'the parent CPU pool',
    new CpuLeaseWait(),
    undefined,
    withdrawn,
  );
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
  const ownerToken = typeof lease.answer.ownerToken === 'string' ? lease.answer.ownerToken : null;
  return {
    granted: true,
    tokens,
    charged: charged ?? null,
    oversized: oversized ?? null,
    ownerToken,
    release: lease.release,
    closed: lease.closed,
    isShutdown: lease.isShutdown,
    ...(lease.sendControl !== undefined
      ? {
          clearOwner: (): Promise<boolean> => {
            const payload: ClearOwnerRequest = {
              op: 'clear-owner',
              version: CPU_POOL_PROTOCOL_VERSION,
            };
            return lease.sendControl?.(`${JSON.stringify(payload)}\n`) ?? Promise.resolve(false);
          },
          taintLocks: (reason: string): Promise<boolean> => {
            const trimmed = reason.trim().slice(0, 512) || 'unverified retirement';
            const payload: TaintLocksRequest = {
              op: 'taint-locks',
              version: CPU_POOL_PROTOCOL_VERSION,
              reason: trimmed,
            };
            return lease.sendControl?.(`${JSON.stringify(payload)}\n`) ?? Promise.resolve(false);
          },
        }
      : {}),
  };
}

/** Explicit positive acknowledgement from `complete-flight`, or why completion was not recorded. */
export type FlightCompleteAck =
  { readonly ok: true } | { readonly ok: false; readonly reason: string; readonly shutdown?: boolean };

/** Result of joining a run-scoped singleflight on the parent `cpu-pool` socket. */
export type FlightJoin =
  | {
      readonly kind: 'leader';
      /** Pool-owned run-scoped artifact directory allocated exclusively by `cpu-pool` for this flight. */
      readonly flightDir: string;
      /** Notify the pool and all subscribed followers of the terminal compile outcome and await explicit ack. */
      readonly complete: (outcome: FlightOutcome) => Promise<FlightCompleteAck>;
      /** Release this caller's reader lease on `flightDir` once artifacts are materialized (idempotent). */
      readonly releaseArtifacts: () => Promise<void>;
      /** Resolves when the leader socket closes (e.g. parent pool shutdown or crash). */
      readonly closed: Promise<void>;
      /** True when the pool closed via orderly accounting shutdown (never cancels an in-flight compile). */
      readonly isShutdown: () => boolean;
      /** Close the leader socket without completing (triggers immediate leader-death notification). */
      readonly abort: () => void;
    }
  | {
      readonly kind: 'result';
      readonly outcome: { readonly status: 'succeeded' };
      readonly waited: boolean;
      /** Pool-owned run-scoped artifact directory held live until `releaseArtifacts()` is called. */
      readonly flightDir: string;
      /** Release this caller's reader lease on `flightDir` once artifacts are materialized (idempotent). */
      readonly releaseArtifacts: () => Promise<void>;
    }
  | {
      readonly kind: 'result';
      readonly outcome: { readonly status: 'failed'; readonly exitCode: number; readonly error: string };
      readonly waited: boolean;
      readonly flightDir?: undefined;
      readonly releaseArtifacts?: undefined;
    }
  | { readonly kind: 'shutdown' }
  | { readonly kind: 'absent'; readonly reason: string }
  | { readonly kind: 'refused'; readonly reason: string; readonly wait?: CpuWaitRow };

/**
 * Serialize a `complete-flight` JSON line guaranteed to fit strictly within `MAX_REQUEST_BYTES`
 * UTF-8 bytes (accounting for multi-byte UTF-8 characters and JSON escaping).
 */
function encodeCompleteFlightLine(flightKey: string, outcome: FlightOutcome): string {
  if (outcome.status === 'succeeded') {
    const msg: CompleteFlightRequest = {
      op: 'complete-flight',
      version: CPU_POOL_PROTOCOL_VERSION,
      flightKey,
      status: 'succeeded',
    };
    return `${JSON.stringify(msg)}\n`;
  }
  const makeLine = (errorText: string): string => {
    const msg: CompleteFlightRequest = {
      op: 'complete-flight',
      version: CPU_POOL_PROTOCOL_VERSION,
      flightKey,
      status: 'failed',
      exitCode: outcome.exitCode,
      error: errorText,
    };
    return `${JSON.stringify(msg)}\n`;
  };
  const MAX_ERROR_CHARS = 1024;
  let text = outcome.error.length > MAX_ERROR_CHARS ? outcome.error.slice(0, MAX_ERROR_CHARS) : outcome.error;
  // Avoid splitting a UTF-16 surrogate pair at the char cap.
  if (text.length > 0) {
    const lastCode = text.charCodeAt(text.length - 1);
    if (lastCode >= 0xd800 && lastCode <= 0xdbff) {
      text = text.slice(0, -1);
    }
  }
  let line = makeLine(text);
  if (Buffer.byteLength(line, 'utf8') <= MAX_REQUEST_BYTES) return line;
  let lo = 0;
  let hi = text.length;
  while (lo < hi) {
    let mid = Math.ceil((lo + hi) / 2);
    if (mid > 0 && mid < text.length) {
      const code = text.charCodeAt(mid - 1);
      if (code >= 0xd800 && code <= 0xdbff) mid -= 1;
    }
    if (mid <= lo) break;
    const candidate = makeLine(text.slice(0, mid));
    if (Buffer.byteLength(candidate, 'utf8') <= MAX_REQUEST_BYTES) {
      lo = mid;
      line = candidate;
    } else {
      hi = mid - 1;
    }
  }
  text = text.slice(0, lo);
  line = makeLine(text);
  return Buffer.byteLength(line, 'utf8') <= MAX_REQUEST_BYTES ? line : makeLine('precompile failed');
}

/**
 * Join a run-scoped singleflight compile on the parent `cpu-pool` socket.
 * - First caller becomes the `leader` and keeps its socket open until `complete(outcome)` (or death).
 * - Concurrent callers subscribe as `follower`s holding 0 CPU tokens and 0 memory, receiving
 *   heartbeats until the terminal `result` arrives over the socket (or `withdrawn` aborts).
 * - Late callers after completion immediately receive the retained terminal `result`.
 */
export function joinCpuPoolFlight(
  parent: InheritedCpuPool,
  flightKey: string,
  task?: string,
  withdrawn?: AbortSignal,
  completeAckTimeoutMs: number = FLIGHT_COMPLETE_ACK_MS,
  onFollowerSubscribed?: () => void,
): Promise<FlightJoin> {
  if (parent.socket.length === 0 || parent.socket.includes('\0')) {
    return Promise.resolve({
      kind: 'refused',
      reason: `the parent CPU pool's endpoint ${JSON.stringify(parent.socket)} is not a socket path`,
    });
  }
  if (flightKey.length === 0 || flightKey.length > MAX_TASK_LENGTH) {
    return Promise.resolve({
      kind: 'refused',
      reason: `cpu-pool flight key must be 1..${MAX_TASK_LENGTH} characters, got ${flightKey.length}`,
    });
  }
  const key = flightKey;
  let resolve!: (join: FlightJoin) => void;
  const promise = new Promise<FlightJoin>((done) => {
    resolve = done;
  });
  let resolveClosed!: () => void;
  const closed = new Promise<void>((done) => {
    resolveClosed = done;
  });
  const wait = new CpuLeaseWait();
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: control-bounded connect/send and heartbeat-silence-bounded follower wait via armWait()
  const connection = connect(parent.socket);
  let state: 'connecting' | 'asked' | 'follower' | 'leader' | 'reader' | 'settled' = 'connecting';
  let buffered = '';
  let timer: NodeJS.Timeout | undefined;
  let settleComplete: ((ack: FlightCompleteAck) => void) | null = null;
  let pendingOutcomeStatus: 'succeeded' | 'failed' | null = null;
  let leaderCompleted = false;
  let shutdownReceived = false;
  let releasePromise: Promise<void> | null = null;

  const releaseArtifacts = (): Promise<void> => {
    releasePromise ??= new Promise<void>((done) => {
      if (connection.destroyed || !connection.writable) {
        done();
        return;
      }
      state = 'settled';
      let finished = false;
      const finish = (): void => {
        if (finished) return;
        finished = true;
        clearTimeout(releaseTimer);
        done();
      };
      const releaseTimer = setTimeout(() => {
        connection.destroy();
        finish();
      }, 2_000);
      releaseTimer.unref();
      connection.once('close', finish);
      const msg: ReleaseFlightRequest = {
        op: 'release-flight',
        version: CPU_POOL_PROTOCOL_VERSION,
        flightKey: key,
      };
      connection.end(`${JSON.stringify(msg)}\n`, () => {
        // Wait for server close or releaseTimer.
      });
    });
    return releasePromise;
  };

  const finishComplete = (ack: FlightCompleteAck): void => {
    const cb = settleComplete;
    settleComplete = null;
    cb?.(ack);
  };

  const settle = (outcome: FlightJoin, keepReaderOpen = false): void => {
    if (state === 'settled' || state === 'reader') return;
    state = keepReaderOpen ? 'reader' : 'settled';
    clearTimeout(timer);
    if (outcome.kind !== 'leader' && !keepReaderOpen) {
      connection.destroy();
    }
    resolve(outcome);
  };

  const armWait = (): void => {
    if (state === 'settled' || state === 'leader' || state === 'reader') return;
    clearTimeout(timer);
    timer = setTimeout(() => {
      wait.look();
      const failure = wait.expired();
      if (failure === null) {
        armWait();
        return;
      }
      const peer = failure.server === null ? parent.socket : `${parent.socket} (pid ${failure.server})`;
      settle({
        kind: 'refused',
        reason: `${failure.code}: cpu-pool flight: the endpoint ${peer} exceeded ${failure.boundMs} ms (waited ${failure.elapsedMs} ms; last progress: ${failure.last})`,
        wait: { ...failure, socket: parent.socket },
      });
    }, wait.remainingMs());
  };

  armWait();

  const onLine = (line: string): void => {
    if (state === 'settled' || state === 'reader') return;
    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch {
      if (state === 'leader') {
        finishComplete({
          ok: false,
          reason: `the cpu-pool flight endpoint ${parent.socket} sent invalid JSON on completion: ${line}`,
        });
        connection.destroy();
      } else {
        settle({ kind: 'refused', reason: `the cpu-pool flight endpoint ${parent.socket} sent invalid JSON: ${line}` });
      }
      return;
    }
    if (!isFlightReply(parsed)) {
      if (state === 'leader') {
        finishComplete({
          ok: false,
          reason: `the cpu-pool flight endpoint ${parent.socket} answered something unexpected on completion: ${line}`,
        });
        connection.destroy();
      } else {
        settle({
          kind: 'refused',
          reason: `the cpu-pool flight endpoint ${parent.socket} answered something unexpected: ${line}`,
        });
      }
      return;
    }
    if ('progress' in parsed) {
      if (state === 'leader') return;
      if (!wait.heartbeat(parsed.progress)) {
        settle({
          kind: 'refused',
          reason: `the cpu-pool flight endpoint ${parent.socket} sent non-advancing progress: ${line}`,
        });
      } else {
        armWait();
      }
      return;
    }
    if ('shutdown' in parsed) {
      shutdownReceived = true;
      if (state === 'leader') {
        if (settleComplete !== null) {
          finishComplete({
            ok: false,
            reason: `the cpu-pool flight endpoint ${parent.socket} shut down cleanly before completion ack`,
            shutdown: true,
          });
        }
        connection.end();
      } else {
        settle({ kind: 'shutdown' });
      }
      return;
    }
    if (!parsed.ok) {
      if (state === 'leader') {
        finishComplete({
          ok: false,
          reason: `the cpu-pool flight endpoint refused completion (${parsed.code}: ${parsed.error})`,
        });
        connection.destroy();
      } else {
        settle({ kind: 'refused', reason: `the cpu-pool flight endpoint refused (${parsed.code}: ${parsed.error})` });
      }
      return;
    }
    if (parsed.flight === 'recorded') {
      const keepReader = pendingOutcomeStatus === 'succeeded';
      if (keepReader) {
        state = 'reader';
      } else {
        connection.destroy();
      }
      finishComplete({ ok: true });
      return;
    }
    if (state === 'asked' && parsed.flight === 'leader') {
      state = 'leader';
      clearTimeout(timer);
      const flightDir = parsed.flightDir;
      const complete = async (outcome: FlightOutcome): Promise<FlightCompleteAck> => {
        if (leaderCompleted) {
          return { ok: false, reason: 'complete-flight was already sent for this leader' };
        }
        if (shutdownReceived) {
          // Orderly accounting shutdown (`05_gateway.md`): the pool ended cleanly while this
          // leader finished locally; report `{ ok: false, shutdown: true }` so strict ack tests see
          // no server recording while `precompileNativeTestOnce` keeps the local compile result.
          leaderCompleted = true;
          return {
            ok: false,
            reason: `the cpu-pool flight endpoint ${parent.socket} shut down cleanly before completion`,
            shutdown: true,
          };
        }
        if (connection.destroyed || !connection.writable) {
          leaderCompleted = true;
          return { ok: false, reason: `the cpu-pool flight socket at ${parent.socket} closed before completion` };
        }
        leaderCompleted = true;
        pendingOutcomeStatus = outcome.status;
        const encoded = encodeCompleteFlightLine(key, outcome);
        return await new Promise<FlightCompleteAck>((done) => {
          let ackTimer: NodeJS.Timeout | undefined;
          const finish = (ack: FlightCompleteAck): void => {
            clearTimeout(ackTimer);
            settleComplete = null;
            done(ack);
          };
          settleComplete = finish;
          ackTimer = setTimeout(() => {
            connection.destroy();
            finish({
              ok: false,
              reason: `cpu-pool flight completion at ${parent.socket} timed out after ${completeAckTimeoutMs}ms awaiting explicit recorded ack`,
            });
          }, completeAckTimeoutMs);
          ackTimer.unref();
          connection.write(encoded, (err) => {
            if (err) {
              connection.destroy();
              finish({ ok: false, reason: `failed to write complete-flight frame: ${err.message}` });
            }
          });
        });
      };
      resolve({
        kind: 'leader',
        flightDir,
        complete,
        releaseArtifacts,
        closed,
        isShutdown: () => shutdownReceived,
        abort: () => {
          leaderCompleted = true;
          finishComplete({ ok: false, reason: 'leader aborted flight before completion' });
          connection.destroy();
        },
      });
      return;
    }
    if (state === 'asked' && parsed.flight === 'follower') {
      state = 'follower';
      wait.queued(parsed.server);
      onFollowerSubscribed?.();
      armWait();
      return;
    }
    if ((state === 'asked' || state === 'follower') && parsed.flight === 'result') {
      const waited = state === 'follower';
      if (parsed.status === 'succeeded') {
        settle(
          {
            kind: 'result',
            outcome: { status: 'succeeded' },
            waited,
            flightDir: parsed.flightDir,
            releaseArtifacts,
          },
          true,
        );
      } else {
        settle({
          kind: 'result',
          outcome: { status: 'failed', exitCode: parsed.exitCode, error: parsed.error },
          waited,
        });
      }
      return;
    }
    settle({ kind: 'refused', reason: `the cpu-pool flight endpoint answered out of turn: ${line}` });
  };

  connection.on('connect', () => {
    state = 'asked';
    const req: JoinFlightRequest = {
      op: 'join-flight',
      version: CPU_POOL_PROTOCOL_VERSION,
      flightKey: key,
      ...(task === undefined ? {} : { task: task.slice(0, MAX_TASK_LENGTH) }),
    };
    connection.write(`${JSON.stringify(req)}\n`, () => {
      wait.sent();
      armWait();
    });
  });

  connection.on('data', (chunk: Buffer) => {
    buffered += chunk.toString('utf8');
    for (let nl = buffered.indexOf('\n'); nl !== -1; nl = buffered.indexOf('\n')) {
      const line = buffered.slice(0, nl);
      buffered = buffered.slice(nl + 1);
      onLine(line);
    }
  });

  connection.on('error', (error) => {
    if (state === 'connecting') {
      settle({ kind: 'absent', reason: `nothing answers for cpu-pool flight at ${parent.socket} (${error.message})` });
    } else if (state === 'leader') {
      finishComplete({ ok: false, reason: `the cpu-pool flight socket errored before ack: ${error.message}` });
    } else if (state !== 'reader') {
      settle({ kind: 'refused', reason: error.message });
    }
  });

  connection.on('close', () => {
    resolveClosed();
    finishComplete({
      ok: false,
      reason: `the cpu-pool flight connection at ${parent.socket} closed before recording completion`,
    });
    if (state !== 'leader' && state !== 'reader' && state !== 'settled') {
      settle({
        kind: 'refused',
        reason: `the cpu-pool flight connection at ${parent.socket} closed before completing`,
      });
    }
  });

  if (withdrawn !== undefined) {
    const onAbort = (): void => {
      if (state !== 'leader' && state !== 'reader' && state !== 'settled') {
        settle({ kind: 'refused', reason: 'the cpu-pool flight wait was cancelled' });
      }
    };
    if (withdrawn.aborted) onAbort();
    else withdrawn.addEventListener('abort', onAbort, { once: true });
  }

  return promise;
}

/**
 * One token of `parent` asked for one test case of a leaf that holds a grant of it, named `task` in the request.
 */
export function lendParentToken(parent: InheritedCpuPool, task: string, left: number): CaseCore {
  const withdrawn = new AbortController();
  const lease = holdLease(
    parent.socket,
    {
      op: 'cpu-pool',
      version: CPU_POOL_PROTOCOL_VERSION,
      want: 1,
      lend: true,
      left: Math.max(0, Math.round(left)),
      task: task.slice(0, MAX_TASK_LENGTH),
    },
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

const MAX_TASK_LENGTH = 256;
const describe = (error: unknown): string => (error instanceof Error ? error.message : String(error));

function writeTokens(fd: number, count: number): void {
  if (count === 0) {
    return;
  }
  const written = writeSync(fd, Buffer.alloc(count, TOKEN));
  if (written !== count) {
    throw new Error(`it took ${written} of ${count} token bytes`);
  }
}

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

interface BunFileStreams {
  file(fd: number): { stream(): ReadableStream<Uint8Array> };
}

function isBunFileStreams(runtime: unknown): runtime is BunFileStreams {
  return typeof runtime === 'object' && runtime !== null && 'file' in runtime && typeof runtime.file === 'function';
}

const bunRuntime: unknown = Reflect.get(globalThis, 'Bun');
const bunFiles: BunFileStreams | null = isBunFileStreams(bunRuntime) ? bunRuntime : null;

interface FifoWatch {
  stop(): void;
}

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
  return { ok: true, watch: { stop: () => reader.destroy() } };
}

function parseWireMemory(request: CpuPoolRequest): { ok: true; memory: MemoryModel } | { ok: false; error: string } {
  const version = request.version ?? 1;
  if (version !== 1 && version !== CPU_POOL_PROTOCOL_VERSION) {
    return {
      ok: false,
      error: `unsupported cpu-pool protocol version ${version}; supported versions are 1 and ${CPU_POOL_PROTOCOL_VERSION}`,
    };
  }
  if (version === 1) {
    if (request.floorKiB !== undefined || request.lockIds !== undefined || typeof request.memory === 'object') {
      return {
        ok: false,
        error: `cpu-pool protocol v1 does not allow tagged memory, floorKiB, or lockIds; use version ${CPU_POOL_PROTOCOL_VERSION}`,
      };
    }
    const bytes = request.memory ?? 0;
    const model =
      request.parallelism !== undefined ? proportionalMemory(bytes, request.parallelism) : flatMemory(bytes);
    return { ok: true, memory: model };
  }
  // Protocol v2
  if (request.parallelism !== undefined || typeof request.memory === 'number') {
    return {
      ok: false,
      error: `cpu-pool protocol v${CPU_POOL_PROTOCOL_VERSION} requires tagged memory ({kind:'flat'|'proportional'|'affine'}) without legacy parallelism`,
    };
  }
  if (request.memory === undefined) {
    return { ok: true, memory: flatMemory(0) };
  }
  return { ok: true, memory: request.memory };
}

/**
 * Make a pool of `tokens` that lives while `closed` does: when `closed` resolves the pool refuses
 * grants, ends its child connections, drains its jobserver fifo and removes its directory. A run's own
 * pool charges its grants against `memory` and says each grant with what the run's bound holds live
 * (`liveUsage`); a sub-pool charges none (null).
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
  let scratch = Buffer.allocUnsafe(capacity);
  let slotLent = false;
  let heldMemory = 0;
  let baselineMemory = 0;
  let holders = 0;
  let aloneHolder = false;
  let oversizedHolder = false;
  let heldTokens = 0;
  let starvedHolders = 0;
  let partialGrants = 0;
  let lentGrants = 0;
  let nextWaiterId = 1;
  let heldGrants: HeldGrant[] = [];
  const heldLocks = new Set<string>();
  const flights = new Map<string, FlightState>();
  const idle = new IdleBesideStarved(lending.now());
  let settle: NodeJS.Timeout | undefined;
  let watch: FifoWatch | undefined;
  let listening = false;
  let shut: Promise<CloseOutcome> | undefined;
  const failures: string[] = [];
  const queue: Waiter[] = [];
  const children = new Map<Socket, Child>();
  const ownerGrants = new Map<string, Extract<Phase, { kind: 'holding' }>>();
  const taintedLocks = new Map<string, string>();
  const activeRetirements = new Map<Extract<Phase, { kind: 'holding' }>, () => void>();
  const pendingRetirements = new Set<Promise<void>>();
  // Pool-owned flight storage root inside `directory` (never trusting client-supplied paths).
  const flightsRoot = join(directory, 'flights');
  const pendingFlightCleanups = new Set<Promise<void>>();
  // Singleflight & shutdown lifecycle governed by the Bend2-proven `singleflight_drain` kernel.
  let poolLifecycle: PoolLifecycleState = {
    $: 'PoolLifecycleState',
    closing: false,
    runningFlights: 0,
    activeReaders: 0,
  };
  const flightDrainWaiters: (() => void)[] = [];
  const notifyFlightDrained = (): void => {
    if (!pool_can_delete_dir(poolLifecycle)) return;
    while (flightDrainWaiters.length > 0) {
      flightDrainWaiters.shift()?.();
    }
  };
  const allocateFlightDir = (flightKey: string): string => {
    const digest = createHash('sha256').update(flightKey).digest('hex').slice(0, 32);
    const dir = join(flightsRoot, digest);
    mkdirSync(dir, { recursive: true });
    return dir;
  };
  const findTaintedLock = (lockIds: readonly string[]): { readonly lock: string; readonly reason: string } | null => {
    for (const lock of lockIds) {
      const reason = taintedLocks.get(lock);
      if (reason !== undefined) {
        return { lock, reason };
      }
    }
    return null;
  };
  const settleRetirement = (holder: Extract<Phase, { kind: 'holding' }>): void => {
    const done = activeRetirements.get(holder);
    holder.awaitingGuardRetire = false;
    holder.retireDone = undefined;
    if (done === undefined) return;
    activeRetirements.delete(holder);
    done();
  };
  const taintPhaseLocks = (phase: Extract<Phase, { kind: 'holding' }>, reason: string): void => {
    phase.tainted = true;
    phase.retirementFailed ??= reason;
    for (const lock of phase.lockIds) {
      taintedLocks.set(lock, reason);
      heldLocks.add(lock);
    }
    process.stderr.write(
      `bounded-exec: the CPU pool at ${socketPath} tainted locks [${phase.lockIds.join(', ')}] after unverified retirement: ${reason}\n`,
    );
    // Immediately refuse every queued waiter whose lock set intersects a tainted lock so no waiter
    // hangs forever waiting for a lock that cannot be released safely.
    for (let at = queue.length - 1; at >= 0; at -= 1) {
      const waiter = queue[at];
      if (waiter === undefined) continue;
      const tainted = findTaintedLock(waiter.lockIds);
      if (tainted === null) continue;
      queue.splice(at, 1);
      waiter.child.phase = { kind: 'done' };
      const reply = frame({
        ok: false,
        code: 'lock-tainted',
        error: `lock ${tainted.lock} is tainted after unverified retirement: ${tainted.reason}`,
      });
      if (waiter.child.socket.writable) waiter.child.socket.end(reply);
      else waiter.child.socket.destroy();
    }
  };
  const releaseHoldingPhase = (phase: Extract<Phase, { kind: 'holding' }>): void => {
    if (phase.ownerToken !== null) {
      ownerGrants.delete(phase.ownerToken);
    }
    // Release-once accounting via the Bend2-proven `release_holder` kernel.
    const released = releaseHeldGrant(phase.id, 0, heldMemory, heldGrants);
    if (released.released) {
      heldGrants = [...released.holders];
      heldMemory = released.held;
      if (phase.slot) slotLent = false;
      holders -= 1;
      heldTokens -= phase.tokens;
      if (phase.starved) starvedHolders -= 1;
      for (const lock of phase.lockIds) {
        if (!taintedLocks.has(lock)) {
          heldLocks.delete(lock);
        }
      }
      if (phase.alone) aloneHolder = false;
      if (phase.oversized) oversizedHolder = false;
      if (!poolLifecycle.closing && !phase.lend && lending.settleMs > 0) {
        clearTimeout(settle);
        settle = setTimeout(() => {
          settle = undefined;
          drain(0);
        }, lending.settleMs);
        settle.unref();
      }
      if (!poolLifecycle.closing) returnTokens(phase.bytes);
    }
  };
  let progress = 0;
  const heartbeat = setInterval(() => {
    progress += 1;
    if (syncCapacity()) {
      drain(0);
    }
    const beat = frame({ ok: true, progress });
    for (const { child } of queue) {
      if (child.socket.writable) child.socket.write(beat);
    }
    for (const flight of flights.values()) {
      if (flight.kind === 'running') {
        for (const follower of flight.followers) {
          if (follower.socket.writable) follower.socket.write(beat);
        }
      }
    }
  }, HEARTBEAT_MS);
  let resolveStarted!: (failure: Error | null) => void;
  const started = new Promise<Error | null>((done) => {
    resolveStarted = done;
  });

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

  const syncCapacity = (): boolean => {
    if (poolLifecycle.closing || refreshCapacity === undefined) return false;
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

  const finishFlight = (flightKey: string, result: FlightOutcome, completingLeader?: Child): void => {
    const existing = flights.get(flightKey);
    if (existing === undefined || existing.kind === 'done') return;
    flights.set(flightKey, { kind: 'done', flightDir: existing.flightDir, result });
    const reply: CpuPoolReply =
      result.status === 'succeeded'
        ? { ok: true, flight: 'result', status: 'succeeded', flightDir: existing.flightDir }
        : { ok: true, flight: 'result', status: 'failed', exitCode: result.exitCode, error: result.error };
    const encoded = frame(reply);
    let followerReaders = 0;
    for (const follower of existing.followers) {
      if (result.status === 'succeeded' && follower.socket.writable) {
        // Transition every live follower to an explicit `flight-reader` lease; `flight_complete_step`
        // atomically transfers `runningFlights -> activeReaders` so `pool_can_delete_dir` stays false!
        follower.phase = { kind: 'flight-reader', flightKey };
        followerReaders += 1;
        follower.socket.write(encoded);
      } else {
        follower.phase = { kind: 'done' };
        if (follower.socket.writable) follower.socket.end(encoded);
        else follower.socket.destroy();
      }
    }
    existing.followers.clear();
    if (result.status === 'succeeded') {
      const leaderIsReader = completingLeader !== undefined && completingLeader.socket.writable;
      if (leaderIsReader) {
        completingLeader.phase = { kind: 'flight-reader', flightKey };
        completingLeader.socket.write(frame({ ok: true, flight: 'recorded' }));
      } else if (completingLeader !== undefined) {
        completingLeader.phase = { kind: 'done' };
        completingLeader.socket.destroy();
      }
      poolLifecycle = flight_complete_step(poolLifecycle, true, followerReaders);
      if (!leaderIsReader) {
        poolLifecycle = flight_release_reader_step(poolLifecycle);
      }
    } else {
      if (completingLeader !== undefined) {
        completingLeader.phase = { kind: 'done' };
        if (completingLeader.socket.writable) completingLeader.socket.end(frame({ ok: true, flight: 'recorded' }));
        else completingLeader.socket.destroy();
      }
      const cleanup = rm(existing.flightDir, { recursive: true, force: true })
        .catch((error) => {
          failures.push(`failed flight directory ${existing.flightDir} was not removed: ${describe(error)}`);
        })
        .finally(() => {
          pendingFlightCleanups.delete(cleanup);
        });
      pendingFlightCleanups.add(cleanup);
      poolLifecycle = flight_complete_step(poolLifecycle, false, 0);
    }
    notifyFlightDrained();
  };

  function drain(arrived: number): void {
    if (poolLifecycle.closing) {
      stopWatching();
      return;
    }
    if (queue.length > 0) {
      syncCapacity();
    }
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
    let liveReading: LiveUsageReading | null = null;
    let memoryLedger: { readonly capacity: number; readonly held: number } | null = null;
    if (memory !== null) {
      // Whole-host `/proc/meminfo MemTotal` omits kernel slab, page tables, and active file pages
      // from `anon + shmem`, so reserve 10% headroom alongside live anon+shmem overhead.
      const hostReserve = memory.source === '/proc/meminfo MemTotal' ? Math.floor(memory.bytes / 10) : 0;
      let overhead = baselineMemory;
      if (queue.length > 0) {
        liveReading = liveUsage(memory.source);
        if (liveReading.ok) {
          const liveBytes = liveReading.usage.anon + liveReading.usage.shmem;
          if (holders === 0) {
            baselineMemory = liveBytes;
          }
          const unchargedLive = Math.max(0, liveBytes - heldMemory);
          overhead = Math.max(baselineMemory, unchargedLive);
        }
      }
      memoryLedger = {
        capacity: Math.max(0, memory.bytes - hostReserve - overhead),
        held: heldMemory,
      };
    }
    const admission = admit(
      queue,
      inHand + (slotLent ? 0 : 1),
      memoryLedger,
      { holders, alone: aloneHolder || oversizedHolder, locks: heldLocks },
      settle === undefined,
    );
    // CRITICAL: remove granted entries by request ID (never by prefix splice), so lock-blocked
    // waiters remain queued at 0 CPU / 0 RAM while runnable disjoint peers behind them proceed.
    if (admission.grants.length > 0) {
      const grantedIds = new Set(admission.grants.map((grant) => grant.request.id));
      for (let at = queue.length - 1; at >= 0; at -= 1) {
        const entry = queue[at];
        if (entry !== undefined && grantedIds.has(entry.id)) {
          queue.splice(at, 1);
        }
      }
    }
    for (const { request, tokens: granted, charge, oversized } of admission.grants) {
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
      if (oversized) oversizedHolder = true;
      for (const lock of request.lockIds) {
        heldLocks.add(lock);
      }
      heldGrants.push({
        id: request.id,
        tokens: granted,
        charge,
        exclusive: request.alone === true || oversized,
      });
      const ownerToken = request.lockIds.length > 0 ? randomBytes(16).toString('hex') : null;
      const holdingPhase: Extract<Phase, { kind: 'holding' }> = {
        kind: 'holding',
        id: request.id,
        bytes,
        slot,
        memory: charge,
        alone: request.alone === true,
        oversized,
        tokens: granted,
        starved,
        lend: request.lend === true,
        lockIds: request.lockIds,
        ownerToken,
        ownerGuard: null,
        ownerAttached: false,
        ownerGuardLost: false,
        ownerRetired: false,
        tainted: false,
        retirementFailed: null,
        awaitingGuardRetire: false,
      };
      if (ownerToken !== null) {
        ownerGrants.set(ownerToken, holdingPhase);
      }
      request.child.phase = holdingPhase;
      request.child.socket.write(
        frame(
          memory === null
            ? { ok: true, lease: 'granted', tokens: granted, ...(ownerToken === null ? {} : { ownerToken }) }
            : oversized
              ? {
                  ok: true,
                  lease: 'granted',
                  tokens: granted,
                  charged: charge,
                  oversized: { memory: memory.bytes },
                  ...(ownerToken === null ? {} : { ownerToken }),
                }
              : {
                  ok: true,
                  lease: 'granted',
                  tokens: granted,
                  charged: charge,
                  ...(ownerToken === null ? {} : { ownerToken }),
                },
        ),
      );

      if (memory !== null && request.lend !== true) {
        const live = liveReading ?? liveUsage(memory.source);
        const held = live.ok
          ? `${live.usage.anon + live.usage.shmem} bytes (anon ${live.usage.anon}, shmem ${live.usage.shmem}, ${live.usage.source})`
          : `unread (${live.reason})`;
        process.stderr.write(
          `bounded-exec: the CPU pool at ${socketPath} granted ${request.task ?? 'a leaf'} ${granted} of ${request.want} tokens charged ${charge} bytes: holders charged ${heldMemory} of ${memory.bytes} bytes, live anon+shmem ${held}\n`,
        );
      }
    }
    if (admission.needsCpu && heldTokens < capacity) {
      watchForTokens();
    } else {
      stopWatching();
    }
    returnTokens(inHand);
    idle.observe(lending.now(), Math.max(0, capacity - heldTokens), starvedHolders > 0 || queue.at(-1)?.lend === true);
  }

  const refuse = (child: Child, error: string): void => {
    const phase = child.phase;
    // NEVER overwrite an active `holding` phase to `done`: destroy the socket so the SINGLE `close`
    // handler consumes `holding` once and releases CPU tokens, charged memory, and locks cleanly.
    if (phase.kind === 'holding') {
      child.socket.destroy();
      return;
    }
    child.phase = { kind: 'done' };
    // Never strand waiting followers if an active flight leader sends a malformed/oversized/mismatched frame.
    switch (phase.kind) {
      case 'flight-leader': {
        const flight = flights.get(phase.flightKey);
        if (flight?.kind === 'running' && flight.leader === child) {
          finishFlight(phase.flightKey, {
            status: 'failed',
            exitCode: 1,
            error: `precompile leader protocol error: ${error}`,
          });
        }
        break;
      }
      case 'flight-follower': {
        const flight = flights.get(phase.flightKey);
        if (flight?.kind === 'running') {
          flight.followers.delete(child);
        }
        break;
      }
      case 'flight-reader': {
        poolLifecycle = flight_release_reader_step(poolLifecycle);
        notifyFlightDrained();
        break;
      }
      case 'owner-guard': {
        const holder = phase.holderPhase;
        if (holder.ownerGuard === child.socket) {
          holder.ownerGuard = null;
        }
        if (!holder.ownerRetired && !poolLifecycle.closing) {
          holder.ownerGuardLost = true;
          taintPhaseLocks(holder, `owner guard protocol error: ${error}`);
        }
        if (holder.awaitingGuardRetire && !holder.ownerRetired) {
          releaseHoldingPhase(holder);
          settleRetirement(holder);
          if (!poolLifecycle.closing) drain(0);
        }
        break;
      }
      case 'reading':
      case 'queued':
      case 'done':
        break;
    }
    child.socket.end(frame({ ok: false, code: 'invalid-request', error }));
  };

  const serve = (socket: Socket): void => {
    if (poolLifecycle.closing) {
      socket.destroy();
      return;
    }
    const child: Child = { socket, phase: { kind: 'reading' } };
    children.set(socket, child);
    socket.on('error', () => socket.destroy());
    socket.on('close', () => {
      children.delete(socket);
      const phase = child.phase;
      child.phase = { kind: 'done' };
      switch (phase.kind) {
        case 'reading':
        case 'done':
          break;
        case 'queued': {
          const at = queue.findIndex((waiter) => waiter.id === phase.id);
          if (at !== -1) {
            queue.splice(at, 1);
          }
          break;
        }
        case 'holding': {
          // Immediately invalidate `ownerToken` so any racing guard that has not yet attached is refused before spawn!
          if (phase.ownerToken !== null) {
            ownerGrants.delete(phase.ownerToken);
          }
          // Clean pool accounting shutdown (`closing === true`) ends accounting, NEVER work (`05_gateway.md`).
          if (poolLifecycle.closing) {
            releaseHoldingPhase(phase);
            break;
          }
          // Unexpected holder death (or protocol violation) while an attached surviving parent guard
          // still owns a live compiler subtree: keep locks/tokens/memory held until the guard confirms retirement!
          if (phase.ownerAttached && !phase.ownerRetired && !phase.tainted) {
            if (phase.ownerGuard !== null && phase.ownerGuard.writable) {
              phase.awaitingGuardRetire = true;
              const retiredPromise = new Promise<void>((done) => {
                phase.retireDone = done;
                activeRetirements.set(phase, done);
              });
              pendingRetirements.add(retiredPromise);
              void retiredPromise.finally(() => pendingRetirements.delete(retiredPromise));
              phase.ownerGuard.write(frame({ op: 'retire' }));
              return;
            }
            // Guard vanished without confirming retirement while holder never sent `clear-owner`:
            // taint locks so no conflicting Cargo build can race unretired survivors!
            taintPhaseLocks(phase, 'owner guard disconnected without confirming retirement');
          }
          releaseHoldingPhase(phase);
          break;
        }
        case 'owner-guard': {
          const holder = phase.holderPhase;
          if (holder.ownerGuard === socket) {
            holder.ownerGuard = null;
          }
          if (!holder.ownerRetired && !poolLifecycle.closing) {
            // Attached guard disconnected before affirmatively confirming `owner-retired: ok`
            // (e.g. waiter force-killed while outside-group descendants could survive): taint
            // immediately and keep `ownerGuardLost = true` so `clear-owner` MUST fail closed.
            holder.ownerGuardLost = true;
            taintPhaseLocks(holder, 'owner guard disconnected before confirming retirement');
          }
          if (holder.awaitingGuardRetire && !holder.ownerRetired) {
            releaseHoldingPhase(holder);
            settleRetirement(holder);
            if (!poolLifecycle.closing) drain(0);
          }
          break;
        }
        case 'flight-leader': {
          const flight = flights.get(phase.flightKey);
          if (flight?.kind === 'running' && flight.leader === child) {
            finishFlight(phase.flightKey, {
              status: 'failed',
              exitCode: 1,
              error: 'precompile leader disconnected before completing',
            });
          }
          break;
        }
        case 'flight-follower': {
          const flight = flights.get(phase.flightKey);
          if (flight?.kind === 'running') {
            flight.followers.delete(child);
          }
          break;
        }
        case 'flight-reader': {
          poolLifecycle = flight_release_reader_step(poolLifecycle);
          notifyFlightDrained();
          break;
        }
      }
      drain(0);
    });
    let buffered: Buffer = EMPTY;
    const rejectRequest = (error: string): void => {
      buffered = EMPTY;
      if (child.phase.kind === 'holding') {
        socket.destroy();
        return;
      }
      refuse(child, error);
    };
    socket.on('data', (chunk: Buffer) => {
      if (child.phase.kind === 'done') return;
      if (
        child.phase.kind !== 'reading' &&
        child.phase.kind !== 'flight-leader' &&
        child.phase.kind !== 'flight-reader' &&
        child.phase.kind !== 'holding' &&
        child.phase.kind !== 'owner-guard'
      ) {
        socket.destroy();
        return;
      }
      if (buffered.length + chunk.length > MAX_REQUEST_BYTES + 1) {
        rejectRequest(TOO_LONG);
        return;
      }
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
        rejectRequest('a connection makes one request at a time; this one sent more');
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

      // Follow-up control frame on an active `holding` grant: only `clear-owner` or `taint-locks`
      // is allowed; any other second request destroys the connection and returns its tokens.
      if (child.phase.kind === 'holding') {
        if (isClearOwnerRequest(parsed) && parsed.version === CPU_POOL_PROTOCOL_VERSION) {
          // Enforce the Bend2-proven `decide_lock_retirement` law: an attached owner guard MUST
          // have affirmatively acknowledged retirement (`ownerRetired && !ownerGuardLost`) and
          // recorded no observation gap before `clear-owner` may succeed.
          const guardAcknowledged =
            !child.phase.ownerAttached || (child.phase.ownerRetired && !child.phase.ownerGuardLost);
          const observationGap = child.phase.tainted || child.phase.retirementFailed !== null;
          const verdict = decide_lock_retirement(0, 0, observationGap, false, guardAcknowledged);
          if (verdict.$ === 'TaintLocks') {
            const reason =
              child.phase.retirementFailed ??
              (child.phase.ownerGuardLost
                ? 'owner guard disconnected before confirming retirement'
                : !guardAcknowledged
                  ? 'owner guard has not confirmed retirement'
                  : 'locks are tainted after unverified retirement');
            if (!child.phase.tainted) {
              taintPhaseLocks(child.phase, reason);
            }
            socket.write(
              frame({
                ok: false,
                code: 'lock-tainted',
                error: reason,
              }),
            );
            return;
          }
          child.phase.ownerRetired = true;
          socket.write(frame({ ok: true, owner: 'cleared' }));
          return;
        }
        if (isTaintLocksRequest(parsed) && parsed.version === CPU_POOL_PROTOCOL_VERSION) {
          taintPhaseLocks(child.phase, parsed.reason);
          socket.write(frame({ ok: true, owner: 'tainted' }));
          return;
        }
        socket.destroy();
        return;
      }

      // Confirmation frame from an attached surviving parent guard (`peak-waiter`).
      if (child.phase.kind === 'owner-guard') {
        const holder = child.phase.holderPhase;
        if (!isOwnerRetiredRequest(parsed) || parsed.version !== CPU_POOL_PROTOCOL_VERSION) {
          socket.destroy();
          return;
        }
        if (holder.ownerGuard === socket) {
          holder.ownerGuard = null;
        }
        if (parsed.ok) {
          holder.ownerRetired = true;
          socket.end(frame({ ok: true, owner: 'retired' }));
        } else {
          taintPhaseLocks(holder, parsed.detail ?? 'owner guard reported surviving descendants');
          socket.end(frame({ ok: true, owner: 'tainted' }));
        }
        if (holder.awaitingGuardRetire) {
          releaseHoldingPhase(holder);
          settleRetirement(holder);
          if (!poolLifecycle.closing) drain(0);
        }
        child.phase = { kind: 'done' };
        return;
      }

      // Explicit reader release frame after a consumer finishes materializing flight artifacts.
      if (child.phase.kind === 'flight-reader') {
        if (!isReleaseFlightRequest(parsed)) {
          refuse(child, 'a flight reader releases with {"op":"release-flight","version":2,"flightKey":...}');
          return;
        }
        if (parsed.version !== CPU_POOL_PROTOCOL_VERSION) {
          refuse(child, `unsupported cpu-pool flight protocol version ${parsed.version}`);
          return;
        }
        if (parsed.flightKey !== child.phase.flightKey) {
          refuse(child, `release-flight key ${parsed.flightKey} does not match ${child.phase.flightKey}`);
          return;
        }
        child.phase = { kind: 'done' };
        poolLifecycle = flight_release_reader_step(poolLifecycle);
        socket.end(frame({ ok: true, flight: 'released' }));
        notifyFlightDrained();
        return;
      }

      // Second line from an active singleflight leader: `complete-flight`.
      if (child.phase.kind === 'flight-leader') {
        if (!isCompleteFlightRequest(parsed)) {
          refuse(
            child,
            'a singleflight leader completes with {"op":"complete-flight","version":2,"flightKey":...,"status":"succeeded"|"failed"}',
          );
          return;
        }
        if (parsed.version !== CPU_POOL_PROTOCOL_VERSION) {
          refuse(child, `unsupported cpu-pool flight protocol version ${parsed.version}`);
          return;
        }
        if (parsed.flightKey !== child.phase.flightKey) {
          refuse(child, `complete-flight key ${parsed.flightKey} does not match ${child.phase.flightKey}`);
          return;
        }
        const failedExitCode = parsed.exitCode !== undefined && parsed.exitCode !== 0 ? parsed.exitCode : 1;
        const outcome: FlightOutcome =
          parsed.status === 'succeeded'
            ? { status: 'succeeded' }
            : { status: 'failed', exitCode: failedExitCode, error: parsed.error ?? 'precompile failed' };
        finishFlight(parsed.flightKey, outcome, child);
        return;
      }

      // Initial line: `attach-owner`, `join-flight`, or `cpu-pool`.
      if (isAttachOwnerRequest(parsed)) {
        if (parsed.version !== CPU_POOL_PROTOCOL_VERSION) {
          refuse(
            child,
            `unsupported cpu-pool owner protocol version ${parsed.version}; expected ${CPU_POOL_PROTOCOL_VERSION}`,
          );
          return;
        }
        const holder = ownerGrants.get(parsed.ownerToken);
        if (holder === undefined || holder.ownerAttached || poolLifecycle.closing) {
          refuse(child, 'owner grant is no longer active or already attached');
          return;
        }
        holder.ownerAttached = true;
        holder.ownerGuard = socket;
        child.phase = { kind: 'owner-guard', holderPhase: holder };
        socket.write(frame({ ok: true, owner: 'attached' }));
        return;
      }

      if (isJoinFlightRequest(parsed)) {
        if (parsed.version !== CPU_POOL_PROTOCOL_VERSION) {
          refuse(
            child,
            `unsupported cpu-pool flight protocol version ${parsed.version}; expected ${CPU_POOL_PROTOCOL_VERSION}`,
          );
          return;
        }
        const existing = flights.get(parsed.flightKey);
        const phase: FlightPhase =
          existing === undefined
            ? { $: 'FlightAbsent' }
            : existing.kind === 'running'
              ? { $: 'FlightRunning' }
              : existing.result.status === 'succeeded'
                ? { $: 'FlightSucceeded' }
                : { $: 'FlightFailed' };
        const joined = flight_join_step(poolLifecycle, phase);
        switch (joined.action.$) {
          case 'JoinRejectClosing': {
            poolLifecycle = joined.state;
            refuse(child, 'cpu-pool is shutting down');
            return;
          }
          case 'JoinAsLeader': {
            let flightDir: string;
            try {
              flightDir = allocateFlightDir(parsed.flightKey);
            } catch (error) {
              refuse(child, `could not allocate pool-owned flight directory: ${describe(error)}`);
              return;
            }
            poolLifecycle = joined.state;
            flights.set(parsed.flightKey, { kind: 'running', flightDir, leader: child, followers: new Set() });
            child.phase = { kind: 'flight-leader', flightKey: parsed.flightKey };
            socket.write(frame({ ok: true, flight: 'leader', server: process.pid, flightDir }));
            return;
          }
          case 'JoinAsFollower': {
            if (existing?.kind !== 'running') return;
            poolLifecycle = joined.state;
            existing.followers.add(child);
            child.phase = { kind: 'flight-follower', flightKey: parsed.flightKey };
            socket.write(frame({ ok: true, flight: 'follower', server: process.pid }));
            return;
          }
          case 'JoinCacheHitReader': {
            if (existing?.kind !== 'done') return;
            poolLifecycle = joined.state;
            child.phase = { kind: 'flight-reader', flightKey: parsed.flightKey };
            socket.write(frame({ ok: true, flight: 'result', status: 'succeeded', flightDir: existing.flightDir }));
            return;
          }
          case 'JoinCacheHitFailed': {
            if (existing?.kind !== 'done' || existing.result.status !== 'failed') return;
            poolLifecycle = joined.state;
            child.phase = { kind: 'done' };
            socket.end(
              frame({
                ok: true,
                flight: 'result',
                status: 'failed',
                exitCode: existing.result.exitCode,
                error: existing.result.error,
              }),
            );
            return;
          }
        }
      }

      if (!isCpuPoolRequest(parsed)) {
        refuse(
          child,
          'a request is {"op":"cpu-pool","version"?:2,"want":<tokens >= 1>,"memory"?:<tagged model or bytes>,"floorKiB"?:<KiB>,"lockIds"?:<string[]>}',
        );
        return;
      }
      const parsedMemory = parseWireMemory(parsed);
      if (!parsedMemory.ok) {
        refuse(child, parsedMemory.error);
        return;
      }
      if (
        parsed.lend === true &&
        (parsed.want !== 1 ||
          parsed.memory !== undefined ||
          parsed.floorKiB !== undefined ||
          (parsed.lockIds !== undefined && parsed.lockIds.length > 0) ||
          parsed.alone === true)
      ) {
        refuse(
          child,
          'a lent request is one token for one test case: {"op":"cpu-pool","want":1,"lend":true,"task"?:<its case>}',
        );
        return;
      }
      if (parsed.floorKiB !== undefined && parsed.floorKiB > MAX_WIRE_FLOOR_KIB) {
        refuse(
          child,
          `floorKiB ${parsed.floorKiB} exceeds maximum representable byte floor (${MAX_WIRE_FLOOR_KIB} KiB)`,
        );
        return;
      }
      const id = nextWaiterId;
      nextWaiterId += 1;
      const lockIds =
        parsed.lockIds !== undefined && parsed.lockIds.length > 0 ? [...new Set(parsed.lockIds)].sort() : [];
      const tainted = findTaintedLock(lockIds);
      if (tainted !== null) {
        child.phase = { kind: 'done' };
        socket.end(
          frame({
            ok: false,
            code: 'lock-tainted',
            error: `lock ${tainted.lock} is tainted after unverified retirement: ${tainted.reason}`,
          }),
        );
        return;
      }
      child.phase = { kind: 'queued', id };
      const waiter: Waiter = {
        id,
        child,
        want: parsed.want,
        memory: parsedMemory.memory,
        floor: parsed.floorKiB !== undefined && parsed.floorKiB > 0 ? parsed.floorKiB * KIB : undefined,
        lockIds,
        task: parsed.task,
        alone: parsed.alone,
        lend: parsed.lend,
        left: parsed.left,
        gated: parsed.gated,
      };
      queue.splice(place(queue, waiter), 0, waiter);
      socket.write(frame({ ok: true, lease: 'queued', server: process.pid }));
      drain(0);
    });
  };

  const server: Server = createServer(serve);

  const closeSocketNow = (): Promise<void> | null => {
    if (!listening) return null;
    listening = false;
    // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: resolves as soon as all already-accepted sockets close at the end of drain below
    const closed = new Promise<void>((done) => {
      server.close((error) => {
        if (error) {
          failures.push(`its socket did not close: ${error.message}`);
        }
        done();
      });
    });
    try {
      rmSync(socketPath, { force: true });
    } catch {
      // Unlink races during shutdown are non-fatal; server.close() already stopped accepting.
    }
    return closed;
  };

  const shutdown = (): Promise<CloseOutcome> => {
    shut ??= (async (): Promise<CloseOutcome> => {
      // Stop admitting new connections/grants while draining any active in-flight compilations to
      // their single terminal result (`specs/cowshed/05_gateway.md:2881-2889`).
      poolLifecycle = pool_begin_shutdown(poolLifecycle);
      clearTimeout(settle);
      idle.observe(lending.now(), 0, false);
      stopWatching();
      // Stop accepting new connections synchronously before yielding on `await started` when the
      // listener is already bound, so an immediate post-`close()` caller observes pool absence
      // (`ENOENT`) cleanly rather than an accept-then-refuse shutting-down error (`05_gateway.md`).
      let serverClosed = closeSocketNow();
      await started;
      if (serverClosed === null) {
        serverClosed = closeSocketNow();
      }
      // Settle every in-flight retirement deterministically on shutdown so shutdown NEVER hangs.
      for (const holder of [...activeRetirements.keys()]) {
        releaseHoldingPhase(holder);
        settleRetirement(holder);
      }
      // Announce orderly accounting shutdown to active CPU grant holders (`05_gateway.md`),
      // destroy idle/queued sockets, and KEEP active `flight-leader`, `flight-follower`, and
      // `flight-reader` sockets open until every running flight delivers its single terminal result
      // AND every admitted reader finishes materializing from pool-owned `flightsRoot`!
      const shutdownNotice = frame({ ok: true, shutdown: true });
      for (const [socket, child] of children) {
        if (child.phase.kind === 'holding' && socket.writable) {
          socket.end(shutdownNotice);
          const destroyFallback = setTimeout(() => {
            if (!socket.destroyed) socket.destroy();
          }, 25);
          destroyFallback.unref();
        } else if (
          child.phase.kind === 'flight-leader' ||
          child.phase.kind === 'flight-follower' ||
          child.phase.kind === 'flight-reader'
        ) {
          // Keep open while active flights drain and readers materialize artifacts.
        } else {
          socket.destroy();
        }
      }
      if (!pool_can_delete_dir(poolLifecycle)) {
        // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: active flights and artifact readers end when callers complete/release or their sockets close on process exit
        await new Promise<void>((done) => {
          flightDrainWaiters.push(done);
        });
      }
      clearInterval(heartbeat);
      flights.clear();
      for (const [socket] of children) {
        if (!socket.destroyed) socket.destroy();
      }
      if (pendingRetirements.size > 0) {
        await Promise.allSettled([...pendingRetirements]);
      }
      if (pendingFlightCleanups.size > 0) {
        await Promise.allSettled([...pendingFlightCleanups]);
      }
      if (serverClosed !== null) {
        await serverClosed;
      }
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
      // Removing the pool-owned `directory` is strictly gated by the proven `pool_can_delete_dir` kernel.
      if (pool_can_delete_dir(poolLifecycle)) {
        try {
          await rm(directory, { recursive: true, force: true });
        } catch (error) {
          failures.push(`its directory was not removed: ${describe(error)}`);
        }
      } else {
        failures.push(
          `pool directory deletion refused by lifecycle invariant (runningFlights=${poolLifecycle.runningFlights}, activeReaders=${poolLifecycle.activeReaders})`,
        );
      }
      return failures.length === 0
        ? { ok: true }
        : { ok: false, error: `the CPU pool at ${socketPath} did not close cleanly: ${failures.join('; ')}` };
    })();
    return shut;
  };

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
  if (poolLifecycle.closing) {
    return abort(CLOSED_WHILE_MADE);
  }
  try {
    await chmod(socketPath, 0o600);
  } catch (error) {
    return abort(`the CPU pool's socket could not be made private: ${describe(error)}`);
  }
  if (poolLifecycle.closing) {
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
