//#region smoo/lmao!n/es-trace-root
/**
 * TraceRoot - Browser/ES implementation.
 *
 * Uses performance.now() for timing with microsecond precision (~5-20μs).
 * Last 3 digits of nanoseconds are always 000.
 *
 * For Node.js with NAPI-optimized writes, use traceRoot.node.ts instead.
 *
 * @module traceRoot.es
 */

import { Nanoseconds } from '@smoothbricks/arrow-builder';
import { LOG_STAMP_REFRESH, type StampCache } from './coarseClock.js';
import type { LogSchema } from './schema/LogSchema.js';
import { ENTRY_TYPE_SPAN_EXCEPTION, ENTRY_TYPE_SPAN_START } from './schema/systemSchema.js';
import { createTraceId, type TraceId } from './traceId.js';
import {
  type ITraceRoot,
  type RemoteParent,
  type SpanEndPrimitive,
  type SpanStartPrimitive,
  type TimestampAppendPrimitive,
  type TimestampNowPrimitive,
  TRACE_ROOT_ANCHOR_EPOCH_OFFSET,
  TRACE_ROOT_ANCHOR_PERF_OFFSET,
  TRACE_ROOT_TRACE_ID_LEN_OFFSET,
  TRACE_ROOT_TRACE_ID_OFFSET,
  type TracerLifecycleHooks,
} from './traceRoot.js';
import { TraceTopology } from './traceTopology.js';
import type { AnySpanBuffer } from './types.js';
import { millisToNanos, performanceWallNanos, WallClock } from './wallClock.js';

/**
 * Fresh stamp: one `performance.now()` read, the microsecond monotonic guard,
 * and it seeds the row cache so the log rows that follow reuse this read. Span
 * boundaries and the public `getTimestampNanos()` both land here, so durations
 * never coarsen. `performance.now` is read through the global on every call,
 * never captured, so a substituted clock stays deterministic.
 *
 * This lane pays MORE per exact stamp than the Node lane — a `BigInt()`
 * construction from the float elapsed, a `* 1000n` scale, the epoch add and the
 * guard — so the same coarsening removes strictly more work here.
 */
function boundaryTimestamp(root: TraceRoot): Nanoseconds {
  const elapsedNanos = BigInt(Math.floor((performance.now() - root._anchorPerformanceNow) * 1000)) * 1000n;
  let timestamp = root._anchorEpochNanos + elapsedNanos;
  if (timestamp <= root._lastTimestampNanos) timestamp = root._lastTimestampNanos + 1000n;
  root._lastTimestampNanos = timestamp;
  root._stampCache = timestamp;
  root._stampReads = LOG_STAMP_REFRESH;
  return Nanoseconds.unsafe(timestamp);
}

/**
 * Log-row stamp: the cached read, refreshed every {@link LOG_STAMP_REFRESH}
 * rows. Rows in one block share a stamp — row order, not stamp distinctness, is
 * authoritative for ordering.
 *
 * The refreshing row spends one unit of the new budget itself, so exactly
 * {@link LOG_STAMP_REFRESH} rows ever share one stamp.
 */
function logTimestamp(root: TraceRoot): Nanoseconds {
  const reads = root._stampReads;
  if (reads === 0) {
    const fresh = boundaryTimestamp(root);
    root._stampReads = LOG_STAMP_REFRESH - 1;
    return fresh;
  }
  root._stampReads = reads - 1;
  return Nanoseconds.unsafe(root._stampCache);
}

const timestampNow: TimestampNowPrimitive = (traceRoot) => {
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- ES primitive table is only installed on TraceRoot.es instances.
  return boundaryTimestamp(traceRoot as TraceRoot);
};

const appendLogEntry: TimestampAppendPrimitive = (traceRoot, buffer, entryType) => {
  const entryTypes = buffer.entry_type;
  if (entryTypes === undefined) throw new TypeError('Split timestamp appender requires entry_type storage');
  const idx = buffer._writeIndex;
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- ES primitive table is only installed on TraceRoot.es instances.
  buffer.timestamp[idx] = logTimestamp(traceRoot as TraceRoot);
  entryTypes[idx] = entryType;
  buffer._writeIndex = idx + 1;
  return idx;
};

const writeSpanStartPrimitive: SpanStartPrimitive = (traceRoot, buffer, spanName) => {
  const entryTypes = buffer.entry_type;
  if (entryTypes === undefined) throw new TypeError('Split span-start appender requires entry_type storage');
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- ES primitive table is only installed on TraceRoot.es instances.
  buffer.timestamp[0] = boundaryTimestamp(traceRoot as TraceRoot);
  entryTypes[0] = ENTRY_TYPE_SPAN_START;
  if (buffer.message_values) buffer.message(0, spanName);
  entryTypes[1] = ENTRY_TYPE_SPAN_EXCEPTION;
  buffer.timestamp[1] = 0n;
  buffer._writeIndex = 2;
};

const writeSpanEndPrimitive: SpanEndPrimitive = (traceRoot, buffer, entryType) => {
  const entryTypes = buffer.entry_type;
  if (entryTypes === undefined) throw new TypeError('Split span-end appender requires entry_type storage');
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- ES primitive table is only installed on TraceRoot.es instances.
  buffer.timestamp[1] = boundaryTimestamp(traceRoot as TraceRoot);
  entryTypes[1] = entryType;
  buffer._sealStatsChain();
};

function encodeAsciiBytes(str: TraceId): Uint8Array {
  const len = str.length;
  const out = new Uint8Array(len);
  for (let i = 0; i < len; i++) {
    out[i] = str.charCodeAt(i);
  }
  return out;
}

function materializeSystemBuffer(
  traceId: TraceId,
  anchorEpochNanos: bigint,
  anchorPerfNow: number,
  existingBytes: Uint8Array | undefined,
): ArrayBuffer {
  const traceIdLen = traceId.length;
  const system = new ArrayBuffer(TRACE_ROOT_TRACE_ID_OFFSET + traceIdLen);
  const headerView = new DataView(system, 0, TRACE_ROOT_TRACE_ID_OFFSET);
  headerView.setBigInt64(TRACE_ROOT_ANCHOR_EPOCH_OFFSET, anchorEpochNanos, true);
  headerView.setFloat64(TRACE_ROOT_ANCHOR_PERF_OFFSET, anchorPerfNow, true);
  headerView.setUint8(TRACE_ROOT_TRACE_ID_LEN_OFFSET, traceIdLen);
  const traceView = new Uint8Array(system, TRACE_ROOT_TRACE_ID_OFFSET, traceIdLen);
  if (existingBytes !== undefined) {
    traceView.set(existingBytes);
  } else {
    for (let i = 0; i < traceIdLen; i++) {
      traceView[i] = traceId.charCodeAt(i);
    }
  }
  return system;
}

export class TraceRoot<T extends LogSchema = LogSchema> implements ITraceRoot<T>, StampCache {
  readonly trace_id: TraceId;
  readonly remoteParent: RemoteParent | undefined;

  /**
   * Tracer reference for lifecycle hooks and event callbacks.
   */
  readonly tracer: TracerLifecycleHooks<T>;
  readonly _topology: TraceTopology;
  readonly _timestampNow = timestampNow;
  readonly _appendLogEntry = appendLogEntry;
  readonly _writeSpanStart = writeSpanStartPrimitive;
  readonly _writeSpanEnd = writeSpanEndPrimitive;
  readonly _anchorEpochNanos: bigint;
  readonly _anchorPerformanceNow: number;
  private _cachedSystem: ArrayBuffer | undefined;
  private _cachedTraceIdBytes: Uint8Array | undefined;
  _lastTimestampNanos = 0n;
  _stampCache = 0n;
  /** Zero so the first log row of a trace forces a fresh read, never a stale zero. */
  _stampReads = 0;

  constructor(
    trace_id: TraceId,
    anchorEpochNanos: bigint,
    anchorPerfNow: number,
    tracer: TracerLifecycleHooks<T>,
    remoteParent?: RemoteParent,
  ) {
    this.trace_id = trace_id;
    this.remoteParent = remoteParent;
    this.tracer = tracer;
    this._topology = new TraceTopology();
    this._anchorEpochNanos = anchorEpochNanos;
    this._anchorPerformanceNow = anchorPerfNow;
  }

  /**
   * Raw backing buffer containing anchor timestamps and trace_id (lazily materialized on demand).
   */
  get _system(): ArrayBuffer {
    let sys = this._cachedSystem;
    if (sys === undefined) {
      sys = materializeSystemBuffer(
        this.trace_id,
        this._anchorEpochNanos,
        this._anchorPerformanceNow,
        this._cachedTraceIdBytes,
      );
      this._cachedSystem = sys;
    }
    return sys;
  }

  get _traceIdBytes(): Uint8Array {
    let bytes = this._cachedTraceIdBytes;
    if (bytes === undefined) {
      bytes = encodeAsciiBytes(this.trace_id);
      this._cachedTraceIdBytes = bytes;
    }
    return bytes;
  }

  /**
   * Epoch time in nanoseconds when trace was created.
   */
  get anchorEpochNanos(): bigint {
    return this._anchorEpochNanos;
  }

  /**
   * High-resolution timer anchor when trace was created (performance.now() value).
   */
  get anchorPerfNow(): number {
    return this._anchorPerformanceNow;
  }

  //#region smoo/lmao!n/trace-root-timestamps #es
  /**
   * Get current timestamp in nanoseconds since Unix epoch.
   * Uses performance.now() - microsecond precision (last 3 digits = 000).
   */
  getTimestampNanos(): Nanoseconds {
    return this._timestampNow(this);
  }
  //#endregion smoo/lmao!n/trace-root-timestamps

  /**
   * Write span-start entry to buffer at row 0.
   *
   * Pure JS implementation - writes timestamp, entry_type, message, and sets _writeIndex.
   */
  writeSpanStart(buffer: AnySpanBuffer, spanName: string): void {
    this._writeSpanStart(this, buffer, spanName);
  }

  /**
   * Write span-end entry to buffer at row 1.
   * Writes both timestamp and entry_type.
   */
  writeSpanEnd(buffer: AnySpanBuffer, entryType: number): void {
    this._writeSpanEnd(this, buffer, entryType);
  }

  /**
   * Write log entry: bump writeIndex, write timestamp + entry_type, return idx.
   * SpanLogger uses returned idx for string column writes.
   */
  writeLogEntry(buffer: AnySpanBuffer, entryType: number): number {
    return this._appendLogEntry(this, buffer, entryType);
  }
}

/** Where the wall clock stands against `performance.now()`, learned across this realm's trace roots. */
const performanceWallClock = new WallClock();

/**
 * Factory function for creating browser TraceRoot instances.
 * Pass this to Tracer constructor for browser/ES environments.
 */
export function createTraceRoot<T extends LogSchema>(
  trace_id: string,
  tracer: TracerLifecycleHooks<T>,
  parent?: RemoteParent,
): TraceRoot<T> {
  const before = Date.now();
  const anchorPerfNow = performance.now();
  // The wall clock at that read, to sub-millisecond precision (`WallClock`).
  const anchorEpochNanos = performanceWallClock.anchor(
    millisToNanos(anchorPerfNow),
    before,
    Date.now(),
    performanceWallNanos(anchorPerfNow),
  );
  return new TraceRoot(createTraceId(trace_id), anchorEpochNanos, anchorPerfNow, tracer, parent);
}
//#endregion smoo/lmao!n/es-trace-root
