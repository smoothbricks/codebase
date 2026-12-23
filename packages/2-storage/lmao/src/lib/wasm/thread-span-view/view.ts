/**
 * Thin SpanBuffer facade over a ThreadSpanBufferBinding.
 *
 * Uses 4-slot inline scalar (`_r2.._r5`) + dense array (`6..1029`) + lazy Map
 * fake-row tracking (`./fake-rows.js`), per-binding vocabulary dense-index
 * interning caches (`./vocab-intern.js`), prototype-hoisted schema/constant
 * descriptors, and zero-closure auxiliary lane handlers (`./lane-proxies.js`).
 */

import { Nanoseconds } from '@smoothbricks/arrow-builder';
import type { PhysicalAppenders } from '../../lifecycleAppenders.js';
import type { RemapDescriptor } from '../../logBinding.js';
import type { OpMetadata } from '../../opContext/opTypes.js';
import type { LogSchema } from '../../schema/LogSchema.js';
import type { SpanBufferStats } from '../../spanBufferStats.js';
import type { ThreadSpanBufferProvider } from '../../ThreadBufferStrategy.js';
import { getThreadId } from '../../threadId.js';
import { createTraceId, type TraceId } from '../../traceId.js';
import type { ITraceRoot, TimestampAppendPrimitive } from '../../traceRoot.js';
import type { AnySpanBuffer } from '../../types.js';
import { getVocabularyGeneration, type VocabularyGeneration } from '../../vocabularyRegistry.js';
import { NO_ROW, THREAD_SPAN_BUFFER_OK } from '../threadSpanBuffer.js';
import type { ThreadLaneScalar, ThreadSpanCells, ThreadSpanViewBinding as ThreadSpanBufferBinding } from './cells.js';
import {
  type FakeRowHost,
  hasMappedFakeRow,
  invalidateMappedFakeRows,
  materializeFakeToReal,
  recordMappedFakeRow,
  resolveMappedFakeRow,
} from './fake-rows.js';
import {
  createSpecializedAttributeWriter,
  type SchemaLaneValue,
  type ThreadAttributeField,
  type ThreadAttributeWriterHost,
} from './fields.js';
import type { ThreadLaneProxyHost } from './lane-proxies.js';
import type { ThreadSpanLayout } from './layout.js';
import {
  EMPTY_THREAD_SCOPE,
  SPAN_OPEN,
  SPAN_REFUSED,
  SPAN_RELEASED,
  SPAN_UNOPENED,
  storeAttributeCell,
  syncThreadSpanScope,
  THREAD_SPAN_VIEW,
  type ThreadScopeMap,
  type ThreadSpanState,
} from './scope-and-cells.js';
import { internThreadSpanName } from './vocab-intern.js';

export type ThreadSpanViewStats = Pick<SpanBufferStats, 'spansCreated'>;

/** Log rows between forced clock reads (`lmao-core` CoarseClock parity). */
const LOG_STAMP_REFRESH = 16;

let parentViewResolver: ((value: AnySpanBuffer) => ThreadSpanView) | undefined;

export function setParentViewResolver(fn: (value: AnySpanBuffer) => ThreadSpanView): void {
  parentViewResolver = fn;
}

function resolveParentSpanViewState(parent: AnySpanBuffer): ThreadSpanState {
  if (parentViewResolver === undefined) throw new TypeError('expected ThreadSpanView');
  return parentViewResolver(parent).state;
}

export class ThreadSpanView implements ThreadAttributeWriterHost, FakeRowHost, ThreadLaneProxyHost {
  declare readonly [THREAD_SPAN_VIEW]: true;
  declare readonly _isThreadView: true;
  readonly provider: ThreadSpanBufferProvider;
  readonly cells: ThreadSpanCells<ThreadSpanBufferBinding>;
  readonly binding: ThreadSpanBufferBinding;
  declare readonly layout: ThreadSpanLayout;
  declare readonly ordinals: ReadonlyMap<string, number>;
  declare readonly fields: ReadonlyMap<string, ThreadAttributeField>;

  spanId = 0;
  startRow = NO_ROW;
  completionRow = NO_ROW;
  lastRow = NO_ROW;
  declare pendingLine: number;
  declare pendingEntryType: number | undefined;
  state: ThreadSpanState = SPAN_UNOPENED;
  declare _fakeToReal: Map<number, number> | undefined;
  declare _fakeRows: (number | undefined)[] | undefined;
  _lastFake = -1;
  _lastFakeRow = NO_ROW;
  declare _r2: number;
  declare _r3: number;
  declare _r4: number;
  declare _r5: number;
  rowGeneration = 0;

  _stampCache = 0n;
  _stampReads = 0;

  _writeIndex = 0;
  declare readonly _capacity: number;
  declare _overflow: AnySpanBuffer | undefined;
  declare _statsSealed: boolean;
  declare _statsReservedRows: number;
  _nodeIndex = 0xffffffff;
  _topologyGeneration = 0;
  _parent?: AnySpanBuffer;
  _traceRoot: ITraceRoot;
  _opMetadata: OpMetadata;
  _callsiteMetadata?: OpMetadata;
  _scopeValues: ThreadScopeMap = EMPTY_THREAD_SCOPE;
  declare _remapDescriptor: RemapDescriptor | undefined;
  declare readonly _logSchema: LogSchema;
  declare readonly _columns: LogSchema['_columns'];
  readonly _stats: SpanBufferStats;
  readonly _vocabularyGeneration: VocabularyGeneration;
  declare readonly _messageLayoutFamily: 'mixed';
  declare readonly _messagePhysicalLayout: 'current';

  declare readonly _system: ArrayBuffer;
  declare readonly _identity: Uint8Array;
  _ts0 = 0n;
  _ts1 = 0n;
  _et0 = 0;
  _et1 = 0;
  declare _line0: number;
  declare _timestampView: BigInt64Array | undefined;
  declare _entryTypeView: Uint8Array | undefined;
  declare _lineValuesView: Float64Array | undefined;
  declare _msgLane: (string | undefined)[] | undefined;
  declare _msgIdsLane: Uint16Array | undefined;
  declare _errCodeLane: string[] | undefined;
  declare _excStackLane: string[] | undefined;
  declare _ffValueLane: string[] | undefined;
  declare private _schemaLanes: (SchemaLaneValue | undefined)[] | undefined;

  declare readonly timestamp: BigInt64Array;
  declare readonly entry_type: Uint8Array;
  declare readonly line_values: Float64Array;
  declare readonly line_nulls: Uint8Array;
  declare readonly message_values: (string | undefined)[];
  declare readonly _messageIds: Uint16Array;
  declare readonly error_code_values: string[];
  declare readonly error_code_nulls: Uint8Array;
  declare readonly retry_attempt_values: Float64Array;
  declare readonly retry_attempt_nulls: Uint8Array;
  declare readonly retry_delay_ms_values: Float64Array;
  declare readonly retry_delay_ms_nulls: Uint8Array;
  declare readonly exception_stack_values: string[];
  declare readonly exception_stack_nulls: Uint8Array;
  declare readonly ff_value_values: string[];
  declare readonly ff_value_nulls: Uint8Array;
  declare readonly uint64_value_values: BigUint64Array;
  declare readonly uint64_value_nulls: Uint8Array;
  declare readonly thread_id: bigint;
  readonly _threadId: bigint;
  declare parent_span_id: number;
  declare parent_thread_id: bigint;
  declare _hasParent: boolean;
  _spanName?: string | number;

  declare readonly _appenders: PhysicalAppenders;
  declare readonly _appendLogEntry: TimestampAppendPrimitive;
  declare error_code: (_pos: number, val: string) => this;
  declare retry_attempt: (_pos: number, val: number) => this;
  declare retry_delay_ms: (_pos: number, val: number) => this;
  declare exception_stack: (_pos: number, val: string) => this;
  declare ff_value: (_pos: number, val: string) => this;
  declare uint64_value: (_pos: number, val: bigint) => this;
  declare getOrCreateOverflow: () => AnySpanBuffer;
  declare _sealStats: () => void;
  declare _sealStatsChain: () => void;
  declare getColumnIfAllocated: (_name: string) => undefined;
  declare getNullsIfAllocated: (_name: string) => undefined;
  declare copyThreadIdTo: (dest: Uint8Array, offset: number) => void;
  declare copyParentThreadIdTo: (dest: Uint8Array, offset: number) => void;
  declare isParentOf: (other: AnySpanBuffer) => boolean;
  declare isChildOf: (other: AnySpanBuffer) => boolean;

  constructor(
    provider: ThreadSpanBufferProvider,
    cells: ThreadSpanCells<ThreadSpanBufferBinding>,
    layout: ThreadSpanLayout,
    stats: SpanBufferStats | ThreadSpanViewStats,
    schema: LogSchema,
    traceRoot: ITraceRoot,
    opMetadata: OpMetadata,
    callsiteMetadata: OpMetadata,
    parentArg: AnySpanBuffer | undefined,
  ) {
    this.provider = provider;
    this.cells = cells;
    this.binding = cells.binding;
    if (this.layout === undefined) {
      Object.defineProperties(this, {
        layout: { value: layout, configurable: true },
        ordinals: { value: layout.ordinals, configurable: true },
        fields: { value: layout.fields, configurable: true },
        _logSchema: { value: schema, configurable: true },
        _columns: { value: schema._columns, configurable: true },
      });
    }
    this._traceRoot = traceRoot;
    this._opMetadata = opMetadata;
    this._callsiteMetadata = callsiteMetadata;
    this._parent = parentArg;
    this._stats = 'capacity' in stats ? stats : Object.assign(stats, { capacity: 0, totalWrites: 0 });
    this._vocabularyGeneration = getVocabularyGeneration();
    this._threadId = getThreadId();
    const parent = parentArg !== undefined ? parentArg : traceRoot.remoteParent;
    if (parent !== undefined) {
      this._hasParent = true;
      this.parent_span_id = parent.span_id;
      this.parent_thread_id = parent.thread_id;
    }
  }

  get fakeToReal(): Map<number, number> {
    return materializeFakeToReal(this);
  }

  _getSchemaLane(slot: number): SchemaLaneValue | undefined {
    return this._schemaLanes?.[slot];
  }

  _setSchemaLane(slot: number, lane: SchemaLaneValue): SchemaLaneValue {
    let store = this._schemaLanes;
    if (store === undefined) {
      store = [];
      this._schemaLanes = store;
    }
    store[slot] = lane;
    return lane;
  }

  _writeMessageAt(index: number, value: ThreadLaneScalar): void {
    this.commitLog(index, typeof value === 'string' ? value : String(value));
  }

  _writeStaticIdAt(index: number, localId: number): void {
    const denseIndex = this._opMetadata._physicalLayoutPlan?.localMessageDictionary?.[localId - 1];
    if (denseIndex === undefined) throw new Error(`Missing local message dictionary entry ${localId}`);
    this.commitStaticLog(index, denseIndex + 1);
  }

  /** Direct zero-Proxy static template log path for `SpanLogger` (`vocabularyIndex + 1`). */
  _commitStaticTemplate(fakeIndex: number, vocabularyIndex: number): void {
    this.commitStaticLog(fakeIndex, vocabularyIndex + 1);
  }

  /** Direct zero-Proxy system log field path for `SpanLogger` (`error_code`, `exception_stack`, `ff_value`, `uint64_value`). */
  _writeLogSystemField(name: string, fakeIndex: number, value: ThreadLaneScalar): void {
    if (value !== null && value !== undefined) {
      this.writeNamed(name, this.physicalRow(fakeIndex), value);
    }
  }

  private commitStaticLog(fakeIndex: number, vocabularyId: number): void {
    if (hasMappedFakeRow(this, fakeIndex) || !this.writable()) return;
    const entryType = this.pendingEntryType ?? 8;
    this.pendingEntryType = undefined;
    const packed = this.binding.appendLogStatic(
      this.spanId,
      entryType,
      vocabularyId,
      this.logTimestamp(),
      this.pendingLine,
    );
    if (packed === 0n) {
      throw new Error(
        `thread_span_buffer_append_log_static rejected vocabulary id ${vocabularyId} for entry type ${entryType}`,
      );
    }
    const row = Number(packed & 0xffffffffn);
    recordMappedFakeRow(this, fakeIndex, row);
    this.lastRow = row;
  }

  get span_id(): number {
    return this.spanId;
  }

  get trace_id(): TraceId {
    return createTraceId(this._traceRoot.trace_id);
  }

  get _spanStartTime(): Nanoseconds {
    return Nanoseconds.unsafe(this._timestampView !== undefined ? (this._timestampView[0] ?? 0n) : this._ts0);
  }

  get _lastLoggedTime(): Nanoseconds | null {
    const ts0 = this._timestampView !== undefined ? (this._timestampView[0] ?? 0n) : this._ts0;
    return ts0 === 0n ? null : Nanoseconds.unsafe(ts0);
  }

  boundaryTimestamp(): bigint {
    const timestamp = this._traceRoot._timestampNow(this._traceRoot);
    this._stampCache = timestamp;
    this._stampReads = LOG_STAMP_REFRESH;
    return timestamp;
  }

  logTimestamp(): bigint {
    const reads = this._stampReads;
    if (reads === 0) return this.boundaryTimestamp();
    this._stampReads = reads - 1;
    return this._stampCache;
  }

  beginLog(entryType: number): number {
    if (this.state === SPAN_UNOPENED) this.openSpan(this._spanName ?? 'span');
    this.pendingEntryType = entryType;
    const fake = this._writeIndex;
    this._writeIndex = fake + 1;
    return fake;
  }

  writable(): boolean {
    if (this.state === SPAN_UNOPENED) this.openSpan(this._spanName ?? 'span');
    else if (this.state === SPAN_OPEN && this.binding.rowGeneration !== this.rowGeneration) this.currentRows();
    return this.state === SPAN_OPEN;
  }

  currentRows(): void {
    if (this.state !== SPAN_OPEN) return;
    const generation = this.binding.rowGeneration;
    if (generation === this.rowGeneration) return;
    this.rowGeneration = generation;
    const start = this.binding.spanStartRow(this.spanId);
    this.lastRow = this.lastRow === this.startRow ? start : NO_ROW;
    this.startRow = start;
    this.completionRow = start === NO_ROW ? NO_ROW : start + 1;
    invalidateMappedFakeRows(this);
    if (start === NO_ROW) this.state = SPAN_RELEASED;
  }

  openSpan(name: string | number): void {
    if (this.state !== SPAN_UNOPENED) return;
    this._writeIndex = 2;
    const parent = this._parent;
    if (parent !== undefined) {
      const parentState = parent instanceof ThreadSpanView ? parent.state : resolveParentSpanViewState(parent);
      if (parentState === SPAN_REFUSED || parentState === SPAN_RELEASED) {
        this.state = SPAN_REFUSED;
        return;
      }
    }
    const timestamp = this.boundaryTimestamp();
    const nameOrdinal = internThreadSpanName(this.cells, this._vocabularyGeneration, name);
    const packed = this.binding.openSpan(
      this._traceRoot.trace_id,
      this.parent_thread_id,
      this.parent_span_id,
      nameOrdinal,
      timestamp,
      this.pendingLine,
    );
    if (packed === 0n) {
      this.state = SPAN_REFUSED;
      this.cells.refusedSpans += 1;
      return;
    }
    const startRow = Number(packed & 0xffffffffn);
    this.spanId = Number(packed >> 32n);
    this.startRow = startRow;
    this.completionRow = startRow + 1;
    this.lastRow = startRow;
    this.rowGeneration = this.binding.rowGeneration;
    this._ts0 = timestamp;
    this._et0 = 1;
    if (this.pendingLine !== 0) this._line0 = this.pendingLine;
    if (this._timestampView !== undefined) this._timestampView[0] = timestamp;
    if (this._entryTypeView !== undefined) this._entryTypeView[0] = 1;
    if (this._lineValuesView !== undefined) this._lineValuesView[0] = this.pendingLine;
    this._spanName = name;
    this.state = SPAN_OPEN;
    this._stats.spansCreated += 1;
  }

  end(entryType: number): void {
    if (!this.writable()) return;
    const timestamp = this.boundaryTimestamp();
    const status = this.binding.end(this.spanId, entryType, timestamp);
    if (status !== THREAD_SPAN_BUFFER_OK) throw new Error('thread_span_buffer_end failed');
    this._ts1 = timestamp;
    this._et1 = entryType;
    if (this._timestampView !== undefined) this._timestampView[1] = timestamp;
    if (this._entryTypeView !== undefined) this._entryTypeView[1] = entryType;
  }

  writeNamed(name: string, row: number, value: ThreadLaneScalar): this {
    const field = this.fields.get(name);
    if (field !== undefined && value !== null && value !== undefined) {
      storeAttributeCell(this.cells, this.binding, field, row, value);
    }
    return this;
  }

  writeTagNamed(name: string, value: ThreadLaneScalar): this {
    const field = this.fields.get(name);
    if (field !== undefined && value !== null && value !== undefined && this.writable()) {
      storeAttributeCell(this.cells, this.binding, field, this.startRow, value);
    }
    return this;
  }

  storeCell(field: ThreadAttributeField, row: number, value: ThreadLaneScalar): void {
    storeAttributeCell(this.cells, this.binding, field, row, value);
  }

  inheritScopeFrom(parent: ThreadSpanView): void {
    if (parent._scopeValues !== EMPTY_THREAD_SCOPE) this._scopeValues = parent._scopeValues;
  }

  syncScope(attributes: object): void {
    syncThreadSpanScope(this, attributes);
  }

  line(pos: number, val: number): this {
    if (this.state === SPAN_UNOPENED) this.pendingLine = val;
    if (pos === 0) {
      this._line0 = val;
      if (this._lineValuesView !== undefined) this._lineValuesView[0] = val;
    }
    return this;
  }

  message(pos: number, val: string): this {
    const text = typeof val === 'string' ? val : String(val);
    if (pos === 0 && this.state === SPAN_UNOPENED) {
      this._spanName = text;
      return this;
    }
    if (pos === 1) {
      this.complete(text);
      return this;
    }
    this.commitLog(pos, text);
    return this;
  }

  physicalRow(index: number): number {
    if (this.state === SPAN_OPEN && this.binding.rowGeneration !== this.rowGeneration) this.currentRows();
    return this._resolvedPhysicalRow(index);
  }

  _resolvedPhysicalRow(index: number): number {
    if (index === 0) return this.startRow;
    if (index === 1) return this.completionRow;
    if (index === this._lastFake) return this._lastFakeRow;
    return resolveMappedFakeRow(this, index);
  }

  static attributeWriter(field: ThreadAttributeField) {
    return createSpecializedAttributeWriter(field);
  }

  private complete(text: string): void {
    if (!this.writable()) return;
    const status = this.binding.setCompletionMessage(this.spanId, text);
    if (status !== THREAD_SPAN_BUFFER_OK) throw new Error('thread_span_buffer_set_completion_message failed');
  }

  private commitLog(fakeIndex: number, message: string): void {
    if (fakeIndex === 1) {
      this.complete(message);
      return;
    }
    if (fakeIndex === 0) {
      if (this.state === SPAN_UNOPENED) this._spanName = message;
      return;
    }
    if (hasMappedFakeRow(this, fakeIndex) || !this.writable()) return;
    const entryType = this.pendingEntryType ?? 8;
    this.pendingEntryType = undefined;
    const packed = this.binding.appendLog(
      this.spanId,
      entryType,
      this.binding.intern(message),
      this.logTimestamp(),
      this.pendingLine,
    );
    if (packed === 0n) throw new Error('thread_span_buffer_append_log failed');
    const row = Number(packed & 0xffffffffn);
    recordMappedFakeRow(this, fakeIndex, row);
    this.lastRow = row;
  }
}
