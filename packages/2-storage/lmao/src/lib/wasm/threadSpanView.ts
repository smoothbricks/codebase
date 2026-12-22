/**
 * Thin SpanBuffer facade over a ThreadSpanBufferBinding.
 *
 * Overflow lives inside the native row store. Scope is a side table (01i latest
 * value); this view never prefills future rows. Row lifecycle crosses the
 * binding; attribute values are TypedArray stores straight into the store's
 * own cells ({@link ThreadSpanCells}), so no value is copied between languages.
 */

import { Nanoseconds } from '@smoothbricks/arrow-builder';
import type { PhysicalAppenders } from '../lifecycleAppenders.js';
import type { RemapDescriptor } from '../logBinding.js';
import type { OpMetadata } from '../opContext/opTypes.js';
import { decodeVocabularyMessage } from '../resolveMessage.js';
import type { LogSchema } from '../schema/LogSchema.js';
import { getEnumValues, storageLaneOf } from '../schema/typeGuards.js';
import type { SpanBufferStats } from '../spanBufferStats.js';
import type { ThreadSpanBufferProvider } from '../ThreadBufferStrategy.js';
import { getThreadId } from '../threadId.js';
import { createTraceId, type TraceId } from '../traceId.js';
import type { ITraceRoot, TimestampAppendPrimitive } from '../traceRoot.js';
import type { AnySpanBuffer, SpanBuffer } from '../types.js';
import { getVocabularyGeneration } from '../vocabularyRegistry.js';
import { attributeKindForSchemaType, schemaAttributeOrdinals, THREAD_SYSTEM_COLUMN_COUNT } from './schemaBlob.js';
import {
  DUMMY_IDENTITY,
  DUMMY_SYSTEM,
  f64Bits,
  FLOAT64_SINK,
  laneProxy,
  NULL_SINK_DESCRIPTOR,
  ThreadSpanCells,
  type ThreadSpanViewBinding as ThreadSpanBufferBinding,
  UINT64_SINK,
} from './thread-span-view/cells.js';
import {
  createSpecializedAttributeWriter,
  installSchemaPrototypeProperties,
  KIND_BOOLEAN,
  KIND_NUMBER,
  KIND_TEXT,
  KIND_UINT64,
  LANE_ERROR_CODE,
  LANE_EXCEPTION_STACK,
  LANE_FF_VALUE,
  type ThreadAttributeField,
  type ThreadAttributeWriterHost,
} from './thread-span-view/fields.js';
import { NO_ROW, THREAD_SPAN_BUFFER_OK } from './threadSpanBuffer.js';

export { ThreadSpanCells } from './thread-span-view/cells.js';
export type { ThreadAttributeField } from './thread-span-view/fields.js';
export type { ThreadSpanBufferBinding };
export type ThreadSpanViewStats = Pick<SpanBufferStats, 'spansCreated'>;

// Registered, not unique: a process can hold two copies of this module (src
// and dist through a package boundary), and a view minted by one copy must
// still satisfy the other's guard. The brand is the contract, not the module.
export const THREAD_SPAN_VIEW = Symbol.for('@smoothbricks/lmao/thread-span-view');
export const EMPTY_SCOPE: Readonly<Record<string, unknown>> = Object.freeze({});

/** Log rows between forced clock reads (`lmao-core` CoarseClock parity). */
const LOG_STAMP_REFRESH = 16;

const SPAN_UNOPENED = 0;
const SPAN_OPEN = 1;
const SPAN_REFUSED = 2;
const SPAN_RELEASED = 3;

/** Where a view's span stands with its row store. */
export type ThreadSpanState = typeof SPAN_UNOPENED | typeof SPAN_OPEN | typeof SPAN_REFUSED | typeof SPAN_RELEASED;

export interface ThreadSpanViewArgs<T extends LogSchema = LogSchema> {
  provider: ThreadSpanBufferProvider;
  cells: ThreadSpanCells<ThreadSpanBufferBinding>;
  schema: T;
  traceRoot: ITraceRoot;
  opMetadata: OpMetadata;
  callsiteMetadata: OpMetadata;
  parent?: AnySpanBuffer;
  stats: SpanBufferStats | ThreadSpanViewStats;
}

export class ThreadSpanView implements ThreadAttributeWriterHost {
  declare readonly [THREAD_SPAN_VIEW]: true;
  readonly provider: ThreadSpanBufferProvider;
  readonly cells: ThreadSpanCells<ThreadSpanBufferBinding>;
  readonly binding: ThreadSpanBufferBinding;
  readonly layout: ThreadSpanLayout;
  readonly ordinals: ReadonlyMap<string, number>;
  readonly fields: ReadonlyMap<string, ThreadAttributeField>;

  spanId = 0;
  startRow = NO_ROW;
  completionRow = NO_ROW;
  lastRow = NO_ROW;
  pendingLine = 0;
  pendingEntryType: number | undefined;
  state: ThreadSpanState = SPAN_UNOPENED;
  private _fakeToReal: Map<number, number> | undefined;
  private _lastFake = -1;
  private _lastFakeRow = NO_ROW;
  rowGeneration = 0;

  _stampCache = 0n;
  _stampReads = 0;

  _writeIndex = 0;
  readonly _capacity = Number.MAX_SAFE_INTEGER;
  _overflow: AnySpanBuffer | undefined;
  _statsSealed = false;
  _statsReservedRows = 2;
  _nodeIndex = 0xffffffff;
  _topologyGeneration = 0;
  _parent?: AnySpanBuffer;
  _traceRoot: ITraceRoot;
  _opMetadata: OpMetadata;
  _callsiteMetadata?: OpMetadata;
  _scopeValues: Readonly<Record<string, unknown>> = EMPTY_SCOPE;
  _remapDescriptor?: RemapDescriptor;
  readonly _logSchema: LogSchema;
  readonly _columns: ReadonlyArray<readonly [string, unknown]>;
  readonly _stats: SpanBufferStats;
  readonly _vocabularyGeneration = getVocabularyGeneration();
  readonly _messageLayoutFamily = 'mixed' as const;
  readonly _messagePhysicalLayout = 'current' as const;

  declare readonly _system: ArrayBuffer;
  declare readonly _identity: Uint8Array;
  private _ts0 = 0n;
  private _ts1 = 0n;
  private _et0 = 0;
  private _et1 = 0;
  private _line0 = 0;
  private _timestampView: BigInt64Array | undefined;
  private _entryTypeView: Uint8Array | undefined;
  private _lineValuesView: Float64Array | undefined;
  private _msgLane: (string | undefined)[] | undefined;
  private _msgIdsLane: Uint16Array | undefined;
  private _auxLanes: unknown[] | undefined;

  declare readonly line_nulls: Uint8Array;
  declare readonly error_code_nulls: Uint8Array;
  declare readonly retry_attempt_values: Float64Array;
  declare readonly retry_attempt_nulls: Uint8Array;
  declare readonly retry_delay_ms_values: Float64Array;
  declare readonly retry_delay_ms_nulls: Uint8Array;
  declare readonly exception_stack_nulls: Uint8Array;
  declare readonly ff_value_nulls: Uint8Array;
  declare readonly uint64_value_values: BigUint64Array;
  declare readonly uint64_value_nulls: Uint8Array;
  readonly thread_id: bigint;
  readonly _threadId: bigint;
  parent_span_id = 0;
  parent_thread_id = 0n;
  _hasParent = false;
  _spanName?: string | number;

  declare readonly _appenders: PhysicalAppenders;
  declare readonly _appendLogEntry: TimestampAppendPrimitive;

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
    this.layout = layout;
    this.ordinals = layout.ordinals;
    this.fields = layout.fields;
    this._logSchema = schema;
    this._columns = schema._columns;
    this._traceRoot = traceRoot;
    this._opMetadata = opMetadata;
    this._callsiteMetadata = callsiteMetadata;
    this._parent = parentArg;
    this._stats = 'capacity' in stats ? stats : Object.assign(stats, { capacity: 0, totalWrites: 0 });
    const tid = getThreadId();
    this.thread_id = tid;
    this._threadId = tid;
    const parent = parentArg ?? traceRoot.remoteParent;
    this._hasParent = parent !== undefined;
    if (parent !== undefined) {
      this.parent_span_id = parent.span_id;
      this.parent_thread_id = parent.thread_id;
    }
  }

  get fakeToReal(): Map<number, number> {
    let map = this._fakeToReal;
    if (map === undefined) {
      map = new Map();
      this._fakeToReal = map;
    }
    return map;
  }

  get timestamp(): BigInt64Array {
    let view = this._timestampView;
    if (view === undefined) {
      view = new BigInt64Array(2);
      view[0] = this._ts0;
      view[1] = this._ts1;
      this._timestampView = view;
    }
    return view;
  }

  get entry_type(): Uint8Array {
    let view = this._entryTypeView;
    if (view === undefined) {
      view = new Uint8Array(2);
      view[0] = this._et0;
      view[1] = this._et1;
      this._entryTypeView = view;
    }
    return view;
  }

  get line_values(): Float64Array {
    let view = this._lineValuesView;
    if (view === undefined) {
      view = new Float64Array(1);
      view[0] = this._line0;
      this._lineValuesView = view;
    }
    return view;
  }

  _getOrCreateSchemaLane<L extends object>(slot: number, create: () => L): L {
    let store = this._auxLanes;
    if (store === undefined) {
      store = [];
      this._auxLanes = store;
    }
    const existing = store[slot];
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- heterogeneous lane store; each slot has a single dedicated getter.
    if (existing !== undefined) return existing as L;
    const created = create();
    store[slot] = created;
    return created;
  }

  get message_values(): (string | undefined)[] {
    const existing = this._msgLane;
    if (existing !== undefined) return existing;
    const lane = laneProxy<(string | undefined)[]>([], (index, value) => {
      this.commitLog(index, typeof value === 'string' ? value : String(value));
    });
    this._msgLane = lane;
    return lane;
  }

  get _messageIds(): Uint16Array {
    const existing = this._msgIdsLane;
    if (existing !== undefined) return existing;
    const lane = laneProxy(new Uint16Array(0), (index, value) => {
      this.commitStaticLog(index, this.vocabularyIdFor(Number(value)));
    });
    this._msgIdsLane = lane;
    return lane;
  }

  private vocabularyIdFor(localMessageId: number): number {
    const denseIndex = this._opMetadata._physicalLayoutPlan?.localMessageDictionary?.[localMessageId - 1];
    if (denseIndex === undefined) {
      throw new Error(`Missing local message dictionary entry ${localMessageId}`);
    }
    return denseIndex + 1;
  }

  private commitStaticLog(fakeIndex: number, vocabularyId: number): void {
    if (fakeIndex === this._lastFake || this._fakeToReal?.get(fakeIndex) !== undefined) return;
    if (!this.writable()) return;
    const entryType = this.pendingEntryType ?? 8;
    this.pendingEntryType = undefined;
    const timestamp = this.logTimestamp();
    const packed = this.binding.appendLogStatic(this.spanId, entryType, vocabularyId, timestamp, this.pendingLine);
    if (packed === 0n) {
      throw new Error(
        `thread_span_buffer_append_log_static rejected vocabulary id ${vocabularyId} for entry type ${entryType}`,
      );
    }
    const row = Number(packed & 0xffffffffn);
    this._lastFake = fakeIndex;
    this._lastFakeRow = row;
    this.fakeToReal.set(fakeIndex, row);
    this.lastRow = row;
  }

  get error_code_values(): string[] {
    return this._getOrCreateSchemaLane(LANE_ERROR_CODE, () =>
      laneProxy<string[]>([], (index, value) => {
        this.writeNamed('error_code', this.physicalRow(index), value);
      }),
    );
  }

  get exception_stack_values(): string[] {
    return this._getOrCreateSchemaLane(LANE_EXCEPTION_STACK, () =>
      laneProxy<string[]>([], (index, value) => {
        this.writeNamed('exception_stack', this.physicalRow(index), value);
      }),
    );
  }

  get ff_value_values(): string[] {
    return this._getOrCreateSchemaLane(LANE_FF_VALUE, () =>
      laneProxy<string[]>([], (index, value) => {
        this.writeNamed('ff_value', this.physicalRow(index), value);
      }),
    );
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
    this._lastFake = -1;
    this._lastFakeRow = NO_ROW;
    const map = this._fakeToReal;
    if (map !== undefined) {
      for (const index of map.keys()) map.set(index, NO_ROW);
    }
    if (start === NO_ROW) this.state = SPAN_RELEASED;
  }

  openSpan(name: string | number): void {
    if (this.state !== SPAN_UNOPENED) return;
    this._writeIndex = 2;
    const parent = this._parent;
    const parentState = parent === undefined ? undefined : requireThreadSpanView(parent).state;
    if (parentState === SPAN_REFUSED || parentState === SPAN_RELEASED) {
      this.state = SPAN_REFUSED;
      return;
    }
    const timestamp = this.boundaryTimestamp();
    const label =
      typeof name === 'string'
        ? name
        : decodeVocabularyMessage(
            name < this._vocabularyGeneration.ids.length ? this._vocabularyGeneration : getVocabularyGeneration(),
            name,
          );
    const nameId = this.binding.intern(label);
    const packed = this.binding.openSpan(
      this._traceRoot.trace_id,
      this.parent_thread_id,
      this.parent_span_id,
      nameId,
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
    this._line0 = this.pendingLine;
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

  writeNamed<V>(name: string, row: number, value: V): this {
    const field = this.fields.get(name);
    if (field === undefined || value === null || value === undefined) return this;
    this.storeCell(field, row, value);
    return this;
  }

  writeTagNamed<V>(name: string, value: V): this {
    const field = this.fields.get(name);
    if (field === undefined || value === null || value === undefined) return this;
    if (!this.writable()) return this;
    this.storeCell(field, this.startRow, value);
    return this;
  }

  storeCell<V>(field: ThreadAttributeField, row: number, value: V): void {
    if (row === NO_ROW) return;
    switch (field.kind) {
      case KIND_NUMBER:
        if (typeof value !== 'number') throw new TypeError(`${field.name} expects number`);
        this.cells.storeNumber(field.index, row, value);
        return;
      case KIND_UINT64:
        if (typeof value !== 'bigint') throw new TypeError(`${field.name} expects bigint`);
        this.cells.storeUint64(field.index, row, value);
        return;
      case KIND_BOOLEAN:
        if (typeof value !== 'boolean') throw new TypeError(`${field.name} expects boolean`);
        this.cells.storeUint32(field.index, row, value ? 1 : 0);
        return;
      default:
        this.cells.storeUint32(field.index, row, this.smallCell(field, value));
    }
  }

  inheritScopeFrom(parent: ThreadSpanView): void {
    if (parent._scopeValues !== EMPTY_SCOPE) {
      this._scopeValues = parent._scopeValues;
    }
  }

  syncScope(attributes: object): void {
    const hadScope = this._scopeValues !== EMPTY_SCOPE;
    const next: Record<string, unknown> = hadScope ? { ...this._scopeValues } : {};
    this.currentRows();
    const scoped = this.state === SPAN_OPEN;
    let mayHaveKeys = hadScope;
    for (const key of Object.keys(attributes)) {
      const value = Reflect.get(attributes, key);
      if (value === null) {
        delete next[key];
      } else if (value !== undefined) {
        next[key] = value;
        mayHaveKeys = true;
      }
      const field = this.fields.get(key);
      if (!scoped || field === undefined || value === undefined) continue;
      if (value === null) {
        this.binding.setScope(this.spanId, field.ordinal, 0, 0n);
        continue;
      }
      this.binding.setScope(this.spanId, field.ordinal, field.kind, this.encodeValue(field, value));
    }
    this._scopeValues = mayHaveKeys && Object.keys(next).length > 0 ? Object.freeze(next) : EMPTY_SCOPE;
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
    if (pos === 0 && this.state === SPAN_UNOPENED) {
      this._spanName = val;
      return this;
    }
    if (pos === 1) {
      this.complete(val);
      return this;
    }
    this.message_values[pos] = val;
    return this;
  }

  error_code(_pos: number, val: string): this {
    this.currentRows();
    return this.writeNamed('error_code', this.completionRow, val);
  }

  retry_attempt(_pos: number, val: number): this {
    this.currentRows();
    return this.writeNamed('retry_attempt', this.lastRow, val);
  }

  retry_delay_ms(_pos: number, val: number): this {
    this.currentRows();
    return this.writeNamed('retry_delay_ms', this.lastRow, val);
  }

  exception_stack(_pos: number, val: string): this {
    this.currentRows();
    return this.writeNamed('exception_stack', this.completionRow, val);
  }

  ff_value(_pos: number, val: string): this {
    this.currentRows();
    return this.writeNamed('ff_value', this.lastRow, val);
  }

  uint64_value(_pos: number, val: bigint): this {
    this.currentRows();
    return this.writeNamed('uint64_value', this.lastRow, val);
  }

  getOrCreateOverflow(): AnySpanBuffer {
    return this;
  }

  _sealStats(): void {
    this._statsSealed = true;
  }

  _sealStatsChain(): void {
    this._statsSealed = true;
  }

  getColumnIfAllocated(_name: string): undefined {
    return undefined;
  }

  getNullsIfAllocated(_name: string): undefined {
    return undefined;
  }

  copyThreadIdTo(dest: Uint8Array, offset: number): void {
    let bits = this.thread_id;
    for (let i = 0; i < 8; i++) {
      dest[offset + i] = Number(bits & 0xffn);
      bits >>= 8n;
    }
  }

  copyParentThreadIdTo(dest: Uint8Array, offset: number): void {
    let bits = this.parent_thread_id;
    for (let i = 0; i < 8; i++) {
      dest[offset + i] = Number(bits & 0xffn);
      bits >>= 8n;
    }
  }

  isParentOf(other: AnySpanBuffer): boolean {
    return other._parent === this;
  }

  isChildOf(other: AnySpanBuffer): boolean {
    return this._parent === other;
  }

  physicalRow(index: number): number {
    if (this.state === SPAN_OPEN && this.binding.rowGeneration !== this.rowGeneration) this.currentRows();
    return this._resolvedPhysicalRow(index);
  }

  _resolvedPhysicalRow(index: number): number {
    if (index === this._lastFake) return this._lastFakeRow;
    if (index === 0) return this.startRow;
    if (index === 1) return this.completionRow;
    const row = this._fakeToReal?.get(index);
    if (row !== undefined) return row;
    if (this.state === SPAN_REFUSED || this.state === SPAN_RELEASED) return NO_ROW;
    throw new Error(`log row ${index} has no row in the thread store yet`);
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
    if (fakeIndex === this._lastFake || this._fakeToReal?.get(fakeIndex) !== undefined) return;
    if (!this.writable()) return;
    const entryType = this.pendingEntryType ?? 8;
    this.pendingEntryType = undefined;
    const timestamp = this.logTimestamp();
    const messageOrdinal = this.binding.intern(message);
    const packed = this.binding.appendLog(this.spanId, entryType, messageOrdinal, timestamp, this.pendingLine);
    if (packed === 0n) throw new Error('thread_span_buffer_append_log failed');
    const row = Number(packed & 0xffffffffn);
    this._lastFake = fakeIndex;
    this._lastFakeRow = row;
    this.fakeToReal.set(fakeIndex, row);
    this.lastRow = row;
  }

  private encodeValue<V>(field: ThreadAttributeField, value: V): bigint {
    switch (field.kind) {
      case KIND_NUMBER:
        if (typeof value !== 'number') throw new TypeError(`${field.name} expects number`);
        return f64Bits(value);
      case KIND_UINT64:
        if (typeof value !== 'bigint') throw new TypeError(`${field.name} expects bigint`);
        return value;
      case KIND_BOOLEAN:
        if (typeof value !== 'boolean') throw new TypeError(`${field.name} expects boolean`);
        return value ? 1n : 0n;
      default:
        return BigInt(this.smallCell(field, value));
    }
  }

  private smallCell<V>(field: ThreadAttributeField, value: V): number {
    if (field.kind === KIND_TEXT) {
      if (typeof value !== 'string') throw new TypeError(`${field.name} expects string`);
      const ordinal = this.binding.intern(value);
      if (ordinal === 0) throw new Error(`thread span buffer refused to intern a value of ${field.name}`);
      return ordinal;
    }
    const index = typeof value === 'number' ? value : field.variants.get(String(value));
    if (index === undefined || !Number.isInteger(index) || index < 0 || index >= field.variants.size) {
      throw new TypeError(`${field.name} has no variant ${String(value)}`);
    }
    return index;
  }
}

export function isThreadSpanView<V>(value: V): value is V & ThreadSpanView {
  return value instanceof ThreadSpanView || (typeof value === 'object' && value !== null && THREAD_SPAN_VIEW in value);
}

const THREAD_BUFFER_APPENDERS: PhysicalAppenders = Object.freeze({
  writeSpanStart(buffer: AnySpanBuffer, name: string | number): void {
    requireThreadSpanView(buffer).openSpan(name);
  },
  writeSpanEnd(buffer: AnySpanBuffer, entryType: number): void {
    requireThreadSpanView(buffer).end(entryType);
  },
  writeLogEntry(buffer: AnySpanBuffer, entryType: number): number {
    return requireThreadSpanView(buffer).beginLog(entryType);
  },
});

const THREAD_APPEND_LOG_ENTRY: TimestampAppendPrimitive = (_traceRoot, buffer, entryType) =>
  requireThreadSpanView(buffer).beginLog(entryType);

Object.defineProperties(ThreadSpanView.prototype, {
  [THREAD_SPAN_VIEW]: { value: true },
  _appenders: { value: THREAD_BUFFER_APPENDERS },
  _appendLogEntry: { value: THREAD_APPEND_LOG_ENTRY },
  _system: { value: DUMMY_SYSTEM },
  _identity: { value: DUMMY_IDENTITY },
  retry_attempt_values: { value: FLOAT64_SINK },
  retry_delay_ms_values: { value: FLOAT64_SINK },
  uint64_value_values: { value: UINT64_SINK },
  line_nulls: NULL_SINK_DESCRIPTOR,
  error_code_nulls: NULL_SINK_DESCRIPTOR,
  retry_attempt_nulls: NULL_SINK_DESCRIPTOR,
  retry_delay_ms_nulls: NULL_SINK_DESCRIPTOR,
  exception_stack_nulls: NULL_SINK_DESCRIPTOR,
  ff_value_nulls: NULL_SINK_DESCRIPTOR,
  uint64_value_nulls: NULL_SINK_DESCRIPTOR,
});

export function requireThreadSpanView(value: AnySpanBuffer): ThreadSpanView {
  if (!isThreadSpanView(value)) throw new TypeError('expected ThreadSpanView');
  return value;
}

export interface ThreadSpanLayout {
  readonly ordinals: ReadonlyMap<string, number>;
  readonly fields: ReadonlyMap<string, ThreadAttributeField>;
  readonly ViewClass: new (
    provider: ThreadSpanBufferProvider,
    cells: ThreadSpanCells<ThreadSpanBufferBinding>,
    layout: ThreadSpanLayout,
    stats: SpanBufferStats | ThreadSpanViewStats,
    schema: LogSchema,
    traceRoot: ITraceRoot,
    opMetadata: OpMetadata,
    callsiteMetadata: OpMetadata,
    parent: AnySpanBuffer | undefined,
  ) => ThreadSpanView;
}

const layouts = new WeakMap<LogSchema, ThreadSpanLayout>();
const NO_VARIANTS: ReadonlyMap<string, number> = new Map();

function buildLayout(schema: LogSchema): ThreadSpanLayout {
  const ordinals = schemaAttributeOrdinals(schema);
  const fields = new Map<string, ThreadAttributeField>();
  for (const [name, ordinal] of ordinals) {
    const type = storageLaneOf(schema.fields[name]);
    const kind = type === undefined ? undefined : attributeKindForSchemaType(type);
    if (kind === undefined) continue;
    const enumValues = type === 'enum' ? getEnumValues(schema.fields[name]) : undefined;
    fields.set(name, {
      name,
      index: ordinal - THREAD_SYSTEM_COLUMN_COUNT,
      ordinal,
      kind,
      variants: enumValues === undefined ? NO_VARIANTS : new Map(enumValues.map((variant, index) => [variant, index])),
    });
  }
  class SchemaBoundThreadSpanView extends ThreadSpanView {}
  installSchemaPrototypeProperties(SchemaBoundThreadSpanView.prototype, fields);
  const layout: ThreadSpanLayout = { ordinals, fields, ViewClass: SchemaBoundThreadSpanView };
  layouts.set(schema, layout);
  return layout;
}

export function threadSpanLayoutFor(schema: LogSchema): ThreadSpanLayout {
  return layouts.get(schema) ?? buildLayout(schema);
}

export function createThreadSpanViewWithLayout<T extends LogSchema>(
  provider: ThreadSpanBufferProvider,
  cells: ThreadSpanCells<ThreadSpanBufferBinding>,
  layout: ThreadSpanLayout,
  stats: SpanBufferStats | ThreadSpanViewStats,
  schema: T,
  traceRoot: ITraceRoot,
  opMetadata: OpMetadata,
  callsiteMetadata: OpMetadata,
  parent: AnySpanBuffer | undefined,
): ThreadSpanView & SpanBuffer<T> {
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- schema-bound ViewClass carries its generated lanes; the static type cannot name them per schema.
  return new layout.ViewClass(
    provider,
    cells,
    layout,
    stats,
    schema,
    traceRoot,
    opMetadata,
    callsiteMetadata,
    parent,
  ) as ThreadSpanView & SpanBuffer<T>;
}

export function createThreadSpanView<T extends LogSchema>(args: ThreadSpanViewArgs<T>): ThreadSpanView & SpanBuffer<T> {
  return createThreadSpanViewWithLayout(
    args.provider,
    args.cells,
    threadSpanLayoutFor(args.schema),
    args.stats,
    args.schema,
    args.traceRoot,
    args.opMetadata,
    args.callsiteMetadata,
    args.parent,
  );
}
