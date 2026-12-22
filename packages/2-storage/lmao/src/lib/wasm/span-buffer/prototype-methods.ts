/**
 * Shared prototype getters, lifecycle methods, and prototype installer for
 * generated `WasmSpanBuffer` classes.
 */

import type { ColumnValueType } from '@smoothbricks/arrow-builder';
import { checkCapacityTuning } from '../../capacityTuning.js';
import { installLifecycleAppenders } from '../../lifecycleAppenders.js';
import type { MessageLayoutFamily, MessagePhysicalLayout } from '../../runtimeHint.js';
import type { LogSchema } from '../../schema/LogSchema.js';
import type { SpanBufferStats } from '../../spanBufferStats.js';
import {
  getWasmSpanBufferConstructor,
  isWasmSpanBufferInstance,
  type WasmSpanBufferConstructor,
  type WasmSpanBufferInstance,
} from '../wasmSpanBuffer.js';

type WasmRawMessageBuffer = WasmSpanBufferInstance & { readonly _message: string[] };
type WasmViewCarrier = WasmSpanBufferInstance & {
  readonly _entryTypeView: Uint8Array;
  readonly __rowHeadersView?: Uint32Array;
  readonly __messageIdsView?: Uint16Array;
  readonly __logHeadersView?: Uint32Array;
  readonly __identityView: Uint8Array;
  readonly __identityData: DataView;
};

function assertWasmBufferLive(buffer: WasmSpanBufferInstance): void {
  if (buffer._descriptor.state !== 'live') {
    const generation = buffer._descriptor.generation;
    throw new Error(
      `Cannot access released WASM buffer generation ${generation}; generation ${generation} has been released`,
    );
  }
}

function wasmEnsureViews(this: WasmSpanBufferInstance): void {
  assertWasmBufferLive(this);
  const memoryVersion = this._allocator.refreshViews();
  if (memoryVersion !== this._viewVersion) this._refreshViews(memoryVersion);
}

function wasmGetTimestamp(this: WasmSpanBufferInstance): BigInt64Array {
  wasmEnsureViews.call(this);
  return this._timestampView;
}

function wasmGetEntryType(this: WasmViewCarrier): Uint8Array {
  wasmEnsureViews.call(this);
  return this._entryTypeView;
}

function wasmGetRowHeaders(this: WasmViewCarrier): Uint32Array | undefined {
  wasmEnsureViews.call(this);
  return this.__rowHeadersView;
}

function wasmGetMessageIds(this: WasmViewCarrier): Uint16Array | undefined {
  wasmEnsureViews.call(this);
  return this.__messageIdsView;
}

function wasmGetLogHeaders(this: WasmViewCarrier): Uint32Array | undefined {
  wasmEnsureViews.call(this);
  return this.__logHeadersView;
}

function wasmGetIdentityView(this: WasmViewCarrier): Uint8Array {
  wasmEnsureViews.call(this);
  return this.__identityView;
}

function wasmGetIdentityData(this: WasmViewCarrier): DataView {
  wasmEnsureViews.call(this);
  return this.__identityData;
}

function readRawWriteIndex(buffer: WasmSpanBufferInstance): number {
  return buffer._identityOwner ? (buffer._allocator.u32[buffer._identityPtr >>> 2] ?? 0) : buffer._overflowWriteIndex;
}

function wasmGetWriteIndex(this: WasmSpanBufferInstance): number {
  assertWasmBufferLive(this);
  return readRawWriteIndex(this);
}

function wasmSetWriteIndex(this: WasmSpanBufferInstance, value: number): void {
  assertWasmBufferLive(this);
  if (this._identityOwner) {
    this._allocator.u32[this._identityPtr >>> 2] = value >>> 0;
  } else {
    this._overflowWriteIndex = value;
  }
}

function wasmGetTraceId(this: WasmSpanBufferInstance): string {
  assertWasmBufferLive(this);
  return this._traceRoot.trace_id;
}

function wasmGetSpanStartTime(this: WasmSpanBufferInstance): bigint {
  return this.timestamp[0] ?? 0n;
}

function wasmGetLastLoggedTime(this: WasmSpanBufferInstance): bigint | null {
  if (!this._overflow) {
    const timestamps = this.timestamp;
    for (let row = this._writeIndex - 1; row >= 0; row--) {
      const ts = timestamps[row];
      if (ts !== undefined && ts !== 0n) return ts;
    }
    return null;
  }
  const chain: WasmSpanBufferInstance[] = [this];
  let current: WasmSpanBufferInstance | undefined = this._overflow;
  while (current) {
    chain.push(current);
    current = current._overflow;
  }

  for (let i = chain.length - 1; i >= 0; i--) {
    const buffer = chain[i];
    if (!buffer) continue;
    const timestamps = buffer.timestamp;
    for (let row = buffer._writeIndex - 1; row >= 0; row--) {
      const ts = timestamps[row];
      if (ts !== undefined && ts !== 0n) return ts;
    }
  }

  return null;
}

function wasmGetThreadId(this: WasmSpanBufferInstance): bigint {
  assertWasmBufferLive(this);
  return this._threadId;
}

function wasmGetSpanId(this: WasmSpanBufferInstance): number {
  assertWasmBufferLive(this);
  return this._spanId;
}

function wasmGetParentThreadId(this: WasmSpanBufferInstance): bigint {
  return this._parent ? this._parent.thread_id : (this._traceRoot.remoteParent?.thread_id ?? 0n);
}

function wasmGetParentSpanId(this: WasmSpanBufferInstance): number {
  return this._parent ? this._parent.span_id : (this._traceRoot.remoteParent?.span_id ?? 0);
}

function wasmGetHasParent(this: WasmSpanBufferInstance): boolean {
  return this._parent !== null || this._traceRoot.remoteParent !== undefined;
}

function wasmRawMessage(this: WasmRawMessageBuffer, idx: number, value: string): WasmRawMessageBuffer {
  assertWasmBufferLive(this);
  this._message[idx] = value;
  return this;
}

function wasmStaticMessage(this: WasmSpanBufferInstance, idx: number, value: string): WasmSpanBufferInstance {
  assertWasmBufferLive(this);
  if (idx === 0) this._spanName = value;
  else if (idx === 1) this._terminalMessage = value;
  else throw new RangeError('Static-only buffers only accept raw system messages at rows 0 and 1');
  return this;
}

function wasmGetMessageValues(this: WasmRawMessageBuffer): string[] {
  assertWasmBufferLive(this);
  return this._message;
}

function wasmGetMessageLayoutFamily(this: WasmSpanBufferInstance): MessageLayoutFamily {
  return getWasmSpanBufferConstructor(this).messageLayoutFamily;
}

function wasmGetMessagePhysicalLayout(this: WasmSpanBufferInstance): MessagePhysicalLayout {
  return getWasmSpanBufferConstructor(this).messagePhysicalLayout;
}

function wasmFree(this: WasmSpanBufferInstance): void {
  if (this._descriptor.state === 'freed') return;
  this._sealStats();
  this._allocator.freeSpanSuperblock(this._allocationPtr, this._allocationByteLength);
  this._descriptor.state = 'freed';
}

function wasmIsColumnAllocated(this: WasmSpanBufferInstance, columnIndex: number): boolean {
  assertWasmBufferLive(this);
  wasmEnsureViews.call(this);
  return (this._columnPtrs[columnIndex] ?? -1) >= 0 || this._getWasmColumnValue(columnIndex) !== undefined;
}

function wasmGetColumnIfAllocated(this: WasmSpanBufferInstance, columnName: string): ColumnValueType | undefined {
  assertWasmBufferLive(this);
  const idx = this._logSchema._columnNames.indexOf(columnName);
  if (idx === -1) return undefined;
  wasmEnsureViews.call(this);
  return this._getWasmColumnValue(idx);
}

function wasmGetNullsIfAllocated(this: WasmSpanBufferInstance, columnName: string): Uint8Array | undefined {
  assertWasmBufferLive(this);
  const idx = this._logSchema._columnNames.indexOf(columnName);
  if (idx === -1) return undefined;
  wasmEnsureViews.call(this);
  return this._getWasmColumnNulls(idx);
}

function wasmGetSystem(this: WasmSpanBufferInstance): ArrayBuffer {
  wasmEnsureViews.call(this);
  return this._allocator.memory.buffer;
}

function wasmSealStats(this: WasmSpanBufferInstance): void {
  if (this._statsSealed) return;
  const completedRows = readRawWriteIndex(this) - this._statsReservedRows;
  if (completedRows > 0) getWasmSpanBufferConstructor(this).stats.totalWrites += completedRows;
  this._statsSealed = true;
}

function wasmSealStatsChain(this: WasmSpanBufferInstance): void {
  if (!this._statsSealed) {
    const completedRows = readRawWriteIndex(this) - this._statsReservedRows;
    if (completedRows > 0) getWasmSpanBufferConstructor(this).stats.totalWrites += completedRows;
    this._statsSealed = true;
  }
  let current: WasmSpanBufferInstance | undefined = this._overflow ?? undefined;
  while (current) {
    current._sealStats();
    current = current._overflow ?? undefined;
  }
}

function wasmGetOrCreateOverflow(this: WasmSpanBufferInstance): WasmSpanBufferInstance {
  assertWasmBufferLive(this);
  if (this._overflow) return this._overflow;
  this._sealStats();
  const tracer = this._traceRoot.tracer;
  tracer.onStatsWillResetFor(this);
  checkCapacityTuning(getWasmSpanBufferConstructor(this).stats);
  const overflow = tracer.bufferStrategy.createOverflowBuffer(this);
  if (!isWasmSpanBufferInstance(overflow)) {
    throw new Error('Expected overflow buffer to be WASM-backed');
  }
  return overflow;
}

function wasmGetStats(this: WasmSpanBufferInstance): SpanBufferStats {
  return getWasmSpanBufferConstructor(this).stats;
}

function wasmGetColumns(this: WasmSpanBufferInstance): LogSchema['_columns'] {
  return getWasmSpanBufferConstructor(this).schema._columns;
}

function wasmInspect(this: WasmSpanBufferInstance): string {
  return `WasmSpanBuffer { _writeIndex: ${this._writeIndex}, _capacity: ${this._capacity}, trace_id: ${this.trace_id ?? 'N/A'}, _systemPtr: ${this._systemPtr} }`;
}

export function installWasmSpanBufferPrototype<T extends LogSchema>(
  WasmSpanBufferClass: WasmSpanBufferConstructor<T>,
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
): void {
  const proto: WasmSpanBufferConstructor<T>['prototype'] = WasmSpanBufferClass.prototype;

  Object.defineProperty(proto, 'timestamp', { get: wasmGetTimestamp, enumerable: true, configurable: true });
  if (messagePhysicalLayout === 'packed') {
    Object.defineProperty(proto, '_rowHeaders', { get: wasmGetRowHeaders, enumerable: false, configurable: true });
  } else {
    Object.defineProperty(proto, 'entry_type', { get: wasmGetEntryType, enumerable: true, configurable: true });
    if (messageLayoutFamily !== 'dynamic-only') {
      if (messagePhysicalLayout === 'current') {
        Object.defineProperty(proto, '_messageIds', { get: wasmGetMessageIds, enumerable: false, configurable: true });
      } else {
        Object.defineProperty(proto, '_logHeaders', { get: wasmGetLogHeaders, enumerable: false, configurable: true });
      }
    }
  }
  Object.defineProperty(proto, '_writeIndex', {
    get: wasmGetWriteIndex,
    set: wasmSetWriteIndex,
    enumerable: true,
    configurable: true,
  });
  Object.defineProperty(proto, 'trace_id', { get: wasmGetTraceId, enumerable: true, configurable: true });
  Object.defineProperty(proto, 'thread_id', { get: wasmGetThreadId, enumerable: true, configurable: true });
  Object.defineProperty(proto, 'span_id', { get: wasmGetSpanId, enumerable: true, configurable: true });
  Object.defineProperty(proto, 'parent_thread_id', {
    get: wasmGetParentThreadId,
    enumerable: true,
    configurable: true,
  });
  Object.defineProperty(proto, 'parent_span_id', { get: wasmGetParentSpanId, enumerable: true, configurable: true });
  Object.defineProperty(proto, '_hasParent', { get: wasmGetHasParent, enumerable: true, configurable: true });
  if (messageLayoutFamily !== 'static-only') {
    Object.defineProperty(proto, 'message_values', { get: wasmGetMessageValues, enumerable: true, configurable: true });
  }
  Object.defineProperty(proto, '_messageLayoutFamily', {
    get: wasmGetMessageLayoutFamily,
    enumerable: true,
    configurable: true,
  });
  Object.defineProperty(proto, '_messagePhysicalLayout', {
    get: wasmGetMessagePhysicalLayout,
    enumerable: true,
    configurable: true,
  });
  Object.defineProperty(proto, '_stats', { get: wasmGetStats, enumerable: true, configurable: true });
  Object.defineProperty(proto, '_columns', { get: wasmGetColumns, enumerable: true, configurable: true });
  Object.defineProperty(proto, '_spanStartTime', { get: wasmGetSpanStartTime, enumerable: true, configurable: true });
  Object.defineProperty(proto, '_lastLoggedTime', {
    get: wasmGetLastLoggedTime,
    enumerable: true,
    configurable: true,
  });
  Object.defineProperty(proto, '_system', { get: wasmGetSystem, enumerable: true, configurable: true });
  Object.defineProperty(proto, '_identity', { get: wasmGetIdentityView, enumerable: true, configurable: true });
  Object.defineProperty(proto, '_identityView', { get: wasmGetIdentityView, enumerable: false, configurable: true });
  Object.defineProperty(proto, '_identityData', { get: wasmGetIdentityData, enumerable: false, configurable: true });

  proto._isWasmSpanBuffer = true;
  proto._ensureWasmViews = wasmEnsureViews;
  proto.message = messageLayoutFamily === 'static-only' ? wasmStaticMessage : wasmRawMessage;
  proto.free = wasmFree;
  proto.isColumnAllocated = wasmIsColumnAllocated;
  proto.getColumnIfAllocated = wasmGetColumnIfAllocated;
  proto.getNullsIfAllocated = wasmGetNullsIfAllocated;
  proto.getOrCreateOverflow = wasmGetOrCreateOverflow;
  proto._sealStats = wasmSealStats;
  proto._sealStatsChain = wasmSealStatsChain;
  proto[Symbol.for('nodejs.util.inspect.custom')] = wasmInspect;
  installLifecycleAppenders(proto, messageLayoutFamily, messagePhysicalLayout);
}
