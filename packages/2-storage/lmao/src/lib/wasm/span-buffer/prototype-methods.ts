/**
 * Shared prototype getters, lifecycle methods, and prototype installer for
 * generated `WasmSpanBuffer` classes.
 */

import type { ColumnValueType } from '@smoothbricks/arrow-builder';
import { installLifecycleAppenders } from '../../lifecycleAppenders.js';
import type { MessageLayoutFamily, MessagePhysicalLayout } from '../../runtimeHint.js';
import type { LogSchema } from '../../schema/LogSchema.js';
import type { SpanBufferStats } from '../../spanBufferStats.js';
import type { WasmAllocator } from '../wasmAllocator.js';

export interface WasmProtoCtorMeta {
  readonly schema: LogSchema;
  readonly stats: SpanBufferStats;
  readonly messageLayoutFamily: MessageLayoutFamily;
  readonly messagePhysicalLayout: MessagePhysicalLayout;
}

export interface WasmProtoHost {
  readonly _allocator: WasmAllocator;
  readonly _allocationPtr: number;
  readonly _allocationByteLength: number;
  readonly _systemPtr: number;
  readonly _identityPtr: number;
  readonly _identityOwner: boolean;
  readonly _capacity: number;
  readonly _logSchema: LogSchema;
  readonly _columnPtrs: Int32Array;
  readonly _descriptor: { state: 'live' | 'freed'; readonly generation: number };
  readonly _threadId: bigint;
  readonly _spanId: number;
  readonly _traceRoot: {
    readonly trace_id: string;
    readonly remoteParent?: { readonly thread_id: bigint; readonly span_id: number };
  };
  readonly _parent: { readonly thread_id: bigint; readonly span_id: number } | null;
  readonly _overflow: WasmProtoHost | null;
  _viewVersion: number;
  _overflowWriteIndex: number;
  _statsSealed: boolean;
  readonly _statsReservedRows: number;
  _writeIndex: number;
  readonly timestamp: BigInt64Array;
  readonly trace_id: string;
  _timestampView: BigInt64Array;
  _spanName?: string | number;
  _terminalMessage?: string;
  _refreshViews(version: number): void;
  _getWasmColumnValue(columnIndex: number): ColumnValueType | undefined;
  _getWasmColumnNulls(columnIndex: number): Uint8Array | undefined;
  _sealStats(): void;
}

type WasmRawMessageBuffer = WasmProtoHost & { readonly _message: string[] };
type WasmViewCarrier = WasmProtoHost & {
  readonly _entryTypeView: Uint8Array;
  readonly __rowHeadersView?: Uint32Array;
  readonly __messageIdsView?: Uint16Array;
  readonly __logHeadersView?: Uint32Array;
  __identityView?: Uint8Array;
  __identityData?: DataView;
  readonly _identitySource?: {
    readonly _identityView: Uint8Array;
    readonly _identityData: DataView;
  };
};

function assertWasmBufferLive(buffer: WasmProtoHost): void {
  if (buffer._descriptor.state !== 'live') {
    const generation = buffer._descriptor.generation;
    throw new Error(
      `Cannot access released WASM buffer generation ${generation}; generation ${generation} has been released`,
    );
  }
}

function wasmEnsureViews(this: WasmProtoHost): void {
  assertWasmBufferLive(this);
  const memoryVersion = this._allocator.refreshViews();
  if (memoryVersion !== this._viewVersion) this._refreshViews(memoryVersion);
}

function ensureLiveCurrentEpoch(buf: WasmProtoHost): void {
  if (buf._descriptor.state !== 'live' || buf._viewVersion === 0 || buf._timestampView.byteLength === 0) {
    wasmEnsureViews.call(buf);
  }
}

function wasmGetTimestamp(this: WasmProtoHost): BigInt64Array {
  ensureLiveCurrentEpoch(this);
  return this._timestampView;
}

function wasmGetEntryType(this: WasmViewCarrier): Uint8Array {
  ensureLiveCurrentEpoch(this);
  return this._entryTypeView;
}

function wasmGetRowHeaders(this: WasmViewCarrier): Uint32Array | undefined {
  ensureLiveCurrentEpoch(this);
  return this.__rowHeadersView;
}

function wasmGetMessageIds(this: WasmViewCarrier): Uint16Array | undefined {
  ensureLiveCurrentEpoch(this);
  return this.__messageIdsView;
}

function wasmGetLogHeaders(this: WasmViewCarrier): Uint32Array | undefined {
  ensureLiveCurrentEpoch(this);
  return this.__logHeadersView;
}

function wasmGetIdentityView(this: WasmViewCarrier): Uint8Array {
  ensureLiveCurrentEpoch(this);
  let view = this.__identityView;
  if (view === undefined) {
    if (this._identityOwner) {
      view = new Uint8Array(this._allocator.u8.buffer, this._identityPtr, 128);
    } else {
      const src = this._identitySource;
      if (!src) throw new Error('Overflow buffer requires an identity owner');
      view = src._identityView;
    }
    this.__identityView = view;
  }
  return view;
}

function wasmGetIdentityData(this: WasmViewCarrier): DataView {
  ensureLiveCurrentEpoch(this);
  let data = this.__identityData;
  if (data === undefined) {
    if (this._identityOwner) {
      data = new DataView(this._allocator.u8.buffer, this._identityPtr, 128);
    } else {
      const src = this._identitySource;
      if (!src) throw new Error('Overflow buffer requires an identity owner');
      data = src._identityData;
    }
    this.__identityData = data;
  }
  return data;
}

function readRawWriteIndex(buffer: WasmProtoHost): number {
  return buffer._identityOwner ? (buffer._allocator.u32[buffer._identityPtr >>> 2] ?? 0) : buffer._overflowWriteIndex;
}

function wasmGetWriteIndex(this: WasmProtoHost): number {
  assertWasmBufferLive(this);
  return readRawWriteIndex(this);
}

function wasmSetWriteIndex(this: WasmProtoHost, value: number): void {
  assertWasmBufferLive(this);
  if (this._identityOwner) {
    this._allocator.u32[this._identityPtr >>> 2] = value >>> 0;
  } else {
    this._overflowWriteIndex = value;
  }
}

function wasmGetTraceId(this: WasmProtoHost): string {
  assertWasmBufferLive(this);
  return this._traceRoot.trace_id;
}

function wasmGetSpanStartTime(this: WasmProtoHost): bigint {
  return this.timestamp[0] ?? 0n;
}

function wasmGetLastLoggedTime(this: WasmProtoHost): bigint | null {
  if (!this._overflow) {
    const timestamps = this.timestamp;
    for (let row = this._writeIndex - 1; row >= 0; row--) {
      const ts = timestamps[row];
      if (ts !== undefined && ts !== 0n) return ts;
    }
    return null;
  }
  const chain: WasmProtoHost[] = [this];
  let current: WasmProtoHost | null = this._overflow;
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

function wasmGetThreadId(this: WasmProtoHost): bigint {
  assertWasmBufferLive(this);
  return this._threadId;
}

function wasmGetSpanId(this: WasmProtoHost): number {
  assertWasmBufferLive(this);
  return this._spanId;
}

function wasmGetParentThreadId(this: WasmProtoHost): bigint {
  return this._parent ? this._parent.thread_id : (this._traceRoot.remoteParent?.thread_id ?? 0n);
}

function wasmGetParentSpanId(this: WasmProtoHost): number {
  return this._parent ? this._parent.span_id : (this._traceRoot.remoteParent?.span_id ?? 0);
}

function wasmGetHasParent(this: WasmProtoHost): boolean {
  return this._parent !== null || this._traceRoot.remoteParent !== undefined;
}

function wasmRawMessage(this: WasmRawMessageBuffer, idx: number, value: string): WasmRawMessageBuffer {
  assertWasmBufferLive(this);
  this._message[idx] = value;
  return this;
}

function wasmStaticMessage(this: WasmProtoHost, idx: number, value: string): WasmProtoHost {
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

function wasmFree(this: WasmProtoHost): void {
  if (this._descriptor.state === 'freed') return;
  this._sealStats();
  this._allocator.freeSpanSuperblock(this._allocationPtr, this._allocationByteLength);
  this._descriptor.state = 'freed';
}

function wasmIsColumnAllocated(this: WasmProtoHost, columnIndex: number): boolean {
  ensureLiveCurrentEpoch(this);
  return (this._columnPtrs[columnIndex] ?? -1) >= 0 || this._getWasmColumnValue(columnIndex) !== undefined;
}

function wasmGetSystem(this: WasmProtoHost): ArrayBuffer {
  ensureLiveCurrentEpoch(this);
  return this._allocator.memory.buffer;
}

function wasmInspect(this: WasmProtoHost): string {
  return `WasmSpanBuffer { _writeIndex: ${this._writeIndex}, _capacity: ${this._capacity}, trace_id: ${this.trace_id ?? 'N/A'}, _systemPtr: ${this._systemPtr} }`;
}

export function installWasmSpanBufferPrototype(
  proto: object,
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
  ctorMeta: WasmProtoCtorMeta,
  createOverflow: (self: WasmProtoHost) => WasmProtoHost,
): void {
  const columnIndexByName = new Map<string, number>();
  const columnNames = ctorMeta.schema._columnNames;
  for (let i = 0; i < columnNames.length; i += 1) {
    const colName = columnNames[i];
    if (colName !== undefined) columnIndexByName.set(colName, i);
  }

  function wasmGetColumnIfAllocated(this: WasmProtoHost, columnName: string): ColumnValueType | undefined {
    ensureLiveCurrentEpoch(this);
    const idx = columnIndexByName.get(columnName);
    if (idx === undefined) return undefined;
    return this._getWasmColumnValue(idx);
  }

  function wasmGetNullsIfAllocated(this: WasmProtoHost, columnName: string): Uint8Array | undefined {
    ensureLiveCurrentEpoch(this);
    const idx = columnIndexByName.get(columnName);
    if (idx === undefined) return undefined;
    return this._getWasmColumnNulls(idx);
  }

  function sealStats(this: WasmProtoHost): void {
    if (this._statsSealed) return;
    const completedRows = readRawWriteIndex(this) - this._statsReservedRows;
    if (completedRows > 0) ctorMeta.stats.totalWrites += completedRows;
    this._statsSealed = true;
  }

  function sealStatsChain(this: WasmProtoHost): void {
    if (!this._statsSealed) {
      const completedRows = readRawWriteIndex(this) - this._statsReservedRows;
      if (completedRows > 0) ctorMeta.stats.totalWrites += completedRows;
      this._statsSealed = true;
    }
    let current: WasmProtoHost | null = this._overflow;
    while (current) {
      current._sealStats();
      current = current._overflow;
    }
  }

  function getOrCreateOverflow(this: WasmProtoHost): WasmProtoHost {
    assertWasmBufferLive(this);
    if (this._overflow) return this._overflow;
    this._sealStats();
    return createOverflow(this);
  }

  const defineMethod = <F>(name: PropertyKey, value: F): void => {
    Object.defineProperty(proto, name, { value, writable: true, configurable: true, enumerable: false });
  };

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
    get(this: WasmProtoHost) {
      return ctorMeta.messageLayoutFamily;
    },
    enumerable: true,
    configurable: true,
  });
  Object.defineProperty(proto, '_messagePhysicalLayout', {
    get(this: WasmProtoHost) {
      return ctorMeta.messagePhysicalLayout;
    },
    enumerable: true,
    configurable: true,
  });
  Object.defineProperty(proto, '_stats', {
    get(this: WasmProtoHost) {
      return ctorMeta.stats;
    },
    enumerable: true,
    configurable: true,
  });
  Object.defineProperty(proto, '_columns', {
    get(this: WasmProtoHost) {
      return ctorMeta.schema._columns;
    },
    enumerable: true,
    configurable: true,
  });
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

  defineMethod('_isWasmSpanBuffer', true);
  defineMethod('_ensureWasmViews', wasmEnsureViews);
  defineMethod('message', messageLayoutFamily === 'static-only' ? wasmStaticMessage : wasmRawMessage);
  defineMethod('free', wasmFree);
  defineMethod('isColumnAllocated', wasmIsColumnAllocated);
  defineMethod('getColumnIfAllocated', wasmGetColumnIfAllocated);
  defineMethod('getNullsIfAllocated', wasmGetNullsIfAllocated);
  defineMethod('getOrCreateOverflow', getOrCreateOverflow);
  defineMethod('_sealStats', sealStats);
  defineMethod('_sealStatsChain', sealStatsChain);
  defineMethod(Symbol.for('nodejs.util.inspect.custom'), wasmInspect);
  installLifecycleAppenders(proto, messageLayoutFamily, messagePhysicalLayout);
}
