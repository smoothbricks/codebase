/**
 * No-eval (closure-composed) SpanBuffer materializer counterparts for runtimes
 * such as `workerd` that forbid `new Function()`.
 *
 * Mirrors `./compiled-codegen.ts` byte-for-byte (`spanbuffer-materializer-parity.test.ts`).
 */

import type { ColumnBufferExtension } from '@smoothbricks/arrow-builder';
import { checkCapacityTuning } from '../capacityTuning.js';
import type { MessageLayoutFamily, MessagePhysicalLayout } from '../runtimeHint.js';
import type { LogSchema } from '../schema/LogSchema.js';
import type { SpanBufferConstructor } from '../spanBuffer.js';
import type { SpanBufferStats } from '../spanBufferStats.js';
import { copyThreadIdTo, getThreadId } from '../threadId.js';
import type { ITraceRoot } from '../traceRoot.js';
import type { AnySpanBuffer, SpanBuffer } from '../types.js';

export type StatsBearingBuffer = AnySpanBuffer & {
  readonly _classStats?: SpanBufferStats;
  readonly _threadId?: bigint;
};

export interface ClosureMaterializerHelpers {
  readonly emptyScope: AnySpanBuffer['_scopeValues'];
  asParentBuffer(value: unknown): StatsBearingBuffer | undefined;
  requireTraceRoot(value: unknown): ITraceRoot;
  requireTypedBuffer(value: AnySpanBuffer): SpanBuffer<LogSchema>;
  staticsOf(self: AnySpanBuffer): SpanBufferConstructor;
}

function requireParent(parent: StatsBearingBuffer | undefined): StatsBearingBuffer {
  if (parent === undefined) throw new TypeError('Chained/child SpanBuffer construction requires a parent buffer');
  return parent;
}

function statsOf(self: StatsBearingBuffer, helpers: ClosureMaterializerHelpers): SpanBufferStats {
  return self._classStats ?? helpers.staticsOf(self).stats;
}

function sealStatsFor(self: StatsBearingBuffer, helpers: ClosureMaterializerHelpers): void {
  if (self._statsSealed) return;
  const completedRows = self._writeIndex - self._statsReservedRows;
  if (completedRows > 0) statsOf(self, helpers).totalWrites += completedRows;
  self._statsSealed = true;
}

export function createSpanBufferClosureInit(
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
  helpers: ClosureMaterializerHelpers,
): NonNullable<ColumnBufferExtension['closureInit']> {
  return (self, requestedCapacity, ctorArgs) => {
    const parent = helpers.asParentBuffer(ctorArgs[1]);
    const isChained = Boolean(ctorArgs[2]);
    const callsiteMetadata = ctorArgs[3];
    const opMetadata = ctorArgs[4];
    const traceRoot = helpers.requireTraceRoot(ctorArgs[5]);
    const vocabularyGeneration = ctorArgs[6];

    globalThis.globalSpanCounter = (globalThis.globalSpanCounter ?? 0) + 1;
    const spanId = globalThis.globalSpanCounter;
    const threadId = parent !== undefined && parent._threadId !== undefined ? parent._threadId : getThreadId();

    let systemSize: number;
    let rowHeaderOffset = 0;
    let messageIdOffset = 0;
    let logHeaderOffset = 0;
    if (messagePhysicalLayout === 'packed') {
      rowHeaderOffset = requestedCapacity * 8;
      systemSize = (requestedCapacity * 12 + 7) & ~7;
    } else if (messageLayoutFamily === 'dynamic-only') {
      systemSize = (requestedCapacity * 9 + 7) & ~7;
    } else if (messagePhysicalLayout === 'current') {
      messageIdOffset = (requestedCapacity * 9 + 1) & ~1;
      systemSize = (messageIdOffset + requestedCapacity * 2 + 7) & ~7;
    } else {
      logHeaderOffset = (requestedCapacity * 9 + 3) & ~3;
      systemSize = (logHeaderOffset + requestedCapacity * 4 + 7) & ~7;
    }

    let systemBuffer: ArrayBuffer;
    let identityView: Uint8Array;
    if (isChained) {
      systemBuffer = new ArrayBuffer(systemSize);
      identityView = requireParent(parent)._identity;
    } else if (parent) {
      const identitySize = 12;
      systemBuffer = new ArrayBuffer(systemSize + identitySize);
      identityView = new Uint8Array(systemBuffer, systemSize, identitySize);
      copyThreadIdTo(identityView, 0);
      identityView[8] = spanId;
      identityView[9] = spanId >>> 8;
      identityView[10] = spanId >>> 16;
      identityView[11] = spanId >>> 24;
    } else {
      const traceIdBytes = traceRoot._traceIdBytes;
      const identitySize = 13 + traceIdBytes.length;
      systemBuffer = new ArrayBuffer(systemSize + identitySize);
      identityView = new Uint8Array(systemBuffer, systemSize, identitySize);
      copyThreadIdTo(identityView, 0);
      identityView[8] = spanId;
      identityView[9] = spanId >>> 8;
      identityView[10] = spanId >>> 16;
      identityView[11] = spanId >>> 24;
      identityView[12] = traceIdBytes.length;
      identityView.set(traceIdBytes, 13);
    }

    self._writeIndex = 0;
    self._capacity = requestedCapacity;
    self._overflow = undefined;
    self.timestamp = new BigInt64Array(systemBuffer, 0, requestedCapacity);
    if (messagePhysicalLayout === 'packed') {
      self._rowHeaders = new Uint32Array(systemBuffer, rowHeaderOffset, requestedCapacity);
    } else {
      self.entry_type = new Uint8Array(systemBuffer, requestedCapacity * 8, requestedCapacity);
      if (messageLayoutFamily !== 'dynamic-only') {
        if (messagePhysicalLayout === 'current') {
          self._messageIds = new Uint16Array(systemBuffer, messageIdOffset, requestedCapacity);
        } else {
          self._logHeaders = new Uint32Array(systemBuffer, logHeaderOffset, requestedCapacity);
        }
      }
    }
    self._vocabularyGeneration = vocabularyGeneration;
    if (messageLayoutFamily === 'static-only') {
      self._spanName = undefined;
      self._terminalMessage = undefined;
    } else if (messageLayoutFamily === 'dynamic-only') {
      self._spanName = undefined;
    }
    self._nodeIndex = 4294967295;
    self._topologyGeneration = 0;
    self._parent = isChained ? requireParent(parent)._parent : parent;
    self._traceRoot = traceRoot;
    self._scopeValues = parent ? parent._scopeValues : helpers.emptyScope;
    self._threadId = threadId;
    self._identity = identityView;
    self._system = systemBuffer;
    self._callsiteMetadata = callsiteMetadata;
    self._opMetadata = opMetadata;
    self._statsSealed = false;
    self._statsReservedRows = isChained ? 0 : 2;
    if (messageLayoutFamily !== 'static-only') {
      const msgValues: Array<string | undefined> = [];
      msgValues.length = requestedCapacity;
      self.message_values = msgValues;
    }
  };
}

export function createSpanBufferClosureMethods(
  messageLayoutFamily: MessageLayoutFamily,
  helpers: ClosureMaterializerHelpers,
): NonNullable<ColumnBufferExtension['closureMethods']> {
  return (prototype) => {
    const defineMethod = (name: string, value: unknown): void => {
      Object.defineProperty(prototype, name, { value, writable: true, configurable: true, enumerable: false });
    };
    const defineGetter = (name: string, get: (this: StatsBearingBuffer) => unknown): void => {
      Object.defineProperty(prototype, name, { get, configurable: true, enumerable: false });
    };

    defineGetter('span_id', function () {
      const b = this._identity;
      return b ? ((b[8] ?? 0) | ((b[9] ?? 0) << 8) | ((b[10] ?? 0) << 16) | ((b[11] ?? 0) << 24)) >>> 0 : 0;
    });
    defineGetter('thread_id', function () {
      return this._threadId ?? 0n;
    });
    defineGetter('trace_id', function () {
      return this._traceRoot.trace_id;
    });
    defineGetter('_spanStartTime', function () {
      return this.timestamp[0];
    });
    defineGetter('_lastLoggedTime', function () {
      if (!this._overflow) {
        const timestamps = this.timestamp;
        for (let row = this._writeIndex - 1; row >= 0; row--) {
          const ts = timestamps[row];
          if (ts !== 0n) return ts;
        }
        return null;
      }
      const chain: AnySpanBuffer[] = [this];
      let current: AnySpanBuffer | undefined = this._overflow;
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
          if (ts !== 0n) return ts;
        }
      }
      return null;
    });
    defineGetter('_hasParent', function () {
      return this._parent !== undefined || this._traceRoot.remoteParent !== undefined;
    });
    defineGetter('parent_span_id', function () {
      return this._parent?.span_id ?? this._traceRoot.remoteParent?.span_id ?? 0;
    });
    defineGetter('parent_thread_id', function () {
      return this._parent?.thread_id ?? this._traceRoot.remoteParent?.thread_id ?? 0n;
    });
    defineMethod('isParentOf', function (this: StatsBearingBuffer, other: AnySpanBuffer) {
      return this === other._parent;
    });
    defineMethod('isChildOf', function (this: StatsBearingBuffer, other: AnySpanBuffer) {
      return this._parent === other;
    });
    defineMethod('copyThreadIdTo', function (this: StatsBearingBuffer, dest: Uint8Array, offset: number) {
      const source = this._identity;
      if (source) {
        dest[offset] = source[0] ?? 0;
        dest[offset + 1] = source[1] ?? 0;
        dest[offset + 2] = source[2] ?? 0;
        dest[offset + 3] = source[3] ?? 0;
        dest[offset + 4] = source[4] ?? 0;
        dest[offset + 5] = source[5] ?? 0;
        dest[offset + 6] = source[6] ?? 0;
        dest[offset + 7] = source[7] ?? 0;
      } else {
        dest.fill(0, offset, offset + 8);
      }
    });
    defineMethod('copyParentThreadIdTo', function (this: StatsBearingBuffer, dest: Uint8Array, offset: number) {
      if (this._parent) {
        this._parent.copyThreadIdTo(dest, offset);
        return;
      }
      const remote = this._traceRoot.remoteParent;
      if (remote)
        new DataView(dest.buffer, dest.byteOffset, dest.byteLength).setBigUint64(offset, remote.thread_id, true);
      else dest.fill(0, offset, offset + 8);
    });
    defineGetter('_logSchema', function () {
      return helpers.staticsOf(this).schema;
    });
    defineGetter('_messageLayoutFamily', function () {
      return helpers.staticsOf(this).messageLayoutFamily;
    });
    defineGetter('_messagePhysicalLayout', function () {
      return helpers.staticsOf(this).messagePhysicalLayout;
    });
    defineGetter('_columns', function () {
      return helpers.staticsOf(this).schema._columns;
    });
    defineGetter('_stats', function () {
      return statsOf(this, helpers);
    });
    defineMethod('_sealStats', function (this: StatsBearingBuffer) {
      sealStatsFor(this, helpers);
    });
    defineMethod('_sealStatsChain', function (this: StatsBearingBuffer) {
      sealStatsFor(this, helpers);
      let current: AnySpanBuffer | undefined = this._overflow;
      while (current) {
        sealStatsFor(current, helpers);
        current = current._overflow;
      }
    });
    defineMethod('getOrCreateOverflow', function (this: StatsBearingBuffer) {
      if (this._overflow) return this._overflow;
      sealStatsFor(this, helpers);
      const tracer = this._traceRoot.tracer;
      tracer.onStatsWillResetFor(this);
      checkCapacityTuning(statsOf(this, helpers));
      const typed = helpers.requireTypedBuffer(this);
      return tracer.bufferStrategy.createOverflowBuffer(typed);
    });
    if (messageLayoutFamily === 'static-only') {
      defineMethod('message', function (this: StatsBearingBuffer, pos: number, val: string) {
        if (pos === 0) this._spanName = val;
        else if (pos === 1) this._terminalMessage = val;
        else throw new RangeError('Static-only buffers only accept raw system messages at rows 0 and 1');
        return this;
      });
    } else {
      defineMethod('message', function (this: StatsBearingBuffer, pos: number, val: string) {
        const lane: unknown = this.message_values;
        if (!Array.isArray(lane)) throw new TypeError('message_values lane is not allocated');
        lane[pos] = val;
        return this;
      });
    }
  };
}
