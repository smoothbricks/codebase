/**
 * Pure-JS codegen template builders for `arrow-builder`'s `new Function()`
 * SpanBuffer materializer.
 *
 * Every behavioral detail here MUST stay byte-identical with
 * `./closure-materializer.ts` (`spanbuffer-materializer-parity.test.ts`).
 */

import type { MessageLayoutFamily, MessagePhysicalLayout } from '../runtimeHint.js';

export function buildSpanBufferConstructorPreamble(
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
): string {
  const layoutMath =
    messagePhysicalLayout === 'packed'
      ? `const rowHeaderOffset = requestedCapacity * 8;
       const systemSize = (requestedCapacity * 12 + 7) & ~7;
       let systemBuffer;
       let identityView;
`
      : messageLayoutFamily === 'dynamic-only'
        ? `const systemSize = (requestedCapacity * 9 + 7) & ~7;
       let systemBuffer;
       let identityView;
`
        : messagePhysicalLayout === 'current'
          ? `const messageIdOffset = (requestedCapacity * 9 + 1) & ~1;
       const systemSize = (messageIdOffset + requestedCapacity * 2 + 7) & ~7;
       let systemBuffer;
       let identityView;
`
          : `const logHeaderOffset = (requestedCapacity * 9 + 3) & ~3;
       const systemSize = (logHeaderOffset + requestedCapacity * 4 + 7) & ~7;
       let systemBuffer;
       let identityView;
`;

  const viewCreation =
    messagePhysicalLayout === 'packed'
      ? `const timestampView = new BigInt64Array(systemBuffer, 0, requestedCapacity);
       const rowHeaderView = new Uint32Array(systemBuffer, rowHeaderOffset, requestedCapacity);
`
      : `const timestampView = new BigInt64Array(systemBuffer, 0, requestedCapacity);
       const entryTypeView = new Uint8Array(systemBuffer, requestedCapacity * 8, requestedCapacity);
${
  messageLayoutFamily === 'dynamic-only'
    ? ''
    : messagePhysicalLayout === 'current'
      ? `       const messageIdView = new Uint16Array(systemBuffer, messageIdOffset, requestedCapacity);
`
      : `       const logHeaderView = new Uint32Array(systemBuffer, logHeaderOffset, requestedCapacity);
`
}`;

  const viewAssign =
    messagePhysicalLayout === 'packed'
      ? `       this._rowHeaders = rowHeaderView;
`
      : `       this.entry_type = entryTypeView;
${
  messageLayoutFamily === 'dynamic-only'
    ? ''
    : messagePhysicalLayout === 'current'
      ? `       this._messageIds = messageIdView;
`
      : `       this._logHeaders = logHeaderView;
`
}`;

  const spanNameSlots =
    messageLayoutFamily === 'static-only'
      ? `       this._spanName = undefined;
       this._terminalMessage = undefined;
`
      : messageLayoutFamily === 'dynamic-only'
        ? `       this._spanName = undefined;
`
        : '';

  const messageValuesSlot =
    messageLayoutFamily === 'static-only'
      ? ''
      : `       this.message_values = new Array(requestedCapacity);
`;

  return (
    `if (typeof globalThis.globalSpanCounter === 'undefined') {
         globalThis.globalSpanCounter = 0;
       }
       const spanId = ++globalThis.globalSpanCounter;
       const threadId = parent !== undefined && parent._threadId !== undefined ? parent._threadId : getThreadId();
` +
    layoutMath +
    `if (isChained) {
          systemBuffer = new ArrayBuffer(systemSize);
          identityView = parent._identity;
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
` +
    viewCreation +
    `this._writeIndex = 0;
       this._capacity = requestedCapacity;
       this._overflow = undefined;
       this.timestamp = timestampView;
` +
    viewAssign +
    `       this._vocabularyGeneration = vocabularyGeneration;
` +
    spanNameSlots +
    `       this._nodeIndex = 4294967295;
       this._topologyGeneration = 0;
       this._parent = isChained ? parent._parent : parent;
       this._traceRoot = traceRoot;
       this._scopeValues = parent ? parent._scopeValues : EMPTY_SCOPE;
       this._threadId = threadId;
       this._identity = identityView;
       this._system = systemBuffer;
       this._callsiteMetadata = callsiteMetadata;
       this._opMetadata = opMetadata;
       this._statsSealed = false;
       this._statsReservedRows = isChained ? 0 : 2;
` +
    messageValuesSlot
  );
}

export function buildSpanBufferMethodsSource(messageLayoutFamily: MessageLayoutFamily): string {
  const messageMethod =
    messageLayoutFamily === 'static-only'
      ? `message(pos, val) {
      if (pos === 0) this._spanName = val;
      else if (pos === 1) this._terminalMessage = val;
      else throw new RangeError('Static-only buffers only accept raw system messages at rows 0 and 1');
      return this;
    }`
      : `message(pos, val) {
      this.message_values[pos] = val;
      return this;
    }`;

  return `get span_id() {
      const b = this._identity;
      return b ? (b[8] | (b[9] << 8) | (b[10] << 16) | (b[11] << 24)) >>> 0 : 0;
    }
    get thread_id() {
      return this._threadId;
    }
    get trace_id() {
      return this._traceRoot.trace_id;
    }
    get _spanStartTime() {
      return this.timestamp[0];
    }
    get _lastLoggedTime() {
      if (!this._overflow) {
        const timestamps = this.timestamp;
        for (let row = this._writeIndex - 1; row >= 0; row--) {
          const ts = timestamps[row];
          if (ts !== 0n) return ts;
        }
        return null;
      }
      const chain = [];
      let current = this;
      while (current) {
        chain.push(current);
        current = current._overflow;
      }
      for (let i = chain.length - 1; i >= 0; i--) {
        const buffer = chain[i];
        const timestamps = buffer.timestamp;
        for (let row = buffer._writeIndex - 1; row >= 0; row--) {
          const ts = timestamps[row];
          if (ts !== 0n) return ts;
        }
      }
      return null;
    }
    get _hasParent() { return this._parent !== undefined || this._traceRoot.remoteParent !== undefined; }
    get parent_span_id() { return this._parent?.span_id ?? this._traceRoot.remoteParent?.span_id ?? 0; }
    get parent_thread_id() { return this._parent?.thread_id ?? this._traceRoot.remoteParent?.thread_id ?? 0n; }
    isParentOf(other) { return this === other._parent; }
    isChildOf(other) { return this._parent === other; }
    copyThreadIdTo(dest, offset) {
      const source = this._identity;
      if (source) {
        dest[offset] = source[0];
        dest[offset + 1] = source[1];
        dest[offset + 2] = source[2];
        dest[offset + 3] = source[3];
        dest[offset + 4] = source[4];
        dest[offset + 5] = source[5];
        dest[offset + 6] = source[6];
        dest[offset + 7] = source[7];
      } else {
        dest.fill(0, offset, offset + 8);
      }
    }
    copyParentThreadIdTo(dest, offset) {
      if (this._parent) {
        this._parent.copyThreadIdTo(dest, offset);
        return;
      }
      const remote = this._traceRoot.remoteParent;
      if (remote) new DataView(dest.buffer, dest.byteOffset, dest.byteLength).setBigUint64(offset, remote.thread_id, true);
      else dest.fill(0, offset, offset + 8);
    }
    get _logSchema() { return this.constructor.schema; }
    get _messageLayoutFamily() { return this.constructor.messageLayoutFamily; }
    get _messagePhysicalLayout() { return this.constructor.messagePhysicalLayout; }
    get _columns() { return this.constructor.schema._columns; }
    get _stats() { return this.constructor.stats; }
    _sealStats() {
      if (this._statsSealed) return;
      const completedRows = this._writeIndex - this._statsReservedRows;
      if (completedRows > 0) this.constructor.stats.totalWrites += completedRows;
      this._statsSealed = true;
    }
    _sealStatsChain() {
      if (!this._statsSealed) {
        const completedRows = this._writeIndex - this._statsReservedRows;
        if (completedRows > 0) this.constructor.stats.totalWrites += completedRows;
        this._statsSealed = true;
      }
      let current = this._overflow;
      while (current) {
        current._sealStats();
        current = current._overflow;
      }
    }
    getOrCreateOverflow() {
      if (this._overflow) return this._overflow;
      this._sealStats();
      const tracer = this._traceRoot.tracer;
      tracer.onStatsWillResetFor(this);
      checkCapacityTuning(this.constructor.stats);
      return tracer.bufferStrategy.createOverflowBuffer(this);
    }
    ${messageMethod}
    `;
}
