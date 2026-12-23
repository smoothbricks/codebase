/**
 * Attribute-cell value encoding, scope synchronization, and base prototype
 * property installation for {@link ThreadSpanView}.
 */

import type { PhysicalAppenders } from '../../lifecycleAppenders.js';
import { copyThreadIdTo as copyProcessThreadIdTo, getThreadId } from '../../threadId.js';
import type { TimestampAppendPrimitive } from '../../traceRoot.js';
import type { AnySpanBuffer } from '../../types.js';
import { NO_ROW } from '../threadSpanBuffer.js';
import {
  DUMMY_IDENTITY,
  DUMMY_SYSTEM,
  f64Bits,
  FLOAT64_SINK,
  NULL_SINK_DESCRIPTOR,
  type ThreadLaneScalar,
  type ThreadSpanCells,
  type ThreadSpanViewBinding as ThreadSpanBufferBinding,
  UINT64_SINK,
} from './cells.js';
import { KIND_BOOLEAN, KIND_NUMBER, KIND_TEXT, KIND_UINT64, type ThreadAttributeField } from './fields.js';
import { installLazySystemLaneAccessors } from './lane-proxies.js';
import type { ThreadSpanView } from './view.js';

export type ThreadScopeMap = Readonly<Record<string, ThreadLaneScalar>>;
export const EMPTY_THREAD_SCOPE: ThreadScopeMap = Object.freeze({});

export const THREAD_SPAN_VIEW = Symbol.for('@smoothbricks/lmao/thread-span-view');

export const SPAN_UNOPENED = 0;
export const SPAN_OPEN = 1;
export const SPAN_REFUSED = 2;
export const SPAN_RELEASED = 3;

export type ThreadSpanState = typeof SPAN_UNOPENED | typeof SPAN_OPEN | typeof SPAN_REFUSED | typeof SPAN_RELEASED;

const INVALID_SCOPE_VALUE = Symbol('invalid-scope-value');
type ExtractedScopeValue = ThreadLaneScalar | typeof INVALID_SCOPE_VALUE;

function extractScopeValue(source: object, key: string): ExtractedScopeValue {
  const raw: unknown = Reflect.get(source, key);
  if (
    raw === null ||
    raw === undefined ||
    typeof raw === 'string' ||
    typeof raw === 'number' ||
    typeof raw === 'bigint' ||
    typeof raw === 'boolean'
  ) {
    return raw;
  }
  return INVALID_SCOPE_VALUE;
}

export function smallAttributeCell(
  binding: ThreadSpanBufferBinding,
  field: ThreadAttributeField,
  value: ExtractedScopeValue,
): number {
  if (field.kind === KIND_TEXT) {
    if (typeof value !== 'string') throw new TypeError(`${field.name} expects string`);
    const ordinal = binding.intern(value);
    if (ordinal === 0) throw new Error(`thread span buffer refused to intern a value of ${field.name}`);
    return ordinal;
  }
  if (value === INVALID_SCOPE_VALUE) {
    throw new TypeError(`${field.name} has no variant [object Object]`);
  }
  const index = typeof value === 'number' ? value : field.variants.get(String(value));
  if (index === undefined || !Number.isInteger(index) || index < 0 || index >= field.variants.size) {
    throw new TypeError(`${field.name} has no variant ${String(value)}`);
  }
  return index;
}

export function encodeAttributeValue(
  binding: ThreadSpanBufferBinding,
  field: ThreadAttributeField,
  value: ExtractedScopeValue,
): bigint {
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
      return BigInt(smallAttributeCell(binding, field, value));
  }
}

export function storeAttributeCell(
  cells: ThreadSpanCells<ThreadSpanBufferBinding>,
  binding: ThreadSpanBufferBinding,
  field: ThreadAttributeField,
  row: number,
  value: ThreadLaneScalar,
): void {
  if (row === NO_ROW || value === null || value === undefined) return;
  switch (field.kind) {
    case KIND_NUMBER:
      if (typeof value !== 'number') throw new TypeError(`${field.name} expects number`);
      cells.storeNumber(field.index, row, value);
      return;
    case KIND_UINT64:
      if (typeof value !== 'bigint') throw new TypeError(`${field.name} expects bigint`);
      cells.storeUint64(field.index, row, value);
      return;
    case KIND_BOOLEAN:
      if (typeof value !== 'boolean') throw new TypeError(`${field.name} expects boolean`);
      cells.storeUint32(field.index, row, value ? 1 : 0);
      return;
    default:
      cells.storeUint32(field.index, row, smallAttributeCell(binding, field, value));
  }
}

export function syncThreadSpanScope(view: ThreadSpanView, attributes: object): void {
  const hadScope = view._scopeValues !== EMPTY_THREAD_SCOPE;
  const next: Record<string, ThreadLaneScalar> = hadScope ? { ...view._scopeValues } : {};
  view.currentRows();
  const scoped = view.state === SPAN_OPEN;
  let mayHaveKeys = hadScope;
  for (const key of Object.keys(attributes)) {
    const extracted = extractScopeValue(attributes, key);
    if (extracted === null) {
      delete next[key];
    } else if (extracted !== undefined && extracted !== INVALID_SCOPE_VALUE) {
      next[key] = extracted;
      mayHaveKeys = true;
    }
    const field = view.fields.get(key);
    if (!scoped || field === undefined || extracted === undefined) continue;
    if (extracted === null) {
      view.binding.setScope(view.spanId, field.ordinal, 0, 0n);
      continue;
    }
    view.binding.setScope(view.spanId, field.ordinal, field.kind, encodeAttributeValue(view.binding, field, extracted));
  }
  view._scopeValues = mayHaveKeys && Object.keys(next).length > 0 ? Object.freeze(next) : EMPTY_THREAD_SCOPE;
}

export function installBaseThreadSpanViewPrototype(
  ViewCtor: typeof ThreadSpanView,
  requireFn: (value: AnySpanBuffer) => ThreadSpanView,
): void {
  const appenders: PhysicalAppenders = Object.freeze({
    writeSpanStart(buffer: AnySpanBuffer, name: string | number): void {
      (buffer instanceof ViewCtor ? buffer : requireFn(buffer)).openSpan(name);
    },
    writeSpanEnd(buffer: AnySpanBuffer, entryType: number): void {
      (buffer instanceof ViewCtor ? buffer : requireFn(buffer)).end(entryType);
    },
    writeLogEntry(buffer: AnySpanBuffer, entryType: number): number {
      return (buffer instanceof ViewCtor ? buffer : requireFn(buffer)).beginLog(entryType);
    },
  });
  const appendLogEntry: TimestampAppendPrimitive = (_traceRoot, buffer, entryType) =>
    (buffer instanceof ViewCtor ? buffer : requireFn(buffer)).beginLog(entryType);

  Object.defineProperties(ViewCtor.prototype, {
    error_code: {
      value(this: ThreadSpanView, _pos: number, val: string): ThreadSpanView {
        this.currentRows();
        return this.writeNamed('error_code', this.completionRow, val);
      },
      writable: true,
      configurable: true,
    },
    retry_attempt: {
      value(this: ThreadSpanView, _pos: number, val: number): ThreadSpanView {
        this.currentRows();
        return this.writeNamed('retry_attempt', this.lastRow, val);
      },
      writable: true,
      configurable: true,
    },
    retry_delay_ms: {
      value(this: ThreadSpanView, _pos: number, val: number): ThreadSpanView {
        this.currentRows();
        return this.writeNamed('retry_delay_ms', this.lastRow, val);
      },
      writable: true,
      configurable: true,
    },
    exception_stack: {
      value(this: ThreadSpanView, _pos: number, val: string): ThreadSpanView {
        this.currentRows();
        return this.writeNamed('exception_stack', this.completionRow, val);
      },
      writable: true,
      configurable: true,
    },
    ff_value: {
      value(this: ThreadSpanView, _pos: number, val: string): ThreadSpanView {
        this.currentRows();
        return this.writeNamed('ff_value', this.lastRow, val);
      },
      writable: true,
      configurable: true,
    },
    uint64_value: {
      value(this: ThreadSpanView, _pos: number, val: bigint): ThreadSpanView {
        this.currentRows();
        return this.writeNamed('uint64_value', this.lastRow, val);
      },
      writable: true,
      configurable: true,
    },
    getOrCreateOverflow: {
      value(this: ThreadSpanView): AnySpanBuffer {
        return this;
      },
      writable: true,
      configurable: true,
    },
    _sealStats: {
      value(this: ThreadSpanView): void {
        this._statsSealed = true;
      },
      writable: true,
      configurable: true,
    },
    _sealStatsChain: {
      value(this: ThreadSpanView): void {
        this._statsSealed = true;
      },
      writable: true,
      configurable: true,
    },
    getColumnIfAllocated: {
      value(): undefined {
        return undefined;
      },
      writable: true,
      configurable: true,
    },
    getNullsIfAllocated: {
      value(): undefined {
        return undefined;
      },
      writable: true,
      configurable: true,
    },
    copyThreadIdTo: {
      value(this: ThreadSpanView, dest: Uint8Array, offset: number): void {
        if (this.thread_id === getThreadId()) {
          copyProcessThreadIdTo(dest, offset);
          return;
        }
        let bits = this.thread_id;
        for (let i = 0; i < 8; i++) {
          dest[offset + i] = Number(bits & 0xffn);
          bits >>= 8n;
        }
      },
      writable: true,
      configurable: true,
    },
    copyParentThreadIdTo: {
      value(this: ThreadSpanView, dest: Uint8Array, offset: number): void {
        let bits = this.parent_thread_id;
        for (let i = 0; i < 8; i++) {
          dest[offset + i] = Number(bits & 0xffn);
          bits >>= 8n;
        }
      },
      writable: true,
      configurable: true,
    },
    isParentOf: {
      value(this: ThreadSpanView, other: AnySpanBuffer): boolean {
        return other._parent === this;
      },
      writable: true,
      configurable: true,
    },
    isChildOf: {
      value(this: ThreadSpanView, other: AnySpanBuffer): boolean {
        return this._parent === other;
      },
      writable: true,
      configurable: true,
    },
    [THREAD_SPAN_VIEW]: { value: true },
    _isThreadView: { value: true },
    thread_id: {
      get(this: ThreadSpanView): bigint {
        return this._threadId;
      },
      configurable: true,
    },
    pendingLine: { value: 0, writable: true, configurable: true },
    pendingEntryType: { value: undefined, writable: true, configurable: true },
    _statsSealed: { value: false, writable: true, configurable: true },
    _statsReservedRows: { value: 2, writable: true, configurable: true },
    _line0: { value: 0, writable: true, configurable: true },
    parent_span_id: { value: 0, writable: true, configurable: true },
    parent_thread_id: { value: 0n, writable: true, configurable: true },
    _hasParent: { value: false, writable: true, configurable: true },
    _r2: { value: -2, writable: true, configurable: true },
    _r3: { value: -2, writable: true, configurable: true },
    _r4: { value: -2, writable: true, configurable: true },
    _r5: { value: -2, writable: true, configurable: true },
    _capacity: { value: Number.MAX_SAFE_INTEGER },
    _messageLayoutFamily: { value: 'mixed' },
    _messagePhysicalLayout: { value: 'current' },
    _appenders: { value: appenders },
    _appendLogEntry: { value: appendLogEntry },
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
  installLazySystemLaneAccessors(ViewCtor.prototype);
}
