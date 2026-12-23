/**
 * Thread-view-aware fluent attribute setter codegen for compiled `SpanLogger` classes.
 *
 * Emits a 1-branch `if (_buf._isThreadView)` fast path invoking `SchemaBoundThreadSpanView`'s
 * specialized prototype writer directly (`_buf.<col>(idx, value)`), bypassing lazy
 * `Proxy` allocation, C++ `Proxy::Set` traps, integer-to-string index boxing,
 * `NULL_SINK` bitmap writes, and 8-bit boolean diff scans while preserving the
 * exact `arrow-builder` TypedArray/Array lane body for JS and WASM `SpanBuffer`s.
 */

import type { ColumnEntry } from '@smoothbricks/arrow-builder';
import { storageLaneOf } from '../../schema/typeGuards.js';
import { isThreadSystemColumn } from '../../wasm/schemaBlob.js';

const EXTENSION_SYSTEM_METHODS = new Set([
  'message',
  'line',
  'error_code',
  'exception_stack',
  'ff_value',
  'uint64_value',
]);

export function generateThreadFastColumnSetters(
  schemaFields: readonly ColumnEntry[],
  eagerColumns: readonly string[],
  enumFieldNames: ReadonlySet<string>,
): string {
  const preallocated = new Set(eagerColumns);
  const setters: string[] = [];

  for (const [fieldName, fieldSchema] of schemaFields) {
    if (enumFieldNames.has(fieldName) || EXTENSION_SYSTEM_METHODS.has(fieldName) || isThreadSystemColumn(fieldName)) {
      continue;
    }
    const lane = storageLaneOf(fieldSchema);
    if (lane !== 'number' && lane !== 'bigUint64' && lane !== 'boolean' && lane !== 'category' && lane !== 'text') {
      continue;
    }
    const isEager = fieldSchema.hints.eager;
    const isPre = !isEager && preallocated.has(fieldName);
    const valuesProp = isPre ? `_${fieldName}_values` : `${fieldName}_values`;
    const nullsProp = isPre ? `_${fieldName}_nulls` : `${fieldName}_nulls`;

    if (lane === 'boolean') {
      const nullStmt = isEager ? '' : `\n      _buf.${nullsProp}[byteIdx] |= bitMask;`;
      setters.push(`
    ${fieldName}(value) {
      const _buf = this._state._buffer;
      const idx = _buf._writeIndex - 1;
      if (_buf._isThreadView) {
        _buf.${fieldName}(idx, !!value);
        return this;
      }
      const byteIdx = idx >>> 3;
      const bitMask = 1 << (idx & 7);${nullStmt}
      if (value) {
        _buf.${valuesProp}[byteIdx] |= bitMask;
      } else {
        _buf.${valuesProp}[byteIdx] &= ~bitMask;
      }
      return this;
    }`);
      continue;
    }

    const nullStmt = isEager ? '' : `\n      _buf.${nullsProp}[idx >>> 3] |= (1 << (idx & 7));`;
    setters.push(`
    ${fieldName}(value) {
      const _buf = this._state._buffer;
      const idx = _buf._writeIndex - 1;
      if (_buf._isThreadView) {
        _buf.${fieldName}(idx, value);
        return this;
      }${nullStmt}
      _buf.${valuesProp}[idx] = value;
      return this;
    }`);
  }

  return setters.join('\n');
}
