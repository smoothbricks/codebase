/**
 * Compiled (`new Function`) schema-specific class generator for `WasmSpanBuffer`.
 *
 * Mirrors `../wasmSpanBufferClosureMaterializer.ts` (`wasmSpanBuffer-materializer-parity.test.ts`).
 */

import type { MessageLayoutFamily, MessagePhysicalLayout } from '../../runtimeHint.js';
import { WASM_NO_LAYOUT_OFFSET, WASM_SPAN_IDENTITY_CHILD, WASM_SPAN_IDENTITY_ROOT } from '../wasmAllocator.js';
import type { WasmColumnMeta } from '../wasmSpanBuffer.js';

const EMPTY_COLUMN_PTRS = new Int32Array(0);

const INLINE_ENSURE_VIEWS =
  "if (this._descriptor.state !== 'live' || this._viewVersion === 0 || this._timestampView.byteLength === 0) this._ensureWasmViews();";

function generateColumnInit(columnMeta: readonly WasmColumnMeta[]): string {
  const lines: string[] = [];
  for (const col of columnMeta) {
    if (col.name === 'message' || col.sizeClass !== 'string') continue;
    if (col.isSchemaEager) {
      lines.push(`this._${col.name}_values = new Array(this._capacity);`);
    } else if (col.isPreallocated) {
      lines.push(`this._${col.name}_values = new Array(this._capacity);`);
      lines.push(`this._${col.name}_nulls = new Uint8Array((this._capacity + 7) >>> 3);`);
    } else {
      lines.push(`this._${col.name}_values = undefined;`);
      lines.push(`this._${col.name}_nulls = undefined;`);
    }
  }
  return lines.join('\n    ');
}

function generateNumericViewBinding(col: WasmColumnMeta, layoutIndex: number): string {
  const arrayType =
    col.schemaType === 'number'
      ? 'Float64Array'
      : col.schemaType === 'bigUint64'
        ? 'BigUint64Array'
        : col.sizeClass === '1b'
          ? 'Uint8Array'
          : 'Float64Array';
  return `const column = this._layout.columns[${layoutIndex}];
      const familyPtr = this._familyPtrs[column.family];
      this._${col.name}_nulls = new Uint8Array(memory, familyPtr + column.nullOffset, column.nullByteLength);
      this._${col.name}_values = new ${arrayType}(memory, familyPtr + column.valueOffset, this._capacity);
      this._columnPtrs[${col.columnIndex}] = familyPtr + column.nullOffset;`;
}

function generateEnsureNumericView(col: WasmColumnMeta, layoutIndex: number): string {
  if (col.isSchemaEager || col.isPreallocated) return '';
  return `if (this._columnPtrs[${col.columnIndex}] === -1) {
      const memory = this._allocator.u8.buffer;
      ${generateNumericViewBinding(col, layoutIndex)}
    }`;
}

function generateNumericSetter(col: WasmColumnMeta, layoutIndex: number): string {
  const ensureView = generateEnsureNumericView(col, layoutIndex);
  const validity = col.isSchemaEager
    ? `this._${col.name}_values[idx] = value;`
    : `if (value == null) {
      this._${col.name}_nulls[idx >>> 3] &= ~(1 << (idx & 7));
    } else {
      this._${col.name}_nulls[idx >>> 3] |= 1 << (idx & 7);
      this._${col.name}_values[idx] = value;
    }`;
  return `${col.name}(idx, value) {
    ${INLINE_ENSURE_VIEWS}
    ${ensureView}
    ${validity}
    return this;
  }`;
}

function generateNumericValuesGetter(col: WasmColumnMeta, layoutIndex: number): string {
  return `get ${col.name}_values() {
    ${INLINE_ENSURE_VIEWS}
    ${generateEnsureNumericView(col, layoutIndex)}
    return this._${col.name}_values;
  }`;
}

function generateNumericNullsGetter(col: WasmColumnMeta, layoutIndex: number): string {
  if (col.isSchemaEager) {
    return `get ${col.name}_nulls() { return undefined; }`;
  }
  return `get ${col.name}_nulls() {
    ${INLINE_ENSURE_VIEWS}
    ${generateEnsureNumericView(col, layoutIndex)}
    return this._${col.name}_nulls;
  }`;
}

function generateViewRefresh(
  columnMeta: readonly WasmColumnMeta[],
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
): string {
  const lines = [
    'const memory = this._allocator.u8.buffer;',
    'this._timestampView = new BigInt64Array(memory, this._systemPtr, this._capacity);',
  ];
  if (messagePhysicalLayout === 'packed') {
    lines.push(
      'this.__rowHeadersView = new Uint32Array(memory, this._systemPtr + this._layout.system.rowHeaderOffset, this._capacity);',
    );
  } else {
    lines.push(
      'this._entryTypeView = new Uint8Array(memory, this._systemPtr + this._layout.system.entryTypeOffset, this._capacity);',
    );
    if (messageLayoutFamily !== 'dynamic-only') {
      if (messagePhysicalLayout === 'current') {
        lines.push(
          'this.__messageIdsView = new Uint16Array(memory, this._systemPtr + this._layout.system.messageIdOffset, this._capacity);',
        );
      } else {
        lines.push(
          'this.__logHeadersView = new Uint32Array(memory, this._systemPtr + this._layout.system.messageDenseIndexOffset, this._capacity);',
        );
      }
    }
  }
  lines.push(`if (!this._identityOwner) {
      const identitySource = this._identitySource;
      if (!identitySource) throw new Error('Overflow buffer requires an identity owner');
      identitySource._ensureWasmViews();
    }
    this.__identityView = undefined;
    this.__identityData = undefined;`);
  let layoutIndex = 0;
  for (const col of columnMeta) {
    if (col.sizeClass === 'string' || col.name === 'message') continue;
    const binding = generateNumericViewBinding(col, layoutIndex);
    if (col.isSchemaEager || col.isPreallocated) {
      lines.push(`{ ${binding} }`);
    } else {
      lines.push(`if (this._columnPtrs[${col.columnIndex}] !== -1) { ${binding} }`);
    }
    layoutIndex++;
  }
  lines.push('this._viewVersion = version;', 'this._descriptor.memoryVersion = version;');
  return lines.join('\n    ');
}

function generateColumnLookup(columnMeta: readonly WasmColumnMeta[], nulls: boolean): string {
  const cases: string[] = [];
  for (const col of columnMeta) {
    if (col.name === 'message') continue;
    if (nulls && col.isSchemaEager) cases.push(`case ${col.columnIndex}: return undefined;`);
    else {
      const property = nulls ? `_${col.name}_nulls` : `_${col.name}_values`;
      cases.push(`case ${col.columnIndex}: return this.${property};`);
    }
  }
  return `switch (columnIndex) { ${cases.join(' ')} default: return undefined; }`;
}

function generateEnsureStringStorage(col: WasmColumnMeta): string {
  if (col.isSchemaEager || col.isPreallocated) return '';
  return `if (this._${col.name}_values === undefined) {
      this._${col.name}_values = new Array(this._capacity);
      this._${col.name}_nulls = new Uint8Array((this._capacity + 7) >>> 3);
    }`;
}

function generateStringSetter(col: WasmColumnMeta): string {
  const ensureStorage = generateEnsureStringStorage(col);
  if (col.isSchemaEager) {
    return `${col.name}(idx, value) {
    if (this._descriptor.state !== 'live') throw new Error('Cannot write a released WASM buffer');
    this._${col.name}_values[idx] = value;
    return this;
  }`;
  }
  if (col.isPreallocated) {
    return `${col.name}(idx, value) {
    if (this._descriptor.state !== 'live') throw new Error('Cannot write a released WASM buffer');
    if (value == null) this._${col.name}_nulls[idx >>> 3] &= ~(1 << (idx & 7));
    else {
      this._${col.name}_values[idx] = value;
      this._${col.name}_nulls[idx >>> 3] |= 1 << (idx & 7);
    }
    return this;
  }`;
  }
  return `${col.name}(idx, value) {
    if (this._descriptor.state !== 'live') throw new Error('Cannot write a released WASM buffer');
    ${ensureStorage}
    if (value == null) {
      this._${col.name}_nulls[idx >>> 3] &= ~(1 << (idx & 7));
    } else {
      this._${col.name}_values[idx] = value;
      this._${col.name}_nulls[idx >>> 3] |= 1 << (idx & 7);
    }
    return this;
  }`;
}

function generateStringValuesGetter(col: WasmColumnMeta): string {
  const ensureStorage = generateEnsureStringStorage(col);
  return `get ${col.name}_values() {
    if (this._descriptor.state !== 'live') throw new Error('Cannot read a released WASM buffer');
    ${ensureStorage}
    return this._${col.name}_values;
  }`;
}

function generateStringNullsGetter(col: WasmColumnMeta): string {
  if (col.isSchemaEager) {
    return `get ${col.name}_nulls() {
    return undefined;
  }`;
  }
  const ensureStorage = generateEnsureStringStorage(col);
  return `get ${col.name}_nulls() {
    if (this._descriptor.state !== 'live') throw new Error('Cannot read a released WASM buffer');
    ${ensureStorage}
    return this._${col.name}_nulls;
  }`;
}

function generateColumnMethods(columnMeta: readonly WasmColumnMeta[]): string {
  const methods: string[] = [];
  let layoutIndex = 0;
  for (const col of columnMeta) {
    if (col.name === 'message') continue;
    if (col.sizeClass === 'string') {
      methods.push(generateStringSetter(col));
      methods.push(generateStringValuesGetter(col));
      methods.push(generateStringNullsGetter(col));
    } else {
      methods.push(generateNumericSetter(col, layoutIndex));
      methods.push(generateNumericValuesGetter(col, layoutIndex));
      methods.push(generateNumericNullsGetter(col, layoutIndex));
      layoutIndex++;
    }
  }
  return methods.join('\n\n  ');
}

export function compileWasmSpanBufferClass(
  columnMeta: readonly WasmColumnMeta[],
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
): unknown {
  const unallocatedTemplate = columnMeta.length === 0 ? EMPTY_COLUMN_PTRS : new Int32Array(columnMeta.length).fill(-1);
  const colPtrInit = columnMeta.length === 0 ? 'colPtrTemplate' : 'new Int32Array(colPtrTemplate)';
  const hasEagerNumeric = columnMeta.some(
    (c) => c.name !== 'message' && c.sizeClass !== 'string' && (c.isSchemaEager || c.isPreallocated),
  );
  const eagerRefreshSnippet = hasEagerNumeric
    ? `try {
      this._refreshViews(this._allocator.refreshViews());
    } catch (error) {
      this.free();
      throw error;
    }`
    : '';

  const classCode = `
class WasmSpanBuffer {
  constructor(opts) {
    this._allocator = opts.allocator;
    this._capacity = opts.capacity;
    this._logSchema = opts.logSchema;
    this._parent = opts._parent ?? null;
    this._nodeIndex = 4294967295;
    this._topologyGeneration = 0;
    this._overflow = null;
    this._overflowWriteIndex = 0;
    this._layout = opts._layout;
    if (this._layout.messageLayoutFamily !== '${messageLayoutFamily}') {
      throw new TypeError('WASM layout descriptor does not match its generated message family');
    }
    if (this._layout.messagePhysicalLayout !== '${messagePhysicalLayout}') {
      throw new TypeError('WASM layout descriptor does not match its generated physical layout');
    }

    this._traceRoot = opts._traceRoot;
    this._scopeValues = opts._scopeValues;
    this._opMetadata = opts._opMetadata;
    this._callsiteMetadata = opts._callsiteMetadata;
    this._vocabularyGeneration = opts._vocabularyGeneration;
    this._statsSealed = false;
    this._statsReservedRows = 2;
    this._columnPtrs = ${colPtrInit};
    ${
      messageLayoutFamily === 'static-only'
        ? `this._spanName = undefined;
    this._terminalMessage = undefined;`
        : messageLayoutFamily === 'dynamic-only'
          ? `this._spanName = undefined;
    this._message = new Array(opts.capacity);`
          : 'this._message = new Array(opts.capacity);'
    }
    ${generateColumnInit(columnMeta)}

    const identityMode = opts._identityMode ?? 'root';
    this._identityOwner = identityMode !== 'overflow';
    this._identitySource = identityMode === 'overflow' ? opts._identitySource : undefined;
    const superblock = this._identityOwner ? this._layout.spanSuperblock : this._layout.overflowSuperblock;
    this._allocationByteLength = superblock.byteLength;
    if (identityMode === 'overflow') {
      if (!this._identitySource) throw new Error('Overflow buffer requires an identity owner');
      this._allocationPtr = opts.allocator.createOverflowSpan(superblock.byteLength);
      this._identityPtr = this._identitySource._identityPtr;
    } else {
      const traceRootPtr = opts._traceRoot._traceRootPtr;
      if (!Number.isInteger(traceRootPtr) || traceRootPtr <= 0) {
        throw new TypeError('WASM span requires a live WasmTraceRoot');
      }
      const traceIdBytes = identityMode === 'root' ? opts._traceRoot._traceIdBytes : undefined;
      this._allocationPtr = opts.allocator.createAndStartSpan(
        identityMode === 'child' ? ${WASM_SPAN_IDENTITY_CHILD} : ${WASM_SPAN_IDENTITY_ROOT},
        traceIdBytes?.length ?? 0,
        superblock.byteLength,
        superblock.systemOffset,
        this._layout.system.entryTypeOffset ?? ${WASM_NO_LAYOUT_OFFSET},
        this._layout.system.rowHeaderOffset ?? ${WASM_NO_LAYOUT_OFFSET},
        traceRootPtr,
      );
      this._identityPtr = this._allocationPtr;
      if (this._allocationPtr !== 0 && traceIdBytes !== undefined) {
        opts.allocator.u8.set(traceIdBytes, this._identityPtr + 9);
      }
    }
    if (this._allocationPtr === 0) throw new Error('WASM span superblock allocation failed');

    const allocPtr = this._allocationPtr;
    this._systemPtr = allocPtr + superblock.systemOffset;
    const familyOffsets = superblock.familyOffsets;
    this._familyPtrs = {
      u8: familyOffsets.u8 !== 0 ? allocPtr + familyOffsets.u8 : 0,
      u32: familyOffsets.u32 !== 0 ? allocPtr + familyOffsets.u32 : 0,
      f64: familyOffsets.f64 !== 0 ? allocPtr + familyOffsets.f64 : 0,
    };
    this._threadId = this._identitySource?._threadId ?? opts._parent?._threadId ?? opts.allocator.readThreadId();
    this._spanId = this._identitySource?._spanId ?? opts.allocator.u32[(this._identityPtr + 4) >>> 2];
    this._viewVersion = 0;
    this._spanStartedAtAllocation = this._identityOwner;

    this._descriptor = {
      generation: opts._generation ?? 0,
      kind: identityMode,
      state: 'live',
      layout: this._layout,
      allocationPtr: allocPtr,
      allocationByteLength: this._allocationByteLength,
      systemPtr: this._systemPtr,
      familyPtrs: this._familyPtrs,
      identityPtr: this._identityPtr,
      ownsIdentity: this._identityOwner,
      memoryVersion: this._allocator.memoryVersion,
      parent: opts._parent?._descriptor,
    };
    ${eagerRefreshSnippet}
  }

  _refreshViews(version) {
    ${generateViewRefresh(columnMeta, messageLayoutFamily, messagePhysicalLayout)}
  }

  _getWasmColumnValue(columnIndex) {
    ${generateColumnLookup(columnMeta, false)}
  }

  _getWasmColumnNulls(columnIndex) {
    ${generateColumnLookup(columnMeta, true)}
  }

  ${generateColumnMethods(columnMeta)}
}

return WasmSpanBuffer;
`;
  // oxlint-disable-next-line react-doctor/no-eval -- JIT codegen compiles static schema class template
  const factory: unknown = new Function('colPtrTemplate', classCode);
  if (typeof factory !== 'function') throw new Error('Expected WasmSpanBuffer factory function');
  return factory(unallocatedTemplate);
}
