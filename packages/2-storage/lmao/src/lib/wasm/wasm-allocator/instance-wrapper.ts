/**
 * Monomorphic `WasmAllocatorImpl` and `WasmMemoryEpochPinImpl` wrappers with
 * zero-C++-crossing `TypedArray.byteLength === 0` detachment checks.
 */

import {
  HEADER_THREAD_ID_OFFSET,
  type SizeClass,
  type WASM_SPAN_IDENTITY_CHILD,
  type WASM_SPAN_IDENTITY_ROOT,
  type WasmAllocator,
  type WasmExports,
  type WasmMemoryEpochPin,
} from './types.js';

/**
 * @establish Verifies the compiled `allocator.wasm` ABI export functions.
 */
function isWasmExports(exports: WebAssembly.Exports): exports is WebAssembly.Exports & WasmExports {
  return (
    'init' in exports &&
    typeof exports.init === 'function' &&
    'header_ptr' in exports &&
    typeof exports.header_ptr === 'function' &&
    'alloc_exact' in exports &&
    typeof exports.alloc_exact === 'function' &&
    'create_and_start_span' in exports &&
    typeof exports.create_and_start_span === 'function' &&
    'create_overflow_span' in exports &&
    typeof exports.create_overflow_span === 'function' &&
    'free_span_superblock' in exports &&
    typeof exports.free_span_superblock === 'function'
  );
}

class WasmMemoryEpochPinImpl implements WasmMemoryEpochPin {
  readonly buffer: ArrayBuffer;
  readonly version: number;
  released = false;
  private readonly _owner: WasmAllocatorImpl;

  constructor(owner: WasmAllocatorImpl, buffer: ArrayBuffer, version: number) {
    this._owner = owner;
    this.buffer = buffer;
    this.version = version;
  }

  release(): void {
    if (this.released) return;
    this.released = true;
    this._owner._decrementEpochPin();
  }
}

class WasmAllocatorImpl implements WasmAllocator {
  readonly memory: WebAssembly.Memory;
  readonly capacity: number;
  private readonly _exports: WasmExports;
  private readonly _threadIdLowWord: number;
  private _currentBuffer: ArrayBuffer;
  private _u8: Uint8Array<ArrayBuffer>;
  private _u32: Uint32Array<ArrayBuffer>;
  private _i64: BigInt64Array<ArrayBuffer>;
  private _f64: Float64Array<ArrayBuffer>;
  private _memoryVersion = 1;
  private _memoryEpochPins = 0;
  private _cachedThreadId: bigint | null = null;

  readonly allocExact: WasmExports['alloc_exact'];
  readonly freeExact: WasmExports['free_exact'];
  readonly freeSpanSuperblock: WasmExports['free_span_superblock'];
  readonly initTraceRoot: WasmExports['init_trace_root'];
  readonly getBumpPtr: WasmExports['get_bump_ptr'];
  readonly getAllocCount: WasmExports['get_alloc_count'];
  readonly getFreeCount: WasmExports['get_free_count'];
  readonly readTimestamp: WasmExports['read_timestamp'];
  readonly readWriteIndex: WasmExports['read_write_index'];
  readonly readColIsValid: WasmExports['read_col_is_valid'];
  readonly getThreadIdHigh: WasmExports['get_thread_id_high'];
  readonly getThreadIdLow: WasmExports['get_thread_id_low'];
  readonly isThreadIdSet: WasmExports['is_thread_id_set'];
  readonly getSpanIdCounter: WasmExports['get_span_id_counter'];
  readonly allocIdentityRootForJsWrite: WasmExports['alloc_identity_root_for_js_write'];
  readonly allocIdentityChild: WasmExports['alloc_identity_child'];
  readonly freeIdentity: WasmExports['free_identity'];
  readonly readIdentitySpanId: WasmExports['read_identity_span_id'];
  readonly readIdentityTraceIdLen: WasmExports['read_identity_trace_id_len'];
  readonly getIdentityTraceIdPtr: WasmExports['get_identity_trace_id_ptr'];

  constructor(exports: WasmExports, memory: WebAssembly.Memory, capacity: number) {
    this._exports = exports;
    this.memory = memory;
    this.capacity = capacity;
    const buf = memory.buffer;
    this._currentBuffer = buf;
    this._u8 = new Uint8Array(buf);
    this._u32 = new Uint32Array(buf);
    this._i64 = new BigInt64Array(buf);
    this._f64 = new Float64Array(buf);

    exports.init();
    this._threadIdLowWord = (exports.header_ptr() + HEADER_THREAD_ID_OFFSET) >>> 2;

    this.allocExact = exports.alloc_exact;
    this.freeExact = exports.free_exact;
    this.freeSpanSuperblock = exports.free_span_superblock;
    this.initTraceRoot = exports.init_trace_root;
    this.getBumpPtr = exports.get_bump_ptr;
    this.getAllocCount = exports.get_alloc_count;
    this.getFreeCount = exports.get_free_count;
    this.readTimestamp = exports.read_timestamp;
    this.readWriteIndex = exports.read_write_index;
    this.readColIsValid = exports.read_col_is_valid;
    this.getThreadIdHigh = exports.get_thread_id_high;
    this.getThreadIdLow = exports.get_thread_id_low;
    this.isThreadIdSet = exports.is_thread_id_set;
    this.getSpanIdCounter = exports.get_span_id_counter;
    this.allocIdentityRootForJsWrite = exports.alloc_identity_root_for_js_write;
    this.allocIdentityChild = exports.alloc_identity_child;
    this.freeIdentity = exports.free_identity;
    this.readIdentitySpanId = exports.read_identity_span_id;
    this.readIdentityTraceIdLen = exports.read_identity_trace_id_len;
    this.getIdentityTraceIdPtr = exports.get_identity_trace_id_ptr;
  }

  private _rebuildDetachedViews(): number {
    if (this._memoryEpochPins !== 0) {
      throw new Error('WASM memory grew while an Arrow lease pinned the previous epoch');
    }
    const buf = this.memory.buffer;
    this._currentBuffer = buf;
    this._u8 = new Uint8Array(buf);
    this._u32 = new Uint32Array(buf);
    this._i64 = new BigInt64Array(buf);
    this._f64 = new Float64Array(buf);
    this._memoryVersion++;
    return this._memoryVersion;
  }

  refreshViews(): number {
    return this._u8.byteLength === 0 ? this._rebuildDetachedViews() : this._memoryVersion;
  }

  get memoryVersion(): number {
    return this._u8.byteLength === 0 ? this._rebuildDetachedViews() : this._memoryVersion;
  }

  _decrementEpochPin(): void {
    this._memoryEpochPins--;
  }

  pinMemoryEpoch(): WasmMemoryEpochPin {
    const version = this._u8.byteLength === 0 ? this._rebuildDetachedViews() : this._memoryVersion;
    this._memoryEpochPins++;
    return new WasmMemoryEpochPinImpl(this, this._currentBuffer, version);
  }

  get u8(): Uint8Array<ArrayBuffer> {
    if (this._u8.byteLength === 0) this._rebuildDetachedViews();
    return this._u8;
  }

  get u32(): Uint32Array<ArrayBuffer> {
    if (this._u8.byteLength === 0) this._rebuildDetachedViews();
    return this._u32;
  }

  get i64(): BigInt64Array<ArrayBuffer> {
    if (this._u8.byteLength === 0) this._rebuildDetachedViews();
    return this._i64;
  }

  get f64(): Float64Array<ArrayBuffer> {
    if (this._u8.byteLength === 0) this._rebuildDetachedViews();
    return this._f64;
  }

  init(): void {
    this._cachedThreadId = null;
    this._exports.init();
  }

  reset(): void {
    this._cachedThreadId = null;
    this._exports.reset();
  }

  createAndStartSpan(
    identityMode: typeof WASM_SPAN_IDENTITY_ROOT | typeof WASM_SPAN_IDENTITY_CHILD,
    traceIdLength: number,
    superblockByteLength: number,
    systemOffset: number,
    entryTypeOffset: number,
    rowHeaderOffset: number,
    traceRootPtr: number,
  ): number {
    const offset = this._exports.create_and_start_span(
      identityMode,
      traceIdLength,
      superblockByteLength,
      systemOffset,
      entryTypeOffset,
      rowHeaderOffset,
      traceRootPtr,
    );
    if (this._u8.byteLength === 0) this._rebuildDetachedViews();
    return offset;
  }

  createOverflowSpan(superblockByteLength: number): number {
    const offset = this._exports.create_overflow_span(superblockByteLength);
    if (this._u8.byteLength === 0) this._rebuildDetachedViews();
    return offset;
  }

  spanStart(systemPtr: number, identityPtr: number, traceRootPtr: number, cap = this.capacity): void {
    this._exports.span_start(systemPtr, identityPtr, traceRootPtr, cap);
  }

  spanEndOk(systemPtr: number, traceRootPtr: number, cap = this.capacity): void {
    this._exports.span_end_ok(systemPtr, traceRootPtr, cap);
  }

  spanEndErr(systemPtr: number, traceRootPtr: number, cap = this.capacity): void {
    this._exports.span_end_err(systemPtr, traceRootPtr, cap);
  }

  writeLogEntry(
    systemPtr: number,
    identityPtr: number,
    traceRootPtr: number,
    entryType: number,
    cap = this.capacity,
  ): number {
    return this._exports.write_log_entry(systemPtr, identityPtr, traceRootPtr, entryType, cap);
  }

  readEntryType(systemPtr: number, rowIdx: number, cap = this.capacity): number {
    return this._exports.read_entry_type(systemPtr, rowIdx, cap);
  }

  readColF64(colOffset: number, rowIdx: number, cap = this.capacity): number {
    return this._exports.read_col_f64(colOffset, rowIdx, cap);
  }

  setThreadId(high: number, low: number): void {
    this._cachedThreadId = null;
    this._exports.set_thread_id(high, low);
  }

  readThreadId(): bigint {
    if (this._cachedThreadId !== null) return this._cachedThreadId;
    if (this._u8.byteLength === 0) this._rebuildDetachedViews();
    const loWord = this._threadIdLowWord;
    this._cachedThreadId = (BigInt(this._u32[loWord + 1] ?? 0) << 32n) | BigInt(this._u32[loWord] ?? 0);
    return this._cachedThreadId;
  }

  getFreelistLen(sizeClass: SizeClass, cap = this.capacity): number {
    return this._exports.get_freelist_len(sizeClass, cap);
  }

  getFreelistReuseCount(sizeClass: SizeClass, cap = this.capacity): number {
    return this._exports.get_freelist_reuse_count(sizeClass, cap);
  }

  getFreelistSplitCount(sizeClass: SizeClass, cap = this.capacity): number {
    return this._exports.get_freelist_split_count(sizeClass, cap);
  }

  getFreelistMergeCount(sizeClass: SizeClass, cap = this.capacity): number {
    return this._exports.get_freelist_merge_count(sizeClass, cap);
  }
}

export function createWasmImports(memory: WebAssembly.Memory): WebAssembly.Imports {
  return {
    env: {
      memory,
      performanceNow: () => performance.now(),
      dateNow: () => Date.now(),
    },
  };
}

export function wrapWasmInstance(
  instance: WebAssembly.Instance,
  memory: WebAssembly.Memory,
  capacity: number,
): WasmAllocator {
  if (!isWasmExports(instance.exports)) {
    throw new Error('allocator.wasm exports did not match the expected ABI');
  }
  return new WasmAllocatorImpl(instance.exports, memory, capacity);
}
