/**
 * Public interfaces, size-class ABI discriminants, and raw WASM export contract
 * for the `lmao_arena` WASM allocator (`specs/lmao/01q_wasm_memory_architecture.md`).
 */

export interface WasmMemoryEpochPin {
  readonly buffer: ArrayBuffer;
  readonly version: number;
  readonly released: boolean;
  release(): void;
}

export const WASM_SPAN_IDENTITY_ROOT = 0;
export const WASM_SPAN_IDENTITY_CHILD = 1;
export const WASM_NO_LAYOUT_OFFSET = 0xffffffff;

export const MIN_INITIAL_PAGES = 17; // ~1MB - matches WASM module minimum
export const DEFAULT_MAX_PAGES = 16384; // 1GB max (can grow up to this)
export const DEFAULT_CAPACITY = 64;
/** Byte offset of the u64 `thread_id` in `lmao_arena::Header`. */
export const HEADER_THREAD_ID_OFFSET = 24;

/**
 * Size class discriminants shared with the allocator ABI (`lmao_arena::SizeClass`).
 * Identity blocks use a separate header freelist, not a fifth size class.
 */
export enum SizeClass {
  SpanSystem = 0,
  Col1B = 1,
  Col4B = 2,
  Col8B = 3,
}

export interface WasmAllocatorOptions {
  /** Initial memory pages (64KB each). Values below the module minimum are clamped. */
  initialPages?: number;
  /** Maximum memory pages. Values below the effective initial page count are clamped. */
  maxPages?: number;
  /** Default capacity (rows per span buffer). Default: 64 */
  capacity?: number;
}

/** The build of allocator.wasm a package runs, and the Nx target that writes it where a checkout builds it. */
export interface WasmArtifact {
  readonly url: URL;
  /** `lmao:cargo-wasm` in a checkout; `null` for an installed package, which ships its build. */
  readonly producer: string | null;
}

export interface WasmAllocator {
  readonly memory: WebAssembly.Memory;
  readonly memoryVersion: number;
  refreshViews(): number;
  pinMemoryEpoch(): WasmMemoryEpochPin;

  readonly u8: Uint8Array<ArrayBuffer>;
  readonly u32: Uint32Array<ArrayBuffer>;
  readonly i64: BigInt64Array<ArrayBuffer>;
  readonly f64: Float64Array<ArrayBuffer>;
  readonly capacity: number;

  init(): void;
  reset(): void;

  allocExact(byteLength: number, alignment: number): number;
  freeExact(offset: number, byteLength: number, alignment: number): void;
  createAndStartSpan(
    identityMode: typeof WASM_SPAN_IDENTITY_ROOT | typeof WASM_SPAN_IDENTITY_CHILD,
    traceIdLength: number,
    superblockByteLength: number,
    systemOffset: number,
    entryTypeOffset: number,
    rowHeaderOffset: number,
    traceRootPtr: number,
  ): number;
  createOverflowSpan(superblockByteLength: number): number;
  freeSpanSuperblock(offset: number, byteLength: number): void;

  spanStart(systemPtr: number, identityPtr: number, traceRootPtr: number, capacity?: number): void;
  spanEndOk(systemPtr: number, traceRootPtr: number, capacity?: number): void;
  spanEndErr(systemPtr: number, traceRootPtr: number, capacity?: number): void;
  writeLogEntry(
    systemPtr: number,
    identityPtr: number,
    traceRootPtr: number,
    entryType: number,
    capacity?: number,
  ): number;

  initTraceRoot(traceRootPtr: number): void;

  getBumpPtr(): number;
  getAllocCount(): number;
  getFreeCount(): number;

  readTimestamp(systemPtr: number, rowIdx: number): bigint;
  readEntryType(systemPtr: number, rowIdx: number, capacity?: number): number;
  readWriteIndex(identityPtr: number): number;
  readColF64(colOffset: number, rowIdx: number, capacity?: number): number;
  readColIsValid(colOffset: number, rowIdx: number): number;

  setThreadId(high: number, low: number): void;
  getThreadIdHigh(): number;
  getThreadIdLow(): number;
  readThreadId(): bigint;
  isThreadIdSet(): number;
  getSpanIdCounter(): number;

  allocIdentityRootForJsWrite(traceIdLen: number): bigint;
  allocIdentityChild(): number;
  freeIdentity(offset: number): void;
  readIdentitySpanId(identityPtr: number): number;
  readIdentityTraceIdLen(identityPtr: number): number;
  getIdentityTraceIdPtr(identityPtr: number): number;

  getFreelistLen(sizeClass: SizeClass, capacity?: number): number;
  getFreelistReuseCount(sizeClass: SizeClass, capacity?: number): number;
  getFreelistSplitCount(sizeClass: SizeClass, capacity?: number): number;
  getFreelistMergeCount(sizeClass: SizeClass, capacity?: number): number;
}

export interface WasmExports {
  init(): void;
  reset(): void;
  alloc_exact(byteLength: number, alignment: number): number;
  free_exact(offset: number, byteLength: number, alignment: number): void;
  create_and_start_span(
    identityMode: number,
    traceIdLength: number,
    superblockByteLength: number,
    systemOffset: number,
    entryTypeOffset: number,
    rowHeaderOffset: number,
    traceRootPtr: number,
  ): number;
  create_overflow_span(superblockByteLength: number): number;
  free_span_superblock(offset: number, byteLength: number): void;

  span_start(systemPtr: number, identityPtr: number, traceRootPtr: number, capacity: number): void;
  span_end_ok(systemPtr: number, traceRootPtr: number, capacity: number): void;
  span_end_err(systemPtr: number, traceRootPtr: number, capacity: number): void;
  write_log_entry(
    systemPtr: number,
    identityPtr: number,
    traceRootPtr: number,
    entryType: number,
    capacity: number,
  ): number;

  write_col_f64(colOffset: number, rowIdx: number, value: number, capacity: number): number;
  write_col_u32(colOffset: number, rowIdx: number, value: number, capacity: number): number;
  write_col_u8(colOffset: number, rowIdx: number, value: number, capacity: number): number;

  init_trace_root(traceRootPtr: number): void;

  header_ptr(): number;
  get_bump_ptr(): number;
  get_alloc_count(): number;
  get_free_count(): number;

  read_timestamp(systemPtr: number, rowIdx: number): bigint;
  read_entry_type(systemPtr: number, rowIdx: number, capacity: number): number;
  read_write_index(identityPtr: number): number;
  read_col_f64(colOffset: number, rowIdx: number, capacity: number): number;
  read_col_is_valid(colOffset: number, rowIdx: number): number;

  set_thread_id(high: number, low: number): void;
  get_thread_id_high(): number;
  get_thread_id_low(): number;
  is_thread_id_set(): number;
  get_span_id_counter(): number;

  alloc_identity_root_for_js_write(traceIdLen: number): bigint;
  alloc_identity_child(): number;
  free_identity(offset: number): void;
  read_identity_span_id(identityPtr: number): number;
  read_identity_trace_id_len(identityPtr: number): number;
  get_identity_trace_id_ptr(identityPtr: number): number;

  get_freelist_len(sizeClass: number, capacity: number): number;
  get_freelist_reuse_count(sizeClass: number, capacity: number): number;
  get_freelist_split_count(sizeClass: number, capacity: number): number;
  get_freelist_merge_count(sizeClass: number, capacity: number): number;
}
