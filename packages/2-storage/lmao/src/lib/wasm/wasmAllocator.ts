/**
 * TypeScript wrapper for the WASM allocator.
 *
 * Implements spec 01q: WASM Memory Architecture for SpanBuffer Storage
 *
 * The allocator provides O(1) alloc/free via freelists with memory reuse.
 * Each OpContext may have a different capacity - capacity is passed to each call.
 *
 * Buddy Allocation:
 * - Blocks are organized by tier (capacity 8, 16, 32, 64, 128, 256, 512)
 * - When freelist is empty, splits from larger tier
 * - When freeing, merges with adjacent blocks if both are free (address-based buddy merge)
 *
 * Spec link (88): realizes specs/lmao/01q_wasm_memory_architecture.md#smoo/lmao!n/wasm-mem (TS allocator wrapper).
 */

//#region smoo/lmao!n/wasm-mem.ts-allocator

// =============================================================================
// Types
// =============================================================================

export interface WasmMemoryEpochPin {
  readonly buffer: ArrayBuffer;
  readonly version: number;
  readonly released: boolean;
  release(): void;
}

export const WASM_SPAN_IDENTITY_ROOT = 0;
export const WASM_SPAN_IDENTITY_CHILD = 1;
export const WASM_NO_LAYOUT_OFFSET = 0xffffffff;

export interface WasmAllocator {
  /** The underlying WASM memory */
  readonly memory: WebAssembly.Memory;
  /** Monotonic version of the current linear-memory ArrayBuffer. */
  readonly memoryVersion: number;
  /** Refresh canonical allocator views after growth and return memoryVersion. */
  refreshViews(): number;
  /** Pin the current linear-memory backing epoch for borrowed Arrow views. */
  pinMemoryEpoch(): WasmMemoryEpochPin;

  /** Cached views (recreated after grow, but pre-sized to avoid grow for benchmarks) */
  readonly u8: Uint8Array;
  readonly u32: Uint32Array;
  readonly i64: BigInt64Array;
  readonly f64: Float64Array;

  /** Default capacity for convenience methods */
  readonly capacity: number;

  /** Initialize allocator header (call once) */
  init(): void;

  /** Reset all freelists (for testing/benchmarking) */
  reset(): void;

  /** Allocate and release an exact logical byte extent with explicit alignment. */
  allocExact(byteLength: number, alignment: number): number;
  freeExact(offset: number, byteLength: number, alignment: number): void;
  /**
   * Allocate one root/child superblock and pre-arm its lifecycle rows in one
   * WASM call. All offsets are immutable compile/startup layout constants.
   */
  createAndStartSpan(
    identityMode: typeof WASM_SPAN_IDENTITY_ROOT | typeof WASM_SPAN_IDENTITY_CHILD,
    traceIdLength: number,
    superblockByteLength: number,
    systemOffset: number,
    entryTypeOffset: number,
    rowHeaderOffset: number,
    traceRootPtr: number,
  ): number;
  /** Allocate one storage-only overflow superblock in one WASM call. */
  createOverflowSpan(superblockByteLength: number): number;
  /** Release one root, child, or overflow superblock. */
  freeSpanSuperblock(offset: number, byteLength: number): void;

  // Span lifecycle (writes timestamp + entry_type)
  spanStart(systemPtr: number, identityPtr: number, traceRootPtr: number, capacity?: number): void;
  spanEndOk(systemPtr: number, traceRootPtr: number, capacity?: number): void;
  spanEndErr(systemPtr: number, traceRootPtr: number, capacity?: number): void;
  /** Write log entry, bump writeIndex, return idx written to */
  writeLogEntry(
    systemPtr: number,
    identityPtr: number,
    traceRootPtr: number,
    entryType: number,
    capacity?: number,
  ): number;

  // TraceRoot initialization
  initTraceRoot(traceRootPtr: number): void;

  // Debug/introspection
  getBumpPtr(): number;
  getAllocCount(): number;
  getFreeCount(): number;

  // Reading (for Arrow conversion)
  readTimestamp(systemPtr: number, rowIdx: number): bigint;
  readEntryType(systemPtr: number, rowIdx: number, capacity?: number): number;
  readWriteIndex(identityPtr: number): number;
  readColF64(colOffset: number, rowIdx: number, capacity?: number): number;
  readColIsValid(colOffset: number, rowIdx: number): number;

  // Thread ID management
  setThreadId(high: number, low: number): void;
  getThreadIdHigh(): number;
  getThreadIdLow(): number;
  /** The header's thread id, read from linear memory without a WASM call. */
  readThreadId(): bigint;
  isThreadIdSet(): number;
  getSpanIdCounter(): number;

  // Identity block operations (thread_id is global in header, use getThreadIdHigh/Low)
  allocIdentityRootForJsWrite(traceIdLen: number): bigint;
  allocIdentityChild(): number;
  freeIdentity(offset: number): void;
  readIdentitySpanId(identityPtr: number): number;
  readIdentityTraceIdLen(identityPtr: number): number;
  getIdentityTraceIdPtr(identityPtr: number): number;

  // Freelist statistics (O(1) - cascading stats stored in HEAD block)
  getFreelistLen(sizeClass: SizeClass, capacity?: number): number;
  getFreelistReuseCount(sizeClass: SizeClass, capacity?: number): number;
  getFreelistSplitCount(sizeClass: SizeClass, capacity?: number): number;
  getFreelistMergeCount(sizeClass: SizeClass, capacity?: number): number;
}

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

// =============================================================================
// WASM export names consumed by the TypeScript wrapper
// =============================================================================

interface WasmExports {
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

  // Thread ID management
  set_thread_id(high: number, low: number): void;
  get_thread_id_high(): number;
  get_thread_id_low(): number;
  is_thread_id_set(): number;
  get_span_id_counter(): number;

  // Identity block operations (thread_id is global, use get_thread_id_high/low)
  alloc_identity_root_for_js_write(traceIdLen: number): bigint;
  alloc_identity_child(): number;
  free_identity(offset: number): void;
  read_identity_span_id(identityPtr: number): number;
  read_identity_trace_id_len(identityPtr: number): number;
  get_identity_trace_id_ptr(identityPtr: number): number;

  // Freelist statistics (O(1) - cascading stats stored in HEAD block)
  get_freelist_len(sizeClass: number, capacity: number): number;
  get_freelist_reuse_count(sizeClass: number, capacity: number): number;
  get_freelist_split_count(sizeClass: number, capacity: number): number;
  get_freelist_merge_count(sizeClass: number, capacity: number): number;
}

function isWasmExports(value: unknown): value is WasmExports {
  if (typeof value !== 'object' || value === null) {
    return false;
  }

  return (
    typeof Reflect.get(value, 'init') === 'function' &&
    typeof Reflect.get(value, 'header_ptr') === 'function' &&
    typeof Reflect.get(value, 'alloc_exact') === 'function' &&
    typeof Reflect.get(value, 'create_and_start_span') === 'function' &&
    typeof Reflect.get(value, 'create_overflow_span') === 'function' &&
    typeof Reflect.get(value, 'free_span_superblock') === 'function'
  );
}

// =============================================================================
// Implementation
// =============================================================================

const MIN_INITIAL_PAGES = 17; // ~1MB - matches WASM module minimum
const DEFAULT_MAX_PAGES = 16384; // 1GB max (can grow up to this)
const DEFAULT_CAPACITY = 64;
/** Byte offset of the u64 `thread_id` in `lmao_arena::Header`. */
const HEADER_THREAD_ID_OFFSET = 24;

/**
 * Create typed views over WASM memory.
 * Must be called after memory creation and after any grow().
 */
function createViews(memory: WebAssembly.Memory) {
  return {
    u8: new Uint8Array(memory.buffer),
    u32: new Uint32Array(memory.buffer),
    i64: new BigInt64Array(memory.buffer),
    f64: new Float64Array(memory.buffer),
  };
}

/**
 * Create WasmAllocator from instantiated WASM module.
 */
function wrapWasmInstance(instance: WebAssembly.Instance, memory: WebAssembly.Memory, capacity: number): WasmAllocator {
  if (!isWasmExports(instance.exports)) {
    throw new Error('allocator.wasm exports did not match the expected ABI');
  }
  const exports = instance.exports;
  let views = createViews(memory);
  let currentBuffer = memory.buffer;
  let memoryVersion = 1;
  let memoryEpochPins = 0;

  const refreshViews = (): number => {
    if (memory.buffer !== currentBuffer) {
      if (memoryEpochPins !== 0) {
        throw new Error('WASM memory grew while an Arrow lease pinned the previous epoch');
      }
      currentBuffer = memory.buffer;
      views = createViews(memory);
      memoryVersion++;
    }
    return memoryVersion;
  };

  // Initialize the allocator header
  exports.init();
  // The header is a static of the module, so its address is fixed for the
  // instance's lifetime; the thread id is two little-endian u32 words there.
  const threadIdLowWord = (exports.header_ptr() + HEADER_THREAD_ID_OFFSET) >>> 2;
  let cachedThreadId: bigint | null = null;

  return {
    memory,
    capacity,
    get memoryVersion() {
      return refreshViews();
    },
    refreshViews,
    pinMemoryEpoch() {
      const version = refreshViews();
      const buffer = currentBuffer;
      memoryEpochPins++;
      let released = false;
      return {
        buffer,
        version,
        get released() {
          return released;
        },
        release() {
          if (released) return;
          released = true;
          memoryEpochPins--;
        },
      };
    },

    get u8() {
      refreshViews();
      return views.u8;
    },
    get u32() {
      refreshViews();
      return views.u32;
    },
    get i64() {
      refreshViews();
      return views.i64;
    },
    get f64() {
      refreshViews();
      return views.f64;
    },

    init: () => {
      cachedThreadId = null;
      exports.init();
    },
    reset: () => {
      cachedThreadId = null;
      exports.reset();
    },
    allocExact: exports.alloc_exact,
    freeExact: exports.free_exact,
    createAndStartSpan: (
      identityMode,
      traceIdLength,
      superblockByteLength,
      systemOffset,
      entryTypeOffset,
      rowHeaderOffset,
      traceRootPtr,
    ) => {
      const offset = exports.create_and_start_span(
        identityMode,
        traceIdLength,
        superblockByteLength,
        systemOffset,
        entryTypeOffset,
        rowHeaderOffset,
        traceRootPtr,
      );
      refreshViews();
      return offset;
    },
    createOverflowSpan: (superblockByteLength) => {
      const offset = exports.create_overflow_span(superblockByteLength);
      refreshViews();
      return offset;
    },
    freeSpanSuperblock: exports.free_span_superblock,

    // Span lifecycle with optional capacity
    spanStart: (systemPtr, identityPtr, traceRootPtr, cap = capacity) =>
      exports.span_start(systemPtr, identityPtr, traceRootPtr, cap),
    spanEndOk: (systemPtr, traceRootPtr, cap = capacity) => exports.span_end_ok(systemPtr, traceRootPtr, cap),
    spanEndErr: (systemPtr, traceRootPtr, cap = capacity) => exports.span_end_err(systemPtr, traceRootPtr, cap),
    writeLogEntry: (systemPtr, identityPtr, traceRootPtr, entryType, cap = capacity) =>
      exports.write_log_entry(systemPtr, identityPtr, traceRootPtr, entryType, cap),

    initTraceRoot: exports.init_trace_root,

    getBumpPtr: exports.get_bump_ptr,
    getAllocCount: exports.get_alloc_count,
    getFreeCount: exports.get_free_count,

    readTimestamp: exports.read_timestamp,
    readEntryType: (systemPtr, rowIdx, cap = capacity) => exports.read_entry_type(systemPtr, rowIdx, cap),
    readWriteIndex: exports.read_write_index,
    readColF64: (colOffset, rowIdx, cap = capacity) => exports.read_col_f64(colOffset, rowIdx, cap),
    readColIsValid: exports.read_col_is_valid,

    // Thread ID management
    setThreadId: (high, low) => {
      cachedThreadId = null;
      exports.set_thread_id(high, low);
    },
    getThreadIdHigh: exports.get_thread_id_high,
    getThreadIdLow: exports.get_thread_id_low,
    readThreadId() {
      if (cachedThreadId !== null) return cachedThreadId;
      refreshViews();
      cachedThreadId = (BigInt(views.u32[threadIdLowWord + 1]) << 32n) | BigInt(views.u32[threadIdLowWord]);
      return cachedThreadId;
    },
    isThreadIdSet: exports.is_thread_id_set,
    getSpanIdCounter: exports.get_span_id_counter,

    // Identity block operations (thread_id is global, use getThreadIdHigh/Low)
    allocIdentityRootForJsWrite: exports.alloc_identity_root_for_js_write,
    allocIdentityChild: exports.alloc_identity_child,
    freeIdentity: exports.free_identity,
    readIdentitySpanId: exports.read_identity_span_id,
    readIdentityTraceIdLen: exports.read_identity_trace_id_len,
    getIdentityTraceIdPtr: exports.get_identity_trace_id_ptr,

    // Freelist statistics with optional capacity
    getFreelistLen: (sizeClass, cap = capacity) => exports.get_freelist_len(sizeClass, cap),
    getFreelistReuseCount: (sizeClass, cap = capacity) => exports.get_freelist_reuse_count(sizeClass, cap),
    getFreelistSplitCount: (sizeClass, cap = capacity) => exports.get_freelist_split_count(sizeClass, cap),
    getFreelistMergeCount: (sizeClass, cap = capacity) => exports.get_freelist_merge_count(sizeClass, cap),
  };
}

/**
 * Create imports object for WASM instantiation.
 */
function createImports(memory: WebAssembly.Memory) {
  return {
    env: {
      memory,
      performanceNow: () => performance.now(),
      dateNow: () => Date.now(),
    },
  };
}

// Cache for compiled WASM module (shared across all allocators)
// This eliminates recompilation cost in benchmarks and production
let cachedWasmModule: WebAssembly.Module | null = null;

// The shipped Rust allocator is the only supported artifact, always under this name: a checkout and a published
// package differ in the directory it sits in, never in the file, and Node and browser loading share
// selectWasmArtifact, so the choice between those directories cannot drift by environment.
const WASM_ARTIFACT_NAME = 'allocator.wasm';

// The allocator crate's tracked source entry. `files` publishes dist/ and never crates/, so a package that holds it
// is a checkout and one that lacks it is installed, or a snapshot of an installed one. src/index.ts cannot say so
// here: lmao publishes src/ for its bun and development exports.
const SOURCE_ENTRY = 'crates/lmao-wasm/src/lib.rs';

export function wasmPackageRoot(moduleUrl: string): URL {
  // The emitter preserves src/ and the shared crate inputs under dist/ts/.
  return new URL(moduleUrl.includes('/dist/ts/src/') ? '../../../../../' : '../../../', moduleUrl);
}

/** Only an absent source entry selects the shipping profile; other HTTP failures remain failures. */
export function sourceEntryStatus(status: number): 'present' | 'absent' | 'error' {
  if (status >= 200 && status < 300) return 'present';
  return status === 404 ? 'absent' : 'error';
}

async function holdsTrackedSource(entry: URL): Promise<boolean> {
  try {
    if (entry.protocol === 'file:') {
      const { access } = await import('node:fs/promises');
      await access(entry);
      return true;
    }
    // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a HEAD request for this module's own source entry on the page's origin; a hung page load ends with the page
    const response = await fetch(entry, { method: 'HEAD' });
    const status = sourceEntryStatus(response.status);
    if (status === 'error') throw new Error(`HTTP ${response.status}`);
    return status === 'present';
  } catch (cause) {
    if (entry.protocol === 'file:' && cause instanceof Error && Reflect.get(cause, 'code') === 'ENOENT') return false;
    throw new Error(`Could not check source authority at ${entry.href}.`, { cause });
  }
}

/** The build of allocator.wasm a package runs, and the Nx target that writes it where a checkout builds it. */
export interface WasmArtifact {
  readonly url: URL;
  /** `lmao:cargo-wasm` in a checkout; `null` for an installed package, which ships its build. */
  readonly producer: string | null;
}

/**
 * Which build a package loads, by source authority (packages/nx-plugin/README.md, "Cargo profiles").
 * A package holding its crate's tracked source entry is a checkout: it loads its own dev build,
 * .cache/wasm-dev/allocator.wasm, even through its compiled dist/ts, because those are the bytes its sources and
 * tests describe. Any other package loads the shipped build, dist/allocator.wasm. Neither stands in for the other:
 * whichever is selected and absent is an error. The I/O shell supplies source presence, not an artifact probe.
 */
export function selectWasmArtifact(root: URL, holdsSource: boolean): WasmArtifact {
  return holdsSource
    ? { url: new URL(`.cache/wasm-dev/${WASM_ARTIFACT_NAME}`, root), producer: 'lmao:cargo-wasm' }
    : { url: new URL(`dist/${WASM_ARTIFACT_NAME}`, root), producer: null };
}

/** The selected build is absent: name it and what writes it. */
function missingArtifact(artifact: WasmArtifact, cause: unknown): Error {
  const remedy =
    artifact.producer === null
      ? ' Reinstall @smoothbricks/lmao, whose dist/ ships it.'
      : ` Run "nx run ${artifact.producer}".`;
  return new Error(`Could not load ${WASM_ARTIFACT_NAME} from ${artifact.url.href}.${remedy}`, { cause });
}

/**
 * Load WASM bytes - handles both Node.js and browser environments.
 *
 * Node asks the filesystem whether this package holds its unpublished source entry; a browser probes the same
 * entry with HEAD. Only absence selects the shipping build. An app that bundles the library stages the artifact as
 * a static asset and hands the compiled module to createWasmAllocatorSync or createThreadBufferStrategy
 * (lmao-expo-benchmark's prepare-web-wasm target stages the dev build as public/allocator.wasm).
 */
async function loadWasmBytes(): Promise<ArrayBuffer> {
  const root = wasmPackageRoot(import.meta.url);
  const holdsSource = await holdsTrackedSource(new URL(SOURCE_ENTRY, root));
  const artifact = selectWasmArtifact(root, holdsSource);
  // Try Node.js first
  if (typeof process !== 'undefined' && process.versions?.node) {
    const { readFile } = await import('node:fs/promises');

    const buffer = await readFile(artifact.url).catch((cause: unknown) => {
      throw missingArtifact(artifact, cause);
    });
    // Create a proper ArrayBuffer from the Node.js Buffer
    const arrayBuffer = new ArrayBuffer(buffer.byteLength);
    new Uint8Array(arrayBuffer).set(buffer);
    return arrayBuffer;
  }

  try {
    // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: this module's selected wasm artifact on the page's origin, loaded the way its scripts are; a hung page load ends with the page
    const response = await fetch(artifact.url);
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    return await response.arrayBuffer();
  } catch (cause) {
    throw missingArtifact(artifact, cause);
  }
}

/**
 * Get compiled WASM module (cached after first load).
 */
export async function getWasmModule(): Promise<WebAssembly.Module> {
  if (cachedWasmModule) {
    return cachedWasmModule;
  }

  const wasmBytes = await loadWasmBytes();
  cachedWasmModule = await WebAssembly.compile(wasmBytes);
  return cachedWasmModule;
}

/**
 * Create a WASM allocator instance.
 *
 * The allocator uses freelist for O(1) alloc/free with memory reuse.
 * Buddy allocation enables efficient memory management across different capacities.
 */
export async function createWasmAllocator(options?: WasmAllocatorOptions): Promise<WasmAllocator> {
  const initialPages = Math.max(options?.initialPages ?? MIN_INITIAL_PAGES, MIN_INITIAL_PAGES);
  const maxPages = Math.max(options?.maxPages ?? DEFAULT_MAX_PAGES, initialPages);
  const capacity = options?.capacity ?? DEFAULT_CAPACITY;

  // Create memory
  const memory = new WebAssembly.Memory({
    initial: initialPages,
    maximum: maxPages,
  });

  // Get cached compiled module (only compiles once)
  const module = await getWasmModule();

  // Instantiate with our memory
  const imports = createImports(memory);
  const instance = await WebAssembly.instantiate(module, imports);

  return wrapWasmInstance(instance, memory, capacity);
}

/**
 * Synchronous version for when WASM is pre-loaded.
 */
export function createWasmAllocatorSync(wasmModule: WebAssembly.Module, options?: WasmAllocatorOptions): WasmAllocator {
  const initialPages = Math.max(options?.initialPages ?? MIN_INITIAL_PAGES, MIN_INITIAL_PAGES);
  const maxPages = Math.max(options?.maxPages ?? DEFAULT_MAX_PAGES, initialPages);
  const capacity = options?.capacity ?? DEFAULT_CAPACITY;

  // Create memory
  const memory = new WebAssembly.Memory({
    initial: initialPages,
    maximum: maxPages,
  });

  // Instantiate with our memory
  const imports = createImports(memory);
  const instance = new WebAssembly.Instance(wasmModule, imports);

  return wrapWasmInstance(instance, memory, capacity);
}
//#endregion smoo/lmao!n/wasm-mem.ts-allocator
