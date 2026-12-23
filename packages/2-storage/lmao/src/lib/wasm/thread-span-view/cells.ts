/**
 * Shared TypedArray attribute-cell writer, zero-allocation prototype sinks,
 * and fast indexed write-only lane proxies for {@link ThreadSpanView}.
 *
 * Kept free of `node:*` builtins and `allocator.wasm` host loaders so
 * `ThreadBufferStrategy` bundles cleanly across every runtime provider.
 */

import {
  attributeCellStride,
  type ThreadSpanBufferBinding as FullThreadSpanBufferBinding,
} from '../threadSpanBuffer.js';

export type ThreadSpanViewBinding = Pick<
  FullThreadSpanBufferBinding,
  | 'capacity'
  | 'rowGeneration'
  | 'intern'
  | 'openSpan'
  | 'end'
  | 'setCompletionMessage'
  | 'appendLog'
  | 'appendLogStatic'
  | 'setScope'
  | 'spanStartRow'
  | 'attributeCells'
>;

/** Null-lane sink size: covers any row index a single span can reach. */
export const NULL_LANE_BYTES = 8192;

/**
 * Shared `${name}_nulls` write-only sink. Validity lives in the row store's
 * attribute cells; generated loggers keep their unconditional
 * `${name}_nulls[i >>> 3] |= …` store without per-span allocation.
 */
export const NULL_SINK = new Uint8Array(NULL_LANE_BYTES);

export const NULL_SINK_DESCRIPTOR: PropertyDescriptor = {
  value: NULL_SINK,
  writable: false,
  configurable: true,
  enumerable: false,
};

/** Shared prototype placeholders satisfying SpanBuffer structural fields with 0 per-span allocations. */
export const DUMMY_SYSTEM = new ArrayBuffer(8);
export const DUMMY_IDENTITY = new Uint8Array(12);
export const FLOAT64_SINK = new Float64Array(1);
export const UINT64_SINK = new BigUint64Array(1);
export const EMPTY_UINT16 = new Uint16Array(0);
export const SHARED_MSG_TARGET: (string | undefined)[] = [];

const f64Scratch = new DataView(new ArrayBuffer(8));

export function f64Bits(value: number): bigint {
  f64Scratch.setFloat64(0, value, true);
  return f64Scratch.getBigUint64(0, true);
}

/** Typed views over one block's attribute cells — four names for the same bytes. */
export interface CellViews {
  readonly bytes: Uint8Array;
  readonly f64: Float64Array;
  readonly u64: BigUint64Array;
  readonly u32: Uint32Array;
}

/**
 * Stores attribute values straight into a row store's cells.
 *
 * Block-0 rows (`row < capacity`) use a single integer bound check (`local = row`)
 * with zero shifts, masks, or divisions regardless of whether `capacity` is a
 * power of two; multi-block indices use bitshift/mask on power-of-two capacities.
 */
export class ThreadSpanCells<B extends ThreadSpanViewBinding = FullThreadSpanBufferBinding> {
  readonly binding: B;
  refusedSpans = 0;
  _vocabRowGen = -1;
  _vocabOrdinals: (number | undefined)[] = [];
  private readonly capacity: number;
  private readonly capMask: number;
  private readonly capShift: number;
  private readonly stride: number;
  private _block0: CellViews | undefined;
  private readonly blocks: (CellViews | undefined)[] = [];

  constructor(binding: B) {
    this.binding = binding;
    const capacity = binding.capacity;
    this.capacity = capacity;
    const isPow2 = capacity > 0 && (capacity & (capacity - 1)) === 0;
    this.capMask = isPow2 ? capacity - 1 : -1;
    this.capShift = isPow2 ? 31 - Math.clz32(capacity) : -1;
    this.stride = attributeCellStride(capacity);
  }

  private loadBlock(block: number): CellViews {
    const cached = block === 0 ? this._block0 : this.blocks[block];
    if (cached !== undefined && cached.bytes.byteLength !== 0) return cached;
    const bytes = this.binding.attributeCells(block);
    if (bytes === undefined) throw new Error(`thread span buffer has no attribute cells for block ${block}`);
    const words = bytes.byteLength >>> 3;
    const views: CellViews = {
      bytes,
      f64: new Float64Array(bytes.buffer, bytes.byteOffset, words),
      u64: new BigUint64Array(bytes.buffer, bytes.byteOffset, words),
      u32: new Uint32Array(bytes.buffer, bytes.byteOffset, words << 1),
    };
    if (block === 0) this._block0 = views;
    this.blocks[block] = views;
    return views;
  }

  /**
   * The views over the block holding `row`, derived on first touch and again
   * only when a Wasm memory growth detached them.
   */
  views(row: number): CellViews {
    if (row < this.capacity) {
      const b0 = this._block0;
      return b0 !== undefined && b0.bytes.byteLength !== 0 ? b0 : this.loadBlock(0);
    }
    const block = this.capMask >= 0 ? row >>> this.capShift : Math.floor(row / this.capacity);
    const cached = this.blocks[block];
    if (cached !== undefined && cached.bytes.byteLength !== 0) return cached;
    return this.loadBlock(block);
  }

  /** Word index of `field`'s value cell for `row`. */
  word(field: number, row: number): number {
    const local = row < this.capacity ? row : this.capMask >= 0 ? row & this.capMask : row % this.capacity;
    return field * this.stride + local;
  }

  /** Mark `field` valid at `row` in the block `views` covers. */
  valid(views: CellViews, field: number, row: number): void {
    const local = row < this.capacity ? row : this.capMask >= 0 ? row & this.capMask : row % this.capacity;
    views.bytes[((field * this.stride + this.capacity) << 3) + (local >>> 3)] |= 1 << (local & 7);
  }

  storeNumber(field: number, row: number, value: number): void {
    let v: CellViews | undefined;
    let local: number;
    if (row < this.capacity) {
      local = row;
      v = this._block0;
      if (v === undefined || v.bytes.byteLength === 0) v = this.loadBlock(0);
    } else {
      let block: number;
      if (this.capMask >= 0) {
        block = row >>> this.capShift;
        local = row & this.capMask;
      } else {
        block = Math.floor(row / this.capacity);
        local = row - block * this.capacity;
      }
      v = this.blocks[block];
      if (v === undefined || v.bytes.byteLength === 0) v = this.loadBlock(block);
    }
    const fieldBase = field * this.stride;
    v.f64[fieldBase + local] = value;
    v.bytes[((fieldBase + this.capacity) << 3) + (local >>> 3)] |= 1 << (local & 7);
  }

  storeUint64(field: number, row: number, value: bigint): void {
    let v: CellViews | undefined;
    let local: number;
    if (row < this.capacity) {
      local = row;
      v = this._block0;
      if (v === undefined || v.bytes.byteLength === 0) v = this.loadBlock(0);
    } else {
      let block: number;
      if (this.capMask >= 0) {
        block = row >>> this.capShift;
        local = row & this.capMask;
      } else {
        block = Math.floor(row / this.capacity);
        local = row - block * this.capacity;
      }
      v = this.blocks[block];
      if (v === undefined || v.bytes.byteLength === 0) v = this.loadBlock(block);
    }
    const fieldBase = field * this.stride;
    v.u64[fieldBase + local] = value;
    v.bytes[((fieldBase + this.capacity) << 3) + (local >>> 3)] |= 1 << (local & 7);
  }

  /** Boolean, intern-ordinal and enum-index cells: the low half of the word. */
  storeUint32(field: number, row: number, value: number): void {
    let v: CellViews | undefined;
    let local: number;
    if (row < this.capacity) {
      local = row;
      v = this._block0;
      if (v === undefined || v.bytes.byteLength === 0) v = this.loadBlock(0);
    } else {
      let block: number;
      if (this.capMask >= 0) {
        block = row >>> this.capShift;
        local = row & this.capMask;
      } else {
        block = Math.floor(row / this.capacity);
        local = row - block * this.capacity;
      }
      v = this.blocks[block];
      if (v === undefined || v.bytes.byteLength === 0) v = this.loadBlock(block);
    }
    const fieldBase = field * this.stride;
    v.u32[(fieldBase + local) << 1] = value;
    v.bytes[((fieldBase + this.capacity) << 3) + (local >>> 3)] |= 1 << (local & 7);
  }
}

export type ThreadLaneScalar = string | number | bigint | boolean | null | undefined;

/** Parse non-negative integer property keys with 1- and 2-digit charCode fast paths (`0..99`). */
export function parseNonNegIndex(prop: string): number {
  const len = prop.length;
  if (len === 0) return -1;
  const c0 = prop.charCodeAt(0);
  if (c0 < 48 || c0 > 57) return -1;
  if (len === 1) return c0 - 48;
  if (len === 2) {
    const c1 = prop.charCodeAt(1);
    return c1 >= 48 && c1 <= 57 ? (c0 - 48) * 10 + (c1 - 48) : -1;
  }
  const index = +prop;
  return Number.isInteger(index) && index >= 0 ? index : -1;
}

/**
 * Write-only indexable sink forwarding `lane[i] = v` into the row store.
 * Fast-paths 1-digit (`0..9`) and 2-digit (`10..99`) ASCII indices via integer
 * charCode arithmetic without float parsing.
 */
class IndexedLaneHandler<A extends object> implements ProxyHandler<A> {
  highWater = 0;
  readonly write: (index: number, value: ThreadLaneScalar) => void;

  constructor(write: (index: number, value: ThreadLaneScalar) => void) {
    this.write = write;
  }

  get(obj: A, prop: string | symbol, receiver: unknown): unknown {
    if (prop === 'length') return this.highWater;
    return Reflect.get(obj, prop, receiver);
  }

  set(obj: A, prop: string | symbol, value: ThreadLaneScalar): boolean {
    if (typeof prop === 'string') {
      const index = parseNonNegIndex(prop);
      if (index >= 0) {
        this.write(index, value);
        if (index >= this.highWater) this.highWater = index + 1;
        return true;
      }
      if (prop === 'length') {
        this.highWater = Number(value);
        return true;
      }
    }
    Reflect.set(obj, prop, value);
    return true;
  }
}

/**
 * Write-only indexable sink forwarding `lane[i] = v` into the row store using a
 * prototype-backed ProxyHandler and 1-/2-digit charCode index fast paths.
 */
export function laneProxy<A extends object>(target: A, write: (index: number, value: ThreadLaneScalar) => void): A {
  return new Proxy(target, new IndexedLaneHandler<A>(write));
}
