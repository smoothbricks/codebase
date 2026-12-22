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
 * One per binding, created with it, so no span pays for views. When `capacity`
 * is a power of two (8, 16, 64, 128, …), block and row-in-block indices use
 * single-cycle bitshift and mask (`row >>> capShift`, `row & capMask`) and a
 * dedicated `_block0` fast slot instead of repeated floating-point division and
 * modulo per attribute store.
 */
export class ThreadSpanCells<B extends ThreadSpanViewBinding = FullThreadSpanBufferBinding> {
  readonly binding: B;
  refusedSpans = 0;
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
    const block = this.capMask >= 0 ? row >>> this.capShift : Math.floor(row / this.capacity);
    const cached = block === 0 ? this._block0 : this.blocks[block];
    if (cached !== undefined && cached.bytes.byteLength !== 0) return cached;
    return this.loadBlock(block);
  }

  /** Word index of `field`'s value cell for `row`. */
  word(field: number, row: number): number {
    const local = this.capMask >= 0 ? row & this.capMask : row % this.capacity;
    return field * this.stride + local;
  }

  /** Mark `field` valid at `row` in the block `views` covers. */
  valid(views: CellViews, field: number, row: number): void {
    const local = this.capMask >= 0 ? row & this.capMask : row % this.capacity;
    views.bytes[((field * this.stride + this.capacity) << 3) + (local >>> 3)] |= 1 << (local & 7);
  }

  storeNumber(field: number, row: number, value: number): void {
    let block: number;
    let local: number;
    if (this.capMask >= 0) {
      block = row >>> this.capShift;
      local = row & this.capMask;
    } else {
      block = Math.floor(row / this.capacity);
      local = row - block * this.capacity;
    }
    let v = block === 0 ? this._block0 : this.blocks[block];
    if (v === undefined || v.bytes.byteLength === 0) v = this.loadBlock(block);
    const fieldBase = field * this.stride;
    v.f64[fieldBase + local] = value;
    v.bytes[((fieldBase + this.capacity) << 3) + (local >>> 3)] |= 1 << (local & 7);
  }

  storeUint64(field: number, row: number, value: bigint): void {
    let block: number;
    let local: number;
    if (this.capMask >= 0) {
      block = row >>> this.capShift;
      local = row & this.capMask;
    } else {
      block = Math.floor(row / this.capacity);
      local = row - block * this.capacity;
    }
    let v = block === 0 ? this._block0 : this.blocks[block];
    if (v === undefined || v.bytes.byteLength === 0) v = this.loadBlock(block);
    const fieldBase = field * this.stride;
    v.u64[fieldBase + local] = value;
    v.bytes[((fieldBase + this.capacity) << 3) + (local >>> 3)] |= 1 << (local & 7);
  }

  /** Boolean, intern-ordinal and enum-index cells: the low half of the word. */
  storeUint32(field: number, row: number, value: number): void {
    let block: number;
    let local: number;
    if (this.capMask >= 0) {
      block = row >>> this.capShift;
      local = row & this.capMask;
    } else {
      block = Math.floor(row / this.capacity);
      local = row - block * this.capacity;
    }
    let v = block === 0 ? this._block0 : this.blocks[block];
    if (v === undefined || v.bytes.byteLength === 0) v = this.loadBlock(block);
    const fieldBase = field * this.stride;
    v.u32[(fieldBase + local) << 1] = value;
    v.bytes[((fieldBase + this.capacity) << 3) + (local >>> 3)] |= 1 << (local & 7);
  }
}

export type ThreadLaneScalar = string | number | bigint | boolean | null | undefined;

/**
 * Write-only indexable sink forwarding `lane[i] = v` into the row store.
 * Fast-paths single-digit (`'0'..'9'`) and multi-digit ASCII indices via
 * charCode check before string/float conversion.
 */
export function laneProxy<A extends object>(target: A, write: (index: number, value: ThreadLaneScalar) => void): A {
  let highWater = 0;
  return new Proxy(target, {
    get(obj, prop, receiver) {
      if (prop === 'length') return highWater;
      return Reflect.get(obj, prop, receiver);
    },
    set(obj, prop, value: ThreadLaneScalar) {
      if (typeof prop === 'string') {
        const c0 = prop.charCodeAt(0);
        if (c0 >= 48 && c0 <= 57) {
          if (prop.length === 1) {
            const index = c0 - 48;
            write(index, value);
            if (index >= highWater) highWater = index + 1;
            return true;
          }
          const index = +prop;
          if (Number.isInteger(index) && index >= 0) {
            write(index, value);
            if (index >= highWater) highWater = index + 1;
            return true;
          }
        } else if (prop === 'length') {
          highWater = Number(value);
          return true;
        }
      }
      Reflect.set(obj, prop, value);
      return true;
    },
  });
}
