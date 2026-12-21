/**
 * Sound, zero-runtime-cost `declare global` aspect augmentations for built-in
 * JavaScript standard library methods and functions.
 *
 * Import `@smoothbricks/aspects/globals` (or `import type {} from '@smoothbricks/aspects/globals'`)
 * to enable automatic compile-time aspect minting and preservation on standard
 * JS globals (`String`, `Math`, `Number`, `Array`, `ReadonlyArray`,
 * `Int32Array`, `Uint32Array`, `Uint8Array`, `Float64Array`, `Set`, `ReadonlySet`,
 * `Object.keys`, `TextEncoder`, `encodeURI`, `encodeURIComponent`, and
 * `AspectFilterGenerator`).
 *
 * Every signature here is mathematically sound under ECMAScript semantics:
 * - Return types are strict subtypes (`Aspect<T, Tags>` is assignable to `T`).
 * - Operations that do not preserve an aspect (e.g. `filter` does not preserve
 *   `DenseInterval`, `Stride`, or `NonEmpty`) explicitly drop it via `Extract<...>`.
 * - `@aspect` JSDoc tags annotate built-in JS globals with their semantic operator
 *   aspects (`FilterOp`, `ReduceOp`, `MapOp`, `SliceOp`, `IncludesOp`,
 *   `IndexOfOp`, `SortOp`, `EveryOp`, `SomeOp`, `Pure`, `OrderPreserving`,
 *   `SubsetOfInput`, `ContiguousSubsequence`).
 */

import type { Aspect } from './brands.js';
import type {
  Ascii,
  ConstantValue,
  DenseInterval,
  NoAsciiUpper,
  NoC0Control,
  SortedAsc,
  SortedDesc,
  StrictlySorted,
  UniqueKeys,
  Utf8,
} from './bytes.js';
import type { NonNegative } from './numeric.js';
import type { PureFilterGeneratorOp } from './operators.js';

type SlicePreservedAspect =
  | ConstantValue
  | SortedAsc
  | SortedDesc
  | StrictlySorted<'asc'>
  | UniqueKeys
  | DenseInterval
  | 'Int32'
  | 'Uint32'
  | 'Uint8'
  | 'Finite';

type FilterPreservedAspect =
  ConstantValue | SortedAsc | SortedDesc | StrictlySorted<'asc'> | UniqueKeys | 'Int32' | 'Uint32' | 'Uint8' | 'Finite';

type ReversedAspect<A extends string> = A extends SortedAsc
  ? SortedDesc
  : A extends SortedDesc
    ? SortedAsc
    : Extract<A, ConstantValue | UniqueKeys | 'Int32' | 'Uint32' | 'Uint8' | 'Finite'>;

declare global {
  interface String {
    /** Maps every ASCII uppercase letter `A-Z` to `a-z`; preserves `Ascii`. */
    toLowerCase(this: Aspect<string, Ascii>): Aspect<string, Ascii | NoAsciiUpper>;
    /** Maps every ASCII uppercase letter `A-Z` to `a-z`, guaranteeing `NoAsciiUpper`. */
    toLowerCase(): Aspect<string, NoAsciiUpper>;
    /** ES2024: replaces any unpaired UTF-16 surrogates with U+FFFD, guaranteeing `Utf8`. */
    toWellFormed(): Aspect<string, Utf8>;
  }

  interface Math {
    /**
     * 32-bit signed integer multiplication; always returns an `Int32` & `Finite` number.
     * @aspect Pure
     */
    imul(a: number, b: number): Aspect<number, 'Int32' | 'Finite'>;
    /**
     * Leading zero count of a 32-bit uint; always in `0..32` (`Int32 | Uint32 | NonNegative | Finite`).
     * @aspect Pure
     */
    clz32(x: number): Aspect<number, 'Int32' | 'Uint32' | NonNegative | 'Finite'>;
    /**
     * Absolute value of a proven finite number is `NonNegative | Finite`.
     * @aspect Pure
     */
    abs(x: Aspect<number, 'Finite'>): Aspect<number, NonNegative | 'Finite'>;
    /**
     * Identity on proven `Int32` inputs.
     * @aspect Pure
     */
    floor(x: Aspect<number, 'Int32'>): Aspect<number, 'Int32' | 'Finite'>;
    /**
     * Identity on proven `Int32` inputs.
     * @aspect Pure
     */
    ceil(x: Aspect<number, 'Int32'>): Aspect<number, 'Int32' | 'Finite'>;
    /**
     * Identity on proven `Int32` inputs.
     * @aspect Pure
     */
    trunc(x: Aspect<number, 'Int32'>): Aspect<number, 'Int32' | 'Finite'>;
    /**
     * Identity on proven `Int32` inputs.
     * @aspect Pure
     */
    round(x: Aspect<number, 'Int32'>): Aspect<number, 'Int32' | 'Finite'>;
    /**
     * Minimum of two values sharing aspect `A` preserves `A` (`min(a, b) in {a, b}`).
     * @aspect Pure
     */
    min<A extends string>(a: Aspect<number, A>, b: Aspect<number, A>): Aspect<number, A>;
    /**
     * Maximum of two values sharing aspect `A` preserves `A` (`max(a, b) in {a, b}`).
     * @aspect Pure
     */
    max<A extends string>(a: Aspect<number, A>, b: Aspect<number, A>): Aspect<number, A>;
  }

  /** @establish Finite, SafeInt */
  interface NumberConstructor {
    /**
     * Narrows number values to `Aspect<number, 'Finite'>`.
     * @establish Finite
     */
    isFinite(number: number): number is Aspect<number, 'Finite'>;
    /**
     * Narrows unknown values to `Aspect<number, 'Finite'>`.
     * @establish Finite
     */
    isFinite(number: unknown): number is Aspect<number, 'Finite'>;
    /**
     * Narrows number values to `Aspect<number, 'Finite'>`.
     * @establish Finite
     */
    isInteger(number: number): number is Aspect<number, 'Finite'>;
    /**
     * Narrows unknown values to `Aspect<number, 'Finite'>`.
     * @establish Finite
     */
    isInteger(number: unknown): number is Aspect<number, 'Finite'>;
    /**
     * Narrows number values to `Aspect<number, 'SafeInt' | 'Finite'>`.
     * @establish SafeInt, Finite
     */
    isSafeInteger(number: number): number is Aspect<number, 'SafeInt' | 'Finite'>;
    /**
     * Narrows unknown values to `Aspect<number, 'SafeInt' | 'Finite'>`.
     * @establish SafeInt, Finite
     */
    isSafeInteger(number: unknown): number is Aspect<number, 'SafeInt' | 'Finite'>;
  }

  interface ReadonlyArray<T> {
    /**
     * Contiguous slice preserves constant-run, order, uniqueness, dense-interval, and element-domain aspects.
     * @aspect SliceOp Pure OrderPreserving SubsetOfInput ContiguousSubsequence
     */
    slice<A extends string>(
      this: Aspect<readonly T[], A>,
      start?: number,
      end?: number,
    ): Aspect<T[], Extract<A, SlicePreservedAspect>>;
    /**
     * Order-preserving subset filter preserves constant-run, order, uniqueness, and element-domain aspects
     * (drops `DenseInterval`, `Stride`, and `NonEmpty`).
     * @aspect FilterOp Pure OrderPreserving SubsetOfInput
     */
    filter<A extends string>(
      this: Aspect<readonly T[], A>,
      predicate: (value: T, index: number, array: readonly T[]) => unknown,
      thisArg?: unknown,
    ): Aspect<T[], Extract<A, FilterPreservedAspect>>;
    /**
     * Reversing an array flips `SortedAsc <-> SortedDesc` while preserving `ConstantValue`, `UniqueKeys`,
     * and element-domain aspects.
     */
    toReversed<A extends string>(this: Aspect<readonly T[], A>): Aspect<T[], ReversedAspect<A>>;
    /** @aspect IncludesOp Pure */
    includes(searchElement: T, fromIndex?: number): boolean;
    /** @aspect IndexOfOp Pure */
    indexOf(searchElement: T, fromIndex?: number): number;
    /** @aspect MapOp Pure */
    map<U>(callbackfn: (value: T, index: number, array: readonly T[]) => U, thisArg?: unknown): U[];
    /** @aspect ReduceOp Pure */
    reduce<U>(
      callbackfn: (previousValue: U, currentValue: T, currentIndex: number, array: readonly T[]) => U,
      initialValue: U,
    ): U;
    /** @aspect EveryOp Pure */
    every(predicate: (value: T, index: number, array: readonly T[]) => unknown, thisArg?: unknown): boolean;
    /** @aspect SomeOp Pure */
    some(predicate: (value: T, index: number, array: readonly T[]) => unknown, thisArg?: unknown): boolean;
  }

  interface Array<T> {
    /**
     * Contiguous slice preserves constant-run, order, uniqueness, dense-interval, and element-domain aspects.
     * @aspect SliceOp Pure OrderPreserving SubsetOfInput ContiguousSubsequence
     */
    slice<A extends string>(
      this: Aspect<readonly T[], A>,
      start?: number,
      end?: number,
    ): Aspect<T[], Extract<A, SlicePreservedAspect>>;
    /**
     * Order-preserving subset filter preserves constant-run, order, uniqueness, and element-domain aspects
     * (drops `DenseInterval`, `Stride`, and `NonEmpty`).
     * @aspect FilterOp Pure OrderPreserving SubsetOfInput
     */
    filter<A extends string>(
      this: Aspect<readonly T[], A>,
      predicate: (value: T, index: number, array: T[]) => unknown,
      thisArg?: unknown,
    ): Aspect<T[], Extract<A, FilterPreservedAspect>>;
    /**
     * Reversing an array flips `SortedAsc <-> SortedDesc` while preserving `ConstantValue`, `UniqueKeys`,
     * and element-domain aspects.
     */
    toReversed<A extends string>(this: Aspect<readonly T[], A>): Aspect<T[], ReversedAspect<A>>;
    /** Full-array 1-argument `fill(value)` populates every slot `0..length-1` with `value`, minting `ConstantValue | SortedAsc | SortedDesc`. */
    fill(value: T): Aspect<this, ConstantValue | SortedAsc | SortedDesc>;
  }

  interface Int32Array<TArrayBuffer extends ArrayBufferLike> {
    /**
     * Default numeric sort on `Int32Array` is always ascending and NaN-free.
     * @aspect SortOp
     */
    sort(): Aspect<this, SortedAsc | 'Int32'>;
    /**
     * Default numeric `toSorted()` on `Int32Array` is always ascending and NaN-free.
     * @aspect SortOp Pure
     */
    toSorted(): Aspect<Int32Array<ArrayBuffer>, SortedAsc | 'Int32'>;
    /** @aspect FilterOp Pure OrderPreserving SubsetOfInput */
    filter<A extends string>(
      this: Aspect<Int32Array<TArrayBuffer>, A>,
      predicate: (value: number, index: number, array: Int32Array<TArrayBuffer>) => unknown,
      thisArg?: unknown,
    ): Aspect<Int32Array<ArrayBuffer>, Extract<A, FilterPreservedAspect>>;
    /** @aspect SliceOp Pure OrderPreserving SubsetOfInput ContiguousSubsequence */
    slice<A extends string>(
      this: Aspect<Int32Array<TArrayBuffer>, A>,
      start?: number,
      end?: number,
    ): Aspect<Int32Array<ArrayBuffer>, Extract<A, SlicePreservedAspect>>;
    /** @aspect SliceOp Pure OrderPreserving SubsetOfInput ContiguousSubsequence */
    subarray<A extends string>(
      this: Aspect<Int32Array<TArrayBuffer>, A>,
      begin?: number,
      end?: number,
    ): Aspect<Int32Array<TArrayBuffer>, Extract<A, SlicePreservedAspect>>;
    /** @aspect IncludesOp Pure */
    includes(searchElement: number, fromIndex?: number): boolean;
    /** @aspect IndexOfOp Pure */
    indexOf(searchElement: number, fromIndex?: number): number;
  }

  interface Uint32Array<TArrayBuffer extends ArrayBufferLike> {
    /**
     * Default numeric sort on `Uint32Array` is always ascending and NaN-free.
     * @aspect SortOp
     */
    sort(): Aspect<this, SortedAsc | 'Uint32'>;
    /**
     * Default numeric `toSorted()` on `Uint32Array` is always ascending and NaN-free.
     * @aspect SortOp Pure
     */
    toSorted(): Aspect<Uint32Array<ArrayBuffer>, SortedAsc | 'Uint32'>;
    /** @aspect FilterOp Pure OrderPreserving SubsetOfInput */
    filter<A extends string>(
      this: Aspect<Uint32Array<TArrayBuffer>, A>,
      predicate: (value: number, index: number, array: Uint32Array<TArrayBuffer>) => unknown,
      thisArg?: unknown,
    ): Aspect<Uint32Array<ArrayBuffer>, Extract<A, FilterPreservedAspect>>;
    /** @aspect SliceOp Pure OrderPreserving SubsetOfInput ContiguousSubsequence */
    slice<A extends string>(
      this: Aspect<Uint32Array<TArrayBuffer>, A>,
      start?: number,
      end?: number,
    ): Aspect<Uint32Array<ArrayBuffer>, Extract<A, SlicePreservedAspect>>;
    /** @aspect SliceOp Pure OrderPreserving SubsetOfInput ContiguousSubsequence */
    subarray<A extends string>(
      this: Aspect<Uint32Array<TArrayBuffer>, A>,
      begin?: number,
      end?: number,
    ): Aspect<Uint32Array<TArrayBuffer>, Extract<A, SlicePreservedAspect>>;
    /** @aspect IncludesOp Pure */
    includes(searchElement: number, fromIndex?: number): boolean;
    /** @aspect IndexOfOp Pure */
    indexOf(searchElement: number, fromIndex?: number): number;
  }

  interface Uint8Array<TArrayBuffer extends ArrayBufferLike> {
    /**
     * Default numeric sort on `Uint8Array` is always ascending and NaN-free.
     * @aspect SortOp
     */
    sort(): Aspect<this, SortedAsc | 'Uint8'>;
    /**
     * Default numeric `toSorted()` on `Uint8Array` is always ascending and NaN-free.
     * @aspect SortOp Pure
     */
    toSorted(): Aspect<Uint8Array<ArrayBuffer>, SortedAsc | 'Uint8'>;
    /** @aspect FilterOp Pure OrderPreserving SubsetOfInput */
    filter<A extends string>(
      this: Aspect<Uint8Array<TArrayBuffer>, A>,
      predicate: (value: number, index: number, array: Uint8Array<TArrayBuffer>) => unknown,
      thisArg?: unknown,
    ): Aspect<Uint8Array<ArrayBuffer>, Extract<A, FilterPreservedAspect>>;
    /** @aspect SliceOp Pure OrderPreserving SubsetOfInput ContiguousSubsequence */
    slice<A extends string>(
      this: Aspect<Uint8Array<TArrayBuffer>, A>,
      start?: number,
      end?: number,
    ): Aspect<Uint8Array<ArrayBuffer>, Extract<A, SlicePreservedAspect>>;
    /** @aspect SliceOp Pure OrderPreserving SubsetOfInput ContiguousSubsequence */
    subarray<A extends string>(
      this: Aspect<Uint8Array<TArrayBuffer>, A>,
      begin?: number,
      end?: number,
    ): Aspect<Uint8Array<TArrayBuffer>, Extract<A, SlicePreservedAspect>>;
    /** @aspect IncludesOp Pure */
    includes(searchElement: number, fromIndex?: number): boolean;
    /** @aspect IndexOfOp Pure */
    indexOf(searchElement: number, fromIndex?: number): number;
  }

  interface Float64Array<TArrayBuffer extends ArrayBufferLike> {
    /** @aspect FilterOp Pure OrderPreserving SubsetOfInput */
    filter<A extends string>(
      this: Aspect<Float64Array<TArrayBuffer>, A>,
      predicate: (value: number, index: number, array: Float64Array<TArrayBuffer>) => unknown,
      thisArg?: unknown,
    ): Aspect<Float64Array<ArrayBuffer>, Extract<A, FilterPreservedAspect>>;
    /** @aspect SliceOp Pure OrderPreserving SubsetOfInput ContiguousSubsequence */
    slice<A extends string>(
      this: Aspect<Float64Array<TArrayBuffer>, A>,
      start?: number,
      end?: number,
    ): Aspect<Float64Array<ArrayBuffer>, Extract<A, SlicePreservedAspect>>;
    /** @aspect SliceOp Pure OrderPreserving SubsetOfInput ContiguousSubsequence */
    subarray<A extends string>(
      this: Aspect<Float64Array<TArrayBuffer>, A>,
      begin?: number,
      end?: number,
    ): Aspect<Float64Array<TArrayBuffer>, Extract<A, SlicePreservedAspect>>;
  }

  interface ReadonlySet<T> {
    /** @aspect IncludesOp Pure */
    has(value: T): boolean;
  }

  interface Set<T> {
    /** @aspect IncludesOp Pure */
    has(value: T): boolean;
  }

  interface ArrayConstructor {
    /** Materializing a `ReadonlySet<T>` always produces `UniqueKeys`. */
    from<T>(iterable: ReadonlySet<T>): Aspect<T[], UniqueKeys>;
  }

  interface ObjectConstructor {
    /** Own enumerable property keys of an object are always `UniqueKeys`. */
    keys(o: object): Aspect<string[], UniqueKeys>;
  }

  interface TextEncoder {
    /** `TextEncoder.encode()` always produces valid UTF-8 bytes. */
    encode(input?: string): Aspect<Uint8Array, Utf8>;
  }

  /** `encodeURIComponent()` output is always pure ASCII with no C0/DEL control bytes. */
  function encodeURIComponent(uriComponent: string | number | boolean): Aspect<string, Ascii | NoC0Control>;
  /** `encodeURI()` output is always pure ASCII with no C0/DEL control bytes. */
  function encodeURI(uri: string): Aspect<string, Ascii | NoC0Control>;

  /**
   * Aspect-branded finite, pure, order-preserving subset filter generator
   * (`function*`) recognized by zero-allocation generator fusion passes.
   */
  type AspectFilterGenerator<T> = Aspect<Generator<T, void, unknown>, PureFilterGeneratorOp>;
}
