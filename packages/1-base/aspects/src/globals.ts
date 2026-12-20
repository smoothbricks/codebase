/**
 * Sound, zero-runtime-cost `declare global` aspect augmentations for built-in
 * JavaScript standard library methods and functions.
 *
 * Import `@smoothbricks/aspects/globals` (or `import type {} from '@smoothbricks/aspects/globals'`)
 * to enable automatic compile-time aspect minting and preservation on standard
 * JS globals (`String`, `Math`, `Number`, `Array`, `ReadonlyArray`,
 * `Int32Array`, `Uint32Array`, `Uint8Array`, `Object.keys`, `TextEncoder`,
 * `encodeURI`, `encodeURIComponent`).
 *
 * Every signature here is mathematically sound under ECMAScript semantics:
 * - Return types are strict subtypes (`Aspect<T, Tags>` is assignable to `T`).
 * - Operations that do not preserve an aspect (e.g. `filter` does not preserve
 *   `DenseInterval` or `NonEmpty`) explicitly drop it via `Extract<...>`.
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

type SlicePreservedAspect =
  SortedAsc | SortedDesc | StrictlySorted<'asc'> | UniqueKeys | DenseInterval | 'Int32' | 'Uint32' | 'Uint8' | 'Finite';

type FilterPreservedAspect =
  SortedAsc | SortedDesc | StrictlySorted<'asc'> | UniqueKeys | 'Int32' | 'Uint32' | 'Uint8' | 'Finite';

type ReversedAspect<A extends string> = A extends SortedAsc
  ? SortedDesc
  : A extends SortedDesc
    ? SortedAsc
    : Extract<A, UniqueKeys | 'Int32' | 'Uint32' | 'Uint8' | 'Finite'>;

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
    /** 32-bit signed integer multiplication; always returns an `Int32` & `Finite` number. */
    imul(a: number, b: number): Aspect<number, 'Int32' | 'Finite'>;
    /** Leading zero count of a 32-bit uint; always in `0..32` (`Int32 | Uint32 | NonNegative | Finite`). */
    clz32(x: number): Aspect<number, 'Int32' | 'Uint32' | NonNegative | 'Finite'>;
    /** Absolute value of a proven finite number is `NonNegative | Finite`. */
    abs(x: Aspect<number, 'Finite'>): Aspect<number, NonNegative | 'Finite'>;
    /** Identity on proven `Int32` inputs. */
    floor(x: Aspect<number, 'Int32'>): Aspect<number, 'Int32' | 'Finite'>;
    /** Identity on proven `Int32` inputs. */
    ceil(x: Aspect<number, 'Int32'>): Aspect<number, 'Int32' | 'Finite'>;
    /** Identity on proven `Int32` inputs. */
    trunc(x: Aspect<number, 'Int32'>): Aspect<number, 'Int32' | 'Finite'>;
    /** Identity on proven `Int32` inputs. */
    round(x: Aspect<number, 'Int32'>): Aspect<number, 'Int32' | 'Finite'>;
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
    /** Contiguous slice preserves order, uniqueness, dense-interval, and element-domain aspects. */
    slice<A extends string>(
      this: Aspect<readonly T[], A>,
      start?: number,
      end?: number,
    ): Aspect<T[], Extract<A, SlicePreservedAspect>>;
    /** Order-preserving subset filter preserves order, uniqueness, and element-domain aspects (drops `DenseInterval` / `NonEmpty`). */
    filter<A extends string>(
      this: Aspect<readonly T[], A>,
      predicate: (value: T, index: number, array: readonly T[]) => unknown,
      thisArg?: unknown,
    ): Aspect<T[], Extract<A, FilterPreservedAspect>>;
    /** Reversing an array flips `SortedAsc <-> SortedDesc` while preserving `UniqueKeys` and element-domain aspects. */
    toReversed<A extends string>(this: Aspect<readonly T[], A>): Aspect<T[], ReversedAspect<A>>;
  }

  interface Array<T> {
    /** Contiguous slice preserves order, uniqueness, dense-interval, and element-domain aspects. */
    slice<A extends string>(
      this: Aspect<readonly T[], A>,
      start?: number,
      end?: number,
    ): Aspect<T[], Extract<A, SlicePreservedAspect>>;
    /** Order-preserving subset filter preserves order, uniqueness, and element-domain aspects (drops `DenseInterval` / `NonEmpty`). */
    filter<A extends string>(
      this: Aspect<readonly T[], A>,
      predicate: (value: T, index: number, array: readonly T[]) => unknown,
      thisArg?: unknown,
    ): Aspect<T[], Extract<A, FilterPreservedAspect>>;
    /** Reversing an array flips `SortedAsc <-> SortedDesc` while preserving `UniqueKeys` and element-domain aspects. */
    toReversed<A extends string>(this: Aspect<readonly T[], A>): Aspect<T[], ReversedAspect<A>>;
    /** Full-array 1-argument `fill(value)` populates every slot `0..length-1` with `value`, minting `ConstantValue | SortedAsc | SortedDesc`. */
    fill(value: T): Aspect<this, ConstantValue | SortedAsc | SortedDesc>;
  }

  interface Int32Array {
    /** Default numeric sort on `Int32Array` is always ascending and NaN-free. */
    sort(): Aspect<this, SortedAsc | 'Int32'>;
    /** Default numeric `toSorted()` on `Int32Array` is always ascending and NaN-free. */
    toSorted(): Aspect<Int32Array, SortedAsc | 'Int32'>;
  }

  interface Uint32Array {
    /** Default numeric sort on `Uint32Array` is always ascending and NaN-free. */
    sort(): Aspect<this, SortedAsc | 'Uint32'>;
    /** Default numeric `toSorted()` on `Uint32Array` is always ascending and NaN-free. */
    toSorted(): Aspect<Uint32Array, SortedAsc | 'Uint32'>;
  }

  interface Uint8Array {
    /** Default numeric sort on `Uint8Array` is always ascending and NaN-free. */
    sort(): Aspect<this, SortedAsc | 'Uint8'>;
    /** Default numeric `toSorted()` on `Uint8Array` is always ascending and NaN-free. */
    toSorted(): Aspect<Uint8Array, SortedAsc | 'Uint8'>;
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
}

export {};
