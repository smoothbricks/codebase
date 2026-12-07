/**
 * Compile-time phantom aspect brand infrastructure.
 *
 * All brands in this module are 100% erased at emit time (zero runtime bytes,
 * zero wrapper objects, zero allocations). Each branded type carries both:
 *   1. An unexported `unique symbol` phantom property (`ASPECT_BRAND`) that
 *      prevents structural forgery in standard TypeScript (`tsc` / `tsgo`).
 *   2. The canonical `__aspect_tags` phantom property recognized by static
 *      aspect checkers and ahead-of-time compilers (`scriptc`).
 */

declare const ASPECT_BRAND: unique symbol;

type IsAny<T> = 0 extends 1 & T ? true : false;

/**
 * Phantom marker interface attached to values carrying static aspect tags.
 *
 * Required properties ensure structural subtyping implements set inclusion:
 * holding more aspects (`'Ascii' | 'NonEmpty'`) satisfies a requirement for
 * fewer (`'Ascii'`), while holding fewer is a compile-time error.
 */
export interface AspectMarker<Tags extends string> {
  readonly [ASPECT_BRAND]: { readonly [K in Tags]: true };
  readonly __aspect_tags: { readonly [K in Tags]: true };
}

/**
 * Brands base type `T` with one or more static aspect tags `Tags`.
 */
export type Aspect<T, Tags extends string> = T & AspectMarker<Tags>;

/**
 * Attaches an additional aspect tag `Tag` to a possibly already-branded type `T`.
 * Preserves existing aspects on `T` and composes commutatively.
 */
export type WithAspect<T, Tag extends string> = T & AspectMarker<Tag>;

/**
 * Strips all static aspect brands from `T`, recovering its underlying runtime type.
 */
export type StripAspects<T> =
  IsAny<T> extends true
    ? T
    : T extends number
      ? number
      : T extends bigint
        ? bigint
        : T extends string
          ? string
          : T extends boolean
            ? boolean
            : T extends Uint8Array
              ? Uint8Array
              : T extends Uint8ClampedArray
                ? Uint8ClampedArray
                : T extends Int8Array
                  ? Int8Array
                  : T extends Uint16Array
                    ? Uint16Array
                    : T extends Int16Array
                      ? Int16Array
                      : T extends Uint32Array
                        ? Uint32Array
                        : T extends Int32Array
                          ? Int32Array
                          : T extends Float32Array
                            ? Float32Array
                            : T extends Float64Array
                              ? Float64Array
                              : T extends BigInt64Array
                                ? BigInt64Array
                                : T extends BigUint64Array
                                  ? BigUint64Array
                                  : T extends DataView
                                    ? DataView
                                    : T extends ArrayBuffer
                                      ? ArrayBuffer
                                      : T extends SharedArrayBuffer
                                        ? SharedArrayBuffer
                                        : T extends readonly (infer U)[]
                                          ? T extends (infer M)[]
                                            ? M[]
                                            : readonly U[]
                                          : Omit<T, typeof ASPECT_BRAND | '__aspect_tags'>;

/**
 * Evaluates to `true` iff every branch of `T` statically carries every tag in `Tag`.
 * Returns `false` for `any`, `never`, and unbranded types.
 */
export type HasAspect<T, Tag extends string> =
  IsAny<T> extends true
    ? false
    : [T] extends [never]
      ? false
      : [T] extends [{ readonly [ASPECT_BRAND]: { readonly [K in Tag]: true } }]
        ? true
        : false;
