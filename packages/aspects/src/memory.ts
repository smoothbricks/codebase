/**
 * Memory, extent, ownership, and region lifetime aspect types.
 *
 * Pure compile-time types (zero runtime footprint). Combine tags with
 * `Aspect<T, Tags>` or `WithAspect<T, Tag>`.
 */

declare const REGION_KIND_BRAND: unique symbol;
declare const REL_REF_TARGET_BRAND: unique symbol;
declare const REL_REF_REGION_BRAND: unique symbol;

// ── Extent & Placement Aspect Tags ───────────────────────────────────────────

/** Proves `view.byteLength >= N` (in bytes, distinct from TypedArray element length). */
export type MinByteLength<N extends number> = `MinByteLength(${N})`;

/** Proves `view.byteLength === N` (exact byte extent). */
export type ExactByteLength<N extends number> = `ExactByteLength(${N})`;

/** Proves `value.length` is a non-zero power of two (`1, 2, 4, 8, ...`). Implies `NonEmpty`. */
export type Pow2Length = 'Pow2Length';

/** Proves the collection or byte view has at least one element (`length > 0`). */
export type NonEmpty = 'NonEmpty';

/** Proves the base address of a view or buffer is aligned to `N` bytes. */
export type Aligned<N extends number> = `Aligned(${N})`;

// ── Ownership & Aliasing Aspect Tags ─────────────────────────────────────────

/** Proves a value or buffer has a single unique owner (no aliased writers). */
export type SingleOwner = 'SingleOwner';

/** Proves a view is read-only for the duration of the borrow. */
export type ReadOnlyView = 'ReadOnlyView';

/** Proves a second-class value or view does not escape its enclosing scope. */
export type NonEscaping = 'NonEscaping';

/**
 * Proves non-overlapping memory spans.
 * When `Tag` is omitted (`Disjoint`), uses the canonical `'Disjoint'` tag;
 * when parameterized (`Disjoint<'dst'>`), tags a named disjoint partition.
 */
export type Disjoint<Tag extends string = string> = string extends Tag ? 'Disjoint' : `Disjoint(${Tag})`;

// ── Region Lifetimes & Relative References ───────────────────────────────────

/**
 * Linear memory region lifetime class:
 * - `'scope'`: lives for the duration of its lexical or task scope; freed all at once.
 * - `'pool'`: lives as long as its owning structure; slots recycle into a free list.
 * - `'sealed'`: immutable and shareable; outlives all inner scopes.
 */
export type RegionKind = 'scope' | 'pool' | 'sealed';

/**
 * Phantom handle representing a linear memory region of lifetime kind `K`.
 */
export interface Region<K extends RegionKind = 'scope'> {
  readonly [REGION_KIND_BRAND]: K;
  readonly __memory_region: K;
  readonly kind: K;
}

/**
 * Typed relative offset into a region of lifetime kind `R`, referencing a `T`.
 * Stored at runtime as a plain integer offset (never a raw machine address).
 */
export type RelRef<T, R extends RegionKind = 'scope'> = number & {
  readonly [REL_REF_TARGET_BRAND]: () => T;
  readonly [REL_REF_REGION_BRAND]: R;
  readonly __relref_region: R;
};
