/**
 * `@smoothbricks/aspects`
 *
 * Zero-dependency compile-time phantom aspect brands and sound runtime boundary
 * admission predicates for portable TypeScript.
 *
 * @packageDocumentation
 */

export type { Aspect, AspectMarker, HasAspect, StripAspects, WithAspect } from './brands.js';
export {
  type Ascii,
  type BlockQuotientSummary,
  type ConstantValue,
  type HexLower,
  hasMinByteLength,
  isAsciiBytes,
  isHexLowerBytes,
  isNoAsciiUpperBytes,
  isNoC0ControlBytes,
  isNonZeroI32,
  isPow2Length,
  isSortedAscU32,
  isStrictlySortedAscU32,
  type Monotone,
  type NoAsciiUpper,
  type NoC0Control,
  type Sorted,
  type SortedAsc,
  type SortedDesc,
  type SortOrder,
  type StrictlySorted,
  type UniqueKeys,
  type Utf8,
} from './bytes.js';
export {
  ASPECT_PACKAGE_NAME,
  ASPECT_SPEC_VERSION,
  type AspectGuard,
  assertAspect,
  narrowAspect,
} from './contracts.js';
export type {
  Aligned,
  Disjoint,
  ExactByteLength,
  MinByteLength,
  NonEmpty,
  NonEscaping,
  Pow2Length,
  ReadOnlyView,
  Region,
  RegionKind,
  RelRef,
  SingleOwner,
} from './memory.js';
export type {
  Acyclic,
  AcyclicObject,
  BitWidth,
  BoundedInt,
  CheckFree,
  Immutable,
  Int32,
  Int64,
  NonZero,
  NoThrow,
  ProgramLifetime,
  ResidualBitWidth,
  SafeUInt53,
  Steady,
  UInt32,
  UInt64,
} from './numeric.js';
