import { describe, expect, it } from 'bun:test';
import {
  type Aligned,
  type Ascii,
  type Aspect,
  ASPECT_PACKAGE_NAME,
  ASPECT_SPEC_VERSION,
  assertAspect,
  type BitWidth,
  type BlockQuotientSummary,
  type BoundedInt,
  type CheckFree,
  type ConstantValue,
  type Disjoint,
  type ExactByteLength,
  type HasAspect,
  hasMinByteLength,
  type HexLower,
  type Int32,
  type Int64,
  isAsciiBytes,
  isHexLowerBytes,
  isNoAsciiUpperBytes,
  isNoC0ControlBytes,
  isNonZeroI32,
  isPow2Length,
  isSortedAscU32,
  isStrictlySortedAscU32,
  type MinByteLength,
  type Monotone,
  narrowAspect,
  type NoAsciiUpper,
  type NoC0Control,
  type NonEmpty,
  type NonEscaping,
  type NonZero,
  type NoThrow,
  type Pow2Length,
  type ReadOnlyView,
  type Region,
  type RegionKind,
  type RelRef,
  type ResidualBitWidth,
  type SafeUInt53,
  type SingleOwner,
  type Sorted,
  type SortedAsc,
  type SortedDesc,
  type SortOrder,
  type Steady,
  type StrictlySorted,
  type StripAspects,
  type UInt32,
  type UInt64,
  type UniqueKeys,
  type Utf8,
  type WithAspect,
} from './index.js';

const encoder = new TextEncoder();

function utf8(text: string): Uint8Array {
  return encoder.encode(text);
}

describe('@smoothbricks/aspects metadata & zero-overhead contracts', () => {
  it('exports canonical package metadata constants', () => {
    expect(ASPECT_PACKAGE_NAME).toBe('@smoothbricks/aspects');
    expect(ASPECT_SPEC_VERSION).toBe(1);
  });

  it('erases all phantom brands completely at runtime with zero wrapper objects', () => {
    const raw = utf8('deadbeef01234567');
    const admitted = assertAspect(raw, isHexLowerBytes);

    expect<Uint8Array>(admitted).toBe(raw);
    expect(Object.is(admitted, raw)).toBe(true);
    expect(Object.getOwnPropertyNames(admitted)).toEqual(Object.getOwnPropertyNames(raw));
    expect(Object.getOwnPropertySymbols(admitted)).toHaveLength(0);
  });

  it('keeps package sources free of node:* imports and runtime dependencies', async () => {
    const sourceFiles = ['brands.ts', 'memory.ts', 'numeric.ts', 'bytes.ts', 'contracts.ts', 'index.ts'];
    for (const file of sourceFiles) {
      const content = await Bun.file(new URL(`./${file}`, import.meta.url)).text();
      expect(content).not.toMatch(/['"]node:/);
    }

    const pkg = await Bun.file(new URL('../package.json', import.meta.url)).json();
    expect(Object.keys(pkg.dependencies ?? {})).toEqual(['@scriptc/types']);
    // @scriptc/types is pure type-only (zero runtime JS import/export emitted into dist/*.js).
    const emittedNumericJs = await Bun.file(new URL('../dist/numeric.js', import.meta.url)).text();
    expect(emittedNumericJs).not.toMatch(/^\s*(?:import|export)\b.*@scriptc\/types/m);
    expect(pkg.sideEffects).toBe(false);
    expect(pkg.license).toBe('MIT');
    expect(pkg.exports['.']).toEqual({
      types: './dist/index.d.ts',
      import: './dist/index.js',
      default: './dist/index.js',
    });
    expect(pkg.exports['./source']).toEqual({
      types: './src/index.ts',
      import: './src/index.ts',
      default: './src/index.ts',
    });
  });
});

describe('isAsciiBytes', () => {
  it('accepts empty and all 7-bit ASCII bytes 0x00..0x7f including control bytes', () => {
    expect(isAsciiBytes(new Uint8Array(0))).toBe(true);

    const allAscii = new Uint8Array(128);
    for (let i = 0; i < 128; i++) {
      allAscii[i] = i;
    }
    expect(isAsciiBytes(allAscii)).toBe(true);
    expect(isAsciiBytes(utf8('hello, world! 0123456789'))).toBe(true);
    expect(isAsciiBytes(new Uint8Array([0x00, 0x1f, 0x20, 0x7e, 0x7f]))).toBe(true);
  });

  it('rejects 0x80..0xff and multi-byte UTF-8 such as É', () => {
    expect(isAsciiBytes(new Uint8Array([0x80]))).toBe(false);
    expect(isAsciiBytes(new Uint8Array([0xff]))).toBe(false);
    expect(isAsciiBytes(utf8('É'))).toBe(false);
    expect(isAsciiBytes(utf8('café'))).toBe(false);
    expect(isAsciiBytes(new Uint8Array([0x41, 0x42, 0x80]))).toBe(false);
  });
});

describe('isHexLowerBytes', () => {
  it('accepts empty and lowercase hex digits 0-9, a-f', () => {
    expect(isHexLowerBytes(new Uint8Array(0))).toBe(true);
    expect(isHexLowerBytes(utf8('0123456789abcdef'))).toBe(true);
    expect(isHexLowerBytes(utf8('deadbeef'))).toBe(true);
  });

  it('rejects uppercase hex, boundary neighbors, control bytes, and non-ASCII UTF-8', () => {
    const rejected: readonly Uint8Array[] = [
      new Uint8Array([0x2f]), // '/' just before '0'
      new Uint8Array([0x3a]), // ':' just after '9'
      new Uint8Array([0x41]), // 'A'
      new Uint8Array([0x46]), // 'F'
      utf8('DEADBEEF'),
      utf8('deadbeeF'),
      new Uint8Array([0x60]), // '`' just before 'a'
      new Uint8Array([0x67]), // 'g' just after 'f'
      new Uint8Array([0x00]),
      new Uint8Array([0x1f]),
      new Uint8Array([0x20]), // space
      new Uint8Array([0x7f]), // DEL
      utf8('É'),
    ];
    for (const sample of rejected) {
      expect(isHexLowerBytes(sample)).toBe(false);
    }
  });
});

describe('isNoAsciiUpperBytes', () => {
  it('accepts empty, lowercase, digits, boundary neighbors @ and [, control bytes, and UTF-8 É', () => {
    expect(isNoAsciiUpperBytes(new Uint8Array(0))).toBe(true);
    expect(isNoAsciiUpperBytes(utf8('content-type: 123_abc@['))).toBe(true);
    expect(isNoAsciiUpperBytes(new Uint8Array([0x00, 0x1f, 0x40, 0x5b, 0x7f, 0x80, 0xff]))).toBe(true);
    // UTF-8 'É' is [0xc3, 0x89]: neither byte is in ASCII 0x41..0x5a.
    expect(isNoAsciiUpperBytes(utf8('É'))).toBe(true);
    expect(isNoAsciiUpperBytes(utf8('café'))).toBe(true);
  });

  it('rejects every ASCII uppercase letter A..Z (0x41..0x5a)', () => {
    for (let b = 0x41; b <= 0x5a; b++) {
      expect(isNoAsciiUpperBytes(new Uint8Array([b]))).toBe(false);
      expect(isNoAsciiUpperBytes(new Uint8Array([0x61, b, 0x62]))).toBe(false);
    }
  });
});

describe('isNoC0ControlBytes', () => {
  it('accepts empty, printable ASCII 0x20..0x7e, and non-ASCII bytes', () => {
    expect(isNoC0ControlBytes(new Uint8Array(0))).toBe(true);
    const printable = new Uint8Array(0x7e - 0x20 + 1);
    for (let i = 0; i < printable.length; i++) {
      printable[i] = 0x20 + i;
    }
    expect(isNoC0ControlBytes(printable)).toBe(true);
    expect(isNoC0ControlBytes(utf8('É'))).toBe(true);
    expect(isNoC0ControlBytes(new Uint8Array([0x80, 0xff]))).toBe(true);
  });

  it('rejects every C0 control byte 0x00..0x1f and DEL 0x7f', () => {
    for (let b = 0x00; b <= 0x1f; b++) {
      expect(isNoC0ControlBytes(new Uint8Array([b]))).toBe(false);
      expect(isNoC0ControlBytes(new Uint8Array([0x61, b]))).toBe(false);
    }
    expect(isNoC0ControlBytes(new Uint8Array([0x7f]))).toBe(false);
    expect(isNoC0ControlBytes(new Uint8Array([0x61, 0x7f]))).toBe(false);
  });
});

describe('hasMinByteLength', () => {
  it('checks exact byteLength across Uint8Array, Int32Array, and sliced DataView', () => {
    const empty = new Uint8Array(0);
    expect(hasMinByteLength(empty, 0)).toBe(true);
    expect(hasMinByteLength(empty, 1)).toBe(false);

    const ints = new Int32Array(4); // 16 bytes, 4 elements
    expect(hasMinByteLength(ints, 16)).toBe(true);
    expect(hasMinByteLength(ints, 17)).toBe(false);

    const backing = new ArrayBuffer(32);
    const sliced = new DataView(backing, 8, 12);
    expect(hasMinByteLength(sliced, 12)).toBe(true);
    expect(hasMinByteLength(sliced, 13)).toBe(false);
  });

  it('rejects negative, fractional, NaN, and non-safe-integer bounds', () => {
    const buf = new Uint8Array(16);
    expect(hasMinByteLength(buf, -1)).toBe(false);
    expect(hasMinByteLength(buf, 1.5)).toBe(false);
    expect(hasMinByteLength(buf, Number.NaN)).toBe(false);
    expect(hasMinByteLength(buf, Number.POSITIVE_INFINITY)).toBe(false);
    expect(hasMinByteLength(buf, Number.NEGATIVE_INFINITY)).toBe(false);
    expect(hasMinByteLength(buf, Number.MAX_SAFE_INTEGER + 1)).toBe(false);
  });
});

describe('isPow2Length', () => {
  it('accepts exact powers of two from 1 through 1<<30 and beyond 2^31', () => {
    expect(isPow2Length(new Uint8Array(1))).toBe(true);
    expect(isPow2Length(new Uint8Array(2))).toBe(true);
    expect(isPow2Length(new Uint8Array(4))).toBe(true);
    expect(isPow2Length(new Uint32Array(64))).toBe(true);
    expect(isPow2Length([1, 2, 3, 4, 5, 6, 7, 8])).toBe(true);
    expect(isPow2Length({ length: 1 << 30 })).toBe(true);
    expect(isPow2Length({ length: 0x8000_0000 })).toBe(true);
    expect(isPow2Length({ length: 2 ** 32 })).toBe(true);
  });

  it('rejects 0, -0, 3, non-pow2, negative, fractional, NaN, and Infinity lengths', () => {
    expect(isPow2Length(new Uint8Array(0))).toBe(false);
    expect(isPow2Length(new Uint8Array(3))).toBe(false);
    expect(isPow2Length(new Uint8Array(5))).toBe(false);
    expect(isPow2Length(new Uint8Array(6))).toBe(false);
    expect(isPow2Length({ length: (1 << 30) + 1 })).toBe(false);
    expect(isPow2Length({ length: 0x8000_0001 })).toBe(false);
    expect(isPow2Length({ length: 2 ** 32 + 1 })).toBe(false);
    expect(isPow2Length({ length: -0 })).toBe(false);
    expect(isPow2Length({ length: -1 })).toBe(false);
    expect(isPow2Length({ length: -2 })).toBe(false);
    expect(isPow2Length({ length: 2.5 })).toBe(false);
    expect(isPow2Length({ length: Number.NaN })).toBe(false);
    expect(isPow2Length({ length: Number.POSITIVE_INFINITY })).toBe(false);
    expect(isPow2Length({ length: Number.NEGATIVE_INFINITY })).toBe(false);
  });
});

describe('isNonZeroI32', () => {
  it('accepts non-zero signed 32-bit integers including min and max endpoints', () => {
    expect(isNonZeroI32(1)).toBe(true);
    expect(isNonZeroI32(-1)).toBe(true);
    expect(isNonZeroI32(42)).toBe(true);
    expect(isNonZeroI32(0x7fff_ffff)).toBe(true);
    expect(isNonZeroI32(-0x8000_0000)).toBe(true);
  });

  it('rejects 0, -0, NaN, infinities, fractions, and out-of-range integers', () => {
    expect(isNonZeroI32(0)).toBe(false);
    expect(isNonZeroI32(-0)).toBe(false);
    expect(isNonZeroI32(Number.NaN)).toBe(false);
    expect(isNonZeroI32(Number.POSITIVE_INFINITY)).toBe(false);
    expect(isNonZeroI32(Number.NEGATIVE_INFINITY)).toBe(false);
    expect(isNonZeroI32(0.5)).toBe(false);
    expect(isNonZeroI32(-1.25)).toBe(false);
    expect(isNonZeroI32(0x8000_0000)).toBe(false);
    expect(isNonZeroI32(-0x8000_0001)).toBe(false);
    expect(isNonZeroI32(Number.MAX_SAFE_INTEGER)).toBe(false);
  });
});

describe('isSortedAscU32 & isStrictlySortedAscU32', () => {
  it('accepts empty, singleton, sorted, duplicate, and high-bit unsigned arrays in isSortedAscU32', () => {
    expect(isSortedAscU32(new Uint32Array(0))).toBe(true);
    expect(isSortedAscU32(new Uint32Array([42]))).toBe(true);
    expect(isSortedAscU32(new Uint32Array([0, 1, 2, 10]))).toBe(true);
    expect(isSortedAscU32(new Uint32Array([1, 2, 2, 5]))).toBe(true);
    expect(isSortedAscU32(new Uint32Array([0, 1, 0x7fff_ffff, 0x8000_0000, 0xffff_ffff]))).toBe(true);
  });

  it('rejects unsorted arrays in isSortedAscU32', () => {
    expect(isSortedAscU32(new Uint32Array([2, 1]))).toBe(false);
    expect(isSortedAscU32(new Uint32Array([1, 3, 2]))).toBe(false);
    expect(isSortedAscU32(new Uint32Array([0x8000_0000, 0x7fff_ffff]))).toBe(false);
    expect(isSortedAscU32(new Uint32Array([0, 1, 2, 3, 2]))).toBe(false);
  });

  it('rejects duplicates and unsorted arrays in isStrictlySortedAscU32', () => {
    expect(isStrictlySortedAscU32(new Uint32Array(0))).toBe(true);
    expect(isStrictlySortedAscU32(new Uint32Array([7]))).toBe(true);
    expect(isStrictlySortedAscU32(new Uint32Array([0, 0x7fff_ffff, 0x8000_0000, 0xffff_ffff]))).toBe(true);

    expect(isStrictlySortedAscU32(new Uint32Array([0, 0]))).toBe(false);
    expect(isStrictlySortedAscU32(new Uint32Array([1, 2, 2, 5]))).toBe(false);
    expect(isStrictlySortedAscU32(new Uint32Array([3, 2, 1]))).toBe(false);
  });
});

describe('assertAspect & narrowAspect checked boundary helpers', () => {
  it('returns the narrowed value on pass and throws RangeError on fail', () => {
    const okBytes = utf8('abc123');
    const narrowed = assertAspect(okBytes, isAsciiBytes);
    expect<Uint8Array>(narrowed).toBe(okBytes);

    const badBytes = utf8('É');
    expect(() => assertAspect(badBytes, isAsciiBytes)).toThrow(RangeError);
    expect(() => assertAspect(badBytes, isAsciiBytes, 'header must be ASCII')).toThrow('header must be ASCII');

    expect<number>(assertAspect(7, isNonZeroI32)).toBe(7);
    expect(() => assertAspect(-0, isNonZeroI32, 'divisor must be non-zero')).toThrow('divisor must be non-zero');
  });

  it('returns the narrowed value or undefined in narrowAspect without throwing', () => {
    const ok = new Uint32Array([1, 2, 3]);
    expect<Uint32Array | undefined>(narrowAspect(ok, isStrictlySortedAscU32)).toBe(ok);

    const dup = new Uint32Array([1, 2, 2]);
    expect(narrowAspect(dup, isStrictlySortedAscU32)).toBeUndefined();
    expect<Uint32Array | undefined>(narrowAspect(dup, isSortedAscU32)).toBe(dup);
  });
});

describe('compile-time nominal brand & anti-forgery contracts', () => {
  it('verifies narrowing, composition, subtyping, and rejection of unbranded forgery', () => {
    // Helper type assertions checked strictly by `tsc -p tsconfig.test.json --noEmit`.
    type AssertTrue<T extends true> = T;
    type AssertFalse<T extends false> = T;

    type AsciiBytes = Aspect<Uint8Array, Ascii>;
    type AsciiPow2Bytes = WithAspect<AsciiBytes, Pow2Length>;
    type RichBytes = Aspect<Uint8Array, Ascii | Pow2Length | MinByteLength<16> | Aligned<8> | SingleOwner>;

    type _CheckHasAscii = AssertTrue<HasAspect<AsciiBytes, Ascii>>;
    type _CheckMissingPow2 = AssertFalse<HasAspect<AsciiBytes, Pow2Length>>;
    type _CheckComposed = AssertTrue<HasAspect<AsciiPow2Bytes, Ascii | Pow2Length>>;
    type _CheckUnbranded = AssertFalse<HasAspect<Uint8Array, Ascii>>;
    type _CheckNever = AssertFalse<HasAspect<never, Ascii>>;
    type _CheckUnionDrops = AssertFalse<HasAspect<AsciiBytes | Uint8Array, Ascii>>;
    type _CheckUnionKeepsCommon = AssertTrue<HasAspect<AsciiPow2Bytes | AsciiBytes, Ascii>>;
    type _CheckDisjointTag = AssertTrue<HasAspect<Aspect<Uint8Array, Disjoint<'dst'>>, Disjoint<'dst'>>>;
    type _CheckDisjointDistinct = AssertFalse<HasAspect<Aspect<Uint8Array, Disjoint<'dst'>>, Disjoint<'src'>>>;
    type _CheckDisjointDefault = AssertTrue<HasAspect<Aspect<Uint8Array, Disjoint>, Disjoint>>;

    type _StrippedBytes = StripAspects<RichBytes>;
    type _StrippedNum = StripAspects<Aspect<Int32, NonZero>>;
    const strippedBytes: _StrippedBytes = new Uint8Array(4);
    const strippedNum: _StrippedNum = 123;
    expect(strippedBytes.length).toBe(4);
    expect(strippedNum).toBe(123);

    // Exercise all remaining exported type contracts so every public type is verified.
    type _AllExportedTags =
      | ExactByteLength<64>
      | NonEmpty
      | ReadOnlyView
      | NonEscaping
      | Utf8
      | HexLower
      | NoAsciiUpper
      | NoC0Control
      | SortedAsc
      | SortedDesc
      | UniqueKeys
      | Monotone
      | ConstantValue
      | BlockQuotientSummary
      | BoundedInt<0, 255>
      | BitWidth<12>
      | ResidualBitWidth<12>;
    type _ScalarAndClaimCheck = CheckFree<NoThrow<Steady<Int32 | UInt32 | SafeUInt53>>>;
    type _BigScalarCheck = NoThrow<Int64 | UInt64>;
    type _RegionKinds = RegionKind;
    const kindSample: _RegionKinds = 'sealed';
    const claimSample: _ScalarAndClaimCheck = 1;
    const bigSample: _BigScalarCheck = 1n;
    const tagSample: _AllExportedTags = 'NonEmpty';
    expect(kindSample).toBe('sealed');
    expect(claimSample).toBe(1);
    expect(bigSample).toBe(1n);
    expect(tagSample).toBe('NonEmpty');

    // Sound consumers requiring branded inputs:
    const acceptAscii = (b: Aspect<Uint8Array, Ascii>): number => b.byteLength;
    const acceptHex = (b: Aspect<Uint8Array, HexLower | NoC0Control>): number => b.byteLength;
    const acceptMin16 = (b: Aspect<Uint8Array, MinByteLength<16>>): number => b.byteLength;
    const acceptPow2 = (b: Aspect<Uint8Array, Pow2Length | NonEmpty>): number => b.length;
    const acceptNonZero = (d: Aspect<Int32, NonZero>): number => 100 / d;
    const acceptSortedUnique = (a: Aspect<Uint32Array, SortedAsc | UniqueKeys>): number => a.length;
    const acceptDisjointDst = (b: Aspect<Uint8Array, Disjoint<'dst'>>): number => b.byteLength;
    const acceptSealedRegion = (r: Region<'sealed'>): RegionKind => r.kind;
    const acceptSealedRef = (ref: RelRef<Uint8Array, 'sealed'>): number => ref;

    // 1. Sound admission succeeds and allows subtyping from richer to narrower aspect sets.
    const rawBytes = utf8('0123456789abcdef');
    if (isHexLowerBytes(rawBytes) && hasMinByteLength(rawBytes, 16) && isPow2Length(rawBytes)) {
      expect(acceptAscii(rawBytes)).toBe(16);
      expect(acceptHex(rawBytes)).toBe(16);
      expect(acceptMin16(rawBytes)).toBe(16);
      expect(acceptPow2(rawBytes)).toBe(16);
    } else {
      throw new Error('Expected valid 16-byte lowercase hex buffer to pass all guards');
    }

    const rawDivisor = 4;
    if (isNonZeroI32(rawDivisor)) {
      expect(acceptNonZero(rawDivisor)).toBe(25);
    }

    const rawKeys = new Uint32Array([1, 2, 3, 4]);
    if (isStrictlySortedAscU32(rawKeys)) {
      expect(acceptSortedUnique(rawKeys)).toBe(4);
    }

    // 2. Negative compile-time anti-forgery tests: unbranded or insufficiently branded values MUST fail tsc.
    const unbrandedBytes = new Uint8Array(16);
    const unbrandedNum = 5;
    const unbrandedKeys = new Uint32Array([1, 2, 3]);
    const fakeSymbol = Symbol('ASPECT_BRAND');
    const fakeBrand = Object.assign(new Uint8Array(16), { [fakeSymbol]: { Ascii: true as const } });

    const acceptSortedAscTs = (xs: Aspect<Uint32Array, Sorted<'asc', 'ts'>>): number => xs.length;
    const acceptSortedDesc = (xs: Aspect<Uint32Array, Sorted<'desc'>>): number => xs.length;

    const verifyForgeriesRejected = (
      sortedOnly: Aspect<Uint32Array, SortedAsc>,
      sortedAscKey: Aspect<Uint32Array, Sorted<'asc', 'key'>>,
      disjointSrc: Aspect<Uint8Array, Disjoint<'src'>>,
      scopeRegion: Region<'scope'>,
      scopeRef: RelRef<Uint8Array, 'scope'>,
    ): void => {
      // @ts-expect-error unbranded Uint8Array cannot satisfy Ascii
      acceptAscii(unbrandedBytes);
      // @ts-expect-error external symbol cannot forge private ASPECT_BRAND unique symbol
      acceptAscii(fakeBrand);
      // @ts-expect-error unbranded Uint8Array cannot satisfy MinByteLength<16>
      acceptMin16(unbrandedBytes);
      // @ts-expect-error unbranded Uint8Array cannot satisfy Pow2Length
      acceptPow2(unbrandedBytes);
      // @ts-expect-error unbranded number cannot satisfy NonZero
      acceptNonZero(unbrandedNum);
      // @ts-expect-error unbranded Uint32Array cannot satisfy SortedAsc | UniqueKeys
      acceptSortedUnique(unbrandedKeys);
      // @ts-expect-error SortedAsc alone cannot satisfy SortedAsc | UniqueKeys
      acceptSortedUnique(sortedOnly);
      // @ts-expect-error Sorted<'asc'> cannot satisfy Sorted<'desc'>
      acceptSortedDesc(sortedOnly);
      // @ts-expect-error Sorted<'asc', 'key'> cannot satisfy Sorted<'asc', 'ts'>
      acceptSortedAscTs(sortedAscKey);
      // @ts-expect-error Disjoint<'src'> cannot satisfy Disjoint<'dst'>
      acceptDisjointDst(disjointSrc);
      // @ts-expect-error Region<'scope'> cannot satisfy Region<'sealed'>
      acceptSealedRegion(scopeRegion);
      // @ts-expect-error RelRef<..., 'scope'> cannot satisfy RelRef<..., 'sealed'>
      acceptSealedRef(scopeRef);
      // @ts-expect-error plain number cannot forge RelRef
      acceptSealedRef(0);
    };

    type _CheckSortedOrder = SortOrder extends 'asc' | 'desc' ? true : false;
    type _CheckStrictlyTag = StrictlySorted<'asc'> extends 'StrictlySorted(asc,self)' ? true : false;
    type _CheckSortedAlias = SortedAsc extends Sorted<'asc'> ? true : false;
    type _CheckSortedDescAlias = SortedDesc extends Sorted<'desc'> ? true : false;

    expect(typeof verifyForgeriesRejected).toBe('function');

    // Suppress unused type-level check aliases cleanly via runtime proof object.
    const typeChecksPass: [
      _CheckHasAscii,
      _CheckMissingPow2,
      _CheckComposed,
      _CheckUnbranded,
      _CheckNever,
      _CheckUnionDrops,
      _CheckUnionKeepsCommon,
      _CheckDisjointTag,
      _CheckDisjointDistinct,
      _CheckDisjointDefault,
      _CheckSortedOrder,
      _CheckStrictlyTag,
      _CheckSortedAlias,
      _CheckSortedDescAlias,
    ] = [true, false, true, false, false, false, true, true, false, true, true, true, true, true];
    expect(typeChecksPass).toHaveLength(14);
  });
});

describe('@smoothbricks/aspects standard digests, ByteCount, and network/auth brands', () => {
  it('validates Blake3/Sha256 hex & byte digests carrying UniformDistribution and CollisionResistant', async () => {
    const mod = await import('./index.js');
    const hex64 = 'a'.repeat(64);
    const bytes32 = new Uint8Array(32);

    expect(mod.isHex64Lower(hex64)).toBe(true);
    expect(mod.isHex64Lower('A'.repeat(64))).toBe(false);
    expect(mod.isHex64Lower('a'.repeat(63))).toBe(false);

    expect(mod.isBlake3Hex(hex64)).toBe(true);
    expect(mod.isSha256Hex(hex64)).toBe(true);
    expect(mod.isBlake3Bytes(bytes32)).toBe(true);
    expect(mod.isSha256Bytes(bytes32)).toBe(true);
    expect(mod.isBlake3Bytes(new Uint8Array(31))).toBe(false);
    expect(mod.isSha256Bytes(new Uint8Array(33))).toBe(false);

    // Compile-time check: Blake3Bytes & Blake3Hex satisfy UniformDistribution + CollisionResistant.
    const acceptUniformBytes = (_b: Aspect<Uint8Array, import('./index.js').UniformDistribution>): void => {};
    const acceptUniformStr = (_s: Aspect<string, import('./index.js').UniformDistribution>): void => {};
    const acceptBlake3Only = (_b: import('./index.js').Blake3Bytes): void => {};
    if (mod.isBlake3Bytes(bytes32)) {
      acceptUniformBytes(bytes32);
      acceptBlake3Only(bytes32);
    }
    if (mod.isBlake3Hex(hex64)) {
      acceptUniformStr(hex64);
    }
    const verifyAlgorithmSeparation = (sha: import('./index.js').Sha256Bytes, raw: Uint8Array): void => {
      acceptUniformBytes(sha);
      // @ts-expect-error Sha256Bytes cannot satisfy Blake3Bytes
      acceptBlake3Only(sha);
      // @ts-expect-error unbranded Uint8Array cannot satisfy UniformDistribution
      acceptUniformBytes(raw);
    };
    expect(typeof verifyAlgorithmSeparation).toBe('function');
  });

  it('validates ByteCount, NonZeroByteCount, and isBoundedInt', async () => {
    const mod = await import('./index.js');
    expect(mod.isByteCount(0)).toBe(true);
    expect(mod.isByteCount(1024)).toBe(true);
    expect(mod.isByteCount(-1)).toBe(false);
    expect(mod.isByteCount(1.5)).toBe(false);
    expect(mod.isByteCount(Number.POSITIVE_INFINITY)).toBe(false);

    expect(mod.isNonZeroByteCount(0)).toBe(false);
    expect(mod.isNonZeroByteCount(1)).toBe(true);
    expect(mod.isNonZeroByteCount(-5)).toBe(false);

    expect(mod.isBoundedInt(42, 1, 100)).toBe(true);
    expect(mod.isBoundedInt(0, 1, 100)).toBe(false);
    expect(mod.isBoundedInt(101, 1, 100)).toBe(false);
    expect(mod.isBoundedInt(1.5, 1, 100)).toBe(false);
  });

  it('validates NetworkPort, UnblockedPort, LocalhostHostname, HttpsUrl, SemVer, and JwtToken', async () => {
    const mod = await import('./index.js');

    expect(mod.isNetworkPort(1)).toBe(true);
    expect(mod.isNetworkPort(8080)).toBe(true);
    expect(mod.isNetworkPort(65_535)).toBe(true);
    expect(mod.isNetworkPort(0)).toBe(false);
    expect(mod.isNetworkPort(65_536)).toBe(false);
    expect(mod.isNetworkPort(80.5)).toBe(false);

    for (const [port, expectedUnblocked] of [
      [8080, true],
      [22, false],
      [6000, false],
    ] as readonly (readonly [number, boolean])[]) {
      expect(mod.isNetworkPort(port)).toBe(true);
      if (mod.isNetworkPort(port)) {
        expect(mod.isUnblockedPort(port)).toBe(expectedUnblocked);
      }
    }

    expect(mod.isLocalhostHostname('app.localhost')).toBe(true);
    expect(mod.isLocalhostHostname('feat-1.api.localhost')).toBe(true);
    expect(mod.isLocalhostHostname('localhost')).toBe(false);
    expect(mod.isLocalhostHostname('App.localhost')).toBe(false);
    expect(mod.isLocalhostHostname('-bad.localhost')).toBe(false);
    expect(mod.isLocalhostHostname('bad..localhost')).toBe(false);
    expect(mod.isLocalhostHostname('cache.test')).toBe(false);

    const httpsPrefix = 'https:' + '//';
    const httpPrefix = 'http:' + '//';
    expect(mod.isHttpsUrl(`${httpsPrefix}cache.test/v1/cache`)).toBe(true);
    expect(mod.isHttpsUrl(`${httpPrefix}cache.test`)).toBe(false);
    expect(mod.isHttpsUrl(httpsPrefix)).toBe(false);
    expect(mod.isHttpsUrl(`${httpsPrefix}cache.test/bad space`)).toBe(false);

    expect(mod.isSemVer('1.2.3')).toBe(true);
    expect(mod.isSemVer('0.1.0-alpha.1+build.42')).toBe(true);
    expect(mod.isSemVer('01.2.3')).toBe(false);
    expect(mod.isSemVer('1.2')).toBe(false);
    expect(mod.isSemVer('1.2.3-')).toBe(false);
    expect(mod.isSemVer('1.2.3+')).toBe(false);

    expect(mod.isJwtToken('eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ1c2VyIn0.sig_123-abc')).toBe(true);
    expect(mod.isJwtToken('only.two')).toBe(false);
    expect(mod.isJwtToken('a.b.c.d')).toBe(false);
    expect(mod.isJwtToken('a..c')).toBe(false);
    expect(mod.isJwtToken('a.b.c+bad')).toBe(false);
  });
});
