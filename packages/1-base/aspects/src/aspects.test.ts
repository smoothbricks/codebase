import { describe, expect, it } from 'bun:test';
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import './globals.js';
import type {
  ChildPid as ExperimentalChildPid,
  LockFd as ExperimentalLockFd,
  MmapSharedView as ExperimentalMmapSharedView,
  PidFd as ExperimentalPidFd,
  PosixAbsPath as ExperimentalPosixAbsPath,
  posixAcceptUnix as experimentalPosixAcceptUnix,
  posixBindUnixListener as experimentalPosixBindUnixListener,
  PosixBrand as ExperimentalPosixBrand,
  posixClose as experimentalPosixClose,
  PosixErrno as ExperimentalPosixErrno,
  PosixFd as ExperimentalPosixFd,
  posixIsErr as experimentalPosixIsErr,
  posixIsOk as experimentalPosixIsOk,
  posixKill as experimentalPosixKill,
  posixMmapShared as experimentalPosixMmapShared,
  posixMunmapShared as experimentalPosixMunmapShared,
  posixOpenFile as experimentalPosixOpenFile,
  PosixSignal as ExperimentalPosixSignal,
  posixVerifyUnixSocketFd as experimentalPosixVerifyUnixSocketFd,
  SharedMemFd as ExperimentalSharedMemFd,
  UnixListenerFd as ExperimentalUnixListenerFd,
  UnixSocketFd as ExperimentalUnixSocketFd,
} from '@scriptc/experimental';
import {
  type Aligned,
  asBase32LowerString,
  asBase64String,
  asBase64UrlString,
  type Ascii,
  type AsciiDigits,
  asHexLowerString,
  asNix32String,
  asNormalizedRelPath,
  type Aspect,
  ASPECT_PACKAGE_NAME,
  ASPECT_SPEC_VERSION,
  type AspectErr,
  type AspectOk,
  type AspectResult,
  type AspectValidationError,
  asPosixAbsPath,
  asPosixFd,
  assertAspect,
  type Base32Encoded,
  type Base32LowerString,
  type Base64Encoded,
  type Base64String,
  type Base64UrlEncoded,
  type Base64UrlString,
  type BitWidth,
  type Blake3,
  type Blake3Bytes,
  type Blake3Hex,
  type BlockQuotientSummary,
  type BoundedInt,
  type ByteCount,
  type ByteCountTag,
  type CanonicalBytes,
  type CanonicalEncoding,
  type CheckFree,
  type ChildPid,
  type CollisionResistant,
  type CompactJws,
  type ConstantValue,
  type CryptographicDigest,
  type Digest32Bytes,
  type Disjoint,
  type DurationMs,
  type DurationMsTag,
  type EncodedText,
  type EventFd,
  type ExactByteLength,
  type HasAspect,
  hasBitSummaryI32,
  hasExactByteLength,
  hasMinByteLength,
  type HexDigest64,
  type HexEncoded,
  type HexLower,
  type HexLowerString,
  type HttpsUrl,
  type InjectiveEncoding,
  type Int32,
  type Int64,
  isAsciiBytes,
  isAsciiDigitsBytes,
  isAsciiDigitsString,
  isAsciiString,
  isBase32LowerString,
  isBase64String,
  isBase64UrlString,
  isBlake3Bytes,
  isBlake3Hex,
  isBoundedInt,
  isByteCount,
  isDenseIntervalI32,
  isDurationMs,
  isHex64Lower,
  isHexLowerBytes,
  isHexLowerString,
  isHttpsUrl,
  isJwtToken,
  isLocalhostHostname,
  isNetworkPort,
  isNix32String,
  isNoAsciiUpperBytes,
  isNoAsciiUpperString,
  isNoBackslashBytes,
  isNoBackslashString,
  isNoC0ControlBytes,
  isNoC0ControlString,
  isNoGlobMetaBytes,
  isNoGlobMetaString,
  isNoJsonEscapeBytes,
  isNoJsonEscapeString,
  isNonEmpty,
  isNonNegativeInt32,
  isNoNulBytes,
  isNoNulString,
  isNonZeroByteCount,
  isNonZeroDurationMs,
  isNonZeroI32,
  isNoPercentBytes,
  isNoPercentOrPlusBytes,
  isNoPercentOrPlusString,
  isNoPercentString,
  isNoQueryOrFragmentBytes,
  isNoQueryOrFragmentString,
  isNormalizedRelPath,
  isPortablePosixSignal,
  isPosixAbsPath,
  isPosixFd,
  isPow2Length,
  isSemVer,
  isSha256Bytes,
  isSha256Hex,
  isSortedAscU32,
  isSortedDescU32,
  isStrictlySortedAscU32,
  isUnblockedPort,
  isUtf8Bytes,
  isValidUtf16String,
  type JwtToken,
  type LocalhostHostname,
  type LockFd,
  type LoopbackPort,
  type MinByteLength,
  type MmapSharedView,
  type Monotone,
  narrowAspect,
  type NetworkPort,
  type Nix32Encoded,
  type Nix32String,
  type NoAsciiUpper,
  type NoBackslash,
  type NoC0Control,
  type NoGlobMeta,
  type NoJsonEscape,
  type NonEmpty,
  type NonEscaping,
  type NonNegative,
  type NoNulBytes,
  type NonZero,
  type NonZeroByteCount,
  type NonZeroDurationMs,
  type NoPercent,
  type NoPercentOrPlus,
  type NoQueryOrFragment,
  type NormalizedRelPath,
  type NoThrow,
  type PidFd,
  type PortablePosixSignal,
  POSIX_SIGALRM,
  POSIX_SIGHUP,
  POSIX_SIGINT,
  POSIX_SIGKILL,
  POSIX_SIGPIPE,
  POSIX_SIGQUIT,
  POSIX_SIGTERM,
  POSIX_STDERR_FD,
  POSIX_STDIN_FD,
  POSIX_STDOUT_FD,
  type PosixAbsPath,
  type PosixBrand,
  type PosixErrno,
  type PosixFd,
  type PosixSignal,
  type Pow2Length,
  type RawBytes,
  type ReadOnlyView,
  type Region,
  type RegionKind,
  type RelRef,
  type ResidualBitWidth,
  type SafeSubdomain,
  type SafeUInt53,
  type SemVer,
  type Sha256,
  type Sha256Bytes,
  type Sha256Hex,
  type SharedMemFd,
  type SingleOwner,
  type Sorted,
  type SortedAsc,
  type SortedDesc,
  type SortOrder,
  type Steady,
  type StrictlySorted,
  type StripAspects,
  type TcpListenerFd,
  type UInt32,
  type UInt64,
  type UnblockedNetworkPort,
  type UnblockedPort,
  type UniformDistribution,
  type UniqueKeys,
  type UnixDgramFd,
  type UnixListenerFd,
  type UnixSocketFd,
  type Utf8,
  validateAspect,
  type ValidHttpsUrl,
  type ValidSemVer,
  type WithAspect,
} from './index.js';
import type {
  Aligned as TypesAligned,
  Ascii as TypesAscii,
  Aspect as TypesAspect,
  AspectResult as TypesAspectResult,
  Blake3Hex as TypesBlake3Hex,
  ByteCount as TypesByteCount,
  HasAspect as TypesHasAspect,
  HexLowerString as TypesHexLowerString,
  JwtToken as TypesJwtToken,
  NetworkPort as TypesNetworkPort,
  PosixFd as TypesPosixFd,
  PureFilterOp as TypesPureFilterOp,
} from './types.js';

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

  it('keeps package sources free of node:* imports, runtime dependencies, and MULTIPLAT violations', async () => {
    const sourceFiles = [
      'auth.ts',
      'brands.ts',
      'bytes.ts',
      'contracts.ts',
      'digests.ts',
      'index.ts',
      'memory.ts',
      'network.ts',
      'numeric.ts',
      'posix.ts',
    ];
    for (const file of sourceFiles) {
      const content = await Bun.file(new URL(`./${file}`, import.meta.url)).text();
      expect(content).not.toMatch(/['"]node:/);
    }

    const pkg = await Bun.file(new URL('../package.json', import.meta.url)).json();
    expect<string[]>(Object.keys(pkg.dependencies ?? {})).toEqual(['@scriptc/types']);
    // @scriptc/types is pure type-only (zero runtime JS import/export emitted into dist/*.js).
    const emittedNumericJs = await Bun.file(new URL('../dist/numeric.js', import.meta.url)).text();
    expect(emittedNumericJs).not.toMatch(/^\s*(?:import|export)\b.*@scriptc\/types/m);
    const emittedPosixJs = await Bun.file(new URL('../dist/posix.js', import.meta.url)).text();
    expect(emittedPosixJs).not.toMatch(/^\s*(?:import|export)\b.*@scriptc\/types/m);
    expect(pkg.sideEffects).toBe(false);
    expect(pkg.license).toBe('MIT');
    expect(pkg.imports).toBeUndefined();
    expect<string[]>(Object.keys(pkg.exports['.'])).toEqual(['scriptc', 'types', 'import', 'default']);
    expect(pkg.exports['.']).toEqual({
      scriptc: './src/index.ts',
      types: './dist/index.d.ts',
      import: './dist/index.js',
      default: './dist/index.js',
    });
    expect<string[]>(Object.keys(pkg.exports['./source'])).toEqual(['scriptc', 'types', 'import', 'default']);
    expect(pkg.exports['./source']).toEqual({
      scriptc: './src/index.ts',
      types: './src/index.ts',
      import: './src/index.ts',
      default: './src/index.ts',
    });
  });
});

describe('isAsciiBytes & isAsciiString', () => {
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

  it('validates 7-bit ASCII strings with isAsciiString', () => {
    expect(isAsciiString('')).toBe(true);
    let allAsciiStr = '';
    for (let i = 0; i < 128; i++) {
      allAsciiStr += String.fromCharCode(i);
    }
    expect(isAsciiString(allAsciiStr)).toBe(true);
    expect(isAsciiString('hello, world! 0123456789')).toBe(true);

    expect(isAsciiString('\u0080')).toBe(false);
    expect(isAsciiString('café')).toBe(false);
    expect(isAsciiString('😀')).toBe(false);
    expect(isAsciiString('abc\u0080')).toBe(false);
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

describe('isNoJsonEscapeBytes, isNoJsonEscapeString & isNoPercentOrPlusBytes', () => {
  it('accepts empty, safe printable ASCII, DEL 0x7f, and UTF-8 bytes in isNoJsonEscapeBytes', () => {
    expect(isNoJsonEscapeBytes(new Uint8Array(0))).toBe(true);
    const safeBytes: number[] = [];
    for (let b = 0x20; b <= 0x7f; b++) {
      if (b === 0x22 || b === 0x5c) continue;
      safeBytes.push(b);
    }
    expect(isNoJsonEscapeBytes(new Uint8Array(safeBytes))).toBe(true);
    expect(isNoJsonEscapeBytes(utf8('hello/world:123_café-😀'))).toBe(true);
  });

  it('rejects C0 controls 0x00..0x1f, double-quote 0x22, and backslash 0x5c in isNoJsonEscapeBytes', () => {
    for (let b = 0x00; b <= 0x1f; b++) {
      expect(isNoJsonEscapeBytes(new Uint8Array([b]))).toBe(false);
      expect(isNoJsonEscapeBytes(new Uint8Array([0x61, b]))).toBe(false);
    }
    expect(isNoJsonEscapeBytes(new Uint8Array([0x22]))).toBe(false);
    expect(isNoJsonEscapeBytes(utf8('say "hi"'))).toBe(false);
    expect(isNoJsonEscapeBytes(new Uint8Array([0x5c]))).toBe(false);
    expect(isNoJsonEscapeBytes(utf8('a\\b'))).toBe(false);
  });

  it('accepts safe ASCII, Unicode, and valid surrogate pairs in isNoJsonEscapeString', () => {
    expect(isNoJsonEscapeString('')).toBe(true);
    expect(isNoJsonEscapeString("plain text 0123 !#$%&'()*+,-./:;<=>?@[]^_`{|}~")).toBe(true);
    expect(isNoJsonEscapeString('café 日本語 😀🚀')).toBe(true);
    expect(isNoJsonEscapeString('\u007f')).toBe(true);
  });

  it('rejects C0 controls, quote, backslash, and unpaired UTF-16 surrogates in isNoJsonEscapeString', () => {
    for (let c = 0x00; c <= 0x1f; c++) {
      expect(isNoJsonEscapeString(String.fromCharCode(c))).toBe(false);
      expect(isNoJsonEscapeString(`ok${String.fromCharCode(c)}`)).toBe(false);
    }
    expect(isNoJsonEscapeString('"')).toBe(false);
    expect(isNoJsonEscapeString('a"b')).toBe(false);
    expect(isNoJsonEscapeString('\\')).toBe(false);
    expect(isNoJsonEscapeString('a\\b')).toBe(false);
    // Unpaired surrogates
    expect(isNoJsonEscapeString('\ud800')).toBe(false);
    expect(isNoJsonEscapeString('\ud800a')).toBe(false);
    expect(isNoJsonEscapeString('\udc00')).toBe(false);
    expect(isNoJsonEscapeString('a\udfff')).toBe(false);
    expect(isNoJsonEscapeString('\udc00\ud800')).toBe(false);
  });

  it('validates isNoPercentOrPlusBytes and confirms HexLower implies NoJsonEscape & NoPercentOrPlus', () => {
    expect(isNoPercentOrPlusBytes(new Uint8Array(0))).toBe(true);
    expect(isNoPercentOrPlusBytes(utf8('abc-123_./:='))).toBe(true);
    expect(isNoPercentOrPlusBytes(new Uint8Array([0x24, 0x26, 0x2a, 0x2c]))).toBe(true);
    expect(isNoPercentOrPlusBytes(utf8('100%'))).toBe(false);
    expect(isNoPercentOrPlusBytes(utf8('a+b'))).toBe(false);

    const hex = utf8('0123456789abcdef');
    const acceptNoJsonAndNoPct = (b: Aspect<Uint8Array, NoJsonEscape | NoPercentOrPlus>): number => b.byteLength;
    if (isHexLowerBytes(hex)) {
      expect(acceptNoJsonAndNoPct(hex)).toBe(16);
    } else {
      throw new Error('Expected lowercase hex bytes to pass isHexLowerBytes');
    }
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
    expect(isPow2Length({ length: 2 ** 52 })).toBe(true);
  });

  it('rejects 0, -0, 3, non-pow2, negative, fractional, NaN, and Infinity lengths', () => {
    expect(isPow2Length(new Uint8Array(0))).toBe(false);
    expect(isPow2Length(new Uint8Array(3))).toBe(false);
    expect(isPow2Length(new Uint8Array(5))).toBe(false);
    expect(isPow2Length(new Uint8Array(6))).toBe(false);
    expect(isPow2Length({ length: (1 << 30) + 1 })).toBe(false);
    expect(isPow2Length({ length: 0x8000_0001 })).toBe(false);
    expect(isPow2Length({ length: 2 ** 32 + 1 })).toBe(false);
    expect(isPow2Length({ length: 2 ** 52 + 1 })).toBe(false);
    expect(isPow2Length({ length: 2 ** 53 })).toBe(false);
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

  it('accepts non-increasing and rejects ascending arrays in isSortedDescU32', () => {
    expect(isSortedDescU32(new Uint32Array(0))).toBe(true);
    expect(isSortedDescU32(new Uint32Array([42]))).toBe(true);
    expect(isSortedDescU32(new Uint32Array([10, 5, 5, 1, 0]))).toBe(true);
    expect(isSortedDescU32(new Uint32Array([0xffff_ffff, 0x8000_0000, 0x7fff_ffff, 1, 0]))).toBe(true);

    expect(isSortedDescU32(new Uint32Array([1, 2]))).toBe(false);
    expect(isSortedDescU32(new Uint32Array([5, 3, 4]))).toBe(false);
    expect(isSortedDescU32(new Uint32Array([0x7fff_ffff, 0x8000_0000]))).toBe(false);
  });
});

describe('assertAspect, narrowAspect & validateAspect checked boundary helpers', () => {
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

  it('returns typed AspectResult (AspectOk / AspectErr) from validateAspect without throwing', () => {
    const errSpec: AspectValidationError<'INVALID_DURATION_MS'> = {
      code: 'INVALID_DURATION_MS',
      operation: 'parseTimeout',
      subject: 'timeoutMs',
      message: 'timeoutMs must be a non-negative safe integer',
    };

    const okRes: AspectResult<DurationMs, 'INVALID_DURATION_MS'> = validateAspect(250, isDurationMs, errSpec);
    expect(okRes.ok).toBe(true);
    if (okRes.ok) {
      const narrowedOk: AspectOk<DurationMs> = okRes;
      expect<number>(narrowedOk.value).toBe(250);
    }

    const errRes: AspectResult<DurationMs, 'INVALID_DURATION_MS'> = validateAspect(-1, isDurationMs, errSpec);
    expect(errRes.ok).toBe(false);
    if (!errRes.ok) {
      const narrowedErr: AspectErr<'INVALID_DURATION_MS'> = errRes;
      expect(narrowedErr.error).toEqual(errSpec);
    }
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

describe('@smoothbricks/aspects standard digests, ByteCount, DurationMs, network, SemVer & auth brands', () => {
  it('validates Blake3/Sha256 hex & byte digests carrying UniformDistribution and CollisionResistant', () => {
    const hex64 = '0123456789abcdef'.repeat(4);
    const bytes32 = new Uint8Array(32);
    const offsetSlice32 = new Uint8Array(64).subarray(16, 48);

    expect(isHex64Lower(hex64)).toBe(true);
    expect(isHex64Lower('a'.repeat(64))).toBe(true);
    expect(isHex64Lower('')).toBe(false);
    expect(isHex64Lower('A'.repeat(64))).toBe(false);
    expect(isHex64Lower(`${'a'.repeat(63)}A`)).toBe(false);
    expect(isHex64Lower(`${'a'.repeat(63)}g`)).toBe(false);
    expect(isHex64Lower(`${'a'.repeat(63)}/`)).toBe(false);
    expect(isHex64Lower(`${'a'.repeat(63)}:`)).toBe(false);
    expect(isHex64Lower(`${'a'.repeat(63)}\``)).toBe(false);
    expect(isHex64Lower('a'.repeat(63))).toBe(false);
    expect(isHex64Lower('a'.repeat(65))).toBe(false);

    expect(isBlake3Hex(hex64)).toBe(true);
    expect(isBlake3Hex('A'.repeat(64))).toBe(false);
    expect(isBlake3Hex('a'.repeat(63))).toBe(false);
    expect(isSha256Hex(hex64)).toBe(true);
    expect(isSha256Hex('G'.repeat(64))).toBe(false);

    expect(isBlake3Bytes(bytes32)).toBe(true);
    expect(isBlake3Bytes(offsetSlice32)).toBe(true);
    expect(isBlake3Bytes(new Uint8Array(0))).toBe(false);
    expect(isBlake3Bytes(new Uint8Array(31))).toBe(false);
    expect(isBlake3Bytes(new Uint8Array(33))).toBe(false);

    expect(isSha256Bytes(bytes32)).toBe(true);
    expect(isSha256Bytes(offsetSlice32)).toBe(true);
    expect(isSha256Bytes(new Uint8Array(0))).toBe(false);
    expect(isSha256Bytes(new Uint8Array(31))).toBe(false);
    expect(isSha256Bytes(new Uint8Array(33))).toBe(false);

    // Compile-time checks: algorithm separation & UniformDistribution/CollisionResistant propagation.
    const acceptUniformBytes = (_b: Aspect<Uint8Array, UniformDistribution>): void => {};
    const acceptCollisionBytes = (_b: Aspect<Uint8Array, CollisionResistant>): void => {};
    const acceptDigest32 = (_b: Digest32Bytes): void => {};
    const acceptHexDigest64 = (_s: HexDigest64): void => {};
    const acceptUniformStr = (_s: Aspect<string, UniformDistribution | NoJsonEscape>): void => {};
    const acceptBlake3Only = (_b: Blake3Bytes): void => {};
    const acceptBlake3HexOnly = (_s: Blake3Hex): void => {};
    const acceptSha256HexOnly = (_s: Sha256Hex): void => {};

    if (isBlake3Bytes(bytes32)) {
      acceptUniformBytes(bytes32);
      acceptCollisionBytes(bytes32);
      acceptDigest32(bytes32);
      acceptBlake3Only(bytes32);
    }
    if (isBlake3Hex(hex64)) {
      acceptUniformStr(hex64);
      acceptHexDigest64(hex64);
      acceptBlake3HexOnly(hex64);
    }
    if (isSha256Hex(hex64)) {
      acceptHexDigest64(hex64);
      acceptSha256HexOnly(hex64);
    }

    type _DigestTags = Blake3 | Sha256 | CryptographicDigest;
    const digestTagSample: _DigestTags = 'Blake3';
    expect(digestTagSample).toBe('Blake3');

    const verifyAlgorithmSeparation = (sha: Sha256Bytes, shaHex: Sha256Hex, raw: Uint8Array): void => {
      acceptUniformBytes(sha);
      acceptDigest32(sha);
      // @ts-expect-error Sha256Bytes cannot satisfy Blake3Bytes
      acceptBlake3Only(sha);
      // @ts-expect-error Sha256Hex cannot satisfy Blake3Hex
      acceptBlake3HexOnly(shaHex);
      // @ts-expect-error unbranded Uint8Array cannot satisfy UniformDistribution
      acceptUniformBytes(raw);
    };
    expect(typeof verifyAlgorithmSeparation).toBe('function');
  });

  it('validates ByteCount, NonZeroByteCount, DurationMs, NonZeroDurationMs, and isBoundedInt', () => {
    expect(isByteCount(0)).toBe(true);
    expect(isByteCount(1)).toBe(true);
    expect(isByteCount(1024)).toBe(true);
    expect(isByteCount(Number.MAX_SAFE_INTEGER)).toBe(true);
    expect(isByteCount(-1)).toBe(false);
    expect(isByteCount(0.5)).toBe(false);
    expect(isByteCount(1.5)).toBe(false);
    expect(isByteCount(Number.MAX_SAFE_INTEGER + 1)).toBe(false);
    expect(isByteCount(Number.NaN)).toBe(false);
    expect(isByteCount(Number.POSITIVE_INFINITY)).toBe(false);
    expect(isByteCount(Number.NEGATIVE_INFINITY)).toBe(false);

    expect(isNonZeroByteCount(0)).toBe(false);
    expect(isNonZeroByteCount(-0)).toBe(false);
    expect(isNonZeroByteCount(1)).toBe(true);
    expect(isNonZeroByteCount(Number.MAX_SAFE_INTEGER)).toBe(true);
    expect(isNonZeroByteCount(Number.MAX_SAFE_INTEGER + 1)).toBe(false);
    expect(isNonZeroByteCount(-5)).toBe(false);
    expect(isNonZeroByteCount(1.25)).toBe(false);

    expect(isDurationMs(0)).toBe(true);
    expect(isDurationMs(1)).toBe(true);
    expect(isDurationMs(60_000)).toBe(true);
    expect(isDurationMs(Number.MAX_SAFE_INTEGER)).toBe(true);
    expect(isDurationMs(-1)).toBe(false);
    expect(isDurationMs(0.1)).toBe(false);
    expect(isDurationMs(Number.MAX_SAFE_INTEGER + 1)).toBe(false);
    expect(isDurationMs(Number.NaN)).toBe(false);
    expect(isDurationMs(Number.POSITIVE_INFINITY)).toBe(false);
    expect(isDurationMs(Number.NEGATIVE_INFINITY)).toBe(false);

    expect(isNonZeroDurationMs(0)).toBe(false);
    expect(isNonZeroDurationMs(-0)).toBe(false);
    expect(isNonZeroDurationMs(1)).toBe(true);
    expect(isNonZeroDurationMs(5_000)).toBe(true);
    expect(isNonZeroDurationMs(Number.MAX_SAFE_INTEGER)).toBe(true);
    expect(isNonZeroDurationMs(Number.MAX_SAFE_INTEGER + 1)).toBe(false);
    expect(isNonZeroDurationMs(-10)).toBe(false);
    expect(isNonZeroDurationMs(2.5)).toBe(false);
    expect(isNonZeroDurationMs(Number.NaN)).toBe(false);

    expect(isBoundedInt(1, 1, 100)).toBe(true);
    expect(isBoundedInt(42, 1, 100)).toBe(true);
    expect(isBoundedInt(100, 1, 100)).toBe(true);
    expect(isBoundedInt(-10, -10, 10)).toBe(true);
    expect(isBoundedInt(0, 1, 100)).toBe(false);
    expect(isBoundedInt(101, 1, 100)).toBe(false);
    expect(isBoundedInt(1.5, 1, 100)).toBe(false);
    expect(isBoundedInt(5, 1.5, 10)).toBe(false);
    expect(isBoundedInt(5, 1, 10.5)).toBe(false);
    expect(isBoundedInt(5, 10, 1)).toBe(false);

    // Compile-time nominal separation: ByteCount and DurationMs cannot be interchanged.
    const acceptByteCount = (n: ByteCount): number => n;
    const acceptDurationMs = (n: DurationMs): number => n;
    const acceptNonNegative = (n: Aspect<SafeUInt53, NonNegative>): number => n;

    type _NumericTags = ByteCountTag | DurationMsTag;
    const numTagSample: _NumericTags = 'DurationMs';
    expect(numTagSample).toBe('DurationMs');

    const verifyUnitSeparation = (
      bytes: ByteCount,
      nzBytes: NonZeroByteCount,
      ms: DurationMs,
      nzMs: NonZeroDurationMs,
    ): void => {
      acceptByteCount(nzBytes);
      acceptDurationMs(nzMs);
      acceptNonNegative(bytes);
      acceptNonNegative(ms);
      // @ts-expect-error ByteCount cannot satisfy DurationMs
      acceptDurationMs(bytes);
      // @ts-expect-error DurationMs cannot satisfy ByteCount
      acceptByteCount(ms);
      // @ts-expect-error plain number cannot satisfy DurationMs
      acceptDurationMs(100);
    };
    expect(typeof verifyUnitSeparation).toBe('function');
  });

  it('validates NetworkPort, LoopbackPort, and UnblockedPort boundaries', () => {
    expect(isNetworkPort(1)).toBe(true);
    expect(isNetworkPort(80)).toBe(true);
    expect(isNetworkPort(443)).toBe(true);
    expect(isNetworkPort(8080)).toBe(true);
    expect(isNetworkPort(65_535)).toBe(true);

    expect(isNetworkPort(0)).toBe(false);
    expect(isNetworkPort(-0)).toBe(false);
    expect(isNetworkPort(-1)).toBe(false);
    expect(isNetworkPort(65_536)).toBe(false);
    expect(isNetworkPort(0x1_0000_0050)).toBe(false); // 2^32 + 80 wraps via | 0
    expect(isNetworkPort(80.5)).toBe(false);
    expect(isNetworkPort(Number.NaN)).toBe(false);
    expect(isNetworkPort(Number.POSITIVE_INFINITY)).toBe(false);

    // Direct number calls & NetworkPort-narrowed calls on isUnblockedPort:
    const blockedSamples = [1, 7, 21, 22, 25, 53, 110, 465, 587, 993, 2049, 4190, 5060, 6000, 6667, 6697, 10080];
    for (const port of blockedSamples) {
      expect(isNetworkPort(port)).toBe(true);
      expect(isUnblockedPort(port)).toBe(false);
    }

    const unblockedSamples = [2, 24, 80, 443, 3000, 4189, 4191, 6001, 8080, 10079, 10081, 65_535];
    for (const port of unblockedSamples) {
      expect(isNetworkPort(port)).toBe(true);
      expect(isUnblockedPort(port)).toBe(true);
    }

    // Out-of-range / non-integer values rejected directly by isUnblockedPort:
    expect(isUnblockedPort(0)).toBe(false);
    expect(isUnblockedPort(-1)).toBe(false);
    expect(isUnblockedPort(65_536)).toBe(false);
    expect(isUnblockedPort(8080.5)).toBe(false);
    expect(isUnblockedPort(Number.NaN)).toBe(false);

    const acceptPort = (p: NetworkPort): number => p;
    const acceptLoopback = (p: LoopbackPort): number => p;
    const acceptUnblocked = (p: UnblockedNetworkPort): number => p;
    const portTag: UnblockedPort = 'UnblockedPort';
    expect(portTag).toBe('UnblockedPort');

    const candidate = 8080;
    if (isUnblockedPort(candidate)) {
      expect(acceptPort(candidate)).toBe(8080);
      expect(acceptLoopback(candidate)).toBe(8080);
      expect(acceptUnblocked(candidate)).toBe(8080);
    }

    const verifyPortSeparation = (netPort: NetworkPort): void => {
      acceptPort(netPort);
      // @ts-expect-error NetworkPort alone cannot satisfy UnblockedNetworkPort
      acceptUnblocked(netPort);
    };
    expect(typeof verifyPortSeparation).toBe('function');
  });

  it('validates LocalhostHostname boundaries', () => {
    const label63 = 'a'.repeat(63);
    const label64 = 'a'.repeat(64);
    // Max total DNS length = 253: 63 + '.' + 63 + '.' + 63 + '.' + 51 + '.localhost' (10) = 253
    const max253 = `${label63}.${label63}.${label63}.${'b'.repeat(51)}.localhost`;
    const over254 = `${label63}.${label63}.${label63}.${'b'.repeat(52)}.localhost`;
    expect(max253.length).toBe(253);
    expect(over254.length).toBe(254);

    expect(isLocalhostHostname('a.localhost')).toBe(true);
    expect(isLocalhostHostname('0.localhost')).toBe(true);
    expect(isLocalhostHostname('app.localhost')).toBe(true);
    expect(isLocalhostHostname('feat-1.api-v2.localhost')).toBe(true);
    expect(isLocalhostHostname(`${label63}.localhost`)).toBe(true);
    expect(isLocalhostHostname(max253)).toBe(true);

    expect(isLocalhostHostname('')).toBe(false);
    expect(isLocalhostHostname('localhost')).toBe(false);
    expect(isLocalhostHostname('.localhost')).toBe(false);
    expect(isLocalhostHostname('App.localhost')).toBe(false);
    expect(isLocalhostHostname('app.LOCALHOST')).toBe(false);
    expect(isLocalhostHostname('-bad.localhost')).toBe(false);
    expect(isLocalhostHostname('bad-.localhost')).toBe(false);
    expect(isLocalhostHostname('bad..localhost')).toBe(false);
    expect(isLocalhostHostname('a.-b.localhost')).toBe(false);
    expect(isLocalhostHostname('a_b.localhost')).toBe(false);
    expect(isLocalhostHostname('a b.localhost')).toBe(false);
    expect(isLocalhostHostname(`${label64}.localhost`)).toBe(false);
    expect(isLocalhostHostname(over254)).toBe(false);
    expect(isLocalhostHostname('cache.test')).toBe(false);
    expect(isLocalhostHostname('café.localhost')).toBe(false);

    const subTag: SafeSubdomain = 'SafeSubdomain';
    const acceptLocalhost = (h: LocalhostHostname): string => h;
    expect(subTag).toBe('SafeSubdomain');
    const validHost = 'api.localhost';
    if (isLocalhostHostname(validHost)) {
      expect(acceptLocalhost(validHost)).toBe('api.localhost');
    }
  });

  it('validates HttpsUrl authority, port, IPv6, and control-char boundaries', () => {
    const httpsPrefix = 'https:' + '//';
    const httpPrefix = 'http:' + '//';

    expect(isHttpsUrl(`${httpsPrefix}cache.test`)).toBe(true);
    expect(isHttpsUrl(`${httpsPrefix}cache.test/v1/cache`)).toBe(true);
    expect(isHttpsUrl(`${httpsPrefix}cache.test:443/v1?key=1&mode=fast#top`)).toBe(true);
    expect(isHttpsUrl(`${httpsPrefix}sub.example.com./path`)).toBe(true);
    expect(isHttpsUrl(`${httpsPrefix}user:pass@cache.test:8443/api`)).toBe(true);
    expect(isHttpsUrl(`${httpsPrefix}[::1]/health`)).toBe(true);
    expect(isHttpsUrl(`${httpsPrefix}[::1]:8443/health`)).toBe(true);
    expect(isHttpsUrl(`${httpsPrefix}[2001:db8::1]:443/v1`)).toBe(true);

    expect(isHttpsUrl('')).toBe(false);
    expect(isHttpsUrl(`${httpPrefix}cache.test`)).toBe(false);
    expect(isHttpsUrl('HTTPS://cache.test')).toBe(false);
    expect(isHttpsUrl(httpsPrefix)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}/path`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}?q=1`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}#frag`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}:443/path`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}user@/path`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}.example.com/path`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}a..b.com/path`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}cache.test:/path`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}cache.test:0/path`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}cache.test:65536/path`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}cache.test:abc/path`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}[::1/path`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}[]/path`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}[::1]extra/path`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}[::1]:99999/path`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}cache.test\\evil/path`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}cache.test/bad space`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}cache.test/bad\tchar`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}cache.test/bad\nchar`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}cache.test/bad\x7f`)).toBe(false);
    expect(isHttpsUrl(`${httpsPrefix}café.test/path`)).toBe(false);

    const urlTag: ValidHttpsUrl = 'ValidHttpsUrl';
    const acceptHttps = (u: HttpsUrl): string => u;
    expect(urlTag).toBe('ValidHttpsUrl');
    const validUrl = `${httpsPrefix}cache.test/ok`;
    if (isHttpsUrl(validUrl)) {
      expect(acceptHttps(validUrl)).toBe(validUrl);
    }
  });

  it('validates SemVer 2.0.0 boundaries', () => {
    const validSemVers = [
      '0.0.0',
      '1.2.3',
      '10.20.30',
      '0.1.0-0',
      '0.1.0-alpha',
      '0.1.0-alpha.1',
      '0.1.0-01a',
      '0.1.0-alpha-1.beta-2',
      '0.1.0-alpha.1+build.42',
      '1.0.0+001',
      '1.0.0+20130313144700',
      '1.0.0-beta+exp.sha.5114f85',
    ];
    for (const v of validSemVers) {
      expect(isSemVer(v)).toBe(true);
    }

    const invalidSemVers = [
      '',
      '1',
      '1.2',
      '1.2.3.4',
      'v1.2.3',
      '01.2.3',
      '1.02.3',
      '1.2.03',
      '1.2.3-',
      '1.2.3+',
      '1.2.3-01',
      '1.2.3-alpha.01',
      '1.2.3-a..b',
      '1.2.3-.a',
      '1.2.3-a.',
      '1.2.3+a..b',
      '1.2.3+.a',
      '1.2.3+a.',
      '1.2.3+a+b',
      '1.2.3-a_b',
      '1.2.3+a_b',
      '1.2.3 ',
      ' 1.2.3',
    ];
    for (const v of invalidSemVers) {
      expect(isSemVer(v)).toBe(false);
    }

    const semverTag: ValidSemVer = 'ValidSemVer';
    const acceptSemVer = (v: SemVer): string => v;
    expect(semverTag).toBe('ValidSemVer');
    const validVer = '1.2.3-rc.1';
    if (isSemVer(validVer)) {
      expect(acceptSemVer(validVer)).toBe('1.2.3-rc.1');
    }
  });

  it('validates JwtToken compact 3-segment base64url boundaries', () => {
    expect(isJwtToken('eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ1c2VyIn0.sig_123-abc')).toBe(true);
    expect(isJwtToken('A.B.C')).toBe(true);
    expect(isJwtToken('abc_DEF-012.xyz_789-UVW.0123456789-_AZaz')).toBe(true);

    expect(isJwtToken('')).toBe(false);
    expect(isJwtToken('single')).toBe(false);
    expect(isJwtToken('only.two')).toBe(false);
    expect(isJwtToken('a.b.c.d')).toBe(false);
    expect(isJwtToken('.b.c')).toBe(false);
    expect(isJwtToken('a..c')).toBe(false);
    expect(isJwtToken('a.b.')).toBe(false);
    expect(isJwtToken('a.b.c+bad')).toBe(false);
    expect(isJwtToken('a.b.c/bad')).toBe(false);
    expect(isJwtToken('a.b.c=')).toBe(false);
    expect(isJwtToken('a.b.c ')).toBe(false);
    expect(isJwtToken('a.b.c\n')).toBe(false);
    expect(isJwtToken('a.b.café')).toBe(false);

    const jwsTag: CompactJws = 'CompactJws';
    const acceptJwt = (t: JwtToken): string => t;
    expect(jwsTag).toBe('CompactJws');
    const sample = 'eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ1c2VyIn0.sig_123-abc';
    if (isJwtToken(sample)) {
      expect(acceptJwt(sample)).toBe(sample);
    }

    // Compile-time check: unbranded string or SemVer cannot forge JwtToken.
    const verifyJwtSeparation = (ver: SemVer, raw: string): void => {
      // @ts-expect-error SemVer cannot satisfy JwtToken
      acceptJwt(ver);
      // @ts-expect-error unbranded string cannot satisfy JwtToken
      acceptJwt(raw);
    };
    expect(typeof verifyJwtSeparation).toBe('function');
  });
});

describe('@smoothbricks/aspects POSIX handle brands & sound portable admission guards', () => {
  it('exports universally portable branded POSIX fd and signal constants', () => {
    const acceptFd = (fd: PosixFd): number => fd;
    const acceptSig = (sig: PosixSignal): number => sig;
    const acceptPortableSig = (sig: PortablePosixSignal): number => sig;

    expect(acceptFd(POSIX_STDIN_FD)).toBe(0);
    expect(acceptFd(POSIX_STDOUT_FD)).toBe(1);
    expect(acceptFd(POSIX_STDERR_FD)).toBe(2);

    expect(acceptPortableSig(POSIX_SIGHUP)).toBe(1);
    expect(acceptPortableSig(POSIX_SIGINT)).toBe(2);
    expect(acceptPortableSig(POSIX_SIGQUIT)).toBe(3);
    expect(acceptPortableSig(POSIX_SIGKILL)).toBe(9);
    expect(acceptPortableSig(POSIX_SIGPIPE)).toBe(13);
    expect(acceptPortableSig(POSIX_SIGALRM)).toBe(14);
    expect(acceptPortableSig(POSIX_SIGTERM)).toBe(15);

    // PortablePosixSignal widens covariantly to PosixSignal with zero casts.
    expect(acceptSig(POSIX_SIGHUP)).toBe(1);
    expect(acceptSig(POSIX_SIGINT)).toBe(2);
    expect(acceptSig(POSIX_SIGQUIT)).toBe(3);
    expect(acceptSig(POSIX_SIGKILL)).toBe(9);
    expect(acceptSig(POSIX_SIGPIPE)).toBe(13);
    expect(acceptSig(POSIX_SIGALRM)).toBe(14);
    expect(acceptSig(POSIX_SIGTERM)).toBe(15);
  });

  it('validates non-negative int32 file descriptor range in isNonNegativeInt32, isPosixFd, and asPosixFd', () => {
    const validFds = [0, 1, 2, 3, 42, 1024, 0x7fffffff];
    const invalidFds = [
      -1,
      -42,
      -0x80000000,
      0x80000000,
      Number.MAX_SAFE_INTEGER,
      1.5,
      0.1,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.NEGATIVE_INFINITY,
    ];

    for (const v of validFds) {
      expect(isNonNegativeInt32(v)).toBe(true);
      expect(isPosixFd(v)).toBe(true);
      expect<number | undefined>(asPosixFd(v)).toBe(v);
    }

    for (const v of invalidFds) {
      expect(isNonNegativeInt32(v)).toBe(false);
      expect(isPosixFd(v)).toBe(false);
      expect(asPosixFd(v)).toBeUndefined();
    }
  });

  it('validates ONLY the 7 universally portable POSIX signal numbers in isPortablePosixSignal', () => {
    const portable = new Set([1, 2, 3, 9, 13, 14, 15]);
    for (let sig = -2; sig <= 65; sig += 1) {
      expect(isPortablePosixSignal(sig)).toBe(portable.has(sig));
    }
    expect(isPortablePosixSignal(-0)).toBe(false);
    expect(isPortablePosixSignal(1.5)).toBe(false);
    expect(isPortablePosixSignal(Number.NaN)).toBe(false);
    expect(isPortablePosixSignal(Number.POSITIVE_INFINITY)).toBe(false);
    expect(isPortablePosixSignal(Number.NEGATIVE_INFINITY)).toBe(false);

    const acceptSig = (sig: PosixSignal): number => sig;
    const acceptPortableSig = (sig: PortablePosixSignal): number => sig;
    const raw = 15;
    if (isPortablePosixSignal(raw)) {
      expect(acceptPortableSig(raw)).toBe(15);
      expect(acceptSig(raw)).toBe(15);
    } else {
      throw new Error('Expected SIGTERM (15) to pass isPortablePosixSignal');
    }

    // False branch of isPortablePosixSignal MUST preserve PosixSignal (e.g. target-OS SIGUSR1) rather than narrowing to never.
    const classifySignal = (sig: PosixSignal): 'portable' | 'target-os' => {
      if (!isPortablePosixSignal(sig)) {
        const preserved: PosixSignal = sig;
        void acceptSig(preserved);
        return 'target-os';
      }
      const narrowed: PortablePosixSignal = sig;
      void acceptPortableSig(narrowed);
      return 'portable';
    };
    expect(classifySignal(POSIX_SIGTERM)).toBe('portable');
  });

  it('validates PosixAbsPath boundaries (leading slash, non-empty, no NUL)', () => {
    for (const p of ['/', '/tmp', '/tmp/sock.ipc', '/var/run/app/daemon.lock', '/a/b/c']) {
      expect(isPosixAbsPath(p)).toBe(true);
      expect<string | undefined>(asPosixAbsPath(p)).toBe(p);
    }
    for (const bad of ['', 'rel/path', './rel', '../up', 'tmp', '/tmp/a\0b', '\0/tmp', '/\0']) {
      expect(isPosixAbsPath(bad)).toBe(false);
      expect(asPosixAbsPath(bad)).toBeUndefined();
    }
  });

  it('enforces compile-time subtyping, nominal separation, @scriptc/experimental interop, and StripAspects', () => {
    type IsExact<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
    type AssertTrue<T extends true> = T;

    // StripAspects cleanly recovers raw runtime types for all POSIX branded types.
    type _StripErrno = AssertTrue<IsExact<StripAspects<PosixErrno>, number>>;
    type _StripFd = AssertTrue<IsExact<StripAspects<PosixFd>, number>>;
    type _StripUnixSocket = AssertTrue<IsExact<StripAspects<UnixSocketFd>, number>>;
    type _StripUnixListener = AssertTrue<IsExact<StripAspects<UnixListenerFd>, number>>;
    type _StripUnixDgram = AssertTrue<IsExact<StripAspects<UnixDgramFd>, number>>;
    type _StripTcpListener = AssertTrue<IsExact<StripAspects<TcpListenerFd>, number>>;
    type _StripEventFd = AssertTrue<IsExact<StripAspects<EventFd>, number>>;
    type _StripSharedMem = AssertTrue<IsExact<StripAspects<SharedMemFd>, number>>;
    type _StripLock = AssertTrue<IsExact<StripAspects<LockFd>, number>>;
    type _StripPidFd = AssertTrue<IsExact<StripAspects<PidFd>, number>>;
    type _StripChildPid = AssertTrue<IsExact<StripAspects<ChildPid>, number>>;
    type _StripSignal = AssertTrue<IsExact<StripAspects<PosixSignal>, number>>;
    type _StripPortableSignal = AssertTrue<IsExact<StripAspects<PortablePosixSignal>, number>>;
    type _StripAbsPath = AssertTrue<IsExact<StripAspects<PosixAbsPath>, string>>;
    type _StripMmapView = AssertTrue<IsExact<StripAspects<MmapSharedView>, Uint8Array>>;

    // Exact bidirectional structural interoperability against the real pinned `@scriptc/experimental` declarations.
    type _InteropBrand = AssertTrue<IsExact<PosixBrand<'PosixFd'>, ExperimentalPosixBrand<'PosixFd'>>>;
    type _InteropErrno = AssertTrue<IsExact<PosixErrno, ExperimentalPosixErrno>>;
    type _InteropFd = AssertTrue<IsExact<PosixFd, ExperimentalPosixFd>>;
    type _InteropUnixSocket = AssertTrue<IsExact<UnixSocketFd, ExperimentalUnixSocketFd>>;
    type _InteropUnixListener = AssertTrue<IsExact<UnixListenerFd, ExperimentalUnixListenerFd>>;
    type _InteropSharedMem = AssertTrue<IsExact<SharedMemFd, ExperimentalSharedMemFd>>;
    type _InteropLock = AssertTrue<IsExact<LockFd, ExperimentalLockFd>>;
    type _InteropPidFd = AssertTrue<IsExact<PidFd, ExperimentalPidFd>>;
    type _InteropChildPid = AssertTrue<IsExact<ChildPid, ExperimentalChildPid>>;
    type _InteropSignal = AssertTrue<IsExact<PosixSignal, ExperimentalPosixSignal>>;
    type _InteropPortableSignal = AssertTrue<PortablePosixSignal extends ExperimentalPosixSignal ? true : false>;
    type _InteropAbsPath = AssertTrue<IsExact<PosixAbsPath, ExperimentalPosixAbsPath>>;
    type _InteropMmapView = AssertTrue<IsExact<MmapSharedView, ExperimentalMmapSharedView>>;
    type _BrandAliasCheck = AssertTrue<IsExact<PosixFd, number & PosixBrand<'PosixFd'>>>;

    const acceptErrno = (e: PosixErrno): number => e;
    const acceptFd = (fd: PosixFd): number => fd;
    const acceptSocket = (fd: UnixSocketFd): number => fd;
    const acceptListener = (fd: UnixListenerFd): number => fd;
    const acceptUnixDgram = (fd: UnixDgramFd): number => fd;
    const acceptTcpListener = (fd: TcpListenerFd): number => fd;
    const acceptEventFd = (fd: EventFd): number => fd;
    const acceptShm = (fd: SharedMemFd): number => fd;
    const acceptLock = (fd: LockFd): number => fd;
    const acceptPidFd = (fd: PidFd): number => fd;
    const acceptPid = (pid: ChildPid): number => pid;
    const acceptSig = (sig: PosixSignal): number => sig;
    const acceptPortableSig = (sig: PortablePosixSignal): number => sig;
    const acceptPath = (p: PosixAbsPath): string => p;
    const acceptMmap = (v: MmapSharedView): number => v.byteLength;

    const verifyPosixBoundaries = (
      rawNum: number,
      rawStr: string,
      rawBuf: Uint8Array,
      errnoVal: PosixErrno,
      fd: PosixFd,
      unixSock: UnixSocketFd,
      unixListener: UnixListenerFd,
      unixDgram: UnixDgramFd,
      tcpListener: TcpListenerFd,
      eventFd: EventFd,
      shmFd: SharedMemFd,
      lockFd: LockFd,
      pFd: PidFd,
      pid: ChildPid,
      sig: PosixSignal,
      portableSig: PortablePosixSignal,
      absPath: PosixAbsPath,
      mmap: MmapSharedView,
      expSock: ExperimentalUnixSocketFd,
      expErrno: ExperimentalPosixErrno,
      expPath: ExperimentalPosixAbsPath,
      expMmap: ExperimentalMmapSharedView,
      expOpen: typeof experimentalPosixOpenFile,
      expBind: typeof experimentalPosixBindUnixListener,
      expAccept: typeof experimentalPosixAcceptUnix,
      expVerifySock: typeof experimentalPosixVerifyUnixSocketFd,
      expClose: typeof experimentalPosixClose,
      expKill: typeof experimentalPosixKill,
      expMmapFn: typeof experimentalPosixMmapShared,
      expMunmapFn: typeof experimentalPosixMunmapShared,
      expIsOk: typeof experimentalPosixIsOk,
      expIsErr: typeof experimentalPosixIsErr,
    ): void => {
      // Specialized fd subtypes and PortablePosixSignal widen cleanly with zero casts.
      acceptFd(unixSock);
      acceptFd(unixListener);
      acceptFd(unixDgram);
      acceptFd(tcpListener);
      acceptFd(eventFd);
      acceptFd(shmFd);
      acceptFd(lockFd);
      acceptFd(pFd);
      acceptSig(portableSig);
      acceptPortableSig(portableSig);

      // Zero-cast bidirectional interop with real pinned `@scriptc/experimental` intrinsics.
      acceptSocket(expSock);
      acceptFd(expSock);
      acceptErrno(expErrno);
      acceptPath(expPath);
      acceptPath(absPath);
      acceptMmap(expMmap);
      acceptMmap(mmap);
      const _expSockFromAspects: ExperimentalUnixSocketFd = unixSock;
      const _expErrnoFromAspects: ExperimentalPosixErrno = errnoVal;
      const _expPathFromAspects: ExperimentalPosixAbsPath = absPath;
      const _expMmapFromAspects: ExperimentalMmapSharedView = mmap;
      void _expSockFromAspects;
      void _expErrnoFromAspects;
      void _expPathFromAspects;
      void _expMmapFromAspects;

      const openRes: PosixFd | PosixErrno = expOpen(absPath, 0, 0o600);
      if (expIsOk(openRes)) {
        const openedFd: PosixFd = openRes;
        expClose(openedFd);
      }
      if (expIsErr(openRes)) {
        const openErr: PosixErrno = openRes;
        acceptErrno(openErr);
      }
      const listenerRes = expBind(absPath, 0o600, 128);
      if (expIsOk(listenerRes)) {
        const boundListener: UnixListenerFd = listenerRes;
        const acceptedRes = expAccept(boundListener, new Uint32Array(2));
        if (expIsOk(acceptedRes)) {
          const clientSock: UnixSocketFd = acceptedRes;
          expClose(clientSock);
        }
        expClose(boundListener);
      }
      const verifiedSock = expVerifySock(unixSock);
      if (expIsOk(verifiedSock)) {
        acceptSocket(verifiedSock);
      }
      const mapped: MmapSharedView = expMmapFn(shmFd, 4096);
      expMunmapFn(mapped);
      expMunmapFn(mmap);
      expKill(pid, sig);
      expKill(pid, portableSig);
      expKill(pid, POSIX_SIGTERM);

      // Union narrowing: `false` branch of isPortablePosixSignal retains PosixSignal (does NOT collapse to never).
      if (!isPortablePosixSignal(sig)) {
        type _RemainingSignalIsPosixSignal = AssertTrue<IsExact<typeof sig, PosixSignal>>;
        const _keepSig: _RemainingSignalIsPosixSignal = true;
        void _keepSig;
        expKill(pid, sig);
      }

      // @ts-expect-error PosixSignal cannot be passed where PortablePosixSignal is expected
      acceptPortableSig(sig);
      // @ts-expect-error raw number cannot be passed where PosixErrno is expected
      acceptErrno(rawNum);
      // @ts-expect-error PosixErrno is NOT assignable to PosixFd
      acceptFd(errnoVal);
      // @ts-expect-error PosixFd is NOT assignable to PosixErrno
      acceptErrno(fd);
      // @ts-expect-error raw number cannot be passed where PosixFd is expected
      acceptFd(rawNum);
      // @ts-expect-error raw number cannot be passed where UnixSocketFd is expected
      acceptSocket(rawNum);
      // @ts-expect-error raw number cannot be passed where UnixDgramFd is expected
      acceptUnixDgram(rawNum);
      // @ts-expect-error raw number cannot be passed where TcpListenerFd is expected
      acceptTcpListener(rawNum);
      // @ts-expect-error raw number cannot be passed where EventFd is expected
      acceptEventFd(rawNum);
      // @ts-expect-error raw number cannot be passed where ChildPid is expected
      acceptPid(rawNum);
      // @ts-expect-error raw number cannot be passed where PosixSignal is expected
      acceptSig(rawNum);
      // @ts-expect-error raw string cannot be passed where PosixAbsPath is expected
      acceptPath(rawStr);
      // @ts-expect-error raw Uint8Array cannot be passed where MmapSharedView is expected
      acceptMmap(rawBuf);

      // @ts-expect-error PosixFd cannot be passed where UnixSocketFd is expected
      acceptSocket(fd);
      // @ts-expect-error PosixFd cannot be passed where UnixListenerFd is expected
      acceptListener(fd);
      // @ts-expect-error PosixFd cannot be passed where UnixDgramFd is expected
      acceptUnixDgram(fd);
      // @ts-expect-error PosixFd cannot be passed where TcpListenerFd is expected
      acceptTcpListener(fd);
      // @ts-expect-error PosixFd cannot be passed where EventFd is expected
      acceptEventFd(fd);
      // @ts-expect-error PosixFd cannot be passed where SharedMemFd is expected
      acceptShm(fd);
      // @ts-expect-error PosixFd cannot be passed where LockFd is expected
      acceptLock(fd);
      // @ts-expect-error PosixFd cannot be passed where PidFd is expected
      acceptPidFd(fd);

      // @ts-expect-error UnixListenerFd is NOT assignable to UnixSocketFd
      acceptSocket(unixListener);
      // @ts-expect-error UnixSocketFd is NOT assignable to UnixListenerFd
      acceptListener(unixSock);
      // @ts-expect-error SharedMemFd is NOT assignable to LockFd
      acceptLock(shmFd);
      // @ts-expect-error LockFd is NOT assignable to PidFd
      acceptPidFd(lockFd);
      // @ts-expect-error PidFd is NOT assignable to SharedMemFd
      acceptShm(pFd);
      // @ts-expect-error UnixListenerFd is NOT assignable to TcpListenerFd
      acceptTcpListener(unixListener);
      // @ts-expect-error TcpListenerFd is NOT assignable to UnixListenerFd
      acceptListener(tcpListener);
      // @ts-expect-error TcpListenerFd is NOT assignable to UnixSocketFd
      acceptSocket(tcpListener);
      // @ts-expect-error UnixDgramFd is NOT assignable to UnixSocketFd
      acceptSocket(unixDgram);
      // @ts-expect-error UnixSocketFd is NOT assignable to UnixDgramFd
      acceptUnixDgram(unixSock);
      // @ts-expect-error EventFd is NOT assignable to PidFd
      acceptPidFd(eventFd);
      // @ts-expect-error PidFd is NOT assignable to EventFd
      acceptEventFd(pFd);
      // @ts-expect-error EventFd is NOT assignable to UnixDgramFd
      acceptUnixDgram(eventFd);
      // @ts-expect-error UnixDgramFd is NOT assignable to TcpListenerFd
      acceptTcpListener(unixDgram);

      // @ts-expect-error ChildPid is NOT assignable to PosixFd
      acceptFd(pid);
      // @ts-expect-error PosixSignal is NOT assignable to PosixFd
      acceptFd(sig);
      // @ts-expect-error PosixSignal is NOT assignable to ChildPid
      acceptPid(sig);
      // @ts-expect-error ChildPid is NOT assignable to PosixSignal
      acceptSig(pid);
    };

    expect(typeof verifyPosixBoundaries).toBe('function');

    const posixTypeProofs: [
      _StripErrno,
      _StripFd,
      _StripUnixSocket,
      _StripUnixListener,
      _StripUnixDgram,
      _StripTcpListener,
      _StripEventFd,
      _StripSharedMem,
      _StripLock,
      _StripPidFd,
      _StripChildPid,
      _StripSignal,
      _StripPortableSignal,
      _StripAbsPath,
      _StripMmapView,
      _InteropBrand,
      _InteropErrno,
      _InteropFd,
      _InteropUnixSocket,
      _InteropUnixListener,
      _InteropSharedMem,
      _InteropLock,
      _InteropPidFd,
      _InteropChildPid,
      _InteropSignal,
      _InteropPortableSignal,
      _InteropAbsPath,
      _InteropMmapView,
      _BrandAliasCheck,
    ] = [
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
    ];
    expect(posixTypeProofs).toHaveLength(29);
  });
});

describe('encoding, canonicality, injectivity, and normalized-path aspects', () => {
  it('isHexLowerString admits even-length lowercase hex and rejects odd/uppercase/non-hex', () => {
    expect(isHexLowerString('')).toBe(true);
    expect(isHexLowerString('0123456789abcdef')).toBe(true);
    expect(isHexLowerString('abc')).toBe(false);
    expect(isHexLowerString('01AB')).toBe(false);
    expect(isHexLowerString('01zz')).toBe(false);
  });

  it('isBase64String enforces RFC 4648 alphabet, padding, and canonical zero trailing bits', () => {
    expect(isBase64String('')).toBe(true);
    expect(isBase64String('Zm9v')).toBe(true);
    expect(isBase64String('Zm9vYg==')).toBe(true);
    expect(isBase64String('Zm9vYmE=')).toBe(true);
    expect(isBase64String('ab+c/d==')).toBe(false);
    expect(isBase64String('Zm9vYc==')).toBe(false);
    expect(isBase64String('Zm9vYmB=')).toBe(false);
    expect(isBase64String('Zm9=Ym==')).toBe(false);
    expect(isBase64String('Zm9')).toBe(false);
    expect(isBase64String('Zm9-')).toBe(false);
  });

  it('isBase64UrlString enforces unpadded URL-safe alphabet and canonical trailing pad bits', () => {
    expect(isBase64UrlString('')).toBe(true);
    expect(isBase64UrlString('Zm9v')).toBe(true);
    expect(isBase64UrlString('Zm9vYg')).toBe(true);
    expect(isBase64UrlString('Zm9vYmE')).toBe(true);
    expect(isBase64UrlString('_-AA')).toBe(true);
    expect(isBase64UrlString('Zm9vYh')).toBe(false);
    expect(isBase64UrlString('Zm9vYmF')).toBe(false);
    expect(isBase64UrlString('A')).toBe(false);
    expect(isBase64UrlString('Zm9vYg==')).toBe(false);
    expect(isBase64UrlString('Zm+v')).toBe(false);
  });

  it('isBase32LowerString enforces RFC 4648 lowercase alphabet, valid lengths, and canonical pad bits', () => {
    expect(isBase32LowerString('')).toBe(true);
    expect(isBase32LowerString('mzxw6ytb')).toBe(true);
    expect(isBase32LowerString('my')).toBe(true);
    expect(isBase32LowerString('mzxq')).toBe(true);
    expect(isBase32LowerString('mzxw6')).toBe(true);
    expect(isBase32LowerString('mzxw6yq')).toBe(true);
    expect(isBase32LowerString('mz')).toBe(false);
    expect(isBase32LowerString('m')).toBe(false);
    expect(isBase32LowerString('mzx')).toBe(false);
    expect(isBase32LowerString('mzxw6y')).toBe(false);
    expect(isBase32LowerString('MZXW6YTB')).toBe(false);
    expect(isBase32LowerString('0189aaaa')).toBe(false);
  });

  it('isNix32String enforces Nix base32 alphabet excluding e, o, t, u', () => {
    expect(isNix32String('')).toBe(true);
    expect(isNix32String('0123456789abcdfghijklmnpqrsvwxyz')).toBe(true);
    expect(isNix32String('e')).toBe(false);
    expect(isNix32String('o')).toBe(false);
    expect(isNix32String('t')).toBe(false);
    expect(isNix32String('u')).toBe(false);
    expect(isNix32String('ABCD')).toBe(false);
  });

  it('isNoNulBytes, isNoNulString, and isNormalizedRelPath reject NULs, traversal, and slash aliasing', () => {
    expect(isNoNulBytes(new Uint8Array([1, 2, 3]))).toBe(true);
    expect(isNoNulBytes(new Uint8Array([1, 0, 3]))).toBe(false);
    expect(isNoNulString('hello/world')).toBe(true);
    expect(isNoNulString('hello\0world')).toBe(false);

    expect(isNormalizedRelPath('packages/1-base/aspects/src/encoding.ts')).toBe(true);
    expect(isNormalizedRelPath('README.md')).toBe(true);
    expect(isNormalizedRelPath('a/.hidden/b..c')).toBe(true);
    expect(isNormalizedRelPath('')).toBe(false);
    expect(isNormalizedRelPath('/abs/path')).toBe(false);
    expect(isNormalizedRelPath('trailing/')).toBe(false);
    expect(isNormalizedRelPath('a//b')).toBe(false);
    expect(isNormalizedRelPath('a/./b')).toBe(false);
    expect(isNormalizedRelPath('a/../b')).toBe(false);
    expect(isNormalizedRelPath('..')).toBe(false);
    expect(isNormalizedRelPath('.')).toBe(false);
    expect(isNormalizedRelPath('a\b')).toBe(false);
    expect(isNormalizedRelPath('a\nb')).toBe(false);
    expect(isNormalizedRelPath('a\0b')).toBe(false);
  });

  it('static aspect subtyping proofs hold for representation and digest aspects', () => {
    const proofs: [
      HasAspect<Blake3Bytes, RawBytes>,
      HasAspect<Blake3Bytes, CanonicalEncoding>,
      HasAspect<Blake3Bytes, InjectiveEncoding>,
      HasAspect<Blake3Hex, HexEncoded>,
      HasAspect<Blake3Hex, EncodedText<'hex'>>,
      HasAspect<Blake3Hex, CanonicalEncoding>,
      HasAspect<Blake3Hex, NoNulBytes>,
      HasAspect<Base64String, Base64Encoded>,
      HasAspect<Base64UrlString, Base64UrlEncoded>,
      HasAspect<Base32LowerString, Base32Encoded>,
      HasAspect<Nix32String, Nix32Encoded>,
      HasAspect<HexLowerString, HexEncoded>,
      HasAspect<HexLowerString, EncodedText>,
      HasAspect<Blake3Hex, EncodedText>,
      HasAspect<Base64String, EncodedText>,
      HasAspect<Base64UrlString, EncodedText>,
      HasAspect<Base32LowerString, EncodedText>,
      HasAspect<Nix32String, EncodedText>,
      HasAspect<CanonicalBytes, RawBytes>,
      HasAspect<CanonicalBytes, CanonicalEncoding>,
      HasAspect<Aspect<string, NormalizedRelPath>, NormalizedRelPath>,
    ] = [
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
      true,
    ];
    expect(proofs).toHaveLength(21);
  });

  it('checked admission helpers narrow valid encodings and throw RangeError on invalid inputs', () => {
    expect<string>(asHexLowerString('deadbeef')).toBe('deadbeef');
    expect(() => asHexLowerString('DEADBEEF')).toThrow(RangeError);
    expect<string>(asBase64String('Zm9v')).toBe('Zm9v');
    expect(() => asBase64String('Zm9!')).toThrow(RangeError);
    expect<string>(asBase64UrlString('Zm9v')).toBe('Zm9v');
    expect(() => asBase64UrlString('Zm9v=')).toThrow(RangeError);
    expect<string>(asBase32LowerString('mzxw6')).toBe('mzxw6');
    expect(() => asBase32LowerString('MZXW6')).toThrow(RangeError);
    expect<string>(asNix32String('0123456789abcdfghijklmnpqrsvwxyz')).toBe('0123456789abcdfghijklmnpqrsvwxyz');
    expect(() => asNix32String('error')).toThrow(RangeError);
    expect<string>(asNormalizedRelPath('packages/1-base/aspects/src/encoding.ts')).toBe(
      'packages/1-base/aspects/src/encoding.ts',
    );
    expect(() => asNormalizedRelPath('../escape')).toThrow(RangeError);
  });
});

describe('isUtf8Bytes & isValidUtf16String', () => {
  it('accepts empty, ASCII, valid 2/3/4-byte sequences, and U+10FFFF boundary in isUtf8Bytes', () => {
    const validCases: Uint8Array[] = [
      new Uint8Array([]),
      new Uint8Array([0x00, 0x41, 0x7f]),
      // 2-byte boundaries: U+0080 (C2 80) and U+07FF (DF BF)
      new Uint8Array([0xc2, 0x80]),
      new Uint8Array([0xdf, 0xbf]),
      // 3-byte boundaries: U+0800 (E0 A0 80), U+D7FF (ED 9F BF), U+E000 (EE 80 80), U+FFFF (EF BF BF)
      new Uint8Array([0xe0, 0xa0, 0x80]),
      new Uint8Array([0xed, 0x9f, 0xbf]),
      new Uint8Array([0xee, 0x80, 0x80]),
      new Uint8Array([0xef, 0xbf, 0xbf]),
      // 4-byte boundaries: U+10000 (F0 90 80 80), U+1F600 (F0 9F 98 80), U+10FFFF (F4 8F BF BF)
      new Uint8Array([0xf0, 0x90, 0x80, 0x80]),
      new Uint8Array([0xf0, 0x9f, 0x98, 0x80]),
      new Uint8Array([0xf4, 0x8f, 0xbf, 0xbf]),
      // Mixed multi-byte sequence
      new TextEncoder().encode('hello, 世界! 😀'),
    ];

    for (const bytes of validCases) {
      expect(isUtf8Bytes(bytes)).toBe(true);
    }

    const raw = new Uint8Array([0xf4, 0x8f, 0xbf, 0xbf]);
    if (isUtf8Bytes(raw)) {
      const narrowed: WithAspect<Uint8Array, Utf8> = raw;
      const proof: HasAspect<typeof narrowed, Utf8> = true;
      expect(proof).toBe(true);
      expect(narrowed.byteLength).toBe(4);
    } else {
      throw new Error('Expected U+10FFFF UTF-8 sequence to be admitted');
    }
  });

  it('rejects overlong encodings, surrogates, > U+10FFFF, truncated tails, and invalid continuations in isUtf8Bytes', () => {
    const invalidCases: Uint8Array[] = [
      // Stray continuation bytes
      new Uint8Array([0x80]),
      new Uint8Array([0xbf]),
      // Overlong 2-byte sequences
      new Uint8Array([0xc0, 0x80]),
      new Uint8Array([0xc1, 0xbf]),
      // Overlong 3-byte sequences
      new Uint8Array([0xe0, 0x80, 0x80]),
      new Uint8Array([0xe0, 0x9f, 0xbf]),
      // Overlong 4-byte sequences
      new Uint8Array([0xf0, 0x80, 0x80, 0x80]),
      new Uint8Array([0xf0, 0x8f, 0xbf, 0xbf]),
      // UTF-16 surrogates U+D800 (ED A0 80) and U+DFFF (ED BF BF)
      new Uint8Array([0xed, 0xa0, 0x80]),
      new Uint8Array([0xed, 0xbf, 0xbf]),
      // Above U+10FFFF: U+110000 (F4 90 80 80) and invalid lead bytes F5..FF
      new Uint8Array([0xf4, 0x90, 0x80, 0x80]),
      new Uint8Array([0xf5, 0x80, 0x80, 0x80]),
      new Uint8Array([0xff]),
      // Truncated 2/3/4-byte tails
      new Uint8Array([0xc2]),
      new Uint8Array([0xe0, 0xa0]),
      new Uint8Array([0xe2, 0x82]),
      new Uint8Array([0xf0, 0x90, 0x80]),
      new Uint8Array([0x61, 0xf0, 0x9f]),
      // Invalid continuation bytes
      new Uint8Array([0xc2, 0x7f]),
      new Uint8Array([0xc2, 0xc0]),
      new Uint8Array([0xe2, 0x28, 0xa1]),
      new Uint8Array([0xe2, 0x82, 0x28]),
      new Uint8Array([0xf0, 0x90, 0x28, 0xbc]),
      new Uint8Array([0xf0, 0x90, 0x80, 0x28]),
      new Uint8Array([0xf1, 0x28, 0x80, 0x80]),
    ];

    for (const bytes of invalidCases) {
      expect(isUtf8Bytes(bytes)).toBe(false);
    }
  });

  it('validates well-formed UTF-16 strings and rejects unpaired or reversed surrogates in isValidUtf16String', () => {
    const validStrings = [
      '',
      'hello world 0123',
      '\u0000\u007f\u0080\ud7ff\ue000\uffff',
      '\ud800\udc00', // U+10000
      '\ud83d\ude00', // 😀
      '\udbff\udfff', // U+10FFFF
      'prefix-😀-middle-世界-suffix',
    ];
    for (const s of validStrings) {
      expect(isValidUtf16String(s)).toBe(true);
    }

    const invalidStrings = [
      '\ud800', // lone high at end
      '\udbff', // lone high at end
      'abc\ud800def', // lone high mid-string
      '\ud800\ud800\udc00', // high followed by high
      '\udc00', // lone low
      '\udfff', // lone low
      'abc\udc00def', // lone low mid-string
      '\udc00\ud800', // reversed surrogate pair
      'ok\udfff\ud800ok', // reversed surrogate pair mid-string
    ];
    for (const s of invalidStrings) {
      expect(isValidUtf16String(s)).toBe(false);
    }

    const raw: string = 'valid 😀';
    if (isValidUtf16String(raw)) {
      const narrowed: Aspect<string, Utf8> = raw;
      const proof: HasAspect<typeof narrowed, Utf8> = true;
      expect(proof).toBe(true);
      expect<string>(narrowed).toBe('valid 😀');
    } else {
      throw new Error('Expected valid UTF-16 string to be admitted');
    }
  });
});

describe('isNoAsciiUpperString, isNoC0ControlString, isNoPercentOrPlusString & isNonEmpty', () => {
  it('validates isNoAsciiUpperString across empty and boundary code points', () => {
    expect(isNoAsciiUpperString('')).toBe(true);
    expect(isNoAsciiUpperString('\x00\x1f\x20\x25\x2b@[_`az\x7e\x7f\x80É')).toBe(true);
    expect(isNoAsciiUpperString(String.fromCharCode(0x40))).toBe(true); // '@'
    expect(isNoAsciiUpperString(String.fromCharCode(0x5b))).toBe(true); // '['
    expect(isNoAsciiUpperString(String.fromCharCode(0x41))).toBe(false); // 'A'
    expect(isNoAsciiUpperString(String.fromCharCode(0x5a))).toBe(false); // 'Z'
    expect(isNoAsciiUpperString('helloWorld')).toBe(false);

    const raw: string = 'lower-123';
    if (isNoAsciiUpperString(raw)) {
      const narrowed: Aspect<string, NoAsciiUpper> = raw;
      const proof: HasAspect<typeof narrowed, NoAsciiUpper> = true;
      expect(proof).toBe(true);
    } else {
      throw new Error('Expected lowercase string to satisfy NoAsciiUpper');
    }
  });

  it('validates isNoC0ControlString across empty and boundary code points', () => {
    expect(isNoC0ControlString('')).toBe(true);
    expect(isNoC0ControlString('\x20\x25\x2bAZ\x7e\x80😀')).toBe(true);
    expect(isNoC0ControlString(String.fromCharCode(0x00))).toBe(false);
    expect(isNoC0ControlString(String.fromCharCode(0x1f))).toBe(false);
    expect(isNoC0ControlString(String.fromCharCode(0x20))).toBe(true);
    expect(isNoC0ControlString(String.fromCharCode(0x7e))).toBe(true);
    expect(isNoC0ControlString(String.fromCharCode(0x7f))).toBe(false);
    expect(isNoC0ControlString(String.fromCharCode(0x80))).toBe(true);

    const raw: string = 'printable ~';
    if (isNoC0ControlString(raw)) {
      const narrowed: Aspect<string, NoC0Control> = raw;
      const proof: HasAspect<typeof narrowed, NoC0Control> = true;
      expect(proof).toBe(true);
    } else {
      throw new Error('Expected printable string to satisfy NoC0Control');
    }
  });

  it('validates isNoPercentOrPlusString across empty and boundary code points', () => {
    expect(isNoPercentOrPlusString('')).toBe(true);
    expect(isNoPercentOrPlusString('\x00\x1f\x20$&*,AZ\x7e\x7f\x80')).toBe(true);
    expect(isNoPercentOrPlusString(String.fromCharCode(0x25))).toBe(false); // '%'
    expect(isNoPercentOrPlusString(String.fromCharCode(0x2b))).toBe(false); // '+'
    expect(isNoPercentOrPlusString('a%20b')).toBe(false);
    expect(isNoPercentOrPlusString('a+b')).toBe(false);

    const raw: string = 'safe-query-value';
    if (isNoPercentOrPlusString(raw)) {
      const narrowed: Aspect<string, NoPercentOrPlus> = raw;
      const proof: HasAspect<typeof narrowed, NoPercentOrPlus> = true;
      expect(proof).toBe(true);
    } else {
      throw new Error('Expected string without % or + to satisfy NoPercentOrPlus');
    }
  });

  it('validates isNonEmpty across strings, arrays, typed arrays, and array-likes', () => {
    expect(isNonEmpty('')).toBe(false);
    expect(isNonEmpty([])).toBe(false);
    expect(isNonEmpty(new Uint8Array(0))).toBe(false);
    expect(isNonEmpty({ length: 0 })).toBe(false);
    expect(isNonEmpty({ length: -1 })).toBe(false);
    expect(isNonEmpty({ length: Number.NaN })).toBe(false);

    expect(isNonEmpty('a')).toBe(true);
    expect(isNonEmpty([0])).toBe(true);
    expect(isNonEmpty(new Uint8Array([0]))).toBe(true);
    expect(isNonEmpty({ length: 1, 0: 'x' })).toBe(true);

    const bytes = new Uint8Array([1, 2, 3]);
    if (isNonEmpty(bytes)) {
      const narrowedBytes: WithAspect<Uint8Array, NonEmpty> = bytes;
      const proofBytes: HasAspect<typeof narrowedBytes, NonEmpty> = true;
      expect(proofBytes).toBe(true);
      expect(narrowedBytes.length).toBe(3);
    } else {
      throw new Error('Expected non-empty Uint8Array to satisfy NonEmpty');
    }

    const str: string = 'x';
    if (isNonEmpty(str)) {
      const narrowedStr: WithAspect<string, NonEmpty> = str;
      const proofStr: HasAspect<typeof narrowedStr, NonEmpty> = true;
      expect(proofStr).toBe(true);
      expect(narrowedStr.length).toBe(1);
    } else {
      throw new Error('Expected non-empty string to satisfy NonEmpty');
    }
  });

  it('validates isAsciiDigitsString and isAsciiDigitsBytes', () => {
    expect(isAsciiDigitsString('')).toBe(false);
    expect(isAsciiDigitsString('0')).toBe(true);
    expect(isAsciiDigitsString('0123456789')).toBe(true);
    expect(isAsciiDigitsString('123a')).toBe(false);
    expect(isAsciiDigitsString('-1')).toBe(false);
    expect(isAsciiDigitsString(' 1')).toBe(false);
    expect(isAsciiDigitsString('/')).toBe(false); // 0x2f
    expect(isAsciiDigitsString(':')).toBe(false); // 0x3a

    const s: string = '4200';
    if (isAsciiDigitsString(s)) {
      const narrowed: Aspect<string, AsciiDigits | NonEmpty | Ascii | Utf8 | NoPercent> = s;
      const proof: HasAspect<typeof narrowed, AsciiDigits> = true;
      expect(proof).toBe(true);
      expect<string>(narrowed).toBe('4200');
    } else {
      throw new Error('Expected ASCII digits string to satisfy AsciiDigits');
    }

    expect(isAsciiDigitsBytes(new Uint8Array(0))).toBe(false);
    expect(isAsciiDigitsBytes(new Uint8Array([0x30, 0x39]))).toBe(true);
    expect(isAsciiDigitsBytes(new Uint8Array([0x2f]))).toBe(false);
    expect(isAsciiDigitsBytes(new Uint8Array([0x3a]))).toBe(false);
    const b = new Uint8Array([0x31, 0x32, 0x33]);
    if (isAsciiDigitsBytes(b)) {
      const narrowed: WithAspect<Uint8Array, AsciiDigits | NonEmpty | NoPercent> = b;
      const proof: HasAspect<typeof narrowed, AsciiDigits> = true;
      expect(proof).toBe(true);
      expect(narrowed.length).toBe(3);
    } else {
      throw new Error('Expected ASCII digits bytes to satisfy AsciiDigits');
    }
  });

  it('validates isNoBackslashString and isNoBackslashBytes', () => {
    expect(isNoBackslashString('')).toBe(true);
    expect(isNoBackslashString('packages/1-base/aspects')).toBe(true);
    expect(isNoBackslashString('packages\\1-base')).toBe(false);
    expect(isNoBackslashBytes(new Uint8Array(0))).toBe(true);
    expect(isNoBackslashBytes(new Uint8Array([0x2f, 0x61]))).toBe(true);
    expect(isNoBackslashBytes(new Uint8Array([0x5c]))).toBe(false);

    const p: string = 'src/index.ts';
    if (isNoBackslashString(p)) {
      const narrowed: Aspect<string, NoBackslash> = p;
      const proof: HasAspect<typeof narrowed, NoBackslash> = true;
      expect(proof).toBe(true);
    } else {
      throw new Error('Expected forward-slash path to satisfy NoBackslash');
    }
  });

  it('validates isNoGlobMetaString and isNoGlobMetaBytes', () => {
    expect(isNoGlobMetaString('')).toBe(true);
    expect(isNoGlobMetaString('src/index.ts')).toBe(true);
    expect(isNoGlobMetaString('src/*.ts')).toBe(false);
    expect(isNoGlobMetaString('src/?.ts')).toBe(false);
    expect(isNoGlobMetaString('src/{a,b}.ts')).toBe(false);
    expect(isNoGlobMetaString('src/[a-z].ts')).toBe(false);
    expect(isNoGlobMetaString('src/a].ts')).toBe(false);

    expect(isNoGlobMetaBytes(new Uint8Array(0))).toBe(true);
    expect(isNoGlobMetaBytes(new Uint8Array([0x61, 0x2f, 0x62]))).toBe(true);
    expect(isNoGlobMetaBytes(new Uint8Array([0x2a]))).toBe(false);
    expect(isNoGlobMetaBytes(new Uint8Array([0x3f]))).toBe(false);
    expect(isNoGlobMetaBytes(new Uint8Array([0x7b]))).toBe(false);
    expect(isNoGlobMetaBytes(new Uint8Array([0x5b]))).toBe(false);
    expect(isNoGlobMetaBytes(new Uint8Array([0x5d]))).toBe(false);

    const lit: string = 'packages/1-base/aspects/src/bytes.ts';
    if (isNoGlobMetaString(lit)) {
      const narrowed: Aspect<string, NoGlobMeta> = lit;
      const proof: HasAspect<typeof narrowed, NoGlobMeta> = true;
      expect(proof).toBe(true);
    } else {
      throw new Error('Expected literal path to satisfy NoGlobMeta');
    }
  });

  it('validates isNoPercentString and isNoPercentBytes', () => {
    expect(isNoPercentString('')).toBe(true);
    expect(isNoPercentString('hello+world')).toBe(true);
    expect(isNoPercentString('hello%20world')).toBe(false);
    expect(isNoPercentBytes(new Uint8Array(0))).toBe(true);
    expect(isNoPercentBytes(new Uint8Array([0x2b]))).toBe(true); // '+' is allowed
    expect(isNoPercentBytes(new Uint8Array([0x25]))).toBe(false); // '%' is rejected

    const seg: string = 'user+tag';
    if (isNoPercentString(seg)) {
      const narrowed: Aspect<string, NoPercent> = seg;
      const proof: HasAspect<typeof narrowed, NoPercent> = true;
      expect(proof).toBe(true);
    } else {
      throw new Error('Expected segment without % to satisfy NoPercent');
    }
  });

  it('validates isNoQueryOrFragmentString and isNoQueryOrFragmentBytes', () => {
    expect(isNoQueryOrFragmentString('')).toBe(true);
    expect(isNoQueryOrFragmentString('/v1/items/42')).toBe(true);
    expect(isNoQueryOrFragmentString('/v1/items?a=1')).toBe(false);
    expect(isNoQueryOrFragmentString('/v1/items#top')).toBe(false);
    expect(isNoQueryOrFragmentBytes(new Uint8Array(0))).toBe(true);
    expect(isNoQueryOrFragmentBytes(new Uint8Array([0x2f, 0x76, 0x31]))).toBe(true);
    expect(isNoQueryOrFragmentBytes(new Uint8Array([0x3f]))).toBe(false);
    expect(isNoQueryOrFragmentBytes(new Uint8Array([0x23]))).toBe(false);

    const pathStr: string = '/v1/cache/abc';
    if (isNoQueryOrFragmentString(pathStr)) {
      const narrowed: Aspect<string, NoQueryOrFragment> = pathStr;
      const proof: HasAspect<typeof narrowed, NoQueryOrFragment> = true;
      expect(proof).toBe(true);
    } else {
      throw new Error('Expected clean pathname to satisfy NoQueryOrFragment');
    }
  });

  it('validates hasExactByteLength across typed arrays and DataView', () => {
    const u8 = new Uint8Array(32);
    const i32 = new Int32Array(8);
    expect(hasExactByteLength(u8, 32)).toBe(true);
    expect(hasExactByteLength(u8, 31)).toBe(false);
    expect(hasExactByteLength(u8, 33)).toBe(false);
    expect(hasExactByteLength(i32, 32)).toBe(true);
    expect(hasExactByteLength(i32, 8)).toBe(false);
    expect(hasExactByteLength(new Uint8Array(0), 0)).toBe(true);
    expect(hasExactByteLength(u8, -1)).toBe(false);
    expect(hasExactByteLength(u8, 32.5)).toBe(false);
    expect(hasExactByteLength(u8, Number.NaN)).toBe(false);

    if (hasExactByteLength(u8, 32)) {
      const narrowed: WithAspect<Uint8Array, ExactByteLength<32>> = u8;
      const proof: HasAspect<typeof narrowed, ExactByteLength<32>> = true;
      expect(proof).toBe(true);
      expect(narrowed.byteLength).toBe(32);
    } else {
      throw new Error('Expected 32-byte Uint8Array to satisfy ExactByteLength<32>');
    }
  });
});

describe('BitSummary, DenseInterval & JS global .d.ts aspect augmentations', () => {
  it('validates hasBitSummaryI32 and isDenseIntervalI32 runtime boundaries', () => {
    const bs = [164, 165, 166, 167];
    expect(hasBitSummaryI32(bs, 167, 164)).toBe(true);
    expect(hasBitSummaryI32(bs, 167, 160)).toBe(false);
    expect(hasBitSummaryI32([1.5, 2], 3, 0)).toBe(false);
    expect(hasBitSummaryI32([], 0, -1)).toBe(true);
    expect(hasBitSummaryI32([], 1.5, 0)).toBe(false);

    const dense = [-2, -1, 0, 1, 2];
    expect(isDenseIntervalI32(dense)).toBe(true);
    expect(isDenseIntervalI32([])).toBe(true);
    expect(isDenseIntervalI32([42])).toBe(true);
    expect(isDenseIntervalI32([1, 3, 4])).toBe(false);
    expect(isDenseIntervalI32([1, 2, 2])).toBe(false);
    expect(isDenseIntervalI32([1.5, 2.5])).toBe(false);
  });

  it('mints and preserves aspects on built-in JS globals at compile time', () => {
    type AssertTrue<T extends true> = T;

    const low = 'HELLO'.toLowerCase();
    const wf = 'abc'.toWellFormed();
    const enc = encodeURIComponent('a b');
    const prod = Math.imul(7, 9);
    const lz = Math.clz32(16);
    const keys = Object.keys({ a: 1, b: 2 });
    const uniq = Array.from(new Set([1, 2, 3]));
    const utf8 = new TextEncoder().encode('ok');
    const sortedI32 = new Int32Array([3, 1, 2]).sort();

    type _CheckLow = AssertTrue<HasAspect<typeof low, 'NoAsciiUpper'>>;
    type _CheckWf = AssertTrue<HasAspect<typeof wf, 'Utf8'>>;
    type _CheckEnc = AssertTrue<HasAspect<typeof enc, 'Ascii' | 'NoC0Control'>>;
    type _CheckProd = AssertTrue<HasAspect<typeof prod, 'Int32' | 'Finite'>>;
    type _CheckLz = AssertTrue<HasAspect<typeof lz, 'Int32' | 'Uint32' | 'NonNegative' | 'Finite'>>;
    type _CheckKeys = AssertTrue<HasAspect<typeof keys, 'UniqueKeys'>>;
    type _CheckUniq = AssertTrue<HasAspect<typeof uniq, 'UniqueKeys'>>;
    type _CheckUtf8 = AssertTrue<HasAspect<typeof utf8, 'Utf8'>>;
    type _CheckSortedI32 = AssertTrue<HasAspect<typeof sortedI32, 'Sorted(asc,self)' | 'Int32'>>;

    const d = [10, 11, 12, 13];
    if (isDenseIntervalI32(d)) {
      const sliced = d.slice(1, 3);
      const filtered = d.filter((x) => x > 11);
      type _CheckSliceKeepsDense = AssertTrue<
        HasAspect<typeof sliced, 'DenseInterval' | 'Sorted(asc,self)' | 'UniqueKeys'>
      >;
      type _CheckFilterKeepsSorted = AssertTrue<HasAspect<typeof filtered, 'Sorted(asc,self)' | 'UniqueKeys'>>;
      type _CheckFilterDropsDense = AssertTrue<
        HasAspect<typeof filtered, 'DenseInterval'> extends false ? true : false
      >;
      const _s: [_CheckSliceKeepsDense, _CheckFilterKeepsSorted, _CheckFilterDropsDense] = [true, true, true];
      expect(_s.length).toBe(3);
      expect<number[]>(sliced).toEqual([11, 12]);
      expect<number[]>(filtered).toEqual([12, 13]);
    }

    const _all: [
      _CheckLow,
      _CheckWf,
      _CheckEnc,
      _CheckProd,
      _CheckLz,
      _CheckKeys,
      _CheckUniq,
      _CheckUtf8,
      _CheckSortedI32,
    ] = [true, true, true, true, true, true, true, true, true];
    expect(_all.length).toBe(9);
    expect<string>(low).toBe('hello');
    expect<number>(prod).toBe(63);
    expect<number>(lz).toBe(27);
    expect<string[]>(keys).toEqual(['a', 'b']);
    expect<number[]>(uniq).toEqual([1, 2, 3]);
    expect(sortedI32[0]).toBe(1);
  });
});

describe('zero-regex charCodeAt validator parity across all ASCII/UTF-16 boundaries', () => {
  const SAMPLE_NON_ASCII = ['\u0080', '\u00ff', '\u0100', '\u00c9', '\u03a9', '\u20ac', '\u{1f600}'];

  it('matches exact character classes for isAsciiString, isAsciiDigitsString, isNoAsciiUpperString, isNoC0ControlString, isNoJsonEscapeString, and isNoGlobMetaString', () => {
    // Empty string semantics
    expect(isAsciiString('')).toBe(true);
    expect(isAsciiDigitsString('')).toBe(false);
    expect(isNoAsciiUpperString('')).toBe(true);
    expect(isNoC0ControlString('')).toBe(true);
    expect(isNoJsonEscapeString('')).toBe(true);
    expect(isNoGlobMetaString('')).toBe(true);

    // Exhaustive 0x00..0xff boundary scan for single-character strings
    for (let code = 0; code <= 0xff; code += 1) {
      const ch = String.fromCharCode(code);
      expect(isAsciiString(ch)).toBe(code <= 0x7f);
      expect(isAsciiDigitsString(ch)).toBe(code >= 0x30 && code <= 0x39);
      expect(isNoAsciiUpperString(ch)).toBe(!(code >= 0x41 && code <= 0x5a));
      expect(isNoC0ControlString(ch)).toBe(!(code <= 0x1f || code === 0x7f));
      expect(isNoJsonEscapeString(ch)).toBe(!(code <= 0x1f || code === 0x22 || code === 0x5c));
      expect(isNoGlobMetaString(ch)).toBe(
        !(code === 0x2a || code === 0x3f || code === 0x5b || code === 0x5d || code === 0x7b),
      );
    }

    // Multi-char positions for isAsciiString (covers 4-code-unit unrolled loop + tail lengths 1..9)
    for (let len = 1; len <= 9; len += 1) {
      const base = 'a'.repeat(len);
      expect(isAsciiString(base)).toBe(true);
      for (let pos = 0; pos < len; pos += 1) {
        const mutated = `${base.slice(0, pos)}\u0080${base.slice(pos + 1)}`;
        expect(isAsciiString(mutated)).toBe(false);
      }
    }

    // Non-ASCII and surrogate edge cases
    for (const s of SAMPLE_NON_ASCII) {
      expect(isAsciiString(s)).toBe(false);
      expect(isAsciiDigitsString(s)).toBe(false);
      expect(isNoAsciiUpperString(s)).toBe(true);
      expect(isNoC0ControlString(s)).toBe(true);
      expect(isNoJsonEscapeString(s)).toBe(true);
      expect(isNoGlobMetaString(s)).toBe(true);
    }

    // isNoJsonEscapeString UTF-16 surrogate & escape interleavings
    expect(isNoJsonEscapeString('\ud800')).toBe(false); // lone high
    expect(isNoJsonEscapeString('\udbff')).toBe(false); // lone high upper bound
    expect(isNoJsonEscapeString('\udc00')).toBe(false); // lone low
    expect(isNoJsonEscapeString('\udfff')).toBe(false); // lone low upper bound
    expect(isNoJsonEscapeString('\ud800a')).toBe(false); // high followed by non-low
    expect(isNoJsonEscapeString('\ud800"')).toBe(false); // high followed by quote
    expect(isNoJsonEscapeString('\ud83d\ude00')).toBe(true); // valid surrogate pair
    expect(isNoJsonEscapeString('ok\ud83d\ude00!')).toBe(true);
    expect(isNoJsonEscapeString('\ud83d\ude00"')).toBe(false); // valid pair followed by quote
    expect(isNoJsonEscapeString('\ud83d\ude00\\')).toBe(false); // valid pair followed by backslash
    expect(isNoJsonEscapeString('\ud83d\ude00\x1f')).toBe(false); // valid pair followed by C0
    expect(isNoJsonEscapeString('\x7f')).toBe(true); // DEL is not a JSON escape

    // Explicit neighbors for glob meta: '*', '?', '[', ']', '{' (note '}' is allowed)
    expect(isNoGlobMetaString(')+>@Z\\^z|}')).toBe(true);
    expect(isNoGlobMetaString('a*b')).toBe(false);
    expect(isNoGlobMetaString('a?b')).toBe(false);
    expect(isNoGlobMetaString('a[b')).toBe(false);
    expect(isNoGlobMetaString('a]b')).toBe(false);
    expect(isNoGlobMetaString('a{b')).toBe(false);
  });

  it('matches exact character classes and padding rules for hex, digest64, base64, base64url, base32, and nix32', () => {
    const isLowerHexCode = (c: number): boolean => (c >= 0x30 && c <= 0x39) || (c >= 0x61 && c <= 0x66);
    const isBase64Code = (c: number): boolean =>
      (c >= 0x41 && c <= 0x5a) || (c >= 0x61 && c <= 0x7a) || (c >= 0x30 && c <= 0x39) || c === 0x2b || c === 0x2f;
    const isBase64UrlCode = (c: number): boolean =>
      (c >= 0x41 && c <= 0x5a) || (c >= 0x61 && c <= 0x7a) || (c >= 0x30 && c <= 0x39) || c === 0x2d || c === 0x5f;
    const isBase32LowerCode = (c: number): boolean => (c >= 0x61 && c <= 0x7a) || (c >= 0x32 && c <= 0x37);
    const isNix32Code = (c: number): boolean =>
      (c >= 0x30 && c <= 0x39) || (c >= 0x61 && c <= 0x7a && c !== 0x65 && c !== 0x6f && c !== 0x74 && c !== 0x75);

    // Empty strings
    expect(isHexLowerString('')).toBe(true);
    expect(isHex64Lower('')).toBe(false);
    expect(isBlake3Hex('')).toBe(false);
    expect(isSha256Hex('')).toBe(false);
    expect(isBase64String('')).toBe(true);
    expect(isBase64UrlString('')).toBe(true);
    expect(isBase32LowerString('')).toBe(true);
    expect(isNix32String('')).toBe(true);

    // Exhaustive 0x00..0xff scan for every encoding alphabet
    const hexPrefix63 = '0'.repeat(63);
    for (let code = 0; code <= 0xff; code += 1) {
      const ch = String.fromCharCode(code);

      // Hex (2-char pair in both slots) + 64-char digests
      const expectHex = isLowerHexCode(code);
      expect(isHexLowerString(`${ch}0`)).toBe(expectHex);
      expect(isHexLowerString(`0${ch}`)).toBe(expectHex);
      expect(isHex64Lower(`${hexPrefix63}${ch}`)).toBe(expectHex);
      expect(isBlake3Hex(`${ch}${hexPrefix63}`)).toBe(expectHex);
      expect(isSha256Hex(`${'a'.repeat(31)}${ch}${'f'.repeat(32)}`)).toBe(expectHex);

      // Base64 (unpadded 4-char block, 1-pad block, 2-pad block; note `AAA=` is valid 1-pad)
      const expectB64 = isBase64Code(code);
      expect(isBase64String(`${ch}AAA`)).toBe(expectB64);
      expect(isBase64String(`AAA${ch}`)).toBe(expectB64 || code === 0x3d);
      expect(isBase64String(`${ch}AA=`)).toBe(expectB64);
      expect(isBase64String(`A${ch}A=`)).toBe(expectB64);
      expect(isBase64String(`${ch}A==`)).toBe(expectB64);

      // Base64url (4-char unpadded block + 2-char and 3-char blocks)
      const expectB64Url = isBase64UrlCode(code);
      expect(isBase64UrlString(`${ch}AAA`)).toBe(expectB64Url);
      expect(isBase64UrlString(`AAA${ch}`)).toBe(expectB64Url);
      expect(isBase64UrlString(`${ch}A`)).toBe(expectB64Url);
      expect(isBase64UrlString(`${ch}AA`)).toBe(expectB64Url);

      // Base32 lowercase (8-char block + 2-char block)
      const expectB32 = isBase32LowerCode(code);
      expect(isBase32LowerString(`${ch}aaaaaaa`)).toBe(expectB32);
      expect(isBase32LowerString(`aaaaaaa${ch}`)).toBe(expectB32);
      expect(isBase32LowerString(`${ch}a`)).toBe(expectB32);

      // Nix32
      expect(isNix32String(ch)).toBe(isNix32Code(code));
    }

    // Odd hex & wrong digest lengths
    expect(isHexLowerString('a')).toBe(false);
    expect(isHexLowerString('abc')).toBe(false);
    expect(isHex64Lower('a'.repeat(63))).toBe(false);
    expect(isHex64Lower('a'.repeat(65))).toBe(false);

    // Base64 padding & misplaced '=' edge cases
    expect(isBase64String('AAAA')).toBe(true);
    expect(isBase64String('AAA=')).toBe(true);
    expect(isBase64String('AAE=')).toBe(true);
    expect(isBase64String('AAB=')).toBe(false); // non-zero trailing pad bits (pad=1)
    expect(isBase64String('AAC=')).toBe(false);
    expect(isBase64String('AAD=')).toBe(false);
    expect(isBase64String('AA==')).toBe(true);
    expect(isBase64String('AQ==')).toBe(true);
    expect(isBase64String('Ag==')).toBe(true);
    expect(isBase64String('Aw==')).toBe(true);
    expect(isBase64String('AB==')).toBe(false); // non-zero trailing pad bits (pad=2)
    expect(isBase64String('AP==')).toBe(false);
    expect(isBase64String('A===')).toBe(false); // 3 pads forbidden
    expect(isBase64String('====')).toBe(false); // all pads forbidden
    expect(isBase64String('=AAA')).toBe(false); // leading pad forbidden
    expect(isBase64String('AA=A')).toBe(false); // interior pad forbidden
    expect(isBase64String('=AA=')).toBe(false); // leading + trailing pad forbidden
    expect(isBase64String('A=A=')).toBe(false); // interior + trailing pad forbidden
    expect(isBase64String('=A==')).toBe(false); // leading + double pad forbidden
    expect(isBase64String('AAAA=AA=')).toBe(false); // interior pad in multi-block forbidden
    expect(isBase64String('AAAA!A==')).toBe(false); // non-b64 char before valid pad tail
    expect(isBase64String('!AAAAA==')).toBe(false); // non-b64 char in first block before valid pad tail
    expect(isBase64String('AAAAAA==')).toBe(true);
    expect(isBase64String('AAAAAAA=')).toBe(true);
    expect(isBase64String('AA=')).toBe(false); // length % 4 !== 0

    // Base64url remainder & pad-bit edge cases
    expect(isBase64UrlString('A')).toBe(false); // rem === 1
    expect(isBase64UrlString('AA')).toBe(true); // rem === 2, lastVal=0
    expect(isBase64UrlString('AQ')).toBe(true); // rem === 2, lastVal=16
    expect(isBase64UrlString('AB')).toBe(false); // rem === 2, non-zero pad bits
    expect(isBase64UrlString('AAA')).toBe(true); // rem === 3, lastVal=0
    expect(isBase64UrlString('AAE')).toBe(true); // rem === 3, lastVal=4
    expect(isBase64UrlString('AAB')).toBe(false); // rem === 3, non-zero pad bits
    expect(isBase64UrlString('AA==')).toBe(false); // '=' rejected

    // Base32 lowercase remainder & pad-bit edge cases
    expect(isBase32LowerString('a')).toBe(false); // rem 1
    expect(isBase32LowerString('aaa')).toBe(false); // rem 3
    expect(isBase32LowerString('aaaaaa')).toBe(false); // rem 6
    expect(isBase32LowerString('ae')).toBe(true); // rem 2, 'e'=4 -> (4 & 0x03) === 0
    expect(isBase32LowerString('ab')).toBe(false); // rem 2, 'b'=1 -> non-zero
    expect(isBase32LowerString('aaaq')).toBe(true); // rem 4, 'q'=16 -> (16 & 0x0f) === 0
    expect(isBase32LowerString('aaab')).toBe(false); // rem 4, 'b'=1 -> non-zero
    expect(isBase32LowerString('aaaac')).toBe(true); // rem 5, 'c'=2 -> (2 & 0x01) === 0
    expect(isBase32LowerString('aaaab')).toBe(false); // rem 5, 'b'=1 -> non-zero
    expect(isBase32LowerString('aaaaaai')).toBe(true); // rem 7, 'i'=8 -> (8 & 0x07) === 0
    expect(isBase32LowerString('aaaaaab')).toBe(false); // rem 7, 'b'=1 -> non-zero

    // Nix32 excluded characters ('e', 'o', 't', 'u') and non-ASCII
    expect(isNix32String('0123456789abcdfghijklmnpqrsvwxyz')).toBe(true);
    expect(isNix32String('e')).toBe(false);
    expect(isNix32String('o')).toBe(false);
    expect(isNix32String('t')).toBe(false);
    expect(isNix32String('u')).toBe(false);
    expect(isNix32String('0123\u0080')).toBe(false);
  });
});

describe('zero-regex source discipline, pure ./types entrypoint, and subpath exports', () => {
  const srcDir = dirname(fileURLToPath(import.meta.url));
  const pkgRoot = resolve(srcDir, '..');

  const REGEX_PRECEDING_KEYWORDS = new Set([
    'return',
    'throw',
    'case',
    'in',
    'of',
    'typeof',
    'void',
    'delete',
    'await',
    'yield',
    'else',
    'do',
    'new',
  ]);
  const REGEX_PRECEDING_PUNCT = new Set([
    '(',
    '[',
    '{',
    ',',
    ';',
    ':',
    '=',
    '!',
    '?',
    '&',
    '|',
    '^',
    '~',
    '+',
    '-',
    '*',
    '%',
    '<',
    '>',
    '=>',
  ]);

  function findRegexViolationsInSource(file: string, source: string): string[] {
    const violations: string[] = [];
    const len = source.length;
    let i = 0;
    let line = 1;
    let canStartRegex = true;

    const isIdentStart = (c: number): boolean =>
      (c >= 0x41 && c <= 0x5a) || (c >= 0x61 && c <= 0x7a) || c === 0x5f || c === 0x24;
    const isIdentPart = (c: number): boolean => isIdentStart(c) || (c >= 0x30 && c <= 0x39);

    while (i < len) {
      const ch = source[i];
      const next = i + 1 < len ? source[i + 1] : '';

      // Whitespace
      if (ch === '\n') {
        line += 1;
        i += 1;
        continue;
      }
      if (ch === ' ' || ch === '\t' || ch === '\r') {
        i += 1;
        continue;
      }

      // Line comment
      if (ch === '/' && next === '/') {
        i += 2;
        while (i < len && source[i] !== '\n') i += 1;
        continue;
      }

      // Block comment
      if (ch === '/' && next === '*') {
        i += 2;
        while (i + 1 < len && !(source[i] === '*' && source[i + 1] === '/')) {
          if (source[i] === '\n') line += 1;
          i += 1;
        }
        i += 2;
        continue;
      }

      // Quoted string literal
      if (ch === "'" || ch === '"') {
        const quote = ch;
        i += 1;
        while (i < len && source[i] !== quote) {
          if (source[i] === '\\') {
            i += 2;
            continue;
          }
          if (source[i] === '\n') line += 1;
          i += 1;
        }
        i += 1;
        canStartRegex = false;
        continue;
      }

      // Template literal (scan contents outside ${...} expressions)
      if (ch === '`') {
        i += 1;
        while (i < len && source[i] !== '`') {
          if (source[i] === '\\') {
            i += 2;
            continue;
          }
          if (source[i] === '$' && source[i + 1] === '{') {
            i += 2;
            let depth = 1;
            const exprStart = i;
            while (i < len && depth > 0) {
              if (source[i] === '{') depth += 1;
              else if (source[i] === '}') depth -= 1;
              if (source[i] === '\n') line += 1;
              if (depth > 0) i += 1;
            }
            const inner = findRegexViolationsInSource(file, source.slice(exprStart, i));
            violations.push(...inner);
            i += 1;
            continue;
          }
          if (source[i] === '\n') line += 1;
          i += 1;
        }
        i += 1;
        canStartRegex = false;
        continue;
      }

      // Regex literal vs division operator
      if (ch === '/') {
        if (canStartRegex) {
          const start = i;
          const startLine = line;
          i += 1;
          let inClass = false;
          while (i < len && source[i] !== '\n') {
            if (source[i] === '\\') {
              i += 2;
              continue;
            }
            if (source[i] === '[') inClass = true;
            else if (source[i] === ']') inClass = false;
            else if (source[i] === '/' && !inClass) {
              i += 1;
              while (i < len && isIdentStart(source.charCodeAt(i))) i += 1;
              break;
            }
            i += 1;
          }
          violations.push(`${file}:${startLine} regex literal ${source.slice(start, i)}`);
          canStartRegex = false;
          continue;
        }
        i += 1;
        canStartRegex = true;
        continue;
      }

      // Identifier / keyword
      const code = source.charCodeAt(i);
      if (isIdentStart(code)) {
        const start = i;
        i += 1;
        while (i < len && isIdentPart(source.charCodeAt(i))) i += 1;
        const word = source.slice(start, i);
        if (word === 'RegExp') {
          violations.push(`${file}:${line} RegExp reference`);
        }
        canStartRegex = REGEX_PRECEDING_KEYWORDS.has(word);
        continue;
      }

      // Number literal
      if (code >= 0x30 && code <= 0x39) {
        i += 1;
        while (i < len && (isIdentPart(source.charCodeAt(i)) || source[i] === '.')) i += 1;
        canStartRegex = false;
        continue;
      }

      // Arrow punctuation `=>`
      if (ch === '=' && next === '>') {
        i += 2;
        canStartRegex = true;
        continue;
      }

      // Single-char punctuation
      i += 1;
      canStartRegex = REGEX_PRECEDING_PUNCT.has(ch);
    }

    return violations;
  }

  function stripJsComments(source: string): string {
    let out = '';
    const len = source.length;
    let i = 0;
    while (i < len) {
      if (source[i] === '/' && source[i + 1] === '/') {
        i += 2;
        while (i < len && source[i] !== '\n') i += 1;
        continue;
      }
      if (source[i] === '/' && source[i + 1] === '*') {
        i += 2;
        while (i + 1 < len && !(source[i] === '*' && source[i + 1] === '/')) i += 1;
        i += 2;
        continue;
      }
      out += source[i];
      i += 1;
    }
    return out.trim();
  }

  it('contains zero RegExp references or regex literals in non-test src/ files', () => {
    // Self-check the scanner on positive and negative samples
    expect(findRegexViolationsInSource('sample.ts', 'const r = /[a-z]+/i;').length).toBe(1);
    expect(findRegexViolationsInSource('sample.ts', 'const r = new RegExp("a");').length).toBe(1);
    expect(findRegexViolationsInSource('sample.ts', 'const x = a / b; // /comment/').length).toBe(0);
    expect(findRegexViolationsInSource('sample.ts', 'const s = "/string/ RegExp";').length).toBe(0);

    const entries = readdirSync(srcDir)
      .filter((name) => name.endsWith('.ts') && !name.endsWith('.test.ts') && !name.endsWith('.spec.ts'))
      .sort();
    expect(entries.length).toBeGreaterThan(0);

    const violations: string[] = [];
    for (const file of entries) {
      const fullPath = join(srcDir, file);
      const source = readFileSync(fullPath, 'utf8');
      violations.push(...findRegexViolationsInSource(file, source));
    }

    expect(violations).toEqual([]);
  });

  it('emits dist/types.js with zero runtime imports, exports, or statements and resolves all types via ./types', async () => {
    const distTypesPath = join(pkgRoot, 'dist', 'types.js');
    expect(existsSync(distTypesPath)).toBe(true);

    const jsSource = readFileSync(distTypesPath, 'utf8');
    const scan = new Bun.Transpiler({ loader: 'js' }).scan(jsSource);
    expect(scan.imports).toEqual([]);
    expect(scan.exports).toEqual([]);
    const stripped = stripJsComments(jsSource);
    expect(stripped === '' || stripped === 'export {};' || stripped === 'export{}').toBe(true);

    const typesModule = await import('./types.js');
    expect<string[]>(Object.keys(typesModule)).toEqual([]);

    // Compile-time check that key aspect brands/types resolve cleanly from ./types
    type _CheckTypesEntrypoint = [
      TypesHasAspect<TypesAspect<string, TypesAscii>, TypesAscii>,
      TypesHasAspect<TypesBlake3Hex, 'Blake3'>,
      TypesHasAspect<TypesHexLowerString, 'HexLower'>,
      TypesHasAspect<TypesNetworkPort, 'NonZero'>,
      TypesHasAspect<TypesByteCount, 'ByteCount'>,
      TypesPosixFd extends number ? true : false,
      TypesHasAspect<TypesJwtToken, 'CompactJws'>,
      TypesAspectResult<string> extends { readonly ok: boolean } ? true : false,
      TypesAligned<8> extends 'Aligned(8)' ? true : false,
      'FilterOp' extends TypesPureFilterOp ? true : false,
    ];
    const _proof: _CheckTypesEntrypoint = [true, true, true, true, true, true, true, true, true, true];
    expect(_proof.length).toBe(10);
  });

  it('declares granular package.json subpath exports matching src/ and dist/', () => {
    const pkgJsonRaw: unknown = JSON.parse(readFileSync(join(pkgRoot, 'package.json'), 'utf8'));
    expect(typeof pkgJsonRaw).toBe('object');
    expect(pkgJsonRaw !== null).toBe(true);
    if (typeof pkgJsonRaw !== 'object' || pkgJsonRaw === null || !('exports' in pkgJsonRaw)) {
      throw new Error('Expected package.json exports map');
    }
    const exportsMap = pkgJsonRaw.exports;
    if (typeof exportsMap !== 'object' || exportsMap === null) {
      throw new Error('Expected package.json exports to be an object');
    }

    const expectedSubpaths = [
      '.',
      './source',
      './globals',
      './types',
      './brands',
      './bytes',
      './digests',
      './numeric',
      './encoding',
      './posix',
      './network',
      './auth',
      './contracts',
      './memory',
      './operators',
    ];

    for (const subpath of expectedSubpaths) {
      expect(subpath in exportsMap).toBe(true);
      const entry = Reflect.get(exportsMap, subpath);
      expect(typeof entry).toBe('object');
      expect(entry !== null).toBe(true);
      if (typeof entry !== 'object' || entry === null) {
        throw new Error(`Expected object export entry for ${subpath}`);
      }
      for (const condition of ['scriptc', 'types', 'import', 'default']) {
        const target = Reflect.get(entry, condition);
        expect(typeof target).toBe('string');
        if (typeof target !== 'string') {
          throw new Error(`Expected string target for ${subpath}.${condition}`);
        }
        expect(existsSync(resolve(pkgRoot, target))).toBe(true);
      }

      if (subpath !== '.' && subpath !== './source') {
        const stem = subpath.slice(2);
        expect(Reflect.get(entry, 'scriptc')).toBe(`./src/${stem}.ts`);
        expect(Reflect.get(entry, 'types')).toBe(`./dist/${stem}.d.ts`);
        expect(Reflect.get(entry, 'import')).toBe(`./dist/${stem}.js`);
        expect(Reflect.get(entry, 'default')).toBe(`./dist/${stem}.js`);
      }
    }
  });
});
