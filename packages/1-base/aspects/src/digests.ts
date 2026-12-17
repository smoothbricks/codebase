/**
 * Cryptographic and uniform-distribution digest aspects and sound boundary admission predicates.
 *
 * Carrying `UniformDistribution` lets downstream data structures and compilers skip secondary
 * hash mixing (e.g., direct leading-bit hash-table bucketing, unskewed radix/ART fanout,
 * Bloom/Cuckoo/XOR filters, consistent hashing / rendezvous sharding, and HyperLogLog).
 * Carrying `CollisionResistant` permits content-identity equality without full payload re-reads.
 */

import type { Aspect } from './brands.js';
import type { Ascii, HexLower, NoAsciiUpper, NoC0Control, NoJsonEscape, NoPercentOrPlus, Utf8 } from './bytes.js';
import type { CanonicalEncoding, HexEncoded, InjectiveEncoding, NoNulBytes, RawBytes } from './encoding.js';
import type { ExactByteLength, NonEmpty } from './memory.js';

// ── Statistical & Cryptographic Digest Aspect Tags ───────────────────────────

/**
 * Bits are uniformly distributed (e.g., output of a cryptographic hash or CSPRNG).
 * Algorithms requiring uniform entropy (direct bit-slice bucketing, radix/ART tries,
 * Bloom/Cuckoo/XOR filters, consistent hashing, HyperLogLog) may consume the value
 * directly without an extra mixing/avalanche pass.
 */
export type UniformDistribution = 'UniformDistribution';

/**
 * Cryptographically collision-resistant digest (>= 256-bit preimage/collision boundary).
 * Two objects producing the same digest may be treated as content-identical.
 */
export type CollisionResistant = 'CollisionResistant';

/** Composite aspect carried by verified cryptographic hash digests. */
export type CryptographicDigest = UniformDistribution | CollisionResistant;

/** Algorithm tag for BLAKE3-256 digests. */
export type Blake3 = 'Blake3';

/** Algorithm tag for SHA-256 digests. */
export type Sha256 = 'Sha256';

// ── Canonical Digest Value Types ─────────────────────────────────────────────

/** Fixed 32-byte raw digest carrying `ExactByteLength<32>`, `UniformDistribution`, and `CollisionResistant`. */
export type Digest32Bytes<Alg extends string = CryptographicDigest> = Aspect<
  Uint8Array,
  | RawBytes
  | CanonicalEncoding
  | InjectiveEncoding
  | ExactByteLength<32>
  | NonEmpty
  | UniformDistribution
  | CollisionResistant
  | Alg
>;

/** 32-byte raw BLAKE3-256 digest (`Uint8Array` of exact byte length 32). */
export type Blake3Bytes = Digest32Bytes<Blake3>;

/** 32-byte raw SHA-256 digest (`Uint8Array` of exact byte length 32). */
export type Sha256Bytes = Digest32Bytes<Sha256>;

/**
 * 64-character lowercase hexadecimal encoding of a 256-bit cryptographic digest.
 * Implies `HexLower`, `Ascii`, `Utf8`, `NoAsciiUpper`, `NoC0Control`, `NoPercentOrPlus`,
 * `NoJsonEscape`, `ExactByteLength<64>`, `NonEmpty`, `UniformDistribution`, and `CollisionResistant`.
 */
export type HexDigest64<Alg extends string = CryptographicDigest> = Aspect<
  string,
  | HexEncoded
  | HexLower
  | CanonicalEncoding
  | InjectiveEncoding
  | Ascii
  | Utf8
  | NoAsciiUpper
  | NoC0Control
  | NoNulBytes
  | NoPercentOrPlus
  | NoJsonEscape
  | ExactByteLength<64>
  | NonEmpty
  | UniformDistribution
  | CollisionResistant
  | Alg
>;

/** 64-character lowercase hexadecimal BLAKE3-256 digest. */
export type Blake3Hex = HexDigest64<Blake3>;

/** 64-character lowercase hexadecimal SHA-256 digest. */
export type Sha256Hex = HexDigest64<Sha256>;

// ── Sound Boundary Admission Predicates ──────────────────────────────────────

function isLowerHexStringOfLength(value: string, expectedLength: number): boolean {
  if (value.length !== expectedLength) {
    return false;
  }
  for (let i = 0; i < expectedLength; i += 1) {
    const c = value.charCodeAt(i);
    const isDigit = c >= 0x30 && c <= 0x39;
    const isLowerHex = c >= 0x61 && c <= 0x66;
    if (!isDigit && !isLowerHex) {
      return false;
    }
  }
  return true;
}

/**
 * Verifies that `value` is a 64-character lowercase hexadecimal string.
 *
 * @establish HexLower, Ascii, Utf8, NoAsciiUpper, NoC0Control, NoPercentOrPlus, NoJsonEscape, ExactByteLength(64), NonEmpty
 */
export function isHex64Lower(
  value: string,
): value is Aspect<
  string,
  HexLower | Ascii | Utf8 | NoAsciiUpper | NoC0Control | NoPercentOrPlus | NoJsonEscape | ExactByteLength<64> | NonEmpty
> {
  return isLowerHexStringOfLength(value, 64);
}

/**
 * Boundary admission predicate for a 64-character lowercase hex BLAKE3-256 digest.
 * Validates the wire syntax and attaches `Blake3`, `UniformDistribution`, and `CollisionResistant`.
 *
 * @establish Blake3, UniformDistribution, CollisionResistant, HexLower, Ascii, Utf8, NoAsciiUpper, NoC0Control, NoPercentOrPlus, NoJsonEscape, ExactByteLength(64), NonEmpty
 */
export function isBlake3Hex(value: string): value is Blake3Hex {
  return isLowerHexStringOfLength(value, 64);
}

/**
 * Boundary admission predicate for a 64-character lowercase hex SHA-256 digest.
 * Validates the wire syntax and attaches `Sha256`, `UniformDistribution`, and `CollisionResistant`.
 *
 * @establish Sha256, UniformDistribution, CollisionResistant, HexLower, Ascii, Utf8, NoAsciiUpper, NoC0Control, NoPercentOrPlus, NoJsonEscape, ExactByteLength(64), NonEmpty
 */
export function isSha256Hex(value: string): value is Sha256Hex {
  return isLowerHexStringOfLength(value, 64);
}

/**
 * Boundary admission predicate for a raw 32-byte BLAKE3-256 digest buffer.
 *
 * @establish Blake3, UniformDistribution, CollisionResistant, ExactByteLength(32), NonEmpty
 */
export function isBlake3Bytes(bytes: Uint8Array): bytes is Blake3Bytes {
  return bytes.byteLength === 32;
}

/**
 * Boundary admission predicate for a raw 32-byte SHA-256 digest buffer.
 *
 * @establish Sha256, UniformDistribution, CollisionResistant, ExactByteLength(32), NonEmpty
 */
export function isSha256Bytes(bytes: Uint8Array): bytes is Sha256Bytes {
  return bytes.byteLength === 32;
}
