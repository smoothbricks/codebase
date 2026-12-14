// Pure static-tier STS FIPS 180-4 SHA-256 for `@smoothbricks/cowshed-sandbox`.
// Matches `cowshed-core`'s `Sha256Digest::compute` byte-for-byte for runtime links
// (`/tmp/cs-<12 hex>`) and content-addressed `<sha256>.sb` profile files.
// Zero Node I/O, zero throws, zero Map/Set.

import type { Int32 } from '@scriptc/types';

const K = new Int32Array([
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5, 0xd807aa98,
  0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
  0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8,
  0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
  0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819,
  0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
  0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
  0xc67178f2,
]);

function rotr(x: Int32, n: Int32): Int32 {
  return (x >>> n) | (x << (32 - n)) | 0;
}

/**
 * Compute the 32-byte SHA-256 digest of `input`.
 */
export function sha256(input: Uint8Array): Uint8Array {
  const len: Int32 = input.length | 0;
  // Padded length is a multiple of 64 bytes with room for 0x80 and 8-byte big-endian bit length.
  const paddedLen: Int32 = ((((len + 9 + 63) | 0) >> 6) << 6) | 0;
  const padded = new Uint8Array(paddedLen);
  for (let i: Int32 = 0; i < len; i = (i + 1) | 0) {
    padded[i] = input[i];
  }
  padded[len] = 0x80;
  const bitLenHi: Int32 = (len >>> 29) | 0;
  const bitLenLo: Int32 = (len << 3) | 0;
  padded[(paddedLen - 8) | 0] = (bitLenHi >>> 24) & 0xff;
  padded[(paddedLen - 7) | 0] = (bitLenHi >>> 16) & 0xff;
  padded[(paddedLen - 6) | 0] = (bitLenHi >>> 8) & 0xff;
  padded[(paddedLen - 5) | 0] = bitLenHi & 0xff;
  padded[(paddedLen - 4) | 0] = (bitLenLo >>> 24) & 0xff;
  padded[(paddedLen - 3) | 0] = (bitLenLo >>> 16) & 0xff;
  padded[(paddedLen - 2) | 0] = (bitLenLo >>> 8) & 0xff;
  padded[(paddedLen - 1) | 0] = bitLenLo & 0xff;

  let h0: Int32 = 0x6a09e667 | 0;
  let h1: Int32 = 0xbb67ae85 | 0;
  let h2: Int32 = 0x3c6ef372 | 0;
  let h3: Int32 = 0xa54ff53a | 0;
  let h4: Int32 = 0x510e527f | 0;
  let h5: Int32 = 0x9b05688c | 0;
  let h6: Int32 = 0x1f83d9ab | 0;
  let h7: Int32 = 0x5be0cd19 | 0;

  const w = new Int32Array(64);
  for (let off: Int32 = 0; off < paddedLen; off = (off + 64) | 0) {
    for (let i: Int32 = 0; i < 16; i = (i + 1) | 0) {
      const j: Int32 = (off + (i << 2)) | 0;
      w[i] = (padded[j] << 24) | (padded[(j + 1) | 0] << 16) | (padded[(j + 2) | 0] << 8) | padded[(j + 3) | 0] | 0;
    }
    for (let i: Int32 = 16; i < 64; i = (i + 1) | 0) {
      const w15: Int32 = w[(i - 15) | 0] | 0;
      const w2: Int32 = w[(i - 2) | 0] | 0;
      const s0: Int32 = (rotr(w15, 7) ^ rotr(w15, 18) ^ (w15 >>> 3)) | 0;
      const s1: Int32 = (rotr(w2, 17) ^ rotr(w2, 19) ^ (w2 >>> 10)) | 0;
      w[i] = (w[(i - 16) | 0] + s0 + w[(i - 7) | 0] + s1) | 0;
    }

    let a: Int32 = h0;
    let b: Int32 = h1;
    let c: Int32 = h2;
    let d: Int32 = h3;
    let e: Int32 = h4;
    let f: Int32 = h5;
    let g: Int32 = h6;
    let h: Int32 = h7;

    for (let i: Int32 = 0; i < 64; i = (i + 1) | 0) {
      const S1: Int32 = (rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25)) | 0;
      const ch: Int32 = ((e & f) ^ (~e & g)) | 0;
      const temp1: Int32 = (h + S1 + ch + K[i] + w[i]) | 0;
      const S0: Int32 = (rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22)) | 0;
      const maj: Int32 = ((a & b) ^ (a & c) ^ (b & c)) | 0;
      const temp2: Int32 = (S0 + maj) | 0;

      h = g;
      g = f;
      f = e;
      e = (d + temp1) | 0;
      d = c;
      c = b;
      b = a;
      a = (temp1 + temp2) | 0;
    }

    h0 = (h0 + a) | 0;
    h1 = (h1 + b) | 0;
    h2 = (h2 + c) | 0;
    h3 = (h3 + d) | 0;
    h4 = (h4 + e) | 0;
    h5 = (h5 + f) | 0;
    h6 = (h6 + g) | 0;
    h7 = (h7 + h) | 0;
  }

  const out = new Uint8Array(32);
  const words = new Int32Array([h0, h1, h2, h3, h4, h5, h6, h7]);
  for (let i: Int32 = 0; i < 8; i = (i + 1) | 0) {
    const word: Int32 = words[i] | 0;
    const base: Int32 = (i << 2) | 0;
    out[base] = (word >>> 24) & 0xff;
    out[(base + 1) | 0] = (word >>> 16) & 0xff;
    out[(base + 2) | 0] = (word >>> 8) & 0xff;
    out[(base + 3) | 0] = word & 0xff;
  }
  return out;
}
