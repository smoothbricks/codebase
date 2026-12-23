import type { CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
// Pure-TypeScript BLAKE3 (256-bit unkeyed digest) with zero per-block heap allocations.

const IV0 = 0x6a09e667 | 0;
const IV1 = 0xbb67ae85 | 0;
const IV2 = 0x3c6ef372 | 0;
const IV3 = 0xa54ff53a | 0;
const IV4 = 0x510e527f | 0;
const IV5 = 0x9b05688c | 0;
const IV6 = 0x1f83d9ab | 0;
const IV7 = 0x5be0cd19 | 0;

const IV = new Uint32Array([
  0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
]);

const CHUNK_START = 1;
const CHUNK_END = 2;
const PARENT = 4;
const ROOT = 8;

const BLOCK_LEN = 64;
const CHUNK_LEN = 1024;
const TWO_POW_32 = 0x1_0000_0000;

const TEXT_ENCODER = new TextEncoder();
const HEX_DIGITS = '0123456789abcdef';
const HEX_LUT: readonly string[] = Array.from(
  { length: 256 },
  (_, b) => (HEX_DIGITS[b >>> 4] ?? '0') + (HEX_DIGITS[b & 15] ?? '0'),
);

const WORDS_BUF = new Uint32Array(16);
const PARENT_BUF = new Uint32Array(16);
const CV_BUF = new Uint32Array(8);
const ROOT_OUT = new Uint32Array(8);
const CV_STACK = new Uint32Array(64 * 8);
const TAIL_BLOCK = new Uint8Array(BLOCK_LEN);

/** @checkfree */
function compress8(
  cv: Uint32Array,
  cvOff: Int32,
  m: Uint32Array,
  counterLo: Int32,
  counterHi: Int32,
  blockLen: Int32,
  flags: Int32,
  out: Uint32Array,
  outOff: Int32,
): NoThrow<CheckFree<Steady<void>>> {
  const cv0 = (cv[cvOff] ?? 0) | 0;
  const cv1 = (cv[cvOff + 1] ?? 0) | 0;
  const cv2 = (cv[cvOff + 2] ?? 0) | 0;
  const cv3 = (cv[cvOff + 3] ?? 0) | 0;
  const cv4 = (cv[cvOff + 4] ?? 0) | 0;
  const cv5 = (cv[cvOff + 5] ?? 0) | 0;
  const cv6 = (cv[cvOff + 6] ?? 0) | 0;
  const cv7 = (cv[cvOff + 7] ?? 0) | 0;

  let s0 = cv0;
  let s1 = cv1;
  let s2 = cv2;
  let s3 = cv3;
  let s4 = cv4;
  let s5 = cv5;
  let s6 = cv6;
  let s7 = cv7;
  let s8 = IV0;
  let s9 = IV1;
  let s10 = IV2;
  let s11 = IV3;
  let s12 = counterLo | 0;
  let s13 = counterHi | 0;
  let s14 = blockLen | 0;
  let s15 = flags | 0;

  let m0 = (m[0] ?? 0) | 0;
  let m1 = (m[1] ?? 0) | 0;
  let m2 = (m[2] ?? 0) | 0;
  let m3 = (m[3] ?? 0) | 0;
  let m4 = (m[4] ?? 0) | 0;
  let m5 = (m[5] ?? 0) | 0;
  let m6 = (m[6] ?? 0) | 0;
  let m7 = (m[7] ?? 0) | 0;
  let m8 = (m[8] ?? 0) | 0;
  let m9 = (m[9] ?? 0) | 0;
  let m10 = (m[10] ?? 0) | 0;
  let m11 = (m[11] ?? 0) | 0;
  let m12 = (m[12] ?? 0) | 0;
  let m13 = (m[13] ?? 0) | 0;
  let m14 = (m[14] ?? 0) | 0;
  let m15 = (m[15] ?? 0) | 0;

  for (let r: Int32 = 0; r < 7; r = (r + 1) | 0) {
    // Column step: (0,4,8,12), (1,5,9,13), (2,6,10,14), (3,7,11,15)
    s0 = (s0 + s4 + m0) | 0;
    s12 ^= s0;
    s12 = (s12 >>> 16) | (s12 << 16);
    s8 = (s8 + s12) | 0;
    s4 ^= s8;
    s4 = (s4 >>> 12) | (s4 << 20);
    s0 = (s0 + s4 + m1) | 0;
    s12 ^= s0;
    s12 = (s12 >>> 8) | (s12 << 24);
    s8 = (s8 + s12) | 0;
    s4 ^= s8;
    s4 = (s4 >>> 7) | (s4 << 25);

    s1 = (s1 + s5 + m2) | 0;
    s13 ^= s1;
    s13 = (s13 >>> 16) | (s13 << 16);
    s9 = (s9 + s13) | 0;
    s5 ^= s9;
    s5 = (s5 >>> 12) | (s5 << 20);
    s1 = (s1 + s5 + m3) | 0;
    s13 ^= s1;
    s13 = (s13 >>> 8) | (s13 << 24);
    s9 = (s9 + s13) | 0;
    s5 ^= s9;
    s5 = (s5 >>> 7) | (s5 << 25);

    s2 = (s2 + s6 + m4) | 0;
    s14 ^= s2;
    s14 = (s14 >>> 16) | (s14 << 16);
    s10 = (s10 + s14) | 0;
    s6 ^= s10;
    s6 = (s6 >>> 12) | (s6 << 20);
    s2 = (s2 + s6 + m5) | 0;
    s14 ^= s2;
    s14 = (s14 >>> 8) | (s14 << 24);
    s10 = (s10 + s14) | 0;
    s6 ^= s10;
    s6 = (s6 >>> 7) | (s6 << 25);

    s3 = (s3 + s7 + m6) | 0;
    s15 ^= s3;
    s15 = (s15 >>> 16) | (s15 << 16);
    s11 = (s11 + s15) | 0;
    s7 ^= s11;
    s7 = (s7 >>> 12) | (s7 << 20);
    s3 = (s3 + s7 + m7) | 0;
    s15 ^= s3;
    s15 = (s15 >>> 8) | (s15 << 24);
    s11 = (s11 + s15) | 0;
    s7 ^= s11;
    s7 = (s7 >>> 7) | (s7 << 25);

    // Diagonal step: (0,5,10,15), (1,6,11,12), (2,7,8,13), (3,4,9,14)
    s0 = (s0 + s5 + m8) | 0;
    s15 ^= s0;
    s15 = (s15 >>> 16) | (s15 << 16);
    s10 = (s10 + s15) | 0;
    s5 ^= s10;
    s5 = (s5 >>> 12) | (s5 << 20);
    s0 = (s0 + s5 + m9) | 0;
    s15 ^= s0;
    s15 = (s15 >>> 8) | (s15 << 24);
    s10 = (s10 + s15) | 0;
    s5 ^= s10;
    s5 = (s5 >>> 7) | (s5 << 25);

    s1 = (s1 + s6 + m10) | 0;
    s12 ^= s1;
    s12 = (s12 >>> 16) | (s12 << 16);
    s11 = (s11 + s12) | 0;
    s6 ^= s11;
    s6 = (s6 >>> 12) | (s6 << 20);
    s1 = (s1 + s6 + m11) | 0;
    s12 ^= s1;
    s12 = (s12 >>> 8) | (s12 << 24);
    s11 = (s11 + s12) | 0;
    s6 ^= s11;
    s6 = (s6 >>> 7) | (s6 << 25);

    s2 = (s2 + s7 + m12) | 0;
    s13 ^= s2;
    s13 = (s13 >>> 16) | (s13 << 16);
    s8 = (s8 + s13) | 0;
    s7 ^= s8;
    s7 = (s7 >>> 12) | (s7 << 20);
    s2 = (s2 + s7 + m13) | 0;
    s13 ^= s2;
    s13 = (s13 >>> 8) | (s13 << 24);
    s8 = (s8 + s13) | 0;
    s7 ^= s8;
    s7 = (s7 >>> 7) | (s7 << 25);

    s3 = (s3 + s4 + m14) | 0;
    s14 ^= s3;
    s14 = (s14 >>> 16) | (s14 << 16);
    s9 = (s9 + s14) | 0;
    s4 ^= s9;
    s4 = (s4 >>> 12) | (s4 << 20);
    s3 = (s3 + s4 + m15) | 0;
    s14 ^= s3;
    s14 = (s14 >>> 8) | (s14 << 24);
    s9 = (s9 + s14) | 0;
    s4 ^= s9;
    s4 = (s4 >>> 7) | (s4 << 25);

    if (r < 6) {
      const n0 = m2;
      const n1 = m6;
      const n2 = m3;
      const n3 = m10;
      const n4 = m7;
      const n5 = m0;
      const n6 = m4;
      const n7 = m13;
      const n8 = m1;
      const n9 = m11;
      const n10 = m12;
      const n11 = m5;
      const n12 = m9;
      const n13 = m14;
      const n14 = m15;
      const n15 = m8;
      m0 = n0;
      m1 = n1;
      m2 = n2;
      m3 = n3;
      m4 = n4;
      m5 = n5;
      m6 = n6;
      m7 = n7;
      m8 = n8;
      m9 = n9;
      m10 = n10;
      m11 = n11;
      m12 = n12;
      m13 = n13;
      m14 = n14;
      m15 = n15;
    }
  }

  out[outOff] = (s0 ^ s8) >>> 0;
  out[outOff + 1] = (s1 ^ s9) >>> 0;
  out[outOff + 2] = (s2 ^ s10) >>> 0;
  out[outOff + 3] = (s3 ^ s11) >>> 0;
  out[outOff + 4] = (s4 ^ s12) >>> 0;
  out[outOff + 5] = (s5 ^ s13) >>> 0;
  out[outOff + 6] = (s6 ^ s14) >>> 0;
  out[outOff + 7] = (s7 ^ s15) >>> 0;
}

/** @checkfree */
function loadWordsFromBytes(bytes: Uint8Array, offset: Int32, len: Int32): NoThrow<CheckFree<Steady<void>>> {
  if (len === BLOCK_LEN) {
    for (let i: Int32 = 0; i < 16; i = (i + 1) | 0) {
      const p = offset + (i << 2);
      WORDS_BUF[i] =
        ((bytes[p] ?? 0) | ((bytes[p + 1] ?? 0) << 8) | ((bytes[p + 2] ?? 0) << 16) | ((bytes[p + 3] ?? 0) << 24)) >>>
        0;
    }
    return;
  }
  TAIL_BLOCK.fill(0);
  for (let i: Int32 = 0; i < len; i = (i + 1) | 0) {
    TAIL_BLOCK[i] = bytes[offset + i] ?? 0;
  }
  for (let i: Int32 = 0; i < 16; i = (i + 1) | 0) {
    const p = i << 2;
    WORDS_BUF[i] =
      ((TAIL_BLOCK[p] ?? 0) |
        ((TAIL_BLOCK[p + 1] ?? 0) << 8) |
        ((TAIL_BLOCK[p + 2] ?? 0) << 16) |
        ((TAIL_BLOCK[p + 3] ?? 0) << 24)) >>>
      0;
  }
}

/** @checkfree */
function packParentWords(leftStackOff: Int32, right: Uint32Array): NoThrow<CheckFree<Steady<void>>> {
  for (let i: Int32 = 0; i < 8; i = (i + 1) | 0) {
    PARENT_BUF[i] = CV_STACK[leftStackOff + i] ?? 0;
    PARENT_BUF[i + 8] = right[i] ?? 0;
  }
}

/**
 * Compute the 256-bit unkeyed BLAKE3 digest as 64 lowercase hex characters.
 *
 * @checkfree
 * @establish Blake3, CollisionResistant, UniformDistribution, HexLower, Ascii, Utf8, NonEmpty
 */
export function blake3Hex(input: string | Uint8Array): CheckFree<string> {
  const data = typeof input === 'string' ? TEXT_ENCODER.encode(input) : input;
  const totalChunks = Math.max(1, Math.ceil(data.length / CHUNK_LEN));
  let stackDepth = 0;

  for (let chunkIdx = 0; chunkIdx < totalChunks; chunkIdx++) {
    const chunkStart = chunkIdx * CHUNK_LEN;
    const chunkEnd = Math.min(data.length, chunkStart + CHUNK_LEN);
    const chunkLen = chunkEnd - chunkStart;
    const blocks = Math.max(1, Math.ceil(chunkLen / BLOCK_LEN));
    const counterLo: Int32 = chunkIdx | 0;
    const counterHi: Int32 = chunkIdx >= TWO_POW_32 ? Math.floor(chunkIdx / TWO_POW_32) | 0 : 0;

    CV_BUF[0] = IV0 >>> 0;
    CV_BUF[1] = IV1 >>> 0;
    CV_BUF[2] = IV2 >>> 0;
    CV_BUF[3] = IV3 >>> 0;
    CV_BUF[4] = IV4 >>> 0;
    CV_BUF[5] = IV5 >>> 0;
    CV_BUF[6] = IV6 >>> 0;
    CV_BUF[7] = IV7 >>> 0;

    for (let b: Int32 = 0; b < blocks; b = (b + 1) | 0) {
      const bStart: Int32 = (chunkStart + (b << 6)) | 0;
      const bLen: Int32 = Math.min(BLOCK_LEN, chunkEnd - bStart) | 0;
      loadWordsFromBytes(data, bStart, bLen);
      const flags: Int32 = (b === 0 ? CHUNK_START : 0) | (b === blocks - 1 ? CHUNK_END : 0);

      if (b < blocks - 1) {
        compress8(CV_BUF, 0, WORDS_BUF, counterLo, counterHi, bLen, flags, CV_BUF, 0);
      } else if (totalChunks === 1) {
        compress8(CV_BUF, 0, WORDS_BUF, counterLo, counterHi, bLen, flags | ROOT, ROOT_OUT, 0);
      } else {
        compress8(CV_BUF, 0, WORDS_BUF, counterLo, counterHi, bLen, flags, CV_BUF, 0);
        if (chunkIdx < totalChunks - 1) {
          let merged = chunkIdx + 1;
          while ((merged & 1) === 0 && stackDepth > 0) {
            stackDepth--;
            packParentWords(stackDepth << 3, CV_BUF);
            compress8(IV, 0, PARENT_BUF, 0, 0, BLOCK_LEN, PARENT, CV_BUF, 0);
            merged >>>= 1;
          }
          const dst = stackDepth << 3;
          for (let i = 0; i < 8; i++) CV_STACK[dst + i] = CV_BUF[i] ?? 0;
          stackDepth++;
        } else {
          while (stackDepth > 1) {
            stackDepth--;
            packParentWords(stackDepth << 3, CV_BUF);
            compress8(IV, 0, PARENT_BUF, 0, 0, BLOCK_LEN, PARENT, CV_BUF, 0);
          }
          if (stackDepth === 0) throw new Error('blake3 stack underflow');
          stackDepth--;
          packParentWords(0, CV_BUF);
          compress8(IV, 0, PARENT_BUF, 0, 0, BLOCK_LEN, PARENT | ROOT, ROOT_OUT, 0);
        }
      }
    }
  }

  let hex = '';
  for (let i: Int32 = 0; i < 8; i = (i + 1) | 0) {
    const w = ROOT_OUT[i] ?? 0;
    hex +=
      (HEX_LUT[w & 0xff] ?? '00') +
      (HEX_LUT[(w >>> 8) & 0xff] ?? '00') +
      (HEX_LUT[(w >>> 16) & 0xff] ?? '00') +
      (HEX_LUT[(w >>> 24) & 0xff] ?? '00');
  }
  return hex;
}
