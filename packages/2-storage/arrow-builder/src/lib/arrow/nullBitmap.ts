import type { CheckFree, NoThrow, Steady } from '@smoothbricks/aspects';

/**
 * Null bitmap utilities for Arrow-compatible columnar storage.
 *
 * Arrow format: bit N is in byte floor(N/8), LSB ordering.
 * - 1 = valid (not null)
 * - 0 = null
 */

/** @checkfree */
function popcount32Swar(v0: number): NoThrow<CheckFree<Steady<number>>> {
  let v = v0 >>> 0;
  v = (v - ((v >>> 1) & 0x55555555)) >>> 0;
  v = ((v & 0x33333333) + ((v >>> 2) & 0x33333333)) >>> 0;
  return (Math.imul((v + (v >>> 4)) & 0x0f0f0f0f, 0x01010101) >>> 24) >>> 0;
}

/**
 * Count null values in a bitmap for the first `length` elements using 32-bit SWAR word popcount.
 */
/** @checkfree */
export function countNulls(nullBitmap: Uint8Array, length: number): NoThrow<CheckFree<Steady<number>>> {
  if (length <= 0) return 0;
  const fullBytes = length >>> 3;
  const remBits = length & 7;
  const maxFull = fullBytes <= nullBitmap.length ? fullBytes : nullBitmap.length;
  let valid = 0;
  let b = 0;
  const wordLimit = maxFull - 3;
  while (b < wordLimit) {
    const w =
      ((nullBitmap[b] ?? 0) |
        ((nullBitmap[b + 1] ?? 0) << 8) |
        ((nullBitmap[b + 2] ?? 0) << 16) |
        ((nullBitmap[b + 3] ?? 0) << 24)) >>>
      0;
    valid += popcount32Swar(w);
    b += 4;
  }
  let tailWord = 0;
  let shift = 0;
  while (b < maxFull) {
    tailWord |= (nullBitmap[b] ?? 0) << shift;
    shift += 8;
    b += 1;
  }
  if (remBits > 0 && fullBytes < nullBitmap.length) {
    const mask = (1 << remBits) - 1;
    tailWord |= ((nullBitmap[fullBytes] ?? 0) & mask) << shift;
  }
  if (tailWord !== 0) {
    valid += popcount32Swar(tailWord >>> 0);
  }
  return length - valid;
}

/**
 * Check if a specific index is valid (not null) in a bitmap.
 */
/** @checkfree */
export function isValid(nullBitmap: Uint8Array, index: number): NoThrow<CheckFree<Steady<boolean>>> {
  const byteIdx = index >>> 3;
  const bitIdx = index & 7;
  return ((nullBitmap[byteIdx] ?? 0) & (1 << bitIdx)) !== 0;
}

/**
 * Set a bit to 1 (mark as valid/not null).
 */
/** @checkfree */
export function setBit(bitmap: Uint8Array, index: number): NoThrow<CheckFree<Steady<void>>> {
  bitmap[index >>> 3] = (bitmap[index >>> 3] ?? 0) | (1 << (index & 7));
}

/**
 * Clear a bit to 0 (mark as null).
 */
/** @checkfree */
export function clearBit(bitmap: Uint8Array, index: number): NoThrow<CheckFree<Steady<void>>> {
  bitmap[index >>> 3] = (bitmap[index >>> 3] ?? 0) & ~(1 << (index & 7));
}

/**
 * Clear a range of bits (set them to 0 = null) in O(1) partial-byte mask + native `Uint8Array.fill(0)`
 * for both byte-aligned and unaligned bit offsets.
 */
/** @checkfree */
export function clearBitRange(bitmap: Uint8Array, startBit: number, count: number): CheckFree<Steady<void>> {
  if (count <= 0) return;

  const endBit = startBit + count;
  const startByte = startBit >>> 3;
  const lastByte = (endBit - 1) >>> 3;
  const startOffset = startBit & 7;
  const endOffset = endBit & 7;

  if (startByte === lastByte) {
    const mask = (((1 << count) - 1) << startOffset) & 0xff;
    bitmap[startByte] = (bitmap[startByte] ?? 0) & ~mask;
    return;
  }

  let firstFullByte = startByte;
  if (startOffset !== 0) {
    const headMask = (0xff << startOffset) & 0xff;
    bitmap[startByte] = (bitmap[startByte] ?? 0) & ~headMask;
    firstFullByte = startByte + 1;
  }

  const fullEndByte = endOffset === 0 ? lastByte + 1 : lastByte;
  if (firstFullByte < fullEndByte) {
    bitmap.fill(0, firstFullByte, fullEndByte);
  }

  if (endOffset !== 0) {
    const tailMask = (1 << endOffset) - 1;
    bitmap[lastByte] = (bitmap[lastByte] ?? 0) & ~tailMask;
  }
}

/**
 * Set a range of bits (set them to 1 = valid) in O(1) partial-byte mask + native `Uint8Array.fill(0xff)`
 * for both byte-aligned and unaligned bit offsets.
 */
/** @checkfree */
export function setBitRange(bitmap: Uint8Array, startBit: number, count: number): CheckFree<Steady<void>> {
  if (count <= 0) return;

  const endBit = startBit + count;
  const startByte = startBit >>> 3;
  const lastByte = (endBit - 1) >>> 3;
  const startOffset = startBit & 7;
  const endOffset = endBit & 7;

  if (startByte === lastByte) {
    const mask = (((1 << count) - 1) << startOffset) & 0xff;
    bitmap[startByte] = (bitmap[startByte] ?? 0) | mask;
    return;
  }

  let firstFullByte = startByte;
  if (startOffset !== 0) {
    const headMask = (0xff << startOffset) & 0xff;
    bitmap[startByte] = (bitmap[startByte] ?? 0) | headMask;
    firstFullByte = startByte + 1;
  }

  const fullEndByte = endOffset === 0 ? lastByte + 1 : lastByte;
  if (firstFullByte < fullEndByte) {
    bitmap.fill(0xff, firstFullByte, fullEndByte);
  }

  if (endOffset !== 0) {
    const tailMask = (1 << endOffset) - 1;
    bitmap[lastByte] = (bitmap[lastByte] ?? 0) | tailMask;
  }
}

/**
 * Copy bits from source to destination bitmap using native `Uint8Array.set` when co-aligned
 * and 32-bit SWAR word shift-stitching when bit-misaligned. Safe on overlapping views of the same buffer.
 */
/** @checkfree */
export function copyBits(
  dest: Uint8Array,
  destOffset: number,
  src: Uint8Array,
  srcOffset: number,
  count: number,
): void {
  if (count <= 0) return;

  let readBuf = src;
  let readBit = srcOffset;
  if (dest.buffer === src.buffer) {
    const srcStartByte = srcOffset >>> 3;
    const srcEndByte = (srcOffset + count + 7) >>> 3;
    const dstStartByte = destOffset >>> 3;
    const dstEndByte = (destOffset + count + 7) >>> 3;
    const absSrcLo = src.byteOffset + srcStartByte;
    const absSrcHi = src.byteOffset + srcEndByte;
    const absDstLo = dest.byteOffset + dstStartByte;
    const absDstHi = dest.byteOffset + dstEndByte;
    if (absSrcLo < absDstHi && absDstLo < absSrcHi) {
      readBuf = src.slice(srcStartByte, srcEndByte);
      readBit = srcOffset & 7;
    }
  }

  let dstPos = destOffset;
  let remaining = count;

  // 1. Align destination cursor to next byte boundary (at most 7 bits)
  const dstBitOff = dstPos & 7;
  if (dstBitOff !== 0) {
    const headBits = 8 - dstBitOff < remaining ? 8 - dstBitOff : remaining;
    const sb = readBit >>> 3;
    const sShift = readBit & 7;
    const pair = (readBuf[sb] ?? 0) | ((readBuf[sb + 1] ?? 0) << 8);
    const extracted = (pair >>> sShift) & ((1 << headBits) - 1);
    const writeMask = ((1 << headBits) - 1) << dstBitOff;
    const db = dstPos >>> 3;
    dest[db] = ((dest[db] ?? 0) & ~writeMask) | (extracted << dstBitOff);
    dstPos += headBits;
    readBit += headBits;
    remaining -= headBits;
    if (remaining === 0) return;
  }

  // Now (dstPos & 7) === 0!
  let dstByte = dstPos >>> 3;
  let srcByte = readBit >>> 3;
  const bitShift = readBit & 7;
  const fullBytes = remaining >>> 3;
  const tailBits = remaining & 7;

  if (bitShift === 0) {
    if (fullBytes > 0) {
      dest.set(readBuf.subarray(srcByte, srcByte + fullBytes), dstByte);
      dstByte += fullBytes;
      srcByte += fullBytes;
    }
  } else {
    const invShift = 32 - bitShift;
    let remBytes = fullBytes;
    while (remBytes >= 4) {
      const lo =
        ((readBuf[srcByte] ?? 0) |
          ((readBuf[srcByte + 1] ?? 0) << 8) |
          ((readBuf[srcByte + 2] ?? 0) << 16) |
          ((readBuf[srcByte + 3] ?? 0) << 24)) >>>
        0;
      const hi = readBuf[srcByte + 4] ?? 0;
      const w = ((lo >>> bitShift) | (hi << invShift)) >>> 0;
      dest[dstByte] = w & 0xff;
      dest[dstByte + 1] = (w >>> 8) & 0xff;
      dest[dstByte + 2] = (w >>> 16) & 0xff;
      dest[dstByte + 3] = (w >>> 24) & 0xff;
      dstByte += 4;
      srcByte += 4;
      remBytes -= 4;
    }
    const byteInv = 8 - bitShift;
    while (remBytes > 0) {
      const lo = readBuf[srcByte] ?? 0;
      const hi = readBuf[srcByte + 1] ?? 0;
      dest[dstByte] = ((lo >>> bitShift) | (hi << byteInv)) & 0xff;
      dstByte += 1;
      srcByte += 1;
      remBytes -= 1;
    }
  }

  if (tailBits > 0) {
    const pair = (readBuf[srcByte] ?? 0) | ((bitShift + tailBits > 8 ? (readBuf[srcByte + 1] ?? 0) : 0) << 8);
    const mask = (1 << tailBits) - 1;
    const extracted = (pair >>> bitShift) & mask;
    dest[dstByte] = ((dest[dstByte] ?? 0) & ~mask) | extracted;
  }
}

/**
 * Create a new null bitmap with all bits set to valid (1).
 */
/** @checkfree */
export function createValidBitmap(length: number): CheckFree<Uint8Array> {
  const bytes = Math.ceil(length / 8);
  const bitmap = new Uint8Array(bytes);
  bitmap.fill(0xff);
  return bitmap;
}

/**
 * Create a new null bitmap with all bits set to null (0).
 */
/** @checkfree */
export function createNullBitmap(length: number): CheckFree<Uint8Array> {
  return new Uint8Array(Math.ceil(length / 8));
}
