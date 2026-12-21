/**
 * Scope value pre-fill utilities for columnar buffers.
 *
 * These are used by SpanLogger to bake scope values into columns
 * at allocation time, avoiding the need for scope filling during
 * Arrow conversion.
 */

import { clearBitRange, setBitRange } from '../arrow/nullBitmap.js';

type NumericFillValues = Float64Array | Uint8Array | Uint16Array | Uint32Array | Int8Array;
type FillValues = NumericFillValues | string[];

function isStringValues(values: FillValues): values is string[] {
  return Array.isArray(values);
}

function fillNullSlotsString(
  values: string[],
  nullBitmap: Uint8Array,
  value: string,
  startIndex: number,
  endIndex: number,
): void {
  const startByte = (startIndex + 7) >>> 3;
  const endByte = endIndex >>> 3;

  if (startByte > endByte) {
    for (let i = startIndex; i < endIndex; i++) {
      const byteIdx = i >>> 3;
      const mask = 1 << (i & 7);
      if (((nullBitmap[byteIdx] ?? 0) & mask) === 0) {
        values[i] = value;
        nullBitmap[byteIdx] = (nullBitmap[byteIdx] ?? 0) | mask;
      }
    }
    return;
  }

  const headEnd = startByte << 3;
  for (let i = startIndex; i < headEnd; i++) {
    const byteIdx = i >>> 3;
    const mask = 1 << (i & 7);
    if (((nullBitmap[byteIdx] ?? 0) & mask) === 0) {
      values[i] = value;
      nullBitmap[byteIdx] = (nullBitmap[byteIdx] ?? 0) | mask;
    }
  }

  let b = startByte;
  while (b < endByte) {
    const byte = nullBitmap[b] ?? 0;
    if (byte === 0xff) {
      b++;
      continue;
    }
    if (byte === 0x00) {
      let runEnd = b + 1;
      while (runEnd < endByte && (nullBitmap[runEnd] ?? 0) === 0x00) runEnd++;
      const elemEnd = runEnd << 3;
      for (let i = b << 3; i < elemEnd; i++) values[i] = value;
      nullBitmap.fill(0xff, b, runEnd);
      b = runEnd;
      continue;
    }
    let missing = ~byte & 0xff;
    const base = b << 3;
    while (missing !== 0) {
      const bit = 31 - Math.clz32(missing & -missing);
      values[base + bit] = value;
      missing &= missing - 1;
    }
    nullBitmap[b] = 0xff;
    b++;
  }

  for (let i = endByte << 3; i < endIndex; i++) {
    const byteIdx = i >>> 3;
    const mask = 1 << (i & 7);
    if (((nullBitmap[byteIdx] ?? 0) & mask) === 0) {
      values[i] = value;
      nullBitmap[byteIdx] = (nullBitmap[byteIdx] ?? 0) | mask;
    }
  }
}

function fillNullSlotsNumeric(
  values: NumericFillValues,
  nullBitmap: Uint8Array,
  value: number,
  startIndex: number,
  endIndex: number,
): void {
  const startByte = (startIndex + 7) >>> 3;
  const endByte = endIndex >>> 3;

  if (startByte > endByte) {
    for (let i = startIndex; i < endIndex; i++) {
      const byteIdx = i >>> 3;
      const mask = 1 << (i & 7);
      if (((nullBitmap[byteIdx] ?? 0) & mask) === 0) {
        values[i] = value;
        nullBitmap[byteIdx] = (nullBitmap[byteIdx] ?? 0) | mask;
      }
    }
    return;
  }

  const headEnd = startByte << 3;
  for (let i = startIndex; i < headEnd; i++) {
    const byteIdx = i >>> 3;
    const mask = 1 << (i & 7);
    if (((nullBitmap[byteIdx] ?? 0) & mask) === 0) {
      values[i] = value;
      nullBitmap[byteIdx] = (nullBitmap[byteIdx] ?? 0) | mask;
    }
  }

  let b = startByte;
  while (b < endByte) {
    const byte = nullBitmap[b] ?? 0;
    if (byte === 0xff) {
      b++;
      continue;
    }
    if (byte === 0x00) {
      let runEnd = b + 1;
      while (runEnd < endByte && (nullBitmap[runEnd] ?? 0) === 0x00) runEnd++;
      values.fill(value, b << 3, runEnd << 3);
      nullBitmap.fill(0xff, b, runEnd);
      b = runEnd;
      continue;
    }
    let missing = ~byte & 0xff;
    const base = b << 3;
    while (missing !== 0) {
      const bit = 31 - Math.clz32(missing & -missing);
      values[base + bit] = value;
      missing &= missing - 1;
    }
    nullBitmap[b] = 0xff;
    b++;
  }

  for (let i = endByte << 3; i < endIndex; i++) {
    const byteIdx = i >>> 3;
    const mask = 1 << (i & 7);
    if (((nullBitmap[byteIdx] ?? 0) & mask) === 0) {
      values[i] = value;
      nullBitmap[byteIdx] = (nullBitmap[byteIdx] ?? 0) | mask;
    }
  }
}

export function fillNullSlots(
  values: string[],
  nullBitmap: Uint8Array,
  value: string,
  startIndex: number,
  endIndex: number,
): void;
export function fillNullSlots(
  values: NumericFillValues,
  nullBitmap: Uint8Array,
  value: number,
  startIndex: number,
  endIndex: number,
): void;
export function fillNullSlots(
  values: FillValues,
  nullBitmap: Uint8Array,
  value: number | string,
  startIndex: number,
  endIndex: number,
): void {
  if (startIndex >= endIndex) return;
  if (isStringValues(values)) {
    if (typeof value !== 'string') {
      throw new TypeError('String columns must be filled with string values');
    }
    fillNullSlotsString(values, nullBitmap, value, startIndex, endIndex);
  } else {
    if (typeof value !== 'number') {
      throw new TypeError('Numeric columns must be filled with number values');
    }
    fillNullSlotsNumeric(values, nullBitmap, value, startIndex, endIndex);
  }
}

export function fillRangeWithValue(
  values: string[],
  nullBitmap: Uint8Array,
  value: string,
  startIndex: number,
  endIndex: number,
): void;
export function fillRangeWithValue(
  values: NumericFillValues,
  nullBitmap: Uint8Array,
  value: number,
  startIndex: number,
  endIndex: number,
): void;
export function fillRangeWithValue(
  values: FillValues,
  nullBitmap: Uint8Array,
  value: number | string,
  startIndex: number,
  endIndex: number,
): void {
  if (isStringValues(values)) {
    if (typeof value !== 'string') {
      throw new TypeError('String columns must be filled with string values');
    }
    for (let i = startIndex; i < endIndex; i++) {
      values[i] = value;
    }
  } else {
    if (typeof value !== 'number') {
      throw new TypeError('Numeric columns must be filled with number values');
    }
    if (startIndex < endIndex) {
      values.fill(value, startIndex, endIndex);
    }
  }

  if (startIndex < endIndex) {
    setBitRange(nullBitmap, startIndex, endIndex - startIndex);
  }
}

export function fillBooleanRange(
  boolBitmap: Uint8Array,
  nullBitmap: Uint8Array,
  value: boolean,
  startIndex: number,
  endIndex: number,
): void {
  const len = endIndex - startIndex;
  if (len <= 0) return;
  if (value) {
    setBitRange(boolBitmap, startIndex, len);
  } else {
    clearBitRange(boolBitmap, startIndex, len);
  }
  setBitRange(nullBitmap, startIndex, len);
}
