/**
 * Dictionary building for Arrow conversion
 */

import { type IntType, uint8, uint16, uint32 } from '@uwdata/flechette';
import type { AnySpanBuffer } from '../types.js';
import { concatenateNullBitmaps } from './utils.js';

/**
 * Dictionary build result with consistent shape for V8/JSC optimization.
 * Using a class ensures all instances share the same hidden class.
 */
export class DictionaryBuildResult {
  constructor(
    public readonly dictionary: string[],
    public readonly indices: Uint8Array | Uint16Array | Uint32Array,
    public readonly indexArrayCtor: Uint8ArrayConstructor | Uint16ArrayConstructor | Uint32ArrayConstructor,
    public readonly arrowIndexType: IntType,
    public readonly nullBitmap: Uint8Array | undefined,
    public readonly nullCount: number,
  ) {}
}

function selectIndexCtor(
  uniqueCount: number,
): readonly [Uint8ArrayConstructor | Uint16ArrayConstructor | Uint32ArrayConstructor, IntType] {
  if (uniqueCount <= 255) return [Uint8Array, uint8()];
  if (uniqueCount <= 65535) return [Uint16Array, uint16()];
  return [Uint32Array, uint32()];
}

/**
 * Build a sorted category dictionary from buffers using a single first-seen intern pass,
 * 1-entry MRU register, and pure integer TypedArray permutation remap after sorting.
 */
export function buildSortedCategoryDictionary(
  buffers: AnySpanBuffer[],
  columnName: string,
  maskTransform?: (value: string) => string,
): DictionaryBuildResult {
  let totalRows = 0;
  for (let i = 0; i < buffers.length; i++) {
    totalRows += buffers[i]._writeIndex;
  }

  const { nullBitmap, nullCount } = concatenateNullBitmaps(buffers, columnName);
  if (totalRows === 0) {
    return new DictionaryBuildResult([], new Uint8Array(0), Uint8Array, uint8(), nullBitmap, nullCount);
  }

  const firstSeen: string[] = [];
  const seenToUnsorted = new Map<string, number>();
  const unsortedIndices = new Uint32Array(totalRows);
  let lastRaw: string | undefined;
  let lastUnsortedIdx = 0;
  const originalToUnsorted = maskTransform ? new Map<string, number>() : undefined;

  let rowOffset = 0;
  for (let b = 0; b < buffers.length; b++) {
    const buf = buffers[b];
    const column = buf.getColumnIfAllocated(columnName);
    const count = buf._writeIndex;
    if (column && Array.isArray(column)) {
      for (let i = 0; i < count; i++) {
        const value = column[i];
        if (typeof value === 'string') {
          if (value === lastRaw) {
            unsortedIndices[rowOffset + i] = lastUnsortedIdx;
            continue;
          }
          let unsortedIdx: number | undefined;
          if (originalToUnsorted !== undefined && maskTransform !== undefined) {
            unsortedIdx = originalToUnsorted.get(value);
            if (unsortedIdx === undefined) {
              const masked = maskTransform(value);
              unsortedIdx = seenToUnsorted.get(masked);
              if (unsortedIdx === undefined) {
                unsortedIdx = firstSeen.length;
                firstSeen.push(masked);
                seenToUnsorted.set(masked, unsortedIdx);
              }
              originalToUnsorted.set(value, unsortedIdx);
            }
          } else {
            unsortedIdx = seenToUnsorted.get(value);
            if (unsortedIdx === undefined) {
              unsortedIdx = firstSeen.length;
              firstSeen.push(value);
              seenToUnsorted.set(value, unsortedIdx);
            }
          }
          unsortedIndices[rowOffset + i] = unsortedIdx;
          lastRaw = value;
          lastUnsortedIdx = unsortedIdx;
        }
      }
    }
    rowOffset += count;
  }

  const uniqueCount = firstSeen.length;
  const [indexArrayCtor, arrowIndexType] = selectIndexCtor(uniqueCount);

  if (uniqueCount <= 1) {
    return new DictionaryBuildResult(
      firstSeen,
      new indexArrayCtor(totalRows),
      indexArrayCtor,
      arrowIndexType,
      nullBitmap,
      nullCount,
    );
  }

  let alreadySorted = true;
  for (let i = 1; i < uniqueCount; i++) {
    if (firstSeen[i - 1] > firstSeen[i]) {
      alreadySorted = false;
      break;
    }
  }

  if (alreadySorted) {
    if (indexArrayCtor === Uint32Array) {
      return new DictionaryBuildResult(
        firstSeen,
        unsortedIndices,
        indexArrayCtor,
        arrowIndexType,
        nullBitmap,
        nullCount,
      );
    }
    const narrowed = new indexArrayCtor(totalRows);
    for (let r = 0; r < totalRows; r++) {
      narrowed[r] = unsortedIndices[r];
    }
    return new DictionaryBuildResult(firstSeen, narrowed, indexArrayCtor, arrowIndexType, nullBitmap, nullCount);
  }

  const dictionary = firstSeen.slice().sort();
  const remap = new indexArrayCtor(uniqueCount);
  for (let sortedIdx = 0; sortedIdx < uniqueCount; sortedIdx++) {
    const uIdx = seenToUnsorted.get(dictionary[sortedIdx]);
    if (uIdx !== undefined) {
      remap[uIdx] = sortedIdx;
    }
  }

  const indices = new indexArrayCtor(totalRows);
  for (let r = 0; r < totalRows; r++) {
    indices[r] = remap[unsortedIndices[r]];
  }

  return new DictionaryBuildResult(dictionary, indices, indexArrayCtor, arrowIndexType, nullBitmap, nullCount);
}

/**
 * Build a text dictionary from buffers in a single first-seen intern pass (not sorted).
 */
export function buildTextDictionary(
  buffers: AnySpanBuffer[],
  columnName: string,
  maskTransform?: (value: string) => string,
): DictionaryBuildResult | null {
  let totalRows = 0;
  for (let i = 0; i < buffers.length; i++) {
    totalRows += buffers[i]._writeIndex;
  }

  const firstSeen: string[] = [];
  const seenToIndex = new Map<string, number>();
  const rawIndices = new Uint32Array(totalRows);
  let lastRaw: string | undefined;
  let lastIdx = 0;
  const originalToIndex = maskTransform ? new Map<string, number>() : undefined;

  let rowOffset = 0;
  for (let b = 0; b < buffers.length; b++) {
    const buf = buffers[b];
    const column = buf.getColumnIfAllocated(columnName);
    const count = buf._writeIndex;
    if (column && Array.isArray(column)) {
      for (let i = 0; i < count; i++) {
        const value = column[i];
        if (typeof value === 'string') {
          if (value === lastRaw) {
            rawIndices[rowOffset + i] = lastIdx;
            continue;
          }
          let idx: number | undefined;
          if (originalToIndex !== undefined && maskTransform !== undefined) {
            idx = originalToIndex.get(value);
            if (idx === undefined) {
              const masked = maskTransform(value);
              idx = seenToIndex.get(masked);
              if (idx === undefined) {
                idx = firstSeen.length;
                firstSeen.push(masked);
                seenToIndex.set(masked, idx);
              }
              originalToIndex.set(value, idx);
            }
          } else {
            idx = seenToIndex.get(value);
            if (idx === undefined) {
              idx = firstSeen.length;
              firstSeen.push(value);
              seenToIndex.set(value, idx);
            }
          }
          rawIndices[rowOffset + i] = idx;
          lastRaw = value;
          lastIdx = idx;
        }
      }
    }
    rowOffset += count;
  }

  const uniqueCount = firstSeen.length;
  if (uniqueCount === 0) {
    return new DictionaryBuildResult(
      [],
      new Uint32Array(totalRows),
      Uint32Array,
      uint32(),
      new Uint8Array(Math.ceil(totalRows / 8)),
      totalRows,
    );
  }

  const [indexArrayCtor, arrowIndexType] = selectIndexCtor(uniqueCount);
  const { nullBitmap, nullCount } = concatenateNullBitmaps(buffers, columnName);

  if (uniqueCount === 1) {
    return new DictionaryBuildResult(
      firstSeen,
      new indexArrayCtor(totalRows),
      indexArrayCtor,
      arrowIndexType,
      nullBitmap,
      nullCount,
    );
  }

  if (indexArrayCtor === Uint32Array) {
    return new DictionaryBuildResult(firstSeen, rawIndices, indexArrayCtor, arrowIndexType, nullBitmap, nullCount);
  }

  const indices = new indexArrayCtor(totalRows);
  for (let r = 0; r < totalRows; r++) {
    indices[r] = rawIndices[r];
  }

  return new DictionaryBuildResult(firstSeen, indices, indexArrayCtor, arrowIndexType, nullBitmap, nullCount);
}
