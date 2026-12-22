/**
 * Singleton runtime helper functions closed over by generated `SpanLogger` classes.
 *
 * Uses O(1) closed-form bitmask arithmetic for single-byte ranges, `Uint8Array.fill`
 * for interior bytes, and guards empty `[startIdx, startIdx)` ranges against
 * byte-boundary underflow (`(endIdx - 1) >>> 3`).
 */

import { decodeVocabularyMessage } from '../../resolveMessage.js';
import type { VocabularyGeneration } from '../../vocabularyRegistry.js';

export interface SpanLoggerHelpers {
  normalizeOperationalTemplate: (template: string) => string;
  setNullBit: (bitmap: Uint8Array, idx: number) => void;
  decodeVocabularyMessage: (generation: VocabularyGeneration, denseIndex: number) => string;
  fillNullBitmapRange: (bitmap: Uint8Array, startIdx: number, endIdx: number) => void;
  fillBooleanBitmapRange: (bitmap: Uint8Array, startIdx: number, endIdx: number, value: boolean) => void;
}

function setBitmapOnesRange(bitmap: Uint8Array, startIdx: number, endIdx: number): void {
  if (startIdx >= endIdx) return;
  const startByte = startIdx >>> 3;
  const endByte = (endIdx - 1) >>> 3;
  const startBit = startIdx & 7;
  if (startByte === endByte) {
    const count = endIdx - startIdx;
    bitmap[startByte] |= (((1 << count) - 1) << startBit) & 0xff;
    return;
  }
  if (startBit !== 0) {
    bitmap[startByte] |= (0xff << startBit) & 0xff;
  } else {
    bitmap[startByte] = 0xff;
  }
  if (startByte + 1 < endByte) {
    bitmap.fill(0xff, startByte + 1, endByte);
  }
  const endBit = endIdx & 7;
  if (endBit !== 0) {
    bitmap[endByte] |= (1 << endBit) - 1;
  } else {
    bitmap[endByte] = 0xff;
  }
}

function clearBitmapZerosRange(bitmap: Uint8Array, startIdx: number, endIdx: number): void {
  if (startIdx >= endIdx) return;
  const startByte = startIdx >>> 3;
  const endByte = (endIdx - 1) >>> 3;
  const startBit = startIdx & 7;
  if (startByte === endByte) {
    const count = endIdx - startIdx;
    bitmap[startByte] &= ~((((1 << count) - 1) << startBit) & 0xff);
    return;
  }
  if (startBit !== 0) {
    bitmap[startByte] &= ~((0xff << startBit) & 0xff);
  } else {
    bitmap[startByte] = 0;
  }
  if (startByte + 1 < endByte) {
    bitmap.fill(0, startByte + 1, endByte);
  }
  const endBit = endIdx & 7;
  if (endBit !== 0) {
    bitmap[endByte] &= ~((1 << endBit) - 1);
  } else {
    bitmap[endByte] = 0;
  }
}

export const SPAN_LOGGER_HELPERS: SpanLoggerHelpers = {
  normalizeOperationalTemplate: (template: string) => {
    if (template.indexOf('{{') === -1 && template.indexOf('}}') === -1) return template;
    return template.replaceAll('{{', '{').replaceAll('}}', '}');
  },
  decodeVocabularyMessage,
  setNullBit: (bitmap: Uint8Array, idx: number) => {
    bitmap[idx >>> 3] |= 1 << (idx & 7);
  },
  fillNullBitmapRange: setBitmapOnesRange,
  fillBooleanBitmapRange: (bitmap: Uint8Array, startIdx: number, endIdx: number, value: boolean) => {
    if (value) {
      setBitmapOnesRange(bitmap, startIdx, endIdx);
    } else {
      clearBitmapZerosRange(bitmap, startIdx, endIdx);
    }
  },
};
