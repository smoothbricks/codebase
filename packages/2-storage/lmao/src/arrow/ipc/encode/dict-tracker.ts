// Dense small-ID dictionary state tracker, delta builder, and monomorphic index remapper for Arrow IPC v5.
// Zero external runtime dependencies, zero `node:*` imports.

import { bytesEqualSliceKernel } from '../../kernels.js';
import { type ArrowColumnData, type ArrowIntIndexKind, decodeUtf8Range } from '../flatbuffers.js';
import { frameTotalLengthAt, planDictionaryBatchFrame, recordDictFileBlock } from './message-planner.js';

export interface EmittedDictState {
  readonly length: number;
  readonly offsets: Int32Array;
  readonly dataBytes: Uint8Array;
  valueToIndex: Map<string, number> | null;
}

const SMALL_DICT_SLOTS = 64;
const smallDictStates: Array<EmittedDictState | undefined> = Array.from({ length: SMALL_DICT_SLOTS });
const touchedSmallIds = new Int32Array(SMALL_DICT_SLOTS);
let touchedSmallCount = 0;
let overflowDictStates: Map<number, EmittedDictState> | null = null;

export function resetDictTracker(): void {
  for (let i = 0; i < touchedSmallCount; i += 1) {
    smallDictStates[touchedSmallIds[i] ?? 0] = undefined;
  }
  touchedSmallCount = 0;
  overflowDictStates?.clear();
}

export function getEmittedDictState(dictId: number): EmittedDictState | undefined {
  if (dictId >= 0 && dictId < SMALL_DICT_SLOTS) {
    return smallDictStates[dictId];
  }
  return overflowDictStates?.get(dictId);
}

export function setEmittedDictState(dictId: number, state: EmittedDictState): void {
  if (dictId >= 0 && dictId < SMALL_DICT_SLOTS) {
    if (smallDictStates[dictId] === undefined) {
      touchedSmallIds[touchedSmallCount] = dictId;
      touchedSmallCount += 1;
    }
    smallDictStates[dictId] = state;
    return;
  }
  overflowDictStates ??= new Map<number, EmittedDictState>();
  overflowDictStates.set(dictId, state);
}

export function borrowDictState(dict: {
  readonly length: number;
  readonly offsets: Int32Array;
  readonly dataBytes: Uint8Array;
}): EmittedDictState {
  const n = dict.length;
  const endByte = dict.offsets[n] ?? 0;
  return {
    length: n,
    offsets: dict.offsets.length === n + 1 ? dict.offsets : dict.offsets.subarray(0, n + 1),
    dataBytes: dict.dataBytes.byteLength === endByte ? dict.dataBytes : dict.dataBytes.subarray(0, endByte),
    valueToIndex: null,
  };
}

function ensureDictValueMap(state: EmittedDictState): Map<string, number> {
  if (state.valueToIndex !== null) {
    return state.valueToIndex;
  }
  const map = new Map<string, number>();
  const n = state.length;
  const offs = state.offsets;
  const bytes = state.dataBytes;
  for (let i = 0; i < n; i += 1) {
    const s = decodeUtf8Range(bytes, offs[i] ?? 0, offs[i + 1] ?? 0);
    if (!map.has(s)) {
      map.set(s, i);
    }
  }
  state.valueToIndex = map;
  return map;
}

export function dictPrefixEquals(
  prev: EmittedDictState,
  cur: { readonly length: number; readonly offsets: Int32Array; readonly dataBytes: Uint8Array },
): boolean {
  if (cur.length < prev.length) return false;
  if (prev.offsets === cur.offsets && prev.dataBytes === cur.dataBytes) return true;
  for (let i = 0; i <= prev.length; i += 1) {
    if (prev.offsets[i] !== cur.offsets[i]) return false;
  }
  const endByte = prev.offsets[prev.length] ?? 0;
  return bytesEqualSliceKernel(prev.dataBytes, 0, cur.dataBytes, 0, endByte) !== 0;
}

export function dictExactEquals(
  prev: EmittedDictState,
  cur: { readonly length: number; readonly offsets: Int32Array; readonly dataBytes: Uint8Array },
): boolean {
  return prev.length === cur.length && dictPrefixEquals(prev, cur);
}

function maxDictionaryLengthForIndex(indexType: ArrowIntIndexKind): number {
  switch (indexType) {
    case 'int8':
      return 128;
    case 'uint8':
      return 256;
    case 'int16':
      return 32_768;
    case 'uint16':
      return 65_536;
    case 'int32':
      return 2_147_483_648;
    case 'uint32':
      return 4_294_967_296;
  }
}

export function assertDictionaryFitsIndexType(dictId: number, indexType: ArrowIntIndexKind, length: number): void {
  const maxLen = maxDictionaryLengthForIndex(indexType);
  if (length > maxLen) {
    throw new RangeError(
      `Arrow IPC dictionary id=${dictId} cumulative length ${length} exceeds ${indexType} capacity (${maxLen})`,
    );
  }
}

type IndexTypedArray = Int8Array | Int16Array | Int32Array | Uint8Array | Uint16Array | Uint32Array;

function allocateRemappedArray(indexType: ArrowIntIndexKind, n: number): IndexTypedArray {
  switch (indexType) {
    case 'int8':
      return new Int8Array(n);
    case 'int16':
      return new Int16Array(n);
    case 'int32':
      return new Int32Array(n);
    case 'uint8':
      return new Uint8Array(n);
    case 'uint16':
      return new Uint16Array(n);
    case 'uint32':
      return new Uint32Array(n);
  }
}

function remapDictionaryIndices(
  col: ArrowColumnData,
  indexType: ArrowIntIndexKind,
  remap: Int32Array,
): ArrowColumnData {
  const values = col.values;
  if (values === undefined) return col;
  const maxLen = maxDictionaryLengthForIndex(indexType);
  const n = col.length;
  const remapped = allocateRemappedArray(indexType, n);
  const remapLen = remap.length;
  const validity = col.nullCount > 0 ? col.validity : null;

  if (
    values instanceof Uint8Array ||
    values instanceof Uint16Array ||
    values instanceof Uint32Array ||
    values instanceof Int8Array ||
    values instanceof Int16Array ||
    values instanceof Int32Array
  ) {
    if (validity === null) {
      for (let i = 0; i < n; i += 1) {
        const oldIdx = values[i] ?? 0;
        const newIdx = oldIdx >= 0 && oldIdx < remapLen ? (remap[oldIdx] ?? oldIdx) : oldIdx;
        if (newIdx < 0 || newIdx >= maxLen) {
          throw new RangeError(
            `Arrow IPC remapped dictionary index ${newIdx} exceeds ${indexType} range [0, ${maxLen - 1}]`,
          );
        }
        remapped[i] = newIdx;
      }
    } else {
      for (let i = 0; i < n; i += 1) {
        if ((((validity[i >>> 3] ?? 0) >>> (i & 7)) & 1) === 0) {
          remapped[i] = 0;
        } else {
          const oldIdx = values[i] ?? 0;
          const newIdx = oldIdx >= 0 && oldIdx < remapLen ? (remap[oldIdx] ?? oldIdx) : oldIdx;
          if (newIdx < 0 || newIdx >= maxLen) {
            throw new RangeError(
              `Arrow IPC remapped dictionary index ${newIdx} exceeds ${indexType} range [0, ${maxLen - 1}]`,
            );
          }
          remapped[i] = newIdx;
        }
      }
    }
  } else {
    for (let i = 0; i < n; i += 1) {
      if (validity !== null && (((validity[i >>> 3] ?? 0) >>> (i & 7)) & 1) === 0) {
        remapped[i] = 0;
      } else {
        const oldIdx = Number(values[i]);
        const newIdx = oldIdx >= 0 && oldIdx < remapLen ? (remap[oldIdx] ?? oldIdx) : oldIdx;
        if (newIdx < 0 || newIdx >= maxLen) {
          throw new RangeError(
            `Arrow IPC remapped dictionary index ${newIdx} exceeds ${indexType} range [0, ${maxLen - 1}]`,
          );
        }
        remapped[i] = newIdx;
      }
    }
  }
  return {
    ...col,
    values: remapped,
  };
}

export function reconcileFileDictionaryDelta(
  col: ArrowColumnData,
  dictId: number,
  indexType: ArrowIntIndexKind,
  prev: EmittedDictState,
  dict: { readonly length: number; readonly offsets: Int32Array; readonly dataBytes: Uint8Array },
  fileOffset: number,
): { readonly nextOffset: number; readonly remappedCol: ArrowColumnData } {
  const maxLen = maxDictionaryLengthForIndex(indexType);
  const remap = new Int32Array(dict.length);
  const addedSlices: Uint8Array[] = [];
  const nextValueToIndex = new Map<string, number>(ensureDictValueMap(prev));
  let nextIdx = prev.length;
  let addedBytesLen = 0;

  for (let i = 0; i < dict.length; i += 1) {
    const sStart = dict.offsets[i] ?? 0;
    const sEnd = dict.offsets[i + 1] ?? sStart;
    const slice = dict.dataBytes.subarray(sStart, sEnd);
    const s = decodeUtf8Range(slice, 0, slice.byteLength);
    const existing = nextValueToIndex.get(s);
    if (existing !== undefined) {
      remap[i] = existing;
    } else {
      if (nextIdx >= maxLen) {
        throw new RangeError(
          `Arrow IPC dictionary id=${dictId} cumulative length ${nextIdx + 1} exceeds ${indexType} capacity (${maxLen})`,
        );
      }
      remap[i] = nextIdx;
      nextValueToIndex.set(s, nextIdx);
      nextIdx += 1;
      addedSlices.push(slice);
      addedBytesLen += slice.byteLength;
    }
  }

  let nextOffset = fileOffset;
  if (addedSlices.length > 0) {
    const deltaOffsets = new Int32Array(addedSlices.length + 1);
    const deltaBytes = new Uint8Array(addedBytesLen);
    let p = 0;
    for (let k = 0; k < addedSlices.length; k += 1) {
      const sl = addedSlices[k];
      deltaOffsets[k] = p;
      if (sl !== undefined) {
        deltaBytes.set(sl, p);
        p += sl.byteLength;
      }
    }
    deltaOffsets[addedSlices.length] = p;
    const frameIdx = planDictionaryBatchFrame(dictId, addedSlices.length, deltaOffsets, deltaBytes, true);
    recordDictFileBlock(nextOffset, frameIdx);
    nextOffset += frameTotalLengthAt(frameIdx);

    const mergedOffsets = new Int32Array(nextIdx + 1);
    mergedOffsets.set(prev.offsets, 0);
    const prevEndByte = prev.offsets[prev.length] ?? 0;
    for (let k = 1; k <= addedSlices.length; k += 1) {
      mergedOffsets[prev.length + k] = prevEndByte + (deltaOffsets[k] ?? 0);
    }
    const mergedData = new Uint8Array(prevEndByte + addedBytesLen);
    mergedData.set(prev.dataBytes.subarray(0, prevEndByte), 0);
    mergedData.set(deltaBytes, prevEndByte);
    setEmittedDictState(dictId, {
      length: nextIdx,
      offsets: mergedOffsets,
      dataBytes: mergedData,
      valueToIndex: nextValueToIndex,
    });
  }

  return {
    nextOffset,
    remappedCol: remapDictionaryIndices(col, indexType, remap),
  };
}
