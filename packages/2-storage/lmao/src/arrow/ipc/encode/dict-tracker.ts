// Dense small-ID dictionary state tracker, O(1)-amortized delta builder, and monomorphic index remapper for Arrow IPC v5.
// Zero external runtime dependencies, zero `node:*` imports.

import { bytesEqualSliceKernel } from '../../kernels.js';
import { type ArrowColumnData, type ArrowIntIndexKind, decodeUtf8Range } from '../flatbuffers.js';
import { frameTotalLengthAt, planDictionaryBatchFrame, recordDictFileBlock } from './message-planner.js';

export interface EmittedDictState {
  length: number;
  offsets: Int32Array;
  dataBytes: Uint8Array;
  offsetsBacking: Int32Array | null;
  dataBacking: Uint8Array | null;
  valueToIndex: Map<string, number> | null;
}

const SMALL_DICT_SLOTS = 64;
const smallDictStates: Array<EmittedDictState | undefined> = Array.from({ length: SMALL_DICT_SLOTS });
const touchedSmallIds = new Int32Array(SMALL_DICT_SLOTS);
let touchedSmallCount = 0;
let overflowDictStates: Map<number, EmittedDictState> | null = null;

let remapScratch: Int32Array = new Int32Array(256);
let addedStartsScratch: Int32Array = new Int32Array(256);
let addedEndsScratch: Int32Array = new Int32Array(256);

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
    offsetsBacking: null,
    dataBacking: null,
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
  const prevLen = prev.length;
  if (cur.length < prevLen) return false;
  if (prev.offsets === cur.offsets && prev.dataBytes === cur.dataBytes) return true;
  const prevOffs = prev.offsets;
  const curOffs = cur.offsets;
  for (let i = 0; i <= prevLen; i += 1) {
    if (prevOffs[i] !== curOffs[i]) return false;
  }
  const endByte = prevOffs[prevLen] ?? 0;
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

function remapU32ToU32(
  src: Uint32Array,
  n: number,
  remap: Int32Array,
  remapLen: number,
  validity: Uint8Array | null,
): Uint32Array {
  const dst = new Uint32Array(n);
  if (validity === null) {
    for (let i = 0; i < n; i += 1) {
      const oldIdx = src[i] >>> 0;
      const newIdx = oldIdx < remapLen ? remap[oldIdx] | 0 : oldIdx;
      if (newIdx < 0) {
        throw new RangeError(`Arrow IPC remapped dictionary index ${newIdx} exceeds uint32 range`);
      }
      dst[i] = newIdx >>> 0;
    }
  } else {
    for (let i = 0; i < n; i += 1) {
      if ((((validity[i >>> 3] | 0) >>> (i & 7)) & 1) !== 0) {
        const oldIdx = src[i] >>> 0;
        const newIdx = oldIdx < remapLen ? remap[oldIdx] | 0 : oldIdx;
        if (newIdx < 0) {
          throw new RangeError(`Arrow IPC remapped dictionary index ${newIdx} exceeds uint32 range`);
        }
        dst[i] = newIdx >>> 0;
      }
    }
  }
  return dst;
}

function remapU8ToU8(
  src: Uint8Array,
  n: number,
  remap: Int32Array,
  remapLen: number,
  validity: Uint8Array | null,
): Uint8Array {
  const dst = new Uint8Array(n);
  if (validity === null) {
    for (let i = 0; i < n; i += 1) {
      const oldIdx = src[i] | 0;
      const newIdx = oldIdx < remapLen ? remap[oldIdx] | 0 | 0 : oldIdx;
      if (newIdx < 0 || newIdx >= 256) {
        throw new RangeError(`Arrow IPC remapped dictionary index ${newIdx} exceeds uint8 range [0, 255]`);
      }
      dst[i] = newIdx;
    }
  } else {
    for (let i = 0; i < n; i += 1) {
      if ((((validity[i >>> 3] | 0) >>> (i & 7)) & 1) !== 0) {
        const oldIdx = src[i] | 0;
        const newIdx = oldIdx < remapLen ? remap[oldIdx] | 0 | 0 : oldIdx;
        if (newIdx < 0 || newIdx >= 256) {
          throw new RangeError(`Arrow IPC remapped dictionary index ${newIdx} exceeds uint8 range [0, 255]`);
        }
        dst[i] = newIdx;
      }
    }
  }
  return dst;
}

function remapDictionaryIndices(
  col: ArrowColumnData,
  indexType: ArrowIntIndexKind,
  remap: Int32Array,
  remapLen: number,
): ArrowColumnData {
  const values = col.values;
  if (values === undefined) return col;
  const n = col.length;
  const validity = col.nullCount > 0 ? col.validity : null;

  if (indexType === 'uint32' && values instanceof Uint32Array) {
    return { ...col, values: remapU32ToU32(values, n, remap, remapLen, validity) };
  }
  if (indexType === 'uint8' && values instanceof Uint8Array) {
    return { ...col, values: remapU8ToU8(values, n, remap, remapLen, validity) };
  }

  const maxLen = maxDictionaryLengthForIndex(indexType);
  let remapped: Int8Array | Int16Array | Int32Array | Uint8Array | Uint16Array | Uint32Array;
  switch (indexType) {
    case 'int8':
      remapped = new Int8Array(n);
      break;
    case 'int16':
      remapped = new Int16Array(n);
      break;
    case 'int32':
      remapped = new Int32Array(n);
      break;
    case 'uint8':
      remapped = new Uint8Array(n);
      break;
    case 'uint16':
      remapped = new Uint16Array(n);
      break;
    case 'uint32':
      remapped = new Uint32Array(n);
      break;
  }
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
  return {
    ...col,
    values: remapped,
  };
}

function ensureDeltaScratch(dictLen: number): void {
  if (remapScratch.length < dictLen) {
    let cap = remapScratch.length * 2;
    while (cap < dictLen) cap *= 2;
    remapScratch = new Int32Array(cap);
    addedStartsScratch = new Int32Array(cap);
    addedEndsScratch = new Int32Array(cap);
  }
}

export function reconcileFileDictionaryDelta(
  col: ArrowColumnData,
  dictId: number,
  indexType: ArrowIntIndexKind,
  prev: EmittedDictState,
  dict: { readonly length: number; readonly offsets: Int32Array; readonly dataBytes: Uint8Array },
  fileOffset: number,
): { readonly nextOffset: number; readonly remappedCol: ArrowColumnData } {
  const dictLen = dict.length;
  ensureDeltaScratch(dictLen);
  const remap = remapScratch;
  const addedStarts = addedStartsScratch;
  const addedEnds = addedEndsScratch;

  const maxLen = maxDictionaryLengthForIndex(indexType);
  const valueToIndex = ensureDictValueMap(prev);
  const dictOffsets = dict.offsets;
  const dictData = dict.dataBytes;
  let nextIdx = prev.length;
  let addedCount = 0;
  let addedBytesLen = 0;
  let isIdentityRemap = true;

  for (let i = 0; i < dictLen; i += 1) {
    const sStart = dictOffsets[i] ?? 0;
    const sEnd = dictOffsets[i + 1] ?? sStart;
    const s = decodeUtf8Range(dictData, sStart, sEnd);
    const existing = valueToIndex.get(s);
    if (existing !== undefined) {
      remap[i] = existing;
      if (existing !== i) isIdentityRemap = false;
    } else {
      if (nextIdx >= maxLen) {
        throw new RangeError(
          `Arrow IPC dictionary id=${dictId} cumulative length ${nextIdx + 1} exceeds ${indexType} capacity (${maxLen})`,
        );
      }
      remap[i] = nextIdx;
      if (nextIdx !== i) isIdentityRemap = false;
      valueToIndex.set(s, nextIdx);
      nextIdx += 1;
      addedStarts[addedCount] = sStart;
      addedEnds[addedCount] = sEnd;
      addedCount += 1;
      addedBytesLen += sEnd - sStart;
    }
  }

  let nextOffset = fileOffset;
  if (addedCount > 0) {
    const deltaOffsets = new Int32Array(addedCount + 1);
    const deltaBytes = new Uint8Array(addedBytesLen);
    let p = 0;
    for (let k = 0; k < addedCount; k += 1) {
      const sStart = addedStarts[k] ?? 0;
      const sEnd = addedEnds[k] ?? sStart;
      const slLen = sEnd - sStart;
      deltaOffsets[k] = p;
      if (slLen > 0) {
        deltaBytes.set(dictData.subarray(sStart, sEnd), p);
        p += slLen;
      }
    }
    deltaOffsets[addedCount] = p;
    const frameIdx = planDictionaryBatchFrame(dictId, addedCount, deltaOffsets, deltaBytes, true);
    recordDictFileBlock(nextOffset, frameIdx);
    nextOffset += frameTotalLengthAt(frameIdx);

    const prevLen = prev.length;
    const prevEndByte = prev.offsets[prevLen] ?? 0;
    const newTotalBytes = prevEndByte + addedBytesLen;

    let offsBack = prev.offsetsBacking;
    if (offsBack === null || offsBack.length < nextIdx + 1) {
      let cap = offsBack !== null ? offsBack.length * 2 : Math.max(64, (nextIdx + 1) * 2);
      while (cap < nextIdx + 1) cap *= 2;
      const grown = new Int32Array(cap);
      grown.set(prev.offsets.subarray(0, prevLen + 1), 0);
      offsBack = grown;
      prev.offsetsBacking = offsBack;
    }
    for (let k = 1; k <= addedCount; k += 1) {
      offsBack[prevLen + k] = prevEndByte + (deltaOffsets[k] ?? 0);
    }

    let dataBack = prev.dataBacking;
    if (dataBack === null || dataBack.byteLength < newTotalBytes) {
      let cap = dataBack !== null ? dataBack.byteLength * 2 : Math.max(512, newTotalBytes * 2);
      while (cap < newTotalBytes) cap *= 2;
      const grown = new Uint8Array(cap);
      grown.set(prev.dataBytes.subarray(0, prevEndByte), 0);
      dataBack = grown;
      prev.dataBacking = dataBack;
    }
    dataBack.set(deltaBytes, prevEndByte);

    prev.length = nextIdx;
    prev.offsets = offsBack.subarray(0, nextIdx + 1);
    prev.dataBytes = dataBack.subarray(0, newTotalBytes);
  }

  return {
    nextOffset,
    remappedCol: isIdentityRemap ? col : remapDictionaryIndices(col, indexType, remap, dictLen),
  };
}
