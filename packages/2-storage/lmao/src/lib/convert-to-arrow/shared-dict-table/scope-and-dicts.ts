/**
 * Shared dictionary finalization, Pass-1 string-dictionary population, and
 * word/byte-at-a-time SWAR scope-attribute gap filling for SpanBuffer trees.
 */

import {
  compareStrings,
  createSortedDictionary,
  DictionaryBuilder,
  type Field,
  type FinalizedDictionary,
  type PreEncodedEntry,
  sortInPlace,
} from '@smoothbricks/arrow-builder';
import { getArrowFieldName } from '../../arrow/utils.js';
import type { TraceId } from '../../traceId.js';
import type { AnySpanBuffer, OpMetadata } from '../../types.js';
import { globalUtf8Cache } from '../../utf8Cache.js';
import { getStringScopeValue, type RemapsByBuffer } from '../column-builders.js';

export type IndexWidthSlot = 0 | 1 | 2;

export interface TraceIdDictionary {
  readonly data: Uint8Array;
  readonly offsets: Int32Array;
  readonly uniqueCount: number;
  readonly indexMap: ReadonlyMap<TraceId, number> | undefined;
  readonly indexArrayCtor: Uint8ArrayConstructor | Uint16ArrayConstructor | Uint32ArrayConstructor;
  readonly widthSlot: IndexWidthSlot;
}

export interface SharedMetaDictionary {
  readonly data: Uint8Array;
  readonly offsets: Int32Array;
  readonly uniqueCount: number;
  readonly indexMap: ReadonlyMap<string, number> | undefined;
  readonly indexArrayCtor: Uint8ArrayConstructor | Uint16ArrayConstructor | Uint32ArrayConstructor;
  readonly widthSlot: IndexWidthSlot;
}

export interface FinalizedModuleDictionaries {
  readonly packageDict: SharedMetaDictionary;
  readonly packagePathDict: SharedMetaDictionary;
  readonly gitShaDict: SharedMetaDictionary;
}

export interface StringDictColumnPlan {
  readonly fieldName: string;
  readonly arrowFieldName: string;
  readonly sorted: boolean;
  readonly builder: DictionaryBuilder;
  readonly maskTransform: ((value: string) => string) | undefined;
  readonly originalToMasked: Map<string, string> | undefined;
  dict: FinalizedDictionary | undefined;
  rawToIndex: ReadonlyMap<string, number> | undefined;
  hasAnyValidRow: boolean;
  allRowsValid: boolean;
}

export function widthSlotForCount(uniqueCount: number): IndexWidthSlot {
  return uniqueCount <= 255 ? 0 : uniqueCount <= 65535 ? 1 : 2;
}

export function resolveBufferSourceName(
  buffer: AnySpanBuffer,
  outputName: string,
  remaps: RemapsByBuffer | undefined,
): string {
  if (remaps === undefined) return outputName;
  return remaps.get(buffer)?.sourceNames[outputName] ?? outputName;
}

export function finalizeTraceIdDictionary(
  firstTraceId: TraceId,
  traceIds: readonly TraceId[] | undefined,
  indexMap: ReadonlyMap<TraceId, number> | undefined,
): TraceIdDictionary {
  if (traceIds === undefined || traceIds.length <= 1) {
    const data = globalUtf8Cache.encode(firstTraceId);
    const offsets = new Int32Array(2);
    offsets[1] = data.length;
    return {
      data,
      offsets,
      uniqueCount: 1,
      indexMap: undefined,
      indexArrayCtor: Uint8Array,
      widthSlot: 0,
    };
  }
  const uniqueCount = traceIds.length;
  const widthSlot = widthSlotForCount(uniqueCount);
  const indexArrayCtor = widthSlot === 0 ? Uint8Array : widthSlot === 1 ? Uint16Array : Uint32Array;
  const encoded = globalUtf8Cache.encodeMany(traceIds);
  return {
    data: encoded.data,
    offsets: encoded.offsets,
    uniqueCount,
    indexMap,
    indexArrayCtor,
    widthSlot,
  };
}

function createSinglePreEncodedMetaDict(entry: PreEncodedEntry): SharedMetaDictionary {
  const offsets = new Int32Array(2);
  offsets[1] = entry.utf8.length;
  return {
    data: entry.utf8,
    offsets,
    uniqueCount: 1,
    indexMap: undefined,
    indexArrayCtor: Uint8Array,
    widthSlot: 0,
  };
}

function createMultiPreEncodedMetaDict(entries: PreEncodedEntry[]): SharedMetaDictionary {
  const dict = createSortedDictionary(sortInPlace(entries, comparePreEncodedEntries));
  const uniqueCount = dict.indexMap.size;
  return {
    data: dict.data,
    offsets: dict.offsets,
    uniqueCount,
    indexMap: dict.indexMap,
    indexArrayCtor: dict.indexArrayCtor,
    widthSlot: widthSlotForCount(uniqueCount),
  };
}

function comparePreEncodedEntries(a: PreEncodedEntry, b: PreEncodedEntry): number {
  return compareStrings(a.str, b.str);
}

export function finalizeModuleDictionaries(
  firstModule: OpMetadata,
  extraModules: ReadonlySet<OpMetadata> | undefined,
): FinalizedModuleDictionaries {
  if (extraModules === undefined) {
    return {
      packageDict: createSinglePreEncodedMetaDict(firstModule.package_name_entry),
      packagePathDict: createSinglePreEncodedMetaDict(firstModule.package_file_entry),
      gitShaDict: createSinglePreEncodedMetaDict(firstModule.git_sha_entry),
    };
  }

  const firstPkg = firstModule.package_name_entry;
  const firstPath = firstModule.package_file_entry;
  const firstSha = firstModule.git_sha_entry;
  let samePkg = true;
  let samePath = true;
  let sameSha = true;

  const seenPkg = new Set<string>([firstPkg.str]);
  const seenPath = new Set<string>([firstPath.str]);
  const seenSha = new Set<string>([firstSha.str]);
  const packageEntries: PreEncodedEntry[] = [firstPkg];
  const packagePathEntries: PreEncodedEntry[] = [firstPath];
  const gitShaEntries: PreEncodedEntry[] = [firstSha];

  for (const m of extraModules) {
    const pkg = m.package_name_entry;
    const path = m.package_file_entry;
    const sha = m.git_sha_entry;
    if (!seenPkg.has(pkg.str)) {
      seenPkg.add(pkg.str);
      packageEntries.push(pkg);
      samePkg = false;
    }
    if (!seenPath.has(path.str)) {
      seenPath.add(path.str);
      packagePathEntries.push(path);
      samePath = false;
    }
    if (!seenSha.has(sha.str)) {
      seenSha.add(sha.str);
      gitShaEntries.push(sha);
      sameSha = false;
    }
  }

  return {
    packageDict: samePkg ? createSinglePreEncodedMetaDict(firstPkg) : createMultiPreEncodedMetaDict(packageEntries),
    packagePathDict: samePath
      ? createSinglePreEncodedMetaDict(firstPath)
      : createMultiPreEncodedMetaDict(packagePathEntries),
    gitShaDict: sameSha ? createSinglePreEncodedMetaDict(firstSha) : createMultiPreEncodedMetaDict(gitShaEntries),
  };
}

export function createStringDictColumnPlan(
  fieldName: string,
  fieldSchema: Field,
  sorted: boolean,
): StringDictColumnPlan {
  const maskTransform = fieldSchema.hints.mask;
  return {
    fieldName,
    arrowFieldName: getArrowFieldName(fieldName),
    sorted,
    builder: new DictionaryBuilder(globalUtf8Cache),
    maskTransform,
    originalToMasked: maskTransform ? new Map<string, string>() : undefined,
    dict: undefined,
    rawToIndex: undefined,
    hasAnyValidRow: false,
    allRowsValid: true,
  };
}

function addMaskedString(
  builder: DictionaryBuilder,
  maskTransform: (value: string) => string,
  originalToMasked: Map<string, string>,
  raw: string,
): void {
  let masked = originalToMasked.get(raw);
  if (masked === undefined) {
    masked = maskTransform(raw);
    originalToMasked.set(raw, masked);
  }
  builder.add(masked);
}

export function populateStringDictPlans(
  plans: readonly StringDictColumnPlan[],
  allBuffers: readonly AnySpanBuffer[],
  emptyScopedBuffers: readonly AnySpanBuffer[] | undefined,
  remaps: RemapsByBuffer | undefined,
): void {
  const hasRemaps = remaps !== undefined;
  for (let p = 0; p < plans.length; p++) {
    const plan = plans[p];
    if (plan === undefined) continue;
    const { fieldName, builder, maskTransform, originalToMasked } = plan;
    let lastRaw: string | undefined;
    let lastScopeObj: object | undefined;
    let lastScopeVal: string | undefined;
    let hasAnyValidRow = false;
    let allRowsValid = true;

    for (let b = 0; b < allBuffers.length; b++) {
      const buffer = allBuffers[b];
      if (buffer === undefined) continue;
      const count = buffer._writeIndex;
      const sourceName = hasRemaps ? resolveBufferSourceName(buffer, fieldName, remaps) : fieldName;
      const col = buffer.getColumnIfAllocated(sourceName);
      const scopeObj: object | undefined = buffer._scopeValues;
      let rawScope: string | undefined;
      if (scopeObj !== undefined) {
        if (!hasRemaps && scopeObj === lastScopeObj) {
          rawScope = lastScopeVal;
        } else {
          rawScope = getStringScopeValue(buffer, sourceName);
          if (!hasRemaps) {
            lastScopeObj = scopeObj;
            lastScopeVal = rawScope;
          }
        }
      }
      let bufHasNullSlot = false;

      if (Array.isArray(col)) {
        if (maskTransform !== undefined && originalToMasked !== undefined) {
          for (let i = 0; i < count; i++) {
            const v: unknown = col[i];
            if (typeof v === 'string') {
              hasAnyValidRow = true;
              if (v !== lastRaw) {
                lastRaw = v;
                addMaskedString(builder, maskTransform, originalToMasked, v);
              }
            } else {
              bufHasNullSlot = true;
            }
          }
        } else {
          for (let i = 0; i < count; i++) {
            const v: unknown = col[i];
            if (typeof v === 'string') {
              hasAnyValidRow = true;
              if (v !== lastRaw) {
                lastRaw = v;
                builder.add(v);
              }
            } else {
              bufHasNullSlot = true;
            }
          }
        }
      } else if (count > 0) {
        bufHasNullSlot = true;
      }

      if (rawScope !== undefined) {
        if (count > 0) hasAnyValidRow = true;
        if (rawScope !== lastRaw) {
          lastRaw = rawScope;
          if (maskTransform !== undefined && originalToMasked !== undefined) {
            addMaskedString(builder, maskTransform, originalToMasked, rawScope);
          } else {
            builder.add(rawScope);
          }
        }
      } else if (bufHasNullSlot) {
        allRowsValid = false;
      }
    }

    if (emptyScopedBuffers !== undefined) {
      for (let b = 0; b < emptyScopedBuffers.length; b++) {
        const buffer = emptyScopedBuffers[b];
        if (buffer === undefined) continue;
        const sourceName = hasRemaps ? resolveBufferSourceName(buffer, fieldName, remaps) : fieldName;
        const rawScope = getStringScopeValue(buffer, sourceName);
        if (rawScope !== undefined && rawScope !== lastRaw) {
          lastRaw = rawScope;
          if (maskTransform !== undefined && originalToMasked !== undefined) {
            addMaskedString(builder, maskTransform, originalToMasked, rawScope);
          } else {
            builder.add(rawScope);
          }
        }
      }
    }

    const finalized = builder.finalize(plan.sorted);
    plan.dict = finalized;
    plan.hasAnyValidRow = hasAnyValidRow;
    plan.allRowsValid = allRowsValid;
    if (originalToMasked !== undefined && originalToMasked.size > 0 && finalized.indexMap.size > 1) {
      const composed = new Map<string, number>();
      for (const [raw, masked] of originalToMasked) {
        composed.set(raw, finalized.indexMap.get(masked) ?? 0);
      }
      plan.rawToIndex = composed;
    }
  }
}

export function fillMissingNumericSlotsWithScope(
  dest: Float64Array | Uint8Array | Uint16Array | Uint32Array,
  rowOffset: number,
  srcNulls: Uint8Array,
  count: number,
  scopeValue: number,
): void {
  const fullBytes = count >>> 3;
  for (let b = 0; b < fullBytes; b++) {
    const byte = srcNulls[b] ?? 0;
    if (byte === 0xff) continue;
    const base = rowOffset + (b << 3);
    if (byte === 0x00) {
      dest.fill(scopeValue, base, base + 8);
      continue;
    }
    let missing = ~byte & 0xff;
    while (missing !== 0) {
      const bit = 31 - Math.clz32(missing & -missing);
      dest[base + bit] = scopeValue;
      missing &= missing - 1;
    }
  }
  const tailStart = fullBytes << 3;
  if (tailStart < count) {
    const tailByte = srcNulls[fullBytes] ?? 0;
    for (let i = tailStart; i < count; i++) {
      if ((tailByte & (1 << (i & 7))) === 0) {
        dest[rowOffset + i] = scopeValue;
      }
    }
  }
}

/**
 * Byte-at-a-time SWAR boolean scope gap filler across both byte-aligned and
 * bit-shifted destination offsets (skipping full-valid `0xff` bytes in O(1)).
 */
export function fillMissingBooleanSlotsWithScope(
  allValues: Uint8Array,
  rowOffset: number,
  srcNulls: Uint8Array,
  count: number,
  scopeValue: boolean,
): void {
  const fullBytes = count >>> 3;
  const dstBaseByte = rowOffset >>> 3;
  const bitShift = rowOffset & 7;

  if (bitShift === 0) {
    if (scopeValue) {
      for (let b = 0; b < fullBytes; b++) {
        const validByte = srcNulls[b] ?? 0;
        if (validByte !== 0xff) {
          allValues[dstBaseByte + b] = (allValues[dstBaseByte + b] ?? 0) | (~validByte & 0xff);
        }
      }
    } else {
      for (let b = 0; b < fullBytes; b++) {
        const validByte = srcNulls[b] ?? 0;
        if (validByte !== 0xff) {
          allValues[dstBaseByte + b] = (allValues[dstBaseByte + b] ?? 0) & validByte;
        }
      }
    }
  } else {
    const hiShift = 8 - bitShift;
    if (scopeValue) {
      for (let b = 0; b < fullBytes; b++) {
        const validByte = srcNulls[b] ?? 0;
        if (validByte === 0xff) continue;
        const missing = ~validByte & 0xff;
        const dstIdx = dstBaseByte + b;
        allValues[dstIdx] = (allValues[dstIdx] ?? 0) | ((missing << bitShift) & 0xff);
        const hiMissing = missing >>> hiShift;
        if (hiMissing !== 0) {
          allValues[dstIdx + 1] = (allValues[dstIdx + 1] ?? 0) | hiMissing;
        }
      }
    } else {
      for (let b = 0; b < fullBytes; b++) {
        const validByte = srcNulls[b] ?? 0;
        if (validByte === 0xff) continue;
        const missing = ~validByte & 0xff;
        const dstIdx = dstBaseByte + b;
        allValues[dstIdx] = (allValues[dstIdx] ?? 0) & (~(missing << bitShift) & 0xff);
        const hiMissing = missing >>> hiShift;
        if (hiMissing !== 0) {
          allValues[dstIdx + 1] = (allValues[dstIdx + 1] ?? 0) & (~hiMissing & 0xff);
        }
      }
    }
  }

  const tailStart = fullBytes << 3;
  if (tailStart < count) {
    const tailLen = count - tailStart;
    const tailMask = (1 << tailLen) - 1;
    const tailMissing = ~(srcNulls[fullBytes] ?? 0) & tailMask;
    if (tailMissing !== 0) {
      const dstIdx = dstBaseByte + fullBytes;
      const loMissing = (tailMissing << bitShift) & 0xff;
      const hiMissing = bitShift === 0 ? 0 : tailMissing >>> (8 - bitShift);
      if (scopeValue) {
        allValues[dstIdx] = (allValues[dstIdx] ?? 0) | loMissing;
        if (hiMissing !== 0) {
          allValues[dstIdx + 1] = (allValues[dstIdx + 1] ?? 0) | hiMissing;
        }
      } else {
        allValues[dstIdx] = (allValues[dstIdx] ?? 0) & (~loMissing & 0xff);
        if (hiMissing !== 0) {
          allValues[dstIdx + 1] = (allValues[dstIdx + 1] ?? 0) & (~hiMissing & 0xff);
        }
      }
    }
  }
}
