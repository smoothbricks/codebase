// Flat columnar core-row writers, bitmap range clearers, and typed attribute column mutators.
// Zero `node:*` imports.

import type { Acyclic, Int32 } from '@smoothbricks/aspects';
import {
  getValidityBitKernel,
  META_ROW_COUNT,
  META_STRING_BYTES,
  META_STRING_COUNT,
  setValidityBitKernel,
} from '../../kernels.js';
import type { OpenSpanIndex } from '../open-table.js';
import type { Utf8StringSlab } from '../string-slab.js';
import {
  type ArenaAttrColumn,
  arenaErr,
  arenaOk,
  type ArenaResult,
  ATTR_TAG_BOOL,
  ATTR_TAG_F64,
  ATTR_TAG_I64,
  ATTR_TAG_STRING,
  ATTR_TAG_U32,
} from '../types.js';

export interface ArenaSlabView extends Acyclic {
  readonly meta: Int32Array;
  readonly capacity: number;
  readonly timestamps: BigInt64Array;
  readonly traceIdIds: Uint32Array;
  readonly threadIds: BigUint64Array;
  readonly spanIds: Uint32Array;
  readonly parentThreadIds: BigUint64Array;
  readonly parentSpanIds: Uint32Array;
  readonly parentValid: Uint8Array;
  readonly entryTypes: Uint8Array;
  readonly packageNameIds: Uint32Array;
  readonly packageNameValid: Uint8Array;
  readonly packageFileIds: Uint32Array;
  readonly packageFileValid: Uint8Array;
  readonly gitShaIds: Uint32Array;
  readonly gitShaValid: Uint8Array;
  readonly messageIds: Uint32Array;
  readonly messageValid: Uint8Array;
  readonly lines: Uint32Array;
  readonly strings: Utf8StringSlab;
  readonly attrColumns: readonly ArenaAttrColumn[];
  readonly attrKindTags: Int32Array;
  readonly stringAttrIndices: Int32Array;
  readonly openActive: Uint8Array;
  readonly openSpanIds: Uint32Array;
  readonly openStartRows: Int32Array;
  readonly openStartBatchSeq: Int32Array;
  readonly openTraceIdIds: Uint32Array;
  readonly openThreadIds: BigUint64Array;
  readonly openParentThreadIds: BigUint64Array;
  readonly openParentSpanIds: Uint32Array;
  readonly openHasParent: Uint8Array;
  readonly openNameIds: Uint32Array;
  readonly openStartNs: BigInt64Array;
  readonly openPkgNameIds: Int32Array;
  readonly openPkgFileIds: Int32Array;
  readonly openGitShaIds: Int32Array;
  readonly openLines: Uint32Array;
  readonly openIndex: OpenSpanIndex;
  readonly compactSlotBuf: Int32Array;
}

function clearSingleBitmapRange(
  bmp: Uint8Array,
  startByte: Int32,
  startBit: Int32,
  lowKeepMask: Int32,
  fillStart: Int32,
  fillEnd: Int32,
): void {
  if (startBit !== 0) {
    bmp[startByte] = (bmp[startByte] | 0) & lowKeepMask;
  }
  if (fillStart < fillEnd) {
    bmp.fill(0, fillStart, fillEnd);
  }
}

export function clearCoreBitmapsRange(slab: ArenaSlabView, fromRow: Int32, toRow: Int32): void {
  const start = fromRow | 0;
  const end = toRow | 0;
  if (start >= end) {
    return;
  }
  const startByte = start >>> 3;
  const startBit = start & 7;
  const fillStart = startBit === 0 ? startByte : (startByte + 1) | 0;
  const fillEnd = (end + 7) >>> 3;
  const lowKeepMask = ((1 << startBit) - 1) & 0xff;
  clearSingleBitmapRange(slab.parentValid, startByte, startBit, lowKeepMask, fillStart, fillEnd);
  clearSingleBitmapRange(slab.packageNameValid, startByte, startBit, lowKeepMask, fillStart, fillEnd);
  clearSingleBitmapRange(slab.packageFileValid, startByte, startBit, lowKeepMask, fillStart, fillEnd);
  clearSingleBitmapRange(slab.gitShaValid, startByte, startBit, lowKeepMask, fillStart, fillEnd);
  clearSingleBitmapRange(slab.messageValid, startByte, startBit, lowKeepMask, fillStart, fillEnd);
}

export function clearAttrBitmapsRange(slab: ArenaSlabView, fromRow: Int32, toRow: Int32): void {
  const start = fromRow | 0;
  const end = toRow | 0;
  if (start >= end) {
    return;
  }
  const startByte = start >>> 3;
  const startBit = start & 7;
  const fillStart = startBit === 0 ? startByte : (startByte + 1) | 0;
  const fillEnd = (end + 7) >>> 3;
  const lowKeepMask = ((1 << startBit) - 1) & 0xff;
  const cols = slab.attrColumns;
  for (let i = 0; i < cols.length; i = (i + 1) | 0) {
    const col = cols[i];
    if (col !== undefined) {
      clearSingleBitmapRange(col.valid, startByte, startBit, lowKeepMask, fillStart, fillEnd);
    }
  }
}

export function writeFreshCoreRow(
  slab: ArenaSlabView,
  row: Int32,
  timestampNs: bigint,
  traceIdIdx: Int32,
  threadId: bigint,
  spanId: Int32,
  parentThreadId: bigint,
  parentSpanId: Int32,
  hasParent: Int32,
  entryType: Int32,
  pkgNameIdx: Int32,
  pkgFileIdx: Int32,
  gitShaIdx: Int32,
  msgIdx: Int32,
  line: Int32,
): void {
  const r = row | 0;
  const byteIdx = r >>> 3;
  const bit = 1 << (r & 7);
  slab.timestamps[r] = timestampNs;
  slab.traceIdIds[r] = traceIdIdx >>> 0;
  slab.threadIds[r] = threadId;
  slab.spanIds[r] = spanId >>> 0;
  slab.entryTypes[r] = (entryType | 0) & 0xff;
  slab.lines[r] = line >>> 0;
  if ((hasParent | 0) !== 0) {
    slab.parentThreadIds[r] = parentThreadId;
    slab.parentSpanIds[r] = parentSpanId >>> 0;
    slab.parentValid[byteIdx] = slab.parentValid[byteIdx] | 0 | bit;
  } else {
    slab.parentThreadIds[r] = 0n;
    slab.parentSpanIds[r] = 0;
  }
  if ((pkgNameIdx | 0) >= 0) {
    slab.packageNameIds[r] = pkgNameIdx >>> 0;
    slab.packageNameValid[byteIdx] = slab.packageNameValid[byteIdx] | 0 | bit;
  } else {
    slab.packageNameIds[r] = 0;
  }
  if ((pkgFileIdx | 0) >= 0) {
    slab.packageFileIds[r] = pkgFileIdx >>> 0;
    slab.packageFileValid[byteIdx] = slab.packageFileValid[byteIdx] | 0 | bit;
  } else {
    slab.packageFileIds[r] = 0;
  }
  if ((gitShaIdx | 0) >= 0) {
    slab.gitShaIds[r] = gitShaIdx >>> 0;
    slab.gitShaValid[byteIdx] = slab.gitShaValid[byteIdx] | 0 | bit;
  } else {
    slab.gitShaIds[r] = 0;
  }
  if ((msgIdx | 0) >= 0) {
    slab.messageIds[r] = msgIdx >>> 0;
    slab.messageValid[byteIdx] = slab.messageValid[byteIdx] | 0 | bit;
  } else {
    slab.messageIds[r] = 0;
  }
}

export function copyRowAttrs(slab: ArenaSlabView, srcRow: Int32, dstRow: Int32): void {
  const cols = slab.attrColumns;
  for (let i = 0; i < cols.length; i = (i + 1) | 0) {
    const col = cols[i];
    if (col === undefined) continue;
    const valid = getValidityBitKernel(col.valid, srcRow);
    setValidityBitKernel(col.valid, dstRow, valid);
    if (valid === 0) {
      continue;
    }
    if (col.u32Values !== undefined) {
      col.u32Values[dstRow] = col.u32Values[srcRow] ?? 0;
    } else if (col.f64Values !== undefined) {
      col.f64Values[dstRow] = col.f64Values[srcRow] ?? 0;
    } else if (col.i64Values !== undefined) {
      col.i64Values[dstRow] = col.i64Values[srcRow] ?? 0n;
    } else if (col.boolBitmap !== undefined) {
      setValidityBitKernel(col.boolBitmap, dstRow, getValidityBitKernel(col.boolBitmap, srcRow));
    } else if (col.fixedBytes !== undefined) {
      const bw = col.byteWidth | 0;
      const sOff = (srcRow * bw) | 0;
      const dOff = (dstRow * bw) | 0;
      col.fixedBytes.copyWithin(dOff, sOff, (sOff + bw) | 0);
    }
  }
}

export function setAttrAtIndex(
  slab: ArenaSlabView,
  row: number,
  colIdx: Int32,
  value: string | number | bigint | boolean | Uint8Array,
): ArenaResult<void> {
  const idx = colIdx | 0;
  const col = slab.attrColumns[idx];
  if (col === undefined) {
    return arenaErr('UNKNOWN_ATTR', `unknown attribute column index ${idx}`);
  }
  const r = row | 0;
  const rc = slab.meta[META_ROW_COUNT] | 0;
  if (r < 0 || r >= rc) {
    return arenaErr('ARENA_FULL', `row ${r} out of bounds [0..${rc})`);
  }
  switch (slab.attrKindTags[idx] | 0) {
    case ATTR_TAG_STRING: {
      if (typeof value !== 'string') {
        return arenaErr('ATTR_TYPE_MISMATCH', `column '${col.name}' expects string`);
      }
      const id = slab.strings.intern(value);
      slab.meta[META_STRING_BYTES] = slab.strings.byteLen;
      slab.meta[META_STRING_COUNT] = slab.strings.count;
      if (id < 0) {
        return arenaErr('STRING_SLAB_FULL', `UTF-8 string slab full while interning '${col.name}'`);
      }
      if (col.u32Values !== undefined) {
        col.u32Values[r] = id;
      }
      setValidityBitKernel(col.valid, r, 1);
      return arenaOk(undefined);
    }
    case ATTR_TAG_F64: {
      if (typeof value !== 'number') {
        return arenaErr('ATTR_TYPE_MISMATCH', `column '${col.name}' expects number`);
      }
      if (col.f64Values !== undefined) {
        col.f64Values[r] = value;
      }
      setValidityBitKernel(col.valid, r, 1);
      return arenaOk(undefined);
    }
    case ATTR_TAG_I64: {
      if (typeof value !== 'bigint' && typeof value !== 'number') {
        return arenaErr('ATTR_TYPE_MISMATCH', `column '${col.name}' expects bigint or integer`);
      }
      if (col.i64Values !== undefined) {
        col.i64Values[r] = typeof value === 'bigint' ? value : BigInt(Math.trunc(value));
      }
      setValidityBitKernel(col.valid, r, 1);
      return arenaOk(undefined);
    }
    case ATTR_TAG_U32: {
      if (typeof value !== 'number') {
        return arenaErr('ATTR_TYPE_MISMATCH', `column '${col.name}' expects uint32 number`);
      }
      if (col.u32Values !== undefined) {
        col.u32Values[r] = value >>> 0;
      }
      setValidityBitKernel(col.valid, r, 1);
      return arenaOk(undefined);
    }
    case ATTR_TAG_BOOL: {
      if (typeof value !== 'boolean') {
        return arenaErr('ATTR_TYPE_MISMATCH', `column '${col.name}' expects boolean`);
      }
      if (col.boolBitmap !== undefined) {
        setValidityBitKernel(col.boolBitmap, r, value ? 1 : 0);
      }
      setValidityBitKernel(col.valid, r, 1);
      return arenaOk(undefined);
    }
    default: {
      const bw = col.byteWidth | 0;
      if (!(value instanceof Uint8Array) || value.length !== bw) {
        return arenaErr('ATTR_TYPE_MISMATCH', `column '${col.name}' expects Uint8Array(${bw})`);
      }
      if (col.fixedBytes !== undefined) {
        col.fixedBytes.set(value, (r * bw) | 0);
      }
      setValidityBitKernel(col.valid, r, 1);
      return arenaOk(undefined);
    }
  }
}
