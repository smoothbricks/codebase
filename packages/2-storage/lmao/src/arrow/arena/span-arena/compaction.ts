// O(openCount) dense active-span restatement, post-flush compaction, and open-span snapshots.
// Zero `node:*` imports.

import type { Int32 } from '@smoothbricks/aspects';
import {
  ENTRY_NONE,
  ENTRY_SPAN_START,
  getValidityBitKernel,
  META_BATCH_SEQ,
  META_FLUSH_WATERMARK,
  META_OPEN_COUNT,
  META_ROW_COUNT,
  META_STRING_BYTES,
  META_STRING_COUNT,
  reserveArenaRowKernel,
} from '../../kernels.js';
import { arenaErr, arenaOk, type ArenaResult, type OpenSpanRecord } from '../types.js';
import {
  type ArenaSlabView,
  clearAttrBitmapsRange,
  clearCoreBitmapsRange,
  copyRowAttrs,
  writeFreshCoreRow,
} from './row-ops.js';

export function restateOpenSpansInArena(slab: ArenaSlabView): ArenaResult<number> {
  const needed = slab.meta[META_OPEN_COUNT] | 0;
  if (needed === 0) {
    return arenaOk(0);
  }
  if ((slab.meta[META_ROW_COUNT] | 0) + needed > slab.capacity) {
    return arenaErr(
      'ARENA_FULL',
      `span arena full while restating ${needed} open span(s) (rows=${slab.meta[META_ROW_COUNT] | 0}, capacity=${slab.capacity})`,
    );
  }

  // Sort active slots by ascending source startRow so restated rows preserve open order.
  const slotBuf = slab.compactSlotBuf;
  const activeSlots = slab.openIndex.activeSlots;
  const activeCount = slab.openIndex.activeCount | 0;
  for (let i = 0; i < activeCount; i = (i + 1) | 0) {
    slotBuf[i] = activeSlots[i] | 0;
  }
  for (let i = 1; i < activeCount; i = (i + 1) | 0) {
    const curSlot = slotBuf[i] | 0;
    const curRow = slab.openStartRows[curSlot] | 0;
    let j = (i - 1) | 0;
    while (j >= 0 && (slab.openStartRows[slotBuf[j] | 0] | 0) > curRow) {
      slotBuf[(j + 1) | 0] = slotBuf[j] | 0;
      j = (j - 1) | 0;
    }
    slotBuf[(j + 1) | 0] = curSlot;
  }

  let count = 0;
  const currentSeq = slab.meta[META_BATCH_SEQ] | 0;
  for (let k = 0; k < activeCount; k = (k + 1) | 0) {
    const slot = slotBuf[k] | 0;
    const row = reserveArenaRowKernel(slab.meta);
    if (row < 0) {
      return arenaErr('ARENA_FULL', `span arena full while restating open spans (capacity ${slab.capacity})`);
    }
    writeFreshCoreRow(
      slab,
      row,
      slab.openStartNs[slot] ?? 0n,
      slab.openTraceIdIds[slot] | 0,
      slab.openThreadIds[slot] ?? 0n,
      slab.openSpanIds[slot] | 0,
      slab.openParentThreadIds[slot] ?? 0n,
      slab.openParentSpanIds[slot] | 0,
      slab.openHasParent[slot] | 0,
      ENTRY_SPAN_START,
      slab.openPkgNameIds[slot] | 0,
      slab.openPkgFileIds[slot] | 0,
      slab.openGitShaIds[slot] | 0,
      slab.openNameIds[slot] | 0,
      slab.openLines[slot] | 0,
    );
    const prevStartRow = slab.openStartRows[slot] | 0;
    if (prevStartRow >= 0 && prevStartRow < slab.capacity) {
      copyRowAttrs(slab, prevStartRow, row);
    }
    slab.openStartRows[slot] = row;
    slab.openStartBatchSeq[slot] = currentSeq;
    count = (count + 1) | 0;
  }
  return arenaOk(count);
}

export function compactArenaAfterFlush(slab: ArenaSlabView): ArenaResult<number> {
  const prevRowCount = slab.meta[META_ROW_COUNT] | 0;
  const flushWm = slab.meta[META_FLUSH_WATERMARK] | 0;
  if (flushWm !== prevRowCount) {
    return arenaErr(
      'UNFLUSHED_ROWS',
      `cannot compact arena with ${prevRowCount - flushWm} unflushed row(s) (watermark=${flushWm}, rowCount=${prevRowCount})`,
    );
  }

  const slotBuf = slab.compactSlotBuf;
  const activeSlots = slab.openIndex.activeSlots;
  const savedLen: Int32 = slab.openIndex.activeCount | 0;
  for (let i = 0; i < savedLen; i = (i + 1) | 0) {
    slotBuf[i] = activeSlots[i] | 0;
  }

  // Insertion-sort surviving open slots by ascending source startRow so dstRow (i) <= srcRow (oldRow).
  for (let i = 1; i < savedLen; i = (i + 1) | 0) {
    const curSlot = slotBuf[i] | 0;
    const curRow = slab.openStartRows[curSlot] | 0;
    let j = (i - 1) | 0;
    while (j >= 0 && (slab.openStartRows[slotBuf[j] | 0] | 0) > curRow) {
      slotBuf[(j + 1) | 0] = slotBuf[j] | 0;
      j = (j - 1) | 0;
    }
    slotBuf[(j + 1) | 0] = curSlot;
  }

  for (let i = 0; i < savedLen; i = (i + 1) | 0) {
    const slot = slotBuf[i] | 0;
    const oldRow = slab.openStartRows[slot] | 0;
    if (oldRow !== i && oldRow >= 0 && oldRow < slab.capacity) {
      copyRowAttrs(slab, oldRow, i);
    }
  }

  if (savedLen === 0) {
    slab.strings.reset();
    slab.meta[META_STRING_BYTES] = 0;
    slab.meta[META_STRING_COUNT] = 0;
  } else {
    const mark = slab.strings.beginLiveMark();
    const strColIdx = slab.stringAttrIndices;
    for (let i = 0; i < savedLen; i = (i + 1) | 0) {
      const slot = slotBuf[i] | 0;
      mark[slab.openTraceIdIds[slot] | 0] = 1;
      mark[slab.openNameIds[slot] | 0] = 1;
      const pkgNameId = slab.openPkgNameIds[slot] | 0;
      const pkgFileId = slab.openPkgFileIds[slot] | 0;
      const gitShaId = slab.openGitShaIds[slot] | 0;
      if (pkgNameId >= 0) mark[pkgNameId] = 1;
      if (pkgFileId >= 0) mark[pkgFileId] = 1;
      if (gitShaId >= 0) mark[gitShaId] = 1;
      for (let k = 0; k < strColIdx.length; k = (k + 1) | 0) {
        const col = slab.attrColumns[strColIdx[k] | 0];
        if (col?.u32Values !== undefined && getValidityBitKernel(col.valid, i) !== 0) {
          mark[col.u32Values[i] | 0] = 1;
        }
      }
    }

    const genBefore = slab.strings.generation;
    const remap = slab.strings.compactMarkedInPlace();
    slab.meta[META_STRING_BYTES] = slab.strings.byteLen;
    slab.meta[META_STRING_COUNT] = slab.strings.count;

    if (slab.strings.generation !== genBefore)
      for (let i = 0; i < savedLen; i = (i + 1) | 0) {
        const slot = slotBuf[i] | 0;
        slab.openTraceIdIds[slot] = remap[slab.openTraceIdIds[slot] | 0] | 0;
        slab.openNameIds[slot] = remap[slab.openNameIds[slot] | 0] | 0;
        const pkgNameId = slab.openPkgNameIds[slot] | 0;
        const pkgFileId = slab.openPkgFileIds[slot] | 0;
        const gitShaId = slab.openGitShaIds[slot] | 0;
        if (pkgNameId >= 0) slab.openPkgNameIds[slot] = remap[pkgNameId] | 0;
        if (pkgFileId >= 0) slab.openPkgFileIds[slot] = remap[pkgFileId] | 0;
        if (gitShaId >= 0) slab.openGitShaIds[slot] = remap[gitShaId] | 0;
        for (let k = 0; k < strColIdx.length; k = (k + 1) | 0) {
          const col = slab.attrColumns[strColIdx[k] | 0];
          if (col?.u32Values !== undefined && getValidityBitKernel(col.valid, i) !== 0) {
            col.u32Values[i] = remap[col.u32Values[i] | 0] | 0;
          }
        }
      }
  }

  // Bulk-clear core bitmaps [0 .. prevRowCount) before writing fresh compacted core rows [0 .. savedLen).
  if (prevRowCount > 0) {
    clearCoreBitmapsRange(slab, 0, prevRowCount);
  }
  const currentSeq = slab.meta[META_BATCH_SEQ] | 0;
  for (let i = 0; i < savedLen; i = (i + 1) | 0) {
    const slot = slotBuf[i] | 0;
    writeFreshCoreRow(
      slab,
      i,
      slab.openStartNs[slot] ?? 0n,
      slab.openTraceIdIds[slot] | 0,
      slab.openThreadIds[slot] ?? 0n,
      slab.openSpanIds[slot] | 0,
      slab.openParentThreadIds[slot] ?? 0n,
      slab.openParentSpanIds[slot] | 0,
      slab.openHasParent[slot] | 0,
      ENTRY_SPAN_START,
      slab.openPkgNameIds[slot] | 0,
      slab.openPkgFileIds[slot] | 0,
      slab.openGitShaIds[slot] | 0,
      slab.openNameIds[slot] | 0,
      slab.openLines[slot] | 0,
    );
    slab.openStartRows[slot] = i;
    slab.openStartBatchSeq[slot] = currentSeq;
  }

  if (savedLen < prevRowCount) {
    slab.entryTypes.fill(ENTRY_NONE, savedLen, prevRowCount);
    clearAttrBitmapsRange(slab, savedLen, prevRowCount);
  }
  slab.meta[META_ROW_COUNT] = savedLen;
  slab.meta[META_FLUSH_WATERMARK] = 0;
  slab.meta[META_OPEN_COUNT] = savedLen;
  return arenaOk(savedLen);
}

export function listOpenSpansInArena(slab: ArenaSlabView): OpenSpanRecord[] {
  const out: OpenSpanRecord[] = [];
  const activeCount = slab.openIndex.activeCount | 0;
  if (activeCount === 0) {
    return out;
  }
  const slotBuf = slab.compactSlotBuf;
  const activeSlots = slab.openIndex.activeSlots;
  for (let i = 0; i < activeCount; i = (i + 1) | 0) {
    slotBuf[i] = activeSlots[i] | 0;
  }
  for (let i = 1; i < activeCount; i = (i + 1) | 0) {
    const curSlot = slotBuf[i] | 0;
    let j = (i - 1) | 0;
    while (j >= 0 && (slotBuf[j] | 0) > curSlot) {
      slotBuf[(j + 1) | 0] = slotBuf[j] | 0;
      j = (j - 1) | 0;
    }
    slotBuf[(j + 1) | 0] = curSlot;
  }
  for (let k = 0; k < activeCount; k = (k + 1) | 0) {
    const slot = slotBuf[k] | 0;
    const pkgNameId = slab.openPkgNameIds[slot] | 0;
    const pkgFileId = slab.openPkgFileIds[slot] | 0;
    const gitShaId = slab.openGitShaIds[slot] | 0;
    out.push({
      spanId: slab.openSpanIds[slot] ?? 0,
      startRow: slab.openStartRows[slot] | 0,
      traceId: slab.strings.decode(slab.openTraceIdIds[slot] | 0),
      threadId: slab.openThreadIds[slot] ?? 0n,
      parentThreadId: slab.openParentThreadIds[slot] ?? 0n,
      parentSpanId: slab.openParentSpanIds[slot] ?? 0,
      hasParent: slab.openHasParent[slot] !== 0,
      name: slab.strings.decode(slab.openNameIds[slot] | 0),
      startNs: slab.openStartNs[slot] ?? 0n,
      packageName: pkgNameId >= 0 ? slab.strings.decode(pkgNameId) : null,
      packageFile: pkgFileId >= 0 ? slab.strings.decode(pkgFileId) : null,
      gitSha: gitShaId >= 0 ? slab.strings.decode(gitShaId) : null,
      line: slab.openLines[slot] ?? 0,
    });
  }
  return out;
}
