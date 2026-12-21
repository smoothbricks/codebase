// Portable TypeScript flat typed span arena (`lmao-arena` + `ThreadSpanBuffer` semantics).
// Zero `node:*` imports.

import type { Int32 } from '@smoothbricks/aspects';
import {
  advanceWatermarkKernel,
  allocateSpanIdKernel,
  bitmapByteLenKernel,
  ENTRY_NONE,
  ENTRY_SPAN_START,
  getValidityBitKernel,
  META_BATCH_SEQ,
  META_CAPACITY,
  META_FLUSH_WATERMARK,
  META_NEXT_SPAN_ID,
  META_OPEN_COUNT,
  META_ROW_COUNT,
  META_STRING_BYTES,
  META_STRING_COUNT,
  reserveArenaRowKernel,
  setValidityBitKernel,
  writeArenaCoreRowKernel,
} from '../kernels.js';
import { OpenSpanIndex } from './open-table.js';
import { Utf8StringSlab } from './string-slab.js';
import {
  type ArenaAttrColumn,
  type ArenaBatchSlice,
  arenaErr,
  arenaOk,
  type ArenaResult,
  assertPositiveBoundedInt,
  ATTR_TAG_BOOL,
  ATTR_TAG_F64,
  ATTR_TAG_I64,
  ATTR_TAG_STRING,
  ATTR_TAG_U32,
  attrKindToTag,
  entryKindToCode,
  generateArenaThreadId,
  MAX_ARENA_CAPACITY,
  MAX_FIXED_BYTE_WIDTH,
  MAX_OPEN_SPANS,
  MAX_STRING_BYTES,
  MAX_STRING_COUNT,
  type OpenSpanRecord,
  type SpanArenaOptions,
  type SpanEntryKind,
  U64_MASK,
} from './types.js';

export class SpanArena {
  readonly meta: Int32Array;
  readonly capacity: Int32;
  readonly threadId: bigint;

  // Core flat columnar slabs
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

  // Interned UTF-8 string slab
  readonly strings: Utf8StringSlab;

  // Typed schema attribute columns
  readonly attrColumns: readonly ArenaAttrColumn[];
  readonly attrByName: ReadonlyMap<string, number>;
  private readonly attrKindTags: Int32Array;
  private readonly stringAttrIndices: Int32Array;

  // Open-span flat table + O(1) index & reusable compaction slot scratch
  readonly maxOpenSpans: Int32;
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
  private readonly openIndex: OpenSpanIndex;
  private readonly compactSlotBuf: Int32Array;

  constructor(options: SpanArenaOptions = {}) {
    const cap = assertPositiveBoundedInt('capacity', options.capacity ?? 4096, MAX_ARENA_CAPACITY);
    const maxOpen = assertPositiveBoundedInt('maxOpenSpans', options.maxOpenSpans ?? 1024, MAX_OPEN_SPANS);
    const stringBytes = assertPositiveBoundedInt('stringBytes', options.stringBytes ?? 262_144, MAX_STRING_BYTES);
    const maxStrings = assertPositiveBoundedInt('maxStrings', options.maxStrings ?? 8192, MAX_STRING_COUNT);
    if (options.threadId !== undefined && (options.threadId <= 0n || options.threadId > U64_MASK)) {
      throw new RangeError(`threadId must be a non-zero uint64, got ${options.threadId.toString()}`);
    }
    const bmpBytes = bitmapByteLenKernel(cap);
    this.capacity = cap;
    this.threadId = options.threadId ?? generateArenaThreadId();

    this.meta = new Int32Array(8);
    this.meta[META_ROW_COUNT] = 0;
    this.meta[META_CAPACITY] = cap;
    this.meta[META_NEXT_SPAN_ID] = 1;
    this.meta[META_FLUSH_WATERMARK] = 0;
    this.meta[META_STRING_BYTES] = 0;
    this.meta[META_STRING_COUNT] = 0;
    this.meta[META_OPEN_COUNT] = 0;
    this.meta[META_BATCH_SEQ] = 0;

    this.timestamps = new BigInt64Array(cap);
    this.traceIdIds = new Uint32Array(cap);
    this.threadIds = new BigUint64Array(cap);
    this.spanIds = new Uint32Array(cap);
    this.parentThreadIds = new BigUint64Array(cap);
    this.parentSpanIds = new Uint32Array(cap);
    this.parentValid = new Uint8Array(bmpBytes);
    this.entryTypes = new Uint8Array(cap);
    this.packageNameIds = new Uint32Array(cap);
    this.packageNameValid = new Uint8Array(bmpBytes);
    this.packageFileIds = new Uint32Array(cap);
    this.packageFileValid = new Uint8Array(bmpBytes);
    this.gitShaIds = new Uint32Array(cap);
    this.gitShaValid = new Uint8Array(bmpBytes);
    this.messageIds = new Uint32Array(cap);
    this.messageValid = new Uint8Array(bmpBytes);
    this.lines = new Uint32Array(cap);

    this.strings = new Utf8StringSlab(stringBytes, maxStrings);

    const attrList: ArenaAttrColumn[] = [];
    const attrMap = new Map<string, number>();
    const strIndices: number[] = [];
    for (const spec of options.attributes ?? []) {
      const idx = attrList.length;
      const bw =
        spec.kind === 'fixed_binary'
          ? assertPositiveBoundedInt(`attribute '${spec.name}' byteWidth`, spec.byteWidth ?? 8, MAX_FIXED_BYTE_WIDTH)
          : (spec.byteWidth ?? 8);
      if (spec.kind === 'fixed_binary' && cap * bw > 0x7fff_ffff) {
        throw new RangeError(`attribute '${spec.name}' buffer size (${cap} * ${bw}) exceeds Int32 limit`);
      }
      const isStr = spec.kind === 'utf8' || spec.kind === 'dict_u32';
      if (isStr) strIndices.push(idx);
      const col: ArenaAttrColumn = {
        name: spec.name,
        kind: spec.kind,
        byteWidth: bw,
        valid: new Uint8Array(bmpBytes),
        u32Values: isStr || spec.kind === 'u32' ? new Uint32Array(cap) : undefined,
        f64Values: spec.kind === 'f64' ? new Float64Array(cap) : undefined,
        i64Values: spec.kind === 'i64' || spec.kind === 'timestamp_ns' ? new BigInt64Array(cap) : undefined,
        boolBitmap: spec.kind === 'bool' ? new Uint8Array(bmpBytes) : undefined,
        fixedBytes: spec.kind === 'fixed_binary' ? new Uint8Array(cap * bw) : undefined,
      };
      attrList.push(col);
      attrMap.set(spec.name, idx);
    }
    this.attrColumns = attrList;
    this.attrByName = attrMap;
    this.attrKindTags = new Int32Array(attrList.length);
    for (let i = 0; i < attrList.length; i += 1) {
      const c = attrList[i];
      if (c !== undefined) this.attrKindTags[i] = attrKindToTag(c.kind);
    }
    this.stringAttrIndices = Int32Array.from(strIndices);

    this.maxOpenSpans = maxOpen;
    this.openActive = new Uint8Array(maxOpen);
    this.openSpanIds = new Uint32Array(maxOpen);
    this.openStartRows = new Int32Array(maxOpen);
    this.openStartBatchSeq = new Int32Array(maxOpen);
    this.openTraceIdIds = new Uint32Array(maxOpen);
    this.openThreadIds = new BigUint64Array(maxOpen);
    this.openParentThreadIds = new BigUint64Array(maxOpen);
    this.openParentSpanIds = new Uint32Array(maxOpen);
    this.openHasParent = new Uint8Array(maxOpen);
    this.openNameIds = new Uint32Array(maxOpen);
    this.openStartNs = new BigInt64Array(maxOpen);
    this.openPkgNameIds = new Int32Array(maxOpen);
    this.openPkgFileIds = new Int32Array(maxOpen);
    this.openGitShaIds = new Int32Array(maxOpen);
    this.openLines = new Uint32Array(maxOpen);
    this.openIndex = new OpenSpanIndex(maxOpen);
    this.compactSlotBuf = new Int32Array(maxOpen);
  }

  get rowCount(): number {
    return this.meta[META_ROW_COUNT] | 0;
  }

  get flushWatermark(): number {
    return this.meta[META_FLUSH_WATERMARK] | 0;
  }

  get unflushedRowCount(): number {
    return ((this.meta[META_ROW_COUNT] | 0) - (this.meta[META_FLUSH_WATERMARK] | 0)) | 0;
  }

  get batchSeq(): number {
    return this.meta[META_BATCH_SEQ] | 0;
  }

  get openSpanCount(): number {
    return this.meta[META_OPEN_COUNT] | 0;
  }

  internString(value: string): Int32 {
    const id = this.strings.intern(value);
    this.meta[META_STRING_BYTES] = this.strings.byteLen;
    this.meta[META_STRING_COUNT] = this.strings.count;
    return id;
  }

  /** Resolve a configured attribute column name to its dense column index (`>= 0`), or `-1` if absent. */
  resolveAttrIndex(name: string): Int32 {
    const idx = this.attrByName.get(name);
    return idx === undefined ? -1 : idx | 0;
  }

  private clearSingleBitmapRange(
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

  private clearBitmapsRange(fromRow: Int32, toRow: Int32): void {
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
    this.clearSingleBitmapRange(this.parentValid, startByte, startBit, lowKeepMask, fillStart, fillEnd);
    this.clearSingleBitmapRange(this.packageNameValid, startByte, startBit, lowKeepMask, fillStart, fillEnd);
    this.clearSingleBitmapRange(this.packageFileValid, startByte, startBit, lowKeepMask, fillStart, fillEnd);
    this.clearSingleBitmapRange(this.gitShaValid, startByte, startBit, lowKeepMask, fillStart, fillEnd);
    this.clearSingleBitmapRange(this.messageValid, startByte, startBit, lowKeepMask, fillStart, fillEnd);
    const cols = this.attrColumns;
    for (let i = 0; i < cols.length; i = (i + 1) | 0) {
      const col = cols[i];
      if (col !== undefined) {
        this.clearSingleBitmapRange(col.valid, startByte, startBit, lowKeepMask, fillStart, fillEnd);
      }
    }
  }

  private writeFreshCoreRow(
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
    this.timestamps[r] = timestampNs;
    this.traceIdIds[r] = traceIdIdx >>> 0;
    this.threadIds[r] = threadId;
    this.spanIds[r] = spanId >>> 0;
    this.entryTypes[r] = (entryType | 0) & 0xff;
    this.lines[r] = line >>> 0;
    if ((hasParent | 0) !== 0) {
      this.parentThreadIds[r] = parentThreadId;
      this.parentSpanIds[r] = parentSpanId >>> 0;
      this.parentValid[byteIdx] = this.parentValid[byteIdx] | 0 | bit;
    } else {
      this.parentThreadIds[r] = 0n;
      this.parentSpanIds[r] = 0;
    }
    if ((pkgNameIdx | 0) >= 0) {
      this.packageNameIds[r] = pkgNameIdx >>> 0;
      this.packageNameValid[byteIdx] = this.packageNameValid[byteIdx] | 0 | bit;
    } else {
      this.packageNameIds[r] = 0;
    }
    if ((pkgFileIdx | 0) >= 0) {
      this.packageFileIds[r] = pkgFileIdx >>> 0;
      this.packageFileValid[byteIdx] = this.packageFileValid[byteIdx] | 0 | bit;
    } else {
      this.packageFileIds[r] = 0;
    }
    if ((gitShaIdx | 0) >= 0) {
      this.gitShaIds[r] = gitShaIdx >>> 0;
      this.gitShaValid[byteIdx] = this.gitShaValid[byteIdx] | 0 | bit;
    } else {
      this.gitShaIds[r] = 0;
    }
    if ((msgIdx | 0) >= 0) {
      this.messageIds[r] = msgIdx >>> 0;
      this.messageValid[byteIdx] = this.messageValid[byteIdx] | 0 | bit;
    } else {
      this.messageIds[r] = 0;
    }
  }

  private copyRowAttrs(srcRow: Int32, dstRow: Int32): void {
    const cols = this.attrColumns;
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

  /**
   * Open a new span: allocates a span ID, writes its `span-start` row into the flat slab,
   * and registers it in the O(1) open-span table. Returns `{ spanId, row }`.
   */
  openSpan(params: {
    readonly traceId: string;
    readonly name: string;
    readonly timestampNs: bigint;
    readonly threadId?: bigint;
    readonly parentThreadId?: bigint | null;
    readonly parentSpanId?: number | null;
    readonly packageName?: string | null;
    readonly packageFile?: string | null;
    readonly gitSha?: string | null;
    readonly line?: number;
  }): ArenaResult<{ readonly spanId: number; readonly row: number }> {
    const openSlot = this.openIndex.allocSlot();
    if (openSlot < 0) {
      return arenaErr('OPEN_TABLE_FULL', `open span table full (max ${this.maxOpenSpans})`);
    }
    const strings = this.strings;
    const traceIdIdx = strings.intern(params.traceId);
    if (traceIdIdx < 0) {
      this.meta[META_STRING_BYTES] = strings.byteLen;
      this.meta[META_STRING_COUNT] = strings.count;
      this.openIndex.rollbackUninsertedSlot(openSlot);
      return arenaErr('STRING_SLAB_FULL', 'UTF-8 string slab full while interning trace_id');
    }
    const nameIdx = strings.intern(params.name);
    if (nameIdx < 0) {
      this.meta[META_STRING_BYTES] = strings.byteLen;
      this.meta[META_STRING_COUNT] = strings.count;
      this.openIndex.rollbackUninsertedSlot(openSlot);
      return arenaErr('STRING_SLAB_FULL', 'UTF-8 string slab full while interning span name');
    }
    const pkgNameIdx = params.packageName != null ? strings.intern(params.packageName) : -1;
    const pkgFileIdx = params.packageFile != null ? strings.intern(params.packageFile) : -1;
    const gitShaIdx = params.gitSha != null ? strings.intern(params.gitSha) : -1;
    this.meta[META_STRING_BYTES] = strings.byteLen;
    this.meta[META_STRING_COUNT] = strings.count;
    if (
      (params.packageName != null && pkgNameIdx < 0) ||
      (params.packageFile != null && pkgFileIdx < 0) ||
      (params.gitSha != null && gitShaIdx < 0)
    ) {
      this.openIndex.rollbackUninsertedSlot(openSlot);
      return arenaErr('STRING_SLAB_FULL', 'UTF-8 string slab full while interning source metadata');
    }

    const nextSpanIdPreview = this.meta[META_NEXT_SPAN_ID] | 0;
    if (nextSpanIdPreview <= 0 || nextSpanIdPreview >= 0x7fff_ffff) {
      this.openIndex.rollbackUninsertedSlot(openSlot);
      return arenaErr('SPAN_ID_EXHAUSTED', 'thread-local span_id counter exhausted');
    }
    const row = reserveArenaRowKernel(this.meta);
    if (row < 0) {
      this.openIndex.rollbackUninsertedSlot(openSlot);
      return arenaErr('ARENA_FULL', `span arena full (capacity ${this.capacity})`);
    }
    const spanId = allocateSpanIdKernel(this.meta);
    if (spanId < 0) {
      this.meta[META_ROW_COUNT] = row;
      this.openIndex.rollbackUninsertedSlot(openSlot);
      return arenaErr('SPAN_ID_EXHAUSTED', 'thread-local span_id counter exhausted');
    }
    const tid = params.threadId ?? this.threadId;
    const hasParent = params.parentSpanId != null && params.parentSpanId !== 0 ? 1 : 0;
    const ptid = hasParent !== 0 ? (params.parentThreadId ?? tid) : 0n;
    const psid = hasParent !== 0 ? (params.parentSpanId ?? 0) | 0 : 0;
    const line = (params.line ?? 0) | 0;

    this.writeFreshCoreRow(
      row,
      params.timestampNs,
      traceIdIdx,
      tid,
      spanId,
      ptid,
      psid,
      hasParent,
      ENTRY_SPAN_START,
      pkgNameIdx,
      pkgFileIdx,
      gitShaIdx,
      nameIdx,
      line,
    );

    this.openActive[openSlot] = 1;
    this.openSpanIds[openSlot] = spanId;
    this.openStartRows[openSlot] = row;
    this.openStartBatchSeq[openSlot] = this.meta[META_BATCH_SEQ] | 0;
    this.openTraceIdIds[openSlot] = traceIdIdx;
    this.openThreadIds[openSlot] = tid;
    this.openParentThreadIds[openSlot] = ptid;
    this.openParentSpanIds[openSlot] = psid;
    this.openHasParent[openSlot] = hasParent;
    this.openNameIds[openSlot] = nameIdx;
    this.openStartNs[openSlot] = params.timestampNs;
    this.openPkgNameIds[openSlot] = pkgNameIdx;
    this.openPkgFileIds[openSlot] = pkgFileIdx;
    this.openGitShaIds[openSlot] = gitShaIdx;
    this.openLines[openSlot] = line;
    this.openIndex.insert(spanId, openSlot);
    this.meta[META_OPEN_COUNT] = ((this.meta[META_OPEN_COUNT] | 0) + 1) | 0;

    return arenaOk({ spanId, row });
  }

  /**
   * Append a log/note row (`info`, `warn`, `error`, `trace`, `debug`, etc.) to an open span.
   */
  appendRow(params: {
    readonly spanId: number;
    readonly kind: Exclude<SpanEntryKind, 'span-start' | 'span-ok' | 'span-err' | 'span-exception'>;
    readonly timestampNs: bigint;
    readonly message?: string | null;
    readonly line?: number;
  }): ArenaResult<number> {
    const sid = params.spanId | 0;
    const slot = this.openIndex.find(sid);
    if (slot < 0) {
      return arenaErr('UNKNOWN_SPAN', `span ${params.spanId} is not open`);
    }
    const msgIdx = params.message != null ? this.internString(params.message) : -1;
    if (params.message != null && msgIdx < 0) {
      return arenaErr('STRING_SLAB_FULL', 'UTF-8 string slab full while interning message');
    }
    const row = reserveArenaRowKernel(this.meta);
    if (row < 0) {
      return arenaErr('ARENA_FULL', `span arena full (capacity ${this.capacity})`);
    }
    this.writeFreshCoreRow(
      row,
      params.timestampNs,
      this.openTraceIdIds[slot] | 0,
      this.openThreadIds[slot] ?? 0n,
      sid,
      this.openParentThreadIds[slot] ?? 0n,
      this.openParentSpanIds[slot] | 0,
      this.openHasParent[slot] | 0,
      entryKindToCode(params.kind),
      this.openPkgNameIds[slot] | 0,
      this.openPkgFileIds[slot] | 0,
      this.openGitShaIds[slot] | 0,
      msgIdx,
      (params.line ?? this.openLines[slot] ?? 0) | 0,
    );
    return arenaOk(row);
  }

  /**
   * Finish an open span (`span-ok`, `span-err`, or `span-exception`).
   */
  finishSpan(params: {
    readonly spanId: number;
    readonly outcome: 'span-ok' | 'span-err' | 'span-exception';
    readonly timestampNs: bigint;
    readonly message?: string | null;
    readonly restateStart?: boolean;
  }): ArenaResult<number> {
    const sid = params.spanId | 0;
    const slot = this.openIndex.find(sid);
    if (slot < 0) {
      return arenaErr('UNKNOWN_SPAN', `span ${params.spanId} is not open`);
    }
    const currentSeq = this.meta[META_BATCH_SEQ] | 0;
    const needRestate = params.restateStart ?? (this.openStartBatchSeq[slot] | 0) < currentSeq;
    const rowsNeeded = needRestate ? 2 : 1;
    if ((this.meta[META_ROW_COUNT] | 0) + rowsNeeded > this.capacity) {
      return arenaErr('ARENA_FULL', `span arena full (capacity ${this.capacity})`);
    }

    const msgIdx = params.message != null ? this.internString(params.message) : -1;
    if (params.message != null && msgIdx < 0) {
      return arenaErr('STRING_SLAB_FULL', 'UTF-8 string slab full while interning end message');
    }

    if (needRestate) {
      const restatedRow = reserveArenaRowKernel(this.meta);
      this.writeFreshCoreRow(
        restatedRow,
        this.openStartNs[slot] ?? 0n,
        this.openTraceIdIds[slot] | 0,
        this.openThreadIds[slot] ?? 0n,
        sid,
        this.openParentThreadIds[slot] ?? 0n,
        this.openParentSpanIds[slot] | 0,
        this.openHasParent[slot] | 0,
        ENTRY_SPAN_START,
        this.openPkgNameIds[slot] | 0,
        this.openPkgFileIds[slot] | 0,
        this.openGitShaIds[slot] | 0,
        this.openNameIds[slot] | 0,
        this.openLines[slot] | 0,
      );
      const origStartRow = this.openStartRows[slot] | 0;
      if (origStartRow >= 0 && origStartRow < this.capacity) {
        this.copyRowAttrs(origStartRow, restatedRow);
      }
    }

    const endRow = reserveArenaRowKernel(this.meta);
    this.writeFreshCoreRow(
      endRow,
      params.timestampNs,
      this.openTraceIdIds[slot] | 0,
      this.openThreadIds[slot] ?? 0n,
      sid,
      this.openParentThreadIds[slot] ?? 0n,
      this.openParentSpanIds[slot] | 0,
      this.openHasParent[slot] | 0,
      entryKindToCode(params.outcome),
      this.openPkgNameIds[slot] | 0,
      this.openPkgFileIds[slot] | 0,
      this.openGitShaIds[slot] | 0,
      msgIdx,
      this.openLines[slot] | 0,
    );

    this.openActive[slot] = 0;
    const remOpen = ((this.meta[META_OPEN_COUNT] | 0) - 1) | 0;
    this.meta[META_OPEN_COUNT] = remOpen;
    this.openIndex.removeAndFreeSlot(sid, remOpen);
    return arenaOk(endRow);
  }

  /** Set a typed schema attribute using a pre-resolved column index (`resolveAttrIndex(name)`). */
  setAttrAt(row: number, colIdx: Int32, value: string | number | bigint | boolean | Uint8Array): ArenaResult<void> {
    const idx = colIdx | 0;
    const col = this.attrColumns[idx];
    if (col === undefined) {
      return arenaErr('UNKNOWN_ATTR', `unknown attribute column index ${idx}`);
    }
    const r = row | 0;
    const rc = this.meta[META_ROW_COUNT] | 0;
    if (r < 0 || r >= rc) {
      return arenaErr('ARENA_FULL', `row ${r} out of bounds [0..${rc})`);
    }
    switch (this.attrKindTags[idx] | 0) {
      case ATTR_TAG_STRING: {
        if (typeof value !== 'string') {
          return arenaErr('ATTR_TYPE_MISMATCH', `column '${col.name}' expects string`);
        }
        const id = this.internString(value);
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
        // ATTR_TAG_FIXED_BINARY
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

  /** Set a typed schema attribute on a specific row by column name. */
  setAttr(row: number, name: string, value: string | number | bigint | boolean | Uint8Array): ArenaResult<void> {
    const colIdx = this.resolveAttrIndex(name);
    if (colIdx < 0) {
      return arenaErr('UNKNOWN_ATTR', `unknown attribute column '${name}'`);
    }
    return this.setAttrAt(row, colIdx, value);
  }

  /**
   * Restate `span-start` rows for all currently open spans.
   * Atomic on `ARENA_FULL`: pre-checks capacity before appending any row.
   */
  restateOpenSpans(): ArenaResult<number> {
    const needed = this.meta[META_OPEN_COUNT] | 0;
    if (needed === 0) {
      return arenaOk(0);
    }
    if ((this.meta[META_ROW_COUNT] | 0) + needed > this.capacity) {
      return arenaErr(
        'ARENA_FULL',
        `span arena full while restating ${needed} open span(s) (rows=${this.meta[META_ROW_COUNT] | 0}, capacity=${this.capacity})`,
      );
    }

    let count = 0;
    const currentSeq = this.meta[META_BATCH_SEQ] | 0;
    const scanLimit = this.openIndex.highWater | 0;
    for (let slot = 0; slot < scanLimit; slot = (slot + 1) | 0) {
      if (this.openActive[slot] === 0) {
        continue;
      }
      const row = reserveArenaRowKernel(this.meta);
      if (row < 0) {
        return arenaErr('ARENA_FULL', `span arena full while restating open spans (capacity ${this.capacity})`);
      }
      writeArenaCoreRowKernel(
        row,
        this.timestamps,
        this.traceIdIds,
        this.threadIds,
        this.spanIds,
        this.parentThreadIds,
        this.parentSpanIds,
        this.parentValid,
        this.entryTypes,
        this.packageNameIds,
        this.packageNameValid,
        this.packageFileIds,
        this.packageFileValid,
        this.gitShaIds,
        this.gitShaValid,
        this.messageIds,
        this.messageValid,
        this.lines,
        this.openStartNs[slot] ?? 0n,
        this.openTraceIdIds[slot] | 0,
        this.openThreadIds[slot] ?? 0n,
        this.openSpanIds[slot] | 0,
        this.openParentThreadIds[slot] ?? 0n,
        this.openParentSpanIds[slot] | 0,
        this.openHasParent[slot] | 0,
        ENTRY_SPAN_START,
        this.openPkgNameIds[slot] | 0,
        this.openPkgFileIds[slot] | 0,
        this.openGitShaIds[slot] | 0,
        this.openNameIds[slot] | 0,
        this.openLines[slot] | 0,
      );
      const prevStartRow = this.openStartRows[slot] | 0;
      if (prevStartRow >= 0 && prevStartRow < this.capacity) {
        this.copyRowAttrs(prevStartRow, row);
      }
      this.openStartRows[slot] = row;
      this.openStartBatchSeq[slot] = currentSeq;
      count = (count + 1) | 0;
    }
    return arenaOk(count);
  }

  /** Advance the flush-batch watermark cursor and return the flushed row slice `[startRow .. endRow)`. */
  flushBatch(restateOpenNow = false): ArenaResult<ArenaBatchSlice> {
    let restatedOpenCount = 0;
    if (restateOpenNow) {
      const restateRes = this.restateOpenSpans();
      if (!restateRes.ok) {
        return restateRes;
      }
      restatedOpenCount = restateRes.value;
    }
    const startRow = this.meta[META_FLUSH_WATERMARK] | 0;
    const rowCount = advanceWatermarkKernel(this.meta);
    const endRow = (startRow + rowCount) | 0;
    return arenaOk({
      startRow,
      endRow,
      rowCount,
      batchSeq: this.meta[META_BATCH_SEQ] | 0,
      restatedOpenCount,
    });
  }

  /**
   * Compact/reclaim flushed rows and unreferenced interned strings in place (flush phase),
   * preserving surviving open spans' start rows and attributes at the head of the slab.
   */
  compactAfterFlush(): ArenaResult<number> {
    const prevRowCount = this.meta[META_ROW_COUNT] | 0;
    const flushWm = this.meta[META_FLUSH_WATERMARK] | 0;
    if (flushWm !== prevRowCount) {
      return arenaErr(
        'UNFLUSHED_ROWS',
        `cannot compact arena with ${prevRowCount - flushWm} unflushed row(s) (watermark=${flushWm}, rowCount=${prevRowCount})`,
      );
    }

    const slotBuf = this.compactSlotBuf;
    let savedLen: Int32 = 0;
    const scanLimit = this.openIndex.highWater | 0;
    for (let slot = 0; slot < scanLimit; slot = (slot + 1) | 0) {
      if (this.openActive[slot] !== 0) {
        slotBuf[savedLen] = slot;
        savedLen = (savedLen + 1) | 0;
      }
    }

    // Insertion-sort surviving open slots by ascending source startRow so dstRow (i) <= srcRow (oldRow).
    for (let i = 1; i < savedLen; i = (i + 1) | 0) {
      const curSlot = slotBuf[i] | 0;
      const curRow = this.openStartRows[curSlot] | 0;
      let j = (i - 1) | 0;
      while (j >= 0 && (this.openStartRows[slotBuf[j] | 0] | 0) > curRow) {
        slotBuf[(j + 1) | 0] = slotBuf[j] | 0;
        j = (j - 1) | 0;
      }
      slotBuf[(j + 1) | 0] = curSlot;
    }

    for (let i = 0; i < savedLen; i = (i + 1) | 0) {
      const slot = slotBuf[i] | 0;
      const oldRow = this.openStartRows[slot] | 0;
      if (oldRow !== i && oldRow >= 0 && oldRow < this.capacity) {
        this.copyRowAttrs(oldRow, i);
      }
    }

    if (savedLen === 0) {
      this.strings.reset();
      this.meta[META_STRING_BYTES] = 0;
      this.meta[META_STRING_COUNT] = 0;
    } else {
      const mark = this.strings.beginLiveMark();
      const strColIdx = this.stringAttrIndices;
      for (let i = 0; i < savedLen; i = (i + 1) | 0) {
        const slot = slotBuf[i] | 0;
        mark[this.openTraceIdIds[slot] | 0] = 1;
        mark[this.openNameIds[slot] | 0] = 1;
        const pkgNameId = this.openPkgNameIds[slot] | 0;
        const pkgFileId = this.openPkgFileIds[slot] | 0;
        const gitShaId = this.openGitShaIds[slot] | 0;
        if (pkgNameId >= 0) mark[pkgNameId] = 1;
        if (pkgFileId >= 0) mark[pkgFileId] = 1;
        if (gitShaId >= 0) mark[gitShaId] = 1;
        for (let k = 0; k < strColIdx.length; k = (k + 1) | 0) {
          const col = this.attrColumns[strColIdx[k] | 0];
          if (col?.u32Values !== undefined && getValidityBitKernel(col.valid, i) !== 0) {
            mark[col.u32Values[i] | 0] = 1;
          }
        }
      }

      const remap = this.strings.compactMarkedInPlace();
      this.meta[META_STRING_BYTES] = this.strings.byteLen;
      this.meta[META_STRING_COUNT] = this.strings.count;

      for (let i = 0; i < savedLen; i = (i + 1) | 0) {
        const slot = slotBuf[i] | 0;
        this.openTraceIdIds[slot] = remap[this.openTraceIdIds[slot] | 0] | 0;
        this.openNameIds[slot] = remap[this.openNameIds[slot] | 0] | 0;
        const pkgNameId = this.openPkgNameIds[slot] | 0;
        const pkgFileId = this.openPkgFileIds[slot] | 0;
        const gitShaId = this.openGitShaIds[slot] | 0;
        if (pkgNameId >= 0) this.openPkgNameIds[slot] = remap[pkgNameId] | 0;
        if (pkgFileId >= 0) this.openPkgFileIds[slot] = remap[pkgFileId] | 0;
        if (gitShaId >= 0) this.openGitShaIds[slot] = remap[gitShaId] | 0;
        for (let k = 0; k < strColIdx.length; k = (k + 1) | 0) {
          const col = this.attrColumns[strColIdx[k] | 0];
          if (col?.u32Values !== undefined && getValidityBitKernel(col.valid, i) !== 0) {
            col.u32Values[i] = remap[col.u32Values[i] | 0] | 0;
          }
        }
      }
    }

    const currentSeq = this.meta[META_BATCH_SEQ] | 0;
    for (let i = 0; i < savedLen; i = (i + 1) | 0) {
      const slot = slotBuf[i] | 0;
      writeArenaCoreRowKernel(
        i,
        this.timestamps,
        this.traceIdIds,
        this.threadIds,
        this.spanIds,
        this.parentThreadIds,
        this.parentSpanIds,
        this.parentValid,
        this.entryTypes,
        this.packageNameIds,
        this.packageNameValid,
        this.packageFileIds,
        this.packageFileValid,
        this.gitShaIds,
        this.gitShaValid,
        this.messageIds,
        this.messageValid,
        this.lines,
        this.openStartNs[slot] ?? 0n,
        this.openTraceIdIds[slot] | 0,
        this.openThreadIds[slot] ?? 0n,
        this.openSpanIds[slot] | 0,
        this.openParentThreadIds[slot] ?? 0n,
        this.openParentSpanIds[slot] | 0,
        this.openHasParent[slot] | 0,
        ENTRY_SPAN_START,
        this.openPkgNameIds[slot] | 0,
        this.openPkgFileIds[slot] | 0,
        this.openGitShaIds[slot] | 0,
        this.openNameIds[slot] | 0,
        this.openLines[slot] | 0,
      );
      this.openStartRows[slot] = i;
      this.openStartBatchSeq[slot] = currentSeq;
    }

    if (savedLen < prevRowCount) {
      this.entryTypes.fill(ENTRY_NONE, savedLen, prevRowCount);
      this.clearBitmapsRange(savedLen, prevRowCount);
    }
    this.meta[META_ROW_COUNT] = savedLen;
    this.meta[META_FLUSH_WATERMARK] = 0;
    this.meta[META_OPEN_COUNT] = savedLen;
    return arenaOk(savedLen);
  }

  /** Snapshot currently open spans for inspection/testing. */
  listOpenSpans(): OpenSpanRecord[] {
    const out: OpenSpanRecord[] = [];
    if ((this.meta[META_OPEN_COUNT] | 0) === 0) {
      return out;
    }
    const scanLimit = this.openIndex.highWater | 0;
    for (let slot = 0; slot < scanLimit; slot = (slot + 1) | 0) {
      if (this.openActive[slot] === 0) {
        continue;
      }
      const pkgNameId = this.openPkgNameIds[slot] | 0;
      const pkgFileId = this.openPkgFileIds[slot] | 0;
      const gitShaId = this.openGitShaIds[slot] | 0;
      out.push({
        spanId: this.openSpanIds[slot] ?? 0,
        startRow: this.openStartRows[slot] | 0,
        traceId: this.strings.decode(this.openTraceIdIds[slot] | 0),
        threadId: this.openThreadIds[slot] ?? 0n,
        parentThreadId: this.openParentThreadIds[slot] ?? 0n,
        parentSpanId: this.openParentSpanIds[slot] ?? 0,
        hasParent: this.openHasParent[slot] !== 0,
        name: this.strings.decode(this.openNameIds[slot] | 0),
        startNs: this.openStartNs[slot] ?? 0n,
        packageName: pkgNameId >= 0 ? this.strings.decode(pkgNameId) : null,
        packageFile: pkgFileId >= 0 ? this.strings.decode(pkgFileId) : null,
        gitSha: gitShaId >= 0 ? this.strings.decode(gitShaId) : null,
        line: this.openLines[slot] ?? 0,
      });
    }
    return out;
  }
}
