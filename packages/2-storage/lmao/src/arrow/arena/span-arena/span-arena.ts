// Portable TypeScript flat typed span arena (`lmao-arena` + `ThreadSpanBuffer` semantics).
// Zero `node:*` imports.

import type { Int32 } from '@smoothbricks/aspects';
import {
  advanceWatermarkKernel,
  allocateSpanIdKernel,
  bitmapByteLenKernel,
  ENTRY_SPAN_START,
  META_BATCH_SEQ,
  META_CAPACITY,
  META_FLUSH_WATERMARK,
  META_NEXT_SPAN_ID,
  META_OPEN_COUNT,
  META_ROW_COUNT,
  META_STRING_BYTES,
  META_STRING_COUNT,
  reserveArenaRowKernel,
} from '../../kernels.js';
import { OpenSpanIndex } from '../open-table.js';
import { Utf8StringSlab } from '../string-slab.js';
import {
  type ArenaAttrColumn,
  type ArenaBatchSlice,
  arenaErr,
  arenaOk,
  type ArenaResult,
  assertPositiveBoundedInt,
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
} from '../types.js';
import { compactArenaAfterFlush, listOpenSpansInArena, restateOpenSpansInArena } from './compaction.js';
import { type ArenaSlabView, copyRowAttrs, setAttrAtIndex, writeFreshCoreRow } from './row-ops.js';

export class SpanArena implements ArenaSlabView {
  readonly meta: Int32Array;
  readonly capacity: Int32;
  readonly threadId: bigint;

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
  readonly attrByName: ReadonlyMap<string, number>;
  readonly attrKindTags: Int32Array;
  readonly stringAttrIndices: Int32Array;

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
  readonly openIndex: OpenSpanIndex;
  readonly compactSlotBuf: Int32Array;

  // Generation-coherent 1-slot pointer-identity metadata cache for recurring trace/source fields
  private cachedSlabGen: Int32 = -1;
  private lastTraceIdStr: string | undefined;
  private lastTraceIdIdx: Int32 = -1;
  private lastNameStr: string | undefined;
  private lastNameIdx: Int32 = -1;
  private lastPkgNameStr: string | undefined;
  private lastPkgNameIdx: Int32 = -1;
  private lastPkgFileStr: string | undefined;
  private lastPkgFileIdx: Int32 = -1;
  private lastGitShaStr: string | undefined;
  private lastGitShaIdx: Int32 = -1;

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
    this.cachedSlabGen = this.strings.generation;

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
      attrList.push({
        name: spec.name,
        kind: spec.kind,
        byteWidth: bw,
        valid: new Uint8Array(bmpBytes),
        u32Values: isStr || spec.kind === 'u32' ? new Uint32Array(cap) : undefined,
        f64Values: spec.kind === 'f64' ? new Float64Array(cap) : undefined,
        i64Values: spec.kind === 'i64' || spec.kind === 'timestamp_ns' ? new BigInt64Array(cap) : undefined,
        boolBitmap: spec.kind === 'bool' ? new Uint8Array(bmpBytes) : undefined,
        fixedBytes: spec.kind === 'fixed_binary' ? new Uint8Array(cap * bw) : undefined,
      });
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

  private syncFieldCacheGen(): void {
    const gen = this.strings.generation;
    const cnt = this.strings.count | 0;
    if (this.cachedSlabGen !== gen) {
      this.cachedSlabGen = gen;
      this.lastTraceIdStr = undefined;
      this.lastNameStr = undefined;
      this.lastPkgNameStr = undefined;
      this.lastPkgFileStr = undefined;
      this.lastGitShaStr = undefined;
      return;
    }
    if (this.lastTraceIdIdx >= cnt) this.lastTraceIdStr = undefined;
    if (this.lastNameIdx >= cnt) this.lastNameStr = undefined;
    if (this.lastPkgNameIdx >= cnt) this.lastPkgNameStr = undefined;
    if (this.lastPkgFileIdx >= cnt) this.lastPkgFileStr = undefined;
    if (this.lastGitShaIdx >= cnt) this.lastGitShaStr = undefined;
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
    this.syncFieldCacheGen();

    let traceIdIdx: Int32;
    if (params.traceId === this.lastTraceIdStr) {
      traceIdIdx = this.lastTraceIdIdx;
    } else {
      traceIdIdx = strings.intern(params.traceId);
      if (traceIdIdx < 0) {
        this.meta[META_STRING_BYTES] = strings.byteLen;
        this.meta[META_STRING_COUNT] = strings.count;
        this.openIndex.rollbackUninsertedSlot(openSlot);
        return arenaErr('STRING_SLAB_FULL', 'UTF-8 string slab full while interning trace_id');
      }
      this.lastTraceIdStr = params.traceId;
      this.lastTraceIdIdx = traceIdIdx;
    }

    let nameIdx: Int32;
    if (params.name === this.lastNameStr) {
      nameIdx = this.lastNameIdx;
    } else {
      nameIdx = strings.intern(params.name);
      if (nameIdx < 0) {
        this.meta[META_STRING_BYTES] = strings.byteLen;
        this.meta[META_STRING_COUNT] = strings.count;
        this.openIndex.rollbackUninsertedSlot(openSlot);
        return arenaErr('STRING_SLAB_FULL', 'UTF-8 string slab full while interning span name');
      }
      this.lastNameStr = params.name;
      this.lastNameIdx = nameIdx;
    }

    let pkgNameIdx: Int32 = -1;
    if (params.packageName != null) {
      if (params.packageName === this.lastPkgNameStr) {
        pkgNameIdx = this.lastPkgNameIdx;
      } else {
        pkgNameIdx = strings.intern(params.packageName);
        if (pkgNameIdx >= 0) {
          this.lastPkgNameStr = params.packageName;
          this.lastPkgNameIdx = pkgNameIdx;
        }
      }
    }

    let pkgFileIdx: Int32 = -1;
    if (params.packageFile != null) {
      if (params.packageFile === this.lastPkgFileStr) {
        pkgFileIdx = this.lastPkgFileIdx;
      } else {
        pkgFileIdx = strings.intern(params.packageFile);
        if (pkgFileIdx >= 0) {
          this.lastPkgFileStr = params.packageFile;
          this.lastPkgFileIdx = pkgFileIdx;
        }
      }
    }

    let gitShaIdx: Int32 = -1;
    if (params.gitSha != null) {
      if (params.gitSha === this.lastGitShaStr) {
        gitShaIdx = this.lastGitShaIdx;
      } else {
        gitShaIdx = strings.intern(params.gitSha);
        if (gitShaIdx >= 0) {
          this.lastGitShaStr = params.gitSha;
          this.lastGitShaIdx = gitShaIdx;
        }
      }
    }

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

    writeFreshCoreRow(
      this,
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
    writeFreshCoreRow(
      this,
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
      writeFreshCoreRow(
        this,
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
        copyRowAttrs(this, origStartRow, restatedRow);
      }
    }

    const endRow = reserveArenaRowKernel(this.meta);
    writeFreshCoreRow(
      this,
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
    return setAttrAtIndex(this, row, colIdx, value);
  }

  /** Set a typed schema attribute on a specific row by column name. */
  setAttr(row: number, name: string, value: string | number | bigint | boolean | Uint8Array): ArenaResult<void> {
    const colIdx = this.resolveAttrIndex(name);
    if (colIdx < 0) {
      return arenaErr('UNKNOWN_ATTR', `unknown attribute column '${name}'`);
    }
    return setAttrAtIndex(this, row, colIdx, value);
  }

  /**
   * Restate `span-start` rows for all currently open spans.
   * Atomic on `ARENA_FULL`: pre-checks capacity before appending any row.
   */
  restateOpenSpans(): ArenaResult<number> {
    return restateOpenSpansInArena(this);
  }

  /** Advance the flush-batch watermark cursor and return the flushed row slice `[startRow .. endRow)`. */
  flushBatch(restateOpenNow = false): ArenaResult<ArenaBatchSlice> {
    let restatedOpenCount = 0;
    if (restateOpenNow) {
      const restateRes = restateOpenSpansInArena(this);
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
    return compactArenaAfterFlush(this);
  }

  /** Snapshot currently open spans for inspection/testing. */
  listOpenSpans(): OpenSpanRecord[] {
    return listOpenSpansInArena(this);
  }
}
