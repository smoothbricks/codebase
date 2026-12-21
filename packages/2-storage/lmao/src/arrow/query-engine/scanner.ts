import { encodeHexLower } from '@smoothbricks/aspects';
import {
  type ArrowColumnData,
  type ArrowRecordBatch,
  decodeArrowIpcAuto,
  getBigIntValue,
  getBoolValue,
  getFixedBinaryValue,
  getNumberValue,
  getUtf8Value,
  isColumnNull,
} from '../arrow_ipc.js';
import { decodeUtf8Range } from '../ipc/flatbuffers.js';
import { getValidityBitKernel } from '../kernels.js';
import {
  CORE_COLUMNS,
  END_ENTRY_TYPES,
  FAILED_ENTRY_TYPES,
  JUDGED_COLUMNS,
  type NamedNoteRow,
  NOTE_ENTRY_TYPES,
  type PairedSpan,
  qErr,
  qOk,
  type QueryNeed,
  type QueryResult,
  readColumnsForNeed,
} from './types.js';

const TEMPLATE_TOKEN_RE = /\{\{|\}\}|\{([A-Za-z_][A-Za-z0-9_]*)\}/g;

const ENTRY_FLAG_START = 1;
const ENTRY_FLAG_END = 2;
const ENTRY_FLAG_INFO = 4;
const ENTRY_FLAG_WARN = 8;
const ENTRY_FLAG_ERROR = 16;
const ENTRY_FLAG_NOTE = 32;
const ENTRY_FLAG_WANT = 64;

/** Maximum `thread_id` that packs losslessly with a 32-bit `span_id` into a 53-bit safe IEEE-754 integer. */
const MAX_FAST_THREAD_ID = 0x1f_ffffn;
const TWO_POW_32 = 4_294_967_296;

type DictData = NonNullable<ArrowColumnData['dictionary']>;
type DictStringCache = Map<DictData, (string | undefined)[]>;

export interface MutableSpanAccum {
  key: string;
  readonly threadId: bigint;
  readonly spanId: number;
  traceId: string;
  parentThreadId: bigint | null;
  parentSpanId: number | null;
  packageName: string | null;
  name: string;
  startNs: bigint;
  hasStart: boolean;
  endNs: bigint | null;
  outcome: string | null;
  endMessage: string | null;
  causes: string[] | null;
  warnings: string[] | null;
  info: string[] | null;
  /** Schema attributes from start rows (last non-null start row wins per column). */
  startSchemaAttrs: Map<string, string> | null;
  /** Schema attributes from non-start rows (first non-null wins as fallback). */
  otherSchemaAttrs: Map<string, string> | null;
  /** Parsed `key=value` info-row attributes. */
  infoAttrs: Map<string, string[]> | null;
  logOrdinal: number;
}

interface ThreadOrdTracker {
  readonly byId: Map<bigint, number>;
  lastTid: bigint;
  lastOrd: number;
  hasLast: boolean;
}

function createThreadOrdTracker(): ThreadOrdTracker {
  return { byId: new Map(), lastTid: 0n, lastOrd: 0, hasLast: false };
}

function resolveThreadOrd(tracker: ThreadOrdTracker, tid: bigint): number {
  if (tracker.hasLast && tracker.lastTid === tid) {
    return tracker.lastOrd;
  }
  let ord = tracker.byId.get(tid);
  if (ord === undefined) {
    const next = tracker.byId.size;
    if (next > Number(MAX_FAST_THREAD_ID)) {
      return -1;
    }
    ord = next;
    tracker.byId.set(tid, ord);
  }
  tracker.lastTid = tid;
  tracker.lastOrd = ord;
  tracker.hasLast = true;
  return ord;
}

interface PendingNote {
  readonly span: MutableSpanAccum;
  readonly timestampNs: bigint;
  readonly entryType: string;
  readonly message: string;
  readonly logOrdinal: number;
}

function makeRawSpanKey(threadId: bigint, spanId: number): string {
  return `${threadId.toString()}:${spanId}`;
}

export function makeTraceSpanKey(traceId: string, threadId: bigint, spanId: number): string {
  return `${traceId.length}:${traceId}:${threadId.toString()}:${spanId}`;
}

export function hasParentSpan(span: {
  readonly parentThreadId: bigint | null;
  readonly parentSpanId: number | null;
}): boolean {
  return span.parentSpanId !== null && span.parentSpanId !== 0 && span.parentThreadId !== null;
}

export function buildParentIndex(spans: readonly PairedSpan[]): Int32Array {
  const n = spans.length;
  const parentIdx = new Int32Array(n);
  parentIdx.fill(-1);
  if (n === 0) return parentIdx;
  const tracker = createThreadOrdTracker();
  const posByNum = new Map<number, number>();
  let posByStr: Map<string, number> | null = null;
  for (let i = 0; i < n; i += 1) {
    const s = spans[i];
    if (s === undefined) continue;
    const ord = resolveThreadOrd(tracker, s.threadId);
    if (ord >= 0) {
      posByNum.set(ord * TWO_POW_32 + (s.spanId >>> 0), i);
    } else {
      if (posByStr === null) posByStr = new Map();
      posByStr.set(makeTraceSpanKey(s.traceId, s.threadId, s.spanId), i);
    }
  }
  for (let i = 0; i < n; i += 1) {
    const s = spans[i];
    if (s === undefined || s.parentSpanId === null || s.parentSpanId === 0 || s.parentThreadId === null) continue;
    const ord = resolveThreadOrd(tracker, s.parentThreadId);
    let pPos: number | undefined;
    if (ord >= 0) {
      pPos = posByNum.get(ord * TWO_POW_32 + (s.parentSpanId >>> 0));
    } else if (posByStr !== null) {
      pPos = posByStr.get(makeTraceSpanKey(s.traceId, s.parentThreadId, s.parentSpanId));
    }
    if (pPos !== undefined && spans[pPos]?.traceId === s.traceId) {
      parentIdx[i] = pPos;
    }
  }
  return parentIdx;
}

function readDictEntryCached(dict: DictData, idx: number, dictCache: DictStringCache): string | null {
  if (idx < 0 || idx >= dict.length) return null;
  let table = dictCache.get(dict);
  if (table === undefined) {
    table = Array.from<string | undefined>({ length: dict.length });
    dictCache.set(dict, table);
  }
  const hit = table[idx];
  if (hit !== undefined) return hit;
  const decoded = decodeUtf8Range(dict.dataBytes, dict.offsets[idx] ?? 0, dict.offsets[idx + 1] ?? 0);
  table[idx] = decoded;
  return decoded;
}

function getUtf8Cached(col: ArrowColumnData, row: number, dictCache: DictStringCache): string | null {
  if (col.validity !== null && getValidityBitKernel(col.validity, row | 0) === 0) {
    return null;
  }
  if (col.field.type.kind === 'dictionary') {
    const dict = col.dictionary;
    const vals = col.values;
    if (dict === undefined || vals === undefined) return null;
    return readDictEntryCached(dict, Number(vals[row]), dictCache);
  }
  return getUtf8Value(col, row);
}

function formatAttrCellCached(col: ArrowColumnData, row: number, dictCache: DictStringCache): string | null {
  if (isColumnNull(col, row)) {
    return null;
  }
  const kind = col.field.type.kind;
  if (kind === 'dictionary' || kind === 'utf8' || kind === 'large_utf8') {
    return getUtf8Cached(col, row, dictCache);
  }
  if (kind === 'bool') {
    const b = getBoolValue(col, row);
    return b === null ? null : b ? 'true' : 'false';
  }
  if (kind === 'float32' || kind === 'float64') {
    const n = getNumberValue(col, row);
    if (n === null || Number.isNaN(n)) return null;
    return Number.isInteger(n) ? String(Math.trunc(n)) : String(n);
  }
  if (kind === 'int64' || kind === 'uint64' || kind === 'timestamp') {
    const bi = getBigIntValue(col, row);
    return bi === null ? null : bi.toString();
  }
  if (kind === 'fixed_size_binary') {
    const bytes = getFixedBinaryValue(col, row);
    return bytes === null ? null : encodeHexLower(bytes);
  }
  const n = getNumberValue(col, row);
  return n === null ? null : String(n);
}

function renderTemplateMessage(
  template: string,
  row: number,
  colMap: ReadonlyMap<string, ArrowColumnData>,
  dictCache: DictStringCache,
): string {
  if (!template.includes('{') && !template.includes('}')) {
    return template;
  }
  return template.replace(TEMPLATE_TOKEN_RE, (whole: string, name?: string): string => {
    if (name === undefined) {
      return whole[0] ?? '';
    }
    if (CORE_COLUMNS.has(name)) {
      return whole;
    }
    const col = colMap.get(name);
    if (col === undefined) {
      return whole;
    }
    const formatted = formatAttrCellCached(col, row, dictCache);
    return formatted === null ? whole : formatted;
  });
}

function classifyEntryTypeFlags(entryType: string, need: QueryNeed, wantsInfoAttrs: boolean): number {
  let flags = 0;
  if (entryType === 'span-start') flags |= ENTRY_FLAG_START;
  else if (END_ENTRY_TYPES.has(entryType)) flags |= ENTRY_FLAG_END;
  else if (entryType === 'info') flags |= ENTRY_FLAG_INFO | ENTRY_FLAG_NOTE;
  else if (entryType === 'warn') flags |= ENTRY_FLAG_WARN | ENTRY_FLAG_NOTE;
  else if (entryType === 'error') flags |= ENTRY_FLAG_ERROR | ENTRY_FLAG_NOTE;
  else if (NOTE_ENTRY_TYPES.has(entryType)) flags |= ENTRY_FLAG_NOTE;

  if (
    (flags & (ENTRY_FLAG_START | ENTRY_FLAG_END)) !== 0 ||
    need.notes.has(entryType) ||
    ((flags & ENTRY_FLAG_INFO) !== 0 && wantsInfoAttrs)
  ) {
    flags |= ENTRY_FLAG_WANT;
  }
  return flags;
}

/** Fast charCode validator matching `/^([a-z][a-z0-9_]*)=(.*)$/s` without RegExp engine or array allocation. */
function findInfoAttrEquals(msg: string): number {
  const eq = msg.indexOf('=');
  if (eq <= 0) return -1;
  const c0 = msg.charCodeAt(0);
  if (c0 < 97 || c0 > 122) return -1;
  for (let i = 1; i < eq; i += 1) {
    const c = msg.charCodeAt(i);
    const ok = (c >= 97 && c <= 122) || (c >= 48 && c <= 57) || c === 95;
    if (!ok) return -1;
  }
  return eq;
}

function createAccum(
  threadId: bigint,
  spanId: number,
  traceId: string,
  name: string,
  startNs: bigint,
  hasStart: boolean,
  logOrdinal: number,
): MutableSpanAccum {
  return {
    key: '',
    threadId,
    spanId,
    traceId,
    parentThreadId: null,
    parentSpanId: null,
    packageName: null,
    name,
    startNs,
    hasStart,
    endNs: null,
    outcome: null,
    endMessage: null,
    causes: null,
    warnings: null,
    info: null,
    startSchemaAttrs: null,
    otherSchemaAttrs: null,
    infoAttrs: null,
    logOrdinal,
  };
}

export function scanSourcesForNeed(
  sources: readonly Uint8Array[],
  need: QueryNeed,
  needSpanKeys = false,
): QueryResult<{ readonly spans: PairedSpan[]; readonly notes: NamedNoteRow[]; readonly totalRows: number }> {
  const includedColumns = readColumnsForNeed(need);
  const declaredAttrColumns = new Set<string>();
  const threadTracker = createThreadOrdTracker();
  const spansByNum = new Map<number, MutableSpanAccum>();
  const spansByStr = new Map<string, MutableSpanAccum>();
  const allAccums: MutableSpanAccum[] = [];
  const pendingNotes: PendingNote[] = [];
  const dictCache: DictStringCache = new Map();
  let totalRows = 0;

  for (let sIdx = 0; sIdx < sources.length; sIdx += 1) {
    const src = sources[sIdx];
    if (src === undefined || src.byteLength === 0) {
      continue;
    }
    const decoded = decodeArrowIpcAuto(src, includedColumns !== undefined ? { includedColumns } : {});
    if (!decoded.ok) {
      return qErr('IPC_ERROR', `source[${sIdx}]: ${decoded.error.message}`, decoded.error);
    }
    const schemaFieldNames = new Set<string>();
    for (const f of decoded.value.schema.fields) {
      schemaFieldNames.add(f.name);
      if (!CORE_COLUMNS.has(f.name)) {
        declaredAttrColumns.add(f.name);
      }
    }
    const missingSchemaCore: string[] = [];
    for (const req of JUDGED_COLUMNS) {
      if (!schemaFieldNames.has(req)) {
        missingSchemaCore.push(req);
      }
    }
    if (missingSchemaCore.length > 0) {
      return qErr(
        'MISSING_CORE_COLUMN',
        `source[${sIdx}] schema missing required core column(s): ${missingSchemaCore.join(', ')}`,
      );
    }

    for (const batch of decoded.value.batches) {
      const res = ingestBatch(
        batch,
        need,
        threadTracker,
        spansByNum,
        spansByStr,
        allAccums,
        pendingNotes,
        dictCache,
        totalRows,
      );
      if (!res.ok) {
        return res;
      }
      totalRows += batch.numRows;
    }
  }

  const paired: PairedSpan[] = [];
  for (let i = 0; i < allAccums.length; i += 1) {
    const acc = allAccums[i];
    if (acc === undefined || !acc.hasStart) {
      continue;
    }
    if (need.names !== null && !need.names.has(acc.name)) {
      continue;
    }
    const isClosed = acc.outcome !== null;
    if (isClosed && !need.includeClosed) {
      continue;
    }
    if (!isClosed && !need.includeOpen) {
      continue;
    }

    const attrs: Record<string, string[]> = {};
    if (acc.startSchemaAttrs !== null) {
      for (const [k, v] of acc.startSchemaAttrs) {
        attrs[k] = [v];
      }
    }
    if (acc.otherSchemaAttrs !== null) {
      for (const [k, v] of acc.otherSchemaAttrs) {
        if (attrs[k] === undefined) {
          attrs[k] = [v];
        }
      }
    }
    if (acc.infoAttrs !== null) {
      for (const [k, vals] of acc.infoAttrs) {
        if (attrs[k] === undefined || !declaredAttrColumns.has(k)) {
          const existing = attrs[k];
          if (existing === undefined) {
            attrs[k] = [...vals];
          } else {
            for (const v of vals) {
              existing.push(v);
            }
          }
        }
      }
    }

    const failed = acc.outcome !== null && FAILED_ENTRY_TYPES.has(acc.outcome);
    let cause: string | null = acc.causes !== null && acc.causes.length > 0 ? acc.causes.join(' | ') : null;
    if (failed && cause === null && acc.endMessage !== null) {
      cause = acc.endMessage;
    }
    const warning = acc.warnings !== null && acc.warnings.length > 0 ? acc.warnings.join(' | ') : null;
    const durMs = acc.endNs !== null ? Number(acc.endNs - acc.startNs) / 1e6 : null;
    const spanKey = needSpanKeys ? makeTraceSpanKey(acc.traceId, acc.threadId, acc.spanId) : '';

    paired.push({
      key: spanKey,
      threadId: acc.threadId,
      spanId: acc.spanId,
      parentThreadId: acc.parentThreadId,
      parentSpanId: acc.parentSpanId,
      traceId: acc.traceId,
      packageName: acc.packageName,
      name: acc.name,
      startNs: acc.startNs,
      endNs: acc.endNs,
      outcome: acc.outcome,
      durMs,
      cause,
      warning,
      info: acc.info ?? [],
      attrs,
      logOrdinal: acc.logOrdinal,
    });
  }

  paired.sort((a, b) => {
    if (a.startNs < b.startNs) return -1;
    if (a.startNs > b.startNs) return 1;
    return a.logOrdinal - b.logOrdinal;
  });

  const notes: NamedNoteRow[] = [];
  if (need.saidRegex !== null) {
    for (let i = 0; i < pendingNotes.length; i += 1) {
      const pn = pendingNotes[i];
      if (pn === undefined) continue;
      const spanName = pn.span.hasStart ? pn.span.name : '?';
      if (need.names !== null && !need.names.has(spanName)) {
        continue;
      }
      notes.push({
        timestampNs: pn.timestampNs,
        entryType: pn.entryType,
        spanName,
        message: pn.message,
        logOrdinal: pn.logOrdinal,
      });
    }
    notes.sort((a, b) => {
      if (a.timestampNs < b.timestampNs) return -1;
      if (a.timestampNs > b.timestampNs) return 1;
      return a.logOrdinal - b.logOrdinal;
    });
  }

  return qOk({ spans: paired, notes, totalRows });
}

function ingestBatch(
  batch: ArrowRecordBatch,
  need: QueryNeed,
  threadTracker: ThreadOrdTracker,
  spansByNum: Map<number, MutableSpanAccum>,
  spansByStr: Map<string, MutableSpanAccum>,
  allAccums: MutableSpanAccum[],
  pendingNotes: PendingNote[],
  dictCache: DictStringCache,
  ordinalBase: number,
): QueryResult<void> {
  const colMap = new Map<string, ArrowColumnData>();
  const attrCols: ArrowColumnData[] = [];
  for (let i = 0; i < batch.columns.length; i += 1) {
    const col = batch.columns[i];
    if (col === undefined) continue;
    const name = col.field.name;
    colMap.set(name, col);
    if (!CORE_COLUMNS.has(name)) {
      if (need.attributes === null || need.attributes.has(name)) {
        attrCols.push(col);
      }
    }
  }

  const tsCol = colMap.get('timestamp');
  const traceCol = colMap.get('trace_id');
  const tidCol = colMap.get('thread_id');
  const sidCol = colMap.get('span_id');
  const entryCol = colMap.get('entry_type');
  const msgCol = colMap.get('message');
  const ptidCol = colMap.get('parent_thread_id');
  const psidCol = colMap.get('parent_span_id');
  const pkgCol = colMap.get('package_name');

  if (
    tsCol === undefined ||
    traceCol === undefined ||
    tidCol === undefined ||
    sidCol === undefined ||
    entryCol === undefined ||
    msgCol === undefined
  ) {
    const missing: string[] = [];
    if (tsCol === undefined) missing.push('timestamp');
    if (traceCol === undefined) missing.push('trace_id');
    if (tidCol === undefined) missing.push('thread_id');
    if (sidCol === undefined) missing.push('span_id');
    if (entryCol === undefined) missing.push('entry_type');
    if (msgCol === undefined) missing.push('message');
    return qErr('MISSING_CORE_COLUMN', `record batch missing required core column(s): ${missing.join(', ')}`);
  }

  const wantsInfoAttrs = need.attributes === null || need.attributes.size > 0;
  const wantErrorNote = need.notes.has('error');
  const wantWarnNote = need.notes.has('warn');
  const wantInfoNote = need.notes.has('info');

  // Pre-build dictionary flag table for entry_type once per batch
  const entryIsDict =
    entryCol.field.type.kind === 'dictionary' && entryCol.dictionary !== undefined && entryCol.values !== undefined;
  let entryDictStrings: (string | null)[] | null = null;
  let entryDictFlags: Uint8Array | null = null;
  if (entryIsDict && entryCol.dictionary !== undefined) {
    const d = entryCol.dictionary;
    entryDictStrings = Array.from<string | null>({ length: d.length });
    entryDictFlags = new Uint8Array(d.length);
    for (let i = 0; i < d.length; i += 1) {
      const s = readDictEntryCached(d, i, dictCache);
      entryDictStrings[i] = s;
      entryDictFlags[i] = s !== null ? classifyEntryTypeFlags(s, need, wantsInfoAttrs) : 0;
    }
  }

  // Pre-build dictionary filter pushdown for trace_id when need.traces !== null
  const traceIsDict =
    traceCol.field.type.kind === 'dictionary' && traceCol.dictionary !== undefined && traceCol.values !== undefined;
  let traceDictAllow: Uint8Array | null = null;
  if (traceIsDict && need.traces !== null && traceCol.dictionary !== undefined) {
    const d = traceCol.dictionary;
    traceDictAllow = new Uint8Array(d.length);
    for (let i = 0; i < d.length; i += 1) {
      const s = readDictEntryCached(d, i, dictCache);
      if (s !== null && need.traces.has(s)) {
        traceDictAllow[i] = 1;
      }
    }
  }

  const entryValidity = entryCol.validity;
  const entryValues = entryCol.values;
  const traceValidity = traceCol.validity;
  const traceValues = traceCol.values;
  const traceDict = traceCol.dictionary;

  const tsFast =
    tsCol.validity === null && (tsCol.values instanceof BigInt64Array || tsCol.values instanceof BigUint64Array)
      ? tsCol.values
      : null;
  const tidFast =
    tidCol.validity === null && (tidCol.values instanceof BigUint64Array || tidCol.values instanceof BigInt64Array)
      ? tidCol.values
      : null;
  const sidFast =
    sidCol.validity === null && (sidCol.values instanceof Uint32Array || sidCol.values instanceof Int32Array)
      ? sidCol.values
      : null;

  const numRows = batch.numRows;
  for (let r = 0; r < numRows; r += 1) {
    let entryType: string | null;
    let ef: number;
    if (entryDictFlags !== null && entryDictStrings !== null && entryValues !== undefined) {
      if (entryValidity !== null && getValidityBitKernel(entryValidity, r) === 0) continue;
      const eIdx = Number(entryValues[r]);
      if (eIdx < 0 || eIdx >= entryDictFlags.length) continue;
      ef = entryDictFlags[eIdx] ?? 0;
      if ((ef & ENTRY_FLAG_WANT) === 0) continue;
      entryType = entryDictStrings[eIdx] ?? null;
      if (entryType === null) continue;
    } else {
      entryType = getUtf8Cached(entryCol, r, dictCache);
      if (entryType === null) continue;
      ef = classifyEntryTypeFlags(entryType, need, wantsInfoAttrs);
      if ((ef & ENTRY_FLAG_WANT) === 0) continue;
    }

    let traceId: string | null;
    if (traceIsDict && traceValues !== undefined && traceDict !== undefined) {
      if (traceValidity !== null && getValidityBitKernel(traceValidity, r) === 0) continue;
      const tIdx = Number(traceValues[r]);
      if (traceDictAllow !== null) {
        if (tIdx < 0 || tIdx >= traceDictAllow.length || traceDictAllow[tIdx] === 0) continue;
      }
      traceId = readDictEntryCached(traceDict, tIdx, dictCache);
      if (traceId === null) continue;
    } else {
      traceId = getUtf8Cached(traceCol, r, dictCache);
      if (traceId === null) continue;
      if (need.traces !== null && !need.traces.has(traceId)) continue;
    }

    const tsNs = tsFast !== null ? (tsFast[r] ?? null) : getBigIntValue(tsCol, r);
    const tid = tidFast !== null ? (tidFast[r] ?? null) : getBigIntValue(tidCol, r);
    const sidNum = sidFast !== null ? (sidFast[r] ?? null) : getNumberValue(sidCol, r);
    if (tsNs === null || tid === null || sidNum === null) continue;
    const sid = sidNum >>> 0;
    const message = getUtf8Cached(msgCol, r, dictCache);
    const ordinal = ordinalBase + r;

    const tOrd = resolveThreadOrd(threadTracker, tid);
    const useNumKey = tOrd >= 0;
    const numKey = useNumKey ? tOrd * TWO_POW_32 + sid : -1;
    const strRawKey = useNumKey ? '' : makeRawSpanKey(tid, sid);

    let acc = useNumKey ? spansByNum.get(numKey) : spansByStr.get(strRawKey);
    if (acc !== undefined && acc.traceId !== traceId) {
      return qErr(
        'SHARED_SPAN_KEY',
        `span key (${tid}, ${sid}) appears in multiple traces: '${acc.traceId}' and '${traceId}'`,
      );
    }
    const isStart = (ef & ENTRY_FLAG_START) !== 0;

    if (isStart) {
      if (acc === undefined) {
        acc = createAccum(tid, sid, traceId, message ?? '', tsNs, true, ordinal);
        if (useNumKey) spansByNum.set(numKey, acc);
        else spansByStr.set(strRawKey, acc);
        allAccums.push(acc);
      } else {
        acc.name = message ?? acc.name;
        acc.startNs = tsNs;
        acc.hasStart = true;
        acc.logOrdinal = ordinal;
      }

      if (ptidCol !== undefined && psidCol !== undefined) {
        const pt = getBigIntValue(ptidCol, r);
        const ps = getNumberValue(psidCol, r);
        if (ps !== null && ps !== 0 && pt !== null) {
          acc.parentThreadId = pt;
          acc.parentSpanId = ps >>> 0;
        }
      }
      if (pkgCol !== undefined) {
        const pkg = getUtf8Cached(pkgCol, r, dictCache);
        if (pkg !== null) {
          acc.packageName = pkg;
        }
      }
      for (let c = 0; c < attrCols.length; c += 1) {
        const col = attrCols[c];
        if (col === undefined) continue;
        const v = formatAttrCellCached(col, r, dictCache);
        if (v !== null) {
          if (acc.startSchemaAttrs === null) acc.startSchemaAttrs = new Map();
          acc.startSchemaAttrs.set(col.field.name, v);
        }
      }
      continue;
    }

    if (acc === undefined) {
      acc = createAccum(tid, sid, traceId, '', tsNs, false, ordinal);
      if (useNumKey) spansByNum.set(numKey, acc);
      else spansByStr.set(strRawKey, acc);
      allAccums.push(acc);
    }

    if (need.saidRegex !== null && (ef & ENTRY_FLAG_NOTE) !== 0 && message !== null && need.saidRegex.test(message)) {
      pendingNotes.push({
        span: acc,
        timestampNs: tsNs,
        entryType,
        message,
        logOrdinal: ordinal,
      });
    }

    for (let c = 0; c < attrCols.length; c += 1) {
      const col = attrCols[c];
      if (col === undefined) continue;
      if (acc.otherSchemaAttrs === null || !acc.otherSchemaAttrs.has(col.field.name)) {
        const v = formatAttrCellCached(col, r, dictCache);
        if (v !== null) {
          if (acc.otherSchemaAttrs === null) acc.otherSchemaAttrs = new Map();
          acc.otherSchemaAttrs.set(col.field.name, v);
        }
      }
    }

    if ((ef & ENTRY_FLAG_END) !== 0) {
      if (acc.endNs === null || tsNs < acc.endNs) {
        acc.endNs = tsNs;
      }
      if (acc.outcome === null) {
        acc.outcome = entryType;
        acc.endMessage = message;
      }
    } else if ((ef & ENTRY_FLAG_ERROR) !== 0 && message !== null && wantErrorNote) {
      if (acc.causes === null) acc.causes = [];
      acc.causes.push(renderTemplateMessage(message, r, colMap, dictCache));
    } else if ((ef & ENTRY_FLAG_WARN) !== 0 && message !== null && wantWarnNote) {
      if (acc.warnings === null) acc.warnings = [];
      acc.warnings.push(renderTemplateMessage(message, r, colMap, dictCache));
    } else if ((ef & ENTRY_FLAG_INFO) !== 0 && message !== null) {
      if (wantInfoNote) {
        if (acc.info === null) acc.info = [];
        acc.info.push(message);
      }
      if (wantsInfoAttrs) {
        const eq = findInfoAttrEquals(message);
        if (eq > 0) {
          const attrKey = message.slice(0, eq);
          if (need.attributes === null || need.attributes.has(attrKey)) {
            const attrVal = message.slice(eq + 1);
            if (acc.infoAttrs === null) acc.infoAttrs = new Map();
            let list = acc.infoAttrs.get(attrKey);
            if (list === undefined) {
              list = [];
              acc.infoAttrs.set(attrKey, list);
            }
            list.push(attrVal);
          }
        }
      }
    }
  }
  return qOk(undefined);
}
