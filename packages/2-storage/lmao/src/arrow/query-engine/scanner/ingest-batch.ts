// Single-RecordBatch streaming span/note row ingestion with zero-Map direct schema attributes.
// Zero `node:*` imports.

import { type ArrowColumnData, type ArrowRecordBatch, getBigIntValue, getNumberValue } from '../../arrow_ipc.js';
import { CORE_COLUMNS, qErr, qOk, type QueryNeed, type QueryResult } from '../types.js';
import {
  bindAttrColumn,
  bindUtf8ColumnReader,
  type BoundAttrColumn,
  classifyEntryTypeFlags,
  type DictStringCache,
  ensureDictStringTable,
  ENTRY_FLAG_END,
  ENTRY_FLAG_ERROR,
  ENTRY_FLAG_FAILED_END,
  ENTRY_FLAG_INFO,
  ENTRY_FLAG_NOTE,
  ENTRY_FLAG_START,
  ENTRY_FLAG_WANT,
  ENTRY_FLAG_WARN,
  findInfoAttrEquals,
  readDictTableEntry,
  renderTemplateMessage,
} from './column-readers.js';
import { createAccum, type MutableSpanAccum, type PendingNote } from './scan-engine.js';
import {
  makeRawSpanKey,
  MAX_DENSE_SPAN_ID,
  MAX_DENSE_THREAD_ORD,
  resolveThreadOrd,
  type ThreadOrdTracker,
  TWO_POW_32,
} from './topology-keys.js';

function readDictIndex(vals: NonNullable<ArrowColumnData['values']>, r: number): number {
  if (vals instanceof Uint8Array || vals instanceof Uint16Array) return vals[r] ?? 0;
  if (vals instanceof Uint32Array) return vals[r] >>> 0;
  if (vals instanceof Int8Array || vals instanceof Int16Array || vals instanceof Int32Array) return vals[r] ?? 0;
  return Number(vals[r]);
}

export function ingestBatch(
  batch: ArrowRecordBatch,
  need: QueryNeed,
  threadTracker: ThreadOrdTracker,
  denseAccums: (MutableSpanAccum | undefined)[][],
  spansByNum: Map<number, MutableSpanAccum>,
  spansByStr: Map<string, MutableSpanAccum>,
  allAccums: MutableSpanAccum[],
  pendingNotes: PendingNote[],
  dictCache: DictStringCache,
  ordinalBase: number,
): QueryResult<void> {
  const numRows = batch.numRows;
  if (numRows === 0) return qOk(undefined);

  const colMap = new Map<string, ArrowColumnData>();
  const boundAttrs: BoundAttrColumn[] = [];
  for (let i = 0; i < batch.columns.length; i += 1) {
    const col = batch.columns[i];
    if (col === undefined) continue;
    const name = col.field.name;
    colMap.set(name, col);
    if (!CORE_COLUMNS.has(name) && col.nullCount < numRows && (need.attributes === null || need.attributes.has(name))) {
      boundAttrs.push(bindAttrColumn(col, dictCache));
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

  const entryIsDict =
    entryCol.field.type.kind === 'dictionary' && entryCol.dictionary !== undefined && entryCol.values !== undefined;
  let entryDictStrings: (string | null)[] | null = null;
  let entryDictFlags: Uint8Array | null = null;
  if (entryIsDict && entryCol.dictionary !== undefined) {
    const d = entryCol.dictionary;
    const dTable = ensureDictStringTable(d, dictCache);
    entryDictStrings = Array.from<string | null>({ length: d.length });
    entryDictFlags = new Uint8Array(d.length);
    for (let i = 0; i < d.length; i += 1) {
      const s = readDictTableEntry(d, dTable, i);
      entryDictStrings[i] = s;
      entryDictFlags[i] = s !== null ? classifyEntryTypeFlags(s, need, wantsInfoAttrs) : 0;
    }
  }
  const entryReader = entryIsDict ? null : bindUtf8ColumnReader(entryCol, dictCache);
  const entryU8 = entryCol.values instanceof Uint8Array ? entryCol.values : null;

  const traceIsDict =
    traceCol.field.type.kind === 'dictionary' && traceCol.dictionary !== undefined && traceCol.values !== undefined;
  const traceDict = traceCol.dictionary;
  const traceDictTable = traceIsDict && traceDict !== undefined ? ensureDictStringTable(traceDict, dictCache) : null;
  const traceU32 = traceCol.values instanceof Uint32Array ? traceCol.values : null;
  let traceDictAllow: Uint8Array | null = null;
  if (traceIsDict && need.traces !== null && traceDict !== undefined && traceDictTable !== null) {
    traceDictAllow = new Uint8Array(traceDict.length);
    for (let i = 0; i < traceDict.length; i += 1) {
      const s = readDictTableEntry(traceDict, traceDictTable, i);
      if (s !== null && need.traces.has(s)) {
        traceDictAllow[i] = 1;
      }
    }
  }
  const traceReader = traceIsDict ? null : bindUtf8ColumnReader(traceCol, dictCache);

  const msgReader = bindUtf8ColumnReader(msgCol, dictCache);
  const pkgReader = pkgCol !== undefined && pkgCol.nullCount < numRows ? bindUtf8ColumnReader(pkgCol, dictCache) : null;

  const entryValidity = entryCol.validity;
  const entryValues = entryCol.values;
  const traceValidity = traceCol.validity;
  const traceValues = traceCol.values;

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
  const ptidFast =
    ptidCol !== undefined && (ptidCol.values instanceof BigUint64Array || ptidCol.values instanceof BigInt64Array)
      ? ptidCol.values
      : null;
  const psidFast =
    psidCol !== undefined && (psidCol.values instanceof Uint32Array || psidCol.values instanceof Int32Array)
      ? psidCol.values
      : null;
  const psidValidity = psidCol?.validity ?? null;
  const ptidValidity = ptidCol?.validity ?? null;

  const boundAttrsLen = boundAttrs.length;

  for (let r = 0; r < numRows; r += 1) {
    let entryType: string | null;
    let ef: number;
    if (entryDictFlags !== null && entryDictStrings !== null && entryValues !== undefined) {
      if (entryValidity !== null && ((entryValidity[r >> 3] ?? 0) & (1 << (r & 7))) === 0) continue;
      const eIdx = entryU8 !== null ? (entryU8[r] ?? -1) : readDictIndex(entryValues, r);
      if (eIdx < 0 || eIdx >= entryDictFlags.length) continue;
      ef = entryDictFlags[eIdx] ?? 0;
      if ((ef & ENTRY_FLAG_WANT) === 0) continue;
      entryType = entryDictStrings[eIdx] ?? null;
      if (entryType === null) continue;
    } else {
      entryType = entryReader !== null ? entryReader.read(r) : null;
      if (entryType === null) continue;
      ef = classifyEntryTypeFlags(entryType, need, wantsInfoAttrs);
      if ((ef & ENTRY_FLAG_WANT) === 0) continue;
    }

    let traceId: string | null;
    if (traceIsDict && traceValues !== undefined && traceDict !== undefined && traceDictTable !== null) {
      if (traceValidity !== null && ((traceValidity[r >> 3] ?? 0) & (1 << (r & 7))) === 0) continue;
      const tIdx = traceU32 !== null ? traceU32[r] >>> 0 : readDictIndex(traceValues, r);
      if (traceDictAllow !== null && (tIdx < 0 || tIdx >= traceDictAllow.length || traceDictAllow[tIdx] === 0)) {
        continue;
      }
      const hit = traceDictTable[tIdx];
      traceId = hit !== undefined ? hit : readDictTableEntry(traceDict, traceDictTable, tIdx);
      if (traceId === null) continue;
    } else {
      traceId = traceReader !== null ? traceReader.read(r) : null;
      if (traceId === null) continue;
      if (need.traces !== null && !need.traces.has(traceId)) continue;
    }

    const tsNs = tsFast !== null ? (tsFast[r] ?? null) : getBigIntValue(tsCol, r);
    const tid = tidFast !== null ? (tidFast[r] ?? null) : getBigIntValue(tidCol, r);
    const sidNum = sidFast !== null ? (sidFast[r] ?? null) : getNumberValue(sidCol, r);
    if (tsNs === null || tid === null || sidNum === null) continue;
    const sid = sidNum >>> 0;
    const ordinal = ordinalBase + r;

    const tOrd = resolveThreadOrd(threadTracker, tid);
    const isDense = tOrd >= 0 && tOrd < MAX_DENSE_THREAD_ORD && sid < MAX_DENSE_SPAN_ID;
    let denseThreadArr: (MutableSpanAccum | undefined)[] | undefined;
    let acc: MutableSpanAccum | undefined;
    let numKey = -1;
    let strRawKey = '';

    if (isDense) {
      denseThreadArr = denseAccums[tOrd];
      if (denseThreadArr === undefined) {
        denseThreadArr = [];
        denseAccums[tOrd] = denseThreadArr;
      }
      acc = denseThreadArr[sid];
    } else if (tOrd >= 0) {
      numKey = tOrd * TWO_POW_32 + sid;
      acc = spansByNum.get(numKey);
    } else {
      strRawKey = makeRawSpanKey(tid, sid);
      acc = spansByStr.get(strRawKey);
    }

    if (acc !== undefined && acc.traceId !== traceId) {
      return qErr(
        'SHARED_SPAN_KEY',
        `span key (${tid}, ${sid}) appears in multiple traces: '${acc.traceId}' and '${traceId}'`,
      );
    }

    if ((ef & ENTRY_FLAG_START) !== 0) {
      const message = msgReader.read(r);
      if (acc === undefined) {
        acc = createAccum(tid, sid, traceId, message ?? '', tsNs, true, ordinal);
        if (isDense && denseThreadArr !== undefined) denseThreadArr[sid] = acc;
        else if (tOrd >= 0) spansByNum.set(numKey, acc);
        else spansByStr.set(strRawKey, acc);
        allAccums.push(acc);
      } else {
        acc.name = message ?? acc.name;
        acc.startNs = tsNs;
        acc.hasStart = true;
        acc.logOrdinal = ordinal;
      }

      if (ptidCol !== undefined && psidCol !== undefined) {
        if (psidFast !== null && ptidFast !== null) {
          if (psidValidity === null || ((psidValidity[r >> 3] ?? 0) & (1 << (r & 7))) !== 0) {
            const ps = psidFast[r] >>> 0;
            if (ps !== 0 && (ptidValidity === null || ((ptidValidity[r >> 3] ?? 0) & (1 << (r & 7))) !== 0)) {
              const pt = ptidFast[r];
              if (pt !== undefined) {
                acc.parentThreadId = pt;
                acc.parentSpanId = ps;
              }
            }
          }
        } else {
          const pt = getBigIntValue(ptidCol, r);
          const ps = getNumberValue(psidCol, r);
          if (ps !== null && ps !== 0 && pt !== null) {
            acc.parentThreadId = pt;
            acc.parentSpanId = ps >>> 0;
          }
        }
      }
      if (pkgReader !== null) {
        const pkg = pkgReader.read(r);
        if (pkg !== null) {
          acc.packageName = pkg;
        }
      }
      for (let c = 0; c < boundAttrsLen; c += 1) {
        const ba = boundAttrs[c];
        if (ba === undefined) continue;
        const v = ba.readFormatted(r);
        if (v !== null) {
          if (acc.attrsObj === null) acc.attrsObj = {};
          acc.attrsObj[ba.name] = [v];
        }
      }
      continue;
    }

    if (acc === undefined) {
      acc = createAccum(tid, sid, traceId, '', tsNs, false, ordinal);
      if (isDense && denseThreadArr !== undefined) denseThreadArr[sid] = acc;
      else if (tOrd >= 0) spansByNum.set(numKey, acc);
      else spansByStr.set(strRawKey, acc);
      allAccums.push(acc);
    }

    for (let c = 0; c < boundAttrsLen; c += 1) {
      const ba = boundAttrs[c];
      if (ba === undefined) continue;
      if (acc.attrsObj === null || acc.attrsObj[ba.name] === undefined) {
        const v = ba.readFormatted(r);
        if (v !== null) {
          if (acc.attrsObj === null) acc.attrsObj = {};
          acc.attrsObj[ba.name] = [v];
        }
      }
    }

    if ((ef & ENTRY_FLAG_END) !== 0) {
      if (acc.endNs === null || tsNs < acc.endNs) {
        acc.endNs = tsNs;
      }
      if (acc.outcome === null) {
        acc.outcome = entryType;
        if ((ef & ENTRY_FLAG_FAILED_END) !== 0) {
          acc.endMessage = msgReader.read(r);
        }
      }
      continue;
    }

    const message = msgReader.read(r);
    if (need.saidRegex !== null && (ef & ENTRY_FLAG_NOTE) !== 0 && message !== null && need.saidRegex.test(message)) {
      pendingNotes.push({
        span: acc,
        timestampNs: tsNs,
        entryType,
        message,
        logOrdinal: ordinal,
      });
    }

    if ((ef & ENTRY_FLAG_ERROR) !== 0 && message !== null && wantErrorNote) {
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
