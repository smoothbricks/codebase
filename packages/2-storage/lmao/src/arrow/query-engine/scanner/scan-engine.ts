// Streaming multi-batch Arrow IPC query scanner coordinator & span/note materializer.
// Zero `node:*` imports.

import { decodeArrowIpcAuto } from '../../arrow_ipc.js';
import {
  CORE_COLUMNS,
  FAILED_ENTRY_TYPES,
  JUDGED_COLUMNS,
  type NamedNoteRow,
  type PairedSpan,
  qErr,
  qOk,
  type QueryNeed,
  type QueryResult,
  readColumnsForNeed,
} from '../types.js';
import type { DictStringCache } from './column-readers.js';
import { ingestBatch } from './ingest-batch.js';
import { createThreadOrdTracker, makeTraceSpanKey } from './topology-keys.js';

const EMPTY_INFO: readonly string[] = [];
const EMPTY_ATTRS: Readonly<Record<string, readonly string[]>> = {};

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
  attrsObj: Record<string, string[]> | null;
  infoAttrs: Map<string, string[]> | null;
  logOrdinal: number;
}

export interface PendingNote {
  readonly span: MutableSpanAccum;
  readonly timestampNs: bigint;
  readonly entryType: string;
  readonly message: string;
  readonly logOrdinal: number;
}

export function createAccum(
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
    attrsObj: null,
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
  const denseAccums: (MutableSpanAccum | undefined)[][] = [];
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
        denseAccums,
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
  let isPairedSorted = true;
  let prevStartNs = -1n;
  let prevOrdinal = -1;

  for (let i = 0; i < allAccums.length; i += 1) {
    const acc = allAccums[i];
    if (acc === undefined || !acc.hasStart) {
      continue;
    }
    if (need.names !== null && !need.names.has(acc.name)) {
      continue;
    }
    const isClosed = acc.outcome !== null;
    if ((isClosed && !need.includeClosed) || (!isClosed && !need.includeOpen)) {
      continue;
    }

    let finalAttrs: Readonly<Record<string, readonly string[]>>;
    if (acc.attrsObj === null && acc.infoAttrs === null) {
      finalAttrs = EMPTY_ATTRS;
    } else if (acc.infoAttrs === null) {
      finalAttrs = acc.attrsObj ?? EMPTY_ATTRS;
    } else {
      const attrs: Record<string, string[]> = acc.attrsObj ?? {};
      for (const [k, vals] of acc.infoAttrs) {
        if (attrs[k] === undefined || !declaredAttrColumns.has(k)) {
          const existing = attrs[k];
          if (existing === undefined) {
            attrs[k] = vals;
          } else {
            for (const v of vals) {
              existing.push(v);
            }
          }
        }
      }
      finalAttrs = attrs;
    }

    let cause: string | null = null;
    if (acc.causes !== null && acc.causes.length > 0) {
      cause = acc.causes.length === 1 ? (acc.causes[0] ?? null) : acc.causes.join(' | ');
    } else if (acc.endMessage !== null && acc.outcome !== null && FAILED_ENTRY_TYPES.has(acc.outcome)) {
      cause = acc.endMessage;
    }
    const warning =
      acc.warnings !== null && acc.warnings.length > 0
        ? acc.warnings.length === 1
          ? (acc.warnings[0] ?? null)
          : acc.warnings.join(' | ')
        : null;
    const durMs = acc.endNs !== null ? Number(acc.endNs - acc.startNs) / 1e6 : null;
    const spanKey = needSpanKeys ? makeTraceSpanKey(acc.traceId, acc.threadId, acc.spanId) : '';

    if (isPairedSorted && paired.length > 0) {
      if (acc.startNs < prevStartNs || (acc.startNs === prevStartNs && acc.logOrdinal < prevOrdinal)) {
        isPairedSorted = false;
      }
    }
    prevStartNs = acc.startNs;
    prevOrdinal = acc.logOrdinal;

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
      info: acc.info ?? EMPTY_INFO,
      attrs: finalAttrs,
      logOrdinal: acc.logOrdinal,
    });
  }

  if (!isPairedSorted) {
    paired.sort((a, b) => {
      if (a.startNs < b.startNs) return -1;
      if (a.startNs > b.startNs) return 1;
      return a.logOrdinal - b.logOrdinal;
    });
  }

  const notes: NamedNoteRow[] = [];
  if (need.saidRegex !== null) {
    let notesSorted = true;
    let prevNoteTs = -1n;
    let prevNoteOrd = -1;
    for (let i = 0; i < pendingNotes.length; i += 1) {
      const pn = pendingNotes[i];
      if (pn === undefined) continue;
      const spanName = pn.span.hasStart ? pn.span.name : '?';
      if (need.names !== null && !need.names.has(spanName)) {
        continue;
      }
      if (notesSorted && notes.length > 0) {
        if (pn.timestampNs < prevNoteTs || (pn.timestampNs === prevNoteTs && pn.logOrdinal < prevNoteOrd)) {
          notesSorted = false;
        }
      }
      prevNoteTs = pn.timestampNs;
      prevNoteOrd = pn.logOrdinal;
      notes.push({
        timestampNs: pn.timestampNs,
        entryType: pn.entryType,
        spanName,
        message: pn.message,
        logOrdinal: pn.logOrdinal,
      });
    }
    if (!notesSorted) {
      notes.sort((a, b) => {
        if (a.timestampNs < b.timestampNs) return -1;
        if (a.timestampNs > b.timestampNs) return 1;
        return a.logOrdinal - b.logOrdinal;
      });
    }
  }

  return qOk({ spans: paired, notes, totalRows });
}
