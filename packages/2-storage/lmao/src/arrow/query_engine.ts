// Portable TypeScript `lmao-q` streaming query engine.
//
// Zero external dependencies, zero `node:*` imports.
// Streams Arrow IPC streams and files batch-by-batch using `Need`-pruned column projection,
// pairs `span-start` with completion rows across arbitrary batch/file boundaries, handles
// restated open-span start rows, and implements all 11 core `lmao-q` verbs:
//   top, attr, notes, recent, last, open, errors, traces, trace, startup, orphans.

import {
  computeMax,
  computeMin,
  computePopcountTotal,
  computeQuantileLinear,
  computeRank,
  computeSeek,
  computeSum,
  encodeHexLower,
  freezeSortedNumericAsc,
  sortNumericAscInPlace,
  toSortedFloat64Asc,
} from '@smoothbricks/aspects';
import {
  type ArrowColumnData,
  type ArrowIpcError,
  type ArrowRecordBatch,
  decodeArrowIpcAuto,
  getBigIntValue,
  getBoolValue,
  getFixedBinaryValue,
  getNumberValue,
  getUtf8Value,
  isColumnNull,
} from './arrow_ipc.js';

// ── Core Column Sets & Constants (aligned with lmao-q) ───────────────────────

export const CORE_COLUMNS: ReadonlySet<string> = new Set([
  'timestamp',
  'trace_id',
  'thread_id',
  'span_id',
  'parent_thread_id',
  'parent_span_id',
  'entry_type',
  'package_name',
  'package_file',
  'git_sha',
  'message',
  'line',
]);

export const JUDGED_COLUMNS: ReadonlySet<string> = new Set([
  'timestamp',
  'trace_id',
  'thread_id',
  'span_id',
  'entry_type',
  'message',
]);

export const END_ENTRY_TYPES: ReadonlySet<string> = new Set(['span-ok', 'span-err', 'span-exception']);
export const FAILED_ENTRY_TYPES: ReadonlySet<string> = new Set(['span-err', 'span-exception']);
export const NOTE_ENTRY_TYPES: ReadonlySet<string> = new Set(['info', 'warn', 'error']);

const ATTRIBUTE_ROW_RE = /^([a-z][a-z0-9_]*)=(.*)$/s;
const TEMPLATE_TOKEN_RE = /\{\{|\}\}|\{([A-Za-z_][A-Za-z0-9_]*)\}/g;

// ── Typed Query Result & Errors ──────────────────────────────────────────────

export type QueryErrorCode =
  | 'IPC_ERROR'
  | 'MISSING_CORE_COLUMN'
  | 'SHARED_SPAN_KEY'
  | 'TRACE_NOT_FOUND'
  | 'AMBIGUOUS_SIGNAL'
  | 'NO_BOOT_ROOT'
  | 'BOOT_NOT_FINISHED'
  | 'INVALID_TIMESTAMP_ORDER'
  | 'INVALID_REGEX'
  | 'INVALID_SINCE';

export interface QueryError {
  readonly code: QueryErrorCode;
  readonly message: string;
  readonly ipcError?: ArrowIpcError;
}

export type QueryResult<T> =
  { readonly ok: true; readonly value: T } | { readonly ok: false; readonly error: QueryError };

function qOk<T>(value: T): QueryResult<T> {
  return { ok: true, value };
}

function qErr<T>(code: QueryErrorCode, message: string, ipcError?: ArrowIpcError): QueryResult<T> {
  return { ok: false, error: ipcError !== undefined ? { code, message, ipcError } : { code, message } };
}

// ── Need Projection Model ────────────────────────────────────────────────────

export interface QueryNeed {
  /** Extra core columns beyond JUDGED (`parent_thread_id`, `parent_span_id`, `package_name`, etc.). */
  readonly extraCore: ReadonlySet<string>;
  /** Only keep rows of these traces (`null` = all traces). */
  readonly traces: ReadonlySet<string> | null;
  /** Only keep spans with these names (`null` = all names). */
  readonly names: ReadonlySet<string> | null;
  /** Attribute columns to read (`null` = all attributes; empty set = none). */
  readonly attributes: ReadonlySet<string> | null;
  /** Note row types to collect (`info`, `warn`, `error`). */
  readonly notes: ReadonlySet<string>;
  /** Regex pattern for `notes` verb (`null` = normal span query). */
  readonly saidRegex: RegExp | null;
  readonly includeOpen: boolean;
  readonly includeClosed: boolean;
}

/**
 * Compute the Arrow column projection set for `need`, or `undefined` when all columns
 * must be decoded (when reading all attributes or when rendering warn/error templates).
 */
export function readColumnsForNeed(need: QueryNeed): ReadonlySet<string> | undefined {
  if (need.attributes === null) {
    return undefined;
  }
  if (need.saidRegex === null && (need.notes.has('warn') || need.notes.has('error'))) {
    return undefined;
  }
  const cols = new Set<string>(JUDGED_COLUMNS);
  for (const c of need.extraCore) {
    cols.add(c);
  }
  for (const a of need.attributes) {
    cols.add(a);
  }
  return cols;
}

// ── Paired Span & Note Data Structures ───────────────────────────────────────

export interface PairedSpan {
  readonly key: string;
  readonly threadId: bigint;
  readonly spanId: number;
  readonly parentThreadId: bigint | null;
  readonly parentSpanId: number | null;
  readonly traceId: string;
  readonly packageName: string | null;
  readonly name: string;
  readonly startNs: bigint;
  readonly endNs: bigint | null;
  readonly outcome: string | null;
  readonly durMs: number | null;
  readonly cause: string | null;
  readonly warning: string | null;
  readonly info: readonly string[];
  readonly attrs: Readonly<Record<string, readonly string[]>>;
  readonly logOrdinal: number;
}

export interface NamedNoteRow {
  readonly timestampNs: bigint;
  readonly entryType: string;
  readonly spanName: string;
  readonly message: string;
  readonly logOrdinal: number;
}

interface MutableSpanAccum {
  readonly key: string;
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
  causes: string[];
  warnings: string[];
  info: string[];
  /** Schema attributes from start rows (last non-null start row wins per column). */
  startSchemaAttrs: Map<string, string>;
  /** Schema attributes from non-start rows (first non-null wins as fallback). */
  otherSchemaAttrs: Map<string, string>;
  /** Parsed `key=value` info-row attributes. */
  infoAttrs: Map<string, string[]>;
  logOrdinal: number;
}

function makeRawSpanKey(threadId: bigint, spanId: number): string {
  return `${threadId.toString()}:${spanId}`;
}

function makeTraceSpanKey(traceId: string, threadId: bigint, spanId: number): string {
  return `${traceId.length}:${traceId}:${threadId.toString()}:${spanId}`;
}

function parentSpanKey(span: {
  readonly traceId: string;
  readonly parentThreadId: bigint | null;
  readonly parentSpanId: number | null;
}): string | null {
  if (span.parentSpanId === null || span.parentSpanId === 0 || span.parentThreadId === null) {
    return null;
  }
  return makeTraceSpanKey(span.traceId, span.parentThreadId, span.parentSpanId);
}

function formatAttrCell(col: ArrowColumnData, row: number): string | null {
  if (isColumnNull(col, row)) {
    return null;
  }
  const kind = col.field.type.kind;
  if (kind === 'utf8' || kind === 'large_utf8' || kind === 'dictionary') {
    return getUtf8Value(col, row);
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

function renderTemplateMessage(template: string, row: number, colMap: ReadonlyMap<string, ArrowColumnData>): string {
  return template.replace(TEMPLATE_TOKEN_RE, (whole: string, name?: string): string => {
    if (name === undefined) {
      return whole[0];
    }
    if (CORE_COLUMNS.has(name)) {
      return whole;
    }
    const col = colMap.get(name);
    if (col === undefined) {
      return whole;
    }
    const formatted = formatAttrCell(col, row);
    return formatted === null ? whole : formatted;
  });
}

// ── Streaming Batch-by-Batch Pairing Engine ──────────────────────────────────

interface PendingNote {
  readonly spanKey: string;
  readonly timestampNs: bigint;
  readonly entryType: string;
  readonly message: string;
  readonly logOrdinal: number;
}

function scanSourcesForNeed(
  sources: readonly Uint8Array[],
  need: QueryNeed,
): QueryResult<{ readonly spans: PairedSpan[]; readonly notes: NamedNoteRow[]; readonly totalRows: number }> {
  const includedColumns = readColumnsForNeed(need);
  const declaredAttrColumns = new Set<string>();
  const spansByKey = new Map<string, MutableSpanAccum>();
  const traceByRawSpanKey = new Map<string, string>();
  const pendingNotes: PendingNote[] = [];
  let totalRows = 0;

  for (let sIdx = 0; sIdx < sources.length; sIdx += 1) {
    const src = sources[sIdx];
    if (src.byteLength === 0) {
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
      const res = ingestBatch(batch, need, spansByKey, traceByRawSpanKey, pendingNotes, totalRows);
      if (!res.ok) {
        return res;
      }
      totalRows += batch.numRows;
    }
  }

  // Finalize paired spans
  const paired: PairedSpan[] = [];
  const nameByKey = new Map<string, string>();
  for (const acc of spansByKey.values()) {
    if (!acc.hasStart) {
      continue;
    }
    nameByKey.set(acc.key, acc.name);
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

    // Merge attributes: startSchemaAttrs -> otherSchemaAttrs -> infoAttrs (column wins over info row)
    const attrs: Record<string, string[]> = {};
    for (const [k, v] of acc.startSchemaAttrs) {
      attrs[k] = [v];
    }
    for (const [k, v] of acc.otherSchemaAttrs) {
      if (attrs[k] === undefined) {
        attrs[k] = [v];
      }
    }
    for (const [k, vals] of acc.infoAttrs) {
      if (attrs[k] === undefined || !declaredAttrColumns.has(k)) {
        if (attrs[k] === undefined) {
          attrs[k] = [...vals];
        } else {
          for (const v of vals) {
            attrs[k].push(v);
          }
        }
      }
    }

    const failed = acc.outcome !== null && FAILED_ENTRY_TYPES.has(acc.outcome);
    let cause: string | null = acc.causes.length > 0 ? acc.causes.join(' | ') : null;
    if (failed && cause === null && acc.endMessage !== null) {
      cause = acc.endMessage;
    }
    const warning = acc.warnings.length > 0 ? acc.warnings.join(' | ') : null;
    const durMs = acc.endNs !== null ? Number(acc.endNs - acc.startNs) / 1e6 : null;

    paired.push({
      key: acc.key,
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
      info: acc.info,
      attrs,
      logOrdinal: acc.logOrdinal,
    });
  }

  paired.sort((a, b) => {
    if (a.startNs < b.startNs) return -1;
    if (a.startNs > b.startNs) return 1;
    return a.logOrdinal - b.logOrdinal;
  });

  // Finalize named notes (for `notes` verb)
  const notes: NamedNoteRow[] = [];
  if (need.saidRegex !== null) {
    for (const pn of pendingNotes) {
      const spanName = nameByKey.get(pn.spanKey) ?? '?';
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
  spansByKey: Map<string, MutableSpanAccum>,
  traceByRawSpanKey: Map<string, string>,
  pendingNotes: PendingNote[],
  ordinalBase: number,
): QueryResult<void> {
  const colMap = new Map<string, ArrowColumnData>();
  const attrCols: ArrowColumnData[] = [];
  for (let i = 0; i < batch.columns.length; i += 1) {
    const col = batch.columns[i];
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

  for (let r = 0; r < batch.numRows; r += 1) {
    const entryType = getUtf8Value(entryCol, r);
    if (entryType === null) continue;

    const isStart = entryType === 'span-start';
    const isEnd = END_ENTRY_TYPES.has(entryType);
    const isNote = NOTE_ENTRY_TYPES.has(entryType);
    const wantRow = isStart || isEnd || need.notes.has(entryType) || (entryType === 'info' && wantsInfoAttrs);
    if (!wantRow) continue;

    const traceId = getUtf8Value(traceCol, r);
    if (traceId === null) continue;
    if (need.traces !== null && !need.traces.has(traceId)) continue;

    const tsNs = getBigIntValue(tsCol, r);
    const tid = getBigIntValue(tidCol, r);
    const sidNum = getNumberValue(sidCol, r);
    if (tsNs === null || tid === null || sidNum === null) continue;
    const sid = sidNum >>> 0;
    const message = getUtf8Value(msgCol, r);
    const ordinal = ordinalBase + r;

    // Enforce global `(thread_id, span_id)` trace uniqueness across ALL row kinds so rows from
    // trace B can never silently merge onto or corrupt trace A's open/closed span.
    const rawKey = makeRawSpanKey(tid, sid);
    const seenTrace = traceByRawSpanKey.get(rawKey);
    if (seenTrace !== undefined && seenTrace !== traceId) {
      return qErr(
        'SHARED_SPAN_KEY',
        `span key (${tid}, ${sid}) appears in multiple traces: '${seenTrace}' and '${traceId}'`,
      );
    }
    if (seenTrace === undefined) {
      traceByRawSpanKey.set(rawKey, traceId);
    }

    // Key span accumulation by `(traceId, threadId, spanId)` for strict cross-trace isolation.
    const key = makeTraceSpanKey(traceId, tid, sid);

    if (need.saidRegex !== null && isNote && message !== null && need.saidRegex.test(message)) {
      pendingNotes.push({
        spanKey: key,
        timestampNs: tsNs,
        entryType,
        message,
        logOrdinal: ordinal,
      });
    }

    let acc = spansByKey.get(key);
    if (isStart) {
      if (acc === undefined) {
        acc = {
          key,
          threadId: tid,
          spanId: sid,
          traceId,
          parentThreadId: null,
          parentSpanId: null,
          packageName: null,
          name: message ?? '',
          startNs: tsNs,
          hasStart: true,
          endNs: null,
          outcome: null,
          endMessage: null,
          causes: [],
          warnings: [],
          info: [],
          startSchemaAttrs: new Map(),
          otherSchemaAttrs: new Map(),
          infoAttrs: new Map(),
          logOrdinal: ordinal,
        };
        spansByKey.set(key, acc);
      } else {
        // Restated start row within the same trace: update latest start metadata & attributes (keep last copy!)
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
        const pkg = getUtf8Value(pkgCol, r);
        if (pkg !== null) {
          acc.packageName = pkg;
        }
      }
      for (let c = 0; c < attrCols.length; c += 1) {
        const col = attrCols[c];
        const v = formatAttrCell(col, r);
        if (v !== null) {
          acc.startSchemaAttrs.set(col.field.name, v);
        }
      }
      continue;
    }

    if (acc === undefined) {
      acc = {
        key,
        threadId: tid,
        spanId: sid,
        traceId,
        parentThreadId: null,
        parentSpanId: null,
        packageName: null,
        name: '',
        startNs: tsNs,
        hasStart: false,
        endNs: null,
        outcome: null,
        endMessage: null,
        causes: [],
        warnings: [],
        info: [],
        startSchemaAttrs: new Map(),
        otherSchemaAttrs: new Map(),
        infoAttrs: new Map(),
        logOrdinal: ordinal,
      };
      spansByKey.set(key, acc);
    }

    for (let c = 0; c < attrCols.length; c += 1) {
      const col = attrCols[c];
      if (!acc.otherSchemaAttrs.has(col.field.name)) {
        const v = formatAttrCell(col, r);
        if (v !== null) {
          acc.otherSchemaAttrs.set(col.field.name, v);
        }
      }
    }

    if (isEnd) {
      if (acc.endNs === null || tsNs < acc.endNs) {
        acc.endNs = tsNs;
      }
      if (acc.outcome === null) {
        acc.outcome = entryType;
        acc.endMessage = message;
      }
    } else if (entryType === 'error' && message !== null && need.notes.has('error')) {
      acc.causes.push(renderTemplateMessage(message, r, colMap));
    } else if (entryType === 'warn' && message !== null && need.notes.has('warn')) {
      acc.warnings.push(renderTemplateMessage(message, r, colMap));
    } else if (entryType === 'info' && message !== null) {
      if (need.notes.has('info')) {
        acc.info.push(message);
      }
      if (wantsInfoAttrs) {
        const match = ATTRIBUTE_ROW_RE.exec(message);
        if (match !== null) {
          const attrKey = match[1];
          const attrVal = match[2];
          if (need.attributes === null || need.attributes.has(attrKey)) {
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

// ── Numeric & Formatting Helpers ─────────────────────────────────────────────

export function fmtDurMs(durMs: number | null): string {
  if (durMs === null || Number.isNaN(durMs)) {
    return 'open';
  }
  return `${durMs.toFixed(1)}ms`;
}

export function fmtTimestampTime(ns: bigint): string {
  const totalMs = Number(ns / 1_000_000n);
  const subUs = Number(((ns % 1_000_000_000n) + 1_000_000_000n) % 1_000_000_000n) / 1000;
  const d = new Date(totalMs);
  const hh = String(d.getUTCHours()).padStart(2, '0');
  const mm = String(d.getUTCMinutes()).padStart(2, '0');
  const ss = String(d.getUTCSeconds()).padStart(2, '0');
  const us = String(Math.floor(subUs)).padStart(6, '0');
  return `${hh}:${mm}:${ss}.${us}`;
}

export function fmtTimestampIso(ns: bigint): string {
  const totalMs = Number(ns / 1_000_000n);
  const d = new Date(totalMs);
  const yyyy = d.getUTCFullYear();
  const mo = String(d.getUTCMonth() + 1).padStart(2, '0');
  const dd = String(d.getUTCDate()).padStart(2, '0');
  return `${yyyy}-${mo}-${dd} ${fmtTimestampTime(ns)}`;
}

/** Parse `--since <N>s|m|h | <ISO>` into epoch milliseconds (`nowMs` injected for pure testability). */
export function parseSinceArg(text: string, nowMs = Date.now()): QueryResult<number> {
  const rel = /^(\d+)([smh])$/.exec(text);
  if (rel !== null) {
    const qty = Number(rel[1]);
    const mult = rel[2] === 's' ? 1000 : rel[2] === 'm' ? 60_000 : 3_600_000;
    return qOk(nowMs - qty * mult);
  }
  const parsed = Date.parse(text);
  if (Number.isNaN(parsed)) {
    return qErr('INVALID_SINCE', `'${text}' is neither <N>s|m|h ago nor an ISO time`);
  }
  return qOk(parsed);
}

// ── 1. `top [N]` ─────────────────────────────────────────────────────────────

export interface TopSpanRow {
  readonly name: string;
  readonly count: number;
  readonly totalMs: number;
  readonly exclusiveMs: number;
  readonly p50Ms: number | null;
  readonly p99Ms: number | null;
  readonly maxMs: number | null;
  readonly cpuMs: number;
  readonly cpuP50Ms: number | null;
  readonly failed: number;
  readonly open: number;
}

function computeExclusiveMs(spans: readonly PairedSpan[]): Map<string, number> {
  const childrenByParent = new Map<string, PairedSpan[]>();
  for (const s of spans) {
    const pk = parentSpanKey(s);
    if (pk !== null) {
      let list = childrenByParent.get(pk);
      if (list === undefined) {
        list = [];
        childrenByParent.set(pk, list);
      }
      list.push(s);
    }
  }
  const result = new Map<string, number>();
  for (const s of spans) {
    if (s.endNs === null || s.durMs === null) continue;
    const kids = childrenByParent.get(s.key);
    if (kids === undefined || kids.length === 0) {
      result.set(s.key, s.durMs);
      continue;
    }
    // Union of clipped child intervals inside [s.startNs, s.endNs]
    const intervals: [bigint, bigint][] = [];
    for (const c of kids) {
      const cStart = c.startNs < s.startNs ? s.startNs : c.startNs;
      const cEndRaw = c.endNs ?? s.endNs;
      const cEnd = cEndRaw > s.endNs ? s.endNs : cEndRaw;
      if (cEnd > cStart) {
        intervals.push([cStart, cEnd]);
      }
    }
    intervals.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
    let coveredNs = 0n;
    let curStart = 0n;
    let curEnd = 0n;
    let hasCur = false;
    for (const [a, b] of intervals) {
      if (!hasCur) {
        curStart = a;
        curEnd = b;
        hasCur = true;
      } else if (a <= curEnd) {
        if (b > curEnd) curEnd = b;
      } else {
        coveredNs += curEnd - curStart;
        curStart = a;
        curEnd = b;
      }
    }
    if (hasCur) {
      coveredNs += curEnd - curStart;
    }
    const selfNs = s.endNs - s.startNs - coveredNs;
    result.set(s.key, Math.max(0, Number(selfNs) / 1e6));
  }
  return result;
}

export function queryTop(sources: readonly Uint8Array[], n = 30, cpuAttrName = 'cpu_us'): QueryResult<TopSpanRow[]> {
  const scan = scanSourcesForNeed(sources, {
    extraCore: new Set(['parent_thread_id', 'parent_span_id']),
    traces: null,
    names: null,
    attributes: new Set([cpuAttrName]),
    notes: new Set(),
    saidRegex: null,
    includeOpen: true,
    includeClosed: true,
  });
  if (!scan.ok) return scan;

  const exclMap = computeExclusiveMs(scan.value.spans);
  const groups = new Map<
    string,
    {
      count: number;
      durs: number[];
      totalMs: number;
      exclusiveMs: number;
      cpus: number[];
      cpuSum: number;
      failed: number;
      open: number;
    }
  >();

  for (const s of scan.value.spans) {
    let g = groups.get(s.name);
    if (g === undefined) {
      g = { count: 0, durs: [], totalMs: 0, exclusiveMs: 0, cpus: [], cpuSum: 0, failed: 0, open: 0 };
      groups.set(s.name, g);
    }
    g.count += 1;
    if (s.durMs !== null) {
      g.durs.push(s.durMs);
      g.totalMs += s.durMs;
      g.exclusiveMs += exclMap.get(s.key) ?? s.durMs;
    }
    const cpuAttr = s.attrs[cpuAttrName];
    if (cpuAttr !== undefined && cpuAttr.length > 0) {
      const cpuUs = Number(cpuAttr[0]);
      if (!Number.isNaN(cpuUs)) {
        g.cpus.push(cpuUs / 1000.0);
        g.cpuSum += cpuUs / 1000.0;
      }
    }
    if (s.outcome === null) {
      g.open += 1;
    } else if (FAILED_ENTRY_TYPES.has(s.outcome)) {
      g.failed += 1;
    }
  }

  const rows: TopSpanRow[] = [];
  for (const [name, g] of groups) {
    const sortedDurs = toSortedFloat64Asc(g.durs);
    const sortedCpus = toSortedFloat64Asc(g.cpus);
    const durCount = sortedDurs.length;
    const cpuCount = sortedCpus.length;
    const quantilePreSorted = (arr: Float64Array, len: number, q: number): number | null => {
      if (len === 0) return null;
      if (len === 1) return arr[0] ?? null;
      const pos = (len - 1) * q;
      const lo = Math.floor(pos);
      const hi = Math.ceil(pos);
      const vLo = arr[lo] ?? 0;
      return lo === hi ? vLo : vLo + ((arr[hi] ?? 0) - vLo) * (pos - lo);
    };
    rows.push({
      name,
      count: g.count,
      totalMs: g.totalMs,
      exclusiveMs: g.exclusiveMs,
      p50Ms: quantilePreSorted(sortedDurs, durCount, 0.5),
      p99Ms: quantilePreSorted(sortedDurs, durCount, 0.99),
      maxMs: durCount > 0 ? (sortedDurs[durCount - 1] ?? null) : null,
      cpuMs: g.cpuSum,
      cpuP50Ms: quantilePreSorted(sortedCpus, cpuCount, 0.5),
      failed: g.failed,
      open: g.open,
    });
  }
  rows.sort((a, b) => b.totalMs - a.totalMs || a.name.localeCompare(b.name));
  return qOk(rows.slice(0, Math.max(0, n)));
}

// ── 2. `attr KEYS [NAME]` ────────────────────────────────────────────────────

export interface AttrGroupRow {
  readonly name: string;
  readonly value: string;
  readonly count: number;
  readonly totalMs: number;
  readonly firstNs: bigint;
  readonly lastNs: bigint;
}

export function queryAttr(
  sources: readonly Uint8Array[],
  keysCsv: string,
  spanName?: string,
): QueryResult<AttrGroupRow[]> {
  const keys = keysCsv.split(',').filter((k) => k.length > 0);
  const scan = scanSourcesForNeed(sources, {
    extraCore: new Set(),
    traces: null,
    names: spanName !== undefined ? new Set([spanName]) : null,
    attributes: new Set(keys),
    notes: new Set(),
    saidRegex: null,
    includeOpen: true,
    includeClosed: true,
  });
  if (!scan.ok) return scan;

  const groups = new Map<
    string,
    { name: string; value: string; count: number; totalMs: number; firstNs: bigint; lastNs: bigint }
  >();
  for (const s of scan.value.spans) {
    let val = '';
    if (keys.length > 1) {
      const parts: string[] = [];
      for (const k of keys) {
        const arr = s.attrs[k];
        if (arr !== undefined && arr.length > 0) {
          parts.push(`${k}=${arr.join(',')}`);
        }
      }
      val = parts.join(' ');
    } else if (keys.length === 1) {
      const arr = s.attrs[keys[0]];
      if (arr !== undefined && arr.length > 0) {
        val = arr.join(', ');
      }
    }
    if (val === '') continue;
    const gk = `${s.name}\0${val}`;
    const existing = groups.get(gk);
    if (existing === undefined) {
      groups.set(gk, {
        name: s.name,
        value: val,
        count: 1,
        totalMs: s.durMs ?? 0,
        firstNs: s.startNs,
        lastNs: s.startNs,
      });
    } else {
      existing.count += 1;
      existing.totalMs += s.durMs ?? 0;
      if (s.startNs < existing.firstNs) existing.firstNs = s.startNs;
      if (s.startNs > existing.lastNs) existing.lastNs = s.startNs;
    }
  }

  const out = [...groups.values()];
  out.sort((a, b) => b.count - a.count || b.totalMs - a.totalMs || a.name.localeCompare(b.name));
  return qOk(out);
}

// ── 3. `notes REGEX [NAME]` (digit-folded & `--raw`) ─────────────────────────

export interface FoldedNoteRow {
  readonly spanName: string;
  readonly entryType: string;
  readonly foldedNote: string;
  readonly count: number;
  readonly firstNs: bigint;
  readonly lastNs: bigint;
}

export interface NotesQueryResult {
  readonly raw: boolean;
  readonly rawRows: readonly NamedNoteRow[];
  readonly foldedRows: readonly FoldedNoteRow[];
}

export function queryNotes(
  sources: readonly Uint8Array[],
  regexPattern: string,
  spanName?: string,
  raw = false,
): QueryResult<NotesQueryResult> {
  let re: RegExp;
  try {
    re = new RegExp(regexPattern);
  } catch (error) {
    return qErr(
      'INVALID_REGEX',
      `invalid regex '${regexPattern}': ${error instanceof Error ? error.message : String(error)}`,
    );
  }

  const scan = scanSourcesForNeed(sources, {
    extraCore: new Set(),
    traces: null,
    names: spanName !== undefined ? new Set([spanName]) : null,
    attributes: new Set(),
    notes: NOTE_ENTRY_TYPES,
    saidRegex: re,
    includeOpen: true,
    includeClosed: true,
  });
  if (!scan.ok) return scan;

  if (raw) {
    return qOk({ raw: true, rawRows: scan.value.notes, foldedRows: [] });
  }

  const groups = new Map<
    string,
    { spanName: string; entryType: string; foldedNote: string; count: number; firstNs: bigint; lastNs: bigint }
  >();
  for (const row of scan.value.notes) {
    const folded = row.message.replace(/\d+/g, 'N').slice(0, 160);
    const gk = `${row.spanName}\0${row.entryType}\0${folded}`;
    const existing = groups.get(gk);
    if (existing === undefined) {
      groups.set(gk, {
        spanName: row.spanName,
        entryType: row.entryType,
        foldedNote: folded,
        count: 1,
        firstNs: row.timestampNs,
        lastNs: row.timestampNs,
      });
    } else {
      existing.count += 1;
      if (row.timestampNs < existing.firstNs) existing.firstNs = row.timestampNs;
      if (row.timestampNs > existing.lastNs) existing.lastNs = row.timestampNs;
    }
  }
  const foldedRows = [...groups.values()];
  foldedRows.sort((a, b) => b.count - a.count || a.spanName.localeCompare(b.spanName));
  return qOk({ raw: false, rawRows: [], foldedRows });
}

// ── 4. `recent [N]` ──────────────────────────────────────────────────────────

export interface RecentSpanRow {
  readonly startNs: bigint;
  readonly durMs: number | null;
  readonly outcome: string | null;
  readonly name: string;
  readonly warning: string;
  readonly traceId: string;
}

export function queryRecent(sources: readonly Uint8Array[], n = 30): QueryResult<RecentSpanRow[]> {
  const scan = scanSourcesForNeed(sources, {
    extraCore: new Set(),
    traces: null,
    names: null,
    attributes: new Set(),
    notes: new Set(['warn']),
    saidRegex: null,
    includeOpen: true,
    includeClosed: true,
  });
  if (!scan.ok) return scan;
  const tail = scan.value.spans.slice(Math.max(0, scan.value.spans.length - Math.max(0, n)));
  return qOk(
    tail.map((s) => ({
      startNs: s.startNs,
      durMs: s.durMs,
      outcome: s.outcome,
      name: s.name,
      warning: s.warning ?? '',
      traceId: s.traceId,
    })),
  );
}

// ── 5. `last [NAME]` ─────────────────────────────────────────────────────────

export interface LastSpanTraceRow {
  readonly lastStartNs: bigint;
  readonly count: number;
  readonly traceId: string;
}

export function queryLast(
  sources: readonly Uint8Array[],
  spanName = 'llm.provider.call',
): QueryResult<LastSpanTraceRow[]> {
  const scan = scanSourcesForNeed(sources, {
    extraCore: new Set(),
    traces: null,
    names: new Set([spanName]),
    attributes: new Set(),
    notes: new Set(),
    saidRegex: null,
    includeOpen: true,
    includeClosed: true,
  });
  if (!scan.ok) return scan;

  const byTrace = new Map<string, { lastStartNs: bigint; count: number }>();
  for (const s of scan.value.spans) {
    const existing = byTrace.get(s.traceId);
    if (existing === undefined) {
      byTrace.set(s.traceId, { lastStartNs: s.startNs, count: 1 });
    } else {
      existing.count += 1;
      if (s.startNs > existing.lastStartNs) {
        existing.lastStartNs = s.startNs;
      }
    }
  }
  const rows: LastSpanTraceRow[] = [];
  for (const [traceId, info] of byTrace) {
    rows.push({ lastStartNs: info.lastStartNs, count: info.count, traceId });
  }
  rows.sort((a, b) =>
    a.lastStartNs < b.lastStartNs ? -1 : a.lastStartNs > b.lastStartNs ? 1 : a.traceId.localeCompare(b.traceId),
  );
  return qOk(rows);
}

// ── 6. `open` ────────────────────────────────────────────────────────────────

export interface OpenSpanSummaryRow {
  readonly threadId: bigint;
  readonly spanId: number;
  readonly startNs: bigint;
  readonly name: string;
  readonly traceId: string;
}

export function queryOpen(sources: readonly Uint8Array[]): QueryResult<OpenSpanSummaryRow[]> {
  const scan = scanSourcesForNeed(sources, {
    extraCore: new Set(),
    traces: null,
    names: null,
    attributes: new Set(),
    notes: new Set(),
    saidRegex: null,
    includeOpen: true,
    includeClosed: false,
  });
  if (!scan.ok) return scan;
  return qOk(
    scan.value.spans.map((s) => ({
      threadId: s.threadId,
      spanId: s.spanId,
      startNs: s.startNs,
      name: s.name,
      traceId: s.traceId,
    })),
  );
}

// ── 7. `errors [N]` ──────────────────────────────────────────────────────────

export interface ErrorSpanRow {
  readonly startNs: bigint;
  readonly durMs: number | null;
  readonly outcome: string;
  readonly name: string;
  readonly target: string;
  readonly ref: string;
  readonly cause: string;
  readonly traceId: string;
}

function failureRef(attrs: Readonly<Record<string, readonly string[]>>, opKeyAttrName: string): string {
  const session = attrs.llm_session?.[0];
  if (session === undefined) {
    return attrs[opKeyAttrName]?.[0] ?? '';
  }
  const turn = attrs.llm_turn?.[0];
  return turn === undefined ? session : `${session} turn ${turn}`;
}

export function queryErrors(
  sources: readonly Uint8Array[],
  n = 30,
  opKeyAttrName = 'op_key',
): QueryResult<ErrorSpanRow[]> {
  const scan = scanSourcesForNeed(sources, {
    extraCore: new Set(),
    traces: null,
    names: null,
    attributes: new Set(['target_name', 'llm_session', 'llm_turn', opKeyAttrName]),
    notes: new Set(['error']),
    saidRegex: null,
    includeOpen: false,
    includeClosed: true,
  });
  if (!scan.ok) return scan;

  const failed = scan.value.spans.filter((s) => s.outcome !== null && FAILED_ENTRY_TYPES.has(s.outcome));
  const tail = failed.slice(Math.max(0, failed.length - Math.max(0, n)));
  return qOk(
    tail.map((s) => ({
      startNs: s.startNs,
      durMs: s.durMs,
      outcome: s.outcome ?? 'span-err',
      name: s.name,
      target: s.attrs.target_name?.[0] ?? '',
      ref: failureRef(s.attrs, opKeyAttrName),
      cause: s.cause ?? '',
      traceId: s.traceId,
    })),
  );
}

// ── 8. `traces [N]` ──────────────────────────────────────────────────────────

export interface TraceSummaryRow {
  readonly traceId: string;
  readonly firstNs: bigint;
  readonly lastNs: bigint | null;
  readonly wallMs: number | null;
  readonly spans: number;
  readonly failed: number;
  readonly open: number;
  readonly root: string;
}

export function queryTraces(sources: readonly Uint8Array[], n = 30): QueryResult<TraceSummaryRow[]> {
  const scan = scanSourcesForNeed(sources, {
    extraCore: new Set(),
    traces: null,
    names: null,
    attributes: new Set(),
    notes: new Set(),
    saidRegex: null,
    includeOpen: true,
    includeClosed: true,
  });
  if (!scan.ok) return scan;

  const byTrace = new Map<
    string,
    { firstNs: bigint; lastNs: bigint | null; spans: number; failed: number; open: number; root: string }
  >();
  for (const s of scan.value.spans) {
    let g = byTrace.get(s.traceId);
    if (g === undefined) {
      g = { firstNs: s.startNs, lastNs: s.endNs, spans: 0, failed: 0, open: 0, root: s.name };
      byTrace.set(s.traceId, g);
    }
    g.spans += 1;
    if (s.startNs < g.firstNs) g.firstNs = s.startNs;
    if (s.endNs !== null && (g.lastNs === null || s.endNs > g.lastNs)) {
      g.lastNs = s.endNs;
    }
    if (s.outcome === null) {
      g.open += 1;
    } else if (FAILED_ENTRY_TYPES.has(s.outcome)) {
      g.failed += 1;
    }
  }

  const rows: TraceSummaryRow[] = [];
  for (const [traceId, g] of byTrace) {
    rows.push({
      traceId,
      firstNs: g.firstNs,
      lastNs: g.lastNs,
      wallMs: g.lastNs !== null ? Number(g.lastNs - g.firstNs) / 1e6 : null,
      spans: g.spans,
      failed: g.failed,
      open: g.open,
      root: g.root,
    });
  }
  rows.sort((a, b) => (a.firstNs < b.firstNs ? -1 : a.firstNs > b.firstNs ? 1 : a.traceId.localeCompare(b.traceId)));
  return qOk(rows.slice(Math.max(0, rows.length - Math.max(0, n))));
}

// ── 9. `trace ID` ────────────────────────────────────────────────────────────

export interface TraceTreeNode {
  readonly span: PairedSpan;
  readonly depth: number;
}

export interface TraceTreeResult {
  readonly resolvedTraceId: string;
  readonly nodes: readonly TraceTreeNode[];
}

export function queryTrace(sources: readonly Uint8Array[], idOrSignal: string): QueryResult<TraceTreeResult> {
  // First pass: direct trace match
  const directScan = scanSourcesForNeed(sources, {
    extraCore: new Set(['parent_thread_id', 'parent_span_id', 'package_name']),
    traces: new Set([idOrSignal]),
    names: null,
    attributes: null,
    notes: NOTE_ENTRY_TYPES,
    saidRegex: null,
    includeOpen: true,
    includeClosed: true,
  });
  if (!directScan.ok) return directScan;

  let resolvedTraceId = idOrSignal;
  let spans = directScan.value.spans;

  if (spans.length === 0) {
    // Fallback: resolve admitted signal ID through `admit` spans' info rows
    const admitScan = scanSourcesForNeed(sources, {
      extraCore: new Set(),
      traces: null,
      names: new Set(['admit']),
      attributes: new Set(),
      notes: new Set(['info']),
      saidRegex: null,
      includeOpen: true,
      includeClosed: true,
    });
    if (!admitScan.ok) return admitScan;
    const matchedTraces = new Set<string>();
    for (const s of admitScan.value.spans) {
      if (s.info.includes(idOrSignal)) {
        matchedTraces.add(s.traceId);
      }
    }
    if (matchedTraces.size === 0) {
      return qErr('TRACE_NOT_FOUND', `no trace id or admitted signal id '${idOrSignal}'`);
    }
    if (matchedTraces.size > 1) {
      return qErr(
        'AMBIGUOUS_SIGNAL',
        `signal id '${idOrSignal}' was admitted in several traces: ${[...matchedTraces].sort().join(', ')}`,
      );
    }
    resolvedTraceId = [...matchedTraces][0];
    const second = scanSourcesForNeed(sources, {
      extraCore: new Set(['parent_thread_id', 'parent_span_id', 'package_name']),
      traces: new Set([resolvedTraceId]),
      names: null,
      attributes: null,
      notes: NOTE_ENTRY_TYPES,
      saidRegex: null,
      includeOpen: true,
      includeClosed: true,
    });
    if (!second.ok) return second;
    spans = second.value.spans;
  }

  const parentMap = new Map<string, string>();
  for (const s of spans) {
    const pk = parentSpanKey(s);
    if (pk !== null) {
      parentMap.set(s.key, pk);
    }
  }

  const nodes: TraceTreeNode[] = spans.map((s) => {
    let level = 0;
    let cur = s.key;
    while (level < 64) {
      const up = parentMap.get(cur);
      if (up === undefined) break;
      cur = up;
      level += 1;
    }
    return { span: s, depth: level };
  });

  return qOk({ resolvedTraceId, nodes });
}

// ── 10. `startup [ID]` ───────────────────────────────────────────────────────

export interface StartupStep {
  readonly name: string;
  readonly level: number;
  readonly startOffsetMs: number;
  readonly durMs: number | null;
  readonly onPathMs: number;
  readonly selfMs: number;
  readonly leaf: boolean;
}

export interface StartupBesideRoot {
  readonly when: 'beside' | 'after-ready';
  readonly startOffsetMs: number;
  readonly durMs: number | null;
  readonly name: string;
}

export interface StartupResult {
  readonly traceId: string;
  readonly readyMs: number;
  readonly steps: readonly StartupStep[];
  readonly untracedMs: number;
  readonly untracedPct: number;
  readonly besideRoots: readonly StartupBesideRoot[];
}

export function queryStartup(sources: readonly Uint8Array[], traceId?: string): QueryResult<StartupResult> {
  let targetTrace = traceId;
  if (targetTrace === undefined) {
    const bootScan = scanSourcesForNeed(sources, {
      extraCore: new Set(['parent_thread_id', 'parent_span_id']),
      traces: null,
      names: new Set(['boot']),
      attributes: new Set(),
      notes: new Set(),
      saidRegex: null,
      includeOpen: true,
      includeClosed: true,
    });
    if (!bootScan.ok) return bootScan;
    const boots = bootScan.value.spans.filter((s) => parentSpanKey(s) === null);
    if (boots.length === 0) {
      return qErr('NO_BOOT_ROOT', 'no `boot` root: a startup view reads a dev session trace');
    }
    targetTrace = boots[boots.length - 1].traceId;
  }

  const traceScan = scanSourcesForNeed(sources, {
    extraCore: new Set(['parent_thread_id', 'parent_span_id']),
    traces: new Set([targetTrace]),
    names: null,
    attributes: new Set(),
    notes: new Set(),
    saidRegex: null,
    includeOpen: true,
    includeClosed: true,
  });
  if (!traceScan.ok) return traceScan;

  const trace = traceScan.value.spans;
  const boots = trace.filter((s) => s.name === 'boot' && parentSpanKey(s) === null);
  if (boots.length === 0) {
    return qErr('NO_BOOT_ROOT', `no \`boot\` root on trace '${targetTrace}'`);
  }
  const root = boots[boots.length - 1];
  if (root.endNs === null) {
    return qErr('BOOT_NOT_FINISHED', 'the boot root never completed: READY was not reached');
  }

  const byKey = new Map<string, PairedSpan>();
  const children = new Map<string, string[]>();
  for (const s of trace) {
    byKey.set(s.key, s);
  }
  for (const s of trace) {
    const pk = parentSpanKey(s);
    if (pk !== null && byKey.has(pk)) {
      let list = children.get(pk);
      if (list === undefined) {
        list = [];
        children.set(pk, list);
      }
      list.push(s.key);
    }
  }

  const toMs = (ns: bigint): number => Number(ns) / 1e6;
  const finish = (s: PairedSpan, bound: number): number => (s.endNs === null ? bound : Math.min(toMs(s.endNs), bound));

  const steps: StartupStep[] = [];
  let untraced = 0;
  const zero = toMs(root.startNs);

  const walk = (key: string, bound: number, level: number): QueryError | null => {
    const span = byKey.get(key);
    if (span === undefined) return null;
    const start = toMs(span.startNs);
    const end = finish(span, bound);
    const chosen: { readonly child: string; readonly clipped: number }[] = [];
    let cursor = end;
    while (true) {
      let bestChild: string | null = null;
      let bestFinish = Number.NEGATIVE_INFINITY;
      for (const childKey of children.get(key) ?? []) {
        const rec = byKey.get(childKey);
        if (rec === undefined) continue;
        const cStart = toMs(rec.startNs);
        if (cStart < start) {
          return {
            code: 'INVALID_TIMESTAMP_ORDER',
            message: `child '${rec.name}' starts before its parent '${span.name}'`,
          };
        }
        const cFin = finish(rec, end);
        if (cStart < cursor && (bestChild === null || cFin > bestFinish)) {
          bestChild = childKey;
          bestFinish = cFin;
        }
      }
      if (bestChild === null) break;
      chosen.push({ child: bestChild, clipped: Math.min(bestFinish, cursor) });
      const chosenSpan = byKey.get(bestChild);
      if (chosenSpan === undefined) break;
      cursor = toMs(chosenSpan.startNs);
    }
    chosen.reverse();
    let own: number;
    if (chosen.length > 0) {
      let gaps = 0;
      let at = start;
      for (const item of chosen) {
        const cSpan = byKey.get(item.child);
        if (cSpan !== undefined) {
          gaps += toMs(cSpan.startNs) - at;
          at = item.clipped;
        }
      }
      own = gaps + (end - at);
      untraced += own;
    } else {
      own = end - start;
    }
    steps.push({
      name: span.name,
      level,
      startOffsetMs: start - zero,
      durMs: span.durMs,
      onPathMs: end - start,
      selfMs: own,
      leaf: chosen.length === 0,
    });
    for (const item of chosen) {
      const err = walk(item.child, item.clipped, level + 1);
      if (err !== null) return err;
    }
    return null;
  };

  const rootEndMs = toMs(root.endNs);
  const walkErr = walk(root.key, rootEndMs, 0);
  if (walkErr !== null) {
    return { ok: false, error: walkErr };
  }
  const readyMs = rootEndMs - zero;
  const untracedPct = readyMs === 0 ? 0 : (100 * untraced) / readyMs;

  const besideRoots: StartupBesideRoot[] = [];
  for (const s of trace) {
    if (parentSpanKey(s) === null && s.key !== root.key) {
      const sMs = toMs(s.startNs);
      besideRoots.push({
        when: sMs >= rootEndMs ? 'after-ready' : 'beside',
        startOffsetMs: sMs - zero,
        durMs: s.durMs,
        name: s.name,
      });
    }
  }

  return qOk({
    traceId: root.traceId,
    readyMs,
    steps,
    untracedMs: untraced,
    untracedPct,
    besideRoots,
  });
}

// ── 11. `orphans [BOOT|all]` ─────────────────────────────────────────────────

interface EntryPointDef {
  readonly name: string;
  readonly why: string;
  readonly admits?: (span: PairedSpan, traceMates: number) => boolean;
}

const ENTRY_POINTS: readonly EntryPointDef[] = [
  { name: 'boot', why: 'dev CLI session root' },
  { name: 'watchdog', why: 'supervisor periodic watchdog tick' },
  { name: 'vault.refresh', why: 'vault sweep timer refresh', admits: (s) => s.attrs.trigger?.[0] === 'sweep' },
  { name: 'ingress.connection', why: 'accepted ingress socket' },
  { name: 'supervisor.admin.connection', why: 'accepted admin socket' },
  { name: 'egress.connection', why: 'accepted egress socket' },
  { name: 'ingress.request', why: 'untraced external HTTP request', admits: (_s, mates) => mates === 0 },
  { name: 'dev.watch.receive', why: 'Nx watcher helper stream event' },
  { name: 'dev.watch.judge', why: 'dev watcher file change event' },
  { name: 'mcp.request', why: 'external MCP or CLI query/tail request' },
  { name: 'send', why: 'external CLI send invocation' },
  { name: 'deploy', why: 'external CLI deploy invocation' },
  { name: 'cli.command', why: 'one-shot CLI command invocation' },
  { name: 'cli.resolve', why: 'CLI supervisor resolution' },
  { name: 'supervisor.session-end', why: 'CLI readiness pipe closed' },
  { name: 'supervisor.signal', why: 'external OS signal to supervisor' },
  { name: 'supervisor.exit', why: 'supervisor process exit' },
  { name: 'supervisor.stop', why: 'external signal stop', admits: (s) => s.attrs.trigger?.[0] === 'signal' },
  { name: 'runtime.boot', why: 'standalone runtime boot', admits: (_s, mates) => mates === 0 },
  { name: 'supervisor.boot', why: 'standalone supervisor boot', admits: (_s, mates) => mates === 0 },
  { name: 'ttsc.emit-health-declaration', why: 'Nx build step' },
  { name: 'ttsc.compile-generation', why: 'Nx compile driver' },
  { name: 'ttsc.build-projects', why: 'test-spawned build child' },
  { name: 'ttsc.build-script', why: 'test-spawned script build child' },
  { name: 'ttsc.build-agent-repro', why: 'manual shell repro build' },
];

const ENTRY_BY_NAME: ReadonlyMap<string, EntryPointDef> = new Map(ENTRY_POINTS.map((e) => [e.name, e]));

export interface OrphanRecord {
  readonly span: PairedSpan;
  readonly traceMates: number;
  readonly candidateParent: PairedSpan | null;
}

export interface OrphansResult {
  readonly windowLabel: string;
  readonly orphans: readonly OrphanRecord[];
  readonly entryPoints: readonly PairedSpan[];
}

export function queryOrphans(sources: readonly Uint8Array[], which?: string): QueryResult<OrphansResult> {
  const scan = scanSourcesForNeed(sources, {
    extraCore: new Set(['parent_thread_id', 'parent_span_id', 'package_name']),
    traces: null,
    names: null,
    attributes: new Set(['trigger']),
    notes: new Set(),
    saidRegex: null,
    includeOpen: true,
    includeClosed: true,
  });
  if (!scan.ok) return scan;

  const spans = scan.value.spans;
  if (spans.length === 0) {
    return qOk({ windowLabel: which ?? 'all', orphans: [], entryPoints: [] });
  }

  let sinceNs: bigint;
  let untilNs: bigint | null = null;
  let windowLabel: string;

  if (which === 'all') {
    sinceNs = spans[0].startNs;
    windowLabel = 'the whole log';
  } else {
    const boots = spans.filter((s) => s.name === 'boot' && parentSpanKey(s) === null);
    if (boots.length === 0) {
      if (which === undefined) {
        return qErr('NO_BOOT_ROOT', 'no `boot` root: name `all` to read the whole log');
      }
      return qErr('NO_BOOT_ROOT', `no \`boot\` root on trace '${which}'`);
    }
    let idx = boots.length - 1;
    if (which !== undefined) {
      idx = boots.findIndex((b) => b.traceId === which);
      if (idx < 0) {
        return qErr('NO_BOOT_ROOT', `no \`boot\` root on trace '${which}'`);
      }
    }
    sinceNs = boots[idx].startNs;
    untilNs = idx + 1 < boots.length ? boots[idx + 1].startNs : null;
    windowLabel = `boot ${boots[idx].traceId}`;
  }

  const posByKey = new Map<string, number>();
  const childrenByPos = new Map<number, number[]>();
  const perTrace = new Map<string, number>();

  for (let i = 0; i < spans.length; i += 1) {
    const s = spans[i];
    posByKey.set(s.key, i);
    perTrace.set(s.traceId, (perTrace.get(s.traceId) ?? 0) + 1);
  }
  for (let i = 0; i < spans.length; i += 1) {
    const pk = parentSpanKey(spans[i]);
    if (pk !== null) {
      const pPos = posByKey.get(pk);
      if (pPos !== undefined) {
        let list = childrenByPos.get(pPos);
        if (list === undefined) {
          list = [];
          childrenByPos.set(pPos, list);
        }
        list.push(i);
      }
    }
  }

  const MAX_NS = (1n << 62n) - 1n;
  const orphans: OrphanRecord[] = [];
  const entryPoints: PairedSpan[] = [];

  for (let i = 0; i < spans.length; i += 1) {
    const s = spans[i];
    if (parentSpanKey(s) !== null) continue;
    if (s.startNs < sinceNs || (untilNs !== null && s.startNs >= untilNs)) continue;

    // Collect own subtree indices
    const subtree = new Set<number>([i]);
    const stack: number[] = [i];
    while (stack.length > 0) {
      const cur = stack.pop();
      if (cur === undefined) break;
      for (const ch of childrenByPos.get(cur) ?? []) {
        if (!subtree.has(ch)) {
          subtree.add(ch);
          stack.push(ch);
        }
      }
    }
    const traceMates = (perTrace.get(s.traceId) ?? 0) - subtree.size;
    const ep = ENTRY_BY_NAME.get(s.name);
    if (ep !== undefined && (ep.admits === undefined || ep.admits(s, traceMates))) {
      entryPoints.push(s);
      continue;
    }

    const sStart = s.startNs;
    const sEnd = s.endNs ?? MAX_NS;
    let bestEnclosing: PairedSpan | null = null;
    let bestOpen: PairedSpan | null = null;

    for (let j = 0; j < spans.length; j += 1) {
      if (subtree.has(j)) continue;
      const cand = spans[j];
      const cStart = cand.startNs;
      const cEnd = cand.endNs ?? MAX_NS;
      if (cStart <= sStart && cEnd >= sStart) {
        if (bestOpen === null || cStart > bestOpen.startNs) {
          bestOpen = cand;
        }
        if (cEnd >= sEnd && (bestEnclosing === null || cStart > bestEnclosing.startNs)) {
          bestEnclosing = cand;
        }
      }
    }
    orphans.push({
      span: s,
      traceMates,
      candidateParent: bestEnclosing ?? bestOpen,
    });
  }

  return qOk({ windowLabel, orphans, entryPoints });
}

// ── Human-Readable Formatters ────────────────────────────────────────────────

export function formatTopReport(rows: readonly TopSpanRow[]): string {
  const lines = [
    'name                           count    total_ms     self_ms      p50_ms      p99_ms      max_ms  failed  open',
  ];
  for (const r of rows) {
    lines.push(
      `${r.name.padEnd(30)} ${String(r.count).padStart(5)} ${r.totalMs.toFixed(1).padStart(11)} ${r.exclusiveMs.toFixed(1).padStart(11)} ${(r.p50Ms !== null ? r.p50Ms.toFixed(1) : 'NaN').padStart(11)} ${(r.p99Ms !== null ? r.p99Ms.toFixed(1) : 'NaN').padStart(11)} ${(r.maxMs !== null ? r.maxMs.toFixed(1) : 'NaN').padStart(11)} ${String(r.failed).padStart(7)} ${String(r.open).padStart(5)}`,
    );
  }
  return lines.join('\n');
}

export function formatTraceReport(res: TraceTreeResult): string {
  const lines: string[] = [];
  for (const { span, depth } of res.nodes) {
    let attrsStr = '';
    for (const [k, vals] of Object.entries(span.attrs)) {
      if (vals.length === 0) continue;
      attrsStr += ` ${k}=${vals[0].replaceAll('\n', '\\n')}${vals.length > 1 ? ` (+${vals.length - 1})` : ''}`;
    }
    let mark = span.outcome === null || span.outcome === 'span-ok' ? '' : `  <${span.outcome}>`;
    if (span.cause !== null) {
      mark += ` ${span.cause}`;
    }
    if (span.warning !== null) {
      mark += `  <warn> ${span.warning}`;
    }
    lines.push(
      `${fmtTimestampTime(span.startNs)} ${fmtDurMs(span.durMs).padStart(12)} ${'  '.repeat(depth)}${span.name}${attrsStr}${mark}`,
    );
  }
  return lines.join('\n');
}

export function formatStartupReport(res: StartupResult): string {
  const lines: string[] = [
    `startup trace=${res.traceId} ready=${res.readyMs.toFixed(1)}ms steps=${res.steps.length}`,
    `${'start'.padStart(10)} ${'duration'.padStart(12)} ${'on path'.padStart(12)} ${'self'.padStart(12)}  step`,
  ];
  for (const st of res.steps) {
    const kind = st.leaf ? '' : '  (untraced gaps)';
    const onPathText = `${st.onPathMs.toFixed(1)}ms`.padStart(12);
    const selfText = `${st.selfMs.toFixed(1)}ms`.padStart(12);
    lines.push(
      `${st.startOffsetMs.toFixed(1).padStart(10)} ${fmtDurMs(st.durMs).padStart(12)} ${onPathText} ${selfText}  ${'  '.repeat(st.level)}${st.name}${kind}`,
    );
  }
  lines.push(`untraced ${res.untracedMs.toFixed(1)}ms = ${res.untracedPct.toFixed(2)}% of READY`);
  for (const b of res.besideRoots) {
    lines.push(
      `${b.when.padStart(11)} ${b.startOffsetMs.toFixed(1).padStart(10)} ${fmtDurMs(b.durMs).padStart(12)}  ${b.name}`,
    );
  }
  return lines.join('\n');
}

export interface NumericColumnSummary {
  readonly count: number;
  readonly sum: number;
  readonly min: number | null;
  readonly max: number | null;
  readonly p50: number | null;
  readonly p99: number | null;
  readonly popcountTotal: number;
  readonly rankBelowTarget: number | null;
  readonly seekAtOrAboveTarget: number | null;
}

/**
 * Aspect-dispatched numeric summary over a column or metric slice (collapsing to O(1) / O(log N)
 * on `ConstantRun`, `DenseInterval`, `Stride`, and `Sorted` arrays via `@smoothbricks/aspects`).
 */
export function summarizeNumericValues<T extends readonly number[]>(
  values: T,
  seekTarget?: number,
): NumericColumnSummary {
  if (Object.isFrozen(values)) {
    return {
      count: values.length,
      sum: computeSum(values),
      min: computeMin(values),
      max: computeMax(values),
      p50: computeQuantileLinear(values, 0.5),
      p99: computeQuantileLinear(values, 0.99),
      popcountTotal: computePopcountTotal(values),
      rankBelowTarget: seekTarget !== undefined ? computeRank(values, seekTarget) : null,
      seekAtOrAboveTarget: seekTarget !== undefined ? computeSeek(values, seekTarget) : null,
    };
  }
  const copy = [...values];
  sortNumericAscInPlace(copy);
  const sealed = freezeSortedNumericAsc(copy);
  return {
    count: values.length,
    sum: computeSum(values),
    min: computeMin(sealed),
    max: computeMax(sealed),
    p50: computeQuantileLinear(sealed, 0.5),
    p99: computeQuantileLinear(sealed, 0.99),
    popcountTotal: computePopcountTotal(values),
    rankBelowTarget: seekTarget !== undefined ? computeRank(values, seekTarget) : null,
    seekAtOrAboveTarget: seekTarget !== undefined ? computeSeek(values, seekTarget) : null,
  };
}
