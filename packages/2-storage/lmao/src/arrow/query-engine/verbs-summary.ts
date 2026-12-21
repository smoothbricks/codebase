import { toSortedFloat64Asc } from '@smoothbricks/aspects';
import { buildParentIndex, scanSourcesForNeed } from './scanner.js';
import {
  type AttrGroupRow,
  type ErrorSpanRow,
  FAILED_ENTRY_TYPES,
  type LastSpanTraceRow,
  NOTE_ENTRY_TYPES,
  type NotesQueryResult,
  type OpenSpanSummaryRow,
  type PairedSpan,
  qErr,
  qOk,
  type QueryResult,
  type RecentSpanRow,
  type TopSpanRow,
  type TraceSummaryRow,
} from './types.js';

// ── 1. `top [N]` ─────────────────────────────────────────────────────────────

function computeExclusiveMs(spans: readonly PairedSpan[]): Float64Array {
  const n = spans.length;
  const result = new Float64Array(n);
  if (n === 0) return result;
  const parentIdx = buildParentIndex(spans);
  const childrenOf = Array.from<PairedSpan[] | undefined>({ length: n });
  for (let i = 0; i < n; i += 1) {
    const p = parentIdx[i] ?? -1;
    if (p >= 0) {
      const s = spans[i];
      if (s === undefined) continue;
      let list = childrenOf[p];
      if (list === undefined) {
        list = [];
        childrenOf[p] = list;
      }
      list.push(s);
    }
  }
  for (let i = 0; i < n; i += 1) {
    const s = spans[i];
    if (s === undefined || s.endNs === null || s.durMs === null) continue;
    const kids = childrenOf[i];
    if (kids === undefined || kids.length === 0) {
      result[i] = s.durMs;
      continue;
    }
    let coveredNs = 0n;
    let curStart = 0n;
    let curEnd = 0n;
    let hasCur = false;
    for (let k = 0; k < kids.length; k += 1) {
      const c = kids[k];
      if (c === undefined) continue;
      const cStart = c.startNs < s.startNs ? s.startNs : c.startNs;
      const cEndRaw = c.endNs ?? s.endNs;
      const cEnd = cEndRaw > s.endNs ? s.endNs : cEndRaw;
      if (cEnd <= cStart) continue;
      if (!hasCur) {
        curStart = cStart;
        curEnd = cEnd;
        hasCur = true;
      } else if (cStart <= curEnd) {
        if (cEnd > curEnd) curEnd = cEnd;
      } else {
        coveredNs += curEnd - curStart;
        curStart = cStart;
        curEnd = cEnd;
      }
    }
    if (hasCur) {
      coveredNs += curEnd - curStart;
    }
    const selfNs = s.endNs - s.startNs - coveredNs;
    result[i] = Math.max(0, Number(selfNs) / 1e6);
  }
  return result;
}

function quantilePreSorted(arr: Float64Array, len: number, q: number): number | null {
  if (len === 0) return null;
  if (len === 1) return arr[0] ?? null;
  const pos = (len - 1) * q;
  const lo = Math.floor(pos);
  const hi = Math.ceil(pos);
  const vLo = arr[lo] ?? 0;
  return lo === hi ? vLo : vLo + ((arr[hi] ?? 0) - vLo) * (pos - lo);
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

  const spans = scan.value.spans;
  const exclArr = computeExclusiveMs(spans);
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

  for (let i = 0; i < spans.length; i += 1) {
    const s = spans[i];
    if (s === undefined) continue;
    let g = groups.get(s.name);
    if (g === undefined) {
      g = { count: 0, durs: [], totalMs: 0, exclusiveMs: 0, cpus: [], cpuSum: 0, failed: 0, open: 0 };
      groups.set(s.name, g);
    }
    g.count += 1;
    if (s.durMs !== null) {
      g.durs.push(s.durMs);
      g.totalMs += s.durMs;
      g.exclusiveMs += exclArr[i] ?? s.durMs;
    }
    const cpuAttr = s.attrs[cpuAttrName];
    if (cpuAttr !== undefined && cpuAttr.length > 0) {
      const cpuUs = Number(cpuAttr[0]);
      if (!Number.isNaN(cpuUs)) {
        const cpuMsVal = cpuUs / 1000.0;
        g.cpus.push(cpuMsVal);
        g.cpuSum += cpuMsVal;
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
  const singleKey = keys.length === 1 ? keys[0] : undefined;
  for (const s of scan.value.spans) {
    let val = '';
    if (singleKey !== undefined) {
      const arr = s.attrs[singleKey];
      if (arr !== undefined && arr.length > 0) {
        val = arr.length === 1 ? (arr[0] ?? '') : arr.join(', ');
      }
    } else if (keys.length > 1) {
      const parts: string[] = [];
      for (const k of keys) {
        const arr = s.attrs[k];
        if (arr !== undefined && arr.length > 0) {
          parts.push(`${k}=${arr.join(',')}`);
        }
      }
      val = parts.join(' ');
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

/** Single-pass bounded digit folder exact-equivalent to `msg.replace(/\d+/g, 'N').slice(0, 160)`. */
function foldDigits160(msg: string): string {
  const len = msg.length;
  let firstDigit = -1;
  const checkBound = len < 160 ? len : 160;
  for (let i = 0; i < checkBound; i += 1) {
    const c = msg.charCodeAt(i);
    if (c >= 48 && c <= 57) {
      firstDigit = i;
      break;
    }
  }
  if (firstDigit < 0) {
    return len <= 160 ? msg : msg.slice(0, 160);
  }
  let out = firstDigit > 0 ? msg.slice(0, firstDigit) : '';
  let i = firstDigit;
  while (i < len && out.length < 160) {
    const c = msg.charCodeAt(i);
    if (c >= 48 && c <= 57) {
      out += 'N';
      i += 1;
      while (i < len) {
        const d = msg.charCodeAt(i);
        if (d < 48 || d > 57) break;
        i += 1;
      }
    } else {
      const segStart = i;
      const maxRem = 160 - out.length;
      const segCap = i + maxRem < len ? i + maxRem : len;
      i += 1;
      while (i < segCap) {
        const d = msg.charCodeAt(i);
        if (d >= 48 && d <= 57) break;
        i += 1;
      }
      out += msg.slice(segStart, i);
    }
  }
  return out;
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
    const folded = foldDigits160(row.message);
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
