// Zero-concatenation `notes` digit-folding & tail/trace summary verbs (`recent`, `last`, `open`, `errors`, `traces`).
import { scanSourcesForNeed } from '../scanner.js';
import {
  type ErrorSpanRow,
  FAILED_ENTRY_TYPES,
  type LastSpanTraceRow,
  NOTE_ENTRY_TYPES,
  type NotesQueryResult,
  type OpenSpanSummaryRow,
  qErr,
  qOk,
  type QueryResult,
  type RecentSpanRow,
  type TraceSummaryRow,
} from '../types.js';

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

  interface MutableNoteGroup {
    spanName: string;
    entryType: string;
    foldedNote: string;
    count: number;
    firstNs: bigint;
    lastNs: bigint;
  }

  const bySpan = new Map<string, Map<string, Map<string, MutableNoteGroup>>>();
  const foldedRows: MutableNoteGroup[] = [];
  for (const row of scan.value.notes) {
    const folded = foldDigits160(row.message);
    let byType = bySpan.get(row.spanName);
    if (byType === undefined) {
      byType = new Map();
      bySpan.set(row.spanName, byType);
    }
    let byFolded = byType.get(row.entryType);
    if (byFolded === undefined) {
      byFolded = new Map();
      byType.set(row.entryType, byFolded);
    }
    const existing = byFolded.get(folded);
    if (existing === undefined) {
      const created: MutableNoteGroup = {
        spanName: row.spanName,
        entryType: row.entryType,
        foldedNote: folded,
        count: 1,
        firstNs: row.timestampNs,
        lastNs: row.timestampNs,
      };
      byFolded.set(folded, created);
      foldedRows.push(created);
    } else {
      existing.count += 1;
      if (row.timestampNs < existing.firstNs) existing.firstNs = row.timestampNs;
      if (row.timestampNs > existing.lastNs) existing.lastNs = row.timestampNs;
    }
  }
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
  const spans = scan.value.spans;
  const startIdx = Math.max(0, spans.length - Math.max(0, n));
  const out: RecentSpanRow[] = [];
  for (let i = startIdx; i < spans.length; i += 1) {
    const s = spans[i];
    if (s === undefined) continue;
    out.push({
      startNs: s.startNs,
      durMs: s.durMs,
      outcome: s.outcome,
      name: s.name,
      warning: s.warning ?? '',
      traceId: s.traceId,
    });
  }
  return qOk(out);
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

  const limit = Math.max(0, n);
  if (limit === 0) return qOk([]);
  const spans = scan.value.spans;
  const matchedIdx: number[] = [];
  for (let i = spans.length - 1; i >= 0 && matchedIdx.length < limit; i -= 1) {
    const s = spans[i];
    if (s !== undefined && s.outcome !== null && FAILED_ENTRY_TYPES.has(s.outcome)) {
      matchedIdx.push(i);
    }
  }
  const out: ErrorSpanRow[] = [];
  for (let k = matchedIdx.length - 1; k >= 0; k -= 1) {
    const s = spans[matchedIdx[k] ?? -1];
    if (s === undefined) continue;
    out.push({
      startNs: s.startNs,
      durMs: s.durMs,
      outcome: s.outcome ?? 'span-err',
      name: s.name,
      target: s.attrs.target_name?.[0] ?? '',
      ref: failureRef(s.attrs, opKeyAttrName),
      cause: s.cause ?? '',
      traceId: s.traceId,
    });
  }
  return qOk(out);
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
