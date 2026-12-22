// Zero-Date UTC timestamp formatting, `--since` parsing, and `trace` tree traversal.
import { buildParentIndex, scanSourcesForNeed } from '../scanner.js';
import { NOTE_ENTRY_TYPES, qErr, qOk, type QueryResult, type TraceTreeNode, type TraceTreeResult } from '../types.js';

const DAY_NS = 86_400_000_000_000n;
const MAX_FAST_ISO_NS = 8_640_000_000_000_000_000_000n;

const TWO_DIGIT: readonly string[] = Array.from({ length: 100 }, (_, i) => (i < 10 ? `0${i}` : String(i)));

export function fmtDurMs(durMs: number | null): string {
  if (durMs === null || Number.isNaN(durMs)) {
    return 'open';
  }
  return `${durMs.toFixed(1)}ms`;
}

export function fmtTimestampTime(ns: bigint): string {
  if (ns >= 0n) {
    const dayNs = Number(ns % DAY_NS);
    const daySec = Math.floor(dayNs / 1_000_000_000);
    const us = Math.floor((dayNs - daySec * 1_000_000_000) / 1000);
    const hh = (daySec / 3600) | 0;
    const rem = daySec - hh * 3600;
    const mm = (rem / 60) | 0;
    const ss = rem - mm * 60;
    const uHi = (us / 10_000) | 0;
    const uRem = us - uHi * 10_000;
    const uMid = (uRem / 100) | 0;
    const uLo = uRem - uMid * 100;
    return `${TWO_DIGIT[hh] ?? '00'}:${TWO_DIGIT[mm] ?? '00'}:${TWO_DIGIT[ss] ?? '00'}.${TWO_DIGIT[uHi] ?? '00'}${TWO_DIGIT[uMid] ?? '00'}${TWO_DIGIT[uLo] ?? '00'}`;
  }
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
  if (ns >= 0n && ns <= MAX_FAST_ISO_NS) {
    const days = Number(ns / DAY_NS);
    const z = days + 719_468;
    const era = Math.floor(z / 146_097);
    const doe = z - era * 146_097;
    const yoe = Math.floor((doe - Math.floor(doe / 1460) + Math.floor(doe / 36_524) - Math.floor(doe / 146_096)) / 365);
    const y = yoe + era * 400;
    const doy = doe - (365 * yoe + Math.floor(yoe / 4) - Math.floor(yoe / 100));
    const mp = Math.floor((5 * doy + 2) / 153);
    const dd = doy - Math.floor((153 * mp + 2) / 5) + 1;
    const mo = mp < 10 ? mp + 3 : mp - 9;
    const yyyy = y + (mo <= 2 ? 1 : 0);
    const yStr = yyyy >= 1000 && yyyy <= 9999 ? String(yyyy) : String(yyyy).padStart(4, '0');
    return `${yStr}-${TWO_DIGIT[mo] ?? '01'}-${TWO_DIGIT[dd] ?? '01'} ${fmtTimestampTime(ns)}`;
  }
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

// ── 9. `trace ID` ────────────────────────────────────────────────────────────

export function queryTrace(sources: readonly Uint8Array[], idOrSignal: string): QueryResult<TraceTreeResult> {
  const directScan = scanSourcesForNeed(
    sources,
    {
      extraCore: new Set(['parent_thread_id', 'parent_span_id', 'package_name']),
      traces: new Set([idOrSignal]),
      names: null,
      attributes: null,
      notes: NOTE_ENTRY_TYPES,
      saidRegex: null,
      includeOpen: true,
      includeClosed: true,
    },
    true,
  );
  if (!directScan.ok) return directScan;

  let resolvedTraceId = idOrSignal;
  let spans = directScan.value.spans;

  if (spans.length === 0) {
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
    resolvedTraceId = [...matchedTraces][0] ?? idOrSignal;
    const second = scanSourcesForNeed(
      sources,
      {
        extraCore: new Set(['parent_thread_id', 'parent_span_id', 'package_name']),
        traces: new Set([resolvedTraceId]),
        names: null,
        attributes: null,
        notes: NOTE_ENTRY_TYPES,
        saidRegex: null,
        includeOpen: true,
        includeClosed: true,
      },
      true,
    );
    if (!second.ok) return second;
    spans = second.value.spans;
  }

  const n = spans.length;
  const parentIdx = buildParentIndex(spans);
  const memoDepth = new Int32Array(n);
  memoDepth.fill(-1);
  const nodes: TraceTreeNode[] = [];
  for (let idx = 0; idx < n; idx += 1) {
    const s = spans[idx];
    if (s === undefined) continue;
    let level = 0;
    let cur = parentIdx[idx] ?? -1;
    while (cur >= 0 && level < 64) {
      const cached = memoDepth[cur] ?? -1;
      if (cached >= 0) {
        level = Math.min(64, level + 1 + cached);
        break;
      }
      level += 1;
      cur = parentIdx[cur] ?? -1;
    }
    memoDepth[idx] = level;
    nodes.push({ span: s, depth: level });
  }

  return qOk({ resolvedTraceId, nodes });
}
