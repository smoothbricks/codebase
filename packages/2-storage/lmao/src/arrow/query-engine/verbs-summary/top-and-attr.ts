// Zero-child-array `top` exclusive-time aggregation and two-level-Map `attr` grouping.
import { toSortedFloat64Asc } from '@smoothbricks/aspects';
import { buildChildLinks, buildParentIndex, scanSourcesForNeed } from '../scanner.js';
import {
  type AttrGroupRow,
  FAILED_ENTRY_TYPES,
  type PairedSpan,
  qOk,
  type QueryResult,
  type TopSpanRow,
} from '../types.js';

const MAX_EXACT_F64_SPAN_NS = 9_007_199_254_740_991n;

// ── 1. `top [N]` ─────────────────────────────────────────────────────────────

function computeExclusiveMs(spans: readonly PairedSpan[]): Float64Array {
  const n = spans.length;
  const result = new Float64Array(n);
  if (n === 0) return result;
  const parentIdx = buildParentIndex(spans);
  const { firstChild, nextSibling } = buildChildLinks(parentIdx);

  for (let i = 0; i < n; i += 1) {
    const s = spans[i];
    if (s === undefined || s.endNs === null || s.durMs === null) continue;
    const fc = firstChild[i] ?? -1;
    if (fc < 0) {
      result[i] = s.durMs;
      continue;
    }
    const sStart = s.startNs;
    const sEnd = s.endNs;
    const spanNs = sEnd - sStart;
    if (spanNs <= 0n) {
      result[i] = 0;
      continue;
    }
    if (spanNs <= MAX_EXACT_F64_SPAN_NS) {
      const durF = Number(spanNs);
      let coveredF = 0;
      let curStart = 0;
      let curEnd = 0;
      let hasCur = false;
      for (let k = fc; k >= 0; k = nextSibling[k] ?? -1) {
        const c = spans[k];
        if (c === undefined) continue;
        const cStart = c.startNs <= sStart ? 0 : c.startNs >= sEnd ? durF : Number(c.startNs - sStart);
        const cEndRaw = c.endNs;
        const cEnd = cEndRaw === null || cEndRaw >= sEnd ? durF : cEndRaw <= sStart ? 0 : Number(cEndRaw - sStart);
        if (cEnd <= cStart) continue;
        if (!hasCur) {
          curStart = cStart;
          curEnd = cEnd;
          hasCur = true;
        } else if (cStart <= curEnd) {
          if (cEnd > curEnd) curEnd = cEnd;
        } else {
          coveredF += curEnd - curStart;
          curStart = cStart;
          curEnd = cEnd;
        }
      }
      if (hasCur) {
        coveredF += curEnd - curStart;
      }
      result[i] = Math.max(0, (durF - coveredF) / 1e6);
    } else {
      let coveredNs = 0n;
      let curStart = 0n;
      let curEnd = 0n;
      let hasCur = false;
      for (let k = fc; k >= 0; k = nextSibling[k] ?? -1) {
        const c = spans[k];
        if (c === undefined) continue;
        const cStart = c.startNs < sStart ? sStart : c.startNs;
        const cEndRaw = c.endNs ?? sEnd;
        const cEnd = cEndRaw > sEnd ? sEnd : cEndRaw;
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
      result[i] = Math.max(0, Number(spanNs - coveredNs) / 1e6);
    }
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

  interface MutableAttrGroup {
    name: string;
    value: string;
    count: number;
    totalMs: number;
    firstNs: bigint;
    lastNs: bigint;
  }

  const byName = new Map<string, Map<string, MutableAttrGroup>>();
  const out: MutableAttrGroup[] = [];
  const singleKey = keys.length === 1 ? keys[0] : undefined;

  for (const s of scan.value.spans) {
    let val = '';
    if (singleKey !== undefined) {
      const arr = s.attrs[singleKey];
      if (arr !== undefined && arr.length > 0) {
        val = arr.length === 1 ? (arr[0] ?? '') : arr.join(', ');
      }
    } else if (keys.length > 1) {
      let combined = '';
      for (let ki = 0; ki < keys.length; ki += 1) {
        const k = keys[ki];
        if (k === undefined) continue;
        const arr = s.attrs[k];
        if (arr !== undefined && arr.length > 0) {
          const piece = arr.length === 1 ? `${k}=${arr[0] ?? ''}` : `${k}=${arr.join(',')}`;
          combined = combined === '' ? piece : `${combined} ${piece}`;
        }
      }
      val = combined;
    }
    if (val === '') continue;

    let byVal = byName.get(s.name);
    if (byVal === undefined) {
      byVal = new Map();
      byName.set(s.name, byVal);
    }
    const existing = byVal.get(val);
    if (existing === undefined) {
      const created: MutableAttrGroup = {
        name: s.name,
        value: val,
        count: 1,
        totalMs: s.durMs ?? 0,
        firstNs: s.startNs,
        lastNs: s.startNs,
      };
      byVal.set(val, created);
      out.push(created);
    } else {
      existing.count += 1;
      existing.totalMs += s.durMs ?? 0;
      if (s.startNs < existing.firstNs) existing.firstNs = s.startNs;
      if (s.startNs > existing.lastNs) existing.lastNs = s.startNs;
    }
  }

  out.sort((a, b) => b.count - a.count || b.totalMs - a.totalMs || a.name.localeCompare(b.name));
  return qOk(out);
}
