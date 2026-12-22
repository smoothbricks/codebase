// Human-readable report formatters and `@smoothbricks/aspects` numeric slice summaries.
import {
  computeMax,
  computeMin,
  computePopcountTotal,
  computeQuantileLinear,
  computeRank,
  computeSeek,
  computeSum,
  freezeSortedNumericAsc,
  sortNumericAscInPlace,
} from '@smoothbricks/aspects';
import type { NumericColumnSummary, StartupResult, TopSpanRow, TraceTreeResult } from '../types.js';
import { fmtDurMs, fmtTimestampTime } from './time-and-trace.js';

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
    const attrsObj = span.attrs;
    for (const k of Object.keys(attrsObj)) {
      const vals = attrsObj[k];
      const first = vals?.[0];
      if (first === undefined || vals === undefined) continue;
      const escaped = first.includes('\n') ? first.replaceAll('\n', '\\n') : first;
      attrsStr += ` ${k}=${escaped}${vals.length > 1 ? ` (+${vals.length - 1})` : ''}`;
    }
    let mark = span.outcome === null || span.outcome === 'span-ok' ? '' : `  <${span.outcome}>`;
    if (span.cause !== null) {
      mark += ` ${span.cause}`;
    }
    if (span.warning !== null) {
      mark += `  <warn> ${span.warning}`;
    }
    const indent = depth === 0 ? '' : '  '.repeat(depth);
    lines.push(
      `${fmtTimestampTime(span.startNs)} ${fmtDurMs(span.durMs).padStart(12)} ${indent}${span.name}${attrsStr}${mark}`,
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
