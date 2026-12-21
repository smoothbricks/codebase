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
import { buildParentIndex, hasParentSpan, scanSourcesForNeed } from './scanner.js';
import {
  NOTE_ENTRY_TYPES,
  type NumericColumnSummary,
  type OrphanRecord,
  type OrphansResult,
  type PairedSpan,
  qErr,
  qOk,
  type QueryError,
  type QueryResult,
  type StartupBesideRoot,
  type StartupResult,
  type StartupStep,
  type TopSpanRow,
  type TraceTreeNode,
  type TraceTreeResult,
} from './types.js';

// ── Numeric & Timestamp Formatting Helpers ───────────────────────────────────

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

  const parentIdx = buildParentIndex(spans);
  const nodes: TraceTreeNode[] = spans.map((s, idx) => {
    let level = 0;
    let cur = parentIdx[idx] ?? -1;
    while (cur >= 0 && level < 64) {
      level += 1;
      cur = parentIdx[cur] ?? -1;
    }
    return { span: s, depth: level };
  });

  return qOk({ resolvedTraceId, nodes });
}

// ── 10. `startup [ID]` ───────────────────────────────────────────────────────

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
    const boots = bootScan.value.spans.filter((s) => !hasParentSpan(s));
    const lastBoot = boots[boots.length - 1];
    if (lastBoot === undefined) {
      return qErr('NO_BOOT_ROOT', 'no `boot` root: a startup view reads a dev session trace');
    }
    targetTrace = lastBoot.traceId;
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
  let rootIdx = -1;
  for (let i = 0; i < trace.length; i += 1) {
    const s = trace[i];
    if (s !== undefined && s.name === 'boot' && !hasParentSpan(s)) {
      rootIdx = i;
    }
  }
  const root = rootIdx >= 0 ? trace[rootIdx] : undefined;
  if (root === undefined) {
    return qErr('NO_BOOT_ROOT', `no \`boot\` root on trace '${targetTrace}'`);
  }
  if (root.endNs === null) {
    return qErr('BOOT_NOT_FINISHED', 'the boot root never completed: READY was not reached');
  }

  const parentIdx = buildParentIndex(trace);
  const childrenOf = Array.from<number[] | undefined>({ length: trace.length });
  for (let i = 0; i < trace.length; i += 1) {
    const p = parentIdx[i] ?? -1;
    if (p >= 0) {
      let list = childrenOf[p];
      if (list === undefined) {
        list = [];
        childrenOf[p] = list;
      }
      list.push(i);
    }
  }

  const toMs = (ns: bigint): number => Number(ns) / 1e6;
  const finish = (s: PairedSpan, bound: number): number => (s.endNs === null ? bound : Math.min(toMs(s.endNs), bound));

  const steps: StartupStep[] = [];
  let untraced = 0;
  const zero = toMs(root.startNs);

  const walk = (idx: number, bound: number, level: number): QueryError | null => {
    const span = trace[idx];
    if (span === undefined) return null;
    const start = toMs(span.startNs);
    const end = finish(span, bound);
    const chosen: { readonly childIdx: number; readonly clipped: number }[] = [];
    let cursor = end;
    const childIndices = childrenOf[idx];
    if (childIndices !== undefined) {
      while (true) {
        let bestChildIdx = -1;
        let bestFinish = Number.NEGATIVE_INFINITY;
        for (let k = 0; k < childIndices.length; k += 1) {
          const cIdx = childIndices[k] ?? -1;
          const rec = cIdx >= 0 ? trace[cIdx] : undefined;
          if (rec === undefined) continue;
          const cStart = toMs(rec.startNs);
          if (cStart < start) {
            return {
              code: 'INVALID_TIMESTAMP_ORDER',
              message: `child '${rec.name}' starts before its parent '${span.name}'`,
            };
          }
          const cFin = finish(rec, end);
          if (cStart < cursor && (bestChildIdx < 0 || cFin > bestFinish)) {
            bestChildIdx = cIdx;
            bestFinish = cFin;
          }
        }
        if (bestChildIdx < 0) break;
        chosen.push({ childIdx: bestChildIdx, clipped: Math.min(bestFinish, cursor) });
        const chosenSpan = trace[bestChildIdx];
        if (chosenSpan === undefined) break;
        cursor = toMs(chosenSpan.startNs);
      }
    }
    chosen.reverse();
    let own: number;
    if (chosen.length > 0) {
      let gaps = 0;
      let at = start;
      for (const item of chosen) {
        const cSpan = trace[item.childIdx];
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
      const err = walk(item.childIdx, item.clipped, level + 1);
      if (err !== null) return err;
    }
    return null;
  };

  const rootEndMs = toMs(root.endNs);
  const walkErr = walk(rootIdx, rootEndMs, 0);
  if (walkErr !== null) {
    return { ok: false, error: walkErr };
  }
  const readyMs = rootEndMs - zero;
  const untracedPct = readyMs === 0 ? 0 : (100 * untraced) / readyMs;

  const besideRoots: StartupBesideRoot[] = [];
  for (let i = 0; i < trace.length; i += 1) {
    const s = trace[i];
    if (s !== undefined && !hasParentSpan(s) && i !== rootIdx) {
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

export function queryOrphans(sources: readonly Uint8Array[], which?: string): QueryResult<OrphansResult> {
  const scan = scanSourcesForNeed(
    sources,
    {
      extraCore: new Set(['parent_thread_id', 'parent_span_id', 'package_name']),
      traces: null,
      names: null,
      attributes: new Set(['trigger']),
      notes: new Set(),
      saidRegex: null,
      includeOpen: true,
      includeClosed: true,
    },
    true,
  );
  if (!scan.ok) return scan;

  const spans = scan.value.spans;
  const firstSpan = spans[0];
  if (firstSpan === undefined) {
    return qOk({ windowLabel: which ?? 'all', orphans: [], entryPoints: [] });
  }

  let sinceNs: bigint;
  let untilNs: bigint | null = null;
  let windowLabel: string;

  if (which === 'all') {
    sinceNs = firstSpan.startNs;
    windowLabel = 'the whole log';
  } else {
    const boots = spans.filter((s) => s.name === 'boot' && !hasParentSpan(s));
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
    const chosenBoot = boots[idx];
    if (chosenBoot === undefined) {
      return qErr('NO_BOOT_ROOT', 'no `boot` root');
    }
    sinceNs = chosenBoot.startNs;
    untilNs = idx + 1 < boots.length ? (boots[idx + 1]?.startNs ?? null) : null;
    windowLabel = `boot ${chosenBoot.traceId}`;
  }

  const parentIdx = buildParentIndex(spans);
  const childrenByPos = Array.from<number[] | undefined>({ length: spans.length });
  const perTrace = new Map<string, number>();

  for (let i = 0; i < spans.length; i += 1) {
    const s = spans[i];
    if (s === undefined) continue;
    perTrace.set(s.traceId, (perTrace.get(s.traceId) ?? 0) + 1);
    const pPos = parentIdx[i] ?? -1;
    if (pPos >= 0) {
      let list = childrenByPos[pPos];
      if (list === undefined) {
        list = [];
        childrenByPos[pPos] = list;
      }
      list.push(i);
    }
  }

  const MAX_NS = (1n << 62n) - 1n;
  const orphans: OrphanRecord[] = [];
  const entryPoints: PairedSpan[] = [];

  for (let i = 0; i < spans.length; i += 1) {
    const s = spans[i];
    if (s === undefined) continue;
    if (hasParentSpan(s)) continue;
    if (s.startNs < sinceNs || (untilNs !== null && s.startNs >= untilNs)) continue;

    const subtree = new Set<number>([i]);
    const stack: number[] = [i];
    while (stack.length > 0) {
      const cur = stack.pop();
      if (cur === undefined) break;
      for (const ch of childrenByPos[cur] ?? []) {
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

    // `spans` is sorted ascending by `startNs`, so break immediately once `cand.startNs > sStart`!
    for (let j = 0; j < spans.length; j += 1) {
      const cand = spans[j];
      if (cand === undefined) continue;
      const cStart = cand.startNs;
      if (cStart > sStart) break;
      if (subtree.has(j)) continue;
      const cEnd = cand.endNs ?? MAX_NS;
      if (cEnd >= sStart) {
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

// ── Human-Readable Formatters & Aspect Numeric Summary ───────────────────────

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
      const first = vals[0];
      if (first === undefined) continue;
      attrsStr += ` ${k}=${first.replaceAll('\n', '\\n')}${vals.length > 1 ? ` (+${vals.length - 1})` : ''}`;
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
