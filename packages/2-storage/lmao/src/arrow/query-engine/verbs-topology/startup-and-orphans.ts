// Critical-path `startup` analysis and zero-Set backward-early-exit `orphans` scanner.
import { buildChildLinks, buildParentIndex, hasParentSpan, scanSourcesForNeed } from '../scanner.js';
import {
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
} from '../types.js';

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
    let lastBoot: PairedSpan | undefined;
    for (let i = bootScan.value.spans.length - 1; i >= 0; i -= 1) {
      const cand = bootScan.value.spans[i];
      if (cand !== undefined && !hasParentSpan(cand)) {
        lastBoot = cand;
        break;
      }
    }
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
  const { firstChild, nextSibling } = buildChildLinks(parentIdx);
  const startMsArr = new Float64Array(trace.length);
  const rawEndMsArr = new Float64Array(trace.length);
  for (let i = 0; i < trace.length; i += 1) {
    const s = trace[i];
    if (s === undefined) continue;
    startMsArr[i] = Number(s.startNs) / 1e6;
    rawEndMsArr[i] = s.endNs === null ? Number.POSITIVE_INFINITY : Number(s.endNs) / 1e6;
  }

  const steps: StartupStep[] = [];
  let untraced = 0;
  const zero = startMsArr[rootIdx] ?? 0;

  const walk = (idx: number, bound: number, level: number): QueryError | null => {
    const span = trace[idx];
    if (span === undefined) return null;
    const start = startMsArr[idx] ?? 0;
    const rawEnd = rawEndMsArr[idx] ?? bound;
    const end = rawEnd < bound ? rawEnd : bound;
    const chosenIdx: number[] = [];
    const chosenClipped: number[] = [];
    let cursor = end;
    const fc = firstChild[idx] ?? -1;
    if (fc >= 0) {
      while (true) {
        let bestChildIdx = -1;
        let bestFinish = Number.NEGATIVE_INFINITY;
        for (let cIdx = fc; cIdx >= 0; cIdx = nextSibling[cIdx] ?? -1) {
          const rec = trace[cIdx];
          if (rec === undefined) continue;
          const cStart = startMsArr[cIdx] ?? 0;
          if (cStart < start) {
            return {
              code: 'INVALID_TIMESTAMP_ORDER',
              message: `child '${rec.name}' starts before its parent '${span.name}'`,
            };
          }
          const cRawEnd = rawEndMsArr[cIdx] ?? end;
          const cFin = cRawEnd < end ? cRawEnd : end;
          if (cStart < cursor && (bestChildIdx < 0 || cFin > bestFinish)) {
            bestChildIdx = cIdx;
            bestFinish = cFin;
          }
        }
        if (bestChildIdx < 0) break;
        chosenIdx.push(bestChildIdx);
        chosenClipped.push(bestFinish < cursor ? bestFinish : cursor);
        cursor = startMsArr[bestChildIdx] ?? cursor;
      }
    }
    const chosenCount = chosenIdx.length;
    let own: number;
    if (chosenCount > 0) {
      let gaps = 0;
      let at = start;
      for (let rev = chosenCount - 1; rev >= 0; rev -= 1) {
        const cIdx = chosenIdx[rev] ?? -1;
        const clip = chosenClipped[rev] ?? at;
        if (cIdx >= 0) {
          gaps += (startMsArr[cIdx] ?? at) - at;
          at = clip;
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
      leaf: chosenCount === 0,
    });
    for (let rev = chosenCount - 1; rev >= 0; rev -= 1) {
      const cIdx = chosenIdx[rev] ?? -1;
      const clip = chosenClipped[rev] ?? end;
      if (cIdx >= 0) {
        const err = walk(cIdx, clip, level + 1);
        if (err !== null) return err;
      }
    }
    return null;
  };

  const rootEndMs = Number(root.endNs) / 1e6;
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
      const sMs = startMsArr[i] ?? 0;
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
    const boots: PairedSpan[] = [];
    for (let i = 0; i < spans.length; i += 1) {
      const s = spans[i];
      if (s !== undefined && s.name === 'boot' && !hasParentSpan(s)) {
        boots.push(s);
      }
    }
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

  const n = spans.length;
  const parentIdx = buildParentIndex(spans);
  const { firstChild, nextSibling } = buildChildLinks(parentIdx);
  const perTrace = new Map<string, number>();

  for (let i = 0; i < n; i += 1) {
    const s = spans[i];
    if (s === undefined) continue;
    perTrace.set(s.traceId, (perTrace.get(s.traceId) ?? 0) + 1);
  }

  const MAX_NS = (1n << 62n) - 1n;
  const orphans: OrphanRecord[] = [];
  const entryPoints: PairedSpan[] = [];
  const stamp = new Int32Array(n);
  const dfsStack = new Int32Array(n);
  let curGen = 0;

  for (let i = 0; i < n; i += 1) {
    const s = spans[i];
    if (s === undefined || hasParentSpan(s)) continue;
    if (s.startNs < sinceNs || (untilNs !== null && s.startNs >= untilNs)) continue;

    curGen += 1;
    stamp[i] = curGen;
    let subtreeSize = 1;
    let sp = 0;
    dfsStack[sp] = i;
    sp += 1;
    while (sp > 0) {
      sp -= 1;
      const cur = dfsStack[sp] ?? -1;
      if (cur < 0) break;
      for (let ch = firstChild[cur] ?? -1; ch >= 0; ch = nextSibling[ch] ?? -1) {
        if (stamp[ch] !== curGen) {
          stamp[ch] = curGen;
          subtreeSize += 1;
          dfsStack[sp] = ch;
          sp += 1;
        }
      }
    }

    const traceMates = (perTrace.get(s.traceId) ?? 0) - subtreeSize;
    const ep = ENTRY_BY_NAME.get(s.name);
    if (ep !== undefined && (ep.admits === undefined || ep.admits(s, traceMates))) {
      entryPoints.push(s);
      continue;
    }

    const sStart = s.startNs;
    const sEnd = s.endNs ?? MAX_NS;
    let upperIdx = i;
    while (upperIdx + 1 < n) {
      const nextCand = spans[upperIdx + 1];
      if (nextCand === undefined || nextCand.startNs > sStart) break;
      upperIdx += 1;
    }

    let bestEnclosing: PairedSpan | null = null;
    let bestEncStart = 0n;
    let bestOpen: PairedSpan | null = null;
    let bestOpenStart = 0n;

    // Scan backward from rightmost `cand.startNs <= sStart`; stop immediately once bestEnclosing's tie group ends.
    for (let j = upperIdx; j >= 0; j -= 1) {
      const cand = spans[j];
      if (cand === undefined) continue;
      const cStart = cand.startNs;
      if (bestEnclosing !== null && cStart < bestEncStart) {
        break;
      }
      if (stamp[j] === curGen) continue;
      const cEnd = cand.endNs ?? MAX_NS;
      if (cEnd >= sStart) {
        if (bestEnclosing === null && (bestOpen === null || cStart === bestOpenStart)) {
          bestOpen = cand;
          bestOpenStart = cStart;
        }
        if (cEnd >= sEnd && (bestEnclosing === null || cStart === bestEncStart)) {
          bestEnclosing = cand;
          bestEncStart = cStart;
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
