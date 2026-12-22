import { describe, expect, it } from 'bun:test';
import { SpanArena } from '../arena.js';
import { arenaSliceToRecordBatch, encodeRecordBatchesToIpcStream } from '../arrow_ipc.js';
import {
  fmtTimestampIso,
  fmtTimestampTime,
  formatTraceReport,
  queryAttr,
  queryNotes,
  queryOrphans,
  queryTop,
  queryTrace,
} from '../query_engine.js';

function refFmtTimestampTime(ns: bigint): string {
  const totalMs = Number(ns / 1_000_000n);
  const subUs = Number(((ns % 1_000_000_000n) + 1_000_000_000n) % 1_000_000_000n) / 1000;
  const d = new Date(totalMs);
  const hh = String(d.getUTCHours()).padStart(2, '0');
  const mm = String(d.getUTCMinutes()).padStart(2, '0');
  const ss = String(d.getUTCSeconds()).padStart(2, '0');
  const us = String(Math.floor(subUs)).padStart(6, '0');
  return `${hh}:${mm}:${ss}.${us}`;
}

function refFmtTimestampIso(ns: bigint): string {
  const totalMs = Number(ns / 1_000_000n);
  const d = new Date(totalMs);
  const yyyy = d.getUTCFullYear();
  const mo = String(d.getUTCMonth() + 1).padStart(2, '0');
  const dd = String(d.getUTCDate()).padStart(2, '0');
  return `${yyyy}-${mo}-${dd} ${refFmtTimestampTime(ns)}`;
}

describe('Wave 48: zero-Date UTC timestamps, multi-trace dense parent collisions, O(1)-exit orphans, and nested-Map aggregations', () => {
  it('matches Date-based UTC formatting across leap days, century boundaries, sub-us fractions, and pre-1970 timestamps', () => {
    const dayNs = 86_400_000_000_000n;
    const explicitDates = [
      '1970-01-01T00:00:00.000Z',
      '1999-12-31T23:59:59.999Z',
      '2000-02-28T12:34:56.789Z',
      '2000-02-29T23:59:59.999Z',
      '2000-03-01T00:00:00.000Z',
      '2024-02-29T08:15:30.123Z',
      '2026-12-22T21:30:45.654Z',
      '2100-02-28T23:59:59.999Z',
      '2100-03-01T00:00:00.000Z',
    ];
    for (const iso of explicitDates) {
      const baseNs = BigInt(Date.parse(iso)) * 1_000_000n + 456_789n;
      expect(fmtTimestampTime(baseNs)).toBe(refFmtTimestampTime(baseNs));
      expect(fmtTimestampIso(baseNs)).toBe(refFmtTimestampIso(baseNs));
    }
    for (let d = 0n; d < 55_000n; d += 19n) {
      const ns = d * dayNs + ((d * 3_723_456_789n) % dayNs);
      expect(fmtTimestampIso(ns)).toBe(refFmtTimestampIso(ns));
    }
    expect(fmtTimestampIso(-1_500_000_000n)).toBe(refFmtTimestampIso(-1_500_000_000n));
  });

  it('preserves parent links across distinct traces colliding on identical (thread_id, span_id) and matches orphan/top/attr/notes queries', () => {
    const attrsSpec = [
      { name: 'stage', kind: 'dict_u32' },
      { name: 'cpu_us', kind: 'f64' },
      { name: 'trigger', kind: 'utf8' },
    ] as const;
    const arenaA = new SpanArena({ capacity: 64, threadId: 77n, attributes: attrsSpec });
    const arenaB = new SpanArena({ capacity: 64, threadId: 78n, attributes: attrsSpec });

    const rootA = arenaA.openSpan({ traceId: 'trace-alpha', name: 'boot', timestampNs: 1_000_000_000n });
    if (!rootA.ok) throw new Error(rootA.error.message);
    const childA = arenaA.openSpan({
      traceId: 'trace-alpha',
      name: 'worker.step',
      parentSpanId: rootA.value.spanId,
      timestampNs: 1_002_000_000n,
    });
    if (!childA.ok) throw new Error(childA.error.message);
    arenaA.setAttr(childA.value.row, 'stage', 'compile');
    arenaA.setAttr(childA.value.row, 'cpu_us', 1500.0);
    arenaA.appendRow({
      spanId: childA.value.spanId,
      kind: 'info',
      message: 'compiled 42 modules in 15ms',
      timestampNs: 1_003_000_000n,
    });
    const orpA = arenaA.openSpan({ traceId: 'trace-orphan', name: 'stray.work', timestampNs: 1_004_000_000n });
    if (!orpA.ok) throw new Error(orpA.error.message);
    arenaA.finishSpan({ spanId: orpA.value.spanId, outcome: 'span-ok', timestampNs: 1_005_000_000n });
    arenaA.finishSpan({ spanId: childA.value.spanId, outcome: 'span-ok', timestampNs: 1_008_000_000n });
    arenaA.finishSpan({ spanId: rootA.value.spanId, outcome: 'span-ok', timestampNs: 1_010_000_000n });

    // arenaB uses the EXACT SAME threadId=77n and spanIds 1, 2 on a distinct trace!
    const rootB = arenaB.openSpan({ traceId: 'trace-beta', name: 'boot', timestampNs: 2_000_000_000n });
    if (!rootB.ok) throw new Error(rootB.error.message);
    const childB = arenaB.openSpan({
      traceId: 'trace-beta',
      name: 'worker.step',
      parentSpanId: rootB.value.spanId,
      timestampNs: 2_001_000_000n,
    });
    if (!childB.ok) throw new Error(childB.error.message);
    arenaB.setAttr(childB.value.row, 'stage', 'compile');
    arenaB.setAttr(childB.value.row, 'cpu_us', 2500.0);
    arenaB.appendRow({
      spanId: childB.value.spanId,
      kind: 'info',
      message: 'compiled 99 modules in 25ms',
      timestampNs: 2_002_000_000n,
    });
    arenaB.finishSpan({ spanId: childB.value.spanId, outcome: 'span-ok', timestampNs: 2_005_000_000n });
    arenaB.finishSpan({ spanId: rootB.value.spanId, outcome: 'span-ok', timestampNs: 2_010_000_000n });

    const batchA = arenaSliceToRecordBatch(arenaA, 0, arenaA.rowCount);
    const batchB = arenaSliceToRecordBatch(arenaB, 0, arenaB.rowCount);
    const sources = [
      encodeRecordBatchesToIpcStream(batchA.schema, [batchA]),
      encodeRecordBatchesToIpcStream(batchB.schema, [batchB]),
    ];

    const trA = queryTrace(sources, 'trace-alpha');
    const trB = queryTrace(sources, 'trace-beta');
    if (!trA.ok || !trB.ok) throw new Error('trace failed');
    expect(trA.value.nodes.map((n) => n.depth)).toEqual([0, 1]);
    expect(trB.value.nodes.map((n) => n.depth)).toEqual([0, 1]);
    expect(formatTraceReport(trA.value)).toContain('stage=compile');

    const topRes = queryTop(sources, 10);
    if (!topRes.ok) throw new Error(topRes.error.message);
    const bootTop = topRes.value.find((r) => r.name === 'boot');
    expect(bootTop?.count).toBe(2);
    expect(bootTop?.exclusiveMs).toBeCloseTo(10.0, 5);

    const attrRes = queryAttr(sources, 'stage');
    if (!attrRes.ok) throw new Error(attrRes.error.message);
    expect(attrRes.value).toHaveLength(1);
    expect(attrRes.value[0]?.count).toBe(2);

    const notesRes = queryNotes(sources, 'compiled');
    if (!notesRes.ok) throw new Error(notesRes.error.message);
    expect(notesRes.value.foldedRows).toHaveLength(1);
    expect(notesRes.value.foldedRows[0]?.foldedNote).toBe('compiled N modules in Nms');
    expect(notesRes.value.foldedRows[0]?.count).toBe(2);

    const orpRes = queryOrphans(sources, 'trace-alpha');
    if (!orpRes.ok) throw new Error(orpRes.error.message);
    expect(orpRes.value.orphans).toHaveLength(1);
    expect(orpRes.value.orphans[0]?.candidateParent?.name).toBe('worker.step');
  });
});
