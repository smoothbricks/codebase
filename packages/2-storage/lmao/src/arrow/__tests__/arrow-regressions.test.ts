import { describe, expect, spyOn, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { isStride } from '@smoothbricks/aspects';
import {
  ENTRY_TYPE_BUFFER_CAPACITY,
  ENTRY_TYPE_BUFFER_SPANS,
  ENTRY_TYPE_BUFFER_WRITES,
  ENTRY_TYPE_DEBUG,
  ENTRY_TYPE_ERROR,
  ENTRY_TYPE_FF_ACCESS,
  ENTRY_TYPE_FF_USAGE,
  ENTRY_TYPE_INFO,
  ENTRY_TYPE_NAMES as SYSTEM_ENTRY_TYPE_NAMES,
  ENTRY_TYPE_OP_DURATION_ERR,
  ENTRY_TYPE_OP_DURATION_MAX,
  ENTRY_TYPE_OP_DURATION_MIN,
  ENTRY_TYPE_OP_DURATION_OK,
  ENTRY_TYPE_OP_DURATION_TOTAL,
  ENTRY_TYPE_OP_ERRORS,
  ENTRY_TYPE_OP_EXCEPTIONS,
  ENTRY_TYPE_OP_INVOCATIONS,
  ENTRY_TYPE_PERIOD_START,
  ENTRY_TYPE_SPAN_ERR,
  ENTRY_TYPE_SPAN_EXCEPTION,
  ENTRY_TYPE_SPAN_OK,
  ENTRY_TYPE_SPAN_RETRY,
  ENTRY_TYPE_SPAN_START,
  ENTRY_TYPE_TRACE,
  ENTRY_TYPE_WARN,
} from '../../lib/schema/systemSchema.js';
import {
  ENTRY_TYPE_NAMES as ARROW_ENTRY_TYPE_NAMES,
  entryCodeToKind,
  entryKindToCode,
  SpanArena,
  Utf8StringSlab,
} from '../arena.js';
import {
  arenaSliceToRecordBatch,
  type ArrowColumnData,
  type ArrowRecordBatch,
  type ArrowSchema,
  decodeArrowIpcAuto,
  decodeArrowIpcFile,
  decodeArrowIpcStream,
  encodeArenaToIpcFile,
  encodeArenaToIpcStream,
  encodeRecordBatchesToIpcFile,
  encodeRecordBatchesToIpcStream,
  getUtf8Value,
} from '../arrow_ipc.js';
import {
  advanceWatermarkKernel,
  align8Kernel,
  allocateSpanIdKernel,
  bitmapByteLenKernel,
  bytesEqualSliceKernel,
  countNullsKernel,
  ENTRY_BUFFER_CAPACITY,
  ENTRY_BUFFER_SPANS,
  ENTRY_BUFFER_WRITES,
  ENTRY_DEBUG,
  ENTRY_ERROR,
  ENTRY_FF_ACCESS,
  ENTRY_FF_USAGE,
  ENTRY_INFO,
  ENTRY_NONE,
  ENTRY_OP_DURATION_ERR,
  ENTRY_OP_DURATION_MAX,
  ENTRY_OP_DURATION_MIN,
  ENTRY_OP_DURATION_OK,
  ENTRY_OP_DURATION_TOTAL,
  ENTRY_OP_ERRORS,
  ENTRY_OP_EXCEPTIONS,
  ENTRY_OP_INVOCATIONS,
  ENTRY_PERIOD_START,
  ENTRY_SIGNAL_ADMITTED,
  ENTRY_SIGNAL_ROUTED,
  ENTRY_SPAN_ERR,
  ENTRY_SPAN_EXCEPTION,
  ENTRY_SPAN_OK,
  ENTRY_SPAN_RETRY,
  ENTRY_SPAN_START,
  ENTRY_TRACE,
  ENTRY_WARN,
  getValidityBitKernel,
  hashUtf8SliceKernel,
  IPC_ERR_INVALID_FOOTER,
  isEndEntryTypeKernel,
  isFailedEntryTypeKernel,
  isNoteEntryTypeKernel,
  META_NEXT_SPAN_ID,
  reserveArenaRowKernel,
  setValidityBitKernel,
  sliceValidityBitmapKernel,
  validateArrowFileMagicKernel,
  validateIpcFrameHeaderKernel,
} from '../kernels.js';
import { queryTrace, queryTraces, summarizeNumericValues } from '../query_engine.js';
import { instantiateWasmKernels } from '../wasm-loader.js';

const PACKAGE_ROOT = resolve(import.meta.dir, '../../..');
const REPO_ROOT = resolve(PACKAGE_ROOT, '../..');

function buildEnvRecord(): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (v !== undefined) {
      out[k] = v;
    }
  }
  return out;
}

function findPythonWithPyarrow(): { readonly bin: string; readonly env: Record<string, string> } | null {
  const devenvPy = join(REPO_ROOT, 'tooling/direnv/.devenv/profile/bin/python3');
  const candidates: { bin: string; env: Record<string, string> }[] = [];
  if (existsSync(devenvPy)) {
    candidates.push({ bin: devenvPy, env: buildEnvRecord() });
  }
  candidates.push({ bin: 'python3', env: buildEnvRecord() });

  for (const c of candidates) {
    const probe = spawnSync(c.bin, ['-c', 'import pyarrow.ipc'], { env: c.env, encoding: 'utf8' });
    if (probe.status === 0) {
      return c;
    }
  }
  return null;
}

// ── 1. `@smoothbricks/aspects` Boundary Predicates & Hot Kernels ─────────────

// ── 7. Regression Tests (All 10 Must-Fix + 5 Hardening Verifications) ────────

describe('Arrow IPC, Arena, Query Engine & entry_type regressions', () => {
  test('decodes omitted FlatBuffers default is_signed=false as unsigned uint8 dictionary indices >= 128', () => {
    const enc = new TextEncoder();
    const dictCount = 160;
    const dictStrings: string[] = [];
    const offsets = new Int32Array(dictCount + 1);
    const chunks: Uint8Array[] = [];
    let bytePos = 0;
    for (let i = 0; i < dictCount; i += 1) {
      const s = `v${i.toString().padStart(3, '0')}`;
      dictStrings.push(s);
      const b = enc.encode(s);
      offsets[i] = bytePos;
      chunks.push(b);
      bytePos += b.byteLength;
    }
    offsets[dictCount] = bytePos;
    const dataBytes = new Uint8Array(bytePos);
    let p = 0;
    for (const c of chunks) {
      dataBytes.set(c, p);
      p += c.byteLength;
    }

    const indices = new Uint8Array([0, 127, 128, 129, 159]);
    const schema: ArrowSchema = {
      fields: [
        { name: 'label', type: { kind: 'dictionary', id: 0, indexType: 'uint8', valueType: 'utf8' }, nullable: false },
      ],
    };
    const batch: ArrowRecordBatch = {
      schema,
      numRows: indices.length,
      columns: [
        {
          field: schema.fields[0],
          length: indices.length,
          nullCount: 0,
          validity: null,
          values: indices,
          dictionary: { length: dictCount, offsets, dataBytes },
        },
      ],
    };

    const streamBytes = encodeRecordBatchesToIpcStream(schema, [batch]);
    const fileBytes = encodeRecordBatchesToIpcFile(schema, [batch]);
    for (const encoded of [streamBytes, fileBytes]) {
      const dec = decodeArrowIpcAuto(encoded);
      expect(dec.ok).toBe(true);
      if (!dec.ok) throw new Error(dec.error.message);
      const fieldType = dec.value.schema.fields[0].type;
      expect(fieldType).toEqual({ kind: 'dictionary', id: 0, indexType: 'uint8', valueType: 'utf8' });
      const col = dec.value.batches[0].columns[0];
      expect(getUtf8Value(col, 0)).toBe('v000');
      expect(getUtf8Value(col, 1)).toBe('v127');
      expect(getUtf8Value(col, 2)).toBe('v128');
      expect(getUtf8Value(col, 3)).toBe('v129');
      expect(getUtf8Value(col, 4)).toBe('v159');
    }
  });

  test('preserves same-length same-byte-size replacement dictionaries across batches in TS and pyarrow.ipc', () => {
    const enc = new TextEncoder();
    const makeDict = (words: readonly string[]) => {
      const offsets = new Int32Array(words.length + 1);
      const parts = words.map((w) => enc.encode(w));
      let pos = 0;
      for (let i = 0; i < parts.length; i += 1) {
        offsets[i] = pos;
        pos += parts[i].byteLength;
      }
      offsets[parts.length] = pos;
      const dataBytes = new Uint8Array(pos);
      let k = 0;
      for (const part of parts) {
        dataBytes.set(part, k);
        k += part.byteLength;
      }
      return { length: words.length, offsets, dataBytes };
    };

    const schema: ArrowSchema = {
      fields: [
        { name: 'name', type: { kind: 'dictionary', id: 0, indexType: 'uint32', valueType: 'utf8' }, nullable: false },
      ],
    };
    const dictA = makeDict(['alpha', 'bravo']);
    const dictB = makeDict(['delta', 'gamma']); // identical length (2) and byte length (10)!
    expect(dictA.length).toBe(dictB.length);
    expect(dictA.dataBytes.byteLength).toBe(dictB.dataBytes.byteLength);

    const batch0: ArrowRecordBatch = {
      schema,
      numRows: 2,
      columns: [
        {
          field: schema.fields[0],
          length: 2,
          nullCount: 0,
          validity: null,
          values: new Uint32Array([0, 1]),
          dictionary: dictA,
        },
      ],
    };
    const batch1: ArrowRecordBatch = {
      schema,
      numRows: 2,
      columns: [
        {
          field: schema.fields[0],
          length: 2,
          nullCount: 0,
          validity: null,
          values: new Uint32Array([0, 1]),
          dictionary: dictB,
        },
      ],
    };

    const streamBytes = encodeRecordBatchesToIpcStream(schema, [batch0, batch1]);
    const streamDec = decodeArrowIpcStream(streamBytes);
    expect(streamDec.ok).toBe(true);
    if (!streamDec.ok) throw new Error(streamDec.error.message);
    expect(getUtf8Value(streamDec.value.batches[0].columns[0], 0)).toBe('alpha');
    expect(getUtf8Value(streamDec.value.batches[0].columns[0], 1)).toBe('bravo');
    expect(getUtf8Value(streamDec.value.batches[1].columns[0], 0)).toBe('delta');
    expect(getUtf8Value(streamDec.value.batches[1].columns[0], 1)).toBe('gamma');

    const fileBytes = encodeRecordBatchesToIpcFile(schema, [batch0, batch1]);
    const fileDec = decodeArrowIpcFile(fileBytes);
    expect(fileDec.ok).toBe(true);
    if (!fileDec.ok) throw new Error(fileDec.error.message);
    expect(getUtf8Value(fileDec.value.batches[0].columns[0], 0)).toBe('alpha');
    expect(getUtf8Value(fileDec.value.batches[0].columns[0], 1)).toBe('bravo');
    expect(getUtf8Value(fileDec.value.batches[1].columns[0], 0)).toBe('delta');
    expect(getUtf8Value(fileDec.value.batches[1].columns[0], 1)).toBe('gamma');

    // Cross-oracle verification with pyarrow.ipc.open_stream & open_file
    const py = findPythonWithPyarrow();
    expect(py).not.toBeNull();
    if (py !== null) {
      const dir = mkdtempSync(join(tmpdir(), 'lmao-arrow-repdict-'));
      try {
        const sp = join(dir, 'rep.arrows');
        const fp = join(dir, 'rep.arrow');
        writeFileSync(sp, streamBytes);
        writeFileSync(fp, fileBytes);
        const pyCheck = `
import sys, pyarrow.ipc as ipc
with open(sys.argv[1], "rb") as f:
  t_s = ipc.open_stream(f).read_all()
with open(sys.argv[2], "rb") as f:
  t_f = ipc.open_file(f).read_all()
assert t_s["name"].to_pylist() == ["alpha", "bravo", "delta", "gamma"], t_s["name"].to_pylist()
assert t_f["name"].to_pylist() == ["alpha", "bravo", "delta", "gamma"], t_f["name"].to_pylist()
`;
        const run = spawnSync(py.bin, ['-c', pyCheck, sp, fp], { env: py.env, encoding: 'utf8' });
        if (run.status !== 0) {
          throw new Error(`pyarrow replacement-dict check failed:\n${run.stderr}`);
        }
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    }
  });

  test('Arrow entry_type codes and names match canonical systemSchema.ts 1-to-1 across all 0..26', () => {
    expect(ARROW_ENTRY_TYPE_NAMES.length).toBe(SYSTEM_ENTRY_TYPE_NAMES.length);
    expect(ARROW_ENTRY_TYPE_NAMES.length).toBe(27);

    const pairs: readonly (readonly [number, number])[] = [
      [ENTRY_NONE, 0],
      [ENTRY_SPAN_START, ENTRY_TYPE_SPAN_START],
      [ENTRY_SPAN_OK, ENTRY_TYPE_SPAN_OK],
      [ENTRY_SPAN_ERR, ENTRY_TYPE_SPAN_ERR],
      [ENTRY_SPAN_EXCEPTION, ENTRY_TYPE_SPAN_EXCEPTION],
      [ENTRY_SPAN_RETRY, ENTRY_TYPE_SPAN_RETRY],
      [ENTRY_TRACE, ENTRY_TYPE_TRACE],
      [ENTRY_DEBUG, ENTRY_TYPE_DEBUG],
      [ENTRY_INFO, ENTRY_TYPE_INFO],
      [ENTRY_WARN, ENTRY_TYPE_WARN],
      [ENTRY_ERROR, ENTRY_TYPE_ERROR],
      [ENTRY_FF_ACCESS, ENTRY_TYPE_FF_ACCESS],
      [ENTRY_FF_USAGE, ENTRY_TYPE_FF_USAGE],
      [ENTRY_PERIOD_START, ENTRY_TYPE_PERIOD_START],
      [ENTRY_OP_INVOCATIONS, ENTRY_TYPE_OP_INVOCATIONS],
      [ENTRY_OP_ERRORS, ENTRY_TYPE_OP_ERRORS],
      [ENTRY_OP_EXCEPTIONS, ENTRY_TYPE_OP_EXCEPTIONS],
      [ENTRY_OP_DURATION_TOTAL, ENTRY_TYPE_OP_DURATION_TOTAL],
      [ENTRY_OP_DURATION_OK, ENTRY_TYPE_OP_DURATION_OK],
      [ENTRY_OP_DURATION_ERR, ENTRY_TYPE_OP_DURATION_ERR],
      [ENTRY_OP_DURATION_MIN, ENTRY_TYPE_OP_DURATION_MIN],
      [ENTRY_OP_DURATION_MAX, ENTRY_TYPE_OP_DURATION_MAX],
      [ENTRY_BUFFER_WRITES, ENTRY_TYPE_BUFFER_WRITES],
      [ENTRY_BUFFER_SPANS, ENTRY_TYPE_BUFFER_SPANS],
      [ENTRY_BUFFER_CAPACITY, ENTRY_TYPE_BUFFER_CAPACITY],
      [ENTRY_SIGNAL_ADMITTED, SYSTEM_ENTRY_TYPE_NAMES.indexOf('signal-admitted')],
      [ENTRY_SIGNAL_ROUTED, SYSTEM_ENTRY_TYPE_NAMES.indexOf('signal-routed')],
    ];
    for (const [arrowCode, sysCode] of pairs) {
      expect(arrowCode).toBe(sysCode);
    }
    for (let i = 0; i < SYSTEM_ENTRY_TYPE_NAMES.length; i += 1) {
      expect<string>(ARROW_ENTRY_TYPE_NAMES[i]).toBe(SYSTEM_ENTRY_TYPE_NAMES[i]);
      const kind = entryCodeToKind(i);
      if (i === 0) {
        expect(kind).toBe('');
      } else {
        expect(kind).toBe(SYSTEM_ENTRY_TYPE_NAMES[i]);
        if (kind !== '') {
          expect(entryKindToCode(kind)).toBe(i);
        }
      }
    }
  });

  test('compactAfterFlush sorts open slots by ascending startRow so inverted slots never clobber attributes', () => {
    const arena = new SpanArena({
      capacity: 16,
      threadId: 501n,
      attributes: [
        { name: 'label', kind: 'utf8' },
        { name: 'seq', kind: 'u32' },
        { name: 'score', kind: 'f64' },
      ],
    });

    // Open S1 at slot 0 (row 0), S2 at slot 1 (row 1)
    const s1 = arena.openSpan({ traceId: 't-clobber', name: 'span-1', timestampNs: 1000n });
    expect(s1.ok).toBe(true);
    if (!s1.ok) throw new Error(s1.error.message);
    expect(arena.setAttr(s1.value.row, 'label', 'attr-s1').ok).toBe(true);
    expect(arena.setAttr(s1.value.row, 'seq', 101).ok).toBe(true);

    const s2 = arena.openSpan({ traceId: 't-clobber', name: 'span-2', timestampNs: 2000n });
    expect(s2.ok).toBe(true);
    if (!s2.ok) throw new Error(s2.error.message);
    expect(arena.setAttr(s2.value.row, 'label', 'attr-s2').ok).toBe(true);
    expect(arena.setAttr(s2.value.row, 'seq', 202).ok).toBe(true);
    expect(arena.setAttr(s2.value.row, 'score', 2.5).ok).toBe(true);

    // Close S1 (frees slot 0, appends end row at row 2)
    expect(arena.finishSpan({ spanId: s1.value.spanId, outcome: 'span-ok', timestampNs: 2500n }).ok).toBe(true);

    // Open S3: reuses slot 0 at row 3! Now slot 0 -> row 3, slot 1 -> row 1 (inverted order!).
    const s3 = arena.openSpan({ traceId: 't-clobber', name: 'span-3', timestampNs: 3000n });
    expect(s3.ok).toBe(true);
    if (!s3.ok) throw new Error(s3.error.message);
    expect(s3.value.row).toBe(3);
    expect(arena.setAttr(s3.value.row, 'label', 'attr-s3').ok).toBe(true);
    expect(arena.setAttr(s3.value.row, 'seq', 303).ok).toBe(true);
    expect(arena.setAttr(s3.value.row, 'score', 3.5).ok).toBe(true);

    // Flush all rows then compact in place
    expect(arena.flushBatch(false).ok).toBe(true);
    const compacted = arena.compactAfterFlush();
    expect(compacted.ok).toBe(true);
    if (!compacted.ok) throw new Error(compacted.error.message);
    expect(compacted.value).toBe(2);

    // Close S2 and S3 in the compacted slab and verify every attribute survived intact!
    expect(arena.finishSpan({ spanId: s2.value.spanId, outcome: 'span-ok', timestampNs: 4000n }).ok).toBe(true);
    expect(arena.finishSpan({ spanId: s3.value.spanId, outcome: 'span-ok', timestampNs: 5000n }).ok).toBe(true);

    const bytes = encodeArenaToIpcFile(arena);
    const tr = queryTrace([bytes], 't-clobber');
    expect(tr.ok).toBe(true);
    if (!tr.ok) throw new Error(tr.error.message);
    const byName = new Map(tr.value.nodes.map((n) => [n.span.name, n.span]));
    expect(byName.get('span-2')?.attrs.label).toEqual(['attr-s2']);
    expect(byName.get('span-2')?.attrs.seq).toEqual(['202']);
    expect(byName.get('span-2')?.attrs.score).toEqual(['2.5']);
    expect(byName.get('span-3')?.attrs.label).toEqual(['attr-s3']);
    expect(byName.get('span-3')?.attrs.seq).toEqual(['303']);
    expect(byName.get('span-3')?.attrs.score).toEqual(['3.5']);
  });

  test('compactAfterFlush refuses UNFLUSHED_ROWS without mutating unflushed state', () => {
    const arena = new SpanArena({ capacity: 16, threadId: 502n });
    const s1 = arena.openSpan({ traceId: 't-unflushed', name: 'keep-me', timestampNs: 1000n });
    expect(s1.ok).toBe(true);
    if (!s1.ok) throw new Error(s1.error.message);
    expect(arena.finishSpan({ spanId: s1.value.spanId, outcome: 'span-ok', timestampNs: 2000n }).ok).toBe(true);

    expect(arena.rowCount).toBe(2);
    expect(arena.flushWatermark).toBe(0);

    const refused = arena.compactAfterFlush();
    expect(refused.ok).toBe(false);
    if (!refused.ok) {
      expect(refused.error.code).toBe('UNFLUSHED_ROWS');
    }

    // Verify zero mutation: both unflushed rows remain completely intact!
    expect(arena.rowCount).toBe(2);
    expect(arena.flushWatermark).toBe(0);
    expect(arena.unflushedRowCount).toBe(2);
    const tr = queryTrace([encodeArenaToIpcStream(arena)], 't-unflushed');
    expect(tr.ok).toBe(true);
    if (!tr.ok) throw new Error(tr.error.message);
    expect(tr.value.nodes.length).toBe(1);
    expect(tr.value.nodes[0].span.name).toBe('keep-me');
  });

  test('arenaSliceToRecordBatch owns copied slices and dictionary safe across subsequent overwrites and compaction', () => {
    const arena = new SpanArena({
      capacity: 16,
      threadId: 503n,
      attributes: [
        { name: 'tag', kind: 'dict_u32' },
        { name: 'metric', kind: 'f64' },
        { name: 'hash4', kind: 'fixed_binary', byteWidth: 4 },
      ],
    });
    const s1 = arena.openSpan({ traceId: 'trace-orig', name: 'orig-span', timestampNs: 10_000n });
    expect(s1.ok).toBe(true);
    if (!s1.ok) throw new Error(s1.error.message);
    expect(arena.setAttr(s1.value.row, 'tag', 'orig-tag').ok).toBe(true);
    expect(arena.setAttr(s1.value.row, 'metric', 42.25).ok).toBe(true);
    expect(arena.setAttr(s1.value.row, 'hash4', new Uint8Array([0xde, 0xad, 0xbe, 0xef])).ok).toBe(true);
    expect(arena.finishSpan({ spanId: s1.value.spanId, outcome: 'span-ok', timestampNs: 20_000n }).ok).toBe(true);

    // Export batch0 and hold it in memory while mutating/compacting/overwriting the arena!
    const batch0 = arenaSliceToRecordBatch(arena, 0, arena.rowCount);
    expect(arena.flushBatch(false).ok).toBe(true);
    expect(arena.compactAfterFlush().ok).toBe(true);

    // Overwrite rows 0..1 and the string slab with completely different values
    const s2 = arena.openSpan({ traceId: 'trace-new', name: 'new-span-overwritten', timestampNs: 99_000n });
    expect(s2.ok).toBe(true);
    if (!s2.ok) throw new Error(s2.error.message);
    expect(arena.setAttr(s2.value.row, 'tag', 'new-tag-overwritten').ok).toBe(true);
    expect(arena.setAttr(s2.value.row, 'metric', -999.5).ok).toBe(true);
    expect(arena.setAttr(s2.value.row, 'hash4', new Uint8Array([0x11, 0x22, 0x33, 0x44])).ok).toBe(true);
    expect(arena.finishSpan({ spanId: s2.value.spanId, outcome: 'span-err', timestampNs: 100_000n }).ok).toBe(true);

    // Encode the held batch0 AFTER arena mutation and assert it still has the exact original data!
    const encodedOrig = encodeRecordBatchesToIpcFile(batch0.schema, [batch0]);
    const tr = queryTrace([encodedOrig], 'trace-orig');
    expect(tr.ok).toBe(true);
    if (!tr.ok) throw new Error(tr.error.message);
    expect(tr.value.nodes.length).toBe(1);
    expect(tr.value.nodes[0].span.name).toBe('orig-span');
    expect(tr.value.nodes[0].span.outcome).toBe('span-ok');
    expect(tr.value.nodes[0].span.attrs.tag).toEqual(['orig-tag']);
    expect(tr.value.nodes[0].span.attrs.metric).toEqual(['42.25']);
    expect(tr.value.nodes[0].span.attrs.hash4).toEqual(['deadbeef']);
  });

  test('default SpanArena instances receive unique non-zero 64-bit threadIds that never collide', () => {
    const a = new SpanArena({ capacity: 8 });
    const b = new SpanArena({ capacity: 8 });
    const c = new SpanArena({ capacity: 8 });
    expect(a.threadId > 0n).toBe(true);
    expect(b.threadId > 0n).toBe(true);
    expect(c.threadId > 0n).toBe(true);
    expect(a.threadId).not.toBe(b.threadId);
    expect(b.threadId).not.toBe(c.threadId);
    expect(a.threadId).not.toBe(c.threadId);

    const sa = a.openSpan({ traceId: 'trace-A', name: 'opA', timestampNs: 1000n });
    const sb = b.openSpan({ traceId: 'trace-B', name: 'opB', timestampNs: 2000n });
    expect(sa.ok && sb.ok).toBe(true);
    if (!sa.ok || !sb.ok) throw new Error('openSpan failed');
    expect(a.finishSpan({ spanId: sa.value.spanId, outcome: 'span-ok', timestampNs: 1500n }).ok).toBe(true);
    expect(b.finishSpan({ spanId: sb.value.spanId, outcome: 'span-ok', timestampNs: 2500n }).ok).toBe(true);

    const traces = queryTraces([encodeArenaToIpcFile(a), encodeArenaToIpcStream(b)]);
    expect(traces.ok).toBe(true);
    if (!traces.ok) throw new Error(traces.error.message);
    expect(traces.value.length).toBe(2);
    expect(traces.value.map((t) => t.traceId).sort()).toEqual(['trace-A', 'trace-B']);
  });

  test('query engine never merges non-start or orphan rows across distinct traces sharing (thread_id, span_id)', () => {
    // Construct a stream where trace-A opens (tid=99n, sid=1) and trace-B emits a `span-err` row
    // with the exact same (tid=99n, sid=1) WITHOUT a `span-start` row in trace-B.
    const schema: ArrowSchema = {
      fields: [
        { name: 'timestamp', type: { kind: 'timestamp', unit: 'ns' }, nullable: false },
        { name: 'trace_id', type: { kind: 'utf8' }, nullable: false },
        { name: 'thread_id', type: { kind: 'uint64' }, nullable: false },
        { name: 'span_id', type: { kind: 'uint32' }, nullable: false },
        { name: 'entry_type', type: { kind: 'utf8' }, nullable: false },
        { name: 'message', type: { kind: 'utf8' }, nullable: true },
      ],
    };
    const makeUtf8Col = (field: ArrowSchema['fields'][number], values: readonly string[]): ArrowColumnData => {
      const enc = new TextEncoder();
      const offsets = new Int32Array(values.length + 1);
      const parts = values.map((v) => enc.encode(v));
      let pos = 0;
      for (let i = 0; i < parts.length; i += 1) {
        offsets[i] = pos;
        pos += parts[i].byteLength;
      }
      offsets[parts.length] = pos;
      const dataBytes = new Uint8Array(pos);
      let k = 0;
      for (const part of parts) {
        dataBytes.set(part, k);
        k += part.byteLength;
      }
      return { field, length: values.length, nullCount: 0, validity: null, offsets, dataBytes };
    };

    const batch: ArrowRecordBatch = {
      schema,
      numRows: 2,
      columns: [
        { field: schema.fields[0], length: 2, nullCount: 0, validity: null, values: new BigInt64Array([1000n, 2000n]) },
        makeUtf8Col(schema.fields[1], ['trace-A', 'trace-B']),
        { field: schema.fields[2], length: 2, nullCount: 0, validity: null, values: new BigUint64Array([99n, 99n]) },
        { field: schema.fields[3], length: 2, nullCount: 0, validity: null, values: new Uint32Array([1, 1]) },
        makeUtf8Col(schema.fields[4], ['span-start', 'span-err']),
        makeUtf8Col(schema.fields[5], ['opA', 'boom-from-B']),
      ],
    };

    const bytes = encodeRecordBatchesToIpcStream(schema, [batch]);
    const res = queryTraces([bytes]);
    expect(res.ok).toBe(false);
    if (!res.ok) {
      expect(res.error.code).toBe('SHARED_SPAN_KEY');
    }

    // Also verify reverse ordering: orphan end in trace-A followed by span-start in trace-B
    const reverseBatch: ArrowRecordBatch = {
      schema,
      numRows: 2,
      columns: [
        { field: schema.fields[0], length: 2, nullCount: 0, validity: null, values: new BigInt64Array([1000n, 2000n]) },
        makeUtf8Col(schema.fields[1], ['trace-A', 'trace-B']),
        { field: schema.fields[2], length: 2, nullCount: 0, validity: null, values: new BigUint64Array([99n, 99n]) },
        { field: schema.fields[3], length: 2, nullCount: 0, validity: null, values: new Uint32Array([1, 1]) },
        makeUtf8Col(schema.fields[4], ['span-err', 'span-start']),
        makeUtf8Col(schema.fields[5], ['orphan-end-A', 'opB']),
      ],
    };
    const revRes = queryTraces([encodeRecordBatchesToIpcStream(schema, [reverseBatch])]);
    expect(revRes.ok).toBe(false);
    if (!revRes.ok) {
      expect(revRes.error.code).toBe('SHARED_SPAN_KEY');
    }
  });

  test('restateOpenSpans is atomic on ARENA_FULL and string slab compaction survives 50+ rotations', () => {
    // 1. Atomic restateOpenSpans on ARENA_FULL
    const small = new SpanArena({ capacity: 4, threadId: 601n });
    const a = small.openSpan({ traceId: 't-atomic', name: 'op1', timestampNs: 100n });
    const b = small.openSpan({ traceId: 't-atomic', name: 'op2', timestampNs: 200n });
    expect(a.ok && b.ok).toBe(true);
    if (!a.ok || !b.ok) throw new Error('open failed');
    expect(small.appendRow({ spanId: a.value.spanId, kind: 'info', timestampNs: 250n, message: 'note' }).ok).toBe(true);
    expect(small.rowCount).toBe(3);

    // Only 1 row free, but 2 open spans need restating -> MUST fail atomically with 0 rows appended!
    const restate = small.restateOpenSpans();
    expect(restate.ok).toBe(false);
    if (!restate.ok) {
      expect(restate.error.code).toBe('ARENA_FULL');
    }
    expect(small.rowCount).toBe(3);
    const openList = small.listOpenSpans();
    expect(openList.map((o) => o.startRow).sort((x, y) => x - y)).toEqual([0, 1]);

    // 2. String slab compaction across 50 flush+compact rotations exceeding initial string slab capacity
    const rot = new SpanArena({
      capacity: 16,
      threadId: 602n,
      stringBytes: 512,
      maxStrings: 32,
      attributes: [{ name: 'payload', kind: 'utf8' }],
    });
    const longLived = rot.openSpan({ traceId: 'trace-long-lived', name: 'supervisor', timestampNs: 1000n });
    expect(longLived.ok).toBe(true);
    if (!longLived.ok) throw new Error(longLived.error.message);
    expect(rot.setAttr(longLived.value.row, 'payload', 'sticky-open-attr').ok).toBe(true);

    // 50 rotations * ~100 bytes/rotation = ~5,000 bytes & 150+ unique strings >> 512 bytes / 32 strings!
    for (let i = 0; i < 50; i += 1) {
      const s = rot.openSpan({
        traceId: `trace-rot-${i.toString().padStart(3, '0')}`,
        name: `ephemeral-op-${i.toString().padStart(3, '0')}`,
        timestampNs: BigInt(2000 + i * 100),
      });
      expect(s.ok).toBe(true);
      if (!s.ok) throw new Error(`rotation ${i} openSpan failed: ${s.error.message}`);
      expect(rot.setAttr(s.value.row, 'payload', `ephemeral-payload-${i}-xxxxxxxxxxxxxxxx`).ok).toBe(true);
      expect(
        rot.finishSpan({
          spanId: s.value.spanId,
          outcome: 'span-ok',
          timestampNs: BigInt(2050 + i * 100),
        }).ok,
      ).toBe(true);
      expect(rot.flushBatch(false).ok).toBe(true);
      const cmp = rot.compactAfterFlush();
      expect(cmp.ok).toBe(true);
      if (!cmp.ok) throw new Error(`rotation ${i} compact failed: ${cmp.error.message}`);
      expect(cmp.value).toBe(1);
    }

    // Finish the long-lived span and confirm its traceId, name, and string attribute survived all 50 rotations!
    expect(rot.finishSpan({ spanId: longLived.value.spanId, outcome: 'span-ok', timestampNs: 99_999n }).ok).toBe(true);
    const decoded = queryTrace([encodeArenaToIpcFile(rot)], 'trace-long-lived');
    expect(decoded.ok).toBe(true);
    if (!decoded.ok) throw new Error(decoded.error.message);
    expect(decoded.value.nodes.length).toBe(1);
    expect(decoded.value.nodes[0].span.name).toBe('supervisor');
    expect(decoded.value.nodes[0].span.attrs.payload).toEqual(['sticky-open-attr']);
  });

  test('query engine returns MISSING_CORE_COLUMN when required core columns are absent', () => {
    const schema: ArrowSchema = {
      fields: [
        { name: 'timestamp', type: { kind: 'timestamp', unit: 'ns' }, nullable: false },
        { name: 'span_id', type: { kind: 'uint32' }, nullable: false },
      ],
    };
    const batch: ArrowRecordBatch = {
      schema,
      numRows: 1,
      columns: [
        { field: schema.fields[0], length: 1, nullCount: 0, validity: null, values: new BigInt64Array([1000n]) },
        { field: schema.fields[1], length: 1, nullCount: 0, validity: null, values: new Uint32Array([1]) },
      ],
    };

    for (const bytes of [
      encodeRecordBatchesToIpcStream(schema, [batch]),
      encodeRecordBatchesToIpcFile(schema, [batch]),
    ]) {
      const res = queryTraces([bytes]);
      expect(res.ok).toBe(false);
      if (!res.ok) {
        expect(res.error.code).toBe('MISSING_CORE_COLUMN');
      }
    }
  });

  test('numeric hazards: constructor validation, footer overflow check, and span_id exhaustion refusal', () => {
    // 1. Constructor bounds
    expect(() => new SpanArena({ capacity: 0 })).toThrow(RangeError);
    expect(() => new SpanArena({ capacity: -4 })).toThrow(RangeError);
    expect(() => new SpanArena({ capacity: 1.5 })).toThrow(RangeError);
    expect(() => new SpanArena({ capacity: Number.NaN })).toThrow(RangeError);
    expect(() => new SpanArena({ capacity: 0x2000_0000 })).toThrow(RangeError);
    expect(() => new SpanArena({ maxStrings: 0 })).toThrow(RangeError);
    expect(() => new SpanArena({ stringBytes: -1 })).toThrow(RangeError);
    expect(() => new SpanArena({ maxOpenSpans: 0 })).toThrow(RangeError);
    expect(() => new SpanArena({ threadId: 0n })).toThrow(RangeError);
    expect(() => new SpanArena({ attributes: [{ name: 'bad', kind: 'fixed_binary', byteWidth: 0 }] })).toThrow(
      RangeError,
    );
    expect(() => new Utf8StringSlab(0, 16)).toThrow(RangeError);
    expect(() => new Utf8StringSlab(64, 0x1000_0000)).toThrow(RangeError);

    // 2. validateArrowFileMagicKernel signed 32-bit overflow guard on footerSize + 18
    const crafted = new Uint8Array(20);
    // Leading "ARROW1"
    crafted.set([0x41, 0x52, 0x52, 0x4f, 0x57, 0x31], 0);
    // Trailing "ARROW1" at offset 14..20
    crafted.set([0x41, 0x52, 0x52, 0x4f, 0x57, 0x31], 14);
    const dv = new DataView(crafted.buffer);
    // footerSize = 0x7ffffff5: (footerSize + 18) | 0 would overflow to -2147483641 <= 20!
    dv.setInt32(10, 0x7fff_fff5, true);
    expect(validateArrowFileMagicKernel(crafted, dv, crafted.byteLength)).toBe(IPC_ERR_INVALID_FOOTER);

    // 3. allocateSpanIdKernel refuses overflow instead of wrapping back to 1
    const arena = new SpanArena({ capacity: 8, threadId: 701n });
    arena.meta[META_NEXT_SPAN_ID] = 0x7fff_fffe;
    expect(allocateSpanIdKernel(arena.meta)).toBe(0x7fff_fffe);
    expect(allocateSpanIdKernel(arena.meta)).toBe(-1);
    expect(arena.meta[META_NEXT_SPAN_ID]).toBe(0x7fff_ffff);

    const exhausted = arena.openSpan({ traceId: 't-exhaust', name: 'never', timestampNs: 1000n });
    expect(exhausted.ok).toBe(false);
    if (!exhausted.ok) {
      expect(exhausted.error.code).toBe('SPAN_ID_EXHAUSTED');
    }
    expect(arena.rowCount).toBe(0);
  });

  test('refuses IPC File dictionary index-width overflow on uint8, int8, uint16, and int16 boundaries', () => {
    const enc = new TextEncoder();
    const buildDict = (prefix: string, count: number) => {
      const offsets = new Int32Array(count + 1);
      const chunks: Uint8Array[] = [];
      let pos = 0;
      for (let i = 0; i < count; i += 1) {
        const b = enc.encode(`${prefix}${i}`);
        chunks[i] = b;
        offsets[i] = pos;
        pos += b.byteLength;
      }
      offsets[count] = pos;
      const dataBytes = new Uint8Array(pos);
      let p = 0;
      for (let i = 0; i < count; i += 1) {
        dataBytes.set(chunks[i], p);
        p += chunks[i].byteLength;
      }
      return { length: count, offsets, dataBytes };
    };

    const makeBatch = (
      schema: ArrowSchema,
      indexType: 'uint8' | 'int8' | 'uint16' | 'int16',
      dict: { readonly length: number; readonly offsets: Int32Array; readonly dataBytes: Uint8Array },
      lastIndex: number,
    ): ArrowRecordBatch => {
      const values =
        indexType === 'uint8'
          ? new Uint8Array([0, lastIndex])
          : indexType === 'int8'
            ? new Int8Array([0, lastIndex])
            : indexType === 'uint16'
              ? new Uint16Array([0, lastIndex])
              : new Int16Array([0, lastIndex]);
      return {
        schema,
        numRows: 2,
        columns: [
          {
            field: schema.fields[0],
            length: 2,
            nullCount: 0,
            validity: null,
            values,
            dictionary: dict,
          },
        ],
      };
    };

    const cases: readonly {
      readonly indexType: 'uint8' | 'int8' | 'uint16' | 'int16';
      readonly fitA: number;
      readonly fitB: number;
      readonly overA: number;
      readonly overB: number;
    }[] = [
      { indexType: 'uint8', fitA: 128, fitB: 128, overA: 140, overB: 140 }, // 256 fits (0..255); 280 overflows
      { indexType: 'int8', fitA: 64, fitB: 64, overA: 70, overB: 70 }, // 128 fits (0..127); 140 overflows
      { indexType: 'uint16', fitA: 32768, fitB: 32768, overA: 33000, overB: 33000 }, // 65536 fits; 66000 overflows
      { indexType: 'int16', fitA: 16384, fitB: 16384, overA: 17000, overB: 17000 }, // 32768 fits; 34000 overflows
    ];

    for (const tc of cases) {
      const schema: ArrowSchema = {
        fields: [
          {
            name: 'k',
            type: { kind: 'dictionary', id: 0, indexType: tc.indexType, valueType: 'utf8' },
            nullable: false,
          },
        ],
      };

      // Exact boundary (cumulative length === maxCapacity): must succeed and round-trip without wrap!
      const fitDictA = buildDict('a', tc.fitA);
      const fitDictB = buildDict('b', tc.fitB);
      const fitBytes = encodeRecordBatchesToIpcFile(schema, [
        makeBatch(schema, tc.indexType, fitDictA, tc.fitA - 1),
        makeBatch(schema, tc.indexType, fitDictB, tc.fitB - 1),
      ]);
      const fitDec = decodeArrowIpcFile(fitBytes);
      expect(fitDec.ok).toBe(true);
      if (!fitDec.ok) throw new Error(fitDec.error.message);
      expect(getUtf8Value(fitDec.value.batches[0].columns[0], 1)).toBe(`a${tc.fitA - 1}`);
      expect(getUtf8Value(fitDec.value.batches[1].columns[0], 1)).toBe(`b${tc.fitB - 1}`);

      // Overflow boundary (cumulative length > maxCapacity): must refuse with RangeError (never silently wrap!)
      const overDictA = buildDict('a', tc.overA);
      const overDictB = buildDict('b', tc.overB);
      expect(() =>
        encodeRecordBatchesToIpcFile(schema, [
          makeBatch(schema, tc.indexType, overDictA, tc.overA - 1),
          makeBatch(schema, tc.indexType, overDictB, tc.overB - 1),
        ]),
      ).toThrow(RangeError);
    }
  });
});

// ── 8. Owned dictionaries, phase claims, pinned kernel toolchain, 16-export parity ──

/** Deterministic byte source for parity inputs. */
function parityBytes(seed: number, length: number): Uint8Array {
  const out = new Uint8Array(length);
  let state = seed >>> 0;
  for (let i = 0; i < length; i += 1) {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = Math.imul(state ^ (state >>> 15), state | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    out[i] = ((t ^ (t >>> 14)) >>> 0) & 0xff;
  }
  return out;
}

describe('exported record batches own their dictionaries (flush)', () => {
  test('mutating a held batch entry_type dictionary never changes a later batch', () => {
    const arena = new SpanArena({ capacity: 8, threadId: 811n });
    const span = arena.openSpan({ traceId: 'trace-dict', name: 'dict-span', timestampNs: 1_000n });
    expect(span.ok).toBe(true);

    const held = arenaSliceToRecordBatch(arena, 0, arena.rowCount);
    const heldEntryType = held.columns[6];
    expect(heldEntryType.field.name).toBe('entry_type');
    const heldDictionary = heldEntryType.dictionary;
    if (heldDictionary === undefined) throw new Error('entry_type column carries no dictionary');
    heldDictionary.dataBytes[0] = 0x58; // 'X'
    heldDictionary.offsets[1] = 0;

    const fresh = arenaSliceToRecordBatch(arena, 0, arena.rowCount);
    expect(getUtf8Value(fresh.columns[6], 0)).toBe('span-start');
    const decoded = decodeArrowIpcStream(encodeArenaToIpcStream(arena));
    expect(decoded.ok).toBe(true);
    if (!decoded.ok) throw new Error(decoded.error.message);
    expect(getUtf8Value(decoded.value.batches[0].columns[6], 0)).toBe('span-start');
  });
});

describe('arena phase claims (startup slabs, warmed entry write, overflow/slow path)', () => {
  test('intern encodes any string of at most 4096 UTF-8 bytes into the reusable scratch; larger strings take the overflow path', () => {
    const slab = new Utf8StringSlab(65_536, 64);
    const ascii2k = 'a'.repeat(2048);
    const exact4096 = `${'€'.repeat(1365)}a`; // 1365 * 3 + 1 = 4096 UTF-8 bytes
    const over4097 = `${'€'.repeat(1365)}ab`; // 4097 UTF-8 bytes
    const encodeSpy = spyOn(TextEncoder.prototype, 'encode');
    try {
      const idAscii = slab.intern(ascii2k);
      const idExact = slab.intern(exact4096);
      expect(encodeSpy).toHaveBeenCalledTimes(0);
      const idOver = slab.intern(over4097);
      expect(encodeSpy).toHaveBeenCalledTimes(1);
      expect(slab.intern(over4097)).toBe(idOver);
      expect(slab.decode(idAscii)).toBe(ascii2k);
      expect(slab.decode(idExact)).toBe(exact4096);
      expect(slab.decode(idOver)).toBe(over4097);
    } finally {
      encodeSpy.mockRestore();
    }
  });

  test('warmed writes reuse the startup slabs up to capacity and refuse instead of growing', () => {
    const arena = new SpanArena({ capacity: 6, threadId: 812n, attributes: [{ name: 'metric', kind: 'f64' }] });
    const slabs = [
      arena.timestamps,
      arena.entryTypes,
      arena.spanIds,
      arena.messageIds,
      arena.strings.bytes,
      arena.strings.offsets,
      arena.strings.scratch,
    ];
    const buffers = slabs.map((slab) => slab.buffer);
    const lengths = slabs.map((slab) => slab.byteLength);
    const span = arena.openSpan({ traceId: 'trace-slab', name: 'slab-span', timestampNs: 1n });
    if (!span.ok) throw new Error(span.error.message);
    for (let i = 0; i < 5; i += 1) {
      const row = arena.appendRow({
        spanId: span.value.spanId,
        kind: 'info',
        timestampNs: BigInt(i + 2),
        message: 'm',
      });
      if (!row.ok) throw new Error(row.error.message);
      expect(arena.setAttr(row.value, 'metric', i).ok).toBe(true);
    }
    const full = arena.appendRow({ spanId: span.value.spanId, kind: 'info', timestampNs: 99n, message: 'm' });
    expect(full.ok).toBe(false);
    if (!full.ok) expect(full.error.code).toBe('ARENA_FULL');
    expect(arena.rowCount).toBe(6);
    expect(slabs.map((slab) => slab.buffer)).toEqual(buffers);
    expect(slabs.map((slab) => slab.byteLength)).toEqual(lengths);
  });
});

describe('scriptc/WASM32 kernels match the TypeScript kernels on all 16 exports', () => {
  test('every compiled function export agrees with its TypeScript kernel on results and on written memory', async () => {
    const raw = readFileSync(join(PACKAGE_ROOT, 'dist', 'wasm', 'kernels.wasm'));
    const bytes = new Uint8Array(raw.byteLength);
    bytes.set(raw);
    const loaded = await instantiateWasmKernels(bytes);
    if (!loaded.ok) throw new Error(loaded.error.message);
    const wasmExports = loaded.value.instance.exports;
    const memory = wasmExports.memory;
    if (!(memory instanceof WebAssembly.Memory)) throw new Error('kernels.wasm exports no memory');

    // scriptc passes a typed array or DataView as a pointer to its object header; the header's
    // word at +12 is the address of the first element. The views live in a page grown for this test.
    const HEADER_BYTES = 16;
    const DATA_POINTER_OFFSET = 12;
    const base = memory.grow(1) * 65_536;
    let top = base;
    const covered = new Set<string>();
    const call = (name: string, ...args: number[]): number => {
      const fn = wasmExports[name];
      if (typeof fn !== 'function') throw new Error(`kernels.wasm exports no function ${name}`);
      covered.add(name);
      const out: unknown = Reflect.apply(fn, undefined, args);
      return typeof out === 'number' ? out : Number.NaN;
    };
    /** Copy `source` into linear memory behind a fresh view header; returns the header and data addresses. */
    const place = (source: Uint8Array): { readonly view: number; readonly data: number } => {
      const view = top;
      const data = view + HEADER_BYTES;
      top = (data + source.byteLength + 7) & ~7;
      const heap = new Uint8Array(memory.buffer);
      heap.fill(0, view, top);
      heap.set(source, data);
      new DataView(memory.buffer).setInt32(view + DATA_POINTER_OFFSET, data, true);
      return { view, data };
    };
    const readBack = (data: number, length: number): Uint8Array =>
      new Uint8Array(memory.buffer).slice(data, data + length);
    const reset = (): void => {
      top = base;
    };
    const asBytes = (words: Int32Array): Uint8Array => new Uint8Array(words.buffer.slice(0));

    // Scalars.
    for (const n of [0, 1, 2, 7, 8, 9, 15, 16, 17, 63, 64, 1023, 1024, 65535, -5]) {
      expect(call('align8Kernel', n)).toBe(align8Kernel(n));
      expect(call('bitmapByteLenKernel', n)).toBe(bitmapByteLenKernel(n));
    }
    for (let code = -1; code <= 99; code += 1) {
      expect(call('isEndEntryTypeKernel', code)).toBe(isEndEntryTypeKernel(code));
      expect(call('isFailedEntryTypeKernel', code)).toBe(isFailedEntryTypeKernel(code));
      expect(call('isNoteEntryTypeKernel', code)).toBe(isNoteEntryTypeKernel(code));
    }

    // Validity bitmaps: set, get, count.
    {
      reset();
      const expected = parityBytes(1, 8);
      const placed = place(expected);
      const choices = parityBytes(2, 64);
      for (let row = 0; row < 64; row += 1) {
        const valid = choices[row] & 1;
        call('setValidityBitKernel', placed.view, row, valid);
        setValidityBitKernel(expected, row, valid);
        expect(readBack(placed.data, 8)).toEqual(expected);
      }
      for (let row = 0; row < 64; row += 1) {
        expect(call('getValidityBitKernel', placed.view, row)).toBe(getValidityBitKernel(expected, row));
      }
      for (let rows = 0; rows <= 64; rows += 1) {
        expect(call('countNullsKernel', placed.view, rows)).toBe(countNullsKernel(expected, rows));
      }
    }

    // Validity bitmap slices.
    for (const [startRow, count] of [
      [0, 0],
      [0, 1],
      [0, 8],
      [3, 13],
      [7, 64],
      [9, 100],
      [64, 64],
      [1, 127],
    ]) {
      reset();
      const source = parityBytes(3, 16);
      const expectedDst = new Uint8Array(16).fill(0xff);
      const src = place(source);
      const dst = place(expectedDst);
      expect(call('sliceValidityBitmapKernel', src.view, startRow, count, dst.view)).toBe(
        sliceValidityBitmapKernel(source, startRow, count, expectedDst),
      );
      expect(readBack(dst.data, 16)).toEqual(expectedDst);
      expect(readBack(src.data, 16)).toEqual(source);
    }

    // String slab kernels.
    {
      reset();
      const text = new TextEncoder().encode('span-start ✓ trace/éß\u0000 tail-0123456789');
      const a = place(text);
      const same = place(text);
      const differing = text.slice();
      differing[text.length - 3] ^= 0x40;
      const other = place(differing);
      for (const [off, len] of [
        [0, 0],
        [0, 1],
        [0, text.length],
        [5, 11],
        [text.length - 4, 4],
        [text.length - 2, 2],
      ]) {
        expect(call('hashUtf8SliceKernel', a.view, off, len)).toBe(hashUtf8SliceKernel(text, off, len));
        expect(call('bytesEqualSliceKernel', a.view, off, same.view, off, len)).toBe(
          bytesEqualSliceKernel(text, off, text, off, len),
        );
        expect(call('bytesEqualSliceKernel', a.view, off, other.view, off, len)).toBe(
          bytesEqualSliceKernel(text, off, differing, off, len),
        );
      }
      expect(call('bytesEqualSliceKernel', a.view, 0, a.view, 1, 8)).toBe(bytesEqualSliceKernel(text, 0, text, 1, 8));
    }

    // Arena metadata kernels: results and the metadata they leave behind.
    const metaStates: readonly (readonly number[])[] = [
      [0, 4, 1, 0, 0, 0, 0, 0],
      [3, 4, 9, 1, 0, 0, 2, 5],
      [4, 4, 0x7fff_fffe, 4, 0, 0, 0, 0x7fff_ffff],
      [5, 4, 0x7fff_ffff, 9, 0, 0, 0, 3],
      [2, 2, 0, 0, 0, 0, 0, -1],
      [7, 9, -3, 2, 0, 0, 1, 41],
    ];
    const metaKernels = [
      ['reserveArenaRowKernel', reserveArenaRowKernel],
      ['allocateSpanIdKernel', allocateSpanIdKernel],
      ['advanceWatermarkKernel', advanceWatermarkKernel],
    ] as const;
    for (const state of metaStates) {
      for (const [name, kernel] of metaKernels) {
        reset();
        const expected = Int32Array.from(state);
        const placed = place(asBytes(expected));
        // Twice: the second call sees the state the first one wrote.
        for (let round = 0; round < 2; round += 1) {
          expect(call(name, placed.view)).toBe(kernel(expected));
          expect(readBack(placed.data, 32)).toEqual(asBytes(expected));
        }
      }
    }

    // IPC frame header validation.
    {
      const frame = (continuation: number, metadataLength: number, total: number): Uint8Array => {
        const out = parityBytes(4, total);
        const dv = new DataView(out.buffer);
        if (total >= 12) {
          dv.setInt32(4, continuation, true);
          dv.setInt32(8, metadataLength, true);
        }
        return out;
      };
      const frames = [
        frame(-1, 16, 64),
        frame(-1, 0, 64),
        frame(-1, -8, 64),
        frame(-1, 12, 64),
        frame(-1, 56, 64),
        frame(-1, 48, 64),
        frame(7, 16, 64),
        frame(-1, 16, 11),
      ];
      for (const source of frames) {
        for (const [offset, length] of [
          [4, source.length],
          [4, 11],
          [4, 12],
          [-1, source.length],
          [0, source.length],
          [source.length - 7, source.length],
        ]) {
          reset();
          const placed = place(source);
          expect(call('validateIpcFrameHeaderKernel', placed.view, offset, length)).toBe(
            validateIpcFrameHeaderKernel(new DataView(source.buffer), offset, length),
          );
        }
      }
    }

    // Arrow file magic and footer validation.
    {
      const file = (length: number, footerSize: number, corrupt: number): Uint8Array => {
        const out = parityBytes(5, Math.max(length, 1));
        if (length >= 18) {
          out.set([0x41, 0x52, 0x52, 0x4f, 0x57, 0x31, 0, 0], 0);
          out.set([0x41, 0x52, 0x52, 0x4f, 0x57, 0x31], length - 6);
          new DataView(out.buffer).setInt32(length - 10, footerSize, true);
          if (corrupt >= 0) out[corrupt] ^= 0x01;
        }
        return out;
      };
      const files: readonly (readonly [Uint8Array, number])[] = [
        [file(64, 24, -1), 64],
        [file(64, 46, -1), 64],
        [file(64, 47, -1), 64],
        [file(64, 0, -1), 64],
        [file(64, -4, -1), 64],
        [file(64, 24, 0), 64],
        [file(64, 24, 5), 64],
        [file(64, 24, 58), 64],
        [file(64, 24, 63), 64],
        [file(18, 1, -1), 18],
        [file(19, 1, -1), 19],
        [file(64, 24, -1), 17],
        [file(64, 24, -1), 40],
      ];
      for (const [source, length] of files) {
        reset();
        const placed = place(source);
        expect(call('validateArrowFileMagicKernel', placed.view, placed.view, length)).toBe(
          validateArrowFileMagicKernel(source, new DataView(source.buffer), length),
        );
      }
    }

    // Parity above covers every function the binary exports: a kernel added to the build fails here until it is compared.
    const compiled = Object.keys(wasmExports).filter((name) => typeof wasmExports[name] === 'function');
    expect(compiled.length).toBe(16);
    expect([...covered].sort()).toEqual(compiled.sort());
  });

  test('verifies fused 32-bit SWAR sliceValidityBitmapKernel and 4-byte bytesEqualSliceKernel across all word/bit alignments', () => {
    const totalBits = 200;
    const src = new Uint8Array(Math.ceil(totalBits / 8) + 2);
    for (let i = 0; i < src.length; i++) {
      src[i] = ((i * 73 + 19) ^ (i >>> 1)) & 0xff;
    }
    for (let startRow = 0; startRow <= 24; startRow++) {
      for (let count = 0; count <= 105; count += count < 16 ? 1 : 7) {
        const dst = new Uint8Array(Math.ceil(Math.max(count, 1) / 8) + 1);
        dst.fill(0xaa);
        const nulls = sliceValidityBitmapKernel(src, startRow, count, dst);
        let expectedNulls = 0;
        for (let r = 0; r < count; r++) {
          const wantBit = getValidityBitKernel(src, startRow + r);
          const gotBit = getValidityBitKernel(dst, r);
          expect(gotBit).toBe(wantBit);
          if (wantBit === 0) expectedNulls++;
        }
        expect(nulls).toBe(expectedNulls);
      }
    }

    const bufA = new Uint8Array(96);
    const bufB = new Uint8Array(96);
    for (let i = 0; i < 96; i++) {
      const v = (i * 41 + 7) & 0xff;
      bufA[i] = v;
      bufB[i] = v;
    }
    for (const aOff of [0, 1, 2, 3, 5]) {
      for (const bOff of [0, 1, 2, 3, 7]) {
        for (let len = 0; len <= 40; len++) {
          bufB.set(bufA.subarray(aOff, aOff + len), bOff);
          expect(bytesEqualSliceKernel(bufA, aOff, bufB, bOff, len)).toBe(1);
          if (len > 0) {
            const pos = bOff + len - 1;
            bufB[pos] ^= 1;
            expect(bytesEqualSliceKernel(bufA, aOff, bufB, bOff, len)).toBe(0);
            bufB[pos] ^= 1;
            bufB[bOff] ^= 0x80;
            expect(bytesEqualSliceKernel(bufA, aOff, bufB, bOff, len)).toBe(0);
            bufB[bOff] ^= 0x80;
          }
        }
      }
    }
  });

  test('summarizes numeric slices in O(1)/O(log N) via @smoothbricks/aspects in summarizeNumericValues', () => {
    const stride = Object.freeze(Array.from({ length: 100 }, (_, i) => 10 + i * 4));
    expect(isStride(stride, 10, 4)).toBe(true);
    const summary = summarizeNumericValues(stride, 52);
    expect(summary.count).toBe(100);
    expect(summary.min).toBe(10);
    expect(summary.max).toBe(406);
    expect(summary.sum).toBe(20800);
    expect(summary.rankBelowTarget).toBe(11);
    expect(summary.seekAtOrAboveTarget).toBe(54);
  });
});

describe('SpanArena O(1) OpenSpanIndex churn, setAttrAt, and post-compaction bitmap hygiene', () => {
  test('sustains 1,000+ out-of-order open/finish churn cycles without hash tombstones or stale validity bits', () => {
    const arena = new SpanArena({
      capacity: 128,
      maxOpenSpans: 16,
      threadId: 909n,
      attributes: [
        { name: 'route', kind: 'dict_u32' },
        { name: 'cost', kind: 'f64' },
      ],
    });
    const routeCol = arena.resolveAttrIndex('route');
    const costCol = arena.resolveAttrIndex('cost');
    expect(routeCol).toBe(0);
    expect(costCol).toBe(1);
    expect(arena.resolveAttrIndex('missing')).toBe(-1);

    const openIds: number[] = [];
    let ts = 100n;
    for (let i = 0; i < 12; i += 1) {
      const r = arena.openSpan({
        traceId: 'trace-churn',
        name: `root-${i}`,
        timestampNs: (ts += 10n),
        packageName: '@smoothbricks/lmao',
      });
      if (!r.ok) throw new Error(r.error.message);
      openIds.push(r.value.spanId);
      expect(arena.setAttrAt(r.value.row, routeCol, `/r/${i}`).ok).toBe(true);
      expect(arena.setAttrAt(r.value.row, costCol, i * 2.5).ok).toBe(true);
    }

    // 40 rotations x 25 out-of-order open/finish cycles = 1,000+ hash insertions & backward-shift deletions
    for (let rot = 0; rot < 40; rot += 1) {
      for (let step = 0; step < 25; step += 1) {
        const victim = (rot * 7 + step * 5) % openIds.length;
        const oldSid = openIds[victim] ?? 0;
        expect(arena.appendRow({ spanId: oldSid, kind: 'info', timestampNs: (ts += 1n), message: 'ok' }).ok).toBe(true);
        expect(arena.finishSpan({ spanId: oldSid, outcome: 'span-ok', timestampNs: (ts += 1n) }).ok).toBe(true);
        expect(arena.appendRow({ spanId: oldSid, kind: 'info', timestampNs: (ts += 1n) }).ok).toBe(false);

        const next = arena.openSpan({ traceId: 'trace-churn', name: `s-${rot}-${step}`, timestampNs: (ts += 1n) });
        if (!next.ok) throw new Error(next.error.message);
        openIds[victim] = next.value.spanId;
      }
      expect(arena.flushBatch(false).ok).toBe(true);
      const cmp = arena.compactAfterFlush();
      expect(cmp.ok).toBe(true);
      if (cmp.ok) expect(cmp.value).toBe(12);
    }

    // Newly opened span after compaction without packageName or attrs must have null validity bits (not stale 1s!)
    const plain = arena.openSpan({ traceId: 'trace-churn', name: 'plain-after-compact', timestampNs: (ts += 10n) });
    if (!plain.ok) throw new Error(plain.error.message);
    const batch = arenaSliceToRecordBatch(arena, plain.value.row, plain.value.row + 1);
    const pkgCol = batch.columns.find((c) => c.field.name === 'package_name');
    const routeOut = batch.columns.find((c) => c.field.name === 'route');
    const costOut = batch.columns.find((c) => c.field.name === 'cost');
    expect(pkgCol?.nullCount).toBe(1);
    expect(routeOut?.nullCount).toBe(1);
    expect(costOut?.nullCount).toBe(1);
  });
});

describe('Wave 38: prefix-identity tail-drop compaction, generation cache coherence, and deferred dict-bounds validity', () => {
  test('prefix-identity tail-drop preserves prefix IDs and generation while evicting dead tail strings cleanly', () => {
    const arena = new SpanArena({ capacity: 128, maxOpenSpans: 32, attributes: [{ name: 'tag', kind: 'dict_u32' }] });
    const root = arena.openSpan({
      traceId: 'trace-prefix',
      name: 'long-lived-root',
      timestampNs: 100n,
      packageName: '@smoothbricks/lmao',
      packageFile: 'src/root.ts',
      gitSha: 'abc1234',
    });
    if (!root.ok) throw new Error(root.error.message);
    const gen0 = arena.strings.generation;
    const rootCount = arena.strings.count;

    // Open & close transient child spans that append tail strings, then flush + compact
    for (let k = 0; k < 5; k += 1) {
      const ch = arena.openSpan({
        traceId: 'trace-prefix',
        name: `transient-child-${k}`,
        timestampNs: BigInt(200 + k),
        parentSpanId: root.value.spanId,
        packageName: '@smoothbricks/lmao',
      });
      if (!ch.ok) throw new Error(ch.error.message);
      expect(arena.setAttr(ch.value.row, 'tag', `ephemeral-tag-${k}`).ok).toBe(true);
      expect(arena.finishSpan({ spanId: ch.value.spanId, outcome: 'span-ok', timestampNs: BigInt(300 + k) }).ok).toBe(
        true,
      );
    }
    expect(arena.strings.count).toBeGreaterThan(rootCount);
    expect(arena.flushBatch(false).ok).toBe(true);
    const cmp = arena.compactAfterFlush();
    expect(cmp).toEqual({ ok: true, value: 1 });
    // Prefix-identity tail-drop keeps exact root string count and generation without full rehash
    expect(arena.strings.count).toBe(rootCount);
    expect(arena.strings.generation).toBe(gen0);

    // Re-interning a previously evicted tail string allocates cleanly and decodes intact
    const ch2 = arena.openSpan({
      traceId: 'trace-prefix',
      name: 'transient-child-0',
      timestampNs: 400n,
      packageName: '@smoothbricks/lmao',
    });
    if (!ch2.ok) throw new Error(ch2.error.message);
    const open = arena.listOpenSpans();
    expect(open.map((s) => s.name)).toEqual(['long-lived-root', 'transient-child-0']);
  });

  test('monomorphic dict-bounds validator skips out-of-range garbage in null rows and catches valid OOB rows', () => {
    const schema = {
      fields: [
        { name: 'k', nullable: true, type: { kind: 'dictionary', id: 0, indexType: 'uint32', valueType: 'utf8' } },
      ],
    } as const;
    const dict = {
      offsets: new Int32Array([0, 2, 4]),
      dataBytes: new TextEncoder().encode('abxy'),
      length: 2,
    };
    // Row 0 valid (idx=1), Row 1 null with garbage idx=99999, Row 2 valid (idx=0)
    const validity = new Uint8Array([0b0000_0101]);
    const values = new Uint32Array([1, 99999, 0]);
    const batch = {
      schema,
      numRows: 3,
      columns: [{ field: schema.fields[0], length: 3, nullCount: 1, validity, values, dictionary: dict }],
    };
    const streamBytes = encodeRecordBatchesToIpcStream(schema, [batch]);
    const okDec = decodeArrowIpcStream(streamBytes);
    expect(okDec.ok).toBe(true);

    // Flipping row 1 to valid (validity = 0b111) makes idx=99999 fail closed with DICTIONARY_INDEX_OOB at row 1
    const badBatch = {
      schema,
      numRows: 3,
      columns: [
        {
          field: schema.fields[0],
          length: 3,
          nullCount: 0,
          validity: new Uint8Array([0b0000_0111]),
          values,
          dictionary: dict,
        },
      ],
    };
    const badDec = decodeArrowIpcStream(encodeRecordBatchesToIpcStream(schema, [badBatch]));
    expect(badDec.ok).toBe(false);
    if (!badDec.ok) {
      expect(badDec.error.code).toBe('DICTIONARY_INDEX_OOB');
      expect(badDec.error.message).toContain('row 1');
    }
  });
});

describe('Wave 39: dense & sparse (>262k) span_id parent linking and out-of-order startNs sort fallback', () => {
  test('links dense and sparse (>262,144) span_ids and sorts out-of-order startNs spans accurately', () => {
    const schema = {
      fields: [
        { name: 'timestamp', nullable: false, type: { kind: 'timestamp', unit: 'ns' } },
        {
          name: 'trace_id',
          nullable: false,
          type: { kind: 'dictionary', id: 0, indexType: 'uint8', valueType: 'utf8' },
        },
        { name: 'thread_id', nullable: false, type: { kind: 'uint64' } },
        { name: 'span_id', nullable: false, type: { kind: 'uint32' } },
        { name: 'parent_thread_id', nullable: true, type: { kind: 'uint64' } },
        { name: 'parent_span_id', nullable: true, type: { kind: 'uint32' } },
        {
          name: 'entry_type',
          nullable: false,
          type: { kind: 'dictionary', id: 1, indexType: 'uint8', valueType: 'utf8' },
        },
        { name: 'message', nullable: true, type: { kind: 'dictionary', id: 2, indexType: 'uint8', valueType: 'utf8' } },
      ],
    } as const;
    const enc = new TextEncoder();
    const mkDict = (words: readonly string[]) => {
      const offsets = new Int32Array(words.length + 1);
      const parts = words.map((w) => enc.encode(w));
      let pos = 0;
      parts.forEach((p, i) => {
        pos += p.byteLength;
        offsets[i + 1] = pos;
      });
      const dataBytes = new Uint8Array(pos);
      parts.forEach((p, i) => dataBytes.set(p, offsets[i] ?? 0));
      return { offsets, dataBytes, length: words.length };
    };
    const traceDict = mkDict(['t-sparse']);
    const entryDict = mkDict(['span-start', 'span-ok']);
    const msgDict = mkDict(['late-sparse-child', 'early-sparse-root']);

    // Emit child start row FIRST (later startNs=500n, spanId=300001 -> parent=300000), then root start row (startNs=100n, spanId=300000)
    const batch = {
      schema,
      numRows: 4,
      columns: [
        {
          field: schema.fields[0],
          length: 4,
          nullCount: 0,
          validity: null,
          values: new BigInt64Array([500n, 100n, 600n, 900n]),
        },
        {
          field: schema.fields[1],
          length: 4,
          nullCount: 0,
          validity: null,
          values: new Uint8Array([0, 0, 0, 0]),
          dictionary: traceDict,
        },
        {
          field: schema.fields[2],
          length: 4,
          nullCount: 0,
          validity: null,
          values: new BigUint64Array([7n, 7n, 7n, 7n]),
        },
        {
          field: schema.fields[3],
          length: 4,
          nullCount: 0,
          validity: null,
          values: new Uint32Array([300_001, 300_000, 300_001, 300_000]),
        },
        {
          field: schema.fields[4],
          length: 4,
          nullCount: 3,
          validity: new Uint8Array([0b0001]),
          values: new BigUint64Array([7n, 0n, 0n, 0n]),
        },
        {
          field: schema.fields[5],
          length: 4,
          nullCount: 3,
          validity: new Uint8Array([0b0001]),
          values: new Uint32Array([300_000, 0, 0, 0]),
        },
        {
          field: schema.fields[6],
          length: 4,
          nullCount: 0,
          validity: null,
          values: new Uint8Array([0, 0, 1, 1]),
          dictionary: entryDict,
        },
        {
          field: schema.fields[7],
          length: 4,
          nullCount: 2,
          validity: new Uint8Array([0b0011]),
          values: new Uint8Array([0, 1, 0, 0]),
          dictionary: msgDict,
        },
      ],
    };
    const bytes = encodeRecordBatchesToIpcStream(schema, [batch]);
    const tr = queryTrace([bytes], 't-sparse');
    expect(tr.ok).toBe(true);
    if (!tr.ok) throw new Error(tr.error.message);
    expect(tr.value.nodes.length).toBe(2);
    expect(tr.value.nodes[0]?.depth).toBe(0);
    expect(tr.value.nodes[0]?.span.name).toBe('early-sparse-root');
    expect(tr.value.nodes[1]?.depth).toBe(1);
    expect(tr.value.nodes[1]?.span.name).toBe('late-sparse-child');
  });
});
