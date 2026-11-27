import { describe, expect, spyOn, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import {
  ENTRY_TYPE_BUFFER_CAPACITY,
  ENTRY_TYPE_BUFFER_SPANS,
  ENTRY_TYPE_BUFFER_WRITES,
  ENTRY_TYPE_DEBUG,
  ENTRY_TYPE_ERROR,
  ENTRY_TYPE_FF_ACCESS,
  ENTRY_TYPE_FF_USAGE,
  ENTRY_TYPE_INFO,
  ENTRY_TYPE_OP_DURATION_ERR,
  ENTRY_TYPE_OP_DURATION_MAX,
  ENTRY_TYPE_OP_DURATION_MIN,
  ENTRY_TYPE_OP_DURATION_OK,
  ENTRY_TYPE_OP_DURATION_TOTAL,
  ENTRY_TYPE_OP_ERRORS,
  ENTRY_TYPE_OP_EXCEPTIONS,
  ENTRY_TYPE_OP_INVOCATIONS,
  ENTRY_TYPE_PERIOD_START,
  ENTRY_TYPE_SIGNAL_ADMITTED,
  ENTRY_TYPE_SIGNAL_ROUTED,
  ENTRY_TYPE_SPAN_ERR,
  ENTRY_TYPE_SPAN_EXCEPTION,
  ENTRY_TYPE_SPAN_OK,
  ENTRY_TYPE_SPAN_RETRY,
  ENTRY_TYPE_SPAN_START,
  ENTRY_TYPE_TRACE,
  ENTRY_TYPE_WARN,
  ENTRY_TYPE_NAMES as SYSTEM_ENTRY_TYPE_NAMES,
} from '../lib/schema/systemSchema.js';
import {
  ENTRY_TYPE_NAMES as ARROW_ENTRY_TYPE_NAMES,
  entryCodeToKind,
  entryKindToCode,
  SpanArena,
  Utf8StringSlab,
} from './arena.js';
import {
  type ArrowColumnData,
  type ArrowRecordBatch,
  type ArrowSchema,
  arenaSliceToRecordBatch,
  decodeArrowIpcAuto,
  decodeArrowIpcFile,
  decodeArrowIpcStream,
  encodeArenaToIpcFile,
  encodeArenaToIpcStream,
  encodeRecordBatchesToIpcFile,
  encodeRecordBatchesToIpcStream,
  encodeSchemaIpcMessage,
  getBigIntValue,
  getBoolValue,
  getFixedBinaryValue,
  getNumberValue,
  getUtf8Value,
  isColumnNull,
} from './arrow_ipc.js';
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
  isArenaMetaSlab,
  isArrowFileEnvelope,
  isEndEntryTypeKernel,
  isFailedEntryTypeKernel,
  isNoteEntryTypeKernel,
  isPow2BucketTable,
  META_NEXT_SPAN_ID,
  reserveArenaRowKernel,
  setValidityBitKernel,
  sliceValidityBitmapKernel,
  validateArrowFileMagicKernel,
  validateIpcFrameHeaderKernel,
} from './kernels.js';
import {
  parseSinceArg,
  queryAttr,
  queryErrors,
  queryLast,
  queryNotes,
  queryOpen,
  queryOrphans,
  queryRecent,
  queryStartup,
  queryTop,
  queryTrace,
  queryTraces,
} from './query_engine.js';
import { clearWasmModuleCache, getWasmModuleCacheSize, instantiateWasmKernels } from './wasm-loader.js';

const PACKAGE_ROOT = resolve(import.meta.dir, '../..');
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

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

// ── 1. `@smoothbricks/aspects` Boundary Predicates & Hot Kernels ─────────────

describe('@smoothbricks/aspects boundary predicates & portable TypeScript kernels', () => {
  test('soundly admits and rejects arena meta slabs, Arrow file envelopes, and power-of-two tables', () => {
    expect(isArenaMetaSlab(new Int32Array(8))).toBe(true);
    expect(isArenaMetaSlab(new Int32Array(7))).toBe(false);

    expect(isArrowFileEnvelope(new Uint8Array(18))).toBe(true);
    expect(isArrowFileEnvelope(new Uint8Array(17))).toBe(false);

    expect(isPow2BucketTable(new Int32Array(16))).toBe(true);
    expect(isPow2BucketTable(new Int32Array(0))).toBe(false);
    expect(isPow2BucketTable(new Int32Array(12))).toBe(false);

    expect(align8Kernel(0)).toBe(0);
    expect(align8Kernel(1)).toBe(8);
    expect(align8Kernel(8)).toBe(8);
    expect(align8Kernel(9)).toBe(16);

    expect(bitmapByteLenKernel(0)).toBe(0);
    expect(bitmapByteLenKernel(1)).toBe(1);
    expect(bitmapByteLenKernel(8)).toBe(1);
    expect(bitmapByteLenKernel(9)).toBe(2);
  });
});

// ── 2. Arrow IPC Column Type Roundtrip & Schema Stability ────────────────────

describe('Arrow IPC Stream & File all-types roundtrip + schema stability', () => {
  test('roundtrips Utf8, Int64, UInt32, UInt64, Float64, Boolean, FixedSizeBinary, TimestampNs(UTC), Dictionary + null bitmaps', () => {
    const numRows = 10; // spans 2 bitmap bytes (> 8 bits)
    const makeBmp = (validRows: readonly number[]): { readonly validity: Uint8Array; readonly nullCount: number } => {
      const bmp = new Uint8Array(2);
      const set = new Set(validRows);
      let nulls = 0;
      for (let i = 0; i < numRows; i += 1) {
        if (set.has(i)) {
          setValidityBitKernel(bmp, i, 1);
        } else {
          nulls += 1;
        }
      }
      return { validity: bmp, nullCount: nulls };
    };

    const schema: ArrowSchema = {
      fields: [
        { name: 'ts', type: { kind: 'timestamp', unit: 'ns', timezone: 'UTC' }, nullable: false },
        { name: 'i64', type: { kind: 'int64' }, nullable: true },
        { name: 'u32', type: { kind: 'uint32' }, nullable: true },
        { name: 'u64', type: { kind: 'uint64' }, nullable: false },
        { name: 'f64', type: { kind: 'float64' }, nullable: true },
        { name: 'flag', type: { kind: 'bool' }, nullable: true },
        { name: 'text', type: { kind: 'utf8' }, nullable: true },
        { name: 'hash8', type: { kind: 'fixed_size_binary', byteWidth: 8 }, nullable: true },
        {
          name: 'dict_u8',
          type: { kind: 'dictionary', id: 0, indexType: 'uint8', valueType: 'utf8' },
          nullable: false,
        },
        {
          name: 'dict_u32',
          type: { kind: 'dictionary', id: 1, indexType: 'uint32', valueType: 'utf8' },
          nullable: true,
        },
      ],
    };

    const tsVals = new BigInt64Array(numRows);
    const i64Vals = new BigInt64Array(numRows);
    const u32Vals = new Uint32Array(numRows);
    const u64Vals = new BigUint64Array(numRows);
    const f64Vals = new Float64Array(numRows);
    const boolBits = new Uint8Array(2);
    const fsb = new Uint8Array(numRows * 8);
    const d8Idx = new Uint8Array(numRows);
    const d32Idx = new Uint32Array(numRows);

    const enc = new TextEncoder();
    const strings = ['alpha', '', 'gamma-λ', 'delta', 'epsilon', 'zeta', 'eta', 'theta', 'iota', 'kappa'];
    const utf8Offsets = new Int32Array(numRows + 1);
    const utf8Chunks: Uint8Array[] = [];
    let utf8Total = 0;

    for (let i = 0; i < numRows; i += 1) {
      tsVals[i] = 1_763_000_000_123_456_789n + BigInt(i) * 1_000_000n;
      i64Vals[i] = BigInt(i % 2 === 0 ? -1000 * i : 1000 * i);
      u32Vals[i] = i * 7 + 1;
      u64Vals[i] = 0x1000_0000_0000_0000n + BigInt(i);
      f64Vals[i] = i * 1.25 - 2.5;
      setValidityBitKernel(boolBits, i, i % 3 === 0 ? 1 : 0);
      for (let b = 0; b < 8; b += 1) {
        fsb[i * 8 + b] = (i * 17 + b) & 0xff;
      }
      d8Idx[i] = i % 3;
      d32Idx[i] = i % 2;

      const sBytes = i === 4 ? new Uint8Array(0) : enc.encode(strings[i]);
      utf8Chunks.push(sBytes);
      utf8Total += sBytes.byteLength;
      utf8Offsets[i + 1] = utf8Total;
    }
    const utf8Data = new Uint8Array(utf8Total);
    for (let i = 0; i < numRows; i += 1) {
      utf8Data.set(utf8Chunks[i], utf8Offsets[i]);
    }

    const buildDict = (vals: readonly string[]) => {
      const off = new Int32Array(vals.length + 1);
      const chunks = vals.map((v) => enc.encode(v));
      let tot = 0;
      for (let i = 0; i < chunks.length; i += 1) {
        tot += chunks[i].byteLength;
        off[i + 1] = tot;
      }
      const dataBytes = new Uint8Array(tot);
      for (let i = 0; i < chunks.length; i += 1) {
        dataBytes.set(chunks[i], off[i]);
      }
      return { offsets: off, dataBytes, length: vals.length };
    };

    const bmpEven = makeBmp([0, 2, 4, 6, 8, 9]);
    const bmpText = makeBmp([0, 1, 2, 3, 5, 6, 7, 8, 9]); // row 4 is null

    const columns: ArrowColumnData[] = [
      { field: schema.fields[0], length: numRows, nullCount: 0, validity: null, values: tsVals },
      {
        field: schema.fields[1],
        length: numRows,
        nullCount: bmpEven.nullCount,
        validity: bmpEven.validity,
        values: i64Vals,
      },
      {
        field: schema.fields[2],
        length: numRows,
        nullCount: bmpEven.nullCount,
        validity: bmpEven.validity,
        values: u32Vals,
      },
      { field: schema.fields[3], length: numRows, nullCount: 0, validity: null, values: u64Vals },
      {
        field: schema.fields[4],
        length: numRows,
        nullCount: bmpEven.nullCount,
        validity: bmpEven.validity,
        values: f64Vals,
      },
      {
        field: schema.fields[5],
        length: numRows,
        nullCount: bmpEven.nullCount,
        validity: bmpEven.validity,
        values: boolBits,
      },
      {
        field: schema.fields[6],
        length: numRows,
        nullCount: bmpText.nullCount,
        validity: bmpText.validity,
        offsets: utf8Offsets,
        dataBytes: utf8Data,
      },
      {
        field: schema.fields[7],
        length: numRows,
        nullCount: bmpEven.nullCount,
        validity: bmpEven.validity,
        dataBytes: fsb,
      },
      {
        field: schema.fields[8],
        length: numRows,
        nullCount: 0,
        validity: null,
        values: d8Idx,
        dictionary: buildDict(['span-start', 'span-ok', 'info']),
      },
      {
        field: schema.fields[9],
        length: numRows,
        nullCount: bmpEven.nullCount,
        validity: bmpEven.validity,
        values: d32Idx,
        dictionary: buildDict(['pkg-a', 'pkg-b']),
      },
    ];
    const batch: ArrowRecordBatch = { schema, numRows, columns };

    for (const mode of ['stream', 'file'] as const) {
      const encoded =
        mode === 'stream'
          ? encodeRecordBatchesToIpcStream(schema, [batch])
          : encodeRecordBatchesToIpcFile(schema, [batch]);
      const decoded = mode === 'stream' ? decodeArrowIpcStream(encoded) : decodeArrowIpcFile(encoded);
      expect(decoded.ok).toBe(true);
      if (!decoded.ok) throw new Error(decoded.error.message);
      expect(decoded.value.truncatedTail).toBe(false);
      expect(decoded.value.batches.length).toBe(1);
      const out = decoded.value.batches[0];
      expect(out.numRows).toBe(numRows);
      expect(out.schema.fields[0].type).toEqual({ kind: 'timestamp', unit: 'ns', timezone: 'UTC' });

      for (let i = 0; i < numRows; i += 1) {
        expect(getBigIntValue(out.columns[0], i)).toBe(tsVals[i]);
        expect(getBigIntValue(out.columns[3], i)).toBe(u64Vals[i]);
        expect(getUtf8Value(out.columns[8], i)).toBe(['span-start', 'span-ok', 'info'][i % 3]);

        const isValidEven = [0, 2, 4, 6, 8, 9].includes(i);
        expect(isColumnNull(out.columns[1], i)).toBe(!isValidEven);
        if (isValidEven) {
          expect(getBigIntValue(out.columns[1], i)).toBe(i64Vals[i]);
          expect(getNumberValue(out.columns[2], i)).toBe(u32Vals[i]);
          expect(getNumberValue(out.columns[4], i)).toBe(f64Vals[i]);
          expect(getBoolValue(out.columns[5], i)).toBe(i % 3 === 0);
          const gotFsb = getFixedBinaryValue(out.columns[7], i);
          expect(gotFsb).not.toBeNull();
          expect(Array.from(gotFsb ?? [])).toEqual(Array.from(fsb.subarray(i * 8, (i + 1) * 8)));
          expect(getUtf8Value(out.columns[9], i)).toBe(['pkg-a', 'pkg-b'][i % 2]);
        } else {
          expect(getBigIntValue(out.columns[1], i)).toBeNull();
          expect(getBoolValue(out.columns[5], i)).toBeNull();
          expect(getFixedBinaryValue(out.columns[7], i)).toBeNull();
          expect(getUtf8Value(out.columns[9], i)).toBeNull();
        }
        expect(getUtf8Value(out.columns[6], i)).toBe(i === 4 ? null : strings[i]);
      }
    }
  });

  test('produces byte-identical Arrow Schema messages across 5 vs 400 distinct values + preserves optional & timestamp_ns fields', () => {
    const attrSpecs = [
      { name: 'url', kind: 'dict_u32' as const },
      { name: 'note', kind: 'utf8' as const },
      { name: 'retries', kind: 'f64' as const },
      { name: 'fired_at', kind: 'timestamp_ns' as const },
    ];

    const small = new SpanArena({ capacity: 32, threadId: 1n, attributes: attrSpecs });
    for (let i = 0; i < 5; i += 1) {
      const s = small.openSpan({ traceId: 't-small', name: 'req', timestampNs: 1000n + BigInt(i) });
      if (!s.ok) throw new Error(s.error.message);
      small.setAttr(s.value.row, 'url', `/small/${i}`);
      small.setAttr(s.value.row, 'note', `note-${i}`);
      if (i % 2 === 0) {
        small.setAttr(s.value.row, 'retries', i);
        small.setAttr(s.value.row, 'fired_at', 1_763_000_000_123_456_789n);
      }
    }

    const wide = new SpanArena({ capacity: 512, threadId: 2n, attributes: attrSpecs });
    for (let i = 0; i < 400; i += 1) {
      const s = wide.openSpan({ traceId: 't-wide', name: 'req', timestampNs: 2000n + BigInt(i) });
      if (!s.ok) throw new Error(s.error.message);
      wide.setAttr(s.value.row, 'url', `/wide/distinct/path/${i}`);
      wide.setAttr(s.value.row, 'note', `wide-note-${i}`);
      if (i === 0) {
        wide.setAttr(s.value.row, 'retries', 7);
      }
    }

    const smallBatch = arenaSliceToRecordBatch(small);
    const wideBatch = arenaSliceToRecordBatch(wide);

    // Schema messages MUST be byte-identical regardless of batch row count or dictionary cardinality!
    const smallSchemaMsg = encodeSchemaIpcMessage(smallBatch.schema);
    const wideSchemaMsg = encodeSchemaIpcMessage(wideBatch.schema);
    expect(Array.from(smallSchemaMsg)).toEqual(Array.from(wideSchemaMsg));

    // Verify optional `retries` and exact `timestamp_ns` roundtrip through IPC stream
    const decoded = decodeArrowIpcStream(encodeArenaToIpcStream(small));
    expect(decoded.ok).toBe(true);
    if (!decoded.ok) throw new Error(decoded.error.message);
    const b = decoded.value.batches[0];
    const retriesCol = b.columns.find((c) => c.field.name === 'retries');
    const firedAtCol = b.columns.find((c) => c.field.name === 'fired_at');
    expect(retriesCol).toBeDefined();
    expect(firedAtCol).toBeDefined();
    if (!retriesCol || !firedAtCol) throw new Error('missing optional columns');
    expect(firedAtCol.field.type).toEqual({ kind: 'timestamp', unit: 'ns', timezone: 'UTC' });
    expect(getNumberValue(retriesCol, 0)).toBe(0);
    expect(getNumberValue(retriesCol, 1)).toBeNull();
    expect(getNumberValue(retriesCol, 2)).toBe(2);
    expect(getBigIntValue(firedAtCol, 0)).toBe(1_763_000_000_123_456_789n);
    expect(getBigIntValue(firedAtCol, 1)).toBeNull();
  });
});

// ── 3. Arena Watermark, Open-Span Restatement & Torn-Tail Recovery ───────────

describe('SpanArena incremental flush, restatement & torn-tail recovery', () => {
  test('restates open-span start rows across rotated batches so windowed readers still pair spans', () => {
    const arena = new SpanArena({
      capacity: 128,
      threadId: 0xabc123n,
      attributes: [
        { name: 'op_key', kind: 'dict_u32' },
        { name: 'cpu_us', kind: 'f64' },
      ],
    });
    const baseNs = 1_750_000_000_000_000_000n;
    const s1 = arena.openSpan({
      traceId: 'trace-rotate-1',
      name: 'long-op',
      timestampNs: baseNs,
      packageName: '@smoothbricks/lmao',
    });
    expect(s1.ok).toBe(true);
    if (!s1.ok) throw new Error(s1.error.message);
    expect(arena.setAttr(s1.value.row, 'op_key', 'op::1').ok).toBe(true);
    expect(arena.setAttr(s1.value.row, 'cpu_us', 4250.0).ok).toBe(true);

    // Flush batch 1 while `long-op` is still open
    const b1Slice = arena.flushBatch();
    expect(b1Slice.ok).toBe(true);
    if (!b1Slice.ok) throw new Error(b1Slice.error.message);
    expect(b1Slice.value.rowCount).toBe(1);
    const file1Bytes = encodeArenaToIpcStream(arena, b1Slice.value.startRow, b1Slice.value.endRow);

    // Finish `long-op` in rotated batch 2 (finishSpan auto-restates start row with attributes!)
    const finishRes = arena.finishSpan({
      spanId: s1.value.spanId,
      outcome: 'span-ok',
      timestampNs: baseNs + 25_000_000n,
    });
    expect(finishRes.ok).toBe(true);
    const b2Slice = arena.flushBatch();
    expect(b2Slice.ok).toBe(true);
    if (!b2Slice.ok) throw new Error(b2Slice.error.message);
    expect(b2Slice.value.rowCount).toBe(2);
    const file2Bytes = encodeArenaToIpcStream(arena, b2Slice.value.startRow, b2Slice.value.endRow);

    // Windowed reader reading ONLY file 2 recovers the complete span + duration + attributes!
    const windowed = queryTrace([file2Bytes], 'trace-rotate-1');
    expect(windowed.ok).toBe(true);
    if (!windowed.ok) throw new Error(windowed.error.message);
    expect(windowed.value.nodes.length).toBe(1);
    expect(windowed.value.nodes[0].span.durMs).toBeCloseTo(25.0, 3);
    expect(windowed.value.nodes[0].span.attrs.op_key).toEqual(['op::1']);

    // Whole-log reader reading file 1 + file 2 recovers the exact same paired span!
    const whole = queryTrace([file1Bytes, file2Bytes], 'trace-rotate-1');
    expect(whole.ok).toBe(true);
    if (!whole.ok) throw new Error(whole.error.message);
    expect(whole.value.nodes.length).toBe(1);
    expect(whole.value.nodes[0].span.durMs).toBeCloseTo(25.0, 3);
    expect(whole.value.nodes[0].span.attrs.op_key).toEqual(['op::1']);

    // Reading ONLY file 1 sees `long-op` as open!
    const openOnly = queryOpen([file1Bytes]);
    expect(openOnly.ok).toBe(true);
    if (!openOnly.ok) throw new Error(openOnly.error.message);
    expect(openOnly.value.length).toBe(1);
    expect(openOnly.value[0].name).toBe('long-op');
  });

  test('torn-tail stream and crash-window file recovery preserve every prior committed batch', () => {
    const arena = new SpanArena({ capacity: 64, threadId: 77n });
    const baseNs = 1_750_000_000_000_000_000n;
    const batches: ArrowRecordBatch[] = [];

    for (let i = 0; i < 3; i += 1) {
      const opened = arena.openSpan({
        traceId: `t-${i}`,
        name: `step-${i}`,
        timestampNs: baseNs + BigInt(i) * 10_000_000n,
      });
      expect(opened.ok).toBe(true);
      if (!opened.ok) throw new Error(opened.error.message);
      expect(
        arena.finishSpan({
          spanId: opened.value.spanId,
          outcome: 'span-ok',
          timestampNs: baseNs + BigInt(i) * 10_000_000n + 5_000_000n,
        }).ok,
      ).toBe(true);
      const sl = arena.flushBatch();
      expect(sl.ok).toBe(true);
      if (!sl.ok) throw new Error(sl.error.message);
      batches.push(arenaSliceToRecordBatch(arena, sl.value.startRow, sl.value.endRow));
    }

    const fullStream = encodeRecordBatchesToIpcStream(batches[0].schema, batches, false);
    const tornBody = fullStream.subarray(0, fullStream.byteLength - 12);
    const dec1 = decodeArrowIpcStream(tornBody);
    expect(dec1.ok).toBe(true);
    if (!dec1.ok) throw new Error(dec1.error.message);
    expect(dec1.value.truncatedTail).toBe(true);
    expect(dec1.value.batches.length).toBe(2);
    expect(dec1.value.batches[0].numRows).toBe(2);
    expect(dec1.value.batches[1].numRows).toBe(2);

    const clean2 = encodeRecordBatchesToIpcStream(batches[0].schema, batches.slice(0, 2), false);
    const tornHeader = new Uint8Array(clean2.byteLength + 5);
    tornHeader.set(clean2, 0);
    tornHeader.set([0xff, 0xff, 0xff, 0xff, 0x40], clean2.byteLength);
    const dec2 = decodeArrowIpcStream(tornHeader);
    expect(dec2.ok).toBe(true);
    if (!dec2.ok) throw new Error(dec2.error.message);
    expect(dec2.value.truncatedTail).toBe(true);
    expect(dec2.value.batches.length).toBe(2);
    expect(dec2.value.bytesConsumed).toBe(clean2.byteLength);

    // Crash-window Arrow IPC File (valid ARROW1 header + batches, footer truncated off)
    const fullFile = encodeRecordBatchesToIpcFile(batches[0].schema, batches);
    const crashedFile = fullFile.subarray(0, fullFile.byteLength - 40);
    const decCrash = decodeArrowIpcAuto(crashedFile);
    expect(decCrash.ok).toBe(true);
    if (!decCrash.ok) throw new Error(decCrash.error.message);
    expect(decCrash.value.truncatedTail).toBe(true);
    expect(decCrash.value.batches.length).toBe(3);

    // Corrupt inputs refuse with typed errors (never throw)
    const badMagic = decodeArrowIpcFile(new Uint8Array(32));
    expect(badMagic.ok).toBe(false);
    if (!badMagic.ok) expect(badMagic.error.code).toBe('INVALID_MAGIC');

    const badCont = decodeArrowIpcStream(new Uint8Array([1, 2, 3, 4, 8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]));
    expect(badCont.ok).toBe(false);
    if (!badCont.ok) expect(badCont.error.code).toBe('INVALID_CONTINUATION');

    const unaligned = decodeArrowIpcStream(new Uint8Array([0xff, 0xff, 0xff, 0xff, 5, 0, 0, 0, 0, 0, 0, 0, 0]));
    expect(unaligned.ok).toBe(false);
    if (!unaligned.ok) expect(unaligned.error.code).toBe('INVALID_ALIGNMENT');
  });
});

// ── 4. Full 11-Verb Query Engine ─────────────────────────────────────────────

function buildMultiTraceFixture(): { readonly streamBytes: Uint8Array; readonly fileBytes: Uint8Array } {
  const arena = new SpanArena({
    capacity: 256,
    threadId: 0x1122_3344_5566_7788n,
    attributes: [
      { name: 'op_key', kind: 'dict_u32' },
      { name: 'target_name', kind: 'dict_u32' },
      { name: 'llm_session', kind: 'dict_u32' },
      { name: 'llm_turn', kind: 'u32' },
      { name: 'cpu_us', kind: 'f64' },
      { name: 'trigger', kind: 'utf8' },
      { name: 'retry_count', kind: 'i64' },
      { name: 'cached', kind: 'bool' },
      { name: 'user_hash', kind: 'fixed_binary', byteWidth: 8 },
      { name: 'event_ts', kind: 'timestamp_ns' },
    ],
  });

  const t0 = 1_760_000_000_000_000_000n;
  const ms = (m: number): bigint => t0 + BigInt(Math.round(m * 1_000_000));
  const hash8 = new Uint8Array([0xde, 0xad, 0xbe, 0xef, 0x01, 0x02, 0x03, 0x04]);

  // Trace 1: `boot` startup trace with critical path + orphan + entry-point
  const boot = arena.openSpan({
    traceId: 'trace-boot-001',
    name: 'boot',
    timestampNs: ms(0),
    packageName: 'service-cli',
    packageFile: 'src/dev.ts',
    gitSha: 'deadbeef',
    line: 10,
  });
  if (!boot.ok) throw new Error(boot.error.message);
  arena.setAttr(boot.value.row, 'cpu_us', 1200.0);
  arena.setAttr(boot.value.row, 'cached', false);
  arena.setAttr(boot.value.row, 'user_hash', hash8);
  arena.setAttr(boot.value.row, 'event_ts', 1_763_000_000_123_456_789n);

  const cfg = arena.openSpan({
    traceId: 'trace-boot-001',
    name: 'load-config',
    timestampNs: ms(10),
    parentSpanId: boot.value.spanId,
    packageName: 'service-cli',
  });
  if (!cfg.ok) throw new Error(cfg.error.message);
  arena.setAttr(cfg.value.row, 'cpu_us', 500.0);
  arena.appendRow({ spanId: cfg.value.spanId, kind: 'info', timestampNs: ms(15), message: 'loaded 42 rules in 12ms' });
  arena.finishSpan({ spanId: cfg.value.spanId, outcome: 'span-ok', timestampNs: ms(40) });

  const sup = arena.openSpan({
    traceId: 'trace-boot-001',
    name: 'start-supervisor',
    timestampNs: ms(50),
    parentSpanId: boot.value.spanId,
    packageName: 'service-supervisor',
  });
  if (!sup.ok) throw new Error(sup.error.message);
  arena.appendRow({ spanId: sup.value.spanId, kind: 'warn', timestampNs: ms(70), message: 'slow socket bind' });

  const orphan = arena.openSpan({
    traceId: 'trace-orphan-999',
    name: 'rogue.worker',
    timestampNs: ms(60),
    packageName: 'runtime-worker',
  });
  if (!orphan.ok) throw new Error(orphan.error.message);
  arena.finishSpan({ spanId: orphan.value.spanId, outcome: 'span-ok', timestampNs: ms(80) });

  const sweep = arena.openSpan({
    traceId: 'trace-sweep-001',
    name: 'vault.refresh',
    timestampNs: ms(65),
    packageName: 'service-vault',
  });
  if (!sweep.ok) throw new Error(sweep.error.message);
  arena.setAttr(sweep.value.row, 'trigger', 'sweep');
  arena.finishSpan({ spanId: sweep.value.spanId, outcome: 'span-ok', timestampNs: ms(75) });

  arena.finishSpan({ spanId: sup.value.spanId, outcome: 'span-ok', timestampNs: ms(120) });
  arena.finishSpan({ spanId: boot.value.spanId, outcome: 'span-ok', timestampNs: ms(150) });

  const sl1 = arena.flushBatch();
  if (!sl1.ok) throw new Error(sl1.error.message);
  const batch1 = arenaSliceToRecordBatch(arena, sl1.value.startRow, sl1.value.endRow);

  // Trace 2: plan trace with `admit` signal resolution, `llm.provider.call`, error, and an open span
  const sendRoot = arena.openSpan({
    traceId: 'trace-plan-002',
    name: 'send',
    timestampNs: ms(200),
    packageName: 'service-cli',
  });
  if (!sendRoot.ok) throw new Error(sendRoot.error.message);

  const admit = arena.openSpan({
    traceId: 'trace-plan-002',
    name: 'admit',
    timestampNs: ms(205),
    parentSpanId: sendRoot.value.spanId,
    packageName: 'runtime-core',
  });
  if (!admit.ok) throw new Error(admit.error.message);
  arena.appendRow({ spanId: admit.value.spanId, kind: 'info', timestampNs: ms(206), message: 'plan:alpha@1' });
  arena.finishSpan({ spanId: admit.value.spanId, outcome: 'span-ok', timestampNs: ms(210) });

  const llm1 = arena.openSpan({
    traceId: 'trace-plan-002',
    name: 'llm.provider.call',
    timestampNs: ms(220),
    parentSpanId: sendRoot.value.spanId,
    packageName: 'llm-client',
  });
  if (!llm1.ok) throw new Error(llm1.error.message);
  arena.setAttr(llm1.value.row, 'llm_session', 'sess-1');
  arena.setAttr(llm1.value.row, 'llm_turn', 1);
  arena.setAttr(llm1.value.row, 'retry_count', 0n);
  arena.setAttr(llm1.value.row, 'cached', true);
  arena.appendRow({
    spanId: llm1.value.spanId,
    kind: 'info',
    timestampNs: ms(225),
    message: 'loaded 99 rules in 34ms',
  });
  arena.finishSpan({ spanId: llm1.value.spanId, outcome: 'span-ok', timestampNs: ms(320) });

  const llm2 = arena.openSpan({
    traceId: 'trace-plan-002',
    name: 'llm.provider.call',
    timestampNs: ms(330),
    parentSpanId: sendRoot.value.spanId,
    packageName: 'llm-client',
  });
  if (!llm2.ok) throw new Error(llm2.error.message);
  arena.setAttr(llm2.value.row, 'llm_session', 'sess-1');
  arena.setAttr(llm2.value.row, 'llm_turn', 2);
  arena.setAttr(llm2.value.row, 'target_name', 'coder-target');
  arena.setAttr(llm2.value.row, 'op_key', 'op::llm::2');
  arena.setAttr(llm2.value.row, 'retry_count', 3n);
  arena.appendRow({ spanId: llm2.value.spanId, kind: 'error', timestampNs: ms(375), message: 'upstream 503 timeout' });
  arena.finishSpan({ spanId: llm2.value.spanId, outcome: 'span-err', timestampNs: ms(380) });

  const hanging = arena.openSpan({
    traceId: 'trace-plan-002',
    name: 'op:sh',
    timestampNs: ms(390),
    parentSpanId: sendRoot.value.spanId,
    packageName: 'runtime-core',
  });
  if (!hanging.ok) throw new Error(hanging.error.message);
  arena.setAttr(hanging.value.row, 'op_key', 'op::sh::9');

  arena.finishSpan({ spanId: sendRoot.value.spanId, outcome: 'span-ok', timestampNs: ms(450) });

  const sl2 = arena.flushBatch();
  if (!sl2.ok) throw new Error(sl2.error.message);
  const batch2 = arenaSliceToRecordBatch(arena, sl2.value.startRow, sl2.value.endRow);

  const streamBytes = encodeRecordBatchesToIpcStream(batch2.schema, [batch1, batch2]);
  const fullBatch = arenaSliceToRecordBatch(arena, 0, arena.rowCount);
  const fileBytes = encodeRecordBatchesToIpcFile(fullBatch.schema, [fullBatch]);
  return { streamBytes, fileBytes };
}

describe('lmao-q streaming query engine (all 11 verbs)', () => {
  const { streamBytes, fileBytes } = buildMultiTraceFixture();

  test('executes all 11 verbs identically on Stream and File encodings', () => {
    for (const src of [streamBytes, fileBytes]) {
      // 1. top
      const top = queryTop([src], 10);
      expect(top.ok).toBe(true);
      if (!top.ok) throw new Error(top.error.message);
      expect(top.value[0].name).toBe('send');
      expect(top.value[0].totalMs).toBeCloseTo(250.0, 2);
      const llmRow = top.value.find((r) => r.name === 'llm.provider.call');
      expect(llmRow?.count).toBe(2);
      expect(llmRow?.totalMs).toBeCloseTo(150.0, 2);
      expect(llmRow?.failed).toBe(1);
      const bootRow = top.value.find((r) => r.name === 'boot');
      expect(bootRow?.totalMs).toBeCloseTo(150.0, 2);
      expect(bootRow?.exclusiveMs).toBeCloseTo(50.0, 2);

      // 2. attr
      const attr = queryAttr([src], 'llm_session,llm_turn', 'llm.provider.call');
      expect(attr.ok).toBe(true);
      if (!attr.ok) throw new Error(attr.error.message);
      expect(attr.value.length).toBe(2);
      expect(attr.value.map((r) => r.value).sort()).toEqual([
        'llm_session=sess-1 llm_turn=1',
        'llm_session=sess-1 llm_turn=2',
      ]);

      // 3. notes (digit-folded & --raw)
      const folded = queryNotes([src], 'loaded \\d+ rules', undefined, false);
      expect(folded.ok).toBe(true);
      if (!folded.ok) throw new Error(folded.error.message);
      expect(folded.value.foldedRows.length).toBe(2);
      expect(folded.value.foldedRows[0].foldedNote).toBe('loaded N rules in Nms');

      const raw = queryNotes([src], 'loaded \\d+ rules', undefined, true);
      expect(raw.ok).toBe(true);
      if (!raw.ok) throw new Error(raw.error.message);
      expect(raw.value.rawRows.map((r) => r.message)).toEqual(['loaded 42 rules in 12ms', 'loaded 99 rules in 34ms']);

      // 4. recent
      const recent = queryRecent([src], 5);
      expect(recent.ok).toBe(true);
      if (!recent.ok) throw new Error(recent.error.message);
      expect(recent.value.length).toBe(5);
      expect(recent.value[recent.value.length - 1].name).toBe('op:sh');

      // 5. last
      const last = queryLast([src], 'llm.provider.call');
      expect(last.ok).toBe(true);
      if (!last.ok) throw new Error(last.error.message);
      expect(last.value.length).toBe(1);
      expect(last.value[0].traceId).toBe('trace-plan-002');
      expect(last.value[0].count).toBe(2);

      // 6. open
      const open = queryOpen([src]);
      expect(open.ok).toBe(true);
      if (!open.ok) throw new Error(open.error.message);
      expect(open.value.length).toBe(1);
      expect(open.value[0].name).toBe('op:sh');

      // 7. errors
      const errors = queryErrors([src], 10);
      expect(errors.ok).toBe(true);
      if (!errors.ok) throw new Error(errors.error.message);
      expect(errors.value.length).toBe(1);
      expect(errors.value[0].name).toBe('llm.provider.call');
      expect(errors.value[0].target).toBe('coder-target');
      expect(errors.value[0].ref).toBe('sess-1 turn 2');
      expect(errors.value[0].cause).toBe('upstream 503 timeout');

      // 8. traces
      const traces = queryTraces([src], 10);
      expect(traces.ok).toBe(true);
      if (!traces.ok) throw new Error(traces.error.message);
      expect(traces.value.length).toBe(4);
      const planTrace = traces.value.find((t) => t.traceId === 'trace-plan-002');
      expect(planTrace?.spans).toBe(5);
      expect(planTrace?.failed).toBe(1);
      expect(planTrace?.open).toBe(1);
      expect(planTrace?.wallMs).toBeCloseTo(250.0, 2);

      // 9. trace (resolved by admitted signal ID `plan:alpha@1`)
      const traceBySignal = queryTrace([src], 'plan:alpha@1');
      expect(traceBySignal.ok).toBe(true);
      if (!traceBySignal.ok) throw new Error(traceBySignal.error.message);
      expect(traceBySignal.value.resolvedTraceId).toBe('trace-plan-002');
      expect(traceBySignal.value.nodes.length).toBe(5);
      expect(traceBySignal.value.nodes[0].depth).toBe(0);
      expect(traceBySignal.value.nodes[1].depth).toBe(1);

      // 10. startup
      const startup = queryStartup([src]);
      expect(startup.ok).toBe(true);
      if (!startup.ok) throw new Error(startup.error.message);
      expect(startup.value.traceId).toBe('trace-boot-001');
      expect(startup.value.readyMs).toBeCloseTo(150.0, 2);
      expect(startup.value.steps.map((s) => s.name)).toEqual(['boot', 'load-config', 'start-supervisor']);
      expect(startup.value.untracedMs).toBeCloseTo(50.0, 2);

      // 11. orphans
      const orphans = queryOrphans([src], 'all');
      expect(orphans.ok).toBe(true);
      if (!orphans.ok) throw new Error(orphans.error.message);
      expect(orphans.value.orphans.length).toBe(1);
      expect(orphans.value.orphans[0].span.name).toBe('rogue.worker');
      expect(orphans.value.orphans[0].candidateParent?.name).toBe('start-supervisor');
      expect(orphans.value.entryPoints.map((e) => e.name).sort()).toEqual(['boot', 'send', 'vault.refresh']);
    }

    expect(parseSinceArg('5m', 1_000_000).ok).toBe(true);
    expect(parseSinceArg('not-a-time').ok).toBe(false);
  });

  test('refuses shared (thread_id, span_id) keys across two distinct traces', () => {
    const arena1 = new SpanArena({ capacity: 16, threadId: 99n });
    const arena2 = new SpanArena({ capacity: 16, threadId: 99n });
    arena1.openSpan({ traceId: 'trace-A', name: 'opA', timestampNs: 1000n });
    arena2.openSpan({ traceId: 'trace-B', name: 'opB', timestampNs: 2000n });
    const res = queryTraces([encodeArenaToIpcFile(arena1), encodeArenaToIpcStream(arena2)]);
    expect(res.ok).toBe(false);
    if (!res.ok) {
      expect(res.error.code).toBe('SHARED_SPAN_KEY');
    }
  });
});

// ── 5. Bidirectional `pyarrow.ipc` Cross-Oracle Parity ───────────────────────

describe('Cross-oracle bidirectional parity with Python pyarrow.ipc', () => {
  test('pyarrow.ipc reads every row and column of our encoded Stream & File + reverse decode parity', () => {
    const py = findPythonWithPyarrow();
    expect(py).not.toBeNull();
    if (py === null) return;

    const { streamBytes, fileBytes } = buildMultiTraceFixture();
    const dir = mkdtempSync(join(tmpdir(), 'lmao-arrow-pyarrow-'));
    try {
      const streamPath = join(dir, 'spans-0001.arrows');
      const filePath = join(dir, 'spans-0001.arrow');
      writeFileSync(streamPath, streamBytes);
      writeFileSync(filePath, fileBytes);

      const pyScript = `
import json, sys, pyarrow as pa, pyarrow.ipc as ipc

def dump(table):
  cols = {}
  for name in table.column_names:
    col = table[name]
    if pa.types.is_timestamp(col.type):
      cols[name] = col.cast("int64").to_pylist()
      continue
    vals = []
    for v in col.to_pylist():
      if isinstance(v, bytes):
        vals.append(v.hex())
      elif hasattr(v, 'value'):
        vals.append(int(v.value))
      else:
        vals.append(v)
    cols[name] = vals
  return {"num_rows": table.num_rows, "names": table.column_names, "cols": cols}

with open(sys.argv[1], "rb") as f:
  t_stream = ipc.open_stream(f).read_all()
with open(sys.argv[2], "rb") as f:
  t_file = ipc.open_file(f).read_all()

assert t_stream.num_rows == t_file.num_rows, f"row mismatch {t_stream.num_rows} != {t_file.num_rows}"
assert t_stream.column_names == t_file.column_names
assert str(t_file.schema.field("event_ts").type) == "timestamp[ns, tz=UTC]"
d_stream = dump(t_stream)
d_file = dump(t_file)
assert t_stream["timestamp"].cast("int64").to_pylist() == t_file["timestamp"].cast("int64").to_pylist()
assert t_stream["event_ts"].cast("int64").to_pylist() == t_file["event_ts"].cast("int64").to_pylist()
for col in t_stream.column_names:
  if col in ("timestamp", "event_ts"): continue
  assert d_stream["cols"][col] == d_file["cols"][col], f"col {col} stream != file"

print(json.dumps({
  "num_rows": t_file.num_rows,
  "names": t_file.column_names,
  "timestamps": [str(v) for v in t_file["timestamp"].cast("int64").to_pylist()],
  "event_ts": [str(v) if v is not None else None for v in t_file["event_ts"].cast("int64").to_pylist()],
  "trace_id": t_file["trace_id"].to_pylist(),
  "span_id": t_file["span_id"].to_pylist(),
  "parent_span_id": t_file["parent_span_id"].to_pylist(),
  "entry_type": t_file["entry_type"].to_pylist(),
  "message": t_file["message"].to_pylist(),
  "cpu_us": t_file["cpu_us"].to_pylist(),
  "retry_count": t_file["retry_count"].to_pylist(),
  "cached": t_file["cached"].to_pylist(),
  "user_hash": [v.hex() if v is not None else None for v in t_file["user_hash"].to_pylist()],
}))
`;
      const run = spawnSync(py.bin, ['-c', pyScript, streamPath, filePath], { env: py.env, encoding: 'utf8' });
      if (run.status !== 0) {
        throw new Error(`pyarrow oracle failed:\n${run.stderr}`);
      }
      const parsed: unknown = JSON.parse(run.stdout);
      expect(isRecord(parsed)).toBe(true);
      if (!isRecord(parsed)) throw new Error('expected JSON object from pyarrow oracle');

      const tsDecoded = decodeArrowIpcFile(fileBytes);
      expect(tsDecoded.ok).toBe(true);
      if (!tsDecoded.ok) throw new Error(tsDecoded.error.message);
      const batch = tsDecoded.value.batches[0];
      expect(typeof parsed.num_rows === 'number' ? parsed.num_rows : -1).toBe(batch.numRows);
      expect(Array.isArray(parsed.names) ? parsed.names : []).toEqual(batch.schema.fields.map((f) => f.name));

      const byName = new Map(batch.columns.map((c) => [c.field.name, c]));
      const col = (name: string): ArrowColumnData => {
        const found = byName.get(name);
        if (found === undefined) throw new Error(`missing column '${name}'`);
        return found;
      };
      const pyTimestamps = Array.isArray(parsed.timestamps) ? parsed.timestamps : [];
      const pyEventTs = Array.isArray(parsed.event_ts) ? parsed.event_ts : [];
      const pyTraceId = Array.isArray(parsed.trace_id) ? parsed.trace_id : [];
      const pySpanId = Array.isArray(parsed.span_id) ? parsed.span_id : [];
      const pyParentSpanId = Array.isArray(parsed.parent_span_id) ? parsed.parent_span_id : [];
      const pyEntryType = Array.isArray(parsed.entry_type) ? parsed.entry_type : [];
      const pyMessage = Array.isArray(parsed.message) ? parsed.message : [];
      const pyCpu = Array.isArray(parsed.cpu_us) ? parsed.cpu_us : [];
      const pyRetry = Array.isArray(parsed.retry_count) ? parsed.retry_count : [];
      const pyCached = Array.isArray(parsed.cached) ? parsed.cached : [];
      const pyHash = Array.isArray(parsed.user_hash) ? parsed.user_hash : [];

      for (let r = 0; r < batch.numRows; r += 1) {
        expect(getBigIntValue(col('timestamp'), r)?.toString()).toBe(pyTimestamps[r]);
        const evTs = getBigIntValue(col('event_ts'), r);
        expect(evTs === null ? null : evTs.toString()).toBe(pyEventTs[r]);
        expect(getUtf8Value(col('trace_id'), r)).toBe(pyTraceId[r]);
        expect(getNumberValue(col('span_id'), r)).toBe(pySpanId[r]);
        expect(getNumberValue(col('parent_span_id'), r)).toBe(pyParentSpanId[r]);
        expect(getUtf8Value(col('entry_type'), r)).toBe(pyEntryType[r]);
        expect(getUtf8Value(col('message'), r)).toBe(pyMessage[r]);
        expect(getNumberValue(col('cpu_us'), r)).toBe(pyCpu[r]);
        const rc = getBigIntValue(col('retry_count'), r);
        expect(rc === null ? null : Number(rc)).toBe(pyRetry[r]);
        expect(getBoolValue(col('cached'), r)).toBe(pyCached[r]);
        const uh = getFixedBinaryValue(col('user_hash'), r);
        const uhHex =
          uh === null
            ? null
            : Array.from(uh)
                .map((b) => b.toString(16).padStart(2, '0'))
                .join('');
        expect(uhHex).toBe(pyHash[r]);
      }

      // Reverse direction: generate an Arrow IPC File + Stream with pyarrow and decode with our TS decoder!
      const pyGenScript = `
import sys, pyarrow as pa, pyarrow.ipc as ipc
schema = pa.schema([
  pa.field("timestamp", pa.timestamp("ns"), nullable=False),
  pa.field("trace_id", pa.dictionary(pa.uint32(), pa.string()), nullable=False),
  pa.field("thread_id", pa.uint64(), nullable=False),
  pa.field("span_id", pa.uint32(), nullable=False),
  pa.field("parent_thread_id", pa.uint64(), nullable=True),
  pa.field("parent_span_id", pa.uint32(), nullable=True),
  pa.field("entry_type", pa.dictionary(pa.uint8(), pa.string()), nullable=False),
  pa.field("message", pa.string(), nullable=True),
  pa.field("ok_flag", pa.bool_(), nullable=True),
  pa.field("score", pa.float64(), nullable=True),
  pa.field("tag8", pa.binary(8), nullable=True),
])
batch = pa.record_batch([
  pa.array([1700000000000000000, 1700000000050000000], type=pa.timestamp("ns")),
  pa.array(["py-trace-1", "py-trace-1"]).dictionary_encode().cast(pa.dictionary(pa.uint32(), pa.string())),
  pa.array([42, 42], type=pa.uint64()),
  pa.array([1, 1], type=pa.uint32()),
  pa.array([None, None], type=pa.uint64()),
  pa.array([None, None], type=pa.uint32()),
  pa.array(["span-start", "span-ok"]).dictionary_encode().cast(pa.dictionary(pa.uint8(), pa.string())),
  pa.array(["py-span", None], type=pa.string()),
  pa.array([True, False], type=pa.bool_()),
  pa.array([3.5, None], type=pa.float64()),
  pa.array([b"abcdefgh", None], type=pa.binary(8)),
], schema=schema)
with ipc.new_file(sys.argv[1], schema) as w:
  w.write_batch(batch)
with ipc.new_stream(sys.argv[2], schema) as w:
  w.write_batch(batch)
`;
      const pyFile = join(dir, 'from-pyarrow.arrow');
      const pyStream = join(dir, 'from-pyarrow.arrows');
      const gen = spawnSync(py.bin, ['-c', pyGenScript, pyFile, pyStream], { env: py.env, encoding: 'utf8' });
      expect(gen.status).toBe(0);

      for (const p of [pyFile, pyStream]) {
        const rawBytes = readFileSync(p);
        const bytes = new Uint8Array(rawBytes.buffer, rawBytes.byteOffset, rawBytes.byteLength);
        const res = queryTraces([bytes], 5);
        expect(res.ok).toBe(true);
        if (!res.ok) throw new Error(res.error.message);
        expect(res.value.length).toBe(1);
        expect(res.value[0].traceId).toBe('py-trace-1');
        expect(res.value[0].wallMs).toBeCloseTo(50.0, 2);
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }, 30_000);
});

// ── 6. Live `scriptc`-Compiled WASM32 Kernel Instantiation & Parity ──────────

describe('scriptc/WASM32 scalar kernels (WebAssembly.instantiate)', () => {
  test('rejects invalid bytes and missing exports with typed errors', async () => {
    const invalid = await instantiateWasmKernels(new Uint8Array([0x00, 0x01, 0x02, 0x03]));
    expect(invalid.ok).toBe(false);
    if (!invalid.ok) {
      expect(invalid.error.code).toBe('INVALID_WASM_MODULE');
    }

    // Minimal valid empty WASM module header: \0asm\1\0\0\0
    const emptyWasm = new Uint8Array([0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00]);
    const missing = await instantiateWasmKernels(emptyWasm);
    expect(missing.ok).toBe(false);
    if (!missing.ok) {
      expect(missing.error.code).toBe('MISSING_EXPORTS');
    }
  });

  test('instantiates reproducible dist/kernels.wasm (no skip) and matches TypeScript kernels 100%', async () => {
    const wasmPath = join(PACKAGE_ROOT, 'dist', 'kernels.wasm');
    expect(existsSync(wasmPath)).toBe(true);

    // Verify deterministic byte-identical build on two consecutive runs into a temp dir.
    const buildDir = mkdtempSync(join(tmpdir(), 'lmao-arrow-wasm-repro-'));
    try {
      const outA = join(buildDir, 'a.wasm');
      const outB = join(buildDir, 'b.wasm');
      const scriptPath = join(PACKAGE_ROOT, 'scripts', 'build-wasm.mjs');
      const runA = spawnSync(process.execPath, [scriptPath, '--out', outA], { encoding: 'utf8' });
      const runB = spawnSync(process.execPath, [scriptPath, '--out', outB], { encoding: 'utf8' });
      expect(runA.status).toBe(0);
      expect(runB.status).toBe(0);
      const bytesA = readFileSync(outA);
      const bytesB = readFileSync(outB);
      const hashA = createHash('sha256').update(bytesA).digest('hex');
      const hashB = createHash('sha256').update(bytesB).digest('hex');
      expect(hashA).toBe(hashB);
      expect(bytesA.equals(bytesB)).toBe(true);
    } finally {
      rmSync(buildDir, { recursive: true, force: true });
    }

    const raw = readFileSync(wasmPath);
    const bytes = new Uint8Array(raw.byteLength);
    bytes.set(raw);

    const loaded = await instantiateWasmKernels(bytes);
    expect(loaded.ok).toBe(true);
    if (!loaded.ok) throw new Error(loaded.error.message);

    const { kernels } = loaded.value;
    for (const n of [0, 1, 2, 7, 8, 9, 15, 16, 17, 63, 64, 1023, 1024, 65535]) {
      expect(kernels.align8Kernel(n)).toBe(align8Kernel(n));
      expect(kernels.bitmapByteLenKernel(n)).toBe(bitmapByteLenKernel(n));
    }
    expect(kernels.bitmapByteLenKernel(-5)).toBe(0);

    for (let code = 0; code <= 26; code += 1) {
      expect(kernels.isEndEntryTypeKernel(code)).toBe(isEndEntryTypeKernel(code));
      expect(kernels.isFailedEntryTypeKernel(code)).toBe(isFailedEntryTypeKernel(code));
      expect(kernels.isNoteEntryTypeKernel(code)).toBe(isNoteEntryTypeKernel(code));
    }
    expect(kernels.isEndEntryTypeKernel(99)).toBe(0);
    expect(kernels.isFailedEntryTypeKernel(99)).toBe(0);
    expect(kernels.isNoteEntryTypeKernel(99)).toBe(0);
  });

  test('caches compiled WebAssembly.Module by content digest and rejects wrong-arity / non-numeric exports', async () => {
    const wasmPath = join(PACKAGE_ROOT, 'dist', 'kernels.wasm');
    expect(existsSync(wasmPath)).toBe(true);
    const raw = readFileSync(wasmPath);
    const copy1 = new Uint8Array(raw.byteLength);
    copy1.set(raw);
    const copy2 = new Uint8Array(raw.byteLength);
    copy2.set(raw);

    clearWasmModuleCache();
    expect(getWasmModuleCacheSize()).toBe(0);

    const compileSpy = spyOn(WebAssembly, 'compile');
    try {
      const r1 = await instantiateWasmKernels(copy1);
      const r2 = await instantiateWasmKernels(copy2);
      expect(r1.ok).toBe(true);
      expect(r2.ok).toBe(true);
      if (r1.ok && r2.ok) {
        expect(r1.value.instance).not.toBe(r2.value.instance);
        expect(r1.value.kernels.align8Kernel(9)).toBe(16);
        expect(r2.value.kernels.align8Kernel(9)).toBe(16);
      }
      expect(compileSpy).toHaveBeenCalledTimes(1);
      expect(getWasmModuleCacheSize()).toBe(1);
    } finally {
      compileSpy.mockRestore();
    }

    // Helper to build a tiny valid WASM module whose `align8Kernel` has a custom signature/body
    // while the other 4 exports have valid `(i32) -> i32`.
    const buildVariantWasm = (
      badTypeBytes: readonly number[],
      badBodyBytes: readonly number[],
    ): Uint8Array<ArrayBuffer> => {
      const encUleb = (n: number): number[] => {
        let v = n >>> 0;
        const out: number[] = [];
        do {
          let b = v & 0x7f;
          v >>>= 7;
          if (v !== 0) b |= 0x80;
          out.push(b);
        } while (v !== 0);
        return out;
      };
      const encSec = (id: number, payload: readonly number[]): number[] => [id, ...encUleb(payload.length), ...payload];
      const encVec = (items: readonly (readonly number[])[]): number[] => {
        const out = [...encUleb(items.length)];
        for (const it of items) out.push(...it);
        return out;
      };
      const encStr = (s: string): number[] => {
        const b = Array.from(new TextEncoder().encode(s));
        return [...encUleb(b.length), ...b];
      };
      const encBody = (ops: readonly number[]): number[] => {
        const b = [0x00, ...ops, 0x0b];
        return [...encUleb(b.length), ...b];
      };
      const names = [
        'align8Kernel',
        'bitmapByteLenKernel',
        'isEndEntryTypeKernel',
        'isFailedEntryTypeKernel',
        'isNoteEntryTypeKernel',
      ];
      const okBody = encBody([0x41, 0x00]);
      const rawBytes = [
        0x00,
        0x61,
        0x73,
        0x6d,
        0x01,
        0x00,
        0x00,
        0x00,
        // Type section: type 0 = (i32) -> i32, type 1 = custom bad type
        ...encSec(0x01, encVec([[0x60, 0x01, 0x7f, 0x01, 0x7f], badTypeBytes])),
        // Function section: fn 0 uses type 1 (bad), fns 1..4 use type 0
        ...encSec(0x03, encVec([[0x01], [0x00], [0x00], [0x00], [0x00]])),
        // Export section
        ...encSec(0x07, encVec(names.map((n, i) => [...encStr(n), 0x00, i]))),
        // Code section
        ...encSec(0x0a, encVec([encBody(badBodyBytes), okBody, okBody, okBody, okBody])),
      ];
      const buf = new ArrayBuffer(rawBytes.length);
      const out = new Uint8Array(buf);
      out.set(rawBytes);
      return out;
    };

    // 1. Wrong arity: (i32, i32) -> i32
    const wrongArityWasm = buildVariantWasm([0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7f], [0x41, 0x00]);
    const wrongArityRes = await instantiateWasmKernels(wrongArityWasm);
    expect(wrongArityRes.ok).toBe(false);
    if (!wrongArityRes.ok) {
      expect(wrongArityRes.error.code).toBe('INVALID_EXPORTS');
    }

    // 2. Void return: (i32) -> () (returns undefined, not a number)
    const voidRetWasm = buildVariantWasm([0x60, 0x01, 0x7f, 0x00], []);
    const voidRetRes = await instantiateWasmKernels(voidRetWasm);
    expect(voidRetRes.ok).toBe(false);
    if (!voidRetRes.ok) {
      expect(voidRetRes.error.code).toBe('INVALID_EXPORTS');
    }

    // 3. BigInt i64 return: (i32) -> i64
    const i64RetWasm = buildVariantWasm([0x60, 0x01, 0x7f, 0x01, 0x7e], [0x42, 0x00]);
    const i64RetRes = await instantiateWasmKernels(i64RetWasm);
    expect(i64RetRes.ok).toBe(false);
    if (!i64RetRes.ok) {
      expect(i64RetRes.error.code).toBe('INVALID_EXPORTS');
    }

    // 4. Non-finite f32 NaN return: (i32) -> f32 returning NaN (0x7fc00000)
    const nanRetWasm = buildVariantWasm([0x60, 0x01, 0x7f, 0x01, 0x7d], [0x43, 0x00, 0x00, 0xc0, 0x7f]);
    const nanRetRes = await instantiateWasmKernels(nanRetWasm);
    expect(nanRetRes.ok).toBe(false);
    if (!nanRetRes.ok) {
      expect(nanRetRes.error.code).toBe('INVALID_EXPORTS');
    }
  });
});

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
      [ENTRY_SIGNAL_ADMITTED, ENTRY_TYPE_SIGNAL_ADMITTED],
      [ENTRY_SIGNAL_ROUTED, ENTRY_TYPE_SIGNAL_ROUTED],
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
      const chunks: Uint8Array[] = new Array(count);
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

describe('kernels.wasm is built only by the store-pinned scriptc and wasm-ld', () => {
  const scriptPath = join(PACKAGE_ROOT, 'scripts', 'build-wasm.mjs');
  const identity = (env: NodeJS.ProcessEnv) =>
    spawnSync(process.execPath, [scriptPath, '--tool-identity'], { encoding: 'utf8', env });

  test('the tool identity names scriptc and wasm-ld by Nix store object', () => {
    const run = identity(process.env);
    expect(run.status).toBe(0);
    expect(run.stdout).toMatch(/^scriptc \/nix\/store\/[^/\n]+\nwasm-ld \/nix\/store\/[^/\n]+\n$/);
  });

  test('SCRIPTC_BIN and WASM_LD_BIN select nothing: neither is run, and identity and bytes are unchanged', () => {
    const dir = mkdtempSync(join(tmpdir(), 'lmao-arrow-wasm-override-'));
    try {
      const marker = join(dir, 'override-ran');
      const fake = join(dir, 'fake-tool');
      writeFileSync(fake, `#!/bin/sh\necho ran >> '${marker}'\nexit 1\n`, { mode: 0o755 });
      const env = { ...process.env, SCRIPTC_BIN: fake, WASM_LD_BIN: fake };
      const out = join(dir, 'kernels.wasm');
      const build = spawnSync(process.execPath, [scriptPath, '--out', out], { encoding: 'utf8', env });
      expect(build.stderr).toBe('');
      expect(build.status).toBe(0);
      expect(existsSync(marker)).toBe(false);
      expect(readFileSync(out).equals(readFileSync(join(PACKAGE_ROOT, 'dist', 'kernels.wasm')))).toBe(true);
      expect(identity(env).stdout).toBe(identity(process.env).stdout);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('a scriptc outside the Nix store first on PATH is refused, never used and never a key', () => {
    const dir = mkdtempSync(join(tmpdir(), 'lmao-arrow-wasm-host-'));
    try {
      const marker = join(dir, 'host-ran');
      writeFileSync(join(dir, 'scriptc'), `#!/bin/sh\necho ran >> '${marker}'\n`, { mode: 0o755 });
      const env = { ...process.env, PATH: `${dir}:${process.env.PATH ?? ''}` };
      const run = identity(env);
      expect(run.status).not.toBe(0);
      expect(run.stdout).toBe('');
      expect(run.stderr).toContain('outside the Nix store');
      const build = spawnSync(process.execPath, [scriptPath, '--out', join(dir, 'kernels.wasm')], {
        encoding: 'utf8',
        env,
      });
      expect(build.status).not.toBe(0);
      expect(existsSync(marker)).toBe(false);
      expect(existsSync(join(dir, 'kernels.wasm'))).toBe(false);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('scriptc/WASM32 kernels match the TypeScript kernels on all 16 exports', () => {
  test('every compiled function export agrees with its TypeScript kernel on results and on written memory', async () => {
    const raw = readFileSync(join(PACKAGE_ROOT, 'dist', 'kernels.wasm'));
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
});
