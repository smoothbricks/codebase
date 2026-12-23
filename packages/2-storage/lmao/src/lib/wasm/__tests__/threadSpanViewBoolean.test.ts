import { describe, expect, it } from 'bun:test';
import { createTestOpMetadata, createTestSchema, createTestTraceRoot } from '../../__tests__/test-helpers.js';
import { decodeVocabularyMessage } from '../../resolveMessage.js';
import { S } from '../../schema/builder.js';
import type { ThreadSpanBufferProvider } from '../../ThreadBufferStrategy.js';
import { getVocabularyGeneration } from '../../vocabularyRegistry.js';
import type { ThreadSpanBufferBinding } from '../threadSpanBuffer.js';
import { createThreadSpanView, isThreadSpanView, ThreadSpanCells } from '../threadSpanView.js';

function createUnusedProvider(binding: ThreadSpanBufferBinding): ThreadSpanBufferProvider {
  return {
    createBinding: () => binding,
    toArrowTable: () => {
      throw new Error('unused in test');
    },
  };
}

describe('ThreadSpanView boolean bit-packed lane writes', () => {
  it('handles |= and &= ~ bit-packed writes on row 0 and log rows >= 2', () => {
    const schema = createTestSchema({ flag: S.boolean() });
    const cellBytes = new Uint8Array(1024);
    const binding: ThreadSpanBufferBinding = {
      capacity: 8,
      rowGeneration: 1,
      intern: (text: string) => (text.length > 0 ? 1 : 0),
      free: () => {},
      reset: () => 0,
      openSpan: () => (1n << 32n) | 0n,
      openSpanStatic: () => (1n << 32n) | 0n,
      end: () => 0,
      setCompletionMessage: () => 0,
      appendLog: () => (1n << 32n) | 2n,
      appendLogStatic: () => (1n << 32n) | 2n,
      setScope: () => 0,
      spanStartRow: () => 0,
      attributeCells: () => cellBytes,
    };
    const cells = new ThreadSpanCells(binding);
    const traceRoot = createTestTraceRoot('bool-lane-trace');
    const opMetadata = createTestOpMetadata({ name: 'bool-lane', line: 1 });
    const spanBuffer = createThreadSpanView({
      provider: createUnusedProvider(binding),
      cells,
      schema,
      traceRoot,
      opMetadata,
      callsiteMetadata: opMetadata,
      stats: { capacity: 8, totalWrites: 0, spansCreated: 0 },
    });
    if (!isThreadSpanView(spanBuffer)) {
      throw new Error('expected ThreadSpanView');
    }
    spanBuffer.openSpan('bool-lane');
    const lane = spanBuffer.flag_values;
    // row 0 tag true (bit 0 set)
    lane[0] |= 1;
    // row 0 rewritten false (bit 0 cleared)
    lane[0] &= ~1;
    // row 0 rewritten true again (same value, activeRow === 0)
    lane[0] |= 1;
    // advance log index and set row 2 (bit 2)
    const logIdx = spanBuffer.beginLog(8);
    spanBuffer.message(logIdx, 'log');
    lane[logIdx >>> 3] |= 1 << (logIdx & 7);
    // clear row 2
    lane[logIdx >>> 3] &= ~(1 << (logIdx & 7));
    // verify row 0 is true (1) and row 2 is false (0)
    const flagField = spanBuffer.fields.get('flag');
    if (!flagField) {
      throw new Error('expected flag field');
    }
    const u32 = new Uint32Array(cellBytes.buffer);
    expect(u32[cells.word(flagField.index, 0) * 2]).toBe(1);
    expect(u32[cells.word(flagField.index, 2) * 2]).toBe(0);
  });

  it('decodes numeric dense vocabulary span names in openSpan', () => {
    const gen = getVocabularyGeneration();
    if (gen.ids.length === 0) return;
    const expectedLabel = decodeVocabularyMessage(gen, 0);
    const interned: string[] = [];
    const schema = createTestSchema({ flag: S.boolean() });
    const cellBytes = new Uint8Array(1024);
    const binding: ThreadSpanBufferBinding = {
      capacity: 8,
      rowGeneration: 1,
      intern: (text: string) => {
        interned.push(text);
        return interned.length;
      },
      free: () => {},
      reset: () => 0,
      openSpan: () => (1n << 32n) | 0n,
      openSpanStatic: () => (1n << 32n) | 0n,
      end: () => 0,
      setCompletionMessage: () => 0,
      appendLog: () => (1n << 32n) | 2n,
      appendLogStatic: () => (1n << 32n) | 2n,
      setScope: () => 0,
      spanStartRow: () => 0,
      attributeCells: () => cellBytes,
    };
    const cells = new ThreadSpanCells(binding);
    const traceRoot = createTestTraceRoot('vocab-span-trace');
    const opMetadata = createTestOpMetadata({ name: 'vocab-span', line: 1 });
    const spanBuffer = createThreadSpanView({
      provider: createUnusedProvider(binding),
      cells,
      schema,
      traceRoot,
      opMetadata,
      callsiteMetadata: opMetadata,
      stats: { capacity: 8, totalWrites: 0, spansCreated: 0 },
    });
    if (!isThreadSpanView(spanBuffer)) {
      throw new Error('expected ThreadSpanView');
    }
    spanBuffer.openSpan(0);
    expect(interned[0]).toBe(expectedLabel);
    expect(interned[0]).not.toBe('0');
  });
});

describe('Wave 50: zero-Map inline/dense-array log rows, lazy fakeToReal sync, and non-pow2 multi-block ThreadSpanCells', () => {
  it('tracks 1-log inline and multi-log dense rows without eager Map, invalidates across rowGeneration, and syncs lazy fakeToReal', () => {
    const schema = createTestSchema({ count: S.number() });
    const block0 = new Uint8Array(512);
    const block1 = new Uint8Array(512);
    let nextRow = 2;
    let gen = 1;
    let released = false;
    const binding: ThreadSpanBufferBinding = {
      capacity: 5,
      get rowGeneration() {
        return gen;
      },
      intern: (text: string) => (text.length > 0 ? 1 : 0),
      free: () => {},
      reset: () => 0,
      openSpan: () => (7n << 32n) | 0n,
      openSpanStatic: () => (7n << 32n) | 0n,
      end: () => 0,
      setCompletionMessage: () => 0,
      appendLog: () => {
        const r = nextRow;
        nextRow += 1;
        return (7n << 32n) | BigInt(r);
      },
      appendLogStatic: () => (7n << 32n) | 2n,
      setScope: () => 0,
      spanStartRow: () => (released ? -1 : 0),
      attributeCells: (b: number) => (b === 0 ? block0 : block1),
    };
    const cells = new ThreadSpanCells(binding);
    const traceRoot = createTestTraceRoot('w50-trace');
    const opMetadata = createTestOpMetadata({ name: 'w50-op', line: 1 });
    const view = createThreadSpanView({
      provider: createUnusedProvider(binding),
      cells,
      schema,
      traceRoot,
      opMetadata,
      callsiteMetadata: opMetadata,
      stats: { spansCreated: 0 },
    });
    if (!isThreadSpanView(view)) throw new Error('expected ThreadSpanView');
    expect(isThreadSpanView(null)).toBe(false);
    expect(isThreadSpanView(42)).toBe(false);

    view.openSpan('w50-op');
    // 1st log row (stored inline in _lastFake/_lastFakeRow, block 0 row 2)
    const f2 = view.beginLog(8);
    view.message(f2, 'first');
    view.count_values[f2] = 100;
    expect(view.physicalRow(f2)).toBe(2);

    // Generation bump while still 1-log inline: invalidates row 2 -> NO_ROW without throwing
    gen = 2;
    expect(view.physicalRow(f2)).toBe(-1);

    // 2nd .. 6th log rows cross into dense _fakeRows and block 1 (rows >= 5 on capacity=5)
    const f3 = view.beginLog(8);
    view.message(f3, 'second');
    const f4 = view.beginLog(8);
    view.message(f4, 'third');
    const f5 = view.beginLog(8);
    view.message(f5, 'fourth');
    const f6 = view.beginLog(8);
    view.message(f6, 'fifth'); // physical row 6 -> block 1 local 1!
    view.count_values[f6] = 600;

    const countField = view.fields.get('count');
    if (!countField) throw new Error('expected count field');
    const b1f64 = new Float64Array(block1.buffer);
    expect(b1f64[cells.word(countField.index, 6)]).toBe(600);

    // Lazy fakeToReal materialization preserves all insertion-order mappings
    expect([...view.fakeToReal.entries()]).toEqual([
      [2, -1],
      [3, 3],
      [4, 4],
      [5, 5],
      [6, 6],
    ]);

    released = true;
    gen = 3;
    expect(view.physicalRow(f6)).toBe(-1);
  });
});

describe('Wave 69: zero-Proxy SpanLogger/ResultWriter fast paths, 4-slot inline fake rows, and per-cells vocab cache', () => {
  it('caches numeric dense vocabulary span names per rowGeneration and re-interns on generation advance', () => {
    const gen = getVocabularyGeneration();
    if (gen.ids.length === 0) return;
    let rowGen = 1;
    let internCalls = 0;
    const schema = createTestSchema({ flag: S.boolean() });
    const cellBytes = new Uint8Array(1024);
    const binding: ThreadSpanBufferBinding = {
      capacity: 8,
      get rowGeneration() {
        return rowGen;
      },
      intern: () => {
        internCalls += 1;
        return internCalls;
      },
      free: () => {},
      reset: () => 0,
      openSpan: () => (1n << 32n) | 0n,
      openSpanStatic: () => (1n << 32n) | 0n,
      end: () => 0,
      setCompletionMessage: () => 0,
      appendLog: () => (1n << 32n) | 2n,
      appendLogStatic: () => (1n << 32n) | 2n,
      setScope: () => 0,
      spanStartRow: () => 0,
      attributeCells: () => cellBytes,
    };
    const cells = new ThreadSpanCells(binding);
    const traceRoot = createTestTraceRoot('w69-vocab');
    const opMetadata = createTestOpMetadata({ name: 'w69-vocab', line: 1 });
    const provider = createUnusedProvider(binding);

    const v1 = createThreadSpanView({
      provider,
      cells,
      schema,
      traceRoot,
      opMetadata,
      callsiteMetadata: opMetadata,
      stats: { spansCreated: 0 },
    });
    v1.openSpan(0);
    expect(internCalls).toBe(1);

    const v2 = createThreadSpanView({
      provider,
      cells,
      schema,
      traceRoot,
      opMetadata,
      callsiteMetadata: opMetadata,
      stats: { spansCreated: 0 },
    });
    v2.openSpan(0);
    expect(internCalls).toBe(1);

    // Advancing rowGeneration invalidates cached store ordinals
    rowGen = 2;
    const v3 = createThreadSpanView({
      provider,
      cells,
      schema,
      traceRoot,
      opMetadata,
      callsiteMetadata: opMetadata,
      stats: { spansCreated: 0 },
    });
    v3.openSpan(0);
    expect(internCalls).toBe(2);
  });

  it('keeps <= 4 log rows strictly in inline scalar slots without allocating _fakeRows or _fakeToReal', () => {
    const schema = createTestSchema({ count: S.number() });
    const cellBytes = new Uint8Array(1024);
    let nextRow = 2;
    const binding: ThreadSpanBufferBinding = {
      capacity: 16,
      rowGeneration: 1,
      intern: () => 1,
      free: () => {},
      reset: () => 0,
      openSpan: () => (1n << 32n) | 0n,
      openSpanStatic: () => (1n << 32n) | 0n,
      end: () => 0,
      setCompletionMessage: () => 0,
      appendLog: () => {
        const r = nextRow;
        nextRow += 1;
        return (1n << 32n) | BigInt(r);
      },
      appendLogStatic: () => (1n << 32n) | 2n,
      setScope: () => 0,
      spanStartRow: () => 0,
      attributeCells: () => cellBytes,
    };
    const cells = new ThreadSpanCells(binding);
    const traceRoot = createTestTraceRoot('w69-inline4');
    const opMetadata = createTestOpMetadata({ name: 'w69-inline4', line: 1 });
    const view = createThreadSpanView({
      provider: createUnusedProvider(binding),
      cells,
      schema,
      traceRoot,
      opMetadata,
      callsiteMetadata: opMetadata,
      stats: { spansCreated: 0 },
    });
    view.openSpan('w69-inline4');
    for (let k = 0; k < 4; k += 1) {
      const fake = view.beginLog(8);
      view.message(fake, `m${k}`);
      expect(view.physicalRow(fake)).toBe(2 + k);
    }
    expect(view._fakeRows).toBeUndefined();
    expect(view._fakeToReal).toBeUndefined();
    expect(view._msgLane).toBeUndefined();
    expect(view._msgIdsLane).toBeUndefined();
  });
});
