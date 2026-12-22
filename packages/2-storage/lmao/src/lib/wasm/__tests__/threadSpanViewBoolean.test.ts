import { describe, expect, it } from 'bun:test';
import { createTestOpMetadata, createTestSchema, createTestTraceRoot } from '../../__tests__/test-helpers.js';
import { decodeVocabularyMessage } from '../../resolveMessage.js';
import { S } from '../../schema/builder.js';
import { getVocabularyGeneration } from '../../vocabularyRegistry.js';
import { createThreadSpanView, type ThreadSpanBufferBinding, ThreadSpanCells } from '../threadSpanView.js';

describe('ThreadSpanView boolean bit-packed lane writes', () => {
  it('handles |= and &= ~ bit-packed writes on row 0 and log rows >= 2', () => {
    const schema = createTestSchema({ flag: S.boolean() });
    const cellBytes = new Uint8Array(1024);
    const binding: ThreadSpanBufferBinding = {
      capacity: 8,
      rowGeneration: 1,
      intern: (text: string) => (text.length > 0 ? 1 : 0),
      openSpan: () => (1n << 32n) | 0n,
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
    const view = createThreadSpanView({
      provider: undefined as never,
      cells,
      schema,
      traceRoot,
      opMetadata,
      callsiteMetadata: opMetadata,
      stats: { spansCreated: 0 },
    });
    view.openSpan('bool-lane');
    const lane = (view as unknown as { flag_values: number[] }).flag_values;
    // row 0 tag true (bit 0 set)
    lane[0] |= 1;
    // row 0 rewritten false (bit 0 cleared)
    lane[0] &= ~1;
    // row 0 rewritten true again (same value, activeRow === 0)
    lane[0] |= 1;
    // advance log index and set row 2 (bit 2)
    const logIdx = view.beginLog(8);
    view.message(logIdx, 'log');
    lane[logIdx >>> 3] |= 1 << (logIdx & 7);
    // clear row 2
    lane[logIdx >>> 3] &= ~(1 << (logIdx & 7));
    // verify row 0 is true (1) and row 2 is false (0)
    const flagField = view.fields.get('flag')!;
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
      openSpan: () => (1n << 32n) | 0n,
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
    const view = createThreadSpanView({
      provider: undefined as never,
      cells,
      schema,
      traceRoot,
      opMetadata,
      callsiteMetadata: opMetadata,
      stats: { spansCreated: 0 },
    });
    view.openSpan(0);
    expect(interned[0]).toBe(expectedLabel);
    expect(interned[0]).not.toBe('0');
  });
});
