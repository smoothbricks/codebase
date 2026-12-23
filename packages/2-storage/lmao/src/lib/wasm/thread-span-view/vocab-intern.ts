/**
 * Per-cells vocabulary dense-index -> store-ordinal cache for {@link ThreadSpanView.openSpan}.
 *
 * Stored inline on {@link ThreadSpanCells} (eliminating `WeakMap` hashing) so
 * numeric dense vocabulary span names decode UTF-8 and intern into the store
 * at most once per `binding.rowGeneration`, turning subsequent numeric
 * `openSpan(vocabIndex)` calls into an O(1) dense integer array load while
 * invalidating automatically across `reset()` / `retain_open()`.
 */

import { decodeVocabularyMessage } from '../../resolveMessage.js';
import { getVocabularyGeneration, type VocabularyGeneration } from '../../vocabularyRegistry.js';
import type { ThreadSpanViewBinding as ThreadSpanBufferBinding } from './cells.js';

export interface VocabCacheCarrier {
  readonly binding: ThreadSpanBufferBinding;
  _vocabRowGen: number;
  _vocabOrdinals: (number | undefined)[];
}

export function internThreadSpanName(
  cells: VocabCacheCarrier,
  vocabGen: VocabularyGeneration,
  name: string | number,
): number {
  const binding = cells.binding;
  if (typeof name === 'string') {
    return binding.intern(name);
  }
  const rowGen = binding.rowGeneration;
  let ordinals = cells._vocabOrdinals;
  if (cells._vocabRowGen !== rowGen) {
    cells._vocabRowGen = rowGen;
    ordinals = [];
    cells._vocabOrdinals = ordinals;
  } else {
    const hit = ordinals[name];
    if (hit !== undefined) return hit;
  }
  const activeGen = name < vocabGen.ids.length ? vocabGen : getVocabularyGeneration();
  const label = decodeVocabularyMessage(activeGen, name);
  const ordinal = binding.intern(label);
  if (ordinal !== 0) {
    ordinals[name] = ordinal;
  }
  return ordinal;
}
