import { dictionary } from '@uwdata/flechette';
import { makeArrowColumn } from '../../arrow/flechette.js';
import { appendVocabularyDictionarySuffix, getVocabularyDictionaryPrefix } from '../../arrow/vocabularyDictionary.js';
import { resolveEntryType } from '../../resolveMessage.js';
import { ENTRY_TYPE_ERROR, ENTRY_TYPE_SPAN_START, ENTRY_TYPE_TRACE } from '../../schema/systemSchema.js';
import type { AnySpanBuffer } from '../../types.js';
import { globalUtf8Cache } from '../../utf8Cache.js';
import { type BuiltMessageColumn, ensureValidPrefixBitmap, UINT32_TYPE } from './layout-and-scope.js';

function assertStaticKind(
  genNumber: number,
  idsLength: number,
  kindTags: Uint8Array,
  row: number,
  entryType: number,
  denseIndex: number,
): void {
  if (denseIndex >= idsLength) {
    throw new Error(`Invalid vocabulary dense index ${denseIndex} for generation ${genNumber}`);
  }
  const expectedKind =
    entryType === ENTRY_TYPE_SPAN_START ? 2 : entryType >= ENTRY_TYPE_TRACE && entryType <= ENTRY_TYPE_ERROR ? 1 : 0;
  if (expectedKind === 0) {
    throw new Error(`Entry type ${entryType} at row ${row} cannot carry a static vocabulary identity`);
  }
  const actualKind = kindTags[denseIndex];
  if (actualKind !== expectedKind) {
    throw new Error(
      `Vocabulary kind ${actualKind} at dense index ${denseIndex} does not match entry type ${entryType} at row ${row}`,
    );
  }
}

export function buildMessageColumn(
  buffers: AnySpanBuffer[],
  totalRows: number,
  dictionaryId?: number,
  materializeEntryTypes = true,
): BuiltMessageColumn {
  const firstBuf = buffers[0];
  if (firstBuf === undefined) {
    throw new TypeError('buildMessageColumn requires at least one buffer');
  }
  let generation = firstBuf._vocabularyGeneration;
  for (let index = 1; index < buffers.length; index++) {
    const b = buffers[index];
    if (b !== undefined && b._vocabularyGeneration.generation > generation.generation) {
      generation = b._vocabularyGeneration;
    }
  }
  const prefix = getVocabularyDictionaryPrefix(generation);
  const valueToDenseIndex = prefix.valueToDenseIndex;
  const prefixLen = prefix.length;
  const indices = new Uint32Array(totalRows);
  const entryTypeIndices = materializeEntryTypes ? new Int8Array(totalRows) : undefined;
  let nullBitmap: Uint8Array | undefined;
  let nullCount = 0;
  let rowOffset = 0;
  let suffixValues: string[] | undefined;
  let suffixIndices: Map<string, number> | undefined;
  let lastDynamicMessage: string | undefined;
  let lastDynamicResolved = 0;

  const resolveDynamicMessage = (message: string): number => {
    if (message === lastDynamicMessage) return lastDynamicResolved;
    const staticIndex = valueToDenseIndex.get(message);
    if (staticIndex !== undefined) {
      lastDynamicMessage = message;
      lastDynamicResolved = staticIndex;
      return staticIndex;
    }
    let dynamicIndex = suffixIndices?.get(message);
    if (dynamicIndex === undefined) {
      suffixValues ??= [];
      suffixIndices ??= new Map<string, number>();
      dynamicIndex = suffixValues.length;
      suffixValues.push(message);
      suffixIndices.set(message, dynamicIndex);
    }
    const resolved = prefixLen + dynamicIndex;
    lastDynamicMessage = message;
    lastDynamicResolved = resolved;
    return resolved;
  };

  for (let b = 0; b < buffers.length; b++) {
    const buffer = buffers[b];
    if (buffer === undefined) continue;
    const writeCount = buffer._writeIndex;
    if (writeCount === 0) continue;

    const bufGen = buffer._vocabularyGeneration;
    const genNumber = bufGen.generation;
    const genIdsLen = bufGen.ids.length;
    const genKindTags = bufGen.kindTags;
    const spanName = buffer._spanName;
    const terminalMessage = buffer._terminalMessage;
    const messageValues = buffer.message_values;
    const layout = buffer._messagePhysicalLayout;

    if (layout !== 'current' && layout !== 'specialized') {
      // Fast path for modern `packed-row-headers` layout
      const rowHeaders = buffer._rowHeaders;
      if (rowHeaders === undefined) throw new TypeError('Packed message layout is missing row headers');
      for (let row = 0; row < writeCount; row++) {
        const outputRow = rowOffset + row;
        const header = rowHeaders[row] ?? 0;
        const entryType = header & 0xff;
        const encodedDenseIndex = header >>> 8;
        if (entryTypeIndices !== undefined) entryTypeIndices[outputRow] = entryType;

        if (row >= 2) {
          if (encodedDenseIndex !== 0) {
            const dictIdx = encodedDenseIndex - 1;
            assertStaticKind(genNumber, genIdsLen, genKindTags, row, entryType, dictIdx);
            indices[outputRow] = dictIdx;
            if (nullBitmap !== undefined) nullBitmap[outputRow >>> 3] |= 1 << (outputRow & 7);
            continue;
          }
          const message = messageValues?.[row];
          if (message === undefined) {
            nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, outputRow);
            nullCount++;
            continue;
          }
          indices[outputRow] = resolveDynamicMessage(message);
          if (nullBitmap !== undefined) nullBitmap[outputRow >>> 3] |= 1 << (outputRow & 7);
          continue;
        }

        const hasDedicatedMessage =
          (row === 0 && spanName !== undefined) || (row === 1 && terminalMessage !== undefined);
        let dictionaryIndex: number | undefined;
        if (encodedDenseIndex !== 0) {
          if (hasDedicatedMessage) {
            throw new Error(`Packed row ${row} has conflicting static and dedicated message storage`);
          }
          dictionaryIndex = encodedDenseIndex - 1;
        }
        if (row === 0 && typeof spanName === 'number') {
          if (messageValues?.[0] !== undefined) {
            throw new Error(`Row ${row} has conflicting dedicated static and raw message storage`);
          }
          dictionaryIndex ??= spanName;
        }
        if (dictionaryIndex !== undefined) {
          assertStaticKind(genNumber, genIdsLen, genKindTags, row, entryType, dictionaryIndex);
        } else {
          const message =
            row === 0 && typeof spanName === 'string'
              ? spanName
              : row === 1 && terminalMessage !== undefined
                ? terminalMessage
                : messageValues?.[row];
          if (message === undefined) {
            nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, outputRow);
            nullCount++;
            continue;
          }
          dictionaryIndex = resolveDynamicMessage(message);
        }
        indices[outputRow] = dictionaryIndex;
        if (nullBitmap !== undefined) nullBitmap[outputRow >>> 3] |= 1 << (outputRow & 7);
      }
      rowOffset += writeCount;
      continue;
    }

    const isLocalU16 = layout === 'current';
    const messageIds = isLocalU16 ? buffer._messageIds : undefined;
    const localDict = isLocalU16 ? buffer._opMetadata._physicalLayoutPlan?.localMessageDictionary : undefined;
    const logHeaders = isLocalU16 ? undefined : buffer._logHeaders;

    for (let row = 0; row < writeCount; row++) {
      const outputRow = rowOffset + row;
      const hasDedicatedMessage = (row === 0 && spanName !== undefined) || (row === 1 && terminalMessage !== undefined);
      let dictionaryIndex: number | undefined;
      const entryType = resolveEntryType(buffer, row);

      if (isLocalU16) {
        const localId = messageIds?.[row];
        const rawMessage = messageValues?.[row];
        if (row === 0 && typeof spanName === 'number') {
          if ((localId !== undefined && localId > 0) || rawMessage !== undefined) {
            throw new Error(`Local row ${row} has conflicting static message identities`);
          }
          dictionaryIndex = spanName;
        } else if (localId !== undefined && localId > 0) {
          if (hasDedicatedMessage || rawMessage !== undefined) {
            throw new Error(`Local row ${row} has conflicting static and raw message storage`);
          }
          dictionaryIndex = localDict?.[localId - 1];
          if (dictionaryIndex === undefined) throw new Error(`Missing local message dictionary entry ${localId}`);
        }
      } else {
        const encodedDenseIndex = logHeaders?.[row];
        if (encodedDenseIndex !== undefined && encodedDenseIndex > 0) {
          if (hasDedicatedMessage || messageValues?.[row] !== undefined) {
            throw new Error(`Global row ${row} has conflicting static and raw message storage`);
          }
          dictionaryIndex = encodedDenseIndex - 1;
        }
      }

      if (row === 0 && typeof spanName === 'number') {
        if (messageValues?.[0] !== undefined) {
          throw new Error(`Row ${row} has conflicting dedicated static and raw message storage`);
        }
        dictionaryIndex ??= spanName;
      }

      if (entryTypeIndices !== undefined) entryTypeIndices[outputRow] = entryType;
      if (dictionaryIndex !== undefined) {
        assertStaticKind(genNumber, genIdsLen, genKindTags, row, entryType, dictionaryIndex);
      } else {
        const message =
          row === 0 && typeof spanName === 'string'
            ? spanName
            : row === 1 && terminalMessage !== undefined
              ? terminalMessage
              : messageValues?.[row];
        if (message === undefined) {
          nullBitmap = ensureValidPrefixBitmap(nullBitmap, totalRows, outputRow);
          nullCount++;
          continue;
        }
        dictionaryIndex = resolveDynamicMessage(message);
      }
      indices[outputRow] = dictionaryIndex;
      if (nullBitmap !== undefined) {
        nullBitmap[outputRow >>> 3] |= 1 << (outputRow & 7);
      }
    }
    rowOffset += writeCount;
  }

  let messageDictionary = prefix.column;
  if (suffixValues !== undefined) {
    const encoded = globalUtf8Cache.encodeMany(suffixValues);
    const suffix = makeArrowColumn({
      type: prefix.valueType,
      length: suffixValues.length,
      nullCount: 0,
      offsets: encoded.offsets,
      values: encoded.data,
    });
    messageDictionary = appendVocabularyDictionarySuffix(prefix, suffix, suffixValues);
  }

  return {
    column: makeArrowColumn({
      type:
        dictionaryId === undefined
          ? dictionary(prefix.valueType, UINT32_TYPE)
          : dictionary(prefix.valueType, UINT32_TYPE, false, dictionaryId),
      length: totalRows,
      nullCount,
      values: indices,
      validity: nullCount > 0 ? nullBitmap : undefined,
      dictionary: messageDictionary,
    }),
    ...(entryTypeIndices !== undefined ? { entryTypeIndices } : {}),
  };
}
