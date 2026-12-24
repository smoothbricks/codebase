/**
 * DictionaryBuilder for Arrow string columns.
 *
 * Builds sorted Arrow dictionaries efficiently:
 * 1. Checks global interner for pre-encoded UTF-8 (enums, module names)
 * 2. Falls back to Utf8Encoder with 2nd-occurrence caching
 * 3. Determines index type (uint8/16/32) based on dictionary size
 */

import type { Acyclic, CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';
import { type IntType, uint8, uint16, uint32 } from '@uwdata/flechette';
import { getInterned } from './interner.js';
import type { SortedArray } from './sorted.js';
import { defaultUtf8Encoder, utf8ByteLength, type Utf8Encoder } from './utf8.js';

export type IndexArrayConstructor = Uint8ArrayConstructor | Uint16ArrayConstructor | Uint32ArrayConstructor;

const ARROW_UINT8: IntType = uint8();
const ARROW_UINT16: IntType = uint16();
const ARROW_UINT32: IntType = uint32();

/**
 * Finalized dictionary with consistent shape for V8 and `scriptc` static lowering.
 * Stores index and Arrow bit widths as unboxed `Int32` fields so `scriptc` lowers
 * the class statically while preserving `dict.indexArrayCtor` and `dict.arrowIndexType`.
 */
export class FinalizedDictionary implements Acyclic {
  public readonly data: Uint8Array;
  public readonly offsets: Int32Array;
  public readonly indexMap: Map<string, number>;
  private readonly indexBytes: number;
  private readonly arrowBits: number;

  constructor(
    /** Concatenated UTF-8 bytes */
    data: Uint8Array,
    /** Arrow-format offsets (length = uniqueCount + 1) */
    offsets: Int32Array,
    /** Map from string value to sorted index */
    indexMap: Map<string, number>,
    /** TypedArray constructor for creating index arrays */
    indexArrayCtor: IndexArrayConstructor,
    /** Arrow index type for creating Dictionary types */
    arrowIndexType: IntType,
  ) {
    this.data = data;
    this.offsets = offsets;
    this.indexMap = indexMap;
    this.indexBytes = indexArrayCtor === Uint8Array ? 1 : indexArrayCtor === Uint16Array ? 2 : 4;
    this.arrowBits = arrowIndexType.bitWidth === 8 ? 8 : arrowIndexType.bitWidth === 16 ? 16 : 32;
  }

  /** TypedArray constructor for creating index arrays */
  /** @checkfree */
  get indexArrayCtor(): NoThrow<CheckFree<Steady<IndexArrayConstructor>>> {
    return this.indexBytes === 1 ? Uint8Array : this.indexBytes === 2 ? Uint16Array : Uint32Array;
  }

  /** Arrow index type for creating Dictionary types */
  /** @checkfree */
  get arrowIndexType(): NoThrow<CheckFree<Steady<IntType>>> {
    return this.arrowBits === 8 ? ARROW_UINT8 : this.arrowBits === 16 ? ARROW_UINT16 : ARROW_UINT32;
  }
}

/**
 * Entry with pre-encoded UTF-8 bytes for direct dictionary creation.
 * Using a class ensures consistent shape for V8 optimization.
 */
export class PreEncodedEntry implements Acyclic {
  constructor(
    public readonly str: string,
    public readonly utf8: Uint8Array,
  ) {}
}

/** @checkfree */
function buildFromPreEncodedEntries<Entries extends readonly PreEncodedEntry[]>(entries: Entries): FinalizedDictionary {
  const uniqueCount: Int32 = entries.length | 0;
  const indexArrayCtor: IndexArrayConstructor =
    uniqueCount <= 255 ? Uint8Array : uniqueCount <= 65535 ? Uint16Array : Uint32Array;
  const arrowIndexType = uniqueCount <= 255 ? ARROW_UINT8 : uniqueCount <= 65535 ? ARROW_UINT16 : ARROW_UINT32;

  let totalBytes: Int32 = 0;
  for (let i: Int32 = 0; i < uniqueCount; i = (i + 1) | 0) {
    const entry = entries[i];
    if (entry !== undefined) {
      totalBytes = (totalBytes + (entry.utf8.length | 0)) | 0;
    }
  }

  const data = new Uint8Array(totalBytes);
  const offsets = new Int32Array((uniqueCount + 1) | 0);
  const indexMap = new Map<string, number>();

  let offset: Int32 = 0;
  for (let i: Int32 = 0; i < uniqueCount; i = (i + 1) | 0) {
    const entry = entries[i];
    if (entry === undefined) continue;
    offsets[i] = offset;
    indexMap.set(entry.str, i);
    data.set(entry.utf8, offset);
    offset = (offset + (entry.utf8.length | 0)) | 0;
  }
  offsets[uniqueCount] = offset;

  return new FinalizedDictionary(data, offsets, indexMap, indexArrayCtor, arrowIndexType);
}

/**
 * Create a finalized dictionary from pre-sorted, pre-encoded entries.
 * Use sortInPlace() to sort entries before calling this function.
 *
 * @param entries - SortedArray of {str, utf8} pairs (must be sorted and deduplicated)
 */
/** @checkfree */
export function createSortedDictionary(entries: SortedArray<PreEncodedEntry>): FinalizedDictionary {
  return buildFromPreEncodedEntries(entries);
}

/**
 * Create a finalized dictionary from unsorted, pre-encoded entries.
 * For text columns that don't require sorted dictionaries.
 *
 * @param entries - Array of {str, utf8} pairs (assumed deduplicated)
 */
/** @checkfree */
export function createDictionary(entries: readonly PreEncodedEntry[]): FinalizedDictionary {
  return buildFromPreEncodedEntries(entries);
}

interface TrackedEntry extends Acyclic {
  /** Pre-encoded UTF-8 bytes (from interner or 2nd occurrence) */
  utf8?: Uint8Array;
  /** Byte length (always known) */
  byteLength: number;
  /** Occurrence count (for 2nd-occurrence caching) */
  count: number;
}

// Static encoder instance (stateless)
const encoder = new TextEncoder();

//#region smoo/lmao!n/buffer-perf-dictionary
export class DictionaryBuilder {
  private entries = new Map<string, TrackedEntry>();
  private totalBytes = 0;
  private utf8Encoder: Utf8Encoder;
  private lastUniqueStr: string | undefined;
  private isInsertSorted = true;

  constructor(utf8Encoder?: Utf8Encoder) {
    this.utf8Encoder = utf8Encoder ?? defaultUtf8Encoder;
  }

  /**
   * Add a string to the dictionary.
   * Checks interner first, then uses encoder with 2nd-occurrence caching.
   */
  add(str: string): void {
    const existing = this.entries.get(str);
    if (existing) {
      existing.count++;
      // Cache UTF-8 on 2nd occurrence if not already cached
      if (existing.count === 2 && !existing.utf8) {
        existing.utf8 = this.utf8Encoder.encode(str);
      }
      return;
    }

    if (this.lastUniqueStr !== undefined && str < this.lastUniqueStr) {
      this.isInsertSorted = false;
    }
    this.lastUniqueStr = str;

    // Check interner for pre-encoded UTF-8
    const interned = getInterned(str);
    if (interned) {
      this.entries.set(str, {
        utf8: interned,
        byteLength: interned.length,
        count: 1,
      });
      this.totalBytes += interned.length;
      return;
    }

    // First occurrence - just track byte length
    const byteLength = utf8ByteLength(str);
    this.entries.set(str, { byteLength, count: 1 });
    this.totalBytes += byteLength;
  }

  /**
   * Get number of unique strings.
   */
  /** @checkfree */
  get size(): NoThrow<CheckFree<Steady<number>>> {
    return this.entries.size;
  }

  /**
   * Finalize dictionary into Arrow-compatible format.
   * @param sorted - if true, dictionary values are sorted alphabetically
   */
  finalize(sorted: boolean): FinalizedDictionary {
    const uniqueCount: Int32 = this.entries.size | 0;
    const indexArrayCtor: IndexArrayConstructor =
      uniqueCount <= 255 ? Uint8Array : uniqueCount <= 65535 ? Uint16Array : Uint32Array;
    const arrowIndexType = uniqueCount <= 255 ? ARROW_UINT8 : uniqueCount <= 65535 ? ARROW_UINT16 : ARROW_UINT32;

    const data = new Uint8Array(this.totalBytes);
    const offsets = new Int32Array((uniqueCount + 1) | 0);
    const indexMap = new Map<string, number>();

    let offset: Int32 = 0;
    if (!sorted || this.isInsertSorted) {
      // Direct single-pass Map iteration: zero key-array allocation and zero secondary Map.get probes.
      let idx: Int32 = 0;
      for (const [str, entry] of this.entries) {
        offsets[idx] = offset;
        indexMap.set(str, idx);
        if (entry.utf8) {
          data.set(entry.utf8, offset);
          offset = (offset + (entry.utf8.length | 0)) | 0;
        } else {
          const written: Int32 = (encoder.encodeInto(str, data.subarray(offset)).written ?? 0) | 0;
          offset = (offset + written) | 0;
        }
        idx = (idx + 1) | 0;
      }
    } else {
      const strings = [...this.entries.keys()].sort();
      for (let i: Int32 = 0; i < (strings.length | 0); i = (i + 1) | 0) {
        const str = strings[i];
        if (str === undefined) continue;
        const entry = this.entries.get(str);
        if (!entry) continue;

        offsets[i] = offset;
        indexMap.set(str, i);

        if (entry.utf8) {
          data.set(entry.utf8, offset);
          offset = (offset + (entry.utf8.length | 0)) | 0;
        } else {
          const written: Int32 = (encoder.encodeInto(str, data.subarray(offset)).written ?? 0) | 0;
          offset = (offset + written) | 0;
        }
      }
    }
    offsets[uniqueCount] = offset;

    return new FinalizedDictionary(data, offsets, indexMap, indexArrayCtor, arrowIndexType);
  }

  /**
   * Clear the builder for reuse.
   */
  /** @checkfree */
  clear(): NoThrow<CheckFree<Steady<void>>> {
    this.entries.clear();
    this.totalBytes = 0;
    this.lastUniqueStr = undefined;
    this.isInsertSorted = true;
  }
}
//#endregion smoo/lmao!n/buffer-perf-dictionary
