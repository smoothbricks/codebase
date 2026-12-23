/**
 * SIEVE-based cache for UTF-8 string encoding
 *
 * Per string storage design specs:
 * - Category/text columns store raw JS strings in hot path (zero cost)
 * - UTF-8 encoding happens in cold path (Arrow conversion)
 * - Frequent strings benefit from caching to avoid re-encoding
 *
 * Uses SIEVE algorithm (NSDI'24) which is simpler AND better than LRU
 * for web workloads. SIEVE achieves ~9% lower miss ratio than LRU-K,
 * ARC, and 2Q while being much simpler to implement.
 *
 * @see https://junchengyang.com/publication/nsdi24-SIEVE.pdf
 */

import { SieveCache } from '@neophi/sieve-cache';
import type { Utf8Encoder } from '@smoothbricks/arrow-builder';
import type { Acyclic, CheckFree } from '@smoothbricks/aspects';

const DEFAULT_UTF8_CACHE_SIZE = 4096;
const EMPTY_UTF8_DATA = new Uint8Array(0);
const EMPTY_UTF8_OFFSETS = new Int32Array(1);

export type EncodedUtf8Batch = Acyclic<{ readonly data: Uint8Array; readonly offsets: Int32Array }>;
type Utf8CacheStats = Acyclic<{ hits: number; misses: number; hitRate: number; size: number }>;

//#region smoo/lmao!n/buffer-perf-utf8-cache
export class Utf8Cache implements Utf8Encoder {
  private readonly cache: SieveCache<string, Uint8Array>;
  private readonly encoder = new TextEncoder();
  private readonly maxSize: number;

  private hits = 0;
  private misses = 0;

  constructor(maxSize = DEFAULT_UTF8_CACHE_SIZE) {
    this.maxSize = maxSize;
    this.cache = new SieveCache<string, Uint8Array>(maxSize);
  }

  encode<S extends string>(str: S): Uint8Array {
    const cached = this.cache.get(str);
    if (cached !== undefined) {
      this.hits++;
      return cached;
    }

    this.misses++;
    const encoded = this.encoder.encode(str);
    this.cache.set(str, encoded);
    return encoded;
  }

  byteLength<S extends string>(str: S): number {
    const cached = this.cache.get(str);
    if (cached !== undefined) {
      this.hits++;
      return cached.length;
    }

    this.misses++;
    const encoded = this.encoder.encode(str);
    this.cache.set(str, encoded);
    return encoded.length;
  }

  encodeInto<S extends string>(str: S, buffer: Uint8Array, offset: number): number {
    const encoded = this.encode(str);
    buffer.set(encoded, offset);
    return encoded.length;
  }

  encodeMany<S extends string>(strings: readonly S[]): EncodedUtf8Batch {
    const n = strings.length;
    if (n === 0) {
      return { data: EMPTY_UTF8_DATA, offsets: EMPTY_UTF8_OFFSETS };
    }
    if (n === 1) {
      const bytes = this.encode(strings[0]);
      const offsets = new Int32Array(2);
      offsets[1] = bytes.length;
      return { data: bytes, offsets };
    }
    if (n > this.maxSize) {
      const offsets = new Int32Array(n + 1);
      let utf16Total = 0;
      for (let i = 0; i < n; i++) {
        utf16Total += strings[i].length;
        offsets[i + 1] = utf16Total;
      }
      const joinedBytes = this.encoder.encode(strings.join(''));
      this.misses += n;
      if (joinedBytes.length === utf16Total) {
        return { data: joinedBytes, offsets };
      }
      const encoded: Uint8Array[] = [];
      let totalSize = 0;
      for (let i = 0; i < n; i++) {
        const bytes = this.encoder.encode(strings[i]);
        encoded.push(bytes);
        totalSize += bytes.length;
        offsets[i + 1] = totalSize;
      }
      const data = new Uint8Array(totalSize);
      for (let i = 0; i < n; i++) {
        data.set(encoded[i], offsets[i]);
      }
      return { data, offsets };
    }

    const encoded: Uint8Array[] = [];
    const offsets = new Int32Array(n + 1);
    let totalSize = 0;

    for (let i = 0; i < n; i++) {
      const bytes = this.encode(strings[i]);
      encoded.push(bytes);
      totalSize += bytes.length;
      offsets[i + 1] = totalSize;
    }

    const data = new Uint8Array(totalSize);
    for (let i = 0; i < n; i++) {
      data.set(encoded[i], offsets[i]);
    }

    return { data, offsets };
  }

  get stats(): Utf8CacheStats {
    const total = this.hits + this.misses;
    return {
      hits: this.hits,
      misses: this.misses,
      hitRate: total > 0 ? this.hits / total : 0,
      size: this.cache.size,
    };
  }

  resetStats(): void {
    this.hits = 0;
    this.misses = 0;
  }

  clear(): void {
    this.cache.clear();
    this.hits = 0;
    this.misses = 0;
  }
}

/** @checkfree */
export function createUtf8Cache(maxSize?: number): CheckFree<Utf8Cache> {
  return new Utf8Cache(maxSize);
}

export const globalUtf8Cache = createUtf8Cache();
//#endregion smoo/lmao!n/buffer-perf-utf8-cache
