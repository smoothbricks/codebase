/**
 * Closed-generic `SpanContext` constructor cache with 1-slot MRU `(capabilities, keysRef)`
 * fast hit and zero-allocation sorted-key canonicalization.
 */

export interface LayoutCacheEntry<TCtor> {
  readonly byZeroKeyMask: Map<number, TCtor>;
  readonly byLayoutKey: Map<string, TCtor>;
  mruKeysRef: readonly string[] | undefined;
  mruCaps: number;
  mruCtor: TCtor | undefined;
}

export interface CanonicalLayoutLookup<TCtor> {
  readonly hit: TCtor | undefined;
  readonly canonicalKeys: readonly string[];
  readonly cacheKey: string | undefined;
}

export function createLayoutCacheEntry<TCtor>(): LayoutCacheEntry<TCtor> {
  return {
    byZeroKeyMask: new Map(),
    byLayoutKey: new Map(),
    mruKeysRef: undefined,
    mruCaps: -1,
    mruCtor: undefined,
  };
}

export function isSortedKeyList(keys: readonly string[]): boolean {
  for (let i = 1; i < keys.length; i++) {
    const prev = keys[i - 1];
    const cur = keys[i];
    if (prev !== undefined && cur !== undefined && prev > cur) return false;
  }
  return true;
}

export function lookupCachedLayout<TCtor>(
  cache: LayoutCacheEntry<TCtor>,
  capabilities: number,
  userContextKeys: readonly string[],
): CanonicalLayoutLookup<TCtor> {
  const count = userContextKeys.length;
  if (count === 0) {
    return {
      hit: cache.byZeroKeyMask.get(capabilities),
      canonicalKeys: userContextKeys,
      cacheKey: undefined,
    };
  }
  if (cache.mruCaps === capabilities && cache.mruKeysRef === userContextKeys && cache.mruCtor !== undefined) {
    return {
      hit: cache.mruCtor,
      canonicalKeys: userContextKeys,
      cacheKey: undefined,
    };
  }
  const canonicalKeys = count === 1 || isSortedKeyList(userContextKeys) ? userContextKeys : [...userContextKeys].sort();
  const cacheKey =
    count === 1 ? `${capabilities}:${canonicalKeys[0] ?? ''}` : `${capabilities}:${canonicalKeys.join('\u0000')}`;
  const hit = cache.byLayoutKey.get(cacheKey);
  if (hit !== undefined) {
    cache.mruKeysRef = userContextKeys;
    cache.mruCaps = capabilities;
    cache.mruCtor = hit;
  }
  return { hit, canonicalKeys, cacheKey };
}

export function storeCachedLayout<TCtor>(
  cache: LayoutCacheEntry<TCtor>,
  capabilities: number,
  userContextKeys: readonly string[],
  cacheKey: string | undefined,
  ctor: TCtor,
): void {
  if (cacheKey === undefined) {
    cache.byZeroKeyMask.set(capabilities, ctor);
  } else {
    cache.byLayoutKey.set(cacheKey, ctor);
    cache.mruKeysRef = userContextKeys;
    cache.mruCaps = capabilities;
    cache.mruCtor = ctor;
  }
}
