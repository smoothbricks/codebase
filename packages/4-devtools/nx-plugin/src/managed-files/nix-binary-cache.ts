import type { PackageNixBinaryCacheConfig } from '../workspace-manifest.js';

const NIX_PUBLIC_KEY_PATTERN = /^[A-Za-z0-9._-]+:([A-Za-z0-9+/]+={0,2})$/;

function assertNixCacheUrl(value: string): string {
  if (typeof value !== 'string' || value.length === 0 || /\s/.test(value) || value.includes("'")) {
    throw new Error(`smoo.nixBinaryCache url must be a whitespace-free http(s) URL, got ${JSON.stringify(value)}`);
  }
  let parsed: URL | null = null;
  try {
    parsed = new URL(value);
  } catch {
    parsed = null;
  }
  if (
    parsed === null ||
    (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') ||
    value.endsWith('/') ||
    parsed.username !== '' ||
    parsed.password !== '' ||
    parsed.search !== '' ||
    parsed.hash !== ''
  ) {
    throw new Error(
      `smoo.nixBinaryCache url needs a credential-free http(s) URL with no trailing slash, query, or fragment, got ${JSON.stringify(value)}`,
    );
  }
  return value;
}

function assertNixPublicKey(value: string): string {
  const match = typeof value === 'string' ? NIX_PUBLIC_KEY_PATTERN.exec(value) : null;
  if (match === null) {
    throw new Error(
      `smoo.nixBinaryCache publicKey must match <key-name>:<base64-ed25519-key>, got ${JSON.stringify(value)}`,
    );
  }
  const decoded = Buffer.from(match[1], 'base64');
  if (decoded.byteLength !== 32) {
    throw new Error(
      `smoo.nixBinaryCache publicKey must decode to a 32-byte Ed25519 public key, got ${String(decoded.byteLength)} bytes for ${JSON.stringify(value)}`,
    );
  }
  return value;
}

export interface NormalizedNixBinaryCacheEntry {
  readonly url: string;
  readonly publicKeys: readonly string[];
}

/** Validates and normalizes `smoo.nixBinaryCache` into a non-empty deduplicated list. */
export function normalizeNixBinaryCache(config: PackageNixBinaryCacheConfig): NormalizedNixBinaryCacheEntry[] {
  const rawList = Array.isArray(config) ? config : [config];
  if (rawList.length === 0) {
    throw new Error('smoo.nixBinaryCache must name at least one { url, publicKey } entry or be omitted');
  }
  const seenUrls = new Set<string>();
  const seenKeys = new Set<string>();
  const normalized: NormalizedNixBinaryCacheEntry[] = [];
  for (const entry of rawList) {
    const url = assertNixCacheUrl(entry.url);
    if (seenUrls.has(url)) {
      throw new Error(`smoo.nixBinaryCache duplicates url ${JSON.stringify(url)}`);
    }
    const rawKeys: string[] = [];
    if (entry.publicKey !== undefined) rawKeys.push(entry.publicKey);
    if (entry.publicKeys !== undefined) rawKeys.push(...entry.publicKeys);
    if (rawKeys.length === 0) {
      throw new Error(`smoo.nixBinaryCache entry for ${JSON.stringify(url)} must specify publicKey or publicKeys`);
    }
    const validatedKeys: string[] = [];
    for (const rawKey of rawKeys) {
      const key = assertNixPublicKey(rawKey);
      if (seenKeys.has(key)) {
        throw new Error(`smoo.nixBinaryCache duplicates publicKey ${JSON.stringify(key)}`);
      }
      seenKeys.add(key);
      validatedKeys.push(key);
    }
    seenUrls.add(url);
    normalized.push({ url, publicKeys: validatedKeys });
  }
  return normalized;
}

/**
 * Renders `tooling/direnv/nix-binary-cache.sh`, sourced by `.envrc`, `tooling/devenv`,
 * and `.github/actions/setup-devenv` so contributors and ephemeral runners pull prebuilt
 * Nix closures from the repository's public binary cache without manual configuration.
 */
export function renderNixBinaryCacheScript(config: PackageNixBinaryCacheConfig): string {
  const entries = normalizeNixBinaryCache(config);
  const substituters = entries.map((entry) => entry.url).join(' ');
  const publicKeys = entries.flatMap((entry) => entry.publicKeys).join(' ');
  return [
    '# Managed by `smoo monorepo` from package.json `smoo.nixBinaryCache`.',
    '# Sourced by `.envrc`, `tooling/devenv`, and `.github/actions/setup-devenv`.',
    `SMOO_NIX_EXTRA_SUBSTITUTERS='${substituters}'`,
    `SMOO_NIX_EXTRA_TRUSTED_PUBLIC_KEYS='${publicKeys}'`,
    '',
  ].join('\n');
}
