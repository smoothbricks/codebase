import { describe, expect, it } from 'bun:test';

const CANONICAL_CONDITION_ORDER: Readonly<Record<string, number>> = {
  scriptc: 0,
  types: 1,
  workerd: 2,
  'react-native': 3,
  bun: 4,
  development: 5,
  browser: 6,
  node: 7,
  require: 8,
  import: 9,
  default: 10,
};

function expectCanonicalOrder(entry: Readonly<Record<string, string>>, subpath: string): void {
  let maxRank = -1;
  for (const key of Object.keys(entry)) {
    const rank = CANONICAL_CONDITION_ORDER[key];
    if (rank === undefined) continue;
    expect(rank, `exports[${subpath}] condition '${key}' out of canonical order`).toBeGreaterThanOrEqual(maxRank);
    maxRank = rank;
  }
}

describe('Package exports', () => {
  it('resolves root export', async () => {
    const mod = await import('@smoothbricks/arrow-builder');
    expect(typeof mod.createColumnBuffer).toBe('function');
    expect(typeof mod.createColumnWriter).toBe('function');
    expect(typeof mod.createTableFromBatches).toBe('function');
    expect(typeof mod.S).toBe('object');
  });

  it('exposes canonical MULTIPLAT-* export conditions with emitted .d.ts and zero #* subpath imports', async () => {
    const pkg = await import('@smoothbricks/arrow-builder/package.json');
    // nodenext module resolution wraps JSON imports in { default: ... }
    const meta = pkg.default;
    expect(meta.name).toBe('@smoothbricks/arrow-builder');
    expect('imports' in meta).toBe(false);
    expect(meta.exports['./package.json']).toBe('./package.json');

    for (const subpath of ['.', './arrow', './schema'] as const) {
      const entry = meta.exports[subpath];
      expect(entry.types).toMatch(/\.d\.ts$/);
      expect(entry.import).toMatch(/\.js$/);
      expect(entry.default).toMatch(/\.js$/);
      expect('development' in entry).toBe(false);
      expectCanonicalOrder(entry, subpath);
    }
  });
});
