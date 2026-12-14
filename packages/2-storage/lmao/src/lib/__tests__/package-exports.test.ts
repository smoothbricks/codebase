import { describe, expect, it } from 'bun:test';
import typia from 'typia';

interface ExportConditionMap {
  readonly scriptc?: string;
  readonly types?: string;
  readonly workerd?: string;
  readonly 'react-native'?: string;
  readonly bun?: string;
  readonly development?: string;
  readonly browser?: string;
  readonly node?: string;
  readonly require?: string;
  readonly import?: string;
  readonly default?: string;
}

type ExportTarget = string | ExportConditionMap;

interface PackageManifest {
  readonly name: string;
  readonly imports?: Readonly<Record<string, string>>;
  readonly exports: Readonly<Record<string, ExportTarget>>;
}

interface WasmAllocatorShape {
  readonly capacity: number;
}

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

const assertPackageManifest = typia.createAssert<PackageManifest>();
const assertWasmAllocator = typia.createAssert<WasmAllocatorShape>();

function requireConditionMap(entry: ExportTarget | undefined, subpath: string): ExportConditionMap {
  if (entry === undefined || typeof entry === 'string') {
    throw new Error(`Expected condition map for export '${subpath}'`);
  }
  return entry;
}

function expectCoreConditions(entry: ExportTarget | undefined, subpath: string): void {
  const conditions = requireConditionMap(entry, subpath);
  expect(conditions.development).toBeUndefined();
  expect(conditions.types).toMatch(/\.d\.ts$/);
  expect(conditions.import).toMatch(/\.js$/);
  expect(conditions.default).toMatch(/\.js$/);
}

function expectCanonicalConditionOrder(conditions: ExportConditionMap, subpath: string): void {
  let maxRank = -1;
  for (const key of Object.keys(conditions)) {
    const rank = CANONICAL_CONDITION_ORDER[key];
    if (rank === undefined) continue;
    expect(rank, `exports[${subpath}] condition '${key}' out of canonical order`).toBeGreaterThanOrEqual(maxRank);
    maxRank = rank;
  }
}

async function readPackageManifest(packageUrl: URL): Promise<PackageManifest> {
  const raw: unknown = await Bun.file(packageUrl).json();
  return assertPackageManifest(raw);
}

describe('package export conditions', () => {
  it('lmao package exposes root + platform entry points with canonical MULTIPLAT-* conditions and zero #* shims', async () => {
    const manifest = await readPackageManifest(new URL('../../../package.json', import.meta.url));

    expect(manifest.imports).toBeUndefined();
    expectCoreConditions(manifest.exports['.'], '.');
    expectCoreConditions(manifest.exports['./node'], './node');
    expectCoreConditions(manifest.exports['./es'], './es');
    expectCoreConditions(manifest.exports['./react-native'], './react-native');
    expect(manifest.exports['./package.json']).toBe('./package.json');

    for (const [subpath, target] of Object.entries(manifest.exports)) {
      if (typeof target !== 'string') {
        expectCanonicalConditionOrder(target, subpath);
      }
    }
  });

  it('loads the declared published wasm module and the build its source authority selects', async () => {
    const packageUrl = new URL('../../../package.json', import.meta.url);
    const manifest = await readPackageManifest(packageUrl);
    const wasmConditions = requireConditionMap(manifest.exports['./wasm'], './wasm');
    const importTarget = wasmConditions.import;
    if (importTarget === undefined) {
      throw new Error('Expected ./wasm export to declare an import target');
    }
    const wasmModule: unknown = await import(new URL(importTarget, packageUrl).href);
    if (typeof wasmModule !== 'object' || wasmModule === null) {
      throw new Error('Published wasm module is not an object');
    }
    const createWasmAllocator: unknown = Reflect.get(wasmModule, 'createWasmAllocator');
    if (typeof createWasmAllocator !== 'function') {
      throw new Error('Published wasm module lacks createWasmAllocator');
    }

    const allocator = assertWasmAllocator(await Reflect.apply(createWasmAllocator, wasmModule, []));
    expect(allocator.capacity).toBe(64);
  });
});
