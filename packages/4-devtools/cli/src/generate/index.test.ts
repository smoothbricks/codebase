import { describe, expect, it } from 'bun:test';
import { assertGenerateFlags, buildGenerateArgs, variants } from './index.js';

describe('package generator variants', () => {
  it('routes TypeScript and Rust scaffolds through the convention-owned generator', () => {
    expect(variants['ts-lib']).toMatchObject({
      generator: 'create-package',
      description: 'Create a TypeScript library package',
    });
    expect(variants['ts-lib']?.args('duration')).toEqual(['--name', 'duration', '--variant', 'ts-lib']);

    expect(variants['rust-crate']).toMatchObject({
      generator: 'create-package',
      description: 'Create a Rust workspace package',
    });
    expect(variants['rust-crate']?.args('ferris')).toEqual(['--name', 'ferris', '--variant', 'rust-crate']);
    expect(variants['rust-crate']?.options).toEqual([
      { flag: '--wasm', description: 'add wasm-bindgen web and Node.js output families' },
    ]);
  });

  it('builds closed CLI arguments from validated generator flags', () => {
    const pubFlags = assertGenerateFlags({ dryRun: false, public: true, wasm: false });
    expect(buildGenerateArgs('ts-lib', 'duration', pubFlags)).toEqual([
      'g',
      '@smoothbricks/nx-plugin:create-package',
      '--name',
      'duration',
      '--variant',
      'ts-lib',
      '--public',
    ]);

    const wasmDryRun = assertGenerateFlags({ dryRun: true, public: false, wasm: true });
    expect(buildGenerateArgs('rust-crate', 'ferris', wasmDryRun)).toEqual([
      'g',
      '@smoothbricks/nx-plugin:create-package',
      '--name',
      'ferris',
      '--variant',
      'rust-crate',
      '--wasm',
      '--dry-run',
    ]);

    expect(() => buildGenerateArgs('unknown-kind', 'pkg', pubFlags)).toThrow(/Unknown generator variant/);
  });
});
