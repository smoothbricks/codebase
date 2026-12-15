import { describe, expect, it } from 'bun:test';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { filterSliceMetadata, packCrossTestSlice } from './cross-test-archive.js';

describe('cross-test-archive zero-lock slicing', () => {
  it('filters workspace binaries-metadata to one crate slice and preserves package non-test bins', () => {
    const targetDir = '/ws/target';
    const cargoMetadata = {
      target_directory: targetDir,
      packages: [
        { id: 'path+file:///ws/crates/alpha#0.1.0', name: 'alpha' },
        { id: 'path+file:///ws/crates/beta#0.1.0', name: 'beta' },
      ],
    };
    const binariesMetadata = {
      'rust-build-meta': {
        'target-directory': targetDir,
        'build-directory': targetDir,
        'base-output-directories': ['aarch64-apple-darwin/debug'],
        'non-test-binaries': {
          'path+file:///ws/crates/alpha#0.1.0': [
            {
              name: 'alpha-bin',
              kind: 'bin-exe',
              path: 'aarch64-apple-darwin/debug/alpha-bin',
              'build-platform': 'target',
            },
          ],
          'path+file:///ws/crates/beta#0.1.0': [
            {
              name: 'beta-bin',
              kind: 'bin-exe',
              path: 'aarch64-apple-darwin/debug/beta-bin',
              'build-platform': 'target',
            },
          ],
        },
        'build-script-out-dirs': {},
        'build-script-info': {},
        'linked-paths': [],
        platforms: {
          host: { platform: { triple: 'x86_64-unknown-linux-gnu' } },
          targets: [{ platform: { triple: 'aarch64-apple-darwin' } }],
        },
        'target-platform': 'aarch64-apple-darwin',
      },
      'rust-binaries': {
        alpha: {
          'binary-id': 'alpha',
          'binary-name': 'alpha',
          'package-id': 'path+file:///ws/crates/alpha#0.1.0',
          kind: 'lib',
          'binary-path': '/ws/target/aarch64-apple-darwin/debug/deps/alpha-111',
          'build-platform': 'target',
        },
        'alpha::t1': {
          'binary-id': 'alpha::t1',
          'binary-name': 't1',
          'package-id': 'path+file:///ws/crates/alpha#0.1.0',
          kind: 'test',
          'binary-path': '/ws/target/aarch64-apple-darwin/debug/deps/t1-222',
          'build-platform': 'target',
        },
        'alpha::t2': {
          'binary-id': 'alpha::t2',
          'binary-name': 't2',
          'package-id': 'path+file:///ws/crates/alpha#0.1.0',
          kind: 'test',
          'binary-path': '/ws/target/aarch64-apple-darwin/debug/deps/t2-333',
          'build-platform': 'target',
        },
        'alpha-proc-macro': {
          'binary-id': 'alpha-proc-macro',
          'binary-name': 'alpha_proc_macro',
          'package-id': 'path+file:///ws/crates/alpha#0.1.0',
          kind: 'proc-macro',
          'binary-path': '/ws/target/debug/deps/alpha_proc_macro-000',
          'build-platform': 'host',
        },
        beta: {
          'binary-id': 'beta',
          'binary-name': 'beta',
          'package-id': 'path+file:///ws/crates/beta#0.1.0',
          kind: 'lib',
          'binary-path': '/ws/target/aarch64-apple-darwin/debug/deps/beta-444',
          'build-platform': 'target',
        },
      },
    };

    const testSlice = filterSliceMetadata(cargoMetadata, binariesMetadata, {
      packageName: 'alpha',
      lib: false,
      bins: false,
      tests: ['t1'],
    });
    expect(Object.keys(testSlice.metadata['rust-binaries'])).toEqual(['alpha::t1']);
    expect(Object.keys(testSlice.metadata['rust-build-meta']['non-test-binaries'])).toEqual([
      'path+file:///ws/crates/alpha#0.1.0',
    ]);
    expect(testSlice.metadata['rust-build-meta']['build-directory']).toBeUndefined();
    expect(testSlice.binaryFiles.map((f) => f.archiveRel)).toEqual([
      'target/aarch64-apple-darwin/debug/alpha-bin',
      'target/aarch64-apple-darwin/debug/deps/t1-222',
    ]);

    const libSlice = filterSliceMetadata(cargoMetadata, binariesMetadata, {
      packageName: 'alpha',
      lib: true,
      bins: false,
      tests: [],
    });
    expect(Object.keys(libSlice.metadata['rust-binaries'])).toEqual(['alpha']);
  });

  it('packs a valid .tar.zst archive without invoking cargo when target build.key matches', () => {
    const root = mkdtempSync(join(tmpdir(), 'smoo-cross-pack-'));
    try {
      const targetDir = join(root, 'target');
      const sidecarDir = join(targetDir, 'nextest-cross/aarch64-apple-darwin');
      const binDir = join(targetDir, 'aarch64-apple-darwin/debug/deps');
      mkdirSync(sidecarDir, { recursive: true });
      mkdirSync(binDir, { recursive: true });
      mkdirSync(join(root, '.cache/nextest'), { recursive: true });

      const testBin = join(binDir, 'demo-123');
      writeFileSync(testBin, 'fake-macho-binary');
      writeFileSync(join(sidecarDir, 'build.key'), 'deadbeef\n');
      writeFileSync(join(root, '.cache/nextest/cross-build-aarch64-apple-darwin.key'), 'deadbeef\n');
      writeFileSync(
        join(sidecarDir, 'cargo-metadata.json'),
        JSON.stringify({ target_directory: targetDir, packages: [{ id: 'pkg-demo', name: 'demo' }] }),
      );
      writeFileSync(
        join(sidecarDir, 'binaries-metadata.json'),
        JSON.stringify({
          'rust-build-meta': {
            'target-directory': targetDir,
            'base-output-directories': ['aarch64-apple-darwin/debug'],
            'non-test-binaries': {},
            'build-script-out-dirs': {},
            'build-script-info': {},
            'linked-paths': [],
          },
          'rust-binaries': {
            demo: {
              'binary-id': 'demo',
              'binary-name': 'demo',
              'package-id': 'pkg-demo',
              kind: 'lib',
              'binary-path': testBin,
              'build-platform': 'target',
            },
          },
        }),
      );

      const archiveFile = '.cache/nextest/archive-aarch64-apple-darwin/demo.tar.zst';
      const result = packCrossTestSlice({
        cwd: root,
        triple: 'aarch64-apple-darwin',
        packageName: 'demo',
        keyFile: '.cache/nextest/cross-build-aarch64-apple-darwin.key',
        archiveFile,
        lib: false,
        bins: false,
        tests: [],
      });
      expect(result.mode).toBe('fast-pack');
      expect(existsSync(join(root, archiveFile))).toBe(true);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});
