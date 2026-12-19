import { describe, expect, it } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { CreateNodesResult } from 'nx/src/devkit-exports.js';
import {
  applyWorkspaceArtifactInference,
  type ArtifactInferenceBackend,
  classifyProducerArtifactRoles,
  DEFAULT_JS_ARTIFACT_INFERENCE_BACKEND,
  extractRustIncludePaths,
  extractTypeScriptSpecifiers,
  getArtifactInferenceBackend,
  interpolateOutputPattern,
  matchesLightweightGlob,
  OutputProducerIndex,
  registerArtifactInferenceBackend,
  resetArtifactInferenceBackend,
} from './artifact-inference.js';

describe('artifact-inference', () => {
  it('classifies producers into the 5 generic public artifact roles', () => {
    expect(
      classifyProducerArtifactRoles({
        projectName: 'schema',
        projectRoot: 'packages/schema',
        targetName: 'generate-types',
        target: { executor: 'nx:run-commands', outputs: ['{projectRoot}/src/generated.ts'] },
      }),
    ).toEqual(['codegen']);

    expect(
      classifyProducerArtifactRoles({
        projectName: 'worker',
        projectRoot: 'packages/worker',
        targetName: 'wrangler-types',
        target: { executor: 'nx:run-commands', outputs: ['{projectRoot}/worker-configuration.d.ts'] },
      }),
    ).toEqual(['codegen']);

    expect(
      classifyProducerArtifactRoles({
        projectName: 'validators',
        projectRoot: 'packages/validators',
        targetName: 'producer-validators',
        target: { executor: 'nx:run-commands', outputs: ['{projectRoot}/src/validators.ts'] },
      }),
    ).toEqual(['codegen']);

    expect(
      classifyProducerArtifactRoles({
        projectName: 'core',
        projectRoot: 'packages/core',
        targetName: 'tsc-js',
        target: { executor: '@smoothbricks/nx-plugin:typescript-emit', outputs: ['{projectRoot}/dist/'] },
      }),
    ).toEqual(['ts-types']);

    expect(
      classifyProducerArtifactRoles({
        projectName: 'native',
        projectRoot: 'packages/native',
        targetName: 'build-native',
        target: { executor: 'nx:run-commands', outputs: ['{projectRoot}/dist/libcore.a'] },
      }),
    ).toEqual(['native-lib']);

    expect(
      classifyProducerArtifactRoles({
        projectName: 'addon',
        projectRoot: 'packages/addon',
        targetName: 'napi-arm64-macos',
        target: { executor: 'nx:run-commands', outputs: ['{projectRoot}/dist/native/addon.darwin-arm64.node'] },
      }),
    ).toEqual(['native-lib']);

    expect(
      classifyProducerArtifactRoles({
        projectName: 'wasm-pkg',
        projectRoot: 'packages/wasm-pkg',
        targetName: 'build-wasm',
        target: { executor: 'nx:run-commands', outputs: ['{projectRoot}/dist-wasm/mod.wasm'] },
      }),
    ).toEqual(['wasm']);

    expect(
      classifyProducerArtifactRoles({
        projectName: 'cli',
        projectRoot: 'packages/cli',
        targetName: 'build-cli',
        target: { executor: 'nx:run-commands', outputs: ['{projectRoot}/dist/bin/my-cli'] },
      }),
    ).toEqual(['cli-bin']);

    expect(
      classifyProducerArtifactRoles({
        projectName: 'cli',
        projectRoot: 'packages/cli',
        targetName: 'scriptc-native',
        target: { executor: '@smoothbricks/nx-plugin:scriptc-native', outputs: ['{projectRoot}/dist-bin/my-cli'] },
      }),
    ).toEqual(['cli-bin']);

    // Validation/test targets are never classified as artifact producers.
    expect(
      classifyProducerArtifactRoles({
        projectName: 'core',
        projectRoot: 'packages/core',
        targetName: 'typecheck',
        target: { executor: 'nx:run-commands', options: { command: 'tsc -p tsconfig.lib.json --noEmit' } },
      }),
    ).toEqual([]);
  });

  it('interpolates Nx output tokens, matches lightweight globs, and resolves producers from OutputProducerIndex', () => {
    expect(
      interpolateOutputPattern('{options.output}/../', 'addon', 'packages/addon', {
        output: '{projectRoot}/dist/native/addon.node',
      }),
    ).toBe('packages/addon/dist/native/');

    expect(matchesLightweightGlob('packages/core/dist/**/*.{js,d.ts}', 'packages/core/dist/sub/index.d.ts')).toBe(true);
    expect(matchesLightweightGlob('packages/core/dist/**/*.{js,d.ts}', 'packages/core/src/index.ts')).toBe(false);

    const index = new OutputProducerIndex([
      {
        project: 'schema',
        projectRoot: 'packages/schema',
        target: 'generate-schema',
        outputs: ['{projectRoot}/src/generated/wire.ts', '{projectRoot}/crates/wire/src/gen.rs'],
      },
      {
        project: 'native',
        projectRoot: 'packages/native',
        target: 'build-native',
        outputs: ['{projectRoot}/dist/libbridge.a'],
      },
    ]);

    expect(index.findProducersForPath('packages/schema/src/generated/wire.ts').map((p) => p.key)).toEqual([
      'schema:generate-schema',
    ]);
    expect(index.findProducersForPath('packages/schema/crates/wire/src/gen.rs').map((p) => p.key)).toEqual([
      'schema:generate-schema',
    ]);
    expect(index.findProducersForPath('packages/native/dist/libbridge.a').map((p) => p.key)).toEqual([
      'native:build-native',
    ]);
  });

  it('extracts TypeScript import specifiers and Rust include! / include_bytes! paths', () => {
    const tsCode = `
      import type { Foo } from './generated/wire.js';
      import { bar } from '@acme/core';
      const dyn = await import('../other/mod.js');
      /// <reference path="./env.d.ts" />
      const bin = 'dist-bin/tool';
    `;
    expect(extractTypeScriptSpecifiers(tsCode, false)).toEqual([
      './generated/wire.js',
      '@acme/core',
      '../other/mod.js',
      './env.d.ts',
    ]);
    expect(extractTypeScriptSpecifiers(tsCode, true)).toContain('dist-bin/tool');

    const rsCode = `
      include!("generated/types.rs");
      const BYTES: &[u8] = include_bytes!("../fixtures/blob.bin");
      const SCHEMA: &str = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/gen/schema.json"));
    `;
    expect(extractRustIncludePaths(rsCode)).toEqual([
      'generated/types.rs',
      '../fixtures/blob.bin',
      'src/gen/schema.json',
    ]);
  });

  it('assigns narrow artifact-typed dependsOn for tsc-js, typecheck-tests, scriptc-native, and TS/Rust tests', () => {
    const workspaceRoot = mkdtempSync(join(tmpdir(), 'sb-artifact-inf-'));
    try {
      // 1. Runtime library with ts-types + native-lib + wasm + cli-bin (consumers of tsc-js must ONLY take ts-types)
      mkdirSync(join(workspaceRoot, 'packages/core/src'), { recursive: true });
      writeFileSync(
        join(workspaceRoot, 'packages/core/package.json'),
        JSON.stringify({
          name: '@acme/core',
          types: './dist/index.d.ts',
          exports: {
            '.': { types: './dist/index.d.ts', import: './dist/index.js' },
            './gen': { types: './src/generated.ts', import: './src/generated.ts' },
          },
          nx: {
            name: 'core',
            targets: {
              'generate-wire': {
                executor: 'nx:run-commands',
                outputs: ['{projectRoot}/src/generated.ts'],
                options: { command: 'bun run gen.ts' },
              },
              'build-native': {
                executor: 'nx:run-commands',
                outputs: ['{projectRoot}/dist/libcore.a'],
                options: { command: 'cargo build --release' },
              },
              'build-wasm': {
                executor: 'nx:run-commands',
                outputs: ['{projectRoot}/dist-wasm/core.wasm'],
                options: { command: 'cargo build --target wasm32-unknown-unknown' },
              },
              'build-cli': {
                executor: 'nx:run-commands',
                outputs: ['{projectRoot}/dist/bin/core-cli'],
                options: { command: 'scriptc build' },
              },
            },
          },
        }),
      );
      writeFileSync(join(workspaceRoot, 'packages/core/src/index.ts'), 'export const x = 1;\n');

      // 2. Dev-only helper package (must NOT leak into app:tsc-js, MUST appear in app:test / typecheck-tests)
      mkdirSync(join(workspaceRoot, 'packages/test-helpers/src'), { recursive: true });
      writeFileSync(
        join(workspaceRoot, 'packages/test-helpers/package.json'),
        JSON.stringify({
          name: '@acme/test-helpers',
          types: './dist/index.d.ts',
          nx: { name: 'test-helpers' },
        }),
      );
      writeFileSync(join(workspaceRoot, 'packages/test-helpers/src/index.ts'), 'export const helper = true;\n');

      // 3. Consumer app with runtime dep on core, devDep on test-helpers, TS import of core/gen, scriptc-native with --ffi, and TS test
      mkdirSync(join(workspaceRoot, 'packages/app/src'), { recursive: true });
      writeFileSync(
        join(workspaceRoot, 'packages/app/package.json'),
        JSON.stringify({
          name: '@acme/app',
          dependencies: { '@acme/core': 'workspace:*' },
          devDependencies: { '@acme/test-helpers': 'workspace:*' },
          nx: {
            name: 'app',
            targets: {
              'scriptc-linux-x64': {
                executor: '@smoothbricks/nx-plugin:scriptc-native',
                options: {
                  command: 'scriptc build --ffi ../core/dist/libcore.a',
                },
              },
              test: {
                executor: 'nx:run-commands',
                options: { command: 'bun test' },
              },
            },
          },
        }),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/app/src/index.ts'),
        `import { wire } from '@acme/core/gen';\nexport const v = wire;\n`,
      );
      writeFileSync(
        join(workspaceRoot, 'packages/app/src/index.test.ts'),
        `import { helper } from '@acme/test-helpers';\nexport const ok = helper;\n`,
      );

      // 4. Native Rust crate consumer whose Rust code uses include_bytes! on core's generated/native outputs
      mkdirSync(join(workspaceRoot, 'packages/rust-app/src'), { recursive: true });
      writeFileSync(
        join(workspaceRoot, 'packages/rust-app/package.json'),
        JSON.stringify({
          name: '@acme/rust-app',
          nx: {
            name: 'rust-app',
            targets: {
              'build-native': {
                executor: 'nx:run-commands',
                outputs: ['{projectRoot}/dist/librust_app.a'],
                options: { command: 'cargo build' },
              },
              'cargo-test': {
                executor: 'nx:run-commands',
                options: { command: 'cargo test' },
              },
            },
          },
        }),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/rust-app/src/lib.rs'),
        `const LIB: &[u8] = include_bytes!("../../core/dist/libcore.a");\n`,
      );

      const rawTuples: readonly (readonly [string, CreateNodesResult])[] = [
        [
          'packages/core/package.json',
          {
            projects: {
              'packages/core': {
                name: 'core',
                targets: {
                  'tsc-js': {
                    executor: '@smoothbricks/nx-plugin:typescript-emit',
                    outputs: ['{projectRoot}/dist/'],
                    dependsOn: ['^*-js'],
                  },
                },
              },
            },
          },
        ],
        [
          'packages/test-helpers/package.json',
          {
            projects: {
              'packages/test-helpers': {
                name: 'test-helpers',
                targets: {
                  'tsc-js': {
                    executor: '@smoothbricks/nx-plugin:typescript-emit',
                    outputs: ['{projectRoot}/dist/'],
                    dependsOn: ['^*-js'],
                  },
                },
              },
            },
          },
        ],
        [
          'packages/app/package.json',
          {
            projects: {
              'packages/app': {
                name: 'app',
                targets: {
                  'tsc-js': {
                    executor: '@smoothbricks/nx-plugin:typescript-emit',
                    outputs: ['{projectRoot}/dist/'],
                    dependsOn: ['^*-js', '^build'],
                  },
                  'typecheck-tests': {
                    executor: 'nx:run-commands',
                    dependsOn: ['^*-js', 'typecheck'],
                  },
                  'scriptc-linux-x64': {
                    executor: '@smoothbricks/nx-plugin:scriptc-native',
                    dependsOn: ['^*-js', '^build'],
                    options: { command: 'scriptc build --ffi ../core/dist/libcore.a' },
                  },
                  test: {
                    dependsOn: ['^build', 'build'],
                  },
                },
              },
            },
          },
        ],
        [
          'packages/rust-app/package.json',
          {
            projects: {
              'packages/rust-app': {
                name: 'rust-app',
                targets: {
                  'cargo-test': {
                    dependsOn: ['^build', 'build'],
                  },
                },
              },
            },
          },
        ],
      ];

      const inferred = applyWorkspaceArtifactInference(workspaceRoot, rawTuples);
      const appTargets = inferred[2]?.[1].projects?.['packages/app']?.targets;
      const rustTargets = inferred[3]?.[1].projects?.['packages/rust-app']?.targets;

      // app:tsc-js gets ONLY runtime ts-types (core:tsc-js) + auto-matched codegen (core:generate-wire),
      // NEVER devDependencies (test-helpers:tsc-js), NEVER ^build, NEVER native-lib/wasm/cli-bin.
      expect(appTargets?.['tsc-js']?.dependsOn).toEqual(['core:generate-wire', 'core:tsc-js']);

      // app:typecheck-tests keeps ^*-js (runtime + dev) + typecheck + auto-matched codegen.
      expect(appTargets?.['typecheck-tests']?.dependsOn).toEqual(['^*-js', 'typecheck', 'core:generate-wire']);

      // app:scriptc-linux-x64 gets runtime ts-types + auto-matched codegen + explicit --ffi native-lib, never ^build.
      expect(appTargets?.['scriptc-linux-x64']?.dependsOn).toEqual([
        'core:build-native',
        'core:generate-wire',
        'core:tsc-js',
      ]);

      // app:test replaces blanket ['^build', 'build'] with runtime+dev ts-types + auto-matched codegen (never native-lib/wasm/cli-bin).
      expect(appTargets?.test?.dependsOn).toEqual(['core:generate-wire', 'core:tsc-js', 'test-helpers:tsc-js']);

      // rust-app:cargo-test replaces blanket ['^build', 'build'] with own native-lib + Rust include_bytes! matched native-lib.
      expect(rustTargets?.['cargo-test']?.dependsOn).toEqual(['build-native', 'core:build-native']);
    } finally {
      rmSync(workspaceRoot, { recursive: true, force: true });
    }
  });

  it('supports injecting a custom ArtifactInferenceBackend and ignores commented imports', () => {
    expect(
      extractTypeScriptSpecifiers(
        "// import './fake.gen.js';\n/* import './block.gen.js'; */\nimport './real.gen.js';",
        false,
      ),
    ).toEqual(['./real.gen.js']);
    expect(extractRustIncludePaths('// include!("../gen/fake.rs");\ninclude!("../gen/real.rs");')).toEqual([
      '../gen/real.rs',
    ]);

    let matcherCalls = 0;
    let closureCalls = 0;
    let memoCalls = 0;
    const customBackend: ArtifactInferenceBackend = {
      createOutputMatcher(targets) {
        matcherCalls += 1;
        return DEFAULT_JS_ARTIFACT_INFERENCE_BACKEND.createOutputMatcher(targets);
      },
      resolveTransitiveTargets(owner, deps, getDeps, getTargets) {
        closureCalls += 1;
        return DEFAULT_JS_ARTIFACT_INFERENCE_BACKEND.resolveTransitiveTargets(owner, deps, getDeps, getTargets);
      },
      createMemoCache<V>(maxEntries: number) {
        memoCalls += 1;
        return DEFAULT_JS_ARTIFACT_INFERENCE_BACKEND.createMemoCache<V>(maxEntries);
      },
    };

    registerArtifactInferenceBackend(customBackend);
    try {
      expect(getArtifactInferenceBackend()).toBe(customBackend);
      const workspaceRoot = mkdtempSync(join(tmpdir(), 'smoo-backend-inject-'));
      try {
        mkdirSync(join(workspaceRoot, 'packages/lib/src'), { recursive: true });
        mkdirSync(join(workspaceRoot, 'packages/consumer/src'), { recursive: true });
        writeFileSync(
          join(workspaceRoot, 'packages/lib/package.json'),
          JSON.stringify({ name: '@test/lib', types: './dist/index.d.ts' }),
        );
        writeFileSync(
          join(workspaceRoot, 'packages/consumer/package.json'),
          JSON.stringify({
            name: '@test/consumer',
            dependencies: { '@test/lib': 'workspace:*' },
            devDependencies: { '@test/dev-only': 'workspace:*' },
          }),
        );
        writeFileSync(
          join(workspaceRoot, 'packages/consumer/src/index.ts'),
          "// import '../../lib/src/commented.gen.js';\nimport '../../lib/src/live.gen.js';\n",
        );

        const rawTuples: readonly (readonly [string, CreateNodesResult])[] = [
          [
            'packages/lib/package.json',
            {
              projects: {
                'packages/lib': {
                  name: 'lib',
                  root: 'packages/lib',
                  targets: {
                    'tsc-js': { executor: '@smoothbricks/nx-plugin:typescript-emit', outputs: ['{projectRoot}/dist'] },
                    'generate-live': { executor: 'nx:run-commands', outputs: ['{projectRoot}/src/live.gen.ts'] },
                    'generate-commented': {
                      executor: 'nx:run-commands',
                      outputs: ['{projectRoot}/src/commented.gen.ts'],
                    },
                    rustabi: { executor: 'nx:run-commands', outputs: ['{projectRoot}/crates/ffi/abi.h'] },
                  },
                },
              },
            },
          ],
          [
            'packages/consumer/package.json',
            {
              projects: {
                'packages/consumer': {
                  name: 'consumer',
                  root: 'packages/consumer',
                  targets: {
                    'tsc-js': {
                      executor: '@smoothbricks/nx-plugin:typescript-emit',
                      dependsOn: ['^build'],
                      outputs: ['{projectRoot}/dist'],
                    },
                  },
                },
              },
            },
          ],
        ];

        const inferred = applyWorkspaceArtifactInference(workspaceRoot, rawTuples, [
          { file: 'packages/consumer/src/index.ts', hash: 'h1' },
        ]);
        expect(matcherCalls).toBe(1);
        expect(closureCalls).toBeGreaterThan(0);
        expect(memoCalls).toBeGreaterThan(0);
        expect(inferred[1]?.[1].projects?.['packages/consumer']?.targets?.['tsc-js']?.dependsOn).toEqual([
          'lib:generate-live',
          'lib:tsc-js',
        ]);
      } finally {
        rmSync(workspaceRoot, { recursive: true, force: true });
      }
    } finally {
      resetArtifactInferenceBackend();
    }
    expect(getArtifactInferenceBackend()).toBe(DEFAULT_JS_ARTIFACT_INFERENCE_BACKEND);
  });

  it('narrows blanket ^build/build on ttsc-preloaded test targets while preserving ttsc-plugin-hosts dependencies', () => {
    const workspaceRoot = mkdtempSync(join(tmpdir(), 'artifact-inference-ttsc-hosts-'));
    try {
      mkdirSync(join(workspaceRoot, 'packages/runtime/src'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'packages/app/src'), { recursive: true });

      writeFileSync(
        join(workspaceRoot, 'packages/runtime/package.json'),
        JSON.stringify({
          name: '@repo/runtime',
          nx: { name: 'runtime' },
          exports: { '.': { types: './dist/index.d.ts', default: './dist/index.js' } },
        }),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/app/package.json'),
        JSON.stringify({
          name: '@repo/app',
          nx: {
            name: 'app',
            targets: {
              test: { executor: 'nx:run-commands', options: { command: 'bun test' } },
            },
          },
          dependencies: { '@repo/runtime': 'workspace:*' },
        }),
      );
      writeFileSync(join(workspaceRoot, 'packages/app/src/app.test.ts'), "import '@repo/runtime';\n");

      const rawTuples: readonly (readonly [string, CreateNodesResult])[] = [
        [
          'packages/runtime/package.json',
          {
            projects: {
              'packages/runtime': {
                name: 'runtime',
                root: 'packages/runtime',
                targets: {
                  'tsc-js': { executor: '@smoothbricks/nx-plugin:typescript-emit', outputs: ['{projectRoot}/dist'] },
                  'build-native': {
                    executor: 'nx:run-commands',
                    outputs: ['{projectRoot}/dist/libnative.a'],
                    options: { command: 'cargo build --release' },
                  },
                  build: { executor: 'nx:noop', dependsOn: ['tsc-js', 'build-native'] },
                },
              },
            },
          },
        ],
        [
          'packages/app/package.json',
          {
            projects: {
              'packages/app': {
                name: 'app',
                root: 'packages/app',
                targets: {
                  'tsc-js': { executor: '@smoothbricks/nx-plugin:typescript-emit', outputs: ['{projectRoot}/dist'] },
                  build: { executor: 'nx:noop', dependsOn: ['^build', 'tsc-js'] },
                  test: {
                    dependsOn: [
                      '^build',
                      'build',
                      'ttsc-plugin-hosts',
                      { projects: ['runtime'], target: 'ttsc-plugin-hosts' },
                    ],
                  },
                },
              },
            },
          },
        ],
      ];

      const inferred = applyWorkspaceArtifactInference(workspaceRoot, rawTuples);
      expect(inferred[1]?.[1].projects?.['packages/app']?.targets?.test?.dependsOn).toEqual([
        { projects: ['runtime'], target: 'ttsc-plugin-hosts' },
        'runtime:tsc-js',
        'ttsc-plugin-hosts',
      ]);
    } finally {
      rmSync(workspaceRoot, { recursive: true, force: true });
    }
  });

  it('drops non-ts-types self build from typecheck-tests while keeping ts-types and codegen producers', () => {
    const workspaceRoot = mkdtempSync(join(tmpdir(), 'artifact-inference-tct-native-'));
    try {
      mkdirSync(join(workspaceRoot, 'packages/superset/src'), { recursive: true });
      writeFileSync(
        join(workspaceRoot, 'packages/superset/package.json'),
        JSON.stringify({
          name: '@repo/superset',
          nx: { name: 'superset' },
        }),
      );
      writeFileSync(join(workspaceRoot, 'packages/superset/src/superset.test.ts'), 'export const ok = 1;\n');

      const rawTuples: readonly (readonly [string, CreateNodesResult])[] = [
        [
          'packages/superset/package.json',
          {
            projects: {
              'packages/superset': {
                name: 'superset',
                root: 'packages/superset',
                targets: {
                  build: {
                    executor: 'nx:run-commands',
                    outputs: ['{projectRoot}/dist/reducer.wasm'],
                    options: { command: 'stsc build src/index.ts --target=wasm32 --emit=wasm --out dist/reducer.wasm' },
                  },
                  'generate-wire': {
                    executor: 'nx:run-commands',
                    outputs: ['{projectRoot}/src/wire.gen.ts'],
                    options: { command: 'bun emit-wire.ts' },
                  },
                  'typecheck-tests': {
                    executor: 'nx:run-commands',
                    dependsOn: ['^*-js', 'build'],
                    options: { command: 'tsgo -p tsconfig.test.json --noEmit' },
                  },
                },
              },
            },
          },
        ],
      ];

      const inferred = applyWorkspaceArtifactInference(workspaceRoot, rawTuples);
      expect(inferred[0]?.[1].projects?.['packages/superset']?.targets?.['typecheck-tests']?.dependsOn).toEqual([
        '^*-js',
        'generate-wire',
      ]);
    } finally {
      rmSync(workspaceRoot, { recursive: true, force: true });
    }
  });

  it('recognizes stsc commands in isScriptcNativeTarget to narrow ^build and wire --ffi producers', () => {
    const workspaceRoot = mkdtempSync(join(tmpdir(), 'artifact-inference-stsc-'));
    try {
      mkdirSync(join(workspaceRoot, 'packages/ffi-lib/dist'), { recursive: true });
      mkdirSync(join(workspaceRoot, 'packages/app/src'), { recursive: true });
      writeFileSync(
        join(workspaceRoot, 'packages/ffi-lib/package.json'),
        JSON.stringify({ name: '@repo/ffi-lib', nx: { name: 'ffi-lib' } }),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/app/package.json'),
        JSON.stringify({
          name: '@repo/app',
          nx: { name: 'app' },
          dependencies: { '@repo/ffi-lib': 'workspace:*' },
        }),
      );
      writeFileSync(join(workspaceRoot, 'packages/app/src/main.ts'), 'export const x = 1;\n');

      const rawTuples: readonly (readonly [string, CreateNodesResult])[] = [
        [
          'packages/ffi-lib/package.json',
          {
            projects: {
              'packages/ffi-lib': {
                name: 'ffi-lib',
                root: 'packages/ffi-lib',
                targets: {
                  'emit-ffi': {
                    executor: 'nx:run-commands',
                    outputs: ['{projectRoot}/dist/ffi-profile.json'],
                    options: { command: 'bun emit-ffi.ts' },
                  },
                  'heavy-native': {
                    executor: 'nx:run-commands',
                    outputs: ['{projectRoot}/dist/libheavy.a'],
                    options: { command: 'cargo build --release' },
                  },
                },
              },
            },
          },
        ],
        [
          'packages/app/package.json',
          {
            projects: {
              'packages/app': {
                name: 'app',
                root: 'packages/app',
                targets: {
                  'build-stsc': {
                    executor: 'nx:run-commands',
                    dependsOn: ['^build'],
                    options: {
                      command:
                        'stsc build --ffi ../ffi-lib/dist/ffi-profile.json src/main.ts --emit=obj --out dist/app.o',
                    },
                  },
                },
              },
            },
          },
        ],
      ];

      const inferred = applyWorkspaceArtifactInference(workspaceRoot, rawTuples);
      expect(inferred[1]?.[1].projects?.['packages/app']?.targets?.['build-stsc']?.dependsOn).toEqual([
        'ffi-lib:emit-ffi',
      ]);
    } finally {
      rmSync(workspaceRoot, { recursive: true, force: true });
    }
  });
});
