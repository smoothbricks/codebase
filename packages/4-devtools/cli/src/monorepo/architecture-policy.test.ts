import { describe, expect, it } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { evaluateArchitecturePolicy } from './architecture-policy.js';

const REPO_ROOT = join(import.meta.dir, '..', '..', '..', '..', '..');

function withTempWorkspace(files: Record<string, string>, run: (root: string) => void): void {
  const root = mkdtempSync(join(tmpdir(), 'smoo-arch-policy-'));
  try {
    for (const [relPath, content] of Object.entries(files)) {
      const full = join(root, relPath);
      mkdirSync(join(full, '..'), { recursive: true });
      writeFileSync(full, content, 'utf8');
    }
    run(root);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

describe('architecture policy gates', () => {
  it('passes cleanly on the relayered SmoothBricks workspace', () => {
    expect(evaluateArchitecturePolicy(REPO_ROOT)).toEqual([]);
  });

  it('rejects invalid layer folder names (LAYER-FOLDER)', () => {
    withTempWorkspace(
      {
        'package.json': JSON.stringify({ name: '@test/root', private: true, workspaces: ['packages/*/*'] }),
        'packages/0-invalid/foo/package.json': JSON.stringify({ name: '@test/foo', version: '0.1.0' }),
        'packages/10-too-high/bar/package.json': JSON.stringify({ name: '@test/bar', version: '0.1.0' }),
      },
      (root) => {
        const codes = evaluateArchitecturePolicy(root).map((f) => f.code);
        expect(codes).toContain('LAYER-FOLDER');
      },
    );
  });

  it('rejects upward layer dependencies (LAYER-UPWARD-DEP)', () => {
    withTempWorkspace(
      {
        'package.json': JSON.stringify({ name: '@test/root', private: true, workspaces: ['packages/*/*'] }),
        'packages/1-base/core/package.json': JSON.stringify({
          name: '@test/core',
          version: '0.1.0',
          dependencies: { '@test/store': 'workspace:*' },
        }),
        'packages/2-storage/store/package.json': JSON.stringify({ name: '@test/store', version: '0.1.0' }),
      },
      (root) => {
        const findings = evaluateArchitecturePolicy(root);
        expect(findings.map((f) => f.code)).toContain('LAYER-UPWARD-DEP');
      },
    );
  });

  it('rejects imports from layers 1..8 into 9-verification (LAYER-NO-IMPORT-VERIFICATION)', () => {
    withTempWorkspace(
      {
        'package.json': JSON.stringify({ name: '@test/root', private: true, workspaces: ['packages/*/*'] }),
        'packages/7-adapter/web/package.json': JSON.stringify({
          name: '@test/web',
          version: '0.1.0',
          devDependencies: { '@test/e2e': 'workspace:*' },
        }),
        'packages/9-verification/e2e/package.json': JSON.stringify({
          name: '@test/e2e',
          version: '0.1.0',
          private: true,
        }),
      },
      (root) => {
        const findings = evaluateArchitecturePolicy(root);
        expect(findings.map((f) => f.code)).toContain('LAYER-NO-IMPORT-VERIFICATION');
      },
    );
  });

  it('rejects intra-layer dependency cycles (LAYER-INTRA-CYCLE)', () => {
    withTempWorkspace(
      {
        'package.json': JSON.stringify({ name: '@test/root', private: true, workspaces: ['packages/*/*'] }),
        'packages/4-devtools/a/package.json': JSON.stringify({
          name: '@test/a',
          version: '0.1.0',
          dependencies: { '@test/b': 'workspace:*' },
        }),
        'packages/4-devtools/b/package.json': JSON.stringify({
          name: '@test/b',
          version: '0.1.0',
          dependencies: { '@test/a': 'workspace:*' },
        }),
      },
      (root) => {
        const findings = evaluateArchitecturePolicy(root);
        expect(findings.map((f) => f.code)).toContain('LAYER-INTRA-CYCLE');
      },
    );
  });

  it('rejects cross-package relative imports in src and tests (REL-IMPORT-CROSS-PKG)', () => {
    withTempWorkspace(
      {
        'package.json': JSON.stringify({ name: '@test/root', private: true, workspaces: ['packages/*/*'] }),
        'packages/1-base/a/package.json': JSON.stringify({ name: '@test/a', version: '0.1.0' }),
        'packages/1-base/a/src/index.ts': 'export const x = 1;\n',
        'packages/2-storage/b/package.json': JSON.stringify({ name: '@test/b', version: '0.1.0' }),
        'packages/2-storage/b/src/use.test.ts':
          "import { x } from '../../../1-base/a/src/index.js';\nconsole.log(x);\n",
      },
      (root) => {
        const findings = evaluateArchitecturePolicy(root);
        expect(findings.map((f) => f.code)).toContain('REL-IMPORT-CROSS-PKG');
      },
    );
  });

  it('rejects misordered export conditions and non-.d.ts types on built exports (MULTIPLAT-*)', () => {
    withTempWorkspace(
      {
        'package.json': JSON.stringify({ name: '@test/root', private: true, workspaces: ['packages/*/*'] }),
        'packages/1-base/lib/package.json': JSON.stringify({
          name: '@test/lib',
          version: '0.1.0',
          exports: {
            '.': {
              import: './dist/index.js',
              types: './src/index.ts',
              scriptc: './src/index.ts',
              default: './dist/index.js',
            },
          },
          imports: {
            '#internal': 'external-pkg/internal',
          },
          nx: {
            targets: {
              'scriptc-x64-linux': {
                outputs: ['{projectRoot}/dist/bin/lib'],
              },
            },
          },
        }),
        'packages/1-base/lib/tsconfig.lib.json': JSON.stringify({
          compilerOptions: { outDir: 'dist' },
        }),
      },
      (root) => {
        const codes = new Set(evaluateArchitecturePolicy(root).map((f) => f.code));
        expect(codes.has('MULTIPLAT-CONDITION-ORDER')).toBe(true);
        expect(codes.has('MULTIPLAT-TYPES-EMITTED')).toBe(true);
        expect(codes.has('MULTIPLAT-NO-SUBPATH-IMPORTS')).toBe(true);
        expect(codes.has('MULTIPLAT-DISJOINT-DIST')).toBe(true);
      },
    );
  });

  it('accepts valid multi-platform exports with scriptc -> types -> runtime order and disjoint dist dirs', () => {
    withTempWorkspace(
      {
        'package.json': JSON.stringify({ name: '@test/root', private: true, workspaces: ['packages/*/*'] }),
        'packages/1-base/lib/package.json': JSON.stringify({
          name: '@test/lib',
          version: '0.1.0',
          exports: {
            '.': {
              scriptc: './src/index.ts',
              types: './dist/ts/index.d.ts',
              bun: './src/index.ts',
              import: './dist/ts/index.js',
              default: './dist/ts/index.js',
            },
          },
          nx: {
            targets: {
              'scriptc-x64-linux': {
                outputs: ['{projectRoot}/dist/bin/lib'],
              },
            },
          },
        }),
        'packages/1-base/lib/tsconfig.lib.json': JSON.stringify({
          compilerOptions: { outDir: 'dist/ts' },
        }),
      },
      (root) => {
        expect(evaluateArchitecturePolicy(root)).toEqual([]);
      },
    );
  });

  it('scans scripts/ and benchmarks/ and handles regex literals containing quotes before imports', () => {
    withTempWorkspace(
      {
        'package.json': JSON.stringify({ name: '@test/root', private: true, workspaces: ['packages/*/*'] }),
        'packages/1-base/a/package.json': JSON.stringify({ name: '@test/a', version: '0.1.0' }),
        'packages/2-storage/b/package.json': JSON.stringify({ name: '@test/b', version: '0.1.0' }),
        'packages/2-storage/b/scripts/check.mjs': [
          "const re = /don't/;",
          'const ratio = 10 / 2;',
          "import { x } from '../../1-base/a/src/index.js';",
          'export { re, ratio, x };',
        ].join('\n'),
        'packages/2-storage/b/benchmarks/run.bench.ts':
          "import { y } from '../../1-base/a/src/index.js';\nexport { y };\n",
      },
      (root) => {
        const findings = evaluateArchitecturePolicy(root).filter((f) => f.code === 'REL-IMPORT-CROSS-PKG');
        expect(findings.map((f) => f.subject).sort()).toEqual([
          'packages/2-storage/b/benchmarks/run.bench.ts',
          'packages/2-storage/b/scripts/check.mjs',
        ]);
      },
    );
  });

  it('admits published package #* subpath imports whose targets stay strictly inside ./', () => {
    withTempWorkspace(
      {
        'package.json': JSON.stringify({ name: '@test/root', private: true, workspaces: ['packages/*/*'] }),
        'packages/1-base/vo/package.json': JSON.stringify({
          name: '@test/vo',
          version: '0.1.0',
          imports: {
            '#backing-check': {
              bun: './src/backing-check.ts',
              node: {
                types: './dist/ts/backing-check.d.ts',
                import: './dist/ts/backing-check.js',
              },
              default: './dist/ts/backing-check.js',
            },
            '#plain': './src/foo..bar.ts',
            '#pattern/*': './src/internal/*.js',
          },
        }),
      },
      (root) => {
        expect(evaluateArchitecturePolicy(root)).toEqual([]);
      },
    );
  });

  it('rejects published package #* subpath imports that escape, target externals, or are empty/invalid', () => {
    withTempWorkspace(
      {
        'package.json': JSON.stringify({ name: '@test/root', private: true, workspaces: ['packages/*/*'] }),
        'packages/1-base/lib/package.json': JSON.stringify({
          name: '@test/lib',
          version: '0.1.0',
          imports: {
            '#ok': './src/ok.ts',
            '#ext': 'other-package/internal',
            '#node-builtin': 'node:fs',
            '#parent': '../escape.js',
            '#dot-parent': './../escape.js',
            '#cancel-traversal': './src/../internal.js',
            '#deep-traversal': './src/a/../../escape.js',
            '#root-dir': './',
            '#dot-root': './.',
            '#backslash': './src\\..\\escape.js',
            '#empty': '',
            '#empty-obj': {},
            '#null-target': null,
            '#nested-leak': {
              bun: './src/ok.ts',
              node: {
                import: './src/ok.js',
                default: '../escape.js',
              },
            },
            '#nested-null': {
              bun: './src/ok.ts',
              browser: null,
            },
            '#nested-empty': {
              node: {},
            },
          },
        }),
      },
      (root) => {
        const findings = evaluateArchitecturePolicy(root).filter((f) => f.code === 'MULTIPLAT-NO-SUBPATH-IMPORTS');
        expect(findings).toHaveLength(1);
        const message = findings[0]?.message ?? '';
        expect(message).not.toContain('#ok');
        for (const key of [
          '#ext',
          '#node-builtin',
          '#parent',
          '#dot-parent',
          '#cancel-traversal',
          '#deep-traversal',
          '#root-dir',
          '#dot-root',
          '#backslash',
          '#empty',
          '#empty-obj',
          '#null-target',
          '#nested-leak',
          '#nested-null',
          '#nested-empty',
        ]) {
          expect(message).toContain(key);
        }
      },
    );
  });

  it('rejects native target outputting directly into dist/ts and parses JSONC tsconfig.lib.json', () => {
    withTempWorkspace(
      {
        'package.json': JSON.stringify({ name: '@test/root', private: true, workspaces: ['packages/*/*'] }),
        'packages/1-base/lib/package.json': JSON.stringify({
          name: '@test/lib',
          version: '0.1.0',
          nx: {
            targets: {
              'scriptc-x64-linux': {
                outputs: ['{projectRoot}/dist/ts'],
              },
            },
          },
        }),
        'packages/1-base/lib/tsconfig.lib.json':
          '{\n  // JSONC comment\n  "compilerOptions": { "outDir": "dist/ts", },\n}\n',
      },
      (root) => {
        const codes = new Set(evaluateArchitecturePolicy(root).map((f) => f.code));
        expect(codes.has('MULTIPLAT-DISJOINT-DIST')).toBe(true);
      },
    );
  });
});
