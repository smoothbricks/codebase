import { afterEach, describe, expect, it } from 'bun:test';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { classifyProducerArtifactRoles } from './artifact-inference.js';
import { prepareTaskOutputs } from './executors/output-prep.js';
import { runTypeScriptEmit } from './executors/typescript-emit/executor.js';
import {
  discoverAuxiliaryTsconfigsFromFs,
  inferAuxiliaryTsconfigArtifactRoles,
  inferAuxiliaryTypescriptTargets,
  inferStscLeafTargets,
} from './inference.js';
import type { WorkspaceDirEntry, WorkspaceFs } from './model.js';

const tempDirs: string[] = [];

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) {
      rmSync(dir, { recursive: true, force: true });
    }
  }
});

function createMemoryFs(files: Readonly<Record<string, string>>): WorkspaceFs {
  const normalized = new Map<string, string>();
  for (const [k, v] of Object.entries(files)) {
    normalized.set(k.replace(/^\.\//, ''), v);
  }
  return {
    exists(relPath: string): boolean {
      const key = relPath.replace(/^\.\//, '');
      if (normalized.has(key)) return true;
      const prefix = `${key}/`;
      for (const existing of normalized.keys()) {
        if (existing.startsWith(prefix)) return true;
      }
      return false;
    },
    readText(relPath: string): string {
      const key = relPath.replace(/^\.\//, '');
      const text = normalized.get(key);
      if (text === undefined) throw new Error(`ENOENT: ${relPath}`);
      return text;
    },
    readdir(relPath: string): readonly WorkspaceDirEntry[] {
      const prefix = relPath === '.' || relPath === '' ? '' : `${relPath.replace(/^\.\//, '')}/`;
      const seen = new Map<string, WorkspaceDirEntry>();
      for (const existing of normalized.keys()) {
        if (!existing.startsWith(prefix)) continue;
        const rest = existing.slice(prefix.length);
        const slash = rest.indexOf('/');
        if (slash === -1) {
          seen.set(rest, { name: rest, isFile: true, isDirectory: false });
        } else {
          const dirName = rest.slice(0, slash);
          if (!seen.has(dirName)) {
            seen.set(dirName, { name: dirName, isFile: false, isDirectory: true });
          }
        }
      }
      return [...seen.values()];
    },
  };
}

describe('auxiliary tsconfig.<role>.json inference', () => {
  it('discovers auxiliary emit tsconfigs, skips reserved/noEmit/unsafe configs, and infers tsc-<role> leaves', () => {
    const fs = createMemoryFs({
      'packages/wire/tsconfig.lib.json': JSON.stringify({ compilerOptions: { outDir: 'dist' } }),
      'packages/wire/tsconfig.test.json': JSON.stringify({ compilerOptions: { noEmit: true } }),
      'packages/wire/tsconfig.wire-corpus-manifest.json': `// comment\n{\n  "compilerOptions": {\n    "outDir": "./dist-wire-corpus-manifest/",\n  },\n}`,
      'packages/wire/tsconfig.producer-validators.json': JSON.stringify({
        compilerOptions: { outDir: 'dist-validators' },
      }),
      'packages/wire/tsconfig.tree.json': JSON.stringify({
        compilerOptions: { outDir: 'dist-tree' },
      }),
      'packages/wire/tsconfig.build.json': JSON.stringify({
        compilerOptions: { outDir: 'dist-build' },
      }),
      'packages/wire/tsconfig.check-only.json': JSON.stringify({
        compilerOptions: { outDir: 'dist-check', noEmit: true },
      }),
      'packages/wire/tsconfig.escape.json': JSON.stringify({
        compilerOptions: { outDir: '../outside' },
      }),
    });

    const discovered = discoverAuxiliaryTsconfigsFromFs(fs, 'packages/wire', ['tsconfig.lib.json']);
    expect(discovered).toEqual([
      {
        role: 'build',
        configFile: 'tsconfig.build.json',
        outDir: 'dist-build',
        artifactRoles: ['ts-types'],
      },
      {
        role: 'producer-validators',
        configFile: 'tsconfig.producer-validators.json',
        outDir: 'dist-validators',
        artifactRoles: ['ts-types', 'codegen'],
      },
      {
        role: 'tree',
        configFile: 'tsconfig.tree.json',
        outDir: 'dist-tree',
        artifactRoles: ['ts-types'],
      },
      {
        role: 'wire-corpus-manifest',
        configFile: 'tsconfig.wire-corpus-manifest.json',
        outDir: 'dist-wire-corpus-manifest',
        artifactRoles: ['ts-types', 'codegen'],
      },
    ]);

    const targets = inferAuxiliaryTypescriptTargets({
      projectRoot: 'packages/wire',
      configs: discovered,
      toolchainInputs: ['{workspaceRoot}/tsconfig.base.json'],
      compileEnvInputs: [],
      declaredTargetNames: new Set(['tsc-tree']),
    });

    expect(Object.keys(targets).sort()).toEqual(['tsc-build', 'tsc-producer-validators', 'tsc-wire-corpus-manifest']);
    expect(targets['tsc-wire-corpus-manifest']).toMatchObject({
      executor: '@smoothbricks/nx-plugin:typescript-emit',
      cache: true,
      outputs: ['{projectRoot}/dist-wire-corpus-manifest/'],
      metadata: { artifactRoles: ['ts-types', 'codegen'] },
      options: {
        tsConfig: 'tsconfig.wire-corpus-manifest.json',
        cwd: 'packages/wire',
      },
    });
    expect(targets['tsc-wire-corpus-manifest']?.inputs).toContain('{projectRoot}/tsconfig.wire-corpus-manifest.json');
    expect(inferAuxiliaryTsconfigArtifactRoles('wire-corpus-manifest')).toEqual(['ts-types', 'codegen']);
    expect(inferAuxiliaryTsconfigArtifactRoles('tree')).toEqual(['ts-types']);
  });

  it('skips auxiliary tsc-<role> targets when outputs overlap existing or sibling targets', () => {
    const targets = inferAuxiliaryTypescriptTargets({
      projectRoot: 'packages/wire',
      configs: [
        { role: 'exact', configFile: 'tsconfig.exact.json', outDir: 'out-tsc/exact', artifactRoles: ['ts-types'] },
        { role: 'child', configFile: 'tsconfig.child.json', outDir: 'dist/sub', artifactRoles: ['ts-types'] },
        { role: 'parent', configFile: 'tsconfig.parent.json', outDir: 'generated', artifactRoles: ['ts-types'] },
        { role: 'sib-a', configFile: 'tsconfig.sib-a.json', outDir: 'shared', artifactRoles: ['ts-types'] },
        { role: 'sib-b', configFile: 'tsconfig.sib-b.json', outDir: 'shared/nested', artifactRoles: ['ts-types'] },
        { role: 'free', configFile: 'tsconfig.free.json', outDir: 'dist-free', artifactRoles: ['ts-types'] },
      ],
      toolchainInputs: [],
      compileEnvInputs: [],
      claimedOutputPaths: [
        '{projectRoot}/out-tsc/exact/',
        '{projectRoot}/dist/',
        '{projectRoot}/generated/file.js',
        '!{projectRoot}/dist-free/**',
      ],
    });
    expect(Object.keys(targets)).toEqual(['tsc-free']);
  });
});

describe('convention-based stsc leaf target inference', () => {
  it('infers obj, wasm, emit-js, and check leaves with prepareOutputDirs/cleanOutputs and skips extended repo-local kinds', () => {
    const targets = inferStscLeafTargets({
      projectRoot: 'packages/kernel',
      stscMetadata: {
        bin: '../../3-compiler/stsc/.bin/stsc',
        targets: {
          'obj-core': {
            kind: 'obj',
            entry: 'src/core.ts',
            out: 'dist/native/core.o',
            cleanOutputs: true,
            extraArgs: ['--opt=3'],
          },
          'build-wasm': {
            kind: 'wasm',
            entry: 'src/wasm.ts',
            out: 'dist/wasm/kernel.wasm',
          },
          'emit-js': {
            kind: 'emit-js',
            entry: 'src/index.ts',
            out: 'dist-js',
          },
          'check-core': {
            kind: 'check',
            entry: 'src/core.ts',
          },
          // Repo-local extended kinds must be skipped cleanly without error.
          'rustabi-core': {
            kind: 'rustabi',
            entry: 'src/core.ts',
          },
          'cross-core': {
            kind: 'cross-obj',
            entry: 'src/core.ts',
          },
          'declared-obj': {
            kind: 'obj',
            entry: 'src/declared.ts',
            out: 'dist/declared.o',
          },
        },
      },
      declaredTargetNames: new Set(['declared-obj']),
    });

    expect(Object.keys(targets).sort()).toEqual(['build-wasm', 'check-core', 'emit-js', 'obj-core']);
    expect(targets['obj-core']).toMatchObject({
      executor: '@smoothbricks/nx-plugin:bounded-exec',
      cache: true,
      outputs: ['{projectRoot}/dist/native/core.o'],
      metadata: { artifactRoles: ['native-lib'] },
      options: {
        command: '../../3-compiler/stsc/.bin/stsc build src/core.ts --emit=obj --out dist/native/core.o --opt=3',
        cwd: 'packages/kernel',
        cleanOutputs: ['dist/native/core.o'],
        prepareOutputDirs: ['dist/native'],
      },
    });
    expect(targets['build-wasm']?.metadata).toEqual({ artifactRoles: ['wasm'] });
    expect(targets['build-wasm']?.options).toMatchObject({
      prepareOutputDirs: ['dist/wasm'],
    });
    expect(targets['emit-js']).toMatchObject({
      outputs: ['{projectRoot}/dist-js/'],
      metadata: { artifactRoles: ['ts-types'] },
      options: {
        prepareOutputDirs: ['dist-js'],
      },
    });
    expect(targets['check-core']?.outputs).toEqual([]);
    expect(targets['check-core']?.metadata).toBeUndefined();
  });

  it('rejects path traversal outside projectRoot', () => {
    expect(() =>
      inferStscLeafTargets({
        projectRoot: 'packages/kernel',
        stscMetadata: {
          targets: {
            bad: { kind: 'obj', entry: '../escape.ts', out: 'dist/a.o' },
          },
        },
      }),
    ).toThrow(/must stay inside the project/);
  });
});

describe('artifact-inference for auxiliary tsc-<role> and metadata.artifactRoles', () => {
  it('honors explicit metadata.artifactRoles and classifies tsc-<role> and stsc emit', () => {
    expect(
      classifyProducerArtifactRoles({
        projectName: 'wire',
        projectRoot: 'packages/wire',
        targetName: 'tsc-wire-corpus-manifest',
        target: {
          executor: '@smoothbricks/nx-plugin:typescript-emit',
          outputs: ['{projectRoot}/dist-wire-corpus-manifest/'],
        },
      }),
    ).toEqual(['ts-types', 'codegen']);

    expect(
      classifyProducerArtifactRoles({
        projectName: 'kernel',
        projectRoot: 'packages/kernel',
        targetName: 'custom-emit',
        target: {
          executor: '@smoothbricks/nx-plugin:bounded-exec',
          metadata: { artifactRoles: ['wasm', 'codegen'] },
          options: { command: 'custom-tool' },
        },
      }),
    ).toEqual(['wasm', 'codegen']);

    expect(
      classifyProducerArtifactRoles({
        projectName: 'kernel',
        projectRoot: 'packages/kernel',
        targetName: 'js-leaf',
        target: {
          executor: '@smoothbricks/nx-plugin:bounded-exec',
          options: { command: 'stsc emit src/index.ts --out-dir dist-js' },
        },
      }),
    ).toEqual(['ts-types']);
  });
});

describe('prepareTaskOutputs and typescript-emit cleanOutputs', () => {
  it('cleans stale outputs, creates nested output dirs, and refuses escapes or cwd removal', async () => {
    const ws = makeTempDir('smoo-output-prep-');
    const pkgDir = join(ws, 'packages', 'demo');
    const distDir = join(pkgDir, 'dist');
    mkdirSync(distDir, { recursive: true });
    writeFileSync(join(distDir, 'stale.js'), 'stale');

    await prepareTaskOutputs(ws, 'packages/demo', {
      cleanOutputs: ['dist'],
      prepareOutputDirs: ['dist/nested'],
    });

    expect(existsSync(join(distDir, 'stale.js'))).toBe(false);
    expect(existsSync(join(distDir, 'nested'))).toBe(true);

    await expect(prepareTaskOutputs(ws, 'packages/demo', { cleanOutputs: ['.'] })).rejects.toThrow(/cannot remove cwd/);

    await expect(prepareTaskOutputs(ws, 'packages/demo', { cleanOutputs: ['..'] })).rejects.toThrow(
      /cannot remove cwd/,
    );

    await expect(prepareTaskOutputs(ws, 'packages/demo', { prepareOutputDirs: ['../../../outside'] })).rejects.toThrow(
      /must stay strictly inside workspace root/,
    );
  });

  it('cleans outDir before ttsc runs when typescript-emit sets cleanOutputs: true', async () => {
    const ws = makeTempDir('smoo-ts-emit-clean-');
    const pkgDir = join(ws, 'packages', 'demo');
    const distDir = join(pkgDir, 'dist-aux');
    mkdirSync(distDir, { recursive: true });
    writeFileSync(join(distDir, 'old.js'), 'old');
    writeFileSync(join(pkgDir, 'tsconfig.aux.json'), JSON.stringify({ compilerOptions: { outDir: 'dist-aux' } }));

    let sawOldFileAtCompileStart = true;
    const result = await runTypeScriptEmit(
      { cwd: 'packages/demo', tsConfig: 'tsconfig.aux.json', cleanOutputs: true },
      { root: ws },
      async () => {
        sawOldFileAtCompileStart = existsSync(join(distDir, 'old.js'));
        const emittedFile = join(distDir, 'fresh.js');
        writeFileSync(emittedFile, 'export const fresh = 1;\n');
        return { success: true, emitted: new Set([emittedFile]) };
      },
    );

    expect(result.success).toBe(true);
    expect(sawOldFileAtCompileStart).toBe(false);
    expect(existsSync(join(distDir, 'old.js'))).toBe(false);
    expect(existsSync(join(distDir, 'fresh.js'))).toBe(true);
  });
});
