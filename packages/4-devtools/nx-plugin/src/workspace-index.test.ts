import { describe, expect, it } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { mkdir, readdir, rm, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { nxFixtureRoot } from './__tests__/fixture-nx-env.js';
import { globIndexedFiles, globIndexedFilesSync, indexedFileData, loadWorkspaceNx } from './workspace-index.js';

/**
 * The job running Nx exports its checkout's data directory as an absolute NX_WORKSPACE_DATA_DIRECTORY (CI's
 * setup-devenv action, a cowshed job), and Nx resolves it for any root. A root other than this workspace, such as a
 * test fixture or a foreign checkout, globbed under it walks under that checkout's `nx_files.lock` and archive: a walk
 * that waits on the lock loads the archive another root's walk wrote. This suite's preload drops the variable; the
 * case sets it again, as a process without that preload inherits it.
 */
describe('globIndexedFiles', () => {
  it("globs a root other than this workspace under that root's own data directory", async () => {
    const root = await nxFixtureRoot('glob-foreign-');
    const shared = await nxFixtureRoot('glob-shared-data-');
    const inherited = process.env.NX_WORKSPACE_DATA_DIRECTORY;
    try {
      await writeFile(join(root, 'nx.json'), '{}\n');
      await writeFile(join(root, '.gitignore'), 'p/ignored.txt\n');
      await mkdir(join(root, 'p'));
      await writeFile(join(root, 'p', 'one.txt'), 'one\n');
      await writeFile(join(root, 'p', 'ignored.txt'), 'ignored\n');
      process.env.NX_WORKSPACE_DATA_DIRECTORY = shared;
      const files = await globIndexedFiles(root, ['**/*.txt']);
      expect([...files].sort(), "the root's own files, its ignore rules applied").toEqual(['p/one.txt']);
      expect(await readdir(shared), "the inherited data directory is not the root's").toEqual([]);
    } finally {
      if (inherited === undefined) delete process.env.NX_WORKSPACE_DATA_DIRECTORY;
      else process.env.NX_WORKSPACE_DATA_DIRECTORY = inherited;
      await rm(root, { recursive: true, force: true });
      await rm(shared, { recursive: true, force: true });
    }
  });
});

interface ConsumerNxContext {
  addFile(file: string, hash: string): void;
  updateFilesInContext(workspaceRoot: string, updatedFiles: string[], deletedFiles: string[]): void;
}

function isConsumerNxContext(value: unknown): value is ConsumerNxContext {
  return (
    typeof value === 'object' &&
    value !== null &&
    'addFile' in value &&
    typeof value.addFile === 'function' &&
    'updateFilesInContext' in value &&
    typeof value.updateFilesInContext === 'function'
  );
}

async function writeConsumerNxPackage(root: string, initialFiles: readonly string[]): Promise<void> {
  const nxRoot = join(root, 'node_modules', 'nx');
  const utilsDir = join(nxRoot, 'dist', 'src', 'utils');
  await mkdir(utilsDir, { recursive: true });
  await writeFile(
    join(nxRoot, 'package.json'),
    JSON.stringify(
      {
        name: 'nx',
        version: '0.0.0-fixture',
        type: 'commonjs',
        exports: {
          './src/*.js': './dist/src/*.js',
          './src/*': './dist/src/*.js',
        },
      },
      null,
      2,
    ),
  );
  await writeFile(
    join(utilsDir, 'workspace-root.js'),
    `'use strict';\nexports.workspaceRoot = ${JSON.stringify(root)};\n`,
  );
  await writeFile(
    join(utilsDir, 'workspace-context.js'),
    `'use strict';
const files = new Map(${JSON.stringify(initialFiles.map((file, index) => [file, `hash-${index}`]))});
exports.addFile = (file, hash) => { files.set(file, hash); };
exports.updateFilesInContext = (_root, updated, deleted) => {
  for (const file of updated) files.set(file, 'updated');
  for (const file of deleted) files.delete(file);
};
exports.getAllFileDataInContext = async () =>
  [...files.entries()].map(([file, hash]) => ({ file, hash }));
exports.globWithWorkspaceContext = async () => [...files.keys()].sort();
exports.globWithWorkspaceContextSync = () => [...files.keys()].sort();
`,
  );
}

describe('workspace-context singleton resolution', () => {
  it("loads the consumer workspace's nx/src/utils/workspace-context singleton and sees live file additions", async () => {
    const root = await nxFixtureRoot('consumer-nx-singleton-');
    const consumerRequire = createRequire(join(root, 'package.json'));
    const pluginRequire = createRequire(import.meta.url);
    const cachedPaths: string[] = [];
    try {
      await writeFile(join(root, 'package.json'), JSON.stringify({ name: 'consumer-fixture', private: true }));
      await writeFile(join(root, 'nx.json'), '{}\n');
      await writeConsumerNxPackage(root, ['packages/app/src/a.test.ts']);

      const resolvedContextPath = consumerRequire.resolve('nx/src/utils/workspace-context');
      const resolvedRootPath = consumerRequire.resolve('nx/src/utils/workspace-root');
      cachedPaths.push(resolvedContextPath, resolvedRootPath);

      const consumerContext: unknown = consumerRequire(resolvedContextPath);
      const pluginContext: unknown = pluginRequire('nx/src/utils/workspace-context');
      const loadedContext: unknown = loadWorkspaceNx(root, 'nx/src/utils/workspace-context');

      expect(loadedContext, 'must return the exact consumer workspace-context module singleton').toBe(consumerContext);
      expect(loadedContext, "must not return the plugin's own duplicate workspace-context module").not.toBe(
        pluginContext,
      );
      expect(isConsumerNxContext(consumerContext)).toBe(true);
      if (!isConsumerNxContext(consumerContext)) return;

      expect((await indexedFileData(root)).map(({ file }) => file)).toEqual(['packages/app/src/a.test.ts']);
      expect(await globIndexedFiles(root, ['**/*.test.ts'])).toEqual(['packages/app/src/a.test.ts']);
      expect(globIndexedFilesSync(root, ['**/*.test.ts'])).toEqual(['packages/app/src/a.test.ts']);

      consumerContext.addFile('packages/app/src/b.test.ts', 'hash-new');

      expect((await indexedFileData(root)).map(({ file }) => file)).toEqual([
        'packages/app/src/a.test.ts',
        'packages/app/src/b.test.ts',
      ]);
      expect(await globIndexedFiles(root, ['**/*.test.ts'])).toEqual([
        'packages/app/src/a.test.ts',
        'packages/app/src/b.test.ts',
      ]);
      expect(globIndexedFilesSync(root, ['**/*.test.ts'])).toEqual([
        'packages/app/src/a.test.ts',
        'packages/app/src/b.test.ts',
      ]);
    } finally {
      for (const path of cachedPaths) delete consumerRequire.cache[path];
      await rm(root, { recursive: true, force: true });
    }
  });

  it('lets a developer-linked test-reads plugin see newly added test files in an in-process daemon', async () => {
    const root = await nxFixtureRoot('consumer-test-reads-');
    try {
      await writeFile(join(root, 'package.json'), JSON.stringify({ name: 'consumer-daemon-fixture', private: true }));
      await writeFile(join(root, 'nx.json'), '{}\n');
      await mkdir(join(root, 'packages', 'app', 'src'), { recursive: true });
      await writeFile(
        join(root, 'packages', 'app', 'package.json'),
        JSON.stringify(
          {
            name: 'app',
            nx: {
              targets: {
                test: {
                  inputs: ['production', 'testReads-test'],
                  options: { command: 'bun runner.ts', cwd: '{projectRoot}' },
                  metadata: { testFiles: 'list-tests.cjs' },
                },
              },
            },
          },
          null,
          2,
        ),
      );
      await writeFile(join(root, 'packages', 'app', 'runner.ts'), 'export {};\n');
      await writeFile(
        join(root, 'packages', 'app', 'list-tests.cjs'),
        `'use strict';
const { readdirSync } = require('node:fs');
const { join } = require('node:path');
exports.testFiles = (projectRoot) => ({
  ok: true,
  files: readdirSync(join(projectRoot, 'src'))
    .filter((entry) => entry.endsWith('.test.ts'))
    .sort()
    .map((entry) => 'src/' + entry),
});
`,
      );
      await writeFile(join(root, 'packages', 'app', 'src', 'a.test.ts'), 'export const a = 1;\n');
      await writeConsumerNxPackage(root, [
        'packages/app/package.json',
        'packages/app/runner.ts',
        'packages/app/list-tests.cjs',
        'packages/app/src/a.test.ts',
      ]);

      const testReadsModule = join(import.meta.dir, 'test-reads.ts');
      const script = `
import { writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { createNodesV2 } from ${JSON.stringify(testReadsModule)};

globalThis.NX_DAEMON = true;
const root = process.cwd();
const consumerContext = createRequire(join(root, 'package.json'))('nx/src/utils/workspace-context');
const context = { workspaceRoot: root, nxJsonConfiguration: {} };

const first = await createNodesV2[1](['packages/app/package.json'], undefined, context);
writeFileSync(join(root, 'packages', 'app', 'src', 'b.test.ts'), 'export const b = 2;\\n');
consumerContext.updateFilesInContext(root, ['packages/app/src/b.test.ts'], []);
const second = await createNodesV2[1](['packages/app/package.json'], undefined, context);

console.log(JSON.stringify({
  first: first[0][1].projects['packages/app'].namedInputs['testReads-test'],
  second: second[0][1].projects['packages/app'].namedInputs['testReads-test'],
}));
`;
      const run = spawnSync('bun', ['-e', script], {
        cwd: root,
        env: {
          ...process.env,
          NX_WORKSPACE_ROOT_PATH: root,
          NX_DAEMON: 'true',
          NX_ISOLATE_PLUGINS: 'false',
        },
        encoding: 'utf8',
      });
      expect(run.status, `stderr:\n${run.stderr}`).toBe(0);
      const output: unknown = JSON.parse(run.stdout.trim());
      expect(output).toMatchObject({
        first: expect.arrayContaining(['{workspaceRoot}/packages/app/src/a.test.ts']),
        second: expect.arrayContaining([
          '{workspaceRoot}/packages/app/src/a.test.ts',
          '{workspaceRoot}/packages/app/src/b.test.ts',
        ]),
      });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('imports developer-linked policy and plugin subpaths without eagerly dlopening nx native bindings', () => {
    const distDir = join(import.meta.dir, '..', 'dist');
    const modules = [
      'tsconfig-inputs-policy.js',
      'tsconfig-sources.js',
      'project-graph.js',
      'bounded-test-policy.js',
      'cargo-test-generated-inputs.js',
      'go-toolchain-policy.js',
      'workspace-config-policy.js',
    ].map((file) => join(distDir, file));
    const script = `
const loaded = [];
const orig = process.dlopen.bind(process);
process.dlopen = function (mod, filename, flags) {
  if (/nx\\.[^/\\\\]*\\.node$/.test(filename)) loaded.push(filename);
  return orig(mod, filename, flags);
};
for (const mod of ${JSON.stringify(modules)}) {
  await import(mod);
}
console.log(JSON.stringify(loaded));
`;
    const run = spawnSync('bun', ['-e', script], { encoding: 'utf8' });
    expect(run.status, `stderr:\n${run.stderr}`).toBe(0);
    expect(JSON.parse(run.stdout.trim())).toEqual([]);
  });
});
