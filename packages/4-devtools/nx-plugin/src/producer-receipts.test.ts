/* eslint-disable no-template-curly-in-string -- Test fixtures assert literal shell or template expressions. */
import { describe, expect, it } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { lstatSync } from 'node:fs';
import {
  chmod,
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  realpath,
  rename,
  rm,
  symlink,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { delimiter, dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import type { NxJsonConfiguration } from 'nx/src/config/nx-json';
import type { ProjectGraph } from 'nx/src/config/project-graph';
import type { Task, TaskGraph } from 'nx/src/config/task-graph';
import { expandOutputs } from 'nx/src/native';
import type { TaskResults } from 'nx/src/tasks-runner/life-cycle';
import { readModulePackageJson } from 'nx/src/utils/package-json';
import typia from 'typia';
import { pastTick } from './__tests__/past-tick.js';
import {
  censusStart,
  type GraphInstallationCensus,
  movedNodes,
  type NodeWitness,
  readInstallationCensus,
} from './ensure-built-witness.js';
import type { EnsureBuiltProducerReceipt, EnsureBuiltReceipt } from './ensure-built.js';
import {
  completedProducerTasks,
  installedClosureTool,
  movedToolNodes,
  postTasksExecution,
  preTasksExecution,
  PRODUCER_RECORDS,
  producerEnvironmentIdentity,
  readProducerReceipt,
  resolveExecutableTool,
} from './producer-receipts.js';

const repoRoot = dirname(dirname(dirname(dirname(dirname(fileURLToPath(import.meta.url))))));

const task: Task = {
  id: 'app:build',
  target: { project: 'app', target: 'build' },
  overrides: {},
  outputs: ['dist'],
  cache: false,
  hash: 'actual-nx-hash',
  hashDetails: { command: 'actual-command', nodes: { source: 'actual-source-identity' } },
};
const graph: TaskGraph = {
  roots: [task.id],
  tasks: { [task.id]: task },
  dependencies: { [task.id]: [] },
  continuousDependencies: {},
};
const inputs: EnsureBuiltProducerReceipt['inputs'] = [
  {
    taskId: task.id,
    overrides: {},
    declared: [],
    expanded: {
      files: [],
      runtime: ['declared-version-recipe'],
      environment: ['DECLARED_ENV'],
      depOutputs: [],
      external: [],
    },
    hashDetails: { command: 'actual-command', nodes: { 'env:DECLARED_ENV': 'producer-value-hash' } },
    files: [],
  },
];

describe('actual producer completion evidence', () => {
  it('accepts successful uncacheable prerequisites without looking for cache rows', () => {
    const results: TaskResults = { [task.id]: { task, status: 'success', code: 0 } };
    expect(completedProducerTasks(graph, results)).toEqual({ ok: true, value: [task] });
  });
  it('accepts actual Nx successful cache completion statuses, not invented hit receipts', () => {
    const statuses: readonly TaskResults[string]['status'][] = [
      'local-cache',
      'local-cache-kept-existing',
      'remote-cache',
    ];
    for (const status of statuses) {
      const cached: Task = { ...task, cache: true };
      expect(
        completedProducerTasks(
          { ...graph, tasks: { [task.id]: cached } },
          { [task.id]: { task: cached, status, code: 0 } },
        ).ok,
      ).toBe(true);
    }
  });
  it('refuses missing, failed, stopped and skipped completion evidence', () => {
    expect(completedProducerTasks(graph, {}).ok).toBe(false);
    const statuses: readonly TaskResults[string]['status'][] = ['failure', 'stopped', 'skipped'];
    for (const status of statuses)
      expect(completedProducerTasks(graph, { [task.id]: { task, status, code: 0 } }).ok).toBe(false);
    expect(completedProducerTasks(graph, { [task.id]: { task, status: 'success', code: 1 } }).ok).toBe(false);
  });
  it('refuses absent actual hash details, override changes, output changes and configuration changes', () => {
    for (const changed of [
      { ...task, hash: undefined },
      { ...task, hashDetails: undefined },
      { ...task, overrides: { configuration: 'other' } },
      { ...task, outputs: ['different'] },
      { ...task, target: { ...task.target, configuration: 'other' } },
    ]) {
      expect(completedProducerTasks(graph, { [task.id]: { task: changed, status: 'success', code: 0 } }).ok).toBe(
        false,
      );
    }
  });
  it('labels producer Nx runtime/environment identity without reading a consumer environment', () => {
    const identity = producerEnvironmentIdentity(inputs);
    const saved = process.env.DECLARED_ENV;
    process.env.DECLARED_ENV = 'different-consumer-value';
    try {
      expect(producerEnvironmentIdentity(inputs)).toBe(identity);
    } finally {
      if (saved === undefined) delete process.env.DECLARED_ENV;
      else process.env.DECLARED_ENV = saved;
    }
    expect(
      producerEnvironmentIdentity(
        inputs.map((input) => ({
          ...input,
          hashDetails: { ...input.hashDetails, nodes: { 'env:DECLARED_ENV': 'different-actual-producer-hash' } },
        })),
      ),
    ).not.toBe(identity);
  });
  it('disabled producer hooks perform no source, graph or publication work', async () => {
    const context = {
      id: 'disabled-hook',
      workspaceRoot: '/not-a-workspace',
      nxJsonConfiguration: {},
      argv: [],
      projectGraph: { nodes: {}, dependencies: {} },
      taskGraph: graph,
    };
    await preTasksExecution(undefined, context);
    await postTasksExecution(undefined, { ...context, taskResults: {}, startTime: 10, endTime: 20 });
  });
  it('does no capture or publication for absent roots and other configurations', async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), 'producer-selection-')));
    try {
      await symlink(join(repoRoot, 'node_modules'), join(root, 'node_modules'), 'dir');
      const other: Task = { ...task, id: 'app:build:other', target: { ...task.target, configuration: 'other' } };
      const phases = () =>
        performance.getEntriesByType('measure').filter(({ name }) => name.startsWith('producerReceipts:'));
      const before = phases();
      for (const results of [{}, { [other.id]: { task: other, status: 'success', code: 0 } }] satisfies TaskResults[]) {
        const context = {
          id: 'unselected-hook',
          workspaceRoot: root,
          nxJsonConfiguration: {},
          argv: [],
          projectGraph: {
            nodes: {
              app: { name: 'app', type: 'lib', data: { root: '.', targets: { build: { executor: 'nx:noop' } } } },
            },
            dependencies: {},
          } satisfies import('nx/src/config/project-graph').ProjectGraph,
          taskGraph: { ...graph, tasks: Object.fromEntries(Object.values(results).map(({ task }) => [task.id, task])) },
        };
        await preTasksExecution({ producerReceipts: { targets: [task.id] } }, context);
        await postTasksExecution(
          { producerReceipts: { targets: [task.id] } },
          {
            ...context,
            taskResults: results,
            startTime: 10,
            endTime: 20,
          },
        );
      }
      expect(phases()).toEqual(before);
      expect((await readdir(root)).sort()).toEqual(['node_modules']);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
  it('publishes a refusal beside a published receipt, never over it, and names it in the miss', async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), 'producer-refusal-')));
    try {
      await writeFile(join(root, 'package.json'), JSON.stringify({ name: 'refusal-fixture' }));
      await writeFile(join(root, 'nx.json'), '{}');
      await symlink(join(repoRoot, 'node_modules'), join(root, 'node_modules'), 'dir');
      const records = join(root, PRODUCER_RECORDS);
      await mkdir(records, { recursive: true });
      const name = createHash('sha256').update(JSON.stringify(task.id)).digest('hex');
      const receiptPath = join(records, `producer-receipt-${name}.json`);
      // What an earlier run published; this run's refusal is no evidence about it.
      const published = JSON.stringify({ version: 1, disposition: 'published', receipt: 'an earlier run' });
      await writeFile(receiptPath, published);
      // A run whose pre-execution frame never bound (the sandboxed git failure's shape) refuses its target.
      await postTasksExecution(
        { producerReceipts: { targets: [task.id] } },
        {
          id: 'unbound-frame',
          workspaceRoot: root,
          nxJsonConfiguration: {},
          argv: [],
          taskResults: { [task.id]: { task, status: 'success', code: 0 } },
          startTime: 10,
          endTime: 20,
        },
      );
      expect(await readFile(receiptPath, 'utf8')).toBe(published);
      expect((await readdir(records)).sort()).toEqual([
        '.gitignore',
        `producer-receipt-${name}.json`,
        `producer-refusal-${name}.json`,
      ]);
      // The records directory ignores itself, so no checkout tracks or hashes a record.
      expect(await readFile(join(records, '.gitignore'), 'utf8')).toBe('*\n');
      expect(readProducerReceipt(root, task.id)).toEqual({
        ok: false,
        detail: `Corrupt producer completion contract at ${receiptPath}; the producer's latest run refused: No bound producer pre-execution frame`,
      });
      // With no receipt at all, the miss names where the receipt would be and why the latest run published none.
      await rm(receiptPath);
      expect(readProducerReceipt(root, task.id)).toEqual({
        ok: false,
        detail: `No producer completion receipt at ${receiptPath}; the producer's latest run refused: No bound producer pre-execution frame`,
      });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
  it('tells a receipt it cannot read from a missing one, naming the path either way', async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), 'producer-unreadable-')));
    try {
      const records = join(root, PRODUCER_RECORDS);
      await mkdir(records, { recursive: true });
      const name = createHash('sha256').update(JSON.stringify(task.id)).digest('hex');
      const receiptPath = join(records, `producer-receipt-${name}.json`);
      expect(readProducerReceipt(root, task.id)).toEqual({
        ok: false,
        detail: `No producer completion receipt at ${receiptPath}`,
      });
      // A sandbox that may not read the receipt answers EPERM; an unreadable file answers EACCES the same way.
      await writeFile(receiptPath, '{}', { mode: 0 });
      const denied = readProducerReceipt(root, task.id);
      expect(denied.ok ? 'hit' : denied.detail).toStartWith('Cannot read producer completion receipt: EACCES');
      expect(denied.ok ? 'hit' : denied.detail).toContain(receiptPath);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
  it('refuses version 1 receipts as proof, enforces workspace/producer ownership, scheduled overrides, leaf identity, failing owner resolution, and tracked-source evidence during upgrade orphan cleanup', async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), 'producer-v1-refusal-')));
    const nonGitRoot = await realpath(await mkdtemp(join(tmpdir(), 'producer-v1-nongit-')));
    try {
      await symlink(join(repoRoot, 'node_modules'), join(root, 'node_modules'), 'dir');
      expect(spawnSync('git', ['-C', root, 'init', '-q'], { encoding: 'utf8' }).status).toBe(0);
      const records = join(root, PRODUCER_RECORDS);
      await mkdir(records, { recursive: true });
      const name = createHash('sha256').update(JSON.stringify(task.id)).digest('hex');
      const receiptPath = join(records, `producer-receipt-${name}.json`);
      const stale = join(root, 'app', 'dist', 'stale.txt');
      const nowTracked = join(root, 'app', 'dist', 'now-tracked.txt');
      const transferred = join(root, 'app', 'dist', 'transferred.txt');
      const scheduledOverride = join(root, 'app', 'dist', 'scheduled-override.txt');
      const modifiedSameName = join(root, 'app', 'dist', 'modified-same-name.txt');
      const symlinkSameName = join(root, 'app', 'dist', 'symlink-same-name.txt');
      const untrackedLocal = join(root, 'app', 'dist', 'untracked-local.txt');
      const current = join(root, 'app', 'dist', 'current.txt');
      const externalDir = join(root, 'external');
      const externalFile = join(externalDir, 'keep.txt');
      await mkdir(join(root, 'app', 'dist'), { recursive: true });
      await mkdir(externalDir, { recursive: true });
      await writeFile(stale, 'old layout\n');
      await writeFile(nowTracked, 'former output now tracked source\n');
      await writeFile(transferred, 'adopted by another workspace target\n');
      await writeFile(scheduledOverride, 'adopted by an outside scheduled task override\n');
      await writeFile(modifiedSameName, 'user replaced former output at exact same path\n');
      await symlink(current, symlinkSameName);
      await writeFile(untrackedLocal, 'local developer file not recorded by previous receipt\n');
      await writeFile(current, 'new layout\n');
      await writeFile(externalFile, 'outside project\n');
      await symlink(externalDir, join(root, 'app', 'linked-out'), 'dir');
      await writeFile(join(root, '.gitignore'), 'node_modules/\n.cache/\n');
      expect(
        spawnSync('git', ['-C', root, 'add', '.gitignore', 'app/dist/now-tracked.txt'], { encoding: 'utf8' }).status,
      ).toBe(0);
      expect(
        spawnSync('git', ['-C', root, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-qm', 'init'], {
          encoding: 'utf8',
        }).status,
      ).toBe(0);

      const baseProjectGraph: import('nx/src/config/project-graph').ProjectGraph = {
        nodes: {
          app: {
            name: 'app',
            type: 'lib',
            data: {
              root: 'app',
              targets: {
                build: { executor: 'nx:noop', outputs: ['{projectRoot}/dist/current.txt'] },
              },
            },
          },
          // Outside `app:build`'s planned closure, adopts `app/dist/transferred.txt`.
          other: {
            name: 'other',
            type: 'lib',
            data: {
              root: 'other',
              targets: {
                adopt: { executor: 'nx:noop', outputs: ['{workspaceRoot}/app/dist/transferred.txt'] },
                overrideAdopt: { executor: 'nx:noop', outputs: [] },
              },
            },
          },
        },
        dependencies: { app: [], other: [] },
      };
      const currentTask: Task = {
        id: 'app:build',
        target: { project: 'app', target: 'build' },
        projectRoot: 'app',
        overrides: {},
        outputs: ['app/dist/current.txt'],
        cache: true,
        hash: 'new-hash',
        hashDetails: { command: 'noop', nodes: {} },
      };
      const scheduledOutsideTask: Task = {
        id: 'other:overrideAdopt',
        target: { project: 'other', target: 'overrideAdopt' },
        projectRoot: 'other',
        overrides: { output: 'app/dist/scheduled-override.txt' },
        outputs: ['app/dist/scheduled-override.txt'],
        cache: true,
        hash: 'override-hash',
        hashDetails: { command: 'noop', nodes: {} },
      };
      const runPre = (
        workspaceRoot: string,
        runId: string,
        graphOverride: import('nx/src/config/project-graph').ProjectGraph = baseProjectGraph,
      ) =>
        preTasksExecution(
          { producerReceipts: { targets: ['app:build'] } },
          {
            id: runId,
            workspaceRoot,
            nxJsonConfiguration: {},
            argv: ['nx', 'run', 'app:build'],
            projectGraph: graphOverride,
            taskGraph: {
              roots: ['app:build', 'other:overrideAdopt'],
              tasks: { 'app:build': currentTask, 'other:overrideAdopt': scheduledOutsideTask },
              dependencies: { 'app:build': [], 'other:overrideAdopt': [] },
              continuousDependencies: {},
            },
          },
        );
      const legacyTaskGraph = {
        roots: ['app:build'],
        tasks: {
          'app:build': {
            id: 'app:build',
            target: { project: 'app', target: 'build' },
            projectRoot: 'app',
            outputs: ['app/dist', 'app/linked-out/keep.txt'],
          },
        },
        dependencies: { 'app:build': [] },
        continuousDependencies: {},
      };
      const fileMode = Number(lstatSync(stale).mode & 0o7777);
      const recordedTasks = [
        {
          id: 'app:build',
          outputs: [
            { path: 'app/dist', type: 'directory' },
            {
              path: 'app/dist/stale.txt',
              type: 'file',
              mode: fileMode,
              sha256: createHash('sha256').update('old layout\n').digest('hex'),
            },
            {
              path: 'app/dist/now-tracked.txt',
              type: 'file',
              mode: fileMode,
              sha256: createHash('sha256').update('former output now tracked source\n').digest('hex'),
            },
            {
              path: 'app/dist/transferred.txt',
              type: 'file',
              mode: fileMode,
              sha256: createHash('sha256').update('adopted by another workspace target\n').digest('hex'),
            },
            {
              path: 'app/dist/scheduled-override.txt',
              type: 'file',
              mode: fileMode,
              sha256: createHash('sha256').update('adopted by an outside scheduled task override\n').digest('hex'),
            },
            // Recorded with OLD product bytes, now replaced at exact same path by local file / symlink -> MUST preserve!
            {
              path: 'app/dist/modified-same-name.txt',
              type: 'file',
              mode: fileMode,
              sha256: createHash('sha256').update('original old product bytes\n').digest('hex'),
            },
            {
              path: 'app/dist/symlink-same-name.txt',
              type: 'file',
              mode: fileMode,
              sha256: createHash('sha256').update('original old product bytes\n').digest('hex'),
            },
            {
              path: 'app/linked-out/keep.txt',
              type: 'file',
              mode: fileMode,
              sha256: createHash('sha256').update('outside project\n').digest('hex'),
            },
          ],
        },
      ];
      const allInitialDistEntries = [
        'current.txt',
        'modified-same-name.txt',
        'now-tracked.txt',
        'scheduled-override.txt',
        'stale.txt',
        'symlink-same-name.txt',
        'transferred.txt',
        'untracked-local.txt',
      ];

      // (a) A stale receipt belonging to a different workspace OR a different producer target MUST NOT delete outputs.
      for (const foreign of [
        { workspaceRoot: '/some/other/workspace', producer: { version: 1, target: task.id }, tasks: recordedTasks },
        { workspaceRoot: root, producer: { version: 1, target: 'other:build' }, tasks: recordedTasks },
      ]) {
        await writeFile(
          receiptPath,
          JSON.stringify({ version: 1, disposition: 'published', receipt: foreign, taskGraph: legacyTaskGraph }),
        );
        await runPre(root, `foreign-orphan-${foreign.producer.target}`);
        expect((await readdir(join(root, 'app', 'dist'))).sort()).toEqual(allInitialDistEntries);
      }

      // (b) Missing tracked-source evidence (non-git workspace) MUST fail closed and delete nothing.
      await symlink(join(repoRoot, 'node_modules'), join(nonGitRoot, 'node_modules'), 'dir');
      await mkdir(join(nonGitRoot, PRODUCER_RECORDS), { recursive: true });
      await mkdir(join(nonGitRoot, 'app', 'dist'), { recursive: true });
      await writeFile(join(nonGitRoot, 'app', 'dist', 'stale.txt'), 'old layout\n');
      await writeFile(join(nonGitRoot, 'app', 'dist', 'current.txt'), 'new layout\n');
      await writeFile(
        join(nonGitRoot, PRODUCER_RECORDS, `producer-receipt-${name}.json`),
        JSON.stringify({
          version: 1,
          disposition: 'published',
          receipt: { workspaceRoot: nonGitRoot, producer: { version: 1, target: task.id }, tasks: recordedTasks },
          taskGraph: legacyTaskGraph,
        }),
      );
      await runPre(nonGitRoot, 'missing-tracked-evidence-run');
      expect((await readdir(join(nonGitRoot, 'app', 'dist'))).sort()).toEqual(['current.txt', 'stale.txt']);

      // (c) If resolving declared outputs throws for ANY target in projectGraph (invalid output declaration),
      // destructive cleanup MUST be skipped completely (preserving even matching `stale.txt`).
      await writeFile(
        receiptPath,
        JSON.stringify({
          version: 1,
          disposition: 'published',
          receipt: { workspaceRoot: root, producer: { version: 1, target: task.id }, tasks: recordedTasks },
          taskGraph: legacyTaskGraph,
        }),
      );
      const throwingProjectGraph: import('nx/src/config/project-graph').ProjectGraph = {
        ...baseProjectGraph,
        nodes: {
          ...baseProjectGraph.nodes,
          broken: {
            name: 'broken',
            type: 'lib',
            data: {
              root: 'broken',
              targets: {
                // Invalid relative output without {projectRoot}/{workspaceRoot} causes Nx validateOutputs to throw.
                bad: { executor: 'nx:noop', outputs: ['invalid-unanchored-output'] },
              },
            },
          },
        },
        dependencies: { ...baseProjectGraph.dependencies, broken: [] },
      };
      await runPre(root, 'throwing-owner-resolution-run', throwingProjectGraph);
      expect((await readdir(join(root, 'app', 'dist'))).sort()).toEqual(allInitialDistEntries);

      // (d) Legacy v1/producer-v1 receipt bound to THIS git workspace & target is still refused as proof, yet prunes
      // ONLY recorded orphan `stale.txt` whose leaf matches prior (mode, sha256) — preserving tracked `now-tracked.txt`,
      // cross-target `transferred.txt`, outside-scheduled `scheduled-override.txt`, locally modified/symlink-replaced
      // `modified-same-name.txt` & `symlink-same-name.txt`, untracked `untracked-local.txt`, and `external/keep.txt`.
      expect(readProducerReceipt(root, task.id)).toEqual({
        ok: false,
        detail: `Producer completion receipt at ${receiptPath} is legacy format version 1 (producer version 1), which predates tool stamps; rebuild the producer to publish a current receipt`,
      });
      await runPre(root, 'upgrade-orphan-run');
      expect((await readdir(join(root, 'app', 'dist'))).sort()).toEqual([
        'current.txt',
        'modified-same-name.txt',
        'now-tracked.txt',
        'scheduled-override.txt',
        'symlink-same-name.txt',
        'transferred.txt',
        'untracked-local.txt',
      ]);
      expect(await readFile(externalFile, 'utf8')).toBe('outside project\n');

      // Legacy v1/producer-v2 receipt (predating witness roles) is also refused cleanly.
      await writeFile(
        receiptPath,
        JSON.stringify({
          version: 1,
          disposition: 'published',
          receipt: { workspaceRoot: root, producer: { version: 2, target: task.id } },
        }),
      );
      expect(readProducerReceipt(root, task.id)).toEqual({
        ok: false,
        detail: `Producer completion receipt at ${receiptPath} is legacy format version 1 (producer version 2), which predates witness roles; rebuild the producer to publish a current receipt`,
      });
    } finally {
      await rm(root, { recursive: true, force: true });
      await rm(nonGitRoot, { recursive: true, force: true });
    }
  });
  it('enforces canonical closure equality (defaultConfiguration, dependencies, continuousDependencies) and refuses missing prerequisites across preTasksExecution and postTasksExecution', async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), 'producer-closure-selection-')));
    try {
      await symlink(join(repoRoot, 'node_modules'), join(root, 'node_modules'), 'dir');
      await mkdir(join(root, 'app'), { recursive: true });
      await mkdir(join(root, 'dep'), { recursive: true });
      await writeFile(join(root, 'nx.json'), JSON.stringify({}));
      const projectGraph: import('nx/src/config/project-graph').ProjectGraph = {
        nodes: {
          dep: {
            name: 'dep',
            type: 'lib',
            data: {
              root: 'dep',
              targets: {
                wasm: {
                  executor: 'nx:noop',
                  configurations: { production: {} },
                },
                serve: {
                  executor: 'nx:noop',
                  continuous: true,
                },
              },
            },
          },
          app: {
            name: 'app',
            type: 'lib',
            data: {
              root: 'app',
              targets: {
                build: {
                  executor: 'nx:noop',
                  outputs: [],
                  defaultConfiguration: 'development',
                  configurations: { development: {} },
                  dependsOn: [{ projects: ['dep'], target: 'wasm' }],
                },
              },
            },
          },
        },
        dependencies: { app: [{ source: 'app', target: 'dep', type: 'static' }], dep: [] },
      };
      const depProd: Task = {
        id: 'dep:wasm:production',
        target: { project: 'dep', target: 'wasm', configuration: 'production' },
        overrides: {},
        outputs: [],
        cache: true,
        hash: 'dep-prod-hash',
        hashDetails: { command: 'noop', nodes: {} },
      };
      const depDefault: Task = {
        id: 'dep:wasm',
        target: { project: 'dep', target: 'wasm' },
        overrides: {},
        outputs: [],
        cache: true,
        hash: 'dep-default-hash',
        hashDetails: { command: 'noop', nodes: {} },
      };
      const depServe: Task = {
        id: 'dep:serve',
        target: { project: 'dep', target: 'serve' },
        overrides: {},
        outputs: [],
        cache: false,
        continuous: true,
        hash: 'dep-serve-hash',
        hashDetails: { command: 'noop', nodes: {} },
      };
      const appBuildDev: Task = {
        id: 'app:build:development',
        target: { project: 'app', target: 'build', configuration: 'development' },
        overrides: {},
        outputs: [],
        cache: true,
        hash: 'app-hash',
        hashDetails: { command: 'noop', nodes: {} },
      };

      // 1. Production run: dependency is `dep:wasm:production` instead of `dep:wasm` -> skipped (neither receipt nor refusal).
      const prodContext = {
        id: 'prod-closure-run',
        workspaceRoot: root,
        nxJsonConfiguration: {},
        argv: ['nx', 'run', 'app:build', '--configuration=production'],
        projectGraph,
        taskGraph: {
          roots: [depProd.id],
          tasks: { [appBuildDev.id]: appBuildDev, [depProd.id]: depProd },
          dependencies: { [appBuildDev.id]: [{ id: depProd.id }], [depProd.id]: [] },
          continuousDependencies: {},
        } satisfies TaskGraph,
      };
      await preTasksExecution({ producerReceipts: { targets: ['app:build'] } }, prodContext);
      await postTasksExecution(
        { producerReceipts: { targets: ['app:build'] } },
        {
          ...prodContext,
          taskResults: {
            [depProd.id]: { task: depProd, status: 'success', code: 0 },
            [appBuildDev.id]: { task: appBuildDev, status: 'success', code: 0 },
          },
          startTime: 10,
          endTime: 20,
        },
      );
      expect((await readdir(root)).sort()).toEqual(['app', 'dep', 'node_modules', 'nx.json']);

      // 2. Changed continuousDependencies edge -> skipped (not equal to canonical closure).
      const contContext = {
        id: 'continuous-edge-run',
        workspaceRoot: root,
        nxJsonConfiguration: {},
        argv: ['nx', 'run', 'app:build'],
        projectGraph,
        taskGraph: {
          roots: [depDefault.id, depServe.id],
          tasks: { [appBuildDev.id]: appBuildDev, [depDefault.id]: depDefault, [depServe.id]: depServe },
          dependencies: { [appBuildDev.id]: [{ id: depDefault.id }], [depDefault.id]: [], [depServe.id]: [] },
          continuousDependencies: { [appBuildDev.id]: [{ id: depServe.id }], [depDefault.id]: [], [depServe.id]: [] },
        } satisfies TaskGraph,
      };
      await preTasksExecution({ producerReceipts: { targets: ['app:build'] } }, contContext);
      await postTasksExecution(
        { producerReceipts: { targets: ['app:build'] } },
        {
          ...contContext,
          taskResults: {
            [depDefault.id]: { task: depDefault, status: 'success', code: 0 },
            [depServe.id]: { task: depServe, status: 'success', code: 0 },
            [appBuildDev.id]: { task: appBuildDev, status: 'success', code: 0 },
          },
          startTime: 10,
          endTime: 20,
        },
      );
      expect((await readdir(root)).sort()).toEqual(['app', 'dep', 'node_modules', 'nx.json']);

      // 3. Default-configured target (`app:build` resolving `defaultConfiguration: 'development'`) IS selected by
      // preTasksExecution, and when prerequisite `dep:wasm` is missing at postTasksExecution, writes a refusal record!
      const gitInit = spawnSync('git', ['-C', root, 'init', '-q'], { encoding: 'utf8' });
      expect(gitInit.status).toBe(0);
      await writeFile(join(root, '.gitignore'), 'node_modules/\n.cache/\n');
      await writeFile(
        join(root, 'dep', 'project.json'),
        JSON.stringify({ name: 'dep', targets: { wasm: { executor: 'nx:noop', outputs: [] } } }),
      );
      await writeFile(
        join(root, 'app', 'project.json'),
        JSON.stringify({
          name: 'app',
          targets: {
            build: {
              executor: 'nx:noop',
              outputs: [],
              defaultConfiguration: 'development',
              configurations: { development: {} },
              dependsOn: [{ projects: ['dep'], target: 'wasm' }],
            },
          },
        }),
      );
      expect(
        spawnSync('git', ['-C', root, 'add', '.gitignore', 'nx.json', 'dep/project.json', 'app/project.json'], {
          encoding: 'utf8',
        }).status,
      ).toBe(0);
      expect(
        spawnSync('git', ['-C', root, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-qm', 'init'], {
          encoding: 'utf8',
        }).status,
      ).toBe(0);
      const defaultContext = {
        id: 'default-config-missing-prereq-run',
        workspaceRoot: root,
        nxJsonConfiguration: {},
        argv: ['nx', 'run', 'app:build'],
        projectGraph,
        taskGraph: {
          roots: [depDefault.id],
          tasks: { [appBuildDev.id]: appBuildDev, [depDefault.id]: depDefault },
          dependencies: { [appBuildDev.id]: [{ id: depDefault.id }], [depDefault.id]: [] },
          continuousDependencies: {},
        } satisfies TaskGraph,
      };
      await preTasksExecution({ producerReceipts: { targets: ['app:build'] } }, defaultContext);
      await postTasksExecution(
        { producerReceipts: { targets: ['app:build'] } },
        {
          ...defaultContext,
          taskResults: {
            // dep:wasm intentionally omitted from taskResults!
            [appBuildDev.id]: { task: appBuildDev, status: 'success', code: 0 },
          },
          startTime: 10,
          endTime: 20,
        },
      );
      const refusal = readProducerReceipt(root, 'app:build');
      expect(refusal.ok).toBe(false);
      if (!refusal.ok) {
        expect(refusal.detail).toContain('No actual successful completion for dep:wasm');
      }

      // 4. Default-configured target (`app:build` with `defaultConfiguration: 'development'`) succeeds end-to-end
      // through preTasksExecution -> postTasksExecution -> readProducerReceipt, and tampering continuousDependencies
      // in the published receipt is refused by shared canonical closure validation.
      const successContext = {
        ...defaultContext,
        id: 'default-config-success-run',
      };
      await preTasksExecution({ producerReceipts: { targets: ['app:build'] } }, successContext);
      await postTasksExecution(
        { producerReceipts: { targets: ['app:build'] } },
        {
          ...successContext,
          taskResults: {
            [depDefault.id]: { task: depDefault, status: 'success', code: 0 },
            [appBuildDev.id]: { task: appBuildDev, status: 'success', code: 0 },
          },
          startTime: 10,
          endTime: 20,
        },
      );
      const published = readProducerReceipt(root, 'app:build');
      expect(published.ok, published.ok ? '' : published.detail).toBe(true);
      const receiptFile = join(
        root,
        PRODUCER_RECORDS,
        `producer-receipt-${createHash('sha256').update(JSON.stringify('app:build')).digest('hex')}.json`,
      );
      // smoo-lint-ignore NO-TYPIA-ON-OPEN-BAG -- Published receipt embeds Nx TaskOverrides
      const saved = typia.json.assertParse<{
        readonly version: 2;
        readonly disposition: 'published';
        readonly receipt: EnsureBuiltReceipt;
        readonly projectGraph: ProjectGraph;
        readonly taskGraph: TaskGraph;
        readonly nxJson: NxJsonConfiguration;
      }>(await readFile(receiptFile, 'utf8'));
      const tamperedGraph: TaskGraph = {
        ...saved.taskGraph,
        tasks: { ...saved.taskGraph.tasks, [depServe.id]: depServe },
        dependencies: { ...saved.taskGraph.dependencies, [depServe.id]: [] },
        continuousDependencies: {
          ...saved.taskGraph.continuousDependencies,
          [appBuildDev.id]: [{ id: depServe.id }],
          [depServe.id]: [],
        },
      };
      await writeFile(receiptFile, JSON.stringify({ ...saved, taskGraph: tamperedGraph }));
      const tampered = readProducerReceipt(root, 'app:build');
      expect(tampered.ok).toBe(false);
      if (!tampered.ok) {
        expect(tampered.detail).toContain('closure edges differ');
      }

      // 5. Same-ID edge metadata changes (`waitFor: 'ready'` vs default `'started'`, and `inputs: false` vs default `true`)
      // MUST be detected as unequal closures both in pre/post selection and in readonly receipt validation.
      const waitForGraph: TaskGraph = {
        ...saved.taskGraph,
        dependencies: {
          ...saved.taskGraph.dependencies,
          [appBuildDev.id]: [{ id: depDefault.id, waitFor: 'ready' }],
        },
      };
      await writeFile(receiptFile, JSON.stringify({ ...saved, taskGraph: waitForGraph }));
      const tamperedWaitFor = readProducerReceipt(root, 'app:build');
      expect(tamperedWaitFor.ok).toBe(false);
      if (!tamperedWaitFor.ok) {
        expect(tamperedWaitFor.detail).toContain('closure edges differ');
      }

      const inputsFalseGraph: TaskGraph = {
        ...saved.taskGraph,
        dependencies: {
          ...saved.taskGraph.dependencies,
          [appBuildDev.id]: [{ id: depDefault.id, inputs: false }],
        },
      };
      await writeFile(receiptFile, JSON.stringify({ ...saved, taskGraph: inputsFalseGraph }));
      const tamperedInputs = readProducerReceipt(root, 'app:build');
      expect(tamperedInputs.ok).toBe(false);
      if (!tamperedInputs.ok) {
        expect(tamperedInputs.detail).toContain('closure edges differ');
      }

      // And preTasksExecution does not select an actual task graph whose same-ID edge has altered `inputs` or `waitFor`.
      await rm(receiptFile);
      for (const [label, alteredEdge] of [
        ['waitFor', { id: depDefault.id, waitFor: 'ready' as const }],
        ['inputs', { id: depDefault.id, inputs: false as const }],
      ] as const) {
        const alteredContext = {
          ...defaultContext,
          id: `altered-edge-${label}`,
          taskGraph: {
            ...defaultContext.taskGraph,
            dependencies: { [appBuildDev.id]: [alteredEdge], [depDefault.id]: [] },
          },
        };
        await preTasksExecution({ producerReceipts: { targets: ['app:build'] } }, alteredContext);
        await postTasksExecution(
          { producerReceipts: { targets: ['app:build'] } },
          {
            ...alteredContext,
            taskResults: {
              [depDefault.id]: { task: depDefault, status: 'success', code: 0 },
              [appBuildDev.id]: { task: appBuildDev, status: 'success', code: 0 },
            },
            startTime: 10,
            endTime: 20,
          },
        );
        expect(readProducerReceipt(root, 'app:build').ok, `altered ${label} edge must not publish`).toBe(false);
      }
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

/**
 * A workspace whose Nx is installed and whose plugin is a developer link: its package is a checkout outside
 * `node_modules`, whose `dist` a rebuild rewrites in place without touching any lockfile or `node_modules` entry.
 */
async function developerLinkedWorkspace(): Promise<{ readonly root: string; readonly dist: string }> {
  const root = await realpath(await mkdtemp(join(tmpdir(), 'producer-census-')));
  const checkout = join(root, 'checkout');
  await mkdir(join(checkout, 'dist'), { recursive: true });
  await writeFile(
    join(checkout, 'package.json'),
    JSON.stringify({ name: '@smoothbricks/nx-plugin', version: '0.0.0', files: ['dist'] }),
  );
  const dist = join(checkout, 'dist/index.js');
  await writeFile(dist, 'export const value = 1;\n');
  await mkdir(join(root, 'node_modules/nx'), { recursive: true });
  await writeFile(join(root, 'node_modules/nx/package.json'), JSON.stringify({ name: 'nx', version: '0.0.0' }));
  await writeFile(join(root, 'node_modules/nx/index.js'), 'module.exports = {};\n');
  await mkdir(join(root, 'node_modules/@smoothbricks'));
  await symlink(checkout, join(root, 'node_modules/@smoothbricks/nx-plugin'), 'dir');
  return { root, dist };
}

describe("the producer hook's installed-closure census", () => {
  const sentinel = '0'.repeat(64);
  /** One census of `root`'s closure, taking hashes from the census recorded at `record`. */
  function closure(root: string, record: string, observed: NodeWitness[] = []) {
    const tool = installedClosureTool(
      root,
      { plugins: ['@smoothbricks/nx-plugin'] },
      null,
      record,
      readModulePackageJson,
      expandOutputs,
      { start: censusStart(), observed },
    );
    if (!tool.ok) throw new Error(tool.detail);
    return tool.value;
  }
  /** Records a census whose every file hash is `sentinel`: a census that reads a file reports its real hash instead. */
  async function recordSentinels(record: string): Promise<GraphInstallationCensus> {
    const recorded = readInstallationCensus(record);
    if (recorded === undefined) throw new Error(`no census recorded at ${record}`);
    await writeFile(
      record,
      JSON.stringify({ ...recorded, files: recorded.files.map(({ path }) => ({ path, sha256: sentinel })) }),
    );
    return recorded;
  }

  it('reads no file bytes of a closure whose node stamps have not moved, and names the phase it spent', async () => {
    const { root } = await developerLinkedWorkspace();
    try {
      const record = join(root, 'census.json');
      await pastTick();
      closure(root, record);
      const recorded = await recordSentinels(record);
      const census = performance.getEntriesByName('producerReceipts:census', 'measure').length;
      const files = new Set(recorded.files.map(({ path }) => path));
      const hashed = closure(root, record).nodes.filter(({ path }) => files.has(path));
      expect(hashed).toHaveLength(files.size);
      expect(files.size).toBeGreaterThan(2);
      expect(hashed.map((node) => (node.type === 'file' ? node.sha256 : node.type))).toEqual(
        hashed.map(() => sentinel),
      );
      expect(performance.getEntriesByName('producerReceipts:census', 'measure').length).toBe(census + 1);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('reads again a developer-linked dist rewritten in place, with no lockfile or node_modules change', async () => {
    const { root, dist } = await developerLinkedWorkspace();
    try {
      const record = join(root, 'census.json');
      await pastTick();
      // What the capture recorded is what the stability check after execution re-reads.
      const captured: NodeWitness[] = [];
      closure(root, record, captured);
      await recordSentinels(record);
      const rebuilt = 'export const value = 2;\n';
      await writeFile(dist, rebuilt);
      expect(movedNodes(captured)).toContain(dist);
      const nodes = closure(root, record).nodes;
      expect(nodes.find(({ path }) => path === dist)).toMatchObject({
        type: 'file',
        sha256: createHash('sha256').update(rebuilt).digest('hex'),
      });
      expect(nodes.find(({ path }) => path === join(root, 'node_modules/nx/index.js'))).toMatchObject({
        type: 'file',
        sha256: sentinel,
      });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  // The patched Nx daemon's macOS watcher probe (patches/README.md, "A stopped watcher stream is never served from"):
  // where .nxignore hides .nx and .git, any nx command's first daemon request creates one in node_modules and removes
  // it once the stream reports it, at any moment of a producer run, from its capture to its post-execution census.
  it("takes the Nx daemon's watcher probes in node_modules for no tool change, and a new module for one", async () => {
    const { root } = await developerLinkedWorkspace();
    try {
      const record = join(root, 'census.json');
      const modules = join(root, 'node_modules');
      const probe = (n: number) => join(modules, `nx-watch-probe-${process.pid}-${n}`);
      await pastTick();
      // One is out while the capture lists node_modules, one comes and goes during the run, one is out at the census.
      await writeFile(probe(1), '');
      const captured: NodeWitness[] = [];
      const tools = [closure(root, record, captured)];
      expect(captured.map(({ path }) => path)).toContain(modules);
      await rm(probe(1));
      await writeFile(probe(2), '');
      await rm(probe(2));
      await writeFile(probe(3), '');
      expect(movedToolNodes(captured, tools)).toBeNull();
      await rm(probe(3));
      await mkdir(join(modules, 'left-pad'));
      expect(movedToolNodes(captured, tools)).toBe(modules);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('ignores demonstrated scratch outside resolution/publication globs while refusing middle-generation swaps, nested publication matches, .bin relinks, alternate package entrypoint edits, optional shadowing, symlink retargets, mode changes, and same-tick rewrites', async () => {
    const { root, dist } = await developerLinkedWorkspace();
    try {
      const checkout = join(root, 'checkout');
      const modules = join(root, 'node_modules');
      const record = join(root, 'census.json');
      // Pre-create an empty nested directory under `plugins/sub` to test unconditional publication re-expansion,
      // a `.bin` executable symlink, and an alternate package in `node_modules` with a manifest.
      await mkdir(join(checkout, 'plugins', 'sub'), { recursive: true });
      await mkdir(join(modules, '.bin'), { recursive: true });
      const binTargetA = join(root, 'bin-a.sh');
      const binTargetB = join(root, 'bin-b.sh');
      await writeFile(binTargetA, '#!/bin/sh\necho A\n');
      await writeFile(binTargetB, '#!/bin/sh\necho B\n');
      await chmod(binTargetA, 0o755);
      await chmod(binTargetB, 0o755);
      const binLink = join(modules, '.bin', 'smoo-tool');
      await symlink(binTargetA, binLink);
      // Alternate unchosen package inside `node_modules/alt-pkg` referenced as an optional dep or peer candidate.
      const altPkg = join(modules, 'alt-pkg');
      await mkdir(altPkg, { recursive: true });
      await writeFile(
        join(altPkg, 'package.json'),
        JSON.stringify({ name: 'alt-pkg', version: '1.0.0', main: './a.js' }),
      );
      await writeFile(join(altPkg, 'a.js'), 'module.exports = "a";\n');
      await writeFile(
        join(checkout, 'package.json'),
        JSON.stringify({
          name: '@smoothbricks/nx-plugin',
          version: '0.0.0',
          files: ['dist', '*.cjs', 'plugins/**/*.js'],
          exports: { '.': './dist/index.js', './extra': './extra.cjs' },
          optionalDependencies: { 'alt-pkg': '1.0.0' },
        }),
      );
      await chmod(dist, 0o755);
      await pastTick();
      const captured: NodeWitness[] = [];
      const tools = [closure(root, record, captured)];

      // 1. Scratch-only churn: node_modules/.cache and <pkg>/.cache do not invalidate resolution or publication roles.
      expect(captured.map(({ path }) => path)).not.toContain(join(modules, '.cache'));
      await mkdir(join(modules, '.cache', 'smoothbricks-nx-plugin'), { recursive: true });
      await writeFile(join(modules, '.cache', 'smoothbricks-nx-plugin', 'scratch.tmp'), 'churn');
      await mkdir(join(checkout, '.cache', 'ttsc-plugin-hosts'), { recursive: true });
      await writeFile(join(checkout, '.cache', 'ttsc-plugin-hosts', 'host.bin'), 'scratch');
      expect(movedToolNodes(captured, tools)).toBeNull();
      await rm(join(modules, '.cache'), { recursive: true, force: true });
      await rm(join(checkout, '.cache'), { recursive: true, force: true });
      expect(movedToolNodes(captured, tools)).toBeNull();

      // 2. First matched file added inside an existing previously-empty nested directory (`plugins/sub/new.js`)
      // MUST refuse even though `checkout`'s own stat stamp did not move!
      await writeFile(join(checkout, 'plugins', 'sub', 'new.js'), 'module.exports = 1;\n');
      expect(movedToolNodes(captured, tools)).toBe(checkout);
      await rm(join(checkout, 'plugins', 'sub', 'new.js'));
      expect(movedToolNodes(captured, tools)).toBeNull();

      // 3. Relinking a `.bin` executable inside `node_modules/.bin` MUST refuse.
      await rm(binLink);
      await symlink(binTargetB, binLink);
      expect(movedToolNodes(captured, tools)).toContain(binLink);
      await rm(binLink);
      await symlink(binTargetA, binLink);
      // Capture fresh baseline after restoring binLink (since symlink inode changed).
      await pastTick();
      const captured2: NodeWitness[] = [];
      const tools2 = [closure(root, record, captured2)];
      expect(movedToolNodes(captured2, tools2)).toBeNull();

      // 3b. Mutating the physical target `bin-a.sh` (bytes OR mode) behind the untouched `.bin` symlink MUST refuse.
      await writeFile(binTargetA, '#!/bin/sh\necho MUTATED\n');
      expect(movedToolNodes(captured2, tools2)).toContain(binTargetA);
      await writeFile(binTargetA, '#!/bin/sh\necho A\n');
      await pastTick();
      const captured2b: NodeWitness[] = [];
      const tools2b = [closure(root, record, captured2b)];
      expect(movedToolNodes(captured2b, tools2b)).toBeNull();
      await chmod(binTargetA, 0o644);
      expect(movedToolNodes(captured2b, tools2b)).toContain(binTargetA);
      await chmod(binTargetA, 0o755);
      await pastTick();
      const captured2c: NodeWitness[] = [];
      const tools2c = [closure(root, record, captured2c)];
      expect(movedToolNodes(captured2c, tools2c)).toBeNull();

      // 4. Changing an alternate/dependency package's entrypoint (`main` in `package.json`) MUST refuse.
      await writeFile(
        join(altPkg, 'package.json'),
        JSON.stringify({ name: 'alt-pkg', version: '1.0.0', main: './b.js' }),
      );
      expect(movedToolNodes(captured2c, tools2c)).toContain(join(altPkg, 'package.json'));
      await writeFile(
        join(altPkg, 'package.json'),
        JSON.stringify({ name: 'alt-pkg', version: '1.0.0', main: './a.js' }),
      );
      await pastTick();
      const captured3: NodeWitness[] = [];
      const tools3 = [closure(root, record, captured3)];
      expect(movedToolNodes(captured3, tools3)).toBeNull();

      // 5. Original-inode move-aside / middle-generation read / restore MUST refuse:
      // moving the original file aside, reading a different generation B, and renaming the ORIGINAL inode back leaves
      // the same `ino`/`mtime`/`size`/`mode`/bytes with only `ctime` (and parent dir mtime) updated.
      const originalBytes = await readFile(dist, 'utf8');
      const aside = join(root, 'dist-original.aside');
      await rename(dist, aside);
      await writeFile(dist, 'export const value = 777;\n');
      await chmod(dist, 0o755);
      expect(await readFile(dist, 'utf8')).toBe('export const value = 777;\n');
      await rename(aside, dist);
      expect(await readFile(dist, 'utf8')).toBe(originalBytes);
      expect(movedToolNodes(captured3, tools3)).toContain(dist);

      // Re-capture cleanly for new-inode middle-generation swap check.
      await pastTick();
      const captured3b: NodeWitness[] = [];
      const tools3b = [closure(root, record, captured3b)];
      expect(movedToolNodes(captured3b, tools3b)).toBeNull();

      // 6. New-inode middle-generation swap (replace live tool with B, then swap back to original bytes+mode on a new inode)
      // MUST refuse: end-state byte/mode equality does not prove B never executed!
      const mutated = `${dist}.mutated`;
      await writeFile(mutated, 'export const value = 999;\n');
      await chmod(mutated, 0o755);
      await rename(mutated, dist);
      expect(movedToolNodes(captured3b, tools3b)).toContain(dist);
      const swappedBack = `${dist}.swapped-back`;
      await writeFile(swappedBack, originalBytes);
      await chmod(swappedBack, 0o755);
      await rename(swappedBack, dist);
      expect(movedToolNodes(captured3b, tools3b)).toContain(dist);

      // Re-capture cleanly for remaining independent refusal checks.
      await pastTick();
      const captured4: NodeWitness[] = [];
      const tools4 = [closure(root, record, captured4)];
      expect(movedToolNodes(captured4, tools4)).toBeNull();

      // 7. Executable mode change MUST refuse.
      const nonExec = `${dist}.noexec`;
      await writeFile(nonExec, originalBytes);
      await chmod(nonExec, 0o644);
      await rename(nonExec, dist);
      expect(movedToolNodes(captured4, tools4)).toBe(dist);

      // Re-capture with 0o755 for remaining checks.
      await chmod(dist, 0o755);
      await pastTick();
      const captured5: NodeWitness[] = [];
      const tools5 = [closure(root, record, captured5)];
      expect(movedToolNodes(captured5, tools5)).toBeNull();

      // 8. Newly matched export file in package root MUST refuse.
      await writeFile(join(checkout, 'extra.cjs'), 'module.exports = 1;\n');
      expect(movedToolNodes(captured5, tools5)).toBe(checkout);
      await rm(join(checkout, 'extra.cjs'));
      expect(movedToolNodes(captured5, tools5)).toBeNull();

      // 9. Shadowing an optional dependency (`typescript` was absent at capture) MUST refuse.
      await mkdir(join(modules, 'typescript'), { recursive: true });
      await writeFile(join(modules, 'typescript', 'package.json'), '{"name":"typescript","version":"1.0.0"}');
      expect(movedToolNodes(captured5, tools5)).toContain(modules);
      await rm(join(modules, 'typescript'), { recursive: true, force: true });
      expect(movedToolNodes(captured5, tools5)).toBeNull();

      // 10. Retargeting a module symlink MUST refuse (both symlink node and per-edge physical resolution).
      const alternate = join(root, 'alternate-plugin');
      await mkdir(join(alternate, 'dist'), { recursive: true });
      await writeFile(join(alternate, 'package.json'), await readFile(join(checkout, 'package.json')));
      await writeFile(join(alternate, 'dist/index.js'), originalBytes);
      const pluginLink = join(modules, '@smoothbricks', 'nx-plugin');
      await rm(pluginLink);
      await symlink(alternate, pluginLink, 'dir');
      expect(movedToolNodes(captured5, tools5)).toContain(pluginLink);
      await rm(pluginLink);
      await symlink(checkout, pluginLink, 'dir');
      await pastTick();

      // 11. Same-tick unproven capture, unrelated parent churn, and in-place rewrite/restore round trip:
      // (a) Unrelated sibling churn in `checkout`'s parent dir (`root`) does NOT invalidate tools or reuse.
      const ahead = new Date(Date.now() + 60_000);
      await writeFile(dist, originalBytes);
      await chmod(dist, 0o755);
      await utimes(dist, ahead, ahead);
      await utimes(join(modules, '.bin'), ahead, ahead);
      const unprovenCaptured: NodeWitness[] = [];
      const unprovenTools = [closure(root, record, unprovenCaptured)];
      expect(unprovenCaptured.find(({ path }) => path === dist)?.stamp).toEndWith(':unproven');
      expect(unprovenCaptured.find(({ path }) => path === join(modules, '.bin'))?.stamp).toEndWith(':unproven');
      // 11a. Unrelated sibling churn in parent dir + unchanged freshly-created dir (`.bin`) + unchanged same-tick file PASS.
      await writeFile(join(root, 'unrelated-parent-sibling.tmp'), 'churn');
      await rm(join(root, 'unrelated-parent-sibling.tmp'));
      expect(movedToolNodes(unprovenCaptured, unprovenTools)).toBeNull();
      // 11b. In-place rewrite -> intervening read -> restore exact original bytes & original mtime (advancing ctime) MUST refuse!
      await pastTick();
      const origMtime = lstatSync(dist).mtime;
      const settledCaptured: NodeWitness[] = [];
      const settledTools = [closure(root, record, settledCaptured)];
      expect(movedToolNodes(settledCaptured, settledTools)).toBeNull();
      await writeFile(dist, 'export const value = 2;\n');
      expect(await readFile(dist, 'utf8')).toBe('export const value = 2;\n');
      await writeFile(dist, originalBytes);
      await chmod(dist, 0o755);
      await utimes(dist, origMtime, origMtime);
      expect(movedToolNodes(settledCaptured, settledTools)).toContain(dist);
      // 11c. Same-tick byte rewrite refuses.
      await writeFile(dist, 'export const value = 2;\n');
      await chmod(dist, 0o755);
      await utimes(dist, ahead, ahead);
      expect(movedToolNodes(unprovenCaptured, unprovenTools)).toBe(dist);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('walks .bin executable links through intermediate symlinks AND ordinary directories + parent traversal and fails closed on symlink cycles and unsupported candidate manifests', async () => {
    const { root } = await developerLinkedWorkspace();
    try {
      const checkout = join(root, 'checkout');
      const modules = join(root, 'node_modules');
      const record = join(root, 'census.json');
      // Build two `.bin` symlinks:
      // 1) `aliased-tool` -> `../../alias-holder/aliasDir/../real-target.sh` (symlink intermediate dir `aliasDir`)
      // 2) `ordinary-dir-tool` -> `../../ordinary-holder/d/../tool.sh` (ORDINARY intermediate dir `d`!)
      await mkdir(join(modules, '.bin'), { recursive: true });
      await mkdir(join(root, 'alias-holder'), { recursive: true });
      await mkdir(join(root, 'ordinary-holder', 'd'), { recursive: true });
      await mkdir(join(root, 'real-box', 'nested'), { recursive: true });
      await mkdir(join(root, 'other-box', 'nested'), { recursive: true });
      const decoyTarget = join(root, 'alias-holder', 'real-target.sh');
      const realTarget = join(root, 'real-box', 'real-target.sh');
      const otherTarget = join(root, 'other-box', 'real-target.sh');
      const ordinaryTool = join(root, 'ordinary-holder', 'tool.sh');
      const otherOrdinaryTool = join(root, 'other-box', 'tool.sh');
      await writeFile(decoyTarget, '#!/bin/sh\necho DECOY\n');
      await writeFile(realTarget, '#!/bin/sh\necho REAL\n');
      await writeFile(otherTarget, '#!/bin/sh\necho OTHER\n');
      await writeFile(ordinaryTool, '#!/bin/sh\necho ORDINARY\n');
      await writeFile(otherOrdinaryTool, '#!/bin/sh\necho HIJACKED\n');
      await chmod(decoyTarget, 0o755);
      await chmod(realTarget, 0o755);
      await chmod(otherTarget, 0o755);
      await chmod(ordinaryTool, 0o755);
      await chmod(otherOrdinaryTool, 0o755);
      const aliasDir = join(root, 'alias-holder', 'aliasDir');
      const ordinaryDir = join(root, 'ordinary-holder', 'd');
      await symlink(join(root, 'real-box', 'nested'), aliasDir, 'dir');
      await symlink('../../alias-holder/aliasDir/../real-target.sh', join(modules, '.bin', 'aliased-tool'));
      await symlink('../../ordinary-holder/d/../tool.sh', join(modules, '.bin', 'ordinary-dir-tool'));
      await pastTick();

      const captured: NodeWitness[] = [];
      const tools = [closure(root, record, captured)];
      expect(movedToolNodes(captured, tools)).toBeNull();

      // (a) Mutating the physical target `real-box/real-target.sh` (leaving `.bin` link and `aliasDir` untouched) MUST refuse.
      await writeFile(realTarget, '#!/bin/sh\necho REAL_MUTATED\n');
      expect(movedToolNodes(captured, tools)).toContain(realTarget);
      await writeFile(realTarget, '#!/bin/sh\necho REAL\n');
      await pastTick();

      const captured2: NodeWitness[] = [];
      const tools2 = [closure(root, record, captured2)];
      expect(movedToolNodes(captured2, tools2)).toBeNull();

      // (b) Retargeting the intermediate directory alias `aliasDir` (leaving `.bin` link untouched) MUST refuse.
      await rm(aliasDir);
      await symlink(join(root, 'other-box', 'nested'), aliasDir, 'dir');
      expect(movedToolNodes(captured2, tools2)).toContain(aliasDir);
      await rm(aliasDir);
      await symlink(join(root, 'real-box', 'nested'), aliasDir, 'dir');
      await pastTick();

      // (b2) Replacing an initially ORDINARY intermediate directory `d` with a symlink to `other-box/nested`
      // (leaving `.bin/ordinary-dir-tool` and `ordinary-holder/tool.sh` completely untouched!) MUST refuse,
      // AND recreating `d` back as a new ordinary directory MUST STILL refuse via `dir-identity`!
      // Retain the original `d` inode via rename so the filesystem cannot reuse its inode for the replacement `mkdir`.
      const captured2b: NodeWitness[] = [];
      const tools2b = [closure(root, record, captured2b)];
      expect(movedToolNodes(captured2b, tools2b)).toBeNull();
      const retainedOrdinaryDir = join(root, 'ordinary-holder', 'd-retained');
      await rename(ordinaryDir, retainedOrdinaryDir);
      await symlink(join(root, 'other-box', 'nested'), ordinaryDir, 'dir');
      expect(movedToolNodes(captured2b, tools2b)).toContain(ordinaryDir);
      await rm(ordinaryDir);
      await mkdir(ordinaryDir);
      expect(movedToolNodes(captured2b, tools2b)).toContain(ordinaryDir);
      await rm(retainedOrdinaryDir, { recursive: true, force: true });

      // (c) Symlink cycle inside `node_modules/.bin` MUST fail closed (`ok: false`).
      await symlink('loop-b', join(modules, '.bin', 'loop-a'));
      await symlink('loop-a', join(modules, '.bin', 'loop-b'));
      const cycleResult = installedClosureTool(
        root,
        { plugins: ['@smoothbricks/nx-plugin'] },
        null,
        record,
        readModulePackageJson,
        expandOutputs,
        { start: censusStart(), observed: [] },
      );
      expect(cycleResult.ok).toBe(false);
      if (!cycleResult.ok) expect(cycleResult.detail).toContain('Symlink cycle');
      await rm(join(modules, '.bin', 'loop-a'));
      await rm(join(modules, '.bin', 'loop-b'));

      // (d) Unsupported candidate manifest shape (non-string `main`) MUST fail closed (`ok: false`).
      const badPkg = join(modules, 'bad-manifest-pkg');
      await mkdir(badPkg, { recursive: true });
      await writeFile(join(badPkg, 'package.json'), JSON.stringify({ name: 'bad-manifest-pkg', main: 123 }));
      await writeFile(
        join(checkout, 'package.json'),
        JSON.stringify({
          name: '@smoothbricks/nx-plugin',
          version: '0.0.0',
          optionalDependencies: { 'bad-manifest-pkg': '1.0.0' },
        }),
      );
      const badManifestResult = installedClosureTool(
        root,
        { plugins: ['@smoothbricks/nx-plugin'] },
        null,
        record,
        readModulePackageJson,
        expandOutputs,
        { start: censusStart(), observed: [] },
      );
      expect(badManifestResult.ok).toBe(false);
      if (!badManifestResult.ok) expect(badManifestResult.detail).toContain('Unsupported candidate package manifest');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('resolves PATH executables using POSIX execvp semantics (skipping non-executable files, stopping with ENOTDIR on regfile/.., and skipping dangling symlinks) across capture and revalidation', async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), 'producer-path-exec-')));
    try {
      const nonExecDir = join(root, 'bin-nonexec');
      const danglingDir = join(root, 'bin-dangling');
      const laterDir = join(root, 'bin-later');
      await mkdir(nonExecDir, { recursive: true });
      await mkdir(danglingDir, { recursive: true });
      await mkdir(laterDir, { recursive: true });

      const nonExecTool = join(nonExecDir, 'my-tool');
      await writeFile(nonExecTool, '#!/bin/sh\necho nonexec\n');
      await chmod(nonExecTool, 0o644);

      // Regular file `regfile` sits right beside an executable `my-tool`: `regfile/../my-tool` MUST stop with ENOTDIR!
      const regfile = join(root, 'regfile');
      const siblingDecoyTool = join(root, 'my-tool');
      await writeFile(regfile, 'not a directory\n');
      await writeFile(siblingDecoyTool, '#!/bin/sh\necho decoy\n');
      await chmod(siblingDecoyTool, 0o755);

      const danglingTarget = join(root, 'missing-target.sh');
      const danglingLink = join(danglingDir, 'my-tool');
      await symlink(danglingTarget, danglingLink);

      const laterTool = join(laterDir, 'my-tool');
      await writeFile(laterTool, '#!/bin/sh\necho real\n');
      await chmod(laterTool, 0o755);

      await pastTick();
      const searchPath = [nonExecDir, `${regfile}/..`, danglingDir, laterDir].join(delimiter);
      const captured: NodeWitness[] = [];
      const resolved = resolveExecutableTool(root, 'my-tool', searchPath, { start: censusStart(), observed: captured });
      expect(resolved.ok).toBe(true);
      if (!resolved.ok) return;
      // Binds the later executable tool, skipping non-executable, ENOTDIR regfile/.., and dangling symlink.
      expect(resolved.value.path).toBe(laterTool);
      expect(resolved.value.physicalPath).toBe(laterTool);
      expect(resolved.value.missing).toEqual([nonExecTool, `${regfile}/../my-tool`, danglingLink]);
      // Still-non-executable, still-ENOTDIR, and still-dangling earlier entries pass validation cleanly!
      expect(movedToolNodes(captured, [resolved.value])).toBeNull();

      // 1. Making the earlier non-executable file executable (`chmod +x`) MUST refuse.
      await chmod(nonExecTool, 0o755);
      expect(movedToolNodes(captured, [resolved.value])).toContain(nonExecTool);
      await chmod(nonExecTool, 0o644);
      expect(movedToolNodes(captured, [resolved.value])).toBeNull();

      // 2. Replacing `regfile` with a directory makes `regfile/../my-tool` resolve to `siblingDecoyTool` -> MUST refuse.
      await rm(regfile);
      await mkdir(regfile);
      expect(movedToolNodes(captured, [resolved.value])).toContain(`${regfile}/../my-tool`);
      await rm(regfile, { recursive: true });
      await writeFile(regfile, 'not a directory\n');
      expect(movedToolNodes(captured, [resolved.value])).toBeNull();

      // 3. Creating the dangling symlink's target non-executable still passes; making it executable MUST refuse.
      await writeFile(danglingTarget, '#!/bin/sh\necho shadowed\n');
      await chmod(danglingTarget, 0o644);
      expect(movedToolNodes(captured, [resolved.value])).toBeNull();
      await chmod(danglingTarget, 0o755);
      expect(movedToolNodes(captured, [resolved.value])).toContain(danglingLink);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('keeps unchanged ENOTDIR .bin and module lookups valid without false missing->resolved refusals, and refuses once they become resolvable', async () => {
    const { root } = await developerLinkedWorkspace();
    try {
      const checkout = join(root, 'checkout');
      const modules = join(root, 'node_modules');
      const record = join(root, 'census.json');
      await mkdir(join(modules, '.bin'), { recursive: true });
      // (a) `.bin` symlink traversing through an existing regular file (`ENOTDIR` on `blocker-file/child.sh` and `blocker-file/../sibling.sh`).
      const blockerFile = join(root, 'blocker-file');
      await writeFile(blockerFile, 'not a directory\n');
      const siblingTool = join(root, 'sibling.sh');
      await writeFile(siblingTool, '#!/bin/sh\necho sibling\n');
      await chmod(siblingTool, 0o755);
      const notDirChildLink = join(modules, '.bin', 'notdir-child');
      const notDirParentLink = join(modules, '.bin', 'notdir-parent');
      await symlink('../../blocker-file/child.sh', notDirChildLink);
      await symlink('../../blocker-file/../sibling.sh', notDirParentLink);
      // (b) Scoped optional dependency blocked by an existing regular file at `node_modules/@blocked-scope`.
      const blockedScopeFile = join(modules, '@blocked-scope');
      await writeFile(blockedScopeFile, 'not a scope directory\n');
      await writeFile(
        join(checkout, 'package.json'),
        JSON.stringify({
          name: '@smoothbricks/nx-plugin',
          version: '0.0.0',
          optionalDependencies: { '@blocked-scope/pkg': '1.0.0' },
        }),
      );
      await pastTick();

      const captured: NodeWitness[] = [];
      const tool = closure(root, record, captured);
      // Neither existing non-directory blocker may be recorded as `missing`.
      expect(tool.missing).not.toContain(blockerFile);
      expect(tool.missing).not.toContain(blockedScopeFile);
      // Unchanged ENOTDIR lookups MUST pass revalidation cleanly.
      expect(movedToolNodes(captured, [tool])).toBeNull();

      // Making the `.bin` ENOTDIR lookup resolvable (replacing `blocker-file` with a directory + target) MUST refuse!
      const retainedBlocker = join(root, 'blocker-file-retained');
      await rename(blockerFile, retainedBlocker);
      await mkdir(blockerFile);
      await writeFile(join(blockerFile, 'child.sh'), '#!/bin/sh\necho now-resolved\n');
      await chmod(join(blockerFile, 'child.sh'), 0o755);
      const afterBinResolved = movedToolNodes(captured, [tool]);
      expect(afterBinResolved).not.toBeNull();
      expect(afterBinResolved).toContain(blockerFile);

      // Restore blocker-file and capture fresh baseline for the scoped module ENOTDIR check.
      await rm(blockerFile, { recursive: true, force: true });
      await rename(retainedBlocker, blockerFile);
      await pastTick();
      const captured2: NodeWitness[] = [];
      const tool2 = closure(root, record, captured2);
      expect(movedToolNodes(captured2, [tool2])).toBeNull();

      // Replacing `node_modules/@blocked-scope` with a directory + package makes `@blocked-scope/pkg` resolvable -> MUST refuse!
      await rm(blockedScopeFile);
      await mkdir(join(blockedScopeFile, 'pkg'), { recursive: true });
      await writeFile(
        join(blockedScopeFile, 'pkg', 'package.json'),
        JSON.stringify({ name: '@blocked-scope/pkg', version: '1.0.0' }),
      );
      const afterScopeResolved = movedToolNodes(captured2, [tool2]);
      expect(afterScopeResolved).not.toBeNull();
      expect(afterScopeResolved).toContain(blockedScopeFile);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('knows the probe by the name the installed patched watch probe gives it, in the node_modules it writes it to', async () => {
    const probe = await readFile(
      fileURLToPath(import.meta.resolve('nx/src/daemon/server/file-watching/watch-probe.js')),
      'utf8',
    );
    expect(probe).toContain("const PROBE_NAME = 'nx-watch-probe-';");
    expect(probe).toContain('`${probeDirectory}/${PROBE_NAME}${process.pid}-${++probeSequence}`');
    expect(probe).toContain("(0, node_path_1.join)(workspace_root_1.workspaceRoot, 'node_modules'),");
  });
});
