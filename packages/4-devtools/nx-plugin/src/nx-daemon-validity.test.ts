import { expect, it } from 'bun:test';
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { sendMessage } from 'nx/src/daemon/socket-utils.js';
import { guardEvent } from './__tests__/counted-cargo.js';
import { DAEMON_GLOB_PLUGIN, fixtureNxEnv, withNxFixture } from './__tests__/fixture-nx-env.js';
import {
  assertNotServed,
  daemonRecord,
  daemonServer,
  FIXTURE_WORKSPACE,
  fixtureWorkspace,
  LOCKFILES,
  nxEntry,
  ping,
  quietAfter,
  repositoryRoot,
  requestOnce,
  restarted,
  restartedHeld,
  startDaemon,
  startKeptDaemon,
  stopChild,
  untilServing,
} from './__tests__/nx-daemon-validity.js';
import { daemonStoppedForWatcher } from './testing.js';

it('has no 20 ms outdated-check loop or lockfile hashing left in the installed daemon', async () => {
  const source = await readFile(daemonServer, 'utf8');
  for (const removed of [
    'lockFileHashChanged',
    'daemonIsOutdated',
    'existingLockHash',
    'outdated check interval (20ms)',
  ]) {
    expect(source.includes(removed), `${daemonServer} still contains ${removed}`).toBe(false);
  }
});

it('awaits an answerable daemon after a closed PING without another socket-directory event', async () => {
  // No Nx runs here: the server stands in for the daemon, so the root is a plain temp directory.
  const directory = await mkdtemp(join(tmpdir(), 'nx-validity-'));
  try {
    const socketPath = join(directory, 'readiness.sock');
    let requests = 0;
    const server = createServer((socket) => {
      socket.once('data', () => {
        requests += 1;
        if (requests === 1) socket.end();
        else sendMessage(socket, true);
      });
    });
    const listening = Promise.withResolvers<void>();
    server.once('error', listening.reject);
    server.listen(socketPath, () => listening.resolve());
    await listening.promise;
    try {
      await untilServing({ processId: process.pid, socketPath }, directory);
      expect(requests).toBe(2);
    } finally {
      const closed = Promise.withResolvers<void>();
      server.close(() => closed.resolve());
      await closed.promise;
    }
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

/** Valid lockfiles keep the real graph usable while the watcher judges byte changes. */
async function lockContents(
  lockfile: (typeof LOCKFILES)[number],
  root: string,
): Promise<readonly [Buffer, Buffer, Buffer]> {
  let text: string;
  switch (lockfile) {
    case 'package-lock.json':
      text = '{"name":"fixture","lockfileVersion":3,"requires":true,"packages":{"":{"name":"fixture"}}}\n';
      break;
    case 'yarn.lock':
      text = '# yarn lockfile v1\n';
      break;
    case 'pnpm-lock.yaml':
      text = "lockfileVersion: '9.0'\nimporters:\n  .: {}\npackages: {}\nsnapshots: {}\n";
      break;
    case 'bun.lock':
      text = '{"lockfileVersion":1,"workspaces":{"":{"name":"fixture"}},"packages":{}}\n';
      break;
    case 'bun.lockb': {
      // Generate the legacy binary with Bun, outside the watched workspace.
      const generator = join(root, 'lock-generator');
      await mkdir(generator);
      await writeFile(join(generator, 'bunfig.toml'), '[install]\nsaveTextLockfile = false\n');
      const generated: Buffer[] = [];
      for (const version of ['1.0.0', '1.0.1', '1.0.2']) {
        const dependency = join(root, `lock-dependency-${version}`);
        await mkdir(dependency);
        await writeFile(
          join(generator, 'package.json'),
          JSON.stringify({
            name: 'fixture',
            dependencies: { 'lock-dependency': `file:../lock-dependency-${version}` },
          }),
        );
        await writeFile(join(dependency, 'package.json'), JSON.stringify({ name: 'lock-dependency', version }));
        await rm(join(generator, 'bun.lockb'), { force: true });
        const result = spawnSync('bun', ['install', '--lockfile-only', '--ignore-scripts', '--offline'], {
          cwd: generator,
          encoding: 'utf8',
        });
        expect(result.status, result.stdout + result.stderr).toBe(0);
        generated.push(await readFile(join(generator, 'bun.lockb')));
      }
      const [one, two, three] = generated;
      if (one === undefined || two === undefined || three === undefined)
        throw new Error('Bun generated fewer than three lockfiles');
      expect(one.equals(two)).toBe(false);
      expect(two.equals(three)).toBe(false);
      return [one, two, three];
    }
  }
  return [Buffer.from(text), Buffer.from(`${text}\n`), Buffer.from(`${text}\n\n`)];
}

it('restarts the daemon on each root lockfile create, change, replace, and delete, and only then', async () => {
  await withNxFixture(
    'nx-daemon-validity-lock-',
    async ({ root, socketDirectory, workspace }) => {
      // One fixture walks every root lockfile. Each one is deleted at its last step, so the next starts clean.
      // pnpm's parser requires its hoisting metadata, even with no packages.
      // Keep the installation directory fixture-owned, never write through the repository link.
      await fixtureWorkspace(workspace, join(repositoryRoot, 'node_modules/nx'));
      await writeFile(join(workspace, 'node_modules/.modules.yaml'), 'hoistedDependencies: {}\n');
      const env = fixtureNxEnv(workspace, socketDirectory);
      let daemon = await startDaemon(workspace, env);
      for (const lockfile of LOCKFILES) {
        const lock = join(workspace, lockfile);
        const [one, two, three] = await lockContents(lockfile, root);
        daemon = await restarted(workspace, daemon, `creating ${lockfile}`, () => writeFile(lock, one));
        // The yarn.lock change also holds a connection opened before it across the change.
        const change = () => writeFile(lock, two);
        daemon =
          lockfile === 'yarn.lock'
            ? await restartedHeld(workspace, daemon, `changing ${lockfile}`, change)
            : await restarted(workspace, daemon, `changing ${lockfile}`, change);
        daemon = await restarted(workspace, daemon, `replacing ${lockfile} by rename`, async () => {
          await writeFile(`${lock}.next`, three);
          await rename(`${lock}.next`, lock);
        });
        const quiet = await quietAfter(workspace, env, daemon, `the quiet changes around ${lockfile}`, [
          {
            what: `a same-bytes rewrite of ${lockfile}`,
            marker: `same-bytes-${lockfile}.txt`,
            change: () => writeFile(lock, three),
          },
          {
            what: `a nested ${lockfile} in p`,
            marker: `nested-${lockfile}.txt`,
            change: () => writeFile(join(workspace, 'p', lockfile), one),
          },
        ]);
        if (quiet === 'stopped') return;
        daemon = await restarted(workspace, daemon, `deleting ${lockfile}`, () => rm(lock));
      }
    },
    FIXTURE_WORKSPACE,
  );
});

it('stops a kept daemon on a lockfile change instead of spawning a successor its keeper does not own', async () => {
  await withNxFixture(
    'nx-daemon-validity-kept-',
    async ({ socketDirectory, workspace }) => {
      await fixtureWorkspace(workspace);
      const lock = join(workspace, 'yarn.lock');
      await writeFile(lock, 'lock one\n');
      const kept = await startKeptDaemon(workspace, fixtureNxEnv(workspace, socketDirectory));
      try {
        await writeFile(lock, 'lock two\n');
        assertNotServed(
          await requestOnce(kept.daemon.record.socketPath, ping(workspace), 'a PING sent after the lockfile changed'),
          'a PING sent to the kept daemon after the lockfile changed',
        );
        await guardEvent(kept.exited, 'the kept daemon to exit after the lockfile changed', kept.log);
        // The decision is in the daemon's own log, written before it exits: it stopped, and started nothing.
        const log = kept.log();
        expect(log, 'the kept daemon did not say it left its successor to its keeper').toContain(
          'Stopping: the process that started this daemon (--kept) starts its successor',
        );
        expect(log, 'the kept daemon spawned a successor of its own').not.toContain('Restarting daemon');
        expect(log, 'the kept daemon spawned a successor of its own').not.toContain('Started new daemon process');
      } finally {
        await kept.stop();
      }
    },
    FIXTURE_WORKSPACE,
  );
});

const CARGO_INDEX_PLUGIN = String.raw`
const { dirname } = require('node:path');
const assert = require('node:assert/strict');
const nxIndex = require.resolve('nx/src/utils/workspace-context');
const first = require(nxIndex);
// A developer-linked plugin can import another installation's Nx. Load the same installed bytes into
// a second CommonJS module instance to exercise separate module caches without copying Nx's dependencies.
delete require.cache[nxIndex];
const linked = require(nxIndex);
assert.notEqual(first, linked);
exports.preTasksExecution = async () => {};
async function cargoManifests(index, workspaceRoot) {
  return (await index.getAllFileDataInContext(workspaceRoot))
    .map(({ file }) => file)
    .filter((file) => /^crates\/[^/]+\/Cargo\.toml$/.test(file))
    .sort();
}
exports.createNodesV2 = ['**/project.json', async (configFiles, _options, { workspaceRoot }) => {
  const manifests = await cargoManifests(first, workspaceRoot);
  assert.deepEqual(await cargoManifests(linked, workspaceRoot), manifests, 'both loaded Nx copies read the graph host');
  return configFiles.map((file) => [file, { projects: { p: {
    metadata: { worker: process.pid, manifests },
    targets: {
      stable: { command: 'echo stable', inputs: ['{projectRoot}/stable.txt'] },
      closure: {
        command: 'echo closure',
        inputs: manifests.map((manifest) => '{workspaceRoot}/' + dirname(manifest) + '/**/*'),
      },
    },
  } } }]);
}];
`;

// Each graph query uses the same client in the same process. The CLI-hosted plugin also has a task hook, so its
// worker survives graph completion. Use both an index-dependent task and a task that reads none of these files.
const CARGO_INDEX_CLIENT = String.raw`
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { mkdir, rename, writeFile } = require('node:fs/promises');
const { join } = require('node:path');
const { daemonClient } = require('nx/src/daemon/client/client');
const { createTaskHasher } = require('nx/src/hasher/create-task-hasher');
const { createProjectGraphAsync } = require('nx/src/project-graph/project-graph');
const { createTaskGraph } = require('nx/src/tasks-runner/create-task-graph');
const { readNxJson } = require('nx/src/config/nx-json');
const kept = process.argv[1] === 'kept';
const extraManifest = 'crates/extra/Cargo.toml';
const base = ['crates/base/Cargo.toml'];
const add = [...base, extraManifest];
const run = (cmd, args) => execFileSync(cmd, args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
const workspaceManifest = (names) => '[workspace]\nresolver="2"\nmembers=[' +
  names.map((name) => JSON.stringify('crates/' + name)).join(',') + ']\n';
async function graph(expected, step) {
  const cargo = JSON.parse(run('cargo', ['metadata', '--locked', '--offline', '--no-deps', '--format-version=1']));
  assert.deepEqual(cargo.packages.map(({ name }) => name).sort(),
    expected === add ? ['base', 'extra', 'ignored'] : ['base', 'ignored'], step + ': Cargo workspace members');
  // Each step is a command of its own, on a new connection: its first request makes the daemon prove its watcher and
  // walk the files, so this step's writes are in the answer. A later request on a proven connection sees a write only
  // as the stream delivers it (specs/cowshed/16_build_volumes.md, "A daemon answers from the files as they are").
  if (kept) daemonClient.reset();
  const projectGraph = kept
    ? (await daemonClient.getProjectGraphAndSourceMaps()).projectGraph
    : await createProjectGraphAsync({ exitOnError: false });
  const { worker, manifests } = projectGraph.nodes.p.data.metadata;
  assert.notEqual(worker, process.pid, step + ': graph ran in an isolated worker');
  assert.deepEqual(manifests, expected, step + ': the graph reads actual indexed Cargo manifests');
  const taskGraph = createTaskGraph(projectGraph, {}, ['p'], ['stable', 'closure'], undefined, {});
  const tasks = Object.values(taskGraph.tasks);
  const perTaskEnvs = Object.fromEntries(tasks.map(({ id }) => [id, process.env]));
  const hashes = kept
    ? await daemonClient.hashTasks({}, tasks, taskGraph, perTaskEnvs, process.cwd())
    : await createTaskHasher(projectGraph, readNxJson()).hashTasks(tasks, taskGraph, perTaskEnvs);
  const keys = Object.fromEntries(tasks.map(({ target }, index) => [target.target, hashes[index].value]));
  return { worker, stable: keys.stable, closure: keys.closure };
}
(async () => {
  const initial = await graph(base, 'initial');
  assert.deepEqual(await graph(base, 'initial warm'), initial);
  await mkdir('crates/extra/src', { recursive: true });
  await writeFile(extraManifest, '[package]\nname="extra"\nversion="0.1.0"\nedition="2021"\n');
  await writeFile('crates/extra/src/lib.rs', 'pub fn extra() {}\n');
  await writeFile('Cargo.toml', workspaceManifest(['base', 'extra', 'ignored']));
  run('cargo', ['generate-lockfile', '--offline']);
  run('git', ['add', '--', 'Cargo.toml', 'Cargo.lock', 'crates/extra']);
  assert.equal(run('git', ['ls-files', '--', extraManifest]).trim(), extraManifest);
  const added = await graph(add, 'tracked member added');
  assert.equal(added.worker, initial.worker, 'kept the worker through addition');
  assert.equal(added.stable, initial.stable, 'a target unconnected to Cargo kept its key');
  assert.notEqual(added.closure, initial.closure, 'the inferred input set re-keyed');
  assert.deepEqual(await graph(add, 'added warm'), added);
  await rename('crates/extra', join('.git', 'retired-crate'));
  await writeFile('Cargo.toml', workspaceManifest(['base', 'ignored']));
  run('cargo', ['generate-lockfile', '--offline']);
  run('git', ['add', '-u', '--', 'Cargo.toml', 'Cargo.lock', 'crates/extra']);
  assert.deepEqual(await graph(base, 'tracked member removed'), initial);
  assert.deepEqual(await graph(base, 'removed warm'), initial);
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
}).finally(() => daemonClient.reset());
`;

for (const host of ['kept', 'cli']) {
  it(`a ${host} graph worker sees tracked Cargo membership changes without re-keying unrelated targets`, async () => {
    await withNxFixture('nx-worker-cargo-index-', async ({ socketDirectory, workspace }) => {
      await fixtureWorkspace(workspace);
      await writeFile(
        join(workspace, 'nx.json'),
        JSON.stringify({ cacheDirectory: '.nx/cache', plugins: ['./cargo-index.cjs'] }),
      );
      await writeFile(join(workspace, 'cargo-index.cjs'), CARGO_INDEX_PLUGIN);
      await writeFile(join(workspace, 'p', 'stable.txt'), 'unchanged\n');
      await writeFile(join(workspace, '.gitignore'), '/crates/ignored/\n');
      await writeFile(
        join(workspace, 'Cargo.toml'),
        '[workspace]\nresolver="2"\nmembers=["crates/base","crates/ignored"]\n',
      );
      for (const name of ['base', 'ignored']) {
        const crate = join(workspace, 'crates', name);
        await mkdir(join(crate, 'src'), { recursive: true });
        await writeFile(join(crate, 'Cargo.toml'), `[package]\nname="${name}"\nversion="0.1.0"\nedition="2021"\n`);
        await writeFile(join(crate, 'src', 'lib.rs'), 'pub fn fixture() {}\n');
      }
      execFileSync('git', ['init', '--quiet'], { cwd: workspace });
      execFileSync('cargo', ['generate-lockfile', '--offline'], { cwd: workspace });
      execFileSync('git', ['add', '--', 'Cargo.toml', 'Cargo.lock', 'crates/base'], { cwd: workspace });
      // A kept server owns the current index even when its worker's client environment is daemon-ineligible.
      const env = {
        ...fixtureNxEnv(workspace, socketDirectory),
        PWD: workspace,
        NX_DAEMON_START: 'never',
        NX_ISOLATE_PLUGINS: 'true',
      };
      const kept = host === 'kept' ? await startKeptDaemon(workspace, env) : undefined;
      const client = spawn('node', ['-e', CARGO_INDEX_CLIENT, host], {
        cwd: workspace,
        env,
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      let diagnostic = '';
      for (const stream of [client.stdout, client.stderr]) {
        stream.setEncoding('utf8').on('data', (text: string) => {
          diagnostic += text;
        });
      }
      try {
        const [code] = await guardEvent(
          once(client, 'close'),
          `${host} Cargo graph client to finish`,
          () => diagnostic,
        );
        // A step's probe that fseventsd drops under host load stops the kept daemon, which tells the step so: the outcome
        // specs/cowshed/16_build_volumes.md ("A daemon answers from the files as they are") gives, and the only one
        // accepted in place of the daemon's answer.
        if (
          kept !== undefined &&
          code !== 0 &&
          (await daemonStoppedForWatcher({ command: diagnostic })) !== undefined
        ) {
          return;
        }
        expect(code, diagnostic).toBe(0);
        if (kept !== undefined) {
          expect((await daemonRecord(workspace))?.processId).toBe(kept.daemon.record.processId);
        }
      } finally {
        await stopChild(client);
        await kept?.stop();
      }
    });
  });
}
// A CLI building the graph itself publishes its index for its isolated workers, and their reads start no watcher
// (specs/cowshed/16_build_volumes.md, "An isolated plugin's full file-index read uses the index of its graph host"). A
// command its daemon stopped for, a lost probe, builds that graph itself: its workers must ask no daemon either.
it.skipIf(process.platform !== 'darwin')(
  'a command its daemon stopped for builds the graph with workers of its own, which ask no daemon',
  async () => {
    await withNxFixture(
      'nx-cli-hosted-worker-',
      async ({ root, workspace, socketDirectory }) => {
        await fixtureWorkspace(workspace);
        await writeFile(join(workspace, 'nx.json'), JSON.stringify({ plugins: ['./daemon-glob-plugin.js'] }));
        await writeFile(join(workspace, 'daemon-glob-plugin.js'), DAEMON_GLOB_PLUGIN);
        // Workspace data outside the checkout, a linked node_modules and no .git leave the daemon nowhere to put a probe
        // its stream reports, so it stops at the command's first request and tells the command, as for a lost probe.
        const data = join(root, 'elsewhere-data');
        await mkdir(data);
        const env = {
          ...fixtureNxEnv(workspace, socketDirectory),
          NX_WORKSPACE_DATA_DIRECTORY: data,
          NX_DAEMON: 'true',
          NX_ISOLATE_PLUGINS: 'true',
        };
        const shown = spawnSync('bun', [nxEntry, 'show', 'projects', '--json'], {
          cwd: workspace,
          env,
          encoding: 'utf8',
        });
        const output = `${shown.stdout}${shown.stderr}`;
        expect(output, 'the daemon stopped for the command').toContain('This command continues without it.');
        expect(shown.status, output).toBe(0);
        expect(JSON.parse(shown.stdout.trim().split('\n').at(-1) ?? ''), output).toEqual(['p']);
      },
      'ws',
    );
  },
);
