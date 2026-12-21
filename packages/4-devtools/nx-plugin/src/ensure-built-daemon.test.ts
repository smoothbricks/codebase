import { afterAll, beforeAll, describe, expect, it } from 'bun:test';
import { existsSync } from 'node:fs';
import { mkdir, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import type { DaemonProcessJson } from 'nx/src/daemon/cache';
import typia from 'typia';
import {
  binEntry,
  builtBinEntry,
  MARKER,
  nxEntry,
  openFixtureRuntime,
  packageRoot,
  providerSocketDirectory,
  run,
  writeTwoProjectWorkspace as writeTwoProjectWorkspaceWithInstallation,
} from './__tests__/ensure-built.js';
import { openNxFixture, type OwnedNxFixture } from './__tests__/fixture-nx-env.js';
import { testFileInstallation } from './__tests__/owned-installation.js';
import {
  daemonStoppedForWatcher,
  descendantsDiagnostic,
  NX_LONGEST_SOCKET_NAME,
  ownedSocketDirectory,
} from './testing.js';

const installation = testFileInstallation();
const writeTwoProjectWorkspace = (workspace: string, builds: string, publishReceipts = false) =>
  writeTwoProjectWorkspaceWithInstallation(installation, workspace, builds, publishReceipts);

describe('smoo-nx-exec with a fresh daemon', () => {
  afterAll(() => installation.retire());

  // The graph, replay and refresh steps run real Nx because their subject is the daemon:
  // the daemon a probe starts holds no output records, so every output must be
  // vouched for by comparing the working tree with Nx's cache artifact. The
  // daemon it starts is also the one whose socket is in question, so the same
  // lifetime answers where a root entered from another workspace's shell binds.
  // They share one fixture and one daemon, so every daemon step passes the directory the provider binds.
  describe("a fresh daemon's graph, replay and refresh steps", () => {
    let fixture: OwnedNxFixture | undefined;
    let root = '';
    let workspace = '';
    let fixtureSocketDir = '';
    let socketDir = '';
    let builds = '';
    let caller = '';
    let fixtureRuntime: { readonly runtime: string; readonly holder: string } | null = null;
    let providerSockets: string | null = null;
    let ownEnv: Record<string, string> = {};
    let runtimeEnv: Record<string, string> = {};
    let raceEntry = '';
    const providerDirectories: string[] = [];
    let failedPhase: { readonly name: string; readonly error: unknown } | null = null;
    /**
     * The phase in which the shared daemon stopped for a lost watcher probe. Under host load a probe is lost on a live
     * stream; the daemon tells the command, which goes on without it (specs/cowshed/16_build_volumes.md, "A daemon
     * answers from the files as they are"). Every later phase measures that daemon, so none of them runs.
     */
    let stoppedPhase: string | null = null;

    /**
     * Run one sequential phase on the shared daemon fixture. If setup or an earlier phase failed, fail fast naming it
     * rather than running on a broken fixture; record the first failure so `afterAll` can include any surviving
     * descendants diagnostic. A phase whose failure comes with the daemon's lost-probe stop, logged during that phase,
     * ends the walk instead ({@link stoppedPhase}).
     */
    async function runPhase(name: string, body: () => Promise<void>): Promise<void> {
      if (failedPhase !== null) {
        throw new Error(`skipped ${name}: depends on earlier phase "${failedPhase.name}", which failed`);
      }
      if (stoppedPhase !== null) return;
      const log = join(workspace, '.nx', 'workspace-data', 'd', 'daemon.log');
      // The log is absent until the walk's first daemon starts.
      const daemonLog = async () => (existsSync(log) ? await readFile(log, 'utf8') : '');
      const before = (await daemonLog()).length;
      try {
        await body();
      } catch (error) {
        const during = (await daemonLog()).slice(before);
        if ((await daemonStoppedForWatcher({ daemonOutput: during })) !== undefined) {
          stoppedPhase = name;
          return;
        }
        failedPhase ??= { name, error };
        throw error;
      }
    }

    beforeAll(async () => {
      try {
        // A socket path has a 95 character budget and macOS's temp directory spends most of it, so the
        // socket directory is made in the short socket namespace the sandbox admits.
        socketDir = await ownedSocketDirectory('eb-sock-', NX_LONGEST_SOCKET_NAME);
        fixture = await openNxFixture('ensure-built-daemon-', 'workspace');
        root = fixture.root;
        workspace = fixture.workspace;
        fixtureSocketDir = fixture.socketDirectory;
        fixtureRuntime = await openFixtureRuntime(root);
        builds = join(root, 'lib-builds.log');
        await writeTwoProjectWorkspace(workspace, builds);
        // What the provider binds for this workspace when the call is entered from another one's shell.
        providerSockets = providerSocketDirectory(workspace, fixtureRuntime?.runtime ?? null);
        if (providerSockets !== null) providerDirectories.push(providerSockets);
        if (fixtureRuntime !== null) providerDirectories.push(fixtureRuntime.holder);
        runtimeEnv = {
          NX_NATIVE_FILE_CACHE_DIRECTORY: join(workspace, '.nx', 'native-file-cache'),
          ...(fixtureRuntime === null ? {} : { DEVENV_RUNTIME: fixtureRuntime.runtime }),
        };
        ownEnv = providerSockets === null ? { ...runtimeEnv } : { ...runtimeEnv, NX_SOCKET_DIR: providerSockets };
        caller = join(root, 'caller');
        await mkdir(caller);
      } catch (error) {
        failedPhase ??= { name: 'beforeAll fixture setup', error };
        throw error;
      }
    });

    afterAll(async () => {
      let retireFailure: { readonly error: unknown } | null = null;
      try {
        if (fixture !== undefined) {
          await fixture.retire();
        }
      } catch (error) {
        retireFailure = { error };
      } finally {
        // Only the directories this test made: the caller's, and the one the provider bound for this workspace.
        for (const directory of [...(socketDir === '' ? [] : [socketDir]), ...providerDirectories]) {
          await rm(directory, { recursive: true, force: true });
        }
      }
      if (retireFailure !== null) {
        if (failedPhase !== null) {
          throw new AggregateError(
            [failedPhase.error, retireFailure.error],
            `fixture ${root} failed in "${failedPhase.name}", and so did its retirement`,
          );
        }
        throw retireFailure.error;
      }
      // The fixture retires on every exit path of its body, a throwing one
      // included: once it has, its root is gone. What of this process's tree
      // still runs is named only to explain a failure.
      if (failedPhase === null) {
        expect(root === '' || !existsSync(root)).toBe(true);
      } else {
        const left = root === '' ? null : await descendantsDiagnostic(`the fixture ${root}`);
        if (left !== null) {
          // A cause, not an AggregateError: the test harness prints an aggregate's
          // inner errors without its message.
          throw new Error(`${left} after "${failedPhase.name}" failed`, { cause: failedPhase.error });
        }
      }
    });

    it('builds and caches the workspace with daemonless Nx', async () => {
      await runPhase('daemonless build', async () => {
        // Real-process boundary: built by daemonless Nx, as CI or a restarted daemon leaves a tree:
        // cached and on disk, recorded by no daemon.
        // Its plugin workers bind sockets too: Nx's default root is not admitted in a sandbox.
        const built = await run(
          'node',
          nxEntry(workspace),
          workspace,
          ['run-many', '-t', 'build', '-p', 'app', '--outputStyle=static-failures-only'],
          { NX_DAEMON: 'false', NX_WORKSPACE_ROOT_PATH: workspace, NX_SOCKET_DIR: fixtureSocketDir },
        );
        expect(built.code, built.stdout + built.stderr).toBe(0);
        expect(await readFile(builds, 'utf-8')).toBe('lib\n');
      });
    });

    it('replays daemonless outputs from an external shell and binds the daemon in the provider socket directory', async () => {
      await runPhase('external shell replay and daemon socket', async () => {
        // Real-process boundary: entered from outside the root by a shell set up for another
        // workspace, as a managed devenv's is: its socket directory belongs to
        // that workspace's daemon, and a second daemon listening there would
        // take the socket from it.
        const hit = await run(
          'bun',
          binEntry,
          caller,
          ['app:build', '--workspace-root', workspace, '--', join(workspace, 'report')],
          { NX_DAEMON: 'true', NX_USE_LOCAL: 'true', ...runtimeEnv, NX_SOCKET_DIR: socketDir },
        );
        expect(hit.code, hit.stdout + hit.stderr).toBe(0);
        expect(hit.stderr).toBe('');
        expect(hit.stdout.split('\n')[0], hit.stdout).toBe(MARKER);
        expect(await readFile(builds, 'utf-8')).toBe('lib\n');
        expect(await readdir(socketDir)).toEqual([]);
        const record = await readFile(join(workspace, '.nx', 'workspace-data', 'd', 'server-process.json'), 'utf-8');
        expect(record).not.toContain(socketDir);
        // The daemon it started binds in the directory the provider named, not the caller's nor Nx's default.
        const daemon = typia.json.assertParse<DaemonProcessJson>(record);
        if (providerSockets !== null) {
          expect(daemon.socketPath.startsWith(`${providerSockets}/`), record).toBe(true);
        }
      });
    });

    it('binds plugin workers in the provider socket directory under Bun', async () => {
      await runPhase('plugin worker sockets', async () => {
        // Real-process boundary: every plugin worker the call starts binds where the provider's Nx binds, never in
        // the caller's directory: a socket there is a second Nx listening in another workspace's namespace. The call
        // loads the provider's plugins in its own process for the task hooks, and under Bun an assignment to
        // `process.env` does not reach the C environment Nx's native socket resolver reads. A Bun caller records the
        // socket each plugin worker is spawned with (Nx passes it as the argument after the worker script).
        const workerSocketsEntry = join(root, 'plugin-worker-sockets.ts');
        await writeFile(
          workerSocketsEntry,
          `
import { createRequire } from 'node:module';
import { ensureBuilt } from ${JSON.stringify(join(packageRoot, 'dist', 'ensure-built.js'))};
const workspace = process.argv[2];
// Loading any Nx here would bind this process to the caller's root before the call binds the provider's.
const childProcess = createRequire(import.meta.url)('node:child_process');
const spawn = childProcess.spawn;
const bound = [];
childProcess.spawn = (command, args, options) => {
  const worker = Array.isArray(args) ? args.findIndex((arg) => arg.endsWith('/plugin-worker.js')) : -1;
  if (worker !== -1) bound.push(args[worker + 1]);
  return spawn(command, args, options);
};
const result = await ensureBuilt({ target: 'app:build', cwd: workspace });
console.log(JSON.stringify({ result, bound }));
`,
        );
        const workerSockets = await run('bun', workerSocketsEntry, caller, [workspace], {
          NX_DAEMON: 'true',
          NX_USE_LOCAL: 'true',
          ...runtimeEnv,
          NX_SOCKET_DIR: socketDir,
        });
        expect(workerSockets.code, workerSockets.stdout + workerSockets.stderr).toBe(0);
        const { result: workerSocketsResult, bound } = typia.json.assertParse<{
          result: import('./ensure-built.js').EnsureBuiltResult;
          bound: string[];
        }>(workerSockets.stdout);
        expect(workerSocketsResult).toEqual({ disposition: 'hit' });
        expect(bound.length, 'plugin workers the call started in its own process').toBeGreaterThan(0);
        for (const path of bound) {
          expect(path.startsWith(`${socketDir}/`), `a plugin worker bound ${path} in the caller's ${socketDir}`).toBe(
            false,
          );
          if (providerSockets !== null) {
            expect(path.startsWith(`${providerSockets}/`), `plugin worker socket ${path}`).toBe(true);
          }
        }
      });
    });

    it('stays silent through the built Node wrapper once the daemon records outputs', async () => {
      await runPhase('built Node wrapper hit', async () => {
        // Real-process boundary: that hit re-armed the daemon's records. The emitted wrapper, under
        // Node and with nothing to exec, is as silent.
        const again = await run('node', builtBinEntry, workspace, ['app:build'], {
          NX_DAEMON: 'true',
          NX_USE_LOCAL: 'true',
          ...ownEnv,
        });
        expect(again).toEqual({ code: 0, signal: null, stdout: '', stderr: '' });
        expect(await readFile(builds, 'utf-8')).toBe('lib\n');
      });
    });

    it('revokes a stale graph generation race via node stamps and reconciles to a hit', async () => {
      await runPhase('graph generation race', async () => {
        // Real-process boundary: an awaited daemon graph can see B while both disk snapshots see
        // A. Node stamps revoke that generation; the fresh daemon file table
        // supplies the A reconciliation instead of an empty A-to-A diff.
        const generationRaceEntry = join(root, 'graph-generation-race.ts');
        await writeFile(
          generationRaceEntry,
          `
import { createRequire } from 'node:module';
import { readFile, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { ensureBuilt } from ${JSON.stringify(join(packageRoot, 'dist', 'ensure-built.js'))};
const source = join(process.cwd(), 'packages/lib/source.txt');
const text = await readFile(source, 'utf8');
await ensureBuilt({ target: 'app:build', cwd: process.cwd() });
const requireNx = createRequire(process.cwd() + '/package.json');
const { workspaceDataDirectoryForWorkspace } = requireNx('nx/src/utils/cache-directory');
await rm(join(workspaceDataDirectoryForWorkspace(process.cwd()), 'ensure-built-graph.json'), { force: true });
const { daemonClient } = createRequire(process.cwd() + '/package.json')('nx/src/daemon/client/client');
const request = daemonClient.getProjectGraphAndSourceMaps.bind(daemonClient);
let requests = 0;
daemonClient.getProjectGraphAndSourceMaps = async () => {
  requests += 1;
  const result = await request();
  if (requests !== 1) return result;
  await writeFile(source, 'transient graph input');
  await daemonClient.updateWorkspaceContext([], ['packages/lib/source.txt'], []);
  const next = await request();
  await writeFile(source, text);
  return next;
};
const result = await ensureBuilt({ target: 'app:build', cwd: process.cwd() });
console.log(JSON.stringify({ result, requests }));
`,
        );
        const generationRace = await run('bun', generationRaceEntry, workspace, [], {
          NX_DAEMON: 'true',
          NX_USE_LOCAL: 'true',
          NX_WORKSPACE_ROOT_PATH: workspace,
          ...ownEnv,
        });
        expect(generationRace.code, generationRace.stdout + generationRace.stderr).toBe(0);
        const generations = typia.json.assertParse<{
          result: import('./ensure-built.js').EnsureBuiltResult;
          requests: number;
        }>(generationRace.stdout);
        expect(generations.result).toEqual({ disposition: 'hit' });
        expect(generations.requests).toBeGreaterThanOrEqual(2);
        expect(generationRace.stderr).toBe('');
        expect(await readFile(builds, 'utf-8')).toBe('lib\n');
      });
    });

    it('establishes and reuses an authoritative graph witness with zero daemon graph requests on reuse', async () => {
      await runPhase('graph witness reuse smoke', async () => {
        // Real-process boundary: the one daemon reuse smoke proving a published graph witness serves the next
        // ensureBuilt call with 0 getProjectGraphAndSourceMaps RPCs. All invalidation decisions live in
        // ensure-built-witness.test.ts.
        const reuseEntry = join(root, 'graph-reuse.ts');
        const resultsPath = join(root, 'graph-checks-workspace.json');
        await writeFile(
          reuseEntry,
          `
import { existsSync } from 'node:fs';
import { createRequire } from 'node:module';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { ensureBuilt } from ${JSON.stringify(join(packageRoot, 'dist', 'ensure-built.js'))};
const outputPath = process.argv[2];
const requireNx = createRequire(process.cwd() + '/package.json');
const { daemonClient } = requireNx('nx/src/daemon/client/client');
const { workspaceDataDirectoryForWorkspace } = requireNx('nx/src/utils/cache-directory');
const witness = join(workspaceDataDirectoryForWorkspace(process.cwd()), 'ensure-built-graph.json');
const request = daemonClient.getProjectGraphAndSourceMaps.bind(daemonClient);
let requests = 0;
daemonClient.getProjectGraphAndSourceMaps = async () => {
  requests += 1;
  return request();
};
const results = [];
async function check(label) {
  const before = requests;
  const result = await ensureBuilt({ target: 'app:build', cwd: process.cwd() });
  results.push({ label, requests: requests - before, disposition: result.disposition, witnessExists: existsSync(witness) });
}
await check('establish');
await check('reuse');
await writeFile(outputPath, JSON.stringify(results));
`,
        );
        const reused = await run('bun', reuseEntry, workspace, [resultsPath], {
          NX_DAEMON: 'true',
          NX_USE_LOCAL: 'true',
          NX_WORKSPACE_ROOT_PATH: workspace,
          ...ownEnv,
        });
        expect(reused.code, reused.stdout + reused.stderr).toBe(0);
        const graphChecks = typia.json.assertParse<
          { label: string; requests: number; disposition: string; witnessExists: boolean }[]
        >(await readFile(resultsPath, 'utf8'));
        expect(graphChecks.find(({ label }) => label === 'establish')).toMatchObject({
          label: 'establish',
          disposition: 'hit',
          witnessExists: true,
        });
        expect(graphChecks.find(({ label }) => label === 'reuse')).toEqual({
          label: 'reuse',
          requests: 0,
          disposition: 'hit',
          witnessExists: true,
        });
        expect(await readFile(builds, 'utf-8')).toBe('lib\n');
      });
    });

    it('refreshes a stale file snapshot on an unrelated edit without rebuilding', async () => {
      await runPhase('unrelated edit freshness race', async () => {
        // Real-process boundary: coordinate a real write after the real daemon returned its file
        // table. The response is not substituted: this makes the
        // graph→snapshot race deterministic without relying on FSEvents.
        raceEntry = join(root, 'freshness-race.ts');
        await writeFile(
          raceEntry,
          `
import { createRequire } from 'node:module';
import { writeFile } from 'node:fs/promises';
import { ensureBuilt } from ${JSON.stringify(join(packageRoot, 'dist', 'ensure-built.js'))};
const { daemonClient } = createRequire(process.cwd() + '/package.json')('nx/src/daemon/client/client');
const readFiles = daemonClient.getWorkspaceContextFileData.bind(daemonClient);
daemonClient.getWorkspaceContextFileData = async () => {
  const files = await readFiles();
  await writeFile(process.argv[2], process.argv[3]);
  return files;
};
console.log(JSON.stringify(await ensureBuilt({ target: 'app:build', cwd: process.cwd() })));
`,
        );
        const refreshed = await run(
          'bun',
          raceEntry,
          workspace,
          [join(workspace, 'README.md'), 'an unrelated edit\n'],
          { NX_DAEMON: 'true', NX_USE_LOCAL: 'true', NX_WORKSPACE_ROOT_PATH: workspace, ...ownEnv },
        );
        expect(refreshed.code, refreshed.stdout + refreshed.stderr).toBe(0);
        expect(refreshed.stdout.trim()).toBe(JSON.stringify({ disposition: 'hit' }));
        expect(refreshed.stderr).toBe('');
        expect(await readFile(builds, 'utf-8')).toBe('lib\n');
      });
    });

    it('misses and rebuilds when a declared input changes across the graph-to-snapshot boundary', async () => {
      await runPhase('declared input freshness race', async () => {
        // Real-process boundary (STRICT-BY): the same boundary moving an actual declared input must
        // miss, run its producer, and rebuild the dependent artifact.
        const changed = await run(
          'bun',
          raceEntry,
          workspace,
          [join(workspace, 'packages', 'lib', 'source.txt'), 'changed\n'],
          { NX_DAEMON: 'true', NX_USE_LOCAL: 'true', NX_WORKSPACE_ROOT_PATH: workspace, ...ownEnv },
        );
        expect(changed.code, changed.stdout + changed.stderr).toBe(0);
        expect(changed.stdout).toContain('"disposition":"built"');
        expect(await readFile(builds, 'utf-8')).toBe('lib\nchanged\n');
        expect(await readFile(join(workspace, 'packages', 'app', 'dist', 'marker.txt'), 'utf-8')).toBe(
          'built\nchanged\n',
        );
      });
    });

    it('supplies the transitive source and its hash before consuming the same cache hit', async () => {
      await runPhase('prepared inputs and unchanged build cache', async () => {
        const entry = join(root, 'prepared-inputs.mjs');
        await writeFile(
          entry,
          `
import { createRequire } from 'node:module';
import { ensureBuilt, ensureBuiltWithInputs } from ${JSON.stringify(join(packageRoot, 'dist', 'ensure-built.js'))};
const require = createRequire(process.cwd() + '/package.json');
const { hashFile } = require('nx/src/native');
const target = { target: 'app:build', cwd: process.cwd() };
const source = 'packages/lib/source.txt';
const prime = await ensureBuilt(target);
if (prime.disposition === 'failed') throw new Error('could not prime the fixture cache');
const defer = await ensureBuiltWithInputs(target, 'lib:build', ({ files, plans }) => {
  if (!plans['lib:build']?.files.includes(source) || !plans['app:build']) throw new Error('missing transitive plan');
  if (files.find(({ file }) => file === source)?.hash !== hashFile(source)) throw new Error('wrong source basis');
  return false;
});
const build = await ensureBuiltWithInputs(target, undefined, () => true);
console.log(JSON.stringify([defer.disposition, build.disposition]));
`,
        );
        const observed = await run('node', entry, workspace, [], {
          NX_DAEMON: 'true',
          NX_USE_LOCAL: 'true',
          NX_WORKSPACE_ROOT_PATH: workspace,
          NX_SOCKET_DIR: fixtureSocketDir,
        });
        expect(observed.code, observed.stdout + observed.stderr).toBe(0);
        expect(observed.stdout.trim()).toBe('["deferred","hit"]');
        const producerRuns = (await readFile(builds, 'utf-8')).trim().split('\n');
        expect(producerRuns.at(-1)).toBe(
          (await readFile(join(workspace, 'packages', 'lib', 'source.txt'), 'utf-8')).trim(),
        );
      });
    });
  });
});
