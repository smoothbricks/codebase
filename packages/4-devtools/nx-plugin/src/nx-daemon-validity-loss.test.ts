import { expect, it } from 'bun:test';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { chmodSync, existsSync } from 'node:fs';
import { mkdir, rm, symlink, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { dirname, join } from 'node:path';
import { guardEvent } from './__tests__/counted-cargo.js';
import { fixtureNxEnv, withNxFixture } from './__tests__/fixture-nx-env.js';
import {
  daemonClient,
  FIXTURE_WORKSPACE,
  fixtureWorkspace,
  installedManifest,
  linkedPluginCheckout,
  listenInProcess,
  nx,
  nxEntry,
  pluginInference,
  projectGraph,
  RECONNECT_WINDOW_MS,
  recordPath,
  repositoryRoot,
  restarted,
  startDaemon,
  startKeptDaemon,
} from './__tests__/nx-daemon-validity.js';
import { awaitExit, daemonStoppedForWatcher } from './testing.js';

/**
 * A fixture-only hold on daemon boot, before a daemon claims the workspace, set by
 * TEST_DAEMON_SUCCESSOR_BOOT_DELAY_MS: the first client-started daemon boots at once, every later one (a successor it
 * spawns itself) waits that long, and a kept daemon waits five seconds more. It orders a successor's claim against the
 * test's next daemon by construction, so a handoff that races them fails every time instead of under load. Unset, it
 * adds nothing to the environment.
 */
async function daemonBootDelay(root: string): Promise<Record<string, string>> {
  const delayMs = process.env.TEST_DAEMON_SUCCESSOR_BOOT_DELAY_MS;
  if (delayMs === undefined || delayMs === '') return {};
  const preload = join(root, 'daemon-boot-delay.cjs');
  await writeFile(
    preload,
    `const { existsSync, writeFileSync } = require('node:fs');
if ((process.argv[1] ?? '').endsWith('/daemon/server/start.js')) {
  const kept = process.argv.includes('--kept');
  const mark = process.env.TEST_DAEMON_BOOT_MARK;
  const first = !kept && !existsSync(mark);
  if (first) writeFileSync(mark, String(process.pid));
  const successorMs = Number(process.env.TEST_DAEMON_SUCCESSOR_BOOT_DELAY_MS);
  const ms = kept ? successorMs + 5000 : first ? 0 : successorMs;
  if (ms > 0) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}
`,
  );
  return {
    TEST_DAEMON_SUCCESSOR_BOOT_DELAY_MS: delayMs,
    TEST_DAEMON_BOOT_MARK: join(root, 'daemon-boot-mark'),
    BUN_OPTIONS: `--preload ${preload}`,
    NODE_OPTIONS: `--require ${preload}`,
  };
}
/**
 * The code that computed a run's project graph is the code its tasks were planned and keyed by. A plugin linked from
 * another checkout that changes under the run (a land there rebuilds it mid-gate) leaves the run's remaining requests
 * no daemon that computes that graph: a successor loads the new plugin, and so would the client's own process. The run
 * fails at once, naming the change, from a daemon that restarts itself and from a kept one whose keeper is not running.
 */
it('fails a run at once, naming LINKED_PLUGIN_CHANGED, when its linked plugin changes under it, on a restarting daemon and on a kept one', async () => {
  await withNxFixture(
    'nx-daemon-validity-plugin-run-',
    async ({ root, socketDirectory, workspace }) => {
      const linked = await linkedPluginCheckout(root, 'checkout');
      await fixtureWorkspace(workspace, join(repositoryRoot, 'node_modules', 'nx'));
      await symlink(linked.plugin, join(workspace, 'node_modules', 'linked-plugin'), 'dir');
      await writeFile(join(workspace, 'nx.json'), JSON.stringify({ plugins: ['linked-plugin'] }));
      await mkdir(join(workspace, 'q'));
      await writeFile(
        join(workspace, 'q', 'project.json'),
        JSON.stringify({
          name: 'q',
          implicitDependencies: ['p'],
          targets: {
            build: {
              command: 'mkdir -p q/dist && echo q > q/dist/q.txt',
              outputs: ['{projectRoot}/dist/'],
              dependsOn: ['^build'],
              cache: true,
            },
          },
        }),
      );
      const env = { ...fixtureNxEnv(workspace, socketDirectory), ...(await daemonBootDelay(root)) };
      // Set once a run's first request lost its watcher probe, which stops the daemon before the plugin changes
      // (specs/cowshed/16_build_volumes.md, "A daemon answers from the files as they are"): the run went on daemonless,
      // no daemon is left to judge the change, and the test ends there.
      let stoppedForProbe = false;
      // `p:build` rebuilds the linked plugin with other bytes. Each step's bytes differ, so its command does, and the
      // task misses the cache. The run's next daemon request, recording p's outputs or hashing q, finds the change.
      const failsNamingTheChange = async (title: string, version: string, client: Record<string, string>) => {
        const rebuilt = join(root, `inference-${version}.js`);
        await writeFile(rebuilt, pluginInference(version));
        await writeFile(
          join(workspace, 'p', 'project.json'),
          JSON.stringify({ name: 'p', targets: { build: { command: `cp ${rebuilt} ${linked.entry}`, cache: true } } }),
        );
        await rm(join(workspace, 'q', 'dist'), { recursive: true, force: true });
        // Half the client's wait for a successor: a run that waits for one at all overruns it.
        const run = spawnSync('bun', [nxEntry, 'run-many', '-t', 'build', '--outputStyle=static'], {
          cwd: workspace,
          env: { ...env, ...client, NX_DAEMON: 'true' },
          encoding: 'utf8',
          timeout: RECONNECT_WINDOW_MS / 2,
        });
        const printed = `${run.stdout}${run.stderr}`;
        expect(run.signal, `${title}: still running after ${RECONNECT_WINDOW_MS / 2} ms:\n${printed}`).toBeNull();
        if ((await daemonStoppedForWatcher({ command: printed })) !== undefined) {
          stoppedForProbe = true;
          throw new Error(`${title}: the daemon stopped for the run's lost watcher probe before the plugin changed`);
        }
        // The premise: the daemon served the run until the change. A daemon that stopped before it for another reason
        // leaves a daemonless run, which nothing here guards.
        expect(printed, `${title}: the run went on without the daemon before the change`).not.toContain(
          'Continuing without the daemon',
        );
        expect(run.status, `${title}: the run succeeded across a plugin change:\n${printed}`).not.toBe(0);
        expect(printed, `${title}: the failure does not name the change`).toMatch(
          /The Nx daemon \(pid \d+\) stopped: LINKED_PLUGIN_CHANGED \(linked plugin file \S+index\.js changed\)/,
        );
        expect(existsSync(join(workspace, 'q', 'dist', 'q.txt')), `${title}: q:build ran:\n${printed}`).toBe(false);
      };
      // A daemon a client started restarts itself, and a host shell's client (no NX_DAEMON_START) could resume on it.
      // It spawns its successor itself, so the phase ends with that successor serving: the kept phase starts once it
      // has been stopped and has exited, or it would find the workspace still served and exit unrecorded.
      try {
        const restarting = await startDaemon(workspace, env);
        const successor = await restarted(workspace, restarting, 'its linked plugin changing', () =>
          failsNamingTheChange('a self-restarting daemon under a host client', 'two', {}),
        );
        nx(workspace, env, 'daemon', '--stop');
        await awaitExit([successor.entry], `the restarted daemon ${successor.record.processId} before the kept phase`);
        // A kept daemon stops for its keeper to start the successor; the client is a cowshed job's.
        const kept = await startKeptDaemon(workspace, env);
        try {
          await failsNamingTheChange('a kept daemon under a job client', 'three', { NX_DAEMON_START: 'never' });
          await guardEvent(kept.exited, 'the kept daemon to exit after its linked plugin changed', kept.log);
          expect(kept.log(), 'the kept daemon stopped for another reason').toContain(
            'Daemon outdated: LINKED_PLUGIN_CHANGED',
          );
        } finally {
          await kept.stop();
        }
      } catch (error) {
        if (stoppedForProbe) return;
        throw error;
      }
    },
    FIXTURE_WORKSPACE,
  );
});

/**
 * A client of the installed daemon client that asks three times, one request after the other, and says how each ended.
 * Which request the stop meets first (a write that fails with EPIPE, or one sent before the client saw the close) is a
 * race; the request after the failed reconnect is the one pid 23683 waited on for good.
 */
const ASK_THRICE = `
const { writeSync } = require('node:fs');
const { daemonClient } = require(process.env.NX_DAEMON_CLIENT);
const say = (...fields) => writeSync(1, fields.join('\\t') + '\\n');
const ask = (what) =>
  daemonClient.glob(['*.json'], []).then(
    () => say('asked', what, 'answered'),
    (error) => say('asked', what, 'failed', String(error?.message ?? error).split('\\n')[0]),
  );
ask(1).then(() => ask(2)).then(() => ask(3)).then(() => process.exit(0));
`;

/**
 * Stands in for a daemon stopped under the client's first request: it ends that request's connection and closes its
 * socket. What binds the path next refuses the client (EACCES), which ends the client's wait for a successor at once
 * rather than after its 60 s. The record names this test process; `close` removes it, because the fixture's retirement
 * stops the daemon a record names.
 */
async function lostDaemon(
  workspace: string,
  socketDirectory: string,
): Promise<{ readonly refused: Promise<void>; close(): Promise<void> }> {
  // Where the fixture's own daemon would bind: the job profile admits Unix sockets by literal path.
  const socketPath = join(socketDirectory, 'd.sock');
  // Owner-only, as Nx makes its own leaf: Nx 24.0.6 dials a recorded socket only in a private directory (#37660).
  await mkdir(socketDirectory, { recursive: true, mode: 0o700 });
  const listening = Promise.withResolvers<void>();
  const refused = Promise.withResolvers<void>();
  const refusing = createServer().once('error', refused.reject);
  const daemon = createServer((socket) => {
    socket.once('data', () => {
      daemon.close();
      socket.destroy();
      refusing.listen(socketPath, () => {
        chmodSync(socketPath, 0o000);
        refused.resolve();
      });
    });
  }).once('error', listening.reject);
  daemon.listen(socketPath, listening.resolve);
  await listening.promise;
  await mkdir(dirname(recordPath(workspace)), { recursive: true });
  const { version } = await installedManifest();
  await writeFile(recordPath(workspace), JSON.stringify({ processId: process.pid, socketPath, nxVersion: version }));
  return {
    refused: refused.promise,
    async close() {
      await rm(recordPath(workspace), { force: true });
      refusing.close();
      daemon.close();
    },
  };
}

/** Runs `script` under the installed Nx as a host client of the fixture's daemon, and answers its exit code and output. */
async function hostClient(
  script: string,
  what: string,
  workspace: string,
  socketDirectory: string,
): Promise<{ readonly code: number | null; readonly printed: string }> {
  const client = spawn('node', ['-e', script], {
    cwd: workspace,
    env: {
      ...fixtureNxEnv(workspace, socketDirectory),
      NX_DAEMON: 'true',
      NX_DAEMON_CLIENT: daemonClient,
      NX_PROJECT_GRAPH: projectGraph,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let printed = '';
  const append = (text: string): void => {
    printed += text;
  };
  client.stdout.setEncoding('utf8').on('data', append);
  client.stderr.setEncoding('utf8').on('data', append);
  const [code] = await guardEvent(once(client, 'exit'), what, () => printed);
  return { code, printed };
}

/** The fields of each line `printed` starts with `tag` and a tab, after the tag. */
function said(printed: string, tag: string): string[][] {
  return printed
    .split('\n')
    .filter((line) => line.startsWith(`${tag}\t`))
    .map((line) => line.split('\t').slice(1));
}

/**
 * pid 23683, a consumer's land gate (2026-10-25): its daemon was stopped (SIGTERM) under a request, and nothing started
 * a successor. The request failed once the client's wait for one ran out, but the client stayed connecting, so every
 * later request waited for a reconnect that had already failed, and the run sat for hours with no task running.
 */
it('fails every later request at once once the daemon is lost under a request and no successor answers', async () => {
  await withNxFixture(
    'nx-daemon-validity-lost-',
    async ({ socketDirectory, workspace }) => {
      await fixtureWorkspace(workspace);
      const lost = await lostDaemon(workspace, socketDirectory);
      try {
        const [{ code, printed }] = await Promise.all([
          hostClient(ASK_THRICE, 'the client that asks three times to exit', workspace, socketDirectory),
          guardEvent(lost.refused, 'the refusing successor to bind', () => ''),
        ]);
        const answers = said(printed, 'asked');
        expect(
          answers.map(([request, outcome]) => `${request} ${outcome}`),
          printed,
        ).toEqual(['1 failed', '2 failed', '3 failed']);
        expect(answers[2]?.[2], printed).toBe('Daemon process terminated and closed the connection');
        expect(code, printed).toBe(0);
      } finally {
        await lost.close();
      }
    },
    FIXTURE_WORKSPACE,
  );
});

/** A host client that asks for the project graph once and says how the request ended. */
const GRAPH_ONCE = `
const { writeSync } = require('node:fs');
const { createProjectGraphAsync } = require(process.env.NX_PROJECT_GRAPH);
createProjectGraphAsync({ exitOnError: false }).then(
  () => writeSync(1, 'graph\\tanswered\\n'),
  (error) => writeSync(1, 'graph\\tfailed\\t' + String(error?.message ?? error).split('\\n')[0] + '\\n'),
).then(() => process.exit(0));
`;

/** A host client that says whether it would use the daemon. */
const ENABLED = `
const { writeSync } = require('node:fs');
const { daemonClient } = require(process.env.NX_DAEMON_CLIENT);
writeSync(1, 'enabled\\t' + daemonClient.enabled() + '\\n');
process.exit(0);
`;

//#region smoo/cowshed!n/lost-daemon-never-disabled
/**
 * 2026-12-10: a land stopped its target checkout's daemon under a host client's project-graph request. The client's
 * write failed with EPIPE, Nx tagged that loss an internal daemon error and wrote its workspace `disabled` marker, and
 * every later client of the checkout ran without a daemon until `nx reset`. A consumer's dev session, whose build-input
 * watch needs a daemon, refused to watch from then on, while a daemon started by hand ran beside it. The stop belongs to
 * whoever stopped the daemon, not to the workspace: the command continues without a daemon, and the next client uses one.
 */
it('leaves the next client its daemon once a daemon is lost under a project-graph request', async () => {
  await withNxFixture(
    'nx-daemon-validity-lost-graph-',
    async ({ socketDirectory, workspace }) => {
      await fixtureWorkspace(workspace);
      const lost = await lostDaemon(workspace, socketDirectory);
      try {
        const graph = await hostClient(
          GRAPH_ONCE,
          'the client asking for the graph to exit',
          workspace,
          socketDirectory,
        );
        expect(
          said(graph.printed, 'graph').map(([outcome]) => outcome),
          graph.printed,
        ).toEqual(['answered']);
        expect(graph.code, graph.printed).toBe(0);
        const next = await hostClient(ENABLED, 'the next client to exit', workspace, socketDirectory);
        expect(said(next.printed, 'enabled'), `${graph.printed}\n${next.printed}`).toEqual([['true']]);
      } finally {
        await lost.close();
      }
    },
    FIXTURE_WORKSPACE,
  );
});
//#endregion smoo/cowshed!n/lost-daemon-never-disabled

/** A client of the installed daemon client that asks once and says how the request ended. */
const ASK_ONCE = `
const { writeSync } = require('node:fs');
const { daemonClient } = require(process.env.NX_DAEMON_CLIENT);
daemonClient.glob(['*.json'], []).then(
  () => writeSync(1, 'asked\\tanswered\\n'),
  (error) => writeSync(1, 'asked\\tfailed\\t' + String(error?.message ?? error).split('\\n')[0] + '\\n'),
).then(() => process.exit(0));
`;

/**
 * A client that sent its request to a socket whose daemon is gone (2026-10-25: a client waited at no CPU for a daemon
 * whose process no longer existed). Something else still holds the socket and accepts, and nothing answers. The
 * request fails once the client sees that the pid its record names is not running, naming that pid and the socket,
 * instead of waiting out the 20-minute keep-alive.
 */
it('fails a request naming the pid and socket when the recorded daemon is gone and its socket still accepts', async () => {
  await withNxFixture(
    'nx-daemon-validity-gone-',
    async ({ socketDirectory, workspace }) => {
      await fixtureWorkspace(workspace);
      const socketPath = join(socketDirectory, 'd.sock');
      // Owner-only, as Nx makes its own leaf: Nx 24.0.6 dials a recorded socket only in a private directory (#37660).
      await mkdir(socketDirectory, { recursive: true, mode: 0o700 });
      // The listener a surviving process kept: it takes every connection and never answers.
      const closeLeftover = await listenInProcess(socketPath);
      // The daemon the record names: a process that has ended.
      const ended = spawn('node', ['-e', ''], { stdio: 'ignore' });
      const gonePid = ended.pid;
      if (gonePid === undefined) throw new Error('could not start the process the record names');
      await guardEvent(once(ended, 'exit'), `the recorded daemon ${gonePid} to end`, () => '');
      await mkdir(dirname(recordPath(workspace)), { recursive: true });
      const { version } = await installedManifest();
      await writeFile(recordPath(workspace), JSON.stringify({ processId: gonePid, socketPath, nxVersion: version }));
      try {
        const client = spawn('node', ['-e', ASK_ONCE], {
          cwd: workspace,
          env: { ...fixtureNxEnv(workspace, socketDirectory), NX_DAEMON: 'true', NX_DAEMON_CLIENT: daemonClient },
          stdio: ['ignore', 'pipe', 'pipe'],
        });
        let printed = '';
        const append = (text: string): void => {
          printed += text;
        };
        client.stdout.setEncoding('utf8').on('data', append);
        client.stderr.setEncoding('utf8').on('data', append);
        const [code] = await guardEvent(
          once(client, 'exit'),
          'the client asking the gone daemon to exit',
          () => printed,
        );
        const asked = printed.split('\n').find((line) => line.startsWith('asked\t'));
        expect(asked, printed).toBe(
          `asked\tfailed\tNx daemon process ${gonePid} is not running, but its socket ${socketPath} took this client's GLOB request: nothing will answer it.`,
        );
        expect(code, printed).toBe(0);
      } finally {
        // The record names a pid nothing holds; the fixture's retirement must not signal a reuse of it.
        await rm(recordPath(workspace), { force: true });
        await closeLeftover();
      }
    },
    FIXTURE_WORKSPACE,
  );
});
