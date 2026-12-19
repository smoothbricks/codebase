import { expect, it } from 'bun:test';
import { type ChildProcess, execFileSync, spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { chmodSync, existsSync } from 'node:fs';
import { mkdir, mkdtemp, readdir, readFile, rename, rm, symlink, unlink, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { createConnection, createServer, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as sleep } from 'node:timers/promises';
import { sendMessage } from 'nx/src/daemon/socket-utils.js';
import { consumeMessagesFromSocket, parseMessage } from 'nx/src/utils/consume-messages-from-socket.js';
import typia from 'typia';
import { guardEvent } from './__tests__/counted-cargo.js';
import { DAEMON_GLOB_PLUGIN, fixtureNxEnv, withNxFixture } from './__tests__/fixture-nx-env.js';
import { whenFound } from './path-change.js';
import {
  awaitExit,
  daemonStoppedForWatcher,
  isRunning,
  type ProcessEntry,
  processesOf,
  processTree,
  terminate,
} from './testing.js';

/**
 * Guards the event-driven validity hunk of `patches/nx@24.1.1.patch` (upstream nrwl/nx#37113, fixing nrwl/nx#37112).
 * The installed daemon judged its root lockfiles and installed nx version on a 20 ms timer. These regressions preserve
 * the existing socket and process ownership guards while moving lockfile checks to applied watcher events, request
 * boundaries, and a 5 s safety poll for events the watcher ignores or drops.
 *
 * Each test runs a real daemon in a fixture workspace and asserts only what a client, a watcher, or the filesystem can
 * observe. Restarts are awaited on the record directory, and readiness on an actual PING answer, not a filesystem event.
 * The real-clock observation windows are the idle walk in the last test and the unchanged linked plugin's safety
 * interval.
 */

const repositoryRoot = join(import.meta.dir, '../../../..');
const nxEntry = join(repositoryRoot, 'node_modules', '.bin', 'nx');
const requireNx = createRequire(join(repositoryRoot, 'package.json'));
const daemonClient = requireNx.resolve('nx/src/daemon/client/client');
const projectGraph = requireNx.resolve('nx/src/project-graph/project-graph');
const daemonStart = requireNx.resolve('nx/src/daemon/server/start.js');
const daemonServer = join(dirname(daemonStart), 'server.js');

/** The root lockfiles the daemon validates. */
const LOCKFILES = ['package-lock.json', 'yarn.lock', 'pnpm-lock.yaml', 'bun.lockb', 'bun.lock'] as const;
/** The fixture's workspace directory under its root, so installed-package copies sit outside the workspace. */
const FIXTURE_WORKSPACE = 'workspace';
/** The idle observation window, longer than the 5 s safety poll so one poll would fall inside it. */
const OBSERVATION_MS = 6_000;
/** How long a client waits for its daemon's successor: `WAIT_FOR_SERVER_CONFIG` in `daemon/client/client.js`. */
const RECONNECT_WINDOW_MS = 60_000;
/** What the daemon logs once it has judged a full census of a linked plugin's published files. */
const LINKED_CENSUS = '[Server] linked plugin census';

interface DaemonRecord {
  readonly processId: number;
  readonly socketPath: string;
}

interface Daemon {
  readonly record: DaemonRecord;
  readonly entry: ProcessEntry;
}

interface Manifest {
  readonly version: string;
}

interface DaemonRequest {
  readonly type: 'PING' | 'REQUEST_PROJECT_GRAPH';
  readonly workspaceRoot: string;
}

/** A served answer, or the reason the daemon did not answer on this connection. */
type Answer =
  { readonly answered: true; readonly message: unknown } | { readonly answered: false; readonly reason: string };

interface RawClient {
  request(message: DaemonRequest, what: string): Promise<Answer>;
  close(): void;
}

interface Listener {
  readonly pid: number;
  stop(): Promise<void>;
}

interface Replacement {
  readonly workspace: string;
  /** The pid the record must stop naming; absent when no daemon has published a record yet. */
  readonly previous?: number;
  /** Runs once the directory watch is open. */
  readonly action?: () => Promise<void>;
  readonly what: string;
}

/** One line per event the watch client saw: its kind, then the tab-separated details. */
interface WatchEvent {
  readonly kind: string;
  readonly details: readonly string[];
}

const CLIENT = `
const { writeSync } = require('node:fs');
const { daemonClient } = require(process.env.NX_DAEMON_CLIENT);
const say = (...fields) => writeSync(1, fields.join('\\t') + '\\n');
// Nx rejects with plain objects as well as errors; their message is what tells.
const why = (error) => String(error?.message ?? error).replaceAll('\\n', ' ');
daemonClient
  .registerFileWatcher({ watchProjects: 'all', includeGlobalWorkspaceFiles: true }, (error, data) => {
    if (error === 'reconnecting' || error === 'closed') {
      say(error);
      process.exit(0);
    }
    if (error !== null) {
      say('error', why(error));
      process.exit(1);
    }
    say('changed', ...data.changedFiles.map(({ path }) => path));
  })
  .then(() => say('ready'), (error) => {
    say('error', why(error));
    process.exit(1);
  });
`;

/**
 * A process that stands in as a successor: it listens on the socket path it is given, and reports so on stdout. The
 * listening server keeps the process alive.
 */
const LISTENER = [
  "const { createServer } = require('node:net');",
  "createServer(() => {}).listen(process.argv[1], () => process.stdout.write('listening\\n'));",
].join('\n');

/**
 * Preloaded into the daemon. It records each call that reads a lockfile by name, the record file, or a socket, through
 * the fs functions the old 20 ms loop used. It writes with `writeSync` on a descriptor opened before it wraps anything.
 */
const PROBE = `
const fs = require('node:fs');
const path = require('node:path');
const locks = ${JSON.stringify(Object.fromEntries(LOCKFILES.map((name) => [name, true])))};
const sink = fs.openSync(process.env.NX_VALIDITY_LOG, 'a');
const write = (line) => fs.writeSync(sink, line + '\\n');
const classify = (file) => {
  if (typeof file !== 'string') return undefined;
  const name = path.basename(file);
  if (locks[name] === true) return 'lock';
  if (name === 'server-process.json') return 'record';
  if (name.endsWith('.sock')) return 'socket';
  return undefined;
};
write('attached');
for (const name of ['existsSync', 'statSync', 'lstatSync', 'readFileSync', 'openSync']) {
  const original = fs[name];
  fs[name] = function (file, ...rest) {
    const kind = classify(file);
    if (kind !== undefined) write(kind + ' ' + name + ' ' + file);
    return original.call(fs, file, ...rest);
  };
}
`;

function recordPath(workspace: string): string {
  return join(workspace, '.nx', 'workspace-data', 'd', 'server-process.json');
}

/** A missing path (ENOENT) or a socket nothing listens on (ECONNREFUSED): the record or the daemon is absent. */
function isAbsent(error: unknown): boolean {
  if (typeof error !== 'object' || error === null || !('code' in error)) return false;
  return error.code === 'ENOENT' || error.code === 'ECONNREFUSED';
}

function gone(reason: string): Answer {
  return { answered: false, reason };
}

function ping(workspace: string): DaemonRequest {
  return { type: 'PING', workspaceRoot: workspace };
}

async function daemonRecord(workspace: string): Promise<DaemonRecord | null> {
  let text: string;
  try {
    text = await readFile(recordPath(workspace), 'utf8');
  } catch (error) {
    if (isAbsent(error)) return null;
    throw error;
  }
  return typia.json.assertParse<DaemonRecord>(text);
}

async function recordedPid(workspace: string): Promise<number> {
  const record = await daemonRecord(workspace);
  if (record === null) throw new Error(`no daemon record at ${recordPath(workspace)}`);
  return record.processId;
}

async function installedManifest(): Promise<Manifest> {
  return typia.json.assertParse<Manifest>(
    await readFile(join(repositoryRoot, 'node_modules', 'nx', 'package.json'), 'utf8'),
  );
}

function nx(workspace: string, env: Record<string, string>, ...args: string[]): string {
  const result = spawnSync('bun', [nxEntry, ...args], { cwd: workspace, env, encoding: 'utf8' });
  expect(result.status, `nx ${args.join(' ')} failed:\n${result.stdout}\n${result.stderr}`).toBe(0);
  return result.stdout;
}

/** Runs the installed nx under Node, as a consumer's shell does: a daemon this client starts is a Node process. */
function nodeNx(workspace: string, env: Record<string, string>, ...args: string[]): string {
  const result = spawnSync('node', [nxEntry, ...args], { cwd: workspace, env, encoding: 'utf8' });
  expect(result.status, `node nx ${args.join(' ')} failed:\n${result.stdout}\n${result.stderr}`).toBe(0);
  return result.stdout;
}

/** A fixture-owned `node_modules`: every entry links to the repository's, except `nx`, which links to `nxPackage`. */
async function linkedModules(workspace: string, nxPackage: string): Promise<void> {
  const modules = join(workspace, 'node_modules');
  await mkdir(modules);
  for (const entry of await readdir(join(repositoryRoot, 'node_modules'))) {
    if (entry !== 'nx') await symlink(join(repositoryRoot, 'node_modules', entry), join(modules, entry), 'dir');
  }
  await symlink(nxPackage, join(modules, 'nx'), 'dir');
}

/** A fixture-owned copy of the installed `nx` package, with `version` in its manifest and the repository's `dist`. */
async function nxPackageCopy(directory: string, version: string): Promise<void> {
  await mkdir(directory);
  const manifest = await installedManifest();
  await writeFile(join(directory, 'package.json'), JSON.stringify({ ...manifest, version }));
  await symlink(join(repositoryRoot, 'node_modules', 'nx', 'dist'), join(directory, 'dist'), 'dir');
}

/** A project in the workspace; `node_modules` is the repository's, or a fixture-owned copy when `nxPackage` is given. */
async function fixtureWorkspace(workspace: string, nxPackage?: string): Promise<void> {
  if (nxPackage === undefined) {
    await symlink(join(repositoryRoot, 'node_modules'), join(workspace, 'node_modules'), 'dir');
  } else {
    await linkedModules(workspace, nxPackage);
  }
  await writeFile(join(workspace, 'nx.json'), '{}\n');
  await writeFile(join(workspace, 'package.json'), '{"name":"fixture","private":true}\n');
  await mkdir(join(workspace, 'p'));
  await writeFile(join(workspace, 'p', 'project.json'), '{"name":"p"}\n');
}

/** A linked plugin's entry: it infers nothing, and `version` alone sets its bytes. */
function pluginInference(version: string): string {
  return `// inference ${version}\nmodule.exports = { name: 'linked-plugin', createNodesV2: ['**/never.json', () => []] };\n`;
}

/** The fields of the JSON `nx show project` prints that the local-plugin walk reads: the target names alone. */
interface ShownProject {
  readonly targets: Record<string, { readonly executor?: string }>;
}

/** A local CJS plugin's entry: it appends one mark to `evals` as it loads, then infers its helper's target everywhere. */
function cjsLocalPlugin(name: string, helper: string, evals: string): string {
  return `const { appendFileSync } = require('node:fs');
const { join } = require('node:path');
appendFileSync(join(__dirname, '${evals}'), 'x');
const { target } = require('${helper}');
module.exports = {
  name: '${name}',
  createNodesV2: [
    '**/project.json',
    (configFiles) =>
      configFiles.map((file) => [
        file,
        { projects: { [file.slice(0, file.lastIndexOf('/'))]: { targets: { [target]: { command: 'true' } } } } },
      ]),
  ],
};
`;
}

/** A local CJS plugin's helper: `target` alone sets the target its plugin infers. */
function cjsLocalHelper(target: string): string {
  return `exports.target = ${JSON.stringify(target)};`;
}

/** The local ESM plugin's entry: it counts its load as the CJS one does, then reaches its helper lazily, through a
 * bridge, from an ignored directory — the lazy, transitive, ignored member of the walk, a module the ESM cache
 * cannot evict. */
const ESM_LOCAL_PLUGIN = `import { appendFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
appendFileSync(join(dirname(fileURLToPath(import.meta.url)), 'esm-evals.log'), 'x');
export const name = 'local-esm-plugin';
export const createNodesV2 = [
  '**/project.json',
  async (configFiles) => {
    const { target } = await import('./bridge.mjs');
    return configFiles.map((file) => [
      file,
      { projects: { [file.slice(0, file.lastIndexOf('/'))]: { targets: { [target]: { command: 'true' } } } } },
    ]);
  },
];
`;

/** The bridge the ESM entry imports lazily: the ignored helper enters the loaded closure through it, transitively. */
const ESM_BRIDGE = "export { target } from './ignored/esm-helper.mjs';";

/** The local ESM plugin's helper: `target` alone sets the target its plugin infers. */
function esmLocalHelper(target: string): string {
  return `export const target = ${JSON.stringify(target)};`;
}

interface LinkedPluginCheckout {
  readonly plugin: string;
  readonly entry: string;
  readonly lock: string;
  /** A file in the package that its `files` negates: npm does not publish it, so no change to it is the plugin's. */
  readonly unpublished: string;
}

/** A developer link's target: the plugin is a package of another checkout, which has its own lockfile and installs
 * the npm-packlist the daemon reads the package's published files with. */
async function linkedPluginCheckout(root: string, name: string): Promise<LinkedPluginCheckout> {
  const plugin = join(root, name, 'plugin');
  await mkdir(join(plugin, 'dist'), { recursive: true });
  await writeFile(join(root, name, 'bun.lock'), 'checkout lock one\n');
  await symlink(join(repositoryRoot, 'node_modules'), join(root, name, 'node_modules'), 'dir');
  await writeFile(
    join(plugin, 'package.json'),
    JSON.stringify({
      name: 'linked-plugin',
      version: '1.0.0',
      main: 'dist/index.js',
      files: ['dist', '!dist/**/*.test.js'],
    }),
  );
  await writeFile(join(plugin, 'dist', 'index.js'), pluginInference('one'));
  await writeFile(join(plugin, 'dist', 'index.test.js'), '// a test of the plugin, never published\n');
  return {
    plugin,
    entry: join(plugin, 'dist', 'index.js'),
    lock: join(root, name, 'bun.lock'),
    unpublished: join(plugin, 'dist', 'index.test.js'),
  };
}

async function processEntry(pid: number): Promise<ProcessEntry> {
  const [entry] = await processesOf([pid]);
  if (entry === undefined) throw new Error(`process ${pid} no longer exists`);
  return entry;
}

async function stopChild(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const exited = Promise.withResolvers<void>();
  child.once('exit', () => exited.resolve());
  if (child.pid !== undefined) terminate(child.pid);
  await exited.promise;
}

/** A raw IPC connection that stays open, so one client can send across a lockfile change. */
function openClient(socketPath: string): Promise<RawClient> {
  const socket = createConnection(socketPath);
  const opened = Promise.withResolvers<RawClient>();
  let waiting: ((answer: Answer) => void) | undefined;
  const settle = (answer: Answer): void => {
    const resolve = waiting;
    waiting = undefined;
    resolve?.(answer);
  };
  socket.on(
    'data',
    consumeMessagesFromSocket(
      (message) => settle({ answered: true, message: parseMessage(message) }),
      (error) => settle(gone(String(error))),
    ),
  );
  socket.once('error', (error) => settle(gone(error.message)));
  socket.once('close', () => settle(gone('the daemon closed the connection')));
  socket.once('connect', () =>
    opened.resolve({
      request(message, what) {
        if (socket.destroyed) return Promise.resolve(gone('the connection was already closed'));
        const answer = Promise.withResolvers<Answer>();
        waiting = answer.resolve;
        sendMessage(socket, message);
        return guardEvent(answer.promise, what, () => `socket ${socketPath}`);
      },
      close() {
        socket.destroy();
      },
    }),
  );
  socket.once('error', opened.reject);
  return opened.promise;
}

/** One PING or request on a fresh connection. A daemon that is gone answers `gone`. */
async function requestOnce(socketPath: string, request: DaemonRequest, what: string): Promise<Answer> {
  let client: RawClient;
  try {
    client = await openClient(socketPath);
  } catch (error) {
    if (isAbsent(error)) return gone(`nothing listens on ${socketPath}: ${String(error)}`);
    throw error;
  }
  try {
    return await client.request(request, what);
  } finally {
    client.close();
  }
}

/** Whether a process accepts connections on `socketPath`. */
async function acceptsConnections(socketPath: string): Promise<boolean> {
  try {
    (await openClient(socketPath)).close();
    return true;
  } catch (error) {
    if (isAbsent(error)) return false;
    throw error;
  }
}

/** A served answer is one that is not an error. A stale daemon must answer with an error, or not at all. */
function assertNotServed(answer: Answer, what: string): void {
  if (!answer.answered) return;
  if (typeof answer.message === 'object' && answer.message !== null && 'error' in answer.message) return;
  throw new Error(`${what} was served by a daemon that should have stopped: ${JSON.stringify(answer.message)}`);
}

/**
 * Runs `action`, then resolves with the first non-null `check`. `check` judges the whole state once a watch on
 * `directory` is armed and after every change there, so a change at any point, before or while `action` runs, is seen.
 */
async function watchUntil<T>(
  directory: string,
  what: string,
  check: () => Promise<T | null>,
  action?: () => Promise<void>,
): Promise<T> {
  await mkdir(directory, { recursive: true });
  const stop = new AbortController();
  const found = whenFound(directory, check, stop.signal);
  try {
    const [, value] = await Promise.all([action?.(), guardEvent(found, what, () => `no change in ${directory}`)]);
    return value;
  } finally {
    // Reaps the waker when `action` failed first; only the abort said here is not an outcome of the wait.
    stop.abort();
    await found.catch((error: unknown) => {
      if (error !== stop.signal.reason) throw error;
    });
  }
}

/** Capture the expected holder and the current record before fixture retirement removes the evidence. */
async function daemonDiagnostics(workspace: string, expectedPid: number): Promise<string> {
  const record = await daemonRecord(workspace);
  const processes = await processTree(record === null ? [expectedPid] : [expectedPid, record.processId]);
  const expected = processes.find(({ pid }) => pid === expectedPid);
  const logPath = join(dirname(recordPath(workspace)), 'daemon.log');
  let log: string;
  try {
    log = await readFile(logPath, 'utf8');
  } catch (error) {
    log = `unavailable: ${error instanceof Error ? error.message : String(error)}`;
  }
  return [
    `workspace ${workspace}; expected daemon pid ${expectedPid}: ${
      expected === undefined ? 'no longer running' : `state=${expected.stat} command=${expected.command}`
    }`,
    `current daemon record ${JSON.stringify(record)}`,
    `daemon processes ${JSON.stringify(processes)}`,
    `daemon log tail ${logPath}:\n${log.split('\n').slice(-60).join('\n')}`,
  ].join('\n');
}

/**
 * The record and socket path can exist before a daemon can answer. Binding, listening and closing a connection need not
 * emit another directory event, so readiness probes the protocol itself; only a true PING advances the fixture.
 */
async function untilServing(record: DaemonRecord, workspace: string): Promise<void> {
  const { socketPath } = record;
  const waiting = new AbortController();
  const serving = async (): Promise<void> => {
    while (!waiting.signal.aborted) {
      const answer = await requestOnce(socketPath, ping(workspace), 'the readiness PING');
      if (answer.answered) {
        if (answer.message === true) return;
        throw new Error(`the daemon on ${socketPath} answered PING with ${JSON.stringify(answer.message)}, not true`);
      }
      await sleep(50, undefined, { signal: waiting.signal });
    }
  };
  try {
    await guardEvent(serving(), `the daemon on ${socketPath} to answer PING`, () =>
      daemonDiagnostics(workspace, record.processId),
    );
  } finally {
    waiting.abort();
  }
}

async function readyDaemon(workspace: string, record: DaemonRecord): Promise<Daemon> {
  await untilServing(record, workspace);
  return { record, entry: await processEntry(record.processId) };
}

async function startDaemon(workspace: string, env: Record<string, string>): Promise<Daemon> {
  nx(workspace, env, 'daemon', '--start');
  const record = await daemonRecord(workspace);
  if (record === null) throw new Error('nx daemon --start left no daemon record');
  return readyDaemon(workspace, record);
}

interface KeptDaemon {
  readonly daemon: Daemon;
  /** Everything the daemon printed so far: it logs to its own stdout in the foreground. */
  log(): string;
  readonly exited: Promise<number | null>;
  /** Terminate the daemon unless it has exited, and await its exit. */
  stop(): Promise<void>;
}

/** A daemon as cowshed's keeper job starts it: the daemon's own entry in the foreground, kept. */
async function startKeptDaemon(workspace: string, env: Record<string, string>): Promise<KeptDaemon> {
  const kept = spawn('node', [daemonStart, '--kept'], { cwd: workspace, env, stdio: ['ignore', 'pipe', 'pipe'] });
  let log = '';
  const append = (text: string): void => {
    log += text;
  };
  kept.stdout.setEncoding('utf8').on('data', append);
  kept.stderr.setEncoding('utf8').on('data', append);
  const exited = Promise.withResolvers<number | null>();
  kept.once('exit', (code) => exited.resolve(code));
  const stop = async (): Promise<void> => {
    if (kept.exitCode === null && kept.signalCode === null && kept.pid !== undefined) terminate(kept.pid);
    await exited.promise;
  };
  try {
    // The record is the kept daemon's only sign of readiness, and a daemon that exits first never writes it: its exit,
    // not only a change in the record directory, ends the wait (a gate's test sat 180 s on a kept daemon that had
    // already exited, with nothing left to change the directory).
    const recorded = Promise.withResolvers<void>();
    const record = await watchUntil(
      dirname(recordPath(workspace)),
      'the kept daemon to write its record',
      async () => {
        const current = await daemonRecord(workspace);
        if (current === null || current.processId !== kept.pid) return null;
        recorded.resolve();
        return current;
      },
      () =>
        Promise.race([
          recorded.promise,
          exited.promise.then((code) => {
            throw new Error(`the kept daemon exited (${code}) before it wrote its record:\\n${log}`);
          }),
        ]),
    );
    return { daemon: await readyDaemon(workspace, record), log: () => log, exited: exited.promise, stop };
  } catch (error) {
    await stop();
    throw error;
  }
}

/**
 * Runs `action`, then resolves with the record that names a process other than `previous`. The record is judged whole
 * once its directory is watched and after every change there, so a record written at any point, before or while
 * `action` runs, is seen.
 */
function replacementAfter({ workspace, previous, action, what }: Replacement): Promise<DaemonRecord> {
  return watchUntil(
    dirname(recordPath(workspace)),
    what,
    async () => {
      const record = await daemonRecord(workspace);
      return record !== null && record.processId !== previous ? record : null;
    },
    action,
  );
}

/** Runs `action` under a daemon that must judge the change in place, then awaits the old daemon's exit and the new one. */
async function restarted(
  workspace: string,
  daemon: Daemon,
  what: string,
  action: () => Promise<void>,
): Promise<Daemon> {
  const record = await replacementAfter({
    workspace,
    previous: daemon.record.processId,
    action,
    what: `the daemon to restart after ${what}`,
  });
  await awaitExit([daemon.entry], `daemon ${daemon.record.processId} replaced after ${what}`);
  return readyDaemon(workspace, record);
}

/**
 * Runs `action` as a lockfile change with a connection opened before it held across the change: a request sent on
 * that connection after the change must not be served by the old daemon.
 */
async function restartedHeld(
  workspace: string,
  daemon: Daemon,
  what: string,
  action: () => Promise<void>,
): Promise<Daemon> {
  const held = await openClient(daemon.record.socketPath);
  try {
    expect(
      await held.request(ping(workspace), `the first PING on the held connection before ${what}`),
      `does not serve a request sent on a connection opened before a lockfile change: the first PING before ${what}`,
    ).toEqual({ answered: true, message: true });
    return await restarted(workspace, daemon, what, async () => {
      await action();
      assertNotServed(
        await held.request(
          { type: 'REQUEST_PROJECT_GRAPH', workspaceRoot: workspace },
          `the graph request sent right after ${what}`,
        ),
        `does not serve a request sent on a connection opened before a lockfile change: a graph request on a connection opened before ${what}`,
      );
      held.close();
    });
  } finally {
    held.close();
  }
}

/**
 * A file-watcher client of the workspace's daemon, read one event at a time. The fixture environment turns NX_DAEMON
 * off, so this client turns it back on: its watcher must reach the daemon under test, not an in-process Nx.
 */
function watchClient(workspace: string, env: Record<string, string>) {
  const child = spawn('node', ['-e', CLIENT], {
    cwd: workspace,
    env: { ...env, NX_DAEMON: 'true', NX_DAEMON_CLIENT: daemonClient },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stderr = '';
  child.stderr.setEncoding('utf8').on('data', (text: string) => {
    stderr += text;
  });
  const seen: WatchEvent[] = [];
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  const exited = Promise.withResolvers<number | null>();
  child.once('exit', (code) => exited.resolve(code));
  return {
    seen,
    async next(what: string): Promise<WatchEvent> {
      const line = await guardEvent(lines.next(), what, () => `events so far ${JSON.stringify(seen)}\n${stderr}`);
      if (line.done) throw new Error(`the watch client ended before ${what}: ${JSON.stringify(seen)}\n${stderr}`);
      const [kind = '', ...details] = line.value.split('\t');
      const event = { kind, details };
      seen.push(event);
      return event;
    },
    async end(): Promise<void> {
      if (child.pid !== undefined && child.exitCode === null && child.signalCode === null) terminate(child.pid);
      await exited.promise;
    },
  };
}

/** One change that must not restart the daemon, and the marker whose report proves the watcher judged it. */
interface QuietChange {
  readonly what: string;
  readonly marker: string;
  readonly change: () => Promise<void>;
}

/**
 * The line in which a fixture daemon a client started logged its stop for a lost watcher probe, or `undefined`
 * (specs/cowshed/16_build_volumes.md, "A daemon answers from the files as they are"): under host load a probe is lost
 * on a live stream, and a test that needs the daemon's answer ends on exactly this stop.
 */
function stoppedForWatcher(workspace: string): Promise<string | undefined> {
  return daemonStoppedForWatcher({ workspaceData: join(workspace, '.nx', 'workspace-data') });
}

/**
 * Runs each change under one file-watcher client of the daemon, then writes its marker, which the watcher must report.
 * Watch events arrive in order, so once a marker is reported its change was judged too. The daemon must still be the
 * same process after all of them, unless it stopped for a lost watcher probe ({@link stoppedForWatcher}): `'stopped'`.
 */
async function quietAfter(
  workspace: string,
  env: Record<string, string>,
  daemon: Daemon,
  what: string,
  changes: readonly QuietChange[],
): Promise<'quiet' | 'stopped'> {
  const client = watchClient(workspace, env);
  try {
    const registered = await client.next(`the file watcher registering before ${what}`);
    if (registered.kind !== 'ready' && (await stoppedForWatcher(workspace)) !== undefined) return 'stopped';
    expect(registered).toEqual({ kind: 'ready', details: [] });
    for (const { what: label, marker, change } of changes) {
      await change();
      await writeFile(join(workspace, 'p', marker), 'marker\n');
      for (;;) {
        const event = await client.next(`the file watcher reporting ${marker} after ${label}`);
        if (event.kind !== 'changed' && (await stoppedForWatcher(workspace)) !== undefined) return 'stopped';
        expect(
          event.kind,
          `${label} made the daemon stop instead of judging the change in place: ${JSON.stringify(client.seen)}`,
        ).toBe('changed');
        if (event.details.includes(`p/${marker}`)) break;
      }
    }
  } finally {
    await client.end();
  }
  expect(await recordedPid(workspace), `${what} replaced the daemon`).toBe(daemon.record.processId);
  expect(isRunning(daemon.record.processId), `${what} stopped the daemon`).toBe(true);
  return 'quiet';
}

/** A process that listens on `socketPath`, started after the path is free. */
async function listeningChild(socketPath: string): Promise<Listener> {
  const child = spawn('node', ['-e', LISTENER, socketPath], { stdio: ['ignore', 'pipe', 'pipe'] });
  const pid = child.pid;
  if (pid === undefined) throw new Error(`could not start the listener for ${socketPath}`);
  let stderr = '';
  child.stderr.setEncoding('utf8').on('data', (text: string) => {
    stderr += text;
  });
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  const first = await guardEvent(lines.next(), `the listener on ${socketPath} to start`, () => `stderr:\n${stderr}`);
  if (first.done || first.value !== 'listening') {
    throw new Error(`the listener on ${socketPath} did not report listening: ${JSON.stringify(first)}\n${stderr}`);
  }
  return { pid, stop: () => stopChild(child) };
}

/**
 * Binds `socketPath` from this process, so the replacement exists before a daemon's exit could remove it. Like a
 * listener that outlived its daemon, it takes every connection and neither reads nor writes. Closing it destroys the
 * connections it still holds, because `server.close` waits for each to end, and an unread connection never sees its
 * peer go: a request larger than the socket's read buffer pauses it, and bun then waits for that end forever, spinning
 * (a CI-sized environment in the client's first request hung nx-plugin:test-shard3 with no process left but the runner).
 */
async function listenInProcess(socketPath: string): Promise<() => Promise<void>> {
  const connections = new Set<Socket>();
  const server = createServer((connection) => {
    connections.add(connection);
    connection.once('close', () => connections.delete(connection));
  });
  const listening = Promise.withResolvers<void>();
  server.once('error', listening.reject);
  server.listen(socketPath, () => listening.resolve());
  await guardEvent(listening.promise, `this process to listen on ${socketPath}`, () => 'no listen callback');
  return () => {
    const closed = Promise.withResolvers<void>();
    server.close(() => closed.resolve());
    for (const connection of connections) connection.destroy();
    return closed.promise;
  };
}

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

it('stops each daemon as its state changes: an ignored lockfile, a replaced or removed socket, a taken record, and emptied workspace files', async () => {
  // Each step's messages keep the title of the original case it came from.
  const ignored =
    'stops a daemon at the next request after an ignored lockfile changes, then its successor within its safety poll with no request';
  const replaced = "leaves a replacement socket in place when the daemon's own socket path is replaced";
  const removed = 'stops a daemon whose own socket path is removed with nothing taking its place';
  const taken = 'leaves a successor record and socket in place when another process takes the record';
  const emptied = 'stops a daemon whose workspace files are all deleted before it reads the emptied workspace';
  await withNxFixture(
    'nx-daemon-validity-ignored-',
    async ({ socketDirectory, workspace }) => {
      await fixtureWorkspace(workspace);
      await writeFile(join(workspace, '.gitignore'), 'yarn.lock\n');
      const lock = join(workspace, 'yarn.lock');
      await writeFile(lock, 'lock one\n');
      const env = fixtureNxEnv(workspace, socketDirectory);
      const daemon = await startDaemon(workspace, env);
      // The watcher never reports an ignored lockfile; the next request is what judges this change.
      await writeFile(lock, 'lock two\n');
      assertNotServed(
        await requestOnce(daemon.record.socketPath, ping(workspace), 'a PING sent after the ignored lockfile changed'),
        `${ignored}: a PING sent after the ignored lockfile changed`,
      );
      await awaitExit(
        [daemon.entry],
        `${ignored}: daemon ${daemon.record.processId} after the ignored lockfile changed and a PING followed`,
      );
      const record = await replacementAfter({
        workspace,
        previous: daemon.record.processId,
        what: `${ignored}: the daemon to restart after the ignored lockfile changed and a PING followed`,
      });
      // The successor booted with 'lock two' on disk, so that is its baseline; a daemon answers a PING only when its
      // check finds the lock unchanged, and nothing requests this one afterwards.
      const successor = await readyDaemon(workspace, record);
      expect(
        await recordedPid(workspace),
        `${ignored}: the successor was replaced before the lockfile changed again, so no replacement could show the safety poll`,
      ).toBe(successor.record.processId);
      // Nothing requests the successor after this write and its watcher ignores the file, so only the 5 s safety
      // poll can judge 'lock three'.
      const polled = await replacementAfter({
        workspace,
        previous: successor.record.processId,
        action: () => writeFile(lock, 'lock three\n'),
        what: `${ignored}: a replacement of the successor within the 5 s safety poll after an ignored lockfile change`,
      });
      await awaitExit(
        [successor.entry],
        `${ignored}: successor ${successor.record.processId} after the ignored lockfile changed with no request`,
      );
      // The socket path is replaced under the daemon: it stops, and the replacement stays in place.
      let current = await readyDaemon(workspace, polled);
      await unlink(current.record.socketPath);
      const closeReplacement = await listenInProcess(current.record.socketPath);
      try {
        await awaitExit(
          [current.entry],
          `${replaced}: daemon ${current.record.processId} whose socket path was replaced`,
        );
        expect(
          await acceptsConnections(current.record.socketPath),
          `${replaced}: the replacement socket after the daemon exited`,
        ).toBe(true);
      } finally {
        await closeReplacement();
      }
      // The socket path is removed with nothing taking its place: the daemon stops, and nothing listens there.
      current = await startDaemon(workspace, env);
      await unlink(current.record.socketPath);
      await awaitExit(
        [current.entry],
        `${removed}: daemon ${current.record.processId} after its socket path was removed`,
      );
      expect(
        await acceptsConnections(current.record.socketPath),
        `${removed}: the socket path after the daemon exited`,
      ).toBe(false);
      // Another process takes the record and its socket: the daemon exits and leaves both in place.
      current = await startDaemon(workspace, env);
      const successorSocket = join(socketDirectory, 'successor.sock');
      const taker = await listeningChild(successorSocket);
      try {
        const takenRecord = {
          processId: taker.pid,
          socketPath: successorSocket,
          nxVersion: (await installedManifest()).version,
          workspaceRoot: workspace,
        };
        await writeFile(recordPath(workspace), `${JSON.stringify(takenRecord)}\n`);
        await awaitExit(
          [current.entry],
          `${taken}: daemon ${current.record.processId} whose record now names ${taker.pid}`,
        );
        expect(await daemonRecord(workspace), `${taken}: the record after the displaced daemon exited`).toMatchObject({
          processId: taker.pid,
          socketPath: successorSocket,
        });
        expect(
          await acceptsConnections(successorSocket),
          `${taken}: the successor socket after the displaced daemon exited`,
        ).toBe(true);
      } finally {
        await taker.stop();
      }
      // Last, as it leaves no workspace to walk: every tracked file goes.
      current = await startDaemon(workspace, env);
      expect(
        JSON.parse(nx(workspace, { ...env, NX_DAEMON: 'true' }, 'show', 'projects', '--json')),
        `${emptied}: the projects before the workspace was emptied`,
      ).toEqual(['p']);
      // The command's probe, lost under host load, stops this daemon before the workspace empties: it is gone, and the
      // workspace check has no daemon left to stop (specs/cowshed/16_build_volumes.md, "A daemon answers from the files
      // as they are").
      if ((await stoppedForWatcher(workspace)) !== undefined) return;
      // Every tracked file goes, as when a checkout is removed or unmounted under its daemon; the daemon's own record
      // under .nx stays, so only the workspace check can stop it. (Nx 23.2.1 read the emptied file map as one not filled
      // yet and blocked the daemon's only thread for good, where no SIGTERM handler runs.)
      await rm(join(workspace, 'p'), { recursive: true });
      await unlink(join(workspace, 'package.json'));
      await unlink(join(workspace, 'nx.json'));
      await awaitExit(
        [current.entry],
        `${emptied}: daemon ${current.record.processId} after every workspace file was deleted`,
      );
      const log = await readFile(join(workspace, '.nx', 'workspace-data', 'd', 'daemon.log'), 'utf8');
      expect(log, `${emptied}: the daemon log`).toMatch(
        /Server stopped because: "its workspace \S+ has no nx\.json any more"/,
      );
    },
    FIXTURE_WORKSPACE,
  );
});

it('stops a daemon once the workspace nx link points at a different version, and once the installed nx version changes in place', async () => {
  const linkTitle = 'stops a daemon once the workspace nx link points at a different version';
  const versionTitle = 'stops a daemon, refusing its next request, once the installed nx version changes in place';
  await withNxFixture(
    'nx-daemon-validity-version-',
    async ({ root, socketDirectory, workspace }) => {
      const installed = join(root, 'installed-nx');
      const replacement = join(root, 'replacement-nx');
      const manifest = await installedManifest();
      await nxPackageCopy(installed, manifest.version);
      await nxPackageCopy(replacement, `${manifest.version}-replacement`);
      await fixtureWorkspace(workspace, installed);
      const env = fixtureNxEnv(workspace, socketDirectory);
      const nxLink = join(workspace, 'node_modules', 'nx');
      // Each step stops its daemon with no successor. A daemon started on a workspace whose nx is not the version the
      // repository's nx runs does not come up, so the link goes back to the installed copy before the next daemon
      // starts, as the lockfile walk deletes each lockfile so the next starts clean.
      const linked = await startDaemon(workspace, env);
      await unlink(nxLink);
      await symlink(replacement, nxLink, 'dir');
      assertNotServed(
        await requestOnce(linked.record.socketPath, ping(workspace), 'a PING sent after the nx link changed'),
        `${linkTitle}: a PING sent after the nx link changed`,
      );
      await awaitExit([linked.entry], `${linkTitle}: daemon ${linked.record.processId} after the nx link changed`);
      await unlink(nxLink);
      await symlink(installed, nxLink, 'dir');
      const versioned = await startDaemon(workspace, env);
      await writeFile(
        join(installed, 'package.json'),
        JSON.stringify({ ...manifest, version: `${manifest.version}-validity` }),
      );
      assertNotServed(
        await requestOnce(
          versioned.record.socketPath,
          ping(workspace),
          'a PING sent after the installed nx version changed',
        ),
        `${versionTitle}: a PING sent after the installed nx version changed`,
      );
      await awaitExit(
        [versioned.entry],
        `${versionTitle}: daemon ${versioned.record.processId} after the installed nx version changed`,
      );
    },
    FIXTURE_WORKSPACE,
  );
});

it('restarts a daemon once a file a linked plugin publishes changes its bytes, in place or by a moved link, and only then', async () => {
  await withNxFixture(
    'nx-daemon-validity-plugin-',
    async ({ root, socketDirectory, workspace }) => {
      const first = await linkedPluginCheckout(root, 'checkout-a');
      const copy = await linkedPluginCheckout(root, 'checkout-b');
      const link = join(workspace, 'node_modules', 'linked-plugin');
      const relink = async (target: string) => {
        await unlink(link);
        await symlink(target, link, 'dir');
      };
      await fixtureWorkspace(workspace, join(repositoryRoot, 'node_modules', 'nx'));
      await symlink(first.plugin, link, 'dir');
      await writeFile(join(workspace, 'nx.json'), JSON.stringify({ plugins: ['linked-plugin'] }));
      const env = fixtureNxEnv(workspace, socketDirectory);
      // Nothing in the workspace changes, so no watcher event reaches the daemon: each request judges the link.
      const serves = async (daemon: Daemon, what: string) => {
        expect(
          await requestOnce(daemon.record.socketPath, ping(workspace), `a PING after ${what}`),
          `${what} was refused`,
        ).toEqual({ answered: true, message: true });
        expect(await recordedPid(workspace), `${what} replaced the daemon`).toBe(daemon.record.processId);
      };
      const replaced = async (daemon: Daemon, what: string) => {
        assertNotServed(
          await requestOnce(daemon.record.socketPath, ping(workspace), `a PING sent after ${what}`),
          `a PING sent after ${what}`,
        );
        await awaitExit([daemon.entry], `daemon ${daemon.record.processId} after ${what}`);
        return readyDaemon(
          workspace,
          await replacementAfter({ workspace, previous: daemon.record.processId, what: `a successor after ${what}` }),
        );
      };
      let daemon = await startDaemon(workspace, env);
      await writeFile(first.entry, pluginInference('one'));
      await serves(daemon, 'a same-bytes rewrite of the linked plugin');
      // npm reads `files` with its negations: a file the package does not publish is not the plugin's to judge.
      await writeFile(first.unpublished, '// the test changed\n');
      await serves(daemon, 'a change to a file the linked plugin does not publish');
      await relink(copy.plugin);
      await serves(daemon, 'the link moving to a copy with the same bytes');
      await writeFile(copy.entry, pluginInference('two'));
      daemon = await replaced(daemon, 'the linked plugin changing in place');
      await relink(first.plugin);
      daemon = await replaced(daemon, 'the link moving to a plugin with other bytes');
      // The checkout's lockfile selects the plugin's dependencies, so its change restarts the daemon as well.
      await writeFile(first.lock, 'checkout lock two\n');
      await replaced(daemon, "the linked plugin checkout's lockfile changing");
    },
    FIXTURE_WORKSPACE,
  );
});

/** The number of lines of `log` that hold `needle`, once it exceeds `taken`: each write to the log is judged. */
async function logLinesAfter(log: string, needle: string, taken: number, what: string): Promise<number> {
  const stop = new AbortController();
  const lines = async () => (await readFile(log, 'utf8')).split('\n').filter((line) => line.includes(needle)).length;
  const found = whenFound(
    log,
    async () => {
      const count = await lines();
      return count > taken ? count : null;
    },
    stop.signal,
  );
  try {
    return await guardEvent(found, what, () => `${log} holds no more than ${taken} lines naming ${needle}`);
  } finally {
    stop.abort();
    await found.catch((error: unknown) => {
      if (error !== stop.signal.reason) throw error;
    });
  }
}

/**
 * A linked plugin's full census (npm-packlist's walk of the package, then the stat of every file it publishes) is what
 * finds a published file added beside the known ones; a request judges the known ones by their stats. Taken on the
 * safety interval, it walked an unchanged package every 5 s for each kept daemon's whole life: a consumer's daemon spent
 * 31.6% of its CPU in that walk (1,468 scandir and 6,136 lstat calls in 45 s) while nothing in the package changed. A
 * file added or removed changes the entries of its directory, so the census runs once a directory of the package, or
 * the checkout holding its lockfiles, has moved, and every published change still restarts the daemon.
 */
it('takes a linked plugin census only once its package directories move, and restarts for every published change', async () => {
  await withNxFixture(
    'nx-daemon-validity-census-',
    async ({ root, socketDirectory, workspace }) => {
      const checkout = await linkedPluginCheckout(root, 'checkout');
      await fixtureWorkspace(workspace, join(repositoryRoot, 'node_modules', 'nx'));
      await symlink(checkout.plugin, join(workspace, 'node_modules', 'linked-plugin'), 'dir');
      await writeFile(join(workspace, 'nx.json'), JSON.stringify({ plugins: ['linked-plugin'] }));
      const env = fixtureNxEnv(workspace, socketDirectory);
      const log = join(dirname(recordPath(workspace)), 'daemon.log');
      const censuses = async () =>
        (await readFile(log, 'utf8')).split('\n').filter((line) => line.includes(LINKED_CENSUS)).length;
      const serves = async (daemon: Daemon, what: string) => {
        expect(
          await requestOnce(daemon.record.socketPath, ping(workspace), `a PING after ${what}`),
          `${what} was refused`,
        ).toEqual({ answered: true, message: true });
        expect(await recordedPid(workspace), `${what} replaced the daemon`).toBe(daemon.record.processId);
      };
      // The census that finds an added file runs beside the request that saw its directory move, so the daemon's
      // replacement is awaited, not that request's refusal.
      const replaced = async (daemon: Daemon, what: string, change: () => Promise<void>) => {
        const record = await replacementAfter({
          workspace,
          previous: daemon.record.processId,
          what: `a successor after ${what}`,
          action: async () => {
            await change();
            await requestOnce(daemon.record.socketPath, ping(workspace), `a PING after ${what}`);
          },
        });
        await awaitExit([daemon.entry], `daemon ${daemon.record.processId} after ${what}`);
        return readyDaemon(workspace, record);
      };
      let daemon = await startDaemon(workspace, env);
      const baseline = await censuses();
      expect(baseline, 'the daemon judged no baseline census of its linked plugin').toBe(1);
      // npm leaves version-control metadata out: a .git directory appearing moves the package root once, and the
      // writes inside it move nothing.
      await mkdir(join(checkout.plugin, '.git'));
      await serves(daemon, 'a .git directory appearing in the linked plugin');
      expect(
        await logLinesAfter(log, LINKED_CENSUS, baseline, 'the census of the package that gained a .git directory'),
      ).toBe(baseline + 1);
      await writeFile(join(checkout.plugin, '.git', 'index'), 'one\n');
      await writeFile(join(checkout.plugin, '.git', 'HEAD'), 'ref: refs/heads/main\n');
      // A census logs only once its walk ends, so absence is judged a safety interval later: the requests on either
      // side of it judge the known files alone, and any census they or the interval started has logged by then.
      await serves(daemon, "writes inside the linked plugin checkout's .git");
      await sleep(OBSERVATION_MS);
      await serves(daemon, 'an unchanged linked plugin, a safety interval later');
      expect(await censuses(), 'the unchanged linked plugin was walked again').toBe(baseline + 1);
      // A file the package does not publish moves its directory: one census, which finds nothing of the plugin's.
      await writeFile(join(checkout.plugin, 'dist', 'added.test.js'), '// another test, never published\n');
      await serves(daemon, 'a file the linked plugin does not publish appearing');
      expect(
        await logLinesAfter(
          log,
          LINKED_CENSUS,
          baseline + 1,
          'the census of a directory that gained an unpublished file',
        ),
      ).toBe(baseline + 2);
      await serves(daemon, 'the census of a file the linked plugin does not publish');
      // Every file the package publishes is the plugin's: added, added under a new directory, or removed.
      daemon = await replaced(daemon, 'a published file added to the linked plugin', () =>
        writeFile(join(checkout.plugin, 'dist', 'added.js'), '// added\n'),
      );
      // One census at a time: a census the request after the unpublished file's census had started would have logged
      // before the one that found added.js, so the total holds exactly the baseline, .git, the unpublished file,
      // added.js and the successor's baseline.
      expect(await censuses(), 'a census ran for a change no published file made').toBe(baseline + 4);
      daemon = await replaced(daemon, 'a published file added under a new directory', async () => {
        await mkdir(join(checkout.plugin, 'dist', 'nested'));
        await writeFile(join(checkout.plugin, 'dist', 'nested', 'deep.js'), '// nested\n');
      });
      await replaced(daemon, 'a published file removed from the linked plugin', () =>
        unlink(join(checkout.plugin, 'dist', 'added.js')),
      );
    },
    FIXTURE_WORKSPACE,
  );
});

/**
 * A plugin that lives in the checkout is part of the graph's identity: once a file it loaded changes, the same daemon
 * must serve a graph from the new code, with no reset and no restart, and a local plugin none of whose files changed
 * must not be reloaded either. The fixture's daemon runs under Bun, which cannot observe a process's module loads, so
 * it keeps its local plugins in workers although the fixture environment sets NX_ISOLATE_PLUGINS=false. The ESM plugin's
 * helper sits under an ignored directory: no content-filtered watcher batch ever reports it, so its change can only
 * be judged on the raw watcher stream, against the digest recorded when the worker loaded it.
 */
it('reloads only the local plugins whose loaded files changed, in the same daemon', async () => {
  await withNxFixture(
    'nx-daemon-validity-local-plugin-',
    async ({ socketDirectory, workspace }) => {
      await fixtureWorkspace(workspace);
      const tooling = join(workspace, 'tooling');
      await mkdir(tooling);
      await mkdir(join(tooling, 'ignored'));
      await writeFile(join(workspace, '.gitignore'), 'tooling/ignored/\n');
      await writeFile(
        join(tooling, 'cjs-plugin.cjs'),
        cjsLocalPlugin('local-cjs-plugin', './cjs-helper.cjs', 'cjs-evals.log'),
      );
      await writeFile(
        join(tooling, 'steady-plugin.cjs'),
        cjsLocalPlugin('local-steady-plugin', './steady-helper.cjs', 'steady-evals.log'),
      );
      await writeFile(join(tooling, 'esm-plugin.mjs'), ESM_LOCAL_PLUGIN);
      await writeFile(join(tooling, 'bridge.mjs'), ESM_BRIDGE);
      await writeFile(join(tooling, 'cjs-helper.cjs'), cjsLocalHelper('cjs-one'));
      await writeFile(join(tooling, 'steady-helper.cjs'), cjsLocalHelper('steady'));
      await writeFile(join(tooling, 'ignored', 'esm-helper.mjs'), esmLocalHelper('esm-one'));
      await writeFile(
        join(workspace, 'nx.json'),
        JSON.stringify({
          plugins: ['./tooling/cjs-plugin.cjs', './tooling/esm-plugin.mjs', './tooling/steady-plugin.cjs'],
        }),
      );
      const env = fixtureNxEnv(workspace, socketDirectory);
      const targets = (): string[] => {
        const shown = nx(workspace, { ...env, NX_DAEMON: 'true' }, 'show', 'project', 'p', '--json');
        const json = shown.trim().split('\n').at(-1) ?? '';
        return Object.keys(typia.json.assertParse<ShownProject>(json).targets).sort();
      };
      const evals = async (log: string): Promise<number> => (await readFile(join(tooling, log), 'utf8')).length;

      const daemonLog = async (): Promise<string> =>
        (await readFile(join(workspace, '.nx/workspace-data/d/daemon.log'), 'utf8').catch(() => 'unreadable')).slice(
          -8000,
        );
      const daemon = await startDaemon(workspace, env);
      expect(targets(), 'the first graph does not come from the three local plugins').toEqual([
        'cjs-one',
        'esm-one',
        'steady',
      ]);
      if ((await stoppedForWatcher(workspace)) !== undefined) return;
      const client = watchClient(workspace, env);
      try {
        const registered = await client.next('the file watcher registering before the local helpers change');
        if (registered.kind !== 'ready' && (await stoppedForWatcher(workspace)) !== undefined) return;
        expect(registered).toEqual({ kind: 'ready', details: [] });
        await writeFile(join(tooling, 'cjs-helper.cjs'), cjsLocalHelper('cjs-two'));
        await writeFile(join(tooling, 'ignored', 'esm-helper.mjs'), esmLocalHelper('esm-two'));
        await writeFile(join(tooling, 'source-change-marker.txt'), 'changed');
        // The marker is written last and the watcher reports events in stream order, so once the marker is
        // reported, the ignored helper's raw event ahead of it was judged too. The ignored helper itself is
        // never a client watcher notification, so it cannot be awaited directly.
        const seen = new Set<string>();
        while (!seen.has('tooling/cjs-helper.cjs') || !seen.has('tooling/source-change-marker.txt')) {
          const event = await client.next('the file watcher reporting the changed local helpers');
          if (event.kind !== 'changed' && (await stoppedForWatcher(workspace)) !== undefined) return;
          expect(
            event.kind,
            `a changed local plugin stopped the daemon: ${JSON.stringify(client.seen)} daemon log tail: ${
              event.kind === 'changed' ? '' : await daemonLog()
            }`,
          ).toBe('changed');
          for (const path of event.details) seen.add(path);
        }
      } finally {
        await client.end();
      }
      expect(targets(), 'the graph after the helpers changed still comes from the old plugin code').toEqual([
        'cjs-two',
        'esm-two',
        'steady',
      ]);
      // Each `targets()` is a command whose probe a loaded host can lose, which stops the daemon it would judge.
      if ((await stoppedForWatcher(workspace)) !== undefined) return;
      expect(await recordedPid(workspace), 'a changed local plugin replaced the daemon').toBe(daemon.record.processId);
      expect(isRunning(daemon.record.processId), 'a changed local plugin stopped the daemon').toBe(true);
      expect(await evals('cjs-evals.log'), 'the CJS local plugin was not reloaded once its helper changed').toBe(2);
      expect(await evals('esm-evals.log'), 'the ESM local plugin was not reloaded once its helper changed').toBe(2);
      expect(await evals('steady-evals.log'), 'a local plugin whose files did not change was reloaded').toBe(1);

      // A reload that fails must neither poison the daemon nor disturb the workers it reuses: break the CJS
      // helper, watch the graph request fail naming its refusal, then mend it and watch the same daemon serve
      // the new code with the ESM and steady plugins never reloaded.
      const awaitMarker = async (
        watcher: ReturnType<typeof watchClient>,
        what: string,
      ): Promise<'marker' | 'stopped'> => {
        for (;;) {
          const event = await watcher.next(what);
          if (event.kind !== 'changed' && (await stoppedForWatcher(workspace)) !== undefined) return 'stopped';
          expect(
            event.kind,
            `a changed local plugin stopped the daemon: ${JSON.stringify(watcher.seen)} daemon log tail: ${
              event.kind === 'changed' ? '' : await daemonLog()
            }`,
          ).toBe('changed');
          if (event.details.includes('tooling/source-change-marker.txt')) return 'marker';
        }
      };
      const second = watchClient(workspace, env);
      try {
        const registered = await second.next('the file watcher registering before the CJS helper breaks');
        if (registered.kind !== 'ready' && (await stoppedForWatcher(workspace)) !== undefined) return;
        expect(registered).toEqual({ kind: 'ready', details: [] });
        await writeFile(join(tooling, 'cjs-helper.cjs'), "throw new Error('local-cjs-helper-refuses');");
        await writeFile(join(tooling, 'source-change-marker.txt'), 'refusing');
        if (
          (await awaitMarker(second, 'the file watcher reporting the marker after the CJS helper broke')) === 'stopped'
        ) {
          return;
        }
        const refused = spawnSync('bun', [nxEntry, 'show', 'project', 'p', '--json'], {
          cwd: workspace,
          env: { ...env, NX_DAEMON: 'true' },
          encoding: 'utf8',
        });
        const printed = refused.stdout + refused.stderr;
        expect(refused.status, `the graph request succeeded on a refusing plugin: ${printed}`).not.toBe(0);
        expect(printed, 'the failure does not name the refusing helper').toContain('local-cjs-helper-refuses');
        await writeFile(join(tooling, 'cjs-helper.cjs'), cjsLocalHelper('cjs-three'));
        await writeFile(join(tooling, 'source-change-marker.txt'), 'restored');
        if (
          (await awaitMarker(second, 'the file watcher reporting the marker after the CJS helper was mended')) ===
          'stopped'
        ) {
          return;
        }
      } finally {
        await second.end();
      }
      expect(targets(), 'the graph after the CJS helper was mended').toEqual(['cjs-three', 'esm-two', 'steady']);
      if ((await stoppedForWatcher(workspace)) !== undefined) return;
      expect(await recordedPid(workspace), 'a failed local plugin reload replaced the daemon').toBe(
        daemon.record.processId,
      );
      expect(isRunning(daemon.record.processId), 'a failed local plugin reload stopped the daemon').toBe(true);
      expect(await evals('esm-evals.log'), 'the ESM local plugin was reloaded by a CJS failure and mend').toBe(2);
      expect(await evals('steady-evals.log'), 'the steady local plugin was reloaded by a CJS failure and mend').toBe(1);
    },
    FIXTURE_WORKSPACE,
  );
});

/**
 * With isolation off, a Node daemon holds its local plugins in its own process: each plugin records the pid of the
 * process that loaded it, and that pid is the daemon's, so no worker loaded it. A module the daemon loaded cannot be
 * evicted, so a change to a file a local plugin loaded, tracked or ignored, restarts the daemon, and the next graph
 * request is answered by a successor that runs the new code.
 */
it('holds local plugins in a Node daemon whose isolation is off, and restarts it when a file they loaded changes', async () => {
  await withNxFixture(
    'nx-daemon-validity-held-plugin-',
    async ({ socketDirectory, workspace }) => {
      await fixtureWorkspace(workspace);
      const tooling = join(workspace, 'tooling');
      await mkdir(tooling);
      await mkdir(join(tooling, 'ignored'));
      await writeFile(join(workspace, '.gitignore'), 'tooling/ignored/\n');
      await writeFile(
        join(tooling, 'cjs-plugin.cjs'),
        `${cjsLocalPlugin(
          'local-cjs-plugin',
          './cjs-helper.cjs',
          'cjs-evals.log',
        )}require('node:fs').writeFileSync(require('node:path').join(__dirname, 'cjs-loader.pid'), String(process.pid));\n`,
      );
      await writeFile(
        join(tooling, 'esm-plugin.mjs'),
        `${ESM_LOCAL_PLUGIN}import { writeFileSync } from 'node:fs';\n` +
          `writeFileSync(join(dirname(fileURLToPath(import.meta.url)), 'esm-loader.pid'), String(process.pid));\n`,
      );
      await writeFile(join(tooling, 'bridge.mjs'), ESM_BRIDGE);
      await writeFile(join(tooling, 'cjs-helper.cjs'), cjsLocalHelper('cjs-one'));
      await writeFile(join(tooling, 'ignored', 'esm-helper.mjs'), esmLocalHelper('esm-one'));
      await writeFile(
        join(workspace, 'nx.json'),
        JSON.stringify({ plugins: ['./tooling/cjs-plugin.cjs', './tooling/esm-plugin.mjs'] }),
      );
      const env = { ...fixtureNxEnv(workspace, socketDirectory), NX_DAEMON: 'true', NX_ISOLATE_PLUGINS: 'false' };
      const targets = (): string[] => {
        const shown = nodeNx(workspace, env, 'show', 'project', 'p', '--json');
        const json = shown.trim().split('\n').at(-1) ?? '';
        return Object.keys(typia.json.assertParse<ShownProject>(json).targets).sort();
      };
      const loaders = async (): Promise<number[]> =>
        Promise.all(
          ['cjs-loader.pid', 'esm-loader.pid'].map(async (file) => Number(await readFile(join(tooling, file), 'utf8'))),
        );

      nodeNx(workspace, env, 'daemon', '--start');
      const record = await daemonRecord(workspace);
      if (record === null) throw new Error('nx daemon --start left no daemon record');
      const first = await readyDaemon(workspace, record);
      expect(targets(), 'the first graph does not come from the two local plugins').toEqual(['cjs-one', 'esm-one']);
      // Each `targets()` is a command whose probe a loaded host can lose: the command then loads the plugins itself.
      if ((await stoppedForWatcher(workspace)) !== undefined) return;
      expect(await loaders(), 'a daemon whose isolation is off loaded a local plugin in another process').toEqual([
        first.record.processId,
        first.record.processId,
      ]);

      const second = await restarted(workspace, first, "a held CJS plugin's helper changing", () =>
        writeFile(join(tooling, 'cjs-helper.cjs'), cjsLocalHelper('cjs-two')),
      );
      expect(targets(), 'the graph after the CJS helper changed still comes from the old plugin code').toEqual([
        'cjs-two',
        'esm-one',
      ]);
      if ((await stoppedForWatcher(workspace)) !== undefined) return;
      expect(await loaders(), 'the successor loaded a local plugin in another process').toEqual([
        second.record.processId,
        second.record.processId,
      ]);

      await restarted(workspace, second, "a held ESM plugin's ignored helper changing", () =>
        writeFile(join(tooling, 'ignored', 'esm-helper.mjs'), esmLocalHelper('esm-two')),
      );
      expect(targets(), 'the graph after the ignored ESM helper changed still comes from the old module').toEqual([
        'cjs-two',
        'esm-two',
      ]);
    },
    FIXTURE_WORKSPACE,
  );
});
it('keeps an idle daemon off the lockfiles, record, and socket between its safety polls', async () => {
  await withNxFixture(
    'nx-daemon-validity-idle-',
    async ({ root, socketDirectory, workspace }) => {
      await fixtureWorkspace(workspace);
      const log = join(root, 'validity-probe.log');
      const probe = join(root, 'validity-probe.cjs');
      await writeFile(probe, PROBE);
      const env = { ...fixtureNxEnv(workspace, socketDirectory), NX_VALIDITY_LOG: log };
      const daemonProcess = spawn(process.execPath, ['--preload', probe, daemonStart], {
        cwd: workspace,
        env,
        stdio: ['ignore', 'ignore', 'ignore'],
      });
      try {
        const record = await replacementAfter({ workspace, what: 'the directly started daemon to publish its record' });
        const daemon = await readyDaemon(workspace, record);
        const before = (await readFile(log, 'utf8')).split('\n').filter((line) => line !== '');
        // The one real-clock wait. The daemon is a separate OS process whose idle behaviour exists only in wall-clock
        // time, so no injected or fake clock can reach it; the window has to be measured against the real clock.
        const observation = Promise.withResolvers<void>();
        // smoo-lint-ignore NO-TIMER-TEST-WAITS -- observes real daemon safety interval in separate OS process
        setTimeout(observation.resolve, OBSERVATION_MS);
        await observation.promise;
        const observed = (await readFile(log, 'utf8'))
          .split('\n')
          .filter((line) => line !== '')
          .slice(before.length);
        expect(
          before.length,
          'the probe recorded no daemon startup reads, so its instrumentation is dead',
        ).toBeGreaterThan(1);
        expect(
          observed.length,
          `an idle daemon made ${observed.length} lockfile, record, or socket calls in ${OBSERVATION_MS} ms:\n${observed.join('\n')}`,
        ).toBeLessThan(100);
        expect(isRunning(daemon.record.processId), 'the idle daemon stopped').toBe(true);
      } finally {
        await stopChild(daemonProcess);
      }
    },
    FIXTURE_WORKSPACE,
  );
});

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
