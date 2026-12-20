import { expect } from 'bun:test';
import { type ChildProcess, spawn, spawnSync } from 'node:child_process';
import { mkdir, readdir, readFile, symlink, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { createConnection, createServer, type Socket } from 'node:net';
import { dirname, join } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as sleep } from 'node:timers/promises';
import { sendMessage } from 'nx/src/daemon/socket-utils.js';
import { consumeMessagesFromSocket, parseMessage } from 'nx/src/utils/consume-messages-from-socket.js';
import typia from 'typia';
import { whenFound } from '../path-change.js';
import {
  awaitExit,
  daemonStoppedForWatcher,
  isRunning,
  type ProcessEntry,
  processesOf,
  processTree,
  terminate,
} from '../testing.js';
import { guardEvent } from './counted-cargo.js';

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

const repositoryRoot = join(import.meta.dir, '../../../../..');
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

/**
 * Like `daemonRecord`, for `watchUntil` predicates: Nx does not replace its daemon record atomically,
 * so a watcher event can fire while the file is truncated or mid-write (empty / partial JSON).
 */
async function daemonRecordIfComplete(workspace: string): Promise<DaemonRecord | null> {
  let text: string;
  try {
    text = await readFile(recordPath(workspace), 'utf8');
  } catch (error) {
    if (isAbsent(error)) return null;
    throw error;
  }
  if (text.length === 0) return null;
  try {
    return typia.json.assertParse<DaemonRecord>(text);
  } catch (error) {
    if (error instanceof SyntaxError) return null;
    throw error;
  }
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
        const current = await daemonRecordIfComplete(workspace);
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
      const record = await daemonRecordIfComplete(workspace);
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

export {
  acceptsConnections,
  assertNotServed,
  cjsLocalHelper,
  cjsLocalPlugin,
  daemonClient,
  daemonDiagnostics,
  daemonRecord,
  daemonServer,
  daemonStart,
  ESM_BRIDGE,
  ESM_LOCAL_PLUGIN,
  esmLocalHelper,
  FIXTURE_WORKSPACE,
  fixtureWorkspace,
  installedManifest,
  LINKED_CENSUS,
  linkedModules,
  linkedPluginCheckout,
  listenInProcess,
  listeningChild,
  LOCKFILES,
  nodeNx,
  nx,
  nxEntry,
  nxPackageCopy,
  OBSERVATION_MS,
  openClient,
  ping,
  pluginInference,
  PROBE,
  processEntry,
  projectGraph,
  quietAfter,
  readyDaemon,
  RECONNECT_WINDOW_MS,
  recordPath,
  recordedPid,
  replacementAfter,
  repositoryRoot,
  requestOnce,
  restarted,
  restartedHeld,
  startDaemon,
  startKeptDaemon,
  stopChild,
  stoppedForWatcher,
  untilServing,
  watchClient,
  watchUntil,
};
export type { Daemon, DaemonRecord, ShownProject };
