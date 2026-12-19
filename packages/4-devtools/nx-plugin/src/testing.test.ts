import { expect, it } from 'bun:test';
import { execFileSync } from 'node:child_process';
import { closeSync, constants, existsSync, lstatSync, openSync } from 'node:fs';
import { mkdir, mkdtemp, readdir, readFile, readlink, realpath, rm, symlink, writeFile } from 'node:fs/promises';
import { createConnection, createServer, type Server } from 'node:net';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import fc from 'fast-check';
import { guardEvent } from './__tests__/counted-cargo.js';
import { fixtureNxEnv, nxFixtureRoot, withNxFixture } from './__tests__/fixture-nx-env.js';
import {
  awaitExit,
  bindListener,
  claimRefusingPort,
  daemonStoppedForWatcher,
  fixtureSocketDirectory,
  isRunning,
  NX_LONGEST_SOCKET_NAME,
  nxDaemonProcesses,
  ownedFixtureRoot,
  ownedWorkspaceSocketDirectory,
  type ProcessEntry,
  processesOf,
  processTree,
  publishFixtureSocketDirectory,
  retireFixtureSocketDirectory,
  socketNamespace,
  stopNxDaemon,
  terminate,
  walkTree,
  withDescendants,
} from './testing.js';

const repositoryRoot = join(import.meta.dir, '../../../..');

/**
 * Make `workspace` an Nx workspace and start its daemon. The daemon and every
 * process it started, once `nx daemon --start` has returned with it up.
 */
async function startDaemon(
  workspace: string,
  socketDirectory: string,
  environment: Record<string, string> = {},
): Promise<ProcessEntry[]> {
  await mkdir(workspace, { recursive: true });
  await writeFile(join(workspace, 'package.json'), '{"name":"daemon-fixture","private":true}\n');
  await writeFile(join(workspace, '.gitignore'), 'node_modules\n.nx\n');
  await writeFile(join(workspace, 'nx.json'), '{}\n');
  await symlink(join(repositoryRoot, 'node_modules'), join(workspace, 'node_modules'), 'dir');
  expect(Bun.spawnSync(['git', 'init', '--quiet', workspace]).exitCode).toBe(0);
  const child = Bun.spawn(['bun', join(repositoryRoot, 'node_modules/.bin/nx'), 'daemon', '--start'], {
    cwd: workspace,
    env: { ...fixtureNxEnv(workspace, socketDirectory), NX_DAEMON: 'true', ...environment },
    stdout: 'pipe',
    stderr: 'pipe',
  });
  const [code, stdout, stderr] = await Promise.all([
    child.exited,
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
  ]);
  expect(code, stdout + stderr).toBe(0);
  const daemon = await nxDaemonProcesses(workspace);
  expect(daemon, stdout + stderr).not.toEqual([]);
  return daemon;
}

/** Which of `processes` still run, zombies (already exited) aside. */
async function stillRunning(processes: readonly ProcessEntry[]): Promise<string[]> {
  const listed = await processesOf(processes.map((entry) => entry.pid));
  return listed.filter((entry) => !entry.stat.startsWith('Z')).map((entry) => `${entry.pid} ${entry.command}`);
}

it('lists a process once when it descends from another of the pids it is asked about', () => {
  const table: ProcessEntry[] = [
    { pid: 1, ppid: 0, stat: 'Ss', command: 'launchd' },
    { pid: 10, ppid: 1, stat: 'Ss', command: 'sh -c sleep 600 & wait' },
    { pid: 11, ppid: 10, stat: 'S', command: 'sleep 600' },
    { pid: 12, ppid: 11, stat: 'S', command: 'sleep 1' },
    { pid: 20, ppid: 1, stat: 'S', command: 'bystander' },
  ];

  expect(
    withDescendants(table, [11, 10])
      .map((entry) => entry.pid)
      .sort((a, b) => a - b),
  ).toEqual([10, 11, 12]);
});

it('walks the children it is given down from its roots, each pid once and roots first', async () => {
  // 13 lists 10 as its child: a reused pid, which must end the walk rather than loop it.
  const children = new Map<number, number[]>([
    [10, [11, 12]],
    [11, [13]],
    [12, []],
    [13, [10]],
  ]);
  const asked: number[][] = [];
  const walked = await walkTree([10, 10, 11], async (parents) => {
    asked.push([...parents]);
    return parents.flatMap((pid) => children.get(pid) ?? []);
  });
  expect(walked).toEqual([10, 11, 12, 13]);
  // Each generation asks only for the pids it added, and none is asked about twice.
  expect(asked).toEqual([
    [10, 11],
    [12, 13],
  ]);
  // A root that no longer runs has no children, and is kept for whoever reads the processes to drop.
  expect(await walkTree([99], async () => [])).toEqual([99]);
  expect(await walkTree([], async () => [1])).toEqual([]);
});

it('walks exactly the processes a table says descend from its roots', async () => {
  // A forest: each pid's parent is a lower pid or none, as a process table's parent links are.
  const forest = fc
    .array(fc.nat(), { minLength: 1, maxLength: 40 })
    .map((links) => links.map((link, index) => ({ pid: index + 1, ppid: link % (index + 1) })));
  await fc.assert(
    fc.asyncProperty(forest, fc.array(fc.nat(), { maxLength: 5 }), async (rows, picks) => {
      const table: ProcessEntry[] = rows.map((row) => ({ ...row, stat: 'S', command: `p${row.pid}` }));
      const roots = picks.map((pick) => (pick % rows.length) + 1);
      const walked = await walkTree(roots, async (parents) =>
        table.filter((entry) => parents.includes(entry.ppid)).map((entry) => entry.pid),
      );
      expect(new Set(walked).size).toBe(walked.length);
      expect([...walked].sort((a, b) => a - b)).toEqual(
        withDescendants(table, roots)
          .map((entry) => entry.pid)
          .sort((a, b) => a - b),
      );
    }),
  );
});

it('lists a spawned tree from its root, leaving its parent and siblings out', async () => {
  const sibling = Bun.spawn(['sleep', '600'], { stdout: 'ignore', stderr: 'ignore' });
  const root = Bun.spawn(['sh', '-c', 'sleep 600 & echo $!; wait'], { stdout: 'pipe', stderr: 'ignore' });
  let grandchild = 0;
  try {
    const reader = root.stdout.getReader();
    const decoder = new TextDecoder();
    let output = '';
    while (!output.includes('\n')) {
      const next = await reader.read();
      if (next.done) throw new Error(`the tree's root exited before it named its child: ${output}`);
      output += decoder.decode(next.value);
    }
    reader.releaseLock();
    grandchild = Number(output.trim());
    const tree = await processTree([root.pid]);
    expect(tree.map((entry) => [entry.pid, entry.ppid])).toEqual([
      [root.pid, process.pid],
      [grandchild, root.pid],
    ]);
    const own = (await processTree([process.pid])).map((entry) => entry.pid);
    expect(own[0]).toBe(process.pid);
    expect(own).toEqual(expect.arrayContaining([sibling.pid, root.pid, grandchild]));
    // Only the named processes are read, and one that has gone is not listed.
    expect((await processesOf([sibling.pid])).map((entry) => entry.command)).toEqual(['sleep 600']);
    sibling.kill('SIGKILL');
    await sibling.exited;
    expect(await processesOf([sibling.pid])).toEqual([]);
  } finally {
    sibling.kill('SIGKILL');
    if (grandchild > 0) terminate(grandchild, 'SIGKILL');
    root.kill('SIGKILL');
    await Promise.all([sibling.exited, root.exited]);
  }
});

it('stops the Nx daemon of a fixture whose body throws, and deletes its socket alias and root', async () => {
  let root = '';
  let alias = '';
  let daemon: ProcessEntry[] = [];
  const thrown = withNxFixture('throwing-body-', async (fixture) => {
    root = fixture.root;
    alias = dirname(fixture.socketDirectory);
    expect(lstatSync(alias).isSymbolicLink()).toBe(true);
    daemon = await startDaemon(fixture.workspace, fixture.socketDirectory);
    throw new Error('the fixture body failed on purpose');
  });

  await expect(thrown).rejects.toThrow('the fixture body failed on purpose');
  expect(daemon).not.toEqual([]);
  expect(await stillRunning(daemon)).toEqual([]);
  expect(existsSync(root)).toBe(false);
  expect(lstatSync(alias, { throwIfNoEntry: false })).toBeUndefined();
});

it('stops a recorded daemon and its tree, and signals nothing it finds only by census', async () => {
  await withNxFixture('daemon-orphan-', async (fixture) => {
    const { workspace } = fixture;
    const record = join(workspace, '.nx', 'workspace-data', 'd', 'server-process.json');
    for (const recorded of [false, true]) {
      const phase = recorded ? 'recorded' : 'unrecorded';
      const pidFile = join(workspace, `${phase}-orphan.pid`);
      const workerFile = join(workspace, `${phase}-worker.pid`);
      // The daemon's last act starts an orphan that leaves the daemon's tree, so only the job's supervisor
      // may end it: the fixture leaves it running.
      const daemon = Bun.spawn(
        [
          'sh',
          '-c',
          `trap 'sleep 60 & echo $! > "$1"; exit 0' TERM; sleep 3600 & echo $! > "$2"; echo ready; wait`,
          'sh',
          pidFile,
          workerFile,
        ],
        { cwd: workspace, stdout: 'pipe', stderr: 'ignore' },
      );
      try {
        const reader = daemon.stdout.getReader();
        const decoder = new TextDecoder();
        let output = '';
        while (!output.includes('ready\n')) {
          const next = await reader.read();
          if (next.done) {
            throw new Error(`stand-in daemon exited before it was ready: ${output}`);
          }
          output += decoder.decode(next.value);
        }
        reader.releaseLock();
        if (recorded) {
          await mkdir(dirname(record), { recursive: true });
          await writeFile(record, JSON.stringify({ processId: daemon.pid }));
        } else {
          expect(existsSync(record)).toBe(false);
        }
        let stopCalls = 0;
        await stopNxDaemon(workspace, async () => {
          stopCalls += 1;
          terminate(daemon.pid);
          await daemon.exited;
        });
        expect(stopCalls).toBe(recorded ? 1 : 0);
        // The orphan's trap wrote its pid before the daemon exited. It was started after stopNxDaemon
        // signalled the daemon, so it is outside the daemon's tree and must survive.
        const orphan = existsSync(pidFile) ? Number(await readFile(pidFile, 'utf8')) : 0;
        if (recorded) {
          expect(orphan).toBeGreaterThan(0);
          expect(isRunning(orphan)).toBe(true);
          // The worker was in the daemon's tree before the stop, so stopNxDaemon ended it.
          const worker = Number(await readFile(workerFile, 'utf8'));
          // A zombie has exited already; a signal probe would still count it as running.
          const live = (await processesOf([worker])).filter((entry) => !entry.stat.startsWith('Z'));
          expect(live).toEqual([]);
        }
      } finally {
        // Assert before retiring this probe, but release every real child on a failed oracle too.
        terminate(daemon.pid);
        await daemon.exited;
        const owned = [];
        for (const file of [workerFile, pidFile]) {
          const pid = existsSync(file) ? Number(await readFile(file, 'utf8')) : 0;
          if (pid > 0) {
            owned.push(pid);
            terminate(pid);
          }
        }
        await awaitExit(await processTree(owned), `orphan probe of ${workspace}`);
      }
    }
  });
});

it('keeps its socket namespace out of the files a fixture daemon reads, though the workspace ignores nothing', async () => {
  await withNxFixture('socket-namespace-fifo-', async ({ workspace, socketDirectory }) => {
    // No .gitignore, as in task-results.test.ts: only the fixture keeps its .nx/sockets out of Nx's files.
    await writeFile(join(workspace, 'package.json'), '{"name":"socket-namespace-fifo","private":true}\n');
    await writeFile(join(workspace, 'nx.json'), '{}\n');
    await symlink(join(repositoryRoot, 'node_modules'), join(workspace, 'node_modules'), 'dir');
    const env = { ...fixtureNxEnv(workspace, socketDirectory), NX_DAEMON: 'true' };
    const showProjects = async (what: string) => {
      const child = Bun.spawn(['bun', join(repositoryRoot, 'node_modules/.bin/nx'), 'show', 'projects', '--json'], {
        cwd: workspace,
        env,
        stdout: 'pipe',
        stderr: 'pipe',
      });
      let output = '';
      const read = async (stream: ReadableStream<Uint8Array>) => {
        for await (const chunk of stream) output += new TextDecoder().decode(chunk);
      };
      const code = await guardEvent(
        Promise.all([child.exited, read(child.stdout), read(child.stderr)]).then(([exited]) => exited),
        what,
        () => output,
      );
      expect(code, output).toBe(0);
    };
    await showProjects('the daemon to start and answer');
    // The run CPU pool's jobserver (executors/bounded-exec/cpu-pool.ts): a fifo in a directory of the socket namespace,
    // its write end held open for the pool's life, so a reader of it blocks until the pool ends.
    const pool = await mkdtemp(join(dirname(socketDirectory), 'cpu-pool-'));
    execFileSync('mkfifo', ['-m', '600', join(pool, 'j')]);
    const jobserver = openSync(join(pool, 'j'), constants.O_RDWR);
    try {
      await showProjects('the daemon to answer with a held jobserver fifo in its socket namespace');
    } finally {
      closeSync(jobserver);
    }
  });
});

it('binds and connects through its short alias without granting the long fixture root a socket namespace', async () => {
  let alias = '';
  await withNxFixture('short-socket-boundary-'.padEnd(100, 'x'), async ({ workspace, socketDirectory }) => {
    alias = dirname(socketDirectory);
    const socket = join(socketDirectory, NX_LONGEST_SOCKET_NAME);
    // The physical leaf is too long for Nx to bind, so only the alias can make this pass.
    expect(Buffer.byteLength(join(workspace, '.nx', 'sockets', 'nx', NX_LONGEST_SOCKET_NAME))).toBeGreaterThan(95);
    expect(Buffer.byteLength(socket)).toBeLessThanOrEqual(95);
    expect(lstatSync(alias).isSymbolicLink()).toBe(true);
    expect(dirname(alias)).toBe(socketNamespace().directory);
    await mkdir(socketDirectory);
    expect(await realpath(socketDirectory)).toBe(join(workspace, '.nx', 'sockets', 'nx'));
    const server = createServer((client) => client.end('owned-socket-ok'));
    try {
      await new Promise<void>((resolve, reject) => {
        server.once('error', reject);
        server.listen(socket, resolve);
      });
      const received = await new Promise<string>((resolve, reject) => {
        const client = createConnection(socket);
        let text = '';
        client.on('data', (bytes) => {
          text += bytes.toString();
        });
        client.once('error', reject);
        client.once('end', () => resolve(text));
      });
      expect(received).toBe('owned-socket-ok');
    } finally {
      if (server.listening) {
        await new Promise<void>((resolve, reject) => {
          server.close((error) => (error === undefined ? resolve() : reject(error)));
        });
      }
    }
  });
  // The fixture's retirement unlinked its alias.
  expect(lstatSync(alias, { throwIfNoEntry: false })).toBeUndefined();
});

it('publishes no alias for a workspace outside its own fixture run, or one named through a link', async () => {
  const unowned = await realpath(await mkdtemp(join(tmpdir(), 'socket-unowned-')));
  const root = await nxFixtureRoot('socket-linked-');
  const linked = join(root, 'linked');
  try {
    await mkdir(join(root, 'real'));
    await symlink(join(root, 'real'), linked, 'dir');
    for (const workspace of [unowned, linked]) {
      await expect(publishFixtureSocketDirectory(workspace)).rejects.toThrow(
        'not a physical workspace in a fixture run this process owns',
      );
      expect(existsSync(join(workspace, '.nx'))).toBe(false);
      expect(lstatSync(dirname(fixtureSocketDirectory(workspace)), { throwIfNoEntry: false })).toBeUndefined();
    }
  } finally {
    await rm(unowned, { recursive: true });
    await rm(root, { recursive: true });
  }
});

it('refuses a symlinked socket-state ancestor before writing outside the fixture', async () => {
  const root = await nxFixtureRoot('socket-escape-boundary-');
  const foreign = await mkdtemp(join(tmpdir(), 'socket-foreign-boundary-'));
  try {
    await symlink(foreign, join(root, '.nx'), 'dir');
    await expect(publishFixtureSocketDirectory(root)).rejects.toThrow(
      'is not a real directory in its physical workspace',
    );
    expect(existsSync(join(foreign, 'sockets'))).toBe(false);
    expect(lstatSync(dirname(fixtureSocketDirectory(root)), { throwIfNoEntry: false })).toBeUndefined();
  } finally {
    await rm(root, { recursive: true });
    await rm(foreign, { recursive: true });
  }
});

it('neither uses nor removes a retargeted alias or a colliding directory at its alias name', async () => {
  const root = await nxFixtureRoot('socket-collision-');
  const foreign = await realpath(await mkdtemp(join(tmpdir(), 'socket-collision-foreign-')));
  const alias = dirname(fixtureSocketDirectory(root));
  try {
    await symlink(foreign, alias, 'dir');
    await expect(publishFixtureSocketDirectory(root)).rejects.toThrow('does not name its owned target');
    await expect(retireFixtureSocketDirectory(root)).rejects.toThrow('does not name its owned target');
    await expect(ownedWorkspaceSocketDirectory(root, 'a')).rejects.toThrow('does not name its owned target');
    expect(await readlink(alias)).toBe(foreign);
    expect(await readdir(foreign)).toEqual([]);
    await rm(alias);

    await mkdir(alias);
    await writeFile(join(alias, 'kept'), 'kept\n');
    await expect(publishFixtureSocketDirectory(root)).rejects.toThrow('does not name its owned target');
    await expect(retireFixtureSocketDirectory(root)).rejects.toThrow('does not name its owned target');
    expect(lstatSync(alias).isDirectory()).toBe(true);
    expect(await readFile(join(alias, 'kept'), 'utf8')).toBe('kept\n');
  } finally {
    await rm(alias, { recursive: true, force: true });
    await rm(root, { recursive: true });
    await rm(foreign, { recursive: true });
  }
});

it('refuses a socket namespace too long for Nx before publishing anything', async () => {
  const root = await nxFixtureRoot('socket-length-');
  const namespace = join(root, 'namespace-'.padEnd(80, 'x'));
  await mkdir(namespace);
  const outer = Object.fromEntries(
    ['NX_SOCKET_DIR', 'COWSHED_RUNTIME_LINK', 'TMPDIR'].map((name) => [name, process.env[name]]),
  );
  // Only the temp directory is left to fall back to, and it is too long.
  delete process.env.NX_SOCKET_DIR;
  delete process.env.COWSHED_RUNTIME_LINK;
  process.env.TMPDIR = namespace;
  try {
    expect(socketNamespace().directory).toBe(namespace);
    await expect(publishFixtureSocketDirectory(root)).rejects.toThrow('over the 95 a Unix socket may have');
    expect(existsSync(join(root, '.nx'))).toBe(false);
    expect(await readdir(namespace)).toEqual([]);
  } finally {
    for (const [name, value] of Object.entries(outer)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
    await rm(root, { recursive: true });
  }
});

it('starts and connects to a fixture daemon through owned short aliases with a long private TMPDIR', async () => {
  await withNxFixture('long-tmp-socket-', async ({ workspace, socketDirectory }) => {
    const privateTemp = join(workspace, 'private-temp-'.padEnd(110, 'x'));
    await mkdir(privateTemp);
    expect(Buffer.byteLength(join(privateTemp, NX_LONGEST_SOCKET_NAME))).toBeGreaterThan(95);
    const daemon = await startDaemon(workspace, socketDirectory, { TMPDIR: privateTemp });
    const alias = dirname(socketDirectory);
    expect(lstatSync(alias).isSymbolicLink()).toBe(true);
    expect(lstatSync(socketDirectory).isDirectory()).toBe(true);
    expect(lstatSync(socketDirectory).isSymbolicLink()).toBe(false);
    expect(await realpath(socketDirectory)).toBe(join(workspace, '.nx', 'sockets', 'nx'));
    expect(Buffer.byteLength(join(socketDirectory, NX_LONGEST_SOCKET_NAME))).toBeLessThanOrEqual(95);
    const slot = await ownedWorkspaceSocketDirectory(workspace, 'a');
    expect(slot).toBe(join(alias, 'a'));
    expect(await realpath(slot)).toBe(join(workspace, '.nx', 'sockets', 'a'));
    expect(lstatSync(slot).isSymbolicLink()).toBe(false);
    expect(Buffer.byteLength(join(slot, NX_LONGEST_SOCKET_NAME))).toBeLessThanOrEqual(95);
    await expect(ownedWorkspaceSocketDirectory(workspace, 'a')).rejects.toThrow('EEXIST');
    await rm(slot, { recursive: true });
    const client = Bun.spawn(['bun', join(repositoryRoot, 'node_modules/.bin/nx'), 'show', 'projects', '--json'], {
      cwd: workspace,
      env: { ...fixtureNxEnv(workspace, socketDirectory), NX_DAEMON: 'true', TMPDIR: privateTemp },
      stdout: 'pipe',
      stderr: 'pipe',
    });
    const [code, stdout, stderr] = await Promise.all([
      client.exited,
      new Response(client.stdout).text(),
      new Response(client.stderr).text(),
    ]);
    expect(code, stdout + stderr).toBe(0);
    expect(JSON.parse(stdout)).toEqual([]);
    // The client reached the daemon through the alias, and the daemon answered it: under host load with a stop for its
    // lost watcher probe, which removes its record (specs/cowshed/16_build_volumes.md, "A daemon answers from the files
    // as they are"). No record is then left to compare.
    if ((await daemonStoppedForWatcher({ command: stdout + stderr })) !== undefined) return;
    const record = JSON.parse(
      await readFile(join(workspace, '.nx', 'workspace-data', 'd', 'server-process.json'), 'utf8'),
    );
    expect(daemon.some(({ pid }) => pid === record.processId)).toBe(true);
    expect(await stillRunning(daemon)).not.toEqual([]);
  });
});

/**
 * The alias a killed fixture leaves: what {@link publishFixtureSocketDirectory} makes, planted for a workspace in
 * another process's run, which this process may not publish for. `workspace` itself is not made.
 */
async function plantSocketAlias(workspace: string): Promise<string> {
  const directory = fixtureSocketDirectory(workspace);
  await symlink(join(workspace, '.nx', 'sockets'), dirname(directory), 'dir');
  return directory;
}

it('deletes a dead run and its socket aliases without signalling what still works there, and nothing of a live run', async () => {
  // A suite of its own, so this process's first fixture of it is the one that sweeps.
  const suite = `sweep-regression-${process.pid}`;
  const suiteDirectory = join(await realpath(tmpdir()), 'smoothbricks-fixtures', suite);
  // A pid that names no process: one this test started and saw exit.
  const exited = Bun.spawn(['true']);
  await exited.exited;
  const deadRun = join(suiteDirectory, `run-${exited.pid}`);
  // A run whose owner is alive: the process that started this test.
  const liveRun = join(suiteDirectory, `run-${process.ppid}`);
  const abandoned = join(deadRun, 'abandoned-fixture');
  const kept = join(liveRun, 'live-fixture');
  // A fixture of the dead run whose workspace is already gone: only its alias is left.
  const vanished = join(deadRun, 'vanished-fixture');
  await mkdir(join(kept, '.nx', 'sockets'), { recursive: true });
  await mkdir(join(abandoned, '.nx', 'sockets'), { recursive: true });
  const abandonedDirectory = await plantSocketAlias(abandoned);
  const abandonedAlias = dirname(abandonedDirectory);
  const keptAlias = dirname(await plantSocketAlias(kept));
  const vanishedAlias = dirname(await plantSocketAlias(vanished));
  // A stand-in for a helper process (watcher, client) working in the dead run's root. The sweep deletes
  // the run but signals nothing there, so the helper survives it.
  const helper = Bun.spawn(['sleep', '600'], { cwd: abandoned });
  const bystander = Bun.spawn(['sleep', '600'], { cwd: kept });
  try {
    const fresh = await ownedFixtureRoot(tmpdir(), suite, 'fresh-');

    expect(helper.exitCode).toBeNull();
    expect(helper.signalCode).toBeNull();
    expect(isRunning(helper.pid)).toBe(true);
    expect(existsSync(deadRun)).toBe(false);
    expect(lstatSync(abandonedAlias, { throwIfNoEntry: false })).toBeUndefined();
    expect(lstatSync(vanishedAlias, { throwIfNoEntry: false })).toBeUndefined();
    expect(bystander.exitCode).toBeNull();
    expect(bystander.signalCode).toBeNull();
    expect(existsSync(kept)).toBe(true);
    expect(lstatSync(keptAlias).isSymbolicLink()).toBe(true);
    expect(await realpath(keptAlias)).toBe(join(await realpath(kept), '.nx', 'sockets'));
    expect(fresh.startsWith(join(suiteDirectory, `run-${process.pid}`, 'fresh-'))).toBe(true);
  } finally {
    for (const pid of [helper.pid, bystander.pid]) {
      terminate(pid);
    }
    await Promise.all([helper.exited, bystander.exited]);
    for (const workspace of [abandoned, kept, vanished]) {
      await retireFixtureSocketDirectory(workspace);
    }
    await rm(suiteDirectory, { recursive: true, force: true });
  }
});

it('deletes every run it owns when the process is signalled, signals nothing it finds there, then dies of the signal', async () => {
  const suite = `signal-regression-${process.pid}`;
  const suiteDirectory = join(await realpath(tmpdir()), 'smoothbricks-fixtures', suite);
  // A second parent for the same suite: the owner holds a run in each, and one signal has to reclaim both.
  const otherParent = await mkdtemp(join(await realpath(tmpdir()), 'signal-regression-parent-'));
  const otherSuiteDirectory = join(otherParent, 'smoothbricks-fixtures', suite);
  const script = join(suiteDirectory, 'owner.ts');
  await mkdir(suiteDirectory, { recursive: true });
  // A detached stand-in for a fixture daemon in each run: its own session, and outside every tree the
  // owner holds, so the owner leaves it to the job's supervisor. The interval
  // keeps the owner alive until it is signalled.
  await writeFile(
    script,
    `import { spawn } from 'node:child_process';
import { tmpdir } from 'node:os';
import { ownedFixtureRoot } from ${JSON.stringify(join(import.meta.dir, 'testing.ts'))};
const helpers = [];
for (const parent of [tmpdir(), ${JSON.stringify(otherParent)}]) {
  const root = await ownedFixtureRoot(parent, ${JSON.stringify(suite)}, 'signalled-');
  const helper = spawn('sleep', ['600'], { cwd: root, detached: true, stdio: 'ignore' });
  helper.unref();
  helpers.push(helper.pid);
}
console.log('READY ' + helpers.join(' '));
setInterval(() => {}, 1 << 30);
`,
  );
  const owner = Bun.spawn([process.execPath, script], { stdout: 'pipe', stderr: 'pipe' });
  let helpers: number[] = [];
  try {
    const reader = owner.stdout.getReader();
    const decoder = new TextDecoder();
    let printed = '';
    while (helpers.length === 0) {
      const chunk = await reader.read();
      if (chunk.done) throw new Error(`the owner exited before it was ready: ${printed}`);
      printed += decoder.decode(chunk.value, { stream: true });
      helpers = /^READY (\d+) (\d+)$/m.exec(printed)?.slice(1).map(Number) ?? [];
    }
    for (const helper of helpers) {
      expect(isRunning(helper)).toBe(true);
    }
    // One run for each parent, though both name one suite.
    const runs = [suiteDirectory, otherSuiteDirectory].map((directory) => join(directory, `run-${owner.pid}`));
    for (const run of runs) {
      expect(existsSync(run), run).toBe(true);
    }

    owner.kill('SIGTERM');
    await owner.exited;

    expect(owner.signalCode, await new Response(owner.stderr).text()).toBe('SIGTERM');
    for (const helper of helpers) {
      expect(isRunning(helper)).toBe(true);
    }
    for (const run of runs) {
      expect(existsSync(run), run).toBe(false);
    }
  } finally {
    for (const helper of helpers) terminate(helper);
    await awaitExit(
      helpers.map((pid) => ({ pid, ppid: 0, stat: '', command: 'sleep 600' })),
      'signal regression helpers',
    );
    owner.kill('SIGKILL');
    await owner.exited;
    await rm(suiteDirectory, { recursive: true, force: true });
    await rm(otherParent, { recursive: true, force: true });
  }
});

/** A loopback listener on `port` (0: the kernel's choice); rejects with the bind's own error. */
function listenOn(port: number): Promise<Server> {
  const { promise, resolve, reject } = Promise.withResolvers<Server>();
  const server = createServer((socket) => socket.destroy());
  server.once('error', reject);
  server.listen(port, '127.0.0.1', () => {
    server.off('error', reject);
    resolve(server);
  });
  return promise;
}

function portOf(server: Server): number {
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error(`not a TCP listener: ${String(address)}`);
  return address.port;
}

function closeServer(server: Server): Promise<void> {
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  server.close((error) => (error ? reject(error) : resolve()));
  return promise;
}

it('hands out a refusing port that no listener takes while it is held, and that nothing holds', async () => {
  await using refused = await claimRefusingPort();
  // In a block, a lowest-first scan over every offset would reach the session port before most service ports.
  const servers: Server[] = [];
  try {
    for (let count = 0; count < 4; count += 1) servers.push(await bindListener(listenOn));
    expect(servers.map(portOf)).not.toContain(refused.port);
  } finally {
    await Promise.all(servers.map(closeServer));
  }
  // Nothing listens on it, so a connect is refused.
  const { promise: refusal, resolve } = Promise.withResolvers<unknown>();
  const client = createConnection(refused.port, '127.0.0.1');
  client.once('connect', () => resolve('connected'));
  client.once('error', (error) => resolve('code' in error ? error.code : error.message));
  expect(await refusal).toBe('ECONNREFUSED');
  client.destroy();
  // And nothing holds it, not even a socket bound and never listening (on macOS a black hole, not a refusal): its
  // claimant binds it itself.
  await closeServer(await listenOn(refused.port));
});
