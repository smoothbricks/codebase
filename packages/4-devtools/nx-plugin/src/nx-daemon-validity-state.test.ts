import { expect, it } from 'bun:test';
import { readFile, rm, symlink, unlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fixtureNxEnv, withNxFixture } from './__tests__/fixture-nx-env.js';
import {
  acceptsConnections,
  assertNotServed,
  daemonRecord,
  FIXTURE_WORKSPACE,
  fixtureWorkspace,
  installedManifest,
  listeningChild,
  listenInProcess,
  nx,
  nxPackageCopy,
  ping,
  readyDaemon,
  recordedPid,
  recordPath,
  replacementAfter,
  requestOnce,
  startDaemon,
  stoppedForWatcher,
} from './__tests__/nx-daemon-validity.js';
import { awaitExit } from './testing.js';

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
