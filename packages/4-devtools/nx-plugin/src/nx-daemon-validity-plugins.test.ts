import { expect, it } from 'bun:test';
import { spawn, spawnSync } from 'node:child_process';
import { mkdir, readFile, symlink, unlink, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import typia from 'typia';
import { guardEvent } from './__tests__/counted-cargo.js';
import { fixtureNxEnv, withNxFixture } from './__tests__/fixture-nx-env.js';
import {
  assertNotServed,
  cjsLocalHelper,
  cjsLocalPlugin,
  type Daemon,
  daemonRecord,
  daemonStart,
  ESM_BRIDGE,
  ESM_LOCAL_PLUGIN,
  esmLocalHelper,
  FIXTURE_WORKSPACE,
  fixtureWorkspace,
  LINKED_CENSUS,
  linkedPluginCheckout,
  nodeNx,
  nx,
  nxEntry,
  OBSERVATION_MS,
  ping,
  pluginInference,
  PROBE,
  readyDaemon,
  recordedPid,
  recordPath,
  replacementAfter,
  repositoryRoot,
  requestOnce,
  restarted,
  type ShownProject,
  startDaemon,
  stopChild,
  stoppedForWatcher,
  watchClient,
} from './__tests__/nx-daemon-validity.js';
import { whenFound } from './path-change.js';
import { awaitExit, isRunning } from './testing.js';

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
