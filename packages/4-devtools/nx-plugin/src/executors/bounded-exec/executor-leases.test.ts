import { describe, expect, it } from 'bun:test';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import { mkdir, readdir, readFile, realpath, rm, writeFile } from 'node:fs/promises';
import { createServer, type Socket } from 'node:net';
import { userInfo } from 'node:os';
import { dirname, join } from 'node:path';
import { enclosingTreeMarker } from '@smoothbricks/cargo-retain/testing/outside-trees';
import { BOUNDED_TEST_IDLE_TIMEOUT_MS } from '../../bounded-test-policy.js';
import { ownedSocketDirectory } from '../../testing.js';
import {
  captureWrite,
  createWorkspace,
  exists,
  leaseAt,
  live,
  registerBoundedExecHooks,
  scriptedVolume,
  standInOwner,
  withOrdinaryTempWorkspace,
} from './__tests__/executor-helpers.js';
import { createProcessTreeKiller, runBoundedExec, type TempVolume } from './executor.js';
import { GATEWAY_SOCKET } from './gateway-lease.js';
import { createNoSpaceWatch } from './no-space.js';
import { type SubtreeOwner } from './owned-subtree.js';
import {
  ARCHIVES_KEPT,
  createHostCommands,
  createHostTaskDirectory,
  describeRamTempError,
  PRODUCTION,
  RAM_TEMP_CAPACITY_BYTES,
  type RamTempAcquisition,
  type RamTempError,
  ramTempPaths,
  RamTempVolume,
  recognizeHostLease,
} from './ram-temp.js';
import { readRecord } from './verdict.js';

describe('@smoothbricks/nx-plugin:bounded-exec (leases and scratch)', () => {
  registerBoundedExecHooks();

  it('runs the command with its RAM lease as TMPDIR, names held dead leases, and ends the lease after it exits', async () => {
    const workspace = await createWorkspace();
    const directory = join(workspace.root, 'lease');
    await mkdir(directory);
    const held = '/v/9-abcdef is kept: /v/9-abcdef/x.dmg (/dev/disk9) still attached from below it';
    const retained =
      '/v/8-ghijkl archived at /v/.archive/0001792505574623-8-ghijkl: kept until 2 newer archives replace it';
    const volume = scriptedVolume({
      ok: true,
      value: { kind: 'leased', lease: leaseAt(directory), held: [held], reaped: [], gaps: [], retained: [retained] },
    });

    const result = await runBoundedExec(
      { command: 'node -e "console.log(process.env.TMPDIR)"', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
      workspace.context,
      createProcessTreeKiller(),
      volume,
      null,
      undefined,
      await standInOwner(workspace.root),
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain(directory);
    expect(result.terminalOutput).toContain(`RAM temp volume: dead lease ${held}\n`);
    expect(result.terminalOutput).toContain(`RAM temp volume: dead lease ${retained}\n`);
    expect(volume.released).toEqual([directory]);
    // A passing run's scratch is not evidence anyone needs: the lease is released to be deleted. The handle's record
    // lands whenever the admission does, which no output line orders.
    expect(volume.order.filter((step) => !step.startsWith('record '))).toEqual([`release ${directory}`]);
  });

  it("releases a failed run's lease to be archived, and says where its scratch went", async () => {
    const workspace = await createWorkspace();
    const directory = join(workspace.root, 'lease');
    await mkdir(directory);
    const volume = scriptedVolume({
      ok: true,
      value: { kind: 'leased', lease: leaseAt(directory), held: [], reaped: [], gaps: [], retained: [] },
    });

    const result = await runBoundedExec(
      { command: 'node -e "process.exit(3)"', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
      workspace.context,
      createProcessTreeKiller(),
      volume,
      null,
      undefined,
      await standInOwner(workspace.root),
    );

    expect(result.success).toBe(false);
    expect(volume.order.filter((step) => !step.startsWith('record '))).toEqual([`release ${directory} (kept)`]);
    expect(result.terminalOutput).toContain(`RAM temp volume: lease ${directory} archived by the scripted volume\n`);
  });

  it.each(['as asked', 'under its peak waiter'] as const)(
    "retires what the command left running through its supervisor, names a dead task's retired subtree, then ends the lease: %s",
    async (shape) => {
      const workspace = await createWorkspace();
      const directory = join(workspace.root, 'lease');
      await mkdir(directory);
      const volume = scriptedVolume({
        ok: true,
        value: {
          kind: 'leased',
          lease: leaseAt(directory),
          held: [],
          reaped: ['4242 (nx)'],
          gaps: ['/v/9-abcdef: unobservedExit (pid 4243)'],
          retained: [],
        },
      });
      const leftover = join(workspace.root, 'leftover.pid');

      const result = await runBoundedExec(
        { command: `sleep 600 & echo $! > ${leftover}`, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        // A run that records its verdict runs its command under the peak waiter, which leads the command's group.
        shape === 'as asked'
          ? workspace.context
          : {
              ...workspace.context,
              record: { task: { id: 'app:test', hash: null }, directory: join(workspace.root, 'record') },
            },
        createProcessTreeKiller(),
        volume,
        null,
        undefined,
        await standInOwner(workspace.root),
      );

      const pid = Number(await readFile(leftover, 'utf8'));
      expect(result.success, result.terminalOutput).toBe(true);
      expect(result.terminalOutput).toContain(
        `cowshed: the supervisor stopped ${pid} (sleep), which the command left running\n`,
      );
      expect(await live([pid])).toEqual([]);
      expect(result.terminalOutput).toContain(
        "RAM temp volume: the supervisor stopped 4242 (nx), which a dead task's command left running\n",
      );
      expect(result.terminalOutput).toContain(
        "RAM temp volume: the supervisor's view of a dead task's command has a gap: /v/9-abcdef: unobservedExit (pid 4243)\n",
      );
      // The handle is recorded beside the lease once the supervisor admits the command, and the lease ends only after
      // the subtree it names was retired.
      expect(volume.order).toHaveLength(2);
      expect(volume.order[0]?.startsWith(`record ${directory} {"jobId":1,"index":`)).toBe(true);
      expect(volume.order[1]).toBe(`release ${directory}`);
    },
  );

  it("retires only the command's own subtree: a bystander working in its directory survives", async () => {
    const workspace = await createWorkspace();
    const leftover = join(workspace.root, 'leftover.pid');
    // No task started it; it only works where the command works, as an editor, an indexer or another job's process can.
    const bystander = spawn('sleep', ['600'], { cwd: workspace.root, detached: true, stdio: 'ignore' });
    const bystanderExited = once(bystander, 'exit');
    try {
      const bystanderPid = bystander.pid ?? 0;

      const result = await runBoundedExec(
        { command: `sleep 600 & echo $! > ${leftover}`, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        workspace.context,
        createProcessTreeKiller(),
        null,
        null,
        undefined,
        await standInOwner(workspace.root),
      );

      // After: the supervisor ends exactly what its tree records under the command, and the bystander is not in it.
      const pid = Number(await readFile(leftover, 'utf8'));
      expect(result.success, result.terminalOutput).toBe(true);
      expect(result.terminalOutput).toContain(
        `cowshed: the supervisor stopped ${pid} (sleep), which the command left running\n`,
      );
      expect(await live([pid])).toEqual([]);
      expect(await live([bystanderPid])).toEqual([bystanderPid]);
    } finally {
      bystander.kill('SIGKILL');
      await bystanderExited;
    }
  });

  it('takes no RAM lease without a supervisor to own what the command leaves, and says which path ran', async () => {
    const workspace = await createWorkspace();
    const directory = join(workspace.root, 'lease');
    const volume = scriptedVolume({
      ok: true,
      value: { kind: 'leased', lease: leaseAt(directory), held: [], reaped: [], gaps: [], retained: [] },
    });

    const result = await runBoundedExec(
      { command: `node -e 'console.log("tmp=" + process.env.TMPDIR)'`, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
      workspace.context,
      createProcessTreeKiller(),
      volume,
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain(
      "RAM temp volume not leased: no cowshed supervisor owns this command's processes (COWSHED_SUPERVISOR_SOCKET is unset)",
    );
    expect(result.terminalOutput).not.toContain(`tmp=${directory}`);
    expect(volume.order).toEqual([]);
  });

  it('runs a command the supervisor refused to admit, unowned, and says nothing will retire what it leaves', async () => {
    const workspace = await createWorkspace();
    const directory = join(workspace.root, 'lease');
    await mkdir(directory);
    const volume = scriptedVolume({
      ok: true,
      value: { kind: 'leased', lease: leaseAt(directory), held: [], reaped: [], gaps: [], retained: [] },
    });
    const marker = join(workspace.root, 'ran');

    const result = await runBoundedExec(
      { command: `touch ${marker}`, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
      workspace.context,
      createProcessTreeKiller(),
      volume,
      null,
      undefined,
      await standInOwner(workspace.root, { admission: 'notMember', retire: 'retire' }),
    );

    expect(result.success).toBe(true);
    expect(await exists(marker)).toBe(true);
    expect(result.terminalOutput).toContain(
      'cowshed: the command ran without an owned subtree (supervisor: notMember); nothing retires what it left running\n',
    );
    expect(volume.order).toEqual([`release ${directory}`]);
  });

  it('fails a run whose leftovers the supervisor client could not retire, and names why', async () => {
    const workspace = await createWorkspace();

    const result = await runBoundedExec(
      { command: 'node -e 0', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
      workspace.context,
      createProcessTreeKiller(),
      null,
      null,
      undefined,
      await standInOwner(workspace.root, { admission: 'admitted', retire: 'fail' }),
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain("cowshed: could not retire the command's processes: ");
    expect(result.terminalOutput).toContain('exited 1: stand-in: the supervisor socket is unreachable\n');
  });

  for (const unavailable of [
    { kind: 'unavailable', reason: 'unproven-owner', detail: 'the legacy marker does not prove gateway ownership' },
    { kind: 'unavailable', reason: 'gateway-unsupported', detail: 'the gateway does not serve ram-lease' },
    { kind: 'unavailable', reason: 'gateway-absent', detail: 'the owned gateway fixture socket is absent' },
  ] satisfies Extract<RamTempAcquisition, { kind: 'unavailable' }>[]) {
    for (const status of [0, 7]) {
      it(`uses owned ordinary scratch for ${unavailable.reason}, preserving command status ${status}`, async () => {
        await withOrdinaryTempWorkspace(async (workspace, ordinary) => {
          const volume = scriptedVolume({ ok: true, value: unavailable }, null, null, ordinary);
          const owner = await standInOwner(workspace.root);
          const evidenceAtRetirement: string[] = [];
          const supervised: SubtreeOwner = {
            rootArgv: (command) => owner.rootArgv(command),
            async retire(handle, graceMs) {
              const outcome = await owner.retire(handle, graceMs);
              const directory = await readFile(join(workspace.root, 'observed-tmpdir'), 'utf8');
              evidenceAtRetirement.push(await readFile(join(directory, 'command-evidence'), 'utf8'));
              return outcome;
            },
          };
          const record = { task: { id: 'optional:command', hash: null }, directory: join(workspace.root, 'verdict') };
          const result = await runBoundedExec(
            {
              command: 'node temp-probe.js',
              env: { PROBE_EXIT_CODE: String(status) },
              timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
            },
            { ...workspace.context, record },
            createProcessTreeKiller(),
            volume,
            null,
            undefined,
            supervised,
          );
          const directory = await readFile(join(workspace.root, 'observed-tmpdir'), 'utf8');
          expect(result.success, result.terminalOutput).toBe(status === 0);
          expect(dirname(directory)).toBe(ordinary);
          expect(enclosingTreeMarker(directory)).toBeNull();
          expect(directory).not.toStartWith(await realpath(join(workspace.root, 'ram3')));
          expect(result.terminalOutput).toContain(`actual-tmpdir=${directory}\n`);
          expect(result.terminalOutput).toContain(
            `RAM temp volume unavailable (${unavailable.reason}: ${unavailable.detail}); using owned ordinary TMPDIR ${directory}\n`,
          );
          expect(result.terminalOutput.match(/RAM temp volume unavailable/g)).toHaveLength(1);
          expect(result.terminalOutput).not.toContain('RAM temp volume: lease');
          expect(evidenceAtRetirement).toEqual(['command evidence\n']);
          expect(volume.order).toEqual([]);
          expect(volume.released).toEqual([]);
          expect((await readRecord(record.directory))?.verdict).toEqual(
            status === 0 ? { outcome: 'passed' } : { outcome: 'failed', exitCode: status, tests: [] },
          );
          if (status === 0) {
            expect(await exists(directory)).toBe(false);
            expect(result.terminalOutput).not.toContain('Ordinary temp directory retained');
          } else {
            expect(await readFile(join(directory, 'command-evidence'), 'utf8')).toBe('command evidence\n');
            expect(result.terminalOutput).toContain('Command exited with status 7:');
            expect(result.terminalOutput).toContain(
              `Ordinary temp directory retained at ${directory}: the run did not pass\n`,
            );
          }
        });
      });
    }
  }

  it("makes the user's ordinary scratch beside its RAM lock, outside every Git work tree and Cargo workspace", () => {
    const volume = new RamTempVolume(
      ramTempPaths(userInfo(), PRODUCTION),
      RAM_TEMP_CAPACITY_BYTES,
      createHostCommands(GATEWAY_SOCKET),
    );
    expect(volume.ordinaryParent).toBe('/private/tmp');
    expect(enclosingTreeMarker(volume.ordinaryParent)).toBeNull();
  });

  it('keeps an explicit target TMPDIR when optional RAM is unavailable without claiming its medium or cleaning it', async () => {
    await withOrdinaryTempWorkspace(async (workspace, ordinary) => {
      const target = join(workspace.root, 'target-temp');
      await mkdir(target);
      const volume = scriptedVolume(
        {
          ok: true,
          value: { kind: 'unavailable', reason: 'unproven-owner', detail: 'legacy marker' },
        },
        null,
        null,
        ordinary,
      );
      const result = await runBoundedExec(
        { command: 'node temp-probe.js', env: { TMPDIR: target }, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        workspace.context,
        createProcessTreeKiller(),
        volume,
        null,
        undefined,
        await standInOwner(workspace.root),
      );
      expect(result.success, result.terminalOutput).toBe(true);
      expect(await readFile(join(workspace.root, 'observed-tmpdir'), 'utf8')).toBe(target);
      expect(await readFile(join(target, 'command-evidence'), 'utf8')).toBe('command evidence\n');
      expect(await readdir(ordinary)).toEqual([]);
      expect(result.terminalOutput).toContain(`using target-provided TMPDIR ${target} (medium not inferred)\n`);
      expect(result.terminalOutput.match(/RAM temp volume unavailable/g)).toHaveLength(1);
      expect(result.terminalOutput).not.toContain('using owned ordinary TMPDIR');
      expect(volume.order).toEqual([]);
    });
  });

  for (const mode of ['admission-refused', 'retire-refused', 'retire-failed']) {
    it(`retains ordinary scratch when the command subtree is not retired: ${mode}`, async () => {
      await withOrdinaryTempWorkspace(async (workspace, ordinary) => {
        const volume = scriptedVolume(
          {
            ok: true,
            value: { kind: 'unavailable', reason: 'gateway-absent', detail: 'owned socket absent' },
          },
          null,
          null,
          ordinary,
        );
        const owner = await standInOwner(workspace.root, {
          admission: mode === 'admission-refused' ? 'notMember' : 'admitted',
          retire: mode === 'retire-failed' ? 'fail' : 'retire',
        });
        const supervised: SubtreeOwner =
          mode === 'retire-refused'
            ? {
                rootArgv: (command) => owner.rootArgv(command),
                retire: async () => ({ kind: 'refused', reason: 'jobEnded' }),
              }
            : owner;
        const result = await runBoundedExec(
          { command: 'node temp-probe.js', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
          workspace.context,
          createProcessTreeKiller(),
          volume,
          null,
          undefined,
          supervised,
        );
        const directory = await readFile(join(workspace.root, 'observed-tmpdir'), 'utf8');
        expect(result.success, result.terminalOutput).toBe(mode !== 'retire-failed');
        expect(await readFile(join(directory, 'command-evidence'), 'utf8')).toBe('command evidence\n');
        expect(result.terminalOutput).toContain(
          `Ordinary temp directory retained at ${directory}: the command subtree was not retired\n`,
        );
        expect(volume.order).toEqual([]);
      });
    });
  }

  it('refuses a missing ordinary scratch parent rather than using inherited RAM or another directory', async () => {
    await withOrdinaryTempWorkspace(async (workspace, ordinary) => {
      const missing = join(ordinary, 'missing');
      const volume = scriptedVolume(
        { ok: true, value: { kind: 'unavailable', reason: 'gateway-unsupported', detail: 'no ram-lease' } },
        null,
        null,
        missing,
      );
      const result = await runBoundedExec(
        { command: 'node temp-probe.js', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        workspace.context,
        createProcessTreeKiller(),
        volume,
        null,
        undefined,
        await standInOwner(workspace.root),
      );
      expect(result.success).toBe(false);
      expect(result.terminalOutput).toContain('gateway-unsupported: no ram-lease');
      expect(result.terminalOutput).toContain(`could not create ordinary scratch under ${missing}:`);
      expect(await exists(join(workspace.root, 'observed-tmpdir'))).toBe(false);
      expect(await readdir(ordinary)).toEqual([]);
      expect(volume.order).toEqual([]);
    });
  });

  it('keeps the inherited TMPDIR inside a sandbox and says so once', async () => {
    const workspace = await createWorkspace();
    const volume = scriptedVolume({ ok: true, value: { kind: 'sandboxed', detail: 'lock: EPERM' } });

    const result = await runBoundedExec(
      {
        command: `node -e 'console.log("tmp=" + process.env.TMPDIR)'`,
        timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        env: { TMPDIR: '/shed/tmp' },
      },
      workspace.context,
      createProcessTreeKiller(),
      volume,
      null,
      undefined,
      await standInOwner(workspace.root),
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('tmp=/shed/tmp');
    expect(result.terminalOutput.match(/RAM temp volume unavailable in this sandbox \(lock: EPERM\)/g)).toHaveLength(1);
    expect(volume.released).toEqual([]);
  });

  it('uses a per-task <lease>/<5> subdir under a host lease without probing the volume or lock, and deletes it on pass', async () => {
    const workspace = await createWorkspace();
    const mountpoint = join(workspace.root, 'ram3');
    const hostLease = join(mountpoint, 'hAb12c');
    await mkdir(hostLease, { recursive: true, mode: 0o700 });
    const previousTmpdir = process.env.TMPDIR;
    process.env.TMPDIR = hostLease;
    const volume: TempVolume = {
      mountpoint,
      ordinaryParent: workspace.root,
      acquire() {
        throw new Error('host lease task must never probe the volume or acquire a lease');
      },
      record() {
        throw new Error('host lease task must never record a volume lease handle');
      },
      release() {
        throw new Error('host lease task must never release a volume lease');
      },
      fullness() {
        throw new Error('host lease task must never probe volume fullness');
      },
      space() {
        throw new Error('host lease task must never probe volume space');
      },
    };
    try {
      const result = await runBoundedExec(
        {
          command:
            "node -e \"const fs = require('node:fs'); const p = require('node:path'); const d = process.env.TMPDIR; console.log('TMP=' + d); fs.mkdirSync(p.join(d, 'ro'), { mode: 0o500 });\"",
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        },
        workspace.context,
        createProcessTreeKiller(),
        volume,
        null,
        undefined,
        await standInOwner(workspace.root),
      );
      expect(result.success, result.terminalOutput).toBe(true);
      const match = /TMP=(\S+)/.exec(result.terminalOutput);
      expect(match?.[1]).toMatch(new RegExp(`^${hostLease}/[A-Za-z0-9]{5}$`));
      expect(await readdir(hostLease)).toEqual([]);
    } finally {
      if (previousTmpdir === undefined) delete process.env.TMPDIR;
      else process.env.TMPDIR = previousTmpdir;
    }
  });

  it.each([
    ['failed', 'node -e "process.exit(2)"', BOUNDED_TEST_IDLE_TIMEOUT_MS],
    ['timed-out', 'node -e "process.stdin.resume()"', 50],
    ['signalled', 'kill -KILL $$', BOUNDED_TEST_IDLE_TIMEOUT_MS],
  ] as const)(
    'leaves <lease>/<5> and writes <5>.failed with verdict %s when a host-lease task fails',
    async (expectedVerdict, command, timeoutMs) => {
      const workspace = await createWorkspace();
      const mountpoint = join(workspace.root, 'ram3');
      const hostLease = join(mountpoint, 'hXy98z');
      await mkdir(hostLease, { recursive: true, mode: 0o700 });
      const previousTmpdir = process.env.TMPDIR;
      process.env.TMPDIR = hostLease;
      const volume: TempVolume = {
        mountpoint,
        ordinaryParent: workspace.root,
        acquire() {
          throw new Error('host lease task must never probe the volume or acquire a lease');
        },
        record() {
          throw new Error('host lease task must never record a volume lease handle');
        },
        release() {
          throw new Error('host lease task must never release a volume lease');
        },
        fullness() {
          throw new Error('host lease task must never probe volume fullness');
        },
        space() {
          throw new Error('host lease task must never probe volume space');
        },
      };
      try {
        const result = await runBoundedExec(
          { command, timeoutMs, killAfterMs: 0 },
          workspace.context,
          createProcessTreeKiller(),
          volume,
          null,
          undefined,
          await standInOwner(workspace.root),
        );
        expect(result.success).toBe(false);
        const entries = (await readdir(hostLease)).sort();
        expect(entries).toHaveLength(2);
        const taskId = entries.find((entry) => /^[A-Za-z0-9]{5}$/.test(entry));
        expect(taskId).toBeDefined();
        const markerName = `${taskId}.failed`;
        expect(entries).toContain(markerName);
        const marker: unknown = JSON.parse(await readFile(join(hostLease, markerName), 'utf8'));
        expect(marker).toEqual({ version: 1, verdict: expectedVerdict, at: expect.any(Number) });
        expect(result.terminalOutput).toContain(join(hostLease, taskId ?? ''));
      } finally {
        if (previousTmpdir === undefined) delete process.env.TMPDIR;
        else process.env.TMPDIR = previousTmpdir;
      }
    },
  );

  it('writes <5>.failed with verdict unretired when subtree retirement fails in a host lease', async () => {
    const workspace = await createWorkspace();
    const mountpoint = join(workspace.root, 'ram3');
    const hostLease = join(mountpoint, 'hUn12r');
    await mkdir(hostLease, { recursive: true, mode: 0o700 });
    const previousTmpdir = process.env.TMPDIR;
    process.env.TMPDIR = hostLease;
    const volume: TempVolume = {
      mountpoint,
      ordinaryParent: workspace.root,
      acquire() {
        throw new Error('host lease task must never probe the volume or acquire a lease');
      },
      record() {
        throw new Error('host lease task must never record a volume lease handle');
      },
      release() {
        throw new Error('host lease task must never release a volume lease');
      },
      fullness() {
        throw new Error('host lease task must never probe volume fullness');
      },
      space() {
        throw new Error('host lease task must never probe volume space');
      },
    };
    try {
      const result = await runBoundedExec(
        { command: 'node -e "process.exit(0)"', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        workspace.context,
        createProcessTreeKiller(),
        volume,
        null,
        undefined,
        await standInOwner(workspace.root, { admission: 'admitted', retire: 'fail' }),
      );
      expect(result.success).toBe(false);
      const entries = (await readdir(hostLease)).sort();
      const taskId = entries.find((entry) => /^[A-Za-z0-9]{5}$/.test(entry));
      expect(taskId).toBeDefined();
      const marker: unknown = JSON.parse(await readFile(join(hostLease, `${taskId}.failed`), 'utf8'));
      expect(marker).toEqual({ version: 1, verdict: 'unretired', at: expect.any(Number) });
    } finally {
      if (previousTmpdir === undefined) delete process.env.TMPDIR;
      else process.env.TMPDIR = previousTmpdir;
    }
  });

  it('honors a target-provided env.TMPDIR over a host lease without probing or creating a task subdir', async () => {
    const workspace = await createWorkspace();
    const mountpoint = join(workspace.root, 'ram3');
    const hostLease = join(mountpoint, 'hTg12p');
    const targetTmp = join(workspace.root, 'target-tmp');
    await mkdir(hostLease, { recursive: true, mode: 0o700 });
    await mkdir(targetTmp, { recursive: true, mode: 0o700 });
    await writeFile(join(targetTmp, 'keep'), 'target owned');
    const previousTmpdir = process.env.TMPDIR;
    process.env.TMPDIR = hostLease;
    const volume: TempVolume = {
      mountpoint,
      ordinaryParent: workspace.root,
      acquire() {
        throw new Error('host lease task must never probe the volume or acquire a lease');
      },
      record() {
        throw new Error('host lease task must never record a volume lease handle');
      },
      release() {
        throw new Error('host lease task must never release a volume lease');
      },
      fullness() {
        throw new Error('host lease task must never probe volume fullness');
      },
      space() {
        throw new Error('host lease task must never probe volume space');
      },
    };
    try {
      const result = await runBoundedExec(
        {
          command: `node -e 'console.log("tmp=" + process.env.TMPDIR)'`,
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          env: { TMPDIR: targetTmp },
        },
        workspace.context,
        createProcessTreeKiller(),
        volume,
        null,
        undefined,
        await standInOwner(workspace.root),
      );
      expect(result.success, result.terminalOutput).toBe(true);
      expect(result.terminalOutput).toContain(`tmp=${targetTmp}`);
      expect(result.terminalOutput).toContain(`target-provided TMPDIR ${targetTmp}`);
      expect(await readdir(hostLease)).toEqual([]);
      expect(await readFile(join(targetTmp, 'keep'), 'utf8')).toBe('target owned');
    } finally {
      if (previousTmpdir === undefined) delete process.env.TMPDIR;
      else process.env.TMPDIR = previousTmpdir;
    }
  });

  it('isolates TMPDIR, GOTMPDIR, TEMP and TMP per host-lease task without touching GOCACHE and cleans leaked go-build* trees', async () => {
    const workspace = await createWorkspace();
    const mountpoint = join(workspace.root, 'ram3');
    const hostLease = join(mountpoint, 'hGo12c');
    const goCache = join(workspace.root, 'shared-gocache');
    await mkdir(hostLease, { recursive: true, mode: 0o700 });
    await mkdir(goCache, { recursive: true, mode: 0o700 });
    const previous = {
      TMPDIR: process.env.TMPDIR,
      GOTMPDIR: process.env.GOTMPDIR,
      TEMP: process.env.TEMP,
      TMP: process.env.TMP,
      GOCACHE: process.env.GOCACHE,
    };
    process.env.TMPDIR = hostLease;
    process.env.GOTMPDIR = hostLease;
    process.env.TEMP = hostLease;
    process.env.TMP = hostLease;
    process.env.GOCACHE = goCache;
    const volume: TempVolume = {
      mountpoint,
      ordinaryParent: workspace.root,
      acquire() {
        throw new Error('host lease task must never probe the volume or acquire a lease');
      },
      record() {
        throw new Error('host lease task must never record a volume lease handle');
      },
      release() {
        throw new Error('host lease task must never release a volume lease');
      },
      fullness() {
        throw new Error('host lease task must never probe volume fullness');
      },
      space() {
        throw new Error('host lease task must never probe volume space');
      },
    };
    try {
      const result = await runBoundedExec(
        {
          command: [
            'node -e "',
            "const fs = require('node:fs');",
            "const p = require('node:path');",
            'const e = process.env;',
            'console.log(JSON.stringify({ tmpdir: e.TMPDIR, gotmpdir: e.GOTMPDIR, temp: e.TEMP, tmp: e.TMP, gocache: e.GOCACHE }));',
            "const work = p.join(e.GOTMPDIR, 'go-build424242', 'b001');",
            'fs.mkdirSync(work, { recursive: true, mode: 0o700 });',
            "fs.writeFileSync(p.join(work, 'pkg.a'), 'compiled');",
            'fs.chmodSync(work, 0o500);',
            '"',
          ].join(' '),
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        },
        workspace.context,
        createProcessTreeKiller(),
        volume,
        null,
        undefined,
        await standInOwner(workspace.root),
      );
      expect(result.success, result.terminalOutput).toBe(true);
      const line = result.terminalOutput.split('\n').find((text) => text.startsWith('{'));
      if (line === undefined) throw new Error(`expected JSON env line in output: ${result.terminalOutput}`);
      const reported: unknown = JSON.parse(line);
      const tmpdirMatch = /"tmpdir":"([^"]+)"/.exec(line);
      expect(tmpdirMatch?.[1]).toMatch(new RegExp(`^${hostLease}/[A-Za-z0-9]{5}$`));
      const taskDir = tmpdirMatch?.[1];
      expect(reported).toEqual({
        tmpdir: taskDir,
        gotmpdir: taskDir,
        temp: taskDir,
        tmp: taskDir,
        gocache: goCache,
      });
      expect(await readdir(hostLease)).toEqual([]);
    } finally {
      for (const [key, value] of Object.entries(previous)) {
        if (value === undefined) delete process.env[key];
        else process.env[key] = value;
      }
    }
  });

  it('keeps concurrent host-lease tasks isolated and sweeps dead-owner orphans plus excess failed dirs', async () => {
    const workspace = await createWorkspace();
    const mountpoint = join(workspace.root, 'ram3');
    const hostLease = join(mountpoint, 'hCn12q');
    await mkdir(hostLease, { recursive: true, mode: 0o700 });
    const recognized = await recognizeHostLease(hostLease, mountpoint);
    if (recognized === null) throw new Error('expected recognized host lease');
    // Seed a dead-owner orphan with a leaked go-build* tree (simulating an earlier SIGKILLed task).
    const deadOrphan = await createHostTaskDirectory(recognized, 999_999);
    await mkdir(join(deadOrphan, 'go-build888888'), { recursive: true, mode: 0o700 });
    await writeFile(join(deadOrphan, 'go-build888888', 'work.o'), 'dead');

    const socketDir = await ownedSocketDirectory('be-host-conc-', 'gate.sock');
    const gateSocket = join(socketDir, 'gate.sock');
    const task1Socket = Promise.withResolvers<Socket>();
    const server = createServer((socket) => {
      task1Socket.resolve(socket);
    });
    await new Promise<void>((resolve) => server.listen(gateSocket, resolve));

    const previousTmpdir = process.env.TMPDIR;
    process.env.TMPDIR = hostLease;
    const volume: TempVolume = {
      mountpoint,
      ordinaryParent: workspace.root,
      acquire() {
        throw new Error('host lease task must never probe the volume or acquire a lease');
      },
      record() {
        throw new Error('host lease task must never record a volume lease handle');
      },
      release() {
        throw new Error('host lease task must never release a volume lease');
      },
      fullness() {
        throw new Error('host lease task must never probe volume fullness');
      },
      space() {
        throw new Error('host lease task must never probe volume space');
      },
    };
    const owner = await standInOwner(workspace.root);
    try {
      // Task 1 creates a marker in its TMPDIR, notifies the gate socket, and waits until the gate closes.
      const task1Promise = runBoundedExec(
        {
          command: [
            'node -e "',
            "const fs = require('node:fs');",
            "const net = require('node:net');",
            "const p = require('node:path');",
            "const marker = p.join(process.env.TMPDIR, 'task1.txt');",
            "fs.writeFileSync(marker, 'alive');",
            'const s = net.connect(process.env.GATE_SOCKET);',
            "s.on('close', () => {",
            "  if (fs.readFileSync(marker, 'utf8') !== 'alive') process.exit(3);",
            "  console.log('T1=' + process.env.TMPDIR);",
            '});',
            '"',
          ].join(' '),
          env: { GATE_SOCKET: gateSocket },
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        },
        workspace.context,
        createProcessTreeKiller(),
        volume,
        null,
        undefined,
        owner,
      );
      const connected = await Promise.race([
        task1Socket.promise,
        task1Promise.then((res) => {
          throw new Error(`task1 exited before connecting: ${res.terminalOutput}`);
        }),
      ]);
      // Dead orphan is already swept when Task 1 started.
      expect(existsSync(deadOrphan)).toBe(false);

      // Task 2 runs to completion while Task 1 is still active in the same host lease.
      const task2 = await runBoundedExec(
        {
          command: `node -e "const fs = require('node:fs'); const p = require('node:path'); fs.writeFileSync(p.join(process.env.TMPDIR, 'task2.txt'), 'ok'); console.log('T2=' + process.env.TMPDIR);"`,
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        },
        workspace.context,
        createProcessTreeKiller(),
        volume,
        null,
        undefined,
        owner,
      );
      expect(task2.success, task2.terminalOutput).toBe(true);

      // Release Task 1: it verifies its own TMPDIR marker was never clobbered by Task 2.
      connected.end();
      const task1 = await task1Promise;
      expect(task1.success, task1.terminalOutput).toBe(true);
      const t1Path = /T1=(\S+)/.exec(task1.terminalOutput)?.[1];
      const t2Path = /T2=(\S+)/.exec(task2.terminalOutput)?.[1];
      expect(t1Path).toBeDefined();
      expect(t2Path).toBeDefined();
      expect(t1Path).not.toBe(t2Path);
      expect(await readdir(hostLease)).toEqual([]);

      // Three consecutive failing tasks in the same host lease never retain more than ARCHIVES_KEPT dirs.
      for (let i = 0; i < ARCHIVES_KEPT + 1; i += 1) {
        const failed = await runBoundedExec(
          {
            command: `node -e "require('node:fs').writeFileSync(require('node:path').join(process.env.TMPDIR, 'err.log'), '${i}'); process.exit(2);"`,
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          },
          workspace.context,
          createProcessTreeKiller(),
          volume,
          null,
          undefined,
          owner,
        );
        expect(failed.success).toBe(false);
      }
      const remaining = (await readdir(hostLease)).sort();
      const remainingDirs = remaining.filter((entry) => /^[A-Za-z0-9]{5}$/.test(entry));
      const remainingMarkers = remaining.filter((entry) => entry.endsWith('.failed'));
      expect(remainingDirs).toHaveLength(ARCHIVES_KEPT);
      expect(remainingMarkers).toHaveLength(ARCHIVES_KEPT);
      expect(remaining.filter((entry) => entry.endsWith('.owner'))).toEqual([]);
    } finally {
      server.close();
      await rm(socketDir, { recursive: true, force: true });
      if (previousTmpdir === undefined) delete process.env.TMPDIR;
      else process.env.TMPDIR = previousTmpdir;
    }
  });

  for (const error of [
    { kind: 'provision-failed', step: 'hdiutil attach', detail: 'exit 1: Device not configured' },
    { kind: 'provision-failed', step: 'read marker', detail: 'EIO' },
    { kind: 'provision-failed', step: 'read marker', detail: 'malformed gateway provenance' },
    { kind: 'provision-failed', step: 'read ledger', detail: 'corrupt ledger' },
    { kind: 'provision-failed', step: 'pending detach', detail: 'unknown running custody' },
  ] satisfies RamTempError[]) {
    it(`does not run the command or fall back on a hard RAM error: ${error.detail}`, async () => {
      const workspace = await createWorkspace();
      const marker = join(workspace.root, 'ran');
      const volume = scriptedVolume({ ok: false, error });
      const result = await runBoundedExec(
        { command: `touch ${marker}`, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        workspace.context,
        createProcessTreeKiller(),
        volume,
        null,
        undefined,
        await standInOwner(workspace.root),
      );
      expect(result.success).toBe(false);
      expect(result.terminalOutput).toBe(`${describeRamTempError(error)}\n`);
      expect(await exists(marker)).toBe(false);
      expect(volume.order).toEqual([]);
    });
  }

  it('names the full volume when a failed command left it without space', async () => {
    const workspace = await createWorkspace();
    const directory = join(workspace.root, 'lease');
    await mkdir(directory);
    const volume = scriptedVolume(
      { ok: true, value: { kind: 'leased', lease: leaseAt(directory), held: [], reaped: [], gaps: [], retained: [] } },
      { kind: 'volume-full', mountpoint: workspace.root, capacityBytes: 1024 * 1024 * 1024, freeBytes: 1024 * 1024 },
    );

    const result = await runBoundedExec(
      { command: 'node -e "process.exit(1)"', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
      workspace.context,
      createProcessTreeKiller(),
      volume,
      null,
      undefined,
      await standInOwner(workspace.root),
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain(`RAM temp volume ${workspace.root} is full: 1 MiB free of 1024 MiB`);
    expect(volume.released).toEqual([directory]);
  });

  it('names ENOSPC, its writer and the volume as it stood when the output said so, not after the command exited', async () => {
    // From a downstream land gate: a compiler test shard printed ENOSPC for a 1 KB write into its lease and failed two.
    // By its exit the volume had space again (`fullness` answers null here), so a probe after exit named nothing and
    // the run read as two failed tests.
    const workspace = await createWorkspace();
    const directory = join(workspace.root, 'lease');
    await mkdir(directory);
    const lease = leaseAt(directory);
    const space = {
      kind: 'measured',
      lease: directory,
      mountpoint: workspace.root,
      capacityBytes: 1024 * 1024 * 1024,
      freeBytes: 4096,
    } as const;
    const volume = scriptedVolume(
      { ok: true, value: { kind: 'leased', lease, held: [], reaped: [], gaps: [], retained: [] } },
      null,
      space,
    );
    const record = { task: { id: 'compiler:test-10', hash: 'h' }, directory: join(workspace.root, 'record') };
    const line = 'ENOSPC: no space left on device, write';
    // The command's ENOSPC line is this test's fixture. On the suite's own output the bounded leg that runs the suite
    // reads it as its own disk filling: a land gate recorded nx-plugin:test-shard1 as no-space from this line.
    const stdout: string[] = [];
    const stderr: string[] = [];
    process.stdout.write = captureWrite(stdout);
    process.stderr.write = captureWrite(stderr);

    const result = await runBoundedExec(
      { command: `node -e "console.error('${line}'); process.exit(1)"`, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
      { ...workspace.context, record },
      createProcessTreeKiller(),
      volume,
      null,
      undefined,
      await standInOwner(workspace.root),
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain(
      `compiler:test-10: ENOSPC (no space left on device): the command printed "${line}"; its TMPDIR ` +
        `${directory} is on the RAM temp volume ${workspace.root}, which had 0.0 MiB free of 1024.0 MiB when that ` +
        'line arrived\n',
    );
    expect(result.terminalOutput).not.toContain('is full:');
    expect([...stdout, ...stderr].join('')).toContain(line);
    expect(await readRecord(record.directory)).toEqual({
      task: record.task.id,
      hash: 'h',
      verdict: { outcome: 'no-space', exitCode: 1, tests: [], line, volume: space },
      peakBytes: expect.any(Number),
    });
    // Read while the lease was still the task's, before its subtree was retired and the lease released to be archived.
    // The handle's record lands whenever the admission does, which no output line orders.
    expect(volume.order.filter((step) => !step.startsWith('record '))).toEqual([
      'space',
      `release ${directory} (kept)`,
    ]);
  });
});

describe('createNoSpaceWatch', () => {
  it("finds nextest's ENOSPC split across chunks, past colour codes, and reports it once", () => {
    // nextest's own report of a failed archive extraction into a full RAM lease, from a downstream land gate.
    const watch = createNoSpaceWatch();
    expect(watch.scan('stderr', 'Caused by:\n  No space left')).toBeNull();
    expect(watch.scan('stdout', ' on device (os error 28)\n')).toBeNull();
    expect(watch.scan('stderr', ' on device \u001b[1m(os error 28)\u001b[0m\nCommand exited')).toBe(
      'No space left on device (os error 28)',
    );
    expect(watch.scan('stderr', 'ENOSPC: no space left on device, write\n')).toBeNull();
  });

  it("finds Bun's errno name, and not a word that merely contains it", () => {
    const watch = createNoSpaceWatch();
    expect(watch.scan('stdout', 'XENOSPCY is not an errno\n')).toBeNull();
    expect(watch.scan('stdout', '    code: "ENOSPC"\n')).toBe('code: "ENOSPC"');
  });
});
