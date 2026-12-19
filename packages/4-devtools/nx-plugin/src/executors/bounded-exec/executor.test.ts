import { describe, expect, it, jest } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { existsSync } from 'node:fs';
import { access, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { onProgressClock } from '../../__tests__/progress-clock.js';
import { BOUNDED_TEST_IDLE_TIMEOUT_MS } from '../../bounded-test-policy.js';
import { processGroupHasMembers } from '../../process-group.js';
import { ownedSocketDirectory } from '../../testing.js';
import {
  captureWrite,
  createWorkspace,
  LIFELINE,
  originalStderrWrite,
  originalStdoutWrite,
  OWNED_GROUP_LINE,
  ownedProcessGroups,
  ownFixtureGroup,
  registerBoundedExecHooks,
  releaseFixtureGroup,
  workspaces,
} from './__tests__/executor-helpers.js';
import { createProcessTreeKiller, type ProcessTreeKiller, runBoundedExec } from './executor.js';
import { captureHangDiagnostics, HANG_CAPTURE_MS, type HangDiagnostics } from './hang-diagnostics.js';
import { MUTATION_REPORT_ARTIFACT, MUTATION_REPORT_ENV, TASK_ARTIFACTS_ENV } from './mutation-report.js';
import { PROGRESS_SOCKET_ENV } from './progress-channel.js';
import { readRecord } from './verdict.js';

describe('@smoothbricks/nx-plugin:bounded-exec', () => {
  registerBoundedExecHooks();

  it('runs a successful shell command with cwd and env', async () => {
    const workspace = await createWorkspace();
    await workspace.write(
      'package/print.js',
      'console.log(process.cwd()); console.log(process.env.BOUNDED_EXEC_VALUE);\n',
    );

    // bounded-exec requires a ceiling; at the leg's backstop it cannot end a run whose `node` is slow to start
    // under load.
    const result = await runBoundedExec(
      {
        command: 'node print.js',
        cwd: 'package',
        env: { BOUNDED_EXEC_VALUE: 'from-env' },
        timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
      },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain(join(workspace.root, 'package'));
    expect(result.terminalOutput).toContain('from-env');
  });

  it("hands a mutation run's report to Nx's artifact directory, which its command never sees", async () => {
    const workspace = await createWorkspace();
    const artifacts = await mkdtemp(join(tmpdir(), 'bounded-exec-artifacts-'));
    // Nx makes the declared artifact's file; the executor writes into it.
    await writeFile(join(artifacts, MUTATION_REPORT_ARTIFACT), '');
    process.env[TASK_ARTIFACTS_ENV] = artifacts;
    try {
      // The report the command writes is what it saw of Nx's artifact directory.
      const write = `require('node:fs').writeFileSync(process.env.${MUTATION_REPORT_ENV} + '/mutation.json', JSON.stringify({ saw: process.env.${TASK_ARTIFACTS_ENV} ?? null }))`;
      const result = await runBoundedExec(
        { command: `node -e "${write}"`, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS, mutationReport: 'stryker' },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );
      expect(result.success, result.terminalOutput).toBe(true);
      expect(await readFile(join(artifacts, MUTATION_REPORT_ARTIFACT), 'utf8')).toBe('{"saw":null}');
    } finally {
      delete process.env[TASK_ARTIFACTS_ENV];
      await rm(artifacts, { recursive: true, force: true });
    }
  });

  it.each([
    ['exits nonzero', 'node -e "process.exit(7)"', 'Command exited with status 7: node -e "process.exit(7)"'],
    // No bound of this executor sends the kill: an outside killer (the kernel's OOM killer, say) ends the command.
    ['dies of a signal', 'kill -KILL $$', 'Command was killed by SIGKILL (status 137): kill -KILL $$'],
  ] as const)(
    'fails a command that %s, naming how it ended with the status a shell gives it',
    async (_how, command, said) => {
      const workspace = await createWorkspace();

      const result = await runBoundedExec(
        { command, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );

      expect(result.success).toBe(false);
      expect(result.terminalOutput).toContain(said);
    },
  );

  it('streams stdout and stderr while collecting terminal output', async () => {
    const workspace = await createWorkspace();
    const stdout: string[] = [];
    const stderr: string[] = [];
    process.stdout.write = captureWrite(stdout);
    process.stderr.write = captureWrite(stderr);

    const result = await runBoundedExec(
      {
        command: "node -e \"console.log('out-value'); console.error('err-value')\"",
        timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
      },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );

    expect(result.success).toBe(true);
    expect(stdout.join('')).toContain('out-value');
    expect(stderr.join('')).toContain('err-value');
    expect(result.terminalOutput).toContain('out-value');
    expect(result.terminalOutput).toContain('err-value');
  });

  it('fails on timeout and reports bounded execution details', async () => {
    const workspace = await createWorkspace();

    // The command never exits, so only the ceiling under test can end it.
    const result = await runBoundedExec(
      { command: 'node -e "process.stdin.resume()"', timeoutMs: 50, killAfterMs: 0 },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('Command timed out after');
    expect(result.terminalOutput).toContain('timeoutMs=50');
    expect(result.terminalOutput).toContain(`cwd=${workspace.root}`);
  });

  it('kills a silent command on the progress bound, with no ceiling at all', async () => {
    const workspace = await createWorkspace();

    // The command never exits and never speaks, so only the progress bound under test can end it.
    const result = await runBoundedExec(
      { command: 'node -e "process.stdin.resume()"', idleTimeoutMs: 100, killAfterMs: 0 },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain(
      'Command made no progress: no test finished or reported progress for 100ms',
    );
    expect(result.terminalOutput).toContain('idleTimeoutMs=100');
    expect(result.terminalOutput).toContain('the runner named no test still running');
    // The bound that fired is named, so a hang is never reported as a slow run.
    expect(result.terminalOutput).not.toContain('Command timed out after');
  });

  //#region smoo/cowshed!n/awake-idle-bound
  it('preserves the remaining idle and capture budgets on wake, then ends genuine awake silence', async () => {
    const workspace = await createWorkspace();
    // The fixture's group holds a member besides its leader, one that ignores SIGTERM, and names its group only once
    // that member is up. The leader exits at the bound's SIGTERM and the member is still in the group when the leader
    // settles, every time: the executor's force-kill of what the command left is part of the case. Before, the group
    // was its leader alone, and a member a loaded host had not yet ended when the leader settled turned that same
    // force-kill into a race the case lost.
    await workspace.write(
      'suspend.js',
      `const member = require('node:child_process').spawn(process.execPath, ['-e', "process.on('SIGTERM', () => {}); process.stdin.on('end', () => process.exit(0)); process.stdin.resume(); console.log('up')"], { stdio: ['inherit', 'pipe', 'inherit'] });\nmember.stdout.once('data', () => { ${OWNED_GROUP_LINE} });\n${LIFELINE}`,
    );
    const owned: { group?: number } = {};
    const ownGroup = ownFixtureGroup(owned);
    const { promise: ready, resolve: started } = Promise.withResolvers<void>();
    const captures: number[] = [];
    const signals: NodeJS.Signals[] = [];
    const real = createProcessTreeKiller();
    const killer: ProcessTreeKiller = {
      async kill(pid, signal) {
        signals.push(signal);
        await real.kill(pid, signal);
      },
    };
    const limit = BOUNDED_TEST_IDLE_TIMEOUT_MS;
    jest.useFakeTimers();
    let awake = 0;
    const clock = jest.spyOn(performance, 'now').mockImplementation(() => awake);
    const move = async (awakeMs: number, timerMs = awakeMs): Promise<void> => {
      awake += awakeMs;
      jest.advanceTimersByTime(timerMs);
      await Promise.resolve();
    };
    try {
      const run = runBoundedExec(
        { command: 'node suspend.js', idleTimeoutMs: limit },
        {
          ...workspace.context,
          stdout(chunk) {
            ownGroup(chunk);
            if (owned.group !== undefined) started();
          },
        },
        killer,
        null,
        null,
        (request) => {
          captures.push(request.awakeExpiresAtMs - request.awakeNow());
          const capturedAtMs = Date.now();
          return Promise.resolve({
            startedAtMs: capturedAtMs,
            capturedAtMs,
            offsetFromExpiryMs: request.awakeExpiresAtMs - request.awakeNow(),
            outcome: 'holders',
            lockWaits: [],
            cpuRising: [],
            text: 'awake pre-expiry capture\n',
          });
        },
      );
      await ready;
      const beforeSleep = 20_000;
      await move(beforeSleep);
      // Both timers are eligible to run after resume, but the host spent no awake time during suspension.
      await move(0, limit);
      const onWake = { captures: captures.length, signals: signals.length };
      await move(limit - beforeSleep - HANG_CAPTURE_MS);
      const inCaptureWindow = { captures: [...captures], signals: signals.length };
      await move(HANG_CAPTURE_MS - 1);
      const beforeExpiry = signals.length;
      await move(1);
      const result = await run;
      releaseFixtureGroup(owned);

      expect(onWake).toEqual({ captures: 0, signals: 0 });
      expect(inCaptureWindow).toEqual({ captures: [HANG_CAPTURE_MS], signals: 0 });
      expect(beforeExpiry).toBe(0);
      expect(result.success).toBe(false);
      expect(result.terminalOutput).toContain(`idleTimeoutMs=${limit}`);
      expect(result.terminalOutput).toContain('awake pre-expiry capture');
      // The bound's SIGTERM, then the force-kill of the member it left, repeated while the group lists it.
      expect(signals[0]).toBe('SIGTERM');
      expect(signals.length).toBeGreaterThan(1);
      expect(new Set(signals.slice(1))).toEqual(new Set(['SIGKILL']));
      expect(result.terminalOutput).toContain('Force-killing what the timed-out command left in its process group');
    } finally {
      clock.mockRestore();
      jest.useRealTimers();
    }
  });
  //#endregion smoo/cowshed!n/awake-idle-bound
  it('runs the fixture first, then the command', async () => {
    const workspace = await createWorkspace();

    // Both bounds sit at the backstop, so each phase ends on its process exiting, never on a clock.
    const result = await runBoundedExec(
      {
        command: 'node -e "console.log(\'main-done\')"',
        fixtureCommand: 'node -e "console.log(\'fixture-done\')"',
        fixtureTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        killAfterMs: 0,
      },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput.indexOf('fixture-done')).toBeGreaterThanOrEqual(0);
    expect(result.terminalOutput.indexOf('main-done')).toBeGreaterThan(result.terminalOutput.indexOf('fixture-done'));
  });

  it("gives an opted-in fixture run a template directory on the fixtures' volume and removes it with the task", async () => {
    const workspace = await createWorkspace();
    // The command writes a template there and says where it is; the task's end takes the directory.
    const result = await runBoundedExec(
      {
        command:
          "node -e \"const fs = require('fs'); const d = process.env.BOUNDED_EXEC_TEMPLATE_DIR; fs.mkdirSync(d + '/repository'); fs.writeFileSync(d + '/repository/HEAD', 'x'); console.log('template-dir=' + d)\"",
        fixtureCommand: 'node -e "console.log(\'fixture-done\')"',
        fixtureTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        templateClones: true,
        idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        killAfterMs: 0,
      },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );

    expect(result.success, result.terminalOutput).toBe(true);
    const directory = /template-dir=(\S+)/.exec(result.terminalOutput)?.[1];
    expect(directory, result.terminalOutput).toBeDefined();
    const temporary = process.platform === 'darwin' ? '/private/tmp' : '/tmp';
    expect(directory?.startsWith(`${temporary}/`)).toBe(true);
    expect(existsSync(directory ?? '')).toBe(false);
  });

  it('makes no template directory for a fixture run that does not opt in', async () => {
    const workspace = await createWorkspace();
    const result = await runBoundedExec(
      {
        command: "node -e \"console.log('template-dir=' + (process.env.BOUNDED_EXEC_TEMPLATE_DIR ?? 'none'))\"",
        fixtureCommand: 'node -e "console.log(\'fixture-done\')"',
        fixtureTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        killAfterMs: 0,
      },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );

    expect(result.success, result.terminalOutput).toBe(true);
    expect(result.terminalOutput).toContain('template-dir=none');
  });

  it('runs the fixture outside the progress bound: only its own ceiling ends a silent fixture', async () => {
    const workspace = await createWorkspace();
    const stdout = process.stdout.write;
    let output = '';
    let advanced = false;
    try {
      // The fixture says it runs, which the runner hook lets it do only once its build is acknowledged; then it never
      // exits or speaks again. Only the fake clock moves: past the progress bound (100) nothing may expire, so the
      // fixture's ceiling (200) ending the run proves the fixture ran outside the progress bound. Which bound is armed
      // when is bounds.test.ts's table; this is the one real-process check that the executor carries it out.
      process.stdout.write = (chunk) => {
        output += chunk.toString();
        if (!advanced && output.includes('fixture-running\n')) {
          advanced = true;
          queueMicrotask(() => {
            jest.advanceTimersByTime(150);
            jest.advanceTimersByTime(100);
          });
        }
        return true;
      };
      jest.useFakeTimers();
      const result = await runBoundedExec(
        {
          command: "node -e \"console.log('main' + '-ran')\"",
          fixtureCommand: 'node -e "console.log(\'fixture-running\'); process.stdin.resume()"',
          fixtureTimeoutMs: 200,
          idleTimeoutMs: 100,
          killAfterMs: 0,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );

      expect(advanced, result.terminalOutput).toBe(true);
      expect(result.success).toBe(false);
      expect(result.terminalOutput).toContain('Fixture command timed out after');
      expect(result.terminalOutput).toContain('fixtureTimeoutMs=200');
      expect(result.terminalOutput).not.toContain('Command made no progress');
      expect(result.terminalOutput).not.toContain('main-ran');
    } finally {
      jest.useRealTimers();
      process.stdout.write = stdout;
    }
  });

  it('fails the run on a failed fixture and never starts the command', async () => {
    const workspace = await createWorkspace();

    const result = await runBoundedExec(
      {
        command: "node -e \"console.log('main' + '-ran')\"",
        fixtureCommand:
          'mkdir "$BOUNDED_EXEC_FIXTURE_DIR/final" && printf "fixture-root=%s\\n" "$BOUNDED_EXEC_FIXTURE_DIR" > fixture-root && echo fixture-broke >&2 && exit 3',
        fixtureTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        killAfterMs: 0,
      },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('fixture-broke');
    expect(result.terminalOutput).toContain('Fixture command exited with status 3');
    expect(result.terminalOutput).not.toContain('main-ran');
    const fixtureRoot = (await readFile(join(workspace.root, 'fixture-root'), 'utf8'))
      .trim()
      .slice('fixture-root='.length);
    expect(fixtureRoot).not.toBe('');
    await expect(access(fixtureRoot)).rejects.toMatchObject({ code: 'ENOENT' });
  });

  it('ends a fixture that outlives its own ceiling as a fixture bound, not a wedge', async () => {
    const workspace = await createWorkspace();

    // The fixture writes fixture-root, prints a finished-test line, then stalls: compilation output is not the
    // command's progress, so only the fixture ceiling can end it, and it must name itself rather than the hang it is
    // not. The clock moves past the ceiling only once the fixture has said that line, after it wrote fixture-root, so
    // however long a loaded host takes to start it, the ceiling ends a fixture that has done its writing.
    const { result } = await onProgressClock(
      (chunk) => chunk.includes('test fixture::warm ... ok'),
      150,
      () =>
        runBoundedExec(
          {
            command: "node -e \"console.log('main' + '-ran')\"",
            fixtureCommand:
              'mkdir "$BOUNDED_EXEC_FIXTURE_DIR/final" && printf "fixture-root=%s\\n" "$BOUNDED_EXEC_FIXTURE_DIR" > fixture-root && node -e "console.log(\'test fixture::warm ... ok\'); process.stdin.resume()"',
            fixtureTimeoutMs: 150,
            idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
            killAfterMs: 0,
          },
          workspace.context,
          createProcessTreeKiller(),
          null,
        ),
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('Fixture command timed out after');
    expect(result.terminalOutput).toContain('fixtureTimeoutMs=150');
    expect(result.terminalOutput).not.toContain('Command made no progress');
    expect(result.terminalOutput).not.toContain('main-ran');
    const fixtureRoot = (await readFile(join(workspace.root, 'fixture-root'), 'utf8'))
      .trim()
      .slice('fixture-root='.length);
    expect(fixtureRoot).not.toBe('');
    await expect(access(fixtureRoot)).rejects.toMatchObject({ code: 'ENOENT' });
  });

  it('refuses a fixture named without its ceiling, running neither command', async () => {
    const workspace = await createWorkspace();

    const result = await runBoundedExec(
      {
        // The type requires one bound; an Nx option set is untyped, so the refusal is the executor's to give.
        command: 'node -e "console.log(\'main-ran\')"',
        fixtureCommand: 'node -e "console.log(\'fixture-ran\')"',
        idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        killAfterMs: 0,
      },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('fixtureCommand and a positive fixtureTimeoutMs must be named together');
    expect(result.terminalOutput).not.toContain('fixture-ran');
    expect(result.terminalOutput).not.toContain('main-ran');
  });

  it('kills a runner that keeps warning of a slow test but finishes none, and names the test', async () => {
    const workspace = await createWorkspace();
    // nextest's own lines: one test finishes, then the other only ever says SLOW, every 50ms.
    await workspace.write(
      'slow-runner.js',
      [
        "console.error('        PASS [   0.010s] (1/2) fake tests::quick');",
        'let periods = 0;',
        "setInterval(() => console.error('        SLOW [>  ' + ++periods * 0.05 + 's] (───) fake tests::hangs'), 50);",
        '',
      ].join('\n'),
    );

    // The window ends only once the runner has said SLOW, however long node takes to start.
    const { result } = await onProgressClock(
      (chunk) => chunk.includes('SLOW [>'),
      400,
      () =>
        runBoundedExec(
          { command: 'node slow-runner.js', idleTimeoutMs: 400, killAfterMs: 0 },
          workspace.context,
          createProcessTreeKiller(),
          null,
        ),
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('SLOW [>');
    expect(result.terminalOutput).toContain(
      'Command made no progress: no test finished or reported progress for 400ms (idleTimeoutMs=400)',
    );
    expect(result.terminalOutput).toContain('still running: fake tests::hangs (cwd=');
    expect(result.terminalOutput).not.toContain('fake tests::quick (cwd=');
  });

  it('emits a completed pre-expiry snapshot or an explicit incomplete capture without waiting for it', async () => {
    const workspace = await createWorkspace();
    // Child output drives the fake executor clock; the heartbeat period is not a timing oracle.
    await workspace.write('snapshot-clock.js', "setInterval(() => console.log('snapshot-clock'), 20);\n");
    for (const completes of [true, false]) {
      let pid: number | undefined;
      let signal: AbortSignal | undefined;
      const { result } = await onProgressClock(
        (chunk) => chunk.includes('snapshot-clock\n'),
        HANG_CAPTURE_MS,
        () =>
          runBoundedExec(
            { command: 'node snapshot-clock.js', idleTimeoutMs: 2 * HANG_CAPTURE_MS, killAfterMs: 0 },
            workspace.context,
            createProcessTreeKiller(),
            null,
            null,
            async (request) => {
              pid = request.pid;
              signal = request.signal;
              if (!completes) return new Promise<HangDiagnostics>(() => {});
              const capturedAtMs = Date.now();
              return {
                startedAtMs: capturedAtMs,
                capturedAtMs,
                offsetFromExpiryMs: request.awakeExpiresAtMs - request.awakeNow(),
                outcome: 'holders',
                lockWaits: [],
                cpuRising: [],
                text: 'owned pre-signal process observation\n',
              };
            },
          ),
      );
      expect(result.success).toBe(false);
      expect(pid).toBeGreaterThan(0);
      expect(signal?.aborted).toBe(true);
      expect(result.terminalOutput).toContain(`Hang diagnostics: runner pid=${pid}`);
      if (completes) {
        expect(result.terminalOutput).toContain('outcome=holders capturedAtMs=');
        expect(result.terminalOutput).toContain(`actualExpiryOffsetMs=${HANG_CAPTURE_MS}`);
        expect(result.terminalOutput).toContain('owned pre-signal process observation');
      } else {
        expect(result.terminalOutput).toContain('capture incomplete at expiry');
        expect(result.terminalOutput).toContain('no empty-holder conclusion');
      }
    }
  });

  it('records the processes its snapshot saw gain CPU in the wedged verdict, and still expires at the idle bound', async () => {
    if (process.platform === 'win32') return;
    const workspace = await createWorkspace();
    const record = { task: { id: 'app:test', hash: 'h' }, directory: join(workspace.root, 'snapshot') };
    await workspace.write('snapshot-clock.js', "setInterval(() => console.log('snapshot-clock'), 20);\n");
    const cpuRising = [{ pid: 4242, command: 'rustc --crate-name hang_fixture', gainedMs: 7_000 }];
    const { result } = await onProgressClock(
      (chunk) => chunk.includes('snapshot-clock\n'),
      HANG_CAPTURE_MS,
      () =>
        runBoundedExec(
          { command: 'node snapshot-clock.js', idleTimeoutMs: 2 * HANG_CAPTURE_MS, killAfterMs: 0 },
          { ...workspace.context, record },
          createProcessTreeKiller(),
          null,
          null,
          async (request) => {
            const capturedAtMs = Date.now();
            return {
              startedAtMs: capturedAtMs,
              capturedAtMs,
              offsetFromExpiryMs: request.awakeExpiresAtMs - request.awakeNow(),
              outcome: 'holders',
              lockWaits: [],
              cpuRising,
              text: 'CPU rose in the tree\n',
            };
          },
        ),
    );
    expect(result.success).toBe(false);
    // The rising process is evidence for the verdict; it moved no bound.
    expect(result.terminalOutput).toContain(
      `no test finished or reported progress for ${2 * HANG_CAPTURE_MS}ms (idleTimeoutMs=${2 * HANG_CAPTURE_MS})`,
    );
    expect((await readRecord(record.directory))?.verdict).toEqual({
      outcome: 'wedged',
      idleMs: 2 * HANG_CAPTURE_MS,
      elapsedMs: expect.any(Number),
      tests: [],
      lockWaits: [],
      cpuRising,
    });
  });

  it("names the command its peak waiter started as the runner a hang snapshot samples, in the waiter's group", async () => {
    if (process.platform === 'win32') return;
    const workspace = await createWorkspace();
    // A run that records its verdict runs its command under the peak waiter, which leads the command's group.
    const record = { task: { id: 'app:test', hash: null }, directory: join(workspace.root, 'snapshot') };
    await workspace.write('snapshot-clock.js', "setInterval(() => console.log('snapshot-clock'), 20);\n");
    let asked: { pid: number; pgid: number | null; parent: number | null; group: number | null } | undefined;
    const { result } = await onProgressClock(
      (chunk) => chunk.includes('snapshot-clock\n'),
      HANG_CAPTURE_MS,
      () =>
        runBoundedExec(
          { command: 'node snapshot-clock.js', idleTimeoutMs: 2 * HANG_CAPTURE_MS, killAfterMs: 0 },
          { ...workspace.context, record },
          createProcessTreeKiller(),
          null,
          null,
          (request) => {
            // Read while the runner runs: its parent and its group, as the kernel names them.
            const observed = spawnSync('ps', ['-o', 'ppid=,pgid=', '-p', String(request.pid)], { encoding: 'utf8' });
            const [parent = null, group = null] = (observed.stdout ?? '').trim().split(/\s+/).map(Number);
            asked = { pid: request.pid, pgid: request.pgid, parent, group };
            return new Promise<HangDiagnostics>(() => {});
          },
        ),
    );
    expect(result.success).toBe(false);
    if (asked === undefined) throw new Error('the run asked for no hang snapshot');
    // The runner is the waiter's child, in the group the waiter leads and the snapshot names, never the waiter itself.
    expect(asked.pid).not.toBe(asked.pgid);
    expect(asked.parent).toBe(asked.pgid);
    expect(asked.group).toBe(asked.pgid);
    expect(result.terminalOutput).toContain(`Hang diagnostics: runner pid=${asked.pid} pgid=${asked.pgid} `);
  });

  it('samples the stack a command hung on a FIFO waits in before the progress bound force-kills it', async () => {
    if (process.platform === 'win32') {
      return;
    }

    const workspace = await createWorkspace();
    // The test owns the FIFO and never opens it for writing, so the command's open(2) of it never returns.
    const fifo = spawnSync('mkfifo', [join(workspace.root, 'hang.fifo')], { encoding: 'utf8' });
    expect(fifo.status, fifo.stderr).toBe(0);
    const real = createProcessTreeKiller();
    const signals: string[] = [];
    let group: number | undefined;
    const killer: ProcessTreeKiller = {
      async kill(pid, signal) {
        signals.push(signal);
        group = pid;
        ownedProcessGroups.add(pid);
        await real.kill(pid, signal);
      },
    };
    // The command's complete `opening` line, read across output chunks: once it is seen the command is past its own
    // start and in, or about to enter, its open(2) of the FIFO.
    let seen = '';
    let ready = false;
    let readyWhenAsked: boolean | undefined;
    const watch = (chunk: string | Uint8Array): boolean => {
      seen += typeof chunk === 'string' ? chunk : Buffer.from(chunk).toString('utf8');
      if (/(?:^|\n)opening\n/.test(seen)) ready = true;
      return true;
    };
    // Real timers end to end: the capture starts its window before the 15 s bound, five seconds after the command
    // starts, and the bound expires on its own schedule, whatever the capture is doing then. The command ignores SIGTERM, so only the force-kill ends it.
    process.stdout.write = watch;
    process.stderr.write = watch;
    try {
      const result = await runBoundedExec(
        {
          command: `perl -e '$SIG{TERM} = "IGNORE"; $| = 1; print "opening\\n"; open(F, "<", "hang.fifo") or die "open: $!"'`,
          idleTimeoutMs: HANG_CAPTURE_MS + 5_000,
          killAfterMs: 0,
        },
        workspace.context,
        killer,
        null,
        null,
        (request) => {
          readyWhenAsked = ready;
          return captureHangDiagnostics(request);
        },
      );
      const output = result.terminalOutput;
      expect(result.success).toBe(false);
      expect(output).toContain(
        `Command made no progress: no test finished or reported progress for ${HANG_CAPTURE_MS + 5_000}ms`,
      );
      // The capture began after the command said it was opening the FIFO, and completed before the expiry.
      expect(readyWhenAsked, output).toBe(true);
      expect(output).toContain('Hang snapshot outcome=');
      if (process.platform === 'darwin') {
        // perl's sampled stack names the open(2) it is blocked in.
        expect(output).toMatch(
          /Analysis of sampling perl \(pid \d+\)[\s\S]*Perl_pp_open[\s\S]*\d+ __open\s+\(in libsystem_kernel\.dylib\)/,
        );
      } else {
        expect(output).toContain(`Stack samples not provided on ${process.platform}`);
      }
      expect(signals, output).toContain('SIGKILL');
      if (group === undefined) throw new Error('the command was never signalled');
      // The force-kill returns once the group is empty or has given up, so a group still listed is a survivor.
      expect(processGroupHasMembers(group), output).toBe(false);
      ownedProcessGroups.delete(group);
    } finally {
      process.stdout.write = originalStdoutWrite;
      process.stderr.write = originalStderrWrite;
    }
  });

  it('discards the previous snapshot when a test finishes and captures the next idle interval', async () => {
    const workspace = await createWorkspace();
    const socketRoot = await ownedSocketDirectory('snapshot-progress-', 'control.sock');
    workspaces.push(socketRoot);
    const endpoint = join(socketRoot, 'control.sock');
    const connected = Promise.withResolvers<Socket>();
    const publicationHeld = Promise.withResolvers<void>();
    const sockets = new Set<Socket>();
    const server = createServer((socket) => {
      sockets.add(socket);
      socket.once('close', () => sockets.delete(socket));
      connected.resolve(socket);
    });
    await workspace.write(
      'snapshot-progress.js',
      [
        "const { connect } = require('node:net');",
        "const { createInterface } = require('node:readline');",
        `const socket = connect(${JSON.stringify(endpoint)}, () => console.log('snapshot-clock\\nsnapshot-stage:initial'));`,
        "socket.on('error', error => { throw error; });",
        "createInterface({ input: socket }).on('line', command => {",
        "  if (command === 'hold') console.log('snapshot-clock\\nsnapshot-stage:held');",
        "  else if (command === 'progress') console.log('        PASS [   0.010s] (1/1) fake tests::progress\\nsnapshot-clock\\nsnapshot-stage:progress');",
        "  else if (command === 'expire') console.log('snapshot-clock\\nsnapshot-stage:captured');",
        "  else throw new Error('unexpected snapshot command: ' + command);",
        '});',
        '',
      ].join('\n'),
    );
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject);
      server.listen(endpoint, resolve);
    });
    const signals: Array<AbortSignal | undefined> = [];
    let partial = '';
    try {
      const { result, movedMs } = await onProgressClock(
        (chunk) => {
          const lines = (partial + chunk).split('\n');
          partial = lines.pop() ?? '';
          let move = false;
          for (const line of lines) {
            if (line === 'snapshot-stage:held') publicationHeld.resolve();
            if (
              line === 'snapshot-stage:initial' ||
              line === 'snapshot-stage:progress' ||
              line === 'snapshot-stage:captured'
            )
              move = true;
          }
          return move;
        },
        HANG_CAPTURE_MS,
        () =>
          runBoundedExec(
            { command: 'node snapshot-progress.js', idleTimeoutMs: 2 * HANG_CAPTURE_MS, killAfterMs: 0 },
            workspace.context,
            createProcessTreeKiller(),
            null,
            null,
            async (request) => {
              signals.push(request.signal);
              const ordinal = signals.length;
              const socket = await connected.promise;
              if (ordinal === 1) {
                // Deliberately deliver another heartbeat while publication is held. It cannot
                // spend the next interval: only the observed PASS releases that clock step.
                socket.write('hold\n');
                await publicationHeld.promise;
                socket.write('progress\n');
              } else {
                socket.write('expire\n');
              }
              const capturedAtMs = Date.now();
              return {
                startedAtMs: capturedAtMs,
                capturedAtMs,
                offsetFromExpiryMs: request.awakeExpiresAtMs - request.awakeNow(),
                outcome: 'holders',
                lockWaits: [],
                cpuRising: [],
                text: `capture-interval-${ordinal}\n`,
              };
            },
          ),
      );
      expect(result.success).toBe(false);
      expect(signals).toHaveLength(2);
      expect(signals.every((signal) => signal?.aborted)).toBe(true);
      expect(result.terminalOutput).not.toContain('capture-interval-1');
      expect(result.terminalOutput).toContain('capture-interval-2');
      expect(result.terminalOutput).toContain('snapshot-stage:held');
      expect(movedMs).toBe(3 * HANG_CAPTURE_MS);
    } finally {
      publicationHeld.resolve();
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
    }
  });

  it('kills a command whose only output is a heartbeat', async () => {
    const workspace = await createWorkspace();
    await workspace.write('heartbeat.js', ["setInterval(() => console.log('still waiting...'), 20);", ''].join('\n'));

    const { result } = await onProgressClock(
      (chunk) => chunk.includes('still waiting...'),
      300,
      () =>
        runBoundedExec(
          { command: 'node heartbeat.js', idleTimeoutMs: 300, killAfterMs: 0 },
          workspace.context,
          createProcessTreeKiller(),
          null,
        ),
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('still waiting...');
    expect(result.terminalOutput).toContain(
      'Command made no progress: no test finished or reported progress for 300ms',
    );
  });

  it('lets a run that keeps finishing tests outlive its progress bound', async () => {
    const workspace = await createWorkspace();
    // Ten tests under a 400ms progress bound and no ceiling, the clock moving 300ms at each: the run outlives the
    // bound, so passing proves the bound measures the gap between finished tests, not duration.
    await workspace.write(
      'progressing.js',
      [
        'let done = 0;',
        'const timer = setInterval(() => {',
        '  done += 1;',
        "  console.error('        PASS [   0.120s] (' + done + '/10) fake tests::t' + done);",
        '  if (done === 10) clearInterval(timer);',
        '}, 120);',
        '',
      ].join('\n'),
    );

    const { result, movedMs } = await onProgressClock(
      (chunk) => chunk.includes('PASS ['),
      300,
      () =>
        runBoundedExec(
          { command: 'node progressing.js', idleTimeoutMs: 400 },
          workspace.context,
          createProcessTreeKiller(),
          null,
        ),
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('(10/10) fake tests::t10');
    expect(result.terminalOutput).not.toContain('made no progress');
    expect(movedMs).toBeGreaterThan(400);
  });

  it('lets a long test that reports progress on its channel outlive its progress bound, though it finishes nothing', async () => {
    const workspace = await createWorkspace();
    // One long test run alone, as an agent harness's: it finishes nothing for ten 300ms steps of a 400ms progress bound,
    // and reports each movement its own no-progress check sees on the run's progress channel. The executor closes a
    // connection only after reading its record, and the test says 'beat' only after that close, so the clock moves only
    // after the record was read. A real 50ms pause between beats keeps each one its own output chunk, so each moves the
    // clock: without a channel the bound expires on the second.
    await workspace.write(
      'reporting.js',
      [
        "const { connect } = require('node:net');",
        `const channel = process.env.${PROGRESS_SOCKET_ENV};`,
        'const report = () =>',
        '  new Promise((done, failed) => {',
        '    if (channel === undefined) return done();',
        "    const socket = connect(channel, () => socket.end('moved\\n'));",
        "    socket.on('error', failed);",
        "    socket.on('close', done);",
        '    socket.resume();',
        '  });',
        '(async () => {',
        '  for (let beat = 1; beat <= 10; beat++) {',
        '    await report();',
        "    console.log('beat ' + beat);",
        '    await new Promise((paced) => setTimeout(paced, 50));',
        '  }',
        "  console.error('        PASS [   3.000s] (1/1) fake tests::long');",
        '})();',
        '',
      ].join('\n'),
    );

    const { result, movedMs } = await onProgressClock(
      (chunk) => /^beat \d+$/m.test(chunk),
      300,
      () =>
        runBoundedExec(
          { command: 'node reporting.js', idleTimeoutMs: 400 },
          workspace.context,
          createProcessTreeKiller(),
          null,
        ),
    );

    expect(result.terminalOutput).not.toContain('made no progress');
    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('beat 10');
    expect(movedMs).toBeGreaterThan(400);
  });

  it('fails a run whose test writes something other than a progress record on its channel, and reads it as no progress', async () => {
    const workspace = await createWorkspace();
    // The reporter is broken: it writes a line that is not the record, then waits on its lifeline. Only the refusal ends
    // it, or the test runner's death.
    await workspace.write(
      'broken-reporter.js',
      [
        OWNED_GROUP_LINE,
        LIFELINE,
        "const { connect } = require('node:net');",
        `const socket = connect(process.env.${PROGRESS_SOCKET_ENV}, () => socket.write('progress: 50%\\n'));`,
        "socket.on('error', () => {});",
        '',
      ].join('\n'),
    );
    const owned: { group?: number } = {};

    const result = await runBoundedExec(
      { command: 'node broken-reporter.js', idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS, killAfterMs: 0 },
      { ...workspace.context, stdout: ownFixtureGroup(owned) },
      createProcessTreeKiller(),
      null,
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain(
      'bounded-exec: progress channel: a progress record is the line moved, not "progress: 50%"',
    );
    expect(result.terminalOutput).not.toContain('made no progress');
    releaseFixtureGroup(owned);
  });
});
