import { afterAll, afterEach, beforeAll, describe, expect, it, jest } from 'bun:test';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { closeSync, existsSync } from 'node:fs';
import { access, mkdir, mkdtemp, open, readdir, readFile, realpath, rm, writeFile } from 'node:fs/promises';
import { createConnection, createServer, type Socket } from 'node:net';
import { tmpdir, userInfo } from 'node:os';
import { dirname, join } from 'node:path';
import { enclosingTreeMarker, outsideTreesTmpdir } from '@smoothbricks/cargo-retain/testing/outside-trees';
import { churnScript, openForProbe, writerRemains } from '../../__tests__/churn-group.js';
import { FAKE_BUN_INVOKED, FAKE_BUN_RAN, fakeBun } from '../../__tests__/fake-bun.js';
import { onProgressClock } from '../../__tests__/progress-clock.js';
import { standInCowshed, type StandInMode } from '../../__tests__/stand-in-cowshed.js';
import { standInReservations } from '../../__tests__/stand-in-mbx-reservations.js';
import { BOUNDED_TEST_IDLE_TIMEOUT_MS } from '../../bounded-test-policy.js';
import { processGroupHasMembers } from '../../process-group.js';
import { ownedSocketDirectory, processesOf } from '../../testing.js';
import { TEST_GATE_ENV, TEST_GATE_SERVED_ENV } from './case-gate.js';
import type { CpuLivenessReader } from './cpu-liveness.js';
import { type CpuPool, createCpuPool, takeParentCpuTokens } from './cpu-pool.js';
import { CPU_RISING_CLASS } from './cpu-rise.js';
import { endpointCapabilities } from './endpoint-life.js';
import {
  type BoundedExecContext,
  type BoundedExecResult,
  createProcessTreeKiller,
  type ProcessTreeKiller,
  resolveCowshedExecutable,
  runBoundedExec,
  type TempVolume,
} from './executor.js';
import { GATEWAY_SOCKET } from './gateway-lease.js';
import { captureHangDiagnostics, HANG_CAPTURE_MS, type HangDiagnostics } from './hang-diagnostics.js';
import { MBX_QUEUE_POLL_MS } from './mbx-queue.js';
import { MBX_AGING_MS_ENV, RESERVATIONS_ENV, RESERVATIONS_UNSERVED_ENV } from './mbx-reservations.js';
import { MUTATION_REPORT_ARTIFACT, MUTATION_REPORT_ENV, TASK_ARTIFACTS_ENV } from './mutation-report.js';
import { deriveCargoLockIds, resolveCargoDirectories } from './native-fixture-compile.js';
import { createNoSpaceWatch } from './no-space.js';
import { cowshedSubtreeOwner, type SubtreeOwner } from './owned-subtree.js';
import { readLastPeak } from './peak-charge.js';
import { CPU_POOL_ENV, type InheritedCpuPool, readInheritedCpuPool } from './pool-environment.js';
import { PROGRESS_SOCKET_ENV } from './progress-channel.js';
import {
  ARCHIVES_KEPT,
  createHostCommands,
  createHostTaskDirectory,
  describeRamTempError,
  PRODUCTION,
  RAM_TEMP_CAPACITY_BYTES,
  type RamTempAcquisition,
  type RamTempError,
  type RamTempLease,
  ramTempPaths,
  RamTempVolume,
  recognizeHostLease,
  type Result,
} from './ram-temp.js';
import { CPU_TOKENS_ENV } from './runner-sizing.js';
import { isClosedTestResult, TEST_RESULTS_FILE } from './test-results.js';
import { readRecord, type TempVolumeSpace, VERDICT_FILE, writeRecord } from './verdict.js';

const workspaces: string[] = [];
const ownedProcessGroups = new Set<number>();
const originalStdoutWrite = process.stdout.write;
const originalStderrWrite = process.stderr.write;

/**
 * The first line of a long-lived fixture: its process group, which the test owns from then on. afterEach kills every
 * owned group, so a test that fails or is aborted mid-run leaves none of its fixture behind.
 */
const OWNED_GROUP_LINE =
  "console.log('owned-pgid=' + require('node:child_process').execFileSync('ps', ['-o', 'pgid=', '-p', String(process.pid)], { encoding: 'utf8' }).trim());";
/** A fixture's lifeline: bounded-exec holds the write end of its stdin, so a test runner that dies ends it too. */
const LIFELINE = "process.stdin.on('end', () => process.exit(0));\nprocess.stdin.resume();";

/** A run's stdout reader that owns the group its fixture names on its first line ({@link OWNED_GROUP_LINE}). */
function ownFixtureGroup(owned: { group?: number }): (chunk: string) => void {
  return (chunk) => {
    const named = /owned-pgid=(\d+)/.exec(chunk)?.[1];
    if (named === undefined || owned.group !== undefined) return;
    owned.group = Number(named);
    ownedProcessGroups.add(owned.group);
  };
}

/** The run is over: its fixture's group is empty, and the test gives up its claim before the pgid can be reused. */
function releaseFixtureGroup(owned: { group?: number }): void {
  if (owned.group === undefined) throw new Error('the fixture never named its process group');
  expect(processGroupHasMembers(owned.group)).toBe(false);
  ownedProcessGroups.delete(owned.group);
}

/** What the nextest cases declare as `parallelism`, and so what they ask: the suite runs under no inherited ceiling. */
const nextestWant = 8;

/**
 * Every sizing variable a holder exports to its command (specs/cowshed/05_gateway.md, "Runners are sized to the count",
 * "Cargo reads its holder's jobserver"). This suite's own process runs under them when a gate's `bounded-exec` started
 * it, and the executor reads them as inherited ceilings and pool beside the ones its cases construct, so the suite clears
 * them (specs/cowshed/08_testing.md: fixtures clear every inherited sizing variable before they set their own).
 * `MBX_SCHEDULER` is the switch of mbx's one pool (mbx-pool.ts): under a gate job's canonical mbx environment it would
 * reserve every leaf a case runs on its run's endpoint, and no case here is about that pool. `MBX_SCHED_DISABLE` is what
 * a reservation hands its work: a gate's leaf that runs this suite reserved, so the suite would read itself as nested
 * inside a grant (mbxPool), and the case about mbx's pool builds its
 * own. `MBX_SCHEDULER_PRIORITY` is the job's priority in that pool: a gate job carries `normal`, and the case about the
 * pool asserts the priority of a job that names none. `MBX_RESERVATIONS_SOCKET` is the endpoint of the Nx run that ran
 * this suite: a case about mbx's pool serves its own. `BOUNDED_EXEC_RESERVATIONS_UNSERVED` is why that run served none,
 * which a case about a run without an endpoint sets itself.
 */
const INHERITED_SIZING_ENV = [
  CPU_POOL_ENV,
  CPU_TOKENS_ENV,
  'NEXTEST_TEST_THREADS',
  'RUST_TEST_THREADS',
  'CARGO_BUILD_JOBS',
  'GOMAXPROCS',
  'RAYON_NUM_THREADS',
  'TOKIO_WORKER_THREADS',
  'CARGO_MAKEFLAGS',
  'MAKEFLAGS',
  'MFLAGS',
  'MBX_SCHEDULER',
  'MBX_SCHED_DISABLE',
  'MBX_SCHEDULER_PRIORITY',
  RESERVATIONS_ENV,
  RESERVATIONS_UNSERVED_ENV,
  TEST_GATE_SERVED_ENV,
  MBX_AGING_MS_ENV,
] as const;
const inheritedSizing = INHERITED_SIZING_ENV.map((name) => [name, process.env[name]] as const);

/**
 * Prints the budget variables it sees, then what a grandchild sees: a command's environment reaches its descendants,
 * so a budget that leaked past its grant shows on both lines.
 */
const BUDGET_PROBE = `const { execFileSync } = require('node:child_process');
const read = 'JSON.stringify([process.env.${CPU_POOL_ENV} ?? null, process.env.${CPU_TOKENS_ENV} ?? null])';
console.log(JSON.stringify([process.env.${CPU_POOL_ENV} ?? null, process.env.${CPU_TOKENS_ENV} ?? null]));
console.log(execFileSync('node', ['-p', read]).toString().trim());
`;

describe('@smoothbricks/nx-plugin:bounded-exec', () => {
  beforeAll(() => {
    for (const name of INHERITED_SIZING_ENV) {
      delete process.env[name];
    }
  });

  afterAll(() => {
    for (const [name, value] of inheritedSizing) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  });

  afterEach(async () => {
    process.stdout.write = originalStdoutWrite;
    process.stderr.write = originalStderrWrite;
    for (const pid of ownedProcessGroups) {
      try {
        process.kill(-pid, 'SIGKILL');
      } catch (cause) {
        const code = cause instanceof Error && 'code' in cause ? cause.code : undefined;
        if (code !== 'ESRCH') {
          throw new Error(`cleanup owned readiness process group pgid=${pid} failed`, { cause });
        }
      } finally {
        ownedProcessGroups.delete(pid);
      }
    }
    await Promise.all(workspaces.splice(0).map((workspace) => rm(workspace, { recursive: true, force: true })));
  });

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

  it('ends a runaway CPU-only spin loop at the hard cpuActiveTimeoutMs ceiling and names it a build inside the test', async () => {
    if (process.platform === 'win32') return;
    const workspace = await createWorkspace();
    const record = { task: { id: 'app:test', hash: null }, directory: join(workspace.root, 'compile') };
    // A runaway compile/spin inside a test: its tree gains real CPU via procinfo and reports nothing. Real timers:
    // CPU progress extends idleTimeoutMs (15s) up to cpuActiveTimeoutMs (20s), where the pre-signal capture runs and
    // ends the runaway loop with CPU_RISING_CLASS and cpuRising naming compile.js.
    await workspace.write(
      'compile.js',
      [
        OWNED_GROUP_LINE,
        LIFELINE,
        'const burn = () => {',
        '  const until = Date.now() + 50;',
        '  while (Date.now() < until) {}',
        '  setImmediate(burn);',
        '};',
        'burn();',
        '',
      ].join('\n'),
    );
    const owned: { group?: number } = {};

    const result = await runBoundedExec(
      {
        command: 'node compile.js',
        idleTimeoutMs: HANG_CAPTURE_MS + 5_000,
        cpuActiveTimeoutMs: HANG_CAPTURE_MS + 10_000,
        killAfterMs: 0,
      },
      { ...workspace.context, record, stdout: ownFixtureGroup(owned) },
      createProcessTreeKiller(),
      null,
    );

    const output = result.terminalOutput;
    expect(result.success).toBe(false);
    expect(output).toContain('Command made no progress');
    expect(output).toContain(`cpuActiveTimeoutMs=${HANG_CAPTURE_MS + 10_000}`);
    expect(output).toContain(CPU_RISING_CLASS);
    const verdict = (await readRecord(record.directory))?.verdict;
    if (verdict?.outcome !== 'wedged') throw new Error(`the run is not wedged: ${JSON.stringify(verdict)}`);
    expect(
      verdict.cpuRising.some((rise) => rise.command.includes('compile.js')),
      output,
    ).toBe(true);
    releaseFixtureGroup(owned);
  });

  it('uses kernel CPU liveness to spare CPU-active work past idleTimeoutMs, kill sleeping hangs at idleTimeoutMs, and cap spin loops at cpuActiveTimeoutMs', async () => {
    const workspace = await createWorkspace();
    // Deterministic walk on a fake awake clock + injected CpuLivenessReader (standing in for the OS):
    // 1. CPU-active work outlives idleTimeoutMs (180s) up to 240s with zero hang captures and passes on exit.
    // 2. Sleeping hang (0 CPU delta) is killed promptly at idleTimeoutMs (180s).
    // 3. Runaway spin-loop (continuous CPU delta, never finishes) is killed at default 3x ceiling (540s).
    const limit = BOUNDED_TEST_IDLE_TIMEOUT_MS;
    const startedUs = 1_792_000_000_000_000;
    const makeReader = (cpuPerTickMs: number): CpuLivenessReader => {
      let ticks = 0;
      return {
        processGroups: null,
        processLineages: (pids) => pids.map((pid) => ({ pid, ppid: 1, pgid: pid, zombie: false })),
        childPids: () => [],
        startedUs: () => startedUs,
        cpuTimeNs: () => {
          ticks += 1;
          return BigInt(ticks * cpuPerTickMs) * 1_000_000n;
        },
      };
    };

    const socketRoot = await ownedSocketDirectory('cpu-liveness-', 'done.sock');
    workspaces.push(socketRoot);
    const doneSocket = join(socketRoot, 'done.sock');
    const clientConnected = Promise.withResolvers<Socket>();
    const server = createServer((sock) => clientConnected.resolve(sock));
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject);
      server.listen(doneSocket, resolve);
    });
    await workspace.write(
      'gated-worker.js',
      [
        "const { connect } = require('node:net');",
        `const s = connect(${JSON.stringify(doneSocket)}, () => console.log('worker-ready'));`,
        "s.on('data', () => { console.log('worker-done'); process.exit(0); });",
        "s.on('error', () => process.exit(1));",
        '',
      ].join('\n'),
    );

    jest.useFakeTimers();
    let awake = 0;
    const clock = jest.spyOn(performance, 'now').mockImplementation(() => awake);
    const advance = async (stepMs: number): Promise<void> => {
      awake += stepMs;
      jest.advanceTimersByTime(stepMs);
      await Promise.resolve();
    };
    const captures: number[] = [];
    const fakeCapture = (request: { awakeExpiresAtMs: number; awakeNow(): number }) => {
      captures.push(request.awakeExpiresAtMs);
      const now = Date.now();
      return Promise.resolve({
        startedAtMs: now,
        capturedAtMs: now,
        offsetFromExpiryMs: 0,
        outcome: 'none' as const,
        lockWaits: [],
        cpuRising: [],
        text: 'fake capture\n',
      });
    };
    try {
      // Phase 1: actively burning CPU (5s CPU per 15s sample) survives past 180s to 240s, then finishes cleanly.
      const ready1 = Promise.withResolvers<void>();
      let activeStdout = '';
      const activeRun = runBoundedExec(
        { command: 'node gated-worker.js', idleTimeoutMs: limit, killAfterMs: 0 },
        {
          ...workspace.context,
          stdout: (chunk) => {
            activeStdout += chunk;
            if (chunk.includes('worker-ready')) ready1.resolve();
          },
        },
        createProcessTreeKiller(),
        null,
        null,
        fakeCapture,
        null,
        undefined,
        makeReader(5_000),
      );
      await ready1.promise;
      const sock = await clientConnected.promise;
      // Advance 240s in 5s steps (divides both the 15s sample interval and 10s pre-expiry capture mark).
      for (let elapsed = 0; elapsed < 240_000; elapsed += 5_000) {
        await advance(5_000);
      }
      expect(captures).toEqual([]);
      sock.end('go\n');
      const activeResult = await activeRun;
      expect(activeResult.success, activeResult.terminalOutput).toBe(true);
      expect(activeStdout).toContain('worker-done');
      expect(activeResult.terminalOutput).not.toContain('made no progress');

      // Phase 2: sleeping hang (0 CPU delta) is killed promptly at idleTimeoutMs (180s).
      awake = 0;
      captures.length = 0;
      const ready2 = Promise.withResolvers<void>();
      const sleepRun = runBoundedExec(
        {
          command: 'node -e "console.log(\'sleep-ready\'); process.stdin.resume()"',
          idleTimeoutMs: limit,
          killAfterMs: 0,
        },
        {
          ...workspace.context,
          stdout: (chunk) => {
            if (chunk.includes('sleep-ready')) ready2.resolve();
          },
        },
        createProcessTreeKiller(),
        null,
        null,
        fakeCapture,
        null,
        undefined,
        makeReader(0),
      );
      await ready2.promise;
      for (let elapsed = 0; elapsed < limit; elapsed += 5_000) {
        await advance(5_000);
      }
      const sleepResult = await sleepRun;
      expect(sleepResult.success).toBe(false);
      expect(sleepResult.terminalOutput).toContain(`idleTimeoutMs=${limit}`);
      expect(sleepResult.terminalOutput).not.toContain('cpuActiveTimeoutMs=');
      expect(captures).toEqual([limit]);

      // Phase 3: runaway infinite spin-loop (continuous CPU delta) is bounded at default 3x ceiling (540s).
      awake = 0;
      captures.length = 0;
      const ready3 = Promise.withResolvers<void>();
      const spinRun = runBoundedExec(
        {
          command: 'node -e "console.log(\'spin-ready\'); process.stdin.resume()"',
          idleTimeoutMs: limit,
          killAfterMs: 0,
        },
        {
          ...workspace.context,
          stdout: (chunk) => {
            if (chunk.includes('spin-ready')) ready3.resolve();
          },
        },
        createProcessTreeKiller(),
        null,
        null,
        fakeCapture,
        null,
        undefined,
        makeReader(5_000),
      );
      await ready3.promise;
      for (let elapsed = 0; elapsed < 3 * limit; elapsed += 5_000) {
        await advance(5_000);
      }
      const spinResult = await spinRun;
      expect(spinResult.success).toBe(false);
      expect(spinResult.terminalOutput).toContain(`idleTimeoutMs=${limit}, cpuActiveTimeoutMs=${3 * limit}`);
      expect(captures).toEqual([3 * limit]);
    } finally {
      clock.mockRestore();
      jest.useRealTimers();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('refuses cpuActiveTimeoutMs when idleTimeoutMs is absent or larger than cpuActiveTimeoutMs', async () => {
    const workspace = await createWorkspace();
    const withoutIdle = await runBoundedExec(
      { command: 'true', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS, cpuActiveTimeoutMs: 1_000 },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );
    expect(withoutIdle.success).toBe(false);
    expect(withoutIdle.terminalOutput).toContain('cpuActiveTimeoutMs requires idleTimeoutMs');

    const smaller = await runBoundedExec(
      { command: 'true', idleTimeoutMs: 5_000, cpuActiveTimeoutMs: 4_000 },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );
    expect(smaller.success).toBe(false);
    expect(smaller.terminalOutput).toContain(
      'cpuActiveTimeoutMs requires idleTimeoutMs and must be at least idleTimeoutMs',
    );
  });

  it("counts bun's dots on stderr as finished tests", async () => {
    const workspace = await createWorkspace();
    // bun --dots writes one dot per finished test and no newline until another stream writes.
    await workspace.write(
      'dots.js',
      [
        'let done = 0;',
        'const timer = setInterval(() => {',
        "  process.stderr.write('.');",
        '  if (++done === 8) { clearInterval(timer); process.stderr.write("\\n"); }',
        '}, 120);',
        '',
      ].join('\n'),
    );

    const { result } = await onProgressClock(
      (chunk) => /^\.+$/.test(chunk),
      300,
      () =>
        runBoundedExec(
          { command: 'node dots.js', idleTimeoutMs: 400 },
          workspace.context,
          createProcessTreeKiller(),
          null,
        ),
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('........');
  });

  it('applies the absolute ceiling to a command that keeps talking forever', async () => {
    const workspace = await createWorkspace();
    await workspace.write('runaway.js', ["setInterval(() => console.log('still here'), 10);", ''].join('\n'));

    const result = await runBoundedExec(
      { command: 'node runaway.js', timeoutMs: 300, idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS, killAfterMs: 0 },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('Command timed out after');
    expect(result.terminalOutput).toContain('timeoutMs=300');
    expect(result.terminalOutput).not.toContain('made no progress');
  });

  it('imposes no progress bound when idleTimeoutMs is omitted', async () => {
    const workspace = await createWorkspace();
    const go = join(workspace.root, 'go.fifo');
    expect(spawnSync('mkfifo', [go]).status).toBe(0);
    // Says `started`, then goes silent until the test writes `go.fifo`.
    await workspace.write(
      'silent.js',
      [
        "const fs = require('node:fs');",
        "console.log('started');",
        "fs.readFileSync('go.fifo');",
        "console.log('late');",
        '',
      ].join('\n'),
    );
    const { promise: started, resolve: sawStarted } = Promise.withResolvers<void>();
    process.stdout.write = captureWrite([], (text) => {
      if (text.includes('started')) sawStarted();
    });
    // Every bound is armed as the command spawns, before it can say `started`. The clock then moves to just short of
    // the ceiling while the command is silent: any progress bound would have fired there, and the ceiling has not.
    // Only then is the command released, so the run ends by its own exit.
    jest.useFakeTimers();
    let result: BoundedExecResult;
    try {
      const run = runBoundedExec(
        { command: 'node silent.js', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );
      await started;
      jest.advanceTimersByTime(BOUNDED_TEST_IDLE_TIMEOUT_MS - 1);
      await writeFile(go, 'go\n');
      result = await run;
    } finally {
      jest.useRealTimers();
    }

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('late');
    expect(result.terminalOutput).not.toContain('made no progress');
  });

  it('uses graceful timeout termination before force-killing on POSIX', async () => {
    if (process.platform === 'win32') {
      return;
    }

    const workspace = await createWorkspace();
    const ready = join(workspace.root, 'cooperative-ready.fifo');
    const handled = join(workspace.root, 'handled.txt');
    expect(spawnSync('mkfifo', [ready]).status).toBe(0);
    await workspace.write(
      'cooperative.js',
      [
        "const fs = require('node:fs');",
        "process.on('SIGTERM', () => {",
        "  fs.writeFileSync('handled.txt', 'handled pid=' + process.pid + '\\n');",
        '  process.exit(0);',
        '});',
        "fs.writeFileSync('cooperative-ready.fifo', 'ready pid=' + process.pid + '\\n');",
        'process.stdin.resume();',
        '',
      ].join('\n'),
    );
    let handlerPid: number | undefined;
    const termination = armedKiller('cooperative SIGTERM handler', async (pid) => {
      handlerPid = await armedPid(ready, pid, 'cooperative SIGTERM handler');
      expect(handlerPid, `handler readiness must name the command leader pid=${pid}`).toBe(pid);
    });

    // The ceiling is the subject; the grace after the graceful signal is the leg's backstop, so the command ends by its
    // handler alone however slowly a loaded host runs it.
    const result = await runBoundedExec(
      { command: 'exec node cooperative.js', timeoutMs: 50, killAfterMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
      workspace.context,
      termination.killer,
      null,
    );

    await termination.armed();
    // This fixture has no descendants; runBoundedExec has observed its leader's exit.
    termination.release();
    expect(result.success).toBe(false);
    expect(await readFile(handled, 'utf8'), `cooperative handler pid=${handlerPid} must handle SIGTERM`).toBe(
      `handled pid=${handlerPid}\n`,
    );
    expect(termination.calls).toEqual(['SIGTERM']);
  });

  it('force-kills after killAfterMs when graceful termination is ignored on POSIX', async () => {
    if (process.platform === 'win32') {
      return;
    }

    const workspace = await createWorkspace();
    const ignoring = ignoresTerm(workspace.root);
    const calls: Array<{ pid: number; signal: NodeJS.Signals }> = [];
    const killer: ProcessTreeKiller = {
      async kill(pid, signal) {
        if (signal === 'SIGTERM') await ignoring.armed();
        calls.push({ pid, signal });
        process.kill(-pid, signal);
      },
    };

    const result = await runBoundedExec(
      {
        command: ignoring.command,
        timeoutMs: 50,
        killAfterMs: 50,
      },
      workspace.context,
      killer,
      null,
    );

    expect(result.success).toBe(false);
    // The graceful signal comes first and once; every signal after it is a SIGKILL, at least one, and each names the
    // one group.
    expect(calls[0]?.signal).toBe('SIGTERM');
    const forced = calls.slice(1);
    expect(forced.length).toBeGreaterThanOrEqual(1);
    expect(forced.every(({ signal }) => signal === 'SIGKILL')).toBe(true);
    expect(new Set(calls.map(({ pid }) => pid)).size).toBe(1);
  });

  it('says a graceful signal that failed, and ends the command all the same', async () => {
    if (process.platform === 'win32') {
      return;
    }

    const workspace = await createWorkspace();
    const real = createProcessTreeKiller();
    let signalled: number | undefined;
    const killer: ProcessTreeKiller = {
      async kill(pid, signal) {
        signalled = pid;
        ownedProcessGroups.add(pid);
        if (signal === 'SIGTERM') throw new Error('the signal was refused');
        await real.kill(pid, signal);
      },
    };

    // Nothing waits on the graceful pass, so the force-kill is what ends the command, and it is made although the pass
    // before it failed.
    const result = await runBoundedExec(
      { command: 'exec sleep 600', timeoutMs: 1, killAfterMs: 0 },
      workspace.context,
      killer,
      null,
    );

    if (signalled === undefined) throw new Error('the killer was never asked to signal the command');
    const group = signalled;
    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain(`Terminating process group ${group} failed: the signal was refused`);
    // The force-kill returns once the group is empty or has given up, so a group still listed is a survivor.
    expect(processGroupHasMembers(group), result.terminalOutput).toBe(false);
    ownedProcessGroups.delete(group);
  });

  it('returns after force-kill even when the process tree ignores SIGKILL', async () => {
    // Real clock: this is the platform kill/reap path. Fake timers cannot
    // drive child_process exit or SIGKILL delivery.
    if (process.platform === 'win32') {
      return;
    }
    const workspace = await createWorkspace();
    let leaked: number | undefined;
    const killer: ProcessTreeKiller = {
      async kill(pid) {
        leaked = pid;
      },
    };
    const result = await runBoundedExec(
      { command: 'node -e "process.stdin.resume()"', timeoutMs: 50, killAfterMs: 10 },
      workspace.context,
      killer,
      null,
    );
    // The command never exits and the killer delivers nothing, so the run returned by giving up on the tree after its
    // force-kill, not by the command ending: the command is still alive here.
    if (leaked === undefined) throw new Error('the killer was never asked to kill the command');
    const pid = leaked;
    expect(() => process.kill(pid, 0)).not.toThrow();
    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('Force-killing timed out command');
    if (leaked !== undefined) {
      try {
        process.kill(-leaked, 'SIGKILL');
      } catch {
        // Already gone.
      }
      try {
        process.kill(leaked, 'SIGKILL');
      } catch {
        // Already gone.
      }
    }
  });

  it('forwards args by default and can suppress unparsed args', async () => {
    const workspace = await createWorkspace();

    const forwarded = await runBoundedExec(
      {
        command: 'node -e "console.log(process.argv.slice(1).join(\',\'))"',
        args: ['first'],
        __unparsed__: ['second'],
        timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
      },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );
    const suppressed = await runBoundedExec(
      {
        command: 'node -e "console.log(process.argv.slice(1).join(\',\'))"',
        args: ['first'],
        __unparsed__: ['second'],
        forwardAllArgs: false,
        timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
      },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );

    expect(forwarded.success).toBe(true);
    expect(forwarded.terminalOutput).toContain('first,second');
    expect(suppressed.success).toBe(true);
    expect(suppressed.terminalOutput).toContain('first');
    expect(suppressed.terminalOutput).not.toContain('second');
  });

  it('kills a POSIX child process group on timeout', async () => {
    if (process.platform === 'win32') {
      return;
    }

    const workspace = await createWorkspace();
    const ready = join(workspace.root, 'descendant-ready.fifo');
    const lifetime = join(workspace.root, 'descendant-lifetime.fifo');
    expect(spawnSync('mkfifo', [ready, lifetime]).status).toBe(0);
    await workspace.write(
      'group-child.js',
      [
        "const fs = require('node:fs');",
        "fs.openSync('descendant-lifetime.fifo', 'w');",
        "fs.writeFileSync('descendant-ready.fifo', 'ready pid=' + process.pid + '\\n');",
        // Its stdin is /dev/null, so it holds itself: a wait no event ever ends, until a signal does.
        'Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);',
        '',
      ].join('\n'),
    );
    await workspace.write(
      'spawn-child.js',
      [
        "import { spawn } from 'node:child_process';",
        "spawn(process.execPath, ['group-child.js'], { stdio: 'ignore' });",
        'process.stdin.resume();',
        '',
      ].join('\n'),
    );
    // Only the descendant owns the writer and it never exits on its own: EOF observes its kill, not a time horizon.
    const closed = readToEnd(lifetime);
    let descendantPid: number | undefined;
    const termination = armedKiller('process-group descendant', async (pid) => {
      descendantPid = await armedPid(ready, pid, 'process-group descendant');
      expect(descendantPid, `ready descendant must differ from group leader pid=${pid}`).not.toBe(pid);
    });

    const result = await runBoundedExec(
      { command: 'exec node spawn-child.js', timeoutMs: 50, killAfterMs: 50 },
      workspace.context,
      termination.killer,
      null,
    );

    await termination.armed();
    const descendantOutput = await closed;
    termination.release();
    expect(descendantOutput, `ready descendant pid=${descendantPid} must close its lifetime FIFO on exit`).toBe('');
    expect(result.success).toBe(false);
  });

  it('force-kills what outlives a timed-out command in its process group', async () => {
    if (process.platform === 'win32') {
      return;
    }

    const workspace = await createWorkspace();
    const fifo = join(workspace.root, 'straggler.fifo');
    const ready = join(workspace.root, 'straggler-ready.fifo');
    expect(spawnSync('mkfifo', [fifo, ready]).status).toBe(0);
    // The leader exits on SIGTERM. The subshell beside it ignores SIGTERM, a disposition its
    // `tail` inherits. The reader echoes the subshell's line before it announces readiness, so the
    // signal, which waits for that announcement, never ends the run before its output is written.
    // Every script descendant inherits the lifetime FIFO, so EOF proves all of them ended, not
    // just the ignoring child. A fork during signal delivery inherits that witness too.
    await workspace.write(
      'straggle.sh',
      [
        'exec 3>"$1"',
        '( trap "" TERM; echo ready; exec tail -f /dev/null ) | {',
        '  read -r line; echo "$line"; echo armed >"$2"; exec tail -f /dev/null',
        '}',
        '',
      ].join('\n'),
    );
    // All script descendants own a writer; the read ends only when the last one exits.
    const straggler = readToEnd(fifo);
    const termination = armedKiller('TERM-ignoring FIFO straggler', async (pid) => {
      expect(await readToEnd(ready), `straggler readiness pgid=${pid} must follow trap and FIFO open`).toBe('armed\n');
    });

    // Nothing ends the command on its own: its subshell and `tail` never exit, so the bound is the event that ends
    // the run, and the killer holds its signal until the announcement above. A short bound races no output.
    const result = await runBoundedExec(
      { command: `sh straggle.sh ${fifo} ${ready}`, timeoutMs: 200, killAfterMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
      workspace.context,
      termination.killer,
      null,
      null,
    );

    await termination.armed();
    const stragglerOutput = await straggler;
    termination.release();
    expect(result.terminalOutput).toContain('ready');
    expect(stragglerOutput).toBe('');
    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('Force-killing what the timed-out command left in its process group');
    expect(
      [...ownedProcessGroups],
      'leader exit and straggler FIFO EOF retire cleanup authority; afterEach must not signal their stale PGID',
    ).toEqual([]);
  });

  it('force-kills a group whose members fork as the force-kill goes out, leaving none behind', async () => {
    if (process.platform === 'win32') {
      return;
    }

    const workspace = await createWorkspace();
    const lifetime = join(workspace.root, 'churn-lifetime.fifo');
    const ready = join(workspace.root, 'churn-ready.fifo');
    expect(spawnSync('mkfifo', [lifetime, ready]).status).toBe(0);
    // macOS does not hold a fork back for a group signal in flight, so a member forked as SIGKILL goes out is not
    // reached by it. The command exits on SIGTERM; its forkers and sleepers ignore it and keep forking, so the
    // force-kill is made on a group that forks as fast as it can. Every member holds the write end of `lifetime`: its
    // end of file is the death of the last one, and a force-kill that is not repeated leaves a member that only the
    // backstop ends. The bound only starts the termination, and the killer holds its first signal until the group is up,
    // so the force-kill is made while the forkers still fork.
    await workspace.write('churn.sh', churnScript({ ignoreTerm: true }));
    const reader = openForProbe(lifetime);
    const gone = readToEnd(lifetime);
    const termination = armedKiller('churn group', async (pid) => {
      expect(await readToEnd(ready), `churn readiness must name the command's own pid=${pid}`).toBe(`${pid}\n`);
    });

    const result = await runBoundedExec(
      { command: `exec sh churn.sh ${lifetime} ${ready}`, timeoutMs: 1, killAfterMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
      workspace.context,
      termination.killer,
      null,
      null,
    );

    await termination.armed();
    try {
      // The force-kill returns once the group is empty or has given up, so no member is dying: a holder of the FIFO is
      // a survivor.
      expect(writerRemains(reader), result.terminalOutput).toBe(false);
    } finally {
      closeSync(reader);
    }
    expect(await gone, result.terminalOutput).toBe('');
    termination.release();
    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('Force-killing what the timed-out command left in its process group');
    // The graceful signal goes first and once; then only SIGKILL, at least one, and every one names the one group.
    const [first, ...forced] = termination.delivered;
    expect(first?.signal).toBe('SIGTERM');
    expect(forced.length).toBeGreaterThanOrEqual(1);
    expect(forced.every(({ signal }) => signal === 'SIGKILL')).toBe(true);
    expect(new Set(termination.delivered.map(({ pid }) => pid)).size).toBe(1);
  });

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
      expect(reported).toEqual({
        tmpdir: expect.stringMatching(new RegExp(`^${hostLease}/[A-Za-z0-9]{5}$`)),
        gotmpdir: expect.stringMatching(new RegExp(`^${hostLease}/[A-Za-z0-9]{5}$`)),
        temp: expect.stringMatching(new RegExp(`^${hostLease}/[A-Za-z0-9]{5}$`)),
        tmp: expect.stringMatching(new RegExp(`^${hostLease}/[A-Za-z0-9]{5}$`)),
        gocache: goCache,
      });
      if (typeof reported === 'object' && reported !== null && 'tmpdir' in reported && 'gotmpdir' in reported) {
        expect(reported.gotmpdir).toBe(reported.tmpdir);
      }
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

  it("names the run's own jobserver fifo to its command, never one the target's env names", async () => {
    const workspace = await createWorkspace();
    const injected = '-j --jobserver-auth=fifo:/injected';
    const command = `node -e "console.log(JSON.stringify([process.env.CARGO_MAKEFLAGS, process.env.MAKEFLAGS, process.env.${CPU_POOL_ENV}]))"`;
    const result = await withPool(2, (pool) =>
      runBoundedExec(
        {
          command,
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          env: { CARGO_MAKEFLAGS: injected, MAKEFLAGS: injected, MFLAGS: injected },
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
        inheritedFrom(pool),
      ),
    );
    expect(result.success).toBe(true);
    for (const name of ['CARGO_MAKEFLAGS', 'MAKEFLAGS', 'MFLAGS']) {
      expect(result.terminalOutput).toContain(
        `cowshed: ${name} in the target's env is ignored: the CPU budget sets it`,
      );
    }
    // Cargo and make both read the fifo beside the sub-pool's socket that this run serves its descendants.
    expect(result.terminalOutput).toMatch(
      /^\["-j --jobserver-auth=fifo:(\/\S+)\/j","-j --jobserver-auth=fifo:\1\/j","\1\/p\.sock"\]$/m,
    );
    expect(result.terminalOutput).not.toContain('/injected');
  });

  it('says nothing and runs as asked when it inherits no pool', async () => {
    const workspace = await createWorkspace();

    const result = await runBoundedExec(
      { command: 'node -e "console.log(\'ran\')"', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toBe('ran\n');
  });

  it("hears an mbx cargo leaf's grant and release stream", async () => {
    const workspace = await createWorkspace();
    // One shell mapping check; the pure table owns hold counts and clock policy.
    const bin = join(workspace.root, 'stand-in-mbx');
    await mkdir(bin);
    await writeFile(
      join(bin, 'mbx'),
      '#!/bin/sh\nif [ "$1" = stats ]; then printf \'{"version":2,"scheduler":{"activity":[]}}\\n\'; exit; fi\nexit 97\n',
      { mode: 0o755 },
    );
    await writeFile(join(bin, 'cargo'), '#!/bin/sh\neval "printf ggrr >&$MBX_GRANT_FD"\nprintf "ran\\n"\n', {
      mode: 0o755,
    });
    const saved = {
      PATH: process.env.PATH,
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      MBX_SCHEDULER_TESTS: process.env.MBX_SCHEDULER_TESTS,
    };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env.MBX_SCHEDULER_TESTS = '1';
    try {
      const result = await runBoundedExec(
        {
          command: 'cargo nextest run',
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );

      expect(result.success, result.terminalOutput).toBe(true);
      expect(result.terminalOutput).toContain('ran\n');
      expect(result.terminalOutput).toMatch(/cowshed: mbx cargo granted elapsed=\d+ms\n/);
      expect(result.terminalOutput).not.toContain('Bad file descriptor');
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
    }
  });

  it("reserves a run's leaves over one connection to its mbx endpoint, starting no mbx process, each on its grant", async () => {
    // fs_usage on 2026-11-01: each leaf's `mbx reserve` and the worker that held its lease, two mbx execs per Nx task,
    // made 1.15M filesystem operations in 3 s, almost all dynamic loading, and kept the host's vnode table recycling.
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-mbx');
    await mkdir(bin);
    const invoked = join(workspace.root, 'mbx-invoked');
    await writeFile(join(bin, 'mbx'), `#!/bin/sh\nprintf '%s\\n' "$*" >> '${invoked}'\nexit 97\n`, { mode: 0o755 });
    await writeFile(
      join(bin, 'stryker'),
      '#!/bin/sh\nprintf "stryker %s tokens=%s cpus=%s nested=%s\\n" "$*" "$BOUNDED_EXEC_CPU_TOKENS" "$MBX_RESERVE_CPUS" "$MBX_SCHED_DISABLE"\n',
      { mode: 0o755 },
    );
    const endpoint = await standInReservations(() => 2);
    const saved = {
      PATH: process.env.PATH,
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
    };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = endpoint.socket;
    try {
      const leaves = 3;
      const results = await Promise.all(
        Array.from({ length: leaves }, () =>
          runBoundedExec(
            { command: 'stryker run --concurrency=6', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
            workspace.context,
            createProcessTreeKiller(),
            null,
          ),
        ),
      );

      for (const result of results) {
        expect(result.success, result.terminalOutput).toBe(true);
        expect(result.terminalOutput).toContain('cowshed: mbx reserve wait start cpus=6 priority=low\n');
        expect(result.terminalOutput).toMatch(/cowshed: mbx reserve granted elapsed=\d+ms priority=low\n/);
        // Granted 2 of the 6 it asked for, it runs on 2, and mbx work inside runs under that grant.
        expect(result.terminalOutput).toContain('stryker run --concurrency=2 tokens=2 cpus=2 nested=1\n');
        expect(result.terminalOutput).toContain('cowshed: mbx reserve running cpus=2 asked=6\n');
      }
      expect(await readdir(workspace.root)).not.toContain('mbx-invoked');
      expect(endpoint.connections()).toBe(1);
      expect(endpoint.reserves.map(({ cpus, priority }) => ({ cpus, priority }))).toEqual(
        Array.from({ length: leaves }, () => ({ cpus: 6, priority: 'low' })),
      );
      await endpoint.released(leaves);
      const byId = (left: number, right: number) => left - right;
      expect([...endpoint.releases].sort(byId)).toEqual(endpoint.reserves.map(({ id }) => id).sort(byId));
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await endpoint.close();
    }
  });

  it('bounds child compiler and runtime concurrency to the granted cores on a reserved process leaf under mbx', async () => {
    const workspace = await createWorkspace();
    const endpoint = await standInReservations((heard) => Math.min(heard.cpus, 2));
    const saved = {
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
    };
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = endpoint.socket;
    const probe =
      'printf "tokens=%s reserve=%s disable=%s dir=[%s] cargo=%s go=%s rayon=%s tokio=%s rust=%s nextest=%s\\n" ' +
      '"$BOUNDED_EXEC_CPU_TOKENS" "$MBX_RESERVE_CPUS" "$MBX_SCHED_DISABLE" "$MBX_SCHED_DIR" ' +
      '"$CARGO_BUILD_JOBS" "$GOMAXPROCS" "$RAYON_NUM_THREADS" "$TOKIO_WORKER_THREADS" "$RUST_TEST_THREADS" "$NEXTEST_TEST_THREADS"';
    try {
      const single = await runBoundedExec(
        { command: probe, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );
      expect(single.success, single.terminalOutput).toBe(true);
      expect(single.terminalOutput).toContain(
        'tokens=1 reserve=1 disable=1 dir=[] cargo=1 go=1 rayon=1 tokio=1 rust=1 nextest=1\n',
      );

      const multi = await runBoundedExec(
        { command: probe, parallelism: 4, env: { GOMAXPROCS: '1' }, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );
      expect(multi.success, multi.terminalOutput).toBe(true);
      expect(multi.terminalOutput).toContain(
        'tokens=2 reserve=2 disable=1 dir=[] cargo=2 go=1 rayon=2 tokio=2 rust=2 nextest=2\n',
      );
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await endpoint.close();
    }
  });

  //#region smoo/cowshed!n/a-minimum-for-a-whole-suite
  const runWallFloorLeaf = async (agingMs: number | null) => {
    // 600 tests of 1 s each, asking for 6 cores, idleTimeoutMs = 180 s:
    // - liveness alone: on 1 thread a test finishes every 1 s <= 180 s, so liveness = 1.
    // - LPT wall on full ask (6 threads): 600 / 6 * 1 s = 100 s.
    // - with aging_ms = 30 s, target wall = 100 s + 30 s = 130 s.
    // - walls on 4, 5, 6 threads are 150 s, 120 s, 100 s -> fewest within 130 s is 5.
    // - without aging_ms, no wall floor applies -> min = 1 (omitted on the request).
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-stryker');
    await mkdir(bin);
    await writeFile(join(bin, 'stryker'), '#!/bin/sh\necho ran\n', { mode: 0o755 });
    const directory = join(workspace.root, 'record');
    await mkdir(directory);
    const lines = Array.from({ length: 600 }, (_, i) => JSON.stringify({ id: `suite::t-${i}`, durationMs: 1_000 }));
    await writeFile(join(directory, TEST_RESULTS_FILE), `${lines.join('\n')}\n`);
    const endpoint = await standInReservations(
      (heard) => heard.cpus,
      agingMs === null ? { gates: true } : { gates: true, agingMs },
    );
    const probed = await new Promise<string>((resolve, reject) => {
      const client = createConnection(endpoint.socket);
      client.setEncoding('utf8');
      let reply = '';
      client.on('connect', () => client.write('{"type":"capabilities"}\n'));
      client.on('data', (chunk: string) => {
        reply += chunk;
        const end = reply.indexOf('\n');
        if (end !== -1) {
          client.destroy();
          resolve(reply.slice(0, end));
        }
      });
      client.on('error', reject);
    });
    const capabilities = endpointCapabilities(probed);
    const saved = {
      PATH: process.env.PATH,
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
      [MBX_AGING_MS_ENV]: process.env[MBX_AGING_MS_ENV],
    };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = endpoint.socket;
    if (capabilities.agingMs !== null) process.env[MBX_AGING_MS_ENV] = String(capabilities.agingMs);
    else delete process.env[MBX_AGING_MS_ENV];
    try {
      const result = await runBoundedExec(
        { command: 'stryker run --concurrency=6', idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS, killAfterMs: 0 },
        { ...workspace.context, record: { task: { id: 'app:test', hash: null }, directory } },
        createProcessTreeKiller(),
        null,
      );
      await endpoint.released(1);
      return {
        result,
        reserves: endpoint.reserves.map(({ cpus, priority, min }) => ({ cpus, priority, min })),
      };
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await endpoint.close();
    }
  };

  it('floors a whole-suite leaf minimum so its LPT wall stays within one aging bound of its full ask', async () => {
    const { result, reserves } = await runWallFloorLeaf(30_000);
    expect(result.success, result.terminalOutput).toBe(true);
    expect(result.terminalOutput).toContain('cowshed: mbx reserve wait start cpus=6 min=5 priority=low\n');
    expect(reserves).toEqual([{ cpus: 6, priority: 'low', min: 5 }]);
  });

  it('names no wall-floor minimum when the endpoint omits the aging bound', async () => {
    const { result, reserves } = await runWallFloorLeaf(null);
    expect(result.success, result.terminalOutput).toBe(true);
    expect(result.terminalOutput).toContain('cowshed: mbx reserve wait start cpus=6 priority=low\n');
    expect(reserves).toEqual([{ cpus: 6, priority: 'low', min: null }]);
  });
  //#endregion smoo/cowshed!n/a-minimum-for-a-whole-suite

  it('sends job_id beside job_started_ms only for an interactive leaf with MBX_SCHEDULER_JOB_ID set', async () => {
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-bin');
    await mkdir(bin);
    await writeFile(join(bin, 'stryker'), '#!/bin/sh\necho ok\n', { mode: 0o755 });
    const endpoint = await standInReservations(() => 2);
    const saved = {
      PATH: process.env.PATH,
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      MBX_SCHEDULER_PRIORITY: process.env.MBX_SCHEDULER_PRIORITY,
      MBX_SCHEDULER_JOB_STARTED_MS: process.env.MBX_SCHEDULER_JOB_STARTED_MS,
      MBX_SCHEDULER_JOB_ID: process.env.MBX_SCHEDULER_JOB_ID,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
    };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = endpoint.socket;
    const jobId = 'job-0198f2c0b7e34dc795f17b238b331c80-7';
    try {
      for (const leaf of [
        { priority: 'interactive', started: '1700000000000', jobId },
        { priority: 'interactive', started: '1700000000000', jobId: '' },
        { priority: 'normal', started: '1700000000000', jobId },
      ]) {
        process.env.MBX_SCHEDULER_PRIORITY = leaf.priority;
        process.env.MBX_SCHEDULER_JOB_STARTED_MS = leaf.started;
        process.env.MBX_SCHEDULER_JOB_ID = leaf.jobId;
        const result = await runBoundedExec(
          { command: 'stryker run --concurrency=4', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
          workspace.context,
          createProcessTreeKiller(),
          null,
        );
        expect(result.success, result.terminalOutput).toBe(true);
      }
      await endpoint.released(3);
      expect(
        endpoint.reserves.map(({ priority, job_started_ms, job_id }) => ({ priority, job_started_ms, job_id })),
      ).toEqual([
        { priority: 'interactive', job_started_ms: 1_700_000_000_000, job_id: jobId },
        { priority: 'interactive', job_started_ms: 1_700_000_000_000, job_id: null },
        { priority: 'normal', job_started_ms: null, job_id: null },
      ]);
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await endpoint.close();
    }
  });
  //#region smoo/cowshed!n/a-case-starts-on-a-core
  /**
   * A prebuilt nextest leaf that asks for six cores and is granted one. Its stand-in runner prints its thread count
   * and, where it is named a gate, takes two cases through it as mbx's shim does: the second arrives while the first
   * still holds the grant's one core.
   */
  const gatedNextest = async (served: boolean) => {
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-cargo');
    await mkdir(bin);
    const endpoint = await standInReservations(() => 1);
    const cases = join(bin, 'cases.cjs');
    await writeFile(
      cases,
      `const { createConnection } = require('node:net');
const arrive = (test) => new Promise((resolve, reject) => {
  const client = createConnection(process.env.${TEST_GATE_ENV});
  client.setEncoding('utf8');
  client.on('connect', () => client.write(JSON.stringify({ binary: 'pkg::bin', test }) + '\\n'));
  client.on('data', (line) => { console.log('ran ' + test + ' on ' + line.trim()); resolve(client); });
  client.on('error', reject);
});
(async () => {
  const first = await arrive('a');
  const second = await arrive('b');
  second.destroy();
  first.destroy();
})();
`,
    );
    await writeFile(
      join(bin, 'cargo'),
      `#!/bin/sh\nprintf 'cargo threads=%s\\n' "$NEXTEST_TEST_THREADS"\nif [ -n "$${TEST_GATE_ENV}" ]; then exec '${process.execPath}' '${cases}'; fi\n`,
      { mode: 0o755 },
    );
    const saved = {
      PATH: process.env.PATH,
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
      [TEST_GATE_SERVED_ENV]: process.env[TEST_GATE_SERVED_ENV],
    };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = endpoint.socket;
    if (served) process.env[TEST_GATE_SERVED_ENV] = '1';
    else delete process.env[TEST_GATE_SERVED_ENV];
    try {
      const result = await runBoundedExec(
        {
          command: 'cargo nextest run --binaries-metadata m.json --test-threads=6',
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          killAfterMs: 0,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );
      if (served) await endpoint.released(2);
      return { result, reserves: endpoint.reserves.map(({ cpus, priority, name }) => ({ cpus, priority, name })) };
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await endpoint.close();
    }
  };

  it("starts a gated nextest leaf on every thread of its ask and each case on a core: the grant's, or one reserved for that case", async () => {
    const { result, reserves } = await gatedNextest(true);
    expect(result.success, result.terminalOutput).toBe(true);
    expect(result.terminalOutput).toContain('cowshed: mbx reserve running cpus=1 asked=6\n');
    expect(result.terminalOutput).toContain('cargo threads=6\n');
    expect(result.terminalOutput).toContain('ran a on go\n');
    expect(result.terminalOutput).toContain('ran b on go\n');
    expect(result.terminalOutput).toMatch(
      /cowshed: mbx reserve cases own=1 lent=1 queued=0 running_at_end=0 lent_core_s=0 waited_case_s=0\n/,
    );
    expect(reserves).toEqual([
      { cpus: 6, priority: 'low', name: null },
      { cpus: 1, priority: 'low', name: 'nextest:pkg::bin::b' },
    ]);
  });

  it('records a gated case still waiting when its leaf ends at the no-progress bound as never started, beside the case that ran', async () => {
    // A land gate's leaf of 2026-11-21: one core, one case on it past the bound, fifteen waiting for a pool core that a
    // full pool never granted; the teardown then handed the freed core to a waiting case, recorded as a 0.1 s run.
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-cargo');
    await mkdir(bin);
    // The leaf's own request is granted one core; a case's request waits, as a full pool keeps it.
    const endpoint = await standInReservations((heard) => (heard.name === null ? 1 : null));
    const cases = join(bin, 'cases.cjs');
    await writeFile(
      cases,
      `const { createConnection } = require('node:net');
const started = Date.now();
const event = (value) => process.stdout.write(JSON.stringify(value) + '\\n');
const arrive = (test, ran) => {
  event({ type: 'test', event: 'started', name: 'pkg::bin$' + test });
  const client = createConnection(process.env.${TEST_GATE_ENV});
  client.setEncoding('utf8');
  client.on('connect', () => client.write(JSON.stringify({ binary: 'pkg::bin', test }) + '\\n'));
  client.on('data', (line) => {
    console.error('ran ' + test + ' on ' + line.trim());
    ran();
  });
  client.on('error', () => {});
};
process.on('SIGTERM', () => {
  const exec_time = (Date.now() - started) / 1000;
  event({ type: 'test', event: 'failed', name: 'pkg::bin$held', exec_time });
  event({ type: 'test', event: 'failed', name: 'pkg::bin$queued', exec_time });
  process.exit(1);
});
// The queued case arrives once the held one runs, and nothing but the leaf's bound ends either: their open
// connections keep this process waiting.
arrive('held', () => arrive('queued', () => {}));
`,
    );
    await writeFile(join(bin, 'cargo'), `#!/bin/sh\nexec '${process.execPath}' '${cases}'\n`, { mode: 0o755 });
    const saved = {
      PATH: process.env.PATH,
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
      [TEST_GATE_SERVED_ENV]: process.env[TEST_GATE_SERVED_ENV],
    };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = endpoint.socket;
    process.env[TEST_GATE_SERVED_ENV] = '1';
    const directory = join(workspace.root, 'record');
    try {
      const result = await runBoundedExec(
        {
          command: 'cargo nextest run --binaries-metadata m.json --message-format libtest-json-plus',
          idleTimeoutMs: 1_500,
          killAfterMs: 2_000,
        },
        { ...workspace.context, record: { task: { id: 'app:test', hash: null }, directory } },
        createProcessTreeKiller(),
        null,
      );
      expect(result.success, result.terminalOutput).toBe(false);
      expect(result.terminalOutput).toContain('ran held on go');
      expect(result.terminalOutput).not.toContain('ran queued on go');
      expect(result.terminalOutput).toMatch(/cowshed: mbx reserve cases own=1 lent=0 queued=1 running_at_end=1 /);
      const verdict = (await readRecord(directory))?.verdict;
      expect(verdict?.outcome).toBe('wedged');
      if (verdict?.outcome !== 'wedged') throw new Error(`the run is not wedged: ${JSON.stringify(verdict)}`);
      expect(verdict.idleMs).toBe(1_500);
      const results = (await readFile(join(directory, TEST_RESULTS_FILE), 'utf8'))
        .split('\n')
        .filter((line) => line !== '')
        .map((line): unknown => JSON.parse(line))
        .filter(isClosedTestResult);
      const held = results.find((row) => row.id === 'pkg::bin::held');
      const queued = results.find((row) => row.id === 'pkg::bin::queued');
      expect(held?.status).toBe('fail');
      expect(held?.durationMs).toBeNumber();
      expect(held?.waitMs).toBeUndefined();
      expect(queued?.status).toBe('fail');
      expect(queued?.durationMs, JSON.stringify(results)).toBeNull();
      expect(queued?.waitMs, JSON.stringify(results)).toBeNumber();
      expect(queued?.waitMs, JSON.stringify(results)).toBeGreaterThan(0);
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await endpoint.close();
    }
  });
  it("sizes a nextest leaf to its grant where its run's mbx gates no cases, and names it no gate", async () => {
    const { result, reserves } = await gatedNextest(false);
    expect(result.success, result.terminalOutput).toBe(true);
    expect(result.terminalOutput).toContain('cargo threads=1\n');
    expect(result.terminalOutput).not.toContain('mbx reserve cases');
    expect(reserves).toEqual([{ cpus: 6, priority: 'low', name: null }]);
  });

  it("starts a second case of a nextest leaf granted one of its run pool's eight tokens on a lent token once its siblings release theirs", async () => {
    // A held job's Nx run on 2026-11-19: one host suite was granted 1 of the run pool's 8 tokens beside its siblings,
    // which took 4, 2 and 1, and ran its cases one at a time to its end, long after they had released theirs.
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-cargo');
    await mkdir(bin);
    const cases = join(bin, 'cases.cjs');
    // The second case arrives when the first holds the grant's one token, and the first ends only once the second ran.
    await writeFile(
      cases,
      `const { createConnection } = require('node:net');
const arrive = (test) => new Promise((resolve, reject) => {
  const client = createConnection(process.env.${TEST_GATE_ENV});
  client.setEncoding('utf8');
  client.on('connect', () => client.write(JSON.stringify({ binary: 'pkg::bin', test }) + '\\n'));
  client.on('data', (line) => { console.log('ran ' + test + ' on ' + line.trim()); resolve(client); });
  client.on('error', reject);
});
(async () => {
  const first = await arrive('a');
  const second = await arrive('b');
  second.destroy();
  first.destroy();
})();
`,
    );
    await writeFile(
      join(bin, 'cargo'),
      `#!/bin/sh\nprintf 'cargo threads=%s\\n' "$NEXTEST_TEST_THREADS"\nif [ -n "$${TEST_GATE_ENV}" ]; then exec '${process.execPath}' '${cases}'; fi\n`,
      { mode: 0o755 },
    );
    const saved = { PATH: process.env.PATH, [TEST_GATE_SERVED_ENV]: process.env[TEST_GATE_SERVED_ENV] };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env[TEST_GATE_SERVED_ENV] = '1';
    try {
      const result = await withPool(nextestWant, async (pool) => {
        const parent = inheritedFrom(pool);
        const siblings: { release: () => void }[] = [];
        for (const want of [4, 2, 1]) {
          const sibling = await takeParentCpuTokens(parent, want, null);
          if (!sibling.granted) throw new Error(`the pool refused a sibling ${want} tokens: ${sibling.reason}`);
          siblings.push(sibling);
        }
        // The siblings end once the leaf's first case runs: from then on seven of the pool's eight tokens are free.
        process.stdout.write = captureWrite([], (text) => {
          if (text.includes('ran a on go')) for (const sibling of siblings) sibling.release();
        });
        return runBoundedExec(
          {
            command: `cargo nextest run --binaries-metadata m.json --test-threads=${nextestWant}`,
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
            killAfterMs: 0,
          },
          workspace.context,
          createProcessTreeKiller(),
          null,
          parent,
        );
      });
      expect(result.success, result.terminalOutput).toBe(true);
      expect(result.terminalOutput).toMatch(
        /cowshed: cpu-pool wait done elapsed=\d+ms status=ok tokens=1\/8 runner=nextest/,
      );
      expect(result.terminalOutput).toContain(`cargo threads=${nextestWant}\n`);
      expect(result.terminalOutput).toContain('ran a on go\n');
      expect(result.terminalOutput).toContain('ran b on go\n');
      expect(result.terminalOutput).toMatch(
        /cowshed: cpu-pool cases own=1 lent=1 queued=0 running_at_end=0 lent_core_s=0 waited_case_s=\d+\n/,
      );
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
    }
  });

  it('tells its pool that its cases ask for themselves, and each case request the work its leaf has left', async () => {
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-cargo');
    await mkdir(bin);
    const cases = join(bin, 'cases.cjs');
    await writeFile(
      cases,
      `const { createConnection } = require('node:net');
const arrive = (test) => new Promise((resolve, reject) => {
  const client = createConnection(process.env.${TEST_GATE_ENV});
  client.setEncoding('utf8');
  client.on('connect', () => client.write(JSON.stringify({ binary: 'pkg::bin', test }) + '\\n'));
  client.on('data', () => resolve(client));
  client.on('error', reject);
});
(async () => {
  const first = await arrive('a');
  const second = await arrive('b');
  second.destroy();
  first.destroy();
})();
`,
    );
    await writeFile(join(bin, 'cargo'), `#!/bin/sh\nexec '${process.execPath}' '${cases}'\n`, { mode: 0o755 });
    const saved = { PATH: process.env.PATH, [TEST_GATE_SERVED_ENV]: process.env[TEST_GATE_SERVED_ENV] };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env[TEST_GATE_SERVED_ENV] = '1';
    const pool = await fakePool();
    try {
      const result = await runBoundedExec(
        {
          command: `cargo nextest run --binaries-metadata m.json --test-threads=${nextestWant}`,
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          killAfterMs: 0,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
        pool.inherited,
      );
      expect(result.success, result.terminalOutput).toBe(true);
      expect(pool.requests).toMatchObject([
        { op: 'cpu-pool', want: nextestWant, gated: true },
        { op: 'cpu-pool', want: 1, lend: true, left: 0, task: 'nextest:pkg::bin::b' },
      ]);
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await pool.close();
    }
  });
  //#endregion smoo/cowshed!n/a-case-starts-on-a-core
  it.each([
    [
      'its run published why its endpoint did not start',
      'mbx reservations ended with status 1: mbx: reservations need scheduler.enabled',
      "the run's endpoint did not start (mbx reservations ended with status 1: mbx: reservations need scheduler.enabled)",
    ],
    [
      'its run published nothing',
      undefined,
      `the run published neither an endpoint nor why it has none (${RESERVATIONS_UNSERVED_ENV} is unset too)`,
    ],
  ] as const)('refuses a reserved leaf whose run serves no endpoint, naming why: %s', async (_case, unserved, why) => {
    const workspace = await createWorkspace();
    const saved = {
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
      [RESERVATIONS_UNSERVED_ENV]: process.env[RESERVATIONS_UNSERVED_ENV],
    };
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    delete process.env[RESERVATIONS_ENV];
    if (unserved === undefined) delete process.env[RESERVATIONS_UNSERVED_ENV];
    else process.env[RESERVATIONS_UNSERVED_ENV] = unserved;
    try {
      const result = await runBoundedExec(
        { command: 'touch ran.marker', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );

      expect(result.success).toBe(false);
      expect(result.terminalOutput).toContain(`and ${RESERVATIONS_ENV} names none: ${why}`);
      expect(existsSync(join(workspace.root, 'ran.marker'))).toBe(false);
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
    }
  });

  it("ends a reserved leaf whose run's endpoint is gone with a verdict naming the refused reservation", async () => {
    // A long-lived Nx client once forked a later run's leaves with an earlier run's endpoint, closed with that run
    // (patches/README.md, "A task's environment lives for one run"); each leaf was ended with SIGTERM, recorded as a
    // bare `failed` with no test, and said it was "killed by SIGTERM" as if from outside.
    const workspace = await createWorkspace();
    // A socket path short enough to bind, in an owned directory that is already gone, as a closed run's endpoint is.
    const gone = await ownedSocketDirectory('mbx-r-gone-', 'r.sock');
    await rm(gone, { recursive: true });
    const socket = join(gone, 'r.sock');
    const directory = join(workspace.root, 'record');
    const saved = {
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
    };
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = socket;
    try {
      const result = await runBoundedExec(
        { command: 'touch ran.marker', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        { ...workspace.context, record: { task: { id: 'app:test', hash: null }, directory } },
        createProcessTreeKiller(),
        null,
      );

      expect(result.success).toBe(false);
      expect(existsSync(join(workspace.root, 'ran.marker'))).toBe(false);
      expect((await readRecord(directory))?.verdict).toMatchObject({
        outcome: 'operational',
        tests: [],
        cause: { kind: 'reservation-refused', endpoint: socket, errno: 'ENOENT' },
      });
      expect(result.terminalOutput).toContain(
        'Command was ended by bounded-exec because mbx did not grant the reservation: ',
      );
      expect(result.terminalOutput).not.toContain('was killed by');
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
    }
  });
  /**
   * A prebuilt nextest leaf whose run's stand-in endpoint records what it was asked for, and whether the fixture had
   * run by then, and grants all it was asked for.
   */
  const reservedNextest = async (fixtureCommand: string, unitsCommand: string | null, fixtureTimeoutMs: number) => {
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-cargo');
    await mkdir(bin);
    const reservations: { cpus: number; fixtureRan: boolean }[] = [];
    const endpoint = await standInReservations((heard) => {
      reservations.push({ cpus: heard.cpus, fixtureRan: existsSync(join(workspace.root, 'fixture-ran')) });
      return heard.cpus;
    });
    await writeFile(join(bin, 'cargo'), '#!/bin/sh\nprintf "cargo %s threads=%s\\n" "$*" "$NEXTEST_TEST_THREADS"\n', {
      mode: 0o755,
    });
    const saved = {
      PATH: process.env.PATH,
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
    };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = endpoint.socket;
    try {
      const result = await runBoundedExec(
        {
          command: 'cargo nextest run --binaries-metadata m.json --test-threads=6',
          fixtureCommand,
          fixtureTimeoutMs,
          ...(unitsCommand === null ? {} : { unitsCommand }),
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          killAfterMs: 0,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );
      return { result, reservation: reservations[0] ?? null };
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await endpoint.close();
    }
  };

  //#region smoo/cowshed!n/build-precedes-reservation
  it('builds a reserved leaf’s fixture before it reserves, then asks for no more cores than it has units', async () => {
    // A prebuilt nextest piece knows its tests only once its fixture has written the test build's metadata; reserved
    // for every core it can use, a piece of two slow tests held the idle rest of its grant for its whole run.
    const { result, reservation } = await reservedNextest(
      'printf built > fixture-ran; echo fixture-said',
      "printf 'crate a\\ncrate b\\n'",
      BOUNDED_TEST_IDLE_TIMEOUT_MS,
    );

    expect(result.success, result.terminalOutput).toBe(true);
    expect(reservation).toEqual({ cpus: 2, fixtureRan: true });
    // The fixture's own output still reaches the run's; only the units are counted.
    expect(result.terminalOutput).toContain('fixture-said\n');
    const granted = /cowshed: mbx reserve running cpus=(\d+) asked=2\n/.exec(result.terminalOutput)?.[1];
    expect(granted).toBeDefined();
    expect(result.terminalOutput).toContain(`--test-threads=${granted} threads=${granted}\n`);
  });

  it('ends a fixture that hangs before its leaf reserves on the fixture’s own ceiling', async () => {
    // No grant arrives while the fixture runs, so only a ceiling started at spawn can end it.
    const { result, reservation } = await reservedNextest(
      'node -e "process.stdin.resume()"',
      "printf 'crate a\\n'",
      150,
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('Fixture command timed out after');
    expect(result.terminalOutput).toContain('fixtureTimeoutMs=150');
    expect(reservation).toBeNull();
  });

  it('builds the fixture of a reserved leaf that counts no units before it reserves', async () => {
    const { result, reservation } = await reservedNextest(
      'printf built > fixture-ran',
      null,
      BOUNDED_TEST_IDLE_TIMEOUT_MS,
    );

    expect(result.success, result.terminalOutput).toBe(true);
    expect(reservation).toMatchObject({ fixtureRan: true });
  });

  it('holds no grant while a reserved leaf’s fixture waits', async () => {
    // A fixture waiting on Cargo's build-directory lock under a grant held the cores the lock's holder waited for.
    const { result, reservation } = await reservedNextest('node -e "process.stdin.resume()"', null, 150);

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('Fixture command timed out after');
    expect(reservation).toBeNull();
  });
  //#endregion smoo/cowshed!n/build-precedes-reservation

  it('fails a reserved leaf whose units cannot be counted, reserving nothing', async () => {
    const { result, reservation } = await reservedNextest(
      'printf built > fixture-ran',
      'echo cannot-list >&2; exit 4',
      BOUNDED_TEST_IDLE_TIMEOUT_MS,
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('cannot-list');
    expect(result.terminalOutput).toContain(
      'Fixture command exited with status 4: { printf built > fixture-ran; } >&2 && echo cannot-list',
    );
    expect(reservation).toBeNull();
  });

  it.each([
    ['Vitest', 'vitest', 'vitest run', '--maxWorkers'],
    ['Go test', 'go', 'go test ./...', '-p='],
  ] as const)(
    'runs a %s leaf under mbx uncapped: no reservation, its own default workers',
    async (_runner, program, command, sizing) => {
      // On 2026-10-31 a downstream gate's `bun vitest run` leaves each reserved 17 of 18 cores (Vitest's default, one
      // worker per core but one), and a gate's `go test ./... -p="$(nproc)"` leaf 18 (Go's default, one package per core).
      // mbx's ordered admission held every reservation queued behind them while the pool drained.
      const workspace = await createWorkspace();
      const bin = join(workspace.root, 'stand-in-mbx');
      await mkdir(bin);
      const invoked = join(workspace.root, 'mbx-invoked');
      await writeFile(join(bin, 'mbx'), `#!/bin/sh\nprintf '%s\\n' "$*" >> '${invoked}'\nexit 97\n`, { mode: 0o755 });
      await writeFile(join(bin, program), `#!/bin/sh\nprintf "${program} %s\\n" "$*"\n`, { mode: 0o755 });
      const endpoint = await standInReservations(() => 1);
      const saved = {
        PATH: process.env.PATH,
        MBX_SCHEDULER: process.env.MBX_SCHEDULER,
        MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
        NX_PARALLEL: process.env.NX_PARALLEL,
        [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
      };
      process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
      process.env.MBX_SCHEDULER = '1';
      process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
      process.env.NX_PARALLEL = '18';
      process.env[RESERVATIONS_ENV] = endpoint.socket;
      try {
        const result = await runBoundedExec(
          { command, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
          workspace.context,
          createProcessTreeKiller(),
          null,
        );

        expect(result.success, result.terminalOutput).toBe(true);
        expect(result.terminalOutput).toContain(`${program} `);
        expect(result.terminalOutput).not.toContain(sizing);
        expect(result.terminalOutput).not.toContain('mbx reserve');
        expect(await readdir(workspace.root)).not.toContain('mbx-invoked');
        expect(endpoint.reserves).toEqual([]);
      } finally {
        for (const [name, value] of Object.entries(saved)) {
          if (value === undefined) delete process.env[name];
          else process.env[name] = value;
        }
        await endpoint.close();
      }
    },
  );

  it('does not charge admission wait in either in-place nextest chain leg', async () => {
    const workspace = await createWorkspace();
    const directory = await ownedSocketDirectory('admission-chain-', 'control.sock');
    const endpoint = join(directory, 'control.sock');
    const sockets = new Set<Socket>();
    const server = createServer((socket) => {
      sockets.add(socket);
      socket.on('close', () => sockets.delete(socket));
      socket.on('error', () => socket.destroy());
    });
    server.listen(endpoint);
    await once(server, 'listening');
    const bin = join(workspace.root, 'stand-in-cargo');
    await mkdir(bin);
    await writeFile(join(bin, 'cargo'), '#!/bin/sh\nexec node queued-runner.js\n', { mode: 0o755 });
    // The plugin's helper names this checkout's target directory; the stand-in answers as it does.
    await writeFile(join(bin, 'smoo-nx-nextest-binaries'), '#!/bin/sh\necho "$PWD/target"\n', { mode: 0o755 });
    await workspace.write(
      'queued-runner.js',
      [
        "const { connect } = require('node:net');",
        "const { writeSync } = require('node:fs');",
        "const socket = connect(process.env.ADMISSION_SOCKET, () => console.log('queued-for-admission'));",
        "socket.once('data', () => {",
        "  writeSync(Number(process.env.MBX_GRANT_FD), 'gr');",
        "  console.log('ran');",
        '  socket.end();',
        '});',
        "socket.on('error', error => { throw error; });",
      ].join('\n'),
    );
    const saved = { MBX_SCHEDULER: process.env.MBX_SCHEDULER, MBX_CACHE_DIR: process.env.MBX_CACHE_DIR };
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    let snapshots = 0;
    try {
      const { result, movedMs } = await onProgressClock(
        (chunk) => {
          if (!chunk.includes('queued-for-admission')) return false;
          // Admission is released only after the injected clock crosses the idle bound.
          queueMicrotask(() =>
            queueMicrotask(() => {
              for (const socket of sockets) if (!socket.destroyed) socket.write('admit');
            }),
          );
          return true;
        },
        2 * BOUNDED_TEST_IDLE_TIMEOUT_MS,
        () =>
          runBoundedExec(
            {
              command: `cargo --frozen nextest run --target-dir-remap "$(${bin}/smoo-nx-nextest-binaries target-dir)" && cargo --frozen nextest run --run-ignored only`,
              idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
              killAfterMs: 0,
              env: { PATH: `${bin}:${process.env.PATH ?? ''}`, MBX_SCHEDULER_TESTS: '1', ADMISSION_SOCKET: endpoint },
            },
            workspace.context,
            createProcessTreeKiller(),
            null,
            null,
            undefined,
            null,
            {
              // This fixture advances the executor's idle clock, not an external control-plane read.
              now: () => 0,
              probe: async (file, args) => {
                expect(file).toBe('mbx');
                expect(args).toEqual(['stats', '--scheduler', '--json', '--activity']);
                snapshots += 1;
                return {
                  status: 'exited',
                  code: 0,
                  stdout: '{"version":2,"scheduler":{"activity":[]}}',
                  stderr: '',
                };
              },
              lineages: async (pids) => {
                throw new Error(`empty activity must not read native lineages: ${pids.join(',')}`);
              },
            },
          ),
      );
      expect(snapshots).toBeGreaterThan(0);
      expect(result.success, result.terminalOutput).toBe(true);
      expect(result.terminalOutput.match(/ran\n/g)).toHaveLength(2);
      expect(movedMs).toBe(4 * BOUNDED_TEST_IDLE_TIMEOUT_MS);
      expect(result.terminalOutput).not.toContain('Command made no progress');
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await rm(directory, { recursive: true, force: true });
    }
  });

  it.each(['queued', 'failed', 'admitted', 'fresh'] as const)(
    'maps public admission observations into a %s run, and a failed snapshot kills nothing',
    async (mode) => {
      const workspace = await createWorkspace();
      const directory = await ownedSocketDirectory('admission-observer-', 'control.sock');
      const endpoint = join(directory, 'control.sock');
      const sockets = new Set<Socket>();
      let release: string | null = null;
      const send = (message: string): void => {
        release = message;
        for (const socket of sockets) socket.write(message);
      };
      const server = createServer((socket) => {
        sockets.add(socket);
        socket.on('close', () => sockets.delete(socket));
        socket.on('error', () => socket.destroy());
        if (release !== null) socket.write(release);
      });
      server.listen(endpoint);
      await once(server, 'listening');
      const bin = join(workspace.root, 'observer-cargo');
      await mkdir(bin);
      await writeFile(join(bin, 'cargo'), '#!/bin/sh\nexec node observer-runner.js\n', { mode: 0o755 });
      await workspace.write(
        'observer-runner.js',
        [
          "const { connect } = require('node:net');",
          "const { writeSync } = require('node:fs');",
          'const socket = connect(process.env.ADMISSION_SOCKET, () => {',
          "  if (process.env.OBSERVER_MODE === 'fresh') {",
          "    writeSync(Number(process.env.MBX_GRANT_FD), 'g');",
          "    console.log('advance-idle');",
          '  }',
          '});',
          "socket.on('data', message => {",
          "  if (message.toString() === 'admit') writeSync(Number(process.env.MBX_GRANT_FD), 'g');",
          "  else if (message.toString() === 'exit') process.exit(7);",
          "  else if (message.toString() === 'pass') process.exit(0);",
          "  else console.log('advance-poll');",
          '});',
          "socket.on('error', error => { throw error; });",
        ].join('\n'),
      );
      const saved = { MBX_SCHEDULER: process.env.MBX_SCHEDULER, MBX_CACHE_DIR: process.env.MBX_CACHE_DIR };
      process.env.MBX_SCHEDULER = '1';
      process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
      const firstSnapshot = Promise.withResolvers<void>();
      let snapshots = 0;
      let running: Promise<BoundedExecResult> | null = null;
      const recordDirectory = join(workspace.root, 'record');
      try {
        const { result } = await onProgressClock(
          (chunk) => {
            if (chunk.includes('queue position=4')) {
              send(mode === 'failed' ? 'observe' : mode === 'admitted' ? 'admit' : 'exit');
            }
            if (mode === 'admitted' && chunk.includes('mbx cargo granted')) send('exit');
            // A failed snapshot leaves the command running: it finishes on its own, here successfully.
            if (mode === 'failed' && chunk.includes('mbx admission snapshot failed')) send('pass');
            if (mode === 'fresh' && chunk.includes('advance-idle')) {
              // Idle expires with the first poll in flight: it must drain it, then request a fresh snapshot.
              queueMicrotask(() => queueMicrotask(() => firstSnapshot.resolve()));
              return true;
            }
            return mode === 'failed' && chunk.includes('advance-poll');
          },
          mode === 'fresh' ? 200 : MBX_QUEUE_POLL_MS,
          () => {
            running = runBoundedExec(
              {
                command: 'cargo nextest run',
                idleTimeoutMs: 100,
                killAfterMs: 0,
                env: {
                  PATH: `${bin}:${process.env.PATH ?? ''}`,
                  MBX_SCHEDULER_TESTS: '1',
                  ADMISSION_SOCKET: endpoint,
                  OBSERVER_MODE: mode,
                },
              },
              { ...workspace.context, record: { task: { id: 'app:test', hash: null }, directory: recordDirectory } },
              createProcessTreeKiller(),
              null,
              null,
              undefined,
              null,
              {
                now: () => 0,
                probe: async (file, args) => {
                  expect(file).toBe('mbx');
                  expect(args).toEqual(['stats', '--scheduler', '--json', '--activity']);
                  snapshots += 1;
                  if (mode === 'fresh' && snapshots === 1) {
                    await firstSnapshot.promise;
                    return {
                      status: 'exited',
                      code: 0,
                      stdout: '{"version":2,"scheduler":{"activity":[]}}',
                      stderr: '',
                    };
                  }
                  if (mode === 'failed' && snapshots > 1) {
                    return { status: 'exited', code: 2, stdout: '', stderr: 'snapshot unavailable' };
                  }
                  return {
                    status: 'exited',
                    code: 0,
                    stderr: '',
                    stdout:
                      '{"version":2,"scheduler":{"activity":[{"kind":"waiter","live":true,"pid":77,"ticket":31,"queue_position":4}]}}',
                  };
                },
                lineages: async (pids) => {
                  const rootPid = pids[0];
                  if (rootPid === undefined) throw new Error('a native lineage read must name its task root');
                  return [
                    { pid: rootPid, ppid: 1, pgid: rootPid, zombie: false },
                    { pid: 77, ppid: rootPid, pgid: rootPid, zombie: false },
                  ];
                },
              },
            );
            return running;
          },
        );
        // A host that cannot answer a snapshot in time (a stalled process table) says so and withholds the admission
        // credit; it ends nothing, so the command's own exit decides the run.
        expect(result.success, result.terminalOutput).toBe(mode === 'failed');
        const verdict = (await readRecord(recordDirectory))?.verdict;
        expect(verdict?.outcome).toBe(mode === 'queued' ? 'queued' : mode === 'failed' ? 'passed' : 'failed');
        if (verdict?.outcome === 'queued') {
          expect(verdict.requests).toEqual([{ pid: 77, ticket: 31, queuePosition: 4 }]);
          expect(verdict.waitedMs).toBeGreaterThanOrEqual(0);
        }
        expect(snapshots).toBeGreaterThanOrEqual(mode === 'failed' || mode === 'fresh' ? 2 : 1);
        expect(result.terminalOutput).not.toContain('Command made no progress');
        if (mode === 'failed') {
          expect(result.terminalOutput).toContain('mbx admission snapshot failed: mbx stats');
          expect(result.terminalOutput).toContain('earns no idle credit');
        }
        if (mode === 'admitted' || mode === 'fresh') expect(result.terminalOutput).toContain('mbx cargo granted');
      } finally {
        firstSnapshot.resolve();
        send('exit');
        try {
          await running;
        } finally {
          for (const socket of sockets) socket.destroy();
          await new Promise<void>((resolve) => server.close(() => resolve()));
          await rm(directory, { recursive: true, force: true });
          for (const [name, value] of Object.entries(saved)) {
            if (value === undefined) delete process.env[name];
            else process.env[name] = value;
          }
        }
      }
    },
  );
  it('resolves the cowshed a run uses, in full precedence order', () => {
    const root = '/workspace';
    // The executor never chdirs, so an empty PATH component names its actual spawn cwd,
    // deliberately not the workspace root: the two directories differ on purpose here.
    const cwd = '/elsewhere';
    // Every level present at once, removed one at a time from the top: each step must fall
    // to exactly the next level, so the order itself is the assertion, not each level alone.
    const everywhere = new Set([
      '/opt/bin/cowshed',
      '/elsewhere/cowshed',
      '/workspace/packages/6-platform/cowshed/bin/cowshed',
      '/workspace/packages/cowshed/bin/cowshed',
      '/workspace/node_modules/@smoothbricks/cowshed/bin/cowshed',
    ]);
    const present = (path: string) => everywhere.has(path);
    const select = (named?: string, inherited?: string, pathValue?: string) =>
      resolveCowshedExecutable(root, named, inherited, pathValue, cwd, present);

    // 1. A target-named executable wins, made absolute against the workspace root.
    expect(select('bin/cowshed', '/valid/bin/cowshed', '/opt/bin')).toBe('/workspace/bin/cowshed');
    // 2. An explicit inherited executable outranks PATH and the workspace launcher — the
    //    precedence createHostCommands always had — and keeps the coordinate the parent
    //    gave it: absolute verbatim, relative untouched for spawn's own resolution,
    //    never retargeted to the workspace root.
    expect(select(undefined, '/valid/bin/cowshed', '/opt/bin')).toBe('/valid/bin/cowshed');
    expect(select(undefined, 'bin/cowshed', '/opt/bin')).toBe('bin/cowshed');
    // 3. An installed cowshed on PATH wins (undefined: the bare name spawn already finds it).
    expect(select(undefined, undefined, '/opt/bin')).toBeUndefined();
    // 3b. An empty PATH component (the leading ':' below) names the current directory, as
    //     POSIX spawn resolution does — here the executor's cwd, not the workspace root:
    //     a cowshed in the cwd is installed too, and one merely in the root is not.
    expect(select(undefined, undefined, ':/usr/bin')).toBeUndefined();
    everywhere.delete('/elsewhere/cowshed');
    everywhere.add('/workspace/cowshed');
    expect(select(undefined, undefined, ':/usr/bin')).toBe('/workspace/packages/6-platform/cowshed/bin/cowshed');
    everywhere.delete('/workspace/cowshed');
    // 4. Only when PATH provides none does the workspace's own launcher answer (layered first, then flat).
    expect(select(undefined, undefined, '/usr/bin')).toBe('/workspace/packages/6-platform/cowshed/bin/cowshed');
    everywhere.delete('/workspace/packages/6-platform/cowshed/bin/cowshed');
    expect(select(undefined, undefined, '/usr/bin')).toBe('/workspace/packages/cowshed/bin/cowshed');
    // 5. A linked workspace's launcher answers when the workspace has none of its own.
    everywhere.delete('/workspace/packages/cowshed/bin/cowshed');
    expect(select(undefined, undefined, '/usr/bin')).toBe('/workspace/node_modules/@smoothbricks/cowshed/bin/cowshed');
    // 6. No cowshed anywhere keeps the bare name, so the spawn failure names the missing tool.
    everywhere.clear();
    expect(select(undefined, undefined, '/usr/bin')).toBeUndefined();
    expect(select(undefined, undefined, undefined)).toBeUndefined();
  });

  it('sizes a runner to the grant its parent pool lent', async () => {
    const workspace = await createWorkspace();
    const lent = lentCount(nextestWant, 3);

    const result = await withPool(3, (pool) =>
      runBoundedExec(
        {
          command: 'node -e "console.log(\'tokens=\' + process.env.BOUNDED_EXEC_CPU_TOKENS)" # nextest run',
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          parallelism: 8,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
        inheritedFrom(pool),
      ),
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain(`tokens=${lent}\n`);
    expect(result.terminalOutput).toMatch(
      new RegExp(
        `^cowshed: cpu-pool wait done elapsed=\\d+ms status=ok tokens=${lent}/${nextestWant} runner=nextest memory=none$`,
        'm',
      ),
    );
  });

  it('lends a runner no more than it asks for', async () => {
    const workspace = await createWorkspace();
    const lent = lentCount(2, 16);

    const result = await withPool(16, (pool) =>
      runBoundedExec(
        {
          command: 'node -e "console.log(\'threads=\' + process.env.NEXTEST_TEST_THREADS)" # nextest run',
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          parallelism: 2,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
        inheritedFrom(pool),
      ),
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain(`threads=${lent}\n`);
    expect(result.terminalOutput).toContain(`status=ok tokens=${lent}/2 runner=nextest`);
  });

  it('records the grant its parent pool lent', async () => {
    const workspace = await createWorkspace();
    const directory = join(workspace.root, 'borrowed');
    const lent = lentCount(nextestWant, 3);

    const result = await withPool(3, (pool) =>
      runBoundedExec(
        { command: 'node -e "0" # nextest run', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS, parallelism: 8 },
        { ...workspace.context, record: { task: { id: 'app:test', hash: null }, directory } },
        createProcessTreeKiller(),
        null,
        inheritedFrom(pool),
      ),
    );

    expect(result.success).toBe(true);
    const record: unknown = JSON.parse(await readFile(join(directory, VERDICT_FILE), 'utf8'));
    expect(record).toHaveProperty('cpu', { tokens: lent, want: nextestWant, waitedMs: expect.any(Number) });
  });

  it('sizes a runner to the memory its recorded peak needs at the parallelism it is lent, not at the parallelism that peak was measured under', async () => {
    // Vitest's peak was measured when it ran on one worker (4 bytes); lent more workers it holds more, in proportion.
    const workspace = await createWorkspace();
    const directory = join(workspace.root, 'scaled');
    await mkdir(directory, { recursive: true });
    await writeRecord(directory, {
      task: 'app:test',
      hash: null,
      verdict: { outcome: 'passed' },
      cpu: { tokens: 1, want: nextestWant, waitedMs: 0 },
      peakBytes: 4,
    });

    // The run has 8 tokens and 10 bytes: 4 bytes a worker leaves room for two.
    const result = await withPool(
      8,
      (pool) =>
        runBoundedExec(
          {
            command: 'node -e "console.log(\'tokens=\' + process.env.BOUNDED_EXEC_CPU_TOKENS)" # nextest run',
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
            parallelism: 8,
          },
          { ...workspace.context, record: { task: { id: 'app:test', hash: null }, directory } },
          createProcessTreeKiller(),
          null,
          inheritedFrom(pool),
        ),
      10,
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('tokens=2\n');
    expect(result.terminalOutput).toContain(`status=ok tokens=2/${nextestWant} runner=nextest memory=4 charged=8`);
  });

  describe('exclusive quiet-tail execution', () => {
    it('asks the parent CPU pool for alone=true on the first run when exclusive is set', async () => {
      const workspace = await createWorkspace();
      const pool = await fakePool();
      try {
        const result = await runBoundedExec(
          {
            command: 'echo quiet-bench',
            exclusive: true,
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          },
          {
            ...workspace.context,
            record: { task: { id: 'app:bench', hash: null }, directory: join(workspace.root, 'bench') },
          },
          createProcessTreeKiller(),
          null,
          pool.inherited,
        );
        expect(result.success).toBe(true);
        expect(result.terminalOutput).toContain('quiet-bench');
        expect(pool.requests.map((request) => request.alone)).toEqual([true]);
      } finally {
        await pool.close();
      }
    });
  });

  describe('a command the kernel killed', () => {
    const task = { id: 'app:test', hash: null };

    it('runs once more, alone in its pool, and says so', async () => {
      const workspace = await createWorkspace();
      const marker = join(workspace.root, 'killed-once');
      const pool = await fakePool();
      try {
        const result = await runBoundedExec(
          {
            command: `if [ -e '${marker}' ]; then echo second; else : > '${marker}'; kill -9 $$; fi`,
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          },
          { ...workspace.context, record: { task, directory: join(workspace.root, 'oom') } },
          createProcessTreeKiller(),
          null,
          pool.inherited,
        );
        expect(result.success).toBe(true);
        expect(result.terminalOutput).toContain('second');
        expect(result.terminalOutput).toContain('the kernel killed the command for memory');
        expect(pool.requests.map((request) => request.alone)).toEqual([undefined, true]);
      } finally {
        await pool.close();
      }
    });

    it('is read from a 137 that no signal of the executor caused, which a shell reports for a killed child', async () => {
      const workspace = await createWorkspace();
      const marker = join(workspace.root, 'exited-137');
      const pool = await fakePool();
      try {
        const result = await runBoundedExec(
          {
            command: `if [ -e '${marker}' ]; then echo second; else : > '${marker}'; exit 137; fi`,
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          },
          { ...workspace.context, record: { task, directory: join(workspace.root, 'oom') } },
          createProcessTreeKiller(),
          null,
          pool.inherited,
        );
        expect(result.success).toBe(true);
        expect(pool.requests.map((request) => request.alone)).toEqual([undefined, true]);
      } finally {
        await pool.close();
      }
    });

    it("is not run again when this executor's own bound killed it, or it failed in its own way", async () => {
      const workspace = await createWorkspace();
      const pool = await fakePool();
      try {
        const expired = await runBoundedExec(
          {
            command: 'node -e "process.on(\'SIGTERM\', () => {}); setInterval(() => {}, 1000)"',
            timeoutMs: 50,
            killAfterMs: 0,
          },
          { ...workspace.context, record: { task, directory: join(workspace.root, 'expired') } },
          createProcessTreeKiller(),
          null,
          pool.inherited,
        );
        expect(expired.success).toBe(false);
        expect(expired.terminalOutput).not.toContain('the kernel killed the command for memory');
        const failed = await runBoundedExec(
          { command: 'exit 3', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
          { ...workspace.context, record: { task, directory: join(workspace.root, 'failed') } },
          createProcessTreeKiller(),
          null,
          pool.inherited,
        );
        expect(failed.success).toBe(false);
        // One request for each run: neither was asked again.
        expect(pool.requests.map((request) => request.alone)).toEqual([undefined, undefined]);
      } finally {
        await pool.close();
      }
    });

    it('is not run again where no pool lends it a place to run alone', async () => {
      const workspace = await createWorkspace();
      const result = await runBoundedExec(
        { command: 'kill -9 $$', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        { ...workspace.context, record: { task, directory: join(workspace.root, 'unpooled') } },
        createProcessTreeKiller(),
        null,
      );
      expect(result.success).toBe(false);
      expect(result.terminalOutput).not.toContain('the kernel killed the command for memory');
    });
  });
  it("records its command's memory peak, and its next run is charged that peak in its run's pool", async () => {
    if (process.platform === 'win32') return;
    const workspace = await createWorkspace();
    const record = { task: { id: 'app:test', hash: null }, directory: join(workspace.root, 'peak') };
    // The command's child holds 64 MiB resident: the peak is the largest process of the command's tree.
    const allocated = 64 * 1024 * 1024;
    const run = (): Promise<BoundedExecResult> =>
      withPool(
        2,
        (pool) =>
          runBoundedExec(
            { command: `node -e "Buffer.alloc(${allocated}).fill(1)"`, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
            { ...workspace.context, record },
            createProcessTreeKiller(),
            null,
            inheritedFrom(pool),
          ),
        // Less than the command's peak: once charged that peak, the run is granted only while nothing else holds memory.
        allocated / 2,
      );

    const first = await run();
    expect(first.success).toBe(true);
    // A task with no recorded peak is charged nothing.
    expect(first.terminalOutput).toContain('memory=none');
    const peak = (await readRecord(record.directory))?.peakBytes;
    expect(peak).toBeGreaterThanOrEqual(allocated);

    const second = await run();
    expect(second.success).toBe(true);
    expect(second.terminalOutput).toContain(`memory=${peak}`);
    expect(second.terminalOutput).toContain(
      `this task's last peak of ${peak} bytes alone exceeds the run's ${allocated / 2} bytes`,
    );
    expect((await readRecord(record.directory))?.peakBytes).toBeGreaterThanOrEqual(allocated);
  });

  it("records its command tree's resident sum when the tree's processes hold memory side by side", async () => {
    if (process.platform === 'win32') return;
    const workspace = await createWorkspace();
    const record = { task: { id: 'app:test', hash: null }, directory: join(workspace.root, 'tree-peak') };
    // Four children hold 64 MiB each at once, for twelve of the waiter's sampling periods: the tree held four times
    // what its largest process did, and the task's next run is charged what the tree held, not what one process did.
    const allocated = 64 * 1024 * 1024;
    const holders = 4;
    const hold = `node -e "const held = Buffer.alloc(${allocated}, 1); setTimeout(() => held.length, 3000)"`;
    const result = await runBoundedExec(
      { command: `for i in 1 2 3 4; do ${hold} & done; wait`, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
      { ...workspace.context, record },
      createProcessTreeKiller(),
      null,
    );

    expect(result.success).toBe(true);
    expect((await readRecord(record.directory))?.peakBytes).toBeGreaterThanOrEqual(holders * allocated);
  });

  it('keeps a command running when its borrowed grant closes, and judges it by its own exit', async () => {
    if (process.platform === 'win32') return;
    const workspace = await createWorkspace();
    const directory = join(workspace.root, 'outlives-its-grant');
    const started = join(workspace.root, 'started.fifo');
    const go = join(workspace.root, 'go.fifo');
    expect(spawnSync('mkfifo', [started, go]).status).toBe(0);
    // The run says the grant ended on its stderr; that line is the signal the close was heard while the command runs.
    const { promise: heard, resolve: hear } = Promise.withResolvers<void>();
    process.stderr.write = captureWrite([], (text) => {
      if (text.includes('cpu-pool grant ended')) hear();
    });
    const result = await withPool(1, async (pool) => {
      const running = runBoundedExec(
        {
          command: `sh -c 'echo started > "$0"; read -r line < "$1"' '${started}' '${go}'`,
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        },
        { ...workspace.context, record: { task: { id: 'outlives-its-grant', hash: null }, directory } },
        createProcessTreeKiller(),
        null,
        inheritedFrom(pool),
      );
      // The command has started and waits on `go` while its borrowed grant closes under it.
      expect(await readToEnd(started)).toBe('started\n');
      const closed = await pool.close();
      if (!closed.ok) throw new Error(closed.error);
      await heard;
      await writeFile(go, 'go\n');
      return running;
    });
    expect(result.terminalOutput).toContain(
      'cowshed: cpu-pool grant ended: the parent pool closed its 1-token grant while the command ran; it runs on over budget until it ends',
    );
    expect(result.terminalOutput).not.toContain('Force-killing');
    expect(result.success).toBe(true);
    const record: unknown = JSON.parse(await readFile(join(directory, VERDICT_FILE), 'utf8'));
    expect(record).toHaveProperty('verdict.outcome', 'passed');
  });

  it('runs the command as asked, and says so, when its parent pool is gone', async () => {
    const workspace = await createWorkspace();
    const gone = { socket: join(workspace.root, 'gone.sock'), tokens: 3 };

    const result = await runBoundedExec(
      {
        command: 'node -e "console.log(\'ran\')" # nextest run',
        timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        parallelism: 8,
      },
      workspace.context,
      createProcessTreeKiller(),
      null,
      gone,
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('ran\n');
    expect(result.terminalOutput).toContain('cowshed: cpu-pool parent pool absent: ');
    expect(result.terminalOutput).toContain('; running the command as asked');
    expect(result.terminalOutput).not.toContain('status=ok');
  });

  it('ignores a target env that names the CPU budget, when no budget grants it', async () => {
    const workspace = await createWorkspace();

    const result = await runBoundedExec(
      {
        command: 'node -e "console.log(\'tokens=\' + process.env.BOUNDED_EXEC_CPU_TOKENS)"',
        timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        env: { BOUNDED_EXEC_CPU_TOKENS: '977' },
      },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('tokens=undefined\n');
    expect(result.terminalOutput).toContain(
      `cowshed: BOUNDED_EXEC_CPU_TOKENS in the target's env is ignored: the CPU budget sets it`,
    );
  });

  it('sizes the command from its own grant, whatever the target env names', async () => {
    const workspace = await createWorkspace();

    const result = await withPool(2, (pool) =>
      runBoundedExec(
        {
          command: 'node -e "console.log(\'tokens=\' + process.env.BOUNDED_EXEC_CPU_TOKENS)" # nextest run',
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          parallelism: 8,
          env: { BOUNDED_EXEC_CPU_TOKENS: '977' },
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
        inheritedFrom(pool),
      ),
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('tokens=2\n');
    expect(result.terminalOutput).not.toContain('977');
  });

  it('passes memory-bearing grant facts to the command instead of target-provided diagnostic values', async () => {
    const workspace = await createWorkspace();
    const result = await withPool(
      2,
      (pool) =>
        runBoundedExec(
          {
            command:
              'node -e "console.log(process.env.BOUNDED_EXEC_MEMORY_DIAGNOSTICS); console.log(process.env.BOUNDED_EXEC_DIAGNOSTICS_MODULE)"',
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
            env: {
              BOUNDED_EXEC_MEMORY_DIAGNOSTICS: 'forged-context',
              BOUNDED_EXEC_DIAGNOSTICS_MODULE: 'forged-module',
            },
          },
          workspace.context,
          createProcessTreeKiller(),
          null,
          inheritedFrom(pool),
        ),
      1024 ** 3,
    );
    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('"chargedBytes":0');
    expect(result.terminalOutput).toContain('child-exit-diagnostics.ts');
    expect(result.terminalOutput).not.toContain('forged-context');
    expect(result.terminalOutput).not.toContain('forged-module');
  });

  it('refuses the run when its parent pool answers with a refusal', async () => {
    const socketDirectory = await ownedSocketDirectory('cpu-refuse-', 'p.sock');
    workspaces.push(socketDirectory);
    const socket = join(socketDirectory, 'p.sock');
    // A live pool that refuses answers `other`, not `absent`: the run must fail, not run beside it.
    const refusing = createServer((connection) => {
      connection.once('data', () => {
        connection.end('{"ok":false,"code":"refused","error":"the pool is shutting down"}\n');
      });
    });
    await new Promise<void>((resolve) => refusing.listen(socket, resolve));
    const workspace = await createWorkspace();
    try {
      const result = await runBoundedExec(
        { command: 'touch ran.marker', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        {
          ...workspace.context,
          record: { task: { id: 'refused', hash: null }, directory: join(workspace.root, 'refused') },
        },
        createProcessTreeKiller(),
        null,
        { socket, tokens: 3 },
      );

      expect(result.success).toBe(false);
      expect(await exists(join(workspace.root, 'ran.marker'))).toBe(false);
      expect(result.terminalOutput).toContain('cowshed: cpu-pool parent pool refused: ');
      const recorded = await readRecord(join(workspace.root, 'refused'));
      expect(recorded?.verdict).toMatchObject({
        outcome: 'operational',
        cause: { kind: 'executor', message: expect.stringContaining('cpu-pool parent pool refused: ') },
      });
    } finally {
      await new Promise<void>((resolve) => refusing.close(() => resolve()));
    }
  });

  describe('a leg that runs bun', () => {
    const declaresBun = JSON.stringify({ name: 'workspace', packageManager: 'bun@1.4.3' });
    const systemPath = process.env.PATH === undefined ? '' : `:${process.env.PATH}`;

    it('is refused before it asks for RAM or CPU when its first bun is another version, and records why', async () => {
      const workspace = await createWorkspace();
      await workspace.write('package.json', declaresBun);
      const bun = await fakeBun(join(workspace.root, 'bin'), '1.4.2');
      const volume = scriptedVolume({
        ok: true,
        value: {
          kind: 'leased',
          lease: leaseAt(join(workspace.root, 'lease')),
          held: [],
          reaped: [],
          gaps: [],
          retained: [],
        },
      });
      const record = { task: { id: 'compiler:test-3', hash: 'h' }, directory: join(workspace.root, 'record') };

      const result = await runBoundedExec(
        {
          command: 'bun run.js',
          env: { PATH: join(workspace.root, 'bin') + systemPath },
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        },
        { ...workspace.context, record },
        createProcessTreeKiller(),
        volume,
      );

      expect(result.success).toBe(false);
      expect(result.terminalOutput).toContain('compiler:test-3: refusing to run the command');
      expect(result.terminalOutput).toContain('declares Bun 1.4.3');
      expect(result.terminalOutput).toContain('is Bun 1.4.2');
      expect(result.terminalOutput).toContain(bun);
      expect(result.terminalOutput).toContain("PATH from the target's env");
      // Nothing was asked of the host: no RAM lease, and the command never ran.
      expect(volume.order).toEqual([]);
      expect(await exists(join(workspace.root, 'bin', FAKE_BUN_RAN))).toBe(false);
      expect(await readRecord(record.directory)).toEqual({
        task: record.task.id,
        hash: 'h',
        verdict: {
          outcome: 'operational',
          exitCode: 1,
          tests: [],
          cause: {
            kind: 'executor',
            message: expect.stringContaining('refusing to run the command: the workspace declares Bun'),
          },
        },
        peakBytes: null,
      });
    });

    it('runs on the declared version', async () => {
      const workspace = await createWorkspace();
      await workspace.write('package.json', declaresBun);
      await fakeBun(join(workspace.root, 'bin'), '1.4.3');

      const result = await runBoundedExec(
        {
          command: 'bun run.js',
          env: { PATH: join(workspace.root, 'bin') + systemPath },
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );

      expect(result.success).toBe(true);
      expect(await exists(join(workspace.root, 'bin', FAKE_BUN_RAN))).toBe(true);
    });

    it('is not asked about a command that runs no bun, whatever bun is on PATH', async () => {
      const workspace = await createWorkspace();
      await workspace.write('package.json', declaresBun);
      await fakeBun(join(workspace.root, 'bin'), '1.4.2');

      const result = await runBoundedExec(
        {
          command: 'touch ran.marker',
          env: { PATH: join(workspace.root, 'bin') + systemPath },
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );

      expect(result.success).toBe(true);
      expect(await exists(join(workspace.root, 'ran.marker'))).toBe(true);
      expect(await exists(join(workspace.root, 'bin', FAKE_BUN_INVOKED))).toBe(false);
    });

    it('names the inherited environment when the target sets no PATH of its own', async () => {
      const workspace = await createWorkspace();
      await workspace.write('package.json', declaresBun);
      await fakeBun(join(workspace.root, 'bin'), '1.4.2');
      const inherited = process.env.PATH;
      process.env.PATH = join(workspace.root, 'bin') + systemPath;

      try {
        const result = await runBoundedExec(
          { command: 'bun run.js', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
          workspace.context,
          createProcessTreeKiller(),
          null,
        );

        expect(result.success).toBe(false);
        expect(result.terminalOutput).toContain('PATH from the inherited environment');
      } finally {
        if (inherited === undefined) delete process.env.PATH;
        else process.env.PATH = inherited;
      }
    });
  });

  it('never gives a command a budget it was not granted, whatever pool or count its environment names', async () => {
    const workspace = await createWorkspace();
    await workspace.write('probe.js', BUDGET_PROBE);
    const previousPool = process.env[CPU_POOL_ENV];
    const previousTokens = process.env[CPU_TOKENS_ENV];
    // A stale descriptor in this process's own environment is no budget either.
    process.env[CPU_POOL_ENV] = '/stale.sock';
    process.env[CPU_TOKENS_ENV] = '5';
    try {
      const unbudgeted = await withPool(3, (pool) =>
        runBoundedExec(
          {
            command: 'node probe.js',
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
            env: { ...pool.environment, [CPU_TOKENS_ENV]: '9' },
          },
          workspace.context,
          createProcessTreeKiller(),
          null,
        ),
      );
      expect(unbudgeted.terminalOutput).toContain('[null,null]\n[null,null]\n');

      let injected = '';
      const granted = await withPool(2, (lending) =>
        withPool(3, (pool) => {
          injected = inheritedFrom(pool).socket;
          return runBoundedExec(
            {
              command: 'node probe.js',
              timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
              parallelism: 2,
              env: { ...pool.environment, [CPU_TOKENS_ENV]: '9' },
            },
            workspace.context,
            createProcessTreeKiller(),
            null,
            inheritedFrom(lending),
          );
        }),
      );
      const [own, grandchild] = granted.terminalOutput.split('\n').filter((line) => line.startsWith('['));
      expect(own).toBe(grandchild);
      expect(own).toMatch(/,"2"\]$/);
      expect(own).not.toContain(injected);
      expect(own).not.toContain('/stale.sock');
    } finally {
      if (previousPool === undefined) {
        delete process.env[CPU_POOL_ENV];
      } else {
        process.env[CPU_POOL_ENV] = previousPool;
      }
      if (previousTokens === undefined) {
        delete process.env[CPU_TOKENS_ENV];
      } else {
        process.env[CPU_TOKENS_ENV] = previousTokens;
      }
    }
  });

  it('interpolates {args.<name>} placeholders from extra string options (such as napi outputDir)', async () => {
    const workspace = await createWorkspace();
    const options = {
      command: 'printf "out=%s\\n" "{args.outputDir}"',
      timeoutMs: 10_000,
      outputDir: 'dist/native/darwin-arm64',
    };
    const result = await runBoundedExec(options, workspace.context, createProcessTreeKiller(), null);
    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('out=dist/native/darwin-arm64');
  });

  it('propagates nativeTest precompile failures cleanly instead of falling through to a test-sized grant', async () => {
    const workspace = await createWorkspace();
    const made = await createCpuPool(4, new Promise<void>(() => {}), null);
    if (!made.ok) throw new Error(made.error);
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    const savedMbx = process.env.COWSHED_MBX_SOCKET;
    delete process.env.COWSHED_MBX_SOCKET;
    try {
      const marker = join(workspace.root, 'should-not-run');
      const result = await runBoundedExec(
        {
          command: `touch ${JSON.stringify(marker)}`,
          timeoutMs: 10_000,
          nativeTest: { cargoArgs: ['-p', 'broken-crate'] },
        },
        {
          ...workspace.context,
          record: {
            task: { id: 'pkg:test-shard1', hash: 'h1' },
            directory: join(workspace.root, 'verdict'),
          },
        },
        createProcessTreeKiller(),
        null,
        inherited,
      );
      expect(result.success).toBe(false);
      expect(result.terminalOutput).toContain('cowshed: precompile failed');
      expect(result.terminalOutput).not.toContain('runner=process');
      expect(existsSync(marker)).toBe(false);
    } finally {
      if (savedMbx !== undefined) process.env.COWSHED_MBX_SOCKET = savedMbx;
      await made.pool.close();
    }
  });

  it('serializes :production-suffixed and unsharded nativeTest precompilation against a simultaneous same-workspace Cargo lock holder and preserves peakHistory across refusals', async () => {
    const workspace = await createWorkspace();
    const verdictDir = join(workspace.root, 'verdict-prod');
    await mkdir(verdictDir, { recursive: true });
    // Seed a credible peakHistory entry and verify a pre-start refusal preserves it!
    await writeRecord(verdictDir, {
      task: 'pkg:test-shard1:production',
      hash: 'h0',
      verdict: { outcome: 'passed' },
      cpu: { tokens: 4, want: 4, waitedMs: 0 },
      peakBytes: 4 * 1024 ** 3,
      peakHistory: [{ jobs: 4, peakBytes: 4 * 1024 ** 3, source: 'tree', enforcedJobs: true }],
    });
    const refusedResult = await runBoundedExec(
      { command: 'true', fixtureCommand: 'true', timeoutMs: 10_000 },
      {
        ...workspace.context,
        record: { task: { id: 'pkg:test-shard1:production', hash: 'h1' }, directory: verdictDir },
      },
      createProcessTreeKiller(),
      null,
    );
    expect(refusedResult.success).toBe(false);
    const preserved = await readLastPeak(verdictDir);
    expect(preserved.ok).toBe(true);
    if (preserved.ok) {
      expect(preserved.history).toEqual([{ jobs: 4, peakBytes: 4 * 1024 ** 3, source: 'tree', enforcedJobs: true }]);
    }

    // Now hold the workspace's debug Cargo lock while a `:production`-suffixed unsharded nativeTest starts
    // with a real succeeding Cargo fixture: it MUST queue behind the holder, compile ONCE after release,
    // materialize its private fixture dir, and NOT attribute a failing lifecycle-bearing main command to the skipped fixture!
    const fakeBin = join(workspace.root, 'fake-cargo-bin');
    const compileCountFile = join(workspace.root, 'compile-count.txt');
    await mkdir(fakeBin, { recursive: true });
    await writeFile(
      join(workspace.root, 'Cargo.toml'),
      '[package]\nname = "unsharded-crate"\nversion = "0.1.0"\nedition = "2021"\n',
    );
    const fakeCargoMetadataJson = JSON.stringify({
      packages: [
        {
          id: 'unsharded#0.1.0',
          name: 'unsharded-crate',
          manifest_path: join(workspace.root, 'Cargo.toml'),
          targets: [{ kind: ['lib'] }],
        },
      ],
      workspace_members: ['unsharded#0.1.0'],
      workspace_root: workspace.root,
      build_directory: join(workspace.root, 'target'),
      target_directory: join(workspace.root, 'target'),
    });
    await writeFile(
      join(fakeBin, 'cargo'),
      [
        '#!/bin/sh',
        'set -eu',
        'if [ "$2" = "metadata" ]; then',
        "  cat <<'EOF'",
        fakeCargoMetadataJson,
        'EOF',
        '  exit 0',
        'fi',
        'if [ "$2" = "nextest" ] && [ "$3" = "list" ]; then',
        `  printf 'x\\n' >> ${JSON.stringify(compileCountFile)}`,
        "  cat <<'EOF'",
        JSON.stringify({
          'rust-build-meta': { 'target-directory': join(workspace.root, 'target') },
          'rust-binaries': {},
        }),
        'EOF',
        '  exit 0',
        'fi',
        'if [ "$1" = "test" ]; then',
        '  printf "test_failure_from_main\\n" >&2',
        '  exit 42',
        'fi',
        'exit 0',
      ].join('\n'),
      { mode: 0o755 },
    );
    const made = await createCpuPool(4, new Promise<void>(() => {}), null);
    if (!made.ok) throw new Error(made.error);
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    const savedMbx = process.env.COWSHED_MBX_SOCKET;
    delete process.env.COWSHED_MBX_SOCKET;
    try {
      const dirs = resolveCargoDirectories(workspace.root, workspace.root, {});
      const debugLocks = deriveCargoLockIds({
        buildDirectory: dirs.buildDirectory,
        targetDirectory: dirs.targetDirectory,
        profileDir: 'debug',
      });
      const holder = await takeParentCpuTokens(inherited, 2, null, { task: 'other-cargo', lockIds: debugLocks });
      expect(holder.granted).toBe(true);
      if (!holder.granted) return;

      const testEnv = { PATH: `${fakeBin}:${process.env.PATH ?? ''}` };
      let settled = false;
      const runPromise = runBoundedExec(
        {
          command:
            'test -s "$BOUNDED_EXEC_FIXTURE_DIR/binaries-metadata.json" && test -s "$BOUNDED_EXEC_FIXTURE_DIR/cargo-metadata.json"',
          env: testEnv,
          timeoutMs: 10_000,
          nativeTest: { cargoArgs: ['-p', 'unsharded-crate'] },
        },
        {
          ...workspace.context,
          record: {
            task: { id: 'pkg:test-unsharded:production', hash: 'h2' },
            directory: join(workspace.root, 'verdict-unsharded'),
          },
        },
        createProcessTreeKiller(),
        null,
        inherited,
      ).finally(() => {
        settled = true;
      });

      // Wait until the precompile request has actually queued in the pool (disjoint probe still succeeds while holder blocks it!).
      const disjoint = await takeParentCpuTokens(inherited, 1, null, {
        task: 'disjoint-probe',
        lockIds: ['cargo-build:/other:release'],
      });
      expect(disjoint.granted).toBe(true);
      if (disjoint.granted) disjoint.release();
      expect(settled).toBe(false);
      // Confirm the fake compiler has NOT run yet while the conflicting Cargo lock is held!
      expect(await exists(compileCountFile)).toBe(false);

      // Releasing the Cargo lock unblocks the nativeTest precompile and the main command succeeds!
      holder.release();
      await holder.closed;
      const result = await runPromise;
      expect(result.success, result.terminalOutput).toBe(true);
      expect(result.terminalOutput).toContain('cowshed: measured-compile');
      expect((await readFile(compileCountFile, 'utf8')).trim().split('\n')).toHaveLength(1);

      // Reused fixture + lifecycle-bearing main (`cargo test`): when the main command fails with exit 42,
      // it MUST be attributed to the main command (never misattributed to the skipped fixture segment)
      // AND must NOT compile a second time!
      const reusedMainFail = await runBoundedExec(
        {
          command: 'cargo test --no-fail-fast',
          env: testEnv,
          timeoutMs: 10_000,
          idleTimeoutMs: 5_000,
          nativeTest: { cargoArgs: ['-p', 'unsharded-crate'] },
        },
        {
          ...workspace.context,
          record: {
            task: { id: 'pkg:test-unsharded-reused:production', hash: 'h3' },
            directory: join(workspace.root, 'verdict-reused-main'),
          },
        },
        createProcessTreeKiller(),
        null,
        inherited,
      );
      expect(reusedMainFail.success).toBe(false);
      expect(reusedMainFail.terminalOutput).toContain('Command exited with status 42');
      expect(reusedMainFail.terminalOutput).not.toContain('Fixture command exited');
      expect((await readFile(compileCountFile, 'utf8')).trim().split('\n')).toHaveLength(1);
    } finally {
      if (savedMbx !== undefined) process.env.COWSHED_MBX_SOCKET = savedMbx;
      await made.pool.close();
    }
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

interface WorkspaceFixture {
  root: string;
  context: BoundedExecContext;
  write(filePath: string, contents: string): Promise<void>;
}

/** Everything written to the FIFO at `path` until its last writer closes it. */
async function readToEnd(path: string): Promise<string> {
  const handle = await open(path, 'r');
  try {
    return await handle.readFile('utf8');
  } finally {
    await handle.close();
  }
}

/** Reuses the real killer, delaying delivery (not the bound) until the named fixture is armed. */
function armedKiller(subject: string, ready: (pid: number) => Promise<void>) {
  const real = createProcessTreeKiller();
  const calls: NodeJS.Signals[] = [];
  const delivered: Array<{ pid: number; signal: NodeJS.Signals }> = [];
  let armed: Promise<void> | undefined;
  let group: number | undefined;
  return {
    calls,
    delivered,
    killer: {
      async kill(pid: number, signal: NodeJS.Signals) {
        group = pid;
        ownedProcessGroups.add(pid);
        armed ??= ready(pid);
        await armed;
        calls.push(signal);
        delivered.push({ pid, signal });
        await real.kill(pid, signal);
      },
    } satisfies ProcessTreeKiller,
    async armed() {
      expect(armed, `${subject}: readiness was never requested before timeout signal delivery`).toBeDefined();
      // The executor tolerates killer errors; re-await here so a failed readiness assertion cannot be swallowed.
      await armed;
    },
    /** Called only after leader exit and EOF from every descendant's inherited lifetime writer. */
    release() {
      if (group === undefined) throw new Error(`${subject}: no process group was armed`);
      ownedProcessGroups.delete(group);
    },
  };
}

/** A complete readiness line identifies a live member of the executor's own process group. */
async function armedPid(path: string, pgid: number, subject: string): Promise<number> {
  const text = await readToEnd(path);
  const match = /^ready pid=(\d+)\n$/.exec(text);
  const pid = Number(match?.[1]);
  const detail = `${subject}: ready=${JSON.stringify(text)} fifo=${path} pid=${pid} expected pgid=${pgid}`;
  expect(Number.isSafeInteger(pid) && pid > 0, `${detail}; state=unobserved (invalid readiness PID)`).toBe(true);
  // Bare `ps` through PATH: NixOS has no /bin/ps, and a failed spawn leaves stdout null.
  const observed = spawnSync('ps', ['-o', 'pid=,ppid=,pgid=,stat=', '-p', String(pid)], { encoding: 'utf8' });
  const observedStdout = observed.stdout ?? '';
  const state = `${detail}; state=${observedStdout.trim()} status=${observed.status} stderr=${observed.stderr} error=${observed.error}`;
  expect(observed.status, state).toBe(0);
  const [seenPid, , seenGroup, stat] = observedStdout.trim().split(/\s+/);
  expect(Number(seenPid), state).toBe(pid);
  expect(Number(seenGroup), state).toBe(pgid);
  expect(stat !== undefined && !stat.startsWith('Z'), state).toBe(true);
  return pid;
}

/**
 * A command that ignores SIGTERM, a disposition its `tail` inherits, and never exits on its own, so only the escalation
 * can end it; and `armed`, which resolves once it ignores SIGTERM. A killer that awaits `armed` before the graceful
 * signal sends it to a command that cannot die of it: a bound that fires before the command's shell has even run
 * `trap` (a 250 ms timer lost that race in a loaded gate) ends it on the default disposition, and the escalation under
 * test never runs. The command's FIFO write waits for the reader, so the announcement can neither precede the trap nor
 * be missed.
 */
function ignoresTerm(root: string): { command: string; armed: () => Promise<void> } {
  const fifo = join(root, 'armed.fifo');
  expect(spawnSync('mkfifo', [fifo]).status).toBe(0);
  return {
    command: `sh -c 'trap "" TERM; echo armed > "$0"; exec tail -f /dev/null' '${fifo}'`,
    armed: async () => {
      expect(await readToEnd(fifo)).toBe('armed\n');
    },
  };
}

async function createWorkspace(parent: string = tmpdir()): Promise<WorkspaceFixture> {
  const root = await mkdtemp(join(parent, 'smoothbricks-bounded-exec-'));
  workspaces.push(root);
  return {
    root,
    context: { root },
    async write(filePath: string, contents: string): Promise<void> {
      const absolutePath = join(root, filePath);
      await mkdir(dirname(absolutePath), { recursive: true });
      await writeFile(absolutePath, contents);
    },
  };
}

function leaseAt(directory: string): RamTempLease {
  return { directory, mountpoint: dirname(directory), attach: 'scripted attach', registryEntry: '0x1' };
}

/**
 * A temp volume whose answers are fixed, recording which handles were recorded, which leases released, each release
 * marked `(kept)` when its scratch was to be archived, and when space was read.
 */
function scriptedVolume(
  acquisition: Result<RamTempAcquisition, RamTempError>,
  full: RamTempError | null = null,
  space: TempVolumeSpace | null = null,
  ordinaryParent: string | null = null,
  mountpoint = '/unused-scripted-ram-mount',
): TempVolume & { released: string[]; order: string[] } {
  const released: string[] = [];
  const order: string[] = [];
  return {
    mountpoint,
    released,
    order,
    acquire: () => Promise.resolve(acquisition),
    get ordinaryParent(): string {
      if (ordinaryParent === null) {
        throw new Error('the scripted volume was built without an ordinary parent to answer');
      }
      return ordinaryParent;
    },
    record(lease, handle) {
      order.push(`record ${lease.directory} ${JSON.stringify(handle)}`);
      return Promise.resolve({ ok: true, value: undefined });
    },
    release(lease, keep) {
      released.push(lease.directory);
      order.push(`release ${lease.directory}${keep ? ' (kept)' : ''}`);
      return Promise.resolve({ ok: true, value: keep ? [`${lease.directory} archived by the scripted volume`] : [] });
    },
    fullness: () => Promise.resolve(full),
    space(lease) {
      order.push('space');
      if (space === null) {
        throw new Error(`the scripted volume holding ${lease.directory} was built without a space reading to answer`);
      }
      return Promise.resolve(space);
    },
  };
}

/** The command's owner: the installed cowshed's subtree verbs, answered by a stand-in that speaks their wire shapes. */
async function standInOwner(
  root: string,
  mode: StandInMode = { admission: 'admitted', retire: 'retire' },
): Promise<SubtreeOwner> {
  return cowshedSubtreeOwner(await standInCowshed(join(root, `stand-in-${mode.admission}-${mode.retire}`), mode));
}

/** Which of `pids` still run, a zombie counting as exited: a reparented one waits on its reaper, not on anything here. */
async function live(pids: readonly number[]): Promise<number[]> {
  const listed = await processesOf(pids);
  return pids.filter((pid) => listed.some((entry) => entry.pid === pid && !entry.stat.startsWith('Z')));
}

function captureWrite(chunks: string[], onChunk?: (text: string) => void): typeof process.stdout.write {
  return ((
    chunk: string | Uint8Array,
    encodingOrCallback?: BufferEncoding | ((error?: Error | null) => void),
    callback?: (error?: Error | null) => void,
  ) => {
    const text = chunk.toString();
    chunks.push(text);
    onChunk?.(text);
    const cb = typeof encodingOrCallback === 'function' ? encodingOrCallback : callback;
    cb?.();
    return true;
  }) as typeof process.stdout.write;
}

async function exists(path: string): Promise<boolean> {
  try {
    await access(path);
    return true;
  } catch {
    return false;
  }
}

/**
 * A parent's CPU pool of `tokens`, open while `body` runs. Its upstream never closes on its own. It charges its grants
 * against `memory` bytes, as a run's own pool does, or none, as a sub-pool.
 */
async function withPool<T>(
  tokens: number,
  body: (pool: CpuPool) => Promise<T>,
  memory: number | null = null,
): Promise<T> {
  const created = await createCpuPool(
    tokens,
    new Promise<void>(() => {}),
    memory === null ? null : { bytes: memory, source: 'a test run' },
    undefined,
    // A test's pool lends at once: the settle time is the pool's own table (cpu-pool.test.ts).
    { settleMs: 0, now: () => performance.now() },
  );
  if (!created.ok) {
    throw new Error(`cpu pool: ${created.error}`);
  }
  let result: { ok: true; value: T } | { ok: false; error: unknown };
  try {
    result = { ok: true, value: await body(created.pool) };
  } catch (error) {
    result = { ok: false, error };
  }
  const outcome = await created.pool.close();
  if (!outcome.ok) {
    const failure = new Error(`cpu pool did not close: ${outcome.error}`);
    throw result.ok ? failure : new AggregateError([result.error, failure], 'CPU pool body and cleanup failed');
  }
  if (!result.ok) throw result.error;
  return result.value;
}

/** The descriptor a run under `pool` inherits: the pool's own environment, read back the way a child reads it. */
function inheritedFrom(pool: CpuPool): InheritedCpuPool {
  const parent = readInheritedCpuPool(pool.environment);
  if (parent === null) {
    throw new Error('the pool environment names no endpoint');
  }
  return parent;
}

/**
 * A pool that grants every request one token at once and keeps the requests it was sent, in order: what a leaf asks of
 * its parent pool, read from the other side of the socket.
 */
async function fakePool(): Promise<{
  inherited: InheritedCpuPool;
  requests: Record<string, unknown>[];
  close: () => Promise<void>;
}> {
  const directory = await ownedSocketDirectory('fake-pool-', 'p.sock');
  const socket = join(directory, 'p.sock');
  const requests: Record<string, unknown>[] = [];
  const connections = new Set<Socket>();
  const server = createServer((connection) => {
    connections.add(connection);
    connection.on('close', () => connections.delete(connection));
    connection.on('error', () => connection.destroy());
    connection.once('data', (chunk) => {
      requests.push(JSON.parse(chunk.toString()));
      connection.write('{"ok":true,"lease":"queued","server":1}\n{"ok":true,"lease":"granted","tokens":1}\n');
    });
  });
  await new Promise<void>((listening) => server.listen(socket, listening));
  return {
    inherited: { socket, tokens: 1 },
    requests,
    close: async () => {
      for (const connection of connections) connection.destroy();
      await new Promise<void>((closed) => server.close(() => closed()));
      await rm(directory, { recursive: true, force: true });
    },
  };
}

/** The count a pool of `tokens` lends a run that wants `want`: min(want, tokens). */
function lentCount(want: number, tokens: number): number {
  return Math.min(want, tokens);
}

/**
 * Every path belongs to this fixture. Its ordinary parent, which the scripted volume names, lies outside every Git work
 * tree and Cargo workspace; its root is granted even when the suite inherits a RAM TMPDIR.
 */
async function withOrdinaryTempWorkspace(
  body: (workspace: WorkspaceFixture, ordinary: string) => Promise<void>,
): Promise<void> {
  const workspace = await createWorkspace(
    process.env.COWSHED_RUNTIME_LINK ?? (process.platform === 'darwin' ? '/private/tmp' : '/tmp'),
  );
  const inherited = process.env.TMPDIR;
  const ordinary = await mkdtemp(join(outsideTreesTmpdir(), 'bounded-exec-ordinary-'));
  workspaces.push(ordinary);
  const legacy = join(workspace.root, 'ram3');
  await workspace.write('ram3/.smoo-ram', 'legacy-volume-name\n');
  await workspace.write('ram3/existing', 'leave these bytes untouched\n');
  await workspace.write(
    'temp-probe.js',
    [
      "const fs = require('node:fs');",
      "const path = require('node:path');",
      'const directory = process.env.TMPDIR;',
      "fs.writeFileSync('observed-tmpdir', directory);",
      "fs.writeFileSync(path.join(directory, 'command-evidence'), 'command evidence\\n');",
      "console.log('actual-tmpdir=' + directory);",
      'process.exit(Number(process.env.PROBE_EXIT_CODE ?? 0));',
      '',
    ].join('\n'),
  );
  process.env.TMPDIR = legacy;
  try {
    await body(workspace, ordinary);
    expect((await readdir(legacy)).sort()).toEqual(['.smoo-ram', 'existing']);
    expect(await readFile(join(legacy, '.smoo-ram'), 'utf8')).toBe('legacy-volume-name\n');
    expect(await readFile(join(legacy, 'existing'), 'utf8')).toBe('leave these bytes untouched\n');
  } finally {
    if (inherited === undefined) delete process.env.TMPDIR;
    else process.env.TMPDIR = inherited;
  }
}
