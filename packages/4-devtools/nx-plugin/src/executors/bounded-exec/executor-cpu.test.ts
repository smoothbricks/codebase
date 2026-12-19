import { describe, expect, it, jest } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { closeSync } from 'node:fs';
import { readFile, writeFile } from 'node:fs/promises';
import { createServer, type Socket } from 'node:net';
import { join } from 'node:path';
import { churnScript, openForProbe, writerRemains } from '../../__tests__/churn-group.js';
import { onProgressClock } from '../../__tests__/progress-clock.js';
import { BOUNDED_TEST_IDLE_TIMEOUT_MS } from '../../bounded-test-policy.js';
import { processGroupHasMembers } from '../../process-group.js';
import { ownedSocketDirectory } from '../../testing.js';
import {
  armedKiller,
  armedPid,
  captureWrite,
  createWorkspace,
  ignoresTerm,
  LIFELINE,
  OWNED_GROUP_LINE,
  ownedProcessGroups,
  ownFixtureGroup,
  readToEnd,
  registerBoundedExecHooks,
  releaseFixtureGroup,
  workspaces,
} from './__tests__/executor-helpers.js';
import type { CpuLivenessReader } from './cpu-liveness.js';
import { CPU_RISING_CLASS } from './cpu-rise.js';
import { type BoundedExecResult, createProcessTreeKiller, type ProcessTreeKiller, runBoundedExec } from './executor.js';
import { HANG_CAPTURE_MS } from './hang-diagnostics.js';
import { readRecord } from './verdict.js';

describe('@smoothbricks/nx-plugin:bounded-exec (cpu and signals)', () => {
  registerBoundedExecHooks();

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
});
