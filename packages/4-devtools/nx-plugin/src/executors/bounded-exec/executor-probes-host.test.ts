import { describe, expect, it, jest } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { existsSync } from 'node:fs';
import { mkdtemp, realpath, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import * as procinfo from '@smoothbricks/procinfo';
import { BOUNDED_TEST_IDLE_TIMEOUT_MS } from '../../bounded-test-policy.js';
import { processGroupHasMembers } from '../../process-group.js';
import {
  createWorkspace,
  LIFELINE,
  originalStderrWrite,
  originalStdoutWrite,
  OWNED_GROUP_LINE,
  ownedProcessGroups,
  ownFixtureGroup,
  registerBoundedExecHooks,
  releaseFixtureGroup,
} from './__tests__/executor-helpers.js';
import { CPU_RISING_CLASS } from './cpu-rise.js';
import { createProcessTreeKiller, type ProcessTreeKiller, runBoundedExec } from './executor.js';
import {
  captureHangDiagnostics,
  HANG_CAPTURE_MS,
  type HangCaptureRequest,
  type HangDiagnosticHost,
  runProbe,
} from './hang-diagnostics.js';
import { readRecord } from './verdict.js';

const ROOT = 101;
const request = (): HangCaptureRequest => ({
  pid: ROOT,
  pgid: ROOT,
  awakeExpiresAtMs: performance.now() + BOUNDED_TEST_IDLE_TIMEOUT_MS,
  awakeNow: () => performance.now(),
});

/**
 * The real process boundary with the CPU interval's wait taken out. The cases that use it hold the clock still while the
 * real lsof runs, so a timer would never fire; the tree is read through the real procinfo.
 */
const realProbes: HangDiagnosticHost = {
  platform: process.platform,
  probe: runProbe,
  sleep: async () => {},
  processes: procinfo,
};

/** The first complete line a process prints. A stream that ends first fails, naming what it did print. */
async function firstLine(stdout: ReadableStream<Uint8Array>, who: string): Promise<string> {
  const reader = stdout.getReader();
  const decoder = new TextDecoder();
  let text = '';
  try {
    for (;;) {
      const chunk = await reader.read();
      if (chunk.done) throw new Error(`${who} ended before a complete line; observed ${JSON.stringify(text)}`);
      text += decoder.decode(chunk.value, { stream: true });
      const end = text.indexOf('\n');
      if (end !== -1) return text.slice(0, end);
    }
  } finally {
    reader.releaseLock();
  }
}

/**
 * Bounded-exec host proofs requiring `/private/tmp` template volumes or Darwin's passwordless `sudo` for
 * `lsof` / `sample`. Every cowshed sandbox denies `/private/tmp` and `/usr/bin/sudo`, so these run in `test-host`.
 */
describe('@smoothbricks/nx-plugin:bounded-exec (host probes)', () => {
  registerBoundedExecHooks();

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

  it('captures a real child, its grandchild, and an actually open file before either is stopped', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'hang-snapshot-'));
    const held = join(directory, 'held');
    await writeFile(held, 'owned file\n');
    const child = Bun.spawn(
      [
        process.execPath,
        '-e',
        `
      const fs = require('node:fs');
      fs.openSync(process.env.HANG_SNAPSHOT_FILE, 'r');
      const descendant = Bun.spawn([process.execPath, '-e', "console.log('ready'); process.stdin.resume()"], {
        stdin: 'pipe', stdout: 'pipe', stderr: 'ignore',
      });
      const ready = descendant.stdout.getReader();
      await ready.read();
      ready.releaseLock();
      console.log('PID=' + descendant.pid);
      process.stdin.resume();
    `,
      ],
      {
        env: { ...process.env, HANG_SNAPSHOT_FILE: held },
        stdin: 'pipe',
        stdout: 'pipe',
        stderr: 'pipe',
      },
    );
    let descendant: number | undefined;
    const failures: unknown[] = [];
    try {
      const reader = child.stdout.pipeThrough(new TextDecoderStream()).getReader();
      let text = '';
      try {
        // The first complete line is the readiness event; a child that exits first ends the stream instead. No timer
        // ends this loop.
        for (;;) {
          const chunk = await reader.read();
          if (chunk.done) throw new Error('child stdout ended before a complete PID line');
          text += chunk.value;
          if (text.includes('\n')) break;
        }
      } catch (cause) {
        throw new Error(`PID readiness failed; observed ${JSON.stringify(text)}`, { cause });
      } finally {
        reader.releaseLock();
      }
      const line = text.slice(0, text.indexOf('\n'));
      const match = /^PID=(\d+)$/.exec(line);
      descendant = match === null ? Number.NaN : Number(match[1]);
      expect(
        Number.isSafeInteger(descendant) && descendant > 0,
        `expected a tagged PID line, observed ${JSON.stringify(line)}`,
      ).toBe(true);
      // The capture budget (`HANG_CAPTURE_MS`) and probe limits are product constants this test cannot set, so the
      // clock is stopped while the real `lsof` runs: each ends when it exits; no timer cuts it short.
      jest.useFakeTimers();
      const capture = await captureHangDiagnostics({ ...request(), pid: child.pid, pgid: null }, realProbes).finally(
        () => jest.useRealTimers(),
      );
      expect(capture.outcome, capture.text).toBe('holders');
      expect(capture.text).toContain(String(child.pid));
      expect(capture.text).toContain(String(descendant));
      if (process.platform === 'darwin') expect(capture.text).toContain(held);
    } catch (error) {
      failures.push(error);
    }
    if (descendant !== undefined && Number.isSafeInteger(descendant) && descendant > 0) {
      try {
        process.kill(descendant, 'SIGKILL');
      } catch (error) {
        if (!(error instanceof Error && 'code' in error && error.code === 'ESRCH')) failures.push(error);
      }
    }
    try {
      child.kill('SIGKILL');
      await child.exited;
    } catch (error) {
      failures.push(error);
    }
    try {
      await rm(directory, { recursive: true, force: true });
    } catch (error) {
      failures.push(error);
    }
    if (failures.length > 0) {
      throw new AggregateError(failures, `hang snapshot fixture ${directory} failed`);
    }
  });

  it("names a run's flock wait from the kernel's lock record, its Darwin holder unnamed, and the call in its stack", async () => {
    if (process.platform !== 'darwin') return;
    const directory = await mkdtemp(join(tmpdir(), 'hang-lock-wait-'));
    const file = join(directory, 'package-cache');
    await writeFile(file, '');
    // The holder takes the exclusive lock and lives until the test kills it. The run opens the same file, prints
    // `waiting`, and blocks in flock(2). The holder is outside the runner's tree: Darwin's lock record says the file is
    // locked and names no flock(2) holder, and the run's stack shows the call it blocks in.
    const holderScript = 'open(F, ">>", $ARGV[0]) or die; flock(F, 2) or die; $| = 1; print "held\\n"; sleep';
    const runScript = 'open(F, ">>", $ARGV[0]) or die; $| = 1; print "waiting\\n"; flock(F, 2) or die; sleep';
    const holder = Bun.spawn(['perl', '-e', holderScript, file], { stdin: 'ignore', stdout: 'pipe', stderr: 'pipe' });
    let run: typeof holder | undefined;
    const failures: unknown[] = [];
    try {
      expect(await firstLine(holder.stdout, 'lock holder')).toBe('held');
      run = Bun.spawn(['perl', '-e', runScript, file], { stdin: 'ignore', stdout: 'pipe', stderr: 'pipe' });
      expect(await firstLine(run.stdout, 'lock waiter')).toBe('waiting');
      jest.useFakeTimers();
      const capture = await captureHangDiagnostics({ ...request(), pid: run.pid, pgid: null }, realProbes).finally(() =>
        jest.useRealTimers(),
      );
      const path = await realpath(file);
      expect(capture.outcome, capture.text).toBe('holders');
      expect(capture.lockWaits, capture.text).toEqual([{ path, inTree: [run.pid], waiting: [], holders: [null] }]);
      expect(capture.text).toContain(
        "locked, and the holder is not named by the kernel's lock record on this platform",
      );
      expect(capture.text).toMatch(/flock/);
    } catch (error) {
      failures.push(error);
    }
    for (const child of [run, holder]) {
      if (child === undefined) continue;
      try {
        child.kill('SIGKILL');
        await child.exited;
      } catch (error) {
        failures.push(error);
      }
    }
    try {
      await rm(directory, { recursive: true, force: true });
    } catch (error) {
      failures.push(error);
    }
    if (failures.length > 0) {
      throw new AggregateError(failures, `lock wait fixture ${directory} failed`);
    }
  });
});
