import { randomBytes } from 'node:crypto';
import { mkdirSync, readFileSync, realpathSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import type { PeakObservation } from '@smoothbricks/exec-schedule/admission';
import typia from 'typia';
import type { CpuGrantRecord } from './cpu-grant.js';
import { parseCpuGrant } from './cpu-grant.js';
import { CPU_RISING_CLASS, type CpuRise, describeCpuRises } from './cpu-rise.js';
import type { CpuWaitRow } from './lease-wait.js';
import { describeLockWait, type LockWait } from './lock-wait.js';
import type { MbxQueuedRequest } from './mbx-queue.js';
import type { NativeTestResult } from './test-result-writer.js';
import { TEST_FAILURES_FILE, TEST_RESULTS_FILE } from './test-results.js';

/**
 * Why one bounded run ended, recorded per Nx task so a caller can tell a load-sensitive bound
 * from a real failure without reading the run's output.
 *

 * - `bound`: the run hit a wall-clock bound and nothing else failed. Either the command
 *   outlived `timeoutMs` (`total`), its fixture segment outlived `fixtureTimeoutMs`
 *   (`fixture`), or every failing test in the runner's report failed on
 *   its runner's per-test timeout (`test`). A loaded host produces exactly these.
 * - `wedged`: `idleTimeoutMs` fired: no test finished and no running test reported progress for that long during a
 *   chargeable test interval. This proves the suite's completion bound was exceeded, not that every process stopped:
 *   an expensive active fixture can exceed it too. The verdict names tests reported running but never finished and
 *   tests the report says were aborted; diagnostics distinguish a stalled wait from a progressing but oversized
 *   lifecycle. When the snapshot named a lock wait, `lockWaits` names the file, the run's processes holding and
 *   waiting for it, and its holder as the kernel's lock record names it (or that the record names none). When it
 *   named a process whose CPU time rose, `cpuRising` names it: a build inside the test, which is a defect and not a
 *   hang. CPU never restarts the bound, which counts finished tests and the progress running tests report.
 * - `no-space`: the run failed and its output said a write found no space (ENOSPC). Whatever its tests then reported,
 *   they failed on the disk, not on their own: the verdict names the line that said so and, when the task held one,
 *   its RAM temp volume as it stood when that line arrived.
 * - `queued`: the command failed before any admission after a live task PID was explicitly seen waiting in mbx, or
 *   while its reserved leaf's request waited on its run's mbx reservation endpoint. Its observed wait, and any public
 *   queue positions, describe admission pressure, never a wedged test.
 * - `operational`: bounded-exec itself ended or refused the run for a cause its command did not make, and `cause` says
 *   which: its leaf's mbx reservation was refused (`reservation-refused`, naming the endpoint asked and the connect
 *   error's code, `ENOENT` when the endpoint's socket is gone), or the executor's own machinery failed (`executor`: a
 *   lost CPU grant or pool, a broken progress channel or runner lifecycle, leftovers it could not retire). The tests the
 *   report named are failures, never bounds, and the run never records exit 0.
 * - `failed`: anything else that did not pass. That includes an assertion named in the report,
 *   or a non-zero exit with no report to say why.
 */
export type BoundedExecVerdict =
  | { readonly outcome: 'passed' }
  | ({ readonly outcome: 'queued'; readonly exitCode: number } & AdmissionQueueWait)
  | {
      readonly outcome: 'bound';
      readonly bound: 'total' | 'fixture';
      readonly limitMs: number;
      readonly elapsedMs: number;
    }
  | { readonly outcome: 'bound'; readonly bound: 'test'; readonly tests: readonly string[] }
  | {
      readonly outcome: 'wedged';
      readonly idleMs: number;
      readonly elapsedMs: number;
      readonly tests: readonly string[];
      /** Lock waits the snapshot named: holder evidence (open handles), not a kernel lock owner. */
      readonly lockWaits: readonly LockWait[];
      /** Processes of the run's tree whose CPU time rose while the bound counted down: a build inside the test. */
      readonly cpuRising: readonly CpuRise[];
    }
  | ({ readonly outcome: 'no-space'; readonly exitCode: number; readonly tests: readonly string[] } & NoSpaceSighting)
  | { readonly outcome: 'failed'; readonly exitCode: number; readonly tests: readonly string[] }
  | {
      readonly outcome: 'operational';
      readonly exitCode: number;
      readonly tests: readonly string[];
      readonly cause: OperationalCause;
    };

/** Why bounded-exec ended or refused a run whatever its command did (`operational`). */
export type OperationalCause =
  | {
      readonly kind: 'reservation-refused';
      /** The run's mbx reservation endpoint the leaf asked. */
      readonly endpoint: string;
      /** The code of the error that ended the connection (`ENOENT`: the endpoint's socket is gone), else null. */
      readonly errno: string | null;
      readonly message: string;
    }
  | { readonly kind: 'executor'; readonly message: string };

/** Observed admission wait, supplied only while the command has never received a grant. */
export interface AdmissionQueueWait {
  readonly waitedMs: number;
  readonly requests: readonly MbxQueuedRequest[];
}
const isQueuedVerdict = typia.createIs<Extract<BoundedExecVerdict, { outcome: 'queued' }>>();
const isOperationalVerdict = typia.createIs<Extract<BoundedExecVerdict, { outcome: 'operational' }>>();
const isCpuRising = typia.createIs<readonly CpuRise[]>();

/**
 * The task's RAM temp volume, read when a line saying ENOSPC arrived: the writer's own lease and the space left on the
 * volume it was taken on (`measured`), or why there was none to measure: the lease was no longer on that volume
 * (`lost`), or the volume could not be read (`unread`).
 */
export type TempVolumeSpace =
  | {
      readonly kind: 'measured';
      readonly lease: string;
      readonly mountpoint: string;
      readonly capacityBytes: number;
      readonly freeBytes: number;
    }
  | { readonly kind: 'lost' | 'unread'; readonly lease: string; readonly mountpoint: string; readonly detail: string };

/** The first output line that said a write found no space, and the task's RAM temp volume then; `null` without one. */
export interface NoSpaceSighting {
  readonly line: string;
  readonly volume: TempVolumeSpace | null;
}

/** One task's verdict, keyed by the Nx task and the hash it ran at. */
export interface BoundedExecRecord {
  readonly task: string;
  readonly hash: string | null;
  readonly verdict: BoundedExecVerdict;
  /**
   * The parent CPU pool's grant the run started under: tokens granted of those asked for, and
   * how long it waited for the pool. Absent when it ran ungranted. Its tokens are the parallelism the run's
   * `peakBytes` was measured under, which the task's next run reads (`readLastPeak`, peak-charge.ts) to charge that peak in proportion
   * to the parallelism it is lent.
   */
  readonly cpu?: CpuGrantRecord;
  /**
   * The parent CPU pool's wait that expired and refused the run: its code, bound and elapsed time, the last heartbeat
   * sequence it read, and the pool's socket and pid (specs/cowshed/05_gateway.md, "Deadlines"). Absent when no wait
   * expired; written for the reader of a refused run, never read back.
   */
  readonly cpuWait?: CpuWaitRow;
  /**
   * The command's memory peak in bytes when it ended (specs/cowshed/13_telemetry.md, "Job resource peaks"): its rusage
   * `ru_maxrss`, the largest resident set any one process of its tree reached, as its waiter read it (`leaf-peak.ts`).
   * Null when it was not measured: the command never ran, the waiter ended before it, or no Bun waited on it; never
   * zero for that. The task's next run is charged it in its run's pool (`readLastPeak`).
   */
  readonly peakBytes: number | null;
  /**
   * Bounded history of recent credible observations at distinct job widths, carried inside this
   * verdict record so the cold->learned workload estimator fits single-point proportional or
   * multi-width upper-envelope affine models without any second peak store.
   */
  readonly peakHistory?: readonly PeakObservation[];
}

/** The Nx task a run executes as. Nx gives an executor no task id, only its parts. */
export interface BoundedExecTask {
  readonly id: string;
  readonly hash: string | null;
}

/** The environment variable naming the absolute path a command writes its JUnit report to. */
export const JUNIT_REPORT_ENV = 'BOUNDED_EXEC_JUNIT';

/**
 * JUnit failure `type`s that mean "the runner's per-test timeout fired". `cargo-nextest` writes
 * `test timeout` for a test it terminated at its slow-timeout; `bun test` writes `TimeoutError`
 * for a test or hook that outlived `--timeout`. Every other type is a failure of the test itself.
 */
const TIMEOUT_FAILURE_TYPES: Readonly<Record<string, true>> = { 'test timeout': true, TimeoutError: true };

/**
 * The JUnit failure that means "the runner stopped this test because its command was told to stop". When the
 * SIGTERM bounded-exec sends at a bound reaches `cargo-nextest`, it ends the tests still running and reports each as
 * a `test abort` whose message names the signal: SIGTERM, or SIGKILL once the force-kill has followed. A test that
 * dies of any other signal (SIGSEGV, SIGABRT) is a crash of the test itself.
 */
const CANCELLED_ABORT_TYPE = 'test abort';
const CANCELLED_ABORT_MESSAGE = /^process aborted with signal (?:15 \(SIGTERM\)|9 \(SIGKILL\))$/;

type FailureKind = 'timedOut' | 'cancelled' | 'failed';

function failureKind(type: string, message: string): FailureKind {
  if (Object.hasOwn(TIMEOUT_FAILURE_TYPES, type)) {
    return 'timedOut';
  }
  return type === CANCELLED_ABORT_TYPE && CANCELLED_ABORT_MESSAGE.test(message) ? 'cancelled' : 'failed';
}

/** The failing tests of one JUnit report, split by what failed them. */
export interface JunitFailures {
  /** Failed only on the runner's per-test timeout. */
  readonly timedOut: readonly string[];
  /** Aborted by the runner because its command was told to stop, not failed by anything they did. */
  readonly cancelled: readonly string[];
  readonly failed: readonly string[];
}

/**
 * Read the failing test cases out of a JUnit document. A case fails when it holds a `failure`
 * or `error` element; it counts as timed out only when every such element is a timeout.
 * Retry elements (`flakyFailure`, `rerunFailure`, ...) describe attempts, not the verdict.
 */
export function junitFailures(xml: string): JunitFailures {
  const timedOut: string[] = [];
  const cancelled: string[] = [];
  const failed: string[] = [];
  const text = xml.replace(/<!\[CDATA\[[\s\S]*?\]\]>/g, '').replace(/<!--[\s\S]*?-->/g, '');
  const tags = /<(\/?)(testcase|failure|error)\b((?:[^>"']|"[^"]*"|'[^']*')*?)(\/?)>/g;
  let current: { name: string; kinds: FailureKind[] } | null = null;
  const close = (): void => {
    if (current === null) {
      return;
    }
    const [first] = current.kinds;
    if (first !== undefined) {
      const kind = current.kinds.every((one) => one === first) ? first : 'failed';
      (kind === 'timedOut' ? timedOut : kind === 'cancelled' ? cancelled : failed).push(current.name);
    }
    current = null;
  };
  for (const [, slash, tag, attributes = '', selfClosing] of text.matchAll(tags)) {
    if (tag === 'testcase') {
      if (slash === '/') {
        close();
        continue;
      }
      close();
      const name = attribute(attributes, 'name') ?? '';
      const classname = attribute(attributes, 'classname');
      current = { name: classname ? `${classname} ${name}` : name, kinds: [] };
      if (selfClosing === '/') {
        close();
      }
      continue;
    }
    if (slash === '/' || current === null) {
      continue;
    }
    current.kinds.push(failureKind(attribute(attributes, 'type') ?? '', attribute(attributes, 'message') ?? ''));
  }
  close();
  return { timedOut, cancelled, failed };
}

/** Bun's nested suites carry the describe chain; testcase.classname is in the reverse order. */
export function bunJunitResults(xml: string): NativeTestResult[] {
  const results: NativeTestResult[] = [];
  const suites: string[] = [];
  let current: { attributes: string; body: string } | null = null;
  const text = xml;
  const tags =
    /<!\[CDATA\[[\s\S]*?\]\]>|<!--[\s\S]*?-->|<(\/?)(testsuite|testcase)\b((?:[^>"']|"[^"]*"|'[^']*')*?)(\/?)>/g;
  let end = 0;
  const close = (): void => {
    if (current === null) return;
    const name = attribute(current.attributes, 'name');
    const file = attribute(current.attributes, 'file');
    if (name !== null && file !== null) {
      const failed = /<(?:failure|error)\b/.test(current.body);
      const skipped = /<skipped\b/.test(current.body);
      const line = attribute(current.attributes, 'line');
      const time = attribute(current.attributes, 'time');
      const seconds = time === null ? Number.NaN : Number(time);
      const output =
        /<(?:failure|error)\b((?:[^>"']|"[^"]*"|'[^']*')*?)(?:\/>|>((?:<!\[CDATA\[[\s\S]*?\]\]>|(?!<!\[CDATA\[|<\/(?:failure|error)>)[\s\S])*)<\/(?:failure|error)>)/.exec(
          current.body,
        );
      const failureOutput =
        output === null
          ? null
          : output[2] === undefined || output[2] === ''
            ? (attribute(output[1] ?? '', 'message') ?? '')
            : decodeJunitText(output[2]);
      results.push({
        id: `${file}::${[...suites.slice(1), name].join(' > ')}`,
        status: failed ? 'fail' : skipped ? 'skip' : 'pass',
        source: 'junit',
        durationMs: Number.isFinite(seconds) && seconds >= 0 ? seconds * 1000 : null,
        sourceRef: line === null ? null : `${file}:${line}`,
        failureOutput,
      });
    }
    current = null;
  };
  for (const match of text.matchAll(tags)) {
    if (current !== null) current.body += text.slice(end, match.index);
    end = match.index + match[0].length;
    const [, slash, tag, attributes = '', selfClosing] = match;
    if (tag === undefined) {
      if (current !== null) current.body += match[0];
    } else if (tag === 'testsuite') {
      if (slash === '/') suites.pop();
      else if (selfClosing !== '/') suites.push(attribute(attributes, 'name') ?? '');
    } else if (slash === '/') close();
    else {
      close();
      current = { attributes, body: '' };
      if (selfClosing === '/') close();
    }
  }
  return results;
}
/** One test case of a JUnit report: nextest's binary id (its `classname`), the test's name and its seconds. */
export interface JunitCaseTime {
  readonly binary: string;
  readonly name: string;
  readonly seconds: number;
}

/** Every test case of a JUnit document with the `time` it ran for; a case without one is not timed and not listed. */
export function junitCaseTimes(xml: string): JunitCaseTime[] {
  const text = xml.replace(/<!\[CDATA\[[\s\S]*?\]\]>/g, '').replace(/<!--[\s\S]*?-->/g, '');
  const cases: JunitCaseTime[] = [];
  for (const [, attributes = ''] of text.matchAll(/<testcase\b((?:[^>"']|"[^"]*"|'[^']*')*?)\/?>/g)) {
    const time = attribute(attributes, 'time');
    const seconds = time === null ? Number.NaN : Number(time);
    const name = attribute(attributes, 'name');
    if (name === null || !Number.isFinite(seconds)) {
      continue;
    }
    cases.push({ binary: attribute(attributes, 'classname') ?? '', name, seconds });
  }
  return cases;
}

function attribute(attributes: string, name: string): string | null {
  const match = new RegExp(`(?:^|\\s)${name}\\s*=\\s*("([^"]*)"|'([^']*)')`).exec(attributes);
  if (match === null) {
    return null;
  }
  return decodeEntities(match[2] ?? match[3] ?? '');
}

function decodeJunitText(value: string): string {
  let text = '';
  let end = 0;
  for (const match of value.matchAll(/<!\[CDATA\[([\s\S]*?)\]\]>|<!--[\s\S]*?-->/g)) {
    text += decodeEntities(value.slice(end, match.index));
    text += match[1] ?? '';
    end = match.index + match[0].length;
  }
  return text + decodeEntities(value.slice(end));
}
function decodeEntities(value: string): string {
  return value.replace(/&(#x[0-9a-fA-F]+|#[0-9]+|amp|lt|gt|quot|apos);/g, (_, entity: string) => {
    switch (entity) {
      case 'amp':
        return '&';
      case 'lt':
        return '<';
      case 'gt':
        return '>';
      case 'quot':
        return '"';
      case 'apos':
        return "'";
      default:
        return String.fromCodePoint(
          entity.startsWith('#x') ? Number.parseInt(entity.slice(2), 16) : Number.parseInt(entity.slice(1), 10),
        );
    }
  });
}

/**
 * The bound that ended a run. `total` is a wall-clock ceiling: it answers "is this run unbounded?". `fixture` is
 * that ceiling over the run's fixture segment alone: the command it prepares never started. `idle` is the
 * no-progress bound: it answers "is this run hung?", and carries the tests the runner reported still running.
 *
 * These are different questions and one number cannot answer both. A ceiling tight enough to catch a hang promptly
 * is also tight enough to fail a correct run on a busy machine; a ceiling loose enough never to do that cannot catch
 * a hang promptly. Keeping the two bounds separate is what makes each honest.
 */
export type ExpiredBound =
  | { readonly kind: 'total'; readonly limitMs: number }
  | { readonly kind: 'fixture'; readonly limitMs: number }
  | {
      readonly kind: 'idle';
      readonly limitMs: number;
      readonly tests: readonly string[];
      readonly cpuActiveLimitMs?: number;
    };

/** How a run ended, as the executor saw it. */
export interface RunEnd {
  readonly exitCode: number;
  readonly elapsedMs: number;
  readonly expiry: ExpiredBound | null;
  /** The run's report, or `null` when the command was asked for none or wrote none. */
  readonly report: JunitFailures | null;
  /** The first output line that said ENOSPC, or `null` when none did. */
  readonly noSpace: NoSpaceSighting | null;
  /** The lock waits the expiry's snapshot named; empty when none, or when that capture did not complete. */
  readonly lockWaits: readonly LockWait[];
  /** The processes the expiry's snapshot saw gain CPU time; empty when none did, or when that capture did not finish. */
  readonly cpuRising: readonly CpuRise[];
  /** Explicit observed queue evidence before first admission; absent after any grant. */
  readonly admissionQueue?: AdmissionQueueWait | null;
}

/**
 * Judge a run. A run that failed after its output said ENOSPC failed on the disk: that is read first, ahead of the
 * tests it then failed, a bound it then hit or a hang the full disk caused; a passing run that printed it (a test of
 * its own ENOSPC handling) passed. A test that failed on its own is a failure even when a bound fired too, and the
 * no-progress bound is never load: the report's assertions and the idle bound are read next. A test the runner aborted
 * because the total bound told its command to stop is not one that failed; one it aborted at the idle bound is a test
 * still running.
 */
export function judgeRun(run: RunEnd): BoundedExecVerdict {
  if (run.noSpace !== null && (run.exitCode !== 0 || run.expiry !== null)) {
    const tests = run.report === null ? [] : [...run.report.failed, ...run.report.timedOut, ...run.report.cancelled];
    return { outcome: 'no-space', exitCode: run.exitCode === 0 ? 1 : run.exitCode, tests, ...run.noSpace };
  }
  if (run.admissionQueue != null && run.exitCode !== 0) {
    return { outcome: 'queued', exitCode: run.exitCode, ...run.admissionQueue };
  }
  if (run.expiry?.kind === 'idle') {
    const tests = [...new Set([...run.expiry.tests, ...(run.report?.cancelled ?? [])])];
    return {
      outcome: 'wedged',
      idleMs: run.expiry.limitMs,
      elapsedMs: run.elapsedMs,
      tests,
      lockWaits: run.lockWaits,
      cpuRising: run.cpuRising,
    };
  }
  if (run.report !== null && run.report.failed.length > 0) {
    return { outcome: 'failed', exitCode: run.exitCode, tests: run.report.failed };
  }
  // The tests the runner aborted when the ceiling's SIGTERM reached it are the bound's casualties: they are in the
  // report as failures, but nothing about them failed. Aborted with no total bound to explain it, they are failures,
  // whatever else the run shows: a zero exit or a per-test timeout does not excuse a test someone else stopped.

  if (run.expiry?.kind === 'total' || run.expiry?.kind === 'fixture') {
    return { outcome: 'bound', bound: run.expiry.kind, limitMs: run.expiry.limitMs, elapsedMs: run.elapsedMs };
  }
  if (run.report !== null && run.report.cancelled.length > 0) {
    return { outcome: 'failed', exitCode: run.exitCode, tests: run.report.cancelled };
  }
  if (run.exitCode === 0) {
    return { outcome: 'passed' };
  }
  if (run.report !== null && run.report.timedOut.length > 0) {
    return { outcome: 'bound', bound: 'test', tests: run.report.timedOut };
  }
  return { outcome: 'failed', exitCode: run.exitCode, tests: [] };
}

/**
 * A run that failed for a reason its command did not cause (`OperationalCause`): its reservation was refused, its CPU
 * grant was lost, or its sub-pool did not close cleanly. It is operational whatever the command exited with and
 * whatever bound also fired, and the tests it reports are failures, never bounds. It never records exit 0.
 */
export function judgeOperationalFailure(
  exitCode: number,
  report: JunitFailures | null,
  cause: OperationalCause,
): BoundedExecVerdict {
  const tests = report === null ? [] : [...report.failed, ...report.timedOut, ...report.cancelled];
  return { outcome: 'operational', exitCode: exitCode === 0 ? 1 : exitCode, tests, cause };
}

/** Where `task`'s verdict and report live: this checkout's own Nx workspace-data directory. */
export function taskDirectory(workspaceData: string, taskId: string): string {
  return join(workspaceData, 'bounded-exec', encodeURIComponent(taskId));
}

export const VERDICT_FILE = 'verdict.json';
export const JUNIT_FILE = 'report.xml';
const NEXTEST_REPORT_CONFIG_FILE = 'nextest-report.toml';

/**
 * `bun test`, or nextest's `nextest run` under any cargo spelling, as one shell word sequence.
 * Global, for `match` and `replace`; `search` ignores the flag where only presence matters.
 *
 * `bun` is any unquoted command word whose basename is `bun`, so a runtime pinned by path
 * (`../bun-runtime/.runtime/bun test`) is the runner too. Capture group 1 is that word, which
 * a rewrite must keep: it is the binary the target chose. An assignment (`BUN_EXE=../x/bun test`
 * runs the command `test`) and a longer basename (`debug-bun test`) are not it.
 */
export const BUN_TEST = /(?<=^|[\s;&|()])((?:[^\s;&|()<>'"`\\=]*\/)?bun)\s+test(?=\s|$)/g;
export const NEXTEST_RUN = /(?<=^|[\s;&|()-])nextest\s+run(?=\s|$)/g;
export const GO_TEST = /(?<=^|[\s;&|()])go\s+test(?=\s|$)/;

/**
 * `go test`, or `smoo-nx-go-test-run` running the test binaries `smoo-nx-go-test-build` made with `go test -c`, under
 * any path: both write `go test -json` events on stdout and run `-p` packages at once. Only `go test` builds, so only
 * it is asked for `-json` (withProgressReport) or given a build phase (withRunnerLifecycle).
 */
export const GO_TEST_RUNNER = /(?<=^|[\s;&|()])(?:go\s+test|(?:[^\s;&|()<>'"`\\=]*\/)?smoo-nx-go-test-run)(?=\s|$)/;

/**
 * `command` with its test runner asked to write a JUnit report into `directory`, the report
 * `judgeRun` reads. Both runners are recognised by their invocation, so every target that runs
 * one gets a report without restating it: `bun test` takes the path as flags, and nextest takes
 * it only from configuration, so it gets a one-key tool config written beside the report.
 *
 * A command that runs no runner, or more than one (two runs would overwrite one report), or
 * that already chose bun's reporter, is returned unchanged and judged by its exit alone.
 */
export async function withJunitReport(command: string, directory: string): Promise<string> {
  const bun = command.match(BUN_TEST)?.length ?? 0;
  const nextest = command.match(NEXTEST_RUN)?.length ?? 0;
  if (bun + nextest !== 1) {
    return command;
  }
  const report = join(directory, JUNIT_FILE);
  if (bun === 1) {
    return /(^|\s)--reporter(=|\s|$)/.test(command)
      ? command
      : command.replace(
          BUN_TEST,
          (_match, runtime: string) => `${runtime} test --reporter=junit --reporter-outfile=${shellQuote(report)}`,
        );
  }
  const config = join(directory, NEXTEST_REPORT_CONFIG_FILE);
  await writeFile(config, `[profile.default.junit]\npath = ${JSON.stringify(report)}\n`);
  return command.replace(NEXTEST_RUN, () => `nextest run --tool-config-file ${shellQuote(`smoo-report:${config}`)}`);
}

export function shellQuote(value: string): string {
  return `'${value.replaceAll("'", "'\\''")}'`;
}

/** Remove a previous run's verdict and report, so neither can be read as this run's. */
export async function clearTaskDirectory(directory: string): Promise<void> {
  await mkdir(directory, { recursive: true });
  await Promise.all([
    rm(join(directory, VERDICT_FILE), { force: true }),
    rm(join(directory, JUNIT_FILE), { force: true }),
    rm(join(directory, TEST_RESULTS_FILE), { force: true }),
    rm(join(directory, TEST_FAILURES_FILE), { force: true }),
  ]);
}

const verdictDirQueues = new Map<string, Promise<void>>();

export async function writeRecord(directory: string, record: BoundedExecRecord): Promise<void> {
  const target = join(directory, VERDICT_FILE);
  const staged = `${target}.${process.pid}.${randomBytes(4).toString('hex')}`;
  await writeFile(staged, `${JSON.stringify(record, null, 2)}\n`);
  await rename(staged, target);
}

function readRecordSync(directory: string): BoundedExecRecord | null {
  let text: string;
  try {
    text = readFileSync(join(directory, VERDICT_FILE), 'utf8');
  } catch (error) {
    if (isNotFound(error)) {
      return null;
    }
    throw error;
  }
  return parseRecord(JSON.parse(text));
}

function writeRecordSync(directory: string, record: BoundedExecRecord): void {
  const target = join(directory, VERDICT_FILE);
  const staged = `${target}.${process.pid}.${randomBytes(4).toString('hex')}`;
  try {
    writeFileSync(staged, `${JSON.stringify(record, null, 2)}\n`);
    renameSync(staged, target);
  } catch (error) {
    try {
      rmSync(staged, { force: true });
    } catch {
      // Best-effort cleanup of temp file on write/rename failure.
    }
    throw error;
  }
}

/**
 * Serialize read-latest -> merge -> atomic-write of `verdict.json` per physical cost-key/task
 * directory both in-process (FIFO promise queue keyed on canonical `realpathSync(directory)`) and
 * cross-process (`FileLock` on `verdict.lock`), keeping the locked critical section strictly
 * synchronous (zero async I/O while holding `FileLock`) and failing explicitly if cross-process
 * locking is unavailable.
 */
export async function updateRecord(
  directory: string,
  build: (current: BoundedExecRecord | null) => BoundedExecRecord,
): Promise<BoundedExecRecord> {
  mkdirSync(directory, { recursive: true });
  const physicalDir = realpathSync(directory);
  const prior = verdictDirQueues.get(physicalDir) ?? Promise.resolve();
  let releaseQueue!: () => void;
  const mine = new Promise<void>((done) => {
    releaseQueue = done;
  });
  const chained = prior.then(() => mine);
  verdictDirQueues.set(physicalDir, chained);
  await prior;
  try {
    const native = await import('nx/src/native/index.js');
    if (native.IS_WASM || typeof native.FileLock !== 'function') {
      throw new Error(`verdict.json cross-process FileLock is unavailable for ${physicalDir}`);
    }
    const lock = new native.FileLock(join(physicalDir, 'verdict.lock'));
    lock.lock();
    try {
      const current = readRecordSync(physicalDir);
      const next = build(current);
      writeRecordSync(physicalDir, next);
      return next;
    } finally {
      lock.unlock();
    }
  } finally {
    releaseQueue();
    if (verdictDirQueues.get(physicalDir) === chained) {
      verdictDirQueues.delete(physicalDir);
    }
  }
}

/** The record in `directory`, or `null` when there is none. A malformed record throws. */
export async function readRecord(directory: string): Promise<BoundedExecRecord | null> {
  let text: string;
  try {
    text = await readFile(join(directory, VERDICT_FILE), 'utf8');
  } catch (error) {
    if (isNotFound(error)) {
      return null;
    }
    throw error;
  }
  return parseRecord(JSON.parse(text));
}

/** The JUnit report a command wrote into `directory`, or `null` when it wrote none. */
export async function readJunitReport(
  directory: string,
  bunClosed?: (results: readonly NativeTestResult[]) => void,
): Promise<JunitFailures | null> {
  try {
    const xml = await readFile(join(directory, JUNIT_FILE), 'utf8');
    bunClosed?.(bunJunitResults(xml));
    return junitFailures(xml);
  } catch (error) {
    if (isNotFound(error)) return null;
    throw error;
  }
}

function isNotFound(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT';
}

function parseRecord(value: unknown): BoundedExecRecord {
  if (!isObject(value) || typeof value.task !== 'string' || !(typeof value.hash === 'string' || value.hash === null)) {
    throw new Error(`not a bounded-exec record: ${JSON.stringify(value)}`);
  }
  // A record written before peaks were recorded carries none.
  const peakBytes = value.peakBytes ?? null;
  if (!(peakBytes === null || (typeof peakBytes === 'number' && Number.isSafeInteger(peakBytes) && peakBytes >= 0))) {
    throw new Error(`not a bounded-exec record: ${JSON.stringify(value)}`);
  }
  const cpu = parseCpuGrant(value.cpu);
  if (cpu === 'malformed') {
    throw new Error(`not a bounded-exec record: ${JSON.stringify(value)}`);
  }
  const peakHistory = parsePeakHistory(value.peakHistory);
  if (peakHistory === 'malformed') {
    throw new Error(`not a bounded-exec record: ${JSON.stringify(value)}`);
  }
  return {
    task: value.task,
    hash: value.hash,
    verdict: parseVerdict(value.verdict),
    ...(cpu === undefined ? {} : { cpu }),
    peakBytes,
    ...(peakHistory === undefined ? {} : { peakHistory }),
  };
}

function parsePeakHistory(value: unknown): readonly PeakObservation[] | undefined | 'malformed' {
  if (value === undefined) return undefined;
  if (!Array.isArray(value)) return 'malformed';
  const parsed: PeakObservation[] = [];
  for (const entry of value) {
    if (!isObject(entry)) return 'malformed';
    const { jobs, peakBytes, source, enforcedJobs } = entry;
    if (
      !(typeof jobs === 'number' && Number.isSafeInteger(jobs) && jobs >= 1) ||
      !(typeof peakBytes === 'number' && Number.isSafeInteger(peakBytes) && peakBytes > 0) ||
      !(source === 'tree' || source === 'rusage' || source === 'rusage-fallback') ||
      typeof enforcedJobs !== 'boolean'
    ) {
      return 'malformed';
    }
    parsed.push({ jobs, peakBytes, source, enforcedJobs });
  }
  return parsed;
}

function parseVerdict(value: unknown): BoundedExecVerdict {
  if (isObject(value)) {
    switch (value.outcome) {
      case 'passed':
        return { outcome: 'passed' };
      case 'queued':
        if (isQueuedVerdict(value)) return value;
        break;
      case 'bound':
        if (
          (value.bound === 'total' || value.bound === 'fixture') &&
          typeof value.limitMs === 'number' &&
          typeof value.elapsedMs === 'number'
        ) {
          return { outcome: 'bound', bound: value.bound, limitMs: value.limitMs, elapsedMs: value.elapsedMs };
        }
        if (value.bound === 'test' && isStrings(value.tests)) {
          return { outcome: 'bound', bound: 'test', tests: value.tests };
        }
        break;
      case 'wedged': {
        // A record written before lock waits or CPU rises were named carries none.
        const lockWaits = value.lockWaits === undefined ? [] : parseLockWaits(value.lockWaits);
        const recorded: unknown = value.cpuRising;
        const cpuRising = recorded === undefined ? [] : isCpuRising(recorded) ? recorded : null;
        if (
          typeof value.idleMs === 'number' &&
          typeof value.elapsedMs === 'number' &&
          isStrings(value.tests) &&
          lockWaits !== null &&
          cpuRising !== null
        ) {
          return {
            outcome: 'wedged',
            idleMs: value.idleMs,
            elapsedMs: value.elapsedMs,
            tests: value.tests,
            lockWaits,
            cpuRising,
          };
        }
        break;
      }
      case 'no-space': {
        const volume = parseTempVolumeSpace(value.volume);
        if (typeof value.exitCode === 'number' && isStrings(value.tests) && typeof value.line === 'string' && volume) {
          return {
            outcome: 'no-space',
            exitCode: value.exitCode,
            tests: value.tests,
            line: value.line,
            volume: volume.value,
          };
        }
        break;
      }
      case 'operational':
        if (isOperationalVerdict(value)) return value;
        break;
      case 'failed':
        if (typeof value.exitCode === 'number' && isStrings(value.tests)) {
          return { outcome: 'failed', exitCode: value.exitCode, tests: value.tests };
        }
        break;
    }
  }
  throw new Error(`not a bounded-exec verdict: ${JSON.stringify(value)}`);
}

/** A process id as the census writes it: a positive safe integer. */
function isPid(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0;
}

function isPids(value: unknown): value is number[] {
  return Array.isArray(value) && value.every(isPid);
}

/**
 * Lock waits as recorded, or `null` when any part of them is malformed. Two shapes earlier builds wrote still read, so a
 * task whose last verdict carried one is not refused (the executor reads the record as the task's memory charge): one
 * naming the run's pids `waiters` beside the holders an open-file census found, read as those run pids and holders;
 * and one naming only the tree's pids holding the file, read as those pids with no holder.
 */
function parseLockWaits(value: unknown): LockWait[] | null {
  if (!Array.isArray(value)) return null;
  const waits: LockWait[] = [];
  for (const wait of value) {
    const read = isObject(wait) && typeof wait.path === 'string' ? parseLockWait(wait.path, wait) : null;
    if (read === null) return null;
    waits.push(read);
  }
  return waits;
}

function isHolders(value: unknown): value is (number | null)[] {
  return Array.isArray(value) && value.every((pid) => pid === null || isPid(pid));
}

function parseLockWait(path: string, wait: Record<string, unknown>): LockWait | null {
  if (isPids(wait.inTree) && isPids(wait.waiting) && isHolders(wait.holders)) {
    return { path, inTree: wait.inTree, waiting: wait.waiting, holders: wait.holders };
  }
  if (isPids(wait.waiters) && Array.isArray(wait.holders)) {
    const holders: number[] = [];
    for (const holder of wait.holders) {
      if (!isObject(holder) || !isPid(holder.pid)) return null;
      holders.push(holder.pid);
    }
    return { path, inTree: wait.waiters, waiting: [], holders };
  }
  return isPids(wait.holders) ? { path, inTree: wait.holders, waiting: [], holders: [] } : null;
}

/** A recorded volume, wrapped so a well-formed `null` (no RAM volume) differs from a malformed one (`undefined`). */
function parseTempVolumeSpace(value: unknown): { value: TempVolumeSpace | null } | undefined {
  if (value === null) {
    return { value: null };
  }
  if (!isObject(value) || typeof value.lease !== 'string' || typeof value.mountpoint !== 'string') {
    return undefined;
  }
  const { lease, mountpoint } = value;
  // A record written before the kinds were named measured whatever filesystem held the mountpoint then.
  if (
    (value.kind === 'measured' || value.kind === undefined) &&
    typeof value.capacityBytes === 'number' &&
    typeof value.freeBytes === 'number'
  ) {
    return {
      value: { kind: 'measured', lease, mountpoint, capacityBytes: value.capacityBytes, freeBytes: value.freeBytes },
    };
  }
  if ((value.kind === 'lost' || value.kind === 'unread') && typeof value.detail === 'string') {
    return { value: { kind: value.kind, lease, mountpoint, detail: value.detail } };
  }
  return undefined;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isStrings(value: unknown): value is string[] {
  return Array.isArray(value) && value.every((item) => typeof item === 'string');
}

/** A failed task of an Nx run, and whether its bounded-exec record shows only a bound. */
export type FailedTask =
  | { readonly task: string; readonly bound: true; readonly verdict: Extract<BoundedExecVerdict, { outcome: 'bound' }> }
  | { readonly task: string; readonly bound: false; readonly reason: string };

/**
 * Each failed task of the run Nx summarised in `runJson` (its cache directory's `run.json`),
 * judged by the record bounded-exec wrote for exactly that run: same task, same hash. A task
 * with no record, or a record from another hash, is not a bound; nothing is assumed.
 */
export async function failedTasksOfRun(runJson: unknown, workspaceData: string): Promise<FailedTask[]> {
  if (!isObject(runJson) || !Array.isArray(runJson.tasks)) {
    throw new Error('run.json has no task list');
  }
  const failed: FailedTask[] = [];
  for (const entry of runJson.tasks) {
    if (!isObject(entry) || typeof entry.taskId !== 'string' || typeof entry.status !== 'number') {
      throw new Error(`run.json holds a malformed task: ${JSON.stringify(entry)}`);
    }
    if (entry.status === 0) {
      continue;
    }
    const task = entry.taskId;
    const record = await readRecord(taskDirectory(workspaceData, task));
    if (record === null) {
      failed.push({ task, bound: false, reason: 'no bounded-exec verdict' });
    } else if (record.task !== task || record.hash !== entry.hash) {
      failed.push({
        task,
        bound: false,
        reason: `its verdict is from hash ${record.hash}, not this run's ${entry.hash}`,
      });
    } else if (record.verdict.outcome === 'bound') {
      failed.push({ task, bound: true, verdict: record.verdict });
    } else {
      failed.push({ task, bound: false, reason: describeVerdict(record.verdict) });
    }
  }
  return failed;
}

/** The same honest admission diagnostic in live output and a terminal verdict. */
export function describeAdmissionQueue(wait: AdmissionQueueWait): string {
  const where =
    wait.requests.length === 0
      ? "on its run's mbx reservation endpoint"
      : `mbx ${wait.requests
          .map((request) => `pid=${request.pid} ticket=${request.ticket} queue position=${request.queuePosition}`)
          .join(', ')}`;
  return `queued for admission ${(wait.waitedMs / 1_000).toFixed(1)} s; ${where}`;
}
export function describeVerdict(verdict: BoundedExecVerdict): string {
  switch (verdict.outcome) {
    case 'passed':
      return 'passed';
    case 'queued':
      return `${describeAdmissionQueue(verdict)}; exited ${verdict.exitCode} before first admission`;
    case 'bound':
      return verdict.bound === 'test'
        ? `per-test timeout only: ${verdict.tests.join(', ')}`
        : verdict.bound === 'fixture'
          ? `its fixture outlived its ${verdict.limitMs}ms bound (${verdict.elapsedMs}ms)`
          : `outlived its ${verdict.limitMs}ms bound (${verdict.elapsedMs}ms)`;
    case 'wedged': {
      const locks = verdict.lockWaits.map((wait) => `; waiting on a lock: ${describeLockWait(wait)}`);
      const cpu = verdict.cpuRising.length > 0 ? [`; ${CPU_RISING_CLASS}: ${describeCpuRises(verdict.cpuRising)}`] : [];
      const running =
        verdict.tests.length > 0
          ? `still running: ${verdict.tests.join(', ')}`
          : 'the runner named no test still running';
      return `wedged: no test finished or reported progress for ${verdict.idleMs}ms after ${verdict.elapsedMs}ms; ${running}${[...locks, ...cpu].join('')}`;
    }
    case 'no-space':
      return `${describeNoSpace(verdict)}${verdict.tests.length > 0 ? `; the tests that then failed: ${verdict.tests.join(', ')}` : ''}`;
    case 'failed':
      return verdict.tests.length > 0
        ? `failed: ${verdict.tests.join(', ')}`
        : `exited ${verdict.exitCode} with no report naming a timeout`;
    case 'operational':
      return `${verdict.cause.message}${verdict.tests.length > 0 ? `; the tests that failed: ${verdict.tests.join(', ')}` : ''}`;
  }
}

/**
 * What a run's output said about a write that found no space, and where the run's temp files lived then. The free
 * space is read when the line arrives, not after the command exits: by then a writer that failed has usually removed
 * its half-written files and the volume no longer looks full.
 */
export function describeNoSpace(sighting: NoSpaceSighting): string {
  const said = `ENOSPC (no space left on device): the command printed ${JSON.stringify(sighting.line)}`;
  const volume = sighting.volume;
  if (volume === null) {
    return `${said}; it held no RAM temp volume, so the full disk is the one that line's writer wrote to`;
  }
  switch (volume.kind) {
    case 'measured': {
      const mib = (bytes: number) => (bytes / (1024 * 1024)).toFixed(1);
      return `${said}; its TMPDIR ${volume.lease} is on the RAM temp volume ${volume.mountpoint}, which had ${mib(volume.freeBytes)} MiB free of ${mib(volume.capacityBytes)} MiB when that line arrived`;
    }
    case 'lost':
      return `${said}; its TMPDIR ${volume.lease} was no longer on the RAM temp volume at ${volume.mountpoint} when that line arrived, so no free space of that volume was read: ${volume.detail}`;
    case 'unread':
      return `${said}; its TMPDIR ${volume.lease} is on the RAM temp volume ${volume.mountpoint}, whose space could not be read when that line arrived: ${volume.detail}`;
  }
}
