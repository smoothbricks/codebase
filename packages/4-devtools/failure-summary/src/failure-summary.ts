import { readFileSync } from 'node:fs';

const ANSI = new RegExp(`${String.fromCharCode(27)}\\[[0-9;]*[A-Za-z]`, 'g');
// Recognized diagnostic sections keep their exact lines, including assertion diffs and stack locations.
// Unknown formats fall back to their output; the complete log is retained by the caller in either case.
const DIAGNOSTIC =
  /^(?:\s*(?:error(?:\[[^\]]+\])?:|[\w.]*Error:|thread .*panicked at|assertion .*failed|TIMEOUT\b|FAIL\b|SIG(?:ABRT|SEGV|TERM)\b|bounded-exec:|RAM temp volume:)|\.*Internal error:|.*:\d+(?::\d+)?: (?:error|fatal error)|\s*\d+:\d+\s+error\b)/i;
const PROGRESS =
  /^\s*(?:\(pass\) |\(skip\) |PASS\s+\[|SKIP\s+\[|Compiling |Checking |Finished |Downloaded |Downloading |\d+ (?:pass|fail|skip)$|Ran \d+ tests?|Command exited with status |\[trace\]|DEBUG |\[NX |Time taken for |bun test v|--shard=)|^\.{3,}/;
const FAILED_TEST = /^\s*(?:\(fail\)|\u2717\s)/;
const TASK_ITEM = /^- (\S+)$/;
const NX_RUN_LINE = /^(?:> |\S\s+)nx run (\S+)/;
const SECTION_BOUNDARY = /^\s*NX\s|^Failed tasks:|^Tasks (?:not run|stopped|the run ended)/;

/** A summary is not a verdict: it selects diagnostic text, never changes it or excuses a failed command. */
function diagnostics(lines: readonly string[]): string[] {
  const messages = new Set<string>();
  let block: string[] = [];
  const flush = (): void => {
    if (block.length > 0) messages.add(block.join('\n').trimEnd());
    block = [];
  };
  for (const line of lines) {
    if (DIAGNOSTIC.test(line)) {
      flush();
      block.push(line);
    } else if (PROGRESS.test(line)) {
      flush();
    } else if (block.length > 0) {
      block.push(line);
      if (FAILED_TEST.test(line)) flush();
    }
  }
  flush();
  if (messages.size > 0) return [...messages];
  return [
    ...new Set(
      lines
        .filter((line) => !PROGRESS.test(line))
        .join('\n')
        .split(/\n[ \t]*\n/)
        .map((part) => part.replace(/^\n+/, '').trimEnd())
        .filter((part) => part.trim() !== ''),
    ),
  ];
}

function readTrimmedLine(text: string, start: number, end: number): string {
  return text.slice(start, end).trimEnd();
}

/** Nx's final named list, never an earlier task's own nested run. */
function taskListFromText(text: string, header: string, minPos = 0): string[] {
  let searchFrom = minPos;
  let bodyStart = -1;
  while (searchFrom <= text.length) {
    const idx = text.indexOf(header, searchFrom);
    if (idx < 0) break;
    const nl = text.indexOf('\n', idx + header.length);
    const lineEnd = nl < 0 ? text.length : nl;
    if ((idx === 0 || text.charCodeAt(idx - 1) === 0x0a) && readTrimmedLine(text, idx, lineEnd) === header) {
      bodyStart = nl < 0 ? text.length + 1 : nl + 1;
    }
    if (nl < 0) break;
    searchFrom = nl + 1;
  }
  if (bodyStart < 0) return [];
  const tasks = new Set<string>();
  let pos = bodyStart;
  while (pos <= text.length) {
    const nl = text.indexOf('\n', pos);
    const lineEnd = nl < 0 ? text.length : nl;
    const line = readTrimmedLine(text, pos, lineEnd);
    const task = line.startsWith('- ') ? TASK_ITEM.exec(line)?.[1] : undefined;
    if (task !== undefined) tasks.add(task);
    else if (line !== '' || tasks.size > 0) break;
    if (nl < 0) break;
    pos = nl + 1;
  }
  return [...tasks];
}

function collectFailedTaskBodies(text: string): Map<string, string[]> {
  const bodies = new Map<string, string[]>();
  const len = text.length;
  let pos = 0;
  while (pos <= len) {
    let hdrStart = -1;
    let searchAt = pos;
    while (searchAt <= len) {
      const idx = text.indexOf('> nx run ', searchAt);
      if (idx < 0) break;
      if (idx === 0 || text.charCodeAt(idx - 1) === 0x0a) {
        hdrStart = idx;
        break;
      }
      searchAt = idx + 9;
    }
    if (hdrStart < 0) break;
    const hdrNl = text.indexOf('\n', hdrStart);
    const hdrEnd = hdrNl < 0 ? len : hdrNl;
    const hdrLine = readTrimmedLine(text, hdrStart, hdrEnd);
    const command = NX_RUN_LINE.exec(hdrLine)?.[1];
    if (hdrNl < 0) {
      if (command !== undefined) {
        const body = bodies.get(command) ?? [];
        bodies.set(command, body);
        body.push('');
      }
      break;
    }
    pos = hdrNl + 1;
    if (command === undefined) continue;

    const body = bodies.get(command) ?? [];
    bodies.set(command, body);
    body.push('');

    while (pos <= len) {
      const nl = text.indexOf('\n', pos);
      const lineEnd = nl < 0 ? len : nl;
      const line = readTrimmedLine(text, pos, lineEnd);
      if (NX_RUN_LINE.test(line)) {
        if (!line.startsWith('> nx run ')) {
          pos = nl < 0 ? len + 1 : nl + 1;
        }
        break;
      }
      if (SECTION_BOUNDARY.test(line)) {
        pos = nl < 0 ? len + 1 : nl + 1;
        break;
      }
      body.push(line);
      if (nl < 0) {
        pos = len + 1;
        break;
      }
      pos = nl + 1;
    }
  }
  return bodies;
}

/** Reporting only: the caller must retain the raw output and propagate the gate's actual exit status. */
export function summarizeFailures(output: string): string {
  const clean = output.includes('\x1b') ? output.replace(ANSI, '') : output;
  const failed = taskListFromText(clean, 'Failed tasks:');
  const tasksHdrAt = clean.indexOf('Tasks ');
  const stopped = tasksHdrAt < 0 ? [] : taskListFromText(clean, 'Tasks stopped before they finished:', tasksHdrAt);
  const unfinished =
    tasksHdrAt < 0 ? [] : taskListFromText(clean, 'Tasks the run ended without finishing:', tasksHdrAt);
  const sections: string[] = [];
  if (failed.length > 0) {
    const bodies = collectFailedTaskBodies(clean);
    for (const task of failed) {
      const messages = diagnostics(bodies.get(task) ?? []);
      sections.push(
        `failed ${task}\n${
          messages.length > 0 ? messages.join('\n\n') : 'diagnostic unavailable: this run printed no task output'
        }`,
      );
    }
  }
  for (const task of stopped) sections.push(`stopped ${task}: Nx stopped it before it finished`);
  for (const task of unfinished) sections.push(`unfinished ${task}: the run ended without finishing it`);
  if (sections.length === 0) {
    const lines = clean.split('\n').map((line) => line.trimEnd());
    sections.push(
      `Gate failed without a task-level failure summary:\n${
        diagnostics(lines).join('\n\n') || 'diagnostic unavailable: this run printed no output'
      }`,
    );
  }
  return `${sections.join('\n\n')}\n`;
}

/** CLI entry shared by the installed binary and repository host entrypoints; success means reporting succeeded only. */
export function runFailureSummary(args: readonly string[]): number {
  const path = args[0];
  if (path === undefined) {
    process.stderr.write('usage: smoo-nx-failures OUTPUT\n');
    return 64;
  }
  try {
    process.stdout.write(summarizeFailures(readFileSync(path, 'utf8')));
    return 0;
  } catch (error) {
    process.stderr.write(`smoo-nx-failures: ${error instanceof Error ? error.message : String(error)}\n`);
    return 1;
  }
}
