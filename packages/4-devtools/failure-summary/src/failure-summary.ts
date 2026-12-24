import { readFileSync } from 'node:fs';
import type { CheckFree, Int32, NoThrow, Steady } from '@smoothbricks/aspects';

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

/** @checkfree */
function firstNonWhitespaceIndex(line: string): NoThrow<CheckFree<Steady<Int32>>> {
  const len: Int32 = line.length;
  for (let i: Int32 = 0; i < len; i = (i + 1) | 0) {
    const ch: Int32 = line.charCodeAt(i) | 0;
    if (ch !== 32 && ch !== 9 && ch !== 13) return i;
  }
  return -1;
}

/** @checkfree */
function fastKnownProgressKind(line: string, nonWs: Int32, lead: Int32): NoThrow<CheckFree<Steady<Int32>>> {
  // Fast zero-regex path for common test/cargo progress lines without `: ` (cannot match DIAGNOSTIC's `:\d+: error`).
  if (lead === 40) {
    if ((line.startsWith('(pass) ', nonWs) || line.startsWith('(skip) ', nonWs)) && !line.includes(': ')) {
      return 1;
    }
    return 0;
  }
  if (lead === 67) {
    if ((line.startsWith('Compiling ', nonWs) || line.startsWith('Checking ', nonWs)) && !line.includes(': ')) {
      return 1;
    }
    return 0;
  }
  if (lead === 70 && line.startsWith('Finished ', nonWs) && !line.includes(': ')) return 1;
  if (
    lead === 68 &&
    (line.startsWith('Downloaded ', nonWs) || line.startsWith('Downloading ', nonWs)) &&
    !line.includes(': ')
  ) {
    return 1;
  }
  return 0;
}

/** @checkfree */
function progressLeadCharCode(ch: Int32): NoThrow<CheckFree<Steady<Int32>>> {
  if (
    ch === 40 || // '('
    ch === 45 || // '-'
    ch === 46 || // '.'
    (ch >= 48 && ch <= 57) || // '0'..'9'
    ch === 67 || // 'C'
    ch === 68 || // 'D'
    ch === 70 || // 'F'
    ch === 80 || // 'P'
    ch === 82 || // 'R'
    ch === 83 || // 'S'
    ch === 84 || // 'T'
    ch === 91 || // '['
    ch === 98 // 'b'
  ) {
    return ch;
  }
  return -1;
}

/** A summary is not a verdict: it selects diagnostic text, never changes it or excuses a failed command. */
function diagnostics(lines: readonly string[]): string[] {
  const messages = new Set<string>();
  let block: string[] = [];
  const flush = (): void => {
    if (block.length > 0) messages.add(block.join('\n').trimEnd());
    block = [];
  };
  for (const line of lines) {
    const nonWs = firstNonWhitespaceIndex(line);
    if (nonWs < 0) {
      if (block.length > 0) block.push(line);
      continue;
    }
    const lead: Int32 = line.charCodeAt(nonWs) | 0;
    if (fastKnownProgressKind(line, nonWs, lead) === 1) {
      flush();
      continue;
    }
    if (DIAGNOSTIC.test(line)) {
      flush();
      block.push(line);
    } else if (progressLeadCharCode(lead) >= 0 && PROGRESS.test(line)) {
      flush();
    } else if (block.length > 0) {
      block.push(line);
      if ((lead === 40 || lead === 0x2717) && FAILED_TEST.test(line)) flush();
    }
  }
  flush();
  if (messages.size > 0) return [...messages];

  const fallback = new Set<string>();
  let para: string[] = [];
  const flushPara = (): void => {
    if (para.length > 0) {
      const text = para.join('\n').trimEnd();
      if (firstNonWhitespaceIndex(text) >= 0) fallback.add(text);
      para = [];
    }
  };
  for (const line of lines) {
    const nonWs = firstNonWhitespaceIndex(line);
    if (nonWs < 0) {
      flushPara();
      continue;
    }
    const lead: Int32 = line.charCodeAt(nonWs) | 0;
    if (fastKnownProgressKind(line, nonWs, lead) === 1 || (progressLeadCharCode(lead) >= 0 && PROGRESS.test(line))) {
      continue;
    }
    para.push(line);
  }
  flushPara();
  return [...fallback];
}

/** @checkfree */
function readTrimmedLine(text: string, start: number, end: number): NoThrow<CheckFree<string>> {
  let trimEnd = end;
  while (trimEnd > start) {
    const ch: Int32 = text.charCodeAt(trimEnd - 1) | 0;
    if (ch !== 32 && ch !== 9 && ch !== 13) break;
    trimEnd -= 1;
  }
  return text.slice(start, trimEnd);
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

function collectFailedTaskBodies(text: string, wantedTasks: ReadonlySet<string>): Map<string, string[]> {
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
      if (command !== undefined && wantedTasks.has(command)) {
        const body = bodies.get(command) ?? [];
        bodies.set(command, body);
        body.push('');
      }
      break;
    }
    pos = hdrNl + 1;
    if (command === undefined || !wantedTasks.has(command)) continue;

    const body = bodies.get(command) ?? [];
    bodies.set(command, body);
    body.push('');

    while (pos <= len) {
      const nl = text.indexOf('\n', pos);
      const lineEnd = nl < 0 ? len : nl;
      const line = readTrimmedLine(text, pos, lineEnd);
      if (line.length >= 2) {
        if (line.includes('nx run ') && NX_RUN_LINE.test(line)) {
          if (!line.startsWith('> nx run ')) {
            pos = nl < 0 ? len + 1 : nl + 1;
          }
          break;
        }
        const c0 = line.charCodeAt(0);
        if ((c0 === 70 || c0 === 84 || c0 === 78 || c0 === 32 || c0 === 9) && SECTION_BOUNDARY.test(line)) {
          pos = nl < 0 ? len + 1 : nl + 1;
          break;
        }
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

function splitTrimmedLines(text: string): string[] {
  const lines: string[] = [];
  const len = text.length;
  let pos = 0;
  while (pos <= len) {
    const nl = text.indexOf('\n', pos);
    const lineEnd = nl < 0 ? len : nl;
    lines.push(readTrimmedLine(text, pos, lineEnd));
    if (nl < 0) break;
    pos = nl + 1;
  }
  return lines;
}

/** Reporting only: the caller must retain the raw output and propagate the gate's actual exit status. */
/** @checkfree */
export function summarizeFailures(output: string): CheckFree<string> {
  const clean = output.includes('\x1b') ? output.replace(ANSI, '') : output;
  const failed = taskListFromText(clean, 'Failed tasks:');
  const tasksHdrAt = clean.indexOf('Tasks ');
  const stopped = tasksHdrAt < 0 ? [] : taskListFromText(clean, 'Tasks stopped before they finished:', tasksHdrAt);
  const unfinished =
    tasksHdrAt < 0 ? [] : taskListFromText(clean, 'Tasks the run ended without finishing:', tasksHdrAt);
  const sections: string[] = [];
  if (failed.length > 0) {
    const bodies = collectFailedTaskBodies(clean, new Set(failed));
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
    const lines = splitTrimmedLines(clean);
    sections.push(
      `Gate failed without a task-level failure summary:\n${
        diagnostics(lines).join('\n\n') || 'diagnostic unavailable: this run printed no output'
      }`,
    );
  }
  return `${sections.join('\n\n')}\n`;
}

/** CLI entry shared by the installed binary and repository host entrypoints; success means reporting succeeded only. */
export function runFailureSummary(args: readonly string[]): Int32 {
  const path = args[0];
  if (path === undefined) {
    process.stderr.write('usage: smoo-nx-failures OUTPUT\n');
    return 64;
  }
  try {
    process.stdout.write(summarizeFailures(readFileSync(path, 'utf8')));
    return 0;
  } catch (error) {
    process.stderr.write(
      `smoo-nx-failures: ${error instanceof Error ? error.message : typeof error === 'string' ? error : 'failed to read output'}\n`,
    );
    return 1;
  }
}
