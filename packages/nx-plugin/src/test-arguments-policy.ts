import type { Task } from 'nx/src/devkit-exports.js';

const TEST_TARGET = 'test';
const UNPARSED = '__overrides_unparsed__';

/** The part of an Nx task the forwarded-arguments refusal inspects. */
export type TestArgumentsTask = Pick<Task, 'id' | 'target' | 'overrides' | 'projectRoot'>;

/** One `test` task and the command-line words forwarded to it. */
export interface ForwardedTestArguments {
  readonly task: string;
  readonly root: string | undefined;
  readonly words: readonly string[];
}

function shellWord(word: string): string {
  return /^[\w@%+=:,./-]+$/.test(word) ? word : `'${word.replaceAll("'", "'\\''")}'`;
}

function refusalMessage(found: readonly ForwardedTestArguments[], droppedBeforeSeparator: boolean): string {
  const where = (root: string | undefined) => (root === undefined ? '<pkg>' : shellWord(root));
  return [
    'nx-test-arguments: a test task takes no forwarded arguments: ' +
      '`bun --cwd <pkg> test <file>` runs the Nx aggregate; use `bun test --cwd <pkg> <file>`',
    ...found.map(({ task, root, words }) => {
      const kept = words.map(shellWord).join(' ');
      return droppedBeforeSeparator
        ? `  for ${task} (root ${where(root)}): Nx kept only ${kept}`
        : `  for ${task}: bun test --cwd ${where(root)} ${kept}`;
    }),
    ...(droppedBeforeSeparator
      ? [
          '  Nx keeps only the words after `--` and drops any before it, so no command is offered: ' +
            'run `bun test --cwd <root>` with every word you wrote, the ones before the `--` too',
        ]
      : []),
  ].join('\n');
}

export class ForwardedTestArgumentsError extends Error {
  readonly code = 'NX_TEST_ARGUMENTS_FORWARDED';
  readonly findings: readonly ForwardedTestArguments[];

  constructor(findings: readonly ForwardedTestArguments[], droppedBeforeSeparator: boolean) {
    super(refusalMessage(findings, droppedBeforeSeparator));
    this.name = 'ForwardedTestArgumentsError';
    this.findings = findings;
  }
}

export class OverridesUnreadableError extends Error {
  readonly code = 'NX_TEST_OVERRIDES_UNREADABLE';
  readonly task: string;
  readonly value: unknown;

  constructor(task: string, value: unknown) {
    super(`${task}: Nx's overrides.${UNPARSED} is not a list of words: ${JSON.stringify(value)}`);
    this.name = 'OverridesUnreadableError';
    this.task = task;
    this.value = value;
  }
}

export type TestArgumentsError = ForwardedTestArgumentsError | OverridesUnreadableError;

export type TestArgumentsOutcome = { readonly ok: true } | { readonly ok: false; readonly error: TestArgumentsError };

const isWords = (value: unknown): value is readonly string[] =>
  Array.isArray(value) && value.every((word) => typeof word === 'string');

function dropsWordsBeforeSeparator(argv: readonly string[]): boolean {
  const separator = argv.indexOf('--');
  return separator !== -1 && separator < argv.length - 1;
}

/**
 * Refuse forwarded positional/unparsed arguments on any `test` task (e.g. `bun --cwd <pkg> test <file>`, which
 * invokes `scripts.test` -> `nx run <pkg>:test` instead of `bun test --cwd <pkg> <file>`).
 */
export function refuseForwardedTestArguments(
  tasks: Iterable<TestArgumentsTask>,
  argv: readonly string[],
): TestArgumentsOutcome {
  const found: ForwardedTestArguments[] = [];
  for (const { id, target, overrides, projectRoot } of tasks) {
    if (target.target !== TEST_TARGET) continue;
    const words = overrides[UNPARSED];
    if (words === undefined) continue;
    if (!isWords(words)) return { ok: false, error: new OverridesUnreadableError(id, words) };
    if (words.length > 0) found.push({ task: id, root: projectRoot, words });
  }
  return found.length === 0
    ? { ok: true }
    : { ok: false, error: new ForwardedTestArgumentsError(found, dropsWordsBeforeSeparator(argv)) };
}
