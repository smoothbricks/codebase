import { describe, expect, it } from 'bun:test';
import { spawn, spawnSync } from 'node:child_process';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import allVerdictsExecutor, { verdictReport } from './executor.js';

const here = dirname(fileURLToPath(import.meta.url));
const executorModule = join(here, 'executor.ts');

interface Finished {
  readonly stdout: string;
  readonly stderr: string;
  readonly code: number | null;
  readonly signal: NodeJS.Signals | null;
}

/**
 * The executor in a process of its own, as Nx runs it: how it ended, and a wait for text it prints. Its Nx state is
 * the fixture's, never the runner's: a file index the executor reads must not rewrite the archive of a workspace the
 * runner is part of.
 */
function startExecutor(
  root: string,
  commands: readonly string[],
  cwd = '.',
  options: { readonly eslintProjectRoot?: string; readonly tidyProjectRoot?: string } = {},
) {
  const script = [
    `const { default: run } = await import(${JSON.stringify(executorModule)});`,
    `const { success } = await run(${JSON.stringify({ commands, cwd, ...options })}, { root: ${JSON.stringify(root)} });`,
    'process.exitCode = success ? 0 : 1;',
  ].join('\n');
  const child = spawn(process.execPath, ['--eval', script], {
    cwd: root,
    env: { ...process.env, NX_WORKSPACE_DATA_DIRECTORY: join(root, '.nx', 'workspace-data') },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stdout = '';
  let stderr = '';
  const waits: { readonly text: string; readonly printed: () => void }[] = [];
  child.stdout.setEncoding('utf8');
  child.stdout.on('data', (text: string) => {
    stdout += text;
    for (const wait of waits) if (stdout.includes(wait.text)) wait.printed();
  });
  child.stderr.setEncoding('utf8');
  child.stderr.on('data', (text: string) => {
    stderr += text;
  });
  const finished = new Promise<Finished>((settle) => {
    child.once('close', (code, signal) => settle({ stdout, stderr, code, signal }));
  });
  const printed = (text: string): Promise<void> =>
    new Promise((settle) => {
      if (stdout.includes(text)) settle();
      else waits.push({ text, printed: settle });
    });
  return { child, finished, printed };
}

async function withRoot(body: (root: string) => Promise<void>): Promise<void> {
  const root = await mkdtemp(join(tmpdir(), 'all-verdicts-'));
  try {
    await body(root);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
}

async function put(root: string, path: string, text = 'export const value = 1;\n'): Promise<void> {
  await mkdir(dirname(join(root, path)), { recursive: true });
  await writeFile(join(root, path), text);
}

describe('all-verdicts executor', () => {
  it('lets tidy and bun lint each reach a verdict when both find errors in one run', () =>
    withRoot(async (root) => {
      await writeFile(join(root, 'checked.js'), 'debugger\n');
      await writeFile(join(root, 'eslint.config.mjs'), "export default [{ rules: { 'no-debugger': 'error' } }];\n");
      const tidyBin = process.env.SMOO_TIDY ? `'${process.env.SMOO_TIDY}'` : 'tidy';
      const lintBun = process.env.SMOO_LINT_BUN ? `'${process.env.SMOO_LINT_BUN}'` : 'bun';
      const tidy = `${tidyBin} check checked.js`;
      const lint = `${lintBun} lint --no-script -f stylish checked.js`;
      const { stdout, stderr, code } = await startExecutor(root, [tidy, lint]).finished;
      // Each tool's own diagnostics, not only its exit status: neither run ended the other.
      expect(stdout, stderr).toContain('checked.js');
      expect(stdout, stderr).toContain("Unexpected 'debugger' statement");
      expect(stdout, stderr).toEndWith(
        verdictReport([
          { command: tidy, verdict: { kind: 'fail', code: 1 } },
          { command: lint, verdict: { kind: 'fail', code: 1 } },
        ]),
      );
      expect(code).toBe(1);
    }));

  it('resolves {tidySources} using .git-format-staged.yml patterns and honors negated exclusions', () =>
    withRoot(async (root) => {
      const project = 'packages/example';
      await put(
        root,
        '.git-format-staged.yml',
        [
          'formatters:',
          '  tidy:',
          '    command: "tidy up --skip-unknown \'--stdin={}\'"',
          '    patterns:',
          "      - '*.ts'",
          "      - '*.yml'",
          `      - '!${project}/templates/*.yml'`,
          '',
        ].join('\n'),
      );
      await put(root, `${project}/src/ok.ts`, 'export const value = 1;\n');
      await put(root, `${project}/templates/broken.yml`, '__SMOO_INVALID_YAML__: [\n');
      const tidyBin = process.env.SMOO_TIDY ? `'${process.env.SMOO_TIDY}'` : 'tidy';
      const command = `${tidyBin} check --skip-unknown {tidySources}`;
      const { stdout, stderr, code } = await startExecutor(root, [command], '.', {
        tidyProjectRoot: project,
      }).finished;
      expect(stdout, stderr).toContain(`${project}/src/ok.ts`);
      expect(stdout, stderr).not.toContain('broken.yml');
      expect(code, stderr).toBe(0);

      // Exceed Linux's 131,072-byte single-argument MAX_ARG_STRLEN limit (~150 KiB expanded command) so {tidySources}
      // passes paths as discrete argv words rather than failing with spawn E2BIG.
      const deepDir = `${project}/src/${'segment_'.repeat(8)}leaf`;
      await mkdir(join(root, deepDir), { recursive: true });
      await Promise.all(
        Array.from({ length: 1600 }, (_, i) =>
          writeFile(join(root, deepDir, `module_${String(i).padStart(4, '0')}.ts`), 'export const v = 1;\n'),
        ),
      );
      const countCmd = "printf '%s\\n' {tidySources} | wc -l";
      const large = await startExecutor(root, [countCmd], '.', { tidyProjectRoot: project }).finished;
      expect(large.code, large.stderr).toBe(0);
      expect(large.stdout.trim(), large.stderr).toContain('1601');
    }));

  it('reports a command a signal ended UNJUDGED by name, beside the verdicts of the rest', () =>
    withRoot(async (root) => {
      const killed = 'kill -TERM $$';
      const { stdout, stderr, code } = await startExecutor(root, [killed, 'exit 0', 'exit 2']).finished;
      expect(stdout, stderr).toEndWith(
        verdictReport([
          { command: killed, verdict: { kind: 'unjudged', cause: 'SIGTERM ended it before it gave a verdict' } },
          { command: 'exit 0', verdict: { kind: 'pass' } },
          { command: 'exit 2', verdict: { kind: 'fail', code: 2 } },
        ]),
      );
      expect(code).toBe(1);
    }));

  it('reports a command that never ran UNJUDGED by name', () =>
    withRoot(async (root) => {
      const { stdout, stderr, code } = await startExecutor(root, ['exit 0'], 'missing').finished;
      expect(stdout, stderr).toMatch(/\n {2}UNJUDGED +exit 0 \(it never ran: .+\)\n$/);
      expect(code).toBe(1);
    }));

  it('ends every command still running when the run is signalled, and reports each one UNJUDGED', () =>
    withRoot(async (root) => {
      const ready = join(root, 'ready.fifo');
      const lifetime = join(root, 'lifetime.fifo');
      expect(spawnSync('mkfifo', [ready, lifetime]).status).toBe(0);
      // The background process opens the lifetime FIFO before it says it is up, and only it (then the sleep it execs)
      // holds it, so its EOF observes that the signal reached the command's whole process group, not only the shell
      // that leads it. Were the shell to say it is up instead, the signal could end the background process before it
      // opened the FIFO, and nothing would ever open it for the test's read.
      const holding = '(echo up > ready.fifo; exec sleep 3600) 3>lifetime.fifo & wait';
      const closed = readFile(lifetime, 'utf8');
      const run = startExecutor(root, ['exit 3', holding]);
      expect(await readFile(ready, 'utf8')).toBe('up\n');
      await run.printed('\n> exit 3\n');
      run.child.kill('SIGTERM');
      const { stdout, stderr, signal } = await run.finished;
      expect(await closed).toBe('');
      expect(signal, stderr).toBe('SIGTERM');
      expect(stdout, stderr).toContain(`\n> ${holding}\n\n`);
      expect(stdout, stderr).toEndWith(
        verdictReport([
          { command: 'exit 3', verdict: { kind: 'fail', code: 3 } },
          {
            command: holding,
            verdict: { kind: 'unjudged', cause: 'the run received SIGTERM before it gave a verdict' },
          },
        ]),
      );
    }));

  it('hands a command the ESLint sources that exist when it runs, whatever the graph that named it knew', () =>
    withRoot(async (root) => {
      const project = 'packages/example';
      const listing = "printf '%s\\n' {eslintSources}";
      await put(root, `${project}/src/a.ts`);
      await put(root, `${project}/src/b.ts`);
      const before = await startExecutor(root, [listing], '.', { eslintProjectRoot: project }).finished;
      expect(before.stdout, before.stderr).toContain(
        `\n> printf '%s\\n' ${project}/src/a.ts ${project}/src/b.ts\n\n${project}/src/a.ts\n${project}/src/b.ts\n`,
      );

      // What the graph that named the files a moment ago never learns: one is deleted, one is added.
      await rm(join(root, project, 'src/b.ts'));
      await put(root, `${project}/src/c.ts`);
      const after = await startExecutor(root, [listing], '.', { eslintProjectRoot: project }).finished;
      expect(after.stdout, after.stderr).toContain(
        `\n> printf '%s\\n' ${project}/src/a.ts ${project}/src/c.ts\n\n${project}/src/a.ts\n${project}/src/c.ts\n`,
      );
      expect(after.stdout).not.toContain('b.ts');
      expect(after.code).toBe(0);
    }));

  it('passes a project with no ESLint sources without starting the command', () =>
    withRoot(async (root) => {
      const command = '{eslintSources}; exit 7';
      await put(root, 'packages/example/package.json', '{"name":"example"}\n');
      const { stdout, stderr, code } = await startExecutor(root, [command], '.', {
        eslintProjectRoot: 'packages/example',
      }).finished;
      expect(stdout, stderr).toContain(`\n> ${command}\n\nno ESLint sources under packages/example: nothing to lint\n`);
      expect(stdout, stderr).toEndWith(verdictReport([{ command, verdict: { kind: 'pass' } }]));
      expect(code).toBe(0);
    }));

  it('refuses a command that names the ESLint sources when the target names no project to resolve them for', () =>
    withRoot(async (root) => {
      const { stdout, stderr, code } = await startExecutor(root, ['eslint {eslintSources}']).finished;
      expect(stderr).toContain('all-verdicts: cannot resolve the commands to run: a command names {eslintSources}');
      expect(stderr).toContain('names no eslintProjectRoot');
      expect(stdout).toBe('');
      expect(code).toBe(1);
    }));

  it('refuses an empty command list, which could never fail', async () => {
    expect(await allVerdictsExecutor({ commands: [], cwd: '.' }, { root: tmpdir() })).toEqual({ success: false });
  });
});
