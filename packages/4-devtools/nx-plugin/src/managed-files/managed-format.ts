import { spawn, spawnSync } from 'node:child_process';
import { existsSync, writeFileSync } from 'node:fs';
import { delimiter, dirname, join, resolve } from 'node:path';
import { matchesTidyPatterns, readTidyHookPatterns } from '../tidy-sources.js';

/**
 * The arguments `.git-format-staged.yml` gives `tidy` for every file it owns,
 * with `stdinFilePath` standing in for the hook's `{}`. A test pins the joined
 * command to that config.
 */
export function tidyHookArguments(stdinFilePath: string): string[] {
  return ['up', '--skip-unknown', `--stdin=${stdinFilePath}`];
}

/** The missing-tidy diagnostic is one line per process, not one per file written. */
let missingTidyReported = false;

/**
 * The bytes a managed target has *after* the consuming repository's commit
 * hook has had its say.
 *
 * `smoo monorepo update` writes into a repository whose hook
 * (`.git-format-staged.yml`) reformats whatever it stages. Writing the
 * generator's own idea of formatting there means the hook rewrites the file on
 * the next commit, the next `update` writes the generator's version back, and
 * the drift check reports a difference forever — on a tree where nothing
 * meaningful changed.
 *
 * So the writer renders into the consumer's own formatting space, running the
 * exact `tidy` command the hook runs against the consumer's `tidy.json` /
 * `tidy.jsonc` / `tidy.toml` and `.editorconfig`. If the consumer's
 * `.git-format-staged.yml` excludes `target` from `tidy` (or does not list its
 * extension), the bytes pass through untouched so the writer agrees with the
 * hook. Files in languages `tidy` does not recognise (`.nix`, `.sh`, `.envrc`,
 * `.gitattributes`, `.patch`) likewise pass through via `--skip-unknown`.
 */
export async function formatManagedContent(root: string, target: string, content: string): Promise<string> {
  const patterns = readTidyHookPatterns(root);
  if (patterns !== null && !matchesTidyPatterns(target, patterns)) {
    return content;
  }
  return formatWithTidyAsync(join(root, target), content);
}

/**
 * The bytes the commit hook leaves in a file at `path` whose raw content is `text`.
 *
 * JSON that smoo synthesizes (`tsconfig.test.json`, `nx.json`, `package.json`)
 * and rendered managed files (`.github/workflows/*.yml`, etc.) both go through
 * the hook's own `tidy` command here, so the written bytes are a fixed point of
 * the commit hook and of `tidy check`.
 *
 * `tidy` is `SMOO_TIDY` when exported by the devenv shell, else `tidy` on `PATH`.
 * A tree with no `tidy` at all (a repository mid-bootstrap, before its first
 * shell entry) has no hook output to agree with, so the text passes through and
 * the first `update` inside the shell converges. Every other failure is loud: a
 * `tidy` that rejects the repository's configuration or content would fail the
 * hook the same way.
 */
export function formatWithTidy(path: string, text: string): string {
  const binary = tidyBinary();
  if (binary === null) {
    reportMissingTidy(path);
    return text;
  }
  const absolute = resolve(path);
  const cwd = nearestExistingDirectory(dirname(absolute));
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: tidy formats the text on its stdin and exits; it waits on no other process
  const child = spawnSync(binary, tidyHookArguments(absolute), { cwd, input: text, encoding: 'utf8' });
  if (child.error) {
    if ('code' in child.error && child.error.code === 'ENOENT') {
      reportMissingTidy(path);
      return text;
    }
    throw new Error(`${path}: tidy could not be run to format generated content`, { cause: child.error });
  }
  if (child.status !== 0) {
    throw new Error(
      `${path}: tidy exited ${child.status ?? `on signal ${child.signal}`}, so generated content cannot be written in the bytes the commit hook would leave:\n${child.stderr}`,
    );
  }
  // tidy echoes what it cannot format (`--skip-unknown`), so an empty answer to real input is a fault, never a result.
  if (child.stdout === '' && text !== '') {
    throw new Error(`${path}: tidy returned no content for generated content:\n${child.stderr}`);
  }
  return child.stdout;
}

/** Async variant of {@link formatWithTidy} so managed-file formatting can run concurrently across files. */
export async function formatWithTidyAsync(path: string, text: string): Promise<string> {
  const binary = tidyBinary();
  if (binary === null) {
    reportMissingTidy(path);
    return text;
  }
  const absolute = resolve(path);
  const cwd = nearestExistingDirectory(dirname(absolute));
  // smoo-lint-ignore WAIT-PROMISE -- WHY unbounded: tidy formats the text on its stdin and exits; it waits on no other process
  return await new Promise<string>((resolvePromise, rejectPromise) => {
    const child = spawn(binary, tidyHookArguments(absolute), { cwd, stdio: ['pipe', 'pipe', 'pipe'] });
    const stdoutChunks: Buffer[] = [];
    const stderrChunks: Buffer[] = [];
    child.stdout.on('data', (chunk: Buffer) => stdoutChunks.push(chunk));
    child.stderr.on('data', (chunk: Buffer) => stderrChunks.push(chunk));
    child.stdin.on('error', () => {
      // Child may exit early (e.g. ENOENT or immediate error) before consuming stdin; error/close handles it.
    });
    child.on('error', (error: NodeJS.ErrnoException) => {
      if (error.code === 'ENOENT') {
        reportMissingTidy(path);
        resolvePromise(text);
        return;
      }
      rejectPromise(new Error(`${path}: tidy could not be run to format generated content`, { cause: error }));
    });
    child.on('close', (status, signal) => {
      const stdout = Buffer.concat(stdoutChunks).toString('utf8');
      const stderr = Buffer.concat(stderrChunks).toString('utf8');
      if (status !== 0) {
        rejectPromise(
          new Error(
            `${path}: tidy exited ${status ?? `on signal ${signal}`}, so generated content cannot be written in the bytes the commit hook would leave:\n${stderr}`,
          ),
        );
        return;
      }
      if (stdout === '' && text !== '') {
        rejectPromise(new Error(`${path}: tidy returned no content for generated content:\n${stderr}`));
        return;
      }
      resolvePromise(stdout);
    });
    child.stdin.end(text, 'utf8');
  });
}

function reportMissingTidy(path: string): void {
  if (!missingTidyReported) {
    missingTidyReported = true;
    console.warn(
      `${path}: tidy is not installed here, so generated content keeps raw formatting; run smoo monorepo update again inside the devenv shell.`,
    );
  }
}

/** `JSON.stringify` of `value`, in the bytes the commit hook leaves. */
export function jsonFileText(path: string, value: unknown): string {
  return formatWithTidy(path, `${JSON.stringify(value, null, 2)}\n`);
}

/** The one writer for JSON files `smoo monorepo update` rewrites in place. */
export function writeJsonFile<T>(path: string, value: T): void {
  writeFileSync(path, jsonFileText(path, value));
}

/** The directory a file about to be created would sit in, as far up as exists: spawning needs a real `cwd`. */
function nearestExistingDirectory(directory: string): string {
  let current = directory;
  while (!existsSync(current)) current = dirname(current);
  return current;
}

function tidyBinary(): string | null {
  const pinned = process.env.SMOO_TIDY;
  if (pinned !== undefined && pinned.length > 0) return pinned;
  const search = process.env.PATH ?? '';
  for (const directory of search.split(delimiter)) {
    if (directory.length === 0) continue;
    const candidate = join(directory, 'tidy');
    // macOS ships W3C HTML Tidy at /usr/bin/tidy; never confuse it with lukeed/tidy.
    if (process.platform === 'darwin' && candidate === '/usr/bin/tidy') continue;
    if (existsSync(candidate)) return candidate;
  }
  return null;
}
