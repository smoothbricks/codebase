import { existsSync, readFileSync } from 'node:fs';
import { join, posix } from 'node:path';
import { Minimatch } from 'minimatch';
import { parse as parseYaml } from 'yaml';
import { TIDY_SOURCES_TOKEN } from './executors/all-verdicts/schema.js';
import { runtimeInput, shellWord } from './runtime-input.js';
import { freshIndexedFiles } from './workspace-index.js';

/** The commit-hook config that owns which workspace files tidy formats and excludes. */
export const GIT_FORMAT_STAGED_FILE = '.git-format-staged.yml';

/**
 * What an inferred tidy `lint` reads of {@link GIT_FORMAT_STAGED_FILE}, as an Nx runtime input: the
 * `formatters.tidy.patterns` {@link readTidyHookPatterns} returns (`null` when absent), which select the files the
 * check verifies. The tidy binary reads none of the file, and a repository's other tables in it (its own gates,
 * readers, other formatters) are no lint's input, so hashing the whole file re-keyed every lint on edits none reads.
 */
export const TIDY_PATTERNS_COMMAND = 'node node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-tidy-patterns.js';

/** The runtime input of the tidy patterns an inferred `lint` checks by, a fresh value for each caller. */
export function tidyPatternsInput(): { runtime: string } {
  return runtimeInput(TIDY_PATTERNS_COMMAND);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/**
 * The `formatters.tidy.patterns` list from `workspaceRoot/.git-format-staged.yml`, or `null` when the file or
 * formatter entry is absent. Keeping this as the single source of truth means every `!exclusion` a repository adds to
 * its commit hook is honored identically by managed-file writers and by Nx's inferred `tidy check`.
 */
interface CachedTidyPatterns {
  readonly raw: string;
  readonly patterns: readonly string[] | null;
}

const tidyPatternsCache = new Map<string, CachedTidyPatterns>();

interface CompiledHookPattern {
  readonly negated: boolean;
  readonly matcher: Minimatch;
}

const compiledPatternsCache = new WeakMap<readonly string[], readonly CompiledHookPattern[]>();

function compileHookPatterns(patterns: readonly string[]): readonly CompiledHookPattern[] {
  const cached = compiledPatternsCache.get(patterns);
  if (cached !== undefined) return cached;
  const compiled: CompiledHookPattern[] = patterns.map((pattern) => {
    const negated = pattern.startsWith('!');
    const body = negated ? pattern.slice(1) : pattern;
    return {
      negated,
      matcher: new Minimatch(body, { dot: true, matchBase: !body.includes('/') }),
    };
  });
  compiledPatternsCache.set(patterns, compiled);
  return compiled;
}

export function readTidyHookPatterns(workspaceRoot: string): readonly string[] | null {
  const path = join(workspaceRoot, GIT_FORMAT_STAGED_FILE);
  if (!existsSync(path)) {
    tidyPatternsCache.delete(path);
    return null;
  }
  const raw = readFileSync(path, 'utf8');
  const cached = tidyPatternsCache.get(path);
  if (cached !== undefined && cached.raw === raw) return cached.patterns;

  let parsed: unknown;
  try {
    parsed = parseYaml(raw);
  } catch (error) {
    throw new Error(`${path}: could not parse YAML`, { cause: error });
  }
  let patterns: readonly string[] | null = null;
  if (isRecord(parsed) && isRecord(parsed.formatters)) {
    const tidy = parsed.formatters.tidy;
    if (isRecord(tidy) && Array.isArray(tidy.patterns)) {
      const list: string[] = [];
      for (const entry of tidy.patterns) {
        if (typeof entry === 'string' && entry.length > 0) list.push(entry);
      }
      patterns = list;
    }
  }
  tidyPatternsCache.set(path, { raw, patterns });
  return patterns;
}

/**
 * Whether `workspaceRelativePath` (POSIX slashes, no leading `./`) is selected by a `git-format-staged` `patterns`
 * list: it matches at least one positive pattern and no negated (`!`) exclusion pattern.
 */
export function matchesTidyPatterns(workspaceRelativePath: string, patterns: readonly string[]): boolean {
  const normalized = workspaceRelativePath.replace(/^\.\//, '');
  const compiled = compileHookPatterns(patterns);
  let included = false;
  for (const entry of compiled) {
    if (entry.negated) {
      if (entry.matcher.match(normalized)) return false;
    } else if (!included && entry.matcher.match(normalized)) {
      included = true;
    }
  }
  return included;
}

/**
 * What `tidy check` verifies for `projectRoot` as the filesystem holds it now, through a fresh Nx workspace file
 * index (.gitignore and .nxignore applied) filtered by `.git-format-staged.yml`'s `tidy` patterns. Returns `null`
 * when the workspace has no `formatters.tidy.patterns` declaration (caller falls back to checking `projectRoot`).
 */
export function freshTidySources(
  workspaceRoot: string,
  projectRoot: string,
  globFiles?: (globs: string[]) => string[],
): readonly string[] | null {
  const patterns = readTidyHookPatterns(workspaceRoot);
  if (patterns === null) return null;
  const normalizedRoot = projectRoot === '.' ? '' : posix.normalize(projectRoot).replace(/\/+$/, '');
  const glob = normalizedRoot === '' ? '**/*' : `${normalizedRoot}/**/*`;
  const indexed = globFiles ? globFiles([glob]) : freshIndexedFiles(workspaceRoot, [glob]);
  const prefix = normalizedRoot === '' ? '' : `${normalizedRoot}/`;
  return indexed
    .filter((file) => (prefix === '' || file.startsWith(prefix)) && matchesTidyPatterns(file, patterns))
    .sort();
}

/** `command` with each {@link TIDY_SOURCES_TOKEN} replaced by the shell words of `files`. */
export function expandTidySources(command: string, files: readonly string[]): string {
  const words = files.map((file) => shellWord(file)).join(' ');
  return command.replaceAll(TIDY_SOURCES_TOKEN, () => words);
}
