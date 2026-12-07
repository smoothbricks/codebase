import type { ProjectGraph } from 'nx/src/devkit-exports.js';

const BOM = '\uFEFF';
const REASON = 'Nx hashes root ignores into every task';

export interface RootIgnoreViolation {
  /** 1-based line of the rule in the root `.gitignore`. */
  readonly line: number;
  /** The owning Nx project's workspace-relative root. */
  readonly projectRoot: string;
  /** The rule as written: the line without its line terminator. */
  readonly rule: string;
}

type Segment =
  { readonly kind: 'literal'; readonly name: string } | { readonly kind: 'glob'; readonly spelling: string };

/** git's trim_trailing_spaces: a trailing space belongs to the pattern only when a backslash escapes it. */
function trimTrailingSpaces(line: string): string {
  let lastSpace = -1;
  for (let i = 0; i < line.length; i += 1) {
    const ch = line[i];
    if (ch === ' ') {
      if (lastSpace === -1) lastSpace = i;
    } else if (ch === '\\') {
      i += 1;
      if (i === line.length) return line;
      lastSpace = -1;
    } else {
      lastSpace = -1;
    }
  }
  return lastSpace === -1 ? line : line.slice(0, lastSpace);
}

/**
 * The path components of a pattern body. `/` and `\/` separate components; `\x` is the literal `x`. An unescaped `*`,
 * `?`, or `[` makes its component a glob, and so does a trailing lone backslash.
 */
function segmentsOf(body: string): Segment[] {
  const segments: Segment[] = [];
  let name = '';
  let spelling = '';
  let glob = false;
  const close = (): void => {
    const segment: Segment = glob ? { kind: 'glob', spelling } : { kind: 'literal', name };
    segments.push(segment);
    name = '';
    spelling = '';
    glob = false;
  };
  for (let i = 0; i < body.length; i += 1) {
    const ch = body[i];
    if (ch === '/') {
      close();
    } else if (ch === '\\' && i + 1 < body.length) {
      const escaped = body[i + 1];
      i += 1;
      if (escaped === '/') {
        close();
      } else {
        name += escaped;
        spelling += `\\${escaped}`;
      }
    } else {
      if (ch === '\\' || ch === '*' || ch === '?' || ch === '[') glob = true;
      name += ch;
      spelling += ch;
    }
  }
  close();
  return segments;
}

/** The resolved Nx project roots; the workspace root itself owns repository-wide rules. */
export function projectRoots(graph: ProjectGraph): string[] {
  return [...new Set(Object.values(graph.nodes).map((node) => node.data.root))];
}

/** The deepest Nx project containing a workspace path, or `.` for the workspace root. */
export function owningProjectRoot(path: string, roots: readonly string[]): string {
  const folded = path.toLowerCase();
  let owner = '.';
  for (const root of roots) {
    if (root === '.' || root === '') continue;
    const prefix = root.toLowerCase();
    if ((folded === prefix || folded.startsWith(`${prefix}/`)) && root.length > (owner === '.' ? 0 : owner.length)) {
      owner = root;
    }
  }
  return owner;
}

function literalPrefix(segments: readonly Segment[]): string {
  let at = 0;
  while (at < segments.length) {
    const segment = segments[at];
    const prefix = segment.kind === 'literal' ? segment.name === '' : segment.spelling === '**';
    if (!prefix) break;
    at += 1;
  }
  const names: string[] = [];
  for (; at < segments.length; at += 1) {
    const segment = segments[at];
    if (segment.kind !== 'literal') break;
    names.push(segment.name);
  }
  return names.join('/');
}

/**
 * Every root `.gitignore` rule whose literal prefix falls under a non-root Nx project.
 * Project-scoped rules belong in `<projectRoot>/.gitignore` because Nx hashes the root `.gitignore` into every task.
 */
export function findRootIgnoreScopeViolations(text: string, roots: readonly string[]): RootIgnoreViolation[] {
  const violations: RootIgnoreViolation[] = [];
  const source = text.startsWith(BOM) ? text.slice(BOM.length) : text;
  for (const [index, line] of source.split('\n').entries()) {
    const rule = line.endsWith('\r') ? line.slice(0, -1) : line;
    if (rule.startsWith('#')) continue;
    const pattern = trimTrailingSpaces(rule);
    const body = pattern.startsWith('!') ? pattern.slice(1) : pattern;
    const projectRoot = owningProjectRoot(literalPrefix(segmentsOf(body)), roots);
    if (projectRoot !== '.') violations.push({ line: index + 1, projectRoot, rule });
  }
  return violations;
}

/** Format violations for CLI stderr output. */
export function formatRootIgnoreScopeViolations(
  violations: readonly RootIgnoreViolation[],
  gitignorePath = '.gitignore',
): string {
  const report = violations.map(
    (violation) =>
      `${gitignorePath}:${violation.line}:1: ${REASON}: ${violation.rule}\n` +
      `    fix: move it into ${violation.projectRoot}/.gitignore, relative to ${violation.projectRoot}/,\n` +
      `    and delete it from ${gitignorePath}`,
  );
  report.push(
    "Project-specific Git ignores belong in the owning Nx project root's .gitignore; " +
      '.nxignore is watcher configuration, not a substitute.',
  );
  return report.join('\n');
}
