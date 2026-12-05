import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { basename, dirname, join } from 'node:path';
import type { ProjectGraph, TargetConfiguration } from 'nx/src/devkit-exports.js';
import { owningProjectRoot, projectRoots } from './root-ignore-scope-policy.js';

export const DEFAULT_BEGIN_MARKER = '# BEGIN generated outputs';
export const DEFAULT_END_MARKER = '# END generated';

export interface GeneratedOutputsMarkers {
  readonly begin?: string;
  readonly end?: string;
}

export interface GeneratedOutputsConfig {
  /** Mapping from workspace-relative project root to generator target names whose declared `outputs` are build products. */
  readonly generators: Readonly<Record<string, readonly string[]>>;
  /** Workspace-relative output paths intentionally tracked in git (excluded from `.gitignore` blocks and tracked checks). */
  readonly trackedStores?: ReadonlySet<string>;
  readonly markers?: GeneratedOutputsMarkers;
}

/** Filter out intentionally tracked stores, leaving build products that must stay untracked and ignored. */
export function buildProducts(declared: readonly string[], trackedStores: ReadonlySet<string> = new Set()): string[] {
  return declared.filter((path) => !trackedStores.has(path));
}

function workspacePath(projectRoot: string, declared: string): string {
  const path = declared.replaceAll('{projectRoot}', projectRoot).replaceAll('{workspaceRoot}/', '').replace(/\/$/, '');
  if (path === '' || /[{}]/.test(path) || path.startsWith('/') || path.split('/').includes('..')) {
    throw new Error(`${projectRoot} declares output ${declared}, which does not resolve to a workspace-relative path`);
  }
  return path;
}

/** Resolve every declared output of the named targets of one project to a workspace-relative path. */
export function declaredGeneratorOutputs(
  projectRoot: string,
  targets: Readonly<Record<string, TargetConfiguration>> | undefined,
  names: readonly string[],
): string[] {
  return names.flatMap((target) => {
    const declared = targets?.[target]?.outputs;
    if (declared === undefined) throw new Error(`${projectRoot} declares no outputs for target ${target}`);
    return declared.map((output) => workspacePath(projectRoot, output));
  });
}

/** Group outputs by their deepest owning Nx project root, relative to that owner, sorted and deduplicated. */
export function ownedIgnoreEntries(outputs: readonly string[], roots: readonly string[]): Map<string, string[]> {
  const owned = new Map<string, Set<string>>();
  for (const path of outputs) {
    const owner = owningProjectRoot(path, roots);
    const entry = owner === '.' ? path : path.slice(owner.length + 1);
    const entries = owned.get(owner) ?? new Set<string>();
    entries.add(entry);
    owned.set(owner, entries);
  }
  return new Map([...owned].map(([owner, entries]): [string, string[]] => [owner, [...entries].sort()]));
}

export type RenderedIgnore =
  { readonly ok: true; readonly text: string } | { readonly ok: false; readonly reason: string };

type Located =
  | { readonly kind: 'absent' }
  | { readonly kind: 'present'; readonly start: number; readonly stop: number }
  | { readonly kind: 'malformed'; readonly reason: string };

function locateBlock(text: string, begin: string, end: string): Located {
  const begins: number[] = [];
  const ends: number[] = [];
  let offset = 0;
  for (const line of text.split('\n')) {
    if (line === begin) begins.push(offset);
    if (line === end) ends.push(offset);
    offset += line.length + 1;
  }
  if (begins.length === 0 && ends.length === 0) return { kind: 'absent' };
  if (begins.length !== 1 || ends.length !== 1 || ends[0] < begins[0]) {
    return {
      kind: 'malformed',
      reason: `generated-outputs markers do not pair (${begins.length} BEGIN, ${ends.length} END); remove the stray marker by hand`,
    };
  }
  return { kind: 'present', start: begins[0], stop: ends[0] + end.length };
}

function dropTrailingBlankLines(text: string): string {
  return text.replace(/\n\s*$/, '');
}

/**
 * Rewrite only the managed BEGIN..END block of a `.gitignore`, keeping handwritten rules verbatim.
 * Empty `entries` removes the block (and returns `""` when nothing remains).
 */
export function renderGeneratedIgnore(
  current: string,
  entries: readonly string[],
  markers: GeneratedOutputsMarkers = {},
): RenderedIgnore {
  const begin = markers.begin ?? DEFAULT_BEGIN_MARKER;
  const end = markers.end ?? DEFAULT_END_MARKER;
  const located = locateBlock(current, begin, end);
  if (located.kind === 'malformed') return { ok: false, reason: located.reason };
  const block = entries.length === 0 ? undefined : [begin, ...entries.map((entry) => `/${entry}`), end].join('\n');
  if (located.kind === 'absent') {
    if (block === undefined) return { ok: true, text: current };
    if (current.trim() === '') return { ok: true, text: `${block}\n` };
    return { ok: true, text: `${dropTrailingBlankLines(current)}\n\n${block}\n` };
  }
  const before = current.slice(0, located.start);
  const after = current.slice(located.stop);
  if (block !== undefined) return { ok: true, text: `${before}${block}${after}` };
  const head = dropTrailingBlankLines(before);
  const kept = head === '' ? after.replace(/^\n/, '') : `${head}${after}`;
  return { ok: true, text: kept.trim() === '' ? '' : kept };
}

export interface IgnoreChange {
  readonly file: string;
  readonly state: 'missing' | 'stale';
  /** The whole new file; empty means the file held nothing but the block and should be deleted. */
  readonly text: string;
}

export interface IgnoreFault {
  readonly file: string;
  readonly reason: string;
}

export interface IgnorePlan {
  readonly changes: readonly IgnoreChange[];
  readonly faults: readonly IgnoreFault[];
}

/** Plan `.gitignore` updates across every owning project and every directory currently holding a `.gitignore`. */
export function planGeneratedIgnores(
  owned: ReadonlyMap<string, readonly string[]>,
  current: ReadonlyMap<string, string>,
  markers: GeneratedOutputsMarkers = {},
): IgnorePlan {
  const begin = markers.begin ?? DEFAULT_BEGIN_MARKER;
  const end = markers.end ?? DEFAULT_END_MARKER;
  const changes: IgnoreChange[] = [];
  const faults: IgnoreFault[] = [];
  for (const owner of [...new Set([...owned.keys(), ...current.keys()])].sort()) {
    const file = join(owner, '.gitignore');
    const text = current.get(owner) ?? '';
    const rendered = renderGeneratedIgnore(text, owned.get(owner) ?? [], markers);
    if (!rendered.ok) {
      faults.push({ file, reason: rendered.reason });
      continue;
    }
    if (rendered.text === text) continue;
    changes.push({
      file,
      state: locateBlock(text, begin, end).kind === 'absent' ? 'missing' : 'stale',
      text: rendered.text,
    });
  }
  return { changes, faults };
}

/** Every directory whose `.gitignore` git can see (tracked or untracked/not-ignored). */
export function gitignoreDirs(root: string): string[] {
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a local git file listing with no remote access
  const stdout = execFileSync('git', ['ls-files', '--cached', '--others', '--exclude-standard'], {
    cwd: root,
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
  });
  return stdout
    .split('\n')
    .filter((path) => basename(path) === '.gitignore')
    .map((path) => dirname(path));
}

/** Declared generated outputs that git currently tracks. */
export function trackedGeneratedOutputs(root: string, outputs: readonly string[]): string[] {
  if (outputs.length === 0) return [];
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a local git index query with no remote access
  const stdout = execFileSync('git', ['ls-files', '--', ...outputs], {
    cwd: root,
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
  });
  return stdout.split('\n').filter((path) => path !== '');
}

export interface GeneratedOutputsAudit {
  readonly outputs: readonly string[];
  readonly plan: IgnorePlan;
  readonly tracked: readonly string[];
}

/** Compute the generated-outputs ignore plan and tracked-file audit against a resolved `ProjectGraph`. */
export function auditGeneratedOutputs(
  root: string,
  graph: ProjectGraph,
  config: GeneratedOutputsConfig,
): GeneratedOutputsAudit {
  const byRoot = new Map(Object.values(graph.nodes).map((node) => [node.data.root, node.data.targets] as const));
  const outputs = buildProducts(
    [
      ...new Set(
        Object.entries(config.generators).flatMap(([projectRoot, targets]) =>
          declaredGeneratorOutputs(projectRoot, byRoot.get(projectRoot), targets),
        ),
      ),
    ],
    config.trackedStores,
  ).sort();
  const owned = ownedIgnoreEntries(outputs, projectRoots(graph));
  const dirs = [...new Set(['.', ...owned.keys(), ...gitignoreDirs(root)])];
  const current = new Map(
    dirs.map((dir): [string, string] => {
      const path = join(root, dir, '.gitignore');
      return [dir, existsSync(path) ? readFileSync(path, 'utf8') : ''];
    }),
  );
  return {
    outputs,
    plan: planGeneratedIgnores(owned, current, config.markers),
    tracked: trackedGeneratedOutputs(root, outputs),
  };
}

/** Apply an `IgnorePlan`'s file writes and deletions on disk. */
export function applyGeneratedIgnorePlan(root: string, plan: IgnorePlan): void {
  for (const change of plan.changes) {
    if (change.text === '') rmSync(join(root, change.file));
    else writeFileSync(join(root, change.file), change.text);
  }
}
