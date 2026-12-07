import { readFileSync } from 'node:fs';
import { basename, dirname, join } from 'node:path';
import type { CreateNodesContextV2, CreateNodesV2, TargetConfiguration } from 'nx/src/devkit-exports.js';
import {
  isCompatibleTarget,
  mergeTargetConfigurations,
} from 'nx/src/project-graph/utils/project-configuration/target-merging.js';
import { createNodesV2 } from './index.js';
import { isRecord } from './type-guards.js';

/** Nx's spelling for "expand the inferred list at this position". */
const SPREAD = '...';

/** Why a declared `dependsOn` is not an honest replacement for the inferred one. */
export type DependsOnFault =
  | { readonly kind: 'restates' }
  | {
      readonly kind: 'drops';
      readonly edges: readonly string[];
      /** Nx discarded the whole inferred target, so `"..."` cannot help here. */
      readonly incompatible: boolean;
    };

/** A package-local target whose merge with the inferred one loses an edge or restates a copy. */
export interface OverrideViolation {
  readonly kind: 'override';
  /** Workspace-relative package.json or project.json path. */
  readonly file: string;
  readonly target: string;
  /** The list inference computed, in inferred order. */
  readonly inferred: readonly string[];
  /** What Nx's merge actually leaves behind. */
  readonly merged: readonly string[];
  readonly fault: DependsOnFault;
}

/** A `dependsOn` declared in `nx.json` `targetDefaults`, which replaces inferred edges across all matching projects. */
export interface TargetDefaultViolation {
  readonly kind: 'target-default';
  readonly target: string;
}

export type DependsOnViolation = OverrideViolation | TargetDefaultViolation;

export interface DependsOnOverrideOptions {
  /** Additional Nx `CreateNodesV2` plugins to merge in order after `@smoothbricks/nx-plugin`. */
  readonly extraPlugins?: readonly {
    readonly plugin: CreateNodesV2;
    /** Optional filter over `manifestPaths`; defaults to `package.json` files. */
    readonly matchFile?: (path: string) => boolean;
    /** Whether targets produced by this plugin are also judged when declared in `project.json`. */
    readonly judgeProjectJson?: boolean;
  }[];
  /** Target-default keys in `nx.json` explicitly permitted to carry `dependsOn` (e.g. serial-group overrides). */
  readonly allowedTargetDefaults?: ReadonlySet<string>;
}

const RESTATES: DependsOnFault = { kind: 'restates' };

function property(value: unknown, key: string): unknown {
  return isRecord(value) && key in value ? value[key] : undefined;
}

/**
 * Comparable spelling for the shapes Nx accepts in `dependsOn`: bare target, `project:target`, and the object form.
 */
export function dependencyKey(dependency: unknown): string {
  if (typeof dependency === 'string') return dependency;
  const target = property(dependency, 'target');
  const name = typeof target === 'string' ? target : JSON.stringify(dependency);
  if (property(dependency, 'dependencies') === true) return `^${name}`;
  const projects = property(dependency, 'projects');
  const named =
    typeof projects === 'string'
      ? [projects]
      : Array.isArray(projects)
        ? projects.filter((project): project is string => typeof project === 'string')
        : [];
  return named.length > 0 ? `${named.join(',')}:${name}` : name;
}

function scheduled(dependsOn: TargetConfiguration['dependsOn']): string[] {
  return (dependsOn ?? []).map(dependencyKey).filter((edge) => edge !== SPREAD);
}

function mergedDependencies(declared: TargetConfiguration, inferred: TargetConfiguration): string[] {
  return scheduled(mergeTargetConfigurations(declared, inferred).dependsOn);
}

function judge(
  declared: TargetConfiguration,
  inferred: TargetConfiguration,
  inferredEdges: readonly string[],
  why: string,
): DependsOnFault | null {
  const kept = new Set(mergedDependencies(declared, inferred));
  const dropped = inferredEdges.filter((edge) => !kept.has(edge));
  const compatible = isCompatibleTarget(inferred, declared);
  if (dropped.length === 0) {
    const own = declared.dependsOn;
    return own === undefined || own.includes(SPREAD) || !compatible ? null : RESTATES;
  }
  const unstated = dropped.filter((edge) => !why.includes(edge));
  return unstated.length === 0 ? null : { kind: 'drops', edges: unstated, incompatible: !compatible };
}

async function inferTargets(
  workspaceRoot: string,
  manifestPaths: readonly string[],
  extraPlugins: NonNullable<DependsOnOverrideOptions['extraPlugins']>,
): Promise<{ byRoot: Map<string, Record<string, TargetConfiguration>>; projectJsonTargets: Set<string> }> {
  const context: CreateNodesContextV2 = { workspaceRoot, nxJsonConfiguration: {} };
  const packageJsonPaths = manifestPaths.filter((path) => basename(path) === 'package.json');
  const byRoot = new Map<string, Record<string, TargetConfiguration>>();
  for (const [, result] of await createNodesV2[1](packageJsonPaths, undefined, context)) {
    for (const [root, project] of Object.entries(result.projects ?? {})) {
      byRoot.set(root, { ...project.targets });
    }
  }
  const projectJsonTargets = new Set<string>();
  for (const extra of extraPlugins) {
    const files = extra.matchFile
      ? manifestPaths.filter(extra.matchFile)
      : extra.judgeProjectJson
        ? manifestPaths
        : packageJsonPaths;
    for (const [, result] of await extra.plugin[1](files, undefined, context)) {
      for (const [root, project] of Object.entries(result.projects ?? {})) {
        const targets = byRoot.get(root) ?? {};
        for (const [name, target] of Object.entries(project.targets ?? {})) {
          const base = targets[name];
          targets[name] = base === undefined ? target : mergeTargetConfigurations(target, base);
          if (extra.judgeProjectJson) projectJsonTargets.add(name);
        }
        byRoot.set(root, targets);
      }
    }
  }
  return { byRoot, projectJsonTargets };
}

function declaredTargets(workspaceRoot: string, file: string): ReadonlyMap<string, TargetConfiguration> {
  const parsed: unknown = JSON.parse(readFileSync(join(workspaceRoot, file), 'utf8'));
  const targets =
    basename(file) === 'project.json' ? property(parsed, 'targets') : property(property(parsed, 'nx'), 'targets');
  const declared = new Map<string, TargetConfiguration>();
  if (!isRecord(targets)) return declared;
  for (const [name, target] of Object.entries(targets)) {
    if (isRecord(target)) declared.set(name, target);
  }
  return declared;
}

/** Target names whose `nx.json` `targetDefaults` (object or Nx 24 list form) carries a `dependsOn`. */
export function targetDefaultsWithDependsOn(workspaceRoot: string, allowed: ReadonlySet<string> = new Set()): string[] {
  const parsed: unknown = JSON.parse(readFileSync(join(workspaceRoot, 'nx.json'), 'utf8'));
  const defaults = property(parsed, 'targetDefaults');
  if (!isRecord(defaults)) return [];
  const found: string[] = [];
  for (const [name, entry] of Object.entries(defaults)) {
    if (allowed.has(name)) continue;
    const entries = Array.isArray(entry) ? entry : [entry];
    if (entries.some((item) => property(item, 'dependsOn') !== undefined)) {
      found.push(name);
    }
  }
  return found;
}

/**
 * Audit every manifest in `manifestPaths` and `nx.json` for dropped or restated inferred `dependsOn` edges.
 */
export async function findDependsOnOverrideViolations(
  workspaceRoot: string,
  manifestPaths: readonly string[],
  options: DependsOnOverrideOptions = {},
): Promise<DependsOnViolation[]> {
  const { byRoot, projectJsonTargets } = await inferTargets(workspaceRoot, manifestPaths, options.extraPlugins ?? []);
  const violations: DependsOnViolation[] = targetDefaultsWithDependsOn(
    workspaceRoot,
    options.allowedTargetDefaults,
  ).map((target) => ({ kind: 'target-default', target }));
  for (const file of manifestPaths) {
    const projectInferred = byRoot.get(dirname(file));
    if (projectInferred === undefined) continue;
    const judged = basename(file) === 'project.json' ? projectJsonTargets : undefined;
    for (const [target, declared] of declaredTargets(workspaceRoot, file)) {
      if (judged !== undefined && !judged.has(target)) continue;
      const inferred = projectInferred[target];
      const inferredEdges = scheduled(inferred?.dependsOn);
      if (inferred === undefined || inferredEdges.length === 0) continue;
      const why = property(declared, '//');
      const fault = judge(declared, inferred, inferredEdges, typeof why === 'string' ? why : '');
      if (fault !== null) {
        violations.push({
          kind: 'override',
          file,
          target,
          inferred: inferredEdges,
          merged: mergedDependencies(declared, inferred),
          fault,
        });
      }
    }
  }
  return violations;
}

export function formatDependsOnViolation(violation: DependsOnViolation): string {
  if (violation.kind === 'target-default') {
    return (
      `nx.json: targetDefaults.${violation.target}.dependsOn replaces the inferred list on every project\n` +
      `    that has a ${violation.target} target, and there is no "..." or "//" at this layer to keep or excuse an edge.\n` +
      `    delete it; put the edge in the plugin's inference, or in the packages that actually need it.`
    );
  }
  const { file, target, inferred, merged, fault } = violation;
  const where = `${file}: ${basename(file) === 'project.json' ? '' : 'nx.'}targets.${target}.dependsOn`;
  const lists = `    inference computed [${inferred.join(', ')}]\n    the merge leaves   [${merged.join(', ')}]`;
  if (fault.kind === 'restates') {
    return (
      `${where} restates the inferred list instead of spreading it\n${lists}\n` +
      `    replace the restated entries with "..."; a copy silently drops the next inferred edge.`
    );
  }
  const fix = fault.incompatible
    ? '    this target declares an executor (or nx:run-commands command) the inference did not, so Nx keeps\n' +
      '    NONE of the inferred target and "..." expands to nothing: write each edge out, or name it in "//".'
    : '    add "..." to keep them, or name each dropped edge in this target\'s "//" and say why.';
  return `${where} drops the inferred edge(s) ${fault.edges.join(', ')}\n${lists}\n${fix}`;
}

export const DEPENDS_ON_VIOLATION_HEADER =
  'Nx MERGES a package-local target over the one its plugins inferred, and the merge deletes:\n' +
  'a declared dependsOn replaces the inferred list, a declared executor discards the inferred target whole,\n' +
  'and a targetDefaults dependsOn does the first to every project at once.\n' +
  'Every entry below loses an inferred edge, or is a copy that will lose the next one:';
