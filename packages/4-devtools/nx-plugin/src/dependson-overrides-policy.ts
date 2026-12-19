import { readFileSync } from 'node:fs';
import { basename, dirname, join } from 'node:path';
import type { CreateNodesContextV2, CreateNodesV2, TargetConfiguration } from 'nx/src/devkit-exports.js';
import {
  isCompatibleTarget,
  mergeTargetConfigurations,
} from 'nx/src/project-graph/utils/project-configuration/target-merging.js';
import typia from 'typia';
import { createNodesV2 } from './index.js';

/** Nx's spelling for "expand the inferred list at this position". */
const SPREAD = '...';

const INFERRED_TS_TARGETS = new Set(['tsc-js', 'typecheck', 'typecheck-tests']);

interface PolicyCommandEntry {
  readonly command: string;
}

export interface PolicyTargetOptions {
  readonly command?: string;
  readonly commands?: readonly (string | PolicyCommandEntry)[];
  readonly tsConfig?: string;
  readonly cwd?: string;
  readonly env?: Readonly<Record<string, string>>;
  readonly executableOutputs?: readonly string[];
}

export interface PolicyTargetConfiguration extends TargetConfiguration<PolicyTargetOptions> {
  readonly '//'?: string;
}

interface DependsOnObjectShape {
  readonly target?: string;
  readonly dependencies?: boolean;
  readonly projects?: string | readonly string[];
}

interface TargetDefaultEntryShape {
  readonly dependsOn?: readonly (string | DependsOnObjectShape)[];
}

interface NxJsonShape {
  readonly targetDefaults?: Readonly<Record<string, TargetDefaultEntryShape | readonly TargetDefaultEntryShape[]>>;
}

interface ManifestTargetsShape {
  readonly targets?: Readonly<Record<string, PolicyTargetConfiguration>>;
  readonly nx?: {
    readonly targets?: Readonly<Record<string, PolicyTargetConfiguration>>;
  };
}

const isDependsOnObject = typia.createIs<DependsOnObjectShape>();
const isNxJsonShape = typia.createIs<NxJsonShape>();
const isManifestTargetsShape = typia.createIs<ManifestTargetsShape>();
const isPolicyTargetOptions = typia.createIs<PolicyTargetOptions>();

/** Why a declared `dependsOn` or TS target override is not an honest replacement for the inferred one. */
export type DependsOnFault =
  | { readonly kind: 'restates' }
  | { readonly kind: 'redundant-target' }
  | {
      readonly kind: 'drops';
      readonly edges: readonly string[];
      /** Nx discarded the whole inferred target, so `"..."` cannot help here. */
      readonly incompatible: boolean;
    };

/** A package-local target whose merge with the inferred one loses an edge, restates a copy, or duplicates an inferred TS target. */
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
const REDUNDANT_TARGET: DependsOnFault = { kind: 'redundant-target' };

/**
 * Comparable spelling for the shapes Nx accepts in `dependsOn`: bare target, `project:target`, and the object form.
 */
export function dependencyKey(dependency: unknown): string {
  if (typeof dependency === 'string') return dependency;
  if (!isDependsOnObject(dependency)) return JSON.stringify(dependency);
  const name = typeof dependency.target === 'string' ? dependency.target : JSON.stringify(dependency);
  if (dependency.dependencies === true) return `^${name}`;
  const named: string[] = [];
  if (typeof dependency.projects === 'string') {
    named.push(dependency.projects);
  } else if (Array.isArray(dependency.projects)) {
    for (const project of dependency.projects) {
      if (typeof project === 'string') named.push(project);
    }
  }
  return named.length > 0 ? `${named.join(',')}:${name}` : name;
}

function scheduled(dependsOn: PolicyTargetConfiguration['dependsOn']): string[] {
  return (dependsOn ?? []).map(dependencyKey).filter((edge) => edge !== SPREAD);
}

function mergedDependencies(declared: PolicyTargetConfiguration, inferred: PolicyTargetConfiguration): string[] {
  return scheduled(mergeTargetConfigurations(declared, inferred).dependsOn);
}

function isTestTarget(targetName: string): boolean {
  return (
    targetName === 'test' ||
    targetName.startsWith('test-') ||
    targetName.startsWith('test:') ||
    targetName === 'napi-test'
  );
}

/**
 * Returns true when a dropped inferred edge is a superseded blanket `^build` (or the paired `build` edge of a
 * blanket `['^build', 'build']` test prerequisite) that packages are never forced to retain.
 */
export function isSupersededBlanketBuildEdge(
  edge: string,
  targetName: string,
  inferredEdges: readonly string[],
  declared: PolicyTargetConfiguration,
): boolean {
  if (declared.dependsOn === undefined) return false;
  if (edge === '^build') return true;
  if (edge === 'build' && isTestTarget(targetName) && inferredEdges.includes('^build')) {
    return true;
  }
  return false;
}

function extractOptions(target: PolicyTargetConfiguration): PolicyTargetOptions | undefined {
  return isPolicyTargetOptions(target.options) ? target.options : undefined;
}

function extractCommandString(target: PolicyTargetConfiguration): string | null {
  const options = extractOptions(target);
  if (options === undefined) return null;
  if (typeof options.command === 'string') return options.command.trim();
  if (Array.isArray(options.commands) && options.commands.length === 1) {
    const first = options.commands[0];
    if (typeof first === 'string') return first.trim();
    if (first !== undefined) return first.command.trim();
  }
  return null;
}

function extractTsconfigName(target: PolicyTargetConfiguration): string | null {
  const options = extractOptions(target);
  if (options !== undefined && typeof options.tsConfig === 'string') return options.tsConfig;
  const cmd = extractCommandString(target);
  if (cmd !== null) {
    const match = /-p\s+([^\s'"]+\.json)/u.exec(cmd) ?? /--project\s+([^\s'"]+\.json)/u.exec(cmd);
    if (match?.[1] !== undefined) return match[1];
  }
  for (const input of target.inputs ?? []) {
    if (typeof input === 'string' && /tsconfig\.(lib|build|test)\.json$/u.test(input)) {
      const m = /(tsconfig\.(?:lib|build|test)\.json)$/u.exec(input);
      if (m?.[1] !== undefined) return m[1];
    }
  }
  return null;
}

function isStandardTsCommand(targetName: string, command: string, expectedTsconfig: string | null): boolean {
  const usesTsCompiler = /(?:^|[\s/])(?:t?tsc)\b/u.test(command) || command.includes('SMOO_TYPECHECK_TSC');
  if (!usesTsCompiler) return false;
  const hasNoEmit = /(?:^|\s)--noEmit(?:\s|$)/u.test(command);
  if (targetName === 'tsc-js' && hasNoEmit) return false;
  if ((targetName === 'typecheck' || targetName === 'typecheck-tests') && !hasNoEmit) return false;
  const match = /-p\s+([^\s'"]+\.json)/u.exec(command) ?? /--project\s+([^\s'"]+\.json)/u.exec(command);
  const declaredTsconfig = match?.[1] ?? null;
  if (expectedTsconfig !== null && declaredTsconfig !== null && declaredTsconfig !== expectedTsconfig) {
    return false;
  }
  return true;
}

function hasCustomFieldsForRedundancy(declared: PolicyTargetConfiguration): boolean {
  if (declared.configurations !== undefined && Object.keys(declared.configurations)[0] !== undefined) return true;
  if (declared.inputs !== undefined && declared.inputs[0] !== undefined) return true;
  const declOpts = extractOptions(declared);
  return declOpts !== undefined && declOpts.env !== undefined;
}

/**
 * Recognizes an explicit `tsc-js`, `typecheck`, or `typecheck-tests` declaration in `package.json` / `project.json`
 * that cleanly duplicates the target already inferred by `@smoothbricks/nx-plugin`.
 */
export function isRedundantInferredTsTarget(
  targetName: string,
  declared: PolicyTargetConfiguration,
  inferred: PolicyTargetConfiguration,
): boolean {
  if (!INFERRED_TS_TARGETS.has(targetName)) return false;
  if (hasCustomFieldsForRedundancy(declared)) return false;

  const inferredEdges = new Set(scheduled(inferred.dependsOn));
  const declaredEdges = scheduled(declared.dependsOn);
  const addsExtraEdge = declaredEdges.some((edge) => edge !== '^build' && !inferredEdges.has(edge));
  if (addsExtraEdge) return false;

  const declOpts = extractOptions(declared);
  if (declared.executor === undefined && declOpts?.command === undefined && declOpts?.commands === undefined) {
    return true;
  }
  if (declared.executor === 'nx:noop' && inferred.executor === 'nx:noop') {
    return true;
  }
  const expectedTsconfig = extractTsconfigName(inferred);
  if (declared.executor === '@smoothbricks/nx-plugin:typescript-emit') {
    const declaredTsconfig = typeof declOpts?.tsConfig === 'string' ? declOpts.tsConfig : 'tsconfig.lib.json';
    return expectedTsconfig === null || declaredTsconfig === expectedTsconfig;
  }
  if (declared.executor === undefined || declared.executor === 'nx:run-commands') {
    const cmd = extractCommandString(declared);
    if (cmd !== null && isStandardTsCommand(targetName, cmd, expectedTsconfig)) {
      return true;
    }
  }
  return false;
}

function judge(
  targetName: string,
  declared: PolicyTargetConfiguration,
  inferred: PolicyTargetConfiguration,
  inferredEdges: readonly string[],
  why: string,
): DependsOnFault | null {
  if (isRedundantInferredTsTarget(targetName, declared, inferred)) {
    return REDUNDANT_TARGET;
  }
  const kept = new Set(mergedDependencies(declared, inferred));
  const dropped = inferredEdges.filter(
    (edge) => !kept.has(edge) && !isSupersededBlanketBuildEdge(edge, targetName, inferredEdges, declared),
  );
  const compatible = isCompatibleTarget(inferred, declared);
  if (dropped.length === 0) {
    const own = declared.dependsOn;
    if (own === undefined || own.includes(SPREAD) || !compatible) return null;
    const droppedBlanket = inferredEdges.some((edge) => !kept.has(edge));
    return droppedBlanket ? null : RESTATES;
  }
  const unstated = dropped.filter((edge) => !why.includes(edge));
  return unstated.length === 0 ? null : { kind: 'drops', edges: unstated, incompatible: !compatible };
}

interface InferredTargetsResult {
  readonly byRoot: Map<string, Record<string, PolicyTargetConfiguration>>;
  readonly projectJsonTargets: Set<string>;
}

async function inferTargets(
  workspaceRoot: string,
  manifestPaths: readonly string[],
  extraPlugins: NonNullable<DependsOnOverrideOptions['extraPlugins']>,
): Promise<InferredTargetsResult> {
  const context: CreateNodesContextV2 = { workspaceRoot, nxJsonConfiguration: {} };
  const packageJsonPaths = manifestPaths.filter((path) => basename(path) === 'package.json');
  const byRoot = new Map<string, Record<string, PolicyTargetConfiguration>>();
  for (const [, result] of await createNodesV2[1](packageJsonPaths, undefined, context)) {
    for (const [root, project] of Object.entries(result.projects ?? {})) {
      byRoot.set(root, { ...(project.targets as Record<string, PolicyTargetConfiguration> | undefined) });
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
        const projTargets = project.targets as Record<string, PolicyTargetConfiguration> | undefined;
        for (const [name, target] of Object.entries(projTargets ?? {})) {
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

function declaredTargets(workspaceRoot: string, file: string): ReadonlyMap<string, PolicyTargetConfiguration> {
  const parsed: unknown = JSON.parse(readFileSync(join(workspaceRoot, file), 'utf8'));
  const declared = new Map<string, PolicyTargetConfiguration>();
  if (!isManifestTargetsShape(parsed)) return declared;
  const targets = basename(file) === 'project.json' ? parsed.targets : parsed.nx?.targets;
  if (targets === undefined) return declared;
  for (const [name, target] of Object.entries(targets)) {
    declared.set(name, target);
  }
  return declared;
}

/** Target names whose `nx.json` `targetDefaults` (object or Nx 24 list form) carries a `dependsOn`. */
export function targetDefaultsWithDependsOn(workspaceRoot: string, allowed: ReadonlySet<string> = new Set()): string[] {
  const parsed: unknown = JSON.parse(readFileSync(join(workspaceRoot, 'nx.json'), 'utf8'));
  if (!isNxJsonShape(parsed) || parsed.targetDefaults === undefined) return [];
  const found: string[] = [];
  for (const [name, entry] of Object.entries(parsed.targetDefaults)) {
    if (allowed.has(name)) continue;
    const entries = Array.isArray(entry) ? entry : [entry];
    if (entries.some((item) => item.dependsOn !== undefined)) {
      found.push(name);
    }
  }
  return found;
}

/**
 * Audit every manifest in `manifestPaths` and `nx.json` for dropped or restated inferred `dependsOn` edges
 * and redundant explicit `tsc-js` / `typecheck` / `typecheck-tests` declarations.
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
      if (inferred === undefined) continue;
      const inferredEdges = scheduled(inferred.dependsOn);
      if (inferredEdges.length === 0 && !isRedundantInferredTsTarget(target, declared, inferred)) continue;
      const why = typeof declared['//'] === 'string' ? declared['//'] : '';
      const fault = judge(target, declared, inferred, inferredEdges, why);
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
  if (fault.kind === 'redundant-target') {
    const targetWhere = `${file}: ${basename(file) === 'project.json' ? '' : 'nx.'}targets.${target}`;
    return (
      `${targetWhere} duplicates the ${target} target already inferred by @smoothbricks/nx-plugin\n` +
      `    delete the redundant declaration; the plugin infers it from the package's tsconfig automatically.`
    );
  }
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
  'Every entry below loses an inferred edge, duplicates an inferred TS target, or is a copy that will lose the next one:';
