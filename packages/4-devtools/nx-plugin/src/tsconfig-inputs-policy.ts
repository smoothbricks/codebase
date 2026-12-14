import { dirname, relative, resolve } from 'node:path';
import type { NxJsonConfiguration, ProjectGraph, TargetConfiguration } from 'nx/src/devkit-exports.js';
import ts from 'typescript';
import { isEslintFileSet } from './eslint-file-set.js';
import { COMPILER_PROJECT } from './tsconfig-sources.js';
import { loadWorkspaceNx } from './workspace-index.js';

/** One tsconfig a cached task loads, with the files TypeScript resolves it to, workspace-relative. */
export interface CompileRead {
  readonly project: string;
  readonly target: string;
  readonly config: string;
  readonly files: readonly string[];
}

/** A task's hashed files and hashed dependency outputs, workspace-relative, as Nx's hash planner resolves them. */
export interface PlannedTaskInputs {
  readonly files: ReadonlySet<string>;
  readonly depOutputs: ReadonlySet<string>;
}

const NAMED = 5;
const BUN_LINT_COMMAND =
  /\bbun lint\b|\$\{SMOO_LINT_BUN\b[^}]*\}"? lint\b|\bsmoo lint\b|cli\/src\/lint\/cli-entry\.ts\b/;

function listed(files: readonly string[]): string {
  const named = files.slice(0, NAMED).join(', ');
  return files.length > NAMED ? `${named} and ${files.length - NAMED} more` : named;
}

/**
 * Pure audit comparing each cached compile target's tsconfig declaration and resolved files against Nx's hash plan.
 */
export function tsconfigInputFaults(
  reads: readonly CompileRead[],
  inputs: ReadonlyMap<string, PlannedTaskInputs>,
  indexed: (file: string) => boolean,
): string[] {
  const faults: string[] = [];
  for (const { project, target, config, files } of reads) {
    const task = `${project}:${target}`;
    const keyed = inputs.get(task);
    if (keyed === undefined) throw new Error(`no hash plan for ${task}`);
    if (!keyed.files.has(config)) {
      faults.push(
        `${task}: the declaration ${config} is absent from its inputs, so changing the test/source program can ` +
          'replay the verdict for the previous file set. Key the target on the tsconfig it loads.',
      );
    }
    const uncovered = files.filter((file) => !keyed.files.has(file) && !keyed.depOutputs.has(file));
    const missed = uncovered.filter(indexed);
    const generated = uncovered.filter((file) => !indexed(file));
    if (missed.length > 0) {
      faults.push(
        `${task}: ${config} includes ${missed.length} file(s) its inputs do not name (${listed(missed)}), so an edit ` +
          'to one replays the verdict from before it. Key the target on `tsconfigSources`, or name the files in the ' +
          'inputs it declares.',
      );
    }
    if (generated.length > 0) {
      faults.push(
        `${task}: ${config} includes ${generated.length} generated file(s) (${listed(generated)}) that no task it ` +
          'depends on directly outputs into its key, so a regenerated file replays the verdict from before it. Add ' +
          "the task that writes them to its dependsOn; `tsconfigReach` hashes its direct dependencies' outputs.",
      );
    }
  }
  return faults;
}

function commandsOf(target: TargetConfiguration): string[] {
  const { command, commands } = target.options ?? {};
  if (typeof command === 'string') return [command];
  if (!Array.isArray(commands)) return [];
  return commands.flatMap((entry: unknown) =>
    typeof entry === 'string'
      ? [entry]
      : typeof entry === 'object' && entry !== null && 'command' in entry && typeof entry.command === 'string'
        ? [entry.command]
        : [],
  );
}

/** Every tsconfig, absolute, loaded by a cached target's compiler command or `tsConfig` option. */
export function tsconfigsLoaded(root: string, projectRoot: string, target: TargetConfiguration): string[] {
  if (target.cache !== true || target.continuous === true) return [];
  const options = target.options ?? {};
  const cwd = resolve(
    root,
    typeof options.cwd === 'string'
      ? options.cwd.replaceAll('{projectRoot}', projectRoot).replaceAll('{workspaceRoot}', '.')
      : '.',
  );
  const commands = commandsOf(target);
  const configs = commands.flatMap((command) =>
    [...command.matchAll(COMPILER_PROJECT)].flatMap(([, config]) =>
      config === undefined ? [] : [resolve(cwd, config)],
    ),
  );
  if (typeof options.tsConfig === 'string') configs.push(resolve(cwd, options.tsConfig));
  return [...new Set(configs)];
}

/** Resolve all input files of the tsconfig at `path` using TypeScript's own config parser. */
export function tsconfigFiles(path: string): string[] {
  const refused: string[] = [];
  const parsed = ts.getParsedCommandLineOfConfigFile(
    path,
    {},
    {
      ...ts.sys,
      onUnRecoverableConfigFileDiagnostic: (diagnostic) =>
        refused.push(ts.flattenDiagnosticMessageText(diagnostic.messageText, '\n')),
    },
  );
  if (parsed === undefined || refused.length > 0) throw new Error(`${path}: ${refused.join('; ')}`);
  const errors = parsed.errors.filter(({ code }) => code !== 18003);
  if (errors.length > 0) {
    throw new Error(
      `${path}: ${errors.map((error) => ts.flattenDiagnosticMessageText(error.messageText, '\n')).join('; ')}`,
    );
  }
  return parsed.fileNames;
}

/** Optional callback resolving additional tsconfig program paths for a lint target's files (e.g. ESLint flat config). */
export type LintProgramResolver = (
  root: string,
  files: readonly string[],
  selects: (config: string, file: string) => boolean,
) => Promise<readonly string[]>;

/** Collect every cached compiler and lint tsconfig read across `graph`. */
export async function workspaceCompileReads(
  graph: ProjectGraph,
  root: string,
  resolveLintPrograms?: LintProgramResolver,
): Promise<CompileRead[]> {
  const reads: CompileRead[] = [];
  const parsed = new Map<string, { readonly files: readonly string[]; readonly selected: ReadonlySet<string> }>();
  const sourcesOf = (config: string) => {
    const cached = parsed.get(config);
    if (cached !== undefined) return cached;
    const files = tsconfigFiles(config);
    const sources = { files: files.map((file) => relative(root, file)), selected: new Set(files) };
    parsed.set(config, sources);
    return sources;
  };
  const selects = (config: string, file: string): boolean => sourcesOf(config).selected.has(file);

  for (const node of Object.values(graph.nodes)) {
    for (const [name, target] of Object.entries(node.data.targets ?? {})) {
      const configs = new Set(tsconfigsLoaded(root, node.data.root, target));
      const declarations = new Set<string>();
      if (target.cache === true && target.continuous !== true) {
        const commands = commandsOf(target);
        if (commands.some((command) => BUN_LINT_COMMAND.test(command) || /\beslint\b/.test(command))) {
          const selection: unknown = target.metadata?.eslintFileSet;
          if (isEslintFileSet(selection) && commands.includes(selection.command)) {
            const files = selection.files.map((source) => resolve(root, source));
            if (BUN_LINT_COMMAND.test(selection.command)) {
              for (const file of files) {
                const nearest = ts.findConfigFile(dirname(file), ts.sys.fileExists);
                if (nearest !== undefined) declarations.add(nearest);
              }
            }
            if (resolveLintPrograms !== undefined) {
              for (const program of await resolveLintPrograms(root, files, selects)) {
                configs.add(program);
              }
            }
          }
        }
      }
      for (const config of configs) {
        reads.push({
          project: node.name,
          target: name,
          config: relative(root, config),
          files: sourcesOf(config).files,
        });
      }
      for (const config of declarations) {
        if (!configs.has(config)) {
          reads.push({ project: node.name, target: name, config: relative(root, config), files: [] });
        }
      }
    }
  }
  return reads;
}

/** Resolve each task's hashed files and dependency outputs via Nx's `HashPlanner` and `HashPlanInspector`. */
export async function plannedTaskInputs(
  graph: ProjectGraph,
  root: string,
  tasks: readonly { readonly project: string; readonly target: string }[],
  nxJson?: NxJsonConfiguration,
): Promise<{ inputs: Map<string, PlannedTaskInputs>; indexed: ReadonlySet<string> }> {
  const resolvedNxJson = nxJson ?? loadWorkspaceNx(root, 'nx/src/config/nx-json').readNxJson(root);
  const { createTaskGraph } = loadWorkspaceNx(root, 'nx/src/tasks-runner/create-task-graph');
  const { transformProjectGraphForRust } = loadWorkspaceNx(root, 'nx/src/native/transform-objects');
  const { createProjectRootMappings } = loadWorkspaceNx(root, 'nx/src/project-graph/utils/find-project-for-path');
  const projects = new Set(tasks.map(({ project }) => project));
  const targets = new Set(tasks.map(({ target }) => target));
  const taskGraph = createTaskGraph(graph, {}, [...projects], [...targets], undefined, {});
  const { HashPlanInspector, HashPlanner } = loadWorkspaceNx(root, 'nx/src/native');
  const { getNxWorkspaceFilesFromContext } = loadWorkspaceNx(root, 'nx/src/utils/workspace-context');
  const planner = new HashPlanner(resolvedNxJson, transformProjectGraphForRust(graph));
  const files = await getNxWorkspaceFilesFromContext(
    root,
    Object.fromEntries(createProjectRootMappings(graph.nodes).entries()),
    false,
  );
  if (files.externalReferences === undefined) throw new Error('Nx returned no workspace file index');
  const inspector = new HashPlanInspector(
    files.externalReferences.allWorkspaceFiles,
    files.externalReferences.projectFiles,
    root,
  );
  const planned = inspector.inspectInputs(planner.getPlansReference(Object.keys(taskGraph.tasks), taskGraph));
  const inputs = new Map<string, PlannedTaskInputs>();
  for (const { project, target } of tasks) {
    const task = `${project}:${target}`;
    const hashed = planned[task];
    if (hashed === undefined) throw new Error(`Nx planned no hash for ${task}`);
    inputs.set(task, { files: new Set(hashed.files), depOutputs: new Set(hashed.depOutputs) });
  }
  const indexed = new Set([
    ...files.globalFiles.map(({ file }) => file),
    ...Object.values(files.projectFileMap).flatMap((owned) => owned.map(({ file }) => file)),
  ]);
  return { inputs, indexed };
}
