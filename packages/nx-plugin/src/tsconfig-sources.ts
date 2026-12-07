import { existsSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, isAbsolute, join, relative, resolve, sep } from 'node:path';
import type { CreateNodesV2, TargetConfiguration } from 'nx/src/devkit-exports.js';
import { readJsonFile } from 'nx/src/utils/fileutils.js';
import { isRecord } from './type-guards.js';
import { loadWorkspaceNx } from './workspace-index.js';

type Input = NonNullable<TargetConfiguration['inputs']>[number];

/** Named input covering the files a project's TypeScript compile reads (`typecheck`, `tsc-js`). */
export const TSCONFIG_SOURCES_INPUT = 'tsconfigSources';
/** Named input covering files included by a project's tsconfigs beyond its own tracked files. */
export const TSCONFIG_REACH_INPUT = 'tsconfigReach';

/** A TypeScript compiler invocation naming a tsconfig via `-p` / `--project`. */
export const COMPILER_PROJECT = /\b(?:ttsc|tsc|tsgo)\b[^&|;]*?\s(?:-p|--project)\s+([^\s&|;]+)/g;

export interface TsconfigFileSpecs {
  readonly include: readonly string[];
  readonly exclude: readonly string[];
  readonly files: readonly string[];
}

export interface TsconfigSourcesPluginOptions {
  /** Additional named inputs or file inputs prepended to each project's `tsconfigSources` (e.g. `['linkedPackageSources']`). */
  readonly extraSourceInputs?: readonly Input[];
}

interface PartialSpecs {
  readonly include: readonly string[] | undefined;
  readonly exclude: readonly string[] | undefined;
  readonly files: readonly string[] | undefined;
}

function stringList(value: unknown, key: string, path: string): string[] | undefined {
  if (value === undefined) return undefined;
  if (Array.isArray(value) && value.every((entry): entry is string => typeof entry === 'string')) return value;
  throw new Error(`${path}: \`${key}\` is not a list of strings`);
}

function resolveExtends(specifier: string, directory: string, from: string): string {
  if (specifier.startsWith('.') || isAbsolute(specifier)) {
    const path = resolve(directory, specifier);
    if (existsSync(path)) return path;
    if (!path.endsWith('.json') && existsSync(`${path}.json`)) return `${path}.json`;
    throw new Error(`${from}: \`extends\` names ${specifier}, which resolves to no file`);
  }
  const require = createRequire(join(directory, 'package.json'));
  for (const candidate of [specifier, `${specifier}.json`, `${specifier}/tsconfig.json`]) {
    try {
      return require.resolve(candidate);
    } catch {
      // Try next TypeScript resolution candidate.
    }
  }
  throw new Error(`${from}: \`extends\` names ${specifier}, which no package resolves`);
}

const CONFIG_DIR = /^\$\{configDir\}/;

function absoluteSpec(spec: string, directory: string, configDir: string): string {
  return CONFIG_DIR.test(spec) ? join(configDir, spec.replace(CONFIG_DIR, '')) : resolve(directory, spec);
}

function partialSpecs(path: string, configDir: string, seen: ReadonlySet<string>): PartialSpecs {
  if (seen.has(path)) throw new Error(`${path}: \`extends\` cycles back to itself`);
  const json: unknown = readJsonFile(path);
  if (!isRecord(json)) throw new Error(`${path}: a tsconfig is a JSON object`);
  const directory = dirname(path);
  const own = (key: 'include' | 'exclude' | 'files') =>
    stringList(json[key], key, path)?.map((spec) => absoluteSpec(spec, directory, configDir));
  const extended =
    json.extends === undefined
      ? []
      : typeof json.extends === 'string'
        ? [json.extends]
        : (stringList(json.extends, 'extends', path) ?? []);
  let inherited: PartialSpecs = { include: undefined, exclude: undefined, files: undefined };
  for (const specifier of extended) {
    const base = partialSpecs(resolveExtends(specifier, directory, path), configDir, new Set([...seen, path]));
    inherited = {
      include: base.include ?? inherited.include,
      exclude: base.exclude ?? inherited.exclude,
      files: base.files ?? inherited.files,
    };
  }
  return {
    include: own('include') ?? inherited.include,
    exclude: own('exclude') ?? inherited.exclude,
    files: own('files') ?? inherited.files,
  };
}

/** Resolve a tsconfig's `include`, `exclude`, and `files` across its `extends` chain and `${configDir}` tokens. */
export function tsconfigFileSpecs(path: string): TsconfigFileSpecs {
  const configDir = dirname(path);
  const specs = partialSpecs(path, configDir, new Set());
  const files = specs.files ?? [];
  return {
    include: specs.include ?? (specs.files === undefined ? [join(configDir, '**/*')] : []),
    exclude: specs.exclude ?? [],
    files,
  };
}

function asGlob(spec: string): string {
  const last = spec.slice(spec.lastIndexOf(sep) + 1);
  return /[*?]/.test(last) || last.includes('.') ? spec : join(spec, '**/*');
}

function under(root: string, absolute: string): string | undefined {
  const path = relative(root, absolute);
  return path === '..' || path.startsWith(`..${sep}`) || isAbsolute(path) ? undefined : path.split(sep).join('/');
}

function workspacePath(absolute: string, workspaceRoot: string): string {
  const path = under(workspaceRoot, absolute);
  if (path === undefined) throw new Error(`${absolute} is outside the workspace; Nx cannot key a file there`);
  return path;
}

function fileInput(absolute: string, workspaceRoot: string, projectRoot: string): string {
  const fromProject = under(join(workspaceRoot, projectRoot), absolute);
  return fromProject === undefined
    ? `{workspaceRoot}/${workspacePath(absolute, workspaceRoot)}`
    : `{projectRoot}/${fromProject}`;
}

/** Translate one tsconfig's resolved file specs into the `tsconfigSources` named input entries. */
export function tsconfigSourceInputs(
  specs: TsconfigFileSpecs,
  workspaceRoot: string,
  projectRoot: string,
  extraSourceInputs: readonly Input[] = [],
): Input[] {
  const input = (absolute: string) => fileInput(absolute, workspaceRoot, projectRoot);
  return [
    ...extraSourceInputs,
    '{projectRoot}/package.json',
    ...specs.include.map((spec) => input(asGlob(spec))),
    ...specs.files.map(input),
    ...specs.exclude.map((spec) => `!${input(asGlob(spec))}`),
    TSCONFIG_REACH_INPUT,
  ];
}

/**
 * Translate a project's compiled tsconfigs into `tsconfigReach`: cross-project file inputs and direct dependency
 * `dependentTasksOutputFiles` globs for generated sources.
 */
export function tsconfigReachInputs(
  specs: readonly TsconfigFileSpecs[],
  workspaceRoot: string,
  projectRoot: string,
): Input[] {
  const globs = new Set<string>();
  for (const { include, files } of specs) {
    for (const spec of [...include.map(asGlob), ...files]) globs.add(spec);
  }
  const sorted = [...globs].sort();
  const elsewhere = sorted.filter((glob) => under(join(workspaceRoot, projectRoot), glob) === undefined);
  return [
    ...elsewhere.map((glob) => `{workspaceRoot}/${workspacePath(glob, workspaceRoot)}`),
    ...sorted.map((glob) => ({ dependentTasksOutputFiles: workspacePath(glob, workspaceRoot), transitive: false })),
  ];
}

/** Determine the absolute tsconfig path compiled by a project's `typecheck` target (declared or `tsconfig.lib.json`). */
export function typecheckTsconfig(
  workspaceRoot: string,
  projectRoot: string,
  packageJson: unknown,
): string | undefined {
  const declared =
    isRecord(packageJson) && isRecord(packageJson.nx) && isRecord(packageJson.nx.targets)
      ? packageJson.nx.targets.typecheck
      : undefined;
  const options = isRecord(declared) && isRecord(declared.options) ? declared.options : {};
  if (typeof options.command !== 'string') {
    const inferred = join(workspaceRoot, projectRoot, 'tsconfig.lib.json');
    return existsSync(inferred) ? inferred : undefined;
  }
  const configs = [...options.command.matchAll(COMPILER_PROJECT)].map((match) => match[1]);
  const [config] = configs;
  if (configs.length !== 1 || config === undefined) return undefined;
  const cwd = typeof options.cwd === 'string' ? options.cwd.replaceAll('{projectRoot}', projectRoot) : '.';
  return resolve(workspaceRoot, cwd.replaceAll('{workspaceRoot}', '.'), config);
}

const COMPILED_TSCONFIGS = ['tsconfig.json', 'tsconfig.lib.json', 'tsconfig.test.json'] as const;

/** Derive `tsconfigSources` and `tsconfigReach` named inputs for one workspace project. */
export function projectTsconfigNamedInputs(
  workspaceRoot: string,
  projectRoot: string,
  packageJson: unknown,
  extraSourceInputs: readonly Input[] = [],
): Record<string, Input[]> {
  const typecheck = typecheckTsconfig(workspaceRoot, projectRoot, packageJson);
  const conventional = COMPILED_TSCONFIGS.map((name) => join(workspaceRoot, projectRoot, name)).filter(existsSync);
  const configs = [...new Set([...conventional, ...(typecheck === undefined ? [] : [typecheck])])];
  const namedInputs: Record<string, Input[]> = {};
  const reach = tsconfigReachInputs(configs.map(tsconfigFileSpecs), workspaceRoot, projectRoot);
  if (reach.length > 0) namedInputs[TSCONFIG_REACH_INPUT] = reach;
  if (typecheck !== undefined) {
    namedInputs[TSCONFIG_SOURCES_INPUT] = tsconfigSourceInputs(
      tsconfigFileSpecs(typecheck),
      workspaceRoot,
      projectRoot,
      extraSourceInputs,
    );
  }
  return namedInputs;
}

export const createNodesV2: CreateNodesV2<TsconfigSourcesPluginOptions> = [
  '**/package.json',
  (packageJsonPaths, options, context) => {
    const { workspaceRoot } = context;
    const extraSourceInputs = options?.extraSourceInputs ?? [];
    const { buildPackageJsonPatterns, buildPackageJsonWorkspacesMatcher } = loadWorkspaceNx(
      workspaceRoot,
      'nx/src/plugins/package-json/create-nodes',
    );
    const inWorkspaces = buildPackageJsonWorkspacesMatcher(
      buildPackageJsonPatterns(workspaceRoot, (path: string) => readJsonFile(join(workspaceRoot, path))),
    );
    return packageJsonPaths.map((path) => {
      const projectRoot = dirname(path);
      if (projectRoot !== '.' && !inWorkspaces(path)) return [path, {}] as const;
      const namedInputs = projectTsconfigNamedInputs(
        workspaceRoot,
        projectRoot,
        readJsonFile(join(workspaceRoot, path)),
        extraSourceInputs,
      );
      return [
        path,
        Object.keys(namedInputs).length === 0 ? {} : { projects: { [projectRoot]: { namedInputs } } },
      ] as const;
    });
  },
];

export default { createNodesV2 };
