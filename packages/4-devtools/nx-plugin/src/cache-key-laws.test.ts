// The gate's cache keys, bound to their model (specs/cowshed/laws/cache_key.bend; 03_caches.md "Nx cache" and "What a
// land re-runs"). The model is proven. This driver runs it on the task graph Nx builds for this repository: for each
// Rust runner, the model's `a_viol_of`, `u_viol_of` and `b_viol_of` judge the key Nx resolves for it against the
// producers its run reads, and a violation is a red naming the runner and the producer.
// `__tests__/cache-key-model.ts` is the model emitted by bend-emit (its header names the command); it is never edited.
//
// What the binding takes from Nx: a producer's `dependsOn` edges and outputs, its executor and command (which give its
// language and the files its tool writes), and the `dependentTasksOutputFiles` selectors of the runner's key. What it
// holds by hand is `RUNTIME_READS`: the producers a runner's run reads, each with the file that reads them. A key is
// one for every platform (nx.json's targetDefaults), so a read the tests of any platform make is a read on all of them.
import { afterAll, describe, expect, it } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { constants } from 'node:fs';
import {
  chmod,
  copyFile,
  cp,
  lstat,
  mkdir,
  readdir,
  readFile,
  readlink,
  realpath,
  rename,
  rm,
  stat,
  symlink,
  writeFile,
} from 'node:fs/promises';
import { createRequire } from 'node:module';
import { dirname, isAbsolute, join, posix, relative, resolve } from 'node:path';
import type { ProjectGraph } from 'nx/src/config/project-graph';
import type { Task } from 'nx/src/config/task-graph';
import type { TargetConfiguration } from 'nx/src/devkit-exports.js';
import { createTaskGraph } from 'nx/src/tasks-runner/create-task-graph.js';
import typia from 'typia';
import * as model from './__tests__/cache-key-model.js';
import * as executor from './__tests__/executor-key-model.js';
import { withNxFixture } from './__tests__/fixture-nx-env.js';
import { testFileInstallation } from './__tests__/owned-installation.js';
import { REPOSITORY, runInRepositoryNx } from './__tests__/repository-nx.js';
import { packageNameFromCargoTestTarget } from './cargo-workspace.js';
import { isRecord } from './type-guards.js';

const installation = testFileInstallation();
afterAll(() => installation.retire());

const DIAGNOSTICS_RELATIVE_PATH = 'packages/6-platform/cowshed/.cache/capability-probe/diagnostics.json';
const REQUIRED_PRODUCER_FAMILIES = [
  '**/capability-probe/diagnostics.json',
  '**/cowshed.*.node',
  '**/apfs-test-sweep/cowshed-test-sweep',
  '**/sandbox-exec/cowshed-sandbox-exec',
  '**/dist/ts/**/*',
] as const;

const BOUNDED_EXEC = '@smoothbricks/nx-plugin:bounded-exec';
const TYPESCRIPT_EMIT = '@smoothbricks/nx-plugin:typescript-emit';
/** The Linux addon's producer on every host (index.ts, the napi targets): it writes the one `.node` file its `output` names. */
const CARGO_ZIGBUILD = '@smoothbricks/nx-plugin:cargo-zigbuild';

/**
 * A producer a Rust runner reads and whose bytes reach its verdict (the model's `reads`): the target
 * that writes it, the files read, the crates or suite targets that read them, and the evidence of the read.
 * The native test binaries and their invocation-local metadata are not outputs of another task.
 */
interface RuntimeRead {
  readonly crates: readonly string[];
  readonly targets?: readonly string[];
  readonly producer: { readonly project: string; readonly target: string };
  readonly glob: string;
  readonly evidence: string;
}

const RUNTIME_READS: readonly RuntimeRead[] = [
  {
    // The test takes NAPI_DEBUG_ADDON away, so `addonSearch` names the dev addon `.cache/native-dev`, never `.cache/native-debug`.
    crates: ['cowshed-core', 'cowshed-cli'],
    producer: { project: 'cowshed', target: 'napi-native' },
    glob: '**/cowshed.*.node',
    evidence:
      'cowshed-core/tests/support/napi_client.rs:30-55 runs Node on the package, whose loadAddon loads the dev addon',
    // project_runtime.rs:68 builds napi_client only on macOS; the one key that serves Linux too still covers it.
  },
  {
    crates: ['cowshed-core', 'cowshed-cli'],
    producer: { project: 'cowshed', target: 'tsc-js' },
    glob: 'packages/6-platform/cowshed/dist/ts/**/*.js',
    evidence:
      'cowshed-core/tests/support/napi_client.rs:30-37 canonicalizes packages/6-platform/cowshed/dist/ts/index.js',
  },
  {
    crates: ['cowshed-core'],
    producer: { project: 'cowshed', target: 'capability-probe' },
    glob: '**/capability-probe/diagnostics.json',
    evidence: 'cowshed-core/tests/public_api_contracts.rs:1501 CAPABILITY_VERDICT_FILE',
  },
  {
    crates: ['cowshed-apfs', 'cowshed-apfs-tests', 'cowshed-core', 'cowshed-cli'],
    targets: ['cargo-test-group-real-apfs', 'cargo-test-group-real-apfs-host', 'integration-apfs'],
    producer: { project: 'cowshed', target: 'apfs-test-sweep-bin' },
    glob: 'packages/6-platform/cowshed/.cache/apfs-test-sweep/cowshed-test-sweep',
    evidence: 'cowshed-apfs/tests/support/scratch_apfs.rs keeper_executable and scripts/apfs-test-sweep.ts',
  },
  {
    crates: ['cowshed-core', 'cowshed-cli'],
    producer: { project: 'cowshed', target: 'sandbox-exec-bin' },
    glob: '**/sandbox-exec/cowshed-sandbox-exec',
    evidence:
      'cowshed-core/tests/support/sandbox_launcher.rs:29-63 runs the lane artifact .cache/sandbox-exec/cowshed-sandbox-exec; ' +
      'cowshed-core/src/sandbox.rs:1131, tests/landing.rs:53 and cowshed-cli/src/install_basis.rs:350 name it',
  },
  {
    crates: ['cowshed-napi'],
    producer: { project: 'cowshed', target: 'wire-fixtures' },
    glob: 'packages/6-platform/cowshed/crates/cowshed-core/wire-fixtures.json',
    evidence: 'cowshed-napi/src/wire_contract.rs compiles the generated corpus into its test',
  },
];

/** The text a target runs: its `command`, or its `commands` in order. */
function commandOf(target: TargetConfiguration): string {
  const options: unknown = target.options;
  if (!isRecord(options)) return '';
  if (typeof options.command === 'string') return options.command;
  return Array.isArray(options.commands)
    ? options.commands.filter((command): command is string => typeof command === 'string').join(' && ')
    : '';
}

/** What a target builds its outputs from, read off its executor and its command. */
function languageOf(target: TargetConfiguration): model.Lang {
  const command = commandOf(target);
  if (target.executor === TYPESCRIPT_EMIT || /^(tsc|bun build)\b/.test(command)) return { $: 'Ts' };
  if (
    target.executor === CARGO_ZIGBUILD ||
    target.options?.nativeTest !== undefined ||
    /\b(cargo|napi build|just wasm)\b/.test(command)
  )
    return { $: 'Rust' };
  return { $: 'Other' };
}

/**
 * The files a producer writes, enough for a glob to decide on. A declared output with an extension is a file. One
 * without is a directory holding what its tool emits there: JavaScript and declarations from a TypeScript compiler,
 * the addon from `napi build` (a `--bin` build writes an executable), one file without an extension from any other
 * tool, which only `**` matches. A cargo-zigbuild producer writes the one file its `output` option names; Nx resolves
 * its declared `{options.output}/../` to no output on a task graph, so the option is read directly.
 */
function writtenFiles(task: Task, target: TargetConfiguration): string[] {
  if (target.executor === CARGO_ZIGBUILD && isRecord(target.options) && typeof target.options.output === 'string') {
    return [target.options.output.replaceAll('{projectRoot}', task.projectRoot ?? '')];
  }
  const command = commandOf(target);
  const installedBin = /\bcargo\b.*--artifact-dir\b/.test(command)
    ? /(?:^|\s)--bin\s+([\w-]+)/.exec(command)?.[1]
    : undefined;
  let emitted = ['output'];
  if (target.executor === TYPESCRIPT_EMIT || /^tsc\b/.test(command)) emitted = ['index.js', 'index.d.ts'];
  else if (/\bnapi build\b/.test(command) && !/--bin\b/.test(command)) {
    // napi names the addon after its declaration file: `--dts <binaryName>.<family>.d.ts` writes `<binaryName>.<family>.node`.
    const declaration = /--dts\s+(\S+)\.d\.ts\b/.exec(command);
    if (declaration === null) throw new Error(`${task.id}: a napi addon build names no --dts declaration`);
    emitted = [`${declaration[1]}.node`];
  }
  return task.outputs.flatMap((output) =>
    posix.basename(output) === installedBin || /\.[A-Za-z0-9]+$/.test(posix.basename(output))
      ? [output]
      : emitted.map((file) => `${output}/${file}`),
  );
}

interface Selector {
  readonly glob: string;
  readonly transitive: boolean;
}

type NamedInputs = Readonly<Record<string, readonly unknown[]>>;

/** The named input an input of a target refers to, if it does. */
function namedReference(input: unknown): string | undefined {
  if (typeof input === 'string') return input.replace(/^\^/, '');
  return isRecord(input) && typeof input.input === 'string' ? input.input : undefined;
}

/** The `dependentTasksOutputFiles` inputs of a target, named inputs expanded: what its key hashes of its dependencies. */
function selectorsOf(
  inputs: readonly unknown[],
  named: NamedInputs,
  seen: ReadonlySet<string> = new Set(),
): Selector[] {
  return inputs.flatMap((input) => {
    if (isRecord(input) && typeof input.dependentTasksOutputFiles === 'string') {
      return [{ glob: input.dependentTasksOutputFiles, transitive: input.transitive === true }];
    }
    const name = namedReference(input);
    const expansion = name === undefined || seen.has(name) ? undefined : named[name];
    return name === undefined || expansion === undefined ? [] : selectorsOf(expansion, named, new Set([...seen, name]));
  });
}

function list<T>(items: readonly T[]): model.List<T> {
  return [...items].reverse().reduce<model.List<T>>((tail, head) => ({ $: 'Con', head, tail }), model.NIL);
}

function array<T>(items: model.List<T>): T[] {
  const out: T[] = [];
  for (let at = items; at.$ === 'Con'; at = at.tail) out.push(at.head);
  return out;
}

/** One Rust runner of the graph: a target whose key the model judges. */
interface Runner {
  readonly project: string;
  readonly target: string;
  readonly id: string;
  /** The Cargo package its tests run, when its name gives it. */
  readonly crate: string | null;
}

/** A runner's key as the model judges it, with the names the model's numbers stand for. */
interface Judged {
  readonly runner: Runner;
  /** The task each model producer (by number) stands for. */
  readonly names: readonly string[];
  /** The files each producer writes. */
  readonly files: readonly (readonly string[])[];
  readonly selectors: readonly Selector[];
  /** Law (a): TypeScript producers whose output the key names and the run does not read. */
  readonly keyedTs: readonly string[];
  /** Law (a') beyond (a): producers of another language whose output the key names and the run does not read. */
  readonly keyedOther: readonly string[];
  /** Law (b): producers whose output the run reads and the key does not name. */
  readonly unkeyed: readonly string[];

  /** The file that reads each producer the run reads, by task id. */
  readonly evidence: Readonly<Record<string, string>>;
}

function rustRunners(graph: ProjectGraph): Runner[] {
  return Object.values(graph.nodes).flatMap((node) =>
    Object.entries(node.data.targets ?? {}).flatMap(([target, configuration]) =>
      configuration.executor === BOUNDED_EXEC &&
      (/^cargo\b/.test(commandOf(configuration)) ||
        (isRecord(configuration.options?.nativeTest) && configuration.options?.command === undefined))
        ? [{ project: node.name, target, id: `${node.name}:${target}`, crate: packageNameFromCargoTestTarget(target) }]
        : [],
    ),
  );
}

/**
 * The model's three checks on one runner. The graph the model gets is Nx's own task graph of the runner and of the
 * producers its run reads (which it may not wait for): each task carries its language, whether it writes files and its
 * `dependsOn` edges. The runner alone carries the producers it reads and the selectors of its key, each selector as one
 * single-producer selector per producer whose files its glob matches.
 */
function judge(graph: ProjectGraph, runner: Runner, named: NamedInputs, reads: readonly RuntimeRead[]): Judged {
  const present = reads.filter(
    ({ producer }) => graph.nodes[producer.project]?.data.targets?.[producer.target] !== undefined,
  );
  const closures = [
    createTaskGraph(graph, {}, [runner.project], [runner.target], undefined, {}),
    ...present.map(({ producer }) => createTaskGraph(graph, {}, [producer.project], [producer.target], undefined, {})),
  ];
  const tasks = new Map<string, Task>();
  const waitsFor = new Map<string, string[]>();
  for (const closure of closures) {
    for (const [id, task] of Object.entries(closure.tasks)) {
      tasks.set(id, task);
      waitsFor.set(id, closure.dependencies[id]?.map((edge) => edge.id) ?? []);
    }
  }
  const names = [...tasks.keys()];
  const numberOf = (id: string): number => names.indexOf(id);
  const configurationOf = (task: Task): TargetConfiguration => {
    const found = graph.nodes[task.target.project]?.data.targets?.[task.target.target];
    if (found === undefined) throw new Error(`${task.id} names no target of the graph`);
    return found;
  };
  const taskOf = (id: string): Task => {
    const task = tasks.get(id);
    if (task === undefined) throw new Error(`${id} is no task of the graph`);
    return task;
  };
  const files = names.map((id) => writtenFiles(taskOf(id), configurationOf(taskOf(id))));
  const matching = (glob: string, ids: Iterable<string>): number[] =>
    [...ids].map(numberOf).filter((index) => files[index]?.some((file) => new Bun.Glob(glob).match(file)) === true);
  const selectors = selectorsOf(configurationOf(taskOf(runner.id)).inputs ?? [], {
    ...named,
    ...graph.nodes[runner.project]?.data.namedInputs,
  });
  const evidence: Record<string, string> = {};
  const readNumbers = present.flatMap(({ glob, producer, evidence: file }, index) => {
    const read = matching(glob, Object.keys(closures[index + 1]?.tasks ?? {}));
    if (read.length === 0) {
      throw new Error(`${producer.project}:${producer.target} writes no file matching ${glob}, which ${file}`);
    }
    for (const number of read) evidence[names[number] ?? ''] = file;
    return read;
  });
  const targets: model.Tgt[] = names.map((id, index) => ({
    $: 'Tgt',
    id: index,
    lang: languageOf(configurationOf(taskOf(id))),
    out: files[index]?.length ? { $: 'OData' } : { $: 'ONone' },
    srcs: model.NIL,
    runs: model.NIL,
    reads: id === runner.id ? list([...new Set(readNumbers)]) : model.NIL,
    deps: list((waitsFor.get(id) ?? []).map(numberOf)),
    sels:
      id === runner.id
        ? list(
            selectors.flatMap(({ glob, transitive }) =>
              matching(glob, names).map((producer): model.Sel => ({
                $: 'Sel',
                glob: { $: 'GOf', p: producer },
                tr: transitive,
              })),
            ),
          )
        : model.NIL,
  }));
  const self = targets[numberOf(runner.id)];
  if (self === undefined) throw new Error(`${runner.id} has no model target`);
  const whole = list(targets);
  const producers = (violations: model.List<model.Viol>): string[] =>
    array(violations).map(({ p }) => names[p] ?? `#${p}`);
  const keyedTs = new Set(producers(model.a_viol_of(whole, self)));
  return {
    runner,
    names,
    files,
    selectors,
    keyedTs: [...keyedTs],
    keyedOther: producers(model.u_viol_of(whole, self)).filter((producer) => !keyedTs.has(producer)),
    unkeyed: producers(model.b_viol_of(whole, self)),
    evidence,
  };
}

const parseProjectGraph = typia.json.createAssertParse<ProjectGraph>();

interface ColdRunnerHash {
  readonly value: string;
  readonly command: string;
  readonly nodes: Readonly<Record<string, string>>;
}

interface ColdHashRun {
  readonly hashes: Readonly<Record<string, ColdRunnerHash>>;
  /** Files matched by Nx's actual `expandOutputs` in the workspace view, keyed by required selector glob. */
  readonly expanded: Readonly<Record<string, readonly string[]>>;
}

const parseColdHashRun = typia.json.createAssertParse<ColdHashRun>();

// The scripts below run in a child process, the repository's own Nx (see runInRepositoryNx): their imports are the
// child's, so they cannot be static imports of this module.
const GRAPH_SCRIPT = `const { createProjectGraphAsync } = await import('nx/src/project-graph/project-graph.js');
const graph = await createProjectGraphAsync({ exitOnError: false });
process.stdout.write(JSON.stringify({ nodes: graph.nodes, dependencies: graph.dependencies }));`;

/**
 * What Nx hashes for each runner, in a cold process of its own against `process.cwd()`: both the final hash and the
 * sanitized per-input component vector, plus Nx's actual `expandOutputs` expansion for every required selector family.
 * Raw environment variable values are never emitted: any `env:` component is SHA-256 hashed before serialization.
 */
function hashScript(runners: readonly Runner[], requiredFamilies: readonly string[]): string {
  const pairs = JSON.stringify(runners.map(({ project, target }) => [project, target]));
  const families = JSON.stringify(requiredFamilies);
  return `const { createHash } = await import('node:crypto');
const { lstatSync, readdirSync } = await import('node:fs');
const { join } = await import('node:path');
const { createProjectGraphAsync } = await import('nx/src/project-graph/project-graph.js');
const { createTaskGraph } = await import('nx/src/tasks-runner/create-task-graph.js');
const { createTaskHasher } = await import('nx/src/hasher/create-task-hasher.js');
const { readNxJson } = await import('nx/src/config/nx-json.js');
const { expandOutputs } = await import('nx/src/native');
const graph = await createProjectGraphAsync({ exitOnError: false });
const runners = ${pairs};
const families = ${families};
const taskGraph = createTaskGraph(graph, {}, [...new Set(runners.map(([project]) => project))], [...new Set(runners.map(([, target]) => target))], undefined, {});
const tasks = runners.map(([project, target]) => taskGraph.tasks[project + ':' + target]);
const results = await createTaskHasher(graph, readNxJson(process.cwd())).hashTasks(tasks, taskGraph, process.env, process.cwd());
const sanitize = (nodes) => Object.fromEntries(
  Object.entries(nodes ?? {})
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([key, value]) => [key, key.startsWith('env:') ? 'env-sha256:' + createHash('sha256').update(String(value)).digest('hex') : String(value)]),
);
const hashes = Object.fromEntries(
  tasks.map((task, index) => [
    task.id,
    {
      value: results[index].value,
      command: results[index].details?.command ?? '',
      nodes: sanitize(results[index].details?.nodes),
    },
  ]),
);
const declaredOutputs = [...new Set(Object.values(taskGraph.tasks).flatMap((task) => task.outputs ?? []))];
const actualExpanded = declaredOutputs.length === 0 ? [] : expandOutputs(process.cwd(), declaredOutputs);
const expandedFiles = new Set();
const collectFiles = (rel) => {
  const full = join(process.cwd(), rel);
  const st = lstatSync(full, { throwIfNoEntry: false });
  if (st === undefined) return;
  if (st.isDirectory()) {
    for (const name of readdirSync(full)) collectFiles(rel + '/' + name);
  } else {
    expandedFiles.add(rel);
  }
};
for (const entry of actualExpanded) collectFiles(entry);
const expandedList = [...expandedFiles].sort();
const expanded = Object.fromEntries(
  families.map((glob) => [glob, expandedList.filter((file) => new Bun.Glob(glob).match(file))]),
);
process.stdout.write(JSON.stringify({ hashes, expanded }));`;
}

let cachedIndexedFiles: readonly string[] | undefined;

/** The repository's git-indexed source/config membership (tracked + non-ignored untracked), read once. */
function indexedRepositoryFiles(): readonly string[] {
  if (cachedIndexedFiles !== undefined) return cachedIndexedFiles;
  const env: NodeJS.ProcessEnv = { ...process.env, GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1' };
  for (const key of [
    'GIT_DIR',
    'GIT_COMMON_DIR',
    'GIT_WORK_TREE',
    'GIT_INDEX_FILE',
    'GIT_OBJECT_DIRECTORY',
    'GIT_ALTERNATE_OBJECT_DIRECTORIES',
    'GIT_NAMESPACE',
  ])
    delete env[key];
  const listed = spawnSync('git', ['-C', REPOSITORY, 'ls-files', '-z', '--cached', '--others', '--exclude-standard'], {
    env,
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
  });
  if (listed.status !== 0 || listed.error !== undefined) {
    throw new Error(`git ls-files failed (${listed.status}): ${listed.error?.message ?? listed.stderr}`);
  }
  cachedIndexedFiles = [...new Set(listed.stdout.split('\0').filter((entry) => entry.length > 0))].sort();
  return cachedIndexedFiles;
}

interface RepresentativeOutput {
  readonly content: string;
  readonly mode?: number;
}

/**
 * Deterministic representative outputs for every selected producer family of the repository's Rust runners, derived from
 * the graph's actual producer declarations (so platform-specific addon names match the host's task graph).
 */
function representativeProducerOutputs(
  judged: readonly Judged[],
  indexed: ReadonlySet<string>,
): Readonly<Record<string, RepresentativeOutput>> {
  const outputs: Record<string, RepresentativeOutput> = {};
  for (const entry of judged) {
    for (const { glob } of entry.selectors) {
      const matcher = new Bun.Glob(glob);
      for (const producerFiles of entry.files) {
        for (const file of producerFiles) {
          if (!matcher.match(file) || indexed.has(file) || Object.hasOwn(outputs, file)) continue;
          if (file === DIAGNOSTICS_RELATIVE_PATH) {
            outputs[file] = { content: '{"pinned_case":["error[E0603]: private"]}\n' };
          } else if (file.endsWith('/cowshed-test-sweep') || file.endsWith('/cowshed-sandbox-exec')) {
            outputs[file] = { content: '#!/bin/sh\nexit 0\n', mode: 0o755 };
          } else if (file.endsWith('.node')) {
            outputs[file] = { content: 'pinned-cowshed-addon-v1\n' };
          } else if (file.endsWith('.js') || file.endsWith('.d.ts')) {
            outputs[file] = { content: 'export const pinned = 1;\n' };
          } else {
            outputs[file] = { content: `pinned-output:${file}\n` };
          }
        }
      }
    }
  }
  return outputs;
}

/**
 * Materialize package-resolved `tsconfig` extends chains (e.g. `astro/tsconfigs/strict`, `expo/tsconfig.base`) into the
 * workspace view's per-package `node_modules` as independent file copies (no hardlinks to the live checkout), so cold
 * graph construction resolves every workspace project's full extends chain without needing the entire root `node_modules`.
 */
async function materializeExtendedTsconfigs(viewRoot: string, indexedFiles: readonly string[]): Promise<void> {
  const visited = new Set<string>();
  const resolveConfig = (fromDir: string, spec: string): string | null => {
    const req = createRequire(join(fromDir, 'package.json'));
    for (const candidate of [spec, `${spec}.json`, `${spec}/tsconfig.json`]) {
      try {
        return req.resolve(candidate);
      } catch {
        // Try the next TypeScript extends resolution suffix.
      }
    }
    return null;
  };
  const copyChain = async (sourceConfig: string, destConfig: string): Promise<void> => {
    if (visited.has(destConfig)) return;
    visited.add(destConfig);
    await mkdir(dirname(destConfig), { recursive: true });
    await copyFile(sourceConfig, destConfig, constants.COPYFILE_FICLONE);
    let parsed: unknown;
    try {
      parsed = JSON.parse(await readFile(sourceConfig, 'utf8'));
    } catch {
      return;
    }
    if (!isRecord(parsed)) return;
    const rawExtends = parsed.extends;
    const specs = typeof rawExtends === 'string' ? [rawExtends] : Array.isArray(rawExtends) ? rawExtends : [];
    for (const entry of specs) {
      if (typeof entry !== 'string') continue;
      if (entry.startsWith('.') || isAbsolute(entry)) {
        const nextSource = resolve(dirname(sourceConfig), entry.endsWith('.json') ? entry : `${entry}.json`);
        const nextDest = resolve(dirname(destConfig), entry.endsWith('.json') ? entry : `${entry}.json`);
        await copyChain(nextSource, nextDest);
      } else {
        const resolved = resolveConfig(dirname(sourceConfig), entry);
        if (resolved === null) continue;
        const pkgName = entry.startsWith('@') ? entry.split('/').slice(0, 2).join('/') : (entry.split('/')[0] ?? entry);
        const pkgRoot = dirname(
          createRequire(join(dirname(sourceConfig), 'package.json')).resolve(`${pkgName}/package.json`),
        );
        const rel = relative(pkgRoot, resolved);
        const nextDest = join(dirname(destConfig), 'node_modules', pkgName, rel);
        await copyChain(resolved, nextDest);
      }
    }
  };
  for (const file of indexedFiles) {
    if (!/(?:^|\/)tsconfig(?:\.[^/]+)?\.json$/u.test(file)) continue;
    let parsed: unknown;
    try {
      parsed = JSON.parse(await readFile(join(REPOSITORY, file), 'utf8'));
    } catch {
      continue;
    }
    if (!isRecord(parsed)) continue;
    const rawExtends = parsed.extends;
    const specs = typeof rawExtends === 'string' ? [rawExtends] : Array.isArray(rawExtends) ? rawExtends : [];
    for (const entry of specs) {
      if (typeof entry !== 'string' || entry.startsWith('.') || isAbsolute(entry)) continue;
      const fromDir = dirname(join(REPOSITORY, file));
      const resolved = resolveConfig(fromDir, entry);
      if (resolved === null) continue;
      const pkgName = entry.startsWith('@') ? entry.split('/').slice(0, 2).join('/') : (entry.split('/')[0] ?? entry);
      const pkgManifest = createRequire(join(fromDir, 'package.json')).resolve(`${pkgName}/package.json`);
      const pkgRoot = dirname(pkgManifest);
      const destPkgRoot = join(viewRoot, dirname(file), 'node_modules', pkgName);
      await mkdir(destPkgRoot, { recursive: true });
      await copyFile(pkgManifest, join(destPkgRoot, 'package.json'), constants.COPYFILE_FICLONE);
      await copyChain(resolved, join(destPkgRoot, relative(pkgRoot, resolved)));
    }
  }
}

/**
 * Materialize an owned immutable workspace view from `sourceRoot`: copies every indexed source/config file with
 * CoW/byte copy (never hardlinks), preserves relative symlinks and executable modes, links the test file's owned
 * `node_modules` copy, and writes deterministic representative outputs for every selected producer family.
 */
async function materializeWorkspaceView(
  sourceRoot: string,
  viewRoot: string,
  indexedFiles: readonly string[],
  outputs: Readonly<Record<string, RepresentativeOutput>>,
): Promise<void> {
  const dirs = new Set<string>();
  for (const file of indexedFiles) dirs.add(dirname(join(viewRoot, file)));
  for (const file of Object.keys(outputs)) dirs.add(dirname(join(viewRoot, file)));
  await Promise.all([...dirs].map((dir) => mkdir(dir, { recursive: true })));

  const copyEntry = async (file: string): Promise<void> => {
    const src = join(sourceRoot, file);
    const dst = join(viewRoot, file);
    let stats: Awaited<ReturnType<typeof lstat>>;
    try {
      stats = await lstat(src);
    } catch (error) {
      if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return;
      throw error;
    }
    if (stats.isSymbolicLink()) {
      const target = await readlink(src);
      if (isAbsolute(target)) throw new Error(`Refusing absolute symlink in repository view: ${file} -> ${target}`);
      await symlink(target, dst);
    } else if (stats.isFile()) {
      await copyFile(src, dst, constants.COPYFILE_FICLONE);
      await chmod(dst, stats.mode & 0o7777);
    }
  };

  // Bounded concurrency avoids EMFILE on large trees while keeping materialization sub-second.
  const batchSize = 64;
  for (let index = 0; index < indexedFiles.length; index += batchSize) {
    await Promise.all(indexedFiles.slice(index, index + batchSize).map(copyEntry));
  }
  await materializeExtendedTsconfigs(viewRoot, indexedFiles);
  // Mirror the repository's workspace layout for `@smoothbricks/nx-plugin` so `pluginInstalledIn(viewRoot)` sees it as
  // a workspace project (resolving inside `viewRoot/packages/4-devtools/nx-plugin`, outside `node_modules`), while
  // every package file and dependency still comes from the owned immutable installation copy (never the live checkout).
  const ownedModules = await installation.nodeModules();
  const viewModules = join(viewRoot, 'node_modules');
  await mkdir(viewModules, { recursive: true });
  for (const entry of await readdir(ownedModules)) {
    if (entry === '@smoothbricks') continue;
    await symlink(join(ownedModules, entry), join(viewModules, entry));
  }
  const ownedScope = join(ownedModules, '@smoothbricks');
  const viewScope = join(viewModules, '@smoothbricks');
  await mkdir(viewScope, { recursive: true });
  for (const entry of await readdir(ownedScope)) {
    if (entry === 'nx-plugin') continue;
    await symlink(join(ownedScope, entry), join(viewScope, entry));
  }
  const ownedPluginRoot = await realpath(join(ownedScope, 'nx-plugin'));
  const viewPluginRoot = join(viewRoot, 'packages', '4-devtools', 'nx-plugin');
  await cp(join(ownedPluginRoot, 'dist'), join(viewPluginRoot, 'dist'), {
    recursive: true,
    verbatimSymlinks: true,
    mode: constants.COPYFILE_FICLONE,
  });
  // `ownedPluginRoot` lives at `<owned>/node_modules/.store/<n>/node_modules/@smoothbricks/nx-plugin`, so two levels up
  // is its isolated dependency `node_modules` directory.
  await symlink(dirname(dirname(ownedPluginRoot)), join(viewPluginRoot, 'node_modules'), 'dir');
  await symlink('../../packages/4-devtools/nx-plugin', join(viewScope, 'nx-plugin'), 'dir');
  await Promise.all(
    Object.entries(outputs).map(async ([file, spec]) => {
      const dst = join(viewRoot, file);
      await writeFile(dst, spec.content);
      if (spec.mode !== undefined) await chmod(dst, spec.mode);
    }),
  );
}

/**
 * Structured diff of two cold hash runs, grouped by diverging input component and affected runner IDs.
 * Never reruns hashing and never prints raw environment values.
 */
function diffColdHashes(first: ColdHashRun, second: ColdHashRun): string[] {
  const allIds = [...new Set([...Object.keys(first.hashes), ...Object.keys(second.hashes)])].sort();
  const byCause = new Map<string, string[]>();
  const record = (cause: string, runnerId: string) => {
    const list = byCause.get(cause);
    if (list === undefined) byCause.set(cause, [runnerId]);
    else list.push(runnerId);
  };
  for (const id of allIds) {
    const left = first.hashes[id];
    const right = second.hashes[id];
    if (left === undefined || right === undefined) {
      record(
        `runner presence: first=${left === undefined ? 'absent' : 'present'} vs second=${right === undefined ? 'absent' : 'present'}`,
        id,
      );
      continue;
    }
    if (left.value === right.value) continue;
    let foundComponent = false;
    if (left.command !== right.command) {
      record(`command: first=${JSON.stringify(left.command)} vs second=${JSON.stringify(right.command)}`, id);
      foundComponent = true;
    }
    const keys = [...new Set([...Object.keys(left.nodes), ...Object.keys(right.nodes)])].sort();
    for (const key of keys) {
      if (left.nodes[key] !== right.nodes[key]) {
        record(`component ${key}: first=${left.nodes[key] ?? 'absent'} vs second=${right.nodes[key] ?? 'absent'}`, id);
        foundComponent = true;
      }
    }
    if (!foundComponent) {
      record(`final hash (identical components): first=${left.value} vs second=${right.value}`, id);
    }
  }
  return [...byCause.entries()].map(
    ([cause, runners]) =>
      `${cause} (${runners.length} runner${runners.length === 1 ? '' : 's'}: ${runners.join(', ')})`,
  );
}

/** Assert Nx's actual `expandOutputs` in the workspace view matched every required producer family (never silently empty). */
function assertProducerFamiliesExpanded(run: ColdHashRun): void {
  for (const family of REQUIRED_PRODUCER_FAMILIES) {
    expect(run.expanded[family], `Nx expandOutputs matched no file for ${family}`).toBeDefined();
    expect(run.expanded[family]?.length ?? 0, `Nx expandOutputs matched no file for ${family}`).toBeGreaterThan(0);
  }
}

let repository: Promise<readonly Judged[]> | undefined;

/** Every Rust runner of this repository's graph, judged; computed once for the file because it costs a child process. */
function judgedRunners(): Promise<readonly Judged[]> {
  repository ??= (async () => {
    const graph = parseProjectGraph(await runInRepositoryNx(GRAPH_SCRIPT));
    const nx: unknown = JSON.parse(await readFile(`${REPOSITORY}/nx.json`, 'utf8'));
    const declared = isRecord(nx) && isRecord(nx.namedInputs) ? nx.namedInputs : {};
    const named: NamedInputs = Object.fromEntries(
      Object.entries(declared).flatMap(([name, inputs]) => (Array.isArray(inputs) ? [[name, inputs]] : [])),
    );
    return rustRunners(graph).map((runner) =>
      judge(
        graph,
        runner,
        named,
        RUNTIME_READS.filter(
          ({ crates, targets }) =>
            targets?.includes(runner.target) === true || (runner.crate !== null && crates.includes(runner.crate)),
        ),
      ),
    );
  })();
  return repository;
}

/** The selector of a runner's key that names `producer`'s files, as the report says it. */
function keyedBy(judged: Judged, producer: string): string {
  const files = judged.files[judged.names.indexOf(producer)] ?? [];
  const selector = judged.selectors.find(({ glob }) => files.some((file) => new Bun.Glob(glob).match(file)));
  return selector === undefined ? 'no selector' : `${selector.glob}${selector.transitive ? ', transitive' : ''}`;
}

describe('the cache keys of the Rust runners of this repository, judged by specs/cowshed/laws/cache_key.bend', () => {
  it('judges runners whose keys name producers: the check is not vacuous', async () => {
    const judged = await judgedRunners();
    expect(judged.length).toBeGreaterThan(40);
    // The runners whose tests run Node on the built package read a producer's output, so the judge has one to look for.
    const readers = judged.filter(({ runner }) => runner.crate === 'cowshed-core' || runner.crate === 'cowshed-cli');
    expect(readers.length).toBeGreaterThan(0);
    expect(readers.every(({ evidence, selectors }) => selectors.length > 0 && Object.keys(evidence).length > 0)).toBe(
      true,
    );
  });

  it('(a) keys no TypeScript build output a Rust runner does not read', async () => {
    const keyed = (await judgedRunners()).flatMap((entry) =>
      entry.keyedTs.map((p) => `${entry.runner.id} keys ${p} (${keyedBy(entry, p)}) and its run does not read it`),
    );
    expect(keyed).toEqual([]);
  });

  it("(a') keys no output of another language a Rust runner does not read", async () => {
    const keyed = (await judgedRunners()).flatMap((entry) =>
      entry.keyedOther.map((p) => `${entry.runner.id} keys ${p} (${keyedBy(entry, p)}) and its run does not read it`),
    );
    expect(keyed).toEqual([]);
  });

  it('(b) keys every output the tests of a crate read: some shard of the crate runs the test that reads it', async () => {
    const judged = await judgedRunners();
    const crates = [...new Set(judged.flatMap(({ runner }) => (runner.crate === null ? [] : [runner.crate])))];
    const missing = crates.flatMap((crate) => {
      const shards = judged.filter(({ runner }) => runner.crate === crate);
      const unkeyed = shards[0]?.unkeyed.filter((p) => shards.every((shard) => shard.unkeyed.includes(p))) ?? [];
      return unkeyed.map(
        (p) =>
          `${crate}: a test reads ${p} (${shards[0]?.evidence[p]}) and none of its ${shards.length} runners keys it`,
      );
    });
    expect(missing).toEqual([]);
  });

  it('(c) hashes every runner the same in two cold computations of one owned immutable tree', async () => {
    const judged = await judgedRunners();
    const runners = judged.map(({ runner }) => runner);
    const indexed = indexedRepositoryFiles();
    const outputs = representativeProducerOutputs(judged, new Set(indexed));
    const script = hashScript(runners, REQUIRED_PRODUCER_FAMILIES);
    await withNxFixture('cache-key-law-c-', async ({ workspace }) => {
      await materializeWorkspaceView(REPOSITORY, workspace, indexed, outputs);
      const first = parseColdHashRun(await runInRepositoryNx(script, workspace));
      const second = parseColdHashRun(await runInRepositoryNx(script, workspace));
      assertProducerFamiliesExpanded(first);
      assertProducerFamiliesExpanded(second);
      expect(diffColdHashes(first, second)).toEqual([]);
      expect(new Set(Object.values(first.hashes).map(({ value }) => value)).size).toBeGreaterThan(1);
    });
  });

  it('(c1) modifying only the pinned diagnostics.json in the owned view changes all 16 cowshed-core hashes while leaving cowshed-cli hashes identical', async () => {
    const judged = await judgedRunners();
    const runners = judged.map(({ runner }) => runner);
    const coreIds = runners.filter(({ crate }) => crate === 'cowshed-core').map(({ id }) => id);
    const cliIds = runners.filter(({ crate }) => crate === 'cowshed-cli').map(({ id }) => id);
    expect(coreIds).toHaveLength(16);
    expect(cliIds.length).toBeGreaterThan(0);
    const indexed = indexedRepositoryFiles();
    const outputs = representativeProducerOutputs(judged, new Set(indexed));
    const script = hashScript(runners, REQUIRED_PRODUCER_FAMILIES);
    await withNxFixture('cache-key-law-diag-', async ({ workspace }) => {
      await materializeWorkspaceView(REPOSITORY, workspace, indexed, outputs);
      const before = parseColdHashRun(await runInRepositoryNx(script, workspace));
      assertProducerFamiliesExpanded(before);
      await writeFile(
        join(workspace, DIAGNOSTICS_RELATIVE_PATH),
        '{"pinned_case":["error[E0603]: changed diagnostic verdict"]}\n',
      );
      const after = parseColdHashRun(await runInRepositoryNx(script, workspace));
      assertProducerFamiliesExpanded(after);
      const changedCore = coreIds.filter((id) => before.hashes[id]?.value !== after.hashes[id]?.value);
      const changedCli = cliIds.filter((id) => before.hashes[id]?.value !== after.hashes[id]?.value);
      expect(changedCore).toEqual(coreIds);
      expect(changedCli).toEqual([]);
    });
  });

  it('(c2) a barrier-controlled external unlink and republish of diagnostics.json between Child 1 and Child 2 cannot change the pinned view hashes', async () => {
    const judged = await judgedRunners();
    const runners = judged.map(({ runner }) => runner);
    const indexed = indexedRepositoryFiles();
    const outputs = representativeProducerOutputs(judged, new Set(indexed));
    const script = hashScript(runners, REQUIRED_PRODUCER_FAMILIES);
    await withNxFixture('cache-key-law-live-', async ({ workspace: liveCheckout }) => {
      await materializeWorkspaceView(REPOSITORY, liveCheckout, indexed, outputs);
      await withNxFixture('cache-key-law-pinned-', async ({ workspace: pinnedView }) => {
        await materializeWorkspaceView(liveCheckout, pinnedView, indexed, outputs);
        const liveDiagnostics = join(liveCheckout, DIAGNOSTICS_RELATIVE_PATH);
        const pinnedDiagnostics = join(pinnedView, DIAGNOSTICS_RELATIVE_PATH);
        const pinnedBefore = await stat(pinnedDiagnostics);
        const liveBefore = await stat(liveDiagnostics);
        // Pinned view owns an independent inode (never hardlinked to the mutable source checkout).
        expect(pinnedBefore.ino).not.toBe(liveBefore.ino);
        const pinnedBytesBefore = await readFile(pinnedDiagnostics, 'utf8');

        const child1Done = Promise.withResolvers<void>();
        const externalRepublished = Promise.withResolvers<void>();
        const externalMutator = (async () => {
          await child1Done.promise;
          // Exact capability-probe.sh protocol: unlink before compile, then atomic rename on completion.
          await rm(liveDiagnostics);
          await expect(lstat(liveDiagnostics)).rejects.toThrow();
          const staging = `${liveDiagnostics}.republish`;
          await writeFile(staging, '{"pinned_case":["error[E0603]: live checkout republished"]}\n');
          await rename(staging, liveDiagnostics);
          externalRepublished.resolve();
        })();

        const first = parseColdHashRun(await runInRepositoryNx(script, pinnedView));
        child1Done.resolve();
        await externalRepublished.promise;
        await externalMutator;
        const second = parseColdHashRun(await runInRepositoryNx(script, pinnedView));

        assertProducerFamiliesExpanded(first);
        assertProducerFamiliesExpanded(second);
        expect(diffColdHashes(first, second)).toEqual([]);
        expect((await stat(pinnedDiagnostics)).ino).toBe(pinnedBefore.ino);
        expect(await readFile(pinnedDiagnostics, 'utf8')).toBe(pinnedBytesBefore);
      });
    });
  });

  it('groups diverging cold hash components by affected runner IDs without leaking raw env values', () => {
    const base: ColdHashRun = {
      hashes: {
        'cowshed:cargo-test-cowshed-core-1': {
          value: 'h1',
          command: 'cargo test',
          nodes: {
            '**/capability-probe/diagnostics.json:out': 'aaa',
            'env:SECRET_TOKEN': 'env-sha256:111',
          },
        },
        'cowshed:cargo-test-cowshed-core-2': {
          value: 'h2',
          command: 'cargo test',
          nodes: {
            '**/capability-probe/diagnostics.json:out': 'aaa',
            'env:SECRET_TOKEN': 'env-sha256:111',
          },
        },
        'cowshed:cargo-test-cowshed-cli-1': {
          value: 'h3',
          command: 'cargo test',
          nodes: { 'env:SECRET_TOKEN': 'env-sha256:111' },
        },
      },
      expanded: {},
    };
    const diverged: ColdHashRun = {
      hashes: {
        'cowshed:cargo-test-cowshed-core-1': {
          value: 'h1-diff',
          command: 'cargo test',
          nodes: {
            '**/capability-probe/diagnostics.json:out': 'bbb',
            'env:SECRET_TOKEN': 'env-sha256:111',
          },
        },
        'cowshed:cargo-test-cowshed-core-2': {
          value: 'h2-diff',
          command: 'cargo test',
          nodes: {
            '**/capability-probe/diagnostics.json:out': 'bbb',
            'env:SECRET_TOKEN': 'env-sha256:111',
          },
        },
        'cowshed:cargo-test-cowshed-cli-1': {
          value: 'h3',
          command: 'cargo test',
          nodes: { 'env:SECRET_TOKEN': 'env-sha256:111' },
        },
      },
      expanded: {},
    };
    expect(diffColdHashes(base, diverged)).toEqual([
      'component **/capability-probe/diagnostics.json:out: first=aaa vs second=bbb (2 runners: cowshed:cargo-test-cowshed-core-1, cowshed:cargo-test-cowshed-core-2)',
    ]);
  });
});

describe('the judge, on a graph that plants each violation', () => {
  const typescriptOutput = { dependentTasksOutputFiles: '**/dist/ts/**/*.js', transitive: true };
  const addon = { dependentTasksOutputFiles: '**/*.node', transitive: true };
  const owner = (inputs: TargetConfiguration['inputs']): ProjectGraph => ({
    nodes: {
      owner: {
        name: 'owner',
        type: 'lib',
        data: {
          root: 'owner',
          targets: {
            'tsc-js': {
              executor: TYPESCRIPT_EMIT,
              options: { tsConfig: 'tsconfig.lib.json' },
              outputs: ['{projectRoot}/dist/ts'],
            },
            'napi-native': {
              executor: 'nx:run-commands',
              options: { command: 'napi build --platform --no-js --dts owner.darwin-arm64.d.ts' },
              outputs: ['{projectRoot}/.cache/native-dev/'],
            },
            'cargo-test-owner': {
              executor: BOUNDED_EXEC,
              options: { command: 'cargo --frozen nextest run' },
              dependsOn: ['napi-native', 'tsc-js'],
              inputs,
            },
          },
        },
      },
    },
    dependencies: { owner: [] },
  });
  const runner: Runner = { project: 'owner', target: 'cargo-test-owner', id: 'owner:cargo-test-owner', crate: 'owner' };
  const readsAddon: RuntimeRead = {
    crates: ['owner'],
    producer: { project: 'owner', target: 'napi-native' },
    glob: '**/*.node',
    evidence: 'a test of the fixture loads the addon',
  };

  it('names the TypeScript output a Rust runner keys without reading it', () => {
    const judged = judge(owner([addon, typescriptOutput]), runner, {}, [readsAddon]);
    expect([judged.keyedTs, judged.keyedOther, judged.unkeyed]).toEqual([['owner:tsc-js'], [], []]);
  });

  it('is silent when the runner keys only the addon it reads', () => {
    const judged = judge(owner([addon]), runner, {}, [readsAddon]);
    expect([judged.keyedTs, judged.keyedOther, judged.unkeyed]).toEqual([[], [], []]);
  });

  it('names an addon the runner keys without reading it, as another language', () => {
    const judged = judge(owner([addon]), runner, {}, []);
    expect([judged.keyedTs, judged.keyedOther, judged.unkeyed]).toEqual([[], ['owner:napi-native'], []]);
  });

  it('names an addon the runner reads and its key leaves out', () => {
    const judged = judge(owner([typescriptOutput]), runner, {}, [readsAddon]);
    expect(judged.unkeyed).toEqual(['owner:napi-native']);
  });

  it('finds the addon a cargo-zigbuild producer writes, as the Linux host builds it', () => {
    const linux = owner([addon]);
    const targets = linux.nodes.owner?.data.targets ?? {};
    targets['napi-x64-linux'] = {
      executor: CARGO_ZIGBUILD,
      options: { output: '{projectRoot}/.cache/native-dev/owner.linux-x64-gnu.node' },
      outputs: ['{options.output}/../'],
    };
    targets['napi-native'] = { executor: 'nx:noop', outputs: [], dependsOn: ['napi-x64-linux'] };
    const judged = judge(linux, runner, {}, [readsAddon]);
    expect([judged.keyedTs, judged.keyedOther, judged.unkeyed]).toEqual([[], [], []]);
  });
});

describe('the cache-key model, on its enumerated corpus and its seeded draws', () => {
  const draws = <A>(seed: bigint, count: number, draw: (rng: model.Rng) => A): A[] => {
    const rng = new model.Rng(seed);
    return Array.from({ length: count }, () => draw(rng));
  };
  const failures = <A extends unknown[]>(
    name: string,
    rows: readonly A[],
    law: (...args: A) => [boolean, string],
  ): string[] =>
    rows.flatMap((row, index) => {
      const [holds, shown] = law(...row);
      return holds ? [] : [`${name} ${index}: ${shown}`];
    });
  const length = model.PROP_LEN_KEY_COMPLETE;
  const graph = (rng: model.Rng): [model.List<model.Tgt>] => [model.gen_ListTgt(rng, length)];
  const inputs = (rng: model.Rng): [model.List<model.Item>, model.List<model.Row>, model.List<model.Row>] => [
    model.gen_ListItem(rng, length),
    model.gen_ListRow(rng, length),
    model.gen_ListRow(rng, length),
  ];
  const checkouts = (
    rng: model.Rng,
  ): [model.List<model.Tgt>, model.Tgt, model.List<model.Row>, model.List<model.Row>] => [
    model.gen_ListTgt(rng, length),
    model.gen_Tgt(rng, length),
    model.gen_ListRow(rng, length),
    model.gen_ListRow(rng, length),
  ];

  it('holds the three laws on every graph the inference builds', () => {
    expect([
      ...failures(
        'rust_key_has_no_ts_output',
        [
          ...model.corpus_rust_key_has_no_ts_output(),
          ...draws(model.SEED_RUST_KEY_HAS_NO_TS_OUTPUT, model.PROPS_RUST_KEY_HAS_NO_TS_OUTPUT, graph),
        ],
        model.law_rust_key_has_no_ts_output,
      ),
      ...failures(
        'key_has_only_reads',
        [
          ...model.corpus_key_has_only_reads(),
          ...draws(model.SEED_KEY_HAS_ONLY_READS, model.PROPS_KEY_HAS_ONLY_READS, graph),
        ],
        model.law_key_has_only_reads,
      ),
      ...failures(
        'key_complete',
        [...model.corpus_key_complete(), ...draws(model.SEED_KEY_COMPLETE, model.PROPS_KEY_COMPLETE, graph)],
        model.law_key_complete,
      ),
    ]).toEqual([]);
  });

  it('holds the key a function of its input bytes, and moving with them', () => {
    expect([
      ...failures('key_is_pure', draws(model.SEED_KEY_IS_PURE, model.PROPS_KEY_IS_PURE, inputs), model.law_key_is_pure),
      ...failures(
        'key_moves_with_input',
        draws(model.SEED_KEY_MOVES_WITH_INPUT, model.PROPS_KEY_MOVES_WITH_INPUT, inputs),
        model.law_key_moves_with_input,
      ),
      ...failures(
        'unchanged_tree_runs_nothing',
        draws(model.SEED_UNCHANGED_TREE_RUNS_NOTHING, model.PROPS_UNCHANGED_TREE_RUNS_NOTHING, checkouts),
        model.law_unchanged_tree_runs_nothing,
      ),
      ...failures(
        'changed_input_changes_key',
        draws(model.SEED_CHANGED_INPUT_CHANGES_KEY, model.PROPS_CHANGED_INPUT_CHANGES_KEY, checkouts),
        model.law_changed_input_changes_key,
      ),
      ...failures('key_can_differ', model.corpus_key_can_differ(), model.law_key_can_differ),
    ]).toEqual([]);
  });

  it('holds the plugin observer refuted on its three-target graph, and the definedness companions', () => {
    expect([
      ...failures('observer_key_refuted', model.corpus_observer_key_refuted(), model.law_observer_key_refuted),
      ...failures(
        'observer_key_sound_when_read',
        model.corpus_observer_key_sound_when_read(),
        model.law_observer_key_sound_when_read,
      ),
      ...failures(
        'inferred_runner_keys_what_it_reads',
        model.corpus_inferred_runner_keys_what_it_reads(),
        model.law_inferred_runner_keys_what_it_reads,
      ),
      ...failures('key_complete_can_fail', model.corpus_key_complete_can_fail(), model.law_key_complete_can_fail),
    ]).toEqual([]);
  });

  it('stops neutral executor paths without hiding a new keyed path to the same module', () => {
    const len = executor.PROP_LEN_CUT_DOES_NOT_HIDE_OTHER_PATHS;
    expect([
      ...failures(
        'neutral_stops_path',
        draws<Parameters<typeof executor.law_neutral_stops_path>>(
          executor.SEED_NEUTRAL_STOPS_PATH,
          executor.PROPS_NEUTRAL_STOPS_PATH,
          (rng) => [executor.gen_ListBool(rng, len), executor.gen_ListBool(rng, len)],
        ),
        executor.law_neutral_stops_path,
      ),
      ...failures(
        'cut_does_not_hide_other_paths',
        draws<Parameters<typeof executor.law_cut_does_not_hide_other_paths>>(
          executor.SEED_CUT_DOES_NOT_HIDE_OTHER_PATHS,
          executor.PROPS_CUT_DOES_NOT_HIDE_OTHER_PATHS,
          (rng) => [
            executor.gen_ListBool(rng, len),
            executor.gen_ListBool(rng, len),
            executor.gen_ListListBool(rng, len),
          ],
        ),
        executor.law_cut_does_not_hide_other_paths,
      ),
    ]).toEqual([]);

    const stopped = list([true, false]);
    const open = list([false, false]);
    expect(executor.closure_keys(list([stopped]))).toBe(false);
    expect(executor.closure_keys(list([stopped, open]))).toBe(true);
    expect(executor.closure_keys(list([open, stopped]))).toBe(true);
  });
});
