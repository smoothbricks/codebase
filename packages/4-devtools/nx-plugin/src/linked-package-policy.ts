import { createHash } from 'node:crypto';
import { existsSync, lstatSync, readdirSync, readFileSync, readlinkSync, realpathSync, statSync } from 'node:fs';
import { dirname, isAbsolute, join, posix, relative, resolve } from 'node:path';
import { Minimatch } from 'minimatch';
import type { NxJsonConfiguration, ProjectGraph, ProjectGraphProjectNode } from 'nx/src/devkit-exports.js';
import { getNamedInputs } from 'nx/src/hasher/task-hasher.js';
import { parseJson } from 'nx/src/utils/json.js';
import type { PackageJson } from 'nx/src/utils/package-json.js';
import { runtimeInput, shellWord } from './runtime-input.js';
import { isRecord } from './type-guards.js';

/** Named input a task declaring its own externals references to key pinned linked packages' dependency closures. */
export const LINKED_CLOSURE_INPUT = 'linkedPackageClosure';

/** A package a developer may link via `smoo.developerLinks`, and which named inputs carry its digest. */
export interface LinkedPackageSpec {
  readonly name: string;
  /** The named input defined on projects reaching this package. */
  readonly input: string;
  /** Shared inputs carrying `input` (empty for dedicated tools keyed only by directly declaring projects). */
  readonly namedIn: readonly string[];
  /** Custom runtime command printing this package's digest when declared in `smoo.developerLinks`; defaults to `smoo-nx-linked-package-files`. */
  readonly digestCommand?: string;
}

/** What one scope's `node_modules/<package>` entry holds. */
export type PackageBinding =
  | { readonly kind: 'store'; readonly install: string; readonly version: string }
  | { readonly kind: 'link'; readonly target: string };

export interface LinkFacts {
  readonly manifest: string;
  readonly declared: ReadonlySet<string>;
  readonly bindings: ReadonlyMap<string, ReadonlyMap<string, PackageBinding>>;
  readonly lockfile: string;
  readonly lockKeys: ReadonlySet<string>;
  /** Packages whose pinned install must map to a unique top-level `bun.lock` `packages.<name>` entry. */
  readonly lockEntryPackages: ReadonlySet<string>;
}

export type LinkState =
  | {
      readonly kind: 'pinned';
      readonly scopes: readonly string[];
      readonly installs: readonly string[];
      readonly versions: readonly string[];
    }
  | { readonly kind: 'declared' };

export class UndeclaredLinkError extends Error {
  readonly packageName: string;
  readonly target: string;
  readonly manifest: string;

  constructor(packageName: string, target: string, manifest: string) {
    super(`${packageName} is linked to ${target} outside smoo.developerLinks; declare it in ${manifest} or unlink`);
    this.name = 'UndeclaredLinkError';
    this.packageName = packageName;
    this.target = target;
    this.manifest = manifest;
  }
}

export class UnkeyedLockEntryError extends Error {
  readonly packageName: string;

  constructor(packageName: string, reason: string, lockfile: string) {
    super(`${packageName} cannot be keyed by its ${lockfile} entry: ${reason}`);
    this.name = 'UnkeyedLockEntryError';
    this.packageName = packageName;
  }
}

export type LinkVerdict =
  | { readonly kind: 'keyed'; readonly states: ReadonlyMap<string, LinkState> }
  | { readonly kind: 'refused'; readonly error: UndeclaredLinkError | UnkeyedLockEntryError };

export type LinkedPackageInput =
  | { readonly runtime: string }
  | { readonly externalDependencies: string[] }
  | { readonly json: string; readonly fields: string[] };

export type LinkedPackageNamedInputs = Record<string, LinkedPackageInput[]>;

export interface PackageManifestDeps {
  readonly name: string | undefined;
  readonly dependencies: ReadonlySet<string>;
}

const LINKED_FILES_BIN = 'node node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-linked-package-files.js';

export function defaultLinkedFilesCommand(packageName: string): { readonly runtime: string } {
  return runtimeInput(`${LINKED_FILES_BIN} ${shellWord(packageName)}`);
}

/** A package's own top-level `bun.lock` entry (version, dependency pins, integrity). */
export function lockEntryInput(name: string): LinkedPackageInput {
  return { json: '{workspaceRoot}/bun.lock', fields: [`packages.${name}`] };
}

function lockEntryRefusal(name: string, installs: number, lockKeys: ReadonlySet<string>): string | undefined {
  if (installs !== 1) return `its scopes install ${installs} store entries, and one top-level entry names only one`;
  if (name.includes('.')) return 'its name holds a ".", which a json field path would split';
  if (!lockKeys.has(name)) return `no top-level "${name}" entry`;
  const nested = [...lockKeys].filter((key) => key.endsWith(`/${name}`));
  if (nested.length > 0) return `bun.lock also holds ${nested.join(', ')}`;
  return undefined;
}

/** Judge every tracked package's link state from disk facts, failing closed on undeclared symlinks or unkeyable lock entries. */
export function judgeLinkStates(facts: LinkFacts): LinkVerdict {
  const states = new Map<string, LinkState>();
  for (const [name, bindings] of facts.bindings) {
    if (facts.declared.has(name)) {
      states.set(name, { kind: 'declared' });
      continue;
    }
    const scopes = [...bindings.keys()].sort();
    const installs = new Set<string>();
    const versions = new Set<string>();
    for (const scope of scopes) {
      const binding = bindings.get(scope);
      if (binding === undefined) continue;
      if (binding.kind === 'link') {
        return { kind: 'refused', error: new UndeclaredLinkError(name, binding.target, facts.manifest) };
      }
      installs.add(binding.install);
      versions.add(binding.version);
    }
    if (facts.lockEntryPackages.has(name) && scopes.length > 0) {
      const refusal = lockEntryRefusal(name, installs.size, facts.lockKeys);
      if (refusal !== undefined) {
        return { kind: 'refused', error: new UnkeyedLockEntryError(name, refusal, facts.lockfile) };
      }
    }
    states.set(name, { kind: 'pinned', scopes, installs: [...installs].sort(), versions: [...versions].sort() });
  }
  return { kind: 'keyed', states };
}

/** Extract the package names declared in root `package.json`'s `smoo.developerLinks`. */
export function declaredDeveloperLinks(manifest: unknown): ReadonlySet<string> {
  const smoo = isRecord(manifest) ? manifest.smoo : undefined;
  const links = isRecord(smoo) ? smoo.developerLinks : undefined;
  return new Set(isRecord(links) ? Object.keys(links) : []);
}

/** Inspect `scope`'s `node_modules/<name>` under `root` to distinguish Bun store installs from developer symlinks. */
export function packageBindingAt(root: string, scope: string, name: string): PackageBinding | undefined {
  const entry = join(root, scope, 'node_modules', name);
  const stats = lstatSync(entry, { throwIfNoEntry: false });
  if (stats === undefined) return undefined;
  const store = (install: string): PackageBinding => {
    const manifest: unknown = parseJson(readFileSync(join(root, install, 'package.json'), 'utf8'));
    const version = isRecord(manifest) ? manifest.version : undefined;
    if (typeof version !== 'string') throw new Error(`${join(install, 'package.json')} names no version`);
    return { kind: 'store', install, version };
  };
  if (!stats.isSymbolicLink()) return store(join(scope, 'node_modules', name));
  const target = resolve(dirname(entry), readlinkSync(entry));
  const inStore = relative(join(root, 'node_modules', '.bun'), target);
  return inStore !== '' && inStore !== '..' && !inStore.startsWith('../') && !isAbsolute(inStore)
    ? store(relative(root, target))
    : { kind: 'link', target };
}

/** Top-level keys under `packages` in `root/bun.lock`. */
export function lockPackageKeys(root: string): ReadonlySet<string> {
  const path = join(root, 'bun.lock');
  if (!existsSync(path)) return new Set();
  const lock: unknown = parseJson(readFileSync(path, 'utf8'));
  const packages = isRecord(lock) ? lock.packages : undefined;
  return new Set(isRecord(packages) ? Object.keys(packages) : []);
}

export function collectLinkFacts(
  root: string,
  scopes: Iterable<string>,
  packages: Iterable<string>,
  manifest: unknown,
): LinkFacts {
  const everyScope = [...new Set(['.', ...scopes])];
  const everyPackage = [...new Set(packages)];
  const bindings = new Map<string, Map<string, PackageBinding>>();
  for (const name of everyPackage) {
    const held = new Map<string, PackageBinding>();
    for (const scope of everyScope) {
      const binding = packageBindingAt(root, scope, name);
      if (binding !== undefined) held.set(scope, binding);
    }
    bindings.set(name, held);
  }
  return {
    manifest: join(root, 'package.json'),
    declared: declaredDeveloperLinks(manifest),
    bindings,
    lockfile: join(root, 'bun.lock'),
    lockKeys: lockPackageKeys(root),
    lockEntryPackages: new Set(everyPackage),
  };
}

export function manifestDepsOf(json: PackageJson): PackageManifestDeps {
  return {
    name: json.name,
    dependencies: new Set([
      ...Object.keys(json.dependencies ?? {}),
      ...Object.keys(json.devDependencies ?? {}),
      ...Object.keys(json.peerDependencies ?? {}),
      ...Object.keys(json.optionalDependencies ?? {}),
    ]),
  };
}

/** Fixpoint reachability of `linked` package names across workspace `package.json` dependency edges. */
export function linkedPackagesReached(
  manifests: ReadonlyMap<string, PackageManifestDeps>,
  linked: ReadonlySet<string>,
): ReadonlyMap<string, ReadonlySet<string>> {
  const byName = new Map<string, string>();
  for (const [path, manifest] of manifests) {
    if (manifest.name !== undefined) byName.set(manifest.name, path);
  }
  const reached = new Map<string, Set<string>>();
  for (const [path, manifest] of manifests) {
    reached.set(path, new Set([...manifest.dependencies].filter((dependency) => linked.has(dependency))));
  }
  for (let changed = true; changed;) {
    changed = false;
    for (const [path, manifest] of manifests) {
      const own = reached.get(path);
      if (own === undefined) throw new Error(`no reach recorded for ${path}`);
      for (const dependency of manifest.dependencies) {
        const target = byName.get(dependency);
        const theirs = target === undefined ? undefined : reached.get(target);
        if (theirs === undefined) continue;
        for (const name of theirs) {
          if (own.has(name)) continue;
          own.add(name);
          changed = true;
        }
      }
    }
  }
  return reached;
}

/** Build the per-project namedInputs for `reached` linked packages given their judged `states`. */
export function linkedPackageInputs(
  reached: readonly LinkedPackageSpec[],
  states: ReadonlyMap<string, LinkState>,
): LinkedPackageNamedInputs {
  const definitions: LinkedPackageNamedInputs = {};
  for (const linked of reached) {
    const state = states.get(linked.name);
    if (state === undefined) throw new Error(`no link state for linked package ${linked.name}`);
    if (state.kind === 'pinned' && state.scopes.length === 0) continue;
    const input: LinkedPackageInput =
      state.kind === 'declared'
        ? linked.digestCommand !== undefined
          ? { runtime: linked.digestCommand }
          : defaultLinkedFilesCommand(linked.name)
        : lockEntryInput(linked.name);
    const defined = definitions[linked.input] ?? [];
    if (!defined.some((known) => JSON.stringify(known) === JSON.stringify(input))) defined.push(input);
    definitions[linked.input] = defined;
  }
  return definitions;
}

/** Build `linkedPackageClosure` keying each pinned version of shared linked packages. */
export function linkedClosureInputs(
  reached: readonly LinkedPackageSpec[],
  states: ReadonlyMap<string, LinkState>,
): LinkedPackageNamedInputs {
  let nodes: Set<string> | undefined;
  for (const linked of reached) {
    if (linked.namedIn.length === 0) continue;
    nodes ??= new Set();
    const state = states.get(linked.name);
    if (state === undefined) throw new Error(`no link state for linked package ${linked.name}`);
    if (state.kind === 'pinned') for (const version of state.versions) nodes.add(`npm:${linked.name}@${version}`);
  }
  if (nodes === undefined) return {};
  return { [LINKED_CLOSURE_INPUT]: nodes.size === 0 ? [] : [{ externalDependencies: [...nodes].sort() }] };
}

function namesInput(nx: NxJsonConfiguration, node: ProjectGraphProjectNode, carrying: string, input: string): boolean {
  const namedInputs = new Map<string, readonly unknown[]>();
  for (const [key, value] of Object.entries(getNamedInputs(nx, node))) {
    if (Array.isArray(value)) namedInputs.set(key, value);
  }
  const seen = new Set<string>();
  const pending = [carrying];
  while (pending.length > 0) {
    const name = pending.pop();
    if (name === undefined || seen.has(name)) continue;
    seen.add(name);
    for (const entry of namedInputs.get(name) ?? []) {
      if (entry === input) return true;
      if (typeof entry === 'string' && namedInputs.has(entry)) pending.push(entry);
    }
  }
  return false;
}

function isLinkedExternalNode(target: string, name: string): boolean {
  return target === `npm:${name}` || target.startsWith(`npm:${name}@`);
}

export function linkedPackagesInGraphClosure(
  packages: readonly LinkedPackageSpec[],
  graph: ProjectGraph,
  project: string,
): LinkedPackageSpec[] {
  const visited = new Set<string>();
  const pending = [project];
  const reached = new Set<string>();
  for (let next = pending.pop(); next !== undefined; next = pending.pop()) {
    if (visited.has(next)) continue;
    visited.add(next);
    for (const { target } of graph.dependencies[next] ?? []) {
      const external = packages.find(({ name }) => isLinkedExternalNode(target, name));
      if (external !== undefined) {
        if (next === project || external.namedIn.length > 0) reached.add(external.name);
      } else if (graph.nodes[target] !== undefined) {
        pending.push(target);
      }
    }
  }
  return packages.filter(({ name }) => reached.has(name));
}

function owningProjectNode(graph: ProjectGraph, file: string): ProjectGraphProjectNode | undefined {
  let owner: ProjectGraphProjectNode | undefined;
  for (const node of Object.values(graph.nodes)) {
    const root = node.data.root;
    const inside = root === '.' || file === root || file.startsWith(`${root}/`);
    if (inside && (owner === undefined || root.length > owner.data.root.length)) owner = node;
  }
  return owner;
}

function undeclaredHop(
  packages: readonly LinkedPackageSpec[],
  graph: ProjectGraph,
  manifests: ReadonlyMap<string, PackageManifestDeps>,
  project: string,
  input: string,
): { readonly path: readonly string[]; readonly from: string; readonly to: string } | undefined {
  const parent = new Map<string, string | undefined>([[project, undefined]]);
  const queue = [project];
  for (let next = queue.shift(); next !== undefined; next = queue.shift()) {
    const edges = graph.dependencies[next] ?? [];
    if (
      edges.some(({ target }) =>
        packages.some((linked) => linked.input === input && isLinkedExternalNode(target, linked.name)),
      )
    ) {
      const path: string[] = [];
      for (let at: string | undefined = next; at !== undefined; at = parent.get(at)) path.unshift(at);
      for (const [index, from] of path.entries()) {
        const to = path[index + 1];
        const target = to === undefined ? undefined : manifests.get(to)?.name;
        if (to !== undefined && (target === undefined || manifests.get(from)?.dependencies.has(target) !== true)) {
          return { path, from, to };
        }
      }
      return undefined;
    }
    for (const { target } of edges) {
      if (graph.nodes[target] === undefined || parent.has(target)) continue;
      parent.set(target, next);
      queue.push(target);
    }
  }
  return undefined;
}

/**
 * Audit that every linked package keys exactly the projects whose Nx graph closure reaches it, that carrying inputs
 * keep referencing the linked namedInput, and that no project imports a linked package missing from its closure.
 */
export function linkedPackageScopeFaults(
  packages: readonly LinkedPackageSpec[],
  states: ReadonlyMap<string, LinkState>,
  graph: ProjectGraph,
  nx: NxJsonConfiguration,
  importers: ReadonlyMap<string, readonly string[]>,
  manifests: ReadonlyMap<string, PackageManifestDeps>,
): string[] {
  const faults: string[] = [];
  const linkedInputNames = [...new Set(packages.map(({ input }) => input))];
  for (const node of Object.values(graph.nodes)) {
    const reached = linkedPackagesInGraphClosure(packages, graph, node.name);
    const expected = linkedPackageInputs(reached, states);
    const before = faults.length;
    for (const input of linkedInputNames) {
      const want = expected[input] ?? [];
      const defined = node.data.namedInputs?.[input] ?? [];
      if (JSON.stringify(defined) === JSON.stringify(want)) continue;
      const keyed = reached.filter((linked) => linked.input === input);
      const hop = defined.length === 0 ? undeclaredHop(packages, graph, manifests, node.name, input) : undefined;
      const names = keyed.map(({ name }) => name).join(', ');
      faults.push(
        hop === undefined
          ? `${node.name}: ${input} ${defined.length === 0 ? 'is empty' : 'is defined'} but the project graph ` +
              `${keyed.length === 0 ? 'reaches no package it keys' : `reaches ${names}`} from it.`
          : `${node.name}: the project graph reaches ${names} from it through ${hop.path.join(' -> ')}, but ${hop.from} ` +
              `does not declare ${manifests.get(hop.to)?.name ?? hop.to} in its package.json. Declare ` +
              `${manifests.get(hop.to)?.name ?? hop.to} as a dependency of ${hop.from}.`,
      );
    }
    const closure = linkedClosureInputs(reached, states)[LINKED_CLOSURE_INPUT];
    const definedClosure = node.data.namedInputs?.[LINKED_CLOSURE_INPUT];
    if (faults.length === before && JSON.stringify(definedClosure) !== JSON.stringify(closure)) {
      faults.push(
        `${node.name}: ${LINKED_CLOSURE_INPUT} is ${JSON.stringify(definedClosure ?? null)} but the project graph ` +
          `derives ${JSON.stringify(closure ?? null)}.`,
      );
    }
    for (const linked of reached) {
      for (const carrying of linked.namedIn) {
        if (!namesInput(nx, node, carrying, linked.input)) {
          faults.push(
            `${node.name}: reaches ${linked.name} but its \`${carrying}\` input does not name \`${linked.input}\`. ` +
              `Add \`${linked.input}\` to the \`${carrying}\` the project redefines.`,
          );
        }
      }
    }
  }
  for (const [name, files] of importers) {
    for (const file of files) {
      const owner = owningProjectNode(graph, file);
      if (owner === undefined) continue;
      if (!linkedPackagesInGraphClosure(packages, graph, owner.name).some((reached) => reached.name === name)) {
        faults.push(
          `${owner.name}: ${file} imports ${name} but ${owner.name}'s dependency closure does not include it. ` +
            `Declare ${name} in ${owner.data.root}/package.json.`,
        );
      }
    }
  }
  return faults;
}

function walkFiles(directory: string, base = ''): string[] {
  const results: string[] = [];
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    if (entry.name === 'node_modules') continue;
    const rel = base === '' ? entry.name : `${base}/${entry.name}`;
    const full = join(directory, entry.name);
    if (entry.isDirectory()) results.push(...walkFiles(full, rel));
    else if (entry.isFile()) results.push(rel);
  }
  return results;
}

/** List the package-relative published files of a package directory according to its `package.json#files` rules. */
export function publishedPackageFiles(directory: string): string[] {
  const manifest: unknown = JSON.parse(readFileSync(join(directory, 'package.json'), 'utf8'));
  if (!isRecord(manifest)) throw new Error(`${directory}/package.json is not an object`);
  const entries = Array.isArray(manifest.files) ? manifest.files : ['**/*'];
  const include: Minimatch[] = [];
  const exclude: Minimatch[] = [];
  for (const entry of entries) {
    if (typeof entry !== 'string') throw new Error(`${directory}/package.json files holds a non-string entry`);
    if (entry.startsWith('!')) {
      exclude.push(new Minimatch(entry.slice(1), { dot: true }));
    } else if (/[*?[{]/.test(entry)) {
      include.push(new Minimatch(entry, { dot: true }));
    } else if (existsSync(join(directory, entry)) && statSync(join(directory, entry)).isDirectory()) {
      include.push(new Minimatch(`${entry}/**/*`, { dot: true }));
    } else {
      include.push(new Minimatch(entry, { dot: true }));
    }
  }
  const files = new Set<string>(['package.json']);
  for (const file of walkFiles(directory)) {
    if (include.some((glob) => glob.match(file)) && !exclude.some((glob) => glob.match(file))) {
      files.add(file);
    }
  }
  return [...files].sort();
}

function workspaceScopes(root: string): string[] {
  const manifest: unknown = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
  if (!isRecord(manifest)) throw new Error(`${root}/package.json is not an object`);
  const declared = manifest.workspaces;
  const patterns = Array.isArray(declared) ? declared : isRecord(declared) ? declared.packages : [];
  if (!Array.isArray(patterns)) throw new Error(`${root}/package.json workspaces is neither a list nor { packages }`);
  const found = new Set<string>(['.']);
  const matchers = patterns.map((pattern) => {
    if (typeof pattern !== 'string') throw new Error(`${root}/package.json names a workspace that is not a string`);
    return new Minimatch(`${pattern.replace(/\/+$/, '')}/package.json`, { dot: true });
  });
  const walkScopes = (dir: string, rel: string): void => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      if (entry.name === 'node_modules' || entry.name === '.git' || entry.name === 'target' || entry.name === '.nx') {
        continue;
      }
      const nextRel = rel === '' ? entry.name : `${rel}/${entry.name}`;
      const full = join(dir, entry.name);
      if (entry.isFile() && entry.name === 'package.json') {
        if (matchers.some((matcher) => matcher.match(nextRel))) {
          found.add(posix.dirname(nextRel));
        }
      } else if (entry.isDirectory()) {
        walkScopes(full, nextRel);
      }
    }
  };
  if (matchers.length > 0) walkScopes(root, '');
  return [...found].sort();
}

/** Compute one deterministic SHA-256 digest of every published file of `packageNames` across all workspace scopes. */
export function linkedPackageFilesDigest(root: string, packageNames: readonly string[]): string {
  const lines: string[] = [];
  const scopes = workspaceScopes(root);
  for (const name of packageNames) {
    let resolvedAny = false;
    for (const scope of scopes) {
      const link = join(root, scope, 'node_modules', name);
      if (!existsSync(link)) continue;
      resolvedAny = true;
      const directory = realpathSync(link);
      for (const file of publishedPackageFiles(directory)) {
        const digest = createHash('sha256')
          .update(readFileSync(join(directory, file)))
          .digest('hex');
        lines.push(`${scope}\0${name}\0${file}\0${digest}`);
      }
    }
    if (!resolvedAny) lines.push(`${name}\0absent`);
  }
  lines.sort();
  return createHash('sha256').update(lines.join('\n')).digest('hex');
}
