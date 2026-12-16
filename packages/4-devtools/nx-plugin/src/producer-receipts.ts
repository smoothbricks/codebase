import { createHash, randomUUID } from 'node:crypto';
import {
  existsSync,
  lstatSync,
  mkdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { createRequire } from 'node:module';
import { delimiter, dirname, join, resolve } from 'node:path';
import type { NxJsonConfiguration } from 'nx/src/config/nx-json';
import type { ProjectGraph } from 'nx/src/config/project-graph';
import type { Task, TaskGraph } from 'nx/src/config/task-graph';
import type { expandOutputs } from 'nx/src/native';
import type { PostTasksExecutionContext, PreTasksExecutionContext } from 'nx/src/project-graph/plugins/public-api';
import type { readModulePackageJsonWithoutFallbacks } from 'nx/src/utils/package-json';
import typia from 'typia';
import {
  captureProducerSource,
  captureProducerSources,
  producerOutputPaths,
  type ProducerSourceWitness,
  providerReceipt,
  type ReceiptEvidence,
  receiptNode,
  removeOrphanedOutputs,
} from './ensure-built-receipt.js';
import {
  censusFileHashes,
  type CensusRead,
  censusStart,
  expandPublicationSelection,
  formatNodeDeltas,
  graphInstallationCensus,
  movedNodeDeltas,
  type NodeDelta,
  type NodeDeltaEvidence,
  nodeStamp,
  type NodeWitness,
  parseNodeStamp,
  type PublicationSelection,
  type PublicationSpec,
  readInstallationCensus,
  roleDirectoryMembers,
  sortedNameDiff,
  type StampFields,
  type WitnessRole,
  workspaceSnapshot,
  writeWitness,
} from './ensure-built-witness.js';
import {
  createWorkspaceNxRequire,
  type EnsureBuiltOutputReceipt,
  type EnsureBuiltProducerReceipt,
  type EnsureBuiltProducerTool,
  type EnsureBuiltProducerToolNode,
  type EnsureBuiltReceipt,
  parseTargetSelector,
  providerInputProof,
  selectorTaskId,
} from './ensure-built.js';
import { graphInputContractIdentity, type GraphInputContractProof } from './graph-input-contract.js';

export interface ProducerReceiptsOptions {
  readonly producerReceipts?: { readonly targets: readonly string[] };
}
/**
 * Where a checkout keeps its producer records, relative to its root: in its own source tree, never in Nx's
 * workspace-data. Under cowshed that directory is build state on the checkout's build volume
 * (specs/cowshed/16_build_volumes.md), and a consumer's read grant of the provider checkout does not reach a volume
 * the checkout only links to (specs/cowshed/04_sandbox.md, "Read grants have one narrow meaning"), so a consumer
 * could never read the receipt it is asked to validate. The directory ignores itself (a `.gitignore` of `*` written
 * with its first record), so in any checkout git never tracks a record and Nx's file walk never hashes one: a record
 * is no source or input of the run that publishes it.
 */
export const PRODUCER_RECORDS = join('.cache', 'producer-receipts');
/**
 * The installation census the pre-task hook took last, in Nx's workspace-data beside the graph witness: a hash source
 * for the next census ({@link installedClosureTool}), never a proof and never part of a receipt.
 */
const PRODUCER_INSTALLATION_CENSUS = 'producer-installation-census.json';
interface ToolResolution {
  readonly name: string;
  readonly from: string;
  readonly target: string | null;
}
interface TargetBasis {
  readonly graph: TaskGraph;
  readonly source: ProducerSourceWitness;
}
interface RunBasis {
  readonly projectGraph: ProjectGraph;
  readonly nxJson: NxJsonConfiguration;
  readonly targets: ReadonlyMap<string, TargetBasis>;
  readonly tools: readonly EnsureBuiltProducerTool[];
  readonly toolNodes: readonly NodeWitness[];
}
type RunFrame = ReceiptEvidence<RunBasis> & {
  readonly rootIds: ReadonlyMap<string, string>;
  /** Targets whose canonical closure was scheduled in this run; `undefined` if pre-execution failed before selection. */
  readonly selectedTargets?: ReadonlySet<string>;
};
interface PublishedReceipt {
  readonly version: 2;
  readonly disposition: 'published';
  readonly receipt: EnsureBuiltReceipt;
  readonly projectGraph: ProjectGraph;
  readonly taskGraph: TaskGraph;
  readonly nxJson: NxJsonConfiguration;
}
/** Distinguishes legacy version 1 on-disk receipts (which predate tool stamps or witness roles) from corrupt contracts. */
interface LegacyPublishedReceiptHeader {
  readonly version: 1;
  readonly disposition: 'published';
  readonly receipt: {
    readonly producer: {
      readonly version: 1 | 2;
    };
  };
}
interface RefusedReceipt {
  readonly version: 1;
  readonly disposition: 'refused';
  readonly target: string;
  readonly detail: string;
}
type ProducerRecord = PublishedReceipt | RefusedReceipt;
const runs = new Map<string, RunFrame>();
function sha<T>(value: T): string {
  return createHash('sha256').update(JSON.stringify(value)).digest('hex');
}
function configured(options: ProducerReceiptsOptions | undefined): readonly string[] {
  return options?.producerReceipts?.targets ?? [];
}
/**
 * Where a record of `disposition` lives. A refusal has its own file beside the receipt, so a run that could not prove
 * its products never replaces the receipt an earlier run published: readers validate that receipt on its own evidence.
 */
function recordPath(root: string, target: string, disposition: ProducerRecord['disposition']): string {
  return join(
    root,
    PRODUCER_RECORDS,
    `producer-${disposition === 'published' ? 'receipt' : 'refusal'}-${sha(target)}.json`,
  );
}
function publish(root: string, target: string, record: ProducerRecord): ReceiptEvidence<true> {
  try {
    const path = recordPath(root, target, record.disposition);
    const records = dirname(path);
    mkdirSync(records, { recursive: true });
    if (!existsSync(join(records, '.gitignore'))) writeFileSync(join(records, '.gitignore'), '*\n');
    const temporary = `${path}.${randomUUID()}`;
    try {
      writeFileSync(temporary, JSON.stringify(record), { flag: 'wx', mode: 0o600 });
      renameSync(temporary, path);
    } finally {
      rmSync(temporary, { force: true });
    }
    // A receipt answers the refusal of any run before it.
    if (record.disposition === 'published') rmSync(recordPath(root, target, 'refused'), { force: true });
    return { ok: true, value: true };
  } catch (error) {
    if (error instanceof Error)
      return { ok: false, detail: `Cannot publish producer ${record.disposition} record: ${error.message}` };
    throw error;
  }
}
function same<L, R>(left: L, right: R): boolean {
  return JSON.stringify(left) === JSON.stringify(right);
}
/** The content witness a recorded tool node carries, without the producer census stamp it was read at. */
function toolContent(node: EnsureBuiltProducerToolNode): EnsureBuiltOutputReceipt {
  switch (node.type) {
    case 'file':
      return { path: node.path, type: 'file', mode: node.mode, sha256: node.sha256 };
    case 'symlink':
      return { path: node.path, type: 'symlink', mode: node.mode, linkText: node.linkText };
    case 'directory':
      return { path: node.path, type: 'directory', mode: node.mode, entries: node.entries, sha256: node.sha256 };
  }
}
/**
 * One tool node read for a producer receipt: its content witness together with its witness roles and the `NodeWitness`
 * stamp `census` observed for it, `unproven` included ({@link recordedStamp}).
 */
function toolNode(
  path: string,
  census: { readonly start: bigint; readonly observed: NodeWitness[] },
  roles: readonly WitnessRole[],
  recorded?: (path: string, stats: StampFields) => string | undefined,
  known?: CensusRead,
  publications?: ReadonlyMap<string, PublicationSelection>,
): EnsureBuiltProducerToolNode {
  const node = receiptNode(path, path, census, recorded, known, roles, publications);
  const witness = census.observed[census.observed.length - 1];
  if (witness === undefined || witness.path !== path) throw new Error(`Lost census stamp for tool node ${path}`);
  return { ...node, stamp: witness.stamp, roles };
}
/**
 * The hash a receipt's tool nodes recorded for each file whose recorded stamp is not `unproven`, while its current
 * stamp still equals that recorded stamp; otherwise `undefined`, and the caller reads the bytes. Mirrors
 * {@link censusFileHashes}: the stamp is the key, never a cheaper generation, and an unproven stamp is always re-read.
 */
function recordedToolHashes(
  nodes: readonly EnsureBuiltProducerToolNode[],
): (path: string, stats: StampFields) => string | undefined {
  const recorded = new Map<string, { readonly stamp: string; readonly sha256: string }>();
  for (const node of nodes) {
    if (node.type === 'file' && !node.stamp.endsWith(':unproven')) {
      recorded.set(node.path, { stamp: node.stamp, sha256: node.sha256 });
    }
  }
  return (path, stats) => {
    const entry = recorded.get(path);
    return entry !== undefined && entry.stamp === nodeStamp(stats) ? entry.sha256 : undefined;
  };
}
function toolPublicationSelections(
  tools: readonly EnsureBuiltProducerTool[],
  expand?: typeof expandOutputs,
): () => ReadonlyMap<string, PublicationSelection> {
  let cached: Map<string, PublicationSelection> | undefined;
  return () => {
    if (cached !== undefined) return cached;
    cached = new Map();
    const specs = tools.flatMap((tool) => tool.publications ?? []);
    if (specs.length === 0) return cached;
    let expander = expand;
    if (expander === undefined && tools[0] !== undefined) {
      try {
        expander = createWorkspaceNxRequire(tools[0].from)('nx/src/native').expandOutputs;
      } catch (error) {
        if (error instanceof Error && 'code' in error && error.code === 'MODULE_NOT_FOUND') {
          const own: { readonly expandOutputs: typeof expandOutputs } = createRequire(import.meta.url)('nx/src/native');
          expander = own.expandOutputs;
        } else {
          throw error;
        }
      }
    }
    if (expander === undefined) return cached;
    for (const spec of specs) cached.set(spec.packageRoot, expandPublicationSelection(spec, expander));
    return cached;
  };
}
function missingCandidateDeltas(paths: readonly string[], roles: readonly WitnessRole[]): NodeDelta[] {
  const deltas: NodeDelta[] = [];
  for (const path of paths) {
    try {
      const stats = lstatSync(path, { bigint: true });
      deltas.push({
        reason: 'missing',
        roles,
        path,
        newStamp: parseNodeStamp(nodeStamp(stats)),
        transition: 'missing->resolved',
      });
    } catch (error) {
      if (error instanceof Error && 'code' in error && ['ENOENT', 'ENOTDIR'].includes(String(error.code))) continue;
      throw error;
    }
  }
  return deltas;
}
function aliasDeltas(tools: readonly EnsureBuiltProducerTool[]): NodeDelta[] {
  const deltas: NodeDelta[] = [];
  for (const tool of tools) {
    try {
      const actual = realpathSync(tool.path);
      if (actual !== tool.physicalPath) {
        deltas.push({
          reason: 'moved',
          roles: ['resolution'],
          path: tool.path,
          transition: 'alias-retargeted',
          oldTarget: tool.physicalPath,
          newTarget: actual,
        });
      }
    } catch (error) {
      if (error instanceof Error && 'code' in error && typeof error.code === 'string') {
        deltas.push({
          reason: 'missing',
          roles: ['resolution'],
          path: tool.path,
          code: error.code,
          transition: 'resolved->missing',
          oldTarget: tool.physicalPath,
          newTarget: null,
        });
      } else {
        throw error;
      }
    }
  }
  return deltas;
}
function nodeEvidenceOf(node: EnsureBuiltProducerToolNode): NodeDeltaEvidence {
  if (node.type === 'file') return { roles: node.roles, type: 'file', mode: node.mode, sha256: node.sha256 };
  if (node.type === 'symlink') return { roles: node.roles, type: 'symlink', mode: node.mode, linkText: node.linkText };
  return { roles: node.roles, type: 'directory', mode: node.mode, entries: node.entries };
}
/**
 * Structured deltas for every tool node, missing candidate, or alias that changed since `tools` recorded it.
 * Supports role-aware directory membership (re-expanding publication globs for `publication` dirs and excluding
 * non-resolvable dot-prefixed scratch for `resolution` dirs) and same-byte/same-mode inode replacement from
 * local-cache restores without re-blessing a mutated tool.
 */
function movedToolDeltas(
  nodes: readonly NodeWitness[],
  tools: readonly EnsureBuiltProducerTool[],
  expand?: typeof expandOutputs,
): NodeDelta[] {
  const recorded = new Map(tools.flatMap((tool) => tool.nodes.map((node) => [node.path, node] as const)));
  const selections = toolPublicationSelections(tools, expand);
  const currentEntries = (path: string, roles: readonly WitnessRole[]) =>
    roleDirectoryMembers(path, roles, selections());
  const matchesRecorded = (path: string): boolean => {
    const node = recorded.get(path);
    if (node === undefined) return false;
    const now = receiptNode(path, path, undefined, undefined, undefined, node.roles, selections());
    return same(now, toolContent(node));
  };
  const nodeDeltas = movedNodeDeltas(nodes, {
    defaultRoles: ['publication'],
    evidence: (path) => {
      const node = recorded.get(path);
      return node === undefined ? undefined : nodeEvidenceOf(node);
    },
    sameOnCtime: matchesRecorded,
    sameMembers: matchesRecorded,
    allowSameContentInodeReplacement: true,
    currentEntries,
  });
  const missingDeltas = tools.flatMap((tool) => missingCandidateDeltas(tool.missing, ['resolution']));
  const retargeted = aliasDeltas(tools);
  return [...nodeDeltas, ...missingDeltas, ...retargeted];
}
/**
 * The first tool nodes that moved since `tools` recorded them, or null when none did. A node whose ctime alone moved,
 * a directory whose role-relevant membership may have, or a regular file/directory whose inode was replaced by a
 * same-byte/same-mode cache restore is compared with what `tools` recorded of it.
 */
export function movedToolNodes(
  nodes: readonly NodeWitness[],
  tools: readonly EnsureBuiltProducerTool[],
): string | null {
  const deltas = movedToolDeltas(nodes, tools);
  if (deltas.length === 0) return null;
  const shown = deltas
    .slice(0, 8)
    .map((delta) => (delta.code === undefined ? delta.path : `${delta.path} (${delta.code})`));
  return `${shown.join(', ')}${deltas.length > 8 ? ` and ${deltas.length - 8} more` : ''}`;
}
function defaultOverrides(task: Task): boolean {
  return Object.entries(task.overrides).every(
    ([name, value]) => name === '__overrides_unparsed__' && Array.isArray(value) && value.length === 0,
  );
}
function sortedEdgeIds(graph: TaskGraph, id: string): string[] {
  return (graph.dependencies[id] ?? []).map((edge) => edge.id).sort();
}
/**
 * Whether `actual` scheduled `rootId` with the exact canonical dependency closure, configurations, outputs and
 * default overrides of `planned`: prevents a non-default configuration run (e.g. `--configuration=production` when
 * the root itself has no `production` config) from selecting a default receipt or emitting a spurious refusal.
 */
function matchesCanonicalClosure(planned: TaskGraph, actual: TaskGraph, rootId: string): boolean {
  if (actual.tasks[rootId] === undefined) return false;
  const reachable = new Set<string>();
  const queue = [rootId];
  for (let id = queue.pop(); id !== undefined; id = queue.pop()) {
    if (reachable.has(id)) continue;
    if (actual.tasks[id] === undefined) return false;
    reachable.add(id);
    for (const edge of actual.dependencies[id] ?? []) {
      if (!reachable.has(edge.id)) queue.push(edge.id);
    }
  }
  const plannedIds = Object.keys(planned.tasks);
  if (reachable.size !== plannedIds.length) return false;
  for (const id of plannedIds) {
    const plannedTask = planned.tasks[id];
    const actualTask = actual.tasks[id];
    if (plannedTask === undefined || actualTask === undefined || !reachable.has(id)) return false;
    if (
      !defaultOverrides(actualTask) ||
      !same(actualTask.target, plannedTask.target) ||
      !same(actualTask.outputs, plannedTask.outputs) ||
      !same(sortedEdgeIds(actual, id), sortedEdgeIds(planned, id))
    )
      return false;
  }
  return true;
}
function targetGraph(root: string, target: string, projectGraph: ProjectGraph): TaskGraph {
  const selector = parseTargetSelector(target);
  if (selector === null) throw new Error(`Invalid declared producer target ${target}`);
  return createWorkspaceNxRequire(root)('nx/src/tasks-runner/create-task-graph').createTaskGraph(
    projectGraph,
    {},
    [selector.project],
    [selector.target],
    selector.configuration,
    {},
    false,
  );
}
/**
 * The installed closure of Nx, this plugin, TypeScript and the local graph plugins as one producer tool: every node of
 * the installation census, and the module namespace each of its resolutions searched. The census is not proved by a
 * stat pass of its own, and is not read twice: a tool node takes the stat, listing and hash the census read of it
 * ({@link CensusRead}), and the stability check after execution reads every tool node again and refuses one that moved
 * at any point from this capture to the run's completion.
 *
 * Its value is a function of the closure's node stamps (device, inode, mode, size, mtime and ctime), not of the moment
 * it is taken. So every node is stat-ed on every call, and that is what makes reuse safe: a file whose stamp is the one
 * the census recorded at `record` read it at keeps that census's hash, so an unchanged closure reads no file bytes,
 * while a file rewritten in place, as a developer-linked package's rebuilt `dist` is with no lockfile or
 * `node_modules` change, moves its ctime and is read again. The tool's nodes take the hash this census read
 * ({@link censusFileHashes}) instead of reading each file a second time: a write landing between two reads could make
 * them disagree.
 */
export function installedClosureTool(
  root: string,
  nxJson: NxJsonConfiguration,
  localInputs: GraphInputContractProof | null,
  record: string,
  resolvePackage: typeof readModulePackageJsonWithoutFallbacks,
  expand: typeof expandOutputs,
  census: { readonly start: bigint; readonly observed: NodeWitness[] },
): ReceiptEvidence<EnsureBuiltProducerTool> {
  let installationMiss = 'unproved installed module/resolution closure';
  const reads = new Map<string, CensusRead>();
  const publications: PublicationSpec[] = [];
  performance.mark('producerReceipts:census:start');
  const installation = graphInstallationCensus(
    root,
    nxJson,
    resolvePackage,
    expand,
    localInputs ?? { plugins: [], packages: [], identity: '[]' },
    (detail) => {
      installationMiss = detail;
    },
    readInstallationCensus(record),
    reads,
    publications,
  );
  performance.measure('producerReceipts:census', 'producerReceipts:census:start');
  if (installation === null)
    return { ok: false, detail: `Producer installed module/resolution closure is unproved: ${installationMiss}` };
  writeWitness(record, installation);
  const publicationNodes = new Set(installation.nodes.map(({ path }) => path));
  const pathRoles = new Map<string, Set<WitnessRole>>();
  const addRole = (path: string, role: WitnessRole) => {
    let set = pathRoles.get(path);
    if (set === undefined) {
      set = new Set();
      pathRoles.set(path, set);
    }
    set.add(role);
  };
  for (const path of publicationNodes) addRole(path, 'publication');
  const absent = new Set<string>();
  function witnessResolutionDir(path: string): boolean {
    let stats: ReturnType<typeof lstatSync>;
    try {
      stats = lstatSync(path);
    } catch (error) {
      if (error instanceof Error && 'code' in error && ['ENOENT', 'ENOTDIR'].includes(String(error.code))) {
        absent.add(path);
        return false;
      }
      throw error;
    }
    addRole(path, 'resolution');
    if (stats.isSymbolicLink()) {
      const physical = realpathSync(path);
      if (!publicationNodes.has(physical)) addRole(physical, 'resolution');
    }
    return true;
  }
  function witnessCandidate(candidate: string): void {
    let stats: ReturnType<typeof lstatSync>;
    try {
      stats = lstatSync(candidate);
    } catch (error) {
      if (error instanceof Error && 'code' in error && ['ENOENT', 'ENOTDIR'].includes(String(error.code))) {
        absent.add(candidate);
        return;
      }
      throw error;
    }
    if (stats.isSymbolicLink()) {
      addRole(candidate, 'resolution');
      const physical = realpathSync(candidate);
      if (!publicationNodes.has(physical)) addRole(physical, 'resolution');
    } else if (!publicationNodes.has(candidate)) {
      addRole(candidate, 'resolution');
      if (stats.isDirectory()) {
        const manifest = join(candidate, 'package.json');
        if (!existsSync(manifest)) absent.add(manifest);
      }
    }
  }
  const resolutions: ToolResolution[] = [];
  for (const [from, name, target] of installation.resolutions) {
    resolutions.push({ from, name, target });
    const scope = name.startsWith('@') && name.includes('/') ? name.split('/')[0] : undefined;
    for (const directory of createRequire(join(from, 'package.json')).resolve.paths(name) ?? []) {
      const dirExists = witnessResolutionDir(directory);
      if (scope !== undefined) {
        const scopeDir = join(directory, scope);
        if (dirExists) witnessResolutionDir(scopeDir);
        else absent.add(scopeDir);
      }
      const candidate = join(directory, name);
      if (dirExists) witnessCandidate(candidate);
      else absent.add(candidate);
    }
  }
  const publicationSelections = new Map<string, PublicationSelection>(
    publications.map((spec) => [spec.packageRoot, expandPublicationSelection(spec, expand)] as const),
  );
  const recorded = censusFileHashes(installation);
  const nodes = [...pathRoles.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([path, roleSet]) => {
      const roles = [...roleSet].sort();
      const known = roles.length === 1 && roles[0] === 'publication' ? reads.get(path) : undefined;
      return toolNode(path, census, roles, recorded, known, publicationSelections);
    });
  return {
    ok: true,
    value: {
      kind: 'module',
      name: 'installed-nx-plugin-closure',
      from: root,
      path: root,
      physicalPath: realpathSync(root),
      nodes,
      missing: [...absent].sort(),
      resolutions,
      ...(publications.length > 0 ? { publications } : {}),
      sha256: sha(nodes.map(toolContent)),
    },
  };
}
/** Tool resolution is captured in producer scope; readers inspect its recorded filesystem, not their own environment. */
function toolsFor(
  root: string,
  nxJson: NxJsonConfiguration,
  projectGraph: ProjectGraph,
  bases: readonly TargetBasis[],
): ReceiptEvidence<{ readonly tools: readonly EnsureBuiltProducerTool[]; readonly nodes: readonly NodeWitness[] }> {
  try {
    const load = createWorkspaceNxRequire(root);
    const data = load('nx/src/utils/cache-directory').workspaceDataDirectoryForWorkspace(root);
    const snapshot = workspaceSnapshot(root, new (load('nx/src/native').WorkspaceContext)(root, data), undefined);
    const local = graphInputContractIdentity(root, nxJson, snapshot);
    // A task's npm external inputs (AllExternalDependencies, and the `npm:` nodes of its project's dependency closure)
    // are Nx's lockfile identities, bound by the receipt's hashDetails and the committed tree's bun.lock. They add no
    // installed closure: resolved from the task's project, a transitive or uninstalled-optional node is unresolvable
    // under Bun's isolated linker, and the installed closure of every lockfile package measured 46 MB of evidence and
    // 10 s of census. The tools that compute the graph and hashes are still bound below.
    let needsCargo = false;
    for (const basis of bases) {
      const proof = providerInputProof(root, nxJson, projectGraph, basis.graph, load);
      if (proof.runtimeSource.kind === 'opaque') return { ok: false, detail: proof.runtimeSource.detail };
      needsCargo ||= Object.values(proof.inputs).some((input) => input.runtime.length > 0);
    }
    const observed: NodeWitness[] = [];
    const census = { start: censusStart(), observed };
    const closure = installedClosureTool(
      root,
      nxJson,
      local,
      join(data, PRODUCER_INSTALLATION_CENSUS),
      load('nx/src/utils/package-json').readModulePackageJson,
      load('nx/src/native').expandOutputs,
      census,
    );
    if (!closure.ok) return closure;
    const module = closure.value;
    const tools: EnsureBuiltProducerTool[] = [module];
    for (const name of ['nx-runtime', 'bun', 'sh', 'git', ...(needsCargo ? ['rustc', 'cargo'] : [])]) {
      const candidates =
        name === 'nx-runtime'
          ? [process.execPath]
          : (process.env.PATH ?? '').split(delimiter).map((directory) => resolve(directory || root, name));
      const skipped: string[] = [];
      let path: string | undefined;
      for (const candidate of candidates) {
        if (
          (existsSync(candidate) && lstatSync(candidate).isFile()) ||
          (existsSync(candidate) && lstatSync(candidate).isSymbolicLink())
        ) {
          path = candidate;
          break;
        }
        skipped.push(candidate);
      }
      if (path === undefined) return { ok: false, detail: `Unbound producer executable ${name}` };
      const physicalPath = realpathSync(path);
      const entries = [...new Set([path, physicalPath])].map((entry) => toolNode(entry, census, ['resolution']));
      tools.push({
        kind: 'executable',
        name,
        from: root,
        path,
        physicalPath,
        nodes: entries,
        missing: skipped,
        resolutions: [],
        sha256: sha(entries.map(toolContent)),
      });
    }
    const appeared = tools.flatMap((tool) => missingCandidateDeltas(tool.missing, ['resolution']));
    if (appeared.length > 0)
      return {
        ok: false,
        detail: `Producer tool/module namespace moved during capture: ${formatNodeDeltas(appeared)}`,
      };
    return { ok: true, value: { tools, nodes: observed } };
  } catch (error) {
    if (error instanceof Error) return { ok: false, detail: `Cannot prove producer tool closure: ${error.message}` };
    throw error;
  }
}
function diffToolNode(
  expected: EnsureBuiltProducerToolNode,
  actual: EnsureBuiltOutputReceipt,
  observedStamp: string | undefined,
): NodeDelta {
  const oldStamp = parseNodeStamp(expected.stamp);
  const newStamp = observedStamp === undefined ? undefined : parseNodeStamp(observedStamp);
  if (expected.type === 'directory' && actual.type === 'directory') {
    const diff = sortedNameDiff(expected.entries, actual.entries);
    const membersChanged = diff.added.length > 0 || diff.removed.length > 0;
    return {
      reason: membersChanged ? 'members' : 'moved',
      roles: expected.roles,
      path: expected.path,
      oldStamp,
      newStamp,
      ...(diff.added.length > 0 ? { added: diff.added } : {}),
      ...(diff.removed.length > 0 ? { removed: diff.removed } : {}),
    };
  }
  if (expected.type === 'symlink' && actual.type === 'symlink') {
    return {
      reason: 'moved',
      roles: expected.roles,
      path: expected.path,
      oldStamp,
      newStamp,
      ...(expected.linkText !== actual.linkText
        ? { oldLinkText: expected.linkText, newLinkText: actual.linkText, transition: 'alias-retargeted' }
        : {}),
    };
  }
  if (expected.type === 'file' && actual.type === 'file') {
    return {
      reason: 'moved',
      roles: expected.roles,
      path: expected.path,
      oldStamp,
      newStamp,
      ...(expected.sha256 !== actual.sha256 ? { oldSha256: expected.sha256, newSha256: actual.sha256 } : {}),
    };
  }
  return { reason: 'moved', roles: expected.roles, path: expected.path, oldStamp, newStamp };
}
function verifyTools(
  tools: readonly EnsureBuiltProducerTool[],
  expand: typeof expandOutputs,
): ReceiptEvidence<readonly NodeWitness[]> {
  try {
    const observed: NodeWitness[] = [];
    const census = { start: censusStart(), observed };
    const selections = toolPublicationSelections(tools, expand)();
    for (const tool of tools) {
      const aliasIssues = aliasDeltas([tool]);
      if (aliasIssues.length > 0)
        return {
          ok: false,
          detail: `Producer tool alias/namespace changed: ${tool.name} (${formatNodeDeltas(aliasIssues)})`,
        };
      const appeared = missingCandidateDeltas(tool.missing, ['resolution']);
      if (appeared.length > 0)
        return {
          ok: false,
          detail: `Producer tool alias/namespace changed: ${tool.name} (${formatNodeDeltas(appeared)})`,
        };
      const recorded = recordedToolHashes(tool.nodes);
      const deltas: NodeDelta[] = [];
      const nodes: EnsureBuiltOutputReceipt[] = [];
      for (const expected of tool.nodes) {
        let actual: EnsureBuiltOutputReceipt;
        const startCount = observed.length;
        try {
          actual = receiptNode(expected.path, expected.path, census, recorded, undefined, expected.roles, selections);
        } catch (error) {
          if (error instanceof Error && 'code' in error && typeof error.code === 'string') {
            deltas.push({
              reason: 'missing',
              roles: expected.roles,
              path: expected.path,
              code: error.code,
              oldStamp: parseNodeStamp(expected.stamp),
              transition: 'resolved->missing',
            });
            continue;
          }
          throw error;
        }
        nodes.push(actual);
        if (!same(actual, toolContent(expected))) {
          deltas.push(diffToolNode(expected, actual, observed[startCount]?.stamp));
        }
      }
      if (deltas.length > 0)
        return { ok: false, detail: `Producer tool/module bytes changed: ${tool.name} (${formatNodeDeltas(deltas)})` };
      if (sha(nodes) !== tool.sha256) return { ok: false, detail: `Producer tool/module bytes changed: ${tool.name}` };
    }
    const moved = movedToolDeltas(observed, tools, expand);
    return moved.length === 0
      ? { ok: true, value: observed }
      : { ok: false, detail: `Producer tool nodes changed during readonly validation: ${formatNodeDeltas(moved)}` };
  } catch (error) {
    if (error instanceof Error) return { ok: false, detail: `Cannot validate producer tools: ${error.message}` };
    throw error;
  }
}
export function completedProducerTasks(
  graph: TaskGraph,
  results: PostTasksExecutionContext['taskResults'],
): ReceiptEvidence<readonly Task[]> {
  const tasks: Task[] = [];
  for (const planned of Object.values(graph.tasks)) {
    const result = results[planned.id];
    if (
      result === undefined ||
      result.code !== 0 ||
      !['success', 'local-cache', 'local-cache-kept-existing', 'remote-cache'].includes(result.status)
    )
      return { ok: false, detail: `No actual successful completion for ${planned.id}` };
    if (
      result.task.hash === undefined ||
      result.task.hashDetails === undefined ||
      !defaultOverrides(result.task) ||
      !same(result.task.outputs, planned.outputs) ||
      !same(result.task.target, planned.target)
    )
      return { ok: false, detail: `Unbound actual hash/default target/outputs for ${planned.id}` };
    tasks.push(result.task);
  }
  return { ok: true, value: tasks };
}
export function producerEnvironmentIdentity(inputs: EnsureBuiltProducerReceipt['inputs']): string {
  return sha(
    inputs.map(({ taskId, expanded, hashDetails }) => ({
      taskId,
      runtime: expanded.runtime,
      environment: expanded.environment,
      identity: hashDetails,
    })),
  );
}
export async function preTasksExecution(
  options: ProducerReceiptsOptions | undefined,
  context: PreTasksExecutionContext,
): Promise<void> {
  const targets = configured(options);
  if (targets.length === 0) return;
  const rootIds = new Map<string, string>();
  try {
    const load = createWorkspaceNxRequire(context.workspaceRoot);
    const projectGraph = context.projectGraph;
    const graphs = new Map<string, TaskGraph>();
    for (const target of targets) {
      const selected = parseTargetSelector(target);
      if (selected === null) throw new Error(`Invalid declared producer target ${target}`);
      const graph = targetGraph(context.workspaceRoot, target, projectGraph);
      const root = Object.values(graph.tasks).find(
        (task) =>
          task.target.project === selected.project &&
          task.target.target === selected.target &&
          task.target.configuration === selected.configuration,
      );
      if (root !== undefined) rootIds.set(target, root.id);
      if (root !== undefined && matchesCanonicalClosure(graph, context.taskGraph, root.id)) graphs.set(target, graph);
    }
    const selectedTargets = new Set(graphs.keys());
    if (graphs.size === 0) {
      runs.set(context.id, { ok: false, detail: 'No default producer roots scheduled', rootIds, selectedTargets });
      return;
    }
    // Before anything runs: what the producer's previous receipt declared and this graph no longer declares goes, so a
    // layout change leaves no orphan in a published closure (removeOrphanedOutputs).
    for (const [target, graph] of graphs) {
      const previous = previousTaskGraph(context.workspaceRoot, target);
      if (previous === null) continue;
      const removed = removeOrphanedOutputs(
        context.workspaceRoot,
        Object.values(previous.tasks),
        Object.values(graph.tasks),
        load('nx/src/native').expandOutputs,
        (task) => projectGraph.nodes[task.target.project]?.data.targets?.[task.target.target] !== undefined,
      );
      if (removed.length > 0) {
        process.stderr.write(
          `producerReceipts: ${target}: removed outputs its previous receipt declared and no target declares now: ${removed.join(', ')}\n`,
        );
      }
    }
    const outputs = new Map(
      [...graphs].map(([target, graph]) => [
        target,
        producerOutputPaths(context.workspaceRoot, Object.values(graph.tasks), load('nx/src/native').expandOutputs),
      ]),
    );
    performance.mark('producerReceipts:source:start');
    const sources = captureProducerSources(context.workspaceRoot, outputs);
    performance.measure('producerReceipts:source', 'producerReceipts:source:start');
    if (!sources.ok) {
      runs.set(context.id, { ...sources, rootIds, selectedTargets });
      return;
    }
    const bases = new Map<string, TargetBasis>();
    for (const [target, graph] of graphs) {
      const source = sources.value.get(target);
      if (source === undefined) throw new Error('Lost selected producer source basis');
      bases.set(target, { graph, source });
    }
    performance.mark('producerReceipts:tools:start');
    const tools = toolsFor(context.workspaceRoot, context.nxJsonConfiguration, projectGraph, [...bases.values()]);
    performance.measure('producerReceipts:tools', 'producerReceipts:tools:start');
    runs.set(context.id, {
      rootIds,
      selectedTargets,
      ...(tools.ok
        ? {
            ok: true,
            value: {
              projectGraph,
              nxJson: context.nxJsonConfiguration,
              targets: bases,
              tools: tools.value.tools,
              toolNodes: tools.value.nodes,
            },
          }
        : tools),
    });
  } catch (error) {
    if (error instanceof Error) runs.set(context.id, { ok: false, detail: error.message, rootIds });
    else throw error;
  }
}
export async function postTasksExecution(
  options: ProducerReceiptsOptions | undefined,
  context: PostTasksExecutionContext,
): Promise<void> {
  const frame = runs.get(context.id);
  runs.delete(context.id);
  for (const target of configured(options)) {
    const selected = parseTargetSelector(target);
    if (selected === null) continue;
    // Skip targets whose canonical closure was not scheduled in this run (e.g. different configuration or dependency closure).
    if (frame !== undefined && frame.selectedTargets !== undefined && !frame.selectedTargets.has(target)) continue;
    const plannedRoot = frame?.rootIds.get(target);
    const rootResult =
      plannedRoot === undefined
        ? Object.values(context.taskResults).find(
            ({ task }) =>
              task.target.project === selected.project &&
              task.target.target === selected.target &&
              task.target.configuration === selected.configuration,
          )
        : context.taskResults[plannedRoot];
    if (rootResult === undefined) continue;
    const refuse = (detail: string) => {
      const saved = publish(context.workspaceRoot, target, { version: 1, disposition: 'refused', target, detail });
      if (!saved.ok) process.stderr.write(`producerReceipts: ${target}: ${saved.detail}\n`);
      process.stderr.write(`producerReceipts: ${target}: ${detail}\n`);
    };
    if (frame === undefined || !frame.ok) {
      refuse(frame === undefined ? 'No bound producer pre-execution frame' : frame.detail);
      continue;
    }
    const basis = frame.value.targets.get(target);
    if (basis === undefined) {
      refuse('No declared target pre-execution basis');
      continue;
    }
    const completed = completedProducerTasks(basis.graph, context.taskResults);
    if (!completed.ok) {
      refuse(completed.detail);
      continue;
    }
    const tasks = completed.value;
    let detail: string | undefined;
    const load = createWorkspaceNxRequire(context.workspaceRoot);
    const expand = load('nx/src/native').expandOutputs;
    const execution = movedToolDeltas(frame.value.toolNodes, frame.value.tools, expand);
    if (execution.length > 0) {
      refuse(
        `Producer tool/module nodes changed between capture and the end of execution: ${formatNodeDeltas(execution)}`,
      );
      continue;
    }
    const graph: TaskGraph = { ...basis.graph, tasks: Object.fromEntries(tasks.map((task) => [task.id, task])) };
    const proof = providerInputProof(
      context.workspaceRoot,
      context.nxJsonConfiguration,
      frame.value.projectGraph,
      graph,
      load,
    );
    if (proof.runtimeSource.kind === 'opaque') {
      refuse(proof.runtimeSource.detail);
      continue;
    }
    const files = new Map(basis.source.files.map((file) => [file.path, file]));
    const inputs: EnsureBuiltProducerReceipt['inputs'][number][] = [];
    for (const task of tasks) {
      const expanded = proof.inputs[task.id];
      const hashDetails = task.hashDetails;
      if (expanded === undefined || hashDetails === undefined || expanded.files.some((path) => !files.has(path))) {
        detail = `Actual FILE/hash evidence is unbound for ${task.id}`;
        break;
      }
      const declared =
        frame.value.projectGraph.nodes[task.target.project]?.data.targets?.[task.target.target]?.inputs ?? [];
      inputs.push({
        taskId: task.id,
        overrides: task.overrides,
        declared,
        expanded,
        hashDetails,
        files: expanded.files.map((path) => {
          const file = files.get(path);
          if (file === undefined) throw new Error(`Lost HEAD-bound input ${path}`);
          return file;
        }),
      });
    }
    if (detail !== undefined) {
      refuse(detail);
      continue;
    }
    const producer: Omit<EnsureBuiltProducerReceipt, 'outputSha256'> = {
      version: 2,
      target,
      argv: [...context.argv],
      trackedTreeClean: true,
      environmentIdentity: producerEnvironmentIdentity(inputs),
      inputs,
      tools: frame.value.tools,
      wallTimeMs: context.endTime - context.startTime,
    };
    if (!Number.isFinite(producer.wallTimeMs) || producer.wallTimeMs < 0) {
      refuse('Invalid actual Nx execution timing');
      continue;
    }
    const result = providerReceipt(
      context.workspaceRoot,
      selectorTaskId(selected),
      tasks,
      proof,
      expand,
      basis.source,
      producer,
    );
    if (result.disposition !== 'hit') {
      refuse(result.reason.detail);
      continue;
    }
    const census = movedToolDeltas(frame.value.toolNodes, frame.value.tools, expand);
    if (census.length > 0) {
      refuse(`Producer tools changed during post-execution product census: ${formatNodeDeltas(census)}`);
      continue;
    }
    const publication = publish(context.workspaceRoot, target, {
      version: 2,
      disposition: 'published',
      receipt: result.receipt,
      projectGraph: frame.value.projectGraph,
      taskGraph: graph,
      nxJson: frame.value.nxJson,
    });
    if (!publication.ok) process.stderr.write(`producerReceipts: ${target}: ${publication.detail}\n`);
  }
}
/**
 * Readonly consumers accept actual producer completion evidence, never their own environment/cache rows. A receipt
 * that does not validate is a miss whose detail also carries the refusal of the producer's latest run, when it left one.
 */
export function readProducerReceipt(root: string, target: string): ReceiptEvidence<EnsureBuiltReceipt> {
  const published = validatedReceipt(root, target);
  if (published.ok) return published;
  const refusal = latestRefusal(root, target);
  return refusal === null
    ? published
    : { ok: false, detail: `${published.detail}; the producer's latest run refused: ${refusal}` };
}
/** The detail of the refusal a producer run left after the last receipt, or null when none did. */
function latestRefusal(root: string, target: string): string | null {
  try {
    const record = typia.json.isParse<RefusedReceipt>(readFileSync(recordPath(root, target, 'refused'), 'utf8'));
    return record === null || record.version !== 1 ? 'corrupt producer refusal record' : record.detail;
  } catch (error) {
    if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return null;
    if (error instanceof Error) return `unreadable producer refusal record: ${error.message}`;
    throw error;
  }
}
/** The task graph the producer's previous published receipt recorded, whatever its validity now, or `null` when none reads. */
function previousTaskGraph(root: string, target: string): TaskGraph | null {
  try {
    // smoo-lint-ignore NO-TYPIA-ON-OPEN-BAG -- PublishedReceipt embeds Nx TaskOverrides (arbitrary CLI override bag)
    const record = typia.json.isParse<PublishedReceipt | (Omit<PublishedReceipt, 'version'> & { readonly version: 1 })>(
      readFileSync(recordPath(root, target, 'published'), 'utf8'),
    );
    return record === null || (record.version !== 1 && record.version !== 2) ? null : record.taskGraph;
  } catch {
    return null;
  }
}
function validatedReceipt(root: string, target: string): ReceiptEvidence<EnsureBuiltReceipt> {
  const path = recordPath(root, target, 'published');
  let text: string;
  try {
    text = readFileSync(path, 'utf8');
  } catch (error) {
    // No receipt is a producer that never published one; any other failure is a receipt this reader cannot reach.
    if (error instanceof Error && 'code' in error && error.code === 'ENOENT')
      return { ok: false, detail: `No producer completion receipt at ${path}` };
    if (error instanceof Error)
      return { ok: false, detail: `Cannot read producer completion receipt: ${error.message}` };
    throw error;
  }
  try {
    // smoo-lint-ignore NO-TYPIA-ON-OPEN-BAG -- PublishedReceipt embeds Nx TaskOverrides (arbitrary CLI override bag)
    const record = typia.json.isParse<PublishedReceipt>(text);
    if (record === null || record.version !== 2) {
      const legacy = typia.json.isParse<LegacyPublishedReceiptHeader>(text);
      if (legacy !== null) {
        const version = legacy.receipt.producer.version;
        const predates = version === 1 ? 'tool stamps' : 'witness roles';
        return {
          ok: false,
          detail: `Producer completion receipt at ${path} is legacy format version 1 (producer version ${version}), which predates ${predates}; rebuild the producer to publish a current receipt`,
        };
      }
      return { ok: false, detail: `Corrupt producer completion contract at ${path}` };
    }
    const receipt = record.receipt;
    if (
      receipt.workspaceRoot !== realpathSync(root) ||
      receipt.producer.version !== 2 ||
      receipt.producer.target !== target ||
      !receipt.producer.trackedTreeClean
    )
      return { ok: false, detail: 'Producer receipt target/provider identity differs' };
    if (receipt.producer.environmentIdentity !== producerEnvironmentIdentity(receipt.producer.inputs))
      return { ok: false, detail: 'Corrupt declared producer environment identity' };
    if (
      receipt.producer.inputs.length !== receipt.tasks.length ||
      new Set(receipt.producer.inputs.map(({ taskId }) => taskId)).size !== receipt.tasks.length
    )
      return { ok: false, detail: 'Producer input/task membership differs' };
    const expected = targetGraph(root, target, record.projectGraph);
    if (
      !same(Object.keys(expected.tasks).sort(), Object.keys(record.taskGraph.tasks).sort()) ||
      Object.values(record.taskGraph.tasks).some(
        (task) =>
          !defaultOverrides(task) ||
          !same(task.target, expected.tasks[task.id]?.target) ||
          !same(task.outputs, expected.tasks[task.id]?.outputs),
      )
    )
      return { ok: false, detail: 'Producer target/default overrides or configuration differ' };
    const source = captureProducerSource(
      root,
      receipt.tasks.flatMap(({ outputs }) => outputs.map(({ path }) => path)),
    );
    if (!source.ok) return source;
    if (source.value.headTree !== receipt.headTree)
      return { ok: false, detail: 'Current committed tree differs from producer basis tree' };
    const load = createWorkspaceNxRequire(root);
    const expand = load('nx/src/native').expandOutputs;
    const tools = verifyTools(receipt.producer.tools, expand);
    if (!tools.ok) return tools;
    const proof = providerInputProof(root, record.nxJson, record.projectGraph, record.taskGraph, load);
    const files = new Map(source.value.files.map((file) => [file.path, file]));
    for (const task of receipt.tasks) {
      const input = receipt.producer.inputs.find(({ taskId }) => taskId === task.id);
      if (
        input === undefined ||
        !same(input.expanded, proof.inputs[task.id]) ||
        !same(input.hashDetails, record.taskGraph.tasks[task.id]?.hashDetails) ||
        !same(input.overrides, record.taskGraph.tasks[task.id]?.overrides) ||
        input.files.some((file) => !same(files.get(file.path), file))
      )
        return { ok: false, detail: `Declared FILE/input identity differs for ${task.id}` };
    }
    const census = providerReceipt(
      root,
      target,
      Object.values(record.taskGraph.tasks),
      proof,
      expand,
      source.value,
      receipt.producer,
    );
    if (
      census.disposition !== 'hit' ||
      !same(census.receipt.tasks, receipt.tasks) ||
      census.receipt.producer.outputSha256 !== receipt.producer.outputSha256
    )
      return {
        ok: false,
        detail:
          census.disposition === 'hit'
            ? 'Public product bytes differ from actual producer receipt'
            : census.reason.detail,
      };
    const moved = movedToolDeltas(tools.value, receipt.producer.tools, expand);
    if (moved.length > 0)
      return {
        ok: false,
        detail: `Producer tool namespace changed during independent product validation: ${formatNodeDeltas(moved)}`,
      };
    return { ok: true, value: receipt };
  } catch (error) {
    if (error instanceof Error)
      return { ok: false, detail: `Cannot validate producer completion receipt: ${error.message}` };
    throw error;
  }
}
