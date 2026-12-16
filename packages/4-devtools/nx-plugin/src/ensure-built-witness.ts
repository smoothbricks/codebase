import { createHash, randomUUID } from 'node:crypto';
import type { BigIntStats } from 'node:fs';
import {
  closeSync,
  lstatSync,
  openSync,
  readdirSync,
  readFileSync,
  readlinkSync,
  readSync,
  realpathSync,
  renameSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { createRequire } from 'node:module';
import { basename, dirname, isAbsolute, join, relative, resolve } from 'node:path';
import type { NxJsonConfiguration } from 'nx/src/config/nx-json';
import type { ProjectGraph } from 'nx/src/config/project-graph';
import type { expandOutputs, FileData, WorkspaceContext } from 'nx/src/native';
import type { PackageJson, readModulePackageJsonWithoutFallbacks } from 'nx/src/utils/package-json';
import typia from 'typia';
import type { GraphInputContractProof } from './graph-input-contract.js';

interface InstalledPackageManifest {
  readonly path: string;
  readonly packageJson: PackageJson;
}

/** The stat fields a node's identity is read from. */
export type StampFields = Pick<BigIntStats, 'dev' | 'ino' | 'mode' | 'size' | 'mtimeNs' | 'ctimeNs'>;

/** The stamp a node reads as now: device, inode, mode, size, mtime and ctime. What a recorded stamp is compared with. */
export function nodeStamp(stats: StampFields): string {
  return `${stats.dev}:${stats.ino}:${stats.mode}:${stats.size}:${stats.mtimeNs}:${stats.ctimeNs}`;
}

/** The file type and permission bits a {@link nodeStamp} records: what a copy of the node keeps of its stamp. */
export function stampMode(stamp: string): string {
  return stamp.split(':')[2];
}

/**
 * How an observed stamp compares with the recorded one: `same`; `ctime` when device, inode, mode, size and mtime are
 * kept and only the ctime moved (e.g. a same-mode chmod during read-only census) or was recorded `unproven`
 * ({@link recordedStamp}); `members` when a directory keeps its device, inode and mode and its size or mtime moved:
 * an entry was added, removed or renamed in it since, and only its listing can say whether its membership is the one
 * recorded (the Nx daemon's watcher probe comes and goes in `node_modules`, {@link directoryMembers}); otherwise
 * `moved`. A function of the two stamps alone, so no filesystem or clock decides it.
 */
export function stampMove(recorded: string, observed: string): 'same' | 'ctime' | 'members' | 'moved' {
  if (observed === recorded) return 'same';
  const recordedCore = recorded.endsWith(':unproven') ? recorded.slice(0, -':unproven'.length) : recorded;
  // nodeStamp ends with the ctime (6 fields); everything before the 6th field is the 5-field identity kept across ctime moves.
  const recordedPrefix =
    recordedCore.split(':').length === 5 ? recordedCore : recordedCore.slice(0, recordedCore.lastIndexOf(':'));
  const kept = observed.slice(0, observed.lastIndexOf(':')) === recordedPrefix;
  if (kept) return 'ctime';
  // nodeStamp starts with device, inode and mode: the identity a directory keeps while entries come and go in it.
  const [dev, ino, mode] = observed.split(':', 3);
  const identity = recordedCore.split(':', 3);
  const directory = (BigInt(mode) & 0o170000n) === 0o040000n;
  return directory && identity[0] === dev && identity[1] === ino && identity[2] === mode ? 'members' : 'moved';
}

/**
 * Whether `recorded` was an `:unproven` same-tick stamp whose full six stat fields (including `ctimeNs`) are
 * bit-for-bit identical to `observed` (zero stat movement at all — only its capture fell within the node's change
 * tick). Returns `false` if `ctimeNs` actually moved or if `recorded` lacks a captured ctime.
 */
export function isUnchangedUnprovenStamp(recorded: string, observed: string): boolean {
  return recorded === `${observed}:unproven`;
}

/**
 * The patched Nx daemon's macOS watcher probe, `nx-watch-probe-<pid>-<n>` (patches/README.md, "A stopped watcher
 * stream is never served from"): an empty file the daemon creates in the workspace's `node_modules` where `.nxignore`
 * hides `.nx` and `.git`, and removes once its stream reports it. Any nx command's first daemon request writes one,
 * at any moment of another command's run. It is no module and no member of the namespace a resolution searches.
 */
const WATCH_PROBE = /^nx-watch-probe-\d+-\d+$/;

/**
 * The witness role a node plays in a closure or receipt:
 * - `resolution`: module search directories, scopes, `.bin` executables, candidate manifests/aliases, and PATH entries
 *   (exempts only demonstrated private `node_modules` scratch: `nx-watch-probe-*` and `node_modules/.cache`).
 * - `publication`: installed or workspace package contents (when a package declares `files`, binds the selected
 *   published tree and package entrypoints and re-expands its `files`/`exports` patterns unconditionally at every check
 *   boundary; otherwise conservative full tree).
 * - `product`: declared task outputs (strict full membership including empty directories and files beneath `.cache`).
 */
export type WitnessRole = 'resolution' | 'publication' | 'product';

export type NodeDeltaReason = 'members' | 'moved' | 'ctime' | 'missing';

export interface ParsedNodeStamp {
  readonly dev: string;
  readonly ino: string;
  readonly mode: string;
  readonly size: string;
  readonly mtime: string;
  readonly ctime: string;
}

export interface NodeDelta {
  readonly reason: NodeDeltaReason;
  readonly roles: readonly WitnessRole[];
  readonly path: string;
  readonly code?: string;
  readonly oldStamp?: ParsedNodeStamp;
  readonly newStamp?: ParsedNodeStamp;
  readonly added?: readonly string[];
  readonly removed?: readonly string[];
  readonly oldLinkText?: string;
  readonly newLinkText?: string;
  readonly oldSha256?: string;
  readonly newSha256?: string;
  readonly transition?: 'missing->resolved' | 'resolved->missing' | 'alias-retargeted';
  readonly oldTarget?: string | null;
  readonly newTarget?: string | null;
}

export interface PublicationSpec {
  readonly packageRoot: string;
  readonly patterns: readonly string[];
  readonly declared: readonly string[];
}

export interface PublicationSelection {
  readonly selected: ReadonlySet<string>;
  readonly expandedRoots: ReadonlySet<string>;
}

/** Parse a recorded or observed {@link nodeStamp} (including `:unproven` stamps) into its six stat components. */
export function parseNodeStamp(stamp: string): ParsedNodeStamp | undefined {
  const parts = stamp.split(':');
  if (parts.length === 6) {
    return {
      dev: parts[0],
      ino: parts[1],
      mode: parts[2],
      size: parts[3],
      mtime: parts[4],
      ctime: parts[5],
    };
  }
  if (parts.length === 7 && parts[6] === 'unproven') {
    return {
      dev: parts[0],
      ino: parts[1],
      mode: parts[2],
      size: parts[3],
      mtime: parts[4],
      ctime: `${parts[5]}:unproven`,
    };
  }
  return undefined;
}

/** Sorted added/removed names between two sorted directory listings. */
export function sortedNameDiff(
  before: readonly string[],
  after: readonly string[],
): { readonly added: readonly string[]; readonly removed: readonly string[] } {
  const prior = new Set(before);
  const current = new Set(after);
  return {
    added: after.filter((name) => !prior.has(name)).sort(),
    removed: before.filter((name) => !current.has(name)).sort(),
  };
}

/** The sorted listing a receipt records as a directory's membership: a `node_modules` without its {@link WATCH_PROBE}s. */
export function directoryMembers(path: string): string[] {
  const names = readdirSync(path);
  return (basename(path) === 'node_modules' ? names.filter((name) => !WATCH_PROBE.test(name)) : names).sort();
}

/** Expand a package's declared `files` + `exports` publication spec into selected paths and fully-included subtrees. */
export function expandPublicationSelection(spec: PublicationSpec, expand: typeof expandOutputs): PublicationSelection {
  const selected = new Set<string>([spec.packageRoot]);
  const expandedRoots = new Set<string>();
  const validate = (entry: string) => {
    if (isAbsolute(entry) || entry.split(/[\\/]/u).includes('..'))
      throw new Error(`Published graph package path escapes its owner: ${entry}`);
  };
  const select = (entry: string) => {
    validate(entry);
    for (let at = resolve(spec.packageRoot, entry); at !== spec.packageRoot; at = dirname(at)) selected.add(at);
  };
  select('package.json');
  for (const entry of spec.declared) select(entry);
  for (const entry of expand(spec.packageRoot, [...spec.patterns])) {
    select(entry);
    expandedRoots.add(resolve(spec.packageRoot, entry));
  }
  return { selected, expandedRoots };
}

function insideExpandedRoot(path: string, packageRoot: string, expandedRoots: ReadonlySet<string>): boolean {
  for (let at = path; ; at = dirname(at)) {
    if (expandedRoots.has(at)) return true;
    if (at === packageRoot || dirname(at) === at) return false;
  }
}

function owningPublication(
  path: string,
  publications: ReadonlyMap<string, PublicationSelection>,
): readonly [string, PublicationSelection] | undefined {
  let best: readonly [string, PublicationSelection] | undefined;
  for (const [packageRoot, selection] of publications) {
    if (path === packageRoot || path.startsWith(`${packageRoot}/`)) {
      if (best === undefined || packageRoot.length > best[0].length) best = [packageRoot, selection];
    }
  }
  return best;
}

/**
 * Whether `path` is a directory where demonstrated benign scratch churn (`nx-watch-probe-*` / `.cache` in
 * `node_modules`, or unpublished sibling scratch beside a package's declared `files`/`exports` outside expanded
 * roots) may touch directory mtime without changing witnessed membership. Every other directory (such as `dist/`,
 * `node_modules/.bin/`, scopes, undeclared packages, and product directories) fails closed on any mtime/member move.
 */
export function allowsBenignDirectoryChurn(
  path: string,
  roles: readonly WitnessRole[],
  publications?: ReadonlyMap<string, PublicationSelection>,
): boolean {
  if (roles.includes('product')) return false;
  if (roles.includes('resolution')) return basename(path) === 'node_modules';
  if (roles.includes('publication') && publications !== undefined) {
    const owned = owningPublication(path, publications);
    return owned !== undefined && !insideExpandedRoot(path, owned[0], owned[1].expandedRoots);
  }
  return false;
}

/**
 * The sorted directory entries witnessed at `path` under the union of its {@link WitnessRole}s:
 * - `product`: strict full membership (`readdirSync`, including empty directories and `.cache`).
 * - `publication`: published entries selected by the owning package's re-expanded `files`/`exports` (or conservative
 *   full membership minus `node_modules`/`.git`/`.nx` when inside an expanded root or an undeclared package).
 * - `resolution`: full directory membership except demonstrated private `node_modules` scratch (`nx-watch-probe-*` and
 *   `node_modules/.cache`), preserving `.bin`, `.store`, scopes, and all non-`node_modules` entries.
 */
export function roleDirectoryMembers(
  path: string,
  roles: readonly WitnessRole[],
  publications?: ReadonlyMap<string, PublicationSelection>,
): string[] {
  if (roles.includes('product')) return readdirSync(path).sort();
  const names = readdirSync(path);
  const included = new Set<string>();
  if (roles.includes('publication')) {
    const owned = publications === undefined ? undefined : owningPublication(path, publications);
    const filtered =
      owned !== undefined && !insideExpandedRoot(path, owned[0], owned[1].expandedRoots)
        ? owned[1].selected
        : undefined;
    for (const name of names) {
      if (name === 'node_modules' || name === '.git' || name === '.nx') continue;
      if (filtered === undefined || filtered.has(join(path, name))) included.add(name);
    }
  }
  if (roles.includes('resolution')) {
    const isNodeModules = basename(path) === 'node_modules';
    for (const name of names) {
      if (isNodeModules && (WATCH_PROBE.test(name) || name === '.cache')) continue;
      included.add(name);
    }
  }
  return [...included].sort();
}

function excludedPublicationPath(packageRoot: string, candidate: string): boolean {
  const rel = relative(packageRoot, candidate);
  if (rel === '' || rel === '.' || rel === '..' || rel.startsWith('../') || isAbsolute(rel)) return false;
  return rel.split(/[\\/]/u).some((segment) => segment === 'node_modules' || segment === '.git' || segment === '.nx');
}

function existsWithExactName(candidate: string): boolean {
  try {
    return readdirSync(dirname(candidate)).includes(basename(candidate));
  } catch (error) {
    if (systemError(error) && ['ENOENT', 'ENOTDIR'].includes(error.code)) return false;
    throw error;
  }
}

/**
 * Re-expand every declared {@link PublicationSpec} unconditionally (even when recorded parent directory stamps did not
 * move, e.g. adding a first matched file inside an existing previously-empty nested subdirectory) and report any newly
 * selected existing publication paths that were not witnessed at capture.
 */
export function publicationSelectionDeltas(
  publications: readonly PublicationSpec[],
  recordedPaths: ReadonlySet<string>,
  expand: typeof expandOutputs,
): { readonly selections: ReadonlyMap<string, PublicationSelection>; readonly deltas: readonly NodeDelta[] } {
  const selections = new Map<string, PublicationSelection>();
  const deltas: NodeDelta[] = [];
  for (const spec of publications) {
    const selection = expandPublicationSelection(spec, expand);
    selections.set(spec.packageRoot, selection);
    const addedByAncestor = new Map<string, Set<string>>();
    const candidateLeaves = new Set<string>([
      ...selection.expandedRoots,
      join(spec.packageRoot, 'package.json'),
      ...spec.declared.map((entry) => resolve(spec.packageRoot, entry)),
    ]);
    const checkPaths = candidateLeaves.size > 0 ? candidateLeaves : selection.selected;
    for (const candidate of checkPaths) {
      if (recordedPaths.has(candidate) || excludedPublicationPath(spec.packageRoot, candidate)) continue;
      if (!existsWithExactName(candidate)) continue;
      const stats = lstatSync(candidate, { throwIfNoEntry: false });
      if (stats === undefined) continue;
      if (!stats.isSymbolicLink() && recordedPaths.has(realpathSync.native(candidate))) continue;
      let ancestor = dirname(candidate);
      while (ancestor !== spec.packageRoot && !recordedPaths.has(ancestor) && dirname(ancestor) !== ancestor) {
        ancestor = dirname(ancestor);
      }
      if (!recordedPaths.has(ancestor)) ancestor = spec.packageRoot;
      let set = addedByAncestor.get(ancestor);
      if (set === undefined) {
        set = new Set();
        addedByAncestor.set(ancestor, set);
      }
      set.add(relative(ancestor, candidate));
    }
    for (const [ancestor, added] of [...addedByAncestor.entries()].sort(([l], [r]) => l.localeCompare(r))) {
      deltas.push({
        reason: 'members',
        roles: ['publication'],
        path: ancestor,
        added: [...added].sort(),
        transition: 'missing->resolved',
      });
    }
  }
  return { selections, deltas };
}

/** Merge extra publication-expansion deltas into stamp-based node deltas without duplicating an already-reported path. */
export function mergeNodeDeltas(base: readonly NodeDelta[], extra: readonly NodeDelta[]): NodeDelta[] {
  if (extra.length === 0) return [...base];
  const byPath = new Map<string, number>();
  const merged = [...base];
  for (let index = 0; index < merged.length; index += 1) {
    const entry = merged[index];
    if (entry !== undefined && !byPath.has(entry.path)) byPath.set(entry.path, index);
  }
  for (const delta of extra) {
    const existingIndex = byPath.get(delta.path);
    if (existingIndex === undefined) {
      byPath.set(delta.path, merged.length);
      merged.push(delta);
      continue;
    }
    const existing = merged[existingIndex];
    if (existing !== undefined && delta.added !== undefined && delta.added.length > 0) {
      const combinedAdded = [...new Set([...(existing.added ?? []), ...delta.added])].sort();
      merged[existingIndex] = { ...existing, added: combinedAdded };
    }
  }
  return merged;
}

/**
 * How long after a node's last change a stamp read of it proves nothing about the next change: git's racily clean
 * rule (git's Documentation/technical/racy-git.txt), which the Nx archive repair already applies to Nx's own file
 * hashes (patches/README.md). A filesystem dates a change by the kernel's clock. On Linux, on a filesystem without
 * fine-grained timestamps such as ZFS, that is the coarse clock, which moves once a jiffy: 1 ms at CONFIG_HZ=1000, as
 * on CI's runner, and 10 ms at CONFIG_HZ=100, the slowest. A same-size rewrite in the tick a stamp was read in leaves
 * every field of it as it was. Node can read neither the jiffy nor a filesystem's granularity, and a shorter window
 * reopens the gap on a slower kernel, so this is the slowest tick, and no option.
 */
export const SAME_TICK_NS = 10_000_000n;

/** The time a census starts, read before its first stat: what {@link unproven} judges each node's change by. */
export function censusStart(): bigint {
  return BigInt(Date.now()) * 1_000_000n;
}

/**
 * Whether a census that started at `start` read a node within {@link SAME_TICK_NS} of its last change (the later of
 * its ctime and mtime, so a node dated ahead counts). Its stamp is then unproven, not unchanged: a rewrite in the same
 * tick could leave it as it is.
 */
export function unproven(stats: StampFields, start: bigint): boolean {
  return start - (stats.ctimeNs > stats.mtimeNs ? stats.ctimeNs : stats.mtimeNs) < SAME_TICK_NS;
}

/**
 * The stamp a census that started at `start` records for a later reader: its {@link nodeStamp}, or, when that is
 * {@link unproven}, `${nodeStamp(stats)}:unproven`. No stamp read later equals that, so the reader re-reads the node
 * rather than trust the stamp, while still retaining the captured `ctimeNs` so callers can distinguish an unchanged
 * same-tick capture ({@link isUnchangedUnprovenStamp}) from an actual `ctime` change.
 */
export function recordedStamp(stats: StampFields, start: bigint): string {
  return unproven(stats, start) ? `${nodeStamp(stats)}:unproven` : nodeStamp(stats);
}

/**
 * What a census read of one node, and when it started reading: a reader that records the node in the same capture
 * takes this instead of reading it a second time. `entries` is a directory's sorted listing.
 */
export interface CensusRead {
  readonly stats: BigIntStats;
  readonly start: bigint;
  readonly entries?: readonly string[];
  readonly role?: WitnessRole;
}

export interface NodeWitness {
  readonly path: string;
  readonly stamp: string;
  readonly roles?: readonly WitnessRole[];
}

export interface WorkspaceSnapshot {
  readonly files: readonly FileData[];
  readonly nodes: readonly NodeWitness[];
  readonly stable: boolean;
}

export interface GraphWitness {
  readonly version: 2;
  readonly workspaceRoot: string;
  readonly environment: string;
  readonly installation: string;
  /** The census behind `installation` read these files in the tick they changed in: {@link GraphInstallationCensus}. */
  readonly installationUnproven: readonly string[];
  readonly snapshot: WorkspaceSnapshot;
  readonly projectGraph: ProjectGraph;
}

/** An absent, unreadable or malformed optional witness never authorizes reuse. */
export function readGraphWitness(path: string): GraphWitness | null {
  try {
    return typia.json.isParse<GraphWitness>(readFileSync(path, 'utf8'));
  } catch (error) {
    if (error instanceof SyntaxError || systemError(error)) return null;
    throw error;
  }
}

export function writeWitness(path: string, value: GraphWitness | ArtifactWitness | GraphInstallationCensus): void {
  const temporary = `${path}.${randomUUID()}`;
  try {
    writeFileSync(temporary, JSON.stringify(value), { flag: 'wx', mode: 0o600 });
    renameSync(temporary, path);
  } finally {
    rmSync(temporary, { force: true });
  }
}

/** Capture exact node identity and rehash new/replaced/rewritten nodes.
 * Nx's Unix archive uses whole-second mtimes, so allFileData alone cannot
 * prove an immediate same-second rewrite. An unbound archive hash is never
 * admitted: on the first capture every file is rehashed through Nx itself.
 * The nodes are recorded for later captures and readers (recordedStamp), so a
 * node this capture read in the tick it changed in is rehashed by the next.
 */
export function workspaceSnapshot(
  workspaceRoot: string,
  context: WorkspaceContext,
  previous: WorkspaceSnapshot | undefined,
  observeNodes?: (nodes: readonly NodeWitness[]) => void,
): WorkspaceSnapshot {
  const start = censusStart();
  const files = context.allFileData();
  const prior = new Map(previous?.nodes.map((node) => [node.path, node.stamp]));
  const nodes: NodeWitness[] = [];
  // What this capture read of each node it records unproven: its own stability check compares what it read.
  const read = new Map<string, string>();
  const changed: string[] = [];
  let complete = true;
  function record(path: string, stats: BigIntStats): string {
    const stamp = nodeStamp(stats);
    if (unproven(stats, start)) read.set(path, stamp);
    nodes.push({ path, stamp: read.has(path) ? recordedStamp(stats, start) : stamp });
    return stamp;
  }
  for (const { file } of files) {
    const path = join(workspaceRoot, file);
    const stats = lstatSync(path, { bigint: true });
    let moved = prior.get(path) !== record(path, stats);
    if (stats.isSymbolicLink()) {
      const physical = realpathSync(path);
      const targetStats = lstatSync(physical, { bigint: true });
      moved ||= prior.get(physical) !== record(physical, targetStats);
      // A file table does not prove the membership of an external directory.
      if (!targetStats.isFile()) complete = false;
    }
    if (moved) changed.push(file);
  }
  if (changed.length > 0) context.incrementalUpdate(changed, []);
  const asRead = read.size === 0 ? nodes : nodes.map(({ path, stamp }) => ({ path, stamp: read.get(path) ?? stamp }));
  observeNodes?.(asRead);
  return { files: context.allFileData(), nodes, stable: complete && nodesUnchanged(asRead) };
}

export function nodesUnchanged(nodes: readonly NodeWitness[]): boolean {
  for (const node of nodes) {
    try {
      if (nodeStamp(lstatSync(node.path, { bigint: true })) !== node.stamp) return false;
    } catch (error) {
      if (systemError(error)) return false;
      throw error;
    }
  }
  return true;
}

export interface NodeDeltaEvidence {
  readonly roles?: readonly WitnessRole[];
  readonly type?: 'file' | 'symlink' | 'directory';
  readonly mode?: number;
  readonly sha256?: string;
  readonly linkText?: string;
  readonly entries?: readonly string[];
}

export interface NodeDeltaCheck {
  readonly defaultRoles?: readonly WitnessRole[];
  readonly evidence?: (path: string) => NodeDeltaEvidence | undefined;
  readonly sameOnCtime?: (path: string, node: NodeWitness, observed: string) => boolean;
  readonly sameMembers?: (path: string) => boolean;
  readonly currentEntries?: (path: string, roles: readonly WitnessRole[]) => readonly string[];
}

function sha256OfFile(path: string): string {
  return createHash('sha256').update(readFileSync(path)).digest('hex');
}

function formatOctalMode(mode: string): string {
  try {
    return `0${BigInt(mode).toString(8)}`;
  } catch {
    return mode;
  }
}

function formatStampFields(stamp: ParsedNodeStamp): string {
  return `(dev=${stamp.dev},ino=${stamp.ino},mode=${formatOctalMode(stamp.mode)},size=${stamp.size},mtime=${stamp.mtime},ctime=${stamp.ctime})`;
}

/** Format one structured {@link NodeDelta} for refusal logs and error details. */
function formatNodeDelta(delta: NodeDelta): string {
  const parts: string[] = [`${delta.reason} [${delta.roles.join('+')}] ${delta.path}`];
  if (delta.code !== undefined) parts.push(`(${delta.code})`);
  if (delta.transition !== undefined) parts.push(delta.transition);
  if (delta.oldTarget !== undefined || delta.newTarget !== undefined)
    parts.push(`target=${delta.oldTarget ?? 'none'}->${delta.newTarget ?? 'none'}`);
  if (delta.added !== undefined && delta.added.length > 0) parts.push(`added=[${delta.added.slice(0, 8).join(',')}]`);
  if (delta.removed !== undefined && delta.removed.length > 0)
    parts.push(`removed=[${delta.removed.slice(0, 8).join(',')}]`);
  if (delta.oldLinkText !== undefined || delta.newLinkText !== undefined)
    parts.push(`link=${delta.oldLinkText ?? 'none'}->${delta.newLinkText ?? 'none'}`);
  if (delta.oldSha256 !== undefined || delta.newSha256 !== undefined)
    parts.push(`sha256=${delta.oldSha256?.slice(0, 12) ?? 'none'}->${delta.newSha256?.slice(0, 12) ?? 'none'}`);
  if (delta.oldStamp !== undefined) parts.push(`old=${formatStampFields(delta.oldStamp)}`);
  if (delta.newStamp !== undefined) parts.push(`new=${formatStampFields(delta.newStamp)}`);
  return parts.join(' ');
}

/** Format the first `limit` structured deltas for refusal diagnostics. */
export function formatNodeDeltas(deltas: readonly NodeDelta[], limit = 8): string {
  const shown = deltas.slice(0, limit).map(formatNodeDelta).join('; ');
  return `${shown}${deltas.length > limit ? `; and ${deltas.length - limit} more` : ''}`;
}

function directoryDiffFields(
  before: readonly string[],
  after: readonly string[],
): { readonly added?: readonly string[]; readonly removed?: readonly string[]; readonly unchanged: boolean } {
  const diff = sortedNameDiff(before, after);
  const hasAdded = diff.added[0] !== undefined;
  const hasRemoved = diff.removed[0] !== undefined;
  return {
    ...(hasAdded ? { added: diff.added } : {}),
    ...(hasRemoved ? { removed: diff.removed } : {}),
    unchanged: !hasAdded && !hasRemoved,
  };
}

/**
 * Structured deltas for every witnessed node that moved since it was captured.
 * Reports reason (`members`/`moved`/`ctime`/`missing`), witness roles, path, old/new stat fields, added/removed
 * sorted directory names, changed link targets/hashes, and missing/resolved transitions.
 */
export function movedNodeDeltas(nodes: readonly NodeWitness[], check?: NodeDeltaCheck): NodeDelta[] {
  const deltas: NodeDelta[] = [];
  for (const node of nodes) {
    const rec = check?.evidence?.(node.path);
    const roles = rec?.roles ?? node.roles ?? check?.defaultRoles ?? ['product'];
    const oldStamp = parseNodeStamp(node.stamp);
    let stats: BigIntStats;
    try {
      stats = lstatSync(node.path, { bigint: true });
    } catch (error) {
      if (!systemError(error)) throw error;
      deltas.push({
        reason: 'missing',
        roles,
        path: node.path,
        code: error.code,
        oldStamp,
        transition: 'resolved->missing',
      });
      continue;
    }
    const observed = nodeStamp(stats);
    const move = stampMove(node.stamp, observed);
    if (move === 'same') continue;
    const newStamp = parseNodeStamp(observed);
    if (move === 'ctime') {
      if (check?.sameOnCtime?.(node.path, node, observed) === true) continue;
      let oldSha256: string | undefined;
      let newSha256: string | undefined;
      let oldLinkText: string | undefined;
      let newLinkText: string | undefined;
      let added: readonly string[] | undefined;
      let removed: readonly string[] | undefined;
      if (rec?.type === 'file' && stats.isFile()) {
        const current = sha256OfFile(node.path);
        if (rec.sha256 !== current) {
          oldSha256 = rec.sha256;
          newSha256 = current;
        }
      } else if (rec?.type === 'symlink' && stats.isSymbolicLink()) {
        const current = readlinkSync(node.path);
        if (rec.linkText !== current) {
          oldLinkText = rec.linkText;
          newLinkText = current;
        }
      } else if (rec?.type === 'directory' && stats.isDirectory() && rec.entries !== undefined) {
        const currentEntries = check?.currentEntries?.(node.path, roles) ?? roleDirectoryMembers(node.path, roles);
        const diff = directoryDiffFields(rec.entries, currentEntries);
        added = diff.added;
        removed = diff.removed;
      }
      deltas.push({
        reason: 'ctime',
        roles,
        path: node.path,
        oldStamp,
        newStamp,
        ...(added === undefined ? {} : { added }),
        ...(removed === undefined ? {} : { removed }),
        ...(oldLinkText === undefined && newLinkText === undefined ? {} : { oldLinkText, newLinkText }),
        ...(oldSha256 === undefined && newSha256 === undefined ? {} : { oldSha256, newSha256 }),
      });
      continue;
    }
    if (move === 'members') {
      if (check?.sameMembers?.(node.path) === true) continue;
      const currentEntries = check?.currentEntries?.(node.path, roles) ?? roleDirectoryMembers(node.path, roles);
      const diff = rec?.entries !== undefined ? directoryDiffFields(rec.entries, currentEntries) : undefined;
      deltas.push({
        reason: 'members',
        roles,
        path: node.path,
        oldStamp,
        newStamp,
        ...(diff?.added === undefined ? {} : { added: diff.added }),
        ...(diff?.removed === undefined ? {} : { removed: diff.removed }),
      });
      continue;
    }
    // move === 'moved': fail closed on every unproven node replacement or mutation (end-state byte equality cannot
    // prove that an intermediate generation did not execute before a later swap back).
    if (stats.isFile() && rec?.type === 'file') {
      const actualSha256 = sha256OfFile(node.path);
      deltas.push({
        reason: 'moved',
        roles,
        path: node.path,
        oldStamp,
        newStamp,
        ...(rec.sha256 !== actualSha256 ? { oldSha256: rec.sha256, newSha256: actualSha256 } : {}),
      });
      continue;
    }
    if (stats.isDirectory() && rec?.type === 'directory') {
      const currentEntries = check?.currentEntries?.(node.path, roles) ?? roleDirectoryMembers(node.path, roles);
      const diff = rec.entries !== undefined ? directoryDiffFields(rec.entries, currentEntries) : undefined;
      const sameEntries = diff?.unchanged === true;
      deltas.push({
        reason: sameEntries ? 'moved' : 'members',
        roles,
        path: node.path,
        oldStamp,
        newStamp,
        ...(diff?.added === undefined ? {} : { added: diff.added }),
        ...(diff?.removed === undefined ? {} : { removed: diff.removed }),
      });
      continue;
    }
    if (stats.isSymbolicLink() && rec?.type === 'symlink') {
      const actualLink = readlinkSync(node.path);
      deltas.push({
        reason: 'moved',
        roles,
        path: node.path,
        oldStamp,
        newStamp,
        ...(rec.linkText !== actualLink
          ? { oldLinkText: rec.linkText, newLinkText: actualLink, transition: 'alias-retargeted' }
          : {}),
      });
      continue;
    }
    deltas.push({ reason: 'moved', roles, path: node.path, oldStamp, newStamp });
  }
  return deltas;
}

/**
 * The witnessed nodes whose stamp is no longer the one read, named for a refusal (the first eight in witness order, a
 * gone one with its error code, and how many more), or null when none moved. A node whose device, inode, mode, size
 * and mtime are unchanged and only its ctime moved (a same-mode chmod, which Bun's bin linking does to a shared store
 * file on any checkout's install), or whose ctime was recorded unproven ({@link recordedStamp}), asks for a comparison,
 * not a verdict: `same` re-reads it, and one it finds as recorded has not changed. A directory whose size or mtime
 * moved (`members`, {@link stampMove}) asks `members` whether its membership is still the recorded one. Without
 * them every move counts.
 */
export function movedNodes(
  nodes: readonly NodeWitness[],
  same: (path: string) => boolean = () => false,
  members: (path: string) => boolean = () => false,
): string | null {
  const moved: string[] = [];
  for (const node of nodes) {
    try {
      const move = stampMove(node.stamp, nodeStamp(lstatSync(node.path, { bigint: true })));
      if (move === 'same') continue;
      const unchanged = move === 'ctime' ? same(node.path) : move === 'members' && members(node.path);
      if (!unchanged) moved.push(node.path);
    } catch (error) {
      if (!systemError(error)) throw error;
      moved.push(`${node.path} (${error.code})`);
    }
  }
  if (moved.length === 0) return null;
  return `${moved.slice(0, 8).join(', ')}${moved.length > 8 ? ` and ${moved.length - 8} more` : ''}`;
}

/** Membership and content are exact. Outputs do not exempt manifests or
 * newly created/deleted files; this graph witness has no output exclusions.
 */
export function snapshotsEqual(left: WorkspaceSnapshot, right: WorkspaceSnapshot): boolean {
  if (!left.stable || !right.stable || left.files.length !== right.files.length) return false;
  const hashes = new Map(left.files.map(({ file, hash }) => [file, hash]));
  return right.files.every(({ file, hash }) => hashes.get(file) === hash);
}

export function reusableGraph(
  witness: GraphWitness | null,
  workspaceRoot: string,
  environment: string,
  installation: string | null,
  snapshot: WorkspaceSnapshot,
): ProjectGraph | null {
  return witness !== null &&
    witness.version === 2 &&
    witness.workspaceRoot === workspaceRoot &&
    installation !== null &&
    witness.installation === installation &&
    witness.environment === environment &&
    snapshotsEqual(witness.snapshot, snapshot)
    ? witness.projectGraph
    : null;
}

/** What {@link graphInstallationIdentity} binds: resolution edges `[from, name, physical manifest]`, node stamps as
 * read and file hashes, read once. `unproven` names the files this census read in the tick they changed in
 * ({@link unproven}); it is not part of the identity, only what a later census that reuses these hashes must re-read.
 */
export interface GraphInstallationCensus {
  readonly resolutions: readonly (readonly [string, string, string | null])[];
  readonly nodes: readonly NodeWitness[];
  readonly files: readonly { readonly path: string; readonly sha256: string }[];
  readonly unproven: readonly string[];
}

/** Plugins with opaque external graph inputs cannot borrow this proof.
 * For the repository plugin and Nx, bind the entire owned module/file tree
 * and its dependency/optional/peer resolution closure, including each alias,
 * physical target and package manifest. SHA-256 binds every regular file's
 * bytes, including manifest metadata; pre/post node stamps still reject a
 * tree that moved while reading. A missing optional dependency is recorded too.
 * `previous` is a hash source only ({@link graphInstallationCensus}): a file whose stamp has not moved since it read
 * the file is not read again.
 */
export function graphInstallationIdentity(
  workspaceRoot: string,
  nxJson: NxJsonConfiguration,
  resolvePackage: typeof readModulePackageJsonWithoutFallbacks,
  expand: typeof expandOutputs,
  localInputs: GraphInputContractProof | null,
  onUnproved?: (detail: string) => void,
  previous?: GraphInstallationCensus,
): string | null {
  const census = provenInstallationCensus(
    workspaceRoot,
    nxJson,
    resolvePackage,
    expand,
    localInputs,
    onUnproved,
    previous,
  );
  return census === null ? null : installationIdentityOf(census, localInputs);
}

/** The identity {@link graphInstallationIdentity} names for a proven census: what it read, never what it reused. */
export function installationIdentityOf(
  { resolutions, nodes, files }: GraphInstallationCensus,
  localInputs: GraphInputContractProof | null,
): string {
  return JSON.stringify({ resolutions, nodes, files, localInputs: localInputs?.identity ?? null });
}

/** The census behind a recorded identity ({@link installationIdentityOf}) and its unproven files, or `undefined` for
 * one that does not parse: a hash source for {@link graphInstallationCensus}, never a proof.
 */
export function recordedInstallationCensus(
  identity: string,
  unproven: readonly string[],
): GraphInstallationCensus | undefined {
  try {
    const recorded = typia.json.isParse<Omit<GraphInstallationCensus, 'unproven'>>(identity);
    return recorded === null
      ? undefined
      : { resolutions: recorded.resolutions, nodes: recorded.nodes, files: recorded.files, unproven };
  } catch (error) {
    if (error instanceof SyntaxError) return undefined;
    throw error;
  }
}

/** The census a caller recorded at `path`, `unproven` included: a hash source for {@link graphInstallationCensus}, never a
 * proof. An absent, unreadable or malformed record is no hash source, and the next census reads every file.
 */
export function readInstallationCensus(path: string): GraphInstallationCensus | undefined {
  try {
    return typia.json.isParse<GraphInstallationCensus>(readFileSync(path, 'utf8')) ?? undefined;
  } catch (error) {
    if (error instanceof SyntaxError || systemError(error)) return undefined;
    throw error;
  }
}

/**
 * The hash `census` read of the file at `path`, while `stats` is the stamp it read the file at and it did not read the
 * file in the tick it changed in ({@link unproven}); otherwise `undefined`, and the caller reads the bytes. A second
 * reader of a file the census holds takes this instead of reading it again: a write landing between two reads could
 * make them disagree, and a write since the census moves the stamp, so it is read again.
 */
export function censusFileHashes(
  census: GraphInstallationCensus,
): (path: string, stats: StampFields) => string | undefined {
  const unprovenFiles = new Set(census.unproven);
  const stamps = new Map(census.nodes.map(({ path, stamp }) => [path, stamp]));
  const hashes = new Map(census.files.map(({ path, sha256 }) => [path, sha256]));
  return (path, stats) =>
    unprovenFiles.has(path) || stamps.get(path) !== nodeStamp(stats) ? undefined : hashes.get(path);
}

/**
 * A {@link graphInstallationCensus} that no node moved during: every node is read again after the census, and one
 * whose stamp moved fails it, unless only its ctime moved and its bytes are the ones hashed. `previous` is what the
 * census may take hashes from. `null`, with `onUnproved` told why, for a closure that cannot be read or that moved.
 */
export function provenInstallationCensus(
  workspaceRoot: string,
  nxJson: NxJsonConfiguration,
  resolvePackage: typeof readModulePackageJsonWithoutFallbacks,
  expand: typeof expandOutputs,
  localInputs: GraphInputContractProof | null,
  onUnproved?: (detail: string) => void,
  previous?: GraphInstallationCensus,
): GraphInstallationCensus | null {
  const reads = new Map<string, CensusRead>();
  const publications: PublicationSpec[] = [];
  const census = graphInstallationCensus(
    workspaceRoot,
    nxJson,
    resolvePackage,
    expand,
    localInputs,
    onUnproved,
    previous,
    reads,
    publications,
  );
  if (census === null) return null;
  try {
    // A file whose ctime alone moved is re-hashed: Bun's bin linking on any checkout's install re-chmods a shared
    // store file to the mode it already has. Publication globs are always re-expanded unconditionally so newly matched
    // files inside existing previously-empty nested subdirectories are caught even when recorded parent stamps did not
    // move, while sibling scratch outside publication globs (such as `<pkg>/.cache`) does not falsely invalidate.
    const hashes = new Map(census.files.map(({ path, sha256 }) => [path, sha256]));
    const recordedPaths = new Set(census.nodes.map(({ path }) => path));
    const { selections, deltas: pubDeltas } = publicationSelectionDeltas(publications, recordedPaths, expand);
    const currentEntries = (path: string, roles: readonly WitnessRole[]) =>
      roleDirectoryMembers(path, roles, selections);
    const deltas = mergeNodeDeltas(
      movedNodeDeltas(census.nodes, {
        defaultRoles: ['publication'],
        evidence: (path) => {
          const read = reads.get(path);
          const sha256 = hashes.get(path);
          if (read === undefined)
            return sha256 === undefined ? undefined : { roles: ['publication'], type: 'file', sha256 };
          const mode = Number(read.stats.mode & 0o7777n);
          if (read.stats.isDirectory())
            return { roles: ['publication'], type: 'directory', mode, entries: read.entries };
          if (read.stats.isSymbolicLink()) return { roles: ['publication'], type: 'symlink', mode };
          return { roles: ['publication'], type: 'file', mode, sha256 };
        },
        sameOnCtime: (path) => {
          const expected = hashes.get(path);
          return expected !== undefined && expected === sha256OfFile(path);
        },
        sameMembers: (path) => {
          if (!allowsBenignDirectoryChurn(path, ['publication'], selections)) return false;
          const read = reads.get(path);
          if (read?.entries === undefined) return false;
          const now = currentEntries(path, ['publication']);
          return read.entries.length === now.length && read.entries.every((entry, index) => entry === now[index]);
        },
        currentEntries,
      }),
      pubDeltas,
    );
    if (deltas.length > 0) {
      onUnproved?.(`Installed module node changed during inspection: ${formatNodeDeltas(deltas)}`);
      return null;
    }
  } catch (error) {
    if (systemError(error) && ['EACCES', 'EPERM', 'EIO'].includes(error.code)) throw error;
    if (error instanceof Error) {
      onUnproved?.(error.message);
      return null;
    }
    throw error;
  }
  return census;
}

/**
 * One read of the installation closure {@link graphInstallationIdentity} binds, without its final check that no node
 * moved while it was read: what a caller that needs the closure, not a proof of it, reads. `null`, with `onUnproved`
 * told why, for a closure that cannot be read.
 *
 * Every census resolves every edge, lists every directory and stats every node; only file bytes are reused. A file
 * takes its hash from `previous` when its stamp (device, inode, mode, size, and mtime and ctime in nanoseconds) is
 * the one `previous` read and `previous` did not read it in the tick it changed in. A write moves a file's ctime to
 * the tick it happens in, so a file written since `previous` stat-ed it, even between that stat and its read, one
 * whose stamp `previous` lacks, and one `previous` recorded unproven are read again; `previous` need not be proven.
 * The key is the stamp, not a cheaper generation (a resolution, a manifest, an install marker): a rebuild of a
 * developer-linked package, this plugin's own `dist`, rewrites its files in place and moves none of those, so a census
 * keyed on them would describe a tree that is no longer there. `reads`, when given, receives what this census read of
 * each node ({@link CensusRead}).
 */
export function graphInstallationCensus(
  workspaceRoot: string,
  nxJson: NxJsonConfiguration,
  resolvePackage: typeof readModulePackageJsonWithoutFallbacks,
  expand: typeof expandOutputs,
  localInputs: GraphInputContractProof | null,
  onUnproved?: (detail: string) => void,
  previous?: GraphInstallationCensus,
  reads?: Map<string, CensusRead>,
  publications?: PublicationSpec[],
): GraphInstallationCensus | null {
  const plugins = (nxJson.plugins ?? []).map((plugin) => (typeof plugin === 'string' ? plugin : plugin.plugin));
  const unproved = plugins.filter(
    (plugin) => plugin !== '@smoothbricks/nx-plugin' && !localInputs?.plugins.includes(plugin),
  );
  if (unproved.length > 0) {
    onUnproved?.(`Unproved configured graph plugins: ${unproved.join(', ')}`);
    return null;
  }
  const start = censusStart();
  const nodes: NodeWitness[] = [];
  const files: { path: string; sha256: string }[] = [];
  const unprovenFiles: string[] = [];
  // The stamps `previous` read its files at, those it read in their change tick left out, and the hashes it read.
  const recordedUnproven = new Set(previous?.unproven);
  const recordedStamps = new Map<string, string>();
  for (const { path, stamp } of previous?.nodes ?? []) if (!recordedUnproven.has(path)) recordedStamps.set(path, stamp);
  const recordedHashes = new Map(previous?.files.map(({ path, sha256 }) => [path, sha256]));
  const buffer = Buffer.allocUnsafe(64 * 1024);
  const resolutions: [string, string, string | null][] = [];
  const visited = new Set<string>();
  const declaredDirectoryLinks = new Set<string>();
  const expandedRoots = new Set<string>();
  function walk(path: string, selected?: ReadonlySet<string>): void {
    const stats = lstatSync(path, { bigint: true });
    const stamp = nodeStamp(stats);
    nodes.push({ path, stamp });
    reads?.set(path, { stats, start, role: 'publication' });
    if (stats.isSymbolicLink()) {
      const physical = realpathSync(path);
      if (lstatSync(physical).isDirectory() && !declaredDirectoryLinks.has(path)) {
        throw new Error(`Unproved directory link in graph package: ${path}`);
      }
      walk(physical);
    } else if (stats.isDirectory()) {
      const visible = expandedRoots.has(path) ? undefined : selected;
      const entries = directoryMembers(path).filter(
        (name) =>
          name !== 'node_modules' &&
          name !== '.git' &&
          name !== '.nx' &&
          (visible === undefined || visible.has(join(path, name))),
      );
      reads?.set(path, { stats, start, entries, role: 'publication' });
      for (const name of entries) walk(join(path, name), visible);
    } else if (!stats.isFile()) {
      throw new Error(`Unproved graph package node: ${path}`);
    } else {
      if (unproven(stats, start)) unprovenFiles.push(path);
      const recorded = recordedStamps.get(path) === stamp ? recordedHashes.get(path) : undefined;
      files.push({ path, sha256: recorded ?? fileHash(path) });
    }
  }
  function fileHash(path: string): string {
    const hash = createHash('sha256');
    const fd = openSync(path, 'r');
    try {
      for (let count = readSync(fd, buffer); count > 0; count = readSync(fd, buffer)) {
        hash.update(buffer.subarray(0, count));
      }
    } finally {
      closeSync(fd);
    }
    return hash.digest('hex');
  }
  function installedManifest(name: string, from: string): InstalledPackageManifest {
    try {
      return resolvePackage(name, [from]);
    } catch (original) {
      if (systemError(original) && ['EACCES', 'EPERM', 'EIO'].includes(original.code)) throw original;
      // A package may expose only subpaths: its dependency declaration still owns its installed manifest and files.
      for (const directory of createRequire(join(from, 'package.json')).resolve.paths(`${name}/package.json`) ?? []) {
        const path = join(directory, name, 'package.json');
        try {
          const packageJson = typia.json.assertParse<PackageJson>(readFileSync(path, 'utf8'));
          return { path, packageJson };
        } catch (error) {
          if (systemError(error) && ['ENOENT', 'ENOTDIR'].includes(error.code)) continue;
          throw error;
        }
      }
      throw original;
    }
  }
  function visit(name: string, from: string, optional: boolean): void {
    let resolved: InstalledPackageManifest;
    try {
      resolved = installedManifest(name, from);
    } catch (error) {
      if (optional && systemError(error) && error.code === 'MODULE_NOT_FOUND') {
        resolutions.push([from, name, null]);
        return;
      }
      throw error;
    }
    const physical = realpathSync(resolved.path);
    resolutions.push([from, name, physical]);
    if (visited.has(physical)) return;
    visited.add(physical);
    const packageRoot = dirname(physical);
    const manifest = resolved.packageJson;
    // Explicit publication owns this tree; unknown declarations keep the conservative full census.
    if (manifest.files !== undefined && manifest.files.length > 0) {
      const patterns = manifest.files.map((pattern) => {
        const negative = pattern.startsWith('!');
        const relativePattern = (negative ? pattern.slice(1) : pattern).replace(/^\/+/u, '') || '.';
        return negative ? `!${relativePattern}` : relativePattern;
      });
      const declared = new Set<string>();
      const literal = (pattern: string) => !/[*?[\]{}]/u.test(pattern);
      const validate = (entry: string) => {
        if (isAbsolute(entry) || entry.split(/[\\/]/u).includes('..'))
          throw new Error(`Published graph package path escapes its owner: ${entry}`);
      };
      const addDeclaration = (entry: string) => {
        validate(entry);
        if (literal(entry)) {
          const absolute = resolve(packageRoot, entry);
          declared.add(relative(packageRoot, absolute));
          declaredDirectoryLinks.add(absolute);
        }
      };
      for (const pattern of patterns) {
        validate(pattern.startsWith('!') ? pattern.slice(1) : pattern);
        if (!pattern.startsWith('!')) addDeclaration(pattern);
      }
      const exported = (value: unknown): void => {
        if (typeof value === 'string') {
          if (value.startsWith('./')) {
            patterns.push(value);
            addDeclaration(value);
          }
        } else if (Array.isArray(value)) {
          for (const entry of value) exported(entry);
        } else if (typeof value === 'object' && value !== null) {
          for (const entry of Object.values(value)) exported(entry);
        }
      };
      const addEntrypoint = (entry: string) => {
        const normalized = entry.replace(/^\.\//u, '').replace(/^\/+/u, '');
        if (normalized.length === 0) return;
        patterns.push(normalized);
        addDeclaration(normalized);
      };
      if (typeof manifest.main === 'string') addEntrypoint(manifest.main);
      if (typeof manifest.module === 'string') addEntrypoint(manifest.module);
      if (typeof manifest.bin === 'string') addEntrypoint(manifest.bin);
      else if (typeof manifest.bin === 'object' && manifest.bin !== null) {
        for (const entry of Object.values(manifest.bin)) {
          if (typeof entry === 'string') addEntrypoint(entry);
        }
      }
      if (manifest.main === undefined && manifest.exports === undefined) {
        for (const fallback of ['index.js', 'index.json', 'index.node']) addDeclaration(fallback);
      }
      exported(manifest.exports);
      const spec: PublicationSpec = { packageRoot, patterns, declared: [...declared].sort() };
      publications?.push(spec);
      const selection = expandPublicationSelection(spec, expand);
      for (const expandedRoot of selection.expandedRoots) expandedRoots.add(expandedRoot);
      walk(packageRoot, selection.selected);
    } else {
      walk(packageRoot);
    }
    const dependencies = { ...manifest.peerDependencies, ...manifest.dependencies, ...manifest.optionalDependencies };
    for (const dependency of Object.keys(dependencies).sort()) {
      visit(
        dependency,
        packageRoot,
        manifest.optionalDependencies?.[dependency] !== undefined ||
          manifest.peerDependenciesMeta?.[dependency]?.optional === true,
      );
    }
  }
  try {
    for (const name of ['nx', ...plugins.filter((plugin) => plugin === '@smoothbricks/nx-plugin')])
      visit(name, workspaceRoot, false);
    for (const input of localInputs?.packages ?? []) visit(input.name, input.from, false);
    visit('typescript', workspaceRoot, true);
    return { resolutions, nodes, files, unproven: unprovenFiles };
  } catch (error) {
    if (systemError(error) && ['EACCES', 'EPERM', 'EIO'].includes(error.code)) throw error;
    // Installation uncertainty disables only graph reuse. Nx's authoritative
    // RPC remains responsible for diagnosing invalid plugin installations.
    if (error instanceof Error) {
      onUnproved?.(error.message);
      return null;
    }
    throw error;
  }
}

export interface ArtifactWitness {
  readonly version: 1;
  readonly workspaceRoot: string;
  readonly claims: string;
  readonly nodes: readonly (NodeWitness & { readonly taskId: string })[];
}

export function readArtifactWitness(path: string): ArtifactWitness | null {
  try {
    return typia.json.isParse<ArtifactWitness>(readFileSync(path, 'utf8'));
  } catch (error) {
    if (error instanceof SyntaxError || systemError(error)) return null;
    throw error;
  }
}

function systemError(error: unknown): error is Error & { code: string } {
  return error instanceof Error && 'code' in error && typeof error.code === 'string';
}
