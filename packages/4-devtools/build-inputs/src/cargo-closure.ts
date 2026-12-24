/**
 * What Cargo resolves for a build, read from `cargo metadata`: the one computation behind every statement of the part
 * of `Cargo.lock` a Cargo build reads. The nx-plugin keys a Cargo task on it (its `cargo-lock:` nodes) and a build's
 * input record states it beside the outputs (`cargoLockInputs`), so the key that restores an output and the record
 * that judges it cannot disagree about a lockfile entry.
 *
 * Cargo opens the whole lockfile and compiles only what the selected packages reach: an entry of another crate's
 * closure gives the artifact no byte. So neither statement holds the file; both hold the closure.
 */
import { dirname, sep } from 'node:path';
import type { Acyclic, CheckFree, NoThrow } from '@smoothbricks/aspects';
import { scanCargoMetadataJson } from './cargo-metadata-json.js';

/** How a package declares a dependency: `[dependencies]` (null), `[dev-dependencies]` or `[build-dependencies]`. */
export type CargoDependencyKind = null | 'dev' | 'build';

/** The fields of `cargo metadata --format-version 1` this module and the nx-plugin's resolution cache read. */
export interface CargoMetadata extends Acyclic {
  packages: {
    id: string;
    name: string;
    version: string;
    source: string | null;
    manifest_path: string;
    targets: { src_path: string }[];
    /** Added by the nx-plugin's cache after Cargo identifies each local package's governing workspace. */
    governing_manifest_path?: string;
  }[];
  resolve: { nodes: { id: string; deps: { pkg: string; dep_kinds: { kind: CargoDependencyKind }[] }[] }[] } | null;
  workspace_members: string[];
  workspace_root: string;
}

/**
 * Narrowed field by field in one static JSON scan, not by typia: graph inference imports this module, and a workspace
 * that loads the plugin from its sources runs them without typia's compile-time transform.
 */
/** @checkfree */
export function parseCargoMetadata(json: string): CheckFree<CargoMetadata> {
  return scanCargoMetadataJson(json).metadata;
}

/**
 * Parses `cargo metadata --format-version 1` and extracts its `target_directory` in a single static scan pass.
 */
/** @checkfree */
export function parseCargoMetadataWithTarget(json: string): CheckFree<{
  readonly metadata: CargoMetadata;
  readonly targetDirectory: string;
}> {
  const { metadata, targetDirectory } = scanCargoMetadataJson(json);
  if (targetDirectory === undefined) throw new Error('cargo metadata names no target_directory');
  return { metadata, targetDirectory };
}

/** One resolved dependency of a package: the package it resolved to, and whether every declaration of it is a dev one. */
export interface CargoEdge extends Acyclic {
  readonly pkg: string;
  /** Cargo builds this dependency for the dependent's tests, examples and benches only. */
  readonly devOnly: boolean;
}

/** Every package Cargo builds for a selection, by package id, each with the dependencies Cargo builds for it. */
export type CargoClosure = ReadonlyMap<string, readonly string[]>;

/** A package `Cargo.lock` pins (registry, git, alternate registry) as the lockfile names it. */
export interface PinnedCargoPackage extends Acyclic {
  readonly name: string;
  readonly version: string;
  /** The lockfile's `source`, which for a git dependency names the pinned commit that the package id alone does not. */
  readonly source: string;
}

/** The part of a Cargo resolve that decides which lockfile entries a selection reaches. Every path is canonical. */
export interface CargoLockResolve extends Acyclic {
  /** The canonical Cargo workspace root, whose `Cargo.lock` the resolve read. */
  readonly root: string;
  /** The mutable (path) packages. */
  readonly local: readonly {
    readonly id: string;
    readonly name: string;
    readonly version: string;
    readonly manifest: string;
  }[];
  /** Every package `Cargo.lock` pins, by package id. */
  readonly pinned: ReadonlyMap<string, PinnedCargoPackage>;
  /** Every dependency edge by package id, or null when Cargo reported no resolution. */
  readonly edges: ReadonlyMap<string, readonly CargoEdge[]> | null;
}

/** Every dependency edge of `metadata` by package id, or null when Cargo reported no resolution. */
/** @checkfree */
export function cargoEdges(metadata: CargoMetadata): NoThrow<CheckFree<Map<string, CargoEdge[]> | null>> {
  if (metadata.resolve === null) return null;
  const out = new Map<string, CargoEdge[]>();
  const nodes = metadata.resolve.nodes;
  for (let i = 0; i < nodes.length; i += 1) {
    const node = nodes[i];
    if (node === undefined) continue;
    const rawDeps = node.deps;
    const deps: CargoEdge[] = [];
    for (let j = 0; j < rawDeps.length; j += 1) {
      const dep = rawDeps[j];
      if (dep === undefined) continue;
      let devOnly = true;
      const kinds = dep.dep_kinds;
      for (let k = 0; k < kinds.length; k += 1) {
        const entry = kinds[k];
        if (entry !== undefined && entry.kind !== 'dev') {
          devOnly = false;
          break;
        }
      }
      deps.push({ pkg: dep.pkg, devOnly });
    }
    out.set(node.id, deps);
  }
  return out;
}

/** Every package of `metadata` that `Cargo.lock` pins, by package id. */
/** @checkfree */
export function pinnedPackages(metadata: CargoMetadata): NoThrow<CheckFree<Map<string, PinnedCargoPackage>>> {
  const out = new Map<string, PinnedCargoPackage>();
  const pkgs = metadata.packages;
  for (let i = 0; i < pkgs.length; i += 1) {
    const pkg = pkgs[i];
    if (pkg === undefined || pkg.source === null) continue;
    out.set(pkg.id, { name: pkg.name, version: pkg.version, source: pkg.source });
  }
  return out;
}

/** The resolve of `metadata`, whose paths the caller has made canonical. */
/** @checkfree */
export function cargoLockResolve(metadata: CargoMetadata): NoThrow<CheckFree<CargoLockResolve>> {
  const local: {
    readonly id: string;
    readonly name: string;
    readonly version: string;
    readonly manifest: string;
  }[] = [];
  const pinned = new Map<string, PinnedCargoPackage>();
  const pkgs = metadata.packages;
  for (let i = 0; i < pkgs.length; i += 1) {
    const pkg = pkgs[i];
    if (pkg === undefined) continue;
    if (pkg.source === null) {
      local.push({ id: pkg.id, name: pkg.name, version: pkg.version, manifest: pkg.manifest_path });
    } else {
      pinned.set(pkg.id, { name: pkg.name, version: pkg.version, source: pkg.source });
    }
  }
  return {
    root: metadata.workspace_root,
    local,
    pinned,
    edges: cargoEdges(metadata),
  };
}

/** The local packages whose directory is `directory` (canonical) or lies under it. */
/** @checkfree */
export function localPackagesUnder<Package extends { readonly manifest: string }>(
  local: readonly Package[],
  directory: string,
): NoThrow<CheckFree<Package[]>> {
  const prefix = directory.endsWith(sep) ? directory : `${directory}${sep}`;
  const out: Package[] = [];
  for (let i = 0; i < local.length; i += 1) {
    const pkg = local[i];
    if (pkg === undefined || !pkg.manifest.startsWith(prefix)) continue;
    const at = dirname(pkg.manifest);
    if (at === directory || at.startsWith(prefix)) out.push(pkg);
  }
  return out;
}

const EMPTY_EDGES: readonly string[] = [];

/** @checkfree */
export function buildClosure(
  cargo: Pick<CargoLockResolve, 'edges'>,
  selected: readonly string[],
  built: readonly string[] = [],
): CheckFree<CargoClosure> {
  if (cargo.edges === null) throw new Error('cargo metadata reported no dependency resolution');
  const selLen = selected.length;
  const singleRoot = selLen === 1 ? selected[0] : undefined;
  const roots = selLen > 1 ? new Set(selected) : null;
  const reached = new Map<string, readonly string[]>();
  const pending: string[] = [];
  for (let i = 0; i < built.length; i += 1) {
    const id = built[i];
    if (id !== undefined && !reached.has(id)) {
      reached.set(id, EMPTY_EDGES);
      pending.push(id);
    }
  }
  for (let i = 0; i < selLen; i += 1) {
    const id = selected[i];
    if (id !== undefined && !reached.has(id)) {
      reached.set(id, EMPTY_EDGES);
      pending.push(id);
    }
  }
  for (let at = 0; at < pending.length; at += 1) {
    const id = pending[at];
    if (id === undefined) continue;
    const isRoot = selLen === 0 ? false : singleRoot !== undefined ? id === singleRoot : (roots?.has(id) ?? false);
    const rawEdges = cargo.edges.get(id);
    if (rawEdges === undefined || rawEdges.length === 0) continue;
    let edges: string[] | null = null;
    for (let j = 0; j < rawEdges.length; j += 1) {
      const edge = rawEdges[j];
      if (edge === undefined || (!isRoot && edge.devOnly)) continue;
      if (edges === null) edges = [];
      edges.push(edge.pkg);
      if (!reached.has(edge.pkg)) {
        reached.set(edge.pkg, EMPTY_EDGES);
        pending.push(edge.pkg);
      }
    }
    if (edges !== null) reached.set(id, edges);
  }
  return reached;
}

/** @checkfree */
export function lockClosure(cargo: CargoLockResolve, closure: CargoClosure): CheckFree<Record<string, string[]>> {
  if (closure.size === 0) return {};
  const localById = new Map<string, { readonly name: string; readonly version: string }>();
  for (const pkg of cargo.local) localById.set(pkg.id, pkg);
  const spelled = new Map<string, string>();
  const spell = (id: string): string => {
    const hit = spelled.get(id);
    if (hit !== undefined) return hit;
    const loc = localById.get(id);
    if (loc !== undefined) {
      const s = `${loc.name} ${loc.version}`;
      spelled.set(id, s);
      return s;
    }
    const pin = cargo.pinned.get(id);
    if (pin !== undefined) {
      const s = `${pin.name} ${pin.version} (${pin.source})`;
      spelled.set(id, s);
      return s;
    }
    throw new Error(`cargo metadata resolved ${id} and reported no package of that id`);
  };
  const rows = new Map<string, Set<string>>();
  for (const [id, built] of closure) {
    const key = spell(id);
    let row = rows.get(key);
    if (row === undefined) {
      row = new Set<string>();
      rows.set(key, row);
    }
    for (const dependency of built) row.add(spell(dependency));
  }
  const keys = [...rows.keys()].sort();
  const out: Record<string, string[]> = {};
  for (let i = 0; i < keys.length; i += 1) {
    const k = keys[i];
    if (k === undefined) continue;
    const deps = rows.get(k);
    out[k] = deps !== undefined ? [...deps].sort() : [];
  }
  return out;
}
