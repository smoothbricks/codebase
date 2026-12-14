import { createHash } from 'node:crypto';
import { parse as parseToml } from 'smol-toml';
import { isRecord } from './type-guards.js';

export interface LockedCargoPackage {
  readonly name: string;
  readonly version: string;
  readonly source: string | null;
  readonly checksum: string | null;
  readonly dependencies: readonly string[];
  readonly replace: string | null;
}

export type CargoLockSliceResult<T> =
  { readonly ok: true; readonly value: T } | { readonly ok: false; readonly error: string };

export interface CargoLockSliceRequest {
  readonly exact: readonly string[];
  readonly crates: readonly string[];
  readonly manifestDeps: readonly string[];
  readonly lockPath: string;
  readonly manifestPath: string;
}

const KNOWN_LOCK_KEYS = new Set(['version', 'package', 'root', 'metadata', 'patch']);
const KNOWN_PACKAGE_KEYS = new Set(['name', 'version', 'source', 'checksum', 'dependencies', 'replace']);
const DEP_SPEC = /^(\S+)(?: (\S+)(?: \(([^)]+)\))?)?$/;

function optionalString(
  record: Record<string, unknown>,
  field: string,
  context: string,
): CargoLockSliceResult<string | null> {
  const value = record[field];
  if (value === undefined) return { ok: true, value: null };
  if (typeof value !== 'string') return { ok: false, error: `${context}.${field} must be a string` };
  return { ok: true, value };
}

function parsePackageRecord(raw: unknown, context: string): CargoLockSliceResult<LockedCargoPackage> {
  if (!isRecord(raw)) return { ok: false, error: `${context} must be a table` };
  for (const key of Object.keys(raw)) {
    if (!KNOWN_PACKAGE_KEYS.has(key)) {
      return { ok: false, error: `${context} contains unexpected Cargo.lock field "${key}"` };
    }
  }
  const name = raw.name;
  const version = raw.version;
  if (typeof name !== 'string' || name.length === 0) {
    return { ok: false, error: `${context}.name must be a non-empty string` };
  }
  if (typeof version !== 'string' || version.length === 0) {
    return { ok: false, error: `${context}.version must be a non-empty string` };
  }
  const source = optionalString(raw, 'source', context);
  if (!source.ok) return source;
  const checksum = optionalString(raw, 'checksum', context);
  if (!checksum.ok) return checksum;
  const replace = optionalString(raw, 'replace', context);
  if (!replace.ok) return replace;

  const rawDeps = raw.dependencies;
  const dependencies: string[] = [];
  if (rawDeps !== undefined) {
    if (!Array.isArray(rawDeps)) {
      return { ok: false, error: `${context}.dependencies must be an array` };
    }
    for (const [index, entry] of rawDeps.entries()) {
      if (typeof entry !== 'string') {
        return { ok: false, error: `${context}.dependencies[${index}] must be a string` };
      }
      dependencies.push(entry);
    }
  }
  dependencies.sort();
  return {
    ok: true,
    value: {
      name,
      version,
      source: source.value,
      checksum: checksum.value,
      dependencies,
      replace: replace.value,
    },
  };
}

/** Parse `Cargo.lock` text strictly into locked package records. */
export function parseCargoLock(text: string): CargoLockSliceResult<readonly LockedCargoPackage[]> {
  let parsed: unknown;
  try {
    parsed = parseToml(text);
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error);
    return { ok: false, error: `Cargo.lock is not valid TOML: ${detail}` };
  }
  if (!isRecord(parsed)) return { ok: false, error: 'Cargo.lock root must be a TOML table' };
  for (const key of Object.keys(parsed)) {
    if (!KNOWN_LOCK_KEYS.has(key)) {
      return { ok: false, error: `Cargo.lock contains unexpected top-level field "${key}"` };
    }
  }
  const packages: LockedCargoPackage[] = [];
  if (parsed.root !== undefined) {
    const rootPkg = parsePackageRecord(parsed.root, 'Cargo.lock[root]');
    if (!rootPkg.ok) return rootPkg;
    packages.push(rootPkg.value);
  }
  if (parsed.package !== undefined) {
    if (!Array.isArray(parsed.package)) {
      return { ok: false, error: 'Cargo.lock.package must be an array of tables' };
    }
    for (const [index, entry] of parsed.package.entries()) {
      const pkg = parsePackageRecord(entry, `Cargo.lock.package[${index}]`);
      if (!pkg.ok) return pkg;
      packages.push(pkg.value);
    }
  }
  return { ok: true, value: packages };
}

function packageKey(pkg: LockedCargoPackage): string {
  return `${pkg.name}\0${pkg.version}\0${pkg.source ?? ''}\0${pkg.checksum ?? ''}\0${pkg.replace ?? ''}`;
}

function comparePackages(left: LockedCargoPackage, right: LockedCargoPackage): number {
  const a = packageKey(left);
  const b = packageKey(right);
  return a < b ? -1 : a > b ? 1 : 0;
}

function matchSpec(
  packages: readonly LockedCargoPackage[],
  spec: string,
): CargoLockSliceResult<readonly LockedCargoPackage[]> {
  const match = DEP_SPEC.exec(spec);
  if (match === null) return { ok: false, error: `invalid Cargo.lock dependency specifier "${spec}"` };
  const [, name, version, source] = match;
  if (name === undefined) return { ok: false, error: `empty Cargo.lock dependency specifier "${spec}"` };
  const hits = packages.filter(
    (pkg) =>
      pkg.name === name &&
      (version === undefined || pkg.version === version) &&
      (source === undefined || pkg.source === source),
  );
  if (hits.length === 0) {
    return { ok: false, error: `Cargo.lock has no package matching "${spec}"` };
  }
  return { ok: true, value: hits };
}

/** Select the requested exact entries and transitive crate closures from parsed lockfile packages. */
export function selectLockedPackages(
  packages: readonly LockedCargoPackage[],
  exact: readonly string[],
  crates: readonly string[],
): CargoLockSliceResult<readonly LockedCargoPackage[]> {
  const selected = new Map<string, LockedCargoPackage>();
  const queue: LockedCargoPackage[] = [];

  for (const name of exact) {
    const hits = matchSpec(packages, name);
    if (!hits.ok) return hits;
    for (const pkg of hits.value) selected.set(packageKey(pkg), pkg);
  }

  for (const name of crates) {
    const hits = matchSpec(packages, name);
    if (!hits.ok) return hits;
    for (const pkg of hits.value) {
      const key = packageKey(pkg);
      if (!selected.has(key)) {
        selected.set(key, pkg);
        queue.push(pkg);
      }
    }
  }

  for (let current = queue.pop(); current !== undefined; current = queue.pop()) {
    for (const depSpec of current.dependencies) {
      const hits = matchSpec(packages, depSpec);
      if (!hits.ok) {
        return {
          ok: false,
          error: `dependency "${depSpec}" of ${current.name}@${current.version} not found: ${hits.error}`,
        };
      }
      for (const dep of hits.value) {
        const key = packageKey(dep);
        if (!selected.has(key)) {
          selected.set(key, dep);
          queue.push(dep);
        }
      }
    }
  }

  return { ok: true, value: [...selected.values()].sort(comparePackages) };
}

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  if (isRecord(value)) {
    const entries = Object.keys(value)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalJson(value[key])}`);
    return `{${entries.join(',')}}`;
  }
  return JSON.stringify(value);
}

/** Extract `[workspace.dependencies.<name>]` entries from workspace `Cargo.toml` text in canonical form. */
export function extractWorkspaceCargoDeps(
  manifestText: string,
  names: readonly string[],
): CargoLockSliceResult<readonly (readonly [name: string, canonical: string])[]> {
  if (names.length === 0) return { ok: true, value: [] };
  let parsed: unknown;
  try {
    parsed = parseToml(manifestText);
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error);
    return { ok: false, error: `Cargo.toml is not valid TOML: ${detail}` };
  }
  if (!isRecord(parsed) || !isRecord(parsed.workspace) || !isRecord(parsed.workspace.dependencies)) {
    return { ok: false, error: 'Cargo.toml declares no [workspace.dependencies] table' };
  }
  const deps = parsed.workspace.dependencies;
  const rows: [string, string][] = [];
  for (const name of [...new Set(names)].sort()) {
    if (!Object.hasOwn(deps, name)) {
      return { ok: false, error: `Cargo.toml [workspace.dependencies] declares no "${name}"` };
    }
    rows.push([name, canonicalJson(deps[name])]);
  }
  return { ok: true, value: rows };
}

/** Compute the deterministic SHA-256 digest of a `Cargo.lock` slice and optional `[workspace.dependencies]` entries. */
export function computeCargoLockSliceDigest(
  lockText: string,
  exact: readonly string[],
  crates: readonly string[],
  manifestText?: string,
  manifestDeps: readonly string[] = [],
): CargoLockSliceResult<string> {
  if (exact.length === 0 && crates.length === 0 && manifestDeps.length === 0) {
    return { ok: false, error: 'specify at least one --exact, --crate, or --manifest-dep' };
  }
  const parsed = parseCargoLock(lockText);
  if (!parsed.ok) return parsed;
  const selected = selectLockedPackages(parsed.value, exact, crates);
  if (!selected.ok) return selected;
  const deps =
    manifestDeps.length === 0
      ? ({ ok: true, value: [] } as const)
      : manifestText === undefined
        ? ({ ok: false, error: 'manifest text required for --manifest-dep' } as const)
        : extractWorkspaceCargoDeps(manifestText, manifestDeps);
  if (!deps.ok) return deps;

  const hash = createHash('sha256').update('cargo-lock-slice-v1\n');
  for (const pkg of selected.value) {
    hash.update(`pkg\t${canonicalJson(pkg)}\n`);
  }
  for (const [name, canonical] of deps.value) {
    hash.update(`manifest-dep\t${name}\t${canonical}\n`);
  }
  return { ok: true, value: hash.digest('hex') };
}

/** Parse CLI arguments into a `CargoLockSliceRequest`, refusing unknown flags or missing values. */
export function parseCargoLockSliceArgs(argv: readonly string[]): CargoLockSliceResult<CargoLockSliceRequest> {
  const exact: string[] = [];
  const crates: string[] = [];
  const manifestDeps: string[] = [];
  let lockPath = 'Cargo.lock';
  let manifestPath = 'Cargo.toml';

  for (let i = 0; i < argv.length; i += 1) {
    const flag = argv[i];
    const next = argv[i + 1];
    if (
      flag === '--exact' ||
      flag === '--crate' ||
      flag === '--manifest-dep' ||
      flag === '--lock' ||
      flag === '--manifest'
    ) {
      if (next === undefined || next.startsWith('-')) {
        return { ok: false, error: `flag ${flag} requires a value` };
      }
      i += 1;
      if (flag === '--exact') exact.push(next);
      else if (flag === '--crate') crates.push(next);
      else if (flag === '--manifest-dep') manifestDeps.push(next);
      else if (flag === '--lock') lockPath = next;
      else manifestPath = next;
    } else {
      return { ok: false, error: `unexpected argument "${flag ?? ''}"` };
    }
  }
  if (exact.length === 0 && crates.length === 0 && manifestDeps.length === 0) {
    return {
      ok: false,
      error:
        'usage: smoo-nx-cargo-lock-slice [--exact <crate>]... [--crate <crate>]... [--manifest-dep <name>]... [--lock <path>] [--manifest <path>]',
    };
  }
  return { ok: true, value: { exact, crates, manifestDeps, lockPath, manifestPath } };
}
