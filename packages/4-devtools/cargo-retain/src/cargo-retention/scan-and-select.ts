import { lstatSync, readdirSync, readFileSync } from 'node:fs';
import { readdir, readFile } from 'node:fs/promises';
import { dirname, join, normalize, relative, sep } from 'node:path';
import type { Result } from '../errors.js';
import { isHex16 } from './exact-json.js';
import { ioError, isFile, lstatOrUndefined } from './trash-and-census.js';
import {
  CACHEDIR_SIGNATURE,
  type FingerprintReader,
  type KeepReason,
  LEGACY_MARKERS,
  LEGACY_SCRIPT_NAME,
  RECENT_USE_MS,
  type Retained,
  type RetentionError,
} from './types.js';

export interface TargetLayout {
  readonly profiles: readonly string[];
}

export interface Unit {
  readonly meta: Meta;
  readonly kind: string;
  readonly kindNorm: string;
  /** Absent while a compile of the unit is unfinished: Cargo empties the hash file before compiling a dirty unit. */
  readonly hash: string | undefined;
  readonly identity: string;
  readonly deps: readonly { readonly hash: string; readonly name: string }[];
  readonly lastUse: number;
  /** When Cargo last started compiling the unit (`invoked.timestamp`), and last wrote its hash file. */
  readonly invoked: number;
  readonly hashed: number;
}

export interface Meta {
  readonly profile: string;
  readonly pkg: string;
  readonly path: string;
  readonly units: Unit[];
}

/** One `<profile>/incremental/<crate>-<id>/`: the crate it is for and its newest finished session's start. */
export interface IncrementalDir {
  readonly profile: string;
  readonly path: string;
  readonly crate: string;
  /** Milliseconds since the epoch; `undefined` when no finished session's name can be read. */
  readonly start: number | undefined;
  /** An unfinished (`-working`) session is in it. */
  readonly working: boolean;
}

export interface ProfileScan {
  readonly root: string | undefined;
  readonly metas: readonly Meta[];
  readonly anomalies: readonly Retained[];
  /** Units whose hash file is newer than their compile by more than {@link RECENT_USE_MS}: Cargo stamped a use. */
  readonly stamped: number;
  readonly incremental: readonly IncrementalDir[];
}

export interface Selection {
  readonly reclaim: readonly Meta[];
  readonly kept: readonly Retained[];
}

/** rustc's `s-<start µs, base 36>-<random>-<svh>`, or `-working` in the svh's place while the session is unfinished. */
const SESSION_NAME = /^s-([0-9a-z]+)-[0-9a-z]+-([0-9a-z]+)$/;
// Cargo <=1.101 named incremental dirs `<crate>-<hash>`; Cargo 1.102+ appends a slot suffix (e.g. `-main`).
const INCREMENTAL_NAME = /^([^-]+)-[0-9a-z]+(?:-[0-9a-z_]+)?$/;
const WINDOW_SLACK_MS = 0;

const KEEP_PRIORITY: readonly KeepReason[] = [
  'newest-of-identity',
  'recently-used',
  'dependency-of-kept',
  'dangling-dependency',
];

const EMPTY_UNITS: readonly Unit[] = [];

/**
 * @param {string} path
 */
async function subdirectories(path: string): Promise<string[]> {
  const names = (await readdir(path)).sort();
  const found: string[] = [];
  for (let i = 0; i < names.length; i += 1) {
    const name = names[i];
    if (name === undefined) continue;
    const child = join(path, name);
    if ((await lstatOrUndefined(child))?.isDirectory() === true) found.push(child);
  }
  return found;
}

/**
 * Candidate profiles hold Cargo's `.cargo-lock` at depth one or two.
 *
 * @param {string} targetDir
 */
export async function discoverLayout(targetDir: string): Promise<Result<TargetLayout, RetentionError>> {
  try {
    const tag = join(targetDir, 'CACHEDIR.TAG');
    const tagStats = await lstatOrUndefined(tag);
    if (
      tagStats !== undefined &&
      (!tagStats.isFile() || !(await readFile(tag, 'utf8')).startsWith(CACHEDIR_SIGNATURE))
    ) {
      return { ok: false, error: { kind: 'target-not-cargo', targetDir, detail: `${tag} is not Cargo's cache tag` } };
    }
    const profiles: string[] = [];
    const topDirs = await subdirectories(targetDir);
    for (let i = 0; i < topDirs.length; i += 1) {
      const directory = topDirs[i];
      if (directory === undefined) continue;
      if (await isFile(join(directory, '.cargo-lock'))) {
        profiles.push(directory);
      } else {
        const innerDirs = await subdirectories(directory);
        for (let j = 0; j < innerDirs.length; j += 1) {
          const inner = innerDirs[j];
          if (inner !== undefined && (await isFile(join(inner, '.cargo-lock')))) profiles.push(inner);
        }
      }
    }
    if (profiles.length === 0) {
      return { ok: false, error: { kind: 'target-not-cargo', targetDir, detail: 'no Cargo profile locks' } };
    }
    return { ok: true, value: { profiles: profiles.sort() } };
  } catch (error) {
    return { ok: false, error: ioError('discover profiles', targetDir, error) };
  }
}

/**
 * The modification time of the regular file at `path` in whole milliseconds, or `undefined` when there is none.
 *
 * @param {string} path
 */
function mtimeMs(path: string): number | undefined {
  const stats = lstatSync(path, { throwIfNoEntry: false });
  return stats?.isFile() === true ? Math.floor(stats.mtimeMs) : undefined;
}

/**
 * Directory types already returned by the kernel; never follow a symbolic link to classify an entry.
 *
 * @param {string} path
 */
function directoryEntries(path: string) {
  return readdirSync(path, { withFileTypes: true }).sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
}

function legacyOnly(markers: readonly string[]): string {
  return `legacy target layout: ${markers.join(', ')} hold the only unit records`;
}

/**
 * Every `<profile>/incremental/<crate>-<id>/` and what its session names say.
 *
 * @param {string} profile
 */
export function scanIncremental(profile: string): IncrementalDir[] {
  const root = join(profile, 'incremental');
  const dirs: IncrementalDir[] = [];
  if (lstatSync(root, { throwIfNoEntry: false })?.isDirectory() !== true) return dirs;
  const entries = directoryEntries(root);
  for (let i = 0; i < entries.length; i += 1) {
    const entry = entries[i];
    if (entry === undefined) continue;
    const crate = INCREMENTAL_NAME.exec(entry.name)?.[1];
    if (!entry.isDirectory() || crate === undefined) continue;
    const path = join(root, entry.name);
    let start: number | undefined;
    let working = false;
    const sessions = directoryEntries(path);
    for (let j = 0; j < sessions.length; j += 1) {
      const session = sessions[j];
      if (session === undefined) continue;
      const parsed = SESSION_NAME.exec(session.name);
      if (!session.isDirectory() || parsed === null) continue;
      if (parsed[2] === 'working') {
        working = true;
        continue;
      }
      const micros = Number.parseInt(parsed[1] ?? '', 36);
      if (!Number.isFinite(micros)) continue;
      const ms = Math.floor(micros / 1000);
      if (start === undefined || ms > start) start = ms;
    }
    dirs.push({ profile, path, crate, start, working });
  }
  return dirs;
}

/**
 * Scan one locked Cargo profile directory.
 *
 * @param {string} profile
 * @param {string} targetDir
 */
export function scanProfile(
  profile: string,
  targetDir: string,
  readFingerprint: FingerprintReader,
): Result<ProfileScan, string> {
  let root: string | undefined;
  const ownPrefix = relative(targetDir, join(profile, 'build')) + sep;
  const nestedRoot = dirname(profile);
  const nestedPrefix = relative(nestedRoot, join(profile, 'build')) + sep;
  const profileEntries = directoryEntries(profile);
  const profileEntryNames = new Set<string>();
  let hasBuildDir = false;
  for (let i = 0; i < profileEntries.length; i += 1) {
    const pe = profileEntries[i];
    if (pe === undefined) continue;
    profileEntryNames.add(pe.name);
    if (pe.name === 'build' && pe.isDirectory()) hasBuildDir = true;
  }
  const legacy: string[] = [];
  for (let i = 0; i < LEGACY_MARKERS.length; i += 1) {
    const marker = LEGACY_MARKERS[i];
    if (marker !== undefined && profileEntryNames.has(marker)) legacy.push(marker);
  }
  const build = join(profile, 'build');
  if (!hasBuildDir) {
    return { ok: false, error: legacy.length > 0 ? legacyOnly(legacy) : 'no build directory' };
  }
  const metas: Meta[] = [];
  let stamped = 0;
  const anomalies: Retained[] = [];
  const pkgEntries = directoryEntries(build);
  for (let pIdx = 0; pIdx < pkgEntries.length; pIdx += 1) {
    const pkgEntry = pkgEntries[pIdx];
    if (pkgEntry === undefined) continue;
    const pkg = pkgEntry.name;
    const pkgPath = join(build, pkg);
    if (!pkgEntry.isDirectory()) {
      anomalies.push({ path: pkgPath, reason: 'not-a-unit', detail: 'not a directory' });
      continue;
    }
    const children = directoryEntries(pkgPath);
    if (LEGACY_SCRIPT_NAME.test(pkg)) {
      let hasMetaChild = false;
      for (let cIdx = 0; cIdx < children.length; cIdx += 1) {
        const ch = children[cIdx];
        if (ch !== undefined && isHex16(ch.name)) {
          hasMetaChild = true;
          break;
        }
      }
      if (!hasMetaChild) {
        anomalies.push({ path: pkgPath, reason: 'legacy-layout', detail: 'an old-layout build script directory' });
        continue;
      }
    }
    for (let cIdx = 0; cIdx < children.length; cIdx += 1) {
      const entry = children[cIdx];
      if (entry === undefined) continue;
      const name = entry.name;
      const path = join(pkgPath, name);
      if (!entry.isDirectory()) {
        anomalies.push({
          path,
          reason: 'not-a-unit',
          detail: entry.isSymbolicLink() ? 'symbolic link' : 'not a directory',
        });
        continue;
      }
      if (!isHex16(name)) {
        anomalies.push({ path, reason: 'not-a-unit', detail: 'not a 16-hex unit directory' });
        continue;
      }
      const contents = directoryEntries(path);
      let fingerprintKind = 0; // 0 = absent, 1 = dir, 2 = non-dir
      let hasRunDir = false;
      for (let k = 0; k < contents.length; k += 1) {
        const ce = contents[k];
        if (ce === undefined) continue;
        if (ce.name === 'fingerprint') fingerprintKind = ce.isDirectory() ? 1 : 2;
        else if (ce.name === 'run' && ce.isDirectory()) hasRunDir = true;
      }
      if (fingerprintKind === 0) {
        anomalies.push({ path, reason: 'no-fingerprint' });
        continue;
      }
      if (fingerprintKind === 2) {
        anomalies.push({ path, reason: 'not-a-unit', detail: 'fingerprint is not a directory' });
        continue;
      }
      const fingerprintDir = join(path, 'fingerprint');
      const files = directoryEntries(fingerprintDir);
      const regularFiles = new Set<string>();
      const jsonFileNames: string[] = [];
      const nonRegularJson = new Set<string>();
      for (let fIdx = 0; fIdx < files.length; fIdx += 1) {
        const f = files[fIdx];
        if (f === undefined) continue;
        if (f.isFile()) regularFiles.add(f.name);
        if (f.name.endsWith('.json')) {
          jsonFileNames.push(f.name);
          if (!f.isFile()) nonRegularJson.add(f.name);
        }
      }
      if (jsonFileNames.length === 0) {
        anomalies.push({ path, reason: 'no-fingerprint' });
        continue;
      }
      let legacyInvokedCached = -1;
      const getLegacyInvoked = (): number => {
        if (legacyInvokedCached < 0) {
          const fpTs = regularFiles.has('invoked.timestamp')
            ? (mtimeMs(join(fingerprintDir, 'invoked.timestamp')) ?? 0)
            : 0;
          const runTs = hasRunDir ? (mtimeMs(join(path, 'run', 'invoked.timestamp')) ?? 0) : 0;
          legacyInvokedCached = Math.max(fpTs, runTs);
        }
        return legacyInvokedCached;
      };
      const meta: Meta = { profile, pkg, path, units: [] };
      for (let jIdx = 0; jIdx < jsonFileNames.length; jIdx += 1) {
        const jsonName = jsonFileNames[jIdx];
        if (jsonName === undefined) continue;
        const kind = jsonName.slice(0, -5);
        const jsonPath = join(fingerprintDir, jsonName);
        const hashPath = join(fingerprintDir, kind);
        if (nonRegularJson.has(jsonName) || !regularFiles.has(kind)) {
          return { ok: false, error: `unreadable fingerprint ${jsonPath}: it or its hash file is not a regular file` };
        }
        const hash = readFileSync(hashPath, 'utf8');
        if (hash !== '' && !isHex16(hash)) return { ok: false, error: `unreadable fingerprint hash ${hashPath}` };
        const parsedFp = readFingerprint(pkg, kind, readFileSync(jsonPath, 'utf8'));
        if (!parsedFp.ok) return { ok: false, error: `${jsonPath}: ${parsedFp.error}` };
        const locals = parsedFp.value.local;
        if (locals !== undefined) {
          for (let lIdx = 0; lIdx < locals.length; lIdx += 1) {
            const local = locals[lIdx];
            if (local === undefined) continue;
            const depInfoName = local.CheckDepInfo?.dep_info;
            const rerunName = local.RerunIfChanged?.output;
            for (let w = 0; w < 2; w += 1) {
              const witness = w === 0 ? depInfoName : rerunName;
              if (witness === undefined) continue;
              const normPath = normalize(witness);
              const observed = normPath.startsWith(ownPrefix)
                ? targetDir
                : nestedRoot !== targetDir && normPath.startsWith(nestedPrefix)
                  ? nestedRoot
                  : undefined;
              if (observed === undefined || (root !== undefined && root !== observed)) {
                return { ok: false, error: `unproven or mixed build root in ${jsonPath}: ${witness}` };
              }
              root = observed;
            }
          }
        }
        const timestampName = `${kind}.timestamp`;
        const invoked = regularFiles.has(timestampName)
          ? (mtimeMs(join(fingerprintDir, timestampName)) ?? 0)
          : getLegacyInvoked();
        const hashTime = mtimeMs(hashPath) ?? 0;
        if (invoked > 0 && hashTime - invoked > RECENT_USE_MS) stamped += 1;
        meta.units.push({
          meta,
          kind,
          kindNorm: kind.replaceAll('-', '_'),
          hash: hash === '' ? undefined : hash,
          identity: parsedFp.value.identity,
          deps: parsedFp.value.deps,
          lastUse: Math.max(hashTime, invoked),
          invoked,
          hashed: hashTime,
        });
      }
      metas.push(meta);
    }
  }
  if (root === undefined && nestedRoot !== targetDir) {
    return { ok: false, error: 'no fingerprint local path proves this depth-two profile belongs to the target' };
  }
  if (legacy.length > 0 && metas.length === 0) return { ok: false, error: legacyOnly(legacy) };
  for (let i = 0; i < legacy.length; i += 1) {
    const marker = legacy[i];
    if (marker === undefined) continue;
    anomalies.push({
      path: join(profile, marker),
      reason: 'legacy-layout',
      detail: 'old-layout unit records; this selector reads the current layout only',
    });
  }
  return { ok: true, value: { root, metas, anomalies, stamped, incremental: scanIncremental(profile) } };
}

/**
 * Index units by every `_`-boundary suffix of `unit.kindNorm` so `unit.kindNorm.endsWith('_' + crateNorm)`
 * resolves in O(1) via `map.get('_' + crateNorm)` with exact parity.
 */
function indexUnitsByKindSuffix(units: readonly Unit[]): Map<string, Unit[]> {
  const bySuffix = new Map<string, Unit[]>();
  for (let i = 0; i < units.length; i += 1) {
    const unit = units[i];
    if (unit === undefined) continue;
    const kn = unit.kindNorm;
    let pos = kn.indexOf('_');
    while (pos >= 0) {
      const sfx = kn.slice(pos);
      let bucket = bySuffix.get(sfx);
      if (bucket === undefined) {
        bucket = [];
        bySuffix.set(sfx, bucket);
      }
      bucket.push(unit);
      pos = kn.indexOf('_', pos + 1);
    }
  }
  return bySuffix;
}

/**
 * Which incremental directories go: each whose newest finished session falls in no kept unit's compile window, is older
 * than {@link RECENT_USE_MS} and is not unfinished.
 */
export function selectIncremental(
  dirs: readonly IncrementalDir[],
  kept: readonly Unit[],
  now: number,
): { readonly reclaim: readonly IncrementalDir[]; readonly kept: readonly Retained[] } {
  const reclaim: IncrementalDir[] = [];
  const keptDirs: Retained[] = [];
  if (dirs.length === 0) return { reclaim, kept: keptDirs };

  let byProfileSuffix: Map<string, Map<string, Unit[]>> | null = null;

  for (let i = 0; i < dirs.length; i += 1) {
    const dir = dirs[i];
    if (dir === undefined) continue;
    const start = dir.start;
    if (dir.working || start === undefined) {
      keptDirs.push({ path: dir.path, reason: 'incremental-unproven' });
      continue;
    }
    if (now - start < RECENT_USE_MS) {
      keptDirs.push({ path: dir.path, reason: 'incremental-recent' });
      continue;
    }
    if (byProfileSuffix === null) {
      byProfileSuffix = new Map();
      const unitsByProfile = new Map<string, Unit[]>();
      for (let uIdx = 0; uIdx < kept.length; uIdx += 1) {
        const u = kept[uIdx];
        if (u === undefined) continue;
        let list = unitsByProfile.get(u.meta.profile);
        if (list === undefined) {
          list = [];
          unitsByProfile.set(u.meta.profile, list);
        }
        list.push(u);
      }
      for (const [prof, profUnits] of unitsByProfile) {
        byProfileSuffix.set(prof, indexUnitsByKindSuffix(profUnits));
      }
    }
    const suffix = `_${dir.crate.replaceAll('-', '_')}`;
    const candidates = byProfileSuffix.get(dir.profile)?.get(suffix);
    let owned = false;
    if (candidates !== undefined) {
      for (let cIdx = 0; cIdx < candidates.length; cIdx += 1) {
        const unit = candidates[cIdx];
        if (unit !== undefined && start >= unit.invoked - WINDOW_SLACK_MS && start <= unit.hashed + WINDOW_SLACK_MS) {
          owned = true;
          break;
        }
      }
    }
    if (owned) keptDirs.push({ path: dir.path, reason: 'incremental-of-kept' });
    else reclaim.push(dir);
  }
  return { reclaim, kept: keptDirs };
}

/**
 * Select kept vs reclaimable Cargo unit generations across all profiles of a target root.
 *
 * @param {number} now
 */
export function select(metas: readonly Meta[], members: ReadonlySet<string>, now: number): Selection {
  const units: Unit[] = [];
  for (let mIdx = 0; mIdx < metas.length; mIdx += 1) {
    const meta = metas[mIdx];
    if (meta === undefined) continue;
    for (let uIdx = 0; uIdx < meta.units.length; uIdx += 1) {
      const u = meta.units[uIdx];
      if (u !== undefined) units.push(u);
    }
  }
  const byHash = new Map<string, Unit[]>();
  const byIdentity = new Map<string, Unit[]>();
  for (let i = 0; i < units.length; i += 1) {
    const unit = units[i];
    if (unit === undefined) continue;
    if (unit.hash !== undefined) {
      const sameHash = byHash.get(unit.hash);
      if (sameHash === undefined) byHash.set(unit.hash, [unit]);
      else sameHash.push(unit);
    }
    if (!members.has(unit.meta.pkg)) continue;
    const generations = byIdentity.get(unit.identity);
    if (generations === undefined) byIdentity.set(unit.identity, [unit]);
    else generations.push(unit);
  }
  // Priority rank: 0 = newest-of-identity, 1 = recently-used, 2 = dependency-of-kept, 3 = dangling-dependency
  const keptRank = new Map<Unit, number>();
  const pending: Unit[] = [];
  const keep = (unit: Unit, rank: number): void => {
    const prior = keptRank.get(unit);
    if (prior === undefined) pending.push(unit);
    if (prior === undefined || rank < prior) keptRank.set(unit, rank);
  };
  for (const generations of byIdentity.values()) {
    let newest = Number.NEGATIVE_INFINITY;
    for (let i = 0; i < generations.length; i += 1) {
      const u = generations[i];
      if (u !== undefined && u.lastUse > newest) newest = u.lastUse;
    }
    for (let i = 0; i < generations.length; i += 1) {
      const u = generations[i];
      if (u !== undefined && u.lastUse === newest) keep(u, 0);
    }
  }
  for (let i = 0; i < units.length; i += 1) {
    const unit = units[i];
    if (unit !== undefined && now - unit.lastUse < RECENT_USE_MS) keep(unit, 1);
  }
  let suffixIndex: Map<string, Unit[]> | null = null;
  const carriersOf = (name: string): readonly Unit[] => {
    if (suffixIndex === null) suffixIndex = indexUnitsByKindSuffix(units);
    const suffix = `_${name.replaceAll('-', '_')}`;
    return suffixIndex.get(suffix) ?? EMPTY_UNITS;
  };
  for (let unit = pending.pop(); unit !== undefined; unit = pending.pop()) {
    const deps = unit.deps;
    for (let dIdx = 0; dIdx < deps.length; dIdx += 1) {
      const dep = deps[dIdx];
      if (dep === undefined) continue;
      const resolved = byHash.get(dep.hash);
      if (resolved === undefined) {
        const carriers = carriersOf(dep.name);
        for (let cIdx = 0; cIdx < carriers.length; cIdx += 1) {
          const carrier = carriers[cIdx];
          if (carrier !== undefined) keep(carrier, 3);
        }
      } else {
        for (let rIdx = 0; rIdx < resolved.length; rIdx += 1) {
          const target = resolved[rIdx];
          if (target !== undefined) keep(target, 2);
        }
      }
    }
  }
  const reclaim: Meta[] = [];
  const keptMetas: Retained[] = [];
  for (let mIdx = 0; mIdx < metas.length; mIdx += 1) {
    const meta = metas[mIdx];
    if (meta === undefined) continue;
    let bestRank = 99;
    let hasIncomplete = false;
    for (let uIdx = 0; uIdx < meta.units.length; uIdx += 1) {
      const unit = meta.units[uIdx];
      if (unit === undefined) continue;
      const r = keptRank.get(unit);
      if (r !== undefined && r < bestRank) bestRank = r;
      if (unit.hash === undefined) hasIncomplete = true;
    }
    const reason: KeepReason | undefined =
      bestRank < 4 ? KEEP_PRIORITY[bestRank] : hasIncomplete ? 'incomplete-fingerprint' : undefined;
    if (reason === undefined) reclaim.push(meta);
    else keptMetas.push({ path: meta.path, reason });
  }
  return { reclaim, kept: keptMetas };
}
