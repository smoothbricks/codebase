/**
 * The links a developer points out of this checkout, kept across every
 * install smoo runs.
 *
 * `bun link <name>`, or a hand-made `ln -s`, replaces a dependency's entry in
 * a node_modules tree with a link to a local checkout of that package: how a
 * consumer runs against a build that is not published yet. Every `bun
 * install` re-points every declared dependency at the lockfile's version —
 * an install with nothing to do included, and before the root `preinstall`
 * script runs (measured on Bun 1.4.2), so no lifecycle script ever sees the
 * link. So each install smoo runs (shell entry's, a CI runner's
 * frozen-lockfile one, `smoo monorepo update`'s) records these links before
 * it installs and restores manual choices afterwards, except Nx (below).
 * Recorded declarations follow their current target after a successful install.
 * A plain `bun install` still relinks an undeclared link: only a wrapper around
 * bun itself could intercept that. A declared one (below) comes back on its own.
 * A consumer's Nx key never hashes an undeclared link as the installed version:
 * a key that omits a linked package's live files is sound only while every
 * link is a tracked `smoo.developerLinks` declaration, whose edit recomputes
 * the graph, so a consumer's Nx plugin refuses an undeclared link by name,
 * applying the definition below through `developerLinksIn`.
 *
 * A developer link is a symlink directly inside a node_modules tree bun
 * installs (the root's or a workspace member's, scoped names included) whose
 * target lies outside the project root. The target is resolved against the
 * link's own directory and no further. Everything bun links there resolves
 * inside the root: workspace members by relative path, packages into
 * node_modules/.bun. Following the links further would misclassify: under
 * `globalStore`, each .bun entry is itself a link into the shared install
 * cache, outside every checkout.
 *
 * A link brings its package's bins. Bun links each installed package's
 * declared bins into its tree's node_modules/.bin through the alias, and a
 * link leaves the .bin the install made: the installed version's bin set.
 * After links apply and after every install, each live link's declared bins
 * point through its alias as an install of the linked version would, and the
 * entries into that alias for bins it no longer declares are removed
 * (refreshDeveloperBins).
 *
 * Unlinking a package means removing its link, and the next install puts the
 * lockfile's version there. A dangling link is removed before the install,
 * with a warning. A link whose target this process may not read (EPERM in a
 * cowshed sandbox that grants no read of it, EACCES under a directory's mode)
 * is not wrong, only unreadable here: it is kept like a live link, never
 * taken for a dangling one, and said. Links this owner creates for declarations also have a receipt
 * in node_modules/.smoo-declared-links: their alias, declaration and exact link
 * text. A changed declaration can replace that link only while its text still
 * matches the receipt. Unrecorded links and manual retargets stay the developer's.
 *
 * An install that exists to replace links says which: `{ relink }` names the
 * packages (`name` or `@scope/name`) it is meant to relink, in the root's
 * tree and in every member's. When the install resolves, what it left at
 * those names stays (a `bun link` run against providers a developer
 * registered anew) and every other developer link is put back as before.
 * When it rejects, every link is put back, the named ones included, so a
 * failed relink changes nothing. A named package with no developer link when
 * the install starts has nothing to put back, and a named link that dangled
 * is removed first, as for any install.
 *
 * Nx is the one package every managed install relinks. The lockfile owns Nx, so
 * a developer link to a local Nx checkout is not kept: the managed installs
 * (shell entry's, a CI runner's frozen-lockfile one, `smoo monorepo update`'s)
 * pass `{ relink: ['nx'] }`, and a successful one leaves Nx as Bun installed it.
 * Other manual developer links are still kept. A live Nx link makes the install
 * stamp stale (`hasStaleDeveloperLinks`), so the next managed install replaces
 * it; an ordinary local setup invocation with current bindings then runs no
 * `bun install`.
 *
 * A repository can also DECLARE such links, so every checkout of it on a
 * developer machine gets them without anyone running `bun link`: the root
 * package.json's `smoo.developerLinks` maps a package name to a relative
 * directory. Contained targets belong to this checkout; genuine sibling
 * targets are anchored at the project's main checkout (see `linkAnchor`).
 * `applyDeclaredLinks` makes it so: in every node_modules tree that has the
 * package installed, the entry becomes a link to that directory, unless a
 * developer already pointed it at a checkout of their own. An existing real
 * package payload requires explicit owner relocation, never deletion. A declared
 * directory this machine does not have leaves the installed version, said so.
 * CI never applies them: it builds against the published packages the
 * lockfile names (setup-environment.ts `--links`).
 *
 * A stable declaration names `{ "directory": …, "snapshot": "<64-hex ID>" }`:
 * only the consumer's verified sealed snapshot resolves. Provider HEAD drift
 * is reported and continues with the pin; a missing or invalid pin refuses.
 * The directory is a freshness hint, never an input to pinned execution.
 *
 * A declaration may also ask for a snapshot: `{ "directory": …, "snapshot":
 * { "targets": [...], "artifactModules": [...] } }` binds every alias to a
 * sealed copy of that checkout instead of the live directory, so the
 * provider's own builds, lands and installs never change a file a running
 * consumer task resolves (linked-snapshots.ts). The snapshot is taken here, at
 * the install and shell-entry boundary, and only when the provider's Nx
 * targets vouch for every copied byte; otherwise the refusal is said and each
 * alias keeps the sealed snapshot its receipt records. An install has re-pointed
 * the alias at the lockfile's version before this file runs as its postinstall,
 * so "keeps" means binding that recorded snapshot again; an alias with none
 * keeps the installed version, and the refusal counts it. The plugin that
 * vouches is the one the declarations bind: a declared @smoothbricks/nx-plugin
 * is probed from its checkout, since every `bun install` has put the published
 * plugin back at its alias before this file runs as the postinstall.
 *
 * Declarations are applied at the end of every install. smoo's root script
 * policy makes the root's `postinstall` run this file, and bun runs the
 * root's lifecycle scripts after it has re-pointed the dependencies, an
 * install with nothing to do included. Without it a plain `bun install` left
 * the published package in place until the next shell entry, and a process
 * started in that gap kept what it loaded: an Nx daemon ran the published
 * plugin's sync generator for the rest of its life. Shell entry's `--links`
 * task covers a tree that lost a link without an install, such as a clone
 * made while it was missing. The postinstall takes no install lock: an
 * install smoo runs holds that lock while bun runs the script, so waiting
 * for it there would never end.
 *
 * Like secret-references.ts, this is a managed raw script: shell entry imports
 * it before anything is installed, and `smoo monorepo update` loads the copy
 * the nx-plugin ships. Because both use the one implementation, the shell and
 * the command keep the same links.
 */

import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  chmodSync,
  constants,
  copyFileSync,
  type Dirent,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  readlinkSync,
  realpathSync,
  renameSync,
  rmSync,
  statSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import type {
  BuildInputProducer,
  KeepDeveloperLinksOptions,
  LinkGitSourcesOptions,
} from '@smoothbricks/nx-plugin/managed-assets';
import {
  asJsonObject,
  assertExportsPublished,
  collectExportTargets,
  type JsonObject,
  type JsonValue as RawJsonValue,
  linkAnchor,
  newestSealedSnapshot,
  type PackageExportTarget,
  packedFiles,
  pinnedSnapshot,
  pluginProbe,
  type ProducerProbe,
  recordedSnapshot,
  type SealedSnapshot,
  SNAPSHOT_STORE,
  snapshotBinding,
  type SnapshotDeclaration,
  SnapshotRefusal,
  stringElements,
} from './linked-snapshots.ts';

export interface DeveloperLink {
  /** Where the link is, relative to the project root. */
  readonly path: string;
  /** The link's own text, restored byte for byte. */
  readonly target: string;
}

export interface DeveloperLinks {
  /** Links kept across an install: every link whose target is not known to be gone, unreadable ones included. */
  readonly live: readonly DeveloperLink[];
  /** Links whose target no longer exists. */
  readonly dangling: readonly DeveloperLink[];
  /**
   * The live links whose target this process may not read, with the error that said so: a sandbox's EPERM or a
   * directory mode's EACCES. Such a link is not wrong, only unreadable here, so it is kept as made and said once.
   */
  readonly unreadable: readonly (DeveloperLink & { readonly code: string })[];
}

interface DeclaredLinkReceipt extends DeveloperLink {
  readonly declaration: string;
}

/**
 * Runs `install` while preserving the developer links captured under `root`.
 * On rejection every captured live link is restored, less links that already
 * dangled; a resolved install keeps its selected `relink` replacements and
 * the lockfile versions replacing undeclared links whose receipts still match.
 * This is not a transaction over new entries created by the install. Relink
 * intent reports the actual final link state on either outcome.
 */
export async function keepDeveloperLinks<T>(
  root: string,
  install: () => Promise<T>,
  options?: KeepDeveloperLinksOptions,
): Promise<T> {
  const { live, dangling, unreadable } = findDeveloperLinks(root);
  const recorded = readDeclaredRecord(root);
  const undeclared = new Set<string>();
  if (recorded.size > 0) {
    const declared = new Set<string>();
    for (const { name } of readDeclaredLinks(root)) declared.add(name);
    for (const link of live) {
      if (recorded.get(link.path)?.target === link.target && !declared.has(packageName(link))) {
        undeclared.add(link.path);
      }
    }
  }
  for (const link of dangling) {
    rmSync(path.join(root, link.path), { force: true });
    console.error(`! removed developer link ${link.path}: its target ${resolvedTarget(root, link)} no longer exists`);
  }
  // Only an install that resolved leaves the links it was meant to replace as
  // it made them; a rejected one puts every captured live link back.
  let replaced: readonly string[] | undefined;
  let succeeded = false;
  try {
    for (const entry of undeclared) {
      rmSync(path.join(root, entry));
      console.error(`! removed developer link ${entry}: smoo.developerLinks no longer declares its package`);
    }
    const result = await install();
    replaced = options?.relink;
    succeeded = true;
    return result;
  } finally {
    const restored = readDeclaredRecord(root);
    for (const link of live) {
      if (succeeded && undeclared.has(link.path)) {
        restored.delete(link.path);
        continue;
      }
      if (replaced?.includes(packageName(link))) {
        const at = path.join(root, link.path);
        const receipt = restored.get(link.path);
        // Keep the receipt postinstall wrote for the selected replacement,
        // but never retain an old receipt for a different final binding.
        if (!lstatSync(at, { throwIfNoEntry: false })?.isSymbolicLink() || readlinkSync(at) !== receipt?.target) {
          restored.delete(link.path);
        }
        continue;
      }
      restoreLink(root, link);
      const receipt = recorded.get(link.path);
      // The install's postinstall may have claimed this alias after Bun replaced
      // it. Restoring a manual override must restore its lack of ownership too.
      if (receipt?.target === link.target) restored.set(link.path, receipt);
      else restored.delete(link.path);
    }
    writeDeclaredRecord(root, restored);
    if (
      succeeded &&
      process.env.SMOO_SKIP_GIT_SOURCES !== '1' &&
      ((recorded.size > 0 && process.env.GITHUB_ACTIONS !== 'true') ||
        hasDeclaredGitSources(root) ||
        options?.frozenGitSources === true ||
        process.env.SMOO_FROZEN_GIT_SOURCES === '1')
    ) {
      applyDeclaredLinks(root, await planDeclaredLinks(root, { frozenGitSources: options?.frozenGitSources }));
    }
    refreshDeveloperBins(root);
    if (options !== undefined || (succeeded && undeclared.size > 0)) {
      reportDeveloperLinks(root);
    } else {
      describeDeveloperLinks(root, { live, unreadable });
    }
  }
}

/**
 * One stderr line naming each linked package and the checkout it points at,
 * so a shell running a local build says so. Shell entry prints it on every
 * entry that installs nothing. The entry that installs gets the same line
 * from `keepDeveloperLinks`, but devenv's direnv integration runs that entry
 * where its output is not shown. A dangling link is left for the next
 * install to remove. A link whose target this process may not read gets a
 * line of its own.
 */
export function reportDeveloperLinks(root: string): void {
  describeDeveloperLinks(root, findDeveloperLinks(root));
}

/**
 * A stamped install is stale while a developer link dangles, or while a live one names a package in `relink`: that
 * is a link the install must replace, so a matching stamp is not trusted.
 */
export function hasStaleDeveloperLinks(root: string, relink: readonly string[] = []): boolean {
  const { live, dangling } = findDeveloperLinks(root);
  return dangling.length > 0 || live.some((link) => relink.includes(packageName(link)));
}

/**
 * The developer links whose target this process may not read, as absolute paths: kept as made and said, but no
 * process here can check what they point at, so an install's admission leaves them to the developer.
 */
export function unreadableDeveloperLinks(root: string): string[] {
  return findDeveloperLinks(root).unreadable.map((link) => path.join(root, link.path));
}

/** The package a link stands for in its tree: `name` or `@scope/name`. */
function packageName(link: { readonly path: string }): string {
  return link.path.slice(link.path.lastIndexOf('node_modules/') + 'node_modules/'.length);
}

/** The node_modules tree a link sits directly in, relative to the root: its path up to its last node_modules. */
function linkTree(link: { readonly path: string }): string {
  return link.path.slice(0, link.path.lastIndexOf('node_modules/') + 'node_modules'.length);
}

/**
 * The bins a manifest declares, by name to the package-relative file: `bin` as an object, or as one string named
 * for the package without its scope, as an install reads it. A name that would leave .bin is not a bin.
 */
interface PackageJsonBinSlice {
  readonly bin?: string | Readonly<Record<string, string>>;
}

function readObjectStringEntries(obj: JsonObject): Record<string, string> {
  const map: Record<string, string> = {};
  for (const key of Object.keys(obj)) {
    const entry = obj[key];
    if (typeof entry === 'string') map[key] = entry;
  }
  return map;
}

function readPackageJsonBinSlice(manifestPath: string): PackageJsonBinSlice | null {
  let text: string;
  try {
    text = readFileSync(manifestPath, 'utf8');
  } catch (error) {
    if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return null;
    throw error;
  }
  const raw: RawJsonValue = JSON.parse(text);
  const manifest = asJsonObject(raw);
  if (manifest === null) return {};
  const bin = manifest.bin;
  if (typeof bin === 'string') return { bin };
  const binObj = asJsonObject(bin);
  return binObj !== null ? { bin: readObjectStringEntries(binObj) } : {};
}

function declaredBins(manifest: PackageJsonBinSlice, name: string): Map<string, string> {
  const bin = manifest.bin;
  const entries: [string, string][] =
    typeof bin === 'string'
      ? [[name.slice(name.lastIndexOf('/') + 1), bin]]
      : bin !== undefined
        ? Object.entries(bin)
        : [];
  const bins = new Map<string, string>();
  for (const [binName, file] of entries) {
    if (binName === '' || binName.includes('/') || binName.startsWith('.')) continue;
    bins.set(binName, path.posix.normalize(file));
  }
  return bins;
}

/**
 * Puts each readable live developer link's bins in its tree's .bin. bun links every installed package's declared
 * bins there, through the package's own alias, and a link that replaces the package leaves the .bin that install
 * made: the installed version's bin set, missing what the linked version added and dangling what it dropped. Each
 * link's declared bins are linked as an install of the linked version would link them, and the entries that point into
 * its alias for bins it no longer declares are removed; another package's entries are never touched. A link this
 * process may not read keeps the bins it has.
 */
function refreshDeveloperBins(root: string): void {
  const { live, unreadable } = findDeveloperLinks(root);
  const blocked = new Set(unreadable.map((link) => link.path));
  const changed: string[] = [];
  for (const link of live) {
    if (blocked.has(link.path)) continue;
    const manifest = readPackageJsonBinSlice(path.join(root, link.path, 'package.json'));
    if (manifest === null) continue;
    const binDirectory = path.join(root, linkTree(link), '.bin');
    const alias = path.relative(binDirectory, path.join(root, link.path)).split(path.sep).join('/');
    const wanted = new Map(
      [...declaredBins(manifest, packageName(link))].map(([name, file]) => [name, path.posix.join(alias, file)]),
    );
    for (const entry of directoryEntries(binDirectory)) {
      if (!entry.isSymbolicLink()) continue;
      const at = path.join(binDirectory, entry.name);
      const target = readlinkSync(at);
      if (target.startsWith(`${alias}/`) && wanted.get(entry.name) !== target) {
        rmSync(at, { force: true });
        if (!wanted.has(entry.name)) changed.push(`-${entry.name}`);
      }
    }
    for (const [name, target] of wanted) {
      const at = path.join(binDirectory, name);
      if (lstatSync(at, { throwIfNoEntry: false })?.isSymbolicLink() && readlinkSync(at) === target) continue;
      mkdirSync(binDirectory, { recursive: true });
      // Rename replaces whatever the install left at the name in one step.
      const staged = path.join(binDirectory, `.${name}.developer-link-${process.pid}`);
      rmSync(staged, { force: true });
      symlinkSync(target, staged);
      renameSync(staged, at);
      changed.push(name);
    }
  }
  if (changed.length > 0) console.error(`linked developer-link bins: ${[...new Set(changed)].join(', ')}`);
}

/** A package linked from many members is named once, with its count; each unreadable link is named on its own. */
function describeDeveloperLinks(root: string, { live, unreadable }: Omit<DeveloperLinks, 'dangling'>): void {
  for (const link of unreadable) {
    console.error(
      `! developer link ${link.path} -> ${resolvedTarget(root, link)}: its target cannot be read here (${link.code}); kept as it is`,
    );
  }
  if (live.length === 0) {
    return;
  }
  const counts = new Map<string, number>();
  for (const link of live) {
    const named = `${packageName(link)} -> ${resolvedTarget(root, link)}`;
    counts.set(named, (counts.get(named) ?? 0) + 1);
  }
  const entries = [...counts].map(([named, count]) => (count === 1 ? named : `${named} (${count} links)`));
  console.error(`linked to local checkouts: ${entries.join(', ')}`);
}

function findDeveloperLinks(root: string): DeveloperLinks {
  return developerLinksIn(root, nodeModulesTrees(root));
}

/**
 * The developer links directly inside `trees` (node_modules directories relative to `root`), classified as
 * `findDeveloperLinks` classifies them. The caller names the trees, so a process that is not Bun (an Nx plugin
 * worker under Node, which takes them from its project graph) applies the same definition without reading bun.lock.
 */
export function developerLinksIn(root: string, trees: readonly string[]): DeveloperLinks {
  const live: DeveloperLink[] = [];
  const dangling: DeveloperLink[] = [];
  const unreadable: (DeveloperLink & { readonly code: string })[] = [];
  for (const tree of trees) {
    for (const entry of packageLinks(root, tree)) {
      const link: DeveloperLink = { path: entry, target: readlinkSync(path.join(root, entry)) };
      const target = resolvedTarget(root, link);
      const relative = path.relative(root, target);
      if (relative === '..' || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative)) {
        try {
          (statSync(target, { throwIfNoEntry: false }) === undefined ? dangling : live).push(link);
        } catch (error) {
          const code = error instanceof Error && 'code' in error ? error.code : undefined;
          if (code !== 'EPERM' && code !== 'EACCES') throw error;
          live.push(link);
          unreadable.push({ ...link, code });
        }
      }
    }
  }
  return { live, dangling, unreadable };
}

/**
 * The node_modules trees the last install wrote, relative to the root: the
 * root's and each workspace member's, as bun.lock names them. The lockfile,
 * not the manifest's workspace globs, because it is bun's own record of the
 * members it installed. A missing or unreadable lockfile leaves the root's
 * tree alone; the install that follows reports the lockfile in its own words.
 */
function nodeModulesTrees(root: string): string[] {
  let lock: unknown;
  try {
    lock = Bun.JSONC.parse(readFileSync(path.join(root, 'bun.lock'), 'utf8'));
  } catch {
    return ['node_modules'];
  }
  const workspaces = typeof lock === 'object' && lock !== null ? Reflect.get(lock, 'workspaces') : undefined;
  const members = typeof workspaces === 'object' && workspaces !== null ? Object.keys(workspaces) : [];
  return [...new Set(['', ...members])].map((member) => path.join(member, 'node_modules'));
}

/** Every symlink a package name could be in `tree`: `name` and `@scope/name`. */
function packageLinks(root: string, tree: string): string[] {
  const links: string[] = [];
  for (const entry of directoryEntries(path.join(root, tree))) {
    if (entry.name.startsWith('.')) {
      continue;
    }
    if (entry.isSymbolicLink()) {
      links.push(path.join(tree, entry.name));
    } else if (entry.name.startsWith('@') && entry.isDirectory()) {
      for (const scoped of directoryEntries(path.join(root, tree, entry.name))) {
        if (scoped.isSymbolicLink()) {
          links.push(path.join(tree, entry.name, scoped.name));
        }
      }
    }
  }
  return links;
}

function directoryEntries(directory: string): Dirent[] {
  try {
    return readdirSync(directory, { withFileTypes: true });
  } catch (error) {
    if (error instanceof Error && 'code' in error && (error.code === 'ENOENT' || error.code === 'ENOTDIR')) {
      return [];
    }
    throw error;
  }
}

function resolvedTarget(root: string, link: DeveloperLink): string {
  return path.resolve(root, path.dirname(link.path), link.target);
}

/** Puts `link` back unless the install left it as it was. */
function restoreLink(root: string, link: DeveloperLink): void {
  const at = path.join(root, link.path);
  let current: string | null;
  try {
    current = readlinkSync(at);
  } catch {
    // Nothing there, or no link: either way the install replaced it.
    current = null;
  }
  if (current === link.target) {
    return;
  }
  // What the install put there: a link into node_modules/.bun, or, under the
  // hoisted linker, a copied package directory. Removing a link never
  // follows it. The parent is created again for a dependency the install
  // dropped along with its scope directory.
  rmSync(at, { recursive: true, force: true });
  mkdirSync(path.dirname(at), { recursive: true });
  symlinkSync(link.target, at);
}

/** What a declaration binds its aliases to: the checkout it names, or a sealed snapshot of it. */
export type DeclaredBinding =
  | { readonly kind: 'checkout'; readonly target: string }
  | { readonly kind: 'snapshot'; readonly target: string; readonly id: string };

/** One tree entry a declaration wants pointed at its package's local checkout or its snapshot. */
export interface DeclaredLinkChange {
  /** Where the entry is, relative to the project root. */
  readonly path: string;
  /** The absolute directory it should link to, and what that directory is. */
  readonly binding: DeclaredBinding;
}

/**
 * A declaration this machine cannot honour now: its checkout directory is not there to link to (the installed
 * version stays), no snapshot of it can be made, or an alias still links the live checkout without a receipt, which a
 * declaration never claims retroactively. A refused snapshot names what its aliases keep: the sealed snapshots their
 * receipts record (`kept`), and the count of aliases that had none and so keep the version the install left
 * (`installed`).
 */
export type UnavailableDeclaredLink =
  | { readonly kind: 'absent'; readonly name: string; readonly target: string; readonly reason: string }
  | {
      readonly kind: 'snapshot-refused';
      readonly name: string;
      readonly source: string;
      readonly reason: string;
      readonly kept: readonly string[];
      readonly installed: number;
    }
  | { readonly kind: 'snapshot-unclaimed'; readonly name: string; readonly path: string; readonly source: string };

export interface DeclaredLinksPlan {
  readonly changes: readonly DeclaredLinkChange[];
  readonly unavailable: readonly UnavailableDeclaredLink[];
  /** Verified pins whose provider HEAD differs or cannot be inspected; linking still succeeds. */
  readonly reports: readonly string[];
}

/**
 * What `smoo.developerLinks` asks of the trees under `root` that they do not
 * already hold. An entry needs a change when the package is installed there
 * (as the store link or directory bun made) and is not already a link to the
 * declared directory, or for a snapshot declaration to its current snapshot.
 * An entry a developer pointed at another checkout of their own stays theirs,
 * and a tree without the package gains nothing: a declaration links what the
 * manifests depend on, never adds a dependency. An unrecorded alias that links
 * the live checkout a snapshot declaration names is reported, not claimed: an
 * owner relinks it once (remove it, then install) to bind the snapshot.
 * A contained declaration this checkout cannot honour throws rather than keep a
 * binding it inherited from the main checkout, or reach through a redirected or
 * escaping path. Resolving a snapshot may capture one (linked-snapshots.ts),
 * which writes only the snapshot store.
 * A throw is a refusal. Shell entry fails on it: once the tasks have run, the
 * enterShell prologue plans again (setup-environment.ts, `--links --refusal`),
 * so a refusal is read from the providers at that entry and none is kept.
 */
export async function planDeclaredLinks(root: string, options?: LinkGitSourcesOptions): Promise<DeclaredLinksPlan> {
  const gitSources = readDeclaredGitSources(root);
  const ciRunner = process.env.GITHUB_ACTIONS === 'true';
  if (ciRunner && gitSources.size === 0) {
    return { changes: [], unavailable: [], reports: [] };
  }
  const declared = readDeclaredLinks(root);
  if (declared.length === 0) {
    return { changes: [], unavailable: [], reports: [] };
  }
  const anchor = linkAnchor(root);
  const canonicalRoot = realpathSync(root);
  const trees = nodeModulesTrees(root);
  const recorded = readDeclaredRecord(root);
  const frozenGit = ciRunner || options?.frozenGitSources === true || process.env.SMOO_FROZEN_GIT_SOURCES === '1';

  // Group declarations that resolve through smoo.gitSources by sibling repository alias so each
  // pinned repository commit is shallow-fetched, built, and sealed at most once per workspace.
  const installedPackages = gitSources.size > 0 ? indexInstalledPackages(root, trees) : undefined;
  const gitSubpathsByAlias = new Map<GitSourceAlias, Set<string>>();
  for (const { name, directory: relative, snapshot } of declared) {
    if (typeof snapshot === 'string') continue;
    const matched = matchDeclaredGitSource(relative, gitSources);
    if (matched === undefined) continue;
    const source = declaredTarget(root, anchor, relative);
    if (!frozenGit && unavailableReason(source) === null) continue;
    if (installedPackages === undefined || !installedPackages.has(name)) continue;
    const set = gitSubpathsByAlias.get(matched.alias) ?? new Set<string>();
    set.add(matched.subpath);
    gitSubpathsByAlias.set(matched.alias, set);
  }
  const materializedSlices = new Map<GitSourceAlias, { readonly id: string; readonly root: string }>();
  for (const [alias, subpaths] of gitSubpathsByAlias) {
    const gs = gitSources.get(alias);
    if (gs !== undefined && subpaths.size > 0) {
      materializedSlices.set(alias, ensureGitSourceRepoSlice(root, alias, gs, [...subpaths].sort()));
    }
  }

  const probe: ProducerProbe = (target, providerRoot) =>
    pluginProbe(snapshotPluginRoot(root, declared))(target, providerRoot);
  const changes: DeclaredLinkChange[] = [];
  const unavailable: UnavailableDeclaredLink[] = [];
  const reports: string[] = [];
  for (const { name, directory: relative, snapshot } of declared) {
    const matched = typeof snapshot === 'string' ? undefined : matchDeclaredGitSource(relative, gitSources);
    if (ciRunner && matched === undefined && typeof snapshot !== 'string') {
      continue;
    }
    const source = declaredTarget(root, anchor, relative);
    const contained = containsPath(path.resolve(root), source);
    if (contained && typeof snapshot !== 'string') {
      assertOwnedPath(canonicalRoot, path.resolve(canonicalRoot, path.relative(path.resolve(root), source)));
    }
    const useGitSource = matched !== undefined && (frozenGit || unavailableReason(source) !== null);
    let binding: DeclaredBinding;
    if (useGitSource) {
      const slice = materializedSlices.get(matched.alias);
      if (slice === undefined) {
        // Package is not installed in any node_modules tree of this workspace; nothing to bind.
        continue;
      }
      binding = { kind: 'snapshot', target: path.join(slice.root, matched.subpath), id: slice.id };
    } else {
      const reason = typeof snapshot === 'string' ? null : unavailableReason(source);
      if (reason !== null) {
        if (contained) assertNoInheritedBinding(root, anchor, name, relative, source);
        unavailable.push({ kind: 'absent', name, target: source, reason });
        continue;
      }
      binding = { kind: 'checkout', target: source };
      // A live checkout runs whatever its last build wrote. Linking one whose build is older than its sources would say
      // the checkout runs while older code does, so the link is refused and nothing is changed (a snapshot carries its
      // own producer provenance instead).
      if (snapshot === undefined) {
        const stale = staleBuilds(name, source);
        if (stale.length > 0) {
          // The live build is older than its sources: serve the newest sealed snapshot of the package instead, named with
          // the revision it holds and why, so shell entry goes on with a build that describes its own sources. With none
          // sealed, the link is refused as before.
          const fallback = newestSealedSnapshot(root, name, source);
          if (fallback === null) throw new Error(staleBuildsRefusal(stale));
          binding = { kind: 'snapshot', target: fallback.directory, id: fallback.id };
          reports.push(
            `! smoo.developerLinks ${name}: serving sealed snapshot ${fallback.id} of ${fallback.head}, the newest this checkout holds, because the live checkout's build is stale: ${staleBuildsRefusal(stale)}`,
          );
        }
      }
      if (snapshot !== undefined) {
        const outcome = await snapshotBinding(root, name, source, snapshot, probe);
        if (outcome.kind === 'refused') {
          if (typeof snapshot === 'string')
            throw new Error(
              `smoo.developerLinks ${name}: cannot resolve pinned snapshot ${snapshot}: ${outcome.reason}`,
            );
          const kept = keptSnapshots(root, trees, name, recorded);
          changes.push(...kept.changes);
          unavailable.push({ kind: 'snapshot-refused', name, source, reason: outcome.reason, ...kept.said });
          continue;
        }
        binding = { kind: 'snapshot', target: outcome.directory, id: outcome.id };
        if (outcome.report !== undefined) reports.push(`! smoo.developerLinks ${name}: ${outcome.report}`);
      }
    }
    const target = binding.target;
    // The live checkout a snapshot replaces, by physical identity: a link spelled through another path is the same one.
    const sourcePhysical =
      !useGitSource && binding.kind === 'snapshot' && typeof snapshot !== 'string' ? realpathSync(source) : undefined;
    for (const tree of trees) {
      const entry = path.join(tree, name);
      const at = path.join(root, entry);
      const stats = lstatSync(at, { throwIfNoEntry: false });
      if (stats === undefined) {
        continue;
      }
      if (stats.isSymbolicLink()) {
        const text = readlinkSync(at);
        const current = resolvedTarget(root, { path: entry, target: text });
        const foreign = !containsPath(path.resolve(root), current);
        // Any contained main-project binding inherited by this clone belongs to
        // the declaration, even if the old producer used a different directory.
        // A receipt proves an earlier managed sibling binding; an unrecorded
        // sibling or a manual retarget remains the developer's own choice.
        const inherited = inheritedContainedBinding(anchor, relative, current);
        const managed = recorded.get(entry)?.target === text;
        if (current === target && text === packageAliasTarget(root, at, target)) continue;
        if (
          sourcePhysical !== undefined &&
          foreign &&
          !inherited &&
          !managed &&
          realpathOrNull(current) === sourcePhysical
        ) {
          unavailable.push({ kind: 'snapshot-unclaimed', name, path: entry, source });
          continue;
        }
        if (foreign && !inherited && !managed && current !== target) continue;
      }
      changes.push({ path: entry, binding });
    }
  }
  return { changes, unavailable, reports };
}

/**
 * What the aliases of `name` keep when no snapshot of it can be made: each the sealed snapshot its receipt records.
 * An install re-points every alias at the lockfile's version before its postinstall plans this, so the binding an
 * alias had is its receipt's, never what it links now. An alias still on its receipt is left alone, unsaid: its
 * current binding stays. An alias whose receipt names no snapshot left in the store keeps what the install left, and
 * is counted so the refusal says so. A developer's own link out of the checkout stays theirs.
 */
function keptSnapshots(
  root: string,
  trees: readonly string[],
  name: string,
  recorded: ReadonlyMap<string, DeclaredLinkReceipt>,
): {
  readonly changes: readonly DeclaredLinkChange[];
  readonly said: { readonly kept: readonly string[]; readonly installed: number };
} {
  const changes: DeclaredLinkChange[] = [];
  const kept = new Set<string>();
  // One verification per sealed snapshot, however many trees alias it.
  const verified = new Map<string, SealedSnapshot | null>();
  let installed = 0;
  for (const tree of trees) {
    const entry = path.join(tree, name);
    const at = path.join(root, entry);
    const stats = lstatSync(at, { throwIfNoEntry: false });
    if (stats === undefined) continue;
    const text = stats.isSymbolicLink() ? readlinkSync(at) : null;
    const receipt = recorded.get(entry);
    if (text !== null && text === receipt?.target) continue;
    if (text !== null && !containsPath(path.resolve(root), resolvedTarget(root, { path: entry, target: text })))
      continue;
    let binding: SealedSnapshot | null = null;
    if (receipt !== undefined) {
      const target = resolvedTarget(root, receipt);
      binding = verified.has(target)
        ? (verified.get(target) ?? null)
        : recordedSnapshot(root, entry, name, receipt.target);
      verified.set(target, binding);
    }
    if (binding === null) {
      installed += 1;
      continue;
    }
    kept.add(binding.id);
    changes.push({ path: entry, binding: { kind: 'snapshot', target: binding.directory, id: binding.id } });
  }
  return { changes, said: { kept: [...kept], installed } };
}

/**
 * Where the @smoothbricks/nx-plugin that vouches for snapshots resolves from: the checkout its declaration links when
 * this machine has it, else the root's install, which is then what its aliases keep. Never the root's install over
 * a declaration: an install re-points the plugin alias at the lockfile's published version before this runs, and
 * that version cannot read a producer receipt only the declared checkout's plugin writes.
 */
function snapshotPluginRoot(root: string, declared: readonly DeclaredLink[]): string {
  const plugin = declared.find(({ name }) => name === '@smoothbricks/nx-plugin');
  const source = declaredDirectory(root, '@smoothbricks/nx-plugin');
  if (plugin === undefined || source === null) return root;
  if (typeof plugin.snapshot === 'string') return pinnedSnapshot(root, plugin.name, source, plugin.snapshot).directory;
  return unavailableReason(source) === null ? source : root;
}

/**
 * A contained declaration whose directory is absent here must not keep the binding it inherited from the
 * main checkout: restoring it is this checkout's job, never a borrowed sibling's.
 */
function assertNoInheritedBinding(root: string, anchor: string, name: string, relative: string, target: string): void {
  for (const tree of nodeModulesTrees(root)) {
    const entry = path.join(tree, name);
    const at = path.join(root, entry);
    if (!lstatSync(at, { throwIfNoEntry: false })?.isSymbolicLink()) continue;
    const current = resolvedTarget(root, { path: entry, target: readlinkSync(at) });
    if (!containsPath(path.resolve(root), current) && inheritedContainedBinding(anchor, relative, current)) {
      throw new Error(
        `contained declared package ${name} is missing at ${target}; restore it in this checkout, never borrow the main checkout's package`,
      );
    }
  }
}

/**
 * Makes `plan`'s changes and says what it linked, once per package, and
 * which declarations this machine cannot honour.
 */
export function applyDeclaredLinks(root: string, plan: DeclaredLinksPlan): void {
  for (const report of plan.reports) console.error(report);
  for (const unavailable of plan.unavailable) {
    switch (unavailable.kind) {
      case 'absent':
        console.error(
          `! smoo.developerLinks ${unavailable.name}: ${unavailable.target} ${unavailable.reason}; the installed version stays`,
        );
        break;
      case 'snapshot-refused': {
        const keeps = [
          ...unavailable.kept.map((id) => `its aliases stay bound to snapshot ${id}`),
          ...(unavailable.installed === 0
            ? []
            : [
                `${unavailable.installed} ${unavailable.installed === 1 ? 'alias with no recorded snapshot keeps' : 'aliases with no recorded snapshot keep'} the installed version`,
              ]),
        ];
        console.error(
          `! smoo.developerLinks ${unavailable.name}: no snapshot of ${unavailable.source}: ${unavailable.reason}; ${keeps.length === 0 ? 'its current binding stays' : keeps.join('; ')}`,
        );
        break;
      }
      case 'snapshot-unclaimed':
        console.error(
          `! smoo.developerLinks ${unavailable.name}: ${unavailable.path} links the live checkout ${unavailable.source} without a receipt, so it is not bound to a snapshot; remove that link and run the install once to bind it`,
        );
        break;
    }
  }
  if (plan.changes.length === 0) {
    refreshDeveloperBins(root);
    return;
  }
  const declared = new Map(readDeclaredLinks(root).map((link) => [link.name, link.directory]));
  const recorded = readDeclaredRecord(root);
  const counts = new Map<string, number>();
  for (const change of plan.changes) {
    const name = packageName(change);
    const declaration = declared.get(name);
    if (declaration === undefined) throw new Error(`cannot apply an undeclared developer link: ${name}`);
    const at = path.join(root, change.path);
    replacePackageAlias(root, at, change.binding.target);
    recorded.set(change.path, { path: change.path, declaration, target: readlinkSync(at) });
    writeDeclaredRecord(root, recorded);
    const named =
      change.binding.kind === 'snapshot'
        ? `${name} -> snapshot ${change.binding.id} (${change.binding.target})`
        : `${name} -> ${change.binding.target}`;
    counts.set(named, (counts.get(named) ?? 0) + 1);
  }
  if (counts.size > 0) {
    const entries = [...counts].map(([named, count]) => (count === 1 ? named : `${named} (${count} links)`));
    console.error(`linked declared packages to local checkouts: ${entries.join(', ')}`);
  }
  refreshDeveloperBins(root);
}

/**
 * Whether `current` is a binding this clone inherited from the main checkout its marker names: the
 * declaration is contained in that checkout and the link's target lies inside it, at whatever relative
 * path the older producer used.
 */
function inheritedContainedBinding(anchor: string, relative: string, current: string): boolean {
  const shared = path.resolve(anchor, relative);
  const inside = path.relative(anchor, shared);
  if (inside === '..' || inside.startsWith(`..${path.sep}`) || path.isAbsolute(inside)) return false;
  return containsPath(path.resolve(anchor), path.resolve(current));
}

function containsPath(root: string, candidate: string): boolean {
  const relative = path.relative(root, candidate);
  return relative !== '..' && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative);
}

/** Existing ancestors must be real owned directories, not redirected namespaces. */
function assertOwnedPath(root: string, candidate: string): void {
  if (!containsPath(root, candidate)) throw new Error(`owned path escapes its owning checkout: ${candidate}`);
  let existing = candidate;
  while (true) {
    try {
      if (realpathSync(existing) !== existing) throw new Error(`path redirects its owned namespace: ${candidate}`);
      return;
    } catch (error) {
      if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT')) throw error;
      if (lstatSync(existing, { throwIfNoEntry: false })?.isSymbolicLink())
        throw new Error(`path has a dangling redirected namespace: ${candidate}`);
      const parent = path.dirname(existing);
      if (parent === existing) throw error;
      existing = parent;
    }
  }
}

function refuseLegacyPackage(alias: string): void {
  const state = lstatSync(alias, { throwIfNoEntry: false });
  if (state !== undefined && !state.isSymbolicLink())
    throw new Error(
      `refuse to replace live non-link package ${alias}; its owning checkout must relocate this legacy directory to a distinct retained path while its CLI/daemon is inactive, then run the developer-links task again`,
    );
}

/** Rename replaces only the owned alias, never either target package. */
function replacePackageAlias(root: string, alias: string, target: string): void {
  const canonicalRoot = realpathSync(root);
  const ownedAlias = path.resolve(canonicalRoot, path.relative(path.resolve(root), path.resolve(alias)));
  assertOwnedPath(canonicalRoot, path.dirname(ownedAlias));
  refuseLegacyPackage(ownedAlias);
  mkdirSync(path.dirname(ownedAlias), { recursive: true });
  const scratch = mkdtempSync(path.join(path.dirname(ownedAlias), '.activation-'));
  try {
    const temporary = path.join(scratch, 'link');
    symlinkSync(packageAliasTarget(root, alias, target), temporary, 'dir');
    renameSync(temporary, ownedAlias);
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
}

/** Owned namespace aliases relocate with a checkout; genuine host/sibling bindings do not. */
function packageAliasTarget(root: string, alias: string, target: string): string {
  return containsPath(path.resolve(root), path.resolve(target)) ? path.relative(path.dirname(alias), target) : target;
}

/** Why `target` cannot be linked to, or null when it is a package directory this process can reach. */
function unavailableReason(target: string): string | null {
  try {
    if (!statSync(target).isDirectory()) return 'is not a directory';
    return existsSync(path.join(target, 'package.json')) ? null : 'has no package.json here';
  } catch (error) {
    if (error instanceof Error && 'code' in error) {
      if (error.code === 'ENOENT' || error.code === 'ENOTDIR') {
        return 'does not exist on this machine';
      }
      if (error.code === 'EACCES' || error.code === 'EPERM') {
        return 'cannot be read here';
      }
    }
    throw error;
  }
}

/**
 * A build unit of a linked package that does not describe its current sources, or cannot be shown to: what an alias
 * to the live checkout would actually run. A unit with an input record is judged by content: one of its inputs has
 * other bytes than the build read, was removed, or was added since, or an entry of the `Cargo.lock` closure the build
 * read is gone or resolves a dependency to another package. A unit with outputs but no record is
 * `unrecorded`: nothing says which bytes built it, and modification times cannot tell a rewrite with the same bytes (a
 * rebase, a branch switch, a stash) from a change. A published unit with no outputs was never built.
 */
export type StaleBuild = {
  readonly packageName: string;
  readonly directory: string;
  readonly unit: string;
  /** The command that rewrites the unit's outputs, run in `workspaceRoot`. */
  readonly rebuild: string;
  readonly workspaceRoot: string;
} & (
  | ({ readonly basis: 'recorded' } & RecordedChange)
  | { readonly basis: 'unrecorded'; readonly output: string }
  | { readonly basis: 'unbuilt' }
);

/**
 * What a record no longer describes: a file by its path, or an entry of the recorded `Cargo.lock` closure, named as
 * `<lockfile> [[package]] <name version (source)>`, that is gone (`removed`) or whose dependency list no longer
 * resolves to the recorded `dependency` (`relocked`).
 */
type RecordedChange =
  | { readonly input: string; readonly change: 'changed' | 'removed' | 'added' }
  | { readonly input: string; readonly change: 'relocked'; readonly dependency: string };

/**
 * The input record a producer writes into each output directory and Nx restores with it (`.build-inputs.json`; the
 * producer side is the nx-plugin's build-inputs.ts): `files` maps each workspace-relative input to the SHA-256 of the
 * bytes the build read, and `complete`, when present, holds Git pathspecs whose every match is an input. A Cargo
 * build's `cargoLock` names its lockfile and the closure it read of it, by the computation its Nx task key uses
 * (build-inputs' cargo-closure.ts): each package as the lockfile spells a dependency in full, to the packages its
 * built dependencies resolved to. The lockfile is never among `files`: an entry of another crate's closure is no
 * input of this build, and its task key does not move for one either.
 */
const BUILD_INPUTS_FILE = '.build-inputs.json';

interface BuildInputRecord {
  readonly files: ReadonlyMap<string, string>;
  readonly complete: readonly string[];
  readonly producer: BuildInputProducer | undefined;
  readonly cargoLock: CargoLockInputs | undefined;
}

/** The file boundary parses JSON once, then the pure decoder validates its data and provenance together. */
function parseBuildInputRecordJson(jsonText: string, record: string): BuildInputRecord {
  return decodeBuildInputRecord(JSON.parse(jsonText), record);
}

function readBuildInputRecord(workspaceRoot: string, record: string): BuildInputRecord {
  const location = path.join(workspaceRoot, record);
  return parseBuildInputRecordJson(readFileSync(location, 'utf8'), location);
}

/** Parse once: provenance selects the unit, and the same validated inputs judge its currentness. */
export function decodeBuildInputRecord(parsed: unknown, record: string): BuildInputRecord {
  const files: unknown = typeof parsed === 'object' && parsed !== null ? Reflect.get(parsed, 'files') : undefined;
  const complete: unknown = typeof parsed === 'object' && parsed !== null ? Reflect.get(parsed, 'complete') : undefined;
  if (
    typeof parsed !== 'object' ||
    parsed === null ||
    Reflect.get(parsed, 'version') !== 1 ||
    typeof files !== 'object' ||
    files === null ||
    !Object.values(files).every((hash) => typeof hash === 'string') ||
    (complete !== undefined &&
      (!Array.isArray(complete) || !complete.every((spec): spec is string => typeof spec === 'string')))
  )
    throw new Error(`${record} is not a version 1 build input record`);
  const producer: unknown = Reflect.get(parsed, 'producer');
  if (producer !== undefined && !isBuildInputProducer(producer))
    throw new Error(`${record} is not a version 1 build input record: producer`);
  return {
    files: new Map(Object.entries(files).map(([file, hash]) => [file, String(hash)])),
    complete: complete ?? [],
    producer,
    cargoLock: decodeCargoLock(Reflect.get(parsed, 'cargoLock'), record),
  };
}

interface CargoLockInputs {
  readonly file: string;
  readonly packages: ReadonlyMap<string, readonly string[]>;
}

function decodeCargoLock(value: unknown, record: string): CargoLockInputs | undefined {
  if (value === undefined) return undefined;
  const file: unknown = isObject(value) ? Reflect.get(value, 'file') : undefined;
  const listed: unknown = isObject(value) ? Reflect.get(value, 'packages') : undefined;
  const refusal = `${record} is not a version 1 build input record: cargoLock`;
  if (typeof file !== 'string' || !isObject(listed) || Array.isArray(listed)) throw new Error(refusal);
  const packages = new Map<string, readonly string[]>();
  for (const [spelling, dependencies] of Object.entries(listed)) {
    if (!Array.isArray(dependencies) || !dependencies.every((entry): entry is string => typeof entry === 'string'))
      throw new Error(refusal);
    packages.set(spelling, dependencies);
  }
  return { file, packages };
}

/**
 * The first package of a recorded lockfile closure that the lockfile no longer resolves as the build read it, or null
 * when every recorded package still has its entry and that entry's dependency list still resolves to each recorded
 * dependency. Read from the lockfile's own text, with no Cargo process: an entry is `name version (source)`, a path
 * package's has no source, and a dependency is spelled as short as stays unambiguous (`name`, `name version`, or in
 * full), so each is resolved to its one entry before it is compared. An entry outside the recorded closure is not
 * read, whatever it says.
 */
function lockClosureChange(workspaceRoot: string, { file, packages }: CargoLockInputs): RecordedChange | null {
  const at = path.join(workspaceRoot, file);
  if (!existsSync(at)) return { input: file, change: 'removed' };
  const parsed: unknown = Bun.TOML.parse(readFileSync(at, 'utf8'));
  const listed: unknown = isObject(parsed) ? Reflect.get(parsed, 'package') : undefined;
  const text = (entry: unknown, key: string): string | undefined => {
    const value: unknown = isObject(entry) ? Reflect.get(entry, key) : undefined;
    return typeof value === 'string' ? value : undefined;
  };
  const bySpelling = new Map<string, readonly string[]>();
  const byName = new Map<string, { version: string; source: string | undefined; spelling: string }[]>();
  for (const entry of Array.isArray(listed) ? listed : []) {
    const name = text(entry, 'name');
    const version = text(entry, 'version');
    if (name === undefined || version === undefined)
      throw new Error(`${at} holds a [[package]] without a name or version`);
    const source = text(entry, 'source');
    const spelling = source === undefined ? `${name} ${version}` : `${name} ${version} (${source})`;
    const dependencies: unknown = Reflect.get(entry, 'dependencies');
    bySpelling.set(
      spelling,
      Array.isArray(dependencies) ? dependencies.filter((each): each is string => typeof each === 'string') : [],
    );
    const named = byName.get(name) ?? [];
    named.push({ version, source, spelling });
    byName.set(name, named);
  }
  const resolved = (reference: string): string | undefined => {
    const [name, version, source] = reference.split(' ');
    const candidates = (byName.get(name ?? '') ?? []).filter(
      (entry) =>
        (version === undefined || entry.version === version) &&
        (source === undefined || `(${entry.source})` === source),
    );
    return candidates.length === 1 ? candidates[0]?.spelling : undefined;
  };
  for (const [spelling, dependencies] of packages) {
    const entry = bySpelling.get(spelling);
    const input = `${file} [[package]] ${spelling}`;
    if (entry === undefined) return { input, change: 'removed' };
    const current = new Set(entry.map(resolved));
    for (const dependency of dependencies) {
      if (!current.has(dependency)) return { input, change: 'relocked', dependency };
    }
  }
  return null;
}

/** The first input whose bytes differ from what the build recorded, or null when the record describes the sources. */
function recordedChange(
  workspaceRoot: string,
  { files: recorded, complete, cargoLock }: BuildInputRecord,
): RecordedChange | null {
  for (const [file, hash] of recorded) {
    const at = path.join(workspaceRoot, file);
    if (!existsSync(at)) return { input: file, change: 'removed' };
    if (createHash('sha256').update(readFileSync(at)).digest('hex') !== hash) return { input: file, change: 'changed' };
  }
  if (Array.isArray(complete) && complete.length > 0) {
    const current = gitText(workspaceRoot, [
      'ls-files',
      '-z',
      '--cached',
      '--others',
      '--exclude-standard',
      '--',
      ...complete,
    ]);
    // As the producer lists them: a tracked file deleted in the working tree is no input.
    for (const file of current.split('\0').filter(Boolean)) {
      if (!recorded.has(file) && existsSync(path.join(workspaceRoot, file))) return { input: file, change: 'added' };
    }
  }
  return cargoLock === undefined ? null : lockClosureChange(workspaceRoot, cargoLock);
}

/** One build of a linked package: the outputs it writes and the files it reads. */
interface BuildUnit {
  readonly label: string;
  readonly outputs: readonly string[];
  readonly inputs: readonly string[];
  /** Published, so absent outputs mean it was never built rather than not built for this host. */
  readonly expected: boolean;
}

/** A platform directory as packages name their per-host builds (`dist/bin/darwin-arm64`). */
const PLATFORM_SEGMENT = /^(?:darwin|linux|win32|freebsd)-(?:arm64|x64|ia32|arm)(?:-[a-z0-9]+)?$/;

const isObject = (value: unknown): value is object => typeof value === 'object' && value !== null;

function isBuildInputProducer(value: unknown): value is BuildInputProducer {
  if (!isObject(value) || Array.isArray(value)) return false;
  const project: unknown = Reflect.get(value, 'project');
  const target: unknown = Reflect.get(value, 'target');
  const configuration: unknown = Reflect.get(value, 'configuration');
  return (
    typeof project === 'string' &&
    project !== '' &&
    typeof target === 'string' &&
    target !== '' &&
    (configuration === undefined || (typeof configuration === 'string' && configuration !== ''))
  );
}

/** An Nx path declaration with `{projectRoot}` and `{workspaceRoot}` replaced: relative to the workspace root. */
function resolveRoots(pattern: string, packagePath: string): string {
  return pattern
    .replaceAll('{projectRoot}', packagePath)
    .replaceAll('{workspaceRoot}/', '')
    .replaceAll('{workspaceRoot}', '');
}

/** The receipt's actual task owns the output; no target list or shadow Nx normalization is needed. */
export function selectedBuildInputProducer(
  producer: BuildInputProducer | undefined,
  project: string,
  targets: Readonly<Record<string, { readonly defaultConfiguration?: string }>> | undefined,
): BuildInputProducer | undefined {
  if (producer === undefined || producer.project !== project || producer.configuration === 'production')
    return undefined;
  const defaultConfiguration = targets?.[producer.target]?.defaultConfiguration;
  if (producer.configuration !== undefined && producer.configuration !== defaultConfiguration) return undefined;
  return producer;
}

/** Only real source-owned directories: build-volume links, Cargo state and installed dependencies are never entered. */
function cachedBuildInputRecords(directory: string): string[] {
  const records: string[] = [];
  const walk = (at: string) => {
    for (const entry of directoryEntries(at)) {
      const child = path.join(at, entry.name);
      if (entry.isDirectory() && entry.name !== 'target' && entry.name !== 'node_modules') walk(child);
      else if (entry.isFile() && entry.name === BUILD_INPUTS_FILE) records.push(child);
    }
  };
  const cache = path.join(directory, '.cache');
  if (lstatSync(cache, { throwIfNoEntry: false })?.isDirectory()) walk(cache);
  return records;
}

/**
 * The build units of the package at `directory` that do not describe its current sources.
 *
 * A unit is first each output directory holding an input record: it is current exactly while every recorded input
 * still has the recorded bytes and no source the record's pathspecs match has been added. The producer writes the
 * record as part of its Nx outputs, so a cached build restores the record describing the outputs it restores, and a
 * file rewritten with its own bytes (a branch switch, a stash) changes nothing. Receipts under source-owned `.cache`
 * and in published files carry the actual producer identity: this package's default task, including an inferred one,
 * owns the unit. Foreign, nondefault and obsolete native records without provenance exclude their trees. The
 * TypeScript emit's `outDir` is an independent boundary and accepts a standalone bootstrap's record without a producer,
 * so an enclosing old layout cannot hide it. Shell entry starts no Nx graph and normalizes no output declarations.
 *
 * Outputs no record covers are grouped into units, so the refusal names what builds them:
 *
 * - the TypeScript project `tsconfig.lib.json` builds: the published, untracked files under its `outDir` less build
 *   info;
 * - each target the package manifest's `nx.targets` declares with outputs among those files;
 * - every other published, untracked file.
 *
 * Such a unit is refused as unrecorded, whatever the times of its files: it cannot be judged by content, and a
 * modification time cannot tell a rewrite with the same bytes from a change, while a cached rebuild that finds its
 * outputs current leaves their times as they were. Its producer has to write a record. A unit with no tracked input
 * is not judged, and the TypeScript emit's unit, which the package publishes, is refused as never built when it has no
 * outputs. A `.tsbuildinfo` belongs to no unit: the build emits with `incremental: false`, so one under `outDir` is a
 * leftover no build rewrites.
 *
 * Output directories built for another host (`darwin-x64` on an arm64 Mac) are skipped: nothing here runs them.
 * The remedy names the receipt's exact producer target and configuration; `build` need not reach a native producer.
 * A cached build that leaves a recorded unit stale is a cache-key defect (its inputs miss something its outputs
 * depend on), never a reason to skip the cache.
 */
interface NxTargetDeclarationSlice {
  readonly outputs: readonly string[];
  readonly inputs: readonly string[];
}

interface StaleBuildPackageManifestSlice {
  readonly name?: string;
  readonly files?: readonly string[];
  readonly hasFilesField: boolean;
  readonly nxName?: string;
  readonly nxTargets?: Readonly<Record<string, NxTargetDeclarationSlice>>;
  readonly nxTargetDefaults?: Readonly<Record<string, { readonly defaultConfiguration?: string }>>;
}

function readStaleBuildPackageManifest(manifestPath: string): StaleBuildPackageManifestSlice {
  const raw: RawJsonValue = JSON.parse(readFileSync(manifestPath, 'utf8'));
  const manifest = asJsonObject(raw);
  if (manifest === null) {
    return { hasFilesField: false };
  }
  const name = manifest.name;
  const rawFiles = manifest.files;
  const stringFiles = stringElements(rawFiles);
  const files = Array.isArray(rawFiles) && stringFiles.length === rawFiles.length ? stringFiles : undefined;
  const nxDeclared = asJsonObject(manifest.nx);
  const nxName = nxDeclared?.name;
  const rawTargets = asJsonObject(nxDeclared?.targets);
  let nxTargets: Record<string, NxTargetDeclarationSlice> | undefined;
  let nxTargetDefaults: Record<string, { readonly defaultConfiguration?: string }> | undefined;
  if (rawTargets !== null) {
    nxTargets = {};
    nxTargetDefaults = {};
    for (const targetName of Object.keys(rawTargets)) {
      const def = asJsonObject(rawTargets[targetName]);
      if (def === null) continue;
      const defaultConfig = def.defaultConfiguration;
      nxTargets[targetName] = {
        outputs: stringElements(def.outputs),
        inputs: stringElements(def.inputs),
      };
      nxTargetDefaults[targetName] = typeof defaultConfig === 'string' ? { defaultConfiguration: defaultConfig } : {};
    }
  }
  return {
    ...(typeof name === 'string' ? { name } : {}),
    ...(files !== undefined ? { files } : {}),
    hasFilesField: Object.hasOwn(manifest, 'files') && rawFiles !== undefined,
    ...(typeof nxName === 'string' ? { nxName } : {}),
    ...(nxTargets !== undefined ? { nxTargets } : {}),
    ...(nxTargetDefaults !== undefined ? { nxTargetDefaults } : {}),
  };
}

interface TsconfigLibSlice {
  readonly outDir?: string;
  readonly include: readonly string[];
  readonly exclude: readonly string[];
}

function stripJsoncToStrictJson(text: string): string {
  const out: string[] = [];
  let pos = text.charCodeAt(0) === 0xfeff ? 1 : 0;
  while (pos < text.length) {
    const nextPos = skipJsonTrivia(text, pos, true);
    if (nextPos > pos) {
      out.push(' ');
      pos = nextPos;
      if (pos >= text.length) break;
    }
    const ch = text.charCodeAt(pos);
    if (ch === 0x22) {
      const strEnd = parseJsonStringToken(text, pos).next;
      out.push(text.slice(pos, strEnd));
      pos = strEnd;
      continue;
    }
    if (ch === 0x2c) {
      const afterComma = skipJsonTrivia(text, pos + 1, true);
      const following = afterComma < text.length ? text.charCodeAt(afterComma) : -1;
      if (following !== 0x5d && following !== 0x7d) {
        out.push(',');
      }
      pos += 1;
      continue;
    }
    out.push(text[pos] ?? '');
    pos += 1;
  }
  return out.join('');
}

function readTsconfigLibSlice(configPath: string): TsconfigLibSlice | null {
  let text: string;
  try {
    text = readFileSync(configPath, 'utf8');
  } catch (error) {
    if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return null;
    throw error;
  }
  const parsed: RawJsonValue = JSON.parse(stripJsoncToStrictJson(text));
  const config = asJsonObject(parsed);
  if (config === null) {
    return { include: [], exclude: [] };
  }
  const compilerOptions = asJsonObject(config.compilerOptions);
  const outDir = compilerOptions?.outDir;
  return {
    ...(typeof outDir === 'string' ? { outDir } : {}),
    include: stringElements(config.include),
    exclude: stringElements(config.exclude),
  };
}

export function staleBuilds(packageName: string, directory: string): StaleBuild[] {
  const manifest = readStaleBuildPackageManifest(path.join(directory, 'package.json'));
  // Packages without declared builds or development receipts need no Git build-state inspection.
  const cachedRecords = cachedBuildInputRecords(directory);
  const tsconfig = readTsconfigLibSlice(path.join(directory, 'tsconfig.lib.json'));
  const outDir = tsconfig?.outDir;
  if (cachedRecords.length === 0 && !manifest.hasFilesField && tsconfig === null && manifest.nxTargets === undefined)
    return [];
  const workspaceRoot = realpathSync(gitText(directory, ['rev-parse', '--show-toplevel']));
  const tracked = new Set(gitText(workspaceRoot, ['ls-files', '-z']).split('\0').filter(Boolean));
  const packagePath = path.relative(workspaceRoot, realpathSync(directory));
  const host = `${process.platform}-${process.arch}`;
  const targets = manifest.nxTargets;
  const project = manifest.nxName ?? packageName;
  const rebuild = `nx run ${project}:build`;
  // The TypeScript emit's output is a default build's too, though no target of the manifest declares it.
  const emit = outDir !== undefined ? { outDir, directory: path.join(packagePath, outDir) } : undefined;
  let published: string[];
  try {
    published = packedFiles(directory, manifest);
  } catch (error) {
    if (!(error instanceof SnapshotRefusal)) throw error;
    published = [];
  }
  const within = (parent: string, file: string) => file === parent || file.startsWith(`${parent}${path.sep}`);
  // A file a build of this checkout wrote that runs here: not a tracked source, and not built for another host
  // (nothing here runs it).
  const written = (file: string) =>
    !tracked.has(file) && file.split(path.sep).every((segment) => !PLATFORM_SEGMENT.test(segment) || segment === host);
  const publishedHere = published.map((file) => path.relative(workspaceRoot, file)).filter(written);
  const emitRecord = emit === undefined ? undefined : path.join(emit.directory, BUILD_INPUTS_FILE);
  const receipts = [
    ...new Set([
      ...cachedRecords.map((file) => path.relative(workspaceRoot, file)),
      ...publishedHere.filter((file) => path.basename(file) === BUILD_INPUTS_FILE),
      ...(emitRecord !== undefined &&
      lstatSync(path.join(workspaceRoot, emitRecord), { throwIfNoEntry: false })?.isFile()
        ? [emitRecord]
        : []),
    ]),
  ]
    .filter(written)
    .map((record) => {
      const inputs = readBuildInputRecord(workspaceRoot, record);
      const producer = selectedBuildInputProducer(inputs.producer, project, manifest.nxTargetDefaults);
      const unit = path.dirname(record);
      return {
        unit,
        inputs,
        producer,
        selected: producer !== undefined || (unit === emit?.directory && inputs.producer === undefined),
      };
    });
  const selected = new Set(receipts.filter((receipt) => receipt.selected).map(({ unit }) => unit));
  const directories = receipts.map(({ unit }) => unit);
  // Even without its own record, a nested emit keeps its timestamp fallback instead of inheriting an old parent record.
  if (emit !== undefined && !directories.includes(emit.directory)) {
    directories.push(emit.directory);
    selected.add(emit.directory);
  }
  const nearest = (file: string) =>
    directories
      .filter((output) => within(output, file))
      .reduce<string | undefined>(
        (best, output) => (best === undefined || output.length > best.length ? output : best),
        undefined,
      );
  const built = publishedHere.filter((file) => {
    const owner = nearest(file);
    return owner === undefined || selected.has(owner);
  });
  const claimed = new Set<string>();
  const claim = (files: readonly string[]) => {
    const mine = files.filter((file) => !claimed.has(file));
    for (const file of mine) claimed.add(file);
    return mine;
  };
  const under = (prefix: string) => built.filter((file) => within(prefix, file));
  const trackedMatching = (patterns: readonly string[]) => {
    const include = patterns.filter((pattern) => !pattern.startsWith('!')).map((pattern) => new Bun.Glob(pattern));
    const exclude = patterns
      .filter((pattern) => pattern.startsWith('!'))
      .map((pattern) => new Bun.Glob(pattern.slice(1)));
    return [...tracked].filter(
      (file) => include.some((glob) => glob.match(file)) && !exclude.some((glob) => glob.match(file)),
    );
  };
  const stale: StaleBuild[] = [];
  for (const { unit, inputs, producer, selected: judge } of receipts) {
    if (!judge) continue;
    claim(under(unit).filter((file) => nearest(file) === unit));
    const change = recordedChange(workspaceRoot, inputs);
    if (change !== null)
      stale.push({
        basis: 'recorded',
        packageName,
        directory,
        unit,
        rebuild:
          producer === undefined
            ? rebuild
            : `nx run ${producer.project}:${producer.target}${producer.configuration === undefined ? '' : `:${producer.configuration}`}`,
        workspaceRoot,
        ...change,
      });
  }
  const units: BuildUnit[] = [];

  if (emit !== undefined && !receipts.some(({ unit }) => unit === emit.directory)) {
    const publishes = (manifest.files ?? []).some(
      (entry) => emit.outDir === entry || emit.outDir.startsWith(`${entry}/`),
    );
    units.push({
      label: `${path.join(packagePath, 'tsconfig.lib.json')} (outDir ${emit.outDir})`,
      // Claimed with the unit, so a leftover build info is judged by no unit at all.
      outputs: claim(under(emit.directory)).filter((file) => !file.endsWith('.tsbuildinfo')),
      inputs: [
        ...trackedMatching([
          ...(tsconfig?.include ?? []).map((glob) => path.join(packagePath, glob)),
          ...(tsconfig?.exclude ?? []).map((glob) => `!${path.join(packagePath, glob)}`),
        ]),
        path.join(packagePath, 'tsconfig.lib.json'),
      ],
      expected: publishes,
    });
  }

  const resolve = (pattern: string) => resolveRoots(pattern, packagePath);
  for (const [target, definition] of Object.entries(targets ?? {})) {
    // A declared output names a directory with or without its trailing slash; the files under it are the same.
    const outputs = claim(
      definition.outputs.flatMap((output) => under(path.normalize(resolve(output)).replace(/\/+$/, ''))),
    );
    if (outputs.length === 0) continue;
    const fileInputs = definition.inputs.filter(
      (input) => input.includes('{projectRoot}') || input.includes('{workspaceRoot}'),
    );
    units.push({
      label: `nx target ${target}`,
      outputs,
      inputs: trackedMatching(
        fileInputs.map((input) => (input.startsWith('!') ? `!${resolve(input.slice(1))}` : resolve(input))),
      ),
      expected: false,
    });
  }

  const rest = claim(built);
  if (rest.length > 0)
    units.push({
      label: 'other built files',
      outputs: rest,
      inputs: trackedMatching([
        path.join(packagePath, '**'),
        `!${path.join(packagePath, '**/*.md')}`,
        `!${path.join(packagePath, '**/*.test.*')}`,
        `!${path.join(packagePath, '**/*.spec.*')}`,
        `!${path.join(packagePath, '**/__tests__/**')}`,
        `!${path.join(packagePath, 'package.json')}`,
      ]),
      expected: false,
    });

  for (const unit of units) {
    if (unit.inputs.length === 0) continue;
    const output = unit.outputs[0];
    if (output === undefined) {
      if (unit.expected)
        stale.push({ basis: 'unbuilt', packageName, directory, unit: unit.label, rebuild, workspaceRoot });
      continue;
    }
    stale.push({ basis: 'unrecorded', packageName, directory, unit: unit.label, output, rebuild, workspaceRoot });
  }
  return stale;
}

/** The refusal for `stale` builds: what each unit no longer describes, and the cached build that rewrites them. */
export function staleBuildsRefusal(stale: readonly StaleBuild[]): string {
  const lines = stale.map((build) => {
    if (build.basis === 'recorded') {
      const how =
        build.change === 'relocked'
          ? `no longer resolves its dependency ${build.dependency}, which the build read`
          : build.change === 'changed'
            ? 'has other bytes than the build read'
            : build.change === 'removed'
              ? 'was removed since the build'
              : 'was added since the build';
      return `  - ${build.packageName}: ${build.unit} is stale: input ${build.input} ${how} (its ${BUILD_INPUTS_FILE})`;
    }
    return build.basis === 'unbuilt'
      ? `  - ${build.packageName}: ${build.unit} was never built`
      : `  - ${build.packageName}: ${build.unit} records no inputs (no ${BUILD_INPUTS_FILE} covers ${build.output}), so whether it describes its sources cannot be told: modification times would also count a file rewritten with its own bytes; its producer must write ${BUILD_INPUTS_FILE} beside its outputs`;
  });
  const commands = [...new Set(stale.map((build) => `cd ${JSON.stringify(build.workspaceRoot)} && ${build.rebuild}`))];
  return `refusing developer link(s) to a live checkout whose build does not describe its sources; the link would run the old build:\n${lines.join('\n')}\nRebuild: ${commands.join('; ')}`;
}

function gitText(cwd: string, args: readonly string[]): string {
  const run = spawnSync('git', ['-C', cwd, ...args], { encoding: 'utf8', maxBuffer: 256 * 1024 * 1024 });
  if (run.error !== undefined || run.status !== 0)
    throw new Error(
      `cannot read the build state of ${cwd}: git ${args.join(' ')}: ${run.error?.message ?? run.stderr.trim()}`,
    );
  return run.stdout.trim();
}

/** A package name as npm spells one: `name` or `@scope/name`, one segment each. */
const PACKAGE_NAME = /^(?:@[A-Za-z0-9_-][A-Za-z0-9._-]*\/)?[A-Za-z0-9_-][A-Za-z0-9._-]*$/;

/** An Nx task target as a declaration names one: `project:target`, optionally `:configuration`. */
const TARGET = /^[^:\s]+:[^:\s]+(?::[^:\s]+)?$/;

/** One `smoo.developerLinks` declaration: its package, its checkout directory, and whether aliases bind a snapshot. */
interface DeclaredLink {
  readonly name: string;
  readonly directory: string;
  readonly snapshot: SnapshotDeclaration | string | undefined;
}

/**
 * `smoo.developerLinks` from the root manifest: each package name with its
 * checkout directory, relative, given alone or as `{ directory, snapshot }`
 * where `snapshot` names a sealed snapshot ID or the provider targets that build it and its native
 * artifact modules (linked-snapshots.ts). Hand-validated, like
 * secret-references.ts validates `smoo.secrets`: this runs before anything is
 * installed. The shape is `PackageSmooConfig.developerLinks` in the
 * nx-plugin's workspace-manifest.ts.
 */
function readDeclaredLinks(root: string): DeclaredLink[] {
  const manifestPath = path.join(root, 'package.json');
  return parseDeclaredLinksManifestJson(readFileSync(manifestPath, 'utf8'), manifestPath);
}

/** @establish Parses smoo.developerLinks from root package.json into closed DeclaredLink entries. */
function parseDeclaredLinksManifestJson(jsonText: string, manifestPath: string): DeclaredLink[] {
  const manifest: unknown = JSON.parse(jsonText);
  const smoo = typeof manifest === 'object' && manifest !== null ? Reflect.get(manifest, 'smoo') : undefined;
  const declared = typeof smoo === 'object' && smoo !== null ? Reflect.get(smoo, 'developerLinks') : undefined;
  if (declared === undefined) {
    return [];
  }
  if (typeof declared !== 'object' || declared === null || Array.isArray(declared)) {
    throw new Error(`${manifestPath}: smoo.developerLinks must map package names to checkout directories`);
  }
  return Object.keys(declared).map((name): DeclaredLink => {
    const declaration: unknown = Reflect.get(declared, name);
    if (!PACKAGE_NAME.test(name)) {
      throw new Error(`${manifestPath}: smoo.developerLinks key ${JSON.stringify(name)} is not a package name`);
    }
    if (name === 'nx') {
      throw new Error(
        `${manifestPath}: smoo.developerLinks.nx is obsolete: the consumer lockfile and patch own Nx; run smoo monorepo update`,
      );
    }
    const object = typeof declaration === 'object' && declaration !== null && !Array.isArray(declaration);
    const directory: unknown = object ? Reflect.get(declaration, 'directory') : declaration;
    if (typeof directory !== 'string' || directory.length === 0 || path.isAbsolute(directory)) {
      throw new Error(
        `${manifestPath}: smoo.developerLinks ${name} must be a directory relative to the main checkout, not ${JSON.stringify(directory)}`,
      );
    }
    if (!object) return { name, directory, snapshot: undefined };
    const snapshot: unknown = Reflect.get(declaration, 'snapshot');
    if (typeof snapshot === 'string') {
      if (!/^[0-9a-f]{64}$/.test(snapshot))
        throw new Error(`${manifestPath}: smoo.developerLinks ${name}.snapshot must be 64 lowercase hex digits`);
      return { name, directory, snapshot };
    }
    const targets: unknown =
      typeof snapshot === 'object' && snapshot !== null ? Reflect.get(snapshot, 'targets') : undefined;
    const artifactModules: unknown =
      typeof snapshot === 'object' && snapshot !== null ? Reflect.get(snapshot, 'artifactModules') : undefined;
    if (
      !Array.isArray(targets) ||
      targets.length === 0 ||
      !targets.every((target): target is string => typeof target === 'string' && TARGET.test(target)) ||
      !Array.isArray(artifactModules) ||
      !artifactModules.every((module): module is string => typeof module === 'string' && module.startsWith(`${name}/`))
    ) {
      throw new Error(
        `${manifestPath}: smoo.developerLinks ${name}.snapshot must name its provider targets ("project:target") and the ${name}/… modules that resolve its native artifacts`,
      );
    }
    return { name, directory, snapshot: { targets, artifactModules } };
  });
}

/**
 * The directory `name`'s declaration in `root`'s `smoo.developerLinks` names, resolved as its links are: a sibling
 * directory beside the project's main checkout (`linkAnchor`), a contained one in this checkout. Null when nothing
 * declares `name`. A consumer that judges a provider's revisions reads them here, where a retired capture root no
 * longer is.
 */
export function declaredDirectory(root: string, name: string): string | null {
  const declaration = readDeclaredLinks(root).find((link) => link.name === name);
  return declaration === undefined ? null : declaredTarget(root, linkAnchor(root), declaration.directory);
}

/** Project-contained declared directories follow their checkout; siblings retain the shared main anchor. */
function declaredTarget(root: string, anchor: string, relative: string): string {
  const shared = path.resolve(anchor, relative);
  const inside = path.relative(anchor, shared);
  if (inside === '..' || inside.startsWith(`..${path.sep}`) || path.isAbsolute(inside)) return shared;
  const candidate = path.resolve(root, inside);
  const canonicalRoot = realpathSync(root);
  let existing = candidate;
  while (true) {
    try {
      const physical = path.relative(canonicalRoot, realpathSync(existing));
      if (physical === '..' || physical.startsWith(`..${path.sep}`) || path.isAbsolute(physical)) {
        throw new Error(`contained declared directory escapes its owning checkout: ${candidate}`);
      }
      return candidate;
    } catch (error) {
      if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT')) throw error;
      const parent = path.dirname(existing);
      if (parent === existing) throw error;
      existing = parent;
    }
  }
}

/** Ownership is the link text we wrote, not merely an alias path we once used. */
const DECLARED_RECORD = path.join('node_modules', '.smoo-declared-links');

function readDeclaredRecord(root: string): Map<string, DeclaredLinkReceipt> {
  const file = path.join(root, DECLARED_RECORD);
  let text: string;
  try {
    text = readFileSync(file, 'utf8');
  } catch (error) {
    if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return new Map();
    throw error;
  }
  return parseDeclaredLinkReceiptsJson(text, file);
}

/** @establish Parses .smoo-declared-links JSON into closed DeclaredLinkReceipt records. */
function parseDeclaredLinkReceiptsJson(jsonText: string, file: string): Map<string, DeclaredLinkReceipt> {
  // This raw bootstrap script runs before packages or Typia transforms exist,
  // like readDeclaredLinks. Malformed ownership is never treated as none.
  const input: unknown = JSON.parse(jsonText);
  if (!Array.isArray(input)) throw new Error(`${file}: expected declared-link receipts`);
  const recorded = new Map<string, DeclaredLinkReceipt>();
  for (const row of input) {
    if (typeof row !== 'object' || row === null) throw new Error(`${file}: invalid declared-link receipt`);
    const entry: unknown = Reflect.get(row, 'path');
    const declaration: unknown = Reflect.get(row, 'declaration');
    const target: unknown = Reflect.get(row, 'target');
    if (typeof entry !== 'string' || typeof declaration !== 'string' || typeof target !== 'string') {
      throw new Error(`${file}: a receipt needs string path, declaration and target fields`);
    }
    if (recorded.has(entry)) throw new Error(`${file}: duplicate declared-link receipt for ${entry}`);
    recorded.set(entry, { path: entry, declaration, target });
  }
  return recorded;
}

/** Stable, atomic receipts relocate with node_modules and leave unchanged trees read-only. */
function writeDeclaredRecord(root: string, recorded: ReadonlyMap<string, DeclaredLinkReceipt>): void {
  const file = path.join(root, DECLARED_RECORD);
  const content = `${JSON.stringify([...recorded.values()].sort((a, b) => a.path.localeCompare(b.path)))}\n`;
  try {
    if (readFileSync(file, 'utf8') === content) return;
  } catch (error) {
    if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT')) throw error;
    if (recorded.size === 0) return;
  }
  const canonicalRoot = realpathSync(root);
  const owned = path.join(canonicalRoot, DECLARED_RECORD);
  assertOwnedPath(canonicalRoot, path.dirname(owned));
  const scratch = mkdtempSync(path.join(path.dirname(owned), '.declared-links-'));
  try {
    const temporary = path.join(scratch, 'record');
    writeFileSync(temporary, content);
    renameSync(temporary, owned);
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
}

export type GitSourceAlias = string & { readonly __brand: 'GitSourceAlias' };

export interface GitSourceDeclaration {
  readonly remote: string;
  readonly rev: string;
}

const GIT_SOURCE_ALIAS = /^[A-Za-z0-9._-]+$/;
const GIT_COMMIT_OID = /^[0-9a-f]{40}$/;
const GIT_SOURCE_RECEIPT = '.git-source-slice.json';

/** @establish Validates a sibling repository alias for smoo.gitSources. */
function isGitSourceAlias(candidate: string): candidate is GitSourceAlias {
  return GIT_SOURCE_ALIAS.test(candidate) && candidate !== '.' && candidate !== '..';
}

type JsonObjectMap = ReadonlyMap<string, JsonValue>;

type JsonValue =
  | { readonly kind: 'null' }
  | { readonly kind: 'bool'; readonly value: boolean }
  | { readonly kind: 'num'; readonly value: number }
  | { readonly kind: 'str'; readonly value: string }
  | { readonly kind: 'arr'; readonly items: readonly JsonValue[] }
  | { readonly kind: 'obj'; readonly fields: JsonObjectMap };

interface JsonTokenResult {
  readonly value: JsonValue;
  readonly next: number;
}

function jsonObjectFields(value: JsonValue | undefined): JsonObjectMap | undefined {
  return value?.kind === 'obj' ? value.fields : undefined;
}

function jsonArrayItems(value: JsonValue | undefined): readonly JsonValue[] | undefined {
  return value?.kind === 'arr' ? value.items : undefined;
}

function jsonStringValue(value: JsonValue | undefined): string | undefined {
  return value?.kind === 'str' ? value.value : undefined;
}

function jsonNumberValue(value: JsonValue | undefined): number | undefined {
  return value?.kind === 'num' ? value.value : undefined;
}

function jsonField(fields: JsonObjectMap | undefined, key: string): JsonValue | undefined {
  return fields?.get(key);
}

function advanceJsonTriviaOnce(text: string, pos: number, allowJsonc: boolean): number {
  const ch = text.charCodeAt(pos);
  if (ch === 0x20 || ch === 0x09 || ch === 0x0a || ch === 0x0d) return pos + 1;
  if (allowJsonc && ch === 0x2f && pos + 1 < text.length) {
    const next = text.charCodeAt(pos + 1);
    if (next === 0x2f) {
      const nl = text.indexOf('\n', pos + 2);
      return nl === -1 ? text.length : nl + 1;
    }
    if (next === 0x2a) {
      const close = text.indexOf('*/', pos + 2);
      if (close === -1) throw new SyntaxError('unterminated JSONC block comment');
      return close + 2;
    }
  }
  return pos;
}

function skipJsonTrivia(text: string, start: number, allowJsonc: boolean): number {
  let pos = start;
  while (pos < text.length) {
    const next = advanceJsonTriviaOnce(text, pos, allowJsonc);
    if (next === pos) break;
    pos = next;
  }
  return pos;
}

function hexDigitValue(ch: number): number {
  if (ch >= 0x30 && ch <= 0x39) return ch - 0x30;
  if (ch >= 0x61 && ch <= 0x66) return ch - 0x61 + 10;
  if (ch >= 0x41 && ch <= 0x46) return ch - 0x41 + 10;
  return -1;
}

function parseJsonHex4(text: string, start: number): number {
  if (start + 4 > text.length) throw new SyntaxError('truncated unicode escape in JSON string');
  const d0 = hexDigitValue(text.charCodeAt(start));
  const d1 = hexDigitValue(text.charCodeAt(start + 1));
  const d2 = hexDigitValue(text.charCodeAt(start + 2));
  const d3 = hexDigitValue(text.charCodeAt(start + 3));
  if (d0 < 0 || d1 < 0 || d2 < 0 || d3 < 0) throw new SyntaxError('invalid unicode escape in JSON string');
  return (d0 << 12) | (d1 << 8) | (d2 << 4) | d3;
}

function decodeJsonEscape(text: string, escPos: number): { readonly decoded: string; readonly next: number } {
  if (escPos >= text.length) throw new SyntaxError('unterminated escape in JSON string');
  switch (text.charCodeAt(escPos)) {
    case 0x22:
      return { decoded: '"', next: escPos + 1 };
    case 0x5c:
      return { decoded: '\\', next: escPos + 1 };
    case 0x2f:
      return { decoded: '/', next: escPos + 1 };
    case 0x62:
      return { decoded: '\b', next: escPos + 1 };
    case 0x66:
      return { decoded: '\f', next: escPos + 1 };
    case 0x6e:
      return { decoded: '\n', next: escPos + 1 };
    case 0x72:
      return { decoded: '\r', next: escPos + 1 };
    case 0x74:
      return { decoded: '\t', next: escPos + 1 };
    case 0x75: {
      const code = parseJsonHex4(text, escPos + 1);
      if (
        code >= 0xd800 &&
        code <= 0xdbff &&
        escPos + 11 <= text.length &&
        text.charCodeAt(escPos + 5) === 0x5c &&
        text.charCodeAt(escPos + 6) === 0x75
      ) {
        const low = parseJsonHex4(text, escPos + 7);
        if (low >= 0xdc00 && low <= 0xdfff) {
          return {
            decoded: String.fromCodePoint(((code - 0xd800) << 10) + (low - 0xdc00) + 0x10000),
            next: escPos + 11,
          };
        }
      }
      return { decoded: String.fromCharCode(code), next: escPos + 5 };
    }
    default:
      throw new SyntaxError('invalid escape character in JSON string');
  }
}

function parseJsonStringToken(text: string, quoteStart: number): { readonly value: string; readonly next: number } {
  const chunks: string[] = [];
  let chunkStart = quoteStart + 1;
  let pos = chunkStart;
  while (pos < text.length) {
    const ch = text.charCodeAt(pos);
    if (ch === 0x22) {
      if (chunks.length === 0) return { value: text.slice(chunkStart, pos), next: pos + 1 };
      if (pos > chunkStart) chunks.push(text.slice(chunkStart, pos));
      return { value: chunks.join(''), next: pos + 1 };
    }
    if (ch < 0x20) throw new SyntaxError('unescaped control character in JSON string');
    if (ch === 0x5c) {
      if (pos > chunkStart) chunks.push(text.slice(chunkStart, pos));
      const escaped = decodeJsonEscape(text, pos + 1);
      chunks.push(escaped.decoded);
      pos = escaped.next;
      chunkStart = pos;
      continue;
    }
    pos += 1;
  }
  throw new SyntaxError('unterminated JSON string');
}

function scanJsonDigits(text: string, start: number): number {
  let pos = start;
  while (pos < text.length) {
    const ch = text.charCodeAt(pos);
    if (ch < 0x30 || ch > 0x39) break;
    pos += 1;
  }
  return pos;
}

function parseJsonNumberToken(text: string, start: number): { readonly value: number; readonly next: number } {
  let pos = start;
  if (text.charCodeAt(pos) === 0x2d) pos += 1;
  if (pos >= text.length) throw new SyntaxError('invalid JSON number');
  const firstDigit = text.charCodeAt(pos);
  if (firstDigit === 0x30) {
    pos += 1;
    if (pos < text.length) {
      const nextCh = text.charCodeAt(pos);
      if (nextCh >= 0x30 && nextCh <= 0x39) throw new SyntaxError('leading zero in JSON number');
    }
  } else if (firstDigit >= 0x31 && firstDigit <= 0x39) {
    pos = scanJsonDigits(text, pos + 1);
  } else {
    throw new SyntaxError('invalid JSON number');
  }
  if (pos < text.length && text.charCodeAt(pos) === 0x2e) {
    const fracStart = pos + 1;
    const fracEnd = scanJsonDigits(text, fracStart);
    if (fracEnd === fracStart) throw new SyntaxError('missing fractional digits in JSON number');
    pos = fracEnd;
  }
  if (pos < text.length) {
    const expCh = text.charCodeAt(pos);
    if (expCh === 0x65 || expCh === 0x45) {
      pos += 1;
      if (pos < text.length && (text.charCodeAt(pos) === 0x2b || text.charCodeAt(pos) === 0x2d)) pos += 1;
      const expEnd = scanJsonDigits(text, pos);
      if (expEnd === pos) throw new SyntaxError('missing exponent digits in JSON number');
      pos = expEnd;
    }
  }
  const parsed = Number(text.slice(start, pos));
  if (!Number.isFinite(parsed)) throw new SyntaxError('non-finite JSON number');
  return { value: parsed, next: pos };
}

function parseJsonArrayToken(text: string, openPos: number, allowJsonc: boolean): JsonTokenResult {
  let pos = skipJsonTrivia(text, openPos + 1, allowJsonc);
  const items: JsonValue[] = [];
  if (pos < text.length && text.charCodeAt(pos) === 0x5d) {
    return { value: { kind: 'arr', items }, next: pos + 1 };
  }
  while (pos < text.length) {
    const elem = parseJsonValueToken(text, pos, allowJsonc);
    items.push(elem.value);
    pos = skipJsonTrivia(text, elem.next, allowJsonc);
    if (pos >= text.length) break;
    const sep = text.charCodeAt(pos);
    if (sep === 0x5d) return { value: { kind: 'arr', items }, next: pos + 1 };
    if (sep !== 0x2c) throw new SyntaxError('expected comma or closing bracket in JSON array');
    pos = skipJsonTrivia(text, pos + 1, allowJsonc);
    if (allowJsonc && pos < text.length && text.charCodeAt(pos) === 0x5d) {
      return { value: { kind: 'arr', items }, next: pos + 1 };
    }
  }
  throw new SyntaxError('unterminated JSON array');
}

function parseJsonObjectToken(text: string, openPos: number, allowJsonc: boolean): JsonTokenResult {
  let pos = skipJsonTrivia(text, openPos + 1, allowJsonc);
  const fields = new Map<string, JsonValue>();
  if (pos < text.length && text.charCodeAt(pos) === 0x7d) {
    return { value: { kind: 'obj', fields }, next: pos + 1 };
  }
  while (pos < text.length) {
    if (text.charCodeAt(pos) !== 0x22) throw new SyntaxError('expected JSON object property name');
    const keyTok = parseJsonStringToken(text, pos);
    pos = skipJsonTrivia(text, keyTok.next, allowJsonc);
    if (pos >= text.length || text.charCodeAt(pos) !== 0x3a) {
      throw new SyntaxError('expected colon after JSON property name');
    }
    pos = skipJsonTrivia(text, pos + 1, allowJsonc);
    const valTok = parseJsonValueToken(text, pos, allowJsonc);
    fields.set(keyTok.value, valTok.value);
    pos = skipJsonTrivia(text, valTok.next, allowJsonc);
    if (pos >= text.length) break;
    const sep = text.charCodeAt(pos);
    if (sep === 0x7d) return { value: { kind: 'obj', fields }, next: pos + 1 };
    if (sep !== 0x2c) throw new SyntaxError('expected comma or closing brace in JSON object');
    pos = skipJsonTrivia(text, pos + 1, allowJsonc);
    if (allowJsonc && pos < text.length && text.charCodeAt(pos) === 0x7d) {
      return { value: { kind: 'obj', fields }, next: pos + 1 };
    }
  }
  throw new SyntaxError('unterminated JSON object');
}

function parseJsonValueToken(text: string, pos: number, allowJsonc: boolean): JsonTokenResult {
  if (pos >= text.length) throw new SyntaxError('unexpected end of JSON input');
  const ch = text.charCodeAt(pos);
  if (ch === 0x7b) return parseJsonObjectToken(text, pos, allowJsonc);
  if (ch === 0x5b) return parseJsonArrayToken(text, pos, allowJsonc);
  if (ch === 0x22) {
    const str = parseJsonStringToken(text, pos);
    return { value: { kind: 'str', value: str.value }, next: str.next };
  }
  if (ch === 0x74 && text.startsWith('true', pos)) {
    return { value: { kind: 'bool', value: true }, next: pos + 4 };
  }
  if (ch === 0x66 && text.startsWith('false', pos)) {
    return { value: { kind: 'bool', value: false }, next: pos + 5 };
  }
  if (ch === 0x6e && text.startsWith('null', pos)) {
    return { value: { kind: 'null' }, next: pos + 4 };
  }
  if (ch === 0x2d || (ch >= 0x30 && ch <= 0x39)) {
    const num = parseJsonNumberToken(text, pos);
    return { value: { kind: 'num', value: num.value }, next: num.next };
  }
  throw new SyntaxError(`unexpected JSON token at offset ${pos}`);
}

function parseJsonDocument(text: string, allowJsonc: boolean): JsonValue {
  const start = text.charCodeAt(0) === 0xfeff ? 1 : 0;
  const pos = skipJsonTrivia(text, start, allowJsonc);
  const parsed = parseJsonValueToken(text, pos, allowJsonc);
  const end = skipJsonTrivia(text, parsed.next, allowJsonc);
  if (end !== text.length) throw new SyntaxError('unexpected trailing content in JSON document');
  return parsed.value;
}

function describeInvalidJsonScalar(value: JsonValue | undefined): string {
  if (value === undefined) return 'undefined';
  switch (value.kind) {
    case 'str':
      return JSON.stringify(value.value);
    case 'num':
      return String(value.value);
    case 'bool':
      return String(value.value);
    case 'null':
      return 'null';
    case 'arr':
      return '[...]';
    case 'obj':
      return '{...}';
    default: {
      const exhaustive: never = value;
      return String(exhaustive);
    }
  }
}

function collectScopedInstalledPackages(scopeDir: string, scopeName: string, installed: Set<string>): void {
  for (const entry of directoryEntries(scopeDir)) {
    installed.add(`${scopeName}/${entry.name}`);
  }
}

function collectTreeInstalledPackages(treeDir: string, installed: Set<string>): void {
  for (const entry of directoryEntries(treeDir)) {
    if (entry.name.startsWith('.')) continue;
    if (entry.name.startsWith('@')) {
      const scopeDir = path.join(treeDir, entry.name);
      if (
        entry.isDirectory() ||
        (entry.isSymbolicLink() && statSync(scopeDir, { throwIfNoEntry: false })?.isDirectory() === true)
      ) {
        collectScopedInstalledPackages(scopeDir, entry.name, installed);
      }
      continue;
    }
    installed.add(entry.name);
  }
}

function indexInstalledPackages(root: string, trees: readonly string[]): Set<string> {
  const installed = new Set<string>();
  for (const tree of trees) {
    collectTreeInstalledPackages(path.join(root, tree), installed);
  }
  return installed;
}

interface GitSourceSliceCensusEntry {
  readonly path: string;
  readonly type: 'file' | 'symlink';
  readonly executable?: boolean;
  readonly sha256?: string;
  readonly linkText?: string;
}

interface GitSourceSliceReceipt {
  readonly version: 1;
  readonly id: string;
  readonly alias: GitSourceAlias;
  readonly remote: string;
  readonly rev: string;
  readonly platform: string;
  readonly subpaths: readonly string[];
  readonly census: readonly GitSourceSliceCensusEntry[];
}

export function readDeclaredGitSources(root: string): ReadonlyMap<GitSourceAlias, GitSourceDeclaration> {
  const manifestPath = path.join(root, 'package.json');
  const manifest = jsonObjectFields(parseJsonDocument(readFileSync(manifestPath, 'utf8'), false));
  const smoo = jsonObjectFields(jsonField(manifest, 'smoo'));
  const rawVal = jsonField(smoo, 'gitSources');
  if (rawVal === undefined) return new Map();
  const raw = jsonObjectFields(rawVal);
  if (raw === undefined) {
    throw new Error(`${manifestPath}: smoo.gitSources must map sibling repository aliases to { remote, rev }`);
  }
  const sources = new Map<GitSourceAlias, GitSourceDeclaration>();
  for (const [alias, entryVal] of raw) {
    if (!isGitSourceAlias(alias)) {
      throw new Error(`${manifestPath}: smoo.gitSources key ${JSON.stringify(alias)} is not a valid sibling alias`);
    }
    const entry = jsonObjectFields(entryVal);
    if (entry === undefined) {
      throw new Error(`${manifestPath}: smoo.gitSources.${alias} must be an object with remote and rev`);
    }
    const remote = jsonStringValue(jsonField(entry, 'remote'));
    if (remote === undefined || remote.trim().length === 0 || /\s/.test(remote)) {
      throw new Error(`${manifestPath}: smoo.gitSources.${alias}.remote must be a non-empty Git remote URL`);
    }
    const revVal = jsonField(entry, 'rev');
    const rev = jsonStringValue(revVal);
    if (rev === undefined || !GIT_COMMIT_OID.test(rev)) {
      throw new Error(
        `${manifestPath}: smoo.gitSources.${alias}.rev must be 40 lowercase hex digits, got ${describeInvalidJsonScalar(revVal)}`,
      );
    }
    sources.set(alias, { remote, rev });
  }
  return sources;
}

export function hasDeclaredGitSources(root: string): boolean {
  try {
    return readDeclaredGitSources(root).size > 0;
  } catch {
    // Let planDeclaredLinks surface malformed smoo.gitSources instead of silently skipping on CI.
    return true;
  }
}

function matchDeclaredGitSource(
  relativeDirectory: string,
  gitSources: ReadonlyMap<GitSourceAlias, GitSourceDeclaration>,
): { readonly alias: GitSourceAlias; readonly subpath: string; readonly gitSource: GitSourceDeclaration } | undefined {
  const normalized = path.posix.normalize(relativeDirectory.replaceAll('\\', '/'));
  if (!normalized.startsWith('../') || normalized.startsWith('../../')) return undefined;
  const rest = normalized.slice(3);
  const slash = rest.indexOf('/');
  if (slash <= 0) return undefined;
  const alias = rest.slice(0, slash);
  if (!isGitSourceAlias(alias)) return undefined;
  const subpath = rest.slice(slash + 1);
  if (subpath.length === 0 || subpath === '.' || subpath === '..' || subpath.startsWith('../')) return undefined;
  const gitSource = gitSources.get(alias);
  return gitSource === undefined ? undefined : { alias, subpath, gitSource };
}

function sha256HexOf(input: string | Uint8Array): string {
  return createHash('sha256').update(input).digest('hex');
}

function resolveGitSourcesCacheRoot(): string {
  const explicit = process.env.SMOO_GIT_SOURCES_CACHE;
  if (explicit !== undefined && explicit.length > 0) return path.resolve(explicit);
  const cowshedCache = process.env.COWSHED_BUILD_CACHE;
  if (cowshedCache !== undefined && cowshedCache.length > 0) {
    return path.join(path.resolve(cowshedCache), 'smoo-git-sources');
  }
  const ciCas = process.env.CI_CAS_ROOT;
  if (ciCas !== undefined && ciCas.length > 0) {
    return path.join(path.resolve(ciCas), 'smoo-git-sources');
  }
  const xdg = process.env.XDG_CACHE_HOME;
  const base = xdg !== undefined && xdg.length > 0 ? path.resolve(xdg) : path.join(os.homedir(), '.cache');
  return path.join(base, 'smoo', 'git-sources');
}

function ensureConsumerSnapshotStore(root: string): string {
  const store = path.join(root, SNAPSHOT_STORE);
  if (lstatSync(path.join(root, '.cowshed', 'build'), { throwIfNoEntry: false })?.isSymbolicLink() !== true) {
    mkdirSync(store, { recursive: true });
    return store;
  }
  const state = lstatSync(store, { throwIfNoEntry: false });
  if (state?.isSymbolicLink() === true) return store;
  if (state === undefined) mkdirSync(store, { recursive: true });
  throw new Error(
    `${store} is not on this checkout's build volume: declare "${SNAPSHOT_STORE}" in .cowshed.toml [build] state and run \`cowshed exec <workspace> -- true\` so its refresh links it`,
  );
}

function withDirectoryLock<T>(lockDir: string, action: () => T): T {
  mkdirSync(path.dirname(lockDir), { recursive: true });
  const pidFile = path.join(lockDir, 'pid');
  const waitCell = new Int32Array(new SharedArrayBuffer(4));
  for (;;) {
    try {
      mkdirSync(lockDir);
      writeFileSync(pidFile, `${process.pid}\n`);
      break;
    } catch (error) {
      if (!(error instanceof Error && 'code' in error && error.code === 'EEXIST')) throw error;
      try {
        const holder = Number.parseInt(readFileSync(pidFile, 'utf8').trim(), 10);
        if (Number.isInteger(holder) && holder > 0) {
          try {
            process.kill(holder, 0);
          } catch (killError) {
            if (killError instanceof Error && 'code' in killError && killError.code === 'ESRCH') {
              rmSync(lockDir, { recursive: true, force: true });
              continue;
            }
          }
        }
      } catch {
        // Holder is still writing pid or already releasing; wait briefly and retry.
      }
      Atomics.wait(waitCell, 0, 0, 50);
    }
  }
  try {
    return action();
  } finally {
    rmSync(lockDir, { recursive: true, force: true });
  }
}

function verifyGitSourceCensusItem(directory: string, itemVal: JsonValue): boolean {
  const item = jsonObjectFields(itemVal);
  if (item === undefined) return false;
  const rel = jsonStringValue(jsonField(item, 'path'));
  const entryType = jsonStringValue(jsonField(item, 'type'));
  if (rel === undefined || !containsPath(directory, path.join(directory, rel))) return false;
  const full = path.join(directory, rel);
  const st = lstatSync(full, { throwIfNoEntry: false });
  if (st === undefined) return false;
  if (entryType === 'symlink') {
    const linkText = jsonStringValue(jsonField(item, 'linkText'));
    return linkText !== undefined && st.isSymbolicLink() && readlinkSync(full) === linkText;
  }
  if (entryType === 'file') {
    const expectedSha = jsonStringValue(jsonField(item, 'sha256'));
    return expectedSha !== undefined && st.isFile() && sha256HexOf(readFileSync(full)) === expectedSha;
  }
  return false;
}

function verifyGitSourceSlice(directory: string, expectedId: string): boolean {
  try {
    const raw = jsonObjectFields(
      parseJsonDocument(readFileSync(path.join(directory, GIT_SOURCE_RECEIPT), 'utf8'), false),
    );
    if (raw === undefined) return false;
    if (jsonNumberValue(jsonField(raw, 'version')) !== 1) return false;
    if (jsonStringValue(jsonField(raw, 'id')) !== expectedId) return false;
    const census = jsonArrayItems(jsonField(raw, 'census'));
    if (census === undefined) return false;
    for (const item of census) {
      if (!verifyGitSourceCensusItem(directory, item)) return false;
    }
    return true;
  } catch {
    return false;
  }
}

function copyTreeCloned(from: string, to: string): void {
  mkdirSync(to, { recursive: true });
  for (const entry of readdirSync(from, { withFileTypes: true })) {
    const src = path.join(from, entry.name);
    const dst = path.join(to, entry.name);
    if (entry.isDirectory()) copyTreeCloned(src, dst);
    else if (entry.isSymbolicLink()) symlinkSync(readlinkSync(src), dst);
    else if (entry.isFile()) {
      copyFileSync(src, dst, constants.COPYFILE_FICLONE);
      chmodSync(dst, (lstatSync(src).mode & 0o111) !== 0 ? 0o555 : 0o444);
    }
  }
}

function hasExecutableOnPath(binary: string): boolean {
  for (const dir of (process.env.PATH ?? '').split(path.delimiter)) {
    if (dir.length === 0) continue;
    const candidate = path.join(dir, binary);
    try {
      if (statSync(candidate).isFile()) return true;
    } catch {
      // keep scanning PATH
    }
  }
  return false;
}

function runChecked(
  command: string,
  args: readonly string[],
  cwd: string,
  env: NodeJS.ProcessEnv,
  what: string,
): string {
  const result = spawnSync(command, args, {
    cwd,
    env,
    encoding: 'utf8',
    maxBuffer: 256 * 1024 * 1024,
    timeout: 900_000,
  });
  if (result.error !== undefined || result.status !== 0) {
    const detail = [result.error?.message, result.stderr?.trim(), result.stdout?.trim()].filter(Boolean).join('\n');
    throw new Error(`smoo.gitSources failed while ${what} (${command} ${args.join(' ')} in ${cwd}):\n${detail}`);
  }
  return result.stdout;
}

function providerBuildEnvironment(
  consumerRoot: string,
  cacheRoot: string,
  worktree: string,
  key: string,
  rev: string,
): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = {
    ...process.env,
    GIT_TERMINAL_PROMPT: '0',
    GITHUB_ACTIONS: 'true',
    SMOO_SKIP_GIT_SOURCES: '1',
    NX_DAEMON: 'false',
    NX_BASE: rev,
    NX_WORKSPACE_ROOT_PATH: worktree,
    NX_CACHE_DIRECTORY: path.join(cacheRoot, 'nx-cache', key, 'cache'),
    NX_WORKSPACE_DATA_DIRECTORY: path.join(cacheRoot, 'nx-cache', key, 'workspace-data'),
    TTSC_CACHE_DIR: path.join(cacheRoot, 'ttsc-plugins', key),
    TTSC_GO_CACHE_DIR: process.env.TTSC_GO_CACHE_DIR || path.join(os.homedir(), '.cache', 'ttsc', 'go-build'),
    CGO_ENABLED: process.env.CGO_ENABLED || '0',
    GOFLAGS: process.env.GOFLAGS || '-trimpath',
  };
  delete env.GOROOT;
  delete env.NX_SOCKET_DIR;
  delete env.GIT_DIR;
  delete env.GIT_WORK_TREE;
  delete env.GIT_INDEX_FILE;
  for (const envKey of Object.keys(env)) {
    if (envKey.startsWith('DEVENV_') || envKey.startsWith('DIRENV_') || envKey.startsWith('COWSHED_')) {
      delete env[envKey];
    }
  }
  const consumerResolved = path.resolve(consumerRoot);
  const filteredPath = (env.PATH ?? '')
    .split(path.delimiter)
    .filter((entry) => entry.length > 0 && !containsPath(consumerResolved, path.resolve(entry)));
  env.PATH = [path.join(worktree, 'node_modules', '.bin'), ...filteredPath].join(path.delimiter);
  // The compiler is the provider's own (providerCompiler), named once its checkout is installed; a consumer's shell
  // exports its own, which compiles the provider's ttsc plugin hosts against the wrong source.
  delete env.TTSC_TSGO_BINARY;
  delete env.TTSC_TSGO_SOURCE;
  delete env.SMOO_TYPECHECK_TSC;
  mkdirSync(String(env.NX_CACHE_DIRECTORY), { recursive: true });
  mkdirSync(String(env.NX_WORKSPACE_DATA_DIRECTORY), { recursive: true });
  mkdirSync(String(env.TTSC_CACHE_DIR), { recursive: true });
  mkdirSync(String(env.TTSC_GO_CACHE_DIR), { recursive: true });
  return env;
}

/** The compiler variables a provider build runs with, and the PATH that puts its compiler first. */
interface ProviderCompiler {
  readonly TTSC_TSGO_BINARY?: string;
  readonly TTSC_TSGO_SOURCE?: string;
  readonly SMOO_TYPECHECK_TSC?: string;
  readonly PATH?: string;
}

/**
 * The provider's own pinned compiler: the native TypeScript compiler and Go module source its devenv realises as
 * `outputs.compilerEnv`, or, for a provider whose shell pins none, the native compiler its lockfile installed. A
 * linked slice holds the bytes the provider's own shell builds, so the consumer's compiler never takes part.
 */
function providerCompiler(worktree: string, env: NodeJS.ProcessEnv, label: string): ProviderCompiler {
  const shellDir = path.join(worktree, 'tooling', 'direnv');
  if (!existsSync(path.join(shellDir, 'devenv.smoo.nix'))) {
    const nativeTsc = path.join(worktree, 'node_modules', '@typescript', 'native', 'bin', 'tsc');
    return existsSync(nativeTsc) ? { TTSC_TSGO_BINARY: nativeTsc } : {};
  }
  const what = `realising the compiler ${label} pins`;
  const built = asJsonObject(JSON.parse(runChecked('devenv', ['build', 'outputs.compilerEnv'], shellDir, env, what)));
  const envFile = built?.['outputs.compilerEnv'] ?? built?.compilerEnv;
  if (typeof envFile !== 'string')
    throw new Error(`smoo.gitSources: devenv build outputs.compilerEnv named no file while ${what}`);
  const declared = asJsonObject(JSON.parse(readFileSync(envFile, 'utf8')));
  const binary = declared?.TTSC_TSGO_BINARY;
  const source = declared?.TTSC_TSGO_SOURCE;
  const typecheck = declared?.SMOO_TYPECHECK_TSC;
  if (typeof binary !== 'string' || typeof source !== 'string' || typeof typecheck !== 'string') {
    throw new Error(
      `smoo.gitSources: ${envFile} names no TTSC_TSGO_BINARY, TTSC_TSGO_SOURCE and SMOO_TYPECHECK_TSC while ${what}`,
    );
  }
  return {
    TTSC_TSGO_BINARY: binary,
    TTSC_TSGO_SOURCE: source,
    SMOO_TYPECHECK_TSC: typecheck,
    PATH: [path.dirname(binary), env.PATH ?? ''].join(path.delimiter),
  };
}

function resolveConsumerBunCache(root: string): string | null {
  const result = spawnSync('bun', ['pm', 'cache'], { cwd: root, encoding: 'utf8', timeout: 30_000 });
  if (result.error !== undefined || result.status !== 0) return null;
  return realpathOrNull(result.stdout.trim());
}

function collectTsconfigExtends(
  extVal: JsonValue | undefined,
  baseDir: string,
  visit: (candidate: string) => void,
): void {
  if (extVal === undefined) return;
  const items: readonly JsonValue[] = extVal.kind === 'arr' ? extVal.items : [extVal];
  for (const entry of items) {
    const spec = jsonStringValue(entry);
    if (spec !== undefined && (spec.startsWith('./') || spec.startsWith('../'))) {
      const resolved = path.resolve(baseDir, spec);
      visit(path.extname(resolved) === '.json' ? resolved : `${resolved}.json`);
    }
  }
}

function collectTsconfigReferences(
  refsVal: JsonValue | undefined,
  baseDir: string,
  visit: (candidate: string) => void,
): void {
  const refs = jsonArrayItems(refsVal);
  if (refs === undefined) return;
  for (const ref of refs) {
    const refPath = jsonStringValue(jsonField(jsonObjectFields(ref), 'path'));
    if (refPath !== undefined && (refPath.startsWith('./') || refPath.startsWith('../'))) {
      const resolved = path.resolve(baseDir, refPath);
      visit(
        lstatSync(resolved, { throwIfNoEntry: false })?.isDirectory() ? path.join(resolved, 'tsconfig.json') : resolved,
      );
    }
  }
}

function collectTsconfigFiles(configFile: string, worktree: string): string[] {
  if (!existsSync(configFile)) return [];
  const seen = new Set<string>();
  const collected: string[] = [];
  const visit = (file: string): void => {
    if (!containsPath(worktree, file) || seen.has(file) || !existsSync(file)) return;
    seen.add(file);
    collected.push(file);
    let parsed: JsonObjectMap | undefined;
    try {
      parsed = jsonObjectFields(parseJsonDocument(readFileSync(file, 'utf8'), true));
    } catch {
      return;
    }
    if (parsed === undefined) return;
    const baseDir = path.dirname(file);
    collectTsconfigExtends(jsonField(parsed, 'extends'), baseDir, visit);
    collectTsconfigReferences(jsonField(parsed, 'references'), baseDir, visit);
  };
  visit(configFile);
  return collected;
}

interface ManifestFilesSummary {
  readonly hasFilesList: boolean;
  readonly allStrings: boolean;
  readonly patterns: readonly string[];
  readonly publishesDist: boolean;
}

interface WorkspacePackageSummary {
  readonly dir: string;
  readonly manifestName: string | undefined;
  readonly pkgName: string;
  readonly project: string;
  readonly hasCargoThreadFfi: boolean;
  readonly files: ManifestFilesSummary;
  readonly exportTargets: readonly PackageExportTarget[];
  readonly hasBuildScript: boolean;
}

function summarizeManifestFiles(filesVal: JsonValue | undefined): ManifestFilesSummary {
  const items = jsonArrayItems(filesVal);
  if (items === undefined || items.length === 0) {
    return { hasFilesList: false, allStrings: true, patterns: [], publishesDist: false };
  }
  const patterns: string[] = [];
  let allStrings = true;
  let publishesDist = false;
  for (const item of items) {
    const entry = jsonStringValue(item);
    if (entry === undefined) {
      allStrings = false;
      continue;
    }
    patterns.push(entry);
    if (entry === 'dist' || entry.startsWith('dist/')) {
      publishesDist = true;
    }
  }
  return { hasFilesList: true, allStrings, patterns, publishesDist };
}

function readWorkspacePackageSummary(pkgDir: string): WorkspacePackageSummary {
  const manifestText = readFileSync(path.join(pkgDir, 'package.json'), 'utf8');
  const pkgObj = jsonObjectFields(parseJsonDocument(manifestText, false));
  const manifestName = jsonStringValue(jsonField(pkgObj, 'name'));
  const pkgName = manifestName ?? pkgDir;
  const nxObj = jsonObjectFields(jsonField(pkgObj, 'nx'));
  const nxName = jsonStringValue(jsonField(nxObj, 'name'));
  const project = nxName !== undefined && nxName.length > 0 ? nxName : pkgName;
  const nxTargets = jsonObjectFields(jsonField(nxObj, 'targets'));
  const hasCargoThreadFfi = jsonField(nxTargets, 'cargo-thread-ffi') !== undefined;
  const files = summarizeManifestFiles(jsonField(pkgObj, 'files'));
  const manifest: RawJsonValue = JSON.parse(manifestText);
  const exportTargets = collectExportTargets(asJsonObject(manifest)?.exports);
  const scripts = jsonObjectFields(jsonField(pkgObj, 'scripts'));
  const hasBuildScript = jsonStringValue(jsonField(scripts, 'build')) !== undefined;
  return {
    dir: pkgDir,
    manifestName,
    pkgName,
    project,
    hasCargoThreadFfi,
    files,
    exportTargets,
    hasBuildScript,
  };
}

function enqueueLinkedWorkspacePackages(
  currentDir: string,
  canonicalWorktree: string,
  visited: Set<string>,
  queue: string[],
): void {
  for (const linkRel of packageLinks(currentDir, 'node_modules')) {
    const target = realpathOrNull(path.join(currentDir, linkRel));
    if (target === null || visited.has(target) || !containsPath(canonicalWorktree, target)) continue;
    const relToRoot = path.relative(canonicalWorktree, target);
    if (!relToRoot.startsWith(`node_modules${path.sep}`) && existsSync(path.join(target, 'package.json'))) {
      queue.push(target);
    }
  }
}

type SliceNode =
  { readonly type: 'file'; readonly source: string } | { readonly type: 'symlink'; readonly linkText: string };

interface SliceCollector {
  readonly canonicalWorktree: string;
  readonly bunCache: string | null;
  readonly nodes: Map<string, SliceNode>;
  readonly addedBunStoreEntries: Set<string>;
}

function addSliceFile(collector: SliceCollector, absFile: string): void {
  const rel = path.relative(collector.canonicalWorktree, absFile);
  if (containsPath(collector.canonicalWorktree, absFile) && rel !== '') {
    collector.nodes.set(rel, { type: 'file', source: absFile });
  }
}

function addSliceFiles(collector: SliceCollector, absFiles: readonly string[]): void {
  for (const absFile of absFiles) {
    addSliceFile(collector, absFile);
  }
}

function recordSliceSymlink(
  collector: SliceCollector,
  fullLink: string,
  externalMode: 'keep-raw' | 'skip-external',
): void {
  const rel = path.relative(collector.canonicalWorktree, fullLink);
  const target = realpathOrNull(fullLink);
  if (target !== null && collector.bunCache !== null && containsPath(collector.bunCache, target)) {
    collector.nodes.set(rel, { type: 'symlink', linkText: target });
    return;
  }
  if (target !== null && containsPath(collector.canonicalWorktree, target)) {
    const targetRel = path.relative(collector.canonicalWorktree, target);
    const segs = targetRel.split(path.sep);
    if (segs[0] === 'node_modules' && segs[1] === '.bun' && segs[2] !== undefined) {
      walkBunStoreEntry(collector, path.join(collector.canonicalWorktree, 'node_modules', '.bun', segs[2]));
    }
    collector.nodes.set(rel, {
      type: 'symlink',
      linkText: path.relative(path.dirname(rel), targetRel),
    });
    return;
  }
  if (externalMode === 'keep-raw') {
    collector.nodes.set(rel, { type: 'symlink', linkText: readlinkSync(fullLink) });
  }
}

function walkBunStoreDir(collector: SliceCollector, dir: string): void {
  for (const item of directoryEntries(dir)) {
    const full = path.join(dir, item.name);
    if (item.isSymbolicLink()) {
      recordSliceSymlink(collector, full, 'keep-raw');
    } else if (item.isDirectory()) {
      walkBunStoreDir(collector, full);
    } else if (item.isFile()) {
      addSliceFile(collector, full);
    }
  }
}

function walkBunStoreEntry(collector: SliceCollector, entryRoot: string): void {
  if (collector.addedBunStoreEntries.has(entryRoot) || !existsSync(entryRoot)) return;
  collector.addedBunStoreEntries.add(entryRoot);
  walkBunStoreDir(collector, entryRoot);
}

function walkUnpackedWorkspacePackage(collector: SliceCollector, dir: string): void {
  for (const item of directoryEntries(dir)) {
    if (item.name === 'node_modules' || item.name === '.git' || item.name === 'target') continue;
    const full = path.join(dir, item.name);
    if (item.isDirectory()) walkUnpackedWorkspacePackage(collector, full);
    else if (item.isFile()) addSliceFile(collector, full);
  }
}

function collectPackageNodeModulesLinks(collector: SliceCollector, pkgDir: string): void {
  for (const linkRel of packageLinks(pkgDir, 'node_modules')) {
    recordSliceSymlink(collector, path.join(pkgDir, linkRel), 'skip-external');
  }
}

function sealWorkspacePackageIntoSlice(collector: SliceCollector, summary: WorkspacePackageSummary): void {
  addSliceFile(collector, path.join(summary.dir, 'package.json'));
  if (summary.files.hasFilesList) {
    if (!summary.files.allStrings) {
      throw new SnapshotRefusal(
        `source-linked ${summary.pkgName} at ${summary.dir} has no declared source/output file closure`,
      );
    }
    addSliceFiles(
      collector,
      packedFiles(summary.dir, {
        name: summary.manifestName,
        files: summary.files.patterns,
      }),
    );
  } else {
    walkUnpackedWorkspacePackage(collector, summary.dir);
  }
  const distRecord = path.join(summary.dir, 'dist', BUILD_INPUTS_FILE);
  if (existsSync(distRecord)) addSliceFile(collector, distRecord);
  addSliceFiles(collector, cachedBuildInputRecords(summary.dir));
  addSliceFiles(collector, collectTsconfigFiles(path.join(summary.dir, 'tsconfig.json'), collector.canonicalWorktree));
  assertExportsPublished(
    summary.dir,
    { exportTargets: summary.exportTargets },
    collector.canonicalWorktree,
    collector.nodes,
  );
  collectPackageNodeModulesLinks(collector, summary.dir);
}

function ensureGitSourceRepoSlice(
  consumerRoot: string,
  alias: GitSourceAlias,
  gitSource: GitSourceDeclaration,
  subpaths: readonly string[],
): { readonly id: string; readonly root: string } {
  const platform = `${process.platform}-${process.arch}`;
  const sliceId = sha256HexOf(
    JSON.stringify(['smoo-git-source-v1', alias, gitSource.remote, gitSource.rev, platform, subpaths]),
  );
  const store = ensureConsumerSnapshotStore(consumerRoot);
  const sealed = path.join(store, sliceId);
  if (verifyGitSourceSlice(sealed, sliceId)) {
    return { id: sliceId, root: sealed };
  }
  const anchorStore = path.join(linkAnchor(consumerRoot), SNAPSHOT_STORE, sliceId);
  if (anchorStore !== sealed && verifyGitSourceSlice(anchorStore, sliceId)) {
    const scratch = mkdtempSync(path.join(store, '.import-git-'));
    try {
      const staged = path.join(scratch, sliceId);
      copyTreeCloned(anchorStore, staged);
      if (verifyGitSourceSlice(staged, sliceId)) {
        try {
          renameSync(staged, sealed);
        } catch (error) {
          if (!(error instanceof Error && 'code' in error && (error.code === 'EEXIST' || error.code === 'ENOTEMPTY')))
            throw error;
        }
        return { id: sliceId, root: sealed };
      }
    } finally {
      rmSync(scratch, { recursive: true, force: true });
    }
  }

  const cacheRoot = resolveGitSourcesCacheRoot();
  const repoKey = `${sha256HexOf(gitSource.remote).slice(0, 16)}-${gitSource.rev.slice(0, 12)}`;
  const lockDir = path.join(cacheRoot, 'locks', `${repoKey}.lock`);

  return withDirectoryLock(lockDir, () => {
    if (verifyGitSourceSlice(sealed, sliceId)) {
      return { id: sliceId, root: sealed };
    }
    const worktree = path.join(cacheRoot, 'worktrees', repoKey);
    const env = providerBuildEnvironment(consumerRoot, cacheRoot, worktree, repoKey, gitSource.rev);

    const headCheck = spawnSync('git', ['-C', worktree, 'rev-parse', '--verify', 'HEAD'], {
      encoding: 'utf8',
      env,
      timeout: 15_000,
    });
    if (headCheck.status !== 0 || headCheck.stdout.trim() !== gitSource.rev) {
      rmSync(worktree, { recursive: true, force: true });
      mkdirSync(worktree, { recursive: true });
      runChecked('git', ['init', '--quiet', '--initial-branch=main'], worktree, env, `initializing ${alias} cache`);
      runChecked(
        'git',
        ['fetch', '--quiet', '--depth=1', '--filter=blob:none', '--no-tags', '--', gitSource.remote, gitSource.rev],
        worktree,
        env,
        `fetching ${alias}@${gitSource.rev} from ${gitSource.remote}`,
      );
      runChecked(
        'git',
        ['-c', 'advice.detachedHead=false', 'checkout', '--quiet', '-B', 'main', '--force', gitSource.rev],
        worktree,
        env,
        `checking out ${alias}@${gitSource.rev}`,
      );
      runChecked(
        'git',
        ['update-ref', 'refs/remotes/origin/main', gitSource.rev],
        worktree,
        env,
        `recording origin/main for ${alias}@${gitSource.rev.slice(0, 12)}`,
      );
    }

    const installStamp = path.join(worktree, '.smoo-git-source-installed');
    const expectedInstallStamp = `${gitSource.rev}\n${Bun.version}\n`;
    if (!existsSync(installStamp) || readFileSync(installStamp, 'utf8') !== expectedInstallStamp) {
      const hasLock = existsSync(path.join(worktree, 'bun.lock')) || existsSync(path.join(worktree, 'bun.lockb'));
      runChecked(
        'bun',
        hasLock ? ['install', '--frozen-lockfile'] : ['install'],
        worktree,
        env,
        `installing dependencies in ${alias}@${gitSource.rev.slice(0, 12)}`,
      );
      writeFileSync(installStamp, expectedInstallStamp);
    }
    Object.assign(env, providerCompiler(worktree, env, `${alias}@${gitSource.rev.slice(0, 12)}`));

    // Discover the workspace package closure of the requested subpaths so we build only what is needed.
    const workspacePkgDirs = new Set<string>();
    const pendingWorkspaceDirs: string[] = [];
    for (const subpath of subpaths) {
      const targetDir = path.join(worktree, subpath);
      if (!existsSync(path.join(targetDir, 'package.json'))) {
        throw new Error(`smoo.gitSources.${alias} at ${gitSource.rev} has no package.json at ${subpath}`);
      }
      if (!subpath.startsWith('node_modules/')) {
        pendingWorkspaceDirs.push(realpathSync(targetDir));
      }
    }
    const canonicalWorktree = realpathSync(worktree);
    while (pendingWorkspaceDirs.length > 0) {
      const current = pendingWorkspaceDirs.pop();
      if (current === undefined || workspacePkgDirs.has(current)) continue;
      workspacePkgDirs.add(current);
      enqueueLinkedWorkspacePackages(current, canonicalWorktree, workspacePkgDirs, pendingWorkspaceDirs);
    }

    const packageSummaries: WorkspacePackageSummary[] = [];
    const nxProjectsToBuild = new Set<string>();
    const extraNxTargets = new Set<string>();
    const scriptBuildDirs: string[] = [];
    const isNxProvider = existsSync(path.join(worktree, 'nx.json'));
    const testRuntimeOnly = process.env.SMOO_TEST_RUNTIME_ONLY === 'true';

    for (const pkgDir of workspacePkgDirs) {
      const summary = readWorkspacePackageSummary(pkgDir);
      packageSummaries.push(summary);
      const needsBuild =
        (summary.files.publishesDist && !existsSync(path.join(pkgDir, 'dist'))) ||
        staleBuilds(summary.pkgName, pkgDir).length > 0;
      if (needsBuild) {
        if (isNxProvider) {
          nxProjectsToBuild.add(summary.project);
        } else if (summary.hasBuildScript) {
          scriptBuildDirs.push(pkgDir);
        }
      }
      if (
        isNxProvider &&
        summary.hasCargoThreadFfi &&
        !testRuntimeOnly &&
        hasExecutableOnPath('cargo') &&
        !existsSync(path.join(worktree, '.cache', 'lmao-thread-ffi'))
      ) {
        extraNxTargets.add(`${summary.project}:cargo-thread-ffi`);
      }
    }

    if (
      (nxProjectsToBuild.size > 0 || extraNxTargets.size > 0) &&
      existsSync(path.join(worktree, 'Cargo.lock')) &&
      !testRuntimeOnly &&
      hasExecutableOnPath('cargo')
    ) {
      const cargoStamp = path.join(worktree, '.smoo-git-source-cargo-fetched');
      if (!existsSync(cargoStamp) || readFileSync(cargoStamp, 'utf8').trim() !== gitSource.rev) {
        if (existsSync(path.join(worktree, 'tooling', 'direnv', 'setup-environment.ts'))) {
          runChecked(
            'bun',
            ['tooling/direnv/setup-environment.ts', '--cargo'],
            worktree,
            env,
            `fetching Cargo crates in ${alias}`,
          );
        } else {
          runChecked('cargo', ['fetch', '--locked'], worktree, env, `fetching Cargo crates in ${alias}`);
        }
        writeFileSync(cargoStamp, `${gitSource.rev}\n`);
      }
    }

    const hasFullTtscEnv =
      Boolean(env.TTSC_TSGO_SOURCE && existsSync(env.TTSC_TSGO_SOURCE)) && hasExecutableOnPath('go');

    if (nxProjectsToBuild.size > 0) {
      if (!hasFullTtscEnv && testRuntimeOnly) {
        // Compilerless test-runtime-only verification leg (e.g. macOS cross-test runner):
        // emit TypeScript packages directly with installed @typescript/native/bin/tsc (no Go/Rust/scriptc).
        const nativeTsc = path.join(worktree, 'node_modules', '@typescript', 'native', 'bin', 'tsc');
        if (!existsSync(nativeTsc)) {
          throw new Error(`smoo.gitSources.${alias}: missing ${nativeTsc} on test-runtime-only leg`);
        }
        const emitted = new Set<string>();
        const emitPkg = (pkgDir: string) => {
          if (emitted.has(pkgDir)) return;
          emitted.add(pkgDir);
          for (const linkRel of packageLinks(pkgDir, 'node_modules')) {
            const depTarget = realpathOrNull(path.join(pkgDir, linkRel));
            if (depTarget !== null && workspacePkgDirs.has(depTarget)) emitPkg(depTarget);
          }
          const tsconfigLib = path.join(pkgDir, 'tsconfig.lib.json');
          if (existsSync(tsconfigLib) && !existsSync(path.join(pkgDir, 'dist', 'index.js'))) {
            runChecked(
              nativeTsc,
              [
                '-p',
                tsconfigLib,
                '--noEmit',
                'false',
                '--declaration',
                'true',
                '--emitDeclarationOnly',
                'false',
                '--incremental',
                'false',
              ],
              pkgDir,
              env,
              `emitting TypeScript dist for ${path.relative(worktree, pkgDir)} in ${alias}`,
            );
          }
        };
        for (const pkgDir of workspacePkgDirs) emitPkg(pkgDir);
      } else {
        const enterShellScript = path.join(worktree, 'tooling', 'direnv', 'enter-shell.ts');
        if (
          existsSync(enterShellScript) &&
          !existsSync(path.join(worktree, 'packages', '4-devtools', 'nx-plugin', 'dist', 'index.js'))
        ) {
          runChecked(
            'bun',
            [enterShellScript],
            worktree,
            { ...env, DEVENV_ROOT: path.join(worktree, 'tooling', 'direnv') },
            `bootstrapping workspace Nx plugin in ${alias}@${gitSource.rev.slice(0, 12)}`,
          );
        }
        const projectsArg = [...nxProjectsToBuild].sort().join(',');
        runChecked(
          'bun',
          ['nx', 'run-many', '-t', 'build', '-p', projectsArg, '--outputStyle=static'],
          worktree,
          env,
          `building provider packages (${projectsArg}) in ${alias}@${gitSource.rev.slice(0, 12)}`,
        );
      }
    }
    if (hasFullTtscEnv) {
      for (const target of [...extraNxTargets].sort()) {
        runChecked(
          'bun',
          ['nx', 'run', target, '--outputStyle=static'],
          worktree,
          env,
          `building ${target} in ${alias}`,
        );
      }
    }
    for (const pkgDir of scriptBuildDirs) {
      runChecked('bun', ['run', 'build'], pkgDir, env, `building ${path.relative(worktree, pkgDir)} in ${alias}`);
    }

    // Seal the slice into consumer .cache/linked-snapshots/<sliceId>
    const collector: SliceCollector = {
      canonicalWorktree,
      bunCache: resolveConsumerBunCache(consumerRoot),
      nodes: new Map<string, SliceNode>(),
      addedBunStoreEntries: new Set<string>(),
    };

    addSliceFile(collector, path.join(canonicalWorktree, 'package.json'));

    for (const subpath of subpaths) {
      const normalized = subpath.split('/').join(path.sep);
      const segs = normalized.split(path.sep);
      if (segs[0] === 'node_modules' && segs[1] === '.bun' && segs[2] !== undefined) {
        walkBunStoreEntry(collector, path.join(canonicalWorktree, 'node_modules', '.bun', segs[2]));
      }
    }

    for (const summary of packageSummaries) {
      sealWorkspacePackageIntoSlice(collector, summary);
    }

    const ffiDir = path.join(canonicalWorktree, '.cache', 'lmao-thread-ffi');
    if (existsSync(ffiDir)) {
      for (const entry of directoryEntries(ffiDir)) {
        const full = path.join(ffiDir, entry.name);
        if (entry.isFile()) addSliceFile(collector, full);
      }
    }

    const incoming = mkdtempSync(path.join(store, '.incoming-git-'));
    try {
      const census: GitSourceSliceCensusEntry[] = [];
      for (const [rel, node] of [...collector.nodes.entries()].sort(([a], [b]) => a.localeCompare(b))) {
        const dst = path.join(incoming, rel);
        mkdirSync(path.dirname(dst), { recursive: true });
        if (node.type === 'symlink') {
          symlinkSync(node.linkText, dst);
          census.push({ path: rel, type: 'symlink', linkText: node.linkText });
        } else {
          copyFileSync(node.source, dst, constants.COPYFILE_FICLONE);
          const executable = (lstatSync(node.source).mode & 0o111) !== 0;
          chmodSync(dst, executable ? 0o555 : 0o444);
          census.push({ path: rel, type: 'file', executable, sha256: sha256HexOf(readFileSync(dst)) });
        }
      }
      const receipt: GitSourceSliceReceipt = {
        version: 1,
        id: sliceId,
        alias,
        remote: gitSource.remote,
        rev: gitSource.rev,
        platform,
        subpaths,
        census,
      };
      writeFileSync(path.join(incoming, GIT_SOURCE_RECEIPT), `${JSON.stringify(receipt)}\n`, { mode: 0o444 });
      try {
        renameSync(incoming, sealed);
      } catch (error) {
        if (!(error instanceof Error && 'code' in error && (error.code === 'EEXIST' || error.code === 'ENOTEMPTY')))
          throw error;
        if (!verifyGitSourceSlice(sealed, sliceId)) {
          throw new Error(`${sealed} exists and failed git-source slice verification for ${sliceId}`);
        }
      }
      return { id: sliceId, root: sealed };
    } finally {
      rmSync(incoming, { recursive: true, force: true });
    }
  });
}

/**
 * Reconciles `smoo.developerLinks` and `smoo.gitSources` for `root`.
 */
export async function linkGitSources(root: string, options?: LinkGitSourcesOptions): Promise<void> {
  applyDeclaredLinks(root, await planDeclaredLinks(root, options));
}

/**
 * The root package's `postinstall`, `bun tooling/direnv/developer-links.ts`.
 * Bun runs it in the root it installed, so that root is the working
 * directory. Without `smoo.gitSources`, a CI runner links nothing.
 */
if (
  import.meta.main &&
  process.env.SMOO_SKIP_GIT_SOURCES !== '1' &&
  (process.env.GITHUB_ACTIONS !== 'true' || hasDeclaredGitSources(process.cwd()))
) {
  await linkGitSources(process.cwd());
}

/** Where `at` physically resolves, or null when nothing is there. */
function realpathOrNull(at: string): string | null {
  try {
    return realpathSync(at);
  } catch (error) {
    if (error instanceof Error && 'code' in error && (error.code === 'ENOENT' || error.code === 'ENOTDIR')) return null;
    throw error;
  }
}
