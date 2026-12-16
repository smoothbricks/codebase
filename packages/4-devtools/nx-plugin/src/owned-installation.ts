/**
 * A fixture's own copy of a workspace's Nx installation, kept between runs, and the check that nothing wrote into it.
 *
 * The graph witness binds node stamps (ctime included) of every file in the closure of Nx, this plugin and
 * TypeScript (README "Ancestor directories bind..."). Linked from a workspace, that closure is the host's: on CI
 * its files are hardlinks in the shared Bun store, and any other task that installs, restores or cleans changes their
 * link count, so their ctime, so a fixture's installation identity, between two calls of one test. Where this plugin
 * is a developer link, the closure is also a live checkout that its own author edits and rebuilds while a consumer's
 * test reads it. A fixture must not take an input it does not own.
 *
 * So the closure is copied, exactly as the witness's own census resolves it from the workspace that names it: each
 * package once, as the nodes the census holds of it (what it publishes, never its tools' state beside it), each
 * dependency edge relinked beside
 * its copy as Bun's isolated layout does, the top-level packages' bins in `.bin`. Every copy is a new inode, cloned
 * where the volume allows and written otherwise, so no link count is shared with anything outside its owner.
 *
 * The copy is kept between runs, in checkout-owned build/test state outside `node_modules` (`.cache`), because making
 * it is most of what a test file costs: about 21,000 files, which clonefile cannot share across the volume between
 * Bun's global store and any directory a cowshed job may write (specs/cowshed/03_caches.md "Clone-materializing
 * caches"). Keeping it outside `node_modules` keeps test cache churn out of the Node module resolver search chain.
 * It is trusted only as its census proves it: on first use in a run, the census of the host closure and the proven
 * census of the copy are compared package by package, by what each holds (resolution edges, node types and modes, file
 * bytes), and a package whose copy no longer holds what the host's holds is copied again. Both censuses take the hashes
 * of files whose stamps have not moved from the ones recorded beside the copy, so a run that changes nothing reads no
 * file bytes.
 *
 * The copy still lies beneath `censusRoot` (`.cache/smoothbricks-nx-plugin/owned-installations`), so Node's ancestor
 * lookup from the copy still reaches `censusRoot`'s top-level `node_modules`: a census of the copy that resolves any
 * package outside the copy proves nothing about it, and the copy is made again, whole, in a directory of its own
 * (`installation-<uuid>`, named in the record beside it). A package in the copy that requires a dependency it does not
 * declare still reaches the host's top-level `node_modules` the same way; the census binds declared edges only.
 *
 * The test files of one process share one take of a copy, and processes share the copy itself: an exclusive lock
 * beside it admits one take at a time, and each taker records the copy it holds there. A copy that another live
 * process holds is never changed in place: one that no longer holds what the host closure holds is made again, whole,
 * in a new directory, and the old one is removed once nothing alive holds it. Retiring a file's use fails, naming the
 * changed nodes, if any fixture wrote into the copy since this process took it.
 */
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { constants, rmSync } from 'node:fs';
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
  symlink,
  writeFile,
} from 'node:fs/promises';
import { basename, dirname, join, relative, resolve } from 'node:path';
import { expandOutputs } from 'nx/src/native';
import { readModulePackageJson } from 'nx/src/utils/package-json';
import typia from 'typia';
import {
  type GraphInstallationCensus,
  graphInstallationCensus,
  installationIdentityOf,
  provenInstallationCensus,
  stampMode,
} from './ensure-built-witness.js';

/** The configuration the census resolves: Nx, this plugin and TypeScript. */
const CENSUS_NX_JSON = { plugins: ['@smoothbricks/nx-plugin'] };

/**
 * Where a workspace keeps its test files' copies: checkout-owned test state outside the `node_modules` resolver search
 * chain (`.cache/smoothbricks-nx-plugin/owned-installations`). It ignores itself with a `.gitignore` of `*`, so git
 * never tracks it and Nx's file walk never hashes it, while Node's ancestor lookup from the copy still reaches
 * `censusRoot`'s top-level `node_modules` for undeclared dependencies and escape detection ({@link copyCensus}).
 */
const KEPT = join('.cache', 'smoothbricks-nx-plugin', 'owned-installations');

/**
 * What is recorded beside a kept copy: where it is, the host closure's last census and the copy's last proven census.
 * Only a hash source for the next censuses; never a proof that the copy is current.
 */
interface KeptCensuses {
  readonly version: 2;
  /** The directory, beside this record, that holds the copy. */
  readonly installation: string;
  readonly host: GraphInstallationCensus;
  readonly copy: GraphInstallationCensus;
}

/** An installation kept under `root`, and its proven census when this run took it. */
interface OwnedInstallation {
  readonly root: string;
  readonly census: GraphInstallationCensus;
}

/** Each package root of the closure, where the copy keeps it, and the bins its manifest declares. */
interface Placement {
  /** `node_modules/.store/<index>/node_modules`, numbered in resolution order: also where its dependencies link. */
  readonly store: string;
  /** `<store>/<name>`: the same for host and copy. */
  readonly place: string;
  readonly bin: string | Record<string, string> | undefined;
}

/** What a census says the closure holds, named by place in the copy: its resolution edges, and each package's nodes. */
interface Holdings {
  readonly edges: string;
  readonly packages: ReadonlyMap<string, string>;
}

/** The proven installation census resolved from `root`, taking unmoved files' hashes from `previous`. */
function provenCensus(
  root: string,
  previous: GraphInstallationCensus | undefined,
  onUnproved: (detail: string) => void,
): GraphInstallationCensus | null {
  return provenInstallationCensus(
    root,
    CENSUS_NX_JSON,
    readModulePackageJson,
    expandOutputs,
    null,
    onUnproved,
    previous,
  );
}

/**
 * The proven census of the copy under `root`, or `null`, with `onUnproved` told why, for one that is unproved or
 * that resolves a package outside the copy. The copy lies beneath `censusRoot` (`.cache/smoothbricks-nx-plugin/...`),
 * so Node's ancestor lookup from the copy reaches the host's top-level `node_modules`: a copy that is missing, or lacks
 * a link, would otherwise be proved by a census of host packages.
 * Node also keeps every resolution for the life of the process, so once a census has resolved a host package from a
 * copy's directory, no copy made there again can be proved in that process: a copy made whole goes to a new directory.
 */
function copyCensus(
  root: string,
  previous: GraphInstallationCensus | undefined,
  onUnproved: (detail: string) => void,
): GraphInstallationCensus | null {
  const census = provenCensus(root, previous, onUnproved);
  const escaped = census?.resolutions.find(([, , manifest]) => manifest !== null && !manifest.startsWith(`${root}/`));
  if (escaped === undefined) return census;
  const [from, name, manifest] = escaped;
  onUnproved(`it resolves ${name} from ${from} to ${manifest}, outside the copy`);
  return null;
}

/** Where the copy keeps each package root the census of `censusRoot` resolves. */
async function placements({ resolutions }: GraphInstallationCensus): Promise<Map<string, Placement>> {
  const placed = new Map<string, Placement>();
  for (const [, , manifest] of resolutions) {
    if (manifest === null || placed.has(dirname(manifest))) continue;
    const { name, bin } = typia.json.assertParse<{ name: string; bin?: string | Record<string, string> }>(
      await readFile(manifest, 'utf8'),
    );
    const store = join('node_modules', '.store', String(placed.size), 'node_modules');
    placed.set(dirname(manifest), { store, place: join(store, name), bin });
  }
  return placed;
}

/**
 * What `census` holds, read from `root` with each package root in `places` named by its place in the copy. A node
 * outside every package root keeps its path, in the place `''` with the root's own edges.
 */
function holdings(census: GraphInstallationCensus, root: string, places: ReadonlyMap<string, string>): Holdings {
  const named = (path: string): readonly [string, string] => {
    for (let at = path; ; at = dirname(at)) {
      const place = at === root ? '' : places.get(at);
      if (place !== undefined) return [place, relative(at, path)];
      if (dirname(at) === at) return ['', path];
    }
  };
  const packages = new Map<string, unknown[]>();
  const hold = (path: string, value: string) => {
    const [place, inner] = named(path);
    const held = packages.get(place);
    if (held === undefined) packages.set(place, [[inner, value]]);
    else held.push([inner, value]);
  };
  for (const { path, stamp } of census.nodes) hold(path, stampMode(stamp));
  for (const { path, sha256 } of census.files) hold(path, sha256);
  return {
    edges: JSON.stringify(
      census.resolutions.map(([from, name, manifest]) => [
        named(from),
        name,
        manifest === null ? null : named(manifest),
      ]),
    ),
    packages: new Map([...packages].map(([place, held]) => [place, JSON.stringify(held)])),
  };
}

/**
 * Each package of `packages` (the first eight) with the first entry in which what the copy holds is not what the host
 * closure holds: a path within the package and its mode or SHA-256, on each side.
 */
function differences(packages: readonly (readonly [string, Placement])[], host: Holdings, copy: Holdings): string {
  const entries = (held: string | undefined) => typia.json.assertParse<[string, string][]>(held ?? '[]');
  const entry = (held: [string, string] | undefined) =>
    held === undefined ? 'nothing' : `${held[0] || '.'} ${held[1]}`;
  const named = packages.slice(0, 8).map(([source, { place }]) => {
    const wanted = entries(host.packages.get(place));
    const found = entries(copy.packages.get(place));
    let at = 0;
    while (at < Math.max(wanted.length, found.length) && entry(wanted[at]) === entry(found[at])) at += 1;
    return `${source} (host: ${entry(wanted[at])}; copy: ${entry(found[at])})`;
  });
  return `${named.join(', ')}${packages.length > 8 ? ` and ${packages.length - 8} more` : ''}`;
}

async function readKept(path: string): Promise<KeptCensuses | null> {
  try {
    return typia.json.isParse<KeptCensuses>(await readFile(path, 'utf8'));
  } catch (error) {
    if (error instanceof SyntaxError || (error instanceof Error && 'code' in error && error.code === 'ENOENT')) {
      return null;
    }
    throw error;
  }
}

async function writeKept(path: string, kept: KeptCensuses): Promise<void> {
  const temporary = `${path}.${randomUUID()}`;
  try {
    await writeFile(temporary, JSON.stringify(kept), { flag: 'wx', mode: 0o600 });
    await rename(temporary, path);
  } finally {
    await rm(temporary, { force: true });
  }
}

/** The file, beside a kept copy's record, whose exclusive flock admits one take of the copy at a time. */
const LOCK = 'lock';

/** The directory, beside a kept copy's record, where each process that took a copy names it, in a file named by pid. */
const HOLDERS = 'holders';

/**
 * Takes the exclusive flock(2) of the file named by its argument and keeps it while its stdin is open: the kernel
 * lets go of it however its holder ends, so a take killed mid-copy never strands the next one. Node has no flock;
 * `@smoothbricks/cargo-retain` holds Cargo's locks with a perl child the same way.
 */
const LOCK_HOLDER = [
  'use strict; use Fcntl qw(:flock O_RDWR O_CREAT); $| = 1;',
  'sysopen(my $fh, $ARGV[0], O_RDWR | O_CREAT, 0600) or die "open $ARGV[0]: $!\\n";',
  'flock($fh, LOCK_EX) or die "flock $ARGV[0]: $!\\n";',
  'print "held\\n"; my $end = <STDIN>;',
].join('\n');

/** Hold the exclusive lock of `path` until the returned release has run, waiting for whoever holds it now. */
async function holdLock(path: string): Promise<() => Promise<void>> {
  const child = spawn('perl', ['-e', LOCK_HOLDER, path], { stdio: ['pipe', 'pipe', 'pipe'] });
  let stdout = '';
  let stderr = '';
  // The library compiles against ES2022, which has no Promise.withResolvers.
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a flock wait whose length is the current holder's take of the kept copy; the kernel releases the lock however that holder ends, and the operator's interrupt or the enclosing runner's bound ends a hung one
  const held = new Promise<'held'>((hold) => {
    child.stdout.setEncoding('utf8').on('data', (text: string) => {
      stdout += text;
      if (stdout.includes('held\n')) hold('held');
    });
  });
  child.stderr.setEncoding('utf8').on('data', (text: string) => {
    stderr += text;
  });
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: perl ends on its stdin's EOF, which release() sends, or on its lock wait's end above; it waits on no other process but the lock's holder
  const ended = new Promise<string>((end) => {
    child.once('error', (error) => end(`perl could not start: ${error.message}`));
    child.once('close', (code, signal) => end(`perl exited with ${code ?? signal}: ${stderr.trim()}`));
  });
  const first = await Promise.race([held, ended]);
  if (first !== 'held') throw new Error(`the lock ${path} cannot be held: ${first}`);
  return async () => {
    child.stdin.end();
    await ended;
  };
}

/** Whether `pid` names a live process; one of another user's counts. */
function alive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    if (error instanceof Error && 'code' in error) {
      if (error.code === 'ESRCH') return false;
      if (error.code === 'EPERM') return true;
    }
    throw error;
  }
}

/**
 * The copies, by directory name, that other live processes took from `kept`. The record of a process that is gone is
 * removed. A reused pid only keeps a copy longer and makes the next changed one elsewhere; it never changes one in use.
 */
async function heldByOthers(kept: string): Promise<ReadonlySet<string>> {
  const held = new Set<string>();
  for (const entry of await readdir(join(kept, HOLDERS))) {
    const pid = Number(entry);
    if (pid === process.pid) continue;
    if (Number.isSafeInteger(pid) && pid > 0 && alive(pid))
      held.add(await readFile(join(kept, HOLDERS, entry), 'utf8'));
    else await rm(join(kept, HOLDERS, entry), { force: true });
  }
  return held;
}

/** Remove every copy directory in `kept` but those `keep` names. */
async function sweep(kept: string, keep: ReadonlySet<string>): Promise<void> {
  for (const entry of await readdir(kept)) {
    if (entry.startsWith('installation-') && !keep.has(entry)) {
      await rm(join(kept, entry), { recursive: true, force: true });
    }
  }
}

/**
 * Make the copy of the host package root `source` at its place under `root` from exactly the nodes the host census
 * holds for it (`censused`, every node of the closure in the census's walk order, a directory before what it holds):
 * for a package declaring `files`, what it publishes, never `node_modules` or `.git`. A censused directory's `.nx` is
 * copied whole: @nx/workspace 24.0.3 ships templates under one, which the census does not walk, but what its `files`
 * select there (expandOutputs) selects the directory that holds it, so a copy without it censuses less. Nothing else of the package root
 * is content of the closure, and a workspace package's root also holds its own tools' state (a `.cache/` its tests
 * write and remove while this copy reads), which a copy of the whole root would race. A link is copied as it reads;
 * the nodes it reaches are the census's own. A file is cloned where the volume allows.
 */
async function copyPackage(
  source: string,
  root: string,
  { place }: Placement,
  censused: readonly string[],
): Promise<void> {
  const target = join(root, place);
  for (const path of censused) {
    if (path !== source && !path.startsWith(`${source}/`)) continue;
    const destination = join(target, relative(source, path));
    const stats = await lstat(path);
    if (stats.isSymbolicLink()) {
      await symlink(await readlink(path), destination);
    } else if (stats.isDirectory()) {
      await mkdir(destination, { recursive: true });
      await chmod(destination, stats.mode & 0o7777);
      // The one absence expected here: most directories hold no .nx.
      const dotNx = join(path, '.nx');
      const held = await lstat(dotNx).catch((error: unknown) => {
        if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return null;
        throw error;
      });
      if (held?.isDirectory()) {
        await cp(dotNx, join(destination, '.nx'), {
          recursive: true,
          verbatimSymlinks: true,
          mode: constants.COPYFILE_FICLONE,
        });
      }
    } else {
      await copyFile(path, destination, constants.COPYFILE_FICLONE);
    }
  }
}

/** Link every resolution edge of `host` beside its copy under `root`, and the top-level packages' bins in `.bin`. */
async function linkCopies(
  censusRoot: string,
  root: string,
  { resolutions }: GraphInstallationCensus,
  placed: ReadonlyMap<string, Placement>,
): Promise<void> {
  const placementOf = (source: string) => {
    const placement = placed.get(source);
    if (placement === undefined) throw new Error(`${source} resolves dependencies but is not in the census`);
    return placement;
  };
  const modules = join(root, 'node_modules');
  for (const [from, name, manifest] of resolutions) {
    if (manifest === null) continue;
    const link = join(from === censusRoot ? modules : join(root, placementOf(from).store), name);
    const { place, bin } = placementOf(dirname(manifest));
    await mkdir(dirname(link), { recursive: true });
    await symlink(relative(dirname(link), join(root, place)), link, 'dir');
    if (from !== censusRoot) continue;
    const commands = typeof bin === 'string' ? { [basename(name)]: bin } : (bin ?? {});
    for (const [command, path] of Object.entries(commands)) {
      await mkdir(join(modules, '.bin'), { recursive: true });
      await symlink(relative(join(modules, '.bin'), join(link, path)), join(modules, '.bin', command));
    }
  }
}

/**
 * Remove whatever sits in the copy's `node_modules` beside its store, bins and top-level links: a census binds none
 * of it, and a run starts with the layout alone, as a fresh copy would.
 */
async function clearLeftovers(
  censusRoot: string,
  root: string,
  { resolutions }: GraphInstallationCensus,
): Promise<void> {
  const own = new Set(['.store', '.bin']);
  for (const [from, name, manifest] of resolutions) {
    if (from === censusRoot && manifest !== null) own.add(name.split('/')[0]);
  }
  const modules = join(root, 'node_modules');
  for (const entry of await readdir(modules)) {
    if (!own.has(entry)) await rm(join(modules, entry), { recursive: true, force: true });
  }
}

/**
 * The copy of the closure `censusRoot` resolves kept in `kept`, proved to hold what the host closure holds, copying
 * again each package whose copy does not, and every package when the resolution edges moved or the copy is unproved.
 * A copy `inUse` names (another live process took it) is never changed in place: a changed one is made again, whole,
 * in a new directory. Says so on stderr when a copy that was there fails its proof: a closure that keeps changing is
 * itself worth knowing.
 *
 * Only the closure is read from `censusRoot`, never its proof: that installation is the host's, whose shared store
 * other tasks relink while the census reads it, which changes node stamps and would make every test that copies it
 * fail for the host's work rather than its own. The copy, which the fixture owns, is what gets proved.
 */
async function proveOrCopy(censusRoot: string, kept: string, inUse: ReadonlySet<string>): Promise<OwnedInstallation> {
  const record = join(kept, 'censuses.json');
  const recorded = await readKept(record);
  let unread = 'no detail';
  const host = graphInstallationCensus(
    censusRoot,
    CENSUS_NX_JSON,
    readModulePackageJson,
    expandOutputs,
    null,
    (detail) => {
      unread = detail;
    },
    recorded?.host,
  );
  if (host === null) throw new Error(`the Nx installation closure of ${censusRoot} cannot be read: ${unread}`);
  const placed = await placements(host);
  const censused = host.nodes.map(({ path }) => path);
  const wanted = holdings(host, censusRoot, new Map([...placed].map(([source, { place }]) => [source, place])));
  const placesIn = (root: string) => new Map([...placed.values()].map(({ place }) => [join(root, place), place]));
  // Only a recorded copy is censused: a census of none would resolve the host's packages through the ancestor lookup.
  const current = recorded === null ? null : join(kept, recorded.installation);
  await sweep(kept, new Set([...inUse, ...(current === null ? [] : [basename(current)])]));
  let unproved = 'no detail';
  const found =
    current === null
      ? null
      : copyCensus(current, recorded?.copy, (detail) => {
          unproved = detail;
        });
  const held = current === null || found === null ? null : holdings(found, current, placesIn(current));
  const stale =
    held === null || held.edges !== wanted.edges || held.packages.get('') !== wanted.packages.get('')
      ? null
      : [...placed].filter(([, { place }]) => held.packages.get(place) !== wanted.packages.get(place));
  if (current !== null && stale !== null) {
    await clearLeftovers(censusRoot, current, host);
    if (stale.length === 0 && found !== null) {
      await writeKept(record, { version: 2, installation: basename(current), host, copy: found });
      return { root: current, census: found };
    }
  }
  if (current !== null) {
    const why =
      held === null
        ? `its census is unproved (${unproved})`
        : stale === null
          ? 'its resolution edges are not the host closure’s'
          : `${stale.length} of ${placed.size} packages no longer hold what the host closure holds: ${differences(
              stale,
              wanted,
              held,
            )}`;
    const elsewhere = inUse.has(basename(current))
      ? '; another live process holds it, so it is made in a new directory'
      : '';
    process.stderr.write(`kept Nx installation ${current} failed its proof, copying again: ${why}${elsewhere}\n`);
  }
  // A copy made whole goes to a directory no census in this process has resolved from (copyCensus).
  const root =
    current !== null && stale !== null && !inUse.has(basename(current))
      ? current
      : join(kept, `installation-${randomUUID()}`);
  if (root === current && stale !== null) {
    for (const [, { place }] of stale) await rm(join(root, place), { recursive: true, force: true });
    await Promise.all(stale.map(([source, placement]) => copyPackage(source, root, placement, censused)));
  } else {
    await sweep(kept, inUse);
    await Promise.all([...placed].map(([source, placement]) => copyPackage(source, root, placement, censused)));
    await linkCopies(censusRoot, root, host, placed);
  }
  const census = copyCensus(root, root === current ? (found ?? undefined) : undefined, (detail) => {
    unproved = detail;
  });
  if (census === null) throw new Error(`the Nx installation copied to ${root} is unproved: ${unproved}`);
  const copied = holdings(census, root, placesIn(root));
  const moved = [...placed].filter(([, { place }]) => copied.packages.get(place) !== wanted.packages.get(place));
  if (copied.edges !== wanted.edges || moved.length > 0) {
    // The host's own installs relink its shared store while it is read: the copy is proved as made, and the next run
    // compares it with the host closure again.
    process.stderr.write(
      `the Nx installation closure of ${censusRoot} moved while ${root} copied it: ${differences(moved, wanted, copied)}\n`,
    );
  }
  await writeKept(record, { version: 2, installation: basename(root), host, copy: census });
  return { root, census };
}

/**
 * Take the copy kept as `name` in `censusRoot`'s tool cache under its lock, and record this process as its holder
 * until it exits. A process that dies without the exit hook leaves a record of a dead pid, which the next take removes.
 */
async function keptInstallation(censusRoot: string, name: string): Promise<OwnedInstallation> {
  const keptRoot = join(censusRoot, KEPT);
  await mkdir(join(keptRoot, name, HOLDERS), { recursive: true });
  await writeFile(join(keptRoot, '.gitignore'), '*\n', { flag: 'wx' }).catch((error: unknown) => {
    if (!(error instanceof Error && 'code' in error && error.code === 'EEXIST')) throw error;
  });
  const kept = await realpath(join(keptRoot, name));
  const release = await holdLock(join(kept, LOCK));
  try {
    const taken = await proveOrCopy(censusRoot, kept, await heldByOthers(kept));
    const holder = join(kept, HOLDERS, String(process.pid));
    await writeFile(holder, basename(taken.root), { mode: 0o600 });
    process.once('exit', () => rmSync(holder, { force: true }));
    return taken;
  } finally {
    await release();
  }
}

/** This process's take of each kept copy, by the copy's directory: every test file of the process shares it. */
const takes = new Map<string, Promise<OwnedInstallation>>();

/**
 * End a test file's use of its installation, failing, with the changed nodes named, if its identity is no longer the
 * one it was taken with: the proof that its sharers only read it. A write moves a node's stamp, which the identity
 * binds, so the census that proves it reads again only the files whose stamps moved. The copy stays for the next run,
 * which proves it against the host closure before using it.
 */
function retireOwnedInstallation({ root, census }: OwnedInstallation): void {
  let unproved = 'no detail';
  const retired = provenCensus(root, census, (detail) => {
    unproved = detail;
  });
  if (retired === null) throw new Error(`a fixture left the installation it shares unproved, in ${root}: ${unproved}`);
  if (installationIdentityOf(retired, null) === installationIdentityOf(census, null)) return;
  const entries = ({ nodes, files }: GraphInstallationCensus) =>
    new Set([
      ...nodes.map(({ path, stamp }) => `${path} ${stamp}`),
      ...files.map(({ path, sha256 }) => `${path} ${sha256}`),
    ]);
  const taken = entries(census);
  const now = entries(retired);
  const changed = [
    ...[...taken].filter((entry) => !now.has(entry)).map((entry) => `- ${entry}`),
    ...[...now].filter((entry) => !taken.has(entry)).map((entry) => `+ ${entry}`),
  ];
  throw new Error(`a fixture changed the installation it shares, in ${root}:\n${changed.slice(0, 20).join('\n')}`);
}

/** One test file's use of an installation: taken on first use and shared by its fixtures, retired by its `afterAll`. */
export interface TestFileInstallation {
  /** The `node_modules` a fixture workspace links. */
  readonly nodeModules: () => Promise<string>;
  /** Fails if a fixture wrote into the copy; a file that never used it has nothing to retire. */
  readonly retire: () => Promise<void>;
}

/**
 * One test file's use of the copy of the closure `censusRoot` (the workspace whose Nx, plugin and TypeScript the
 * fixtures stand for) resolves, kept as `name` in `censusRoot`'s tool cache and proved on first use. Call once per
 * file, at module scope. Files that name one copy share it: Bun runs many test files in one process, which takes the
 * copy once for all of them, and concurrent processes take it in turn under its lock, none changing a copy another
 * holds. Retiring proves that no fixture wrote into the copy since this process took it.
 */
export function ownedInstallation(censusRoot: string, name: string): TestFileInstallation {
  const key = resolve(censusRoot, KEPT, name);
  let used = false;
  const take = (): Promise<OwnedInstallation> => {
    let taken = takes.get(key);
    if (taken === undefined) {
      taken = keptInstallation(censusRoot, name);
      takes.set(key, taken);
    }
    return taken;
  };
  return {
    nodeModules: async () => {
      used = true;
      return join((await take()).root, 'node_modules');
    },
    retire: async () => {
      if (used) retireOwnedInstallation(await take());
    },
  };
}
