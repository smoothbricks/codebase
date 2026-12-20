/**
 * Pre-push judges published trees and messages using the clone's configured PCRE patterns.
 * Commit hooks use the same patterns and regex engine, plus locally discovered sibling projects
 * and HOME. A view that cannot list the sibling projects, such as a sandboxed job's, judges the ones the
 * host recorded in the clone's git config. Only added index lines are judged, so old private text can be
 * removed incrementally. A merge receiving a side proven public against the clone's declared tracking ref
 * is judged on the lines it introduces, not on the already-public lines it carries in.
 */

import { type Dirent, existsSync, readFileSync } from 'node:fs';
import { mkdtemp, readdir, readFile, realpath, rm, stat, writeFile } from 'node:fs/promises';
import { homedir, tmpdir } from 'node:os';
import { basename, dirname, isAbsolute, join, resolve } from 'node:path';
import typia from 'typia';

/** Local git config key: one pattern per value. */
export const PUBLIC_DENYLIST_CONFIG_KEY = 'smoothbricks.publicDenylist';

/**
 * Git config key: one pattern per value, judged only against a commit message (the commit-msg
 * hook), never against staged lines or pushed trees. A repository may commit it through its
 * included workspace git config: some text belongs in files but not in history messages.
 */
export const COMMIT_MESSAGE_DENYLIST_CONFIG_KEY = 'smoothbricks.commitMessageDenylist';

/**
 * Local git config key naming the one public tracking ref (a full `refs/remotes/...` ref) whose
 * history is already public. Clone-local on purpose: a tree cannot declare its own exemption.
 */
export const PUBLIC_TRACKING_REF_CONFIG_KEY = 'smoothbricks.publicTrackingRef';

/** Environment source for the same list: one pattern per line. */
export const PUBLIC_DENYLIST_ENV = 'SMOOTHBRICKS_PUBLIC_DENYLIST';

/**
 * Repository git config key: the sibling projects the host recorded for a view that cannot list them, as one value, the
 * names joined by `/` (no directory name contains one) and empty when no project sits beside the checkout. Every
 * copy-on-write clone of the checkout carries its repository config, and this record with it.
 */
export const SIBLING_PROJECTS_CONFIG_KEY = 'smoothbricks.siblingProjects';

/** The command that writes {@link SIBLING_PROJECTS_CONFIG_KEY}, named by the refusal of a checkout that has none. */
export const RECORD_SIBLING_PROJECTS_COMMAND = 'smoo monorepo record-sibling-projects';

export type PublicDenylistScan =
  | { readonly outcome: 'unconfigured' }
  | { readonly outcome: 'clean'; readonly patterns: number }
  /**
   * `git grep -n` rows: `<sha>:message:<line>:<text>` for a commit message, then
   * `<revision>:<path>:<line>:<text>` for a tree.
   */
  | { readonly outcome: 'denied'; readonly matches: string }
  | { readonly outcome: 'failed'; readonly reason: string };

/** What one `git grep` pass found: its rows (empty when nothing matched), or why it did not run. */
type Judged = { readonly rows: string } | { readonly failure: string };

type Environment = Readonly<Record<string, string | undefined>>;

const UNCONFIGURED: PublicDenylistScan = { outcome: 'unconfigured' };
const NUMERIC_REPOSITORY_NAME = /^\d+$/;

/**
 * Fewest characters a sibling directory's name may have and still be a project's. A one- or two-character
 * name is an ordinary word or abbreviation: as a whole-word term it would refuse text that names no
 * project. Three keeps the shortest real project names guarded.
 */
export const MINIMUM_SIBLING_NAME_LENGTH = 3;

/**
 * Regex flags of a sibling-name match and of the allowlist reference that exempts it. One constant keeps one
 * case rule: both are case-insensitive, as `git grep -i` is, so an allowed public name is exempt in every
 * casing the match flags.
 */
const SIBLING_MATCH_FLAGS = 'gi';

/**
 * Judge what a push publishes, never the working tree: the message of every commit reachable from
 * `revisions`, then their trees. With `remote`, only the commits that remote's tracking branches do
 * not already hold are judged — what the push adds; without it, all the history behind `revisions`.
 * `env` is the whole environment the scan reads and runs git under.
 */
export async function scanPublicDenylist(
  root: string,
  revisions: readonly string[],
  env: Environment = process.env,
  remote?: string,
): Promise<PublicDenylistScan> {
  const configured = configuredPatterns(root, env);
  if ('failure' in configured) {
    return { outcome: 'failed', reason: configured.failure };
  }
  const patterns = configured.patterns;
  if (patterns.length === 0) {
    return UNCONFIGURED;
  }
  if (remote === '') {
    // `--remotes=` with an empty pattern names every remote, which would exempt a commit that only
    // some other remote holds — so a blank name is refused, not widened.
    return {
      outcome: 'failed',
      reason: 'an empty remote name would match every remote, not scope the commit messages',
    };
  }
  const search = ['-i', '-P', '-n', ...patterns.flatMap((pattern) => ['-e', pattern])];
  const messages = await judgeMessages(root, revisions, remote, search, env);
  if ('failure' in messages) {
    return { outcome: 'failed', reason: messages.failure };
  }
  const trees = grep(root, ['-I', ...search, ...revisions, '--'], env, revisions.join(' '));
  if ('failure' in trees) {
    return { outcome: 'failed', reason: trees.failure };
  }
  const matches = messages.rows + trees.rows;
  return matches === '' ? { outcome: 'clean', patterns: patterns.length } : { outcome: 'denied', matches };
}

/** The CLI and pre-push face of {@link scanPublicDenylist}: silent unconfigured, throws on refusal. */
export async function checkPublicDenylist(root: string, revisions: readonly string[], remote?: string): Promise<void> {
  const scan = await scanPublicDenylist(root, revisions, process.env, remote);
  switch (scan.outcome) {
    case 'unconfigured':
      return;
    case 'clean':
      console.log(
        `public denylist: ${scan.patterns} pattern(s), no match in ${revisions.join(' ')} or its commit messages`,
      );
      return;
    case 'denied':
      console.error(scan.matches.trimEnd());
      throw new Error(
        `Refusing: ${revisions.join(' ')} publishes text matching the public denylist (git config ${PUBLIC_DENYLIST_CONFIG_KEY} / ${PUBLIC_DENYLIST_ENV}). Reword the lines above; a commit message takes git commit --amend or a rebase.`,
      );
    case 'failed':
      throw new Error(`public denylist check did not run: ${scan.reason.trimEnd()}`);
  }
}

/**
 * `git log` names the commits and their messages; git can only match a pattern line by line inside
 * files, so each message becomes a file named by its sha in a scratch directory and the same
 * `git grep -P -i` that judges the trees judges them — one regex engine, one set of semantics.
 */
async function judgeMessages(
  root: string,
  revisions: readonly string[],
  remote: string | undefined,
  search: string[],
  env: Environment,
): Promise<Judged> {
  const unpublished = remote === undefined ? [] : ['--not', `--remotes=${remote}`];
  const log = git(root, ['log', '-z', '--format=%H%n%B', ...revisions, ...unpublished, '--'], env);
  if (log.exitCode !== 0) {
    return { failure: `git log ${revisions.join(' ')}: ${log.stderr}` };
  }
  // `-z` ends each `<sha>\n<message>` record with NUL, which a commit message cannot contain.
  const commits = log.stdout.split('\0').filter((record) => record.length > 0);
  if (commits.length === 0) {
    return { rows: '' };
  }
  const scratch = await mkdtemp(join(tmpdir(), 'smoo-public-denylist-'));
  try {
    await Promise.all(
      commits.map((record) => {
        const sha = record.slice(0, record.indexOf('\n'));
        return writeFile(join(scratch, sha), record.slice(sha.length + 1));
      }),
    );
    // -a: a message that git would call binary is still published text.
    const judged = grep(
      scratch,
      ['--no-index', '--no-exclude-standard', '-a', ...search, '--', '.'],
      standaloneGitEnvironment(env),
      'commit messages',
    );
    if ('failure' in judged) {
      return judged;
    }
    return {
      rows: judged.rows
        .split('\n')
        .map((row) => row.replace(/^[0-9a-f]+:/, '$&message:'))
        .join('\n'),
    };
  } finally {
    await rm(scratch, { recursive: true, force: true });
  }
}

function grep(cwd: string, args: string[], env: Environment, subject: string): Judged {
  const found = git(cwd, ['grep', ...args], env);
  // git grep: 0 = matches, 1 = none, anything else = the scan did not run (bad pattern, no PCRE
  // support, unknown revision) — which must refuse, or a typo would disable the guard.
  switch (found.exitCode) {
    case 0:
      return { rows: found.stdout };
    case 1:
      return { rows: '' };
    default:
      return { failure: `git grep ${subject}: ${found.stderr}` };
  }
}

function rgStdin(cwd: string, args: string[], payload: Uint8Array, env: Environment, subject: string): Judged {
  const child = Bun.spawnSync(
    ['rg', '--no-config', '--color=never', '--text', '-i', '-n', '--no-filename', ...args, '-'],
    { cwd, env, stdin: payload, timeout: 30_000 },
  );
  // ripgrep: 0 = matches, 1 = none, 2 (or other) = error (bad pattern, missing binary, etc.) — fail closed.
  switch (child.exitCode) {
    case 0:
      return { rows: child.stdout.toString() };
    case 1:
      return { rows: '' };
    default: {
      const detail = child.stderr.toString().trim();
      const status = child.signalCode ? `signal ${child.signalCode}` : `exit ${String(child.exitCode)}`;
      return { failure: `rg ${subject}: ${detail || status}` };
    }
  }
}

// Bun.spawnSync rather than the shared runResult: the scan's environment is the whole child
// environment, not an overlay on this process's, so a caller can withhold inherited git variables.
function git(
  root: string,
  args: string[],
  env: Environment,
): { exitCode: number | null; stdout: string; stderr: string } {
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a local git query of the index and the work tree: it asks no remote, and a held index.lock fails it at once rather than waiting, so only the operator's interrupt ends a hung one
  const child = Bun.spawnSync(['git', ...args], { cwd: root, env });
  return { exitCode: child.exitCode, stdout: child.stdout.toString(), stderr: child.stderr.toString() };
}

/** Tab-separated public-reference exemptions, read from the index rather than the working tree. */
export const PUBLIC_DENYLIST_ALLOWLIST_PATH = 'tooling/public-denylist-allowlist.tsv';

export type PublicCommitSubject = { readonly kind: 'staged' } | { readonly kind: 'message'; readonly path: string };

/** A line a commit adds: its path (empty for a commit message), its number in the new file, and its text. */
export type AddedLine = { readonly path: string; readonly line: number; readonly text: string };
/** The public references an allowlist exempts from a sibling match: package scopes, repository names, exact lines. */
export type Allowlist = {
  readonly scopes: readonly string[];
  readonly repositories: readonly string[];
  readonly lines: readonly { readonly path: string; readonly text: string }[];
};

const parseWorkspaceMarker = typia.json.createValidateParse<{ projectRoot: string; workspace: string }>();

function gitConfigPatterns(root: string, key: string, env: Environment): { patterns: string[] } | { failure: string } {
  const config = git(root, ['config', '--get-all', key], env);
  // An unset key is the only nonzero status that means no configuration.
  if (config.exitCode !== 0 && config.exitCode !== 1) {
    return { failure: `git config --get-all ${key}: ${config.stderr}` };
  }
  return { patterns: config.stdout.split('\n').filter((line) => line.trim().length > 0) };
}

function configuredPatterns(root: string, env: Environment): { patterns: string[] } | { failure: string } {
  const config = gitConfigPatterns(root, PUBLIC_DENYLIST_CONFIG_KEY, env);
  if ('failure' in config) return config;
  return {
    patterns: [
      ...config.patterns,
      ...(env[PUBLIC_DENYLIST_ENV] ?? '').split('\n').filter((line) => line.trim().length > 0),
    ],
  };
}

/**
 * Load configured `smoothbricks.publicDenylist` / `SMOOTHBRICKS_PUBLIC_DENYLIST` patterns as
 * case-insensitive `RegExp` instances for artifact/binary leak scanning.
 */
export function loadConfiguredPublicDenylistPatterns(root: string, env: Environment = process.env): RegExp[] {
  const configured = configuredPatterns(root, env);
  if ('failure' in configured) {
    throw new Error(`public denylist patterns could not be loaded: ${configured.failure.trimEnd()}`);
  }
  return configured.patterns.map((pattern) => {
    const normalized = pattern.startsWith('(?i)') ? pattern.slice(4) : pattern;
    return new RegExp(normalized, 'i');
  });
}

/** Fail closed, including when local discovery, the index, or a configured regex cannot be read. */
export async function scanPublicCommitDenylist(
  root: string,
  subject: PublicCommitSubject,
  env: Environment = process.env,
): Promise<PublicDenylistScan> {
  try {
    const shared = configuredPatterns(root, env);
    if ('failure' in shared) return { outcome: 'failed', reason: shared.failure };
    const messageOnly =
      subject.kind === 'message' ? gitConfigPatterns(root, COMMIT_MESSAGE_DENYLIST_CONFIG_KEY, env) : { patterns: [] };
    if ('failure' in messageOnly) return { outcome: 'failed', reason: messageOnly.failure };
    const configured = { patterns: [...shared.patterns, ...messageOnly.patterns] };
    const siblings = await siblingPatterns(root, env);
    if ('failure' in siblings) return { outcome: 'failed', reason: siblings.failure };
    const allowlist = readAllowlist(root, env);
    if ('failure' in allowlist) return { outcome: 'failed', reason: allowlist.failure };
    const home = env.HOME ?? homedir();
    if (!isAbsolute(home) || home === '/') {
      return { outcome: 'failed', reason: 'HOME must name an absolute home directory, not the filesystem root' };
    }
    const homePattern = `${escapeRegex(home.replace(/\/+$/, ''))}(?![\\w.-])`;
    let lines: AddedLine[];
    if (subject.kind === 'message') {
      const path = resolve(root, subject.path);
      try {
        lines = (await readFile(path, 'utf8')).split('\n').map((text, index) => ({
          path: '',
          line: index + 1,
          text,
        }));
      } catch (error) {
        return { outcome: 'failed', reason: `${path}: ${errorReason(error)}` };
      }
    } else {
      const staged = addedIndexLines(root, env);
      if ('failure' in staged) return { outcome: 'failed', reason: staged.failure };
      lines = staged.lines;
    }
    const judged = judgeAddedLines(
      root,
      lines,
      configured.patterns,
      siblings.names,
      siblings.patterns,
      homePattern,
      allowlist,
      env,
    );
    if ('failure' in judged) return { outcome: 'failed', reason: judged.failure };
    return judged.rows === ''
      ? { outcome: 'clean', patterns: configured.patterns.length + siblings.patterns.length + 1 }
      : { outcome: 'denied', matches: judged.rows };
  } catch (error) {
    return { outcome: 'failed', reason: errorReason(error) };
  }
}

/** Operational refusal is an exit status, not a thrown programmer error. */
export async function checkPublicCommitDenylist(root: string, subject: PublicCommitSubject): Promise<void> {
  const scan = await scanPublicCommitDenylist(root, subject);
  if (scan.outcome === 'denied') {
    console.error(scan.matches.trimEnd());
    console.error('Refusing commit: reword the added lines or commit message matching the public denylist.');
    process.exitCode = 1;
  } else if (scan.outcome === 'failed') {
    console.error(`public denylist check did not run: ${scan.reason.trimEnd()}`);
    process.exitCode = 1;
  }
}

/**
 * The case-insensitive whole-word pattern a sibling directory's name adds to the guard, or null when the name
 * cannot be a project's: only digits, whose term would refuse every patch hunk header and line number that
 * carries the number, or fewer than {@link MINIMUM_SIBLING_NAME_LENGTH} characters. A name that mixes digits
 * with other characters stays a term.
 */
export function siblingTerm(name: string): string | null {
  if ([...name].length < MINIMUM_SIBLING_NAME_LENGTH || NUMERIC_REPOSITORY_NAME.test(name)) return null;
  return `(?<!\\w)${escapeRegex(name)}(?!\\w)`;
}

/** The project a checkout belongs to: the root and name its cowshed workspace marker adopted, or the checkout itself. */
interface CheckoutProject {
  readonly root: string;
  readonly workspace: string | null;
}

async function checkoutProject(root: string): Promise<CheckoutProject | { failure: string }> {
  const markerPath = join(root, '.cowshed', 'workspace.json');
  let markerText: string;
  try {
    markerText = await readFile(markerPath, 'utf8');
  } catch (error) {
    if (errorCode(error) === 'ENOENT') return { root, workspace: null };
    return { failure: `${markerPath}: ${errorReason(error)}` };
  }
  try {
    const marker = parseWorkspaceMarker(markerText);
    if (!marker.success || !isAbsolute(marker.data.projectRoot)) {
      return { failure: `${markerPath}: expected a workspace name and an absolute projectRoot` };
    }
    return { root: marker.data.projectRoot, workspace: marker.data.workspace };
  } catch (error) {
    return { failure: `${markerPath}: ${errorReason(error)}` };
  }
}

/**
 * Whether `error` is a view withholding a path rather than the path's absence or breakage: a sandbox's denial (macOS
 * Seatbelt answers EPERM) or a permission this user lacks (EACCES).
 */
function withheldFromView(error: unknown): boolean {
  const code = errorCode(error);
  return code === 'EPERM' || code === 'EACCES';
}

/** The project's resolved root and the entries beside it, or the denial of a view that withholds either. */
async function listProjectParent(
  projectRoot: string,
): Promise<{ anchor: string; entries: Dirent[] } | { withheld: string } | { failure: string }> {
  try {
    const anchor = await realpath(projectRoot);
    if (!(await stat(anchor)).isDirectory()) return { failure: `${anchor}: projectRoot is not a directory` };
    return { anchor, entries: await readdir(dirname(anchor), { withFileTypes: true }) };
  } catch (error) {
    return withheldFromView(error) ? { withheld: errorReason(error) } : { failure: errorReason(error) };
  }
}

/**
 * The sibling projects beside `projectRoot`: each directory there, other than the project and dot-directories, whose
 * name can be a project's and whose `.git` makes it a repository root. A view that cannot list them says so.
 */
async function discoverSiblingProjects(
  projectRoot: string,
  env: Environment,
): Promise<{ names: string[] } | { withheld: string } | { failure: string }> {
  const listed = await listProjectParent(projectRoot);
  if (!('entries' in listed)) return listed;
  const { anchor, entries } = listed;
  const parent = dirname(anchor);
  // Git supplies GIT_DIR and GIT_INDEX_FILE to hooks. They describe the committing repository,
  // not its siblings; never let a sibling probe accidentally query the current repository.
  const probeEnv = standaloneGitEnvironment(env);
  const names: string[] = [];
  for (const entry of entries) {
    if (!entry.isDirectory() || entry.name.startsWith('.') || entry.name === basename(anchor)) continue;
    // A name that yields no term is never probed: a stray data directory cannot refuse or fail a commit.
    if (siblingTerm(entry.name) === null) continue;
    const sibling = join(parent, entry.name);
    try {
      await stat(join(sibling, '.git'));
    } catch (error) {
      if (errorCode(error) === 'ENOENT') continue;
      if (withheldFromView(error)) return { withheld: `${sibling}/.git: ${errorReason(error)}` };
      return { failure: `${sibling}/.git: ${errorReason(error)}` };
    }
    let probe: { exitCode: number | null; stdout: string; stderr: string };
    try {
      probe = git(sibling, ['rev-parse', '--show-toplevel'], probeEnv);
    } catch (error) {
      if (withheldFromView(error)) return { withheld: `${sibling}: ${errorReason(error)}` };
      return { failure: `${sibling}: ${errorReason(error)}` };
    }
    if (probe.exitCode !== 0) {
      return { failure: `${sibling}: git rev-parse --show-toplevel: ${probe.stderr}` };
    }
    let probeRoot: string;
    let siblingRoot: string;
    try {
      [probeRoot, siblingRoot] = await Promise.all([realpath(probe.stdout.trimEnd()), realpath(sibling)]);
    } catch (error) {
      if (withheldFromView(error)) return { withheld: `${sibling}: ${errorReason(error)}` };
      return { failure: `${sibling}: ${errorReason(error)}` };
    }
    if (probeRoot !== siblingRoot) {
      return { failure: `${sibling}: .git does not identify this sibling as a repository root` };
    }
    names.push(entry.name);
  }
  return { names };
}

/** The values the checkout's own config records under the key, none when it is unset, or why git could not read them. */
function readSiblingProjectRecord(root: string, env: Environment): { values: string[] } | { failure: string } {
  const record = git(root, ['config', '--local', '--null', '--get-all', SIBLING_PROJECTS_CONFIG_KEY], env);
  if (record.exitCode === 1) return { values: [] };
  if (record.exitCode !== 0) {
    return { failure: `git config --local --get-all ${SIBLING_PROJECTS_CONFIG_KEY}: ${record.stderr}` };
  }
  return { values: record.stdout.split('\0').slice(0, -1) };
}

/** The command that records the sibling projects on the host for `project`'s checkout at `root`. */
function recordOnHost(root: string, project: CheckoutProject): string {
  return project.workspace === null
    ? `run \`${RECORD_SIBLING_PROJECTS_COMMAND}\` on the host in ${root}`
    : `run \`cowshed exec ${project.workspace} --host -- ${RECORD_SIBLING_PROJECTS_COMMAND}\``;
}

/**
 * The sibling projects the host recorded in the checkout's repository config, for a view that `withheld` them. A
 * checkout without exactly one recorded value refuses, naming the command that records it on the host.
 */
function recordedSiblingProjects(
  root: string,
  project: CheckoutProject,
  withheld: string,
  env: Environment,
): { names: string[] } | { failure: string } {
  const record = readSiblingProjectRecord(root, env);
  if ('failure' in record) return record;
  const [value] = record.values;
  if (value === undefined) {
    return {
      failure: `${withheld}: this view cannot list the projects beside ${project.root}, and git config ${SIBLING_PROJECTS_CONFIG_KEY} records none; ${recordOnHost(root, project)}`,
    };
  }
  if (record.values.length > 1) {
    return {
      failure: `git config ${SIBLING_PROJECTS_CONFIG_KEY} holds ${record.values.length} values, not one record; ${recordOnHost(root, project)}`,
    };
  }
  return { names: value === '' ? [] : value.split('/') };
}

async function siblingPatterns(
  root: string,
  env: Environment,
): Promise<{ names: string[]; patterns: string[] } | { failure: string }> {
  const project = await checkoutProject(root);
  if ('failure' in project) return project;
  const view = await discoverSiblingProjects(project.root, env);
  if ('failure' in view) return view;
  const siblings = 'names' in view ? view : recordedSiblingProjects(root, project, view.withheld, env);
  if ('failure' in siblings) return siblings;
  const names: string[] = [];
  const patterns: string[] = [];
  for (const name of siblings.names) {
    const term = siblingTerm(name);
    if (term !== null) {
      names.push(name);
      patterns.push(term);
    }
  }
  return { names, patterns };
}

/** What {@link recordSiblingProjects} recorded, and whether the checkout's config held another value before. */
export interface SiblingProjectRecord {
  readonly names: readonly string[];
  readonly changed: boolean;
}

/**
 * Discover the sibling projects as the commit hooks do and record them in the checkout's repository config, written
 * only when it holds another value. It runs on the host: a view that cannot list them refuses rather than recording
 * what it cannot see.
 */
export async function recordSiblingProjects(
  root: string,
  env: Environment = process.env,
): Promise<SiblingProjectRecord | { failure: string }> {
  try {
    const project = await checkoutProject(root);
    if ('failure' in project) return project;
    const view = await discoverSiblingProjects(project.root, env);
    if ('failure' in view) return view;
    if ('withheld' in view) {
      return {
        failure: `${view.withheld}: this view cannot list the projects beside ${project.root}, so it records none; ${recordOnHost(root, project)}`,
      };
    }
    const names = view.names.sort();
    const value = names.join('/');
    const record = readSiblingProjectRecord(root, env);
    if ('failure' in record) return record;
    if (record.values.length === 1 && record.values[0] === value) return { names, changed: false };
    const written = git(root, ['config', '--local', '--replace-all', SIBLING_PROJECTS_CONFIG_KEY, value], env);
    if (written.exitCode !== 0) {
      return { failure: `git config --local --replace-all ${SIBLING_PROJECTS_CONFIG_KEY}: ${written.stderr}` };
    }
    return { names, changed: true };
  } catch (error) {
    return { failure: errorReason(error) };
  }
}

/** The CLI face of {@link recordSiblingProjects}: names what it recorded, or why not with a nonzero exit status. */
export async function recordSiblingProjectsCommand(root: string): Promise<void> {
  const recorded = await recordSiblingProjects(root);
  if ('failure' in recorded) {
    console.error(`sibling projects were not recorded: ${recorded.failure.trimEnd()}`);
    process.exitCode = 1;
    return;
  }
  const names = recorded.names.length === 0 ? 'no project' : recorded.names.join(', ');
  console.log(`${SIBLING_PROJECTS_CONFIG_KEY} ${recorded.changed ? 'recorded' : 'unchanged'}: ${names}`);
}

function readAllowlist(root: string, env: Environment): Allowlist | { failure: string } {
  const listed = git(root, ['ls-files', '--stage', '--', PUBLIC_DENYLIST_ALLOWLIST_PATH], env);
  if (listed.exitCode !== 0) return { failure: `git ls-files ${PUBLIC_DENYLIST_ALLOWLIST_PATH}: ${listed.stderr}` };
  if (listed.stdout === '') return { scopes: [], repositories: [], lines: [] };
  const content = git(root, ['show', `:${PUBLIC_DENYLIST_ALLOWLIST_PATH}`], env);
  if (content.exitCode !== 0)
    return { failure: `${PUBLIC_DENYLIST_ALLOWLIST_PATH}: git show index: ${content.stderr}` };
  return parseAllowlist(content.stdout);
}

/**
 * The rules of the tab-separated allowlist `content`: `package-scope<TAB>@scope`, `repository<TAB>name` and
 * `line<TAB>path<TAB>text`, one per line. Blank lines and `#` comments are skipped; the first malformed row fails
 * the whole allowlist, naming its line, rather than being skipped.
 */
export function parseAllowlist(content: string): Allowlist | { failure: string } {
  const scopes: string[] = [];
  const repositories: string[] = [];
  const lines: { path: string; text: string }[] = [];
  for (const [index, row] of content.split('\n').entries()) {
    if (row === '' || row.startsWith('#')) continue;
    const [kind, value, text, ...extra] = row.split('\t');
    if (
      extra.length === 0 &&
      kind === 'package-scope' &&
      text === undefined &&
      value?.match(/^@[a-z0-9][a-z0-9._-]*$/)
    ) {
      scopes.push(value);
    } else if (
      extra.length === 0 &&
      kind === 'repository' &&
      text === undefined &&
      value?.match(/^[a-zA-Z0-9][a-zA-Z0-9._-]*$/)
    ) {
      repositories.push(value);
    } else if (
      extra.length === 0 &&
      kind === 'line' &&
      value !== undefined &&
      value !== '' &&
      !isAbsolute(value) &&
      !value.split('/').includes('..') &&
      text !== undefined &&
      text !== ''
    ) {
      lines.push({ path: value, text });
    } else {
      return { failure: `${PUBLIC_DENYLIST_ALLOWLIST_PATH}:${index + 1}: invalid tab-separated public reference rule` };
    }
  }
  return { scopes, repositories, lines };
}

/**
 * The tree the staged index is diffed against, or null for git's ordinary HEAD diff. During a
 * merge, lines the incoming side carries were judged when they were published, not when they
 * are received: only when MERGE_HEAD names a single commit proven reachable from the declared
 * public tracking ref is the index diffed against that incoming tree, so new-resolution and
 * ours-only lines are still judged and already-public lines are not judged again. MERGE_HEAD
 * itself is never the anchor — a merge cannot exempt itself — so an incoming side that is not
 * proven public falls back to the HEAD diff, which judges its lines as added. A merge with no
 * declared ref, a declared ref that does not resolve, or any Git failure refuses: fail closed.
 */
function stagedDiffBase(root: string, env: Environment): { base: string | null } | { failure: string } {
  const mergeHeadPathResult = git(root, ['rev-parse', '--git-path', 'MERGE_HEAD'], env);
  if (mergeHeadPathResult.exitCode !== 0) {
    return { failure: `git rev-parse --git-path MERGE_HEAD: ${mergeHeadPathResult.stderr}` };
  }
  const mergeHeadPath = resolve(root, mergeHeadPathResult.stdout.trim());
  if (!existsSync(mergeHeadPath)) return { base: null };
  let contents: string;
  try {
    contents = readFileSync(mergeHeadPath, 'utf8');
  } catch (error) {
    return { failure: `${mergeHeadPath}: ${errorReason(error)}` };
  }
  const heads = contents
    .split('\n')
    .map((line) => line.trim())
    .filter((line) => line !== '');
  if (heads.length !== 1 || heads[0] === undefined) return { base: null };
  const incoming = heads[0];
  const declared = git(root, ['config', '--get-all', PUBLIC_TRACKING_REF_CONFIG_KEY], env);
  if (declared.exitCode === 1) {
    return {
      failure:
        `a merge is in progress but no public tracking ref is declared; set git config ${PUBLIC_TRACKING_REF_CONFIG_KEY} ` +
        'to the clone-local public tracking ref (for example refs/remotes/origin-https/main), or finish the merge without this hook',
    };
  }
  if (declared.exitCode !== 0) {
    return { failure: `git config --get-all ${PUBLIC_TRACKING_REF_CONFIG_KEY}: ${declared.stderr}` };
  }
  const refs = declared.stdout
    .split('\n')
    .map((line) => line.trim())
    .filter((line) => line !== '');
  if (refs.length !== 1 || refs[0] === undefined || !refs[0].startsWith('refs/remotes/')) {
    return {
      failure: `git config ${PUBLIC_TRACKING_REF_CONFIG_KEY} must name exactly one refs/remotes/ public tracking ref`,
    };
  }
  const ref = refs[0];
  const resolved = git(root, ['rev-parse', '--verify', '--quiet', `${ref}^{commit}`], env);
  if (resolved.exitCode !== 0) {
    return { failure: `declared public tracking ref ${ref} does not resolve to a commit` };
  }
  const ancestry = git(root, ['merge-base', '--is-ancestor', incoming, ref], env);
  if (ancestry.exitCode === 0) return { base: incoming };
  if (ancestry.exitCode === 1) return { base: null };
  return { failure: `git merge-base --is-ancestor ${incoming} ${ref}: ${ancestry.stderr}` };
}

/** Maximum staged paths passed to a single batched `git diff --cached` invocation. */
const DIFF_PATH_BATCH_SIZE = 500;
/** Maximum cumulative path bytes per batched `git diff --cached` invocation to stay well below OS ARG_MAX. */
const DIFF_PATH_BATCH_MAX_BYTES = 64 * 1024;
const HUNK_HEADER = /^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@/;

/**
 * Whether `git -c core.quotePath=false diff` C-quotes `path` in `+++` headers (ASCII control characters
 * including `\t`, `\n`, `\r`, DEL, `"`, or `\`). Routing these to a single-file diff avoids parsing C-quoted
 * headers and guarantees a trailing `\t` on `+++ b/<path>` is strictly git's space-in-path delimiter.
 */
function needsSingleFileDiff(path: string): boolean {
  for (let index = 0; index < path.length; index++) {
    const code = path.charCodeAt(index);
    if (code < 0x20 || code === 0x7f || code === 0x22 || code === 0x5c) return true;
  }
  return false;
}

function runBatchDiff(
  root: string,
  base: readonly string[],
  batch: readonly string[],
  env: Environment,
  lines: AddedLine[],
): { failure: string } | null {
  const diff = git(
    root,
    [
      '-c',
      'core.quotePath=false',
      '--literal-pathspecs',
      'diff',
      '--cached',
      ...base,
      '--src-prefix=a/',
      '--dst-prefix=b/',
      '--no-color',
      '--no-ext-diff',
      '--no-textconv',
      '--no-renames',
      '--unified=0',
      '--',
      ...batch,
    ],
    env,
  );
  if (diff.exitCode !== 0) return { failure: `git diff --cached: ${diff.stderr}` };
  for (const added of parseMultiFileAddedLines(diff.stdout)) lines.push(added);
  return null;
}

function addedIndexLines(root: string, env: Environment): { lines: AddedLine[] } | { failure: string } {
  const diffBase = stagedDiffBase(root, env);
  if ('failure' in diffBase) return diffBase;
  // Omitting HEAD makes git handle an unborn branch as the empty tree. All commands inherit
  // GIT_INDEX_FILE, including a partial commit's temporary index.
  const base = diffBase.base === null ? [] : [diffBase.base];
  const paths = git(
    root,
    ['diff', '--cached', ...base, '--name-only', '-z', '--no-renames', '--no-ext-diff', '--'],
    env,
  );
  if (paths.exitCode !== 0) return { failure: `git diff --cached --name-only: ${paths.stderr}` };
  const lines: AddedLine[] = [];
  let batch: string[] = [];
  let batchBytes = 0;
  for (const path of paths.stdout.split('\0')) {
    if (path === '') continue;
    if (needsSingleFileDiff(path)) {
      if (batch.length > 0) {
        const failed = runBatchDiff(root, base, batch, env, lines);
        if (failed !== null) return failed;
        batch = [];
        batchBytes = 0;
      }
      const diff = git(
        root,
        [
          '--literal-pathspecs',
          'diff',
          '--cached',
          ...base,
          '--no-color',
          '--no-ext-diff',
          '--no-textconv',
          '--no-renames',
          '--unified=0',
          '--',
          path,
        ],
        env,
      );
      if (diff.exitCode !== 0) return { failure: `${path}: git diff --cached: ${diff.stderr}` };
      for (const added of parseAddedLines(path, diff.stdout)) lines.push(added);
      continue;
    }
    const pathBytes = Buffer.byteLength(path) + 1;
    if (
      batch.length >= DIFF_PATH_BATCH_SIZE ||
      (batch.length > 0 && batchBytes + pathBytes > DIFF_PATH_BATCH_MAX_BYTES)
    ) {
      const failed = runBatchDiff(root, base, batch, env, lines);
      if (failed !== null) return failed;
      batch = [];
      batchBytes = 0;
    }
    batch.push(path);
    batchBytes += pathBytes;
  }
  if (batch.length > 0) {
    const failed = runBatchDiff(root, base, batch, env, lines);
    if (failed !== null) return failed;
  }
  return { lines };
}

/**
 * The lines a `git diff --unified=0` of `path` adds, numbered as in the new file. Only rows inside a hunk count: a
 * patch's `+++` file header, like every header of a type change's second patch, follows a `diff --git` row and
 * precedes its `@@` row, so it is never read as an added line.
 */
export function parseAddedLines(path: string, diff: string): AddedLine[] {
  const lines: AddedLine[] = [];
  let line = 0;
  let inHunk = false;
  for (const row of diff.split('\n')) {
    const hunk = HUNK_HEADER.exec(row);
    if (hunk) {
      line = Number(hunk[1]);
      inHunk = true;
    } else if (row.startsWith('diff --git ')) {
      inHunk = false;
    } else if (inHunk && row.startsWith('+')) {
      lines.push({ path, line, text: row.slice(1) });
      line++;
    } else if (inHunk && row.startsWith(' ')) {
      line++;
    }
  }
  return lines;
}

/**
 * The lines a multi-file `git -c core.quotePath=false diff --src-prefix=a/ --dst-prefix=b/ --unified=0` adds,
 * numbered as in each new file. Each `diff --git ` row resets file and hunk state, `+++ b/<path>` (stripping git's
 * trailing tab delimiter for paths containing spaces) names the file for subsequent hunks, and deletions
 * (`+++ /dev/null`) and binary files emit nothing. Only rows inside a hunk count as added lines, so file headers
 * and header-like added text (`+++ b/...`, `diff --git ...`) never interfere with one another.
 */
export function parseMultiFileAddedLines(diff: string): AddedLine[] {
  const lines: AddedLine[] = [];
  let currentPath: string | null = null;
  let line = 0;
  let inHunk = false;
  for (const row of diff.split('\n')) {
    if (inHunk) {
      if (row.startsWith('+')) {
        if (currentPath !== null) {
          lines.push({ path: currentPath, line, text: row.slice(1) });
          line++;
        }
        continue;
      }
      if (row.startsWith('-')) continue;
      if (row.startsWith(' ')) {
        line++;
        continue;
      }
      if (row.startsWith('\\')) continue;
    }
    if (row.startsWith('diff --git ')) {
      currentPath = null;
      inHunk = false;
    } else if (!inHunk && row.startsWith('+++ b/')) {
      const raw = row.slice(6);
      currentPath = raw.endsWith('\t') ? raw.slice(0, -1) : raw;
    } else if (!inHunk && row === '+++ /dev/null') {
      currentPath = null;
    } else if (row.startsWith('@@ ')) {
      const hunk = HUNK_HEADER.exec(row);
      if (hunk && currentPath !== null) {
        line = Number(hunk[1]);
        inHunk = true;
      }
    }
  }
  return lines;
}

/** What excuses a sibling match on a line: the whole line, or only the byte spans of its public references. */
export type Exemption =
  | { readonly wholeLine: true }
  | { readonly wholeLine: false; readonly spans: readonly { readonly start: number; readonly end: number }[] };

const WHOLE_LINE_EXEMPTION: Exemption = { wholeLine: true };

/**
 * The public references an allowlist exempts from a sibling match: a declared package scope followed by `/` or an
 * encoded `%2F` and a package name, and a declared repository name as a whole word. Both are case-insensitive, as
 * the sibling match is.
 */
export function publicReferencePatterns(allowlist: Allowlist): RegExp[] {
  return [
    ...allowlist.scopes.map(
      (scope) => new RegExp(`${escapeRegex(scope)}(?:/|%2[fF])[a-zA-Z0-9._-]+`, SIBLING_MATCH_FLAGS),
    ),
    ...allowlist.repositories.map(
      (repository) => new RegExp(`(?<!\\w)${escapeRegex(repository)}(?!\\w)`, SIBLING_MATCH_FLAGS),
    ),
  ];
}

/**
 * What excuses a sibling match on `line`: the whole line when the allowlist names it exactly, or declares that very
 * rule in the allowlist file itself; otherwise the byte spans of its public `references`. git's `--column` is a byte
 * offset, so the spans are bytes, not UTF-16 string indexes.
 */
export function referenceExemption(line: AddedLine, allowlist: Allowlist, references: readonly RegExp[]): Exemption {
  for (const allowed of allowlist.lines) {
    if (
      (line.path === allowed.path && line.text === allowed.text) ||
      (line.path === PUBLIC_DENYLIST_ALLOWLIST_PATH && line.text === `line\t${allowed.path}\t${allowed.text}`)
    ) {
      return WHOLE_LINE_EXEMPTION;
    }
  }
  if (line.path === PUBLIC_DENYLIST_ALLOWLIST_PATH) {
    for (const scope of allowlist.scopes) {
      if (line.text === `package-scope\t${scope}`) return WHOLE_LINE_EXEMPTION;
    }
  }
  const spans: { start: number; end: number }[] = [];
  for (const reference of references) {
    let match = reference.exec(line.text);
    while (match !== null) {
      // git's --column is a byte offset, not a JavaScript UTF-16 string index.
      const start = Buffer.byteLength(line.text.slice(0, match.index));
      spans.push({ start, end: start + Buffer.byteLength(match[0]) });
      match = reference.exec(line.text);
    }
  }
  return { wholeLine: false, spans };
}

function judgeAddedLines(
  root: string,
  lines: readonly AddedLine[],
  configured: readonly string[],
  siblingNames: readonly string[],
  siblings: readonly string[],
  homePattern: string,
  allowlist: Allowlist,
  env: Environment,
): Judged {
  const scratchEnv = standaloneGitEnvironment(env);
  // Explicit PCRE policy and HOME are authoritative on original bytes. The repo allowlist
  // exempts only automatically discovered sibling terms, never explicit clone configuration.
  const payload = Buffer.from(lines.length === 0 ? '' : `${lines.map((line) => line.text).join('\n')}\n`);
  const strict = rgStdin(
    root,
    ['--pcre2', '-e', homePattern, ...configured.flatMap((pattern) => ['-e', pattern])],
    payload,
    scratchEnv,
    'HOME / configured added lines / message',
  );
  if ('failure' in strict) return strict;
  const matched = new Set<number>();
  if (lines.length > 0 && siblingNames.length > 0) {
    // Every sibling pattern is `(?<!\w)<escapedName>(?!\w)` (case-insensitive), so any matching
    // line must contain the literal sibling name. SIMD fixed-string prefiltering (`rg -i -F -o`)
    // narrows millions of lines to candidates in milliseconds before exact JS word-boundary and
    // allowlist byte-span checks run on only those candidate lines.
    const candidates = rgStdin(
      root,
      ['-F', '--only-matching', ...siblingNames.flatMap((name) => ['-e', name])],
      payload,
      scratchEnv,
      'sibling reference candidates',
    );
    if ('failure' in candidates) return candidates;
    if (candidates.rows !== '') {
      const references = publicReferencePatterns(allowlist);
      const exemptions = new Map<number, Exemption>();
      const siblingRegexes = siblings.map((pattern) => new RegExp(pattern, SIBLING_MATCH_FLAGS));
      const flagged = new Set<number>();
      for (const row of candidates.rows.split('\n')) {
        if (row === '') continue;
        const found = /^(\d+):/.exec(row);
        if (!found) return { failure: `rg returned an unrecognized match diagnostic: ${row}` };
        const index = Number(found[1]) - 1;
        if (!lines[index]) return { failure: `rg returned an out-of-range line: ${index + 1}` };
        flagged.add(index);
      }
      for (const index of flagged) {
        const line = lines[index];
        if (!line) return { failure: `rg returned an out-of-range line: ${index + 1}` };
        let exemption = exemptions.get(index);
        if (!exemption) {
          exemption = referenceExemption(line, allowlist, references);
          exemptions.set(index, exemption);
        }
        if (exemption.wholeLine) continue;
        let unexempted = false;
        for (const siblingRegex of siblingRegexes) {
          siblingRegex.lastIndex = 0;
          let match = siblingRegex.exec(line.text);
          while (match !== null) {
            const start = Buffer.byteLength(line.text.slice(0, match.index));
            const end = start + Buffer.byteLength(match[0]);
            if (!exemption.spans.some((allowed) => start >= allowed.start && end <= allowed.end)) unexempted = true;
            match = siblingRegex.exec(line.text);
          }
        }
        if (unexempted) matched.add(index);
      }
    }
  }
  for (const row of strict.rows.split('\n')) {
    if (row === '') continue;
    const found = /^(\d+):/.exec(row);
    if (!found) return { failure: `rg returned an unrecognized line diagnostic: ${row}` };
    const index = Number(found[1]) - 1;
    if (!lines[index]) return { failure: `rg returned an out-of-range line: ${index + 1}` };
    matched.add(index);
  }
  let diagnostics = '';
  for (const index of [...matched].sort((left, right) => left - right)) {
    const line = lines[index];
    if (!line) return { failure: `rg returned an out-of-range line: ${index + 1}` };
    diagnostics += `${line.path === '' ? 'message' : `staged:${line.path}`}:${line.line}:${line.text}\n`;
  }
  return { rows: diagnostics };
}

function escapeRegex(text: string): string {
  return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

/** Repository pointers from a hook must not redirect probes or scratch-file grep commands. */
function standaloneGitEnvironment(env: Environment): Environment {
  const standalone = { ...env };
  for (const key of ['GIT_DIR', 'GIT_WORK_TREE', 'GIT_COMMON_DIR', 'GIT_INDEX_FILE', 'GIT_PREFIX']) {
    delete standalone[key];
  }
  return standalone;
}

/** The `code` a Node system error carries (`ENOENT`, `EACCES`, …), or undefined for any other error. */
function errorCode(error: unknown): unknown {
  return error instanceof Error && 'code' in error ? error.code : undefined;
}
function errorReason(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
