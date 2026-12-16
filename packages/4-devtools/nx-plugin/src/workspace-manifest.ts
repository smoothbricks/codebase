import type { ProjectConfiguration, TargetConfiguration } from 'nx/src/config/workspace-json-project-json.js';
import type typia from 'typia';

/** String-keyed dependency / script / engine maps. */
export type StringMap = Record<string, string>;

/** An array statically known to hold at least one item. */
export type NonEmptyArray<T> = [T, ...T[]];

export function isNonEmpty<T>(items: T[]): items is NonEmptyArray<T> {
  return items.length > 0;
}

/** A git branch usable as a workflow push trigger; an empty string would render a trigger that matches nothing. */
export type BranchName = string & typia.tags.MinLength<1>;

/**
 * A repository secret referenced from a workflow `env:` block. GitHub forbids creating secrets whose name
 * starts with GITHUB_, so such a reference could only ever resolve to an empty value.
 */
export type RepositorySecretName = string &
  typia.tags.MinLength<1> &
  typia.tags.Pattern<'^(?![Gg][Ii][Tt][Hh][Uu][Bb]_)'>;

/** Environment variable names mapped to repository secret names. */
export type SecretEnvMap = Record<string, RepositorySecretName>;

/** A pull-request preview URL template; `{stage}` is replaced with the stage name at deploy time. */
export type PreviewUrlTemplate = string & typia.tags.Pattern<'.*\\{stage\\}.*'>;

export interface PackageRepository {
  type?: string;
  url?: string;
  directory?: string;
}

export interface PackageNxConfig {
  name?: string;
  tags?: string[];
  includedScripts?: string[];
  targets?: Record<string, NxTargetConfig>;
}

export interface PackagePublishConfig {
  access?: string;
  /** Real registry URL for publication metadata. Resolved configuration only — never an environment placeholder in a packed package.json. */
  registry?: string;
}

export interface PackageSmooGithubEnvironments {
  /** GitHub Environment for the staging deploy, e2e and PR preview cleanup jobs. */
  staging?: string;
  /** GitHub Environment for the production-on-push deploy job. */
  production?: string;
}

export interface PackageSmooGithub {
  /** Action repository provider selected while generating workflows. Default: GitHub. */
  actionsProvider?: 'github' | 'forgejo';
  pushBranches?: NonEmptyArray<BranchName>;
  /** GitHub Actions runs-on for managed CI (string or label list). Default: ubuntu-latest. */
  runsOn?: string | string[];
  environments?: PackageSmooGithubEnvironments;
  deploySecrets?: SecretEnvMap;
  /** Secrets exposed only to the e2e-deployment step. */
  e2eSecrets?: SecretEnvMap;
  /** Pull-request preview URL templates; `{stage}` is replaced with the stage name. */
  previewUrls?: PreviewUrlTemplate[];
  /** macOS platform job runs-on labels (string or label list). Default: macos-latest. */
  macosRunsOn?: string | string[];
  /** Opt in to building foreign platform artifacts on Linux (optionally verified by a lightweight macos-verify leg). */
  platformProducer?: {
    kind: 'linux-cross';
    /** Required shell preflight, run from the repository root before toolchain setup or builds. */
    preflight: string;
    /** Toolchain environment on the Linux foreign-platform producer, such as an SDK path. */
    env?: StringMap;
    /**
     * Controls the lightweight macos-verify job (outputs.testRuntimeProfile, zero compilers)
     * paired with Linux cross-compilation in both ci.yml and publish.yml. When omitted, smoo
     * auto-detects cross-buildable macOS targets from the workspace graph and enables it;
     * set to false to opt out explicitly.
     */
    macosVerify?: boolean;
  };
  /**
   * Platform target families the RELEASE workflow must not produce, as target
   * globs (`*-macos`, `*-ios`, `*-linux`). A repository whose Nx graph carries
   * a family it does not release from `publish.yml` — because another workflow
   * owns it, or because the leg is not production yet — names it here, and the
   * publish workflow renders without that job instead of carrying a leg whose
   * failure blocks every release.
   */
  releasePlatformFamiliesExcluded?: string[];
  /**
   * Sibling source checkouts a repo path-depends on (Cargo path
   * dependencies, nix path inputs). The CI workflow clones each entry beside
   * the main checkout before any build step runs, so the workspace layout on
   * CI matches the developer workspace. Private sources need tokenEnv naming
   * the repo-scoped read secret; fork PRs receive no secrets and skip the
   * step entirely.
   */
  sourceCheckouts?: PackageSourceCheckoutConfig[];
  /** Declared Cargo private-dependency credentials; absent means no private Cargo fetch. */
  cargoCredentials?: PackageCargoCredentialsConfig;
}

/** One declared sibling source checkout for managed CI. */
export interface PackageSourceCheckoutConfig {
  /** Destination relative to the CI workspace root, e.g. `../smoothbricks`. */
  path: string;
  /** HTTPS clone URL of the source repository. */
  repository: string;
  /** Exact commit or ref to check out; the remote default branch when omitted. */
  ref?: string;
  /** Secret name holding the source-read credential; required for private sources. */
  tokenEnv?: string;
}

/**
 * Declared opt-in for Cargo fetching private dependencies in managed CI. The
 * generator wires the named secrets into the job environment and, for private
 * git origins, installs a host-gated credential helper through `GIT_CONFIG_*`
 * process environment: the token is read at helper-call time, never embedded
 * in a URL, argv, or any stored git/cargo configuration, and an empty
 * `credential.helper` reset keeps an ambient credential store from capturing
 * it. Registry tokens are plain `CARGO_REGISTRIES_<NAME>_TOKEN` mappings read
 * by Cargo's own credential provider.
 */
export interface PackageCargoCredentialsConfig {
  /** Private git origins Cargo fetches dependencies from. */
  gitOrigins?: PackageCargoGitOrigin[];
  /** Credential env names Cargo's `cargo:token` provider reads for private registries. */
  registryTokenEnvs?: string[];
}

/** One private git origin with the secret that reads it. */
export interface PackageCargoGitOrigin {
  /** Credential-free https origin, e.g. `https://git.example.net`. */
  origin: string;
  /** Secret name holding the source-read credential for this origin. */
  tokenEnv: string;
  /**
   * Internal mirror of the origin, e.g. `http://10.89.0.1:3000` for a runner
   * that reaches its own forge over guest networking instead of the public
   * URL. Managed CI rewrites the origin prefix to the mirror with
   * `url.<mirror>.insteadOf` and answers the same credential for the
   * mirror's host (git passes helpers the rewritten URL). Omitted means the
   * origin is fetched as declared.
   */
  internalMirror?: string;
  /**
   * SSH spellings of the same forge that managed CI rewrites onto
   * `internalMirror` as well, e.g. `ssh://forgejo@forge.example.net:2223/`
   * as Cargo and uv pin a git dependency. A runner holds the read token the
   * mirror accepts and no SSH key at all, so every spelling a lockfile can
   * carry needs its own rewrite: git matches `insteadOf` values as literal
   * URL prefixes and infers no spelling from another — not the SSH host from
   * the HTTPS one, and not the userless form from the one carrying a user.
   * Each entry is a credential-free `ssh://` origin without a path; the SSH
   * user is part of the spelling and stays in it. Requires
   * `internalMirror`, since the entry is a rewrite source and nothing else.
   */
  sshOrigins?: string[];
}

/**
 * Declared opt-in for private npm distribution. The registry URL itself is
 * the scoped `@scope:registry` entry in the committed .npmrc — never a
 * required environment variable and never a shell-entry check. Token env
 * names are taken from `.npmrc` `${VAR}` auth lines when omitted. A consumer
 * that never publishes packages in this scope omits publishTokenEnv; a
 * producer whose install is fully `workspace:`/`link:`/`file:` omits
 * readTokenEnv.
 */
export interface PackagePrivateNpmConfig {
  scope: string;
  /** Environment variable holding the package-read token, referenced from .npmrc. */
  readTokenEnv?: string;
  /** Environment variable holding the separate publisher token; publishers only. */
  publishTokenEnv?: string;
}

/**
 * Declared self-hosted Nx remote cache (`smoo.remoteCache`). Nx enables its
 * HTTP cache on a nonempty NX_SELF_HOSTED_REMOTE_CACHE_SERVER and reads the
 * credential from NX_SELF_HOSTED_REMOTE_CACHE_ACCESS_TOKEN; this declaration
 * is what puts that pair in a managed CI job's environment and in a developer
 * shell (tooling/direnv/secret-references.ts). Absent means every workspace
 * keeps its own local cache and nothing is shared.
 *
 * The pair is emitted whole or not at all: the managed Nx patch reads a cache
 * server that cannot answer (unreachable, a 5xx, or silent for 90 s) as a
 * miss, but a server without a working credential fails every task with 401
 * rather than missing quietly.
 */
export type PackageRemoteCacheConfig = RemoteCacheDeclaration & (LiteralCacheOrigin | VariableCacheOrigin);

/** The public origin written out, for a cache whose address may be published. */
export interface LiteralCacheOrigin {
  /**
   * Origin every runner and developer machine can reach, e.g.
   * `https://nx-cache.example.net`. Credential-free, no path, and no trailing
   * slash — Nx appends `/v1/cache/<hash>`, so a trailing slash requests
   * `//v1/cache/<hash>`, which is a different route and answers 404 forever.
   */
  server: string;
}

/**
 * The public origin named by a repository variable, for a public repository whose cache address is private: managed
 * CI reads it as `${{ vars.<serverVariable> }}`, and a developer shell that wants the cache exports the same name.
 */
export interface VariableCacheOrigin {
  /** Repository variable (and shell variable) holding the public origin, in the shape `server` takes. */
  serverVariable: RepositorySecretName;
}

/** How CI jobs authenticate to a declared remote cache. */
export type RemoteCacheAuth = 'token' | 'oidc';

/** What every declaration carries, whichever way it names the public origin. */
export interface RemoteCacheDeclaration {
  /**
   * Origin the repository's own runners reach instead of the public one, e.g.
   * `http://10.89.0.1:8765` across a container bridge. Same declaration as a
   * git origin's `internalMirror`: declaring it says those runners are inside
   * that network, so managed CI jobs on them use it, and jobs on other runners
   * and shells outside keep the public origin. Omitted means CI uses the public
   * origin too.
   */
  internalServer?: string;
  /**
   * Authentication mode for managed CI jobs. Default `'token'` injects
   * `NX_SELF_HOSTED_REMOTE_CACHE_ACCESS_TOKEN` from `tokenSecret`.
   * `'oidc'` grants `id-token: write` on cache-reading CI jobs so clients mint
   * keyless OIDC tokens and makes `tokenSecret` optional.
   */
  auth?: RemoteCacheAuth;
  /**
   * Repository secret holding the cache token, and the same variable name a
   * developer shell resolves locally (an ambient value or a `smoo.secrets`
   * entry). Required when `auth` is omitted or `'token'`; optional when
   * `auth` is `'oidc'`.
   */
  tokenSecret?: RepositorySecretName;
  /**
   * Additional job environment variable names that receive the resolved remote
   * cache server origin alongside `NX_SELF_HOSTED_REMOTE_CACHE_SERVER`.
   */
  extraServerEnv?: readonly RepositorySecretName[];
}

/**
 * Declared mbx remote cache (`smoo.mbxRemote`): the compiler-action cache every Cargo build under mbx reads and the
 * default branch's own runs publish into. Managed CI puts mbx's remote settings in each job's environment, and
 * setup-devenv routes Cargo through mbx's Cargo shim whenever they are set, so a crate any runner already compiled is a
 * download for every other runner and a one-crate change recompiles that crate. Absent means CI builds Cargo without
 * mbx.
 *
 * Two tokens because the server's grants, not mbx's client-side write policy, are the access boundary: a job on the
 * default branch (a push to it, or a release dispatched on it) gets `writeTokenSecret` and is trusted to publish
 * (`MBX_REMOTE_TRUST_WRITES`); every other job gets `readTokenSecret`, which the server refuses to write with.
 */
export type PackageMbxRemoteConfig = MbxRemoteDeclaration & (LiteralCacheOrigin | VariableCacheOrigin);

/** What every mbx remote declaration carries, whichever way it names the public origin. */
export interface MbxRemoteDeclaration {
  /**
   * Origin the repository's own runners reach instead of the public one. mbx sends a token over plain HTTP only to a
   * loopback address, so this is an `https://` origin or a loopback one such as `http://127.0.0.1:8766` that each
   * runner forwards to the cache host.
   */
  internalServer?: string;
  /** Cache namespace (`MBX_REMOTE_NAMESPACE`); repositories that declare the same one reuse each other's compilations. */
  namespace: MbxNamespace;
  /** Repository secret holding the read+write token, given only to the default branch's own runs. */
  writeTokenSecret: RepositorySecretName;
  /** Repository secret holding the read-only token every other job gets. */
  readTokenSecret: RepositorySecretName;
}

/** `name` or `owner/name`: slash-separated segments of letters, digits, `.`, `_` and `-`, each starting alphanumeric. */
export type MbxNamespace = string & typia.tags.Pattern<'^[A-Za-z0-9][A-Za-z0-9._-]*(/[A-Za-z0-9][A-Za-z0-9._-]*)*$'>;

/**
 * A `smoo.secrets` group: which operation resolves the credential. One argv
 * word of `smoo secrets run <group> <command...>`, so whitespace would make
 * that command unwritable. Only the shape is validated — the values are the
 * repository's, and a new group must not need a new smoo release.
 */
export type SecretGroupName = string & typia.tags.MinLength<1> & typia.tags.Pattern<'^\\S+$'>;

/**
 * Local bootstrap fallback; existing environment values always take
 * precedence, and CI injects these variables instead of running commands.
 *
 * Shell entry resolves the `shell` group and nothing else; every other group
 * is resolved by `smoo secrets run <group> <command...>`, the one command
 * that needs it. The group is DERIVED from what this manifest already
 * declares — a variable `.npmrc` interpolates as `${VAR}` is `registry`, the
 * variable `smoo.remoteCache.tokenSecret` names is `nx-cache`, everything
 * else is `shell` — so `group` below is only for what those declarations
 * cannot say. The routing lives in tooling/direnv/secret-references.ts,
 * whose header states the rule and the derivation.
 */
export interface PackageSecretCommand {
  /** Executed directly, without a shell; stdout supplies the secret value. */
  command: NonEmptyArray<string>;
  /** Overrides the derived group; absent derives one from this manifest and `.npmrc`. */
  group?: SecretGroupName;
}

/**
 * A directory relative to this checkout's root. Project-contained paths select that path in
 * the current checkout, rejecting physical symlink escapes; inherited sibling links keep their
 * absolute targets.
 */
export type DeveloperLinkDirectory = string & typia.tags.MinLength<1> & typia.tags.Pattern<'^[^/]'>;

/** An Nx task of the provider workspace: `project:target`, optionally `:configuration`. */
export type DeveloperLinkTarget = string & typia.tags.Pattern<'^[^:\\s]+:[^:\\s]+(?::[^:\\s]+)?$'>;

/**
 * Binds a declared package's aliases to a sealed snapshot of its checkout
 * (tooling/direnv/linked-snapshots.ts): `targets` are the provider Nx targets
 * whose recorded outputs the snapshot publishes, and `artifactModules` the
 * package's modules exporting `nativeArtifactPath()`, its own resolution of a
 * native library the snapshot carries.
 */
export interface DeveloperLinkSnapshot {
  targets: DeveloperLinkTarget[] & typia.tags.MinItems<1>;
  artifactModules: string[];
}

/** A declared checkout whose aliases bind a snapshot of it instead of the live directory. */
export interface DeveloperLinkSnapshotDeclaration {
  directory: DeveloperLinkDirectory;
  /** A sealed content ID pins an existing snapshot; a target declaration opts into capture at each entry. */
  snapshot: (string & typia.tags.Pattern<'^[0-9a-f]{64}$'>) | DeveloperLinkSnapshot;
}

/**
 * One public Nix binary cache substituter (`smoo.nixBinaryCache`).
 * Managed `.envrc`, `tooling/devenv`, and `setup-devenv` pass these as
 * `extra-substituters` and `extra-trusted-public-keys` so contributors and
 * ephemeral CI runners pull prebuilt Nix closures without manual configuration.
 */
export interface PackageNixBinaryCacheEntry {
  /** Credential-free http(s) substituter URL without trailing slash, query, or fragment. */
  url: string;
  /** Single Nix signing public key line (`<key-name>:<base64-ed25519-pubkey>`). */
  publicKey?: string;
  /** Multiple Nix signing public key lines for one substituter (e.g. dedicated public key + fleet key). */
  publicKeys?: string[];
}

export type PackageNixBinaryCacheConfig = PackageNixBinaryCacheEntry | PackageNixBinaryCacheEntry[];

/** Pinned Git commit source for a sibling repository referenced by `smoo.developerLinks`. */
export interface PackageGitSourceConfig {
  /** Credential-free Git remote URL (or local path in offline fixtures) holding `rev`. */
  remote: string;
  /** Canonical 40-character lowercase hexadecimal Git commit OID. */
  rev: string;
}

export interface PackageSmooConfig {
  github?: PackageSmooGithub;
  privateNpm?: PackagePrivateNpmConfig;
  /** Declared self-hosted Nx remote cache; absent means local caching only. */
  remoteCache?: PackageRemoteCacheConfig;
  /** Declared public Nix binary cache substituter(s) wired into managed .envrc, tooling/devenv, and setup-devenv. */
  nixBinaryCache?: PackageNixBinaryCacheConfig;
  /** Task runner owning workspace execution: `'nx'` (default) or `'external'` (skips managed Nx patch/override requirements). */
  taskRunner?: 'nx' | 'external';
  /** Declared mbx remote cache for Cargo builds; absent means CI builds Cargo without mbx. */
  mbxRemote?: PackageMbxRemoteConfig;
  /** Provider-neutral local secret commands. CI supplies these variables externally. */
  secrets?: Record<string, PackageSecretCommand>;
  /** Exact 40-hex Git commit pins by sibling repository alias for postinstall/CI slice materialization. */
  gitSources?: Record<string, PackageGitSourceConfig>;
  /**
   * Packages a developer machine runs from local checkouts (`name` or
   * `@scope/name` → its checkout directory) instead of the published
   * version the lockfile names: what `bun link` does by hand, declared once so
   * every checkout gets it. Shell entry links each tree that installed the
   * package, a directory the machine lacks keeps the installed version, and CI
   * links nothing (tooling/direnv/developer-links.ts, which validates the same
   * shape at runtime). A `{ directory, snapshot: "<64-hex ID>" }` declaration pins a sealed,
   * Nx-attested snapshot in the consumer store until explicitly moved, even when the provider changes or disappears.
   * A snapshot object opts into capture from the current provider. Nx is lockfile/patch-owned and cannot be declared here.
   */
  developerLinks?: Record<string, DeveloperLinkDirectory | DeveloperLinkSnapshotDeclaration>;
}

/**
 * Bun catalogs: one version per dependency for every member that writes `catalog:` (the default catalog,
 * also `catalog:default`) or `catalog:<name>` (a named one) instead of a version.
 */
export interface PackageCatalogs {
  catalog?: StringMap;
  catalogs?: Record<string, StringMap>;
}

/** The object form of `workspaces`: the member patterns, and the catalogs Bun then reads from here. */
export interface PackageWorkspacesObject extends PackageCatalogs {
  packages?: string[];
}

/**
 * package.json shape used by smoo. Optional fields stay optional so partial
 * manifests parse; mutation helpers create nested objects on demand.
 */
export interface PackageJson extends PackageCatalogs {
  name?: string;
  version?: string;
  private?: boolean;
  license?: string;
  types?: string;
  typings?: string;
  packageManager?: string;
  files?: string[];
  bin?: string | StringMap;
  exports?: PackageExports;
  imports?: PackageExportMap;
  workspaces?: string[] | PackageWorkspacesObject;
  dependencies?: StringMap;
  devDependencies?: StringMap;
  peerDependencies?: StringMap;
  optionalDependencies?: StringMap;
  /** Bun patchedDependencies map (package@version → patch path). */
  patchedDependencies?: StringMap;
  overrides?: StringMap;
  resolutions?: StringMap;
  engines?: StringMap;
  scripts?: StringMap;
  publishConfig?: PackagePublishConfig;
  repository?: string | PackageRepository;
  nx?: PackageNxConfig;
  smoo?: PackageSmooConfig;
}

/** Recursive package exports map (conditions nest arbitrarily). */
export type PackageExports = string | PackageExportMap | null | undefined;
export interface PackageExportMap {
  [condition: string]: PackageExports;
}

export interface NxDependsOnObject {
  target: string;
  projects?: string | string[];
  /** The same target of every dependency project, as the `^target` string form says. */
  dependencies?: boolean;
  /**
   * The configuration the dependency runs in, which it passes on to its own dependencies; without it, the one the run
   * asked for (the dependsOn-configuration hunk of `patches/nx@24.1.1.patch`).
   */
  configuration?: string;
}

export type NxDependsOn = string | NxDependsOnObject;

/** Nx target options are executor-specific open bags. */
export type NxTargetOptions = Record<string, unknown>;

export type NxInput = string | object;

export interface NxTargetConfig {
  executor?: string;
  dependsOn?: NxDependsOn[];
  outputs?: string[];
  inputs?: NxInput[];
  options?: NxTargetOptions;
  /** Each named configuration's overrides of `options`: executor options, merged over them for a task run under it. */
  configurations?: Record<string, NxTargetOptions>;
  /** The configuration Nx runs a request naming none under; Nx's own target type owns it. */
  defaultConfiguration?: TargetConfiguration['defaultConfiguration'];
  cache?: boolean;
  command?: string;
}

export interface NxProjectJson {
  name?: string;
  root?: string;
  tags?: string[];
  namedInputs?: ProjectConfiguration['namedInputs'];
  targets?: Record<string, NxTargetConfig>;
}

export interface NxJson {
  namedInputs?: Record<string, Array<string | Record<string, unknown>> | string>;
}

export function ciPushBranches(github: PackageSmooGithub | undefined): NonEmptyArray<string> {
  return github?.pushBranches ?? ['main'];
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/**
 * The member patterns a root manifest's `workspaces` declares, in either shape Bun reads: the array itself, or the
 * object whose `packages` holds it beside the catalogs. `undefined` when the value is neither.
 */
export function workspacePackagePatterns(workspaces: unknown): string[] | undefined {
  const patterns = isObject(workspaces) ? workspaces.packages : workspaces;
  return Array.isArray(patterns) ? patterns.filter((entry): entry is string => typeof entry === 'string') : undefined;
}

/** The default catalog's name: `catalog:` and `catalog:default` both resolve to it. */
export const DEFAULT_CATALOG = 'default';
const CATALOG_PROTOCOL = 'catalog:';

/**
 * The catalog a dependency value names: {@link DEFAULT_CATALOG} for `catalog:` and `catalog:default`, the name for
 * `catalog:<name>`, `null` for a value that is no catalog reference.
 */
export function catalogName(value: string): string | null {
  return value.startsWith(CATALOG_PROTOCOL) ? value.slice(CATALOG_PROTOCOL.length) || DEFAULT_CATALOG : null;
}

/**
 * Where Bun reads a root manifest's catalogs: from the object form of `workspaces` once it holds `catalog` or
 * `catalogs`, and then from nowhere else; otherwise from the manifest's own top-level `catalog` and `catalogs`.
 * Measured with `bun install` 1.4.3 and 1.4.4: beside a `workspaces.catalog`, a top-level `catalog` entry is not in
 * the catalog and a top-level `catalogs` name is "no catalog named"; beside a `workspaces` object without either, the
 * top level resolves.
 */
function catalogHolder(root: PackageJson): { holder: PackageCatalogs; path: string } {
  const workspaces = root.workspaces;
  if (isObject(workspaces) && (workspaces.catalog !== undefined || workspaces.catalogs !== undefined)) {
    return { holder: workspaces, path: 'workspaces.' };
  }
  return { holder: root, path: '' };
}

/** The catalog `name` resolves to in a root manifest, or `undefined` when the root defines none by that name. */
export function rootCatalog(root: PackageJson, name: string): StringMap | undefined {
  const { holder } = catalogHolder(root);
  return name === DEFAULT_CATALOG ? holder.catalog : holder.catalogs?.[name];
}

/** The catalog `name` resolves to, created empty where Bun reads it when the root defines none by that name. */
export function ensureRootCatalog(root: PackageJson, name: string): StringMap {
  const { holder } = catalogHolder(root);
  if (name === DEFAULT_CATALOG) {
    holder.catalog ??= {};
    return holder.catalog;
  }
  holder.catalogs ??= {};
  const catalog = holder.catalogs[name] ?? {};
  holder.catalogs[name] = catalog;
  return catalog;
}

/** JSON path of the catalog `name` resolves to, for messages: `workspaces.catalog`, `catalogs.<name>`, ... */
export function rootCatalogPath(root: PackageJson, name: string): string {
  const { path } = catalogHolder(root);
  return name === DEFAULT_CATALOG ? `${path}catalog` : `${path}catalogs.${name}`;
}

/** Flat-config ESLint filenames recognized across workspace target inference, managed files, and validation. */
export const ESLINT_CONFIG_FILES: readonly string[] = [
  'eslint.config.js',
  'eslint.config.mjs',
  'eslint.config.cjs',
  'eslint.config.ts',
  'eslint.config.mts',
  'eslint.config.cts',
];

/** Oxlint config filenames recognized across workspace target inference and anti-slop validation. */
export const OXLINT_CONFIG_FILES = ['.oxlintrc.json', 'oxlint.config.ts'] as const;

/** Package names whose declaration in any dependency section marks a workspace as using React. */
export const REACT_WORKSPACE_PACKAGES = ['react', 'react-dom', 'react-native', 'expo', 'next'] as const;

const REACT_WORKSPACE_PACKAGE_SET: ReadonlySet<string> = new Set(REACT_WORKSPACE_PACKAGES);

function packageUsesReact(pkg: PackageJson | null | undefined): boolean {
  if (!pkg) return false;
  for (const section of [pkg.dependencies, pkg.devDependencies, pkg.peerDependencies, pkg.optionalDependencies]) {
    if (!section) continue;
    for (const name of Object.keys(section)) {
      if (REACT_WORKSPACE_PACKAGE_SET.has(name)) return true;
    }
  }
  return false;
}

/**
 * True when the root manifest or any workspace member declares React or a React host framework
 * (`react`, `react-dom`, `react-native`, `expo`, `next`) in any dependency section.
 */
export function workspaceUsesReact(root: PackageJson, packages: readonly PackageJson[]): boolean {
  return packageUsesReact(root) || packages.some((pkg) => packageUsesReact(pkg));
}
