import {
  cargoCrossTestArchiveDir,
  cargoCrossTestArchiveFile,
  cargoCrossTestTripleFromArchiveTarget,
  goCrossTestTripleFromBuildTarget,
  isCargoCrossTestCrateArchiveTargetForTriple,
} from '../cross-check-policy.js';
import { type DeploymentStage, PRODUCTION_PUSH_DEPLOY_TAG, stageDeploysProject } from '../deploy-policy.js';
import {
  MACOS_PLATFORM_TARGET_GLOBS,
  parseTargetNamePlatform,
  PLATFORM_TARGET_GLOBS,
  platformBase,
} from '../platform-targets.js';
import {
  ciPushBranches,
  type NxProjectJson,
  type PackageJson,
  type PackageSmooGithub,
  workspacePackagePatterns,
  workspaceUsesReact,
} from '../workspace-manifest.js';
import { isPublishablePackage, repositoryInfo } from '../workspace-package-policy.js';
import type { CiCrossTestArchive, CiGoCrossTestManifest } from './ci-workflow.js';
import type { ManagedFileContext } from './files.js';
import { privateNpmWorkflowConfig } from './private-npm-policy.js';

export type WorkspaceProjects = Record<string, NxProjectJson>;
interface DeployTargetInfo {
  exists: boolean;
  provider?: 'cloudflare';
}

/** Pure derivation from the caller's resolved Nx graph and manifest contents. */
export function deriveManagedFileContext(
  manifest: PackageJson,
  packages: readonly PackageJson[],
  nxProjects: WorkspaceProjects,
  hasBunLock: boolean,
  npmrc: string,
  hasEslintConfig = false,
): ManagedFileContext {
  const rootRepository = repositoryInfo(manifest);
  const github = manifest?.smoo?.github;
  const macosRunsOn = getMacosRunsOn(manifest);
  const sourceCheckouts = github?.sourceCheckouts;
  const cargoCredentials = github?.cargoCredentials;
  const stagingDeploy = deployTargetInfoFromProjects(nxProjects, 'staging');
  const productionDeploy = deployTargetInfoFromProjects(nxProjects, 'production');
  const targetNames = Object.values(nxProjects).flatMap((project) => Object.keys(project.targets ?? {}));
  const platformTargetGlobs = platformTargetGlobsForProjects(nxProjects);
  // The release workflow produces every platform family the graph carries
  // EXCEPT the ones the repository excludes. An excluded family renders no job
  // at all rather than a job whose failure blocks every release; the workflow
  // that does own it says so itself.
  const releasePlatformTargetGlobs = releasePlatformTargetGlobsFor(
    platformTargetGlobs,
    github?.releasePlatformFamiliesExcluded,
  );
  const privateNpm = privateNpmWorkflowConfig(manifest.smoo?.privateNpm, manifest, packages, npmrc);
  // Cache registry identity plus the lockfile, never token values: a scope
  // URL change in the committed .npmrc must invalidate the dependency cache,
  // and the cache key must stay free of secrets. Shell entry never requires
  // registry configuration; only actual registry operations resolve one.
  const workspaceManifestGlobs = (workspacePackagePatterns(manifest.workspaces) ?? [])
    .filter((pattern) => !pattern.startsWith('!') && pattern.startsWith('packages/') && pattern.includes('*'))
    .map((pattern) => `${pattern.replace(/\/+$/, '')}/package.json`);
  const packageManifestGlobs = workspaceManifestGlobs.length > 0 ? workspaceManifestGlobs : ['packages/*/package.json'];
  const hashArgs = [
    "'.npmrc'",
    hasBunLock ? "'bun.lock'" : "'bun.lockb'",
    "'package.json'",
    ...packageManifestGlobs.map((glob) => `'${glob}'`),
  ].join(', ');
  const nodeModulesCacheKey = `$${`{{ hashFiles(${hashArgs}) }}`}`;
  return {
    hasReleasePackages: packages.some(
      (pkg) =>
        !!pkg.name &&
        !!pkg.version &&
        isPublishablePackage({ private: pkg.private === true, tags: pkg.nx?.tags ?? [] }) &&
        rootRepository !== null &&
        repositoryInfo(pkg)?.url === rootRepository.url,
    ),
    hasStagingDeployTargets: stagingDeploy.exists,
    hasProductionDeployTargets: productionDeploy.exists,
    hasBrowserTestTargets: hasExactTargetForTest(targetNames, 'test-browser'),
    hasE2eDeploymentTargets: hasExactTargetForTest(targetNames, 'e2e-deployment'),
    hasProductionPushDeployTargets: anyProjectHasTagForTest(nxProjects, PRODUCTION_PUSH_DEPLOY_TAG),
    hasReact: workspaceUsesReact(manifest, packages),
    hasEslintConfig,
    stagingDeployProvider: stagingDeploy.provider,
    productionDeployProvider: productionDeploy.provider,
    ciPushBranches: ciPushBranches(github),
    ciRunsOn: getCiRunsOn(github),
    macosRunsOn,
    platformProducer: github?.platformProducer,
    actionsProvider: github?.actionsProvider,
    ciEnvironments: github?.environments,
    ciDeploySecrets: github?.deploySecrets ?? {},
    ciE2eSecrets: github?.e2eSecrets ?? {},
    nodeModulesCacheKey,
    repoName: manifest.name ?? 'monorepo',
    platformTargetGlobs,
    releasePlatformTargetGlobs,
    sourceCheckouts,
    cargoCredentials,
    remoteCache: manifest?.smoo?.remoteCache,
    nixBinaryCache: manifest?.smoo?.nixBinaryCache,
    mbxRemote: manifest?.smoo?.mbxRemote,
    taskRunner: manifest?.smoo?.taskRunner,
    macosPlatformArchitectures: MACOS_PLATFORM_TARGET_GLOBS.some((glob) => releasePlatformTargetGlobs.includes(glob))
      ? macosPlatformArchitecturesForTest(targetNames)
      : [],
    privateNpm,
    crossTestArchives: crossTestArchivesForTest(nxProjects),
    goCrossTestManifests: goCrossTestManifestsForTest(nxProjects),
  };
}

export function hasExactTargetForTest(targetNames: Iterable<string>, target: string): boolean {
  return [...targetNames].includes(target);
}

/**
 * Test seam: the cross-built test archives this graph can produce, read back
 * out of the inferred `cargo-cross-test-archive-<triple>` targets.
 *
 * Derived, not configured. The triple is declared exactly once — in the cargo
 * workspace's own `[workspace.metadata.smoothbricks.test] cross-targets`, where
 * a Rust target triple belongs — and both halves of the workflow are rendered
 * from the targets that declaration produced. A second copy in `smoo.github`
 * could name a triple the graph cannot build, and CI would discover that only
 * on the runner.
 *
 * The path is the target's own output location, so the artifact the Linux job
 * uploads and the file the macOS job's runner opens are the same string
 * computed once.
 */
export function crossTestArchivesForTest(projects: WorkspaceProjects): CiCrossTestArchive[] {
  const archives: CiCrossTestArchive[] = [];
  for (const project of Object.values(projects)) {
    const projectRoot = project.root;
    const projectTargetNames = Object.keys(project.targets ?? {});
    for (const targetName of projectTargetNames) {
      const triple = cargoCrossTestTripleFromArchiveTarget(targetName);
      if (triple === null) {
        continue;
      }
      const hasCrateArchives = projectTargetNames.some((candidate) =>
        isCargoCrossTestCrateArchiveTargetForTriple(candidate, triple),
      );
      const output = hasCrateArchives ? cargoCrossTestArchiveDir(triple) : cargoCrossTestArchiveFile(triple);
      archives.push({
        triple,
        path: projectRoot === undefined || projectRoot === '.' ? output : `${projectRoot}/${output}`,
      });
    }
  }
  return archives.sort((left, right) => left.triple.localeCompare(right.triple));
}

/**
 * Cross-built Go test manifests discovered from `go-cross-test-build-<triple>`
 * targets in the resolved Nx project graph.
 */
export function goCrossTestManifestsForTest(projects: WorkspaceProjects): CiGoCrossTestManifest[] {
  const manifests: CiGoCrossTestManifest[] = [];
  for (const [projectName, project] of Object.entries(projects)) {
    const projectRoot = project.root;
    for (const targetName of Object.keys(project.targets ?? {})) {
      const triple = goCrossTestTripleFromBuildTarget(targetName);
      if (triple === null) {
        continue;
      }
      const file = `.cache/go-tests-${triple}/go-tests.json`;
      manifests.push({
        project: projectName,
        triple,
        target: targetName,
        path: projectRoot === undefined || projectRoot === '.' ? file : `${projectRoot}/${file}`,
      });
    }
  }
  return manifests.sort((left, right) =>
    left.triple === right.triple ? left.project.localeCompare(right.project) : left.triple.localeCompare(right.triple),
  );
}

/**
 * The platform families the release workflow produces: the graph's families
 * minus the ones the repository excludes. Excluding a family the graph does not
 * have is not an error — a repository states what it does not release, and the
 * statement stays true when the target is added later.
 */
export function releasePlatformTargetGlobsFor(
  platformTargetGlobs: readonly string[],
  excluded: readonly string[] | undefined,
): string[] {
  if (!excluded || excluded.length === 0) return [...platformTargetGlobs];
  const drop = new Set(excluded);
  return platformTargetGlobs.filter((glob) => !drop.has(glob));
}

export interface DiscoveredPlatformRunnerTarget {
  readonly project: string;
  readonly target: string;
  readonly runPlatform: string;
}

/**
 * Discover thin platform-runner test targets (`metadata.needsPlatformRunner === true`)
 * across the resolved Nx project graph, sorted deterministically.
 */
export interface PlatformRunnerTargetMetadata {
  needsPlatformRunner?: boolean;
  runPlatform?: string;
  platform?: string;
}

export interface PlatformRunnerTargetEntry {
  executor?: string;
  metadata?: PlatformRunnerTargetMetadata;
}

export type PlatformRunnerProjects = Record<
  string,
  {
    root?: string;
    targets?: Record<string, PlatformRunnerTargetEntry>;
  }
>;

export function platformRunnerTargetsForTest(projects: PlatformRunnerProjects): DiscoveredPlatformRunnerTarget[] {
  const discovered: DiscoveredPlatformRunnerTarget[] = [];
  for (const [projectName, project] of Object.entries(projects)) {
    for (const [targetName, target] of Object.entries(project.targets ?? {})) {
      const meta = target.metadata;
      if (meta?.needsPlatformRunner !== true) continue;
      const rawPlatform = meta.runPlatform ?? meta.platform;
      if (rawPlatform === undefined) continue;
      discovered.push({
        project: projectName,
        target: targetName,
        runPlatform: platformBase(rawPlatform),
      });
    }
  }
  return discovered.sort((left, right) =>
    left.runPlatform !== right.runPlatform
      ? left.runPlatform.localeCompare(right.runPlatform)
      : left.project !== right.project
        ? left.project.localeCompare(right.project)
        : left.target.localeCompare(right.target),
  );
}

/**
 * Platform target globs derived from both target names (`*-macos`, `*-ios`, `*-linux`)
 * and inferred platform-runner / cross-test build targets (`metadata.needsPlatformRunner`,
 * `scriptc-cross-test-build-*`, `go-cross-test-build-*`).
 */
export function platformTargetGlobsForProjects(projects: PlatformRunnerProjects): string[] {
  const targetNames = Object.values(projects).flatMap((project) => Object.keys(project.targets ?? {}));
  const globs = new Set(platformTargetGlobsForTest(targetNames));
  for (const runner of platformRunnerTargetsForTest(projects)) {
    if (runner.runPlatform.startsWith('darwin-')) globs.add('*-macos');
    else if (runner.runPlatform.startsWith('linux-')) globs.add('*-linux');
  }
  for (const name of targetNames) {
    if (name.startsWith('scriptc-cross-test-build-') || name.startsWith('go-cross-test-build-')) {
      if (name.endsWith('-apple-darwin')) globs.add('*-macos');
      else if (name.includes('-linux-')) globs.add('*-linux');
    }
  }
  return PLATFORM_TARGET_GLOBS.filter((glob) => globs.has(glob));
}

export function platformTargetGlobsForTest(targetNames: Iterable<string>): string[] {
  const names = [...targetNames];
  return PLATFORM_TARGET_GLOBS.filter((glob) => {
    const suffix = glob.startsWith('*') ? glob.slice(1) : glob;
    return names.some((name) => {
      if (name.endsWith(suffix)) return true;
      const parsed = parseTargetNamePlatform(name);
      if (parsed === null) return false;
      return (
        (suffix === '-macos' && parsed.targetFamily === 'macos') ||
        (suffix === '-linux' && parsed.targetFamily === 'linux')
      );
    });
  });
}

/**
 * Test seam: the architectures the macOS platform job must fan out over,
 * derived from the target names themselves so a repository that ships one
 * architecture renders one matrix leg. Each leg owns one architecture's
 * targets, which is what lets them build on separate runners: cargo takes an
 * exclusive lock on a package's whole `target/` directory, so same-runner
 * platform builds serialize no matter how many workers Nx is given.
 */
export function macosPlatformArchitecturesForTest(targetNames: Iterable<string>): string[] {
  const families = MACOS_PLATFORM_TARGET_GLOBS.map((glob) => glob.slice(1));
  const architectures = new Set<string>();
  for (const name of targetNames) {
    const parsed = parseTargetNamePlatform(name);
    if (parsed !== null && parsed.targetFamily === 'macos' && parsed.arch !== undefined) {
      architectures.add(parsed.arch);
      continue;
    }
    for (const family of families) {
      if (!name.endsWith(family)) {
        continue;
      }
      const architecture = name.slice(0, -family.length).split('-').pop();
      if (architecture) {
        architectures.add(architecture);
      }
    }
  }
  return [...architectures].sort((left, right) => left.localeCompare(right));
}

/** Test seam: what the stage flow deploys, and with which provider, from graph nodes. */
export function deployTargetInfoFromProjects(projects: WorkspaceProjects, stage: DeploymentStage): DeployTargetInfo {
  let exists = false;
  let provider: DeployTargetInfo['provider'];
  for (const project of Object.values(projects)) {
    const info = deployTargetInfoFromProject(project, stage);
    if (!info.exists) {
      continue;
    }
    exists = true;
    provider ??= info.provider;
  }
  return { exists, provider };
}

/** Test seam: whether any project in the graph carries the Nx tag. */
export function anyProjectHasTagForTest(projects: WorkspaceProjects, tag: string): boolean {
  return Object.values(projects).some((project) => project.tags?.includes(tag));
}

/**
 * A generated deploy job exists for the projects CI would actually deploy, which
 * is `stageDeploysProject` and nothing else — the same rule `smoo github-ci
 * nx-deploy` selects by, so the job and its selection cannot disagree. Reading
 * the target's presence instead would render a deploy job, with cloud
 * credentials, into a repository whose only wrangler manifests document a
 * Durable Object binding for a published library's consumers.
 *
 * The command is read for the PROVIDER only: which cloud CLI runs says which
 * credentials the job needs, and says nothing about whether CI runs it.
 */
function deployTargetInfoFromProject(project: NxProjectJson, stage: DeploymentStage): DeployTargetInfo {
  const deploy = project.targets?.deploy;
  if (!deploy || !stageDeploysProject(project.tags, stage)) {
    return { exists: false };
  }
  const command = deploy.options?.command ?? deploy.command;
  return { exists: true, provider: deployProvider(typeof command === 'string' ? command : '') };
}

function deployProvider(command: string): DeployTargetInfo['provider'] {
  return command.includes('wrangler ') ? 'cloudflare' : undefined;
}

function getCiRunsOn(github: PackageSmooGithub | undefined): string | string[] {
  const configured = github?.runsOn;
  if (configured === undefined) {
    return 'ubuntu-latest';
  }
  if (typeof configured === 'string') {
    return configured.length > 0 ? configured : 'ubuntu-latest';
  }
  const labels = configured.filter((label) => label.length > 0);
  return labels.length > 0 ? labels : 'ubuntu-latest';
}

function getMacosRunsOn(packageJson: PackageJson | null | undefined): string | string[] {
  const configured = packageJson?.smoo?.github?.macosRunsOn;
  if (configured === undefined) {
    return 'macos-latest';
  }
  if (typeof configured === 'string') {
    return configured.length > 0 ? configured : 'macos-latest';
  }
  const labels = configured.filter((label) => label.length > 0);
  return labels.length > 0 ? labels : 'macos-latest';
}
