import { spawn } from 'node:child_process';
import { appendFile, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { $ } from 'bun';
import typia from 'typia';
import {
  type GithubApiProcessResult,
  type GithubApiProcessRunner,
  githubCiApplyOutputs,
  githubCiNxRunMany,
  NodeGithubApiProcessRunner,
} from '../github-ci/index.js';
import { assertCollectedOutputsApplied } from '../github-ci/outputs.js';
import { assertNoConflictMarkers } from '../lib/conflict-markers.js';
import { withDevenvEnv } from '../lib/devenv.js';
import { describeRemoteHttpTimeout, remoteChild, RemoteHttpTimeoutError, remoteRequest } from '../lib/remote-http.js';
import {
  decode,
  printCommandOutput,
  run,
  runInteractiveCapturingStderr,
  runInteractiveStatus,
  runResult,
} from '../lib/run.js';
import {
  getWorkspacePackages,
  listPublicReleasePackages,
  listReleasePackages,
  readPackageJson,
  repositoryInfo,
} from '../lib/workspace.js';

export {
  assertPackedArtifact,
  type ReleasePackManifest,
  type ReleasePackOptions,
  type ReleasePackPackageEntry,
  releasePack,
  resolvePackClosure,
} from './pack.js';
export {
  assertPrivatePackage,
  checkPrivatePackage,
  isPrivatePackage,
  type NpmStatusOptions,
  npmPackageExists as npmPackageExistsOnRegistry,
  npmPublishedVersionExists as npmPublishedVersionExistsOnRegistry,
  type PrivateNpmRegistry,
  type PrivateNpmRegistryConfigError,
  type PrivateNpmRegistryConfigErrorKind,
  type PublishDestination,
  privateNpmPublishArgs,
  privateNpmTokenEnvForMode,
  privateNpmUserconfigContent,
  publishPrivateWithDiagnostics,
  type Result as PrivateNpmResult,
  requirePrivateNpmRegistry,
  resolvePrivateNpmRegistry,
  selectPublishDestination,
  selectRegistryForPackage,
  withPrivateNpmUserconfig,
} from './private-npm.js';

import type { ReleaseVersionMode } from '@smoothbricks/nx-plugin/managed-files/publish-workflow';
import {
  LINUX_PLATFORM_TARGET_GLOBS,
  PLATFORM_TARGET_GLOBS,
  RELEASE_CONFIGURATION,
} from '@smoothbricks/nx-plugin/workspace-config-policy';
import { ciApiContext } from '../github-ci/api.js';
import { type ProjectTargets, readProjectTargets } from '../nx/index.js';
import { npmDownloadState } from './await-download.js';
import {
  bootstrapNpmPackages,
  type BootstrapNpmPackagesOptions,
  NPM_BOOTSTRAP_DIST_TAG,
  NPM_BOOTSTRAP_VERSION,
} from './bootstrap-npm-packages.js';
import { gitRefExists, hasAnyReleaseTag, releaseCandidateShell } from './candidate-shell.js';
import { parseReleaseProjectSelection, releaseCandidatePackages, type ReleaseProjectSelection } from './candidates.js';
import {
  classifyReleaseBranchPush,
  collectOwnedReleaseTagRecords,
  divergedReleaseBranchMessage,
  type GitReleaseTagInfo,
  pendingReleaseTargets,
  RELEASE_BUMPS,
  RELEASE_COMMIT_SUBJECT,
  type ReleaseBump,
  releaseCommitProjects,
  releasedByCommit,
  type ReleasePackageInfo,
  releaseTag,
  releaseTagAliases,
  type ReleaseTagRecord as CoreReleaseTagRecord,
  type ReleaseTarget as CoreReleaseTarget,
} from './core.js';
import { dispatchRelease, publishRunFromDispatchOutput, type ReleaseDispatchShell } from './dispatch.js';
import {
  type DurableState,
  probeWithTransportRetry,
  requireDurableState,
  transportFailureDetail,
  undetermined,
} from './durable-state.js';
import { commitReleaseWithFirstReleases } from './first-release.js';
import { readPackageJsonAtRef } from './git-package-json.js';
import {
  createOrUpdateGithubRelease,
  DEPENDENCY_ONLY_RELEASE_NOTES,
  githubReleaseLookupStatus,
  importWorkspaceNx,
  renderNxProjectChangelogContents,
  withNxWorkspaceRoot,
} from './github-release.js';
import { NpmPublishCommandError, publishWithAuthDiagnostics } from './npm-auth.js';
import {
  bumpStableReleaseToNext,
  collectRepairPlatformOutputs,
  completeReleaseAtHead as completeReleaseAtHeadWithShell,
  deferRepairPackagesAwaitingIncomingFirstReleases,
  plannedReleasePackages,
  planReleaseVersion,
  prepareReleaseCandidate,
  type ReleaseCompletionShell,
  type ReleaseRepairOutputsShell,
  type ReleaseRepairShell,
  type ReleaseSummary,
  type ReleaseVersionPlan,
  repairPendingTargets,
  runReleaseTag,
  runReleaseVersion,
} from './orchestration.js';
import { packReleaseTarball, runReleaseCheckGate } from './pack.js';
import {
  assertPrivatePackage,
  npmPackageExists as npmPackageExistsOnRegistry,
  npmPublishedVersionExists as npmPublishedVersionExistsOnRegistry,
  privateNpmPublishArgs,
  type PrivateNpmRegistry,
  privateNpmTokenEnvForMode,
  publishPrivateWithDiagnostics,
  type Result,
  selectPublishDestination,
  selectRegistryForPackage,
  withPrivateNpmUserconfig,
} from './private-npm.js';
import { releaseNeeds } from './release-needs.js';
import { retagUnpublished, type RetagUnpublishedTagUpdate } from './retag-unpublished.js';
import {
  type CiForgeContext,
  forgejoAuthHeaders,
  forgejoReleaseLookupStatus,
  resolveSourceReleaseEndpoint,
  resolveSourceRepository,
  type SourceReleaseEndpoint,
  sourceReleaseTokenEnvNames,
  sourceReleaseUrl,
  type SourceRepository,
} from './source-release.js';

export interface ReleaseVersionOptions {
  bump: string;
  /** Blank selects the changed set; `all` releases every owned package; a list releases those projects. */
  projects?: string;
  dryRun?: boolean;
  githubOutput?: string;
}

export interface ReleaseTagOptions {
  dryRun?: boolean;
}

export interface ReleasePublishOptions {
  bump: string;
  dryRun?: boolean;
  prebuilt?: string[];
}

export interface ReleaseRepairPendingOptions {
  dryRun?: boolean;
  /** Directory holding release-head and release-state.bundle for the release arriving in this run. */
  incomingReleaseState?: string;
  /** Comma-separated collected-output roots, one per platform matrix leg. */
  platformOutputs?: string;
  /** Directory of prebuilt repair outputs (`build`, optional `linux`, `project-targets.json`) grouped by release SHA. */
  repairOutputs?: string;
  ref?: string;
}

export interface ReleasePlatformOutputsOptions {
  bump: string;
  /** Same selector as `release version`. */
  projects?: string;
  githubOutput?: string;
  output: string;
  /** Optional directory where repair `build` (and optional Linux) outputs are collected alongside platform repairs. */
  repairOutputs?: string;
  /** Optional comma-separated Linux platform target globs to collect into `repairOutputs` (e.g. `*-linux`). */
  repairLinuxTargets?: string;
  ref?: string;
  targets: string;
}

export interface ReleaseRepairOutputsOptions {
  /** Output directory where repair `build` (and optional Linux) outputs are collected by release SHA. */
  output: string;
  /** Optional comma-separated Linux platform target globs to collect alongside `build` (e.g. `*-linux`). */
  linuxTargets?: string;
  ref?: string;
}

interface RepairOutputsManifestEntry {
  sha: string;
  hasLinuxOutputs: boolean;
  releaseCheckVerified: boolean;
}

interface RepairOutputsManifest {
  version: 1;
  targets: RepairOutputsManifestEntry[];
}

const parseRepairOutputsManifestText = typia.json.createIsParse<RepairOutputsManifest>();
const parseProjectTargetsText = typia.json.createIsParse<ProjectTargets[]>();

export interface ReleaseTrustPublisherOptions {
  dryRun?: boolean;
  bootstrap?: boolean;
  bootstrapOtp?: string;
  skipLogin?: boolean;
  packages?: string[];
}

export interface ReleaseBootstrapNpmPackagesOptions {
  dryRun?: boolean;
  skipLogin?: boolean;
  otp?: string;
  packages?: string[];
}

export interface ReleaseRetagUnpublishedOptions {
  tags: string[];
  to?: string;
  push?: boolean;
  dispatch?: boolean;
  dryRun?: boolean;
  remote?: string;
  branch?: string;
}

export async function releaseVersion(root: string, options: ReleaseVersionOptions): Promise<void> {
  const bump = releaseBumpArg(options.bump);
  const packages = releasePackages(root);
  const selection = parseReleaseProjectSelection(
    options.projects,
    packages.map((pkg) => pkg.projectName),
  );
  const result = await runReleaseVersion(
    {
      releasePackagesAtHead: () => releasePackagesAtHead(root, packages),
      releaseVersionPackages: async () =>
        releaseCandidatePackages(await releaseCandidateShell(root), packages, selection),
      hasReleaseTag: (pkg) => hasAnyReleaseTag(root, pkg.projectName),
      gitHead: () => gitHead(root),
      versionRelease: (plan, dryRun) => versionRelease(root, plan, dryRun),
      assertCleanGitTree: () => assertCleanGitTree(root),
    },
    { bump, dryRun: options.dryRun === true },
  );
  if (result.mode === 'complete') {
    console.log(
      `HEAD is already the release target for ${packageSummary(result.packages)}; the workflow builds it and publish completes any missing durable state.`,
    );
  } else if (result.mode === 'none') {
    console.log('Nx did not create a release commit; no release needed.');
  } else if (result.mode === 'dry-run') {
    await writeReleasePreviewSummary(root, packages, result.packages);
  }
  await writeReleaseGithubOutput(options.githubOutput, result.packages, result.mode);
}

/**
 * Create the release tags for the release commit at HEAD. Separate from
 * `smoo release version` on purpose: versioning runs in every release-candidate
 * job (Linux plus one macOS leg per architecture) before the tree has been
 * built, linted, and tested, so it must not write refs that outlive a red
 * candidate. Only the publishing job tags, and only just before it publishes.
 */
export async function releaseCreateTags(root: string, options: ReleaseTagOptions): Promise<void> {
  const packages = releasePackages(root);
  const result = await runReleaseTag(
    {
      releasePackagesAtHead: () => releasePackagesAtHead(root, packages),
      ensureLocalReleaseTags: (releasePackages) => ensureLocalReleaseTags(root, releasePackages),
    },
    { dryRun: options.dryRun === true },
  );
  if (result.status === 'no-release') {
    console.log('No release commit at HEAD; no release tags to create.');
    return;
  }
  const tags = result.packages.map((pkg) => releaseTag(pkg)).join(', ');
  console.log(result.status === 'dry-run' ? `Would create release tags ${tags}.` : `Created release tags ${tags}.`);
}

export async function releasePublish(root: string, options: ReleasePublishOptions): Promise<void> {
  // Never publish a tree carrying unresolved conflict markers (e.g. a merged
  // review branch that still had markers). Enforced here so every smoo-managed
  // repo's template publish step inherits it. See `smoo pr resolve`.
  await assertNoConflictMarkers({ runResult }, root, 'publish');
  const bump = releaseBumpArg(options.bump);
  const packages = await releasePackagesAtHead(root, releasePackages(root));
  if (packages.length === 0) {
    if (bump === 'auto') {
      if (options.dryRun === true) {
        console.log(
          'No release tags found at HEAD because dry-run versioning does not create release commits or tags.',
        );
        return;
      }
      console.log('No release tags found at HEAD; no release to publish.');
      const summary: ReleaseSummary<ReleasePackage> = {
        sha: await gitHead(root),
        dryRun: false,
        packages,
        pushed: false,
        published: [],
        alreadyPublished: [],
        githubReleases: [],
        githubReleaseLinks: [],
        rerunRequired: false,
        noRelease: true,
      };
      await writeReleaseSummary(summary);
      return;
    }
    throw new Error('No release tags found at HEAD for current package versions. Run smoo release version first.');
  }
  const summary = await completeReleaseAtHeadWithShell(
    releaseCompletionShell(root, options.prebuilt),
    packages,
    options.dryRun === true,
    await newerCommitsRemain(root),
  );
  await writeReleaseSummary(summary);
  const bumpedPackages = await bumpStableReleaseToNext(
    releaseNextShell(root),
    packages,
    options.dryRun === true,
    summary.rerunRequired,
  );
  if (bumpedPackages.length > 0) {
    console.log(`Prepared next prerelease for ${packageSummary(bumpedPackages)}.`);
  }
}

/**
 * One root per platform matrix leg. Legs upload separate artifacts, so the
 * repair inputs arrive as a list rather than a single directory.
 */
export function platformOutputRoots(root: string, platformOutputs: string | undefined): string[] {
  return (platformOutputs ?? '')
    .split(',')
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0)
    .map((entry) => resolve(root, entry));
}

const REPAIR_LABEL = 'Repair pending releases';
const PLATFORM_OUTPUTS_LABEL = 'Release platform outputs';

export async function releaseRepairPending(root: string, options: ReleaseRepairPendingOptions): Promise<void> {
  const repairRef = await fetchReleaseRepairRef(root, REPAIR_LABEL, options.ref);
  const restoreRef = options.ref ? await gitHead(root) : repairRef;
  console.log(`${REPAIR_LABEL}: planning from ${repairRef}.`);
  const discoveredTargets = await listPendingReleaseTargets(root, repairRef, REPAIR_LABEL);
  const incomingFirstReleases = await readIncomingFirstReleaseNames(root, options.incomingReleaseState);
  const targets: ReleaseTarget[] = [];
  for (const target of discoveredTargets) {
    if (incomingFirstReleases.size === 0) {
      targets.push(target);
      continue;
    }
    const depsByName = await runtimeDepsAtRef(root, target.sha, target.npmPackages);
    const { target: remaining, deferred } = deferRepairPackagesAwaitingIncomingFirstReleases(
      target,
      depsByName,
      incomingFirstReleases,
    );
    if (deferred.length > 0) {
      console.log(
        `${REPAIR_LABEL}: deferring ${packageSummary(deferred)} at ${target.sha.slice(0, 7)} until incoming first release (${[...incomingFirstReleases].sort().join(', ')}) publishes in this run.`,
      );
    }
    if (remaining !== null) {
      targets.push(remaining);
    }
  }
  logPendingReleaseTargets(targets, REPAIR_LABEL);
  const platformOutputs = platformOutputRoots(root, options.platformOutputs);
  const repairOutputsRoot = options.repairOutputs ? resolve(root, options.repairOutputs) : undefined;
  const repairManifest = repairOutputsRoot ? await readRepairOutputsManifest(repairOutputsRoot) : undefined;
  const summaries = await repairPendingTargets(
    releaseRepairShell(root, platformOutputs, repairOutputsRoot, repairManifest),
    targets,
    restoreRef,
    options.dryRun === true,
    { prebuiltRepairs: repairOutputsRoot !== undefined },
  );
  await writeRepairSummary(summaries, options.dryRun === true);
}

async function readIncomingFirstReleaseNames(root: string, stateDir: string | undefined): Promise<ReadonlySet<string>> {
  if (!stateDir) return new Set();
  const dir = resolve(root, stateDir);
  const headPath = join(dir, 'release-head');
  const bundlePath = join(dir, 'release-state.bundle');
  let incomingSha: string;
  try {
    incomingSha = (await readFile(headPath, 'utf8')).trim();
  } catch {
    return new Set();
  }
  if (!incomingSha) return new Set();
  const fetched = await runResult('git', ['fetch', '--no-tags', bundlePath, 'HEAD'], root);
  if (fetched.exitCode !== 0) return new Set();
  const names = new Set<string>();
  for (const pkg of releasePackages(root)) {
    const version = await packageVersionAtRef(root, pkg.path, incomingSha, pkg.name);
    if (version && !version.includes('-') && !(await hasAnyReleaseTag(root, pkg.projectName))) {
      names.add(pkg.name);
    }
  }
  return names;
}

async function runtimeDepsAtRef(
  root: string,
  ref: string,
  packages: readonly ReleasePackage[],
): Promise<Map<string, string[]>> {
  const depsByName = new Map<string, string[]>();
  for (const pkg of packages) {
    const parsed = await readPackageJsonAtRef(root, ref, pkg.path, pkg.name);
    if (!parsed) continue;
    depsByName.set(pkg.name, [
      ...Object.keys(parsed.dependencies ?? {}),
      ...Object.keys(parsed.optionalDependencies ?? {}),
    ]);
  }
  return depsByName;
}

export async function releaseCollectPlatformOutputs(
  root: string,
  options: ReleasePlatformOutputsOptions,
): Promise<void> {
  const restoreRef = await gitHead(root);
  const releaseRef = await fetchReleaseRepairRef(root, PLATFORM_OUTPUTS_LABEL, options.ref);
  const packages = releasePackages(root);
  const packagesAtHead = await releasePackagesAtHead(root, packages);
  const bump = releaseBumpArg(options.bump);
  const selection = parseReleaseProjectSelection(
    options.projects,
    packages.map((pkg) => pkg.projectName),
  );
  const currentPackages =
    packagesAtHead.length > 0 ? packagesAtHead : await releasePlatformPackages(root, packages, bump, selection);
  console.log(
    currentPackages.length === 0
      ? `${PLATFORM_OUTPUTS_LABEL}: no current release packages selected.`
      : `${PLATFORM_OUTPUTS_LABEL}: building current outputs for ${packageSummary(currentPackages)}.`,
  );
  const outputRoot = resolve(root, options.output);
  // This job already committed its own version bump, so its HEAD is a coordinate
  // only it knows. The publishing job validates these outputs against the
  // dispatch commit, the one identity every producer shares -- including each
  // architecture of a matrix producer, whose legs each commit separately.
  const currentSourceSha = options.ref ? await gitSha(root, options.ref) : await gitHead(root);
  const currentRuns = await githubCiNxRunMany(root, {
    targets: options.targets,
    projects: releasePackageProjects(currentPackages),
    configuration: RELEASE_CONFIGURATION,
    collectOutputs: join(outputRoot, 'current'),
    collectOutputsSourceSha: currentSourceSha,
    allowEmptyProjects: true,
  });

  // Build repair outputs for every still-incomplete release alongside the current
  // one on this producer runner; nothing is published or mutated remotely here.
  console.log(`${PLATFORM_OUTPUTS_LABEL}: planning repair outputs from ${releaseRef}.`);
  const targets = await listPendingReleaseTargets(root, releaseRef, PLATFORM_OUTPUTS_LABEL);
  logPendingReleaseTargets(targets, PLATFORM_OUTPUTS_LABEL);
  const repairOutputRoot = options.repairOutputs ? resolve(root, options.repairOutputs) : undefined;
  const repairEntries: RepairOutputsManifestEntry[] = [];
  await collectRepairPlatformOutputs(
    releaseRepairOutputsShell(root, {
      platformTargets: options.targets,
      platformOutputRoot: join(outputRoot, 'repairs'),
      repairOutputRoot,
      repairLinuxTargets: options.repairLinuxTargets,
      recordedEntries: repairEntries,
    }),
    targets,
    restoreRef,
  );
  if (repairOutputRoot) {
    await writeRepairOutputsManifest(repairOutputRoot, repairEntries);
  }
  if (options.githubOutput) {
    const projects = [
      ...new Set(currentRuns.runs.flatMap((run) => run.projects.map((project) => project.project))),
    ].sort((left, right) => left.localeCompare(right));
    await appendFile(options.githubOutput, `projects=${projects.join(',')}\n`);
  }
}

export async function releaseCollectRepairOutputs(root: string, options: ReleaseRepairOutputsOptions): Promise<void> {
  const restoreRef = await gitHead(root);
  const releaseRef = await fetchReleaseRepairRef(root, REPAIR_LABEL, options.ref);
  console.log(`${REPAIR_LABEL}: planning prebuilt Linux repair outputs from ${releaseRef}.`);
  const targets = await listPendingReleaseTargets(root, releaseRef, REPAIR_LABEL);
  logPendingReleaseTargets(targets, REPAIR_LABEL);
  const repairOutputRoot = resolve(root, options.output);
  const repairEntries: RepairOutputsManifestEntry[] = [];
  await collectRepairPlatformOutputs(
    releaseRepairOutputsShell(root, {
      repairOutputRoot,
      repairLinuxTargets: options.linuxTargets,
      recordedEntries: repairEntries,
    }),
    targets,
    restoreRef,
  );
  await writeRepairOutputsManifest(repairOutputRoot, repairEntries);
}

export async function releaseTrustPublisher(root: string, options: ReleaseTrustPublisherOptions): Promise<void> {
  const repository = githubRepositoryFromRootPackage(root);
  const workflow = 'publish.yml';
  await configureTrustedPublishers(
    {
      repository,
      workflow,
      listReleasePackages: () => listPublicReleasePackages(root),
      packageExists: (name) => npmPackageExists(root, name),
      bootstrapNpmPackages: (bootstrapOptions) =>
        bootstrapNpmPackages(
          {
            listReleasePackages: () => listPublicReleasePackages(root),
            packageExists: (name) => npmPackageExists(root, name),
            packageVersionExists: (name, version) => npmVersionExists(root, name, version),
            login: () => runNpm(root, ['login', '--auth-type=web']),
            publishPlaceholder: (pkg, env) => publishPlaceholderPackage(root, pkg, env),
            wait: delay,
            log: (message) => console.log(message),
          },
          bootstrapOptions,
        ),
      trustPublisher: (pkg, dryRun, env) =>
        runNpmTrust(root, npmTrustGithubArgs(pkg.name, repository, workflow, dryRun), env),
      trustedPublishers: (pkg) => listTrustedPublishers(root, pkg),
      login: () => runNpm(root, ['login', '--auth-type=web']),
      log: (message) => console.log(message),
      error: (message) => console.error(message),
    },
    options,
  );
}

export function npmTrustGithubArgs(
  packageName: string,
  repository: string,
  workflow: string,
  dryRun: boolean,
): string[] {
  const args = ['trust', 'github', packageName, '--file', workflow, '--repo', repository, '--allow-publish', '--yes'];
  if (dryRun) {
    args.push('--dry-run');
  }
  return args;
}

export interface TrustPublisherShell<Package extends ReleasePackageInfo = ReleasePackageInfo> {
  repository: string;
  workflow: string;
  listReleasePackages(): Package[];
  packageExists(name: string): Promise<boolean>;
  bootstrapNpmPackages(options: BootstrapNpmPackagesOptions): Promise<Package[]>;
  trustPublisher(pkg: Package, dryRun: boolean, env?: Record<string, string>): Promise<TrustPublisherResult>;
  trustedPublishers(pkg: Package): Promise<TrustedPublisherLookup>;
  login(): Promise<void>;
  log(message: string): void;
  error(message: string): void;
}

export type TrustPublisherResult = 'configured' | 'already-configured';

export interface TrustedPublisher {
  id: string;
  type: string;
  file?: string;
  repository?: string;
}

export interface NpmTrustAccessDenied {
  readonly status: 'access-denied';
  readonly identity: string;
  readonly owners: string;
}

export type TrustedPublisherLookup = TrustedPublisher[] | NpmTrustAccessDenied;

export async function configureTrustedPublishers<Package extends ReleasePackageInfo>(
  shell: TrustPublisherShell<Package>,
  options: ReleaseTrustPublisherOptions,
): Promise<void> {
  const packages = shell.listReleasePackages();
  const selectedPackages = selectedTrustPublisherPackages(packages, options.packages ?? []);
  if (selectedPackages.length === 0) {
    throw new Error('No owned release packages found.');
  }

  if (options.bootstrap) {
    await shell.bootstrapNpmPackages({
      dryRun: options.dryRun === true,
      skipLogin: options.skipLogin === true,
      otp: options.bootstrapOtp,
      packages: options.packages ?? [],
    });
  }

  if (!options.dryRun) {
    const packageStates = await Promise.all(
      selectedPackages.map(async (pkg) => ((await shell.packageExists(pkg.name)) ? null : pkg.name)),
    );
    const missingPackages = packageStates.filter((name) => name !== null);
    if (missingPackages.length > 0) {
      throw new Error(
        'npm trusted publishing can only be configured after packages exist on the registry. ' +
          'Run smoo release trust-publisher --bootstrap locally. ' +
          `Missing packages: ${missingPackages.join(', ')}`,
      );
    }
  }

  const failedPackages: string[] = [];
  for (const pkg of selectedPackages) {
    if (!options.dryRun) {
      const trustedPublishers = await trustedPublishersWithOwnerLogin(shell, pkg);
      if (hasMatchingGithubTrustedPublisher(trustedPublishers, shell.repository, shell.workflow)) {
        shell.log(`${pkg.name}: npm trusted publisher is already configured; skipping.`);
        continue;
      }
      if (trustedPublishers.length > 0) {
        throw new Error(
          `${pkg.name}: npm trusted publisher exists but does not match GitHub Actions ${shell.repository}/${shell.workflow}. ` +
            'Use npm trust list to inspect it and npm trust revoke --id <trust-id> before reconfiguring.',
        );
      }
    }

    shell.log(`${pkg.name}: trusting GitHub Actions ${shell.repository}/${shell.workflow}`);
    while (true) {
      try {
        const result = await shell.trustPublisher(pkg, options.dryRun === true);
        if (result === 'already-configured') {
          shell.log(`${pkg.name}: npm trusted publisher is already configured; skipping.`);
        }
        break;
      } catch (error) {
        shell.error(`${pkg.name}: npm trusted publisher setup failed.`);
        shell.error(error instanceof Error ? error.message : String(error));
        if (!options.dryRun) {
          shell.error('npm owns trusted publishing authentication. Complete the npm browser challenge, then retry.');
        }
        if (options.dryRun) {
          failedPackages.push(pkg.name);
          break;
        }
        shell.error('Retrying this package. Press Ctrl-C to stop.');
      }
    }
  }
  if (failedPackages.length > 0) {
    shell.error(`Trusted publishing was not configured for: ${failedPackages.join(', ')}`);
  }
}

async function trustedPublishersWithOwnerLogin<Package extends ReleasePackageInfo>(
  shell: TrustPublisherShell<Package>,
  pkg: Package,
): Promise<TrustedPublisher[]> {
  let result = await shell.trustedPublishers(pkg);
  if (Array.isArray(result)) {
    return result;
  }

  shell.error(
    `${pkg.name}: npm trust access denied for npm account "${result.identity}". ` +
      `npm trust requires package write access. Package owners:\n${result.owners}`,
  );
  shell.log(`${pkg.name}: opening npm browser login. Sign in as a listed package owner, then return here.`);
  await shell.login();

  result = await shell.trustedPublishers(pkg);
  if (Array.isArray(result)) {
    return result;
  }
  throw new Error(
    `${pkg.name}: npm trust access denied for npm account "${result.identity}". ` +
      `npm trust requires package write access. Package owners:\n${result.owners}\n` +
      'npm browser login completed, but the selected account still cannot manage this package.',
  );
}

function selectedTrustPublisherPackages<Package extends ReleasePackageInfo>(
  packages: Package[],
  selections: string[],
): Package[] {
  if (selections.length === 0) {
    return packages;
  }
  const byName = new Map(packages.map((pkg) => [pkg.name, pkg]));
  const selected: Package[] = [];
  const unknown: string[] = [];
  for (const name of selections) {
    const pkg = byName.get(name);
    if (pkg) {
      selected.push(pkg);
    } else {
      unknown.push(name);
    }
  }
  if (unknown.length > 0) {
    throw new Error(`Unknown owned release package selection: ${unknown.join(', ')}`);
  }
  return selected;
}

function hasMatchingGithubTrustedPublisher(
  trustedPublishers: TrustedPublisher[],
  repository: string,
  workflow: string,
): boolean {
  return trustedPublishers.some(
    (trustedPublisher) =>
      trustedPublisher.type === 'github' &&
      trustedPublisher.repository === repository &&
      trustedPublisher.file === workflow,
  );
}

export async function releaseBootstrapNpmPackages(
  root: string,
  options: ReleaseBootstrapNpmPackagesOptions,
): Promise<void> {
  await bootstrapNpmPackages(
    {
      listReleasePackages: () => listPublicReleasePackages(root),
      packageExists: (name) => npmPackageExists(root, name),
      packageVersionExists: (name, version) => npmVersionExists(root, name, version),
      login: () => runNpm(root, ['login', '--auth-type=web']),
      publishPlaceholder: (pkg, env) => publishPlaceholderPackage(root, pkg, env),
      wait: delay,
      log: (message) => console.log(message),
    },
    {
      dryRun: options.dryRun === true,
      skipLogin: options.skipLogin === true,
      otp: options.otp,
      packages: options.packages ?? [],
    },
  );
}

export async function releaseRetagUnpublished(root: string, options: ReleaseRetagUnpublishedOptions): Promise<void> {
  const toRef = options.to ?? 'HEAD';
  const dispatch = options.dispatch === true;
  const push = options.push === true || dispatch;
  const branch = options.branch ?? (await releaseBranch(root));
  const remote = options.remote ?? (push ? await releaseRemote(root, branch) : 'origin');
  await retagUnpublished(releaseRetagShell(root, remote), {
    tags: options.tags,
    toRef,
    push,
    dispatch,
    dryRun: options.dryRun === true,
    branch,
    workflow: 'publish.yml',
  });
}

export interface ReleaseDispatchCommandOptions {
  bump?: string;
  projects?: string;
  dryRun?: boolean;
  remote?: string;
  branch?: string;
  wait?: boolean;
}

/** `smoo release dispatch`: start `publish.yml` on the release branch without holding any local `cowshed land-turn`. */
export async function releaseDispatch(root: string, options: ReleaseDispatchCommandOptions): Promise<void> {
  const source = resolveSourceRepository(root);
  if (source.kind !== 'github') {
    throw new Error(
      `smoo release dispatch supports GitHub Actions runs only; this repository's source is ${source.kind}.`,
    );
  }
  const branch = options.branch ?? (await releaseBranch(root));
  const remote = options.remote ?? (await releaseRemote(root, branch));
  await dispatchRelease(releaseDispatchShell(root, remote, `${source.owner}/${source.repo}`), {
    workflow: 'publish.yml',
    remote,
    branch,
    inputs: { bump: releaseBumpArg(options.bump), projects: options.projects ?? '', dryRun: options.dryRun === true },
    wait: options.wait,
  });
}

export async function printReleaseState(root: string): Promise<void> {
  console.log(JSON.stringify(await getReleaseState(root), null, 2));
}

interface ReleaseState {
  packages: { name: string; version: string; published: boolean }[];
  allPublished: boolean;
}

type ReleasePackage = ReturnType<typeof listReleasePackages>[number];
const releasePreviewChangelogs = new Map<string, string>();

type ReleaseTarget = CoreReleaseTarget<ReleasePackage>;
type ReleaseTagRecord = CoreReleaseTagRecord<ReleasePackage>;

async function getReleaseState(root: string): Promise<ReleaseState> {
  return getReleaseStateForPackages(root, listReleasePackages(root));
}

async function getReleaseStateForPackages(root: string, packages: ReleasePackage[]): Promise<ReleaseState> {
  const states = await Promise.all(
    packages.map(async (pkg) => {
      const published = await npmVersionExists(root, pkg.name, pkg.version);
      return { name: pkg.name, version: pkg.version, published };
    }),
  );
  return { packages: states, allPublished: states.every((state) => state.published) };
}

async function listUnpublishedPackages(root: string, packages: ReleasePackage[]): Promise<ReleasePackage[]> {
  const states = await Promise.all(
    packages.map(async (pkg) => ({ pkg, published: await npmVersionExists(root, pkg.name, pkg.version) })),
  );
  return states.filter((state) => !state.published).map((state) => state.pkg);
}

async function publishPackedPackage(
  root: string,
  pkg: ReleasePackage,
  tag: string,
  dryRun: boolean,
  options: { skipReleaseCheck?: boolean } = {},
): Promise<void> {
  const destination = selectPublishDestination(root, pkg);
  if (destination.kind === 'private') {
    assertPrivatePackage(pkg, destination.registry);
    await publishPrivatePackedPackage(root, pkg, tag, dryRun, destination.registry, options);
    return;
  }
  // Public trusted publishing requires the package's publisher binding to
  // exist first. Token-authenticated private registries create it on publish.
  if (!dryRun && !(await npmPackageExists(root, pkg.name))) {
    throw new Error(missingNpmPackagePublishGuidance(pkg));
  }
  // npm CLI owns authentication here: trusted publishing OIDC when configured.
  // Bun still produces the tarball so workspace:* dependencies are resolved the
  // same way smoo validates packed packages before release. Preflight the
  // provenance argv against RUNNER_ENVIRONMENT before packing or contacting npm:
  // npmjs accepts --provenance only from github-hosted GitHub Actions runners.
  const args = ['publish', '--access', 'public', '--tag', tag, '--provenance'];
  if (dryRun) {
    args.push('--dry-run');
  }
  await publishWithAuthDiagnostics(
    pkg,
    {
      publish: async () => {
        const { tarball, cleanup } = await packReleaseTarball(root, pkg, options);
        try {
          await runNpmPublish(root, ['publish', tarball, ...args.slice(1)]);
        } finally {
          await cleanup();
        }
      },
      versionExists: () => npmVersionExists(root, pkg.name, pkg.version),
      log: (message) => console.log(message),
      error: (message) => console.error(message),
      appendSummary: async (markdown) => {
        const summaryPath = process.env.GITHUB_STEP_SUMMARY;
        if (summaryPath) {
          await appendFile(summaryPath, `${markdown}\n\n`);
        }
      },
    },
    {
      tokenPresent: npmAuthTokenPresent(),
      repository: githubRepositoryFromRootPackage(root),
      npmArgs: args,
      env: {
        GITHUB_ACTIONS: process.env.GITHUB_ACTIONS,
        RUNNER_ENVIRONMENT: process.env.RUNNER_ENVIRONMENT,
      },
    },
  );
}

/**
 * Private publish: the resolved literal registry travels in the tarball's
 * publishConfig through the temporary publish-manifest transform (workspace
 * bytes restored afterwards); auth rides a mode0600 userconfig holding only
 * `${TOKEN_ENV}` references. Restricted access, explicit --registry, no npmjs
 * provenance or trusted-publisher repair. Direct publication without declared
 * configuration is refused by selectRegistryForPackage before any pack.
 */
async function publishPrivatePackedPackage(
  root: string,
  pkg: ReleasePackage,
  tag: string,
  dryRun: boolean,
  registry: PrivateNpmRegistry,
  options: { skipReleaseCheck?: boolean } = {},
): Promise<void> {
  const { tarball, cleanup } = await packReleaseTarball(root, pkg, {
    publishConfigRegistry: registry.registry,
    skipReleaseCheck: options.skipReleaseCheck,
  });
  try {
    const args = privateNpmPublishArgs(tarball, tag, registry);
    if (dryRun) {
      args.push('--dry-run');
    }
    await withPrivateNpmUserconfig(registry, 'publish', async (userconfig) => {
      await publishPrivateWithDiagnostics(
        pkg,
        {
          publish: () =>
            runNpm(root, args, {
              NPM_CONFIG_USERCONFIG: userconfig,
              // Env config outranks a committed project `.npmrc` auth line; see
              // npmStatusEnv in private-npm.ts for why that matters here.
              [`npm_config_${registry.authKey}`]: process.env[privateNpmTokenEnvForMode(registry, 'publish')] ?? '',
            }),
          // The open publish userconfig already authenticates this registry,
          // so the failure probe reuses it. Opening a second read-mode
          // userconfig here demanded a read credential the publishing job need
          // not carry, and it failed *inside* the publish failure path, hiding
          // the publish diagnostic behind a missing-credential error.
          versionExists: () =>
            npmPublishedVersionExistsOnRegistry(root, pkg.name, pkg.version, {
              registry: registry.registry,
              userconfig,
              credential: { authKey: registry.authKey, tokenEnv: privateNpmTokenEnvForMode(registry, 'publish') },
            }),
          log: (message) => console.log(message),
          error: (message) => console.error(message),
          appendSummary: async (markdown) => {
            const summaryPath = process.env.GITHUB_STEP_SUMMARY;
            if (summaryPath) {
              await appendFile(summaryPath, `${markdown}\n\n`);
            }
          },
        },
        registry,
      );
    });
  } finally {
    await cleanup();
  }
}

function npmAuthTokenPresent(): boolean {
  return Boolean(process.env.NODE_AUTH_TOKEN || process.env.NPM_TOKEN || process.env.NPM_CONFIG_USERCONFIG);
}

async function publishPlaceholderPackage(
  root: string,
  pkg: ReleasePackage,
  env?: Record<string, string>,
): Promise<void> {
  const tempDir = await mkdtemp(join(tmpdir(), 'smoo-npm-bootstrap-'));
  try {
    await writeFile(
      join(tempDir, 'package.json'),
      `${JSON.stringify(
        {
          name: pkg.name,
          version: NPM_BOOTSTRAP_VERSION,
          description: `Bootstrap placeholder for ${pkg.name}. Real releases are published by SmoothBricks CI.`,
          license: pkg.json.license ?? 'UNLICENSED',
          repository: pkg.json.repository,
          publishConfig: { access: 'public' },
        },
        null,
        2,
      )}\n`,
    );
    await writeFile(
      join(tempDir, 'README.md'),
      `# ${pkg.name}\n\nThis is a bootstrap placeholder. Real package versions are published by SmoothBricks release automation.\n`,
    );
    await runNpm(root, ['publish', tempDir, '--access', 'public', '--tag', NPM_BOOTSTRAP_DIST_TAG], env);
  } finally {
    await rm(tempDir, { recursive: true, force: true });
  }
}

function releasePackages(root: string): ReleasePackage[] {
  const packages = listReleasePackages(root);
  if (packages.length === 0) {
    throw new Error('No owned release packages found.');
  }
  return packages;
}

function releasePackageProjects(packages: ReleasePackage[]): string {
  return packages.map((pkg) => pkg.projectName).join(',');
}

async function releasePlatformPackages(
  root: string,
  packages: ReleasePackage[],
  bump: string,
  selection: ReleaseProjectSelection,
): Promise<ReleasePackage[]> {
  const candidates = await releaseCandidatePackages(await releaseCandidateShell(root), packages, selection);
  if (candidates.length === 0) {
    return [];
  }
  // Nx may version additional reverse dependents, so use its dry-run result rather than only the direct candidates.
  const plan = await planReleaseVersion(
    { hasReleaseTag: (pkg) => hasAnyReleaseTag(root, pkg.projectName) },
    candidates,
    bump,
  );
  return plannedReleasePackages(plan, await runNxReleaseVersionPreview(root, plan));
}

async function versionRelease(
  root: string,
  plan: ReleaseVersionPlan<ReleasePackage>,
  dryRun: boolean,
): Promise<ReleasePackage[]> {
  for (const pkg of plan.firstReleases) {
    console.log(
      `First release of ${pkg.name}: no ${pkg.projectName}@* release tag exists, so --bump auto publishes it as ${pkg.version}.`,
    );
  }
  if (dryRun) {
    return runNxReleaseVersionPreview(root, plan);
  }

  // Nx computes and stages version mutations for tagged packages, and smoo writes
  // the single release commit listing every Nx-versioned package plus any first
  // releases. Tagging is deliberately withheld: `smoo release tag` creates tags
  // once, in the publishing job, after Build, Lint, and Unit Tests pass.
  const versionedByNx = plan.nx.length === 0 ? [] : await executeNxVersion(root, nxVersionRun(plan));
  if (versionedByNx.length > 0 || plan.firstReleases.length > 0) {
    await commitReleaseWithFirstReleases(root, plan.firstReleases, versionedByNx);
  }
  return versionedByNx;
}

/**
 * The `nx release version` run a plan asks of Nx. The real run and the dry run
 * share this shape so the preview cannot report what `smoo release version`
 * would not write. Nx always stages without committing so smoo writes one
 * release commit that records every Nx-versioned package (including zero-diff
 * packages whose manifest already matched the derived version) and every first
 * release.
 */
interface NxVersionRun {
  specifier: string | undefined;
  projects: string[];
  gitCommit: boolean;
  stageChanges: boolean;
}

function nxVersionRun(plan: ReleaseVersionPlan<ReleasePackage>): NxVersionRun {
  return {
    specifier: plan.bump === 'auto' ? undefined : plan.bump,
    projects: plan.nx.map((pkg) => pkg.projectName),
    gitCommit: false,
    stageChanges: true,
  };
}

async function executeNxVersion(root: string, run: NxVersionRun): Promise<ReleasePackage[]> {
  return withNxWorkspaceRoot(root, async () => {
    const { createAPI } = await importWorkspaceNx(root, 'src/command-line/release/version.js');
    const result = await createAPI(
      {},
      false,
    )({
      specifier: run.specifier,
      projects: run.projects,
      gitCommit: false,
      stageChanges: true,
      gitTag: false,
      gitPush: false,
      dryRun: false,
      verbose: true,
    });
    const packagesByProject = new Map(releasePackages(root).map((pkg) => [pkg.projectName, pkg]));
    return Object.entries(result.projectsVersionData).flatMap(([projectName, data]) => {
      const pkg = packagesByProject.get(projectName);
      return pkg && data.newVersion ? [{ ...pkg, version: data.newVersion }] : [];
    });
  });
}

/**
 * `nx release` in a child process, bound to `root` exactly as the in-process
 * preview is (`withNxWorkspaceRoot`). Nx reads each project's commits through
 * `git log --relative=<workspace root relative to git's top level>` and takes
 * the workspace root from an inherited `NX_WORKSPACE_ROOT_PATH`. When the shell
 * names this tree by another path -- CI's devenv exports the stable bind mount
 * of the checkout while the step runs in the checkout itself -- that relative
 * path leaves the repository, git lists no file for any commit, and Nx reports
 * "No changes" for every project the preview planned a bump for. `root` is the
 * top level git reports from the child's cwd, so the relative path is empty.
 */
async function runNxRelease(root: string, args: string[]): Promise<void> {
  await run('nx', ['release', ...args, '--verbose'], root, {
    NX_WORKSPACE_ROOT_PATH: root,
    SMOO_STOCK_NX: '1',
  });
}

async function runNxReleaseVersionPreview(
  root: string,
  plan: ReleaseVersionPlan<ReleasePackage>,
): Promise<ReleasePackage[]> {
  releasePreviewChangelogs.clear();
  const versionedByNx = plan.nx.length === 0 ? [] : await previewNxVersion(root, nxVersionRun(plan));
  // A first release is no Nx version: its notes are the ones its GitHub Release will carry.
  for (const pkg of plan.firstReleases) {
    releasePreviewChangelogs.set(
      pkg.projectName,
      await renderNxProjectChangelogContents({ root, pkg, previousTag: null, dryRun: true }),
    );
  }
  return versionedByNx;
}

async function previewNxVersion(root: string, run: NxVersionRun): Promise<ReleasePackage[]> {
  return withNxWorkspaceRoot(root, async () => {
    const { createAPI } = await importWorkspaceNx(root, 'src/command-line/release/version.js');
    const { createAPI: createChangelogAPI } = await importWorkspaceNx(root, 'src/command-line/release/changelog.js');
    const result = await createAPI(
      {},
      false,
    )({
      specifier: run.specifier,
      projects: run.projects,
      // Mirror the real invocation exactly, so the preview never reports a tag
      // that `smoo release version` would not have written.
      gitCommit: run.gitCommit,
      stageChanges: run.stageChanges,
      gitTag: false,
      gitPush: false,
      dryRun: true,
    });
    const changelogResult = await createChangelogAPI(
      {
        changelog: {
          workspaceChangelog: false,
          projectChangelogs: { createRelease: false, file: false },
        },
      },
      false,
    )({
      projects: run.projects,
      versionData: result.projectsVersionData,
      releaseGraph: result.releaseGraph,
      gitCommit: false,
      gitTag: false,
      gitPush: false,
      stageChanges: false,
      createRelease: false,
      forceChangelogGeneration: true,
      dryRun: true,
    });
    for (const [projectName, changelog] of Object.entries(changelogResult.projectChangelogs ?? {})) {
      releasePreviewChangelogs.set(projectName, changelog.contents);
    }
    const packagesByProject = new Map(releasePackages(root).map((pkg) => [pkg.projectName, pkg]));
    return Object.entries(result.projectsVersionData).flatMap(([projectName, data]) => {
      const pkg = packagesByProject.get(projectName);
      return pkg && data.newVersion ? [{ ...pkg, version: data.newVersion }] : [];
    });
  });
}

async function runNxNextPrereleaseVersion(root: string, projects: string): Promise<void> {
  await runNxRelease(root, [
    'version',
    'prerelease',
    `--projects=${projects}`,
    '--preid=next',
    '--git-commit=true',
    '--git-tag=false',
    '--git-push=false',
    '--git-commit-message=chore(release): prepare next prerelease',
  ]);
}

async function releasePackagesAtHead(root: string, packages: ReleasePackage[]): Promise<ReleasePackage[]> {
  return releasePackagesAtRef(root, packages, 'HEAD');
}

async function writeReleaseGithubOutput(
  outputPath: string | undefined,
  packages: ReleasePackage[],
  mode: ReleaseVersionMode,
): Promise<void> {
  if (!outputPath) {
    return;
  }
  await appendFile(outputPath, `mode=${mode}\nprojects=${releasePackageProjects(packages)}\n`);
}

/**
 * Which owned release packages the commit at `ref` releases.
 *
 * Tags are the direct evidence, but they are no longer written by versioning:
 * `smoo release version` produces the release commit and `smoo release tag`
 * creates the tags later, in the publishing job. Between those two points a
 * validated release commit is legitimately untagged, so the fallback -- the
 * release commit's subject plus what the commit records of its packages (a
 * version that differs from the parent's, or its own list of them, which a
 * first release at its declared version needs) -- is the only evidence
 * available, and it is what `smoo release tag` itself runs on.
 */
export async function releasePackagesAtRef<Package extends ReleasePackageInfo>(
  root: string,
  packages: Package[],
  ref: string,
): Promise<Package[]> {
  // Promise.all widens the element type to `Awaited<Package> | null`, which no
  // longer relates to `Package`; annotate so the null filter narrows.
  const packagesAtRef: Array<Package | null> = await Promise.all(
    packages.map((pkg) => releasePackageAtRef(root, pkg, ref)),
  );
  const presentPackages = packagesAtRef.flatMap((pkg) => (pkg === null ? [] : [pkg]));
  const tags = new Set(await gitTagsAtRef(root, ref));
  const taggedPackages = presentPackages.filter((pkg) => tags.has(releaseTag(pkg)));
  if (taggedPackages.length > 0) {
    return taggedPackages;
  }
  const listed = await releaseCommitListing(root, ref);
  if (listed === null) {
    return [];
  }
  return releasePackagesChangedAtRef(root, presentPackages, ref, listed);
}

async function releasePackageAtRef<Package extends ReleasePackageInfo>(
  root: string,
  pkg: Package,
  ref: string,
): Promise<Package | null> {
  const version = await packageVersionAtRef(root, pkg.path, ref, pkg.name);
  return version ? { ...pkg, version } : null;
}

async function packageVersionAtRef(
  root: string,
  packagePath: string,
  ref: string,
  packageName?: string,
): Promise<string | null> {
  return (await readPackageJsonAtRef(root, ref, packagePath, packageName))?.version ?? null;
}

/** What the commit at `ref` lists as released, when it is a release commit; null for any other commit. */
async function releaseCommitListing(root: string, ref: string): Promise<Map<string, string> | null> {
  const result = await $`git show -s --format=%B ${ref}`.cwd(root).quiet().nothrow();
  if (result.exitCode !== 0) {
    return null;
  }
  const message = decode(result.stdout);
  return message.split('\n')[0]?.trim() === RELEASE_COMMIT_SUBJECT ? releaseCommitProjects(message) : null;
}

async function releasePackagesChangedAtRef<Package extends ReleasePackageInfo>(
  root: string,
  packages: Package[],
  ref: string,
  listed: ReadonlyMap<string, string>,
): Promise<Package[]> {
  if (!(await gitRefExists(root, `${ref}^`))) {
    return packages;
  }
  const changed: Package[] = [];
  for (const pkg of packages) {
    if (releasedByCommit(pkg, await packageVersionAtRef(root, pkg.path, `${ref}^`, pkg.name), listed)) {
      changed.push(pkg);
    }
  }
  return changed;
}

async function gitTagsAtRef(root: string, ref: string): Promise<string[]> {
  const result = await $`git tag --points-at ${ref}`.cwd(root).quiet().nothrow();
  if (result.exitCode !== 0) {
    return [];
  }
  return decode(result.stdout)
    .split('\n')
    .map((tag) => tag.trim())
    .filter(Boolean);
}

async function previousReleaseTag(root: string, pkg: ReleasePackage, currentTag: string): Promise<string | null> {
  const result = await $`git tag --list ${`${pkg.projectName}@*`} --sort=-v:refname --merged ${currentTag}`
    .cwd(root)
    .quiet()
    .nothrow();
  if (result.exitCode !== 0) {
    throw new Error(`Unable to list release tags for ${pkg.name}.`);
  }
  return (
    decode(result.stdout)
      .split('\n')
      .map((tag) => tag.trim())
      .find((tag) => tag && tag !== currentTag) ?? null
  );
}

async function ensureLocalReleaseTags(
  root: string,
  packages: readonly ReleasePackageInfo[],
  targetRef = 'HEAD',
): Promise<void> {
  for (const pkg of packages) {
    const tag = releaseTag(pkg);
    if (await gitRefExists(root, `refs/tags/${tag}`)) {
      if (!(await gitTagPointsAt(root, tag, targetRef))) {
        throw new Error(`Release tag ${tag} exists but does not point at ${targetRef}.`);
      }
      continue;
    }
    await run('git', ['tag', '-a', tag, '-m', tag, targetRef], root);
  }
}

const DEFAULT_RELEASE_PUSH_MAX_ATTEMPTS = 5;

function releasePushMaxAttempts(): number {
  const raw = process.env.SMOO_RELEASE_PUSH_MAX_ATTEMPTS;
  if (raw === undefined || raw.trim() === '') return DEFAULT_RELEASE_PUSH_MAX_ATTEMPTS;
  const parsed = Number.parseInt(raw, 10);
  return Number.isSafeInteger(parsed) && parsed >= 1 ? parsed : DEFAULT_RELEASE_PUSH_MAX_ATTEMPTS;
}

function isNonFastForwardPushError(stderr: string): boolean {
  return /non-fast-forward|fetch first|failed to push some refs|stale info/i.test(stderr);
}

export async function pushReleaseRefs(
  root: string,
  packages: readonly ReleasePackageInfo[],
  targetRef = 'HEAD',
): Promise<boolean> {
  const branch = await releaseBranch(root);
  const remote = await releaseRemote(root, branch);
  const releaseSha = await gitSha(root, targetRef);
  await ensureLocalReleaseTags(root, packages, targetRef);
  const remoteRef = `${remote}/${branch}`;
  const maxAttempts = releasePushMaxAttempts();

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    await fetchReleaseRefs(root, remote, branch);
    const refspecs: string[] = [];
    const remoteExists = await gitRefExists(root, remoteRef);
    const branchPush = classifyReleaseBranchPush({
      remoteExists,
      headIsAncestorOfRemote: remoteExists && (await gitIsAncestor(root, releaseSha, remoteRef)),
      remoteIsAncestorOfHead: remoteExists && (await gitIsAncestor(root, remoteRef, releaseSha)),
    });
    let pushTip = releaseSha;
    if (branchPush === 'diverged') {
      // A local cowshed land pushed to the release branch while this release built.
      // Keep every release tag anchored to the exact validated commit (`releaseSha`) and
      // reconcile the branch tip via an in-memory merge commit (`git merge-tree --write-tree`
      // + `git commit-tree`) so `HEAD`, the index, and the working tree stay strictly at
      // `releaseSha` for the subsequent `publishPackage` step.
      const remoteSha = await gitSha(root, remoteRef);
      const mergeTree = await runResult('git', ['merge-tree', '--write-tree', releaseSha, remoteSha], root);
      if (mergeTree.exitCode !== 0) {
        throw new Error(
          divergedReleaseBranchMessage({
            branch,
            remoteRef,
            head: releaseSha,
            remoteSha,
          }),
        );
      }
      const treeSha = mergeTree.stdout.trim().split('\n')[0]?.trim() ?? '';
      if (!/^[0-9a-f]{40,64}$/.test(treeSha)) {
        throw new Error(`git merge-tree --write-tree returned unexpected tree OID: ${mergeTree.stdout.trim()}`);
      }
      const commitTree = await runResult(
        'git',
        [
          'commit-tree',
          treeSha,
          '-p',
          releaseSha,
          '-p',
          remoteSha,
          '-m',
          `chore(release): merge ${remoteRef} into release`,
        ],
        root,
      );
      if (commitTree.exitCode !== 0) {
        printCommandOutput(commitTree.stdout, commitTree.stderr);
        throw new Error(`git commit-tree failed with exit code ${commitTree.exitCode}`);
      }
      pushTip = commitTree.stdout.trim();
      refspecs.push(`${pushTip}:refs/heads/${branch}`);
    } else if (branchPush === 'push') {
      refspecs.push(`${releaseSha}:refs/heads/${branch}`);
    }
    for (const pkg of packages) {
      const tag = releaseTag(pkg);
      if (!(await remoteReleaseTagExists(root, remote, tag))) {
        refspecs.push(`refs/tags/${tag}:refs/tags/${tag}`);
      }
    }
    if (refspecs.length === 0) {
      console.log('Release branch and tags are already present on the remote.');
      return false;
    }
    const pushed = await runResult('git', ['push', '--atomic', remote, ...refspecs], root);
    if (pushed.exitCode === 0) {
      return true;
    }
    if (attempt < maxAttempts && isNonFastForwardPushError(pushed.stderr)) {
      console.log(
        `Release ref push raced with a concurrent push to ${remoteRef} (attempt ${attempt}/${maxAttempts}); retrying.`,
      );
      continue;
    }
    printCommandOutput(pushed.stdout, pushed.stderr);
    throw new Error(`git push --atomic ${remote} ${refspecs.join(' ')} failed with exit code ${pushed.exitCode}`);
  }
  return false;
}

async function pushCurrentBranch(root: string): Promise<void> {
  const branch = await releaseBranch(root);
  const remote = await releaseRemote(root, branch);
  const remoteRef = `${remote}/${branch}`;
  const maxAttempts = releasePushMaxAttempts();
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    const pushed = await runResult('git', ['push', remote, `HEAD:refs/heads/${branch}`], root);
    if (pushed.exitCode === 0) {
      return;
    }
    if (attempt < maxAttempts && isNonFastForwardPushError(pushed.stderr)) {
      console.log(
        `Post-release branch push raced with ${remoteRef} (attempt ${attempt}/${maxAttempts}); fetching and rebasing.`,
      );
      await fetchReleaseRefs(root, remote, branch);
      const rebased = await runResult('git', ['rebase', remoteRef], root);
      if (rebased.exitCode !== 0) {
        await runResult('git', ['rebase', '--abort'], root);
        printCommandOutput(rebased.stdout, rebased.stderr);
        throw new Error(`git rebase ${remoteRef} failed during post-release push retry.`);
      }
      continue;
    }
    printCommandOutput(pushed.stdout, pushed.stderr);
    throw new Error(`git push ${remote} HEAD:refs/heads/${branch} failed with exit code ${pushed.exitCode}`);
  }
}

function releaseCompletionShell(root: string, prebuiltOutputs?: string[]): ReleaseCompletionShell<ReleasePackage> {
  const prebuilt = prebuiltOutputs !== undefined;
  const projectTargets = prebuilt ? readProjectTargets(root) : Promise.resolve([]);
  return {
    gitHead: () => gitHead(root),
    pushReleaseRefs: (packages, targetRef) => pushReleaseRefs(root, packages, targetRef),
    listNpmMissingPackages: (packages) => listUnpublishedPackages(root, packages),
    buildReleaseCandidate: (packages) =>
      prepareReleaseCandidate(
        {
          build: (selected) => buildReleaseCandidate(root, selected),
          assertPrebuilt: async (pkg) => {
            const project = (await projectTargets).find((candidate) => candidate.project === pkg.projectName);
            if (!project) {
              throw new Error(`Nx project ${pkg.projectName} does not exist.`);
            }
            if (!project.targets.includes('build')) {
              return;
            }
            await assertCollectedOutputsApplied(root, prebuiltOutputs ?? [], [pkg.projectName]);
          },
        },
        packages,
        prebuilt,
      ),
    releaseNeeds: (packages) => releaseNeeds(root, packages),
    // Only npmjs serves a file later than its listing; a private registry is never waited for.
    downloadState: async (pkg) =>
      selectRegistryForPackage(root, pkg.name) ? { kind: 'available' } : npmDownloadState(pkg),
    now: () => performance.now(),
    sleep: (ms) => delay(ms),
    log: (message) => console.log(message),
    publishPackage: (pkg, distTag, dryRun) => publishPackedPackage(root, pkg, distTag, dryRun),
    listGithubMissingPackages: (packages) => listMissingGithubReleasePackages(root, packages),
    createGithubRelease: (pkg, dryRun) => createGithubRelease(root, pkg, dryRun),
  };
}

function releaseNextShell(root: string): { bumpStablePackagesToNext(packages: ReleasePackage[]): Promise<void> } {
  return {
    bumpStablePackagesToNext: async (packages) => {
      await runNxNextPrereleaseVersion(root, releasePackageProjects(packages));
      await pushCurrentBranch(root);
    },
  };
}

function releaseTargetCheckoutShell(root: string) {
  return {
    // A checkout also clears node_modules/.smoo-install. The next devenv entry runs the checked-out tree's own
    // installer, and before a905a27fc3 that installer kept the stamp of an earlier success when it failed after
    // rewriting node_modules: the release's entry left node_modules at its pins under the dispatch ref's stamp, so
    // the entry after restoring found smoo:install current and built tools against the release's Nx. Without a stamp,
    // every entry after a checkout installs for the tree it enters, whichever installer that tree carries.
    checkout: async (ref: string) => {
      await run('git', ['switch', '--detach', ref], root);
      await rm(join(root, 'node_modules', '.smoo-install'), { force: true });
    },
    withDevenvEnv: <T>(runWithEnv: () => Promise<T>) => withDevenvEnv(root, runWithEnv),
    beforeRepairTarget: (target: ReleaseTarget) => {
      console.log(`::group::Repair pending release ${target.sha.slice(0, 12)} (${packageSummary(target.packages)})`);
    },
    afterRepairTarget: () => {
      console.log('::endgroup::');
    },
  };
}

/**
 * Repairs read every platform root the matrix produced. One leg per
 * architecture means a pending release's binaries arrive as several collected
 * trees; each owns the targets its selector named, so the paths are disjoint
 * and `apply-outputs` can verify them together. A leg that built nothing for a
 * pending sha still contributes an empty manifest; a missing leg is an error.
 */
async function writeRepairOutputsManifest(
  repairOutputRoot: string,
  entries: readonly RepairOutputsManifestEntry[],
): Promise<void> {
  await mkdir(repairOutputRoot, { recursive: true });
  const manifest: RepairOutputsManifest = { version: 1, targets: [...entries] };
  await writeFile(join(repairOutputRoot, 'repairs-manifest.json'), `${JSON.stringify(manifest, null, 2)}\n`);
}

async function readRepairOutputsManifest(repairOutputRoot: string): Promise<RepairOutputsManifest> {
  const manifestPath = join(repairOutputRoot, 'repairs-manifest.json');
  const text = await readFile(manifestPath, 'utf8');
  const parsed = parseRepairOutputsManifestText(text);
  if (!parsed) {
    throw new Error(`Invalid repair outputs manifest at ${manifestPath}.`);
  }
  return parsed;
}

async function readRepairProjectTargets(repairOutputRoot: string, sha: string): Promise<ProjectTargets[]> {
  const targetsPath = join(repairOutputRoot, sha, 'project-targets.json');
  const text = await readFile(targetsPath, 'utf8');
  const parsed = parseProjectTargetsText(text);
  if (!parsed) {
    throw new Error(`Invalid repair project targets manifest at ${targetsPath}.`);
  }
  return parsed;
}

function releaseRepairShell(
  root: string,
  platformOutputs: readonly string[],
  repairOutputsRoot?: string,
  repairManifest?: RepairOutputsManifest,
): ReleaseRepairShell<ReleasePackage> {
  let currentReleaseCheckVerified = false;
  return {
    ...releaseCompletionShell(root),
    ...releaseTargetCheckoutShell(root),
    buildReleaseCandidate: async (packages) => {
      const sourceSha = await gitHead(root);
      const outputs = platformOutputs.map((base) => join(base, sourceSha));
      if (repairOutputsRoot && repairManifest) {
        const entry = repairManifest.targets.find((candidate) => candidate.sha === sourceSha);
        if (!entry) {
          throw new Error(
            `Prebuilt repair outputs for ${sourceSha} are missing from ${repairOutputsRoot}; rebuild repairs on the producer runner.`,
          );
        }
        currentReleaseCheckVerified = entry.releaseCheckVerified;
        const targetRepairDir = join(repairOutputsRoot, sourceSha);
        const dirs = [
          join(targetRepairDir, 'build'),
          ...(entry.hasLinuxOutputs ? [join(targetRepairDir, 'linux')] : []),
          ...outputs,
        ];
        const projectTargets = await readRepairProjectTargets(repairOutputsRoot, sourceSha);
        console.log(`Repair pending releases: applying prebuilt outputs from ${dirs.join(', ')}.`);
        await githubCiApplyOutputs(root, dirs, sourceSha, projectTargets);
        return;
      }

      // Build first: a package build may replace its entire output directory.
      // Foreign artifacts must be the final overlay before the pack gate.
      await buildReleaseCandidate(root, packages);
      if (outputs.length === 0) {
        // No producer job handed outputs over, so this runner is the producer:
        // build the platform legs at the checked-out ref. `build` alone gives a
        // package only the legs its own graph depends on — the host one and
        // whatever it declares — and the release gate demands the whole declared
        // native closure, so a foreign leg it never asked for was simply absent.
        console.log('Repair pending releases: building cross-platform outputs on this runner.');
        await githubCiNxRunMany(root, {
          targets: PLATFORM_TARGET_GLOBS.join(','),
          projects: releasePackageProjects(packages),
          configuration: RELEASE_CONFIGURATION,
          allowEmptyProjects: true,
        });
        return;
      }

      // The producer jobs handed over the macOS legs only (build-platform-outputs
      // selects `*-<arch>-macos`); the Linux legs are this runner's, built after
      // `build` exactly as publish's supplemental Linux step builds them. A package
      // whose `build` drops its native edges (cowshed's compiles no Rust) has its
      // Linux addon and binaries from this step alone.
      console.log('Repair pending releases: building Linux outputs on this runner.');
      await githubCiNxRunMany(root, {
        targets: LINUX_PLATFORM_TARGET_GLOBS.join(','),
        projects: releasePackageProjects(packages),
        configuration: RELEASE_CONFIGURATION,
        allowEmptyProjects: true,
      });
      console.log(`Repair pending releases: applying cross-platform outputs from ${outputs.join(', ')}.`);
      await githubCiApplyOutputs(root, outputs, sourceSha);
    },
    publishPackage: (pkg, distTag, dryRun) =>
      publishPackedPackage(root, pkg, distTag, dryRun, { skipReleaseCheck: currentReleaseCheckVerified }),
  };
}

interface ReleaseRepairOutputsShellOptions {
  platformTargets?: string;
  platformOutputRoot?: string;
  repairOutputRoot?: string;
  repairLinuxTargets?: string;
  recordedEntries?: RepairOutputsManifestEntry[];
}

function releaseRepairOutputsShell(
  root: string,
  options: ReleaseRepairOutputsShellOptions,
): ReleaseRepairOutputsShell<ReleasePackage> {
  return {
    ...releaseTargetCheckoutShell(root),
    collectRepairTargetOutputs: async (target) => {
      const projects = releasePackageProjects(target.npmPackages);
      const hasLinuxOutputs = Boolean(options.repairOutputRoot && options.repairLinuxTargets);
      if (options.repairOutputRoot) {
        const targetRepairDir = join(options.repairOutputRoot, target.sha);
        await mkdir(targetRepairDir, { recursive: true });
        await githubCiNxRunMany(root, {
          targets: 'build',
          projects,
          configuration: RELEASE_CONFIGURATION,
          collectOutputs: join(targetRepairDir, 'build'),
        });
        if (options.repairLinuxTargets) {
          await githubCiNxRunMany(root, {
            targets: options.repairLinuxTargets,
            projects,
            configuration: RELEASE_CONFIGURATION,
            collectOutputs: join(targetRepairDir, 'linux'),
            allowEmptyProjects: true,
          });
        }
        const resolvedProjects = await readProjectTargets(root);
        await writeFile(join(targetRepairDir, 'project-targets.json'), JSON.stringify(resolvedProjects));
      }
      if (options.platformOutputRoot && options.platformTargets) {
        await githubCiNxRunMany(root, {
          targets: options.platformTargets,
          projects,
          configuration: RELEASE_CONFIGURATION,
          collectOutputs: join(options.platformOutputRoot, target.sha),
        });
      }
      let releaseCheckVerified = false;
      if (options.repairOutputRoot && options.platformOutputRoot && options.platformTargets) {
        for (const pkg of target.npmPackages) {
          await runReleaseCheckGate(root, pkg);
        }
        releaseCheckVerified = true;
      }
      options.recordedEntries?.push({
        sha: target.sha,
        hasLinuxOutputs,
        releaseCheckVerified,
      });
    },
  };
}

function releaseRetagShell(root: string, remote: string) {
  return {
    listReleasePackages: () => releasePackages(root),
    resolveRef: (ref: string) => gitSha(root, ref),
    resolveDispatchRef: (branch: string) => remoteBranchSha(root, remote, branch),
    packageVersionAtRef: (packagePath: string, ref: string, packageName?: string) =>
      packageVersionAtRef(root, packagePath, ref, packageName),
    npmVersionExists: (name: string, version: string) => npmVersionExists(root, name, version),
    githubReleaseExists: (tag: string) => githubReleaseExists(root, tag),
    remoteTagObject: (tag: string) => remoteReleaseTagObject(root, remote, tag),
    createOrMoveTag: (tag: string, ref: string) => run('git', ['tag', '-fa', tag, '-m', tag, ref], root),
    pushTags: (updates: RetagUnpublishedTagUpdate<ReleasePackage>[]) => pushRetaggedReleaseTags(root, remote, updates),
    dispatchPublishWorkflow: async (workflow: string, branch: string) => {
      const source = resolveSourceRepository(root);
      if (source.kind === 'github') {
        const args = ['workflow', 'run', workflow, '--ref', branch, '-f', 'bump=auto', '-f', 'dry_run=false'];
        // One GitHub API request through gh: the remote-http bound ends a stalled one.
        const dispatched = await remoteChild(
          `gh ${args.join(' ')}`,
          spawn('gh', args, { cwd: root, stdio: 'inherit' }),
        );
        if (!dispatched.ok) throw new RemoteHttpTimeoutError(dispatched.error);
        if (dispatched.value.code !== 0) {
          throw new Error(`gh ${args.join(' ')} exited ${dispatched.value.code ?? `on ${dispatched.value.signal}`}`);
        }
        return;
      }
      const endpoint = requireSourceReleaseEndpoint(source, root);
      const dispatched = await remoteRequest(
        `dispatch source publish workflow ${workflow}`,
        `${endpoint.repositoryApi}/actions/workflows/${encodeURIComponent(workflow)}/dispatches`,
        {
          method: 'POST',
          headers: forgejoAuthHeaders(endpoint.token),
          body: JSON.stringify({
            ref: branch,
            inputs: { bump: 'auto', dry_run: 'false' },
          }),
        },
      );
      if (!dispatched.ok) throw new RemoteHttpTimeoutError(dispatched.error);
      const response = dispatched.value;
      if (response.status < 200 || response.status >= 300) {
        const body = response.body;
        throw new Error(
          `Unable to dispatch source publish workflow ${workflow} (HTTP ${response.status}).${
            body.trim() ? `\n${body.trim().slice(0, 500)}` : ''
          }`,
        );
      }
    },
    log: (message: string) => console.log(message),
  };
}

/** How often a held dispatch asks GitHub whether its run has completed. */
const PUBLISH_RUN_POLL_MS = 30_000;
/** Failed asks in a row after which a held dispatch stops holding rather than hold the turn blind. */
const PUBLISH_RUN_POLL_FAILURES = 10;
const parsePublishRunState = typia.json.createIsParse<PublishRunState>();

interface PublishRunState {
  status: string;
  conclusion: string;
}

function releaseDispatchShell(root: string, remote: string, repository: string): ReleaseDispatchShell {
  const gh = new NodeGithubApiProcessRunner();
  return {
    head: () => gitHead(root),
    fetchRemoteHead: async (branch) => {
      if ((await remoteBranchSha(root, remote, branch)) === null) {
        return null;
      }
      await run('git', ['fetch', remote, `refs/heads/${branch}`], root);
      return gitSha(root, 'FETCH_HEAD');
    },
    isAncestor: (ancestor, descendant) => gitIsAncestor(root, ancestor, descendant),
    dispatchPublishWorkflow: async (workflow, branch, inputs) => {
      const args = [
        'workflow',
        'run',
        workflow,
        '--repo',
        repository,
        '--ref',
        branch,
        '-f',
        `bump=${inputs.bump}`,
        '-f',
        `projects=${inputs.projects}`,
        '-f',
        `dry_run=${inputs.dryRun}`,
      ];
      const result = await gh.run(args, '', root);
      if (result.exitCode !== 0) {
        throw new Error(`gh ${args.join(' ')} exited ${result.exitCode}: ${result.stderr.trim()}`);
      }
      const created = publishRunFromDispatchOutput(`${result.stdout}\n${result.stderr}`);
      if (!created) {
        throw new Error(
          `gh ${args.join(' ')} started a run but named none, so this dispatch cannot hold it until it completes:\n${result.stdout.trim()}`,
        );
      }
      return created;
    },
    awaitPublishRun: async (publishRun) => {
      const args = ['run', 'view', publishRun.id, '--repo', repository, '--json', 'status,conclusion'];
      let reported = '';
      let failures = 0;
      for (;;) {
        const answer = await askPublishRun(gh, args, root);
        if (answer.ok) {
          failures = 0;
          if (answer.state.status === 'completed') {
            return answer.state.conclusion;
          }
          if (answer.state.status !== reported) {
            console.log(`${publishRun.url}: ${answer.state.status}`);
            reported = answer.state.status;
          }
        } else {
          failures += 1;
          console.error(`${publishRun.url}: ${answer.reason} (${failures} of ${PUBLISH_RUN_POLL_FAILURES} in a row)`);
          if (failures === PUBLISH_RUN_POLL_FAILURES) {
            throw new Error(
              `Stopped holding ${publishRun.url}: GitHub did not answer its state ${failures} times in a row, and the run may still be going.`,
            );
          }
        }
        await delay(PUBLISH_RUN_POLL_MS);
      }
    },
    log: (message) => console.log(message),
  };
}

/** One ask of a run's state; a failed ask is a value, so the hold can say it and ask again. */
async function askPublishRun(
  gh: GithubApiProcessRunner,
  args: string[],
  root: string,
): Promise<{ ok: true; state: PublishRunState } | { ok: false; reason: string }> {
  let result: GithubApiProcessResult;
  try {
    result = await gh.run(args, '', root);
  } catch (error) {
    if (error instanceof RemoteHttpTimeoutError) {
      return { ok: false, reason: error.message };
    }
    throw error;
  }
  if (result.exitCode !== 0) {
    return { ok: false, reason: `gh ${args.join(' ')} exited ${result.exitCode}: ${result.stderr.trim()}` };
  }
  const state = parsePublishRunState(result.stdout);
  return state
    ? { ok: true, state }
    : { ok: false, reason: `gh ${args.join(' ')} answered no status and conclusion: ${result.stdout.trim()}` };
}

// These helpers serve two commands. Hardcoding "Repair pending releases" made
// `release build-platform-outputs` announce a repair it was not performing: it
// plans pending targets only because macOS artifacts cannot be built by the
// Linux publishing job that repairs them. The label says which command is
// speaking.
async function fetchReleaseRepairRef(root: string, label: string, requestedRef?: string): Promise<string> {
  const branch = await releaseBranch(root);
  const remote = await releaseRemote(root, branch);
  console.log(`${label}: fetching ${remote}/${branch} and tags.`);
  await fetchReleaseRefs(root, remote, branch);
  if (requestedRef) {
    return requestedRef;
  }
  const remoteRef = `${remote}/${branch}`;
  return (await gitRefExists(root, remoteRef)) ? remoteRef : gitHead(root);
}

function logPendingReleaseTargets(targets: ReleaseTarget[], label: string): void {
  console.log(
    targets.length === 0
      ? `${label}: no pending durable state repairs found.`
      : `${label}: ${targets.length} release target${targets.length === 1 ? '' : 's'} need repair.`,
  );
  for (const target of targets) {
    console.log(`${label}: target ${target.sha.slice(0, 12)} needs ${repairTargetSummary(target)}.`);
  }
}

async function listPendingReleaseTargets(root: string, ref: string, label: string): Promise<ReleaseTarget[]> {
  const head = await gitHead(root);
  return pendingReleaseTargets(await listOwnedReleaseTagRecords(root, ref, label), head);
}

async function listOwnedReleaseTagRecords(root: string, ref: string, label: string): Promise<ReleaseTagRecord[]> {
  const tags = await gitReleaseTagsByCreatorDate(root);
  console.log(`${label}: scanning ${tags.length} local tag${tags.length === 1 ? '' : 's'}.`);
  return collectOwnedReleaseTagRecords(releasePackages(root), ref, {
    listReleaseTagsByCreatorDate: async () => tags,
    isAncestor: (ancestor, descendant) => gitIsAncestor(root, ancestor, descendant),
    packageVersionAtRef: (packagePath, tagRef, packageName) =>
      packageVersionAtRef(root, packagePath, tagRef, packageName),
    durableTagState: (pkg, tag) => durableReleaseTagState(root, pkg, tag),
  });
}

async function durableReleaseTagState(root: string, pkg: Pick<ReleasePackage, 'name' | 'version'>, tag: string) {
  const packageVersion = `${pkg.name}@${pkg.version}`;
  const githubReleaseTags = releaseTagAliases({ ...pkg, projectName: projectNameFromReleaseTag(tag) });
  const start = Date.now();
  console.log(`${packageVersion}: checking durable state (npm + GitHub Release ${githubReleaseTags.join(' or ')}).`);
  const [npmPublished, githubReleasePresent] = await Promise.all([
    npmVersionExists(root, pkg.name, pkg.version),
    anyGithubReleaseExists(root, githubReleaseTags),
  ]);
  console.log(
    `${packageVersion}: durable state npm=${yesNo(npmPublished)} github=${yesNo(githubReleasePresent)} (${Date.now() - start}ms).`,
  );
  return { npmPublished, githubReleaseExists: githubReleasePresent };
}

function projectNameFromReleaseTag(tag: string): string {
  const versionSeparator = tag.lastIndexOf('@');
  if (versionSeparator <= 0) {
    return tag;
  }
  return tag.slice(0, versionSeparator);
}

async function gitReleaseTagsByCreatorDate(root: string): Promise<GitReleaseTagInfo[]> {
  const result =
    await $`git for-each-ref --sort=-creatordate --format=${'%(refname:short)%09%(creatordate:unix)%09%(*objectname)%09%(objectname)'} refs/tags`
      .cwd(root)
      .quiet()
      .nothrow();
  if (result.exitCode !== 0) {
    throw new Error('Unable to list release tags by creator date.');
  }
  return decode(result.stdout)
    .split('\n')
    .map((line) => line.trim())
    .filter(Boolean)
    .map((line) => {
      const [name, timestampText, peeledSha, objectSha] = line.split('\t');
      const timestamp = Number(timestampText);
      const sha = peeledSha || objectSha;
      if (!name || !sha || !Number.isSafeInteger(timestamp)) {
        throw new Error(`Unable to parse release tag ref: ${line}`);
      }
      return { name, sha, timestamp };
    });
}

/** Every release command builds what ships, so it always runs the release configuration. */
async function buildReleaseCandidate(root: string, packages: ReleasePackage[]): Promise<void> {
  await run(
    'nx',
    [
      'run-many',
      '-t',
      'build',
      `--projects=${releasePackageProjects(packages)}`,
      `--configuration=${RELEASE_CONFIGURATION}`,
    ],
    root,
  );
}

async function listMissingGithubReleasePackages(root: string, packages: ReleasePackage[]): Promise<ReleasePackage[]> {
  const results = await Promise.all(
    packages.map(async (pkg) => ((await githubReleaseExists(root, releaseTag(pkg))) ? null : pkg)),
  );
  return results.flatMap((pkg) => (pkg === null ? [] : [pkg]));
}

async function createGithubRelease(root: string, pkg: ReleasePackage, dryRun: boolean): Promise<string | null> {
  const source = resolveSourceRepository(root);
  if (source.kind === 'github') {
    const currentTag = releaseTag(pkg);
    console.log(`${pkg.name}@${pkg.version}: rendering GitHub Release notes for ${currentTag}.`);
    console.log(`GitHub release auth: ${envPresence('GH_TOKEN')}, ${envPresence('GITHUB_TOKEN')}.`);
    if (!dryRun) {
      await assertRemoteTagExists(root, currentTag);
    }
    const previousTag = await previousReleaseTag(root, pkg, currentTag);
    if (dryRun) {
      await renderNxProjectChangelogContents({ root, pkg, previousTag, toRef: currentTag, dryRun });
      return null;
    }
    const contents = await renderNxProjectChangelogContents({ root, pkg, previousTag, toRef: currentTag, dryRun });
    await createOrUpdateGithubRelease(pkg, contents, {
      githubReleaseExists: (tag) => githubReleaseExists(root, tag),
      runGhRelease: (args) => run('gh', args, root),
      log: (message) => console.log(message),
    });
    return githubReleaseUrl(root, currentTag);
  }

  const currentTag = releaseTag(pkg);
  console.log(`${pkg.name}@${pkg.version}: rendering Forgejo Release notes for ${currentTag}.`);
  console.log(`Forgejo release auth: ${sourceReleaseAuthLine(source, root)}.`);
  if (!dryRun) {
    await assertRemoteTagExists(root, currentTag);
  }
  const previousTag = await previousReleaseTag(root, pkg, currentTag);
  if (dryRun) {
    await renderNxProjectChangelogContents({ root, pkg, previousTag, toRef: currentTag, dryRun });
    return null;
  }
  const contents = await renderNxProjectChangelogContents({ root, pkg, previousTag, toRef: currentTag, dryRun });
  const endpoint = requireSourceReleaseEndpoint(source, root);
  console.log(`Forgejo release auth: using ${endpoint.envName} against ${new URL(endpoint.repositoryApi).origin}.`);
  // The write below needs this lookup's own body (the release id lives in it),
  // so this one is not retried here -- it refuses with the network diagnostic
  // instead. The retrying probe is githubReleaseExists, which is what the
  // repair and planning paths ask.
  const lookup = await forgejoReleaseLookup(endpoint, currentTag);
  const lookupBody = lookup.body;
  const releaseExists = requireDurableState(lookup.probe, `release ${currentTag}`, SOURCE_RELEASE_QUESTION);
  if (!releaseExists) {
    const created = await remoteRequest(`create source release ${currentTag}`, `${endpoint.repositoryApi}/releases`, {
      method: 'POST',
      headers: forgejoAuthHeaders(endpoint.token),
      body: JSON.stringify({
        tag_name: currentTag,
        name: currentTag,
        body: contents,
        prerelease: pkg.version.includes('-'),
      }),
    });
    if (!created.ok) throw new RemoteHttpTimeoutError(created.error);
    const response = created.value;
    if (response.status !== 201) {
      const body = response.body;
      throw new Error(
        `Unable to create source release ${currentTag} (HTTP ${response.status}).${
          body.trim() ? `\n${body.trim().slice(0, 500)}` : ''
        }`,
      );
    }
  } else {
    let release: unknown;
    try {
      release = JSON.parse(lookupBody);
    } catch {
      throw new Error(`Unable to inspect source release ${currentTag}: response was not valid JSON.`);
    }
    const releaseId = release && typeof release === 'object' && 'id' in release ? release.id : undefined;
    if (typeof releaseId !== 'number' || !Number.isSafeInteger(releaseId)) {
      throw new Error(`Unable to inspect source release ${currentTag}: response did not contain a valid release id.`);
    }
    const updated = await remoteRequest(
      `update source release ${currentTag}`,
      `${endpoint.repositoryApi}/releases/${releaseId}`,
      {
        method: 'PATCH',
        headers: forgejoAuthHeaders(endpoint.token),
        body: JSON.stringify({
          name: currentTag,
          body: contents,
          prerelease: pkg.version.includes('-'),
        }),
      },
    );
    if (!updated.ok) throw new RemoteHttpTimeoutError(updated.error);
    const response = updated.value;
    if (response.status !== 200) {
      const body = response.body;
      throw new Error(
        `Unable to update source release ${currentTag} (HTTP ${response.status}).${
          body.trim() ? `\n${body.trim().slice(0, 500)}` : ''
        }`,
      );
    }
  }
  return sourceReleaseUrl(source, currentTag);
}

/**
 * The CI forge's own identity, resolved by its existing owner. ciApiContext
 * refuses a server/API pair that crosses origins and requires a repository, so
 * a throw here means there is no usable CI identity: an operator shell (no
 * repository variable) or a misconfigured runner. Both fall back to the
 * declared-publisher route, which refuses by name rather than sending an
 * ambient credential anywhere; a runner that looked like CI and still failed
 * to resolve says so, because silence there is a 3am mystery.
 */
function ciForgeContext(): CiForgeContext | null {
  try {
    const { forgejo, apiBase, repository } = ciApiContext();
    return { forgejo, apiBase, repository };
  } catch (error) {
    if (process.env.GITHUB_SERVER_URL || process.env.GITHUB_REPOSITORY || process.env.FORGEJO_SERVER_URL) {
      console.log(
        `Source release: no usable CI forge identity (${error instanceof Error ? error.message : String(error)}).`,
      );
    }
    return null;
  }
}

/**
 * One owner of the candidate order: source-release.ts decides which variables
 * may authenticate which endpoint. A second copy here drifted into advertising
 * GitHub variables for a Forgejo source, which is how a foreign forge token
 * reached a Forgejo API call.
 */
function sourceReleaseAuthLine(repo: SourceRepository, root: string): string {
  const names = sourceReleaseTokenEnvNames(repo, root, ciForgeContext());
  if (names.length === 0) {
    return 'no credential variable is configured for this source forge';
  }
  return names.map((name) => envPresence(name)).join(', ');
}

function requireSourceReleaseEndpoint(repo: SourceRepository, root: string): SourceReleaseEndpoint {
  const ci = ciForgeContext();
  const endpoint = resolveSourceReleaseEndpoint(repo, root, ci);
  if (endpoint) {
    return endpoint;
  }
  const names = sourceReleaseTokenEnvNames(repo, root, ci);
  throw new Error(
    names.length === 0
      ? 'Source release authentication is missing: no credential is configured for this source forge. Run in CI for this repository, so its own credential authenticates its own API, or declare the publisher token env for the forge that hosts the source.'
      : `Source release authentication is missing; set one of ${names.join(', ')}.`,
  );
}

function envPresence(name: string): string {
  return `${name}=${process.env[name] ? 'present' : 'missing'}`;
}

function yesNo(value: boolean): string {
  return value ? 'yes' : 'no';
}

async function newerCommitsRemain(root: string): Promise<boolean> {
  const branch = await releaseBranch(root);
  const remote = await releaseRemote(root, branch);
  await fetchReleaseRefs(root, remote, branch);
  const remoteRef = `${remote}/${branch}`;
  if (!(await gitRefExists(root, remoteRef))) {
    return false;
  }
  const head = await gitHead(root);
  return head !== (await gitSha(root, remoteRef)) && (await gitIsAncestor(root, head, remoteRef));
}

async function writeReleaseSummary(summary: ReleaseSummary<ReleasePackage>): Promise<void> {
  const shortSha = summary.sha.slice(0, 12);
  const lines = [
    '## Release Summary',
    '',
    `- Commit: \`${shortSha}\``,
    `- Mode: ${summary.dryRun ? 'dry run' : 'release'}`,
  ];
  if (summary.noRelease) {
    lines.push('- Result: no release tags found at HEAD');
  } else {
    lines.push(`- Packages: ${packageSummary(summary.packages)}`);
    lines.push(`- Git refs pushed: ${summary.pushed ? 'yes' : 'already current'}`);
    lines.push(`- npm published: ${packageSummary(summary.published)}`);
    lines.push(`- npm already published: ${packageSummary(summary.alreadyPublished)}`);
    lines.push(`- GitHub Releases created/updated: ${githubReleaseSummary(summary)}`);
  }
  if (summary.rerunRequired) {
    const message = 'A previous incomplete release was repaired; newer commits remain. Run Publish again.';
    console.log(`::warning::${message}`);
    lines.push(`- Warning: ${message}`);
  }
  const text = `${lines.join('\n')}\n`;
  console.log(text.trimEnd());
  const summaryPath = process.env.GITHUB_STEP_SUMMARY;
  if (summaryPath) {
    await appendFile(summaryPath, `${text}\n`);
  }
}

async function writeReleasePreviewSummary(
  root: string,
  currentPackages: ReleasePackage[],
  previewPackages: ReleasePackage[],
): Promise<void> {
  const lines = ['## Release Preview', '', `- Commit: \`${(await gitHead(root)).slice(0, 12)}\``, '- Mode: dry run'];
  if (previewPackages.length === 0) {
    lines.push('- Result: no release needed');
  } else {
    lines.push('- Packages:');
    const currentByName = new Map(currentPackages.map((pkg) => [pkg.name, pkg]));
    for (const pkg of previewPackages) {
      lines.push(`  - \`${pkg.name}\`: \`${currentByName.get(pkg.name)?.version ?? 'unknown'}\` -> \`${pkg.version}\``);
    }
    for (const pkg of previewPackages) {
      // A dependency-only bump has no commits of its own, so Nx generates no
      // changelog for it. The preview says so rather than refusing to render.
      const contents = releasePreviewChangelogs.get(pkg.projectName) ?? DEPENDENCY_ONLY_RELEASE_NOTES;
      lines.push('', `### ${pkg.name} ${pkg.version}`, '', contents.trim());
    }
  }
  const text = `${lines.join('\n')}\n`;
  console.log(text.trimEnd());
  const summaryPath = process.env.GITHUB_STEP_SUMMARY;
  if (summaryPath) {
    await appendFile(summaryPath, `${text}\n`);
  }
}

async function writeRepairSummary(summaries: Array<ReleaseSummary<ReleasePackage>>, dryRun: boolean): Promise<void> {
  const lines = ['## Pending Release Repair', '', `- Mode: ${dryRun ? 'dry run' : 'release'}`];
  if (summaries.length === 0) {
    lines.push('- Result: no pending releases needed repair');
  } else {
    for (const summary of summaries) {
      lines.push(
        `- ${dryRun ? 'Would repair' : 'Repaired'} \`${summary.sha.slice(0, 12)}\`: ${packageSummary(summary.packages)}`,
      );
    }
  }
  const text = `${lines.join('\n')}\n`;
  console.log(text.trimEnd());
  const summaryPath = process.env.GITHUB_STEP_SUMMARY;
  if (summaryPath) {
    await appendFile(summaryPath, `${text}\n`);
  }
}

function packageSummary(packages: ReleasePackage[]): string {
  if (packages.length === 0) {
    return 'none';
  }
  return packages.map((pkg) => `${pkg.name}@${pkg.version}`).join(', ');
}

function githubReleaseSummary(summary: ReleaseSummary<ReleasePackage>): string {
  if (summary.githubReleaseLinks.length > 0) {
    return summary.githubReleaseLinks.map(({ pkg, url }) => `[${pkg.name}@${pkg.version}](${url})`).join(', ');
  }
  return packageSummary(summary.githubReleases);
}

function repairTargetSummary(target: ReleaseTarget): string {
  return target.packages
    .map((pkg) => `${pkg.name}@${pkg.version} (${repairReasons(target, pkg).join(' + ')})`)
    .join(', ');
}

function repairReasons(target: ReleaseTarget, pkg: ReleasePackage): string[] {
  const reasons: string[] = [];
  if (target.npmPackages.includes(pkg)) {
    reasons.push('npm missing');
  }
  if (target.githubPackages.includes(pkg)) {
    reasons.push('GitHub Release missing');
  }
  return reasons;
}

async function fetchReleaseRefs(root: string, remote: string, branch: string): Promise<void> {
  // `retag-unpublished` intentionally moves repairable tags, so the remote tag is authoritative.
  await run('git', ['fetch', '--force', '--tags', remote, branch], root);
}

async function gitIsAncestor(root: string, ancestor: string, descendant: string): Promise<boolean> {
  const result = await $`git merge-base --is-ancestor ${ancestor} ${descendant}`.cwd(root).quiet().nothrow();
  return result.exitCode === 0;
}

async function gitSha(root: string, ref: string): Promise<string> {
  const result = await $`git rev-parse ${ref}`.cwd(root).quiet().nothrow();
  if (result.exitCode !== 0) {
    throw new Error(`Unable to resolve git ref ${ref}.`);
  }
  return decode(result.stdout).trim();
}

async function gitTagPointsAt(root: string, tag: string, ref: string): Promise<boolean> {
  return (await gitCommitForTag(root, tag)) === (await gitSha(root, ref));
}

async function gitCommitForTag(root: string, tag: string): Promise<string> {
  const result = await $`git rev-list -n 1 ${tag}`.cwd(root).quiet().nothrow();
  if (result.exitCode !== 0) {
    throw new Error(`Unable to resolve release tag ${tag}.`);
  }
  return decode(result.stdout).trim();
}

async function remoteReleaseTagExists(root: string, remote: string, tag: string): Promise<boolean> {
  const result = await $`git ls-remote --exit-code --tags ${remote} ${`refs/tags/${tag}`}`.cwd(root).quiet().nothrow();
  return result.exitCode === 0;
}

async function remoteReleaseTagObject(root: string, remote: string, tag: string): Promise<string | null> {
  const result = await $`git ls-remote --exit-code --tags ${remote} ${`refs/tags/${tag}`}`.cwd(root).quiet().nothrow();
  if (result.exitCode === 2) {
    return null;
  }
  if (result.exitCode !== 0) {
    throw new Error(`Unable to inspect remote release tag ${tag} on ${remote}.`);
  }
  const [object] = decode(result.stdout).trim().split('\t');
  if (!object) {
    throw new Error(`Unable to parse remote release tag ${tag} on ${remote}.`);
  }
  return object;
}

async function remoteBranchSha(root: string, remote: string, branch: string): Promise<string | null> {
  const result = await $`git ls-remote --exit-code --heads ${remote} ${`refs/heads/${branch}`}`
    .cwd(root)
    .quiet()
    .nothrow();
  if (result.exitCode === 2) {
    return null;
  }
  if (result.exitCode !== 0) {
    throw new Error(`Unable to inspect remote branch ${branch} on ${remote}.`);
  }
  const [sha] = decode(result.stdout).trim().split('\t');
  if (!sha) {
    throw new Error(`Unable to parse remote branch ${branch} on ${remote}.`);
  }
  return sha;
}

async function pushRetaggedReleaseTags(
  root: string,
  remote: string,
  updates: Array<RetagUnpublishedTagUpdate<ReleasePackage>>,
): Promise<void> {
  const leases = updates.map(
    (update) => `--force-with-lease=refs/tags/${update.tag}:${update.expectedRemoteObject ?? ''}`,
  );
  const refspecs = updates.map((update) => `refs/tags/${update.tag}:refs/tags/${update.tag}`);
  await run('git', ['push', '--atomic', ...leases, remote, ...refspecs], root);
}

/** What the forge-release probe is asked, phrased for the refusal message. */
const SOURCE_RELEASE_QUESTION = 'whether the source release already exists';

/**
 * The other half of the release's durable state, and the same three outcomes
 * as the npm probe: a missing release must be created, an unreachable forge
 * must not be guessed at. Both run in `repair-pending`'s state query, so a
 * reset on either one used to end the run.
 */
async function githubReleaseExists(root: string, tag: string): Promise<boolean> {
  const source = resolveSourceRepository(root);
  const lookup: () => Promise<DurableState> =
    source.kind === 'github'
      ? () => ghReleaseLookup(root, tag)
      : async () => (await forgejoReleaseLookup(requireSourceReleaseEndpoint(source, root), tag)).probe;
  return requireDurableState(await probeWithTransportRetry(lookup), `release ${tag}`, SOURCE_RELEASE_QUESTION);
}

async function ghReleaseLookup(root: string, tag: string): Promise<DurableState> {
  const result = await $`gh release view ${tag} --json tagName`.cwd(root).quiet().nothrow();
  return githubReleaseLookupStatus(tag, result.exitCode, decode(result.stdout), decode(result.stderr));
}

interface SourceReleaseLookup {
  probe: DurableState;
  /** The response body, which the create/update path reads the release id from; empty when nothing arrived. */
  body: string;
}

async function forgejoReleaseLookup(endpoint: SourceReleaseEndpoint, tag: string): Promise<SourceReleaseLookup> {
  const url = `${endpoint.repositoryApi}/releases/tags/${encodeURIComponent(tag)}`;
  const fetched = await fetchSourceRelease(url, endpoint.token);
  if (!fetched.ok) {
    return { probe: undetermined(`GET ${url} failed: ${fetched.error}`), body: '' };
  }
  return {
    probe: forgejoReleaseLookupStatus(fetched.value.status, fetched.value.body, tag),
    body: fetched.value.body,
  };
}

/**
 * The response, or the transport failure that kept it from arriving. `fetch`
 * rejects with `TypeError: fetch failed` and buries the reset in `cause`, so
 * an unclassified rejection reaches the operator as three words that name
 * neither the forge nor the fact that the run is safe to re-dispatch. A
 * rejection that is not transport is a bug here and keeps propagating.
 */
async function fetchSourceRelease(
  url: string,
  token: string,
): Promise<Result<{ status: number; body: string }, string>> {
  try {
    const answer = await remoteRequest(`read source release ${url}`, url, { headers: forgejoAuthHeaders(token) });
    return answer.ok
      ? { ok: true, value: { status: answer.value.status, body: answer.value.body } }
      : { ok: false, error: describeRemoteHttpTimeout(answer.error) };
  } catch (error) {
    const detail = transportFailureDetail(error);
    if (detail === null) {
      throw error;
    }
    return { ok: false, error: detail };
  }
}

function githubReleaseUrl(root: string, tag: string): string {
  return sourceReleaseUrl(resolveSourceRepository(root), tag);
}

async function anyGithubReleaseExists(root: string, tags: string[]): Promise<boolean> {
  for (const tag of tags) {
    if (await githubReleaseExists(root, tag)) {
      return true;
    }
  }
  return false;
}

async function assertRemoteTagExists(root: string, tag: string): Promise<void> {
  const branch = await releaseBranch(root);
  const remote = await releaseRemote(root, branch);
  if (!(await remoteReleaseTagExists(root, remote, tag))) {
    throw new Error(`Release tag ${tag} is not present on remote ${remote}. Run smoo release version first.`);
  }
}

/**
 * Consolidated registry status: private-scoped names resolve to the declared
 * Forgejo destination (read token, path-scoped userconfig) and never touch
 * npmjs; everything else takes the public failure-aware path where only a
 * genuine not-found means absent. A private name without its URL/token
 * configuration throws before any network request, as does a workspace
 * package carrying the npm:private tag when no private registry resolves for
 * it — status must never fall back to npmjs for a private-tagged package,
 * even when no scope configuration exists.
 */
export async function npmVersionExists(root: string, name: string, version: string): Promise<boolean> {
  const registry = selectRegistryForPackage(root, name);
  if (!registry) {
    assertPublicStatusAllowed(root, name);
    return npmPublishedVersionExistsOnRegistry(root, name, version);
  }
  return withPrivateNpmUserconfig(registry, 'read', (userconfig) =>
    npmPublishedVersionExistsOnRegistry(root, name, version, {
      registry: registry.registry,
      userconfig,
      credential: { authKey: registry.authKey, tokenEnv: privateNpmTokenEnvForMode(registry, 'read') },
    }),
  );
}

export async function npmPackageExists(root: string, name: string): Promise<boolean> {
  const registry = selectRegistryForPackage(root, name);
  if (!registry) {
    assertPublicStatusAllowed(root, name);
    return npmPackageExistsOnRegistry(root, name);
  }
  return withPrivateNpmUserconfig(registry, 'read', (userconfig) =>
    npmPackageExistsOnRegistry(root, name, { registry: registry.registry, userconfig }),
  );
}

function assertPublicStatusAllowed(root: string, name: string): void {
  const pkg = getWorkspacePackages(root).find((candidate) => candidate.name === name);
  if (pkg?.tags.includes('npm:private')) {
    throw new Error(
      `${name}: refusing to query the public registry for an npm:private package without a resolved private registry destination.`,
    );
  }
}

async function assertCleanGitTree(root: string): Promise<void> {
  const result = await $`git status --porcelain --untracked-files=no`.cwd(root).quiet().nothrow();
  if (result.exitCode !== 0) {
    throw new Error('Unable to inspect git status after release versioning.');
  }
  const status = decode(result.stdout).trim();
  if (status) {
    throw new Error(`nx release version left tracked changes after tagging:\n${status}`);
  }
}

async function gitHead(root: string): Promise<string> {
  const result = await $`git rev-parse HEAD`.cwd(root).quiet().nothrow();
  if (result.exitCode !== 0) {
    throw new Error('Unable to resolve git HEAD before release versioning.');
  }
  return decode(result.stdout).trim();
}

async function releaseBranch(root: string): Promise<string> {
  const githubBranch = process.env.GITHUB_REF_NAME?.trim();
  if (githubBranch) {
    return githubBranch;
  }
  const result = await $`git branch --show-current`.cwd(root).quiet().nothrow();
  const branch = decode(result.stdout).trim();
  if (result.exitCode === 0 && branch) {
    return branch;
  }
  throw new Error('Unable to resolve current git branch for release push.');
}

async function releaseRemote(root: string, branch: string): Promise<string> {
  const configured = await gitConfigValue(root, `branch.${branch}.remote`);
  if (configured) {
    return configured;
  }
  if (await gitRemoteExists(root, 'origin')) {
    return 'origin';
  }
  const result = await $`git remote`.cwd(root).quiet().nothrow();
  if (result.exitCode !== 0) {
    throw new Error('Unable to list git remotes for release push.');
  }
  const remotes = decode(result.stdout)
    .split('\n')
    .map((remote) => remote.trim())
    .filter(Boolean);
  if (remotes.length === 1 && remotes[0]) {
    return remotes[0];
  }
  throw new Error('Unable to choose git remote for release push. Configure branch upstream or add origin.');
}

async function gitConfigValue(root: string, key: string): Promise<string | null> {
  const result = await $`git config --get ${key}`.cwd(root).quiet().nothrow();
  const value = decode(result.stdout).trim();
  return result.exitCode === 0 && value ? value : null;
}

async function gitRemoteExists(root: string, remote: string): Promise<boolean> {
  const result = await $`git remote get-url ${remote}`.cwd(root).quiet().nothrow();
  return result.exitCode === 0;
}

function releaseBumpArg(bump = 'auto'): ReleaseBump {
  const allowed = RELEASE_BUMPS.find((candidate) => candidate === bump);
  if (allowed === undefined) {
    throw new Error(`Invalid --bump "${bump}". Expected ${RELEASE_BUMPS.join(', ')}.`);
  }
  return allowed;
}

function githubRepositoryFromRootPackage(root: string): string {
  const pkg = readPackageJson(join(root, 'package.json'));
  const repository = pkg ? repositoryInfo(pkg.json) : null;
  if (!repository) {
    throw new Error('Root package.json must define repository.url before configuring npm trusted publishing.');
  }
  return githubRepositoryFromUrl(repository.url);
}

function githubRepositoryFromUrl(url: string): string {
  const normalized = url
    .replace(/^git\+/, '')
    .replace(/#.*$/, '')
    .replace(/\.git$/, '');
  const https = /^https:\/\/github\.com\/([^/]+)\/([^/]+)$/.exec(normalized);
  if (https?.[1] && https[2]) {
    return `${https[1]}/${https[2]}`;
  }
  const ssh = /^git@github\.com:([^/]+)\/([^/]+)$/.exec(normalized);
  if (ssh?.[1] && ssh[2]) {
    return `${ssh[1]}/${ssh[2]}`;
  }
  const shorthand = /^github:([^/]+)\/([^/]+)$/.exec(normalized);
  if (shorthand?.[1] && shorthand[2]) {
    return `${shorthand[1]}/${shorthand[2]}`;
  }
  throw new Error(`Root package.json repository.url must be a GitHub repository URL, got ${url}`);
}

async function runNpm(root: string, npmArgs: string[], env?: Record<string, string>): Promise<void> {
  // npm disables browser OTP challenges when stdin or stdout is piped. Let npm
  // own authentication, including its remembered browser verification session.
  const status = await runInteractiveStatus('npm', npmArgs, root, env);
  if (status !== 0) {
    throw new Error(npmCommandFailedMessage(npmArgs, status));
  }
}

async function runNpmTrust(
  root: string,
  npmArgs: string[],
  env?: Record<string, string>,
): Promise<TrustPublisherResult> {
  const status = await runInteractiveStatus('npm', npmArgs, root, env);
  if (status === 0) {
    return 'configured';
  }
  throw new Error(npmCommandFailedMessage(npmArgs, status));
}

async function listTrustedPublishers(root: string, pkg: Pick<ReleasePackage, 'name'>): Promise<TrustedPublisherLookup> {
  const args = ['trust', 'list', pkg.name, '--json'];
  let result = await runResult('npm', args, root);
  if (result.exitCode !== 0 && /\bEOTP\b/.test(`${result.stdout}\n${result.stderr}`)) {
    const status = await runInteractiveStatus('npm', args, root);
    if (status !== 0) {
      throw new Error(npmCommandFailedMessage(args, status));
    }
    result = await runResult('npm', args, root);
  }
  if (result.exitCode !== 0 && npmTrustListAccessDenied(result.stdout, result.stderr)) {
    return npmTrustAccessDetails(root, pkg.name);
  }
  if (result.exitCode !== 0) {
    throw new Error(npmCommandFailedMessage(args, result.exitCode, result.stdout, result.stderr));
  }
  return parseTrustedPublishers(result.stdout, pkg.name);
}

/** npm trust list/setup requires an authenticated package owner. */
export function npmTrustListAccessDenied(stdout: string, stderr: string): boolean {
  const output = `${stdout}\n${stderr}`;
  // E403: authenticated but not an owner. E401 / login-required: no usable session.
  return (
    /\bE403\b/.test(output) ||
    /\bE401\b/.test(output) ||
    /You must be logged in to publish packages/i.test(output) ||
    /npm error 401 Unauthorized/i.test(output)
  );
}

function npmCommandFailedMessage(npmArgs: string[], exitCode: number, stdout = '', stderr = ''): string {
  const command = `npm ${npmArgs.join(' ')}`;
  const detail = npmFailureDetail(stdout, stderr);
  return detail.length > 0
    ? `${command} failed with exit code ${exitCode}\n${detail}`
    : `${command} failed with exit code ${exitCode}`;
}

function npmFailureDetail(stdout: string, stderr: string): string {
  const chunks = [stderr.trim(), stdout.trim()].filter((chunk) => chunk.length > 0);
  if (chunks.length === 0) {
    return '';
  }
  // Prefer the actionable npm error line over notice spam when present.
  const joined = chunks.join('\n');
  const errorLines = joined
    .split('\n')
    .map((line) => line.trimEnd())
    .filter((line) => /npm error|error code|401 Unauthorized|403 Forbidden|E401|E403|logged in/i.test(line));
  if (errorLines.length > 0) {
    return errorLines.slice(0, 8).join('\n');
  }
  // Fall back to a short tail of combined output.
  return joined.split('\n').slice(-12).join('\n');
}

async function npmTrustAccessDetails(root: string, packageName: string): Promise<NpmTrustAccessDenied> {
  const [identityResult, ownersResult] = await Promise.all([
    runResult('npm', ['whoami'], root),
    runResult('npm', ['owner', 'ls', packageName], root),
  ]);
  return {
    status: 'access-denied',
    identity:
      identityResult.exitCode === 0 && identityResult.stdout.trim().length > 0
        ? identityResult.stdout.trim()
        : '(not authenticated)',
    owners:
      ownersResult.exitCode === 0 && ownersResult.stdout.trim().length > 0
        ? ownersResult.stdout.trim()
        : '(owner lookup unavailable)',
  };
}

export function parseTrustedPublishers(stdout: string, packageName: string): TrustedPublisher[] {
  if (stdout.trim().length === 0) {
    return [];
  }
  // createIsParse returns null for non-matching shapes and bare `null`.
  const parsed = parseTrustedPublisherJson(stdout);
  if (parsed === null) {
    if (stdout.trim() === 'null') {
      return [];
    }
    throw new Error(`${packageName}: npm trust list returned invalid trusted publisher JSON.`);
  }
  return (Array.isArray(parsed) ? parsed : [parsed]).map((value) => ({
    id: value.id,
    type: value.type,
    file: value.file,
    repository: value.repository,
  }));
}

interface TrustedPublisherJson {
  id: string;
  type: string;
  file?: string;
  repository?: string;
}

const parseTrustedPublisherJson = typia.json.createIsParse<TrustedPublisherJson | TrustedPublisherJson[]>();

async function runNpmPublish(root: string, npmArgs: string[]): Promise<void> {
  // stdin/stdout stay interactive for npm's OTP flow; stderr is kept so the
  // failure is classified from npm's own error code.
  const { exitCode, stderr } = await runInteractiveCapturingStderr('npm', npmArgs, root, {
    NODE_AUTH_TOKEN: '',
    NPM_TOKEN: '',
  });
  if (exitCode !== 0) {
    throw new NpmPublishCommandError(npmArgs, exitCode, stderr);
  }
}

function missingNpmPackagePublishGuidance(pkg: Pick<ReleasePackage, 'name'>): string {
  return `${pkg.name} does not exist on npm yet. Run smoo release trust-publisher --bootstrap locally before rerunning the Publish workflow.`;
}
