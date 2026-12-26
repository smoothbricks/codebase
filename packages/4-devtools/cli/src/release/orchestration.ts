import type { ReleaseVersionMode } from '@smoothbricks/nx-plugin/managed-files/publish-workflow';
import { awaitDownload, type DownloadWaitShell } from './await-download.js';
import { firstReleaseVersion, type ReleasePackageInfo, type ReleaseTarget } from './core.js';
import { planPublishActions } from './publish-plan.js';

export interface ReleaseSummary<Package extends ReleasePackageInfo = ReleasePackageInfo> {
  sha: string;
  dryRun: boolean;
  packages: Package[];
  pushed: boolean;
  published: Package[];
  alreadyPublished: Package[];
  githubReleases: Package[];
  githubReleaseLinks: Array<{ pkg: Package; url: string }>;
  rerunRequired: boolean;
  noRelease: boolean;
}

export interface ReleaseCompletionShell<
  Package extends ReleasePackageInfo = ReleasePackageInfo,
> extends DownloadWaitShell<Package> {
  /** The package names each of `packages` names as dependencies in the checked-out release. */
  releaseNeeds(packages: Package[]): ReadonlyMap<string, readonly string[]>;
  gitHead(): Promise<string>;
  pushReleaseRefs(packages: Package[], targetRef?: string): Promise<boolean>;
  listNpmMissingPackages(packages: Package[]): Promise<Package[]>;
  buildReleaseCandidate(packages: Package[]): Promise<void>;
  publishPackage(pkg: Package, distTag: string, dryRun: boolean): Promise<void>;
  listGithubMissingPackages(packages: Package[]): Promise<Package[]>;
  createGithubRelease(pkg: Package, dryRun: boolean): Promise<string | null>;
}

export interface ReleaseCandidatePreparationShell<Package extends ReleasePackageInfo = ReleasePackageInfo> {
  build(packages: Package[]): Promise<void>;
  assertPrebuilt(pkg: Package): Promise<void>;
}

export async function prepareReleaseCandidate<Package extends ReleasePackageInfo>(
  shell: ReleaseCandidatePreparationShell<Package>,
  packages: Package[],
  prebuilt: boolean,
): Promise<void> {
  if (!prebuilt) {
    await shell.build(packages);
    return;
  }
  for (const pkg of packages) {
    try {
      await shell.assertPrebuilt(pkg);
    } catch (error) {
      const detail = error instanceof Error ? error.message : String(error);
      throw new Error(`Verified prebuilt artifact for ${pkg.name} (${pkg.projectName}) is missing: ${detail}`, {
        cause: error,
      });
    }
  }
}

export interface ReleaseNextShell<Package extends ReleasePackageInfo = ReleasePackageInfo> {
  bumpStablePackagesToNext(packages: Package[]): Promise<void>;
}

export interface ReleaseTargetCheckoutShell<Package extends ReleasePackageInfo = ReleasePackageInfo> {
  checkout(ref: string): Promise<void>;
  withDevenvEnv<T>(runWithEnv: () => Promise<T>): Promise<T>;
  beforeRepairTarget?(target: ReleaseTarget<Package>): void;
  afterRepairTarget?(target: ReleaseTarget<Package>): void;
}

export interface ReleaseRepairShell<Package extends ReleasePackageInfo = ReleasePackageInfo>
  extends ReleaseCompletionShell<Package>, ReleaseTargetCheckoutShell<Package> {
  prepareRepairTarget?(target: ReleaseTarget<Package>): Promise<void>;
}

export interface ReleaseRepairOutputsShell<
  Package extends ReleasePackageInfo = ReleasePackageInfo,
> extends ReleaseTargetCheckoutShell<Package> {
  collectRepairTargetOutputs(target: ReleaseTarget<Package>): Promise<void>;
}

/**
 * Versioning computes and writes the release commit. It deliberately has no
 * tag-creation capability: a candidate that has not yet built, linted, and
 * tested must not leave a tag behind, and the macOS matrix legs version
 * concurrently on their own clones. Tags are created once, by the publishing
 * job, through `runReleaseTag`.
 */
export interface ReleaseVersionShell<Package extends ReleasePackageInfo = ReleasePackageInfo> {
  releasePackagesAtHead(): Promise<Package[]>;
  releaseVersionPackages(): Promise<Package[]>;
  /** Whether any `<projectName>@*` release tag exists for the package. */
  hasReleaseTag(pkg: Package): Promise<boolean>;
  gitHead(): Promise<string>;
  /**
   * Versions the plan, leaving one release commit: Nx versions the packages it derives, smoo the first releases. With
   * `dryRun` it writes nothing and returns the packages Nx would version; otherwise it returns none.
   */
  versionRelease(plan: ReleaseVersionPlan<Package>, dryRun: boolean): Promise<Package[]>;
  assertCleanGitTree(): Promise<void>;
}

export interface ReleaseTagShell<Package extends ReleasePackageInfo = ReleasePackageInfo> {
  releasePackagesAtHead(): Promise<Package[]>;
  ensureLocalReleaseTags(packages: Package[]): Promise<void>;
}

export interface ReleaseTagResult<Package extends ReleasePackageInfo = ReleasePackageInfo> {
  packages: Package[];
  status: 'tagged' | 'dry-run' | 'no-release';
}

/** `none` is the one mode that names nothing to build, validate or publish. */
export type ReleaseVersionResult<Package extends ReleasePackageInfo = ReleasePackageInfo> =
  { mode: 'none'; packages: [] } | { mode: Exclude<ReleaseVersionMode, 'none'>; packages: Package[] };

/**
 * What a release does to the packages it selects.
 *
 * Under `--bump auto` Nx derives each bump from the commits since the package's last release tag, so Nx versions the
 * tagged packages. A package with no tag has no such commits, and the history Nx would read instead reaches back to the
 * package's birth and fails on the first commit whose scope it cannot resolve: smoo versions it itself, to the version
 * its first release publishes (`firstReleaseVersion`). An explicit bump forces its one specifier on every selected
 * package, tagged or not.
 */
export interface ReleaseVersionPlan<Package extends ReleasePackageInfo = ReleasePackageInfo> {
  bump: string;
  /** The packages Nx versions. */
  nx: Package[];
  /** The packages smoo versions: each already carries the version its first release publishes. */
  firstReleases: Package[];
}

export async function planReleaseVersion<Package extends ReleasePackageInfo>(
  shell: Pick<ReleaseVersionShell<Package>, 'hasReleaseTag'>,
  packages: Package[],
  bump: string,
): Promise<ReleaseVersionPlan<Package>> {
  if (bump !== 'auto') {
    return { bump, nx: packages, firstReleases: [] };
  }
  const nx: Package[] = [];
  const firstReleases: Package[] = [];
  for (const pkg of packages) {
    if (await shell.hasReleaseTag(pkg)) {
      nx.push(pkg);
    } else {
      firstReleases.push({ ...pkg, version: firstReleaseVersion(pkg.version) });
    }
  }
  return { bump, nx, firstReleases };
}

/**
 * The packages a plan releases, each at the version the plan gives it. `versionedByNx` is what Nx versions for
 * `plan.nx`, and it can name a first release too: Nx versions a package whose dependency it bumps, from the version on
 * disk. The plan's version for a first release stands, never Nx's.
 */
export function plannedReleasePackages<Package extends ReleasePackageInfo>(
  plan: ReleaseVersionPlan<Package>,
  versionedByNx: Package[],
): Package[] {
  const firstReleases = new Set(plan.firstReleases.map((pkg) => pkg.projectName));
  return [...versionedByNx.filter((pkg) => !firstReleases.has(pkg.projectName)), ...plan.firstReleases];
}

export async function runReleaseVersion<Package extends ReleasePackageInfo>(
  shell: ReleaseVersionShell<Package>,
  options: { bump: string; dryRun: boolean },
): Promise<ReleaseVersionResult<Package>> {
  // A HEAD that already carries the release (a rerun, or tags moved here by
  // `retag-unpublished`) is the release target itself. The workflow must build
  // and validate it like a new one -- `publish --prebuilt` refuses an unbuilt
  // package -- and the dry-run plan gating lint and test must agree.
  const atHead = await shell.releasePackagesAtHead();
  if (atHead.length > 0) {
    return { mode: 'complete', packages: atHead };
  }

  const versionPackages = await shell.releaseVersionPackages();
  if (versionPackages.length === 0) {
    return { mode: 'none', packages: [] };
  }
  const plan = await planReleaseVersion(shell, versionPackages, options.bump);

  const headBeforeVersioning = await shell.gitHead();
  const versionedByNx = await shell.versionRelease(plan, options.dryRun);
  if (options.dryRun) {
    return { mode: 'dry-run', packages: plannedReleasePackages(plan, versionedByNx) };
  }

  await shell.assertCleanGitTree();
  const headAfterVersioning = await shell.gitHead();
  const releasedPackages = await shell.releasePackagesAtHead();
  if (headAfterVersioning === headBeforeVersioning) {
    if (releasedPackages.length > 0) {
      return { mode: 'complete', packages: releasedPackages };
    }
    if (options.bump !== 'auto') {
      throw new Error(`Nx did not create a release commit for forced --bump ${options.bump}.`);
    }
    return { mode: 'none', packages: [] };
  }
  if (releasedPackages.length === 0) {
    throw new Error('The release commit versions none of the current release packages.');
  }
  return { mode: 'new', packages: releasedPackages };
}

/**
 * Create the annotated release tags at HEAD, and nothing else. This runs in the
 * publishing job immediately before the npm publish: tag-then-publish spans git
 * and npm and cannot be made atomic, so the tag is deliberately the earlier of
 * the two writes and `smoo release repair-pending` reconciles the
 * tagged-but-not-published window on a later run.
 */
export async function runReleaseTag<Package extends ReleasePackageInfo>(
  shell: ReleaseTagShell<Package>,
  options: { dryRun: boolean },
): Promise<ReleaseTagResult<Package>> {
  const packages = await shell.releasePackagesAtHead();
  if (packages.length === 0) {
    return { packages: [], status: 'no-release' };
  }
  if (options.dryRun) {
    return { packages, status: 'dry-run' };
  }
  await shell.ensureLocalReleaseTags(packages);
  return { packages, status: 'tagged' };
}

export async function completeReleaseAtHead<Package extends ReleasePackageInfo>(
  shell: ReleaseCompletionShell<Package>,
  packages: Package[],
  dryRun: boolean,
  rerunRequired: boolean,
): Promise<ReleaseSummary<Package>> {
  const npmMissingPackages = await shell.listNpmMissingPackages(packages);
  const githubMissingPackages = dryRun ? packages : await shell.listGithubMissingPackages(packages);
  return completePlannedRelease(shell, {
    sha: await shell.gitHead(),
    dryRun,
    packages,
    pushed: dryRun ? false : await shell.pushReleaseRefs(packages),
    npmMissingPackages,
    githubMissingPackages,
    rerunRequired,
  });
}

export async function bumpStableReleaseToNext<Package extends ReleasePackageInfo>(
  shell: ReleaseNextShell<Package>,
  packages: Package[],
  dryRun: boolean,
  rerunRequired: boolean,
): Promise<Package[]> {
  const stablePackages = packages.filter((pkg) => !pkg.version.includes('-'));
  if (dryRun || rerunRequired || stablePackages.length === 0) {
    return [];
  }
  await shell.bumpStablePackagesToNext(stablePackages);
  return stablePackages;
}

export function deferRepairPackagesAwaitingIncomingFirstReleases<Package extends ReleasePackageInfo>(
  target: ReleaseTarget<Package>,
  runtimeDepsByName: ReadonlyMap<string, readonly string[]>,
  incomingFirstReleaseNames: ReadonlySet<string>,
): { target: ReleaseTarget<Package> | null; deferred: Package[] } {
  if (incomingFirstReleaseNames.size === 0) {
    return { target, deferred: [] };
  }
  const blocked = new Set<string>(incomingFirstReleaseNames);
  let grew = true;
  while (grew) {
    grew = false;
    for (const pkg of target.npmPackages) {
      if (blocked.has(pkg.name)) continue;
      const deps = runtimeDepsByName.get(pkg.name) ?? [];
      if (deps.some((dep) => blocked.has(dep))) {
        blocked.add(pkg.name);
        grew = true;
      }
    }
  }
  const deferred = target.npmPackages.filter((pkg) => blocked.has(pkg.name));
  if (deferred.length === 0) {
    return { target, deferred: [] };
  }
  const deferredNames = new Set(deferred.map((pkg) => pkg.name));
  const packages = target.packages.filter((pkg) => !deferredNames.has(pkg.name));
  const npmPackages = target.npmPackages.filter((pkg) => !deferredNames.has(pkg.name));
  const githubPackages = target.githubPackages.filter((pkg) => !deferredNames.has(pkg.name));
  if (npmPackages.length === 0 && githubPackages.length === 0) {
    return { target: null, deferred };
  }
  return {
    target: { ...target, packages, npmPackages, githubPackages },
    deferred,
  };
}

export interface RepairPendingOptions {
  /**
   * When true, a fast producer job already built and validated every npm-missing
   * repair target's outputs. This runner only checks out npm-missing targets to
   * apply those prebuilt outputs and pack/publish, never entering historical
   * devenv shells or compiling anything.
   */
  prebuiltRepairs?: boolean;
}

export async function repairPendingTargets<Package extends ReleasePackageInfo>(
  shell: ReleaseRepairShell<Package>,
  targets: Array<ReleaseTarget<Package>>,
  restoreRef: string,
  dryRun: boolean,
  options: RepairPendingOptions = {},
): Promise<Array<ReleaseSummary<Package>>> {
  if (dryRun) {
    return targets.map((target) => repairDryRunSummary(target));
  }

  const prebuiltRepairs = options.prebuiltRepairs === true;
  const summaries: Array<ReleaseSummary<Package>> = [];
  let checkedOutHistorical = false;
  let loadedHistoricalDevenv = false;
  try {
    for (const target of targets) {
      if (target.packages.length === 0) {
        throw new Error(`Release commit ${target.sha} has no release packages after checkout.`);
      }
      const needsNpm = target.npmPackages.length > 0;
      if (needsNpm) {
        await shell.checkout(target.sha);
        checkedOutHistorical = true;
      }
      shell.beforeRepairTarget?.(target);
      try {
        if (needsNpm && !prebuiltRepairs) {
          loadedHistoricalDevenv = true;
          summaries.push(
            await shell.withDevenvEnv(async () => {
              await shell.prepareRepairTarget?.(target);
              return completeRepairTargetAtHead(shell, target, dryRun);
            }),
          );
        } else {
          await shell.prepareRepairTarget?.(target);
          summaries.push(await completeRepairTargetAtHead(shell, target, dryRun));
        }
      } finally {
        shell.afterRepairTarget?.(target);
      }
    }
  } finally {
    if (checkedOutHistorical) {
      await shell.checkout(restoreRef);
    }
    if (loadedHistoricalDevenv) {
      // Loading devenv at a historical release can rebuild ignored tool outputs
      // from that checkout. Refresh after restoring HEAD so later release phases
      // cannot combine the current CLI with an older Nx plugin build.
      await shell.withDevenvEnv(async () => undefined);
    }
  }
  return summaries;
}

export async function collectRepairPlatformOutputs<Package extends ReleasePackageInfo>(
  shell: ReleaseRepairOutputsShell<Package>,
  targets: Array<ReleaseTarget<Package>>,
  restoreRef: string,
): Promise<void> {
  const outputTargets = targets.filter((target) => target.npmPackages.length > 0);
  if (outputTargets.length === 0) {
    return;
  }
  try {
    for (const target of outputTargets) {
      await shell.checkout(target.sha);
      if (target.packages.length === 0) {
        // invariant throw: release target discovery must never yield a package-free target.
        throw new Error(`Release commit ${target.sha} has no release packages after checkout.`);
      }
      shell.beforeRepairTarget?.(target);
      try {
        await shell.withDevenvEnv(() => shell.collectRepairTargetOutputs(target));
      } finally {
        shell.afterRepairTarget?.(target);
      }
    }
  } finally {
    await shell.checkout(restoreRef);
    // Historical devenv activation may rebuild ignored tool outputs. Restore the
    // dispatch environment before the macOS job performs any further work.
    await shell.withDevenvEnv(async () => undefined);
  }
}

function repairDryRunSummary<Package extends ReleasePackageInfo>(
  target: ReleaseTarget<Package>,
): ReleaseSummary<Package> {
  return {
    sha: target.sha,
    dryRun: true,
    packages: target.packages,
    pushed: false,
    published: [],
    alreadyPublished: target.packages.filter((pkg) => !target.npmPackages.includes(pkg)),
    githubReleases: [],
    githubReleaseLinks: [],
    rerunRequired: false,
    noRelease: false,
  };
}

export async function completeRepairTargetAtHead<Package extends ReleasePackageInfo>(
  shell: ReleaseCompletionShell<Package>,
  target: ReleaseTarget<Package>,
  dryRun: boolean,
): Promise<ReleaseSummary<Package>> {
  return completePlannedRelease(shell, {
    sha: target.sha,
    dryRun,
    packages: target.packages,
    pushed: dryRun ? false : await shell.pushReleaseRefs(target.packages, target.sha),
    npmMissingPackages: target.npmPackages,
    githubMissingPackages: target.githubPackages,
    rerunRequired: false,
  });
}

async function completePlannedRelease<Package extends ReleasePackageInfo>(
  shell: ReleaseCompletionShell<Package>,
  input: {
    sha: string;
    dryRun: boolean;
    packages: Package[];
    pushed: boolean;
    npmMissingPackages: Package[];
    githubMissingPackages: Package[];
    rerunRequired: boolean;
  },
): Promise<ReleaseSummary<Package>> {
  const plan = planPublishActions({
    releasePackages: input.packages,
    npmMissingPackages: input.npmMissingPackages,
    githubMissingPackages: input.githubMissingPackages,
    needs: input.npmMissingPackages.length > 0 ? shell.releaseNeeds(input.packages) : new Map(),
  });
  if (plan.buildProjects.length > 0) {
    await shell.buildReleaseCandidate(plan.publishPackages.map((action) => action.pkg));
  }
  const downloadable = new Set<Package>();
  for (const { pkg, distTag, awaits } of plan.publishPackages) {
    // npm shows a version before it can be installed, so a dependent published too early is a broken install.
    for (const needed of input.dryRun ? [] : awaits) {
      if (!downloadable.has(needed)) {
        await awaitDownload(shell, needed, pkg);
        downloadable.add(needed);
      }
    }
    await shell.publishPackage(pkg, distTag, input.dryRun);
  }
  const githubReleaseLinks: Array<{ pkg: Package; url: string }> = [];
  for (const pkg of plan.githubReleasePackages) {
    const url = await shell.createGithubRelease(pkg, input.dryRun);
    if (url) {
      githubReleaseLinks.push({ pkg, url });
    }
  }

  return {
    sha: input.sha,
    dryRun: input.dryRun,
    packages: input.packages,
    pushed: input.pushed,
    published: input.dryRun ? [] : plan.publishPackages.map((action) => action.pkg),
    alreadyPublished: input.packages.filter((pkg) => !input.npmMissingPackages.includes(pkg)),
    githubReleases: input.dryRun ? [] : plan.githubReleasePackages,
    githubReleaseLinks,
    rerunRequired: input.rerunRequired,
    noRelease: false,
  };
}
