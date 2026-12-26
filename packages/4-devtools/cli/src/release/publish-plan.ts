import { npmDistTagForVersion, type ReleasePackageInfo } from './core.js';

export interface PublishPackageAction<Package extends ReleasePackageInfo = ReleasePackageInfo> {
  pkg: Package;
  distTag: string;
  /** The release's packages this one needs that are on npm by its turn, from this run or an earlier one. */
  awaits: Package[];
}

export interface PublishPlan<Package extends ReleasePackageInfo = ReleasePackageInfo> {
  buildProjects: string[];
  publishPackages: Array<PublishPackageAction<Package>>;
  githubReleasePackages: Package[];
}

export interface PublishPlanInput<Package extends ReleasePackageInfo = ReleasePackageInfo> {
  releasePackages: Package[];
  npmMissingPackages: Package[];
  githubMissingPackages: Package[];
  /** The package names each release package names as dependencies; names outside the release are ignored. */
  needs: ReadonlyMap<string, readonly string[]>;
}

export function planPublishActions<Package extends ReleasePackageInfo>(
  input: PublishPlanInput<Package>,
): PublishPlan<Package> {
  const npmMissingNames = packageNameSet(input.npmMissingPackages);
  const githubMissingNames = packageNameSet(input.githubMissingPackages);
  const npmPackages = input.releasePackages.filter((pkg) => npmMissingNames.has(pkg.name));
  const githubReleasePackages = input.releasePackages.filter((pkg) => githubMissingNames.has(pkg.name));

  return {
    buildProjects: npmPackages.map((pkg) => pkg.projectName),
    publishPackages: orderPublishActions(input.releasePackages, npmPackages, input.needs),
    githubReleasePackages,
  };
}

/**
 * Each package after the ones it needs, directly or not. A package needs everything its needs do and those needs
 * themselves, so ordering by how much of the release each one needs is enough. Packages that need each other need
 * equally much and, the sort being stable, keep their release order; the first of them awaits none of the later ones.
 */
function orderPublishActions<Package extends ReleasePackageInfo>(
  releasePackages: readonly Package[],
  npmPackages: readonly Package[],
  needs: ReadonlyMap<string, readonly string[]>,
): Array<PublishPackageAction<Package>> {
  const releaseNames = packageNameSet(releasePackages);
  const pending = new Set(npmPackages);
  return npmPackages
    .map((pkg) => ({ pkg, needed: collectNeeds(pkg.name, needs, releaseNames) }))
    .sort((left, right) => left.needed.size - right.needed.size)
    .map(({ pkg, needed }) => {
      const awaits = releasePackages.filter((other) => needed.has(other.name) && !pending.has(other));
      pending.delete(pkg);
      return { pkg, distTag: npmDistTagForVersion(pkg.version), awaits };
    });
}

/** `name` and every package of the release it needs, directly or not. */
function collectNeeds(
  name: string,
  needs: ReadonlyMap<string, readonly string[]>,
  releaseNames: ReadonlySet<string>,
): Set<string> {
  // A set visits what is added while it is walked, so this reaches every level.
  const collected = new Set([name]);
  for (const current of collected) {
    for (const need of needs.get(current) ?? []) {
      if (releaseNames.has(need)) collected.add(need);
    }
  }
  return collected;
}

function packageNameSet(packages: readonly ReleasePackageInfo[]): Set<string> {
  return new Set(packages.map((pkg) => pkg.name));
}
