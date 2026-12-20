import { join } from 'node:path';
import {
  dependencyVersion,
  ensureDependencyMap,
  ensureEngines,
  type PackageJson,
  parseStringArrayText,
  readJsonObject,
  setDependencyVersion,
  setPackageStringField,
  setStringProperty,
  writeJsonObject,
} from '../lib/json.js';
import { runText } from '../lib/run.js';

export interface RuntimeVersions {
  node: string;
  bun: string;
}

const SEMVER_BUILD_METADATA = /^[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*$/;

/** Strip a valid SemVer 2.0.0 §10 `+...` build-metadata suffix; leave malformed strings unchanged to fail closed. */
function stripBuildMetadata(version: string): string {
  const plus = version.indexOf('+');
  if (plus < 0) return version;
  return SEMVER_BUILD_METADATA.test(version.slice(plus + 1)) ? version.slice(0, plus) : version;
}

/**
 * Live runtime versions of the `bun` and `node` the shell's PATH resolves — the single source sync AND validate derive
 * from, and the same binaries shell entry probes for drift. The devenv shell declares them; reading a checkout path
 * instead (`tooling/direnv/.devenv/profile`, a link any other activation of the checkout re-points) wrote that link's
 * version over the shell's.
 */
export async function runtimeVersionsFromPath(root: string): Promise<RuntimeVersions> {
  return {
    node: (await runText('node', ['--version'], root)).trim().replace(/^v/, ''),
    bun: stripBuildMetadata((await runText('bun', ['--version'], root)).trim()),
  };
}

export async function syncRootRuntimeVersions(root: string): Promise<void> {
  const packageJsonPath = join(root, 'package.json');
  const packageJson = readJsonObject(packageJsonPath);
  if (!packageJson) {
    throw new Error('package.json not found or invalid');
  }
  const { node: nodeVersion, bun: bunVersion } = await runtimeVersionsFromPath(root);
  const nodeMajor = nodeVersion.split('.', 1)[0];
  if (!nodeMajor) {
    throw new Error(`Unable to derive Node major version from ${nodeVersion}`);
  }

  let changed = false;
  const engines = ensureEngines(packageJson);
  changed = setStringProperty(engines, 'node', `>=${nodeMajor}.0.0`) || changed;
  changed = setPackageStringField(packageJson, 'packageManager', `bun@${bunVersion}`) || changed;
  const devDependencies = ensureDependencyMap(packageJson, 'devDependencies');
  changed =
    setDependencyVersion(
      packageJson,
      devDependencies,
      '@types/node',
      await runtimeTypesRange(root, '@types/node', nodeVersion, 'major'),
    ) || changed;
  changed =
    setDependencyVersion(
      packageJson,
      devDependencies,
      '@types/bun',
      await runtimeTypesRange(root, '@types/bun', bunVersion, 'exact'),
    ) || changed;

  if (changed) {
    writeJsonObject(packageJsonPath, packageJson);
    console.log('updated        package.json runtime versions');
  }
}

/**
 * Validate that package.json runtime pins agree with the LIVE PATH runtimes,
 * never a stored template. Offline by design: structural alignment only
 * (Node types float within the runtime major; Bun types are one exact version) — the registry
 * is not consulted. Repair: `smoo monorepo init --runtime-only` inside the devenv shell.
 */
export async function validateRootRuntimeVersions(root: string): Promise<number> {
  const packageJson = readJsonObject(join(root, 'package.json'));
  if (!packageJson) {
    console.error('package.json not found or invalid');
    return 1;
  }
  return validateRuntimePins(packageJson, await runtimeVersionsFromPath(root));
}

export function validateRuntimePins(packageJson: PackageJson, runtime: RuntimeVersions): number {
  const nodeMajor = runtime.node.split('.', 1)[0];
  if (!nodeMajor) {
    throw new Error(`Unable to derive Node major version from ${runtime.node}`);
  }
  let failures = 0;
  const repair = 'run `smoo monorepo init --runtime-only` inside the devenv shell';
  const enginesNode = packageJson.engines?.node ?? null;
  if (enginesNode !== `>=${nodeMajor}.0.0`) {
    console.error(
      `package.json engines.node is ${enginesNode ?? 'missing'} but the PATH node is v${runtime.node} — expected >=${nodeMajor}.0.0; ${repair}`,
    );
    failures++;
  }
  const packageManager = packageJson.packageManager ?? null;
  const pathBunCore = stripBuildMetadata(runtime.bun);
  if (packageManager !== `bun@${pathBunCore}`) {
    console.error(
      `package.json packageManager is ${packageManager ?? 'missing'} but the PATH bun is ${runtime.bun} — expected bun@${pathBunCore}; ${repair}`,
    );
    failures++;
  }
  // manifest only on Bun new enough to keep the lockfile fresh (the stale
  // guard this replaced failed on 1.4.2). Older Buns silently embed stale
  // versions, so they fail here with upgrade guidance instead of shipping
  // bad tarballs.
  const minimumBunVersion = '1.4.2';
  const pathBun = parseVersionLenient(pathBunCore);
  if (!pathBun || compareVersions(pathBun, minimumBunVersion) < 0) {
    console.error(
      `PATH bun is ${runtime.bun} but smoo requires bun >= ${minimumBunVersion} for workspace pack resolution; upgrade the shell bun, ${repair}`,
    );
    failures++;
  }
  const typesNode =
    dependencyVersion(packageJson, 'devDependencies', packageJson.devDependencies, '@types/node')?.version ?? null;
  const typesNodeParts = typesNode ? /^\^(\d+)\.(\d+)\.(\d+)$/.exec(typesNode) : null;
  if (!typesNodeParts || typesNodeParts[1] !== nodeMajor) {
    console.error(
      `package.json @types/node is ${typesNode ?? 'missing'} but the PATH node is v${runtime.node} — expected a caret range within the runtime major (^${nodeMajor}.x.y); ${repair}`,
    );
    failures++;
  }
  return failures;
}

type RuntimeTypesPinMode = 'major' | 'exact';

async function runtimeTypesRange(
  root: string,
  packageName: string,
  runtimeVersion: string,
  pinMode: RuntimeTypesPinMode,
): Promise<string> {
  const versionsText = await runText('bun', ['pm', 'view', packageName, 'versions', '--json'], root);
  const versions = parseStringArrayText(versionsText);
  if (!versions) {
    throw new Error(`Unable to read published ${packageName} versions`);
  }
  return runtimeTypesRangeForPublishedVersions(packageName, runtimeVersion, pinMode, versions);
}

export function runtimeTypesRangeForPublishedVersions(
  packageName: string,
  runtimeVersion: string,
  pinMode: RuntimeTypesPinMode,
  versions: readonly string[],
): string {
  const normalizedRuntimeVersion = stripBuildMetadata(runtimeVersion);
  const parsedRuntimeVersion = parseVersion(normalizedRuntimeVersion);
  if (!parsedRuntimeVersion) {
    throw new Error(`Unable to parse runtime version ${runtimeVersion}`);
  }

  if (pinMode === 'major') {
    const runtimeMajor = parsedRuntimeVersion[0].toString();
    // Anchor the range at the newest published types in the runtime major. The caret
    // admits later patches and minors without crossing into a different Node major.
    const latestInMajor = latestVersion(versions.filter((version) => versionMajor(version) === runtimeMajor));
    if (!latestInMajor) {
      throw new Error(`Unable to find published ${packageName} versions for runtime major ${runtimeMajor}`);
    }
    return `^${latestInMajor}`;
  }
  if (versions.includes(normalizedRuntimeVersion)) {
    return normalizedRuntimeVersion;
  }

  const latest = latestVersion(versions);
  if (!latest) {
    throw new Error(`Unable to find any published ${packageName} versions`);
  }

  console.warn(`${packageName} has no published types for runtime ${runtimeVersion}; using ${latest}`);
  return latest;
}

function latestVersion(versions: readonly string[]): string | null {
  let latest: string | null = null;
  for (const version of versions) {
    if (!parseVersion(version)) {
      continue;
    }
    if (!latest || compareVersions(version, latest) > 0) {
      latest = version;
    }
  }
  return latest;
}

function compareVersions(left: string, right: string): number {
  const leftParts = parseVersion(left);
  const rightParts = parseVersion(right);
  if (!leftParts || !rightParts) {
    return 0;
  }
  for (let index = 0; index < leftParts.length; index++) {
    const diff = leftParts[index] - rightParts[index];
    if (diff !== 0) {
      return diff;
    }
  }
  return 0;
}

function versionMajor(version: string): string | null {
  return parseVersion(version)?.[0].toString() ?? null;
}

function parseVersion(version: string): [number, number, number] | null {
  const match = /^(\d+)\.(\d+)\.(\d+)$/.exec(version);
  return match ? [Number(match[1]), Number(match[2]), Number(match[3])] : null;
}

/** Leading numeric triple of a runtime version, tolerating suffixes like `-canary`. */
function parseVersionLenient(version: string): string | null {
  const match = /^(\d+)\.(\d+)\.(\d+)/.exec(version);
  return match ? `${match[1]}.${match[2]}.${match[3]}` : null;
}
