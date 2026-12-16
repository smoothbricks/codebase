import {
  DEFAULT_CATALOG,
  type PackageJson,
  rootCatalog,
  rootCatalogPath,
} from '@smoothbricks/nx-plugin/workspace-manifest';
import {
  getWorkspacePackages,
  listPackageJsonRecords,
  readPackageJson,
  workspaceDependencyFields,
} from '../lib/workspace.js';
import { npmPackageExists, npmVersionExists } from '../release/index.js';

function rootCatalogSections(rootJson: PackageJson): Array<{ label: string; entries: Record<string, string> }> {
  const sections: Array<{ label: string; entries: Record<string, string> }> = [];
  const defaultCatalog = rootCatalog(rootJson, DEFAULT_CATALOG);
  if (defaultCatalog !== undefined) {
    sections.push({ label: rootCatalogPath(rootJson, DEFAULT_CATALOG), entries: defaultCatalog });
  }
  const workspaces = rootJson.workspaces;
  const namedHolder =
    workspaces !== undefined &&
    !Array.isArray(workspaces) &&
    (workspaces.catalog !== undefined || workspaces.catalogs !== undefined)
      ? workspaces.catalogs
      : rootJson.catalogs;
  for (const name of Object.keys(namedHolder ?? {}).sort()) {
    const entries = rootCatalog(rootJson, name);
    if (entries !== undefined) {
      sections.push({ label: rootCatalogPath(rootJson, name), entries });
    }
  }
  return sections;
}

/**
 * Every dependency on the configured private scope that is not a workspace
 * package must exist in the registry at the version it names. A pin of a
 * version nobody published (only ever `bun link`ed) installs green on one
 * machine and fails on the first clean install. Exact versions are looked up
 * exactly; ranges only need
 * the package to exist, bun's lockfile pins the rest.
 */
export async function validateConsumedScopedDependenciesExist(root: string): Promise<number> {
  const rootPkg = readPackageJson(`${root}/package.json`);
  const scope = rootPkg?.json.smoo?.privateNpm?.scope;
  if (!scope) return 0;
  const workspaceNames = new Set(getWorkspacePackages(root).map((pkg) => pkg.name));
  const seen = new Map<string, Promise<boolean>>();
  let failures = 0;
  const checkEntry = async (pkgPath: string, field: string, name: string, range: string): Promise<void> => {
    if (
      !name.startsWith(`${scope}/`) ||
      workspaceNames.has(name) ||
      range.startsWith('workspace:') ||
      range.startsWith('catalog:')
    ) {
      return;
    }
    const exact = /^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$/.test(range);
    const key = exact ? `${name}@${range}` : name;
    let probe = seen.get(key);
    if (!probe) {
      probe = exact ? npmVersionExists(root, name, range) : npmPackageExists(root, name);
      seen.set(key, probe);
    }
    if (!(await probe)) {
      console.error(
        `${pkgPath}: ${field}.${name} is "${range}", which the registry does not hold; publish it (or pin a published version).`,
      );
      failures++;
    }
  };
  for (const pkg of listPackageJsonRecords(root)) {
    for (const field of workspaceDependencyFields) {
      for (const [name, range] of Object.entries(pkg.json[field] ?? {})) {
        await checkEntry(pkg.path, field, name, range);
      }
    }
  }
  if (rootPkg) {
    for (const section of rootCatalogSections(rootPkg.json)) {
      for (const [name, range] of Object.entries(section.entries)) {
        if (typeof range === 'string') {
          await checkEntry('.', section.label, name, range);
        }
      }
    }
  }
  return failures;
}

const machineLocalSpecifier = /^(link|file|portal):/;

/**
 * A link:/file:/portal: specifier resolves on one machine and nowhere else:
 * CI and every deploy install nothing where it points. bun applies
 * `overrides`/`resolutions` and root `catalog`/`catalogs` across the workspace, so a
 * `link:` entry there stays green locally and fails the first clean CI install.
 */
export function validateNoMachineLocalSpecifiers(root: string): number {
  let failures = 0;
  for (const pkg of listPackageJsonRecords(root)) {
    for (const field of [...workspaceDependencyFields, 'overrides', 'resolutions'] as const) {
      for (const [name, range] of Object.entries(pkg.json[field] ?? {})) {
        if (typeof range !== 'string' || !machineLocalSpecifier.test(range)) continue;
        console.error(
          `${pkg.path}: ${field}.${name} is "${range}", a machine-local specifier; CI and deploys resolve nothing there. Depend on a published version (or workspace:* for a workspace package).`,
        );
        failures++;
      }
    }
    if (pkg.path === '.') {
      for (const section of rootCatalogSections(pkg.json)) {
        for (const [name, range] of Object.entries(section.entries)) {
          if (typeof range !== 'string' || !machineLocalSpecifier.test(range)) continue;
          console.error(
            `${pkg.path}: ${section.label}.${name} is "${range}", a machine-local specifier; CI and deploys resolve nothing there. Depend on a published version (or workspace:* for a workspace package).`,
          );
          failures++;
        }
      }
    }
  }
  return failures;
}
