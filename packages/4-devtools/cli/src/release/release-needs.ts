import { getWorkspacePackages, workspaceDependencyFields } from '../lib/workspace.js';
import { collectDistInternalClosure } from '../monorepo/bundle-internal-deps.js';
import type { ReleasePackageInfo } from './core.js';

/**
 * The names each of `packages` asks for once published, read from the checked-out manifests: every dependency field,
 * and what the `dist:internal` leaves bundled into it bring along. Development dependencies count because a package may
 * write its own into the projects it creates.
 */
export function releaseNeeds(root: string, packages: readonly Pick<ReleasePackageInfo, 'name'>[]) {
  const workspacePackages = getWorkspacePackages(root);
  const manifests = new Map(workspacePackages.map((pkg) => [pkg.name, pkg.json]));
  const needs = new Map<string, string[]>();
  for (const { name } of packages) {
    const manifest = manifests.get(name);
    if (manifest === undefined) continue;
    needs.set(name, [
      ...workspaceDependencyFields.flatMap((field) => Object.keys(manifest[field] ?? {})),
      ...collectDistInternalClosure(root, manifest, workspacePackages).transitiveWorkspaceDeps.map((dep) => dep.name),
    ]);
  }
  return needs;
}
