/**
 * The developer links an install smoo runs keeps, as the CLI sees them.
 *
 * `managed/raw/tooling/direnv/developer-links.ts` holds the one
 * implementation. A managed repository's shell entry runs the copy smoo
 * writes into its `tooling/direnv/`; `smoo monorepo update` and
 * `smoo monorepo link-git-sources` run THIS package's copy of the same file,
 * so the shell and the command keep the same links. It is resolved from the
 * installed plugin, like the secret resolver, so source and published layouts
 * agree.
 */

import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import {
  type KeepDeveloperLinks as ManagedKeepDeveloperLinks,
  type KeepDeveloperLinksOptions,
  type LinkGitSources as ManagedLinkGitSources,
  type LinkGitSourcesOptions,
  managedAssetsRoot,
} from '@smoothbricks/nx-plugin/managed-assets';
import typia from 'typia';

const MODULE_PATH = join(managedAssetsRoot, 'raw/tooling/direnv/developer-links.ts');

interface DeveloperLinksModule {
  keepDeveloperLinks?: ManagedKeepDeveloperLinks;
  linkGitSources?: ManagedLinkGitSources;
}

const isDeveloperLinksModule = typia.createIs<DeveloperLinksModule>();

/**
 * Runs `install` while keeping captured manual developer links. A successful
 * install keeps replacements selected by `options.relink` and lockfile bindings
 * for dropped declarations whose links still match their ownership receipts.
 */
export async function keepDeveloperLinks<T>(
  root: string,
  install: () => Promise<T>,
  options?: KeepDeveloperLinksOptions,
): Promise<T> {
  // Dynamic by necessity: the target is a managed raw script outside this
  // package's compiled rootDir, so no static import can name it.
  const imported: unknown = await import(pathToFileURL(MODULE_PATH).href);
  if (!isDeveloperLinksModule(imported) || typeof imported.keepDeveloperLinks !== 'function') {
    throw new Error(`${MODULE_PATH} does not export keepDeveloperLinks`);
  }
  return imported.keepDeveloperLinks(root, install, options);
}

/**
 * Reconciles `smoo.developerLinks` and `smoo.gitSources` for `root`, materializing
 * pinned 40-hex Git-source package slices into `.cache/linked-snapshots` when a
 * sibling checkout is absent or `frozenGitSources` / CI is active.
 */
export async function linkGitSources(root: string, options?: LinkGitSourcesOptions): Promise<void> {
  const imported: unknown = await import(pathToFileURL(MODULE_PATH).href);
  if (!isDeveloperLinksModule(imported) || typeof imported.linkGitSources !== 'function') {
    throw new Error(`${MODULE_PATH} does not export linkGitSources`);
  }
  await imported.linkGitSources(root, options);
}
