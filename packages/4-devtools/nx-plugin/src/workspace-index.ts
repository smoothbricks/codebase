import { existsSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join, resolve } from 'node:path';
import type * as NxJson from 'nx/src/config/nx-json';
import type * as NxDevkitExports from 'nx/src/devkit-exports';
import type * as NxNative from 'nx/src/native';
import type { FileData } from 'nx/src/native';
import type * as NxTransformObjects from 'nx/src/native/transform-objects';
import type * as NxPackageJsonCreateNodes from 'nx/src/plugins/package-json/create-nodes';
import type * as NxFindProjectForPath from 'nx/src/project-graph/utils/find-project-for-path';
import type * as NxTargetMerging from 'nx/src/project-graph/utils/project-configuration/target-merging';
import type * as NxCreateTaskGraph from 'nx/src/tasks-runner/create-task-graph';
import type * as NxTasksRunnerUtils from 'nx/src/tasks-runner/utils';
import type * as NxCacheDirectory from 'nx/src/utils/cache-directory';
import type * as NxWorkspaceContext from 'nx/src/utils/workspace-context';
import type * as NxWorkspaceRoot from 'nx/src/utils/workspace-root';

interface WorkspaceNxModules {
  readonly 'nx/src/config/nx-json': typeof NxJson;
  readonly 'nx/src/devkit-exports': typeof NxDevkitExports;
  readonly 'nx/src/native': typeof NxNative;
  readonly 'nx/src/native/transform-objects': typeof NxTransformObjects;
  readonly 'nx/src/plugins/package-json/create-nodes': typeof NxPackageJsonCreateNodes;
  readonly 'nx/src/project-graph/utils/find-project-for-path': typeof NxFindProjectForPath;
  readonly 'nx/src/project-graph/utils/project-configuration/target-merging': typeof NxTargetMerging;
  readonly 'nx/src/tasks-runner/create-task-graph': typeof NxCreateTaskGraph;
  readonly 'nx/src/tasks-runner/utils': typeof NxTasksRunnerUtils;
  readonly 'nx/src/utils/cache-directory': typeof NxCacheDirectory;
  readonly 'nx/src/utils/workspace-context': typeof NxWorkspaceContext;
  readonly 'nx/src/utils/workspace-root': typeof NxWorkspaceRoot;
}

const pluginRequire = createRequire(import.meta.url);

function hasInstalledNx(workspaceRoot: string): boolean {
  let directory = resolve(workspaceRoot);
  for (;;) {
    if (existsSync(join(directory, 'node_modules', 'nx', 'package.json'))) return true;
    const parent = dirname(directory);
    if (parent === directory) return false;
    directory = parent;
  }
}

/**
 * Load an Nx internal module from `workspaceRoot`'s own `node_modules/nx`, falling back to the plugin's copy only
 * when `workspaceRoot` has no installed `nx` (such as a bare fixture directory or a virtual Tree).
 *
 * When `@smoothbricks/nx-plugin` is developer-linked from another repository into an in-process Nx daemon
 * (`NX_ISOLATE_PLUGINS=false`), a static import resolves against the plugin's own `node_modules/nx` instead of the
 * consumer workspace's, creating a second, unwatched `WorkspaceContext` singleton that never receives watcher updates.
 * Resolving from `workspaceRoot` shares the exact module singleton the running daemon owns and updates.
 */
export function loadWorkspaceNx<Specifier extends keyof WorkspaceNxModules>(
  workspaceRoot: string,
  specifier: Specifier,
): WorkspaceNxModules[Specifier] {
  if (hasInstalledNx(workspaceRoot)) {
    const workspaceRequire = createRequire(join(resolve(workspaceRoot), 'package.json'));
    let resolved: string | undefined;
    try {
      resolved = workspaceRequire.resolve(specifier);
    } catch {
      resolved = undefined;
    }
    if (resolved !== undefined) return workspaceRequire(resolved);
  }
  return pluginRequire(specifier);
}

function isDaemonWorkspace(workspaceRoot: string): boolean {
  return workspaceRoot === loadWorkspaceNx(workspaceRoot, 'nx/src/utils/workspace-root').workspaceRoot;
}

/**
 * The files of Nx's workspace file index that match `globs`, workspace-relative:
 * .gitignore and .nxignore applied, `node_modules` never entered. These are
 * exactly the files Nx's hasher can read, so a value inference derives from
 * them is the same in every checkout of one tree, whatever ignored build
 * output happens to be on disk.
 *
 * The daemon serves only its own workspace's index. Any other root, such as a
 * test fixture or a foreign checkout, is read from the filesystem now
 * ({@link freshIndexedFiles}), under that root's own data directory: Nx's
 * process context for it would resolve the inherited NX_WORKSPACE_DATA_DIRECTORY,
 * this workspace's, and take its files lock and archive.
 */
export async function globIndexedFiles(workspaceRoot: string, globs: string[]): Promise<string[]> {
  return isDaemonWorkspace(workspaceRoot)
    ? loadWorkspaceNx(workspaceRoot, 'nx/src/utils/workspace-context').globWithWorkspaceContext(workspaceRoot, globs)
    : freshIndexedFiles(workspaceRoot, globs);
}

/**
 * Synchronous equivalent of {@link globIndexedFiles}, delegating to `workspaceRoot`'s own
 * `nx/src/utils/workspace-context` singleton so linked plugins share the running workspace context.
 */
export function globIndexedFilesSync(workspaceRoot: string, globs: string[]): string[] {
  return loadWorkspaceNx(workspaceRoot, 'nx/src/utils/workspace-context').globWithWorkspaceContextSync(
    workspaceRoot,
    globs,
  );
}

/**
 * Like {@link globIndexedFiles}, read from the filesystem now: a new native context, the same walk and the same ignore
 * rules, never the table of this process or of the daemon. A table only learns of a write when a watcher event reaches
 * it, so one the watcher missed leaves a deleted file listed and an added one unlisted until that process ends. What
 * runs on the files as they are asks here; what describes a graph asks {@link globIndexedFiles}.
 */
/**
 * Create a fresh native WorkspaceContext globber so callers issuing multiple globs in one step
 * (such as all-verdicts resolving both ESLint and tidy sources) walk and lock the workspace once.
 */
export function createFreshWorkspaceGlobber(workspaceRoot: string): (globs: string[]) => string[] {
  const native = loadWorkspaceNx(workspaceRoot, 'nx/src/native');
  const context = new native.WorkspaceContext(workspaceRoot, indexDataDirectory(workspaceRoot));
  return (globs: string[]) => context.glob(globs);
}

export function freshIndexedFiles(workspaceRoot: string, globs: string[]): string[] {
  return createFreshWorkspaceGlobber(workspaceRoot)(globs);
}

/**
 * Every file of Nx's workspace file index with Nx's content hash of it, workspace-relative: the hashes Nx's task
 * hasher keys every fileset on, kept current by its watcher, so a caller can tell an unchanged file without reading
 * it. The daemon serves its own workspace; any other root, such as a test fixture, is read from the filesystem now
 * ({@link freshIndexedFileData}), since the daemon's answer would be about another tree.
 */
export async function indexedFileData(workspaceRoot: string): Promise<FileData[]> {
  return isDaemonWorkspace(workspaceRoot)
    ? loadWorkspaceNx(workspaceRoot, 'nx/src/utils/workspace-context').getAllFileDataInContext(workspaceRoot)
    : freshIndexedFileData(workspaceRoot);
}

/** Like {@link indexedFileData}, read from the filesystem now, as {@link freshIndexedFiles} lists it. */
export function freshIndexedFileData(workspaceRoot: string): FileData[] {
  const native = loadWorkspaceNx(workspaceRoot, 'nx/src/native');
  return new native.WorkspaceContext(workspaceRoot, indexDataDirectory(workspaceRoot)).allFileData();
}

/**
 * Where a fresh native context of `workspaceRoot` keeps its files lock and archive. Nx's
 * `workspaceDataDirectoryForWorkspace` answers `NX_WORKSPACE_DATA_DIRECTORY` for every root, and that variable names
 * this process's workspace's data (CI points it at a shared directory outside the checkout). A walk of another root
 * there takes this workspace's files lock, and when another process holds it, loads the archive that process writes,
 * this workspace's files, as the other root's (CI's Lint, run 42738719423: the compiled-in fixtures found no crate).
 * Any other root walks under Nx's default for it, inside itself.
 */
export function indexDataDirectory(workspaceRoot: string): string {
  return isDaemonWorkspace(workspaceRoot)
    ? loadWorkspaceNx(workspaceRoot, 'nx/src/utils/cache-directory').workspaceDataDirectoryForWorkspace(workspaceRoot)
    : join(workspaceRoot, '.nx', 'workspace-data');
}
