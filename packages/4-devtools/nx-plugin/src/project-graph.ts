import { resolve } from 'node:path';
import type { ProjectGraph } from 'nx/src/devkit-exports.js';
import { loadWorkspaceNx } from './workspace-index.js';

export interface ProjectGraphLoader {
  readonly env?: NodeJS.ProcessEnv;
  readonly cwd?: string;
  readonly root?: string;
  readonly preferCached?: boolean;
  readonly readCached?: () => ProjectGraph;
  readonly createFresh?: () => Promise<ProjectGraph>;
}

function isMissingCachedProjectGraphError(error: unknown): boolean {
  return error instanceof Error && error.message.includes('No cached ProjectGraph is available');
}

/**
 * Resolve the workspace's Nx `ProjectGraph`: when running inside an Nx task for the same checkout (`NX_TASK_TARGET_PROJECT`
 * is set and `cwd` equals `root`), reuse the graph Nx already built (`readCachedProjectGraph`); when `preferCached` is set
 * for the same checkout (such as a `--key` runtime input evaluated during Nx task hashing, where `NX_TASK_TARGET_PROJECT`
 * is unset and IPCing back into the Nx daemon via `createProjectGraphAsync` would deadlock), read the cached graph directly
 * and fall back to `createProjectGraphAsync` only when no cached graph exists on disk; otherwise build a fresh graph
 * (`createProjectGraphAsync`) so standalone CLI runs never judge stale cache state.
 */
export async function resolveWorkspaceProjectGraph(loader: ProjectGraphLoader = {}): Promise<ProjectGraph> {
  const env = loader.env ?? process.env;
  const cwd = loader.cwd ?? process.cwd();
  const root = loader.root ?? loadWorkspaceNx(cwd, 'nx/src/devkit-exports').workspaceRoot;
  const readCached = loader.readCached ?? loadWorkspaceNx(root, 'nx/src/devkit-exports').readCachedProjectGraph;
  const createFresh = loader.createFresh ?? loadWorkspaceNx(root, 'nx/src/devkit-exports').createProjectGraphAsync;
  const sameCheckout = resolve(cwd) === resolve(root);
  const inNxTask = typeof env.NX_TASK_TARGET_PROJECT === 'string' && env.NX_TASK_TARGET_PROJECT.length > 0;
  if (inNxTask && sameCheckout) {
    return readCached();
  }
  if (loader.preferCached && sameCheckout) {
    try {
      return readCached();
    } catch (error) {
      if (isMissingCachedProjectGraphError(error)) {
        return createFresh();
      }
      throw error;
    }
  }
  return createFresh();
}
