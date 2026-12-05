import { resolve } from 'node:path';
import type { ProjectGraph } from 'nx/src/devkit-exports.js';
import { createProjectGraphAsync, readCachedProjectGraph, workspaceRoot } from 'nx/src/devkit-exports.js';

export interface ProjectGraphLoader {
  readonly env?: NodeJS.ProcessEnv;
  readonly cwd?: string;
  readonly root?: string;
  readonly readCached?: () => ProjectGraph;
  readonly createFresh?: () => Promise<ProjectGraph>;
}

/**
 * Resolve the workspace's Nx `ProjectGraph`: when running inside an Nx task for the same checkout (`NX_TASK_TARGET_PROJECT`
 * is set and `cwd` equals `root`), reuse the graph Nx already built (`readCachedProjectGraph`); otherwise build a fresh
 * graph (`createProjectGraphAsync`) so standalone CLI runs never judge stale cache state.
 */
export async function resolveWorkspaceProjectGraph(loader: ProjectGraphLoader = {}): Promise<ProjectGraph> {
  const env = loader.env ?? process.env;
  const cwd = loader.cwd ?? process.cwd();
  const root = loader.root ?? workspaceRoot;
  const readCached = loader.readCached ?? readCachedProjectGraph;
  const createFresh = loader.createFresh ?? createProjectGraphAsync;
  const inNxTask = typeof env.NX_TASK_TARGET_PROJECT === 'string' && env.NX_TASK_TARGET_PROJECT.length > 0;
  if (inNxTask && resolve(cwd) === resolve(root)) {
    return readCached();
  }
  return createFresh();
}
