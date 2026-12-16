import { existsSync, readdirSync, readFileSync, realpathSync } from 'node:fs';
import { isAbsolute, join, relative, resolve } from 'node:path';
import { discoverTtscHostPlanFromFs } from './inference.js';
import type { TtscHostDiscoveryPlan, WorkspaceFs } from './model.js';

/** Node filesystem adapter satisfying the pure `WorkspaceFs` interface used by `@smoothbricks/nx-plugin/inference`. */
export function createNodeWorkspaceFs(workspaceRoot: string): WorkspaceFs {
  return {
    exists: (workspaceRelPath) => existsSync(resolve(workspaceRoot, workspaceRelPath)),
    readText: (workspaceRelPath) => readFileSync(resolve(workspaceRoot, workspaceRelPath), 'utf8'),
    readdir: (workspaceRelPath) =>
      readdirSync(resolve(workspaceRoot, workspaceRelPath), { withFileTypes: true }).map((entry) => ({
        name: entry.name,
        isDirectory: entry.isDirectory(),
        isFile: entry.isFile(),
      })),
  };
}

/**
 * Resolve a workspace-linked dependency from `fromRelDir`'s `node_modules` first, falling back
 * to the workspace root's `node_modules`, returning its real workspace-relative directory or `null`
 * if external, missing, or nested inside `node_modules`.
 */
export function resolveWorkspaceDepRelDir(workspaceReal: string, fromRelDir: string, depName: string): string | null {
  const fromAbs = resolve(workspaceReal, fromRelDir);
  for (const base of [fromAbs, workspaceReal]) {
    const candidate = join(base, 'node_modules', depName);
    if (!existsSync(candidate)) continue;
    try {
      const real = realpathSync(candidate);
      const rel = relative(workspaceReal, real).replaceAll('\\', '/');
      if (
        rel === '' ||
        rel === '..' ||
        rel.startsWith('../') ||
        isAbsolute(rel) ||
        rel.split('/').includes('node_modules')
      ) {
        return null;
      }
      return rel;
    } catch {
      continue;
    }
  }
  return null;
}

/**
 * Discover all `ttsc` plugin host tsconfigs for `projectRel` inside `workspaceRoot` using the
 * shared Node resolver and canonical `discoverTtscHostPlanFromFs`.
 */
export function discoverTtscHostPlanNode(workspaceRoot: string, projectRel: string): TtscHostDiscoveryPlan {
  const workspaceReal = realpathSync(workspaceRoot);
  return discoverTtscHostPlanFromFs(createNodeWorkspaceFs(workspaceReal), projectRel, (fromDir, depName) =>
    resolveWorkspaceDepRelDir(workspaceReal, fromDir, depName),
  );
}
