#!/usr/bin/env node
import { realpathSync } from 'node:fs';
import { relative, resolve } from 'node:path';
import { discoverTtscHostPlanNode } from '../ttsc-host-node.js';
import { findWorkspaceRoot, prepareTtscConfigsIntoCache, resolveTtscBin } from '../ttsc-host-prepare.js';

// Materializes every ttsc native plugin host binary a package's Bun test suite can
// load through @smoothbricks/validation/bun/preload into TTSC_CACHE_DIR (default
// .cache/ttsc-plugin-hosts), clearing stale host binaries first so the cached Nx
// output directory holds only active hosts.
//
// Uses the exact same canonical discovery planner (`discoverTtscHostPlanNode`)
// as `@smoothbricks/nx-plugin` target inference so cache keys and built hosts
// can never drift apart, and coordinates compilation through `BOUNDED_EXEC_CPU_POOL`
// plus the workspace staging cache (`.cache/ttsc-plugins`) so cold runs never OOM.

const projectRoot = resolve(process.argv[2] ?? '.');
const cacheDir = resolve(projectRoot, process.env.TTSC_CACHE_DIR || '.cache/ttsc-plugin-hosts');
const workspaceRoot = findWorkspaceRoot(projectRoot);
const workspaceReal = realpathSync(workspaceRoot);
const projectReal = realpathSync(projectRoot);
const projectRel = relative(workspaceReal, projectReal).replaceAll('\\', '/') || '.';
const ttscBin = resolveTtscBin([projectRoot, workspaceRoot]);

const plan = discoverTtscHostPlanNode(workspaceReal, projectRel);
const entries = [...plan.ownConfigs, ...plan.depConfigs].map((entry) => ({
  cwd: resolve(workspaceReal, entry.cwd),
  tsconfig: entry.tsconfig,
}));

try {
  await prepareTtscConfigsIntoCache({
    workspaceReal,
    destCacheDir: cacheDir,
    ttscBin,
    entries,
    cleanDestPlugins: true,
    taskLabel: `${projectRel}:ttsc-plugin-hosts`,
  });
} catch (err) {
  process.stderr.write(`smoo-nx-prepare-ttsc-hosts: ${err instanceof Error ? err.message : String(err)}\n`);
  process.exit(1);
}
