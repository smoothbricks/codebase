#!/usr/bin/env node
import { existsSync, realpathSync } from 'node:fs';
import { dirname, join, relative, resolve } from 'node:path';
import { discoverTtscHostPlanNode } from '../ttsc-host-node.js';
import { prepareTtscConfigsIntoCache } from '../ttsc-host-prepare.js';

// Materializes every ttsc native plugin host binary a package's Bun test suite can
// load through @smoothbricks/validation/bun/preload into TTSC_CACHE_DIR (default
// .cache/ttsc-plugin-hosts), clearing stale host binaries first so the cached Nx
// output directory holds only active hosts.
//
// Uses the exact same canonical discovery planner (`discoverTtscHostPlanNode`)
// as `@smoothbricks/nx-plugin` target inference so cache keys and built hosts
// can never drift apart, and coordinates compilation through `BOUNDED_EXEC_CPU_POOL`
// plus the workspace staging cache (`.cache/ttsc-plugins`) so cold runs never OOM.

function findWorkspaceRoot(start: string): string {
  let current = start;
  while (true) {
    if (existsSync(join(current, 'nx.json'))) return current;
    const parent = dirname(current);
    if (parent === current) return start;
    current = parent;
  }
}

const projectRoot = resolve(process.argv[2] ?? '.');
const cacheDir = resolve(projectRoot, process.env.TTSC_CACHE_DIR || '.cache/ttsc-plugin-hosts');
const workspaceRoot = findWorkspaceRoot(projectRoot);
const workspaceReal = realpathSync(workspaceRoot);
const projectReal = realpathSync(projectRoot);
const projectRel = relative(workspaceReal, projectReal).replaceAll('\\', '/') || '.';

const ttscBin = (() => {
  for (const base of [projectRoot, workspaceRoot]) {
    const candidate = join(base, 'node_modules/.bin/ttsc');
    if (existsSync(candidate)) return candidate;
  }
  return 'ttsc';
})();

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
