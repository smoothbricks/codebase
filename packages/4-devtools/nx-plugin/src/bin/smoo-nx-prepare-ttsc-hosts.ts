#!/usr/bin/env node
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, realpathSync, rmSync } from 'node:fs';
import { dirname, join, relative, resolve } from 'node:path';
import { discoverTtscHostPlanNode } from '../ttsc-host-node.js';

// Materializes every ttsc native plugin host binary a package's Bun test suite can
// load through @smoothbricks/validation/bun/preload into TTSC_CACHE_DIR (default
// .cache/ttsc-plugin-hosts), clearing stale host binaries first so the cached Nx
// output directory holds only active hosts.
//
// Uses the exact same canonical discovery planner (`discoverTtscHostPlanNode`)
// as `@smoothbricks/nx-plugin` target inference so cache keys and built hosts
// can never drift apart.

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
process.env.TTSC_CACHE_DIR = cacheDir;

rmSync(join(cacheDir, 'plugins'), { recursive: true, force: true });
mkdirSync(cacheDir, { recursive: true });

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

for (const entry of [...plan.ownConfigs, ...plan.depConfigs]) {
  const cwd = resolve(workspaceReal, entry.cwd);
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: ttsc prepare compiles Go plugin hosts under the enclosing Nx task bound
  const prepared = spawnSync(ttscBin, ['prepare', '-p', entry.tsconfig], {
    cwd,
    env: { ...process.env, TTSC_CACHE_DIR: cacheDir },
    stdio: 'inherit',
  });
  if (prepared.error) throw prepared.error;
  if (prepared.status !== 0) {
    process.stderr.write(
      `smoo-nx-prepare-ttsc-hosts: ttsc prepare -p ${entry.tsconfig} in ${cwd} exited ${String(prepared.status ?? prepared.signal)}\n`,
    );
    process.exit(prepared.status ?? 1);
  }
}
