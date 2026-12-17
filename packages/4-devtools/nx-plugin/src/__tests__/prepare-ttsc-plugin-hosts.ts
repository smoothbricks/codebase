/**
 * The `ttsc-plugin-hosts` target's command (package.json): builds, through ttsc's own `prepare`, every ttsc plugin host
 * the Bun shards load into the `TTSC_CACHE_DIR` the target names, its output: this package's own (the Bun preload
 * transforms the suite through its configs) and those of the TypeScript emit executor's fixtures
 * (`PLUGIN_HOST_FIXTURES`). The shards depend on the target and name the same directory, so they only load built hosts
 * and never compile one inside their run (rule ttsc-build-own-task). ttsc names each host by a hash of what it is built
 * from and skips a host it already holds.
 *
 * `--group <own|typia|side-output|dialect>` prepares a disjoint subset into its own cache directory so each cached Nx
 * archive stays well under Cloudflare's 90 MiB / 100 MB single-PUT ceiling. `--assemble` links or copies those cached
 * parts into `TTSC_CACHE_DIR` (`.cache/ttsc-plugin-hosts`).
 */
import { chmodSync, copyFileSync, existsSync, linkSync, mkdirSync, readdirSync, realpathSync, rmSync } from 'node:fs';
import { rm } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';
import { acquireTtscPrepareLease, publishPreparedPluginBinary, runSingleTtscPrepare } from '../ttsc-host-prepare.js';
import { PLUGIN_HOST_FIXTURES } from './typescript-emit-fixtures.js';

const destCacheDir = resolve(process.env.TTSC_CACHE_DIR || '.cache/ttsc-plugin-hosts');
const PARTS_ROOT = '.cache/ttsc-plugin-hosts-parts';
const GROUPS = ['own', 'typia', 'side-output', 'dialect'] as const;
type GroupName = (typeof GROUPS)[number];

function findWorkspaceRoot(start: string): string {
  let current = start;
  while (true) {
    if (existsSync(join(current, 'nx.json'))) return current;
    const parent = dirname(current);
    if (parent === current) return start;
    current = parent;
  }
}

const workspaceRoot = findWorkspaceRoot(process.cwd());
const workspaceReal = realpathSync(workspaceRoot);
const ttscBin = (() => {
  for (const base of [process.cwd(), workspaceRoot]) {
    const candidate = join(base, 'node_modules/.bin/ttsc');
    if (existsSync(candidate)) return candidate;
  }
  return 'ttsc';
})();

async function runGroupPrepared(
  group: GroupName,
  stagingCacheDir: string,
  gomaxprocs: number,
  collected: Map<string, string>,
): Promise<void> {
  const prepareOne = (label: string, cwd: string, tsconfig: string): void => {
    const built = runSingleTtscPrepare(ttscBin, { cwd, tsconfig, label }, stagingCacheDir, gomaxprocs);
    for (const [relKey, srcBin] of built) {
      collected.set(relKey, srcBin);
    }
  };
  const prepareFixture = async (host: keyof typeof PLUGIN_HOST_FIXTURES): Promise<void> => {
    const root = await PLUGIN_HOST_FIXTURES[host]();
    try {
      prepareOne(`the ${host} host`, root, 'tsconfig.lib.json');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  };

  switch (group) {
    case 'own':
      for (const tsconfig of [
        'tsconfig.test.json',
        'tsconfig.lib.json',
        'tsconfig.json',
        'managed/raw/tsconfig.lib.json',
      ]) {
        prepareOne(`this package's ${tsconfig}`, process.cwd(), tsconfig);
      }
      return;
    case 'typia':
      await prepareFixture('typia');
      await prepareFixture('lmao-ttsc on the utility host');
      return;
    case 'side-output':
      await prepareFixture('side-output-plugin on the utility host');
      await prepareFixture('side-output-plugin on the typia host');
      return;
    case 'dialect':
      await prepareFixture('dialect-plugin on the utility host');
      await prepareFixture('dialect-plugin on the typia host');
      return;
  }
}

async function prepareGroups(groups: readonly GroupName[]): Promise<void> {
  let stagingCacheDir = resolve(join(workspaceReal, '.cache', 'ttsc-plugins'));
  try {
    mkdirSync(join(stagingCacheDir, 'plugins'), { recursive: true });
  } catch {
    stagingCacheDir = destCacheDir;
  }
  if (resolve(stagingCacheDir) !== destCacheDir) {
    rmSync(join(destCacheDir, 'plugins'), { recursive: true, force: true });
  }
  mkdirSync(join(destCacheDir, 'plugins'), { recursive: true });
  mkdirSync(join(stagingCacheDir, 'plugins'), { recursive: true });
  const sameCache = realpathSync(stagingCacheDir) === realpathSync(destCacheDir);

  const lease = await acquireTtscPrepareLease(
    workspaceReal,
    process.env,
    `nx-plugin:ttsc-plugin-hosts-${groups.join('+')}`,
  );
  const collected = new Map<string, string>();
  try {
    for (const group of groups) {
      await runGroupPrepared(group, stagingCacheDir, lease.tokens, collected);
    }
    if (!sameCache) {
      for (const [relKey, srcBin] of [...collected.entries()].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) {
        publishPreparedPluginBinary(srcBin, join(destCacheDir, 'plugins', relKey));
      }
    }
  } finally {
    lease.release();
  }
}

function assembleParts(): void {
  const destPlugins = join(destCacheDir, 'plugins');
  mkdirSync(destPlugins, { recursive: true });
  let linked = 0;
  for (const group of GROUPS) {
    const partPlugins = resolve(PARTS_ROOT, group, 'plugins');
    if (!existsSync(partPlugins)) {
      throw new Error(`missing ttsc plugin hosts part directory: ${partPlugins}`);
    }
    for (const entry of readdirSync(partPlugins, { withFileTypes: true })) {
      if (!entry.isDirectory()) continue;
      const srcBin = join(partPlugins, entry.name, 'plugin');
      if (!existsSync(srcBin)) continue;
      const dstDir = join(destPlugins, entry.name);
      const dstBin = join(dstDir, 'plugin');
      mkdirSync(dstDir, { recursive: true });
      rmSync(dstBin, { force: true });
      try {
        linkSync(srcBin, dstBin);
      } catch {
        copyFileSync(srcBin, dstBin);
        chmodSync(dstBin, 0o755);
      }
      linked += 1;
    }
  }
  if (linked === 0) {
    throw new Error(`assembled 0 ttsc plugin host binaries from ${resolve(PARTS_ROOT)}`);
  }
}

const args = process.argv.slice(2);
if (args.includes('--assemble')) {
  assembleParts();
} else {
  const groupIdx = args.indexOf('--group');
  if (groupIdx !== -1) {
    const raw = args[groupIdx + 1];
    if (raw !== 'own' && raw !== 'typia' && raw !== 'side-output' && raw !== 'dialect') {
      throw new Error(`unknown --group ${String(raw)}; expected one of ${GROUPS.join(', ')}`);
    }
    await prepareGroups([raw]);
  } else {
    await prepareGroups(GROUPS);
  }
}
