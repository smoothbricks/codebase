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
import { spawnSync } from 'node:child_process';
import { chmodSync, copyFileSync, existsSync, linkSync, mkdirSync, readdirSync, rmSync } from 'node:fs';
import { rm } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { PLUGIN_HOST_FIXTURES } from './typescript-emit-fixtures.js';

if (process.env.TTSC_CACHE_DIR) process.env.TTSC_CACHE_DIR = resolve(process.env.TTSC_CACHE_DIR);

const PARTS_ROOT = '.cache/ttsc-plugin-hosts-parts';
const GROUPS = ['own', 'typia', 'side-output', 'dialect'] as const;
type GroupName = (typeof GROUPS)[number];

function prepare(host: string, cwd: string, tsconfig: string): void {
  const prepared = spawnSync('ttsc', ['prepare', '-p', tsconfig], { cwd, stdio: 'inherit' });
  if (prepared.error) throw prepared.error;
  if (prepared.status !== 0) {
    throw new Error(`ttsc prepare of ${host} exited ${String(prepared.status ?? prepared.signal)}`);
  }
}

async function prepareFixture(host: keyof typeof PLUGIN_HOST_FIXTURES): Promise<void> {
  const root = await PLUGIN_HOST_FIXTURES[host]();
  try {
    prepare(`the ${host} host`, root, 'tsconfig.lib.json');
  } finally {
    await rm(root, { recursive: true, force: true });
  }
}

async function runGroup(group: GroupName): Promise<void> {
  switch (group) {
    case 'own':
      for (const tsconfig of [
        'tsconfig.test.json',
        'tsconfig.lib.json',
        'tsconfig.json',
        'managed/raw/tsconfig.lib.json',
      ]) {
        prepare(`this package's ${tsconfig}`, process.cwd(), tsconfig);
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

function assembleParts(): void {
  const destCache = resolve(process.env.TTSC_CACHE_DIR || '.cache/ttsc-plugin-hosts');
  const destPlugins = join(destCache, 'plugins');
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
    await runGroup(raw);
  } else {
    for (const group of GROUPS) {
      await runGroup(group);
    }
  }
}
