// The Bun shards and the `ttsc-plugin-hosts` aggregate (package.json) name the ttsc plugin hosts the
// suite loads as a TTSC_CACHE_DIR relative to this package: an Nx option cannot name an absolute path (Nx resolves
// `{workspaceRoot}/…` to a workspace-relative one). ttsc resolves a relative TTSC_CACHE_DIR against its own working
// directory, and the suite runs ttsc in fixture directories, so this process names it against the directory it started
// in before any ttsc it runs reads it. The checkout's shell exports an absolute one, which this leaves as it is.
//
// Each `ttsc-plugin-hosts-*` sub-target caches its own disjoint subset under `.cache/ttsc-plugin-hosts-parts/<group>`
// so no single remote-cache archive exceeds Cloudflare's 90 MiB / 100 MB single-PUT limit; when `TTSC_CACHE_DIR`
// points at `.cache/ttsc-plugin-hosts`, this preload links those cached host binaries into `plugins/<hash>/plugin`
// atomically before any test runs.
import { chmodSync, copyFileSync, existsSync, linkSync, mkdirSync, readdirSync, renameSync, rmSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';

const cache = process.env.TTSC_CACHE_DIR;
if (cache !== undefined && cache !== '') {
  const resolvedCache = resolve(cache);
  process.env.TTSC_CACHE_DIR = resolvedCache;
  const partsRoot = join(dirname(resolvedCache), 'ttsc-plugin-hosts-parts');
  if (existsSync(partsRoot)) {
    const destPlugins = join(resolvedCache, 'plugins');
    mkdirSync(destPlugins, { recursive: true });
    for (const group of readdirSync(partsRoot, { withFileTypes: true })) {
      if (!group.isDirectory()) continue;
      const partPlugins = join(partsRoot, group.name, 'plugins');
      if (!existsSync(partPlugins)) continue;
      for (const entry of readdirSync(partPlugins, { withFileTypes: true })) {
        if (!entry.isDirectory()) continue;
        const srcBin = join(partPlugins, entry.name, 'plugin');
        if (!existsSync(srcBin)) continue;
        const dstDir = join(destPlugins, entry.name);
        const dstBin = join(dstDir, 'plugin');
        if (existsSync(dstBin)) continue;
        mkdirSync(dstDir, { recursive: true });
        const tmpBin = join(dstDir, `.plugin.${String(process.pid)}.${Math.random().toString(36).slice(2)}`);
        try {
          linkSync(srcBin, tmpBin);
        } catch {
          copyFileSync(srcBin, tmpBin);
          chmodSync(tmpBin, 0o755);
        }
        try {
          renameSync(tmpBin, dstBin);
        } catch {
          rmSync(tmpBin, { force: true });
        }
      }
    }
  }
}
