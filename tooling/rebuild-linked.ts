#!/usr/bin/env bun
/**
 * After a land moves main: rebuild exactly the build units developer links judge stale in this checkout, so a link
 * from another checkout keeps describing HEAD (packages/4-devtools/nx-plugin/managed/raw/tooling/direnv/developer-links.ts,
 * staleBuilds). The list is the judge's own: every workspace package's stale units and the rebuild each names, batched
 * into one `nx run-many` per target so Nx loads the graph once instead of once per package. After a gated land every
 * one is an Nx cache hit, so the window in which a link refuses is seconds.
 */
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { type StaleBuild, staleBuilds } from './direnv/developer-links.js';

/** The rebuilds `judge` names for the workspace packages under `root`, each once, in a stable order. */
export function linkedRebuilds(
  root: string,
  judge: (packageName: string, directory: string) => readonly StaleBuild[],
): string[] {
  const rebuilds = new Set<string>();
  const packagesRoot = join(root, 'packages');
  const candidateDirs: string[] = [];
  for (const entry of readdirSync(packagesRoot, { withFileTypes: true })) {
    if (!entry.isDirectory()) continue;
    const directory = join(packagesRoot, entry.name);
    if (existsSync(join(directory, 'package.json'))) {
      candidateDirs.push(directory);
      continue;
    }
    for (const nested of readdirSync(directory, { withFileTypes: true })) {
      if (!nested.isDirectory()) continue;
      const nestedDir = join(directory, nested.name);
      if (existsSync(join(nestedDir, 'package.json'))) {
        candidateDirs.push(nestedDir);
      }
    }
  }
  for (const directory of candidateDirs) {
    const manifestPath = join(directory, 'package.json');
    const manifest: unknown = JSON.parse(readFileSync(manifestPath, 'utf8'));
    const name = typeof manifest === 'object' && manifest !== null ? Reflect.get(manifest, 'name') : undefined;
    if (typeof name !== 'string') continue;
    for (const stale of judge(name, directory)) rebuilds.add(stale.rebuild);
  }
  return [...rebuilds].sort();
}

const NX_RUN_SIMPLE = /^nx run ([^:\s]+):([^:\s]+)$/;

/**
 * Group plain `nx run <project>:<target>` rebuilds by target into a single `nx run-many` argv so each target pays
 * Nx graph startup once and honors `nx` on PATH. Other rebuild commands run as-is (via `nx` on PATH if they start
 * with `nx `, otherwise via `bun`).
 */
export function batchLinkedRebuilds(rebuilds: readonly string[]): string[][] {
  const byTarget = new Map<string, string[]>();
  const rest: string[][] = [];
  for (const rebuild of rebuilds) {
    const match = NX_RUN_SIMPLE.exec(rebuild);
    const project = match?.[1];
    const target = match?.[2];
    if (project !== undefined && target !== undefined) {
      const list = byTarget.get(target);
      if (list === undefined) {
        byTarget.set(target, [project]);
      } else if (!list.includes(project)) {
        list.push(project);
      }
      continue;
    }
    const parts = rebuild.split(' ').filter((part) => part.length > 0);
    if (parts.length === 0) continue;
    rest.push(parts[0] === 'nx' ? parts : ['bun', ...parts]);
  }
  const batched: string[][] = [];
  for (const target of [...byTarget.keys()].sort()) {
    const projects = [...(byTarget.get(target) ?? [])].sort();
    batched.push(['nx', 'run-many', '-t', target, '-p', projects.join(','), '--outputStyle=static-failures-only']);
  }
  return [...batched, ...rest];
}

if (import.meta.main) {
  for (const argv of batchLinkedRebuilds(linkedRebuilds(process.cwd(), staleBuilds))) {
    process.stderr.write(`rebuild-linked: ${argv.join(' ')}\n`);
    const run = Bun.spawnSync(argv, { stdio: ['inherit', 'inherit', 'inherit'] });
    if (run.exitCode !== 0) process.exit(run.exitCode ?? 1);
  }
}
