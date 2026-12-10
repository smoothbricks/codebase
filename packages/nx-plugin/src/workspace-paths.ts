import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { join, posix } from 'node:path';
import { minimatch } from 'minimatch';
import { isRecord } from './type-guards.js';
import { workspacePackagePatterns } from './workspace-manifest.js';

function normalizeRelativePath(path: string): string {
  const slashed = path.replaceAll('\\', '/');
  const normalized = posix.normalize(slashed);
  return normalized.startsWith('./') ? normalized.slice(2) : normalized;
}

function readRootWorkspacePatterns(root: string): string[] {
  const packageJsonPath = join(root, 'package.json');
  if (!existsSync(packageJsonPath)) return [];
  const parsed: unknown = JSON.parse(readFileSync(packageJsonPath, 'utf8'));
  return isRecord(parsed) ? (workspacePackagePatterns(parsed.workspaces) ?? []) : [];
}

/** List workspace package.json absolute paths on disk honoring positive and negative (`!`) `workspaces` patterns. */
export function listWorkspacePackageJsonPaths(root: string, patterns?: readonly string[]): string[] {
  const effectivePatterns = patterns ?? readRootWorkspacePatterns(root);
  const positive = effectivePatterns.filter((pattern) => !pattern.startsWith('!'));
  const negative = effectivePatterns.filter((pattern) => pattern.startsWith('!')).map((pattern) => pattern.slice(1));
  const dirs = new Set<string>();

  for (const pattern of positive) {
    if (!pattern.includes('*')) {
      const normalized = normalizeRelativePath(pattern);
      if (existsSync(join(root, normalized, 'package.json'))) {
        dirs.add(normalized);
      }
      continue;
    }
    if (!pattern.endsWith('/*')) continue;
    const base = normalizeRelativePath(pattern.slice(0, -2));
    const parent = join(root, base);
    if (!existsSync(parent)) continue;
    for (const entry of readdirSync(parent, { withFileTypes: true })) {
      if (!entry.isDirectory()) continue;
      const candidate = posix.join(base, entry.name);
      if (existsSync(join(root, candidate, 'package.json'))) {
        dirs.add(candidate);
      }
    }
  }

  const paths: string[] = [];
  for (const dir of dirs) {
    if (negative.some((neg) => minimatch(dir, normalizeRelativePath(neg)))) continue;
    paths.push(join(root, dir, 'package.json'));
  }
  return paths.sort((a, b) => a.localeCompare(b));
}

/** List workspace package.json paths under wildcard (`/*`) workspace roots while honoring `!` exclusions. */
export function listWildcardWorkspacePackageJsonPaths(root: string): string[] {
  const patterns = readRootWorkspacePatterns(root).filter(
    (pattern) => pattern.startsWith('!') || pattern.endsWith('/*'),
  );
  return listWorkspacePackageJsonPaths(root, patterns);
}
