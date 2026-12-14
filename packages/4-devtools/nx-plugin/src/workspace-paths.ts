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
function expandWorkspacePattern(root: string, pattern: string): string[] {
  const segments = normalizeRelativePath(pattern).split('/').filter(Boolean);
  let candidates = [''];
  for (const segment of segments) {
    const next: string[] = [];
    for (const current of candidates) {
      const parentDir = current === '' ? root : join(root, current);
      if (segment === '*') {
        if (!existsSync(parentDir)) continue;
        for (const entry of readdirSync(parentDir, { withFileTypes: true })) {
          if (!entry.isDirectory()) continue;
          next.push(current === '' ? entry.name : posix.join(current, entry.name));
        }
      } else {
        const candidateRel = current === '' ? segment : posix.join(current, segment);
        if (existsSync(join(root, candidateRel))) {
          next.push(candidateRel);
        }
      }
    }
    candidates = next;
  }
  return candidates.filter((dir) => dir !== '' && existsSync(join(root, dir, 'package.json')));
}

/** List workspace package.json absolute paths on disk honoring positive and negative (`!`) `workspaces` patterns. */
export function listWorkspacePackageJsonPaths(root: string, patterns?: readonly string[]): string[] {
  const effectivePatterns = patterns ?? readRootWorkspacePatterns(root);
  const positive = effectivePatterns.filter((pattern) => !pattern.startsWith('!'));
  const negative = effectivePatterns.filter((pattern) => pattern.startsWith('!')).map((pattern) => pattern.slice(1));
  const dirs = new Set<string>();

  for (const pattern of positive) {
    for (const dir of expandWorkspacePattern(root, pattern)) {
      dirs.add(dir);
    }
  }

  const paths: string[] = [];
  for (const dir of dirs) {
    if (negative.some((neg) => minimatch(dir, normalizeRelativePath(neg)))) continue;
    paths.push(join(root, dir, 'package.json'));
  }
  return paths.sort((a, b) => a.localeCompare(b));
}

/** List workspace package.json paths under wildcard (`*`) workspace roots while honoring `!` exclusions. */
export function listWildcardWorkspacePackageJsonPaths(root: string): string[] {
  const patterns = readRootWorkspacePatterns(root).filter(
    (pattern) => pattern.startsWith('!') || pattern.includes('*'),
  );
  return listWorkspacePackageJsonPaths(root, patterns);
}
