import { execFileSync } from 'node:child_process';
import { FsTree } from 'nx/src/generators/tree.js';
import { createGitIgnoreChecker } from 'nx/src/utils/ignore.js';

export type DotInputViolation =
  | { readonly kind: 'missing-dot-all'; readonly message: string }
  | {
      readonly kind: 'missing-reinclusion';
      readonly prefix: string;
      readonly trackedPaths: readonly string[];
      readonly message: string;
    }
  | { readonly kind: 'ignored-by-nx'; readonly path: string; readonly message: string };

export interface DotInputsCheckResult {
  readonly trackedDotPaths: readonly string[];
  readonly violations: readonly DotInputViolation[];
}

/**
 * Pure `.nxignore` rule check: ensures `.*` is present and every dot-prefixed prefix among `trackedDotPaths` is
 * explicitly re-included with `!/<prefix>` after the last `.*`.
 */
export function findDotInputRuleViolations(
  nxignoreText: string,
  trackedDotPaths: readonly string[],
): DotInputViolation[] {
  const rules = nxignoreText.split('\n').map((line) => line.trimEnd());
  const lastDotAll = rules.lastIndexOf('.*');
  const violations: DotInputViolation[] = [];

  if (lastDotAll === -1) {
    violations.push({
      kind: 'missing-dot-all',
      message: '.nxignore has no `.*` line, so untracked dot paths are not ignored',
    });
  }

  const missing = new Map<string, string[]>();
  for (const path of trackedDotPaths) {
    const parts = path.split('/');
    for (const [index, part] of parts.entries()) {
      if (!part.startsWith('.')) continue;
      const prefix = parts.slice(0, index + 1).join('/');
      if (rules.lastIndexOf(`!/${prefix}`) <= lastDotAll) {
        const paths = missing.get(prefix);
        if (paths === undefined) missing.set(prefix, [path]);
        else paths.push(path);
      }
    }
  }
  for (const [prefix, trackedPaths] of missing) {
    violations.push({
      kind: 'missing-reinclusion',
      prefix,
      trackedPaths,
      message: `missing "!/${prefix}" after ".*" in .nxignore (tracked: ${trackedPaths.join(', ')})`,
    });
  }
  return violations;
}

/** List every git-tracked path under `workspaceRoot` that contains a dot-prefixed path segment. */
export function trackedDotPathsInRepo(workspaceRoot: string): string[] {
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a local git tracked-files listing whose length is its own read of the index: it asks no remote, and a held index.lock fails it at once
  return execFileSync('git', ['ls-files', '-z', '--full-name'], {
    cwd: workspaceRoot,
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
  })
    .split('\0')
    .filter((path) => path !== '' && path.split('/').some((part) => part.startsWith('.')));
}

/**
 * Full workspace check: validates `.nxignore` `.*` + `!/<prefix>` rules and verifies Nx's own `createGitIgnoreChecker`
 * does not exclude any tracked dot path from Nx's file index.
 */
export function checkDotInputs(
  workspaceRoot: string,
  trackedDotPaths: readonly string[] = trackedDotPathsInRepo(workspaceRoot),
): DotInputsCheckResult {
  const tree = new FsTree(workspaceRoot, false);
  const nxignoreText = tree.read('.nxignore', 'utf-8') ?? '';
  const violations = findDotInputRuleViolations(nxignoreText, trackedDotPaths);
  const checker = createGitIgnoreChecker(tree);
  for (const path of trackedDotPaths) {
    if (checker.isIgnoredFile(path)) {
      violations.push({
        kind: 'ignored-by-nx',
        path,
        message: `${path}: excluded from Nx's file index by .gitignore or .nxignore`,
      });
    }
  }
  return { trackedDotPaths, violations };
}
