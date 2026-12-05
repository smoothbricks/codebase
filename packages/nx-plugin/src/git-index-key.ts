import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';

export interface GitIndexKey {
  readonly tracked: string;
  readonly untracked: string;
}

const ISOLATED_GIT_ARGS = ['-c', 'core.excludesFile=/dev/null'] as const;

function isolatedGitEnv(): NodeJS.ProcessEnv {
  return {
    ...process.env,
    GIT_CONFIG_GLOBAL: '/dev/null',
    GIT_CONFIG_NOSYSTEM: '1',
  };
}

function digestGitFiles(cwd: string, args: readonly string[]): string {
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a local git file listing whose length is its own read of this repository: it asks no remote, and a held index.lock fails it at once rather than waiting, so only the operator's interrupt ends a hung one
  const stdout = execFileSync('git', [...ISOLATED_GIT_ARGS, ...args], {
    cwd,
    env: isolatedGitEnv(),
    maxBuffer: 64 * 1024 * 1024,
  });
  return createHash('sha256').update(stdout).digest('hex');
}

/**
 * Digest the tracked and untracked (non-ignored) file sets of the git checkout at `cwd` with isolated git config so
 * host-global ignore or config files cannot perturb Nx runtime-input keys.
 */
export function gitIndexKey(cwd: string): GitIndexKey {
  return {
    tracked: digestGitFiles(cwd, ['ls-files', '-z', '--cached']),
    untracked: digestGitFiles(cwd, ['ls-files', '-z', '--others', '--exclude-standard']),
  };
}

/** Canonical multi-line output printed for an Nx runtime input. */
export function formatGitIndexKey(key: GitIndexKey): string {
  return `tracked ${key.tracked}\nuntracked ${key.untracked}\n`;
}
