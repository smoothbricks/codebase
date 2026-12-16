import { describe, expect, it, spyOn } from 'bun:test';
import { spawnSync } from 'node:child_process';
import {
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readlinkSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { linkGitSources } from './developer-links.js';
import { pinGitSources, validateGitSourcesPolicy } from './git-sources.js';

function git(cwd: string, args: string[]): string {
  const res = spawnSync('git', args, {
    cwd,
    encoding: 'utf8',
    env: {
      ...process.env,
      GIT_AUTHOR_NAME: 'Test',
      GIT_AUTHOR_EMAIL: 'test@example.com',
      GIT_COMMITTER_NAME: 'Test',
      GIT_COMMITTER_EMAIL: 'test@example.com',
      GIT_CONFIG_GLOBAL: '/dev/null',
      GIT_CONFIG_NOSYSTEM: '1',
    },
  });
  if (res.status !== 0) {
    throw new Error(`git ${args.join(' ')} failed in ${cwd}: ${res.stderr}`);
  }
  return res.stdout.trim();
}

function writeJson(filePath: string, value: unknown): void {
  mkdirSync(dirname(filePath), { recursive: true });
  writeFileSync(filePath, `${JSON.stringify(value, null, 2)}\n`);
}

describe('smoo.gitSources policy, remote-verified pinning, and slice materialization', () => {
  it('validates smoo.gitSources offline without touching the network', () => {
    const base = mkdtempSync(join(tmpdir(), 'smoo-git-sources-policy-'));
    const spy = spyOn(console, 'error').mockImplementation(() => {});
    try {
      writeJson(join(base, 'package.json'), {
        name: '@test/consumer',
        private: true,
        smoo: {
          gitSources: {
            provider: { remote: 'https://example.invalid/org/provider.git', rev: 'main' },
          },
          developerLinks: {
            '@provider/pkg': '../provider/packages/pkg',
            '@other/pkg': '../unlisted/packages/pkg',
          },
        },
      });
      expect(validateGitSourcesPolicy(base)).toBe(2);

      writeJson(join(base, 'package.json'), {
        name: '@test/consumer',
        private: true,
        smoo: {
          gitSources: {
            provider: {
              remote: 'https://example.invalid/org/provider.git',
              rev: '0123456789abcdef0123456789abcdef01234567',
            },
          },
          developerLinks: {
            '@provider/pkg': '../provider/packages/pkg',
          },
        },
      });
      expect(validateGitSourcesPolicy(base)).toBe(0);
    } finally {
      spy.mockRestore();
      rmSync(base, { recursive: true, force: true });
    }
  });

  it('refuses dirty or unpushed sibling commits with UNPUSHED_LINK_REV, pins pushed HEAD, and materializes built slices in CI / absent-sibling mode', async () => {
    const sandbox = mkdtempSync(join(tmpdir(), 'smoo-git-sources-e2e-'));
    const cacheDir = join(sandbox, 'git-cache');
    const bareRemote = join(sandbox, 'provider-remote.git');
    const siblingDir = join(sandbox, 'workspace', 'provider');
    const consumerDir = join(sandbox, 'workspace', 'consumer');
    const prevCache = process.env.SMOO_GIT_SOURCES_CACHE;
    const prevGhActions = process.env.GITHUB_ACTIONS;

    try {
      mkdirSync(bareRemote, { recursive: true });
      git(bareRemote, ['init', '--bare', '--initial-branch=main']);

      mkdirSync(siblingDir, { recursive: true });
      git(siblingDir, ['init', '--initial-branch=main']);
      git(siblingDir, ['config', 'commit.gpgsign', 'false']);
      git(siblingDir, ['remote', 'add', 'origin', bareRemote]);

      writeJson(join(siblingDir, 'package.json'), {
        name: '@provider/root',
        private: true,
        workspaces: ['packages/*'],
      });
      writeJson(join(siblingDir, 'packages/sched/package.json'), {
        name: '@provider/sched',
        version: '0.0.1',
        type: 'module',
        files: ['dist', 'src'],
        exports: {
          './package.json': './package.json',
          '.': './dist/index.js',
        },
        scripts: {
          build: 'mkdir -p dist && printf "export const answer = 42;\\n" > dist/index.js',
        },
      });
      mkdirSync(join(siblingDir, 'packages/sched/src'), { recursive: true });
      writeFileSync(join(siblingDir, 'packages/sched/src/index.ts'), 'export const answer = 42;\n');

      git(siblingDir, ['add', '.']);
      git(siblingDir, ['commit', '-m', 'feat: initial provider package']);
      const unpushedHead = git(siblingDir, ['rev-parse', 'HEAD']);

      // Set up consumer workspace with an installed stub for @provider/sched
      writeJson(join(consumerDir, 'package.json'), {
        name: '@consumer/root',
        private: true,
        workspaces: ['packages/*'],
        smoo: {
          gitSources: {
            provider: {
              remote: bareRemote,
              rev: '0000000000000000000000000000000000000000',
            },
          },
          developerLinks: {
            '@provider/sched': '../provider/packages/sched',
          },
        },
      });
      writeJson(join(consumerDir, 'bun.lock'), {
        lockfileVersion: 1,
        workspaces: {
          '': { name: '@consumer/root' },
          'packages/app': { name: '@consumer/app', dependencies: { '@provider/sched': '0.0.0-bootstrap.0' } },
        },
      });
      writeJson(join(consumerDir, 'packages/app/package.json'), {
        name: '@consumer/app',
        version: '0.0.0',
        dependencies: { '@provider/sched': '0.0.0-bootstrap.0' },
      });
      // Simulate Bun's installed stub link into node_modules/.bun
      const stubStorePkg = join(
        consumerDir,
        'node_modules/.bun/@provider+sched@0.0.0-bootstrap.0/node_modules/@provider/sched',
      );
      writeJson(join(stubStorePkg, 'package.json'), { name: '@provider/sched', version: '0.0.0-bootstrap.0' });
      mkdirSync(join(consumerDir, 'packages/app/node_modules/@provider'), { recursive: true });
      spawnSync(
        'ln',
        ['-s', '../../../../node_modules/.bun/@provider+sched@0.0.0-bootstrap.0/node_modules/@provider/sched', 'sched'],
        { cwd: join(consumerDir, 'packages/app/node_modules/@provider') },
      );

      // 1. Unpushed commit refuses with UNPUSHED_LINK_REV
      await expect(pinGitSources(consumerDir)).rejects.toThrow(/UNPUSHED_LINK_REV/);
      expect(unpushedHead).toHaveLength(40);

      // 2. Push to remote, then dirty working tree still refuses with UNPUSHED_LINK_REV
      git(siblingDir, ['push', '-u', 'origin', 'main']);
      writeFileSync(join(siblingDir, 'packages/sched/src/dirty.ts'), 'export const dirty = true;\n');
      await expect(pinGitSources(consumerDir)).rejects.toThrow(/UNPUSHED_LINK_REV/);
      rmSync(join(siblingDir, 'packages/sched/src/dirty.ts'));

      // 3. Clean + pushed sibling stamps exact 40-hex OID
      await pinGitSources(consumerDir);
      const pinnedManifest = JSON.parse(readFileSync(join(consumerDir, 'package.json'), 'utf8'));
      expect(pinnedManifest.smoo.gitSources.provider.rev).toBe(unpushedHead);
      expect(validateGitSourcesPolicy(consumerDir)).toBe(0);

      // 4. Delete sibling checkout and simulate CI (GITHUB_ACTIONS=true): linkGitSources fetches rev, builds dist/index.js, seals into .cache/linked-snapshots, and binds node_modules/@provider/sched
      rmSync(siblingDir, { recursive: true, force: true });
      process.env.SMOO_GIT_SOURCES_CACHE = cacheDir;
      process.env.GITHUB_ACTIONS = 'true';

      await linkGitSources(consumerDir);

      const linkedAlias = join(consumerDir, 'packages/app/node_modules/@provider/sched');
      expect(lstatSync(linkedAlias).isSymbolicLink()).toBe(true);
      expect(readlinkSync(linkedAlias)).toContain('.cache/linked-snapshots/');
      expect(existsSync(join(linkedAlias, 'dist/index.js'))).toBe(true);
      expect(readFileSync(join(linkedAlias, 'dist/index.js'), 'utf8')).toContain('answer = 42');

      // 5. Remove bareRemote to prove second call reuses verified .cache/linked-snapshots slice offline
      rmSync(bareRemote, { recursive: true, force: true });
      await linkGitSources(consumerDir);
      expect(readFileSync(join(linkedAlias, 'dist/index.js'), 'utf8')).toContain('answer = 42');
    } finally {
      if (prevCache === undefined) delete process.env.SMOO_GIT_SOURCES_CACHE;
      else process.env.SMOO_GIT_SOURCES_CACHE = prevCache;
      if (prevGhActions === undefined) delete process.env.GITHUB_ACTIONS;
      else process.env.GITHUB_ACTIONS = prevGhActions;
      rmSync(sandbox, { recursive: true, force: true });
    }
  });
});
