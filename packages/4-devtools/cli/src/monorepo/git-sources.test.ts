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

/** A JSON document as the fixtures write it. */
type JsonFixture = string | number | boolean | null | readonly JsonFixture[] | { readonly [key: string]: JsonFixture };

function writeJson(filePath: string, value: JsonFixture): void {
  mkdirSync(dirname(filePath), { recursive: true });
  writeFileSync(filePath, `${JSON.stringify(value, null, 2)}\n`);
}

interface ProviderRepository {
  readonly bareRemote: string;
  readonly siblingDir: string;
  readonly head: string;
}

/** The `.` export of `@provider/sched`: its built entry alone, or also a source condition. */
type SchedRootExport = string | { readonly source: string; readonly default: string };

/** The provider build that writes its answer. */
const SCHED_ANSWER_BUILD = 'mkdir -p dist && printf "export const answer = 42;\\n" > dist/index.js';

/** The provider build that writes the compiler its environment names, as ttsc reads it. */
const SCHED_COMPILER_BUILD =
  'mkdir -p dist && printf \'export const compiler = "%s|%s|%s";\\n\' "${TTSC_TSGO_SOURCE:-}" "${TTSC_TSGO_BINARY:-}" "${SMOO_TYPECHECK_TSC:-}" > dist/index.js';

/** Runs `body` with `values` set in the process environment, restoring each variable after. */
async function withEnv(values: Readonly<Record<string, string>>, body: () => Promise<void>): Promise<void> {
  const prior: [string, string | undefined][] = Object.keys(values).map((key) => [key, process.env[key]]);
  Object.assign(process.env, values);
  try {
    await body();
  } finally {
    for (const [key, value] of prior) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
}
/**
 * A provider checkout on main holding one workspace package, `@provider/sched`, whose `build` script writes
 * dist/index.js, with a bare remote it has not pushed to.
 */
function providerRepository(
  sandbox: string,
  files: readonly string[],
  rootExport: SchedRootExport,
  build = SCHED_ANSWER_BUILD,
): ProviderRepository {
  const bareRemote = join(sandbox, 'provider-remote.git');
  const siblingDir = join(sandbox, 'workspace', 'provider');
  mkdirSync(bareRemote, { recursive: true });
  git(bareRemote, ['init', '--bare', '--initial-branch=main']);
  mkdirSync(siblingDir, { recursive: true });
  git(siblingDir, ['init', '--initial-branch=main']);
  git(siblingDir, ['config', 'commit.gpgsign', 'false']);
  git(siblingDir, ['remote', 'add', 'origin', bareRemote]);
  writeJson(join(siblingDir, 'package.json'), { name: '@provider/root', private: true, workspaces: ['packages/*'] });
  writeJson(join(siblingDir, 'packages/sched/package.json'), {
    name: '@provider/sched',
    version: '0.0.1',
    type: 'module',
    files,
    exports: {
      './package.json': './package.json',
      '.': rootExport,
    },
    scripts: {
      build,
    },
  });
  mkdirSync(join(siblingDir, 'packages/sched/src'), { recursive: true });
  writeFileSync(join(siblingDir, 'packages/sched/src/index.ts'), 'export const answer = 42;\n');
  git(siblingDir, ['add', '.']);
  git(siblingDir, ['commit', '-m', 'feat: initial provider package']);
  return { bareRemote, siblingDir, head: git(siblingDir, ['rev-parse', 'HEAD']) };
}

/** A consumer workspace whose app depends on Bun's installed stub of `@provider/sched`, declared as a git source. */
function consumerWorkspace(consumerDir: string, remote: string, rev: string): void {
  writeJson(join(consumerDir, 'package.json'), {
    name: '@consumer/root',
    private: true,
    workspaces: ['packages/*'],
    smoo: {
      gitSources: { provider: { remote, rev } },
      developerLinks: { '@provider/sched': '../provider/packages/sched' },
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
    const consumerDir = join(sandbox, 'workspace', 'consumer');
    const prevCache = process.env.SMOO_GIT_SOURCES_CACHE;
    const prevGhActions = process.env.GITHUB_ACTIONS;

    try {
      const {
        bareRemote,
        siblingDir,
        head: unpushedHead,
      } = providerRepository(sandbox, ['dist', 'src'], './dist/index.js');
      consumerWorkspace(consumerDir, bareRemote, '0000000000000000000000000000000000000000');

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

  it('refuses to seal a package whose export target its files do not publish', async () => {
    const sandbox = mkdtempSync(join(tmpdir(), 'smoo-git-sources-unpublished-'));
    const consumerDir = join(sandbox, 'workspace', 'consumer');
    const prevCache = process.env.SMOO_GIT_SOURCES_CACHE;
    const prevGhActions = process.env.GITHUB_ACTIONS;

    try {
      // The source condition names src/index.ts, which `files` leaves out of the package.
      const { bareRemote, siblingDir, head } = providerRepository(sandbox, ['dist'], {
        source: './src/index.ts',
        default: './dist/index.js',
      });
      git(siblingDir, ['push', '-u', 'origin', 'main']);
      consumerWorkspace(consumerDir, bareRemote, head);
      rmSync(siblingDir, { recursive: true, force: true });
      process.env.SMOO_GIT_SOURCES_CACHE = join(sandbox, 'git-cache');
      process.env.GITHUB_ACTIONS = 'true';

      await expect(linkGitSources(consumerDir)).rejects.toThrow(
        'exports . (source) as ./src/index.ts, which it does not publish',
      );
      expect(existsSync(join(consumerDir, 'packages/app/node_modules/@provider/sched/dist/index.js'))).toBe(false);
    } finally {
      if (prevCache === undefined) delete process.env.SMOO_GIT_SOURCES_CACHE;
      else process.env.SMOO_GIT_SOURCES_CACHE = prevCache;
      if (prevGhActions === undefined) delete process.env.GITHUB_ACTIONS;
      else process.env.GITHUB_ACTIONS = prevGhActions;
      rmSync(sandbox, { recursive: true, force: true });
    }
  });

  it("builds a provider with its own compiler, never the consumer's", async () => {
    const sandbox = mkdtempSync(join(tmpdir(), 'smoo-git-sources-compiler-'));
    const consumerDir = join(sandbox, 'workspace', 'consumer');
    // The consumer's shell names its own native compiler and Go source; this provider pins none.
    const consumerTsgo = join(sandbox, 'consumer-tsgo');
    mkdirSync(join(consumerTsgo, 'bin'), { recursive: true });
    writeFileSync(join(consumerTsgo, 'bin', 'tsc'), '');
    try {
      const { bareRemote, siblingDir, head } = providerRepository(
        sandbox,
        ['dist', 'src'],
        './dist/index.js',
        SCHED_COMPILER_BUILD,
      );
      git(siblingDir, ['push', '-u', 'origin', 'main']);
      consumerWorkspace(consumerDir, bareRemote, head);
      rmSync(siblingDir, { recursive: true, force: true });

      await withEnv(
        {
          SMOO_GIT_SOURCES_CACHE: join(sandbox, 'git-cache'),
          GITHUB_ACTIONS: 'true',
          TTSC_TSGO_SOURCE: consumerTsgo,
          TTSC_TSGO_BINARY: join(consumerTsgo, 'bin', 'tsc'),
          SMOO_TYPECHECK_TSC: join(consumerTsgo, 'bin', 'tsc'),
        },
        () => linkGitSources(consumerDir),
      );

      const linked = join(consumerDir, 'packages/app/node_modules/@provider/sched/dist/index.js');
      expect(readFileSync(linked, 'utf8')).toBe('export const compiler = "||";\n');
    } finally {
      rmSync(sandbox, { recursive: true, force: true });
    }
  });
});
