/* eslint-disable no-template-curly-in-string -- Test fixtures assert literal shell or template expressions. */
import { describe, expect, test } from 'bun:test';
import { createHash } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { BOOTSTRAP_SCRIPT_PATH, resolveBootstrapStepRun, setupDevenvSteps } from '../__tests__/setup-devenv-steps.js';
import { CI_CONCURRENCY_GROUP } from './ci-workflow.js';

const action = readFileSync(
  new URL('../../managed/templates/github/actions/setup-devenv/action.yml', import.meta.url),
  'utf8',
);
const bootstrap = readFileSync(BOOTSTRAP_SCRIPT_PATH, 'utf8');
/** The steps that scope a mutable host cache, each from its `- name:` line to the next step's. */
const scopedSteps = action
  .split(/\n(?= {4}- name: )/)
  .filter(
    (step) =>
      step.includes('locate-nx-cache') || step.includes('locate-devenv-state') || step.includes('locate-cargo-target'),
  );
const scopedStepMaps = setupDevenvSteps().filter((candidate) =>
  String(candidate.get('name')).includes('on the shared bind'),
);
/** What CI's concurrency group is named after: a pull request's number, or the ref for pushes. */
const concurrencyIdentity = CI_CONCURRENCY_GROUP.slice('CI-'.length);

function scope(overrides: Record<string, string> = {}): string {
  const fnMatch = /host_cache_scope\(\) \{[\s\S]*?\n\}/.exec(bootstrap);
  if (!fnMatch) throw new Error('github-actions-bootstrap.sh must define host_cache_scope');
  const result = Bun.spawnSync(
    ['bash', '-ceu', `${fnMatch[0]}\nhost_cache_scope "$GITHUB_WORKFLOW" "$SCOPE_REF" "$CACHE_SCOPE"`],
    {
      env: {
        ...process.env,
        GITHUB_WORKFLOW: 'CI',
        GITHUB_REF: 'refs/pull/10/merge',
        SCOPE_REF: '10',
        GITHUB_JOB: 'main',
        RUNNER_OS: 'Linux',
        RUNNER_ARCH: 'X64',
        ...overrides,
        CACHE_SCOPE: overrides.CACHE_SCOPE || overrides.GITHUB_JOB || 'main',
      },
    },
  );
  expect(result.exitCode).toBe(0);
  return result.stdout.toString().trim();
}

/** Execute all three managed host steps, recording only the privileged filesystem boundary. */
function mutablePaths(cacheScope = ''): string[] {
  const bind = mkdtempSync(join(tmpdir(), 'setup-matrix-paths-'));
  try {
    const githubEnv = join(bind, 'github-env');
    let workdir = '';
    let stdout = '';
    const stubs = [
      'mkdir() { printf "mkdir %s\n" "$*"; }',
      'rm() { printf "rm %s\n" "$*"; }',
      'ln() { printf "ln %s\n" "$*"; }',
      'mountpoint() { return 1; }',
      'sudo() { printf "sudo %s\n" "$*"; }',
      'export -f mkdir rm ln mountpoint sudo',
    ].join('\n');
    for (const step of scopedStepMaps) {
      const result = Bun.spawnSync(
        [
          'bash',
          '--noprofile',
          '--norc',
          '-eo',
          'pipefail',
          '-c',
          `${stubs}\n${resolveBootstrapStepRun(String(step.get('run')))}`,
        ],
        {
          cwd: bind,
          env: {
            ...process.env,
            NX_CACHE_BIND: join(bind, 'nx'),
            NX_CACHE_REPO: 'example/app',
            DEVENV_STATE_REPO: 'example/app',
            DEVENV_STATE_LANE: 'CI',
            DEVENV_STATE_JOB: 'main',
            CARGO_TARGET_BIND: join(bind, 'cargo-target'),
            CARGO_TARGET_REPO: 'example/app',
            CARGO_TARGET_LANE: 'CI',
            CACHE_SCOPE: cacheScope || 'main',
            SCOPE_REF: '10',
            BASE_REF: '',
            RECORDS_WORKFLOW: '',
            RECORDS_JOB: '',
            GITHUB_WORKFLOW: 'CI',
            GITHUB_JOB: 'main',
            GITHUB_WORKSPACE: bind,
            GITHUB_ENV: githubEnv,
            RUNNER_OS: 'Linux',
            RUNNER_ARCH: 'X64',
            DEVENV_WORKDIR: workdir,
          },
        },
      );
      expect(result.exitCode, result.stderr.toString()).toBe(0);
      stdout += result.stdout.toString();
      workdir = /^DEVENV_WORKDIR=(.+)$/m.exec(readFileSync(githubEnv, 'utf8'))?.[1] ?? '';
    }
    const exported = readFileSync(githubEnv, 'utf8');
    const required = (pattern: RegExp, text: string): string => {
      const value = pattern.exec(text)?.[1];
      if (value === undefined) throw new Error(`managed step omitted ${pattern}: ${text}`);
      return value.replaceAll(bind, '<bind>');
    };
    return [
      required(/^NX_CACHE_DIRECTORY=(.+)$/m, exported),
      required(/^NX_WORKSPACE_DATA_DIRECTORY=(.+)$/m, exported),
      required(/^ln -s (.+) tooling\/direnv\/\.devenv$/m, stdout),
      required(/^ln -s (.+) tooling\/direnv\/\.direnv$/m, stdout),
      required(/^DEVENV_WORKDIR=(.+)$/m, exported),
      required(/^cargo target: (.+) \(bound at /m, stdout),
      required(/^cargo target: .+ \(bound at (.+)\)$/m, stdout),
    ];
  } finally {
    rmSync(bind, { recursive: true, force: true });
  }
}

describe('host CI mutable cache isolation', () => {
  test('Nx, devenv and the Cargo target use the same exact workflow/pull request or ref/job/platform identity', () => {
    expect(scopedSteps).toHaveLength(3);
    for (const step of scopedSteps) {
      expect(step).toContain('CACHE_SCOPE: ${{ inputs.cache-scope || github.job }}');
      expect(step).not.toMatch(/\bGITHUB_(?:WORKFLOW|JOB)=/);
    }
    expect(bootstrap).toContain('host_cache_scope()');
    expect(bootstrap).toContain('/${lane:-default}/$scope');
    expect(bootstrap).toContain('/${lane:-default}/$DEVENV_STATE_JOB/$scope');
    expect(bootstrap).toContain('NX_CACHE_DIRECTORY=$nx_cache_root/cache');
    expect(bootstrap).toContain('NX_WORKSPACE_DATA_DIRECTORY=$nx_cache_root/workspace-data');
    expect(bootstrap).toContain('root="$cargo_target_bind/$CARGO_TARGET_REPO/${lane:-default}/$scope"');
  });

  // A merged close carries the base branch's ref, so hashing github.ref gave two
  // pull requests' cleanups one scope while they ran in different concurrency
  // groups: two writers on one workspace-data, one .devenv and one bind target.
  test('every scope hashes what the CI concurrency group is named after, never the ref alone', () => {
    expect(scopedSteps).toHaveLength(3);
    for (const step of scopedSteps) {
      expect(step).toContain(`\n        SCOPE_REF: ${concurrencyIdentity}\n`);
    }
    expect(bootstrap).toContain('nx_cache_root=$(scope_root "$GITHUB_WORKFLOW" "$CACHE_SCOPE" "$SCOPE_REF")');
    expect(bootstrap).toContain('scope=$(host_cache_scope "$GITHUB_WORKFLOW" "$SCOPE_REF" "$CACHE_SCOPE")');
    expect(bootstrap).not.toContain('GITHUB_REF"');
  });

  test('pull requests merged into one base branch keep their own scopes', () => {
    const mergedClose = { GITHUB_REF: 'refs/heads/main' };
    expect(scope({ ...mergedClose, SCOPE_REF: '101' })).not.toBe(scope({ ...mergedClose, SCOPE_REF: '102' }));
    expect(scope({ ...mergedClose, SCOPE_REF: '10' })).toBe(scope());
  });

  test('repeat runs stay warm but distinct PRs, jobs and platforms cannot share graph state', () => {
    const original = scope();
    expect(original).toMatch(/^[a-f0-9]{40}$/);
    expect(scope({ GITHUB_RUN_ID: 'another-run', GITHUB_RUN_ATTEMPT: '2' })).toBe(original);
    const identities: Record<string, string>[] = [
      { GITHUB_WORKFLOW: 'Publish' },
      { SCOPE_REF: '11' },
      { SCOPE_REF: 'refs/heads/main' },
      { GITHUB_JOB: 'e2e-deployment' },
      { RUNNER_OS: 'macOS' },
      { RUNNER_ARCH: 'ARM64' },
    ];
    for (const other of identities) {
      expect(scope(other)).not.toBe(original);
    }
  });

  test('similar-looking refs do not collide or become filesystem paths', () => {
    expect(scope({ SCOPE_REF: 'refs/heads/feature/a' })).not.toBe(scope({ SCOPE_REF: 'refs/heads/feature-a' }));
    expect(scope({ SCOPE_REF: 'refs/heads/Feature' })).not.toBe(scope({ SCOPE_REF: 'refs/heads/feature' }));
    expect(scope({ SCOPE_REF: 'refs/heads/../../other' })).toMatch(/^[a-f0-9]{40}$/);
  });

  test('two matrix identities isolate every mutable path and repeated runs keep them warm', () => {
    const first = mutablePaths('test-first');
    const second = mutablePaths('test-second');
    expect(first).toHaveLength(7);
    for (const [index, path] of first.entries()) expect(path).not.toBe(second[index]);
    expect(mutablePaths('test-first')).toEqual(first);
    expect(scope({ CACHE_SCOPE: 'test/first' })).not.toBe(scope({ CACHE_SCOPE: 'test-first' }));
    expect(scope({ CACHE_SCOPE: '../../other' })).toMatch(/^[a-f0-9]{40}$/);
  });
  const BASH = Bun.which('bash') ?? 'bash';
  test('unsafe cache identities refuse before a mutable path or environment write', () => {
    for (const step of scopedStepMaps) {
      const run = resolveBootstrapStepRun(String(step.get('run')));
      for (const identity of ['test\nNODE_OPTIONS=bad', 'test\rbreak', 'test with space', '$(command)']) {
        const result = Bun.spawnSync([BASH, '-ceu', run], {
          env: { PATH: process.env.PATH ?? '', CACHE_SCOPE: identity },
        });
        expect(result.exitCode).toBe(2);
        expect(result.stderr.toString()).toContain('cache-scope must be a single-line job or matrix identity');
      }
    }
  });

  test('blank scope preserves the exact nonmatrix Nx, devenv, work and Cargo paths', () => {
    const identity = ['CI', '10', 'main', 'Linux', 'X64'].join('\0');
    const hash = createHash('sha1')
      .update(`blob ${Buffer.byteLength(identity)}\0${identity}`)
      .digest('hex');
    expect(scope()).toBe(hash);
    expect(mutablePaths()).toEqual([
      `<bind>/nx/example/app/ci/${hash}/cache`,
      `<bind>/nx/example/app/ci/${hash}/workspace-data`,
      `/var/cache/ci/devenv/example/app/ci/main/${hash}/.devenv`,
      `/var/cache/ci/devenv/example/app/ci/main/${hash}/.direnv`,
      `/work/example/app/ci/main/${hash}`,
      `<bind>/cargo-target/example/app/ci/${hash}`,
      `/work/example/app/ci/main/${hash}/target`,
    ]);
    expect(mutablePaths('main')).toEqual(mutablePaths());
  });

  test('exports a shared CI_CAS_ROOT across concurrent host scopes', async () => {
    const bind = mkdtempSync(join(tmpdir(), 'setup-devenv-cas-'));
    try {
      const locateStep = scopedStepMaps[0];
      if (locateStep === undefined) throw new Error('missing locate step');
      const run = resolveBootstrapStepRun(String(locateStep.get('run')));
      const readSharedCaches = (cacheScope: string, scopeRef: string): { cas: string; ttscGo: string } => {
        const githubEnv = join(bind, `github-env-${cacheScope}-${scopeRef}`);
        const result = Bun.spawnSync([BASH, '-ceu', run], {
          cwd: bind,
          env: {
            ...process.env,
            NX_CACHE_BIND: join(bind, 'nx'),
            CI_CAS_BIND: join(bind, 'cas'),
            TTSC_GO_CACHE_BIND: join(bind, 'ttsc', 'go-build'),
            NX_CACHE_REPO: 'example/app',
            CACHE_SCOPE: cacheScope,
            SCOPE_REF: scopeRef,
            BASE_REF: '',
            RECORDS_WORKFLOW: '',
            RECORDS_JOB: '',
            GITHUB_WORKFLOW: 'CI',
            GITHUB_JOB: 'main',
            GITHUB_ENV: githubEnv,
            RUNNER_OS: 'Linux',
            RUNNER_ARCH: 'X64',
          },
        });
        expect(result.exitCode, result.stderr.toString()).toBe(0);
        const exported = readFileSync(githubEnv, 'utf8');
        const cas = /^CI_CAS_ROOT=(.+)$/m.exec(exported)?.[1];
        const ttscGo = /^TTSC_GO_CACHE_DIR=(.+)$/m.exec(exported)?.[1];
        if (cas === undefined) throw new Error('setup-devenv omitted CI_CAS_ROOT');
        if (ttscGo === undefined) throw new Error('setup-devenv omitted TTSC_GO_CACHE_DIR');
        return { cas, ttscGo };
      };
      expect(readSharedCaches('leg-a', '101')).toEqual({
        cas: join(bind, 'cas'),
        ttscGo: join(bind, 'ttsc', 'go-build'),
      });
      expect(readSharedCaches('leg-b', '202')).toEqual({
        cas: join(bind, 'cas'),
        ttscGo: join(bind, 'ttsc', 'go-build'),
      });

      // When CI_CAS_BIND / TTSC_GO_CACHE_BIND sit under an unwritable parent (e.g. root-owned /var/cache/ci),
      // fall back cleanly to $NX_CACHE_BIND/cas (and $ci_cas_root/ttsc-go-build).
      const unwritableCas = join(bind, 'blocked-file', 'cas');
      const unwritableTtscGo = join(bind, 'blocked-file', 'ttsc', 'go-build');
      await Bun.write(join(bind, 'blocked-file'), 'not-a-dir');
      const fallbackEnv = join(bind, 'github-env-fallback');
      const fallback = Bun.spawnSync([BASH, '-ceu', run], {
        cwd: bind,
        env: {
          ...process.env,
          NX_CACHE_BIND: join(bind, 'nx'),
          CI_CAS_BIND: unwritableCas,
          TTSC_GO_CACHE_BIND: unwritableTtscGo,
          NX_CACHE_REPO: 'example/app',
          CACHE_SCOPE: 'fallback',
          SCOPE_REF: '303',
          BASE_REF: '',
          RECORDS_WORKFLOW: '',
          RECORDS_JOB: '',
          GITHUB_WORKFLOW: 'CI',
          GITHUB_JOB: 'main',
          GITHUB_ENV: fallbackEnv,
          RUNNER_OS: 'Linux',
          RUNNER_ARCH: 'X64',
        },
      });
      expect(fallback.exitCode, fallback.stderr.toString()).toBe(0);
      const fallbackExported = readFileSync(fallbackEnv, 'utf8');
      expect(/^CI_CAS_ROOT=(.+)$/m.exec(fallbackExported)?.[1]).toBe(join(bind, 'nx', 'cas'));
      expect(/^TTSC_GO_CACHE_DIR=(.+)$/m.exec(fallbackExported)?.[1]).toBe(join(bind, 'nx', 'cas', 'ttsc-go-build'));
    } finally {
      rmSync(bind, { recursive: true, force: true });
    }
  });
});
