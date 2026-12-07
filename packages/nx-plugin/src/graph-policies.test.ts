import { describe, expect, it } from 'bun:test';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdir, mkdtemp, realpath, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { NxJsonConfiguration, ProjectGraph } from 'nx/src/devkit-exports.js';
import { fixtureNxEnv } from './__tests__/fixture-nx-env.js';
import { claimEmitDirectories, outputGraphRefusals, parseBuildStateRecord } from './build-state-output-policy.js';
import { dependencyKey, targetDefaultsWithDependsOn } from './dependson-overrides-policy.js';
import { findDotInputRuleViolations } from './dot-inputs-policy.js';
import {
  buildProducts,
  declaredGeneratorOutputs,
  ownedIgnoreEntries,
  planGeneratedIgnores,
  renderGeneratedIgnore,
} from './generated-outputs-policy.js';
import { formatGitIndexKey, gitIndexKey } from './git-index-key.js';
import {
  binaryDependencies,
  FHS_LOADER,
  isRefusedPlacement,
  loaderSystemDirectories,
  parseBinary,
  storePathOf,
} from './output-closure-policy.js';
import { resolveWorkspaceProjectGraph } from './project-graph.js';
import { findRootIgnoreScopeViolations, owningProjectRoot } from './root-ignore-scope-policy.js';
import { RUNTIME_INPUT_PREFIX, runtimeInputsInDocument, unwrappedRuntimeInputs } from './runtime-input-policy.js';
import {
  collectDeclaredRuntimeInputs,
  parseRuntimeInputRunsPayload,
  runRuntimeInput,
  runtimeInputRunRefusal,
} from './runtime-input-runs-policy.js';

describe('project-graph loader', () => {
  it('reads cached graph inside an Nx task for the same checkout and builds fresh otherwise', async () => {
    const cached: ProjectGraph = { nodes: {}, dependencies: {} };
    const fresh: ProjectGraph = {
      nodes: { a: { name: 'a', type: 'lib', data: { root: 'packages/a' } } },
      dependencies: {},
    };
    expect(
      await resolveWorkspaceProjectGraph({
        env: { NX_TASK_TARGET_PROJECT: 'root' },
        cwd: '/repo',
        root: '/repo',
        readCached: () => cached,
        createFresh: async () => fresh,
      }),
    ).toBe(cached);
    expect(
      await resolveWorkspaceProjectGraph({
        env: {},
        cwd: '/repo',
        root: '/repo',
        readCached: () => cached,
        createFresh: async () => fresh,
      }),
    ).toBe(fresh);
  });

  it('prefers the cached graph when preferCached is set even with NX_TASK_TARGET_PROJECT unset', async () => {
    const cached: ProjectGraph = { nodes: {}, dependencies: {} };
    const fresh: ProjectGraph = {
      nodes: { a: { name: 'a', type: 'lib', data: { root: 'packages/a' } } },
      dependencies: {},
    };
    let freshCalls = 0;
    const createFresh = async () => {
      freshCalls += 1;
      return fresh;
    };

    expect(
      await resolveWorkspaceProjectGraph({
        env: {},
        cwd: '/repo',
        root: '/repo',
        preferCached: true,
        readCached: () => cached,
        createFresh,
      }),
    ).toBe(cached);
    expect(freshCalls).toBe(0);

    expect(
      await resolveWorkspaceProjectGraph({
        env: {},
        cwd: '/repo',
        root: '/repo',
        preferCached: true,
        readCached: () => {
          throw new Error('[readCachedProjectGraph] ERROR: No cached ProjectGraph is available.');
        },
        createFresh,
      }),
    ).toBe(fresh);
    expect(freshCalls).toBe(1);

    await expect(
      resolveWorkspaceProjectGraph({
        env: {},
        cwd: '/repo',
        root: '/repo',
        preferCached: true,
        readCached: () => {
          throw new Error('EACCES: permission denied');
        },
        createFresh,
      }),
    ).rejects.toThrow('EACCES: permission denied');
    expect(freshCalls).toBe(1);

    expect(
      await resolveWorkspaceProjectGraph({
        env: {},
        cwd: '/other',
        root: '/repo',
        preferCached: true,
        readCached: () => cached,
        createFresh,
      }),
    ).toBe(fresh);
    expect(freshCalls).toBe(2);
  });

  it('resolves --key CLIs from the cached project graph when NX_TASK_TARGET_PROJECT is unset', async () => {
    const dir = await realpath(await mkdtemp(join(tmpdir(), 'nx-plugin-key-cached-graph-')));
    try {
      await mkdir(join(dir, '.nx/workspace-data'), { recursive: true });
      await writeFile(join(dir, 'package.json'), '{"name":"key-fixture","private":true}\n');
      await writeFile(
        join(dir, 'fail-fresh-graph.cjs'),
        "throw new Error('createProjectGraphAsync must not run in --key mode');\n",
      );
      await writeFile(join(dir, 'nx.json'), '{"plugins":["./fail-fresh-graph.cjs"]}\n');
      await writeFile(
        join(dir, '.nx/workspace-data/project-graph.json'),
        '{"nodes":{},"dependencies":{},"computedAt":1}\n',
      );
      const env = fixtureNxEnv(dir, join(dir, '.nx/sock'));
      expect(env.NX_TASK_TARGET_PROJECT).toBeUndefined();

      for (const bin of ['smoo-nx-build-state-outputs.js', 'smoo-nx-output-closure.js']) {
        const script = join(import.meta.dir, '../dist/bin', bin);
        const result = spawnSync('node', [script, '--key'], { cwd: dir, env, encoding: 'utf8' });
        expect(result.status, `${bin} stderr: ${result.stderr}`).toBe(0);
        expect(result.stdout).toMatch(/^[a-f0-9]{64}\n$/);
      }
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
});

describe('git-index-key', () => {
  it('digests tracked and untracked file lists deterministically', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'git-index-key-'));
    try {
      execFileSync('git', ['init', '--quiet', dir], { stdio: 'pipe' });
      await writeFile(join(dir, 'a.txt'), 'a');
      execFileSync('git', ['-C', dir, 'add', 'a.txt'], { stdio: 'pipe' });
      const first = gitIndexKey(dir);
      expect(formatGitIndexKey(first)).toMatch(/^tracked [a-f0-9]{64}\nuntracked [a-f0-9]{64}\n$/);
      await writeFile(join(dir, 'b.txt'), 'b');
      const second = gitIndexKey(dir);
      expect(second.tracked).toBe(first.tracked);
      expect(second.untracked).not.toBe(first.untracked);
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
});

describe('root-ignore-scope-policy', () => {
  it('flags project-scoped rules in root .gitignore while allowing repo-wide rules', () => {
    const roots = ['.', 'packages/app', 'packages/app/sub'];
    expect(owningProjectRoot('packages/app/sub/out', roots)).toBe('packages/app/sub');
    const violations = findRootIgnoreScopeViolations(
      ['# comment', 'node_modules/', '/packages/app/dist/', '!packages/app/sub/keep', '**/packages/app/tmp'].join('\n'),
      roots,
    );
    expect(violations).toEqual([
      { line: 3, projectRoot: 'packages/app', rule: '/packages/app/dist/' },
      { line: 4, projectRoot: 'packages/app/sub', rule: '!packages/app/sub/keep' },
      { line: 5, projectRoot: 'packages/app', rule: '**/packages/app/tmp' },
    ]);
  });
});

describe('dot-inputs-policy', () => {
  it('requires .* and explicit !/<prefix> re-inclusions after it', () => {
    const bad = findDotInputRuleViolations('node_modules/\n', ['.github/workflows/ci.yml']);
    expect(bad.some((v) => v.kind === 'missing-dot-all')).toBe(true);
    expect(bad.some((v) => v.kind === 'missing-reinclusion' && v.prefix === '.github')).toBe(true);

    const ok = findDotInputRuleViolations('.*\n!/.github\n', ['.github/workflows/ci.yml']);
    expect(ok).toEqual([]);
  });
});

describe('generated-outputs-policy', () => {
  it('renders, plans, and updates BEGIN..END blocks while preserving handwritten rules', () => {
    const products = buildProducts(
      declaredGeneratorOutputs(
        'packages/app',
        { gen: { outputs: ['{projectRoot}/generated/', '{projectRoot}/kept'] } },
        ['gen'],
      ),
      new Set(['packages/app/kept']),
    );
    expect(products).toEqual(['packages/app/generated']);

    const owned = ownedIgnoreEntries(products, ['.', 'packages/app']);
    expect(owned.get('packages/app')).toEqual(['generated']);

    const rendered = renderGeneratedIgnore('local.log\n', ['generated']);
    expect(rendered.ok).toBe(true);
    if (rendered.ok) {
      expect(rendered.text).toContain('local.log');
      expect(rendered.text).toContain('/generated');
      const removed = renderGeneratedIgnore(rendered.text, []);
      expect(removed).toEqual({ ok: true, text: 'local.log\n' });
    }

    const plan = planGeneratedIgnores(owned, new Map([['packages/app', 'local.log\n']]));
    expect(plan.faults).toEqual([]);
    expect(plan.changes).toHaveLength(1);
    expect(plan.changes[0]?.state).toBe('missing');
  });
});

describe('dependson-overrides-policy', () => {
  it('normalizes dependsOn keys and detects targetDefaults dependsOn in both object and Nx 24 list forms', async () => {
    expect(dependencyKey({ dependencies: true, target: 'build' })).toBe('^build');
    expect(dependencyKey({ projects: ['a'], target: 'lint' })).toBe('a:lint');

    const dir = await mkdtemp(join(tmpdir(), 'dependson-overrides-'));
    try {
      await writeFile(
        join(dir, 'nx.json'),
        JSON.stringify({
          targetDefaults: {
            build: { dependsOn: ['^build'] },
            lint: [{ cache: true }, { filter: { executor: 'nx:noop' }, dependsOn: ['^lint'] }],
            test: { cache: true },
          },
        }),
      );
      expect(targetDefaultsWithDependsOn(dir)).toEqual(['build', 'lint']);
      expect(targetDefaultsWithDependsOn(dir, new Set(['lint']))).toEqual(['build']);
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
});

describe('build-state-output-policy additions', () => {
  it('parses forward-compatible build-state records and claims whole typescript-emit outDir', async () => {
    const parsed = parseBuildStateRecord(
      JSON.stringify({ paths: [{ checkout: 'target', volume: '/vol/target' }], futureField: true }),
    );
    expect(parsed).toEqual({ kind: 'paths', paths: [{ checkout: 'target', volume: '/vol/target' }] });
    expect(() => parseBuildStateRecord(JSON.stringify({ paths: 'bad' }))).toThrow();

    const dir = await mkdtemp(join(tmpdir(), 'emit-claim-'));
    try {
      await mkdir(join(dir, 'packages/app'), { recursive: true });
      await writeFile(
        join(dir, 'packages/app/tsconfig.lib.json'),
        JSON.stringify({ compilerOptions: { outDir: 'dist' } }),
      );
      const graph: ProjectGraph = {
        nodes: {
          app: {
            name: 'app',
            type: 'lib',
            data: {
              root: 'packages/app',
              targets: {
                'tsc-js': {
                  executor: '@smoothbricks/nx-plugin:typescript-emit',
                  outputs: ['{projectRoot}/dist/index.js'],
                  options: { tsConfig: 'tsconfig.lib.json', cwd: 'packages/app' },
                },
                'extra-gen': {
                  executor: 'nx:run-commands',
                  outputs: ['{projectRoot}/dist/extra.json'],
                },
              },
            },
          },
        },
        dependencies: {},
      };
      const claimed = claimEmitDirectories(graph, dir);
      expect(claimed.emitting.has('app:tsc-js')).toBe(true);
      const refusals = outputGraphRefusals(graph, dir);
      expect(refusals).toHaveLength(1);
      expect(refusals[0]).toContain('typescript-emit executor');
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });
});

describe('runtime-input-policy manifest helpers', () => {
  it('extracts runtime inputs and flags unwrapped entries', () => {
    const inputs = runtimeInputsInDocument('nx.json', {
      namedInputs: {
        ok: [{ runtime: `${RUNTIME_INPUT_PREFIX}node --version` }],
        bad: [{ runtime: 'node --version' }],
      },
    });
    expect(inputs).toHaveLength(2);
    expect(unwrappedRuntimeInputs(inputs)).toEqual([{ file: 'nx.json', command: 'node --version' }]);
  });
});

describe('output-closure-policy', () => {
  it('judges store paths, loader diagnostics, and synthetic Mach-O / ELF dependencies', () => {
    expect(storePathOf('/nix/store/abc-pkg/lib/libfoo.dylib')).toBe('/nix/store/abc-pkg');
    expect(storePathOf('/usr/lib/libSystem.B.dylib')).toBeNull();
    expect(parseBinary(() => new Uint8Array([0x00, 0x01, 0x02, 0x03]))).toBeNull();
    expect(loaderSystemDirectories('path.system_dirs[0x0]="/nix/store/glibc/lib/"\n')).toEqual([
      '/nix/store/glibc/lib',
    ]);

    const deps = binaryDependencies(
      '/repo/dist/tool',
      {
        format: 'mach-o',
        executable: true,
        loads: ['/usr/lib/libSystem.B.dylib', '/nix/store/undeclared-icu/lib/libicucore.dylib'],
        rpaths: [],
      },
      {
        realpath: (p) => (p.startsWith('/nix/store/') ? p : null),
        declared: new Set(['/nix/store/declared-pkg']),
        inside: () => false,
        loaders: { of: () => FHS_LOADER, host: FHS_LOADER },
      },
    );
    expect(deps.map((d) => d.placement.kind)).toEqual(['os', 'undeclared-store']);
    expect(deps.map((d) => isRefusedPlacement(d.placement))).toEqual([false, true]);
  });
});

describe('runtime-input-runs-policy', () => {
  it('collects declared runtime inputs, skips ungated-only inputs, runs commands, and formats refusals', async () => {
    const graph: ProjectGraph = {
      nodes: {
        app: {
          name: 'app',
          type: 'lib',
          data: {
            root: 'packages/app',
            targets: {
              build: { executor: 'nx:run-commands', inputs: [{ runtime: 'echo ok' }] },
              manual: {
                executor: 'nx:run-commands',
                metadata: { ungated: 'manual' },
                inputs: [{ runtime: 'echo skip' }],
              },
            },
          },
        },
      },
      dependencies: {},
    };
    const nxJson: NxJsonConfiguration = {};
    const collected = collectDeclaredRuntimeInputs(graph, nxJson);
    expect(collected.inputs.map((i) => i.command)).toEqual(['echo ok']);
    expect(collected.skipped).toEqual([{ command: 'echo skip', reasons: ['app:manual (manual)'] }]);

    const parsed = parseRuntimeInputRunsPayload(
      JSON.stringify({ env: { PATH: '/bin' }, inputs: collected.inputs, timeoutMs: 5000 }),
    );
    expect(parsed.timeoutMs).toBe(5000);

    const ok = await runRuntimeInput('echo hello', { PATH: process.env.PATH ?? '/bin:/usr/bin' }, process.cwd(), 5000);
    expect(runtimeInputRunRefusal(collected.inputs[0], ok, 5000)).toBeUndefined();

    const failed = await runRuntimeInput('exit 7', { PATH: process.env.PATH ?? '/bin:/usr/bin' }, process.cwd(), 5000);
    expect(runtimeInputRunRefusal(collected.inputs[0], failed, 5000)).toContain('exited 7');
  });
});
