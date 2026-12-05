import { afterAll, describe, expect, it } from 'bun:test';
import { execFileSync } from 'node:child_process';
import { mkdir, mkdtemp, realpath, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { useFixtureCargoHome } from '@smoothbricks/cargo-retain/testing/fixture-cargo-home';
import { globWithWorkspaceContextSync, resetWorkspaceContext } from 'nx/src/utils/workspace-context.js';
import { aggregateOf, countedCargo, rejectionOf, withEnvironment } from './__tests__/counted-cargo.js';
import { testFileInstallation } from './__tests__/owned-installation.js';
import {
  CARGO_CLOSURE_INPUT,
  type CargoClosureSource,
  cargoCrateClosureInputs,
  cargoLockNodeName,
  parseCargoCrateClosures,
} from './cargo-closure-input.js';
import type { CargoResolve, CargoSourceIndex } from './cargo-source-hash.js';
import { createNodesV2 } from './index.js';

useFixtureCargoHome();

const installation = testFileInstallation();
afterAll(() => installation.retire());

function syntheticSource(root: string, includeExternalDep = false): CargoClosureSource {
  const pkg = (id: string, name: string, relDir: string) => ({
    id,
    name,
    version: '0.1.0',
    directory: join(root, relDir),
    manifest: join(root, relDir, 'Cargo.toml'),
    sources: [join(root, relDir, 'src/lib.rs')],
    governingManifest: join(root, 'Cargo.toml'),
  });
  const local = [
    pkg('pkg:app', 'app', 'packages/host/crates/app'),
    pkg('pkg:core', 'core', 'packages/host/crates/core'),
    pkg('pkg:build-dep', 'build-dep', 'packages/host/crates/build-dep'),
    pkg('pkg:dev-helper', 'dev-helper', 'packages/runtime/crates/dev-helper'),
    pkg('pkg:transitive-dev', 'transitive-dev', 'packages/host/crates/transitive-dev'),
    pkg('pkg:unrelated', 'unrelated', 'packages/host/crates/unrelated'),
    ...(includeExternalDep
      ? [
          {
            id: 'pkg:outside',
            name: 'outside',
            version: '0.1.0',
            directory: '/external/outside',
            manifest: '/external/outside/Cargo.toml',
            sources: ['/external/outside/src/lib.rs'],
            governingManifest: '/external/outside/Cargo.toml',
          },
        ]
      : []),
  ];
  const cargo: CargoResolve = {
    root,
    members: new Set(['pkg:app', 'pkg:core', 'pkg:build-dep', 'pkg:dev-helper', 'pkg:transitive-dev', 'pkg:unrelated']),
    local,
    pinned: new Map(),
    edges: new Map([
      [
        'pkg:app',
        [
          { pkg: 'pkg:core', devOnly: false },
          { pkg: 'pkg:build-dep', devOnly: false },
          { pkg: 'pkg:dev-helper', devOnly: true },
          ...(includeExternalDep ? [{ pkg: 'pkg:outside', devOnly: false }] : []),
        ],
      ],
      ['pkg:core', [{ pkg: 'pkg:transitive-dev', devOnly: true }]],
      ['pkg:build-dep', []],
      ['pkg:dev-helper', []],
      ['pkg:transitive-dev', []],
      ['pkg:unrelated', []],
      ...(includeExternalDep ? [['pkg:outside', []] as const] : []),
    ]),
  };
  const manifests = new Set([
    'Cargo.toml',
    'packages/host/crates/app/Cargo.toml',
    'packages/host/crates/core/Cargo.toml',
    'packages/host/crates/build-dep/Cargo.toml',
    'packages/runtime/crates/dev-helper/Cargo.toml',
    'packages/host/crates/transitive-dev/Cargo.toml',
    'packages/host/crates/unrelated/Cargo.toml',
  ]);
  const sources: CargoSourceIndex = {
    manifests,
    resolution: manifests,
    rustSources: new Map(),
    packageDirectories: new Set(),
  };
  return {
    manifest: 'Cargo.toml',
    workspaceRoot: root,
    root,
    cargo,
    indexed: manifests,
    sources,
    compiledFilesCache: new Map(),
  };
}

describe('parseCargoCrateClosures', () => {
  it('parses valid declarations, deduplicates packages, and defaults includeDev to false', () => {
    const parsed = parseCargoCrateClosures(
      {
        cargoClosureApp: { packages: ['app', 'app'] },
        cargoClosureAppTest: { packages: ['app', 'core'], includeDev: true },
      },
      'packages/host/package.json',
    );
    expect(parsed).toEqual({
      ok: true,
      value: {
        cargoClosureApp: { packages: ['app'], includeDev: false },
        cargoClosureAppTest: { packages: ['app', 'core'], includeDev: true },
      },
    });
  });

  it('refuses unknown fields, empty packages, reserved cargoClosure name, and invalid names', () => {
    expect(parseCargoCrateClosures({ bad: { packages: ['app'], extra: true } }, 'p/package.json').ok).toBe(false);
    expect(parseCargoCrateClosures({ bad: { packages: [] } }, 'p/package.json').ok).toBe(false);
    expect(parseCargoCrateClosures({ '1bad': { packages: ['app'] } }, 'p/package.json').ok).toBe(false);
    expect(parseCargoCrateClosures({ [CARGO_CLOSURE_INPUT]: { packages: ['app'] } }, 'p/package.json').ok).toBe(false);
    expect(parseCargoCrateClosures({ bad: { packages: ['app'], includeDev: 'yes' } }, 'p/package.json').ok).toBe(false);
    expect(parseCargoCrateClosures({ bad: { packages: ['bad crate'] } }, 'p/package.json').ok).toBe(false);
    expect(parseCargoCrateClosures(['not-an-object'], 'p/package.json').ok).toBe(false);
  });
});

describe('cargoCrateClosureInputs (pure core)', () => {
  it('follows normal and build dependencies only when includeDev is false, pairing with crate-scoped cargo-lock', async () => {
    const source = syntheticSource('/repo');
    const inputs = await cargoCrateClosureInputs('packages/host', { packages: ['app'], includeDev: false }, [source]);
    expect(inputs).toContain(
      '{workspaceRoot}/packages/host/crates/{app,build-dep,core}/**/{*.rs,Cargo.toml,.cargo/config,.cargo/config.toml}',
    );
    expect(inputs).toContainEqual({ externalDependencies: [cargoLockNodeName('packages/host/crates/app')] });
    expect(JSON.stringify(inputs)).not.toContain('dev-helper');
    expect(JSON.stringify(inputs)).not.toContain('transitive-dev');
    expect(JSON.stringify(inputs)).not.toContain('unrelated');
  });

  it('includes direct root dev-dependencies (and not transitive dev-dependencies) when includeDev is true', async () => {
    const source = syntheticSource('/repo');
    const inputs = await cargoCrateClosureInputs('packages/host', { packages: ['app'], includeDev: true }, [source]);
    expect(inputs).toContain(
      '{workspaceRoot}/packages/host/crates/{app,build-dep,core}/**/{*.rs,Cargo.toml,.cargo/config,.cargo/config.toml}',
    );
    expect(inputs).toContain(
      '{workspaceRoot}/packages/runtime/crates/dev-helper/**/{*.rs,Cargo.toml,.cargo/config,.cargo/config.toml}',
    );
    expect(JSON.stringify(inputs)).not.toContain('transitive-dev');
    expect(JSON.stringify(inputs)).not.toContain('unrelated');
  });

  it('refuses unknown workspace package names', async () => {
    const source = syntheticSource('/repo');
    await expect(
      cargoCrateClosureInputs('packages/host', { packages: ['missing_crate'], includeDev: false }, [source]),
    ).rejects.toThrow(/missing_crate/);
  });

  it('refuses mutable path dependencies outside the workspace root (fail-closed)', async () => {
    const source = syntheticSource('/repo', true);
    await expect(
      cargoCrateClosureInputs('packages/host', { packages: ['app'], includeDev: false }, [source]),
    ).rejects.toThrow(/outside workspace root/);
  });
});

describe('nx.metadata.cargoCrateClosures in createNodesV2', () => {
  it('infers per-crate namedInputs, publishes crate-scoped cargo-lock nodes, and runs cargo metadata only once', async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), 'cargo-crate-closures-')));
    try {
      const workspace = join(root, 'workspace');
      const files: Record<string, string> = {
        'workspace/.gitignore': 'node_modules/\ntarget/\ndist/\n.nx/\n',
        'workspace/package.json': '{"name":"crate-closures-fixture","private":true,"workspaces":["packages/*"]}\n',
        'workspace/nx.json': JSON.stringify({ plugins: ['@smoothbricks/nx-plugin'] }),
        'workspace/Cargo.toml': [
          '[workspace]',
          'members = ["packages/host/crates/app", "packages/host/crates/core", "packages/host/crates/dev-helper", "packages/host/crates/unrelated"]',
          'resolver = "2"',
          '',
        ].join('\n'),
        'workspace/packages/host/package.json': JSON.stringify({
          name: 'host',
          private: true,
          nx: {
            metadata: {
              cargoCrateClosures: {
                cargoClosureApp: { packages: ['app'] },
                cargoClosureAppTest: { packages: ['app'], includeDev: true },
              },
            },
            targets: {
              'build-app': {
                executor: 'nx:run-commands',
                cache: true,
                inputs: ['cargoClosureApp'],
                options: { command: 'cargo build --quiet --locked --offline -p app' },
              },
            },
          },
        }),
        'workspace/packages/host/crates/app/Cargo.toml': [
          '[package]',
          'name = "app"',
          'version = "0.1.0"',
          'edition = "2021"',
          '[dependencies]',
          'core_lib = { package = "core-lib", path = "../core" }',
          '[dev-dependencies]',
          'dev_helper = { package = "dev-helper", path = "../dev-helper" }',
          '',
        ].join('\n'),
        'workspace/packages/host/crates/app/src/lib.rs': 'pub fn run() -> u8 { core_lib::val() }\n',
        'workspace/packages/host/crates/core/Cargo.toml':
          '[package]\nname = "core-lib"\nversion = "0.1.0"\nedition = "2021"\n',
        'workspace/packages/host/crates/core/src/lib.rs': 'pub fn val() -> u8 { 1 }\n',
        'workspace/packages/host/crates/dev-helper/Cargo.toml':
          '[package]\nname = "dev-helper"\nversion = "0.1.0"\nedition = "2021"\n',
        'workspace/packages/host/crates/dev-helper/src/lib.rs': 'pub fn help() -> u8 { 2 }\n',
        'workspace/packages/host/crates/unrelated/Cargo.toml':
          '[package]\nname = "unrelated"\nversion = "0.1.0"\nedition = "2021"\n',
        'workspace/packages/host/crates/unrelated/src/lib.rs': 'pub fn unused() -> u8 { 3 }\n',
      };
      for (const [path, text] of Object.entries(files)) {
        await mkdir(dirname(join(root, path)), { recursive: true });
        await writeFile(join(root, path), text);
      }
      execFileSync('git', ['init', '--quiet', workspace], { stdio: 'pipe' });
      await symlink(await installation.nodeModules(), join(workspace, 'node_modules'), 'dir');
      execFileSync('cargo', ['generate-lockfile', '--offline', '--manifest-path', join(workspace, 'Cargo.toml')], {
        stdio: 'pipe',
      });

      const counter = await countedCargo(root);
      try {
        resetWorkspaceContext();
        const [, infer] = createNodesV2;
        const result = await withEnvironment(counter.environment, async () =>
          infer(['package.json', 'packages/host/package.json'], undefined, {
            workspaceRoot: workspace,
            nxJsonConfiguration: {},
          }),
        );
        // One workspace resolve reused by project cargoClosure AND both declared cargoCrateClosures.
        expect((await counter.runs()).spawned).toBe(1);

        const hostEntry = result.find(([file]) => file === 'packages/host/package.json')?.[1];
        const hostNamedInputs = hostEntry?.projects?.['packages/host']?.namedInputs;
        const appInputs = hostNamedInputs?.cargoClosureApp ?? [];
        const appTestInputs = hostNamedInputs?.cargoClosureAppTest ?? [];

        const matchFiles = (inputs: readonly unknown[]) => {
          const filesets = inputs.filter((input): input is string => typeof input === 'string');
          const positive = filesets
            .filter((input) => !input.startsWith('!'))
            .map((input) => input.slice('{workspaceRoot}/'.length));
          const negative = filesets
            .filter((input) => input.startsWith('!'))
            .map((input) => input.slice('!{workspaceRoot}/'.length));
          return globWithWorkspaceContextSync(workspace, positive, negative)
            .filter((path) => path.endsWith('.rs'))
            .sort();
        };

        expect(matchFiles(appInputs)).toEqual([
          'packages/host/crates/app/src/lib.rs',
          'packages/host/crates/core/src/lib.rs',
        ]);
        expect(matchFiles(appTestInputs)).toEqual([
          'packages/host/crates/app/src/lib.rs',
          'packages/host/crates/core/src/lib.rs',
          'packages/host/crates/dev-helper/src/lib.rs',
        ]);
        expect(appInputs).toContainEqual({ externalDependencies: ['cargo-lock:packages/host/crates/app'] });
        expect(hostEntry?.externalNodes?.['cargo-lock:packages/host/crates/app']).toBeDefined();
      } finally {
        await counter.release();
      }
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('fails closed during graph inference when cargoCrateClosures names an unknown crate', async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), 'cargo-crate-closures-missing-')));
    try {
      const workspace = join(root, 'workspace');
      await mkdir(join(workspace, 'packages/host/crates/app/src'), { recursive: true });
      await writeFile(join(workspace, '.gitignore'), 'node_modules/\ntarget/\n.nx/\n');
      await writeFile(
        join(workspace, 'package.json'),
        '{"name":"missing-crate-fixture","private":true,"workspaces":["packages/*"]}\n',
      );
      await writeFile(join(workspace, 'nx.json'), JSON.stringify({ plugins: ['@smoothbricks/nx-plugin'] }));
      await writeFile(
        join(workspace, 'Cargo.toml'),
        '[workspace]\nmembers = ["packages/host/crates/app"]\nresolver = "2"\n',
      );
      await writeFile(
        join(workspace, 'packages/host/package.json'),
        JSON.stringify({
          name: 'host',
          private: true,
          nx: { metadata: { cargoCrateClosures: { cargoClosureMissing: { packages: ['does_not_exist'] } } } },
        }),
      );
      await writeFile(
        join(workspace, 'packages/host/crates/app/Cargo.toml'),
        '[package]\nname = "app"\nversion = "0.1.0"\nedition = "2021"\n',
      );
      await writeFile(join(workspace, 'packages/host/crates/app/src/lib.rs'), 'pub fn ok() {}\n');
      execFileSync('git', ['init', '--quiet', workspace], { stdio: 'pipe' });
      await symlink(await installation.nodeModules(), join(workspace, 'node_modules'), 'dir');
      execFileSync('cargo', ['generate-lockfile', '--offline', '--manifest-path', join(workspace, 'Cargo.toml')], {
        stdio: 'pipe',
      });

      resetWorkspaceContext();
      const [, infer] = createNodesV2;
      const failure = await rejectionOf(
        Promise.resolve().then(() =>
          infer(['package.json', 'packages/host/package.json'], undefined, {
            workspaceRoot: workspace,
            nxJsonConfiguration: {},
          }),
        ),
      );
      const aggregate = aggregateOf(failure);
      expect(aggregate.errors.map(([, err]) => err.message).join('\n')).toMatch(/does_not_exist/);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});
