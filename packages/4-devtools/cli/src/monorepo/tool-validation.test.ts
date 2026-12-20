import { afterEach, beforeEach, describe, expect, it, spyOn } from 'bun:test';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { checkPolicyFailures } from './index.js';
import {
  applyDevenvPackageDefaults,
  applyRootDevDependencyDefaults,
  applyToolConfigDefaults,
  applyToolingPackageDefaults,
  readToolContext,
  ttscCowshedCacheFailure,
  validateAntiSlopTooling,
  validateDevenvPackages,
  validateRootDevDependencies,
  validateToolConfig,
  validateToolingPackage,
  validateTtscCowshedCache,
} from './tool-validation.js';

const registryVersions: Record<string, string[]> = {
  '@nx/js': ['24.1.1'],
  '@smoothbricks/cli': ['0.10.3', '0.10.4'],
  '@smoothbricks/nx-plugin': ['0.3.0'],
  'eslint-plugin-react-you-might-not-need-an-effect': ['1.4.0'],
  nx: ['24.1.1'],
  'oxlint-plugin-react-doctor': ['0.9.23'],
  ttsc: ['0.25.0'],
  typescript: ['6.0.3'],
  // alias package is not fetched from registry under this name when using fallback
  '@typescript/native': ['7.0.2'],
};

const registryLatestTags: Record<string, string> = {
  '@smoothbricks/cli': '0.10.4',
};

const realFetch = globalThis.fetch;

describe('tool configuration validation', () => {
  beforeEach(() => {
    globalThis.fetch = mockRegistryFetch;
  });

  afterEach(() => {
    globalThis.fetch = realFetch;
  });

  it('fixes root, tooling, and devenv tool declarations', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-tool-validation-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@smoothbricks/codebase',
        version: '0.0.0',
        private: true,
        devDependencies: {
          '@smoothbricks/cli': 'workspace:*',
        },
        patchedDependencies: {
          'ttsc@0.19.3': 'patches/ttsc@0.19.3.patch',
        },
      });
      const devenvPath = join(root, 'tooling/direnv/devenv.nix');
      await mkdir(dirname(devenvPath), { recursive: true });
      await writeFile(
        devenvPath,
        `{
  pkgs,
  ...
}: {
  packages = with pkgs; [
  ];
}
`,
      );
      // The lock, not a constant in the CLI, decides the ttsc pin. A version no
      // release ever used proves the value is read rather than restated.
      await writeFile(join(root, 'bun.lock'), lockfileWithTtsc('9.9.9'));

      expect(validateToolConfig(root)).toBeGreaterThan(0);
      await applyToolConfigDefaults(root);
      expect(validateToolConfig(root)).toBe(0);

      const rootPackage = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
      const toolingPackage = JSON.parse(await readFile(join(root, 'tooling/package.json'), 'utf8'));
      const devenv = await readFile(join(root, 'tooling/direnv/devenv.nix'), 'utf8');
      expect(rootPackage.devDependencies['@smoothbricks/cli']).toBeUndefined();
      expect(rootPackage.devDependencies['@smoothbricks/nx-plugin']).toBe('workspace:*');
      expect(rootPackage.devDependencies.nx).toBe('24.1.1');
      expect(rootPackage.devDependencies.ttsc).toBe('9.9.9');
      expect(rootPackage.devDependencies.typescript).toBe('^6.0.3');
      expect(rootPackage.devDependencies['@typescript/native']).toBe('npm:typescript@^7.0.2');
      expect(rootPackage.patchedDependencies?.['ttsc@0.19.3']).toBeUndefined();
      expect(rootPackage.workspaces).toContain('tooling');
      expect(toolingPackage.name).toBe('@smoothbricks/tooling');
      expect(toolingPackage.dependencies['@smoothbricks/cli']).toBe('workspace:*');
      expect(devenv).toContain('coreutils');
      expect(devenv).toContain('git-format-staged');
      // Go and Node come from ./devenv.smoo.nix, pinned fleet-wide. Writing them
      // here would shadow the pins with default-channel and `latest` versions.
      expect(devenv).not.toContain('nodejs');
      expect(devenv).not.toMatch(/^\s*go\s*(#.*)?$/m);
      expect(devenv).not.toContain('sccache');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('accepts a full pinned git commit SHA matching Bun abbreviated bun.lock SHA prefix', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-ttsc-sha-prefix-'));
    const fullSha = 'd272400f15722ec85c150329918443d3ec2ebb72';
    const shortSha = 'd272400';
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@fixture/app',
        version: '0.0.0',
        private: true,
        workspaces: ['tooling'],
        devDependencies: {
          '@nx/js': '24.1.1',
          '@smoothbricks/nx-plugin': '^0.3.0',
          '@typescript/native': 'npm:typescript@^7.0.2',
          nx: '24.1.1',
          ttsc: `github:vizanto/ttsc#${fullSha}`,
          typescript: '^6.0.3',
        },
      });
      await writeFile(join(root, 'bun.lock'), lockfileWithTtsc(`github:vizanto/ttsc#${shortSha}`));

      const ctx = readToolContext(root);
      const rootPkg = ctx.rootPackage;
      if (rootPkg === null) {
        throw new Error('expected rootPackage');
      }
      expect(validateRootDevDependencies(ctx.policy, rootPkg, root)).toBe(0);

      // Mismatched SHA, different repo, short prefix (< 7 hex), or non-SHA ref must still fail.
      for (const [declared, locked] of [
        [`github:vizanto/ttsc#deadbeef15722ec85c150329918443d3ec2ebb72`, `github:vizanto/ttsc#${shortSha}`],
        [`github:other/ttsc#${fullSha}`, `github:vizanto/ttsc#${shortSha}`],
        [`github:vizanto/ttsc#${fullSha}`, 'github:vizanto/ttsc#d27240'],
        ['github:vizanto/ttsc#d272400main', `github:vizanto/ttsc#${shortSha}`],
        [`github:vizanto/ttsc#${shortSha}`, `github:vizanto/ttsc#${fullSha}`],
      ] as const) {
        const errorSpy = spyOn(console, 'error').mockImplementation(() => {});
        try {
          expect(
            validateRootDevDependencies(
              { ...ctx.policy, lockedToolVersions: { ...ctx.policy.lockedToolVersions, ttsc: locked } },
              { ...rootPkg, devDependencies: { ...rootPkg.devDependencies, ttsc: declared } },
              root,
            ),
          ).toBe(1);
        } finally {
          errorSpy.mockRestore();
        }
      }
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('leaves Bun to the managed module: a package list without it is complete and gains none', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-managed-bun-'));
    try {
      const path = join(root, 'tooling/direnv/devenv.nix');
      const content =
        '{pkgs, ...}: {\n  imports = [./devenv.smoo.nix];\n  packages = with pkgs; [\n    git\n    git-format-staged\n    jq\n    alejandra\n    coreutils\n    gnutar\n  ];\n}\n';
      await mkdir(dirname(path), { recursive: true });
      await writeFile(path, content);

      expect(validateDevenvPackages(root)).toBe(0);
      applyDevenvPackageDefaults(root);
      expect(await readFile(path, 'utf8')).toBe(content);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
  describe('complete coreutils providers', () => {
    const packageList = (provider: string) => `{
  pkgs,
  ...
}: {
  imports = [./devenv.smoo.nix];
  packages = with pkgs; [
    bun
    git
    git-format-staged
    jq
    alejandra
    ${provider}
    gnutar
  ];
}
`;
    async function writeProvider(root: string, provider: string) {
      const path = join(root, 'tooling/direnv/devenv.nix');
      await mkdir(dirname(path), { recursive: true });
      const content = packageList(provider);
      await writeFile(path, content);
      return { path, content };
    }

    it.each(['coreutils', 'coreutils-tee'])('accepts the complete %s provider', async (provider) => {
      const root = await mkdtemp(join(tmpdir(), 'smoo-coreutils-provider-'));
      try {
        const { path, content } = await writeProvider(root, provider);
        expect(validateDevenvPackages(root)).toBe(0);
        expect(await readFile(path, 'utf8')).toBe(content);
      } finally {
        await rm(root, { recursive: true, force: true });
      }
    });

    it('does not append unpatched coreutils beside the selected patched provider', async () => {
      const root = await mkdtemp(join(tmpdir(), 'smoo-coreutils-provider-'));
      try {
        const { path, content } = await writeProvider(root, 'coreutils-tee');
        applyDevenvPackageDefaults(root);
        expect(await readFile(path, 'utf8')).toBe(content);
        expect(validateDevenvPackages(root)).toBe(0);
      } finally {
        await rm(root, { recursive: true, force: true });
      }
    });

    it.each(['', 'coreutils-tee-extras'])('still requires a provider when the entry is %p', async (provider) => {
      const root = await mkdtemp(join(tmpdir(), 'smoo-coreutils-provider-'));
      try {
        const { path } = await writeProvider(root, provider);
        expect(validateDevenvPackages(root)).toBe(1);
        applyDevenvPackageDefaults(root);
        const updated = await readFile(path, 'utf8');
        expect(updated).toContain('    coreutils # Provides fmt for commit message wrapping\n');
        expect(validateDevenvPackages(root)).toBe(0);
        applyDevenvPackageDefaults(root);
        expect(await readFile(path, 'utf8')).toBe(updated);
      } finally {
        await rm(root, { recursive: true, force: true });
      }
    });
  });

  it('leaves Go and Node to the managed module, and rejects a repo-owned bare go', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-tool-validation-'));
    try {
      const devenvPath = join(root, 'tooling/direnv/devenv.nix');
      await mkdir(dirname(devenvPath), { recursive: true });
      const packageList = (extra: string) => `{
  pkgs,
  ...
}: {
  imports = [./devenv.smoo.nix];

  packages = with pkgs; [
    bun
    git
    git-format-staged
    jq
    alejandra
    coreutils
    gnutar
${extra}  ];
}
`;

      // Neither Go nor a nodejs provider appears, and that is complete: the
      // imported module supplies pinned Go and an explicit Node major.
      await writeFile(devenvPath, packageList(''));
      expect(validateDevenvPackages(root)).toBe(0);
      applyDevenvPackageDefaults(root);
      expect(await readFile(devenvPath, 'utf8')).toBe(packageList(''));

      // A comment may name Go without being a package entry.
      await writeFile(devenvPath, packageList('    # Go comes from ./devenv.smoo.nix (languages.go)\n'));
      expect(validateDevenvPackages(root)).toBe(0);

      // A bare `go` entry shadows the pinned toolchain on PATH; that is the skew
      // that fails as `compile: version does not match go tool version`.
      await writeFile(devenvPath, packageList('    go\n'));
      expect(validateDevenvPackages(root)).toBe(1);
      await writeFile(devenvPath, packageList('    go # Builds ttsc source plugins\n'));
      expect(validateDevenvPackages(root)).toBe(1);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('requires Rust compiler helpers only when the workspace contains Cargo manifests', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-tool-validation-'));
    try {
      const crateRoot = join(root, 'packages/native');
      await mkdir(crateRoot, { recursive: true });
      await writeFile(join(crateRoot, 'Cargo.toml'), '[package]\nname = "native"\nversion = "0.0.0"\n');
      const devenvPath = join(root, 'tooling/direnv/devenv.nix');
      await mkdir(dirname(devenvPath), { recursive: true });
      await writeFile(
        devenvPath,
        `{
  pkgs,
  lib,
  ...
}: {
  packages = with pkgs; [
    bun
    git
    git-format-staged
    jq
    alejandra
    coreutils
    gnutar
    stdenv.cc.cc.lib
  ];
}
`,
      );

      // One failure, not two: the Linux compiler block. A Rust repo needs nothing on PATH for a
      // compiler cache.
      expect(validateDevenvPackages(root)).toBe(1);
      applyDevenvPackageDefaults(root);
      expect(validateDevenvPackages(root)).toBe(0);
      const devenv = await readFile(devenvPath, 'utf8');
      // No compiler cache is injected: a bare one on a repo's PATH is what let RUSTC_WRAPPER resolve a
      // different binary per project.
      expect(devenv).not.toContain('sccache');
      expect(devenv).toContain('++ lib.optionals pkgs.stdenv.isLinux [');
      expect(devenv).toContain('pkgs.stdenv.cc');
      expect(devenv).toContain('stdenv.cc.cc.lib');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('accepts newer dependencies after removing even an empty obsolete ttsc patch key', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-tool-validation-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@fixture/app',
        version: '0.0.0',
        private: true,
        workspaces: ['packages/*', 'tooling'],
        devDependencies: {
          '@nx/js': '24.1.1',
          '@smoothbricks/nx-plugin': '^0.4.0',
          '@types/bun': '1.3.99',
          nx: '24.1.0',
          ttsc: '0.25.0',
          typescript: '^6.0.0',
          '@typescript/native': 'npm:typescript@^7.0.2',
        },
        patchedDependencies: {
          'ttsc@0.19.3': '',
        },
      });
      // package.json agrees with the lock, so ttsc is not what this test measures.
      await writeFile(join(root, 'bun.lock'), lockfileWithTtsc('0.25.0'));
      await writeJson(join(root, 'tooling/package.json'), {
        name: '@fixture/tooling',
        private: true,
        dependencies: { '@smoothbricks/cli': await currentCliRange() },
      });
      const devenvPath = join(root, 'tooling/direnv/devenv.nix');
      await mkdir(dirname(devenvPath), { recursive: true });
      await writeFile(
        devenvPath,
        `{
  pkgs,
  ...
}: {
  packages = with pkgs; [
    bun
    git
    git-format-staged
    jq
    alejandra
    coreutils
    gnutar
  ];
}
`,
      );

      expect(validateToolConfig(root)).toBe(1);
      await applyToolConfigDefaults(root);
      expect(validateToolConfig(root)).toBe(0);
      const rootPackage = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
      expect(rootPackage.patchedDependencies?.['ttsc@0.19.3']).toBeUndefined();
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('refuses and removes retired ttsc@0.40.1 patch registrations', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-tool-validation-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@fixture/app',
        version: '0.0.0',
        private: true,
        workspaces: ['packages/*', 'tooling'],
        devDependencies: {
          '@nx/js': '24.1.1',
          '@smoothbricks/nx-plugin': '^0.4.0',
          '@types/bun': '1.3.99',
          nx: '24.1.1',
          ttsc: '0.40.1',
          typescript: '^6.0.3',
          '@typescript/native': 'npm:typescript@^7.0.2',
        },
        patchedDependencies: { 'ttsc@0.40.1': 'patches/ttsc@0.40.1.patch' },
      });
      await writeFile(join(root, 'bun.lock'), lockfileWithTtsc('0.40.1'));
      await writeJson(join(root, 'tooling/package.json'), {
        name: '@fixture/tooling',
        private: true,
        dependencies: { '@smoothbricks/cli': await currentCliRange() },
      });
      const devenvPath = join(root, 'tooling/direnv/devenv.nix');
      await mkdir(dirname(devenvPath), { recursive: true });
      await writeFile(
        devenvPath,
        `{
  pkgs,
  ...
}: {
  packages = with pkgs; [
    bun
    git
    git-format-staged
    jq
    alejandra
    coreutils
    gnutar
  ];
}
`,
      );
      expect(validateToolConfig(root)).toBe(1);
      await applyToolConfigDefaults(root);
      expect(validateToolConfig(root)).toBe(0);
      const rootPackage = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
      expect(rootPackage.patchedDependencies?.['ttsc@0.40.1']).toBeUndefined();
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('judges catalog: tool dependencies by their catalog entries and repairs the entries, keeping the references', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-tool-validation-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@fixture/app',
        version: '0.0.0',
        private: true,
        workspaces: {
          packages: ['packages/*', 'tooling'],
          // nx is below the 24.0.0 minimum, typescript has no entry: both fail, and both are repaired here.
          catalog: { nx: '23.2.1', ttsc: '0.25.0' },
        },
        devDependencies: {
          '@nx/js': '24.1.1',
          '@smoothbricks/nx-plugin': '^0.4.0',
          nx: 'catalog:',
          ttsc: 'catalog:',
          typescript: 'catalog:',
          '@typescript/native': 'npm:typescript@^7.0.2',
        },
      });
      await writeFile(join(root, 'bun.lock'), lockfileWithTtsc('0.25.0'));
      await writeJson(join(root, 'tooling/package.json'), {
        name: '@fixture/tooling',
        private: true,
        dependencies: { '@smoothbricks/cli': await currentCliRange() },
      });
      const devenvPath = join(root, 'tooling/direnv/devenv.nix');
      await mkdir(dirname(devenvPath), { recursive: true });
      await writeFile(
        devenvPath,
        '{pkgs, ...}: {\n  packages = with pkgs; [\n    bun\n    git\n    git-format-staged\n    jq\n    alejandra\n    coreutils\n    gnutar\n  ];\n}\n',
      );

      expect(validateToolConfig(root)).toBe(2);
      await applyToolConfigDefaults(root);
      expect(validateToolConfig(root)).toBe(0);
      const rootPackage = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
      expect(rootPackage.devDependencies).toMatchObject({
        nx: 'catalog:',
        ttsc: 'catalog:',
        typescript: 'catalog:',
      });
      expect(rootPackage.workspaces).toEqual({
        packages: ['packages/*', 'tooling'],
        catalog: { nx: '24.1.1', ttsc: '0.25.0', typescript: '^6.0.3' },
      });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('bumps consumer CLI pin to npm latest even when the running CLI is a linked prerelease', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-tool-validation-'));
    try {
      const configuredRange = '^0.10.1';
      const expectedRange = `^${registryLatestTags['@smoothbricks/cli']}`;
      await writeJson(join(root, 'package.json'), {
        name: '@fixture/app',
        version: '0.0.0',
        private: true,
        workspaces: ['packages/*', 'tooling'],
      });
      await writeJson(join(root, 'tooling/package.json'), {
        name: '@fixture/tooling',
        private: true,
        dependencies: { '@smoothbricks/cli': configuredRange },
      });

      const context = readToolContext(root);
      await applyToolingPackageDefaults(root, context.policy);

      const toolingPackage = JSON.parse(await readFile(join(root, 'tooling/package.json'), 'utf8'));
      expect(toolingPackage.dependencies['@smoothbricks/cli']).toBe(expectedRange);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('holds the tooling CLI range to what bun.lock resolved, asking no registry', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-tool-validation-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@fixture/app',
        version: '0.0.0',
        private: true,
        workspaces: ['packages/*', 'tooling'],
      });
      await writeJson(join(root, 'tooling/package.json'), {
        name: '@fixture/tooling',
        private: true,
        dependencies: { '@smoothbricks/cli': '^0.10.3' },
      });
      await writeFile(join(root, 'bun.lock'), lockfileWithCli('0.10.3'));
      // The registry serves 0.10.4 as latest; a commit check must not ask it.
      globalThis.fetch = Object.assign(
        (): Promise<Response> => Promise.reject(new Error('a commit check asked the registry')),
        { preconnect: realFetch.preconnect },
      );

      expect(validateToolingPackage(root, readToolContext(root).policy)).toBe(0);

      await writeJson(join(root, 'tooling/package.json'), {
        name: '@fixture/tooling',
        private: true,
        dependencies: { '@smoothbricks/cli': `^${registryLatestTags['@smoothbricks/cli']}` },
      });
      expect(validateToolingPackage(root, readToolContext(root).policy)).toBe(1);

      await writeFile(join(root, 'bun.lock'), lockfileWithTtsc('0.25.0'));
      expect(validateToolingPackage(root, readToolContext(root).policy)).toBe(0);
      await writeJson(join(root, 'tooling/package.json'), {
        name: '@fixture/tooling',
        private: true,
        dependencies: { '@smoothbricks/cli': '^0.10.5-next.0' },
      });
      expect(validateToolingPackage(root, readToolContext(root).policy)).toBe(1);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('uses workspace smoo in the SmoothBricks codebase repo', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-tool-validation-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@smoothbricks/codebase',
        version: '0.0.0',
        private: true,
        workspaces: ['packages/*', 'tooling'],
      });
      await applyToolingPackageDefaults(root, readToolContext(root).policy);

      const toolingPackage = JSON.parse(await readFile(join(root, 'tooling/package.json'), 'utf8'));
      expect(toolingPackage.name).toBe('@smoothbricks/tooling');
      expect(toolingPackage.dependencies['@smoothbricks/cli']).toBe('workspace:*');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('uses published smoo ranges in user repos', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-tool-validation-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@fixture/app',
        version: '0.0.0',
        private: true,
        workspaces: ['packages/*', 'tooling'],
        devDependencies: {
          '@nx/js': '24.1.1',
          nx: '24.1.0',
          ttsc: '0.25.0',
          typescript: '^6.0.0',
        },
      });

      const context = readToolContext(root);
      await applyRootDevDependencyDefaults(root, context);
      await applyToolingPackageDefaults(root, context.policy);

      const rootPackage = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
      const toolingPackage = JSON.parse(await readFile(join(root, 'tooling/package.json'), 'utf8'));
      expect(rootPackage.devDependencies['@smoothbricks/nx-plugin']).toBe(await currentNxPluginRange());
      expect(rootPackage.devDependencies['@typescript/native']).toBe('npm:typescript@^7.0.2');
      expect(rootPackage.patchedDependencies?.['ttsc@0.19.3']).toBeUndefined();
      expect(toolingPackage.name).toBe('@fixture/tooling');
      expect(toolingPackage.dependencies['@smoothbricks/cli']).toBe(await currentCliRange());
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  // `smoo monorepo update` moved tooling's CLI to 0.13.8 but left the root's nx-plugin at ^0.7.3 and cowshed at ^0.4.4:
  // both satisfied a ">= minimum" policy, and cowshed had none. The update holds them to what the CLI uses instead.
  it('pins every root @smoothbricks package to the version the installed CLI uses', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-tool-validation-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@fixture/app',
        version: '0.0.0',
        private: true,
        workspaces: ['tooling'],
        devDependencies: { '@smoothbricks/cowshed': '^0.4.4', '@smoothbricks/nx-plugin': '^0.7.3' },
      });
      await writeFile(join(root, 'bun.lock'), lockfileWithCliClosure({ nxPlugin: '0.7.3', cowshed: '0.4.4' }));

      await applyToolConfigDefaults(root);

      const rootPackage = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
      expect(rootPackage.devDependencies['@smoothbricks/nx-plugin']).toBe('0.7.7');
      expect(rootPackage.devDependencies['@smoothbricks/cowshed']).toBe('0.4.5');
      // Not declared by the root, so nothing to hold.
      expect(rootPackage.devDependencies['@smoothbricks/nx-cache-server']).toBeUndefined();
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

// A consumer moved tooling's @smoothbricks/cli to 0.13.8, which uses nx-plugin 0.7.7 and through it cowshed 0.4.5, while
// its root kept nx-plugin 0.7.3 and cowshed 0.4.4. Nx renders the managed-files sync generator from the root copy, so
// `nx sync:check` in Publish's validate called the files cli 0.13.8 wrote out of sync, and the CI lane, which runs
// `smoo monorepo check`, had passed the same commit.
it('smoo monorepo check refuses a root @smoothbricks package bun.lock resolves to another version than the CLI uses', async () => {
  const root = await mkdtemp(join(tmpdir(), 'smoo-tool-validation-'));
  const errors = spyOn(console, 'error').mockImplementation(() => {});
  const pinFindings = async (): Promise<string[]> => {
    errors.mockClear();
    await checkPolicyFailures(root, []);
    return errors.mock.calls.map((call) => String(call[0])).filter((line) => line.includes('@smoothbricks/cli 0.13.8'));
  };
  try {
    await writeJson(join(root, 'package.json'), {
      name: '@fixture/app',
      version: '0.0.0',
      private: true,
      workspaces: ['tooling'],
      devDependencies: { '@smoothbricks/cowshed': '^0.4.4', '@smoothbricks/nx-plugin': '^0.7.3' },
    });
    await writeJson(join(root, 'tooling/package.json'), {
      name: '@fixture/tooling',
      private: true,
      dependencies: { '@smoothbricks/cli': '^0.13.8' },
    });
    await writeFile(join(root, 'bun.lock'), lockfileWithCliClosure({ nxPlugin: '0.7.3', cowshed: '0.4.4' }));
    expect(await pinFindings()).toEqual([
      expect.stringContaining('devDependencies.@smoothbricks/cowshed resolves 0.4.4'),
      expect.stringContaining('devDependencies.@smoothbricks/nx-plugin resolves 0.7.3'),
    ]);

    await writeFile(join(root, 'bun.lock'), lockfileWithCliClosure({ nxPlugin: '0.7.7', cowshed: '0.4.5' }));
    expect(await pinFindings()).toEqual([]);
  } finally {
    errors.mockRestore();
    await rm(root, { recursive: true, force: true });
  }
});

//#region smoo/cowshed!n/repository-placed-caches
describe('ttsc cowshed cache declaration', () => {
  it('refuses the managed ttsc shell beside a .cowshed.toml without [caches] home and names the line to add', () => {
    const failure = ttscCowshedCacheFailure('[build]\nstate = [".cache/ttsc-plugins"]\n', true);
    expect(failure).not.toBeNull();
    expect(failure).toContain('.cowshed.toml');
    expect(failure).toContain('[caches] home = [".cache/ttsc"]');
    expect(failure).toContain('$HOME/.cache/ttsc');

    const emptyHome = ttscCowshedCacheFailure('[caches]\nhome = []\n', true);
    expect(emptyHome).not.toBeNull();
    expect(emptyHome).toContain('.cowshed.toml');
    expect(emptyHome).toContain('".cache/ttsc"');
  });

  it.each([
    ['exact path', '.cache/ttsc'],
    ['parent directory', '.cache'],
    ['leading dot-slash', './.cache/ttsc'],
    ['trailing slash', '.cache/ttsc/'],
    ['dot components', './.cache/./ttsc/'],
  ])('accepts a [caches] home entry that shares .cache/ttsc (%s: %s)', (_label, entry) => {
    expect(ttscCowshedCacheFailure(`[caches]\nhome = ["${entry}"]\n`, true)).toBeNull();
  });

  it.each(['.cache/ttsc-plugins', '.cache/other'])(
    'refuses a [caches] home entry that only shares a sibling (%s)',
    (entry) => {
      const failure = ttscCowshedCacheFailure(`[caches]\nhome = ["${entry}"]\n`, true);
      expect(failure).not.toBeNull();
      expect(failure).toContain('.cowshed.toml');
      expect(failure).toContain('".cache/ttsc"');
    },
  );

  it('does not judge checkouts without .cowshed.toml or without tooling/direnv/ttsc-env.sh', () => {
    expect(ttscCowshedCacheFailure(null, true)).toBeNull();
    expect(ttscCowshedCacheFailure('[build]\nstate = [".cache/ttsc-plugins"]\n', false)).toBeNull();
    expect(ttscCowshedCacheFailure('[caches\n', false)).toBeNull();
  });

  it('refuses an unparseable .cowshed.toml or non-string-array [caches] home as unreadable rather than undeclared', () => {
    const syntax = ttscCowshedCacheFailure('[caches\nhome = [".cache/ttsc"]\n', true);
    expect(syntax).not.toBeNull();
    expect(syntax).toContain('.cowshed.toml');
    expect(syntax).toMatch(/parse|syntax/i);
    expect(syntax).not.toContain('[caches] home = [".cache/ttsc"]');

    const notArray = ttscCowshedCacheFailure('[caches]\nhome = ".cache/ttsc"\n', true);
    expect(notArray).not.toBeNull();
    expect(notArray).toContain('.cowshed.toml');
    expect(notArray).toMatch(/array of strings/i);
    expect(notArray).not.toContain('[caches] home = [".cache/ttsc"]');

    const nonStringElement = ttscCowshedCacheFailure('[caches]\nhome = [7]\n', true);
    expect(nonStringElement).not.toBeNull();
    expect(nonStringElement).toContain('.cowshed.toml');
    expect(nonStringElement).toMatch(/array of strings/i);
    expect(nonStringElement).not.toContain('[caches] home = [".cache/ttsc"]');
  });

  it('reports the refusal through validateTtscCowshedCache, smoo monorepo check, and smoo monorepo validate', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-tool-validation-'));
    const errors = spyOn(console, 'error').mockImplementation(() => {});
    const cowshedFindings = (run: () => void | Promise<void>): Promise<string[]> =>
      Promise.resolve()
        .then(() => {
          errors.mockClear();
          return run();
        })
        .then(() => errors.mock.calls.map((call) => String(call[0])).filter((line) => line.includes('.cowshed.toml')));
    try {
      const shellPath = join(root, 'tooling/direnv/ttsc-env.sh');
      await mkdir(dirname(shellPath), { recursive: true });
      await writeFile(shellPath, '# managed ttsc shell\n');
      await writeFile(join(root, '.cowshed.toml'), '[build]\nstate = [".cache/ttsc-plugins"]\n');

      errors.mockClear();
      expect(validateTtscCowshedCache(root)).toBe(1);
      expect(errors.mock.calls.map((call) => String(call[0]))).toEqual([
        expect.stringContaining('[caches] home = [".cache/ttsc"]'),
      ]);

      expect(
        await cowshedFindings(async () => {
          await checkPolicyFailures(root, []);
        }),
      ).toEqual([expect.stringContaining('[caches] home = [".cache/ttsc"]')]);
      expect(
        await cowshedFindings(() => {
          validateToolConfig(root);
        }),
      ).toEqual([expect.stringContaining('[caches] home = [".cache/ttsc"]')]);

      await writeFile(join(root, '.cowshed.toml'), '[caches]\nhome = [".cache/ttsc"]\n');
      errors.mockClear();
      expect(validateTtscCowshedCache(root)).toBe(0);
      expect(errors.mock.calls).toEqual([]);
      expect(
        await cowshedFindings(async () => {
          await checkPolicyFailures(root, []);
        }),
      ).toEqual([]);
      expect(
        await cowshedFindings(() => {
          validateToolConfig(root);
        }),
      ).toEqual([]);
    } finally {
      errors.mockRestore();
      await rm(root, { recursive: true, force: true });
    }
  });
});
//#endregion smoo/cowshed!n/repository-placed-caches

describe('React Oxlint devDependencies and anti-slop tooling validation', () => {
  beforeEach(() => {
    globalThis.fetch = mockRegistryFetch;
  });

  afterEach(() => {
    globalThis.fetch = realFetch;
  });

  it('requires React Oxlint plugins in root devDependencies only when the workspace uses React', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-react-deps-'));
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@fixture/react-app',
        version: '0.0.0',
        private: true,
        workspaces: ['packages/*', 'tooling'],
        devDependencies: {
          '@nx/js': '24.1.1',
          '@smoothbricks/nx-plugin': '^0.3.0',
          nx: '24.1.1',
          ttsc: '0.25.0',
          typescript: '^6.0.3',
          '@typescript/native': 'npm:typescript@^7.0.2',
        },
      });
      await writeJson(join(root, 'packages/web/package.json'), {
        name: '@fixture/web',
        version: '0.0.0',
        dependencies: { react: '^19.0.0' },
      });
      await writeFile(join(root, 'bun.lock'), lockfileWithTtsc('0.25.0'));
      await writeJson(join(root, 'tooling/package.json'), {
        name: '@fixture/tooling',
        private: true,
        dependencies: { '@smoothbricks/cli': await currentCliRange() },
      });
      const devenvPath = join(root, 'tooling/direnv/devenv.nix');
      await mkdir(dirname(devenvPath), { recursive: true });
      await writeFile(
        devenvPath,
        '{pkgs, ...}: {\n  packages = with pkgs; [\n    git\n    git-format-staged\n    jq\n    alejandra\n    coreutils\n    gnutar\n  ];\n}\n',
      );

      expect(validateToolConfig(root)).toBe(2);
      await applyToolConfigDefaults(root);
      expect(validateToolConfig(root)).toBe(0);

      const updated = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
      expect(updated.devDependencies['oxlint-plugin-react-doctor']).toBe('^0.9.23');
      expect(updated.devDependencies['eslint-plugin-react-you-might-not-need-an-effect']).toBe('^1.4.0');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });

  it('enforces plugin-to-config integrity across .oxlintrc.json and oxlint.config.ts (fail-closed)', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-oxlint-integrity-'));
    const errors = spyOn(console, 'error').mockImplementation(() => {});
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@fixture/app',
        version: '0.0.0',
        private: true,
        workspaces: ['packages/*'],
        devDependencies: {
          'oxlint-plugin-react-doctor': '^0.9.23',
        },
      });
      await writeJson(join(root, 'packages/web/package.json'), {
        name: '@fixture/web',
        version: '0.0.0',
        devDependencies: {
          'eslint-plugin-react-you-might-not-need-an-effect': '^1.4.0',
        },
      });

      // Root .oxlintrc.json references an uninstalled plugin + a relative path (allowed).
      await writeJson(join(root, '.oxlintrc.json'), {
        jsPlugins: [
          'oxlint-plugin-react-doctor',
          { name: 'missing', specifier: 'oxlint-plugin-uninstalled' },
          './tooling/local.mjs',
        ],
      });
      // Package oxlint.config.ts references installed plugin + uninstalled imported plugin.
      await writeFile(
        join(root, 'packages/web/oxlint.config.ts'),
        [
          "import installed from 'eslint-plugin-react-you-might-not-need-an-effect';",
          "import missingPkg from '@acme/uninstalled-plugin/subpath';",
          'export default { jsPlugins: [installed, missingPkg] };',
        ].join('\n'),
      );

      expect(validateAntiSlopTooling(root)).toBe(2);
      const messages = errors.mock.calls.map((call) => String(call[0]));
      expect(messages.some((line) => line.includes('oxlint-plugin-uninstalled'))).toBe(true);
      expect(messages.some((line) => line.includes('@acme/uninstalled-plugin'))).toBe(true);
      expect(messages.some((line) => line.includes('oxlint-plugin-react-doctor'))).toBe(false);
      expect(messages.some((line) => line.includes('eslint-plugin-react-you-might-not-need-an-effect'))).toBe(false);

      // Declare both missing plugins and verify clean pass.
      await writeJson(join(root, 'package.json'), {
        name: '@fixture/app',
        version: '0.0.0',
        private: true,
        workspaces: ['packages/*'],
        devDependencies: {
          'oxlint-plugin-react-doctor': '^0.9.23',
          'oxlint-plugin-uninstalled': '^1.0.0',
          '@acme/uninstalled-plugin': '^1.0.0',
        },
      });
      errors.mockClear();
      expect(validateAntiSlopTooling(root)).toBe(0);
    } finally {
      errors.mockRestore();
      await rm(root, { recursive: true, force: true });
    }
  });

  it('enforces the zero-overlap guard when eslint.config.* or bunfig.toml [lint] is active alongside .oxlintrc.json', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-oxlint-overlap-'));
    const errors = spyOn(console, 'error').mockImplementation(() => {});
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@fixture/app',
        version: '0.0.0',
        private: true,
        workspaces: ['packages/*'],
      });
      await writeJson(join(root, '.oxlintrc.json'), {
        categories: { correctness: 'error' },
        rules: {},
      });

      // Standalone Oxlint without eslint.config.* or bunfig.toml [lint] is allowed.
      expect(validateAntiSlopTooling(root)).toBe(0);

      // Adding eslint.config.mjs activates the zero-overlap guard.
      await writeFile(join(root, 'eslint.config.mjs'), 'export default [];\n');
      expect(validateAntiSlopTooling(root)).toBe(1);
      expect(errors.mock.calls.map((call) => String(call[0])).join('\n')).toContain('correctness');

      // Setting all 7 built-in categories to "off" satisfies the guard.
      await writeJson(join(root, '.oxlintrc.json'), {
        categories: {
          correctness: 'off',
          suspicious: 'off',
          pedantic: 'off',
          perf: 'off',
          style: 'off',
          restriction: 'off',
          nursery: 'off',
        },
        rules: {},
      });
      errors.mockClear();
      expect(validateAntiSlopTooling(root)).toBe(0);

      // Replacing eslint.config.mjs with bunfig.toml [lint] also enforces the guard.
      await rm(join(root, 'eslint.config.mjs'));
      await writeFile(join(root, 'bunfig.toml'), '[lint]\nrules = {}\n');
      await writeJson(join(root, '.oxlintrc.json'), { rules: {} });
      expect(validateAntiSlopTooling(root)).toBe(1);
    } finally {
      errors.mockRestore();
      await rm(root, { recursive: true, force: true });
    }
  });

  it('refuses test-file any / no-unsafe-* escape hatches in eslint.config.* and bunfig.toml [lint]', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-test-escape-'));
    const errors = spyOn(console, 'error').mockImplementation(() => {});
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@fixture/app',
        version: '0.0.0',
        private: true,
        workspaces: ['packages/*'],
      });
      await writeFile(
        join(root, 'eslint.config.mjs'),
        `export default [
  {
    files: ['**/*.test.ts'],
    rules: {
      '@typescript-eslint/no-explicit-any': 'off',
      '@typescript-eslint/no-unsafe-assignment': 0,
      '@typescript-eslint/no-unsafe-member-access': ['off'],
      '@typescript-eslint/no-unused-vars': 'off',
    },
  },
];\n`,
      );
      await writeFile(
        join(root, 'bunfig.toml'),
        `[lint]
[[lint.overrides]]
files = ["*.test.ts"]
[lint.overrides.rules]
"no-explicit-any" = "off"
"no-unsafe-call" = 0
`,
      );

      expect(validateAntiSlopTooling(root)).toBe(5);
      const output = errors.mock.calls.map((call) => String(call[0])).join('\n');
      expect(output).toContain('@typescript-eslint/no-explicit-any');
      expect(output).toContain('@typescript-eslint/no-unsafe-assignment');
      expect(output).toContain('@typescript-eslint/no-unsafe-member-access');
      expect(output).toContain('no-explicit-any');
      expect(output).toContain('no-unsafe-call');
      expect(output).not.toContain('no-unused-vars');

      // Enabling rules as errors (or removing the escape hatch) passes.
      await writeFile(
        join(root, 'eslint.config.mjs'),
        `export default [{ files: ['**/*.test.ts'], rules: { '@typescript-eslint/no-explicit-any': 'error' } }];\n`,
      );
      await writeFile(
        join(root, 'bunfig.toml'),
        `[lint]\n[[lint.overrides]]\nfiles = ["*.test.ts"]\n[lint.overrides.rules]\n"no-explicit-any" = "error"\n`,
      );
      errors.mockClear();
      expect(validateAntiSlopTooling(root)).toBe(0);
    } finally {
      errors.mockRestore();
      await rm(root, { recursive: true, force: true });
    }
  });

  it('refuses "hyperf": false waivers in root or workspace member package.json', async () => {
    const root = await mkdtemp(join(tmpdir(), 'smoo-hyperf-waiver-'));
    const errors = spyOn(console, 'error').mockImplementation(() => {});
    try {
      await writeJson(join(root, 'package.json'), {
        name: '@fixture/app',
        version: '0.0.0',
        private: true,
        workspaces: ['packages/*'],
        hyperf: false,
      });
      await writeJson(join(root, 'packages/lib/package.json'), {
        name: '@fixture/lib',
        version: '0.0.0',
        hyperf: false,
      });

      expect(validateAntiSlopTooling(root)).toBe(2);
      const output = errors.mock.calls.map((call) => String(call[0])).join('\n');
      expect(output).toContain('package.json');
      expect(output).toContain('packages/lib/package.json');

      await writeJson(join(root, 'package.json'), {
        name: '@fixture/app',
        version: '0.0.0',
        private: true,
        workspaces: ['packages/*'],
      });
      await writeJson(join(root, 'packages/lib/package.json'), {
        name: '@fixture/lib',
        version: '0.0.0',
        hyperf: true,
      });
      errors.mockClear();
      expect(validateAntiSlopTooling(root)).toBe(0);
    } finally {
      errors.mockRestore();
      await rm(root, { recursive: true, force: true });
    }
  });
});

async function currentCliRange(): Promise<string> {
  return `^${registryLatestTags['@smoothbricks/cli']}`;
}

const mockRegistryFetch = Object.assign(
  (input: string | URL | Request): Promise<Response> => {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
    const packageName = decodeURIComponent(new URL(url).pathname.slice(1));
    const versions = registryVersions[packageName];
    if (!versions) {
      return Promise.resolve(new Response('{}', { status: 404 }));
    }
    const body: Record<string, unknown> = {
      versions: Object.fromEntries(versions.map((version) => [version, {}])),
    };
    const latest = registryLatestTags[packageName];
    if (latest) {
      body['dist-tags'] = { latest };
    }
    return Promise.resolve(
      new Response(JSON.stringify(body), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      }),
    );
  },
  { preconnect: realFetch.preconnect },
) satisfies typeof fetch;

function compareDotVersions(left: string, right: string): number {
  const leftParts = left.split('.').map(Number);
  const rightParts = right.split('.').map(Number);
  for (let index = 0; index < Math.max(leftParts.length, rightParts.length); index += 1) {
    const diff = (leftParts[index] ?? 0) - (rightParts[index] ?? 0);
    if (diff !== 0) {
      return diff;
    }
  }
  return 0;
}

async function currentNxPluginRange(): Promise<string> {
  return `^${latestRegistryVersion('@smoothbricks/nx-plugin')}`;
}

function latestRegistryVersion(packageName: string): string {
  const versions = registryVersions[packageName];
  if (!versions) {
    throw new Error(`missing mocked registry versions for ${packageName}`);
  }
  let latest = versions[0];
  for (const version of versions) {
    if (!latest || compareDotVersions(version, latest) > 0) {
      latest = version;
    }
  }
  if (!latest) {
    throw new Error(`empty mocked registry versions for ${packageName}`);
  }
  return latest;
}

/**
 * A bun text lockfile carrying one resolved package entry, in the shape bun
 * writes: `"<name>": ["<name>@<version>", …]`. Deliberately includes the
 * dependency-map spelling too, so a reader that confuses the two is caught.
 */
function lockfileWithCli(version: string): string {
  return `{
  "lockfileVersion": 1,
  "workspaces": {
    "tooling": { "name": "@fixture/tooling", "dependencies": { "@smoothbricks/cli": "^${version}" } }
  },
  "packages": {
    "@smoothbricks/cli": ["@smoothbricks/cli@${version}", "", {}, "sha512-fixture"]
  }
}
`;
}

/**
 * A bun.lock that resolves ttsc alone.
 */
function lockfileWithTtsc(version: string): string {
  return `{
  "lockfileVersion": 1,
  "workspaces": {
    "": { "name": "fixture", "devDependencies": { "ttsc": "${version}" } }
  },
  "packages": {
    "ttsc": ["ttsc@${version}", "", {}, "sha512-fixture"]
  }
}
`;
}

/**
 * The bun.lock of a consumer whose tooling installs `@smoothbricks/cli` 0.13.8 (nx-plugin 0.7.7, cowshed 0.4.5) and
 * whose root resolves the given versions: Bun nests the CLI's copies under its key when the root's differ, as it did.
 */
function lockfileWithCliClosure(rootResolves: { nxPlugin: string; cowshed: string }): string {
  const nested = rootResolves.nxPlugin !== '0.7.7';
  return `{
  "lockfileVersion": 1,
  "workspaces": {
    "": { "name": "@fixture/app", "devDependencies": { "@smoothbricks/cowshed": "^${rootResolves.cowshed}", "@smoothbricks/nx-plugin": "^${rootResolves.nxPlugin}" } },
    "tooling": { "name": "@fixture/tooling", "dependencies": { "@smoothbricks/cli": "^0.13.8" } },
  },
  "packages": {
    "@smoothbricks/cli": ["@smoothbricks/cli@0.13.8", "", { "dependencies": { "@smoothbricks/nx-plugin": "0.7.7", "commander": "^14.0.3" } }, "sha512-fixture"],
    "@smoothbricks/cowshed": ["@smoothbricks/cowshed@${rootResolves.cowshed}", "", { "dependencies": { "@smoothbricks/nx-cache-server": "0.1.4" } }, "sha512-fixture"],
    "@smoothbricks/nx-cache-server": ["@smoothbricks/nx-cache-server@0.1.4", "", {}, "sha512-fixture"],
    "@smoothbricks/nx-plugin": ["@smoothbricks/nx-plugin@${rootResolves.nxPlugin}", "", { "dependencies": { "@smoothbricks/cowshed": "${rootResolves.cowshed}" } }, "sha512-fixture"],${
      nested
        ? `
    "@smoothbricks/cli/@smoothbricks/nx-plugin": ["@smoothbricks/nx-plugin@0.7.7", "", { "dependencies": { "@smoothbricks/cowshed": "0.4.5" } }, "sha512-fixture"],
    "@smoothbricks/cli/@smoothbricks/nx-plugin/@smoothbricks/cowshed": ["@smoothbricks/cowshed@0.4.5", "", { "dependencies": { "@smoothbricks/nx-cache-server": "0.1.4" } }, "sha512-fixture"],`
        : ''
    }
  }
}
`;
}

async function writeJson(path: string, value: Record<string, unknown>): Promise<void> {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, `${JSON.stringify(value, null, 2)}\n`);
}
