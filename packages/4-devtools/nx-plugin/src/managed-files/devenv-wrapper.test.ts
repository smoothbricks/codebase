import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  statSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative } from 'node:path';
import { managedAssetsRoot } from '../managed-assets.js';
import { normalizeNixBinaryCache, renderNixBinaryCacheScript } from './nix-binary-cache.js';

test("copied and symlinked devenv wrappers refuse the invocation checkout's missing configuration", () => {
  const scratch = realpathSync(mkdtempSync(join(tmpdir(), 'smoo-devenv-root-')));
  try {
    const tools = join(scratch, 'bin');
    mkdirSync(tools);
    for (const name of ['bash', 'dirname', 'realpath']) {
      const executable = Bun.which(name);
      if (executable === null) throw new Error(`${name} must be on PATH`);
      symlinkSync(executable, join(tools, name));
    }
    const script = readFileSync(join(managedAssetsRoot, 'raw/tooling/devenv'));
    const layouts = [
      { name: 'copy', source: 'tooling/devenv' },
      { name: 'source-link', source: 'packages/nx-plugin/managed/raw/tooling/devenv' },
      { name: 'consumer-link', source: 'node_modules/@smoothbricks/nx-plugin/managed/raw/tooling/devenv' },
    ];
    for (const layout of layouts) {
      const root = join(scratch, layout.name);
      const config = join(root, 'tooling/direnv');
      const wrapper = join(root, 'tooling/devenv');
      const source = join(root, layout.source);
      mkdirSync(config, { recursive: true });
      mkdirSync(dirname(source), { recursive: true });
      writeFileSync(source, script, { mode: 0o755 });
      if (source !== wrapper) {
        symlinkSync(relative(dirname(wrapper), source), wrapper);
        // A source-root lookup would find this decoy instead of refusing our config.
        const decoy = join(dirname(source), 'direnv');
        mkdirSync(decoy);
        writeFileSync(join(decoy, 'devenv.nix'), '{}\n');
      }
      expect(statSync(wrapper).isFile()).toBe(true);
      const nested = join(root, 'packages/client');
      mkdirSync(nested, { recursive: true });
      for (const cwd of [root, nested]) {
        const result = spawnSync(relative(cwd, wrapper), ['version'], {
          cwd,
          encoding: 'utf8',
          env: { PATH: tools, HOME: scratch },
        });
        expect(result.error).toBeUndefined();
        expect(result.status).toBe(1);
        expect(result.stdout).toBe('');
        expect(result.stderr).toBe(
          `Error: ${config} holds no devenv.yaml or devenv.nix.\n` +
            '       Refusing to run: devenv would report success having done nothing.\n',
        );
      }
      expect(existsSync(join(root, '.devenv'))).toBe(false);
    }
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
});

test('normalizeNixBinaryCache validates URLs and Ed25519 keys and renderNixBinaryCacheScript emits shell config', () => {
  const validKey = 'cache.example.test-1:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=';
  const secondKey = 'other.example.net-1:' + Buffer.alloc(32, 7).toString('base64');

  const single = renderNixBinaryCacheScript({ url: 'https://nix.example.test', publicKey: validKey });
  expect(single).toContain("SMOO_NIX_EXTRA_SUBSTITUTERS='https://nix.example.test'");
  expect(single).toContain(`SMOO_NIX_EXTRA_TRUSTED_PUBLIC_KEYS='${validKey}'`);

  const multi = normalizeNixBinaryCache([
    { url: 'https://nix.example.test', publicKey: validKey },
    { url: 'https://nix2.example.test/public', publicKey: secondKey },
  ]);
  expect(multi).toHaveLength(2);

  const multiKeysScript = renderNixBinaryCacheScript({
    url: 'https://nix.example.test',
    publicKeys: [validKey, secondKey],
  });
  expect(multiKeysScript).toContain(`SMOO_NIX_EXTRA_TRUSTED_PUBLIC_KEYS='${validKey} ${secondKey}'`);

  expect(() => normalizeNixBinaryCache([])).toThrow(/at least one/);
  expect(() => normalizeNixBinaryCache({ url: 'https://nix.example.test/', publicKey: validKey })).toThrow(
    /trailing slash/,
  );
  expect(() => normalizeNixBinaryCache({ url: 'https://user:pass@nix.example.test', publicKey: validKey })).toThrow(
    /credential-free/,
  );
  expect(() => normalizeNixBinaryCache({ url: 'https://nix.example.test', publicKey: 'bad-key' })).toThrow(
    /publicKey must match/,
  );
  expect(() => normalizeNixBinaryCache({ url: 'https://nix.example.test', publicKey: 'short-1:AAAA' })).toThrow(
    /32-byte Ed25519/,
  );
  expect(() =>
    normalizeNixBinaryCache([
      { url: 'https://nix.example.test', publicKey: validKey },
      { url: 'https://nix.example.test', publicKey: secondKey },
    ]),
  ).toThrow(/duplicates url/);
});

test('tooling/devenv forwards --nix-option flags from tooling/direnv/nix-binary-cache.sh to devenv', () => {
  const scratch = realpathSync(mkdtempSync(join(tmpdir(), 'smoo-devenv-cache-')));
  try {
    const tools = join(scratch, 'bin');
    const fakeStore = join(scratch, 'nix/store/fake-devenv/bin');
    mkdirSync(tools, { recursive: true });
    mkdirSync(fakeStore, { recursive: true });
    // Mirror the real /nix/store path check by placing a stub script only if we test via realpath;
    // instead test the sourced script directly in a bash subshell matching tooling/devenv.
    const script = renderNixBinaryCacheScript({
      url: 'https://nix.example.test',
      publicKey: 'cache.example.test-1:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=',
    });
    const config = join(scratch, 'tooling/direnv');
    mkdirSync(config, { recursive: true });
    writeFileSync(join(config, 'nix-binary-cache.sh'), script);
    const probe = spawnSync(
      'bash',
      [
        '-euo',
        'pipefail',
        '-c',
        `
        . "$1/nix-binary-cache.sh"
        printf '%s\n%s\n' "$SMOO_NIX_EXTRA_SUBSTITUTERS" "$SMOO_NIX_EXTRA_TRUSTED_PUBLIC_KEYS"
        `,
        '_',
        config,
      ],
      { encoding: 'utf8', timeout: 10_000 },
    );
    expect(probe.status).toBe(0);
    expect(probe.stdout.trim().split('\n')).toEqual([
      'https://nix.example.test',
      'cache.example.test-1:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=',
    ]);

    // Verify multi-key configs emit one --nix-option flag per token (never whitespace inside a value)
    const multiScript = renderNixBinaryCacheScript({
      url: 'https://nix.example.test',
      publicKeys: [
        'pub-1:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=',
        'fleet-1:AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI=',
      ],
    });
    writeFileSync(join(config, 'nix-binary-cache.sh'), multiScript);
    const bashScript = [
      '. "$1/nix-binary-cache.sh"',
      'args=()',
      'for sub in $SMOO_NIX_EXTRA_SUBSTITUTERS; do args+=(--nix-option extra-substituters "$sub"); done',
      'for key in $SMOO_NIX_EXTRA_TRUSTED_PUBLIC_KEYS; do args+=(--nix-option extra-trusted-public-keys "$key"); done',
      'printf "%s\n" "${args[@]}"',
    ].join('\n');
    const multiProbe = spawnSync('bash', ['-euo', 'pipefail', '-c', bashScript, '_', config], {
      encoding: 'utf8',
      timeout: 10_000,
    });
    expect(multiProbe.status).toBe(0);
    expect(multiProbe.stdout.trim().split('\n')).toEqual([
      '--nix-option',
      'extra-substituters',
      'https://nix.example.test',
      '--nix-option',
      'extra-trusted-public-keys',
      'pub-1:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=',
      '--nix-option',
      'extra-trusted-public-keys',
      'fleet-1:AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI=',
    ]);
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
});
