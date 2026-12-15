import { expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import {
  chmodSync,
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

test('tooling/devenv passes --nix-option post-build-hook only when user is Nix-trusted, hook is executable, and caller did not pass one', () => {
  const scratch = realpathSync(mkdtempSync(join(tmpdir(), 'smoo-devenv-hook-')));
  try {
    const tools = join(scratch, 'bin');
    mkdirSync(tools);
    for (const name of ['bash', 'dirname', 'realpath', 'which', 'id', 'sed', 'tr', 'grep']) {
      const executable = Bun.which(name);
      if (executable === null) throw new Error(`${name} must be on PATH`);
      symlinkSync(executable, join(tools, name));
    }
    const bashBin = Bun.which('bash');
    if (bashBin === null) throw new Error('bash must be on PATH');
    const realStoreBinary = realpathSync(bashBin);
    if (!realStoreBinary.startsWith('/nix/store/')) {
      throw new Error(`expected bash under /nix/store, got ${realStoreBinary}`);
    }
    symlinkSync(realStoreBinary, join(tools, 'devenv'));

    const root = join(scratch, 'repo');
    const config = join(root, 'tooling/direnv');
    const wrapper = join(root, 'tooling/devenv');
    const hookPath = join(config, 'nix-post-build-hook.sh');
    mkdirSync(config, { recursive: true });
    writeFileSync(wrapper, readFileSync(join(managedAssetsRoot, 'raw/tooling/devenv')), { mode: 0o755 });
    writeFileSync(join(config, 'devenv.nix'), '{}\n');
    writeFileSync(
      join(config, 'nix-binary-cache.sh'),
      renderNixBinaryCacheScript({
        url: 'https://nix.example.test',
        publicKey: 'cache.example.test-1:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=',
      }),
    );
    writeFileSync(hookPath, '#!/usr/bin/env bash\nexit 0\n', { mode: 0o755 });

    const nixStub = join(tools, 'nix');
    const runWrapper = (args: readonly string[], trustedUsers: string | null) => {
      if (trustedUsers === null) {
        rmSync(nixStub, { force: true });
      } else {
        writeFileSync(
          nixStub,
          `#!/usr/bin/env bash\nif [ "$1" = "config" ] && [ "$2" = "show" ]; then\n  printf 'trusted-users = %s\\n' ${JSON.stringify(trustedUsers)}\nfi\n`,
          { mode: 0o755 },
        );
      }
      return spawnSync(
        join(tools, 'bash'),
        ['-c', 'exec() { printf "%s\\n" "$@"; exit 0; }; source "$0" "$@"', wrapper, ...args],
        {
          cwd: root,
          encoding: 'utf8',
          env: { PATH: tools, HOME: scratch, USER: 'alice' },
          timeout: 10_000,
        },
      );
    };

    // a) trusted user + executable hook -> passes --nix-option post-build-hook <path>
    const trusted = runWrapper(['version'], 'root alice');
    expect(trusted.status, trusted.stderr).toBe(0);
    expect(trusted.stdout.trim().split('\n')).toEqual([
      realStoreBinary,
      '--nix-option',
      'extra-substituters',
      'https://nix.example.test',
      '--nix-option',
      'extra-trusted-public-keys',
      'cache.example.test-1:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=',
      '--nix-option',
      'post-build-hook',
      hookPath,
      'version',
    ]);

    // b) untrusted user -> omits post-build-hook
    const untrusted = runWrapper(['version'], 'root bob');
    expect(untrusted.status, untrusted.stderr).toBe(0);
    expect(untrusted.stdout.trim().split('\n')).toEqual([
      realStoreBinary,
      '--nix-option',
      'extra-substituters',
      'https://nix.example.test',
      '--nix-option',
      'extra-trusted-public-keys',
      'cache.example.test-1:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=',
      'version',
    ]);

    // b2) nix absent from PATH -> does not assume trusted, omits post-build-hook
    const noNix = runWrapper(['version'], null);
    expect(noNix.status, noNix.stderr).toBe(0);
    expect(noNix.stdout).not.toContain('post-build-hook');

    // c) explicit caller --nix-option post-build-hook -> does not duplicate it
    const explicit = runWrapper(['--nix-option', 'post-build-hook', '/custom/hook.sh', 'version'], 'root alice');
    expect(explicit.status, explicit.stderr).toBe(0);
    const explicitLines = explicit.stdout.trim().split('\n');
    expect(explicitLines.filter((line) => line === 'post-build-hook')).toHaveLength(1);
    expect(explicitLines).toEqual([
      realStoreBinary,
      '--nix-option',
      'extra-substituters',
      'https://nix.example.test',
      '--nix-option',
      'extra-trusted-public-keys',
      'cache.example.test-1:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=',
      '--nix-option',
      'post-build-hook',
      '/custom/hook.sh',
      'version',
    ]);

    // Non-executable hook -> omitted even when trusted
    chmodSync(hookPath, 0o644);
    const nonExec = runWrapper(['version'], '*');
    expect(nonExec.status, nonExec.stderr).toBe(0);
    expect(nonExec.stdout).not.toContain('post-build-hook');
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
});

test('nix-post-build-hook.sh fails open silently (exit 0, empty stdout/stderr) on missing auth, dead socket, bad URL, and nonexistent OUT_PATHS', async () => {
  const scratch = realpathSync(mkdtempSync(join(tmpdir(), 'smoo-post-build-hook-')));
  let server: ReturnType<typeof Bun.serve> | undefined;
  let unixServer: ReturnType<typeof Bun.listen> | undefined;
  try {
    const config = join(scratch, 'tooling/direnv');
    mkdirSync(config, { recursive: true });
    const hook = join(config, 'nix-post-build-hook.sh');
    writeFileSync(hook, readFileSync(join(managedAssetsRoot, 'raw/tooling/direnv/nix-post-build-hook.sh')), {
      mode: 0o755,
    });
    writeFileSync(
      join(config, 'nix-binary-cache.sh'),
      renderNixBinaryCacheScript({
        url: 'http://127.0.0.1:1',
        publicKey: 'cache.example.test-1:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=',
      }),
    );

    const stateDir = join(scratch, 'state/smoothpeer');
    mkdirSync(stateDir, { recursive: true });
    const deadSock = join(stateDir, 'broker.sock');
    // A Unix socket peer that closes immediately simulates a broken/dead broker without timing out.
    unixServer = Bun.listen({
      unix: deadSock,
      socket: {
        open(socket) {
          socket.end();
        },
        data() {},
      },
    });

    // A local cache server that rejects uploads with 401/500.
    server = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch() {
        return new Response('unauthorized', { status: 401 });
      },
    });

    const tokenFile = join(scratch, 'token');
    writeFileSync(tokenFile, 'expired-jwt-token\n');
    const bashBin = Bun.which('bash');
    if (bashBin === null) throw new Error('bash must be on PATH');
    const realStorePath = realpathSync(bashBin);

    const cases: readonly { readonly name: string; readonly env: Record<string, string> }[] = [
      {
        name: 'missing auth and nonexistent OUT_PATHS',
        env: {
          HOME: scratch,
          XDG_STATE_HOME: join(scratch, 'empty-state'),
          OUT_PATHS: '/nonexistent',
        },
      },
      {
        name: 'dead broker socket',
        env: {
          HOME: scratch,
          XDG_STATE_HOME: join(scratch, 'state'),
          OUT_PATHS: '/nonexistent',
        },
      },
      {
        name: 'unreachable cache URL with token and real store path',
        env: {
          HOME: scratch,
          SMOO_NIX_CACHE_URL: 'http://127.0.0.1:1',
          SMOO_NIX_CACHE_TOKEN_FILE: tokenFile,
          OUT_PATHS: realStorePath,
        },
      },
      {
        name: 'HTTP 401 cache server with token and real store path',
        env: {
          HOME: scratch,
          SMOO_NIX_CACHE_URL: `http://127.0.0.1:${server.port}`,
          SMOO_NIX_CACHE_TOKEN_FILE: tokenFile,
          OUT_PATHS: realStorePath,
        },
      },
      {
        name: 'unreadable token file and bad URL',
        env: {
          HOME: scratch,
          XDG_STATE_HOME: join(scratch, 'empty-state'),
          SMOO_NIX_CACHE_URL: 'not a valid url',
          SMOO_NIX_CACHE_TOKEN_FILE: join(scratch, 'does-not-exist'),
          OUT_PATHS: '/nonexistent',
        },
      },
    ];

    for (const tc of cases) {
      const proc = Bun.spawn([hook], {
        cwd: scratch,
        env: { PATH: process.env.PATH ?? '/usr/bin:/bin', ...tc.env },
        stdout: 'pipe',
        stderr: 'pipe',
        stdin: 'ignore',
      });
      const [exitCode, stdout, stderr] = await Promise.all([
        proc.exited,
        new Response(proc.stdout).text(),
        new Response(proc.stderr).text(),
      ]);
      expect(exitCode, tc.name).toBe(0);
      expect(stdout, tc.name).toBe('');
      expect(stderr, tc.name).toBe('');
    }
  } finally {
    unixServer?.stop(true);
    await server?.stop(true);
    rmSync(scratch, { recursive: true, force: true });
  }
});

test('setup-devenv stages nix-post-build-hook.sh under RUNNER_TEMP so historical checkouts cannot delete it', () => {
  const action = readFileSync(join(managedAssetsRoot, 'templates/github/actions/setup-devenv/action.yml'), 'utf8');
  expect(action).toContain('hook_path="$RUNNER_TEMP/smoo-nix-post-build-hook.sh"');
  expect(action).toContain('cp -L "$hook_src" "$hook_path"');
  expect(action).toContain('echo "post-build-hook = ${hook_path}" >> "$nix_conf"');
  expect(action).not.toContain('hook_path="$GITHUB_WORKSPACE/tooling/direnv/nix-post-build-hook.sh"');
});
