import { expect, test } from 'bun:test';
import { spawnSync, type SpawnSyncReturns } from 'node:child_process';
import {
  chmodSync,
  existsSync,
  linkSync,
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
import type { PackageNixBinaryCacheConfig } from '../workspace-manifest.js';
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

function extractShellAssignment(script: string, variableName: string): string {
  const prefix = `${variableName}='`;
  for (const line of script.split('\n')) {
    if (line.startsWith(prefix) && line.endsWith("'")) {
      return line.slice(prefix.length, -1);
    }
  }
  return '';
}

type BrokerAuthScopeState =
  | { readonly kind: 'authenticated'; readonly token: string }
  | { readonly kind: 'unauthenticated'; readonly error: string };

function handleBrokerAuthScopeRequest(request: Request, state: BrokerAuthScopeState): Response {
  const url = new URL(request.url);
  if (url.pathname !== '/v1/auth-scope') {
    return Response.json({ ok: false, error: 'not_found' }, { status: 404 });
  }
  if (request.method !== 'GET') {
    return Response.json({ ok: false, error: 'method_not_allowed' }, { status: 405, headers: { allow: 'GET' } });
  }
  if (state.kind === 'unauthenticated') {
    return Response.json({ ok: false, error: state.error }, { status: 503 });
  }
  return Response.json({ ok: true, token: state.token }, { status: 200 });
}

interface DevenvWrapperRunOptions {
  readonly trustedUsers: string | null;
  readonly uid?: string;
  readonly user?: string;
  readonly groups?: string;
}

function withDevenvWrapperSandbox(
  run: (ctx: {
    readonly realStoreBinary: string;
    readonly hookPath: string;
    readonly baseCacheFlags: readonly string[];
    readonly runWrapper: (args: readonly string[], options: DevenvWrapperRunOptions) => SpawnSyncReturns<string>;
  }) => void,
): void {
  const scratch = realpathSync(mkdtempSync(join(tmpdir(), 'smoo-devenv-hook-')));
  try {
    const toolsWithNix = join(scratch, 'bin-with-nix');
    const toolsWithoutNix = join(scratch, 'bin-no-nix');
    mkdirSync(toolsWithNix);
    mkdirSync(toolsWithoutNix);

    const bashBin = Bun.which('bash');
    if (bashBin === null) throw new Error('bash must be on PATH');
    const realStoreBinary = realpathSync(bashBin);
    if (!realStoreBinary.startsWith('/nix/store/')) {
      throw new Error(`expected bash under /nix/store, got ${realStoreBinary}`);
    }

    const idShim = [
      '#!/usr/bin/env bash',
      'case "${1:-}" in',
      '  -u) printf "%s\\n" "${TEST_UID:-1000}" ;;',
      '  -un) printf "%s\\n" "${TEST_USER:-alice}" ;;',
      '  -Gn) printf "%s\\n" "${TEST_GROUPS:-users}" ;;',
      '  *) exit 1 ;;',
      'esac',
      '',
    ].join('\n');

    for (const dir of [toolsWithNix, toolsWithoutNix]) {
      for (const name of ['bash', 'dirname', 'realpath', 'which', 'sed', 'tr', 'grep']) {
        const executable = Bun.which(name);
        if (executable === null) throw new Error(`${name} must be on PATH`);
        symlinkSync(executable, join(dir, name));
      }
      symlinkSync(realStoreBinary, join(dir, 'devenv'));
      writeFileSync(join(dir, 'id'), idShim, { mode: 0o755 });
    }

    writeFileSync(
      join(toolsWithNix, 'nix'),
      [
        '#!/usr/bin/env bash',
        'if [ "$1" = "config" ] && [ "$2" = "show" ]; then',
        '  printf "trusted-users = %s\\n" "${TEST_TRUSTED_USERS:-}"',
        'fi',
        '',
      ].join('\n'),
      { mode: 0o755 },
    );

    const root = join(scratch, 'repo');
    const config = join(root, 'tooling/direnv');
    const wrapper = join(root, 'tooling/devenv');
    const hookPath = join(config, 'nix-post-build-hook.sh');
    const sub = 'https://nix.example.test';
    const key1 = 'pub-1:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=';
    const key2 = 'fleet-1:AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI=';
    const baseCacheFlags = [
      '--nix-option',
      'extra-substituters',
      sub,
      '--nix-option',
      'extra-trusted-public-keys',
      key1,
      '--nix-option',
      'extra-trusted-public-keys',
      key2,
    ];

    mkdirSync(config, { recursive: true });
    writeFileSync(wrapper, readFileSync(join(managedAssetsRoot, 'raw/tooling/devenv')), { mode: 0o755 });
    writeFileSync(join(config, 'devenv.nix'), '{}\n');
    writeFileSync(
      join(config, 'nix-binary-cache.sh'),
      renderNixBinaryCacheScript({
        url: sub,
        publicKeys: [key1, key2],
      }),
    );
    writeFileSync(hookPath, '#!/usr/bin/env bash\nexit 0\n', { mode: 0o755 });

    const runWrapper = (args: readonly string[], options: DevenvWrapperRunOptions) => {
      const toolDir = options.trustedUsers === null ? toolsWithoutNix : toolsWithNix;
      const user = options.user ?? 'alice';
      return spawnSync(
        join(toolDir, 'bash'),
        ['-c', 'exec() { printf "%s\\n" "$@"; exit 0; }; source "$0" "$@"', wrapper, ...args],
        {
          cwd: root,
          encoding: 'utf8',
          env: {
            PATH: toolDir,
            HOME: scratch,
            USER: user,
            TEST_UID: options.uid ?? '1000',
            TEST_USER: user,
            TEST_GROUPS: options.groups ?? 'users',
            ...(options.trustedUsers === null ? {} : { TEST_TRUSTED_USERS: options.trustedUsers }),
          },
          timeout: 10_000,
        },
      );
    };

    run({ realStoreBinary, hookPath, baseCacheFlags, runWrapper });
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
}

test('normalizeNixBinaryCache and renderNixBinaryCacheScript validate configs and emit token-safe shell assignments (zero-I/O table)', () => {
  const validKey = 'cache.example.test-1:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=';
  const secondKey = 'other.example.net-1:' + Buffer.alloc(32, 7).toString('base64');

  const validCases: readonly {
    readonly name: string;
    readonly input: PackageNixBinaryCacheConfig;
    readonly expectedEntries: readonly { readonly url: string; readonly publicKeys: readonly string[] }[];
    readonly expectedSubstituters: string;
    readonly expectedKeys: string;
  }[] = [
    {
      name: 'single substituter and single publicKey',
      input: { url: 'https://nix.example.test', publicKey: validKey },
      expectedEntries: [{ url: 'https://nix.example.test', publicKeys: [validKey] }],
      expectedSubstituters: 'https://nix.example.test',
      expectedKeys: validKey,
    },
    {
      name: 'single substituter with multiple publicKeys',
      input: { url: 'https://nix.example.test', publicKeys: [validKey, secondKey] },
      expectedEntries: [{ url: 'https://nix.example.test', publicKeys: [validKey, secondKey] }],
      expectedSubstituters: 'https://nix.example.test',
      expectedKeys: `${validKey} ${secondKey}`,
    },
    {
      name: 'multiple substituters preserve order without internal token whitespace',
      input: [
        { url: 'https://nix.example.test', publicKey: validKey },
        { url: 'https://nix2.example.test/public', publicKey: secondKey },
      ],
      expectedEntries: [
        { url: 'https://nix.example.test', publicKeys: [validKey] },
        { url: 'https://nix2.example.test/public', publicKeys: [secondKey] },
      ],
      expectedSubstituters: 'https://nix.example.test https://nix2.example.test/public',
      expectedKeys: `${validKey} ${secondKey}`,
    },
  ];

  for (const tc of validCases) {
    expect(normalizeNixBinaryCache(tc.input), tc.name).toEqual([...tc.expectedEntries]);
    const script = renderNixBinaryCacheScript(tc.input);
    const substituters = extractShellAssignment(script, 'SMOO_NIX_EXTRA_SUBSTITUTERS');
    const trustedKeys = extractShellAssignment(script, 'SMOO_NIX_EXTRA_TRUSTED_PUBLIC_KEYS');
    expect(substituters, tc.name).toBe(tc.expectedSubstituters);
    expect(trustedKeys, tc.name).toBe(tc.expectedKeys);
  }

  const invalidCases: readonly {
    readonly name: string;
    readonly input: PackageNixBinaryCacheConfig;
    readonly pattern: RegExp;
  }[] = [
    { name: 'empty array', input: [], pattern: /at least one/ },
    {
      name: 'trailing slash in URL',
      input: { url: 'https://nix.example.test/', publicKey: validKey },
      pattern: /trailing slash/,
    },
    {
      name: 'embedded URL credentials',
      input: { url: 'https://user:pass@nix.example.test', publicKey: validKey },
      pattern: /credential-free/,
    },
    {
      name: 'query string in URL',
      input: { url: 'https://nix.example.test?cache=1', publicKey: validKey },
      pattern: /credential-free/,
    },
    {
      name: 'missing key-name separator',
      input: { url: 'https://nix.example.test', publicKey: 'bad-key' },
      pattern: /publicKey must match/,
    },
    {
      name: 'short non-32-byte Ed25519 key',
      input: { url: 'https://nix.example.test', publicKey: 'short-1:AAAA' },
      pattern: /32-byte Ed25519/,
    },
    {
      name: 'duplicate URL entries',
      input: [
        { url: 'https://nix.example.test', publicKey: validKey },
        { url: 'https://nix.example.test', publicKey: secondKey },
      ],
      pattern: /duplicates url/,
    },
    {
      name: 'duplicate publicKey across entries',
      input: [
        { url: 'https://nix.example.test', publicKey: validKey },
        { url: 'https://nix2.example.test', publicKey: validKey },
      ],
      pattern: /duplicates publicKey/,
    },
  ];

  for (const tc of invalidCases) {
    expect(() => normalizeNixBinaryCache(tc.input), tc.name).toThrow(tc.pattern);
  }
});

test('tooling/devenv passes multi-key extra-substituters and gates post-build-hook across user, wildcard, @group, root, untrusted, and missing-nix cases', () => {
  withDevenvWrapperSandbox(({ realStoreBinary, hookPath, baseCacheFlags, runWrapper }) => {
    const withHookArgv = [realStoreBinary, ...baseCacheFlags, '--nix-option', 'post-build-hook', hookPath, 'version'];
    const withoutHookArgv = [realStoreBinary, ...baseCacheFlags, 'version'];

    const cases: readonly {
      readonly name: string;
      readonly options: DevenvWrapperRunOptions;
      readonly expectedArgv: readonly string[];
    }[] = [
      {
        name: 'trusted-users = root alice appends post-build-hook',
        options: { trustedUsers: 'root alice', uid: '1000', user: 'alice', groups: 'users' },
        expectedArgv: withHookArgv,
      },
      {
        name: 'trusted-users = * appends post-build-hook',
        options: { trustedUsers: '*', uid: '1000', user: 'alice', groups: 'users' },
        expectedArgv: withHookArgv,
      },
      {
        name: 'trusted-users = root @wheel matches @wheel via id -Gn and appends post-build-hook',
        options: { trustedUsers: 'root @wheel', uid: '1000', user: 'alice', groups: 'users wheel' },
        expectedArgv: withHookArgv,
      },
      {
        name: 'trusted-users = root @wheel omits post-build-hook when user lacks wheel group',
        options: { trustedUsers: 'root @wheel', uid: '1000', user: 'alice', groups: 'users' },
        expectedArgv: withoutHookArgv,
      },
      {
        name: 'trusted-users = root bob omits post-build-hook for untrusted user',
        options: { trustedUsers: 'root bob', uid: '1000', user: 'alice', groups: 'users' },
        expectedArgv: withoutHookArgv,
      },
      {
        name: 'nix absent from PATH does not assume trust for non-root user',
        options: { trustedUsers: null, uid: '1000', user: 'alice', groups: 'users wheel' },
        expectedArgv: withoutHookArgv,
      },
      {
        name: 'uid 0 (root) appends post-build-hook even when nix is absent from PATH',
        options: { trustedUsers: null, uid: '0', user: 'root', groups: 'root' },
        expectedArgv: withHookArgv,
      },
    ];

    for (const tc of cases) {
      const result = runWrapper(['version'], tc.options);
      expect(result.status, `${tc.name}: ${result.stderr}`).toBe(0);
      expect(result.stdout.trim().split('\n'), tc.name).toEqual([...tc.expectedArgv]);
    }
  });
});

test('tooling/devenv deduplicates caller-supplied --nix-option cache and post-build-hook flags and skips non-executable hooks', () => {
  withDevenvWrapperSandbox(({ realStoreBinary, hookPath, baseCacheFlags, runWrapper }) => {
    const dedupHook = runWrapper(['--nix-option', 'post-build-hook', '/custom/hook.sh', 'version'], {
      trustedUsers: 'root alice',
    });
    expect(dedupHook.status, dedupHook.stderr).toBe(0);
    expect(dedupHook.stdout.trim().split('\n')).toEqual([
      realStoreBinary,
      ...baseCacheFlags,
      '--nix-option',
      'post-build-hook',
      '/custom/hook.sh',
      'version',
    ]);

    const dedupCache = runWrapper(['--nix-option', 'extra-substituters', 'https://custom.cache.test', 'version'], {
      trustedUsers: 'root alice',
    });
    expect(dedupCache.status, dedupCache.stderr).toBe(0);
    expect(dedupCache.stdout.trim().split('\n')).toEqual([
      realStoreBinary,
      '--nix-option',
      'post-build-hook',
      hookPath,
      '--nix-option',
      'extra-substituters',
      'https://custom.cache.test',
      'version',
    ]);

    chmodSync(hookPath, 0o644);
    const nonExec = runWrapper(['version'], { trustedUsers: '*' });
    expect(nonExec.status, nonExec.stderr).toBe(0);
    expect(nonExec.stdout.trim().split('\n')).toEqual([realStoreBinary, ...baseCacheFlags, 'version']);
  });
});

test('nix-post-build-hook.sh fails open silently (exit 0, empty stdout/stderr) on missing auth, HTTP 503 and transport-refused UDS brokers, bad URL, and nonexistent OUT_PATHS', async () => {
  const scratch = realpathSync(mkdtempSync(join(tmpdir(), 'smoo-post-build-hook-')));
  const udsRoot = mkdtempSync(join(process.env.COWSHED_RUNTIME_LINK ?? tmpdir(), 'b-'));
  const closedUdsRoot = mkdtempSync(join(process.env.COWSHED_RUNTIME_LINK ?? tmpdir(), 'bc-'));
  let server: ReturnType<typeof Bun.serve> | undefined;
  let brokerServer: ReturnType<typeof Bun.serve> | undefined;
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

    const stateDir = join(udsRoot, 'smoothpeer');
    mkdirSync(stateDir, { recursive: true });
    const brokerSock = join(stateDir, 'broker.sock');
    const seenBrokerRequests: string[] = [];
    brokerServer = Bun.serve({
      unix: brokerSock,
      fetch(request) {
        const url = new URL(request.url);
        seenBrokerRequests.push(`${request.method} ${url.pathname}`);
        if (url.pathname !== '/v1/auth-scope') {
          return new Response('not found', { status: 404 });
        }
        return handleBrokerAuthScopeRequest(request, {
          kind: 'unauthenticated',
          error: 'broker_unauthenticated',
        });
      },
    });

    // Stopped Unix socket inode (S_IFSOCK on disk with no active listener) so curl --unix-socket
    // exercises ECONNREFUSED transport failure alongside the HTTP 503 JSON refusal above.
    const closedStateDir = join(closedUdsRoot, 'smoothpeer');
    mkdirSync(closedStateDir, { recursive: true });
    const transientSock = join(closedStateDir, 'transient.sock');
    const closedBrokerSock = join(closedStateDir, 'broker.sock');
    const transientServer = Bun.serve({
      unix: transientSock,
      fetch() {
        return new Response('unavailable', { status: 503 });
      },
    });
    linkSync(transientSock, closedBrokerSock);
    await transientServer.stop(true);
    expect(statSync(closedBrokerSock).isSocket()).toBe(true);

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
        name: 'unauthenticated UDS broker HTTP 503 /v1/auth-scope framing refusal',
        env: {
          HOME: scratch,
          XDG_STATE_HOME: udsRoot,
          OUT_PATHS: '/nonexistent',
        },
      },
      {
        name: 'refused UDS broker socket transport failure',
        env: {
          HOME: scratch,
          XDG_STATE_HOME: closedUdsRoot,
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
    expect(seenBrokerRequests).toEqual(['GET /v1/auth-scope']);
  } finally {
    await brokerServer?.stop(true);
    await server?.stop(true);
    rmSync(closedUdsRoot, { recursive: true, force: true });
    rmSync(udsRoot, { recursive: true, force: true });
    rmSync(scratch, { recursive: true, force: true });
  }
});

test('setup-devenv stages nix-post-build-hook.sh under RUNNER_TEMP so historical checkouts cannot delete it', () => {
  const action = readFileSync(join(managedAssetsRoot, 'templates/github/actions/setup-devenv/action.yml'), 'utf8');
  const bootstrap = readFileSync(join(managedAssetsRoot, 'raw/tooling/direnv/github-actions-bootstrap.sh'), 'utf8');
  expect(action).toContain('./tooling/direnv/github-actions-bootstrap.sh configure-nix-cache');
  expect(bootstrap).toContain('hook_path="$RUNNER_TEMP/smoo-nix-post-build-hook.sh"');
  expect(bootstrap).toContain('cp -L "$hook_src" "$hook_path"');
  expect(bootstrap).toContain('echo "post-build-hook = ${hook_path}" >> "$nix_conf"');
  expect(bootstrap).not.toContain('hook_path="$GITHUB_WORKSPACE/tooling/direnv/nix-post-build-hook.sh"');
});

test('nix-post-build-hook.sh uploads valid NAR and narinfo via both token file and live UDS /v1/auth-scope broker for zstd and bzip2', async () => {
  const scratch = realpathSync(mkdtempSync(join(tmpdir(), 'smoo-post-build-upload-')));
  const udsRoot = mkdtempSync(join(process.env.COWSHED_RUNTIME_LINK ?? tmpdir(), 'b-'));
  let server: ReturnType<typeof Bun.serve> | undefined;
  let brokerServer: ReturnType<typeof Bun.serve> | undefined;
  try {
    const config = join(scratch, 'tooling/direnv');
    const stubBin = join(config, '.devenv/profile/bin');
    mkdirSync(stubBin, { recursive: true });
    const hook = join(config, 'nix-post-build-hook.sh');
    writeFileSync(hook, readFileSync(join(managedAssetsRoot, 'raw/tooling/direnv/nix-post-build-hook.sh')), {
      mode: 0o755,
    });

    const storeHash = '0123456789abcdfghijklmnpqrsvwxyz';
    const fixtureOutPath = `${storeHash}-demo-pkg`;
    writeFileSync(join(scratch, fixtureOutPath), 'demo-store-entry\n');
    const rawNarPayload = 'nix-archive-1-payload-bytes-for-post-build-hook-upload-test\n';
    const expectedNarNix32 = '0a1b2c3d4e5f6g7h8i9j0k1l2m3n4p5q6r7s8v9w0x1y2z3a4b5c';
    const expectedFileNix32 = '1z2y3x4w5v6s7r8q9p0n1m2l3k4j5i6h7g8f9d0c1b2a3z4y5x6w';
    const refOne = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-dep-one';
    const refTwo = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-dep-two';

    // Stub `nix` placed in `${hook_dir}/.devenv/profile/bin` (first on the hook's PATH):
    // returns SRI narHash, null deriver, and two references; simulates real `nix hash convert --to nix32`
    // returning bare nix32 without the `sha256:` prefix.
    writeFileSync(
      join(stubBin, 'nix'),
      [
        '#!/bin/sh',
        'set -eu',
        'if [ "$1" = "path-info" ] && [ "$2" = "--json" ]; then',
        `  printf '[{"path":"%s","narHash":"sha256-47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=","narSize":%d,"deriver":null,"references":["/nix/store/${refOne}","/nix/store/${refTwo}"]}]\\n' "$3" ${Buffer.byteLength(rawNarPayload)}`,
        '  exit 0',
        'fi',
        'if [ "$1" = "hash" ] && [ "$2" = "convert" ]; then',
        `  printf '%s\\n' '${expectedNarNix32}'`,
        '  exit 0',
        'fi',
        'if [ "$1" = "store" ] && [ "$2" = "dump-path" ]; then',
        `  printf '%s\\n' 'nix-archive-1-payload-bytes-for-post-build-hook-upload-test'`,
        '  exit 0',
        'fi',
        'if [ "$1" = "hash" ] && [ "$2" = "file" ]; then',
        `  printf '%s\\n' '${expectedFileNix32}'`,
        '  exit 0',
        'fi',
        'exit 1',
      ].join('\n'),
      { mode: 0o755 },
    );

    // When the managed PATH does not ship a `zstd` binary (e.g. a minimal devenv shell),
    // install a Bun-backed RFC 8878 `zstd` shim inside `stubBin` so both hook compression
    // and test decompression resolve from the exact same managed PATH and still enforce
    // real zstd's refusal to overwrite an existing `-o` output file.
    if (Bun.which('zstd') === null) {
      writeFileSync(
        join(stubBin, 'zstd'),
        [
          `#!${process.execPath}`,
          'import { existsSync, readFileSync, writeFileSync } from "node:fs";',
          'const args = process.argv.slice(2);',
          'const outIdx = args.indexOf("-o");',
          'if (outIdx !== -1 && args[outIdx + 1] && existsSync(args[outIdx + 1])) process.exit(1);',
          'const input = readFileSync(0);',
          'const out = args.includes("-d") ? Bun.zstdDecompressSync(input) : Bun.zstdCompressSync(input);',
          'if (outIdx !== -1 && args[outIdx + 1]) writeFileSync(args[outIdx + 1], out);',
          'else process.stdout.write(out);',
          '',
        ].join('\n'),
        { mode: 0o755 },
      );
    }

    const managedPath = `${stubBin}:${process.env.PATH ?? '/usr/bin:/bin'}`;

    const tokenFile = join(scratch, 'token');
    writeFileSync(tokenFile, 'test-upload-token\n');

    const brokerDir = join(udsRoot, 'smoothpeer');
    mkdirSync(brokerDir, { recursive: true });
    const brokerSock = join(brokerDir, 'broker.sock');
    const seenBrokerRequests: string[] = [];
    brokerServer = Bun.serve({
      unix: brokerSock,
      fetch(request) {
        const url = new URL(request.url);
        seenBrokerRequests.push(`${request.method} ${url.pathname}`);
        if (url.pathname !== '/v1/auth-scope') {
          return new Response('not found', { status: 404 });
        }
        return handleBrokerAuthScopeRequest(request, {
          kind: 'authenticated',
          token: 'test-upload-token',
        });
      },
    });

    for (const mode of [
      {
        name: 'zstd',
        envCompression: 'zstd',
        ext: 'nar.zst',
        useBrokerSocket: false,
        decompress: ['zstd', '-d', '-c'] as const,
      },
      {
        name: 'bzip2',
        envCompression: 'bzip2',
        ext: 'nar.bz2',
        useBrokerSocket: true,
        decompress: ['bzip2', '-d', '-c'] as const,
      },
    ]) {
      const seenMethods: string[] = [];
      const uploads = new Map<string, { contentType: string | null; body: Uint8Array }>();
      server = Bun.serve({
        hostname: '127.0.0.1',
        port: 0,
        async fetch(request) {
          const url = new URL(request.url);
          seenMethods.push(`${request.method} ${url.pathname}`);
          if (request.headers.get('authorization') !== 'Bearer test-upload-token') {
            return new Response('unauthorized', { status: 401 });
          }
          if (request.method === 'HEAD') {
            return new Response(null, { status: 404 });
          }
          if (request.method === 'PUT') {
            const bytes = new Uint8Array(await request.arrayBuffer());
            uploads.set(url.pathname, {
              contentType: request.headers.get('content-type'),
              body: bytes,
            });
            return new Response('ok', { status: 200 });
          }
          return new Response('not found', { status: 404 });
        },
      });

      const proc = Bun.spawn([hook], {
        cwd: scratch,
        env: {
          PATH: managedPath,
          HOME: scratch,
          TMPDIR: scratch,
          SMOO_NIX_CACHE_URL: `http://127.0.0.1:${server.port}`,
          SMOO_NIX_CACHE_COMPRESSION: mode.envCompression,
          OUT_PATHS: fixtureOutPath,
          ...(mode.useBrokerSocket ? { XDG_STATE_HOME: udsRoot } : { SMOO_NIX_CACHE_TOKEN_FILE: tokenFile }),
        },
        stdout: 'pipe',
        stderr: 'pipe',
        stdin: 'ignore',
      });
      const [exitCode, stdout, stderr] = await Promise.all([
        proc.exited,
        new Response(proc.stdout).text(),
        new Response(proc.stderr).text(),
      ]);
      await server.stop(true);
      server = undefined;

      expect(exitCode, mode.name).toBe(0);
      expect(stdout, mode.name).toBe('');
      expect(stderr, mode.name).toBe('');

      const expectedNarPath = `/nar/${expectedFileNix32}.${mode.ext}`;
      const expectedNarinfoPath = `/${storeHash}.narinfo`;
      expect(seenMethods, mode.name).toEqual([
        `HEAD ${expectedNarinfoPath}`,
        `PUT ${expectedNarPath}`,
        `PUT ${expectedNarinfoPath}`,
      ]);

      const narUpload = uploads.get(expectedNarPath);
      expect(narUpload, `${mode.name} NAR upload`).toBeDefined();
      expect(narUpload?.contentType, mode.name).toBe('application/x-nix-nar');
      const decompressor = Bun.spawn([...mode.decompress], {
        env: { PATH: managedPath },
        stdin: narUpload?.body,
        stdout: 'pipe',
        stderr: 'pipe',
      });
      const [decompExit, decompStdout] = await Promise.all([
        decompressor.exited,
        new Response(decompressor.stdout).text(),
      ]);
      expect(decompExit, `${mode.name} decompress`).toBe(0);
      expect(decompStdout, `${mode.name} round-trip NAR`).toBe(rawNarPayload);

      const narinfoUpload = uploads.get(expectedNarinfoPath);
      expect(narinfoUpload, `${mode.name} narinfo upload`).toBeDefined();
      expect(narinfoUpload?.contentType, mode.name).toBe('text/x-nix-narinfo');
      const narinfoText = Buffer.from(narinfoUpload?.body ?? new Uint8Array()).toString('utf8');
      const lines = narinfoText.trimEnd().split('\n');
      expect(lines, mode.name).toEqual([
        `StorePath: ${fixtureOutPath}`,
        `URL: nar/${expectedFileNix32}.${mode.ext}?hash=${storeHash}`,
        `Compression: ${mode.name}`,
        `FileHash: sha256:${expectedFileNix32}`,
        `FileSize: ${String(narUpload?.body.byteLength ?? 0)}`,
        `NarHash: sha256:${expectedNarNix32}`,
        `NarSize: ${String(Buffer.byteLength(rawNarPayload))}`,
        `References: ${refOne} ${refTwo}`,
      ]);
      expect(narinfoText, `${mode.name} omits empty Deriver`).not.toContain('Deriver:');
    }
    expect(seenBrokerRequests).toEqual(['GET /v1/auth-scope']);
  } finally {
    await brokerServer?.stop(true);
    await server?.stop(true);
    rmSync(udsRoot, { recursive: true, force: true });
    rmSync(scratch, { recursive: true, force: true });
  }
});
