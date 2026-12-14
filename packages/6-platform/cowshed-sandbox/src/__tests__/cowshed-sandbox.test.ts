import { describe, expect, test } from 'bun:test';
import { createHash } from 'node:crypto';
import { mkdtempSync, readdirSync, readFileSync, rmSync, statSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  ABI_ERR_CONTAINS_NUL,
  ABI_ERR_NOT_ABSOLUTE,
  ABI_ERR_NOT_CANONICAL,
  ABI_ERR_OUT_OF_BOUNDS,
  ABI_OK,
  buildSandboxEnv,
  buildSpawnPlan,
  canonicalLexicalAbsolute,
  claimKernelPortBlock,
  compileLinuxProfile,
  COWSHED_ROOT,
  createEmptyGrants,
  createPortBlock,
  dedupeSortedPaths,
  defaultMountRoot,
  hardDenies,
  hexLower,
  isLexicallyCanonical,
  isMacosPortBlock,
  isPortBlock,
  LINUX_CONNECTOR_PORT,
  LINUX_SYSTEM_ROOTS,
  loaderOptions,
  MACOS_FIXTURE_PORT_MIN,
  MACOS_PORT_MAX,
  MACOS_PORT_MIN,
  MACOS_SANDBOX_EXEC,
  macosPortBlockCandidates,
  NEW_PORT_BLOCK_SIZE,
  outermostPaths,
  paths_intersect_utf8,
  pathsIntersect,
  PORT_ZERO_PRELOAD_CJS,
  PortBlockBitset,
  PROCESS_STATUS_EXEC,
  renderSeatbeltProfile,
  type SandboxConfig,
  serializeLinuxProfile,
  sha256,
  utf8Encode,
  validate_macos_port_block,
  validate_port_block,
  validate_sandbox_path_utf8,
  validateSandboxConfig,
  validateSandboxPath,
  workspaceRuntimeLink,
  writeProfileFileAtomic,
} from '../index.js';

function makeBaseConfig(overrides?: Partial<SandboxConfig>): SandboxConfig {
  const home = '/Users/tester';
  const mountRoot = defaultMountRoot(home);
  return {
    home,
    mountRoot,
    workspaceMount: `${mountRoot}/acme/widget/workspaces/raven/mount`,
    execTempDir: '/private/tmp/cowshed-raven',
    storeRoot: '/private/tmp/cowshed-raven-store',
    portBlock: { base: 40960, size: 16 },
    retainedPortBlocks: [],
    mode: 'read-write',
    grants: {
      read: ['/opt/shared', '/opt/shared'],
      write: ['/opt/output'],
      denyWrite: [],
      deny: [],
      egress: [{ host: 'example.com', ports: [443] }],
      loopbackAny: false,
    },
    allowedUnixSockets: ['/var/run/nix/daemon-socket/socket'],
    additionalDenies: [],
    ...overrides,
  };
}

function getErrnoCode(error: unknown): string | undefined {
  if (typeof error !== 'object' || error === null || !('code' in error)) {
    return undefined;
  }
  const { code } = error;
  return typeof code === 'string' ? code : undefined;
}

describe('Pure STS SHA-256 parity', () => {
  test('matches NIST vectors and node:crypto sha256 byte-for-byte', () => {
    for (const input of [
      '',
      'abc',
      'abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq',
      '/Users/tester/.cowshed/mnt/acme/widget/workspaces/raven/mount',
    ]) {
      const expected = createHash('sha256').update(input, 'utf8').digest('hex');
      const actual = hexLower(sha256(utf8Encode(input)), 32);
      expect(actual).toBe(expected);
    }
  });
});

describe('PortBlock grammar & PortBlockBitset (ctz32)', () => {
  test('validates power-of-two alignment and macOS range boundaries', () => {
    expect(MACOS_PORT_MIN).toBe(32768);
    expect(MACOS_PORT_MAX).toBe(49151);
    expect(MACOS_FIXTURE_PORT_MIN).toBe(45056);
    expect(NEW_PORT_BLOCK_SIZE).toBe(64);
    expect(LINUX_CONNECTOR_PORT).toBe(7644);

    expect(isPortBlock(32768, 64)).toBe(true);
    expect(isPortBlock(40960, 16)).toBe(true);
    expect(isPortBlock(40961, 64)).toBe(false);
    expect(isPortBlock(40960, 48)).toBe(false);
    expect(isPortBlock(40960, 1)).toBe(false);
    expect(isPortBlock(65536 - 64, 64)).toBe(true);
    expect(isPortBlock(65536 - 32, 64)).toBe(false);

    expect(isMacosPortBlock(MACOS_PORT_MIN, 64)).toBe(true);
    expect(isMacosPortBlock(MACOS_PORT_MAX - 63, 64)).toBe(true);
    expect(isMacosPortBlock(MACOS_PORT_MIN - 64, 64)).toBe(false);
    expect(isMacosPortBlock(MACOS_PORT_MAX + 1, 64)).toBe(false);

    const created = createPortBlock(40960, 64);
    expect(created.ok).toBe(true);
    const bad = createPortBlock(40962, 64);
    expect(bad.ok).toBe(false);
  });

  test('enumerates disjoint host and fixture candidates', () => {
    const hostBlocks = macosPortBlockCandidates('host');
    const fixtureBlocks = macosPortBlockCandidates('fixture');
    expect(hostBlocks.length).toBe(192);
    expect(fixtureBlocks.length).toBe(64);
    expect(hostBlocks[0]).toEqual({ base: MACOS_PORT_MIN, size: 64 });
    expect(hostBlocks[hostBlocks.length - 1]).toEqual({ base: MACOS_FIXTURE_PORT_MIN - 64, size: 64 });
    expect(fixtureBlocks[0]).toEqual({ base: MACOS_FIXTURE_PORT_MIN, size: 64 });
    expect(fixtureBlocks[fixtureBlocks.length - 1]).toEqual({ base: MACOS_PORT_MAX - 63, size: 64 });
  });

  test('PortBlockBitset allocates, releases, and exhausts in O(1) via ctz32', () => {
    const bits = new PortBlockBitset(64);
    expect(bits.occupiedCount()).toBe(0);
    expect(bits.allocateFirstFree()).toBe(0);
    expect(bits.allocateFirstFree()).toBe(1);
    expect(bits.allocateLastFree()).toBe(63);
    expect(bits.isOccupied(0)).toBe(true);
    expect(bits.isOccupied(1)).toBe(true);
    expect(bits.isOccupied(63)).toBe(true);
    expect(bits.occupiedCount()).toBe(3);

    expect(bits.release(0)).toBe(true);
    expect(bits.release(0)).toBe(false);
    expect(bits.allocateFirstFree()).toBe(0);

    const small = new PortBlockBitset(35);
    for (let i = 0; i < 35; i += 1) {
      expect(small.allocateFirstFree()).toBe(i);
    }
    expect(small.allocateFirstFree()).toBe(-1);
    expect(small.allocateLastFree()).toBe(-1);
    expect(small.release(34)).toBe(true);
    expect(small.allocateLastFree()).toBe(34);
  });

  test('claimKernelPortBlock returns disjoint blocks and holds base anchor until release', async () => {
    const firstRes = await claimKernelPortBlock('fixture', { size: 16 });
    expect(firstRes.ok).toBe(true);
    if (!firstRes.ok) return;
    const first = firstRes.value;

    const secondRes = await claimKernelPortBlock('fixture', { size: 16 });
    expect(secondRes.ok).toBe(true);
    if (!secondRes.ok) {
      await first.release();
      return;
    }
    const second = secondRes.value;

    try {
      expect(first.block.base).not.toBe(second.block.base);
      const anchorErr = await new Promise<string | undefined>((resolve) => {
        const probe = createServer();
        probe.once('error', (error) => resolve(getErrnoCode(error)));
        probe.once('listening', () => {
          probe.close(() => resolve(undefined));
        });
        probe.listen({ host: '127.0.0.1', port: first.block.base, exclusive: true });
      });
      expect(anchorErr).toBe('EADDRINUSE');

      const serviceBound = await new Promise<boolean>((resolve) => {
        const svc = createServer();
        svc.once('error', () => resolve(false));
        svc.once('listening', () => {
          svc.close(() => resolve(true));
        });
        svc.listen({ host: '127.0.0.1', port: first.block.base + 1, exclusive: true });
      });
      expect(serviceBound).toBe(true);
    } finally {
      await second.release();
      await first.release();
    }

    const reboundAfterRelease = await new Promise<boolean>((resolve) => {
      const probe = createServer();
      probe.once('error', () => resolve(false));
      probe.once('listening', () => {
        probe.close(() => resolve(true));
      });
      probe.listen({ host: '127.0.0.1', port: first.block.base, exclusive: true });
    });
    expect(reboundAfterRelease).toBe(true);
  });
});

describe('Paths, sorted dedupe, hard denies, and policy validation', () => {
  test('canonicalLexicalAbsolute, isLexicallyCanonical, pathsIntersect, and dedupeSortedPaths', () => {
    expect(canonicalLexicalAbsolute('/a/b/../c/./d/')).toBe('/a/c/d');
    expect(canonicalLexicalAbsolute('/a/../../b')).toBeNull();
    expect(canonicalLexicalAbsolute('relative/path')).toBeNull();
    expect(isLexicallyCanonical('/a/b/c')).toBe(true);
    expect(isLexicallyCanonical('/')).toBe(true);
    expect(isLexicallyCanonical('/a/b/')).toBe(false);
    expect(isLexicallyCanonical('/a//b')).toBe(false);
    expect(isLexicallyCanonical('/a/../b')).toBe(false);

    expect(pathsIntersect('/a/b', '/a/b/c')).toBe(true);
    expect(pathsIntersect('/a/b/c', '/a/b')).toBe(true);
    expect(pathsIntersect('/a/b', '/a/bc')).toBe(false);

    expect(dedupeSortedPaths(['/z', '/a/b', '/a', '/a/b', '/m'])).toEqual(['/a', '/a/b', '/m', '/z']);

    const mount = '/Users/tester/.cowshed/mnt/acme/widget/workspaces/raven/mount';
    const expectedHex = createHash('sha256').update(mount, 'utf8').digest('hex').slice(0, 12);
    const link = workspaceRuntimeLink(mount);
    expect(link).toBe(`/tmp/cs-${expectedHex}`);
    expect(workspaceRuntimeLink('/Users/tester/.cowshed/mnt/acme/widget/workspaces/wren/mount')).not.toBe(link);
  });

  test('GrantIntersectsDeny rejects read and write grants intersecting hard denies from either side', () => {
    const cases: readonly [string, string][] = [
      ['/Users/tester', '/Users/tester/.aws'],
      ['/Users/tester/.ssh', '/Users/tester/.ssh'],
      ['/Users/tester/.ssh/id_ed25519', '/Users/tester/.ssh'],
      ['/Users/tester/.cargo/credentials.toml', '/Users/tester/.cargo/credentials.toml'],
      ['/Users/tester/.cowshed', '/Users/tester/.cowshed/mnt'],
      ['/Users/tester/.cowshed/mnt/acme/widget/workspaces/wren/mount', '/Users/tester/.cowshed/mnt'],
      ['/private', COWSHED_ROOT],
      ['/private/cowshed/store/run', COWSHED_ROOT],
    ];

    for (const [grantPath, expectedDeny] of cases) {
      for (const isWrite of [false, true]) {
        const cfg = makeBaseConfig({
          grants: {
            ...createEmptyGrants(),
            read: isWrite ? [] : [grantPath],
            write: isWrite ? [grantPath] : [],
          },
        });
        const res = validateSandboxConfig(cfg);
        expect(res.ok).toBe(false);
        if (!res.ok) {
          expect(res.error.code).toBe('GrantIntersectsDeny');
          if (res.error.code === 'GrantIntersectsDeny') {
            expect(res.error.grant).toBe(grantPath);
            expect(res.error.deny).toBe(expectedDeny);
          }
        }
      }
    }
  });

  test('rejects invalid workspace-relative deny traversals and non-canonical paths', () => {
    for (const badRel of ['', '/abs', '../escape', 'a/../b', './x', 'a//b', 'a/']) {
      const cfg = makeBaseConfig({
        grants: {
          ...createEmptyGrants(),
          deny: [badRel],
        },
      });
      const res = validateSandboxConfig(cfg);
      expect(res.ok).toBe(false);
      if (!res.ok) {
        expect(res.error.code).toBe('InvalidPath');
      }
    }
    const nulRes = validateSandboxPath('/tmp/bad\0path');
    expect(nulRes.ok).toBe(false);
  });

  test('hardDenies includes COWSHED_ROOT, mountRoot, secrets, and additionalDenies sorted', () => {
    const res = hardDenies('/Users/tester', '/Users/tester/.cowshed/mnt', ['/srv/secret-project']);
    expect(res.ok).toBe(true);
    if (!res.ok) return;
    expect(res.value).toContain(COWSHED_ROOT);
    expect(res.value).toContain('/Users/tester/.cowshed/mnt');
    expect(res.value).toContain('/Users/tester/.ssh');
    expect(res.value).toContain('/Users/tester/.cargo/credentials.toml');
    expect(res.value).toContain('/srv/secret-project');
  });
});

describe('4-layer macOS Seatbelt SBPL renderer', () => {
  test('enforces strict 4-layer ordering, file-read-data & process-exec twins, and terminal denies', () => {
    const cfg = makeBaseConfig({
      additionalDenies: ['/srv/project-root'],
      grants: {
        read: ['/opt/shared'],
        write: ['/opt/output'],
        denyWrite: ['.git/hooks'],
        deny: ['secrets/local.env'],
        egress: [],
        loopbackAny: false,
      },
    });
    const rendered = renderSeatbeltProfile(cfg, 'executed-child');
    expect(rendered.ok).toBe(true);
    if (!rendered.ok) return;

    const text = rendered.value.text;
    const lines = text.trim().split('\n');

    expect(lines[0]).toBe('(version 1)');
    expect(lines[1]).toBe('(deny default)');
    expect(lines[2]).toBe('(deny file-link)');
    expect(text).toContain(PROCESS_STATUS_EXEC);
    expect(text).toContain('(allow mach-lookup (global-name "com.apple.FSEvents"))');
    expect(text).toContain('(allow mach-lookup (global-name "com.apple.system.opendirectoryd.libinfo"))');
    expect(text).not.toContain('com.apple.bsd.dirhelper');
    expect(text).toContain(
      '(allow ipc-posix-shm-write-create ipc-posix-shm-write-unlink (ipc-posix-name-prefix "/ctm-"))',
    );

    for (let i = 0; i < lines.length; i += 1) {
      const line = lines[i];
      const splitIdx = line.indexOf(' (');
      if (splitIdx < 0) continue;
      const ops = line.slice(0, splitIdx);
      const spIdx = ops.indexOf(' ');
      if (spIdx < 0) continue;
      const effect = ops.slice(0, spIdx);
      const names = ops.slice(spIdx + 1).split(' ');
      if (names.includes('file-read*')) {
        const filters = line.slice(splitIdx + 2);
        expect(lines[i + 1]).toBe(`${effect} file-read-data (${filters}`);
        expect(lines[i + 2]).toBe(`${effect} process-exec (${filters}`);
      }
    }

    const idxBroadAllow = text.indexOf('(allow file-read-data (subpath "/"))');
    const idxHomeDeny = text.indexOf('(deny file-read* (subpath "/Users/tester"))');
    const idxUserReadGrant = text.indexOf('(allow file-read* (subpath "/opt/shared"))');
    const idxLayer2Cowshed = text.indexOf('(deny file-read* file-write* (subpath "/private/cowshed"))');
    const idxLayer2Mount = text.indexOf('(deny file-read* file-write* (subpath "/Users/tester/.cowshed/mnt"))');
    const idxLayer3Workspace = text.indexOf(`(allow file-read* (subpath "${cfg.workspaceMount}"))`);
    const idxLayer3PolicyDeny = text.indexOf(
      '(deny file-read* file-write* (literal "/srv/project-root") (subpath "/srv/project-root"))',
    );
    const idxLayer3ExecTmp = text.indexOf(`(allow file-read* (subpath "${cfg.execTempDir}"))`);
    const idxLayer3Fixtures = text.indexOf(
      '(allow file-read* file-write* (regex #"^/private/tmp/cx[0-9]+-[A-Za-z0-9][A-Za-z0-9](/|$)") (literal "/private/tmp/cxsweep.lock"))',
    );
    const idxLayer4SshDeny = text.indexOf(
      '(deny file-read* file-write* (literal "/Users/tester/.ssh") (subpath "/Users/tester/.ssh"))',
    );
    const idxLayer4JobNarrow = text.indexOf(
      `(deny file-write* (literal "${cfg.workspaceMount}/.cowshed/job") (subpath "${cfg.workspaceMount}/.cowshed/job"))`,
    );

    expect(idxBroadAllow).toBeGreaterThan(-1);
    expect(idxHomeDeny).toBeGreaterThan(idxBroadAllow);
    expect(idxUserReadGrant).toBeGreaterThan(idxHomeDeny);
    expect(idxLayer2Cowshed).toBeGreaterThan(idxUserReadGrant);
    expect(idxLayer2Mount).toBeGreaterThan(idxLayer2Cowshed);
    expect(idxLayer3Workspace).toBeGreaterThan(idxLayer2Mount);
    expect(idxLayer3PolicyDeny).toBeGreaterThan(idxLayer3Workspace);
    expect(idxLayer3ExecTmp).toBeGreaterThan(idxLayer3PolicyDeny);
    expect(idxLayer3Fixtures).toBeGreaterThan(idxLayer3ExecTmp);
    expect(idxLayer4SshDeny).toBeGreaterThan(idxLayer3Fixtures);
    expect(idxLayer4JobNarrow).toBeGreaterThan(idxLayer4SshDeny);

    const afterSecrets = text.slice(idxLayer4SshDeny);
    expect(afterSecrets).not.toContain('(allow ');

    expect(text).not.toContain('(allow network-outbound (remote tcp "localhost:*"))');
    expect(text).toContain('(allow network-outbound (remote tcp "localhost:40960"))');
    expect(text).toContain('(allow network-outbound (remote tcp "localhost:40975"))');
    expect(text).not.toContain('(allow network-outbound (remote tcp "localhost:40976"))');

    expect(text).toContain(`(local unix-socket (path-prefix "${cfg.workspaceMount}/"))`);
    expect(text).toContain(`(local unix-socket (path-prefix "${cfg.execTempDir}/"))`);
  });

  test('read-only mode omits workspace write and workspace unix-socket; git-discovery-git-only drops exec twins', () => {
    const roCfg = makeBaseConfig({ mode: 'read-only' });
    const roRes = renderSeatbeltProfile(roCfg, 'executed-child');
    expect(roRes.ok).toBe(true);
    if (!roRes.ok) return;
    expect(roRes.value.text).not.toContain(`(allow file-write* (subpath "${roCfg.workspaceMount}"))`);
    expect(roRes.value.text).not.toContain(`(local unix-socket (path-prefix "${roCfg.workspaceMount}/"))`);

    const gitOnly = renderSeatbeltProfile(roCfg, 'git-discovery-git-only');
    expect(gitOnly.ok).toBe(true);
    if (!gitOnly.ok) return;
    expect(gitOnly.value.text).not.toContain(PROCESS_STATUS_EXEC);
    expect(gitOnly.value.text).toContain('(allow process-exec (literal "/var/select/developer_dir/usr/bin/git"))');
    expect(gitOnly.value.text).not.toContain('(allow process-exec (subpath "/usr"))');
  });

  test('loopbackAny emits wildcard localhost outbound rule', () => {
    const cfg = makeBaseConfig({
      grants: { ...createEmptyGrants(true) },
    });
    const res = renderSeatbeltProfile(cfg, 'executed-child');
    expect(res.ok).toBe(true);
    if (!res.ok) return;
    expect(res.value.text).toContain('(allow network-outbound (remote tcp "localhost:*"))');
    expect(res.value.text).not.toContain('(allow network-outbound (remote tcp "localhost:40960"))');
  });
});

describe('Linux Landlock profile compiler', () => {
  test('compiles union-only rules, outermostPaths, and deterministic JSON', () => {
    expect(outermostPaths(['/w/a/b', '/w/a', '/w/c', '/w/a/b/d', '/w/a'])).toEqual(['/w/a', '/w/c']);

    const cfg = makeBaseConfig({
      grants: {
        read: ['/opt/shared', '/opt/shared'],
        write: ['/opt/output'],
        deny: ['secrets', 'secrets/nested'],
        denyWrite: ['secrets/ignored', 'locked/file'],
        egress: [],
        loopbackAny: false,
      },
    });
    const res = compileLinuxProfile(cfg, 'executed-child');
    expect(res.ok).toBe(true);
    if (!res.ok) return;
    const profile = res.value;
    expect(profile.exec).toBe('follows-read');
    for (const root of LINUX_SYSTEM_ROOTS) {
      expect(profile.rules.some((r) => r.path === root && r.scope === 'subtree' && r.access === 'read')).toBe(true);
    }
    expect(
      profile.rules.some((r) => r.path === cfg.workspaceMount && r.scope === 'subtree' && r.access === 'read-write'),
    ).toBe(true);
    expect(profile.deny).toEqual([`${cfg.workspaceMount}/secrets`]);
    expect(profile.deny_write).toEqual([`${cfg.workspaceMount}/locked/file`]);
    expect(profile.masks).toEqual(['/private/tmp/cowshed-raven-store/run']);

    const json1 = serializeLinuxProfile(profile);
    const json2 = serializeLinuxProfile(profile);
    expect(json1).toBe(json2);
    expect(json1.startsWith('{"build":"')).toBe(true);
    expect(json1).toContain(`{"path":"${cfg.workspaceMount}","scope":"subtree","access":"read-write"}`);
  });

  test('refuses capability subtree enclosing a protected secret (Landlock has no deny)', () => {
    const cfg = makeBaseConfig({
      capabilityGrants: [{ path: '/Users/tester/.cargo', scope: 'subtree', access: 'read' }],
    });
    const res = compileLinuxProfile(cfg, 'executed-child');
    expect(res.ok).toBe(false);
    if (!res.ok) {
      expect(res.error.code).toBe('GrantIntersectsDeny');
      if (res.error.code === 'GrantIntersectsDeny') {
        expect(res.error.grant).toBe('/Users/tester/.cargo');
        expect(res.error.deny).toBe('/Users/tester/.cargo/config');
      }
    }
  });
});

describe('port-zero.cjs preload, clean env scrubbing, spawn plan, and atomic profile store', () => {
  test('loaderOptions accepts safe paths and refuses whitespace, quotes, backslash, NUL, empty', () => {
    expect(PORT_ZERO_PRELOAD_CJS).toContain("Symbol.for('cowshed.portZero')");
    expect(PORT_ZERO_PRELOAD_CJS).toContain('COWSHED_PORT_BASE');
    expect(PORT_ZERO_PRELOAD_CJS).toContain('COWSHED_PORT_BLOCK_SIZE');

    const okRes = loaderOptions('/w/.cowshed/port-zero.cjs');
    expect(okRes.ok).toBe(true);
    if (okRes.ok) {
      expect(okRes.value).toEqual([
        ['NODE_OPTIONS', '--require=/w/.cowshed/port-zero.cjs'],
        ['BUN_OPTIONS', '--preload=/w/.cowshed/port-zero.cjs'],
      ]);
    }
    for (const bad of ['', '/w s/p.cjs', '/w\t/p.cjs', '/w"/p.cjs', "/w'/p.cjs", '/w\\/p.cjs', '/w\0/p.cjs']) {
      const badRes = loaderOptions(bad);
      expect(badRes.ok).toBe(false);
      if (!badRes.ok) {
        expect(badRes.error.code).toBe('UnsafeLoaderPath');
      }
    }
  });

  test('buildSandboxEnv scrubs ambient CI/SSH/tokens and injects isolated paths, port block, and preload', () => {
    const envRes = buildSandboxEnv({
      home: '/private/tmp/sbx/state/home',
      tmpDir: '/private/tmp/sbx/state/tmp',
      portBlock: { base: 45056, size: 64 },
      preloadPath: '/private/tmp/sbx/state/port-zero.cjs',
      inheritedEnv: [
        { key: 'CI', value: 'true' },
        { key: 'SSH_AUTH_SOCK', value: '/tmp/agent.sock' },
        { key: 'ANTHROPIC_API_KEY', value: 'sk-ant-secret' },
        { key: 'DYLD_INSERT_LIBRARIES', value: '/evil.dylib' },
        { key: 'GIT_CONFIG_PARAMETERS', value: "'core.sshCommand=evil'" },
        { key: 'SAFE_USER_VAR', value: 'kept' },
      ],
      extraEnv: [{ key: 'NODE_OPTIONS', value: '--max-old-space-size=2048' }],
    });
    expect(envRes.ok).toBe(true);
    if (!envRes.ok) return;

    const lookup = (k: string): string | undefined => envRes.value.find((e) => e.key === k)?.value;
    expect(lookup('CI')).toBeUndefined();
    expect(lookup('SSH_AUTH_SOCK')).toBeUndefined();
    expect(lookup('ANTHROPIC_API_KEY')).toBeUndefined();
    expect(lookup('DYLD_INSERT_LIBRARIES')).toBeUndefined();
    expect(lookup('GIT_CONFIG_PARAMETERS')).toBeUndefined();
    expect(lookup('SAFE_USER_VAR')).toBe('kept');
    expect(lookup('HOME')).toBe('/private/tmp/sbx/state/home');
    expect(lookup('TMPDIR')).toBe('/private/tmp/sbx/state/tmp');
    expect(lookup('GIT_CONFIG_GLOBAL')).toBe('/dev/null');
    expect(lookup('GIT_CONFIG_NOSYSTEM')).toBe('1');
    expect(lookup('GIT_ATTR_NOSYSTEM')).toBe('1');
    expect(lookup('COWSHED_PORT_BASE')).toBe('45056');
    expect(lookup('COWSHED_PORT_BLOCK_SIZE')).toBe('64');
    expect(lookup('NODE_OPTIONS')).toBe('--max-old-space-size=2048 --require=/private/tmp/sbx/state/port-zero.cjs');
    expect(lookup('BUN_OPTIONS')).toBe('--preload=/private/tmp/sbx/state/port-zero.cjs');
  });

  test('buildSpawnPlan formats darwin sandbox-exec and linux named launcher arguments', () => {
    const macPlan = buildSpawnPlan({
      platform: 'darwin',
      profilePath: '/private/tmp/run/profiles/abc.sb',
      program: '/usr/bin/env',
      args: ['node', '-v'],
    });
    expect(macPlan.ok).toBe(true);
    if (macPlan.ok) {
      expect(macPlan.value).toEqual({
        program: MACOS_SANDBOX_EXEC,
        args: ['-f', '/private/tmp/run/profiles/abc.sb', '--', '/usr/bin/env', 'node', '-v'],
      });
    }

    const linPlan = buildSpawnPlan({
      platform: 'linux',
      profilePath: '/tmp/run/profiles/abc.sb',
      program: '/usr/bin/env',
      args: ['bun', '--version'],
      linuxLauncherPath: '/opt/bin/cowshed-sandbox-exec',
      buildVolume: '/mnt/build/0123',
    });
    expect(linPlan.ok).toBe(true);
    if (linPlan.ok) {
      expect(linPlan.value).toEqual({
        program: '/opt/bin/cowshed-sandbox-exec',
        args: [
          '-D',
          'BUILD_VOLUME=/mnt/build/0123',
          '-f',
          '/tmp/run/profiles/abc.sb',
          '--',
          '/usr/bin/env',
          'bun',
          '--version',
        ],
      });
    }
  });

  test('writeProfileFileAtomic writes mode 0o400 SHA-256 content-addressed file with no staging leftovers', () => {
    const dir = mkdtempSync(join(tmpdir(), 'cowshed-sbx-prof-'));
    try {
      const profileDir = join(dir, 'run', 'profiles');
      const sbpl = '(version 1)\n(deny default)\n';
      const first = writeProfileFileAtomic(profileDir, sbpl);
      expect(first.ok).toBe(true);
      if (!first.ok) return;

      const expectedHex = createHash('sha256').update(sbpl, 'utf8').digest('hex');
      expect(first.value.digestHex).toBe(expectedHex);
      expect(readFileSync(first.value.path, 'utf8')).toBe(sbpl);
      expect(statSync(first.value.path).mode & 0o777).toBe(0o400);

      const second = writeProfileFileAtomic(profileDir, sbpl);
      expect(second.ok).toBe(true);
      if (second.ok) {
        expect(second.value.path).toBe(first.value.path);
      }

      const entries = readdirSync(profileDir);
      expect(entries).toEqual([`${first.value.digestHex}.sb`]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('Pure STS ABI exports (cowshed_sandbox_abi)', () => {
  test('validate_port_block, validate_sandbox_path_utf8, and paths_intersect_utf8 match pure TS', () => {
    expect(validate_port_block(32768, 64)).toBe(1);
    expect(validate_port_block(32769, 64)).toBe(0);
    expect(validate_port_block(32768, 48)).toBe(0);
    expect(validate_macos_port_block(45056, 64)).toBe(1);
    expect(validate_macos_port_block(1024, 64)).toBe(0);

    const okPath = utf8Encode('/Users/tester/work');
    expect(validate_sandbox_path_utf8(okPath, 0, okPath.length)).toBe(ABI_OK);
    const relPath = utf8Encode('relative/path');
    expect(validate_sandbox_path_utf8(relPath, 0, relPath.length)).toBe(ABI_ERR_NOT_ABSOLUTE);
    const dotDot = utf8Encode('/a/../b');
    expect(validate_sandbox_path_utf8(dotDot, 0, dotDot.length)).toBe(ABI_ERR_NOT_CANONICAL);
    const nulPath = utf8Encode('/a/\0b');
    expect(validate_sandbox_path_utf8(nulPath, 0, nulPath.length)).toBe(ABI_ERR_CONTAINS_NUL);
    expect(validate_sandbox_path_utf8(okPath, 0, okPath.length + 1)).toBe(ABI_ERR_OUT_OF_BOUNDS);

    const left = utf8Encode('/Users/tester/.ssh');
    const rightChild = utf8Encode('/Users/tester/.ssh/id_ed25519');
    const rightSibling = utf8Encode('/Users/tester/.ssh-other');
    expect(paths_intersect_utf8(left, 0, left.length, rightChild, 0, rightChild.length)).toBe(1);
    expect(paths_intersect_utf8(rightChild, 0, rightChild.length, left, 0, left.length)).toBe(1);
    expect(paths_intersect_utf8(left, 0, left.length, rightSibling, 0, rightSibling.length)).toBe(0);
  });
});
