import { describe, expect, test } from 'bun:test';
import { createHash } from 'node:crypto';
import { createServer } from 'node:net';
import {
  canonicalLexicalAbsolute,
  claimKernelPortBlock,
  compareStringsUtf8,
  compareUtf8Bytes,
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
  isStrippedAmbientEnvKey,
  LINUX_CONNECTOR_PORT,
  MACOS_FIXTURE_PORT_MIN,
  MACOS_PORT_MAX,
  MACOS_PORT_MIN,
  macosPortBlockCandidates,
  NEW_PORT_BLOCK_SIZE,
  pathsIntersect,
  PortBlockBitset,
  type SandboxConfig,
  sha256,
  STRIPPED_AMBIENT_ENV_KEYS,
  STRIPPED_AMBIENT_ENV_PREFIXES,
  utf8Encode,
  validateSandboxConfig,
  validateSandboxPath,
  workspaceRuntimeLink,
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

describe('Wave 78: zero-alloc UTF-8 scalar comparator, streaming SHA-256 block boundaries, and O(1) env jump table', () => {
  test('compareStringsUtf8 matches compareUtf8Bytes(utf8Encode(a), utf8Encode(b)) across astral pairs, U+E000..U+FFFF, and lone surrogates', () => {
    const samples = [
      '',
      '/',
      '/a',
      '/a-b',
      '/a.txt',
      '/a/b',
      'alpha',
      'alpha0',
      '\u007f',
      '\u0080',
      '\u07ff',
      '\u0800',
      '\ud7ff',
      '\ue000',
      '\ufffd',
      '\uffff',
      '\ud83d\ude00', // U+1F600 astral pair (sorts AFTER U+E000..U+FFFF in UTF-8, BEFORE in UTF-16!)
      '\ud800\udc00', // U+10000
      '\udbff\udfff', // U+10FFFF
      '\ud800x', // unpaired high surrogate -> U+FFFD
      '\ud800', // trailing unpaired high surrogate -> U+FFFD
      '\udc00', // unpaired low surrogate
      'prefix-\ue000-tail',
      'prefix-\ud83d\ude00-tail',
    ];
    for (const a of samples) {
      for (const b of samples) {
        const expected = compareUtf8Bytes(utf8Encode(a), utf8Encode(b));
        expect(compareStringsUtf8(a, b)).toBe(expected);
      }
    }
  });

  test('streaming sha256 matches node:crypto across every 64-byte padding boundary (0..520 and 4096 bytes)', () => {
    for (const len of [
      0, 1, 2, 54, 55, 56, 57, 62, 63, 64, 65, 118, 119, 120, 121, 127, 128, 129, 255, 256, 512, 520, 4096,
    ]) {
      const buf = new Uint8Array(len);
      for (let i = 0; i < len; i++) buf[i] = (i * 131 + 17) & 0xff;
      const got = hexLower(sha256(buf), 32);
      const want = createHash('sha256').update(buf).digest('hex');
      expect(got).toBe(want);
    }
  });

  test('isStrippedAmbientEnvKey O(1) jump table matches linear specification across all exact keys, prefixes, and near-misses', () => {
    const linearOracle = (k: string): boolean =>
      STRIPPED_AMBIENT_ENV_KEYS.includes(k) || STRIPPED_AMBIENT_ENV_PREFIXES.some((p) => k.startsWith(p));
    const probes = [
      '',
      'A',
      'AWS_REGION',
      'AWS_SECRET_CUSTOM',
      'BUN_INSTALL',
      'CI_JOB',
      'COWSHED_SECRET_FOO',
      'COWSHED_WORKSPACE',
      'DYLD_INSERT_LIBRARIES',
      'DISPLAY',
      'GIT_AUTHOR_NAME',
      'GIT_CONFIG_COUNT',
      'GITHUB_TOKEN_ENTERPRISE',
      'HOME',
      'LANG',
      'LD_AUDIT',
      'NODE_ENV',
      'OMP_NUM_THREADS',
      'PATH',
      'SHELL',
      'SSH_CONNECTION',
      'TERM',
      'USER',
      ...STRIPPED_AMBIENT_ENV_KEYS,
      ...STRIPPED_AMBIENT_ENV_PREFIXES.map((p) => `${p}EXTRA`),
    ];
    for (const k of probes) {
      expect(isStrippedAmbientEnvKey(k)).toBe(linearOracle(k));
    }
  });
});
