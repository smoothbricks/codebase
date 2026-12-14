import { expect, test } from 'bun:test';
import { createHash } from 'node:crypto';
import { getBunTextLockfileNodes } from 'nx/src/plugins/js/lock-file/bun-parser';

// The parser keeps one keyMap per lockfile hash for the life of the process. A long-lived daemon or worker parses the
// same lockfile again on every graph it builds, and that parse must answer the nodes the first one did: an alias
// (`"@typescript/native": "npm:typescript@^7"`) and a hoisted name (`npm:typescript`) are package names tasks key by
// (`externalDependencies`), and a graph that drops them refuses every such task.
test('a bun.lock parsed twice in one process yields the same nodes, aliases and hoisted names included', () => {
  const lock = JSON.stringify({
    lockfileVersion: 1,
    workspaces: {
      '': {
        name: 'alias-host',
        devDependencies: { '@fixture/native': 'npm:compiler@^7.0.2', compiler: '6.0.3' },
      },
    },
    packages: {
      '@fixture/native': ['compiler@7.0.2', '', {}, 'sha512-native'],
      compiler: ['compiler@6.0.3', '', {}, 'sha512-compiler'],
    },
  });
  const hash = createHash('sha256').update(lock).update('reparse').digest('hex');
  const first = getBunTextLockfileNodes(lock, hash);
  const second = getBunTextLockfileNodes(lock, hash);
  expect(Object.keys(first)).toContain('npm:@fixture/native');
  expect(Object.keys(first)).toContain('npm:compiler');
  expect(Object.keys(second).sort()).toEqual(Object.keys(first).sort());
  expect(second['npm:@fixture/native']).toEqual(first['npm:@fixture/native']);
});
