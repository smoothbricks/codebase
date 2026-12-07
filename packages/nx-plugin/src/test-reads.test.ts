import { describe, expect, it } from 'bun:test';
import {
  ForwardedTestArgumentsError,
  OverridesUnreadableError,
  refuseForwardedTestArguments,
} from './test-arguments-policy.js';
import {
  bunfigPreloads,
  bunTestArguments,
  literalTails,
  parseTestCommand,
  projectTestReads,
  runtimeImportSpecifiers,
  type TestReadSource,
} from './test-reads.js';

describe('test-arguments-policy', () => {
  it('accepts test tasks without forwarded arguments and non-test tasks with overrides', () => {
    expect(
      refuseForwardedTestArguments(
        [
          { id: 'app:test', target: { project: 'app', target: 'test' }, overrides: {}, projectRoot: 'packages/app' },
          {
            id: 'app:build',
            target: { project: 'app', target: 'build' },
            overrides: { __overrides_unparsed__: ['--foo'] },
            projectRoot: 'packages/app',
          },
        ],
        ['nx', 'run', 'app:test'],
      ),
    ).toEqual({ ok: true });
  });

  it('refuses forwarded arguments on test tasks and malformed overrides', () => {
    const refused = refuseForwardedTestArguments(
      [
        {
          id: 'app:test',
          target: { project: 'app', target: 'test' },
          overrides: { __overrides_unparsed__: ['src/foo.test.ts'] },
          projectRoot: 'packages/app',
        },
      ],
      ['nx', 'run', 'app:test', 'src/foo.test.ts'],
    );
    expect(refused.ok).toBe(false);
    if (!refused.ok) {
      expect(refused.error).toBeInstanceOf(ForwardedTestArgumentsError);
      expect(refused.error.message).toContain('bun test --cwd packages/app src/foo.test.ts');
    }

    const malformed = refuseForwardedTestArguments(
      [
        {
          id: 'app:test',
          target: { project: 'app', target: 'test' },
          overrides: { __overrides_unparsed__: 42 },
          projectRoot: 'packages/app',
        },
      ],
      [],
    );
    expect(malformed.ok).toBe(false);
    if (!malformed.ok) expect(malformed.error).toBeInstanceOf(OverridesUnreadableError);
  });
});

describe('test-reads', () => {
  it('parses bun test commands, bunfig preloads, runtime imports, and literal tails', () => {
    expect(parseTestCommand('bun test --preload ./setup.ts src/a.test.ts')).toEqual({
      ok: true,
      value: { kind: 'bun-test', args: ['--preload', './setup.ts', 'src/a.test.ts'] },
    });
    expect(parseTestCommand('bun test src/a.test.ts && echo hi').ok).toBe(false);
    expect(bunfigPreloads('[test]\npreload = ["./setup.ts", "pkg/preload"]\n')).toEqual(['./setup.ts', 'pkg/preload']);
    expect(bunTestArguments(['--config=bunfig.toml', '-r', './p.ts', 'src/a.test.ts'])).toEqual({
      configs: ['bunfig.toml'],
      preloads: ['./p.ts'],
      paths: ['src/a.test.ts'],
    });
    expect(
      runtimeImportSpecifiers(
        'src/a.test.ts',
        `import type { Foo } from './type-only.js';\nimport { helper } from './helper.js';\n`,
      ),
    ).toEqual(['./helper.js']);
    expect(literalTails('src/a.test.ts', `import './ignored.js'; const f = '../fixtures/sample/data.json';`)).toContain(
      'sample/data.json',
    );
  });

  it('computes minimal testReads-<target> closure skipping unrelated test files', () => {
    const files = new Map<string, string>([
      ['packages/app/tsconfig.json', '{}'],
      ['packages/app/src/prod.ts', 'export const x = 1;'],
      ['packages/app/src/a.test.ts', `import { h } from './helper.js'; const d = 'fixture-a.json'; void h; void d;`],
      ['packages/app/src/helper.ts', `export const h = 1;`],
      ['packages/app/src/b.test.ts', `export const b = 2;`],
      ['packages/app/fixtures/fixture-a.json', '{}'],
    ]);
    const source: TestReadSource = {
      listed: new Set(files.keys()),
      owner: () => 'packages/app',
      runImports: (path) => runtimeImportSpecifiers(path, files.get(path) ?? ''),
      text: (path) => files.get(path) ?? '',
    };
    const manifest = {
      name: 'app',
      nx: {
        targets: {
          'test-a': {
            inputs: ['production', 'testReads-test-a'],
            options: { command: 'bun test src/a.test.ts', cwd: '{projectRoot}' },
          },
        },
      },
    };
    const result = projectTestReads('packages/app', manifest, source, () => ({ ok: false, reason: 'unused' }));
    expect(result.ok).toBe(true);
    if (result.ok) {
      const inputs = result.value['testReads-test-a'];
      expect(inputs).toContain('{workspaceRoot}/packages/app/src/a.test.ts');
      expect(inputs).toContain('{workspaceRoot}/packages/app/fixtures/fixture-a.json');
      expect(inputs).not.toContain('{workspaceRoot}/packages/app/src/b.test.ts');
    }
  });
});
