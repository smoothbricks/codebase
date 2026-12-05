import { describe, expect, it } from 'bun:test';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { tsconfigInputFaults, tsconfigsLoaded } from './tsconfig-inputs-policy.js';
import {
  projectTsconfigNamedInputs,
  TSCONFIG_REACH_INPUT,
  TSCONFIG_SOURCES_INPUT,
  tsconfigFileSpecs,
  tsconfigReachInputs,
  tsconfigSourceInputs,
  typecheckTsconfig,
} from './tsconfig-sources.js';

const CONFIG_DIR_TOKEN = ['$', '{configDir}'].join('');

describe('tsconfig-sources', () => {
  it('resolves extends chains, configDir tokens, and generates tsconfigSources + tsconfigReach', async () => {
    const root = await mkdtemp(join(tmpdir(), 'tsconfig-sources-'));
    try {
      await mkdir(join(root, 'packages/app/src'), { recursive: true });
      await writeFile(
        join(root, 'tsconfig.base.json'),
        JSON.stringify({
          include: [`${CONFIG_DIR_TOKEN}/src/**/*`],
          exclude: [`${CONFIG_DIR_TOKEN}/src/**/*.spec.ts`],
        }),
      );
      await writeFile(
        join(root, 'packages/app/tsconfig.lib.json'),
        JSON.stringify({ extends: '../../tsconfig.base.json', include: ['src/**/*', '../shared/types.ts'] }),
      );
      const specs = tsconfigFileSpecs(join(root, 'packages/app/tsconfig.lib.json'));
      const sources = tsconfigSourceInputs(specs, root, 'packages/app');
      expect(sources).toContain('{projectRoot}/package.json');
      expect(sources).toContain('{projectRoot}/src/**/*');
      expect(sources).toContain('{workspaceRoot}/packages/shared/types.ts');
      expect(sources).toContain('!{projectRoot}/src/**/*.spec.ts');
      expect(sources).toContain(TSCONFIG_REACH_INPUT);

      const reach = tsconfigReachInputs([specs], root, 'packages/app');
      expect(reach).toContain('{workspaceRoot}/packages/shared/types.ts');
      expect(reach).toContainEqual({ dependentTasksOutputFiles: 'packages/app/src/**/*', transitive: false });

      const named = projectTsconfigNamedInputs(root, 'packages/app', { name: 'app' });
      expect(named[TSCONFIG_SOURCES_INPUT]).toBeDefined();
      expect(named[TSCONFIG_REACH_INPUT]).toBeDefined();
      expect(typecheckTsconfig(root, 'packages/app', { name: 'app' })).toBe(
        join(root, 'packages/app/tsconfig.lib.json'),
      );
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

describe('tsconfig-inputs-policy', () => {
  it('extracts compiler -p/--project and typescript-emit tsConfig paths', () => {
    expect(
      tsconfigsLoaded('/repo', 'packages/app', {
        cache: true,
        options: { command: 'ttsc -p tsconfig.lib.json --noEmit', cwd: '{projectRoot}' },
      }),
    ).toEqual(['/repo/packages/app/tsconfig.lib.json']);
    expect(
      tsconfigsLoaded('/repo', 'packages/app', {
        cache: true,
        options: { tsConfig: 'tsconfig.lib.json', cwd: 'packages/app' },
      }),
    ).toEqual(['/repo/packages/app/tsconfig.lib.json']);
    expect(
      tsconfigsLoaded('/repo', 'packages/app', {
        cache: false,
        options: { command: 'tsc -p tsconfig.lib.json' },
      }),
    ).toEqual([]);
  });

  it('flags missing declaration, unkeyed indexed source, and unkeyed generated source', () => {
    const reads = [
      {
        project: 'app',
        target: 'typecheck',
        config: 'packages/app/tsconfig.json',
        files: ['packages/app/src/a.ts', 'packages/app/src/missed.ts', 'packages/app/src/gen.ts'],
      },
    ];
    const inputs = new Map([
      [
        'app:typecheck',
        {
          files: new Set(['packages/app/src/a.ts']),
          depOutputs: new Set<string>(),
        },
      ],
    ]);
    const indexed = new Set(['packages/app/tsconfig.json', 'packages/app/src/a.ts', 'packages/app/src/missed.ts']);
    const faults = tsconfigInputFaults(reads, inputs, (file) => indexed.has(file));
    expect(faults).toHaveLength(3);
    expect(faults[0]).toContain('declaration packages/app/tsconfig.json is absent');
    expect(faults[1]).toContain('packages/app/src/missed.ts');
    expect(faults[2]).toContain('packages/app/src/gen.ts');
  });
});
