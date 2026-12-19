import { describe, expect, it } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { CreateNodesV2 } from 'nx/src/devkit-exports.js';
import {
  findDependsOnOverrideViolations,
  formatDependsOnViolation,
  isRedundantInferredTsTarget,
  isSupersededBlanketBuildEdge,
} from './dependson-overrides-policy.js';

describe('dependson-overrides-policy', () => {
  it('recognizes redundant explicit tsc-js, typecheck, and typecheck-tests declarations without flagging genuine customizations', () => {
    const inferredTscJs = {
      executor: '@smoothbricks/nx-plugin:typescript-emit',
      dependsOn: ['^*-js'],
      options: { tsConfig: 'tsconfig.lib.json', cwd: 'packages/demo' },
    };
    const inferredTypecheck = {
      executor: 'nx:noop',
      inputs: [],
      dependsOn: ['tsc-js'],
    };
    const inferredTypecheckTests = {
      executor: 'nx:run-commands',
      dependsOn: ['^*-js', 'tsc-js', 'typecheck'],
      options: { command: '"${SMOO_TYPECHECK_TSC}" -p tsconfig.test.json --noEmit', cwd: 'packages/demo' },
    };

    // Redundant explicit declarations duplicating inferred TS targets
    expect(
      isRedundantInferredTsTarget(
        'tsc-js',
        { executor: 'nx:run-commands', dependsOn: ['^build'], options: { command: 'tsc -p tsconfig.lib.json' } },
        inferredTscJs,
      ),
    ).toBe(true);
    expect(
      isRedundantInferredTsTarget('typecheck', { executor: 'nx:noop', dependsOn: ['tsc-js'] }, inferredTypecheck),
    ).toBe(true);
    expect(
      isRedundantInferredTsTarget(
        'typecheck-tests',
        { executor: 'nx:run-commands', options: { command: 'ttsc -p tsconfig.test.json --noEmit' } },
        inferredTypecheckTests,
      ),
    ).toBe(true);

    // Genuine customizations (extra dependsOn edge, custom inputs, custom env, or different tsconfig) are NOT redundant
    expect(isRedundantInferredTsTarget('tsc-js', { dependsOn: ['...', 'api-check'] }, inferredTscJs)).toBe(false);
    expect(
      isRedundantInferredTsTarget(
        'typecheck-tests',
        { inputs: ['default', '{projectRoot}/extra.json'] },
        inferredTypecheckTests,
      ),
    ).toBe(false);
    expect(
      isRedundantInferredTsTarget(
        'tsc-js',
        { executor: 'nx:run-commands', options: { command: 'tsc -p tsconfig.custom.json' } },
        inferredTscJs,
      ),
    ).toBe(false);
  });

  it('never forces packages to keep superseded blanket ^build edges while still catching dropped real edges', async () => {
    expect(isSupersededBlanketBuildEdge('^build', 'build', ['^build', 'tsc-js'], { dependsOn: ['tsc-js'] })).toBe(true);
    expect(isSupersededBlanketBuildEdge('build', 'test', ['^build', 'build'], { dependsOn: ['^*-js'] })).toBe(true);
    expect(isSupersededBlanketBuildEdge('tsc-js', 'build', ['^build', 'tsc-js'], { dependsOn: ['^*-js'] })).toBe(false);

    const workspaceRoot = mkdtempSync(join(tmpdir(), 'sb-dependson-policy-'));
    try {
      writeFileSync(join(workspaceRoot, 'nx.json'), JSON.stringify({ targetDefaults: {} }));
      writeFileSync(join(workspaceRoot, 'package.json'), JSON.stringify({ name: 'root', private: true }));
      writeFileSync(join(workspaceRoot, 'tsconfig.base.json'), JSON.stringify({ compilerOptions: {} }));

      // Package 1: narrows blanket ^build on a plugin-inferred target to narrow ^*-js (must NOT be flagged)
      mkdirSync(join(workspaceRoot, 'packages/narrowed'), { recursive: true });
      writeFileSync(
        join(workspaceRoot, 'packages/narrowed/package.json'),
        JSON.stringify({
          name: '@acme/narrowed',
          nx: {
            name: 'narrowed',
            targets: {
              'custom-check': {
                dependsOn: ['^*-js', 'generate-schema'],
              },
            },
          },
        }),
      );

      // Package 2: declares redundant explicit tsc-js and typecheck-tests duplicating inferred TS targets
      mkdirSync(join(workspaceRoot, 'packages/redundant'), { recursive: true });
      writeFileSync(
        join(workspaceRoot, 'packages/redundant/tsconfig.build.json'),
        JSON.stringify({ compilerOptions: { outDir: 'dist' } }),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/redundant/tsconfig.test.json'),
        JSON.stringify({ compilerOptions: { noEmit: true } }),
      );
      writeFileSync(
        join(workspaceRoot, 'packages/redundant/package.json'),
        JSON.stringify({
          name: '@acme/redundant',
          nx: {
            name: 'redundant',
            targets: {
              'tsc-js': {
                executor: 'nx:run-commands',
                dependsOn: ['^build'],
                options: { command: 'tsc -p tsconfig.build.json' },
              },
              'typecheck-tests': {
                executor: 'nx:run-commands',
                options: { command: 'tsc -p tsconfig.test.json --noEmit' },
              },
            },
          },
        }),
      );

      // Package 3: drops a real non-blanket inferred edge (`generate-schema`) without stating why in `//`
      mkdirSync(join(workspaceRoot, 'packages/dropped'), { recursive: true });
      writeFileSync(
        join(workspaceRoot, 'packages/dropped/package.json'),
        JSON.stringify({
          name: '@acme/dropped',
          nx: {
            name: 'dropped',
            targets: {
              'custom-check': {
                dependsOn: ['^*-js'],
              },
            },
          },
        }),
      );

      const extraPlugin: CreateNodesV2 = [
        '**/package.json',
        (files) =>
          files.map((file) => {
            const root = file.replace(/\/package\.json$/u, '');
            if (root === 'packages/narrowed' || root === 'packages/dropped') {
              return [
                file,
                {
                  projects: {
                    [root]: {
                      targets: {
                        'custom-check': {
                          dependsOn: ['^build', 'generate-schema'],
                        },
                      },
                    },
                  },
                },
              ] as const;
            }
            return [file, {}] as const;
          }),
      ];

      const violations = await findDependsOnOverrideViolations(
        workspaceRoot,
        ['packages/narrowed/package.json', 'packages/redundant/package.json', 'packages/dropped/package.json'],
        { extraPlugins: [{ plugin: extraPlugin }] },
      );

      // narrowed: zero violations (dropping superseded ^build is allowed!)
      expect(violations.filter((v) => v.kind === 'override' && v.file.includes('narrowed'))).toEqual([]);

      // redundant: both tsc-js and typecheck-tests flagged as redundant-target
      const redundantViolations = violations.filter((v) => v.kind === 'override' && v.file.includes('redundant'));
      expect(redundantViolations.map((v) => (v.kind === 'override' ? [v.target, v.fault.kind] : []))).toEqual([
        ['tsc-js', 'redundant-target'],
        ['typecheck-tests', 'redundant-target'],
      ]);
      const firstRedundant = redundantViolations[0];
      expect(firstRedundant).toBeDefined();
      if (firstRedundant !== undefined) {
        const formatted = formatDependsOnViolation(firstRedundant);
        expect(formatted).toContain('duplicates the tsc-js target already inferred by @smoothbricks/nx-plugin');
      }

      // dropped: drops generate-schema (NOT ^build)
      const droppedViolations = violations.filter((v) => v.kind === 'override' && v.file.includes('dropped'));
      expect(droppedViolations).toHaveLength(1);
      const drop = droppedViolations[0];
      expect(drop).toBeDefined();
      if (drop !== undefined) {
        expect(drop.kind).toBe('override');
        if (drop.kind === 'override') {
          expect(drop.fault).toEqual({ kind: 'drops', edges: ['generate-schema'], incompatible: false });
        }
      }
    } finally {
      rmSync(workspaceRoot, { recursive: true, force: true });
    }
  });
});
