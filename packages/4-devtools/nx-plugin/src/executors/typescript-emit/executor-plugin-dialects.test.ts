import { describe, expect, it } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { dialectFixture } from '../../__tests__/typescript-emit-fixtures.js';
import { EMIT_OVERRIDES } from './emit-overrides.js';
import typescriptEmitExecutor from './executor.js';

describe('@smoothbricks/nx-plugin TypeScript emit executor dialect plugins', () => {
  it.each(['utility', 'typia'] as const)(
    "emits a dialect loop its linked plugin lowers and withdraws the checker's refusal of, in the %s host",
    async (host) => {
      const lowered = await dialectFixture(host, 'lowered');
      const kept = await dialectFixture(host, 'kept');
      try {
        expect(
          await typescriptEmitExecutor({ cwd: lowered, tsConfig: 'tsconfig.lib.json' }, { root: lowered }),
        ).toEqual({ success: true });
        expect(await readFile(join(lowered, 'dist/index.js'), 'utf8')).toContain('for (const value of lowered)');
        // ttsc's check, which a typecheck routed through ttsc runs, admits it too.
        const admitted = spawnSync('ttsc', ['-p', 'tsconfig.lib.json', '--noEmit'], { cwd: lowered, encoding: 'utf8' });
        expect(admitted.status, admitted.stderr).toBe(0);
        // The same loop over another iterable is no dialect: the checker's TS1103 stands and the emit fails.
        expect(await typescriptEmitExecutor({ cwd: kept, tsConfig: 'tsconfig.lib.json' }, { root: kept })).toEqual({
          success: false,
        });
        const check = spawnSync('ttsc', ['-p', 'tsconfig.lib.json', '--noEmit'], { cwd: kept, encoding: 'utf8' });
        expect(check.status).not.toBe(0);
        expect(`${check.stdout}${check.stderr}`).toContain('TS1103');
      } finally {
        await rm(lowered, { recursive: true, force: true });
        await rm(kept, { recursive: true, force: true });
      }
    },
  );
  it.each(['utility', 'typia'] as const)(
    "reports a failed build's type error without the dialect refusal its linked plugin withdrew, in the %s host",
    async (host) => {
      const root = await dialectFixture(host, 'lowered');
      try {
        await writeFile(join(root, 'src/wrong.ts'), "export const wrong: number = 'text';\n");
        // The host fails on the type error, so ttsc runs its recovery pass: the stock compiler with no plugin, which
        // refuses the dialect loop again. The host withdrew that refusal, so the failure reports only the type error.
        for (const lane of [['--noEmit'], ['--emit', ...EMIT_OVERRIDES]]) {
          const build = spawnSync('ttsc', ['-p', 'tsconfig.lib.json', ...lane], { cwd: root, encoding: 'utf8' });
          const output = `${build.stdout}${build.stderr}`;
          expect(build.status, output).not.toBe(0);
          expect(output).toContain('TS2322');
          expect(output).not.toContain('TS1103');
        }
      } finally {
        await rm(root, { recursive: true, force: true });
      }
    },
  );
  it.each(['utility', 'typia'] as const)(
    "reports a failed build's type error without the errors of a referenced project it has not built, in the %s host",
    async (host) => {
      const root = await dialectFixture(host, 'lowered');
      try {
        // The host's program reads a referenced project's sources. The plain recheck ttsc ran after a failed host read
        // its declaration outputs instead, and none exist before the reference is built, so every import from it came
        // back as TS6305 after the real error.
        await mkdir(join(root, 'ref/src'), { recursive: true });
        await writeFile(
          join(root, 'ref/tsconfig.json'),
          JSON.stringify({
            compilerOptions: {
              composite: true,
              target: 'ES2022',
              module: 'NodeNext',
              rootDir: 'src',
              outDir: 'dist',
              types: [],
            },
            include: ['src/**/*.ts'],
          }),
        );
        await writeFile(join(root, 'ref/src/index.ts'), "export const greeting: string = 'hello';\n");
        const tsconfig = JSON.parse(await readFile(join(root, 'tsconfig.lib.json'), 'utf8'));
        await writeFile(
          join(root, 'tsconfig.lib.json'),
          JSON.stringify({ ...tsconfig, references: [{ path: './ref' }] }),
        );
        await writeFile(
          join(root, 'src/wrong.ts'),
          "import { greeting } from '../ref/src/index.js';\nexport const length: number = greeting;\n",
        );
        for (const lane of [['--noEmit'], ['--emit', ...EMIT_OVERRIDES]]) {
          const build = spawnSync('ttsc', ['-p', 'tsconfig.lib.json', ...lane], { cwd: root, encoding: 'utf8' });
          const output = `${build.stdout}${build.stderr}`;
          expect(build.status, output).not.toBe(0);
          expect(output.match(/TS2322/g)?.length, output).toBe(1);
          expect(output).not.toContain('TS6305');
        }
      } finally {
        await rm(root, { recursive: true, force: true });
      }
    },
  );
});
