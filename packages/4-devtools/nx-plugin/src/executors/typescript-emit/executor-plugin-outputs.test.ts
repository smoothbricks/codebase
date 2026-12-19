import { describe, expect, it } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { readdir, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { sideOutputFixture, utilityPluginFixture } from '../../__tests__/typescript-emit-fixtures.js';
import { EMIT_OVERRIDES } from './emit-overrides.js';
import typescriptEmitExecutor from './executor.js';

/** Every file under `directory` with what a write changes: its inode, modification time and status-change time. */
async function fileIdentities(directory: string): Promise<Record<string, readonly bigint[]>> {
  const identities: Record<string, readonly bigint[]> = {};
  for (const name of await readdir(directory, { recursive: true })) {
    const stats = await stat(join(directory, name), { bigint: true });
    if (stats.isFile()) identities[name] = [stats.ino, stats.mtimeNs, stats.ctimeNs];
  }
  return identities;
}

describe('@smoothbricks/nx-plugin TypeScript emit executor plugin outputs', () => {
  it.each(['utility', 'typia'] as const)(
    'keeps a side output a linked plugin writes into outDir across emits, in the %s host',
    async (host) => {
      const root = await sideOutputFixture(host);
      try {
        const emit = () => typescriptEmitExecutor({ cwd: root, tsConfig: 'tsconfig.lib.json' }, { root });
        for (const run of [1, 2, 3]) {
          expect(await emit(), `emit ${String(run)}`).toEqual({ success: true });
          expect(
            await readFile(join(root, 'dist/side-output.json'), 'utf8').catch(() => 'absent'),
            `emit ${String(run)}`,
          ).toBe('{"side":true}\n');
        }
      } finally {
        await rm(root, { recursive: true, force: true });
      }
    },
  );

  it("reads the emitted files of ttsc's utility-plugin lane, keeps its unchanged outputs and prunes a deleted module's", async () => {
    const root = await utilityPluginFixture();
    try {
      await writeFile(join(root, 'src/gone.ts'), 'export const gone = 1;\n');
      // The lane this case holds: ttsc's utility host prints the --verbose summary under its own label.
      const lane = spawnSync('ttsc', ['-p', 'tsconfig.lib.json', '--emit', '--verbose', ...EMIT_OVERRIDES], {
        cwd: root,
        encoding: 'utf8',
      });
      expect(lane.status, lane.stderr).toBe(0);
      expect(lane.stdout).toContain('// ttsc utility: ');
      const emit = () => typescriptEmitExecutor({ cwd: root, tsConfig: 'tsconfig.lib.json' }, { root });
      expect(await emit()).toEqual({ success: true });
      const before = await fileIdentities(join(root, 'dist'));
      expect(Object.keys(before).sort()).toEqual([
        'gone.d.ts',
        'gone.d.ts.map',
        'gone.js',
        'index.d.ts',
        'index.d.ts.map',
        'index.js',
      ]);
      await rm(join(root, 'src/gone.ts'));
      expect(await emit()).toEqual({ success: true });
      expect(await fileIdentities(join(root, 'dist'))).toEqual({
        'index.d.ts': before['index.d.ts'],
        'index.d.ts.map': before['index.d.ts.map'],
        'index.js': before['index.js'],
      });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});
