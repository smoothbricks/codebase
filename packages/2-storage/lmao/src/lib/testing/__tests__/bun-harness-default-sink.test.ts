import { describe, expect, it } from 'bun:test';
import { existsSync } from 'node:fs';
import { mkdir, mkdtemp, realpath, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { TRACE_DB_DIRECTORY, TRACE_DB_FILENAME } from '../bun-harness.js';

const fixture = fileURLToPath(new URL('./fixtures/bun-harness-default-sink.fixture.ts', import.meta.url));

describe('a traced bun run that names no sink', () => {
  it('writes, and reports, the sink of its package under the checkout root, from a directory inside the package', async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), 'lmao-default-sink-')));
    try {
      const cwd = join(root, 'packages/5-engine/app/src');
      await mkdir(cwd, { recursive: true });
      await writeFile(join(root, 'package.json'), '{"workspaces":["packages/*/*"]}');
      await writeFile(join(root, 'packages/5-engine/app/package.json'), '{"name":"app"}');
      // Its own bunfig, so no ancestor's preload traces the run as well.
      await writeFile(join(cwd, 'bunfig.toml'), '');
      const command = Bun.spawn([process.execPath, 'test', fixture], {
        cwd,
        env: { ...process.env, NO_COLOR: '1' },
        stdout: 'pipe',
        stderr: 'pipe',
      });
      const [exitCode, stdout, stderr] = await Promise.all([
        command.exited,
        new Response(command.stdout).text(),
        new Response(command.stderr).text(),
      ]);
      const output = stdout + stderr;
      const sink = join(root, TRACE_DB_DIRECTORY, 'packages/5-engine/app', TRACE_DB_FILENAME);
      expect(exitCode, output).toBe(0);
      expect(existsSync(sink), output).toBe(true);
      expect(output).toMatch(/\[trace\] trace_id: [0-9a-f]{32} -> /);
      expect(output).toContain(` -> ${sink}`);
      expect(existsSync(join(root, 'packages/5-engine/app', TRACE_DB_DIRECTORY))).toBe(false);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});
