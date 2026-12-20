import { describe, expect, it } from 'bun:test';
import { realpathSync } from 'node:fs';
import { chmod, mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { applyWorkspaceGitConfig } from './git-config.js';

const HOOK_NAMES = ['pre-commit', 'post-commit', 'commit-msg', 'pre-push'];

/** A checkout's tracked hook sources and the workspace config they include. */
async function workspaceSources(root: string): Promise<void> {
  await mkdir(join(root, 'tooling', 'git-hooks'), { recursive: true });
  for (const hook of HOOK_NAMES) {
    await writeFile(join(root, 'tooling', 'git-hooks', `${hook}.sh`), '#!/usr/bin/env bash\nexit 0\n');
  }
  await writeFile(join(root, 'tooling', 'workspace.gitconfig'), '[smoo]\n\tcheckout = test\n');
}

describe('read-only repository config and hooks', () => {
  // A checkout that is already converged needs no write, so a sandboxed job that denies writes to
  // its config and hooks must see the shell entry stay silent. The sandbox is the real seatbelt,
  // which cannot be nested inside a cowshed Seatbelt job sandbox, so this runs in `test-host`.
  it.skipIf(process.platform !== 'darwin')(
    'applies silently to an already converged, write-denied repository',
    async () => {
      const root = realpathSync(await mkdtemp(join(tmpdir(), 'smoo-git-config-readonly-')));
      const config = join(root, '.git', 'config');
      const hooks = join(root, '.git', 'hooks');
      try {
        await workspaceSources(root);
        expect(Bun.spawnSync(['git', 'init', '--quiet'], { cwd: root }).exitCode).toBe(0);
        await applyWorkspaceGitConfig(root);
        const converged = await Bun.file(config).text();
        await chmod(config, 0o444);
        await chmod(hooks, 0o555);
        try {
          const profile = `(version 1)(allow default)(deny file-write* (literal ${JSON.stringify(config)}) (subpath ${JSON.stringify(hooks)}))`;
          const entry = Bun.spawnSync(
            [
              '/usr/bin/sandbox-exec',
              '-p',
              profile,
              process.execPath,
              '-e',
              `import { applyWorkspaceGitConfig } from ${JSON.stringify(join(import.meta.dir, 'git-config.ts'))};` +
                `await applyWorkspaceGitConfig(${JSON.stringify(root)});`,
            ],
            { cwd: root, env: { PATH: process.env.PATH, HOME: process.env.HOME } },
          );
          expect(entry.exitCode).toBe(0);
          expect(entry.stderr.toString()).toBe('');
          expect(await Bun.file(config).text()).toBe(converged);
        } finally {
          await chmod(hooks, 0o755);
          await chmod(config, 0o644);
        }
      } finally {
        await rm(root, { recursive: true, force: true });
      }
    },
  );
});
