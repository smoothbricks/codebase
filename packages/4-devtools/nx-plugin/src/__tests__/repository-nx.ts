import { spawnSync } from 'node:child_process';
import { statSync } from 'node:fs';
import { rm } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { publishFixtureSocketDirectory, retireFixtureSocketDirectory } from '../testing.js';
import { nxFixtureRoot } from './fixture-nx-env.js';

/** The repository this package is built in: its own nextest config, nx.json and manifests are what these tests judge. */
export const REPOSITORY = fileURLToPath(new URL('../../../../..', import.meta.url));

/** Resolve the Bun transform preload strictly from `workspaceRoot`'s own installation (never leaking the live checkout). */
function validationPreloadFor(workspaceRoot: string): string {
  return Bun.resolveSync(
    '@smoothbricks/validation/bun/preload',
    join(workspaceRoot, 'packages', '4-devtools', 'nx-plugin'),
  );
}

export interface RepositoryNxOptions {
  /** Pass `--preload` for scripts that import `.ts` sources; pure-JS view scripts set `false` so nothing outside the view loads. */
  readonly preload?: boolean;
}

/**
 * What `script` (an ES module body, run by `bun -e` at `workspaceRoot`, defaulting to the repository root) writes to
 * stdout, run in an Nx workspace as Nx builds it with this plugin: daemonless, in a child that exits when the script
 * ends. Installed plugins run in-process; source plugins use owned restartable workers. Workspace data, cache, native
 * file cache and sockets belong to the fixture, so it neither starts a daemon nor writes the checkout's graph cache.
 * Each call costs a child process.
 */
export async function runInRepositoryNx(
  script: string,
  workspaceRoot: string = REPOSITORY,
  options?: RepositoryNxOptions,
): Promise<string> {
  const data = await nxFixtureRoot('repository-nx-');
  try {
    const preloadArgs = options?.preload === false ? [] : ['--preload', validationPreloadFor(workspaceRoot)];
    const env = Object.fromEntries(
      Object.entries(process.env).filter(([key]) => !key.startsWith('NX_') && !key.startsWith('MBX_')),
    );
    const usernsSocketPreamble =
      process.platform === 'linux' && statSync('/').uid === 65534
        ? `const __fs = await import('node:fs');
const __path = await import('node:path');
const __mod = await import('node:module');
const __req = __mod.createRequire(import.meta.url);
const __tmpDir = __req('nx/src/daemon/tmp-dir');
__tmpDir.getPluginSocketPath = (id) => {
  const dir = process.env.NX_SOCKET_DIR;
  if (!dir) throw new Error('NX_SOCKET_DIR is unset');
  __fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  return __path.join(dir, 'p' + id + '.sock');
};
`
        : '';
    const run = spawnSync(process.execPath, [...preloadArgs, '-e', usernsSocketPreamble + script], {
      cwd: workspaceRoot,
      encoding: 'utf8',
      maxBuffer: 256 * 1024 * 1024,
      env: {
        ...env,
        FORCE_COLOR: 'true',
        NO_COLOR: '1',
        NX_DAEMON: 'false',
        NX_USE_LOCAL: 'true',
        NX_WORKSPACE_ROOT_PATH: workspaceRoot,
        NX_ISOLATE_PLUGINS: 'false',
        NX_CACHE_PROJECT_GRAPH: 'false',
        NX_WORKSPACE_DATA_DIRECTORY: data,
        NX_CACHE_DIRECTORY: join(data, 'cache'),
        NX_NATIVE_FILE_CACHE_DIRECTORY: join(data, 'native-file-cache'),
        NX_SOCKET_DIR: await publishFixtureSocketDirectory(data),
      },
    });
    if (run.status !== 0) throw new Error(`the repository Nx child exited ${run.status}: ${run.stderr}`);
    return run.stdout;
  } finally {
    await retireFixtureSocketDirectory(data);
    await rm(data, { recursive: true, force: true });
  }
}
