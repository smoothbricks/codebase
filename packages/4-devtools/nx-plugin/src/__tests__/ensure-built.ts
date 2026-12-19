import { expect } from 'bun:test';
import { spawn, spawnSync } from 'node:child_process';
import { chmod, mkdir, symlink, writeFile } from 'node:fs/promises';
import { dirname, isAbsolute, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { managedAssetsRoot } from '../managed-assets.js';
import { NX_LONGEST_SOCKET_NAME, ownedSocketDirectory } from '../testing.js';
import { testFileInstallation } from './owned-installation.js';

const FIXTURE_NX_JSON = {
  useDaemonProcess: true,
  cacheDirectory: '.nx/cache',
  plugins: ['@smoothbricks/nx-plugin'],
};

const packageRoot = dirname(dirname(dirname(fileURLToPath(import.meta.url))));
const binEntry = join(packageRoot, 'src', 'bin', 'smoo-nx-exec.ts');
const builtBinEntry = join(packageRoot, 'dist', 'bin', 'smoo-nx-exec.js');
/** The Nx CLI of a fixture workspace's own installation. */
const nxEntry = (workspace: string) => join(workspace, 'node_modules', '.bin', 'nx');
const MARKER = 'EXEC_OK';
/**
 * Reports what the exec'd process inherited: the marker proves execve
 * happened, the cwd that it kept the caller's directory, and the root path
 * that the wrapper took its Nx configuration back out of the environment.
 */
const REPORT = `#!/bin/sh\necho ${MARKER} "$@"\necho "cwd=$PWD"\necho "NX_WORKSPACE_ROOT_PATH=\${NX_WORKSPACE_ROOT_PATH:-unset}"\n`;

interface BinRun {
  readonly code: number | null;
  readonly signal: NodeJS.Signals | null;
  readonly stdout: string;
  readonly stderr: string;
}

/**
 * This process's environment without the `NX_*` an outer
 * `nx run nx-plugin:test` exported to it (its cache bypass and task identity
 * would reconfigure the fixture's Nx), and without NO_COLOR, which beside that
 * outer Nx's FORCE_COLOR makes Bun warn on stderr, where a hit must be silent.
 */
function childEnvironment(env: Readonly<Record<string, string>>): Record<string, string> {
  const childEnv: Record<string, string> = {};
  for (const [key, value] of Object.entries(process.env)) {
    if (value !== undefined && !key.startsWith('NX_') && key !== 'NO_COLOR') {
      childEnv[key] = value;
    }
  }
  return { ...childEnv, CI: '', ...env };
}

/**
 * The wrapper runs in a child process because `execve` replaces the process,
 * which is the behaviour under test.
 */
function run(
  runtime: 'bun' | 'node',
  entry: string,
  cwd: string,
  args: readonly string[],
  env: Readonly<Record<string, string>>,
): Promise<BinRun> {
  const child = spawn(runtime, [entry, ...args], {
    cwd,
    env: childEnvironment(env),
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stdout = '';
  let stderr = '';
  child.stdout.setEncoding('utf8').on('data', (text: string) => {
    stdout += text;
  });
  child.stderr.setEncoding('utf8').on('data', (text: string) => {
    stderr += text;
  });
  const { promise, resolve, reject } = Promise.withResolvers<BinRun>();
  child.once('error', reject);
  child.once('close', (code, signal) => resolve({ code, signal, stdout, stderr }));
  return promise;
}

async function writeExecutable(path: string, content: string): Promise<void> {
  await writeFile(path, content);
  await chmod(path, 0o755);
}

export async function writeTwoProjectWorkspace(
  installation: ReturnType<typeof testFileInstallation>,
  workspace: string,
  builds: string,
  publishReceipts = false,
): Promise<void> {
  // Cowshed's scratch is ignored by its enclosing Git checkout. This is an
  // independent Nx workspace: its own Git boundary keeps the daemon's
  // ignore-aware watcher from dropping all of its source changes.
  expect(Bun.spawnSync(['git', 'init', '--quiet', workspace]).exitCode).toBe(0);
  await writeFile(join(workspace, '.gitignore'), '.nx\nnode_modules\npackages/*/dist\n');
  await mkdir(join(workspace, 'packages', 'app'), { recursive: true });
  await mkdir(join(workspace, 'packages', 'lib'), { recursive: true });
  await symlink(await installation.nodeModules(), join(workspace, 'node_modules'), 'dir');
  const nxJson = publishReceipts
    ? {
        ...FIXTURE_NX_JSON,
        plugins: [{ plugin: '@smoothbricks/nx-plugin', options: { producerReceipts: { targets: ['app:build'] } } }],
      }
    : FIXTURE_NX_JSON;
  await writeFile(join(workspace, 'nx.json'), JSON.stringify(nxJson));
  await writeFile(
    join(workspace, 'packages', 'lib', 'project.json'),
    JSON.stringify({
      name: 'lib',
      targets: {
        build: {
          executor: 'nx:run-commands',
          cache: true,
          inputs: ['{projectRoot}/source.txt'],
          outputs: ['{projectRoot}/dist/'],
          options: {
            command: `mkdir -p dist && cp source.txt dist/lib.txt && cat dist/lib.txt >> ${builds}`,
            cwd: '{projectRoot}',
          },
        },
      },
    }),
  );
  await writeFile(join(workspace, 'packages', 'lib', 'source.txt'), 'lib\n');
  await writeFile(
    join(workspace, 'packages', 'app', 'project.json'),
    JSON.stringify({
      name: 'app',
      targets: {
        build: {
          executor: 'nx:run-commands',
          cache: true,
          inputs: ['{projectRoot}/source.txt', { dependentTasksOutputFiles: '**/*' }],
          outputs: ['{projectRoot}/dist/'],
          dependsOn: ['^build'],
          options: {
            command: 'mkdir -p dist && cat source.txt ../lib/dist/lib.txt > dist/marker.txt',
            cwd: '{projectRoot}',
          },
        },
      },
      implicitDependencies: ['lib'],
    }),
  );
  await writeFile(join(workspace, 'packages', 'app', 'source.txt'), 'built\n');
  await writeExecutable(join(workspace, 'report'), REPORT);
}

// A daemon that stops for its client's first request, as for a lost watcher probe, tells the client so and the client
// goes on without it (specs/cowshed/16_build_volumes.md, "A daemon answers from the files as they are"). The daemon's
// rejection reaches the client as a plain object; smoo-nx-exec must still build the target through the CLI.
export const openFixtureRuntime = async (
  fixtureRoot: string,
): Promise<{ readonly runtime: string; readonly holder: string } | null> => {
  const inherited = process.env.DEVENV_RUNTIME;
  if (inherited === undefined || inherited === '') return null;
  expect(isAbsolute(inherited), `DEVENV_RUNTIME=${inherited} must name the managed shell runtime directory`).toBe(true);
  const holder = await ownedSocketDirectory('eb-rt-', `r/nx-4294967295/${NX_LONGEST_SOCKET_NAME}`);
  const target = join(fixtureRoot, 'devenv-runtime');
  await mkdir(target, { recursive: true });
  const runtime = join(holder, 'r');
  await symlink(target, runtime, 'dir');
  return { runtime, holder };
};

export const providerSocketDirectory = (workspace: string, runtime: string | null): string | null => {
  if (runtime === null) return null;
  expect(isAbsolute(runtime), `DEVENV_RUNTIME=${runtime} must name the managed shell runtime directory`).toBe(true);
  const script = join(managedAssetsRoot, 'raw/tooling/direnv/nx-socket-dir.sh');
  const owner = spawnSync('/bin/sh', ['-c', '. "$1" && printf %s "$NX_SOCKET_DIR"', 'sh', script], {
    cwd: workspace,
    env: { ...childEnvironment({ DEVENV_RUNTIME: runtime }), PWD: workspace },
    encoding: 'utf8',
  });
  expect(owner.status, `${script} in ${workspace}\n${owner.error?.message ?? ''}${owner.stderr}`).toBe(0);
  expect(isAbsolute(owner.stdout), `${script} named ${JSON.stringify(owner.stdout)}`).toBe(true);
  return owner.stdout;
};

export { binEntry, builtBinEntry, childEnvironment, MARKER, nxEntry, packageRoot, REPORT, run, writeExecutable };
export type { BinRun };
