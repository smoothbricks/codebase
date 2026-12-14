import { expect, it } from 'bun:test';
import { existsSync } from 'node:fs';
import { mkdir, readFile, rm, stat, symlink, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { fixtureNxEnv, withNxFixture } from './__tests__/fixture-nx-env.js';
import { bindListener } from './testing.js';

/**
 * Guards the restore-time hunk of `patches/nx@24.1.1.patch`. Nx 24.0.3
 * restores a cached output with its native `copy` (`std::fs::copy`), which on
 * macOS clones the file and keeps its timestamps: the restored output carries
 * the mtime it had when its cache entry was written. Build an output from
 * input A, rebuild it from B, put A back, and the restored A is older than
 * the B output it replaced, so every consumer that judges freshness by mtime
 * (a Cargo build script's `rerun-if-changed`, make, a file watcher) keeps
 * what it built from B. The patched restore stamps each restored file with
 * the time of the restore, as running the task would have.
 *
 * A local hit restores through `DbCache.copyFilesFromCache`; a remote hit is
 * restored inside the native `applyRemoteCacheResults`, which untars the
 * artifact with its stored mtimes and copies it the same way. Each has a case.
 *
 * Only macOS (APFS clone) reproduces the bug: on Linux `std::fs::copy` writes
 * a new file with a fresh mtime, so both cases pass there with or without the
 * hunk. Run them on macOS before dropping the hunk.
 *
 * A local hit writes only what differs from its cached copy. The native
 * restore removed each output and copied it whole, so an output that already
 * held the entry's bytes got a new inode and, stamped, a new mtime, and every
 * consumer judging freshness by either redid its work. The patched restore
 * keeps a file with its cached bytes, size and mode as it is. A hit also
 * removes an output its entry lacks: the native restore copied only what the
 * entry held and left an output a run on other inputs wrote in place. The
 * local case holds both; the remote case, whose native call restores the
 * outputs it holds whole, holds the removal.
 *
 * Drop the hunk, and keep this test, once the Nx version in use restores
 * outputs newer than the files they replace, keeps an output whose bytes did
 * not change and removes an output its entry lacks.
 */

const packageRoot = dirname(dirname(fileURLToPath(import.meta.url)));
const repoRoot = dirname(dirname(dirname(packageRoot)));
const nxEntry = join(repoRoot, 'node_modules', '.bin', 'nx');

/** The outputs that differ between A and B. */
const OUTPUTS = ['app/result.txt', 'app/dist/nested/copy.txt'] as const;
/** An output with the same bytes from A and from B. */
const UNCHANGED = 'app/dist/nested/same.txt';
/** Outputs only B writes: a file output and a file in the directory output. */
const B_ONLY = ['app/extra.txt', 'app/dist/only-b.txt'] as const;

interface Run {
  readonly log: string;
  readonly outputs: readonly { readonly output: string; readonly text: string; readonly mtimeNs: bigint }[];
  /** The unchanged output's file: its inode and times. */
  readonly unchanged: { readonly ino: bigint; readonly mtimeNs: bigint; readonly ctimeNs: bigint };
  /** The B-only outputs that exist. */
  readonly bOnly: readonly string[];
}

/**
 * A fixture workspace with one cached `app:build` that copies its input into a
 * file output and a directory output, writes one constant file into the
 * directory, and writes the B-only outputs from input B alone. `run(text)`
 * writes the input, builds under `env`, and reports the outputs.
 */
async function restoreFixture(workspace: string, env: Record<string, string>) {
  await mkdir(join(workspace, 'app'), { recursive: true });
  const git = Bun.spawnSync(['git', 'init', '--quiet', workspace]);
  expect(git.exitCode, git.stderr.toString()).toBe(0);
  // The repository's own node_modules: the Nx under test.
  await symlink(join(repoRoot, 'node_modules'), join(workspace, 'node_modules'), 'dir');
  await writeFile(join(workspace, 'nx.json'), JSON.stringify({ cacheDirectory: '.nx/cache' }));
  await writeFile(
    join(workspace, 'app', 'project.json'),
    JSON.stringify({
      name: 'app',
      targets: {
        build: {
          executor: 'nx:run-commands',
          cache: true,
          inputs: ['{projectRoot}/source.txt'],
          // A file output and a directory output: the restore walks into the directory. extra.txt is an output only
          // a run on B writes.
          outputs: ['{projectRoot}/result.txt', '{projectRoot}/dist/', '{projectRoot}/extra.txt'],
          options: {
            cwd: 'app',
            command:
              'cp source.txt result.txt && rm -rf dist extra.txt && mkdir -p dist/nested && cp source.txt dist/nested/copy.txt && printf same > dist/nested/same.txt && if [ "$(cat source.txt)" = B ]; then cp source.txt extra.txt && cp source.txt dist/only-b.txt; fi',
          },
        },
      },
    }),
  );
  const source = join(workspace, 'app', 'source.txt');
  return async (text: string): Promise<Run> => {
    await writeFile(source, text);
    // Spawned asynchronously: a remote case's cache server answers from this process.
    const child = Bun.spawn(['bun', nxEntry, 'run', 'app:build', '--outputStyle=static'], {
      cwd: workspace,
      env,
      stdout: 'pipe',
      stderr: 'pipe',
    });
    const [exitCode, stdout, stderr] = await Promise.all([
      child.exited,
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
    ]);
    const log = `${stdout}${stderr}`;
    expect(exitCode, log).toBe(0);
    const outputs = await Promise.all(
      OUTPUTS.map(async (output) => ({
        output,
        text: await readFile(join(workspace, output), 'utf8'),
        mtimeNs: (await stat(join(workspace, output), { bigint: true })).mtimeNs,
      })),
    );
    const { ino, mtimeNs, ctimeNs } = await stat(join(workspace, UNCHANGED), { bigint: true });
    const bOnly = B_ONLY.filter((output) => existsSync(join(workspace, output)));
    return { log, outputs, unchanged: { ino, mtimeNs, ctimeNs }, bOnly };
  };
}

/** B must have been built, not restored: otherwise the case compares two restores. */
function expectBuilt(run: Run, text: string): void {
  expect(run.log).not.toContain('[local cache]');
  expect(run.log).not.toContain('[remote cache]');
  expect(run.outputs.map((output) => output.text)).toEqual(OUTPUTS.map(() => text));
}

/** A restore of A over B: each output that differs is written newer, and no B-only output stays. */
function expectRestoredNewer(restored: Run, replaced: Run, text: string): void {
  restored.outputs.forEach(({ output, text: restoredText, mtimeNs }, index) => {
    expect(restoredText, output).toBe(text);
    const replacedNs = replaced.outputs[index].mtimeNs;
    expect(
      mtimeNs > replacedNs,
      `${output}: restored mtime ${mtimeNs} is not newer than the replaced output's ${replacedNs}`,
    ).toBe(true);
  });
  expect(replaced.bOnly, 'B wrote its B-only outputs').toEqual([...B_ONLY]);
  expect(restored.bOnly, "outputs A's cache entry lacks are removed").toEqual([]);
}

it('restores a local hit: changed outputs newer, unchanged ones kept, outputs its entry lacks removed', async () => {
  await withNxFixture('nx-restore-mtime-', async ({ workspace, socketDirectory }) => {
    const run = await restoreFixture(workspace, fixtureNxEnv(workspace, socketDirectory));

    await run('A');
    const fromB = await run('B');
    expectBuilt(fromB, 'B');
    const restored = await run('A');
    expect(restored.log).toContain('[local cache]');
    expect(restored.unchanged, 'an output a restore leaves byte-identical keeps its file, inode and times').toEqual(
      fromB.unchanged,
    );
    expectRestoredNewer(restored, fromB, 'A');
  });
});

it('restores a remotely cached output newer than the output it replaces', async () => {
  // The self-hosted remote cache protocol Nx's native HTTP cache speaks: GET and PUT of an
  // artifact tarball at /v1/cache/<hash>.
  const artifacts = new Map<string, ArrayBuffer>();
  // Nx's HTTP cache client, a process of its own, connects to this server: in a sandbox it can only reach a
  // port of the workspace's block, so the server binds one there (a port-0 server binds, but nothing can connect).
  using server = await bindListener((port) =>
    Bun.serve({
      hostname: '127.0.0.1',
      port,
      async fetch(request) {
        const hash = new URL(request.url).pathname.match(/^\/v1\/cache\/([^/]+)$/)?.[1];
        if (hash === undefined) return new Response(null, { status: 404 });
        if (request.method === 'PUT') {
          artifacts.set(hash, await request.arrayBuffer());
          return new Response(null, { status: 200 });
        }
        const artifact = artifacts.get(hash);
        return artifact === undefined ? new Response(null, { status: 404 }) : new Response(artifact);
      },
    }),
  );
  await withNxFixture('nx-restore-mtime-remote-', async ({ workspace, socketDirectory }) => {
    const env = { ...fixtureNxEnv(workspace, socketDirectory), NX_SELF_HOSTED_REMOTE_CACHE_SERVER: server.url.origin };
    const run = await restoreFixture(workspace, env);

    await run('A');
    const fromB = await run('B');
    expectBuilt(fromB, 'B');
    expect(artifacts.size).toBe(2);
    // Forget the local cache and its records, so A can only come from the remote. The fixture's socket state in
    // `.nx/sockets` stays: its published alias names it.
    await rm(join(workspace, '.nx', 'cache'), { recursive: true });
    await rm(join(workspace, '.nx', 'workspace-data'), { recursive: true });
    const restored = await run('A');
    expect(restored.log).toContain('[remote cache]');
    expectRestoredNewer(restored, fromB, 'A');
  });
});
