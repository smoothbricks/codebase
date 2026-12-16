import { describe, expect, it } from 'bun:test';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdir, mkdtemp, readdir, readFile, realpath, rm, stat, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { basename, dirname, join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { BUILD_INPUTS_FILE, type BuildInputRecord, cargoBuildInputs } from '@smoothbricks/build-inputs';
import { outsideTreesTmpdir } from '@smoothbricks/cargo-retain/testing/outside-trees';
import { ownedSocketDirectory } from '../../testing.js';
import { createCpuPool } from '../bounded-exec/cpu-pool.js';
import { holdLease } from '../bounded-exec/gateway-lease.js';
import { CpuLeaseWait } from '../bounded-exec/lease-wait.js';
import { deriveCargoLockIds } from '../bounded-exec/native-fixture-compile.js';
import { readInheritedCpuPool } from '../bounded-exec/pool-environment.js';
import cargoZigbuildExecutor, {
  acquireZigbuildCpuPool,
  artifactFile,
  buildInputsOf,
  cargoTriple,
  depInfoPath,
  missingRustStdRemedy,
  publishArtifact,
  zigbuildArgs,
  type ZigbuildArtifact,
  zigbuildEnv,
} from './executor.js';

const MANIFEST = '/repo/packages/cowshed/crates/cowshed-cli/Cargo.toml';
const PACKAGE_ROOT = fileURLToPath(new URL('../../..', import.meta.url));
const WORKSPACE_ROOT = resolve(PACKAGE_ROOT, '../../..');

/** One `compiler-artifact` line in the shape cargo prints it, trimmed to stable fields. */
function artifactLine(fields: {
  manifest: string;
  kind: string[];
  name: string;
  filenames: string[];
  executable: string | null;
}): string {
  return JSON.stringify({
    reason: 'compiler-artifact',
    package_id: 'path+file:///repo/packages/cowshed/crates/cowshed-cli#0.0.1',
    manifest_path: fields.manifest,
    target: { kind: fields.kind, crate_types: fields.kind, name: fields.name, src_path: '/repo/src/main.rs' },
    profile: { opt_level: '3', debuginfo: 0, debug_assertions: false, overflow_checks: false, test: false },
    features: [],
    filenames: fields.filenames,
    executable: fields.executable,
    fresh: false,
  });
}

/** Runs `body` in a new physical directory outside any Git work tree, removed however `body` ends. */
async function inTemporaryDirectory(body: (root: string) => Promise<void>): Promise<void> {
  const root = await realpath(await mkdtemp(join(outsideTreesTmpdir(), 'smoo-cargo-zigbuild-')));
  try {
    await body(root);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
}

describe('cargo-zigbuild executor', () => {
  it('runs cargo-zigbuild directly, locked, with the pinned glibc suffix on the target', () => {
    expect(
      zigbuildArgs(
        { target: 'x86_64-unknown-linux-gnu.2.17', manifestPath: 'm', package: 'cowshed-napi', output: 'o' },
        MANIFEST,
      ),
    ).toEqual([
      'zigbuild',
      '--locked',
      '--message-format=json-render-diagnostics',
      '--target',
      'x86_64-unknown-linux-gnu.2.17',
      '--manifest-path',
      MANIFEST,
      '--package',
      'cowshed-napi',
      '--lib',
    ]);
  });

  it('selects the named binary and the release profile when asked', () => {
    const args = zigbuildArgs(
      {
        target: 'aarch64-unknown-linux-musl',
        manifestPath: 'm',
        package: 'cowshed-cli',
        bin: 'cowshed',
        output: 'o',
        release: true,
      },
      MANIFEST,
    );
    expect(args.slice(-3)).toEqual(['--release', '--bin', 'cowshed']);
    expect(args).not.toContain('--lib');
  });

  it('names the bare triple cargo sees under a glibc suffix', () => {
    expect(cargoTriple('x86_64-unknown-linux-gnu.2.17')).toBe('x86_64-unknown-linux-gnu');
    expect(cargoTriple('aarch64-unknown-linux-musl')).toBe('aarch64-unknown-linux-musl');
  });

  it('names the shell when a build lacks the triple rust-std, and stays silent otherwise', () => {
    const absent = { path: '/sysroot/lib/rustlib/aarch64-unknown-linux-gnu/lib', exists: false };
    const remedy = missingRustStdRemedy('cowshed:cli-arm64-linux', 'aarch64-unknown-linux-gnu.2.17', absent);
    expect(remedy).toContain('rustc has no standard library for aarch64-unknown-linux-gnu');
    expect(remedy).toContain("this rustc is not the checkout's shell's");
    expect(missingRustStdRemedy('c', 'aarch64-unknown-linux-gnu', { ...absent, exists: true })).toBeNull();
    // rustc could not answer: no claim about the shell.
    expect(missingRustStdRemedy('c', 'aarch64-unknown-linux-gnu', null)).toBeNull();
  });

  it("drops the shell's compilers for the artifact's triple and keeps everything else", () => {
    const env = zigbuildEnv(
      {
        CC_x86_64_unknown_linux_gnu: '/nix/store/cc-wrapper/bin/cc',
        'CC_x86_64-unknown-linux-gnu': '/nix/store/cc-wrapper/bin/cc',
        CXX_x86_64_unknown_linux_gnu: '/nix/store/cc-wrapper/bin/c++',
        AR_x86_64_unknown_linux_gnu: 'ar',
        RANLIB_x86_64_unknown_linux_gnu: 'ranlib',
        CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER: 'cc',
        CC_aarch64_unknown_linux_gnu: 'kept-other-triple',
        CC: 'kept-generic',
        PATH: '/bin',
      },
      'x86_64-unknown-linux-gnu.2.17',
    );
    expect(env).toEqual({ CC_aarch64_unknown_linux_gnu: 'kept-other-triple', CC: 'kept-generic', PATH: '/bin' });
  });

  it("reads the binary's executable from its artifact message", () => {
    const line = artifactLine({
      manifest: MANIFEST,
      kind: ['bin'],
      name: 'cowshed',
      filenames: ['/repo/target/x86_64-unknown-linux-musl/release/cowshed'],
      executable: '/repo/target/x86_64-unknown-linux-musl/release/cowshed',
    });
    expect(artifactFile(line, MANIFEST, { kind: 'bin', name: 'cowshed' })).toBe(
      '/repo/target/x86_64-unknown-linux-musl/release/cowshed',
    );
    expect(artifactFile(line, MANIFEST, { kind: 'bin', name: 'other' })).toBeNull();
    expect(artifactFile(line, '/repo/elsewhere/Cargo.toml', { kind: 'bin', name: 'cowshed' })).toBeNull();
  });

  it("reads the cdylib's shared object, not the rlib beside it", () => {
    const line = artifactLine({
      manifest: MANIFEST,
      kind: ['cdylib', 'rlib'],
      name: 'cowshed_napi',
      filenames: [
        '/repo/target/x86_64-unknown-linux-gnu/debug/libcowshed_napi.rlib',
        '/repo/target/x86_64-unknown-linux-gnu/debug/libcowshed_napi.so',
      ],
      executable: null,
    });
    expect(artifactFile(line, MANIFEST, { kind: 'cdylib' })).toBe(
      '/repo/target/x86_64-unknown-linux-gnu/debug/libcowshed_napi.so',
    );
  });

  it('ignores the other messages cargo prints', () => {
    expect(artifactFile('{"reason":"build-finished","success":true}', MANIFEST, { kind: 'cdylib' })).toBeNull();
    expect(artifactFile('', MANIFEST, { kind: 'cdylib' })).toBeNull();
  });

  it('refuses an artifact message that breaks the contract instead of skipping it', () => {
    expect(() =>
      artifactFile('{"reason":"compiler-artifact","manifest_path":7}', MANIFEST, { kind: 'cdylib' }),
    ).toThrow('does not match the artifact contract');
  });

  it('finds the dep-info cargo uplifts beside an artifact: its file name with any extension replaced by .d', () => {
    const uplifted: [artifact: string, depInfo: string][] = [
      // The static CLI has no extension; the addon's shared object and a Windows executable lose theirs.
      [
        '/repo/target/x86_64-unknown-linux-musl/release/cowshed',
        '/repo/target/x86_64-unknown-linux-musl/release/cowshed.d',
      ],
      [
        '/repo/target/x86_64-unknown-linux-gnu/debug/libcowshed_napi.so',
        '/repo/target/x86_64-unknown-linux-gnu/debug/libcowshed_napi.d',
      ],
      [
        '/repo/target/x86_64-pc-windows-gnu/release/cowshed.exe',
        '/repo/target/x86_64-pc-windows-gnu/release/cowshed.d',
      ],
      // A dot in a directory is no extension of the file.
      ['/repo/v1.2/target/release/cowshed', '/repo/v1.2/target/release/cowshed.d'],
    ];
    for (const [artifact, depInfo] of uplifted) expect(depInfoPath(artifact)).toBe(depInfo);
  });

  it('names the inputs of a build from the dep-info beside its artifact, or why it cannot', async () => {
    await inTemporaryDirectory(async (root) => {
      const manifest = join(root, 'crates/cli/Cargo.toml');
      const built = join(root, 'target/x86_64-unknown-linux-musl/release/cowshed');
      const depInfo = join(root, 'target/x86_64-unknown-linux-musl/release/cowshed.d');
      await mkdir(dirname(manifest), { recursive: true });
      // What Cargo resolves for the build's manifest: the one crate, which reaches nothing.
      const cargo = {
        root,
        local: [{ id: 'path:cli', name: 'cli', version: '0.1.0', manifest }],
        pinned: new Map(),
        edges: new Map([['path:cli', []]]),
      };
      // Outside a Git work tree there is nothing to name an input relative to.
      expect(buildInputsOf(built, manifest, cargo)).toEqual({
        ok: false,
        error: `${dirname(manifest)} is not in a Git work tree, so no input can be named`,
      });
      execFileSync('git', ['init', '-q', root]);
      expect(buildInputsOf(built, manifest, cargo)).toEqual({
        ok: false,
        error: `${depInfo} does not exist: cargo wrote no dep-info beside ${built}`,
      });
      const files = {
        '.gitignore': 'target/\n',
        'Cargo.toml': '[workspace]\nmembers = ["crates/cli"]\n',
        'Cargo.lock': '# lock\n',
        'crates/cli/Cargo.toml': '[package]\nname = "cli"\n',
        'crates/cli/src/main.rs': 'fn main() {}\n',
      };
      for (const [file, text] of Object.entries(files)) {
        await mkdir(dirname(join(root, file)), { recursive: true });
        await writeFile(join(root, file), text);
      }
      await mkdir(dirname(depInfo), { recursive: true });
      // A registry file whose tail is no tracked path is no input of this checkout.
      await writeFile(depInfo, `${built}: /registry/src/foo-1.0/src/lib.rs\n`);
      expect(buildInputsOf(built, manifest, cargo)).toEqual({
        ok: false,
        error: `${depInfo} names no file of ${root}`,
      });
      // Compiled in a sibling clone, as a shed's cloned target directory records it.
      const depInfoText = `${built}: /elsewhere/clone/crates/cli/src/main.rs\n`;
      await writeFile(depInfo, depInfoText);
      const producer = { project: 'cli', target: 'cli-x64-linux' };
      const expected = cargoBuildInputs(root, depInfoText, cargo, producer);
      if (expected === null) throw new Error('The fixture dep-info must name its tracked source');
      expect(buildInputsOf(built, manifest, cargo, producer)).toEqual({
        ok: true,
        value: expected,
      });
      expect(expected.cargoLock).toEqual({ file: 'Cargo.lock', packages: { 'cli 0.1.0': [] } });
      // A resolve of another workspace names none of the crates rustc read.
      expect(buildInputsOf(built, manifest, { ...cargo, local: [] }, producer)).toEqual({
        ok: false,
        error: `${depInfo}: the Cargo resolve of ${root} holds no package for the crates the dep-info names (crates/cli/Cargo.toml)`,
      });
    });
  });

  it('publishes the artifact and its input record into the output directory and leaves nothing partial', async () => {
    await inTemporaryDirectory(async (root) => {
      const built = join(root, 'target/release/artifact');
      await mkdir(dirname(built), { recursive: true });
      await writeFile(built, 'artifact bytes');
      const record: BuildInputRecord = {
        version: 1,
        files: { 'crates/cli/src/main.rs': '0'.repeat(64) },
        producer: { project: 'cli', target: 'cli-x64-linux' },
      };
      const published: [ZigbuildArtifact, string][] = [
        [{ kind: 'bin', name: 'cowshed' }, join(root, '.cache/bin/linux-x64/cowshed')],
        [{ kind: 'cdylib' }, join(root, 'dist/native/linux-x64-gnu/cowshed.linux-x64-gnu.node')],
      ];
      for (const [artifact, output] of published) {
        await publishArtifact(built, output, artifact, record);
        expect(await readFile(output, 'utf8')).toBe('artifact bytes');
        if (artifact.kind === 'bin') expect((await stat(output)).mode & 0o111).toBe(0o111);
        const directory = dirname(output);
        expect(JSON.parse(await readFile(join(directory, BUILD_INPUTS_FILE), 'utf8'))).toEqual(record);
        expect((await readdir(directory)).sort()).toEqual([BUILD_INPUTS_FILE, basename(output)]);
      }
    });
  });

  it('leases tokens from an inherited CPU pool into a dedicated sub-pool FIFO so siblings cannot starve rustc', async () => {
    const made = await createCpuPool(4, new Promise<void>(() => {}), null);
    if (!made.ok) throw new Error(made.error);
    try {
      const leased = await acquireZigbuildCpuPool({ ...made.pool.environment }, 'cowshed:napi-x64-linux');
      if (!leased.ok) throw new Error(leased.error);
      try {
        expect(leased.value.env.CARGO_BUILD_JOBS).toBe('4');
        expect(leased.value.env.CARGO_MAKEFLAGS).toMatch(/^-j --jobserver-auth=fifo:\/\S+$/);
        expect(leased.value.env.CARGO_MAKEFLAGS).not.toBe(made.pool.environment.CARGO_MAKEFLAGS);
        const subPool = readInheritedCpuPool(leased.value.env);
        expect(subPool?.tokens).toBe(4);
        expect(subPool?.socket).not.toBe(readInheritedCpuPool(made.pool.environment)?.socket);
      } finally {
        await leased.value.release();
      }
    } finally {
      await made.pool.close();
    }
  });

  it('serializes conflicting Cargo lock groups at 0 CPU tokens while admitting disjoint peers beside them', async () => {
    const made = await createCpuPool(8, new Promise<void>(() => {}), null);
    if (!made.ok) throw new Error(made.error);
    try {
      const first = await acquireZigbuildCpuPool({ ...made.pool.environment }, 'cowshed:helper-bin-arm64-linux', {
        want: 4,
        lockIds: ['cargo-build:/repo/target:release'],
      });
      if (!first.ok) throw new Error(first.error);
      expect(first.value.tokens).toBe(4);

      // Conflicting release build queues at 0 CPU tokens until `first` finishes.
      const blockedCli = acquireZigbuildCpuPool({ ...made.pool.environment }, 'cowshed:cli-x64-linux', {
        want: 4,
        lockIds: ['cargo-build:/repo/target:release'],
      });
      // Disjoint debug build behind it gets its full 4 tokens immediately.
      const disjointDebug = await acquireZigbuildCpuPool({ ...made.pool.environment }, 'cowshed:napi-debug', {
        want: 4,
        lockIds: ['cargo-build:/repo/target:debug'],
      });
      if (!disjointDebug.ok) throw new Error(disjointDebug.error);
      expect(disjointDebug.value.tokens).toBe(4);

      // Releasing `first` unblocks `blockedCli` with its full 4 tokens (never a stranded partial grant).
      await first.value.release();
      const cli = await blockedCli;
      if (!cli.ok) throw new Error(cli.error);
      expect(cli.value.tokens).toBe(4);
      expect(cli.value.env.CARGO_BUILD_JOBS).toBe('4');
      await cli.value.release();
      await disjointDebug.value.release();
    } finally {
      await made.pool.close();
    }
  });

  //#region smoo/cowshed!n/a-closed-sub-pool-leaves-its-holder-whole
  it("leaves the executor able to load Nx's native binding once its CPU lease closes, under the shell's Node", () => {
    // Nx forks the executor with the Node the shell puts on PATH, and the executor reads its Cargo resolution, which
    // loads Nx's native binding from the workspace, in the process that just closed its sub-pool's socket and fifo.
    // The child runs the compiled modules Nx loads, in that order.
    const dist = (module: string): string => JSON.stringify(pathToFileURL(join(PACKAGE_ROOT, 'dist', module)).href);
    const program = [
      `import { createCpuPool } from ${dist('executors/bounded-exec/cpu-pool.js')};`,
      `import { acquireZigbuildCpuPool } from ${dist('executors/cargo-zigbuild/executor.js')};`,
      `import { loadWorkspaceNx } from ${dist('workspace-index.js')};`,
      'const parent = await createCpuPool(2, new Promise(() => {}), null);',
      'if (!parent.ok) throw new Error(parent.error);',
      "const leased = await acquireZigbuildCpuPool({ ...parent.pool.environment }, 'cowshed:helper-bin-x64-linux');",
      'if (!leased.ok) throw new Error(leased.error);',
      'await leased.value.release();',
      'try {',
      `  process.stdout.write(String(loadWorkspaceNx(${JSON.stringify(WORKSPACE_ROOT)}, 'nx/src/native').IS_WASM));`,
      '} finally {',
      '  await parent.pool.close();',
      '}',
    ].join('\n');
    const child = spawnSync('node', ['--input-type=module', '--eval', program], { encoding: 'utf8' });
    expect({ status: child.status, stdout: child.stdout }, child.stderr).toEqual({ status: 0, stdout: 'false' });
  });
  //#endregion smoo/cowshed!n/a-closed-sub-pool-leaves-its-holder-whole

  it('snapshots built artifact and dep-info under the Cargo lock before release so subsequent overwrites cannot corrupt output, and segregates debug vs release history', async () => {
    await inTemporaryDirectory(async (root) => {
      execFileSync('git', ['init', '-q', root]);
      await mkdir(join(root, 'crates', 'cli', 'src'), { recursive: true });
      await mkdir(join(root, 'fake-bin'), { recursive: true });
      await writeFile(join(root, '.gitignore'), 'target/\n.nx/\ndist/\nfake-bin/\n');
      await writeFile(join(root, 'Cargo.toml'), '[workspace]\nmembers = ["crates/cli"]\nresolver = "2"\n');
      await writeFile(join(root, 'Cargo.lock'), 'version = 3\n\n[[package]]\nname = "cli"\nversion = "0.1.0"\n');
      await writeFile(
        join(root, 'crates', 'cli', 'Cargo.toml'),
        '[package]\nname = "cli"\nversion = "0.1.0"\nedition = "2021"\n',
      );
      await writeFile(join(root, 'crates', 'cli', 'src', 'main.rs'), 'fn main() {}\n');

      const builtRel = 'target/x86_64-unknown-linux-musl/release/cli';
      const builtPath = join(root, builtRel);
      const depPath = `${builtPath}.d`;
      const manifestPath = join(root, 'crates', 'cli', 'Cargo.toml');
      const fakeZigbuild = join(root, 'fake-bin', 'cargo-zigbuild');
      // Synchronize via a local Unix socket: fake cargo-zigbuild signals readiness while holding the Cargo lock,
      // waits until the test queues the competing writer on the same lock, then exits so `onBeforeRelease` snapshots
      // BOTH the artifact AND the `.d` file BEFORE the competing writer mutates BOTH files!
      await writeFile(join(root, 'crates/cli/src/alt.rs'), 'pub const ALT: u32 = 1;\n');
      const syncDir = await ownedSocketDirectory('zig-sync-', 's.sock');
      const syncSock = join(syncDir, 's.sock');
      const producerReady = Promise.withResolvers<void>();
      const releaseProducer = Promise.withResolvers<void>();
      const syncServer = createServer((conn) => {
        producerReady.resolve();
        void releaseProducer.promise.then(() => {
          conn.end('go\n');
        });
      });
      await new Promise<void>((done) => syncServer.listen(syncSock, done));

      const artifactMsg = artifactLine({
        manifest: manifestPath,
        kind: ['bin'],
        name: 'cli',
        filenames: [builtPath],
        executable: builtPath,
      });
      const waitScript = `const net = require('node:net'); const c = net.connect(${JSON.stringify(syncSock)}); c.on('data', () => process.exit(0));`;
      await writeFile(
        fakeZigbuild,
        [
          '#!/bin/sh',
          'set -eu',
          `mkdir -p ${JSON.stringify(dirname(builtPath))}`,
          `printf 'GOOD-SNAPSHOT-BYTES' > ${JSON.stringify(builtPath)}`,
          `printf '%s: %s\\n' ${JSON.stringify(builtPath)} ${JSON.stringify(join(root, 'crates/cli/src/main.rs'))} > ${JSON.stringify(depPath)}`,
          `printf '%s\\n' ${JSON.stringify(artifactMsg)}`,
          `node -e ${JSON.stringify(waitScript)}`,
        ].join('\n'),
        { mode: 0o755 },
      );

      const made = await createCpuPool(4, new Promise<void>(() => {}), { bytes: 32 * 1024 ** 3, source: 'test' });
      if (!made.ok) throw new Error(made.error);
      const inherited = readInheritedCpuPool(made.pool.environment);
      if (inherited === null) throw new Error('expected inherited pool');

      const savedEnv = {
        PATH: process.env.PATH,
        BOUNDED_EXEC_CPU_POOL: process.env.BOUNDED_EXEC_CPU_POOL,
        BOUNDED_EXEC_CPU_TOKENS: process.env.BOUNDED_EXEC_CPU_TOKENS,
        CARGO_MAKEFLAGS: process.env.CARGO_MAKEFLAGS,
        MAKEFLAGS: process.env.MAKEFLAGS,
        NX_TASK_TARGET_PROJECT: process.env.NX_TASK_TARGET_PROJECT,
        NX_TASK_TARGET_TARGET: process.env.NX_TASK_TARGET_TARGET,
        NX_TASK_TARGET_CONFIGURATION: process.env.NX_TASK_TARGET_CONFIGURATION,
      };
      try {
        Object.assign(process.env, made.pool.environment, {
          PATH: `${join(root, 'fake-bin')}:${savedEnv.PATH ?? ''}`,
          NX_TASK_TARGET_PROJECT: 'cli',
          NX_TASK_TARGET_TARGET: 'cli-x64-linux',
          NX_TASK_TARGET_CONFIGURATION: 'production',
        });

        const releaseLock = deriveCargoLockIds({
          buildDirectory: join(root, 'target'),
          targetDirectory: join(root, 'target'),
          profileDir: 'release',
          targetTriple: 'x86_64-unknown-linux-musl',
        });
        const executorPromise = cargoZigbuildExecutor(
          {
            target: 'x86_64-unknown-linux-musl',
            manifestPath: 'crates/cli/Cargo.toml',
            package: 'cli',
            bin: 'cli',
            release: true,
            output: 'dist/bin/linux-x64/cli',
          },
          { root },
        );

        // Wait until fake cargo-zigbuild is actually running under the Cargo lock (racing against early failure!).
        await Promise.race([
          producerReady.promise,
          executorPromise.then((early) => {
            throw new Error(`cargoZigbuildExecutor exited before producer readiness: success=${early.success}`);
          }),
        ]);

        // Now queue the competing writer on the SAME release Cargo lock; `onQueued` fires as soon as the
        // pool actor has queued it behind `cli`, then we release the fake compiler and assert BOTH files
        // are mutated AFTER lock release while published outputs come strictly from the pre-release snapshot!
        let corrupterRan = false;
        const corrupterQueued = Promise.withResolvers<void>();
        const corrupter = holdLease(
          inherited.socket,
          { op: 'cpu-pool', version: 2, want: 1, task: 'post-lock-overwriter', lockIds: [...releaseLock] },
          'post-lock-overwriter',
          new CpuLeaseWait(),
          () => corrupterQueued.resolve(),
        ).then(async (lease) => {
          expect(lease.granted).toBe(true);
          if (lease.granted) {
            try {
              await writeFile(builtPath, 'CORRUPTED-AFTER-LOCK');
              await writeFile(depPath, `${builtPath}: ${join(root, 'crates/cli/src/alt.rs')}\n`);
              corrupterRan = true;
            } finally {
              lease.release();
            }
          }
        });
        await Promise.race([
          corrupterQueued.promise,
          corrupter.then(() => {
            throw new Error('corrupter settled before queueing behind Cargo lock');
          }),
        ]);
        expect(corrupterRan).toBe(false);

        releaseProducer.resolve();
        const [res] = await Promise.all([executorPromise, corrupter]);
        expect(res.success).toBe(true);
        expect(corrupterRan).toBe(true);
        // Both live files were overwritten after lock release...
        expect(await readFile(builtPath, 'utf8')).toBe('CORRUPTED-AFTER-LOCK');
        expect(await readFile(depPath, 'utf8')).toContain('alt.rs');
        // ...yet BOTH the published binary AND `.build-inputs.json` came strictly from the pre-release snapshot!
        expect(await readFile(join(root, 'dist/bin/linux-x64/cli'), 'utf8')).toBe('GOOD-SNAPSHOT-BYTES');
        const publishedInputs = await readFile(join(root, 'dist/bin/linux-x64', BUILD_INPUTS_FILE), 'utf8');
        expect(publishedInputs).toContain('crates/cli/src/main.rs');
        expect(publishedInputs).not.toContain('crates/cli/src/alt.rs');
        // Verdict directory must segregate configuration (`cli:cli-x64-linux:production`).
        const verdictFiles = await readdir(join(root, '.nx', 'workspace-data', 'bounded-exec'));
        expect(verdictFiles.some((name) => name.includes('production'))).toBe(true);

        // Test BOTH sides of the atomic `publishArtifact` commit boundary:
        const sampleInputs = cargoBuildInputs(root, `${builtPath}: ${join(root, 'crates/cli/src/main.rs')}\n`, {
          root,
          local: [{ id: 'path:cli', name: 'cli', version: '0.1.0', manifest: manifestPath }],
          pinned: new Map(),
          edges: new Map([['path:cli', []]]),
        });
        if (sampleInputs === null) throw new Error('expected build inputs');

        // (a) Abort AFTER staging copy, BEFORE atomic rename -> `.partial` cleaned up, zero commit!
        const abortMidStage = new AbortController();
        const cancelledOut = join(root, 'dist/bin/linux-x64-cancelled/cli');
        let stagedFileExisted = false;
        await expect(
          publishArtifact(builtPath, cancelledOut, { kind: 'bin', name: 'cli' }, sampleInputs, abortMidStage.signal, {
            onStaged: async () => {
              stagedFileExisted = (await stat(`${cancelledOut}.partial`)).isFile();
              abortMidStage.abort();
            },
          }),
        ).rejects.toThrow(/before atomic rename/);
        expect(stagedFileExisted).toBe(true);
        await expect(stat(cancelledOut)).rejects.toThrow();
        await expect(stat(`${cancelledOut}.partial`)).rejects.toThrow();
        await expect(stat(join(dirname(cancelledOut), BUILD_INPUTS_FILE))).rejects.toThrow();

        // (b) Abort right AFTER atomic rename commits -> artifact AND matching receipt stay consistent!
        const abortPostCommit = new AbortController();
        const committedOut = join(root, 'dist/bin/linux-x64-committed/cli');
        await publishArtifact(
          builtPath,
          committedOut,
          { kind: 'bin', name: 'cli' },
          sampleInputs,
          abortPostCommit.signal,
          {
            onCommitted: () => {
              abortPostCommit.abort();
            },
          },
        );
        expect((await stat(committedOut)).isFile()).toBe(true);
        const committedReceipt = await readFile(join(dirname(committedOut), BUILD_INPUTS_FILE), 'utf8');
        expect(committedReceipt).toContain('crates/cli/src/main.rs');

        // Missing `.d` dep-info MUST fail closed right inside `onBeforeRelease` (no live fallback!).
        await writeFile(
          fakeZigbuild,
          [
            '#!/bin/sh',
            'set -eu',
            `mkdir -p ${JSON.stringify(dirname(builtPath))}`,
            `printf 'NO-DEP-BYTES' > ${JSON.stringify(builtPath)}`,
            `rm -f ${JSON.stringify(depPath)}`,
            `printf '%s\\n' ${JSON.stringify(artifactMsg)}`,
          ].join('\n'),
          { mode: 0o755 },
        );
        const missingDepRes = await cargoZigbuildExecutor(
          {
            target: 'x86_64-unknown-linux-musl',
            manifestPath: 'crates/cli/Cargo.toml',
            package: 'cli',
            bin: 'cli',
            release: true,
            output: 'dist/bin/linux-x64/cli-missing-dep',
          },
          { root },
        );
        expect(missingDepRes.success).toBe(false);
      } finally {
        syncServer.close();
        await rm(syncDir, { recursive: true, force: true });
        for (const [k, v] of Object.entries(savedEnv)) {
          if (v === undefined) delete process.env[k];
          else process.env[k] = v;
        }
        await made.pool.close();
      }
    });
  });
});
