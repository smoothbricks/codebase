import { spawn } from 'node:child_process';
import { existsSync, readFileSync, realpathSync } from 'node:fs';
import { chmod, copyFile, mkdir, mkdtemp, rename, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import {
  type BuildInputProducer,
  buildInputProducer,
  type BuildInputRecord,
  cargoBuildInputs,
  gitWorkspaceRoot,
  writeBuildInputs,
} from '@smoothbricks/build-inputs';
import type { CargoLockResolve } from '@smoothbricks/build-inputs/cargo-closure';
import type { Result } from '@smoothbricks/cargo-retain';
import { workspaceDataDirectoryForWorkspace } from 'nx/src/utils/cache-directory.js';
import typia from 'typia';
import { CargoMetadataError, readCargoResolve } from '../../cargo-source-hash.js';
import { createCpuPool, takeParentCpuTokens } from '../bounded-exec/cpu-pool.js';
import { physicalCores } from '../bounded-exec/host-cores.js';
import {
  deriveCargoLockIds,
  resolveCargoDirectories,
  runMeasuredCompile,
  stableCompileCostKey,
} from '../bounded-exec/native-fixture-compile.js';
import type { MemoryModel } from '../bounded-exec/pool-admission.js';
import { readInheritedCpuPool } from '../bounded-exec/pool-environment.js';
import { taskDirectory } from '../bounded-exec/verdict.js';
import type { CargoZigbuildOptions } from './schema.js';

interface CargoZigbuildContext {
  root: string;
}

/**
 * The fields of cargo's `compiler-artifact` JSON message this executor reads.
 * https://doc.rust-lang.org/cargo/reference/external-tools.html#artifact-messages
 */
export interface CargoArtifactMessage {
  reason: 'compiler-artifact';
  manifest_path: string;
  target: { kind: string[]; name: string };
  filenames: string[];
  executable: string | null;
}

const validateReason = typia.createValidate<{ reason: string }>();
const validateArtifact = typia.createValidate<CargoArtifactMessage>();

/** What one build produces: a named binary, or the package's cdylib. */
export type ZigbuildArtifact = { kind: 'bin'; name: string } | { kind: 'cdylib' };

export function zigbuildArtifact(options: Pick<CargoZigbuildOptions, 'bin'>): ZigbuildArtifact {
  return options.bin === undefined ? { kind: 'cdylib' } : { kind: 'bin', name: options.bin };
}

/**
 * `cargo-zigbuild zigbuild`, not `cargo zigbuild`. Run through cargo, the
 * subcommand inherits `CARGO` naming the real cargo binary and calls it
 * directly, bypassing the `cargo` on PATH; run directly, its inner `cargo` is
 * the PATH one every other cargo target runs. `--locked` keeps Cargo.lock
 * exactly as committed. The glibc suffix stays on `--target`: it is how
 * cargo-zigbuild pins the symbol versions, and cargo itself sees the bare
 * triple.
 */
export function zigbuildArgs(options: CargoZigbuildOptions, manifestPath: string): string[] {
  const artifact = zigbuildArtifact(options);
  return [
    'zigbuild',
    '--locked',
    '--message-format=json-render-diagnostics',
    '--target',
    options.target,
    '--manifest-path',
    manifestPath,
    '--package',
    options.package,
    ...(options.release === true ? ['--release'] : []),
    ...(artifact.kind === 'bin' ? ['--bin', artifact.name] : ['--lib']),
  ];
}

/** `x86_64-unknown-linux-gnu.2.17` → `x86_64-unknown-linux-gnu`. */
export function cargoTriple(target: string): string {
  const glibcSuffix = /\.\d+\.\d+$/.exec(target);
  return glibcSuffix === null ? target : target.slice(0, glibcSuffix.index);
}

/**
 * The remedy for a failed build of `target`, when rustc has no standard library for its triple: every managed shell
 * carries the whole Linux rust-std set, so that rustc is not the one the checkout's shell provides. A build outside it
 * fails in rustc, which names the missing target but not the shell. `libdir` is what
 * `rustc --print target-libdir --target <triple>` printed, or null when rustc could not answer.
 */
export function missingRustStdRemedy(
  command: string,
  target: string,
  libdir: { readonly path: string; readonly exists: boolean } | null,
): string | null {
  if (libdir === null || libdir.exists) return null;
  return (
    `${command}: rustc has no standard library for ${cargoTriple(target)} (${libdir.path} is absent). Every managed ` +
    "shell carries the Linux rust-std set, so this rustc is not the checkout's shell's: enter it (direnv reload) and " +
    'run nx run <project>:<target> again'
  );
}

/** What `rustc --print target-libdir` names for the triple of `target`, and whether it exists; null if rustc failed. */
async function rustLibdir(target: string): Promise<{ readonly path: string; readonly exists: boolean } | null> {
  const child = spawn('rustc', ['--print', 'target-libdir', '--target', cargoTriple(target)], {
    stdio: ['ignore', 'pipe', 'ignore'],
  });
  let printed = '';
  child.stdout.setEncoding('utf8');
  child.stdout.on('data', (chunk: string) => {
    printed += chunk;
  });
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: rustc answers a --print query from its own sysroot without compiling; the enclosing runner's bound ends a hung one
  const code = await new Promise<number | null>((resolve) => {
    child.once('error', () => resolve(null));
    child.once('close', resolve);
  });
  const libdir = printed.trim();
  return code === 0 && libdir !== '' ? { path: libdir, exists: existsSync(libdir) } : null;
}
/**
 * The environment without any compiler or linker named for this triple.
 *
 * cargo-zigbuild supplies the triple's `CC_`/`CXX_`/`AR_`/`RANLIB_` and
 * linker only where none is set, and cc-rs reads the hyphenated spelling
 * before cargo-zigbuild's underscored one. A shell that pins its host
 * compiler for the same triple — a Linux devenv shell pins
 * `CC_x86_64_unknown_linux_gnu` to Nix's cc wrapper for host builds — would
 * otherwise compile the artifact's C against the build host's glibc headers,
 * which is exactly the build-host leak the zig toolchain exists to remove.
 */
export function zigbuildEnv(env: NodeJS.ProcessEnv, target: string, targetCpu?: string): NodeJS.ProcessEnv {
  const triple = cargoTriple(target);
  const underscored = triple.replaceAll('-', '_');
  const owned = new Set([
    ...['CC', 'CXX', 'AR', 'RANLIB'].flatMap((tool) => [`${tool}_${triple}`, `${tool}_${underscored}`]),
    `CARGO_TARGET_${underscored.toUpperCase()}_LINKER`,
  ]);
  const filtered = Object.fromEntries(Object.entries(env).filter(([name]) => !owned.has(name)));
  const cpu = targetCpu?.trim();
  if (cpu !== undefined && cpu.length > 0 && cpu !== 'baseline') {
    const rustflagsKey = `CARGO_TARGET_${underscored.toUpperCase()}_RUSTFLAGS`;
    const existing = filtered[rustflagsKey]?.trim();
    const flag = `-C target-cpu=${cpu}`;
    filtered[rustflagsKey] = existing !== undefined && existing.length > 0 ? `${existing} ${flag}` : flag;
  }
  return filtered;
}

export interface ZigbuildCpuLease {
  readonly env: NodeJS.ProcessEnv;
  readonly tokens: number | null;
  readonly release: () => Promise<void>;
}

export interface ZigbuildCpuLeaseOptions {
  readonly want?: number | undefined;
  readonly memory?: MemoryModel | number | null | undefined;
  readonly lockIds?: readonly string[] | undefined;
}

/**
 * Lease tokens from the enclosing run's CPU pool (`BOUNDED_EXEC_CPU_POOL`) when one is served, giving
 * `cargo-zigbuild` its own uncontested jobserver FIFO and `CARGO_BUILD_JOBS` with optional canonical
 * Cargo `lockIds` and learned memory model so lock-conflicting builds hold 0 CPU tokens and 0 RAM
 * until the active Cargo lock holder finishes.
 */
export async function acquireZigbuildCpuPool(
  baseEnv: NodeJS.ProcessEnv,
  task?: string,
  options: ZigbuildCpuLeaseOptions = {},
): Promise<Result<ZigbuildCpuLease, string>> {
  const inherited = readInheritedCpuPool(baseEnv);
  if (inherited === null) {
    return { ok: true, value: { env: baseEnv, tokens: null, release: async () => {} } };
  }
  const want = options.want ?? inherited.tokens;
  const grant = await takeParentCpuTokens(inherited, want, options.memory ?? null, {
    ...(task === undefined ? {} : { task }),
    ...(options.lockIds !== undefined && options.lockIds.length > 0 ? { lockIds: options.lockIds } : {}),
  });
  if (!grant.granted) {
    if (grant.cause === 'absent') {
      return { ok: true, value: { env: baseEnv, tokens: null, release: async () => {} } };
    }
    return {
      ok: false,
      error: `cowshed: cpu-pool parent pool refused: ${grant.reason}; refusing to run the command`,
    };
  }
  const created = await createCpuPool(grant.tokens, grant.closed, null);
  if (!created.ok) {
    grant.release();
    return {
      ok: false,
      error: `cowshed: cpu pool unavailable: ${created.error}; refusing to run the command`,
    };
  }
  return {
    ok: true,
    value: {
      tokens: grant.tokens,
      env: {
        ...baseEnv,
        ...created.pool.environment,
        CARGO_BUILD_JOBS: String(grant.tokens),
      },
      release: async () => {
        try {
          await created.pool.close();
        } finally {
          grant.release();
        }
      },
    },
  };
}

/**
 * The artifact file one cargo JSON message names, or null when the message is
 * about anything else. `manifestPath` must be canonical, as cargo reports it.
 */
export function artifactFile(line: string, manifestPath: string, artifact: ZigbuildArtifact): string | null {
  if (!line.startsWith('{')) return null;
  const parsed: unknown = JSON.parse(line);
  const header = validateReason(parsed);
  if (!header.success) {
    throw new Error(`cargo emitted a JSON message without a reason: ${line}`);
  }
  if (header.data.reason !== 'compiler-artifact') return null;
  const message = validateArtifact(parsed);
  if (!message.success) {
    throw new Error(
      `cargo compiler-artifact message does not match the artifact contract: ${JSON.stringify(message.errors)}`,
    );
  }
  const { data } = message;
  if (data.manifest_path !== manifestPath) return null;
  if (artifact.kind === 'bin') {
    return data.target.kind.includes('bin') && data.target.name === artifact.name ? data.executable : null;
  }
  if (!data.target.kind.includes('cdylib')) return null;
  return data.filenames.find((file) => file.endsWith('.so')) ?? null;
}

/**
 * The dep-info file cargo uplifts beside an artifact, which lists every source rustc read for it: the artifact's file
 * name with any extension replaced by `.d`. The static CLI `cowshed` has none (`cowshed.d`); the addon
 * `libcowshed_napi.so` loses its `.so`.
 */
export function depInfoPath(built: string): string {
  const { dir, name } = path.parse(built);
  return path.join(dir, `${name}.d`);
}

/**
 * The input record (build-inputs.ts) of the build that wrote `built`, or why none can be made: the record
 * `smoo-nx-build-inputs` writes after a macOS build, from the dep-info beside the artifact, so one link check judges
 * both. `cargo` is the resolve Cargo reports for the build's manifest, which names the workspace manifest and the
 * lockfile closure the record states. `producer` is the Nx task running the build, which the executor reads from its
 * environment.
 */
export function buildInputsOf(
  built: string,
  manifestPath: string,
  cargo: CargoLockResolve,
  producer?: BuildInputProducer,
  depInfoFile?: string,
): Result<BuildInputRecord, string> {
  const directory = path.dirname(manifestPath);
  const workspaceRoot = gitWorkspaceRoot(directory);
  if (workspaceRoot === null) {
    return { ok: false, error: `${directory} is not in a Git work tree, so no input can be named` };
  }
  const depInfo = depInfoFile ?? depInfoPath(built);
  if (!existsSync(depInfo)) {
    return { ok: false, error: `${depInfo} does not exist: cargo wrote no dep-info beside ${built}` };
  }
  let record: BuildInputRecord | null;
  try {
    record = cargoBuildInputs(workspaceRoot, readFileSync(depInfo, 'utf8'), cargo, producer);
  } catch (error) {
    return { ok: false, error: `${depInfo}: ${error instanceof Error ? error.message : String(error)}` };
  }
  if (record === null) return { ok: false, error: `${depInfo} names no file of ${workspaceRoot}` };
  return { ok: true, value: record };
}

/**
 * Writes the artifact and its input record into the directory `output` is in, which the target declares as its Nx
 * output (`{options.output}/../`), so a cache hit restores both. The artifact is copied then renamed, so the output
 * path never holds a partial file, and the record follows it. Honors `signal` across staging up to immediately before
 * the final atomic `rename`, deleting staged temp files on cancellation without committing; once `rename` commits,
 * writes the matching build-inputs receipt cleanly so artifact and receipt never diverge.
 */
export async function publishArtifact(
  built: string,
  output: string,
  artifact: ZigbuildArtifact,
  inputs: BuildInputRecord,
  signal?: AbortSignal,
  lifecycle?: {
    readonly onStaged?: () => Promise<void> | void;
    readonly onCommitted?: () => Promise<void> | void;
  },
): Promise<void> {
  const assertNotCancelled = (stage: string): void => {
    if (signal?.aborted === true) {
      throw new Error(`publication cancelled ${stage}`);
    }
  };
  assertNotCancelled('before staging');
  const directory = path.dirname(output);
  await mkdir(directory, { recursive: true });
  const staging = `${output}.partial`;
  let committed = false;
  try {
    await copyFile(built, staging);
    assertNotCancelled('after copying staged artifact');
    if (artifact.kind === 'bin') {
      await chmod(staging, 0o755);
    }
    await lifecycle?.onStaged?.();
    assertNotCancelled('before atomic rename');
    await rename(staging, output);
    committed = true;
    await lifecycle?.onCommitted?.();
    writeBuildInputs(directory, inputs);
  } catch (error) {
    if (!committed) {
      await rm(staging, { force: true }).catch(() => {});
    }
    throw error;
  }
}

const ZIGBUILD_TIMEOUT_MS = 1_200_000;

export default async function cargoZigbuildExecutor(
  options: CargoZigbuildOptions,
  context: CargoZigbuildContext,
): Promise<{ success: boolean }> {
  const producer = buildInputProducer(process.env);
  const manifestPath = realpathSync(path.resolve(context.root, options.manifestPath));
  const output = path.resolve(context.root, options.output);
  const artifact = zigbuildArtifact(options);
  const args = zigbuildArgs(options, manifestPath);
  const command = `cargo-zigbuild ${args.join(' ')}`;
  const profileDir = options.release === true ? 'release' : 'debug';
  // Segregate debug vs release history explicitly via configuration/profile suffix.
  const taskId =
    producer === undefined
      ? undefined
      : `${producer.project}:${producer.target}:${producer.configuration ?? profileDir}`;
  const buildEnv = zigbuildEnv(process.env, options.target, options.targetCpu);
  const inherited = readInheritedCpuPool(buildEnv);
  const crateDir = path.dirname(manifestPath);
  const dirs = resolveCargoDirectories(crateDir, context.root, buildEnv, { manifestPath });
  const triple = cargoTriple(options.target);
  const lockIds = deriveCargoLockIds({
    buildDirectory: dirs.buildDirectory,
    targetDirectory: dirs.targetDirectory,
    profileDir,
    targetTriple: triple,
  });
  const costKey =
    taskId ??
    stableCompileCostKey({
      workspaceRoot: context.root,
      cargoRoot: dirs.cargoRoot,
      compileArgs: args,
      target: triple,
      profile: profileDir,
      toolchain: buildEnv.RUSTUP_TOOLCHAIN ?? '',
    });
  const verdictDir = taskDirectory(workspaceDataDirectoryForWorkspace(context.root), costKey);

  // Cancel the compile tree cleanly on SIGINT/SIGTERM/SIGHUP.
  const cancelController = new AbortController();
  const onSignal = (): void => cancelController.abort();
  process.on('SIGINT', onSignal);
  process.on('SIGTERM', onSignal);
  process.on('SIGHUP', onSignal);

  let built: string | null = null;
  let stdoutParseError: unknown = null;
  let snapshotDir: string | null = null;
  let snappedArtifact: string | null = null;
  let snappedDepInfo: string | null = null;

  try {
    const compileResult = await runMeasuredCompile({
      label: taskId ?? `cargo-zigbuild:${options.package}:${triple}:${profileDir}`,
      workload: 'rust-build',
      demandJobs: inherited?.tokens ?? physicalCores(),
      cwd: crateDir,
      env: buildEnv,
      inherited,
      lockIds,
      timeoutMs: ZIGBUILD_TIMEOUT_MS,
      verdictDirectory: verdictDir,
      setCargoBuildJobs: true,
      withdrawn: cancelController.signal,
      appendStderr: (chunk) => process.stderr.write(chunk),
      spawnTarget: () => ({
        file: 'cargo-zigbuild',
        args,
        onStdoutLine: (line) => {
          if (stdoutParseError !== null) return;
          try {
            built = artifactFile(line, manifestPath, artifact) ?? built;
          } catch (error) {
            stdoutParseError = error;
          }
        },
      }),
      // Capture a private snapshot of BOTH the built artifact AND its `.d` dep-info WHILE still
      // holding the Cargo lock so a subsequent Cargo build on the same target directory cannot
      // overwrite bytes or dep-info before publication. Missing/malformed dep-info or cancellation
      // fails closed right here (no live `.d` fallback after lock release!).
      onBeforeRelease: async (signal: AbortSignal) => {
        if (signal.aborted) {
          throw new Error('compile cancelled before artifact snapshot');
        }
        if (stdoutParseError !== null) {
          throw stdoutParseError;
        }
        if (built === null) {
          const wanted = artifact.kind === 'bin' ? `binary ${artifact.name}` : 'cdylib';
          throw new Error(`cargo reported no ${wanted} artifact for ${options.package} at ${manifestPath}`);
        }
        const srcDepInfo = depInfoPath(built);
        if (!existsSync(srcDepInfo)) {
          throw new Error(`${srcDepInfo} does not exist: cargo wrote no dep-info beside ${built}`);
        }
        const depText = readFileSync(srcDepInfo, 'utf8');
        if (depText.trim().length === 0 || !depText.includes(':')) {
          throw new Error(`${srcDepInfo}: malformed or empty dep-info beside ${built}`);
        }
        snapshotDir = await mkdtemp(path.join(tmpdir(), 'smoo-zigbuild-snap-'));
        const snapArt = path.join(snapshotDir, path.basename(built));
        await copyFile(built, snapArt);
        const snapDep = path.join(snapshotDir, path.basename(srcDepInfo));
        await copyFile(srcDepInfo, snapDep);
        if (signal.aborted) {
          throw new Error('compile cancelled during artifact snapshot');
        }
        snappedArtifact = snapArt;
        snappedDepInfo = snapDep;
      },
    });

    if (stdoutParseError !== null) {
      throw stdoutParseError;
    }

    if (cancelController.signal.aborted) {
      console.error(`${command}: cancelled before publication`);
      return { success: false };
    }

    if (!compileResult.ok) {
      if (compileResult.error?.startsWith('ENOENT:') === true) {
        console.error(
          `${command}: cargo-zigbuild is not on PATH, which every managed devenv shell carries; run the target in the ` +
            "checkout's shell: direnv exec <checkout> nx run <project>:<target>",
        );
        return { success: false };
      }
      if (
        compileResult.error?.startsWith('cowshed: cpu-pool') === true ||
        compileResult.error?.startsWith('cowshed: cpu pool') === true
      ) {
        console.error(`${command}: ${compileResult.error}; refusing to run the command`);
        return { success: false };
      }
      console.error(
        `${command}: ${compileResult.error ?? `exited with ${compileResult.signal ?? `status ${compileResult.exitCode}`}`}`,
      );
      const remedy = missingRustStdRemedy(command, options.target, await rustLibdir(options.target));
      if (remedy !== null) console.error(remedy);
      return { success: false };
    }

    if (built === null || snappedArtifact === null || snappedDepInfo === null) {
      const wanted = artifact.kind === 'bin' ? `binary ${artifact.name}` : 'cdylib';
      console.error(
        `${command}: cargo reported no ${wanted} artifact/dep-info pair for ${options.package} at ${manifestPath}`,
      );
      return { success: false };
    }

    // From the dep-info snapshotted under the Cargo lock, before the artifact is published: a build whose inputs cannot
    // be named leaves the output as it was, and bytes written by a later build cannot corrupt this publication.
    const publishStartedAt = Date.now();
    let cargo: CargoLockResolve;
    try {
      cargo = await readCargoResolve(manifestPath, context.root);
    } catch (error) {
      if (!(error instanceof CargoMetadataError)) throw error;
      console.error(`${command}: ${error.message}`);
      return { success: false };
    }
    if (cancelController.signal.aborted) {
      console.error(`${command}: cancelled before publication`);
      return { success: false };
    }
    const inputs = buildInputsOf(built, manifestPath, cargo, producer, snappedDepInfo);
    if (!inputs.ok) {
      console.error(`${command}: ${inputs.error}`);
      return { success: false };
    }
    if (cancelController.signal.aborted) {
      console.error(`${command}: cancelled before writing published output`);
      return { success: false };
    }
    try {
      await publishArtifact(snappedArtifact, output, artifact, inputs.value, cancelController.signal);
    } catch (error) {
      if (cancelController.signal.aborted) {
        console.error(`${command}: ${error instanceof Error ? error.message : String(error)}`);
        return { success: false };
      }
      throw error;
    }
    const publishMs = Date.now() - publishStartedAt;
    process.stderr.write(
      `cowshed: cargo-zigbuild published task=${taskId ?? options.package} queue_wait_ms=${compileResult.queueWaitMs} tokens=${compileResult.grantedTokens ?? 'ungranted'}/${compileResult.wantJobs} cargo_ms=${compileResult.compileMs} publish_ms=${publishMs} peak_bytes=${compileResult.peakBytes ?? 'unmeasured'}\n`,
    );
    console.log(`${path.relative(context.root, built)} -> ${path.relative(context.root, output)}`);
    return { success: true };
  } finally {
    process.removeListener('SIGINT', onSignal);
    process.removeListener('SIGTERM', onSignal);
    process.removeListener('SIGHUP', onSignal);
    if (snapshotDir !== null) {
      await rm(snapshotDir, { recursive: true, force: true }).catch(() => {});
    }
  }
}
