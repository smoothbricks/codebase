import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  copyFileSync,
  existsSync,
  linkSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { dirname, isAbsolute, join, relative, resolve } from 'node:path';
import typia from 'typia';

/** Relative path under the Cargo target directory holding cross-test build metadata for a triple. */
const NEXTEST_CROSS_SUBDIR = 'nextest-cross';

interface CargoMetadataPackage {
  readonly id: string;
  readonly name: string;
}

interface CargoMetadataDocument {
  readonly target_directory: string;
  readonly packages: readonly CargoMetadataPackage[];
}

interface NextestLibdir {
  readonly status: string;
  readonly path?: string;
}

interface NextestPlatform {
  readonly platform?: {
    readonly triple?: string;
  };
  readonly libdir?: NextestLibdir;
}

interface NextestNonTestBinary {
  readonly name: string;
  readonly kind: string;
  readonly path: string;
  readonly 'build-platform': string;
}

interface NextestRustBinary {
  readonly 'binary-id': string;
  readonly 'binary-name': string;
  readonly 'package-id': string;
  readonly kind: string;
  readonly 'binary-path': string;
  readonly 'build-platform': string;
}

interface NextestBuildMeta {
  readonly 'target-directory': string;
  readonly 'build-directory'?: string;
  readonly 'base-output-directories': readonly string[];
  readonly 'non-test-binaries': Readonly<Record<string, readonly NextestNonTestBinary[]>>;
  readonly 'build-script-out-dirs': Readonly<Record<string, string>>;
  readonly 'build-script-info'?: Readonly<Record<string, object>>;
  readonly 'linked-paths': readonly string[];
  readonly platforms?: {
    readonly host?: NextestPlatform;
    readonly targets?: readonly NextestPlatform[];
  };
  readonly 'target-platforms'?: readonly object[];
  readonly 'target-platform'?: string | null;
}

interface NextestBinariesMetadata {
  readonly 'rust-build-meta': NextestBuildMeta;
  readonly 'rust-binaries': Readonly<Record<string, NextestRustBinary>>;
}

const isCargoMetadataDocument = typia.createIs<CargoMetadataDocument>();
const isNextestBinariesMetadata = typia.createIs<NextestBinariesMetadata>();

export interface BuildCrossTestMetadataOptions {
  readonly cwd: string;
  readonly triple: string;
  readonly keyFile: string;
  readonly toolConfigFile?: string;
  readonly env?: Readonly<NodeJS.ProcessEnv>;
}

export interface PackCrossTestSliceOptions {
  readonly cwd: string;
  readonly triple: string;
  readonly packageName: string;
  readonly keyFile: string;
  readonly archiveFile: string;
  readonly lib: boolean;
  readonly bins: boolean;
  readonly tests: readonly string[];
  readonly toolConfigFile?: string;
  readonly env?: Readonly<NodeJS.ProcessEnv>;
}

export interface FilteredSliceMetadata {
  readonly metadata: NextestBinariesMetadata;
  readonly binaryFiles: readonly { readonly src: string; readonly archiveRel: string }[];
}

function runCommandOrThrow(
  command: string,
  args: readonly string[],
  cwd: string,
  env: Readonly<NodeJS.ProcessEnv>,
  captureStdout: boolean,
): string {
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: cargo/nextest/tar/zstd run to completion under the enclosing Nx task bound
  const ran = spawnSync(command, args, {
    cwd,
    env,
    stdio: ['ignore', captureStdout ? 'pipe' : 'inherit', 'inherit'],
    encoding: 'utf8',
    maxBuffer: 256 * 1024 * 1024,
  });
  if (ran.error !== undefined) {
    throw new Error(`${command} ${args.join(' ')} failed to start: ${ran.error.message}`);
  }
  if (ran.status !== 0) {
    throw new Error(`${command} ${args.join(' ')} exited with status ${String(ran.status ?? ran.signal)}`);
  }
  return captureStdout ? ran.stdout : '';
}

function linkOrCopy(src: string, dest: string): void {
  mkdirSync(dirname(dest), { recursive: true });
  try {
    linkSync(src, dest);
  } catch {
    copyFileSync(src, dest);
  }
}

function isStdSharedLib(filename: string): boolean {
  return /^(?:lib)?std-.*\.(?:so|dylib|dll)$/.test(filename);
}

function hasCustomArchiveInclude(cwd: string): boolean {
  const nextestConfig = join(cwd, '.config/nextest.toml');
  if (!existsSync(nextestConfig)) return false;
  const text = readFileSync(nextestConfig, 'utf8');
  return /(?:^|\n)\s*archive\.include\s*=|\[\s*profile\.[^\]\n]+\.archive\s*\]/.test(text);
}

function resolveTargetDirectory(cwd: string, env: Readonly<NodeJS.ProcessEnv>): string {
  const override = env.CARGO_TARGET_DIR;
  if (override !== undefined && override.length > 0) {
    return isAbsolute(override) ? override : resolve(cwd, override);
  }
  return resolve(cwd, 'target');
}

function writeAtomic(path: string, content: string): void {
  mkdirSync(dirname(path), { recursive: true });
  const tmp = `${path}.tmp-${process.pid}`;
  writeFileSync(tmp, content, 'utf8');
  renameSync(tmp, path);
}

/**
 * Stage 1 (`cargo-cross-test-build-<triple>`): compiles every workspace test binary for `triple`
 * in one multicore Cargo pass, stores `cargo-metadata.json` and `binaries-metadata.json` inside
 * `<target>/nextest-cross/<triple>/`, and writes a deterministic build key to both `<target>` and
 * the declared Nx output `keyFile`.
 */
export function buildCrossTestMetadata(options: BuildCrossTestMetadataOptions): {
  key: string;
  targetDirectory: string;
} {
  const env = options.env ?? process.env;
  const cargoBin = env.CARGO !== undefined && env.CARGO.length > 0 ? env.CARGO : 'cargo';
  const cargoMetadataText = runCommandOrThrow(
    cargoBin,
    ['--frozen', 'metadata', '--format-version', '1'],
    options.cwd,
    env,
    true,
  );
  const parsedCargo: unknown = JSON.parse(cargoMetadataText);
  if (!isCargoMetadataDocument(parsedCargo)) {
    throw new Error('cargo metadata did not return target_directory and packages');
  }
  const listArgs = [
    'nextest',
    'list',
    '--workspace',
    '--target',
    options.triple,
    '--frozen',
    '--list-type',
    'binaries-only',
    '--message-format',
    'json',
    '--user-config-file',
    'none',
    ...(options.toolConfigFile === undefined ? [] : ['--tool-config-file', options.toolConfigFile]),
  ];
  const binariesMetadataText = runCommandOrThrow('cargo-nextest', listArgs, options.cwd, env, true);
  const parsedBinaries: unknown = JSON.parse(binariesMetadataText);
  if (!isNextestBinariesMetadata(parsedBinaries)) {
    throw new Error('cargo-nextest list did not return rust-build-meta and rust-binaries');
  }
  const targetDirectory = parsedCargo.target_directory;
  const sidecarDir = join(targetDirectory, NEXTEST_CROSS_SUBDIR, options.triple);
  const key = createHash('sha256').update(options.triple).update('\0').update(binariesMetadataText).digest('hex');

  writeAtomic(join(sidecarDir, 'cargo-metadata.json'), cargoMetadataText);
  writeAtomic(join(sidecarDir, 'binaries-metadata.json'), binariesMetadataText);
  writeAtomic(join(sidecarDir, 'build.key'), `${key}\n`);
  writeAtomic(resolve(options.cwd, options.keyFile), `${key}\n`);
  return { key, targetDirectory };
}

/**
 * Pure filter selecting one crate slice's binaries and metadata out of the workspace's
 * `binaries-metadata.json` and `cargo-metadata.json`.
 */
export function filterSliceMetadata(
  cargoMetadata: CargoMetadataDocument,
  binariesMetadata: NextestBinariesMetadata,
  selection: {
    readonly packageName: string;
    readonly lib: boolean;
    readonly bins: boolean;
    readonly tests: readonly string[];
  },
): FilteredSliceMetadata {
  const pkg = cargoMetadata.packages.find((entry) => entry.name === selection.packageName);
  if (pkg === undefined) {
    throw new Error(`cargo metadata contains no package named ${selection.packageName}`);
  }
  const pkgId = pkg.id;
  const selectAllTargets = !selection.lib && !selection.bins && selection.tests.length === 0;
  const testNames = new Set(selection.tests);
  const targetDir = binariesMetadata['rust-build-meta']['target-directory'];
  const hostTriple = binariesMetadata['rust-build-meta'].platforms?.host?.platform?.triple;
  const targetTriple =
    binariesMetadata['rust-build-meta']['target-platform'] ??
    binariesMetadata['rust-build-meta'].platforms?.targets?.[0]?.platform?.triple;
  const isCrossTarget = hostTriple !== undefined && targetTriple !== undefined && hostTriple !== targetTriple;

  const filteredBinaries: Record<string, NextestRustBinary> = {};
  const filesByArchiveRel = new Map<string, string>();

  const registerTargetFile = (absOrRelPath: string): void => {
    const absPath = isAbsolute(absOrRelPath) ? absOrRelPath : resolve(targetDir, absOrRelPath);
    const rel = relative(targetDir, absPath).split('\\').join('/');
    if (rel === '' || rel.startsWith('..') || isAbsolute(rel)) {
      throw new Error(`binary ${absPath} lies outside target directory ${targetDir}`);
    }
    filesByArchiveRel.set(`target/${rel}`, absPath);
  };

  for (const [id, binary] of Object.entries(binariesMetadata['rust-binaries'])) {
    if (binary['package-id'] !== pkgId) continue;
    // Proc-macro unit-test binaries are compiled for the Linux host (`build-platform: "host"`)
    // and cannot execute on a foreign target host (e.g. macOS arm64 exits 126).
    if (isCrossTarget && binary['build-platform'] === 'host') continue;
    const matches =
      selectAllTargets ||
      (selection.lib && (binary.kind === 'lib' || binary.kind === 'proc-macro')) ||
      (selection.bins && binary.kind === 'bin') ||
      (binary.kind === 'test' && testNames.has(binary['binary-name']));
    if (!matches) continue;
    filteredBinaries[id] = binary;
    registerTargetFile(binary['binary-path']);
  }

  const nonTestBinaries: Record<string, readonly NextestNonTestBinary[]> = {};
  const pkgNonTest = binariesMetadata['rust-build-meta']['non-test-binaries'][pkgId];
  if (pkgNonTest !== undefined && pkgNonTest.length > 0) {
    nonTestBinaries[pkgId] = pkgNonTest;
    for (const entry of pkgNonTest) {
      registerTargetFile(entry.path);
    }
  }

  const buildScriptOutDirs: Record<string, string> = {};
  const pkgOutDir = binariesMetadata['rust-build-meta']['build-script-out-dirs'][pkgId];
  if (pkgOutDir !== undefined) {
    buildScriptOutDirs[pkgId] = pkgOutDir;
  }

  const buildScriptInfo: Record<string, object> = {};
  const pkgScriptInfo = binariesMetadata['rust-build-meta']['build-script-info']?.[pkgId];
  if (pkgScriptInfo !== undefined) {
    buildScriptInfo[pkgId] = pkgScriptInfo;
  }

  const { 'build-directory': _omittedBuildDir, ...restMeta } = binariesMetadata['rust-build-meta'];
  const metadata: NextestBinariesMetadata = {
    'rust-build-meta': {
      ...restMeta,
      'non-test-binaries': nonTestBinaries,
      'build-script-out-dirs': buildScriptOutDirs,
      'build-script-info': buildScriptInfo,
    },
    'rust-binaries': filteredBinaries,
  };

  const binaryFiles = [...filesByArchiveRel.entries()]
    .sort(([left], [right]) => (left < right ? -1 : left > right ? 1 : 0))
    .map(([archiveRel, src]) => ({ src, archiveRel }));
  return { metadata, binaryFiles };
}

function collectStdLibFiles(
  metadata: NextestBinariesMetadata,
): { readonly src: string; readonly archiveRel: string }[] {
  const libs: { readonly src: string; readonly archiveRel: string }[] = [];
  const collectDir = (libdir: NextestLibdir | undefined, destPrefix: string): void => {
    if (libdir?.status !== 'available' || libdir.path === undefined || !existsSync(libdir.path)) return;
    for (const name of readdirSync(libdir.path).sort()) {
      if (isStdSharedLib(name)) {
        libs.push({ src: join(libdir.path, name), archiveRel: `${destPrefix}/${name}` });
      }
    }
  };
  collectDir(metadata['rust-build-meta'].platforms?.host?.libdir, 'target/nextest/libdirs/host');
  const targets = metadata['rust-build-meta'].platforms?.targets ?? [];
  for (let index = 0; index < targets.length; index += 1) {
    collectDir(targets[index]?.libdir, `target/nextest/libdirs/target/${index}`);
  }
  return libs;
}

function fallbackArchiveWithNextest(options: PackCrossTestSliceOptions, env: Readonly<NodeJS.ProcessEnv>): void {
  const absArchive = resolve(options.cwd, options.archiveFile);
  mkdirSync(dirname(absArchive), { recursive: true });
  const args = [
    'nextest',
    'archive',
    '-p',
    options.packageName,
    ...(options.lib ? ['--lib'] : []),
    ...(options.bins ? ['--bins'] : []),
    ...options.tests.flatMap((name) => ['--test', name]),
    '--target',
    options.triple,
    '--frozen',
    '--archive-file',
    options.archiveFile,
    '--user-config-file',
    'none',
    ...(options.toolConfigFile === undefined ? [] : ['--tool-config-file', options.toolConfigFile]),
  ];
  runCommandOrThrow('cargo-nextest', args, options.cwd, env, false);
}

/**
 * Stage 2 (per-slice `cargo-cross-test-crate-archive-*`): packs one slice's `.tar.zst` archive
 * directly from Stage 1's prebuilt binaries with zero Cargo invocations and zero `.cargo-lock`
 * contention. Falls back transparently to `cargo-nextest nextest archive` when custom
 * `archive.include` rules exist or when Stage 1's build key does not match `<target>/`.
 */
export function packCrossTestSlice(options: PackCrossTestSliceOptions): { mode: 'fast-pack' | 'nextest-fallback' } {
  const env = options.env ?? process.env;
  if (hasCustomArchiveInclude(options.cwd)) {
    fallbackArchiveWithNextest(options, env);
    return { mode: 'nextest-fallback' };
  }
  const absKeyFile = resolve(options.cwd, options.keyFile);
  const targetDir = resolveTargetDirectory(options.cwd, env);
  const sidecarDir = join(targetDir, NEXTEST_CROSS_SUBDIR, options.triple);
  const targetKeyFile = join(sidecarDir, 'build.key');
  const cargoMetadataFile = join(sidecarDir, 'cargo-metadata.json');
  const binariesMetadataFile = join(sidecarDir, 'binaries-metadata.json');

  if (
    !existsSync(absKeyFile) ||
    !existsSync(targetKeyFile) ||
    !existsSync(cargoMetadataFile) ||
    !existsSync(binariesMetadataFile)
  ) {
    fallbackArchiveWithNextest(options, env);
    return { mode: 'nextest-fallback' };
  }
  if (readFileSync(absKeyFile, 'utf8').trim() !== readFileSync(targetKeyFile, 'utf8').trim()) {
    fallbackArchiveWithNextest(options, env);
    return { mode: 'nextest-fallback' };
  }

  const cargoMetadataText = readFileSync(cargoMetadataFile, 'utf8');
  const parsedCargo: unknown = JSON.parse(cargoMetadataText);
  const parsedBinaries: unknown = JSON.parse(readFileSync(binariesMetadataFile, 'utf8'));
  if (!isCargoMetadataDocument(parsedCargo) || !isNextestBinariesMetadata(parsedBinaries)) {
    fallbackArchiveWithNextest(options, env);
    return { mode: 'nextest-fallback' };
  }

  const filtered = filterSliceMetadata(parsedCargo, parsedBinaries, {
    packageName: options.packageName,
    lib: options.lib,
    bins: options.bins,
    tests: options.tests,
  });

  const stdLibs = collectStdLibFiles(filtered.metadata);
  for (const file of [...filtered.binaryFiles, ...stdLibs]) {
    if (!existsSync(file.src)) {
      fallbackArchiveWithNextest(options, env);
      return { mode: 'nextest-fallback' };
    }
  }

  const absArchive = resolve(options.cwd, options.archiveFile);
  mkdirSync(dirname(absArchive), { recursive: true });
  const staging = `${absArchive}.staging-${process.pid}`;
  const tmpArchive = `${absArchive}.tmp-${process.pid}`;
  rmSync(staging, { recursive: true, force: true });
  rmSync(tmpArchive, { force: true });
  try {
    mkdirSync(join(staging, 'target/nextest'), { recursive: true });
    writeFileSync(
      join(staging, 'target/nextest/binaries-metadata.json'),
      `${JSON.stringify(filtered.metadata, null, 2)}\n`,
      'utf8',
    );
    linkOrCopy(cargoMetadataFile, join(staging, 'target/nextest/cargo-metadata.json'));
    for (const file of [...filtered.binaryFiles, ...stdLibs]) {
      linkOrCopy(file.src, join(staging, file.archiveRel));
    }
    // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: tar+zstd compression finishes within seconds under the enclosing Nx task bound
    const tar = spawnSync('sh', ['-c', 'tar -cf - -C "$1" target | zstd -3 -q -f -o "$2"', '_', staging, tmpArchive], {
      cwd: options.cwd,
      env,
      stdio: ['ignore', 'inherit', 'inherit'],
    });
    if (tar.error !== undefined || tar.status !== 0) {
      rmSync(tmpArchive, { force: true });
      fallbackArchiveWithNextest(options, env);
      return { mode: 'nextest-fallback' };
    }
    renameSync(tmpArchive, absArchive);
    return { mode: 'fast-pack' };
  } finally {
    rmSync(staging, { recursive: true, force: true });
    rmSync(tmpArchive, { force: true });
  }
}
