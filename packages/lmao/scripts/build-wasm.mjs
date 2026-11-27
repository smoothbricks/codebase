#!/usr/bin/env node
// Reproducible `scriptc` WASM32 builder for `@smoothbricks/lmao/arrow` hot kernels.
//
// Compiles `packages/lmao/src/arrow/kernels.ts` with the devenv-pinned SmoothBricks
// `scriptc` fork (`SCRIPTC_TARGET=wasm32-wasi --tier static-only --keep-exports --emit obj`)
// and links all 16 standalone kernels with `wasm-ld --no-entry --gc-sections` into a
// zero-import WebAssembly 1.0 binary (`dist/kernels.wasm`).
//
// The compiler and the linker are never chosen by the caller. `scriptc` is the one the shell's
// PATH names and must be a Nix store object; `wasm-ld` is the one that store object's own
// wrapper pins. No environment variable selects either, and `--tool-identity` prints the two
// store objects: the value the `kernels-wasm` Nx target keys on, resolved by the code that builds.
//
// Usage:
//   node scripts/build-wasm.mjs [--out dist/kernels.wasm]
//   node scripts/build-wasm.mjs --tool-identity

import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  accessSync,
  constants,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, dirname, join, resolve } from 'node:path';

const packageRoot = resolve(import.meta.dirname, '..');
const entryPath = join(packageRoot, 'src', 'arrow', 'kernels.ts');

const outArgIdx = process.argv.indexOf('--out');
const outPath =
  outArgIdx >= 0 && process.argv[outArgIdx + 1]
    ? resolve(packageRoot, process.argv[outArgIdx + 1])
    : join(packageRoot, 'dist', 'kernels.wasm');

const EXPORTED_KERNELS = [
  'align8Kernel',
  'bitmapByteLenKernel',
  'setValidityBitKernel',
  'getValidityBitKernel',
  'countNullsKernel',
  'sliceValidityBitmapKernel',
  'isEndEntryTypeKernel',
  'isFailedEntryTypeKernel',
  'isNoteEntryTypeKernel',
  'hashUtf8SliceKernel',
  'bytesEqualSliceKernel',
  'reserveArenaRowKernel',
  'allocateSpanIdKernel',
  'advanceWatermarkKernel',
  'validateIpcFrameHeaderKernel',
  'validateArrowFileMagicKernel',
];

const NIX_STORE = '/nix/store/';

/** The Nix store object holding `path`, or undefined for a path outside the store. */
function storeObject(path) {
  if (!path.startsWith(NIX_STORE)) {
    return undefined;
  }
  const [name] = path.slice(NIX_STORE.length).split('/', 1);
  return name === '' ? undefined : `${NIX_STORE}${name}`;
}

/** Errors that say a candidate is not a program, as opposed to a machine that cannot be read. */
const NOT_A_PROGRAM = new Set(['ENOENT', 'ENOTDIR', 'EACCES', 'ELOOP', 'ENAMETOOLONG']);

/** The real path of the first executable file called `name` in `directories`, or undefined. */
function firstProgram(name, directories) {
  for (const directory of directories) {
    const candidate = join(directory, name);
    try {
      accessSync(candidate, constants.X_OK);
      if (statSync(candidate).isFile()) {
        return realpathSync(candidate);
      }
    } catch (error) {
      if (!(error instanceof Error && 'code' in error && NOT_A_PROGRAM.has(error.code))) {
        throw error;
      }
    }
  }
  return undefined;
}

/**
 * The compiler and linker that build `kernels.wasm`, each with the Nix store object it is.
 *
 * A store object is named by the hash of everything it was built from, so the pair is the whole
 * tool identity: the scriptc wrapper names its node, clang and LLVM by store path, and its PATH
 * line names the lld whose `wasm-ld` links the kernels. Anything else is refused rather than used:
 * a program outside the store belongs to the machine and can be neither reproduced nor keyed.
 */
function pinnedToolchain() {
  const scriptc = firstProgram(
    'scriptc',
    (process.env.PATH ?? '').split(delimiter).filter((directory) => directory !== ''),
  );
  if (scriptc === undefined) {
    throw new Error("no 'scriptc' on PATH: build inside the repository devenv shell, which pins it");
  }
  const scriptcObject = storeObject(scriptc);
  if (scriptcObject === undefined) {
    throw new Error(
      `'scriptc' resolves to ${scriptc}, outside the Nix store: only the devenv-pinned scriptc builds kernels.wasm`,
    );
  }
  const wrapperPath = /^export PATH="([^"]*)"$/m.exec(readFileSync(scriptc, 'utf8'));
  const wasmLd =
    wrapperPath === null
      ? undefined
      : firstProgram(
          'wasm-ld',
          wrapperPath[1].split(':').filter((directory) => directory.startsWith(NIX_STORE)),
        );
  const wasmLdObject = wasmLd === undefined ? undefined : storeObject(wasmLd);
  if (wasmLd === undefined || wasmLdObject === undefined) {
    throw new Error(`the pinned scriptc at ${scriptc} names no Nix store 'wasm-ld' on its wrapper PATH`);
  }
  return { scriptc, scriptcObject, wasmLd, wasmLdObject };
}

const toolchain = pinnedToolchain();
if (process.argv.includes('--tool-identity')) {
  process.stdout.write(`scriptc ${toolchain.scriptcObject}\nwasm-ld ${toolchain.wasmLdObject}\n`);
  process.exit(0);
}
const scriptcBin = toolchain.scriptc;
const wasmLdBin = toolchain.wasmLd;

/** The build's environment without any `SCRIPTC_*` variable: the wrapper reads its C compiler and linker from them. */
const scriptcEnv = Object.fromEntries(Object.entries(process.env).filter(([name]) => !name.startsWith('SCRIPTC_')));

const workDir = mkdtempSync(join(tmpdir(), 'lmao-scriptc-wasm-'));
try {
  const objPath = join(workDir, 'kernels.o');
  const linkedPath = join(workDir, 'kernels.wasm');

  execFileSync(
    scriptcBin,
    ['build', entryPath, '--tier', 'static-only', '--keep-exports', '--emit', 'obj', '-o', objPath],
    {
      env: { ...scriptcEnv, SCRIPTC_TARGET: 'wasm32-wasi' },
      stdio: 'pipe',
    },
  );

  const ldArgs = ['--no-entry', '--gc-sections'];
  for (const sym of EXPORTED_KERNELS) {
    ldArgs.push(`--export=${sym}`);
  }
  ldArgs.push(objPath, '-o', linkedPath);
  execFileSync(wasmLdBin, ldArgs, { stdio: 'pipe' });

  const wasmBytes = readFileSync(linkedPath);
  if (!WebAssembly.validate(wasmBytes)) {
    throw new Error('Generated scriptc WASM32 binary failed WebAssembly.validate');
  }

  const mod = new WebAssembly.Module(wasmBytes);
  const imports = WebAssembly.Module.imports(mod);
  if (imports.length !== 0) {
    throw new Error(
      `Generated scriptc WASM32 binary must have zero imports, got: ${imports.map((i) => `${i.module}.${i.name}`).join(', ')}`,
    );
  }
  const instance = new WebAssembly.Instance(mod);
  const ex = instance.exports;
  for (const name of EXPORTED_KERNELS) {
    if (typeof ex[name] !== 'function') {
      throw new Error(`Missing expected WASM32 export '${name}'`);
    }
  }
  if (
    ex.align8Kernel(0) !== 0 ||
    ex.align8Kernel(1) !== 8 ||
    ex.align8Kernel(9) !== 16 ||
    ex.bitmapByteLenKernel(0) !== 0 ||
    ex.bitmapByteLenKernel(9) !== 2 ||
    ex.isEndEntryTypeKernel(2) !== 1 ||
    ex.isEndEntryTypeKernel(1) !== 0 ||
    ex.isFailedEntryTypeKernel(3) !== 1 ||
    ex.isFailedEntryTypeKernel(2) !== 0 ||
    ex.isNoteEntryTypeKernel(8) !== 1 ||
    ex.isNoteEntryTypeKernel(6) !== 0
  ) {
    throw new Error('Generated scriptc WASM32 binary failed scalar self-check assertions');
  }

  mkdirSync(dirname(outPath), { recursive: true });
  writeFileSync(outPath, wasmBytes);

  const sha256 = createHash('sha256').update(wasmBytes).digest('hex');
  console.log(
    `[lmao:kernels-wasm] built ${outPath} via scriptc (${wasmBytes.byteLength} bytes, 0 imports, ${EXPORTED_KERNELS.length} exports, sha256=${sha256})`,
  );
} finally {
  rmSync(workDir, { recursive: true, force: true });
}
