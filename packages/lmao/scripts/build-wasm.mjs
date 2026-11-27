#!/usr/bin/env node
// Reproducible `scriptc` WASM32 builder for `@smoothbricks/lmao/arrow` hot kernels.
//
// Compiles `packages/lmao/src/arrow/kernels.ts` with the devenv-pinned SmoothBricks
// `scriptc` fork (`SCRIPTC_TARGET=wasm32-wasi --tier static-only --keep-exports --emit obj`)
// and links all 16 standalone kernels with `wasm-ld --no-entry --gc-sections` into a
// zero-import WebAssembly 1.0 binary (`dist/kernels.wasm`).
//
// Usage:
//   node scripts/build-wasm.mjs [--out dist/kernels.wasm]

import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';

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

function resolveExecutable(envName, binName) {
  const fromEnv = process.env[envName];
  if (fromEnv && existsSync(fromEnv)) {
    return fromEnv;
  }
  try {
    const resolved = execFileSync('which', [binName], { encoding: 'utf8' }).trim();
    if (resolved) {
      return resolved;
    }
  } catch {
    // Fall through to error.
  }
  throw new Error(
    `Missing '${binName}' on PATH (set ${envName} or enter the repository devenv shell via tooling/direnv/devenv.nix).`,
  );
}

/**
 * When `scriptc` is a Nix wrapper script, its PATH already includes the exact
 * matching `lld` (`wasm-ld`). Fall back to PATH / `WASM_LD_BIN`.
 */
function resolveWasmLd(scriptcBin) {
  if (process.env.WASM_LD_BIN && existsSync(process.env.WASM_LD_BIN)) {
    return process.env.WASM_LD_BIN;
  }
  try {
    const wrapperText = readFileSync(scriptcBin, 'utf8');
    const pathMatch = /export PATH="([^"]+)"/.exec(wrapperText);
    if (pathMatch) {
      for (const dir of pathMatch[1].split(':')) {
        const candidate = join(dir, 'wasm-ld');
        if (existsSync(candidate)) {
          return candidate;
        }
      }
    }
  } catch {
    // `scriptcBin` may be a native binary rather than a shell wrapper.
  }
  return resolveExecutable('WASM_LD_BIN', 'wasm-ld');
}

const scriptcBin = resolveExecutable('SCRIPTC_BIN', 'scriptc');
const wasmLdBin = resolveWasmLd(scriptcBin);

const workDir = mkdtempSync(join(tmpdir(), 'lmao-scriptc-wasm-'));
try {
  const objPath = join(workDir, 'kernels.o');
  const linkedPath = join(workDir, 'kernels.wasm');

  execFileSync(
    scriptcBin,
    ['build', entryPath, '--tier', 'static-only', '--keep-exports', '--emit', 'obj', '-o', objPath],
    {
      env: { ...process.env, SCRIPTC_TARGET: 'wasm32-wasi' },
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
