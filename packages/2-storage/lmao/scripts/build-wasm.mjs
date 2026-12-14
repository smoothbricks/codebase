#!/usr/bin/env node
// Reproducible `scriptc` WASM32 builder for `@smoothbricks/lmao/arrow` hot kernels.
//
// Compiles `packages/2-storage/lmao/src/arrow/kernels.ts` with the devenv-pinned SmoothBricks
// `scriptc` fork (`SCRIPTC_TARGET=wasm32-wasi --tier static-only --keep-exports --emit obj`)
// and links all 16 standalone kernels with `wasm-ld --no-entry --gc-sections` into a
// zero-import WebAssembly 1.0 binary (`dist/wasm/kernels.wasm`).
//
// `scriptc` (the flake pinned in devenv) and `zig` (whose bundled lld is `zig wasm-ld`) are the
// ones the devenv shell puts on PATH. The `kernels-wasm` Nx target keys them the way every other
// target keys devenv-provided tools: the `cargoToolchain` named input.
//
// Usage:
//   node scripts/build-wasm.mjs [--out dist/wasm/kernels.wasm]

import { execFileSync, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';

const packageRoot = resolve(import.meta.dirname, '..');
const workspaceRoot = resolve(packageRoot, '..', '..', '..');
const entryPath = join(packageRoot, 'src', 'arrow', 'kernels.ts');

const outArgIdx = process.argv.indexOf('--out');
const outPath =
  outArgIdx >= 0 && process.argv[outArgIdx + 1]
    ? resolve(packageRoot, process.argv[outArgIdx + 1])
    : join(packageRoot, 'dist', 'wasm', 'kernels.wasm');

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

const workDir = mkdtempSync(join(tmpdir(), 'lmao-scriptc-wasm-'));
try {
  const objPath = join(workDir, 'kernels.o');
  const linkedPath = join(workDir, 'kernels.wasm');

  execFileSync(
    'scriptc',
    ['build', entryPath, '--tier', 'static-only', '--keep-exports', '--emit', 'obj', '-o', objPath],
    {
      env: {
        ...process.env,
        SCRIPTC_TARGET: 'wasm32-wasi',
        SCRIPTC_CODEGEN_SERVER: process.env.SCRIPTC_CODEGEN_SERVER ?? '0',
      },
      stdio: 'pipe',
    },
  );

  const ldArgs = ['wasm-ld', '--no-entry', '--gc-sections'];
  for (const sym of EXPORTED_KERNELS) {
    ldArgs.push(`--export=${sym}`);
  }
  ldArgs.push(objPath, '-o', linkedPath);
  execFileSync('zig', ldArgs, { stdio: 'pipe' });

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

  const outDir = dirname(outPath);
  mkdirSync(outDir, { recursive: true });
  writeFileSync(outPath, wasmBytes);

  // Record every source file this build reads into .build-inputs.json beside kernels.wasm so developer links judge the
  // artifact by content (specs/cli/01_workspace_reconciliation.md, "Declared developer link pins").
  const recorded = spawnSync(
    process.execPath,
    [
      join(workspaceRoot, 'packages', '4-devtools', 'build-inputs', 'dist', 'ts', 'bin', 'smoo-nx-build-inputs.js'),
      '--input',
      import.meta.filename,
      '--input',
      entryPath,
      '--output',
      outDir,
    ],
    { stdio: ['ignore', 'inherit', 'inherit'] },
  );
  if (recorded.status !== 0) {
    throw new Error(`could not record the inputs of ${outDir} (smoo-nx-build-inputs exited ${recorded.status})`);
  }

  const sha256 = createHash('sha256').update(wasmBytes).digest('hex');
  console.log(
    `[lmao:kernels-wasm] built ${outPath} via scriptc (${wasmBytes.byteLength} bytes, 0 imports, ${EXPORTED_KERNELS.length} exports, sha256=${sha256})`,
  );
} finally {
  rmSync(workDir, { recursive: true, force: true });
}
