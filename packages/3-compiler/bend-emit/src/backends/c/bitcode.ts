// Linkable LLVM bitcode (.bc) compilation driver for emitted freestanding C11.
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import type { CompileBitcodeOptions } from '../../c-emit.js';

/** Compile emitted pure C11 source to linkable LLVM bitcode (.bc) via clang. */
export function compileCToBitcode(options: CompileBitcodeOptions): void {
  const clangBin = options.clang && options.clang !== '' ? options.clang : process.env.CC || 'clang';
  const optLevel = options.optLevel ?? '2';
  const dir = mkdtempSync(join(tmpdir(), 'bend-emit-bc-'));
  try {
    const srcName = 'module.c';
    const resolvedOut = resolve(options.outPath);
    writeFileSync(join(dir, srcName), options.source, 'utf8');
    mkdirSync(dirname(resolvedOut), { recursive: true });
    const args: string[] = ['-std=c11', `-O${optLevel}`, '-emit-llvm', '-c'];
    if (options.thinLto) {
      args.push('-flto=thin');
    }
    if (options.target !== undefined && options.target !== '') {
      args.push(`--target=${options.target}`);
    }
    args.push(srcName, '-o', resolvedOut);
    const res = spawnSync(clangBin, args, {
      cwd: dir,
      encoding: 'utf8',
      maxBuffer: 1 << 24,
      timeout: options.timeoutMs ?? 60_000,
    });
    if (res.error !== undefined) {
      throw new Error(
        `bend-emit refuses: failed to invoke clang (${clangBin}) for bitcode output ${options.outPath}: ${res.error.message}`,
      );
    }
    if (res.status !== 0) {
      const detail = (res.stderr || res.stdout || '').trim();
      throw new Error(
        `bend-emit refuses: clang (${clangBin}) failed with exit ${String(res.status)} compiling bitcode ${options.outPath}${options.target ? ` for target ${options.target}` : ''}${detail ? `:\n${detail}` : ''}`,
      );
    }
    if (!existsSync(options.outPath)) {
      throw new Error(`bend-emit refuses: clang (${clangBin}) exited 0 without producing ${options.outPath}`);
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}
