/**
 * Emits an embeddable, linkable BendRT C library (`.c` + `.h`) from a Bend2 book.
 *
 * Unlike `--c-module` (which emits single-threaded freestanding C11 from the BendTT AST),
 * `--bendrt-lib` delegates codegen to Bend2's own `comp.ts` runtime (preserving multi-core
 * pthreads CPU and Metal/CUDA GPU `!` dispatch), strips `int main(...)`, and exposes a
 * persistent in-process C-ABI (`<prefix>_init` called once + `<prefix>_call_words` /
 * typed `<prefix>_<fn>` entrypoints) with zero per-call subprocess or mmap startup tax.
 *
 * Strictly standalone and zero-dependency; contains no workspace-specific imports.
 */

import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { blake3Hex } from './blake3.js';

export interface BendRtLibOptions {
  readonly bendFile: string;
  readonly bendMain?: string;
  readonly prefix?: string;
  readonly functions?: readonly string[];
  readonly modelName?: string;
}

export interface BendRtExportedFn {
  readonly bendName: string;
  readonly fidMacro: string;
  readonly fid: number;
  readonly arity: number;
  readonly cName: string;
}

export interface BendRtLibResult {
  readonly source: string;
  readonly header: string;
  readonly prefix: string;
  readonly exports: readonly BendRtExportedFn[];
  readonly digest: string;
}

function sanitizeCIdent(raw: string): string {
  let out = '';
  for (let i = 0; i < raw.length; i++) {
    const ch = raw.charCodeAt(i);
    const isAlpha = (ch >= 65 && ch <= 90) || (ch >= 97 && ch <= 122);
    const isDigit = ch >= 48 && ch <= 57;
    if (isAlpha || isDigit || ch === 95) {
      out += raw.charAt(i);
    } else {
      out += '_';
    }
  }
  if (out.length === 0) return 'bendrt';
  const first = out.charCodeAt(0);
  if (first >= 48 && first <= 57) return `_${out}`;
  return out;
}

function defaultPrefix(bendFile: string): string {
  const stem = basename(bendFile, '.bend');
  return `${sanitizeCIdent(stem)}_rt`;
}

function resolveBendMain(explicit?: string): string {
  if (explicit && explicit.length > 0) return explicit;
  const envDir = process.env.AXE_BEND2 || process.env.BEND2_DIR;
  if (envDir && envDir.length > 0) return join(envDir, 'bend2', 'main.ts');
  throw new Error(
    'bend-emit refuses: --bendrt-lib requires --bend-main <path/to/bend2/main.ts> or AXE_BEND2 / BEND2_DIR',
  );
}

/**
 * Strip `int main(int argc, char** argv) { ... }` from Bend2's emitted C using
 * brace-balanced scanning (respecting strings and line comments).
 */
export function stripBendRtMain(cSource: string): string {
  const marker = 'int main(int argc, char** argv)';
  const idx = cSource.indexOf(marker);
  if (idx < 0) {
    throw new Error('bend-emit refuses: Bend2 C output did not contain expected `int main(int argc, char** argv)`');
  }
  const openBrace = cSource.indexOf('{', idx + marker.length);
  if (openBrace < 0) {
    throw new Error('bend-emit refuses: malformed `main` in Bend2 C output');
  }
  let depth = 0;
  let i = openBrace;
  const n = cSource.length;
  while (i < n) {
    const ch = cSource.charCodeAt(i);
    // Line comment
    if (ch === 47 && i + 1 < n && cSource.charCodeAt(i + 1) === 47) {
      i += 2;
      while (i < n && cSource.charCodeAt(i) !== 10) i++;
      continue;
    }
    // String or char literal
    if (ch === 34 || ch === 39) {
      const q = ch;
      i++;
      while (i < n) {
        const c = cSource.charCodeAt(i);
        if (c === 92) {
          i += 2;
          continue;
        }
        if (c === q) {
          i++;
          break;
        }
        i++;
      }
      continue;
    }
    if (ch === 123) {
      depth++;
    } else if (ch === 125) {
      depth--;
      if (depth === 0) {
        return `${cSource.slice(0, idx)}\n${cSource.slice(i + 1)}`;
      }
    }
    i++;
  }
  throw new Error('bend-emit refuses: unterminated `main` block in Bend2 C output');
}

/** Parse `#define FID_<name> <num>` and `FID_T[] = { { arity, ... }, ... }` from Bend2 C source. */
export function parseBendRtFidTable(
  cSource: string,
): Map<string, { readonly fidMacro: string; readonly fid: number; readonly arity: number }> {
  const fids = new Map<string, { readonly fidMacro: string; readonly fid: number }>();
  const lines = cSource.split('\n');
  let fidTableLine = '';
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i] ?? '';
    if (line.startsWith('#define FID_')) {
      const parts = line.trim().split(/\s+/);
      const macro = parts[1];
      const numStr = parts[2];
      if (parts.length === 3 && macro !== undefined && numStr !== undefined) {
        const num = Number.parseInt(numStr, 10);
        if (Number.isFinite(num)) {
          const bendName = macro.slice(4); // strip FID_
          fids.set(bendName, { fidMacro: macro, fid: num });
        }
      }
    } else if (line.includes('Fid FID_T[] = {')) {
      fidTableLine = line;
    }
  }

  // Parse arities from `CONSTV Fid FID_T[] = { { ar, ... }, { ar, ... } };`
  const arities: number[] = [];
  const open = fidTableLine.indexOf('{');
  if (open >= 0) {
    let p = open + 1;
    while (p < fidTableLine.length) {
      const entryStart = fidTableLine.indexOf('{', p);
      if (entryStart < 0) break;
      const entryEnd = fidTableLine.indexOf('}', entryStart + 1);
      if (entryEnd < 0) break;
      const inner = fidTableLine.slice(entryStart + 1, entryEnd).trim();
      const firstComma = inner.indexOf(',');
      const arStr = (firstComma >= 0 ? inner.slice(0, firstComma) : inner).trim();
      arities.push(Number.parseInt(arStr, 10) || 0);
      p = entryEnd + 1;
    }
  }

  const out = new Map<string, { readonly fidMacro: string; readonly fid: number; readonly arity: number }>();
  for (const [name, info] of fids) {
    const arity = arities[info.fid] ?? 0;
    out.set(name, { fidMacro: info.fidMacro, fid: info.fid, arity });
  }
  return out;
}

export function emitBendRtLibrary(options: BendRtLibOptions): BendRtLibResult {
  const bendMain = resolveBendMain(options.bendMain);
  const prefix = sanitizeCIdent(options.prefix || defaultPrefix(options.bendFile));
  const modelName = options.modelName || basename(options.bendFile);

  const dir = mkdtempSync(join(tmpdir(), 'bend-emit-rt-'));
  try {
    const tmpC = join(dir, 'bendrt.c');
    const proc = spawnSync('bun', [bendMain, options.bendFile, '-o', tmpC], {
      encoding: 'utf8',
      maxBuffer: 64 * 1024 * 1024,
      timeout: 120_000,
    });
    if (proc.status !== 0) {
      const combined = `${proc.stdout ?? ''}\n${proc.stderr ?? ''}`.trim();
      throw new Error(`bend-emit refuses: Bend2 C codegen failed for ${options.bendFile}:\n${combined}`);
    }
    const rawC = readFileSync(tmpC, 'utf8');
    const stripped = stripBendRtMain(rawC);
    const fidTable = parseBendRtFidTable(stripped);

    const requested = options.functions ?? [];
    const exports: BendRtExportedFn[] = [];
    for (const rawName of requested) {
      const norm = rawName.replaceAll('.', '_');
      const entry = fidTable.get(norm);
      if (entry === undefined) {
        const available = [...fidTable.keys()]
          .filter((k) => k !== 'EXIT' && k !== 'ENTER' && !k.includes('_k') && !k.includes('_j'))
          .slice(0, 20);
        throw new Error(
          `bend-emit refuses: --bendrt-lib function ${JSON.stringify(rawName)} not found in Bend2 FID table (note: Bend2 may inline small helpers; available FIDs: ${available.join(', ')})`,
        );
      }
      exports.push({
        bendName: rawName,
        fidMacro: entry.fidMacro,
        fid: entry.fid,
        arity: entry.arity,
        cName: `${prefix}_${sanitizeCIdent(norm)}`,
      });
    }

    const digest = blake3Hex(rawC);
    const guard = `${prefix.toUpperCase()}_BENDRT_LIB_H`;

    const cBridge: string[] = [
      '',
      `// ---- @smoothbricks/bend-emit --bendrt-lib C-ABI bridge (prefix: ${prefix}) ----`,
      `// Model: ${modelName}, Bend2 C blake3: ${digest}`,
      `static u64* ${prefix}_heap = NULL;`,
      `static int ${prefix}_gpu_active = 0;`,
      '',
      `static u32 ${prefix}_eval_words(u64* H, Term t, u64* out, u32 cap) {`,
      `  Env e = { H, ALC[0] };`,
      `  Term rv[WL_RESW];`,
      `  while ((t = work_loop(e, io_stk, t, !BANGS && pool_size == 1)) != 0) {`,
      `    u64 tl = task_tail(t);`,
      `    if ((u32)H[tl + 1] != 0) {`,
      `      task_deal(H, t, 0, 0, NULL);`,
      `      pool_open();`,
      `      cube_run(H, false);`,
      `      break;`,
      `    }`,
      `    if (io_gpu && FID_T[term_aux(t)].bangs) {`,
      `      Term cont = H[tl];`,
      `      u32 idx = (u32)(H[tl + 1] >> 32) & 0xFFFF;`,
      `      H[tl] = TERM_HOLE;`,
      `      a32_store(a32_at(H, H_CURSOR), 1);`,
      `      ring_push(H, 0, t);`,
      `      cube_run(H, true);`,
      `      t = task_deliver(H, cont, idx, rv, root_take(H, rv));`,
      `      if (t == 0) break;`,
      `    }`,
      `  }`,
      `  if (!root_done(H)) {`,
      `    err_fail("bendrt-lib: delivery lost");`,
      `  }`,
      `  u32 n = root_take(H, rv);`,
      `  u32 copy_n = n < cap ? n : cap;`,
      `  for (u32 i = 0; i < copy_n; i += 1) {`,
      `    out[i] = (u64)rv[i];`,
      `  }`,
      `  return n;`,
      `}`,
      '',
      `// gpu_mode: -1 = auto (use Metal/CUDA GPU if present & book uses !), 0 = CPU only, 1 = require GPU`,
      `// threads:  0 = auto (CPU core count), >= 1 = explicit worker thread count`,
      `// mem_bytes: 0 = BendRT default heap/GPU span`,
      `int ${prefix}_init(int gpu_mode, long threads, uint64_t mem_bytes) {`,
      `  if (${prefix}_heap != NULL) {`,
      `    return ${prefix}_gpu_active;`,
      `  }`,
      `  long thr = threads >= 1 ? threads : cpu_count();`,
      `  const char* why = (gpu_mode != 0 && BANGS != 0) ? gpu_probe() : "";`,
      `  if (gpu_mode == 1 && BANGS != 0 && why != NULL) {`,
      `    err_fail(why);`,
      `  }`,
      `  bool use_gpu = (why == NULL);`,
      `  ${prefix}_heap = corpus_setup(use_gpu, thr, (u64)mem_bytes);`,
      `  io_stk = pool_stack();`,
      `  ${prefix}_gpu_active = use_gpu ? 1 : 0;`,
      `  return ${prefix}_gpu_active;`,
      `}`,
      '',
      `int ${prefix}_is_gpu(void) {`,
      `  return ${prefix}_gpu_active;`,
      `}`,
      '',
      `uint32_t ${prefix}_call_words(uint32_t fid, uint32_t arity, const uint64_t* args, uint64_t* out_words, uint32_t out_cap) {`,
      `  if (${prefix}_heap == NULL) {`,
      `    ${prefix}_init(-1, 0, 0);`,
      `  }`,
      `  Env e = { ${prefix}_heap, ALC[0] };`,
      `  u64 node = task_node(e, fid, TERM_HOLE, 0, 0);`,
      `  for (uint32_t i = 0; i < arity; i += 1) {`,
      `    ${prefix}_heap[node + i] = (u64)args[i];`,
      `  }`,
      `  return (uint32_t)${prefix}_eval_words(${prefix}_heap, term_tsk(fid, node), (u64*)out_words, (u32)out_cap);`,
      `}`,
      '',
    ];

    const hDecls: string[] = [
      `// GENERATED by @smoothbricks/bend-emit --bendrt-lib from ${modelName}. Do not edit.`,
      `// Bend2 C blake3: ${digest}`,
      `#ifndef ${guard}`,
      `#define ${guard}`,
      `#include <stdint.h>`,
      `#ifdef __cplusplus`,
      `extern "C" {`,
      `#endif`,
      '',
      `int ${prefix}_init(int gpu_mode, long threads, uint64_t mem_bytes);`,
      `int ${prefix}_is_gpu(void);`,
      `uint32_t ${prefix}_call_words(uint32_t fid, uint32_t arity, const uint64_t* args, uint64_t* out_words, uint32_t out_cap);`,
    ];

    for (const ex of exports) {
      const params = Array.from({ length: ex.arity }, (_, i) => `uint64_t a${i}`);
      const paramSig = params.length > 0 ? params.join(', ') : 'void';
      const argsArr =
        params.length > 0
          ? `uint64_t _args[${ex.arity}] = { ${Array.from({ length: ex.arity }, (_, i) => `a${i}`).join(', ')} };`
          : 'const uint64_t* _args = NULL;';
      const wordParams =
        params.length > 0
          ? `${paramSig}, uint64_t* out_words, uint32_t out_cap`
          : 'uint64_t* out_words, uint32_t out_cap';

      cBridge.push(
        `uint32_t ${ex.cName}_words(${wordParams}) {`,
        `  ${argsArr}`,
        `  return ${prefix}_call_words(${ex.fidMacro}, ${ex.arity}u, _args, out_words, out_cap);`,
        `}`,
        `uint64_t ${ex.cName}(${paramSig}) {`,
        `  uint64_t _out[4] = { 0, 0, 0, 0 };`,
        `  ${argsArr}`,
        `  ${prefix}_call_words(${ex.fidMacro}, ${ex.arity}u, _args, _out, 4u);`,
        `  return _out[0];`,
        `}`,
        '',
      );
      hDecls.push(`uint32_t ${ex.cName}_words(${wordParams});`, `uint64_t ${ex.cName}(${paramSig});`);
    }

    hDecls.push('', '#ifdef __cplusplus', '}', '#endif', `#endif // ${guard}`, '');

    // Insert bridge right before the final `#endif` (which closes `#if !DEVICE` in Bend2's C file).
    const lastEndif = stripped.lastIndexOf('#endif');
    const source =
      lastEndif >= 0
        ? `${stripped.slice(0, lastEndif)}\n${cBridge.join('\n')}\n${stripped.slice(lastEndif)}`
        : `${stripped}\n${cBridge.join('\n')}\n`;

    return {
      source,
      header: hDecls.join('\n'),
      prefix,
      exports,
      digest,
    };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}
