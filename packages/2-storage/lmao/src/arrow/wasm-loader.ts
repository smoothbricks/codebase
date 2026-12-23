// Pure WebAssembly loader for deterministic `scriptc`/WASM32 scalar kernels.
//
// Zero `node:*` imports. Uses only standard `WebAssembly` APIs so it works in
// browsers, Cloudflare Workers, Deno, Bun, and Node.
// Compiled `WebAssembly.Module` instances are cached by exact byte content digest
// (bounded LRU-style eviction) so repeated instantiation avoids recompilation.

import type { Acyclic, Int32 } from '@smoothbricks/aspects';

/** Exported ABI of the WASM32 scalar kernel module. */
export interface WasmScalarKernelExports {
  readonly align8Kernel: (n: number) => number;
  readonly bitmapByteLenKernel: (rowCount: number) => number;
  readonly isEndEntryTypeKernel: (entryType: number) => number;
  readonly isFailedEntryTypeKernel: (entryType: number) => number;
  readonly isNoteEntryTypeKernel: (entryType: number) => number;
}

export interface WasmLoadError extends Acyclic {
  readonly code: 'INVALID_WASM_MODULE' | 'MISSING_EXPORTS' | 'INVALID_EXPORTS';
  readonly message: string;
}

export type WasmLoadResult<T> =
  { readonly ok: true; readonly value: T } | { readonly ok: false; readonly error: WasmLoadError };

const REQUIRED_SCALAR_EXPORTS: readonly (keyof WasmScalarKernelExports)[] = [
  'align8Kernel',
  'bitmapByteLenKernel',
  'isEndEntryTypeKernel',
  'isFailedEntryTypeKernel',
  'isNoteEntryTypeKernel',
];

const EXPECTED_SCALAR_ARITY = 1;
const MAX_COMPILED_MODULE_CACHE = 32;

interface CachedWasmModuleEntry {
  readonly bytes: Uint8Array;
  readonly module: WebAssembly.Module;
}

const compiledModuleCache = new Map<string, CachedWasmModuleEntry>();

function computeWasmDigestKey(bytes: Uint8Array): string {
  // Dual independent 32-bit FNV-1a hashes + byte length; cache lookup also checks exact byte equality.
  let h1 = 0x811c9dc5;
  let h2 = 0x050c5d1f;
  for (let i = 0; i < bytes.byteLength; i += 1) {
    const b = bytes[i];
    h1 = Math.imul(h1 ^ b, 16777619) >>> 0;
    h2 = Math.imul(h2 ^ (b ^ ((i & 0xff) * 31)), 2246822519) >>> 0;
  }
  return `${bytes.byteLength}:${h1.toString(16)}:${h2.toString(16)}`;
}

function bytesExactEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.byteLength !== b.byteLength) {
    return false;
  }
  for (let i = 0; i < a.byteLength; i += 1) {
    if (a[i] !== b[i]) {
      return false;
    }
  }
  return true;
}

/** Clear the in-process compiled `WebAssembly.Module` cache (intended for tests). */
export function clearWasmModuleCache(): void {
  compiledModuleCache.clear();
}

/** Return the number of cached compiled `WebAssembly.Module` entries. */
export function getWasmModuleCacheSize(): number {
  return compiledModuleCache.size;
}

function isCallable(value: unknown): value is (...args: never[]) => unknown {
  return typeof value === 'function';
}

type ReadExportResult =
  | { readonly ok: true; readonly fn: (arg: number) => number }
  | { readonly ok: false; readonly reason: 'missing' | 'invalid'; readonly detail: string };

function readAndValidateI32Fn(exports: WebAssembly.Exports, name: string): ReadExportResult {
  const candidate = exports[name];
  if (!isCallable(candidate)) {
    return { ok: false, reason: 'missing', detail: `${name} is missing or not a function` };
  }
  if (candidate.length !== EXPECTED_SCALAR_ARITY) {
    return {
      ok: false,
      reason: 'invalid',
      detail: `${name} has arity ${candidate.length}, expected ${EXPECTED_SCALAR_ARITY}`,
    };
  }
  let probe: unknown;
  try {
    probe = Reflect.apply(candidate, undefined, [0]);
  } catch (error) {
    return {
      ok: false,
      reason: 'invalid',
      detail: `${name}(0) threw: ${error instanceof Error ? error.message : String(error)}`,
    };
  }
  if (typeof probe !== 'number' || !Number.isFinite(probe)) {
    return {
      ok: false,
      reason: 'invalid',
      detail: `${name}(0) returned non-numeric value (${typeof probe}: ${String(probe)})`,
    };
  }
  return {
    ok: true,
    fn: (arg: Int32): Int32 => {
      const out: unknown = Reflect.apply(candidate, undefined, [arg | 0]);
      if (typeof out !== 'number' || !Number.isFinite(out)) {
        throw new TypeError(`WASM export '${name}' returned non-numeric value (${typeof out})`);
      }
      return out | 0;
    },
  };
}

/**
 * Validate and wrap a `WebAssembly.Exports` object into typed scalar kernel functions
 * without any unsafe type assertions. Verifies presence, exact arity (`1`), and finite numeric return.
 */
export function bindWasmScalarKernels(exports: WebAssembly.Exports): WasmLoadResult<WasmScalarKernelExports> {
  const align8Res = readAndValidateI32Fn(exports, 'align8Kernel');
  const bitmapRes = readAndValidateI32Fn(exports, 'bitmapByteLenKernel');
  const endRes = readAndValidateI32Fn(exports, 'isEndEntryTypeKernel');
  const failedRes = readAndValidateI32Fn(exports, 'isFailedEntryTypeKernel');
  const noteRes = readAndValidateI32Fn(exports, 'isNoteEntryTypeKernel');

  const results = [align8Res, bitmapRes, endRes, failedRes, noteRes];
  const missingNames: string[] = [];
  const invalidDetails: string[] = [];
  for (let i = 0; i < results.length; i += 1) {
    const res = results[i];
    if (!res.ok) {
      if (res.reason === 'missing') {
        missingNames.push(REQUIRED_SCALAR_EXPORTS[i]);
      } else {
        invalidDetails.push(res.detail);
      }
    }
  }

  if (missingNames.length > 0) {
    return {
      ok: false,
      error: {
        code: 'MISSING_EXPORTS',
        message: `WASM module missing required scalar kernel exports: ${missingNames.join(', ')}`,
      },
    };
  }

  if (!align8Res.ok || !bitmapRes.ok || !endRes.ok || !failedRes.ok || !noteRes.ok) {
    return {
      ok: false,
      error: {
        code: 'INVALID_EXPORTS',
        message: `WASM module has invalid scalar kernel exports: ${invalidDetails.join('; ')}`,
      },
    };
  }

  return {
    ok: true,
    value: {
      align8Kernel: align8Res.fn,
      bitmapByteLenKernel: bitmapRes.fn,
      isEndEntryTypeKernel: endRes.fn,
      isFailedEntryTypeKernel: failedRes.fn,
      isNoteEntryTypeKernel: noteRes.fn,
    },
  };
}

/**
 * Instantiate a `scriptc`/WASM32 scalar kernel binary (`Uint8Array` or `ArrayBuffer`)
 * via `WebAssembly.compile` (cached by content digest) + `WebAssembly.instantiate`
 * and return typed, strictly validated kernel functions.
 */
export async function instantiateWasmKernels(
  wasmBytes: ArrayBuffer | Uint8Array<ArrayBuffer>,
  imports: WebAssembly.Imports = {},
): Promise<WasmLoadResult<{ readonly instance: WebAssembly.Instance; readonly kernels: WasmScalarKernelExports }>> {
  const view = wasmBytes instanceof Uint8Array ? wasmBytes : new Uint8Array(wasmBytes);
  const digestKey = computeWasmDigestKey(view);

  let compiled: WebAssembly.Module | undefined;
  const cached = compiledModuleCache.get(digestKey);
  if (cached !== undefined && bytesExactEqual(cached.bytes, view)) {
    compiled = cached.module;
  }

  let instance: WebAssembly.Instance;
  try {
    if (compiled === undefined) {
      compiled = await WebAssembly.compile(wasmBytes);
      if (compiledModuleCache.size >= MAX_COMPILED_MODULE_CACHE) {
        const oldestKey = compiledModuleCache.keys().next().value;
        if (oldestKey !== undefined) {
          compiledModuleCache.delete(oldestKey);
        }
      }
      compiledModuleCache.set(digestKey, { bytes: view.slice(), module: compiled });
    }
    instance = await WebAssembly.instantiate(compiled, imports);
  } catch (error) {
    return {
      ok: false,
      error: {
        code: 'INVALID_WASM_MODULE',
        message: `WebAssembly.instantiate failed: ${error instanceof Error ? error.message : String(error)}`,
      },
    };
  }
  const bound = bindWasmScalarKernels(instance.exports);
  if (!bound.ok) {
    return bound;
  }
  return {
    ok: true,
    value: {
      instance,
      kernels: bound.value,
    },
  };
}
