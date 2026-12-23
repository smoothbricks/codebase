/**
 * Public facade barrel for the `lmao_arena` WASM allocator (`./wasm-allocator/*`).
 *
 * Spec link (88): realizes specs/lmao/01q_wasm_memory_architecture.md#smoo/lmao!n/wasm-mem (TS allocator wrapper).
 */

//#region smoo/lmao!n/wasm-mem.ts-allocator
import {
  createWasmAllocatorFrom,
  createWasmAllocatorSync,
  getWasmModuleFrom,
  selectWasmArtifact,
  sourceEntryStatus,
} from './wasm-allocator/artifact-loader.js';
import {
  SizeClass,
  WASM_NO_LAYOUT_OFFSET,
  WASM_SPAN_IDENTITY_CHILD,
  WASM_SPAN_IDENTITY_ROOT,
  type WasmAllocator,
  type WasmAllocatorOptions,
  type WasmArtifact,
  type WasmMemoryEpochPin,
} from './wasm-allocator/types.js';

export function wasmPackageRoot(moduleUrl: string): URL {
  return new URL(moduleUrl.includes('/dist/ts/src/') ? '../../../../../' : '../../../', moduleUrl);
}

const PACKAGE_ROOT = wasmPackageRoot(import.meta.url);

export {
  createWasmAllocatorSync,
  selectWasmArtifact,
  SizeClass,
  sourceEntryStatus,
  WASM_NO_LAYOUT_OFFSET,
  WASM_SPAN_IDENTITY_CHILD,
  WASM_SPAN_IDENTITY_ROOT,
  type WasmAllocator,
  type WasmAllocatorOptions,
  type WasmArtifact,
  type WasmMemoryEpochPin,
};

export async function getWasmModule(): Promise<WebAssembly.Module> {
  return getWasmModuleFrom(PACKAGE_ROOT);
}

export async function createWasmAllocator(options?: WasmAllocatorOptions): Promise<WasmAllocator> {
  return createWasmAllocatorFrom(PACKAGE_ROOT, options);
}
//#endregion smoo/lmao!n/wasm-mem.ts-allocator
