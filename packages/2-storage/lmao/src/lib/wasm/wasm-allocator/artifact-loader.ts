/**
 * Source-authority artifact selection, module compilation cache, and async/sync
 * `WasmAllocator` instantiation (`allocator.wasm`).
 */

import { createWasmImports, wrapWasmInstance } from './instance-wrapper.js';
import {
  DEFAULT_CAPACITY,
  DEFAULT_MAX_PAGES,
  MIN_INITIAL_PAGES,
  type WasmAllocator,
  type WasmAllocatorOptions,
  type WasmArtifact,
} from './types.js';

let cachedWasmModule: WebAssembly.Module | null = null;

const WASM_ARTIFACT_NAME = 'allocator.wasm';
const SOURCE_ENTRY = 'crates/lmao-wasm/src/lib.rs';

/** Only an absent source entry selects the shipping profile; other HTTP failures remain failures. */
export function sourceEntryStatus(status: number): 'present' | 'absent' | 'error' {
  if (status >= 200 && status < 300) return 'present';
  return status === 404 ? 'absent' : 'error';
}

async function holdsTrackedSource(entry: URL): Promise<boolean> {
  try {
    if (entry.protocol === 'file:') {
      const { access } = await import('node:fs/promises');
      await access(entry);
      return true;
    }
    // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a HEAD request for this module's own source entry on the page's origin; a hung page load ends with the page
    const response = await fetch(entry, { method: 'HEAD' });
    const status = sourceEntryStatus(response.status);
    if (status === 'error') throw new Error(`HTTP ${response.status}`);
    return status === 'present';
  } catch (cause) {
    if (entry.protocol === 'file:' && cause instanceof Error && Reflect.get(cause, 'code') === 'ENOENT') return false;
    throw new Error(`Could not check source authority at ${entry.href}.`, { cause });
  }
}

export function selectWasmArtifact(root: URL, holdsSource: boolean): WasmArtifact {
  return holdsSource
    ? { url: new URL(`.cache/wasm-dev/${WASM_ARTIFACT_NAME}`, root), producer: 'lmao:cargo-wasm' }
    : { url: new URL(`dist/${WASM_ARTIFACT_NAME}`, root), producer: null };
}

function missingArtifactMessage(artifact: WasmArtifact): string {
  const remedy =
    artifact.producer === null
      ? ' Reinstall @smoothbricks/lmao, whose dist/ ships it.'
      : ` Run "nx run ${artifact.producer}".`;
  return `Could not load ${WASM_ARTIFACT_NAME} from ${artifact.url.href}.${remedy}`;
}

async function loadWasmBytesFrom(packageRoot: URL): Promise<ArrayBuffer> {
  const holdsSource = await holdsTrackedSource(new URL(SOURCE_ENTRY, packageRoot));
  const artifact = selectWasmArtifact(packageRoot, holdsSource);
  if (typeof process !== 'undefined' && process.versions?.node) {
    const { readFile } = await import('node:fs/promises');
    let buffer: Uint8Array;
    try {
      buffer = await readFile(artifact.url);
    } catch (cause) {
      throw new Error(missingArtifactMessage(artifact), { cause });
    }
    const arrayBuffer = new ArrayBuffer(buffer.byteLength);
    new Uint8Array(arrayBuffer).set(buffer);
    return arrayBuffer;
  }

  try {
    // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: this module's selected wasm artifact on the page's origin, loaded the way its scripts are; a hung page load ends with the page
    const response = await fetch(artifact.url);
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    return await response.arrayBuffer();
  } catch (cause) {
    throw new Error(missingArtifactMessage(artifact), { cause });
  }
}

export async function getWasmModuleFrom(packageRoot: URL): Promise<WebAssembly.Module> {
  if (cachedWasmModule !== null) {
    return cachedWasmModule;
  }
  const wasmBytes = await loadWasmBytesFrom(packageRoot);
  cachedWasmModule = await WebAssembly.compile(wasmBytes);
  return cachedWasmModule;
}

export async function createWasmAllocatorFrom(
  packageRoot: URL,
  options?: WasmAllocatorOptions,
): Promise<WasmAllocator> {
  const initialPages = Math.max(options?.initialPages ?? MIN_INITIAL_PAGES, MIN_INITIAL_PAGES);
  const maxPages = Math.max(options?.maxPages ?? DEFAULT_MAX_PAGES, initialPages);
  const capacity = options?.capacity ?? DEFAULT_CAPACITY;
  const memory = new WebAssembly.Memory({
    initial: initialPages,
    maximum: maxPages,
  });
  const module = await getWasmModuleFrom(packageRoot);
  const imports = createWasmImports(memory);
  const instance = await WebAssembly.instantiate(module, imports);
  return wrapWasmInstance(instance, memory, capacity);
}

export function createWasmAllocatorSync(wasmModule: WebAssembly.Module, options?: WasmAllocatorOptions): WasmAllocator {
  const initialPages = Math.max(options?.initialPages ?? MIN_INITIAL_PAGES, MIN_INITIAL_PAGES);
  const maxPages = Math.max(options?.maxPages ?? DEFAULT_MAX_PAGES, initialPages);
  const capacity = options?.capacity ?? DEFAULT_CAPACITY;
  const memory = new WebAssembly.Memory({
    initial: initialPages,
    maximum: maxPages,
  });
  const imports = createWasmImports(memory);
  const instance = new WebAssembly.Instance(wasmModule, imports);
  return wrapWasmInstance(instance, memory, capacity);
}
