// Portable TypeScript barrel export for `@smoothbricks/lmao/arrow` (zero `node:*` imports).
// Exposes a flat typed span arena over slabs allocated at startup, Apache Arrow IPC v5 stream/file
// writer & reader, `lmao-q` streaming query engine, aspect-typed hot kernels,
// and pure WebAssembly kernel loader.

export * from './arena.js';
export * from './arrow_ipc.js';
export * from './kernels.js';
export * from './query_engine.js';
export * from './wasm-loader.js';
