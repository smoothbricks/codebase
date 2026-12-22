// Barrel re-exporting streaming multi-batch Arrow IPC query scanner & parent topology helpers (`./scanner/*`).
export { type MutableSpanAccum, scanSourcesForNeed } from './scanner/scan-engine.js';
export { buildParentIndex, hasParentSpan, makeTraceSpanKey } from './scanner/topology-keys.js';
