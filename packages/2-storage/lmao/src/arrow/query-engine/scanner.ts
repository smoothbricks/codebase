// Barrel re-exporting streaming multi-batch Arrow IPC query scanner & parent/child topology helpers (`./scanner/*`).
export { type MutableSpanAccum, scanSourcesForNeed } from './scanner/scan-engine.js';
export {
  buildChildLinks,
  buildParentIndex,
  type ChildLinkForest,
  hasParentSpan,
  makeTraceSpanKey,
} from './scanner/topology-keys.js';
