// Lazy Bool/Nat decision-tree specialization and record projection/step update barrel.
export {
  detectRecordProjections,
  extractCtorFieldStepUpdates,
  type RecordProjectionInfo,
} from './lazy-bool-mux/decision-tree-and-projections.js';
export { inlineLazyBoolMuxCalls } from './lazy-bool-mux/inline-mux.js';
