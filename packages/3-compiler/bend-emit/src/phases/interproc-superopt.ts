// Interprocedural Super-Optimization Phase barrel.
export {
  type AdtTagPredRule,
  type CondInlineRule,
  collectAdtTagPredRules,
  collectCondInlineRules,
  collectNullaryAdtEqRules,
  expandCondInlineCall,
  type NullaryAdtEqRule,
} from './interproc-superopt/cond-rules.js';
export {
  detectRecordProjections,
  extractCtorFieldStepUpdates,
  inlineLazyBoolMuxCalls,
  type RecordProjectionInfo,
} from './interproc-superopt/lazy-bool-mux.js';
export { computeProgramRecursiveAdts, hoistSingleCtorRecordMatches } from './interproc-superopt/record-hoist.js';
export { inlineSingleUseTailHelpers } from './interproc-superopt/tail-helpers.js';
