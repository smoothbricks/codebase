// Tail-recursion, Monoid Right-Fold, TRMA, Record-TRMC, Option-TRMC, and Reachability Pruning Phase.
export {
  type MatchedRecordTrmcStep,
  matchOptionTrmcStep,
  matchRecordTrmcStmt,
  matchRightFoldStep,
} from './loop-superopt/extended-trmc.js';
export { collectMutatedLoopParams, lower, pruneLiveLoweredFns, runtimeCallsOfFn } from './loop-superopt/pipeline.js';
