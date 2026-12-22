// Barrel re-export for Rust backend type, borrow, and liveness analyses.
export { computeBorrowedParams, rsVarValidAsSliceInStmt } from './borrow-analysis.js';
export {
  type RsCallEvalPlan,
  rsBuildRemMoves,
  rsCallEvalOrder,
  rsCanBindAsRef,
  rsCountRawOwnedExpr,
  rsCountTotalOwnedStmt,
  rsCountVarUsesExpr,
  rsCountVarUsesStmt,
  rsEvaluatedSelfArgs,
  rsHasBorrowAfterOwnedUse,
  rsHasLiveRefBorrow,
  rsIsBorrowedAppendLhs,
  rsIsBorrowedCallArgWith,
  rsIsBorrowedNullaryEqArgs,
  rsOrderOwnedExprIndices,
} from './liveness.js';
export {
  activeRsRules,
  computeCopyAdts,
  EMPTY_RS_SCOPE,
  isCopyTyWith,
  type RsInlineRules,
  rsIsCopyTy,
  rsNatBin,
  type RsParamRoKind,
  type RsScope,
  type RsTcoCtx,
  rsTcoCtxForFn,
  rsTy,
  setActiveRsRules,
} from './types.js';
