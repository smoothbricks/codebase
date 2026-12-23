// Public barrel for Rust expression/statement liveness and move-vs-clone planning.
export {
  type RsCallEvalPlan,
  rsCallEvalOrder,
  rsCountRawOwnedExpr,
  rsCountVarUsesExpr,
  rsHasBorrowAfterOwnedUse,
  rsIsBorrowedAppendLhs,
  rsIsBorrowedCallArgWith,
  rsIsBorrowedNullaryEqArgs,
  rsOrderOwnedExprIndices,
  type RsTupleEvalPlan,
  rsTupleEvalOrder,
} from './liveness/expr-counts.js';
export {
  rsBuildRemMoves,
  rsCanBindAsRef,
  rsCountTotalOwnedStmt,
  rsCountVarUsesStmt,
  rsEvaluatedSelfArgs,
  rsHasLiveRefBorrow,
  rsMaxOwnedPathUsesStmt,
  rsReadsOwnedOnEveryPath,
} from './liveness/stmt-moves.js';
