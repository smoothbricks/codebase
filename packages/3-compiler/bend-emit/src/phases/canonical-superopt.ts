// Generalized Canonical IR Super-Optimizer barrel.
export {
  cancelPredPlusOneInStmt,
  simplifyAlgebraicExpr,
  simplifyLinearNatExpr,
  simplifyLinearNatFn,
  simplifyNatAndU32Expr,
} from './canonical-superopt/algebraic.js';
export { inlineTrivialPrimCalls } from './canonical-superopt/inline-prims.js';
export { shareCalls } from './canonical-superopt/share-calls.js';
export { extractSingleLeafRecordChain, simplifyCanonicalFn } from './canonical-superopt/simplify-stmt.js';
