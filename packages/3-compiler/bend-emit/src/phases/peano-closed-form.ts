// Structural Peano relational & arithmetic closed-form recognition + dyadic fuel-halving log2/bit_len.
export {
  bareName,
  isPureFuelHalvingHelper,
  NAMED_NAT_BIN,
  structuralNatFuelHalvingLog,
  verifyBinCandidate,
  verifyUnCandidate,
} from './peano-closed-form/fuel-log-verify.js';
export {
  buildNatPolyExpr,
  extractCubicNatPolyFromUnaryStep,
  extractLinearNatTerms,
} from './peano-closed-form/poly-extract.js';
export {
  lowerNatRelation,
  natRelation,
  natTieRelation,
  natUnaryZeroBool,
  stmtSimpleBoolOf,
} from './peano-closed-form/relations.js';
export { structuralNatBin, structuralNatCond, structuralNatUnary } from './peano-closed-form/structural-ops.js';
