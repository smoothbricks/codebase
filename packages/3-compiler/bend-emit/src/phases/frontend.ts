// Bend2 elaborated-core frontend: type/term lifting, closure digests, and reference evaluator.
export {
  adtCtors,
  baseCtorsOf,
  collectTypes,
  computeRecursiveAdts,
  ctorFieldsForScrut,
  ctorInfoFor,
} from './frontend/adt-types.js';
export { type ClosureDigests, canonicalTerm, computeClosureDigests, lawDigest } from './frontend/closure-digest.js';
export { compileFn, compileLaw, INTRINSIC, lawProven } from './frontend/compile.js';
export {
  evalExpr,
  evalFn,
  evalNatBin,
  evalNatUn,
  evalStmt,
  evalU32Bin,
  evalU32FromNat,
  evalU32Shift,
  evalU32ToNat,
  evalU32Un,
  holds,
  type V,
  verifyUsedBaseNatIntrinsics,
  verifyUsedBaseU32Intrinsics,
} from './frontend/eval-verify.js';
export { named, sigOf, tyOf, tyToTerm } from './frontend/types-sig.js';
