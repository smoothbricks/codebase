// Fuel-bounded Euclidean div/mod, polynomial/exponential/periodic/stride-sum Peano recurrence solver.
export { structuralNatFuelDivMod } from './recurrence-superopt/fuel-divmod.js';
export { lowerNatOp } from './recurrence-superopt/lower-op.js';
export {
  structuralNatTailOrPolyMulti,
  verifyCondExprCandidate,
  verifyMultiNatExprCandidate,
  verifyUnaryExprCandidate,
} from './recurrence-superopt/poly-multi.js';
