// Tail-recursion modulo scalar, associative monoid, ADT-field bump, and Option-tournament accumulation.
export {
  type AdtScalarBumpHelper,
  detectAdtScalarBumpHelpers,
  tryPromoteAdtAdditiveTailRec,
} from './additive-monoid/adt-scalar-bump.js';
export {
  exprCannotThrowNatOverflow,
  tryPromoteAssociativeMonoidTailRec,
} from './additive-monoid/associative-monoid.js';
export { tryPromoteOptionTournamentTailRec } from './additive-monoid/option-tournament.js';
export { tryPromoteAdditiveTailRec } from './additive-monoid/scalar-additive.js';
