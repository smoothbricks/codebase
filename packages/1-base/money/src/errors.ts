import type { Acyclic } from '@smoothbricks/aspects';

type UnknownCurrencyViolation = Acyclic<{
  readonly code: 'UNKNOWN_CURRENCY';
  readonly op: string;
  readonly currency: string | number;
}>;
type OutOfBackingViolation = Acyclic<{
  readonly code: 'OUT_OF_BACKING';
  readonly op: string;
  readonly currency: string;
  readonly amount: string;
}>;
type CurrencyMismatchViolation = Acyclic<{
  readonly code: 'CURRENCY_MISMATCH';
  readonly op: string;
  readonly left: string;
  readonly right: string;
}>;
type FinerThanRuntimeViolation = Acyclic<{
  readonly code: 'FINER_THAN_RUNTIME';
  readonly op: string;
  readonly currency: string;
  readonly text: string;
  readonly runtimeDecimals: number;
}>;
type InvalidTextViolation = Acyclic<{ readonly code: 'INVALID_TEXT'; readonly op: string; readonly text: string }>;
type UnbalancedViolation = Acyclic<{
  readonly code: 'UNBALANCED';
  readonly op: string;
  readonly currency: string;
  readonly imbalance: string;
}>;
type InvalidCellViolation = Acyclic<{
  readonly code: 'INVALID_CELL';
  readonly op: string;
  readonly cell: number;
  readonly reason: string;
}>;

/**
 * Why a money operation refused. Every refusal names its operation and the values involved; amounts are written as
 * exact decimal integers of their stored units, so a refusal serializes as it is.
 */
export type MoneyViolation =
  /** The currency is not in the list, or not in the registry's accepted subset. */
  | UnknownCurrencyViolation
  /** No narrow cell holds the amount (spec §8): the wide variant is not built. */
  | OutOfBackingViolation
  | CurrencyMismatchViolation
  /** Decimal text with a nonzero digit past the currency's runtime scale. */
  | FinerThanRuntimeViolation
  | InvalidTextViolation
  | UnbalancedViolation
  | InvalidCellViolation;
