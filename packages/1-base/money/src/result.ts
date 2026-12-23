import type { Acyclic, CheckFree, NoThrow } from '@smoothbricks/aspects';

type ResultOk<T> = Acyclic<{ readonly ok: true; readonly value: T }>;
type ResultErr<E> = Acyclic<{ readonly ok: false; readonly error: E }>;

/** The outcome of an operation a correct caller can make fail: the refusal is a value, never an exception. */
export type Result<T, E> = ResultOk<T> | ResultErr<E>;

/** @checkfree */
export function ok<T>(value: T): NoThrow<CheckFree<Result<T, never>>> {
  return { ok: true, value };
}

/** @checkfree */
export function err<E>(error: E): NoThrow<CheckFree<Result<never, E>>> {
  return { ok: false, error };
}
