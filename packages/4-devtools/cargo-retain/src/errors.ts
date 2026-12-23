import type { Acyclic, CheckFree } from '@smoothbricks/aspects';

type ResultOk<T> = Acyclic<{ readonly ok: true; readonly value: T }>;
type ResultErr<E> = Acyclic<{ readonly ok: false; readonly error: E }>;
/** A known failure is a value the caller handles, never an exception it has to remember to catch. */
export type Result<T, E> = ResultOk<T> | ResultErr<E>;

/** @checkfree */
export function describeCause(error: unknown): CheckFree<string> {
  return error instanceof Error ? error.message : String(error);
}

/** @checkfree */
export function errorCode(error: unknown): CheckFree<string | undefined> {
  return error instanceof Error && 'code' in error && typeof error.code === 'string' ? error.code : undefined;
}
