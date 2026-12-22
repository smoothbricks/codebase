/**
 * Shared span retry classification, backoff delay calculator, and timer primitive.
 */

import type { RetryPolicy } from '../errors/retry-policy.js';
import { TransientError } from '../errors/Transient.js';
import { Err, Ok, type Result, SPAN_COMPLETION_OWNER_ERROR } from '../result.js';
import type { RetryTrigger } from './lifecycle.js';

export function getRetryableError<S, E>(
  result: Result<S, E>,
  attempt: number,
  owner: object,
): RetryTrigger | undefined {
  if (!(result instanceof Ok) && !(result instanceof Err)) {
    throw new TypeError(SPAN_COMPLETION_OWNER_ERROR);
  }
  result._assertOwner(owner);
  if (!(result instanceof Err) || !(result.error instanceof TransientError)) return undefined;
  if (attempt >= result.error.policy.maxAttempts) return undefined;
  return {
    code: result.error.code,
    policy: result.error.policy,
  };
}

//#region smoo/lmao!n/op-retry.delay
/**
 * Calculate delay for retry based on policy and 1-indexed attempt number.
 * Uses integer shift for exponential attempts `<= 31` before falling back to `2 ** (attempt - 1)`.
 */
export function calculateDelay(policy: RetryPolicy, attempt: number): number {
  let delay: number;

  switch (policy.backoff) {
    case 'exponential': {
      const factor = attempt <= 31 ? 1 << (attempt - 1) : 2 ** (attempt - 1);
      delay = Math.min(policy.baseDelayMs * factor, policy.maxDelayMs ?? 30000);
      break;
    }
    case 'linear':
      delay = Math.min(policy.baseDelayMs * attempt, policy.maxDelayMs ?? 30000);
      break;
    case 'fixed':
      delay = policy.baseDelayMs;
      break;
    default:
      delay = policy.baseDelayMs;
  }

  if (policy.jitter !== false) {
    delay = Math.floor(Math.random() * delay);
  }

  return delay;
}
//#endregion smoo/lmao!n/op-retry.delay

//#region smoo/lmao!n/op-retry.loop
export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
//#endregion smoo/lmao!n/op-retry.loop
