/**
 * Arity-specialized span retry execution loops and backoff delay calculator.
 */

import type { RetryPolicy } from '../errors/retry-policy.js';
import { TransientError } from '../errors/Transient.js';
import { Err, Ok, type Result, SPAN_COMPLETION_OWNER_ERROR } from '../result.js';
import { type RetryTrigger, type SpanRetryTargetBuffer, writeRetryEntry } from './lifecycle.js';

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
 * Uses integer shift for exponential attempts `<= 30` before falling back to `2 ** (attempt - 1)`.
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

export async function executeWithRetry0<TRoot, TBuf extends SpanRetryTargetBuffer<TRoot>, CtxObj extends object, S, E>(
  buffer: TBuf,
  fn: (ctx: CtxObj) => Result<S, E> | Promise<Result<S, E>>,
  ctx: CtxObj,
): Promise<Result<S, E>> {
  let attempt = 0;
  while (true) {
    attempt++;
    const raw = fn(ctx);
    const result = raw instanceof Ok || raw instanceof Err ? raw : await raw;
    const retryError = getRetryableError(result, attempt, ctx);
    if (!retryError) return result;
    const delay = calculateDelay(retryError.policy, attempt);
    writeRetryEntry(buffer, attempt, retryError, delay);
    await sleep(delay);
  }
}

export async function executeWithRetry1<
  TRoot,
  TBuf extends SpanRetryTargetBuffer<TRoot>,
  CtxObj extends object,
  S,
  E,
  A1,
>(
  buffer: TBuf,
  fn: (ctx: CtxObj, a1: A1) => Result<S, E> | Promise<Result<S, E>>,
  ctx: CtxObj,
  a1: A1,
): Promise<Result<S, E>> {
  let attempt = 0;
  while (true) {
    attempt++;
    const raw = fn(ctx, a1);
    const result = raw instanceof Ok || raw instanceof Err ? raw : await raw;
    const retryError = getRetryableError(result, attempt, ctx);
    if (!retryError) return result;
    const delay = calculateDelay(retryError.policy, attempt);
    writeRetryEntry(buffer, attempt, retryError, delay);
    await sleep(delay);
  }
}

export async function executeWithRetry2<
  TRoot,
  TBuf extends SpanRetryTargetBuffer<TRoot>,
  CtxObj extends object,
  S,
  E,
  A1,
  A2,
>(
  buffer: TBuf,
  fn: (ctx: CtxObj, a1: A1, a2: A2) => Result<S, E> | Promise<Result<S, E>>,
  ctx: CtxObj,
  a1: A1,
  a2: A2,
): Promise<Result<S, E>> {
  let attempt = 0;
  while (true) {
    attempt++;
    const raw = fn(ctx, a1, a2);
    const result = raw instanceof Ok || raw instanceof Err ? raw : await raw;
    const retryError = getRetryableError(result, attempt, ctx);
    if (!retryError) return result;
    const delay = calculateDelay(retryError.policy, attempt);
    writeRetryEntry(buffer, attempt, retryError, delay);
    await sleep(delay);
  }
}

export async function executeWithRetry3<
  TRoot,
  TBuf extends SpanRetryTargetBuffer<TRoot>,
  CtxObj extends object,
  S,
  E,
  A1,
  A2,
  A3,
>(
  buffer: TBuf,
  fn: (ctx: CtxObj, a1: A1, a2: A2, a3: A3) => Result<S, E> | Promise<Result<S, E>>,
  ctx: CtxObj,
  a1: A1,
  a2: A2,
  a3: A3,
): Promise<Result<S, E>> {
  let attempt = 0;
  while (true) {
    attempt++;
    const raw = fn(ctx, a1, a2, a3);
    const result = raw instanceof Ok || raw instanceof Err ? raw : await raw;
    const retryError = getRetryableError(result, attempt, ctx);
    if (!retryError) return result;
    const delay = calculateDelay(retryError.policy, attempt);
    writeRetryEntry(buffer, attempt, retryError, delay);
    await sleep(delay);
  }
}

export async function executeWithRetry4<
  TRoot,
  TBuf extends SpanRetryTargetBuffer<TRoot>,
  CtxObj extends object,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
>(
  buffer: TBuf,
  fn: (ctx: CtxObj, a1: A1, a2: A2, a3: A3, a4: A4) => Result<S, E> | Promise<Result<S, E>>,
  ctx: CtxObj,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
): Promise<Result<S, E>> {
  let attempt = 0;
  while (true) {
    attempt++;
    const raw = fn(ctx, a1, a2, a3, a4);
    const result = raw instanceof Ok || raw instanceof Err ? raw : await raw;
    const retryError = getRetryableError(result, attempt, ctx);
    if (!retryError) return result;
    const delay = calculateDelay(retryError.policy, attempt);
    writeRetryEntry(buffer, attempt, retryError, delay);
    await sleep(delay);
  }
}

export async function executeWithRetry5<
  TRoot,
  TBuf extends SpanRetryTargetBuffer<TRoot>,
  CtxObj extends object,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
  A5,
>(
  buffer: TBuf,
  fn: (ctx: CtxObj, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5) => Result<S, E> | Promise<Result<S, E>>,
  ctx: CtxObj,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
): Promise<Result<S, E>> {
  let attempt = 0;
  while (true) {
    attempt++;
    const raw = fn(ctx, a1, a2, a3, a4, a5);
    const result = raw instanceof Ok || raw instanceof Err ? raw : await raw;
    const retryError = getRetryableError(result, attempt, ctx);
    if (!retryError) return result;
    const delay = calculateDelay(retryError.policy, attempt);
    writeRetryEntry(buffer, attempt, retryError, delay);
    await sleep(delay);
  }
}

export async function executeWithRetry6<
  TRoot,
  TBuf extends SpanRetryTargetBuffer<TRoot>,
  CtxObj extends object,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
  A5,
  A6,
>(
  buffer: TBuf,
  fn: (ctx: CtxObj, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5, a6: A6) => Result<S, E> | Promise<Result<S, E>>,
  ctx: CtxObj,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
): Promise<Result<S, E>> {
  let attempt = 0;
  while (true) {
    attempt++;
    const raw = fn(ctx, a1, a2, a3, a4, a5, a6);
    const result = raw instanceof Ok || raw instanceof Err ? raw : await raw;
    const retryError = getRetryableError(result, attempt, ctx);
    if (!retryError) return result;
    const delay = calculateDelay(retryError.policy, attempt);
    writeRetryEntry(buffer, attempt, retryError, delay);
    await sleep(delay);
  }
}

export async function executeWithRetry7<
  TRoot,
  TBuf extends SpanRetryTargetBuffer<TRoot>,
  CtxObj extends object,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
  A5,
  A6,
  A7,
>(
  buffer: TBuf,
  fn: (ctx: CtxObj, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5, a6: A6, a7: A7) => Result<S, E> | Promise<Result<S, E>>,
  ctx: CtxObj,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
  a7: A7,
): Promise<Result<S, E>> {
  let attempt = 0;
  while (true) {
    attempt++;
    const raw = fn(ctx, a1, a2, a3, a4, a5, a6, a7);
    const result = raw instanceof Ok || raw instanceof Err ? raw : await raw;
    const retryError = getRetryableError(result, attempt, ctx);
    if (!retryError) return result;
    const delay = calculateDelay(retryError.policy, attempt);
    writeRetryEntry(buffer, attempt, retryError, delay);
    await sleep(delay);
  }
}

export async function executeWithRetry8<
  TRoot,
  TBuf extends SpanRetryTargetBuffer<TRoot>,
  CtxObj extends object,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
  A5,
  A6,
  A7,
  A8,
>(
  buffer: TBuf,
  fn: (
    ctx: CtxObj,
    a1: A1,
    a2: A2,
    a3: A3,
    a4: A4,
    a5: A5,
    a6: A6,
    a7: A7,
    a8: A8,
  ) => Result<S, E> | Promise<Result<S, E>>,
  ctx: CtxObj,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
  a7: A7,
  a8: A8,
): Promise<Result<S, E>> {
  let attempt = 0;
  while (true) {
    attempt++;
    const raw = fn(ctx, a1, a2, a3, a4, a5, a6, a7, a8);
    const result = raw instanceof Ok || raw instanceof Err ? raw : await raw;
    const retryError = getRetryableError(result, attempt, ctx);
    if (!retryError) return result;
    const delay = calculateDelay(retryError.policy, attempt);
    writeRetryEntry(buffer, attempt, retryError, delay);
    await sleep(delay);
  }
}
//#endregion smoo/lmao!n/op-retry.loop
