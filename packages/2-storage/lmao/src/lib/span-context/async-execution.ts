/**
 * Monomorphic spanSync0 and sync-first Promise-returning span0..span8 execution helpers.
 *
 * Synchronous Ok / non-retryable Err results avoid allocating outer + inner async
 * generator frames and return Promise.resolve(result) directly.
 */

import { Err, Ok, type Result, SPAN_COMPLETION_OWNER_ERROR } from '../result.js';
import type { SpanExecBuffer, SpanExecContext, SpanExecutionHost } from './auto-execution.js';
import { type RetryTrigger, type SpanEndTargetBuffer, writeRetryEntry, writeSpanEndBuffer } from './lifecycle.js';
import { calculateDelay, getRetryableError, sleep } from './retry.js';

export function runSpanSync0<
  TBuf extends SpanEndTargetBuffer,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
  S,
  E,
>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string | number,
  childCtx: object,
  callsitePlan: TPlan,
  fn: (ctx: TFnCtx) => Result<S, E> | Promise<Result<S, E>>,
): Result<S, E> {
  const ctx = host._spanPre(childCtx, line, name, callsitePlan);
  const buffer = ctx._spanBuffer;
  host._onSpanStart(buffer);
  try {
    const result = fn(ctx);
    if (!(result instanceof Ok) && !(result instanceof Err)) {
      throw new TypeError(SPAN_COMPLETION_OWNER_ERROR);
    }
    result._assertOwner(ctx);
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    host._onSpanEnd(buffer);
  }
}

export function runSpan0<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
  S,
  E,
>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string | number,
  childCtx: object,
  callsitePlan: TPlan,
  fn: (ctx: TFnCtx) => Result<S, E> | Promise<Result<S, E>>,
): Promise<Result<S, E>> {
  let ctx: TCtx;
  try {
    ctx = host._spanPre(childCtx, line, name, callsitePlan);
    host._onSpanStart(ctx._spanBuffer);
  } catch (error) {
    return Promise.reject(error);
  }
  const buffer = ctx._spanBuffer;
  let syncResult: Result<S, E>;
  try {
    const raw = fn(ctx);
    if (!(raw instanceof Ok) && !(raw instanceof Err)) {
      return runSpanAsync0(host, ctx, buffer, fn, raw, undefined);
    }
    const retryError = getRetryableError(raw, 1, ctx);
    if (retryError !== undefined) {
      return runSpanAsync0(host, ctx, buffer, fn, raw, retryError);
    }
    writeSpanEndBuffer(buffer, raw);
    syncResult = raw;
  } catch (error) {
    try {
      host._spanException(buffer, error);
      host._onSpanEnd(buffer);
    } catch (hookError) {
      return Promise.reject(hookError);
    }
    return Promise.reject(error);
  }
  try {
    host._onSpanEnd(buffer);
  } catch (hookError) {
    return Promise.reject(hookError);
  }
  return Promise.resolve(syncResult);
}

async function runSpanAsync0<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
  S,
  E,
>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  ctx: TCtx,
  buffer: TBuf,
  fn: (ctx: TFnCtx) => Result<S, E> | Promise<Result<S, E>>,
  first: Result<S, E> | PromiseLike<Result<S, E>>,
  firstRetryError: RetryTrigger | undefined,
): Promise<Result<S, E>> {
  try {
    let attempt = 1;
    let result = await first;
    let retryError =
      result === first && firstRetryError !== undefined ? firstRetryError : getRetryableError(result, attempt, ctx);
    while (retryError !== undefined) {
      const delay = calculateDelay(retryError.policy, attempt);
      writeRetryEntry(buffer, attempt, retryError, delay);
      await sleep(delay);
      attempt++;
      result = await fn(ctx);
      retryError = getRetryableError(result, attempt, ctx);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    host._onSpanEnd(buffer);
  }
}

export function runSpan1<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
  S,
  E,
  A1,
>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string | number,
  childCtx: object,
  callsitePlan: TPlan,
  fn: (ctx: TFnCtx, a1: A1) => Result<S, E> | Promise<Result<S, E>>,
  a1: A1,
): Promise<Result<S, E>> {
  let ctx: TCtx;
  try {
    ctx = host._spanPre(childCtx, line, name, callsitePlan);
    host._onSpanStart(ctx._spanBuffer);
  } catch (error) {
    return Promise.reject(error);
  }
  const buffer = ctx._spanBuffer;
  let syncResult: Result<S, E>;
  try {
    const raw = fn(ctx, a1);
    if (!(raw instanceof Ok) && !(raw instanceof Err)) {
      return runSpanAsync1(host, ctx, buffer, fn, raw, undefined, a1);
    }
    const retryError = getRetryableError(raw, 1, ctx);
    if (retryError !== undefined) {
      return runSpanAsync1(host, ctx, buffer, fn, raw, retryError, a1);
    }
    writeSpanEndBuffer(buffer, raw);
    syncResult = raw;
  } catch (error) {
    try {
      host._spanException(buffer, error);
      host._onSpanEnd(buffer);
    } catch (hookError) {
      return Promise.reject(hookError);
    }
    return Promise.reject(error);
  }
  try {
    host._onSpanEnd(buffer);
  } catch (hookError) {
    return Promise.reject(hookError);
  }
  return Promise.resolve(syncResult);
}

async function runSpanAsync1<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
  S,
  E,
  A1,
>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  ctx: TCtx,
  buffer: TBuf,
  fn: (ctx: TFnCtx, a1: A1) => Result<S, E> | Promise<Result<S, E>>,
  first: Result<S, E> | PromiseLike<Result<S, E>>,
  firstRetryError: RetryTrigger | undefined,
  a1: A1,
): Promise<Result<S, E>> {
  try {
    let attempt = 1;
    let result = await first;
    let retryError =
      result === first && firstRetryError !== undefined ? firstRetryError : getRetryableError(result, attempt, ctx);
    while (retryError !== undefined) {
      const delay = calculateDelay(retryError.policy, attempt);
      writeRetryEntry(buffer, attempt, retryError, delay);
      await sleep(delay);
      attempt++;
      result = await fn(ctx, a1);
      retryError = getRetryableError(result, attempt, ctx);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    host._onSpanEnd(buffer);
  }
}

export function runSpan2<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
  S,
  E,
  A1,
  A2,
>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string | number,
  childCtx: object,
  callsitePlan: TPlan,
  fn: (ctx: TFnCtx, a1: A1, a2: A2) => Result<S, E> | Promise<Result<S, E>>,
  a1: A1,
  a2: A2,
): Promise<Result<S, E>> {
  let ctx: TCtx;
  try {
    ctx = host._spanPre(childCtx, line, name, callsitePlan);
    host._onSpanStart(ctx._spanBuffer);
  } catch (error) {
    return Promise.reject(error);
  }
  const buffer = ctx._spanBuffer;
  let syncResult: Result<S, E>;
  try {
    const raw = fn(ctx, a1, a2);
    if (!(raw instanceof Ok) && !(raw instanceof Err)) {
      return runSpanAsync2(host, ctx, buffer, fn, raw, undefined, a1, a2);
    }
    const retryError = getRetryableError(raw, 1, ctx);
    if (retryError !== undefined) {
      return runSpanAsync2(host, ctx, buffer, fn, raw, retryError, a1, a2);
    }
    writeSpanEndBuffer(buffer, raw);
    syncResult = raw;
  } catch (error) {
    try {
      host._spanException(buffer, error);
      host._onSpanEnd(buffer);
    } catch (hookError) {
      return Promise.reject(hookError);
    }
    return Promise.reject(error);
  }
  try {
    host._onSpanEnd(buffer);
  } catch (hookError) {
    return Promise.reject(hookError);
  }
  return Promise.resolve(syncResult);
}

async function runSpanAsync2<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
  S,
  E,
  A1,
  A2,
>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  ctx: TCtx,
  buffer: TBuf,
  fn: (ctx: TFnCtx, a1: A1, a2: A2) => Result<S, E> | Promise<Result<S, E>>,
  first: Result<S, E> | PromiseLike<Result<S, E>>,
  firstRetryError: RetryTrigger | undefined,
  a1: A1,
  a2: A2,
): Promise<Result<S, E>> {
  try {
    let attempt = 1;
    let result = await first;
    let retryError =
      result === first && firstRetryError !== undefined ? firstRetryError : getRetryableError(result, attempt, ctx);
    while (retryError !== undefined) {
      const delay = calculateDelay(retryError.policy, attempt);
      writeRetryEntry(buffer, attempt, retryError, delay);
      await sleep(delay);
      attempt++;
      result = await fn(ctx, a1, a2);
      retryError = getRetryableError(result, attempt, ctx);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    host._onSpanEnd(buffer);
  }
}

export function runSpan3<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
  S,
  E,
  A1,
  A2,
  A3,
>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string | number,
  childCtx: object,
  callsitePlan: TPlan,
  fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3) => Result<S, E> | Promise<Result<S, E>>,
  a1: A1,
  a2: A2,
  a3: A3,
): Promise<Result<S, E>> {
  let ctx: TCtx;
  try {
    ctx = host._spanPre(childCtx, line, name, callsitePlan);
    host._onSpanStart(ctx._spanBuffer);
  } catch (error) {
    return Promise.reject(error);
  }
  const buffer = ctx._spanBuffer;
  let syncResult: Result<S, E>;
  try {
    const raw = fn(ctx, a1, a2, a3);
    if (!(raw instanceof Ok) && !(raw instanceof Err)) {
      return runSpanAsync3(host, ctx, buffer, fn, raw, undefined, a1, a2, a3);
    }
    const retryError = getRetryableError(raw, 1, ctx);
    if (retryError !== undefined) {
      return runSpanAsync3(host, ctx, buffer, fn, raw, retryError, a1, a2, a3);
    }
    writeSpanEndBuffer(buffer, raw);
    syncResult = raw;
  } catch (error) {
    try {
      host._spanException(buffer, error);
      host._onSpanEnd(buffer);
    } catch (hookError) {
      return Promise.reject(hookError);
    }
    return Promise.reject(error);
  }
  try {
    host._onSpanEnd(buffer);
  } catch (hookError) {
    return Promise.reject(hookError);
  }
  return Promise.resolve(syncResult);
}

async function runSpanAsync3<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
  S,
  E,
  A1,
  A2,
  A3,
>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  ctx: TCtx,
  buffer: TBuf,
  fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3) => Result<S, E> | Promise<Result<S, E>>,
  first: Result<S, E> | PromiseLike<Result<S, E>>,
  firstRetryError: RetryTrigger | undefined,
  a1: A1,
  a2: A2,
  a3: A3,
): Promise<Result<S, E>> {
  try {
    let attempt = 1;
    let result = await first;
    let retryError =
      result === first && firstRetryError !== undefined ? firstRetryError : getRetryableError(result, attempt, ctx);
    while (retryError !== undefined) {
      const delay = calculateDelay(retryError.policy, attempt);
      writeRetryEntry(buffer, attempt, retryError, delay);
      await sleep(delay);
      attempt++;
      result = await fn(ctx, a1, a2, a3);
      retryError = getRetryableError(result, attempt, ctx);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    host._onSpanEnd(buffer);
  }
}

export function runSpan4<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string | number,
  childCtx: object,
  callsitePlan: TPlan,
  fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4) => Result<S, E> | Promise<Result<S, E>>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
): Promise<Result<S, E>> {
  let ctx: TCtx;
  try {
    ctx = host._spanPre(childCtx, line, name, callsitePlan);
    host._onSpanStart(ctx._spanBuffer);
  } catch (error) {
    return Promise.reject(error);
  }
  const buffer = ctx._spanBuffer;
  let syncResult: Result<S, E>;
  try {
    const raw = fn(ctx, a1, a2, a3, a4);
    if (!(raw instanceof Ok) && !(raw instanceof Err)) {
      return runSpanAsync4(host, ctx, buffer, fn, raw, undefined, a1, a2, a3, a4);
    }
    const retryError = getRetryableError(raw, 1, ctx);
    if (retryError !== undefined) {
      return runSpanAsync4(host, ctx, buffer, fn, raw, retryError, a1, a2, a3, a4);
    }
    writeSpanEndBuffer(buffer, raw);
    syncResult = raw;
  } catch (error) {
    try {
      host._spanException(buffer, error);
      host._onSpanEnd(buffer);
    } catch (hookError) {
      return Promise.reject(hookError);
    }
    return Promise.reject(error);
  }
  try {
    host._onSpanEnd(buffer);
  } catch (hookError) {
    return Promise.reject(hookError);
  }
  return Promise.resolve(syncResult);
}

async function runSpanAsync4<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  ctx: TCtx,
  buffer: TBuf,
  fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4) => Result<S, E> | Promise<Result<S, E>>,
  first: Result<S, E> | PromiseLike<Result<S, E>>,
  firstRetryError: RetryTrigger | undefined,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
): Promise<Result<S, E>> {
  try {
    let attempt = 1;
    let result = await first;
    let retryError =
      result === first && firstRetryError !== undefined ? firstRetryError : getRetryableError(result, attempt, ctx);
    while (retryError !== undefined) {
      const delay = calculateDelay(retryError.policy, attempt);
      writeRetryEntry(buffer, attempt, retryError, delay);
      await sleep(delay);
      attempt++;
      result = await fn(ctx, a1, a2, a3, a4);
      retryError = getRetryableError(result, attempt, ctx);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    host._onSpanEnd(buffer);
  }
}

export function runSpan5<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
  A5,
>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string | number,
  childCtx: object,
  callsitePlan: TPlan,
  fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5) => Result<S, E> | Promise<Result<S, E>>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
): Promise<Result<S, E>> {
  let ctx: TCtx;
  try {
    ctx = host._spanPre(childCtx, line, name, callsitePlan);
    host._onSpanStart(ctx._spanBuffer);
  } catch (error) {
    return Promise.reject(error);
  }
  const buffer = ctx._spanBuffer;
  let syncResult: Result<S, E>;
  try {
    const raw = fn(ctx, a1, a2, a3, a4, a5);
    if (!(raw instanceof Ok) && !(raw instanceof Err)) {
      return runSpanAsync5(host, ctx, buffer, fn, raw, undefined, a1, a2, a3, a4, a5);
    }
    const retryError = getRetryableError(raw, 1, ctx);
    if (retryError !== undefined) {
      return runSpanAsync5(host, ctx, buffer, fn, raw, retryError, a1, a2, a3, a4, a5);
    }
    writeSpanEndBuffer(buffer, raw);
    syncResult = raw;
  } catch (error) {
    try {
      host._spanException(buffer, error);
      host._onSpanEnd(buffer);
    } catch (hookError) {
      return Promise.reject(hookError);
    }
    return Promise.reject(error);
  }
  try {
    host._onSpanEnd(buffer);
  } catch (hookError) {
    return Promise.reject(hookError);
  }
  return Promise.resolve(syncResult);
}

async function runSpanAsync5<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
  A5,
>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  ctx: TCtx,
  buffer: TBuf,
  fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5) => Result<S, E> | Promise<Result<S, E>>,
  first: Result<S, E> | PromiseLike<Result<S, E>>,
  firstRetryError: RetryTrigger | undefined,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
): Promise<Result<S, E>> {
  try {
    let attempt = 1;
    let result = await first;
    let retryError =
      result === first && firstRetryError !== undefined ? firstRetryError : getRetryableError(result, attempt, ctx);
    while (retryError !== undefined) {
      const delay = calculateDelay(retryError.policy, attempt);
      writeRetryEntry(buffer, attempt, retryError, delay);
      await sleep(delay);
      attempt++;
      result = await fn(ctx, a1, a2, a3, a4, a5);
      retryError = getRetryableError(result, attempt, ctx);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    host._onSpanEnd(buffer);
  }
}

export function runSpan6<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
  A5,
  A6,
>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string | number,
  childCtx: object,
  callsitePlan: TPlan,
  fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5, a6: A6) => Result<S, E> | Promise<Result<S, E>>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
): Promise<Result<S, E>> {
  let ctx: TCtx;
  try {
    ctx = host._spanPre(childCtx, line, name, callsitePlan);
    host._onSpanStart(ctx._spanBuffer);
  } catch (error) {
    return Promise.reject(error);
  }
  const buffer = ctx._spanBuffer;
  let syncResult: Result<S, E>;
  try {
    const raw = fn(ctx, a1, a2, a3, a4, a5, a6);
    if (!(raw instanceof Ok) && !(raw instanceof Err)) {
      return runSpanAsync6(host, ctx, buffer, fn, raw, undefined, a1, a2, a3, a4, a5, a6);
    }
    const retryError = getRetryableError(raw, 1, ctx);
    if (retryError !== undefined) {
      return runSpanAsync6(host, ctx, buffer, fn, raw, retryError, a1, a2, a3, a4, a5, a6);
    }
    writeSpanEndBuffer(buffer, raw);
    syncResult = raw;
  } catch (error) {
    try {
      host._spanException(buffer, error);
      host._onSpanEnd(buffer);
    } catch (hookError) {
      return Promise.reject(hookError);
    }
    return Promise.reject(error);
  }
  try {
    host._onSpanEnd(buffer);
  } catch (hookError) {
    return Promise.reject(hookError);
  }
  return Promise.resolve(syncResult);
}

async function runSpanAsync6<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
  A5,
  A6,
>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  ctx: TCtx,
  buffer: TBuf,
  fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5, a6: A6) => Result<S, E> | Promise<Result<S, E>>,
  first: Result<S, E> | PromiseLike<Result<S, E>>,
  firstRetryError: RetryTrigger | undefined,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
): Promise<Result<S, E>> {
  try {
    let attempt = 1;
    let result = await first;
    let retryError =
      result === first && firstRetryError !== undefined ? firstRetryError : getRetryableError(result, attempt, ctx);
    while (retryError !== undefined) {
      const delay = calculateDelay(retryError.policy, attempt);
      writeRetryEntry(buffer, attempt, retryError, delay);
      await sleep(delay);
      attempt++;
      result = await fn(ctx, a1, a2, a3, a4, a5, a6);
      retryError = getRetryableError(result, attempt, ctx);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    host._onSpanEnd(buffer);
  }
}

export function runSpan7<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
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
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string | number,
  childCtx: object,
  callsitePlan: TPlan,
  fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5, a6: A6, a7: A7) => Result<S, E> | Promise<Result<S, E>>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
  a7: A7,
): Promise<Result<S, E>> {
  let ctx: TCtx;
  try {
    ctx = host._spanPre(childCtx, line, name, callsitePlan);
    host._onSpanStart(ctx._spanBuffer);
  } catch (error) {
    return Promise.reject(error);
  }
  const buffer = ctx._spanBuffer;
  let syncResult: Result<S, E>;
  try {
    const raw = fn(ctx, a1, a2, a3, a4, a5, a6, a7);
    if (!(raw instanceof Ok) && !(raw instanceof Err)) {
      return runSpanAsync7(host, ctx, buffer, fn, raw, undefined, a1, a2, a3, a4, a5, a6, a7);
    }
    const retryError = getRetryableError(raw, 1, ctx);
    if (retryError !== undefined) {
      return runSpanAsync7(host, ctx, buffer, fn, raw, retryError, a1, a2, a3, a4, a5, a6, a7);
    }
    writeSpanEndBuffer(buffer, raw);
    syncResult = raw;
  } catch (error) {
    try {
      host._spanException(buffer, error);
      host._onSpanEnd(buffer);
    } catch (hookError) {
      return Promise.reject(hookError);
    }
    return Promise.reject(error);
  }
  try {
    host._onSpanEnd(buffer);
  } catch (hookError) {
    return Promise.reject(hookError);
  }
  return Promise.resolve(syncResult);
}

async function runSpanAsync7<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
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
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  ctx: TCtx,
  buffer: TBuf,
  fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5, a6: A6, a7: A7) => Result<S, E> | Promise<Result<S, E>>,
  first: Result<S, E> | PromiseLike<Result<S, E>>,
  firstRetryError: RetryTrigger | undefined,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
  a7: A7,
): Promise<Result<S, E>> {
  try {
    let attempt = 1;
    let result = await first;
    let retryError =
      result === first && firstRetryError !== undefined ? firstRetryError : getRetryableError(result, attempt, ctx);
    while (retryError !== undefined) {
      const delay = calculateDelay(retryError.policy, attempt);
      writeRetryEntry(buffer, attempt, retryError, delay);
      await sleep(delay);
      attempt++;
      result = await fn(ctx, a1, a2, a3, a4, a5, a6, a7);
      retryError = getRetryableError(result, attempt, ctx);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    host._onSpanEnd(buffer);
  }
}

export function runSpan8<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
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
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string | number,
  childCtx: object,
  callsitePlan: TPlan,
  fn: (
    ctx: TFnCtx,
    a1: A1,
    a2: A2,
    a3: A3,
    a4: A4,
    a5: A5,
    a6: A6,
    a7: A7,
    a8: A8,
  ) => Result<S, E> | Promise<Result<S, E>>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
  a7: A7,
  a8: A8,
): Promise<Result<S, E>> {
  let ctx: TCtx;
  try {
    ctx = host._spanPre(childCtx, line, name, callsitePlan);
    host._onSpanStart(ctx._spanBuffer);
  } catch (error) {
    return Promise.reject(error);
  }
  const buffer = ctx._spanBuffer;
  let syncResult: Result<S, E>;
  try {
    const raw = fn(ctx, a1, a2, a3, a4, a5, a6, a7, a8);
    if (!(raw instanceof Ok) && !(raw instanceof Err)) {
      return runSpanAsync8(host, ctx, buffer, fn, raw, undefined, a1, a2, a3, a4, a5, a6, a7, a8);
    }
    const retryError = getRetryableError(raw, 1, ctx);
    if (retryError !== undefined) {
      return runSpanAsync8(host, ctx, buffer, fn, raw, retryError, a1, a2, a3, a4, a5, a6, a7, a8);
    }
    writeSpanEndBuffer(buffer, raw);
    syncResult = raw;
  } catch (error) {
    try {
      host._spanException(buffer, error);
      host._onSpanEnd(buffer);
    } catch (hookError) {
      return Promise.reject(hookError);
    }
    return Promise.reject(error);
  }
  try {
    host._onSpanEnd(buffer);
  } catch (hookError) {
    return Promise.reject(hookError);
  }
  return Promise.resolve(syncResult);
}

async function runSpanAsync8<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan,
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
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  ctx: TCtx,
  buffer: TBuf,
  fn: (
    ctx: TFnCtx,
    a1: A1,
    a2: A2,
    a3: A3,
    a4: A4,
    a5: A5,
    a6: A6,
    a7: A7,
    a8: A8,
  ) => Result<S, E> | Promise<Result<S, E>>,
  first: Result<S, E> | PromiseLike<Result<S, E>>,
  firstRetryError: RetryTrigger | undefined,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
  a7: A7,
  a8: A8,
): Promise<Result<S, E>> {
  try {
    let attempt = 1;
    let result = await first;
    let retryError =
      result === first && firstRetryError !== undefined ? firstRetryError : getRetryableError(result, attempt, ctx);
    while (retryError !== undefined) {
      const delay = calculateDelay(retryError.policy, attempt);
      writeRetryEntry(buffer, attempt, retryError, delay);
      await sleep(delay);
      attempt++;
      result = await fn(ctx, a1, a2, a3, a4, a5, a6, a7, a8);
      retryError = getRetryableError(result, attempt, ctx);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    host._onSpanEnd(buffer);
  }
}
