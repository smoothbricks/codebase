/**
 * Arity-specialized sync-first spanAuto0..spanAuto8 execution helpers.
 *
 * Parameterized over closed generic structural interfaces so no open-bag
 * context types or unknown parameter widenings enter this module.
 */

import { Err, Ok, type Result } from '../result.js';
import {
  type RetryTrigger,
  type SpanEndTargetBuffer,
  type SpanRetryTargetBuffer,
  writeRetryEntry,
  writeSpanEndBuffer,
} from './lifecycle.js';
import { calculateDelay, getRetryableError, sleep } from './retry.js';

export type SpanExecBuffer<TRoot> = SpanEndTargetBuffer & SpanRetryTargetBuffer<TRoot>;

export interface SpanExecContext<TBuf> {
  readonly _spanBuffer: TBuf;
}

export interface SpanExecutionHost<TPlan, TCtx, TBuf> {
  _spanPre(childCtx: object, line: number, name: string | number, callsitePlan: TPlan): TCtx;
  _spanException<TErr>(childBuffer: TBuf, error: TErr): void;
  _onSpanStart(childBuffer: TBuf): void;
  _onSpanEnd(childBuffer: TBuf): void;
}

export interface SpanAutoPlan<THost> {
  newCtx0(parent: THost): object;
}

export interface SpanAutoOp0<THost, TPlan extends SpanAutoPlan<THost>, TFnCtx, S, E> {
  readonly callsitePlan: TPlan;
  fn(ctx: TFnCtx): Result<S, E> | Promise<Result<S, E>>;
}

export function runSpanAuto0<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
  S,
  E,
>(
  host: THost & SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string,
  op: SpanAutoOp0<THost, TPlan, TFnCtx, S, E>,
): Result<S, E> | Promise<Result<S, E>> {
  const plan = op.callsitePlan;
  const ctx = host._spanPre(plan.newCtx0(host), line, name, plan);
  const buffer = ctx._spanBuffer;
  host._onSpanStart(buffer);
  let isAsync = false;
  try {
    const result = op.fn(ctx);
    const isSync = result instanceof Ok || result instanceof Err;
    const retryError = isSync ? getRetryableError(result, 1, ctx) : undefined;
    if (!isSync || retryError !== undefined) {
      isAsync = true;
      return runSpanAutoAsync0(host, ctx, buffer, op, result, retryError);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    if (!isAsync) {
      host._onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync0<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
  S,
  E,
>(
  host: THost,
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp0<THost, TPlan, TFnCtx, S, E>,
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
      result = await op.fn(ctx);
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

export interface SpanAutoOp1<THost, TPlan extends SpanAutoPlan<THost>, TFnCtx, S, E, A1> {
  readonly callsitePlan: TPlan;
  fn(ctx: TFnCtx, a1: A1): Result<S, E> | Promise<Result<S, E>>;
}

export function runSpanAuto1<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
  S,
  E,
  A1,
>(
  host: THost & SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string,
  op: SpanAutoOp1<THost, TPlan, TFnCtx, S, E, A1>,
  a1: A1,
): Result<S, E> | Promise<Result<S, E>> {
  const plan = op.callsitePlan;
  const ctx = host._spanPre(plan.newCtx0(host), line, name, plan);
  const buffer = ctx._spanBuffer;
  host._onSpanStart(buffer);
  let isAsync = false;
  try {
    const result = op.fn(ctx, a1);
    const isSync = result instanceof Ok || result instanceof Err;
    const retryError = isSync ? getRetryableError(result, 1, ctx) : undefined;
    if (!isSync || retryError !== undefined) {
      isAsync = true;
      return runSpanAutoAsync1(host, ctx, buffer, op, result, retryError, a1);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    if (!isAsync) {
      host._onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync1<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
  S,
  E,
  A1,
>(
  host: THost,
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp1<THost, TPlan, TFnCtx, S, E, A1>,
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
      result = await op.fn(ctx, a1);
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

export interface SpanAutoOp2<THost, TPlan extends SpanAutoPlan<THost>, TFnCtx, S, E, A1, A2> {
  readonly callsitePlan: TPlan;
  fn(ctx: TFnCtx, a1: A1, a2: A2): Result<S, E> | Promise<Result<S, E>>;
}

export function runSpanAuto2<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
  S,
  E,
  A1,
  A2,
>(
  host: THost & SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string,
  op: SpanAutoOp2<THost, TPlan, TFnCtx, S, E, A1, A2>,
  a1: A1,
  a2: A2,
): Result<S, E> | Promise<Result<S, E>> {
  const plan = op.callsitePlan;
  const ctx = host._spanPre(plan.newCtx0(host), line, name, plan);
  const buffer = ctx._spanBuffer;
  host._onSpanStart(buffer);
  let isAsync = false;
  try {
    const result = op.fn(ctx, a1, a2);
    const isSync = result instanceof Ok || result instanceof Err;
    const retryError = isSync ? getRetryableError(result, 1, ctx) : undefined;
    if (!isSync || retryError !== undefined) {
      isAsync = true;
      return runSpanAutoAsync2(host, ctx, buffer, op, result, retryError, a1, a2);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    if (!isAsync) {
      host._onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync2<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
  S,
  E,
  A1,
  A2,
>(
  host: THost,
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp2<THost, TPlan, TFnCtx, S, E, A1, A2>,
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
      result = await op.fn(ctx, a1, a2);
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

export interface SpanAutoOp3<THost, TPlan extends SpanAutoPlan<THost>, TFnCtx, S, E, A1, A2, A3> {
  readonly callsitePlan: TPlan;
  fn(ctx: TFnCtx, a1: A1, a2: A2, a3: A3): Result<S, E> | Promise<Result<S, E>>;
}

export function runSpanAuto3<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
  S,
  E,
  A1,
  A2,
  A3,
>(
  host: THost & SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string,
  op: SpanAutoOp3<THost, TPlan, TFnCtx, S, E, A1, A2, A3>,
  a1: A1,
  a2: A2,
  a3: A3,
): Result<S, E> | Promise<Result<S, E>> {
  const plan = op.callsitePlan;
  const ctx = host._spanPre(plan.newCtx0(host), line, name, plan);
  const buffer = ctx._spanBuffer;
  host._onSpanStart(buffer);
  let isAsync = false;
  try {
    const result = op.fn(ctx, a1, a2, a3);
    const isSync = result instanceof Ok || result instanceof Err;
    const retryError = isSync ? getRetryableError(result, 1, ctx) : undefined;
    if (!isSync || retryError !== undefined) {
      isAsync = true;
      return runSpanAutoAsync3(host, ctx, buffer, op, result, retryError, a1, a2, a3);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    if (!isAsync) {
      host._onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync3<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
  S,
  E,
  A1,
  A2,
  A3,
>(
  host: THost,
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp3<THost, TPlan, TFnCtx, S, E, A1, A2, A3>,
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
      result = await op.fn(ctx, a1, a2, a3);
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

export interface SpanAutoOp4<THost, TPlan extends SpanAutoPlan<THost>, TFnCtx, S, E, A1, A2, A3, A4> {
  readonly callsitePlan: TPlan;
  fn(ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4): Result<S, E> | Promise<Result<S, E>>;
}

export function runSpanAuto4<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
>(
  host: THost & SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string,
  op: SpanAutoOp4<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
): Result<S, E> | Promise<Result<S, E>> {
  const plan = op.callsitePlan;
  const ctx = host._spanPre(plan.newCtx0(host), line, name, plan);
  const buffer = ctx._spanBuffer;
  host._onSpanStart(buffer);
  let isAsync = false;
  try {
    const result = op.fn(ctx, a1, a2, a3, a4);
    const isSync = result instanceof Ok || result instanceof Err;
    const retryError = isSync ? getRetryableError(result, 1, ctx) : undefined;
    if (!isSync || retryError !== undefined) {
      isAsync = true;
      return runSpanAutoAsync4(host, ctx, buffer, op, result, retryError, a1, a2, a3, a4);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    if (!isAsync) {
      host._onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync4<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
>(
  host: THost,
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp4<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4>,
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
      result = await op.fn(ctx, a1, a2, a3, a4);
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

export interface SpanAutoOp5<THost, TPlan extends SpanAutoPlan<THost>, TFnCtx, S, E, A1, A2, A3, A4, A5> {
  readonly callsitePlan: TPlan;
  fn(ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5): Result<S, E> | Promise<Result<S, E>>;
}

export function runSpanAuto5<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
  A5,
>(
  host: THost & SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string,
  op: SpanAutoOp5<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
): Result<S, E> | Promise<Result<S, E>> {
  const plan = op.callsitePlan;
  const ctx = host._spanPre(plan.newCtx0(host), line, name, plan);
  const buffer = ctx._spanBuffer;
  host._onSpanStart(buffer);
  let isAsync = false;
  try {
    const result = op.fn(ctx, a1, a2, a3, a4, a5);
    const isSync = result instanceof Ok || result instanceof Err;
    const retryError = isSync ? getRetryableError(result, 1, ctx) : undefined;
    if (!isSync || retryError !== undefined) {
      isAsync = true;
      return runSpanAutoAsync5(host, ctx, buffer, op, result, retryError, a1, a2, a3, a4, a5);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    if (!isAsync) {
      host._onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync5<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
  A5,
>(
  host: THost,
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp5<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5>,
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
      result = await op.fn(ctx, a1, a2, a3, a4, a5);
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

export interface SpanAutoOp6<THost, TPlan extends SpanAutoPlan<THost>, TFnCtx, S, E, A1, A2, A3, A4, A5, A6> {
  readonly callsitePlan: TPlan;
  fn(ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5, a6: A6): Result<S, E> | Promise<Result<S, E>>;
}

export function runSpanAuto6<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
  A5,
  A6,
>(
  host: THost & SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string,
  op: SpanAutoOp6<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5, A6>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
): Result<S, E> | Promise<Result<S, E>> {
  const plan = op.callsitePlan;
  const ctx = host._spanPre(plan.newCtx0(host), line, name, plan);
  const buffer = ctx._spanBuffer;
  host._onSpanStart(buffer);
  let isAsync = false;
  try {
    const result = op.fn(ctx, a1, a2, a3, a4, a5, a6);
    const isSync = result instanceof Ok || result instanceof Err;
    const retryError = isSync ? getRetryableError(result, 1, ctx) : undefined;
    if (!isSync || retryError !== undefined) {
      isAsync = true;
      return runSpanAutoAsync6(host, ctx, buffer, op, result, retryError, a1, a2, a3, a4, a5, a6);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    if (!isAsync) {
      host._onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync6<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
  S,
  E,
  A1,
  A2,
  A3,
  A4,
  A5,
  A6,
>(
  host: THost,
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp6<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5, A6>,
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
      result = await op.fn(ctx, a1, a2, a3, a4, a5, a6);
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

export interface SpanAutoOp7<THost, TPlan extends SpanAutoPlan<THost>, TFnCtx, S, E, A1, A2, A3, A4, A5, A6, A7> {
  readonly callsitePlan: TPlan;
  fn(ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5, a6: A6, a7: A7): Result<S, E> | Promise<Result<S, E>>;
}

export function runSpanAuto7<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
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
  host: THost & SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string,
  op: SpanAutoOp7<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5, A6, A7>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
  a7: A7,
): Result<S, E> | Promise<Result<S, E>> {
  const plan = op.callsitePlan;
  const ctx = host._spanPre(plan.newCtx0(host), line, name, plan);
  const buffer = ctx._spanBuffer;
  host._onSpanStart(buffer);
  let isAsync = false;
  try {
    const result = op.fn(ctx, a1, a2, a3, a4, a5, a6, a7);
    const isSync = result instanceof Ok || result instanceof Err;
    const retryError = isSync ? getRetryableError(result, 1, ctx) : undefined;
    if (!isSync || retryError !== undefined) {
      isAsync = true;
      return runSpanAutoAsync7(host, ctx, buffer, op, result, retryError, a1, a2, a3, a4, a5, a6, a7);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    if (!isAsync) {
      host._onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync7<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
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
  host: THost,
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp7<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5, A6, A7>,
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
      result = await op.fn(ctx, a1, a2, a3, a4, a5, a6, a7);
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

export interface SpanAutoOp8<THost, TPlan extends SpanAutoPlan<THost>, TFnCtx, S, E, A1, A2, A3, A4, A5, A6, A7, A8> {
  readonly callsitePlan: TPlan;
  fn(ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5, a6: A6, a7: A7, a8: A8): Result<S, E> | Promise<Result<S, E>>;
}

export function runSpanAuto8<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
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
  host: THost & SpanExecutionHost<TPlan, TCtx, TBuf>,
  line: number,
  name: string,
  op: SpanAutoOp8<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5, A6, A7, A8>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
  a7: A7,
  a8: A8,
): Result<S, E> | Promise<Result<S, E>> {
  const plan = op.callsitePlan;
  const ctx = host._spanPre(plan.newCtx0(host), line, name, plan);
  const buffer = ctx._spanBuffer;
  host._onSpanStart(buffer);
  let isAsync = false;
  try {
    const result = op.fn(ctx, a1, a2, a3, a4, a5, a6, a7, a8);
    const isSync = result instanceof Ok || result instanceof Err;
    const retryError = isSync ? getRetryableError(result, 1, ctx) : undefined;
    if (!isSync || retryError !== undefined) {
      isAsync = true;
      return runSpanAutoAsync8(host, ctx, buffer, op, result, retryError, a1, a2, a3, a4, a5, a6, a7, a8);
    }
    writeSpanEndBuffer(buffer, result);
    return result;
  } catch (error) {
    host._spanException(buffer, error);
    throw error;
  } finally {
    if (!isAsync) {
      host._onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync8<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends SpanAutoPlan<THost>,
  THost extends SpanExecutionHost<TPlan, TCtx, TBuf>,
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
  host: THost,
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp8<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5, A6, A7, A8>,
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
      result = await op.fn(ctx, a1, a2, a3, a4, a5, a6, a7, a8);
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
