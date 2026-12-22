/**
 * Arity-specialized sync-first spanAuto0..spanAuto8 execution helpers.
 */

import type { Op } from '../op.js';
import type { OpContext } from '../opContext/types.js';
import type { CallsitePlan } from '../physicalLayoutPlan.js';
import { Err, Ok, type Result } from '../result.js';
import type { SpanContextInstance } from '../spanContext.js';
import type { SpanBuffer } from '../types.js';
import { type RetryTrigger, writeRetryEntry, writeSpanEndBuffer } from './lifecycle.js';
import { calculateDelay, getRetryableError, sleep } from './retry.js';

export interface SpanExecutionHost<Ctx extends OpContext> {
  _spanPre(
    childCtx: object,
    line: number,
    name: string | number,
    callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
  ): SpanContextInstance<Ctx>;
  _spanException(childBuffer: SpanBuffer<Ctx['logSchema']>, error: unknown): void;
}

export function runSpanAuto0<Ctx extends OpContext, S, E>(
  host: SpanExecutionHost<Ctx>,
  line: number,
  name: string,
  op: Op<Ctx, [], S, E>,
): Result<S, E> | Promise<Result<S, E>> {
  const plan = op.callsitePlan;
  const ctx = host._spanPre(plan.newCtx0(host), line, name, plan);
  const buffer = ctx._spanBuffer;
  const tracer = buffer._traceRoot.tracer;
  tracer.onSpanStart(buffer);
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
      tracer.onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync0<Ctx extends OpContext, S, E>(
  host: SpanExecutionHost<Ctx>,
  ctx: SpanContextInstance<Ctx>,
  buffer: SpanBuffer<Ctx['logSchema']>,
  op: Op<Ctx, [], S, E>,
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
    buffer._traceRoot.tracer.onSpanEnd(buffer);
  }
}

export function runSpanAuto1<Ctx extends OpContext, S, E, A1>(
  host: SpanExecutionHost<Ctx>,
  line: number,
  name: string,
  op: Op<Ctx, [A1], S, E>,
  a1: A1,
): Result<S, E> | Promise<Result<S, E>> {
  const plan = op.callsitePlan;
  const ctx = host._spanPre(plan.newCtx0(host), line, name, plan);
  const buffer = ctx._spanBuffer;
  const tracer = buffer._traceRoot.tracer;
  tracer.onSpanStart(buffer);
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
      tracer.onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync1<Ctx extends OpContext, S, E, A1>(
  host: SpanExecutionHost<Ctx>,
  ctx: SpanContextInstance<Ctx>,
  buffer: SpanBuffer<Ctx['logSchema']>,
  op: Op<Ctx, [A1], S, E>,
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
    buffer._traceRoot.tracer.onSpanEnd(buffer);
  }
}

export function runSpanAuto2<Ctx extends OpContext, S, E, A1, A2>(
  host: SpanExecutionHost<Ctx>,
  line: number,
  name: string,
  op: Op<Ctx, [A1, A2], S, E>,
  a1: A1,
  a2: A2,
): Result<S, E> | Promise<Result<S, E>> {
  const plan = op.callsitePlan;
  const ctx = host._spanPre(plan.newCtx0(host), line, name, plan);
  const buffer = ctx._spanBuffer;
  const tracer = buffer._traceRoot.tracer;
  tracer.onSpanStart(buffer);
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
      tracer.onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync2<Ctx extends OpContext, S, E, A1, A2>(
  host: SpanExecutionHost<Ctx>,
  ctx: SpanContextInstance<Ctx>,
  buffer: SpanBuffer<Ctx['logSchema']>,
  op: Op<Ctx, [A1, A2], S, E>,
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
    buffer._traceRoot.tracer.onSpanEnd(buffer);
  }
}

export function runSpanAuto3<Ctx extends OpContext, S, E, A1, A2, A3>(
  host: SpanExecutionHost<Ctx>,
  line: number,
  name: string,
  op: Op<Ctx, [A1, A2, A3], S, E>,
  a1: A1,
  a2: A2,
  a3: A3,
): Result<S, E> | Promise<Result<S, E>> {
  const plan = op.callsitePlan;
  const ctx = host._spanPre(plan.newCtx0(host), line, name, plan);
  const buffer = ctx._spanBuffer;
  const tracer = buffer._traceRoot.tracer;
  tracer.onSpanStart(buffer);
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
      tracer.onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync3<Ctx extends OpContext, S, E, A1, A2, A3>(
  host: SpanExecutionHost<Ctx>,
  ctx: SpanContextInstance<Ctx>,
  buffer: SpanBuffer<Ctx['logSchema']>,
  op: Op<Ctx, [A1, A2, A3], S, E>,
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
    buffer._traceRoot.tracer.onSpanEnd(buffer);
  }
}

export function runSpanAuto4<Ctx extends OpContext, S, E, A1, A2, A3, A4>(
  host: SpanExecutionHost<Ctx>,
  line: number,
  name: string,
  op: Op<Ctx, [A1, A2, A3, A4], S, E>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
): Result<S, E> | Promise<Result<S, E>> {
  const plan = op.callsitePlan;
  const ctx = host._spanPre(plan.newCtx0(host), line, name, plan);
  const buffer = ctx._spanBuffer;
  const tracer = buffer._traceRoot.tracer;
  tracer.onSpanStart(buffer);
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
      tracer.onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync4<Ctx extends OpContext, S, E, A1, A2, A3, A4>(
  host: SpanExecutionHost<Ctx>,
  ctx: SpanContextInstance<Ctx>,
  buffer: SpanBuffer<Ctx['logSchema']>,
  op: Op<Ctx, [A1, A2, A3, A4], S, E>,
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
    buffer._traceRoot.tracer.onSpanEnd(buffer);
  }
}

export function runSpanAuto5<Ctx extends OpContext, S, E, A1, A2, A3, A4, A5>(
  host: SpanExecutionHost<Ctx>,
  line: number,
  name: string,
  op: Op<Ctx, [A1, A2, A3, A4, A5], S, E>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
): Result<S, E> | Promise<Result<S, E>> {
  const plan = op.callsitePlan;
  const ctx = host._spanPre(plan.newCtx0(host), line, name, plan);
  const buffer = ctx._spanBuffer;
  const tracer = buffer._traceRoot.tracer;
  tracer.onSpanStart(buffer);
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
      tracer.onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync5<Ctx extends OpContext, S, E, A1, A2, A3, A4, A5>(
  host: SpanExecutionHost<Ctx>,
  ctx: SpanContextInstance<Ctx>,
  buffer: SpanBuffer<Ctx['logSchema']>,
  op: Op<Ctx, [A1, A2, A3, A4, A5], S, E>,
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
    buffer._traceRoot.tracer.onSpanEnd(buffer);
  }
}

export function runSpanAuto6<Ctx extends OpContext, S, E, A1, A2, A3, A4, A5, A6>(
  host: SpanExecutionHost<Ctx>,
  line: number,
  name: string,
  op: Op<Ctx, [A1, A2, A3, A4, A5, A6], S, E>,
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
  const tracer = buffer._traceRoot.tracer;
  tracer.onSpanStart(buffer);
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
      tracer.onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync6<Ctx extends OpContext, S, E, A1, A2, A3, A4, A5, A6>(
  host: SpanExecutionHost<Ctx>,
  ctx: SpanContextInstance<Ctx>,
  buffer: SpanBuffer<Ctx['logSchema']>,
  op: Op<Ctx, [A1, A2, A3, A4, A5, A6], S, E>,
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
    buffer._traceRoot.tracer.onSpanEnd(buffer);
  }
}

export function runSpanAuto7<Ctx extends OpContext, S, E, A1, A2, A3, A4, A5, A6, A7>(
  host: SpanExecutionHost<Ctx>,
  line: number,
  name: string,
  op: Op<Ctx, [A1, A2, A3, A4, A5, A6, A7], S, E>,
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
  const tracer = buffer._traceRoot.tracer;
  tracer.onSpanStart(buffer);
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
      tracer.onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync7<Ctx extends OpContext, S, E, A1, A2, A3, A4, A5, A6, A7>(
  host: SpanExecutionHost<Ctx>,
  ctx: SpanContextInstance<Ctx>,
  buffer: SpanBuffer<Ctx['logSchema']>,
  op: Op<Ctx, [A1, A2, A3, A4, A5, A6, A7], S, E>,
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
    buffer._traceRoot.tracer.onSpanEnd(buffer);
  }
}

export function runSpanAuto8<Ctx extends OpContext, S, E, A1, A2, A3, A4, A5, A6, A7, A8>(
  host: SpanExecutionHost<Ctx>,
  line: number,
  name: string,
  op: Op<Ctx, [A1, A2, A3, A4, A5, A6, A7, A8], S, E>,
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
  const tracer = buffer._traceRoot.tracer;
  tracer.onSpanStart(buffer);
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
      tracer.onSpanEnd(buffer);
    }
  }
}

async function runSpanAutoAsync8<Ctx extends OpContext, S, E, A1, A2, A3, A4, A5, A6, A7, A8>(
  host: SpanExecutionHost<Ctx>,
  ctx: SpanContextInstance<Ctx>,
  buffer: SpanBuffer<Ctx['logSchema']>,
  op: Op<Ctx, [A1, A2, A3, A4, A5, A6, A7, A8], S, E>,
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
    buffer._traceRoot.tracer.onSpanEnd(buffer);
  }
}
