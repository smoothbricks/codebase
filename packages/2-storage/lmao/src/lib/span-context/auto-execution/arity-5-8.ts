/**
 * Arity-specialized sync-first `runSpanAuto` execution helpers with zero
 * synchronous lexical-environment capture, zero `finally` unwind on the hot path,
 * and single-Promise `.then` async completion.
 */

import { Err, Ok, type Result } from '../../result.js';
import type { RetryTrigger } from '../lifecycle.js';
import {
  classifySyncErrOrWriteEnd,
  completeResolvedPromiseResult,
  completeSyncOk,
  handleSpanThrow,
  runSpanRetryLoop,
  type SpanAutoPlan,
  type SpanExecBuffer,
  type SpanExecContext,
  type SpanExecutionHost,
} from './types-and-completion.js';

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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = op.fn(ctx, a1, a2, a3, a4, a5);
    if (raw instanceof Ok) {
      completeSyncOk(ctx, buffer, raw);
      syncDone = raw;
    } else if (raw instanceof Err) {
      retryError = classifySyncErrOrWriteEnd(ctx, buffer, raw);
      if (retryError === undefined) {
        syncDone = raw;
      }
    }
  } catch (error) {
    handleSpanThrow(host, buffer, error);
  }
  if (syncDone !== undefined) {
    host._onSpanEnd(buffer);
    return syncDone;
  }
  if (retryError !== undefined) {
    return startSpanAutoRetry5(host, ctx, buffer, op, retryError, a1, a2, a3, a4, a5);
  }
  return attachSpanAutoPromise5(host, ctx, buffer, op, raw, a1, a2, a3, a4, a5);
}

function startSpanAutoRetry5<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp5<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5>,
  retryError: RetryTrigger,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => op.fn(ctx, a1, a2, a3, a4, a5));
}

function attachSpanAutoPromise5<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp5<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5>,
  raw: Result<S, E> | PromiseLike<Result<S, E>>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
): Promise<Result<S, E>> {
  const pending = raw instanceof Promise ? raw : Promise.resolve(raw);
  return pending.then(
    (resolved) => {
      const retryError = completeResolvedPromiseResult(host, ctx, buffer, resolved);
      if (retryError !== undefined) {
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => op.fn(ctx, a1, a2, a3, a4, a5));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = op.fn(ctx, a1, a2, a3, a4, a5, a6);
    if (raw instanceof Ok) {
      completeSyncOk(ctx, buffer, raw);
      syncDone = raw;
    } else if (raw instanceof Err) {
      retryError = classifySyncErrOrWriteEnd(ctx, buffer, raw);
      if (retryError === undefined) {
        syncDone = raw;
      }
    }
  } catch (error) {
    handleSpanThrow(host, buffer, error);
  }
  if (syncDone !== undefined) {
    host._onSpanEnd(buffer);
    return syncDone;
  }
  if (retryError !== undefined) {
    return startSpanAutoRetry6(host, ctx, buffer, op, retryError, a1, a2, a3, a4, a5, a6);
  }
  return attachSpanAutoPromise6(host, ctx, buffer, op, raw, a1, a2, a3, a4, a5, a6);
}

function startSpanAutoRetry6<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp6<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5, A6>,
  retryError: RetryTrigger,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => op.fn(ctx, a1, a2, a3, a4, a5, a6));
}

function attachSpanAutoPromise6<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp6<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5, A6>,
  raw: Result<S, E> | PromiseLike<Result<S, E>>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
): Promise<Result<S, E>> {
  const pending = raw instanceof Promise ? raw : Promise.resolve(raw);
  return pending.then(
    (resolved) => {
      const retryError = completeResolvedPromiseResult(host, ctx, buffer, resolved);
      if (retryError !== undefined) {
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => op.fn(ctx, a1, a2, a3, a4, a5, a6));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = op.fn(ctx, a1, a2, a3, a4, a5, a6, a7);
    if (raw instanceof Ok) {
      completeSyncOk(ctx, buffer, raw);
      syncDone = raw;
    } else if (raw instanceof Err) {
      retryError = classifySyncErrOrWriteEnd(ctx, buffer, raw);
      if (retryError === undefined) {
        syncDone = raw;
      }
    }
  } catch (error) {
    handleSpanThrow(host, buffer, error);
  }
  if (syncDone !== undefined) {
    host._onSpanEnd(buffer);
    return syncDone;
  }
  if (retryError !== undefined) {
    return startSpanAutoRetry7(host, ctx, buffer, op, retryError, a1, a2, a3, a4, a5, a6, a7);
  }
  return attachSpanAutoPromise7(host, ctx, buffer, op, raw, a1, a2, a3, a4, a5, a6, a7);
}

function startSpanAutoRetry7<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp7<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5, A6, A7>,
  retryError: RetryTrigger,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
  a7: A7,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => op.fn(ctx, a1, a2, a3, a4, a5, a6, a7));
}

function attachSpanAutoPromise7<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp7<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5, A6, A7>,
  raw: Result<S, E> | PromiseLike<Result<S, E>>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
  a7: A7,
): Promise<Result<S, E>> {
  const pending = raw instanceof Promise ? raw : Promise.resolve(raw);
  return pending.then(
    (resolved) => {
      const retryError = completeResolvedPromiseResult(host, ctx, buffer, resolved);
      if (retryError !== undefined) {
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => op.fn(ctx, a1, a2, a3, a4, a5, a6, a7));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = op.fn(ctx, a1, a2, a3, a4, a5, a6, a7, a8);
    if (raw instanceof Ok) {
      completeSyncOk(ctx, buffer, raw);
      syncDone = raw;
    } else if (raw instanceof Err) {
      retryError = classifySyncErrOrWriteEnd(ctx, buffer, raw);
      if (retryError === undefined) {
        syncDone = raw;
      }
    }
  } catch (error) {
    handleSpanThrow(host, buffer, error);
  }
  if (syncDone !== undefined) {
    host._onSpanEnd(buffer);
    return syncDone;
  }
  if (retryError !== undefined) {
    return startSpanAutoRetry8(host, ctx, buffer, op, retryError, a1, a2, a3, a4, a5, a6, a7, a8);
  }
  return attachSpanAutoPromise8(host, ctx, buffer, op, raw, a1, a2, a3, a4, a5, a6, a7, a8);
}

function startSpanAutoRetry8<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp8<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5, A6, A7, A8>,
  retryError: RetryTrigger,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
  a7: A7,
  a8: A8,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => op.fn(ctx, a1, a2, a3, a4, a5, a6, a7, a8));
}

function attachSpanAutoPromise8<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp8<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5, A6, A7, A8>,
  raw: Result<S, E> | PromiseLike<Result<S, E>>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
  a7: A7,
  a8: A8,
): Promise<Result<S, E>> {
  const pending = raw instanceof Promise ? raw : Promise.resolve(raw);
  return pending.then(
    (resolved) => {
      const retryError = completeResolvedPromiseResult(host, ctx, buffer, resolved);
      if (retryError !== undefined) {
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => op.fn(ctx, a1, a2, a3, a4, a5, a6, a7, a8));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
}
