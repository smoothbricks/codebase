/**
 * Monomorphic sync-first Promise-returning `runSpan5..runSpan8` execution helpers
 * with zero synchronous lexical-environment capture, zero `finally` unwind on the
 * hot path, and single-Promise `.then` async completion.
 */

import { Err, Ok, type Result } from '../../result.js';
import {
  classifySyncErrOrWriteEnd,
  completeResolvedPromiseResult,
  completeSyncOk,
  handleSpanThrow,
  rejectSpanThrow,
  runSpanRetryLoop,
  type SpanExecBuffer,
  type SpanExecContext,
  type SpanExecutionHost,
} from '../auto-execution/types-and-completion.js';
import type { RetryTrigger } from '../lifecycle.js';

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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = fn(ctx, a1, a2, a3, a4, a5);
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
    return rejectSpanThrow(host, buffer, error);
  }
  if (syncDone !== undefined) {
    try {
      host._onSpanEnd(buffer);
    } catch (hookError) {
      return Promise.reject(hookError);
    }
    return Promise.resolve(syncDone);
  }
  if (retryError !== undefined) {
    return startSpanRetry5(host, ctx, buffer, fn, retryError, a1, a2, a3, a4, a5);
  }
  return attachSpanPromise5(host, ctx, buffer, fn, raw, a1, a2, a3, a4, a5);
}

function startSpanRetry5<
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
  retryError: RetryTrigger,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => fn(ctx, a1, a2, a3, a4, a5));
}

function attachSpanPromise5<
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
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => fn(ctx, a1, a2, a3, a4, a5));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = fn(ctx, a1, a2, a3, a4, a5, a6);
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
    return rejectSpanThrow(host, buffer, error);
  }
  if (syncDone !== undefined) {
    try {
      host._onSpanEnd(buffer);
    } catch (hookError) {
      return Promise.reject(hookError);
    }
    return Promise.resolve(syncDone);
  }
  if (retryError !== undefined) {
    return startSpanRetry6(host, ctx, buffer, fn, retryError, a1, a2, a3, a4, a5, a6);
  }
  return attachSpanPromise6(host, ctx, buffer, fn, raw, a1, a2, a3, a4, a5, a6);
}

function startSpanRetry6<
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
  retryError: RetryTrigger,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => fn(ctx, a1, a2, a3, a4, a5, a6));
}

function attachSpanPromise6<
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
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => fn(ctx, a1, a2, a3, a4, a5, a6));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = fn(ctx, a1, a2, a3, a4, a5, a6, a7);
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
    return rejectSpanThrow(host, buffer, error);
  }
  if (syncDone !== undefined) {
    try {
      host._onSpanEnd(buffer);
    } catch (hookError) {
      return Promise.reject(hookError);
    }
    return Promise.resolve(syncDone);
  }
  if (retryError !== undefined) {
    return startSpanRetry7(host, ctx, buffer, fn, retryError, a1, a2, a3, a4, a5, a6, a7);
  }
  return attachSpanPromise7(host, ctx, buffer, fn, raw, a1, a2, a3, a4, a5, a6, a7);
}

function startSpanRetry7<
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
  retryError: RetryTrigger,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
  a5: A5,
  a6: A6,
  a7: A7,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => fn(ctx, a1, a2, a3, a4, a5, a6, a7));
}

function attachSpanPromise7<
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
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => fn(ctx, a1, a2, a3, a4, a5, a6, a7));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = fn(ctx, a1, a2, a3, a4, a5, a6, a7, a8);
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
    return rejectSpanThrow(host, buffer, error);
  }
  if (syncDone !== undefined) {
    try {
      host._onSpanEnd(buffer);
    } catch (hookError) {
      return Promise.reject(hookError);
    }
    return Promise.resolve(syncDone);
  }
  if (retryError !== undefined) {
    return startSpanRetry8(host, ctx, buffer, fn, retryError, a1, a2, a3, a4, a5, a6, a7, a8);
  }
  return attachSpanPromise8(host, ctx, buffer, fn, raw, a1, a2, a3, a4, a5, a6, a7, a8);
}

function startSpanRetry8<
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
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => fn(ctx, a1, a2, a3, a4, a5, a6, a7, a8));
}

function attachSpanPromise8<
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
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => fn(ctx, a1, a2, a3, a4, a5, a6, a7, a8));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
}
