/**
 * Monomorphic `runSpanSync0` and sync-first Promise-returning `runSpan0..runSpan4`
 * execution helpers with zero synchronous lexical-environment capture, zero `finally`
 * unwind on the hot path, and single-Promise `.then` async completion.
 */

import { Err, Ok, type Result, SPAN_COMPLETION_OWNER_ERROR } from '../../result.js';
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
  writeSyncErr,
} from '../auto-execution/types-and-completion.js';
import type { RetryTrigger, SpanEndTargetBuffer } from '../lifecycle.js';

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
  let completed: Result<S, E>;
  try {
    const result = fn(ctx);
    if (result instanceof Ok) {
      completeSyncOk(ctx, buffer, result);
      completed = result;
    } else if (result instanceof Err) {
      writeSyncErr(ctx, buffer, result);
      completed = result;
    } else {
      throw new TypeError(SPAN_COMPLETION_OWNER_ERROR);
    }
  } catch (error) {
    handleSpanThrow(host, buffer, error);
  }
  host._onSpanEnd(buffer);
  return completed;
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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = fn(ctx);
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
    return startSpanRetry0(host, ctx, buffer, fn, retryError);
  }
  return attachSpanPromise0(host, ctx, buffer, fn, raw);
}

function startSpanRetry0<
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
  retryError: RetryTrigger,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => fn(ctx));
}

function attachSpanPromise0<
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
  raw: Result<S, E> | PromiseLike<Result<S, E>>,
): Promise<Result<S, E>> {
  const pending = raw instanceof Promise ? raw : Promise.resolve(raw);
  return pending.then(
    (resolved) => {
      const retryError = completeResolvedPromiseResult(host, ctx, buffer, resolved);
      if (retryError !== undefined) {
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => fn(ctx));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = fn(ctx, a1);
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
    return startSpanRetry1(host, ctx, buffer, fn, retryError, a1);
  }
  return attachSpanPromise1(host, ctx, buffer, fn, raw, a1);
}

function startSpanRetry1<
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
  retryError: RetryTrigger,
  a1: A1,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => fn(ctx, a1));
}

function attachSpanPromise1<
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
  raw: Result<S, E> | PromiseLike<Result<S, E>>,
  a1: A1,
): Promise<Result<S, E>> {
  const pending = raw instanceof Promise ? raw : Promise.resolve(raw);
  return pending.then(
    (resolved) => {
      const retryError = completeResolvedPromiseResult(host, ctx, buffer, resolved);
      if (retryError !== undefined) {
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => fn(ctx, a1));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = fn(ctx, a1, a2);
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
    return startSpanRetry2(host, ctx, buffer, fn, retryError, a1, a2);
  }
  return attachSpanPromise2(host, ctx, buffer, fn, raw, a1, a2);
}

function startSpanRetry2<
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
  retryError: RetryTrigger,
  a1: A1,
  a2: A2,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => fn(ctx, a1, a2));
}

function attachSpanPromise2<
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
  raw: Result<S, E> | PromiseLike<Result<S, E>>,
  a1: A1,
  a2: A2,
): Promise<Result<S, E>> {
  const pending = raw instanceof Promise ? raw : Promise.resolve(raw);
  return pending.then(
    (resolved) => {
      const retryError = completeResolvedPromiseResult(host, ctx, buffer, resolved);
      if (retryError !== undefined) {
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => fn(ctx, a1, a2));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = fn(ctx, a1, a2, a3);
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
    return startSpanRetry3(host, ctx, buffer, fn, retryError, a1, a2, a3);
  }
  return attachSpanPromise3(host, ctx, buffer, fn, raw, a1, a2, a3);
}

function startSpanRetry3<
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
  retryError: RetryTrigger,
  a1: A1,
  a2: A2,
  a3: A3,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => fn(ctx, a1, a2, a3));
}

function attachSpanPromise3<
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
  raw: Result<S, E> | PromiseLike<Result<S, E>>,
  a1: A1,
  a2: A2,
  a3: A3,
): Promise<Result<S, E>> {
  const pending = raw instanceof Promise ? raw : Promise.resolve(raw);
  return pending.then(
    (resolved) => {
      const retryError = completeResolvedPromiseResult(host, ctx, buffer, resolved);
      if (retryError !== undefined) {
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => fn(ctx, a1, a2, a3));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = fn(ctx, a1, a2, a3, a4);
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
    return startSpanRetry4(host, ctx, buffer, fn, retryError, a1, a2, a3, a4);
  }
  return attachSpanPromise4(host, ctx, buffer, fn, raw, a1, a2, a3, a4);
}

function startSpanRetry4<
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
  retryError: RetryTrigger,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => fn(ctx, a1, a2, a3, a4));
}

function attachSpanPromise4<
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
  raw: Result<S, E> | PromiseLike<Result<S, E>>,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
): Promise<Result<S, E>> {
  const pending = raw instanceof Promise ? raw : Promise.resolve(raw);
  return pending.then(
    (resolved) => {
      const retryError = completeResolvedPromiseResult(host, ctx, buffer, resolved);
      if (retryError !== undefined) {
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => fn(ctx, a1, a2, a3, a4));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
}
