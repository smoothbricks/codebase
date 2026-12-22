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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = op.fn(ctx);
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
    return startSpanAutoRetry0(host, ctx, buffer, op, retryError);
  }
  return attachSpanAutoPromise0(host, ctx, buffer, op, raw);
}

function startSpanAutoRetry0<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp0<THost, TPlan, TFnCtx, S, E>,
  retryError: RetryTrigger,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => op.fn(ctx));
}

function attachSpanAutoPromise0<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp0<THost, TPlan, TFnCtx, S, E>,
  raw: Result<S, E> | PromiseLike<Result<S, E>>,
): Promise<Result<S, E>> {
  const pending = raw instanceof Promise ? raw : Promise.resolve(raw);
  return pending.then(
    (resolved) => {
      const retryError = completeResolvedPromiseResult(host, ctx, buffer, resolved);
      if (retryError !== undefined) {
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => op.fn(ctx));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = op.fn(ctx, a1);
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
    return startSpanAutoRetry1(host, ctx, buffer, op, retryError, a1);
  }
  return attachSpanAutoPromise1(host, ctx, buffer, op, raw, a1);
}

function startSpanAutoRetry1<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp1<THost, TPlan, TFnCtx, S, E, A1>,
  retryError: RetryTrigger,
  a1: A1,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => op.fn(ctx, a1));
}

function attachSpanAutoPromise1<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp1<THost, TPlan, TFnCtx, S, E, A1>,
  raw: Result<S, E> | PromiseLike<Result<S, E>>,
  a1: A1,
): Promise<Result<S, E>> {
  const pending = raw instanceof Promise ? raw : Promise.resolve(raw);
  return pending.then(
    (resolved) => {
      const retryError = completeResolvedPromiseResult(host, ctx, buffer, resolved);
      if (retryError !== undefined) {
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => op.fn(ctx, a1));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = op.fn(ctx, a1, a2);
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
    return startSpanAutoRetry2(host, ctx, buffer, op, retryError, a1, a2);
  }
  return attachSpanAutoPromise2(host, ctx, buffer, op, raw, a1, a2);
}

function startSpanAutoRetry2<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp2<THost, TPlan, TFnCtx, S, E, A1, A2>,
  retryError: RetryTrigger,
  a1: A1,
  a2: A2,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => op.fn(ctx, a1, a2));
}

function attachSpanAutoPromise2<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp2<THost, TPlan, TFnCtx, S, E, A1, A2>,
  raw: Result<S, E> | PromiseLike<Result<S, E>>,
  a1: A1,
  a2: A2,
): Promise<Result<S, E>> {
  const pending = raw instanceof Promise ? raw : Promise.resolve(raw);
  return pending.then(
    (resolved) => {
      const retryError = completeResolvedPromiseResult(host, ctx, buffer, resolved);
      if (retryError !== undefined) {
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => op.fn(ctx, a1, a2));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = op.fn(ctx, a1, a2, a3);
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
    return startSpanAutoRetry3(host, ctx, buffer, op, retryError, a1, a2, a3);
  }
  return attachSpanAutoPromise3(host, ctx, buffer, op, raw, a1, a2, a3);
}

function startSpanAutoRetry3<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp3<THost, TPlan, TFnCtx, S, E, A1, A2, A3>,
  retryError: RetryTrigger,
  a1: A1,
  a2: A2,
  a3: A3,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => op.fn(ctx, a1, a2, a3));
}

function attachSpanAutoPromise3<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp3<THost, TPlan, TFnCtx, S, E, A1, A2, A3>,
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
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => op.fn(ctx, a1, a2, a3));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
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
  let raw: Result<S, E> | Promise<Result<S, E>>;
  let syncDone: Result<S, E> | undefined;
  let retryError: RetryTrigger | undefined;
  try {
    raw = op.fn(ctx, a1, a2, a3, a4);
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
    return startSpanAutoRetry4(host, ctx, buffer, op, retryError, a1, a2, a3, a4);
  }
  return attachSpanAutoPromise4(host, ctx, buffer, op, raw, a1, a2, a3, a4);
}

function startSpanAutoRetry4<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp4<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4>,
  retryError: RetryTrigger,
  a1: A1,
  a2: A2,
  a3: A3,
  a4: A4,
): Promise<Result<S, E>> {
  return runSpanRetryLoop(host, ctx, buffer, retryError, true, () => op.fn(ctx, a1, a2, a3, a4));
}

function attachSpanAutoPromise4<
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
  ctx: TCtx,
  buffer: TBuf,
  op: SpanAutoOp4<THost, TPlan, TFnCtx, S, E, A1, A2, A3, A4>,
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
        return runSpanRetryLoop(host, ctx, buffer, retryError, false, () => op.fn(ctx, a1, a2, a3, a4));
      }
      return resolved;
    },
    <TErr>(error: TErr): never => handleSpanThrow(host, buffer, error),
  );
}
