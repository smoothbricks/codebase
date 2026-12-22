/**
 * Closed-generic sync-first and single-Promise async root Op / Result execution helpers.
 *
 * Eliminates:
 * - `Reflect.get(result, 'then')` C++ builtin crossings on every sync `Ok`/`Err` return
 * - `.then(...).finally(...)` 3-Promise / 2-microtask chains on async traces
 * - Rest-array `...opArgs` and wrapper closure `(c) => op.fn(c, ...opArgs)` allocations on 0..3-arg `Op` traces
 *
 * @module tracer/op-execution
 */

import { Err, Ok, type Result, SPAN_COMPLETION_OWNER_ERROR } from '../result.js';
import { ENTRY_TYPE_SPAN_OK } from '../schema/systemSchema.js';
import { type SpanEndTargetBuffer, writeSpanEndBuffer } from '../span-context/lifecycle.js';

export interface RootExecContext<TBuf> {
  readonly _spanBuffer: TBuf;
  _spanException<TErr>(buffer: TBuf, error: TErr): void;
}

export interface RootTraceExecHost<TBuf> {
  onTraceStart(rootBuffer: TBuf): void;
  onTraceEnd(rootBuffer: TBuf): void;
}

export function isThenableValue<V>(value: V): boolean {
  if (value instanceof Promise) return true;
  if (value === null || value === undefined || (typeof value !== 'object' && typeof value !== 'function')) {
    return false;
  }
  return 'then' in value && typeof Reflect.get(value, 'then') === 'function';
}

function handleRootThrow<TBuf extends SpanEndTargetBuffer, TCtx extends RootExecContext<TBuf>, TErr>(
  host: RootTraceExecHost<TBuf>,
  ctx: TCtx,
  buffer: TBuf,
  error: TErr,
): never {
  try {
    ctx._spanException(buffer, error);
  } finally {
    host.onTraceEnd(buffer);
  }
  throw error;
}

function finishResultAsync<TBuf extends SpanEndTargetBuffer, TCtx extends RootExecContext<TBuf>, S, E>(
  host: RootTraceExecHost<TBuf>,
  ctx: TCtx,
  buffer: TBuf,
  promiseResult: Promise<Result<S, E>>,
): Promise<Result<S, E>> {
  return promiseResult.then(
    (resolved) => {
      try {
        if (resolved instanceof Ok) {
          resolved._assertOwner(ctx);
          buffer._appenders.writeSpanEnd(buffer, ENTRY_TYPE_SPAN_OK);
        } else if (resolved instanceof Err) {
          resolved._assertOwner(ctx);
          writeSpanEndBuffer(buffer, resolved);
        } else {
          throw new TypeError(SPAN_COMPLETION_OWNER_ERROR);
        }
      } catch (error) {
        handleRootThrow(host, ctx, buffer, error);
      }
      host.onTraceEnd(buffer);
      return resolved;
    },
    <TErr>(error: TErr): never => handleRootThrow(host, ctx, buffer, error),
  );
}

function completeRootResult<TBuf extends SpanEndTargetBuffer, TCtx extends RootExecContext<TBuf>, S, E>(
  host: RootTraceExecHost<TBuf>,
  ctx: TCtx,
  buffer: TBuf,
  result: Result<S, E> | Promise<Result<S, E>>,
): Result<S, E> | Promise<Result<S, E>> {
  if (result instanceof Ok) {
    try {
      result._assertOwner(ctx);
      buffer._appenders.writeSpanEnd(buffer, ENTRY_TYPE_SPAN_OK);
    } catch (error) {
      handleRootThrow(host, ctx, buffer, error);
    }
    host.onTraceEnd(buffer);
    return result;
  }
  if (result instanceof Err) {
    try {
      result._assertOwner(ctx);
      writeSpanEndBuffer(buffer, result);
    } catch (error) {
      handleRootThrow(host, ctx, buffer, error);
    }
    host.onTraceEnd(buffer);
    return result;
  }

  if (result instanceof Promise) {
    return finishResultAsync(host, ctx, buffer, result);
  }

  if (isThenableValue(result)) {
    return finishResultAsync(host, ctx, buffer, Promise.resolve(result));
  }

  try {
    throw new TypeError(SPAN_COMPLETION_OWNER_ERROR);
  } catch (error) {
    ctx._spanException(buffer, error);
    throw error;
  } finally {
    host.onTraceEnd(buffer);
  }
}

export function executeRootResult<TBuf extends SpanEndTargetBuffer, TCtx extends RootExecContext<TBuf>, S, E>(
  host: RootTraceExecHost<TBuf>,
  ctx: TCtx,
  fn: (ctx: TCtx) => Result<S, E> | Promise<Result<S, E>>,
): Result<S, E> | Promise<Result<S, E>> {
  const buffer = ctx._spanBuffer;
  host.onTraceStart(buffer);
  let result: Result<S, E> | Promise<Result<S, E>>;
  try {
    result = fn(ctx);
  } catch (error) {
    try {
      ctx._spanException(buffer, error);
    } finally {
      host.onTraceEnd(buffer);
    }
    throw error;
  }
  return completeRootResult(host, ctx, buffer, result);
}

export function executeRootOp0<
  TBuf extends SpanEndTargetBuffer,
  TFnCtx,
  TCtx extends TFnCtx & RootExecContext<TBuf>,
  S,
  E,
>(
  host: RootTraceExecHost<TBuf>,
  ctx: TCtx,
  fn: (ctx: TFnCtx) => Result<S, E> | Promise<Result<S, E>>,
): Result<S, E> | Promise<Result<S, E>> {
  const buffer = ctx._spanBuffer;
  host.onTraceStart(buffer);
  let result: Result<S, E> | Promise<Result<S, E>>;
  try {
    result = fn(ctx);
  } catch (error) {
    try {
      ctx._spanException(buffer, error);
    } finally {
      host.onTraceEnd(buffer);
    }
    throw error;
  }
  return completeRootResult(host, ctx, buffer, result);
}

export function executeRootOp1<
  TBuf extends SpanEndTargetBuffer,
  TFnCtx,
  TCtx extends TFnCtx & RootExecContext<TBuf>,
  A0,
  S,
  E,
>(
  host: RootTraceExecHost<TBuf>,
  ctx: TCtx,
  fn: (ctx: TFnCtx, a0: A0) => Result<S, E> | Promise<Result<S, E>>,
  a0: A0,
): Result<S, E> | Promise<Result<S, E>> {
  const buffer = ctx._spanBuffer;
  host.onTraceStart(buffer);
  let result: Result<S, E> | Promise<Result<S, E>>;
  try {
    result = fn(ctx, a0);
  } catch (error) {
    try {
      ctx._spanException(buffer, error);
    } finally {
      host.onTraceEnd(buffer);
    }
    throw error;
  }
  return completeRootResult(host, ctx, buffer, result);
}

export function executeRootOp2<
  TBuf extends SpanEndTargetBuffer,
  TFnCtx,
  TCtx extends TFnCtx & RootExecContext<TBuf>,
  A0,
  A1,
  S,
  E,
>(
  host: RootTraceExecHost<TBuf>,
  ctx: TCtx,
  fn: (ctx: TFnCtx, a0: A0, a1: A1) => Result<S, E> | Promise<Result<S, E>>,
  a0: A0,
  a1: A1,
): Result<S, E> | Promise<Result<S, E>> {
  const buffer = ctx._spanBuffer;
  host.onTraceStart(buffer);
  let result: Result<S, E> | Promise<Result<S, E>>;
  try {
    result = fn(ctx, a0, a1);
  } catch (error) {
    try {
      ctx._spanException(buffer, error);
    } finally {
      host.onTraceEnd(buffer);
    }
    throw error;
  }
  return completeRootResult(host, ctx, buffer, result);
}

export function executeRootOp3<
  TBuf extends SpanEndTargetBuffer,
  TFnCtx,
  TCtx extends TFnCtx & RootExecContext<TBuf>,
  A0,
  A1,
  A2,
  S,
  E,
>(
  host: RootTraceExecHost<TBuf>,
  ctx: TCtx,
  fn: (ctx: TFnCtx, a0: A0, a1: A1, a2: A2) => Result<S, E> | Promise<Result<S, E>>,
  a0: A0,
  a1: A1,
  a2: A2,
): Result<S, E> | Promise<Result<S, E>> {
  const buffer = ctx._spanBuffer;
  host.onTraceStart(buffer);
  let result: Result<S, E> | Promise<Result<S, E>>;
  try {
    result = fn(ctx, a0, a1, a2);
  } catch (error) {
    try {
      ctx._spanException(buffer, error);
    } finally {
      host.onTraceEnd(buffer);
    }
    throw error;
  }
  return completeRootResult(host, ctx, buffer, result);
}
