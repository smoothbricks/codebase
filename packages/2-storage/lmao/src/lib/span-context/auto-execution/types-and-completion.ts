/**
 * Shared closed-generic interfaces, zero-`finally` sync/Promise completion helpers,
 * and unified retry loop for `spanAuto0..8`, `spanSync0`, and `span0..8`.
 */

import { TransientError } from '../../errors/Transient.js';
import { Err, errorCodeOf, Ok, type Result } from '../../result.js';
import { ENTRY_TYPE_SPAN_ERR, ENTRY_TYPE_SPAN_OK } from '../../schema/systemSchema.js';
import {
  type RetryTrigger,
  type SpanEndTargetBuffer,
  type SpanRetryTargetBuffer,
  writeRetryEntry,
  writeSpanEndBuffer,
} from '../lifecycle.js';
import { calculateDelay, getRetryableError, sleep } from '../retry.js';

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

export function handleSpanThrow<TPlan, TCtx, TBuf, TErr>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  buffer: TBuf,
  error: TErr,
): never {
  try {
    host._spanException(buffer, error);
  } finally {
    host._onSpanEnd(buffer);
  }
  throw error;
}

export function rejectSpanThrow<TPlan, TCtx, TBuf, TErr, TOut>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  buffer: TBuf,
  error: TErr,
): Promise<TOut> {
  try {
    host._spanException(buffer, error);
    host._onSpanEnd(buffer);
  } catch (hookError) {
    return Promise.reject(hookError);
  }
  return Promise.reject(error);
}

export function completeSyncOk<TBuf extends SpanEndTargetBuffer, V>(ctx: object, buffer: TBuf, okResult: Ok<V>): void {
  okResult._assertOwner(ctx);
  buffer._appenders.writeSpanEnd(buffer, ENTRY_TYPE_SPAN_OK);
}

export function writeSyncErr<TBuf extends SpanEndTargetBuffer, E>(ctx: object, buffer: TBuf, errResult: Err<E>): void {
  errResult._assertOwner(ctx);
  buffer._appenders.writeSpanEnd(buffer, ENTRY_TYPE_SPAN_ERR);
  const code = errorCodeOf(errResult.error);
  if (code !== undefined) buffer.error_code(1, code);
}

export function classifySyncErrOrWriteEnd<TBuf extends SpanEndTargetBuffer, E>(
  ctx: object,
  buffer: TBuf,
  errResult: Err<E>,
): RetryTrigger | undefined {
  errResult._assertOwner(ctx);
  const errVal = errResult.error;
  if (errVal instanceof TransientError && 1 < errVal.policy.maxAttempts) {
    return { code: errVal.code, policy: errVal.policy };
  }
  buffer._appenders.writeSpanEnd(buffer, ENTRY_TYPE_SPAN_ERR);
  const code = errorCodeOf(errVal);
  if (code !== undefined) buffer.error_code(1, code);
  return undefined;
}

export function completeResolvedPromiseResult<TRoot, TBuf extends SpanExecBuffer<TRoot>, TCtx, TPlan, S, E>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  ctx: object,
  buffer: TBuf,
  resolved: Result<S, E>,
): RetryTrigger | undefined {
  if (resolved instanceof Ok) {
    try {
      resolved._assertOwner(ctx);
      buffer._appenders.writeSpanEnd(buffer, ENTRY_TYPE_SPAN_OK);
    } catch (error) {
      handleSpanThrow(host, buffer, error);
    }
    host._onSpanEnd(buffer);
    return undefined;
  }
  let retryError: RetryTrigger | undefined;
  try {
    retryError = getRetryableError(resolved, 1, ctx);
    if (retryError === undefined) {
      writeSpanEndBuffer(buffer, resolved);
    }
  } catch (error) {
    handleSpanThrow(host, buffer, error);
  }
  if (retryError !== undefined) return retryError;
  host._onSpanEnd(buffer);
  return undefined;
}

export async function runSpanRetryLoop<TRoot, TBuf extends SpanExecBuffer<TRoot>, TCtx, TPlan, S, E>(
  host: SpanExecutionHost<TPlan, TCtx, TBuf>,
  ctx: object,
  buffer: TBuf,
  firstRetryError: RetryTrigger,
  deferFirstTick: boolean,
  invokeNext: () => Result<S, E> | Promise<Result<S, E>>,
): Promise<Result<S, E>> {
  let result: Result<S, E>;
  try {
    if (deferFirstTick) {
      await Promise.resolve();
    }
    let attempt = 1;
    let retryError: RetryTrigger | undefined = firstRetryError;
    for (;;) {
      const delay = calculateDelay(retryError.policy, attempt);
      writeRetryEntry(buffer, attempt, retryError, delay);
      await sleep(delay);
      attempt++;
      result = await invokeNext();
      retryError = getRetryableError(result, attempt, ctx);
      if (retryError === undefined) break;
    }
    writeSpanEndBuffer(buffer, result);
  } catch (error) {
    handleSpanThrow(host, buffer, error);
  }
  host._onSpanEnd(buffer);
  return result;
}
