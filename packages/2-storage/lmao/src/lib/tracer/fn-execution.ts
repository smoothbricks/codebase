/**
 * Closed-generic inline root callback execution and required null-sentinel user-context validation.
 *
 * @module tracer/fn-execution
 */

import { Err, Ok } from '../result.js';
import { ENTRY_TYPE_SPAN_OK } from '../schema/systemSchema.js';
import { type SpanEndTargetBuffer, writeSpanEndBuffer } from '../span-context/lifecycle.js';
import { isThenableValue, type RootExecContext, type RootTraceExecHost } from './op-execution.js';

export function validateRequiredUserContext<TOverrides extends object>(
  requiredCtxKeys: readonly string[],
  overrides: TOverrides,
): void {
  for (let i = 0; i < requiredCtxKeys.length; i++) {
    const key = requiredCtxKeys[i];
    if (key === undefined) continue;
    if (!Object.prototype.propertyIsEnumerable.call(overrides, key)) {
      throw new Error(
        `Required context parameter '${key}' must be provided. ` +
          'Properties with null values in ctx config are required.',
      );
    }
    const providedValue = Reflect.get(overrides, key);
    if (providedValue === null || providedValue === undefined) {
      throw new Error(
        `Required context parameter '${key}' must be provided. ` +
          'Properties with null values in ctx config are required.',
      );
    }
  }
}

export function executeRootUnknown<
  TBuf extends SpanEndTargetBuffer,
  TFnCtx,
  TCtx extends TFnCtx & RootExecContext<TBuf>,
  R,
>(host: RootTraceExecHost<TBuf>, ctx: TCtx, fn: (ctx: TFnCtx) => R): R | Promise<Awaited<R>> {
  const buffer = ctx._spanBuffer;
  const writeSpanEndEntry = buffer._appenders.writeSpanEnd;
  host.onTraceStart(buffer);

  let result: R;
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

  if (result instanceof Ok || result instanceof Err) {
    try {
      result._assertOwner(ctx);
      writeSpanEndBuffer(buffer, result);
      return result;
    } catch (error) {
      ctx._spanException(buffer, error);
      throw error;
    } finally {
      host.onTraceEnd(buffer);
    }
  }

  if (result instanceof Promise || isThenableValue(result)) {
    const promiseResult = result instanceof Promise ? result : Promise.resolve(result);
    return promiseResult.then(
      (resolved) => {
        try {
          if (resolved instanceof Ok || resolved instanceof Err) {
            resolved._assertOwner(ctx);
            writeSpanEndBuffer(buffer, resolved);
          } else {
            writeSpanEndEntry(buffer, ENTRY_TYPE_SPAN_OK);
          }
          return resolved;
        } catch (error) {
          ctx._spanException(buffer, error);
          throw error;
        } finally {
          host.onTraceEnd(buffer);
        }
      },
      <TErr>(error: TErr): never => {
        try {
          ctx._spanException(buffer, error);
        } finally {
          host.onTraceEnd(buffer);
        }
        throw error;
      },
    );
  }

  try {
    writeSpanEndEntry(buffer, ENTRY_TYPE_SPAN_OK);
    return result;
  } finally {
    host.onTraceEnd(buffer);
  }
}
