/**
 * Bound dynamic `ctx.span(...)` and `ctx.spanSync(...)` dispatchers with
 * zero-`arguments` arity 0..3 fast paths, parameterized structurally over
 * `SpanExecutionHost` without open-bag context types.
 */

import { Op } from '../op.js';
import type { Result } from '../result.js';
import {
  runSpan0,
  runSpan1,
  runSpan2,
  runSpan3,
  runSpan4,
  runSpan5,
  runSpan6,
  runSpan7,
  runSpan8,
  runSpanSync0,
} from './async-execution.js';
import type { SpanExecBuffer, SpanExecContext, SpanExecutionHost } from './auto-execution/types-and-completion.js';
import { ensureContextCarrier } from './bound-capabilities.js';

export interface DispatchCallsitePlan {
  newCtx0(parent: object): object | undefined;
  newCtx1(parent: object, overrides: object): object | undefined;
}

export type DynamicSpanHost<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends DispatchCallsitePlan,
> = SpanExecutionHost<TPlan, TCtx, TBuf> & {
  readonly _physicalLayoutPlan: TPlan;
};

type VariadicSpanTargetFn<TFnCtx, S, E> = (
  ctx: TFnCtx,
  a1?: unknown,
  a2?: unknown,
  a3?: unknown,
  a4?: unknown,
  a5?: unknown,
  a6?: unknown,
  a7?: unknown,
  a8?: unknown,
) => Result<S, E> | Promise<Result<S, E>>;

interface CallableOpTarget<TFnCtx, TPlan, S, E> {
  readonly fn: VariadicSpanTargetFn<TFnCtx, S, E>;
  readonly callsitePlan: TPlan;
  readonly metadata: object;
}

/** @establish Verifies structural `Op` duck-typing (`{ fn, callsitePlan, metadata }`). */
function isOpLikeObject<TFnCtx, TPlan, S, E>(value: object): value is CallableOpTarget<TFnCtx, TPlan, S, E> {
  return (
    'fn' in value &&
    typeof value.fn === 'function' &&
    'callsitePlan' in value &&
    typeof value.callsitePlan === 'object' &&
    value.callsitePlan !== null &&
    'metadata' in value &&
    typeof value.metadata === 'object' &&
    value.metadata !== null
  );
}

/** @establish Verifies an `Op` instance or structurally compatible op wrapper. */
function isOpTarget<TFnCtx, TPlan, S, E>(value: unknown): value is CallableOpTarget<TFnCtx, TPlan, S, E> {
  if (value instanceof Op) return true;
  if (typeof value !== 'object' || value === null) return false;
  return isOpLikeObject<TFnCtx, TPlan, S, E>(value);
}

/** @establish Verifies a direct span callback function. */
function isSpanTargetFn<TFnCtx, S, E>(value: unknown): value is VariadicSpanTargetFn<TFnCtx, S, E> {
  return typeof value === 'function';
}

/** @establish Checks whether a positional argument is a non-Op context overrides object. */
function isContextOverrideObject<TFnCtx, TPlan>(value: unknown): value is object {
  if (value === null || typeof value !== 'object' || value instanceof Op) return false;
  return !isOpLikeObject<TFnCtx, TPlan, unknown, unknown>(value);
}

function requireStringArg(value: unknown, label: string): string {
  if (typeof value !== 'string') {
    throw new TypeError(`Expected ${label} to be string, got ${typeof value}`);
  }
  return value;
}

export function createBoundDynamicSpanFn<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends DispatchCallsitePlan,
>(
  host: DynamicSpanHost<TRoot, TBuf, TFnCtx, TCtx, TPlan>,
): (
  nameOrLine: string | number,
  arg1?: unknown,
  arg2?: unknown,
  arg3?: unknown,
  arg4?: unknown,
  arg5?: unknown,
  arg6?: unknown,
  arg7?: unknown,
  arg8?: unknown,
  arg9?: unknown,
  arg10?: unknown,
  arg11?: unknown,
) => Promise<Result<unknown, unknown>> {
  return function span(
    nameOrLine: string | number,
    arg1?: unknown,
    arg2?: unknown,
    arg3?: unknown,
    arg4?: unknown,
    arg5?: unknown,
    arg6?: unknown,
    arg7?: unknown,
    arg8?: unknown,
    arg9?: unknown,
    arg10?: unknown,
    arg11?: unknown,
  ): Promise<Result<unknown, unknown>> {
    const len = arguments.length;
    if (typeof nameOrLine === 'string') {
      if (isSpanTargetFn<TFnCtx, unknown, unknown>(arg1)) {
        const plan = host._physicalLayoutPlan;
        const rawCtx = plan.newCtx0(host);
        const childCtx = Object.is(rawCtx, host) ? host : ensureContextCarrier(rawCtx, host);
        if (len === 2) return runSpan0(host, 0, nameOrLine, childCtx, plan, arg1);
        if (len === 3) return runSpan1(host, 0, nameOrLine, childCtx, plan, arg1, arg2);
        if (len === 4) return runSpan2(host, 0, nameOrLine, childCtx, plan, arg1, arg2, arg3);
        if (len === 5) return runSpan3(host, 0, nameOrLine, childCtx, plan, arg1, arg2, arg3, arg4);
      } else if (isOpTarget<TFnCtx, TPlan, unknown, unknown>(arg1)) {
        const plan = arg1.callsitePlan;
        const rawCtx = plan.newCtx0(host);
        const childCtx = Object.is(rawCtx, host) ? host : ensureContextCarrier(rawCtx, host);
        if (len === 2) return runSpan0(host, 0, nameOrLine, childCtx, plan, arg1.fn);
        if (len === 3) return runSpan1(host, 0, nameOrLine, childCtx, plan, arg1.fn, arg2);
        if (len === 4) return runSpan2(host, 0, nameOrLine, childCtx, plan, arg1.fn, arg2, arg3);
        if (len === 5) return runSpan3(host, 0, nameOrLine, childCtx, plan, arg1.fn, arg2, arg3, arg4);
      }
    } else if (typeof nameOrLine === 'number' && typeof arg1 === 'string') {
      if (isSpanTargetFn<TFnCtx, unknown, unknown>(arg2)) {
        const plan = host._physicalLayoutPlan;
        const rawCtx = plan.newCtx0(host);
        const childCtx = Object.is(rawCtx, host) ? host : ensureContextCarrier(rawCtx, host);
        if (len === 3) return runSpan0(host, nameOrLine, arg1, childCtx, plan, arg2);
        if (len === 4) return runSpan1(host, nameOrLine, arg1, childCtx, plan, arg2, arg3);
        if (len === 5) return runSpan2(host, nameOrLine, arg1, childCtx, plan, arg2, arg3, arg4);
        if (len === 6) return runSpan3(host, nameOrLine, arg1, childCtx, plan, arg2, arg3, arg4, arg5);
      } else if (isOpTarget<TFnCtx, TPlan, unknown, unknown>(arg2)) {
        const plan = arg2.callsitePlan;
        const rawCtx = plan.newCtx0(host);
        const childCtx = Object.is(rawCtx, host) ? host : ensureContextCarrier(rawCtx, host);
        if (len === 3) return runSpan0(host, nameOrLine, arg1, childCtx, plan, arg2.fn);
        if (len === 4) return runSpan1(host, nameOrLine, arg1, childCtx, plan, arg2.fn, arg3);
        if (len === 5) return runSpan2(host, nameOrLine, arg1, childCtx, plan, arg2.fn, arg3, arg4);
        if (len === 6) return runSpan3(host, nameOrLine, arg1, childCtx, plan, arg2.fn, arg3, arg4, arg5);
      }
    }

    const posArgs = [nameOrLine, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11];
    const hasLine = typeof nameOrLine === 'number';
    const spanLine = hasLine ? nameOrLine : 0;
    const spanName = hasLine ? requireStringArg(arg1, 'span name') : nameOrLine;
    const checkIdx = hasLine ? 2 : 1;
    const maybeOverrides = posArgs[checkIdx];
    const hasOverrides = isContextOverrideObject<TFnCtx, TPlan>(maybeOverrides);
    const fnIdx = checkIdx + (hasOverrides ? 1 : 0);
    const targetCandidate = posArgs[fnIdx];
    let targetPlan: TPlan;
    let targetFn: VariadicSpanTargetFn<TFnCtx, unknown, unknown>;
    if (isSpanTargetFn<TFnCtx, unknown, unknown>(targetCandidate)) {
      targetPlan = host._physicalLayoutPlan;
      targetFn = targetCandidate;
    } else if (isOpTarget<TFnCtx, TPlan, unknown, unknown>(targetCandidate)) {
      targetPlan = targetCandidate.callsitePlan;
      targetFn = targetCandidate.fn;
    } else {
      throw new TypeError('span() expects an Op or function');
    }
    const childCtx = ensureContextCarrier(
      hasOverrides ? targetPlan.newCtx1(host, maybeOverrides) : targetPlan.newCtx0(host),
      host,
    );
    const argCount = len - fnIdx - 1;
    switch (argCount) {
      case 0:
        return runSpan0(host, spanLine, spanName, childCtx, targetPlan, targetFn);
      case 1:
        return runSpan1(host, spanLine, spanName, childCtx, targetPlan, targetFn, posArgs[fnIdx + 1]);
      case 2:
        return runSpan2(
          host,
          spanLine,
          spanName,
          childCtx,
          targetPlan,
          targetFn,
          posArgs[fnIdx + 1],
          posArgs[fnIdx + 2],
        );
      case 3:
        return runSpan3(
          host,
          spanLine,
          spanName,
          childCtx,
          targetPlan,
          targetFn,
          posArgs[fnIdx + 1],
          posArgs[fnIdx + 2],
          posArgs[fnIdx + 3],
        );
      case 4:
        return runSpan4(
          host,
          spanLine,
          spanName,
          childCtx,
          targetPlan,
          targetFn,
          posArgs[fnIdx + 1],
          posArgs[fnIdx + 2],
          posArgs[fnIdx + 3],
          posArgs[fnIdx + 4],
        );
      case 5:
        return runSpan5(
          host,
          spanLine,
          spanName,
          childCtx,
          targetPlan,
          targetFn,
          posArgs[fnIdx + 1],
          posArgs[fnIdx + 2],
          posArgs[fnIdx + 3],
          posArgs[fnIdx + 4],
          posArgs[fnIdx + 5],
        );
      case 6:
        return runSpan6(
          host,
          spanLine,
          spanName,
          childCtx,
          targetPlan,
          targetFn,
          posArgs[fnIdx + 1],
          posArgs[fnIdx + 2],
          posArgs[fnIdx + 3],
          posArgs[fnIdx + 4],
          posArgs[fnIdx + 5],
          posArgs[fnIdx + 6],
        );
      case 7:
        return runSpan7(
          host,
          spanLine,
          spanName,
          childCtx,
          targetPlan,
          targetFn,
          posArgs[fnIdx + 1],
          posArgs[fnIdx + 2],
          posArgs[fnIdx + 3],
          posArgs[fnIdx + 4],
          posArgs[fnIdx + 5],
          posArgs[fnIdx + 6],
          posArgs[fnIdx + 7],
        );
      case 8:
        return runSpan8(
          host,
          spanLine,
          spanName,
          childCtx,
          targetPlan,
          targetFn,
          posArgs[fnIdx + 1],
          posArgs[fnIdx + 2],
          posArgs[fnIdx + 3],
          posArgs[fnIdx + 4],
          posArgs[fnIdx + 5],
          posArgs[fnIdx + 6],
          posArgs[fnIdx + 7],
          posArgs[fnIdx + 8],
        );
      default:
        throw new Error(`span() supports up to 8 arguments, got ${argCount}`);
    }
  };
}

export function createBoundDynamicSpanSyncFn<
  TRoot,
  TBuf extends SpanExecBuffer<TRoot>,
  TFnCtx,
  TCtx extends TFnCtx & SpanExecContext<TBuf>,
  TPlan extends DispatchCallsitePlan,
>(host: DynamicSpanHost<TRoot, TBuf, TFnCtx, TCtx, TPlan>): <S, E>(name: string, opOrFn: unknown) => Result<S, E> {
  return function spanSync<S, E>(name: string, opOrFn: unknown): Result<S, E> {
    let targetPlan: TPlan;
    let targetFn: (ctx: TFnCtx) => Result<S, E> | Promise<Result<S, E>>;
    if (isSpanTargetFn<TFnCtx, S, E>(opOrFn)) {
      targetPlan = host._physicalLayoutPlan;
      targetFn = opOrFn;
    } else if (isOpTarget<TFnCtx, TPlan, S, E>(opOrFn)) {
      targetPlan = opOrFn.callsitePlan;
      targetFn = opOrFn.fn;
    } else {
      throw new TypeError('span() expects an Op or function');
    }
    const rawCtx = targetPlan.newCtx0(host);
    const childCtx = Object.is(rawCtx, host) ? host : ensureContextCarrier(rawCtx, host);
    return runSpanSync0(host, 0, name, childCtx, targetPlan, targetFn);
  };
}
