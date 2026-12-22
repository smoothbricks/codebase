import type { AsyncLocalStorage } from 'node:async_hooks';
import type { Result } from '../../result.js';
import type { LogSchema } from '../../schema/types.js';
import type { AnySpanBuffer } from '../../types.js';

/** Runs one registered callback, given the values Bun passed, the callback's declared parameter count, and the call. */
export type CallbackRun = (values: unknown[], arity: number, call: (args: unknown[]) => unknown) => unknown;

export interface TraceableTestSpanContext<TSchema extends LogSchema, TTag> {
  readonly tag: TTag;
  ok(value: undefined): Result<undefined, never, TSchema>;
  err<TErr>(error: TErr): unknown;
}

export interface TraceableRootSpanContext<TSchema extends LogSchema, TTestCtx> {
  span(name: string, fn: (ctx: TTestCtx) => Promise<Result<undefined, never, TSchema>>): unknown;
}

interface DescribeTagTarget {
  readonly describe?: unknown;
  readonly with?: unknown;
}

/** bun:test expect() errors start with 'expect(received).' — distinguishes assertion failures from other throws */
export function isExpectError<TErr>(error: TErr): boolean {
  return error instanceof Error && error.message.startsWith('expect(');
}

export function writeDescribeTag<TTag>(tag: TTag, describePath: string | null): void {
  if (!describePath || tag === null || (typeof tag !== 'object' && typeof tag !== 'function')) {
    return;
  }
  const target: DescribeTagTarget = tag;
  const describeWriter = target.describe;
  if (typeof describeWriter === 'function') {
    describeWriter.call(tag, describePath);
    return;
  }
  const batchWriter = target.with;
  if (typeof batchWriter === 'function') {
    batchWriter.call(tag, { describe: describePath });
  }
}

export function formatTestName(ctx: { readonly buffer: AnySpanBuffer; readonly spanName: string }): string {
  const describeNulls = ctx.buffer.getNullsIfAllocated('describe');
  const describeValues =
    describeNulls === undefined || ((describeNulls[0] ?? 0) & 1) !== 0
      ? ctx.buffer.getColumnIfAllocated('describe')
      : undefined;
  const describePath =
    Array.isArray(describeValues) && typeof describeValues[0] === 'string' && describeValues[0].length > 0
      ? describeValues[0]
      : undefined;
  return describePath !== undefined ? `${describePath} > ${ctx.spanName}` : ctx.spanName;
}

/**
 * Settles a test callback as plain Bun settles it.
 */
export function settleTestCallback(values: unknown[], arity: number, call: (args: unknown[]) => unknown): unknown {
  if (arity <= values.length) return call(values);
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  let phase: 'calling' | 'awaiting-done' | 'awaiting-promise' | 'resolved-by-promise' | 'settled' = 'calling';
  let hasFirstCall = false;
  let firstCallPassed = true;
  let firstCallError: unknown;
  let hasFirstFailure = false;
  let firstFailureError: unknown;

  const result = call([
    ...values,
    (error?: unknown): void => {
      const failed = error !== undefined && error !== null;
      switch (phase) {
        case 'calling':
          if (!hasFirstCall) {
            hasFirstCall = true;
            firstCallPassed = !failed;
            firstCallError = error;
          }
          if (failed && !hasFirstFailure) {
            hasFirstFailure = true;
            firstFailureError = error;
          }
          return;
        case 'awaiting-done':
          phase = 'settled';
          if (!failed) resolve();
          else reject(error);
          return;
        case 'awaiting-promise':
          if (failed) {
            phase = 'settled';
            reject(error);
          }
          return;
        case 'resolved-by-promise':
          if (failed) throw error;
          return;
        case 'settled':
          return;
      }
    },
  ]);
  if (result instanceof Promise) {
    phase = 'awaiting-promise';
    result.then(
      () => {
        if (phase !== 'awaiting-promise') return;
        phase = 'resolved-by-promise';
        resolve();
      },
      (reason: unknown) => {
        if (phase !== 'awaiting-promise') return;
        phase = 'settled';
        reject(reason);
      },
    );
    if (hasFirstFailure) {
      phase = 'settled';
      reject(firstFailureError);
    }
  } else if (hasFirstCall) {
    phase = 'settled';
    if (firstCallPassed) resolve();
    else reject(firstCallError);
  } else {
    phase = 'awaiting-done';
  }
  return promise;
}

/**
 * Runs each test callback in its own child span of `rootCtx()`, named by the label it registered, under the describe
 * path it registered in, and holds the span in `als` for useTestSpan().
 */
export function traceTests<
  TSchema extends LogSchema,
  TTag,
  TTestCtx extends TraceableTestSpanContext<TSchema, TTag>,
  TRootCtx extends TraceableRootSpanContext<TSchema, TTestCtx>,
>(
  describeStack: readonly string[],
  rootCtx: () => TRootCtx,
  als: AsyncLocalStorage<TTestCtx>,
): (label: string) => CallbackRun {
  return (label) => {
    const describePath = describeStack.length > 0 ? describeStack.join(' > ') : null;
    return (values, arity, call) =>
      rootCtx().span(label, async (ctx) => {
        writeDescribeTag(ctx.tag, describePath);
        try {
          if (arity <= values.length) {
            await als.run(ctx, call, values);
          } else {
            await als.run(ctx, settleTestCallback, values, arity, call);
          }
          return ctx.ok(undefined);
        } catch (error) {
          if (isExpectError(error)) ctx.err(error);
          throw error;
        }
      });
  };
}

function stackMatchesPrefix(stack: readonly string[], prefix: readonly string[]): boolean {
  if (stack.length !== prefix.length) return false;
  for (let i = 0; i < prefix.length; i += 1) {
    if (stack[i] !== prefix[i]) return false;
  }
  return true;
}

/**
 * Runs each describe callback with its registered ancestry on the describe stack.
 * Fast-paths synchronous in-order `describe` nesting with in-place `push`/`pop` (zero `splice` allocations).
 */
export function trackDescribes(describeStack: string[]): (label: string) => CallbackRun {
  return (label) => {
    const prefix = describeStack.length === 0 ? null : describeStack.slice();
    return (values, _arity, call) => {
      if (
        (prefix === null && describeStack.length === 0) ||
        (prefix !== null && stackMatchesPrefix(describeStack, prefix))
      ) {
        describeStack.push(label);
        try {
          return call(values);
        } finally {
          describeStack.pop();
        }
      }
      const registeredPath = prefix === null ? [label] : [...prefix, label];
      const previous = describeStack.splice(0, describeStack.length, ...registeredPath);
      try {
        return call(values);
      } finally {
        describeStack.splice(0, describeStack.length, ...previous);
      }
    };
  };
}
