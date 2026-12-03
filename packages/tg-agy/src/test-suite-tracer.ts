import { JsBufferStrategy, TestTracer } from '@smoothbricks/lmao';
import { createTraceRoot } from '@smoothbricks/lmao/node';
import { operationContext } from './tracing.js';
import type { Observe } from './session.js';
import { OPERATION_FAILED, reason } from './errors.js';

export async function withOwnerTrace<T>(work: (observe: Observe) => Promise<T>): Promise<T> {
  const tracer = new TestTracer(operationContext, {
    bufferStrategy: new JsBufferStrategy(),
    createTraceRoot,
  });
  const operation = operationContext.defineOp('tg-agy.owner-test', async (ctx) => {
    const observe: Observe = async <V>(name: string, fn: () => Promise<V>): Promise<V> => {
      const result = await ctx.span(name, async (child) => {
        try {
          return child.ok(await fn());
        } catch (error) {
          return child.err(OPERATION_FAILED({ operation: name, reason: reason(error) }));
        }
      });
      if (result.isErr()) throw result.error;
      return result.value;
    };
    return ctx.ok(await work(observe));
  });
  const result = await tracer.trace('tg-agy.owner-test', operation);
  if (result.isErr()) throw result.error;
  return result.value;
}
