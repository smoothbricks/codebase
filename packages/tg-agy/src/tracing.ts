import { defineLogSchema, defineOpContext, JsBufferStrategy, S, StdioTracer } from '@smoothbricks/lmao';
import { createTraceRoot } from '@smoothbricks/lmao/node';
import { OPERATION_FAILED, ProviderError, reason } from './errors.js';
import type { Observe } from './session.js';

export const operationContext = defineOpContext({ logSchema: defineLogSchema({ operation: S.category() }) });
const commandOperation = operationContext.defineOp(
  'tg-agy.command',
  async (ctx, work: (observe: Observe) => Promise<void>) => {
    const observe: Observe = async <T>(name: string, operation: () => Promise<T>): Promise<T> => {
      const result = await ctx.span(name, async (child) => {
        try {
          return child.ok(await operation());
        } catch (error) {
          return child.err(OPERATION_FAILED({ operation: name, reason: reason(error) }));
        }
      });
      if (result.isErr()) throw new ProviderError('operation_failed', result.error.data.reason);
      return result.value;
    };
    try {
      await work(observe);
      return ctx.ok(undefined);
    } catch (error) {
      return ctx.err(OPERATION_FAILED({ operation: 'command', reason: reason(error) }));
    }
  }
);
export async function traceCommand(name: string, work: (observe: Observe) => Promise<void>): Promise<void> {
  const tracer = new StdioTracer(operationContext, {
    bufferStrategy: new JsBufferStrategy(),
    createTraceRoot,
    out: process.stderr,
    err: process.stderr,
    colorEnabled: false,
  });
  const result = await tracer.trace(name, commandOperation, work);
  if (result.isErr()) throw new ProviderError('operation_failed', result.error.data.reason);
}
