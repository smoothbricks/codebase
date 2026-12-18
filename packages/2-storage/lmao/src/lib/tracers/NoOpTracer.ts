/**
 * NoOpTracer - A tracer that executes ops but discards all trace data
 *
 * All lifecycle hooks are no-ops - traces execute normally but produce no output.
 * Useful for:
 * - Disabling tracing in production without code changes
 * - Baseline performance benchmarks (measuring op execution cost without trace retention; domain tests use TestTracer)
 * @example
 * ```typescript
 * import { createTraceRoot } from '@smoothbricks/lmao/node';
 * import { JsBufferStrategy } from '@smoothbricks/lmao';
 *
 * const ctx = defineOpContext({ logSchema });
 * const { trace } = new NoOpTracer(ctx, {
 *   bufferStrategy: new JsBufferStrategy(),
 *   createTraceRoot,
 * });
 *
 * // Trace executes, result returned, no side effects
 * const result = await trace('fetch', fetchOp);
 * ```
 */

import type { OpContextBinding } from '../opContext/types.js';
import { Tracer } from '../tracer.js';
import type { SpanBuffer } from '../types.js';

/**
 * No-op tracer - executes ops normally but discards all trace data
 *
 * All lifecycle hooks are empty - no processing, no output.
 * Useful for disabled-tracing runtime modes and baseline execution-cost benchmarks.
 * @typeParam B - OpContextBinding type
 */
//#region smoo/lmao!n/tracer-implementations.noop
export class NoOpTracer<B extends OpContextBinding = OpContextBinding> extends Tracer<B> {
  /**
   * No-op hook for trace start.
   */
  onTraceStart(_rootBuffer: SpanBuffer<B['logBinding']['logSchema']>): void {
    // No-op
  }

  /**
   * No-op hook for trace end.
   */
  onTraceEnd(_rootBuffer: SpanBuffer<B['logBinding']['logSchema']>): void {
    // No-op
  }

  /**
   * No-op hook for span start.
   */
  onSpanStart(_childBuffer: SpanBuffer<B['logBinding']['logSchema']>): void {
    // No-op
  }

  /**
   * No-op hook for span end.
   */
  onSpanEnd(_childBuffer: SpanBuffer<B['logBinding']['logSchema']>): void {
    // No-op
  }

  /**
   * No-op hook for stats reset.
   */
  onStatsWillResetFor(_buffer: SpanBuffer<B['logBinding']['logSchema']>): void {
    // No-op
  }
}
//#endregion smoo/lmao!n/tracer-implementations.noop
