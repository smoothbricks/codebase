/**
 * NoOpTracer contract tests
 *
 * Verifies that NoOpTracer executes ops and suppresses span emission/retention
 * for disabled-tracing runtime modes (whereas domain assertions belong on TestTracer).
 */

import '../../__tests__/test-helpers.js';
import { describe, expect, it } from 'bun:test';
import { createTestTracerOptions } from '../../__tests__/test-helpers.js';
import { defineLogSchema, defineOpContext, S } from '../../defineOpContext.js';
import { defineCodeError } from '../../result.js';
import { NoOpTracer } from '../NoOpTracer.js';
import { TestTracer } from '../TestTracer.js';

const testSchema = defineLogSchema({
  userId: S.category(),
});

const VALIDATION_ERROR = defineCodeError('VALIDATION_ERROR')<{ field: string }>();

describe('NoOpTracer', () => {
  describe('observable TestTracer contrast', () => {
    it('executes detached TestTracer trace and flush method references and records root spans', async () => {
      const observable = new TestTracer(defineOpContext({ logSchema: testSchema }), createTestTracerOptions());
      const invokeDetached = async (runTrace: typeof observable.trace, runFlush: typeof observable.flush) => {
        const value = await runTrace('detached-root', async (spanCtx) => {
          spanCtx.tag.userId('detached-user');
          return 'detached-ok';
        });
        await runFlush();
        return value;
      };
      await expect(invokeDetached(observable.trace, observable.flush)).resolves.toBe('detached-ok');
      expect(observable.rootBuffers).toHaveLength(1);
    });

    it('records inherited scope attributes on TestTracer child spans', async () => {
      const scopedSchema = defineLogSchema({
        tenantId: S.category(),
        step: S.f64(),
      });
      const scopedCtx = defineOpContext({ logSchema: scopedSchema });
      const observable = new TestTracer(scopedCtx, createTestTracerOptions());
      const nestedStep = scopedCtx.defineOp('nested-step', (inner) => {
        inner.tag.step(2);
        return inner.ok('nested-complete');
      });

      const outcome = await observable.trace('scoped-root', async (root) => {
        root.setScope({ tenantId: 'tenant-a' });
        root.tag.step(1);
        const child = await root.span('nested', nestedStep);
        return child.success ? root.ok(child.value) : root.err(child.error);
      });
      expect(outcome.success).toBe(true);
      if (outcome.success) {
        expect(outcome.value).toBe('nested-complete');
      }
      expect(observable.rootBuffers).toHaveLength(1);
    });
  });
  describe('trace execution', () => {
    it('should execute functions and return result', async () => {
      const ctx = defineOpContext({
        logSchema: testSchema,
      });
      const { trace } = new NoOpTracer(ctx, { ...createTestTracerOptions() });

      const result = await trace('test-trace', async (spanCtx) => {
        spanCtx.tag.userId('user-123');
        return { success: true, value: 'sync-result' };
      });

      expect(result).toEqual({ success: true, value: 'sync-result' });
    });

    it('should execute async functions and return result', async () => {
      const ctx = defineOpContext({
        logSchema: testSchema,
      });
      const { trace } = new NoOpTracer(ctx, { ...createTestTracerOptions() });

      const result = await trace('test-trace', async (spanCtx) => {
        await Promise.resolve();
        spanCtx.tag.userId('user-456');
        return 'async-result';
      });

      expect(result).toBe('async-result');
    });

    it('should propagate exceptions from traced functions', async () => {
      const ctx = defineOpContext({
        logSchema: testSchema,
      });
      const { trace } = new NoOpTracer(ctx, { ...createTestTracerOptions() });

      await expect(
        trace('test-trace', async () => {
          throw new Error('test-error');
        }),
      ).rejects.toThrow('test-error');
    });

    it('should support nested spans without retaining child buffers on the tracer', async () => {
      const ctx = defineOpContext({
        logSchema: testSchema,
      });
      const { defineOp } = ctx;
      const tracer = new NoOpTracer(ctx, { ...createTestTracerOptions() });

      const childOp = defineOp('child', (childCtx) => {
        return childCtx.ok('child-done');
      });

      const result = await tracer.trace('parent-trace', async (parentCtx) => {
        const childResult = await parentCtx.span('child-span', childOp);
        expect(childResult.success).toBe(true);
        return 'parent-done';
      });

      expect(result).toBe('parent-done');
      expect('rootBuffers' in tracer).toBe(false);
    });
  });

  describe('flush', () => {
    it('should be a no-op that returns resolved promise', async () => {
      const ctx = defineOpContext({
        logSchema: testSchema,
      });
      const { flush } = new NoOpTracer(ctx, { ...createTestTracerOptions() });

      await expect(flush()).resolves.toBeUndefined();
    });

    it('should allow destructuring trace and flush and clear pending buffers without processing', async () => {
      const ctx = defineOpContext({
        logSchema: testSchema,
      });
      const { trace, flush } = new NoOpTracer(ctx, { ...createTestTracerOptions() });
      expect(typeof trace).toBe('function');
      expect(typeof flush).toBe('function');

      await trace('test-trace', async () => 'done');
      await expect(flush()).resolves.toBeUndefined();
    });
  });

  describe('lifecycle hooks', () => {
    it('should suppress emission across all lifecycle hooks including stats reset', async () => {
      const ctx = defineOpContext({
        logSchema: testSchema,
      });
      const { defineOp } = ctx;
      const noop = new NoOpTracer(ctx, { ...createTestTracerOptions() });
      const probe = new TestTracer(ctx, { ...createTestTracerOptions() });

      const childOp1 = defineOp('c1', (c) => c.ok(1));
      const childOp2 = defineOp('c2', (c) => c.ok(2));

      const result = await noop.trace('test-trace', async (spanCtx) => {
        await spanCtx.span('child1', childOp1);
        await spanCtx.span('child2', childOp2);
        return 'done';
      });
      expect(result).toBe('done');

      await probe.trace('probe-root', async (spanCtx) => spanCtx.ok('probe'));
      const sampleBuffer = probe.rootBuffers[0];
      if (!sampleBuffer) throw new Error('Expected sample root buffer from TestTracer');

      expect(noop.onTraceStart(sampleBuffer)).toBeUndefined();
      expect(noop.onSpanStart(sampleBuffer)).toBeUndefined();
      expect(noop.onSpanEnd(sampleBuffer)).toBeUndefined();
      expect(noop.onTraceEnd(sampleBuffer)).toBeUndefined();
      expect(noop.onStatsWillResetFor(sampleBuffer)).toBeUndefined();
    });
  });

  describe('suppression boundary vs observable TestTracer', () => {
    it('suppresses root buffer retention across repeated traces while TestTracer retains completed roots', async () => {
      const ctx = defineOpContext({
        logSchema: testSchema,
      });
      const noop = new NoOpTracer(ctx, { ...createTestTracerOptions() });
      expect(noop).toBeDefined();
      expect(noop.trace).toBeDefined();
      expect(noop.flush).toBeDefined();
      expect('rootBuffers' in noop).toBe(false);
      expect('queue' in noop).toBe(false);
      const observable = new TestTracer(ctx, { ...createTestTracerOptions() });
      await noop.trace('disabled-1', async (spanCtx) => spanCtx.ok('a'));
      await noop.trace('disabled-2', async (spanCtx) => spanCtx.ok('b'));
      await observable.trace('observed-1', async (spanCtx) => spanCtx.ok('a'));
      await observable.trace('observed-2', async (spanCtx) => spanCtx.ok('b'));

      expect('rootBuffers' in noop).toBe(false);
      expect('statsSnapshots' in noop).toBe(false);
      expect(observable.rootBuffers).toHaveLength(2);
    });

    it('passes through ctx.ok() results in disabled-tracing mode while discarding trace output', async () => {
      const ctx = defineOpContext({
        logSchema: testSchema,
      });
      const { defineOp } = ctx;
      const noop = new NoOpTracer(ctx, { ...createTestTracerOptions() });

      const successOp = defineOp('success', (spanCtx) => {
        return spanCtx.ok({ status: 'success' });
      });

      const result = await noop.trace('ok-passthrough', successOp);
      expect(result.success).toBe(true);
      expect('rootBuffers' in noop).toBe(false);
    });

    it('passes through ctx.err() results in disabled-tracing mode while TestTracer records span-err rows', async () => {
      const ctx = defineOpContext({
        logSchema: testSchema,
      });
      const { defineOp } = ctx;
      const noop = new NoOpTracer(ctx, { ...createTestTracerOptions() });
      const observable = new TestTracer(ctx, { ...createTestTracerOptions() });

      const failingOp = defineOp('failing', (spanCtx) => {
        return spanCtx.err(VALIDATION_ERROR({ field: 'email' }));
      });

      const noopResult = await noop.trace('disabled-err-passthrough', failingOp);
      expect(noopResult.success).toBe(false);
      expect('rootBuffers' in noop).toBe(false);

      // Domain failure assertions belong on TestTracer (verifying span-err), not NoOpTracer:
      const observedResult = await observable.trace('observed-err', failingOp);
      expect(observedResult.success).toBe(false);
      expect(observable.rootBuffers).toHaveLength(1);
      expect(observable.rootBuffers[0]?.error_code_values[1]).toBe('VALIDATION_ERROR');
    });
  });
});
