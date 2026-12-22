/**
 * Tracer - Abstract base class for trace collection
 *
 * Per specs/lmao/01c_context_flow_and_op_wrappers.md:
 * - Tracer owns trace() function for creating root spans
 * - Pre-seals the invariant root inline-fn CallsitePlan once at construction
 * - Dispatches 0..3-arg Op traces without rest-array or wrapper-closure allocation
 *
 * @module tracer
 */

import type { BufferStrategy } from './bufferStrategy.js';
import type { LogBinding } from './logBinding.js';
import { Op } from './op.js';
import { createOpMetadata } from './opContext/defineOp.js';
import type { OpContext, OpContextBinding, OpContextOf, SpanContext } from './opContext/types.js';
import {
  type CallsitePlan,
  getPhysicalLayoutPlan,
  type PhysicalLayoutPlan,
  sealCallsitePlan,
} from './physicalLayoutPlan.js';
import type { AnyResult, Result } from './result.js';
import { createFeatureFlagEvaluator, type FlagEvaluator, InMemoryFlagEvaluator } from './schema/evaluator.js';
import { EMPTY_SCOPE, getSpanBufferClass } from './spanBuffer.js';
import { createSpanContextClass, type SpanContextClass, type SpanContextInstance } from './spanContext.js';
import { generateTraceId, isValidTraceId, type TraceId } from './traceId.js';
import { executeRootUnknown, validateRequiredUserContext } from './tracer/fn-execution.js';
import {
  executeRootOp0,
  executeRootOp1,
  executeRootOp2,
  executeRootOp3,
  executeRootResult,
} from './tracer/op-execution.js';
import { isRemoteParent, type RemoteParent, type TracerLifecycleHooks, type TraceRootFactory } from './traceRoot.js';
import type { SpanBuffer } from './types.js';

export interface TracerOptions<
  T extends import('./schema/LogSchema.js').LogSchema = import('./schema/LogSchema.js').LogSchema,
> {
  bufferStrategy: BufferStrategy<T>;
  createTraceRoot: TraceRootFactory<T>;
  flagEvaluator?: FlagEvaluator<OpContext>;
}

function isTraceOverridesArg(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !(value instanceof Op);
}

function isTraceFn<Ctx extends OpContext>(value: unknown): value is (ctx: SpanContext<Ctx>) => unknown {
  return typeof value === 'function';
}

export type TraceOverrides<UserCtx> = [UserCtx] extends [Record<string, never>]
  ? { trace_id?: TraceId; parent?: RemoteParent }
  : Partial<UserCtx> & { trace_id?: TraceId; parent?: RemoteParent };

export type TraceFn<Ctx extends OpContext> = {
  <S, E, Args extends unknown[], R extends AnyResult | Promise<AnyResult>>(
    line: number,
    name: string,
    op: Op<Ctx, Args, S, E, R>,
    ...args: Args
  ): R;
  <S, E, Args extends unknown[], R extends AnyResult | Promise<AnyResult>>(
    line: number,
    name: string,
    overrides: TraceOverrides<Ctx['userCtx']>,
    op: Op<Ctx, Args, S, E, R>,
    ...args: Args
  ): R;
  <R>(line: number, name: string, fn: (ctx: SpanContext<Ctx>) => R): R;
  <R>(line: number, name: string, overrides: TraceOverrides<Ctx['userCtx']>, fn: (ctx: SpanContext<Ctx>) => R): R;
  <S, E, Args extends unknown[], R extends AnyResult | Promise<AnyResult>>(
    name: string,
    op: Op<Ctx, Args, S, E, R>,
    ...args: Args
  ): R;
  <S, E, Args extends unknown[], R extends AnyResult | Promise<AnyResult>>(
    name: string,
    overrides: TraceOverrides<Ctx['userCtx']>,
    op: Op<Ctx, Args, S, E, R>,
    ...args: Args
  ): R;
  <R>(name: string, fn: (ctx: SpanContext<Ctx>) => R): R;
  <R>(name: string, overrides: TraceOverrides<Ctx['userCtx']>, fn: (ctx: SpanContext<Ctx>) => R): R;
};

//#region smoo/lmao!n/tracer-architecture #contract
export abstract class Tracer<B extends OpContextBinding = OpContextBinding> implements TracerLifecycleHooks<
  B['logBinding']['logSchema']
> {
  private readonly logBinding: LogBinding<B['logBinding']['logSchema']>;
  private readonly SpanContextClass: SpanContextClass<OpContextOf<B>>;
  private readonly physicalLayoutPlan: PhysicalLayoutPlan<B['logBinding']['logSchema'], OpContextOf<B>>;
  private readonly rootFnCallsitePlan: CallsitePlan<B['logBinding']['logSchema'], OpContextOf<B>>;
  private readonly flagEvaluator: FlagEvaluator<OpContextOf<B>>;
  private readonly ctxDefaults: Record<string, unknown>;
  private readonly requiredCtxKeys: readonly string[];
  private readonly deps: Record<string, unknown>;
  private readonly createTraceRoot: TraceRootFactory<B['logBinding']['logSchema']>;

  readonly bufferStrategy: BufferStrategy<B['logBinding']['logSchema']>;

  constructor(binding: B, options: TracerOptions<B['logBinding']['logSchema']>) {
    this.logBinding = binding.logBinding;
    this.bufferStrategy = options.bufferStrategy;
    this.ctxDefaults = binding.ctxDefaults ?? EMPTY_SCOPE;
    const userContextKeys = Object.keys(this.ctxDefaults).sort();
    const requiredCtxKeys: string[] = [];
    for (const key of userContextKeys) {
      if (this.ctxDefaults[key] === null) requiredCtxKeys.push(key);
    }
    this.requiredCtxKeys = requiredCtxKeys;
    this.deps = binding.deps ?? EMPTY_SCOPE;
    this.flagEvaluator = this._createFlagEvaluator(binding.flags, options.flagEvaluator);
    this.createTraceRoot = options.createTraceRoot;

    this.SpanContextClass = createSpanContextClass<OpContextOf<B>>(
      binding.logBinding.logSchema,
      binding.logBinding,
      undefined,
      userContextKeys,
    );
    this.physicalLayoutPlan = getPhysicalLayoutPlan(
      getSpanBufferClass(binding.logBinding.logSchema),
      0,
      this.SpanContextClass,
      undefined,
      userContextKeys.join('\u0000'),
    );
    const rootMetadata = Object.freeze({
      ...createOpMetadata('root', 'tracer', 'runtime', 'unknown', 0),
      _physicalLayoutPlan: this.physicalLayoutPlan,
    });
    this.rootFnCallsitePlan = sealCallsitePlan(this.physicalLayoutPlan, rootMetadata);

    this.trace = this.trace.bind(this);
    this.trace_op = this.trace_op.bind(this);
    this.trace_fn = this.trace_fn.bind(this);
    this.flush = this.flush.bind(this);
  }

  getFlagEvaluatorForContext(): FlagEvaluator<OpContextOf<B>> {
    return this.flagEvaluator;
  }

  private _createFlagEvaluator(
    flags: B['flags'],
    evaluator: FlagEvaluator<OpContext> | undefined,
  ): FlagEvaluator<OpContextOf<B>> {
    const delegate = evaluator ?? new InMemoryFlagEvaluator<OpContextOf<B>>(flags);
    const boundEvaluator: FlagEvaluator<OpContextOf<B>> = {
      getSync: (ctx, flag) => delegate.getSync(ctx, flag),
      getAsync: (ctx, flag) => delegate.getAsync(ctx, flag),
      forContext: (ctx) => createFeatureFlagEvaluator<OpContextOf<B>>(flags, ctx, boundEvaluator),
    };
    return boundEvaluator;
  }

  abstract onTraceStart(rootBuffer: SpanBuffer<B['logBinding']['logSchema']>): void;
  abstract onTraceEnd(rootBuffer: SpanBuffer<B['logBinding']['logSchema']>): void;
  abstract onSpanStart(childBuffer: SpanBuffer<B['logBinding']['logSchema']>): void;
  abstract onSpanEnd(childBuffer: SpanBuffer<B['logBinding']['logSchema']>): void;
  abstract onStatsWillResetFor(buffer: SpanBuffer<B['logBinding']['logSchema']>): void;

  async flush(): Promise<void> {
    // Default no-op - subclasses override if needed
  }

  //#region smoo/lmao!n/tracer-architecture.trace-overloads
  trace<S, E, Args extends unknown[], R extends AnyResult | Promise<AnyResult>>(
    line: number,
    name: string,
    op: Op<OpContextOf<B>, Args, S, E, R>,
    ...args: Args
  ): R;
  trace<S, E, Args extends unknown[], R extends AnyResult | Promise<AnyResult>>(
    line: number,
    name: string,
    overrides: TraceOverrides<OpContextOf<B>['userCtx']>,
    op: Op<OpContextOf<B>, Args, S, E, R>,
    ...args: Args
  ): R;
  trace<R>(line: number, name: string, fn: (ctx: SpanContext<OpContextOf<B>>) => R): R;
  trace<R>(
    line: number,
    name: string,
    overrides: TraceOverrides<OpContextOf<B>['userCtx']>,
    fn: (ctx: SpanContext<OpContextOf<B>>) => R,
  ): R;
  trace<S, E, Args extends unknown[], R extends AnyResult | Promise<AnyResult>>(
    name: string,
    op: Op<OpContextOf<B>, Args, S, E, R>,
    ...args: Args
  ): R;
  trace<S, E, Args extends unknown[], R extends AnyResult | Promise<AnyResult>>(
    name: string,
    overrides: TraceOverrides<OpContextOf<B>['userCtx']>,
    op: Op<OpContextOf<B>, Args, S, E, R>,
    ...args: Args
  ): R;
  trace<R>(name: string, fn: (ctx: SpanContext<OpContextOf<B>>) => R): R;
  trace<R>(
    name: string,
    overrides: TraceOverrides<OpContextOf<B>['userCtx']>,
    fn: (ctx: SpanContext<OpContextOf<B>>) => R,
  ): R;
  trace(...args: [number | string, ...unknown[]]): unknown {
    const len = args.length;
    if (len === 0) throw new Error('trace() requires at least 1 argument');

    const firstArg = args[0];
    const hasLine = typeof firstArg === 'number';
    const line = hasLine ? firstArg : 0;

    const nameIdx = hasLine ? 1 : 0;
    const name = args[nameIdx];
    if (typeof name !== 'string') {
      throw new Error('trace() requires a trace name string');
    }

    const nextIdx = nameIdx + 1;
    const nextArg = args[nextIdx];
    const hasOverrides = isTraceOverridesArg(nextArg);

    const overrides = hasOverrides ? nextArg : EMPTY_SCOPE;
    const fnIdx = nextIdx + (hasOverrides ? 1 : 0);
    const fnOrOp = args[fnIdx];
    const argCount = len - fnIdx - 1;

    if (fnOrOp instanceof Op) {
      const ctx = this._createRootContext(line, name, overrides, fnOrOp.callsitePlan);
      switch (argCount) {
        case 0:
          return executeRootOp0(this, ctx, fnOrOp.fn);
        case 1:
          return executeRootOp1(this, ctx, fnOrOp.fn, args[fnIdx + 1]);
        case 2:
          return executeRootOp2(this, ctx, fnOrOp.fn, args[fnIdx + 1], args[fnIdx + 2]);
        case 3:
          return executeRootOp3(this, ctx, fnOrOp.fn, args[fnIdx + 1], args[fnIdx + 2], args[fnIdx + 3]);
        case 4:
          return executeRootResult(this, ctx, (c) =>
            fnOrOp.fn(c, args[fnIdx + 1], args[fnIdx + 2], args[fnIdx + 3], args[fnIdx + 4]),
          );
        case 5:
          return executeRootResult(this, ctx, (c) =>
            fnOrOp.fn(c, args[fnIdx + 1], args[fnIdx + 2], args[fnIdx + 3], args[fnIdx + 4], args[fnIdx + 5]),
          );
        case 6:
          return executeRootResult(this, ctx, (c) =>
            fnOrOp.fn(
              c,
              args[fnIdx + 1],
              args[fnIdx + 2],
              args[fnIdx + 3],
              args[fnIdx + 4],
              args[fnIdx + 5],
              args[fnIdx + 6],
            ),
          );
        case 7:
          return executeRootResult(this, ctx, (c) =>
            fnOrOp.fn(
              c,
              args[fnIdx + 1],
              args[fnIdx + 2],
              args[fnIdx + 3],
              args[fnIdx + 4],
              args[fnIdx + 5],
              args[fnIdx + 6],
              args[fnIdx + 7],
            ),
          );
        case 8:
          return executeRootResult(this, ctx, (c) =>
            fnOrOp.fn(
              c,
              args[fnIdx + 1],
              args[fnIdx + 2],
              args[fnIdx + 3],
              args[fnIdx + 4],
              args[fnIdx + 5],
              args[fnIdx + 6],
              args[fnIdx + 7],
              args[fnIdx + 8],
            ),
          );
        default:
          throw new Error(`trace() supports up to 8 op arguments, got ${argCount}`);
      }
    }

    if (argCount > 0) {
      throw new Error('trace() with inline function does not accept additional arguments');
    }
    if (!isTraceFn<OpContextOf<B>>(fnOrOp)) {
      throw new Error('trace() requires an Op or function callback');
    }
    return this._trace_fn(line, name, overrides, fnOrOp);
  }
  //#endregion smoo/lmao!n/tracer-architecture.trace-overloads

  private _trace_op<S, E, Args extends unknown[]>(
    line: number,
    name: string,
    overrides: Record<string, unknown>,
    op: Op<OpContextOf<B>, Args, S, E>,
    ...opArgs: Args
  ): Result<S, E> | Promise<Result<S, E>> {
    if (
      op.callsitePlan.schema !== this.logBinding.logSchema ||
      typeof op.callsitePlan.SpanContextClass !== 'function'
    ) {
      throw new TypeError('Op physical layout plan does not match this tracer context');
    }
    const ctx = this._createRootContext(line, name, overrides, op.callsitePlan);
    return executeRootResult(this, ctx, (c) => op.fn(c, ...opArgs));
  }

  private _trace_fn<R>(
    line: number,
    name: string,
    overrides: Record<string, unknown>,
    fn: (ctx: SpanContext<OpContextOf<B>>) => Promise<R>,
  ): Promise<R>;
  private _trace_fn<R>(
    line: number,
    name: string,
    overrides: Record<string, unknown>,
    fn: (ctx: SpanContext<OpContextOf<B>>) => R,
  ): R;
  private _trace_fn(
    line: number,
    name: string,
    overrides: Record<string, unknown>,
    fn: (ctx: SpanContext<OpContextOf<B>>) => unknown,
  ): unknown {
    const ctx = this._createRootContext(line, name, overrides, this.rootFnCallsitePlan);
    return executeRootUnknown(this, ctx, fn);
  }

  trace_op<S, E, Args extends unknown[]>(
    line: number,
    name: string,
    overrides: TraceOverrides<OpContextOf<B>['userCtx']>,
    op: Op<OpContextOf<B>, Args, S, E>,
    ...opArgs: Args
  ): Result<S, E> | Promise<Result<S, E>> {
    return this._trace_op(line, name, overrides, op, ...opArgs);
  }

  trace_fn<R>(
    line: number,
    name: string,
    overrides: TraceOverrides<OpContextOf<B>['userCtx']>,
    fn: (ctx: SpanContext<OpContextOf<B>>) => Promise<R>,
  ): Promise<R>;
  trace_fn<R>(
    line: number,
    name: string,
    overrides: TraceOverrides<OpContextOf<B>['userCtx']>,
    fn: (ctx: SpanContext<OpContextOf<B>>) => R,
  ): R;
  trace_fn(
    line: number,
    name: string,
    overrides: TraceOverrides<OpContextOf<B>['userCtx']>,
    fn: (ctx: SpanContext<OpContextOf<B>>) => unknown,
  ): unknown {
    return this._trace_fn(line, name, overrides, fn);
  }

  private _createRootContext(
    _line: number,
    name: string,
    overrides: Record<string, unknown>,
    callsitePlan: CallsitePlan<B['logBinding']['logSchema'], OpContextOf<B>>,
  ): SpanContextInstance<OpContextOf<B>> {
    let traceId: TraceId;
    let parent: RemoteParent | undefined;

    if (overrides === EMPTY_SCOPE && this.requiredCtxKeys.length === 0) {
      traceId = generateTraceId();
    } else {
      const rawTraceId = overrides.trace_id;
      traceId = isValidTraceId(rawTraceId) ? rawTraceId : generateTraceId();
      if (this.requiredCtxKeys.length > 0) {
        validateRequiredUserContext(this.requiredCtxKeys, overrides);
      }
      const rawParent = overrides.parent;
      if (isRemoteParent(rawParent)) {
        parent = rawParent;
      } else if (rawParent !== undefined) {
        throw new TypeError('trace parent must be { thread_id: nonzero u64 bigint, span_id: nonzero u32 number }');
      }
    }

    const schema = callsitePlan.schema;
    const traceRoot = this.createTraceRoot(traceId, this, parent);
    const buffer = this.bufferStrategy.createSpanBuffer(
      schema,
      traceRoot,
      callsitePlan.metadata,
      callsitePlan.capacityTier,
      callsitePlan.SpanBufferClass,
    );
    buffer._appenders.writeSpanStart(buffer, name);

    return new callsitePlan.SpanContextClass(
      buffer,
      schema,
      callsitePlan,
      this.ctxDefaults,
      overrides,
      this.deps,
      this.flagEvaluator,
    );
  }
}
//#endregion smoo/lmao!n/tracer-architecture
