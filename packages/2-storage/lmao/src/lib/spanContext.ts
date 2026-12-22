/**
 * SpanContext - Context provided to op functions during span execution
 *
 * Per specs/lmao/01c_context_flow_and_op_wrappers.md and specs/lmao/01l_op_context_pattern.md:
 * - SpanContext combines built-in properties with user-extensible Extra
 * - Uses capability-specialized classes and frozen CallsitePlan dispatch
 * - Child spans inherit scoped attributes from parents
 *
 * Arity-specialized execution helpers live in `./span-context/`:
 * - `lifecycle.ts`: fixed-row span-start / span-retry / span-end writers
 * - `retry.ts`: retry trigger classification and backoff calculation
 * - `auto-execution.ts`: sync-first `spanAuto0..spanAuto8` execution
 * - `async-execution.ts`: `spanSync0` and sync-first `span0..span8` Promise execution
 */

import type { TagWriter, WriterState } from './codegen/fixedPositionWriterGenerator.js';
import {
  createSpanLogger as createSpanLoggerFromGenerator,
  type FluentLogEntry,
  type ScopeUpdate,
  type SpanLoggerImpl,
} from './codegen/spanLoggerGenerator.js';
import { Blocked, type BlockedConfig } from './errors/Blocked.js';
import { Op } from './op.js';
import type { OpContext, SpanContext, SpanFn, SpanLogger, SpanSyncFn } from './opContext/types.js';
import type { CallsitePlan, PhysicalLayoutPlan } from './physicalLayoutPlan.js';
import { resolveMessage } from './resolveMessage.js';
import type { ErrResult, OkResult, Result } from './result.js';
import {
  RUNTIME_HINT_DEPS,
  RUNTIME_HINT_FF,
  RUNTIME_HINT_FULL_CAPABILITIES,
  RUNTIME_HINT_LOG,
  RUNTIME_HINT_RESULT,
  RUNTIME_HINT_SCOPE,
  RUNTIME_HINT_SPAN,
  RUNTIME_HINT_TAG,
} from './runtimeHint.js';
import type { FeatureFlagEvaluator, FlagEvaluator, InferFeatureFlagsWithContext } from './schema/evaluator.js';
import { ENTRY_TYPE_SPAN_EXCEPTION } from './schema/systemSchema.js';
import type { InferSchema, LogSchema } from './schema/types.js';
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
} from './span-context/async-execution.js';
import {
  runSpanAuto0,
  runSpanAuto1,
  runSpanAuto2,
  runSpanAuto3,
  runSpanAuto4,
  runSpanAuto5,
  runSpanAuto6,
  runSpanAuto7,
  runSpanAuto8,
} from './span-context/auto-execution.js';
import { writeSpanEndBuffer, writeSpanEndEntry, writeSpanStartBuffer } from './span-context/lifecycle.js';
import { thrownEvidence, thrownMessage } from './thrownValue.js';
import { extractSpanIdentity } from './traceId.js';
import type { AnySpanBuffer, LogBinding, SpanBuffer } from './types.js';
import { isThreadSpanView } from './wasm/threadSpanView.js';

// =============================================================================
// SpanContext Symbol Marker
// =============================================================================

export const SPAN_CONTEXT_MARKER = Symbol.for('lmao.SpanContext');

// =============================================================================
// Type Exports
// =============================================================================

//#region smoo/lmao!n/codegen-spanlogger.ff
export type SpanLoggerInternal<T extends LogSchema> = SpanLoggerImpl<T> & {
  ffAccess(flagName: string, value: unknown): void;
  ffUsage(flagName: string, context?: Record<string, unknown>): FluentLogEntry<T>;
};
//#endregion smoo/lmao!n/codegen-spanlogger.ff

type SpanDispatchFn<Ctx extends OpContext, Args extends unknown[] = unknown[], S = unknown, E = unknown> = (
  ctx: SpanContext<Ctx>,
  ...args: Args
) => Result<S, E> | Promise<Result<S, E>>;

function isOpLike(value: unknown): value is Op<OpContext, unknown[], unknown, unknown> {
  if (value instanceof Op) return true;
  return (
    typeof value === 'object' &&
    value !== null &&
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

function isOpInstance<Ctx extends OpContext, S = unknown, E = unknown>(
  value: unknown,
): value is Op<Ctx, unknown[], S, E> {
  return value instanceof Op || isOpLike(value);
}

function isSpanDispatchFn<Ctx extends OpContext, S = unknown, E = unknown>(
  value: unknown,
): value is SpanDispatchFn<Ctx, unknown[], S, E> {
  return typeof value === 'function';
}

function isContextRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

function ensureContextCarrier(value: unknown, self: object): object {
  if (value === self) return self;
  if (!isContextRecord(value)) {
    throw new TypeError('Callsite plan created an invalid child span context');
  }
  return value;
}

function requireStringArg(value: unknown, label: string): string {
  if (typeof value !== 'string') {
    throw new TypeError(`${label} must be a string`);
  }
  return value;
}

function createBoundSpanFn<Ctx extends OpContext>(host: SpanContextInstance<Ctx>): SpanFn<Ctx> {
  const span: SpanFn<Ctx> = function span(
    nameOrLine: string | number,
    _arg1?: unknown,
    _arg2?: unknown,
    _arg3?: unknown,
    _arg4?: unknown,
    _arg5?: unknown,
    _arg6?: unknown,
    _arg7?: unknown,
    _arg8?: unknown,
    _arg9?: unknown,
    _arg10?: unknown,
    _arg11?: unknown,
  ): Promise<Result<unknown, unknown>> {
    const len = arguments.length;
    // Fast register paths for the dominant 0..2-arg Op callsites (zero arguments[] indexing, zero escape)
    if (typeof nameOrLine === 'string' && isOpInstance<Ctx>(_arg1)) {
      const plan = _arg1.callsitePlan;
      const rawCtx = plan.newCtx0(host);
      const childCtx = rawCtx === host ? host : ensureContextCarrier(rawCtx, host);
      if (len === 2) return runSpan0(host, 0, nameOrLine, childCtx, plan, _arg1.fn);
      if (len === 3) return runSpan1(host, 0, nameOrLine, childCtx, plan, _arg1.fn, _arg2);
      if (len === 4) return runSpan2(host, 0, nameOrLine, childCtx, plan, _arg1.fn, _arg2, _arg3);
    }
    if (typeof nameOrLine === 'number' && typeof _arg1 === 'string' && isOpInstance<Ctx>(_arg2)) {
      const plan = _arg2.callsitePlan;
      const rawCtx = plan.newCtx0(host);
      const childCtx = rawCtx === host ? host : ensureContextCarrier(rawCtx, host);
      if (len === 3) return runSpan0(host, nameOrLine, _arg1, childCtx, plan, _arg2.fn);
      if (len === 4) return runSpan1(host, nameOrLine, _arg1, childCtx, plan, _arg2.fn, _arg3);
      if (len === 5) return runSpan2(host, nameOrLine, _arg1, childCtx, plan, _arg2.fn, _arg3, _arg4);
    }
    const hasLine = typeof nameOrLine === 'number';
    const spanLine = hasLine ? nameOrLine : 0;
    const spanName = hasLine ? requireStringArg(_arg1, 'span name') : nameOrLine;

    const checkIdx = hasLine ? 2 : 1;
    const maybeOverrides = arguments[checkIdx];
    const hasOverrides =
      typeof maybeOverrides === 'object' &&
      maybeOverrides !== null &&
      !(maybeOverrides instanceof Op) &&
      !isOpLike(maybeOverrides);

    const fnIdx = checkIdx + (hasOverrides ? 1 : 0);
    const targetCandidate = arguments[fnIdx];
    let targetPlan: CallsitePlan<Ctx['logSchema'], Ctx>;
    let targetFn: SpanDispatchFn<Ctx>;
    if (isOpInstance<Ctx>(targetCandidate)) {
      targetPlan = targetCandidate.callsitePlan;
      targetFn = targetCandidate.fn;
    } else if (isSpanDispatchFn<Ctx>(targetCandidate)) {
      targetPlan = host._physicalLayoutPlan;
      targetFn = targetCandidate;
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
        return runSpan1(host, spanLine, spanName, childCtx, targetPlan, targetFn, arguments[fnIdx + 1]);
      case 2:
        return runSpan2(
          host,
          spanLine,
          spanName,
          childCtx,
          targetPlan,
          targetFn,
          arguments[fnIdx + 1],
          arguments[fnIdx + 2],
        );
      case 3:
        return runSpan3(
          host,
          spanLine,
          spanName,
          childCtx,
          targetPlan,
          targetFn,
          arguments[fnIdx + 1],
          arguments[fnIdx + 2],
          arguments[fnIdx + 3],
        );
      case 4:
        return runSpan4(
          host,
          spanLine,
          spanName,
          childCtx,
          targetPlan,
          targetFn,
          arguments[fnIdx + 1],
          arguments[fnIdx + 2],
          arguments[fnIdx + 3],
          arguments[fnIdx + 4],
        );
      case 5:
        return runSpan5(
          host,
          spanLine,
          spanName,
          childCtx,
          targetPlan,
          targetFn,
          arguments[fnIdx + 1],
          arguments[fnIdx + 2],
          arguments[fnIdx + 3],
          arguments[fnIdx + 4],
          arguments[fnIdx + 5],
        );
      case 6:
        return runSpan6(
          host,
          spanLine,
          spanName,
          childCtx,
          targetPlan,
          targetFn,
          arguments[fnIdx + 1],
          arguments[fnIdx + 2],
          arguments[fnIdx + 3],
          arguments[fnIdx + 4],
          arguments[fnIdx + 5],
          arguments[fnIdx + 6],
        );
      case 7:
        return runSpan7(
          host,
          spanLine,
          spanName,
          childCtx,
          targetPlan,
          targetFn,
          arguments[fnIdx + 1],
          arguments[fnIdx + 2],
          arguments[fnIdx + 3],
          arguments[fnIdx + 4],
          arguments[fnIdx + 5],
          arguments[fnIdx + 6],
          arguments[fnIdx + 7],
        );
      case 8:
        return runSpan8(
          host,
          spanLine,
          spanName,
          childCtx,
          targetPlan,
          targetFn,
          arguments[fnIdx + 1],
          arguments[fnIdx + 2],
          arguments[fnIdx + 3],
          arguments[fnIdx + 4],
          arguments[fnIdx + 5],
          arguments[fnIdx + 6],
          arguments[fnIdx + 7],
          arguments[fnIdx + 8],
        );
      default:
        throw new Error(`span() supports up to 8 arguments, got ${argCount}`);
    }
  };
  return span;
}

function createBoundSpanSyncFn<Ctx extends OpContext>(host: SpanContextInstance<Ctx>): SpanSyncFn<Ctx> {
  return function spanSync<S, E>(
    name: string,
    opOrFn: Op<Ctx, [], S, E> | ((ctx: SpanContext<Ctx>) => Result<S, E>),
  ): Result<S, E> {
    let targetPlan: CallsitePlan<Ctx['logSchema'], Ctx>;
    let targetFn: (ctx: SpanContext<Ctx>) => Result<S, E> | Promise<Result<S, E>>;
    const candidate: unknown = opOrFn;
    if (isOpInstance<Ctx, S, E>(candidate)) {
      targetPlan = candidate.callsitePlan;
      targetFn = candidate.fn;
    } else if (isSpanDispatchFn<Ctx, S, E>(candidate)) {
      targetPlan = host._physicalLayoutPlan;
      targetFn = candidate;
    } else {
      throw new TypeError('span() expects an Op or function');
    }
    const rawCtx = targetPlan.newCtx0(host);
    const childCtx = rawCtx === host ? host : ensureContextCarrier(rawCtx, host);
    return runSpanSync0(host, 0, name, childCtx, targetPlan, targetFn);
  };
}

export function writeSpanStart<T extends LogSchema>(buffer: SpanBuffer<T>, spanName: string): void {
  writeSpanStartBuffer(buffer, spanName);
}

/** Create a SpanLogger bound to an existing SpanContext writer state. */
export function createSpanLogger<T extends LogSchema>(schema: T, state: WriterState): SpanLoggerImpl<T> {
  return createSpanLoggerFromGenerator(schema, state);
}

export function writeSpanEnd<T extends LogSchema, S, E>(buffer: SpanBuffer<T>, result: Result<S, E>): void {
  writeSpanEndBuffer(buffer, result);
}

// =============================================================================
// SpanContext Class Types
// =============================================================================

//#region smoo/lmao!n/spancontext-type
export type SpanContextClass<Ctx extends OpContext = OpContext> = new (
  buffer: SpanBuffer<Ctx['logSchema']>,
  schema: Ctx['logSchema'],
  callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
  contextSource?: Record<string, unknown>,
  contextOverrides?: Record<string, unknown>,
  deps?: Record<string, unknown>,
  ffSource?: FlagEvaluator<Ctx> | (FeatureFlagEvaluator<Ctx> & InferFeatureFlagsWithContext<Ctx>),
) => SpanContextInstance<Ctx>;

export type SpanContextInstance<Ctx extends OpContext> = SpanContext<Ctx> &
  WriterState & {
    _spanBuffer: SpanBuffer<Ctx['logSchema']>;
    _schema: Ctx['logSchema'];
    _spanLogger: SpanLoggerImpl<Ctx['logSchema']>;
    _logBinding: LogBinding;
    _physicalLayoutPlan: CallsitePlan<Ctx['logSchema'], Ctx>;

    // Internal methods
    _newCtx0(): object;
    _newCtx1(overrides: object): object;
    _spanPre(
      childCtx: object,
      line: number,
      name: string | number,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
    ): SpanContextInstance<Ctx>;
    _spanException(buffer: SpanBuffer<Ctx['logSchema']>, error: unknown): void;
    _onSpanStart(buffer: SpanBuffer<Ctx['logSchema']>): void;
    _onSpanEnd(buffer: SpanBuffer<Ctx['logSchema']>): void;

    spanSync0<S, E>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (ctx: SpanContext<Ctx>) => Result<S, E> | Promise<Result<S, E>>,
    ): Result<S, E>;
    span0<S, E>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (ctx: SpanContext<Ctx>) => Result<S, E> | Promise<Result<S, E>>,
    ): Promise<Result<S, E>>;
    span1<S, E, A1>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (ctx: SpanContext<Ctx>, a1: A1) => Result<S, E> | Promise<Result<S, E>>,
      a1: A1,
    ): Promise<Result<S, E>>;
    span2<S, E, A1, A2>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (ctx: SpanContext<Ctx>, a1: A1, a2: A2) => Result<S, E> | Promise<Result<S, E>>,
      a1: A1,
      a2: A2,
    ): Promise<Result<S, E>>;
    span3<S, E, A1, A2, A3>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (ctx: SpanContext<Ctx>, a1: A1, a2: A2, a3: A3) => Result<S, E> | Promise<Result<S, E>>,
      a1: A1,
      a2: A2,
      a3: A3,
    ): Promise<Result<S, E>>;
    span4<S, E, A1, A2, A3, A4>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (ctx: SpanContext<Ctx>, a1: A1, a2: A2, a3: A3, a4: A4) => Result<S, E> | Promise<Result<S, E>>,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
    ): Promise<Result<S, E>>;
    span5<S, E, A1, A2, A3, A4, A5>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (ctx: SpanContext<Ctx>, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5) => Result<S, E> | Promise<Result<S, E>>,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
      a5: A5,
    ): Promise<Result<S, E>>;
    span6<S, E, A1, A2, A3, A4, A5, A6>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (
        ctx: SpanContext<Ctx>,
        a1: A1,
        a2: A2,
        a3: A3,
        a4: A4,
        a5: A5,
        a6: A6,
      ) => Result<S, E> | Promise<Result<S, E>>,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
      a5: A5,
      a6: A6,
    ): Promise<Result<S, E>>;
    span7<S, E, A1, A2, A3, A4, A5, A6, A7>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (
        ctx: SpanContext<Ctx>,
        a1: A1,
        a2: A2,
        a3: A3,
        a4: A4,
        a5: A5,
        a6: A6,
        a7: A7,
      ) => Result<S, E> | Promise<Result<S, E>>,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
      a5: A5,
      a6: A6,
      a7: A7,
    ): Promise<Result<S, E>>;
    span8<S, E, A1, A2, A3, A4, A5, A6, A7, A8>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (
        ctx: SpanContext<Ctx>,
        a1: A1,
        a2: A2,
        a3: A3,
        a4: A4,
        a5: A5,
        a6: A6,
        a7: A7,
        a8: A8,
      ) => Result<S, E, Ctx['logSchema']> | Promise<Result<S, E, Ctx['logSchema']>>,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
      a5: A5,
      a6: A6,
      a7: A7,
      a8: A8,
    ): Promise<Result<S, E, Ctx['logSchema']>>;
  };
//#endregion smoo/lmao!n/spancontext-type

// =============================================================================
// SpanContext Class Factory
// =============================================================================

const spanContextClassCaches = new WeakMap<LogBinding, Map<string, unknown>>();

function isSpanContextClass<Ctx extends OpContext>(value: unknown): value is SpanContextClass<Ctx> {
  return typeof value === 'function';
}

export function isPhysicalLayoutPlanForContext<Ctx extends OpContext>(
  value: unknown,
  schema: Ctx['logSchema'],
): value is PhysicalLayoutPlan<Ctx['logSchema'], Ctx> {
  return (
    typeof value === 'object' &&
    value !== null &&
    'schema' in value &&
    value.schema === schema &&
    'SpanContextClass' in value &&
    isSpanContextClass<Ctx>(value.SpanContextClass)
  );
}

function isFlagEvaluatorForContext<Ctx extends OpContext>(value: unknown): value is FlagEvaluator<Ctx> {
  return typeof value === 'object' && value !== null && 'forContext' in value && typeof value.forContext === 'function';
}

export function createSpanContextClass<Ctx extends OpContext>(
  _schemaOnly: Ctx['logSchema'],
  logBinding: LogBinding,
  capabilities = RUNTIME_HINT_FULL_CAPABILITIES,
  userContextKeys: readonly string[] = [],
): SpanContextClass<Ctx> {
  const canonicalUserContextKeys = [...userContextKeys].sort();
  const userKeyCount = canonicalUserContextKeys.length;
  const layoutKey = canonicalUserContextKeys.join('\u0000');
  const cacheKey = `${capabilities}:${layoutKey}`;
  let cache = spanContextClassCaches.get(logBinding);
  if (!cache) {
    cache = new Map();
    spanContextClassCaches.set(logBinding, cache);
  }
  const cached = cache.get(cacheKey);
  if (isSpanContextClass<Ctx>(cached)) return cached;

  const hasTag = (capabilities & RUNTIME_HINT_TAG) !== 0;
  const hasLog = (capabilities & RUNTIME_HINT_LOG) !== 0;
  const hasFf = (capabilities & RUNTIME_HINT_FF) !== 0;
  const hasSpan = (capabilities & RUNTIME_HINT_SPAN) !== 0;
  const hasResult = (capabilities & RUNTIME_HINT_RESULT) !== 0;
  const hasScope = (capabilities & RUNTIME_HINT_SCOPE) !== 0;
  const hasDeps = (capabilities & RUNTIME_HINT_DEPS) !== 0;
  const needsLogger = hasLog || hasFf || hasScope;

  class SpanContextImpl implements WriterState {
    declare readonly _spanBuffer: SpanBuffer<Ctx['logSchema']>;
    declare _buffer: AnySpanBuffer;
    declare readonly _appendLogEntry: WriterState['_appendLogEntry'];
    declare _schema: Ctx['logSchema'];
    declare _spanLogger: SpanLoggerImpl<Ctx['logSchema']>;
    declare _logBinding: LogBinding<Ctx['logSchema']>;
    declare _physicalLayoutPlan: CallsitePlan<Ctx['logSchema'], Ctx>;

    declare tag: TagWriter<Ctx['logSchema']>;
    declare log: SpanLogger<Ctx['logSchema']>;
    declare ff: FeatureFlagEvaluator<Ctx> & InferFeatureFlagsWithContext<Ctx>;
    declare deps: Record<string, unknown>;

    [key: string]: unknown;

    declare setScope: (attributes: ScopeUpdate<Ctx['logSchema']> | null) => void;
    declare ok: <V>(value: V) => OkResult<V, Ctx['logSchema']>;
    declare err: <E>(error: E) => ErrResult<E, Ctx['logSchema']>;
    declare span: SpanFn<Ctx>;
    declare spanSync: SpanSyncFn<Ctx>;

    constructor(
      buffer: SpanBuffer<Ctx['logSchema']>,
      schema: Ctx['logSchema'],
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      contextSource?: Record<string, unknown>,
      contextOverrides?: Record<string, unknown>,
      deps?: Record<string, unknown>,
      ffSource?: FlagEvaluator<Ctx> | (FeatureFlagEvaluator<Ctx> & InferFeatureFlagsWithContext<Ctx>),
    ) {
      //#region smoo/lmao!n/codegen-destructured-context
      this._spanBuffer = buffer;
      this._buffer = buffer;
      this._appendLogEntry = buffer._appendLogEntry;
      this._schema = schema;
      this._logBinding = logBinding;
      this._physicalLayoutPlan = callsitePlan;

      const spanLogger = needsLogger ? callsitePlan.newSpanLogger?.(this) : undefined;
      if (needsLogger) {
        if (!spanLogger) throw new TypeError('SpanContext capability requires a logger');
        this._spanLogger = spanLogger;
      }
      if (hasTag) {
        const tag = callsitePlan.newTagWriter?.(this);
        if (!tag) throw new TypeError('SpanContext tag capability requires a tag writer');
        this.tag = tag;
      }
      if (hasLog && spanLogger) this.log = spanLogger;
      if (hasDeps) this.deps = deps ?? {};
      if (hasFf && ffSource) this.ff = ffSource.forContext(this);

      if (userKeyCount > 0) {
        if (contextOverrides === undefined) {
          for (let i = 0; i < userKeyCount; i++) {
            const key = canonicalUserContextKeys[i];
            if (key === undefined) continue;
            this[key] = contextSource?.[key];
          }
        } else {
          for (let i = 0; i < userKeyCount; i++) {
            const key = canonicalUserContextKeys[i];
            if (key === undefined) continue;
            let value = contextSource?.[key];
            if (Object.prototype.propertyIsEnumerable.call(contextOverrides, key)) {
              const overrideValue = contextOverrides[key];
              if (overrideValue !== undefined) value = overrideValue;
            }
            this[key] = value;
          }
        }
      }

      if (hasScope) {
        if (!spanLogger) throw new TypeError('SpanContext scope capability requires a logger');
        this.setScope = (attributes: ScopeUpdate<Ctx['logSchema']> | null): void => {
          const resolved = attributes ?? {};
          spanLogger._setScope(resolved);
          if (isThreadSpanView(this._spanBuffer)) {
            this._spanBuffer.syncScope(resolved);
          }
        };
      }

      if (hasResult) {
        const { OkClass, ErrClass } = callsitePlan;
        this.ok = <V>(value: V): OkResult<V, Ctx['logSchema']> => new OkClass<V>(value, this);
        this.err = <E>(error: E): ErrResult<E, Ctx['logSchema']> => {
          if (error instanceof Blocked && error.origin === undefined) {
            error.bindOrigin(extractSpanIdentity(this._spanBuffer));
          }
          return new ErrClass<E>(error, this);
        };
      }
      //#endregion smoo/lmao!n/codegen-destructured-context

      //#region smoo/lmao!n/context-flow-span-promise
      if (hasSpan) {
        this.span = createBoundSpanFn<Ctx>(this);
        this.spanSync = createBoundSpanSyncFn<Ctx>(this);
      }
      //#endregion smoo/lmao!n/context-flow-span-promise
    }

    get [SPAN_CONTEXT_MARKER](): true {
      return true;
    }

    get module(): import('./opContext/opTypes.js').OpMetadata {
      return this._spanBuffer._opMetadata;
    }

    get callee_package(): string {
      return this._spanBuffer._opMetadata.package_name;
    }

    get callee_file(): string {
      return this._spanBuffer._opMetadata.package_file;
    }

    get callee_line(): number {
      return this._spanBuffer.line_values[0];
    }

    get callee_git_sha(): string {
      return this._spanBuffer._opMetadata.git_sha;
    }

    get buffer(): SpanBuffer<Ctx['logSchema']> {
      return this._spanBuffer;
    }

    //#region smoo/lmao!n/op-context-tagged-errors.ctx-blocked
    get spanName(): string {
      const name = resolveMessage(this._spanBuffer, 0);
      if (name === undefined) throw new TypeError('Span context has no span-start name at row 0');
      return name;
    }

    get blocked(): (config?: BlockedConfig) => ErrResult<Blocked, Ctx['logSchema']> {
      return (config) => this.err(Blocked.service(this.spanName, config));
    }
    //#endregion smoo/lmao!n/op-context-tagged-errors.ctx-blocked
    //#region smoo/lmao!n/scope-attributes.read
    get scope(): Readonly<Partial<InferSchema<Ctx['logSchema']>>> {
      return this._spanBuffer._scopeValues;
    }
    //#endregion smoo/lmao!n/scope-attributes.read

    _appendWriterEntry(entryType: number): number {
      if (isThreadSpanView(this._buffer)) {
        return this._buffer.beginLog(entryType);
      }
      if (this._buffer._writeIndex >= this._buffer._capacity) {
        this._buffer = this._buffer.getOrCreateOverflow();
        this._spanLogger._prefillScopedAttributesOn(this._buffer);
      }
      const traceRoot = this._buffer._traceRoot;
      return this._appendLogEntry(traceRoot, this._buffer, entryType);
    }

    _onSpanStart(buffer: SpanBuffer<Ctx['logSchema']>): void {
      buffer._traceRoot.tracer.onSpanStart(buffer);
    }

    _onSpanEnd(buffer: SpanBuffer<Ctx['logSchema']>): void {
      buffer._traceRoot.tracer.onSpanEnd(buffer);
    }

    _newCtx0(): object {
      return ensureContextCarrier(this._physicalLayoutPlan.newCtx0(this), this);
    }

    _newCtx1(overrides: object): object {
      return ensureContextCarrier(this._physicalLayoutPlan.newCtx1(this, overrides), this);
    }

    //#region smoo/lmao!n/context-flow-child-span
    _spanPre(
      childCtx: object,
      line: number,
      name: string | number,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
    ): SpanContextInstance<Ctx> {
      const childSchema = callsitePlan.schema;
      const parentBuf = this._spanBuffer;
      const tracer = parentBuf._traceRoot.tracer;
      const childBuffer = tracer.bufferStrategy.createChildSpanBuffer(
        parentBuf,
        parentBuf._opMetadata,
        callsitePlan.metadata,
        callsitePlan.capacityTier,
        childSchema,
        callsitePlan.SpanBufferClass,
      );
      if (isThreadSpanView(childBuffer)) {
        childBuffer.pendingLine = line;
      }
      childBuffer._remapDescriptor = callsitePlan.remapDescriptor ?? undefined;
      childBuffer._appenders.writeSpanStart(childBuffer, name);
      childBuffer.line(0, line);

      let childFfSource:
        FlagEvaluator<Ctx> | (FeatureFlagEvaluator<Ctx> & InferFeatureFlagsWithContext<Ctx>) | undefined;
      if ((callsitePlan.capabilities & RUNTIME_HINT_FF) !== 0) {
        const rawFf = Object.hasOwn(this, 'ff') ? this.ff : tracer.getFlagEvaluatorForContext();
        if (!isFlagEvaluatorForContext<Ctx>(rawFf)) {
          throw new TypeError('Span context requires a context evaluator');
        }
        childFfSource = rawFf;
      }
      return new callsitePlan.SpanContextClass(
        childBuffer,
        childSchema,
        callsitePlan,
        isContextRecord(childCtx) ? childCtx : undefined,
        undefined,
        this.deps,
        childFfSource,
      );
    }
    //#endregion smoo/lmao!n/context-flow-child-span

    //#region smoo/lmao!n/lmao-entry-span-lifecycle-entry-types.exception
    _spanException(childBuffer: SpanBuffer<Ctx['logSchema']>, error: unknown): void {
      writeSpanEndEntry(childBuffer, ENTRY_TYPE_SPAN_EXCEPTION);
      childBuffer.message(1, thrownMessage(error));
      childBuffer.exception_stack(1, thrownEvidence(error));
    }
    //#endregion smoo/lmao!n/lmao-entry-span-lifecycle-entry-types.exception

    spanAuto0<S, E>(line: number, name: string, op: Op<Ctx, [], S, E>): Result<S, E> | Promise<Result<S, E>> {
      return runSpanAuto0(this, line, name, op);
    }

    spanAuto1<S, E, A1>(
      line: number,
      name: string,
      op: Op<Ctx, [A1], S, E>,
      a1: A1,
    ): Result<S, E> | Promise<Result<S, E>> {
      return runSpanAuto1(this, line, name, op, a1);
    }

    spanAuto2<S, E, A1, A2>(
      line: number,
      name: string,
      op: Op<Ctx, [A1, A2], S, E>,
      a1: A1,
      a2: A2,
    ): Result<S, E> | Promise<Result<S, E>> {
      return runSpanAuto2(this, line, name, op, a1, a2);
    }

    spanAuto3<S, E, A1, A2, A3>(
      line: number,
      name: string,
      op: Op<Ctx, [A1, A2, A3], S, E>,
      a1: A1,
      a2: A2,
      a3: A3,
    ): Result<S, E> | Promise<Result<S, E>> {
      return runSpanAuto3(this, line, name, op, a1, a2, a3);
    }

    spanAuto4<S, E, A1, A2, A3, A4>(
      line: number,
      name: string,
      op: Op<Ctx, [A1, A2, A3, A4], S, E>,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
    ): Result<S, E> | Promise<Result<S, E>> {
      return runSpanAuto4(this, line, name, op, a1, a2, a3, a4);
    }

    spanAuto5<S, E, A1, A2, A3, A4, A5>(
      line: number,
      name: string,
      op: Op<Ctx, [A1, A2, A3, A4, A5], S, E>,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
      a5: A5,
    ): Result<S, E> | Promise<Result<S, E>> {
      return runSpanAuto5(this, line, name, op, a1, a2, a3, a4, a5);
    }

    spanAuto6<S, E, A1, A2, A3, A4, A5, A6>(
      line: number,
      name: string,
      op: Op<Ctx, [A1, A2, A3, A4, A5, A6], S, E>,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
      a5: A5,
      a6: A6,
    ): Result<S, E> | Promise<Result<S, E>> {
      return runSpanAuto6(this, line, name, op, a1, a2, a3, a4, a5, a6);
    }

    spanAuto7<S, E, A1, A2, A3, A4, A5, A6, A7>(
      line: number,
      name: string,
      op: Op<Ctx, [A1, A2, A3, A4, A5, A6, A7], S, E>,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
      a5: A5,
      a6: A6,
      a7: A7,
    ): Result<S, E> | Promise<Result<S, E>> {
      return runSpanAuto7(this, line, name, op, a1, a2, a3, a4, a5, a6, a7);
    }

    spanAuto8<S, E, A1, A2, A3, A4, A5, A6, A7, A8>(
      line: number,
      name: string,
      op: Op<Ctx, [A1, A2, A3, A4, A5, A6, A7, A8], S, E>,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
      a5: A5,
      a6: A6,
      a7: A7,
      a8: A8,
    ): Result<S, E> | Promise<Result<S, E>> {
      return runSpanAuto8(this, line, name, op, a1, a2, a3, a4, a5, a6, a7, a8);
    }

    spanSync0<S, E>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (ctx: SpanContext<Ctx>) => Result<S, E> | Promise<Result<S, E>>,
    ): Result<S, E> {
      return runSpanSync0(this, line, name, childCtx, callsitePlan, fn);
    }

    span0<S, E>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (ctx: SpanContext<Ctx>) => Result<S, E> | Promise<Result<S, E>>,
    ): Promise<Result<S, E>> {
      return runSpan0(this, line, name, childCtx, callsitePlan, fn);
    }

    span1<S, E, A1>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (ctx: SpanContext<Ctx>, a1: A1) => Result<S, E> | Promise<Result<S, E>>,
      a1: A1,
    ): Promise<Result<S, E>> {
      return runSpan1(this, line, name, childCtx, callsitePlan, fn, a1);
    }

    span2<S, E, A1, A2>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (ctx: SpanContext<Ctx>, a1: A1, a2: A2) => Result<S, E> | Promise<Result<S, E>>,
      a1: A1,
      a2: A2,
    ): Promise<Result<S, E>> {
      return runSpan2(this, line, name, childCtx, callsitePlan, fn, a1, a2);
    }

    span3<S, E, A1, A2, A3>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (ctx: SpanContext<Ctx>, a1: A1, a2: A2, a3: A3) => Result<S, E> | Promise<Result<S, E>>,
      a1: A1,
      a2: A2,
      a3: A3,
    ): Promise<Result<S, E>> {
      return runSpan3(this, line, name, childCtx, callsitePlan, fn, a1, a2, a3);
    }

    span4<S, E, A1, A2, A3, A4>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (ctx: SpanContext<Ctx>, a1: A1, a2: A2, a3: A3, a4: A4) => Result<S, E> | Promise<Result<S, E>>,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
    ): Promise<Result<S, E>> {
      return runSpan4(this, line, name, childCtx, callsitePlan, fn, a1, a2, a3, a4);
    }

    span5<S, E, A1, A2, A3, A4, A5>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (ctx: SpanContext<Ctx>, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5) => Result<S, E> | Promise<Result<S, E>>,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
      a5: A5,
    ): Promise<Result<S, E>> {
      return runSpan5(this, line, name, childCtx, callsitePlan, fn, a1, a2, a3, a4, a5);
    }

    span6<S, E, A1, A2, A3, A4, A5, A6>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (
        ctx: SpanContext<Ctx>,
        a1: A1,
        a2: A2,
        a3: A3,
        a4: A4,
        a5: A5,
        a6: A6,
      ) => Result<S, E> | Promise<Result<S, E>>,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
      a5: A5,
      a6: A6,
    ): Promise<Result<S, E>> {
      return runSpan6(this, line, name, childCtx, callsitePlan, fn, a1, a2, a3, a4, a5, a6);
    }

    span7<S, E, A1, A2, A3, A4, A5, A6, A7>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (
        ctx: SpanContext<Ctx>,
        a1: A1,
        a2: A2,
        a3: A3,
        a4: A4,
        a5: A5,
        a6: A6,
        a7: A7,
      ) => Result<S, E> | Promise<Result<S, E>>,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
      a5: A5,
      a6: A6,
      a7: A7,
    ): Promise<Result<S, E>> {
      return runSpan7(this, line, name, childCtx, callsitePlan, fn, a1, a2, a3, a4, a5, a6, a7);
    }

    span8<S, E, A1, A2, A3, A4, A5, A6, A7, A8>(
      line: number,
      name: string | number,
      childCtx: object,
      callsitePlan: CallsitePlan<Ctx['logSchema'], Ctx>,
      fn: (
        ctx: SpanContext<Ctx>,
        a1: A1,
        a2: A2,
        a3: A3,
        a4: A4,
        a5: A5,
        a6: A6,
        a7: A7,
        a8: A8,
      ) => Result<S, E, Ctx['logSchema']> | Promise<Result<S, E, Ctx['logSchema']>>,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
      a5: A5,
      a6: A6,
      a7: A7,
      a8: A8,
    ): Promise<Result<S, E, Ctx['logSchema']>> {
      return runSpan8(this, line, name, childCtx, callsitePlan, fn, a1, a2, a3, a4, a5, a6, a7, a8);
    }
  }

  const SpanContextCtor: SpanContextClass<Ctx> = SpanContextImpl;
  cache.set(cacheKey, SpanContextCtor);
  return SpanContextCtor;
}

export function isSpanContext<Ctx extends OpContext>(value: unknown): value is SpanContext<Ctx> {
  return (
    typeof value === 'object' &&
    value !== null &&
    SPAN_CONTEXT_MARKER in value &&
    Reflect.get(value, SPAN_CONTEXT_MARKER) === true
  );
}

export type { FluentLogEntry, SpanContext, SpanFn, SpanLogger } from './opContext/types.js';
