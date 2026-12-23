/**
 * SpanContext - Context provided to op functions during span execution
 *
 * Submodules live in `./span-context/`:
 * - `base-class.ts`: shared prototype `SpanContextBase` (`spanAuto0..8`, `spanSync0`, `span0..8`, getters)
 * - `bound-capabilities.ts`: out-of-constructor bound capability factories & prototype-cached guards
 * - `span-dispatch.ts`: bound dynamic `ctx.span(...)` / `ctx.spanSync(...)` dispatchers
 * - `layout-cache.ts`: 1-slot MRU `(capabilities, keysRef)` layout cache & sorted-key canonicalizer
 * - `lifecycle.ts`: fixed-row span-start / span-retry / span-end writers
 * - `retry.ts`: retry trigger classification and backoff calculation
 * - `auto-execution.ts` & `async-execution.ts`: sync-first execution loops
 */

import type { TagWriter, WriterState } from './codegen/fixedPositionWriterGenerator.js';
import {
  createSpanLogger as createSpanLoggerFromGenerator,
  type FluentLogEntry,
  type ScopeUpdate,
  type SpanLoggerImpl,
} from './codegen/spanLoggerGenerator.js';
import type { OpContext, SpanContext, SpanFn, SpanLogger, SpanSyncFn } from './opContext/types.js';
import type { CallsitePlan, PhysicalLayoutPlan } from './physicalLayoutPlan.js';
import type { OkResult, Result } from './result.js';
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
import type { LogSchema } from './schema/types.js';
import { SPAN_CONTEXT_MARKER, SpanContextBase, type SpanContextExecutionMethods } from './span-context/base-class.js';
import {
  createBoundErrFn,
  createBoundOkFn,
  createBoundSetScopeFn,
  ensureContextCarrier,
  hasSpanContextBrand,
} from './span-context/bound-capabilities.js';
import {
  createLayoutCacheEntry,
  type LayoutCacheEntry,
  lookupCachedLayout,
  storeCachedLayout,
} from './span-context/layout-cache.js';
import { writeSpanEndBuffer, writeSpanStartBuffer } from './span-context/lifecycle.js';
import { createBoundDynamicSpanFn, createBoundDynamicSpanSyncFn } from './span-context/span-dispatch.js';
import type { ITraceRoot } from './traceRoot.js';
import type { LogBinding, SpanBuffer } from './types.js';
import { isThreadSpanView } from './wasm/threadSpanView.js';

export { SPAN_CONTEXT_MARKER };

//#region smoo/lmao!n/codegen-spanlogger.ff
export type SpanLoggerInternal<T extends LogSchema> = SpanLoggerImpl<T> & {
  ffAccess(flagName: string, value: unknown): void;
  ffUsage(flagName: string, context?: Record<string, unknown>): FluentLogEntry<T>;
};
//#endregion smoo/lmao!n/codegen-spanlogger.ff

function isContextRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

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

export function isSpanContext<Ctx extends OpContext>(value: unknown): value is SpanContext<Ctx> {
  return hasSpanContextBrand(value);
}

function resolveOverriddenKey(
  key: string,
  contextSource: Record<string, unknown> | undefined,
  contextOverrides: Record<string, unknown>,
): unknown {
  let value = contextSource !== undefined ? contextSource[key] : undefined;
  if (Object.prototype.propertyIsEnumerable.call(contextOverrides, key)) {
    const overrideValue = contextOverrides[key];
    if (overrideValue !== undefined) value = overrideValue;
  }
  return value;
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
  WriterState &
  SpanContextExecutionMethods<Ctx['logSchema'], SpanContext<Ctx>, CallsitePlan<Ctx['logSchema'], Ctx>> & {
    _spanBuffer: SpanBuffer<Ctx['logSchema']>;
    _schema: Ctx['logSchema'];
    _spanLogger: SpanLoggerImpl<Ctx['logSchema']>;
    _logBinding: LogBinding;
    _physicalLayoutPlan: CallsitePlan<Ctx['logSchema'], Ctx>;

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
  };
//#endregion smoo/lmao!n/spancontext-type

interface CachedSpanContextCtor {
  readonly prototype: unknown;
}

const spanContextClassCaches = new WeakMap<LogBinding, LayoutCacheEntry<CachedSpanContextCtor>>();

export function createSpanContextClass<Ctx extends OpContext>(
  _schemaOnly: Ctx['logSchema'],
  logBinding: LogBinding,
  capabilities = RUNTIME_HINT_FULL_CAPABILITIES,
  userContextKeys: readonly string[] = [],
): SpanContextClass<Ctx> {
  let cache = spanContextClassCaches.get(logBinding);
  if (cache === undefined) {
    cache = createLayoutCacheEntry();
    spanContextClassCaches.set(logBinding, cache);
  }
  const lookup = lookupCachedLayout(cache, capabilities, userContextKeys);
  if (isSpanContextClass<Ctx>(lookup.hit)) return lookup.hit;
  const canonicalUserContextKeys = lookup.canonicalKeys;
  const userKeyCount = canonicalUserContextKeys.length;
  const k0 = canonicalUserContextKeys[0];
  const k1 = canonicalUserContextKeys[1];
  const k2 = canonicalUserContextKeys[2];

  const hasTag = (capabilities & RUNTIME_HINT_TAG) !== 0;
  const hasLog = (capabilities & RUNTIME_HINT_LOG) !== 0;
  const hasFf = (capabilities & RUNTIME_HINT_FF) !== 0;
  const hasSpan = (capabilities & RUNTIME_HINT_SPAN) !== 0;
  const hasResult = (capabilities & RUNTIME_HINT_RESULT) !== 0;
  const hasScope = (capabilities & RUNTIME_HINT_SCOPE) !== 0;
  const hasDeps = (capabilities & RUNTIME_HINT_DEPS) !== 0;
  const needsLogger = hasLog || hasFf || hasScope;

  class SpanContextImpl extends SpanContextBase<
    Ctx['logSchema'],
    SpanContext<Ctx>,
    SpanContextInstance<Ctx>,
    CallsitePlan<Ctx['logSchema'], Ctx>
  > {
    declare tag: TagWriter<Ctx['logSchema']>;
    declare log: SpanLogger<Ctx['logSchema']>;
    declare ff: FeatureFlagEvaluator<Ctx> & InferFeatureFlagsWithContext<Ctx>;
    declare deps: Record<string, unknown>;

    [key: string]: unknown;

    declare setScope: (attributes: ScopeUpdate<Ctx['logSchema']> | null) => void;
    declare ok: <V>(value: V) => OkResult<V, Ctx['logSchema']>;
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
      super();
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
          if (userKeyCount === 1 && k0 !== undefined) {
            this[k0] = contextSource !== undefined ? contextSource[k0] : undefined;
          } else if (userKeyCount === 2 && k0 !== undefined && k1 !== undefined) {
            if (contextSource === undefined) {
              this[k0] = undefined;
              this[k1] = undefined;
            } else {
              this[k0] = contextSource[k0];
              this[k1] = contextSource[k1];
            }
          } else if (userKeyCount === 3 && k0 !== undefined && k1 !== undefined && k2 !== undefined) {
            if (contextSource === undefined) {
              this[k0] = undefined;
              this[k1] = undefined;
              this[k2] = undefined;
            } else {
              this[k0] = contextSource[k0];
              this[k1] = contextSource[k1];
              this[k2] = contextSource[k2];
            }
          } else if (contextSource === undefined) {
            for (let i = 0; i < userKeyCount; i++) {
              const key = canonicalUserContextKeys[i];
              if (key !== undefined) this[key] = undefined;
            }
          } else {
            for (let i = 0; i < userKeyCount; i++) {
              const key = canonicalUserContextKeys[i];
              if (key !== undefined) this[key] = contextSource[key];
            }
          }
        } else if (userKeyCount === 1 && k0 !== undefined) {
          this[k0] = resolveOverriddenKey(k0, contextSource, contextOverrides);
        } else if (userKeyCount === 2 && k0 !== undefined && k1 !== undefined) {
          this[k0] = resolveOverriddenKey(k0, contextSource, contextOverrides);
          this[k1] = resolveOverriddenKey(k1, contextSource, contextOverrides);
        } else {
          for (let i = 0; i < userKeyCount; i++) {
            const key = canonicalUserContextKeys[i];
            if (key !== undefined) {
              this[key] = resolveOverriddenKey(key, contextSource, contextOverrides);
            }
          }
        }
      }

      if (hasScope) {
        if (!spanLogger) throw new TypeError('SpanContext scope capability requires a logger');
        this.setScope = createBoundSetScopeFn(this, spanLogger);
      }

      if (hasResult) {
        this.ok = createBoundOkFn(this, callsitePlan.OkClass);
        this.err = createBoundErrFn(this, callsitePlan.ErrClass);
      }
      //#endregion smoo/lmao!n/codegen-destructured-context

      //#region smoo/lmao!n/context-flow-span-promise
      if (hasSpan) {
        const dynamicSpan: SpanFn<Ctx> = createBoundDynamicSpanFn<
          ITraceRoot,
          SpanBuffer<Ctx['logSchema']>,
          SpanContext<Ctx>,
          SpanContextInstance<Ctx>,
          CallsitePlan<Ctx['logSchema'], Ctx>
        >(this);
        const dynamicSpanSync: SpanSyncFn<Ctx> = createBoundDynamicSpanSyncFn<
          ITraceRoot,
          SpanBuffer<Ctx['logSchema']>,
          SpanContext<Ctx>,
          SpanContextInstance<Ctx>,
          CallsitePlan<Ctx['logSchema'], Ctx>
        >(this);
        this.span = dynamicSpan;
        this.spanSync = dynamicSpanSync;
      }
      //#endregion smoo/lmao!n/context-flow-span-promise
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
        const rawFf = hasFf && this.ff !== undefined ? this.ff : tracer.getFlagEvaluatorForContext();
        if (!isFlagEvaluatorForContext<Ctx>(rawFf)) {
          throw new TypeError('Span context requires a context evaluator');
        }
        childFfSource = rawFf;
      }
      return new callsitePlan.SpanContextClass(
        childBuffer,
        childSchema,
        callsitePlan,
        childCtx === this ? this : isContextRecord(childCtx) ? childCtx : undefined,
        undefined,
        this.deps,
        childFfSource,
      );
    }
    //#endregion smoo/lmao!n/context-flow-child-span
  }

  const SpanContextCtor: SpanContextClass<Ctx> = SpanContextImpl;
  storeCachedLayout(cache, capabilities, userContextKeys, lookup.cacheKey, SpanContextCtor);
  return SpanContextCtor;
}

export type { FluentLogEntry, SpanContext, SpanFn, SpanLogger } from './opContext/types.js';
