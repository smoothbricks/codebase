/**
 * SpanContext Types for Op-Centric API
 *
 * Core types for span-level operations within the trace logging system.
 * These types define the context passed to Op functions for:
 * - Tag writing (row 0 attributes)
 * - Structured logging (rows 2+)
 * - Result handling (ok/err)
 * - Child span creation
 * - Feature flag access
 * - Dependency access
 *
 * ## Dependency Layer
 * This module is at Layer 2 in the type hierarchy:
 * - Depends on: result (Layer 1), types (Layer 3), featureFlagTypes (Layer 1)
 * - Depended on by: opTypes (Layer 3)
 *
 * SpanFn now uses Op<Ctx, Args, S, E> directly (no structural typing).
 */

import type { FluentLogEntry as FluentLogEntryFromGenerator } from '../codegen/spanLoggerGenerator.js';
import type { Blocked, BlockedConfig } from '../errors/Blocked.js';
import type { AnyResult, ErrResult, ExtractError, ExtractSuccess, OkResult, Result } from '../result.js';
import type { FeatureFlagEvaluator, InferFeatureFlagsWithContext } from '../schema/evaluator.js';
import type { LogSchema } from '../schema/LogSchema.js';
import type { InferSchema } from '../schema/types.js';
import type { SpanBuffer } from '../types.js';
import type { Op } from './opTypes.js';
import type { OpContext } from './types.js';

// =============================================================================
// DEPENDENCY TYPES (deliberate `any` placeholders — see rationale below)
// =============================================================================

// WHY these are `any` and not the real `DepsConfig`/`ResolvedDeps` from opGroupTypes:
//
// `ResolvedDeps<D>` maps each dep to `OpGroup<Ctx, Ops>`, and an OpGroup's ops carry
// `SpanContext<DepCtx>` in their signatures. If `SpanContext` referenced the *real*
// `ResolvedDeps<Ctx['deps']>` for its `deps` member, `SpanContext` would become
// structurally recursive: deps -> OpGroup -> op -> SpanContext -> deps -> ...
//
// That recursion breaks the structural assignability TypeScript performs when a
// dependency's op is passed to `ctx.span(name, ctx.deps.x.op)` across libraries
// (verified: it regresses the nested-library-tasks composition tests) and makes
// type comparison cost explode. The `any` keeps `ctx.deps.x.op` ergonomic for op
// authors while keeping `SpanContext` comparisons tractable and non-recursive.
//
// A real fix (fully-typed `ctx.deps`) requires reworking deps resolution so the
// resolved-deps view does not pull `SpanContext` back into its own definition.
// Until then these placeholders are load-bearing, not laziness.

/**
 * DepsConfig - structural placeholder for a record of dependency groups.
 * The authoritative type is `DepsConfig` in opGroupTypes; see the WHY above.
 */
// eslint-disable-next-line @typescript-eslint/no-explicit-any -- load-bearing placeholder — real type makes SpanContext recursive (see WHY above)
export type DepsConfig = Record<string, any>;

/**
 * ResolvedDeps - structural placeholder for resolved dependency OpGroups.
 * The authoritative type is `ResolvedDeps` in opGroupTypes; see the WHY above.
 */
// eslint-disable-next-line @typescript-eslint/no-explicit-any -- load-bearing placeholder — real type makes SpanContext recursive (see WHY above)
export type ResolvedDeps<_D extends DepsConfig> = Record<string, any>;

// =============================================================================
// TAG & LOG WRITER TYPES
// =============================================================================

/**
 * Tag writer for setting span attributes (row 0)
 * Generated at runtime with typed methods per schema field.
 *
 * Per specs/lmao/01h_entry_types_and_logging_primitives.md:
 * - Writes to row 0 (fixed layout for span-start attributes)
 * - All methods return TagWriter<T> for fluent chaining
 * - Generated at runtime via createTagWriter()
 */
export type TagWriter<T extends LogSchema> = {
  [K in keyof InferSchema<T>]: (value: InferSchema<T>[K]) => TagWriter<T>;
} & {
  /** Set multiple attributes at once */
  with(attributes: Partial<InferSchema<T>>): TagWriter<T>;
};

/**
 * SpanLogger - public API surface for structured logging.
 *
 * Operational info/warn/error calls accept either a static template or the
 * untransformed fallback form `(template, fields)`. Debug/trace retain the raw
 * dynamic message API. The transformer lowers supported calls to direct writes;
 * internal methods and buffers remain hidden from this type.
 *
 * Per specs/lmao/01h_entry_types_and_logging_primitives.md, each call creates
 * exactly one log entry. The generated runtime implementation binds structured
 * fallback fields to the schema-specific column writers.
 */
export interface SpanLogger<T extends LogSchema> {
  /** Log a static info template, optionally with schema-bound fallback fields */
  info(template: string): FluentLogEntry<T>;
  info(template: string, fields: Partial<InferSchema<T>>): FluentLogEntry<T>;
  /** Log at debug level */
  debug(message: string): FluentLogEntry<T>;
  /** Log a static warn template, optionally with schema-bound fallback fields */
  warn(template: string): FluentLogEntry<T>;
  warn(template: string, fields: Partial<InferSchema<T>>): FluentLogEntry<T>;
  /** Log a static error template, optionally with schema-bound fallback fields */
  error(template: string): FluentLogEntry<T>;
  error(template: string, fields: Partial<InferSchema<T>>): FluentLogEntry<T>;
  /** Log at trace level */
  trace(message: string): FluentLogEntry<T>;
}

/**
 * Fluent log entry - chainable attribute setters after log level.
 *
 * Re-exported from spanLoggerGenerator.ts to avoid circular dependencies.
 * The implementation in spanLoggerGenerator.ts is the source of truth.
 *
 * Allows setting attributes after choosing a log level:
 * ctx.log.info('message').userId('u1').requestId('r1')
 *
 * All attributes are optional, chainable, and return FluentLogEntry for continuation.
 *
 * Includes system schema fields for direct access (no information hiding):
 * - line(n) - Source line number (0-65535)
 * - error_code(code) - Error code string
 * - exception_stack(stack) - Exception stack trace
 * - ff_value(value) - Feature flag value
 * - uint64_value(value) - BigInt value
 *
 * Per specs/lmao/01c_context_flow_and_op_wrappers.md "Line Number System":
 * - TypeScript transformer injects line() calls at compile time
 * - No runtime overhead - just a method call with literal number
 */
export type FluentLogEntry<T extends LogSchema> = FluentLogEntryFromGenerator<T>;

// =============================================================================
// SPAN FUNCTION TYPES
// =============================================================================

/**
 * SpanFn - overloaded span creation function.
 *
 * Per specs/lmao/01l_op_context_pattern.md and 01o lines 34-72:
 * Creates child spans with type-safe Op invocation or inline closures, with/without line numbers.
 *
 * The transformer injects line numbers at compile time, but runtime supports both patterns for fallback.
 * Uses Op<Ctx, Args, S, E> and returns Result<S, E> (no generic R).
 */
export type SpanFn<Ctx extends OpContext> = {
  /**
   * Create child span with line number and Op invocation.
   *
   * Per spec 01o lines 46-49: Monomorphic span_op for transformer-injected line numbers.
   *
   * @param line - Source code line number (injected by transformer at compile time)
   * @param name - Child span name (overrides Op's default name)
   * @param op - Op to invoke (type-safe with Args, Success, Error types)
   * @param args - Arguments to pass to Op function
   * @returns Promise resolving to Result<S, E>
   *
   * @example
   * const result = await ctx.span(42, 'fetch-user', fetchUserOp, userId);
   */
  <S, E, Args extends unknown[]>(
    line: number,
    name: string,
    op: Op<Ctx, Args, S, E>,
    ...args: Args
  ): Promise<Result<S, E>>;

  /**
   * Create child span with line number and inline closure.
   *
   * Per spec 01o lines 51-53: Monomorphic span_fn for transformer-injected line numbers.
   *
   * Return this child context's own `ok()`/`err()` result. The runtime rejects
   * foreign and standalone results; TypeScript does not distinguish individual
   * invocations. Propagate child values explicitly through the receiving ctx.
   *
   * @param line - Source code line number (injected by transformer at compile time)
   * @param name - Child span name
   * @param fn - Async function to execute in child span (receives SpanContext<Ctx>)
   * @returns Promise resolving to Result<S, E>
   *
   * @example
   * const result = await ctx.span(42, 'validate', async (childCtx) => {
   *   childCtx.tag.step('validation');
   *   return childCtx.ok({ valid: true });
   * });
   */
  <S, E>(
    line: number,
    name: string,
    fn: (ctx: SpanContext<Ctx>) => Result<S, E> | Promise<Result<S, E>>,
  ): Promise<Result<S, E>>;

  /**
   * Create child span with Op invocation (most common - no line number).
   *
   * Per spec 01o lines 55-71: Polymorphic span dispatcher for fallback when transformer didn't inject line number.
   *
   * @param name - Child span name (overrides Op's default name)
   * @param op - Op to invoke (type-safe with Args, Success, Error types)
   * @param args - Arguments to pass to Op function
   * @returns Promise resolving to Result<S, E>
   *
   * @example
   * const result = await ctx.span('fetch-user', fetchUserOp, userId);
   */
  <S, E, Args extends unknown[]>(name: string, op: Op<Ctx, Args, S, E>, ...args: Args): Promise<Result<S, E>>;

  /**
   * Create child span with inline closure (most common - no line number).
   *
   * Per spec 01o lines 55-71: Polymorphic span dispatcher for fallback when transformer didn't inject line number.
   *
   * The runtime requires the result to belong to this child context.
   *
   * @param name - Child span name
   * @param fn - Async function to execute in child span (receives SpanContext<Ctx>)
   * @returns Promise resolving to Result<S, E>
   *
   * @example
   * const result = await ctx.span('validate', async (childCtx) => {
   *   childCtx.tag.step('validation');
   *   return childCtx.ok({ valid: true });
   * });
   */
  <S, E>(name: string, fn: (ctx: SpanContext<Ctx>) => Result<S, E> | Promise<Result<S, E>>): Promise<Result<S, E>>;
};

/**
 * SpanSyncFn - synchronous child span creation.
 *
 * Use when the callback is guaranteed sync and should return immediately
 * with a Result envelope.
 *
 * WHY: mirrors SpanFn's dual dispatch. An Op carries its own frozen callsite
 * plan; an inline closure borrows the enclosing span's plan, so a sync callback
 * that captures locals does not need a module-level Op just to be traced.
 *
 * @example
 * const result = ctx.spanSync('validate', (childCtx) => {
 *   childCtx.tag.step('validation');
 *   return childCtx.ok({ valid: true });
 * });
 *
 * The runtime requires the result to belong to this child context.
 */
export type SpanSyncFn<Ctx extends OpContext> = {
  <R extends AnyResult | Promise<AnyResult>>(
    name: string,
    op: Op<Ctx, [], ExtractSuccess<R>, ExtractError<R>, R>,
  ): Awaited<R>;
  <R extends AnyResult>(name: string, fn: (ctx: SpanContext<Ctx>) => R): Awaited<R>;
};

// =============================================================================
// SPAN CONTEXT TYPE
// =============================================================================

/**
 * SpanContext - what op functions receive.
 *
 * Per specs/lmao/01c_context_flow_and_op_wrappers.md and 01l:
 * - Passed to Op functions as first argument
 * - Combines built-in properties with user-extensible UserCtx via intersection
 * - Child spans inherit scoped attributes from parent (frozen copy for safety)
 * - User properties from Ctx['userCtx'] are spread via intersection at end
 *
 * @template Ctx - Bundled context (logSchema, flags, deps, userCtx)
 *
 * @example
 * ```typescript
 * const createUser = op('create-user', async (ctx, userData) => {
 *   ctx.setScope({ userId: userData.id });
 *   ctx.tag.operation('INSERT');
 *   ctx.log.info('Creating user').line(42);
 *   return ctx.ok(user);
 * });
 * ```
 */
export type SpanContext<Ctx extends OpContext> = {
  /**
   * The underlying SpanBuffer for this context.
   *
   * Useful for Arrow table conversion after task completion.
   * The buffer contains all trace data written during this span's execution.
   *
   * @example
   * ```typescript
   * const result = await myTask(requestCtx, args);
   * const table = convertToArrowTable(ctx.buffer);
   * ```
   */
  buffer: SpanBuffer<Ctx['logSchema']>;

  /**
   * Tag writer for span attributes (row 0).
   *
   * Per specs/lmao/01h_entry_types_and_logging_primitives.md:
   * - Writes to row 0 (fixed layout for span-start attributes)
   * - All methods return TagWriter for fluent chaining
   *
   * @example
   * ctx.tag.userId('u1').requestId('r1').operation('INSERT');
   */
  tag: TagWriter<Ctx['logSchema']>;

  /**
   * Structured logger (rows 2+).
   *
   * Per specs/lmao/01h_entry_types_and_logging_primitives.md:
   * - info/debug/warn/error create log entries
   * - Returns FluentLogEntry for chaining field setters
   * - Entries are appended after row 1
   *
   * @example
   * ctx.log.info('Processing request').userId('u1').line(42);
   */
  log: SpanLogger<Ctx['logSchema']>;

  /**
   * Feature flags (logs access to current span).
   *
   * Per specs/lmao/01p_feature_flags.md:
   * - Sync access via ff.flagName / ff['flagName']
   * - Async access via await ff.get('flagName')
   * - Logs flag access to span automatically
   * - Type-safe evaluation with context
   */
  ff: FeatureFlagEvaluator<Ctx> & InferFeatureFlagsWithContext<Ctx>;

  /**
   * Dependencies - can be destructured!
   *
   * Per spec 01l lines 757-758:
   * - Plain object references to dependency modules/ops
   * - Zero-allocation deps (not closures)
   *
   * @example
   * const { retry, auth } = deps;
   * await span('retry', retry, 1);
   */
  deps: ResolvedDeps<Ctx['deps']>;

  /**
   * Create a success result with optional attributes.
   *
   * Writes span-ok entry to row 1 (span-end).
   * Supports schema-field setters and chaining with .with() and .message().
   *
   * The schema's field setters are typed on the returned result. Unspecified
   * schemas do not acquire a string index signature; see OkResult's variance note.
   *
   * @param value - The success value
   * @returns Fluent result builder
   *
   * @example
   * return ctx.ok(user).with({ userId: user.id });
   */
  ok<S>(value: S): OkResult<S, Ctx['logSchema']>;

  /**
   * Create an error result with optional attributes.
   *
   * Writes span-err entry to row 1 (span-end).
   * Supports schema-field setters and chaining with .with() and .message().
   *
   * @param code - Error code string
   * @param details - Error details
   * @returns Fluent result builder
   *
   * @example
   * const NOT_FOUND = defineCodeError('NOT_FOUND')<{ userId: string }>();
   * return ctx.err(NOT_FOUND({ userId })).message('User not found');
   */
  err<E>(error: E): ErrResult<E, Ctx['logSchema']>;

  /**
   * This span's name: the row-0 span-start message the caller passed to `span(name, …)`.
   */
  readonly spanName: string;

  /**
   * Block on the service this span is named for: `ctx.err(Blocked.service(ctx.spanName, config))`.
   *
   * The returned result is the same schema-bound Err as `ctx.err()`, so row-1 setters chain
   * (`.retry_after_sec(60)`) and the span records `error_code` `'Blocked'`.
   *
   * @example
   * const call = await ctx.span('payment-api', (spanCtx) => {
   *   spanCtx.tag.http_status(503);
   *   return spanCtx.blocked({ nextRetry: (attempt) => attempt * 5000 }).retry_after_sec(60);
   * });
   * if (!call.success) return ctx.err(call.error);
   */
  blocked(config?: BlockedConfig): ErrResult<Blocked, Ctx['logSchema']>;
  /**
   * Create a child span with its own buffer.
   *
   * Child spans inherit scoped attributes from the parent.
   * The child function receives a new SpanContext.
   *
   * Per specs/lmao/01i_span_scope_attributes.md:
   * - Child inherits parent's scope by reference (safe because immutable)
   * - Child can override scope values with setScope()
   * - Scope is frozen at each level to prevent race conditions
   *
   * @example
   * const result = await ctx.span('validate', async (childCtx) => {
   *   childCtx.tag.step('validation');
   *   return childCtx.ok({ valid: true });
   * });
   */
  span: SpanFn<Ctx>;

  /**
   * Create a synchronous child span.
   *
   * `spanSync` is for sync callbacks only and returns Result directly.
   * It does not await or perform async retry/backoff behavior.
   */
  spanSync: SpanSyncFn<Ctx>;

  /** @internal Transformer-only fixed-arity sync-fast span ABI. */
  spanAuto0<S, E>(line: number, name: string, op: Op<Ctx, [], S, E>): Result<S, E> | Promise<Result<S, E>>;
  spanAuto1<S, E, A1>(
    line: number,
    name: string,
    op: Op<Ctx, [A1], S, E>,
    a1: A1,
  ): Result<S, E> | Promise<Result<S, E>>;
  spanAuto2<S, E, A1, A2>(
    line: number,
    name: string,
    op: Op<Ctx, [A1, A2], S, E>,
    a1: A1,
    a2: A2,
  ): Result<S, E> | Promise<Result<S, E>>;
  spanAuto3<S, E, A1, A2, A3>(
    line: number,
    name: string,
    op: Op<Ctx, [A1, A2, A3], S, E>,
    a1: A1,
    a2: A2,
    a3: A3,
  ): Result<S, E> | Promise<Result<S, E>>;
  spanAuto4<S, E, A1, A2, A3, A4>(
    line: number,
    name: string,
    op: Op<Ctx, [A1, A2, A3, A4], S, E>,
    a1: A1,
    a2: A2,
    a3: A3,
    a4: A4,
  ): Result<S, E> | Promise<Result<S, E>>;
  spanAuto5<S, E, A1, A2, A3, A4, A5>(
    line: number,
    name: string,
    op: Op<Ctx, [A1, A2, A3, A4, A5], S, E>,
    a1: A1,
    a2: A2,
    a3: A3,
    a4: A4,
    a5: A5,
  ): Result<S, E> | Promise<Result<S, E>>;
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
  ): Result<S, E> | Promise<Result<S, E>>;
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
  ): Result<S, E> | Promise<Result<S, E>>;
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
  ): Result<S, E> | Promise<Result<S, E>>;

  /**
   * Set scoped attributes that auto-propagate to all subsequent log entries.
   *
   * Scoped attributes are automatically included in all log entries
   * and inherited by child spans. Uses merge semantics - pass null to clear a value.
   *
   * Per specs/lmao/01i_span_scope_attributes.md:
   * - Creates a NEW frozen object (never mutates existing scope)
   * - setScope({ x: null }) removes x from scope
   * - Child spans get frozen snapshot at creation (async-safe)
   *
   * @param attributes - Attributes to scope to this span (null clears a value)
   *
   * @example
   * ctx.setScope({ requestId: req.id, userId: req.user?.id });
   * ctx.log.info('Processing'); // Includes requestId and userId
   * ctx.setScope({ userId: null }); // Clear userId from scope
   */
  setScope(values: Partial<InferSchema<Ctx['logSchema']>> | null): void;

  /**
   * Read-only view of current scoped attributes.
   *
   * Returns the frozen scope object containing all currently scoped values.
   * Use setScope() to modify scope values.
   *
   * Per specs/lmao/01i_span_scope_attributes.md:
   * - Always a frozen object, never undefined
   * - Initialized to EMPTY_SCOPE, only replaced with new frozen objects
   * - Safe to read from async code without race conditions
   *
   * @example
   * ctx.setScope({ requestId: 'r1' });
   * console.log(ctx.scope.requestId); // 'r1'
   */
  scope: Readonly<Partial<InferSchema<Ctx['logSchema']>>>;
} & Ctx['userCtx'];
