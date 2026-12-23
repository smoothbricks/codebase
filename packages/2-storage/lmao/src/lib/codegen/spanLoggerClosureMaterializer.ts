//#region smoo/lmao!n/codegen-spanlogger.closure
/**
 * Closure-composed (no-eval) materializer facade for state-bound SpanLogger classes (`./span-logger-closure/*`).
 *
 * Uses monomorphic system/message lane loads, 1-slot prototype-getter/method ICs for
 * schema columns and enum overrides, and an O(1) empty-scope short-circuit on
 * `_prefillScopedAttributesOn` while preserving byte-identical parity with compiled codegen.
 */

export { materializeSpanLoggerClass } from './span-logger-closure/materialize.js';
export type {
  SpanLoggerColumnMode,
  SpanLoggerColumnPlan,
  SpanLoggerPlan,
  SpanLoggerRuntimeHelpers,
} from './span-logger-closure/types.js';
//#endregion smoo/lmao!n/codegen-spanlogger.closure
