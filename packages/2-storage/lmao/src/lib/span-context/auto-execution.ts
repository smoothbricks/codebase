/**
 * Barrel export for arity-specialized sync-first `spanAuto0..spanAuto8` execution helpers.
 */

export {
  runSpanAuto0,
  runSpanAuto1,
  runSpanAuto2,
  runSpanAuto3,
  runSpanAuto4,
  type SpanAutoOp0,
  type SpanAutoOp1,
  type SpanAutoOp2,
  type SpanAutoOp3,
  type SpanAutoOp4,
} from './auto-execution/arity-0-4.js';
export {
  runSpanAuto5,
  runSpanAuto6,
  runSpanAuto7,
  runSpanAuto8,
  type SpanAutoOp5,
  type SpanAutoOp6,
  type SpanAutoOp7,
  type SpanAutoOp8,
} from './auto-execution/arity-5-8.js';
export type {
  SpanAutoPlan,
  SpanExecBuffer,
  SpanExecContext,
  SpanExecutionHost,
} from './auto-execution/types-and-completion.js';
