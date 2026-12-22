/**
 * Shared prototype base class for capability-specialized SpanContext classes.
 *
 * Parameterized over closed generic structural types (`TSchema`, `TFnCtx`, `TSelf`, `TPlan`)
 * so zero open-bag types or `unknown` parameter widenings enter this module, while all
 * capability-specialized `SpanContextImpl` subclasses share one prototype for `spanAuto0..8`,
 * `spanSync0`, `span0..8`, writer appending, and metadata getters.
 */

import type { WriterState } from '../codegen/fixedPositionWriterGenerator.js';
import type { SpanLoggerImpl } from '../codegen/spanLoggerGenerator.js';
import { Blocked, type BlockedConfig } from '../errors/Blocked.js';
import type { OpMetadata } from '../opContext/opTypes.js';
import { resolveMessage } from '../resolveMessage.js';
import type { ErrResult, Result } from '../result.js';
import { ENTRY_TYPE_SPAN_EXCEPTION } from '../schema/systemSchema.js';
import type { InferSchema, LogSchema } from '../schema/types.js';
import { thrownEvidence, thrownMessage } from '../thrownValue.js';
import type { AnySpanBuffer, LogBinding, SpanBuffer } from '../types.js';
import { isThreadSpanView } from '../wasm/threadSpanView.js';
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
} from './async-execution.js';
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
  type SpanAutoOp0,
  type SpanAutoOp1,
  type SpanAutoOp2,
  type SpanAutoOp3,
  type SpanAutoOp4,
  type SpanAutoOp5,
  type SpanAutoOp6,
  type SpanAutoOp7,
  type SpanAutoOp8,
  type SpanAutoPlan,
  type SpanExecContext,
} from './auto-execution.js';
import { writeSpanEndEntry } from './lifecycle.js';

export const SPAN_CONTEXT_MARKER = Symbol.for('lmao.SpanContext');

export interface SpanContextExecutionMethods<TSchema extends LogSchema, TFnCtx, TPlan> {
  spanSync0<S, E>(
    line: number,
    name: string | number,
    childCtx: object,
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx) => Result<S, E> | Promise<Result<S, E>>,
  ): Result<S, E>;
  span0<S, E>(
    line: number,
    name: string | number,
    childCtx: object,
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx) => Result<S, E> | Promise<Result<S, E>>,
  ): Promise<Result<S, E>>;
  span1<S, E, A1>(
    line: number,
    name: string | number,
    childCtx: object,
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx, a1: A1) => Result<S, E> | Promise<Result<S, E>>,
    a1: A1,
  ): Promise<Result<S, E>>;
  span2<S, E, A1, A2>(
    line: number,
    name: string | number,
    childCtx: object,
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx, a1: A1, a2: A2) => Result<S, E> | Promise<Result<S, E>>,
    a1: A1,
    a2: A2,
  ): Promise<Result<S, E>>;
  span3<S, E, A1, A2, A3>(
    line: number,
    name: string | number,
    childCtx: object,
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3) => Result<S, E> | Promise<Result<S, E>>,
    a1: A1,
    a2: A2,
    a3: A3,
  ): Promise<Result<S, E>>;
  span4<S, E, A1, A2, A3, A4>(
    line: number,
    name: string | number,
    childCtx: object,
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4) => Result<S, E> | Promise<Result<S, E>>,
    a1: A1,
    a2: A2,
    a3: A3,
    a4: A4,
  ): Promise<Result<S, E>>;
  span5<S, E, A1, A2, A3, A4, A5>(
    line: number,
    name: string | number,
    childCtx: object,
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5) => Result<S, E> | Promise<Result<S, E>>,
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
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5, a6: A6) => Result<S, E> | Promise<Result<S, E>>,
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
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5, a6: A6, a7: A7) => Result<S, E> | Promise<Result<S, E>>,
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
    callsitePlan: TPlan,
    fn: (
      ctx: TFnCtx,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
      a5: A5,
      a6: A6,
      a7: A7,
      a8: A8,
    ) => Result<S, E, TSchema> | Promise<Result<S, E, TSchema>>,
    a1: A1,
    a2: A2,
    a3: A3,
    a4: A4,
    a5: A5,
    a6: A6,
    a7: A7,
    a8: A8,
  ): Promise<Result<S, E, TSchema>>;
}

export abstract class SpanContextBase<
  TSchema extends LogSchema,
  TFnCtx,
  TSelf extends TFnCtx & SpanExecContext<SpanBuffer<TSchema>>,
  TPlan extends SpanAutoPlan<object> & WriterState['_physicalLayoutPlan'],
>
  implements WriterState, SpanContextExecutionMethods<TSchema, TFnCtx, TPlan>
{
  declare _spanBuffer: SpanBuffer<TSchema>;
  declare _buffer: AnySpanBuffer;
  declare _appendLogEntry: WriterState['_appendLogEntry'];
  declare _schema: TSchema;
  declare _spanLogger: SpanLoggerImpl<TSchema>;
  declare _logBinding: LogBinding<TSchema>;
  declare _physicalLayoutPlan: TPlan;
  declare err: <E>(error: E) => ErrResult<E, TSchema>;

  abstract _newCtx0(): object;
  abstract _newCtx1(overrides: object): object;
  abstract _spanPre(childCtx: object, line: number, name: string | number, callsitePlan: TPlan): TSelf;
  abstract _onSpanStart(buffer: SpanBuffer<TSchema>): void;
  abstract _onSpanEnd(buffer: SpanBuffer<TSchema>): void;

  get [SPAN_CONTEXT_MARKER](): true {
    return true;
  }

  get module(): OpMetadata {
    return this._spanBuffer._opMetadata;
  }

  get callee_package(): string {
    return this._spanBuffer._opMetadata.package_name;
  }

  get callee_file(): string {
    return this._spanBuffer._opMetadata.package_file;
  }

  get callee_line(): number {
    return this._spanBuffer.line_values[0] ?? 0;
  }

  get callee_git_sha(): string {
    return this._spanBuffer._opMetadata.git_sha;
  }

  get buffer(): SpanBuffer<TSchema> {
    return this._spanBuffer;
  }

  //#region smoo/lmao!n/op-context-tagged-errors.ctx-blocked
  get spanName(): string {
    const name = resolveMessage(this._spanBuffer, 0);
    if (name === undefined) throw new TypeError('Span context has no span-start name at row 0');
    return name;
  }

  get blocked(): (config?: BlockedConfig) => ErrResult<Blocked, TSchema> {
    return (config) => this.err(Blocked.service(this.spanName, config));
  }
  //#endregion smoo/lmao!n/op-context-tagged-errors.ctx-blocked
  //#region smoo/lmao!n/scope-attributes.read
  get scope(): Readonly<Partial<InferSchema<TSchema>>> {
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

  //#region smoo/lmao!n/lmao-entry-span-lifecycle-entry-types.exception
  _spanException<TErr>(childBuffer: SpanBuffer<TSchema>, error: TErr): void {
    writeSpanEndEntry(childBuffer, ENTRY_TYPE_SPAN_EXCEPTION);
    childBuffer.message(1, thrownMessage(error));
    childBuffer.exception_stack(1, thrownEvidence(error));
  }
  //#endregion smoo/lmao!n/lmao-entry-span-lifecycle-entry-types.exception

  spanAuto0<S, E>(
    line: number,
    name: string,
    op: SpanAutoOp0<this, TPlan, TFnCtx, S, E>,
  ): Result<S, E> | Promise<Result<S, E>> {
    return runSpanAuto0(this, line, name, op);
  }

  spanAuto1<S, E, A1>(
    line: number,
    name: string,
    op: SpanAutoOp1<this, TPlan, TFnCtx, S, E, A1>,
    a1: A1,
  ): Result<S, E> | Promise<Result<S, E>> {
    return runSpanAuto1(this, line, name, op, a1);
  }

  spanAuto2<S, E, A1, A2>(
    line: number,
    name: string,
    op: SpanAutoOp2<this, TPlan, TFnCtx, S, E, A1, A2>,
    a1: A1,
    a2: A2,
  ): Result<S, E> | Promise<Result<S, E>> {
    return runSpanAuto2(this, line, name, op, a1, a2);
  }

  spanAuto3<S, E, A1, A2, A3>(
    line: number,
    name: string,
    op: SpanAutoOp3<this, TPlan, TFnCtx, S, E, A1, A2, A3>,
    a1: A1,
    a2: A2,
    a3: A3,
  ): Result<S, E> | Promise<Result<S, E>> {
    return runSpanAuto3(this, line, name, op, a1, a2, a3);
  }

  spanAuto4<S, E, A1, A2, A3, A4>(
    line: number,
    name: string,
    op: SpanAutoOp4<this, TPlan, TFnCtx, S, E, A1, A2, A3, A4>,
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
    op: SpanAutoOp5<this, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5>,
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
    op: SpanAutoOp6<this, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5, A6>,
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
    op: SpanAutoOp7<this, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5, A6, A7>,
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
    op: SpanAutoOp8<this, TPlan, TFnCtx, S, E, A1, A2, A3, A4, A5, A6, A7, A8>,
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
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx) => Result<S, E> | Promise<Result<S, E>>,
  ): Result<S, E> {
    return runSpanSync0(this, line, name, childCtx, callsitePlan, fn);
  }

  span0<S, E>(
    line: number,
    name: string | number,
    childCtx: object,
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx) => Result<S, E> | Promise<Result<S, E>>,
  ): Promise<Result<S, E>> {
    return runSpan0(this, line, name, childCtx, callsitePlan, fn);
  }

  span1<S, E, A1>(
    line: number,
    name: string | number,
    childCtx: object,
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx, a1: A1) => Result<S, E> | Promise<Result<S, E>>,
    a1: A1,
  ): Promise<Result<S, E>> {
    return runSpan1(this, line, name, childCtx, callsitePlan, fn, a1);
  }

  span2<S, E, A1, A2>(
    line: number,
    name: string | number,
    childCtx: object,
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx, a1: A1, a2: A2) => Result<S, E> | Promise<Result<S, E>>,
    a1: A1,
    a2: A2,
  ): Promise<Result<S, E>> {
    return runSpan2(this, line, name, childCtx, callsitePlan, fn, a1, a2);
  }

  span3<S, E, A1, A2, A3>(
    line: number,
    name: string | number,
    childCtx: object,
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3) => Result<S, E> | Promise<Result<S, E>>,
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
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4) => Result<S, E> | Promise<Result<S, E>>,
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
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5) => Result<S, E> | Promise<Result<S, E>>,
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
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5, a6: A6) => Result<S, E> | Promise<Result<S, E>>,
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
    callsitePlan: TPlan,
    fn: (ctx: TFnCtx, a1: A1, a2: A2, a3: A3, a4: A4, a5: A5, a6: A6, a7: A7) => Result<S, E> | Promise<Result<S, E>>,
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
    callsitePlan: TPlan,
    fn: (
      ctx: TFnCtx,
      a1: A1,
      a2: A2,
      a3: A3,
      a4: A4,
      a5: A5,
      a6: A6,
      a7: A7,
      a8: A8,
    ) => Result<S, E, TSchema> | Promise<Result<S, E, TSchema>>,
    a1: A1,
    a2: A2,
    a3: A3,
    a4: A4,
    a5: A5,
    a6: A6,
    a7: A7,
    a8: A8,
  ): Promise<Result<S, E, TSchema>> {
    return runSpan8(this, line, name, childCtx, callsitePlan, fn, a1, a2, a3, a4, a5, a6, a7, a8);
  }
}
