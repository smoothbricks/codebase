/**
 * Fixed-row SpanBuffer lifecycle entry writers (span-start, span-retry, span-end).
 */

import type { RetryPolicy } from '../errors/retry-policy.js';
import { Err, errorCodeOf, Ok, type Result } from '../result.js';
import { ENTRY_TYPE_SPAN_ERR, ENTRY_TYPE_SPAN_OK, ENTRY_TYPE_SPAN_RETRY } from '../schema/systemSchema.js';

export interface RetryTrigger {
  readonly code: string | undefined;
  readonly policy: RetryPolicy;
}

export interface SpanStartTargetBuffer<TRoot> {
  readonly _traceRoot: TRoot & {
    _writeSpanStart(root: TRoot, buffer: SpanStartTargetBuffer<TRoot>, spanName: string): void;
  };
}

export interface SpanEndTargetBuffer {
  readonly _appenders: {
    writeSpanEnd(buffer: SpanEndTargetBuffer, entryType: number): void;
  };
  error_code(row: number, code: string): void;
}

export interface SpanRetryTargetBuffer<TRoot> {
  _writeIndex: number;
  readonly _traceRoot: TRoot;
  readonly _opMetadata?: { readonly name?: string };
  _appendLogEntry(root: TRoot, buffer: SpanRetryTargetBuffer<TRoot>, entryType: number): void;
  message(row: number, message: string): void;
  error_code(row: number, code: string): void;
  retry_attempt(row: number, attempt: number): void;
  retry_delay_ms(row: number, delayMs: number): void;
}

//#region smoo/lmao!n/lmao-entry-span-lifecycle-entry-types.start
/**
 * Write span-start entry to buffer at row 0 (fixed layout).
 */
export function writeSpanStartBuffer<TRoot, TBuf extends SpanStartTargetBuffer<TRoot>>(
  buffer: TBuf,
  spanName: string,
): void {
  buffer._traceRoot._writeSpanStart(buffer._traceRoot, buffer, spanName);
}
//#endregion smoo/lmao!n/lmao-entry-span-lifecycle-entry-types.start

//#region smoo/lmao!n/lmao-entry-span-lifecycle-entry-types.retry
/**
 * Write span-retry entry to buffer at `_writeIndex` (row 2+).
 */
export function writeRetryEntry<TRoot, TBuf extends SpanRetryTargetBuffer<TRoot>>(
  buffer: TBuf,
  attempt: number,
  trigger: RetryTrigger,
  delayMs: number,
): void {
  const index = buffer._writeIndex;
  const traceRoot = buffer._traceRoot;
  buffer._appendLogEntry(traceRoot, buffer, ENTRY_TYPE_SPAN_RETRY);

  const opName = buffer._opMetadata?.name ?? 'unknown';
  buffer.message(index, `retry:op:${opName}`);

  if (trigger.code) {
    buffer.error_code(index, trigger.code);
  }

  buffer.retry_attempt(index, attempt);
  buffer.retry_delay_ms(index, delayMs);
}
//#endregion smoo/lmao!n/lmao-entry-span-lifecycle-entry-types.retry

//#region smoo/lmao!n/lmao-entry-span-lifecycle-entry-types.end
export function writeSpanEndEntry<TBuf extends SpanEndTargetBuffer>(buffer: TBuf, entryType: number): void {
  buffer._appenders.writeSpanEnd(buffer, entryType);
}

/**
 * Write span-end entry to buffer at row 1 (`SPAN_OK` or `SPAN_ERR`).
 */
export function writeSpanEndBuffer<TBuf extends SpanEndTargetBuffer, S, E>(buffer: TBuf, result: Result<S, E>): void {
  if (result instanceof Ok) {
    writeSpanEndEntry(buffer, ENTRY_TYPE_SPAN_OK);
  } else if (result instanceof Err) {
    writeSpanEndEntry(buffer, ENTRY_TYPE_SPAN_ERR);
    const code = errorCodeOf(result.error);
    if (code !== undefined) buffer.error_code(1, code);
  }
}
//#endregion smoo/lmao!n/lmao-entry-span-lifecycle-entry-types.end
