import {
  ENTRY_TYPE_DEBUG,
  ENTRY_TYPE_ERROR,
  ENTRY_TYPE_FF_ACCESS,
  ENTRY_TYPE_FF_USAGE,
  ENTRY_TYPE_INFO,
  ENTRY_TYPE_TRACE,
  ENTRY_TYPE_WARN,
} from '../../schema/systemSchema.js';
import { makeEnumOverrideSetter, makeStateBoundSetter } from './column-setters.js';
import { makePrefillScopedAttributes } from './prefill.js';
import {
  ACCESSOR_DESCRIPTOR,
  type LoggerInstance,
  METHOD_DESCRIPTOR,
  type SpanBufferView,
  type SpanLoggerPlan,
  type WriterStateView,
} from './types.js';

function messageValuesOf(buf: SpanBufferView): (string | null | undefined)[] {
  const lane = buf.message_values;
  if (lane !== undefined) return lane;
  throw new TypeError('Expected an indexable column lane');
}

function writeBufferMessage(buf: SpanBufferView, idx: number, text: string): void {
  if (buf._isThreadView && buf.message !== undefined) {
    buf.message(idx, text);
    return;
  }
  messageValuesOf(buf)[idx] = text;
}

function messageIdsOf(buf: SpanBufferView): Uint8Array | Uint16Array | Uint32Array {
  const lane = buf._messageIds;
  if (lane !== undefined) return lane;
  throw new TypeError('Expected an indexable column lane');
}

function logHeadersOf(buf: SpanBufferView): Uint32Array {
  const lane = buf._logHeaders;
  if (lane !== undefined) return lane;
  throw new TypeError('Expected an indexable column lane');
}

function rowHeadersOf(buf: SpanBufferView): Uint32Array {
  const lane = buf._rowHeaders;
  if (lane !== undefined) return lane;
  throw new TypeError('Expected an indexable column lane');
}

function callFluentWithSlow(self: LoggerInstance, attributes: object): void {
  const withFn: unknown = Reflect.get(self, 'with');
  if (typeof withFn !== 'function') throw new TypeError('SpanLogger.with is not callable');
  withFn.call(self, attributes);
}

/**
 * Materialize a state-bound SpanLogger class from a plan without string
 * codegen. Same observable behavior as the compiled renderer.
 */
export function materializeSpanLoggerClass(plan: SpanLoggerPlan): unknown {
  const { helpers, enumLookup } = plan;
  const family = plan.messageLayoutFamily;
  const physical = plan.messagePhysicalLayout;

  class GeneratedSpanLogger {
    declare _state: WriterStateView;

    constructor(state: WriterStateView) {
      this._state = state;
    }
  }

  const proto = GeneratedSpanLogger.prototype;
  const defineMethod = <F>(name: string, value: F): void => {
    Object.defineProperty(proto, name, { ...METHOD_DESCRIPTOR, value });
  };

  const defaultWith = function (this: LoggerInstance, attributes: object): LoggerInstance {
    for (const key in attributes) {
      const value: unknown = Reflect.get(attributes, key);
      if (value === null || value === undefined) {
        continue;
      }
      const setter: unknown = Reflect.get(this, key);
      if (typeof setter === 'function') {
        setter.call(this, value);
      }
    }
    return this;
  };

  const makeOperationalLogMethod = (entryType: number) => {
    if (family === 'static-only') {
      return function (this: LoggerInstance): LoggerInstance {
        this._state._appendWriterEntry(entryType);
        throw new TypeError('Dynamic log write reached a static-only callsite plan');
      };
    }
    return function (this: LoggerInstance, message: string, fields?: object): LoggerInstance {
      const state = this._state;
      const idx = state._appendWriterEntry(entryType);
      writeBufferMessage(state._buffer, idx, helpers.normalizeOperationalTemplate(message));
      if (fields !== undefined) {
        if (this.with === defaultWith) {
          defaultWith.call(this, fields);
        } else {
          callFluentWithSlow(this, fields);
        }
      }
      return this;
    };
  };

  const makePlainLogMethod = (entryType: number) => {
    if (family === 'static-only') {
      return function (this: LoggerInstance): LoggerInstance {
        this._state._appendWriterEntry(entryType);
        throw new TypeError('Dynamic log write reached a static-only callsite plan');
      };
    }
    return function (this: LoggerInstance, message: string): LoggerInstance {
      const state = this._state;
      const idx = state._appendWriterEntry(entryType);
      writeBufferMessage(state._buffer, idx, message);
      return this;
    };
  };

  const makeTemplateLogMethod = (entryType: number) => {
    if (family === 'dynamic-only') {
      return function (this: LoggerInstance): LoggerInstance {
        this._state._appendWriterEntry(entryType);
        throw new TypeError('Static log write reached a dynamic-only callsite plan');
      };
    }
    switch (physical) {
      case 'current':
        return function (this: LoggerInstance, vocabularyIndex: number): LoggerInstance {
          const state = this._state;
          const idx = state._appendWriterEntry(entryType);
          const buf = state._buffer;
          if (buf._isThreadView && buf._commitStaticTemplate !== undefined) {
            buf._commitStaticTemplate(idx, vocabularyIndex);
            return this;
          }
          const localMessageId = state._physicalLayoutPlan.encodeLocalMessage(vocabularyIndex);
          if (localMessageId === 0) {
            messageValuesOf(buf)[idx] = helpers.decodeVocabularyMessage(buf._vocabularyGeneration, vocabularyIndex);
          } else {
            messageIdsOf(buf)[idx] = localMessageId;
          }
          return this;
        };
      case 'specialized':
        return function (this: LoggerInstance, vocabularyIndex: number): LoggerInstance {
          const state = this._state;
          const idx = state._appendWriterEntry(entryType);
          logHeadersOf(state._buffer)[idx] = vocabularyIndex + 1;
          return this;
        };
      case 'packed':
        return function (this: LoggerInstance, vocabularyIndex: number): LoggerInstance {
          const state = this._state;
          const idx = state._appendWriterEntry(entryType);
          if (vocabularyIndex > 0x00fffffe) throw new RangeError('Packed message dense index exceeds 0xFFFFFE');
          rowHeadersOf(state._buffer)[idx] = (((vocabularyIndex + 1) << 8) | entryType) >>> 0;
          return this;
        };
    }
  };

  for (const column of plan.columns) {
    defineMethod(column.name, makeStateBoundSetter(column));
  }

  defineMethod('info', makeOperationalLogMethod(ENTRY_TYPE_INFO));
  defineMethod('_infoTemplate', makeTemplateLogMethod(ENTRY_TYPE_INFO));
  defineMethod('debug', makePlainLogMethod(ENTRY_TYPE_DEBUG));
  defineMethod('_debugTemplate', makeTemplateLogMethod(ENTRY_TYPE_DEBUG));
  defineMethod('warn', makeOperationalLogMethod(ENTRY_TYPE_WARN));
  defineMethod('_warnTemplate', makeTemplateLogMethod(ENTRY_TYPE_WARN));
  defineMethod('error', makeOperationalLogMethod(ENTRY_TYPE_ERROR));
  defineMethod('_errorTemplate', makeTemplateLogMethod(ENTRY_TYPE_ERROR));
  defineMethod('trace', makePlainLogMethod(ENTRY_TYPE_TRACE));
  defineMethod('_traceTemplate', makeTemplateLogMethod(ENTRY_TYPE_TRACE));

  defineMethod('with', defaultWith);

  defineMethod(
    'ffAccess',
    family === 'static-only'
      ? function (this: LoggerInstance): void {
          this._state._appendWriterEntry(ENTRY_TYPE_FF_ACCESS);
          throw new TypeError('Feature flag write reached a static-only callsite plan');
        }
      : function (this: LoggerInstance, flagName: string, value: unknown): void {
          const state = this._state;
          const idx = state._appendWriterEntry(ENTRY_TYPE_FF_ACCESS);
          const buf = state._buffer;
          writeBufferMessage(buf, idx, flagName);
          const ffVal = value === null || value === undefined ? 'null' : String(value);
          if (buf._isThreadView && buf._writeLogSystemField !== undefined) {
            buf._writeLogSystemField('ff_value', idx, ffVal);
            return;
          }
          const ffValues = buf.ff_value_values;
          if (ffValues !== undefined) {
            ffValues[idx] = ffVal;
            const ffNulls = buf.ff_value_nulls;
            if (ffNulls !== undefined) {
              ffNulls[idx >>> 3] |= 1 << (idx & 7);
            }
          }
        },
  );

  defineMethod(
    'ffUsage',
    family === 'static-only'
      ? function (this: LoggerInstance): LoggerInstance {
          this._state._appendWriterEntry(ENTRY_TYPE_FF_USAGE);
          throw new TypeError('Feature flag write reached a static-only callsite plan');
        }
      : function (this: LoggerInstance, flagName: string, context?: object): LoggerInstance {
          const state = this._state;
          const idx = state._appendWriterEntry(ENTRY_TYPE_FF_USAGE);
          writeBufferMessage(state._buffer, idx, flagName);
          if (context) {
            if (this.with === defaultWith) {
              defaultWith.call(this, context);
            } else {
              callFluentWithSlow(this, context);
            }
          }
          return this;
        },
  );

  defineMethod('line', function (this: LoggerInstance, lineNumber: number): LoggerInstance {
    const buf = this._state._buffer;
    const idx = buf._writeIndex - 1;
    if (buf._isThreadView && buf.line !== undefined) {
      buf.line(idx, lineNumber);
      return this;
    }
    const values = buf.line_values;
    if (values !== undefined) {
      values[idx] = lineNumber;
      const nulls = buf.line_nulls;
      if (nulls !== undefined) nulls[idx >>> 3] |= 1 << (idx & 7);
    }
    return this;
  });

  defineMethod('error_code', function (this: LoggerInstance, code: string | null | undefined): LoggerInstance {
    const buf = this._state._buffer;
    const idx = buf._writeIndex - 1;
    if (buf._isThreadView && buf._writeLogSystemField !== undefined) {
      buf._writeLogSystemField('error_code', idx, code);
      return this;
    }
    const values = buf.error_code_values;
    if (values !== undefined) {
      values[idx] = code;
      const nulls = buf.error_code_nulls;
      if (nulls !== undefined) nulls[idx >>> 3] |= 1 << (idx & 7);
    }
    return this;
  });

  defineMethod('exception_stack', function (this: LoggerInstance, stack: string | null | undefined): LoggerInstance {
    const buf = this._state._buffer;
    const idx = buf._writeIndex - 1;
    if (buf._isThreadView && buf._writeLogSystemField !== undefined) {
      buf._writeLogSystemField('exception_stack', idx, stack);
      return this;
    }
    const values = buf.exception_stack_values;
    if (values !== undefined) {
      values[idx] = stack;
      const nulls = buf.exception_stack_nulls;
      if (nulls !== undefined) nulls[idx >>> 3] |= 1 << (idx & 7);
    }
    return this;
  });

  defineMethod('ff_value', function (this: LoggerInstance, value: string | null | undefined): LoggerInstance {
    const buf = this._state._buffer;
    const idx = buf._writeIndex - 1;
    if (buf._isThreadView && buf._writeLogSystemField !== undefined) {
      buf._writeLogSystemField('ff_value', idx, value);
      return this;
    }
    const values = buf.ff_value_values;
    if (values !== undefined) {
      values[idx] = value;
      const nulls = buf.ff_value_nulls;
      if (nulls !== undefined) nulls[idx >>> 3] |= 1 << (idx & 7);
    }
    return this;
  });

  defineMethod('uint64_value', function (this: LoggerInstance, value: bigint): LoggerInstance {
    const buf = this._state._buffer;
    const idx = buf._writeIndex - 1;
    if (buf._isThreadView && buf._writeLogSystemField !== undefined) {
      buf._writeLogSystemField('uint64_value', idx, value);
      return this;
    }
    const values = buf.uint64_value_values;
    if (values !== undefined) {
      values[idx] = value;
      const nulls = buf.uint64_value_nulls;
      if (nulls !== undefined) nulls[idx >>> 3] |= 1 << (idx & 7);
    }
    return this;
  });

  Object.defineProperty(proto, 'scope', {
    ...ACCESSOR_DESCRIPTOR,
    get(this: LoggerInstance) {
      return this._state._buffer._scopeValues;
    },
  });

  defineMethod('_setScope', function (this: LoggerInstance, attributes: object): void {
    const buf = this._state._buffer;
    const current = buf._scopeValues;
    const next: object = current !== undefined ? { ...current } : {};

    for (const key of Object.keys(attributes)) {
      const value: unknown = Reflect.get(attributes, key);
      if (value === null) {
        Reflect.deleteProperty(next, key);
      } else if (value !== undefined) {
        Reflect.set(next, key, value);
      }
    }

    buf._scopeValues = Object.freeze(next);
  });

  defineMethod('_prefillScopedAttributesOn', makePrefillScopedAttributes(plan));

  for (const { fieldName } of enumLookup.ordered) {
    const descriptor = enumLookup.byField[fieldName];
    if (descriptor !== undefined) {
      defineMethod(fieldName, makeEnumOverrideSetter(fieldName, descriptor.encode));
    }
  }

  return GeneratedSpanLogger;
}
