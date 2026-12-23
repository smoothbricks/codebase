/**
 * Codegen template builder for `SpanLogger` extending `arrow-builder`'s `ColumnWriter`.
 *
 * Hoists `const _buf = this._state._buffer` per method to eliminate repeated
 * `this._state._buffer` pointer chases, dispatches `_buf._isThreadView` directly
 * to `ThreadSpanView` methods without `Proxy` lane traps, inlines the `{{` / `}}`
 * template fast path, and inlines validity bit stores.
 */

import { type ColumnEntry, type ColumnWriterExtension, generateColumnWriterClass } from '@smoothbricks/arrow-builder';
import type { EnumLookupDescriptor, SchemaEnumLookupDescriptor } from '../../enumMetadata.js';
import type { MessageLayoutFamily, MessagePhysicalLayout } from '../../runtimeHint.js';
import {
  ENTRY_TYPE_DEBUG,
  ENTRY_TYPE_ERROR,
  ENTRY_TYPE_FF_ACCESS,
  ENTRY_TYPE_FF_USAGE,
  ENTRY_TYPE_INFO,
  ENTRY_TYPE_TRACE,
  ENTRY_TYPE_WARN,
} from '../../schema/systemSchema.js';
import { storageLaneOf } from '../../schema/typeGuards.js';
import type { LogSchema } from '../../schema/types.js';
import { generateThreadFastColumnSetters } from './column-setters.js';
import { SPAN_LOGGER_HELPERS } from './helpers.js';

function generateEnumFluentSetters(
  enumFields: readonly EnumLookupDescriptor[],
  enumEncoderNames: Readonly<Record<string, string>>,
): string {
  const setters: string[] = [];
  for (const { fieldName } of enumFields) {
    const encoderName = enumEncoderNames[fieldName];
    setters.push(`
    ${fieldName}(value) {
      const idx = ${encoderName}(value);
      const _buf = this._state._buffer;
      _buf.${fieldName}(_buf._writeIndex - 1, idx);
      return this;
    }`);
  }
  return setters.join('\n');
}

function generateSetScopeMethod(): string {
  return `
    _setScope(attributes) {
      const _buf = this._state._buffer;
      const current = _buf._scopeValues || {};
      const next = { ...current };
      for (const key of Object.keys(attributes)) {
        const value = attributes[key];
        if (value === null) {
          delete next[key];
        } else if (value !== undefined) {
          next[key] = value;
        }
      }
      _buf._scopeValues = Object.freeze(next);
    }`;
}

function generatePrefillScopedAttributesMethod(
  schemaFields: readonly ColumnEntry[],
  enumEncoderNames: Readonly<Record<string, string>>,
): string {
  const columnFills = schemaFields.map(([fieldName, fieldSchema]) => {
    const columnName = fieldName;
    const lmaoType = storageLaneOf(fieldSchema);
    if (lmaoType === 'binary') return '';
    if (lmaoType === 'boolean') {
      return `
      {
        const scopeValue = _scope.${fieldName};
        if (scopeValue !== null && scopeValue !== undefined && buffer._${columnName}_values !== undefined) {
          helpers.fillBooleanBitmapRange(buffer.${columnName}_values, startIdx, endIdx, scopeValue);
          helpers.fillNullBitmapRange(buffer.${columnName}_nulls, startIdx, endIdx);
        }
      }`;
    }
    const enumEncoderName = enumEncoderNames[fieldName];
    const valueExpr =
      lmaoType === 'enum' && enumEncoderName !== undefined ? `${enumEncoderName}(scopeValue)` : 'scopeValue';
    if (lmaoType === 'category' || lmaoType === 'text') {
      return `
      {
        const scopeValue = _scope.${fieldName};
        if (scopeValue !== null && scopeValue !== undefined && buffer._${columnName}_values !== undefined) {
          const values = buffer.${columnName}_values;
          for (let i = startIdx; i < endIdx; i++) {
            values[i] = scopeValue;
          }
          helpers.fillNullBitmapRange(buffer.${columnName}_nulls, startIdx, endIdx);
        }
      }`;
    }
    return `
      {
        const scopeValue = _scope.${fieldName};
        if (scopeValue !== null && scopeValue !== undefined && buffer._${columnName}_values !== undefined) {
          buffer.${columnName}_values.fill(${valueExpr}, startIdx, endIdx);
          helpers.fillNullBitmapRange(buffer.${columnName}_nulls, startIdx, endIdx);
        }
      }`;
  });

  if (columnFills.every((chunk) => chunk.length === 0)) {
    return `
    _prefillScopedAttributesOn() {}`;
  }
  return `
    _prefillScopedAttributesOn(buffer) {
      const _scope = buffer._scopeValues;
      if (!_scope) return;
      let _hasScope = false;
      for (const _k in _scope) { _hasScope = true; break; }
      if (!_hasScope) return;
      const startIdx = buffer._writeIndex;
      const endIdx = buffer._capacity;
      if (startIdx >= endIdx) return;
      ${columnFills.join('\n')}
    }`;
}

export function buildSpanLoggerExtension(
  schema: LogSchema,
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
  eagerColumns: readonly string[],
  enumLookup: SchemaEnumLookupDescriptor,
): ColumnWriterExtension {
  const enumEncoderNames: Record<string, string> = {};
  const enumFieldNames = new Set<string>();
  const enumEncoderBindings = enumLookup.ordered.map(({ fieldName }, index) => {
    const encoderName = `encodeEnum${index}`;
    enumEncoderNames[fieldName] = encoderName;
    enumFieldNames.add(fieldName);
    return `  const ${encoderName} = enumLookup.byField[${JSON.stringify(fieldName)}].encode;`;
  });

  const setScopeMethod = generateSetScopeMethod();
  const prefillMethod = generatePrefillScopedAttributesMethod(schema._columns, enumEncoderNames);
  const threadFastSetters = generateThreadFastColumnSetters(schema._columns, eagerColumns, enumFieldNames);
  const enumFluentSetters = generateEnumFluentSetters(enumLookup.ordered, enumEncoderNames);

  const staticMessageWrite = (entryType: number): string => {
    switch (messagePhysicalLayout) {
      case 'current':
        return `const _buf = _st._buffer;
      if (_buf._isThreadView) {
        _buf._commitStaticTemplate(idx, vocabularyIndex);
      } else {
        const localMessageId = _st._physicalLayoutPlan.encodeLocalMessage(vocabularyIndex);
        if (localMessageId === 0) {
          _buf.message_values[idx] = helpers.decodeVocabularyMessage(_buf._vocabularyGeneration, vocabularyIndex);
        } else {
          _buf._messageIds[idx] = localMessageId;
        }
      }`;
      case 'specialized':
        return '_st._buffer._logHeaders[idx] = vocabularyIndex + 1;';
      case 'packed':
        return `if (vocabularyIndex > 0x00fffffe) throw new RangeError('Packed message dense index exceeds 0xFFFFFE');
      _st._buffer._rowHeaders[idx] = ((((vocabularyIndex + 1) << 8) | ${entryType}) >>> 0);`;
    }
  };

  const dynNormWrite =
    messageLayoutFamily === 'static-only'
      ? `throw new TypeError('Dynamic log write reached a static-only callsite plan');`
      : `const _msg = message.indexOf('{{') === -1 && message.indexOf('}}') === -1 ? message : message.replaceAll('{{', '{').replaceAll('}}', '}');
      const _buf = _st._buffer;
      if (_buf._isThreadView) _buf.message(idx, _msg);
      else _buf.message_values[idx] = _msg;`;
  const dynRawWrite =
    messageLayoutFamily === 'static-only'
      ? `throw new TypeError('Dynamic log write reached a static-only callsite plan');`
      : `const _buf = _st._buffer;
      if (_buf._isThreadView) _buf.message(idx, message);
      else _buf.message_values[idx] = message;`;
  const dynFlagWrite =
    messageLayoutFamily === 'static-only'
      ? `throw new TypeError('Feature flag write reached a static-only callsite plan');`
      : `const _buf = _st._buffer;
      if (_buf._isThreadView) _buf.message(idx, flagName);
      else _buf.message_values[idx] = flagName;`;

  return {
    preallocatedColumns: eagerColumns,
    classPreamble: `
  const ENTRY_TYPE_INFO = ${ENTRY_TYPE_INFO};
  const ENTRY_TYPE_DEBUG = ${ENTRY_TYPE_DEBUG};
  const ENTRY_TYPE_WARN = ${ENTRY_TYPE_WARN};
  const ENTRY_TYPE_ERROR = ${ENTRY_TYPE_ERROR};
  const ENTRY_TYPE_TRACE = ${ENTRY_TYPE_TRACE};
  const ENTRY_TYPE_FF_ACCESS = ${ENTRY_TYPE_FF_ACCESS};
  const ENTRY_TYPE_FF_USAGE = ${ENTRY_TYPE_FF_USAGE};
${enumEncoderBindings.join('\n')}
`,
    methods: `info(message, fields) {
      const _st = this._state;
      const idx = _st._appendWriterEntry(ENTRY_TYPE_INFO);
      ${dynNormWrite}
      if (fields !== undefined) this.with(fields);
      return this;
    }

    _infoTemplate(vocabularyIndex) {
      const _st = this._state;
      const idx = _st._appendWriterEntry(ENTRY_TYPE_INFO);
      ${messageLayoutFamily === 'dynamic-only' ? `throw new TypeError('Static log write reached a dynamic-only callsite plan');` : staticMessageWrite(ENTRY_TYPE_INFO)}
      return this;
    }

    debug(message) {
      const _st = this._state;
      const idx = _st._appendWriterEntry(ENTRY_TYPE_DEBUG);
      ${dynRawWrite}
      return this;
    }

    _debugTemplate(vocabularyIndex) {
      const _st = this._state;
      const idx = _st._appendWriterEntry(ENTRY_TYPE_DEBUG);
      ${messageLayoutFamily === 'dynamic-only' ? `throw new TypeError('Static log write reached a dynamic-only callsite plan');` : staticMessageWrite(ENTRY_TYPE_DEBUG)}
      return this;
    }

    warn(message, fields) {
      const _st = this._state;
      const idx = _st._appendWriterEntry(ENTRY_TYPE_WARN);
      ${dynNormWrite}
      if (fields !== undefined) this.with(fields);
      return this;
    }

    _warnTemplate(vocabularyIndex) {
      const _st = this._state;
      const idx = _st._appendWriterEntry(ENTRY_TYPE_WARN);
      ${messageLayoutFamily === 'dynamic-only' ? `throw new TypeError('Static log write reached a dynamic-only callsite plan');` : staticMessageWrite(ENTRY_TYPE_WARN)}
      return this;
    }

    error(message, fields) {
      const _st = this._state;
      const idx = _st._appendWriterEntry(ENTRY_TYPE_ERROR);
      ${dynNormWrite}
      if (fields !== undefined) this.with(fields);
      return this;
    }

    _errorTemplate(vocabularyIndex) {
      const _st = this._state;
      const idx = _st._appendWriterEntry(ENTRY_TYPE_ERROR);
      ${messageLayoutFamily === 'dynamic-only' ? `throw new TypeError('Static log write reached a dynamic-only callsite plan');` : staticMessageWrite(ENTRY_TYPE_ERROR)}
      return this;
    }

    trace(message) {
      const _st = this._state;
      const idx = _st._appendWriterEntry(ENTRY_TYPE_TRACE);
      ${dynRawWrite}
      return this;
    }

    _traceTemplate(vocabularyIndex) {
      const _st = this._state;
      const idx = _st._appendWriterEntry(ENTRY_TYPE_TRACE);
      ${messageLayoutFamily === 'dynamic-only' ? `throw new TypeError('Static log write reached a dynamic-only callsite plan');` : staticMessageWrite(ENTRY_TYPE_TRACE)}
      return this;
    }

    with(attributes) {
      for (const key in attributes) {
        const value = attributes[key];
        if (value === null || value === undefined) continue;
        const setter = this[key];
        if (typeof setter === 'function') setter.call(this, value);
      }
      return this;
    }

    ffAccess(flagName, value) {
      const _st = this._state;
      const idx = _st._appendWriterEntry(ENTRY_TYPE_FF_ACCESS);
      ${dynFlagWrite}
      ${
        messageLayoutFamily === 'static-only'
          ? ''
          : `const _ffVal = value === null || value === undefined ? 'null' : String(value);
      if (_buf._isThreadView) {
        _buf._writeLogSystemField('ff_value', idx, _ffVal);
      } else if (_buf.ff_value_values) {
        _buf.ff_value_values[idx] = _ffVal;
        if (_buf.ff_value_nulls) _buf.ff_value_nulls[idx >>> 3] |= 1 << (idx & 7);
      }`
      }
    }

    ffUsage(flagName, context) {
      const _st = this._state;
      const idx = _st._appendWriterEntry(ENTRY_TYPE_FF_USAGE);
      ${dynFlagWrite}
      if (context) this.with(context);
      return this;
    }

    line(lineNumber) {
      const _buf = this._state._buffer;
      const idx = _buf._writeIndex - 1;
      if (_buf._isThreadView) {
        _buf.line(idx, lineNumber);
        return this;
      }
      if (_buf.line_values) {
        _buf.line_values[idx] = lineNumber;
        if (_buf.line_nulls) _buf.line_nulls[idx >>> 3] |= 1 << (idx & 7);
      }
      return this;
    }

    error_code(code) {
      const _buf = this._state._buffer;
      const idx = _buf._writeIndex - 1;
      if (_buf._isThreadView) {
        _buf._writeLogSystemField('error_code', idx, code);
        return this;
      }
      if (_buf.error_code_values) {
        _buf.error_code_values[idx] = code;
        if (_buf.error_code_nulls) _buf.error_code_nulls[idx >>> 3] |= 1 << (idx & 7);
      }
      return this;
    }

    exception_stack(stack) {
      const _buf = this._state._buffer;
      const idx = _buf._writeIndex - 1;
      if (_buf._isThreadView) {
        _buf._writeLogSystemField('exception_stack', idx, stack);
        return this;
      }
      if (_buf.exception_stack_values) {
        _buf.exception_stack_values[idx] = stack;
        if (_buf.exception_stack_nulls) _buf.exception_stack_nulls[idx >>> 3] |= 1 << (idx & 7);
      }
      return this;
    }

    ff_value(value) {
      const _buf = this._state._buffer;
      const idx = _buf._writeIndex - 1;
      if (_buf._isThreadView) {
        _buf._writeLogSystemField('ff_value', idx, value);
        return this;
      }
      if (_buf.ff_value_values) {
        _buf.ff_value_values[idx] = value;
        if (_buf.ff_value_nulls) _buf.ff_value_nulls[idx >>> 3] |= 1 << (idx & 7);
      }
      return this;
    }

    uint64_value(value) {
      const _buf = this._state._buffer;
      const idx = _buf._writeIndex - 1;
      if (_buf._isThreadView) {
        _buf._writeLogSystemField('uint64_value', idx, value);
        return this;
      }
      if (_buf.uint64_value_values) {
        _buf.uint64_value_values[idx] = value;
        if (_buf.uint64_value_nulls) _buf.uint64_value_nulls[idx >>> 3] |= 1 << (idx & 7);
      }
      return this;
    }

    get scope() {
      return this._state._buffer._scopeValues;
    }

    ${setScopeMethod}

    ${prefillMethod}

    ${threadFastSetters}

    ${enumFluentSetters}
`,
    dependencies: {
      helpers: SPAN_LOGGER_HELPERS,
      enumLookup,
    },
  };
}

export function generateStateBoundSpanLoggerClass(schema: LogSchema, extension: ColumnWriterExtension): string {
  const source = generateColumnWriterClass(schema, 'GeneratedSpanLogger', extension);
  const constructorStart = source.indexOf('    constructor(buffer) {');
  const firstSetter = schema._columnNames[0];
  const methodsStart = source.indexOf(
    firstSetter === undefined ? '\n    info(message, fields) {' : `\n    ${firstSetter}(value) {`,
    constructorStart,
  );
  if (constructorStart < 0 || methodsStart < 0) {
    throw new Error('Failed to locate generated SpanLogger class boundaries');
  }
  const stateConstructor = '    constructor(state) {\n      this._state = state;\n    }\n';
  const columnSettersAndRest = source.slice(methodsStart + 1);
  // Hoist `const _buf = this._state._buffer;` inside generated arrow-builder column setters (`const idx = this._writeIndex;`)
  const splitPoint = columnSettersAndRest.indexOf('\n    info(message, fields) {');
  if (splitPoint >= 0) {
    const settersOnly = columnSettersAndRest
      .slice(0, splitPoint)
      .replaceAll(
        'const idx = this._writeIndex;',
        'const _buf = this._state._buffer;\n    const idx = _buf._writeIndex - 1;',
      )
      .replaceAll('this._buffer', '_buf')
      .replaceAll('this._writeIndex', '(_buf._writeIndex - 1)');
    const extensionMethods = columnSettersAndRest
      .slice(splitPoint)
      .replaceAll('this._buffer', 'this._state._buffer')
      .replaceAll('this._writeIndex', '(this._state._buffer._writeIndex - 1)');
    return source.slice(0, constructorStart) + stateConstructor + settersOnly + extensionMethods;
  }
  return (source.slice(0, constructorStart) + stateConstructor + columnSettersAndRest)
    .replaceAll('this._buffer', 'this._state._buffer')
    .replaceAll('this._writeIndex', '(this._state._buffer._writeIndex - 1)');
}
