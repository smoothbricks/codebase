import { bufferHelpers, type ColumnEntry } from '@smoothbricks/arrow-builder';
import { resolveEnumLookupDescriptor, type SchemaEnumLookupDescriptor } from '../../enumMetadata.js';
import type { MessageLayoutFamily, MessagePhysicalLayout } from '../../runtimeHint.js';
import type { LogSchema } from '../../schema/types.js';
import type { FixedPositionWriterExtension } from './types.js';

/** Generate a state-bound setter for one schema attribute and literal row. */
function generateSetterMethod(fieldName: string, enumEncoderName: string | undefined, position: number): string {
  const value = enumEncoderName ? `${enumEncoderName}(value)` : 'value';
  return `
    ${fieldName}(value) {
      this._state._spanBuffer.${fieldName}(${position}, ${value});
      return this;
    }`;
}

/**
 * Generate with() method code - bulk attribute setting.
 * UNROLLED per-column single-read checks for zero Object.entries overhead.
 */
function generateWithMethod(
  schemaFields: readonly ColumnEntry[],
  enumEncoderNames: Readonly<Record<string, string>>,
  position: number,
): string {
  const columnWrites = schemaFields.map(([fieldName], idx) => {
    const enumEncoderName = enumEncoderNames[fieldName];
    const localVar = `__v${idx}`;
    const valueExpr = enumEncoderName ? `${enumEncoderName}(${localVar})` : localVar;

    return `
      const ${localVar} = attributes.${fieldName};
      if (${localVar} !== undefined && ${localVar} !== null) {
        this._state._spanBuffer.${fieldName}(${position}, ${valueExpr});
      }`;
  });

  return `
    with(attributes) {
      ${columnWrites.join('\n')}
      return this;
    }`;
}

/**
 * Generate the complete fixed-position writer class code.
 */
export function generateFixedPositionWriterClass(
  schema: LogSchema,
  position: number,
  className: string,
  extension?: FixedPositionWriterExtension,
  eagerColumns: readonly string[] = [],
  enumLookup: SchemaEnumLookupDescriptor = resolveEnumLookupDescriptor(schema),
): string {
  const schemaFields = schema._columns;
  void eagerColumns;
  const enumEncoderNames: Record<string, string> = {};
  const enumEncoderBindings = enumLookup.ordered.map(({ fieldName }, index) => {
    const encoderName = `encodeEnum${index}`;
    enumEncoderNames[fieldName] = encoderName;
    return `  const ${encoderName} = enumLookup.byField[${JSON.stringify(fieldName)}].encode;`;
  });

  const setterMethods = schemaFields.map(([fieldName]) =>
    generateSetterMethod(fieldName, enumEncoderNames[fieldName], position),
  );

  const withMethod = generateWithMethod(schemaFields, enumEncoderNames, position);

  const extensionMethods = extension?.methods
    ? `\n${extension.methods
        .trim()
        .split('\n')
        .map((line) => `    ${line}`)
        .join('\n')}`
    : '';

  return `
  'use strict';
${enumEncoderBindings.join('\n')}

  class ${className} {
    constructor(state) {
    this._state = state;
    }

    ${withMethod}

    ${setterMethods.join('\n')}
${extensionMethods}
  }

  return ${className};
`;
}

/** Result-row system setters, specialized once for the plan's message layout family. */
function createResultWriterExtension(messageLayoutFamily: MessageLayoutFamily): FixedPositionWriterExtension {
  const messageWrite =
    messageLayoutFamily === 'static-only'
      ? 'this._state._spanBuffer._terminalMessage = text;'
      : 'const _buf = this._state._spanBuffer; if (_buf._isThreadView) _buf.message(1, text); else _buf.message_values[1] = text;';
  return {
    methods: `
message(text) {
  ${messageWrite}
  return this;
}

line(lineNumber) {
  this._state._spanBuffer.line(1, lineNumber);
  return this;
}

uint64_value(value) {
  this._state._spanBuffer.uint64_value(1, value);
  return this;
}
`,
  };
}

/**
 * Generate ResultWriter class code for a schema.
 * ResultWriter writes to position 1 (result row).
 */
export function generateResultWriterClass(
  schema: LogSchema,
  messageLayoutFamily: MessageLayoutFamily = 'mixed',
  _messagePhysicalLayout: MessagePhysicalLayout = 'current',
  eagerColumns: readonly string[] = [],
  enumLookup: SchemaEnumLookupDescriptor = resolveEnumLookupDescriptor(schema),
): string {
  return generateFixedPositionWriterClass(
    schema,
    1,
    'GeneratedResultWriter',
    createResultWriterExtension(messageLayoutFamily),
    eagerColumns,
    enumLookup,
  );
}

/** Compile the rendered result-writer source with new Function (string-codegen runtimes only). */
export function compileResultWriterClass(
  schema: LogSchema,
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
  eagerColumns: readonly string[],
  enumLookup: SchemaEnumLookupDescriptor,
): unknown {
  const classCode = generateResultWriterClass(
    schema,
    messageLayoutFamily,
    messagePhysicalLayout,
    eagerColumns,
    enumLookup,
  ).trim();

  // oxlint-disable-next-line react-doctor/no-eval -- JIT codegen compiles static schema writer class
  const factory = new Function('helpers', 'enumLookup', classCode);
  return factory(bufferHelpers, enumLookup);
}
