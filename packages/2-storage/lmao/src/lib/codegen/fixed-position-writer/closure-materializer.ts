import type { EnumLookupDescriptor, SchemaEnumLookupDescriptor } from '../../enumMetadata.js';
import type { MessageLayoutFamily } from '../../runtimeHint.js';
import type { LogSchema } from '../../schema/types.js';
import type { AnySpanBuffer } from '../../types.js';
import type { WriterState } from './types.js';

interface RuntimeFixedWriter {
  readonly _state: WriterState;
}

interface CallableColumnWriter {
  call<V>(thisArg: AnySpanBuffer, pos: number, val: V): unknown;
}

interface FixedFieldPlan {
  readonly fieldName: string;
  readonly setterDescriptor: PropertyDescriptor;
  writeWithProto<V>(buffer: AnySpanBuffer, proto: object | null, rawValue: V): void;
}

type EnumEncodeFn = EnumLookupDescriptor['encode'];

/** Compiled class members are non-enumerable; every closure-installed member must match. */
function asClassMemberDescriptor(descriptor: PropertyDescriptor): PropertyDescriptor {
  descriptor.enumerable = false;
  return descriptor;
}

/**
 * Build one schema field's fast monomorphic writer plan with a 1-slot prototype-method IC,
 * eliminating `Reflect.get(buffer, fieldName)` after the first call on a given `SpanBuffer` class.
 */
function createFixedFieldPlan(fieldName: string, encode: EnumEncodeFn | undefined, position: number): FixedFieldPlan {
  let cachedProto: object | null = null;
  let cachedWriter: CallableColumnWriter | null = null;

  const resolveSlow = <V>(buffer: AnySpanBuffer, proto: object | null, encodedValue: V): void => {
    const columnWriter: unknown = Reflect.get(buffer, fieldName);
    if (typeof columnWriter !== 'function') {
      throw new TypeError(`SpanBuffer column writer ${JSON.stringify(fieldName)} is not callable`);
    }
    if (proto !== null && Reflect.get(proto, fieldName) === columnWriter) {
      cachedProto = proto;
      cachedWriter = columnWriter;
    }
    columnWriter.call(buffer, position, encodedValue);
  };

  const methods = encode
    ? {
        [fieldName](this: RuntimeFixedWriter, value: string) {
          const encoded = encode(value);
          const buffer = this._state._spanBuffer;
          const proto = Reflect.getPrototypeOf(buffer);
          if (proto === cachedProto && cachedWriter !== null) {
            cachedWriter.call(buffer, position, encoded);
            return this;
          }
          resolveSlow(buffer, proto, encoded);
          return this;
        },
      }
    : {
        [fieldName](this: RuntimeFixedWriter, value: unknown) {
          const buffer = this._state._spanBuffer;
          const proto = Reflect.getPrototypeOf(buffer);
          if (proto === cachedProto && cachedWriter !== null) {
            cachedWriter.call(buffer, position, value);
            return this;
          }
          resolveSlow(buffer, proto, value);
          return this;
        },
      };

  const descriptor = Object.getOwnPropertyDescriptor(methods, fieldName);
  if (!descriptor) {
    throw new Error(`Failed to create writer setter ${JSON.stringify(fieldName)}`);
  }

  const writeWithProto = encode
    ? <V>(buffer: AnySpanBuffer, proto: object | null, rawValue: V): void => {
        const encoded = encode(rawValue);
        if (proto === cachedProto && cachedWriter !== null) {
          cachedWriter.call(buffer, position, encoded);
          return;
        }
        resolveSlow(buffer, proto, encoded);
      }
    : <V>(buffer: AnySpanBuffer, proto: object | null, rawValue: V): void => {
        if (proto === cachedProto && cachedWriter !== null) {
          cachedWriter.call(buffer, position, rawValue);
          return;
        }
        resolveSlow(buffer, proto, rawValue);
      };

  return {
    fieldName,
    setterDescriptor: asClassMemberDescriptor(descriptor),
    writeWithProto,
  };
}

/** Preserve the generated writer's schema order and enum-binding semantics. */
function createFixedFieldPlans(
  schema: LogSchema,
  enumLookup: SchemaEnumLookupDescriptor,
  position: number,
): readonly FixedFieldPlan[] {
  const enumFieldNames = new Set<string>();
  for (const { fieldName } of enumLookup.ordered) enumFieldNames.add(fieldName);

  return schema._columns.map(([fieldName]) => {
    if (!enumFieldNames.has(fieldName)) {
      return createFixedFieldPlan(fieldName, undefined, position);
    }
    const descriptor = enumLookup.byField[fieldName];
    if (!descriptor) {
      throw new TypeError(`Enum lookup for ${JSON.stringify(fieldName)} is missing`);
    }
    return createFixedFieldPlan(fieldName, descriptor.encode, position);
  });
}

/** Install the schema-specific fluent API with class-member-equivalent descriptors. */
function installFixedWriterMethods(prototype: object, plans: readonly FixedFieldPlan[], position: number): void {
  const plansLen = plans.length;
  const bulkMethods = {
    with(this: RuntimeFixedWriter, attributes: object) {
      const buffer = this._state._spanBuffer;
      const proto = Reflect.getPrototypeOf(buffer);
      for (let i = 0; i < plansLen; i += 1) {
        const plan = plans[i];
        if (plan === undefined) continue;
        const value: unknown = Reflect.get(attributes, plan.fieldName);
        if (value !== undefined && value !== null) {
          plan.writeWithProto(buffer, proto, value);
        }
      }
      return this;
    },
    uint64_value(this: RuntimeFixedWriter, value: bigint) {
      this._state._spanBuffer.uint64_value(position, value);
      return this;
    },
  };
  const withDescriptor = Object.getOwnPropertyDescriptor(bulkMethods, 'with');
  if (!withDescriptor) throw new Error('Failed to create writer.with');
  Object.defineProperty(prototype, 'with', asClassMemberDescriptor(withDescriptor));

  for (let i = 0; i < plansLen; i += 1) {
    const plan = plans[i];
    if (plan !== undefined) {
      Object.defineProperty(prototype, plan.fieldName, plan.setterDescriptor);
    }
  }

  const uint64Descriptor = Object.getOwnPropertyDescriptor(bulkMethods, 'uint64_value');
  if (!uint64Descriptor) throw new Error('Failed to create writer.uint64_value');
  Object.defineProperty(prototype, 'uint64_value', asClassMemberDescriptor(uint64Descriptor));
}

/** Result-row message lane accessor for mixed/dynamic layouts. */
function messageLaneOf(buffer: AnySpanBuffer): (string | undefined)[] {
  const lane = buffer.message_values;
  if (lane === undefined) {
    throw new TypeError('SpanBuffer has no message_values lane for the result row');
  }
  return lane;
}

/** Install result-row system setters mirroring createResultWriterExtension without source text. */
function installResultSystemMethods(prototype: object, messageLayoutFamily: MessageLayoutFamily): void {
  const methods =
    messageLayoutFamily === 'static-only'
      ? {
          message(this: RuntimeFixedWriter, text: string) {
            this._state._spanBuffer._terminalMessage = text;
            return this;
          },
        }
      : {
          message(this: RuntimeFixedWriter, text: string) {
            const buf = this._state._spanBuffer;
            if (buf._isThreadView) buf.message(1, text);
            else messageLaneOf(buf)[1] = text;
            return this;
          },
        };
  const messageDescriptor = Object.getOwnPropertyDescriptor(methods, 'message');
  if (!messageDescriptor) throw new Error('Failed to create ResultWriter.message');
  Object.defineProperty(prototype, 'message', asClassMemberDescriptor(messageDescriptor));

  const lineMethods = {
    line(this: RuntimeFixedWriter, lineNumber: number) {
      this._state._spanBuffer.line(1, lineNumber);
      return this;
    },
  };
  const lineDescriptor = Object.getOwnPropertyDescriptor(lineMethods, 'line');
  if (!lineDescriptor) throw new Error('Failed to create ResultWriter.line');
  Object.defineProperty(prototype, 'line', asClassMemberDescriptor(lineDescriptor));
}

/** Build one source-authored constructor for an existing TagWriter cache key. */
export function createStaticTagWriterConstructor(schema: LogSchema, enumLookup: SchemaEnumLookupDescriptor): unknown {
  class GeneratedTagWriter {
    readonly _state: WriterState;

    constructor(state: WriterState) {
      this._state = state;
    }
  }

  installFixedWriterMethods(GeneratedTagWriter.prototype, createFixedFieldPlans(schema, enumLookup, 0), 0);
  return GeneratedTagWriter;
}

/** Assemble a ResultWriter class from closures (workerd-safe: no string codegen). */
export function createClosureResultWriterConstructor(
  schema: LogSchema,
  messageLayoutFamily: MessageLayoutFamily,
  enumLookup: SchemaEnumLookupDescriptor,
): unknown {
  class GeneratedResultWriter {
    readonly _state: WriterState;

    constructor(state: WriterState) {
      this._state = state;
    }
  }

  installFixedWriterMethods(GeneratedResultWriter.prototype, createFixedFieldPlans(schema, enumLookup, 1), 1);
  installResultSystemMethods(GeneratedResultWriter.prototype, messageLayoutFamily);
  return GeneratedResultWriter;
}
