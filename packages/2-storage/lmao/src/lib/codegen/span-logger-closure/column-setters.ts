import { isThreadSystemColumn } from '../../wasm/schemaBlob.js';
import {
  type BigIntColumnLane,
  bigIntLaneOf,
  type BinaryColumnLane,
  binaryLaneOf,
  bitmapOf,
  type CallableBufferColumnSetter,
  type CallableLaneGetter,
  type EnumEncodeFn,
  type LoggerInstance,
  type NumericColumnLane,
  numericLaneOf,
  type SpanBufferView,
  type SpanLoggerColumnPlan,
  type StringColumnLane,
  stringLaneOf,
} from './types.js';

export type FluentLoggerSetter = (this: LoggerInstance, value: unknown) => LoggerInstance;

function findPrototypeGetter<L>(
  proto: object | null,
  key: string,
  validate: (sample: unknown) => L,
  buf: SpanBufferView,
): CallableLaneGetter<L> | null {
  for (let cur: object | null = proto; cur !== null; cur = Reflect.getPrototypeOf(cur)) {
    const desc = Object.getOwnPropertyDescriptor(cur, key);
    if (desc !== undefined) {
      if (typeof desc.get === 'function') {
        validate(desc.get.call(buf));
        return desc.get;
      }
      return null;
    }
  }
  return null;
}

function resolveThreadMethod(proto: object | null, fieldName: string | undefined): CallableBufferColumnSetter | null {
  if (proto === null || fieldName === undefined) return null;
  if (Reflect.get(proto, '_isThreadView') !== true) return null;
  const method: unknown = Reflect.get(proto, fieldName);
  return typeof method === 'function' ? method : null;
}

function freezeBinaryPayload(value: unknown): BinaryColumnLane[number] {
  if (value === null || value === undefined) return value;
  if (value instanceof Uint8Array) return value;
  if (typeof value === 'object') {
    Object.freeze(value);
    return value;
  }
  if (
    typeof value === 'string' ||
    typeof value === 'number' ||
    typeof value === 'boolean' ||
    typeof value === 'bigint'
  ) {
    return value;
  }
  return String(value);
}

function toNumberCell(value: unknown): number {
  return typeof value === 'number' ? value : Number(value);
}

function toBigIntCell(value: unknown): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' || typeof value === 'string' || typeof value === 'boolean') {
    return BigInt(value);
  }
  throw new TypeError('Cannot convert value to a BigInt');
}

function toStringCell(value: unknown): string | null | undefined {
  if (value === undefined || value === null) return value;
  return typeof value === 'string' ? value : String(value);
}

function makeTypedColumnSetter<L>(
  threadFieldName: string | undefined,
  coerceThreadBool: boolean,
  valuesKey: string,
  nullsKey: string,
  hasNulls: boolean,
  isPreallocated: boolean,
  validateLane: (raw: unknown) => L,
  writeCell: (lane: L, idx: number, value: unknown) => void,
): FluentLoggerSetter {
  let cachedProto: object | null = null;
  let cachedThreadWriter: CallableBufferColumnSetter | null = null;
  let cachedValuesGet: CallableLaneGetter<L> | null = null;
  let cachedNullsGet: CallableLaneGetter<Uint8Array> | null = null;

  if (isPreallocated) {
    if (hasNulls) {
      return function (this: LoggerInstance, value: unknown): LoggerInstance {
        const buf = this._state._buffer;
        const idx = buf._writeIndex - 1;
        if (buf._isThreadView) {
          const proto = Reflect.getPrototypeOf(buf);
          if (proto !== cachedProto || cachedThreadWriter === null) {
            cachedThreadWriter = resolveThreadMethod(proto, threadFieldName);
            cachedProto = proto;
          }
          if (cachedThreadWriter !== null) {
            cachedThreadWriter.call(buf, idx, coerceThreadBool ? Boolean(value) : value);
            return this;
          }
        }
        bitmapOf(Reflect.get(buf, nullsKey))[idx >>> 3] |= 1 << (idx & 7);
        writeCell(validateLane(Reflect.get(buf, valuesKey)), idx, value);
        return this;
      };
    }
    return function (this: LoggerInstance, value: unknown): LoggerInstance {
      const buf = this._state._buffer;
      const idx = buf._writeIndex - 1;
      if (buf._isThreadView) {
        const proto = Reflect.getPrototypeOf(buf);
        if (proto !== cachedProto || cachedThreadWriter === null) {
          cachedThreadWriter = resolveThreadMethod(proto, threadFieldName);
          cachedProto = proto;
        }
        if (cachedThreadWriter !== null) {
          cachedThreadWriter.call(buf, idx, coerceThreadBool ? Boolean(value) : value);
          return this;
        }
      }
      writeCell(validateLane(Reflect.get(buf, valuesKey)), idx, value);
      return this;
    };
  }

  if (hasNulls) {
    return function (this: LoggerInstance, value: unknown): LoggerInstance {
      const buf = this._state._buffer;
      const idx = buf._writeIndex - 1;
      const proto = Reflect.getPrototypeOf(buf);
      if (proto === cachedProto) {
        if (cachedThreadWriter !== null) {
          cachedThreadWriter.call(buf, idx, coerceThreadBool ? Boolean(value) : value);
          return this;
        }
        if (cachedValuesGet !== null && cachedNullsGet !== null) {
          cachedNullsGet.call(buf)[idx >>> 3] |= 1 << (idx & 7);
          writeCell(cachedValuesGet.call(buf), idx, value);
          return this;
        }
      }
      const threadWriter = resolveThreadMethod(proto, threadFieldName);
      if (proto !== null && threadWriter !== null) {
        cachedProto = proto;
        cachedThreadWriter = threadWriter;
        cachedValuesGet = null;
        cachedNullsGet = null;
        threadWriter.call(buf, idx, coerceThreadBool ? Boolean(value) : value);
        return this;
      }
      const nullGet = findPrototypeGetter(proto, nullsKey, bitmapOf, buf);
      const valGet = findPrototypeGetter(proto, valuesKey, validateLane, buf);
      if (proto !== null && valGet !== null && nullGet !== null) {
        cachedProto = proto;
        cachedThreadWriter = null;
        cachedValuesGet = valGet;
        cachedNullsGet = nullGet;
        nullGet.call(buf)[idx >>> 3] |= 1 << (idx & 7);
        writeCell(valGet.call(buf), idx, value);
        return this;
      }
      bitmapOf(Reflect.get(buf, nullsKey))[idx >>> 3] |= 1 << (idx & 7);
      writeCell(validateLane(Reflect.get(buf, valuesKey)), idx, value);
      return this;
    };
  }

  return function (this: LoggerInstance, value: unknown): LoggerInstance {
    const buf = this._state._buffer;
    const idx = buf._writeIndex - 1;
    const proto = Reflect.getPrototypeOf(buf);
    if (proto === cachedProto) {
      if (cachedThreadWriter !== null) {
        cachedThreadWriter.call(buf, idx, coerceThreadBool ? Boolean(value) : value);
        return this;
      }
      if (cachedValuesGet !== null) {
        writeCell(cachedValuesGet.call(buf), idx, value);
        return this;
      }
    }
    const threadWriter = resolveThreadMethod(proto, threadFieldName);
    if (proto !== null && threadWriter !== null) {
      cachedProto = proto;
      cachedThreadWriter = threadWriter;
      cachedValuesGet = null;
      threadWriter.call(buf, idx, coerceThreadBool ? Boolean(value) : value);
      return this;
    }
    const valGet = findPrototypeGetter(proto, valuesKey, validateLane, buf);
    if (proto !== null && valGet !== null) {
      cachedProto = proto;
      cachedThreadWriter = null;
      cachedValuesGet = valGet;
      writeCell(valGet.call(buf), idx, value);
      return this;
    }
    writeCell(validateLane(Reflect.get(buf, valuesKey)), idx, value);
    return this;
  };
}

/** Build one state-bound schema column setter specialized to its concrete storage lane. */
export function makeStateBoundSetter(column: SpanLoggerColumnPlan): FluentLoggerSetter {
  const { name, schemaType, mode } = column;
  const isPreallocated = mode === 'preallocated';
  const nullsKey = isPreallocated ? `_${name}_nulls` : `${name}_nulls`;
  const valuesKey = isPreallocated ? `_${name}_values` : `${name}_values`;
  const hasNulls = mode !== 'eager';
  const threadName = isThreadSystemColumn(name) ? undefined : name;

  if (schemaType === 'boolean') {
    return makeTypedColumnSetter<Uint8Array>(
      threadName,
      true,
      valuesKey,
      nullsKey,
      hasNulls,
      isPreallocated,
      bitmapOf,
      (values, idx, value) => {
        const byteIdx = idx >>> 3;
        const bitMask = 1 << (idx & 7);
        if (value) values[byteIdx] |= bitMask;
        else values[byteIdx] &= ~bitMask;
      },
    );
  }

  if (schemaType === 'enum') {
    const lookupKey = `_${name}_enumLookup`;
    const enumValuesKey = `${name}_enumValues`;
    return function (this: LoggerInstance, value: unknown): LoggerInstance {
      const buf = this._state._buffer;
      const idx = buf._writeIndex - 1;
      const lookup: unknown = Reflect.get(this, lookupKey);
      if (!(lookup instanceof Map)) {
        throw new TypeError(`Enum lookup ${lookupKey} is not initialized (buffer has no enumValues).`);
      }
      const enumIndex: unknown = lookup.get(value);
      if (typeof enumIndex !== 'number') {
        const enumValues: unknown = Reflect.get(buf, enumValuesKey);
        throw new Error(
          `Invalid enum value "${String(value)}" for field "${name}". Valid values: ${Array.isArray(enumValues) ? enumValues.join(', ') : ''}`,
        );
      }
      if (hasNulls) bitmapOf(Reflect.get(buf, nullsKey))[idx >>> 3] |= 1 << (idx & 7);
      numericLaneOf(Reflect.get(buf, valuesKey))[idx] = enumIndex;
      return this;
    };
  }

  if (schemaType === 'number') {
    return makeTypedColumnSetter<NumericColumnLane>(
      threadName,
      false,
      valuesKey,
      nullsKey,
      hasNulls,
      isPreallocated,
      numericLaneOf,
      (values, idx, value) => {
        values[idx] = toNumberCell(value);
      },
    );
  }

  if (schemaType === 'bigUint64') {
    return makeTypedColumnSetter<BigIntColumnLane>(
      threadName,
      false,
      valuesKey,
      nullsKey,
      hasNulls,
      isPreallocated,
      bigIntLaneOf,
      (values, idx, value) => {
        values[idx] = toBigIntCell(value);
      },
    );
  }

  if (schemaType === 'category' || schemaType === 'text') {
    return makeTypedColumnSetter<StringColumnLane>(
      threadName,
      false,
      valuesKey,
      nullsKey,
      hasNulls,
      isPreallocated,
      stringLaneOf,
      (values, idx, value) => {
        values[idx] = toStringCell(value);
      },
    );
  }

  return makeTypedColumnSetter<BinaryColumnLane>(
    undefined,
    false,
    valuesKey,
    nullsKey,
    hasNulls,
    isPreallocated,
    binaryLaneOf,
    (values, idx, value) => {
      values[idx] = freezeBinaryPayload(value);
    },
  );
}

/** Build a 1-slot prototype-IC enum override setter delegating to SpanBuffer's column writer. */
export function makeEnumOverrideSetter(fieldName: string, encode: EnumEncodeFn): FluentLoggerSetter {
  let cachedProto: object | null = null;
  let cachedWriter: CallableBufferColumnSetter | null = null;

  return function (this: LoggerInstance, value: unknown): LoggerInstance {
    const encoded = encode(value);
    const buf = this._state._buffer;
    const pos = buf._writeIndex - 1;
    const proto = Reflect.getPrototypeOf(buf);
    if (proto === cachedProto && cachedWriter !== null) {
      cachedWriter.call(buf, pos, encoded);
      return this;
    }
    const write: unknown = Reflect.get(buf, fieldName);
    if (typeof write !== 'function') {
      throw new TypeError(`Span buffer has no ${fieldName} setter method`);
    }
    if (proto !== null && Reflect.get(proto, fieldName) === write) {
      cachedProto = proto;
      cachedWriter = write;
    }
    write.call(buf, pos, encoded);
    return this;
  };
}
