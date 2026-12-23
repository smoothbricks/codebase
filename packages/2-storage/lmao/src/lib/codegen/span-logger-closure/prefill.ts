import {
  bigIntLaneOf,
  bitmapOf,
  type EnumEncodeFn,
  type LoggerInstance,
  numericLaneOf,
  type SpanBufferView,
  type SpanLoggerColumnPlan,
  type SpanLoggerPlan,
  type SpanLoggerRuntimeHelpers,
  stringLaneOf,
} from './types.js';

type ColumnPrefill = (buffer: SpanBufferView, scopeValues: object, startIdx: number, endIdx: number) => void;

function toPrefillNumber<V>(value: V): number {
  return typeof value === 'number' ? value : Number(value);
}

function toPrefillBigInt<V>(value: V): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' || typeof value === 'string' || typeof value === 'boolean') {
    return BigInt(value);
  }
  throw new TypeError('Cannot convert scoped value to a BigInt');
}

function toPrefillString<V>(value: V): string {
  return typeof value === 'string' ? value : String(value);
}

function makeColumnPrefill(
  column: SpanLoggerColumnPlan,
  encode: EnumEncodeFn | undefined,
  helpers: SpanLoggerRuntimeHelpers,
): ColumnPrefill | undefined {
  const { name, schemaType } = column;

  if (schemaType === 'binary') return undefined;

  const rawValuesKey = `_${name}_values`;
  const valuesKey = `${name}_values`;
  const nullsKey = `${name}_nulls`;

  if (schemaType === 'boolean') {
    return (buffer, scopeValues, startIdx, endIdx) => {
      const scopeValue: unknown = Reflect.get(scopeValues, name);
      if (scopeValue !== null && scopeValue !== undefined && Reflect.get(buffer, rawValuesKey) !== undefined) {
        helpers.fillBooleanBitmapRange(bitmapOf(Reflect.get(buffer, valuesKey)), startIdx, endIdx, Boolean(scopeValue));
        helpers.fillNullBitmapRange(bitmapOf(Reflect.get(buffer, nullsKey)), startIdx, endIdx);
      }
    };
  }

  if (schemaType === 'category' || schemaType === 'text') {
    return (buffer, scopeValues, startIdx, endIdx) => {
      const scopeValue: unknown = Reflect.get(scopeValues, name);
      if (scopeValue !== null && scopeValue !== undefined && Reflect.get(buffer, rawValuesKey) !== undefined) {
        const strVal = toPrefillString(scopeValue);
        const values = stringLaneOf(Reflect.get(buffer, valuesKey));
        for (let i = startIdx; i < endIdx; i += 1) {
          values[i] = strVal;
        }
        helpers.fillNullBitmapRange(bitmapOf(Reflect.get(buffer, nullsKey)), startIdx, endIdx);
      }
    };
  }

  if (schemaType === 'enum' && encode !== undefined) {
    return (buffer, scopeValues, startIdx, endIdx) => {
      const scopeValue: unknown = Reflect.get(scopeValues, name);
      if (scopeValue !== null && scopeValue !== undefined && Reflect.get(buffer, rawValuesKey) !== undefined) {
        numericLaneOf(Reflect.get(buffer, valuesKey)).fill(encode(scopeValue), startIdx, endIdx);
        helpers.fillNullBitmapRange(bitmapOf(Reflect.get(buffer, nullsKey)), startIdx, endIdx);
      }
    };
  }

  if (schemaType === 'bigUint64') {
    return (buffer, scopeValues, startIdx, endIdx) => {
      const scopeValue: unknown = Reflect.get(scopeValues, name);
      if (scopeValue !== null && scopeValue !== undefined && Reflect.get(buffer, rawValuesKey) !== undefined) {
        bigIntLaneOf(Reflect.get(buffer, valuesKey)).fill(toPrefillBigInt(scopeValue), startIdx, endIdx);
        helpers.fillNullBitmapRange(bitmapOf(Reflect.get(buffer, nullsKey)), startIdx, endIdx);
      }
    };
  }

  return (buffer, scopeValues, startIdx, endIdx) => {
    const scopeValue: unknown = Reflect.get(scopeValues, name);
    if (scopeValue !== null && scopeValue !== undefined && Reflect.get(buffer, rawValuesKey) !== undefined) {
      numericLaneOf(Reflect.get(buffer, valuesKey)).fill(toPrefillNumber(scopeValue), startIdx, endIdx);
      helpers.fillNullBitmapRange(bitmapOf(Reflect.get(buffer, nullsKey)), startIdx, endIdx);
    }
  };
}

/**
 * Build `_prefillScopedAttributesOn` with a 1-slot empty-scope pointer cache so
 * unscoped spans (`EMPTY_SCOPE` / `{}`) return in 1 pointer comparison (`O(1)`).
 */
export function makePrefillScopedAttributes(
  plan: SpanLoggerPlan,
): (this: LoggerInstance, buffer: SpanBufferView) => void {
  const { helpers, enumLookup } = plan;
  const orderedEnumFields = new Set(enumLookup.ordered.map(({ fieldName }) => fieldName));
  const prefills: ColumnPrefill[] = [];

  for (const column of plan.columns) {
    const encode = orderedEnumFields.has(column.name) ? enumLookup.byField[column.name]?.encode : undefined;
    const prefill = makeColumnPrefill(column, encode, helpers);
    if (prefill !== undefined) prefills.push(prefill);
  }

  const prefillsLen = prefills.length;
  if (prefillsLen === 0) {
    return () => {};
  }

  let cachedEmptyScope: object | null = null;

  return (buffer) => {
    const scopeValues = buffer._scopeValues;
    if (scopeValues === undefined || scopeValues === cachedEmptyScope) return;
    const startIdx = buffer._writeIndex;
    const endIdx = buffer._capacity;
    if (startIdx >= endIdx) return;

    let hasAnyKey = false;
    for (const _ in scopeValues) {
      hasAnyKey = true;
      break;
    }
    if (!hasAnyKey) {
      cachedEmptyScope = scopeValues;
      return;
    }

    for (let i = 0; i < prefillsLen; i += 1) {
      const fn = prefills[i];
      if (fn !== undefined) fn(buffer, scopeValues, startIdx, endIdx);
    }
  };
}
