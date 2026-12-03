import {
  ElicitationPropertySchema,
  MultiSelectItems,
  type ElicitationSchema,
  type StringPropertySchema,
  type NumberPropertySchema,
  type IntegerPropertySchema,
  type MultiSelectPropertySchema,
} from '@agentclientprotocol/sdk';
import { Ajv2020, type AnySchema, type ValidateFunction } from 'ajv/dist/2020.js';
import addFormats from 'ajv-formats';
import { RE2 } from 're2-wasm';
import type { FieldValue, Form, FormField } from './protocol.js';

export type FormValue = string | number | boolean | string[];
export type Decision<T> = { ok: true; value: T } | { ok: false; reason: string };
type Choice = { value: string; label: string };
type Metadata = Pick<FormField, 'id' | 'label' | 'description' | 'required'>;
type Draft = { key: string; wire: FormField; choices: Choice[]; validation: AnySchema; pattern?: RE2 };
type Field = {
  key: string;
  wire: FormField;
  choices: ReadonlyMap<string, string>;
  validate: ValidateFunction;
  pattern?: RE2;
};
type NumericProperty =
  (NumberPropertySchema & { type: 'number' }) | (IntegerPropertySchema & { type: 'integer' });
export type PreparedForm = {
  form?: Form;
  decode(values: Readonly<Record<string, FieldValue>>): Decision<Record<string, FormValue>>;
};
function failure(reason: string): Decision<never> {
  return { ok: false, reason };
}
function shortLabel(value: string): string {
  return value.length > 100 ? value.slice(0, 97) + '...' : value;
}
function metadata(
  key: string,
  property: { title?: string | null; description?: string | null },
  id: string,
  required: boolean
): Metadata {
  return { id, label: property.title ?? key, description: property.description ?? undefined, required };
}
function preparePattern(pattern?: string | null): Decision<RE2 | undefined> {
  if (pattern == null) return { ok: true, value: undefined };
  if (pattern.length > 256) return failure('The pattern exceeds the supported bound.');
  try {
    return { ok: true, value: new RE2(pattern, 'u') };
  } catch {
    return failure('The string pattern requires unsupported regular-expression features.');
  }
}
function stringChoices(property: StringPropertySchema): Decision<Choice[]> {
  if (property.oneOf && property.enum) return failure('A field declares conflicting enum encodings.');
  const choices =
    property.oneOf?.map((option) => ({ value: option.const, label: option.title })) ??
    property.enum?.map((value) => ({ value, label: value })) ??
    [];
  if ((property.oneOf || property.enum) && choices.length === 0) return failure('An enum needs choices.');
  return { ok: true, value: choices };
}
function prepareString(key: string, property: StringPropertySchema, base: Metadata): Decision<Draft> {
  const pattern = preparePattern(property.pattern);
  if (!pattern.ok) return pattern;
  const choices = stringChoices(property);
  if (!choices.ok) return choices;
  if ((property.minLength ?? 0) > 4096)
    return failure('The minimum string length exceeds the Telegram input bound.');
  const validation: Record<string, unknown> = { type: 'string' };
  for (const name of ['minLength', 'maxLength', 'format'] as const) {
    if (property[name] != null) validation[name] = property[name];
  }
  if (choices.value.length) validation.enum = choices.value.map((choice) => choice.value);
  const wire: FormField = {
    ...base,
    type: choices.value.length ? 'enum' : 'string',
    ...(property.minLength == null ? {} : { min_length: property.minLength }),
    max_length: Math.min(property.maxLength ?? 4096, 4096),
  };
  return { ok: true, value: { key, wire, validation, choices: choices.value, pattern: pattern.value } };
}
function prepareNumber(key: string, property: NumericProperty, base: Metadata): Draft {
  const bounds = {
    ...(property.minimum == null ? {} : { minimum: property.minimum }),
    ...(property.maximum == null ? {} : { maximum: property.maximum }),
  };
  return {
    key,
    wire: { ...base, type: property.type, ...bounds },
    choices: [],
    validation: { type: property.type, ...bounds },
  };
}
function arrayChoices(property: MultiSelectPropertySchema): Decision<Choice[]> {
  if (MultiSelectItems.isString(property.items)) {
    return { ok: true, value: property.items.enum.map((value) => ({ value, label: value })) };
  }
  if (MultiSelectItems.isTitled(property.items)) {
    return {
      ok: true,
      value: property.items.anyOf.map((option) => ({ value: option.const, label: option.title })),
    };
  }
  return failure('The multi-select item type is not supported.');
}
function prepareArray(key: string, property: MultiSelectPropertySchema, base: Metadata): Decision<Draft> {
  const choices = arrayChoices(property);
  if (!choices.ok) return choices;
  if (!choices.value.length) return failure('A multi-select field needs choices.');
  if ((property.minItems ?? 0) > 64)
    return failure('The minimum selection count exceeds the supported bound.');
  const validation = {
    type: 'array',
    uniqueItems: true,
    items: { type: 'string', enum: choices.value.map((c) => c.value) },
    ...(property.minItems == null ? {} : { minItems: property.minItems }),
    ...(property.maxItems == null ? {} : { maxItems: property.maxItems }),
  };
  const wire: FormField = {
    ...base,
    type: 'multiselect',
    ...(property.minItems == null ? {} : { min_items: property.minItems }),
    max_items: Math.min(property.maxItems ?? 64, 64),
  };
  return { ok: true, value: { key, wire, validation, choices: choices.value } };
}
function prepareField(
  key: string,
  property: ElicitationPropertySchema,
  id: string,
  required: boolean
): Decision<Draft> {
  if (ElicitationPropertySchema.isString(property))
    return prepareString(key, property, metadata(key, property, id, required));
  if (ElicitationPropertySchema.isNumber(property) || ElicitationPropertySchema.isInteger(property)) {
    return { ok: true, value: prepareNumber(key, property, metadata(key, property, id, required)) };
  }
  if (ElicitationPropertySchema.isBoolean(property)) {
    return {
      ok: true,
      value: {
        key,
        wire: { ...metadata(key, property, id, required), type: 'boolean' },
        validation: { type: 'boolean' },
        choices: [],
      },
    };
  }
  if (ElicitationPropertySchema.isArray(property))
    return prepareArray(key, property, metadata(key, property, id, required));
  return failure('The form contains an unsupported field type.');
}
function validatePresentation(draft: Draft): Decision<Draft> {
  const { wire, choices, key } = draft;
  if (!wire.label || key.length > 200 || wire.label.length > 200 || (wire.description?.length ?? 0) > 1000) {
    return failure('The field description exceeds the supported bound.');
  }
  if (choices.length > 64 || choices.some((c) => c.value.length > 4096 || !c.label || c.label.length > 200)) {
    return failure('The field has too many or oversized choices.');
  }
  if (new Set(choices.map((c) => c.value)).size !== choices.length)
    return failure('The field contains duplicate choices.');
  return { ok: true, value: draft };
}
function compileField(ajv: Ajv2020, draft: Draft): Decision<Field> {
  const checked = validatePresentation(draft);
  if (!checked.ok) return checked;
  const choices = new Map<string, string>();
  if (draft.choices.length) {
    draft.wire.options = draft.choices.map((choice, n) => {
      const id = 'v' + n;
      choices.set(id, choice.value);
      return { id, label: shortLabel(choice.label) };
    });
  }
  try {
    return {
      ok: true,
      value: {
        key: draft.key,
        wire: draft.wire,
        choices,
        validate: ajv.compile(draft.validation),
        pattern: draft.pattern,
      },
    };
  } catch {
    return failure('The field schema is invalid or unsupported.');
  }
}

/** Maps ACP data; Telegram keyboards and durable draft state remain in tg-cli. */
export function compileForm(schema: ElicitationSchema): Decision<PreparedForm> {
  const entries = Object.entries(schema.properties ?? {});
  if (entries.length > 32) return failure('The form exceeds 32 fields.');
  const required = new Set(schema.required ?? []);
  if ([...required].some((key) => !entries.some(([name]) => name === key)))
    return failure('A required field is absent.');
  const ajv = new Ajv2020({ strict: true, allErrors: false });
  addFormats(ajv);
  const fields: Field[] = [];
  for (const [key, property] of entries) {
    const draft = prepareField(key, property, 'f' + fields.length, required.has(key));
    if (!draft.ok) return draft;
    const field = compileField(ajv, draft.value);
    if (!field.ok) return field;
    fields.push(field.value);
  }
  return {
    ok: true,
    value: {
      form: fields.length ? { fields: fields.map((field) => field.wire), review: true } : undefined,
      decode(values) {
        return decodeValues(fields, values);
      },
    },
  };
}
function selectedValues(field: Field, input: unknown): Decision<unknown> {
  if (field.wire.type === 'enum') {
    if (typeof input !== 'string' || !field.choices.has(input))
      return failure('Select an offered option for ' + field.wire.label + '.');
    return { ok: true, value: field.choices.get(input) };
  }
  if (field.wire.type !== 'multiselect') return { ok: true, value: input };
  if (!Array.isArray(input)) return failure('Select offered options for ' + field.wire.label + '.');
  const mapped: string[] = [];
  for (const id of input) {
    if (typeof id !== 'string') return failure('The selected option is unavailable.');
    const selected = field.choices.get(id);
    if (selected === undefined) return failure('The selected option is unavailable.');
    mapped.push(selected);
  }
  return { ok: true, value: mapped };
}
function formValue(value: unknown): value is FormValue {
  if (typeof value === 'string' || typeof value === 'boolean') return true;
  if (typeof value === 'number') return Number.isFinite(value);
  return Array.isArray(value) && value.every((item) => typeof item === 'string');
}
function decodeField(field: Field, input: unknown): Decision<FormValue> {
  const selected = selectedValues(field, input);
  if (!selected.ok) return selected;
  const value = selected.value;
  if (!field.validate(value))
    return failure(field.wire.label + ': the value does not satisfy the native form constraints.');
  if (field.pattern && (typeof value !== 'string' || !field.pattern.test(value)))
    return failure(field.wire.label + ': the native pattern did not match.');
  if (!formValue(value)) return failure('The field did not produce a supported primitive value.');
  return { ok: true, value };
}
function decodeValues(
  fields: readonly Field[],
  values: Readonly<Record<string, FieldValue>>
): Decision<Record<string, FormValue>> {
  const known = new Set(fields.map((field) => field.wire.id));
  if (Object.keys(values).some((id) => !known.has(id))) return failure('The form contains an unknown field.');
  const output: [string, FormValue][] = [];
  for (const field of fields) {
    if (!Object.hasOwn(values, field.wire.id)) {
      if (field.wire.required) return failure(field.wire.label + ' is required.');
      continue;
    }
    const value = decodeField(field, values[field.wire.id]);
    if (!value.ok) return value;
    output.push([field.key, value.value]);
  }
  return { ok: true, value: Object.fromEntries(output) };
}
