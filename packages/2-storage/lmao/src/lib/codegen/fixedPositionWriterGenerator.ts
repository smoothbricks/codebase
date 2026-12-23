/**
 * Fixed-position TagWriter and ResultWriter facade (`./fixed-position-writer/*`).
 *
 * TagWriter uses source-authored constructors and 1-slot prototype-IC closure methods so
 * Hermes and workerd compile/run without eval while matching compiled IC dispatch speed.
 * ResultWriter selects between a compiled renderer (new Function) and the closure-composed
 * materializer via activeMaterializerMode().
 */

import { activeMaterializerMode } from '@smoothbricks/arrow-builder';
import { resolveEnumLookupDescriptor, type SchemaEnumLookupDescriptor } from '../enumMetadata.js';
import type { MessageLayoutFamily, MessagePhysicalLayout } from '../runtimeHint.js';
import type { LogSchema } from '../schema/types.js';
import {
  createClosureResultWriterConstructor,
  createStaticTagWriterConstructor,
} from './fixed-position-writer/closure-materializer.js';
import {
  compileResultWriterClass,
  generateFixedPositionWriterClass,
  generateResultWriterClass,
} from './fixed-position-writer/source-codegen.js';
import type {
  FixedPositionWriterExtension,
  ResultWriter,
  ResultWriterConstructor,
  TagWriter,
  TagWriterConstructor,
  WriterState,
} from './fixed-position-writer/types.js';

export {
  type FixedPositionWriterExtension,
  generateFixedPositionWriterClass,
  generateResultWriterClass,
  type ResultWriter,
  type ResultWriterConstructor,
  type TagWriter,
  type TagWriterConstructor,
  type WriterState,
};

type AnyTagWriterConstructor = new <T extends LogSchema = LogSchema>(state: WriterState) => TagWriter<T>;

/** @establish Verifies a materialized TagWriter constructor function. */
function isAnyTagWriterConstructor(value: unknown): value is AnyTagWriterConstructor {
  return typeof value === 'function';
}

/** @establish Verifies a materialized ResultWriter constructor function. */
function isResultWriterConstructor(value: unknown): value is ResultWriterConstructor {
  return typeof value === 'function';
}

const EMPTY_EAGER_COLUMNS: readonly string[] = [];
const defaultTagWriterClassCache = new WeakMap<LogSchema, AnyTagWriterConstructor>();
const tagWriterClassCache = new WeakMap<LogSchema, Map<string, AnyTagWriterConstructor>>();
const resultWriterClassCache = new WeakMap<LogSchema, Map<string, ResultWriterConstructor>>();

//#region smoo/lmao!n/codegen-architecture
/**
 * Get or create a cached TagWriter class for a schema.
 */
export function getTagWriterClass<T extends LogSchema>(
  schema: T,
  eagerColumns: readonly string[] = EMPTY_EAGER_COLUMNS,
  enumLookup?: SchemaEnumLookupDescriptor,
): TagWriterConstructor<T> {
  if (eagerColumns.length === 0) {
    let WriterClass = defaultTagWriterClassCache.get(schema);
    if (!WriterClass) {
      const created = createStaticTagWriterConstructor(schema, enumLookup ?? resolveEnumLookupDescriptor(schema));
      if (!isAnyTagWriterConstructor(created)) {
        throw new Error('Failed to create TagWriter constructor');
      }
      WriterClass = created;
      defaultTagWriterClassCache.set(schema, WriterClass);
    }
    return WriterClass;
  }

  const cacheKey = eagerColumns.join('\u0000');
  let classes = tagWriterClassCache.get(schema);
  let WriterClass = classes?.get(cacheKey);
  if (!WriterClass) {
    const created = createStaticTagWriterConstructor(schema, enumLookup ?? resolveEnumLookupDescriptor(schema));
    if (!isAnyTagWriterConstructor(created)) {
      throw new Error('Failed to create TagWriter constructor');
    }
    WriterClass = created;
    classes ??= new Map();
    classes.set(cacheKey, WriterClass);
    tagWriterClassCache.set(schema, classes);
  }
  return WriterClass;
}

/** Create a TagWriter bound to an existing SpanContext writer state. */
export function createTagWriter<T extends LogSchema>(schema: T, state: WriterState): TagWriter<T> {
  const Ctor = getTagWriterClass(schema);
  return new Ctor(state);
}

/**
 * Get or create a cached ResultWriter class for a schema.
 */
export function getResultWriterClass<T extends LogSchema>(
  schema: T,
  messageLayoutFamily: MessageLayoutFamily = 'mixed',
  messagePhysicalLayout: MessagePhysicalLayout = 'current',
  eagerColumns: readonly string[] = EMPTY_EAGER_COLUMNS,
  enumLookup?: SchemaEnumLookupDescriptor,
): ResultWriterConstructor {
  const mode = activeMaterializerMode();
  const eagerKey = eagerColumns.length === 0 ? '' : eagerColumns.join('\u0000');
  const cacheKey = `${mode}:${messageLayoutFamily}:${messagePhysicalLayout}:${eagerKey}`;
  let familyClasses = resultWriterClassCache.get(schema);
  let WriterClass = familyClasses?.get(cacheKey);

  if (!WriterClass) {
    const resolvedEnum = enumLookup ?? resolveEnumLookupDescriptor(schema);
    const created =
      mode === 'compiled'
        ? compileResultWriterClass(schema, messageLayoutFamily, messagePhysicalLayout, eagerColumns, resolvedEnum)
        : createClosureResultWriterConstructor(schema, messageLayoutFamily, resolvedEnum);

    if (!isResultWriterConstructor(created)) {
      throw new Error('Failed to generate ResultWriter constructor');
    }
    WriterClass = created;
    familyClasses ??= new Map();
    familyClasses.set(cacheKey, WriterClass);
    resultWriterClassCache.set(schema, familyClasses);
  }

  return WriterClass;
}

/** Create a ResultWriter bound to an existing SpanContext writer state. */
export function createResultWriter<T extends LogSchema, R = unknown, E = unknown>(
  schema: T,
  state: WriterState,
): ResultWriter<T, R, E> {
  const Ctor = getResultWriterClass(
    schema,
    state._spanBuffer._messageLayoutFamily,
    state._spanBuffer._messagePhysicalLayout,
  );
  return new Ctor<T, R, E>(state);
}
//#endregion smoo/lmao!n/codegen-architecture
