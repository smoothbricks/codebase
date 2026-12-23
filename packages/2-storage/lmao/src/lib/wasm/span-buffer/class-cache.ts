/**
 * Schema-keyed `WasmSpanBuffer` constructor + layout metadata cache with a
 * 1-slot MRU fast path and 0-eager dedicated `WeakMap` lanes so root and child
 * WASM span creation resolve both `WasmSpanBufferClass` and `layout` in O(1).
 */

import { getEnumValues, isField, storageLaneOf } from '@smoothbricks/arrow-builder';
import type { EagerColumnDescriptor } from '../../physicalLayoutPlan.js';
import type { MessageLayoutFamily, MessagePhysicalLayout } from '../../runtimeHint.js';
import type { LogSchema } from '../../schema/LogSchema.js';
import {
  createWasmLayoutTemplate,
  getWasmPhysicalLayout,
  type WasmLayoutTemplate,
  type WasmPhysicalLayoutDescriptor,
} from '../wasmPhysicalLayout.js';
import type { WasmColumnMeta } from '../wasmSpanBuffer.js';

type SizeClass = '1b' | '8b' | 'string';

export interface KnownWasmClassEntry {
  readonly ctor: Function;
  readonly schema: LogSchema;
  readonly mode: string;
  readonly family: MessageLayoutFamily;
  readonly physical: MessagePhysicalLayout;
  readonly eagerKey: string;
  readonly template: WasmLayoutTemplate;
  lastCapacity: number;
  lastLayout: WasmPhysicalLayoutDescriptor | undefined;
}

const knownWasmConstructors = new WeakMap<Function, KnownWasmClassEntry>();
const defaultCompiledClassCache = new WeakMap<LogSchema, KnownWasmClassEntry>();
const defaultClosureClassCache = new WeakMap<LogSchema, KnownWasmClassEntry>();
const customWasmClassCache = new WeakMap<LogSchema, Map<string, KnownWasmClassEntry>>();

let mruEntry: KnownWasmClassEntry | null = null;

function getFieldEager(value: unknown): boolean {
  return isField(value) && value.hints.eager;
}

export function buildColumnMeta(schema: LogSchema, eagerColumns: EagerColumnDescriptor): WasmColumnMeta[] {
  const result: WasmColumnMeta[] = [];
  const fields = schema.fields;
  const preallocatedColumns = eagerColumns.names.length > 0 ? new Set(eagerColumns.names) : null;
  let columnIndex = 0;

  for (const name of schema._columnNames) {
    const field: unknown = Reflect.get(fields, name);
    const schemaType = storageLaneOf(field);
    const isSchemaEager = getFieldEager(field);
    const enumValues = getEnumValues(field);

    let sizeClass: SizeClass;
    switch (schemaType) {
      case 'enum':
      case 'boolean':
        sizeClass = '1b';
        break;
      case 'number':
      case 'bigUint64':
        sizeClass = '8b';
        break;
      case 'category':
      case 'text':
        sizeClass = 'string';
        break;
      default:
        sizeClass = '8b';
    }

    result.push({
      name,
      sizeClass,
      schemaType: schemaType ?? 'unknown',
      columnIndex,
      isSchemaEager,
      isPreallocated: !isSchemaEager && preallocatedColumns !== null && preallocatedColumns.has(name),
      enumValues,
    });
    columnIndex += 1;
  }

  return result;
}

export function getKnownWasmClassEntry(ctor: Function): KnownWasmClassEntry | undefined {
  if (mruEntry !== null && mruEntry.ctor === ctor) return mruEntry;
  return knownWasmConstructors.get(ctor);
}

export function resolveEntryLayout(entry: KnownWasmClassEntry, capacity: number): WasmPhysicalLayoutDescriptor {
  if (entry.lastCapacity === capacity && entry.lastLayout !== undefined) {
    return entry.lastLayout;
  }
  const layout = entry.template.forCapacity(capacity);
  entry.lastCapacity = capacity;
  entry.lastLayout = layout;
  return layout;
}

export function resolveFallbackClassLayout(
  ctor: Function,
  schema: LogSchema,
  capacity: number,
  family: MessageLayoutFamily,
  physical: MessagePhysicalLayout,
  eagerColumns: EagerColumnDescriptor,
): WasmPhysicalLayoutDescriptor {
  const entry = getKnownWasmClassEntry(ctor);
  if (entry !== undefined) {
    return resolveEntryLayout(entry, capacity);
  }
  return getWasmPhysicalLayout(schema, capacity, family, physical, eagerColumns);
}

export function lookupCachedWasmClassEntry(
  schema: LogSchema,
  mode: string,
  family: MessageLayoutFamily,
  physical: MessagePhysicalLayout,
  eagerKey: string,
): KnownWasmClassEntry | undefined {
  const mru = mruEntry;
  if (
    mru !== null &&
    mru.schema === schema &&
    mru.mode === mode &&
    mru.family === family &&
    mru.physical === physical &&
    mru.eagerKey === eagerKey
  ) {
    return mru;
  }

  if (eagerKey.length === 0 && family === 'mixed' && physical === 'current') {
    const hit = mode === 'compiled' ? defaultCompiledClassCache.get(schema) : defaultClosureClassCache.get(schema);
    if (hit !== undefined) {
      mruEntry = hit;
      return hit;
    }
    return undefined;
  }

  const cacheKey = `${mode}:${family}:${physical}:${eagerKey}`;
  const hit = customWasmClassCache.get(schema)?.get(cacheKey);
  if (hit !== undefined) {
    mruEntry = hit;
  }
  return hit;
}

export function registerWasmClassEntry(
  ctor: Function,
  schema: LogSchema,
  mode: string,
  family: MessageLayoutFamily,
  physical: MessagePhysicalLayout,
  eagerColumns: EagerColumnDescriptor,
): KnownWasmClassEntry {
  const eagerKey = eagerColumns.key;
  const entry: KnownWasmClassEntry = {
    ctor,
    schema,
    mode,
    family,
    physical,
    eagerKey,
    template: createWasmLayoutTemplate(schema, family, physical, eagerColumns),
    lastCapacity: -1,
    lastLayout: undefined,
  };
  knownWasmConstructors.set(ctor, entry);

  if (eagerKey.length === 0 && family === 'mixed' && physical === 'current') {
    if (mode === 'compiled') {
      defaultCompiledClassCache.set(schema, entry);
    } else {
      defaultClosureClassCache.set(schema, entry);
    }
  } else {
    const cacheKey = `${mode}:${family}:${physical}:${eagerKey}`;
    let map = customWasmClassCache.get(schema);
    if (map === undefined) {
      map = new Map();
      customWasmClassCache.set(schema, map);
    }
    map.set(cacheKey, entry);
  }

  mruEntry = entry;
  return entry;
}
