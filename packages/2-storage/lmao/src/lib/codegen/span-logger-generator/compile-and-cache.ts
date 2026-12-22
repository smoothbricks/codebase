/**
 * Compiled (`new Function`) and closure-composed (`workerd`-compatible)
 * materializer dispatch and per-schema caching for `SpanLogger`.
 */

import { activeMaterializerMode } from '@smoothbricks/arrow-builder';
import type { SchemaEnumLookupDescriptor } from '../../enumMetadata.js';
import type { MessageLayoutFamily, MessagePhysicalLayout } from '../../runtimeHint.js';
import { storageLaneOf } from '../../schema/typeGuards.js';
import type { LogSchema } from '../../schema/types.js';
import {
  materializeSpanLoggerClass,
  type SpanLoggerColumnMode,
  type SpanLoggerPlan,
} from '../spanLoggerClosureMaterializer.js';
import type { SpanLoggerConstructor } from '../spanLoggerGenerator.js';
import { buildSpanLoggerExtension, generateStateBoundSpanLoggerClass } from './build-extension.js';
import { SPAN_LOGGER_HELPERS } from './helpers.js';

export function compileSpanLoggerClassSource(
  schema: LogSchema,
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
  eagerColumns: readonly string[],
  enumLookup: SchemaEnumLookupDescriptor,
): unknown {
  const extension = buildSpanLoggerExtension(
    schema,
    messageLayoutFamily,
    messagePhysicalLayout,
    eagerColumns,
    enumLookup,
  );
  const classCode = generateStateBoundSpanLoggerClass(schema, extension).trim();
  // oxlint-disable-next-line react-doctor/no-eval -- JIT codegen compiles static schema logger class
  return new Function('helpers', 'enumLookup', classCode)(SPAN_LOGGER_HELPERS, enumLookup);
}

export function buildSpanLoggerPlan(
  schema: LogSchema,
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
  eagerColumns: readonly string[],
  enumLookup: SchemaEnumLookupDescriptor,
): SpanLoggerPlan {
  const preallocated = new Set(eagerColumns);
  const columns = schema._columns.map(([fieldName, fieldSchema]) => {
    const isEager = fieldSchema.hints.eager;
    const mode: SpanLoggerColumnMode = isEager ? 'eager' : preallocated.has(fieldName) ? 'preallocated' : 'lazy';
    return { name: fieldName, schemaType: storageLaneOf(fieldSchema), mode };
  });
  return {
    columns,
    messageLayoutFamily,
    messagePhysicalLayout,
    helpers: SPAN_LOGGER_HELPERS,
    enumLookup,
  };
}

/** @establish Verifies compiled or closure-materialized SpanLogger constructor function. */
function isCtor(v: unknown): v is SpanLoggerConstructor<LogSchema> {
  return typeof v === 'function';
}

const spanLoggerClassCache = new WeakMap<LogSchema, Map<string, SpanLoggerConstructor<LogSchema>>>();

export function lookupOrBuildSpanLoggerClass(
  schema: LogSchema,
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
  eagerColumns: readonly string[],
  enumLookup: SchemaEnumLookupDescriptor,
): SpanLoggerConstructor<LogSchema> {
  const mode = activeMaterializerMode();
  const cacheKey = `${mode}:${messageLayoutFamily}:${messagePhysicalLayout}:${eagerColumns.join('\u0000')}`;
  let familyClasses = spanLoggerClassCache.get(schema);
  let ctor = familyClasses?.get(cacheKey);
  if (!ctor) {
    const built =
      mode === 'compiled'
        ? compileSpanLoggerClassSource(schema, messageLayoutFamily, messagePhysicalLayout, eagerColumns, enumLookup)
        : materializeSpanLoggerClass(
            buildSpanLoggerPlan(schema, messageLayoutFamily, messagePhysicalLayout, eagerColumns, enumLookup),
          );
    if (!isCtor(built)) {
      throw new Error('Failed to generate SpanLogger constructor');
    }
    ctor = built;
    familyClasses ??= new Map<string, SpanLoggerConstructor<LogSchema>>();
    familyClasses.set(cacheKey, ctor);
    spanLoggerClassCache.set(schema, familyClasses);
  }
  return ctor;
}
