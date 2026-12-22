/**
 * Per-LogSchema cached layout and prototype-specialized `SchemaBoundThreadSpanView`
 * factory for {@link ThreadSpanView}.
 */

import type { OpMetadata } from '../../opContext/opTypes.js';
import type { LogSchema } from '../../schema/LogSchema.js';
import { getEnumValues, storageLaneOf } from '../../schema/typeGuards.js';
import type { SpanBufferStats } from '../../spanBufferStats.js';
import type { ThreadSpanBufferProvider } from '../../ThreadBufferStrategy.js';
import type { ITraceRoot } from '../../traceRoot.js';
import type { AnySpanBuffer, SpanBuffer } from '../../types.js';
import { attributeKindForSchemaType, schemaAttributeOrdinals, THREAD_SYSTEM_COLUMN_COUNT } from '../schemaBlob.js';
import type { ThreadSpanCells, ThreadSpanViewBinding as ThreadSpanBufferBinding } from './cells.js';
import { installSchemaPrototypeProperties, type ThreadAttributeField } from './fields.js';
import { ThreadSpanView, type ThreadSpanViewStats } from './view.js';

export interface ThreadSpanViewArgs<T extends LogSchema = LogSchema> {
  provider: ThreadSpanBufferProvider;
  cells: ThreadSpanCells<ThreadSpanBufferBinding>;
  schema: T;
  traceRoot: ITraceRoot;
  opMetadata: OpMetadata;
  callsiteMetadata: OpMetadata;
  parent?: AnySpanBuffer;
  stats: SpanBufferStats | ThreadSpanViewStats;
}

export interface ThreadSpanLayout {
  readonly ordinals: ReadonlyMap<string, number>;
  readonly fields: ReadonlyMap<string, ThreadAttributeField>;
  readonly ViewClass: new (
    provider: ThreadSpanBufferProvider,
    cells: ThreadSpanCells<ThreadSpanBufferBinding>,
    layout: ThreadSpanLayout,
    stats: SpanBufferStats | ThreadSpanViewStats,
    schema: LogSchema,
    traceRoot: ITraceRoot,
    opMetadata: OpMetadata,
    callsiteMetadata: OpMetadata,
    parent: AnySpanBuffer | undefined,
  ) => ThreadSpanView;
}

const layouts = new WeakMap<LogSchema, ThreadSpanLayout>();
const NO_VARIANTS: ReadonlyMap<string, number> = new Map<string, number>();

function buildLayout(schema: LogSchema): ThreadSpanLayout {
  const ordinals = schemaAttributeOrdinals(schema);
  const fields = new Map<string, ThreadAttributeField>();
  for (const [name, ordinal] of ordinals) {
    const type = storageLaneOf(schema.fields[name]);
    const kind = type === undefined ? undefined : attributeKindForSchemaType(type);
    if (kind === undefined) continue;
    const enumValues = type === 'enum' ? getEnumValues(schema.fields[name]) : undefined;
    fields.set(name, {
      name,
      index: ordinal - THREAD_SYSTEM_COLUMN_COUNT,
      ordinal,
      kind,
      variants:
        enumValues === undefined
          ? NO_VARIANTS
          : new Map<string, number>(enumValues.map((variant, index) => [variant, index])),
    });
  }
  class SchemaBoundThreadSpanView extends ThreadSpanView {}
  const layout: ThreadSpanLayout = { ordinals, fields, ViewClass: SchemaBoundThreadSpanView };
  Object.defineProperties(SchemaBoundThreadSpanView.prototype, {
    layout: { value: layout, configurable: true },
    ordinals: { value: ordinals, configurable: true },
    fields: { value: fields, configurable: true },
    _logSchema: { value: schema, configurable: true },
    _columns: { value: schema._columns, configurable: true },
  });
  installSchemaPrototypeProperties(SchemaBoundThreadSpanView.prototype, fields);
  layouts.set(schema, layout);
  return layout;
}

export function threadSpanLayoutFor(schema: LogSchema): ThreadSpanLayout {
  return layouts.get(schema) ?? buildLayout(schema);
}

export function createThreadSpanViewWithLayout<T extends LogSchema>(
  provider: ThreadSpanBufferProvider,
  cells: ThreadSpanCells<ThreadSpanBufferBinding>,
  layout: ThreadSpanLayout,
  stats: SpanBufferStats | ThreadSpanViewStats,
  schema: T,
  traceRoot: ITraceRoot,
  opMetadata: OpMetadata,
  callsiteMetadata: OpMetadata,
  parent: AnySpanBuffer | undefined,
): ThreadSpanView & SpanBuffer<T> {
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- schema-bound ViewClass carries its generated lanes; the static type cannot name them per schema.
  return new layout.ViewClass(
    provider,
    cells,
    layout,
    stats,
    schema,
    traceRoot,
    opMetadata,
    callsiteMetadata,
    parent,
  ) as ThreadSpanView & SpanBuffer<T>;
}
