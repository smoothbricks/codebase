/**
 * Public facade barrel for {@link ThreadSpanView}, {@link ThreadSpanCells},
 * and schema-bound layout factories (`./thread-span-view/*`).
 */

import type { LogSchema } from '../schema/LogSchema.js';
import type { AnySpanBuffer, SpanBuffer } from '../types.js';
import { ThreadSpanCells, type ThreadSpanViewBinding as ThreadSpanBufferBinding } from './thread-span-view/cells.js';
import type { ThreadAttributeField } from './thread-span-view/fields.js';
import {
  createThreadSpanViewWithLayout,
  type ThreadSpanLayout,
  threadSpanLayoutFor,
  type ThreadSpanViewArgs,
} from './thread-span-view/layout.js';
import {
  EMPTY_THREAD_SCOPE as EMPTY_SCOPE,
  installBaseThreadSpanViewPrototype,
  THREAD_SPAN_VIEW,
  type ThreadSpanState,
} from './thread-span-view/scope-and-cells.js';
import { setParentViewResolver, ThreadSpanView, type ThreadSpanViewStats } from './thread-span-view/view.js';

export {
  createThreadSpanViewWithLayout,
  EMPTY_SCOPE,
  THREAD_SPAN_VIEW,
  ThreadSpanCells,
  type ThreadSpanLayout,
  threadSpanLayoutFor,
  ThreadSpanView,
  type ThreadSpanViewArgs,
  type ThreadSpanViewStats,
};
export type { ThreadAttributeField, ThreadSpanBufferBinding, ThreadSpanState };

export function createThreadSpanView<T extends LogSchema>(args: ThreadSpanViewArgs<T>): ThreadSpanView & SpanBuffer<T> {
  return createThreadSpanViewWithLayout(
    args.provider,
    args.cells,
    threadSpanLayoutFor(args.schema),
    args.stats,
    args.schema,
    args.traceRoot,
    args.opMetadata,
    args.callsiteMetadata,
    args.parent,
  );
}

/**
 * @establish Verifies the registered `THREAD_SPAN_VIEW` cross-realm prototype brand.
 */
export function isThreadSpanView<V>(value: V): value is V & ThreadSpanView {
  if (value instanceof ThreadSpanView) return true;
  const target = Object(value);
  return THREAD_SPAN_VIEW in target && Reflect.get(target, THREAD_SPAN_VIEW) === true;
}

export function requireThreadSpanView(value: AnySpanBuffer): ThreadSpanView {
  if (!isThreadSpanView(value)) throw new TypeError('expected ThreadSpanView');
  return value;
}

setParentViewResolver(requireThreadSpanView);
installBaseThreadSpanViewPrototype(ThreadSpanView, requireThreadSpanView);
