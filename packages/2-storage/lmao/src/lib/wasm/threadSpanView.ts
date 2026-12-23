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

let lastNonThreadProto: object | null = null;
let lastThreadProto: object | null = null;

/**
 * @establish Verifies the registered `THREAD_SPAN_VIEW` cross-realm prototype brand
 * with a 1-slot positive/negative prototype cache so hot JS `SpanBuffer` writes
 * (`_appendWriterEntry`, `_spanPre`) short-circuit in 1 pointer comparison.
 */
export function isThreadSpanView<V>(value: V): value is V & ThreadSpanView {
  if (typeof value !== 'object' || value === null) return false;
  const proto = Reflect.getPrototypeOf(value);
  if (proto !== null && proto === lastNonThreadProto) return false;
  if (proto !== null && proto === lastThreadProto) return true;
  if (value instanceof ThreadSpanView) {
    if (proto !== null && proto !== Object.prototype) lastThreadProto = proto;
    return true;
  }
  const target = Object(value);
  if (THREAD_SPAN_VIEW in target && Reflect.get(target, THREAD_SPAN_VIEW) === true) {
    if (proto !== null && proto !== Object.prototype && Reflect.get(proto, THREAD_SPAN_VIEW) === true) {
      lastThreadProto = proto;
    }
    return true;
  }
  if (proto !== null && proto !== Object.prototype) {
    lastNonThreadProto = proto;
  }
  return false;
}

export function requireThreadSpanView(value: AnySpanBuffer): ThreadSpanView {
  if (!isThreadSpanView(value)) throw new TypeError('expected ThreadSpanView');
  return value;
}

setParentViewResolver(requireThreadSpanView);
installBaseThreadSpanViewPrototype(ThreadSpanView, requireThreadSpanView);
