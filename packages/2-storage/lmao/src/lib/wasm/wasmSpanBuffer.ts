/**
 * WasmSpanBuffer - Schema-driven SpanBuffer backed by WASM superblock memory.
 *
 * Submodules live under `./span-buffer/`:
 * - `class-cache.ts`: 1-slot MRU & 0-eager `WeakMap` constructor + layout cache
 * - `compiled-codegen.ts`: JIT `new Function()` schema class generator
 * - `prototype-methods.ts`: shared prototype getters, lifecycle methods, and installer
 *
 * @module wasmSpanBuffer
 */

import { activeMaterializerMode, type ColumnValueType } from '@smoothbricks/arrow-builder';
import { checkCapacityTuning } from '../capacityTuning.js';
import type { OpMetadata } from '../opContext/opTypes.js';
import type { EagerColumnDescriptor } from '../physicalLayoutPlan.js';
import type { MessageLayoutFamily, MessagePhysicalLayout } from '../runtimeHint.js';
import type { LogSchema } from '../schema/LogSchema.js';
import type { SpanBufferStats } from '../spanBufferStats.js';
import type { ITraceRoot } from '../traceRoot.js';
import type { SpanBuffer } from '../types.js';
import { getVocabularyGeneration, type VocabularyGeneration } from '../vocabularyRegistry.js';
import {
  buildColumnMeta,
  getKnownWasmClassEntry,
  type KnownWasmClassEntry,
  lookupCachedWasmClassEntry,
  registerWasmClassEntry,
  resolveEntryLayout,
  resolveFallbackClassLayout,
} from './span-buffer/class-cache.js';
import { compileWasmSpanBufferClass } from './span-buffer/compiled-codegen.js';
import { installWasmSpanBufferPrototype } from './span-buffer/prototype-methods.js';
import type { WasmAllocator } from './wasmAllocator.js';
import type { WasmNumericFamily, WasmPhysicalLayoutDescriptor } from './wasmPhysicalLayout.js';
import { materializeWasmSpanBufferClass } from './wasmSpanBufferClosureMaterializer.js';

//#region smoo/lmao!n/wasm-mem.spanbuffer
let nextWasmBufferGeneration = 0;

export type WasmBufferState = 'live' | 'freed';
export type WasmIdentityMode = 'root' | 'child' | 'overflow';

export interface WasmBufferDescriptor {
  readonly generation: number;
  readonly kind: WasmIdentityMode;
  state: WasmBufferState;
  readonly layout: WasmPhysicalLayoutDescriptor;
  readonly allocationPtr: number;
  readonly allocationByteLength: number;
  readonly systemPtr: number;
  readonly familyPtrs: Readonly<Record<WasmNumericFamily, number>>;
  readonly identityPtr: number;
  readonly ownsIdentity: boolean;
  memoryVersion: number;
  readonly parent?: WasmBufferDescriptor;
  overflow?: WasmBufferDescriptor;
}

const EMPTY_EAGER_COLUMNS: EagerColumnDescriptor = Object.freeze({
  names: Object.freeze([]),
  words: Object.freeze([]),
  key: '',
});

export interface WasmSpanBufferOptions<T extends LogSchema = LogSchema> {
  allocator: WasmAllocator;
  capacity: number;
  logSchema: T;
  messageLayoutFamily?: MessageLayoutFamily;
  messagePhysicalLayout?: MessagePhysicalLayout;
  _traceRoot: ITraceRoot<T>;
  _scopeValues: Readonly<Record<string, unknown>>;
  _opMetadata: OpMetadata;
  _callsiteMetadata: OpMetadata;
  _vocabularyGeneration: VocabularyGeneration;
  _layout: WasmPhysicalLayoutDescriptor;
  _identityMode?: WasmIdentityMode;
  _identitySource?: WasmSpanBufferInstance<T>;
  _parent?: WasmSpanBufferInstance<T> | null;
  _generation?: number;
}

export type WasmSpanBufferInstance<T extends LogSchema = LogSchema> = SpanBuffer<T> & {
  readonly _isWasmSpanBuffer?: boolean;
  readonly _allocator: WasmAllocator;
  readonly _allocationPtr: number;
  readonly _allocationByteLength: number;
  readonly _systemPtr: number;
  readonly _identityPtr: number;
  readonly _identityOwner: boolean;
  readonly _identitySource: WasmSpanBufferInstance<T> | undefined;
  readonly _capacity: number;
  readonly _logSchema: T;
  readonly _layout: WasmPhysicalLayoutDescriptor;
  readonly _familyPtrs: Readonly<Record<WasmNumericFamily, number>>;
  readonly _descriptor: WasmBufferDescriptor;
  readonly _columnPtrs: Int32Array;
  readonly _message: string[];
  _viewVersion: number;
  _spanStartedAtAllocation: boolean;
  _timestampView: BigInt64Array;
  _identityView: Uint8Array;
  _identityData: DataView;
  __identityView?: Uint8Array;
  __identityData?: DataView;
  readonly _threadId: bigint;
  readonly _spanId: number;
  _overflowWriteIndex: number;
  _parent: WasmSpanBufferInstance<T> | null;
  _overflow: WasmSpanBufferInstance<T> | null;
  _traceRoot: ITraceRoot<T>;
  _opMetadata: OpMetadata;
  _callsiteMetadata: OpMetadata;
  _vocabularyGeneration: VocabularyGeneration;
  _statsSealed: boolean;
  _statsReservedRows: number;
  _writeIndex: number;
  readonly timestamp: BigInt64Array;
  readonly entry_type: Uint8Array;
  readonly trace_id: string;
  readonly thread_id: bigint;
  readonly span_id: number;
  readonly parent_thread_id: bigint;
  readonly parent_span_id: number;
  readonly _hasParent: boolean;
  readonly message_values: string[];
  message(idx: number, value: string): WasmSpanBufferInstance<T>;
  free(): void;
  isColumnAllocated(columnIndex: number): boolean;
  getColumnIfAllocated(columnName: string): ColumnValueType | undefined;
  getNullsIfAllocated(columnName: string): Uint8Array | undefined;
  getOrCreateOverflow(): WasmSpanBufferInstance<T>;
  _ensureWasmViews(): void;
  _refreshViews(version: number): void;
  _getWasmColumnValue(columnIndex: number): ColumnValueType | undefined;
  _getWasmColumnNulls(columnIndex: number): Uint8Array | undefined;
  _sealStats(): void;
  _sealStatsChain(): void;
};

export interface WasmSpanBufferConstructor<T extends LogSchema = LogSchema> {
  new (opts: WasmSpanBufferOptions<T>): WasmSpanBufferInstance<T>;
  readonly schema: T;
  readonly messageLayoutFamily: MessageLayoutFamily;
  readonly messagePhysicalLayout: MessagePhysicalLayout;
  readonly eagerColumns: EagerColumnDescriptor;
  readonly stats: SpanBufferStats;
}

type SizeClass = '1b' | '8b' | 'string';

export interface WasmColumnMeta {
  name: string;
  sizeClass: SizeClass;
  schemaType: string;
  columnIndex: number;
  isSchemaEager: boolean;
  isPreallocated: boolean;
  enumValues?: readonly string[];
}

function isWasmSpanBufferConstructor<T extends LogSchema = LogSchema>(
  value: Function,
  schema?: T,
  messageLayoutFamily?: MessageLayoutFamily,
  messagePhysicalLayout?: MessagePhysicalLayout,
): value is WasmSpanBufferConstructor<T> {
  const known = getKnownWasmClassEntry(value);
  if (known !== undefined) {
    return (
      (schema === undefined || known.schema === schema) &&
      (messageLayoutFamily === undefined || known.family === messageLayoutFamily) &&
      (messagePhysicalLayout === undefined || known.physical === messagePhysicalLayout)
    );
  }
  return (
    typeof Reflect.get(value, 'schema') === 'object' &&
    Reflect.get(value, 'schema') !== null &&
    (schema === undefined || Reflect.get(value, 'schema') === schema) &&
    (messageLayoutFamily === undefined || Reflect.get(value, 'messageLayoutFamily') === messageLayoutFamily) &&
    (messagePhysicalLayout === undefined || Reflect.get(value, 'messagePhysicalLayout') === messagePhysicalLayout) &&
    typeof Reflect.get(value, 'stats') === 'object' &&
    Reflect.get(value, 'stats') !== null
  );
}

export function isWasmSpanBufferInstance<T extends LogSchema = LogSchema>(
  value: unknown,
): value is WasmSpanBufferInstance<T> {
  if (typeof value !== 'object' || value === null) return false;
  if ((value as { readonly _isWasmSpanBuffer?: boolean })._isWasmSpanBuffer === true) return true;
  return typeof Reflect.get(value, '_systemPtr') === 'number';
}

/** @internal */
export function getWasmSpanBufferConstructor<T extends LogSchema>(
  instance: WasmSpanBufferInstance<T>,
): WasmSpanBufferConstructor<T> {
  if (!isWasmSpanBufferConstructor(instance.constructor, instance._logSchema)) {
    throw new Error('Expected generated WasmSpanBuffer constructor');
  }
  return instance.constructor;
}

function isWasmSpanBufferClassShell(value: unknown): value is WasmSpanBufferConstructor {
  return typeof value === 'function';
}

function getOrBuildWasmClassEntry<T extends LogSchema>(
  schema: T,
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
  eagerColumns: EagerColumnDescriptor,
): { readonly entry: KnownWasmClassEntry; readonly ctor: WasmSpanBufferConstructor<T> } {
  const mode = activeMaterializerMode();
  const cached = lookupCachedWasmClassEntry(schema, mode, messageLayoutFamily, messagePhysicalLayout, eagerColumns.key);
  if (cached !== undefined && isWasmSpanBufferConstructor<T>(cached.ctor, schema)) {
    return { entry: cached, ctor: cached.ctor };
  }

  const columnMeta = buildColumnMeta(schema, eagerColumns);
  const generatedClass =
    mode === 'compiled'
      ? compileWasmSpanBufferClass(columnMeta, messageLayoutFamily, messagePhysicalLayout)
      : materializeWasmSpanBufferClass(columnMeta, messageLayoutFamily, messagePhysicalLayout);
  if (!isWasmSpanBufferClassShell(generatedClass)) {
    throw new Error('Expected a generated WasmSpanBuffer class');
  }
  const WasmSpanBufferClass = generatedClass;

  Object.defineProperty(WasmSpanBufferClass, 'schema', {
    value: schema,
    writable: false,
    enumerable: true,
    configurable: false,
  });
  Object.defineProperty(WasmSpanBufferClass, 'messageLayoutFamily', {
    value: messageLayoutFamily,
    writable: false,
    enumerable: true,
    configurable: false,
  });
  Object.defineProperty(WasmSpanBufferClass, 'messagePhysicalLayout', {
    value: messagePhysicalLayout,
    writable: false,
    enumerable: true,
    configurable: false,
  });
  Object.defineProperty(WasmSpanBufferClass, 'eagerColumns', {
    value: eagerColumns,
    writable: false,
    enumerable: true,
    configurable: false,
  });
  Object.defineProperty(WasmSpanBufferClass, 'stats', {
    value: { capacity: 64, totalWrites: 0, spansCreated: 0 },
    writable: true,
    enumerable: true,
    configurable: true,
  });

  installWasmSpanBufferPrototype(
    WasmSpanBufferClass.prototype,
    messageLayoutFamily,
    messagePhysicalLayout,
    WasmSpanBufferClass,
    (buf) => {
      if (!isWasmSpanBufferInstance<T>(buf)) {
        throw new Error('Expected WASM-backed span buffer');
      }
      const tracer = buf._traceRoot.tracer;
      tracer.onStatsWillResetFor(buf);
      checkCapacityTuning(WasmSpanBufferClass.stats);
      const overflow = tracer.bufferStrategy.createOverflowBuffer(buf);
      if (!isWasmSpanBufferInstance<T>(overflow)) {
        throw new Error('Expected overflow buffer to be WASM-backed');
      }
      return overflow;
    },
  );

  const entry = registerWasmClassEntry(
    WasmSpanBufferClass,
    schema,
    mode,
    messageLayoutFamily,
    messagePhysicalLayout,
    eagerColumns,
  );
  if (!isWasmSpanBufferConstructor<T>(WasmSpanBufferClass, schema)) {
    throw new Error('Generated WasmSpanBuffer constructor lost its schema identity');
  }

  return { entry, ctor: WasmSpanBufferClass };
}

export function getWasmSpanBufferClass<T extends LogSchema>(
  schema: T,
  messageLayoutFamily: MessageLayoutFamily = 'mixed',
  messagePhysicalLayout: MessagePhysicalLayout = 'current',
  eagerColumns: EagerColumnDescriptor = EMPTY_EAGER_COLUMNS,
): WasmSpanBufferConstructor<T> {
  return getOrBuildWasmClassEntry(schema, messageLayoutFamily, messagePhysicalLayout, eagerColumns).ctor;
}

export function createWasmSpanBuffer<T extends LogSchema>(
  schema: T,
  opts: Omit<
    WasmSpanBufferOptions<T>,
    | 'logSchema'
    | '_traceRoot'
    | '_scopeValues'
    | '_opMetadata'
    | '_callsiteMetadata'
    | '_vocabularyGeneration'
    | '_layout'
  >,
  _traceRoot: ITraceRoot<T>,
  _scopeValues: Readonly<Record<string, unknown>>,
  _opMetadata: OpMetadata,
  _callsiteMetadata: OpMetadata,
): WasmSpanBufferInstance<T> {
  const messageLayoutFamily = opts.messageLayoutFamily ?? 'mixed';
  const messagePhysicalLayout = opts.messagePhysicalLayout ?? 'current';
  const eagerColumns = _opMetadata._physicalLayoutPlan?.eagerColumns ?? EMPTY_EAGER_COLUMNS;
  const { entry, ctor: WasmSpanBufferClass } = getOrBuildWasmClassEntry(
    schema,
    messageLayoutFamily,
    messagePhysicalLayout,
    eagerColumns,
  );
  const layout = resolveEntryLayout(entry, opts.capacity);
  return new WasmSpanBufferClass({
    allocator: opts.allocator,
    capacity: opts.capacity,
    messageLayoutFamily,
    messagePhysicalLayout,
    _identityMode: 'root',
    _generation: ++nextWasmBufferGeneration,
    _layout: layout,
    logSchema: schema,
    _traceRoot,
    _scopeValues,
    _opMetadata,
    _callsiteMetadata,
    _vocabularyGeneration: getVocabularyGeneration(),
  });
}

export function createWasmChildSpanBuffer<T extends LogSchema>(
  parent: WasmSpanBufferInstance<T>,
  opts: Omit<
    WasmSpanBufferOptions<T>,
    | 'logSchema'
    | '_traceRoot'
    | '_scopeValues'
    | '_opMetadata'
    | '_callsiteMetadata'
    | '_vocabularyGeneration'
    | '_layout'
  > & {
    schema?: T;
  },
  _traceRoot: ITraceRoot<T>,
  _scopeValues: Readonly<Record<string, unknown>>,
  _opMetadata: OpMetadata,
  _callsiteMetadata: OpMetadata,
): WasmSpanBufferInstance<T> {
  const childSchema = opts.schema ?? parent._logSchema;
  const parentCtor = parent.constructor;
  const parentMeta = getKnownWasmClassEntry(parentCtor);
  const eagerColumns = _opMetadata._physicalLayoutPlan?.eagerColumns ?? EMPTY_EAGER_COLUMNS;
  let WasmSpanBufferClass: WasmSpanBufferConstructor<T>;
  let messageLayoutFamily: MessageLayoutFamily;
  let messagePhysicalLayout: MessagePhysicalLayout;
  let layout: WasmPhysicalLayoutDescriptor;

  if (
    parentMeta !== undefined &&
    parentMeta.schema === childSchema &&
    parentMeta.eagerKey === eagerColumns.key &&
    (opts.messageLayoutFamily === undefined || opts.messageLayoutFamily === parentMeta.family) &&
    (opts.messagePhysicalLayout === undefined || opts.messagePhysicalLayout === parentMeta.physical) &&
    isWasmSpanBufferConstructor<T>(parentCtor, childSchema)
  ) {
    WasmSpanBufferClass = parentCtor;
    messageLayoutFamily = parentMeta.family;
    messagePhysicalLayout = parentMeta.physical;
    layout = opts.capacity === parent._capacity ? parent._layout : resolveEntryLayout(parentMeta, opts.capacity);
  } else {
    const resolvedParentCtor = getWasmSpanBufferConstructor(parent);
    messageLayoutFamily = opts.messageLayoutFamily ?? resolvedParentCtor.messageLayoutFamily;
    messagePhysicalLayout = opts.messagePhysicalLayout ?? resolvedParentCtor.messagePhysicalLayout;
    const resolved = getOrBuildWasmClassEntry(childSchema, messageLayoutFamily, messagePhysicalLayout, eagerColumns);
    WasmSpanBufferClass = resolved.ctor;
    layout =
      resolved.entry !== undefined
        ? resolveEntryLayout(resolved.entry, opts.capacity)
        : resolveFallbackClassLayout(
            WasmSpanBufferClass,
            childSchema,
            opts.capacity,
            messageLayoutFamily,
            messagePhysicalLayout,
            eagerColumns,
          );
  }

  return new WasmSpanBufferClass({
    allocator: opts.allocator,
    capacity: opts.capacity,
    messageLayoutFamily,
    messagePhysicalLayout,
    logSchema: childSchema,
    _identityMode: 'child',
    _parent: parent,
    _generation: ++nextWasmBufferGeneration,
    _layout: layout,
    _traceRoot,
    _scopeValues,
    _opMetadata,
    _callsiteMetadata,
    _vocabularyGeneration: getVocabularyGeneration(),
  });
}

export function createWasmOverflowBuffer<T extends LogSchema>(
  buffer: WasmSpanBufferInstance<T>,
  _traceRoot: ITraceRoot<T>,
  _scopeValues: Readonly<Record<string, unknown>>,
  _opMetadata: OpMetadata,
  _callsiteMetadata: OpMetadata,
): WasmSpanBufferInstance<T> {
  const WasmSpanBufferClass = getWasmSpanBufferConstructor(buffer);
  const overflow = new WasmSpanBufferClass({
    allocator: buffer._allocator,
    capacity: buffer._capacity,
    logSchema: buffer._logSchema,
    _traceRoot,
    _scopeValues,
    _opMetadata,
    _callsiteMetadata,
    _vocabularyGeneration: buffer._vocabularyGeneration,
    _identityMode: 'overflow',
    _identitySource: buffer._identitySource ?? buffer,
    _parent: buffer._parent,
    _generation: ++nextWasmBufferGeneration,
    _layout: buffer._layout,
  });
  overflow._statsReservedRows = 0;
  buffer._overflow = overflow;
  buffer._descriptor.overflow = overflow._descriptor;
  return overflow;
}
//#endregion smoo/lmao!n/wasm-mem.spanbuffer
