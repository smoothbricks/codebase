/**
 * SpanBuffer - Unified memory layout for trace logging.
 *
 * Submodules live under `./span-buffer/`:
 * - `compiled-codegen.ts`: pure-JS `new Function()` preamble/methods codegen
 * - `closure-materializer.ts`: no-eval closure-composed materializer (`workerd`)
 * - `factories.ts`: hot-path root, overflow, and child buffer factories
 *
 * @module spanBuffer
 */

import {
  activeMaterializerMode,
  type ColumnBufferExtension,
  DEFAULT_BUFFER_CAPACITY,
  type Field,
  getColumnBufferClass,
} from '@smoothbricks/arrow-builder';
import { checkCapacityTuning } from './capacityTuning.js';
import { installLifecycleAppenders } from './lifecycleAppenders.js';
import type { OpMetadata } from './opContext/opTypes.js';
import type { EagerColumnDescriptor } from './physicalLayoutPlan.js';
import type { MessageLayoutFamily, MessagePhysicalLayout } from './runtimeHint.js';
import { LogSchema } from './schema/LogSchema.js';
import {
  type ClosureMaterializerHelpers,
  createSpanBufferClosureInit,
  createSpanBufferClosureMethods,
} from './span-buffer/closure-materializer.js';
import { buildSpanBufferConstructorPreamble, buildSpanBufferMethodsSource } from './span-buffer/compiled-codegen.js';
import type { SpanBufferStats } from './spanBufferStats.js';
import { copyThreadIdTo, getThreadId } from './threadId.js';
import type { ITraceRoot } from './traceRoot.js';
import type { AnySpanBuffer, SpanBuffer } from './types.js';
import type { VocabularyGeneration } from './vocabularyRegistry.js';

export type { ITraceRoot };
export {
  createChildSpanBuffer,
  createOverflowBuffer,
  createSpanBuffer,
  MIN_ADAPTIVE_BUFFER_CAPACITY,
  resolveSpanBufferCapacity,
  THREAD_ID_BYTES,
} from './span-buffer/factories.js';

export const EMPTY_SCOPE: Readonly<Record<string, unknown>> = Object.freeze({});

declare global {
  var globalSpanCounter: number | undefined;
}

/** @internal */
export function _resetSpanBufferState(): void {
  // Generated classes own per-class state; tests use fresh schemas for isolation.
}

/** @internal */
export const SpanBufferTestUtils = {
  getNullBitmap(buffer: AnySpanBuffer, columnName: string): Uint8Array | undefined {
    return buffer.getNullsIfAllocated(columnName);
  },
  setCapacity(buffer: AnySpanBuffer, capacity: number): void {
    (buffer as { _capacity: number })._capacity = capacity;
  },
  setWriteIndex(buffer: AnySpanBuffer, writeIndex: number): void {
    buffer._writeIndex = writeIndex;
  },
  getWriteIndex(buffer: AnySpanBuffer): number {
    return buffer._writeIndex;
  },
};

//#region smoo/lmao!n/spanbuffer-layout.class-signature
export interface SpanBufferConstructor<T extends LogSchema = LogSchema> {
  new (
    capacity: number,
    stats: SpanBufferStats,
    parent: AnySpanBuffer | undefined,
    isChained: boolean,
    callsiteMetadata: OpMetadata | undefined,
    opMetadata: OpMetadata | undefined,
    traceRoot: ITraceRoot,
    vocabularyGeneration: VocabularyGeneration,
  ): SpanBuffer<T>;

  readonly schema: T;
  readonly stats: SpanBufferStats;
  readonly messageLayoutFamily: MessageLayoutFamily;
  readonly messagePhysicalLayout: MessagePhysicalLayout;
  readonly eagerColumns: EagerColumnDescriptor;
}
//#endregion smoo/lmao!n/spanbuffer-layout.class-signature

type GeneratedSpanBufferClass<T extends LogSchema> = new (
  capacity: number,
  stats: SpanBufferStats,
  parent: AnySpanBuffer | undefined,
  isChained: boolean,
  callsiteMetadata: OpMetadata | undefined,
  opMetadata: OpMetadata | undefined,
  traceRoot: ITraceRoot,
  vocabularyGeneration: VocabularyGeneration,
) => SpanBuffer<T>;

/** O(1) registry of valid SpanBuffer constructors -> schema, avoiding hot-path `Reflect.get` traps. */
const knownSpanBufferSchemas = new WeakMap<Function, LogSchema>();

function isGeneratedSpanBufferClass<T extends LogSchema>(
  ctor: new (...args: never[]) => unknown,
): ctor is GeneratedSpanBufferClass<T> {
  const prototype = Reflect.get(ctor, 'prototype');
  if (typeof prototype !== 'object' || prototype === null) {
    return false;
  }
  return (
    typeof Reflect.get(prototype, 'getOrCreateOverflow') === 'function' &&
    typeof Reflect.get(prototype, '_sealStats') === 'function' &&
    typeof Reflect.get(prototype, '_sealStatsChain') === 'function' &&
    typeof Reflect.get(prototype, 'isParentOf') === 'function' &&
    typeof Reflect.get(prototype, 'isChildOf') === 'function'
  );
}

function isSpanBufferConstructorForSchema<T extends LogSchema = LogSchema>(
  ctor: Function,
  schema?: T,
): ctor is SpanBufferConstructor<T> {
  const knownSchema = knownSpanBufferSchemas.get(ctor);
  if (knownSchema !== undefined) {
    return schema === undefined || knownSchema === schema;
  }
  const ctorSchema = Reflect.get(ctor, 'schema');
  return (
    Boolean(ctorSchema) &&
    (schema === undefined || ctorSchema === schema) &&
    typeof Reflect.get(ctor, 'stats') === 'object'
  );
}

/** @internal */
export function isValidPlannedSpanBufferConstructor<T extends LogSchema>(
  ctor: SpanBufferConstructor<LogSchema>,
  schema: T,
): ctor is SpanBufferConstructor<T> {
  return isSpanBufferConstructorForSchema(ctor, schema);
}

/** @internal */
export function getSpanBufferConstructorForBuffer<T extends LogSchema>(
  buffer: SpanBuffer<T>,
): SpanBufferConstructor<T> {
  const ctor = buffer.constructor;
  if (!isSpanBufferConstructorForSchema(ctor, buffer._logSchema)) {
    throw new TypeError('Buffer constructor does not match buffer schema');
  }
  return ctor;
}

function createSpanBufferConstructor<T extends LogSchema>(
  schema: T,
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
  generatedClass: GeneratedSpanBufferClass<T>,
  eagerColumns: EagerColumnDescriptor,
): SpanBufferConstructor<T> {
  const stats: SpanBufferStats = {
    capacity: DEFAULT_BUFFER_CAPACITY,
    totalWrites: 0,
    spansCreated: 0,
  };
  installLifecycleAppenders(generatedClass.prototype, messageLayoutFamily, messagePhysicalLayout);
  Object.defineProperties(generatedClass, {
    schema: { value: schema, enumerable: true },
    messageLayoutFamily: { value: messageLayoutFamily, enumerable: true },
    messagePhysicalLayout: { value: messagePhysicalLayout, enumerable: true },
    eagerColumns: { value: eagerColumns, enumerable: true },
    stats: { value: stats, enumerable: true },
  });

  if (!isSpanBufferConstructorForSchema(generatedClass, schema)) {
    throw new TypeError('Generated column buffer constructor initialization failed');
  }
  knownSpanBufferSchemas.set(generatedClass, schema);
  return generatedClass;
}

const spanBufferClassCache = new WeakMap<LogSchema, Map<string, SpanBufferConstructor<LogSchema>>>();
const messageStorageSchemas = new WeakMap<LogSchema, Map<string, LogSchema>>();
const EMPTY_EAGER_COLUMNS: EagerColumnDescriptor = Object.freeze({
  names: Object.freeze([]),
  words: Object.freeze([]),
  key: '',
});

function buildClassCacheKey(
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
  eagerKey: string,
): string {
  const mode = activeMaterializerMode();
  if (eagerKey.length === 0 && messageLayoutFamily === 'mixed' && messagePhysicalLayout === 'current') {
    return mode === 'compiled' ? 'compiled:mixed:current:' : 'closure:mixed:current:';
  }
  return `${mode}:${messageLayoutFamily}:${messagePhysicalLayout}:${eagerKey}`;
}

function resolveCompiledEagerColumns(schema: LogSchema, requestedNames: readonly string[]): EagerColumnDescriptor {
  if (requestedNames.length === 0) return EMPTY_EAGER_COLUMNS;
  const requested = new Set(requestedNames);
  const names: string[] = [];
  const words = Array.from({ length: Math.ceil(schema._columnNames.length / 32) }, () => 0);
  for (let columnIndex = 0; columnIndex < schema._columnNames.length; columnIndex++) {
    const name = schema._columnNames[columnIndex];
    if (name === undefined || !requested.delete(name)) continue;
    names.push(name);
    const wordIndex = columnIndex >>> 5;
    words[wordIndex] = ((words[wordIndex] ?? 0) | (1 << (columnIndex & 31))) >>> 0;
  }
  if (requested.size !== 0) {
    throw new TypeError(
      `Unknown compiled eager column${requested.size === 1 ? '' : 's'}: ${[...requested].join(', ')}`,
    );
  }
  while (words.length !== 0 && words[words.length - 1] === 0) words.pop();
  const frozenWords = Object.freeze(words);
  return Object.freeze({
    names: Object.freeze(names),
    words: frozenWords,
    key: frozenWords.map((word) => word.toString(16).padStart(8, '0')).join(''),
  });
}

function getStorageSchema(
  schema: LogSchema,
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
): LogSchema {
  let byLayout = messageStorageSchemas.get(schema);
  const key = `${messageLayoutFamily}:${messagePhysicalLayout}`;
  let storageSchema = byLayout?.get(key);
  if (storageSchema === undefined) {
    const fields: Record<string, Field> = {};
    for (const [name, field] of schema._columns) {
      if (name !== 'message') fields[name] = field;
    }
    storageSchema = new LogSchema(fields, schema.library);
    byLayout ??= new Map();
    byLayout.set(key, storageSchema);
    messageStorageSchemas.set(schema, byLayout);
  }
  return storageSchema;
}

function isSpanBufferValue(value: unknown): value is AnySpanBuffer {
  return typeof value === 'object' && value !== null;
}

function isTraceRootValue(value: unknown): value is ITraceRoot {
  return typeof value === 'object' && value !== null;
}

function isTypedSpanBuffer(value: AnySpanBuffer): value is SpanBuffer<LogSchema> {
  return typeof value === 'object' && value !== null;
}

const CLOSURE_HELPERS: ClosureMaterializerHelpers = {
  emptyScope: EMPTY_SCOPE,
  asParentBuffer(value: unknown): AnySpanBuffer | undefined {
    return isSpanBufferValue(value) ? value : undefined;
  },
  requireTraceRoot(value: unknown): ITraceRoot {
    if (!isTraceRootValue(value)) throw new TypeError('SpanBuffer construction requires a traceRoot');
    return value;
  },
  requireTypedBuffer(value: AnySpanBuffer): SpanBuffer<LogSchema> {
    if (!isTypedSpanBuffer(value)) throw new TypeError('SpanBuffer instance is not initialized');
    return value;
  },
  staticsOf(self: AnySpanBuffer): SpanBufferConstructor {
    const ctor = self.constructor;
    if (!isSpanBufferConstructorForSchema(ctor)) throw new TypeError('SpanBuffer constructor is not initialized');
    return ctor;
  },
  createOverflow(self: AnySpanBuffer): AnySpanBuffer {
    const tracer = self._traceRoot.tracer;
    tracer.onStatsWillResetFor(self);
    checkCapacityTuning(this.staticsOf(self).stats);
    return tracer.bufferStrategy.createOverflowBuffer(this.requireTypedBuffer(self));
  },
};

export function materializeCompiledSpanBufferClass<T extends LogSchema>(
  schema: T,
  messageLayoutFamily: MessageLayoutFamily,
  messagePhysicalLayout: MessagePhysicalLayout,
  eagerColumnNames: readonly string[],
  factory: () => new (...args: never[]) => unknown,
): SpanBufferConstructor<T> {
  const eagerColumns = resolveCompiledEagerColumns(schema, eagerColumnNames);
  const cacheKey = buildClassCacheKey(messageLayoutFamily, messagePhysicalLayout, eagerColumns.key);
  let familyClasses = spanBufferClassCache.get(schema);
  const cached = familyClasses?.get(cacheKey);
  if (
    cached !== undefined &&
    isSpanBufferConstructorForSchema(cached, schema) &&
    cached.messageLayoutFamily === messageLayoutFamily &&
    cached.messagePhysicalLayout === messagePhysicalLayout
  ) {
    return cached;
  }

  const compiledClass = factory();
  if (!isGeneratedSpanBufferClass<T>(compiledClass)) {
    throw new TypeError('Compiled SpanBuffer class is missing the required buffer contract');
  }
  const SpanBufferClass = createSpanBufferConstructor(
    schema,
    messageLayoutFamily,
    messagePhysicalLayout,
    compiledClass,
    eagerColumns,
  );
  familyClasses ??= new Map();
  familyClasses.set(cacheKey, SpanBufferClass);
  spanBufferClassCache.set(schema, familyClasses);
  return SpanBufferClass;
}

//#region smoo/lmao!n/spanbuffer-layout.constructor
export function getSpanBufferClass<T extends LogSchema>(
  schema: T,
  messageLayoutFamily: MessageLayoutFamily = 'mixed',
  messagePhysicalLayout: MessagePhysicalLayout = 'current',
  eagerColumns: EagerColumnDescriptor = EMPTY_EAGER_COLUMNS,
): SpanBufferConstructor<T> {
  const cacheKey = buildClassCacheKey(messageLayoutFamily, messagePhysicalLayout, eagerColumns.key);
  let familyClasses = spanBufferClassCache.get(schema);
  const cached = familyClasses?.get(cacheKey);
  if (
    cached !== undefined &&
    isSpanBufferConstructorForSchema(cached, schema) &&
    cached.messageLayoutFamily === messageLayoutFamily &&
    cached.messagePhysicalLayout === messagePhysicalLayout
  ) {
    return cached;
  }

  const extension: ColumnBufferExtension = {
    preallocatedColumns: eagerColumns.names,
    constructorParams: 'stats, parent, isChained, callsiteMetadata, opMetadata, traceRoot, vocabularyGeneration',
    dependencies: {
      copyThreadIdTo,
      getThreadId,
      EMPTY_SCOPE,
      checkCapacityTuning,
    },
    closureInit: createSpanBufferClosureInit(messageLayoutFamily, messagePhysicalLayout, CLOSURE_HELPERS),
    closureMethods: createSpanBufferClosureMethods(messageLayoutFamily, CLOSURE_HELPERS),
    constructorPreamble: buildSpanBufferConstructorPreamble(messageLayoutFamily, messagePhysicalLayout),
    methods: buildSpanBufferMethodsSource(messageLayoutFamily),
  };

  const storageSchema = getStorageSchema(schema, messageLayoutFamily, messagePhysicalLayout);
  const generatedClass = getColumnBufferClass(storageSchema, extension, storageSchema);
  if (!isGeneratedSpanBufferClass<T>(generatedClass)) {
    throw new TypeError('Generated column buffer is missing SpanBuffer methods');
  }

  const SpanBufferClass = createSpanBufferConstructor(
    schema,
    messageLayoutFamily,
    messagePhysicalLayout,
    generatedClass,
    eagerColumns,
  );

  familyClasses ??= new Map();
  familyClasses.set(cacheKey, SpanBufferClass);
  spanBufferClassCache.set(schema, familyClasses);
  return SpanBufferClass;
}
//#endregion smoo/lmao!n/spanbuffer-layout.constructor
