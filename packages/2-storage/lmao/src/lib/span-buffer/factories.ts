/**
 * Hot-path root, overflow, and child SpanBuffer factories.
 */

import { align8Kernel } from '../../arrow/kernels.js';
import type { OpMetadata } from '../opContext/opTypes.js';
import type { LogSchema } from '../schema/LogSchema.js';
import {
  getSpanBufferClass,
  getSpanBufferConstructorForBuffer,
  isValidPlannedSpanBufferConstructor,
  type SpanBufferConstructor,
} from '../spanBuffer.js';
import type { ITraceRoot } from '../traceRoot.js';
import type { AnySpanBuffer, SpanBuffer } from '../types.js';
import { getVocabularyGeneration } from '../vocabularyRegistry.js';

export const MIN_ADAPTIVE_BUFFER_CAPACITY = 8;
export const THREAD_ID_BYTES = 8;

export function resolveSpanBufferCapacity(explicitCapacity: number | undefined, adaptiveCapacity: number): number {
  if (explicitCapacity === undefined) {
    return adaptiveCapacity >= MIN_ADAPTIVE_BUFFER_CAPACITY ? adaptiveCapacity : MIN_ADAPTIVE_BUFFER_CAPACITY;
  }
  if (!Number.isSafeInteger(explicitCapacity) || explicitCapacity < 2) {
    throw new RangeError('Explicit span buffer capacity must be a safe integer of at least 2');
  }
  return explicitCapacity;
}

//#region smoo/lmao!n/spanbuffer-layout.create-root
export function createSpanBuffer<T extends LogSchema>(
  schema: T,
  traceRoot: ITraceRoot,
  opMetadata: OpMetadata,
  capacity?: number,
  plannedClass?: SpanBufferConstructor<T>,
): SpanBuffer<T> {
  const metadataPlan = opMetadata._physicalLayoutPlan;
  const metadataSpanBufferClass = metadataPlan?.SpanBufferClass;
  if (metadataSpanBufferClass !== undefined && !isValidPlannedSpanBufferConstructor(metadataSpanBufferClass, schema)) {
    throw new TypeError('Planned SpanBuffer class does not match schema');
  }
  const plannedSpanBufferClass = plannedClass ?? metadataSpanBufferClass;
  const SpanBufferClass = plannedSpanBufferClass ?? getSpanBufferClass(schema);
  const stats = SpanBufferClass.stats;

  const actualCapacity =
    plannedSpanBufferClass === undefined
      ? resolveSpanBufferCapacity(capacity, stats.capacity)
      : (capacity ?? (stats.capacity >= MIN_ADAPTIVE_BUFFER_CAPACITY ? stats.capacity : MIN_ADAPTIVE_BUFFER_CAPACITY));

  stats.spansCreated++;

  const buffer = new SpanBufferClass(
    actualCapacity,
    stats,
    undefined,
    false,
    opMetadata,
    opMetadata,
    traceRoot,
    getVocabularyGeneration(),
  );
  traceRoot._topology.registerRoot(buffer);
  return buffer;
}
//#endregion smoo/lmao!n/spanbuffer-layout.create-root

//#region smoo/lmao!n/spanbuffer-layout.create-overflow
export function createOverflowBuffer<T extends LogSchema>(buffer: SpanBuffer<T>): SpanBuffer<T> {
  const SpanBufferClass = getSpanBufferConstructorForBuffer(buffer);
  const stats = SpanBufferClass.stats;
  const capacity = align8Kernel(stats.capacity);

  const nextBuffer = new SpanBufferClass(
    capacity,
    stats,
    buffer,
    true,
    buffer._callsiteMetadata,
    buffer._opMetadata,
    buffer._traceRoot,
    buffer._vocabularyGeneration,
  );

  buffer._overflow = nextBuffer;
  buffer._traceRoot._topology.adoptOverflow(buffer, nextBuffer);
  return nextBuffer;
}
//#endregion smoo/lmao!n/spanbuffer-layout.create-overflow

//#region smoo/lmao!n/spanbuffer-layout.create-child
export function createChildSpanBuffer<T extends LogSchema>(
  parentBuffer: AnySpanBuffer,
  SpanBufferClass: SpanBufferConstructor<T>,
  callsiteMetadata: OpMetadata,
  opMetadata: OpMetadata,
  capacity?: number,
): SpanBuffer<T> {
  const stats = SpanBufferClass.stats;
  const actualCapacity =
    capacity ?? (stats.capacity >= MIN_ADAPTIVE_BUFFER_CAPACITY ? stats.capacity : MIN_ADAPTIVE_BUFFER_CAPACITY);

  stats.spansCreated++;

  const traceRoot = parentBuffer._traceRoot;
  const childBuffer = new SpanBufferClass(
    actualCapacity,
    stats,
    parentBuffer,
    false,
    callsiteMetadata,
    opMetadata,
    traceRoot,
    getVocabularyGeneration(),
  );

  traceRoot._topology.registerChild(parentBuffer, childBuffer);
  return childBuffer;
}
//#endregion smoo/lmao!n/spanbuffer-layout.create-child
