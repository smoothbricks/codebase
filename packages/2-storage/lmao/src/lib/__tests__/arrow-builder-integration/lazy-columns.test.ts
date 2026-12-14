import { describe, expect, it } from 'bun:test';
import { createTagWriter, S } from '../../../index.js';
import { createSpanBuffer } from '../../spanBuffer.js';
import { createTestOpMetadata, createTestSchema, createTestSpanContext, createTestTraceRoot } from '../test-helpers.js';

/**
 * Tests for SpanBuffer lazy vs eager column initialization.
 *
 * Generic ColumnBuffer lazy allocation is owned and tested by `@smoothbricks/arrow-builder`
 * (`packages/2-storage/arrow-builder/src/lib/buffer/__tests__/lazyColumns.test.ts`).
 * This suite covers LMAO's own SpanBuffer and TagWriter lazy-column wiring.
 */

describe('SpanBuffer Lazy Column Allocation', () => {
  it('should have eager columns allocated immediately and lazy columns undefined until accessed', () => {
    const schema = createTestSchema({
      userId: S.category(),
      requestId: S.category(),
      count: S.number(),
      operation: S.enum(['CREATE', 'READ', 'UPDATE', 'DELETE']),
    });

    const buffer = createSpanBuffer(schema, createTestTraceRoot('test-trace'), createTestOpMetadata(), 8);

    // Eager columns (system columns) should be allocated immediately
    expect(buffer.timestamp).toBeDefined();
    expect(buffer.timestamp).toBeInstanceOf(BigInt64Array);
    expect(buffer.entry_type).toBeDefined();
    expect(buffer.entry_type).toBeInstanceOf(Uint8Array);

    // System schema's message column is EAGER - always allocated
    expect(Array.isArray(buffer.message_values)).toBe(true);

    // Lazy columns (user attributes) should be undefined before access
    expect(buffer.getColumnIfAllocated('userId')).toBeUndefined();
    expect(buffer.getColumnIfAllocated('requestId')).toBeUndefined();
    expect(buffer.getColumnIfAllocated('count')).toBeUndefined();
    expect(buffer.getColumnIfAllocated('operation')).toBeUndefined();

    // Access one lazy column - should trigger allocation
    const userIdColumn = buffer.userId_values;
    expect(Array.isArray(userIdColumn)).toBe(true);

    // After access, the column should be allocated
    expect(buffer.getColumnIfAllocated('userId')).toBeDefined();
    expect(buffer.getColumnIfAllocated('userId')).toBe(userIdColumn);

    // Other columns should still be undefined
    expect(buffer.getColumnIfAllocated('requestId')).toBeUndefined();
    expect(buffer.getColumnIfAllocated('count')).toBeUndefined();
    expect(buffer.getColumnIfAllocated('operation')).toBeUndefined();

    // Access another column
    const countColumn = buffer.count_values;
    expect(countColumn).toBeInstanceOf(Float64Array);

    // Now both accessed columns should be allocated
    expect(buffer.getColumnIfAllocated('userId')).toBeDefined();
    expect(buffer.getColumnIfAllocated('count')).toBeDefined();
    expect(buffer.getColumnIfAllocated('count')).toBe(countColumn);

    // Unaccessed columns should still be undefined
    expect(buffer.getColumnIfAllocated('requestId')).toBeUndefined();
    expect(buffer.getColumnIfAllocated('operation')).toBeUndefined();
  });

  it('should allocate lazy columns when TagWriter writes to them', () => {
    const schema = createTestSchema({
      userId: S.category(),
      requestId: S.category(),
      count: S.number(),
      operation: S.enum(['CREATE', 'READ', 'UPDATE', 'DELETE']),
    });

    const buffer = createSpanBuffer(schema, createTestTraceRoot('test-trace'), createTestOpMetadata(), 8);
    const context = createTestSpanContext(schema, buffer);

    // Lazy columns should be undefined before TagWriter access
    expect(buffer.getColumnIfAllocated('userId')).toBeUndefined();
    expect(buffer.getColumnIfAllocated('requestId')).toBeUndefined();
    expect(buffer.getColumnIfAllocated('count')).toBeUndefined();
    expect(buffer.getColumnIfAllocated('operation')).toBeUndefined();

    // Create TagWriter and write to one column (createTagWriter expects LogSchema instance)
    const tagWriter = createTagWriter(schema, context);
    tagWriter.userId('user-123');

    // After TagWriter write, the column should be allocated
    expect(buffer.getColumnIfAllocated('userId')).toBeDefined();
    const userIdColumn = buffer.getColumnIfAllocated('userId');
    expect(Array.isArray(userIdColumn)).toBe(true);
    if (!Array.isArray(userIdColumn)) {
      throw new Error('Expected userId column to allocate as a string array');
    }
    expect(userIdColumn[0]).toBe('user-123');

    // Other columns should still be undefined
    expect(buffer.getColumnIfAllocated('requestId')).toBeUndefined();
    expect(buffer.getColumnIfAllocated('count')).toBeUndefined();
    expect(buffer.getColumnIfAllocated('operation')).toBeUndefined();

    // Write to another column via TagWriter
    tagWriter.count(42);

    // Now both columns should be allocated
    expect(buffer.getColumnIfAllocated('userId')).toBeDefined();
    expect(buffer.getColumnIfAllocated('count')).toBeDefined();
    const countColumn = buffer.getColumnIfAllocated('count');
    expect(countColumn).toBeInstanceOf(Float64Array);
    if (!(countColumn instanceof Float64Array)) {
      throw new Error('Expected count column to allocate as Float64Array');
    }
    expect(countColumn[0]).toBe(42);

    // Unaccessed columns should still be undefined
    expect(buffer.getColumnIfAllocated('requestId')).toBeUndefined();
    expect(buffer.getColumnIfAllocated('operation')).toBeUndefined();

    // Write to enum column via TagWriter
    tagWriter.operation('CREATE');

    // Enum column should now be allocated
    expect(buffer.getColumnIfAllocated('operation')).toBeDefined();
    const operationColumn = buffer.getColumnIfAllocated('operation');
    expect(operationColumn).toBeInstanceOf(Uint8Array);
    if (!(operationColumn instanceof Uint8Array)) {
      throw new Error('Expected operation column to allocate as Uint8Array');
    }
    // Enum values are mapped to indices (CREATE = 0, READ = 1, etc.)
    expect(operationColumn[0]).toBe(0);
  });
});
