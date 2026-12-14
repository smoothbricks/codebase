import { describe, expect, it } from 'bun:test';
import { S } from '../../schema/builder.js';
import { ColumnSchema } from '../../schema/ColumnSchema.js';
import { createAttributeColumns } from '../createBuilders.js';
import { createColumnBuffer } from '../createColumnBuffer.js';

describe('createAttributeColumns', () => {
  it('allocates typed storage matching each schema field kind', () => {
    const schema = new ColumnSchema({
      userId: S.category(),
      isActive: S.boolean(),
      score: S.number(),
    });

    const columns = createAttributeColumns(schema, 64);

    expect(columns).toHaveProperty('userId');
    expect(columns).toHaveProperty('isActive');
    expect(columns).toHaveProperty('score');
    expect(Array.isArray(columns.userId)).toBe(true);
    expect(columns.isActive).toBeInstanceOf(Uint8Array);
    expect(columns.score).toBeInstanceOf(Float64Array);
  });
});

describe('ColumnBuffer eager vs lazy column allocation', () => {
  it('allocates eager schema columns immediately and defers lazy columns', () => {
    const schema = new ColumnSchema({
      message: S.category().eager(),
      userId: S.category(),
      requestId: S.category(),
      count: S.number(),
      active: S.boolean(),
    });
    const buffer = createColumnBuffer(schema, 64);

    expect(Array.isArray(buffer.message_values)).toBe(true);

    const userIdColumn = buffer.userId_values;
    expect(Array.isArray(userIdColumn)).toBe(true);

    const proto: unknown = Object.getPrototypeOf(buffer);
    expect(proto).not.toBeNull();
    if (proto === null || typeof proto !== 'object') {
      throw new Error('Expected ColumnBuffer prototype object');
    }
    const descriptor = Object.getOwnPropertyDescriptor(proto, 'requestId_values');
    expect(descriptor?.get).toBeDefined();

    const requestIdColumn = buffer.requestId_values;
    expect(Array.isArray(requestIdColumn)).toBe(true);
  });

  it('allocates null bitmaps lazily and caches per column', () => {
    const schema = new ColumnSchema({
      userId: S.category(),
      requestId: S.category(),
    });
    const buffer = createColumnBuffer(schema, 64);

    const userIdNulls = buffer.userId_nulls;
    expect(userIdNulls).toBeInstanceOf(Uint8Array);
    expect(userIdNulls.length).toBeGreaterThan(0);

    const proto: unknown = Object.getPrototypeOf(buffer);
    if (proto === null || typeof proto !== 'object') {
      throw new Error('Expected ColumnBuffer prototype object');
    }
    const bitmapDescriptor = Object.getOwnPropertyDescriptor(proto, 'requestId_nulls');
    expect(bitmapDescriptor?.get).toBeDefined();

    const requestIdNulls = buffer.requestId_nulls;
    expect(requestIdNulls).toBeInstanceOf(Uint8Array);
    expect(userIdNulls).not.toBe(requestIdNulls);
    expect(buffer.userId_nulls).toBe(userIdNulls);
  });

  it('keeps untouched sparse columns unallocated on prototype getters', () => {
    const schema = new ColumnSchema({
      col1: S.number(),
      col2: S.number(),
      col3: S.number(),
      col4: S.number(),
      col5: S.number(),
    });
    const buffer = createColumnBuffer(schema, 1024);

    buffer.col1_values[0] = 1;
    buffer.col3_values[0] = 3;

    const proto: unknown = Object.getPrototypeOf(buffer);
    if (proto === null || typeof proto !== 'object') {
      throw new Error('Expected ColumnBuffer prototype object');
    }
    expect(Object.getOwnPropertyDescriptor(proto, 'col2_values')?.get).toBeDefined();
    expect(Object.getOwnPropertyDescriptor(proto, 'col4_values')?.get).toBeDefined();
    expect(Object.getOwnPropertyDescriptor(proto, 'col5_values')?.get).toBeDefined();
  });

  it('returns the same cached column storage on repeated reads and writes', () => {
    const schema = new ColumnSchema({
      userId: S.category(),
      count: S.number(),
    });
    const buffer = createColumnBuffer(schema, 64);

    const userIdColumn = buffer.userId_values;
    const countColumn = buffer.count_values;
    userIdColumn[0] = 'user-123';
    countColumn[0] = 45.67;

    expect(buffer.userId_values).toBe(userIdColumn);
    expect(buffer.count_values).toBe(countColumn);
    expect(userIdColumn[0]).toBe('user-123');
    expect(countColumn[0]).toBe(45.67);
  });

  it('allocates the matching storage array type for every field lane', () => {
    const enumValues = Array.from({ length: 256 }, (_, i) => `VALUE_${i}`);
    const schema = new ColumnSchema({
      smallEnum: S.enum(['A', 'B', 'C']),
      maxUint8Enum: S.enum(enumValues),
      category: S.category(),
      text: S.text(),
      num: S.number(),
      bool: S.boolean(),
    });
    const buffer = createColumnBuffer(schema, 64);

    expect(buffer.smallEnum_values).toBeInstanceOf(Uint8Array);
    expect(buffer.maxUint8Enum_values).toBeInstanceOf(Uint8Array);
    expect(Array.isArray(buffer.category_values)).toBe(true);
    expect(Array.isArray(buffer.text_values)).toBe(true);
    expect(buffer.num_values).toBeInstanceOf(Float64Array);
    expect(buffer.bool_values).toBeInstanceOf(Uint8Array);
  });
});
