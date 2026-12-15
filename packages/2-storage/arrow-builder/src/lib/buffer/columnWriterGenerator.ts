/**
 * Runtime code generation for ColumnWriter classes that write to AnyColumnBuffer.
 *
 * ColumnWriter provides a fluent API for writing rows to a AnyColumnBuffer:
 * - `nextRow()` advances to the next row (handles overflow automatically)
 * - Fluent setter methods for each schema column (e.g., `.userId("123").status("ok")`)
 *
 * WHY separate ColumnWriter from AnyColumnBuffer:
 * - AnyColumnBuffer owns storage (TypedArrays, null bitmaps)
 * - ColumnWriter owns write position and fluent API
 * - Writers can be extended (via _getNextBuffer) for custom overflow handling
 * - Same buffer can have multiple writers (different write positions)
 *
 * Flow:
 * 1. `nextRow()` checks overflow, handles it, then increments `_writeIndex`
 * 2. Fluent setters write at `_writeIndex` (already incremented by nextRow)
 * 3. Return `this` for chaining: `writer.nextRow().userId("123").status("ok")`
 */

import type { ColumnSchema } from '../schema/ColumnSchema.js';
import { buildColumnAccessorPlan, type ColumnPlanEntry } from './accessorPlan.js';
import { assertClosureMaterializable, materializeColumnWriterClass } from './closureMaterializers.js';
import { activeMaterializerMode } from './codegenCapability.js';
import type { AnyColumnBuffer } from './types.js';

/**
 * Extension options for injecting custom code into generated ColumnWriter classes.
 *
 * WHY: Consumers (like lmao's SpanLogger) need to add domain-specific properties
 * and methods to the generated class. This extension mechanism allows injecting
 * code directly into the generated class for optimal performance.
 */
export interface ColumnWriterExtension {
  /** Runtime-selected nullable columns whose backing lanes already exist on the buffer. */
  preallocatedColumns?: readonly string[];

  /**
   * Additional code to add to the constructor (after _buffer and _writeIndex are set).
   * Has access to `this`, `buffer`, and any constructorParams.
   * @example
   * ```
   * this._scope = scope;
   * this._taskContext = taskContext;
   * ```
   */
  constructorCode?: string;

  /**
   * Additional methods to add to the class body.
   * @example
   * ```
   * info(message) {
   *   this._buffer._operations[this._writeIndex] = 1;
   *   return this;
   * }
   * ```
   */
  methods?: string;

  /**
   * Additional code to add before the class definition (module-level).
   * Useful for helper functions, symbols, constants, etc.
   * These can reference dependencies by name (they're in scope).
   * @example
   * ```
   * const ENTRY_TYPE = { INFO: 1, WARN: 2, ERROR: 3 };
   * ```
   */
  classPreamble?: string;

  /**
   * Additional code to add at the top of the constructor body
   * (before _buffer and _writeIndex assignment).
   * Has access to constructor parameters.
   * @example
   * ```
   * const computedValue = someHelper(scope);
   * ```
   */
  constructorPreamble?: string;

  /**
   * Constructor parameters beyond buffer.
   * These are added AFTER buffer in the constructor signature.
   * @example "scope, taskContext"
   */
  constructorParams?: string;

  /**
   * Runtime dependencies to inject into the generated class closure.
   * Keys become variable names available in classPreamble, constructorCode, and methods.
   * Values are the actual runtime objects/functions.
   *
   * NOTE: Dependencies are NOT included in the cache key - they should be
   * stable singleton values (like module-level functions).
   *
   * @example
   * ```
   * dependencies: {
   *   setNullBit: setNullBit,
   *   internString: internString
   * }
   * // Then in methods: "helpers.setNullBit(this._buffer.userId_nulls, idx);"
   * ```
   */
  dependencies?: Record<string, unknown>;
}

/**
 * ColumnWriter with schema-specific fluent setter methods.
 *
 * Each schema field gets a setter method that:
 * 1. Writes the value at _writeIndex
 * 2. Returns `this` for fluent chaining
 *
 * @example
 * ```typescript
 * const writer: ColumnWriter<{ userId: S.category(), count: S.number() }>;
 * writer.nextRow().userId("u123").count(42);
 * ```
 */
export type ColumnWriter<T extends ColumnSchema = ColumnSchema, TBuffer extends AnyColumnBuffer = AnyColumnBuffer> = {
  _buffer: TBuffer;
  _writeIndex: number;
  nextRow(): ColumnWriter<T, TBuffer>;
  _getNextBuffer(): TBuffer;
} & {
  [K in keyof T['fields']]: (value: import('../schema/core.js').Output<T['fields'][K]>) => ColumnWriter<T, TBuffer>;
};

/**
 * Get the setter method body for a schema field type
 */
function getSetterBody(column: ColumnPlanEntry): string {
  const { name: columnName, storage, mode } = column;
  const schemaType = storage.schemaType;
  const isEager = mode === 'eager';
  const isPreallocated = mode === 'preallocated';

  if (isPreallocated) {
    if (schemaType === 'boolean') {
      return `
    const idx = this._writeIndex;
    const byteIdx = idx >>> 3;
    const bitMask = 1 << (idx & 7);
    this._buffer._${columnName}_nulls[byteIdx] |= bitMask;
    if (value) this._buffer._${columnName}_values[byteIdx] |= bitMask;
    else this._buffer._${columnName}_values[byteIdx] &= ~bitMask;
    return this;`;
    }
    if (schemaType === 'enum') {
      return `
    const idx = this._writeIndex;
    const enumIndex = this._${columnName}_enumLookup.get(value);
    if (enumIndex === undefined) throw new Error(\`Invalid enum value "\${value}" for field "${columnName}". Valid values: \${this._buffer.${columnName}_enumValues.join(', ')}\`);
    this._buffer._${columnName}_nulls[idx >>> 3] |= (1 << (idx & 7));
    this._buffer._${columnName}_values[idx] = enumIndex;
    return this;`;
    }
    if (schemaType === 'binary') {
      return `
    const idx = this._writeIndex;
    if (typeof value === 'object' && value !== null && !(value instanceof Uint8Array)) Object.freeze(value);
    this._buffer._${columnName}_nulls[idx >>> 3] |= (1 << (idx & 7));
    this._buffer._${columnName}_values[idx] = value;
    return this;`;
    }
    return `
    const idx = this._writeIndex;
    this._buffer._${columnName}_nulls[idx >>> 3] |= (1 << (idx & 7));
    this._buffer._${columnName}_values[idx] = value;
    return this;`;
  }

  if (schemaType === 'boolean') {
    // Bit-packed boolean: set bit in values bitmap
    if (isEager) {
      return `
    const idx = this._writeIndex;
    const byteIdx = idx >>> 3;
    const bitMask = 1 << (idx & 7);
    if (value) {
      this._buffer.${columnName}_values[byteIdx] |= bitMask;
    } else {
      this._buffer.${columnName}_values[byteIdx] &= ~bitMask;
    }
    return this;`;
    }

    return `
    const idx = this._writeIndex;
    const byteIdx = idx >>> 3;
    const bitMask = 1 << (idx & 7);
    this._buffer.${columnName}_nulls[byteIdx] |= bitMask;
    if (value) {
      this._buffer.${columnName}_values[byteIdx] |= bitMask;
    } else {
      this._buffer.${columnName}_values[byteIdx] &= ~bitMask;
    }
    return this;`;
  }

  if (schemaType === 'enum') {
    // O(1) enum lookup via pre-built Map (generated in class preamble)
    if (isEager) {
      return `
    const idx = this._writeIndex;
    const enumIndex = this._${columnName}_enumLookup.get(value);
    if (enumIndex === undefined) {
      throw new Error(\`Invalid enum value "\${value}" for field "${columnName}". Valid values: \${this._buffer.${columnName}_enumValues.join(', ')}\`);
    }
    this._buffer.${columnName}_values[idx] = enumIndex;
    return this;`;
    }

    return `
    const idx = this._writeIndex;
    const enumIndex = this._${columnName}_enumLookup.get(value);
    if (enumIndex === undefined) {
      throw new Error(\`Invalid enum value "\${value}" for field "${columnName}". Valid values: \${this._buffer.${columnName}_enumValues.join(', ')}\`);
    }
    this._buffer.${columnName}_nulls[idx >>> 3] |= (1 << (idx & 7)); // Set not-null
    this._buffer.${columnName}_values[idx] = enumIndex;
    return this;`;
  }

  if (schemaType === 'binary') {
    // Binary column: shallow-freeze objects to prevent top-level mutation between tag and flush.
    // Nested objects are NOT frozen (deep freeze is expensive); callers must not mutate nested state after tagging.
    // S.binary() stores Uint8Array directly (no freeze needed for typed arrays)
    // S.unknown() / S.object() stores frozen object reference
    if (isEager) {
      return `
    const idx = this._writeIndex;
    if (typeof value === 'object' && value !== null && !(value instanceof Uint8Array)) {
      Object.freeze(value);
    }
    this._buffer.${columnName}_values[idx] = value;
    return this;`;
    }

    return `
    const idx = this._writeIndex;
    if (typeof value === 'object' && value !== null && !(value instanceof Uint8Array)) {
      Object.freeze(value);
    }
    this._buffer.${columnName}_nulls[idx >>> 3] |= (1 << (idx & 7));
    this._buffer.${columnName}_values[idx] = value;
    return this;`;
  }

  if (isEager) {
    return `
    const idx = this._writeIndex;
    this._buffer.${columnName}_values[idx] = value;
    return this;`;
  }

  // All other types: set value in TypedArray and update null bitmap
  return `
    const idx = this._writeIndex;
    this._buffer.${columnName}_nulls[idx >>> 3] |= (1 << (idx & 7)); // Set not-null
    this._buffer.${columnName}_values[idx] = value;
    return this;`;
}

/**
 * Generate ColumnWriter class code as a string
 *
 * Creates a class with:
 * 1. `_buffer` - reference to current AnyColumnBuffer
 * 2. `_writeIndex` - current write position
 * 3. `nextRow()` - advance to next row with overflow handling
 * 4. `_getNextBuffer()` - get/create next buffer (override for custom behavior)
 * 5. Fluent setter methods for each schema column
 */
export function generateColumnWriterClass(
  schema: ColumnSchema,
  className = 'GeneratedColumnWriter',
  extension?: ColumnWriterExtension,
): string {
  const plan = buildColumnAccessorPlan(schema, extension?.preallocatedColumns);

  // Generate setter methods for each schema field
  const setterMethods: string[] = [];

  for (const column of plan.columns) {
    const setterBody = getSetterBody(column);
    setterMethods.push(`    ${column.name}(value) {${setterBody}
    }`);
  }

  // Build constructor signature with optional extension params
  const constructorSignature = extension?.constructorParams ? `buffer, ${extension.constructorParams}` : 'buffer';

  // Build constructor body
  // Generated structure: assigns _buffer and _writeIndex, then enum lookup Maps, then extension constructor code
  const constructorBody: string[] = [];
  constructorBody.push('      this._buffer = buffer;');
  constructorBody.push('      this._writeIndex = -1;');

  // Generate O(1) enum lookup Maps from buffer's enumValues arrays.
  // Guard with existence check: some buffer implementations (e.g., WasmSpanBuffer)
  // may not have enumValues, and the ColumnWriter setter may be overridden.
  for (const column of plan.columns) {
    if (column.storage.schemaType === 'enum') {
      constructorBody.push(
        `      this._${column.name}_enumLookup = buffer.${column.name}_enumValues ? new Map(buffer.${column.name}_enumValues.map((v, i) => [v, i])) : undefined;`,
      );
    }
  }

  // Extension constructor code runs after _buffer/_writeIndex assignment
  if (extension?.constructorCode) {
    constructorBody.push('');
    const extensionLines = extension.constructorCode
      .trim()
      .split('\n')
      .map((line) => `      ${line.trim()}`);
    constructorBody.push(...extensionLines);
  }

  // Build extension methods (additional methods injected by the caller)
  const extensionMethods = extension?.methods
    ? `
${extension.methods
  .trim()
  .split('\n')
  .map((line) => `    ${line}`)
  .join('\n')}`
    : '';

  // Build classPreamble (helper functions, constants, etc. before class definition)
  const classPreambleCode = extension?.classPreamble
    ? `
${extension.classPreamble}
`
    : '';

  // Build constructorPreamble (code at the top of the constructor body)
  const constructorPreambleCode = extension?.constructorPreamble
    ? extension.constructorPreamble
        .trim()
        .split('\n')
        .map((line) => `      ${line.trim()}`)
        .join('\n')
    : '';

  // Generate the complete class code
  // Generated class structure:
  // - constructor: assigns _buffer, _writeIndex (-1), then extension code
  // - nextRow(): advances write position, handles overflow via _getNextBuffer()
  // - _getNextBuffer(): returns next buffer in chain (override for custom behavior)
  // - Schema column setters: one method per schema field
  // - Extension methods (if any)
  const classCode = `
  'use strict';
${classPreambleCode}
  class ${className} {
    constructor(${constructorSignature}) {
${constructorPreambleCode ? `${constructorPreambleCode}\n` : ''}${constructorBody.join('\n')}
    }

    nextRow() {
      if (this._writeIndex >= this._buffer._capacity - 1) {
        this._buffer = this._getNextBuffer();
        this._writeIndex = -1;
      }
      this._writeIndex++;
      return this;
    }

    _getNextBuffer() {
      if (!this._buffer._overflow) {
        throw new Error('Buffer overflow: no next buffer available. Override _getNextBuffer() to handle this.');
      }
      return this._buffer._overflow;
    }

${setterMethods.join('\n\n')}
${extensionMethods}
  }

  return ${className};
`;

  return classCode;
}

/**
 * Cache for generated ColumnWriter classes.
 * Key: JSON-serialized schema + extension (stable across identical configurations)
 * Value: Generated class constructor
 */
const writerClassCache = new Map<string, new (buffer: AnyColumnBuffer, ...args: unknown[]) => ColumnWriter>();

type ColumnWriterConstructor = new (buffer: AnyColumnBuffer, ...ctorArgs: unknown[]) => ColumnWriter;

type ColumnWriterFactory = (...factoryArgs: unknown[]) => ColumnWriterConstructor;

function isColumnWriterFactory(value: unknown): value is ColumnWriterFactory {
  return typeof value === 'function';
}

function isColumnWriterConstructor(value: unknown): value is ColumnWriterConstructor {
  return typeof value === 'function';
}

function compileColumnWriterFactory(...args: string[]): ColumnWriterFactory;
function compileColumnWriterFactory(...args: string[]): unknown {
  // oxlint-disable-next-line react-doctor/no-eval -- JIT codegen compiles static column writer factory
  return new Function(...args);
}

/**
 * Create a stable cache key from schema and extension options.
 */
function createCacheKey(schema: ColumnSchema, extension?: ColumnWriterExtension): string {
  if (!extension) {
    return JSON.stringify(schema.fields);
  }
  // Exclude dependencies from cache key - they should be stable singletons
  const { dependencies: _, ...extensionWithoutDeps } = extension;
  return JSON.stringify({ schema, extension: extensionWithoutDeps });
}

/**
 * Create or retrieve a cached ColumnWriter class for the given schema and extension
 *
 * This is the cold-path function called at module initialization time.
 * The generated class is cached per schema+extension to avoid regenerating for every writer.
 *
 * @param schema - The tag attribute schema defining columns
 * @param extension - Optional extension for injecting constructor code, methods, etc.
 * @returns The generated class constructor with typed setter methods
 */
export function getColumnWriterClass<T extends ColumnSchema>(
  schema: T,
  extension?: ColumnWriterExtension,
): new (buffer: AnyColumnBuffer, ...args: unknown[]) => ColumnWriter<T>;
export function getColumnWriterClass<
  T extends ColumnSchema,
  TExtension extends object,
  TBuffer extends AnyColumnBuffer = AnyColumnBuffer,
>(
  schema: T,
  extension?: ColumnWriterExtension,
): new (buffer: TBuffer, ...args: unknown[]) => ColumnWriter<T, TBuffer> & TExtension;
export function getColumnWriterClass<
  T extends ColumnSchema,
  TExtension extends object,
  TBuffer extends AnyColumnBuffer = AnyColumnBuffer,
>(
  schema: T,
  extension?: ColumnWriterExtension,
): new (buffer: TBuffer, ...args: unknown[]) => ColumnWriter<T, TBuffer> & TExtension;
export function getColumnWriterClass(
  schema: ColumnSchema,
  extension?: ColumnWriterExtension,
): new (buffer: AnyColumnBuffer, ...args: unknown[]) => ColumnWriter {
  const mode = activeMaterializerMode();
  const cacheKey = `${mode}:${createCacheKey(schema, extension)}`;

  let WriterClass = writerClassCache.get(cacheKey);

  if (!WriterClass) {
    WriterClass =
      mode === 'compiled' ? compileWriterClass(schema, extension) : materializeWriterClass(schema, extension);
    writerClassCache.set(cacheKey, WriterClass);
  }

  return WriterClass;
}

/** Compiled materializer: render class source and evaluate it with `new Function`. */
function compileWriterClass(schema: ColumnSchema, extension?: ColumnWriterExtension): ColumnWriterConstructor {
  const classCode = generateColumnWriterClass(schema, 'GeneratedColumnWriter', extension).trim();

  const depNames: string[] = [];
  const depValues: unknown[] = [];

  if (extension?.dependencies && Object.keys(extension.dependencies).length > 0) {
    for (const [name, value] of Object.entries(extension.dependencies)) {
      depNames.push(name);
      depValues.push(value);
    }
  }

  // Create function that takes dependencies as parameters and returns the class
  const factory = compileColumnWriterFactory(...depNames, classCode);
  if (!isColumnWriterFactory(factory)) {
    throw new Error('Generated ColumnWriter factory must compile to a callable function.');
  }

  const generatedClass = factory(...depValues);
  if (!isColumnWriterConstructor(generatedClass)) {
    throw new Error('Generated ColumnWriter factory must return a constructor.');
  }

  return generatedClass;
}

/** Closure-composed materializer: no string codegen (used where `new Function` is forbidden). */
function materializeWriterClass(schema: ColumnSchema, extension?: ColumnWriterExtension): ColumnWriterConstructor {
  assertClosureMaterializable(extension, 'ColumnWriter');
  const materialized = materializeColumnWriterClass(buildColumnAccessorPlan(schema, extension?.preallocatedColumns));
  if (!isColumnWriterConstructor(materialized)) {
    throw new Error('Closure-composed ColumnWriter materializer must return a constructor.');
  }
  return materialized;
}

/**
 * Create a ColumnWriter instance for the given schema and buffer
 *
 * @param schema - The tag attribute schema defining columns
 * @param buffer - The AnyColumnBuffer to write to
 * @param extension - Optional extension for injecting constructor code, methods, etc.
 * @param constructorArgs - Additional constructor arguments (passed to extension constructor code)
 * @returns A new ColumnWriter instance with typed setter methods
 */
export function createColumnWriter<T extends ColumnSchema>(
  schema: T,
  buffer: AnyColumnBuffer,
  extension?: ColumnWriterExtension,
  ...constructorArgs: unknown[]
): ColumnWriter<T>;
export function createColumnWriter<
  T extends ColumnSchema,
  TExtension extends object,
  TBuffer extends AnyColumnBuffer = AnyColumnBuffer,
>(
  schema: T,
  buffer: TBuffer,
  extension?: ColumnWriterExtension,
  ...constructorArgs: unknown[]
): ColumnWriter<T, TBuffer> & TExtension;
export function createColumnWriter<
  T extends ColumnSchema,
  TExtension extends object,
  TBuffer extends AnyColumnBuffer = AnyColumnBuffer,
>(
  schema: T,
  buffer: TBuffer,
  extension?: ColumnWriterExtension,
  ...constructorArgs: unknown[]
): ColumnWriter<T, TBuffer> & TExtension;
export function createColumnWriter(
  schema: ColumnSchema,
  buffer: AnyColumnBuffer,
  extension?: ColumnWriterExtension,
  ...constructorArgs: unknown[]
): ColumnWriter {
  const WriterClass = getColumnWriterClass(schema, extension);
  return new WriterClass(buffer, ...constructorArgs);
}
