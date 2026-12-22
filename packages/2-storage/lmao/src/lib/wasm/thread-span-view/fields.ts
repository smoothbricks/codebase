/**
 * Per-schema attribute field descriptors and kind-specialized prototype
 * attribute writers and indexed value lanes for {@link ThreadSpanView}.
 *
 * Specializing writers and value lanes by `field.kind` at schema-layout
 * construction time eliminates per-attribute runtime `switch (field.kind)`
 * dispatch, avoids closure allocation on `<attr>_values` cache hits, and
 * bridges `SpanLogger`'s bit-packed boolean lane writes directly into
 * `ThreadSpanCells`.
 */

import { NO_ROW, type ThreadAttributeKind } from '../threadSpanBuffer.js';
import {
  laneProxy,
  NULL_SINK_DESCRIPTOR,
  parseNonNegIndex,
  type ThreadLaneScalar,
  type ThreadSpanCells,
  type ThreadSpanViewBinding,
} from './cells.js';

export const KIND_NUMBER = 1 as const;
export const KIND_UINT64 = 2 as const;
export const KIND_BOOLEAN = 3 as const;
export const KIND_TEXT = 4 as const;

export const LANE_SCHEMA_BASE = 0;

export type SchemaLaneValue = ThreadLaneScalar[] | Uint8Array;

/** One schema attribute as the thread lane writes it. */
export interface ThreadAttributeField {
  readonly name: string;
  /** Position among the schema's attributes: which field's cells hold it. */
  readonly index: number;
  /** The store's column ordinal (`SYSTEM_COLUMN_COUNT + index`). */
  readonly ordinal: number;
  readonly kind: ThreadAttributeKind;
  /** Enum variant → index; empty for every other kind. */
  readonly variants: ReadonlyMap<string, number>;
}

/** Structural interface implemented by {@link ThreadSpanView} for specialized prototype writers. */
export interface ThreadAttributeWriterHost {
  readonly cells: ThreadSpanCells<ThreadSpanViewBinding>;
  readonly binding: ThreadSpanViewBinding;
  readonly _writeIndex: number;
  writable(): boolean;
  _resolvedPhysicalRow(index: number): number;
  physicalRow(index: number): number;
  _getSchemaLane(slot: number): SchemaLaneValue | undefined;
  _setSchemaLane(slot: number, lane: SchemaLaneValue): SchemaLaneValue;
}

export function createSpecializedAttributeWriter(
  field: ThreadAttributeField,
): (this: ThreadAttributeWriterHost, pos: number, val: ThreadLaneScalar) => ThreadAttributeWriterHost {
  const fieldIndex = field.index;
  const fieldName = field.name;

  if (field.kind === KIND_NUMBER) {
    return function numberAttributeWriter(
      this: ThreadAttributeWriterHost,
      pos: number,
      val: ThreadLaneScalar,
    ): ThreadAttributeWriterHost {
      if (typeof val === 'number') {
        if (!this.writable()) return this;
        const row = this._resolvedPhysicalRow(pos);
        if (row !== NO_ROW) this.cells.storeNumber(fieldIndex, row, val);
        return this;
      }
      if (val === null || val === undefined) return this;
      if (!this.writable() || this._resolvedPhysicalRow(pos) === NO_ROW) return this;
      throw new TypeError(`${fieldName} expects number`);
    };
  }

  if (field.kind === KIND_UINT64) {
    return function uint64AttributeWriter(
      this: ThreadAttributeWriterHost,
      pos: number,
      val: ThreadLaneScalar,
    ): ThreadAttributeWriterHost {
      if (typeof val === 'bigint') {
        if (!this.writable()) return this;
        const row = this._resolvedPhysicalRow(pos);
        if (row !== NO_ROW) this.cells.storeUint64(fieldIndex, row, val);
        return this;
      }
      if (val === null || val === undefined) return this;
      if (!this.writable() || this._resolvedPhysicalRow(pos) === NO_ROW) return this;
      throw new TypeError(`${fieldName} expects bigint`);
    };
  }

  if (field.kind === KIND_BOOLEAN) {
    return function booleanAttributeWriter(
      this: ThreadAttributeWriterHost,
      pos: number,
      val: ThreadLaneScalar,
    ): ThreadAttributeWriterHost {
      if (typeof val === 'boolean') {
        if (!this.writable()) return this;
        const row = this._resolvedPhysicalRow(pos);
        if (row !== NO_ROW) this.cells.storeUint32(fieldIndex, row, val ? 1 : 0);
        return this;
      }
      if (val === null || val === undefined) return this;
      if (!this.writable() || this._resolvedPhysicalRow(pos) === NO_ROW) return this;
      throw new TypeError(`${fieldName} expects boolean`);
    };
  }

  if (field.kind === KIND_TEXT) {
    return function textAttributeWriter(
      this: ThreadAttributeWriterHost,
      pos: number,
      val: ThreadLaneScalar,
    ): ThreadAttributeWriterHost {
      if (typeof val === 'string') {
        if (!this.writable()) return this;
        const row = this._resolvedPhysicalRow(pos);
        if (row === NO_ROW) return this;
        const ordinal = this.binding.intern(val);
        if (ordinal === 0) throw new Error(`thread span buffer refused to intern a value of ${fieldName}`);
        this.cells.storeUint32(fieldIndex, row, ordinal);
        return this;
      }
      if (val === null || val === undefined) return this;
      if (!this.writable() || this._resolvedPhysicalRow(pos) === NO_ROW) return this;
      throw new TypeError(`${fieldName} expects string`);
    };
  }

  const variants = field.variants;
  const variantCount = variants.size;
  return function enumAttributeWriter(
    this: ThreadAttributeWriterHost,
    pos: number,
    val: ThreadLaneScalar,
  ): ThreadAttributeWriterHost {
    if (val === null || val === undefined) return this;
    if (!this.writable()) return this;
    const row = this._resolvedPhysicalRow(pos);
    if (row === NO_ROW) return this;
    const index = typeof val === 'number' ? val : variants.get(String(val));
    if (index === undefined || !Number.isInteger(index) || index < 0 || index >= variantCount) {
      throw new TypeError(`${fieldName} has no variant ${String(val)}`);
    }
    this.cells.storeUint32(fieldIndex, row, index);
    return this;
  };
}

function createBooleanBitLane(host: ThreadAttributeWriterHost, field: ThreadAttributeField): Uint8Array {
  const fieldIndex = field.index;
  const fieldName = field.name;
  const backing: number[] = [];
  let highWater = 0;
  return new Proxy(new Uint8Array(0), {
    get(obj, prop, receiver) {
      if (prop === 'length') return highWater;
      if (typeof prop === 'string') {
        const idx = parseNonNegIndex(prop);
        if (idx >= 0) return backing[idx] ?? 0;
      }
      return Reflect.get(obj, prop, receiver);
    },
    set(obj, prop, value: ThreadLaneScalar) {
      if (typeof prop === 'string') {
        const index = parseNonNegIndex(prop);
        if (index >= 0) {
          if (typeof value === 'boolean') {
            const row = host.physicalRow(index);
            if (row !== NO_ROW) host.cells.storeUint32(fieldIndex, row, value ? 1 : 0);
          } else if (typeof value === 'number') {
            const prev = backing[index] ?? 0;
            const next = value & 0xff;
            backing[index] = next;
            const diff = prev ^ next;
            if (diff !== 0) {
              for (let bit = 0; bit < 8; bit++) {
                if ((diff & (1 << bit)) !== 0) {
                  const r = host.physicalRow((index << 3) | bit);
                  if (r !== NO_ROW) host.cells.storeUint32(fieldIndex, r, (next >>> bit) & 1);
                }
              }
            } else {
              const activeRow =
                host._writeIndex <= 2
                  ? index === 0
                    ? 0
                    : -1
                  : (host._writeIndex - 1) >>> 3 === index
                    ? host._writeIndex - 1
                    : index === 0
                      ? 0
                      : -1;
              if (activeRow >= 0) {
                const r = host.physicalRow(activeRow);
                if (r !== NO_ROW) host.cells.storeUint32(fieldIndex, r, (next >>> (activeRow & 7)) & 1);
              }
            }
          } else if (value !== null && value !== undefined) {
            throw new TypeError(`${fieldName} expects boolean`);
          }
          if (index >= highWater) highWater = index + 1;
          return true;
        }
        if (prop === 'length') {
          highWater = Number(value);
          backing.length = highWater;
          return true;
        }
      }
      Reflect.set(obj, prop, value);
      return true;
    },
  });
}

function createSpecializedAttributeLane(host: ThreadAttributeWriterHost, field: ThreadAttributeField): SchemaLaneValue {
  const fieldIndex = field.index;
  const fieldName = field.name;

  if (field.kind === KIND_NUMBER) {
    return laneProxy<ThreadLaneScalar[]>([], (rowIndex, value) => {
      if (typeof value === 'number') {
        const row = host.physicalRow(rowIndex);
        if (row !== NO_ROW) host.cells.storeNumber(fieldIndex, row, value);
        return;
      }
      if (value === null || value === undefined) return;
      if (host.physicalRow(rowIndex) === NO_ROW) return;
      throw new TypeError(`${fieldName} expects number`);
    });
  }

  if (field.kind === KIND_UINT64) {
    return laneProxy<ThreadLaneScalar[]>([], (rowIndex, value) => {
      if (typeof value === 'bigint') {
        const row = host.physicalRow(rowIndex);
        if (row !== NO_ROW) host.cells.storeUint64(fieldIndex, row, value);
        return;
      }
      if (value === null || value === undefined) return;
      if (host.physicalRow(rowIndex) === NO_ROW) return;
      throw new TypeError(`${fieldName} expects bigint`);
    });
  }

  if (field.kind === KIND_BOOLEAN) {
    return createBooleanBitLane(host, field);
  }

  if (field.kind === KIND_TEXT) {
    return laneProxy<ThreadLaneScalar[]>([], (rowIndex, value) => {
      if (typeof value === 'string') {
        const row = host.physicalRow(rowIndex);
        if (row === NO_ROW) return;
        const ordinal = host.binding.intern(value);
        if (ordinal === 0) throw new Error(`thread span buffer refused to intern a value of ${fieldName}`);
        host.cells.storeUint32(fieldIndex, row, ordinal);
        return;
      }
      if (value === null || value === undefined) return;
      if (host.physicalRow(rowIndex) === NO_ROW) return;
      throw new TypeError(`${fieldName} expects string`);
    });
  }

  const variants = field.variants;
  const variantCount = variants.size;
  return laneProxy<ThreadLaneScalar[]>([], (rowIndex, value) => {
    if (value === null || value === undefined) return;
    const row = host.physicalRow(rowIndex);
    if (row === NO_ROW) return;
    const index = typeof value === 'number' ? valToIndex(value) : variants.get(String(value));
    if (index === undefined || !Number.isInteger(index) || index < 0 || index >= variantCount) {
      throw new TypeError(`${fieldName} has no variant ${String(value)}`);
    }
    host.cells.storeUint32(fieldIndex, row, index);
  });
}

function valToIndex(v: number): number {
  return v;
}

export function installSchemaPrototypeProperties(
  proto: object,
  fields: ReadonlyMap<string, ThreadAttributeField>,
): void {
  const descriptors: PropertyDescriptorMap = {};
  for (const field of fields.values()) {
    const valuesSlot = LANE_SCHEMA_BASE + field.index;
    descriptors[field.name] = {
      value: createSpecializedAttributeWriter(field),
      writable: true,
      configurable: true,
      enumerable: false,
    };
    descriptors[`${field.name}_values`] = {
      get: function attributeLane(this: ThreadAttributeWriterHost): SchemaLaneValue {
        const existing = this._getSchemaLane(valuesSlot);
        if (existing !== undefined) return existing;
        return this._setSchemaLane(valuesSlot, createSpecializedAttributeLane(this, field));
      },
      configurable: true,
      enumerable: false,
    };
    descriptors[`${field.name}_nulls`] = NULL_SINK_DESCRIPTOR;
  }
  Object.defineProperties(proto, descriptors);
}
