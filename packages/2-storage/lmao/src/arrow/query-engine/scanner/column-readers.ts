// Batch-bound monomorphic dictionary/UTF-8 column readers, template rendering, and entry-type flags.
// Pre-resolves per-dictionary decoded string tables once per RecordBatch (eliminating per-row Map.get).
// Zero `node:*` imports.

import { encodeHexLower } from '@smoothbricks/aspects';
import {
  type ArrowColumnData,
  getBigIntValue,
  getBoolValue,
  getFixedBinaryValue,
  getNumberValue,
  getUtf8Value,
  isColumnNull,
} from '../../arrow_ipc.js';
import { decodeUtf8Range } from '../../ipc/flatbuffers.js';
import { getValidityBitKernel } from '../../kernels.js';
import { CORE_COLUMNS, END_ENTRY_TYPES, NOTE_ENTRY_TYPES, type QueryNeed } from '../types.js';

const TEMPLATE_TOKEN_RE = /\{\{|\}\}|\{([A-Za-z_][A-Za-z0-9_]*)\}/g;

export const ENTRY_FLAG_START = 1;
export const ENTRY_FLAG_END = 2;
export const ENTRY_FLAG_INFO = 4;
export const ENTRY_FLAG_WARN = 8;
export const ENTRY_FLAG_ERROR = 16;
export const ENTRY_FLAG_NOTE = 32;
export const ENTRY_FLAG_WANT = 64;

export type DictData = NonNullable<ArrowColumnData['dictionary']>;
export type DictStringTable = (string | undefined)[];
export type DictStringCache = Map<DictData, DictStringTable>;

export function ensureDictStringTable(dict: DictData, dictCache: DictStringCache): DictStringTable {
  let table = dictCache.get(dict);
  if (table === undefined) {
    table = Array.from<string | undefined>({ length: dict.length });
    dictCache.set(dict, table);
  }
  return table;
}

export function readDictTableEntry(dict: DictData, table: DictStringTable, idx: number): string | null {
  if (idx < 0 || idx >= dict.length) return null;
  const hit = table[idx];
  if (hit !== undefined) return hit;
  const decoded = decodeUtf8Range(dict.dataBytes, dict.offsets[idx] ?? 0, dict.offsets[idx + 1] ?? 0);
  table[idx] = decoded;
  return decoded;
}

export interface BoundUtf8Reader {
  read(row: number): string | null;
}

export function bindUtf8ColumnReader(col: ArrowColumnData, dictCache: DictStringCache): BoundUtf8Reader {
  const validity = col.validity;
  if (col.field.type.kind === 'dictionary' && col.dictionary !== undefined && col.values !== undefined) {
    const dict = col.dictionary;
    const table = ensureDictStringTable(dict, dictCache);
    const vals = col.values;
    if (vals instanceof Uint32Array) {
      return {
        read(row: number): string | null {
          if (validity !== null && getValidityBitKernel(validity, row | 0) === 0) return null;
          return readDictTableEntry(dict, table, vals[row] >>> 0);
        },
      };
    }
    if (vals instanceof Uint8Array) {
      return {
        read(row: number): string | null {
          if (validity !== null && getValidityBitKernel(validity, row | 0) === 0) return null;
          return readDictTableEntry(dict, table, vals[row] | 0);
        },
      };
    }
    if (vals instanceof Uint16Array) {
      return {
        read(row: number): string | null {
          if (validity !== null && getValidityBitKernel(validity, row | 0) === 0) return null;
          return readDictTableEntry(dict, table, vals[row] | 0);
        },
      };
    }
    if (vals instanceof Int32Array || vals instanceof Int16Array || vals instanceof Int8Array) {
      return {
        read(row: number): string | null {
          if (validity !== null && getValidityBitKernel(validity, row | 0) === 0) return null;
          return readDictTableEntry(dict, table, vals[row] | 0);
        },
      };
    }
  }
  return {
    read(row: number): string | null {
      return getUtf8Value(col, row);
    },
  };
}

export interface BoundAttrColumn {
  readonly name: string;
  readonly col: ArrowColumnData;
  readonly utf8Reader: BoundUtf8Reader | null;
}

export function bindAttrColumn(col: ArrowColumnData, dictCache: DictStringCache): BoundAttrColumn {
  const kind = col.field.type.kind;
  const isStr = kind === 'dictionary' || kind === 'utf8' || kind === 'large_utf8';
  return {
    name: col.field.name,
    col,
    utf8Reader: isStr ? bindUtf8ColumnReader(col, dictCache) : null,
  };
}

export function formatBoundAttrCell(bound: BoundAttrColumn, row: number): string | null {
  if (bound.utf8Reader !== null) {
    return bound.utf8Reader.read(row);
  }
  const col = bound.col;
  if (isColumnNull(col, row)) {
    return null;
  }
  const kind = col.field.type.kind;
  if (kind === 'bool') {
    const b = getBoolValue(col, row);
    return b === null ? null : b ? 'true' : 'false';
  }
  if (kind === 'float32' || kind === 'float64') {
    const n = getNumberValue(col, row);
    if (n === null || Number.isNaN(n)) return null;
    return Number.isInteger(n) ? String(Math.trunc(n)) : String(n);
  }
  if (kind === 'int64' || kind === 'uint64' || kind === 'timestamp') {
    const bi = getBigIntValue(col, row);
    return bi === null ? null : bi.toString();
  }
  if (kind === 'fixed_size_binary') {
    const bytes = getFixedBinaryValue(col, row);
    return bytes === null ? null : encodeHexLower(bytes);
  }
  const n = getNumberValue(col, row);
  return n === null ? null : String(n);
}

export function renderTemplateMessage(
  template: string,
  row: number,
  colMap: ReadonlyMap<string, ArrowColumnData>,
  dictCache: DictStringCache,
): string {
  if (!template.includes('{') && !template.includes('}')) {
    return template;
  }
  return template.replace(TEMPLATE_TOKEN_RE, (whole: string, name?: string): string => {
    if (name === undefined) {
      return whole[0] ?? '';
    }
    if (CORE_COLUMNS.has(name)) {
      return whole;
    }
    const col = colMap.get(name);
    if (col === undefined) {
      return whole;
    }
    const formatted = formatBoundAttrCell(bindAttrColumn(col, dictCache), row);
    return formatted === null ? whole : formatted;
  });
}

export function classifyEntryTypeFlags(entryType: string, need: QueryNeed, wantsInfoAttrs: boolean): number {
  let flags = 0;
  if (entryType === 'span-start') flags |= ENTRY_FLAG_START;
  else if (END_ENTRY_TYPES.has(entryType)) flags |= ENTRY_FLAG_END;
  else if (entryType === 'info') flags |= ENTRY_FLAG_INFO | ENTRY_FLAG_NOTE;
  else if (entryType === 'warn') flags |= ENTRY_FLAG_WARN | ENTRY_FLAG_NOTE;
  else if (entryType === 'error') flags |= ENTRY_FLAG_ERROR | ENTRY_FLAG_NOTE;
  else if (NOTE_ENTRY_TYPES.has(entryType)) flags |= ENTRY_FLAG_NOTE;

  if (
    (flags & (ENTRY_FLAG_START | ENTRY_FLAG_END)) !== 0 ||
    need.notes.has(entryType) ||
    ((flags & ENTRY_FLAG_INFO) !== 0 && wantsInfoAttrs)
  ) {
    flags |= ENTRY_FLAG_WANT;
  }
  return flags;
}

/** Fast charCode validator matching `/^([a-z][a-z0-9_]*)=(.*)$/s` without RegExp engine or array allocation. */
export function findInfoAttrEquals(msg: string): number {
  const eq = msg.indexOf('=');
  if (eq <= 0) return -1;
  const c0 = msg.charCodeAt(0);
  if (c0 < 97 || c0 > 122) return -1;
  for (let i = 1; i < eq; i += 1) {
    const c = msg.charCodeAt(i);
    const ok = (c >= 97 && c <= 122) || (c >= 48 && c <= 57) || c === 95;
    if (!ok) return -1;
  }
  return eq;
}
