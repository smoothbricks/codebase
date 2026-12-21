// Portable TypeScript flat typed span arena barrel (`src/arrow/arena/*`).
// Zero `node:*` imports.

export { SpanArena } from './arena/span-arena.js';
export { Utf8StringSlab } from './arena/string-slab.js';
export {
  type ArenaAttrColumn,
  type ArenaAttrKind,
  type ArenaAttrSpec,
  type ArenaBatchSlice,
  type ArenaError,
  type ArenaResult,
  ENTRY_TYPE_NAMES,
  entryCodeToKind,
  entryKindToCode,
  generateArenaThreadId,
  type OpenSpanRecord,
  type SpanArenaOptions,
  type SpanEntryKind,
} from './arena/types.js';
