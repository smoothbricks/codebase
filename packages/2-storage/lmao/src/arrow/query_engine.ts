// Portable TypeScript `lmao-q` streaming query engine.
//
// Zero external dependencies, zero `node:*` imports.
// Streams Arrow IPC streams and files batch-by-batch using `Need`-pruned column projection,
// dictionary-index bitmask pushdown, and 53-bit integer `(thread_id, span_id)` span pairing
// across all 11 core `lmao-q` verbs:
//   top, attr, notes, recent, last, open, errors, traces, trace, startup, orphans.

export {
  type AttrGroupRow,
  CORE_COLUMNS,
  END_ENTRY_TYPES,
  type ErrorSpanRow,
  FAILED_ENTRY_TYPES,
  type FoldedNoteRow,
  JUDGED_COLUMNS,
  type LastSpanTraceRow,
  type NamedNoteRow,
  NOTE_ENTRY_TYPES,
  type NotesQueryResult,
  type NumericColumnSummary,
  type OpenSpanSummaryRow,
  type OrphanRecord,
  type OrphansResult,
  type PairedSpan,
  type QueryError,
  type QueryErrorCode,
  type QueryNeed,
  type QueryResult,
  type RecentSpanRow,
  readColumnsForNeed,
  type StartupBesideRoot,
  type StartupResult,
  type StartupStep,
  type TopSpanRow,
  type TraceSummaryRow,
  type TraceTreeNode,
  type TraceTreeResult,
} from './query-engine/types.js';
export {
  queryAttr,
  queryErrors,
  queryLast,
  queryNotes,
  queryOpen,
  queryRecent,
  queryTop,
  queryTraces,
} from './query-engine/verbs-summary.js';
export {
  fmtDurMs,
  fmtTimestampIso,
  fmtTimestampTime,
  formatStartupReport,
  formatTopReport,
  formatTraceReport,
  parseSinceArg,
  queryOrphans,
  queryStartup,
  queryTrace,
  summarizeNumericValues,
} from './query-engine/verbs-topology.js';
