import type { Acyclic, CheckFree, NoThrow } from '@smoothbricks/aspects';
import type { ArrowIpcError } from '../arrow_ipc.js';

// ── Core Column Sets & Constants (aligned with lmao-q) ───────────────────────

export const CORE_COLUMNS: ReadonlySet<string> = new Set([
  'timestamp',
  'trace_id',
  'thread_id',
  'span_id',
  'parent_thread_id',
  'parent_span_id',
  'entry_type',
  'package_name',
  'package_file',
  'git_sha',
  'message',
  'line',
]);

export const JUDGED_COLUMNS: ReadonlySet<string> = new Set([
  'timestamp',
  'trace_id',
  'thread_id',
  'span_id',
  'entry_type',
  'message',
]);

export const END_ENTRY_TYPES: ReadonlySet<string> = new Set(['span-ok', 'span-err', 'span-exception']);
export const FAILED_ENTRY_TYPES: ReadonlySet<string> = new Set(['span-err', 'span-exception']);
export const NOTE_ENTRY_TYPES: ReadonlySet<string> = new Set(['info', 'warn', 'error']);

// ── Typed Query Result & Errors ──────────────────────────────────────────────

export type QueryErrorCode =
  | 'IPC_ERROR'
  | 'MISSING_CORE_COLUMN'
  | 'SHARED_SPAN_KEY'
  | 'TRACE_NOT_FOUND'
  | 'AMBIGUOUS_SIGNAL'
  | 'NO_BOOT_ROOT'
  | 'BOOT_NOT_FINISHED'
  | 'INVALID_TIMESTAMP_ORDER'
  | 'INVALID_REGEX'
  | 'INVALID_SINCE';

export interface QueryError extends Acyclic {
  readonly code: QueryErrorCode;
  readonly message: string;
  readonly ipcError?: ArrowIpcError;
}

type QueryResultOk<T> = Acyclic<{ readonly ok: true; readonly value: T }>;
type QueryResultErr = Acyclic<{ readonly ok: false; readonly error: QueryError }>;
export type QueryResult<T> = QueryResultOk<T> | QueryResultErr;

/** @checkfree */
export function qOk<T>(value: T): NoThrow<CheckFree<QueryResult<T>>> {
  return { ok: true, value };
}

/** @checkfree */
export function qErr<T>(code: QueryErrorCode, message: string, ipcError?: ArrowIpcError): CheckFree<QueryResult<T>> {
  return { ok: false, error: ipcError !== undefined ? { code, message, ipcError } : { code, message } };
}

// ── Need Projection Model ────────────────────────────────────────────────────

export interface QueryNeed {
  /** Extra core columns beyond JUDGED (`parent_thread_id`, `parent_span_id`, `package_name`, etc.). */
  readonly extraCore: ReadonlySet<string>;
  /** Only keep rows of these traces (`null` = all traces). */
  readonly traces: ReadonlySet<string> | null;
  /** Only keep spans with these names (`null` = all names). */
  readonly names: ReadonlySet<string> | null;
  /** Attribute columns to read (`null` = all attributes; empty set = none). */
  readonly attributes: ReadonlySet<string> | null;
  /** Note row types to collect (`info`, `warn`, `error`). */
  readonly notes: ReadonlySet<string>;
  /** Regex pattern for `notes` verb (`null` = normal span query). */
  readonly saidRegex: RegExp | null;
  readonly includeOpen: boolean;
  readonly includeClosed: boolean;
}

/**
 * Compute the Arrow column projection set for `need`, or `undefined` when all columns
 * must be decoded (when reading all attributes or when rendering warn/error templates).
 */
/** @checkfree */
export function readColumnsForNeed(need: QueryNeed): CheckFree<ReadonlySet<string> | undefined> {
  if (need.attributes === null) {
    return undefined;
  }
  if (need.saidRegex === null && (need.notes.has('warn') || need.notes.has('error'))) {
    return undefined;
  }
  const cols = new Set<string>(JUDGED_COLUMNS);
  for (const c of need.extraCore) {
    cols.add(c);
  }
  for (const a of need.attributes) {
    cols.add(a);
  }
  return cols;
}

// ── Paired Span & Verb Result Types ──────────────────────────────────────────

export interface PairedSpan {
  readonly key: string;
  readonly threadId: bigint;
  readonly spanId: number;
  readonly parentThreadId: bigint | null;
  readonly parentSpanId: number | null;
  readonly traceId: string;
  readonly packageName: string | null;
  readonly name: string;
  readonly startNs: bigint;
  readonly endNs: bigint | null;
  readonly outcome: string | null;
  readonly durMs: number | null;
  readonly cause: string | null;
  readonly warning: string | null;
  readonly info: readonly string[];
  readonly attrs: Readonly<Record<string, readonly string[]>>;
  readonly logOrdinal: number;
}

export interface NamedNoteRow {
  readonly timestampNs: bigint;
  readonly entryType: string;
  readonly spanName: string;
  readonly message: string;
  readonly logOrdinal: number;
}

export interface TopSpanRow {
  readonly name: string;
  readonly count: number;
  readonly totalMs: number;
  readonly exclusiveMs: number;
  readonly p50Ms: number | null;
  readonly p99Ms: number | null;
  readonly maxMs: number | null;
  readonly cpuMs: number;
  readonly cpuP50Ms: number | null;
  readonly failed: number;
  readonly open: number;
}

export interface AttrGroupRow {
  readonly name: string;
  readonly value: string;
  readonly count: number;
  readonly totalMs: number;
  readonly firstNs: bigint;
  readonly lastNs: bigint;
}

export interface FoldedNoteRow {
  readonly spanName: string;
  readonly entryType: string;
  readonly foldedNote: string;
  readonly count: number;
  readonly firstNs: bigint;
  readonly lastNs: bigint;
}

export interface NotesQueryResult {
  readonly raw: boolean;
  readonly rawRows: readonly NamedNoteRow[];
  readonly foldedRows: readonly FoldedNoteRow[];
}

export interface RecentSpanRow {
  readonly startNs: bigint;
  readonly durMs: number | null;
  readonly outcome: string | null;
  readonly name: string;
  readonly warning: string;
  readonly traceId: string;
}

export interface LastSpanTraceRow {
  readonly lastStartNs: bigint;
  readonly count: number;
  readonly traceId: string;
}

export interface OpenSpanSummaryRow {
  readonly threadId: bigint;
  readonly spanId: number;
  readonly startNs: bigint;
  readonly name: string;
  readonly traceId: string;
}

export interface ErrorSpanRow {
  readonly startNs: bigint;
  readonly durMs: number | null;
  readonly outcome: string;
  readonly name: string;
  readonly target: string;
  readonly ref: string;
  readonly cause: string;
  readonly traceId: string;
}

export interface TraceSummaryRow {
  readonly traceId: string;
  readonly firstNs: bigint;
  readonly lastNs: bigint | null;
  readonly wallMs: number | null;
  readonly spans: number;
  readonly failed: number;
  readonly open: number;
  readonly root: string;
}

export interface TraceTreeNode {
  readonly span: PairedSpan;
  readonly depth: number;
}

export interface TraceTreeResult {
  readonly resolvedTraceId: string;
  readonly nodes: readonly TraceTreeNode[];
}

export interface StartupStep {
  readonly name: string;
  readonly level: number;
  readonly startOffsetMs: number;
  readonly durMs: number | null;
  readonly onPathMs: number;
  readonly selfMs: number;
  readonly leaf: boolean;
}

export interface StartupBesideRoot {
  readonly when: 'beside' | 'after-ready';
  readonly startOffsetMs: number;
  readonly durMs: number | null;
  readonly name: string;
}

export interface StartupResult {
  readonly traceId: string;
  readonly readyMs: number;
  readonly steps: readonly StartupStep[];
  readonly untracedMs: number;
  readonly untracedPct: number;
  readonly besideRoots: readonly StartupBesideRoot[];
}

export interface OrphanRecord {
  readonly span: PairedSpan;
  readonly traceMates: number;
  readonly candidateParent: PairedSpan | null;
}

export interface OrphansResult {
  readonly windowLabel: string;
  readonly orphans: readonly OrphanRecord[];
  readonly entryPoints: readonly PairedSpan[];
}

export interface NumericColumnSummary {
  readonly count: number;
  readonly sum: number;
  readonly min: number | null;
  readonly max: number | null;
  readonly p50: number | null;
  readonly p99: number | null;
  readonly popcountTotal: number;
  readonly rankBelowTarget: number | null;
  readonly seekAtOrAboveTarget: number | null;
}
