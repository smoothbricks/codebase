import { cleanupDebug, cleanupDebugActiveHandles } from '../../cleanupDiagnostics.js';
import { S } from '../../schema/builder.js';
import type { SchemaFields } from '../../schema/types.js';
import type { SQLiteWriterConfig } from '../../sqlite/sqlite-writer.js';
import { defaultTraceDbPath } from '../consumer-package.js';

export type BunTestHarnessBuiltins = { describe: ReturnType<typeof S.category> };
export type HarnessSchema<TExt extends SchemaFields> = BunTestHarnessBuiltins & TExt;
export type RunSink = { readonly dbPath: string };

export function buildHarnessSchemaForColumns(
  baseColumnNames: readonly string[],
  extraTestColumns: undefined,
): BunTestHarnessBuiltins;
export function buildHarnessSchemaForColumns<TExt extends SchemaFields>(
  baseColumnNames: readonly string[],
  extraTestColumns: TExt,
): HarnessSchema<TExt>;
export function buildHarnessSchemaForColumns<TExt extends SchemaFields>(
  baseColumnNames: readonly string[],
  extraTestColumns: TExt | undefined,
): BunTestHarnessBuiltins | HarnessSchema<TExt> {
  const extensionBase: BunTestHarnessBuiltins = { describe: S.category() };
  if (extraTestColumns === undefined) return extensionBase;
  const known = new Set(baseColumnNames);
  for (const fieldName of Object.keys(extraTestColumns)) {
    if (known.has(fieldName)) {
      throw new Error(`Test harness schema column '${fieldName}' already exists in the bound log schema`);
    }
  }
  return { ...extensionBase, ...extraTestColumns };
}

export function resolveVerboseTraceFlag(explicitVerbose: boolean | undefined): boolean {
  if (explicitVerbose !== undefined) return explicitVerbose;
  const globalVerbose: unknown = Reflect.get(globalThis, '__LMAO_TEST_TRACE_VERBOSE__');
  if (globalVerbose === true || globalVerbose === '1' || globalVerbose === 'true') return true;
  const envVerbose = process.env.LMAO_TEST_TRACE_VERBOSE;
  return envVerbose === '1' || envVerbose === 'true';
}

export function runSink(sqlite: SQLiteWriterConfig | undefined): RunSink | undefined {
  return sqlite === undefined ? undefined : { dbPath: sqlite.dbPath ?? defaultTraceDbPath() };
}

export interface FlushableTracerHandle {
  readonly constructor: { readonly name: string };
  flush(): Promise<void>;
}

async function closeFlushableTracer(tracer: FlushableTracerHandle): Promise<void> {
  const close: unknown = Reflect.get(tracer, 'close');
  if (typeof close === 'function') {
    cleanupDebug('tracer.close:start', { tracer: tracer.constructor.name });
    await close.call(tracer);
    cleanupDebug('tracer.close:end', { tracer: tracer.constructor.name });
  }
}

export interface ActiveRunHandles {
  readonly tracer: FlushableTracerHandle;
  readonly traceId: string;
  readonly rootTrace: Promise<unknown>;
  readonly resolve: () => void;
}

export async function finishTestRunLifecycle(
  scope: 'instance' | 'global',
  run: ActiveRunHandles,
  sqlite: RunSink | undefined,
): Promise<void> {
  cleanupDebug(`${scope}.afterAll:start`);
  cleanupDebugActiveHandles(`${scope}.afterAll:handles:start`);
  const sink = sqlite ? { path: sqlite.dbPath, traceId: run.traceId } : undefined;
  try {
    cleanupDebug(`${scope}.rootTrace:resolve`);
    run.resolve();
    cleanupDebug(`${scope}.rootTrace:await:start`);
    await run.rootTrace;
    cleanupDebug(`${scope}.rootTrace:await:end`);
    cleanupDebug(`${scope}.tracer.flush:start`, { tracer: run.tracer.constructor.name });
    await run.tracer.flush();
    cleanupDebug(`${scope}.tracer.flush:end`, { tracer: run.tracer.constructor.name });
    if (sink) console.log(`\n[trace] trace_id: ${sink.traceId} -> ${sink.path}`);
  } catch (error) {
    const where = sink ? ` trace_id: ${sink.traceId} -> ${sink.path}` : '';
    console.error(`[lmao/testing] SQLite flush error:${where}`, error);
    throw error;
  } finally {
    await closeFlushableTracer(run.tracer);
    cleanupDebugActiveHandles(`${scope}.afterAll:handles:end`);
    cleanupDebug(`${scope}.afterAll:end`);
  }
}
