import { JsBufferStrategy } from '../../JsBufferStrategy.js';
import type { OpContextBinding } from '../../opContext/types.js';
import type { Tracer } from '../../tracer.js';
import { createTraceRoot } from '../../traceRoot.universal.js';
import { CompositeTracer } from '../../tracers/CompositeTracer.js';
import { SQLiteAsyncTracer, SQLiteTracer } from '../../tracers/SQLiteTracer.js';
import { StdioTracer } from '../../tracers/StdioTracer.js';
import { TestTracer } from '../../tracers/TestTracer.js';
import type { TracerFactoryOptions } from './types.js';

function isTruthyEnvFlag(value: unknown): boolean {
  return value === true || value === '1' || value === 'true';
}

function readEnvVar(name: string): string | undefined {
  if (typeof process === 'undefined' || typeof process.env !== 'object' || process.env === null) {
    return undefined;
  }
  return process.env[name];
}

function isVitestHarnessDebugEnabled(): boolean {
  const globalDebug: unknown = Reflect.get(globalThis, '__LMAO_VITEST_DEBUG__');
  if (globalDebug === true) {
    return true;
  }
  const injectedDebug: unknown = Reflect.get(globalThis, '__LMAO_VITEST_DEBUG_ENV__');
  if (injectedDebug === '1' || injectedDebug === 'true') {
    return true;
  }
  const envDebug = readEnvVar('LMAO_VITEST_DEBUG');
  return envDebug === '1' || envDebug === 'true';
}

export function vitestHarnessDebug(message: string, data?: unknown): void {
  if (!isVitestHarnessDebugEnabled()) {
    return;
  }
  if (data === undefined) {
    console.error(`[lmao/vitest-harness] ${message}`);
    return;
  }
  console.error(`[lmao/vitest-harness] ${message}`, data);
}

export function isVerboseTraceEnabled(explicitVerbose: boolean | undefined): boolean {
  if (explicitVerbose !== undefined) {
    return explicitVerbose;
  }
  const globalVerbose: unknown = Reflect.get(globalThis, '__LMAO_TEST_TRACE_VERBOSE__');
  if (isTruthyEnvFlag(globalVerbose)) {
    return true;
  }
  const injectedVerbose: unknown = Reflect.get(globalThis, '__LMAO_TEST_TRACE_VERBOSE_ENV__');
  if (isTruthyEnvFlag(injectedVerbose)) {
    return true;
  }
  const envVerbose = readEnvVar('LMAO_TEST_TRACE_VERBOSE');
  return envVerbose === '1' || envVerbose === 'true';
}

export function createRootTracer<B extends OpContextBinding>({
  binding,
  sqlite,
  verbose,
}: TracerFactoryOptions<B>): Tracer<B> {
  const tracerOptions = {
    bufferStrategy: new JsBufferStrategy<B['logBinding']['logSchema']>(),
    createTraceRoot,
  } as const;

  let sqliteTracer: Tracer<B> | null = null;
  if (sqlite?.createAsyncDatabase) {
    sqliteTracer = new SQLiteAsyncTracer(binding, {
      ...tracerOptions,
      db: sqlite.createAsyncDatabase(sqlite.dbPath),
    });
  } else if (sqlite?.createDatabase) {
    const db = sqlite.createDatabase(sqlite.dbPath);
    sqliteTracer = new SQLiteTracer(binding, {
      ...tracerOptions,
      db,
    });
  }

  if (sqliteTracer) {
    if (verbose) {
      const stdioTracer = new StdioTracer(binding, tracerOptions);
      return new CompositeTracer(binding, {
        ...tracerOptions,
        delegates: [stdioTracer, sqliteTracer],
      });
    }
    return sqliteTracer;
  }

  if (verbose) {
    return new StdioTracer(binding, tracerOptions);
  }

  return new TestTracer(binding, tracerOptions);
}

export async function closeTracer<B extends OpContextBinding>(tracer: Tracer<B>): Promise<void> {
  const close: unknown = Reflect.get(tracer, 'close');
  if (typeof close === 'function') {
    await close.call(tracer);
  }
}
