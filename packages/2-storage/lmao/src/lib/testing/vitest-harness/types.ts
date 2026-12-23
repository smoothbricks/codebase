import type { describe as _describe, it as _it } from 'vitest';
import type { OpContextBinding } from '../../opContext/types.js';
import type { AsyncSQLiteDatabase, SyncSQLiteDatabase } from '../../sqlite/sqlite-db.js';

export type VitestDescribe = typeof _describe;
export type VitestIt = typeof _it;

// Injection requires only registration functions. T carries the framework's
// concrete overloads through every proxy; never[] permits no untyped calls.
export type VitestModuleShape = Record<'describe' | 'it' | 'test', (...args: never[]) => unknown>;

export type SpanContextStore<Ctx> = {
  run<R>(ctx: Ctx, fn: () => R): R;
  getStore(): Ctx | undefined;
};

export type SQLiteRuntimeConfig = {
  /**
   * The sink's path: `defaultTraceDbPath()` or `traceDbPath(packageRoot)` from `@smoothbricks/lmao/sqlite/node`.
   * The caller resolves it because this module also loads inside workerd, which has no filesystem to find the
   * checkout root in.
   */
  dbPath: string;
} & (
  | {
      /**
       * Node/bun style synchronous SQLite driver (for example better-sqlite3). Workers share one sink, so it must
       * already be WAL when its path appears: `createNodeSQLiteDatabase` from `@smoothbricks/lmao/sqlite/node` does
       * that, and `openWalDatabase` from the same entry does it for any other driver. This module leaves it to the
       * caller because it also loads inside workerd, where its sink is the async driver.
       */
      createDatabase: (path: string) => SyncSQLiteDatabase;
      createAsyncDatabase?: never;
    }
  | {
      /** Async SQLite driver (for example Cloudflare D1 adapter). */
      createAsyncDatabase: (path: string) => AsyncSQLiteDatabase | Promise<AsyncSQLiteDatabase>;
      createDatabase?: never;
    }
);

export type InitTraceTestRunOptions = {
  /**
   * Optional SQLite persistence target.
   *
   * Omit this to run traced tests without DB persistence.
   */
  sqlite?: SQLiteRuntimeConfig;
  /** Optional verbose stdout tracing; defaults to env flag detection. */
  verbose?: boolean;
};

export type TracerFactoryOptions<B extends OpContextBinding> = {
  binding: B;
  sqlite: InitTraceTestRunOptions['sqlite'];
  verbose: boolean;
};

export type ActiveVitestTestTracer = {
  initTraceTestRun(options?: InitTraceTestRunOptions): void;
  useTestSpan(): unknown;
  getTracer(): unknown;
  createVitestMock<T extends VitestModuleShape>(vitestModule: T): T;
  describe: VitestDescribe;
  it: VitestIt;
};
