/// <reference types="bun" />

/**
 * bun:test integration facade for LMAO trace-testing (`./bun-harness/*`).
 */

import { Database } from 'bun:sqlite';
import * as bunTest from 'bun:test';
import { afterAll as _afterAll, type describe as _describe, type it as _it, mock } from 'bun:test';
import { AsyncLocalStorage } from 'node:async_hooks';
import { defineOpContext } from '../defineOpContext.js';
import { JsBufferStrategy } from '../JsBufferStrategy.js';
import type { SpanContext } from '../opContext/spanContextTypes.js';
import type { DepsConfig, FeatureFlagSchema, OpContext, OpContextBinding, OpContextOf } from '../opContext/types.js';
import { extendSchema } from '../schema/extend.js';
import { LogSchema } from '../schema/LogSchema.js';
import type { SchemaFields } from '../schema/types.js';
import { isSpanContext } from '../spanContext.js';
import { openWalDatabase } from '../sqlite/sqlite-wal.js';
import type { SQLiteWriterConfig } from '../sqlite/sqlite-writer.js';
import type { Tracer } from '../tracer.js';
import { createTraceRoot } from '../traceRoot.universal.js';
import { CompositeTracer } from '../tracers/CompositeTracer.js';
import { SQLiteTracer } from '../tracers/SQLiteTracer.js';
import { StdioTracer } from '../tracers/StdioTracer.js';
import { TestTracer as InMemoryTestTracer } from '../tracers/TestTracer.js';
import { type AutoSetupTarget, discoverAutoSetupTarget } from './bun-harness/auto-discovery.js';
import { formatTestName, traceTests, trackDescribes } from './bun-harness/callbacks.js';
import { wrapBunRegistration } from './bun-harness/registration.js';
import {
  buildHarnessSchemaForColumns,
  type BunTestHarnessBuiltins,
  finishTestRunLifecycle,
  type HarnessSchema,
  resolveVerboseTraceFlag,
  type RunSink,
  runSink,
} from './bun-harness/sink-and-env.js';
import { traceDbPath } from './consumer-package.js';

export { TRACE_DB_DIRECTORY, TRACE_DB_FILENAME } from '../sqlite/trace-db-path.js';
export type { AutoSetupTarget };
export { defaultTraceDbPath, traceDbPath } from './consumer-package.js';

type HarnessSpanContext<B extends OpContextBinding> = SpanContext<OpContextOf<B>>;
type BunDescribe = typeof _describe;
type BunIt = typeof _it;

export interface BunTestModuleShape {
  describe: BunDescribe;
  it: BunIt;
  test: BunIt;
  [key: string]: unknown;
}

const defaultAutoSetupOpContext = defineOpContext({ logSchema: new LogSchema({}) });

type ExtendBindingLogSchema<B extends OpContextBinding, TExt extends SchemaFields> =
  B extends OpContextBinding<infer T, infer FF, infer Deps, infer UserCtx>
    ? OpContextBinding<T extends LogSchema<infer Fields> ? LogSchema<Fields & TExt> : never, FF, Deps, UserCtx>
    : never;

export type BunTestSetupOptions<TExt extends SchemaFields = Record<never, never>> = {
  sqlite?: SQLiteWriterConfig;
  verbose?: boolean;
  extraTestColumns?: TExt;
};

/** @establish Verifies a candidate test-suite-tracer module export carries an OpContextBinding logBinding. */
function isOpContextBindingLike(value: unknown): value is OpContextBinding {
  const obj = Object(value);
  if (obj !== value) return false;
  const lb: unknown = Reflect.get(obj, 'logBinding');
  return Object(lb) === lb;
}

/** @establish Verifies that a SpanContext matches `binding.logBinding.logSchema`. */
function isSpanContextForBinding<B extends OpContextBinding>(
  value: unknown,
  binding: B,
): value is SpanContext<OpContextOf<B>> {
  return isSpanContext<OpContextOf<B>>(value) && Reflect.get(value, '_schema') === binding.logBinding.logSchema;
}

/** @establish Verifies that an active suite tracer exposes `trace` and `flush`. */
function isTracerInstance(value: unknown): value is Tracer<OpContextBinding> {
  const obj = Object(value);
  return (
    obj === value && typeof Reflect.get(obj, 'trace') === 'function' && typeof Reflect.get(obj, 'flush') === 'function'
  );
}

type TracerFactoryOptions<B extends OpContextBinding> = {
  binding: B;
  sqlite: RunSink | undefined;
  verbose: boolean;
};

function createRootTracer<B extends OpContextBinding>({
  binding,
  sqlite,
  verbose,
}: TracerFactoryOptions<B>): Tracer<B> {
  const tracerOptions = {
    bufferStrategy: new JsBufferStrategy<B['logBinding']['logSchema']>(),
    createTraceRoot,
  } as const;

  if (sqlite) {
    const db = openWalDatabase(sqlite.dbPath, (path) => new Database(path));
    const sqliteTracer = new SQLiteTracer(binding, { ...tracerOptions, db, liveChildRows: true });
    if (verbose) {
      const stdioTracer = new StdioTracer(binding, { ...tracerOptions });
      return new CompositeTracer(binding, { ...tracerOptions, delegates: [stdioTracer, sqliteTracer] });
    }
    return sqliteTracer;
  }
  if (verbose) return new StdioTracer(binding, { ...tracerOptions });
  return new InMemoryTestTracer(binding, { ...tracerOptions });
}

interface ActiveTestRun<B extends OpContextBinding> {
  readonly tracer: Tracer<B>;
  readonly rootCtx: HarnessSpanContext<B>;
  readonly rootTrace: Promise<unknown>;
  readonly resolve: () => void;
}

function startTestRun<B extends OpContextBinding>(options: TracerFactoryOptions<B>): ActiveTestRun<B> {
  const tracer = createRootTracer(options);
  const state: { rootCtx: HarnessSpanContext<B> | null; resolve: (() => void) | null } = {
    rootCtx: null,
    resolve: null,
  };
  const rootTrace = tracer.trace('test-run', (ctx) => {
    state.rootCtx = ctx;
    return new Promise<void>((resolve) => {
      state.resolve = resolve;
    });
  });
  if (state.rootCtx === null || state.resolve === null) {
    throw new Error('Test harness tracer did not open its test-run root span');
  }
  return { tracer, rootCtx: state.rootCtx, rootTrace, resolve: state.resolve };
}

async function endTestRun<B extends OpContextBinding>(
  scope: 'instance' | 'global',
  run: ActiveTestRun<B>,
  sqlite: RunSink | undefined,
): Promise<void> {
  await finishTestRunLifecycle(
    scope,
    { tracer: run.tracer, traceId: run.rootCtx.buffer.trace_id, rootTrace: run.rootTrace, resolve: run.resolve },
    sqlite,
  );
}

export interface BunTestTracerInstance<B extends OpContextBinding> {
  setup(): void;
  useTestSpan(): HarnessSpanContext<B>;
  currentTestName(): string | undefined;
  getTracer(): Tracer<B>;
  createBunTestMock<TModule extends BunTestModuleShape>(bunTestModule: TModule): TModule;
}

export interface BunTestSuiteTracer<B extends OpContextBinding> {
  useTestTracer: BunTestTracerInstance<B>;
  useTestSpan(): HarnessSpanContext<B>;
  currentTestName(): string | undefined;
  setupBunTestSuiteTracing(): void;
}

export type BunTestSuiteUseTestTracer<
  B extends OpContextBinding,
  TExt extends SchemaFields = Record<never, never>,
> = BunTestTracerInstance<ExtendBindingLogSchema<B, HarnessSchema<TExt>>>;

export type TestTracer<
  B extends OpContextBinding,
  TExt extends SchemaFields = Record<never, never>,
> = BunTestSuiteUseTestTracer<B, TExt>;

export interface ActiveBunTestTracer {
  setup(): void;
  useTestSpan(): unknown;
  currentTestName(): string | undefined;
  getTracer(): unknown;
  createBunTestMock<TModule extends BunTestModuleShape>(bunTestModule: TModule): TModule;
}

let _activeSuiteTracer: ActiveBunTestTracer | null = null;

export function getActiveSuiteTracer(): ActiveBunTestTracer | null {
  return _activeSuiteTracer;
}

export function installBunTestTracing(tracer: ActiveBunTestTracer): void {
  _activeSuiteTracer = tracer;
  tracer.setup();
  void mock.module('bun:test', () => tracer.createBunTestMock(bunTest));
}

type RuntimeHarnessBinding<
  TFields extends SchemaFields,
  FF extends FeatureFlagSchema,
  Deps extends DepsConfig,
  UserCtx extends Record<string, unknown>,
  TExt extends SchemaFields,
> = OpContextBinding<LogSchema<TFields & (BunTestHarnessBuiltins | HarnessSchema<TExt>)>, FF, Deps, UserCtx>;

function createTestTracerInstance<
  TFields extends SchemaFields,
  FF extends FeatureFlagSchema,
  Deps extends DepsConfig,
  UserCtx extends Record<string, unknown>,
  TExt extends SchemaFields = Record<never, never>,
>(
  binding: OpContextBinding<LogSchema<TFields>, FF, Deps, UserCtx>,
  options?: BunTestSetupOptions<TExt>,
): BunTestTracerInstance<RuntimeHarnessBinding<TFields, FF, Deps, UserCtx, TExt>> {
  type InstanceBinding = RuntimeHarnessBinding<TFields, FF, Deps, UserCtx, TExt>;
  let runConfig: TracerFactoryOptions<InstanceBinding> | null = null;
  let activeRun: ActiveTestRun<InstanceBinding> | null = null;
  const als = new AsyncLocalStorage<HarnessSpanContext<InstanceBinding>>();

  function ensureRun(missingSetupMessage: string): ActiveTestRun<InstanceBinding> {
    if (runConfig === null) throw new Error(missingSetupMessage);
    activeRun ??= startTestRun(runConfig);
    return activeRun;
  }

  return {
    setup(): void {
      if (runConfig !== null) return;
      const baseCols = binding.logBinding.logSchema._columnNames;
      const harnessSchema: BunTestHarnessBuiltins | HarnessSchema<TExt> =
        options?.extraTestColumns === undefined
          ? buildHarnessSchemaForColumns(baseCols, undefined)
          : buildHarnessSchemaForColumns(baseCols, options.extraTestColumns);
      const extendedBinding: InstanceBinding = {
        logBinding: {
          ...binding.logBinding,
          logSchema: extendSchema(binding.logBinding.logSchema, harnessSchema),
        },
        flags: binding.flags,
        ctxDefaults: binding.ctxDefaults,
        deps: binding.deps,
      };
      runConfig = {
        binding: extendedBinding,
        sqlite: runSink(options?.sqlite),
        verbose: resolveVerboseTraceFlag(options?.verbose),
      };
      activeRun = startTestRun(runConfig);
      _afterAll(async () => {
        const run = activeRun;
        activeRun = null;
        if (run !== null) await endTestRun('instance', run, runConfig?.sqlite);
      });
    },
    useTestSpan(): HarnessSpanContext<InstanceBinding> {
      const ctx = als.getStore();
      if (!ctx || !runConfig || !isSpanContextForBinding(ctx, runConfig.binding)) {
        throw new Error('useTestSpan() called outside of a traced it()');
      }
      return ctx;
    },
    currentTestName(): string | undefined {
      const ctx = als.getStore();
      return ctx ? formatTestName(ctx) : undefined;
    },
    getTracer(): Tracer<InstanceBinding> {
      return ensureRun('Call setup() in preload before tests').tracer;
    },
    createBunTestMock<TModule extends BunTestModuleShape>(bunTestModule: TModule): TModule {
      const describeStack: string[] = [];
      const assertRootCtx = (): HarnessSpanContext<InstanceBinding> =>
        ensureRun('Call setup() before wiring bun:test wrappers').rootCtx;
      const wrappedIt = wrapBunRegistration(bunTestModule.it, traceTests(describeStack, assertRootCtx, als));
      return {
        ...bunTestModule,
        describe: wrapBunRegistration(bunTestModule.describe, trackDescribes(describeStack)),
        it: wrappedIt,
        test: wrappedIt,
      };
    },
  };
}

export function makeTestTracer<B extends OpContextBinding>(
  binding: B,
  options?: Omit<BunTestSetupOptions, 'extraTestColumns'>,
): BunTestTracerInstance<ExtendBindingLogSchema<B, BunTestHarnessBuiltins>>;
export function makeTestTracer<B extends OpContextBinding, TExt extends SchemaFields = Record<never, never>>(
  binding: B,
  options?: BunTestSetupOptions<TExt>,
): BunTestTracerInstance<ExtendBindingLogSchema<B, HarnessSchema<TExt>>>;
export function makeTestTracer<B extends OpContextBinding, TExt extends SchemaFields = Record<never, never>>(
  binding: B,
  options?: BunTestSetupOptions<TExt>,
) {
  return createTestTracerInstance(binding, options);
}

export function makeBunTestSuiteTracer<B extends OpContextBinding>(
  binding: B,
  options?: Omit<BunTestSetupOptions, 'extraTestColumns'>,
): BunTestSuiteTracer<ExtendBindingLogSchema<B, BunTestHarnessBuiltins>>;
export function makeBunTestSuiteTracer<B extends OpContextBinding, TExt extends SchemaFields = Record<never, never>>(
  binding: B,
  options?: BunTestSetupOptions<TExt>,
): BunTestSuiteTracer<ExtendBindingLogSchema<B, HarnessSchema<TExt>>>;
export function makeBunTestSuiteTracer<B extends OpContextBinding, TExt extends SchemaFields = Record<never, never>>(
  binding: B,
  options?: BunTestSetupOptions<TExt>,
):
  | BunTestSuiteTracer<ExtendBindingLogSchema<B, BunTestHarnessBuiltins>>
  | BunTestSuiteTracer<ExtendBindingLogSchema<B, HarnessSchema<TExt>>> {
  const useTestTracer = makeTestTracer<B, TExt>(binding, options);
  return {
    useTestTracer,
    useTestSpan: () => useTestTracer.useTestSpan(),
    currentTestName: () => useTestTracer.currentTestName(),
    setupBunTestSuiteTracing: () => installBunTestTracing(useTestTracer),
  };
}

export function defineTestTracer<B extends OpContextBinding>(
  binding: B,
  options?: { extraTestColumns?: SchemaFields },
): {
  useTestSpan: () => SpanContext<OpContextOf<B>>;
  opContext: B;
  extraTestColumns: SchemaFields | undefined;
} {
  return {
    opContext: binding,
    extraTestColumns: options?.extraTestColumns,
    useTestSpan: () => useTestSpan<B>(),
  };
}

let _globalRunConfig: TracerFactoryOptions<OpContextBinding> | null = null;
let _globalActiveRun: ActiveTestRun<OpContextBinding> | null = null;
let _globalAfterAllRegistered = false;
const _als = new AsyncLocalStorage<SpanContext<OpContext>>();

function ensureGlobalRun(missingInitMessage: string): ActiveTestRun<OpContextBinding> {
  if (_globalRunConfig === null) throw new Error(missingInitMessage);
  _globalActiveRun ??= startTestRun(_globalRunConfig);
  return _globalActiveRun;
}

export function initTraceTestRun<B extends OpContextBinding>(opContext: B, options?: BunTestSetupOptions): void {
  _activeSuiteTracer = null;
  const baseCols = opContext.logBinding.logSchema._columnNames;
  const harnessSchema =
    options?.extraTestColumns === undefined
      ? buildHarnessSchemaForColumns(baseCols, undefined)
      : buildHarnessSchemaForColumns(baseCols, options.extraTestColumns);
  const extendedSchema = extendSchema(opContext.logBinding.logSchema, harnessSchema);
  const extendedBinding: OpContextBinding = {
    ...opContext,
    logBinding: { ...opContext.logBinding, logSchema: extendedSchema },
  };
  _globalRunConfig = {
    binding: extendedBinding,
    sqlite: runSink(options?.sqlite),
    verbose: resolveVerboseTraceFlag(options?.verbose),
  };
  _globalActiveRun = startTestRun(_globalRunConfig);

  if (!_globalAfterAllRegistered) {
    _globalAfterAllRegistered = true;
    _afterAll(async () => {
      const run = _globalActiveRun;
      _globalActiveRun = null;
      if (run !== null) await endTestRun('global', run, _globalRunConfig?.sqlite);
    });
  }
}

export function createBunTestMock<TModule extends BunTestModuleShape>(bunTestModule: TModule): TModule {
  if (_globalRunConfig === null) {
    if (_activeSuiteTracer) return _activeSuiteTracer.createBunTestMock(bunTestModule);
    throw new Error('Call initTraceTestRun() before createBunTestMock()');
  }
  const describeStack: string[] = [];
  const wrappedIt = wrapBunRegistration(
    bunTestModule.it,
    traceTests(
      describeStack,
      () => ensureGlobalRun('Call initTraceTestRun() before createBunTestMock()').rootCtx,
      _als,
    ),
  );
  return {
    ...bunTestModule,
    describe: wrapBunRegistration(bunTestModule.describe, trackDescribes(describeStack)),
    it: wrappedIt,
    test: wrappedIt,
  };
}

export function useTestSpan<B extends OpContextBinding>(): SpanContext<OpContextOf<B>>;
export function useTestSpan(): unknown {
  if (_activeSuiteTracer) {
    const ctx = _activeSuiteTracer.useTestSpan();
    if (!isSpanContext<OpContextOf<OpContextBinding>>(ctx)) {
      throw new TypeError('Active test tracer returned an invalid span context');
    }
    return ctx;
  }
  const ctx = _als.getStore();
  if (!ctx) throw new Error('useTestSpan() called outside of a traced it()');
  return ctx;
}

export function currentTestName(): string | undefined {
  if (_activeSuiteTracer) return _activeSuiteTracer.currentTestName();
  const ctx = _als.getStore();
  return ctx ? formatTestName(ctx) : undefined;
}

export function getTracer(): Tracer<OpContextBinding> {
  if (_activeSuiteTracer) {
    const tracer = _activeSuiteTracer.getTracer();
    if (!isTracerInstance(tracer)) throw new TypeError('Active test tracer returned an invalid tracer');
    return tracer;
  }
  return ensureGlobalRun('Call initTraceTestRun() in preload before tests').tracer;
}

export async function autoSetupBunTestTracing(target: AutoSetupTarget): Promise<boolean> {
  const discovered = await discoverAutoSetupTarget(target);
  const opContext = isOpContextBindingLike(discovered.candidateOpContext)
    ? discovered.candidateOpContext
    : defaultAutoSetupOpContext;
  const suite = makeBunTestSuiteTracer(opContext, {
    sqlite: { dbPath: traceDbPath(discovered.dbDir) },
    extraTestColumns: discovered.extraTestColumns,
  });
  suite.setupBunTestSuiteTracing();
  return true;
}
