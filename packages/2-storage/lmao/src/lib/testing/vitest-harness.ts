/// <reference types="node" />

/**
 * vitest integration for LMAO trace-testing (`./vitest-harness/*`).
 *
 * Same architecture as bun-harness: one root trace per test run,
 * each it() creates a child span, describe path written to `describe` schema column.
 *
 * Supports lifecycle tracer outputs (SQLite, stdio, or both via CompositeTracer).
 *
 * @module testing/vitest
 */

import { AsyncLocalStorage } from 'node:async_hooks';
import {
  afterAll as _afterAll,
  afterEach as _afterEach,
  beforeAll as _beforeAll,
  beforeEach as _beforeEach,
  describe as _describe,
  expect as _expect,
  it as _it,
} from 'vitest';
import type { SpanContext } from '../opContext/spanContextTypes.js';
import type { OpContextBinding, OpContextOf } from '../opContext/types.js';
import { S } from '../schema/builder.js';
import { extendSchema } from '../schema/extend.js';
import { isSpanContext } from '../spanContext.js';
import { TRACE_DB_DIRECTORY, TRACE_DB_FILENAME } from '../sqlite/trace-db-path.js';
import { Tracer } from '../tracer.js';
import {
  closeTracer,
  createRootTracer,
  isVerboseTraceEnabled,
  vitestHarnessDebug,
} from './vitest-harness/env-and-tracer.js';
import {
  isPromiseLike,
  type VitestBodyRunner,
  wrapVitestRegistration,
  writeDescribeTag,
} from './vitest-harness/registration.js';
import type {
  ActiveVitestTestTracer,
  InitTraceTestRunOptions,
  SpanContextStore,
  VitestDescribe,
  VitestIt,
  VitestModuleShape,
} from './vitest-harness/types.js';

export type { VitestDescribe, VitestIt, VitestModuleShape };

type SpanCtx<B extends OpContextBinding> = SpanContext<OpContextOf<B>>;

type VitestHarnessConfig<B extends OpContextBinding> = {
  binding: B;
  createSpanContextStore?: () => SpanContextStore<SpanCtx<B>>;
};

export type VitestTestTracer<B extends OpContextBinding> = {
  initTraceTestRun(options?: InitTraceTestRunOptions): void;
  useTestSpan(): SpanCtx<B>;
  getTracer(): Tracer<B>;
  createVitestMock<T extends VitestModuleShape>(vitestModule: T): T;
  describe: VitestDescribe;
  it: VitestIt;
};

export type VitestTestSuiteTracer<B extends OpContextBinding> = {
  useTestTracer: VitestTestTracer<B>;
  useTestSpan(): SpanCtx<B>;
  setupVitestTestSuiteTracing(): void;
};

let _activeSuiteTracer: ActiveVitestTestTracer | null = null;

function createActiveVitestTestTracer<B extends OpContextBinding>(tracer: VitestTestTracer<B>): ActiveVitestTestTracer {
  return {
    initTraceTestRun: tracer.initTraceTestRun,
    useTestSpan: tracer.useTestSpan,
    getTracer: tracer.getTracer,
    createVitestMock: tracer.createVitestMock,
    describe: tracer.describe,
    it: tracer.it,
  };
}

export function installVitestTestTracing<B extends OpContextBinding>(
  tracer: VitestTestTracer<B>,
  options?: InitTraceTestRunOptions,
): void {
  tracer.initTraceTestRun(options);
  _activeSuiteTracer = createActiveVitestTestTracer(tracer);
}

export function makeVitestTestSuiteTracer<B extends OpContextBinding>(
  config: VitestHarnessConfig<B>,
  options?: InitTraceTestRunOptions,
): VitestTestSuiteTracer<B> {
  const useTestTracer = makeVitestTestTracer(config);
  return {
    useTestTracer,
    useTestSpan: useTestTracer.useTestSpan,
    setupVitestTestSuiteTracing: () => installVitestTestTracing(useTestTracer, options),
  };
}

export function makeVitestTestTracer<B extends OpContextBinding>(config: VitestHarnessConfig<B>): VitestTestTracer<B> {
  const { binding } = config;
  const spanStore = config.createSpanContextStore?.() ?? new AsyncLocalStorage<SpanCtx<B>>();
  vitestHarnessDebug('created vitest test tracer instance');

  let initialized = false;
  let tracer: Tracer<B> | null = null;
  let verboseTrace = false;
  let rootCtx: SpanCtx<B> | null = null;
  let resolveTestRun: (() => void) | null = null;
  let rootTracePromise: Promise<unknown> | null = null;
  let describePath: string | null = null;

  function getRootCtx(): SpanCtx<B> {
    if (!rootCtx) {
      throw new Error('Call initTraceTestRun() in setupFiles before tests');
    }
    return rootCtx;
  }

  function createExtendedBinding(): B {
    const extendedSchema = extendSchema(binding.logBinding.logSchema, { describe: S.category() });
    return {
      ...binding,
      logBinding: { ...binding.logBinding, logSchema: extendedSchema },
    };
  }

  function initTraceTestRun(options?: InitTraceTestRunOptions): void {
    if (initialized) {
      throw new Error('initTraceTestRun() already called for this vitest tracer instance');
    }
    initialized = true;
    verboseTrace = isVerboseTraceEnabled(options?.verbose);
    vitestHarnessDebug('initTraceTestRun start', {
      sqliteConfigured:
        options?.sqlite?.createDatabase !== undefined || options?.sqlite?.createAsyncDatabase !== undefined,
      verboseTrace,
    });

    const extendedBinding = createExtendedBinding();

    tracer = createRootTracer({
      binding: extendedBinding,
      sqlite: options?.sqlite,
      verbose: verboseTrace,
    });
    vitestHarnessDebug('created root tracer for vitest harness');

    const activeTracer = tracer;
    rootTracePromise = activeTracer.trace('test-run', (ctx) => {
      rootCtx = ctx;
      vitestHarnessDebug('root test-run span started', { trace_id: ctx.buffer.trace_id });
      return new Promise<void>((resolve) => {
        resolveTestRun = resolve;
      });
    });
    vitestHarnessDebug('root trace promise created');

    _afterAll(async () => {
      vitestHarnessDebug('afterAll hook start');
      if (resolveTestRun) {
        resolveTestRun();
        resolveTestRun = null;
        vitestHarnessDebug('resolved root test-run promise');
      }

      if (rootTracePromise) {
        await rootTracePromise;
        rootTracePromise = null;
        vitestHarnessDebug('awaited root trace promise');
      }

      if (tracer && rootCtx) {
        try {
          vitestHarnessDebug('flushing tracer');
          await tracer.flush();
          if (options?.sqlite) {
            const traceId = rootCtx.buffer.trace_id;
            const dbPath = options.sqlite.dbPath;
            console.log(`\n[trace] trace_id: ${traceId} → ${dbPath}`);
          }
        } finally {
          await closeTracer(tracer);
        }
      }
      vitestHarnessDebug('afterAll hook complete');
    });
  }

  function useTestSpan(): SpanCtx<B> {
    const ctx = spanStore.getStore();
    if (!ctx) {
      throw new Error('useTestSpan() called outside of a traced it()');
    }
    return ctx;
  }

  function getTracer(): Tracer<B> {
    if (!tracer) {
      throw new Error('Call initTraceTestRun() in setupFiles before tests');
    }
    return tracer;
  }

  function wrapDescribe(name: string): VitestBodyRunner {
    const parent = describePath;
    const nextPath = parent ? `${parent} > ${name}` : name;
    return (body) => {
      const previous = describePath;
      describePath = nextPath;
      let isAsync = false;
      try {
        const result = body();
        if (result instanceof Promise) {
          isAsync = true;
          return result.finally(() => {
            describePath = previous;
          });
        }
        return result;
      } finally {
        if (!isAsync) {
          describePath = previous;
        }
      }
    };
  }

  function wrapTest(name: string): VitestBodyRunner {
    const path = describePath;
    return (body) =>
      getRootCtx().span(name, (ctx) => {
        if (path !== null) {
          writeDescribeTag(ctx.tag, path);
        }
        const out = spanStore.run(ctx, body);
        if (out instanceof Promise) {
          return out.then(() => ctx.ok(undefined));
        }
        return isPromiseLike(out) ? Promise.resolve(out).then(() => ctx.ok(undefined)) : ctx.ok(undefined);
      });
  }

  function createVitestMock<T extends VitestModuleShape>(vitestModule: T): T {
    return {
      ...vitestModule,
      describe: wrapVitestRegistration(vitestModule.describe, wrapDescribe),
      it: wrapVitestRegistration(vitestModule.it, wrapTest, wrapDescribe),
      test: wrapVitestRegistration(vitestModule.test, wrapTest, wrapDescribe),
    };
  }

  const describe = wrapVitestRegistration(_describe, wrapDescribe);
  const it = wrapVitestRegistration(_it, wrapTest, wrapDescribe);

  return {
    initTraceTestRun,
    useTestSpan,
    getTracer,
    createVitestMock,
    describe,
    it,
  };
}

function requireActiveSuiteTracer(message: string): ActiveVitestTestTracer {
  if (!_activeSuiteTracer) {
    throw new Error(message);
  }
  return _activeSuiteTracer;
}

/** Initialize the root tracer for the entire vitest run. Call once in setupFiles. */
export function initTraceTestRun<B extends OpContextBinding>(opContext: B, options?: InitTraceTestRunOptions): void {
  installVitestTestTracing(makeVitestTestTracer({ binding: opContext }), options);
}

/** Get the current span context from AsyncLocalStorage (inside an it() block) */
export function useTestSpan(): SpanContext<OpContextOf<OpContextBinding>> {
  const ctx = requireActiveSuiteTracer('Call initTraceTestRun() in setupFiles before tests').useTestSpan();
  if (!isSpanContext(ctx)) {
    throw new Error('Active suite tracer returned a non-span context');
  }
  return ctx;
}

/** Get the root tracer instance */
export function getTracer(): Tracer<OpContextBinding> {
  const tracer = requireActiveSuiteTracer('Call initTraceTestRun() in setupFiles before tests').getTracer();
  if (!(tracer instanceof Tracer)) {
    throw new Error('Active suite tracer returned a non-tracer');
  }
  return tracer;
}

/** Create a vitest mock replacement that wraps it()/test()/describe() with trace spans. */
export function createVitestMock<T extends VitestModuleShape>(vitestModule: T): T {
  return requireActiveSuiteTracer('Call initTraceTestRun() before createVitestMock()').createVitestMock(vitestModule);
}

/** Resolve the active tracer lazily, including Vitest's chainable APIs. */
export const describe: VitestDescribe = new Proxy(_describe, {
  apply(_target, receiver: unknown, args: unknown[]) {
    return Reflect.apply(
      requireActiveSuiteTracer('Call initTraceTestRun() in setupFiles before tests').describe,
      receiver,
      args,
    );
  },
  get(_target, key) {
    return Reflect.get(requireActiveSuiteTracer('Call initTraceTestRun() in setupFiles before tests').describe, key);
  },
});

/** Wrapped it — creates a child span of the root trace for the test case */
export const it: VitestIt = new Proxy(_it, {
  apply(_target, receiver: unknown, args: unknown[]) {
    return Reflect.apply(
      requireActiveSuiteTracer('Call initTraceTestRun() in setupFiles before tests').it,
      receiver,
      args,
    );
  },
  get(_target, key) {
    return Reflect.get(requireActiveSuiteTracer('Call initTraceTestRun() in setupFiles before tests').it, key);
  },
});

export {
  _afterAll as afterAll,
  _afterEach as afterEach,
  _beforeAll as beforeAll,
  _beforeEach as beforeEach,
  _expect as expect,
  TRACE_DB_DIRECTORY,
  TRACE_DB_FILENAME,
};
