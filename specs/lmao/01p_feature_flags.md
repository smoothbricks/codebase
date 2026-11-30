# Feature Flag System <a id="smoo/lmao!n/schema-feature-flags.feature-flag-system"></a>

## Overview <a id="smoo/lmao!n/schema-feature-flags.overview"></a>

The feature flag system provides type-safe, high-performance configuration and attribute management for dynamic
behavior. It integrates deeply with the trace logging system to provide:

1.  **Type Safety**: Full TypeScript inference for flag values
2.  **Performance**: Generated getters with stable hidden classes (no Proxy traps)
3.  **Analytics**: Automatic tracking of flag access and usage
4.  **Context Awareness**: Evaluation based on span context (user, region, etc.)

## Schema Definition <a id="smoo/lmao!n/schema-feature-flags.schema-definition"></a>

**Purpose**: Define feature flags with type-safe access and explicit analytics tracking.

### Defining Flags <a id="smoo/lmao!n/schema-feature-flags.defining-flags"></a>

```typescript
const featureFlags = defineFeatureFlags({
  // Boolean flags
  darkMode: S.boolean().default(false).sync(),
  advancedValidation: S.boolean().default(false).sync(),

  // Numeric flags (e.g., limits, thresholds)
  maxItems: S.number().default(100).sync(),
  rateLimit: S.number().default(1000).sync(),

  // String flags using enum (known variants at compile time)
  buttonColor: S.enum(['blue', 'green', 'red']).default('blue').sync(),

  // String flags using category (repeated values, runtime interning)
  experimentGroup: S.category().default('control').async(),
});
```

### Flag Access: Wrapper Semantics (`FlagContext | undefined`) <a id="smoo/lmao!n/schema-feature-flags.flag-access-wrapper-semantics-flagcontext-undefined"></a>

`ctx.ff` uses undefined/truthy semantics:

- Disabled/falsy -> `undefined`
- Enabled/truthy -> wrapper with `.value` and `.track(context?)`

```typescript
// Sync flags via property access
const darkMode = ctx.ff.darkMode; // { value: true, track(...) } | undefined
const maxItems = ctx.ff.maxItems; // { value: number, track(...) } | undefined

if (darkMode) {
  darkMode.track({ action: 'theme_check', outcome: 'enabled' });
  applyDarkTheme();
}

const items = fetchItems({ limit: maxItems?.value ?? 100 });

// Async flags via get(flagName)
const experiment = await ctx.ff.get('experimentGroup');
if (experiment) {
  ctx.log.info(`Experiment group: ${experiment.value}`);
}
```

### Tracking: `flag.track()` Creates a New `ff-usage` Row <a id="smoo/lmao!n/schema-feature-flags.tracking-flagtrack-creates-a-new-ff-usage-row"></a>

`ctx.ff.flagName` is access-only and deduplicated (`ff-access`). It does not expose tagging methods because repeated
accesses are deduped to a single access event per span.

When flag usage influences behavior, call `flag.track(context?)`. This always creates a new `ff-usage` entry and returns
a `FluentLogEntry` so you can tag that usage row.

```typescript
const darkMode = ctx.ff.darkMode;
if (darkMode) {
  darkMode.track({ action: 'apply_theme', outcome: 'success' }).region('us-east-1');
  applyDarkTheme();
}
```

### Usage Context Storage <a id="smoo/lmao!n/schema-feature-flags.usage-context-storage"></a>

`ff-usage` rows store the flag name in `message`. If `track(context)` is provided, it is applied as
`track().with(context)` to write known schema fields on the same row.

```typescript
// Persisted fields for ff-usage rows:
// - entry_type = 'ff-usage'
// - message = flag name
// - optional schema attributes from track(context?) and fluent setters
```

## Context Flow & Integration <a id="smoo/lmao!n/schema-feature-flags.context-flow-integration"></a>

### Scope Values for Flag Evaluation <a id="smoo/lmao!n/schema-feature-flags.scope-values-for-flag-evaluation"></a>

Feature flag evaluation reads context from two sources:

1. **Scope Attributes** (`ctx.scope`): Column values set via `setScope()` - userId, region, etc.
2. **Context Properties** (`ctx.*`): Runtime context properties - userId, userPlan, etc.

The evaluator receives the full SpanContext (minus `ff`) and can access both:

```typescript
// Inside a class implementing FlagEvaluator<AppCtx>
async getAsync(ctx: SpanContextWithoutFf<AppCtx>, flag: string) {
  // Access scope values (column data)
  const region = ctx.scope.region;

  // Access context properties (runtime context)
  const userId = ctx.userId;
  const userPlan = ctx.userPlan;

  return launchDarkly.variation(flag, null, { userId, userPlan, region });
}
```

### Context Flow Diagram <a id="smoo/lmao!n/schema-feature-flags.context-flow-diagram"></a>

```
Request Boundary                    Middleware                         Flag Evaluation
─────────────────────────────────────────────────────────────────────────────────────────

trace('request', {                  ctx.setScope({ region })          ctx.ff.premiumFeatures
  userId,                                     │                                  │
  userPlan,                                   ▼                                  ▼
}, handleRequest)                ┌─────────────────────────┐         ┌─────────────────────┐
        │                        │ SpanContext             │         │ flagEvaluator(ctx)  │
        ▼                        │                         │         │                     │
┌─────────────────┐              │ ctx.userId (prop)       │────────▶│ ctx.userId          │
│ trace() creates │              │ ctx.scope.region (col)  │         │ ctx.scope.region    │
│ root SpanContext│              │                         │         │ ctx.log.debug(...)  │
│ userId: 'u123'  │──────────────│ ff: uses flagEvaluator  │         │ ctx.span(...)       │
│ userPlan: 'pro' │              │     (Omit<ctx, 'ff'>)   │         │                     │
└─────────────────┘              └─────────────────────────┘         └─────────────────────┘
```

**Why the evaluator receives `Omit<SpanContext, 'ff'>`:**

- **Prevents infinite recursion**: Evaluator can't call `ctx.ff` (which would call evaluator again)
- **Full context access**: Can read userId, userPlan, scope, env, deps - everything except ff
- **Can log and span**: Create child spans for external calls, log debug info
- **Type-safe**: TypeScript ensures you can't accidentally access `ctx.ff` in evaluator

## Evaluator Implementation <a id="smoo/lmao!n/op-context-flag-evaluator.evaluator-implementation"></a>

**Purpose**: Handle feature flag evaluation with full span context for logging, tracing, and analytics.

The evaluator is defined in `schema/evaluator.ts`: the `FlagEvaluator` interface, the `FeatureFlagEvaluator` per-span
wrapper, `createFeatureFlagEvaluator`, the `FlagValue` / `SpanContextWithoutFf` / `BooleanFlagContext` /
`VariantFlagContext` / `ConfigFlagContext` types, and the built-in `InMemoryFlagEvaluator`.
`tracer.ts:_createFlagEvaluator` wires the evaluator from `TracerOptions`, and `codegen/evaluatorGenerator.ts` generates
the per-span getter class. Source regions are marked under `smoo/lmao!n/flag-evaluator*`; the spec relationship is
`n/op-context-flag-evaluator` (evaluator) and `n/schema-feature-flags` (schema entry point).

### Ctx-First Evaluator Pattern <a id="smoo/lmao!n/op-context-flag-evaluator.ctx-first-evaluator-pattern"></a>

The evaluator receives `Omit<SpanContext, 'ff'>` - full context access except `ff` itself. This enables:

1. **Logging** via `ctx.log.debug()`, `ctx.log.info()`, etc.
2. **Child spans** via `ctx.span()` for tracing external flag service calls
3. **Context properties** via `ctx.userId`, `ctx.userPlan`, etc.
4. **Scope values** via `ctx.scope.region`, etc.
5. **Environment** via `ctx.env` for environment-specific evaluation

### Evaluator Interface <a id="smoo/lmao!n/op-context-flag-evaluator.evaluator-interface"></a>

```typescript
/**
 * SpanContext without 'ff' field - prevents infinite recursion in evaluators.
 * Ctx is the OpContext bundle: the log schema, flags, deps, and user context (env, etc.) all derive from it.
 */
type SpanContextWithoutFf<Ctx extends OpContext> = Omit<SpanContext<Ctx>, 'ff'>;

/**
 * Feature flag evaluator interface.
 *
 * Receives SpanContext (minus 'ff') as FIRST parameter for consistency with ctx-first pattern.
 * This enables evaluators to log, create child spans, and access scope/env during evaluation.
 */
interface FlagEvaluator<Ctx extends OpContext = OpContext> {
  /**
   * Get a flag value synchronously (for cached/static flags)
   * @param ctx - SpanContext without 'ff' (can log, create spans, access scope)
   * @param flag - Flag name to evaluate
   */
  getSync<K extends string>(ctx: SpanContextWithoutFf<Ctx>, flag: K): FlagValue;

  /**
   * Get a flag value asynchronously (for dynamic flags)
   * @param ctx - SpanContext without 'ff' (can log, create spans, access scope)
   * @param flag - Flag name to evaluate
   */
  getAsync<K extends string>(ctx: SpanContextWithoutFf<Ctx>, flag: K): Promise<FlagValue>;

  /**
   * Create span-bound accessor from span context.
   * Returns a FeatureFlagEvaluator with typed getters for each flag in Ctx['flags'].
   *
   * MUST create a new instance per span because JS getters (`get darkMode()`)
   * cannot receive parameters - the span context must be stored at construction.
   *
   * Receives `Omit<SpanContext, 'ff'>` to prevent infinite recursion.
   */
  forContext(ctx: SpanContextWithoutFf<Ctx>): FeatureFlagEvaluator<Ctx> & InferFeatureFlagsWithContext<Ctx>;
}
```

**Key Design: ctx-first for consistency**

The evaluator receives `ctx` as the first parameter in `getSync(ctx, flag)` and `getAsync(ctx, flag)`. This follows the
ctx-first pattern used throughout the codebase and enables:

- **Logging**: `ctx.log.debug('Evaluating flag')`
- **Child spans**: `await ctx.span('launchDarkly', async (child) => { ... })`
- **Scope access**: `ctx.scope.userId`, `ctx.scope.region`
- **Environment**: `ctx.env.LD_SDK_KEY`
- **Dependencies**: `ctx.deps.http.request(...)`

### Example: LaunchDarkly Integration <a id="smoo/lmao!n/op-context-flag-evaluator.example-launchdarkly-integration"></a>

```typescript
import { createFeatureFlagEvaluator, FlagEvaluator, OpContextOf, SpanContextWithoutFf } from '@smoothbricks/lmao';

type AppCtx = OpContextOf<typeof opContext>;

/**
 * LaunchDarkly evaluator implementing FlagEvaluator interface.
 *
 * Simple evaluators can often just return `this` from forContext since
 * getSync/getAsync receive the correct span's context on each call.
 */
class LaunchDarklyEvaluator implements FlagEvaluator<AppCtx> {
  constructor(
    private ldClient: LaunchDarkly.LDClient,
    private schema: AppCtx['flags'],
  ) {}

  /**
   * Sync evaluation - returns cached value or default
   */
  getSync(ctx: SpanContextWithoutFf<AppCtx>, flag: string) {
    // Can log during evaluation!
    ctx.log.debug(`Sync eval: ${flag}`);

    // Use LaunchDarkly's sync variation (requires flag to be pre-cached)
    return this.ldClient.variationSync(
      flag,
      {
        key: ctx.scope.userId ?? 'anonymous',
        custom: { plan: ctx.scope.userPlan },
      },
      this.schema[flag]?.defaultValue,
    );
  }

  /**
   * Async evaluation - can make network calls with full observability
   */
  async getAsync(ctx: SpanContextWithoutFf<AppCtx>, flag: string) {
    // Can create child spans for external calls!
    const evaluated = await ctx.span('launchDarkly', async (child) => {
      child.tag.flag(flag);

      try {
        const value = await this.ldClient.variation(
          flag,
          {
            key: ctx.scope.userId ?? 'anonymous',
            custom: { plan: ctx.scope.userPlan, region: ctx.scope.region },
          },
          this.schema[flag]?.defaultValue,
        );

        child.tag.value(String(value));
        return child.ok(value);
      } catch (error) {
        child.log.error('LaunchDarkly evaluation failed');
        return child.err(LD_ERROR({ flag })); // LD_ERROR from defineCodeError
      }
    });
    // The span returns a Result; the evaluator returns the flag value
    return evaluated.isOk() ? evaluated.value : (this.schema[flag]?.defaultValue ?? null);
  }

  /**
   * Create span-bound accessor: the generated per-span wrapper with typed getters,
   * reusing this evaluator for every getSync/getAsync call.
   */
  forContext(ctx: SpanContextWithoutFf<AppCtx>) {
    return createFeatureFlagEvaluator(this.schema, ctx, this);
  }
}

// Usage with defineOpContext and Tracer
const flags = defineFeatureFlags({
  premiumFeatures: S.boolean().default(false).async(),
  maxRetries: S.number().default(3).sync(),
  experimentGroup: S.category().default('control').async(),
});

const opContext = defineOpContext({
  logSchema: appSchema,
  flags: flags.schema,
  ctx: {
    env: null as Env,
    userId: undefined as string | undefined,
    userPlan: undefined as 'free' | 'pro' | 'enterprise' | undefined,
  },
});

// Pass the evaluator to Tracer via TracerOptions
const { trace } = new TestTracer(opContext, {
  flagEvaluator: new LaunchDarklyEvaluator(ldClient, flags.schema),
});
```

### Why Each Span Gets Its Own Evaluator Instance <a id="smoo/lmao!n/op-context-flag-evaluator.why-each-span-gets-its-own-evaluator-instance"></a>

The `forContext()` method creates a **new evaluator instance per span**. This is required because:

1. **JS getters can't receive parameters**: `ctx.ff.darkMode` is a getter - it has no way to receive `ctx`
2. **Instance stores `#spanContext`**: The generated class stores the span context at construction time
3. **Per-span deduplication**: Each instance tracks which flags were accessed in THIS span (for ff-access deduplication)

This allocation is acceptable because:

- Span creation is already a cold-path allocation
- The object is small (just references to ctx, evaluator, schema)
- V8 is very efficient at allocating small objects with stable hidden classes
- The generated class is cached - only the instance is new

```typescript
// Generated class structure (simplified)
class GeneratedEvaluator {
  #spanContext; // Stored at construction - getters use this
  #evaluator; // Shared across all spans
  #schema; // Shared across all spans

  get darkMode() {
    // Getter has no parameters - must use stored #spanContext
    return this.#getFlag('darkMode');
  }

  #getFlag(flagName) {
    const ctx = this.#spanContext; // Uses stored context
    const value = this.#evaluator.getSync(ctx, flagName);
    // ... deduplication, logging, wrapping
  }

  forContext(ctx) {
    // Must create new instance - can't reuse this with different ctx
    return new GeneratedEvaluator(ctx, this.#evaluator);
  }
}
```

**Note**: `getSync(ctx, flag)` and `getAsync(ctx, flag)` receive ctx as a parameter so that advanced evaluators (e.g.,
LaunchDarkly) can use `ctx.log`, `ctx.scope`, `ctx.span()` during evaluation. The ctx passed to these methods comes from
the stored `#spanContext`.

### Why `ff` is Omitted from Evaluator Context <a id="smoo/lmao!n/op-context-flag-evaluator.why-ff-is-omitted-from-evaluator-context"></a>

The evaluator receives `Omit<SpanContext, 'ff'>` to **prevent infinite recursion**:

```typescript
// ❌ BAD: If the evaluator had access to ctx.ff, this would infinite loop
async getAsync(ctx, flag) {
  if (ctx.ff.someOtherFlag) {  // This calls the evaluator again!
    // ...infinite recursion
  }
}

// ✅ GOOD: ctx is SpanContextWithoutFf<Ctx>, so TypeScript prevents this mistake
async getAsync(ctx: SpanContextWithoutFf<AppCtx>, flag: string) {
  // ctx.ff doesn't exist here - TypeScript error if you try to access it
  ctx.log.debug('Safe to log');
  const external = await ctx.span('external', async (child) => child.ok(await fetchFlag(flag))); // Safe to create spans
  return external.isOk() ? external.value : null;
}
```

### Evaluator Capabilities Summary <a id="smoo/lmao!n/op-context-flag-evaluator.evaluator-capabilities-summary"></a>

| Capability         | Available | Example                                    |
| ------------------ | --------- | ------------------------------------------ |
| Logging            | ✅        | `ctx.log.debug('Evaluating')`              |
| Child spans        | ✅        | `ctx.span('launchDarkly', async () => {})` |
| Context properties | ✅        | `ctx.userId`, `ctx.userPlan`               |
| Scope values       | ✅        | `ctx.scope.region`                         |
| Environment        | ✅        | `ctx.env.LD_SDK_KEY`                       |
| Dependencies       | ✅        | `ctx.deps.http.request(...)`               |
| Other flags        | ❌        | `ctx.ff` is omitted (prevents recursion)   |

### Access Deduplication <a id="smoo/lmao!n/op-context-flag-evaluator.access-deduplication"></a>

**One `ff-access` per span**: The first access to a flag logs an `ff-access` entry. Subsequent accesses in the same span
do not log duplicate entries.

**Implementation**: The generated evaluator scans the buffer chain backward (from `buf._writeIndex`) to check if a flag
was already logged before calling the generated `ffAccess(flagName, value)` writer. The `ffAccess` / `ffUsage` row
writers (and the `ff-access` / `ff-usage` entry types) are emitted by `codegen/spanLoggerGenerator.ts`
(`n/codegen-spanlogger`); the backward-scan dedup lives in the generated evaluator class
(`codegen/evaluatorGenerator.ts`, fenced `smoo/lmao!n/flag-evaluator-generator`). The `ff-access` / `ff-usage`
entry-type constants are `n/lmao-entry-feature-flag-entry-types`.

**Why buffer scan instead of Set?**

- **No extra allocations**: SpanBuffers are small, scanning is cheap
- **Common case optimized**: Single buffer (overflow self-tunes to rare), just scan backward
- **Handles overflow**: Chain walk covers all buffers in the span

**Note**: `ff-usage` entries (via `track()`) are **always logged** - they track when flags influence code paths.

**scopeValues is Flat for Single Hidden Class**

```typescript
// GOOD: Flat structure - single hidden class
// scopeValues is a plain object with flat properties
buffer.scopeValues = {
  userId: 'user-123',
  region: 'us-east-1',
  userPlan: 'premium',
  // ... other flat properties
};
```

## Schema Integration Patterns <a id="smoo/lmao!n/op-context-flag-evaluator.schema-integration-patterns"></a>

### InMemoryFlagEvaluator for Testing/Bootstrap <a id="smoo/lmao!n/op-context-flag-evaluator.inmemoryflagevaluator-for-testingbootstrap"></a>

For tests or bootstrap scenarios, use the built-in `InMemoryFlagEvaluator`:

```typescript
import { defineFeatureFlags, InMemoryFlagEvaluator, S } from '@smoothbricks/lmao';

const flags = defineFeatureFlags({
  darkMode: S.boolean().default(false).sync(),
  maxItems: S.number().default(100).sync(),
});

// Create evaluator with initial flag values
const evaluator = new InMemoryFlagEvaluator(flags.schema, {
  darkMode: true, // Override default
  maxItems: 50, // Override default
});

const opContext = defineOpContext({
  logSchema: appSchema,
  flags,
  ctx: { env: null as Env },
});

// Pass the evaluator to Tracer via TracerOptions
const { trace } = new TestTracer(opContext, { flagEvaluator: evaluator });

// In tests, you can update flag values dynamically
evaluator.setFlag('darkMode', false);
```

**InMemoryFlagEvaluator implementation pattern:**

```typescript
class InMemoryFlagEvaluator<Ctx extends OpContext = OpContext> implements FlagEvaluator<Ctx> {
  private flags: Record<string, FlagValue>;

  constructor(
    private ffSchema: Ctx['flags'],
    initialFlags: Record<string, FlagValue> = {},
  ) {
    this.flags = initialFlags;
  }

  // Simple: ignores ctx, just returns stored value
  getSync(_ctx: SpanContextWithoutFf<Ctx>, flag: string) {
    return this.flags[flag] ?? null;
  }

  // Simple: ignores ctx, just returns stored value
  async getAsync(_ctx: SpanContextWithoutFf<Ctx>, flag: string) {
    return this.flags[flag] ?? null;
  }

  // Returns FeatureFlagEvaluator wrapper with typed getters
  forContext(ctx: SpanContextWithoutFf<Ctx>) {
    return createFeatureFlagEvaluator(this.ffSchema, ctx, this);
  }

  // Test helper to update flags at runtime
  setFlag(flag: string, value: FlagValue) {
    this.flags[flag] = value;
  }
}
```

### Op Integration with Feature Flags <a id="smoo/lmao!n/op-context-flag-evaluator.op-integration-with-feature-flags"></a>

```typescript
const fetchUser = defineOp('fetchUser', async (ctx, id: string) => {
  // Access async flags via ctx.ff.get('flagName')
  // Evaluator is called with ctx (minus ff)
  const useNewApi = await ctx.ff.get('useNewUserApi');

  if (useNewApi) {
    // Track that this flag influenced behavior
    useNewApi.track({ action: 'select_api', outcome: 'new' });

    const user = await ctx.span('newApi', async (child) => {
      const user = await newUserService.fetch(id);
      return child.ok(user);
    });
    return user.isOk() ? ctx.ok(user.value) : ctx.err(user.error); // Rebuild the child's outcome on this context
  }

  // Original path
  const user = await legacyUserService.fetch(id);
  return ctx.ok(user);
});
```

### Request Handler Example <a id="smoo/lmao!n/op-context-flag-evaluator.request-handler-example"></a>

```typescript
// With Tracer from defineOpContext
const { trace } = new TestTracer(opContext);

export default {
  async fetch(req: Request, env: Env) {
    const result = await trace(
      'request',
      {
        env,
        userId: req.headers.get('x-user-id') ?? undefined,
        userPlan: await getUserPlan(req), // Available to flagEvaluator
      },
      async (ctx) => {
        ctx.setScope({ request_id: crypto.randomUUID() });

        // Flag evaluation has access to ctx.userId, ctx.userPlan, ctx.scope.request_id
        const maintenanceMode = await ctx.ff.get('maintenanceMode');
        if (maintenanceMode) {
          maintenanceMode.track({ action: 'request_gate', outcome: 'maintenance' });
          return ctx.ok(new Response('Service under maintenance', { status: 503 }));
        }

        const handled = await ctx.span('handle-request', handleRequest, req); // handleRequest returns ok(Response)
        return handled.isOk() ? ctx.ok(handled.value) : ctx.err(handled.error);
      },
    );
    return result.isOk() ? result.value : new Response('Internal error', { status: 500 });
  },
};
```

## Performance Characteristics <a id="smoo/lmao!n/codegen-spanlogger.performance-characteristics"></a>

- **Every access**: Evaluator call + access dedupe scan (sync via getter, async via `get()`)
- **First access per flag/span**: Writes one `ff-access` row
- **Subsequent accesses in same span**: No duplicate `ff-access` write (still evaluated)
- **Tracking**: `flag.track()` writes `ff-usage` rows and returns fluent tagging entry
- **V8 optimized**: Generated class with real getters (no Proxy traps)

## Complete Example <a id="smoo/lmao!n/op-context-flag-evaluator.complete-example"></a>

```typescript
import {
  createFeatureFlagEvaluator,
  defineFeatureFlags,
  defineLogSchema,
  defineOpContext,
  FlagEvaluator,
  OpContextOf,
  S,
  SpanContextWithoutFf,
} from '@smoothbricks/lmao';
import LaunchDarkly from 'launchdarkly-node-server-sdk';

// Initialize LaunchDarkly client
const ldClient = LaunchDarkly.init(process.env.LD_SDK_KEY!);
await ldClient.waitForInitialization();

// Define schema and flags
const appSchema = defineLogSchema({
  user_id: S.category(),
  flag: S.category(),
  value: S.category(),
});

const flags = defineFeatureFlags({
  premiumFeatures: S.boolean().default(false).async(),
  maxUploadSize: S.number().default(10).sync(),
  experimentGroup: S.category().default('control').async(),
});

type AppCtx = OpContextOf<typeof opContext>;

// Implement FlagEvaluator interface
class AppFlagEvaluator implements FlagEvaluator<AppCtx> {
  constructor(private ldClient: LaunchDarkly.LDClient) {}

  getSync(ctx: SpanContextWithoutFf<AppCtx>, flag: string) {
    // Sync: return cached value (LaunchDarkly caches after first async fetch)
    ctx.log.debug(`Sync eval: ${flag}`);
    return this.ldClient.variationSync(
      flag,
      {
        key: ctx.scope.userId ?? 'anonymous',
      },
      flags.schema[flag]?.defaultValue,
    );
  }

  async getAsync(ctx: SpanContextWithoutFf<AppCtx>, flag: string) {
    // Async: full tracing of external call
    const evaluated = await ctx.span('launchDarkly', async (child) => {
      child.tag.flag(flag);

      const value = await this.ldClient.variation(
        flag,
        {
          key: ctx.scope.userId ?? 'anonymous',
          custom: {
            plan: ctx.scope.userPlan,
            region: ctx.scope.region,
          },
        },
        flags.schema[flag]?.defaultValue,
      );

      child.tag.value(String(value));
      return child.ok(value);
    });
    return evaluated.isOk() ? evaluated.value : (flags.schema[flag]?.defaultValue ?? null);
  }

  forContext(ctx: SpanContextWithoutFf<AppCtx>) {
    return createFeatureFlagEvaluator(flags.schema, ctx, this);
  }
}

// Create op context - flags are defined here, evaluator is passed to Tracer
const opContext = defineOpContext({
  logSchema: appSchema,
  flags: flags.schema,
  ctx: {
    env: null as Env,
    userId: undefined as string | undefined,
    userPlan: undefined as 'free' | 'pro' | 'enterprise' | undefined,
  },
});

const { defineOp } = opContext;

// Define ops that use feature flags
const processUpload = defineOp('processUpload', async (ctx, file: File) => {
  // Sync flag access - returns { value, track() } | undefined
  const maxSizeFlag = ctx.ff.maxUploadSize;
  const maxSize = maxSizeFlag?.value ?? 10;

  if (file.size > maxSize * 1024 * 1024) {
    return ctx.err(FILE_TOO_LARGE({ maxSize })); // FILE_TOO_LARGE from defineCodeError
  }

  // Async flag access
  const premiumFlag = await ctx.ff.get('premiumFeatures');
  if (premiumFlag) {
    premiumFlag.track(); // Record that flag influenced behavior
    const premium = await ctx.span('premium-upload', processPremiumUpload, file);
    if (premium.isErr()) return ctx.err(premium.error);
  } else {
    const standard = await ctx.span('standard-upload', processStandardUpload, file);
    if (standard.isErr()) return ctx.err(standard.error);
  }

  return ctx.ok({ uploaded: true });
});

// Usage at request boundary - pass evaluator to Tracer via TracerOptions
const tracer = new TestTracer(opContext, {
  flagEvaluator: new AppFlagEvaluator(ldClient),
});

export default {
  async fetch(req: Request, env: Env) {
    const result = await tracer.trace(
      'upload',
      { env, userId: req.headers.get('x-user-id') ?? undefined, userPlan: await getUserPlan(req) },
      processUpload,
      await req.blob(),
    );
    return result.isOk() ? Response.json(result.value) : new Response('Upload rejected', { status: 413 });
  },
};
```
