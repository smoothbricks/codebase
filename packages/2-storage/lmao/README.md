# @smoothbricks/lmao

A high-performance, type-safe structured tracing and observability library for TypeScript.

Instrumented code writes spans directly into columnar [Apache Arrow](https://arrow.apache.org/) buffers — near-zero
hot-path overhead — and emits queryable Arrow tables that persist to SQLite (a local file, Node, or Cloudflare D1). A
headline feature is **trace-testing**: assert on the span tree your code emits instead of on return values.

- **Type-safe by construction.** Your log schema drives the types of `ctx.tag`, `ctx.log`, feature flags, and results —
  autocomplete everywhere, no casts.
- **Columnar & cheap.** Attributes are written to fixed buffer positions; string columns are dictionary-encoded. No
  per-event object allocation on the hot path.
- **Arrow-native.** Convert a trace to an Arrow table and persist it to SQLite/D1, or analyze it with the companion
  inspector.

> Part of the `smoothbricks` monorepo. Full documentation lives in [`targets/lmao-docs/`](../../targets/lmao-docs) (an
> Astro Starlight site). Runnable examples are in [`examples/`](./examples).

## Install

```bash
bun add @smoothbricks/lmao
```

## Quick start

```ts
import { defineLogSchema, defineOpContext, JsBufferStrategy, S, StdioTracer } from '@smoothbricks/lmao';
import { createTraceRoot } from '@smoothbricks/lmao/node'; // or '/es' for browsers/Workers

// 1. Describe your columns. Pick a string strategy per field:
//    S.enum (known set, 1 byte) · S.category (repeating, dictionary) · S.text (mostly unique)
const schema = defineLogSchema({
  userId: S.category(),
  operation: S.enum(['SELECT', 'INSERT', 'UPDATE', 'DELETE']),
  duration: S.number(),
});

// 2. Bundle the schema into an op context.
const opContext = defineOpContext({ logSchema: schema });
const { defineOp } = opContext;

// 3. Define an op. Its body receives a typed SpanContext (`ctx`).
const createUser = defineOp('create-user', async (ctx, email: string) => {
  ctx.tag.userId(email).operation('INSERT');
  ctx.log.info('creating {{userId}}').userId(email); // {{field}} = template, value set via the chain

  const validated = await ctx.span('validate', async (child) => {
    child.tag.operation('SELECT');
    return child.ok({ valid: true });
  });
  if (!validated.success) return ctx.err(new Error('validation failed'));

  return ctx.ok({ id: 'user-1', email }).with({ duration: 12 });
});

// 4. Build a tracer and run at the request boundary.
const { trace } = new StdioTracer(opContext, {
  bufferStrategy: new JsBufferStrategy(),
  createTraceRoot,
});

const result = await trace('create-user', createUser, 'ada@example.com');
console.log(result.success ? result.value : result.error);
```

## Core API

### Schema (`S` + `defineLogSchema` + `extendSchema`)

| Builder         | Use                                             |
| --------------- | ----------------------------------------------- |
| `S.enum([...])` | A fixed set of known values (stored as 1 byte). |
| `S.category()`  | Repeating strings (dictionary-encoded).         |
| `S.text()`      | Mostly-unique strings (no dictionary).          |
| `S.number()`    | Numeric column.                                 |
| `S.boolean()`   | Boolean column (bit-packed).                    |

Use `extendSchema(base, extraFields)` to compose a new `LogSchema` (preserving `base.library`) or plain field record
with duplicate-key conflict detection.

### `defineOpContext`

```ts
const ctxDefaults: { requestId: string | undefined } = { requestId: undefined };
const opContext = defineOpContext({
  logSchema, // required
  flags, // optional: defineFeatureFlags(...).schema
  deps, // optional: other op groups, wired with .prefix()/.mapColumns()
  ctx: ctxDefaults, // optional user context carried on every span
});
const { defineOp, defineOps } = opContext;
```

`defineOp(name, fn)` creates a single op; `defineOps({ ... })` batches ops into a reusable group.

Require runtime dependencies at application setup and pass their real values through the factory:

```ts
import { defineOpContext, JsBufferStrategy, TestTracer } from '@smoothbricks/lmao';
import { createTraceRoot } from '@smoothbricks/lmao/node';

function createAppTracer(env: Env) {
  const opContext = defineOpContext({ logSchema, ctx: { env } });
  return new TestTracer(opContext, { bufferStrategy: new JsBufferStrategy(), createTraceRoot });
}
```

`env` is required by the setup function and remains precisely typed in Ops. Trace overrides are partial replacements of
real defaults, not a way to declare required fields with null sentinels or casts. See
[the context contract](../../specs/lmao/01l_op_context_pattern.md#smoo/lmao!n/op-context-ctx-props).

### `SpanContext` (`ctx`)

The object every op body receives:

| Member                               | What it does                                                                      |
| ------------------------------------ | --------------------------------------------------------------------------------- |
| `ctx.tag.field(value)`               | Set span-start attributes (row 0). Chainable; `ctx.tag.with({...})` sets several. |
| `ctx.log.info/debug/warn/error(msg)` | Append a log event. `msg` is a `{{field}}` template; attach values via the chain. |
| `ctx.span(name, opOrFn, ...args)`    | Open a child span; returns `Promise<Result>`.                                     |
| `ctx.spanSync(name, fn)`             | Open a **synchronous** child span; `fn` returns a `Result` directly (no `await`). |
| `ctx.ok(value)` / `ctx.err(error)`   | Complete the span. Both chain `.with({...})` and `.message('...')`.               |
| `ctx.setScope({...})` / `ctx.scope`  | Set/read attributes inherited by all subsequent logs and child spans.             |
| `ctx.ff`                             | Feature-flag access (present when `flags` is declared).                           |
| `ctx.deps`                           | Declared dependency op groups.                                                    |
| `ctx.buffer`                         | The underlying span buffer (used in tests and for Arrow conversion).              |
| user context                         | Anything declared in `ctx: {...}` (e.g. `ctx.requestId`).                         |

### Results & typed errors

Ops return a `Result` — check `result.success`, then read `result.value` or `result.error`. Error codes are typed
factories:

```ts
import { defineCodeError } from '@smoothbricks/lmao';

const NOT_FOUND = defineCodeError('NOT_FOUND')<{ userId: string }>();

const getUser = defineOp('get-user', async (ctx, id: string) => {
  const user = await lookup(id);
  return user ? ctx.ok(user) : ctx.err(NOT_FOUND({ userId: id }));
});

const r = await trace('get-user', getUser, 'u1');
if (r.success) {
  console.log(r.value);
} else {
  console.log(r.error.code, r.error.userId); // 'NOT_FOUND' + the typed payload field
}
```

## Tracers

Construct a tracer with `new SomeTracer(opContext, options)`, then destructure `trace`. Every tracer needs a
`bufferStrategy` (`new JsBufferStrategy()`) and a `createTraceRoot` (from `@smoothbricks/lmao/node` for Node, or `/es`
for browsers/Deno/Workers).

| Tracer                               | Use                                                                          |
| ------------------------------------ | ---------------------------------------------------------------------------- |
| `StdioTracer`                        | Print the span tree to the console.                                          |
| `TestTracer`                         | Keep completed traces in memory (`tracer.rootBuffers`) for inspection/tests. |
| `ArrayQueueTracer`                   | Queue completed traces for batch processing (`tracer.drain()`).              |
| `SQLiteTracer` / `SQLiteAsyncTracer` | Persist to a synchronous SQLite DB, or an async one (e.g. D1).               |
| `CompositeTracer`                    | Fan out to several tracers.                                                  |
| `NoOpTracer`                         | Execute ops without emitting.                                                |

```ts
// trace() runs an op (or an inline fn) as the root span; overrides carry user-context values.
await trace('greet', greet);
await trace('greet', { requestId: 'req-1' }, greet, ...args);
```

## Feature flags

Declare flags, pass the schema to `defineOpContext`, and supply an evaluator **to the tracer**:

```ts
import { defineFeatureFlags, InMemoryFlagEvaluator, S } from '@smoothbricks/lmao';

const flags = defineFeatureFlags({
  advancedValidation: S.boolean().default(false).sync(),
  maxRetries: S.number().default(3).sync(),
});

const opContext = defineOpContext({ logSchema: schema, flags: flags.schema });

const { trace } = new StdioTracer(opContext, {
  bufferStrategy: new JsBufferStrategy(),
  createTraceRoot,
  flagEvaluator: new InMemoryFlagEvaluator(flags.schema, { advancedValidation: true, maxRetries: 5 }),
});

// Inside an op — sync flags are read as `ctx.ff.<name>?.value`:
if (ctx.ff.advancedValidation?.value) {
  /* ... */
}
```

## Persist & analyze

Convert a completed trace to an Arrow table, then persist or query it:

```ts
import { convertSpanTreeToArrowTable } from '@smoothbricks/lmao';

const table = convertSpanTreeToArrowTable(tracer.rootBuffers[0]);
console.log(table.numRows, table.names);
```

To hand spans over while a trace runs, convert a span's start row the moment it opens
(`convertSpanStartToArrowTable(buffer)`) and its whole buffer (`convertToArrowTable(buffer)`) once it ends. An open
span's whole buffer also holds its completion, pre-armed as `span-exception` at timestamp 0, which a reader would take
for a failure.

- **SQLite / D1** — use `SQLiteTracer`/`SQLiteAsyncTracer` with `createNodeSQLiteDatabase`
  (`@smoothbricks/lmao/sqlite/node`) or `createD1SQLiteDatabase` (`@smoothbricks/lmao/sqlite`).
  `createNodeSQLiteDatabase` creates an absent file already in WAL, so processes sharing one file never convert it — a
  conversion SQLite refuses with `SQLITE_BUSY` without waiting. For another driver, wrap its constructor the same way:
  `openWalDatabase(path, (path) => new Database(path))` from the same entry. The tracer never changes a database's
  journal mode; it rejects only `memory` and `off` on a file, which cannot roll back a killed writer. Coordinated
  openers hold SQLite's exclusive lock on the persistent sibling `.<file>.publish`, recheck for a sink, then rename a
  closed WAL draft into place. No hard-link authority or native addon is needed. Only coordinated openers may create
  that sink path; unrelated creators must not race publication. The gate must never be unlinked while openers may run,
  and a process must not publish one path simultaneously from threads using different SQLite libraries (POSIX locks are
  process-scoped). A killed publisher releases its lock; the next holder removes its draft and sidecars before
  rebuilding. A held gate refuses after 10 seconds with its path and wait bound. Delete the gate only with the whole
  retired sink directory, when no opener can run.
- **Query engine** — the companion package [`@smoothbricks/lmao-inspector`](../lmao-inspector) runs SQL over exported
  Arrow data in the browser.

## Trace-testing

Assert on **what your code did**, not just what it returned. Each test's ops emit a queryable span tree.

Lifecycle layout tests inspect retained `TestTracer.rootBuffers`: start is row 0, completion is row 1, and appended
events begin at row 2. They check the expected row and physical-lane populations before per-row predicates, and drive
the existing clock seam when asserting timestamp differences. Billing delivery tests identify the actual acknowledged
rows, not just an acknowledged batch; typed fact-filter tests require their fixture's spans, logs and tags.

```ts
import { describe, expect, it } from 'bun:test';
import { findSpan, querySpan } from '@smoothbricks/lmao/testing';
import { useTestSpan } from '@smoothbricks/lmao/testing/bun';

describe('order processing', () => {
  it('validates and saves', async () => {
    const ctx = useTestSpan();

    await ctx.span('processOrder', async (child) => {
      child.tag.orderId('123');
      await child.span('validate', async (v) => v.ok(true));
      await child.span('save', async (s) => s.ok({ id: 'order-123' }));
      return child.ok({ status: 'saved' });
    });

    const q = querySpan(ctx.buffer);
    expect(q.names()).toEqual(['processOrder', 'validate', 'save']);
    expect(findSpan(ctx.buffer, 'save')).toBeDefined();
  });
});
```

Setup is wiring-only: a preload/setup file calls
`initTraceTestRun(opContext, { sqlite: { dbPath: defaultTraceDbPath() } })` and installs a transparent mock so tests
import `describe`/`it`/`expect` from their native runner as usual. Every test body the mock's `it`/`test` registers runs
in its own child span of the run's root trace, named by the label it registered, whatever modifier registered it
(`.only`, `.concurrent`, `.skipIf`, `.each`, …). An `.each` row's span carries the label template: the runner formats
each row's title from the row's values itself, and the harness never re-encodes them. `describe` labels, through the
same modifiers, form the `describe` column's path, and a function label is recorded by its name. Under Bun, a body that
declares `done` settles on `done`, or on the promise it returns, as Bun settles it. Bun and Vitest are both supported
(`@smoothbricks/lmao/testing/bun` · `@smoothbricks/lmao/testing/vitest`). `defaultTraceDbPath()` resolves to
`.cache/lmao/<package path>/trace-results.db` under the checkout root, the outermost directory above the package whose
`package.json` declares `workspaces` (a package outside any workspace is its own root). Project walkers and file
watchers skip `.cache`, which the sink needs because a SQLite database churns its directory's membership through journal
sidecars and a compiler watching that directory would call its own transform generation incoherent. And `.cache/lmao`
holds only sinks, their SQLite sidecars and persistent publication gates, one directory for the whole checkout, so a
workspace manager can hold exactly that directory with one entry (cowshed: `.cowshed.toml`
`[build] state = [".cache/lmao"]`). Traces flush to a SQLite sink you can query with the `TraceQuery` API or the
`sqlite3` CLI. See the docs for the full harness setup, the SQLite schema, and query recipes.

The trace level is free in production. A `ctx.log.trace('<what> no-op').reason(...)` statement inside an existing span
is compiled away whole, arguments included, by `@smoothbricks/lmao-ttsc` in every compile whose `NODE_ENV` is not
`test`, and kept in test compiles: `bun test` and Vitest set `NODE_ENV=test`, so trace-claim tests see the entries and
can count them (`facts.byNamespace('log')`), for example the expected no-ops of an idempotent operation. A trace call
used as a value rather than a statement of its own is a compile error in every mode. See
[spec 01o §6.3](../../specs/lmao/01o_typescript_transformer.md#smoo/lmao!n/transformer-trace-elision).

## Package exports

| Import                                                          | Provides                                                                                                                                                                                                                             |
| --------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `@smoothbricks/lmao`                                            | Core API: `defineOpContext`, `defineLogSchema`, `extendSchema`, `defineFeatureFlags`, `S`, `JsBufferStrategy`, all tracers, Arrow conversion, results (`Ok`/`Err`/`defineCodeError`), `InMemoryFlagEvaluator`, entry-type constants. |
| `@smoothbricks/lmao/node`                                       | `createTraceRoot` using `process.hrtime.bigint()`.                                                                                                                                                                                   |
| `@smoothbricks/lmao/es`                                         | `createTraceRoot` using `performance.now()` (browser/Deno/Workers).                                                                                                                                                                  |
| `@smoothbricks/lmao/sqlite`, `/sqlite/node`                     | SQLite/D1 tracers and database factories.                                                                                                                                                                                            |
| `@smoothbricks/lmao/cloudflare`                                 | Cloudflare trace-sink adapters (`DiagnosticDrainTracer`, `ClassSplitTracer`, transports). _Partially implemented._                                                                                                                   |
| `@smoothbricks/lmao/errors*`                                    | `Transient`, `Blocked`, `defineCodeError`, backoff/retry helpers.                                                                                                                                                                    |
| `@smoothbricks/lmao/testing`, `/testing/bun`, `/testing/vitest` | Trace-testing query API and runner harnesses.                                                                                                                                                                                        |

### Companion packages

- [`@smoothbricks/lmao-inspector`](../lmao-inspector) — client-side Arrow query engine and trace sources.
- [`@smoothbricks/lmao-transformer`](../lmao-transformer) — optional build-time TypeScript transformer (source-line
  injection and `ctx.tag` inlining).

## Rust crates

`crates/` belongs to the repository-root Cargo workspace and ships inside this npm package as a generated `dist/rust`
workspace. It is not a separate project: the wasm the TypeScript loads and the crates that produced it carry one version
number and are built from one tree, so they cannot disagree.

`lmao-wasm` is the production allocator. Its `[lib] name` is `allocator`, so `cargo build` emits `allocator.wasm`
directly and `nx run lmao:cargo-wasm` only lifts it out of `target/`, into one of two disjoint trees: the default
configuration copies the dev profile to `.cache/wasm-dev/allocator.wasm`, and `--configuration=production` copies the
release profile to `dist/allocator.wasm`, the file the package ships. Which one runs is the package's source authority
([Cargo profiles](../nx-plugin/README.md#cargo-profiles)): `src/lib/wasm/wasmAllocator.ts` takes a package that holds
the tracked crate entry `crates/lmao-wasm/src/lib.rs`, which `files` never publishes, for a checkout and loads its dev
build even through its compiled `dist/ts`; any other package, installed or a snapshot of one, loads
`dist/allocator.wasm`. Neither stands in for the other, and a missing build fails naming the Nx target that writes it. A
browser asks for the same unpublished crate entry with HEAD: only 404 selects the shipping build, while network and
other HTTP failures remain errors with their cause. Bundled apps stage a static asset and pass the compiled module
through the existing synchronous allocator API (the Expo benchmark's `prepare-web-wasm` target copies the dev build to
`public/allocator.wasm`). Its tiered freelist clamps sub-20-byte `col_1b` blocks to the first ≥20-byte tier so
free-block bookkeeping always fits.

The TypeScript and Rust implementations read the same typed literals in `crates/lmao-core/schema/`. `lmao-core`'s
`build.rs` generates the entry types, physical columns, ABI kinds and tuning constants from those files. A vendor or
package that copies the crate alone has both inputs. The npm source exports use the same files; `dist/rust` includes
them through its ordinary crate-tree copy.

Leave `LMAO_GIT_REVISION` unset for dev and test builds; set it only when embedding build attribution. See
[Rust provenance](../../specs/lmao/01f_arrow_table_structure.md#smoo/lmao!n/arrow-table-module-id.not-git) for the
contract.

### Crate map

| Crate         | Responsibility                                                                                                                                                                                                                                                                             | Primary specs                                      |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------- |
| `lmao-core`   | Entry types (23), span identity (thread_id + counter, `Arc<str>` trace ids, parent by reference), fixed row layout (row 0 span-start / tag overwrite, row 1 pre-armed span-exception, rows 2+ append), per-trace timestamp anchoring behind a `Clock` trait, SoA buffers, capacity ratchet | `01h`, `01b4`, `01b`, `01b1`–`01b5`, `01b3`, `01a` |
| `lmao-arena`  | Buddy/tiered-freelist arena (28 freelists = 7 tiers × 4 size classes, zero-overhead freelists, 192-byte header — layouts pinned with `#[repr(C)]` + const asserts)                                                                                                                         | `01q`                                              |
| `lmao-arrow`  | Two-pass tree walk → one Arrow `RecordBatch` per flush (pass 1 dictionary accumulation, sorted-dict finalize, pass 2 memcpy columns)                                                                                                                                                       | `01k`, `01f`                                       |
| `lmao-macros` | `define_log_schema!` / `span!` proc-macros — compile-time replacement for the TS `new Function()` codegen and AST transformer                                                                                                                                                              | `01a`, `01g`, `01j`, `01o`, `01b6`                 |
| `lmao-wasm`   | `cdylib` for `wasm32-unknown-unknown` exporting the allocator ABI (stable names, sentinel returns, packed-u64 identity convention, `--import-memory`) consumed directly by `wasmAllocator.ts`                                                                                              | `01q`                                              |
| `lmao-query`  | Tracer-agnostic assertion/query surface (selector → count/never), Arrow + SQLite backends behind features                                                                                                                                                                                  | trace-testing spec                                 |

### Consuming the crates from npm

The crate sources ship in the tarball, so a Rust consumer pins a released VERSION instead of a working tree:

```toml
[dependencies]
lmao-core = { path = "node_modules/@smoothbricks/lmao/dist/rust/crates/lmao-core" }
```

`nx build lmao` derives `dist/rust/Cargo.toml`, `Cargo.lock`, `.cargo/config.toml`, and `crates/` from the root
workspace. Workspace inheritance (`version.workspace = true`) therefore resolves inside the installed package without
maintaining a second source workspace. Build output (`target/`) is excluded.

### Determinism constraints (non-negotiable design rules)

These constraints are defined by the deterministic scheduler and trace-testing specs:

1. **No ambient time or entropy.** Wall/monotonic time only via `lmao_core::Clock`; randomness only via
   `lmao_core::Entropy`. A sim run injects seeded impls and must get **bit-identical trace bytes** for the same
   `(build, seed, config)`.
2. **Zero heap allocations per event after warmup** (`tests/alloc_gate.rs` enforces with a counting global allocator).
   Growth = overflow chaining, never realloc.
3. **Overhead gates:** tracing on vs off ≤20% median throughput delta, ≤25% peak RSS, at a 10^6-event run
   (`benches/overhead.rs` harness; gate comparison TBD).
4. **Deterministic encoding:** sorted dictionaries, no HashMap-iteration-order or float-formatting leakage into emitted
   bytes.
5. **Tracer-agnostic queries:** the same selector must run against SQLite (the test sink, `defaultTraceDbPath()`, in
   parity) and in-process Arrow batches.

### TDD workflow

Red → green → mutate:

1. **Red:** the property tests in `crates/*/tests/properties.rs` marked `#[ignore = "TDD red: ..."]` are the acceptance
   criteria for the next implementation step (arena alloc/free, `SpanBuffer::append`, `convert_span_trees`). Un-ignore
   the one you're implementing; watch it fail.
2. **Green:** implement until `just proptest-heavy` passes (10k cases).
3. **Mutate:** `just mutants` — classify survivors per the kernel rule (equivalent / invalid / budget-timeout /
   unreached / oracle-gap). Remove the corresponding `exclude_re` entry in `mutants.toml` as each stub becomes real.

### Commands

```sh
cd packages/lmao
just test            # fast tier: unit + property tests (green suite)
just proptest-heavy  # heavy tier: 10k proptest cases, includes TDD-red ignored tests
just mutants         # mutation tier (cargo install cargo-mutants)
just wasm dev .cache/wasm-dev  # wasm32 ABI dev build (rustup target add wasm32-unknown-unknown)
just bench           # criterion harness for the overhead gates
just check           # cargo check + clippy, warnings denied
```

Without `just`: the same commands are spelled out in `justfile`, and `.cargo/config.toml` provides `cargo t`,
`cargo proptest-heavy`, `cargo wasm`. Under Nx the inferred targets are `cargo-test`, `cargo-lint`, `cargo-lint-cross`,
`mutation` and `bench`; `cargo-wasm` is declared here because whether this package ships a wasm artifact is a packaging
decision. `just wasm` takes the cargo profile and the output directory the `cargo-wasm` target passes it
(`dev .cache/wasm-dev`, or `release dist` for the shipped build), so prefer `nx run lmao:cargo-wasm`, which also caches
and restores the output.

### Port order

1. `lmao-arena` alloc/free (the property tests encode buddy conservation, reuse, and no-overlap).
2. `lmao-core` `SpanBuffer::append` + overflow chaining (alloc-gate test goes green).
3. `lmao-arrow` `convert_span_trees` (bit-identical serialization test goes green).
4. `lmao-macros` `define_log_schema!` (then re-include macros in `mutants.toml`).
5. `lmao-wasm` real bodies over linear memory; validate against the TS host's allocator tests in
   `src/lib/wasm/__tests__/`.
6. `lmao-query` Arrow scan backend; SQLite parity backend.

### Backlog (downstream consumers depend on these)

- **`lmao-inspect`** — a thin generic CLI over `lmao-query`: tail/follow Arrow segment dirs, run selectors and SQL,
  render tables, export `--json`/`--ndjson`. Reusable by cowshed, downstream consumers, and jcode; spec at
  `specs/lmao/04_inspect_cli.md`.
- **W3C `traceparent` interop** — the runtime adopts an inbound `TRACEPARENT` (env / carrier) at tracer init as the root
  span context, and stamps outbound `fetch`/HTTP requests with the current span's `traceparent`. This is what lets a
  first-party tool's traffic join the caller's trace end-to-end (cowshed's tier-1 gateway attribution depends on it —
  `specs/cowshed/13_telemetry.md`). Applies to both the TypeScript and Rust tracers; keep the wire format identical
  across them.

## Examples

Runnable with `bun run examples/<name>.ts`:

| Example                  | Shows                                                                  |
| ------------------------ | ---------------------------------------------------------------------- |
| `basic-usage.ts`         | Schema, feature flags, user context, fluent tags, child spans.         |
| `fluent-result-api.ts`   | `ok`/`err` with `.with()`/`.message()`, typed error codes, exceptions. |
| `chaining-showcase.ts`   | Tag/log fluent chaining patterns.                                      |
| `middleware-pattern.ts`  | Wrapping ops with cross-cutting behavior.                              |
| `library-integration.ts` | Composing op groups across packages with `.prefix()`/`.mapColumns()`.  |
| `complete-example.ts`    | An end-to-end request flow.                                            |
| `arrow-export.ts`        | Converting a trace to an Arrow table.                                  |

## License

MIT
