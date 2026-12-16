# ttsc TypeScript Transformer <a id="smoo/lmao!n/transformer"></a>

The LMAO TypeScript transformer performs compile-time rewrites that remove runtime dispatch and setup where static proof
is available. The optimizations below describe emitted code and runtime contracts; they do not imply an unmeasured
speedup.

The sole compiler implementation is the native ttsc/tsgo plugin in `packages/3-compiler/lmao-ttsc/plugin/driver/`. Bun
build and runtime hosts load that plugin through the package's `@ttsc/unplugin` adapters; there is no parallel
TypeScript compiler-API transformer. The plugin performs Promise-preserving fixed-arity span lowering, packed runtime
hints, global-vocabulary registration of literal log templates and span names, and the line, metadata, tag, log, and
result transformations. Its Go suite and Bun integration tests assert the transformed output, which is the contract for
emitted code.

Destructured-context rewriting (§3) rewrites a first parameter that destructures `span` into `__ctx`
(`packages/3-compiler/lmao-ttsc/plugin/driver/destructured.go`). `spanAutoN` is an internal, explicit runtime seam.
Automatic `ctx.span(...)` → `spanAutoN(...)` lowering is disabled because `span()`'s retry-aware envelope must not
silently degrade to a synchronous return (01c). Root `trace()` callsites keep the op's own result kind for the same
reason.

The global vocabulary ABI in §6.2 is the only representation of a literal log message: there is no Op-local template
table and no per-Op `u16` ID lane (§6.1). No performance improvement is claimed without the §6.2 benchmark gates.

## Bun integration

Install `@smoothbricks/lmao-ttsc` as a direct dependency. ttsc discovers its native descriptor from the package's
`ttsc.plugin` field; consumers do not register a second transformer implementation.

For `Bun.build`, use the package's adapter export:

```typescript
import ttsc from '@smoothbricks/lmao-ttsc/bun';

await Bun.build({
  entrypoints: ['src/index.ts'],
  outdir: 'dist',
  plugins: [ttsc()],
});
```

For Bun's runtime loader (`bun run` and `bun test`), register the same adapter once in `bunfig.toml`:

```toml
[test]
preload = ["@smoothbricks/lmao-ttsc/bun-register"]
```

Both entrypoints read the nearest TypeScript project and apply its configured and direct-dependency ttsc plugins. The
`./bun-register` export is intentionally marked as a package side effect; the build adapter itself is side-effect free.

## Plugin Packaging and Host <a id="smoo/lmao!n/transformer-plugin-host"></a>

The compiler host is the ttsc plugin protocol (upstream `samchon/ttsc`, tag `v0.28.1`). `@smoothbricks/lmao-ttsc` ships
the transform as Go source inside the npm package; the consumer's ttsc builds it from that source:

- **Discovery**: `package.json` carries the `ttsc.plugin` marker —
  `"ttsc": { "plugin": { "transform": "@smoothbricks/lmao-ttsc/ttsc-plugin" } }`
  (`packages/3-compiler/lmao-ttsc/package.json:30-34`).
- **Descriptor**: `plugin.cjs` is a CJS factory returning
  `{ name, source: path.resolve(context.dirname, 'plugin', 'driver'), stage: 'transform' }`
  (`packages/3-compiler/lmao-ttsc/plugin.cjs:17-22`). The `source` names the library package, which is what makes ttsc
  link the transform into a shared compiler host rather than spawn a second executable transform host.
- **Source and build**: `plugin/driver/` holds the Go transform and `plugin/host/` the standalone sidecar; `plugin/` is
  the Go module root. The consumer's ttsc compiles the library from source, cache-keyed by
  ttsc/tsgo/platform/Go-toolchain/source hash; the `go.work` it builds against is generated
  (`packages/4-devtools/nx-plugin/src/bin/smoo-nx-ttsc-go-work.ts`).
- **Checker access**: the plugin reads resolved types through the typescript-go shims — `GetTypeAtLocation` and
  `GetResolvedSignature` provenance checks (`packages/3-compiler/lmao-ttsc/plugin/driver/optimization.go:814-843`) — so
  every proof below is a checker proof, not a syntactic heuristic.
- **Conformance**: the output-asserting suite is ordinary `go test` beside the source
  (`packages/3-compiler/lmao-ttsc/plugin/driver/template_test.go`, `driver/tag_capability_test.go`, …). The running
  invariant is the transformed output those tests assert.

### Library Package plus Thin Main <a id="smoo/lmao!n/transformer-library-main"></a>

The plugin is a Go **library package plus a thin `main`**, not an independent executable transform host. Two independent
executable transform hosts cannot share one emit pass, and single-pass composition with sibling plugins (typia, the
toolchain optimization suite) is a hard packaging requirement. The library form — a non-`main` package registering via
`init()` → `driver.RegisterPlugin`, with a thin `main` beside it for standalone stock-ttsc use — is the split
`@ttsc/banner` ships (`banner/driver/banner.go` + `banner/plugin/main.go`). Emitted output and the `go test` suite are
unchanged by the split; only the registration seam differs.

`plugin/driver` is `package lmao`; its `init()` registers a plugin implementing `driver.ProgramPlugin`,
`driver.CheckingProgramPlugin`, and `driver.EmitTransformPlugin`
(`packages/3-compiler/lmao-ttsc/plugin/driver/lmao.go:56-152`). `ApplyProgram` and `CheckProgram` are strictly
read-only: both validate configuration, read `ctx.Env("NODE_ENV")`, and run whole-program LMAO analysis so diagnostics
(including `LMAO_MULTIPLE_DEFINE_MODULE`) fail closed without mutating `Program` parse trees. `ApplyProgram` caches the
finalized compilation for `EmitTransform`; `CheckProgram` discards it so resident check hosts never retain closed
`Program`s. AST rewriting runs per emitted file in `EmitTransform` via a non-mutating `EmitContext` `NodeVisitor` backed
by the per-emit `NodeFactory`. Every synthesized binding resolves to a plain deterministic identifier
(`generatedBindingName`, `plugin/driver/vocabulary_registration.go:88-100`) so bindings never collide with user
identifiers across emit contexts. `plugin/host` is the standalone sidecar — it imports the library for the registration
and dispatches `build`/`transform`/`check` to `utility.Run*`, the same host the linked build runs inside, so both lanes
emit the same bytes.

The tsconfig plugin entry accepts no plugin-specific keys. `validateEntryConfig` rejects any key beyond ttsc's
`transform`/`enabled` transport keys with `LMAO1010`, naming the lowest-sorting offender so the diagnostic does not
depend on Go's randomized map iteration (`packages/3-compiler/lmao-ttsc/plugin/driver/lmao.go:154-168`). The one
compile-time switch the transform reads, trace-level elision (§6.3), comes from the compile's `NODE_ENV`, not from the
entry.

### Composition with Sibling Emit Transforms <a id="smoo/lmao!n/transformer-sibling-composition"></a>

Because `ApplyProgram` and `CheckProgram` never mutate parse trees, pre-emit type checks and sibling emit transforms
(such as `typia`) always query the Checker against the untouched AST with valid source positions. During
`EmitTransform`:

- **Per-emit factory and isolated state**: every synthesized node is built from the call's `EmitContext` `NodeFactory`
  (with AOT SpanBuffer class expressions cloned into detached synthesized subtrees carrying `NodeFlagsSynthesized`), and
  mutable emit state (`processed`, `vocabularyBinding`, `spanBufferAotUsed`, active destructured calls) lives in a
  per-emit struct. Distinct `Program`s emit concurrently without races, both ESM and CommonJS module transforms compose
  cleanly, and repeated emits of the same `SourceFile` produce byte-identical output.
- **Preserving prior transforms**: statement inliners (`tag`, `log`, `result`) resolve every operand from the
  host-transformed statement (by `ec.MostOriginal` and structural slot lookup) and visit it through LMAO's own visitor,
  so sibling replacements and nested LMAO rewrites compose inside inlined blocks. Destructured-context rewriting reads
  residual binding elements from the visited parameter pattern, preserving sibling transforms inside default
  initializers and nested bindings.
- **Fail closed on reshaped ASTs**: if a prior transform reshapes a target call expression or parameter binding pattern
  out of the shape analysis proved, the rewrite declines that site rather than splicing pre-transform nodes back into
  the emitted tree.

## Design Philosophy <a id="smoo/lmao!n/transformer-philosophy"></a>

**User writes ergonomic code, transformer produces optimized code.**

The transformer enables two modes:

1. **With transformer**: Monomorphic call sites, direct method calls, zero runtime dispatch
2. **Without transformer**: Polymorphic fallback still works, just slower

This means the library is usable without the transformer (for quick prototyping, REPL usage, etc.) but production builds
should always use the transformer for optimal performance.

## Transformations <a id="smoo/lmao!n/transformer-transformations"></a>

### 1. Line Number Injection <a id="smoo/lmao!n/transformer-line-injection"></a>

Injects the 1-based source line as the first runtime argument when a span call can be lowered without changing
evaluation or Promise semantics. The line comes from `getLineNumber()` (`getLineAndCharacterOfPosition` + 1) and is also
reused by the log, result, and metadata rewrites.

```typescript
// User writes:
await ctx.span('fetch-user', fetchUserOp, userId);

// Stable, checker-proved Op:
await ctx.span1(
  42,
  $$lmaoVocabulary[0],
  fetchUserOp.callsitePlan.newCtx0(ctx),
  fetchUserOp.callsitePlan,
  fetchUserOp.fn,
  userId,
);
```

A dynamic or unstable Op expression that cannot be expanded exactly once remains on `span()` unchanged, so it does not
receive compile-time span-line injection. The line number in lowered calls flows directly to TypedArray writes; it is
never stored as a property on the context.

### 2. Monomorphic span() Rewriting <a id="smoo/lmao!n/transformer-span-rewrite"></a>

The span rewrite (`buildSpanRewrite`, `packages/3-compiler/lmao-ttsc/plugin/driver/lmao.go`) conservatively lowers
supported calls to the Promise-based `span0`–`span8` ABI. It requires at most eight trailing arguments, a stable
receiver (`identifier` or `this`) whose checker type is a proven LMAO context, and an op position that is one of exactly
two proven forms (`plugin/driver/optimization.go`, `opSpans`/`fnSpans`):

- a checker-proved `Op` represented by a stable identifier with LMAO declaration provenance. Its callsite plan and
  function are read from the Op: `op.callsitePlan` and `op.fn`.
- an inline arrow or function expression. A literal has no callsite plan of its own, so it inherits the RECEIVER's —
  `receiver._physicalLayoutPlan` — and is itself the function operand. That is what the runtime dispatcher does for a
  closure target: `resolveSpanTarget` falls back to `self._physicalLayoutPlan` when the target is not an Op
  (`packages/2-storage/lmao/src/lib/spanContext.ts:163-185`), and dispatches to the same `spanN`.

A receiver whose checker type is a SUBCLASS of a context type is not a proven context, so both forms decline it.

```typescript
// User writes:
await ctx.span('fetch-user', fetchUserOp, userId);

// Transformer outputs:
await ctx.span1(
  42,
  $$lmaoVocabulary[0],
  fetchUserOp.callsitePlan.newCtx0(ctx),
  fetchUserOp.callsitePlan,
  fetchUserOp.fn,
  userId,
);
```

```typescript
// User writes:
await ctx.span('validate', async (child) => child.ok(1), userId);

// Transformer outputs:
await ctx.span1(
  42,
  $$lmaoVocabulary[1],
  ctx._physicalLayoutPlan.newCtx0(ctx),
  ctx._physicalLayoutPlan,
  async (child) => child.ok(1),
  userId,
);
```

A checker-proven literal span name lowers its name operand to the registered vocabulary index `$$lmaoVocabulary[N]`
(§6.2). The member form registers the name at `plugin/driver/optimization.go:900-903` and lowers it at
`plugin/driver/lmao.go:418-421`; the re-rooted form (§3) follows the same rule. A dynamic span name is not registered
and keeps its string operand. The child context's source is exactly `callsitePlan.newCtx0(receiver)`: with no overrides
the plan's factory returns the receiver itself (`packages/2-storage/lmao/src/lib/physicalLayoutPlan.ts:139`), and
`_spanPre` builds the child `SpanContextClass` over it (`packages/2-storage/lmao/src/lib/spanContext.ts:1179-1216`). It
is not a copied or merged object. Because `spanN` remains Promise-based, the lowered call preserves the public `span()`
scheduling contract.

#### Evaluation and safety bailouts

The transformer never duplicates an unstable receiver or Op expression. Calls such as
`getCtx().span('name', getOp(), value)` remain byte-shape calls to the public variadic `span()` dispatcher: receiver and
Op are each evaluated once in source order, and the returned Promise retains its normal microtask boundary. Other
bailouts include a missing checker for an Op value, unproved receiver/Op types, more than eight trailing arguments, and
the override form `span(name, overrides, op, ...)` — whose second argument is an object literal and so is neither a
proven Op nor a closure. Every bailout preserves the public runtime path.

Automatic `spanAutoN` lowering is **not** considered safe merely because a call is directly awaited or returned from an
`async` function. Although both `Result` and `Promise<Result>` are await-compatible, returning a synchronous `Result`
changes the number/order of Promise-assimilation microtasks. Exact observable scheduling takes precedence over removing
Promise allocation.

#### Internal `spanAutoN` seam

The runtime exposes `spanAuto0`–`spanAuto8` as an internal/explicit ABI returning `Result | Promise<Result>`.
`_spanAutoPre` performs `Object.create(this)`, passes that exact inherited child to `_spanPre`, and invokes the Op once
on the initial path. A genuine `Ok`/`Err` terminal result with no retry requirement is finalized and returned
synchronously. All other values—including custom thenables—transfer to the async helper and are assimilated once; a
retryable error also transfers to that helper. The helper awaits the first value, applies the normal retry policy
(re-invoking only for an actual retry), records retry and terminal rows, and ends tracing exactly once. Throws and
rejections use the normal span-exception path. This ABI is not emitted automatically from public `span()`.

#### Packed runtime hint, structured compile metadata, and specialized setup

For checker-proved LMAO calls, the transformer computes a packed unsigned 32-bit runtime hint and emits it inside the
structured `OpCompileMetadata` ABI. `defineOp(...)` must have result type `Op<...>`/symbol `Op`, and `defineOps(...)`
must have result type `OpGroup<...>`/symbol `OpGroup`; the resolved call declaration must come from LMAO. Same-named
unrelated functions and calls without checker-backed LMAO declaration provenance receive no compile metadata.

| Bits     | Meaning                                                                        |
| -------- | ------------------------------------------------------------------------------ |
| `0..15`  | initial row capacity (`0` means adaptive/unspecified)                          |
| `16..22` | required `tag`, `log`, `ff`, nested-span, result, scope, and deps capabilities |
| `23`     | analysis-valid marker                                                          |
| `24..31` | reserved; any set bit invalidates the hint                                     |

Analysis starts capacity at two reserved rows (span start/tags and terminal result), then adds one for each statically
encountered direct `ctx.log.info/debug/warn/error/trace(...)`. A loop makes capacity unknown and encodes zero while
still retaining safely proven capability bits. Capacity overflow beyond `0xffff` also becomes unknown. At runtime, a
nonzero analyzed capacity is clamped to a minimum of two; zero uses the normal adaptive capacity.

Capability analysis is closed-world. It accepts only direct, recognized forms: calls through `tag`/known log methods,
`ff(...)` or `ff.flag(...)`, direct `span`/`spanSync`/`ok`/`err`/`blocked`/`setScope` calls, property access through
`scope` or `deps`, and reads of `spanName`, which need no capability. It emits hint `0` if the first parameter is not a
simple identifier, the context escapes or is used as a value, access is computed/unknown, a nested function is entered,
or another use cannot be proven safe. A callback whose first parameter is destructured is therefore conservatively
hinted as `0`, and stays hinted `0` after §3 rewrites it: hint analysis reads the callback as written, so the hint does
not depend on the rewrite. Its span calls do lower.

`defineOp` is annotated only when no fourth argument already exists. Its fourth argument is
`{ runtimeHint, eagerColumns }`; the third argument carries the injected source metadata (§5), or `undefined` when no
metadata is injected. `defineOps` is annotated only when called with a single object literal; its second argument is a
property-keyed map of the same structured metadata. The map includes inline arrow functions, function expressions, and
method declarations, keyed by literal property name. Shorthand properties and property assignments containing an
existing Op identifier/expression are omitted rather than assigned empty metadata; an analyzable inline callback that
fails closed-world hint analysis keeps its own key with `runtimeHint: 0`. The runtime normalizes the fields and installs
`runtimeHint` on the Op.

`eagerColumns` lists, sorted, the schema columns the callback writes on every path: the columns written by
checker-proved `tag`, `log`, and result chains on its context parameter, intersected across every path that returns or
falls through. The field is omitted when the set is empty or any write cannot be proved. At `defineOp`, the runtime
resolves the names against the Op's log schema (`resolveEagerColumns`, which throws on an unknown name) and selects a
span buffer class that preallocates those columns, so their first write binds no storage lazily.

Hint analysis reads the original callback as written; it does not depend on any body rewrite.

`_spanPre` trusts specialization only when the value is an in-range integer, bit 23 is set, and reserved bits are clear.
Otherwise it installs the full context surface. A valid hint constructs only the required own properties. Logger setup
is shared by `log`, `ff`, and scope; `ff` binds via `forContext(ctx)` to the **exact inherited child**, not a copied
context. Unused capabilities remain inherited or absent rather than being eagerly allocated, while `_buffer`, `_schema`,
and `_logBinding` are always rebound to the child span.

### 3. Destructured Context Rewriting <a id="smoo/lmao!n/transformer-destructured-context"></a>

The destructured-context pass (`packages/3-compiler/lmao-ttsc/plugin/driver/destructured.go`) replaces a first parameter
that destructures `span` with `__ctx`, rebinds the remaining properties as the first body statement, and re-roots each
bare `span(...)` onto `__ctx` so the §2 lowering applies. The pass decides only the receiver; `buildSpanRewrite` still
emits the call, so there is exactly one span lowering in the transform and the two forms cannot drift.

A parameter qualifies when its CHECKER TYPE is a proven LMAO context — not when the literal is passed to a particular
callee. That is stronger than an `op`/`defineOp`/`defineOps` whitelist: it cannot admit a same-named foreign function,
and it admits a proven context a whitelist would miss. Other destructured properties keep their aliases, defaults,
nested bindings, and any prior sibling transforms inside them, because the residual binding pattern is rebuilt from the
visited parameter pattern minus `span`. Any optional call (`span?.(...)`) declines the entire function literal so the
`span` binding stays intact and is never left unbound.

```typescript
// User writes:
op(async ({ span, log }, userId) => {
  await span('fetch', fetchUserOp, userId);
});

// Transformer outputs, for a stable, checker-proved Op:
op(async (__ctx, userId) => {
  const { log } = __ctx;
  await __ctx.span1(
    42,
    $$lmaoVocabulary[0],
    fetchUserOp.callsitePlan.newCtx0(__ctx),
    fetchUserOp.callsitePlan,
    fetchUserOp.fn,
    userId,
  );
});
```

The whole function is left unchanged if any of these hold. The preflight is all-or-nothing because a partial rewrite
would change destructuring semantics:

- `span` occurs anywhere other than as the CALLEE of a call — passed as a value, aliased to a local, returned, or
  re-declared in an inner scope. Shadowing needs no separate rule: a re-declaration's own identifier is not a callee.
- a rest binding is present. Removing `span` from the pattern would silently move it INTO the rest object.
- the `span` binding has a default or is a nested pattern, or the context parameter itself has a default or is a rest
  parameter.
- `__ctx` already occurs anywhere in the function.
- any bare `span(...)` call fails the §2 proof — more than eight trailing arguments, or an op position that is neither a
  checker-proved `Op` identifier nor an inline closure.
- no `span` binding exists.

Soundness of the re-rooting: the runtime installs `span` as an own property holding a closure over `self`, never over
`this` (`packages/2-storage/lmao/src/lib/spanContext.ts:895-1047`), so a callee-position `span(a, b)` is exactly
`ctx.span(a, b)`.

A concise arrow body is converted to a block with an explicit `return` only when a rebinding statement must be
prepended; with no residual properties the body stays concise. Only a destructured PARAMETER is rewritten — a body-level
`const { span } = ctx` is left alone.

A re-rooted call follows the §2 span-name rule: a checker-proven literal name lowers its name operand to the registered
vocabulary index. The `spanN` name operand is typed `string | number`, so the runtime accepts either operand form.

### 4. `with()` Bulk Setter Unrolling <a id="smoo/lmao!n/transformer-tag-chain-inline"></a>

The `ctx.tag` chain inliner (`packages/3-compiler/lmao-ttsc/plugin/driver/taginline.go`) transforms tag setter chains —
including the `with()` bulk setter — into **direct columnar buffer writes** (not chained setter calls). It only fires in
**statement context** (an `ExpressionStatement` whose expression is a `ctx.tag…` chain); a tag chain assigned to a
variable is left alone.

```typescript
// User writes:
ctx.tag.with({ userId: 'user-123', requestId: 'req-456' });

// Transformer outputs (a block of direct null-bitmap + value-array writes per field):
{
  ctx._buffer.userId_nulls[0] |= 1;
  ctx._buffer.userId_values[0] = 'user-123';
  ctx._buffer.requestId_nulls[0] |= 1;
  ctx._buffer.requestId_values[0] = 'req-456';
}
```

The same lowering applies to plain setter chains (`ctx.tag.operation('SELECT').userId('user-123')`) and to single calls.
With the checker and a known tag schema, boolean fields use bit-packed `|= 1` / `&= ~1` writes and enum fields map to
their sorted-order index via a switch IIFE; non-literal arguments are wrapped in a
`const $$vN = expr; if ($$vN != null) { … }` null check (`taginline.go:262` and the write generators around it).

**Decline rules** (the entire chain stays untouched so runtime setters execute every member and the Op keeps
`runtimeHintTag`):

- Any optional chaining (`?.`) along the chain declines inlining so nullish short-circuiting is preserved.
- Any `with(...)` call whose argument is not an object literal, or whose object literal contains shorthand properties,
  spread elements, computed property names, getters/setters, or methods, declines inlining of the whole chain so runtime
  `.with(...)` writes every member.

**Benefits**:

- Eliminates the object allocation for the `{...}` literal and any intermediate fluent-builder objects.
- Eliminates `Object.keys()` iteration at runtime — each field is a direct, monomorphic TypedArray write.
- Null/eager handling is resolved at compile time from the schema.

### 5. Metadata Injection <a id="smoo/lmao!n/transformer-metadata-inject"></a>

Injects per-Op source metadata from build context as the third argument of each `defineOp` call. The runtime takes this
argument as `metadata?: Partial<OpMetadata>` and builds the Op's `OpMetadata` from it; a call that already has a third
argument keeps it:

```typescript
// User writes:
const fetchUser = defineOp('fetchUser', async (ctx, id: string) => ctx.ok(await load(id)));

// Transformer outputs (snake_case keys, the defineOp call's own line):
const fetchUser = defineOp(
  'fetchUser',
  async (ctx, id: string) => ctx.ok(await load(id)),
  {
    package_name: '@mycompany/my-package',
    package_file: 'src/modules/users.ts',
    git_sha: 'abc123def',
    line: 12,
  },
  { runtimeHint: /* packed value */ }
);
```

**Metadata sources** (`nearestPackage` + `gitLastCommit`, `plugin/driver/lmao.go`):

- `package_name`: `name` from the nearest `package.json` (walking up); `'unknown'` if none.
- `package_file`: path of the source file relative to that package dir (basename fallback).
- `git_sha`: `git rev-list -1 HEAD -- <file>`; `'unknown'` if git is unavailable.
- `line`: the 1-based line of the `defineOp` call.

The metadata is per Op; there is no module-level or `defineOpContext`-level metadata key. Without the transformer,
`defineOp` derives the same fields from the call stack (`extractMetadataFromStack`). The snake_case key names match the
runtime/Arrow contract (`smoo/lmao!n/arrow-table-module-id`) and the `01l §metadata-injection` consumer contract.

### 6. Log Line Number Injection <a id="smoo/lmao!n/transformer-log-line"></a>

Appends `.line(N)` to log calls (and to `ctx.ok()`/`ctx.err()` result calls) for source mapping:

```typescript
// User writes:
log.info('Processing user');
log.warn('Rate limit approaching');

// Transformer outputs:
log.info('Processing user').line(42);
log.warn('Rate limit approaching').line(43);
```

The transform finds the log method call inside a chain (`findLogInline`, `plugin/driver/loginline.go:182`), marks the
chain processed, and inserts `.line(N)` immediately after the log method — preserving any trailing fluent calls
(`ctx.log.info('msg').userId('123')` → `ctx.log.info('msg').line(N).userId('123')`). It is a no-op if `.line(...)` is
already present. The recognised methods are `info`/`debug`/`warn`/`error`/`trace`.

The same `.line(N)` insertion applies to the **result chain** `ctx.ok(...)` / `ctx.err(...)` / `ctx.blocked(...)` and
non-inlined log entries through `buildEntryLine` (`plugin/driver/lmao.go:938`), rewriting each matched entry at its own
node on post-order ascent so trailing fluent calls — including chained log entries such as `ctx.log.info('a').warn('b')`
— wrap the lowered entry and respect per-entry explicit `.line(...)`:

```typescript
// User writes:
return ctx.ok(user).with({ userId: user.id }).message('Created');

// Transformer outputs:
return ctx.ok(user).line(42).with({ userId: user.id }).message('Created');
```

Line injection is checker-proved rather than receiver-blind: the collect phase records each `.ok(...)`, `.err(...)`, and
`.blocked(...)` receiver the checker proves to be an LMAO context, and each `.info(...)` / `.debug(...)` / `.warn(...)`
/ `.error(...)` / `.trace(...)` receiver the checker proves to be a `SpanLogger`. Unrelated receivers (such as
`assert.ok(...)` or non-LMAO loggers) and optional-chaining expressions (`?.`) are left untouched so nullish
short-circuiting and foreign APIs are never altered. Optional-chained log calls also decline static template
registration in `logTemplateOf`, so Op analysis counts them as dynamic rows and never emits a `"static-only"` plan
alongside raw calls. `ctx.blocked(...)` is otherwise a result chain for the row-1 inline and for `eagerColumns`.

#### 6.1 One static-message representation

Literal log text and literal span names are registered in the global vocabulary of §6.2, and a row stores the dense
vocabulary index. The global-vocabulary cutover removes the Op-local template table and per-Op `u16` ID lane: every
compiler and runtime caller migrates to the versioned global registration ABI, with no alias or dual-write shim. The
examples in §6.2 are normative.

#### 6.2 Checker-semantic structured vocabulary ABI

##### Recognition and level policy

Recognition is semantic, not tied to the spelling `ctx.log`. The checker must resolve the invoked member and prove both
that its receiver is LMAO `SpanLogger`/`GeneratedSpanLogger` and that the method declaration has LMAO provenance. This
covers typed aliases, parameters, imported helper-owned logger values, and property paths in application and library
source. It excludes same-named methods on unrelated types, `any`/`unknown`, unproved unions, shadowed implementations,
and computed dynamic member names. Recognition applies to all typed LMAO logger callsites in the compilation, not only
calls lexically inside an inline Op.

The source contract classifies callsites independently of the physical buffer family:

- `static`: literal text with no fields;
- `structured`: literal text plus a second **object-literal** fields argument; and
- `dynamic`: a raw runtime string reference, permitted only for `debug`/`trace` and never registered.

Operational `info`/`warn`/`error` text must be a string literal or no-substitution template literal. Interpolation,
concatenation, dynamic text, spread properties, computed keys, getters, methods, and non-object field bags are compile
errors. A structured template uses `{fieldName}`; `{{` and `}}` escape literal braces. The `LOG_TEMPLATE` record text is
the literal exactly as written, escapes included; the transformer validates the escapes and collects placeholders but
does not decode them, and readers decode `{{`/`}}` only when rendering. Placeholder names and object-literal keys form
the same duplicate-free set, and each key resolves to a schema column represented canonically as `{name,column}`.
Literal `debug`/`trace` calls follow the same `static`/`structured` rules; a referenced runtime string stays `dynamic`,
while avoidable interpolation/concatenation is rejected.

The physical term `mixed` is reserved for a buffer family carrying both numeric vocabulary and dynamic raw-string lanes;
it is not a callsite class, record mode, or `kindTags` value. `kindTags` describes entry semantics only.

Checker-proven literal trace/span names are also registered records of kind `SPAN_NAME`. This applies wherever the
transformer already proves the LMAO span/trace API and literal name without changing evaluation or Promise semantics. A
dynamic span name remains on the ordinary dynamic string lane.

```typescript
// Source: the checker proves `log` and `ctx` are LMAO values.
function record(log: SpanLogger, ctx: OpContext, user: User, elapsedMs: number) {
  log.info('loaded {userId} in {elapsedMs}ms', {
    userId: user.id,
    elapsedMs,
  });
  log.info('literal braces: {{ok}}');
  log.debug(debugMessage); // allowed dynamic debug lane
  return ctx.span('load-user', loadUserOp, user.id); // registered SPAN_NAME
}

// Rejected:
log.warn(`loaded ${user.id}`); // LMAO_DYNAMIC_OPERATIONAL_TEXT
log.info('loaded {userId}', fields); // LMAO_FIELDS_NOT_OBJECT_LITERAL
log.trace(`state=${state}`); // LMAO_AVOIDABLE_INTERPOLATION
```

The compiler lowers the object literal; it is not materialized at runtime. The registration snippet below is emitted
JavaScript, not typed TypeScript. Its side-effect import guarantees that ESM evaluates the LMAO installer before this
module calls the Symbol callback:

```javascript
import '@smoothbricks/lmao/vocabulary/register/v1';

const REGISTER_VOCABULARY = Symbol.for('@smoothbricks/lmao/vocabulary/register/v1');
const $$lmaoVocabulary = globalThis[REGISTER_VOCABULARY]({
  schemaVersion: 1,
  idAlgorithm: 'sha256-32-v1',
  contentHash: $$contentHash,
  ids: new Uint32Array($$ids),
  kindTags: new Uint8Array([1, 1, 2]),
  utf8: new Uint8Array($$canonicalUtf8),
  offsets: new Int32Array($$recordOffsets),
});

// Warmed callsites: direct dense-index loads, fixed arity, no object or lookup dispatch.
const $$field0 = user.id;
const $$field1 = elapsedMs;
log._infoStructured2($$lmaoVocabulary[0], 42, $$field0, $$field1);
log._infoTemplate($$lmaoVocabulary[1]).line(43);
log.debug(debugMessage);
return ctx.span1(
  44,
  $$lmaoVocabulary[2],
  loadUserOp.callsitePlan.newCtx0(ctx),
  loadUserOp.callsitePlan,
  loadUserOp.fn,
  user.id,
);
```

The span call shown above is Promise-based exactly like `span1`; its numeric name argument is the dense `SPAN_NAME`
index. A dynamic name lowers to the same `spanN` call and keeps its string operand. Literal and dynamic names must
decode identically and retain the public Promise/microtask schedule.

The private write seams may instead be compiler-emitted direct stores, but they preserve observable order and allocation
behavior: fixed monomorphic stores for registered warmed writes and no object, array, rest-argument, or interpolated-
string allocation. Dense index `0` is valid; nullable rows use a validity bitmap, never an index sentinel.

##### Vocabulary fragment and library-without-source contract

The runtime type contract is separate from the emitted JavaScript above:

```typescript
type VocabularyFragmentV1 = {
  readonly schemaVersion: 1;
  readonly idAlgorithm: 'sha256-32-v1';
  readonly contentHash: string;
  readonly ids: Uint32Array;
  readonly kindTags: Uint8Array;
  readonly utf8: Uint8Array;
  readonly offsets: Int32Array;
};
type VocabularyBinding = Uint32Array;
type RegisterVocabularyV1 = (fragment: VocabularyFragmentV1) => VocabularyBinding;
```

For `N = ids.length`, `kindTags.length` and the returned `VocabularyBinding.length` are exactly `N`, while
`offsets.length` is exactly `N + 1`. `offsets[0]` is zero, `offsets[N]` equals `utf8.length`, and offsets are monotonic
and in range. Record `i` is `utf8.subarray(offsets[i], offsets[i + 1])` with exact bytes:

```text
u32le textLen | text UTF8 | u16le fieldCount |
repeated(u16le nameLen | name UTF8 | u16le columnLen | column UTF8)
```

`kindTags[i]` is `1` (`LOG_TEMPLATE`) or `2` (`SPAN_NAME`); these are semantic entry kinds, not
`static`/`structured`/`dynamic` or physical `mixed`. `ids[i]` is the first 32 bits, interpreted big-endian, of
`SHA-256(kindTag || recordBytes)`. `contentHash` is lowercase SHA-256 hex of this canonical byte stream:

```text
u8 schemaVersion |
u16le algorithmLen | idAlgorithm UTF8 |
u32le ids.length | repeated(u32le id) |
u32le kindTags.length | kindTags bytes |
u32le utf8.length | utf8 bytes |
u32le offsets.length | repeated(i32le offset)
```

Thus numeric array elements have explicit little-endian serialization independent of host typed-array byte order. The
callback validates all lengths, integer ranges, tags, UTF-8, record grammar, IDs, and hash before publishing a binding.

Every emitted JavaScript library file or independently loaded chunk imports the LMAO registration installer as a
side-effect dependency, obtains the shared Symbol with `Symbol.for('@smoothbricks/lmao/vocabulary/register/v1')`, and
self-registers its typed-array fragment during module evaluation. ESM dependency order installs the callback first. The
chunk closes over the returned binding; consumers need neither its TypeScript source/checker graph nor a second
transform. Bundling must retain installer/registration side effects and pair each callsite with its binding; it may
merge byte-identical fragments or remove entries whose callsites are tree-shaken.

The callback validates and copies/merges inputs into a runtime-owned immutable dictionary generation. New fragments
append unseen values in registration order; dense indices are deliberately not sorted or canonical. Existing bindings
remain prefix-valid forever, and each immutable generation is exactly its predecessor plus appended values. Later
mutation of compiler-emitted arrays or later registration cannot mutate a live generation.

A strict optimized build diagnoses an unavailable/incompatible ABI, and direct loading of incompatible emitted code
fails at startup rather than guessing an index. There is no warmed registration check or method dispatch: a callsite
reads `$$lmaoVocabulary[fragmentLocalOrdinal]` directly. Every dense index, including zero, is valid; nullability uses
the row validity bitmap.

Registration contributes the vocabulary portion of the startup-versioned `PhysicalLayoutPlan`, whose offsets, widths,
alignment, and chunk policy are immutable once live. `VocabularyBinding` maps fragment-local ordinals to dense indices.
An `ArrowLease` pins the span topology, JS-heap chunks, and dictionary generation used by a batch until explicit release
after flush consumption; WASM-backed columns are copied, so a lease never pins a WASM epoch.

An id is a 32-bit hash of its record, not a unique key: two distinct records can share one, and a collision is never
fatal. Registration keeps every registered record in a table keyed by id and probes it deterministically: it walks the
records already filed under the id and compares `(kindTag, recordBytes)` with each. An equal record reuses that record's
dense index, which makes registration idempotent for byte-identical fragments and deduplicates equal records; a record
no entry equals is appended, even when its id is taken. The transformer's whole-program catalog follows the same rule,
so a collision between two records of one compilation is not an error either. Which record a dense index decodes to
depends only on its bytes, never on which colliding record registered first. Reusing `contentHash` for another canonical
fragment is fatal before the fragment is writable. Ids and content bytes—not dense indices—provide deterministic
identity and semantic checksums across registration orders. Cross-process dense-index stability is not promised; decoded
values and schema semantics remain deterministic.

##### Diagnostics, fallback, and evaluation order

Policy violations are diagnostics, not silent raw-message bailouts:

| Diagnostic                        | Condition                                                                    |
| --------------------------------- | ---------------------------------------------------------------------------- |
| `LMAO_DYNAMIC_OPERATIONAL_TEXT`   | dynamic/interpolated/concatenated `info`, `warn`, or `error` text            |
| `LMAO_AVOIDABLE_INTERPOLATION`    | interpolated/concatenated `debug` or `trace` text                            |
| `LMAO_FIELDS_NOT_OBJECT_LITERAL`  | fields are not a plain literal or use spread/computed/accessor/method syntax |
| `LMAO_PLACEHOLDER_MISMATCH`       | missing, extra, duplicate, malformed, or unresolved placeholder/field        |
| `LMAO_LOGGER_PROOF_REQUIRED`      | strict optimized build cannot prove an apparent LMAO logger call             |
| `LMAO_VOCABULARY_ABI_UNAVAILABLE` | emitted chunk cannot use callback ABI version 1                              |
| `LMAO_TRACE_NOT_STATEMENT`        | a trace call is not a whole statement of its own (§6.3)                      |

An unrelated or genuinely unproved logger call is left byte-shape unchanged; the transformer must not guess. A typed
LMAO call violating the level/template contract must not silently fall back, because that would make vocabulary coverage
depend on optimizer success. A supported structured call exceeding a private fixed-arity seam may use the correct
overflow/slow path, but remains registered and diagnostic-free.

The transform preserves JavaScript evaluation exactly. It evaluates the receiver first, then arguments left-to-right;
each field initializer is evaluated once in source property order. Generated temporaries precede direct stores only as
needed to retain that order. Throws, getters reached by field value expressions, and side effects occur at the same
point relative to the call as in source. Registration occurs at module evaluation and may not move callsite field
expressions to startup. These rules do not relax §2: public `span()` lowering remains Promise-based, and no vocabulary
optimization may select `spanAutoN` or change Promise-assimilation/microtask turns.

##### Authoritative benchmark gates

The global vocabulary path is accepted by repo-standard Mitata scenarios that compare `plugin-off` and the
global-vocabulary variants with a position-balanced schedule in independent order-reversed processes. Every run emits
machine-readable raw samples, semantic checksums, p50/p95/p99/p99.9, and allocation/GC metadata when the host exposes
it. A checksum mismatch, decode difference, or evaluation-order difference is an unconditional fail.

Semantic acceptance covers `static` log templates, `structured` fields and brace escaping, dynamic debug/trace text,
literal `SPAN_NAME` registration, and dynamic span-name fallback. It verifies binding length/append-only prefix
stability, dense index zero with validity-based nulls, exact record bytes/hashes, decoded Arrow values, and unchanged
span Promise/microtask observations under at least two reversed registration orders.

Results are reported separately for `startup`, `span setup`, `warmed entry write`, `overflow/slow path`, and `flush`;
one phase may not amortize or hide another. The warmed registered entry path must demonstrate zero allocations, fixed
monomorphic stores, and at least a 10% p50 improvement over `plugin-off` without a greater than 3% regression at any
reported tail percentile. Overflow must remain bounded and correct without a greater than 3% p99.9 regression. Flush
must show few or no allocations and reuse the startup `PhysicalLayoutPlan`, dense Arrow vocabulary, and `ArrowLease`; it
must not regress a reported percentile by more than 3%. Startup and span setup are explicit costs and must not regress
by more than 3% unless the commit message names and justifies the trade. A change that fails a gate does not land, and
no zero-overhead claim is made without a passing run.

#### 6.3 Trace level compiles away in production <a id="smoo/lmao!n/transformer-trace-elision"></a>

The trace level is the zero-production-cost diagnostic level. Spans and every other level are production: they run the
same in every build. A trace entry is a statement of its own: a `trace(...)` call on a checker-proved LMAO logger (§6.2
recognition), optionally followed by the entry's own fluent setters, standing as an expression statement in any
statement position:

```typescript
ctx.log.trace('cache warm no-op').reason('already warm');
if (stale) ctx.log.trace('refresh skipped');
```

The compile's `NODE_ENV` selects the mode. With `NODE_ENV=test`, which `bun test` and Vitest set before any transform
runs, trace statements are kept and lower like any other level (§6, §6.2), so trace-claim tests over
`@smoothbricks/lmao/testing` count them. Any other value, unset included, is a production compile: the transformer
removes each trace statement whole, the call, its setters and every argument expression, so none of them is evaluated,
no vocabulary record is registered for its template, and no Op capacity or runtime hint counts its row. A statement list
loses the statement; a single-statement slot (an `if` branch, a loop body, a label) takes an empty statement, so the
surrounding code, a condition included, still runs. A trace entry's arguments therefore carry no effect the program
relies on.

There is no runtime switch and no plugin-entry key: ttsc hands its compiler the host process's environment, so a test
runner gets the kept mode without per-project setup. The plugin reads `NODE_ENV` through ttsc's tracked accessor
(`ctx.Env`), which records the read at its read site as a compile input, as a macro's tracked reads are (Rust's
`proc_macro::tracked_env::var`, cargo's `rerun-if-env-changed`, Racket's `register-external-file`), so ttsc's own caches
prove reuse against the recorded value and no tool names the variable. A task cache outlives processes and hashes before
a task runs, so it keys on the package's declaration: `@smoothbricks/lmao-ttsc` declares
`"smoo": { "compileEnv": ["NODE_ENV"] }`, which `@smoothbricks/nx-plugin` turns into `{ "env": "NODE_ENV" }` inputs on
the targets it infers for every direct dependent.

A trace call anywhere else is `LMAO_TRACE_NOT_STATEMENT` in both modes: an initializer, argument, operand, return value
or concise arrow body; a trace chained onto another entry (`log.info('a').trace('b')`) or followed by another log-level
call or by a call that is not the entry's own; and `.trace` read without a call. A production compile cannot remove a
value something consumes, and keeping it would ship trace cost the test compile never flagged. The §6.2 level/template
policy holds for trace statements in both modes, so a production compile rejects what the test compile rejects.

## V8 Optimization Impact <a id="smoo/lmao!n/transformer-v8-impact"></a>

| Transformation                     | Without Transformer                                                | With Transformer                                                                              |
| ---------------------------------- | ------------------------------------------------------------------ | --------------------------------------------------------------------------------------------- |
| Stable proven Op span              | Public variadic Promise dispatcher                                 | Promise-based fixed `span0`–`span8` ABI                                                       |
| Dynamic/unstable Op span           | Public variadic Promise dispatcher                                 | Unchanged public dispatcher; single evaluation preserved                                      |
| Inline-closure span                | Public variadic Promise dispatcher                                 | Promise-based fixed `span0`–`span8` ABI on the receiver's `_physicalLayoutPlan`               |
| Explicit internal `spanAutoN`      | Not applicable                                                     | Sync `Ok`/`Err` terminal or Promise retry/thenable fallback; never automatic                  |
| `with()` bulk setter               | Object allocation + iteration                                      | Direct columnar buffer writes                                                                 |
| Destructured `span`                | Closure-bound public dispatcher                                    | `__ctx` parameter plus the same fixed-arity lowering; residual properties rebound in the body |
| Op setup                           | Full context setup, adaptive capacity                              | Structured compile metadata with packed hint and eager columns when analysis is valid         |
| Literal Op log message             | Per-Op `u16` message ID per row; strings decode at cold conversion | Stable message `u32` id in a stable fragment bound to a process-dense Arrow index             |
| Structured operational log         | Runtime object/string work or raw API                              | Checker-proved literal template and fixed-arity field stores                                  |
| Dynamic debug/trace message        | Raw string row                                                     | Preserved dynamic lane; avoidable interpolation is diagnostic `LMAO_AVOIDABLE_INTERPOLATION`  |
| Dynamic/ineligible operational log | Raw string row                                                     | Raw fallback for unproved calls; proved-LMAO policy violations are diagnostics                |
| Line numbers                       | Runtime fallback/absent                                            | Compile-time injection on lowered calls                                                       |
| Metadata                           | Manual or missing                                                  | Auto-injected                                                                                 |

These are structural properties of emitted code. Performance claims require a benchmark for the target runtime and
workload.

## Implementation Notes <a id="smoo/lmao!n/transformer-impl-notes"></a>

### Detecting Op vs Function <a id="smoo/lmao!n/transformer-detect-op"></a>

The transformer uses the checker to prove the LMAO context receiver and the op position. A proven Op is lowered to
Promise-based `spanN` only when the Op is a stable identifier, so reading its `callsitePlan` and `fn` cannot repeat a
dynamic expression. An inline arrow or function expression lowers too, taking its plan from the proven receiver instead
of the target. Dynamic Op expressions and unproved types remain on `span()`; `spanAutoN` is never selected
automatically.

### Synthetic Variable Naming <a id="smoo/lmao!n/transformer-synthetic-naming"></a>

Destructured-context rewriting (§3) emits `__ctx` only after proving that name does not occur in the function; the
rewrite is skipped on collision. The tag-chain inliner uses `$$vN` temporaries (`taginline.go:262`) for non-literal tag
values.

### Source Maps <a id="smoo/lmao!n/transformer-source-maps"></a>

The native plugin constructs replacement AST nodes through tsgo's shim factory inside ttsc's emit transform. That keeps
all rewriting in the compiler's normal emit pipeline instead of text-splicing JavaScript. Synthesized direct-write
blocks do not inherit unrelated source comments.

Source-map preservation is verified by a dedicated pass (node `smoo/lmao!n/transformer-source-maps`).

## Fallback Behavior <a id="smoo/lmao!n/transformer-fallback"></a>

Without proof—or without the transformer—everything stays correct through the public API:

- `span()` always returns `Promise<Result<...>>`. It parses the optional line/override forms, resolves Op versus
  function, creates `_newCtx0()`/`_newCtx1()`, and dispatches to Promise-based `span0`–`span8`.
- Stable proven Ops may lower directly to the same Promise-based `spanN` methods. Inline functions and dynamic Op
  expressions remain on `span()` to preserve single evaluation and Promise scheduling.
- `spanAutoN` is an internal/explicit `Result | Promise<Result>` runtime seam and is not an automatic public-call
  replacement, even in direct await or async-return positions.
- `with()` and tag setters iterate through generated fluent builders rather than direct inlined writes.
- Runtime line/metadata fallbacks continue to apply when compile-time injection is absent.
- Vocabulary registration applies only to proved calls: dynamic and unproved calls write the raw message, and every
  public and Arrow read of a registered row decodes to the exact source literal.
- Proved structured calls use the registered writer. Unsupported unrelated calls retain the public raw API, while typed
  LMAO policy violations are compile diagnostics rather than runtime fallbacks. A precompiled library or chunk without
  source is correct through its own version-1 fragment registration.

Both the transformer-lowered path and the polymorphic fallback end up calling the same monomorphic `spanN` methods; the
transformer only skips runtime argument parsing.

## Related Specs <a id="smoo/lmao!n/transformer-related"></a>

- [Entry Types and Logging Primitives](./01h_entry_types_and_logging_primitives.md) - `with()` bulk setter
- [Op Context Pattern](./01l_op_context_pattern.md) - Metadata injection, `span()` overloads
- [Context Flow](./01c_context_flow_and_op_wrappers.md) - Line number flow to TypedArrays
- [Trace Logging System](./01_trace_logging_system.md) - the transformer-overview sections (line-number injection,
  monomorphic call sites, context destructuring)
