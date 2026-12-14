# Span Identity <a id="smoo/lmao!n/span-identity"></a>

> **Part of [Columnar Buffer Architecture](./01b_columnar_buffer_architecture.md)**
>
> This document covers span identification: how spans are uniquely identified across distributed systems. For memory
> layout details, see [SpanBuffer Memory Layout](./01b5_spanbuffer_memory_layout.md).

## Span Definition

> **A span represents a unit of work within a single thread of execution.**

This definition is the foundation of LMAO's span identification design. Unlike OpenTelemetry which defines a span as
simply a "unit of work" with random 64-bit IDs, LMAO explicitly ties spans to their thread of execution.

### Comparison to OpenTelemetry

| Aspect              | OpenTelemetry                | LMAO                                               |
| ------------------- | ---------------------------- | -------------------------------------------------- |
| **Span Definition** | "Unit of work"               | "Unit of work within a single thread of execution" |
| **Span ID**         | Random 64-bit                | `(thread_id, span_id)` composite                   |
| **Generation**      | Crypto random per span       | `thread_id` once per thread, `span_id++` per span  |
| **Hot Path Cost**   | Random generation + BigInt   | Simple `i++` increment                             |
| **Thread Concept**  | None (spans are independent) | Explicit (spans belong to threads)                 |
| **Timeline View**   | Requires timestamp sorting   | `span_id` gives within-thread ordering             |

## Distributed Span ID Design

### Problem: Span ID Collisions in Distributed Tracing

A simple incrementing `span_id: number` works for single-process tracing, but causes collisions in distributed
scenarios:

```
Machine A: trace_id="req-123", span_id=1, 2, 3...
Machine B: trace_id="req-123", span_id=1, 2, 3... ← collision!
```

This occurs with:

- **Worker threads**: `pmap()` distributing work across threads
- **Distributed services**: Same trace spanning multiple machines
- **Serverless**: Multiple Lambda invocations for the same request

### Solution: Separate Columns (thread_id + span_id)

The span ID is split into two components with different lifecycles:

```typescript
// Generated ONCE per worker/process at startup (cold path)
const thread_id: bigint = generateRandom64Bit();

interface SpanBuffer {
  thread_id: bigint; // Reference to worker's 64-bit random ID
  span_id: number; // 32-bit incrementing counter (i++ per span)
  parent?: SpanBuffer; // Tree link to derive parent IDs
}
```

### Arrow Column Schema

| Column             | Type                 | Description                                           |
| ------------------ | -------------------- | ----------------------------------------------------- |
| `trace_id`         | `dictionary<string>` | Request correlation across services                   |
| `thread_id`        | `uint64`             | Thread/worker identifier (64-bit random, once/thread) |
| `span_id`          | `uint32`             | Unit of work within thread (incrementing counter)     |
| `parent_thread_id` | `uint64` (nullable)  | Parent span's thread                                  |
| `parent_span_id`   | `uint32` (nullable)  | Parent span's ID                                      |

### Global Uniqueness

- **Within a trace**: `(thread_id, span_id)` is unique
- **Globally**: `(trace_id, thread_id, span_id)` is globally unique

### Parent Reference

To find a parent span, you need:

- Same `trace_id` (parent is always in same trace)
- Match `thread_id = parent_thread_id` AND `span_id = parent_span_id`

### Why This Design?

**Hot Path Performance**:

- `span_id = nextSpanId++` is a simple increment (no BigInt, no crypto)
- No random generation per span
- No 64-bit arithmetic in the hot path

**Cold Path Efficiency**:

- `thread_id` generated once at worker startup using `crypto.getRandomValues()`
- BigInt conversion happens once, not per span
- Arrow conversion references the same `thread_id` for all spans in a buffer

**Collision Resistance**:

- 64-bit random thread ID: ~4 billion threads before 50% collision (birthday paradox)
- Combined with 32-bit local counter: effectively unlimited unique spans
- In practice, collision probability is negligible

**Query Flexibility**:

- Separate columns allow efficient querying by `thread_id` alone
- No struct unpacking needed for common queries
- Direct column filtering in WHERE clauses

### Thread-Local Counter Design (CRITICAL) <a id="smoo/lmao!n/span-identity.span-id-counter"></a>

**The `span_id` is a THREAD-LOCAL counter**, not a per-trace counter:

```
Main thread (thread_id: 0xAAA): span_id 1, 2, 3, 4, 5...  (all traces combined)
Worker A (thread_id: 0xBBB): span_id 1, 2, 3...           (all traces combined)
Worker B (thread_id: 0xCCC): span_id 1, 2...              (all traces combined)
```

**What `span_id` IS**:

- A simple `i++` counter local to each thread/worker
- Each thread starts at 1 and increments independently
- Counts ALL spans created on that thread, across ALL traces
- Zero coordination between threads

**What `span_id` is NOT**:

- ❌ NOT a global counter shared across threads (would need synchronization)
- ❌ NOT a per-trace counter (would require Map lookups and cleanup)
- ❌ NOT semantically "nth span in this trace"

**Semantic Meaning**:

- `span_id` means "nth span created on this thread" (across all traces)
- If you need trace-relative ordering, use timestamps
- The tuple `(thread_id, span_id)` is globally unique, that's what matters

**Why This Design**:

- **Zero overhead**: Just `i++`, nothing else
- **No synchronization**: Each thread has its own counter
- **No Map lookups**: No per-trace state to manage
- **No cleanup logic**: No trace completion tracking needed
- **Still globally unique**: `(thread_id, span_id)` never collides

### Runtime Representation

The thread-local counter is a **per-realm singleton in the generated buffer-class constructor** (not a hand-written
module variable): each SpanBuffer construction does `const spanId = ++globalThis.globalSpanCounter` (lazily initialised
to `0`, so the first span on a realm gets `1`), in `packages/2-storage/lmao/src/lib/spanBuffer.ts`'s
`constructorPreamble`. ES modules are one-per-realm, so each worker/Worker gets its own counter and its own `thread_id`
(from `threadId.ts`) with zero coordination.

```typescript
// In the generated SpanBuffer constructor (spanBuffer.ts constructorPreamble):
// thread-local span counter, per realm (worker/Worker), increments across ALL traces
if (typeof globalThis.globalSpanCounter === 'undefined') {
  globalThis.globalSpanCounter = 0;
}
const spanId = ++globalThis.globalSpanCounter;
// thread_id bytes come from threadId.ts (writeThreadIdToUint64Array); both are written
// into the packed identity section of the buffer's _system ArrayBuffer.

// Root buffers are created by createSpanBuffer(schema, traceRoot, opMetadata, capacity?)
// — the TraceRoot (trace_id + anchors) and op metadata are passed in; span_id/thread_id
//   are assigned inside the constructor, not by the caller.
const rootBuffer = createSpanBuffer(schema, traceRoot, opMetadata);
```

### Arrow Conversion

During cold path conversion to Arrow, span IDs become separate columns:

```typescript
// Arrow columns (separate, not a Struct)
thread_id: Uint64; // buffer.thread_id (BigInt → Uint64)
span_id: Uint32; // buffer.span_id (number → Uint32)
parent_thread_id: Uint64; // buffer.parent?.thread_id, else the trace's remote parent (nullable)
parent_span_id: Uint32; // buffer.parent?.span_id, else the trace's remote parent (nullable)
```

**Conversion efficiency**:

- `thread_id` BigInt conversion happens once per buffer (not per row)
- `span_id` uses Uint32Array directly (no conversion needed)
- Parent IDs derived from tree structure (no separate storage); a root's remote parent is stored once, on its
  `TraceRoot`

### Cross-Thread Parent References

Child spans on different threads can reference parent spans on other threads:

```typescript
// Parent span on Thread A
const parentBuffer = {
  thread_id: 0x1a2b3c4d5e6f7890n, // Thread A's ID
  span_id: 42,
  // ...
};

// Child span on Thread B (via pmap or worker)
const childBuffer = {
  thread_id: 0x9876543210fedcban, // Thread B's ID (different!)
  span_id: 1,
  parent: parentBuffer, // References parent on Thread A
  // ...
};

// Arrow output (separate columns):
// child: thread_id=0x9876543210fedcba, span_id=1, parent_thread_id=0x1a2b3c4d5e6f7890, parent_span_id=42
```

### Remote Parent of a Root Span <a id="smoo/lmao!n/span-identity.remote-parent"></a>

A trace that continues work begun elsewhere — a request another process sent, a job another host queued — roots its
first span under the caller's span. Only the caller's identity crosses: the `thread_id` and `span_id` its own rows
carry. There is no buffer to point at, so the parent is stored once, on the trace's `TraceRoot`:

```typescript
interface RemoteParent {
  readonly thread_id: bigint; // nonzero u64
  readonly span_id: number; // nonzero u32
}

await tracer.trace('handle-request', { trace_id, parent: { thread_id, span_id } }, async (ctx) => {
  // ...
});
```

- The root span — the one buffer of the trace with no local `parent`, and its overflow chain — reports the remote
  parent: `_hasParent` is `true` and `parent_thread_id` / `parent_span_id` are the remote span's. Its Arrow rows carry
  them in the parent columns. Every other span keeps its local parent.
- `trace_id` is not implied by the parent. A caller that continues a trace passes both, and the reader joins the root to
  its parent on `(trace_id, parent_thread_id, parent_span_id)` exactly as for a local parent.
- A `parent` that is not a nonzero u64 `thread_id` and a nonzero u32 `span_id` is refused with a `TypeError` when the
  trace opens. A root that silently lost its parent would be a tree that looks whole and is not.
- A thread row store opens the root with the remote ids as its parent
  (`openSpan(trace_id, parent_thread_id, parent_span_id, …)`), the same call a local parent makes.
- The Rust tracer has the same shape: `TraceContext::identity(parent)` takes the parent `SpanIdentity` of any span, root
  included, so a root opened under an adopted remote identity records it in the same two columns.

### Query Examples

```sql
-- Find all ancestors (recursive)
WITH RECURSIVE ancestors AS (
  SELECT * FROM spans
  WHERE trace_id = @trace_id AND thread_id = @tid AND span_id = @sid
  UNION ALL
  SELECT s.* FROM spans s
  JOIN ancestors a
    ON s.trace_id = a.trace_id
   AND s.thread_id = a.parent_thread_id
   AND s.span_id = a.parent_span_id
)
SELECT * FROM ancestors;

-- All spans from a specific thread (timeline view)
SELECT * FROM spans
WHERE trace_id = @trace_id AND thread_id = @tid
ORDER BY span_id;

-- Work distribution across threads
SELECT thread_id, COUNT(*) as span_count
FROM spans
WHERE trace_id = @trace_id
GROUP BY thread_id;

-- Find root spans (null parent)
SELECT * FROM spans
WHERE parent_thread_id IS NULL AND parent_span_id IS NULL;
```

### Benefits Summary

| Aspect           | Design Choice                        | Benefit                                  |
| ---------------- | ------------------------------------ | ---------------------------------------- |
| **Hot path**     | `span_id++`                          | Zero crypto/BigInt overhead per span     |
| **Cold path**    | BigInt conversion once per buffer    | Minimal conversion overhead              |
| **Collisions**   | 64-bit random thread ID              | Negligible collision probability         |
| **Parent refs**  | Tree structure with SpanBuffer links | Cross-thread parents naturally supported |
| **Arrow output** | Separate columns (not Struct)        | Direct column filtering, no unpacking    |
| **JS compat**    | 64-bit BigInt + 32-bit number        | No BigInt in hot path                    |

## TraceId: Branded String Type <a id="smoo/lmao!n/span-identity.trace-id"></a>

**Purpose**: Provide a type-safe, validated trace identifier that is shared by reference across all spans in a trace,
avoiding string copies.

### Design Principles

1. **Shared Reference**: TraceId is a string that is passed by reference to all spans in a trace - no copying
2. **Validated**: Non-empty, max 128 characters, ASCII only (fast regex validation)
3. **Branded Type**: TypeScript branded type prevents accidental string assignment
4. **W3C Compatible**: `generateTraceId()` produces W3C Trace Context format (32 hex characters)

### Type Definition

```typescript
/**
 * TraceId is a branded string type for type safety.
 * The brand prevents accidental assignment of arbitrary strings.
 */
type TraceId = string & { readonly __brand: 'TraceId' };

/**
 * Maximum length for trace IDs.
 * 128 chars is generous - W3C format is 32 chars.
 */
const MAX_TRACE_ID_LENGTH = 128;

/**
 * Regex for validation - ASCII printable characters only.
 * Regex validation is 2x faster than character loop.
 */
const TRACE_ID_REGEX = /^[\x20-\x7E]+$/;
```

### Validation

```typescript
/**
 * Validate and create a TraceId from a string.
 *
 * Validation rules:
 * - Non-empty
 * - Max 128 characters
 * - ASCII printable only (0x20-0x7E)
 *
 * @throws Error if validation fails
 */
function createTraceId(value: string): TraceId {
  if (!value || value.length === 0) {
    throw new Error('TraceId cannot be empty');
  }
  if (value.length > MAX_TRACE_ID_LENGTH) {
    throw new Error(`TraceId exceeds max length of ${MAX_TRACE_ID_LENGTH}`);
  }
  if (!TRACE_ID_REGEX.test(value)) {
    throw new Error('TraceId must contain only ASCII printable characters');
  }
  return value as TraceId;
}
```

**Why Regex Validation**:

- Regex `test()` is ~2x faster than iterating characters
- Single call vs loop with multiple comparisons
- V8 optimizes regex well

### Generation (W3C Format)

```typescript
/**
 * Generate a new TraceId in W3C Trace Context format.
 *
 * Format: 32 lowercase hexadecimal characters (128 bits)
 * Example: "4bf92f3577b34da6a3ce929d0e0e4736"
 */
function generateTraceId(): TraceId {
  const bytes = new Uint8Array(16);
  crypto.getRandomValues(bytes);

  // Convert to hex string (lowercase, no dashes)
  let hex = '';
  for (let i = 0; i < 16; i++) {
    hex += bytes[i].toString(16).padStart(2, '0');
  }
  return hex as TraceId;
}
```

### Usage Pattern

```typescript
// At request boundary - accept an incoming trace ID; without one, the Tracer generates one (generateTraceId)
const incoming = request.headers['x-trace-id'];
const overrides = incoming ? { trace_id: createTraceId(incoming) } : {};

const handleRequest = defineOp('handle-request', async (ctx, request: Request) => {
  await ctx.span('load-user', loadUserOp, request);
  // All spans in trace share the SAME string reference
  console.log(ctx.buffer.trace_id === ctx.buffer._traceRoot.trace_id); // true (same reference)
  return ctx.ok(null);
});

// The Tracer builds the TraceRoot (holding trace_id) and the root SpanBuffer, writes row 0, and runs the Op.
// Each child span's buffer reaches the same TraceRoot through its parent; the transformer passes each span()'s line,
// which span setup writes with buffer.line(0, line).
await trace('handle-request', overrides, handleRequest, request);
```

### SpanBuffer Integration

The identity is a **packed byte section** inside the buffer's `_system` ArrayBuffer. The generated buffer class in
`packages/2-storage/lmao/src/lib/spanBuffer.ts` lays it out as `[threadId(8)][spanId(4)]` for a CHILD (12 bytes) and
`[threadId(8)][spanId(4)][traceIdLen(1)][traceId(N)]` for a ROOT (13 + N bytes). A CHAINED overflow buffer **shares**
the parent's `_identity` reference. `span_id` is a `uint32` getter reading bytes `[8:12]`. `thread_id` returns the
buffer's `_threadId` field, the same `uint64` the identity holds at bytes `[0:8]` (`copyThreadIdTo` copies those bytes
into a destination the caller supplies). `trace_id` returns `_traceRoot.trace_id`, the one string every buffer of the
trace shares through its trace root. `parent_span_id` / `parent_thread_id` delegate to the parent **pointer** (no copied
bytes), and to the trace root's remote parent for a root that continues a remote trace. `isParentOf` / `isChildOf` are
O(1) **pointer** comparisons (`this === other._parent`), the "parent ancestry via pointer" decision below, not a
`SpanIdentity` method.

```typescript
// Generated getters (packages/2-storage/lmao/src/lib/spanBuffer.ts):
interface SpanBuffer {
  // TraceId is a shared string reference (zero-copy across spans), held by the trace root
  get trace_id(): TraceId; // this._traceRoot.trace_id

  // span_id reads the packed identity bytes; thread_id is the cached copy of bytes [0:8]
  get span_id(): number; // bytes [8:12] of _identity
  get thread_id(): bigint; // this._threadId

  // parent ids delegate to the parent pointer, then to a remote parent (no separate storage)
  get parent_span_id(): number; // this._parent?.span_id ?? this._traceRoot.remoteParent?.span_id ?? 0
  get parent_thread_id(): bigint; // this._parent?.thread_id ?? this._traceRoot.remoteParent?.thread_id ?? 0n

  // O(1) pointer comparison (NOT a trace_id + SpanIdentity check)
  isParentOf(other: SpanBuffer): boolean; // this === other._parent
  isChildOf(other: SpanBuffer): boolean; // this._parent === other
}
```

> The `SpanIdentity` **interface** (`packages/2-storage/lmao/src/lib/traceId.ts`:
> `{ trace_id, span_id: number, thread_id: bigint }`, with `extractSpanIdentity(buffer)`) is a **separate, flat
> external-correlation shape** — the value handed to external systems (distributed trace headers, error reporting). It
> is **not** the in-buffer identity and carries no comparison methods.

### Benefits

| Aspect              | Plain String        | Branded TraceId             |
| ------------------- | ------------------- | --------------------------- |
| **Type Safety**     | Any string accepted | Compile-time type checking  |
| **Validation**      | None                | Enforced at creation        |
| **Reference Share** | May be copied       | Guaranteed shared reference |
| **Generation**      | Ad-hoc              | Standardized W3C format     |
| **Interop**         | Format varies       | Compatible with trace tools |
