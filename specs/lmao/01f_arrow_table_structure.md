# Arrow Table Structure <a id="smoo/lmao!n/arrow-table"></a>

## Overview <a id="smoo/lmao!n/arrow-table.overview"></a>

The Arrow Table Structure defines the final queryable format produced by the trace logging system. It provides:

1. **Clean column schema** optimized for analytical queries
2. **Realistic trace data examples** showing spans, tags, and console.log compatibility
3. **ClickHouse query patterns** for common analytical use cases
4. **Performance characteristics** of the columnar format
5. **Ownership-aware conversion patterns** for efficient cold-path processing
6. **Arrow conversion interface** defining how lmao and arrow-builder coordinate during conversion

## Arrow Ownership and Copy Contract <a id="smoo/lmao!n/arrow-table-zero-copy"></a>

**CRITICAL**: Arrow conversion of JS-heap SpanBuffers MUST wrap direct TypedArray references as bounded `subarray()`
views and pass them to `arrow.makeData()` (flechette's direct `Batch`). A copy needs a measured reason: a benchmark
against the borrow.

**WASM exception**: WASM-backed columns are always copied into Arrow-owned storage. `memory.grow()` detaches every view
of the old linear memory, so a borrowed view could not outlive the next growth; this is a correctness rule, not a
measured choice. Conversion pins the WASM memory epoch only for its synchronous build and releases the pin before it
returns, so a lease never holds a WASM epoch. When any buffer of a trace tree is WASM-backed, the whole tree's table is
built from copies.

Each physical column uses the cheapest correct mode:

| Input / boundary                                      | Required mode                                               | Owner and lifetime                                                          |
| ----------------------------------------------------- | ----------------------------------------------------------- | --------------------------------------------------------------------------- |
| Contiguous JS-heap primitive or null region           | Borrow bounded `subarray()` payload                         | SpanBuffer owns bytes; `ArrowLease` holds the buffers and trace topology    |
| Any column of a tree with WASM-backed buffers         | Copy to Arrow-owned storage during synchronous conversion   | Memory epoch pinned only during the build, never by a lease                 |
| JS-heap overflow chain accepted as Arrow chunks       | Wrap each physical chunk                                    | One lease holds every source chunk; wrapper/view allocations still count    |
| Consumer requires one contiguous region               | Allocate once and bulk-copy chunks, measured against borrow | Arrow owns output; charge allocation and copied bytes to flush              |
| Dictionary/category/text                              | Build required indices, UTF-8, offsets, and dictionary      | Arrow owns constructed buffers; immutable shared dictionaries may be leased |
| Mutable/incompatible input or unpinned async lifetime | Copy to Arrow-owned storage                                 | Lifetime correctness overrides copy avoidance                               |

Per-value builder `append()` is PROHIBITED for bulk columns. Direct wrapping can still allocate JS view/wrapper objects;
those count toward flush allocations.

Conversion preserves Arrow-native chunks of JS-heap buffers wherever consumers accept them and carries explicit
`ArrowLease` ownership through asynchronous consumption, so a borrowed view lives exactly as long as its lease; the
lease keeps the borrowed buffers, their vocabulary generations and the trace topology alive until the consumer releases
it. Overflow and null data are bulk-concatenated only for a consumer that requires one contiguous region.

`PhysicalLayoutPlan` determines direct compatibility/chunk/copy policy. Versioned `VocabularyBinding` occurs at startup
and may supply immutable dictionaries/layout fragments; request flush does not mutate the plan.

### Contiguous Borrowing Reference <a id="smoo/lmao!n/arrow-table-zero-copy.reference"></a>

For a contiguous JS-heap primitive, use flechette's direct `Batch` constructor with a bounded `subarray()` and retain
the lease that keeps the source buffer alive. Do not use the illustrative per-value builder.

```typescript
// Borrowed JS-heap payload: the lease keeps the source buffer alive; view and Batch wrappers still allocate.
return arrow.makeData({
  type: dataType,
  offset: 0,
  length: buffer._writeIndex,
  nullCount,
  data: buffer.timestamp.subarray(0, buffer._writeIndex), // Direct reference!
  nullBitmap,
});

// WRONG: Builder pattern (copies data)
const builder = arrow.makeBuilder({ type: dataType });
for (let i = 0; i < length; i++) {
  builder.append(values[i]); // ❌ Copies every value!
}
```

**Why ownership-aware reuse matters**:

- **Performance**: Builder pattern iterates through every value, calling append() for each one
- **Memory**: Creates intermediate buffers during build process
- **GC Pressure**: Generates temporary objects that need collection
- **Hot Path Optimization**: SpanBuffer already stores data in correct TypedArray format

### Conversion Strategies by Column Type <a id="smoo/lmao!n/arrow-table-zero-copy.strategies"></a>

Different column types use different borrow/build/copy strategies:

#### 1. Primitive Types (Float64, Uint8, etc.)

**Direct subarray() reference** - simplest case:

```typescript
// Number column (Float64Array)
const data = buffer.httpDuration_values.subarray(0, buffer._writeIndex);
return arrow.makeData({
  type: new arrow.Float64(),
  offset: 0,
  length: buffer._writeIndex,
  nullCount,
  data,
  nullBitmap,
});
```

#### 2. Dictionary-Encoded Types (category, enum)

**makeData with dictionary vector** - dictionary built from raw strings in cold path:

```typescript
// Category column: raw strings stored in hot path, dictionary built here
const rawStrings = buffer.httpMethod_values.slice(0, buffer._writeIndex);

// Build dictionary from unique strings (COLD PATH - deferred interning)
const uniqueStrings = [...new Set(rawStrings.filter((s) => s != null))].sort();
const stringToIndex = new Map(uniqueStrings.map((s, i) => [s, i]));

// Create indices by mapping raw strings to dictionary positions
const indicesData = new Uint32Array(rawStrings.length);
for (let i = 0; i < rawStrings.length; i++) {
  if (rawStrings[i] != null) {
    indicesData[i] = stringToIndex.get(rawStrings[i])!;
  }
}

return arrow.makeData({
  type: new arrow.Dictionary(new arrow.Utf8(), new arrow.Uint32()),
  offset: 0,
  length: buffer._writeIndex,
  nullCount,
  data: indicesData, // Indices built from raw strings
  nullBitmap,
  dictionary: arrow.makeVector(uniqueStrings), // Sorted unique strings
});
```

#### 3. String Types (text) - Conditional Dictionary

**Space-aware strategy**: Use dictionary encoding only if it saves >128 bytes:

```typescript
// Calculate space savings
const dictionarySize = uniqueStringBytes + totalRows * 4; // 4 bytes per index
const plainSize = totalStringBytes;
const useDictionary = plainSize - dictionarySize > 128;

if (useDictionary) {
  // Use dictionary encoding (same as category above)
  return arrow.makeData({
    type: new arrow.Dictionary(new arrow.Utf8(), new arrow.Uint32()),
    data: indicesData,
    dictionary: arrow.makeVector(uniqueStrings),
    // ...
  });
} else {
  // Use plain UTF-8 (requires building offset buffer)
  const { valueOffsets, utf8Data } = buildUtf8Buffers(textStorage, indices);
  return arrow.makeData({
    type: new arrow.Utf8(),
    data: utf8Data,
    valueOffsets,
    // ...
  });
}
```

### Buffer Concatenation for Chained Buffers <a id="smoo/lmao!n/arrow-table-zero-copy.concat"></a>

Overflow is physically chunked. Preserve Arrow-native chunks when accepted; otherwise allocate one Arrow-owned output
and bulk-copy each chunk, charging allocation and copied bytes to this request's flush.

```typescript
/**
 * Concatenate physical chunks into one Arrow-owned array when contiguity is required.
 * Prefer Arrow-native chunks when the consumer accepts them.
 */
function concatenateTypedArrays<T extends TypedArray>(arrays: T[]): T {
  const totalLength = arrays.reduce((sum, arr) => sum + arr.length, 0);
  const result = new (arrays[0].constructor as any)(totalLength);
  let offset = 0;
  for (const arr of arrays) {
    result.set(arr, offset);
    offset += arr.length;
  }
  return result;
}

// Usage with buffer chain
const buffers: SpanBuffer[] = collectBufferChain(rootBuffer);
const timestampArrays = buffers.map((buf) => buf.timestamp.subarray(0, buf._writeIndex));
const allTimestamps = concatenateTypedArrays(timestampArrays);

return arrow.makeData({
  type: new arrow.TimestampNanosecond(),
  offset: 0,
  length: allTimestamps.length,
  data: allTimestamps, // Single concatenated array
  // ...
});
```

**Note**: Concatenation is an explicit one-copy fallback. It remains preferable to per-value builder append but is
visible in allocation, copied-byte, and effective-memory results.

### Null Bitmap Construction <a id="smoo/lmao!n/arrow-table-zero-copy.null-bitmap"></a>

Null bitmaps must be constructed from SpanBuffer null tracking:

```typescript
/**
 * Build null bitmap from buffer's null tracking
 * Arrow format: bit-packed, 1 = valid, 0 = null
 */
function buildNullBitmap(buffer: SpanBuffer, columnName: string): { nullBitmap: Uint8Array | null; nullCount: number } {
  const nullBitmap = buffer.nullBitmaps[columnName];
  if (!nullBitmap) {
    return { nullBitmap: null, nullCount: 0 }; // All valid
  }

  const validBits = nullBitmap.subarray(0, Math.ceil(buffer._writeIndex / 8));

  // Count nulls (0 bits)
  let nullCount = 0;
  for (let i = 0; i < buffer._writeIndex; i++) {
    const byteIndex = Math.floor(i / 8);
    const bitOffset = i % 8;
    const isValid = (validBits[byteIndex] & (1 << bitOffset)) !== 0;
    if (!isValid) nullCount++;
  }

  return { nullBitmap: validBits, nullCount };
}
```

## Design Philosophy <a id="smoo/lmao!n/arrow-table.philosophy"></a>

**Key Insight**: The Arrow table structure must balance query performance with data completeness. Every entry in the
system becomes a row in the final table, enabling rich analytical queries while maintaining efficient storage.

**Core Principles**:

- **Flat structure**: All data flattened to a single table for maximum query flexibility
- **Nullable columns**: Sparse data handled efficiently with null values
- **Dictionary encoding**: Repeated strings stored efficiently
- **Type optimization**: Appropriate data types for storage and performance
- **Ownership-aware conversion**: Borrow compatible payloads under `ArrowLease`, preserve chunks when possible, and
  otherwise account for Arrow-owned conversion copies.

## Column Schema <a id="smoo/lmao!n/arrow-table-schema"></a>

### Core System Columns (Always Present) <a id="smoo/lmao!n/arrow-table-schema.core"></a>

| Column Name        | Type                 | Description                                                                                                   | Example Values                                                                                               |
| ------------------ | -------------------- | ------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `timestamp`        | `timestamp[ns]`      | When event occurred (nanoseconds, BigInt64 storage)                                                           | `2024-01-01T10:00:00.000000123Z`                                                                             |
| `trace_id`         | `dictionary<string>` | Request correlation (TraceId branded string, W3C format)                                                      | `'4bf92f3577b34da6a3ce929d0e0e4736'`, `'req-abc123'`                                                         |
| `thread_id`        | `uint64`             | Thread/worker identifier (crypto-secure random, once/thread)                                                  | `0x1a2b3c4d5e6f7890`                                                                                         |
| `span_id`          | `uint32`             | Unit of work within thread (incrementing counter)                                                             | `1`, `2`, `42`                                                                                               |
| `parent_thread_id` | `uint64` (nullable)  | Parent span's thread (null for root spans)                                                                    | `0x1a2b3c4d5e6f7890` or `null`                                                                               |
| `parent_span_id`   | `uint32` (nullable)  | Parent span's ID (null for root spans)                                                                        | `1`, `2` or `null`                                                                                           |
| `entry_type`       | `dictionary<string>` | Log entry type (see [Entry Types](#entry-type-system))                                                        | `'span-start'`, `'span-ok'`, `'op-invocations'`, `'buffer-writes'`, etc.                                     |
| `package_name`     | `dictionary<string>` | npm package name (see [Module Identification](#module-identification) section)                                | `'@smoothbricks/lmao'`, `'@mycompany/user-service'`                                                          |
| `package_file`     | `dictionary<string>` | Path within package, relative to package.json (see [Module Identification](#module-identification) section)   | `'src/services/user.ts'`, `'lib/handlers/auth.ts'`                                                           |
| `git_sha`          | `dictionary<string>` | Git commit SHA of the op's source at build time (`'runtime'` when the transformer did not inject it)          | `'abc123def456...'`, `'runtime'`                                                                             |
| `message`          | `dictionary<string>` | Span name, log message template, exception message, result message, OR flag name (see Message Column section) | `'create-user'`, `'User {userId} created'`, `'Processing {count} items'`, `'TypeError: x is not a function'` |

### Lazy System Columns (Sparse/Nullable) <a id="smoo/lmao!n/arrow-table-schema.lazy"></a>

These system columns are allocated lazily (only when first written to) because they are used by specific entry types
rather than every row.

| Column Name    | Type     | Storage          | Description                                                       | Example Values                              |
| -------------- | -------- | ---------------- | ----------------------------------------------------------------- | ------------------------------------------- |
| `uint64_value` | `uint64` | `BigUint64Array` | Metric values (counts, durations) and user `.uint64()` API values | `1523`, `68535000000`, `0x1a2b3c4d5e6f7890` |

**Why `uint64_value` is a Lazy System Column**:

1. **Metrics as structured logs**: Same Arrow table, same flush path, same query tools - no separate metrics
   infrastructure
2. **Shared by metrics and users**: Both `op-invocations` (count) and user code
   (`log.info('Done').uint64(bytesProcessed)`) use the same column
3. **Sparse data**: Most trace rows don't have a uint64 value - only metrics rows and entries where `.uint64()` is
   called
4. **Storage efficiency**: `BigUint64Array` plus a null bitmap uses no value payload bytes for null rows; bitmap and
   column backing-store overhead remain accounted

**Note on Span Identification**:

- `trace_id`: Branded `TraceId` string, validated (non-empty, max 128 chars, ASCII). Shared by reference across all
  spans in a trace (no per-span string payload copy).
- `thread_id` + `span_id`: Read from the buffer's packed identity section during Arrow conversion
  ([Span Identity](./01b4_span_identity.md#spanbuffer-integration)).
- `parent_thread_id` + `parent_span_id`: Read through the parent pointer (or the trace root's remote parent), null for
  rows of a span with no parent.

## Module Identification <a id="smoo/lmao!n/arrow-table-module-id"></a>

The `package_name` and `package_file` columns work together to identify the source location of each trace entry. This
two-column design provides significant benefits over a single combined path:

### Why `package_name` + `package_file` (Not a Combined Path) <a id="smoo/lmao!n/arrow-table-module-id.two-column"></a>

1. **Cross-repo log aggregation**: When logs from multiple repositories or services are combined (e.g., in a data
   warehouse), the package name provides a globally unique namespace. npm enforces package name uniqueness, so
   `@mycompany/user-service` is unambiguous across all repos. A git-relative path like `src/services/user.ts` would be
   ambiguous—many repos have files at that path.

2. **Prefix compression via dictionary encoding**: The package name is stored once in the dictionary and referenced by
   index. If a service logs 100 spans, the full package name string (e.g., `'@smoothbricks/lmao'`) is stored only once.
   Each row just stores a 4-byte index. This typically saves 20-50 bytes per row compared to storing full paths.

3. **Better queryability**: Filter by package without string parsing:

   ```sql
   -- Clean filter (uses dictionary index)
   WHERE package_name = '@smoothbricks/lmao'

   -- vs. string parsing (slower, error-prone)
   WHERE module LIKE '@smoothbricks/lmao/%'
   ```

4. **Source lookup path**: To find actual source code from a trace entry:
   - `package_name` → npm registry → git repo URL (via `repository` field in package.json)
   - Git repo → find package location within monorepo (search for package.json with matching name)
   - `package_file` → actual source file relative to that package.json

5. **TypeScript transformer compatibility**: The transformer resolves the nearest `package.json` once per source file
   (`nearestPackage` in `packages/3-compiler/lmao-ttsc/plugin/driver/lmao.go`), which yields the package name and the
   file path relative to it. Storing them separately avoids redundant string concatenation.

### Relation to Operations (Ops) <a id="smoo/lmao!n/arrow-table-module-id.ops"></a>

Source attribution is per op. Each `defineOp` produces one `OpMetadata`, and every row a span writes takes its
`package_name`, `package_file` and `git_sha` from it:

```typescript
const { defineOp } = defineOpContext({ logSchema: httpSchema });

const GET = defineOp('GET', async (ctx, url: string) => {
  ctx.tag.method('GET');
  return ctx.span('fetch', fetchOp, url); // Span name comes from call site
});
```

- **`package_name`**: The package that defines the op (`GET`)
- **`package_file`**: The file containing the `defineOp` call, relative to its package root
- **`git_sha`**: The commit the op's source was built from
- **Row 0 vs rows 1+**: Row 0 (`span-start`) is attributed to the caller's `OpMetadata` (`_callsiteMetadata`), rows 1+
  to the called op's (`_opMetadata`)
- **Span names**: Come from `span('name', op, ...args)` call sites, stored in `message` column

### Why NOT Git-Based Identity <a id="smoo/lmao!n/arrow-table-module-id.not-git"></a>

We considered using git repository info (git root path, git SHA for identity) but rejected it:

- **Not all code is in git repos**: Build artifacts, generated code, node_modules may not have git info
- **Monorepos have one git root but many packages**: The git path doesn't uniquely identify a package
- **Package name from `package.json` is the canonical npm identity**: Already defined, already unique
- **Git SHA is for version tracking**: Answers "which version of the code?" not "which module?"
  - `git_sha` is a separate column for version tracking, not part of module identity

Rust span provenance is opt-in build attribution, not per-file last-touch history. A nonempty `LMAO_GIT_REVISION`
supplies the exact `git_sha` for every Rust source; without it the field is null. Cargo tracks that variable and no Git
files, and the build script makes no Git calls. Package, file and line still identify the callsite. Default dev and test
builds leave the variable unset; publish jobs supply their dispatch commit. Nx hashes the explicit environment variable
for targets whose outputs contain it; changing only the checkout's commit does not change those inputs when it is unset.
The build script rejects CR or LF in `LMAO_GIT_REVISION` with an explicit panic before emitting the revision.

### ModuleMetadata Interface <a id="smoo/lmao!n/arrow-table-module-id.metadata"></a>

### OpMetadata <a id="smoo/lmao!n/arrow-table-module-id.metadata"></a>

`defineOp(name, fn, metadata?)` takes the attribution as its third argument, and the transformer fills it at every
`defineOp` call site. Without it, `defineOp` derives `package_file`, `line` and a package name from its caller's stack
frame and sets `git_sha` to `'runtime'`. The result is one `OpMetadata` per op
(`packages/2-storage/lmao/src/lib/op.ts`):

```typescript
interface OpMetadata {
  readonly name: string; // Op name for metrics (span names come from call sites)
  readonly package_name: string; // npm package name from nearest package.json
  readonly package_file: string; // Path within package, relative to package.json
  readonly git_sha: string; // Git commit SHA for version tracking (NOT identity)
  readonly line: number; // Line of the defineOp call

  readonly package_name_entry: PreEncodedEntry; // Pre-encoded for Arrow dictionary building
  readonly package_file_entry: PreEncodedEntry;
  readonly git_sha_entry: PreEncodedEntry;
}
```

Example transformer output:

```typescript
defineOp('createUser', createUserFn, {
  package_name: '@smoothbricks/lmao',
  package_file: 'src/services/user.ts',
  git_sha: 'abc123def456...',
  line: 42,
});
```

### Pre-encoded Entries <a id="smoo/lmao!n/arrow-table-module-id.context-props"></a>

`createOpMetadata` (`packages/2-storage/lmao/src/lib/opContext/defineOp.ts`) builds `package_name_entry`,
`package_file_entry` and `git_sha_entry` once per op through the global string interner, so ops sharing a package share
its UTF-8 bytes, and Arrow conversion builds these dictionaries without re-encoding a string per span.

## Span Definition <a id="smoo/lmao!n/arrow-table-span-id"></a>

> **A span represents a unit of work within a single thread of execution.**

This definition is the foundation of LMAO's span identification design. Unlike OpenTelemetry which defines a span as
simply a "unit of work" with random 64-bit IDs, LMAO explicitly ties spans to their thread of execution. This enables:

- **Cheap span creation**: Just `span_id++` instead of random generation
- **Thread timeline visibility**: See how async concurrency interleaves requests
- **Cross-thread tracing**: Parent spans can be on different threads

### Comparison to OpenTelemetry <a id="smoo/lmao!n/arrow-table-span-id.otel"></a>

| Aspect              | OpenTelemetry                | LMAO                                               |
| ------------------- | ---------------------------- | -------------------------------------------------- |
| **Span Definition** | "Unit of work"               | "Unit of work within a single thread of execution" |
| **Span ID**         | Random 64-bit                | `(thread_id, span_id)` composite                   |
| **Generation**      | Crypto random per span       | `thread_id` once per thread, `span_id++` per span  |
| **Hot Path Cost**   | Random generation + BigInt   | Simple `i++` increment                             |
| **Thread Concept**  | None (spans are independent) | Explicit (spans belong to threads)                 |
| **Timeline View**   | Requires timestamp sorting   | `span_id` gives within-thread ordering             |

## Distributed Span ID Design <a id="smoo/lmao!n/arrow-table-span-id.distributed"></a>

### Problem: Span ID Collisions in Distributed Tracing <a id="smoo/lmao!n/arrow-table-span-id.collisions"></a>

In distributed tracing, the same `trace_id` can exist across multiple machines/workers. If each uses a simple
incrementing counter (`span_id++`), collisions occur:

```
Machine A: trace_id="req-123", span_id=1, 2, 3...
Machine B: trace_id="req-123", span_id=1, 2, 3... ← collision!
```

This happens in several scenarios:

- **Worker threads**: `pmap()` distributing work across threads
- **Distributed services**: Same trace spanning multiple machines
- **Serverless**: Multiple Lambda invocations for the same request

### Chosen Approach: Packed Identity + TraceId <a id="smoo/lmao!n/arrow-table-span-id.chosen"></a>

LMAO uses a packed identity section in each buffer's `_system` ArrayBuffer and a `TraceId` (branded string) for span
identification. In the Arrow output, these are expanded to separate columns for query flexibility:

| Column             | Type                 | Description                                           |
| ------------------ | -------------------- | ----------------------------------------------------- |
| `trace_id`         | `dictionary<string>` | Request correlation (W3C format, shared by reference) |
| `thread_id`        | `uint64`             | Thread/worker identifier (crypto-secure, once/thread) |
| `span_id`          | `uint32`             | Unit of work within thread (incrementing counter)     |
| `parent_thread_id` | `uint64` (nullable)  | Parent span's thread                                  |
| `parent_span_id`   | `uint32` (nullable)  | Parent span's ID                                      |

### Identity Memory Layout <a id="smoo/lmao!n/arrow-table-span-id.layout"></a>

In memory, span identification is a packed byte section at the end of the buffer's `_system` ArrayBuffer, after the
timestamp and entry-type storage, 8-byte aligned. [Span Identity](./01b4_span_identity.md#spanbuffer-integration) owns
the layout:

```
CHILD identity (12 bytes):
┌──────────────────────────────────────────────────────────────────────────┐
│ Bytes 0-7:   thread_id       (8 bytes, crypto-secure random, per thread) │
│ Bytes 8-11:  span_id         (4 bytes, thread-local counter)             │
└──────────────────────────────────────────────────────────────────────────┘

ROOT identity (13 + N bytes):
┌──────────────────────────────────────────────────────────────────────────┐
│ Bytes 0-7:   thread_id       (8 bytes)                                   │
│ Bytes 8-11:  span_id         (4 bytes)                                   │
│ Byte 12:     traceIdLen      (1 byte, N)                                 │
│ Bytes 13-:   trace_id        (N bytes)                                   │
└──────────────────────────────────────────────────────────────────────────┘
```

A CHAINED overflow buffer shares its first buffer's identity reference and adds no bytes. The identity stores no parent
ids and no hasParent flag: the parent ids are read through the `_parent` pointer, or through the trace root's remote
parent for a root that continues a remote trace
([Remote Parent of a Root Span](./01b4_span_identity.md#smoo/lmao!n/span-identity.remote-parent)).

### TraceId: Branded String <a id="smoo/lmao!n/arrow-table-span-id.traceid"></a>

`TraceId` is a branded string type that is:

- **Shared by reference**: All spans in a trace reference the same string; object/reference overhead is still accounted
- **Validated**: Non-empty, max 128 characters, ASCII only
- **W3C Compatible**: `generateTraceId()` produces 32 lowercase hex characters

```typescript
type TraceId = string & { readonly __brand: 'TraceId' };

// All spans share the same reference
rootSpan.trace_id === childSpan.trace_id; // true (same string reference)
```

### Global Uniqueness <a id="smoo/lmao!n/arrow-table-span-id.uniqueness"></a>

**Within a trace**: `(thread_id, span_id)` is unique **Globally**: `(trace_id, thread_id, span_id)` is globally unique

- `trace_id` correlates spans across services (W3C Trace Context compatible)
- `thread_id` provides cross-process uniqueness (crypto-secure 64-bit random)
- `span_id` provides within-thread ordering (32-bit counter)

### Parent Reference <a id="smoo/lmao!n/arrow-table-span-id.parent"></a>

To find a parent span, you need:

- Same `trace_id` (parent is always in same trace)
- Match `thread_id = parent_thread_id` AND `span_id = parent_span_id`

SpanBuffer provides convenience methods. They compare the parent pointer in O(1); they read no identity bytes:

```typescript
spanA.isParentOf(spanB); // spanA === spanB._parent
spanB.isChildOf(spanA); // spanB._parent === spanA
```

### Why This Design <a id="smoo/lmao!n/arrow-table-span-id.why"></a>

**Performance (Hot Path)**:

- `span_id` is just `i++` - no random generation, no BigInt operations per span
- Thread ID generated once at worker startup using crypto-secure random (cold path)
- TraceId shared by reference - no string copies per span
- Parent relationships are pointer comparisons; no identity bytes are compared

**Collision Resistance**:

- Crypto-secure 64-bit thread ID provides strong collision resistance
- Birthday paradox: ~4 billion processes before 50% collision probability
- Combined with 32-bit local counter: effectively unlimited spans per thread

**Query Flexibility**:

- Separate columns allow efficient querying by `thread_id` alone
- No struct unpacking needed for common queries
- Direct column filtering in WHERE clauses

**Cross-Thread Parent Support**:

- Child span on thread B can reference parent span on thread A
- Natural for `pmap()` and worker scenarios
- `parent_thread_id` + `parent_span_id` identifies the parent

**JavaScript Compatibility**:

- `thread_id` (64-bit): Stored as raw bytes in the packed identity, held as a `bigint` on the buffer, written to Arrow
  as `uint64`
- `span_id` (32-bit): Fits in `number`, used per span (no BigInt in hot path)
- `trace_id`: Plain string reference (branded for type safety)

### Thread-Local Counter Design (CRITICAL) <a id="smoo/lmao!n/arrow-table-span-id.thread-local"></a>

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

- **Fixed increment work**: One thread-local `i++`; benchmarked as part of span setup rather than called zero-overhead
- **No synchronization**: Each thread has its own counter
- **No Map lookups**: No per-trace state to manage
- **No cleanup logic**: No trace completion tracking needed
- **Still globally unique**: `(thread_id, span_id)` never collides
- **Thread timeline visibility**: See exactly how async concurrency interleaves different traces on a thread

### Collision Math <a id="smoo/lmao!n/arrow-table-span-id.collision-math"></a>

For the 64-bit thread ID (birthday paradox):

- 2^32 (~4 billion) threads → 50% collision probability
- 2^20 (~1 million) threads → 0.00003% collision probability
- In practice, collision is negligible for any realistic deployment

### Query Examples <a id="smoo/lmao!n/arrow-table-span-id.queries"></a>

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

-- Join parent-child relationships
SELECT child.*, parent.message as parent_message
FROM spans child
LEFT JOIN spans parent ON
  child.trace_id = parent.trace_id AND
  child.parent_thread_id = parent.thread_id AND
  child.parent_span_id = parent.span_id
WHERE child.trace_id = 'req-123';

-- Thread timeline: see how async concurrency interleaves requests
SELECT trace_id, span_id, timestamp
FROM spans
WHERE thread_id = 0x1a2b3c4d5e6f7890
ORDER BY span_id;
-- Result shows interleaved request handling:
-- trace_id: req-1, span_id: 1    (started req-1)
-- trace_id: req-1, span_id: 2    (child span)
-- trace_id: req-2, span_id: 3    (started req-2 while req-1 async waiting)
-- trace_id: req-1, span_id: 4    (back to req-1)
-- trace_id: req-2, span_id: 5    (req-2 continues)
```

### Identity to Arrow Conversion <a id="smoo/lmao!n/arrow-table-span-id.to-arrow"></a>

During Arrow conversion, each identity column is one TypedArray over every row of the batch. Each buffer fills its own
`_writeIndex` rows from its identity getters, so the identity is read once per buffer, never per row
(`buildNonDictIdentityColumns` in `packages/2-storage/lmao/src/lib/convertToArrow.ts`):

```typescript
// thread_id and span_id: constant per buffer, never null
threadIds.fill(buf.thread_id, offset, offset + buf._writeIndex);
spanIds.fill(buf.span_id, offset, offset + buf._writeIndex);

// parent columns: filled when the span has a parent (pointer or remote parent), else null for its rows
if (buf._hasParent) {
  parentThreadIds.fill(buf.parent_thread_id, offset, offset + buf._writeIndex);
  parentSpanIds.fill(buf.parent_span_id, offset, offset + buf._writeIndex);
} else {
  clearBitRange(parentThreadIdNulls, offset, buf._writeIndex);
  clearBitRange(parentSpanIdNulls, offset, buf._writeIndex);
}
```

A parent column carries a null bitmap only when some row is null.

### Library-Specific Attribute Columns (Sparse/Nullable) <a id="smoo/lmao!n/arrow-table-schema.library-attrs"></a>

| Column Name       | Type                 | Description                               | Example Values                                   |
| ----------------- | -------------------- | ----------------------------------------- | ------------------------------------------------ |
| `http_status`     | `uint16`             | HTTP status code (nullable)               | `200`, `404`, `500` or `null`                    |
| `http_method`     | `dictionary<string>` | HTTP method (nullable)                    | `'GET'`, `'POST'`, `'PUT'` or `null`             |
| `http_url`        | `string`             | Masked URL (nullable)                     | `'https://api.*****.com/users'` or `null`        |
| `http_duration`   | `float32`            | HTTP request duration ms (nullable)       | `125.5` or `null`                                |
| `db_query`        | `string`             | Masked SQL query (nullable)               | `'SELECT * FROM users WHERE id = ?'` or `null`   |
| `db_duration`     | `float32`            | Query duration ms (nullable)              | `12.3` or `null`                                 |
| `db_rows`         | `uint32`             | Rows affected/returned (nullable)         | `1`, `0`, `1000` or `null`                       |
| `db_table`        | `dictionary<string>` | Table name (nullable)                     | `'users'`, `'orders'` or `null`                  |
| `user_id`         | `binary[8]`          | Hashed user ID (nullable)                 | `0x8a7b6c5d...` or `null`                        |
| `business_metric` | `float64`            | Custom metric value (nullable)            | `42.7`, `1.0` or `null`                          |
| `ff_value`        | `dictionary<string>` | Feature flag value (nullable, S.category) | `'true'`, `'false'`, `'blue'`, `'100'` or `null` |

**Note**: Feature flag names are stored in the unified `message` column for `ff-access` and `ff-usage` entries. The
`ff_value` column uses `S.category()` (dictionary encoding) because flag values repeat frequently (e.g., `true`/`false`,
`'blue'`/`'green'`/`'red'`, etc.).

## Complete Trace Example: User Registration Flow <a id="smoo/lmao!n/arrow-table.example"></a>

This example shows a complete user registration request with multiple spans, HTTP calls, database operations, and
console.log compatibility traces.

**Note on Span IDs**: For readability, this example shows only the `span_id` component (1, 2, 3...). In the actual Arrow
output, span identification uses separate columns: `thread_id` (uint64), `span_id` (uint32), `parent_thread_id` (uint64,
nullable), and `parent_span_id` (uint32, nullable). For single-process traces, all spans share the same `thread_id`:

```
-- Example table representation:
thread_id: 0x1a2b3c4d5e6f7890, span_id: 1, parent_thread_id: null, parent_span_id: null
thread_id: 0x1a2b3c4d5e6f7890, span_id: 2, parent_thread_id: 0x1a2b3c4d5e6f7890, parent_span_id: 1
```

| trace_id     | thread_id            | span_id | parent_thread_id     | parent_span_id | timestamp                  | entry_type   | package_name              | package_file                   | message                                         | http_status | http_method | http_url                               | http_duration | db_query                                                                | db_duration | db_rows | db_table | user_id         | business_metric | ff_value |
| ------------ | -------------------- | ------- | -------------------- | -------------- | -------------------------- | ------------ | ------------------------- | ------------------------------ | ----------------------------------------------- | ----------- | ----------- | -------------------------------------- | ------------- | ----------------------------------------------------------------------- | ----------- | ------- | -------- | --------------- | --------------- | -------- |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 1       | null                 | null           | `2024-01-01T10:00:00.000Z` | `span-start` | `@mycompany/user-service` | `src/controllers/user.ts`      | `register-user`                                 | null        | null        | null                                   | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 1       | null                 | null           | `2024-01-01T10:00:00.002Z` | `ff-access`  | `@mycompany/user-service` | `src/controllers/user.ts`      | `advancedValidation`                            | null        | null        | null                                   | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | `true`   |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 1       | null                 | null           | `2024-01-01T10:00:00.005Z` | `info`       | `@mycompany/user-service` | `src/controllers/user.ts`      | `Starting registration for {userId}`            | null        | null        | null                                   | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 2       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.010Z` | `span-start` | `@mycompany/user-service` | `src/services/validation.ts`   | `validate-email`                                | null        | null        | null                                   | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 2       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.015Z` | `tag`        | `@mycompany/user-service` | `src/services/validation.ts`   | `validate-email`                                | 200         | `POST`      | `https://api.*****.com/validate-email` | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 2       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.045Z` | `tag`        | `@mycompany/user-service` | `src/services/validation.ts`   | `validate-email`                                | 200         | `POST`      | `https://api.*****.com/validate-email` | 30.2          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 2       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.046Z` | `span-ok`    | `@mycompany/user-service` | `src/services/validation.ts`   | `validate-email`                                | null        | null        | null                                   | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 3       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.050Z` | `span-start` | `@mycompany/user-service` | `src/repositories/user.ts`     | `check-user-exists`                             | null        | null        | null                                   | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 3       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.052Z` | `tag`        | `@mycompany/user-service` | `src/repositories/user.ts`     | `check-user-exists`                             | null        | null        | null                                   | null          | `SELECT id FROM users WHERE email = ?`                                  | null        | null    | `users`  | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 3       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.067Z` | `tag`        | `@mycompany/user-service` | `src/repositories/user.ts`     | `check-user-exists`                             | null        | null        | null                                   | null          | `SELECT id FROM users WHERE email = ?`                                  | 15.3        | 0       | `users`  | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 3       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.068Z` | `debug`      | `@mycompany/user-service` | `src/repositories/user.ts`     | `User does not exist, proceeding with creation` | null        | null        | null                                   | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 3       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.069Z` | `span-ok`    | `@mycompany/user-service` | `src/repositories/user.ts`     | `check-user-exists`                             | null        | null        | null                                   | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 4       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.070Z` | `span-start` | `@mycompany/user-service` | `src/repositories/user.ts`     | `create-user`                                   | null        | null        | null                                   | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 4       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.072Z` | `tag`        | `@mycompany/user-service` | `src/repositories/user.ts`     | `create-user`                                   | null        | null        | null                                   | null          | `INSERT INTO users (email, password_hash, created_at) VALUES (?, ?, ?)` | null        | null    | `users`  | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 4       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.095Z` | `tag`        | `@mycompany/user-service` | `src/repositories/user.ts`     | `create-user`                                   | null        | null        | null                                   | null          | `INSERT INTO users (email, password_hash, created_at) VALUES (?, ?, ?)` | 23.1        | 1       | `users`  | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 4       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.096Z` | `span-ok`    | `@mycompany/user-service` | `src/repositories/user.ts`     | `create-user`                                   | null        | null        | null                                   | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 5       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.100Z` | `span-start` | `@mycompany/user-service` | `src/services/notification.ts` | `send-welcome-email`                            | null        | null        | null                                   | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 5       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.105Z` | `tag`        | `@mycompany/user-service` | `src/services/notification.ts` | `send-welcome-email`                            | 202         | `POST`      | `https://email.*****.com/send`         | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 5       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.245Z` | `tag`        | `@mycompany/user-service` | `src/services/notification.ts` | `send-welcome-email`                            | 202         | `POST`      | `https://email.*****.com/send`         | 140.3         | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 5       | `0x1a2b3c4d5e6f7890` | 1              | `2024-01-01T10:00:00.246Z` | `span-ok`    | `@mycompany/user-service` | `src/services/notification.ts` | `send-welcome-email`                            | null        | null        | null                                   | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 1       | null                 | null           | `2024-01-01T10:00:00.250Z` | `tag`        | `@mycompany/user-service` | `src/controllers/user.ts`      | `register-user`                                 | null        | null        | null                                   | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | 1.0             | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 1       | null                 | null           | `2024-01-01T10:00:00.251Z` | `info`       | `@mycompany/user-service` | `src/controllers/user.ts`      | `Registration completed for {userId}`           | null        | null        | null                                   | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |
| `req-abc123` | `0x1a2b3c4d5e6f7890` | 1       | null                 | null           | `2024-01-01T10:00:00.252Z` | `span-ok`    | `@mycompany/user-service` | `src/controllers/user.ts`      | `register-user`                                 | null        | null        | null                                   | null          | null                                                                    | null        | null    | null     | `0x8a7b6c5d...` | null            | null     |

## The `message` System Column <a id="smoo/lmao!n/arrow-table-message"></a>

### Unified Purpose <a id="smoo/lmao!n/arrow-table-message.unified"></a>

The `message` column serves different purposes based on entry type:

- **For span entries** (`span-start`, `span-ok`, `span-err`): Contains the **span name**
- **For exception entries** (`span-exception`): Contains the **exception message**
- **For log entries** (`info`, `debug`, `warn`, `error`): Contains the **message template**
- **For feature flag entries** (`ff-access`, `ff-usage`): Contains the **flag name**

| Entry Type                          | `message` Contains                                                                                     | `uint64_value` Contains     |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------ | --------------------------- |
| `span-start`, `span-ok`, `span-err` | Span name (e.g., `'create-user'`)                                                                      | User `.uint64()` value      |
| `span-exception`                    | Outer `Error` message (e.g., `'x is not a function'`), or `<typeof>: <String(value)>`, bounded per 01h | -                           |
| `info`, `debug`, `warn`, `error`    | Log message template (e.g., `'User {userId} created'`)                                                 | User `.uint64()` value      |
| `ff-access`, `ff-usage`             | Flag name (e.g., `'advancedValidation'`, `'darkMode'`)                                                 | -                           |
| `period-start`                      | -                                                                                                      | Period start timestamp (ns) |
| `op-*` (all 8 op metric types)      | Op name (e.g., `'GET'`, `'createUser'`)                                                                | Metric value (count or ns)  |
| `buffer-*` (all 3 buffer types)     | -                                                                                                      | Writes, spans, or capacity  |

### Format String Pattern (CRITICAL) <a id="smoo/lmao!n/arrow-table-message.format-string"></a>

**Log messages use FORMAT STRINGS, not interpolated strings.**

When you write:

```typescript
// Inside an op function:
const myOp = defineOp('myOp', async ({ log, ok }) => {
  log.info('User {userId} created with {itemCount} items', { userId: 123, itemCount: 5 });
  return ok(null);
});
```

The system stores:

| Column      | Value                                            |
| ----------- | ------------------------------------------------ |
| `message`   | `'User {userId} created with {itemCount} items'` |
| `userId`    | `123`                                            |
| `itemCount` | `5`                                              |

**The message is NOT interpolated.** The target template `'User {userId} created...'` is stored verbatim in the
`message` column, while actual values (`123`, `5`) are stored in their respective typed attribute columns.

### Why This Design? <a id="smoo/lmao!n/arrow-table-message.why"></a>

**1. Efficient Storage via String Interning (S.category)**

```typescript
// In systemSchema:
message: S.category(),  // Span name, log message template, exception message, OR flag name
```

The `message` column uses `S.category()` type, which means:

- Templates are **string-interned** - each unique template stored once
- Repeated log messages (even with different values) share the same interned template
- Much more efficient than storing `"User 123 created"`, `"User 456 created"`, `"User 789 created"` as separate strings

**2. Better Analytics Through Template Grouping**

Because templates are stored separately from values, you can:

```sql
-- Find all occurrences of a specific log pattern
SELECT * FROM traces WHERE message = 'User {userId} created with {itemCount} items';

-- Group by log template to find most frequent messages
SELECT message, count(*) as occurrences
FROM traces
WHERE entry_type IN ('info', 'debug', 'warn', 'error')
GROUP BY message
ORDER BY occurrences DESC;

-- Analyze specific template with different values
SELECT userId, itemCount, timestamp
FROM traces
WHERE message = 'User {userId} created with {itemCount} items'
ORDER BY timestamp;
```

**3. Simpler Schema - One Column for Multiple Purposes**

Instead of separate `span_name`, `message`, and `ffName` columns (most always null), we have:

- Single `message` column that's always populated for relevant entry types
- Reduces schema complexity
- Better column utilization (less sparsity)
- Consistent pattern across all entry types

### Example Data <a id="smoo/lmao!n/arrow-table-message.example"></a>

| entry_type   | message                                          | userId | itemCount |
| ------------ | ------------------------------------------------ | ------ | --------- |
| `span-start` | `'create-user'`                                  | `123`  | `null`    |
| `info`       | `'User {userId} created with {itemCount} items'` | `123`  | `5`       |
| `debug`      | `'Processing batch for {userId}'`                | `123`  | `null`    |
| `span-ok`    | `'create-user'`                                  | `123`  | `null`    |

### Contrast with Traditional Logging <a id="smoo/lmao!n/arrow-table-message.contrast"></a>

**Traditional (interpolated strings):**

```typescript
console.log(`User ${userId} created with ${itemCount} items`);
// Stores: "User 123 created with 5 items" - unique string, no structure
```

**LMAO (format strings):**

```typescript
// Inside an op function:
log.info('User {userId} created with {itemCount} items', { userId: 123, itemCount: 5 });
// Stores: template in message, values in typed columns - structured, queryable
```

## Key Patterns in the Data <a id="smoo/lmao!n/arrow-table.patterns"></a>

### 1. Span Hierarchy & Lifecycle <a id="smoo/lmao!n/arrow-table.patterns-hierarchy"></a>

- **Root span** (span_id=1): `register-user` with no parent
- **Child spans** (span_id=2,3,4,5): All have parent_span_id=1
- **Span lifecycle**: `span-start` → entries → `span-ok`/`span-err`/`span-exception`
- **Success/failure tracking**: `span-ok` vs `span-err` vs `span-exception` captures span outcome without extra columns

### 2. Structured Logging via Entry Type Enum <a id="smoo/lmao!n/arrow-table.patterns-structured"></a>

- **Log levels with structure**: `log.info('Template {var}', { var: value })` → `entry_type='info'` with typed
  attributes
- **Template storage**: Log message TEMPLATES stored in unified `message` column (NOT interpolated strings)
- **Values in attribute columns**: Actual values stored separately in typed columns for type safety and queryability
- **Optional attributes**: Structured data can accompany log messages
- **Gradual migration**: Familiar log levels but with structured data instead of string concatenation

### 3. Entry Type System <a id="smoo/lmao!n/arrow-table.patterns-entry-types"></a>

The `entry_type` column uses a dictionary-encoded enum that covers all possible trace events. For complete definitions
and low-level API details, see **[Entry Types and Logging Primitives](./01h_entry_types_and_logging_primitives.md)**.

**Entry Types** (26 total, `ENTRY_TYPE_NAMES` in `packages/2-storage/lmao/crates/lmao-core/schema/systemSchema.ts`):

- **Span lifecycle** (5): `span-start`, `span-ok`, `span-err`, `span-exception`, `span-retry`
- **Log levels** (5): `trace`, `debug`, `info`, `warn`, `error`
- **Feature flags** (2): `ff-access`, `ff-usage`
- **Metrics - Period** (1): `period-start`
- **Metrics - Op** (8): `op-invocations`, `op-errors`, `op-exceptions`, `op-duration-total`, `op-duration-ok`,
  `op-duration-err`, `op-duration-min`, `op-duration-max`
- **Metrics - Buffer** (3): `buffer-writes`, `buffer-spans`, `buffer-capacity`
- **Signals** (2): `signal-admitted`, `signal-routed`

**Key Benefits**:

- **Dictionary encoding**: Entry type strings stored once, referenced by index (1 byte per row)
- **Self-documenting**: `op-invocations` is clearer than generic `metric` + `name` columns
- **Unified system**: All trace events (including metrics) use the same table and flush path

### 4. Metrics as Structured Logs <a id="smoo/lmao!n/arrow-table.patterns-metrics"></a>

Metrics are emitted during flush cycles as structured log rows. This design avoids a separate metrics infrastructure -
same Arrow table, same query tools, same export path.

**Example Metrics Rows** (all from same flush have identical `timestamp`):

| timestamp | thread_id | package_name | entry_type        | message | uint64_value |
| --------- | --------- | ------------ | ----------------- | ------- | ------------ |
| 1000      | 1         | @myco/http   | period-start      |         | 0            |
| 1000      | 1         | @myco/http   | op-invocations    | GET     | 1523         |
| 1000      | 1         | @myco/http   | op-errors         | GET     | 8            |
| 1000      | 1         | @myco/http   | op-exceptions     | GET     | 4            |
| 1000      | 1         | @myco/http   | op-duration-total | GET     | 68535000000  |
| 1000      | 1         | @myco/http   | op-duration-ok    | GET     | 65000000000  |
| 1000      | 1         | @myco/http   | op-duration-err   | GET     | 3535000000   |
| 1000      | 1         | @myco/http   | op-duration-min   | GET     | 2100000      |
| 1000      | 1         | @myco/http   | op-duration-max   | GET     | 1203500000   |
| 1000      | 0         | @myco/http   | period-start      |         | 1000         |
| 1000      | 0         | @myco/http   | buffer-writes     |         | 2800         |
| 1000      | 0         | @myco/http   | buffer-spans      |         | 47           |
| 1000      | 0         | @myco/http   | buffer-capacity   |         | 64           |

Buffer rows come from each SpanBuffer class's `stats` (`createCapacityStatsTable`,
`packages/2-storage/lmao/src/lib/arrow/capacityStats.ts`): four rows per class, `period-start` (value: the period start
in ns), `buffer-writes`, `buffer-spans` and `buffer-capacity`, attributed to the class's `OpMetadata`. They belong to no
span, so `thread_id` and `span_id` are 0 and the parent columns are null. Utilization is the capacity tuner's signal,
`buffer-writes / (buffer-spans × (buffer-capacity − 2))`: here 2800 / (47 × 62) ≈ 0.96.

**Why This Design**:

1. **Same infrastructure**: No separate metrics store, exporter, or query language
2. **Specific entry types**: `op-invocations` is self-documenting (vs generic `metric` + `name` columns)
3. **Duration by outcome**: `op-duration-ok` vs `op-duration-err` reveals if errors are fast-fails or slow timeouts
4. **Period boundaries**: `period-start` with nanosecond timestamp enables calculating period duration

**Query Example**:

```sql
-- Op performance summary for last hour
SELECT
  message as op_name,
  sum(CASE WHEN entry_type = 'op-invocations' THEN uint64_value END) as invocations,
  sum(CASE WHEN entry_type = 'op-errors' THEN uint64_value END) as errors,
  sum(CASE WHEN entry_type = 'op-duration-total' THEN uint64_value END) / 1e9 as total_seconds,
  max(CASE WHEN entry_type = 'op-duration-max' THEN uint64_value END) / 1e6 as max_ms
FROM traces
WHERE entry_type LIKE 'op-%'
  AND timestamp > now() - interval 1 hour
GROUP BY message
ORDER BY invocations DESC;
```

### 5. Library Integration <a id="smoo/lmao!n/arrow-table.patterns-library"></a>

- **HTTP entries**: Multiple rows for single request (start tag, end tag with duration)
- **Database entries**: Query logged, then duration and row count added
- **Attribute isolation**: Each library's attributes are cleanly separated in dedicated columns

### 6. Feature Flag Integration via Entry Type Enum <a id="smoo/lmao!n/arrow-table.patterns-feature-flags"></a>

- **Flag evaluation**: `ff-access` entry types capture when flags are checked
- **Usage tracking**: `ff-usage` entry types capture when flag-gated features are used
- **Context via attributes**: Flag evaluation context stored in regular attribute columns (user_id, user_plan, etc.)
- **Type safety**: Feature flag context uses same typed attribute system as other entry types
- **Query efficiency**: No JSON parsing needed - direct column access for flag context

### 7. Sparse Data Efficiency <a id="smoo/lmao!n/arrow-table.patterns-sparse"></a>

- **Core columns always present**: 9 system columns in every row (8 eager + 1 lazy `uint64_value` when used)
- **Attribute columns sparse**: Library-specific columns mostly null
- **Efficient storage**: Arrow's null bitmap handles sparsity with minimal overhead
- **Targeted information**: Each row contains only relevant attributes

## ClickHouse Query Examples <a id="smoo/lmao!n/arrow-table.queries"></a>

### Request Performance Analysis <a id="smoo/lmao!n/arrow-table.queries-request-perf"></a>

```sql
-- Average request duration by endpoint
SELECT
  trace_id,
  max(timestamp) - min(timestamp) as total_duration_ms,
  count(*) as total_entries,
  count(CASE WHEN entry_type = 'span-start' THEN 1 END) as span_count
FROM traces
WHERE package_name = '@mycompany/user-service'
  AND package_file = 'src/controllers/user.ts'
  AND message = 'register-user'
GROUP BY trace_id
ORDER BY total_duration_ms DESC
LIMIT 10;
```

### Database Performance Monitoring <a id="smoo/lmao!n/arrow-table.queries-db-perf"></a>

```sql
-- Slow database queries
SELECT
  db_table,
  db_query,
  avg(db_duration) as avg_duration,
  max(db_duration) as max_duration,
  count(*) as query_count
FROM traces
WHERE db_duration IS NOT NULL
  AND db_duration > 100  -- Queries slower than 100ms
GROUP BY db_table, db_query
ORDER BY avg_duration DESC;
```

### HTTP Error Analysis <a id="smoo/lmao!n/arrow-table.queries-http-error"></a>

```sql
-- HTTP error rates by service
SELECT
  package_name,
  package_file,
  message as span_name,
  count(*) as total_requests,
  count(CASE WHEN http_status >= 400 THEN 1 END) as error_count,
  (error_count / total_requests) * 100 as error_rate_percent
FROM traces
WHERE http_status IS NOT NULL
GROUP BY package_name, package_file, message
HAVING total_requests > 100  -- Only services with significant traffic
ORDER BY error_rate_percent DESC;
```

### User Journey Analysis <a id="smoo/lmao!n/arrow-table.queries-user-journey"></a>

```sql
-- Trace user journey through registration flow
SELECT
  span_id,
  parent_span_id,
  package_name,
  package_file,
  message,
  entry_type,
  timestamp,
  CASE
    WHEN entry_type IN ('info', 'debug', 'warn', 'error') THEN message  -- Log template
    WHEN http_url IS NOT NULL THEN concat('HTTP ', http_method, ' ', http_url)
    WHEN db_query IS NOT NULL THEN concat('DB: ', db_table)
    ELSE message  -- Span name
  END as description
FROM traces
WHERE trace_id = 'req-abc123'
ORDER BY timestamp;
```

### Structured Logging Analysis <a id="smoo/lmao!n/arrow-table.queries-structured-logging"></a>

```sql
-- Analyze structured logging usage patterns
-- Note: message contains MESSAGE TEMPLATES, not interpolated strings
SELECT
  package_name,
  package_file,
  entry_type as log_level,
  count(*) as message_count,
  count(DISTINCT trace_id) as trace_count,
  count(DISTINCT message) as unique_templates,  -- Templates, not interpolated messages!
  count(CASE WHEN http_status IS NOT NULL OR user_id IS NOT NULL THEN 1 END) as structured_entries
FROM traces
WHERE entry_type IN ('info', 'debug', 'warn', 'error')
GROUP BY package_name, package_file, entry_type
ORDER BY message_count DESC;

-- Find most common log message templates
SELECT
  message as template,
  count(*) as occurrences,
  count(DISTINCT trace_id) as unique_traces
FROM traces
WHERE entry_type IN ('info', 'debug', 'warn', 'error')
GROUP BY message
ORDER BY occurrences DESC
LIMIT 20;
```

### Feature Flag Analysis <a id="smoo/lmao!n/arrow-table.queries-feature-flag"></a>

```sql
-- Feature flag usage and performance impact
-- Note: flag name is in the unified `message` column, value in `ff_value`
SELECT
  message as flag_name,
  ff_value,
  count(*) as access_count,
  count(DISTINCT trace_id) as trace_count,
  avg(CASE WHEN ff_value = 'true' THEN 1.0 ELSE 0.0 END) as enabled_ratio
FROM traces
WHERE entry_type = 'ff-access'
GROUP BY message, ff_value
ORDER BY access_count DESC;

-- Correlation between feature flags and request performance by user plan
WITH flag_traces AS (
  SELECT DISTINCT trace_id, message as flag_name, ff_value, user_id
  FROM traces
  WHERE entry_type = 'ff-access' AND message = 'advancedValidation'
),
user_plans AS (
  SELECT DISTINCT trace_id, user_plan
  FROM traces
  WHERE user_plan IS NOT NULL
),
trace_performance AS (
  SELECT
    trace_id,
    max(timestamp) - min(timestamp) as duration_ms
  FROM traces
  GROUP BY trace_id
)
SELECT
  ft.ff_value,
  up.user_plan,
  avg(tp.duration_ms) as avg_duration,
  count(*) as request_count
FROM flag_traces ft
JOIN user_plans up ON ft.trace_id = up.trace_id
JOIN trace_performance tp ON ft.trace_id = tp.trace_id
GROUP BY ft.ff_value, up.user_plan;
```

### Op and Buffer Metrics Analysis <a id="smoo/lmao!n/arrow-table.queries-op-buffer-metrics"></a>

```sql
-- Op performance dashboard by package
SELECT
  package_name,
  message as op_name,
  sum(CASE WHEN entry_type = 'op-invocations' THEN uint64_value END) as invocations,
  sum(CASE WHEN entry_type = 'op-errors' THEN uint64_value END) as errors,
  sum(CASE WHEN entry_type = 'op-exceptions' THEN uint64_value END) as exceptions,
  sum(CASE WHEN entry_type = 'op-duration-total' THEN uint64_value END) / 1e9 as total_sec,
  sum(CASE WHEN entry_type = 'op-duration-ok' THEN uint64_value END) / 1e9 as ok_sec,
  sum(CASE WHEN entry_type = 'op-duration-err' THEN uint64_value END) / 1e9 as err_sec,
  max(CASE WHEN entry_type = 'op-duration-max' THEN uint64_value END) / 1e6 as max_ms,
  min(CASE WHEN entry_type = 'op-duration-min' THEN uint64_value END) / 1e6 as min_ms
FROM traces
WHERE entry_type LIKE 'op-%'
  AND timestamp > now() - interval 1 hour
GROUP BY package_name, message
ORDER BY invocations DESC;

-- Error rate by op (errors are expected, exceptions are bugs)
SELECT
  message as op_name,
  sum(CASE WHEN entry_type = 'op-invocations' THEN uint64_value END) as total,
  sum(CASE WHEN entry_type = 'op-errors' THEN uint64_value END) as errors,
  sum(CASE WHEN entry_type = 'op-exceptions' THEN uint64_value END) as exceptions,
  errors * 100.0 / total as error_rate_pct,
  exceptions * 100.0 / total as exception_rate_pct
FROM traces
WHERE entry_type IN ('op-invocations', 'op-errors', 'op-exceptions')
GROUP BY message
HAVING total > 100
ORDER BY exception_rate_pct DESC;

-- Latency analysis: are errors fast-fails or slow timeouts?
SELECT
  message as op_name,
  sum(CASE WHEN entry_type = 'op-duration-ok' THEN uint64_value END) /
    nullif(sum(CASE WHEN entry_type = 'op-invocations' THEN uint64_value END) -
           sum(CASE WHEN entry_type = 'op-errors' THEN uint64_value END) -
           sum(CASE WHEN entry_type = 'op-exceptions' THEN uint64_value END), 0) / 1e6 as avg_ok_ms,
  sum(CASE WHEN entry_type = 'op-duration-err' THEN uint64_value END) /
    nullif(sum(CASE WHEN entry_type = 'op-errors' THEN uint64_value END), 0) / 1e6 as avg_err_ms,
  CASE
    WHEN avg_err_ms < avg_ok_ms * 0.5 THEN 'fast-fail'
    WHEN avg_err_ms > avg_ok_ms * 2 THEN 'slow-timeout'
    ELSE 'similar'
  END as error_pattern
FROM traces
WHERE entry_type LIKE 'op-%'
GROUP BY message
ORDER BY avg_err_ms DESC;

-- Buffer health: utilization per buffer class and period, as the capacity tuner computes it
-- (above 1 means spans overflow; below 0.5 means capacity is wasted)
SELECT
  timestamp as period_start,
  package_name,
  package_file,
  sum(CASE WHEN entry_type = 'buffer-writes' THEN uint64_value END) as total_writes,
  sum(CASE WHEN entry_type = 'buffer-spans' THEN uint64_value END) as spans_created,
  max(CASE WHEN entry_type = 'buffer-capacity' THEN uint64_value END) as capacity,
  total_writes / nullif(spans_created * (capacity - 2), 0) as utilization
FROM traces
WHERE entry_type IN ('buffer-writes', 'buffer-spans', 'buffer-capacity')
GROUP BY timestamp, package_name, package_file
ORDER BY utilization DESC;
```

## Performance Characteristics <a id="smoo/lmao!n/arrow-table.perf"></a>

### Per-request flush and effective-memory gate

Every request→trace→Arrow benchmark includes both conversion passes, tree/overflow traversal, dictionary/UTF-8 work,
null handling, Batch/Column/Table wrappers, lease acquisition/release, and a consumer-visible semantic checksum.
Transport batching cannot replace per-request measurements.

Effective memory is peak/retained JS heap plus external backing stores, committed WASM pages/fragmentation, Arrow-owned
output, active-lease pinned bytes, dictionaries/caches, temporary concatenation/null/UTF-8 buffers, and allocator/GC
overhead. Report logical payload, copied bytes, wrapper allocations, chunk count, and lease-pinned bytes separately.

Arrow Mitata scenarios MUST follow
[01b1 §Required Mitata Protocol](./01b1_buffer_performance_optimizations.md#smoo/lmao!n/buffer-perf-benchmark-protocol):
use position-balanced plugin-off, plugin-on/current, and candidates with machine-readable raw samples and publish
p50/p95/p99/p99.9 plus commit-message-ready summaries. Allocation/GC, copied-byte, wrapper, chunk, lease, and
effective-memory observations are auxiliary instrumentation alongside Mitata and may be unavailable. Reject checksum
changes, lease violations, hidden source mutation, unbounded retained memory, per-value append, or regressions beyond
the predeclared noise gate.

### Timestamp Precision (High-Resolution Anchored Design) <a id="smoo/lmao!n/arrow-table.perf-timestamp"></a>

The timestamp system uses a high-precision anchored design that captures a single time reference at trace root creation,
then uses high-resolution timers for all subsequent timestamps. See
[Columnar Buffer Architecture](./01b_columnar_buffer_architecture.md) for full implementation details.

**Core Design**:

- ONE `Date.now()` captured at trace root (TraceRoot creation via `Tracer.trace()`)
- ONE high-resolution timer captured at trace root (`performance.now()` or `process.hrtime.bigint()`)
- All subsequent timestamps: `anchorEpochMicros + (highResNow - anchorHighRes) * scale`

**Platform Implementations**:

- **Browser**: `performance.now()` deltas from anchor
  - ~5μs resolution for sub-millisecond precision
  - No `Date.now()` calls per span
  - Stored as `timestamp[ns]` (nanosecond) in Arrow
- **Node.js**: `process.hrtime.bigint()` deltas from anchor
  - Nanosecond precision available, stored directly
  - Full nanosecond precision preserved
  - Arrow type: `timestamp[ns]` (nanosecond)
- **Fallback**: `Date.now()` (millisecond precision)
  - Used when high-resolution timing is unavailable
  - Converted to nanoseconds for consistency
  - Arrow type: `timestamp[ns]` (nanosecond)

**Hot Path Storage**: Timestamps use `BigInt64Array`. For an existing buffer, the fixed store is part of the warmed
zero-new-heap-allocation target; trace-anchor setup and fallback timestamp APIs are outside that target.

**Cold Path Conversion**: Converted to Arrow `TimestampNanosecond` type, compatible with ClickHouse `DateTime64(9)`.

**Precision Guarantees**:

- **Storage**: Nanoseconds stored as `BigInt64Array`
- **Safe Range**: BigInt64 can represent nanoseconds for ~292 years from epoch (signed 64-bit)
  - Well beyond any practical trace lifetime
  - **Conclusion**: Full nanosecond precision preserved without loss
- **Why Nanoseconds**:
  - Sub-microsecond precision for detailed performance analysis
  - Compatible with ClickHouse `DateTime64(9)`
  - Matches Arrow's native timestamp precision

**Date.now() Usage**:

- ❌ **NEVER** use `Date.now()` for trace timestamps (use anchored approach)
- ✅ **OK** to use `Date.now()` for scheduling, file naming, system metadata

**Benefits**:

- No new timestamp-object allocation required by the warmed fixed store itself
- Sub-millisecond precision enables detailed performance analysis
- All spans in trace share same anchor (comparable, consistent)
- DST/NTP safe - anchor per trace, traces are short-lived
- Safe numeric conversion until year 2255

### Storage Efficiency <a id="smoo/lmao!n/arrow-table.perf-storage"></a>

- **Dictionary encoding**: Module names, span names, HTTP methods stored once
- **Null bitmap compression**: Sparse columns compressed efficiently
- **Type optimization**: Appropriate numeric types minimize storage
- **Parquet compression**: Additional compression when written to storage
- **Timestamp precision**: Platform-optimized precision minimizes storage while maximizing accuracy

### Query Performance <a id="smoo/lmao!n/arrow-table.perf-query"></a>

- **Columnar scanning**: Only relevant columns read for queries
- **Predicate pushdown**: Filters applied at storage level
- **Parallel processing**: ClickHouse can parallelize across columns
- **Index support**: Dictionary columns enable efficient filtering
- **Timestamp indexing**: Nanosecond/microsecond precision enables precise time-based queries

### Data Characteristics <a id="smoo/lmao!n/arrow-table.perf-data"></a>

- **High sparsity**: Most columns null for most rows (efficient with Arrow nulls)
- **Temporal ordering**: Timestamp allows efficient time-range queries
- **Hierarchical structure**: Span relationships enable trace reconstruction
- **Multi-dimensional**: Can slice by module, user, time, or entry type

## Arrow Conversion Interface <a id="smoo/lmao!n/arrow-table.interface"></a>

The conversion from LMAO's trace buffers to Arrow tables uses a **two-pass tree conversion** approach for optimal memory
efficiency and shared dictionaries.

**For complete details on the two-pass approach, dictionary building, and UTF-8 caching, see:**
**[Tree Walker and Arrow Conversion](./01k_tree_walker_and_arrow_conversion.md)**

### Key Concepts <a id="smoo/lmao!n/arrow-table.interface-key-concepts"></a>

- **Two-pass conversion**: Pass 1 builds dictionaries, Pass 2 creates RecordBatches
- **No intermediate buffer collection**: Walk tree twice instead of collecting into an array
- **Shared dictionaries**: All RecordBatches reference the same dictionary vectors
- **UTF-8 caching**: Encode once, copy on reuse for repeated strings
- **Depth-first pre-order traversal**: Parents before children (optimal for queries and compression)
- **Buffer overflow handling**: Multiple buffers with same span_id yielded contiguously

## Implementation <a id="smoo/lmao!n/arrow-table-impl"></a>

The conversion lives in `packages/2-storage/lmao/src/lib/convertToArrow.ts` (`convertSpanTreeToArrowTable`, the two-pass
tree walk of [01k](./01k_tree_walker_and_arrow_conversion.md)). The back-end is `@uwdata/flechette`. Final contiguous
TypedArrays are wrapped by bounded views; overflow chains are wrapped chunk by chunk, and the one explicit bulk copy is
for a consumer that requires one contiguous region (the copy contract above). UTF-8/dictionary construction owns its
output, and every copied boundary is explicit. Helpers live in `packages/2-storage/arrow-builder/src/lib/arrow/data.ts`:

- `createUint8Data` / `createUint16Data` / `createUint32Data` / `createInt32Data` / `createFloat64Data` /
  `createBoolData` — primitive columns borrow bounded `values.subarray(0, length)` payloads under the applicable
  lifetime.
- `createUtf8Data` — plain UTF-8 columns from a packed `data` buffer + `Int32Array` offsets.
- `createDictionary8Data` / `createDictionary16Data` / `createDictionary32Data` — dictionary columns: an index array +
  the shared UTF-8 dictionary `Column`, the index width chosen by unique count.
- `concatenateUint8Arrays` / `concatenateFloat64Arrays` / `concatenateNullBitmaps`
  (`packages/2-storage/lmao/src/lib/arrow/utils.ts`) — buffer-chain concatenation across overflow buffers (one copy,
  still cheaper than per-value `append()`).

`convertToArrow.ts` itself drives `buildColumn` / `buildData` / `buildTable` over these primitives, plus
`buildTimestampColumn`, `buildEntryTypeColumn`, `buildPerBufferDictColumn`, and `buildBinaryColumnFromBuffers` for the
system columns. Dictionary building (`DictionaryBuilder`, `createSortedDictionary`) is the arrow-builder side of
[01k](./01k_tree_walker_and_arrow_conversion.md).

**Key Patterns**:

### Primitive Columns (Float64, Uint8, etc.) <a id="smoo/lmao!n/arrow-table-impl.primitive"></a>

```typescript
// Borrow bounded views from each physical chunk.
const valueArrays = buffers.map((buf) => buf.column.subarray(0, buf._writeIndex));
// Contiguous-consumer path: one Arrow-owned bulk concatenation copy, measured against the borrow.
const allValues = concatenateFloat64Arrays(valueArrays);
const { nullBitmap, nullCount } = concatenateNullBitmaps(buffers, columnName);
// Wrap as a flechette Batch; the bounded payload is borrowed, while view/Batch wrappers are counted
const batch = createFloat64Data(allValues, allValues.length, nullBitmap);
vectors.push(new Column([batch]));
```

### Dictionary Columns (enum, category, text) <a id="smoo/lmao!n/arrow-table-impl.dictionary"></a>

```typescript
// indices already in the correct width; the dictionary is the shared FinalizedDictionary
const batch = createDictionary8Data(indices, dict.data, dict.offsets, length, nullBitmap);
vectors.push(new Column([batch]));
```

**Performance Benefits**:

- **No per-value builder append** for bulk primitive columns
- **Bounded copies**: preserve chunks when possible; otherwise report one concatenation rather than repeated growth
- **Direct borrowing of JS-heap buffers**: borrowed source buffers stay alive under a lease; WASM-backed columns are
  copied
- **Dictionary efficiency**: compatible indices can be wrapped with the shared dictionary

## Integration Points <a id="smoo/lmao!n/arrow-table.integration"></a>

This Arrow table structure integrates with:

- **[Entry Types and Logging Primitives](./01h_entry_types_and_logging_primitives.md)**: Foundational entry type system
  and low-level logging API
- **[Columnar Buffer Architecture](./01b_columnar_buffer_architecture.md)**: Direct conversion from SpanBuffer columns.
  Also documents:
  - **Span identity**: packed `[threadId][spanId]` section in `_system` (plus the trace id for a root), with O(1)
    pointer-based `isParentOf()` / `isChildOf()`
  - **TraceId**: Branded string type with validation and W3C format generation
  - **ColumnBuffer Extension**: Mechanism for lmao to inject span-specific code into arrow-builder generated classes
- **[Library Integration Pattern](./01e_library_integration_pattern.md)**: Prefixed columns from different libraries
  cleanly separated
- **[Trace Context API Codegen](./01g_trace_context_api_codegen.md)**: Runtime generation of APIs that populate these
  Arrow columns
- **[Tree Walker and Arrow Conversion](./01k_tree_walker_and_arrow_conversion.md)**: Two-pass tree conversion with
  dictionary building, UTF-8 caching, and shared dictionaries across RecordBatches
- **Background Processing Pipeline**: Batch conversion from buffers to Arrow/Parquet
- **@uwdata/flechette batch.js**: Reference implementation for direct Arrow payload borrowing

The flat table structure enables rich analytical queries while maintaining the performance benefits of columnar storage
and efficient null handling.
