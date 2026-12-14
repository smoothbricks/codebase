# 01q: WASM Memory Architecture for SpanBuffer Storage <a id="smoo/lmao!n/wasm-mem"></a>

This spec defines the WASM memory architecture for SpanBuffer storage. The allocator, TypeScript wrapper, generated WASM
buffer strategy, packed span-superblock setup, trace-root writer, and synchronous conversion/release flow live under
`packages/2-storage/lmao/src/lib/wasm/`. `PhysicalLayoutPlan` lives in
`packages/2-storage/lmao/src/lib/physicalLayoutPlan.ts`. `VocabularyBinding`, `ArrowLease`, and the memory-epoch pin
govern Arrow output lifetime below. The Implementation Map names the source regions.

## Phase Contract <a id="smoo/lmao!n/wasm-mem.status-contract"></a>

The phases below govern the WASM allocator and the synchronous lifecycle. JS-buffer and WASM behavior are benchmarked
separately.

**Phases:** startup instantiates the memory/allocator and generated accessors. A cached physical descriptor packs each
root or child span's identity, system rows, and present numeric-family slabs into one aligned superblock; overflow
buffers allocate one identity-free superblock and retain their owner's identity pointer. One `create_and_start_span`
call allocates, clears, initializes identity, stamps row 0, and pre-arms row 1; one `create_overflow_span` call creates
overflow storage. JavaScript then creates the generated buffer object and its WASM views, while string arrays remain on
the JS heap. Warmed writes use fixed stores; freelist miss, overflow, and `memory.grow()` are slow paths. Conversion
reads WASM views synchronously and copies WASM-backed columns into Arrow-owned output; `releaseBuffer()` returns each
span tree superblock after conversion, or when the last `ArrowLease` on the tree is released. Cached TypedArray views
are recreated after growth.

**Write and flush contract:** startup performs `VocabularyBinding`; warmed fixed-capacity writes introduce zero new JS
heap allocations with monomorphic stores and one predictable branch; and flush copies WASM-backed columns into
Arrow-owned storage, so Arrow output never views WASM memory.

For measurement and acceptance gates, effective memory includes JS heap/view objects, every committed WASM page (live,
free, fragmented, or orphaned), Arrow output, temporary conversion buffers, caches, and allocator/GC metadata.
Measurements also include superblocks whose release an `ArrowLease` defers. Logical block bytes or freelist counters
alone are not memory usage.

## Overview <a id="smoo/lmao!n/wasm-mem.overview"></a>

This spec describes a WASM-based memory architecture for SpanBuffer columnar storage. The goal is to consolidate numeric
column data into WebAssembly memory for improved cache locality and explicit memory management, while keeping string
data in JavaScript.

## Motivation <a id="smoo/lmao!n/wasm-mem.motivation"></a>

### JavaScript-Heap Buffer Architecture <a id="smoo/lmao!n/wasm-mem.current-architecture"></a>

Each SpanBuffer owns separate JavaScript TypedArrays:

- `timestamp`: `BigInt64Array`
- `entry_type`: `Uint8Array`
- Per-column: `Float64Array`, `Uint32Array`, etc.
- Per-column nulls: `Uint8Array`

**Issues:**

- Each TypedArray is a separate GC-managed object
- Memory fragmentation across heap
- 64KB minimum for WASM Memory means per-SpanBuffer WASM is wasteful

### WASM Architecture <a id="smoo/lmao!n/wasm-mem.proposed-architecture"></a>

One `WebAssembly.Memory` per `OpContext`:

- All numeric columns for all spans from that OpContext share one memory
- Memory grows based on OpContext usage patterns
- Freelists enable memory reuse across traces
- String columns remain in JS (cold-path dictionary building)

## Design Principles <a id="smoo/lmao!n/wasm-mem.design-principles"></a>

1. **WASM per OpContext, not per SpanBuffer** - Amortizes 64KB minimum across many spans
2. **Freelist per size class** - Enables O(1) allocation/deallocation without fragmentation
3. **Strings stay in JS** - Dictionary building and UTF-8 encoding are cold-path operations
4. **Remap only on read** - Library column IDs are local; remapping happens at Arrow conversion through the span's
   `RemapDescriptor`
5. **Capacity-sized blocks** - All blocks in a freelist are identical size (capacity × element_size)

## Cross-Memory Invariants and Process Coexistence <a id="smoo/lmao!n/wasm-mem.process-coexistence"></a>

Each `WebAssembly.Memory` is private to its OpContext and its allocator. When many OpContexts — or other WASM-resident
subsystems with their own memories — share one Bun or browser process, coordination is by contract, never by a shared
allocator:

- **No cross-memory pointers.** Data leaves an OpContext memory only by copy: strings live on the JS heap, and Arrow
  conversion constructs or copies owned output. Aliasing bytes across memories is forbidden; this is what keeps
  independently designed allocators decoupled.
- **Footprint composes by addition.** Memory never shrinks — each OpContext is peak-sized for its own history — so a
  process's resident footprint is the sum of per-context peaks plus each co-resident subsystem's own peak-sizing
  behavior. Sizing a shared process adds those declared peaks; it never assumes sharing.
- **The tier ceiling bounds block growth.** Capacity tiers stop at 512; a span that outgrows its buffer chains an
  identity-free overflow superblock (`packages/2-storage/lmao/src/lib/wasm/WasmBufferStrategy.ts:169-178`) rather than
  minting a larger block, so one pathological trace grows by chaining instead of permanently raising a context's
  worst-case block size.

## Memory Layout <a id="smoo/lmao!n/wasm-mem.memory-layout"></a>

### OpContext WASM Memory <a id="smoo/lmao!n/wasm-mem.opcontext-wasm-memory"></a>

```
┌─────────────────────────────────────────────────────────────────┐
│ Module shadow stack (grows down from __stack_pointer)            │
├─────────────────────────────────────────────────────────────────┤
│ Module static data (.rodata, .data, .bss)                        │
│ - arena Header (192 bytes, 3 cache lines) at header_ptr():       │
│   bump_ptr, span_id_counter, alloc/free counts,                  │
│   28 tiered freelists (7 tiers × 4 size classes),                │
│   thread_id, freelist_identity                                   │
├──────────────────────────────────────────────────── __heap_base ┤
│ Allocated Blocks                                                 │
│ ┌─────────────┬─────────────┬─────────────┬─────────────┐       │
│ │ Span super- │ Span super- │ Overflow    │ Span super- │ ...   │
│ │ block (A1)  │ block (B1)  │ (A1)        │ block (A2)  │       │
│ └─────────────┴─────────────┴─────────────┴─────────────┘       │
├─────────────────────────────────────────────────────────────────┤
│ Free Space (bump allocation area)                                │
│                                            ↑ bump_ptr            │
└─────────────────────────────────────────────────────────────────┘
```

Blocks start at `__heap_base`, the first byte wasm-ld leaves free above the module's own stack and statics, so no
export's stack frame can land in span memory. The header is a static of the module; the host reads its address once from
`header_ptr()`.

### Header Structure (192 bytes, 3 cache lines) <a id="smoo/lmao!n/wasm-mem.header-structure-192-bytes-3-cache-lines"></a>

The header uses tiered freelists for buddy allocation. Each size class has 7 tiers corresponding to capacities 8, 16,
32, 64, 128, 256, 512. Offsets are from `header_ptr()`.

```
Offset  Size  Field
------  ----  -----
0       4     bump_ptr          // Next free byte for bump allocation
4       4     span_id_counter   // Global span ID counter (monotonically increasing)
8       4     alloc_count       // Total allocations (debug)
12      4     free_count        // Total frees (debug)
16      4     freelist_identity // Head of Identity block freelist (fixed size)
20      4     _pad0             // Alignment padding
24      8     thread_id         // Process/worker thread ID (set once from JS)
32      112   freelists[28]     // 7 tiers × 4 size classes = 28 freelists (112 bytes)
                                // Index = size_class * 7 + tier
                                // Size classes: 0=span_system, 1=col_1b, 2=col_4b, 3=col_8b
                                // Tiers: 0=cap8, 1=cap16, 2=cap32, 3=cap64, 4=cap128, 5=cap256, 6=cap512
144     1     thread_id_set     // 1 if thread_id has been set, 0 otherwise
145     47    _reserved         // Pad to 192 bytes (3 cache lines)
```

**Capacity per-call API**: Capacity is NOT stored in the header. Each `alloc_*` and `free_*` call takes capacity as a
parameter, allowing different OpContexts to share the same WASM memory with different capacities.

### Size Classes <a id="smoo/lmao!n/wasm-mem.size-classes"></a>

Each column block contains **both null bitmap and values** - they're always allocated together:

| Size Class  | Block Size                        | Used For                                          |
| ----------- | --------------------------------- | ------------------------------------------------- |
| Span System | `capacity × 9`                    | timestamp (8B) + entry_type (1B) per row          |
| 1B Column   | `ceil(capacity/8) + capacity × 1` | Null bitmap + Uint8 values (enum, boolean)        |
| 4B Column   | `ceil(capacity/8) + capacity × 4` | Null bitmap + Uint32/Float32 values               |
| 8B Column   | `ceil(capacity/8) + capacity × 8` | Null bitmap + Float64/BigInt64 values             |
| Identity    | 128 bytes (fixed)                 | write_index, span_id, trace_id (for root buffers) |

All capacity-dependent blocks are sized to enable **buddy allocation** - when capacity halves, block size halves
exactly:

- `span_system(C) = C × 9` → `span_system(C/2) = C/2 × 9 = span_system(C) / 2` ✓
- `col_1b(C) ≈ C × 1.125` → scales linearly with capacity ✓
- `col_4b(C) ≈ C × 4.125` → scales linearly with capacity ✓
- `col_8b(C) ≈ C × 8.125` → scales linearly with capacity ✓

**Note**: `writeIndex` was moved from span_system to the identity block to make span_system size exactly `C × 9`,
enabling clean buddy splits.

Block layout (column blocks):

```
┌─────────────────────────────────────────────────────────┐
│ Null bitmap: ceil(capacity/8) bytes                     │
├─────────────────────────────────────────────────────────┤
│ Values: capacity × element_size bytes                   │
└─────────────────────────────────────────────────────────┘
```

### Identity Block Layout <a id="smoo/lmao!n/wasm-mem.identity-block-layout"></a>

Each span has an identity block (128 bytes, fixed size) that stores per-span metadata:

```
Offset  Size  Field
------  ----  -----
0       4     write_index     // Current write position (hot path, at offset 0 for fast access)
4       4     span_id         // Unique span ID (from global counter)
8       1     trace_id_len    // Length of trace_id (0 for child buffers)
9       119   trace_id        // UTF-8 trace_id bytes (only for root buffers)
                              // Total: 4 + 4 + 1 + 119 = 128 bytes
```

**Root buffers** store the trace_id in their identity block. **Child buffers** have `trace_id_len = 0` and inherit
trace_id from their parent via the `_parent` buffer reference.

**Thread ID** is stored globally in the header (not per-span) since all spans in a process/worker share the same thread
ID.

## Buddy Allocation <a id="smoo/lmao!n/wasm-mem.buddy-allocation"></a>

### Why Buddy Allocation? <a id="smoo/lmao!n/wasm-mem.why-buddy-allocation"></a>

When capacity changes (e.g., self-tuning adjusts from 64 to 32 rows), blocks in the freelist become the wrong size.
Buddy allocation allows:

1. **Splitting**: A capacity-64 block can split into two capacity-32 blocks
2. **Merging**: Two adjacent capacity-32 blocks can merge into one capacity-64 block

This eliminates memory waste when capacity changes and enables memory compaction.

### Tiered Freelists <a id="smoo/lmao!n/wasm-mem.tiered-freelists"></a>

The allocator maintains 28 freelists organized by size class and capacity tier:

- **7 capacity tiers**: 8, 16, 32, 64, 128, 256, 512 (tier index 0-6)
- **4 size classes**: span_system, col_1b, col_4b, col_8b
- **Total**: 7 × 4 = 28 freelists

Freelist index: `size_class * NUM_TIERS + tier`

### Buddy Relationship <a id="smoo/lmao!n/wasm-mem.buddy-relationship"></a>

For capacity `C`, blocks can split/merge with capacity `C/2`:

| Size Class  | C=64 | C=32 | C=16 | Relationship                |
| ----------- | ---- | ---- | ---- | --------------------------- |
| span_system | 576  | 288  | 144  | `size(C) = 2 × size(C/2)` ✓ |
| col_1b      | 72   | 36   | 18   | `size(C) = 2 × size(C/2)` ✓ |
| col_4b      | 264  | 132  | 66   | `size(C) = 2 × size(C/2)` ✓ |
| col_8b      | 520  | 260  | 130  | `size(C) = 2 × size(C/2)` ✓ |

### Split Operation (allocAtTier) <a id="smoo/lmao!n/wasm-mem.split-operation-allocattier"></a>

When allocating a block for capacity tier `T` but freelist is empty:

1. Recursively try to allocate from tier `T+1`
2. If tier `T+1` returns a block, split it:
   - First half returned to caller
   - Second half pushed to tier `T` freelist
3. If all tiers exhausted, bump allocate at current tier

### Merge Operation (freeAtTier) - Address-Based <a id="smoo/lmao!n/wasm-mem.merge-operation-freeattier-address-based"></a>

When freeing a block at offset `O` with block size `B`:

1. **Check right neighbor** at `O + B`:
   - If found in freelist at same tier, remove it
   - Merge: freed block + right neighbor → parent at `O`
   - Recursively try to merge at tier `T+1`

2. **Check left neighbor** at `O - B`:
   - If found in freelist at same tier, remove it
   - Merge: left neighbor + freed block → parent at left neighbor's offset
   - Recursively try to merge at tier `T+1`

3. If no merge possible, push to freelist at tier `T`

### Address-Based Buddy Identification <a id="smoo/lmao!n/wasm-mem.address-based-buddy-identification"></a>

Buddies are identified by address arithmetic, not stored pointers:

- **Right buddy** of block at offset `O`: `O + block_size`
- **Left buddy** of block at offset `O`: `O - block_size`

This works for ALL adjacent blocks, not just those from the same split. When freeing, we scan the freelist for neighbors
at `O ± block_size`. If found, we merge.

**O(n) freelist scan**: `findAndRemoveByOffset` scans the freelist to find a neighbor. Freelists are expected to be
short in practice (typically 0-10 blocks), so O(n) is acceptable.

### Cascading Merge Behavior <a id="smoo/lmao!n/wasm-mem.cascading-merge-behavior"></a>

When blocks are allocated by splitting from the max tier (512), sibling blocks are left at every intermediate tier. When
freeing, merges cascade all the way back up:

```
Alloc(32) → bump alloc at tier 6 (512), split to:
  tier 5 (256): sibling pushed to freelist
  tier 4 (128): sibling pushed to freelist
  tier 3 (64):  sibling pushed to freelist
  tier 2 (32):  returned to caller

Free(32) → merge with tier-2 sibling → tier 3
         → merge with tier-3 sibling → tier 4
         → merge with tier-4 sibling → tier 5
         → merge with tier-5 sibling → tier 6 (max, stop)
```

The final merged block ends up at max tier (512).

## Freelist Implementation <a id="smoo/lmao!n/wasm-mem.freelist-implementation"></a>

### In-Block Freelist Metadata <a id="smoo/lmao!n/wasm-mem.zero-overhead-freelists"></a>

The freelist reuses a free block's payload for its next pointer, so it adds no **separate per-block side allocation**.
Header bytes, committed pages, fragmentation, orphaned blocks, and allocator work remain in effective-memory and
slow-path accounting.

This works because:

- A block is either **on the freelist** (free) OR **held by a SpanBuffer** (in use), never both
- When free, the null bitmap / values are garbage anyway
- All blocks are ≥ 4 bytes (minimum: 1B column with capacity=4 → 1 + 4 = 5 bytes)

### Block Lifecycle Diagram <a id="smoo/lmao!n/wasm-mem.block-lifecycle-diagram"></a>

```
═══════════════════════════════════════════════════════════════════════════════
STEP 1: BUMP ALLOCATE (first time, freelist empty)
═══════════════════════════════════════════════════════════════════════════════

    freelist_1b: 0 (empty)

    WASM Memory:
    ┌─────────────────────────────────────┐
    │ Block at offset 100                 │
    │ [uninitialized...................]  │
    └─────────────────────────────────────┘

    SpanBuffer holds offset 100               ← Caller holds the reference

═══════════════════════════════════════════════════════════════════════════════
STEP 2: BLOCK IN USE (SpanBuffer writes data)
═══════════════════════════════════════════════════════════════════════════════

    freelist_1b: 0 (empty, block is NOT on freelist)

    WASM Memory:
    ┌─────────────────────────────────────┐
    │ Block at offset 100                 │
    │ [nulls: 0x03][values: 1,2,0,0,...]  │  ← Valid data
    └─────────────────────────────────────┘

    SpanBuffer holds offset 100               ← Caller still holds reference

═══════════════════════════════════════════════════════════════════════════════
STEP 3: TRACE COMPLETES - BLOCK FREED
═══════════════════════════════════════════════════════════════════════════════

    free(100, SIZE_CLASS_1B) is called

    freelist_1b: 100 ──────────────────┐
                                       │
    WASM Memory:                       │
    ┌──────────────────────────────────▼──┐
    │ Block at offset 100                 │
    │ [next: 0][garbage...............]   │  ← First 4 bytes = next ptr
    └─────────────────────────────────────┘

    SpanBuffer is gone (trace completed)

═══════════════════════════════════════════════════════════════════════════════
STEP 4: ANOTHER BLOCK FREED (offset 200)
═══════════════════════════════════════════════════════════════════════════════

    free(200, SIZE_CLASS_1B) is called - pushes onto front of list

    freelist_1b: 200 ──────────────────┐
                                       │
    WASM Memory:                       │
    ┌──────────────────────────────────▼──┐
    │ Block at offset 200                 │
    │ [next: 100][garbage.............]   │ ─┐
    ├─────────────────────────────────────┤  │
    │ Block at offset 100                 │  │
    │ [next: 0][garbage...............]   │◄─┘
    └─────────────────────────────────────┘

    Freelist chain: 200 → 100 → 0 (end)

═══════════════════════════════════════════════════════════════════════════════
STEP 5: ALLOCATE (new trace starts, pops from freelist)
═══════════════════════════════════════════════════════════════════════════════

    alloc(SIZE_CLASS_1B) returns 200, updates head to 100

    freelist_1b: 100 ──────────────────┐
                                       │
    WASM Memory:                       │
    ┌─────────────────────────────────────┐
    │ Block at offset 200                 │
    │ [nulls: 0x00][values: 0,0,0,...]    │  ← Now in use (will be written)
    ├──────────────────────────────────▼──┤
    │ Block at offset 100                 │
    │ [next: 0][garbage...............]   │  ← Still on freelist
    └─────────────────────────────────────┘

    SpanBuffer holds offset 200               ← New caller holds reference
```

### Key Insight <a id="smoo/lmao!n/wasm-mem.key-insight"></a>

**A block is never on the freelist AND in use simultaneously.**

- **In use**: the owning SpanBuffer holds the offset. Freelist doesn't know about it.
- **Free**: Freelist head (or another free block's next pointer) holds the offset. No SpanBuffer references it.

The first 4 bytes serve dual purpose:

- When **free**: `next` pointer to chain free blocks, followed by cascading stats
- When **in use**: Start of null bitmap (overwritten with valid data)

### Minimum Capacity Requirement <a id="smoo/lmao!n/wasm-mem.minimum-capacity-requirement"></a>

For in-block freelist metadata to work, all blocks must be ≥ 4 bytes to hold the next pointer.

Smallest block is a 1B column: `ceil(capacity/8) + capacity × 1`

- capacity=4: `1 + 4 = 5 bytes` ✓
- capacity=3: `1 + 3 = 4 bytes` ✓ (exactly fits)
- capacity=2: `1 + 2 = 3 bytes` ✗ (too small!)

**Constraint: capacity ≥ 4** (which is reasonable - a span with fewer than 4 rows is unusual).

### Allocation Algorithm <a id="smoo/lmao!n/wasm-mem.allocation-algorithm"></a>

```
fn alloc(size_class: SizeClass) -> u32:
    head = freelist_heads[size_class]

    if head != 0:
        // Pop from freelist
        freelist_heads[size_class] = memory[head]  // read next pointer
        return head

    // Freelist empty - bump allocate
    block_size = getBlockSize(size_class)
    ptr = header.bump_ptr
    header.bump_ptr += block_size

    // Grow memory if needed
    if header.bump_ptr > memory.size():
        pages_needed = ceil((header.bump_ptr - memory.size()) / 65536)
        memory.grow(pages_needed)

    return ptr
```

### Deallocation Algorithm <a id="smoo/lmao!n/wasm-mem.deallocation-algorithm"></a>

```
fn free(offset: u32, size_class: SizeClass):
    // Push onto freelist
    old_head = freelist_heads[size_class]
    memory[offset] = old_head  // write next pointer
    freelist_heads[size_class] = offset
```

### Packed Span Superblocks <a id="smoo/lmao!n/wasm-mem.span-superblocks"></a>

`WasmPhysicalLayoutDescriptor` caches two immutable layouts per schema/capacity/message shape:

- `spanSuperblock`: `[identity (128B)][aligned system slab][aligned u8 slab?][aligned u32 slab?][aligned f64 slab?]`
- `overflowSuperblock`: `[aligned system slab][aligned u8 slab?][aligned u32 slab?][aligned f64 slab?]`

Offsets are relative to the allocation base. Root and child identity therefore remain at offset zero; overflow buffers
keep the original span's identity pointer and own only their identity-free superblock. String/category/text values
remain JavaScript arrays and are intentionally outside this allocation.

`create_and_start_span(...)` performs one `alloc_exact`, clears the complete region, initializes root or child identity,
stamps the span-start timestamp/type, pre-arms the span-exception terminal row, and sets `write_index = 2`.
`create_overflow_span(...)` performs the corresponding cleared allocation without identity or lifecycle initialization.
Both return zero on allocation or descriptor failure, so JavaScript never receives a partially live allocation.
`free_span_superblock(...)` releases the same base and byte length exactly once.

For any present block $i$ with byte length $b_i$ and alignment $a_i$, the old separate form consumed
$\operatorname{align}(p, \max(a_i,4))+\max(b_i,16)$ because `alloc_exact` reserves at least its 16-byte in-block
freelist metadata. The packed form consumes one 8-byte-aligned region with only inter-member alignment. Descriptor
construction asserts:

$$ \text{packed span bytes} \le \text{previous separate-allocation bytes} $$

and the same invariant for overflow buffers. Packing therefore cannot increase the allocator-visible live footprint; it
normally removes per-block minimum-size and alignment padding. It also changes span setup/release from identity +
system + one call per numeric family to one allocation export and one free export. JavaScript `TypedArray`/`DataView`
objects, string arrays, topology registration, scope state, overflow linking, and capacity tuning remain explicit host
work; this is allocation-call batching, not a zero-allocation claim.

### Freelist Statistics (In-Block Metadata) <a id="smoo/lmao!n/wasm-mem.freelist-statistics-zero-overhead"></a>

Since freed blocks have unused space after the `next` pointer, we store cascading statistics that aggregate as blocks
are pushed/popped. This is the `FreeBlock` struct (20 bytes):

```
Freed Block Layout (FreeBlock, 20 bytes):
Offset  Size  Field
------  ----  -----
0       4     next_ptr            // Pointer to next free block (0 = end of list)
4       4     freelist_len        // Number of blocks in freelist (cascading sum)
8       4     reuse_count         // Times allocated from freelist (cascading sum)
12      4     split_count         // Times this size class was split from larger (cascading)
16      4     merge_count         // Times blocks merged to larger (cascading)
20+     ...   unused              // Rest of block unused when free
```

**Cascading Aggregation**: Each freed block carries forward the stats from the entire chain.

On **pushToFreelist(offset, is_merge)**:

```text
block.next = old_head
if (old_head != 0) {
    block.freelist_len = old_head.freelist_len + 1
    block.reuse_count = old_head.reuse_count
    block.split_count = old_head.split_count
    block.merge_count = old_head.merge_count + (is_merge ? 1 : 0)
} else {
    block.freelist_len = 1
    block.reuse_count = 0
    block.split_count = 0
    block.merge_count = is_merge ? 1 : 0
}
HEAD = block
```

On **allocAtTier() from freelist**:

```text
block = HEAD
HEAD = block.next
// Cascade stats to new head and increment reuse count
if (HEAD != 0) {
    HEAD.freelist_len = block.freelist_len - 1
    HEAD.reuse_count = block.reuse_count + 1
    HEAD.split_count = block.split_count
    HEAD.merge_count = block.merge_count
}
return block
```

**O(1) Stats Access**: Read directly from `HEAD`:

- `freelist_len`: `HEAD.freelist_len` — blocks available for reuse
- `reuse_count`: `HEAD.reuse_count` — times allocated from freelist
- `split_count`: `HEAD.split_count` — buddy splits performed
- `merge_count`: `HEAD.merge_count` — buddy merges performed

If freelist is empty (`HEAD == 0`), all stats return 0.

**Derived Metrics**:

- `bump_allocs = header.alloc_count - total_reuse_count`
- `reuse_ratio = total_reuse_count / header.alloc_count`
- `fragmentation_indicator`: high `freelist_len` with low `reuse_ratio` suggests fragmentation

### Freelist Growth <a id="smoo/lmao!n/wasm-mem.freelist-growth"></a>

Freelists start empty and grow dynamically:

1. **First trace**: All allocations bump allocate
2. **Trace completes**: Blocks returned to freelists
3. **Second trace**: Allocations pop from freelists
4. **Usage spike**: If more blocks needed than in freelist, bump allocate more
5. **Steady state**: Freelists satisfy all allocations

This naturally adapts to the OpContext's usage pattern without pre-reservation.

## What WASM Manages <a id="smoo/lmao!n/wasm-mem.what-wasm-manages"></a>

| Data            | Storage         | Notes                                                  |
| --------------- | --------------- | ------------------------------------------------------ |
| Span System     | Span superblock | timestamp (8B × capacity) + entry_type (1B × capacity) |
| Identity        | Span superblock | writeIndex, span_id, trace_id (128 bytes at offset 0)  |
| Numeric columns | Span superblock | Null bitmap + values in the family slab                |
| Thread ID       | WASM header     | Global for all spans (set once per worker/process)     |
| Span ID counter | WASM header     | Monotonically increasing, used to assign span_id       |

## What JS Manages <a id="smoo/lmao!n/wasm-mem.what-js-manages"></a>

| Data                            | Storage      | Notes                                               |
| ------------------------------- | ------------ | --------------------------------------------------- |
| String columns (category, text) | `string[]`   | No nulls array - `undefined` = null                 |
| SpanBuffer object               | JS heap      | Holds offsets, children, metadata                   |
| `_columnPtrs`                   | `Int32Array` | Column ID → bound WASM offset (-1 until first bind) |

### Why Strings Stay in JS <a id="smoo/lmao!n/wasm-mem.why-strings-stay-in-js"></a>

1. **Dictionary building is cold-path** - Happens at Arrow conversion, not hot-path writes
2. **UTF-8 encoding is cold-path** - Only needed for Arrow output
3. **No null bitmap needed** - `undefined` in `string[]` naturally represents null
4. **Avoids WASM string complexity** - No need for string table management

## SpanBuffer Changes <a id="smoo/lmao!n/wasm-mem.spanbuffer-changes"></a>

### JavaScript-Heap SpanBuffer Properties <a id="smoo/lmao!n/wasm-mem.current-spanbuffer-properties"></a>

```typescript
// Per-column TypedArrays (JavaScript-heap lane)
this._userId_values: Float64Array;
this._userId_nulls: Uint8Array;
```

### SpanBuffer Properties <a id="smoo/lmao!n/wasm-mem.proposed-spanbuffer-properties"></a>

```typescript
// Offsets into OpContext's WASM memory, fixed by the span superblock layout
this._systemPtr: number;                                        // System slab
this._familyPtrs: Readonly<Record<WasmNumericFamily, number>>;  // u8 / u32 / f64 family slabs
this._columnPtrs: Int32Array;                                   // Per-column: bound WASM offset or -1

// String columns remain as JS arrays
this._userId_values: string[];        // For category/text columns
```

### Write Path (Numeric Column) <a id="smoo/lmao!n/wasm-mem.write-path-numeric-column"></a>

Numeric column storage is part of the span superblock, so a write never calls the allocator. A lazy column binds its
`TypedArray` views over its slot in the family slab on its first write:

```typescript
// Generated by generateNumericSetter for a lazy f64 column
latency(idx, value) {
    this._ensureWasmViews();  // recreates views after memory.grow()
    if (this._columnPtrs[COL_ID] === -1) {
        const memory = this._allocator.memory.buffer;
        const column = this._layout.columns[LAYOUT_INDEX];  // baked at codegen
        const familyPtr = this._familyPtrs[column.family];
        this._latency_nulls = new Uint8Array(memory, familyPtr + column.nullOffset, column.nullByteLength);
        this._latency_values = new Float64Array(memory, familyPtr + column.valueOffset, this._capacity);
        this._columnPtrs[COL_ID] = familyPtr + column.nullOffset;
    }
    if (value == null) {
        this._latency_nulls[idx >>> 3] &= ~(1 << (idx & 7));
    } else {
        this._latency_nulls[idx >>> 3] |= 1 << (idx & 7);
        this._latency_values[idx] = value;
    }
    return this;
}
```

Schema-eager and compile-time preallocated columns bind their views when the buffer builds its views, and an eager
column writes its value without the null branch.

### Write Path (String Column) <a id="smoo/lmao!n/wasm-mem.write-path-string-column"></a>

```typescript
// Generated SpanLogger method for category/text column
userId(value: string) {
    const COL_ID = 5;  // Baked at codegen

    // Lazy allocation (JS array)
    if (!this._buffer._stringCols[COL_ID]) {
        this._buffer._stringCols[COL_ID] = new Array(this._buffer._capacity);
    }

    // Write to JS array (undefined = null, no bitmap needed)
    this._buffer._stringCols[COL_ID][this._buffer._writeIndex] = value;

    return this;
}
```

## Library Integration (No Write-Time Remapping) <a id="smoo/lmao!n/wasm-mem.library-integration-no-write-time-remapping"></a>

### Library Composition Flow <a id="smoo/lmao!n/wasm-mem.current-flow"></a>

Library defines ops with its own schema. When composed into app with `prefix()`:

- The library Op keeps its canonical schema, buffer class, and generated logger with unprefixed column names
- The callsite plan carries a `RemapDescriptor` built once from the composed prefix mapping

### Remapping Flow <a id="smoo/lmao!n/wasm-mem.proposed-flow"></a>

Remapping happens only on read, at Arrow conversion:

1. **Library writes to its own columns** using library column IDs (0, 1, 2...)
2. **Library columns stored in library's OpContext WASM memory**
3. **At Arrow conversion**, the span's `RemapDescriptor` maps prefixed names to library column names
4. **Remap is read-only** - happens at cold path, not write path

This works because each OpContext (library vs app) has its own WASM memory. Library code writes to library memory with
library column IDs. No cross-OpContext coordination needed at write time.

## Lifecycle and Asynchronous Ownership <a id="smoo/lmao!n/wasm-mem.lifecycle"></a>

Arrow output never views WASM memory. Conversion copies every WASM-backed column into Arrow-owned storage, so
`memory.grow()` and block reuse cannot invalidate a table. JS-heap buffers may lend their chunks to a table, and the
`ArrowLease` keeps those chunks alive.

Two counters govern lifetime, one per scope:

- **Topology lease.** `convertSpanTreeToLeasedArrowTable` takes a lease on the trace topology
  (`topology.acquireLease()`) and returns it inside the `ArrowLease`. While any lease is held, `releaseBuffer()` only
  marks the tree release-pending; the last lease release frees every superblock of the tree at once. The lease also
  retains the vocabulary generations the table decodes against.
- **Memory-epoch pin.** Each `WebAssembly.Memory.buffer` is an epoch. The leased conversion pins the epoch of every
  allocator it reads (`pinMemoryEpoch()`) for the synchronous build only and releases the pin before it returns. A view
  refresh that finds the memory grown while a pin is held throws ("WASM memory grew while an Arrow lease pinned the
  previous epoch") rather than read a detached view.

A block is therefore free, owned by a live span tree, or owned by a release-pending tree; it never needs a per-block
state, because a lease holds a whole tree and the copy boundary keeps WASM memory out of every table.

### Span Start <a id="smoo/lmao!n/wasm-mem.span-start"></a>

```
1. create_and_start_span: one alloc_exact for the whole superblock, clear it, initialize identity,
   stamp row 0, pre-arm row 1
2. Record _systemPtr and _familyPtrs from the cached layout descriptor
3. Initialize _columnPtrs = Int32Array filled with -1
4. String columns: leave as undefined (lazy)
```

### Numeric Column Binding <a id="smoo/lmao!n/wasm-mem.lazy-column-allocation"></a>

```
On first write to a lazy numeric column:
1. Bind null-bitmap and values views over the column's slot in its family slab
   (the slot is already part of the span superblock)
2. Store the slot offset in _columnPtrs
3. Write value and null bit
```

### Trace Completion <a id="smoo/lmao!n/wasm-mem.trace-completion"></a>

Conversion consumes the frozen tree and copies WASM-backed columns into Arrow-owned output, then `releaseBuffer()`
returns every root, child, and overflow superblock of the tree to the freelists. If an `ArrowLease` holds the tree, the
superblocks return when the last lease is released. JS string arrays remain GC-owned unless an explicit pool owns them.

## Capacity Tuning Considerations <a id="smoo/lmao!n/wasm-mem.capacity-tuning-considerations"></a>

If OpContext capacity changes (e.g., 32 → 64):

- Old blocks in freelists are wrong size
- **Simple solution**: Discard old freelist contents (blocks become orphaned)
- Memory waste during tuning phase, but capacity stabilizes quickly
- Alternative: Maintain separate freelists per capacity (more complex)

## Concurrent Traces <a id="smoo/lmao!n/wasm-mem.concurrent-traces"></a>

Multiple traces can be in-flight within same OpContext (async/await):

```
Trace A: rows allocated at offsets [0, 256, 512]
Trace B: rows allocated at offsets [768, 1024]
Trace A resumes: writes to its pre-allocated offsets
Trace B resumes: writes to its pre-allocated offsets
```

Single-threaded JS ensures no race conditions. Each span has its own allocated blocks, writes are isolated.

## Memory Growth and Reclamation <a id="smoo/lmao!n/wasm-mem.memory-growth-and-reclamation"></a>

### Growth <a id="smoo/lmao!n/wasm-mem.growth"></a>

- Grow in 64KB pages only on the freelist-miss/bump-exhausted slow path.
- An epoch pin is held only for a synchronous conversion, which allocates nothing in WASM. A view refresh that finds the
  memory grown under a pin throws. After growth, increment the epoch and recreate every cached TypedArray/DataView
  before access.
- Record requested/committed pages, recreated views, latency, and cause.

### Reclamation <a id="smoo/lmao!n/wasm-mem.reclamation"></a>

- Released blocks return to size/capacity-correct freelists; a release-pending tree's superblocks are not free until its
  last `ArrowLease` is released.
- WASM memory never shrinks, so retained effective memory includes the committed high-water mark.
- Orphaned capacity-tuning blocks count as retained fragmentation until reusable.

### Long-Running Processes <a id="smoo/lmao!n/wasm-mem.long-running-processes"></a>

Memory is bounded only if trace/lease completion is bounded and workload high-water stabilizes. Report active leases,
oldest lease age, release-pending/reusable/orphaned bytes, committed pages, fragmentation, growth count, and peak
concurrency.

## Performance Characteristics <a id="smoo/lmao!n/wasm-mem.performance-characteristics"></a>

### Cache Locality <a id="smoo/lmao!n/wasm-mem.cache-locality"></a>

- All numeric data for an OpContext in contiguous WASM memory
- Span System blocks (timestamp + entry_type) accessed together
- Better L1/L2 cache utilization than scattered TypedArrays

### Allocation Cost <a id="smoo/lmao!n/wasm-mem.allocation-cost"></a>

- Freelist pop/push and bump-pointer updates are O(1) operations, not zero work.
- A freelist hit needs no new WASM page; a miss may grow memory and recreate views.
- Numeric payload avoids per-column JS backing stores, but wrappers/views and committed pages remain in memory/GC data.

### Write Cost <a id="smoo/lmao!n/wasm-mem.write-cost"></a>

- Same as the JavaScript-buffer write: array index write
- One extra check: `_columnPtrs[colId] === -1` on a lazy column
- Views bound on the first write per column

## Implementation Map <a id="smoo/lmao!n/wasm-mem.implementation-map"></a>

The architecture spans a Rust WASM allocator (`packages/2-storage/lmao/crates/lmao-wasm`) and a TypeScript surface
(buffer strategy, span buffer, codegen). It integrates with `TestTracer` / `StdioTracer` / `ArrayQueueTracer` via
`WasmBufferStrategy`, with `defineOpContext()` and the logging API (tag, log, ok, err, span), with Arrow conversion via
`convertSpanTreeToArrowTable()`, and with schema generation (`S.enum`, `S.category`, `S.text`, `S.number`, `S.boolean`).
The pieces below are the commitments — what lives where, the file:symbol map.

### WASM Allocator Module <a id="smoo/lmao!n/wasm-mem.allocator"></a>

Lives in Rust (`packages/2-storage/lmao/crates/lmao-wasm/src/lib.rs`), with the allocation core in
`packages/2-storage/lmao/crates/lmao-arena/src/raw.rs`:

- Header initialization: `init()`, `reset()`
- Exact-size allocation: `alloc_exact(byte_len, alignment)`, `free_exact(offset, byte_len, alignment)`
- Span superblocks: `create_and_start_span(...)`, `create_overflow_span(superblock_byte_len)`,
  `free_span_superblock(...)`
- Identity block allocation: `alloc_identity_root_for_js_write(trace_id_len)` (returns a packed u64
  `(identity_offset << 32) | trace_id_field_offset` so JS writes the trace_id bytes directly — one copy, no scratch
  buffer), `alloc_identity_child()`, `free_identity(offset)`
- Span lifecycle: `span_start()`, `span_end_ok()`, `span_end_err()`, `write_log_entry()`
- Column writes: `write_col_f64()`, `write_col_u32()`, `write_col_u8()`
- Thread ID management: `set_thread_id()`, `get_thread_id_high()`, `get_thread_id_low()`
- Freelist statistics: `get_freelist_len()`, `get_freelist_reuse_count()`, `get_freelist_split_count()`,
  `get_freelist_merge_count()`

#### TypeScript wrapper <a id="smoo/lmao!n/wasm-mem.ts-allocator"></a>

TypeScript wrapper (`packages/2-storage/lmao/src/lib/wasm/wasmAllocator.ts`):

- `createWasmAllocator(options)` - async factory
- `createWasmAllocatorSync(wasmModule, options)` - sync factory
- All WASM functions exposed with TypeScript types
- Typed views (`u8`/`u32`/`i64`/`f64`) are refreshed automatically when `memory.buffer` identity changes after a grow;
  the compiled module is cached (`cachedWasmModule`) so only instantiation, not recompilation, recurs per allocator
- Capacity defaults to allocator's configured capacity but can be overridden per-call

### OpContext Integration <a id="smoo/lmao!n/wasm-mem.strategy"></a>

`WasmBufferStrategy` (`packages/2-storage/lmao/src/lib/wasm/WasmBufferStrategy.ts`):

- `WasmBufferStrategy` owns `WebAssembly.Memory` + allocator instance
- Exposes typed views: `u8`, `u32`, `f64`, `i64` (cached, recreated after grow)
- Async factory `WasmBufferStrategy.create(options)` with allocator reuse support
- Implements `BufferStrategy` interface for full Tracer compatibility
- Handles memory growth via allocator's bump pointer mechanism

### SpanBuffer <a id="smoo/lmao!n/wasm-mem.spanbuffer"></a>

`WasmSpanBuffer` (`packages/2-storage/lmao/src/lib/wasm/wasmSpanBuffer.ts`) — this region also covers
[SpanLogger Codegen](#spanlogger-codegen), which is generated in the same file:

- `WasmSpanBufferInstance` extends `AnySpanBuffer` for full API compatibility
- One root/child or overflow superblock owns system and numeric-family WASM storage
- `_columnPtrs: Int32Array` records bound numeric column offsets (`-1` until the first view bind)
- String columns remain as `string[]` in JavaScript arrays (`undefined` = null)
- Factory functions: `createWasmSpanBuffer()`, `createWasmChildSpanBuffer()`, `createWasmOverflowBuffer()`
- Runtime class generation with schema-specific column methods
- Root/child identity is embedded at superblock offset zero; overflow shares its owner's identity
- `_systemPtr` and family pointers are descriptor offsets from the allocation base
- Tests in `wasmSpanBuffer.test.ts`

### SpanLogger Codegen <a id="smoo/lmao!n/wasm-mem.spanlogger-codegen"></a>

Code generation in `wasmSpanBuffer.ts`:

- `generateNumericSetter()` - generates column writers that:
  - Bind a column's `TypedArray` views lazily from its already-owned family slab
  - Write values directly into those WASM-memory views
  - Set null bits in the null bitmap at the start of family storage
- `generateStringSetter()` - generates string writers to JS arrays
- The schema-specific class (constructor + column members) is built on first use per schema by the compiled renderer
  (`new Function()`) or by `wasmSpanBufferClosureMaterializer.ts`, which composes the same members from closures with no
  source text, as selected by
  [01b6 Materializer Selection](./01b6_buffer_codegen_extension.md#smoo/lmao!n/buffer-codegen.materializer-selection)
- Fluent API preserved (all methods return `this`)
- Supports both numeric (float64, uint64, uint8) and string (category, text) column types

### Span Lifecycle Writer <a id="smoo/lmao!n/wasm-mem.trace-root"></a>

`WasmTraceRoot` (`packages/2-storage/lmao/src/lib/wasm/wasmTraceRoot.ts`) writes span lifecycle events directly into
WASM memory via allocator exports. `create_and_start_span` performs allocation plus the first `span_start`; a one-shot
buffer marker lets the physical appender add message storage without restamping the lifecycle rows. `span_start` remains
the fallback for non-prestarted buffers; `span_end_ok`, `span_end_err`, and `write_log_entry` own later lifecycle
writes. `WasmTraceRoot` implements `ITraceRoot` for `SpanContext`/`Tracer` compatibility; factories are
`createWasmTraceRoot()` / `createWasmTraceRootFactory()`.

### Trace Completion <a id="smoo/lmao!n/wasm-mem.trace-completion-2"></a>

In `WasmBufferStrategy` (`packages/2-storage/lmao/src/lib/wasm/WasmBufferStrategy.ts`):

- `releaseBuffer(buf)` - called when trace completes; collects every segment with `walkSpanTree`
- Hands the frees to `topology.release(finalizer)`, which runs them at once, or when the last `ArrowLease` on the tree
  is released
- Returns each root, child, and overflow superblock with one `free_span_superblock` call
- Overflow superblocks do not free their shared identity pointer
- String arrays are left for JavaScript GC
- Freelist merges remain enabled by address-based buddy allocation
- Supports capacity tuning by discarding orphaned blocks

### Benchmarking <a id="smoo/lmao!n/wasm-mem.bench"></a>

`js-vs-wasm.bench.ts` provides the Mitata comparison. WASM scenarios MUST follow
[01b1 §Required Mitata Protocol](./01b1_buffer_performance_optimizations.md#smoo/lmao!n/buffer-perf-benchmark-protocol):
compare plugin-off, plugin-on/JS, WASM, and candidates with semantic checksums, position-balanced order,
machine-readable raw samples, and p50/p95/p99/p99.9 for startup, span setup/freelist hit, warmed writes, lazy view
bind/overflow/growth, recycle, and request Arrow flush. Effective-memory, allocation/GC, epoch/view recreation, lease
duration/release-pending bytes, copied bytes, IC/shape, branch, and chunk observations are auxiliary instrumentation
beside Mitata and may be unavailable. Reject semantic differences, warmed-write allocations, unstable hot
shapes/branches, growth under a conversion's epoch pin, output retaining WASM views, or regressions beyond the declared
noise threshold.

## Design Decisions <a id="smoo/lmao!n/wasm-mem.resolved-decisions"></a>

These decisions are commitments:

- **Capacity tuning** — on a capacity change, orphaned freelist blocks are discarded rather than tracked per capacity;
  capacity stabilizes quickly, so the waste is transient (see
  [Capacity Tuning Considerations](#capacity-tuning-considerations)).
- **View invalidation** — cached views are recreated after `memory.grow()`. Arrow output never views WASM memory:
  conversion copies WASM-backed columns, and a view refresh that finds growth under a conversion's epoch pin throws.
- **Overflow buffers** — `createWasmOverflowBuffer()` allocates from the same allocator, so overflow buffers reuse the
  OpContext's memory.

## References <a id="smoo/lmao!n/wasm-mem.references"></a>

- [01b_columnar_buffer_architecture.md](./01b_columnar_buffer_architecture.md) - Buffer architecture
- [01b6_buffer_codegen_extension.md](./01b6_buffer_codegen_extension.md) - Buffer code generation
- [01e_library_integration_pattern.md](./01e_library_integration_pattern.md) - Library prefixing and `RemapDescriptor`
- [01l_op_context_pattern.md](./01l_op_context_pattern.md) - OpContext and defineOpContext
