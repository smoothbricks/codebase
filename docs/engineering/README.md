# Engineering Disciplines & Mechanical Invariants

This directory defines the cross-workspace engineering disciplines enforced across `@smoothbricks/*` packages (`1-base`
through `9-verification`). Every rule states the defect class it eliminates, concrete low-level realizations, and its
mechanical enforcement boundary.

## Core Engineering Disciplines

1. **Fix at the Root in Owned & Forked Components:** When a limitation sits in a compiler, emitter, runtime, or library
   we maintain or fork (`scriptc`, `ttsc`, `bend2`, `cowshed`, `smoo`), fix the root owner cleanly and upstreamably
   rather than layering downstream regex post-passes, wrapper crates, or extra serialization/I/O copies.
2. **Closed `1..9` Layer DAG & Runtime-First Pure Cores (`1-base`..`9-verification`):** Domain, storage, protocol, and
   tooling logic lives once in allocation-free pure Static TypeScript (`src/core/*.ts`) running on one shared substrate.
   Runtime capabilities (`scriptc` `node:*`) come before foreign-language leaves; `<1.5k` LOC decisionless Rust/C leaves
   exist strictly for kernel primitives absent from the runtime (`6-platform` substrates $\prec$ `7-adapter` bindings).
3. **Orthogonal IP Visibility vs. `dist:internal` Leaf Bundling:** Visibility tiers (`vis:public-oss` $\prec$
   `vis:public-dist`) are enforced orthogonally to pack-time `dist:internal` leaf bundling (`"private": true` workspace
   leaves bundled into published `dist/` artifacts and verified via `publint`), with zero greenfield compatibility shims
   for internal callers.
4. **Parse Once Into Aspects & Derivation Over Caching:** External bytes validate once at ingress into `1-base`
   `@smoothbricks/aspects` types (`UniformDistribution`, `Blake3Bytes`, `ByteCount`, `NetworkPort`, `Sorted`, `Ascii`,
   `Pow2Length`) rather than bare `string`/`number`/`Uint8Array` primitives. Caching is a last resort behind **Source
   Authority**, **Enriched Execution Derivations**, and **Pure Structural Projections**.
5. **LMAO `SpanContext` DI, Substitution-Tested Proofs & Under-Load Paired Deletion Gates:** Non-core boundaries accept
   `ctx: SpanContext<...>` first and return `ctx.ok(...)` / `ctx.err(CODE, ...)` with zero cross-boundary exceptions and
   zero internal mocks. Code deletion follows a strict four-step sequence: **delete redundant tests first** to unlock
   iteration speed, **deduplicate ported TS implementations down to one canonical copy**, **prove `TS <= Rust` via
   co-scheduled interleaved A-B-B-A paired benchmarks under load** (where relative ratios decide and absolute numbers
   are irrelevant), and **delete the replaced crate in the same commit**.

## Guide Index

| Document                                                                                   | Engineering Disciplines Covered                                                                                                                                                   | Related Specs                                                                                                                                                                |
| ------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`01-layered-architecture-and-visibility.md`](./01-layered-architecture-and-visibility.md) | Closed `1-base`..`9-verification` DAG, multi-platform `exports`, `vis:*` vs. `dist:internal` bundling, root-fix & runtime-first rules, `ours \| adopted \| patch` stances         | [`specs/lmao/00_package_architecture.md`](../../specs/lmao/00_package_architecture.md), [`specs/cowshed/00_overview.md`](../../specs/cowshed/00_overview.md)                 |
| [`02-aspects-data-and-io.md`](./02-aspects-data-and-io.md)                                 | `@smoothbricks/aspects` boundary ingress, 4-class **Cache vs. Derivation** taxonomy, coarsest-homomorphism byproducts, batched-blocking FS & Darwin `AF_UNIX` `close()` laws      | [`specs/cowshed/01_storage.md`](../../specs/cowshed/01_storage.md), [`specs/cowshed/16_build_volumes.md`](../../specs/cowshed/16_build_volumes.md)                           |
| [`03-tracing-testing-and-deletion-gates.md`](./03-tracing-testing-and-deletion-gates.md)   | Structural `extendSchema` LMAO DI, zero workspace mocks, 60-second substitution test, 4-class perf gates, and the 4-step test-first / dedup-first / under-load-bench deletion law | [`specs/lmao/01a_trace_schema_system.md`](../../specs/lmao/01a_trace_schema_system.md), [`specs/lmao/01l_op_context_pattern.md`](../../specs/lmao/01l_op_context_pattern.md) |

Parallel execution sequencing lives in
[`agent-todo/foundational-overhaul.md`](../../agent-todo/foundational-overhaul.md).
