# 3. LMAO Tracing, Substitution-Tested Proofs & Code-Deletion Benchmark Gates

## 3.1 Mandatory LMAO `SpanContext` DI & Native Compilation

- **First-parameter `ctx` DI:** Every non-core service, CLI, plugin worker, adapter, and OS shell accepts
  `ctx: SpanContext<...>` first (forbidding production `NoOpTracer` defaults) and returns `ctx.ok(value)` or
  `ctx.err(CODE, details)` with zero cross-boundary exceptions and zero wrong-success coercions
  (`specs/lmao/01l_op_context_pattern.md`).
- **Pure-core isolation & structural `extendSchema`:** `1-base` kernels import zero LMAO runtime tracers.
  `@smoothbricks/lmao` models `LogSchema<T>` structurally and composes schemas via `extendSchema(base, extension)`,
  compiling real LMAO spans directly into standalone `scriptc` native binaries without `#tracer` shims.

## 3.2 Zero Workspace Mocks, 60-Second Substitution Tests & Bend2 Proofs

- **Real components + `TestTracer`:** Internal workspace mocks/spies are banned. Subsystems run real components under
  `TestTracer` and assert relational trace facts (`TraceQuery`). Splitting a package moves its unit tests to the new
  leaf owner so consumers never pay for the same proof twice.
- **The 60-second substitution test:** Every lint rule, detector, benchmark cell, and differential oracle must fail red
  when the guarded defect is reintroduced for 60 seconds; unifying two code paths requires auditing differential tests
  so neither arm collapses to `f(x) === f(x)`.
- **Direct Bend2 kernel promotion:** Pure algorithms proven via `@smoothbricks/bend-emit` (`--proven-kernel`, paired
  with a negative counterexample theorem) compile directly into production TypeScript without redundant property-fuzzing
  suites.

## 3.3 Four-Class Performance Gates & Fair Under-Load Code-Deletion Protocol

Absolute wall-clock assertions (`elapsed < 5ms`) are banned inside parallel `test` targets. Performance is enforced
across four classes: **Class 0** static/IR gates ($O(N^2)$ loop checks, wall-clock-in-test ban), **Class 1**
deterministic op/probe/alloc counts in parallel `test`, **Class 2** machine-code digests & per-thread hardware PMU
counters, and **Class 3** paired interleaved **A-B-B-A** relative benchmarks (`bounded-exec` / `vitest bench`).

Retiring any legacy Rust/JS implementation in favor of a pure Static TypeScript port MUST execute in four strict steps:

1. **Delete Redundant Tests First (Unlock Iteration Speed):** Immediately delete duplicate consumer tests, redundant
   fuzz/shadow-oracle suites over Bend2-proven kernels, and heavy `cargo-test-*` / conformance suites of crates
   scheduled for replacement (moving cross-system E2E/benchmarks to async `9-verification`), while keeping the legacy
   implementation source intact as the live benchmark control arm.
2. **Deduplicate the Ported TypeScript First (Single Canonical Implementation):** Collapse all duplicate ported slabs,
   codecs, or helpers down to **one canonical implementation** wired to all callers _before_ benchmarking or optimizing.
   Never benchmark or tune fragmented copies.
3. **Prove `Port <= Legacy` Under Load via Paired Interleaved A-B-B-A Ratios (Absolute Numbers Irrelevant):** Run the
   single deduplicated Static TypeScript build and the optimized Release Rust control arm back-to-back in
   **co-scheduled, same-affinity interleaved `A -> B -> B -> A` micro-windows** (`n >= 32` windows + per-arm `A/A`
   spread check + Linux per-thread PMU retired instructions) over identical production-shaped inputs after verifying
   differential output equality. Because each `(A_i, B_i)` pair shares the exact same instantaneous CPU/memory-bus load
   and thermal state, ambient host load cancels out in the relative ratio `r_i = T_port(i) / T_legacy(i)`. Absolute
   millisecond/nanosecond figures do not matter; the upper 99% confidence bound of the relative ratio must prove
   **`Port / Legacy <= 1.00`** (faster or equal under load) before deletion is permitted.
4. **Delete the Legacy Crate in the Same Commit:** Once differential parity and `Port <= Legacy` under load hold, switch
   callers and delete the legacy crate and its external pins in the same commit.
