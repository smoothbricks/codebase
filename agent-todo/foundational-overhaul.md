# SmoothBricks Parallel Foundational Overhaul (`1..9` Relayering & Zero-Duplicate Cores)

Governing disciplines: [`docs/engineering/README.md`](../docs/engineering/README.md) (`01`–`03`).

## Parallel Execution Protocol

1. **Lane-Base Folding (`--into <lane-base> --ungated`):** Fork one wave lane base (`smoo-w1-lane`, `smoo-w2-lane`).
   Parallel worker sheds own strictly disjoint package directories, verify only their fast leaf targets
   (`cowshed exec <ws> --want 4 -- bun nx run <pkg>:test`), and fold into `<lane-base>` in seconds via
   `cowshed land <ws> --into <lane-base> --ungated`. Run `cowshed land <lane-base>` once per wave.
2. **Zero Shared-Manifest Collisions:** Worker sheds never edit root `Cargo.toml` `[workspace.members]` or root
   `package.json` concurrently; shared workspace manifests reconcile once on `<lane-base>` at fold time, and physical
   `packages/<1..9>-<layer>/<pkg>` moves happen in one atomic final step (`S2.3`).
3. **Four-Step Code-Deletion Gate:** **(a)** Delete redundant/superseded tests first to speed up iteration $\to$ **(b)**
   Deduplicate ported TypeScript down to **1 canonical implementation** $\to$ **(c)** Benchmark `TS <= Release Rust` via
   co-scheduled interleaved A-B-B-A paired ratios **under load** (absolute numbers irrelevant) $\to$ **(d)** Delete the
   replaced Rust crates only after `TS <= Rust` passes.

---

## Wave S0 — Immediate Shed Cleanup & Active Fold (Ungated, Seconds)

- Retire landed sheds (`cowshed rm sync-composite-build-refs`, `land-install`).
- Commit the 13 structural `LogSchema` + `extendSchema` files for standalone `scriptc` compilation, rebase onto `main`,
  and fold `--bendrt-lib` (`085c1c6ec`) into one lane via `cowshed land <unit> --into <lane-base> --ungated`.

---

## Wave S1 — Five Disjoint Parallel Foundation Sheds (`-> smoo-w1-lane`)

| Parallel Shed                      | Owned Path Cone (Disjoint)                                         | Deliverables                                                                                                                                                                                                                                                                           |
| ---------------------------------- | ------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **`S1.1 smoo-aspects-stdlib`**     | `packages/aspects/**`                                              | Complete `1-base` zero-dep Aspect stdlib (`UniformDistribution`, `Blake3Bytes`/`Blake3Hex`, `ByteCount`, `DurationMs`, `NetworkPort`/`UnblockedPort`, `LocalhostHostname`, `HttpsUrl`, `SemVer`, `JwtToken`, `Sorted`, `Ascii`, `Pow2Length`, `NoJsonEscape`) + `MULTIPLAT-*` exports. |
| **`S1.2 smoo-lmao-native`**        | `packages/lmao/**`, `packages/arrow-builder/**`                    | Finish structural `LogSchema<T>` + `extendSchema` for standalone native `scriptc` binaries; prune redundant slow integration tests into `9-verification`.                                                                                                                              |
| **`S1.3 smoo-bend-proven-kernel`** | `packages/bend-emit/**`                                            | Ship `--proven-kernel` direct production TypeScript emission + paired negative counterexample theorem verification; delete redundant `fast-check` fuzz suites over Bend2-proven modules.                                                                                               |
| **`S1.4 smoo-cowshed-io-and-cas`** | `packages/cowshed/**`                                              | Read-only `<build-cache>` external CAS sandbox mounts, `RegionCursor` APFS extent cursor (probe-count fenced), Darwin `AF_UNIX` `close()` over `shutdown()`, zero production `env!("CARGO_MANIFEST_DIR")`, batched blocking FS segments.                                               |
| **`S1.5 smoo-pack-and-cross-ci`**  | `packages/cli/**`, `packages/nx-plugin/**`, `.github/workflows/**` | Pack-time `dist:internal` leaf bundling (`publint`), narrow `tsconfig.lib.json` `extends` hashing, `SMOO_NX_BIN` + `smoo.remoteCache` fork/OIDC safety, Linux $\to$ Darwin cross-compile + `/public` Nix binary cache substituter (retiring `macos-devenv`).                           |

---

## Wave S2 — Test Amputation, Single-Copy Bench Under Load, Crate Retirement & Atomic `1..9` Relayer (`-> smoo-w2-lane`)

1. **`S2.1 smoo-prune-superseded-tests`:** Remove slow `cargo-test-*` suites and duplicate consumer tests for
   `packages/columine` and `packages/bitmosaic` from the synchronous gate first so iteration runs in seconds while
   keeping their Release Rust sources intact for head-to-head benchmarking.
2. **`S2.2 smoo-bench-and-retire-columine-bitmosaic` (`~ -230,000` LOC):** Verify downstream consumers run on a single
   deduplicated pure Static TypeScript `columine` and `bitmosaic` implementation, confirm `TS / Release Rust <= 1.00`
   via co-scheduled interleaved A-B-B-A paired benchmarks under load, and delete `packages/columine`,
   `packages/bitmosaic`, and `packages/nx-cache-server`.
3. **`S2.3 smoo-relayer-1-to-9` (Single Atomic Commit):** Move all surviving packages into
   `packages/{1-base,2-storage,3-compiler,4-devtools,5-engine,6-platform,7-adapter,8-domain,9-verification}/<pkg>` and
   sync composite `tsconfig` references in one atomic commit.
