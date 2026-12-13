# SmoothBricks Parallel Foundational Overhaul (Upfront `1..9` Relayering & Zero-Duplicate Cores)

Governing disciplines: [`docs/engineering/README.md`](../docs/engineering/README.md) (`01`–`03`).

## Parallel Execution Protocol

1. **Upfront `1..9` Physical Relayering + Cross-Package Relative-Import Rewrite (`Wave S0`):** Move all packages into
   `packages/<1..9>-<layer>/<pkg>` **at the very start** (rewriting the 10 cross-package `../../` imports in
   `lmao-expo-benchmark` to declared package specifiers and banning cross-package relative imports immediately). Git's
   rename-tracking rebase follows the moved paths cleanly across active branches while making every layer edge
   immediately visible on disk.
2. **Lane-Base Folding (`--into <lane-base> --ungated`) & Structural 3-Way Merge Drivers:** Fork one wave lane base
   (`smoo-w1-lane`, `smoo-w2-lane`). Parallel worker sheds own strictly disjoint package directories, verify only their
   fast leaf targets (`cowshed exec <ws> --want 4 -- bun nx run <pkg>:test`), and fold into `<lane-base>` in seconds via
   `cowshed land <ws> --into <lane-base> --ungated` backed by `.gitattributes` structural merge drivers for
   `Cargo.toml`, `tsconfig*.json`, `package.json`, and 3-way AST code merges. Run `cowshed land <lane-base>` once per
   wave.
3. **Four-Step Code-Deletion Gate:** **(a)** Delete redundant/superseded tests first to speed up iteration $\to$ **(b)**
   Deduplicate ported TypeScript down to **1 canonical implementation** $\to$ **(c)** Benchmark `TS <= Release Rust` via
   co-scheduled interleaved A-B-B-A paired ratios **under load** (absolute numbers irrelevant) $\to$ **(d)** Delete the
   replaced Rust crates only after `TS <= Rust` passes.

---

## Wave S0 — Upfront `1..9` Relayering, Merge Drivers & Shed Cleanup

- **S0.1 Retire landed sheds & fold active compiler branches:** `cowshed rm sync-composite-build-refs` / `land-install`;
  commit the 13 structural `LogSchema` + `extendSchema` files for standalone `scriptc` compilation and fold
  `--bendrt-lib` (`085c1c6ec`) into one lane.
- **S0.2 Wire structural manifest & AST 3-way merge helpers:** Install `.gitattributes` structural merge drivers
  (`Cargo.toml`, `tsconfig*.json`, `package.json`, barrel `index.ts`) so concurrent set additions/deletions resolve
  conflict-free across parallel rebases.
- **S0.3 Physical `packages/<1..9>-<layer>/<pkg>` move & cross-package relative-import ban:** Execute deterministic
  workspace relayering into
  `packages/{1-base,2-storage,3-compiler,4-devtools,5-engine,6-platform,7-adapter,8-domain,9-verification}/<pkg>`,
  rewrite the 10 cross-package relative imports in `lmao-expo-benchmark` to `@smoothbricks/lmao` package exports, update
  composite `tsconfig` / `Cargo.toml` / `package.json` workspaces, and enable hard cross-package relative-import
  rejection.

---

## Wave S1 — Five Disjoint Parallel Foundation Sheds on the `1..9` Tree (`-> smoo-w1-lane`)

| Parallel Shed                      | Owned Layered Cone (Disjoint)                                    | Deliverables                                                                                                                                                                                                                                                                           |
| ---------------------------------- | ---------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **`S1.1 smoo-aspects-stdlib`**     | `packages/1-base/aspects/**`                                     | Complete `1-base` zero-dep Aspect stdlib (`UniformDistribution`, `Blake3Bytes`/`Blake3Hex`, `ByteCount`, `DurationMs`, `NetworkPort`/`UnblockedPort`, `LocalhostHostname`, `HttpsUrl`, `SemVer`, `JwtToken`, `Sorted`, `Ascii`, `Pow2Length`, `NoJsonEscape`) + `MULTIPLAT-*` exports. |
| **`S1.2 smoo-lmao-native`**        | `packages/2-storage/{lmao,arrow-builder}/**`                     | Finish structural `LogSchema<T>` + `extendSchema` for standalone native `scriptc` binaries; prune redundant slow integration tests into `packages/9-verification/`.                                                                                                                    |
| **`S1.3 smoo-bend-proven-kernel`** | `packages/3-compiler/bend-emit/**`                               | Ship `--proven-kernel` direct production TypeScript emission + paired negative counterexample theorem verification; delete redundant `fast-check` fuzz suites over Bend2-proven modules.                                                                                               |
| **`S1.4 smoo-cowshed-io-and-cas`** | `packages/6-platform/cowshed/**`                                 | Read-only `<build-cache>` external CAS sandbox mounts, `RegionCursor` APFS extent cursor (probe-count fenced), Darwin `AF_UNIX` `close()` over `shutdown()`, zero production `env!("CARGO_MANIFEST_DIR")`, batched blocking FS segments.                                               |
| **`S1.5 smoo-pack-and-cross-ci`**  | `packages/4-devtools/{cli,nx-plugin}/**`, `.github/workflows/**` | Pack-time `dist:internal` leaf bundling (`publint`), narrow `tsconfig.lib.json` `extends` hashing, `SMOO_NX_BIN` + `smoo.remoteCache` fork/OIDC safety, Linux $\to$ Darwin cross-compile + `/public` Nix binary cache substituter (retiring `macos-devenv`).                           |

---

## Wave S2 — Test Amputation, Single-Copy Bench Under Load & Crate Retirement (`-> smoo-w2-lane`)

1. **`S2.1 smoo-prune-superseded-tests`:** Remove slow `cargo-test-*` suites and duplicate consumer tests for
   `packages/1-base/{columine,bitmosaic}` from the synchronous gate first so iteration runs in seconds while keeping
   their Release Rust sources intact for head-to-head benchmarking.
2. **`S2.2 smoo-bench-and-retire-columine-bitmosaic` (`~ -230,000` LOC):** Verify downstream consumers run on a single
   deduplicated pure Static TypeScript `columine` and `bitmosaic` implementation, confirm `TS / Release Rust <= 1.00`
   via co-scheduled interleaved A-B-B-A paired benchmarks under load, and delete `packages/1-base/{columine,bitmosaic}`
   and `packages/4-devtools/nx-cache-server`.
