# SmoothBricks Parallel Foundational Overhaul (Cold-Start Execution Manifest)

> **Zero-Context Entrypoint:** Assume no prior chat history. Read [`../AGENTS.md`](../AGENTS.md) and
> [`../docs/engineering/README.md`](../docs/engineering/README.md) (`01`–`03`) first. **All other `agent-todo/*.md`
> briefs wait behind Waves `S0`–`S2` below.** Never link permanent docs/specs back into `agent-todo/`.

## Parallel Execution Protocol

1. **Upfront `1..9` Physical Relayering + Cross-Package Relative-Import Rewrite (`Wave S0.3`):** Move all 31
   packages/targets into `packages/<1..9>-<layer>/<pkg>` (and `targets/` / `packages/8-domain/`) **at the start**,
   rewriting the 10 cross-package `../../lmao/...` relative imports in `lmao-expo-benchmark` to `@smoothbricks/lmao`
   exports and enabling hard cross-package relative-import rejection immediately. Git's `ort` rename-tracking rebase
   follows moved files across active branches automatically while making every layer boundary explicit on disk.
2. **Lane-Base Folding (`--into <lane-base> --ungated`) & Structural 3-Way Merge Drivers:** Fork one wave lane base
   (`smoo-w1-lane`, `smoo-w2-lane`). Parallel worker sheds own strictly disjoint package cones, verify only fast leaf
   targets (`cowshed exec <ws> --want 4 -- bun nx run <pkg>:test`), and fold into `<lane-base>` in seconds via
   `cowshed land <ws> --into <lane-base> --ungated` backed by `.gitattributes` structural merge drivers (`Cargo.toml`,
   `tsconfig*.json`, `package.json`, barrel `index.ts`). Run `cowshed land <lane-base>` once per wave.
3. **Four-Step Code-Deletion Gate:** **(a)** Delete redundant/superseded tests first to unlock fast iteration while
   keeping Release Rust `src/` intact $\to$ **(b)** Deduplicate ported TypeScript down to **1 canonical implementation**
   $\to$ **(c)** Benchmark `TS / Release Rust <= 1.00` via co-scheduled interleaved **A-B-B-A** paired ratios **under
   load** (ambient host load cancels in per-pair ratios; absolute numbers are irrelevant) $\to$ **(d)** Delete replaced
   Rust crates in the same commit.

---

## 1. Live Shed Disposition (`cowshed ls --landing`)

Inspect live sheds before creating new ones (`cowshed ls --landing`):

| Existing Shed               | Live State                                                                                                                                                                                         | Action in `Wave S0.1`                                                                                                                       |
| --------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `sync-composite-build-refs` | `0` unlanded, `0` dirty (already on `main`)                                                                                                                                                        | `cowshed rm sync-composite-build-refs`                                                                                                      |
| `land-install`              | `0` unlanded, `0` dirty (post-land install workspace)                                                                                                                                              | `cowshed rm land-install`                                                                                                                   |
| `fix-bend-emit-imports`     | `1` unlanded commit (`085c1c6ec`, `--bendrt-lib` C-library mode in `packages/bend-emit`)                                                                                                           | Rebase onto `main` and fold into `Wave S0` / `smoo-w1-lane` (do **not** abandon)                                                            |
| `lmao-stsc-native`          | `0` unlanded commits, **`13` dirty working-tree files** in `packages/lmao/src/lib/schema/*` (`LogSchema.ts`, `defineLogSchema.ts`, `extend.ts`, `systemSchema.ts`, `types.ts`, tests, `README.md`) | Commit those 13 structural `LogSchema` + `extendSchema` files cleanly, rebase onto `main`, and fold into `S1.2` (do **not** reset/discard!) |

---

## 2. Exhaustive 31-Package/Target $\to$ `1-base`..`9-verification` Assignment Map (`0` Upward Edges)

`procinfo` is placed in `4-devtools` (not `6-platform`) so both `4-devtools/nx-plugin -> 4-devtools/procinfo` and
`6-platform/cowshed -> 4-devtools/procinfo` satisfy `toLayer <= fromLayer` with zero upward splits needed:

| Target Folder              | Packages Moved Into Layer (`git mv` / relayer tool in `Wave S0.3`)                                                                                                                            |
| -------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `packages/1-base/`         | `aspects`, `bitmosaic` _(retired in `S2.2`)_, `columine` _(retired in `S2.2`)_, `duration`, `money`, `time`, `validation`                                                                     |
| `packages/2-storage/`      | `arrow-builder`, `lmao`                                                                                                                                                                       |
| `packages/3-compiler/`     | `bend-emit`, `lmao-ttsc`                                                                                                                                                                      |
| `packages/4-devtools/`     | `build-inputs`, `cargo-retain`, `cli`, `eslint-stdout`, `failure-summary`, `lmao-inspector`, `nextest-extract`, `nx-23.2.1`, `nx-cache-server` _(retired in `S2.2`)_, `nx-plugin`, `procinfo` |
| `packages/5-engine/`       | `statebus-core`, `statebus-data-loader`, `statebus-navigation-core`                                                                                                                           |
| `packages/6-platform/`     | `cowshed` (`packages/CLAUDE.md` stays at `packages/CLAUDE.md` or merges into root `AGENTS.md`)                                                                                                |
| `packages/7-adapter/`      | `opencode-entangled`, `statebus-navigation-browser`, `statebus-react`, `statebus-tanstack-query`                                                                                              |
| `packages/8-domain/`       | `targets/lmao-docs` (either moved to `packages/8-domain/lmao-docs` or kept under `targets/lmao-docs` mapped to Layer `8` in boundary config)                                                  |
| `packages/9-verification/` | `lmao-expo-benchmark` (**10 cross-package relative imports** `../../lmao/benchmarks/...` in `src/benchmark-mode.*.ts` rewritten to `@smoothbricks/lmao` exports in `S0.3`)                    |

---

## 3. Wave S0 — Upfront `1..9` Relayering, Merge Drivers & Shed Cleanup

- **S0.1 Retire landed sheds & fold active compiler/schema branches:** `sync-composite-build-refs` and `land-install`
  are retired; fold `fix-bend-emit-imports` (`085c1c6ec` `--bendrt-lib`) into `lmao-stsc-native` (`5d2504be4` structural
  `LogSchema` + `extendSchema` for standalone native compilation) and land onto `main` so `cowshed ls` shows only `main`
  before `S0.3`.
- **S0.2 Wire structural manifest merge drivers:** Configure `.gitattributes` structural merge drivers for `Cargo.toml`,
  `tsconfig*.json`, `package.json`, and barrel `index.ts` files (`tooling/workspace.gitconfig` + `packages/cli`).
- **S0.3 Physical `packages/<1..9>-<layer>/<pkg>` move, root config rewrite & symmetric mechanical gates:**
  - Move all packages per the §2 table above; atomically update root `package.json`
    (`"workspaces": ["packages/*/*", "targets/*"]`), root `Cargo.toml` `[workspace.members]`, each package's
    `tsconfig*.json` `"extends"` (`../../tsconfig.base.json` $\to$ `../../../tsconfig.base.json`) and `"references"`,
    `.cowshed.toml`, `.git-format-staged.yml`, `eslint.config.ts`, `nx.json`, and
    `tooling/{checks,rebuild-linked.ts,land-install.sh}` path constants.
  - Rewrite the 10 `../../lmao/...` relative imports in `packages/9-verification/lmao-expo-benchmark/src/` to
    `@smoothbricks/lmao` exports and enforce symmetric mechanical rules in `smoo monorepo validate` /
    `@smoothbricks/codebase:lint`: closed `1-base`..`9-verification` folder & dependency DAG (`toLayer <= fromLayer`,
    zero imports from Layers `1..8` into `9-verification`), hard cross-package relative-import rejection (`src/` +
    tests), and `MULTIPLAT-*` export validation (`"scriptc"`, `"types"` $\to$ emitted `.d.ts`, runtime conditions, zero
    `#*` subpath imports, disjoint `dist*` directories).
  - Verify: `cowshed exec <ws> -- nx run-many -t lint test build --outputStyle=static-failures-only`.

---

## 4. Wave S1 — Five Disjoint Parallel Foundation Sheds on the `1..9` Tree (`-> smoo-w1-lane`)

| Parallel Shed                             | Owned Layered Cone (Disjoint)                                                                   | Exact Entrypoints & Acceptance Commands                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| ----------------------------------------- | ----------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **`S1.1 smoo-aspects-stdlib`**            | `packages/1-base/aspects/**`                                                                    | Entrypoints: `packages/1-base/aspects/src/{index,digests,network,auth}.ts`, `package.json`. Complete zero-dep Aspect stdlib (`UniformDistribution`, `Blake3Bytes`/`Blake3Hex`, `Sha256Bytes`, `ByteCount`, `DurationMs`, `NetworkPort`/`UnblockedPort`, `LocalhostHostname`, `HttpsUrl`, `SemVer`, `JwtToken`, `Sorted`, `Ascii`, `Pow2Length`, `NoJsonEscape`) + `MULTIPLAT-*` `"scriptc"`/`"types"`/`"import"` exports. Verify: `bun nx run aspects:test` + `aspects:lint`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| **`S1.2 smoo-lmao-native`**               | `packages/2-storage/{lmao,arrow-builder}/**`                                                    | Entrypoints: `packages/2-storage/lmao/src/lib/schema/{LogSchema,defineLogSchema,extend,systemSchema,types}.ts` (from `lmao-stsc-native`). Finish structural `LogSchema<T>` + `extendSchema(base, ext)` for standalone `scriptc` native binaries without `#tracer` shims; move slow cross-package benchmark tests to `9-verification`. Verify: `bun nx run-many -t lint test build -p lmao,arrow-builder`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| **`S1.3 smoo-bend-proven-kernel`**        | `packages/3-compiler/bend-emit/**`                                                              | Entrypoints: `packages/3-compiler/bend-emit/src/cli.ts` (folding `085c1c6ec` `--bendrt-lib`). Add `--proven-kernel` / `--sts-module` direct production TypeScript kernel emission + mandatory negative counterexample theorem check; delete redundant `fast-check` fuzz suites over Bend2-proven functions. Verify: `bun nx run-many -t lint test build -p bend-emit`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| **`S1.4 smoo-cowshed-io-and-cas`**        | `packages/6-platform/cowshed/**`                                                                | Entrypoints: `crates/cowshed-core/src/{storage/apfs/extents.rs,metadata.rs,runtime/supervisor.rs}`, `crates/cowshed-shell/tests/script_host.rs`, Seatbelt/bwrap profile generators. Reuse `RegionCursor` (`copy.rs`) in `extents.rs` catch-up/shared-bytes loops (fenced by probe-count test), mount `<build-cache>` external runner CAS read-only inside sandboxes, replace `UnixStream::shutdown` with descriptor `close()`/`drop`, remove production `env!("CARGO_MANIFEST_DIR")`, and batch Tokio FS sequences into single blocking segments. Verify: `bun nx run-many -t lint test build -p cowshed` + `bun run check:linux`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| **`S1.5 smoo-pack-release-and-cross-ci`** | `packages/4-devtools/{cli,nx-plugin}/**`, `specs/cowshed/05_gateway.md`, `.github/workflows/**` | Entrypoints: `packages/4-devtools/cli/src/{release/dispatch.ts,release/core.ts,monorepo/validate.ts,pack/*}`, `packages/4-devtools/nx-plugin/src/index.ts`. (1) Bundle `"private": true` (`dist:internal`) workspace leaves into published `dist/` at pack time, strip from packed `dependencies`, verify with `publint`, and add `VIS-BINARY-LEAK` `.rodata`/symbol scanning on released `cowshed` binaries; (2) **decouple `smoo release dispatch` from `cowshed land-turn`** (remove `LAND_TURN` requirement in `release/dispatch.ts` & `specs/cowshed/05_gateway.md`, use GitHub `workflow_dispatch` concurrency group + push-race retry loop in `.github/workflows/publish.yml` so releases never block local `cowshed land`); (3) enforce `NO-TIMER-TEST-WAITS` / bare wall-clock test assertion bans across `SmoothBricks` test suites, narrow `tsconfig.lib.json` `extends` inputs, honor `smoo.taskRunner = "external"` & PATH-first runner resolution (`SMOO_STOCK_NX=1` inside `smoo release`), harden `smoo.remoteCache` fork-PR OIDC gating (`NX_SELF_HOSTED_REMOTE_CACHE_OIDC_AUDIENCE`), and cross-compile `darwin-{arm64,x64}` artifacts on Linux + `/public` Nix binary cache substituter (retiring `macos-devenv`). Verify: `nx run-many -t lint test build -p cli,nx-plugin`. |

---

## 5. Wave S2 — Test Amputation, Single-Copy Bench Under Load & Crate Retirement (`-> smoo-w2-lane`)

1. **`S2.1 smoo-prune-superseded-tests`:** Strip slow `cargo-test-*` suites and duplicate consumer tests for
   `packages/1-base/{columine,bitmosaic}` from synchronous gating first so iteration runs in seconds while keeping
   Release Rust `src/` intact as the benchmark control arm.
2. **`S2.2 smoo-bench-and-retire-columine-bitmosaic` (`~ -230,000` LOC):** Confirm downstream callers use **1 canonical
   deduplicated pure Static TypeScript** `columine` and `bitmosaic` implementation, prove `TS / Release Rust <= 1.00`
   under load via co-scheduled interleaved A-B-B-A paired benchmarks (`n >= 32` windows + `A/A` spread check), and
   delete `packages/1-base/{columine,bitmosaic}` and `packages/4-devtools/nx-cache-server` (updating `Cargo.toml`
   `[workspace.members]` once on `smoo-w2-lane`).
