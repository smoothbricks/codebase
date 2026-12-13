# 1. Closed `1..9` Layer DAG, Multi-Platform Exports & Visibility

## 1.1 Closed Single-Digit `1..9` Layer Taxonomy

Every workspace package belongs to one single-digit layer folder under `packages/<1..9>-<layer>/<pkg>`. Upward edges
(`toLayer > fromLayer`), layer `0`, multi-digit prefixes (`10..99`), intra-layer cycles, imports from Layers `1..8` into
`9-verification`, and **cross-package relative imports** (`../../other-pkg/src/...` bypassing
`package.json#dependencies` and `package.json#exports`) are refused at write, lint, and compile time:

| Layer   | Folder           | Owns in SmoothBricks                                                                                                                                                                                                                                         |
| ------- | ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **`1`** | `1-base`         | Zero-I/O pure primitives, Aspects, value types, and validation (`aspects`, `time`, `duration`, `money`, `validation`). Carries `tier:pure-core`: 0 LMAO runtime tracers, 0 host I/O, 0 `node:*` syscalls, co-located unit tests and Bend2 proofs.            |
| **`2`** | `2-storage`      | Columnar Arrow builders and zero-alloc ring/trace buffers (`arrow-builder`, `lmao`).                                                                                                                                                                         |
| **`3`** | `3-compiler`     | Bend2 proof/kernel emitters and TypeScript compiler transformers (`bend-emit`, `lmao-ttsc`).                                                                                                                                                                 |
| **`4`** | `4-devtools`     | Monorepo CLI, Nx plugin, build-input hashing, Cargo artifact retention, OS process telemetry, and trace inspector (`cli`, `nx-plugin`, `build-inputs`, `cargo-retain`, `nextest-extract`, `failure-summary`, `eslint-stdout`, `procinfo`, `lmao-inspector`). |
| **`5`** | `5-engine`       | Platform-agnostic reactive state-machine and navigation cores (`statebus-core`, `statebus-data-loader`, `statebus-navigation-core`).                                                                                                                         |
| **`6`** | `6-platform`     | Sandboxed Copy-on-Write workspace substrates and `<1.5k` LOC kernel syscall leaves (`cowshed`).                                                                                                                                                              |
| **`7`** | `7-adapter`      | UI framework, browser, query, and editor bindings (`statebus-react`, `statebus-tanstack-query`, `statebus-navigation-browser`, `opencode-entangled`).                                                                                                        |
| **`8`** | `8-domain`       | Deployable documentation and application targets (`targets/*`).                                                                                                                                                                                              |
| **`9`** | `9-verification` | `scope:test-only` isolated cross-system E2E suites and macro-benchmarks (`lmao-expo-benchmark`), distinct from co-located unit/trace tests and Bend2 proofs inside Layers `1..8`.                                                                            |

## 1.2 Multi-Platform Conditional `exports`

Multi-runtime packages keep 90–99% of their logic in platform-agnostic `src/core/*.ts` and isolate `<80` LOC host leaves
under `src/platform/*.ts`:

- **Canonical condition order:** `"scriptc"` (when pure Static TypeScript source is exported to native compilation),
  `"types"` (pointing strictly to emitted `.d.ts` files), followed by `"workerd"`, `"react-native"`, `"bun"`,
  `"browser"`, `"import"`, `"default"`.
- **No `#*` subpath `imports` & disjoint output directories:** Private `#*` subpath import maps are banned in published
  packages so `.d.ts` outputs never leak `.ts` shim paths, and JS/declaration outputs (`dist/`) stay disjoint from
  native binary outputs (`dist-bin/`).

## 1.3 Orthogonal Visibility (`vis:*`) vs. `dist:internal` Leaf Bundling & Root Fixes

- **Visibility vs. packaging:** Fine-grained `"private": true` (`dist:internal`) workspace leaves keep compilation and
  test invalidation cones narrow without multiplying published npm packages; `smoo` bundles `dist:internal` leaves
  directly into published `dist/` artifacts at pack time, strips them from packed `dependencies`, and verifies with
  `publint`.
- **Fix at the root & runtime-first leaves:** Fix defects upstreamably in `scriptc`, `bend-emit` (`--bendrt-lib`,
  `--proven-kernel`), `nx-plugin`, and `cowshed` rather than adding downstream patches or duplicate I/O copies. Native
  Rust/C crates are restricted to `<1.5k` LOC kernel primitives absent from `scriptc`'s runtime.
- **Repository stances (`ours | adopted | patch`):** `ours` enforces all `1..9`, Aspect, LMAO, and clone/perf gates;
  `adopted` enforces full rules on touched modules while ratcheting untouched upstream code from git `merge-base`;
  `patch` preserves upstream layout on minimal patch queues.
