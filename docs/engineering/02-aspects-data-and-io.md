# 2. Aspects, Derivations vs. Caches, Byproducts & Batched I/O

## 2.1 Parse-Once Aspects Over Bare Primitives

Exported boundaries, persistent records, and collection keys reject bare `string`, `number`, raw `Uint8Array`, boolean
option bags, and unbranded `Map<string, ...>` keys:

- **Layer-1 Aspect authority:** `@smoothbricks/aspects` owns zero-dependency nominal brands, value Aspects, and generic
  runtime admission guards (`UniformDistribution`, `Blake3Bytes`, `Blake3Hex`, `Sha256Bytes`, `ByteCount`, `DurationMs`,
  `NetworkPort`, `Ascii`, `Utf8`, `HexLower`, `NoAsciiUpper`, `NoC0Control`, `NoPercentOrPlus`, `NoJsonEscape`,
  `NonEmpty`, `Sorted`, `Pow2Length`, `SemVer`, `JwtToken`).
- **Single-boundary ingress & direct uniform keys:** Unvalidated inputs parse once at the boundary; hand-rolled
  narrowing helpers (`isRecord`, `asObj`, `asStr`) and re-hashing or hex-roundtripping already-uniform cryptographic
  digests are banned.
- **Compiler-owned typed-AST lint passes retiring ESLint + `eslint-stdout`:** Formatting belongs to `tidy`, while ESLint
  and `eslint-stdout` retire onto typed-AST compiler lint passes that run directly on the typechecked AST across `src/`,
  `tooling/`, and `*.test.ts`. Four hard anti-slop rules are enforced mechanically everywhere:
  1. **Closed concrete schemas only:** Ban `any`, `Record<string, any>`, `Record<string, unknown>`,
     `Readonly<Record<string, unknown>>`, open index signatures (`{ [k: string]: any | unknown }`), and
     `Map<string, any | unknown>`; declare closed concrete schemas instead.
  2. **No hand-rolled typeguards or property probing:** Ban hand-written `x is T` / `asserts x is T` typeguards outside
     proven Aspect/schema mints, and ban manual narrowing helpers (`isRecord`, `isPlainRecord`, `asRecord`, `asObj`,
     `asStr`, `reqStr`, `optStr`, and `typeof x === 'object' && x !== null` property probing).
  3. **No open-typed Typia boundaries:** Refuse `typia.is<T>`, `typia.createIs<T>`, `typia.assert<T>`,
     `typia.validate<T>`, and `typia.json.*<T>` whenever `T` is or contains `any`, `unknown`,
     `Record<string, any | unknown>`, or an open index signature.
  4. **No bare domain primitives:** Reject bare `string`, `number`, or `Uint8Array` for paths, digests, IDs, ports,
     durations, byte counts, tokens, or URLs on exported boundaries, persistent records, class fields, and collection
     keys.

## 2.2 Four-Class State Taxonomy: Source vs. Enriched Derivation vs. Projection vs. Cache

Caching is a last resort (`specs/cowshed/01_storage.md`):

| State Class                          | Information Content                                                                                        | Lifecycle & Examples                                                                                                                    |
| ------------------------------------ | ---------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| **1. Source Authority**              | Irreproducible primary facts (git tree, filesystem/kernel mount tables, committed event logs)              | Read directly rather than mirrored into shadow registries or sidecar files.                                                             |
| **2. Enriched Execution Derivation** | Derived from **source inputs + runtime execution observations** absent from source bytes                   | Rebuildable only by re-executing tasks (e.g., recorded task durations, peak RSS, dynamic file read sets, and columnar LMAO trace runs). |
| **3. Pure Structural Projection**    | Deterministic $f(\text{authority})$ adding zero new information, laid out for $O(1)$ / $O(\log N)$ queries | Recomputable from local bytes (e.g., sorted offset planes where `a[0]` / `a[n-1]` / `lo ^ hi` answer min/max/prefix directly).          |
| **4. Pure Latency Cache**            | Duplicate byte copy held solely to mask physical latency across a slower tier                              | Evictable at any time; avoid whenever CPU L1/L2, ZFS ARC, OS page cache, or direct structural queries already answer.                   |

## 2.3 Coarsest-Homomorphism Byproducts & Minimum-Syscall Batched I/O

- **Coarsest single-pass summaries:** Accumulate `(or_all, and_all)` bit-summary quotients
  (`vary_mask = or_all ^ and_all`, `const_val = and_all & ~vary_mask`) for 1-instruction block refutation and
  constant-bitplane elision; derive lengths and bounds from successor offsets (`next.start - this.start`) and sorted
  boundary XOR (`lo ^ hi`).
- **Batch blocking FS sequences & retain kernel scan cursors:** Run multi-step filesystem sequences (`readdir` +
  `stat` + `read` + hash) in one synchronous worker segment with a reused buffer and explicit between-item
  cancellation/cleanup instead of per-file async thread-pool hops. Retain kernel scan boundaries
  (`SEEK_DATA`/`SEEK_HOLE` `RegionCursor` in `cowshed-apfs`, fenced by seam probe counts rather than timings).
- **Path-clean compiles & Darwin `AF_UNIX` `close()`:** Ban `env!("CARGO_MANIFEST_DIR")` in shipped Rust libraries
  (poisons cross-workspace compile caches) and close the last `AF_UNIX` descriptor (`drop`) rather than calling
  `shutdown()` on Darwin where blocked `recvmsg`/`read` peers can miss EOF wakeups.
