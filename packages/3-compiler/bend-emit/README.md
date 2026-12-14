# Bend emitter

`bend-emit` checks a Bend 2 book and emits its first-order kernel and law drivers as Rust, Goose, Go, TypeScript, pure
reentrant C11, and linkable LLVM bitcode (`.bc`). It lowers the checked terms, not the source syntax. Proof terms are
erased; emitted drivers exercise the claims over enumerated and seeded inputs. A law binding supplies the production
comparison separately.

## Command

```sh
bend-emit <model.bend> <outdir> --fns a,b --laws x,y [--manifest path]
```

- `--fns a,b` and `--laws x,y` select definitions and laws. The emitter includes definitions they reach.
- `--cap N` bounds enumerated cases per law (default 400). `--len N` bounds enumerated list length (default 3).
  `--adt-depth N` bounds enumerated nesting depth for recursive user ADTs (default 2). `--no-corpus x,y` leaves those
  laws' enumerated cases to their binding.
- `--props N` sets seeded draws per law (default 200). `--prop-len N` sets their list length bound (default 12).
- `--rust-module path`, `--ts-module path`, `--sts-module path`, or `--go-module path` writes one binding module instead
  of standalone drivers. `--sts-module` (and `--ts-module --proven-kernel`) emits pure Scoped TypeScript (dead-helper
  elimination, zero `Rng`/`gen_*`/`show_*`/`BigInt`, zero `as const`, zero `any`/`Record<string, unknown>`, exported
  `BEND_MODEL_NAME`/`BEND_CLOSURE_DIGEST`/`BEND_PROVEN_LAWS`/`BEND_NEGATIVE_CHECKS`) built for zero-warning
  `scriptc --tier static-only` native compilation. `--proven-kernel` verifies all `--laws` proofs, root-function
  coverage, and mandatory negative counterexample theorem rejection (each proven law's falsified claim must fail Bend2
  verification cleanly so vacuous proofs cannot pass) while emitting kernel-only code; `--counterexample path`
  (repeatable) additionally verifies that an external negative counterexample Bend book parses, typechecks its claim
  signatures, and fails Bend2 proof checking cleanly; `--verify-kernel` runs the pinned Lean BendTT `--verdict` kernel
  before emission. `--model-name name` supplies the model's name in its provenance header and manifest (the default is
  the input basename).
- `--c-module out.c`, `--c-header out.h`, `--c-arena`, and `--bc out.bc` emit pure, reentrant, lock-free, freestanding
  C11 (`<stdbool.h>`, `<stddef.h>`, `<stdint.h>` only; zero allocator, zero `main`, zero `abort`/`exit`) and/or linkable
  LLVM bitcode compiled via `clang -std=c11 -O2 -emit-llvm -c`. Exported functions and ADT types are prefixed by
  `--c-prefix name` (default derived from `--model-name`), while transitive helpers are emitted `static` so multiple
  books link into one binary with zero symbol collisions. `--target triple`, `--clang path` (default `CC` or `clang` on
  `PATH`), and `--thin-lto` configure `--bc` compilation. Heap-allocated `List<T>` and recursive ADTs are refused with a
  clear diagnostic in pure C11 mode.
- `--machine name:init=<fn>,step=<fn>,input=<Type>[,handled=<fn>]` (repeatable, `--ts-module` only) emits a state
  machine descriptor `machine_<name>` and enumerated input list `inputs_<name>()` for `@smoothbricks/bend-emit/mbt`,
  reusing the emitter's own `enumerate` bounded by `--len`, `--adt-depth`, and `--cap` (refusing if the enumerated input
  count exceeds `--cap`).
- `--manifest path` writes a deterministic JSON provenance manifest containing `modelName`, `bendRevision`,
  `hashAlgorithm` (`"blake3"`), per-law
  `{ name, proven, digest, params, hypsCount, corpusCount, propsCount, reachedFns }`, and per-machine
  `{ name, init, step, stateType, inputType, handled, inputCount }`. Each law `digest` is the 256-bit BLAKE3 hex digest
  over the de-Bruijn-normalized checked core type of the law, so alpha-equivalent laws with renamed binders produce
  identical digests. A law is `proven: true` only when its checked proof body exists and contains no hole (`?TODO`)
  directly or in any user proof def it reaches.

The command always takes both positionals; module mode does not use the output directory. Without module mode, it writes
`<stem>.rs`, `<stem>.goose`, `<stem>.go`, `<stem>.ts` and `run_<stem>.ts`.

## Supported fragment and lowerings

`bend-emit` accepts the first-order fragment over `Nat`, `Bool`, `List<T>`, and monomorphized first-order user and
`Base` ADTs (including `Maybe<T>`, `Result<E, A>`, `Either<A, B>`, non-dependent `Pair`/`Sigma`, and custom polymorphic
ADTs), plus call-site specialization of polymorphic first-order functions. It refuses closures, templates, dependent
non-trivial `Sigma`, and unsupported term/type forms; a checker or emitter refusal exits nonzero without writing an
output.

- **Equality and predicate laws**: laws may state hypotheses and claims as either equality (`{a == b : T}`) or
  `IsTrue(p)` (where `IsTrue` maps `True{} -> Unit` and `False{} -> Empty`, or is an abstract `IsTrue` law). `IsTrue(p)`
  lowers identically to `{p == True{} : Bool}`. Nullary laws (zero `for` binders) emit valid unit-tuple corpora (`()` in
  Rust, `[]` in TS).
- **Verified bounded arithmetic & bitwise lowerings**:
  - `Nat.add`, `Nat.sub` (saturating), `Nat.mul` (overflow-checked `< 2^48`), `Nat.div` (`div(a, 0) = 0`), `Nat.mod`
    (`mod(a, 0) = a`), and `Nat.is_{eq,ne,le,lt,ge,gt}` are verified against their Bend `Base` definitions on boundary
    and seeded pairs before lowering.
  - Structural user-defined Nat relations (`==`, `!=`, `<=`, `<`, `>=`, `>`) and structural `sub`/`mul` are verified
    against the recursive IR evaluator before lowering.
  - User-defined Nat arithmetic/bitwise defs named `sub`, `mul`, `div`, `mod`, `bit_and`, `bit_or`, `bit_xor`, `shl`
    (overflow-checked `< 2^48`), `shr`, `popcount`, and `ctz` (matching either `ctz(0) = 0` or `ctz(0) = 64`) are
    lowered to native 48-bit-exact operations only after verifying exact agreement with their Bend recursive definitions
    on boundary and seeded inputs. TypeScript bitwise helpers use `BigInt` internally so values above `2^31` remain
    exact.
- **Vacuity-rate tracking & definedness gate**:
  - Standalone drivers and `run_<stem>.ts` print `tested`/`vacuous` counts and a `definedness` summary per law, failing
    closed (exit 1) if any law with `total > 0` has `tested == 0` (100% vacuous), unless `--allow-vacuous` is passed.
  - Binding modules emit `LawStats` and a companion `check_<law>_definedness()` (`Check_<law>_definedness()` in Go)
    without changing existing `law_*`, `corpus_*`, or `Drive_*` signatures.
- **Recursive user ADTs**: self-recursive and mutually-recursive user ADTs (such as radix trees and ancestor paths) are
  automatically detected, wrapped in `Rc<T>` in Rust to prevent `E0072` infinite-size errors while keeping clones O(1),
  and enumerated and property-generated with strict depth bounds (`--adt-depth`, default 2; seeded draws capped at
  depth 3) across all four targets.
- **Iterative tail-call lowering**: single-function self-tail-recursive definitions lower to iterative loops in Rust
  (`loop`), TypeScript (`tail: for (;;)`), Go (`tail: for`), and C11 (`for (;;)`), avoiding call-stack overflow on deep
  inputs.

## Package API and local link

```ts
import { checkBendFile } from '@smoothbricks/bend-emit';

const book = await checkBendFile('model.bend');
const output = book.emit({
  target: { kind: 'all', stem: 'model' },
  functions: ['a', 'b'],
  laws: ['x'],
});
// output.manifest holds the deterministic provenance manifest and BLAKE3 law digests.
```

`checkBendFile` loads and checks once; `emit` returns the sources, counts, and `manifest` without writing files, and
`skeleton` derives proof skeletons from the same checked book without re-checking `Base`. Multiple calls on one checked
book are independent. The package runs on Bun. To test a local package in another checkout:

```sh
(cd <provider>/packages/bend-emit && bun link)
(cd <consumer> && bun link @smoothbricks/bend-emit)
(cd <consumer> && bun run bend-emit <model.bend> <outdir> --fns a,b --laws x,y)
```

The linked command needs no build or checker environment variable. The regular package build emits the public TypeScript
declarations for publication.

## Proof skeletons

`bend-emit skeleton` derives Bend 2 proof skeletons directly from the checked core terms of a book's functions and laws,
splitting open binders in Bend 2's legal `match` order and emitting definitions in callee-before-caller dependency
order.

```sh
bend-emit skeleton <book.bend> --law x,y
bend-emit skeleton <book.bend> --all
```

```ts
import { checkBendFile } from '@smoothbricks/bend-emit';

const book = await checkBendFile('model.bend');
const result = book.skeleton({ laws: ['x'] }); // omit `laws` for all eligible proof defs
// result.defs    -> SkeletonDef[] in dependency order (each verified with Bend2 `def_check`)
// result.skipped -> already-proved defs left untouched
// result.source  -> formatted Bend 2 source ready to splice
```

- **Non-overwrite rule:** `skeleton` never overwrites an existing proof. It generates skeletons only for unfilled `law`
  declarations (no `def` body yet) and proof defs whose body is a single hole (`?TODO`).
  - `book.skeleton(...)` returns any already-proved def names in `result.skipped` without emitting them.
  - `bend-emit skeleton <book.bend> --all` (or omitting `--law`) skips already-proved defs and reports them on stderr.
  - `bend-emit skeleton <book.bend> --law x` refuses with a nonzero exit naming `x` if `x` already has a non-hole proof.
- **Leaves:** each branch of the generated match tree terminates in one of:
  - `{==}` (when Bend 2's `term_compare("EQ", ...)` accepts the branch's equality goal by computation) or `Unit{}` (for
    a `IsTrue(p)` goal reducing to `Unit`),
  - `Empty.absurd(<goal>, h)` (when an in-scope hypothesis reduces to `Empty`, e.g. `IsTrue(False{})`),
  - `h` (when an in-scope live hypothesis already has a type fitting the branch goal),
  - a direct structurally decreasing self-call verified against Bend 2's left-to-right `term_descend` termination rule,
    or
  - a typed hole `{?TODO : <remaining goal>}` naming the remaining goal where a lemma or rewrite is needed.
- Every emitted skeleton is parsed back and checked with Bend 2's `def_check` before being returned.

## State machines and model-based testing

`bend-emit` can emit a checked Bend state machine in `--ts-module` mode, and `@smoothbricks/bend-emit/mbt` provides a
general, zero-dependency in-memory walker over any `Machine<S, I>` (emitted or hand-constructed).

### Machine selection

Select one or more machines with `--machine name:init=<fn>,step=<fn>,input=<Type>[,handled=<fn>]` (or
`machines: [{ name, init, step, input, handled? }]` in `book.emit`):

- `init` must take 0 parameters and return `State`.
- `step` must take `(State, Input)` and return `State`; `input` must match `step`'s second parameter type.
- `handled` (optional) must take `(State, Input)` and return `Bool`.
- The emitter compiles `init`, `step`, and `handled` into the reachable closure and enumerates `input` using its own
  `enumerate` (under `--len`, `--adt-depth`, and `--cap`). If `enumerate` yields 0 values or more than `--cap`, emission
  refuses rather than silently truncating the machine's input alphabet.
- In `--ts-module`, each machine emits `inputs_<name>()` and `machine_<name>`
  (`{ name, init, step, inputs, showState, showInput, isHandledSelfLoop? }`), structurally satisfying `Machine<S, I>`
  with no runtime import in the generated file.

### Unhandled inputs and the declared escape

Because Bend functions are total, a model represents a disallowed or ignored input `i` in state `s` as a self-loop:
`showState(step(s, i)) === showState(s)`. Checking only state-changing paths misses implementations that accidentally
mutate state when handed a disallowed input. `@smoothbricks/bend-emit/mbt` therefore treats every model self-loop as an
**unhandled** input and asserts that applying `i` leaves `showState(project(impl))` unchanged.

When a self-loop is a genuinely handled idempotent transition rather than an ignored input (for example, a heartbeat or
ping that keeps the same projected state), the model declares it via `handled=<fn>`
(`isHandledSelfLoop(s, i) === true`). Declared handled self-loops are exercised and counted as handled transitions
rather than unhandled inputs.

### Runtime walker and generators (`@smoothbricks/bend-emit/mbt`)

`exploreMachine(machine, maxStates)`, `transitionCoveragePaths(graph, excludedKeys?)`, `simplePaths(graph, options)`,
and `walkMachine(machine, binding, options)` operate on any `Machine<S, I>` in memory, keying states and inputs by
`showState` and `showInput` with no logging and no tracing dependency. Reachable-state exploration is bounded by an
explicit `maxStates` budget; exhaustion is always reported in `result.budget` and fails closed.

A binding supplies `{ create(), apply(impl, input) -> impl | 'cannot-drive', project(impl) -> S, excluded? }`. After
every step, the walker compares `showState(project(impl))` with the model state. `transitions.total` counts every
reachable `(state, input)` pair (handled and unhandled self-loops alike), and `unhandled` reports
`{ checked, total, failed }` for the unhandled subset.

- **Generator A (`generator: 'transition-coverage'`)**: computes BFS shortest paths from `init` to every reachable state
  (preferring non-excluded edges) and emits one path per non-excluded `(state, input)` transition
  (`shortestPath(init -> s) + (s, i)`), linear in reachable transitions. Fails closed unless
  `covered / (total - excluded) === 100%`; any step where `apply` returns `'cannot-drive'` for a non-excluded transition
  leaves that transition uncovered, and any `excluded` row naming no model transition, repeating a transition, or giving
  an empty `why` fails closed.
- **Generator B (`generator: 'simple-paths'`)**: enumerates all simple (acyclic, no repeated state key) paths from
  `init` up to `maxDepth` (bounded by `maxPaths`, default 10,000) to exercise order interactions and alternative routes.
  Reports coverage and fails closed on state mismatches, unhandled mutations, invalid exclusions, or budget exhaustion.

## Go binding

`--go-module model.go` emits `package bendmodel`. Select `{ kind: 'go-module', modelName, flags }` through the library
for the same source. Nat is `uint64` with the same checked addition bound as the other targets. Bool is `bool`. A list
is `*List[T]` (`nil` is empty; fields `Head` and `Tail`). A monomorphic datatype `Packet` is the sealed interface
`Type_Packet`; `Ctor_Packed{F0: n, F1: live, F2: items}` constructs its `Packed` variant. Monomorphized generic ADTs
disambiguate constructors by their instantiated type name (for example `Type_Maybe_Nat` and `Ctor_Maybe_Nat_Some`).

`Fn_number(x)` runs the model. `Law_all_packets_are_zero(x)` returns `(ok, lhs)`; a false hypothesis returns
`(true, "vacuous")`. `Drive_all_packets_are_zero(visit)` calls `visit(kind, index, ok, lhs, x)` on the shared corpus
(`kind == "law"`) and then on the shared seeded draws (`"prop"`). `Check_all_packets_are_zero_definedness()` returns a
`LawStats` summary (`Total`, `Tested`, `Vacuous`, `Failed`, `IsVacuous()`, `Passed()`). Indices in each start at zero. A
binding uses these typed inputs to run production in the same process. No Go command is invoked during emission.

To exercise the package's conformance fixture from this directory:

```sh
out=$(mktemp -d)
laws=packets_agree,guarded_lists_agree,all_packets_are_zero
bun bin/bend-emit.ts test/conformance.bend "$out" --laws "$laws" --cap 40 --len 2 --props 16
bun "$out/run_conformance.ts" --build
```

The last command needs `rustc`, `go`, Bun, and the Goose language compiler (`GOOSE` can name it). It builds each native
driver once, then compares row identities, verdicts and canonical results. Run without `--build` to reuse the binaries.
The first two laws must pass on all four targets. The open law must fail with status **1**, not a tool failure **2**;
the four targets must agree on `Packed(0,false,[])` as the first counterexample, with lhs `1`.

To build and then execute the callable-package witness separately:

```sh
bun bin/bend-emit.ts test/conformance.bend . --go-module "$out/model.go" --laws "$laws" --cap 40 --len 2 --props 16
cp test/testdata/binding_test.go "$out/"
go test -c -o "$out/binding.test" "$out/model.go" "$out/binding_test.go"
"$out/binding.test" -test.v
```

## Checker custody

The package carries the checker `bend2/bend.ts`, its `bend2/base.bend` standard library, and `LICENSE` from
[bendlang/bend at `38103b3d46425026eff2d16bef93684967bee992`](https://github.com/bendlang/bend/tree/38103b3d46425026eff2d16bef93684967bee992),
under `vendor/bend2/`. The checker and standard library stay side by side as upstream expects. Neither linking nor
running the command downloads a checker. A checker update replaces these files from one named revision, then rechecks
the bound laws and compares their emissions. The vendored checker marks the local TypeScript compatibility edits; they
preserve the pinned checker's behavior.

The gateway's production `Turns` binding follows
[Cowshed gateway §Land turns](../../specs/cowshed/05_gateway.md#land-turns). From the repository root run
`bun run --filter @smoothbricks/cowshed emit-land-turn-law` to regenerate its kernel; add `--check` to compare without
rewriting it.
