# Nx Plugin

Local Nx plugin for workspace-standard package setup and missing inferred targets.

Workspace policy preserves configured plugin entries other than the disabled `@nx/js/typescript`, including their
options, include/exclude filters and order. It adds the bare `@smoothbricks/nx-plugin` entry only when the plugin is
absent; repeated updates do not replace an existing configured entry or discard scoped instances. Malformed plugin
values are reported rather than replaced, and an unchanged Nx Tree configuration is not serialized again.

The public plugin entry loads its transformed bootstrap product synchronously, matching Nx's real `handleImport` require
path in Node and Bun. A missing `dist/index.js` refuses by name and gives the `ttsc` bootstrap command; it never returns
an empty graph or loads raw development source in place of transformed code.

## Writing plugin code

These rules govern every Nx plugin written in this repository or in a consuming repository, a plugin local to one
workspace included. [Target Ownership](#target-ownership) lists what this plugin already infers; read it before adding
inference.

1. **Reuse Nx; never re-implement it.** Graph and target shapes (devkit's `ProjectGraph` and `TargetConfiguration`),
   `dependsOn` normalization (`normalizeDependencyConfigDefinition`) and task-graph expansion (`createTaskGraph`) come
   from Nx, imported from `nx/src/…` as this package's sources import them (`nx/src/devkit-exports.js` is the module
   `@nx/devkit` publishes). A plugin carries no traversal of its own and no second `dependsOn` parser, and checks what
   Nx already ships before adding a dependency. `dependsOn` takes `^`, wildcards such as `^*-js`, `project:target` and
   object forms; a copy answers for the spellings its author thought of and drifts from the Nx that schedules the task,
   and it never receives a repair of the pinned Nx ([Nx 24.1.1 Runtime Patch](#nx-2411-runtime-patch)).
2. **Put each decision in the hook that sees its data.** `createNodesV2` infers targets for each project file it
   matches, before any graph exists. `createDependencies` adds project edges and has no dependency graph yet.
   `createMetadata` runs after both, with every project's merged targets and the edges the plugins added (Nx adds a
   project's own `implicitDependencies` edges after it), so whole-graph validation belongs there, where a throw fails
   graph construction. A check in an earlier hook judges a graph that is not built.
3. **Derive inputs and outputs from the source of truth.** A target hashes exactly what determines its result and
   declares every output a cache hit must restore. Where the plugin can compute a set, it reads it from the file that
   owns it and keeps no hand list beside it (AGENTS.md, Done): a missing entry replays a stale result, and an extra one
   misses the cache. Mutable tool state is never an output
   ([Cowshed Build-State Output Policy](#cowshed-build-state-output-policy)).
4. **Decide in a pure core.** A hook is a thin shell: it reads Nx's context and the files, calls a pure function over
   plain values (a `ProjectGraph`, a `TargetConfiguration`, parsed manifest text) and returns the answer. Table-driven
   tests call the function with in-memory devkit values, so its verdict is the same in every checkout and reproduces
   without a workspace (AGENTS.md, Proof).
5. **Refuse at graph time.** When a project, target or edge is wrong, or the plugin cannot tell, graph construction
   fails with a typed error that names the project, the target, the edge and the fix. The plugin never warns and
   continues, and never leaves the case to a gate or CI: a warning scrolls past while tasks run and cache results on a
   graph the plugin could not judge, and a gate or CI finds the problem only after those results exist.
6. **Test through devkit values, never an Nx process.** The plugin's contract is the value its hook returns; Nx's
   behavior is Nx's to test (AGENTS.md, Proof). A wiring gets at most one `nx show project` smoke.
   [Test Fixtures That Run Nx](#test-fixtures-that-run-nx) owns the rule and its fixtures.
7. **A change to inferred targets runs the workspace policy.** Its unit's checks include
   `@smoothbricks/codebase:monorepo-check` beside this package's tests. The policy judges each target as Nx resolves it,
   the inferred value merged with `nx.json`'s `targetDefaults`, and a test of the hook's returned value never sees that
   merge: typecheck-once inferred a noop `typecheck` with no `inputs`, its tests asserted that shape, and only the batch
   gate found that `targetDefaults` cached it, so Nx hashed every file under each project root.

## Target Ownership

Official `@nx/js/typescript` inference is disabled because it cannot run the workspace's source transformers. A package

with `tsconfig.lib.json` receives transformer-aware `tsc-js` and `typecheck` targets from this plugin. Where the
inferred `tsc-js` runs, `typecheck` is an `nx:noop` target depending on it, so library sources are type-checked once, by
the emitting compile; where a declaration replaces `tsc-js`'s command or tsconfig, `typecheck` runs the standalone
check.

`@smoothbricks/nx-plugin` also owns inferred targets Nx does not provide here:

- `typecheck-tests` and `typecheck-tests:watch` from `tsconfig.test.json`
- `test-watch` from explicit `test` commands for Bun and Vitest packages
- Cargo workspace targets from a neighboring workspace-root `Cargo.toml`
- aggregate `build` and `lint` targets
- a cached `shard-timings` check, which `lint` depends on, beside `bun test` targets sharded with `--shard` and balanced
  with `--timings`
- a cached `deploy` for a PRIVATE project with a wrangler manifest: the `wrangler-deploy` executor, which runs
  `smoo wrangler deploy-stage --stage <stage>`

The deploy is one target that takes whichever stage it is given, never a configuration per stage: pull-request stages
are `prN` for unbounded N, so `nx run <project>:deploy --stage=pr42` has to work for a stage no enumeration could list.
It is cached on what it uploads (the project's files and its build half's output) and the stage, but the executor's
hasher answers that hash only while the stage serves the version tagged with it. Any other live version, or none it can
read, adds a nonce to the hash, so the run misses and deploys, still tagging the artifact's version; a rollback is never
answered from the cache. Hashing the live tag in instead would never converge, since the version is tagged with the
hash. Declaring `deploy` locally overrides only the properties it names, so a project adds cross-project ordering with
`"dependsOn": ["...", "backend:deploy"]` and keeps the inferred executor; a project that declares `deploy-build` gets
that edge instead of `build`, and the plugin caches that half without inventing its command.

`private: true` is half the detection, because a wrangler manifest alone does not mean deployable: a published library
ships one to document the Durable Object binding it implements, and that manifest carries the same `name`, `main` and
`compatibility_date` a deployable worker's does. So the inferred target goes to packages npm will never publish, and a
published package that really is deployed declares `deploy` itself. Whether CI deploys any of them is a separate
question, answered only by the deploy tags the CLI reads (`stage-deploy-target` and its three siblings).

Lint commands are inferred per project. A workspace `tidy` configuration (`tidy.json`, `tidy.jsonc` or `tidy.toml`)
enables the project-wide `tidy check` (keyed by `{ "env": "SMOO_TIDY" }` and filtered through `.git-format-staged.yml`'s
`tidy` patterns when present); an ESLint flat configuration enables `bun lint` for existing JavaScript/TypeScript files
under that project's `src` and the files its `tsconfig.test.json` declares, wherever they live. TypeScript resolves
inherited `include`, `files` and `exclude`. Only files in Nx's workspace file index (.gitignore and .nxignore applied)
count, so a gitignored generated module that a build left on disk is neither linted nor keyed, and the lint target is
the same in every checkout of one tree. Rust-only source trees keep their Cargo validation and manifest checks without
invoking a linter on nonexistent JavaScript inputs. Test-config diagnostics retain TypeScript's parsed-command-line
types through bootstrap emit; invalid declarations fail with their diagnostic code and message, while an empty test
program (TS18003) contributes no test files.

The command names no file. It is
`"$SMOO_LINT_BUN" lint --no-script --type-aware --no-warn-ignored -f stylish {eslintSources}`, and the target's
`eslintProjectRoot` option names the project whose sources the placeholder stands for. `SMOO_LINT_BUN` names the managed
Bun that `devenv.smoo.nix` pins for every repository (a Bun 1.4.6 canary, the first with `bun lint`). It is the shell's
own `bun` unless a repository builds its runtime Bun itself, and then it stays the managed one, so a repository's
runtime Bun never decides whether or how it lints; the command refuses an unset variable. A graph holds the files of the
moment it was computed, and the daemon serves it past a deletion or an addition its watcher never reported: a list in
the command made ESLint refuse a pattern no file matches, and left a new file unlinted, until the graph recomputed. The
`all-verdicts` executor replaces the placeholder when the command runs, with the files the rules above select out of a
fresh workspace file index: a new native context over the filesystem, never the table of the process or of the daemon,
which learn of a write only when a watcher event reaches them. A project with none passes without starting a linter.
Adding JavaScript/TypeScript sources or changing the declared test program changes what the next run lints, with no
graph computation in between.

`bun lint` reads the workspace's `eslint.config.*` itself, the nearest one above each file as ESLint's lookup does, and
builds its own types for the type-aware rules. `--no-script` keeps a root `lint` script from running in its place, and
`-f stylish` prints ESLint's own report. It hands a rule written in JavaScript no TypeScript program, so a type-directed
custom rule cannot run in it. Such rules are configured in a typed config, a file named
`eslint.typed.config.{js,mjs,cjs,ts,mts,cts}` that neither linter's lookup reaches. The typed config in the nearest
directory at or above a project's root applies to it (the project's own, else the workspace root's), and the project's
`lint` then also runs `eslint --no-config-lookup --no-warn-ignored -c <that config> {eslintSources}`: one ESLint pass,
over that config alone, since each pass builds the project's type program. A project config that wants the workspace's
typed blocks imports them. The config's own `files` blocks decide what the pass reads; `--no-warn-ignored` because the
placeholder also names sources no typed block matches. A lint is keyed by every path a typed config of its project can
have, each name in each directory from the project root up to the workspace root, whether or not a file is there: a
typed config added, removed or moved nearer re-keys the lints it applies to, and a sibling project's typed config keys
nothing else. The pass itself is keyed by the workspace files its config loads and the lock scopes of the packages it
loads by name, on the projects it applies to and no other. A lint that runs `bun lint` is also keyed by
`{ "env": "SMOO_LINT_BUN" }` (the store path): the linter and its built-in rules are that pinned Bun binary, which no
lockfile names, so moving the pin re-runs every lint without coupling to the repository's runtime Bun. Because
`bun lint --type-aware` types each linted file with the nearest `tsconfig.json` above it, a lint also keys every
`tsconfig.json` path outside the project root from each linted file's directory up to and including its nearest existing
one, plus the `extends` chain of each such existing config. A typed config applies only in a workspace whose root ESLint
configuration enables the lint, and two typed configs in one directory are refused.

The lint inputs key the same program without naming each file: the test declaration and its existing `extends` chain,
one glob over the JavaScript and TypeScript kinds for each directory the declaration's include patterns walk (none for a
directory outside the workspace or inside a build output directory), and every other program file by name. A file the
program gains is keyed the moment it exists. A glob also covers what `exclude` removes from the program: keyed, never
linted. The target's `metadata.eslintFileSet` retains the command and the workspace-relative file list the graph
resolved, for cache inspectors: the list describes that graph, and what runs is read when it runs.
`@smoothbricks/nx-plugin/eslint-file-set` owns its type and generated validator; an inspector can resolve each file's
actual ESLint parser program instead of guessing from the project or target name.

The `lint` target runs its commands with this plugin's `all-verdicts` executor, not Nx's `run-commands`, which in
parallel terminates the other commands once one fails and serially never starts the ones after a failure: one tool's
errors would hide another's until a later run. `all-verdicts` starts every command at once, and none ends another. Each
command's output prints as one block when it closes, then every command's verdict: `PASS`, `FAIL (exit n)`, or
`UNJUDGED` with its cause when a signal ended it, it never started, or the run itself was signalled. A signal to the run
ends each command's process group, and the run then ends by the same signal. The target passes only when every command
passed; an empty command list is refused, since it could never fail. The options are `commands`, `cwd` and, for a
project with a command that names the placeholder, `eslintProjectRoot`; a command's block and verdict name it as it ran.

Lint inputs include dependency production inputs because the type-aware lint reads dependencies' declarations. This uses
`^production` unless the workspace opts into the versionless production input described below. Keep
`targetDefaults.lint` limited to shared cache policy or additive inputs such as `["...", "^production"]`. Smoo's
workspace policy removes static lint executors, commands, dependencies, outputs and replacement input lists because they
override source-aware inference for every project. Project-local `nx.targets.lint` declarations retain normal Nx
override precedence.

The workspace ESLint configuration keys every lint target with the config files and exactly the workspace files they
load, read the way ESLint loads them (`src/eslint-config-closure.ts`). Under Node, ESLint loads a TypeScript config
through jiti and any other config with a native `import()`, and every module a config reaches loads the same way. For a
jiti config the walk runs jiti's own transform, so an import that only types use is erased exactly as jiti erases it,
and jiti's own resolver picks each file under the `require` or `import` conditions of the call. The walk runs in
whichever process builds the graph (the Nx CLI, its daemon, smoo), so it restores `Error.prepareStackTrace` and
`Error.stackTraceLimit` after each transform: jiti's Babel replaces both for the life of the process, and under Bun the
wrapper it leaves makes every later `Error.captureStackTrace` onto a non-Error object throw (oven-sh/bun#46393), as
follow-redirects' error types do when axios loads. For a native config `import type` and `export type` are erased, and
the `node` that runs ESLint resolves each load with `createRequire(module).resolve` or
`import.meta.resolve(specifier, module)`, one process per walk layer. A builtin, or a package installed outside the
workspace's own files, adds nothing: the project's bun lock-scope node among the check inputs already keys what is
installed. A package that resolves into the workspace (a member linked into `node_modules`) is keyed and walked like a
relative module. Every loaded file also keys the package.json files that decide how it loads: the nearest one (its
module format), a member's own (its entry) and that of a directory a relative specifier enters (its `main`). A load
whose specifier the source does not spell (`require(name)`, `import(path)`, `module.require`, `module['require']`,
`require.call`/`apply`/`bind`, an alias of `require`, `createRequire`), a specifier that is neither relative nor a
package name, one the loader cannot resolve, and a workspace file outside Nx's index fail graph construction with the
config, the loading module and the load: lint cannot cache a verdict its key does not cover. A file beside the config's
modules that no config loads keys no lint target.

Smoo's workspace policy also sets `"cacheDirectory": ".nx/cache"` in the root `nx.json`, and `smoo monorepo check` fails
without it. With no `NX_*_DIRECTORY` variable set, as in a host shell, the pinned Nx otherwise moves the task cache and
its database to a per-user `~/.nx/<id>` keyed by the repository's remote, which every checkout of the repository shares.
A configured `cacheDirectory` keeps the cache in the checkout's `.nx/cache` and the task database in its
`.nx/workspace-data` (nx.json has no key for the database's directory). Cowshed links both into the checkout's build
volume, and `src/nx-state-location.test.ts` checks where this repository's host Nx resolves them.

The plugin's own `nx run nx-plugin:test` aggregates four bounded Bun targets. Each uses Bun's native
`--timings=test-timings.json --shard=N/4` partition to balance measured per-file work, while normal discovery still runs
every test file (including newly added files) exactly once. A failed shard fails the aggregate. Each shard, and
`test-host`, is cached the way the unsharded `test` was: `targetDefaults.test` keys only the target named `test`, so a
target split from it states `"cache": true` and its inputs itself (`test-host` also hashes the cowshed build it runs).
`smoo monorepo validate` refuses a member of a cached aggregate that states no `cache`, since Nx then never caches it:
the shards ran on every gate from 10-02 to 10-22 for that reason. The shard count and standard 120-second target
deadline stay unchanged. Bun cuts the path-sorted files into four contiguous runs and costs a file the manifest does not
name at the manifest's median, so files added without a refresh cluster into one shard and can push it past its
deadline. The inferred `shard-timings` target makes that loud instead: for any project whose `bun test` targets carry
both `--shard=N/M` and `--timings=<file>`, it replays Bun's discovery rules without running a test and fails naming
every file the shards would run that the manifest does not name, with the refresh command
`smoo nx refresh-test-timings <project>`. That command runs the suite once without `--shard`, adding `--update-timings`,
and then repeats the check. Refresh after adding or slowing a test file; the manifest is scheduling data, not a test
allowlist. The shards of one suite must share one cwd and every argument but `--shard`, pass flag values as
`--flag=value`, and use no shell syntax beyond quoting; a shard command that breaks this fails graph construction,
because the files it runs could only be guessed.

Real Nx fixtures own their cache and workspace-data directories and stop their daemon before removing the fixture. The
daemon is the process its workspace record names, and its descendants, found by walking down its children; those get
SIGTERM and are awaited. Nothing is signalled because it works in the fixture: where a process works says nothing about
whose it is (`specs/cowshed/11_shell.md`, "Process identity and signal ownership"). A process that left the daemon's
tree (a child its last act started, reparented when it exited) stays in the tree the job's supervisor observes, and is
retired with the test command's subtree when that command ends (`bounded-exec`, below). No fixture helper reads a
process it was not given: each starts from pids its caller holds (a child it spawned, a daemon's record, the test
process itself) and walks down their children (procinfo's `childPids`: `proc_listchildpids` on macOS, each parent's
`/proc/<pid>/task/*/children` on Linux), then lists exactly those with `ps -p`, each under a deadline. A census of the
user's processes by working directory or `TMPDIR` (`lsof -d cwd`, `ps -E`) asked every one of them, and one caught in an
uninterruptible kernel wait held the census with it: measured 2026-10-25, `lsof -d cwd` slept 77.8 s on a
`cowshed fork`'s first write to its build image. What a signalled test process still runs of its own tree is named on
stderr (`descendantsDiagnostic`) when it deletes its runs. Fixtures that intentionally strip caller directory overrides
declare `cacheDirectory: ".nx/cache"` in their own `nx.json`; this keeps the native task database local too, rather than
leaving a new `~/.nx/<repoKey>` behind. Offline, path-only Cargo fixtures likewise own a temporary `CARGO_HOME`;
production commands still keep the caller's Cargo home.

Fixtures the suite infers in its own process own their Nx state the same way. The package's test preload
(`src/__tests__/isolate-nx-state.ts`) drops the `NX_WORKSPACE_DATA_DIRECTORY`, `NX_PROJECT_GRAPH_CACHE_DIRECTORY` and
`NX_CACHE_DIRECTORY` the suite inherits from its job (CI's setup-devenv action, a cowshed job), so every fixture root
resolves its own `.nx`. Nx's native file index shares one walk among every context of one workspace-data directory: the
walk holds `nx_files.lock` there, and a context that waits on it loads the archive that walk wrote instead of walking
its own root. Resolved through the job's absolute directory, a fixture's context gets the files of whichever root walked
there last. `globIndexedFiles`, `freshIndexedFiles` and `freshIndexedFileData` (`src/workspace-index.ts`) close the same
hole outside the suite's preload: a root other than this process's workspace is walked under Nx's default data directory
inside that root, never under the inherited variable. The compiled-in Markdown check's fixtures
(`tooling/checks/compiled-in-docs.fixtures.ts`) run without the preload; under CI's absolute
`NX_WORKSPACE_DATA_DIRECTORY` their fixture's walk wrote its archive into the repository's shared directory, and Linux
CI found no planted crate (run 42738719423), as a walk that waits on the repository's walk and loads its archive would.
The fixtures plant that variable and require the directory it names to stay empty.

Fixture sockets and loopback listeners live where a Cowshed sandbox admits them, never at a literal `/tmp` path or on
port 0. A fixture's short socket parent alias lives beside the Nx socket directory the job supplies (the parent of
`NX_SOCKET_DIR`, the workspace's short runtime link), else under `COWSHED_RUNTIME_LINK`, else the temp directory. The
alias points into the fixture's own physical `.nx/sockets`, outside every checkout; its `nx` socket leaf is a real
directory. The foreign-workspace guard therefore sees the fixture as its owner, without a new grant or identity rule. A
shell's variable counts only when it belongs to this checkout, as `nx-socket-dir.sh` decides it; one that leads
elsewhere or cannot be looked at is passed over, and a refusal names it. The temp fallback admits a user-owned parent or
the root-owned public sticky directory with mode 1777, not an inaccessible sticky directory. A socket path over 95 UTF-8
bytes is refused with an error naming it. The shell owner retains a failed socket-directory creation's exit status; the
foreign-workspace provider refuses before running a target and preserves its complete diagnostic. `fixtureNxEnv` gives
each fixture its own `NX_SOCKET_DIR`; retirement stops its daemon before unlinking its verified parent alias and
removing the fixture root. A test whose subject is two daemons names a distinct real leaf for each. A listener another
process connects to (the counted Cargo broker, a remote-cache server) binds through `bindListener`: an odd-offset
service port of the workspace's `COWSHED_PORT_BASE`/`COWSHED_PORT_BLOCK_SIZE` block, lowest first, skipping only ports
in use, and port 0 outside a block. A client that must be refused gets `claimRefusingPort`: the even session port of a
service port the test holds, which nothing binds (`specs/cowshed/08_testing.md`), never a port bound and closed, which
the next allocator in the block binds.

On macOS the working-directory census invokes `/usr/sbin/lsof` explicitly, independent of a test or devenv `PATH`. A
census that cannot be read says so in its diagnostic instead of naming no process; it never fails cleanup, since it
decides nothing. Only lsof's exit-1 process-disappearance race retains the partial inventory it produced.

The provider-real-Nx snapshot walk uses asynchronous children so its case timer can run while a producer or capture is
active. Its 60 s case guard covers one provider, daemon lifecycle and all provenance/refusal checks; it does not split
those checks into separately rebuilt fixtures.

Ignored-lockfile validity uses one daemon-successor walk: first refusal at the request boundary, then the successor's
request-free safety-poll invalidation. Both boundaries keep their original observations without a second fixture start.

Daemon-validity readiness waits for an actual successful PING under its existing 30 s guard, probing every 50 ms;
socket-directory events are not readiness because a bind/listen or closed-connection transition need not emit another
one. Expiry reports the expected and current daemon PID, observed process state and descendants, and the daemon log's
last 60 lines before fixture retirement removes them. The record-change and restart oracles remain event-driven.

## Cargo Workspace Layouts

The plugin discovers Cargo workspaces beside Nx project manifests at any depth:

- **Workspace owner:** the project beside a workspace `Cargo.toml` owns one `cargo-fetch`, `cargo-lint`, cross-check,
  mutation and bench target. Its `cargo-lint` and `cargo-test` aggregates reach all workspace crates, including a root
  `[package]`; `cargo-test` is the ordinary suite, and the project's `test` also reaches the serial test groups (below).
- **Crate owner:** the deepest Nx project directory containing a crate owns `cargo-test-<crate>` targets. Its
  `cargo-lint` delegates to the workspace owner's one verdict, and `lint` never depends on the workspace test suite.
  Projects can own multiple crates. A nested independent workspace has its own prerequisites and does not inherit those
  of an outer workspace.
- **Commands:** validation runs from the governing Cargo workspace directory. One `cargo fmt --all --check` and one
  `cargo --frozen clippy --workspace --all-targets --target-dir target/cargo-lint --config 'build.warnings="deny"'`
  cover every member. Clippy of a crate is a check build of its whole closure, so a target directory per crate rebuilt
  every shared dependency once per crate — 49 closures and 11 GiB on one repository — and no per-crate cache hit repaid
  it. Clippy writes its own `target/cargo-lint`, so the test build, the Wasm and N-API builds and every other dev build
  never queue behind a workspace-wide check on Cargo's build-directory lock. The price is that clippy compiles its own
  host units (build scripts, proc-macros) once per directory. `cargo-lint-cross` keeps `target/cargo-lint-cross` for the
  same lock reason: a foreign triple's units are distinct anyway, and its own lock keeps the cross check from queueing
  behind host builds. Warnings are denied by Cargo's `build.warnings`, not `-- -D warnings`: arguments after `--` are
  clippy-driver's `CLIPPY_ARGS`, which enter every member's fingerprint, so a `-- -D warnings` gate would fingerprint
  every member differently from a plain `cargo clippy --workspace --all-targets`. `build.warnings` also fails on
  warnings replayed from Fresh units, so the gate still fails when a warning replays instead of recompiling. Cargo's own
  lock serializes the invocations that share a directory.
- **Retention:** Cargo never deletes a unit generation a later build superseded, so a busy checkout's target directory
  only grows. After each Nx run that executed a Cargo producer (an inferred target that builds, checks or tests into the
  target directory, marked by its `cargoProducer` metadata: native `cargo-test-<package>` leaves, `cargo-lint`,
  `cargo-lint-cross`, mutation, bench, and the napi and wasm builds), the plugin's `postTasksExecution` runs its Cargo
  retention hook, which starts a pass of `@smoothbricks/cargo-retain` for each Cargo workspace that is due for
  maintenance, in a process of its own (below). In an mbx project, whose canonical environment names `MBX_CACHE_DIR`
  beside `MBX_TARGET_VIEWS=1`, the targets are mbx's to collect and the hook does nothing. Automatic passes run at most
  once per 24 hours after a successful completed pass, one that reclaimed in every root; its existing receipt records
  completion time and configuration/workspace/target identity. A not-due hook reports that scheduling decision without
  locks, a fingerprint scan, cleanup or receipt replacement. It does not claim newer outputs were inspected or the graph
  is unchanged. Busy, refused, invalid, foreign or backward-clock receipt evidence never postpones the next attempt. The
  first executed producer after the interval runs a current pass; cache replays, fetch and noop tasks start none. Manual
  preview and apply always run fresh. Due passes reclaim superseded generations under
  `<profile>/build/<package>/<META>/`. They keep the newest generation, by last use, of each unit identity of a
  workspace member (identity is every fingerprint field but its edges, source state and toolchain, which is `rustc` and
  the `--sysroot` flag; integers read exactly, so a newer toolchain supersedes an older one), every unit used in the
  last 24 hours (`-Zmtime-on-use` stamps each use; cowshed exports `CARGO_UNSTABLE_MTIME_ON_USE=true` to every host
  shell and job of a Cargo project, and a repository outside cowshed sets `[unstable] mtime-on-use = true`), and the
  transitive dependency closure of those across every profile, host and cross alike. A root whose hash files show no
  stamp (none newer than its compile by more than 24 hours) reports `recency-unknown: mtime-on-use off`: its last use is
  then only its last compile. A profile that holds a legacy layout beside the current one is read for the current one,
  and its legacy entries are retained as `legacy-layout`. A pass holds every profile's Cargo locks without waiting: one
  held lock skips the pass as `busy`, and a profile it cannot read (unreadable fingerprint, missing `build/` or lock, or
  a legacy layout's records alone) refuses the whole pass, as does a lock it cannot attempt at all, with the reason
  named: under Node, macOS takes its `flock(2)`s in-process (`open(2)` with `O_EXLOCK | O_NONBLOCK`) and starts no
  helper, and other platforms hold them in a perl child, so a sandbox that refuses to exec perl, like a lock file that
  cannot be opened, refuses the pass instead of failing the run. The compiled CLI opens and locks through a small C
  wrapper (`native/flock.c`) that captures `errno` immediately. Each provider's canonical refusal retains the operation,
  exact lock path, actual host errno and OS cause: only contention is `busy`; any other failure refuses the pass. The
  hook only reports outcomes and never fails the run it follows: whatever escapes a pass is logged as a warning, and the
  next workspace is still tried. The pass itself never runs on Nx's thread: Nx awaits `postTasksExecution`, inside its
  daemon when one serves the run, and a pass unlinks synchronously, so one freeing 80 trashed generations on a loaded
  APFS volume held a land gate's daemon, and every client waiting on it, for more than thirty minutes. The hook answers
  only the gate there (not due, the retention lock busy or unattemptable, each reported as above), lets go of the
  retention lock and starts the due pass as the package's Node CLI, `smoo-nx-cargo-retain --apply --automatic`, detached
  (`startRetentionPass`, `launch-node.ts`). Its standard streams are `/dev/null`, and it inherits no descriptor of the
  run's, so neither the run's exit nor a reader of its output waits for it, and the daemon goes on serving. That process
  goes through the gate again, takes every lock itself and records its outcome in the receipt; while it frees its trash
  it holds the retention lock, so the next run's gate reports `busy` and starts no second pass. It moves each reclaimed
  generation into the profile's `.smoo-retention-trash/` under that hold, recording its inode first, and unlinks it
  after letting go. Each proven generation gets a synchronous, non-symlink-following inode census and one native
  recursive removal, not an awaited lstat/unlink for every artifact. The census counts internal hardlinks once; the pass
  ledger drops an inode only when its last link is removed, so bytes freed and bytes still linked outside the removed
  generations remain distinct. The manifest's root identity is rechecked immediately before removal. A failed removal is
  an I/O failure, not a successful reclaim or a new completed maintenance receipt: the receipt says `failed` with the
  reason, as it does for anything else that fails an applied pass past its gate. It writes its last report to
  `<target>/.smoo-cargo-retention.json`. Cargo's root-relative fingerprint paths distinguish cross profiles from nested
  target roots under the lock; mixed, foreign or unprovable cross-profile roots refuse the pass rather than silently
  dropping their dependency edges. That scan finds a nested target root (`target/cargo-lint`, `target/cargo-lint-cross`)
  by locking and reading its depth-two profile like the target's own, so a pass held or refused there reaches no nested
  root. Each nested root then gets the same pass over its own profiles, host and cross, under only their Cargo locks and
  the target's one retention lock, one root after another: units never depend across roots, so a nested root that is
  held (a lint running into it) or refused is skipped and reported in the receipt's `nestedRoots` without holding up the
  others, and the receipt schedules the next automatic pass only when every root reclaimed. Only generations are
  reclaimed, never a root or a profile, and a nested root holding no unit of a workspace member is retained whole as
  `foreign-root`. A pre-created target need not carry Cargo's optional backup tag; a present but invalid tag still
  refuses the pass. Every pass still reads the current fingerprint graph. The locked scan reuses directory-entry types
  and reads its small metadata files synchronously, avoiding duplicate stats and one asynchronous dispatch per tiny
  file; it does not walk retained artifact contents or reuse an earlier graph that could miss in-place recompiles. That
  package's `smoo-nx-cargo-retain [cargo-workspace-dir]` previews the same selection, nested roots included, without
  changing anything. It is a tool run by hand, not an Nx target: its verdict is about this machine's disk, not the
  commit, and no input could key it. Each profile's `incremental/<crate>-<id>/` directories go in the same pass: rustc
  keeps one per build variant and never removes the one a feature, profile or flag change superseded. One is kept while
  its newest finished session started inside the compile window (`invoked.timestamp` to the hash file's last write) of a
  kept unit of the same crate, while it started within the recent-use window, or while the directory holds an unfinished
  or unreadable session. The split-debuginfo objects rustc keeps inside current generations (rust-lang/rust#161824) are
  not reclaimed, so a target directory is not bounded by them. Empty fingerprint hashes are kept as unfinished
  compilations. The preservation proof covers Cargo's current unit and dependency records, not every debug reference in
  copied binaries or other checkouts. In particular, a binary copied up before a failed link can outlive the generation
  its debug map names; this pass does not establish that machine-wide debug closure.
- **Scheduling:** inference never throttles Nx. It sets no `parallelism: false` or `parallel: false`, no cap, and no
  edge whose only purpose is keeping two cargo writers off one `target/`: Cargo owns that lock, and a second process
  waits inside cargo. An edge states a real consumer — fetch before frozen cargo, the test build before the runners,
  `napi-debug` before the tests that load its addon. A producer and its consumer inside one task are one `&&` command
  (`mkdir` then the test build, `cargo build` then `wasm-bindgen`); independent commands (`cargo fmt` and clippy,
  per-manifest `cargo fetch`, Biome and ESLint) stay in a `commands` list that Nx runs side by side.
- **Overrides:** normal Nx merging applies. Explicit `nx.targets` fields replace inferred fields, while omitted fields
  retain their inferred base. Use `"dependsOn": ["...", "extra"]` to preserve inferred prerequisites when adding an
  edge; replacing the array makes its author responsible for fetching before frozen Cargo commands and producing the
  test build before any runner consumes it. This repository also declares the test build explicitly in both APFS
  runners' owning project targets, so a cold checkout reaches it before their sweep runs its executable.

Member and exclude patterns may use `*` and `?` in any path segment (for example, `packages/*/crates/*`). Unsupported
patterns and member patterns that match no directory fail graph construction instead of silently omitting crates.

### Cargo profiles

The default configuration of every cargo target compiles cargo's `dev` profile: every local build and test, CI
validation and `nx build` share one `target/` and one set of units, so cargo recompiles only what changed. The clippy
gate and the cross check keep their own `target/cargo-lint` and `target/cargo-lint-cross` (see Cargo Workspace Layouts).
The `production` configuration adds `--release` to the targets that build shipped artifacts (`cargo-napi`,
`napi-<arch>-<os>`, `cargo-wasm`) and is selected for shipping: the generated publish workflow's build and platform-leg
steps, the `smoo release` commands it runs, and the build and deploy runs of a production `smoo github-ci nx-deploy`.
The land gate also builds the host production CLI and addon before its shipping-byte guard; ordinary build and test
graphs never reach that seam. Test targets have no `production` configuration, so a release build never compiles release
test binaries. A package-local target that builds a shipped artifact follows the same rule: its default options compile
`dev` and its `production` configuration compiles a shipping profile. A shipping profile other than `release` is only
for an artifact family no other build compiles, such as a size-optimised wasm32 lane; a profile that compiles the same
crates for the same target as `dev` or `release` compiles every dependency a second time.

Native profiles have disjoint output trees: development CLIs live under `.cache/bin/<platform>/` and development
platform addons under `.cache/native-dev/<platform>/`; production retains the shipping `dist/bin/` and `dist/native/`
layout. Declarations interpolate the same options the commands use, so their outputs and restored input receipts move
together. The host-resolved `cli-native` and `napi-native` aggregates delegate to the existing platform producers and
declare no outputs of their own. Their `production` configuration forwards that same selection to the host producer. A
test that executes the CLI or loads the ordinary platform addon names those producers; tests using the explicit test
addon still name `napi-debug`. The root `gate` target depends on `cowshed:cli-native` and `cowshed:napi-native` in their
`production` configuration (a `dependsOn` entry's `configuration`, a hunk of the carried Nx patch), so the land gate's
one Nx graph builds them beside its other tasks and replays them when their inputs did not move. The land host then runs
the dependency-free `cowshed:release-check`, cached on a runtime digest of the shipping bytes it inspects, never on a
development output.

After the fast-forward, main's output restoration explicitly requests `build`, `cli-native`, and `napi-native`. The
normal build remains JS/dependency-only; this post-land seam restores the source-selected host CLI/addon and their input
receipts for linked consumers. Each concrete producer remains cacheable and recompiles only changed inputs.

Artifact loaders select the profile from package source authority, never from which artifact happens to exist. A
checkout contains a tracked source entry that the package never publishes and loads the development artifact, even when
its JavaScript runs from `dist/ts`. A published package or sealed snapshot omits that authority entry and loads the
shipping `dist/` artifact. A missing selected development artifact fails loudly with its cached Nx producer remedy; it
never falls back to an older shipping artifact. Developer-link input-receipt checks run once at shell entry and cover
the selected development outputs, not once per CLI execution. Snapshots without that authority entry request the
producer's `production` configuration so their artifact bytes and public paths agree.

Rust LMAO's opt-in source-revision contract is defined in
[01f](../../specs/lmao/01f_arrow_table_structure.md#smoo/lmao!n/arrow-table-module-id.not-git). Its native and Wasm
targets declare `{ "env": "LMAO_GIT_REVISION" }` as an input. Default dev/test runs leave it unset; publishing jobs set
it to the dispatch commit, so those builds include the explicit revision in their key without making dev runs
commit-keyed. The `production` configuration selects the shipping profile; it does not discover a Git revision. The root
workspace's cached test build hashes that variable too, because it compiles the LMAO test binaries.

### Cargo cache boundaries

Every inferred cargo target that runs work is cached, `cargo-fetch` included. Its download lands in `CARGO_HOME`,
outside Nx outputs, so its key names the registry's state instead: the manifests, the lock and the Cargo configuration
it reads, and a runtime input that is `fetched` when an offline `cargo fetch --locked` of each manifest succeeds. The
input reads `CARGO_HOME` of the environment, and `XDG_CACHE_HOME` or `HOME` for where the stamp lies. Where the managed
shell's fetch stamp for the workspace is current (below), the input answers `fetched` from the stamp and starts no
Cargo, because an offline fetch takes Cargo's package-cache lock and every checkout's hash would queue on it; a crate
deleted from an unchanged `CARGO_HOME` is then found by the offline build that needs it, which names it, and not by the
hash. A registry missing a locked crate gives a value of its own run, which no cached run matches, so the fetch runs; a
complete one makes an unchanged lock a cache hit. Native tests compile selected packages in their separately bounded
fixture only when their test result misses Nx. Cargo and mbx reuse unchanged units. Nx never restores or collects shared
Cargo build directories; lint and test **results**, and dedicated Wasm/N-API **outputs**, remain cacheable. `mutation`
and `bench` key on the workspace's crates and toolchain like `cargo-lint`, `mutation` also on `.cargo/mutants.toml` and
`cargo mutants --version` with `mutants.out` as its output: an unchanged tree measures nothing new. A cross-triple test
runner keys on its archive's own bytes, the binaries it runs, since the machine that runs it did not build them.

Validation inputs include the crate's files, every file its sources compile in through a literal `include_str!` or
`include_bytes!` path outside the crate's directory (a shipped skill or a shared corpus beside the crates), the crates
Cargo builds for its tests, governing manifests and configuration, the declared toolchain identity, and the toolchain's
own reported versions. The identity has two halves. The pin is `devenv.lock`, hashed as an ordinary file input at both
`{workspaceRoot}/devenv.lock` and `{workspaceRoot}/tooling/direnv/devenv.lock` — devenv resolves it into the rustc,
cargo, linker, C toolchain and SDK every cargo command inherits, so bumping it invalidates every cached cargo target.
The lock names inputs, not what the shell builds from them: a patch to the linker moves no byte of the lock and no line
of `rustc -vV`, yet it changes what links every unit. The other half is a runtime input, `smoo-nx-cargo-toolchain`, that
names the Nix store object of each program the shell declares for Cargo to compile and link with: the linker of each
target (`CARGO_TARGET_<TRIPLE>_LINKER`, which Cargo hashes into every unit) and the programs cc-rs runs for build
scripts (`CC`, `CXX`, `AR` and `RANLIB`: generic, per target and in their `HOST_` and `TARGET_` forms, each declared
`rerun-if-env-changed`). The wrapper devenv builds for a Linux linker names its clang and its lld, so one entry covers
all three. The object moves when the toolchain moves, once, and nothing else in the shell moves it. The shell's Nix
sources are not hashed instead: the managed module alone changed 43 times in the 30 days to 2026-10-26, and each edit
would have rekeyed every cargo verdict; evaluated at those commits on Linux x86_64, the observed store objects did not
change. rustc and cargo are not in the list on purpose. Cargo keys units on the output of rustc's version command, which
is hashed beside this input, never on rustc's path. The shells of one host may carry different rust-std sets, so that
path would split one target's key between them. Only a path in the Nix store counts; a path elsewhere is ignored. A
linker named only by Cargo configuration is outside this environment probe: a target that runs one must name the script
itself as an input. Workspace test runners additionally hash the manifest of every package the workspace build compiles
inside the Nx workspace (a member's, and a path package's that reaches the build only as some crate's dev-dependency),
because those affect unified features, and the nextest executable/configuration. While the build compiles a path package
outside the Nx workspace, every runner also names externalRustCrates, which then must be declared: a runner's key does
not follow the test build's outputs.

Nothing machine-local takes part. The ambient cargo environment as a whole and the global `$CARGO_HOME/config.toml` are
deliberately not hashed: their values carry per-checkout state directories (`CARGO_INSTALL_ROOT` moves under the active
profile) and the home directory's configuration, which would make every cache entry private to the machine that wrote it
and make one target hash differently inside a devenv profile than outside it — enough to make a pre-push cross-compile
probe unsatisfiable. The one thing read from the environment is the Nix store objects of the shell's declared programs,
above: an object agrees on every machine of a platform, and a path outside the store is ignored. Keep explicit inputs
for arbitrary build-script reads or custom environment variables that Cargo metadata cannot name.

Cargo itself keys a build script's run on every variable the script names with `rerun-if-env-changed` (cc-rs names
`CC_<target>` and its kin), so an ambient value Nx does not hash still reruns the script and rebuilds everything that
depends on it. The `@smoothbricks/nx-plugin/cargo-build-script-env` export reads those records:
`buildScriptEnvironmentDrift(profile, sees)` returns each variable whose recorded value differs from what Cargo would
see now, with both values and the packages whose scripts read it; `cargoSees(files, environment)` is that view over the
configuration chain `cargoConfigFiles(directory, cargoHome)` lists (the deepest `[env]` entry decides: forced, else the
environment's value, else the entry's), and `runBuildScriptEnvironmentDrift([checkout])` prints the drift of
`<checkout>/target/debug`. Variables Cargo sets for the processes it runs (`CARGO_*`, `OUT_DIR` and the other documented
build-script names) are not compared: a run that recorded one was started by a `cargo` a Cargo-run process spawned.
`tooling/land-host.sh` calls it through `tooling/land-cargo-env.ts` before each gate (cowshed
`specs/cowshed/16_build_volumes.md`, "One Cargo environment on every path").

A target whose inputs a repository DECLARES replaces the inferred list, toolchain identity included. Name
`cargoToolchain` in that declaration, or in the named input it uses: inference defines it, in every project that has
inferred or declared cargo targets, as the whole identity. A restated lock is not enough, because the identity also
holds the runtime input no fileset can state, and `smoo monorepo check` refuses a cached cargo target that does not
reach the name. The replaced list also held the target's `externalDependencies` entries described below; restate them
(`[]` for a target that runs only cargo, and the lock-scope node of its crates), or every lockfile change re-keys the
target.

Every cached cargo target names the npm packages its command runs as `externalDependencies`: none for cargo itself, and
`@smoothbricks/nx-plugin` for a target that runs its executor or reads its installed files (the nextest tool config, the
test-binaries helper). Without that input Nx keys a task whose executor is not an `@nx/` one on every package in the
lockfile, so a lockfile-only commit re-ran every cargo verdict. Inside this repository the plugin is a workspace
project, which Nx refuses as an external dependency, so the list is empty here. The plugin tells the two apart by the
workspace's own `node_modules/@smoothbricks/nx-plugin`: one that resolves inside the workspace and outside every
`node_modules` is a workspace project, whatever path the running process loaded the plugin's code through (a daemon of
this repository once loaded it through one, and the land gate refused the graph). A second entry names the Cargo
lock-scope node of the crates the target builds (`cargoClosure` carries it; a target that names neither gets the node of
the directory it runs in). An entry naming only `cargo-lock:` nodes does not count as naming npm packages.

No input declaration removes a task's own target from its key. Nx 24.0.3 adds a `ProjectConfiguration` node to every
task for its own project and for each project its `^` inputs reach (`hash_planner.rs` `gather_self_inputs`). The
project-configuration hunk of `nx@24.0.3.patch` (`patches/README.md`) hashes that node for the task's own project from
the project's root, tags and the named inputs its `inputs` reach (a name, `^name` or `{ input }` entry, and the names
those named inputs name in turn, in `nx.json` and in any project) and the task's own target: its executor, outputs,
options, configurations and parallelism (not `inputs`, `dependsOn`, `cache` or `//`). For a project the task's `^`
inputs reach, the node hashes that project's root, tags and the same named inputs. A named input no input of the task
reaches moves none of its keys, so a project's inferred `cargoClosure` re-keys the tasks that name it and no other. An
edit to one target's command re-keys that target's tasks. Its sibling targets, each inferred `cargo-test-*` runner among
them, keep their keys unless they read the edited file.

That keying is sound only while no executor reads another target's configuration at run time. An executor that does must
have that target named in the project-configuration hunk, which then hashes it beside the reading task's own target, for
that executor's tasks only and never for a whole project. The hunk names no target today, because no executor below
reads one. Every new executor, this plugin's or one a consumer adopts, gets a row here before it runs.

| Executor                                   | Reads at run time                                                    | Verdict  | Evidence                                                                                             |
| ------------------------------------------ | -------------------------------------------------------------------- | -------- | ---------------------------------------------------------------------------------------------------- |
| `@smoothbricks/nx-plugin:bounded-exec`     | its options, the workspace root, its own task's id and hash          | own only | `src/executors/bounded-exec/executor.ts:266-271`, `:337`                                             |
| `@smoothbricks/nx-plugin:all-verdicts`     | its options and the workspace root                                   | own only | `src/executors/all-verdicts/executor.ts:157-166`                                                     |
| `@smoothbricks/nx-plugin:typescript-emit`  | its options and the tsconfig they name                               | own only | `src/executors/typescript-emit/executor.ts:66-68`                                                    |
| `@smoothbricks/nx-plugin:scriptc-native`   | its options and the workspace root                                   | own only | `src/executors/scriptc-native/executor.ts:99`                                                        |
| `@smoothbricks/nx-plugin:cargo-zigbuild`   | its options and the workspace root                                   | own only | `src/executors/cargo-zigbuild/executor.ts:226-227`                                                   |
| `@smoothbricks/nx-plugin:shard-timings`    | its options, its project's name and the workspace root               | own only | `src/executors/shard-timings/executor.ts:19-23`                                                      |
| `@smoothbricks/nx-plugin:wrangler-deploy`  | its project's root; its hasher reads its own target's `stage` option | own only | `src/executors/wrangler-deploy/executor.ts:25-39`, `src/executors/wrangler-deploy/hasher.ts:102-103` |
| `nx:run-commands`                          | its options and its own target's `ultracache` and `continuous`       | own only | `nx/dist/src/executors/run-commands/run-commands.impl.js:78`                                         |
| `nx:run-script`                            | its options and its project's root                                   | own only | `nx/dist/src/executors/run-script/run-script.impl.js:14`                                             |
| `nx:noop`                                  | nothing                                                              | none     | `nx/dist/src/executors/noop/noop.impl.js`                                                            |
| `@nx/js:verdaccio`                         | its options and the workspace root                                   | own only | `@nx/js/dist/src/executors/verdaccio/verdaccio.impl.js:30`, `:55`                                    |
| A consumer's local plugins (`createNodes`) | nothing at run time: they shape targets while the graph is built     | n/a      | a derived target's options are part of its own configuration, so its own key carries them            |

A test or script that reads its own package's targets (`package.json` `nx.targets`) keys that `package.json` as a file
input; a check that reads the whole graph keys `{workspaceRoot}/**/*` or a runtime key of the graph it reads.

Workspace policy defaults non-production tasks to `["{projectRoot}/**/*", "!{projectRoot}/**/*.md"]`, without a forced
CI workflow input. It migrates the old CI-only `sharedGlobals` reference out of `default` and never re-injects that
definition. Custom non-CI named globals and explicit workflow-target inputs remain repository-owned and unchanged;
workflow checks can still name their own CI inputs.

Policy keeps Rust crate sources out of `production`: `smoo monorepo validate` refuses a positive entry beneath
`{projectRoot}/crates`, ending in `.rs` or naming a `Cargo.toml`, and `smoo monorepo update` removes it. TypeScript
targets see Rust only as the producer target's outputs, through `dependsOn` and `dependentTasksOutputFiles`; a target
that reads crate source as text names it in its own inputs; cargo targets are keyed by `cargoClosure`. Update removes
the entry rather than keeping it, as it rewrites a broad `production` to the default: whatever reads crate source
declares it on its own target.

Policy excludes incidental Markdown through `!{projectRoot}/**/*.md` in `default` and `production`. A task that consumes
Markdown declares it through an input set without a matching negative: Nx exclusions win over positive paths in the same
fileset, so a later explicit path cannot re-include it. Inferred Cargo package filesets remain broad for arbitrary
compiled data, headers, schemas and build-script reads; incidental Markdown beneath a crate can therefore still
invalidate those tasks conservatively. Nx 24.0.3 hashes a cached target that declares no `inputs` over every file under
its project root and ignores the `default` named input, so `smoo monorepo check` refuses such a target: declare its
inputs, or give its target name a `targetDefaults` entry with `"inputs": ["default", "^default"]`.

TypeScript toolchain inputs exclude Markdown beneath workspace-root `patches/`, but retain every other patch byte and
pin, including extensionless `PIN` and `VERSION` files. Native content-hash regressions distinguish those inputs from
README and unrelated-source edits. A task that consumes Markdown declares it through an input set without a matching
negative: Nx exclusions win over positive paths in the same fileset, so a later explicit path cannot re-include it.
Inference adds that fileset only to the targets it infers. A declared cached target that runs an installed patched
package (a bun or node command, the patched compiler binary, a bundled or site build over a patched dependency) names
the same fileset in its own inputs: patches are applied to `node_modules` at install, which no fileset reaches, and the
lockfile records the patch path, not its bytes, so without the fileset a patch edit replays the previous verdict or
output from cache. Inferred Cargo package filesets remain broad for arbitrary compiled data, headers, schemas and
build-script reads; incidental Markdown beneath a crate can therefore still invalidate those tasks conservatively.

Cargo keeps the caller's `CARGO_HOME`. Moving configuration into an isolated home can change relative paths or lose
source replacement, credentials, and toolchain settings; forwarding it with `--config` changes precedence. Registry
access may consequently wait on Cargo's package-cache lock, which Cargo arbitrates itself; Nx adds no ordering for it.

Graph inference persists locked, offline Cargo resolution in Nx's workspace-data directory. Its content key includes the
canonical workspace and manifest paths, the complete indexed manifest set, the indexed set of Rust sources Cargo makes
targets of by layout (`src/main.rs`, `src/lib.rs`, `build.rs`, `src/bin`, `examples`, `tests` and `benches`), by name,
local path-dependency and governing manifests, lockfiles, Cargo configuration (including ancestor and `CARGO_HOME`
configuration), toolchain pins, the resolved Cargo executable, and explicit rustup toolchain selection. The rustup home
is keyed as the home in effect: `RUSTUP_HOME` unset, empty or naming `~/.rustup` is one selection, so a host job and a
sandbox lent the same home share the entry; any other selected home is a distinct input, existing or not. Adding or
removing a discovered target resolves again, since `cargo metadata` lists it; changing only the contents of Rust
sources, other files, or file timestamps reuses the resolved closure without starting Cargo. The configuration identity
here is a local resolution-cache key, not a machine-specific task input.

Concurrent graph computations share one in-flight resolution per workspace. A native Nx file lock serializes workers;
after acquiring it, a worker checks the persisted result again before starting Cargo. A caller with changed inputs waits
for the current flight and resolves the new content rather than accepting the old closure. Successful cache writes use
atomic rename; failed resolutions are never cached. A corrupt cache is reported and resolved again. Inputs that change
during resolution are retried at most three times, then refused with the cause intact. A WASM-only Nx host cannot
provide the native lock and receives a typed refusal rather than an unserialized fallback.

A cache-publication refusal retains the original filesystem cause, logical directory/lock/temporary paths, and parent
device/inode observations immediately before lock construction, at the temporary open, and after failure (or the exact
stat error). This distinguishes a missing namespace from a rebound one without recreating directories, retrying
publication or changing warm-cache behavior.

A persisted warm cache is checked before waiting for the cold-fill lock. Each Cargo resolution child and the
asynchronous wait for a foreign resolution lock have a 300-second bound. A refusal names the child or lock, the
workspace and elapsed bound; a timed-out child and its owned process group are killed. These bounds do not change the
native synchronous lock acquisition or Cargo's own package-cache arbitration.

A plugin worker's normal exit, host disconnect, or handled termination kills Cargo children it still owns; on POSIX it
kills the whole process group, including wrapper descendants. Standalone callers also forward unhandled termination
signals to their owned groups. An uncatchable `SIGKILL` cannot run an exit hook; the kernel still releases its file
lock.

The `@smoothbricks/nx-plugin:cargo-resolve` diagnostics channel reports `{ phase: "join", manifest }` when a caller
joins an existing flight. With no subscribers, inference neither allocates nor publishes an event. The cache regressions
use this readiness signal and Cargo control-channel events to prove concurrency and child teardown without sleep-based
timing assumptions; their outer hang guards report still-open test spans and process/gate state. The counted Cargo
fixture delegates to the command selected before its shim was installed, with that original search path, so nothing it
starts rediscovers the counted shim and recursively enters the broker. The real-producer regression covers both counted
metadata and forwarded workspace discovery, with one metadata child.

Keep workspace-owned runtime state outside Nx's source index. The root `.nxignore` ignores every dot path with `.*` and
re-includes each tracked dot input by its dot-named prefix, such as `!/.github` or `!/packages/lmao/.cargo`: a dot-named
directory must be re-included to reach its tracked children. Nx's watcher reads only the root `.gitignore` and
`.nxignore`, not nested ignore files or Git's `.git/info/exclude`. `tooling:lint-dot-inputs` is an additive lint
dependency, keyed on the tracked file inventory as well as ignore-file contents. It fails when a tracked dot path lacks
its `!/` line or Nx's ignore checker excludes it, so a newly tracked dot input cannot silently disappear into `.*`.
`nx-dot-input-policy.test.ts` guards native index and file-hash parity for existing tracked inputs, unchanged project
graphs across the policy cutover, and actual daemon graph-pass silence for `.icm*` stores and hidden Bun staging. The
`.nxignore` file itself intentionally has new bytes. A tracked dot edit still reaches the daemon's watcher and graph
recomputation. Watching daemon logs, plugin sockets or job records instead turns each graph computation into another
file event and another graph computation.

### Runtime inputs

Every runtime input, inferred or declared, starts with `sh node_modules/@smoothbricks/nx-plugin/runtime-input.sh`.
Command-specific environment assignments follow the wrapper as `env NAME=value command ...`, so setup failures and
command failures use the same fail-closed path. For example:

```json
{ "runtime": "sh node_modules/@smoothbricks/nx-plugin/runtime-input.sh bun --version" }
```

Nx 24.0.3 hashes a runtime input's stdout and stderr and ignores its exit status, so a failed input becomes a valid key:
its error text, one string for every history, toolchain or file it could not read, and a result cached under it is
replayed for all of them. The script keys on the command's stdout alone and turns a nonzero exit into an Nx error: it
ends stdout with the byte 0xFF, and Nx refuses output that is not UTF-8
(`invalid utf-8 sequence of 1 bytes from index N`, exit 1). That native message names neither the task nor the input;
the carried Nx patch's hasher rethrows it as `Could not hash <tasks>: invalid utf-8 sequence …` and lists each runtime
input of those tasks with the tasks that hash it (`patches/README.md`, "A hash failure names its tasks and runtime
inputs"). It names the candidates, not the one that failed. Nx drops a runtime input's stderr, so a failure that only
wrote to stderr would be invisible. The wrapper retains each failure under the checkout's
`.runtime-input-failures/failure.XXXXXXXXXX/`, outside Nx's state and the temporary directory. These private records
survive `nx reset`, task-cache cleanup and temporary-directory retirement; they remain until the operator removes them.
The reliable diagnostic after a daemon or headless gate's decoder error is:

```sh
cat .runtime-input-failures/*/report
```

`smoo github-ci nx-smart`, `nx-run-many` and `nx-deploy` print every report retained during a failed Nx run
(`runtimeInputFailureReports(root, sinceMs)`, `@smoothbricks/nx-plugin/runtime-input-policy`), so a CI log names the
command and its cause beside Nx's error, which names only the candidates.

Each readable `report` names the command, its indexed arguments, working directory, exit status and original stderr.
`argv` retains the exact NUL-delimited argument vector (including empty arguments), `stderr` retains the original bytes
(including trailing newlines), and `exit-status` retains the decimal status. The wrapper also attempts a stderr summary
naming the command and report path, and displays the report on `/dev/tty` when it can open a controlling terminal. Nx's
daemon has none (`ENXIO`) and cowshed's sandbox denies it (`EPERM`); having no terminal is no failure of the input, so
the shell's refusal of the open joins the stderr summary and the record gains nothing. Neither display is guaranteed
through Nx's daemon or a headless harness: rely on the retained report, not on Nx forwarding stderr. A write that fails
on a terminal that did open is retained in the record's `terminal-error`. Records can contain arguments or stderr with
credentials; keep them private and inspect before sharing. Evidence-storage errors name the problem and the surviving
stderr capture on stderr; they never remove the refusal byte or replace the command's status.

Successful commands still emit only their original stdout bytes, discard stderr and retain no failure record: no
evidence path, timestamp or diagnostic enters a successful key. `runtime-input.test.ts` compares that byte stream and
its hash with the previous success path, and plants a failure through real Nx (daemon and daemonless) to prove both
refusal and retained evidence.

A runtime input runs only programs the workspace declares: devenv's Nix profile, the checkout's `node_modules/.bin` and
its own scripts. Nx hashes on a developer's Mac, on a NixOS CI runner and inside cowshed's sandbox, and only those are
the same in all three. A program the host's operating system ships is not: `shasum` is a Perl script that macOS ships in
`/usr/bin`, not coreutils, and no devenv profile provides it, so an input that named it hashed on every Mac and exited
127 on a NixOS runner. Hash a file with Bun, as the plugin's own file inputs do (`Bun.CryptoHasher`); devenv's coreutils
provide `sha256sum` where a pipeline needs one. The only host paths admitted are `/bin/sh` and `/usr/bin/env`, which
NixOS keeps too. `@smoothbricks/nx-plugin/runtime-input-policy` exports `hostPrograms(command, { path, root, home })`:
each program the command runs (through the wrapper, `env`, `exec`, `command`, `sh -c` and command substitutions; a
script file it runs is that script's own concern) that PATH finds outside `/nix`, the checkout and the home, that
nothing on PATH provides, or that only a link in the checkout's `node_modules/.bin` to a build output of one of its own
packages provides. Bun links a workspace package's bin only when its target exists at install time, and a fresh checkout
installs before it builds, so such a name is absent on a fresh runner and present in every checkout that built first;
run the file instead (`node node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-cargo-hash.js`, as the plugin's own
Cargo input does). A consumer's installed package ships its build, so its bins are not refused. Each refusal is a tagged
`HostProgram`, and `hostProgramReason` says it. `runtime-input.test.ts` judges this repository's declared inputs on
`tooling/direnv/repo-path --print`, the PATH entries the devenv shell and CI give Nx (which hands a runtime input its
own environment): the devenv profile and the checkout's directories, with no `/usr/bin` or `/bin`, so a program only the
host provides fails on macOS as it does on the NixOS runner. A consumer judges its own declarations with the same
export.

An input that runs inside a cowshed workspace's sandboxed daemon gets the client's environment, a host shell's `HOME`
included, but not the client's filesystem view (cowshed `04_sandbox.md`). An input that reads the operator's home fails
there, so a runtime input reads only the checkout and its declared environment. A `git` command in one sets
`GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1`: the key is a function of the repository, not of the operator's git
configuration. Git reads the global ignore file (`~/.config/git/ignore`) even then, so `smoo-nx-cargo-hash`, whose git
queries decide which package sources the key covers, also passes `-c core.excludesFile=/dev/null`.

### Cargo source runtime inputs

For inferred Cargo targets in a repository-root Cargo workspace, declare the external-source input once:

```json
{
  "namedInputs": {
    "externalRustCrates": [{ "runtime": "sh node_modules/@smoothbricks/nx-plugin/runtime-input.sh smoo-nx-cargo-hash" }]
  }
}
```

For a package-root Cargo workspace, pass its manifest relative to the Nx root:
`smoo-nx-cargo-hash packages/example/Cargo.toml`. A shared input covering several Cargo workspaces includes one runtime
entry per manifest.

By default, the command uses the content-keyed `cargo metadata --locked --offline` resolution and hashes external path
packages, including transitive dependencies, Rust sources, target source files, governing Cargo manifests, and Cargo
configuration. It also covers path packages under `node_modules`, which Nx's normal file map ignores. Packages inside
both the Nx and Cargo workspaces are left to the plugin's inferred file inputs. Adding or moving a dependency does not
require maintaining a second list of source roots. The command refuses missing dependencies or an unavailable locked
dependency cache instead of emitting a partial digest.

Each Cargo child and each acquisition of the cross-process resolve lock has a five-minute `CARGO_RESOLVE_BOUND_MS`
deadline. A warm content-keyed cache read takes no lock and spawns no child. A cold flight acquires the pinned Nx
binding's blocking kernel lock in one owned child; its parent kills and reaps that child if acquisition exceeds the
deadline. The named `CargoResolveLockError` reports the lock path, elapsed wait, bound and waiter pid (the holder pid is
unknown). A successful flight holds the lease until closing the child's stdin releases the lock and the child is reaped.
A timed-out Cargo command is killed, and resolution refuses instead of hanging graph construction or returning a stale
closure.

Resolution expands shared ancestors once and reads current file bytes directly, without per-file asynchronous dispatch
or canonical-path probes for missing files. Standalone calls retain a fresh native manifest census; graph callers use
the graph's existing index. Canonical paths and contents still key metadata, including ignored and external packages;
source bytes are read on every hash call, not kept in a runtime-result cache.

### Cargo closure input

Custom Cargo targets that replace inferred inputs need the source closure of the crates they build. The plugin infers it
as the `cargoClosure` named input of every `package.json` project with a member of a Cargo workspace under its root,
where that Cargo workspace's root is itself a project (the root `package.json`, for a repository-root workspace). Name
it in each custom Cargo target's `inputs`, alongside `cargoToolchain`, the target's own scripts and non-Rust inputs:

```json
{
  "nx": {
    "targets": {
      "build": {
        "inputs": ["{projectRoot}/scripts/build.sh", "cargoToolchain", "cargoClosure"]
      }
    }
  }
}
```

Cargo decides the closure. Graph inference checks the content-keyed locked offline resolution of the local packages
under the project's root and every mutable local package Cargo builds for them: their normal, build and dev
dependencies, and below them only normal and build dependencies, since Cargo builds a dependency for its library and
build script alone and never for its own tests. An edit to a workspace member outside that closure, a dependency's test
helper included, leaves the task key alone. The members Nx's file index holds become filesets: each package's `.rs`
files, `Cargo.toml` files and `.cargo/config[.toml]` below its directory (skipping `target/` and the other directories
the hash command skips), target sources outside it, its governing workspace manifest, the `Cargo.toml` and
`.cargo/config[.toml]` of every directory from the package up to the Nx root, and the lock-scope node for the Cargo.lock
entries the closure reaches (see below). Nx hashes those from the file hashes and node hashes it already keeps, so
hashing these inputs starts no process. A graph with unchanged resolution inputs starts no Cargo process either.

Fileset reduction works from the set of package directories: a path is covered exactly when it or one of its ancestors
is a member. Nested packages therefore need no extra subtree pattern, and shared ancestors are visited once. Sibling
names accumulate into the same brace pattern without copying each growing prefix. The ordered filesets are unchanged; no
new cache or retained index is introduced. For `P` packages and `F` distinct source paths of bounded depth, with `L`
loose files, reduction costs `O(P log P + F + L log L)` rather than enumerating package pairs and rebuilding sibling
prefixes.

`bun packages/nx-plugin/benchmarks/cargo-closure-input.bench.ts` measures the real async inference entry with cached
Cargo resolution/source scans at 1–4,096 packages, including a one-package overhead row. Its expansion oracle checks
complete ordered input equality before timing; filesystem scanning and Cargo resolution are not part of this
measurement. `bun packages/nx-plugin/benchmarks/compact-candidates.bench.ts` measures the converging dependency-graph
traversal, without invoking an executor or gate.

Literal `include_str!` and `include_bytes!` files also belong to the closure, including data inside a crate and tracked
files outside its directory (such as a shipped Markdown skill). One Rust lexer excludes comments and example strings;
computed paths and arbitrary build-script reads still need explicit inputs. A compiled-in file is named only when Nx's
file index holds both it and the source including it: an ignored one is a build output, whose bytes no fileset can hash
and which reaches consumers through its producer's dependency outputs. Naming it would only key the project graph on the
names the last producer run left on disk, so a run regenerating content-named files would move every key it was hashed
under. The scan reads a package's Rust sources and nested packages from that same index, and reads a source's text only
when Nx's content hash of it is one no earlier scan saw: an unchanged tree's recomputation reads no Rust source and
lists no directory. External path-package digests include the same literal data bytes. Inferred `napi-*` and
repository-root `cargo-wasm` builds use this resolved closure rather than every Rust file in the workspace, while
retaining their toolchain pins, wrapper scripts, N-API configuration and CLI version.

Runtime file identities are rooted in Cargo package name/version and the declared input role, not in the consuming
checkout's absolute path or depth. Source paths are package-relative; compiled-in data keeps its declaring source and
literal path as its identity. Identical main/shed inputs therefore share a key, while changed bytes, module names and
symlink targets still move it. File identities retain their globally sorted `cargo-path-inputs-v2` transcript, including
the original insertion order for equal identities. The Cargo resolution memo schema retains package names/versions;
refreshing that memo does not reset the Nx task database.

Runtime include discovery is a bounded fuse, not a source-byte cache. Ordinary scheduled Rust sources are read once:
their buffer supplies both the existing literal scanner and SHA-256. `file` identities precede the same package's
`include` identities; packages sharing an identity are processed together. An earlier package's include can consume a
later package's source, but only its discovered references survive until that later identity's boundary. Retention is
one live file buffer plus the current UTF-8 decode/tokens and path metadata, including across package boundaries.
Literal spellings are copied into path-sized storage with the same UTF-8 encoding, without Unicode normalization, so
substring views cannot pin decoded source files.

Discovery still scans ignored sources, just as the graph scanner does. Discovery-only sources that are later included
(for example through an unignored symlink that resolves to an ignored `.rs`) are read twice: serving those from one read
would require retaining bytes across their discovery and sorted hash positions. This exception preserves the old digest
rather than introducing a workspace-sized cache. No source bytes or runtime discovery memo survive an invocation.
Read-count, timing, corpus-equivalence and retention evidence is recorded in
`benchmarks/cargo-source-read.results.json`; `benchmarks/cargo-source-read.bench.ts` measures real filesystem reads in a
Node bundle (Bun does not refresh named builtin imports when the benchmark installs its read observers).

Members the file index cannot hold, outside the Nx workspace or under `node_modules`, are hashed by one runtime
`smoo-nx-cargo-hash --closure <projectRoot> <Cargo.toml>` entry, present only while such members exist. Its cached
resolution checks external manifests too, so a dependency introduced by an external manifest edit is still covered.

A runtime input that cannot be computed, whether from a manifest or locked dependency it cannot resolve or from
arguments it refuses, prints one fixed line (`cargo-input-unavailable`, `cargo-input-invalid-arguments`) and exits
nonzero, and `runtime-input.sh` turns that into an Nx error. Its stderr names the cause, Cargo's own message included,
with the checkout's absolute path written as a relative one and Cargo's timing-dependent lock-wait lines dropped;
refused arguments write nothing. The Cargo target, run by hand, still refuses the missing dependency or manifest with
Cargo's own cause. Only stdout supplies the cache-key result. Stderr retains the operational cause and may also contain
native-loader warnings; those diagnostics are not required to be byte-identical across checkouts.

Cargo resolution failures (no `cargo` on PATH, a stale `Cargo.lock`, or an unavailable locked dependency) fail graph
inference with `CargoMetadataError`, including the manifest path and Cargo's cause. A member inside the workspace
missing from Nx's file index, or another closure Nx cannot express precisely, fails with `CargoClosureInputError`.
Neither condition falls back to a whole-workspace runtime hash or silently reuses an older closure.

Resolution therefore needs the packages `Cargo.lock` pins already in `CARGO_HOME`, before any task can run: the graph's
own `cargo-fetch` target cannot supply them. The managed shell's devenv task `smoo:cargo-fetch`
(`tooling/direnv/setup-environment.ts --cargo`, gated by its `--cargo --check` status) runs `cargo fetch --locked` for
every project whose `Cargo.toml` declares `[workspace]`, once per change to that workspace's `Cargo.toml`, `Cargo.lock`
or `.cargo/config[.toml]`. Its stamp lives in `$XDG_CACHE_HOME/smoo/cargo-fetched` (`~/.cache/smoo` when that is unset),
never in `CARGO_HOME`: a sandboxed shell may write only Cargo's own paths there. A stamp outside `CARGO_HOME` outlives
it, so the stamp also names the directory `CARGO_HOME` was when the fetch finished (device, inode and creation time): a
deleted and recreated `CARGO_HOME`, or another one, fetches again, while a copied checkout sharing the `CARGO_HOME` does
not. A failed fetch writes no stamp. In CI (`devenv tasks run`) a failed fetch fails; locally the task prints Cargo's
cause, the shell loads, and the next entry retries, while graph inference keeps refusing with that same cause.

The fetch is bounded, because it holds Cargo's global package-cache lock (`$CARGO_HOME/.package-cache`) while it runs
and every other cargo that shares the `CARGO_HOME` waits behind it. Each `cargo fetch --locked` runs in a process group
of its own under a 300 s deadline (`CARGO_FETCH_DEADLINE_MS` in `tooling/direnv/cargo-fetch-bound.ts`, the bound the
project graph puts on each of its own Cargo children). At the deadline the whole group is killed and the task fails,
naming the command and the lock it held and printing Cargo's output up to the kill; `SMOO_CARGO_FETCH_DEADLINE_MS` gives
a shorter deadline in whole milliseconds and never a longer one. A signal that ends the step (SIGINT, SIGTERM, SIGHUP)
or the step's exit ends the group with it, since the group no longer shares the terminal's signals. A group signal
reaches only the members that exist when it goes out, and macOS does not hold a fork back while it does, so the kill is
repeated while the kernel still lists members of the group (`judgeReap` in `tooling/direnv/cargo-fetch-bound.ts`): every
5 ms for up to two seconds at the deadline, and every millisecond for up to thirty when the step is ending, which can
wait for nothing. If members are left at the deadline, the failure names the group and says so. When the step is ending,
a line on stderr says the group was still listed and that whether anything in it still runs is unconfirmed, because its
leader is listed until the step has gone. Neither claims the kill reached every process.

The step also gives the fetch `GIT_HTTP_LOW_SPEED_LIMIT=1` and `GIT_HTTP_LOW_SPEED_TIME=60`, over any value the shell
already holds. Git has no low-speed limit unless one is set, and Cargo runs the `git` executable for git dependencies
unless `net.git-fetch-with-cli = false` (its default detects `git`), so a `git fetch` over HTTP(S) whose connection
stalls fails 60 to 67 s after its last byte instead of holding the lock until the deadline. The limit reaches only those
transfers: a git dependency over ssh or the git protocol, and Cargo's own git library
(`net.git-fetch-with-cli = false`), are bounded by the deadline alone. Cargo's registry downloads carry limits of their
own (`http.timeout`, `http.low-speed-limit`).

In-workspace members follow Nx's file semantics, which differ from the command's own walk in two places: a symlinked
directory inside a package is not followed, and manifests and Cargo configuration above the Nx root (a
`~/.cargo/config.toml` above a checkout in the home directory) are machine-local and not hashed, as for every other
cargo input the plugin infers.

A project the plugin does not infer (a `project.json` without a `package.json`), or one in a Cargo workspace whose root
is not a project, names the command directly. Nx does not substitute `{projectRoot}` into runtime inputs, so each such
project declares its own named input and names its directory:

```json
{
  "namedInputs": {
    "cargoSources": [
      {
        "runtime": "sh node_modules/@smoothbricks/nx-plugin/runtime-input.sh smoo-nx-cargo-hash --include-workspace --closure packages/example"
      },
      "{workspaceRoot}/Cargo.lock",
      "cargoToolchain"
    ]
  }
}
```

Such a project has no inferred `cargoToolchain`, so the workspace's `nx.json` defines the name (Nx resolves a named
input from the project first, so an inferred project keeps the plugin's definition):

```json
{
  "namedInputs": {
    "cargoToolchain": [
      "{workspaceRoot}/devenv.lock",
      "{workspaceRoot}/tooling/direnv/devenv.lock",
      {
        "runtime": "sh node_modules/@smoothbricks/nx-plugin/runtime-input.sh node node_modules/@smoothbricks/nx-plugin/dist/bin/smoo-nx-cargo-toolchain.js"
      }
    ]
  }
}
```

Without `--closure`, `--include-workspace` hashes every mutable local package in the Cargo workspace. For a package-root
workspace, pass its manifest last and name that workspace's `Cargo.lock`: lock-scope nodes exist only for workspaces
whose root is a project the plugin infers. Keep `externalRustCrates` for the plugin's external-source inference
contract; unrelated TypeScript targets need neither input. An Nx `^production` input only follows existing project graph
edges; it cannot replace a missing Cargo dependency closure.

Files git ignores beneath a package directory are not hashed, matching Nx's own file inputs. A generated source is its
producer's output: the consuming target depends on the producer and hashes the source through
`dependentTasksOutputFiles`, so a tree that has not generated it yet hashes like one that has. A package whose own
directory git ignores, such as one installed under `node_modules`, keeps all of its sources, and a directory outside any
Git repository ignores nothing.

The helper exposes the same choices as
`hashCargoPathInputs(manifestPath, workspaceRoot, { includeWorkspace: true, closure: 'packages/example' })`, resolving
`closure` like `manifestPath`. Omitting the options, or setting `includeWorkspace: false`, retains the external-only
behavior.

Git and registry dependencies are identified by `Cargo.lock`; uncommitted changes in a Git repository are not changes to
a pinned Git dependency. Local `path` dependencies stay live and their source edits change the digest. Build-script data
and environment inputs outside the Rust/Cargo inputs above still require explicit Nx inputs.

### Lockfile scope

No inferred target hashes `bun.lock` or `Cargo.lock` as a file. Each names the external project-graph nodes that stand
for the part of a lockfile it can reach, and Nx hashes those nodes into only the targets that name them, so a dependency
change re-keys the tasks that can load what changed and no other.

- `bun-lock:<projectRoot>`, one per `package.json` project (`bun-lock:.` for the root manifest). Its edges, added by the
  plugin's `createDependencies`, go to the npm nodes the manifest's dependencies resolve to (resolved exactly as Nx
  resolves a project's own package edges) and to the runtime node (`bun-lock-runtime:<projectRoot>`) of each workspace
  member it depends on: the closure of that member's `dependencies`, `optionalDependencies` and `peerDependencies`,
  which a dependent loads through it, so a member's devDependencies key only its own targets. Nx's lockfile parser links
  every versioned npm node (`npm:<name>@<version>`) to the packages it depends on and hashes each by the integrity
  bun.lock records. It also publishes a hoisted package as `npm:<name>` with no edges, and Nx's locator resolves a
  declaration or an import to either name, so the plugin links each such alias to its versioned node: a key on either
  holds the package's closure, and the undeclared-import check compares packages by name and version. The node keys a
  target on the closure its manifest reaches. A member's node has no edge to the root's. Bun's isolated linker links
  into a directory's `node_modules` exactly what its manifest declares, but Node's lookup from a member goes on into the
  root's, so a member can load anything the root declares. Two rules make the member's own closure the whole of what its
  targets load:
  - `createMetadata` refuses the graph when a member's sources import a package its node does not reach (Nx's own
    `static` and `dynamic` edges to npm nodes), naming the member and the package. Declaring the package in the member's
    `package.json` puts it in the member's closure.
  - A tool a target runs keys each package it loads by name by the scope that declares it where it loads: the nearest
    manifest at or above the loading directory that declares the package. A member's declaration is keyed by its node,
    the root's by the package itself, since the root's node would key all of the root's tooling. Every inferred
    TypeScript target (`tsc-js`, `typecheck`, `typecheck-tests`, `lint`) names its project's node, the `@types` packages
    the manifests above it declare and `tslib` (TypeScript loads both by ancestry), and the packages holding the
    installed configs its `tsconfig` chain extends. `tsc-js` runs the one pinned compiler from `devenv.smoo.nix` (keyed
    through `SMOO_TYPECHECK_TSC`) and adds `typescript` (ttsc loads the project's compiler API), `ttsc` (run from the
    root's `node_modules/.bin`), `@typescript/native` (still keyed from the root manifest, though declared only as the
    npm alias for editors and TypeScript-7-API consumers), and each transform plugin its configs name. `lint` adds
    `eslint` when it runs it, and every package the ESLint configs load by name.

  An edit to a package only the root's tooling reaches, such as a dependency of an Nx generator, re-keys the root's
  targets and no member's.

- `cargo-lock:<directory>`, for the crates under a directory: its hash digests, per Cargo workspace, every package of
  the locked resolve closure of those crates (a locked package by Cargo package id and source, a path package by name,
  each with what its dependencies resolved to). `cargoClosure` names its project's node; each `cargo-test-*` runner
  names its crates' nodes; workspace-wide cargo targets name the workspace root's.

  A Cargo build's input record (`.build-inputs.json`) states the same closure, from the same resolve by the same
  `buildClosure` (`@smoothbricks/build-inputs/cargo-closure`, which this plugin imports), spelled as the lockfile's own
  entries so a link check can verify it without Cargo. A lockfile change therefore moves a Cargo task's key and makes
  its restored output's record stale together, or does neither; a record of the whole file would refuse every output Nx
  rightly restored after another crate's dependency changed.

A hand-written target names the same nodes in its `externalDependencies`:

```json
{ "inputs": ["default", "^dependencyDefault", { "externalDependencies": ["bun-lock:packages/example"] }] }
```

A `cargo-lock:` node exists when an input of a `package.json` project names it (inferred or declared), computed from the
Cargo resolves the plugin already holds. A target that names no `externalDependencies` at all is still keyed on every
package in every lockfile (`AllExternalDependencies`), the Cargo nodes included.

Every `package.json` project defines the named input `bunLockScope` as its own node
(`[{ "externalDependencies": ["bun-lock:<projectRoot>"] }]`). `externalDependencies` takes no `{projectRoot}` token, so
a workspace-wide named input or target default names `bunLockScope` to key each project's targets on its own closure; Nx
resolves a named input from the project first and `nx.json` second. A workspace defines it in `nx.json` as `bun-lock:.`
for the projects no `package.json` stands for, whose lookup ends in the root's `node_modules`:

```json
{ "namedInputs": { "bunLockScope": [{ "externalDependencies": ["bun-lock:."] }] } }
```

The root project owns the lockfiles, so its `default` fileset holds them. Its versionless check inputs exclude
`bun.lock`, `bun.lockb` and `Cargo.lock`; the nodes key what they decide.

### Built-output packages

Nx keys a task on an npm package through the package's node, by the integrity the lockfile records for it. A `^` input
adds the node of every package a dependency project declares or imports, from any of its files, so a version bump of one
package re-keys every task whose dependency closure reaches an importer of it. A workspace that already keys a package
by its bytes where a task runs them (a consumer keys this plugin per executor and module closure) names it in the
plugin's `builtOutputPackages` option, and turns Nx's own lockfile analysis off:

```json
{
  "pluginsConfig": { "@nx/js": { "analyzeLockfile": false } },
  "plugins": [
    { "plugin": "@smoothbricks/nx-plugin", "options": { "builtOutputPackages": ["@smoothbricks/nx-plugin"] } }
  ]
}
```

The plugin then publishes the lockfile's package nodes and the edges between them, both from Nx's own parser
(`getLockFileNodes`, `getLockFileDependencies`), on the root manifest's result. Each node of a named package has the
`data.hash` `built-output:<name>`; every other node, every version and every edge is Nx's. A task that reaches a named
package therefore keeps its key across that package's version bumps, and still keys each of its dependencies by its own
integrity. Nx merges its default plugin's lockfile nodes after every configured plugin's, so while `analyzeLockfile` is
on they would replace these: the plugin refuses the option then, and refuses a name the lockfile installs nowhere
(`src/built-output-packages.ts`, `src/built-output-packages.test.ts`).

For a Bun text lockfile the pinned parser also keys each installed node on the selected patch bytes. The plugin
refreshes that projection even when the lock text is unchanged. A named built-output package still uses its
`built-output:<name>` identity: its actual output bytes are the task's input. Its dependencies keep their own keys,
including any patches they use. The option covers the lockfile only. A member manifest that declares a named package's
version is still an input wherever its project's files are; a workspace keeps the version out of member manifests by
declaring it once, in the root manifest's `catalog`, and `catalog:` in each member. Inferred validation inputs omit the
root's install-only pins as described below; targets producing shipped artifacts retain the raw manifests.

### Manifest versions and validation inputs

A release rewrites `version` in every package manifest it publishes and in the lockfile entries mirroring them. Those
files are inputs of `lint`, `typecheck` and `typecheck-tests`, so a publish run misses the cache for the whole gate set
over a change that alters no code. Those three targets therefore leave the raw manifests out of their filesets and hash
them by field instead: a `json` input with `excludeFields` for `package.json#version`. The lockfile is no file input
(see Lockfile scope), so the release's rewrite of its `workspaces` mirror re-keys nothing. Nx hashes the field input in
its native hasher, so this costs no process. A member's dependency range and export map still count, as does every
locked package the project reaches.

The workspace root manifest also drops `scripts`, `smoo` and `nx` from these three targets' hash. No check reads them:
scripts are commands a developer runs, `smoo.developerLinks` names links whose linked bytes reach a hash only through
their own inputs, and the root project's `nx` configuration is hashed as that project's configuration. The same root
field input is used in the root project's versionless named inputs, so its own manifest cannot reintroduce the fields.

The root's install-only fields are excluded too: `dependencies`, `devDependencies`, `optionalDependencies`,
`peerDependencies`, `overrides`, `resolutions`, `patchedDependencies`, `catalog` and `catalogs`, including
`workspaces.catalog` and `workspaces.catalogs` in the object form. Checks load installed packages, not these pins: the
bun lock-scope nodes still key those packages, and the patch files still key patch bytes. A pin-only edit therefore
keeps a check's key; a changed installed dependency still re-keys the tasks that reach it (subject to Built-output
packages above). Resolution fields such as `type`, `imports` and `exports`, workspace member patterns, and other root
fields remain hashed: an edit to something a check reads must still miss. Artifact-producing targets retain their raw
manifest inputs.

Crate manifests are the one kind Nx cannot hash by field, because TOML has no such input. The plugin hashes them itself,
in the process that builds the graph and is already reading them: a single forward scan over the bytes feeds the hasher
every run it keeps, dropping `[package].version` and the `[workspace.package].version` members inherit and nothing else
— a `version` naming a _different_ crate under a dependency table stays in the digest, and anything a line-oriented scan
cannot read (a multi-line string, an unterminated value) is hashed verbatim rather than guessed at. The digest then
travels as a literal input path that matches no file: Nx hashes a project's `namedInputs` definitions into that
project's configuration hash, which is part of every task in the project and of every task depending on it, so the value
reaches the hash with no process at all. Earlier revisions spawned a command per crate project per graph computation;
that spawn is gone.

Targets that produce a shipped artifact keep hashing the raw manifests. A crate embeds its version at compile time
through `env!("CARGO_PKG_VERSION")`, so a version-insensitive `build`, `pack`, `tsc-js` or cargo hash would let a
post-bump run hit a pre-bump artifact and publish a binary reporting the previous version.

A dependency's manifests are hashed the same way once the workspace declares the named input, which gives projects this
plugin does not infer a definition to resolve:

```json
{
  "namedInputs": {
    "versionlessProduction": ["production"]
  }
}
```

Without it the dependency half stays `^production`. On an Nx older than 23.2, which rejects a `json` input rather than
ignoring it, the targets keep today's inputs entirely; the same is true of crate manifests when the command is not
installed. Every fallback costs cache hits and never trades away invalidation, because Nx runs a `runtime` input without
reporting a failing one — a fileset that excluded a manifest with no digest replacing it would serve stale results
silently.

## Accepted task cache publication

Declared gates use the emitted `smoo-nx-publish` executable from this package; they do not carry a publisher copy.
`hashes <run.json> <since-epoch-seconds>` prints the distinct succeeded task hashes as JSON, refusing a summary begun
before that invocation. Capture each list immediately, before another Nx call overwrites the summary.
`publish <absolute-checkout> <hashes.json>` sends existing local cache entries to that checkout's accepted-store route.
It asks the store for each key first and never archives a stored one; a missing one it archives itself, in Nx's native
layout at gzip level 1, and sends in one `PUT`. Call it only after every gate check passes. Red gates publish nothing,
and ordinary shed clients stay read-only. Publication prints stored/existing/skipped counts; an operational refusal
exits nonzero with its cause. The gate reports that cache finding distinctly without changing the checks' verdict
(cowshed specs 03, "Nx accepted-task artifact service", and 05, "Publication"). No task is rebuilt and no shell is
evaluated by the publisher.

The canonical cache adapter and native publisher remain in
`packages/cowshed/crates/cowshed-core/src/build_volume/{cache_adapter.js,nx_publish.js}`. The cached
`copy-nx-publish-assets` target declares those source inputs and owns `runtime/nx-publish/`, disjoint from the entire
TypeScript `dist/` output. It copies their unchanged bytes; there is one implementation, not two maintained sources. It
writes `.build-inputs.json` beside them through `smoo-nx-build-inputs --input`, so a developer link to this checkout
judges `runtime/nx-publish/` by the bytes it copied (specs/cli/01_workspace_reconciliation.md, "Declared developer link
pins"). `build` depends on that producer and the emitted executable. `test-nx-publish` depends on the concrete
JavaScript and runtime-asset producers and loads their bytes; tests never build the publisher or its runtime assets
inline.

## Build/Test Graph Boundary

The final-graph `createMetadata` hook also calls `refuseBuildTestDependencies(graph, workspaceRoot)` from
`@smoothbricks/nx-plugin/task-graph-policy`. A `build` aggregate, an inferred build family, or any non-test target with
outputs must not reach test work through `dependsOn`, directly or transitively. Inference publishes its semantic kind in
target metadata; declared targets use the same test naming policy, including `test`, `test-*`, `cargo-test-*` and
`*-test`. The test build is test work even though it compiles rather than executes.

Nx's metadata hook precedes its implicit-project-edge pass. The decision first completes any declared implicit edges
with Nx's own `applyImplicitDependencies` and `ProjectGraphBuilder` over an isolated dependency map, leaving the
supplied graph unchanged. Nx then constructs each build's task graph itself, resolving string/object declarations,
project selectors, wildcards, caret dependencies and configurations. The pure decision inspects only those reachable
edges. A typed `BuildTestDependencyError.findings` names the originating build and the offending `source -> test` edge.
Tests may consume build outputs; builds never consume test binaries or results. The graph rule has no name denylist in
`nx.json` and needs no filesystem access. Its decision tables use in-memory Nx graphs; one wiring smoke exercises the
installed hook through `nx show project`.

## Cowshed Build-State Output Policy

Consuming repositories enforce build-volume safety in their Nx lint, using the graph that lint already resolved:
`refuseOutputsUnderBuildState(graph, buildState.paths, workspaceRoot)` from
`@smoothbricks/nx-plugin/build-state-output-policy`. Obtain `buildState` from `cowshed build-state --json` in that
checkout; no graph is constructed by cowshed job admission or doctor.

The validator uses Nx output interpolation for every target and configuration, including resolved project overrides. It
refuses outputs at, beneath, or above a contributed path, and globs whose static prefix can cover one. Absolute outputs
are resolved against the caller's workspace root. `BuildStateOutputError.findings` names each project, target,
configuration, output, and contributed path. Keep cacheable artifacts under source-tree paths such as `dist/` and
`.cache/nextest/`; restoring an output under `target/` or `.nx/` can replace a build-volume link with a real directory.

`refuseOverlappingOutputs(graph, workspaceRoot)` from the same module gives each output path one producing task. The
plugin calls it during its final-graph `createMetadata` hook, so every Nx command, including `nx show project`, refuses
an overlap without additional workspace configuration. The hook judges final graphs only: when this plugin's own node
pass failed, Nx keeps a partial graph whose targets take Nx's fallback outputs, and the hook leaves that pass's error as
the only report. Two configurations of one target are distinct producers too. It refuses an output at, under or above
another task's output: Nx restores a directory output as one tree, so a second target writing inside it leaves the first
target's tree unlike its cache artifact after every build, and the two restore over each other without either ever being
a cache hit. Each declaration states its kind: one ending in `/` names a directory, any other a file
(`{projectRoot}/dist/`, `{options.out}/`). A pattern conflicts with a path at or above its static prefix (it writes
beneath that path, so a file there collides by kind), a path it matches, or a directory it can reach inside under Nx's
own minimatch, which expands brace alternatives before splitting segments; a file below its prefix that it does not
match is not written by it. Identical patterns from distinct producing tasks are the same claim and are refused;
different patterns are not judged, since only a file both match collides. `OutputOverlapError.overlaps` names both
task/configuration identities and outputs. Both validators interpolate the declarations themselves, so a declaration Nx
refuses to interpolate raises `OutputDeclarationError` naming its target.

Raw project output declarations, including collect/apply fixtures, retain the directory suffix. Already-resolved Nx
`Task.outputs` paths are normalized paths, not declarations, and need no trailing `/`.

`refuseMisdeclaredOutputKinds(graph, workspaceRoot)` holds those declarations to the built tree: a literal output
declared a file that is a directory on disk, or declared a directory that is a file, raises `OutputKindError`, whose
`findings` name the target, output, declared kind and on-disk kind. Call it where the outputs exist after a build; an
output absent on disk is not judged, and patterns state no kind. The overlap policy reads only the declarations, so its
verdict is the same in every checkout.

`existingOutputFiles(graph, workspaceRoot, expandOutputs)` lists every existing regular file that a task's declared
outputs name, for every target and configuration of the resolved graph, fallback outputs included, whether or not a run
selected the task. Each task's outputs are expanded on their own with stock Nx's `expandOutputs`, the native expansion
Nx's cache uses, so one task's negation never drops another task's claim. An expanded directory contributes every
regular file beneath it, read without descending a symbolic link at, above or below it; symbolic links and other
non-regular entries are not listed, and an absent output contributes nothing. A read failure other than absence while
listing such a directory throws, naming the operation and the path, so an unreadable directory under a literal directory
output does not pass for an absent one. Stock expansion silently drops entries it cannot read while matching a glob;
that is Nx's behaviour, and it is accepted here. An output naming the workspace root or a path outside it raises
`OutputEscapeError` naming every such task, before any disk access. A land enumerates these files before it freezes the
target's seed (cowshed `source_paths.js`). An undeclared generated build input is outside this contract: only a
generated input some task declares as an Nx output is listed, and so carried.

## Test Walk Policy

A test pays its setup once and asserts after each step; two cases that test one path are one test. Consuming
repositories enforce this in their root Nx lint with the `smoo-nx-test-walks` bin. The bin judges only pairs with a case
changed since the upstream merge base. Among those pairs it reports each case's nearest refusing partner and its nearest
advisory partner separately, so an advisory pair never hides a refusal. Existing pairs therefore need no allowance
table. The verdict depends on that base and no file hash names it, so the plugin resolves it as a run precondition
before Nx hashes any task (`assertUpstreamBasePrecondition`, from its pre-tasks hook): a checkout without a main ref
refuses the run with the check's own reason rather than carrying the base through a runtime input. `upstreamBase` picks
the upstream in this order: `NX_BASE` (refused when it names no commit), `refs/remotes/main/main`, the local main's
upstream branch, `refs/remotes/origin/main`, then `main`. `findDuplicateScenarios(root, files, changes)`,
`formatDuplicateScenario`, `diffScope` and `upstreamBase` are exported from `@smoothbricks/nx-plugin/test-walk-policy`,
and git failures come back as `GitAnswer` values.

The policy reads bun:test `test`/`it` cases in test files and `#[test]`-family fns in any Rust file. A body that is one
wrapper call, `await withHarness(memoryBackend, async (h) => { … })` or `runtime().block_on(async { … })`, walks the
call itself as its first step, with its body replaced by `$body`. It then walks the wrapper's statements, so a different
backend or runtime still tells two cases apart. A case's identity is part of the comparison, and only cases of one
identity are compared. Identity covers `test.failing` in TypeScript, and `#[should_panic]`, `#[ignore]`, `#[cfg(…)]` and
`#[cfg_attr(…)]` in Rust. It also covers the `before*`/`after*` hooks and the declarations of the enclosing `describe`
chain.

Each top-level statement of a case body is normalized several ways:

- `exact` renames the names the case declares to their declaration index.
- `shape` also abstracts every literal.
- `skeleton` also collapses the declared names.
- `flow` is `exact` with the declared names collapsed.

Field, method, key, struct-literal key, tuple-index and path names are never renamed. A pure assertion reads only what
earlier steps built. It is one of:

- an `expect`/`assert…` call that calls only methods and runs no closure, constructor, rejection or throw matcher;
- an `if (…) throw` guard;
- an `assert*!` that borrows nothing mutably and calls no method on a `let mut` local.

Whether a method reads or acts is not statically decidable. A method that acts inside an assertion, such as
`expect(await queue.drain())`, is treated as a read, and review decides. `TEST-ONE-WALK` refuses two shapes with
`error[TEST-ONE-WALK]` (exit 1):

- **same-path:** the cases share at least two leading statements exactly, and one of them only purely asserts beyond
  them. Move its assertions into the other walk at the statement the diagnostic names.
- **literal-twin:** two or more statements equal once literals are abstracted; identical bodies are reported as verbatim
  repeats. Make one table or property over the values. Keep each original case's label in its table row and include it
  in assertion diagnostics; when rows need different numbers of checks, store all expected values per row and assert
  every one in the common walk.

It advises on a third with `warning[TEST-ONE-WALK]`, which never fails the run. The warning is for the writer and the
reviewer, who decide whether the variants share one walk:

- **same-scenario:** one case's skeleton is the other's head (at least one statement) and tail around exactly one
  statement of its own. The tail is the action and its outcome: at least three statements equal in flow, with at least
  one action among them. The injected step differs, for example which crash window or precondition. Extra trailing pure
  assertions on either side are more checks on the same outcome. Its precision is too low to refuse. Walk the variants
  over one fixture, or make one table over the injected step.

A separate case stays only for a distinct boundary or edge: its setup or path diverges, or it needs a state the walk's
earlier steps destroy. Each diagnostic names the file, both cases, the shared statement count and that remedy.

## Test Clock Policy

A test's duration is a property of its work, not of the host ("Bounded Test Targets"). Consuming repositories enforce
this in their root Nx lint with the `smoo-nx-test-clocks` bin, which refuses four kinds of site in test code with
`error[TEST-CLOCK-ORACLE]`:

- **runner-deadline:** a deadline handed to the test runner: a number or `{ timeout }` after a `test`/`it`/`test.each`
  body, or `setDefaultTimeout`. Delete it and put nothing in its place.
- **test-deadline:** a Rust test's own deadline: `recv_timeout`, `park_timeout` or `timeout` bounded by a literal
  `Duration` below the no-progress backstop, whose expiry fails the case (`.expect`, `.unwrap`). A quiet window
  (`timeout(d, f).await.is_err()`) is not a deadline.
- **clock-delta:** an assertion that elapsed host time stays under a bound, such as
  `expect(Date.now() - started).toBeLessThan(5_000)` or `assert!(started.elapsed() < d)`. Lower bounds, ordering against
  a product timestamp, epoch stamps, CPU time and injected clocks pass.
- **clocked-bound:** a literal product bound below the backstop in a case whose stand-in a timer or sleep ends
  (`{ command: 'node -e "setTimeout(() => {}, 5000)"', timeoutMs: 50 }`). The bound races the stand-in's clock. A bound
  that is the case's subject, with the event that would beat it held off by construction (a child that never answers),
  passes. So does one that cannot decide: `0` (disabled) or at `BOUNDED_TEST_IDLE_TIMEOUT_MS`.

A Rust fn on paused tokio time (`tokio::time::pause()`, `start_paused = true`) runs on virtual time and is not examined.
Like `smoo-nx-test-walks`, the bin judges only what changed since `upstreamBase`, the same base the lint target's
runtime input already prints. A site in a case that overlaps a change is judged; the whole case is read, so an edit
cannot keep an old site. A site outside any case is judged when its own line changed. The check stops new sites and
removes none, so existing sites need no allowance table. It cannot see: a bound passed positionally or held outside the
case; a stand-in in another file; a bound below the backstop beside untimed real work; a clock read through a helper;
`if (…) throw` and `while` deadline guards; Rust socket-option deadlines; timer waits themselves.
`findClockOracles(root, files, changes)` and `formatClockOracle` are exported from
`@smoothbricks/nx-plugin/test-clock-policy`.

## Forbidden Spelling Policy

Three workarounds that AGENTS.md forbids by rule name have a single spelling. Consuming repositories refuse new ones
with the `smoo-nx-forbidden-spellings` bin, which prints one `error[…]` per site, names the AGENTS.md rule it enforces,
and exits 1:

- **NO-SKIP-NX-CACHE** (Diagnosis): the Nx cache-bypass flag in any of its spellings, or its environment switch set to
  `true` in a shell assignment, a property write or an object, YAML or JSON key. A task that passes only uncached has a
  broken input, output or dependency declaration; repair it at its owner.
- **NO-HOST-CENSUS** (Proof): `ps`, `lsof` or `pgrep` in command position (line start, a YAML `- ` item or `key: `, a
  shell separator, `sudo`/`env`/`exec` with their options and assignments, or a quote) that reads every process. An
  unquoted shell command does so unless it names a pid scope (`-p`, `-P`, `-g`, `--pid`): bare `lsof` and `pgrep node`
  select the whole host. A quoted program may take its arguments from a variable, so it is refused only with a visible
  selecting option and no scoping one. A signal sent by process name and a listing of `/proc` (`readdir`, `scandir`,
  `ls`, `find`) are refused too. Start from pids the caller holds and read exactly those.
- **NO-WAIVER-LEDGER** (Workarounds): a file the change adds whose name makes it a list of known-broken sites
  (`*.ledger.*`, `known-broken*`, `known-failures*`). Fix the sites; only an existing ledger may shrink.

Like `smoo-nx-test-walks`, the bin judges only what changed since `upstreamBase`. The line rules read the new-side lines
of each change and the path rule reads only the files the change adds, which `diffScope` reports as `added` (every path
absent at the base, tracked or untracked, with rename detection off). The check stops new sites and removes none, so
existing sites need no allowance table. Comment-only lines (`//`, `/*`, `* `, `# `, `<!--`), Markdown, plain text, lock
files, logs, patches, JSONL and binary files are not read: prose and recorded data quote the forbidden forms as policy
or history. The policy's tests build each spelling at runtime from parts, so no file needs an exemption.

The check reads every changed file in the tree, so it runs as the root project's own cached `forbidden-spellings`
target, keyed by `{workspaceRoot}/**/*` and run before `lint`. Inside `lint` it would either key lint's other commands
by the whole tree or, keyed as narrowly as they are, replay a cached pass after a new site landed outside that key.

It reads one line at a time, so an argv list split across lines is judged by its first line only. A quoted program whose
arguments live in a variable (`probe('lsof', args)`) shows no option to judge and passes. A spelling assembled at
runtime or passed through a variable is invisible, and a ledger kept inside a file with another name is not seen. A
trailing comment is part of its code line, and prose in a string literal that sits in command position reads as a
command. A pure deletion adds no line, so `diffScope` marks its range `deleted` and no line rule judges the line it
names. A deleted file is inactive; any other read failure stops the check with
`Cannot inspect FORBIDDEN-SPELLING input <file>: <detail>` and exit 2. `findForbiddenSpellings(root, scope)`,
`findLineSpellings`, `findAddedPathSpelling` and `formatSpellingFinding` are exported from
`@smoothbricks/nx-plugin/forbidden-spelling-policy`.

## Nx Target Naming

Target names are `{tool}-{output}` names. Use names like `tsc-js`, `tsdown-js`, and `cargo-wasm`; `build` and `lint` are
aggregates.

Concrete targets come from concrete files:

- `tsc-js` runs `ttsc -p tsconfig.lib.json --emit` with flags that make it emit transformed JavaScript, declarations and
  declaration maps from one non-incremental program, then restores execute bits on the `package.json#bin` outputs that
  emit wrote: each beneath its `outDir`, or JavaScript beneath `dist` when the config states no `outDir`. A bin another
  target writes (a second emit into `dist` beside a `dist-types` declaration emit, a bundle) is that target's to make
  executable, and a launcher checked into Git keeps the mode Git gives it: a clean checkout can run `tsc-js` before such
  a target, so a `tsc-js` that claimed its bin failed on a file nothing had written yet. It writes no file beside the
  tsconfig, whose directory a consumer's ttsc transform lists while it compiles. Direct project references and every
  cached output lane are preserved. The config's `outDir` is the target's only output and holds exactly what this emit
  produced. The emit sets `TTSC_WRITE_IF_CHANGED=1`, with which ttsc writes an output only when its bytes differ (the
  managed ttsc patch), so an emit after one source edit leaves every output whose bytes did not change as it was, inode
  and mtime included: rewriting identical bytes is file churn that every copy-on-write clone of the checkout pays for.
  The emit runs with `--verbose`, whose summary lists every file the emit produced, and every file a linked plugin
  reported writing beside them (ttsc's `PluginContext.ReportHostOutput`), on each of ttsc's lanes (its own host, the
  direct-tsgo lane, the utility-plugin host and typia's), and after a successful emit the executor removes each file
  under `outDir` that the list does not name, other than its own `.build-inputs.json`, and each directory that leaves
  empty. A file an earlier build wrote and this one no longer does (a bin moved to another package, a deleted module) is
  gone before Nx captures the output, so no cache artifact carries it. A summary that lists no files, or fewer or more
  than it counts, fails the emit rather than read as one that produced nothing, and a list that names a file the emit
  did not leave prunes nothing and fails the emit, so Nx caches no output it emptied. Execute bits are set only on a bin
  that lacks them, since a chmod moves the file's ctime even when its mode stays. A failed emit removes nothing, and an
  `outDir` that holds a TypeScript source is refused before the compiler runs. It writes `.build-inputs.json` into the
  `outDir`, only when the record changed: the SHA-256 of every file the config's `include` matches less its `exclude`,
  taken before the emit, and those globs as Git pathspecs. Native targets write the same record from rustc's dep-info
  through `@smoothbricks/build-inputs`: macOS uses its `smoo-nx-build-inputs` CLI and Linux's `cargo-zigbuild` executor
  calls that same collector. Such a record states its lockfile input as `cargoLock`, the closure a `cargo-lock:` node
  digests (Lockfile scope), and never lists `Cargo.lock` as a file. A record produced under Nx also carries its
  producer's project, target and optional configuration, taken from the actual task environment. Shell entry uses that
  identity to judge the selected development receipts, including inferred targets absent from package manifests, and
  name their actual cached rebuild. It constructs no Nx graph, shadow output registry or second interpolation policy.
  The record is inside the target's outputs, so a cache hit restores it with them; a live developer link
  (`@smoothbricks/cli`, "Declared Links") checks it to tell a current build from a stale one by content. The shell entry
  that bootstraps the plugin (`tooling/direnv/enter-shell.ts`) keeps its build marker under `node_modules/.cache`, not
  under `outDir`, where the executor would remove it as a file its emit did not write.
- `scriptc-<arch>-<family>` (`scriptc-arm64-macos`, `scriptc-x64-macos`, `scriptc-arm64-linux`, `scriptc-x64-linux`) are
  inferred for a package that declares `package.json#scriptc` (an object; `{}` for default bins without FFI). Every
  platform runs the devenv-pinned `scriptc` on `PATH`, keyed by `devenv.lock` and `scriptc --version`. Each run emits
  the package's transformed JavaScript from `tsconfig.lib.json` with ttsc into private staging under `.cache/scriptc/`
  (removed when it ends) and compiles every executable declared in `package.json#bin` with
  `scriptc build --strip --no-keep-llvm` into `dist/bin/<platform>/<name>` (`darwin-arm64`, `darwin-x64`, `linux-arm64`,
  `linux-x64`, the directories `@smoothbricks/cowshed`'s launcher reads); a failed run removes the executables it wrote.
  Bin names, coverage and output paths always come from `bin`. By default each native executable compiles its public bin
  module. Optional `package.json#scriptc.entries` maps an already-declared bin name to a different emitted JavaScript
  module, for example `{ "tool": "./dist/ts/native-cli.js" }` when `bin.tool` names `./dist/ts/node-cli.js`. Values use
  the same package-root-relative spelling as `bin` and must name `.js` modules under the same declared `outDir`;
  inference converts them to paths relative to the emitted JavaScript's root for every platform. Unlisted bins keep
  their default module. Unknown names, malformed maps or values, and paths outside that root or not ending in `.js` are
  refused. Entry overrides require no FFI declaration; when `scriptc.ffi` is present, staging and native inputs are
  unchanged. Every host builds every platform the same way, `SCRIPTC_TARGET=<triple>` with `SCRIPTC_CC=zigcc` (zig from
  the devenv shell): the triples are `aarch64-macos`, `x86_64-macos`, `aarch64-linux-musl` and `x86_64-linux-musl`, so
  the Linux executables are static musl, as cowshed's CLI is. Like every platform target, the host's own joins `build`
  and the publish legs build and collect the others by family (`*-linux` on the Linux runner, `*-<arch>-macos` on each
  macOS leg), so a published tarball carries all four. A platform target's closure stays in its family and the four are
  collected on different hosts, so each emits on its own rather than depending on `tsc-js` or sharing its output;
  scriptc type-checks the staged JavaScript under a strict `tsconfig.json` the run writes beside it, with a
  `package.json` naming it ES modules. Such a package still emits its `tsc-js` JavaScript into `dist/ts` (`outDir`;
  inference refuses `dist` itself or `dist/bin`), so that JavaScript and the executables are disjoint outputs. Before
  compiling, a run fails on any call through a `typia` import binding (default, namespace, named, or destructured from
  one; the `typia/lib/internal/` helpers the transform itself emits calls to are not such imports) left in the staged
  JavaScript (`file:line:column` and the call): ttsc emits a typia call untransformed, without an error, when the
  emitting package does not list `typia` itself, and such a call throws at run time. A package whose executables call C
  through scriptc's FFI declares it in `package.json#scriptc.ffi` (`manifest`, the FFI manifest; `declarations`, each
  ambient `.d.ts` mapped to where it is staged beside the emitted JavaScript; `sources`, the C files): every run copies
  the declarations there, compiles the sources for its triple with zig
  (`zig cc -target <triple> -O2 -fno-sanitize=undefined`, since zig's Debug default calls UBSan handlers only a zig link
  carries, then `zig ar`) into one archive, and hands scriptc (`--ffi`) a staged copy of the manifest that keeps its
  fields and links that archive. The manifest lists no `libraries` (every platform builds it, and a prebuilt archive
  holds one triple's code), and every path stays beneath its root (the project; for a declaration's staged path, the
  emitted JavaScript's root) or inference and the run refuse it by name. The manifest, declarations and sources are
  inputs of every platform target (a header a source includes is not one, so keep the C self-contained), and a failed
  compile writes no executable.
- Commands this plugin infers run the tool packages' executables for the inferring host,
  `node_modules/@smoothbricks/nx-plugin/../<tool>/dist/bin/<platform>/<bin>`: `smoo-nx-build-inputs` after a napi build.
  When the tool package is a project of the workspace being inferred, the command's target depends on that tool's
  `scriptc-<arch>-<family>` for the host, so the executable exists before it runs; an installed tool package carries
  every platform's executable already. A host no scriptc platform covers has no executable to run, and inference names
  it.
- `devenv.smoo.nix` builds one native TypeScript compiler from a single pinned source revision for `typecheck`,
  `typecheck-tests`, `tsc-js` emit, and the `ttsc` plugin hosts. It exports `SMOO_TYPECHECK_TSC` in the shell and places
  both the compiler (`profile/bin/tsc`) and its Go module source (`profile/tsc`) into the checkout's devenv profile;
  `tooling/direnv/ttsc-env.sh` exports `TTSC_TSGO_BINARY` and `TTSC_TSGO_SOURCE` from those checkout profile paths and
  never reads inherited `SMOO_*` variables, so git hooks running outside the devenv shell resolve this checkout's own
  compiler and source rather than another workspace's.
- `typecheck` is inferred from `tsconfig.lib.json`. Where the inferred `tsc-js` runs, `typecheck` is
  `{ "executor": "nx:noop", "inputs": [], "dependsOn": ["tsc-js"] }`, with no command of its own and an empty input list
  rather than none (Nx hashes a cached target that names no inputs over every file under its project root): running it
  runs `tsc-js`, which already checks `tsconfig.lib.json` (transform plugins included) and fails on type errors, so
  library sources are type-checked once. A `tsc-js` declaration in `package.json#nx.targets` that only adds `dependsOn`
  or `inputs` keeps the inferred emit, as Nx merges the two. Where a declaration replaces it (another executor, a
  top-level `command`, `options.command`/`options.commands`, or `options.tsConfig` naming another tsconfig), `typecheck`
  runs `SMOO_TYPECHECK_TSC` as `-p tsconfig.lib.json --noEmit`, directly rather than through `ttsc`. Every TypeScript
  source file of a project belongs to at most one inferred checking target: `smoo monorepo check` resolves
  `tsconfig.lib.json` and `tsconfig.test.json` through TypeScript's config loader and fails on any project whose two
  configs include the same file, naming the project, each shared file, both configs, and the fix. It is the check's
  finding rather than a graph-time refusal so that a consuming workspace whose configs still overlap keeps a project
  graph to fix them in; inference infers both checking targets there, and the shared file is checked twice.
  `src/test-suite-tracer.ts` is test-only and excluded from `tsconfig.lib.json`. Transform plugins' diagnostics are
  enforced by `tsc-js`, which runs them. A project whose direct dependency (`dependencies` or `devDependencies`, the
  ones ttsc discovers plugins on) declares a dialect runs `ttsc` instead of `SMOO_TYPECHECK_TSC` on `typecheck-tests`,
  `typecheck-tests:watch`, and (where `tsc-js` is declared) `typecheck`. A dialect is a construct the stock checker
  refuses and the package's ttsc plugin lowers before emit; its refusal is withdrawn through the driver's
  `DiagnosticPlugin` seam (the managed ttsc patch: `LoweredDiagnostics` names the checker diagnostics whose cause the
  plugin's `ProgramPlugin` removes, and every lane that gates on the program's diagnostics drops exactly those). When a
  transform host fails, stock ttsc checks the project again with the stock compiler, which loads no plugin and reads
  each referenced project's declaration outputs where the host read its sources, and appends whatever the host had not
  printed. The managed patch limits that pass in two ways. A host that printed an error diagnostic of its own has
  reported its program, so ttsc skips the pass (`PluginFailureDiagnostics.transformHostReported`; ttsc 0.38's own
  acknowledgement of a complete report comes from its utility host only, not from typia's): no withdrawn refusal and no
  error of a reference that is not built yet comes back after the real error. A host that printed none (a panic, or a
  hook or write error after a program that came out clean once its refusals were withdrawn) still gets the pass, and
  there the host's record of what it withdrew, in the file `TTSC_WITHDRAWN_DIAGNOSTICS_PATH` names, keeps the refusal
  out of it. The standalone compiler cannot judge such a project without the plugin. The declaring package says so in
  its manifest, `"smoo": { "typecheck": { "compiler": "ttsc", "dependsOn": ["<project>:<target>"] } }`, where
  `dependsOn` names the targets that prepare the plugin binaries ttsc loads. The routed typecheck depends on them, so it
  loads built plugins and never compiles one, and the inference guesses no workspace target. A declaration of another
  shape refuses the inference by its manifest path. The routed `ttsc` runs the same pinned native compiler and builds
  its plugin hosts against the same compiler source (`TTSC_TSGO_BINARY` and `TTSC_TSGO_SOURCE`), alongside `ttsc` in
  `bun.lock` and the managed patch. A project that depends only on typia stays on the direct `SMOO_TYPECHECK_TSC`
  invocation.
- Every target that runs the pinned native compiler or a `ttsc` plugin host built from it is keyed on
  `{ "env": "SMOO_TYPECHECK_TSC" }`: inferred `tsc-js`, every `scriptc-<arch>-<family>` target, `typecheck-tests`
  (direct or ttsc-routed), a `typecheck` that runs a command (direct or ttsc-routed; the noop that delegates to `tsc-js`
  has no inputs of its own), and explicit host-build and host-consuming targets declared in package manifests (such as
  `nx-plugin:ttsc-plugin-hosts` and the `nx-plugin` test shards that read its `TTSC_CACHE_DIR`). `TTSC_TSGO_SOURCE`
  needs no second input because it comes from the same `devenv.smoo.nix` derivation as the binary, so the one store path
  moves with both.
- Inferred targets embed `{ "env": "SMOO_TYPECHECK_TSC" }` directly so a workspace fallback or custom `typecheck`
  declaration can never silently resolve the key to empty. A project whose inferred `typecheck` runs the inferred
  command (direct or ttsc-routed) also defines the named input `typecheckCompiler` as
  `[{ "env": "SMOO_TYPECHECK_TSC" }]`; a noop `typecheck` delegating to `tsc-js`, a project with no inferred
  `typecheck`, and one whose declared `typecheck` replaces the command (another executor, a top-level `command`, or
  `options.command`/`options.commands`) define none. A workspace whose `targetDefaults.typecheck` replaces the inferred
  inputs names `typecheckCompiler` to key the compiler that command runs, and defines the fallback in `nx.json` empty
  for the projects that define none: `{ "namedInputs": { "typecheckCompiler": [] } }`.
- A direct dependency whose ttsc plugin lowers by environment variables declares them in its manifest,
  `"smoo": { "compileEnv": ["NODE_ENV"] }` (`@smoothbricks/lmao-ttsc` does: it compiles trace statements away unless
  `NODE_ENV` is `test`). The transformed JavaScript is then a function of those variables, so `tsc-js` and every scriptc
  target hash each as an `{ "env": … }` input; `typecheck` does not, as no check reads them. A declaration of another
  shape refuses the inference by its manifest path. Targets a project declares itself, and test targets, list the input
  in their own `inputs`.
- `typecheck-tests` is inferred from `tsconfig.test.json` and runs the native compiler `SMOO_TYPECHECK_TSC` names (or
  `ttsc` for a dialect project) on `-p tsconfig.test.json --noEmit`. It checks only the test config's files (disjoint
  from `tsconfig.lib.json`, reaching library types through project references) and first rebuilds the current package's
  `tsc-js` output (or its non-TypeScript `build`) so self-imports resolve from its own outputs. Transform calls in test
  files are checked when the test runner transforms them.
- `typecheck-tests:watch` is inferred from `tsconfig.test.json` and runs the same typecheck in watch mode.
- `test-watch` is inferred when the package already defines an explicit Bun or Vitest `test` command. The plugin derives
  the corresponding watch command and makes it depend on `typecheck-tests`.
- A workspace-root `Cargo.toml` provides `cargo-test`, `test`, `cargo-lint`, `mutation`, and `bench`. Build targets
  compile build outputs only. Each crate's inferred `cargo-test-<package>` caches its verdict and any declared report
  outputs. A hit does not start Cargo's test build or nextest's run, even when the checkout has no test binaries. On a
  miss, bounded-exec first uses the Cargo shim to build the crate's test binaries with
  `nextest list -p <package> --list-type binaries-only`. The fixture has its own ceiling, before the reservation and
  180-second test idle bound. The fixture reads the workspace's Cargo metadata from a content-keyed store in Nx's
  workspace data (`BOUNDED_EXEC_FIXTURE_STORE_DIR`, never an Nx output), keyed by the Cargo identity, environment,
  manifests, lockfile, configuration and target-discovery inputs Cargo reads. An unchanged repeat starts no
  `cargo metadata` process and concurrent cold fixtures share one flight under a kernel file lock, while each invocation
  still writes its private `cargo-metadata.json` to `BOUNDED_EXEC_FIXTURE_DIR`. Cargo and mbx reuse unchanged units
  among shards and crates in the workspace's target directory; nothing copies it or scans it for binaries. An invocation
  that needs Cargo's final artifacts gives Cargo a private final target in its existing fixture scratch: another build
  can replace the shared executable alias without unlinking this invocation's selected file. Only final artifacts are
  exported, not compiled units; Cargo can copy these bytes when the filesystem cannot share them. The ordinary nextest
  version check lets mbx place this invocation's build view before selecting a private export, even when a warm target
  link belongs to a different store. The executor retires the private exports with the invocation, after its command
  subtree. Repositories that need the same feature resolution as `--workspace` use their existing Cargo workspace
  feature unification policy. The run feeds the invocation's Cargo and nextest metadata back to nextest without
  relocation, under the same filter, partition and nextest configuration. Valid inferred empty suites and partitions can
  pass. Cross archives remain separate: the archive runner receives its binaries from another platform.

  An explicit `@smoothbricks/nx-plugin:bounded-exec` target supplies `options.nativeTest` with literal argv arrays:
  `cargoArgs` selects packages, binary targets, Cargo profile, target triple and features; `selectionArgs` supplies
  nextest profile, filter, partition or ignored-test selection to both run and count; `runArgs` supplies run-only flags.
  By default the generated run refuses an empty selection. A target that supplies `options.command` runs that launcher
  instead: it reads `binaries-metadata.json` and `cargo-metadata.json` from the absolute `BOUNDED_EXEC_FIXTURE_DIR` the
  executor supplies. This directory is private even to concurrent invocations of one target, retired with the task, and
  never an Nx output. Custom targets retain their normal `cwd`, `env`, declared producer edges, source/toolchain/config
  inputs and any runtime reports or outputs. An explicit `inputs` array uses `"..."` to retain inference. A binary that
  is an input to another task remains a declared artifact of its own producer. The Cargo version input runs in the same
  directory as the fixture, after Nx resolves any `cwd` tokens.

  A target with `options.templateClones` (refused without a fixture) also gets `BOUNDED_EXEC_TEMPLATE_DIR`: a directory
  the executor makes in `/tmp` (`/private/tmp` on Darwin), where fixtures are cloned, so its test templates clone within
  one volume. It is named `cowshed-dtest-<executor pid>-templates-…`, the form cowshed's lane sweep reads the owner's
  pid from, and removed with the fixture scratch when the task ends, once the command subtree is retired.

  Cargo sources are keyed from each selected package's locked closure, including its test dev-dependencies but not the
  dependency crates' dev-dependencies, and the Cargo and nextest settings it uses. Cargo-derived filesets are anchored
  at `{workspaceRoot}` because a member's source can belong to a different Nx project. Generated source prerequisites
  must be ordered ahead of the leaf; inferred runners hash producer outputs under the closure's input globs. A workspace
  whose native tests read generated files can name its existing aggregate as the plugin option
  `cargoTestGeneratedBy: "<project>:<target>"`. Only the aggregate's declared artifact producers whose outputs match the
  selected crate's Cargo closure are added. A workspace that reads no generated source needs no such option. No Rust
  test runner waits on `napi-debug`: a test binary loads no debug addon, and a test that runs the package's JavaScript
  loads the host addon `napi-native` writes, which the runner names itself; only a target that sets `NAPI_DEBUG_ADDON=1`
  reads `napi-debug`'s (below). A crate declaring `[package.metadata.smoothbricks.wasm-bindgen]` also receives the
  cacheable `cargo-wasm` output target in its owning project.

- The plugin's own `nextest.toml` is passed as
  `--tool-config-file "smoo:$PWD/<to workspace root>/node_modules/@smoothbricks/nx-plugin/nextest.toml"`, so it is a
  layer BENEATH the repository's `<cargo-workspace>/.config/nextest.toml` rather than a replacement for it: a repository
  can raise a timeout or declare, for a cross lane, the `archive.include` of a cdylib or fixture its archived test
  binaries need, and its settings win. That file is an input of both the test build and every runner, so changing it
  invalidates the verdicts it governs. `$PWD` keeps the command text identical across checkouts while satisfying
  nextest's requirement that a tool config path be absolute, and naming the file through the workspace root's
  `node_modules` link — never the plugin's real location — keeps it identical for a plugin linked from a checkout
  outside the workspace, whatever depth each workspace sits at; `--user-config-file none` still holds, because a
  developer's `~/.config/nextest` must not decide a cached verdict. Runtime hash inputs use that same workspace-relative
  installed path, never the physical plugin checkout. Both the runtime output and the owning target's command
  declaration therefore remain portable.
- A crate whose suite is better spread over several runners declares `[package.metadata.smoothbricks.test] shards = N`,
  and gets `cargo-test-<package>-shard1..N`, each running `--partition hash:i/N` under the same progress bound. nextest
  assigns a test to a shard by hashing its name, so the shards stay an exact partition of the crate as tests and test
  binaries are added, and a stale `N` can only make a target slow — never drop a test. Omitting the key means one
  target, as before.
- Tests that a `nextest.toml` override singles out run separately in `cargo-test-<package>-exceptions-shard1..N`, using
  the same declared partition count. Ordinary shards run the complement of that class and of every declared serial group
  (below), so the union still covers every test exactly once. The plugin's own override raises the `slow-timeout`
  warning period for compile-fail tests; lifting them out keeps their long bodies from delaying an ordinary shard, and
  partitioning the class keeps every target inside its progress bound without relaxing it. The remaining non-group
  exceptional tests stay normally schedulable. Every piece runs `--no-fail-fast`, so a failing test does not stop the
  rest of its piece. The exceptional filter is the union of the overrides in the plugin's own `nextest.toml`, so adding
  one there is the whole change to that class. Serial groups are classified separately, by `test-group` overrides in the
  workspace's `.config/nextest.toml`; the plugin's file declares none. Only sharded crates need these targets; an
  unsharded crate already runs all its non-group tests in one process. Empty partitions pass, including platforms where
  the tests are `cfg`-ed out. `nextest-partitions.test.ts` executes the inferred test build and shard commands over 29
  tests and asserts that the ordinary shards ran exactly the 13 ordinary tests once and the exceptional shards exactly
  the 12 exceptional ones. The suite builds one shared fixture and test build, then runs separate bounded cases through
  the real default serial-group executor: a successful count and run with the group's probes exactly once each, three
  refusals that run nothing and clear the task's previous verdict, and a failing run whose ordinary failures still run
  the group's remaining probes. The shared fixture first produces one real passing verdict, before any case runs. Each
  refusal copies that seed and removes its own marker log, so neither a timed-out success case nor a prior refusal that
  wrongly ran can become another case's precondition. The success case still runs and verifies the real executor
  independently. Drivers run the built production Node executor, supplied by the test target's build dependency, rather
  than starting a native TypeScript compiler for every case inside the shard's progress bound. Each case settles its
  owned processes before the next case starts; the fixture is removed only after the final settlement.
- A sharded crate can name its slow tests with their measured milliseconds in
  `<cargo-workspace>/.config/nextest-timings.json` (`{ "<crate>": { "<test path>": <ms> } }`). Those tests leave the
  hash: the crate's exception shards run them, dealt longest first onto the shard with the least time so far, and its
  ordinary shards hash only what the manifest does not name. The last exception shard also runs the exceptional tests
  the manifest does not name, so the targets stay an exact partition however stale the manifest is: a renamed test
  selects nothing and a new slow test is hashed until the next refresh. A hash spreads many short tests evenly but drops
  a few long ones wherever their names fall: one cowshed-core gate's eight hash shards held 83 to 276 s of test time
  around a 168 s mean, because its 51, 38 and 18 s tests shared buckets; dealt by time, the same reports put at most 101
  s on any of the crate's sixteen targets. `smoo-nx-nextest-timings <crate> <report.xml>...`, run from the cargo
  workspace root, rewrites one crate's entry from the JUnit reports bounded-exec keeps for the crate's targets
  (`.nx/workspace-data/bounded-exec/<project>%3A<target>/report.xml`), naming each test of at least 3 s. The manifest
  may time only a member that declares `shards`, by test paths a `test(=…)` filter matches literally; anything else
  fails graph construction.
- A repository's serial test groups each run in one runner, `cargo-test-group-<group>`, owned by the cargo workspace
  root. A group is declared once, in `<cargo-workspace>/.config/nextest.toml`: a `[test-groups.<group>]` table with
  `max-threads = 1`, and default-profile overrides that name it with `test-group` and
  `platform = 'cfg(target_os="macos")'`. The runner's filter is the union of those overrides, so the runner and the
  per-crate exclusions cannot drift; every crate piece excludes it with `not (…)`, so each test is selected by exactly
  one target. The runner is not inferred off macOS, where nextest applies the group nowhere and no piece excludes its
  tests. It is a `bounded-exec` run of the group's selection under the same progress bound as every test target, and
  asks for one CPU token, matching the group's one runnable test process instead of holding tokens it cannot use. The
  run carries `--no-fail-fast`: an ordinary test failure does not stop the group's remaining tests, and a failed verdict
  lists the failed ones. It carries `--no-tests=fail`, so a filter that selects no test fails the group. Ignored tests
  keep their explicit lane. A crate named `group-*` is refused, since its runner name would collide. A repository's
  serial group may measure each test's code time against a class with a nextest run-wrapper from the plugin's source
  (`src/nextest-code-bound.ts`), which warns of a test over its class and never fails or kills it; the group's target
  hashes that file as an input, so changing it reruns the group (`specs/cowshed/08_testing.md`, "Integration tests (real
  substrate)").
- `cargo-test` is the ordinary suite alone: it depends on the crate pieces and never on a serial group, so a run of it
  never reaches a group's real-image tests. The inferred `test` of the cargo workspace root and of every project that
  owns crates depends on `cargo-test` alone. Explicit repository config owns host coverage: this repository's root
  `host-e2e` depends on both real-APFS groups and on cowshed's `host-napi-test`, and `gate` depends on `host-e2e` plus
  every project's `lint`, `test` and `build`. `nx run-many -t gate` therefore covers the host boundary without pulling
  it into ordinary `test`; each proof replays from cache unless its own inputs changed.
- A group's runner hashes only the crates its filter can select tests from, with everything they link, every member
  manifest and the repository's nextest config, so a change to an unrelated crate leaves it cached. The filter is read
  as nextest reads it (its precedence, blanks and predicate arguments; `filterScope`): a plain `package(<name>)` or
  `package(=<name>)` bounds a clause to that package, `and`, `&` and `-` keep the narrower side or the left side, and
  `or`, `|` and `+` take every clause. Anything that bounds nothing scopes the group to every member, as the test build
  is hashed: a clause with no package, a glob, substring or regex name, `not`, `deps` or `rdeps`, an argument with a
  backslash or a comma, a filter nextest refuses, or packages that exclude each other. A scope that names a package
  which is not a member of the Cargo workspace is refused when the graph is built.
- Inference orders nothing between two serial groups: each is serial only within its own runner. A repository that needs
  two never concurrent states the edge as explicit target config, `"dependsOn": ["...", "cargo-test-group-<other>"]`
  under `nx.json` `targetDefaults` or the owning project's `nx.targets`, and Nx starts the later group once the earlier
  one has finished. Explicit target declarations are not platform-conditional: dependency-only target nodes and their
  ordering edges remain off macOS even though no executable group runner is inferred. The ordinary `test` and
  `cargo-test` aggregates must still reach neither group.
- Canonical `napi` package metadata provides a host `cargo-napi` target (only when no configured triple is the host's
  own platform) and named release targets for each configured triple. macOS triples run `napi build` with the host's
  toolchain, because a macOS addon needs Apple's SDK, which zig does not carry; the napi CLI also writes the platform
  `.d.ts`.
- Linux artifacts reference no build-host path. N-API addons link glibc 2.17 symbol versions and carry no RUNPATH;
  binaries a package builds for Linux, such as a CLI, build the same way. Both are built by devenv's zig through
  cargo-zigbuild, with the same command on every host. Each Linux triple's `napi-<arch>-linux` target runs the
  `@smoothbricks/nx-plugin:cargo-zigbuild` executor with `--target <triple>.2.17`, and the executor copies the cdylib to
  `dist/native/linux-<arch>-gnu/<binaryName>.linux-<arch>-gnu.node` itself: the napi CLI cannot carry the glibc suffix,
  since it looks for the artifact under `target/<triple>.2.17/`. A package-local `cli-<arch>-linux` uses the same
  executor with `bin` set; a static CLI targets `<arch>-unknown-linux-musl`. The executor runs `cargo-zigbuild`
  directly, removes any compiler or linker the shell names for its triple (a Linux shell pins its host compiler for
  `x86_64-unknown-linux-gnu`), and reads the artifact path from cargo's JSON messages. zig and cargo-zigbuild come from
  the managed devenv module, and so does the whole Linux rust-std set, in every shell on every host.
- `build` is inferred only when the project has at least one concrete build target to run, such as inferred `tsc-js`, a
  package-local target like `tsdown-js`, or `cargo-wasm` from this plugin. It depends on output-family wildcard targets:
  `*-js`, `*-web`, `*-html`, `*-css`, `*-ios`, `*-android`, `*-native`, `*-napi`, `*-bun`, and `*-wasm`.

### Dependency output lanes

Compiler targets depend on `^*-js`, not `^build`. The caret asks Nx for every matching JavaScript output target on
project dependencies; it does not directly select their Wasm, N-API, native, web, or aggregate `build` targets. This
keeps a declaration or JavaScript compile from paying for unrelated platform artifacts merely because a dependency
package publishes them.

The selected JavaScript target retains its own `dependsOn` edges. A platform artifact that is genuinely required to
produce that JavaScript therefore still participates transitively:

```text
consumer:tsc-js
└─ dependency:bundle-js
   └─ dependency:cargo-wasm
```

A wildcard without a caret selects the current project instead. For example, a workspace may add `*-wasm` to its
`tsc-js` target default when the current package's generated Wasm module must exist during compilation. The plugin makes
this local relationship explicit for inferred `tsc-js` targets that also have inferred `cargo-wasm`. Package-managed
JavaScript targets with another platform prerequisite must likewise declare that local edge themselves.

A self-hosted workspace that owns the plugin's `@smoothbricks/procinfo` dependency builds its `napi-native` producer
before every `bounded-exec` task with an idle bound: its pre-expiry hang snapshot reads the runner's tree through
procinfo on both platforms, and on Darwin Node's awake clock (`awakeTimeMs`) is procinfo's too
(specs/cowshed/08_testing.md, "Integration tests (real substrate)"). On Linux it builds it before every bounded task,
whose leaf's peak waiter walks the tree through procinfo's `childPids`. On both Darwin and Linux it also builds it
before a bounded task that runs as an mbx Cargo leaf: `cargo test`, `cargo nextest run` without `--binaries-metadata` or
`--archive-file`, or `cargo mutants`, as the executor classifies the command in the declaration, inference, or any
configuration. Only those leaves read mbx's activity report and its waiters' native lineage (`processLineages`;
specs/cowshed/11_shell.md, "Cargo test-runner boundaries"; what it reads is in
[specs/procinfo/01_procinfo.md](../../specs/procinfo/01_procinfo.md)). Neither reading changes a passing run, so no
bounded target keys these bytes for those reads (Bounded exec key, below); a command that itself reads a producer's
output depends on that producer and keys its output, as cowshed's Cargo runners do for the `dist/ts` entry and host
addon their Node embedder loads (`nx.json` `targetDefaults`). Native tool discovery resolves the local owner from the
linked package manifest, not a repository path or project-name alias; an installed consumer takes no local producer edge
because its package ships the addon. The plugin compiles against procinfo's ordinary `dist/ts` through the normal
package edge: procinfo's `build` is `["^build", "tsc-js"]`, with no native producer in its JavaScript build, so that
edge is acyclic and nothing excludes it from caret builds. The plugin's compile and typecheck targets take no producer
of their own and never the addon. Declarations that replace `dependsOn` keep the inferred preconditions with Nx’s
`"..."` token. When a declaration changes an inferred executor to bounded-exec, its compatible inferred base contains
only these runtime prerequisites; the incompatible executor’s command and inputs do not leak across the normal Nx
override. The canonical dependency-free `release-check` is the exception: it judges already assembled shipping artifacts
and verifies the addon is present, without compiling at runtime or disabling the observer (specs/cowshed/06_cli.md,
`release-check`).

A target of a napi package whose run sets `NAPI_DEBUG_ADDON=1`, in its declaration or inference, loads the package's
dev-profile addon from `napi-debug`'s `.cache/native-debug`: it depends on `napi-debug` and keys
`{dependentTasksOutputFiles: "**/*.node", transitive: false}`.

<a id="smoo/nx-plugin!n/debug-addon-staging"></a>When the package declares this host's platform addon, `napi-debug`
copies that producer's development `.node` to `.cache/native-debug` as a separate file. It keys only on the selected
producer's addon bytes, never on its receipt, declarations or Cargo sources, and never depends on a release build.
Without a declared host platform addon, `napi-debug` builds its own addon as before.

<a id="smoo/nx-plugin!n/executor-build-edge"></a>A self-hosted workspace that owns this plugin's package also orders
**every target that runs one of the plugin's executors**, in every project but the plugin, after the plugin's own
`build`. An executor is a file that build writes (`dist/executors/<name>/executor.js`), so a task that starts before it
ends loads the dist a previous build left, which lacks an executor the plugin gained since: a checkout restored from a
cache that predated `cargo-zigbuild` failed `Could not resolve "./dist/executors/cargo-zigbuild/executor.js"` on
`cli-x64-linux` while `nx-plugin:build` was still restoring it. The edge is one rule, inferred for declared and inferred
targets alike (`{ "projects": ["<the plugin's project>"], "target": "build" }`), never written per executor or per
target. Three things take none: the executors the plugin's own build runs (`typescript-emit` and `scriptc-native`, which
load from the dist an earlier build left, so waiting for that build would be a cycle), the plugin's own targets (its
graph orders them), and the canonical dependency-free `release-check`. An installed plugin ships its executors built, so
a consumer takes no edge. Declarations that replace `dependsOn` keep it with Nx's `"..."` token. N-API binaries are not
prerequisites of TypeScript declaration emission, so compiler targets do not pull them in by default. Aggregate `build`
remains the package-completeness boundary and includes every published local output family.

Do not use colon-style Nx target names such as `build:wasm` or `lint:fix`. Nx CLI syntax already uses colons for
`project:target:configuration`, so colon target names are hard to read, easy to confuse with configurations, and awkward
to expose through package scripts. Package scripts may still use names like `build:wasm`; they should delegate to a real
target such as `nx run pkg:cargo-wasm`.

There is no Nx `lint:fix` target; repository formatting is handled by the root `lint:fix` script.

`typecheck-tests` and `typecheck-tests:watch` are inferred only when `tsconfig.test.json` exists. Test typechecking must
not emit `dist-test`. `tsconfig.lib.json` and `tsconfig.test.json` must resolve disjoint file sets; graph inference
refuses any file included by both configs (`src/test-suite-tracer.ts` is test-only and excluded from
`tsconfig.lib.json`). `test-watch` is continuous and depends on `typecheck-tests` before entering Bun or Vitest watch
mode. Smoo validation creates/requires this config for test runners that do not typecheck test files by default.

`tsconfig.test.json` is not a TypeScript build-mode project. It should reference library tsconfigs it needs to typecheck
against, but the package root `tsconfig.json` should not reference `./tsconfig.test.json`. Nx runs test typechecking
through the inferred `typecheck-tests` target, not through `tsc --build`.

## Ensure a Target Before Executing Its Binary

`ensureBuilt` checks a target and its task dependencies against Nx's local cache and the daemon's recorded output
hashes. A full hit returns without running tasks or printing output. A miss runs the task graph through Nx's in-process
runner with streaming output; only a workspace with the daemon disabled falls back to its checkout-local `nx` CLI.

An `nx:noop` task, including a command-less target that Nx normalizes to one, runs nothing and so needs no cache record:
the tasks it aggregates answer in its place, and any outputs it declares are verified like every other task's. Any other
uncacheable task is a miss on every call, because only running it can say whether its side effects are current.

The probe and runner use the workspace's installed Nx and its normal cache configuration. A build performed by the Nx
CLI can satisfy the next wrapper invocation without re-executing tasks; uncached current inputs go through Nx's runner.
Both invocations must use the same cache location. Relative `NX_CACHE_DIRECTORY` and `NX_WORKSPACE_DATA_DIRECTORY`
values resolve against the Nx workspace root, so they remain checkout-local when inherited by another shell. Absolute
paths remain caller-controlled, including deliberately shared CI locations; an absolute path inherited from another
checkout does not become local merely because the working directory changed.

Before hashing, it compares a fresh native workspace snapshot with the daemon's file table and sends writes the watcher
has not delivered. It can reuse the exact previously awaited daemon graph only through a witness in the same Nx
workspace-data directory: filesystem-to-daemon reconciliation, an awaited authoritative graph generation, and identical
pre/post native file hashes and membership establish the witness. Every new or changed node is rehashed through Nx,
using device, inode, mode, length and nanosecond modification/change times to reject the native archive's whole-second
mtime ambiguity. The witness also binds the environment and installed Nx/configured plugin package resolution and owned
dependency-module/file closure (physical targets, aliases, package manifests and public outputs), plus the
workspace-resolved TypeScript analyzer. A package-declared dist directory link is proved by its physical tree, including
every node and the link itself; unreadable required module bytes fail loudly. Unknown plugin input contracts, unresolved
required packages, directory links whose external graph inputs are unproved, missing or unreadable witnesses, and any
mismatch require the authoritative graph RPC. An RPC need not publish a replacement witness when its required pre/post
evidence is unavailable or changed. No cache-file age or existence decides currentness. Workspace file membership,
nx.json, project/package manifests and lockfiles have no output exclusions; output writes can therefore refresh this
conservative graph witness too. Only Nx's current task hashes and matching artifacts decide whether anything runs: an
unrelated edit does not force cached-log replay, and an actual input edit cannot hit an old source snapshot. Argument
normalization, per-task environments and plugin pre/post hooks still run.

`ensureBuiltWithInputs` is the entry point for a caller that has already armed its Nx subscription. It passes the
validated file table and Nx's structured declared task plans to the observer before the normal cache probe or runner.
The build's prepared graph and native workspace context produce this view; the observer need not walk or hash the
workspace again. An additional target contributes to the observed plans only; the caller may defer execution when an
input set cannot be observed. Its stamp check reuses the workspace snapshot's read-time node identities to reject a
same-content move before composition. Accepting the observation does not bypass normal task hashing, cache or output
checks.

A local graph plugin can declare `options.graphInputContract` with `version: 1`, one explicit `kind` (`native-only`,
`tsconfig-extends` or `reference-scan`), `modules: [{ path, sha256 }]` and `packages: [name]`. Module paths are
workspace-relative and the first module is the configured entry. The literal SHA-256 values bind the audited
entry/helper import closure to that input contract; changing code cannot inherit its former proof, and checking a
declaration never rewrites its approval hashes. The installed `@smoothbricks/nx-plugin/graph-input-contract` factory
collects a read witness from the owning reader, not a second parser or a guessed file list. Pure native-only callbacks
need no outside-read trace, but still require their exact audited module and package-resolution closure.

The other kinds publish complete or unproved evidence in the existing Nx workspace-data directory as a byproduct of the
actual callback. A complete witness binds its contract, native file/hash/namespace identity before and after the
callback, read file/directory stamps, missing paths, physical package resolutions, tools and environment. TypeScript
extends and reference scans retain their existing results while recording the outside inputs they really read, including
Git configuration origins and relevant namespace inventories. Installed Nx owns daemon/worker environment normalization;
loader/preload settings are not silently dropped. A preload's own bytes are not its whole input, since it can load more
code and read more files, so only an audited preload is bounded. A loader environment made only of preload clauses,
`--require <file>` or `--require=<file>` in `NODE_OPTIONS` and `--preload <file>` or `--preload=<file>` in
`BUN_OPTIONS`, whose every file's SHA-256 is in `AUDITED_PRELOADS`, is bounded, and each file is a witnessed read like
any other input. That set holds cowshed's port-0 preload alone, which every cowshed job loads. Any other preload, any
other text in those variables, and any `LD_PRELOAD` or `DYLD_INSERT_LIBRARIES` is an unknown loader. Missing or changed
declarations, missing traces, stale read evidence and unknown loaders, dynamic configuration or unbounded reads make the
proof unproved and require the ordinary authoritative graph RPC. A declared kind alone is never admission, and this
witness never replaces current Nx task hashing or artifact comparison.

The installed-package census expands each declared `files` set and relative export targets through that workspace's Nx
native output authority, always retaining the manifest, directory/alias namespace evidence and every resolution edge;
without a file declaration it conservatively retains the whole package tree.

**Every call censuses the installed closure again; only file bytes are reused.** Each census resolves every edge, lists
every directory and stats every node. A file takes its SHA-256 from the census the witness records (or, after the graph
RPC, from the same call's earlier census) only when its stamp (device, inode, mode, size, and mtime and ctime in
nanoseconds) is the one that census read and that census did not read it in the tick it changed in; the witness records
those unproven files beside the identity, which binds what was read and never what was reused. Any write moves a file's
ctime to the tick it happens in, so a file written since, one the recorded census lacks, and one it recorded unproven
are read again. The key is the stamp and not a cheaper installation generation (a resolution, a manifest, an install
marker): a rebuild of a developer-linked package, this plugin's own `dist`, rewrites its files in place and moves none
of those. Measured on a 23,789-node closure (21,069 files): a census that reads every file takes 5–9 s on a loaded host,
its lstat pass alone 1.3–1.8 s.

Ancestor directories bind device/inode/type/mode path identity; files and symlinks retain their full stamps, and a
directory is upgraded to a full nanosecond node/namespace stamp when its membership is actually read.

**A stamp read in the tick its node changed in is unproven, not unchanged.** A filesystem dates a change by the kernel's
clock. On Linux, on a filesystem without fine-grained timestamps such as ZFS, that clock moves once a jiffy: 1 ms at
`CONFIG_HZ=1000`, as on CI's runner, and 10 ms at `CONFIG_HZ=100`, the slowest. A same-size rewrite in the tick a stamp
was read in leaves every field of that stamp as it was. So a census reads the clock before its first stat, and records a
node whose later of ctime and mtime is within 10 ms of that time with `:unproven` appended to its full stamp (preserving
the captured `ctime` so a reader can distinguish an unchanged same-tick capture from an actual `ctime` change), which no
later read equals. This is git's racily clean rule (`Documentation/technical/racy-git.txt`), and the Nx archive repair
below applies it to Nx's own file hashes. Node can read neither the jiffy nor a filesystem's granularity, and a shorter
window reopens the gap on a slower kernel, so the window is the slowest tick and is not an option. A reader that meets
an unchanged unproven stamp re-reads the node against its recorded bytes, link text or membership; one that holds
nothing to re-read it against counts it moved. The local plugin modules, which hash every byte on every read, record
their stamps as read. So does a workspace capture's own stability check, which compares the stamps it read: only the
capture after it distrusts them. The installed-package census records its stamps as read too, since its identity binds
what it read, and names beside them the files it read in their change tick, which the census that takes its hashes reads
again.

A physically missing required factory after the clean cutover is an invalid installation and fails loudly; it is not a
proof miss that can fall back to the graph RPC. Consumers adopt the normal static import only after the public producer
is available.

The daemon's output records are lossy: they are held in memory, tracked per collapsed directory, and erased by writes it
processes more than two seconds late — including, on a busy daemon, a restore's own writes. When it cannot vouch for a
task's outputs, the working tree is compared with Nx's local cache artifact for that exact task hash, entry by entry as
Nx's restore expands them: each entry must be reachable through real directories and hold the same node types, symlink
text (never followed), file permission bits and bytes. A tree the restore would leave unchanged is a hit, and the
daemon's record is re-armed as Nx's runner does after a restore. A missing or empty artifact, any difference, a read
error, or a write observed during the comparison is a miss.

A successful byte comparison may retain a cache-bound node inventory in that same Nx workspace-data directory. It binds
the exact task hashes, declared outputs and artifact paths to every compared working-tree/cache node and both sets of
real parent directories. Reuse requires the same device, inode, type/permission mode, length and nanosecond mtime/ctime
for all those nodes, and a node the comparison read in the tick it changed in is recorded unproven, so the next
comparison is a full one. It is evidence of the same previously compared bytes, never source identity or an mtime
freshness rule. Missing/unreadable evidence or moved nodes require a full comparison; mutations to either the cache or
working tree, parent symlink replacement, and directory membership changes cannot borrow an old equality verdict.

`probeBuilt({ target, cwd })` is the distinct typed read-only product operation. Its `hit` is an actual published
`EnsureBuiltReceipt`, not a cache hit re-probed under the consumer's environment. The producer opts into publication in
its own Nx plugin options as
`producerReceipts: { targets: ["lmao:rust-dist", "lmao:cargo-wasm:production", "lmao:cargo-thread-ffi"] }`, naming every
target a consumer's snapshot declaration names. The pre-task hook uses Nx's supplied project/task graphs and captures
only configured roots scheduled in that invocation, including roots reached as dependencies. An invocation that runs
none performs no source or tool census; a read-only wrapper probe likewise executes no producer tasks. Selected roots
share one Git/tracked-source acquisition, with each root's precise public-output exclusions kept separate. The hook
captures the committed HEAD/tree and tracked-source/tool basis; the post-task hook uses Nx's actual successful
`TaskResults`, hashes/hash details, argv and start/end times, including successful uncacheable prerequisites, and
atomically publishes the receipt in that checkout's `.cache/producer-receipts`. That is its source tree, not Nx's
workspace-data: under cowshed workspace-data is build state on the checkout's build volume, which a consumer's read
grant of the provider checkout does not reach, so the consumer could not read the receipt it validates. The directory
ignores itself with a `.gitignore` of `*`, so no checkout tracks a record and Nx never hashes one. A missing receipt
refuses naming the path it was looked for at; a receipt the consumer cannot read refuses with the read error (EPERM
under a sandbox). Disabled publication performs no source prepass, so an ordinary consumer CLI pays none of that
producer work. No file permission, path, daemon state or cached row can invent a completion receipt. Nx takes one
pre/post task-hook pair per plugin, so the plugin's pair runs the controller's `COWSHED_NX_TASK_RECEIPT_ID` task-results
hint first and these producer hooks second, each with the same options and run context and neither reading the other's
output.

The receipt binds the selected target, basis commit SHA and committed tree SHA, actual argv, declared producer
environment identity and bound tool/module inputs, independent product output SHA-256, measured wall time, and an
explicit clean tracked-tree assertion. It includes every completed required task's Nx identity and every Nx-expanded
public output. Files carry SHA-256; symlinks carry text and mode without following them; directories carry mode, ordered
membership and child-census digest, including empty directories. The producer source/tool/output witnesses must stay
stable through publication, and every refusal that one moved names the first nodes that did. A source, tool or output
node the census read in the tick it changed in, as a task's last writes are, is recorded `:unproven` and — when all six
stat fields including `ctime` are still identical — is re-read and compared with its recorded bytes, link text or
membership. Any actual `ctime` change on an executed tool file or symlink during execution or validation refuses,
because without an OS-level generation pin an in-place rewrite+restore of bytes and mtime or an original-inode
move-aside/restore swap is indistinguishable from a same-mode `chmod` (a settled same-mode `chmod` before read-only
validation still re-reads bytes/mode and keeps the hit, and during read-only graph installation census a `ctime`-only
move is re-hashed). A directory whose size or mtime moved while its device, inode and mode stayed is compared with its
recorded membership only for demonstrated scratch directories (`node_modules` and filtered publication roots outside
expanded roots). The membership a receipt records of a `node_modules` leaves out the patched Nx daemon's macOS watcher
probe, `nx-watch-probe-<pid>-<n>` (`patches/README.md`, "A stopped watcher stream is never served from") and
`node_modules/.cache`. The command's stdout/stderr digest is not a product digest. The bound tool/module inputs are the
installed closures of Nx, this plugin, TypeScript and local graph plugins, and the producer executables. A task's npm
external inputs (`AllExternalDependencies` and the npm nodes of its project's dependency closure) are Nx's lockfile
identities: the task's hash details and the committed `bun.lock` bind them, and no installed closure is resolved for
them, since under Bun's isolated linker most of them do not resolve from the task's project.

For an invocation with selected producers, the pre-task hook stats every node of that installed closure, and that is
what lets it skip reading bytes. The census is a function of the nodes' stamps (device, inode, mode, size, and mtime and
ctime in nanoseconds), not of the moment it runs: the hook records the census it took in Nx's workspace-data
(`producer-installation-census.json`, a hash source, never a proof), and the next run takes the hash of every file whose
stamp has not moved and that the record did not read in the tick it changed in. An unchanged closure reads no file
bytes; a developer-linked package whose `dist` a rebuild rewrites in place, with no lockfile or `node_modules` change,
moves those files' ctimes and they are read again. No cheaper generation (a lockfile, a manifest, an install marker)
keys it, since such a rebuild moves none of those. The tool's nodes take the hash the census read instead of reading
each file a second time: a write landing between two reads could make them disagree. Nor does the census take a stat
pass of its own to prove itself: the tool's nodes stat each of its nodes again, a file whose stamp moved since the
census read it is read again, and the capture's stability check refuses a tool node that moves before publication. For a
consumer that links this plugin from a checkout (about 28,000 closure nodes) the hook took 9-17 s of synchronous I/O on
the plugin worker before, with every file read twice, and 6-9 s after, almost all of it stats; on a host whose
disk-image layer is saturated the reads ran for minutes, while the worker's event loop could neither answer Nx nor reap
its exited children. The hook's phases are performance measures (`producerReceipts:source`, once per selected
invocation, `producerReceipts:tools`, `producerReceipts:census`), which Nx reports under `NX_PERF_LOGGING=true`.

Validity compares the committed tree, not the current HEAD spelling. An empty commit with an identical tree keeps the
receipt valid and its original basis SHA unchanged; the consumer never rewrites that provenance. A genuinely changed
tree invalidates the receipt. Multi-target consumers require one tree and retain each producer's actual basis.

The consumer validates this stored receipt against its declared target, committed-tree/configuration identity, declared
environment/tool inputs and actual output census. It never re-hashes the provider's task graph in its own environment.
Its read of the recorded tools must stay stable through that census on the same terms as the producer's: an unchanged
`:unproven` same-tick node is re-read and compared with the receipt, while an actual `ctime` change or inode move during
validation refuses and names the nodes that moved. During that validation, a tool file whose current stamp equals the
proven stamp recorded in the receipt takes its SHA-256 from the receipt by the producer's rule, while any moved or
unproven node is re-read (so a settled same-mode `chmod` before validation still verifies bytes/mode and keeps the hit).
A valid receipt is the hit. A missing, mismatched, stale or unbound receipt requires the authoritative graph RPC, then a
loud miss/refusal without running a target or writing provider outputs. That RPC goes only to a daemon already serving
the provider: the probe never starts one, since a start writes the provider's workspace data and a sandboxed consumer
may only read its provider, so with none serving the refusal names `no-daemon`. A managed consumer requires the
installed `probeBuilt` operation and the complete producer-receipt contract; an old receipt lacking it refuses, never
falls back to `ensureBuilt` or a producer writer. `ensureBuilt` remains the normal build/stream operation with its
existing hit/built/failed results and Nx's current source/cache/artifact verdict.

**A refusal never replaces a receipt.** A run whose products the hooks cannot prove publishes a refusal instead: its
detail, in its own `producer-refusal-<sha>.json` beside `producer-receipt-<sha>.json`. A refusal says only that this run
could not prove something; it is no evidence about the products an earlier run proved, and overwriting that run's
receipt would destroy the evidence a consumer can still check. So a receipt stays until a later receipt replaces it, and
the consumer validates it on its own evidence as above: one that still validates is the hit, whatever a later run
refused. A miss names the latest refusal in its detail, and a published receipt removes the refusal it answers. The
hooks read git under the repository's own configuration (`GIT_CONFIG_GLOBAL=/dev/null`, `GIT_CONFIG_NOSYSTEM=1`): Nx
runs them in the workspace's Nx daemon, which runs inside the cowshed sandbox under a host client's `HOME`, and the
sandbox denies the operator's global git configuration (specs/cowshed/04_sandbox.md, the runtime-input contract).

A FILE-only source plan does not perform a redundant installation census for absent runtime recipes; the complete
producer tool/module and output SHA evidence is still captured and independently revalidated on every product probe. A
plan with runtime recipes takes its installation census with the graph witness's census (`ensure-built-graph.json`,
which the same probe wrote) as its hash source, as the graph reuse does: an unchanged closure reads no file bytes, where
every probe once re-read all of Nx, this plugin and TypeScript (about 21,000 files), minutes of reads on a loaded host.

A declared target names `cargoToolchain` for its toolchain identity and spells no version command of its own: a bare
`rustc -vV` through the wrapper is no generator recipe, so a receipt target whose task graph reaches one is refused as
an unbounded runtime source closure. `ensure-built-receipt.test.ts` judges this repository's receipt targets on its own
graph.

A tracked public output stays in the source basis while it holds HEAD's bytes, so a later task can read it as a FILE
input: the `cowshed-napi` test fixture reads the corpus `cowshed:wire-fixtures` regenerates, a tracked file that is
both. Only its stamp is the run's to move (a cache restore or a regeneration moves it). A run that leaves it other bytes
refuses the receipt, and one that differs from HEAD when the run starts binds no input, so a task that reads it is
unbound.

Git source provenance is the committed tree and the producer's clean tracked source basis, not an unrelated untracked
user file in its working directory. An actual FILE input outside HEAD, a modified tracked input, changed membership,
opaque custom/native input proof or genuinely unbounded runtime source cannot be signed. Bounded runtime/env identity is
explicitly labelled `nx-task-hash-only`; the existing generator-owned version recipes still require their declared
cwd/toolchain FILE pins and proved installed closure. Public outputs are excluded precisely from source stability, never
with broad exclusions that can hide manifests or configuration. A caller probing multiple targets requires the same
provider committed-tree identity, retaining each original producer basis, before publishing its sealed snapshot. A
caller from another workspace never lends its socket, database or cache overrides to the provider. Inside a managed
shell (`DEVENV_RUNTIME`), `ensureBuilt` asks the packaged `nx-socket-dir.sh` owner for the provider's binding. A cowshed
workspace root gets its verified runtime link; the owner refuses one its `.cowshed/env` names no link for, or whose link
leads elsewhere. Any other root gets its canonical checkout spelling under that shell runtime. Outside a managed shell,
Nx retains its normal defaults. A socket-owner refusal returns `disposition: 'failed'` with
`reason.kind: 'workspace-socket'`, the selected `taskId`, `workspaceRoot` and operational `detail`, before any task or
daemon client starts. The owner's actual exit or signal is preserved; the wrapper must not report that the target ran.

```typescript
import { ensureBuilt } from '@smoothbricks/nx-plugin/ensure-built';

const result = await ensureBuilt({ target: 'my-cli:build', cwd: workspaceRoot });
if (result.disposition === 'failed') {
  if (result.signal !== null) {
    process.kill(process.pid, result.signal);
  }
  process.exit(result.exitCode);
}
```

The packaged `smoo-nx-exec` wrapper performs the build check and then replaces itself with the binary:

```bash
smoo-nx-exec my-cli:build -- ./packages/my-cli/dist/my-cli argument
```

It is deliberately not `nx run <target> && exec`:

- An unchanged witnessed graph avoids graph reconstruction/transfer; current task hashing, daemon file/output probes and
  local cache reads remain. This is not a measured end-to-end latency guarantee and does not start an Nx CLI.
- A hit is silent. `nx run` replays the cached log and prints its `[local cache]` banner, which a CLI wrapper must not
  print.
- It execs the binary, preserving its argv, exit status, and signals. `nx run` has no notion of handing the process over
  to another binary.
- A miss runs the target through the workspace's `nx` CLI with the child's stdout on stderr, so stdout carries only the
  binary's output (`wrapper | jq` works). Nx's pseudo-terminal writes task output straight to file descriptor 1, which
  only a child process can redirect.

Pass `--workspace-root <dir>` before `--` when invoking the wrapper outside the workspace. The binary path resolves
against the caller's current directory.

Nx state belongs to one workspace. The wrapper's own Nx is the one `NX_WORKSPACE_ROOT_PATH` names, else the nearest
`nx.json` above the current directory. When that is not the requested root, `NX_SOCKET_DIR`, `NX_DAEMON_SOCKET_DIR`,
`NX_WORKSPACE_DATA_DIRECTORY` and `NX_CACHE_DIRECTORY` are not passed on, so the root's daemon, task database and cache
stay its own instead of landing on the socket and database of the workspace that exported them. The managed shell and
Cowshed supervisor publish `NX_WORKSPACE_ROOT_PATH` beside those overrides, so a child entering a scratch root still
knows which workspace owns its inherited state. Without a managed owner, the wrapper derives the root from cwd.

Without `--` and a binary, the wrapper only makes the target current and exits 0, or with the failed run's status:

```bash
smoo-nx-exec my-cli:build --workspace-root "$root"
```

A hit prints nothing, where `nx run` would replay every task's cached log. A miss prints Nx's run of the target on
stderr.

## Nx 24.1.1 Runtime Patch

The repository installs Nx 24.1.1 as an ordinary Bun `patchedDependencies` entry: the root `package.json` lists
`nx@24.1.1` and applies [`patches/nx@24.1.1.patch`](../../patches/nx@24.1.1.patch) to the registry `nx` package. Bun
installs a patched package project-local under `node_modules/.bun/`, so the `nx` the repository runs is the patched one.

`@nx/js` 24.1.1 declares its `nx` peer upstream ([nrwl/nx#34087](https://github.com/nrwl/nx/issues/34087)), so no
`@nx/js` patch is carried any longer.

Native APFS fixtures install this same pinned package and patch offline into their own checkout, using Bun's local
cache, and report each installation's elapsed time. They do not borrow another checkout's `node_modules`: a patched
package's dependency links can traverse lexical `.bun` symlinks outside an explicit sandbox read grant even when the
resolved payload is granted. The workspace's own read authority covers those local links; only shared dependency
payloads receive additional bounded store grants. Grants are derived from the fixture's installed package namespace, not
the repository's different private patched namespace. Installation runs once per suite template, which fixtures clone.
Installer-restoration witnesses clone that real installed product into `packages/nx` of a distinct private developer
checkout, outside every consumer `node_modules`. Its root declares `workspaces: ["packages/nx"]` and the dependency
`nx: "workspace:*"`, following the ordinary in-repo workspace binding pattern. Pinned offline Bun produces that root's
lock and production namespace; no hand-made self alias substitutes for the install. The unchanged Nx CLI's global
resolution must resolve `nx/bin/nx.js` from that producer-owned checkout, not from `/private/tmp`. Ordinary pinned Bun
first generates this package's own lock offline with the existing `--lockfile-only` producer, then installs its
manifest-owned production dependencies offline into its own `node_modules`, without changing its manifest or maintained
program bytes. The fixture records the actual install, lock and product digests. The process launcher keeps `PWD` equal
to its actual `current_dir`, as the supervisor launcher does; the fixture observes Bun's real root before installation
and requires the lock at that root. Production mode implies a frozen lock and does not write a missing one, so a
production-only run is not lock-production evidence. Private lexical dependency aliases therefore stay inside the owned
developer checkout; reached namespaces and canonical shared targets use the same single closure traversal, bounded by
the exact caller-owned developer checkout and the actual shared store. Only reached package and namespace paths become
grants, never the whole checkout or `.bun` root. Traversal deduplicates exact package identities, not read-grant
prefixes: a covered local `@nx` scope can still contain a binding to the pinned native platform package in the shared
store. A normal Bun store entry is never presented as a developer binding. Local file providers are checkout-relative
directories that travel with the clone. Foreign-daemon retirement witnesses retain the daemon's own standalone root,
state and short socket throughout the landing; its actual produced record is only a nomination, and its owner performs
cleanup after the identity proof.

The Nx patch repairs upstream Nx runtime behavior, separately from this plugin's workspace-owner checks:

- **Task history uses the client's native database connection.** Task details and history must share that connection; a
  daemon can have frozen a different database namespace before a later client supplies workspace-data overrides. The
  patch removes the obsolete history RPCs and retains native errors, including post-run failures. See
  [upstream Nx #37268](https://github.com/nrwl/nx/pull/37268).
- **A raw-input query resolves only its requested task's plan.** Nx still builds the full dependency graph to plan
  dependent outputs, but does not walk every producer's own inputs and then discard those results. The plural inspector
  keeps its full-closure default. The installed-product regression compares all root input buckets and configurations
  against closure inspection and rejects the old all-plan selection. See
  [root-only raw-input inspection](../../patches/README.md#root-only-raw-input-inspection).
- **The daemon keeps graph plugin workers running.** Nx stops an isolated plugin worker after the last phase it has
  hooks for, which for a graph-only plugin is every graph; the daemon recomputes the graph on every tracked file change,
  so each change spawned and loaded every graph plugin's worker again (median 199 ms against 63 ms from edit to graph in
  a one-project fixture, 0.9–1.5 s per worker under a gate's load). On the daemon a worker with graph hooks now lives as
  long as the daemon; one-shot clients and task-only plugins keep the eager shutdown. See
  [upstream Nx #37271](https://github.com/nrwl/nx/pull/37271).
- **A task's dependencies do not depend on which other tasks the run asks for.** A target that depends on `^build`
  through a project with no `build` target gets a dummy task for it, and Nx flattens each dummy into the real tasks
  behind it except a dummy it believes sits in a cycle. `findCycles` reported every task on the depth-first path that
  first reached a cycle, and only the cycles reached before another traversal marked their tasks visited, so the answer
  followed the order of the graph's keys. In a workspace whose projects import each other, a shard requested alone
  (`nx run app:test-4`) and the same shard requested through its aggregate (`nx run-many -t test`) got different
  dependencies and, because `dependentTasksOutputFiles` keys on the dependency tasks' outputs, different hashes: a
  pre-run of one never hit the cache of the other. The patch answers with the tasks that lie on a cycle (Tarjan's
  strongly connected components), so a task's dependencies are a property of the graph behind it. Not yet proposed
  upstream: Nx `master` carries the same `findCycles`.
- **A target's output has one owner across clients of the checkout.** A per-project/target lease spans cache lookup and
  restore, execution, output publication, output-hash recording and cache capture. A producer replacing and retiring a
  directory cannot invalidate a concurrent cache walk, and same-hash clients cannot remove one another's artifact while
  publishing it. Waiting clients recheck the cache under ownership; independent targets retain concurrency. See
  [`patches/README.md` §Cross-client task output ownership](../../patches/README.md#cross-client-task-output-ownership)
  for the kernel lock, worker lifecycle and real-client regression.
- **A restored output is newer than the output it replaces.** Nx restores a cached output with `std::fs::copy`, which on
  macOS clones the file and keeps its timestamps, so a restored output carried the mtime it had when its cache entry was
  written. Build from input A, rebuild from B, return to A, and the restored A was older than the B output it replaced:
  every consumer that judges freshness by mtime (a Cargo build script's `rerun-if-changed`, make, a file watcher) kept
  what it built from B. The patch stamps each restored file with the time of the restore, as running the task would
  have: after `copyFilesFromCache` for a local hit, and after the native `applyRemoteCacheResults` for a remote hit,
  which untars the artifact with its stored mtimes and restores it with the same copy. Restoring one directory output of
  10,000 1 KiB files took a median 3.4 s for the native remove and copy and 0.79 s more for the stamp, on a machine at
  load average 70–120. Not yet proposed upstream.
- **A cache hit writes only the outputs that changed, and removes the outputs its entry lacks.** Nx's native restore
  removed each output and copied it whole, so a hit on outputs that already held the entry's bytes (a run on an input
  they do not depend on, an output edited and put back) gave every file a new inode and, with the stamp above, a new
  mtime, and every consumer judging freshness by either redid its work. It also copied only the outputs the entry held,
  so an output a run on other inputs wrote stayed beside the restored ones. The patched local restore
  (`restoreChangedOutputs` in `tasks-runner/cache.js`) keeps each output file whose size, mode and bytes match its
  cached copy and each link with the same target, removes what a cached directory lacks, hands the rest to the native
  copy output by output, and stamps only those. Every hit, remote included, removes an output its entry lacks. A remote
  hit still restores each output its artifact holds whole: the native call records the entry's size as the bytes it
  copies. `nx-cache-restore-mtime.test.ts` holds both. Not yet proposed upstream.
- **A workspace has one daemon, and a second one leaves it alone.** Every daemon overwrote `server-process.json` with
  its own pid, so two clients that each found no daemon started two, and the later one displaced the earlier. A client
  of the displaced daemon lost its socket mid-request (`EPIPE` on `RECORD_OUTPUTS_HASH_BATCH`) after the run had printed
  its summary. Under a configured `NX_SOCKET_DIR`, every daemon binds the same path, and closing a listening Unix socket
  unlinks its path. The displaced daemon's shutdown therefore removed its successor's socket, the next client found no
  daemon and started another, and one workspace saw a new daemon every five seconds. Before it does anything else, the
  patched daemon creates the record with link(2), which never replaces a file. If a live daemon of the same Nx version
  that serves the same root holds the record, the new one waits for that daemon to answer and then exits. A record whose
  holder is dead, runs another Nx version, or serves another root (a copied workspace) is replaced. A daemon whose
  socket, at the path it bound, has been removed or rebound exits within 20 ms, since no client can reach it. It leaves
  a path another daemon has bound alone, so that daemon's socket is not unlinked. A holder starts when it claims, so a
  live one that has not answered by the time its record is a minute old (a pid reused after a crash) is stale and
  replaced. On a filesystem without hard links the record is created exclusively instead. Not yet proposed upstream.
- **A run that throws part way through names the tasks it never finished.** The default tasks runner ends its life cycle
  in a `finally`, so the static summary also prints when the orchestrator throws mid-run. Nx 23.2.1 printed
  "Successfully ran" whenever no task had failed or stopped, and counted each task the run never reported as skipped: a
  focused `run-many` whose daemon socket died while recording output hashes printed success with "10 skipped", then
  `Error: write EPIPE`. Nx 24.0.3 prints success only when every discrete task was reported, as this repository's 23.2.1
  hunk did, and lists the others as not run "because their dependencies failed, --nx-bail=true, or their batch ended
  before reaching them". When no task failed, nothing skipped them, so the patch lists them under "Tasks the run ended
  without finishing" instead. Not yet proposed upstream.
- **Nx refuses an environment set up for another workspace.** A shell that moves into another checkout keeps the
  `NX_WORKSPACE_ROOT_PATH`, `NX_WORKSPACE_DATA_DIRECTORY`, `NX_CACHE_DIRECTORY` and `NX_SOCKET_DIR` of the workspace it
  was set up for, and Nx takes `NX_WORKSPACE_ROOT_PATH` verbatim as its root: `nx daemon --stop` run in the second
  checkout stopped the first one's daemon and deleted its socket directory. The `nx` CLI now finds the current
  directory's workspace by its `nx.json`, `nx` or `nx.bat` alone, ignoring the override, and refuses any command, before
  it reaches a daemon, socket or file, when one of those variables, `NX_DAEMON_SOCKET_DIR` or
  `NX_PROJECT_GRAPH_CACHE_DIRECTORY` names another workspace. The error names each such variable with its value and both
  workspaces, and says to run under the current workspace's own environment (`direnv exec <workspace> nx ...`).
  `NX_WORKSPACE_ROOT_PATH` names the directory it holds; a data, cache or socket directory belongs to the workspace
  whose root contains it, found by walking the directory's ancestors to a workspace marker (`nx.json`, `nx` or
  `nx.bat`). Workspaces are compared by the device and inode of their root directory, not by path, so every path to the
  current workspace is that workspace: a symlink, a bind mount or a firmlink. CI depends on it: `setup-devenv`
  bind-mounts the checkout at `/work/...` for devenv's evaluation cache, the environment names that mount, and the steps
  run in the checkout. Compared as resolved paths the two were different workspaces, and every `nx` of the job refused.
  A current directory inside no workspace is not refused. A directory outside every workspace, such as a socket
  directory under `/tmp`, is left unchecked: only the daemon behind it could say whose it is, and reaching that daemon
  is what the check prevents. The daemon, plugin workers and tasks do not start through the CLI and are not checked; an
  `nx` a task runs from a project directory resolves to the task's own workspace and passes. A cache or data directory
  that several checkouts share on purpose has to lie outside every workspace, or it is refused. Not yet proposed
  upstream.
- **An idle daemon releases its workers after five minutes.** The patched `SERVER_INACTIVITY_TIMEOUT_MS` is 300000 ms,
  not stock Nx's three hours. Normal requests and watched source changes reset that timer; an open request connection,
  file watcher or graph listener retains the daemon even when silent. The last request connection's close starts a fresh
  five-minute idle interval. Cowshed's existing usage-aware keeper remains authoritative for sheds whose tree changes
  without a job, session or task-database holder. No daemon is disabled and the next normal client starts one again. The
  non-default, uncached host proof is `bun nx run tooling:nx-daemon-idle-proof` from the checkout root. Its declared
  compile dependency emits the Typia-transformed product before Bun runs it. The proof gives the daemon a resident
  plugin worker that asks it for files, holds a real silent client beyond five minutes, disconnects, and records the
  kernel and daemon-log evidence of the next five-minute departure, workers included. It stays outside the bounded Bun
  shards; their fast regression checks the actual installed policy export.
- **A plugin worker is its daemon's client only while it waits on a reply.** A plugin's `globWithWorkspaceContext`,
  `hashWithWorkspaceContext` and the other workspace-context reads run through the worker's own daemon client, which
  kept its connection open after the reply. The daemon keeps a worker with graph hooks for as long as it lives (above),
  and that open connection retained the daemon, so neither ever reached the idle stop: on 2026-10-17 the 72 shed daemon
  logs held 573 stops and not one `Server stopped because: "300000ms of inactivity"`, and every daemon a host client
  started stayed behind as a `ppid 1` process until something signalled it. In a plugin worker the client now drops its
  connection once its request queue drains, and the daemon is unchanged. The client also ignores the close of a
  connection it already dropped, which stock Nx let reset whichever request was current. A bounded regression runs a
  real daemon whose resident worker globs through it and requires zero open connections after the only client exits.
  Stock Nx keeps a worker until its last registered phase, so a plugin with task hooks keeps the same connection open
  there after a graph-only request; this hunk does not retire with the worker-retention hunk.
- **The daemon is its own client only while it waits on a reply.** Code the daemon runs, such as a sync generator, that
  reaches Nx through another copy of the nx package finds no graph in that copy's project graph module, so it asks the
  daemon over the daemon's own socket, and that client kept the connection after the reply. Measured 2026-10-22: two
  shed daemons that ran `@smoothbricks/nx-plugin:managed-files` from a plugin linked outside the shed each held one
  socket pair to itself, logged one open connection with no client left, reset their idle timer every five minutes for
  half an hour until they were signalled by hand, and kept seven plugin workers each. The rule that releases a worker's
  connection once its request queue drains now covers the daemon process too. A bounded regression runs a real daemon
  whose global sync generator globs through the daemon's own client and requires zero open connections once the
  generator finishes.
- **A daemon whose workspace has gone stops.** Once every file of a workspace is deleted under a running daemon, as when
  a checkout is removed or unmounted before its daemon is stopped, Nx 23.2.1's native file worker read the empty file
  map as one it had not filled yet and waited on its condition variable for files (`FilesWorker::get_files`): the next
  glob blocked the daemon's only thread for good, where no SIGTERM handler runs. Nx 24's file state waits only while a
  scan runs (`FileState::wait_ready`). The daemon still stops itself when the workspace's `nx.json` is gone: a workspace
  without it is no Nx workspace, and its client already runs without a daemon. It checks on every applied watcher batch
  before recomputing from it, on every request and on the 5 s safety poll. A bounded regression deletes every tracked
  file under a real daemon and requires it to exit with that reason.
- **The daemon stops for an ignore file only when its watch's rules may be stale.** Nx 23.2.1's daemon stopped itself on
  every watcher event for a `.gitignore` or `.nxignore`, whatever the file then held. A rewrite with the same bytes (a
  checkout, a formatter) reports one, and the stop destroys every client socket at once, so a file-watcher client lost
  the notification of the batch that carried the event, and a watcher waiting to judge an edit in that batch waited
  forever. Nx 24 stops only for an ignore file in its content-filtered batches, but its watch reads the ignore files
  once, as it starts and before its scan, so a file rewritten between the two is in no batch and the watch keeps the old
  rules. The patch keeps the content hash of each ignore file the scan read, but only where neither the file nor its
  directory changed since just before the watch started (judged on the filesystem's own clock, by stamping a probe in
  the workspace data directory): those are the bytes the watch's rules came from. A watch event for an ignore file stops
  the daemon when its bytes moved from those, or when it is a workspace file the patch holds no such hash for.
- **A failure before execution does not crash a completion lifecycle.** The
  [run-information repair](../../patches/README.md#run-information-after-a-pre-start-failure) owns the completion,
  history and timing contract.

Nx 24 carries four repairs this patch carried on 23.2.1, so their hunks are gone and their regressions stay: the default
cache bound taken from the cache's own filesystem (`statfs`, through its nearest existing ancestor;
[upstream Nx #37269](https://github.com/nrwl/nx/pull/37269), since 24.0.2; where that filesystem cannot be read for
another reason than a missing directory, Nx 24's `get_default_max_cache_size` logs it at debug level and bounds the
cache at 100 GiB, where the 23.2.1 hunk failed the operation), resolving `typescript` and release version actions from
the workspace ([upstream Nx #37272](https://github.com/nrwl/nx/pull/37272), since 24.0.3), Git's racy-index rule for
file hashes (the archive, `nx_files_v2.nxt`, records when its gather began, `gathered_at`, and reuses no entry dated
that second or later), and a failed run's exit status 1, never 130, when it skips the tasks behind a failure
(`tasks-runner/run-outcome.js`). Cowshed exports an explicit caller-overridable default cache bound of configured
build-volume capacity divided by ten for host shells and jobs; the hosted setup action keeps its existing separate
`20GB` ceiling.

Publishing or installing `@smoothbricks/nx-plugin` alone does **not** change a consumer's Nx. `smoo monorepo update`
distributes the managed `patches/nx@24.1.1.patch` and maintains the root registry override `nx = "24.1.1"` plus its
matching `patchedDependencies` entry. Run ordinary `bun install`, commit its lock changes, then prove a frozen install
and the affected normal Nx gates. Do not replace the registry dependency with a local link or hide a failure by
resetting the database or disabling the daemon.

The patch is keyed to `nx@24.1.1`; a different Nx version needs its own patch file, carried as
[Activating a patch change](../../patches/README.md#activating-a-patch-change) describes. On an Nx upgrade, remove each
hunk only when the installed upstream release contains that repair and the task-history namespace, cache-bound,
resident-worker, store-resolution, task-graph, restore-time, racy-archive, skipped-task exit, daemon-claim,
incomplete-run summary, foreign-environment, ignore-file and run-information regressions pass; preserve any repair not
yet released. The restore-time regression fails without its hunk only on macOS, where the copy clones (on Linux
`std::fs::copy` writes a fresh mtime), so run it on macOS before dropping the hunk. When every hunk is upstream, remove
the `nx@24.1.1` entry from `patchedDependencies` and delete its patch file.

## Bun Test Tracing Generator

Configure a package for the Bun test tracing + no-emit test typechecking pattern used in this repo.

```bash
nx generate ./packages/nx-plugin:bun-test-tracing \
  --project @smoothbricks/my-package \
  --opContextModule @smoothbricks/lmao \
  --opContextExport lmaoOpContext \
  --tracerModule @smoothbricks/lmao/testing/bun
```

What it wires:

- `bunfig.toml` preloads for the LMAO Bun test tracing setup
- `src/test-suite-tracer.ts`
- `tsconfig.test.json` with `noEmit` for inferred `typecheck-tests`
- direct test config references to library tsconfigs; package root `tsconfig.json` is left out of the test config graph
- package `package.json` test/lint/devDependency wiring needed for the standard pattern

## Bounded Test Targets

`@smoothbricks/nx-plugin:bounded-exec` runs a shell command under a no-progress bound or a wall-clock ceiling, with a
force-kill grace period. Test targets use this executor so hung test processes fail predictably instead of blocking Nx
indefinitely.

A run that ends at its bound ends with its whole process group, not its leader: SIGTERM, then SIGKILL after the grace. A
group signal reaches only the members that exist when it goes out, and macOS does not hold a fork back while it does, so
each force-kill is repeated while the kernel still lists members of the group. One module, `src/process-group.ts`,
decides that (`judgeReap`) and does it for this executor, the RAM temp volume's deadline, the hang-diagnostics probes
and the Cargo children of `cargo-source-hash`: every 5 ms for up to two seconds at a bound, and every millisecond for up
to thirty where a process is ending and can wait for nothing. What a kill that waits on the event loop cannot end is
named with its process group on stderr, or in the capture or error that reports the bound, and never called killed. A
kill that blocks (the Cargo children's, the probe stop's) cannot reap the group's leader, which the kernel lists as a
member until it is reaped, so what it leaves is told as listed and unconfirmed, not as running. A signal or probe that
fails is told too, and never thrown past the cleanup that follows it. A process that left the group is beyond a group
kill, and one that exited and has not been reaped yet is listed like a live one. The managed script
`tooling/direnv/cargo-fetch-run.ts` makes the same decision with its own copy, since it runs before anything is
installed.

A test target is bounded by progress alone: `idleTimeoutMs`, 180 s (`BOUNDED_TEST_IDLE_TIMEOUT_MS`, the hang backstop of
`specs/cowshed/08_testing.md`), with no `timeoutMs`. The bound re-arms whenever the runner reports a finished test: a
nextest status line carrying its run counter (`PASS [   0.438s] (1/4) …`), a libtest `test … ... ok` line, a bun result
line or dot, or a Vitest default-reporter file/test result. Timed Vitest `✓` and `×` lines count, as does a failed-file
`❯ file (N tests | M failed) Xms` result or skipped-file `↓ file (N tests | M skipped)` result, with an optional
duration for skipped files. Reporter headers, failure stack locations and final summary counts do not count. Output that
finishes no test is not progress: the nextest `SLOW` warning, repeated every slow-timeout period for a test still
running, and a hung test heartbeat both keep printing. A suite that keeps finishing tests therefore runs as long as it
needs, however slow the host, and a test that never returns ends the run after 180 s of awake idle time following the
last test that finished.

On macOS and Linux the idle clock excludes host suspension, including for its final ten-second diagnostic window. An
early timer notification is not an expiry: the executor arms the remaining awake budget. Wall timestamps and the
explicit fixture and total ceilings still use wall time. A running test may also report its own progress. Each run with
an idle bound is served a progress channel, a Unix socket in a fresh 0700 directory named in the command's environment
as `BOUNDED_EXEC_PROGRESS_SOCKET` (`progress-channel.ts`). Each line a client writes there is one record and must be
`moved`; the record restarts the bound exactly as a finished test does, and anything else fails the run as a broken
reporter. The executor ends its side of a connection when the client ends its own, after reading every record on it, so
a client that waits for that end knows its records counted. An agent harness that enforces its own no-progress bound
over what its run does reports each movement that check sees, so a long test that keeps moving is not ended for being
the last one running. Kernel process-tree CPU progress (sampled natively via `@smoothbricks/procinfo`, never `ps`) is
not a progress-channel record and never resets the hard ceiling, but an actively CPU-progressing tree extends
`idleTimeoutMs` up to `cpuActiveTimeoutMs` (default `3 * idleTimeoutMs`) so CPU-active work stretched by host contention
is not falsely killed; a sleeping hang (zero CPU delta) still expires promptly at `idleTimeoutMs`, and a runaway
spin-loop or unbounded compile inside a test still expires at `cpuActiveTimeoutMs`, where the snapshot names it. bun
prints nothing per passing test when it believes an agent runs it, so the executor asks a lone `bun test` for `--dots`,
one dot per finished test. Without a recognised execution lifecycle, the clock starts at command spawn; a command that
reports no tests makes progress only by exiting. nextest's slow-timeout and the serial groups' code-time classes only
warn; no per-test bound kills a test or fails one that passed. Bun has a per-test deadline of its own, 5000 ms unless
the command sets one, and it reads no bunfig for it, so every bun leg deletes it with `bun test --timeout=0`
(`BUN_TEST_TIMEOUT_FLAG`; `0` means no deadline, measured on the pinned Bun 1.4.2). A test waits for the event it is
waiting for, however long a loaded host makes the work take; one that never returns still ends the run through
`idleTimeoutMs`. `timeoutMs`, an absolute ceiling, is for commands that report no tests; a target names at least one of
the two.

With mbx admission, a supported Cargo/nextest test leaf inherits a private grant pipe: mbx writes `g` on every admission
and `r` on permit drop (`MBX_GRANT_FD=5`). The executor counts overlapping holds: while no hold exists it pauses the
test idle budget, resuming the remaining budget on admission; a finished test still resets that budget. Total and
fixture ceilings start at the first `g` and do not pause after it. EOF is not a grant or a release; a holder killed
without `r` remains counted until command exit.

A reserved leaf takes its cores from its Nx run's mbx reservation endpoint, never from an `mbx reserve` process of its
own (specs/cowshed/05_gateway.md, "An Nx run serves its leaves one reservation endpoint"). The plugin's
`preTasksExecution` starts `mbx reservations <socket>` once for a run with mbx's pool and publishes the socket in
`MBX_RESERVATIONS_SOCKET`; its `postTasksExecution` ends it. The leaf's shell writes the count it asks for on descriptor
5 and reads back the cores granted. The executor asks the endpoint over its process's one connection, says
`cowshed: mbx reserve wait start cpus=<asked> priority=<p>` (with ` min=<m>` after the count when the leaf names a
minimum: the larger of the fewest threads at which its last recorded test walls keep a test finishing within its
`idleTimeoutMs`, and, when the run's endpoint states the pool's aging bound `aging_ms`, the fewest threads whose LPT
wall stays within one aging bound of its LPT wall on the full ask) and then
`cowshed: mbx reserve granted elapsed=<ms> priority=<p>`, and gives the grant back once the leaf's subtree is retired;
the grant starts the leaf's total and fixture ceilings as a first `g` does. The shell runs the command with
`MBX_RESERVE_CPUS`, `MBX_SCHED_DISABLE=1` and an empty `MBX_SCHED_DIR` (preventing re-entrant pool deadlock while
holding static cores) and bounds child compiler and runtime concurrency (`CARGO_BUILD_JOBS`, `GOMAXPROCS`,
`RAYON_NUM_THREADS`, `TOKIO_WORKER_THREADS`, plus test-thread variables) to the granted count under lower inherited
ceilings. A refusal fails the leaf, naming mbx's error, and a run with no endpoint refuses its reserved leaves.

Independently of that spawn-time zero-hold rule, **any live process of a Cargo leaf explicitly queued for mbx admission
pauses idle**, even while another of its processes holds capacity or the runner is otherwise unsupported. The executor
polls public `mbx stats --scheduler --json --activity` activity, accepting only `kind: "waiter"`, `live: true` rows
whose PID is corroborated by bounded, scoped per-PID lineage reads through procinfo's native `processLineages` owner
(libproc on macOS, procfs on Linux; [specs/procinfo/01_procinfo.md](../../specs/procinfo/01_procinfo.md)), never a
spawned ps or a process-table census. Names, private waiter files and decision logs prove nothing. Public
`queue_position` is preserved, never recomputed by the consumer. A successful snapshot with no task waiters resumes the
remaining budget when the lifecycle and hold count permit it; a finished test resets the paused budget. An idle callback
drains any in-flight poll and takes a fresh bounded snapshot before expiring. The stats read and every native lineage
batch share one five-second monotonic control-plane budget, independent of the idle clock; late or cancelled snapshots
never become queue or empty-membership evidence. Snapshot failures are reported operational failures, never manufactured
queue/admission evidence or an idle wedge; an unidentifiable foreign legacy row is diagnosed without claiming task
membership. Live diagnostics say `queued for admission N s` with the mbx queue position. A command that fails or is
cancelled before its first admission records a distinct `queued` verdict with observed wait duration and its last public
PID/ticket/position rows, or, for a reserved leaf, its wait on its run's endpoint and no rows. Queue observation adds no
deadline and changes neither total nor fixture ceilings. Queue observations take effect at snapshot completion, never
backdated across a finished test's budget reset. Observed wait duration freezes when the command settles or cancellation
stops observation, before teardown or report reading. The observer requires the version-2 activity-only report; the full
statistics document's cache, savings and memory histories are not polling input. The activity projection omits those
walks and encodings instead of raising the observer's output or control-plane limits.

The decision to use zero-hold pausing is made before spawn, from the canonical scheduling switch and the supported
command, never from silence on the pipe. Native nextest uses the invocation's binaries metadata and reserves cores only
after the fixture succeeds. For a chain of Cargo test invocations joined by `&&`, `||`, or `;`, each leg must be a
supported scheduled Cargo test execution. A later unscheduled command, pipeline or background command retains
conservative idle protection. Plain `cargo test` can also run unscheduled doctests, so it retains its lifecycle idle
clock, as do unknown runners, direct binaries, test listings, configuration/toolchain/directory overrides, and
`--archive-file` whose target is not known at spawn. Explicit non-doc Cargo target selections can be hold-gated. These
conservative cases remain bounded even when they never hold an mbx permit (specs/cowshed/11_shell.md, "Cargo test-runner
boundaries").

On POSIX hosts, direct Go and Cargo test commands (including chains joined by `&&`, `||`, or `;`) share one private
runner lifecycle: `build`, `active`, and `terminal`. A per-command Node supervisor reports phases over an acknowledged
descriptor that its actual tool child and nested fixtures do not inherit. Shell/supervisor startup is bounded; the tool
starts only after its build phase is accepted, and native lifecycle-bearing stdout is forwarded only after its phase
owns the clock. A malformed or prematurely closed lifecycle channel fails the run rather than silently disabling the
watchdog.

| Runner                                                          | Authoritative end of build                                                 | End of active execution                                                                                                                |
| --------------------------------------------------------------- | -------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| Go (`go test -json`)                                            | Native package `Action:start`, after that package's build dependencies     | Native package `pass`, `fail`, or `skip`; the clock runs while any package executes                                                    |
| Prebuilt Go tests (`smoo-nx-go-test-run`)                       | None: it builds nothing, so it is active from command spawn                | Command exit                                                                                                                           |
| Cargo (`cargo test --message-format=json-render-diagnostics`)   | Native `build-finished`, after `compile_tests` and before `run_unit_tests` | The owned Cargo child's close **and drained output**, never a libtest summary; custom harnesses, doctests, and teardown remain bounded |
| Bun                                                             | No separate authoritative build event; active from command spawn           | Command exit                                                                                                                           |
| Unknown shell wrappers, mixed unsupported commands, and nextest | No inferred build exemption; active from command spawn                     | Command exit                                                                                                                           |

The unchanged 180 s interval re-arms on finished tests/packages. Initial Go linking, inter-package Go compilation, and
initial or inter-command Cargo compilation spend no test idle budget. **Compiler-process activity is deliberately not a
signal:** Go linking and Rust compilation before execution are build work; Bun's cold-compiler load inside `bun test`
(and a Rust test compiling a fixture) is active-test work and must still expire; only a declared fixture segment
(below), finished before the runner starts, is build work. Build output and heartbeats never reset the bound. Cargo uses
its native build declaration without replacing configured target runners; a nested `test result` or `build-finished`
line cannot retire the owned process or exempt its teardown. Absolute `timeoutMs`, when supplied, is unchanged.

Separately building test binaries and then executing them under the unchanged bound is a **workaround** for callers
without a native lifecycle hook, not evidence that their combined cold-build command is safe. Direct Go/Cargo commands
use the lifecycle channel instead; unknown wrappers retain conservative spawn accounting.

A Go module whose test build should be a cached target of its own splits it from the run with two bins of this package.
`smoo-nx-go-test-build <out-dir> <package pattern>...`, run in the module, builds one `go test -c` binary for each
package with test files that `go list` resolves, and writes `<out-dir>/go-tests.json`:
`{"version":1,"tests":[{"binary":…,"dir":…,"importPath":…}]}`, sorted by import path, every path relative to the
manifest. It replaces `<out-dir>` whole and refuses a directory that holds no such manifest.
`smoo-nx-go-test-run [-p=N] [--allow-empty] <go-tests.json>` runs each binary as `go test -json` runs a package's: in
its package directory, under `go tool test2json -t -p <import path>`, with the flags go test passes
(`-test.paniconexit0` and the default `-test.timeout=10m0s`), up to `-p` binaries at once (`GOMAXPROCS`, else one per
core). Its stdout is the same event stream, one whole line per event, so bounded-exec reads results, in-flight names and
the verdict from it and sizes its `-p` as it does for `go test` (`GO_TEST_RUNNER` in `verdict.ts`); having nothing to
build, it is active from spawn. A manifest that lists no binary is refused unless `--allow-empty` says none is expected,
so a package pattern that matched no tests cannot pass. It exits 1 when any binary failed and 2 when the manifest cannot
be run.

A target may name a `fixtureCommand` with its `fixtureTimeoutMs`: a compiler-fixture producer the executor runs first,
in the same cwd, environment and CPU grant (under mbx's pool before the leaf's reservation, never inside it: a build's
compilers are admitted one by one, and a build waiting on Cargo's build-directory lock holds no core), as segment 0 of
the same lifecycle — a build interval for its whole life, under its own supervisor and acknowledged like a runner's
phases. The command follows under `&&` (a direct Go/Cargo chain keeps its phases behind a brace group; any other command
runs as one segment active from its spawn), so a fixture failure ends the run before a test starts, and fixture output
earns no progress. `fixtureTimeoutMs` is the segment's own wall-clock ceiling, a build budget; the segment's terminal
retires it, and expiring it records a `fixture` bound, since no test was running. The pair is refused unpaired, and a
run that names it names no shadow record of warmth. This exists for warmth that lives outside Nx outputs — a compiler
plugin cache, a Cargo `target/`: it cannot be a cacheable output, and as a `cache: false` prerequisite it executed even
when every consumer then restored its verdict from cache, because Nx runs an uncached dependency before reaching its
cached consumer. Inside the consumer's own task the cache decides: a hit restores the verdict and warms nothing; an
execution warms first. Without the lifecycle channel (Windows) the fixture is plain shell text ahead of the command,
bounded from spawn like any wrapper, and its ceiling does not apply.

Under mbx, a reserved leaf whose target names a `unitsCommand` (a shell command printing one line per unit `command`
runs; the plugin's nextest pieces name the same `nextest list -T oneline` of their selection and partition) runs that
command at the end of its fixture segment, under the fixture's ceiling, which under mbx starts at spawn for every
reserved leaf, with the fixture's own output on stderr. The leaf then asks its run's endpoint for
`min(units, its runner's count)` cores, at least one, and its reservation says
`cowshed: mbx reserve running cpus=<granted> asked=<asked>`. A count that fails fails the run before anything is
reserved, named as the fixture segment. `unitsCommand` is refused without `fixtureCommand`.

Process-group timeout fixtures retain cleanup authority only until the command leader exits and every descendant closes
its inherited lifetime FIFO. EOF is the terminal ownership event; a later `afterEach` must not signal the retired PGID
again. Darwin can answer `EPERM` for an unreaped zombie-only group, and an ambient `ps` scan is not an ownership proof.
Failed fixtures retain their cleanup obligation rather than suppressing signal errors.

The final-ten-second pre-signal snapshot attributes the runner's process tree, its leader and leaf call stacks and
observed resources, with explicit incomplete/raced results and no delay to termination. Its two process censuses, at
least five seconds apart inside that window, name each process whose CPU time rose by at least the larger of 0.5 s and
twice the coarser resolution of its two readings (two counted seconds where ps counts whole seconds, 0.5 s where it
counts centiseconds) and classify the expiry as a build inside the test once the hard `cpuActiveTimeoutMs` ceiling
expires. Its timing, visibility and evidence contract is defined in `specs/cowshed/08_testing.md`, "Integration tests
(real substrate)".

The snapshot-reset regression orders capture, test completion, and expiry through IPC, not heartbeat cadence. It
deliberately holds the first capture's progress publication while another heartbeat arrives; only the observed PASS
advances the next capture interval. Its virtual idle bound is twice the capture window.

A leg that runs `bun` runs the Bun its workspace declares. Before it asks for a RAM lease or CPU tokens, the executor
reads `packageManager` in the workspace root's `package.json` and, when that names `bun@<version>`, finds the first
`bun` on the PATH the command runs with (the target's `env.PATH`, else the executor's own) and asks it `--version`, in
the command's own environment, which is what a wrapper that routes `bun` reads. A command with no `bun` word in it
(`bun test`, `cd x && bun run y`, `sh -c 'bun test'`), a workspace that declares no Bun and a PATH that holds none are
not checked: the first runs none, the second declares none and the third leaves the shell to say so. A path-qualified
`../runtime/bun test` names its binary itself, so PATH decides nothing for it. When the printed version is not the
declared one the run is refused with a `failed` verdict, like every refusal before its command starts, and stderr names
both versions, the binary and the setting each came from: `packageManager "bun@1.4.3"` in the manifest against
`PATH from the target's env`, whose first `bun` prints 1.4.2. A `packageManager` that names `bun` and no exact version,
or a `bun` that gives no answer to `--version` within 120 s, is refused the same way: a guard that skipped what it
cannot read would be silent exactly where the declaration or the binary is wrong. The refusal replaces a failure far
from its cause. A Bun other than the declared one passes startup, and on Bun 1.4.2 `console.log` drops what a full pipe
refuses, so a child's JSON document reaches the parent that reads it cut mid-string while the child exits 0: the leg
fails three layers from the cause as `JSON Parse error: Unterminated string`. The check is not made on Windows.

On a macOS host, a `bounded-exec` task whose processes a cowshed supervisor owns attempts its own `TMPDIR` lease on a
RAM-backed APFS volume per user. RAM is acceleration, not a guarantee that temporary bytes never reach ordinary storage.
The volume is created lazily by the first task that needs it and detached when the last live lease ends, since its pages
return only on detach. It is a legacy DiskImages RAM disk, so it spends none of the AppleDiskImages2 attach budget
cowshed counts (`specs/cowshed/01a_apfs.md`, "How the APFS host degrades"). The task never attaches the disk itself: the
cowshed gateway does (`ram-lease`, `specs/cowshed/05_gateway.md`, "RAM disks"). The disk lives in a `diskimages-helper`
process, and a helper the task's own job forked would be retired when that job ends, taking the volume from under every
other job's lease, whose open files then read EIO. The helper belongs to the gateway; no job's retirement reaches it.
The gateway holds the disk until the creating task keeps it, once the volume is mounted and marked at its mountpoint, or
releases it, which detaches it. A task that dies, fails or misses its deadline first leaves the detach to the gateway,
and a gateway restart leaves it to the next gateway's startup scan. A target's own `env.TMPDIR` wins over the lease.
Inside a cowshed sandbox, which refuses the volume's own paths (its mountpoint listing, its marker, and the lock in
`/private/tmp`), sandboxed scratch used to fall back to the store directory and accounted for the bulk of the host's SSD
write traffic. Instead, cowshed's host-side `[scratch]` provider
(`provider = ["bun", "packages/nx-plugin/dist/executors/bounded-exec/scratch-provider.js"]` in main's `.cowshed.toml`,
running main's built copy produced by `[land] after` under the declared host bootstrap PATH
`declared_land::bootstrap_path`, implemented by `scratch-provider.ts` driving `RamTempVolume`) takes one host lease per
exec host (`<mount>/h<5>`, mode 0700) on the same RAM volume with a sibling `<mount>/h<5>.holder` sidecar (version-1
JSON naming the provider pid, outside the sandbox's grant), and cowshed gives the exec host read/write access to
`<mount>/h<5>` plus metadata-only access to `<mount>`. A sandboxed `bounded-exec` task recognizes its inherited `TMPDIR`
as a host lease by its mountpoint parent, `h<5>` name and matching `st_dev` — touching neither `.smoo-ram` nor the lock
— sweeps dead-owner `<lease>/<5>` orphans and excess retired failures in that host lease, and makes an exclusive
`<lease>/<5>` directory with a sibling `<lease>/<5>.owner` (`{"version":1,"pid":…}`) sidecar as the command's temp
directory (`TMPDIR`, `GOTMPDIR`, `TEMP`, `TMP`, leaving `GOCACHE` untouched; unless the target declared its own
`env.TMPDIR`, which still wins as target-provided). On supervisor admission it records `<lease>/<5>.subtree` beside it
so a killed task's orphaned subtree is retired before its directory is swept. On pass, refusal, pre-spawn signal, or
exception the task deletes `<lease>/<5>` and its sidecars; on failure, timeout, or signal (with a retired subtree) it
deletes `<lease>/<5>` immediately when the volume has less than half free or the scratch exceeds
`HOST_TASK_RETAIN_MAX_BYTES` (32 MiB, preventing large compiler `$WORK` trees such as `go-build*` from accumulating
across live exec hosts), and otherwise writes `<lease>/<5>.failed` (`{"version":1,"verdict":…,"at":…}`), prunes older
retired failures in the host lease past `ARCHIVES_KEPT`, and reports the path. An unretired subtree always keeps
`<lease>/<5>` with `verdict: "unretired"`. While the exec host runs, the host-side provider watches `<mount>/h<5>` and
harvests retired `<5>.failed` directories into `.archive` under the volume's global retention (`ARCHIVES_KEPT`, zero
below half free); when the exec host retires and cowshed closes the provider's stdin, the provider settles the host
lease through `RamTempVolume`: any remaining `<5>` directory with a `<5>.failed` marker is renamed whole into `.archive`
through the existing retention rules (logging its verdict), the rest of `<mount>/h<5>` and `<mount>/h<5>.holder` are
deleted, and the volume detaches if that was the last live lease. Reclaim reads a host lease's holder pid from
`.holder`: a live holder's lease is never claimed (nor does a host task's release detach the volume under it), and a
dead holder's host lease is archived whole with its sidecar removed. When no host lease is present inside a sandbox, the
task keeps its inherited `TMPDIR` and says so once, whichever refusal it meets first.

Every owned `bounded-exec` target attempts the lease, test targets included. Explicit RAM unavailability uses a unique
owned ordinary directory beside the RAM lock that answer was taken under, in the system temp directory `/private/tmp`.
It lies outside every checkout, so no Git or Cargo walk from the command's temp files finds the workspace it builds; the
workspace's runtime alias is not, since it resolves into `<mount>/.cowshed/run` inside the checkout. It never reuses
inherited RAM as its fallback. The report names the actual medium/path and typed reason once; an explicit target
`env.TMPDIR` wins, is labelled target-provided, and is never cleaned by the executor. Successful ordinary scratch is
removed only after subtree retirement; failed or unretired scratch remains at its reported path. Reclamation never
deletes the scratch of a run that did not pass: a lease whose task died, or whose own run failed, timed out or was
signalled, is renamed whole into `/private/var/folders/cowshed/<uid>/ram3/.archive/<archived at, epoch ms>-<lease>`, on
the same volume, so the move is one `rename(2)` and copies nothing (the build-volume trash does the same,
`specs/cowshed/16_build_volumes.md`, "Garbage collection"). The task that reclaims it says where on stderr
(`RAM temp volume: dead lease <lease> archived at <archive>: kept until …`). A passing run's lease is deleted. The
volume keeps the newest two archives, the failing run under triage and the one before it, which a triage compares to
tell a flake from a regression; that bound is a stated reason, not a measurement. It keeps none when less than half the
volume is free as an archive arrives: half of 8 GiB is 2.5 times the 1.61 GiB a full parallel gate peaked at, and live
leases need the space more than evidence does. Every other archive is renamed into
`.archive/.deleting/<deleter pid>-<archive>` at once and deleted by that task in the background, one at a time, with
nothing waiting on it; a dead deleter's entries are claimed and deleted by the next retention, and a failed deletion is
said on stderr and retried then. What is retained is therefore bounded by the volume's life: the volume detaches with
its last live lease, and its archives go with it, which that release says. A test whose value depends on its raw traces
after the run must name a store-backed `env.TMPDIR`.

A failed task whose output said ENOSPC (`ENOSPC`, or `strerror`'s `No space left on device`) names it, the writer's task
and lease, and the volume's free space read when that line arrived, and records the `no-space` verdict: the writer
usually removes what it half-wrote before it exits, so the volume no longer looks full by then. A failed task that
printed no such line but left the volume nearly full names the volume.

A lease names the attach of the volume it was taken on, and its space is read only while the mountpoint still holds that
attach and the lease is still on it. Once the attach is gone the mountpoint is a bare directory on the host's Data
volume, where a write through `TMPDIR` can make the lease path again, and that free space is not the lease's: the ENOSPC
line then says the lease was lost and why, or that the volume could not be read. Its release says it the same way
(`RAM temp volume: lease <lease> was lost while its task held it: …`) and is never taken as a release of a lease that
was there. When the volume itself went from the mountpoint, the disk the lease was taken on can still be attached,
mounted nowhere: its mount was lost (on 2026-11-10 a restart of `fseventsd` left the user's 8 GiB disk so, owned by no
lease). No path reaches its files and no lease can be taken on it, so that release detaches it, by the registry entry
the lease was taken on, through the gateway's `ram-detach` under a detach claim, and its message names the disk, the
lost mount and what the detach did; a disk mounted anywhere is left attached and named. A creator that finds the bare
mountpoint holding files still refuses to mount over them and touches none of them, but first detaches the disk its
ledger records as kept, by that registry entry: what the lost tasks wrote there after the loss never keeps the old disk
resident. With no kept record that refusal inspects nothing on the host.

What a command leaves running is ended by its owner, never chosen by where it works (`specs/cowshed/11_shell.md`,
"Process identity and signal ownership"; `specs/cowshed/07_api.md`, `JobSubtreeHandle`). When the job's supervisor
serves `COWSHED_SUPERVISOR_SOCKET`, the command runs as `cowshed subtree-root --handle-fd 4 -- /bin/sh -c <command>`:
the wrapper asks the supervisor for a handle on itself while it is alive, writes the answer to descriptor 4, and execs
the shell in the same process, so the command's pid, process group and life are unchanged; descriptor 3, the runner
lifecycle's socket, reaches the shell as it would without the wrapper. When the command ends, however it ended, the
executor pipes the handle to `cowshed retire-descendants --grace-ms 5000`: the supervisor sends TERM to every live
member its observed tree records under that root (a fixture's Nx daemon in a session of its own and a ttsc build writing
through `TMPDIR` included), KILL after the grace, and joins their exits. Each is named on stderr
(`cowshed: the supervisor stopped <pid> (<image>), which the command left running`), as are the supervisor's coverage
gaps (`… has a gap: <kind> (pid <pid>)`) and a receipt that may have ended processes it could not name: the line is the
leak check, and a suite that prints it has a fixture to fix. A process that only works in the command's directory or
lease, and that the command did not start, is in no such tree and is never signalled. A typed refusal of the admission
(`foldUnavailable`, `notMember`, `foreignHandle`, `jobEnded`, `spentHandle`) still runs the command, unowned, and says
nothing will retire what it leaves; a client that cannot reach the supervisor at retirement fails the run, naming why,
and its lease is archived. Only then does the lease go. Without a supervisor socket nothing could end what the command
leaves in a lease before it is reclaimed, so no lease is taken and the run says so
(`RAM temp volume not leased: no cowshed supervisor owns this command's processes`). A lease that cannot be released is
reported with its error alone; no census of the user's processes names what works there.

A task records its handle beside its lease (`<lease>.subtree`, on the volume, outside the command's reach) once the
supervisor admits the command. A lease whose task died is reclaimed by the next task: it hands the recorded handle back
to its own supervisor first and archives the lease once that retirement is joined. An ended job's supervisor retired the
whole job as it ended (`jobEnded`), and a spent handle was already retired: either way the lease is reclaimed. A handle
of a job that is still another task's (`foreignHandle`, `notMember`, `foldUnavailable`) keeps the lease, named on every
new task's stderr, until that job ends. A lease with no readable handle recorded none: its task died before its command
was admitted, or the admission was refused. An image still attached from a file below a dead lease, or a mount below it,
belongs to whoever attached it, so the lease and the volume are kept and every new task names them.

Outside macOS, the executor never provisions an APFS RAM disk: it keeps the inherited `TMPDIR`, or uses the target's
`env.TMPDIR` override, without reclaiming either directory; a supervisor that serves the socket still owns and retires
the command's subtree. On Linux the supervisor admits a subtree only with an observed fold, and refuses with
`foldUnavailable` otherwise. In CI the same rule decides: a job that runs `nx` outside a cowshed job (`ubuntu-latest`
for a fork's pull request, a GitHub macOS runner) has no `COWSHED_SUPERVISOR_SOCKET`, so its commands run directly,
nothing retires what they leave beyond the runner's own job teardown, and on macOS no RAM lease is taken, which every
run says. The self-hosted NixOS runner gets ownership exactly when its `nx` runs inside a cowshed job whose supervisor
serves the socket. The host temp-directory proof runs the real default executor for that contract on Linux; on macOS it
exercises RAM-volume recovery, shared leases and final detach. No test leases, creates or detaches the user's volume:
every macOS host proof runs the executor on a fixture volume of its own (`runBoundedExecWith` with `fixtureRamVolume`),
in a test namespace of its own: `testNamespace(<pid>, <index>)`, seven base-36 characters, the pid in five and the index
in two, as `cowshed_os::namespace::TestNamespace` encodes them (`specs/cowshed/01_storage.md`, "Host namespace"). The
fixture makes the namespace's root, `/private/var/folders/cowshed/<uid>/<ns>`, with mode 0700 and refuses one that
exists. Every path derives from the namespace (`ramTempPaths(user, namespace)`): the volume `smoo-ram3-<uid>-<ns>` at
`<root>/ram3`, its staging directory `<root>/ram3-new`, its lock `<root>/ram3.lock`, its record of attached disks and
its gateway's control socket `<root>/gateway.sock`. None of them can be a name production uses, so no guard compares a
fixture's paths or gateway socket with production's. The size is the one name a namespace does not derive: no other
process's, and `fixtureRamVolume` refuses the user's own. Its real fixture gateway (`ram_fixture <ns>`) attaches the
disk; every facade and non-facade disk command goes through that gateway's own socket. The proof names it:
`createHostCommands` takes its gateway socket from its caller with no default, `runBoundedExecWith` takes the volume its
caller makes, and the Nx executor passes the host's own. Teardown detaches only exact registry identities its attaches
recorded, never disks selected by UID or size alone, then removes the root, unless a volume is still mounted below it.
The host target depends on `cowshed:ram-fixture`, which builds the native helper before any test; no test compiles or
installs a gateway.

RAM is optional acceleration for the production executor, not a correctness prerequisite. Gateway absence, an
unsupported RAM operation, or unproven legacy ownership yields a typed unavailable reason and one report of the actual
owned ordinary temporary medium used instead. It never falls back to a job-owned attach or inherits a potentially unsafe
shared RAM directory. Required fixture RAM remains required. I/O errors, malformed new markers, unknown ledgers and
unresolved mutation custody fail closed.

The volume marker is version 1 JSON containing `volumeName`, `owner: "gateway"` and the exact `registryEntry` captured
immediately after this gateway attach. Before leasing, a fresh registry/mount snapshot proves that entry still names
this mounted volume; the root and marker identities are revalidated under the ledger lock. A changed identity refuses
instead of silently following a replacement. The last release detaches outside the lock, so the volume can go between
these reads: a volume gone part way is no volume, as when its marker is absent, and the caller looks again, proving
whatever it then finds afresh; only a volume still mounted under the same identity is refused. A legacy name-only marker
or an unmarked disk with no exact creation receipt is unproven: it is not leased, rewritten, reclaimed or detached.
Fixture debris reclamation consumes only the exact identities its own real attaches recorded, never UID or size alone.

The volume's kernel `O_EXLOCK` admits ledger mutations and releases on process death. It is held only for cheap lease
and operation claims and their publication: host-wide process and disk-inventory probes, directory cleanup, provisioning
and detach run outside it. A caller re-takes the lock and revalidates the volume, lease identity and its owned claim
before publishing a mutation; another caller can take a lease while a dead lease is being inspected. An acquire that
fails after taking its lease directory gives it back, and detaches the volume if that was the last lease, as the last
release would have.

Checkouts of this plugin from before the ledger lease under the kernel lock alone and never read the claims, and
checkouts from before the move below the cowshed root mount the volume at `/Volumes`, so no two protocols may share a
volume. The protocol's revision (3) names the volume, its mountpoint, its lock and its ledger, and adds as many sectors
to the RAM disk: inventory distinguishes revisions by uid and size, while exact creation identity alone authorizes
reclamation, so no revision detaches another's disk, mounted or still attaching. On a host running several, each
revision has its own volume; a revision-2 volume, still under `/Volumes`, is detached by revision 2's own last release,
never by revision 3.

An ordinary operation claim is void once its owner's pid is gone. A pending protected detach differs: caller timeout or
death does not finish the child or release its authority over the volume. Its custody is published before the spawn, as
`waiting` while its caller still awaits the facade: other callers queue behind it as behind any claim. Once that caller
stops waiting, or its run throws without an answer, the custody is `reported`: the existing ledger retains that exact
operation token and disk identity, and refuses every other caller by name, until the gateway proves its native child
reaped, proves nothing started, or a fresh registry read proves the exact entry gone. A broken requester connection or
an unknown native outcome proves none of these and retains authority. A dead caller's `waiting` custody is reconciled
the same way; its liveness only chooses queueing over reporting. A PID is diagnostic, never the proof that a pending
detach ended. While a pending detach exists, ledger version 2 makes older readers refuse rather than discard the claim;
normal version 1 returns only after the pending authority clears, preserving every lease entry. Unknown versions refuse
by name without rewriting them. Every 15 s a caller waiting on a claim names its kind, owner pid, token, ledger and wait
so far; another volume's ledger remains independent.

Each reclaim pass reads at most one I/O Registry and mount-table snapshot, not one per lease. A dead lease held only by
mounted filesystems keeps a positive verdict with stable mount and lease identities. A valid positive still names and
retains it without another host-wide probe; an unmount exposes the underlying RAM device and triggers a fresh probe.
Image-backed and otherwise unkeyable holds stay uncached: device-node reuse has no proven cheap incarnation key. Every
pass that claims such a lease probes it again, with the pass's inventory, which takes seconds on a busy host; that
latency falls on the claiming task, outside the lock. A negative verdict is never cached, probe errors never stand in
for an empty holder set, and held directories stay unchanged.

Contended lock opens also use `O_NONBLOCK` and yield for 50 ms, avoiding a separate latent filesystem-worker deadlock
when one Node process makes five concurrent requests with four workers. The observed gate failures instead came from
cross-process waits behind long host-wide probes under the RAM lock. Real nested and sibling default-executor proofs run
with background single-lease processes to cover that shape. No case or target timeout is raised.

Once the retirement and holder checks permit removal, a lease to delete, and an archive being deleted, has owner
read/write/search permission restored on its directories through no-follow directory handles first. Read-only fixture
directories cannot strand a dead lease and block later tasks. File modes and symlink targets stay untouched; a directory
on another device refuses cleanup instead of changing an attached volume. Held leases undergo no permission changes.

The real RAM-volume regression walks one volume's lifecycle in a single test: unmarked debris and a live-lease refusal,
recovery over the debris, concurrent leases, failed-acquire lease/claim rollback, read-only cleanup, a held dead lease,
owner detach and reclaim of that lease while a writer the dead task left still writes into it through `TMPDIR` (retired
through its recorded handle, then archived whole, readonly tree and modes included) and a bystander works in it (never
signalled), beside a dead lease that recorded no handle and one whose handle another live job holds (kept, then
reclaimed once that job ends), a later dead lease whose archive rotates the oldest out and is deleted in the background,
a failed run's own lease archived below the half-volume floor and so deleted with every other archive, and the final
detach. Its supervisor is a stand-in speaking the subtree verbs' wire shapes, whose tree is the process group its root
runs in (`src/__tests__/stand-in-cowshed.ts`). Its volume uses a real private gateway served by `ram_fixture <ns>` on
its namespace's socket, with `recordedRamAttach` capturing every attached identity and `disk-command --gateway-socket`
routing native admission. The helper is closed only after exact-owned teardown, which then removes the namespace root;
no test asks the installed gateway. External symlink targets and held directory modes stay unchanged, without duplicate
provision and teardown; its 60 s case bound is unchanged and its target has the progress bound.

The host target names both owned files with `./` paths: Bun otherwise interprets a bare path as a filter over recursive
test discovery. This changes no selected case or timeout. The failed-provisioning regression keeps its exact injected
refusal and rollback exit-status assertions, then checks the named volume and both mountpoints before test teardown. Its
trace records command start/end times, refusal, inventory and separate teardown. Commands, refusal and inventory are
also written to stderr immediately, because a runner timeout can end the process before the harness flushes its trace. A
reported rollback failure must not be mistaken for a successful detach that left a volume behind.

A refused rollback also records the kernel mount and read-only filesystem/device `lsof` observations before teardown.
Each observation has a one-second wait bound and retains its status and stderr; an incomplete probe is not an empty
holder set. These observations do not prove which holder caused `EBUSY`, and change no case or target bound.

The native lifecycle walk's real host-command delegate records start/end timestamps from case entry, retaining the
actual argv, requested deadline and result without changing them. Observation before delegation is timed separately from
the delegate's wait, so logging cost is never presented as child execution time.

The volume mounts at `/private/var/folders/cowshed/<uid>/ram3`. The parent is the per-user root `cowshed setup` makes,
`/private/var/folders/cowshed/<uid>`, a 0700 directory of the user's; the leaf carries the protocol's revision, so two
revisions never mount on one directory. A test namespace's volume mounts at
`/private/var/folders/cowshed/<uid>/<ns>/ram3`, in the 0700 directory of its name that its fixture makes in that root,
so it is below `/var/folders/` too. Every lease below either is at most 65 bytes, leaving 38 for a socket's names, and a
longer one is refused before it is made (`specs/cowshed/01_storage.md`, "RAM temp path budget"). Spotlight's `mds`
admits no volume whose kernel-resolved mount path contains `/var/folders/`, and keeps one IOKit right for every volume
it admits for as long as it runs, with no way to release it (`specs/cowshed/01a_apfs.md`, "Spotlight media references").
Measured 2026-10-22: a RAM volume mounted at `/Volumes` or `/private/tmp` left `mds` one right; the same mount under
`/private/var/folders` left none. A task refuses to create the volume while that root is missing, is a link, or is not a
0700 directory the user owns, and its error says to run `cowshed setup`. The kernel mounts the volume there:
`mount_apfs` needs no administrator, where `diskutil mount -mountPoint` escalated to an administrator dialog that
blocked every `diskutil` on the host. The mount is `noowners`, and launchd refuses a plist from it, so a test that
bootstraps a launchd job keeps the plist outside `TMPDIR`.

The volume is created under its final name, `smoo-ram3-<uid>` (a test namespace's is `smoo-ram3-<uid>-<ns>`), and is
never renamed. It is mounted and marked at a private staging directory, `/private/var/folders/cowshed/<uid>/ram3-new`
(`<root>/ram3-new` in a test namespace), then unmounted and mounted again at its mountpoint, so a creator that dies part
way never leaves an unmarked volume there. No DiskArbitration call makes either directory, so none removes them: the
task that detaches the volume, or whose provisioning step failed, removes both. Before creating, a task inventories the
RAM disks that are this volume's and no other: of its uid and exact size, mounting nowhere but at its mountpoint or
staging directory, and either mounted there as a volume called exactly its name, or recorded by the exact registry entry
its owner holds a receipt or its ledger holds custody for, which covers an attach whose format never finished, or
records as the disk a creator kept. A creator records its disk's registry entry in the ledger before it keeps the disk:
the volume's marker names that entry only while the volume is mounted, and a volume an operator's unmount took from its
mountpoint leaves its disk attached and mounted nowhere, which the record still names (measured 2026-10-28: such a disk
held 8 GiB beside the next creator's). Size and owner alone make no disk its own: another volume's, a test's or an
unformatted disk nothing recorded is ignored, however it is mounted. Only an exact creation receipt or the ledger's
record of the kept disk permits debris reclamation; a disk of its name with neither makes the RAM optimization
unavailable and is left untouched. One that still carries a lease directory, or has something attached below it, is
named in the task's error instead. The task finds these disks, and the one it detaches with the last lease, in the I/O
Registry (an `IOHDIXHDDriveOutKernel` entry per RAM disk, with its size, its owner uid and the `FullName` of each of its
volumes) and their mounts in the mount table, never in `hdiutil info`: measured 2026-10-22, `hdiutil info` left an
attached RAM disk out of 2 of 10 listings while other images attached and detached, and a disk left out would read as
absent. Only registered drive entries count: a departed entry and its retained BSD names authorize no cleanup. A
registry read that does not parse whole fails the task instead. A BSD name passes to the next disk once its disk goes,
so every RAM detach is gateway-owned and bound to an exact device and registry entry: a provisioning rollback releases
its `ram-lease`, or, when a gateway restart lost that lease, sends the typed `ram-detach` every other detach is
(specs/cowshed/05_gateway.md, "RAM disks"). The gateway revalidates that identity inside its own lease before spawning
the native tool. It uses no force; a busy owned staging volume stays in place with its named refusal. A requester or its
job ending cannot kill this protected mutation. Authoritative terminal, proven not-started and unknown outcomes remain
distinct; only the first two or exact entry disappearance release pending authority. A gateway that predates
`ram-lease`, or has no control listener, makes optional RAM unavailable with its typed reason, not a task failure.
Required RAM fixtures still fail. No task ever attaches the disk itself.

RAM attach and detach go through their typed gateway operations; every other `hdiutil` and `diskutil` execution goes
through `cowshed disk-command`, including host-test inventory. The cowshed is the installed one on `PATH`, which must
provide this command, unless `COWSHED_EXECUTABLE` names another. Where `PATH` provides no cowshed, a workspace that
itself provides a launcher — its own cowshed package's `packages/cowshed/bin/cowshed`, or a linked one's
`node_modules/@smoothbricks/cowshed/bin/cowshed` — names that launcher for the run and its command instead; an
environment with no cowshed anywhere keeps the bare name, so its spawn failure names the missing installed tool. A
target may set it in its `env`, workspace-relative or absolute: the task's own RAM volume work and its command then both
run that cowshed, given to the command as an absolute path. This repository sets it to `packages/cowshed/bin/cowshed`,
after `cowshed:cli-native`, on the targets that exercise the facade (both real-APFS groups and `nx-plugin:test-host`),
so they test this checkout's cowshed, not an installed one that may predate a command the checkout added. Cowshed alone
owns disk-lifecycle leasing. Safe disk commands use
`cowshed disk-command diskutil --deadline-ms <positive integer> -- <args>`: the CLI owns that total monotonic budget
across lease admission and child execution, never starts a child after it expires, and kills and reaps an overrun safe
child before returning. Node waits for the facade's actual terminal exit without a second timer or lease. Only protected
image commands (any `hdiutil`, `diskutil image`, and `diskutil eject`) use `cowshed disk-command <tool> -- <args>` and a
caller-bounded stop-wait: cowshed starts them detached from caller signals, with file-backed output, and never kills
them, because killing an attach or detach can leak its kernel device until reboot. A still-running protected command
retains its lease and is named in the timeout error. That timeout status is the wrapper's stop-wait outcome, not an
actual disk-child exit or signal; native termination diagnostics come from the CLI's owned child wait. Other helpers
retain their process-group deadline. The shared default remains 120 s. A process whose lease waits are recorded
(`COWSHED_LEASE_WAIT_RECORD`) asks for its phase `alone`; a gateway from before `alone` refuses the field at once and is
asked shared instead, for a minute. Cowshed's runner refuses `diskutil rename` and `renameVolume` for every caller; the
RAM volume is created under its final name and never renamed.

`bun node_modules/@smoothbricks/nx-plugin/src/disk-command-policy.ts <repository...>` checks tracked and nonignored
source, tests and scripts for direct disk-tool process calls. SmoothBricks runs it from `tooling:lint-disk-commands`;
consumers wire the same guard into their root lint. Rust callers use `SystemCommandRunner` and `CommandRequest`; script
callers use the CLI facade rather than introducing another disk-command runner.

`bun node_modules/@smoothbricks/nx-plugin/src/wait-why-policy.ts <crates-directory...>` is WAIT-WHY
(`specs/cowshed/05_gateway.md`, "Deadlines", Enforcement). Each crate's `clippy.toml` disallows every wait on another
process (`WAIT_METHODS`: child waits and reaps, `Command::output`/`status`, `output_locked`/`status_locked`, unix
connects, `flock`, `waitpid`), so clippy refuses one that is not bounded through `cowshed_os::deadline`. A site kept
unbounded suppresses `clippy::disallowed_methods` for its one item or statement, and WAIT-WHY refuses the suppression
unless an adjacent `// WHY unbounded: <what ends the wait>` says why: on the comment lines directly above the attribute,
on the attribute, or on the first line it covers. A reason that records `debt:` names a stall the site leaves, not an
end, and is refused too. It also refuses a crate whose `clippy.toml` lacks one of the waits. Test code waits through
`cowshed_os::test_backstop`'s helpers, each bounded by the no-progress backstop; a test keeps a raw wait, with its WHY,
only where a helper thread would change what it measures. SmoothBricks runs it from `cowshed:wait-why`, which
`cowshed:lint` depends on.

A `bounded-exec` command takes its CPU tokens from the CPU pool it inherits before it starts
(`specs/cowshed/05_gateway.md`, "Host scheduling", "Parallelism inside a job"), so the runners of one build tree keep
their runnable work within that tree's count instead of each sizing its runners to the whole machine. It asks for the
runner's requested parallelism, read from the runner's own flag rather than the core count — nextest's `--test-threads`
or one per core (one for `--no-capture`, which runs tests serially), `bun test --parallel=N` N, Stryker's
`--concurrency` N or N% (default one per core less one past four cores), Vitest's `--maxWorkers` N or N% (default one
per core less one), `go test -p` and `smoo-nx-go-test-run -p` (default `GOMAXPROCS`), cargo-mutants' `--jobserver-tasks`
(default one per core, whatever `--jobs` says), a cargo build one per core, anything else one, or the target's
`parallelism` option — bounded by positive inherited `NEXTEST_TEST_THREADS`/`CARGO_BUILD_JOBS` ceilings. A configured
count can lower an inherited ceiling, never raise it. The runner uses `min(bounded request, granted tokens)`: nextest's
environment and named flag, Bun's parallel flag, Stryker's, Vitest's and go's worker flag (added when the command names
none), cargo-mutants' jobserver tasks, `--jobs` and per-process test threads, and a cargo build's libtest and nextest
test threads are sized to that limit. Cargo's rustc count needs no flag: the run's sub-pool is a GNU make jobserver fifo
that `CARGO_MAKEFLAGS` and `MAKEFLAGS` name, so Cargo, its build scripts and every nested `cargo` share the grant's
count with the sub-pool's socket children, and no grant sets `CARGO_BUILD_JOBS`. A command whose runner the executor
cannot see (a script) gets `RUST_TEST_THREADS` and `NEXTEST_TEST_THREADS` set to its whole held grant, since test
threads take no jobserver token. A runner that starts its own workers or jobserver (cargo-mutants, Stryker, Vitest,
`go test`) ignores that fifo, so it must run under `bounded-exec`, whose runner kinds size its own flag; the inferred
`mutation` target does. Test threads retain their independent inherited/configured ceilings. `BOUNDED_EXEC_CPU_TOKENS`,
the sub-pool and telemetry still name the actual held grant. `timeoutMs` and `idleTimeoutMs` start at the grant. The
tokens go back when the command exits, or with the executor's socket when it is killed. The wait prints one
`cowshed: cpu-pool wait done elapsed=… tokens=<granted>/<asked>` line.

The plugin's `preTasksExecution` serves each Nx run that inherits no pool its own `BOUNDED_EXEC_CPU_POOL`, and
`postTasksExecution` closes it (`specs/cowshed/05_gateway.md`, "Every Nx run budgets itself"). It holds one token per
core, or the run's inherited positive `BOUNDED_EXEC_CPU_TOKENS` when that is fewer: inside a `cowshed exec` job that
count is the job's own, so the job's `--want` bounds the run. Its jobserver fifo is in `CARGO_MAKEFLAGS` for the Cargo
that `nx:run-commands` starts, so the run's targets, started side by side under `NX_PARALLEL=100%`, queue for its tokens
instead of each sizing its runner to the whole host. Its scope is one run. A command that inherits no pool runs exactly
as configured, sized only by the ceilings it inherits, and nothing is said; a cowshed job's own jobserver fifo still
reaches it by Cargo's own rule ("Cargo reads its holder's jobserver").

The run's pool charges memory too. Each task is charged from its last recorded peak (`peakBytes` and bounded
`peakHistory` in its `verdict.json`, below) — general tasks are charged nothing while unrecorded, while compiler
workloads (Rust and Go builds) apply their bounded cold prior until their first credible measurement — and is granted
only while the charges of the tasks holding grants plus its own fit the run's memory: the least finite `memory.max` of
the run's cgroup and its ancestors and the host's `MemTotal` on Linux, `hw.memsize` on macOS (`host-memory.ts`). A run
whose memory cannot be read fails in `preTasksExecution`, naming the file or sysctl. A task whose single-token charge
alone exceeds the run's memory is granted 1 token exclusively once nothing else holds a grant, blocking neighbors until
release, and its stderr says so; the wait line names the charge as `memory=<bytes>` or `memory=none`. A granted
executor's sub-pool charges no memory. Protocol v2 requests carry explicit tagged memory models (`flat`, `proportional`,
or `affine`), optional `floorKiB`, and canonical exclusive `lockIds` (keeping lock-conflicting Cargo builds at 0 CPU
tokens and 0 memory while disjoint peers proceed). Each grant is said on the pool's stderr with the task, its charge,
what the holders are charged of the run's memory and what the run's bound holds live (anonymous plus shared memory). A
command that died of a SIGKILL this executor did not send, with no bound of its own ended, was killed by the kernel for
memory: it runs once more, alone in its run's pool (`"alone":true` in the request), which grants it only while no leaf
holds a grant and nothing beside it, and says so. A host CI scope's first run of a task it holds no record of is the
`memory=none` case: the managed `setup-devenv` action starts a scope from the records of the pushes it follows (a pull
request's base branch's, a release workflow's CI's) and takes, at each run, the record of every task the scope lacks
(`specs/cowshed/05_gateway.md`, "Without mbx, every Nx run budgets itself").

A child-runtime owner can diagnose a death without guessing from its WebSocket close. `bounded-exec` passes the
memory-bearing grant's immutable charge/bound and its installed observer module URL through
`BOUNDED_EXEC_MEMORY_DIAGNOSTICS` / `BOUNDED_EXEC_DIAGNOSTICS_MODULE`. `observeChildMemory(pid, context)` returns a
stop-and-snapshot function called at the child's exit: the last readable, timestamped RSS and the existing bound's live
anon/shmem reading at exit. An unavailable reading carries its reason. Nested sub-pools retain the memory-bearing
ancestor's facts; these fields never change admission, runner sizing or retry policy. The runtime owner adds the actual
exit code/signal and prints its structured diagnostic before its existing crash handling. See 05_gateway's “A dead child
keeps its diagnosis”; a SIGKILL without kernel evidence is not an OOM verdict.

The pool runs on a worker thread of its own (`cpu-pool-thread.ts`). The process that serves the run, the Nx daemon when
installed plugins load in it or the Nx CLI without one, hashes tasks and builds the project graph in synchronous calls
on its main thread; a pool on that thread wrote no heartbeat behind a 14.2 s `hashPlans`, and every runner queued on it
failed `SILENT` while it was alive. Under Bun, which tests the source, the thread takes the transform preload the
package's bunfig names, since a Bun worker starts without its parent's preloads. The `test-pool-silence` target proves
the thread: a runner in another process, queued on a 1-token run pool, stays queued while the test's own thread blocks
for 20 s, and is granted when the holder returns its token. Its file is not `*.test.ts`, so the shards skip its
real-time waits.

CPU admission connects and sends within the 5 s control bound, then waits for the queue acknowledgement and grant under
15 s of actor silence, not a total queue deadline (`specs/cowshed/05_gateway.md`, "Deadlines"). A queued reply past 2 s
is accepted; the disk gateway's old-protocol half-close is not CPU admission policy. While tokens are held, the pool
actor sends an advancing heartbeat every 5 s, so a live queue waits until tokens return. The queue acknowledgement names
the pid of the process the pool runs in. A silent actor fails admission as `SILENT` with its endpoint, that pid, bound,
waited time and last progress, and the refused run's verdict record keeps the failure as its typed `cpuWait` row; the
command never runs outside the pool.

A granted executor serves a private `BOUNDED_EXEC_CPU_POOL` with its actual token count, and the same count as a make
jobserver fifo beside it: `g − 1` token bytes, the command holding the implicit first, which the pool lends a socket
child only once the fifo is empty. A socket grant takes fifo bytes first and that slot last, and its release writes the
bytes back; the pool waits for a fifo byte on the event loop, so a token Cargo writes back wakes the queued child. Its
close drains and removes the fifo. A nested default executor asks that immediate parent pool for its own demand; the
pool grants at most what it can. A lent pool accounts for siblings together; each admitted child serves only its own
allocation to grandchildren. Closing a child's connection returns its local allocation, never the parent's upstream
grant. Upstream loss revokes the downstream pool, so a dead parent grants nothing more; a command whose grant closes
while it runs (the lending parent's exit) runs on over budget to its own exit, and stderr says
`cowshed: cpu-pool grant ended`. The fifo is made beside the pool's socket in `NX_SOCKET_DIR`, so a socket directory
inside the checkout must be one Nx ignores before its daemon starts: Nx 24's watch reads a created fifo and blocks on it
(`patches/README.md`, "Known upstream defect: the watch reads a FIFO"). A bare count proves no pool. An absent endpoint
lends nothing: the command runs as configured, and stderr says so. A connected parent pool's refusal or protocol failure
instead fails admission: running beside it would count the command twice. `options.env` cannot inject either marker, nor
a jobserver (`CARGO_MAKEFLAGS`, `MAKEFLAGS`, `MFLAGS`); a parent make's jobserver the executor inherits still reaches an
ungranted command. The verdict records the grant and its actual local wait as `cpu`. Pool setup, listener and cleanup
errors fail rather than bypassing accounting. Command bounds stay unchanged.

A land gate (`tooling/land-host.sh`) runs as `cowshed exec <workspace> --class gate --host -- COMMAND [ARGS...]` after
daemon-stop. It is never CPU-limited: its class sets the priority the kernel schedules it at, and its Nx run serves its
own pool like any other (`specs/cowshed/05_gateway.md`, "Host scheduling", "Classes").

Every `bounded-exec` task records why it ended in `.nx/workspace-data/bounded-exec/<task>/verdict.json`, keyed by the
task id and the hash it ran at:

- `bound`: nothing failed but a wall-clock bound. Either the command outlived `timeoutMs`, its fixture segment outlived
  `fixtureTimeoutMs` (`bound: "fixture"`; the command never started), or every failing test in the runner's JUnit report
  failed on its runner's per-test timeout (`cargo-nextest` writes `type="test timeout"` where a configuration still sets
  `terminate-after`, `bun test` writes `type="TimeoutError"`). A loaded host produces exactly these. When `timeoutMs`
  fires, the tests `cargo-nextest` was still running are reported as failures of `type="test abort"`,
  `process aborted with signal 15 (SIGTERM)` (SIGKILL once the force-kill follows); they are the bound's casualties and
  do not make the run `failed`. A test that dies of any other signal, or that is aborted with no bound to explain it,
  does.
- `wedged`: `idleTimeoutMs` fired: no test finished and no running test reported progress during that much active test
  time. This proves the completion interval was exceeded, not that every process stopped: an oversized fixture can
  exceed it too. Its `tests` name those the runner reported running (nextest's `SLOW`, libtest's
  `has been running for over`) and never finished, and those the JUnit report says it aborted when the bound stopped it.
  Its `lockWaits` lists each regular file the run holds on numbered descriptors whose lock the kernel's own lock record
  (procinfo's `lockHolders`) shows a process of the run waiting for (Linux), or held by a holder outside the run, or by
  one the record does not name (Darwin, whose record names a flock(2) holder by no pid and no waiter), naming the run's
  processes holding and waiting and the holder. The record is asked once per file, never a census of every process's
  open files; the snapshot also stack-samples each named waiter its leaf samples left out, so its text shows the call
  that waiter blocks in. The open-file census runs only on macOS, so on every other platform `lockWaits` is always
  empty. An incomplete or raced capture records none. Its `cpuRising` lists each process of the run's tree whose CPU
  time, as procinfo reads it, rose by at least 0.5 s between the snapshot's two readings of the tree, with its pid,
  command and gain: a build inside the test, which is a defect and not a hang. It is empty when no process rose or the
  closing reading did not complete, and a record written before it carries none.
- `no-space`: the command failed after its output said a write found no space (`ENOSPC` or `No space left on device`).
  Its tests failed on the disk, not on their own, whatever bound or hang followed: it records that line and, when the
  task held a RAM lease, the lease, the volume and its free bytes when the line arrived, or why none were read: the
  lease was no longer on its volume (`lost`) or the volume could not be read (`unread`). A passing run that printed such
  a line passed.
- `operational`: bounded-exec itself ended or refused the run, whatever its command did, and `cause` says why. A
  `reservation-refused` cause names the run's mbx reservation endpoint the leaf asked, the connect error's code
  (`ENOENT` when the endpoint's socket is gone) and mbx's message; an `executor` cause names the executor's own failure
  (a refused or lost CPU pool, a broken progress channel or runner lifecycle, leftovers it could not retire, a refusal
  before the command started). The output's last line then says `Command was ended by bounded-exec because <cause>`,
  never a signal as if it came from outside. Its `tests` are the report's failures, never bounds.
- `failed`: a test failed on its own, or the command exited non-zero with no report naming a timeout.
- `passed`.

A consumer reads a task's record through `@smoothbricks/nx-plugin/bounded-exec-verdict` (`readRecord` over
`taskDirectory(<workspace data>, <task id>)`, the `BoundedExecRecord` and `BoundedExecVerdict` types), never by parsing
the command's output: an Nx worker that judges a test task from it tells an `operational` refusal from a red.

The record also holds `peakBytes`, the command's memory peak: the exited command's rusage `ru_maxrss`, the largest
resident set any one process of its tree reached, in bytes. Node reaps a child without its rusage, so the command runs
under a Bun waiter (`peak-waiter.ts`, on the executor's Bun or the first `bun` on its PATH) that reads it, passes the
command its stdio and descriptors 3 to 5, and exits as the command did. The waiter leads the command's process group and
names the command's pid when it starts it: that command is the runner a hang snapshot samples, never the waiter.
`peakBytes` is null when nothing was measured: the command never ran, the waiter was killed before it reported, or no
Bun was found; stderr then says why. The task's next run reads it before clearing the directory, and its run's pool
charges it.

The report needs no target configuration. When the command runs exactly one `bun test` or `nextest run`, the executor
asks that runner for a JUnit report in the task's directory: `bun test` through `--reporter=junit --reporter-outfile`,
nextest through a one-key tool config (nextest takes the report path only from configuration). A `bun` is any unquoted
command word whose basename is `bun`, so `../bun-runtime/.runtime/bun test` is the runner too, and the rewrite keeps the
binary the target named. A script that spawns the runner itself passes
`--reporter=junit --reporter-outfile="$BOUNDED_EXEC_JUNIT"` on; the variable is set for every task. A command with no
runner, or with two (they would write one report), is judged by its exit alone.

### Live per-test closed results

A task also publishes live observations in `test-results.jsonl`, beside its `report.xml` and `verdict.json` in
`.nx/workspace-data/bounded-exec/<encodeURIComponent(taskId)>/` (under Nx's configured workspace-data directory). The
public `@smoothbricks/nx-plugin/test-results` entry is pure: it exports `ClosedTestResult`, its generated strict
`isClosedTestResult` guard, `TEST_RESULTS_FILE`, `TEST_FAILURES_FILE`, and `parseTestSourceRef`, with no host IO
imports. The separate `@smoothbricks/nx-plugin/test-results/host` entry owns the artifact writer and
`taskDirectory(workspaceData, taskId)`. These observations let a consumer act on a closed failure while other tests
still run. They never replace terminal JUnit or the verdict as gate evidence.

Both runtime entries always resolve to the declared `dist` products, with no raw-source development condition. A
consumer's production bundler may also inherit a development condition from its TypeScript configuration; it must never
embed an untransformed Typia macro. The cached `closed-results-runtime-bundle` test-setup producer builds a public-entry
fixture under those production conditions after `tsc-js` and `typecheck-tests`. `test-results-runtime` executes only
that prebuilt bundle under the standard no-progress bound, without a wall-clock ceiling. The producer is test setup, not
a runner in the `test-*` namespace. The test compiles no toolchain or fixture inline, and package tests reach it through
their aggregate.

Each record is one UTF-8 JSON object followed by LF:

```json
{
  "runId": "8b608ad0-fb8c-4d65-9a58-7dd140776235",
  "id": "case.test.ts::outer > test",
  "status": "fail",
  "source": "progress",
  "durationMs": 2.5,
  "sourceRef": null,
  "causeRef": { "path": "test-failures.log", "startByte": 0, "endByte": 123 },
  "cursor": 321
}
```

The numbers above illustrate the fields, not an encoded record's actual byte lengths. `id` is `suite::name`: Bun uses
its reported file and outer-to-inner describe/test chain; nextest uses the native name's suite prefix before `$` and its
test name (a final retry's appended attempt count is removed); Go uses package and test name. Status is `pass`, `fail`,
or `skip`. `durationMs` is the native duration in milliseconds, or `null` when none is reported. `sourceRef` is `null`
without a native location; otherwise it is the test declaration's workspace-root-relative, forward-slash `file:line`,
with a one-based line. It is not a diagnosis of the production failure. `parseTestSourceRef` projects that location to
`{ path, line }`; paths outside the workspace retain `../` and must not qualify local ownership.

`causeRef` is `null` without failure output. Otherwise its task-directory-relative `path` is `test-failures.log` and
`[startByte, endByte)` is the exact UTF-8 byte range of that observation's captured diagnostics. The evidence append
completes before the referring JSONL append. Each append is unbuffered at the application boundary and visible before
the next record; this is live visibility, not an fsync/crash-durability promise. `cursor` is the exclusive next byte
offset in the JSONL file, including LF. Read complete lines only, validate each record, and resume at its cursor; keep
an incomplete final line until its LF arrives. Cursor and cause offsets are nonnegative safe integers.

`runId` is a fresh UUID per invocation. Previous task artifacts are removed at admission; before the command starts, the
writer prepares new empty files and atomically replaces the cause file, then the JSONL file, with new inodes. A consumer
must detect replacement/truncation, reopen at byte zero and admit the new `runId`, not reuse a previous run's cursor.
The producer pins its own append descriptors until terminal/refusal, so an older overlapping invocation cannot append
into a replacement run's files. Pin the cause file descriptor for a run if its evidence must survive replacement. The
stream is empty for an unsupported runner; no identity or result is guessed from arbitrary output.

Native channels and provenance: See the [nextest JSON channel](https://nexte.st/docs/machine-readable/libtest-json/) and
[Bun reporter documentation](https://bun.com/docs/test/reporters); the Bun live-progress exception below is the owner's
explicit contract, not a claim that its console output is a structured reporter API.

- nextest uses `--message-format=libtest-json-plus --message-format-version=0.1` and
  `NEXTEST_EXPERIMENTAL_LIBTEST_JSON=1` (pinned nextest 0.9.143). JSON-plus flushes each test terminal; plain
  `libtest-json` buffers a binary and is not a live channel. A terminal describes the final retry, with the final
  attempt's duration; suite summaries are not test results. Failure output is the native combined output or reason.
  These records have `source: "native"`. There is no native source location. No-capture/debugger/tracer commands are
  left unchanged because raw test output would destroy structured-channel attribution. Ignored-test delivery follows
  nextest's own channel: an ignored start is not evidence a test ran, and a binary with no executed test may omit its
  ignored terminals. The human progress display remains the owner of in-flight watchdog names.
- Go reuses the existing `go test -json` decoder, for `smoo-nx-go-test-run`'s stream as for `go test`'s: only test-level
  pass/fail/skip terminals produce records, never package terminals or output heartbeats. Its native test output
  supplies failure evidence, and `Elapsed` supplies the duration when present. These records have `source: "native"`;
  the channel supplies no declaration location.
- Bun reuses the watchdog's existing named result-line scan, not another console parser. Per the owner's ruling of
  2026-10-29 these records have `source: "progress"`, explicitly provisional: publish immediately when a named result
  closes, never wait for later tests. Bun prints diagnostics before its `(fail)` line, so failure evidence is the
  captured stderr interval since the preceding named result through this failure line. It can include unrelated output
  and is not proof of root-cause ownership. Bun's inspector reporter (measured on 1.4.3) loses events at exit and under
  parallel/isolate execution, while its JUnit reporter writes only at the end; neither is a reliable complete live
  channel. Dots and agent-mode output omit passing/skip names, so no identities are invented for dots. Terminal Bun
  JUnit supplies those missing named results as `source: "junit"`. If its status contradicts a provisional record of the
  same identity, a new `source: "junit"` record carries the authoritative status and `contradictsCursor` pointing to
  that earlier record's cursor; matching statuses produce no duplicate. Summary reprints are not new completions.
  Concurrent/parallel workers can interleave file headers and diagnostics, and names containing the describe separator
  or duplicate names are ambiguous in console output. Consumers must retain the progress provenance and defer uncertain
  attribution to terminal structured evidence; never infer a source path from the name.

This contract is covered by the pure native/progress mapping and artifact tests and the real Bun/nextest smoke in
`src/executors/bounded-exec/test-results-run.test.ts`: an early failure is visible while later work is held by IPC,
before either terminal report exists. Readiness comes from complete LF-terminated records checked by the public schema
and the held test's IPC connection, never from console text, ANSI escapes or result symbols. The smoke runs with colored
output, reads the referenced UTF-8 cause before releasing the held test, then checks the same run's terminal stream,
JUnit and verdict. `nx-plugin:cargo-stream-archive` produces the smoke's nextest archive before any Bun shard starts;
the smoke executes that archive and never compiles inside the test progress interval. The reporter smoke likewise
executes the transformed `dist/bin/smoo-nx-bound-failures.js` supplied by the shards' `build` dependency, not raw
TypeScript whose imports may require schema generation. `nx-plugin:ttsc-plugin-hosts` builds, through `ttsc prepare`,
every ttsc plugin host the Bun shards load: this package's own (`tsconfig.test.json` and `tsconfig.lib.json`, which the
Bun preload transforms the suite through) and those of the TypeScript emit executor's fixtures (`PLUGIN_HOST_FIXTURES`
in `src/__tests__/typescript-emit-fixtures.ts`: typia alone, `@smoothbricks/lmao-ttsc` on the utility host, and the
side-output and dialect fixture plugins on the utility and typia hosts). It builds them into its own `TTSC_CACHE_DIR`,
`.cache/ttsc-plugin-hosts`, whose host binaries (`plugins/*/plugin`) are its Nx output. The shards depend on it and name
the same directory, which `@smoothbricks/validation/bun/preload` (`packages/1-base/validation/src/bun/preload.ts`)
resolves against the package before any ttsc the suite runs in a fixture reads it, so those tests load built hosts and
never compile one inside the progress interval. Every preloaded Bun test also runs after the `ttsc-plugin-hosts` of each
workspace package its compile reaches, transitively: ttsc lists those package roots, where their hosts write
`.cache/ttsc-plugin-hosts`, and refuses a generation whose listings moved while it compiled. The checkout's shared
`.cache/ttsc-plugins` cannot be that output: it is cowshed build state, which no Nx output may cover
(`src/build-state-output-policy.ts`), and every plugin build of the checkout writes into it. Test ownership and
readiness follow [`specs/cowshed/08_testing.md`](../../specs/cowshed/08_testing.md), “Unit tests” and “Fixtures”.
`smoo-nx-bound-failures` reads the workspace's last Nx run (`run.json` in Nx's `cacheDir`, the directory
`StoreRunInformationLifeCycle` writes: the checkout's own `.nx/cache` under smoo's workspace policy) against those
records and prints one line per failed task. It exits 0 only when the run failed and every failed task's record, for
that task's hash, is a `bound`; a failed task without one is not. This diagnostic is not land acceptance. The land gate,
`tooling/land-host.sh --gate`, requires `nx run-many -t gate` to exit zero: bounds, assertions and infrastructure
failures all stop the land without a retry or waiver. `smoo-nx-failures OUTPUT`, from `@smoothbricks/failure-summary`,
reports unique failing tasks and deduplicated exact diagnostics from that invocation's retained output, not a shared
last-run record. That package's `summarizeFailures(output)` and `runFailureSummary(args)` are the one parser;
`tooling/land-host.sh` runs main's native build of its bin (`dist/bin/<platform>/smoo-nx-failures`). Its zero exit means
reporting succeeded, never that the failed gate may land. Known diagnostic sections omit fixture progress and daemon
debug dumps while preserving multiline assertions and source locations; unknown formats retain their output.

The shared policy API is exported from `@smoothbricks/nx-plugin/bounded-test-policy` for generators or other workspace
tools that need to normalize package JSON consistently.

```bash
nx generate ./packages/nx-plugin:bounded-test-targets --project @smoothbricks/my-package
```

The generator rewrites `package.json` so `nx.targets.test` uses:

- executor `@smoothbricks/nx-plugin:bounded-exec`
- command preserved from an existing `nx:run-commands` test target or direct `scripts.test`
- `cwd: "{projectRoot}"`
- `idleTimeoutMs: 180000`
- `killAfterMs: 10000`
- package script alias `nx run <project>:test --outputStyle=stream`

Workspace updates preserve no-op test targets rather than adding a second test runner. A no-op `test` aggregate passes
the check when it reaches at least one local test execution leg and every such leg is bounded, including through nested
no-op aggregates: `bounded-exec` with a command, a `cwd`, a positive `idleTimeoutMs` and `killAfterMs`, and no
`timeoutMs`. Upstream and non-test prerequisites such as `^build`, `build`, `typecheck-tests`, and Cargo
compilation/archive targets are ignored by this test-leg check. Each bounded Bun leg must delete Bun's per-test deadline
with `BUN_TEST_TIMEOUT_FLAG` (`--timeout=0`) and set no other; a number is refused, since it bounds a test's wall-clock
time, which is the host's, rather than its progress. Only a leg that runs `bun test` must start in the project root or
its `src/`, where Bun's test-file discovery is cheap; any other command (a cargo workspace's per-crate nextest legs run
from the workspace root, a gate may run a script that lives in another project) may use any `cwd`.

### Bounded exec key

A workspace that runs this plugin from a linked checkout, where no lockfile sees its bytes, can key each bounded-exec
task by the executor's module closure. The executor's `executors.json` record names, under `outputNeutral`, the modules
that closure may stop at: their bytes and their imports are not keyed, while the bytes of every module that imports them
are. A module is output-neutral when everything it hands the executor is either a failure or one of the values that
already differ between runs of one task key: the CPU grant a pool gives and whether a gateway answers at all, the volume
and path of the run's `TMPDIR`, the directory a CPU pool's socket binds in, and timing. No key holds any of those, and
Nx caches only passing runs, so a cached pass is sound only if the command's result holds whichever of them a run gets.
A change to such a module moves which of them a run gets, or fails more runs; it never changes what a given value does
to the command, which the keyed modules decide. Each entry, and what the executor takes from it:

- `ram-temp.js`, with `ram-temp-held.js`, `ram-attach.js`, `ram-detach.js` and `disk-lease.js`: the RAM temp lease. The
  command sees the lease's directory as its `TMPDIR`, on a volume of the lease's capacity. Off macOS, without a
  supervisor, or with no RAM left, the same task runs on the inherited or an ordinary temp directory instead. A lease
  that cannot be taken, released or recorded, or leftovers the supervisor cannot retire within the lease's grace, fail
  the run or are said on stderr. The variable naming the cowshed executable, which the command does see, lives in the
  core `owned-subtree.ts`.
- `gateway-lease.js`: the lease protocol the gateway's disk lease and a parent CPU pool speak, the gateway's socket path
  and the grant it reads from an answer. A CPU grant reaches the command only through `runner-sizing.js`, as a token
  count; an absent endpoint leaves the command unsized, and a refusal fails the run.
- `cpu-pool.js`, with `pool-admission.js`, `host-memory.js` and `lease-wait.js`: the CPU pool a run serves. It decides
  how many tokens a run is lent and when: the queue order, the memory a task's recorded peak is charged and the live
  memory it is held against, the heartbeat of a wait. A pool that cannot be made or refuses fails the run.
- `parent-grant.js`: what a run asks its parent's pool for and says of the answer, `peak-charge.js` and `cpu-grant.js`:
  the charge the task's last record names and the grant a record states. A grant reaches the command as a token count
  and nothing else, through `runner-sizing.js`; a record that cannot be read refuses the run.
- `case-gate.js`: the gate a reserved nextest leaf's cases each take a core at, one of its grant or one reserved for the
  case. It decides when a case starts and on which core; the leaf's thread count still reaches the command through
  `runner-sizing.js`.
- `suite-minimum.js`: the minimum a reserved test leaf names on its reservation, from the walls its last run recorded.
  It decides how many cores the leaf waits for before it starts; the grant still reaches the command as a token count
  through `runner-sizing.js`, and a leaf with no recorded wall names none.
- `memory-retry.js`: whether a command the kernel killed for memory (a SIGKILL this executor did not send, to a command
  no bound of it ended) runs once more, alone in its run's pool, and how the two runs' output joins. The second run is
  the same command; only the pool it is lent from differs, and a pass after it is a pass of that command.
- `mbx-queue.js`, with `admission-queue.js`: the snapshot of mbx's admission queue a Cargo or reserved leaf waits in and
  the run's view of it. Its text is said on stderr and its waiting decides whether the idle bound is credited, which can
  fail a run and never changes one that passes. `bounds.js` stays keyed: it decides when a bound fires.
- `hang-diagnostics.js`: the snapshot taken shortly before the no-progress bound fires. It probes with `ps`, `lsof` and
  `sample`, which suspends the runner for about a second, and signals nothing but its own probes. Its two `ps` censuses
  are its two CPU samples, paused apart inside its window to be at least five seconds apart. Its text, lock waits and
  CPU rises are read only once the bound has expired the run, which fails it.
- `testing.js` (and `ensure-built`, whose workspace-root finder it uses, and the producer receipt modules it imports):
  the host census the executor quotes when a lease release fails, and the directory a CPU pool binds its socket in. A
  directory that cannot be made refuses the run.

`runner-sizing.js`, `pool-environment.js` and `progress.js` are not output-neutral although they schedule: `sizeRunner`
decides what a token count does to the command's parallelism flags and test-thread variables, `pool-environment.js`
writes the pool endpoint, its count and the jobserver flags into `MAKEFLAGS` and `CARGO_MAKEFLAGS` (`cpu-pool.js` serves
the pool and writes none of them), and `withProgressReport` adds `--dots` to `bun test` and `-json` to `go test`. They
stay keyed until those functions move into modules of their own. A module that comes to decide what a value does to the
command, its environment or a passing verdict leaves `outputNeutral` in the same commit. The
[executor-key law](../../specs/cowshed/laws/executor_key.bend) shows when a module is keyed: a neutral boundary stops
its path, not a separate path that reaches the same module without crossing it.

## Test Fixtures That Run Nx

The executor's real-process tests acknowledge handler installation and process-group membership before delivering a
timeout signal. Cooperative termination requires its handler receipt and no force kill; descendant lifetime pipes prove
actual closure. The abort-report walk requires the runner's named cancellation record as well as total-bound
classification, so an executor-only expiry cannot stand in for a report the runner never wrote.

Most tests never start Nx. Plugin behaviour is the value `createNodesV2` returns, so a test asserts on that value, and
where it needs Nx's verdict on it, it calls the Nx function that gives the verdict, in process: `createTaskGraph` for
the order a run-many runs tasks in, `getOutputsForTargetAndConfiguration` for what a cache hit restores,
`globWithWorkspaceContextSync` for the files a fileset input hashes, and a `runtime` input's command under `sh -c` from
the workspace root for the value Nx keys on. `smoo-nx-exec`'s decisions are functions of Nx-shaped data — selector and
arguments, the environment it hands Nx, the daemon's file table and output verdicts, the cache records, the artifact
tree a restore would leave — and are called directly; its process handling (stdio, exit status, signals, cwd, `execve`)
runs against a stand-in `nx` script with the daemon off, which loads no Nx at all. A test starts `nx` only when that
process is the subject: a fresh daemon serving `smoo-nx-exec`'s probe (outputs it holds no record of, and the socket it
binds for a root entered from another workspace's shell), daemon-hosted plugin workers, task history, a hunk of the
repository's Nx patch, and fixture teardown.

A test that runs real Nx in a temp workspace runs it daemonless unless the daemon is the behaviour under test: a
daemonless Nx leaves nothing running once it exits. A daemon a fixture does start works in the fixture root, idling and
watching files until something stops it, so `@smoothbricks/nx-plugin/testing` (used by this package's and the CLI's
tests) owns those roots:

- `ownedFixtureRoot(parentDirectory, suite, prefix)` creates a root in the run directory of the test process that owns
  it, `<parentDirectory>/smoothbricks-fixtures/<suite>/run-<pid>`. The caller always names the parent: `tmpdir()`, or
  the directory of the volume a fixture has to lie on. The parent is resolved through every link first, so one spelled
  two ways is one run, and a process holds one run for each parent and suite. The first root a process creates for a
  suite under a parent first reclaims every run of that suite there whose owner pid is gone: nothing in it is signalled
  (what its owner left running is its supervisor's to retire); every socket alias naming a workspace of that run (see
  `publishFixtureSocketDirectory`) is unlinked, whether that workspace still exists or not, then the run is deleted. A
  run whose owner is alive is never touched by another process, and other entries of the socket namespace are left
  alone. A killed process therefore leaves what it owned in a `run-<pid>` of its own, inside that parent's
  `smoothbricks-fixtures` directory, never as a bare prefix among whatever else the parent holds, and the next process
  to use that parent and suite reclaims it. The owner itself, on SIGTERM, SIGINT or SIGHUP (a bounded test leg's timeout
  sends SIGTERM, then SIGKILL 10 s later), first names on stderr its own descendants that still run, then deletes every
  run it holds, all at once, and makes no new root meanwhile; a repeated signal waits for that. Then it dies of the
  first signal it got.
- `reclaimDeadFixtureRuns(parentDirectory, suite)` runs that sweep on demand, for a test that has just watched a
  fixture-owning process die.
- `fixtureSocketDirectory(workspace)` names, without creating anything, the `nx` socket leaf below a short parent alias
  in the sandbox's socket namespace (`socketNamespace`). The alias is named for a hash of the workspace's physical path,
  so every client and daemon stop of a workspace names the same leaf, and no two fixtures share one. A namespace too
  small for Nx's longest socket name is refused here, before anything is published.
- `publishFixtureSocketDirectory(workspace)` makes that alias and returns the leaf. The workspace must be a physical
  directory in a run this process holds (`ownedFixtureRoot`), so the run's sweep can reclaim the alias if the process
  dies; anything else is refused. The alias points at the fixture's own `.nx/sockets` (mode 0700, never through a
  symlinked `.nx`); Nx makes the real `nx` leaf. The directory holds a `.gitignore` that ignores everything in it,
  itself included, so nothing made there is a workspace file, as cowshed's git exclude keeps a shed's `.cowshed/run`
  out: Nx 24's workspace context reads every path its watch reports created, and a jobserver fifo the run CPU pool makes
  in the socket namespace (`executors/bounded-exec/cpu-pool.ts`) blocks that read, and with it the daemon's only thread,
  until the pool ends. A `task-results.test.ts` daemon whose workspace ignored nothing hung that way in a land gate;
  `testing.test.ts` holds such a fifo open under a daemon of a workspace that ignores nothing and requires the daemon to
  answer. This package's `withNxFixture` publishes its workspace and passes the directory to the body, and the CLI's
  `runFixtureNx` publishes each root it runs in. Both `fixtureNxEnv`s take the directory as an argument and publish
  nothing.
- `ownedWorkspaceSocketDirectory(workspace, slot)` creates the real leaf `a` or `b` beside `nx` below a published alias,
  for tests of multiple daemon socket directories. Its caller stops the daemon before removing the leaf.
- `retireFixtureSocketDirectory(workspace)` unlinks only the verified parent alias after the daemon exits, named from
  the workspace's path alone, so a deleted workspace retires too. A colliding non-symlink or retargeted alias refuses
  instead of removing another owner's entry; removing the fixture root reclaims its physical socket directories.
- `stopNxDaemon(workspace, stop)` runs the caller's `nx daemon --stop` and waits until the daemon recorded in
  `<workspace>/.nx/workspace-data/d/server-process.json`, and its descendants, has exited. A workspace with no live
  record has nothing of a daemon to stop here.
- `processesOf(pids)` lists exactly the named processes that still exist (`ps -p`); `processTree(roots)` adds every
  process descending from them, roots first, by walking down their children (procinfo's `childPids`,
  `process-children.ts`; the walk itself is `walkTree`). `descendantsDiagnostic(subject)` names the test process's own
  running descendants for a failure report. Each listing waits at most the leg's no-progress backstop and then fails
  naming its command rather than answer empty.

A fixture retires on every exit path, a throwing body included: stop its daemon, unlink its socket alias, then delete
its root. A daemon that outlives the stop keeps the alias and the root, so the next run's sweep still finds both.

A fixture workspace that runs real Nx with this plugin links an installation it owns, never the host's.
`@smoothbricks/nx-plugin/owned-installation`'s `ownedInstallation(censusRoot, name)` copies the closure the graph
witness's installation census resolves from `censusRoot` (Nx, this plugin and TypeScript, each package as the nodes the
census holds of it, so a workspace package's `.cache` its own tests write is never read, with its dependency edges
relinked beside it and the top-level bins in `.bin`), and keeps the copy as `name` in `censusRoot`'s tool cache,
`node_modules/.cache/smoothbricks-nx-plugin/owned-installations/<name>`. Nothing sweeps that directory: a cowshed fork
clones it with the build volume and main adopts it at land (specs/cowshed/16_build_volumes.md), so it is cold only after
`node_modules` is reinstalled or the build volume reseeded. Making the copy is most of what a test file costs (about
21,000 files: a 59 s copy and a 31–119 s removal per run on a loaded host), and clonefile cannot share it, since Bun's
global store and every directory a cowshed job may write lie on different volumes. On the first `nodeModules()` of a run
the census of the host closure and the proven census of the copy are compared package by package, by what each holds:
resolution edges, node types and modes, and file bytes. A package whose copy no longer holds what the host's holds is
copied again, and every package when the edges moved or the copy is unproved; a copy that was there and failed its proof
is named on stderr with the reason. Both censuses take unmoved files' hashes from the ones recorded beside the copy, so
a run that changes nothing reads no file bytes. `retire()` fails, naming the changed nodes, if a fixture wrote into the
copy, and leaves it for the next run to prove. The host's closure moves under a fixture that reads it: a shared Bun
store relinked by another install, or, in a workspace that developer-links this plugin, the checkout its author is
editing and rebuilding. Either fails the producer receipt's installation proof for work that is not the test's.

Test files that name one copy share it. Bun runs many test files in one process, which takes the copy once, on the first
`nodeModules()` of any of them, and each file's `retire()` proves that no fixture wrote into it since that take.
Concurrent test processes, such as the shards of one run, share the copy too: an exclusive flock(2) on `lock` beside the
record admits one take at a time, held by a perl child the kernel releases however its holder ends, and each taker names
the copy it took in `holders/<pid>`. A copy that another live process holds is never changed in place: one that no
longer holds what the host closure holds is made again, whole, in a new `installation-<uuid>`, and a copy that neither
the record nor a live holder names is removed by the next take. A changed host closure is therefore copied once per run,
not once per test file. This package's tests share one copy, `nx-plugin-tests`, and bind `censusRoot` to this
repository; a consumer binds it to its own workspace root.

The copy lies beneath `censusRoot`'s `node_modules`. Where `node_modules/.cache` is a real directory, as on a fresh CI
checkout (a cowshed build volume links it elsewhere), Node's ancestor lookup from the copy reaches the host's own
packages, so a census of a missing or incomplete copy would resolve the host's. A census of the copy that resolves any
package outside the copy therefore proves nothing about it: the copy is unproved and made again, and stderr names the
resolution. Node keeps each resolution for the life of a process, so a copy made whole goes to a new directory,
`installation-<uuid>`, which the record beside it names. The same lookup lets a package in the copy that requires a
dependency it does not declare load the host's top-level one; the census binds declared edges only and cannot see that.

## Managed workspace files

`nx generate @smoothbricks/nx-plugin:managed-files` stages the same managed files as `smoo monorepo update`, without
installing packages or resolving secrets. Use Nx `--dry-run` to inspect the changes. The workspace defaults register
this generator for `nx sync` and `nx sync:check`.

The plugin owns the packaged templates, pure rendering and content-preservation functions. The generator reads workspace
files through Nx `Tree` and uses Nx's resolved project graph for inferred targets. The CLI only supplies the filesystem
and process boundary. There is no separate serialized change plan.

A project's TypeScript sources, which decide its `tsconfig.test.json` include, come from Nx's workspace file index for
the Tree's root (.gitignore and .nxignore applied) with the Tree's pending edits over it, as devkit's `getProjects`
lists project files: one pass over that listing answers every project, so a render lists no directory and probes no
file, and a gitignored build output never shapes a committed config. The render (policy, JSON edits, formatter runs) is
a function of the derived context, that listing and what it reads through the Tree, and the generator keeps the last
one: a later run whose context and listing are equal, and whose every read gives the same bytes, stages that render
again rather than rendering. A Tree with pending edits is always rendered. Prettier and Biome read their own
configuration from disk, so it is not part of that check; Prettier already holds it for the life of the process.

The daemon runs a global sync generator on every graph computation and reports what it would change, but only `nx sync`
writes it: a task run applies task sync generators alone. A managed file edited in a consuming repository is therefore
drift every computation reports and nothing converges until `nx sync` reverts it. Change the packaged template instead,
here.

The idempotence witness compares the second pass's managed-target roster with the populated first pass before checking
unchanged actions, an empty staged diff and retained bytes. An empty result is not evidence that generation inspected
the managed files.

Files with a `# smoo-local` tail or `# smoo-local-begin` / `# smoo-local-end` blocks retain those sections. Matching
source symlinks are preserved; conflicting local blocks and broken or external links are reported instead of
overwritten. The generator does not remove a repository-owned file when a capability is disabled.

`tooling/devenv` is an executable wrapper, whether copied into a consumer or symlinked to the packaged script. It
selects `tooling/direnv` beside the invocation path in that checkout, not beside the symlink's resolved source. A
missing configuration is refused by name before any devenv process starts.

The checkout root has no native devenv `allow --from` binding: `.envrc` owns activation and enters `tooling/direnv`
before `use devenv`
([canonical activation](../../specs/cowshed/04_sandbox.md#evaluating-an-edited-devenvnix-inside-its-workspace)). Never
pass `tooling/devenv` to `devenv --from`: it is a program, not a configuration directory. Native auto-activation
canonicalizes that source symlink and attempts to import `<resolved-script>/devenv.nix`. If an old root binding causes
that error, run the installed native `devenv revoke` from the checkout root to remove the binding, then enter through
`.envrc` or invoke `tooling/devenv` directly. Do not repoint the binding or add another wrapper: a root-scoped native
activation would also give the managed shell the wrong `DEVENV_ROOT`.

`tooling/direnv/repo-path` writes the `PATH` every managed shell entry and git hook uses. In a cowshed workspace whose
`.cowshed/env` lacks `TMPDIR` or `COWSHED_RUNTIME_LINK`, a fork interrupted before its first supervisor start, it says
so on stderr, runs `cowshed exec <ws> -- true` once through the installed cowshed, and continues on the file that start
served. It refuses, naming the workspace and the start's exit status and error, only when that start fails or leaves the
file unserved (cowshed `specs/cowshed/02_workspaces.md`, "Workspace environment").

CI's shared `github-actions-bootstrap.sh build-shell` captures that activated shell once. It persists its complete
`PATH` through `GITHUB_PATH` in the same search order, alongside the changed exported values in `GITHUB_ENV`; workflow
steps do not enter a second shell or reconstruct a tool list. The combined profile is not sufficient: mbx excludes the
profile directory containing its Cargo shim before launching real Cargo, so the shell's individual package bins must
remain available for declared tools such as the macOS linker (`specs/cowshed/16_build_volumes.md`, "One Cargo
environment on every path").

For host CI matrix jobs, pass `cache-scope` to `./.github/actions/setup-devenv`, for example
`cache-scope: test-${{ matrix.id }}`. Use the same stable identity in the workflow's push and pull-request legs. A blank
input preserves `github.job` and every existing nonmatrix path. The identity isolates Nx artifacts and metadata,
devenv/direnv state, the stable work root and Cargo target; it is hashed, not used as a filesystem path. The generated
macOS architecture matrix passes `macos-platform-${{ matrix.arch }}`. Task records seed from that same identity in the
starting push scope, including when `records-workflow` selects another workflow; an explicit `records-job` selects a
different source identity without changing this job's paths. Each scope keeps its own records once measured
([CI cache ownership](../../specs/cowshed/10_ci.md#cache-and-setup-ownership-in-the-workflow),
[host scheduling](../../specs/cowshed/05_gateway.md#host-scheduling)).

### Workflow security and bounded execution

Managed action references use full commit SHAs with their release tags in comments. Read-only jobs explicitly set
`persist-credentials: false`; checkout includes the required history and blobs so later private historical reads do not
need credentials left in Git configuration. Jobs that push release or managed-file refs retain credentials explicitly,
with their reason beside checkout. A platform producer that fetches a private release-candidate ref also requires
authenticated Git transport; its checkout names that reason.

| Job                                                               | Persist checkout credentials | Reason                                                                                                                                                                                  |
| ----------------------------------------------------------------- | ---------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Validate, E2E, cross-test execution, deploy-only, preview cleanup | No                           | Complete history and blobs make historical reads local; these jobs do not push or fetch later private refs.                                                                             |
| Linux release candidate                                           | No                           | The candidate is versioned locally and transferred as a Git bundle, not pushed.                                                                                                         |
| macOS / cross-platform release producer                           | Yes                          | `releaseCollectPlatformOutputs` fetches private candidate/repair refs after checkout (`packages/cli/src/release/index.ts:335`); a full initial clone cannot contain refs created later. |
| Release publisher and pending-release healer                      | Yes                          | Publishing and repair fetch and push release refs.                                                                                                                                      |
| Managed-file healer                                               | Yes                          | It pushes the regenerated review branch.                                                                                                                                                |

Job timeouts remain generous and finite: Validate and compact release jobs use 45 minutes; Apple/cross-platform
production and combined platform releases use 90 minutes to accommodate cold native builds; production deployment and
managed-file healing use 30 minutes; deployed E2E and preview cleanup use 15 minutes. Cross-target test execution uses
30 minutes. These are job hang bounds, not replacements for package test deadlines.

Forgejo artifact steps use managed local JavaScript actions, not GitHub clients or absolute `uses:` URLs. They fetch and
verify the pinned GHES-gate-free upstream commit before running its original bundled entry point under the runner's Node
runtime. This preserves artifact inputs, outputs and execution conditions while allowing the unchanged jactionlint
default rules to validate the same workflow grammar for both providers.

A configured flattened producer runs its preflight even when no platform family matches. Its declared environment is
merged directly into every emitted step of its producer job; step-local fields take precedence. Producer names are
encoded as YAML strings so identifiers such as `TRUE` and `NULL` retain their exact spelling, not scalar coercions.
Runner-dependent values are evaluated in the valid step-level context, not job env. No producer value is exported
through `GITHUB_ENV`: GitHub
[forbids setting `NODE_OPTIONS` through that environment file](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-commands#setting-an-environment-variable).
If a declaration name cannot be carried, generation fails with that name in the diagnostic instead of silently dropping
it. Conditional preflight and platform-build steps are numbered from the actual emitted job sequence, so every following
step anchor remains exact.
