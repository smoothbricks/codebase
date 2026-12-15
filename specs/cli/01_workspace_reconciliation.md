# Workspace reconciliation

A repository's managed files, tool dependencies and runtime pins are reconciled by the toolset that renders them.
Reconciliation separates synchronization of the installed toolset from installation of a compatible upgrade.

## Self-hosted shell bootstrap

SmoothBricks' PATH launcher imports the built CLI from `packages/4-devtools/cli/dist`, exactly as the published binary
does. It loads no source transformer and has no source fallback. Shell entry, not each CLI invocation, owns missing or
stale outputs: after the install and developer-link tasks, `tooling/direnv/enter-shell.ts` emits the Nx plugin, CLI and
their required `workspace:*` runtime entries, dependency first and once per package. Every package uses
`ttsc -p tsconfig.lib.json --emit`. Bootstrap invokes neither Nx nor smoo, so it needs no project graph or pre-existing
CLI build.

The environment-capture pass (`DEVENV_SKIP_TASKS`) builds nothing. The entry proper finishes bootstrap before runtime
pin synchronization can call `smoo monorepo init --runtime-only`. Install, postinstall and developer-link setup run
their raw scripts, not the CLI. The existing `node_modules/.cache/smoo/dist-verified` marker gates emit; absent or empty
`dist`, missing markers or newer source/config files rebuild.

Each package's `node_modules/.cache/smoo/dist-verified` marker also records the SHA-256 of the output tree it verified:
paths, kinds, bytes and link text. Only an emit of the plugin's dependency closure that leaves a member's output bytes
other than those its marker verified invalidates the plugin's daemon record and project graph, so a source that only
gained a newer mtime (a checkout, a same-byte restore, a formatter's identical rewrite) recompiles and keeps them. A
marker that records no digest, as one written before markers recorded it, verified no bytes, so that member's first emit
invalidates. A CLI-only rebuild preserves them, and every build preserves Nx task results and their database.

That invalidation destroys what every Nx run of the checkout in flight reads, a gate's included, so it is a destructive
operation with the holder check in front of it (../cowshed/02_workspaces.md, "Holders cowshed does not run"). Before it
emits the closure, an entry in a checkout with `.cowshed/workspace.json` runs `cowshed tree-holders` over the directory
`.nx/workspace-data` resolves to, exempting the daemon its `d/server-process.json` names, as clearing a checkout's Nx
state does (../cowshed/16_build_volumes.md). That daemon's plugin workers, which the mount census exempts with it, are
holders here: one holding a file there defers the invalidation, the safe side. Another holder, or a census that cannot
be taken, refuses the closure's emit, marker and invalidation together, and the shell still enters; the emit would
rewrite the plugin's dist a running Nx run loads executors and inference from. The refusal also holds back every stale
package whose workspace dependency closure reaches a held member, the CLI among them: it compiles against their dist
(`noEmitOnError`), so a change to both, as a rebase onto a main that changed the plugin and the CLI brings, would fail
its emit and stop the entry. Packages outside that closure rebuild. Stderr names the packages held back and up to ten
holders by their census lines, counting the rest, or the census's failure and its cause. The held packages stay stale,
so the next entry that finds no other holder rebuilds them. A checkout without that record runs no gate and takes no
census. The census is the same from a sandboxed entry: run inside `cowshed exec`, it names a host process holding a file
there (measured 2026-10-30), so a gate on the host refuses a sandboxed entry's rebuild as it refuses a host entry's.

The emit takes seconds, so the entry asks the census again right before the invalidation, as a retirement asks again
before it retires (../cowshed/02_workspaces.md). A holder found then, such as a gate that started during the emit, keeps
the daemon record and project graph. The changed members keep their new dist but get no new marker, so they stay stale
with the digest their marker verified, and the next entry that finds no other holder recompiles them, finds their bytes
still differ from that digest, and invalidates. Two windows remain. A run that starts while the closure emits runs
against the plugin's dist as the emit rewrites it. A run that opens the Nx state after the second census walked past it
and before the deletion loses that state; the walk took about half a second on a loaded host (measured 2026-10-30).

For managed uv projects, install-task status joins the existing input stamps with a live environment-relocation witness
instead of relying only on the task's file-digest cache. Normal project commands inherit `UV_NO_SYNC=1`; the managed
installer's explicit sync is the sole writer of editable mappings and normalizes them before publication
([Python/uv relocation](../cowshed/03_caches.md)). A fork enters installed and imports its own tree.

## Operations

- `smoo monorepo sync` reconciles the installed, pinned toolset. It is deterministic and offline: it resolves nothing
  and installs nothing new.
- `smoo monorepo update` resolves an upgrade, installs the compatible toolset, and then synchronizes using that new
  toolset.

## Policy checks do not use the network

`smoo monorepo check` reads the repository and nothing else: it lists no remote and asks no registry. A sandbox, a
runner with no route to a host and a flaky link must not decide whether a repository passes, and an unanswered network
call must not hold a run open. A policy that needs a fact only a remote knows is split in two: a step that has the
network, run when the pinned input moves, computes the fact once and records it in a committed file, and `check`
verifies that record against the pinned input.

The devenv release verdict is the one such split today. `tooling/direnv/devenv.lock` pins the commit install-devenv
installs, and devenv.cachix.org keeps the builds of release tags from `v2.0.4` on for good and drops every other
commit's after about six weeks, so a tag of the remote the lock names (a `github` input's owner and repo, or a `git`
input's url) from `v2.0.4` on must name the commit. A pushed tag is permanent, so whether a tag names a commit is a fact
about the commit, not about the run. `smoo devenv record-release` asks the remote once, with `git ls-remote --tags`, and
writes `tooling/direnv/devenv-release.json`:

```json
{ "remote": "https://github.com/cachix/devenv", "rev": "<the locked commit>", "tag": "v2.4.0" }
```

`tag` is the lowest tag from `v2.0.4` on that names the commit. `smoo devenv update`, which bumps the lock, and
`smoo monorepo update` write the record too, and skip the remote when the record already holds the locked rev. `check`
accepts the lock when the record's remote and rev are the lock's and its tag is a release from `v2.0.4` on; the floor is
applied to the recorded tag, so a record written under an older floor is refused as well. A bump whose record was not
written, a record for another rev or remote, and a record that does not parse fail `check` offline and name
`smoo devenv record-release`. A commit no release names, or a remote that cannot be listed, is refused when recording
and leaves the record as it was.

## Update resolves one release manifest

An update resolves a release manifest once. The manifest records the compatible CLI and plugin versions, the tested Nx
ranges, the configuration schema version, the template version, and the ordered migrations. The CLI and the plugin may
have different package versions; compatibility is the pair, never an assumption that their semvers match.

The update stages the selected package and toolchain changes, installs them, and invokes the newly installed CLI through
its explicit resolved path. Generation never continues in the old process, and never rediscovers an older global binary
through `PATH`. The new CLI reads the graph with the new plugin, renders, validates, and checks the fixed point before
it applies the reviewed workspace changes.

Smoothbricks itself keeps `workspace:` source development: an update never replaces linked source development with
registry packages implicitly.

## Dirty workspaces and resumable installs

A staging worktree is one mechanism, never the only one: a dirty downstream workspace has a defined snapshot and
conflict policy, and an update never discards user edits. The update records the exact selected versions before any
network operation, and a failed install resumes with those versions rather than resolving a different release halfway
through.

## Declared developer link pins

`smoo.developerLinks` selects the package code a local consumer executes. The stable form is
`{ "directory": "../provider/packages/api", "snapshot": "<64 lowercase hex digits>" }`: the ID of a sealed snapshot, not
a Git ref or a provider directory to materialize. The existing snapshot census and producer provenance pin source,
outputs and dependencies together. Resolving a pin reads the snapshot from the consumer's own `.cache/linked-snapshots`
store; a checkout whose store lacks it imports it from the store of its project's main checkout, the link anchor its
`.cowshed/workspace.json` `projectRoot` names: it copies that sealed snapshot into a temporary entry of its own store,
verifies its census and identity there and renames it into place, then binds it as a local one. A snapshot is
content-addressed, so the import moves only bytes the ID already pins. Resolving verifies that census and identity and
requires the receipt's package name to match the declaration. It never captures, builds, fetches from anywhere but the
main checkout's store, or falls back to a live directory or the installed version.

Capture must not fabricate outputs. A producer receipt records a target's actual successful completion, outputs and
their hashes; a target that cannot prove its outputs refuses rather than inventing an empty output set. The provider's
existing `producerReceipts.targets` list includes `cli:build` and `nx-plugin:build` so their real completions can vouch
for these pins. The existing `lmao:rust-dist`, `lmao:cargo-wasm` and `lmao:cargo-thread-ffi` targets keep the same
production and verification rules.

The directory only locates the provider for an informational HEAD comparison. A changed HEAD reports the captured and
current commits as a stale pin; an absent or unreadable provider reports that freshness cannot be inspected. Both
continue successfully with the same verified snapshot. Shell entry's `smoo:developer-links` status reports freshness
without requesting an install, and postinstall restores the same pin after Bun replaces the alias. Missing, corrupt,
malformed and wrong-package pins refuse with a nonzero result before any alias changes.

The consumer deliberately captures and reviews a new snapshot with the existing snapshot machinery, then changes the
declared ID to move the pin. Moving the provider branch alone never moves it. The snapshot store travels with a cowshed
build volume, and a checkout forked before its main captured a pin imports it from main's store on its first resolve, so
one capture in main serves every checkout of the project. A pin that neither the checkout's store nor its main's holds
refuses, naming both stores; it is not reconstructed from today's provider. Existing manual-link ownership and receipt
rules still apply.

The directory-string form remains an explicit live link. The existing
`{ directory, snapshot: { targets, artifactModules } }` form remains an explicit capture of current, attested provider
bytes on each entry. Both forms keep their existing behavior; neither is a fixed pin. Without `smoo.gitSources` (below),
CI still uses lockfile-published packages and does not apply developer links. Managed-file drift checks remain
independent: pinning changes their input, not which differences they accept.

A developer link selects the package's whole install surface, its bins included. Bun links every installed package's
declared bins into its tree's `node_modules/.bin` through the package's alias, and a link that replaces the package
would otherwise leave the installed version's bin set there: missing what the linked version added, dangling what it
dropped. After links apply (shell entry's `smoo:developer-links`, the root postinstall) and after every install smoo
runs, each readable live link's declared bins point through its alias as an install of the linked version would point
them, and the entries that point into that alias for bins it no longer declares are removed; another package's entries
are never touched. Measured on a consumer whose link outran its pin: `.bin/smoo-nx-publish` did not exist, so its land
gate's accepted-cache publication exited 127 on every land.

A live link runs whatever its checkout last built, so linking one whose build does not describe its sources refuses,
names each such build unit and its cached Nx rebuild, and leaves every alias unchanged. Packages resolved from Bun's
store are not judged. A producer writes `.build-inputs.json` into each output directory it owns: the SHA-256 of every
input it read and, where it knows them, the Git pathspecs whose every match is an input. The record is part of the
target's Nx outputs, so a cache hit restores the record that describes the restored outputs. A unit with a record is
current while every recorded input keeps its bytes and no matching source was added; a rewrite with the same bytes
changes nothing. A published unit without a record is refused as unrecorded, however new its outputs are: modification
times cannot tell a rewrite with the same bytes (a rebase, a branch switch, a stash) from a change, and a cached rebuild
that finds its outputs current leaves their times as they were, so no rebuild could clear a time-based refusal. Every
producer of a linked package's outputs therefore writes a record, including one that only copies files
(`smoo-nx-build-inputs --input`). Producer receipts above stay the proof for pins: they bind a clean HEAD and live
outside Nx outputs, so neither a dirty working tree nor a cache hit can vouch through them.

A Cargo build's record never lists `Cargo.lock` among its files. Cargo opens the whole lockfile, but an artifact holds
bytes only of the packages its crates' dependency closure reaches, and the producer's Nx key holds exactly that closure
(its `cargo-lock:` node), so Nx rightly restores the output after the lockfile changed for another crate. A record of
the file's bytes would call that restored output stale, and no cached rebuild could clear it. The record therefore
states the same closure by the same computation (`buildClosure` in `@smoothbricks/build-inputs/cargo-closure`, which the
nx-plugin's key imports) as `cargoLock`: the lockfile's path, and each package of the closure as the lockfile spells a
dependency in full (`name version (source)`, a path package `name version`) with the packages its built dependencies
resolved to. For a compiled artifact the closure starts at the crates rustc read, without their dev-dependencies, which
no test of them compiled; for a producer that ships crates with the entries they resolve
(`smoo-nx-build-inputs --input … --lock-closure <directory>`) it starts at every crate under the directory, tests
included, as the task's `cargo-lock:<directory>` key does. The record is never wider than the key. The link check reads
the lockfile's text and starts no Cargo process: the unit is stale when a recorded package has lost its entry or that
entry's dependency list resolves a recorded dependency to another package, and the refusal names the entry. A registry
checksum is in neither statement: a published version's bytes never change, and every `--locked` build verifies them.
The workspace `Cargo.toml` and the `Cargo.toml` of every local crate of the closure stay file inputs of both.

The records judged are those beside the outputs the checkout runs. Writers add optional `producer` provenance to the
existing version 1 record from the actual Nx task environment: its project, target and optional configuration. Shell
entry inventories source-owned package `.cache` receipts and published receipts, without following cache symlinks or
entering build-volume `target` or `node_modules` trees. It selects the current package's producer with no configuration
or the manifest target's named `defaultConfiguration`, but never `production`. Declared development CLIs under
`.cache/bin/<platform>` and inferred addons under `.cache/native-dev/<platform>` are therefore covered without a
hand-normalized shadow graph, an output registry, an inferred-target list or starting Nx. A refusal names that exact
producer target and configuration as its cached rebuild: the package's `build` need not reach it. Foreign projects,
other hosts, nondefault/production records and obsolete native records without provenance do not select a unit, and
their surrounding trees are not judged. The TypeScript emit's directory is an independent boundary and still accepts a
standalone bootstrap record without producer provenance; an enclosing obsolete `dist` record cannot hide the nested
emit's record, and without its own record the nested emit is refused as unrecorded. These currentness checks run at
shell entry, in the `smoo:developer-links` status and again in the prologue's question below, never per artifact
execution.

Shell entry fails closed on that refusal. Once devenv's tasks have run, the managed prologue plans the declared links
again (`setup-environment.ts --links --refusal`) and stops the entry with the planner's reason. The question is asked of
the providers at that entry and no verdict of an earlier entry is kept, so the entry after the provider is rebuilt
succeeds with no step between. The environment-capture pass (`DEVENV_SKIP_TASKS`) runs before the tasks that repair and
asks nothing, and a manifest that declares no links starts no process for the question. Only the planner's refusal stops
entry: a failed install, or a link the tasks could not bring current, still loads the shell so the tools to repair it
stay available.

## Cross-repository Git-ref slices (`smoo.gitSources`)

Bun's native Git dependency specifiers clone whole repository roots without selecting monorepo package subdirectories or
building multi-target provider graphs (`tsc-js`, native binaries, and Rust NAPI/WASM outputs), while gating commits on
registry semver releases stalls cross-repository changes. Root `package.json` `smoo.gitSources` pairs exact Git commit
pins with `smoo.developerLinks` without changing `bun.lock`:

```json
{
  "smoo": {
    "gitSources": {
      "provider": { "remote": "<git-remote-url>", "rev": "<40 lowercase hex digits>" }
    },
    "developerLinks": {
      "@scope/pkg": "../provider/packages/1-base/pkg"
    }
  }
}
```

1. **Unmodified `bun install` + immediate `postinstall` binding:** `dependencies` and `catalog` retain their baseline
   registry specifiers so `bun install` and `bun.lock` run untouched. Root `postinstall`
   (`bun tooling/direnv/developer-links.ts`) and `smoo monorepo link-git-sources` share the single managed
   `developer-links.ts` implementation and reconcile `node_modules/<pkg>` plus `node_modules/.bin`
   (`refreshDeveloperBins`) immediately after install:
   - **Sibling checkout present on disk (default local development):** When `../<repoAlias>/...` exists beside the
     consumer's main checkout (`linkAnchor`) and neither `CI` (`GITHUB_ACTIONS=true`) nor `--frozen-git-sources` is set,
     `developer-links.ts` binds the live sibling directory and enforces `.build-inputs.json` currentness exactly as for
     any live developer link.
   - **CI, `--frozen-git-sources`, or absent sibling checkout:** When `smoo.gitSources.<repoAlias>` is declared for a
     `../<repoAlias>/...` link and the sibling checkout is absent (or `CI` / `--frozen-git-sources` is active),
     `developer-links.ts` / `smoo monorepo link-git-sources` reuses an already-verified `.cache/linked-snapshots` entry
     matching `(remote, rev, directory)` when present; otherwise it shallow-fetches `rev`
     (`git fetch --depth=1 --filter=blob:none`) into the host Git-source cache (`$COWSHED_BUILD_CACHE/smoo-git-sources`
     when set, else `~/.cache/smoo/git-sources`), runs the minimal provider target closure via `bun` and `nx` (reusing
     `NX_SELF_HOSTED_REMOTE_CACHE_SERVER` when configured), seals the verified package slice (`packedFiles` and
     `.build-inputs.json`) into `.cache/linked-snapshots`, and binds `node_modules/<pkg>` and `node_modules/.bin`.
2. **Remote-verified pinning vs. offline policy check (`UNPUSHED_LINK_REV`):** Following "Policy checks do not use the
   network" above, `smoo monorepo check` stays completely offline: it verifies that every
   `smoo.gitSources.<repoAlias>.rev` is 40 lowercase hex digits (never a branch or floating tag) and that every
   `../<repoAlias>/...` entry using Git-source materialization names a declared `<repoAlias>`.
   `smoo monorepo pin-git-sources` performs the network step when the pin moves: it reads each sibling checkout's `HEAD`
   40-hex commit OID, verifies via `git ls-remote` / remote-tracking refs that `rev` is reachable on `remote` with zero
   dirty or untracked files in the linked closure — refusing unpushed or dirty provider trees with `UNPUSHED_LINK_REV`
   naming the unpushed commit or dirty paths — and writes `smoo.gitSources.<repoAlias>.rev`. Reaching the Git remote,
   never a registry version bump, is the sole publication requirement to land a cross-repository change.

## Acceptance

The fixtures run from published tarballs, not only workspace source imports, and cover: an old published CLI upgrading a
downstream repository; distinct compatible CLI and plugin versions; multi-version migrations; a linked CLI; dirty local
extensions; a failed installation that resumes; and a second synchronization that changes nothing.
