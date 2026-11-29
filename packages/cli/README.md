# @smoothbricks/cli

`@smoothbricks/cli` provides `smoo`, the SmoothBricks monorepo automation CLI. It is the control plane for shared CI,
release, Git hook, package metadata, and publish validation conventions across SmoothBricks-style repositories.

The tool is intentionally convention-over-configuration. SmoothBricks repos use [Nx], [Bun], [Nix], and [devenv]
(activated natively, or through [direnv] in repos that have not migrated), so `smoo` assumes those pieces exist instead
of adding another local config file. Repos should be made correct by running the mutating initialization path, then kept
correct by the read-only validation path.

## Install

Add the CLI to the root workspace:

```bash
bun add -d @smoothbricks/cli
```

The package exposes a Bun-native executable:

```bash
smoo --help
```

SmoothBricks' PATH entry `tooling/smoo` and the published `bin/smoo` both import built JavaScript from `dist`. Shell
entry builds the CLI before it can be called; the launcher loads no source transformer and has no source fallback.

## Core Commands

```bash
smoo monorepo init [--runtime-only] [--sync-runtime]
smoo monorepo validate [--fail-fast] [--only-if-new-workspace-package] [--projects <projects>] [--repairs-pending]
smoo monorepo update
smoo monorepo check
smoo monorepo diff
smoo monorepo validate-commit-msg <commit-msg-file>
smoo monorepo check-public-denylist [--remote <name>] [revisions...]
smoo monorepo check-public-denylist --staged
smoo monorepo check-public-denylist --commit-message <commit-msg-file>
smoo monorepo record-sibling-projects
smoo monorepo sync-bun-lockfile-versions [--stage]
smoo monorepo list-release-packages [--fail-empty] [--github-output <path>]
smoo monorepo validate-public-tags
smoo monorepo setup-test-tracing (--all | --projects <projects>) [--dry-run]

smoo release npm-status
smoo release repair-pending [--dry-run [true|false]]
smoo release version --bump <auto|patch|minor|major|prerelease> [--projects <projects|all>] [--dry-run [true|false]] [--github-output <path>]
smoo release publish --bump <auto|patch|minor|major|prerelease> [--dry-run [true|false]]
smoo release retag-unpublished <tag...> [--to <ref>] [--push] [--dispatch] [--remote <remote>] [--branch <branch>] [--dry-run [true|false]]
smoo release dispatch [--bump <auto|patch|minor|major|prerelease>] [--projects <projects>] [--dry-run [true|false]] [--remote <remote>] [--branch <branch>]
smoo release bootstrap-npm-packages [--dry-run [true|false]] [--skip-login] [--package <name...>]
smoo release trust-publisher [--bootstrap] [--dry-run [true|false]] [--skip-login] [--package <name...>]

smoo secrets status [-R <owner/name|remote>] [--env <environment>] [--json]
smoo secrets set [name] [-R <owner/name|remote>] [--env <environment>]
smoo secrets sync [-R <owner/name|remote>] [--env <environment>]
smoo secrets run <group> <command...>

smoo github-ci nx-smart --target <target> [--name <check-name>] [--step <number>] [--mode <auto|affected|run-many>] [--stage <stage>]
smoo github-ci nx-run-many --targets <targets> [--projects <projects>] [--configuration <configuration>] [--collect-outputs <directory>]
smoo github-ci nx-deploy [--stage <stage>] [--mode <auto|affected|run-many>] [--select-tag <tag>] [--verify]
smoo github-ci apply-outputs <directories...> --source-sha <sha>
smoo github-ci dispatch-workflow --workflow <workflow> --ref <ref>
smoo github-ci ensure-pull-request --head <branch> --base <branch> --title <title> --body <body>

smoo playwright ensure chromium
smoo playwright run <command> [args...]

smoo nx refresh-test-timings <project>
```

`smoo nx-<tool> [args...]` runs the `smoo-nx-<tool>` bin of a SmoothBricks tool package the CLI depends on
(`@smoothbricks/failure-summary`, `@smoothbricks/nextest-extract`, `@smoothbricks/build-inputs`, and the plugin's own
`smoo-nx-*` bins) with the remaining arguments, under smoo's runtime; the tool's exit status is smoo's. Those packages'
`bin` fields are the list: `smoo nx-absent` exits 64 naming every tool.

An option value smoo cannot honour is refused before the command runs, as one line naming the option, the value given
and what it accepts, followed by the command's help; the exit status is 1. That covers `--pr` (an integer from 1 through
999999999, in decimal), `--stage` on `wrangler deploy-stage`, `wrangler deployed-version` and `github-ci nx-deploy`
(`staging`, `production` or `prN`), `--bump`, `--mode`, and a `--dry-run` value other than `true` or `false`: read as
"not a dry run", a misspelled one would publish.

## Initialization

`smoo monorepo init` is the fix-first command. It mutates the repository toward the SmoothBricks convention instead of
only reporting drift.

It currently:

- Updates managed CI, release, hook, and formatting files. The publish workflow is only written when the repo has owned
  release packages.
- Ensures the local `tooling/smoo` launcher is executable when present.
- Synchronizes root runtime versions inside devenv, or when `--sync-runtime` is passed.
- Applies safe publish metadata defaults to `npm:public` packages without inferring package ownership.
- Normalizes internal workspace dependency ranges to `workspace:*`.
- Rewrites safe package scripts in packages with workspace dependencies so developer commands like `bun run test` and
  `bun run dev` stay available while delegating through Nx targets.
- `smoo monorepo validate --fix` creates/updates `tooling/package.json`, keeps `@smoothbricks/cli` there instead of the
  root workspace package, and fills required workspace/devenv tool declarations.
- Runs [`sherif --fix --select highest`][sherif] for broad monorepo package hygiene.
- Normalizes conditional export ordering so `types` comes first and `default` comes last.
- Adds `src` to package `files` when development-only exports intentionally point at source files.

The workspace dependency rule is generic. `smoo` does not know about individual package names such as `eslint-stdout`.
For every root or workspace `package.json`, if a dependency name matches an actual package in the same workspace, `smoo`
rewrites that range to `workspace:*`.

Packages with internal workspace dependencies also need Nx-aware scripts so dependent builds run before local commands.
For safe build, test, typecheck, benchmark, dev, and preview commands, `smoo monorepo validate --fix` moves the real
command into `package.json` `nx.targets.<target>.options.command`, sets `cwd` to `{projectRoot}`, and replaces the
script with an `nx run <project>:<target>` alias. Continuous commands such as `astro dev`, `vite dev`, and previews get
an explicit output style on the alias and `continuous: true` on the Nx target. Astro/Vite dev servers use
`--outputStyle=dynamic-legacy`; other continuous targets use `--outputStyle=stream`. Simple leading environment
assignments are moved into `nx.targets.<target>.options.env` so commands such as
`NODE_OPTIONS='--import=extensionless/register' astro dev` remain shell-independent.

The rewrite is intentionally conservative. `smoo` does not rewrite deploy, database, release, sync, subtree, publish, or
pack scripts, and it rejects Nx target commands that recurse through package scripts such as `bun run test`. The reason
is dependency correctness without hiding unsafe operational commands behind generated Nx targets: workspace-dependent
packages should get `^build` ordering for ordinary development commands, while publishing and deployment stay explicit.

`smoo monorepo init --runtime-only` only synchronizes root runtime versions. It is used from direnv setup so
`packageManager`, `engines.node`, and `@types/node` stay aligned with the active devenv shell without duplicating that
policy in the direnv script. The versions are those of the `bun` running `smoo` and the `node` on the shell's `PATH`,
the same binaries shell entry probes for drift; no checkout path is consulted, because the checkout's
`tooling/direnv/.devenv/profile` link is re-pointed by every activation of that checkout and once wrote another
evaluation's Bun over the shell's.

Bun types are also a root runtime policy. The root `@types/bun` is one exact version: the `packageManager` Bun version
when the registry has published it, and otherwise the newest published one, which runtime synchronization selects.
`@types/bun` is published with a Bun release, and the managed shell's Bun can precede its release (the canary in
[managed-files.md](docs/managed-files.md) reports 1.4.6 while 1.4.5 is the newest `@types/bun`). Validation is offline,
so it refuses what can never be right: a range, or types newer than the `packageManager` Bun. Package manifests are not
forced to depend on Bun just because a test tsconfig opts into Bun globals. If a package does explicitly declare
`@types/bun`, it names the root's catalog entry for it (below), and `smoo` owns the root `bun@x.y.z` to `@types/bun`
relationship.

A root dependency these policies check (the tool devDependencies, `@types/bun`, `@types/node`, `ttsc`) may be a Bun
catalog reference, `catalog:` or `catalog:<name>`. smoo then judges the catalog entry Bun installs, names that entry in
a failure (`package.json workspaces.catalog.nx must be ...`), and `update`, `validate --fix` and `init --runtime-only`
repair the entry and keep the reference. Bun reads the catalogs from the object form of `workspaces` once it holds
`catalog` or `catalogs`, and otherwise from the top level of the root manifest; smoo reads them from the same place.

`init --runtime-only` writes the root manifest alone and runs no package hygiene. A member that declares a runtime type
the root pins (`@types/node`, `@types/bun`) therefore names it `catalog:`, the root names it `catalog:` too, and the
version lives once, in the root's catalog, where the runtime sync writes it. A range of the member's own stays behind
when the runtime moves, and `validate`'s package hygiene (`sherif --fail-on-warnings`, `multiple-dependency-versions`)
then refuses the release, as it refused cowshed's `^26.6.5` beside the root's `^26.6.6` after Bun 1.4.4.

## LMAO Test Tracing

`smoo monorepo setup-test-tracing` configures LMAO-backed Bun test tracing for workspace packages. It is a bulk wrapper
around the `@smoothbricks/nx-plugin:bun-test-tracing` generator, so the Nx plugin remains the single source of truth for
the files written.

Configure every workspace package:

```bash
smoo monorepo setup-test-tracing --all
```

Configure selected packages by Nx project name, package name, or package root:

```bash
smoo monorepo setup-test-tracing --projects cli,@smoothbricks/lmao,packages/nx-plugin
```

The command infers the op context module from each package's `package.json` `name`, assumes an `opContext` named export,
and imports `defineTestTracer` from `@smoothbricks/lmao/testing/bun`. Override those defaults when a repository uses a
different convention:

```bash
smoo monorepo setup-test-tracing --projects my-lib --op-context-export myOpContext
smoo monorepo setup-test-tracing --projects my-lib --tracer-module @scope/testing/bun
```

Use `--dry-run` to print the `nx g @smoothbricks/nx-plugin:bun-test-tracing ...` invocations without writing files.
After setup, run `smoo monorepo validate --fix` to apply the broader SmoothBricks monorepo policy.

## Validation

`smoo monorepo validate` is the read-only gate. It should pass in local shells and CI after packages have been built.

It checks:

- Managed file drift.
- Root package policy.
- Root Bun type version matches the Bun package manager version.
- Tooling policy: root `package.json` owns workspace-level tools like `nx`, `tooling/package.json` owns `smoo`, and
  `tooling/direnv/devenv.nix` owns shell-provided tools like `bun`, `git-format-staged`, and `fmt`. The check holds
  `tooling/package.json`'s `@smoothbricks/cli` range to `^<the version bun.lock resolved>` and never asks the registry,
  so a release published after a commit cannot refuse it; `smoo monorepo update` moves the pin to the latest stable
  release and installs it. Every `@smoothbricks/*` package the root declares must resolve in `bun.lock` to the version
  the installed CLI uses through its dependency closure (cli → nx-plugin → cowshed …): Nx loads the root's copy, so
  `nx sync` would render the managed files with another nx-plugin than `smoo` did. After its install,
  `smoo monorepo update` pins each such package to the version the installed CLI uses and installs again when one moved.
- Nx release policy, including project package release tags, project-level GitHub Release changelogs, and the temporary
  Bun lockfile versionActions hook.
- `bun.lock` workspace versions match package manifests.
- Public package tag policy.
- Public package metadata.
- Workspace dependency ranges.
- Workspace-dependent package scripts delegate safe commands through Nx targets without recursive script runners.
- Nx target conventions and inferred-task setup.
- GitHub Actions workflows, composite actions, and Dependabot configuration with [`jactionlint`].
- [`sherif`] package hygiene, with warnings treated as validation failures.
- Packed publishable package artifacts with [`publint`].
- Packed publishable package type resolution with the [`attw`][are-the-types-wrong] CLI.

The packed-package checks validate what [npm] users will install, not only the source tree. `smoo` packs each
publishable package (`npm:public` or `npm:private`) with [Bun], runs [`publint`] on the tarball, then runs
[`attw`][are-the-types-wrong] on the same tarball.

Packed dependency freshness uses the same runtime closure as release packing: `dependencies`, `optionalDependencies`,
and `peerDependencies`. Development workspace dependencies retain their workspace-range conversion and packed-manifest
checks, but do not require publication of private build or test helpers that consumers never install.

The [`attw`][are-the-types-wrong] check uses the `node16` profile and ignores the CJS-to-ESM warning. SmoothBricks
packages are [ESM]-first, so [CommonJS] consumers can use dynamic import. Node 10-only subpath failures are
intentionally ignored because [Node.js] 10 is not part of the supported package contract.

The `github-actions` pre-build check runs `jactionlint --no-online` from the repository root using the managed shell/CI
`PATH`. It uses the default correctness, security, and policy profile unless the repository config chooses otherwise.
The managed shell pins `shellcheck` and `pyflakes`; smoo requires both and passes their resolved paths to jactionlint,
rather than quietly skipping those checks. Checker failures and missing tools count as one failed check with
diagnostics. Without `--fix`, `--fail-fast` stops before the build; fix mode builds before checking. `--projects` scopes
builds and packed-package checks, not this repository-wide check.

Config is always explicit: the first existing `.github/jactionlint.yaml`, `.github/jactionlint.yml`,
`.github/actionlint.yaml`, or `.github/actionlint.yml`, in that order, or `/dev/null` for empty/default settings.
User-global dotfiles therefore cannot weaken the gate. Repository config may choose a profile, configure individual
rules, or enable an existing baseline. Smoo never requests fixes, baseline creation, or ignore flags, including in
`smoo monorepo validate --fix` mode; `--no-online` also disables network checks requested by repository config.

Git decides the inputs, never a filesystem walk. Smoo lists the YAML files directly in `.github/workflows` (only those
are workflows), `action.yml` and `action.yaml` at any depth, and `.github/dependabot.yml` or `.yaml` with
`git ls-files --cached --others --exclude-standard`, and passes the ones the working tree holds to jactionlint as
explicit files. Tracked files and new files not yet added are checked; a file the repository ignores, such as a
dependency install or a tool cache inside the checkout (a Go module cache holds third-party actions), is never an input,
while a tracked action is checked wherever it lives, test fixtures included. Smoo never runs jactionlint's repository
mode, which walks the filesystem into ignored directories and lints what it finds there; given explicit files,
jactionlint still detects the project and the local workflows that call each action. A repository with no applicable
workflow, action metadata, or Dependabot configuration is skipped, with the reason printed under `--verbose`; applicable
files are never treated as a successful empty check, and a failed `git ls-files` fails the check.

`smoo monorepo validate --only-if-new-workspace-package` first checks the staged git diff for newly added workspace
package manifests. If none are staged, it exits successfully without running the full validator. The generated
pre-commit hook uses this mode so adding a package rechecks conditional managed files, including whether the publish
workflow is now required, without making every commit pay for full validation.

## Browser Tests

Browser-test targets can use `smoo playwright run bun test --timeout=0 browser`. The command prepares Chromium through
the shared browser policy, then starts the child with the selected browser location in its environment before Playwright
is imported. `PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH` takes precedence: managed Linux shells provide lock-pinned Nix
Chromium with its complete runtime closure, rather than an Ubuntu download missing NixOS libraries. Without a configured
executable, host runners use the configured Playwright cache or their XDG cache; ephemeral GitHub runners use their
preinstalled browser without downloading. Developer machines use their configured or default cache. Targets using this
command must depend on the CLI build as well as their application build.

## Publishable Packages

Publishability is declared with an [Nx] tag:

```json
{
  "nx": {
    "tags": ["npm:public"]
  }
}
```

This tag is the source of truth for public npm metadata and publish artifact validation. Release selection adds one more
convention: a package is released by the current repository only when its `repository.url` exactly matches the root
`package.json` `repository.url`. Equivalent-but-different spellings, such as `git+https` vs SSH for the same GitHub
repo, fail validation because ownership should be explicit and visually obvious. This lets a workspace mirror public
packages from another repository without publishing them from the mirror.

Rules:

- `npm:public` packages must not be `private: true`.
- `private: true` packages must not have `npm:public`.
- Public packages must define license metadata.
- Public packages must publish with `publishConfig.access = "public"`.
- Public packages must define `repository.type`, `repository.url`, and `repository.directory`.
- Public packages must define `files`.
- Public library packages must define `types`.
- Public packages must define either `exports` or `bin`.

Owned public packages may inherit the root license when the root license is not `UNLICENSED`. Mirrored public packages
must carry their own license. `smoo monorepo init` does not copy the root `repository.url` into packages; a missing
package `repository.url` is a validation failure so new packages must consciously choose whether they are owned by the
current repository or mirrored from another one. Init still sets `publishConfig.access = "public"`, repository type,
repository directory, export ordering, and source-file publish entries when those can be derived safely.

`smoo monorepo list-release-packages` prints the comma-separated Nx project names for packages that are both
`npm:public` and owned by the current repository. Release commands, trusted-publisher setup, and the managed publish
workflow use this owned release package list instead of every public package in the workspace. smoo keeps both names in
release metadata: Nx commands, GitHub Release tags, and git release tags use `projectName`, while npm publish checks and
tarball validation use the real package `name`.

For [GitHub Actions], `smoo monorepo list-release-packages --fail-empty --github-output "$GITHUB_OUTPUT"` appends the
`projects=<nx-project-list>` output expected by the managed publish workflow and fails with a clear error when no owned
release packages exist.

`smoo release npm-status` shows whether each owned release package's current `name@version` already exists on npm. It is
an npm registry check, not a full release workflow status check.

`smoo release version --bump auto` first selects direct release candidates, then delegates versioning to [Nx]. A
candidate with no release tag is a first release: Nx has no commits since a release tag to derive its bump from, so smoo
versions it itself (see [Releases](#releases)). Direct candidates are owned public packages with package-local changes
that can affect published users: files matched by the package's resolved Nx `build`/`production` inputs, packaged assets
listed in `package.json` `files`, package metadata docs such as README/LICENSE/CHANGELOG, or user-visible `package.json`
fields such as `exports`, `bin`, `types`, `dependencies`, `peerDependencies`, and `publishConfig`. Test-only and local
automation changes such as `scripts`, `nx`, `devDependencies`, and `tsconfig.test.json` do not select a package by
themselves.

Downstream dependency bumps are intentionally left to Nx release. If package A is selected and bumped, Nx may also bump
public package B when B depends on A, even when B has no direct file changes. `smoo` should not pre-expand direct
candidates to downstream dependents because that would duplicate Nx's dependency graph and can over-select packages.

The dry run asks Nx in-process; candidate selection and the real run spawn `nx`. All of them are bound to the repository
root git reports, never to an inherited `NX_WORKSPACE_ROOT_PATH`. Nx reads each project's commits through
`git log --relative` from that root, so a shell naming the same checkout by another path (CI's devenv bind mount) would
otherwise hide every commit's files from the real run and version nothing the dry run planned; with the daemon on, a
daemon started under one spelling also refuses clients that use the other.

Spawned Nx release commands always pass `--verbose`, so a failed project graph prints Nx's underlying plugin error and
stack trace before smoo reports the child exit status. Diagnostics never retry versioning or change its mutation flags.

## Nx Conventions

`smoo` keeps Nx target names predictable and separates tool work from aggregate workflows.

`@smoothbricks/nx-plugin` owns transformer-aware TypeScript targets because this workspace compiles through `ttsc`.
Configuring `@nx/js/typescript` would run `tsc`/`tsgo` directly and bypass the Typia and LMAO transformers. A package
`tsconfig.lib.json` therefore produces the concrete `tsc-js` target from the SmoothBricks plugin. The same plugin also
infers Bun test typechecking, Cargo workspace targets, and aggregate targets.

Concrete targets use `{tool}-{output}` names and describe the tool that runs and the artifact or purpose it produces:

- `tsc-js` comes from `@smoothbricks/nx-plugin` and runs `ttsc` for package JavaScript/declaration output.
- Packages that run `bun test` must have `tsconfig.test.json`. Bun executes tests without typechecking, so smoo creates
  a no-emit `typecheck-tests` target from that config and wires it into validation. Other test runners may own their own
  typecheck path.
- Test tsconfigs are validation configs, not TypeScript build-mode projects. They must use `noEmit`, must not set
  `composite: true`, and package root `tsconfig.json` must not reference `./tsconfig.test.json`. The inferred
  `typecheck-tests` target runs `"$SMOO_TYPECHECK_TSC" -p tsconfig.test.json --noEmit` after `build` instead.
- A neighboring workspace-root `Cargo.toml` provides Cargo test, lint, mutation, and benchmark targets. Workspaces with
  `cdylib` member crates also receive the cacheable `cargo-wasm` output target.
- `build` is an aggregate. It exists only when there is at least one concrete build target such as `tsc-js`,
  `tsdown-js`, or another tool-output target, and it depends on output-family wildcards such as `*-js`, `*-web`,
  `*-html`, `*-css`, `*-ios`, `*-android`, `*-native`, `*-napi`, `*-bun`, and `*-wasm` instead of duplicating commands.
- `lint` is an aggregate validation target. It is not a formatting target.

This CLI's `cli:test` target divides every Bun test file across five native `--shard` targets, partitioned by the
measured per-file durations in `test-timings.json` (`--timings=test-timings.json --shard=N/5`) instead of by file count,
so one slow file no longer decides a shard's length. All five bounded targets must pass, and normal discovery still runs
every test file under `src/` exactly once, including files the manifest does not name yet. The shell-entry integration
files (`src/monorepo/setup-environment*.test.ts`, one per subject over the shared fixture in
`src/monorepo/__tests__/helpers/shell-entry.ts`) are ordinary shard members; the logic they used to reach only through a
whole shell entry is tested by direct calls (`installed-bun-links.test.ts`, `uv-relocation.test.ts`,
`developer-links-declared.test.ts`).

`smoo nx refresh-test-timings <project>` rewrites a project's `--timings` manifest. It runs the project's `bun test`
shard command once without `--shard`, plus `--update-timings`, in the shards' cwd, so Bun writes every test file's
measured duration into the first `--timings` manifest. Bun merges into that manifest, so entries for deleted files stay
and are harmless. If the suite fails, the command exits non-zero without checking coverage; Bun still writes that run's
durations, so fix the suite and run the command again. Otherwise the command fails listing any test file the manifest
still does not name. The nx-plugin's inferred `shard-timings` check, which `lint` depends on, prints this command when a
test file is missing from the manifest.

Release fixtures enable Nx performance and verbose daemon logging in their child environment. A body failure or a test
ending before its fixture is released prints the fixture's daemon log into the retained test output before cleanup. This
records graph, hashing, and daemon-request phases without changing deadlines, retries, or daemon selection; it does not
cancel a timed-out test body or claim to repair a stall.

The fixture-Git process-group regression keeps its 100 ms command deadline and exact timeout oracle; that deadline is
the subject under test. The case has no guard of its own: the descendant sleeps for a day, so a broken group kill leaves
the pipes open and the case never returns, and the leg's no-progress bound fails the run. Natural exit cannot make a
broken cleanup pass.

Receipt-admission defects run as one local walk and one CI walk over five labelled rows each. Every row keeps its
healthy entry, exact refusal and two-install oracles; only the repository and command shims are shared. The fixture's
prepare script rebuilds its dependency topology between rows without deleting the unrelated TypeScript API pin.

Abandoned-fixture regressions run their nested `bun test` from the package directory, preserving the checkout's socket
namespace. An explicit empty config omits the unrelated package preload, and the shared per-test bound governs the
nested case and its retirement hook instead of Bun's implicit 5 s default. The nested runner explicitly inherits the
outer runner's already-isolated environment.

Nx-backed CLI fixtures declare `cacheDirectory: ".nx/cache"` in their own `nx.json`, keeping the task cache and native
workspace-data database under the temporary workspace even when caller environment overrides are cleared. Their teardown
stops the fixture daemon and removes that workspace; it must not leave one `~/.nx/<repoKey>` per fixture run.

`devenv.smoo.nix` builds one pinned native TypeScript 7 compiler and links its Go module source into the checkout's
devenv profile (`tooling/direnv/.devenv/profile/bin/tsc` and `tooling/direnv/.devenv/profile/tsc`) for typecheck, emit,
and the `ttsc` plugin hosts. `tooling/direnv/ttsc-env.sh` always exports `TTSC_TSGO_BINARY` and `TTSC_TSGO_SOURCE` from
those checkout profile paths (never from inherited `SMOO_*` variables) and refuses by name when either entry is absent;
the GitHub setup action persists both through `GITHUB_ENV`. Nx and other JavaScript tooling require the full TypeScript
compiler API, so workspace `typescript` stays on TypeScript 6. Because the root manifest still carries the
`@typescript/native` (`npm:typescript@^7`) alias alongside it, `setup-environment` forces Bun's shared
`.bun/node_modules/typescript` hoist onto the TypeScript 6 API package so Nx does not load TypeScript 7 via the store
([oven-sh/bun#33834](https://github.com/oven-sh/bun/issues/33834)): TypeScript 7 under the unscoped name breaks Nx API
calls such as `readConfigFile`.

For `ttsc@0.38.1`, smoo temporarily distributes `patches/ttsc@0.38.1.patch` and registers it in the root
`patchedDependencies` before `smoo monorepo update` runs Bun installation; it removes every other `ttsc@` registration.
The patch repairs import-extension handling during the compiler's internal forced-emission diagnostic pass; user
`--noEmit` still writes no output. It also makes a source-plugin build lock waiter inspect the holder before it reports
a published binary: a process that finds the binary still takes the cache key's lock to register as its reader, so a
holder killed while it held that lock is proven gone and retired instead of outwaited for ttsc's 600 s admission budget,
and a live or unprovable holder is never retired. A lock inspection whose read of `current/generation` straddles a
handoff of the key reports the key released instead of throwing "ttsc plugin build lock has no valid generation": after
a publication every reader takes and frees the key in turn, so the read can land after one reader retired `current/` and
before the next published its own. Only the same `current/` directory, by device and inode, before and after a read that
found no valid generation is refused as malformed. ttsc's own go invocations run in workspace mode (`GOWORK=auto`),
where go accepts only `-mod=readonly` or `-mod=vendor`, so the patch drops a caller's `-mod` flag from their `GOFLAGS`
and keeps the rest: a host shell exporting `GOFLAGS=-mod=mod` failed its entry rebuilding a tool, "selecting Go packages
for plugin `typia` failed". A plugin source's link at or below a name the go tool passes over (`.`/`_`-prefixed, or
`testdata`) is skipped like one in a pruned directory instead of refusing the module: go neither compiles nor embeds it,
and cowshed's `.cache/lmao` build-state link inside a package that is also a Go plugin module cost that module its
recorded source identity, so every load copied it and ran `go` 21 more times. An emit whose caller sets
`TTSC_WRITE_IF_CHANGED=1` writes an output only when its bytes differ (`driver/rewrite.go` `DefaultWriteFile`), as a
watch child's (`TTSC_WATCH_WRITE_IF_CHANGED`) already does: an emit after one source edit rewrote every `.js`, `.d.ts`
and map in place, file churn every copy-on-write clone of the checkout pays for. It is an opt-in because a caller that
finds stale outputs by which files the emit did not touch (the `typescript-emit` executor through nx-plugin 0.7.9, and
any checkout whose plugin dist predates the patch, which `bun install` applies first) would remove every unchanged
output. The executor sets it and prunes `outDir` by ttsc's `--verbose` emitted-file list instead. The bootstrap emits
that build the plugin before Nx can run (the shell entry and `tooling/ttsc-emit.ts`) set it too: they prune nothing, and
one that rewrote the plugin's dist moved every stamp Nx recorded for it, so the plugin's `tsc-js` restored its dist from
the cache, removing the directory while other tasks resolved their executors from it. ttsc's utility-plugin host, which
links a plugin's Go library (lmao-ttsc's, a consumer's lint plugins), printed only
`// ttsc utility: plugins=N emit=true` and a count under `--verbose`, so the executor refused its emits; the patch makes
it print the build lane's header (`tsconfig=… cwd=… emit=…`) and one `  + <path>` line per emitted file
(`utility/host.go` `RunBuildWithIO`), and it writes through the same `DefaultWriteFile`. A linked plugin that writes a
file beside the compiler's outputs (a census in outDir) reports it with `PluginContext.ReportHostOutput(file string)`;
each emit then hands the file's bytes to the host's writer after the compiler's own outputs (`driver/plugins.go`,
`driver/rewrite.go`, `driver/emit_plugin.go`), so ttsc's build lane, its utility host and a plugin's own host such as
typia's list it, and the executor keeps it. An unreported one is pruned as a file this emit did not produce. When a
transform host fails, stock ttsc 0.38 skips its plain `tsgo --noEmit` recheck only for a host that acknowledged its
complete Program report (`TTSC_DIAGNOSTICS_COMPLETION_TOKEN`, which its utility host answers;
[samchon/ttsc#1862](https://github.com/samchon/ttsc/pull/1862), [#1863](https://github.com/samchon/ttsc/pull/1863)). A
host that prints through the driver itself, typia's among them, sends no acknowledgement, so the patch also skips the
recheck after a host that printed an error diagnostic of its own (`PluginFailureDiagnostics.transformHostReported`):
that host has reported its program, and the recheck loads no plugin and reads each referenced project from its
declaration outputs, so it could only add false errors. A host that did neither keeps the recheck, which leaves out the
refusals a `DiagnosticPlugin` withdrew (`TTSC_WITHDRAWN_DIAGNOSTICS_PATH`). A load's package selection for a linked
plugin host (`NativeSourcePackages.inspect`) copied the host's whole Go module into scratch before one `go list -find`:
for the installed `ttsc` module about 2,600 files written, read and removed per cold selection, to answer from the
manifests and two package directories. When the record store's identity proves the module, the patch lists it where it
lies, under a generated `go.work` (`GOWORK`) and a Go `-overlay` that presents each contributor's files at
`contrib/<name>`; the answer is recorded only when the module and contributors still hold their keyed digests after Go
ran. A proposal, a contributor holding a nested `go.mod`, or a host entry under a link or a pruned directory is still
observed in a copy.

A plugin build's key names the Go SDK it builds with. For a `GOROOT` that is the toolchain ttsc bundles
(`resolveGoCompiler` reports it `bundled`), the patch keys it by the platform package's `name@version` and the SDK's
`VERSION` line, witnessing only those two files (`bundledGoRootIdentity` in
`lib/plugin/internal/source/hashPluginBuildEnvironment.js`,
[samchon/ttsc#1878](https://github.com/samchon/ttsc/issues/1878)). An installed package is never rewritten in place, and
another toolchain is another version at another path. Stock ttsc walked and statted all of the bundled SDK's ~3,900
files to guard its recorded identity, and its witness statted them again at each check: 71,847 lookups of the platform
package per plugin load (3,681 distinct paths), which is the largest vnode churn ttsc puts on a busy host. With the
patch it is about 660 (17 distinct paths). A `GOROOT` the project or host supplies keeps the full walk.

Stock ttsc 0.38.1 builds every plugin host and its own compiler host against the TypeScript-Go revision it pins, so a
project that checks with its own compiler (`TTSC_TSGO_BINARY`) got hosts built from a different compiler: on a
consumer's test program a host from the pinned revision cost 21.1–21.6 s of CPU where our compiler takes 15.6–15.9 s.
The patch lets a project declare the Go module directory its compiler was built from in `TTSC_TSGO_SOURCE`
([samchon/ttsc#1889](https://github.com/samchon/ttsc/pull/1889); `ttsc-env.sh` sets it to the checkout profile's `tsc`
source beside `TTSC_TSGO_BINARY`). `SourcePluginWorkspace.withCompilerSource` adds that directory to the build's overlay
modules so it is hashed into the plugin cache key, copied and proven like the other overlays, written into the generated
`go.work` as a workspace `replace` of the compiler module (`SourcePluginWorkspace.writeGoWork`), admitted only when its
`go.mod` declares the compiler module of the build's line (`SourcePluginAdmission.requireCompilerSource`), and reported
and watched as a plugin source (`loadProjectPlugins`); a declared path is resolved through symbolic links to its
physical directory, and the scratch copy of a read-only tree (a Nix store path) is made writable by its owner. Our
compiler source also provides `internal/batch` (`Begin() (programBound, end)`), the collector pacing its `tsc` command
uses for one batch compilation, which a host built as a library did not get (3.44 s in Go's collector against 0.86 s for
the compiler): when the declared source contains that package, `CompilerTarget.buildEnv` adds the `ttsc_compiler_batch`
build tag and the compiler shim's `BeginBatchOnce` (`shim/compiler/batch.go`, `targets/7.1/bridge/compiler/batch.go`)
calls it once per process from `driver.LoadProgram` (`driver/program.go`), only when the launcher marked the process
one-shot with `TTSC_BATCH=1` (`BuildExecution.js`, `BATCH_ENV.js`); resident hosts (watch, serve, ttscserver) spawn with
the marker cleared, `driver.Session` never begins a batch, and builds without the package take the no-op leg
(`batch_noop.go`). Finally, on a warm start the launcher hashes, realpaths and stats each path once per load phase
(`hashHostInputPaths`, `realpathHostInputPaths`, `PluginDescriptorInputObserver`, `PluginPackageResolution`,
`WitnessedLoadAnswers`, `hashPluginBuildEnvironment`), removing host inputs listed twice, descriptor-input ancestor
walks on every missing resolution candidate, per-directory realpaths of a non-bundled `GOROOT`, witness validation
re-reading toolchain paths per directory, and probing the nearest `package.json` twice per ancestor, while sharing
nothing across a load, a retry or a watch baseline. A plugin source or executable in a Nix store path proves its
recorded content digest by the store path and its top directory's identity
([samchon/ttsc#1902](https://github.com/samchon/ttsc/pull/1902)): a valid store path is immutable, and the store's
volume, where ttsc cannot mint a clock reference, otherwise made every launch read the whole declared compiler source.
Last, a one-shot `--noEmit` check (`TTSC_BATCH=1`, an effective `noEmit`) computes its diagnostics on the compiler's
checker pool, as `tsc` does, while every type a transform or plugin reads still comes from `checkers[0]`
([samchon/ttsc#1907](https://github.com/samchon/ttsc/pull/1907)); every other Program, a resident Session and any load
that emits, stays on one checker, and a pooled Program refuses the emits that read a file's own checker. A host input
that `lstat` finds missing is recorded as unresolved without a realpath walk
([samchon/ttsc#1913](https://github.com/samchon/ttsc/pull/1913)): module-resolution candidates, every extension
permutation of each specifier, are host inputs so that a file appearing there re-keys the load, and most of them never
exist. The plugin build-environment record no longer keys on the per-invocation variables a jobserver, direnv or cowshed
set (`MAKEFLAGS`, `CARGO_MAKEFLAGS`, `COWSHED_INSTALL_OBSERVED`, `DIRENV_DIFF`, `DIRENV_WATCHES`, `OLDPWD`, `SHLVL`;
[samchon/ttsc#1912](https://github.com/samchon/ttsc/pull/1912)), so a warm launch replays it instead of running the Go
tool again. A non-empty `NODE_OPTIONS` no longer turns off the descriptor-answer and capability caches when every
`--require` target in it is listed in `TTSC_CACHE_TRUSTED_PRELOADS`
([samchon/ttsc#1914](https://github.com/samchon/ttsc/pull/1914)): ttsc walks each listed preload's module graph through
`module.children`, records its files as inputs of a descriptor answer and digests them into the capability keys, and
whoever lists a preload vouches for everything it does beyond that graph. An unlisted preload still refuses those caches
through their keys, and leaves a fresh evaluation's input observation complete, as upstream merged it: a consumer that
reads an incomplete observation as an unobservable host input (`@ttsc/unplugin`'s freshness proof) then refused every
Vite build under a sandbox's port-0 preload. A descriptor evaluator loads the build chain only when it compiles a
TypeScript source ([samchon/ttsc#1915](https://github.com/samchon/ttsc/pull/1915)), so a `.cjs` descriptor starts 28
modules instead of 251. A warm launch proves an absent resolution candidate with one lstat, resolves each ancestor
directory once per load phase, and mints its temporary clock reference only when a proof needs one
([samchon/ttsc#1916](https://github.com/samchon/ttsc/pull/1916)).

The patch adds `TtscCompiler.downloadPluginModules()` for a consumer that builds its plugins offline later. Every source
plugin that `prepare()` would build is loaded, keyed and given the same generated Go workspace (`loadProjectPlugins`
with `goModulesOnly`, `buildSourcePlugin.downloadModules`), and Go's own `go mod download` then fetches and verifies
each module that workspace's build list needs, against the workspace's `go.sum` files, into the module cache the
environment selects (`GOMODCACHE`). Nothing is compiled: no plugin binary, build lock, package artifact or Go build
cache entry is written, and no module list or checksum is restated outside Go. A later `prepare()` or compile in the
same environment with module downloads off (`GOPROXY=off`) builds each plugin from that cache. Like `prepare()`, it is
not a project check. The keyed reading and the workspace preparation are the build's own (`keySourceBuild`,
`prepareSourceWorkspace`), so the build and the download cannot select different plugins.

A resident `driver.Session` whose `Session.Apply` installs a new program generation resets `pluginsApplied`,
`pluginsApplyErr` and the per-generation plugin ledgers (`declarations`, `inputs`, `outputs` via
`linkedPluginState.resetGeneration` in `driver/session.go` and `driver/plugins.go`,
[samchon/ttsc#255](https://github.com/samchon/ttsc/issues/255)): stock ttsc leaves the generation-1 latch and ledgers
set across `Session.Apply`, so reusing one session across edits skipped linked `ProgramPlugin` hooks on every later
generation. The direct `TSProgram.GetSourceFile` lookup of the changed file, which the 0.37.1 patch carried beside it,
is upstream in 0.38.1 ([samchon/ttsc#1868](https://github.com/samchon/ttsc/pull/1868)), which also added
`linkedPluginState.check`; the patch passes its hooks the `Program` like every other generation-bound hook.

`PluginContext.Program` exposes the active `*Program` to every generation-bound linked hook (`ProgramPlugin`,
`EmitTransformPlugin`, `DiagnosticPlugin`; `nil` for pre-load `SourcePreamblePlugin`), and
`(*Program).LinkedEmitTransforms()` exports the ordered per-file `PluginTransform` list collected from registered
`EmitTransformPlugin`s (`driver/plugins.go`, `driver/program.go`, `driver/emit_plugin.go`,
[samchon/ttsc#255](https://github.com/samchon/ttsc/issues/255)): a host that transforms and prints TypeScript outside
`EmitWithPluginTransformers` can run linked emit transforms per file without mutating the Program's parsed ASTs.

ttsc's utility `transform` (`utility/host.go` `RunTransformWithIO`) and `serve` (`utility/serve.go` `buildServeCache`)
lanes run `(*Program).LinkedEmitTransforms()` per file in a fresh `shimprinter.EmitContext`, restoring unset parent
links (`shimast.SetParentInChildrenUnset`) before printing TypeScript and source maps
([samchon/ttsc#255](https://github.com/samchon/ttsc/issues/255)): stock utility lanes ran only `ProgramPlugin`s and
skipped `EmitTransformPlugin`s, forcing per-file transforms to mutate shared program trees. When no
`EmitTransformPlugin` is registered, both lanes take the unchanged path.

`EmitWithPluginTransformers` and `pluginEmitDiagnostics` (`driver/emit_plugin.go`, `driver/emit_plugin_output.go`)
filter diagnostics, drop the checker refusals a linked `DiagnosticPlugin` withdraws via `LoweredDiagnostics`, and record
those withdrawals (`recordWithdrawnDiagnostics`) at the pre-emit and JavaScript-emit gates: when every pre-emit error is
withdrawn under `noEmitOnError`, declaration emit (`EmitOnlyDts`) temporarily clears `NoEmitOnError` around
`emitProgram` (restoring it on return) so both JavaScript and `.d.ts` outputs emit while any unwithdrawn error still
blocks emit; `EmitWithPluginTransformers` also flushes reported `ReportHostOutput` files (`writeHostOutputs`) on both
the JS-only early return (when declarations and build info are off) and the declaration emit path so a linked plugin's
side outputs survive JS-only emits too ([samchon/ttsc#255](https://github.com/samchon/ttsc/issues/255)).

`resolveLinkedTransformPlugins` (`lib/plugin/resolveLinkedTransformPlugins.js`, re-exported from `lib/index.js` and
`lib/index.d.ts`) exposes ttsc's own `loadProjectPlugins` and `serializeNativePlugins(linkedTransformPlugins(...))`
resolution, returning `""` when a project configures no linked transform plugins; on the Go side,
`driver.LoadProgramOptions.LinkedPluginsJSON` (`driver/program.go`, `driver/plugins.go` `loadLinkedPluginState`) lets a
caller supply that manifest per `LoadProgram` or `NewSession` call instead of mutating process-wide
`TTSC_LINKED_PLUGINS_JSON` ([samchon/ttsc#255](https://github.com/samchon/ttsc/issues/255)): an empty value preserves
the existing environment lookup, while a non-empty value overrides it (including `"[]"` to disable linked plugins for
one session) and names `LoadProgramOptions.LinkedPluginsJSON` on invalid JSON.

A linked plugin that needs the target of a specifier no file of the Program wrote (a package its transform introduces, a
module the checker printed) calls `shimcompiler.ResolveModuleName(program, moduleName, containingFile, mode)` and
`shimcompiler.SourceFileForResolvedModule(program, resolved)` (`shim/compiler/neutral.go`, and for the TypeScript 7.1
target `targets/7.1/bridge/compiler/neutral.go` with its regenerated facade). TypeScript 7.0's
`Program.ResolveModuleName` is gone in 7.1, whose Program keeps no resolver and exports none, so a plugin had no call
that compiles on both targets; the Program's cached resolutions hold only the specifiers its files wrote. Both legs
resolve through the Program's own resolver (7.1: its unexported `newResolver`, linked by name), never a second resolver
configuration. `containingFile` is the target's rooted file path, so `file.FileName()` passes as it is, and the result
is used by inference (`IsResolved()`, `ResolvedFileName`): its type lives in the compiler's internal `module` package.

The packaged managed asset is the source, so clean managed installs receive the same repairs without a compiler fork or
edits to the dependency cache. The registration applies only to that exact compiler version; the repository's lockfile
continues to own its compiler pin.

Explicit Nx target names must not contain `:`. Nx already uses colon syntax at the CLI boundary:
`project:target:configuration`. Allowing target names like `build:wasm` makes command parsing and package-script aliases
look like configurations, and it prevents a clean split between concrete tool-output targets and aggregate targets.

Use tool-output names for concrete targets, such as `tsc-js`, `tsdown-js`, and `cargo-wasm`. Use `build` and `lint` only
as aggregate targets. Package scripts may still use developer-friendly colon names, for example `build:wasm`, but those
scripts should delegate to unambiguous Nx targets such as `nx run pkg:cargo-wasm`.

## Package Structure

Workspace packages keep all TypeScript sources — and especially all test files — under a single root: `src/`.

```
packages/<name>/
  src/
    foo.ts
    foo.test.ts          # unit tests: colocated with the module they defend
    __tests__/           # cross-module/integration TS tests, still under src/
  crates/*/tests/        # Rust integration tests (cargo-owned convention, unaffected)
  scripts/               # non-shipped tooling; never *.test.ts
  dist/, target/         # generated output, never scanned
```

The test-location rule is not tidiness; it is what makes the generated tooling provably cover every test. The convention
is one _root_, not one path: `tsconfig.test.json` includes are generated as `src/**` patterns, and the bounded
`bun test` targets run with `cwd <package>/src` — both because `bun test <arg>` treats the argument as a filter over a
scan rooted at the cwd (scanning from the package root would walk a Rust package's entire cargo `target/` tree, tens of
seconds per run), and because a second test root would have to be threaded through every one of those consumers forever.
A test file outside `src/` is therefore neither typechecked nor executed, silently. `smoo monorepo validate` fails on
any `*.test.ts` / `*.spec.ts(x)` outside `src/` so that gap cannot reappear.

Within the single root, separation still exists where it matters: unit tests sit next to their modules, integration
tests live in `src/__tests__/`, and Rust crates keep cargo's own `tests/` directories, which the rule deliberately
ignores.

## Managed Files

`smoo monorepo update` writes the managed files into a repository.

Managed files include:

- [`.git-format-staged.yml`][git-format-staged]
- Git hook scripts under `tooling/git-hooks`
- [direnv]/[GitHub Actions] bootstrap scripts under `tooling/direnv`
- [GitHub Actions] workflows under `.github/workflows`
- Local composite [GitHub Actions] under `.github/actions`

Matching in-workspace source symlinks are preserved. Broken, escaping, or drifted symlinks are reported instead of
followed. SmoothBricks uses symlinks back to `packages/nx-plugin/managed` so changes to the CLI package are tested
immediately. Downstream repos receive ordinary committed copies.

The publish workflow is conditional. Repositories with no owned release packages skip `.github/workflows/publish.yml` in
`init`, `check`, and `diff`; adding a new owned package makes the workflow required on the next validation run.

Use:

```bash
smoo monorepo update
smoo monorepo check
smoo monorepo diff
```

`check` fails when a managed file is missing or stale, and when a package policy fails (the devenv profile's Go against
the Go SDK ttsc vendors, root package, the root's `@smoothbricks/*` packages against the versions the installed CLI
uses, Nx names and release config, public tags and metadata, test locations, workspace dependencies, the devenv import
and release lock, and the Cargo cache and toolchain policies). `check --warn` reports managed-file drift as warnings
instead — CI runs it on every event and, on a default-branch push, dispatches the managed-files workflow to heal the
drift — while a policy failure still fails it, because nothing heals one. `diff` reports drift without writing files.

The Cargo toolchain policy resolves each cached target's named inputs through its project definitions first, then
workspace definitions. A cached target must reach `cargoToolchain`, the toolchain identity (the devenv pin and the Nix
store objects of the programs the shell declares), directly or through a named input; restating the lock alone is
refused. A local definition of `cargoToolchain` that drops the lock or the programs runtime input is refused as well.

The generated publish workflow is canonical Prettier YAML. Running the repository formatter over
`.github/workflows/publish.yml` is byte-stable and does not create managed-file drift.

### Shell Entry

`tooling/direnv/devenv.nix` selects `coreutils-tee` for this repository's shell. The separate package applies the
[upstream tee fix](https://bugs.gnu.org/81060) without overriding nixpkgs' `coreutils` or stdenv. The lockfile and
compiler/SDK inputs stay unchanged; remove the patch when the pinned nixpkgs includes the fix. Evaluate shell edits
through
[canonical workspace activation](../../specs/cowshed/04_sandbox.md#evaluating-an-edited-devenvnix-inside-its-workspace).

The coreutils requirement is satisfied by either complete package, coreutils or coreutils-tee, so no second package is
added. Repositories declaring neither receive stock coreutils by default.

Every direnv load runs the managed devenv prologue (`tooling/direnv/devenv.smoo.nix`), and it is built to cost almost
nothing when nothing changed:

- `setup-environment.ts` runs `bun install` only when its inputs changed since the last successful install: the root and
  every workspace member `package.json`, `bun.lock`, `bunfig.toml`, the patch files `patchedDependencies` names, and the
  Bun version, or when a required installed package is missing or an external developer link is dangling. The record
  lives in `node_modules/.smoo-install`, so deleting `node_modules` reinstalls; a failed install records nothing and is
  retried on the next entry. A CI runner writes it too, after its install: devenv's `smoo:install` task lists the file
  among its inputs, and a runner's devenv state outlives its checkout (a host runner keeps it on a shared bind), so
  without the record a fresh checkout of an unchanged lockfile found the task current, installed nothing, and the shell
  hook failed on a missing `ttsc`. A developer entry installs with `--frozen-lockfile` whenever `bun.lock` exists, so
  shell entry never rewrites the lockfile: a manifest that needs a lockfile change degrades the shell with Bun's reason,
  and `bun install` run on purpose writes the change. A CI runner always installs with `--frozen-lockfile`. A CI runner
  is one that sets `GITHUB_ACTIONS=true` (GitHub Actions, and Forgejo Actions, which mirrors its variables as
  `GITHUB_*`), never `CI` alone: agent harnesses export `CI=true` on every command they run. When that frozen install
  misses, the entry installs again without the flag, prints the `git diff` of what the install changed (the `bun.lock`
  the pull request should have committed) and fails. The diff goes to stderr, whole: devenv reports a failed shell entry
  as its stderr alone, so anything written to stdout would be lost. The same receipt records each present
  `bun.lock`/`bun.lockb` SHA-256 after success. Missing or mismatching lock receipts require the normal installer to
  run; `cowshed doctor` reports `node-modules-install-missing` or `node-modules-lock-drift` without installing or
  rewriting anything. Before a successful managed setup install records this receipt, an isolated-store metadata pass
  computes the live closure from the root, workspace-member and hoist aliases, following each alias's canonical endpoint
  transitively, and checks the installed store links and package aliases of the entries that closure reaches — plus any
  entry that is the sole variant of its package and version, which has no replacement to point at. It skips only
  unreferenced sibling variants: superseded peer contexts nothing in the live tree resolves through, with no
  same-version substitution ever standing in for a live link. Every live or sole alias must reach a directory with a
  readable package manifest. A failure names the alias, its expected target and the metadata cause; it records no
  successful install and uses the existing degraded-local/strict-CI reporting. The check writes no new receipt on
  failure and performs no cache repair or automatic retry. It does not certify every published payload file, protect
  against later shared-cache changes, or run on the matching-stamp/status path. Extending that path remains an open
  contract question requiring measured unchanged-entry cost and coverage. The CLI update command installs without
  writing this receipt and is outside this receipt-admission check. Direct `devenv shell` sources `.cowshed/env` in the
  managed prologue before project hooks, just as direnv does, so both entry paths reuse cowshed's CI and pinned
  compiler-cache environment.
- A physically missing registry-package payload has one explicit repair route:
  `bun tooling/direnv/setup-environment.ts --repair-missing-payload <installed-path>`. Name the missing file or
  directory through this checkout's installed alias. Under the same install lock, the installer binds its name/version
  and tar integrity to `bun.lock`, verifies that published tar and compares only that package. Existing payload
  mismatches refuse; only missing published entries are added in a sibling staging directory, preserving existing files,
  links and metadata, then published with a native atomic directory exchange. Published-complete and unchanged lock
  bytes are proved before the existing successful-install receipt. Repeating a healthy request installs nothing. A
  failure before that receipt restores the original package; after it commits, reclamation failure names the retained
  staging path and explicitly says the repair committed. This does not change normal-entry/status validation, certify
  all shared-cache payload, repair external developer targets, or add a retry/purge route. See
  `specs/cowshed/03_caches.md` → "Explicit missing-payload repair".

  The explicit repair preserves the prior successful-install witness and its locked hashes; it never upgrades that
  witness's input digest from a one-package proof. A stale witness stays stale, and no valid prior witness means
  refusal.

- A repository whose `devenv.nix` enables `languages.python.uv` gets its uv workspace synced the same way
  (`uv sync --all-packages --all-groups --all-extras`, `--locked` on a CI runner) into devenv's
  `UV_PROJECT_ENVIRONMENT`, with the interpreter devenv provides, and activated after the sync. Its inputs are the root
  `pyproject.toml`, `uv.lock` and every workspace member's `pyproject.toml`. The environment names no path of its
  checkout, so a copy-on-write clone of an installed checkout enters installed: uv creates it relocatable, each
  workspace member's editable `.pth` line is rewritten relative to site-packages after every sync, currentness and
  replacement share one witness that the environment is still the relocatable one that sync would leave (no launcher or
  interpreter link naming an environment or a checkout, no absolute `.pth` line), and the managed module clears
  `languages.python.libraries`, whose default would put the checkout's `.devenv/profile` into the interpreter's store
  path. devenv's own `languages.python.venv` and `uv.sync` must stay off; the module refuses them.
- Bun/uv installs, installed-package repairs, alias/link writes and repository git configuration/hooks in one checkout
  share a flock(2) on `node_modules/.smoo-install.lock`. A second mutating entry waits (and says so), then rechecks the
  first entry's stamps and links. The kernel releases the lock when its holder exits, so a killed shell entry leaves
  nothing behind. An existing lock file is opened read-only (flock needs no write access), so an entry whose installs
  are current writes nothing in the checkout and enters a read-only view of it, such as a read-only cowshed job. The
  `smoo:developer-links` task plans its declared links before it takes that lock, and takes it only when it has
  something to write: a dangling store link, a stale developer link or a declared link to change. Entries whose links
  are current, or whose declarations this machine cannot honour, say so without waiting on each other's probe of a
  provider checkout. Cargo fetch never takes this checkout lock: it changes `CARGO_HOME` under Cargo's native
  package-cache locks and records successful fetches in smoo's private XDG cache. Local and CI fetches can therefore
  proceed while another entry holds the Bun/uv install or alias/link lock; competing Cargo operations remain serialized
  by Cargo itself.
- The managed `.envrc` loads no parent directory's `.envrc`: the shell is built from the checkout's own inputs, so the
  same commit enters the same shell wherever it is checked out. An environment wanted from outside the checkout belongs
  in the gitignored `.envrc-local`.
- The installs are devenv tasks ordered before `devenv:enterShell`: `smoo:install` (bun, uv) runs only when a manifest,
  lockfile, `bunfig.toml`, patch or the install scripts changed, or `node_modules` was deleted (devenv's
  `execIfModified`), and `smoo:cargo-fetch` runs `cargo fetch --locked` only when CARGO_HOME lacks a workspace's locked
  packages (its `status`), which the Nx plugin's offline `cargo metadata` needs. A failed task loads the shell anyway;
  CI runs both with `devenv tasks run`, which fails. devenv also evaluates the `enterShell` script once BEFORE it runs
  any task, only to capture the environment (it sets `DEVENV_SKIP_TASKS` for that pass), so a repository's own
  `enterShell` hook that needs what the tasks install, such as the `ttsc` in `node_modules`, must skip the pass: on a
  fresh checkout or a runner that restored another lockfile's `node_modules` the hook would abort the capture before the
  install could run. This repository's `tooling/direnv/enter-shell.ts` does, and so does the managed prologue's question
  about the declared links (Declared Links, below). Managed toolchain cache maintenance (`toolchain-stamp.ts`) skips
  that capture pass too: it exports no variables, and compiler probes and invalidation belong after tasks and project
  hooks have settled the toolchain, not once before them and again afterward. The managed `.envrc` watches
  `package.json`, the lockfiles, the patch files its `patchedDependencies` names and the scripts shell entry runs, so a
  shell direnv keeps loaded re-enters after a pull, a patch edit or a script change. `bun.lock` records where a patch
  lives and never what it says, so a patch edit moves no lockfile: without its own watch the shell keeps the patched
  package it installed, and a test run in it reads the old patch. Local nvfetcher overlays also watch
  `nixpkgs-overlay/flake.nix` and `_sources/generated.nix`. Import the existing local flake outputs directly in
  `devenv.nix` (`((import ./nixpkgs-overlay/flake.nix).outputs {}).overlays.default`), rather than declaring the overlay
  as a `path:` flake input: the live import makes generated pins part of devenv's evaluation dependencies as well as
  direnv's watches. Ordinary activation then selects changed pins while an unchanged shell stays cached; no forced
  refresh or second version witness is needed.
- This repository's entry proper bootstraps the CLI and Nx plugin plus their transitive `workspace:*` runtime
  dependencies, once each and dependency first, using `ttsc -p tsconfig.lib.json --emit` without calling Nx or smoo. The
  existing `node_modules/.cache/smoo/dist-verified` markers gate emit, and absent or empty `dist` rebuilds even with a
  marker. Bootstrap finishes before runtime-pin sync can invoke smoo. Install/postinstall and developer-link tasks run
  their raw scripts and do not invoke the CLI. CLI-only rebuilds leave the plugin's Nx daemon and graph untouched. See
  [Self-hosted shell bootstrap](../../specs/cli/01_workspace_reconciliation.md#self-hosted-shell-bootstrap).
- `smoo:cargo-fetch` bounds each `cargo fetch --locked`, which holds Cargo's package-cache lock while it runs and so
  stops every cargo that shares `CARGO_HOME` while it stalls: the fetch runs in a process group of its own under a 300 s
  deadline that kills the group, and git's low-speed limits end a stalled HTTP(S) transfer after about a minute. A fetch
  that is killed fails the task like any failed fetch (the Nx plugin README, "Cargo closure input", has the mechanism).
- Shell secrets resolve only for an entry that installs; see below.
- `tooling/direnv/ttsc-env.sh`, sourced by shell entry and by the git hooks, always exports this checkout's own pinned
  native compiler and Go module source from the checkout's devenv profile (`TTSC_TSGO_BINARY` at
  `tooling/direnv/.devenv/profile/bin/tsc` and `TTSC_TSGO_SOURCE` at `tooling/direnv/.devenv/profile/tsc`), never
  reading inherited `SMOO_*` variables and refusing by name when either entry is absent. It caches ttsc's plugin
  binaries in the checkout's `.cache/ttsc-plugins` (the output a repository's plugin build target declares) and keeps
  ttsc's Go build cache in the host's `$HOME/.cache/ttsc/go-build`: one cache serves every checkout's shared Go
  dependencies while each plugin host's own packages still compile per checkout, and `ttsc clean` empties that directory
  and never the host's `GOCACHE`. A repository shares it into its cowshed sandboxes with
  `[caches] home = [".cache/ttsc"]` in main's `.cowshed.toml`. `smoo monorepo check` and `smoo monorepo validate` refuse
  `tooling/direnv/ttsc-env.sh` beside a `.cowshed.toml` that does not share `.cache/ttsc`; a repository cowshed adopts
  without a `.cowshed.toml` is not judged and gets a per-workspace cold Go build cache for ttsc until it adds
  `[caches] home = [".cache/ttsc"]`. `GOFLAGS` carries `-trimpath`. `CGO_ENABLED` defaults to `0` because the plugins
  ttsc builds are pure Go, and with cgo off neither ttsc's key nor the build asks the C toolchain; an inherited value
  wins. A cache the caller already exported wins, so a host or a sandbox that places these caches elsewhere sets them
  itself, unless the caller's environment was bound for another workspace (its `NX_WORKSPACE_ROOT_PATH` names another
  directory): that workspace's caches are dropped. Go's own caches keep Go's defaults. Sourced from a directory that is
  not a workspace root, it refuses rather than cache beside that directory, and with neither `HOME` nor
  `TTSC_GO_CACHE_DIR` it refuses rather than guess the host's.
- `SMOO_TYPECHECK_TSC` names the one pinned native TypeScript compiler that `devenv.smoo.nix` builds from a single
  TypeScript source revision with `go_1_27` from the `nixpkgs-go` input for typecheck, emit, and the `ttsc` plugin
  hosts. The module also places that binary (`profile/bin/tsc`) and its Go module source (`profile/tsc`) in the devenv
  profile so `ttsc-env.sh` selects the same compiler and source in shells and git hooks alike. Inferred `typecheck` and
  `typecheck-tests` run `SMOO_TYPECHECK_TSC` directly rather than through ttsc (except dialect-declaring dependencies,
  which route through `ttsc`). Transform diagnostics stay enforced where the transform runs: `tsc-js` for the lib
  program, the test runner's transform for executed test files. `SMOO_TYPECHECK_TSC` is keyed as an environment input,
  so a revision bump misses the cache, and a target run outside the devenv shell fails on the unset variable rather than
  checking with another compiler under the same key. The module publishes that one `nixpkgs-go` package set as the
  module argument `goPkgs`. A repository's `devenv.nix` takes Go from it instead of importing the same Go inputs again,
  so both producers use one evaluated package set.
- `tooling/direnv/nx-socket-dir.sh` exports `NX_WORKSPACE_ROOT_PATH` and `NX_SOCKET_DIR`. A checkout gets its own socket
  dir under `DEVENV_RUNTIME`; an inherited one that resolves into another checkout is dropped. A cowshed workspace
  (`.cowshed/workspace.json`) uses `<link>/nx`, where `<link>` is the `COWSHED_RUNTIME_LINK` its `.cowshed/env` names:
  the literal path cowshed gives its sandboxed jobs. The script creates that link if no job has yet. Host shells and
  sandboxed jobs then share one Nx daemon, and a sandboxed daemon's plugin workers can bind their sockets whichever side
  connected. A workspace whose file names no link (cowshed has not served it since its mint) or whose link leads to
  another checkout is refused, never given a socket dir of the shell's own. `tooling/direnv/repo-path` runs first and
  serves an unserved workspace with `cowshed exec <ws> -- true`, refusing by name only when that fails (cowshed
  `specs/cowshed/02_workspaces.md`, "Workspace environment").
- On Darwin, `tooling/direnv/apple-developer.sh` hands the Apple toolchain to Xcode: it unsets `CC`/`CXX`/`AR`/`RANLIB`,
  drops a `/nix/store` `SDKROOT` or `DEVELOPER_DIR`, and removes every `/nix/store` `PATH` entry that carries nixpkgs
  xcbuild's `xcrun`, which answers `unable to find sdk: 'macosx'` once the nix developer directory is gone. `xcrun` is
  then Apple's `/usr/bin/xcrun`, so `xcrun --sdk macosx --show-sdk-path` names the selected Xcode or Command Line Tools
  SDK in host shells and sandboxed jobs alike. Each drop is announced; values outside the store stay as given.
  - `tooling/direnv/compiler-variables.sh` makes cc-rs's compiler variables the shell's own: `CC_<target>`,
    `CXX_<target>`, `AR_<target>` and `RANLIB_<target>`, their `HOST_` and `TARGET_` forms, and `CFLAGS`, `CXXFLAGS`,
    `ARFLAGS` and `RANLIBFLAGS` in all of those forms and generic. It keeps the ones the shell's `env` declares, which
    `devenv.smoo.nix` passes it, and drops and announces every other one the shell inherits. cc-rs build scripts rerun
    on each name they look a compiler up through, so one a caller carried in from another checkout's shell rebuilds
    those packages and everything that depends on them against a target built without it (cowshed
    `specs/cowshed/16_build_volumes.md`, "One Cargo environment on every path").
- The repository's local git config includes `tooling/workspace.gitconfig` by a path relative to the config file
  (`../tooling/workspace.gitconfig` in `.git/config`), so a copied checkout reads its own copy. An absolute include
  would name the checkout that wrote it, and git refuses to run when an include exists but cannot be read — the original
  checkout, from inside a sandboxed clone. Shell entry rewrites every such include without reading through git first.
- A shell entry that may not write the git hooks or the repository config — a cowshed workspace granted
  `--deny-write .git/hooks`, a read-only checkout — loads the shell anyway, the way a failed install does. It prints a
  `WARNING` naming the path and errno it hit, then `Git hooks and repository config were not applied`; the next entry
  that may write them wires them. `applyWorkspaceGitConfig` from `@smoothbricks/cli/monorepo/git-config`, which shell
  entries managed by older releases call, degrades the same way.
- Starting the shell contacts no network when the checkout is installed. The managed module turns devenv's Cachix
  integration off (`cachix.enable = false`): it only adds devenv's `devenv` binary cache, whose signing key devenv would
  otherwise ask the Cachix API for, and the shell's packages come from `cache.nixos.org` or are built locally. A host
  that wants that cache names it in its own `nix.conf`. The shell exports `NX_USE_LOCAL=true`, so an Nx daemon starting
  (and `nx configure-ai-agents`, `nx init`) answers from the installed `nx` instead of installing `nx@latest` from the
  registry; `nx migrate` then also runs with the installed CLI, and `NX_USE_LOCAL=false` restores the newest one for
  that command. A daemon still asks GitHub for `nrwl/nx-ai-agents-config` when an agent has both rules and Nx's MCP
  configured, to tell whether that configuration is outdated; a cowshed sandbox runs Nx without a daemon. The shell also
  exports `NX_ISOLATE_PLUGINS=false`: Nx loads the project-graph plugins in the daemon's own process instead of one
  worker process each. On a 56-project consumer's shed that left the project graph and every `lint` task hash unchanged
  and cut the daemon's process tree from 8 processes and about 1.75 GB RSS to 1 process and about 0.65 GB.

### Linking Local Packages

To run a repository against a local build of a package it depends on, point that package's `node_modules` entry at the
local checkout. Register the checkout once with `bun link`, run from inside it. Then link the entry: from the repository
root, `bun link <name>` links the root's `node_modules/<name>`. In a workspace member, `bun link <name>` fails with
`<sibling>@workspace:* failed to resolve`, because it installs the member as its own root and finds none of its
`workspace:*` siblings ([oven-sh/bun#24190][bun-link-workspace]). There, link the entry by hand:

```bash
(cd ~/src/smoothbricks/packages/cowshed && bun link)
ln -sfn ~/src/smoothbricks/packages/cowshed packages/app/node_modules/@smoothbricks/cowshed
```

Every install smoo runs keeps such a link, except a link to Nx, which those installs replace (see Nx below): shell
entry's install, a CI runner's frozen-lockfile install and `smoo monorepo update`. A developer link is any symlink
directly in the root's or a workspace member's `node_modules` (scoped names included) whose target lies outside the
repository. The install records these links first, then puts back every one except Nx. A link whose target no longer
exists is removed with a warning, and that install puts the lockfile's version in its place. To unlink, remove the link:
the next install puts the lockfile's version there. A missing external target, a live link to Nx, or a link into Bun's
install cache (`node_modules/.bun/<entry>` under `globalStore`) that the installed tree reaches and whose cache entry is
gone also makes the install stamp stale: the next managed install replaces the dangling or Nx link and relinks the store
entry, while every other live external link is preserved. A dangling store entry nothing installed reaches is a
superseded variant no install changes, so it never makes the stamp stale. An ordinary local setup invocation runs
`bun install` unless the install stamp matches, the TypeScript API package resolves and no developer or store link is
stale; a successful install records the stamp, so a later ordinary local setup invocation with current bindings runs no
`bun install`.

Only an observed missing target makes a link dangling; an unreadable checkout is not a deleted checkout. A developer
link whose target this process may not read (EPERM in a cowshed sandbox that grants no read of it, EACCES under a
directory's mode) is kept as made, named on its own line, and left out of the install's admission, which cannot read
what it names; it is never taken for a dangling link and never fails the entry. Any other metadata error aborts the
install without removing captured links.

Declared `smoo.developerLinks` directories resolve against each checkout's own root, never a root borrowed from a
cowshed marker. In-repository aliases are relative and travel with that checkout. An explicit declaration naming a
checkout present on this machine is authoritative: it repoints an existing external binding, including a developer's
previous choice. A declaration whose checkout is absent, or whose directory has no `package.json`, is reported as
unavailable and leaves the installed version and the existing binding bytes unchanged. A fork carries existing external
developer links as absolute sibling bindings.

A job's terminal cleanup applies the same boundary to the developer links it displaced. A registry replacement is
restored to its recorded link. A different live developer binding is kept as the developer left it, with no new grant or
attestation. A link that is absent with no observed install is reported as `developer-link-ambiguous` and stays absent.
A covered install restores its snapshot exactly before it returns, so a relink made through a covered `bun`, `npm` or
`pnpm` install is reverted. A relink made outside covered installs, by an absolute bypass or a command that is not an
install, keeps its intent. Neither puts back a link `smoo.developerLinks` made once the root manifest names its package
no more, even when the job captured it while the manifest still did (the workspace's kept Nx daemon, say): the install
that followed the dropped declaration keeps the version it installed.

While such links exist, every shell entry and every install smoo runs prints one line naming them, such as
`linked to local checkouts: @smoothbricks/lmao -> ~/src/smoothbricks/packages/lmao (12 links)`. Entries that install
nothing print it too, because devenv's direnv integration hides the output of the run that installs.

A plain host `bun install`, `bun add` or `bun remove` re-points dependencies at their lockfile versions before root
`preinstall`, so a lifecycle script cannot keep developer links. In a cowshed job the managed command-name Bun/npm/pnpm
install entrypoints restore live developer package and executable aliases immediately before the next command; the
supervisor also restores them when the job ends. Explicit absolute host/devenv executables bypass immediate wrapping and
receive terminal cleanup only, so `absolute-bun install && nx ...` is not covered. Outside cowshed, a link made by hand
is gone after a plain install and has to be made again. A declared link (below) comes back by itself.

An install that exists to replace links, such as a script that runs `bun link <name>` against providers registered anew,
names the packages it replaces so that smoo does not undo it:
`keepDeveloperLinks(root, install, { relink: ['@scope/name'] })` from the repository's
`tooling/direnv/developer-links.ts`. A name is a package name, scoped or not, and selects that package's link in the
root's `node_modules` and in every workspace member's. When `install` resolves, what it left at those names stays and
every other captured developer link is put back as for any install. When it rejects, every captured live link is put
back, the named ones included. Entries that had no developer link at the start remain as the failed install left them;
this helper does not promise transactional rollback of new package-manager entries. Relink intent lists the actual final
linked checkouts on success or failure. `relink` selects links and creates none: a named package without a link to a
local checkout when the install starts is left as the install leaves it, and a named link whose checkout is gone is
removed with the usual warning first.

Nx is the one package every managed install replaces. The repository's lockfile owns Nx, so the Nx a shell runs comes
from `bun install`, never from a developer link to a local Nx checkout. The managed installs (shell entry's, a CI
runner's frozen-lockfile one, and `smoo monorepo update`) therefore pass `{ relink: ['nx'] }`: a successful install
leaves Nx as Bun installed it, and every other developer link is still put back. A live Nx link makes the install stamp
stale, so the next managed install replaces it; a later ordinary local setup invocation with current bindings runs no
`bun install`. `smoo.developerLinks.nx` is obsolete and refused: `smoo monorepo update` removes that declaration while
keeping sibling package declarations. Nx must not be reselected by the developer-links postinstall task.

`smoo:install` runs setup when one of its listed inputs changed. The `smoo:developer-links` status also checks for stale
install links, including external Nx aliases in the root's or a workspace member's `node_modules`. An ordinary shell
entry therefore repairs inherited Nx aliases even when no install input changed: under the same install lock, it runs
the managed Bun installer before applying declared links. Genuine sibling links survive, a failed install reports its
cause without claiming the aliases are repaired, and the next unchanged entry installs nothing.

#### Declared Links

A repository pins a developer package to a sealed snapshot in its own store, not to the provider's moving branch. The
root `package.json` names the snapshot's 64-digit lowercase SHA-256 ID:

```json
{
  "smoo": {
    "developerLinks": {
      "@smoothbricks/lmao": {
        "directory": "../smoothbricks/packages/lmao",
        "snapshot": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
      }
    }
  }
}
```

Replace the example ID with the ID of an actual captured snapshot. The link resolves from `.cache/linked-snapshots/<id>`
in the consumer; a cowshed checkout whose store lacks it imports it from its project's main checkout store (the
`projectRoot` its `.cowshed/workspace.json` names), copied into a temporary entry, verified there and renamed into
place. The existing snapshot verifier checks its census, producer provenance, and package name before any alias changes.
This pins source, built outputs and dependencies together; a Git commit alone does not identify the built outputs, and a
tag can move. No second checkout materializer is involved.

The `directory` is only the provider location for a freshness report. When its HEAD differs from the captured HEAD,
`smoo:developer-links` reports a **stale pin**, names both commits, and continues successfully with the same snapshot.
It neither recaptures nor requests an install. If the provider disappears or cannot be read, it reports that freshness
cannot be inspected and still uses the verified pin. Missing, corrupt, malformed or wrong-package pins instead refuse
with a nonzero result; there is no fallback to the moving checkout or the published package.

To select a pin, use the capture form below once and retain the snapshot ID it prints and records in
`node_modules/.smoo-declared-links`'s link target. Replace the capture object with that ID. To move it, deliberately
capture and review another build, then change the declared ID. An already-running process retains the code it loaded;
new resolutions use the selected snapshot. A new consumer needs the sealed snapshot in its own store or, as a cowshed
checkout, in its main checkout's, with its receipt, census and relative layout intact; one capture in main serves every
checkout of the project. A pin neither store holds refuses, naming both. Pin resolution never fetches, builds or
reconstructs a missing snapshot from today's provider.

Tooling that needs the provider directory a declaration resolves to, to read the provider's revisions and tags say,
calls `declaredDirectory(root, name)` from the managed `tooling/direnv/developer-links.ts`: it resolves the declaration
as its links do, a sibling beside the project's main checkout and a contained directory in this checkout, and answers
null for a name nothing declares. A snapshot's `provenance.root` can name a checkout since retired; the declared
directory is where the provider stays.

Existing forms keep working unchanged as explicit moving opt-ins. A directory string such as
`"@smoothbricks/lmao": "../smoothbricks/packages/lmao"` links the live checkout. The capture object below selects a
fresh attested snapshot at each install or shell entry, not a fixed pin. Managed-file drift checks keep their own rules:
pinning fixes the bytes they inspect rather than accepting differences from a moving branch.

A live link runs what its checkout last built, so it refuses a checkout whose build no longer describes its sources: the
refusal names each build unit, the input that moved and its cached Nx rebuild, and leaves the alias as it was. The
TypeScript emit and native producers (the macOS collector and Linux cross executor) write `.build-inputs.json` beside
their outputs with the SHA-256 of every input file; a Cargo build's record states the `Cargo.lock` entries its
dependency closure resolves, the closure its Nx key holds, never the lockfile's bytes, so a lockfile change for another
crate refuses nothing. When run under Nx, the writer also records its actual task's project, target and optional
configuration as `producer`; this provenance is an ownership byproduct, not another output registry. Nx restores the
record with its outputs on a cache hit, so a branch switch that rewrites inputs with their own bytes refuses nothing.
Normal published units without records retain the modification-time fallback, which says that a same-bytes rewrite also
counts.

At shell entry, the check inventories source-owned package `.cache` receipts and published receipts without following
cache symlinks or entering `target` or `node_modules`. It selects this package's producer with no configuration, or the
manifest target's named `defaultConfiguration`, excluding `production`. This reaches both declared CLI outputs under
`.cache/bin/<platform>` and inferred addons under `.cache/native-dev/<platform>` even when the manifest declares no such
target. The exact producer target and configuration supply the remedy (`nx run <project>:<target>[:<configuration>]`):
the package's `build` may only emit TypeScript and cannot repair native artifacts. Foreign projects, other hosts,
nondefault/production tasks and obsolete native receipts without provenance are not judged, nor are their surrounding
trees. The TypeScript emit's `outDir` remains an independent boundary: its standalone bootstrap record is judged even
without a producer, and an enclosing old `dist` record cannot hide it or its missing-record timestamp fallback. This
runs at shell entry, in the `smoo:developer-links` status and again in the prologue's question below, never per CLI
execution; it starts no Nx graph and hand-normalizes no Nx outputs, inferred targets or target defaults.

A refusal fails shell entry, because a shell on links its declaration does not describe runs another build than it says,
and the repair is in the provider checkout. Once devenv's tasks have run, the managed prologue plans the declared links
again (`setup-environment.ts --links --refusal`) and stops the entry with the planner's reason. The answer is read from
the providers at that entry and nothing of it is kept for the next, so the entry after the provider is rebuilt succeeds
with no step between. devenv captures the shell's environment by running the `enterShell` script once before any task,
and that pass asks nothing: a script that fails there stops the tasks that repair. A manifest that declares no links
starts no process for the question. Only the planner's refusal stops entry: a failed install, or a link the tasks could
not bring current, still loads the shell so the tools to repair it stay available.

Each key is a package name, scoped or not. Every directory is relative to the project checkout. For live links and
capture, a project-contained declaration resolves within the current checkout, including a cowshed workspace, and
rejects symlink escapes even before the declared directory exists. A genuine sibling declaration stays anchored to the
main checkout (`projectRoot` in `.cowshed/workspace.json`), so every workspace selects the same sibling. Every install
refuses an absolute path or a key that is not a package name, and fails naming it. In every `node_modules` tree that
installed the package, the root's and each workspace member's, the entry becomes a link to the selected directory or
snapshot. A tree that does not depend on the package gains nothing, and an entry a developer pointed at a checkout of
their own stays theirs. A live or capture directory missing on this machine, or unreadable in its sandbox, leaves the
installed version and reports it; an explicit snapshot pin does not require that directory.

Links created by a declaration record their alias, declaration and exact symlink text in
`node_modules/.smoo-declared-links`. Changing the declaration automatically updates a recorded link on shell entry;
`--links --check` reports the old binding as stale even when installation inputs have not changed. A copied workspace
keeps this provenance with its `node_modules`. Manual retargets do not match the receipt and remain untouched. Existing
unrecorded links are not retroactively claimed, even if they happen to match a declaration; an old checkout without
receipts needs an explicit owner-directed relink once. No pin-directory naming convention grants ownership.

Dropping a declaration removes its recorded external links before the next managed install, only while the live symlink
text still matches its receipt. A successful install keeps the lockfile's version and drops the receipt; a failed
install restores both the link and its receipt. Unrecorded links and manual retargets stay the developer's own links. A
covered install in a cowshed job applies the same ownership: neither its snapshot nor the job's terminal cleanup puts
back a recorded link whose package the declaration dropped, so a plain `bun install` there leaves the lockfile's version
too.

A successful managed install reconciles recorded links to the current declaration instead of restoring the old pin over
its postinstall result. A failed install restores the captured link and its provenance together. Restored manual
overrides are not claimed by a receipt the install's postinstall temporarily created.

The capture form selects a sealed snapshot of the current checkout at each entry. The provider's own builds, lands and
installs never change a file a running task resolves, but the next entry can select another snapshot:

```json
{
  "smoo": {
    "developerLinks": {
      "@smoothbricks/lmao": {
        "directory": "../smoothbricks/packages/lmao",
        "snapshot": {
          "targets": ["lmao:rust-dist", "lmao:cargo-wasm", "lmao:cargo-thread-ffi"],
          "artifactModules": ["@smoothbricks/lmao/bun/thread-ffi-path"]
        }
      }
    }
  }
}
```

`tooling/direnv/linked-snapshots.ts` copies the package, every provider workspace package its links reach (manifest,
`files`, `tsconfig.json` and every configuration its relative `extends` and project `references` reach), the provider
root manifest, each native library an artifact module's `nativeArtifactPath({})` names, and the provider-local
`node_modules/.bun` entries those packages link; links into Bun's global cache stay links. That cache is what
`bun pm cache` prints in the consumer root, never in the provider, which a sandboxed consumer may only read (`bun pm`
opens its root manifest for writing). It refuses any other link target. Each target's read-only `probeBuilt` hit is a
published canonical producer completion receipt, not a cache re-probe under the consumer's environment. `probeBuilt` is
loaded from the `@smoothbricks/nx-plugin` the declarations bind: its verified pin when declared, otherwise the checkout
the declaration names when this machine has it, else the root's install. Every `bun install` has put the published
plugin back at that alias when the postinstall runs, and a published plugin older than the provider cannot read its
receipts. The provider enables `producerReceipts.targets` in its Nx plugin options, naming every target a consumer's
`snapshot.targets` names: an unnamed target never gets a receipt, so that consumer's snapshot refuses. Actual pre/post
task evidence binds committed HEAD/tree, clean tracked source, successful task identities including uncached
prerequisites, argv, declared environment/tool identity, independent product output SHA-256 and wall time. The consumer
validates the receipt against its declaration; a missing, mismatched or unbound receipt takes the graph RPC path and
refuses loudly without a build. Old receipts without the producer contract refuse too. Every copied file must be HEAD's
tracked blob or an attested public output with the same bytes. A modified captured source, untracked actual input, stale
output or provider write during copying refuses. Every refusal says its cause and what each alias keeps: the sealed
snapshot its `.smoo-declared-links` receipt records. Bun has already re-pointed the alias at the lockfile's version when
the postinstall runs, so keeping means binding that recorded snapshot again, verified, never the provider's current
state; a shell entry that installed nothing leaves the binding as it is. An alias with no recorded snapshot left in the
store keeps the installed (published) version, and the refusal counts it. An unrelated untracked user file does not
decide the committed tree. The snapshot is named by one SHA-256 over its census (path, type, executable bit and bytes or
link text), producer root/HEAD/tree, file-input provenance, every task id/hash and the bound producer identity, sealed
read-only under `.cache/linked-snapshots/<id>`, and never changes; a new provider state is a new snapshot. A cowshed
checkout declares `.cache/linked-snapshots` as `[build] state`, so snapshots live on its build volume; until a refresh
has linked that path, capture refuses and names `cowshed exec`. An unrecorded alias that already links the live checkout
is reported, not claimed: remove it and install once to bind the snapshot.

An empty commit with the same tree retains the published receipt and its original producer basis. A changed tree
requires a new production. Multiple targets may have different basis commits for the same tree; the snapshot retains
each actual basis rather than rewriting it to the provider's current HEAD.

Declarations are applied at the end of every install. smoo's root script policy sets the root `postinstall` to
`bun tooling/direnv/developer-links.ts`, and Bun runs root lifecycle scripts after it re-points the dependencies,
including on an install that has nothing to do. A plain `bun install` therefore ends with the declared links in place.
Shell entry's `smoo:developer-links` devenv task applies them as well, for a tree that lost a link without an install.
An install run with `--ignore-scripts` skips the postinstall, and the next shell entry links again. CI runners
(`GITHUB_ACTIONS=true`) link nothing and build against the published versions the lockfile names.

A process that loaded a package while its link was missing keeps the version it loaded. An Nx daemon started in that
window runs the published plugin's sync generators until it restarts (`nx daemon --stop`). Declare only the packages
whose unpublished changes the repository needs. Remove a declaration once the lockfile names a published version that
carries those changes.

## Formatting And Git Hooks

The root formatting scripts and the commit hook run [`git-format-staged`][git-format-staged] with the generated
`.git-format-staged.yml` (`lint:fix` adds `--unstaged`). This is the same canonical managed configuration, not a second
repository formatter model. Prettier receives only explicitly supported file types: unknown stdin would otherwise emit
empty output and truncate shell scripts, lockfiles, or binary artifacts. Unsupported files remain byte-identical. There
is no separate formatter configuration under `tooling/git-hooks`; the root scripts, generated script policy and commit
hook all select this one managed file.

The generated pre-commit hook runs the same formatter path from the repository root with `tooling`, `node_modules/.bin`,
and the [devenv] profile on `PATH`.

After formatting, the hook runs `smoo monorepo validate --fail-fast --only-if-new-workspace-package`. This keeps normal
commits fast while still catching incomplete package setup and conditional managed-file drift when a new workspace
package manifest is staged.

The hook also runs `smoo monorepo check-public-denylist --staged`. It rejects added staged lines containing the real
`HOME` path or a case-insensitive whole-word name of a sibling Git repository. Removed lines, unchanged context,
unstaged edits, and untracked files are not judged. The check uses the index Git supplies, including the temporary index
used by a partial commit. A cowshed workspace discovers siblings beside its adopted checkout, not beside its mount.
Dot-directories, plain directories, and the repository itself are excluded. So is a sibling whose name cannot be a
project's: a name of only digits, or of fewer than three characters, adds no term and its directory is not inspected, so
a stray one cannot refuse or fail a commit. A digits-only name's term would refuse every patch hunk header and line
number that carries the number (`@@ -379,36 +384,111 @@` beside a sibling named `111`); a name of one or two characters
is ordinary text. A name that mixes digits with other characters keeps its term, and an explicit
`smoothbricks.publicDenylist` pattern that names a number still refuses it.

A view that cannot list the siblings judges the names the host recorded for it. A cowshed sandbox withholds the adopted
checkout and its parent from its jobs (`EPERM`), and a directory the user may not read withholds them the same way
(`EACCES`). There the check reads `smoothbricks.siblingProjects` from the repository's own git config, which every
copy-on-write clone of the checkout carries: one value, the names joined by `/`, which no directory name contains, and
empty when no project sits beside the checkout. `smoo monorepo record-sibling-projects`, run on the host, discovers the
siblings as the check does and writes that value when it differs. A checkout without a record refuses the commit and
names that command, as `cowshed exec <workspace> --host -- smoo monorepo record-sibling-projects` in a cowshed
workspace. SmoothBricks' land runs it in main after every land (`.cowshed.toml`, `[land] after`), so a fork judges the
projects that sat beside main when it last landed, and a project cloned beside main since then is judged in a sandbox
from the next land on. A view that lists the parent always discovers, whatever the record holds.

Legitimate public references belong in the committed `tooling/public-denylist-allowlist.tsv`, read from that same index.
Its tab-separated rules are `package-scope<TAB>@scope`, `repository<TAB>public-name`, or
`line<TAB>repository-relative-path<TAB>exact-text`. A package-scope rule exempts only its package references, including
encoded patch filenames; an exact-line rule applies only to its named path. Package-scope and repository rules follow
the sibling match's case rule, so `repository<TAB>smoothbricks` also allows `SmoothBricks`; an exact-line rule stays
exact. An allowed reference does not exempt a different private name on the same line, and no rule exempts the real
`HOME` path. Filesystem, Git, or policy errors refuse the commit with diagnostics rather than silently disabling the
guard. The allowlist exempts discovered sibling names only. Explicit `smoothbricks.publicDenylist` or
`SMOOTHBRICKS_PUBLIC_DENYLIST` patterns still judge the original text and remain authoritative, just as in the push
gate.

Receiving a merge is the one exception to diffing the index against `HEAD`. Lines an incoming side carries were judged
when they were published, so a clone may declare its public tracking ref once, locally:
`git config smoothbricks.publicTrackingRef refs/remotes/origin-https/main`. During a merge whose single `MERGE_HEAD` is
proven reachable from that declared ref, the index is diffed against the incoming public tree instead, so only
new-resolution and ours-only lines are judged. `MERGE_HEAD` itself is never the anchor — a merge cannot exempt itself —
and an incoming side not proven public falls back to the ordinary `HEAD` diff, which judges its lines as added. A merge
with no declared ref, a declared ref that does not resolve, or any Git failure refuses the commit. The declaration is
clone-local git config, never tree content, and the guard reads only local refs: it fetches nothing. Refresh the
tracking ref through the normal verified publication route before receiving.

The generated post-commit hook restores the index for the paths the commit just wrote. `git commit --only -- <paths>` is
a partial commit: git stages those paths from the working tree into the real index, locks it, and builds the commit from
a separate throwaway index it hands the pre-commit hook. The formatter's rewrite therefore reaches the commit and the
working tree while the real index keeps the pre-format blob, so `git diff --cached HEAD` reports a path as staged
immediately after committing it and the next bare `git commit` would sweep that entry in under another message. No
pre-commit hook can fix this itself: the real index is locked while it runs. The repair only ever touches paths the
commit wrote, which is what makes it safe in a worktree several agents share.

Unlike the other hooks, `.git/hooks/post-commit` is not a symlink to the managed script but a fenced
`# >>> smoo post-commit >>>` block that calls it. Tools that nudge a backup or a mirror after every commit install
themselves by appending such a block to that same file; a symlink would delete their block, and their next install would
write through the link into the managed template. Installing is idempotent and leaves foreign blocks untouched.

The generated commit-msg hook delegates conventional commit validation to:

```bash
smoo monorepo validate-commit-msg --fix <commit-msg-file>
```

This keeps hook behavior consistent with CI and avoids duplicating commit message parsing in shell. With `--fix`, smoo
wraps prose body paragraphs through `fmt -w 72` while preserving fenced code blocks, quoted markdown, indented blocks,
bullets, trailers, URLs, and comment lines.

After conventional formatting, the commit-msg hook runs
`smoo monorepo check-public-denylist --commit-message <commit-msg-file>` with the same sibling and `HOME` rules. It
reports offending message lines before refusing the commit, so private references cannot enter new history.

A message can also be held to patterns that do not apply to files: each value of `smoothbricks.commitMessageDenylist` is
judged against the commit message only, never against staged lines or pushed trees. Use it for text a repository's files
may name (a local evidence path, a generated agent name) but its history messages must not. Unlike a private name in
`smoothbricks.publicDenylist`, the list may be committed, through the workspace git config the shell includes
(`tooling/workspace.gitconfig`), because it guards a private repository's own history rather than publication. Patterns
are judged by `git grep -i -P` like the others; one that must be case-sensitive starts with `(?-i)`. A pattern git
cannot compile refuses the commit.

The generated pre-push hook runs two gates. The first runs on every OS and guards a public repository against naming
what is private to the people working on it:

```bash
smoo monorepo check-public-denylist --remote <remote> <pushed-sha...>
```

It judges, never the working tree (a ref deletion publishes nothing), the tree of every pushed commit and the message of
every commit the push adds: those `<remote>`'s remote-tracking branches do not already hold, so history that is already
public is not judged again on every push. Run without `--remote`, it judges every commit behind the revisions. The
patterns are kept outside the repository, so the guard never publishes what it guards: each value of the
`smoothbricks.publicDenylist` git config this clone reads (its own, and the files it includes), plus each line of
`SMOOTHBRICKS_PUBLIC_DENYLIST`. Every pattern is a Perl-compatible regex matched case-insensitively by `git grep -i -P`:
over text files (`-I`; binary files are not read) and over each line of each commit message, which is written to a
scratch file so the same regex engine decides both. Any match refuses the push and prints each offending
`<sha>:<path>:<line>:<text>`, or `<sha>:message:<line>:<text>` for a commit message. A pattern git cannot compile
refuses the push too, so a typo cannot silently disable the guard. With no pattern configured the check passes silently,
which is what CI and every clone that never set one see. Add a pattern with
`git config --add smoothbricks.publicDenylist '<regex>'`; run the command bare to judge `HEAD` before pushing.

A shape is the exception to keeping patterns outside the repository. A pattern that names no private value, only a form
of text no public repository carries, publishes nothing by being committed, so a repository may commit it as a
`smoothbricks.publicDenylist` value in the workspace git config its clones include (`tooling/workspace.gitconfig`):
every clone, shed and push then judges it at all three gates, with no per-clone setup. SmoothBricks commits four: a
Telegram message id, an agent or reviewer named by its seat (the review model's bare name, or a CamelCase name that
starts or ends with a seat name), a numbered lander train, and a home-relative path into the developer's `Dev`
directory. Agent names with no seat are not matched, because the shapes that would match them also match code
identifiers. A push judges every commit the remote does not hold yet, tree and message, so an in-flight branch whose
unpushed commits already carry a shape is rewritten before it can be pushed; history the remote already holds is not
judged again. `public-denylist-hooks.test.ts` reads the committed values and proves, for each one alone, that it refuses
its samples at the pre-commit, commit-msg and pre-push judges and passes the ordinary text beside them, and that the
real hooks refuse through the included file. Its samples are assembled from parts: a file that carried one would be
refused by the shape it proves.

A pin's remote is reported, never waited on. A land builds a pinned crate from the local Cargo git database, so a pin
needs no publish and no waiting to land, and a workspace can pin a revision its repository has not pushed yet. CI meets
the pin only at the push, on a runner that has nothing but the remote, where cargo fails with "upload-pack: not our
ref". A land gate can name such a pin without waiting on anything:

```bash
bun tooling/git-hooks/pinned-revisions-served.ts --report
```

It reads `Cargo.lock` and asks each pin's remote once, the way cargo does: fetch the revision by id, and when the remote
refuses that, fetch its branches and tags and look for it there, commits only (`--filter=tree:0`), in a scratch
repository, all within a 60 s budget. It prints each pin its remote does not serve, and apart from those each remote
that did not answer, and exits 0. No push or land holds for a remote: the pinned repository's own push serves the
revision. The second gate runs only on macOS. Linux `nx lint` already compiles the Linux `cfg(target_os)` arm; Darwin
does not. This gate asks Nx for one target: it runs `direnv exec <checkout> nx run-many -t cargo-lint-cross` from a
cleared environment, the one the land gate runs in: cowshed clears every declared command's environment, keeping `HOME`,
`USER`, `LOGNAME`, `TERM`, `LANG` and `SSH_AUTH_SOCK` and a `PATH`, and enters the checkout's devenv over it
(`specs/cowshed/02_workspaces.md`, "The declared commands' environment"). The hook keeps the same variables and the
`PATH` `tooling/direnv/repo-path` gives, so it needs direnv on the caller's PATH and nothing else of the caller's shell.
The reason is that devenv declares a checkout's tooling and the environment it builds with, so a bare `nx` is an
environment question rather than a PATH question. Tasks key on that environment as well as on the tree (the macOS SDK a
native build links against, for one), and `direnv exec` alone lets through every variable the checkout does not declare:
a push from a shell carrying another directory's devenv keyed the gate's tasks on that shell's `SDKROOT` and
`DEVELOPER_DIR`, and one carrying `AR=ar` keyed every cargo task's toolchain input on it, and both missed the gate's
entries. Nx caches the target on the Cargo inputs, so a hit is a prior real Linux clippy and the push proceeds. On a
miss Nx restores or builds the target's dependencies in that environment, and the target's own guard refuses: the hook
runs Nx with `SMOO_CROSS_LINT_REPLAY_ONLY=1`, under which the target never starts `cargo-zigbuild`, so the push is
refused with `bun run check:linux` named; any other failure, in Nx or in direnv entering the checkout, is named as that
and never as a miss. Nx hashes no environment the target does not declare, so the probe's key is the gate's. The hook
never starts the cross clippy, so it never costs an unbounded clippy, although every checkout shell carries zig,
`cargo-zigbuild` and the x86_64 Linux rust-std. `bun run check:linux` is that same Nx target run from that same cleared
environment, which the land gate's Nx graph also holds; it is deliberately not quiet. `git push --no-verify` skips the
hook.

Conventional commit scopes should use Nx project names. For packages in the same npm scope as the root package, smoo
requires `package.json` `nx.name` to be the unscoped package name, such as `cli` for `@smoothbricks/cli`, so subjects
like `fix(cli): repair release notes` map cleanly to Nx Release.

## GitHub Actions

The generated [GitHub Actions] workflows keep readable YAML and named top-level steps, while larger logic lives in
`smoo` commands, post-checkout composite actions, or the small pre-smoo bootstrap script. Checkout stays inline in each
workflow because repository-local composite actions do not exist until `actions/checkout` has populated the working
tree.

CI uses explicit lint, test, and build phases. The publish workflow does the same after versioning so GitHub output
stays readable and validation happens on the exact release commit.

CI status deeplinks depend on [GitHub Actions]' top-level job step anchors. The generated CI workflow keeps `# Step N`
comments next to each top-level step, and the `smoo github-ci nx-smart --step <number>` values for lint, test, and build
must stay synchronized with those comments. Composite action internals do not change the top-level step numbers.

Only CI's Build invocation enables `NX_VERBOSE_LOGGING=true`, so Nx prints the underlying project-graph exception
instead of only its generic title; target selection, status/step links, daemon choice and cache behavior are unchanged.
Before cleanup, CI uploads every package's lmao trace DB as the `trace-results-<run id>` artifact, kept 5 days, only
when the job failed or debug logging was asked for (a re-run with debug logging, or the `ACTIONS_STEP_DEBUG` variable):
`actions/upload-artifact` stores in GitHub's artifact storage even from self-hosted runners, and that storage counts
against the plan's quota for as long as an artifact is kept. The step continues on error, so a refused upload never
fails the run it describes; the publish workflow's failure-only upload does the same. On a failed job the upload also
retains the current workspace-data `project-graph.json` and `d/daemon.log` when present, honoring
`NX_WORKSPACE_DATA_DIRECTORY`. These are diagnostic records, not a successful build or a freshness verdict.

Managed CI setup is split across local composite actions:

- `setup-devenv` detects the runner kind first. On a GitHub-hosted Linux runner it then frees disk: it prints `df -h /`,
  deletes preinstalled trees the shell never uses (Swift, PowerShell modules, GHCup, .NET, the hosted tool cache, then
  the Android SDK) until `/` has 32 GiB free, and prints `df -h /` again. An ephemeral runner installs a single-user
  [Nix], restores `/nix` itself from the Actions cache — store paths and the Nix database, as files, so nothing is
  imported — hands `~/.cache` back to the runner (the cache action unpacks through sudo and leaves that directory
  root's, where the first `~/.cache/smoo` stamp would die with EACCES), enables [Cachix], installs [devenv] at
  `devenv.lock`'s rev, restores `node_modules` and the ttsc plugins, and builds the shell. A host-nix runner
  (`NIX_REMOTE=daemon` with `/var/cache/ci`) skips the install and every store cache: it already has the store and keeps
  its caches on the shared bind. In a Cargo workspace that includes `target/`: a directory under
  `/var/cache/ci/cargo-target`, scoped like the Nx cache (workflow, pull request or ref, job, platform), is bind-mounted
  at the workspace path tasks see, and the job judges freshness by file checksums
  (`CARGO_UNSTABLE_CHECKSUM_FRESHNESS=true`), since a fresh checkout gives every source a new mtime. A publish and a CI
  run never share one target; two overlapping runs of one scope take turns on Cargo's build-directory lock. An ephemeral
  runner keeps no target: its native outputs come from the remote cache when their inputs did not change.
- `save-nix-devenv` runs under `always()`. It saves the `.devenv`/`.direnv` eval-cache segment when setup missed it and
  the shell produced `nix-eval-cache.db`, and the ttsc plugins the job used when setup's restore of them was not an
  exact hit. The store cache saves itself in `setup-devenv`'s post phase, which collects garbage down to the live
  closure before uploading.
- `cache-nix-devenv` is the shared restore/save primitive for the `.devenv`/`.direnv` segment.
- `cache-node-modules` restores `node_modules` together with `~/.bun/install/cache/links`. Bun's isolated-store aliases
  name those global targets by absolute path, so archiving the aliases alone is incomplete. Both paths share one cache
  artifact and its path-versioned identity; ttsc plugins remain in their separate cache. The action deletes the restored
  `node_modules/.smoo-install` right after the restore: workspace members' own `node_modules` links are not in the
  archive, and the stamp is the input devenv's `smoo:install` watches, so a restored stamp beside a restored `.devenv`
  task state would skip the install that recreates those links. A `!node_modules/.smoo-install` cache path cannot do
  this, because actions/cache archives a listed directory whole and ignores excludes inside it.
- `cache-ttsc-plugins` restores the compiled ttsc plugin binaries (`.cache/ttsc-plugins/plugins`, the store the shell
  names) in `setup-devenv` and saves them when `save-nix-devenv` runs at the end of the job. ttsc names each entry by a
  hash of what it was compiled from and runs only an entry whose name it computes for the checkout, so the restore falls
  back to the newest cache of the runner's OS and architecture: a release commit rewrites `bun.lock` and moves the exact
  key without changing a plugin input. A composite action has no post step, so the save is a second call of the action.
  It runs after a red job too, only when the restore was not an exact hit, and under the key that restore looked up,
  because the release steps can have rewritten `bun.lock` by then. First it drops the entries the job did not use,
  judged by the `.last-used` stamp ttsc writes on every hit and build: ttsc evicts only from a cache it owns, not one
  named by `TTSC_CACHE_DIR`, so every earlier generation would otherwise ride along into each new key. A job that used
  no entry saves nothing, so an emptied cache is never pinned to the exact key. A workflow that runs `setup-devenv`
  without `save-nix-devenv` restores the plugins and never saves them.

The cache split is intentional. The store segment is large. Its key hashes the pins (`devenv.lock`, `devenv.yaml`), then
the files that choose and override packages on top of them (`devenv.nix`, `devenv.smoo.nix`, `nixpkgs-overlay/`), and a
miss falls back only to a store saved from the same pins, never to one built from other pins. It carries store content
only — never the Nix profiles, which exist to be gcroots: restoring a previous run's copies over a freshly installed Nix
de-roots the running Nix binary, and the post phase then collects it. The `.devenv`/`.direnv` segment is small, but it
holds absolute `/nix/store` pointers, so it restores on every ephemeral runner and devenv checks that the shell's
derivation and output still exist on an eval-cache hit, re-evaluating when garbage collection removed them.

The bootstrap script is intentionally small. It only handles work required before `smoo` can run in GitHub Actions:

- Install `devenv`, held to `devenv.lock`'s rev on an ephemeral runner. `check` requires that rev to be a devenv release
  whose build the binary cache keeps: the lock's `devenv` node must name its remote (a `github` input's owner and repo,
  or a `git` input's url) and a commit that one of that remote's tags from `v2.0.4` on names. Whether a tag names the
  commit is a fact about the commit, not about the run, so it is asked of the remote once per locked rev, with
  `git ls-remote --tags`, and recorded in `tooling/direnv/devenv-release.json` (`{ "remote", "rev", "tag" }`: the lowest
  tag from `v2.0.4` on that names the commit), which is committed beside `devenv.lock`. `check` only verifies that
  record against the lock: its remote and rev must be the lock's and its tag a release from `v2.0.4` on. It asks no
  remote, so it passes or fails the same in a sandbox or on a runner with no route to GitHub. `smoo devenv update` (the
  bump: it runs `devenv update`) and `smoo monorepo update` write the record, and skip the remote when it already holds
  the locked rev; `smoo devenv record-release` writes it alone. A bump whose record was not written (a `devenv update`
  run by hand, a merge that kept the other side's lock) fails `check` offline and names that command; a rev no release
  names, or a remote that cannot be listed, is refused when recording and writes nothing. How `devenv.yaml` declared the
  input does not matter to the check, but declaring it at a tag,
  `inputs.devenv.url: github:cachix/devenv/v2.3.1?dir=src/modules` (a `git+https` URL names the tag
  `ref=refs/tags/v2.3.1`), or at `latest` keeps every re-lock on a release. devenv.cachix.org has pinned the
  `aarch64-darwin`, `aarch64-linux` and `x86_64-linux` builds of every release from `v2.0.4` on for good, and the
  `x86_64-darwin` builds up to `v2.1.2`: from `v2.2` on devenv builds nothing for `x86_64-darwin`, so an Intel macOS
  runner cannot install those releases at all. Some older tags, such as `v2.0.3`, have no pin, and their builds are
  already gone. The cache drops the build of any commit no tag names after about six weeks, an ancestor of a release
  included, and an undeclared input locks devenv's main as it was that minute; once that build is gone, every cold
  runner compiles devenv from source.
- Build the devenv shell and add repo-local tooling to `GITHUB_PATH`.

### Deploy configuration (`package.json` → `smoo.github`)

- `pushBranches`: the first entry is the branch whose pushes deploy the staging stage (default `main`).
- `environments.staging` / `environments.production`: GitHub Environments put on the validate + e2e jobs and on the
  production-on-push job respectively. The staging Environment goes on Validate for every run of a deploying repo, pull
  requests included, so a staging Environment with required reviewers would gate every pull request's Validate. It also
  goes on the PR preview cleanup job, so the cleanup reads the Cloudflare credentials the stage deploy read.
- `deploySecrets`: extra secrets for deploy steps, as a map of env var name → repository secret name, rendered
  `NAME: ${{ secrets.SECRET }}` (GitHub forbids `GITHUB_`-prefixed secret names, so the two may differ). The keys
  `CLOUDFLARE_API_TOKEN` / `CLOUDFLARE_ACCOUNT_ID` replace the default Cloudflare mapping, on the PR preview cleanup job
  too; the cleanup gets only those two.
- `e2eSecrets`: the same map shape for the e2e-deployment step only.
- `previewUrls`: required URL templates for pull-request stages (`{stage}` is replaced, and required in every template).
  The first one becomes the GitHub deployment URL, all are listed in the step summary. There is no default: a
  pull-request deploy with selected projects and no `previewUrls` fails instead of inventing a hostname, while a stage
  with no selected projects still skips quietly. `SMOO_PREVIEW_ZONE` is no longer read; move its host into `previewUrls`
  (for example, a zone that used to build `https://app.<stage>.<zone>` becomes `["https://app.{stage}.<zone>"]` with the
  zone's real hostname in place of `<zone>`).

Cloudflare deploys and cleanups need `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN`. The token needs Workers
Scripts, Workers KV, R2, and D1 write, plus Zone Read, Zone DNS write and Workers Routes write for preview hostnames. A
pull-request deploy needs R2 even in a repository that binds no R2: it records what it will create in the account's
`smoo-stage-records` bucket first, so R2 must be enabled on the Cloudflare account (once, in the dashboard) and the
token needs R2 write, or the deploy fails before creating anything. Cleanup reads only the zones its stage's records
name, and lists D1 only when a D1 database was recorded. It makes every lookup before its first delete, so a token
missing a permission the stage needs makes cleanup refuse rather than half-clean the stage.

A wrong value type anywhere in `smoo.github` fails `smoo monorepo update` and `smoo github-ci nx-deploy` with the
offending path, rather than silently falling back to the defaults.

#### What CI deploys: the deploy tags

A `deploy` target says a project CAN be deployed. Four Nx tags say whether CI does, and they are the only thing that
says so: the generated workflows and `smoo github-ci nx-deploy` read one rule, so a repository cannot render a deploy
job that deploys nothing, nor deploy a project no job announced.

- `stage-deploy-target`: deployed on every stage — pull-request previews, staging, and production.
- `staging-deploy-target`: deployed on staging only, for infrastructure the pull-request stages share.
- `permanent-deploy-target`: excluded from every stage deploy; deployed outside the stage flow.
- `production-push-deploy-target`: also deployed by the generated production-on-push job (below).

An untagged `deploy` target is deployable by hand — `nx run <project>:deploy --stage=pr42` — and invisible to CI. A
repository where no project carries one of these tags gets no deploy step, no `deployments: write` permission, no
Cloudflare credentials and no `pr-preview-cleanup.yml` or `pr-stage-sweep.yml`, however many wrangler manifests its
packages hold: a published library ships one to document a Durable Object binding for its consumers, and that manifest
looks exactly like a deployable worker's.

Tag a project `production-push-deploy-target` to have it deployed to production by a generated `deploy-production` job
that runs after Validate and the e2e job succeed on a push to the staging push branch
(`smoo github-ci nx-deploy --stage production --select-tag production-push-deploy-target`). The project must also carry
`stage-deploy-target`, otherwise `--select-tag` finds nothing and the job logs
`No run-many deploy projects; skipping production.`

A production deploy ships what it builds, so `smoo github-ci nx-deploy --stage production` runs its build and deploy
with `--configuration production` (cargo's release profile); lint and test, and every staging and preview deploy, keep
the default dev configuration.

#### Ordering one deploy after another

When a project's deploy calls into what another project deploys — a site that signs in to its stage's backend — say so
with an ordinary Nx edge on the deploying project:

```json
{ "nx": { "targets": { "deploy": { "dependsOn": ["...", "app-backend:deploy"] } } } }
```

Nx then orders it, at any depth: `site:deploy` after `app-backend:deploy` after `db:deploy` all resolve inside the one
`nx run-many` that `smoo github-ci nx-deploy` already issues, and `nx deploy site --stage=…` run by hand gets the same
order. Keep the leading `"..."`: it expands the `deploy-build` edge the plugin infers (below), which a bare list would
drop.

What makes the edge safe is that a deploy is answered from the cache only when it would change nothing, and is cheap
when there is nothing to do:

- `@smoothbricks/nx-plugin` runs the `deploy` it infers with its `wrangler-deploy` executor, cached on the artifact and
  the stage. A plain Nx cache hit on a deploy would mean "we once uploaded this hash", which a rollback silently
  falsifies: the workspace is unchanged, so the hash is unchanged. So the executor's hasher asks
  `smoo wrangler deployed-version --stage <stage> --refresh` which tag serves the stage, and answers the artifact hash
  only while that tag is the artifact's. Otherwise it adds a nonce, the run misses, and `deploy-stage` deploys, still
  tagging the artifact's version, so the next hash, with that version live, is the artifact's own.
- `smoo wrangler deploy-stage` reads live state first. If the version tagged with this task's hash is already the one
  serving 100% of traffic, it returns `remote-cache-hit` after two API calls: no upload, no migration, no traffic shift.
- The expensive, purely file-derived half belongs in a sibling `deploy-build` target (build the artifact, register it,
  refresh what the build needs). The plugin gives that one `cache: true` and makes `deploy` depend on it, so a redundant
  deploy costs two API calls rather than a rebuild.
- A deploy does not finish when Cloudflare accepts the traffic shift; it finishes when the new version is the one being
  served. `deploy-stage` polls `wrangler deployments status` until the tag it activated is live, and fails with what it
  expected and what it saw if that never happens. Pass `--version-endpoint <url>` to also require an endpoint served by
  the worker — whose trimmed response body is the running version tag — to answer with it. Without that wait, an edge
  onto a deploy orders nothing: the step returns while the edge still serves the old code.

**The policy caveat, plainly.** A cross-project edge is part of the graph, not of the selection: a run that selects only
the dependent project will still evaluate the dependency's `deploy`. When the dependency is already at that hash, that
evaluation is a no-op — two API calls. But it is not inert: if the dependency is intentionally behind (its production
deploy is being held back, say), a run that selects only the dependent project **will advance the dependency to the hash
the current workspace produces**. If you need a project to be deployable without touching what it depends on, do not add
the edge; sequence those two deploys as separate CI jobs instead.

`smoo wrangler deployed-version --stage <stage>` prints the tag serving all traffic for the project's worker on that
stage, so an operator can check the same fact the deploy checks. It caches its answer briefly under Nx's workspace data
directory; that cache is a convenience for repeated queries only. Nothing that decides whether to deploy reads it, and
it refuses — rather than answering `unknown` — without credentials, on an API error, or while traffic is split between
two versions.

Pushes to the first push branch queue behind a running workflow instead of canceling it, so every push there ends in a
finished run and a newer push never cancels a production deployment mid-flight; a workflow with no deploy job queues
them the same way. Pull requests and other branches keep canceling superseded runs. The e2e and production jobs repeat
the Cargo credential and sibling-source preflight before SetupDevenv, so their `--step` anchors shift with the
configuration instead of staying fixed. The PR preview cleanup job runs the same preflight and carries the same
job-level Cargo and private npm read tokens, since its SetupDevenv resolves the same declarations. It shares the pull
request's CI concurrency group, `CI-${{ github.event.pull_request.number || github.ref }}`: one group per pull request,
by its number, and one per ref for pushes. The number names it because a close that merged the pull request carries the
base branch's ref, not the pull request's. Closing a pull request cancels that pull request's running CI run, so the
cleanup starts only after its stage deploy has stopped, and a reopened pull request's CI run cancels a running cleanup,
whose kept records let the next close finish the stage.

Upgrading from a smoo that named a pull request's group after its ref: follow
[Upgrading to a smoo that records stages](#upgrading-to-a-smoo-that-records-stages), which covers the group change. A
run keeps the workflow of the commit it runs, so an old run stays in the old group, which the new cleanup neither waits
for nor cancels.

### Private dependency configuration (`package.json` → `smoo.github.cargoCredentials`)

The private git origins Cargo fetches from, and the secret that reads each one:

```json
{
  "smoo": {
    "github": {
      "cargoCredentials": {
        "gitOrigins": [
          {
            "origin": "https://git.example.net",
            "tokenEnv": "SOURCE_READ_TOKEN",
            "internalMirror": "http://10.89.0.1:3000",
            "sshOrigins": ["ssh://forgejo@forge.example.net:2223/", "ssh://forge.example.net:2223/"]
          }
        ],
        "registryTokenEnvs": ["CARGO_REGISTRIES_EXAMPLE_TOKEN"]
      }
    }
  }
}
```

- `origin`: the credential-free https origin, and `tokenEnv` the repository secret that reads it. The generated
  credential helper answers for that host alone, reading the token from the environment when git calls it.
- `internalMirror`: the address managed runners reach the same forge at, such as a container-bridge address. Managed CI
  rewrites the origin prefix onto it with `url.<mirror>.insteadOf` and answers the same credential for the mirror's
  host, because git hands helpers the rewritten URL.
- `sshOrigins`: the SSH spellings of that same forge, as a lockfile pins them (`Cargo.toml` git dependencies, uv
  sources). Each one gets its own `insteadOf` line onto the mirror. git matches `insteadOf` values as literal URL
  prefixes and derives no spelling from another, so a forge pinned as `ssh://forgejo@host:2223/` and as
  `ssh://host:2223/` needs both declared; a runner holding only the mirror's read token and no SSH key would otherwise
  fetch nothing. The declarations stay credential-free — the rewrite happens before transport, so an SSH pin nobody
  rewrote fails loudly instead of collecting a token — and each requires `internalMirror`, since an SSH spelling is a
  rewrite source and nothing else.
- `registryTokenEnvs`: `CARGO_REGISTRIES_<NAME>_TOKEN` secrets Cargo's own credential provider reads for private
  registries.

### Remote cache configuration (`package.json` → `smoo.remoteCache`)

One Nx self-hosted remote cache shared by every runner and every developer shell:

```json
{
  "smoo": {
    "remoteCache": {
      "server": "https://nx-cache.example.net",
      "internalServer": "http://10.89.0.1:8765",
      "tokenSecret": "NX_REMOTE_CACHE_TOKEN"
    }
  }
}
```

- `server`: the origin every developer machine reaches. Credential-free, no path, and no trailing slash — Nx appends
  `/v1/cache/<hash>`, so a trailing slash asks for a doubled-slash route that answers 404 forever. Such a declaration is
  refused at render time rather than trimmed, because managed CI and the developer shell read the same field.
- `serverVariable`: instead of `server`, the name of a repository variable holding that origin, for a public repository
  whose cache address is private and so must not be committed. Managed CI reads it as `${{ vars.<serverVariable> }}`
  wherever it would write `server`, and a developer shell that wants the cache exports the same name. A declaration
  names its public origin one way: `server` and `serverVariable` together are refused, as is a name that is not an
  upper-case variable name.
- `internalServer`: the origin the repository's own runners (`smoo.github.runsOn`) reach instead, such as a
  container-bridge address. Same declaration as a git origin's `internalMirror` — it says those runners sit inside that
  network — so every generated job on them takes it, while a job on any other runner (the GitHub-hosted macOS legs and
  npm publisher, a macOS cross-test job) and shells outside keep `server`. Omitted means CI uses `server` too.
- `tokenSecret`: the repository secret holding the cache token, and the variable name a developer shell resolves locally
  (an ambient value, or a `smoo.secrets` entry). A read-only token is the honest choice for an untrusted context: it
  reads the cache and cannot publish into it.

Both generated workflows put `NX_SELF_HOSTED_REMOTE_CACHE_SERVER` and `NX_SELF_HOSTED_REMOTE_CACHE_ACCESS_TOKEN` in
every job env that runs Nx. The pair is emitted whole or not at all: Nx enables its cache on a nonempty server alone,
and while the managed Nx patch reads a cache that cannot answer (a refused or dropped connection, a 5xx, or no answer
within 90 s) as a miss, a server it cannot authenticate to fails every task on 401 instead of missing quietly. That is
also why a declared cache puts the same-repository gate on Validate that a private dependency install does — a fork pull
request receives no secrets, and a job with half the pair would fail everything.

Developer shells get the pair from the managed `tooling/direnv/secret-references.ts`, which the managed devenv
`enterShell` runs and `eval`s: it prints the two exports when the declared token has a value, prints nothing when it has
none (with the reason on stderr), and never replaces a server the environment already carries, so a CI job keeps the
internal address its own runners reach.

`tokenSecret` may name a `smoo.secrets` entry, and then it is in group `nx-cache`: shell entry never resolves it, so an
unreachable secret provider loses the cache rather than the install. `op read` being unavailable in a sandboxed
workspace therefore costs the cache, not the shell. See the section below for what a group is.

### mbx remote cache configuration (`package.json` → `smoo.mbxRemote`)

One [mbx] remote cache of compiler actions for every Cargo build in managed CI:

```json
{
  "smoo": {
    "mbxRemote": {
      "serverVariable": "MBX_REMOTE_SERVER",
      "internalServer": "http://127.0.0.1:8766",
      "namespace": "acme",
      "writeTokenSecret": "MBX_REMOTE_TOKEN",
      "readTokenSecret": "MBX_REMOTE_READ_TOKEN"
    }
  }
}
```

- `server` / `serverVariable`: the public origin, declared exactly as for `smoo.remoteCache`. mbx sends its token only
  over HTTPS or to a loopback address, so a plain-HTTP origin to any other host is refused at render time.
- `internalServer`: the origin the repository's own runners reach, under the same rule — an `https://` origin, or a
  loopback one the runner forwards to the cache host. A container-bridge address such as `http://10.89.0.1:8766` is
  refused, because mbx would refuse it.
- `namespace`: `MBX_REMOTE_NAMESPACE`. Repositories that declare the same namespace reuse each other's compilations.
- `writeTokenSecret`: the read+write token. Only the default branch's own runs get it — a push to the default branch, or
  a workflow dispatched on it (a release) — together with `MBX_REMOTE_TRUST_WRITES=true`, since mbx's own write policy
  needs `GITHUB_REF_PROTECTED` (which Forgejo Actions never sets) and reads a dispatched release as untrusted.
- `readTokenSecret`: the read-only token every other job gets. The server's grant on it, not mbx's client-side policy,
  is what keeps a pull request from publishing.

Both generated workflows put `MBX_REMOTE_URL`, `MBX_REMOTE_NAMESPACE`, `MBX_REMOTE_TOKEN` and `MBX_REMOTE_TRUST_WRITES`
in every job env, and setup-devenv then puts mbx's Cargo shim first on `PATH` for a job with a `Cargo.lock`, so every
`cargo` the job runs goes through mbx. The shim is the devenv shell's `mbx`; setup-devenv fails the job when the shell
has none. A declared cache puts the same-repository gate on Validate that a private dependency install does.

[mbx]: https://mr-boxington.jdx.dev

### Local secret commands and groups (`package.json` → `smoo.secrets`)

```json
{
  "smoo": {
    "secrets": {
      "SMOO_TOKEN": { "command": ["op", "read", "op://vault/smoo/token"] },
      "ACME_NPM_TOKEN": { "command": ["op", "read", "op://vault/registry/token"] },
      "DEPLOY_TOKEN": { "command": ["op", "read", "op://vault/deploy/token"], "group": "deploy" }
    }
  }
}
```

Each entry names a command whose stdout is the value. An existing nonempty environment value always wins, and CI never
runs these commands at all: there, every variable comes from the job's secret store.

A group says which operation resolves the credential, and shell entry — every direnv reload, every
`devenv shell -- <command>` — resolves the `shell` group, only when it installs, and nothing else. A provider authorises
per requesting process lineage, so a command placed at shell entry is a credential prompt on every reload; a credential
only one deliberate command needs belongs to that command:

```bash
smoo secrets run registry bun install
smoo secrets run registry bun add -d @acme/sdk
smoo secrets run nx-cache nx build app
```

The group is DERIVED from declarations the repository already carries, so almost nothing declares one:

- `registry` — a variable `.npmrc` interpolates as `${VAR}`. An installed checkout contacts no registry, so shell entry
  defers it; a request that does contact one is what resolves it.
- `nx-cache` — the variable `smoo.remoteCache.tokenSecret` names.
- `shell` — everything else, resolved by the shell entry that installs, because the install is what reads it.

`group` on an entry overrides the derivation, and any label the command line can name is a group: nothing about
`registry` or `nx-cache` is privileged in smoo, so a repository may declare `deploy` and run it the same way. An
override is stated in `smoo secrets status`, because a silent one is how the next reader loses an hour.

`smoo secrets run` with no group refuses and lists the groups this repository declares with the secrets in each. It
resolves exactly one group — a run for `registry` never triggers the cache token's provider command — and passes the
values in the child's environment only: never in argv, which `ps` shows to every user on the machine, never in a file,
and never on stdout. Everything after the group reaches the child verbatim, flags included, and the child's exit status
is reproduced, including death by signal as 128+signum.

Both contexts that cannot run a provider command refuse by name instead of promising a command that would not work
there: a CI runner (`GITHUB_ACTIONS=true`) says to inject the variable from the secret store, and a cowshed workspace
says to enroll registry credentials through the gateway. `CI=true` alone is a developer machine: agent harnesses set it
on every command.

## Releases

Release commands wrap [Nx Release][nx-release] but keep SmoothBricks policy in one place.

Versioning:

- `--bump auto` first filters owned release packages to package-local candidates, then versions each one by whether it
  has a release tag. A package with a `projectName@*` tag has [Nx Release][nx-release] derive the semver bump from
  [Conventional Commits] since that tag. A tagged package is an auto candidate only when files under its package root
  changed since its current `projectName@version` release tag. An untagged package is an auto candidate only when its
  package root has git history and its current version is stable. Root-only changes, workflow edits, lockfile-only
  churn, untagged next-prerelease preparation commits, and other workspace-global changes may still affect Nx tasks, but
  they do not make unrelated package artifacts releasable.
- A package with no `projectName@*` tag is a first release, and `--bump auto` does not derive it: there are no commits
  since a release tag to derive a bump from, and the history Nx would read instead reaches back to the package's birth
  and fails on the first commit whose scope it cannot resolve. It publishes the stable version its manifest declares.
  `X.Y.Z` is released as it stands. `X.Y.Z-<prerelease>` is released as `X.Y.Z`: after each stable release smoo leaves a
  package on a `-next` development version that is never tagged or published (see Publishing), so it stands for the
  stable version it precedes, and an explicit `patch` bump of it gives the same. `0.0.0`, and a declared version that is
  no semver at all, name no version to release: the first release is `0.0.1`. A package that only has a development
  prerelease version is no auto candidate (a first release must be intentional), so it joins a release by being named in
  `--projects`. To publish a first release as a prerelease, pass `--bump prerelease`: every explicit bump versions an
  untagged package from its declared version like any other.
- A release with first releases in it still ends in one release commit. Nx versions the tagged packages and, instead of
  committing, only stages (`--git-commit=false --stage-changes=true`); smoo writes each first release's version into its
  manifest (setting it right again when Nx versioned it as a dependent of a package it bumped), brings `bun.lock` in
  line, and commits everything once. The commit has the message Nx writes for an independent release,
  `chore(release): publish` and a `- project: <name> <version>` paragraph for every package it releases. The list
  matters for a first release at the version its manifest already declares, the one release that changes no manifest:
  until `smoo release tag` has tagged it, the commit's own list is how `smoo release tag` and `smoo release publish`
  find it. A release of first releases alone runs no Nx, and its commit can change no file. The dry run reports the same
  versions: Nx's for the tagged packages and, for each first release, the version it publishes.
- `--bump patch|minor|major|prerelease` forces the release specifier only; it never widens the release set. Package
  selection comes from `--projects`: blank selects the package-local changed set (the same filter `--bump auto` uses),
  whatever the bump mode is. `--projects <a,b,...>` releases exactly those owned Nx projects without change detection,
  and `--projects all` is the deliberate whole-fleet opt-in that versions every owned release package.
- A change that only TypeScript consumers need, in the Nx plugin or the CLI, is released alone by naming those projects
  in `publish.yml`'s `projects` input (`projects: nx-plugin,cli`). Their `workspace:*` dependencies pack at each
  dependency's last stable tag (below), so nothing else is released with them. The macOS legs' `build-platform-outputs`
  builds only the named projects' platform outputs, which for these is none, so the release does not wait on native
  builds. A full release follows when a native package changes. Releases of one ref share a concurrency group without
  `cancel-in-progress`: a dispatch made while a release runs waits for it, and GitHub keeps one waiting run per group,
  so a newer dispatch replaces an older waiting one.
- Release packages are discovered from `npm:public` packages whose `repository.url` exactly matches the root package.
- [Nx Release][nx-release] config must use `currentVersionResolver: "git-tag"` with
  `fallbackCurrentVersionResolver: "disk"`. Conventional-commit versioning requires git tags as the primary source,
  while the disk fallback supports initial releases before package tags exist.
- [Nx Release][nx-release] config must use `versionActions: "@smoothbricks/cli/nx-version-actions"`. This wraps Nx's JS
  version actions and temporarily syncs `bun.lock` workspace versions after Nx runs `bun install --lockfile-only`.
- Same-org scoped packages must define short `package.json` `nx.name` values, for example `@smoothbricks/money` uses
  `"nx": { "name": "money" }`. This lets Nx Release understand commit scopes like `fix(money): ...` without requiring
  the npm org in every commit subject.
- Nx project names and npm package names are different release identities. Nx project filters, workflow `projects=`
  outputs, build/lint/test validation, project changelog lookup, GitHub Release tags, and durable git release tags use
  `projectName`. npm publish checks and tarball validation use package `name`.
- [Nx Release][nx-release] `preVersionCommand` is intentionally not used. smoo builds exactly the packages that still
  need npm publish immediately before packing them, while the managed workflow separately builds, lints, tests, and
  validates newly created release commits.
- `smoo release repair-pending` runs before the normal publish flow. It repairs older remote release tags whose npm
  package version or GitHub Release is missing, while leaving the current `HEAD` release target to `version` and
  `publish`.
- `smoo release version` selects the current release target before validation by running [Nx Release][nx-release]
  versioning. npm registry state is not used to decide whether versioning should run. If `HEAD` is already a release
  target (a rerun, or tags moved there by `smoo release retag-unpublished`), versioning skips Nx, returns
  `mode=complete` with the packages released at `HEAD`, and leaves idempotent completion to `smoo release publish`. The
  dry-run plan answers the same way, so lint and test gate the same packages.
- `smoo release version --github-output "$GITHUB_OUTPUT"` appends `mode=new|complete|dry-run|none` and
  `projects=<comma-list>`. The managed publish workflow uses `mode != "none"` to build, lint, test, validate, upload and
  apply exactly the commit that `smoo release publish --prebuilt` will publish, so a `complete` target is built like a
  `new` one; `--prebuilt` refuses a package whose verified build is missing. `none` means nothing to release. `projects`
  is a comma-separated Nx project-name list, not an npm package-name list. The validation and publish step names include
  the selected mode so the [GitHub Actions] run shows whether it is creating a new release, completing the one at
  `HEAD`, or recording a no-op.
- An explicit bump with a non-empty selection is mandatory progress when `HEAD` is not already a release target: after
  pending releases are repaired, `bump=patch|minor|major|prerelease` must make Nx create a new release commit, and smoo
  fails if Nx returns without moving `HEAD`. Every bump mode may no-op with `mode=none` when the selection is empty: no
  package-local changes for blank `--projects`, or no owned release packages at all for `--projects all`.
- A failed public `npm publish` is reported from npm's own error code. `E401`, `E403`, `ENEEDAUTH`, and `E404` on a
  package that exists (how a rejected trusted-publishing OIDC exchange surfaces, npm/cli#9088) get the
  `smoo release trust-publisher` guidance. `E413` reports the tarball as too large for the registry, with npm's
  `package size:` and npm's ~200 MB ceiling
  ([npm/documentation#1691](https://github.com/npm/documentation/issues/1691)). Any other failure repeats npm's error
  lines verbatim, and a failure before npm ran (packing) is reported as itself.
- `--dry-run` previews versioning and completion without pushing refs, publishing npm packages, or writing GitHub
  Releases.
- The pack path pins each `workspace:*` dependency in the packed manifest: at the dependency's own version, or, when
  that is a prerelease (the `-next` version a package stays on after its release), at its last stable tag. A prerelease
  with no stable tag stays as it is, and the packed-manifest check refuses it outside `devDependencies`. smoo writes the
  pin itself because `bun pm pack` 1.4.4 resolves `workspace:*` from the dependency's manifest, which holds the `-next`
  version; nothing rewrites `bun.lock` for a pack.
- Package release tags must use the Nx project name and version, for example `nx-plugin@0.0.2`. smoo derives release
  package/version pairs from that tag shape and maps project names back to npm package names before checking npm state.
- `smoo release retag-unpublished <tag...>` is a break-glass recovery command for the case where Nx already committed a
  version bump but npm publish failed before the package version became durable. It moves exact owned release tags to
  `HEAD` by default without bumping package manifests again. It refuses to move a tag when `package@version` already
  exists on npm, when the GitHub Release exists, or when the target ref's package manifest does not contain the tagged
  version. Pass `--push` to update remote tags with `--force-with-lease`; pass `--dispatch` to also start `publish.yml`
  with `bump=auto`. Dispatch validates that the target ref is already the remote branch head so the workflow will
  publish the same commit that was retagged. It does not hold the run; to keep lands off the branch while it runs, retag
  with `--push` and start the run with `smoo release dispatch` under the land turn (below).
- `smoo release dispatch` starts `publish.yml` on the release branch with the `bump`, `projects` and `dry_run` inputs
  given as `--bump`, `--projects` and `--dry-run`, then holds until the run completes and exits with its verdict:
  nonzero, naming the run, unless it concluded `success`. The run pushes its release commit at its end and refuses a
  branch that moved while it built (`Release branch main diverged`), so a repository that serializes its lands under a
  turn dispatches through it as that turn's command, and its lands queue behind the run (smoothbricks:
  `cowshed land-turn smoothbricks --workspace publish -- direnv exec . smoo release dispatch`,
  `specs/cowshed/05_gateway.md` "A publish holds the land turn"). It first fetches the remote branch and refuses while
  `HEAD` is a commit that branch does not hold, since that commit's push would move the branch during the run. It holds
  GitHub Actions runs only: it reads the created run from `gh workflow run` and asks `gh run view` every 30 s until the
  run completes.

### Repair Process

`repair-pending` is tag-driven, not history-driven. It starts from fetched remote release tags because those tags are
the durable record that a package version was selected for release. It only checks npm and GitHub Release state to
decide which tags still need work; it does not walk normal commits looking for release-shaped changes.

1. Collect owned release tags from the fetched remote tag set, sorted newest-first by annotated tag `creatordate`. Only
   tags matching owned Nx project release names are considered, and each tag is peeled to the commit it releases.
2. Classify each owned release tag before grouping by commit. A tag needs npm repair when `package@version` is missing
   from npm, and it needs GitHub repair when the GitHub Release for that tag is missing. Tags needing neither are
   filtered out immediately.
3. Group only repair-needed tags by peeled commit. Empty commits disappear because their tags were already complete.
   Exclude `HEAD` because the current release target is handled by `smoo release version` and `smoo release publish`,
   not by the older-release repair loop.
4. Sort the remaining repair commits oldest-to-newest. Only after this sorted non-HEAD repair list exists does smoo
   start checking out commits.
5. For each repair commit, check out the commit once and load that checkout's direnv environment once. If any grouped
   tag still needs npm publish, run `nx run-many -t build --projects=<comma-separated npm-missing Nx projects>` once,
   then publish those packages using the npm dist-tag implied by each package version. If the commit only needs GitHub
   Releases, skip the build. Finally, create the missing GitHub Releases for the grouped tags that need them.

Both state queries have three answers, not two: the version is on npm or it is not, the GitHub Release exists or it does
not, and the network may answer neither. The clients' own retry ladders stay off (npm gets `--fetch-retries=0`) so a
genuine not-found costs exactly one request, while a failure that never reached a verdict — connection reset, DNS
failure, timeout, 5xx — is retried up to three times with bounded backoff. When every attempt dies in transport the run
refuses, naming the package, the version and the transport error, instead of guessing: read as missing it would
republish a version that exists, and read as present it would skip one that does not. That refusal is a network failure,
not a release failure — nothing was published or skipped by the query, so the run is safe to re-dispatch.

Pending release state should be a suffix of the release-target timeline because `repair-pending` runs before every
publish. Once a complete release target is reached, older targets are assumed complete; an observed gap in repair state
violates the workflow invariant and should fail loudly instead of silently repairing history out of order.

Publishing:

- `prerelease` publishes with npm dist-tag `next`.
- Stable bumps publish with npm dist-tag `latest`.
- `smoo release publish` pushes missing branch/tag refs, publishes missing npm versions, creates or updates GitHub
  Releases, and writes a GitHub Step Summary. Already published npm versions are skipped, so reruns after auth or
  network failures retry only the package versions npm does not have yet.
- After a successful non-dry-run stable release at the branch tip, `smoo release publish` runs an untagged
  `prerelease --preid next` version bump for the released stable packages and pushes that branch commit. This prepares
  the codebase for the next development prerelease without creating prerelease release tags or publishing npm packages.
- npm registry state gates publish idempotency only. It decides which already-versioned package tarballs still need to
  be published during a real release retry, not whether versioning should run or whether the workflow has a release to
  publish.
- Before npm publish, smoo runs `nx run-many -t build --projects=<comma-separated npm-missing Nx projects>` for exactly
  the packages whose `name@version` is not on npm yet. Nx cache makes this cheap when the managed workflow already built
  the same projects, and it keeps reruns self-sufficient when repairing a previously selected `HEAD` release target.
- Publish uses `bun pm pack` to create package tarballs, then publishes those tarballs with latest npm CLI and
  `--provenance`. Each package uses the npm dist-tag implied by its own version (`next` for prereleases, `latest` for
  stable versions). smoo pins internal `workspace:*` dependency ranges to exact versions in the packed manifest and
  fails before publish if a packed manifest still contains `workspace:` or an internal dependency other than its pin.
- npmjs accepts `--provenance` only from GitHub-hosted runners (`RUNNER_ENVIRONMENT=github-hosted`). On GitHub Actions,
  smoo refuses a public provenance publish when `RUNNER_ENVIRONMENT=self-hosted` before calling npm, so the failure
  names runner policy instead of trusted-publishing credentials. Private Forgejo publication does not use provenance.
  Local public publishes (no `GITHUB_ACTIONS`) are unchanged.
- [npm CLI][npm] owns publish authentication. Packages use [trusted publishing][npm-trusted-publishing] with [GitHub
  Actions OIDC][github-actions-oidc] from the workflow's `id-token: write` permission. Package names must exist on npm
  before CI publish runs; use `smoo release trust-publisher --bootstrap` locally to publish `0.0.0-bootstrap.0` under
  the `bootstrap` dist-tag for new package names before configuring trust.
- `smoo release bootstrap-npm-packages` scans owned `npm:public` release packages missing from npm, runs
  `npm login --auth-type=web` once unless `--skip-login` is passed, and publishes a minimal placeholder package with
  `--access public --tag bootstrap`. npm inherits the terminal and owns browser verification, including its five-minute
  remember option; smoo does not prompt for an OTP per package. `--otp` explicitly opts into numeric OTP authentication.
  It supports `--dry-run` and `--package <name...>` for targeted bootstraps.
- `smoo release trust-publisher` configures [npm trusted publishing][npm-trusted-publishing] for every owned release
  package. It uses the root `package.json` `repository.url` as the GitHub `owner/repo`, uses `publish.yml` as the
  trusted workflow, grants that workflow npm's `--allow-publish` permission, and runs `npm trust` from PATH, where the
  devenv-pinned Node supplies an npm new enough for the feature. It does not pre-login: `npm trust list` and
  `npm trust github` own normal authentication so npm can offer the 5-minute trust/publish challenge bypass. If
  `npm trust list` denies access, smoo reports the active npm identity and package owners, opens
  `npm login --auth-type=web` once so the operator can switch accounts, then retries the lookup. A second denial fails
  instead of looping. Pass `--package <name...>` to target specific owned packages. Pass `--bootstrap` to create missing
  npm package names first, then configure trusted publishing in the same command. With `--bootstrap`, `--skip-login`
  only skips the placeholder publish login. Existing matching trusted publishers are skipped via
  `npm trust list <package> --json`.

GitHub Releases:

- `smoo release publish` delegates to `nx release changelog` once per owned package whose current package release tag is
  at `HEAD`, passing that package's version explicitly for independent releases after npm publish succeeds.
- Nx project changelogs are configured to create or update GitHub Releases, not local changelog files.
- Generated release notes are package-scoped Conventional Commit changelogs. Init defaults author rendering and GitHub
  username lookup on, while validation allows repos to override those render options.

The release flow is designed to be rerun after partial failure. Nx owns local version/tag behavior, while smoo derives
durable completion state from the remote branch, release tags, npm registry versions, and GitHub Releases. Repeated
Publish runs converge without self-spawning another workflow run.

## Wrangler Commands

### `smoo wrangler deploy-stage --stage <stage> [--config <path>]`

Without `--config`, deploys the project's own source configuration with `--env <stage>`; a `prN` stage is derived from
`[env.staging]`. The source configuration is discovered in wrangler's own precedence — `wrangler.jsonc`,
`wrangler.json`, `wrangler.toml` — and the two JSON spellings are read with the JSONC parser wrangler uses for them, so
comments and trailing commas are fine. A project carrying more than one of those files is refused by name: wrangler
would read the first and ignore the rest without saying so, and that is how a repo ends up deploying a config nobody is
editing.

Both formats parse into one model, so a stage derives identically from either: the same plan, the same resources, the
same refusals. The committed file is never rewritten. A `prN` stage's derived configuration is written beside it as a
temporary `.wrangler.smoo-*.json` that the deploy deletes afterwards — JSON whichever format the source was, because
wrangler selects its parser by extension and a file read once by a machine has no reader for comments.

With `--config <path>` the target is a build-generated, env-block-free `wrangler.json` (what the Cloudflare Vite and
Astro adapters emit). `staging` and `production` deploy it as-is, with no `--env` flag. A `prN` stage treats it as the
staging template and derives a copy beside it: worker name (`<base>-prN` from a `-staging` name), routes and vars by
hostname label (hosts without a `staging` label are pinned to staging and dropped; a template whose routes are all
pinned is refused, since the stage would deploy unrouted), KV namespaces created by title, R2 buckets, D1 databases
created by name with their migrations applied, `services` bindings and rate limits. `smoo wrangler cleanup-pr` (below)
deletes what those deploys recorded.

Before a `prN` deploy creates anything, it records every item its plan names: the Worker, its KV namespaces, D1
databases and R2 buckets, custom domains, routes and wildcard DNS records. Each is one empty object in the R2 bucket
`smoo-stage-records`, keyed by repository, stage and Worker, so a deploy that fails halfway leaves nothing unrecorded.
Planned items already there are recorded too. There is one such bucket per Cloudflare account, shared by every
repository that deploys there; never delete it. A route is recorded under the zone `wrangler deploy` binds it in: the
one its `zone_id` names, or the most specific zone of the account that is its `zone_name` or a parent of it, ignoring
letter case, or, when it declares neither, the most specific one containing its host. A `*.` route with a `zone_name`
gets its wildcard DNS record created and recorded in that same zone. A route that none of those finds is refused before
anything is recorded or created. A route that declares both `zone_id` and `zone_name`, which wrangler refuses, is
refused on any stage, `staging` and `production` too, as the configuration is read and before anything is created.

The repository is the `repository` of the workspace root's `package.json` (found by git; the root must hold `nx.json`),
as `host/owner/repo` whatever form it is written in: `https://`, `git+ssh://`, `git@host:owner/repo`, `github:`,
`gitlab:`, `bitbucket:` or bare `owner/repo`. A `prN` deploy without one is refused before any Cloudflare call. In CI,
where `GITHUB_REPOSITORY` is set, its owner/repo must match, so a fork, a template copy or a copied manifest that keeps
another repository's URL is refused rather than recorded as that repository. Renaming the repository starts new records;
the old ones stay behind. `staging` and `production` deploys record nothing and read no root manifest.

Upgrading from a smoo that did not record stages: follow
[Upgrading to a smoo that records stages](#upgrading-to-a-smoo-that-records-stages).

- `--config` deploys ignore `CLOUDFLARE_ENV`. There is no `--env` flag for a flat config, so wrangler would otherwise
  fall back to that variable and rename the worker after it.
- The secrets manifest (`.dev.vars.example`) and the temporary secrets file come from the working directory, not from
  beside the `--config` file.
- Secrets are gated per stage. `smoo.wrangler.secretStages` in the project's `package.json` maps a declared secret name
  to the stages that require it, and the mapping cuts both ways: a listed stage REFUSES to deploy when that secret has
  no value in the environment and none on the Worker, and an unlisted stage never RECEIVES it even when the deploying
  shell exports one. `preview` matches any `prN`. A name absent from the map is required by every stage.
- The refusal happens before any Cloudflare mutation and names every missing secret at once, so a first deploy reports
  the whole list instead of one name per attempt. Values never appear in a message or in argv.
- Both directions are load-bearing, and neither is a lint. `--secrets-file` applies additively — wrangler deletes
  nothing it is not told about — so a secret introduced after a stage's first deploy would otherwise never arrive and
  the Worker would keep serving without it, silently. And a token scoped to preview stages, exported by a shell that
  also deploys production, would otherwise install a test-only capability into production.
- Migrations run only for the D1 bindings that declare a `migrations_dir`.
- For a `prN` stage, an R2 bucket or D1 database whose name has no exact `staging` segment is refused, before any
  Cloudflare resource is created: reusing the name verbatim would share staging's data with the pull request.
- A non-wildcard route gets no DNS record from this command; the stage's wildcard record must already exist.
- D1 migrations are auto-confirmed: the command captures wrangler's output, so wrangler sees a non-interactive session
  and answers its own "apply migrations?" prompt with yes. Point it only at a stage you mean to migrate.

### `smoo wrangler cleanup-pr --pr <number> [--dry-run] [--json]`

Deletes a closed pull request's stage: exactly what this repository's `prN` deploys recorded in the account's
`smoo-stage-records` bucket, and nothing else. It reads only its own repository's keys for that stage, so another
repository deploying into the same account, or this repository's `pr70`, is never touched. It runs from anywhere in the
workspace; the repository is read from the root `package.json` the same way the deploy reads it.

For a local API-compatible endpoint (for example an integration-test server), set `CLOUDFLARE_API_BASE_URL` to its full
`/client/v4` URL; unset it to use Cloudflare's API. The CLI sends `CLOUDFLARE_API_TOKEN` to that endpoint as a Bearer
token, so only point it at a server you trust.

- Every recorded item is looked up before the first delete. A recorded zone is found by name within the
  `CLOUDFLARE_ACCOUNT_ID` account, and only recorded zones and recorded kinds are listed.
- A recorded zone the token does not list stops the command before anything is deleted, with every record kept. A token
  narrowed to fewer zones lists exactly what a deleted zone would, so the absence does not show that the zone's routes
  and DNS records are gone. For a zone that still exists, give the token what a deploy needs on it (Zone Read, Zone DNS
  write and Workers Routes write) and run the command again. For a zone that was really deleted, delete the records that
  name it, and only those: its route and DNS records, under `v1/<scope>/prN/<worker>/route/<zone>/` and
  `v1/<scope>/prN/<worker>/dns/<zone>/`. The error lists each of their keys as stored, with percent-encoded segments;
  delete the objects by exactly those keys, for example in the Cloudflare dashboard, then run the command again.
- A recorded item that no longer exists counts as already gone. A recorded route or custom domain that a Worker outside
  the stage now holds is left in place and named in the output, and so is the wildcard DNS record such a route still
  needs.
- Deletes run in dependency order: custom domains, routes, wildcard DNS records, Workers, KV namespaces, each R2
  bucket's objects and then the bucket, D1 databases. A Worker is deleted even while another Worker still binds it,
  since a stage's Workers bind each other. A custom domain's own DNS record goes with the domain.
- The records are deleted last. If a delete fails, the command stops with every record kept, and running it again
  finishes the stage.
- `--dry-run` lists what cleanup would delete and deletes nothing: the same records, the same lookups and the same
  refusals as the deleting run (including the invisible-zone refusal), resolved before anything would be written. With
  `--json` it prints the inventory as JSON — the stage, the scope, how many records it read, every candidate by name and
  id, how many recorded items are already gone, and what would be left in place; R2 buckets appear with their object
  counts only, never their keys or contents. `--json` without `--dry-run` prints the deleting run's own result as JSON.
  A stage with no records is reported as `recorded: 0` with the same warning the sentence carries: no records never
  means the stage's items are gone. On a refusal or a failed delete — an unreadable repository manifest, an invisible
  zone, a delete that stops partway — the command exits nonzero, prints the error to stderr, and prints no JSON at all;
  `--json` reports only a successful run. The deleting result always includes every deletion counter, including zero
  counts when all recorded items were already gone; an empty counter object is not an all-zero report.
- It prints one line, such as `Cleaned pr7 of github.com/acme/app from 23 records: deleted 3 Workers, ...`, or
  `Nothing is recorded for pr7 of github.com/acme/app, so nothing was deleted. ...` when the stage has no records. That
  is expected when the pull request deployed nothing or an earlier cleanup already removed its stage. A stage an older
  smoo deployed has none either, and neither does one deployed while the root `package.json` named another repository,
  such as before a rename: cleanup reads only the records of the repository that file names now (see renaming the
  repository in `smoo wrangler deploy-stage` above). Cleanup cannot tell these cases apart, so the line claims none of
  them. Both lines exit 0, so a green cleanup job that printed `Nothing is recorded` does not mean the stage's items are
  gone: that line says they may still be live and have to be checked for by hand. A `Cleaned` line covers only what the
  records name, which for a stage deployed across the upgrade can miss items (see
  [Upgrading to a smoo that records stages](#upgrading-to-a-smoo-that-records-stages)).

Known gaps:

- A deploy of the same stage that runs outside the pull request's CI concurrency group (a runner that ignores
  `concurrency`, or a local deploy during the cleanup) can create an item after the cleanup looked it up. The cleanup
  then deletes that item's record, and the item is left without one.
- Re-running an old failed cleanup job replays the `closed` event. If the pull request was reopened and deployed since,
  the re-run deletes that open pull request's live stage.
- Re-running a CI or cleanup run started before the upgrade to this smoo runs that run's old workflow: CI in the old
  concurrency group, which the cleanup neither waits for nor cancels, and the cleanup as the old sweep by name. See
  [Upgrading to a smoo that records stages](#upgrading-to-a-smoo-that-records-stages).
- Wrangler's own Workers Sites namespace (`__<worker>-workers_sites_assets`) is not in the plan, so it is not recorded
  and not deleted.

### `smoo wrangler sweep-pr-stages [--pr <number>] [--json]`

The safety net behind `cleanup-pr`. The generated `pr-preview-cleanup.yml` runs `cleanup-pr` when a pull request closes
and retries it three times; a cleanup that still fails, was cancelled or never ran leaves the stage's Workers, and their
Durable Object namespaces, against the account's limit of 500. Past it every stage deploy fails with Cloudflare error
10067, and `deploy-stage` then names this command and the workflow that runs it.

The generated `pr-stage-sweep.yml` runs this every 6 hours and by hand (Actions > PR Stage Sweep, optionally with one PR
number). It lists every `prN` this repository holds records for, asks the forge for each pull request's state with
`GH_TOKEN`/`GITHUB_TOKEN`, and runs `cleanup-pr` for each one that is closed and whose head and base are this
repository. An open pull request is kept; a state the forge cannot answer is a failure, never read as closed. One
stage's failure does not stop the others. `--pr` restricts the sweep to that one pull request, still only if closed.
Outside CI it needs the stage deploy's `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` plus a `GH_TOKEN` that reads
pull requests, and asks GitHub about the github.com repository the root `package.json` names; any other forge needs
`FORGEJO_SERVER_URL` and `FORGEJO_REPOSITORY`.

It then counts the account's Durable Object namespaces and writes a report to stdout and, in Actions, the job summary.
It exits 1 when a stage could not be cleaned up or when more than 80% of the 500 namespaces are in use, so the scheduled
run goes red and the forge notifies. Like `cleanup-pr`, it deletes only recorded items: a stage deployed before smoo
recorded stages is not found, and what holds namespaces then has to be found by hand. The sweep runs outside the pull
requests' CI concurrency groups: a pull request reopened and deployed between its state lookup and its cleanup loses
that deploy, as with re-running an old cleanup job (above).

### Upgrading to a smoo that records stages

The upgrade changes three things at once. A `prN` deploy records its stage before it creates anything, so it needs R2
and a root `repository` (see `smoo wrangler deploy-stage` above). A pull request's CI concurrency group was
`${{ github.workflow }}-${{ github.ref }}` (`CI-refs/pull/N/merge` on GitHub) and is now `CI-N`. The cleanup workflow
ran in no group, and its `cleanup-pr` deleted every item in the account whose name carries `prN`, whichever repository
deployed it; it now runs in the pull request's CI group and deletes only what the stage's records name.

Every run uses the workflow file, and with it the group and the smoo, of the commit it runs:

- A pull request's CI run uses its test merge commit: its head merged into its base. A pull request based on the branch
  the upgrade merges into switches at its next push. A stacked pull request, based on another feature branch, keeps the
  old workflow, group and smoo until that base contains the upgrade (after a rebase or merge of the base, or a retarget
  of the pull request), and switches at its first push after that.
- A close runs the cleanup workflow of the commit it carries. A close whose commit predates the upgrade, such as that of
  a stacked pull request whose base does not contain it yet, runs the old sweep by name in no concurrency group.
- A re-run uses the workflow of the run it repeats.

An old CI run is in the old group, which the new cleanup neither waits for nor cancels, so a deploy still running there
can recreate an item after the cleanup deleted it and its record. The procedure:

1. Before the upgrade's own pull request deploys, enable R2 on the account (once, in the dashboard), give the deploy
   token R2 write, and give the root `package.json` a `repository`. Pull-request deploys need R2 even without R2
   bindings.
2. Just before merging the upgrade, let every pull request's CI and PR Preview Cleanup run that is running, queued or
   waiting finish, or cancel it and see it stopped. A queued old run can start after the merge, with the old workflow
   and group.
3. Merge the upgrade.
4. Bring a stacked pull request's base up to the upgrade (rebase or merge the base, or retarget the pull request) only
   while none of the pull requests this moves has a run running, queued or waiting. Before the first push to each of
   them after that, check again that it has none. Close a stacked pull request only once its base contains the upgrade;
   closed earlier, it runs the old cleanup.
5. Never re-run a CI or cleanup run started before the upgrade. Where such a cleanup failed, delete that stage's `*-prN`
   items by hand instead.
6. After the cleanup of each pull request that was open across the upgrade, check its `*-prN` items by hand and delete
   what is left, whatever the cleanup's line says, `Cleaned ...` included. Its first deploy on the new smoo records only
   what its current configuration deploys: an item an older smoo deployed for the stage that the configuration no longer
   names stays unrecorded, and so does an item an old run still deploying created after the cleanup. A pull request
   closed before any deploy on the new smoo has no records, so the new cleanup reports `Nothing is recorded`.

There is no fallback sweep by name, since that would delete other repositories' stages again.

## Why This Shape

The important design goal is one source of truth per convention:

- [Nx] `npm:public` tags decide what has a public npm package contract.
- Matching root/package `repository.url` values decide which public packages are released by the current repo.
- Managed files decide what generated CI and hooks should look like.
- Root package metadata provides defaults only for owned public packages.
- Actual workspace package names decide which dependency ranges become `workspace:*`.
- Package manifests decide Bun lockfile workspace versions; a release pack pins an unpublished `-next` dependency at its
  last stable tag in the packed manifest, never in the lockfile.
- [`sherif`] handles broad package hygiene.
- [`jactionlint`] checks GitHub Actions correctness, security, and policy.
- [`publint`] and [`attw`][are-the-types-wrong] validate real packed artifacts.

This keeps `smoo` small where external tools already do the job, but keeps SmoothBricks-specific policy native where
generic tools do not know the repo contract. In particular, `sherif` is useful for package hygiene, but it does not know
SmoothBricks publish metadata, release tags, generated workflow files, or Nx release policy. Those remain `smoo`
conventions.

## Local Verification

Typical verification after changing `smoo`:

```bash
nx typecheck @smoothbricks/cli
nx lint @smoothbricks/cli
smoo monorepo validate
```

The release-ref witness distinguishes a successful empty tag list from a failed Git read. Its negative control reads an
unborn `HEAD` in an existing repository, so Git itself refuses the read; a missing working directory only proves that
process startup failed.

## Links

[are-the-types-wrong]: https://github.com/arethetypeswrong/arethetypeswrong.github.io/tree/main/packages/cli
[Bun]: https://bun.sh/
[bun-link-workspace]: https://github.com/oven-sh/bun/issues/24190
[Cachix]: https://www.cachix.org/
[CommonJS]: https://nodejs.org/api/modules.html
[Conventional Commits]: https://www.conventionalcommits.org/
[devenv]: https://devenv.sh/
[direnv]: https://direnv.net/
[ESM]: https://nodejs.org/api/esm.html
[git-format-staged]: https://github.com/smoothbricks/git-format-staged
[GitHub Actions]: https://docs.github.com/actions
[github-actions-oidc]:
  https://docs.github.com/actions/deployment/security-hardening-your-deployments/about-security-hardening-with-openid-connect
[`jactionlint`]: https://github.com/jdx/jactionlint
[Nix]: https://nixos.org/
[Node.js]: https://nodejs.org/
[npm]: https://www.npmjs.com/
[npm-trusted-publishing]: https://docs.npmjs.com/trusted-publishers
[Nx]: https://nx.dev/
[nx-release]: https://nx.dev/features/manage-releases
[`publint`]: https://publint.dev/
[`sherif`]: https://github.com/QuiiBz/sherif
