/**
 * The Linux compile gate, in one place.
 *
 * CI validates on Linux, so Rust behind a `cfg(target_os)` arm that only Linux
 * compiles is invisible to every check a macOS host can run: a full local lint
 * passes and CI still goes red on unused imports, unresolved names and dead code
 * inside the `not(target_os = "macos")` branch. Closing that needs three pieces
 * to agree: a shell carrying the Linux toolchain (zig, cargo-zigbuild and the
 * x86_64-unknown-linux-gnu rust-std, every managed devenv shell's), an Nx target
 * per Cargo workspace that asks for the triple, and a root script that runs it.
 * They live here together because the plugin infers the target while the CLI
 * installs the script and reports a project missing it; kept apart, the three
 * spellings drift and the gate silently stops gating.
 */

/**
 * The triple CI's Linux job compiles, and the one a macOS host can cross-check.
 * `languages.rust.targets` in the managed devenv module installs its rust-std.
 */
export const CARGO_LINUX_TRIPLE = 'x86_64-unknown-linux-gnu';

/**
 * Nx target name. No colons, per the repo's target-naming rule.
 *
 * Deliberately NOT suffixed `-linux`: that suffix is the reserved platform
 * family `LINUX_PLATFORM_TARGET_GLOBS`, which the publish workflow fans out over
 * to build release ARTIFACTS on a Linux runner, which `platformTargetFamily`
 * classifies by, and which flags a project as platform-bearing. A validation
 * target that emits nothing must not be swept into artifact machinery, so it
 * carries the neutral `-cross` qualifier — also outside the `-js`/`-napi`/`-wasm`
 * build-output families, so no aggregate `build` picks it up either.
 */
export const CARGO_CROSS_LINT_TARGET = 'cargo-lint-cross';

/**
 * What the cross lint prints when it is asked to replay and not compile: on a
 * Darwin cache miss under the managed pre-push probe this line, and only this
 * line, means the key missed. The hook reads its output for exactly this text to
 * tell a miss from any other Nx failure.
 */
export const CARGO_CROSS_LINT_REFUSAL = 'cargo-lint-cross is not cached for this tree; run: bun run check:linux';

/**
 * Set to `1` by the managed pre-push probe, which asks Nx for the cross target's
 * cached verdict and must never start the clippy itself. Nx hashes no
 * environment a target does not declare, so the probe's key is the gate's.
 */
export const CARGO_CROSS_LINT_REPLAY_ONLY_ENV = 'SMOO_CROSS_LINT_REPLAY_ONLY';

const CARGO_CROSS_LINT_MISSING_TOOL =
  "cargo-lint-cross needs cargo-zigbuild, which every managed devenv shell carries; run it in the checkout's shell: bun run check:linux";

const CARGO_CROSS_LINT_GUARD = `[ "\${${CARGO_CROSS_LINT_REPLAY_ONLY_ENV}:-}" != 1 ] || { echo '${CARGO_CROSS_LINT_REFUSAL}' >&2; exit 2; }; command -v cargo-zigbuild >/dev/null || { echo "${CARGO_CROSS_LINT_MISSING_TOOL}" >&2; exit 2; }`;

/**
 * The prefix `cargoFrozen` writes. Exported so target inference can recognize
 * the commands whose precondition `CARGO_FETCH_TARGET` supplies without
 * re-spelling the flag; a second copy would silently stop matching.
 */
export const CARGO_FROZEN_PREFIX = 'cargo --frozen ';

/**
 * cargo-zigbuild's spelling of frozen clippy. The flag sits on the subcommand
 * because cargo does not forward a global `--frozen` to an external one:
 * `cargo --frozen zigbuild` resolves and writes Cargo.lock as if unflagged
 * (measured). And `cargo-zigbuild` is run directly rather than as
 * `cargo zigbuild`, so its inner `cargo` is the one on PATH rather than the
 * real binary cargo would hand it through `CARGO`.
 */
const CARGO_ZIGBUILD_CLIPPY_FROZEN_PREFIX = 'cargo-zigbuild clippy --frozen ';

/** Does this command text run frozen cargo, directly or through cargo-zigbuild? */
export function runsFrozenCargo(text: string): boolean {
  return text.includes(CARGO_FROZEN_PREFIX) || text.includes(CARGO_ZIGBUILD_CLIPPY_FROZEN_PREFIX);
}

/**
 * `--frozen` is cargo's `--locked` + `--offline`. Cargo.lock and the registry
 * cache are inputs: inferred cargo must not rewrite the lockfile or fetch.
 * The flag sits on `cargo` so nextest sees a cargo-level option, not its own.
 *
 * The registry cache being an INPUT is a precondition, and offline cargo
 * enforces it at RESOLUTION, before it selects a single target: an offline
 * registry source only reports packages already downloaded, so one absent
 * member of the lockfile's graph makes the whole workspace unresolvable with
 * `no matching package named <dep> found`. The failure therefore has nothing to
 * do with which targets a command builds — `build`, `check`, `test --lib` and
 * `test --no-run` all fail identically on a dependency only a bench needs — and
 * narrowing a command's target selection cannot cure it.
 *
 * Dev- and bench-only dependencies are the exposed class. A build downloads the
 * normal dependency graph, so on a runner that builds before it tests those are
 * warm by accident; nothing downloads a dev-dependency until something compiles
 * a test target, and by then `--frozen` refuses to. `CARGO_FETCH_TARGET` below
 * turns that accident into a stated dependency.
 */
export function cargoFrozen(args: string): string {
  return `${CARGO_FROZEN_PREFIX}${args}`;
}

/**
 * Nx target name. Downloads one Cargo workspace's locked dependency graph so
 * every `cargoFrozen` command in that workspace can resolve offline. No colons,
 * per the repo's target-naming rule, and outside the `-js`/`-napi`/`-wasm` and
 * platform-suffix families so no aggregate sweeps it up.
 */
export const CARGO_FETCH_TARGET = 'cargo-fetch';

/**
 * `--locked` rather than bare `cargo fetch`: this downloads exactly the graph
 * Cargo.lock pins and fails loudly on a stale lockfile. Without it a fetch could
 * re-resolve and hand `--frozen` a cache built from a different graph than the
 * lockfile names, which is the guarantee `--frozen` exists to give.
 *
 * `fetch` and nothing else, because fetching is the only act that needs the
 * network; every compile downstream stays frozen.
 *
 * No `--target`: with no triple named cargo fetches every target's
 * dependencies, so one run also covers `CARGO_CROSS_LINT_TARGET`'s Linux triple.
 */
export const CARGO_FETCH_COMMAND = 'cargo fetch --locked';

/**
 * Deny warnings through Cargo's `build.warnings`, never `-- -D warnings`.
 *
 * Arguments after `--` reach clippy-driver through `CLIPPY_ARGS`, which Cargo
 * hashes into every member unit's fingerprint. A gate that passes
 * `-D warnings` therefore owns a unit set of its own: it and a plain
 * `cargo clippy` invalidate each other, re-checking every member each time.
 * `build.warnings` is Cargo's own verdict over the diagnostics it collected,
 * including those it replays from Fresh units, and it reaches no compiler
 * invocation, so every caller shares one unit set while the gate still fails.
 *
 * On the command line rather than in a config file: the gate's verdict is not
 * a repository's local choice, and `--config` outranks every config file.
 */
export const CARGO_DENY_WARNINGS = `--config 'build.warnings="deny"'`;

/**
 * Clippy rather than `cargo check`, and warnings denied, because that is
 * exactly what CI's `lint` runs; a weaker local command would pass where CI
 * fails.
 *
 * `--all-targets` is what answers "what does test mean when cross-compiling": it
 * type-checks bins, tests, benches and examples for the target, so test CODE is
 * verified for Linux while nothing is executed — nothing can be, since an x86_64
 * Linux binary does not run on Apple Silicon. There is deliberately no separate
 * cross test target; it could only recompile these crates to produce a harness it
 * must then refuse to launch.
 *
 * `--target` is explicit rather than inherited from an ambient CARGO_BUILD_TARGET,
 * so the triple belongs to this target and a host lint can never pass for a cross
 * one.
 *
 * cargo-zigbuild rather than plain cargo because ring compiles C for the target
 * from its build script, and build scripts run even under clippy: zig is the
 * C compiler for every Linux triple on every host, the same one the Linux
 * artifacts build with, so the check needs no per-triple cross gcc.
 *
 * `cargo fmt` is absent on purpose: formatting is target-independent and already
 * covered by `cargo-lint`, so repeating it here would only cost time.
 *
 * Keep the caller's CARGO_HOME: it owns registry sources, credentials and global
 * Cargo configuration, including paths relative to that configuration. Relocating
 * or replaying it through --config changes path resolution or precedence; the
 * one `--config` here sets `build.warnings` alone.
 * Cargo may serialize registry access on its package-cache lock; these checks
 * are unbounded, and correctness takes priority over overlapping that access.
 *
 * `target/cargo-lint-cross` stays its own directory: a foreign triple's units
 * are distinct anyway, and its own lock keeps the cross check from queueing
 * behind host builds.
 */
export const CARGO_CROSS_LINT_COMMAND = `${CARGO_CROSS_LINT_GUARD}; ${CARGO_ZIGBUILD_CLIPPY_FROZEN_PREFIX}--workspace --all-targets --target ${CARGO_LINUX_TRIPLE} --target-dir target/cargo-lint-cross ${CARGO_DENY_WARNINGS}`;

/**
 * `target/cargo-lint`: clippy writes a directory of its own, as the cross lint
 * does. Cargo flocks one build directory per invocation, and a workspace-wide
 * check is the longest Cargo invocation in a gate, so in the dev build's
 * `target/` it would queue the test archive and every dev build behind its lock.
 * The price is that clippy compiles its own host units (build scripts,
 * proc-macros) once per directory; cargo retention passes it as a nested root of
 * the target directory, reclaiming its superseded generations but not its
 * `incremental/`. A plain `cargo clippy --workspace --all-targets
 * --target-dir target/cargo-lint` checks exactly these units.
 */
export const CARGO_LINT_CLIPPY_COMMAND = cargoFrozen(
  `clippy --workspace --all-targets --target-dir target/cargo-lint ${CARGO_DENY_WARNINGS}`,
);

/**
 * Per-package `cargo clippy` command scoping lint to the given Cargo member packages
 * (or `--workspace` when empty), sharing `target/cargo-lint` without coupling unrelated crates.
 */
export function cargoLintClippyCommand(packages: readonly string[]): string {
  const scope = packages.length > 0 ? packages.map((pkg) => `-p ${pkg}`).join(' ') : '--workspace';
  return cargoFrozen(`clippy ${scope} --all-targets --target-dir target/cargo-lint ${CARGO_DENY_WARNINGS}`);
}

/**
 * Per-package `cargo fmt --check` command scoping formatting checks to the given Cargo member
 * packages (or `--all` when empty).
 */
export function cargoLintFmtCommand(packages: readonly string[]): string {
  if (packages.length === 0) return 'cargo fmt --all --check';
  return `cargo fmt --check ${packages.map((pkg) => `-p ${pkg}`).join(' ')}`;
}

/** Root `package.json` script name, in the repo's `verb:qualifier` style. */
export const CROSS_CHECK_SCRIPT_NAME = 'check:linux';

/**
 * The caller variables a declared command keeps: cowshed clears the environment of every command a land runs, its
 * gate and its push among them, and passes these on when the caller has them, with a `PATH`
 * (specs/cowshed/02_workspaces.md, "The declared commands' environment"). The managed pre-push hook spells the same
 * list in shell, and a test holds the two equal.
 */
export const DECLARED_COMMAND_IDENTITY = ['HOME', 'USER', 'LOGNAME', 'TERM', 'LANG', 'SSH_AUTH_SOCK'] as const;

/**
 * The developer entry point: one command on macOS that reports what CI's Linux
 * job would. A plain Nx run, because every managed devenv shell carries the
 * cross toolchain; the land gate's Nx graph holds the same target.
 *
 * It runs from the environment the land gate and the pre-push probe run in: the identity variables and `PATH` alone,
 * with the checkout's devenv entered over them. Run in the caller's shell, it keyed every cargo task on whatever that
 * shell carried and the checkout does not declare (an `AR=ar` from a parent directory's devenv moved the toolchain
 * input), so its verdict was one the probe never asks for.
 *
 * Deliberately NOT `--quiet`. The pre-push gate is a probe: it consults the Nx
 * cache and refuses a push that has no hit, never starting a compile of its own.
 * The clippy behind this script is unbounded, so a silent terminal is
 * indistinguishable from a hang.
 */
export const CROSS_CHECK_SCRIPT_COMMAND = `env -i ${DECLARED_COMMAND_IDENTITY.map((name) => `${name}="$${name}"`).join(' ')} PATH="$PATH" direnv exec "$PWD" nx run-many -t ${CARGO_CROSS_LINT_TARGET}`;

/**
 * A cross-built test archive and the target that EXECUTES it, per foreign
 * target triple the cargo workspace declares in
 * `[workspace.metadata.smoothbricks.test] cross-targets`.
 *
 * TWO names because the halves run on two machines. `cargo-lint-cross` above
 * type-checks foreign code and states outright that a cross TEST target could
 * only build a harness it must then refuse to launch — that is still true of
 * one machine. It stops being true across two: the triple's archive is built
 * where the cross toolchain is, shipped, and executed where those binaries are
 * native, which is the only arrangement in which a cross compile is proved by
 * running rather than by linking.
 *
 * `cargo-cross-test-` and not `cargo-test-`: `packageNameFromCargoTestTarget`
 * reads everything under that prefix as a crate, so a triple there would invent
 * a workspace member named `aarch64-apple-darwin` and make the per-crate
 * coverage policy unsatisfiable. The `-cross` qualifier is the same neutral one
 * `CARGO_CROSS_LINT_TARGET` carries, and for the same reason: it stays outside
 * every platform-suffix and build-output family, so no aggregate sweeps a
 * foreign archive into `build`.
 *
 * These names live here rather than beside the Cargo.toml reader because the
 * workflow generator renders jobs from them: the CLI already imports this
 * module, and a second spelling of the convention on that side would drift
 * silently the first time either half changed.
 */
export function cargoCrossTestArchiveTargetName(triple: string): string {
  return `cargo-cross-test-archive-${triple}`;
}

/**
 * Single multicore Cargo compilation stage for `triple`: compiles all workspace test binaries
 * once across all CPU cores without per-slice `.cargo-lock` contention so per-slice archive
 * targets can pack `.tar.zst` files in parallel.
 */
export function cargoCrossTestBuildTargetName(triple: string): string {
  return `cargo-cross-test-build-${triple}`;
}

/** Tiny deterministic build key file written by `cargo-cross-test-build-<triple>`. */
export function cargoCrossTestBuildKeyFile(triple: string): string {
  return `.cache/nextest/cross-build-${triple}.key`;
}

/**
 * Per-crate cross-compiled test archive target, sitting under `cargo-cross-test-`
 * (so it never enters the `build` aggregate or per-crate `cargo-test-` coverage)
 * and distinct from the workspace-level `cargo-cross-test-archive-<triple>`
 * aggregate so each crate caches and uploads independently below Cloudflare's
 * 100 MB remote-cache payload ceiling.
 */
export function cargoCrossTestCrateArchiveTargetName(packageName: string, triple: string): string {
  return `cargo-cross-test-crate-archive-${packageName}-${triple}`;
}

/** The bounded runner that executes one triple's archive (or aggregates per-crate runners). */
export function cargoCrossTestTargetName(triple: string): string {
  return `cargo-cross-test-${triple}`;
}

/** The bounded runner that executes one crate's cross-compiled test archive. */
export function cargoCrossTestCrateTargetName(packageName: string, triple: string): string {
  return `cargo-cross-test-crate-${packageName}-${triple}`;
}

/** Directory holding per-crate cross-compiled test archives for `triple`, relative to the cargo workspace root. */
export function cargoCrossTestArchiveDir(triple: string): string {
  return `.cache/nextest/archive-${triple}`;
}

/**
 * Archive file path for `triple`, relative to the cargo workspace root.
 * When `packageName` is provided, returns the per-crate archive inside
 * `cargoCrossTestArchiveDir(triple)`; when omitted, returns the legacy
 * workspace-wide archive path.
 */
export function cargoCrossTestArchiveFile(triple: string, packageName?: string): string {
  return packageName === undefined
    ? `.cache/nextest/archive-${triple}.tar.zst`
    : `${cargoCrossTestArchiveDir(triple)}/${packageName}.tar.zst`;
}

const CARGO_CROSS_TEST_ARCHIVE_PREFIX = cargoCrossTestArchiveTargetName('');
const CARGO_CROSS_TEST_BUILD_PREFIX = cargoCrossTestBuildTargetName('');
const CARGO_CROSS_TEST_CRATE_ARCHIVE_PREFIX = 'cargo-cross-test-crate-archive-';

/** Inverse of `cargoCrossTestArchiveTargetName`; null for per-crate leaf archives and every other target. */
export function cargoCrossTestTripleFromArchiveTarget(targetName: string): string | null {
  return targetName.startsWith(CARGO_CROSS_TEST_ARCHIVE_PREFIX) &&
    targetName.length > CARGO_CROSS_TEST_ARCHIVE_PREFIX.length
    ? targetName.slice(CARGO_CROSS_TEST_ARCHIVE_PREFIX.length)
    : null;
}

/** Whether `targetName` is a per-crate cross-test archive target for `triple`. */
export function isCargoCrossTestCrateArchiveTargetForTriple(targetName: string, triple: string): boolean {
  const suffix = `-${triple}`;
  return (
    targetName.startsWith(CARGO_CROSS_TEST_CRATE_ARCHIVE_PREFIX) &&
    targetName.endsWith(suffix) &&
    targetName.length > CARGO_CROSS_TEST_CRATE_ARCHIVE_PREFIX.length + suffix.length
  );
}

/** Whether `targetName` is a cross-test multicore build stage target (`cargo-cross-test-build-<triple>`). */
export function isCargoCrossTestBuildTarget(targetName: string): boolean {
  return (
    targetName.startsWith(CARGO_CROSS_TEST_BUILD_PREFIX) && targetName.length > CARGO_CROSS_TEST_BUILD_PREFIX.length
  );
}

/** Whether `targetName` is any cross-test archive target (aggregate or per-crate leaf). */
export function isCargoCrossTestArchiveTarget(targetName: string): boolean {
  return (
    cargoCrossTestTripleFromArchiveTarget(targetName) !== null ||
    (targetName.startsWith(CARGO_CROSS_TEST_CRATE_ARCHIVE_PREFIX) &&
      targetName.length > CARGO_CROSS_TEST_CRATE_ARCHIVE_PREFIX.length)
  );
}

/** The cached Nx target that cross-builds Go `go test -c` binaries + manifest for `triple`. */
export function goCrossTestBuildTargetName(triple: string): string {
  return `go-cross-test-build-${triple}`;
}

const GO_CROSS_TEST_BUILD_PREFIX = goCrossTestBuildTargetName('');

/** Inverse of `goCrossTestBuildTargetName`; null for every other target. */
export function goCrossTestTripleFromBuildTarget(targetName: string): string | null {
  return targetName.startsWith(GO_CROSS_TEST_BUILD_PREFIX) && targetName.length > GO_CROSS_TEST_BUILD_PREFIX.length
    ? targetName.slice(GO_CROSS_TEST_BUILD_PREFIX.length)
    : null;
}
