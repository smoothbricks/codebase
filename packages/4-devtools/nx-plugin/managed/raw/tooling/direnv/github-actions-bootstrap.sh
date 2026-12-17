#!/usr/bin/env bash
set -euo pipefail

# Resolve from this script's location, not the caller's cwd. GitHub Actions
# runs this from tooling/direnv today, but direct cwd-changing helpers are easy
# to misuse and break on repeated calls.
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../.." && pwd)"
# Host CI supplies its bind-mounted cache through the runner profile. Ephemeral
# runners must use the same repository path restored by cache-ttsc-plugins.
# A separate name on purpose: assigning to TTSC_CACHE_DIR itself would mutate
# the (possibly exported) environment that persist_devenv_environment later
# fingerprints as the pre-shell baseline.
ttsc_cache_dir_default="${TTSC_CACHE_DIR:-$repo_root/.cache/ttsc-plugins}"

# The CLI that evaluates the shell must be the commit whose modules the shell is
# locked to, so this installs the commit devenv.lock's `devenv` node names and
# nothing here restates it. `smoo monorepo check` holds that node to a release:
# it must name its remote and a commit that one of that remote's tags from
# v2.0.4 on names. `git ls-remote` answers that once per locked commit, when
# `smoo devenv update` or `smoo monorepo update` writes the answer to
# tooling/direnv/devenv-release.json; `check` only verifies that record, offline.
# devenv.yaml declares such a lock as `github:cachix/devenv/v2.3.1?dir=src/modules`.
# devenv.cachix.org has pinned the aarch64-darwin, aarch64-linux and
# x86_64-linux builds of every release from v2.0.4 on for good, so on those
# three systems the install substitutes rather than compiles. From v2.2 on
# devenv builds nothing for x86_64-darwin, so on an Intel macOS runner
# installing such a release fails rather than compiles; there only v2.0.4 to
# v2.1.2 are pinned. Some older tags, such as v2.0.3, have no pin, and their
# builds are already gone. The cache drops the build of any commit no tag
# names, an ancestor of a release included, after about six weeks, after which
# every cold runner compiles devenv from source (a build of main commit
# 4ed83c00, which reported 2.1.3 but was never tagged, was pushed on 2026-07-15
# and was gone by 2026-10-13).
#
# An unpinned `github:cachix/devenv` instead installs whatever HEAD is on the day
# a cold runner misses the store cache — a version that moves with no commit
# behind it, so it cannot be reviewed or bisected, and a CLI newer than the
# locked modules breaks eval-cache or flag compatibility with no diff to blame.
# `--accept-flake-config` makes it worse than untidy: it pre-trusts the
# substituters declared by a commit nobody looked at.
#
# Resolved lazily, on the paths that need it, because a host runner never does
# and that is the one branch which must not pay for a `nix eval`.
devenv_locked_rev() {
  local lock="$repo_root/tooling/direnv/devenv.lock" rev
  # nix, not jq: jq arrives with the shell this script is about to build, while
  # nix is guaranteed by the install step before it. fromJSON also beats
  # hand-rolled parsing of a file whose key order is not ours to assume.
  # Absolute-path readFile needs --impure; nix's own error is left on stderr
  # rather than swallowed, because an unresolvable pin is the failure these
  # functions exist to prevent.
  rev="$(nix eval --raw --impure --expr \
    "(builtins.fromJSON (builtins.readFile \"$lock\")).nodes.devenv.locked.rev")" || rev=""
  if [ -z "$rev" ]; then
    echo "install-devenv: cannot resolve .nodes.devenv.locked.rev from $lock" >&2
    echo "                set DEVENV_FLAKE to install a devenv explicitly" >&2
    return 1
  fi
  printf '%s' "$rev"
}

# Whether a devenv binary is the commit the lock names. `devenv version` prints
# "devenv <semver>+<short rev> (<system>)", so the abbreviated commit is right
# there and a prefix test against the full rev is the entire comparison — no
# assumption about how many characters devenv chooses to abbreviate to. A build
# with no "+<rev>" at all cannot prefix a 40-char hex rev, so it reads as a
# mismatch, which is the safe direction.
devenv_matches_lock() {
  local bin="$1" rev="$2" printed
  printed="$("$bin" version 2>/dev/null)" || return 1
  printed="${printed#*+}"
  printed="${printed%% *}"
  [ -n "$printed" ] || return 1
  case "$rev" in
    "$printed"*) return 0 ;;
  esac
  return 1
}

install_devenv() {
  local rev flake found=""
  # Host runners own their Nix profile, and that profile roots a /nix/store the
  # whole fleet shares, so an image-provided devenv is authoritative here
  # whatever commit it is — and a wrong one is never REPLACED, because
  # `nix profile remove --all` on a host would take the fleet's other roots with
  # it. SMOO_HOST_RUNNER comes from setup-devenv's runner-kind detection.
  #
  # With none present these runners install a devenv RELEASE, not the locked
  # rev. The lock pin exists to make the ephemeral runners' cached devenv
  # reproducible; a host installs into a long-lived shared profile whose blast
  # radius is the whole fleet, and pinning it down to an older CLI than the
  # fleet had been running broke it: run 34374650577 segfaulted the Rust linker
  # (devenv-rust-linker, clang exit 139) building cowshed-cli tests, where run
  # 34371205556 on the same commit range was green with floating 2a399e9.
  # 190959a is TWO COMMITS OLDER than what these hosts had been getting, so the
  # pin was moving them backwards.
  #
  # Floating `github:cachix/devenv` (devenv's main) was no better: on
  # 2026-10-16 main moved to a nix 2.35.2 that devenv.cachix.org does not
  # serve, every host compiled 65 derivations, and nix-store-2.35.2 failed to
  # build — CI went red fleet-wide with no commit here to bisect. A release
  # tag fixes both: devenv.cachix.org pins every release from v2.0.4 on for
  # good, so it always substitutes, and it moves only when this line does.
  # Keep it at or above what the consuming locks name.
  if [ "${SMOO_HOST_RUNNER:-false}" = true ]; then
    if command -v devenv >/dev/null 2>&1; then
      echo "using host devenv: $(command -v devenv) ($(devenv version))"
    else
      flake="${DEVENV_FLAKE:-github:cachix/devenv/v2.4.0}"
      echo "host runner has no devenv; nix profile add ${flake}"
      nix profile add --accept-flake-config "$flake"
    fi
    devenv_path_and_caches
    return 0
  fi

  rev="$(devenv_locked_rev)"
  # The store cache carries content only, never the Nix profiles, so the normal
  # ephemeral case is that nothing is installed yet and this profile-adds the
  # locked rev against an already-warm /nix — an evaluation and a link, not a
  # download. Anything that does turn up on PATH is still checked rather than
  # trusted, because "a devenv exists" was never the question.
  if command -v devenv >/dev/null 2>&1; then
    found="$(command -v devenv)"
  elif [ -x "$HOME/.nix-profile/bin/devenv" ]; then
    found="$HOME/.nix-profile/bin/devenv"
  fi

  if [ -n "$found" ] && devenv_matches_lock "$found" "$rev"; then
    echo "using locked devenv: $found ($("$found" version))"
  else
    flake="${DEVENV_FLAKE:-github:cachix/devenv/$rev}"
    if [ -n "$found" ]; then
      # Replacing needs the old entry gone first: `nix profile add` would
      # otherwise refuse on a bin/devenv collision at equal priority. --all is
      # exact rather than blunt, because devenv is the only thing this script
      # ever profile-adds, so a wrong devenv means a wrong profile.
      echo "replacing devenv $("$found" version 2>/dev/null) — lock names ${rev:0:7}"
      nix profile remove --all
    fi
    echo "nix profile add ${flake}"
    nix profile add --accept-flake-config "$flake"
  fi
  devenv_path_and_caches
}

devenv_path_and_caches() {
  if [ -d "$HOME/.nix-profile/bin" ]; then
    echo "$HOME/.nix-profile/bin" >> "${GITHUB_PATH:-/dev/null}"
  fi
  if [ -n "$ttsc_cache_dir_default" ]; then
    mkdir -p "$ttsc_cache_dir_default"
  fi
}

build_devenv_shell() {
  if [ "${SMOO_TEST_RUNTIME_ONLY:-false}" = true ]; then
    build_test_runtime
    return 0
  fi
  local since
  since="$(date +%s)"
  # The installs are devenv tasks, and a failed task does not fail
  # `devenv shell`; `devenv tasks run` does, so CI runs them first and the
  # shell capture below then finds them current. Its evaluation is the one
  # the capture reuses from devenv's eval cache.
  devenv tasks run smoo:install smoo:cargo-fetch
  persist_devenv_environment
  # Only the ephemeral-runner path of setup-devenv opts in: the scan walks the
  # whole store, which on a developer host or a host runner is large and not
  # ours to root.
  if [ "${SMOO_ROOT_BUILD_INPUTS:-false}" = true ]; then
    root_build_inputs "$since"
  fi
}

# The store cache's post phase collects garbage down to the live roots before
# it saves, and the shell's own root (.devenv/gc/shell) covers only the build
# closure. What evaluation fetched and built - flake input sources, the
# import-from-derivation outputs devenv-nixpkgs-patched and cabal2nix-* - has
# no root, so it was collected on the miss run and every hit run rebuilt it
# (measured at ~80s of a 150s setup on hosted macOS, run 34427309827). devenv
# records no store paths in its eval cache, so the exact set is the paths this
# build registered: root them under .devenv/gc, which the devenv cache carries
# and /nix/var/nix/gcroots/auto (inside the store cache) points at.
root_build_inputs() {
  local since="$1" gcdir="$PWD/.devenv/gc/build-inputs" paths
  rm -rf "$gcdir"
  mkdir -p "$gcdir"
  # `nix path-info --all --json` is an object keyed by path on Nix >= 2.19 and
  # an array of {path} objects before that.
  paths="$(nix path-info --all --json 2>/dev/null | jq -r --argjson since "$since" '
    (if type == "array" then map({key: .path, value: .}) | from_entries else . end)
    | to_entries[] | select(.value.registrationTime >= $since) | select(.key | endswith(".drv") | not) | .key')"
  if [ -z "$paths" ]; then
    echo "no store paths registered since $since; nothing to root"
    return 0
  fi
  # Store paths are installables; --out-link names the first link and numbers
  # the rest, each an indirect gc root. Derivations are excluded: keep-derivations
  # retains the ones whose outputs are rooted, and realising a .drv would build it.
  # shellcheck disable=SC2086
  nix build --out-link "$gcdir/path" $paths
  echo "rooted $(printf '%s\n' "$paths" | wc -l | tr -d ' ') store paths registered during the shell build under $gcdir"
}

# Workflow steps run their commands directly — never through `devenv shell` —
# so nothing the shell hooks export survives this composite action on its own.
# Persisting a hand-picked list here proved to be whack-a-mole: the TTSC
# variables were copied while LD_LIBRARY_PATH was not, and Bun-spawned native
# bindings dlopen-failed on NixOS runners (Bun has no Nix RUNPATH, unlike the
# patched Node, so it resolves libstdc++ only through that variable). Instead,
# capture the exported environment the devenv shell actually produces and
# persist everything it added or changed, minus what belongs to the runner
# step itself or to shell-session bookkeeping.
persist_devenv_environment() {
  [ -n "${GITHUB_ENV:-}" ] || return 0
  local name entry value captured bkey persisted=""
  local i
  local -a path_entries
  # Baseline: this step's own exported variables, before shell influence.
  # Stored as smoo_baseline_<name> pseudo-map entries (printf -v), not a
  # bash-4 associative array — macOS runners still ship bash 3.2. compgen -e
  # only lists names that are valid identifiers, so the composed variable
  # name is always valid too.
  while IFS= read -r name; do
    printf -v "smoo_baseline_$name" '%s' "${!name}"
  done < <(compgen -e)
  # NUL separators keep multi-line values intact, and compgen -e lists
  # exported variables only (no BASH_FUNC_* noise). bash is the one
  # interpreter every devenv shell provides, so this needs no coreutils.
  # The capture writes to a file, NOT stdout: enterShell hooks print their
  # own progress to stdout and would corrupt an inline capture.
  captured="$(mktemp)"
  SMOO_ENV_CAPTURE_OUT="$captured" devenv shell -- bash -c \
    'while IFS= read -r n; do printf "%s=%s\0" "$n" "${!n}"; done < <(compgen -e) > "$SMOO_ENV_CAPTURE_OUT"'
  while IFS= read -r -d '' entry; do
    name="${entry%%=*}"
    value="${entry#*=}"
    case "$name" in
      PATH)
        # The profile alone is not the shell: mbx removes its Cargo shim's
        # directory, which also holds the profile's linker. Keep the individual
        # package bins the shell already selected, not a second tool list.
        path_entries=()
        while [[ "$value" == *:* ]]; do
          path_entries+=("${value%%:*}")
          value="${value#*:}"
        done
        path_entries+=("$value")
        # GITHUB_PATH prepends; reverse to retain the shell's search order.
        for (( i=${#path_entries[@]}-1; i>=0; i-- )); do
          printf '%s\n' "${path_entries[i]}"
        done >> "$GITHUB_PATH"
        continue ;;
      # The runner step owns these.
      PWD | OLDPWD | SHLVL | SHELL | HOME | USER | LOGNAME | HOSTNAME | TERM | TMPDIR | TMP | TEMP | _ | PS1) continue ;;
      GITHUB_* | RUNNER_* | ACTIONS_* | CI) continue ;;
      # The shell Python's package path, not bookkeeping: nixpkgs' sitecustomize (which
      # PYTHONPATH names) reads it to put the withPackages site-packages on sys.path, so a
      # later step's python3 imports the packages the shell provides.
      NIX_PYTHONPATH) ;;
      # Shell-session bookkeeping, meaningful only inside the shell itself.
      DIRENV_* | DEVENV_* | NIX_* | BASH* | XDG_* | IN_NIX_SHELL | SMOO_ENV_CAPTURE_OUT) continue ;;
    esac
    bkey="smoo_baseline_$name"
    if [ "${!bkey+set}" = set ] && [ "${!bkey}" = "$value" ]; then
      continue
    fi
    if [ "${value#*$'\n'}" != "$value" ]; then
      # GITHUB_ENV heredoc form for multi-line values; the delimiter only has
      # to never appear as a full line inside the value.
      printf '%s<<__SMOO_DEVENV_ENV__\n%s\n__SMOO_DEVENV_ENV__\n' "$name" "$value" >> "$GITHUB_ENV"
    else
      printf '%s=%s\n' "$name" "$value" >> "$GITHUB_ENV"
    fi
    persisted="$persisted $name"
  done < "$captured"
  rm -f "$captured"
  echo "devenv environment persisted for later steps:${persisted:- (none)}"
}

build_test_runtime() {
  local since out_file profile_path env_json_path
  since="$(date +%s)"
  out_file="$(mktemp)"
  devenv build outputs.testRuntimeProfile outputs.testRuntimeEnv > "$out_file"
  profile_path="$(nix eval --raw --impure --expr 'let d = builtins.fromJSON (builtins.readFile "'"$out_file"'"); in d.testRuntimeProfile or d."outputs.testRuntimeProfile" or ""')"
  env_json_path="$(nix eval --raw --impure --expr 'let d = builtins.fromJSON (builtins.readFile "'"$out_file"'"); in d.testRuntimeEnv or d."outputs.testRuntimeEnv" or ""')"
  rm -f "$out_file"
  if [ -z "$profile_path" ] || [ ! -d "$profile_path/bin" ]; then
    echo "build-test-runtime: failed to resolve outputs.testRuntimeProfile from devenv build" >&2
    exit 1
  fi
  export PATH="$repo_root/tooling:$repo_root/node_modules/.bin:$profile_path/bin:$PATH"
  if [ -n "${GITHUB_PATH:-}" ]; then
    printf '%s\n%s\n%s\n' "$profile_path/bin" "$repo_root/node_modules/.bin" "$repo_root/tooling" >> "$GITHUB_PATH"
  fi
  if [ -n "$env_json_path" ] && [ -r "$env_json_path" ] && [ -n "${GITHUB_ENV:-}" ]; then
    while IFS= read -r kv; do
      [ -n "$kv" ] || continue
      printf '%s\n' "$kv" >> "$GITHUB_ENV"
    done < <(jq -r 'to_entries[] | "\(.key)=\(.value)"' "$env_json_path")
  fi
  # Install workspace JS/TS dependencies (no cargo fetch, no compilers).
  (cd "$repo_root" && bun "$repo_root/tooling/direnv/setup-environment.ts")
  if [ "${SMOO_ROOT_BUILD_INPUTS:-false}" = true ]; then
    root_build_inputs "$since"
  fi
}

validate_cache_scope() {
  local scope_id="${1:-}"
  if [[ ! "$scope_id" =~ ^[a-zA-Z0-9_./-]+$ ]]; then
    printf '%s\n' 'cache-scope must be a single-line job or matrix identity (letters, digits, _ . / -)' >&2
    exit 2
  fi
}

lane_of() {
  printf '%s' "$1" | tr '[:upper:]' '[:lower:]' | tr -cs 'a-z0-9._-' '-'
}

host_cache_scope() {
  printf '%s\0%s\0%s\0%s\0%s' "$1" "$2" "$3" "$RUNNER_OS" "$RUNNER_ARCH" | git hash-object --stdin
}

json_extract_string() {
  local field="$1" file="${2:-}"
  if command -v jq >/dev/null 2>&1; then
    if [ -n "$file" ]; then
      jq -r --arg k "$field" '(.[$k] | if type == "string" then . else empty end)' "$file" 2>/dev/null || true
    else
      jq -r --arg k "$field" '(.[$k] | if type == "string" then . else empty end)' 2>/dev/null || true
    fi
  elif command -v python3 >/dev/null 2>&1; then
    if [ -n "$file" ]; then
      python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); v=d.get(sys.argv[2],""); print(v if isinstance(v,str) else "", end="")' "$file" "$field" 2>/dev/null || true
    else
      python3 -c 'import json,sys; d=json.load(sys.stdin); v=d.get(sys.argv[1],""); print(v if isinstance(v,str) else "", end="")' "$field" 2>/dev/null || true
    fi
  elif command -v node >/dev/null 2>&1; then
    if [ -n "$file" ]; then
      node -e 'const d=JSON.parse(require("fs").readFileSync(process.argv[1],"utf8")); const v=d?.[process.argv[2]]; process.stdout.write(typeof v==="string"?v:"");' "$file" "$field" 2>/dev/null || true
    else
      node -e 'const d=JSON.parse(require("fs").readFileSync(0,"utf8")); const v=d?.[process.argv[1]]; process.stdout.write(typeof v==="string"?v:"");' "$field" 2>/dev/null || true
    fi
  fi
}

json_extract_number() {
  local field="$1" file="$2"
  if command -v jq >/dev/null 2>&1; then
    jq -r --arg k "$field" '.[$k] // 0' "$file" 2>/dev/null || echo 0
  elif command -v python3 >/dev/null 2>&1; then
    python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(d.get(sys.argv[2],0), end="")' "$file" "$field" 2>/dev/null || echo 0
  elif command -v node >/dev/null 2>&1; then
    node -e 'const d=JSON.parse(require("fs").readFileSync(process.argv[1],"utf8")); process.stdout.write(String(d?.[process.argv[2]]??0));' "$file" "$field" 2>/dev/null || echo 0
  else
    echo 0
  fi
}

runner_kind() {
  if [ "${NIX_REMOTE:-}" = daemon ] && [ -d /var/cache/ci ]; then
    echo "host=true" >> "$GITHUB_OUTPUT"
    echo "host-nix runner (shared store + /var/cache/ci)"
  else
    echo "host=false" >> "$GITHUB_OUTPUT"
    echo "ephemeral runner (install Nix + GH caches)"
  fi
}

# Nx keys its workspace-data DB on /etc/machine-id (<machine-id>-v3.db) and rejects artifacts from another id.
# Ephemeral Linux host clones regenerate /etc/machine-id on boot, so pin a fleet-wide id before touching /var/cache/ci/nx.
pin_machine_id() {
  printf '%s\n' "$FLEET_MACHINE_ID" | sudo tee /etc/machine-id >/dev/null
  echo "machine id : $(cat /etc/machine-id)"
}

# Scope /var/cache/ci/nx per (workflow, PR-number-or-ref, cache-scope, OS, arch) matching CI's concurrency group:
# workspace-data holds live project-graph/file-map DBs and cannot be shared across concurrent workflows or PRs.
# Seeds bounded-exec verdict.json records from the base branch or records-workflow so cold scopes inherit memory peaks.
locate_nx_cache() {
  validate_cache_scope "${CACHE_SCOPE:-}"
  local nx_cache_bind="${NX_CACHE_BIND:-/var/cache/ci/nx}"
  local lane scope nx_cache_root records from_workflow from_ref from copied verdict task
  local ci_cas_root ttsc_go_cache_dir

  scope_root() {
    local l s
    l=$(lane_of "$1")
    s=$(host_cache_scope "$1" "$3" "$2")
    printf '%s' "$nx_cache_bind/$NX_CACHE_REPO/${l:-default}/$s"
  }

  nx_cache_root=$(scope_root "$GITHUB_WORKFLOW" "$CACHE_SCOPE" "$SCOPE_REF")
  records="$nx_cache_root/workspace-data/bounded-exec"
  from_workflow="${RECORDS_WORKFLOW:-$GITHUB_WORKFLOW}"
  from_ref="${BASE_REF:+refs/heads/$BASE_REF}"
  from_ref="${from_ref:-$SCOPE_REF}"
  from=$(scope_root "$from_workflow" "${RECORDS_JOB:-$CACHE_SCOPE}" "$from_ref")
  if [ "$from" != "$nx_cache_root" ]; then
    copied=0
    for verdict in "$from"/workspace-data/bounded-exec/*/verdict.json; do
      [ -e "$verdict" ] || continue
      task=$(basename "$(dirname "$verdict")")
      [ -e "$records/$task/verdict.json" ] && continue
      mkdir -p "$records/$task"
      if cp "$verdict" "$records/$task/verdict.json"; then
        copied=$((copied + 1))
      elif [ -e "$verdict" ]; then
        exit 1
      fi
    done
    if [ "$copied" -gt 0 ]; then
      echo "task records: $copied from the $from_workflow scope of $from_ref"
    fi
  fi
  ci_cas_root="${CI_CAS_BIND:-$(dirname "$nx_cache_bind")/cas}"
  mkdir -p "$nx_cache_root/cache" "$nx_cache_root/workspace-data"
  if ! mkdir -p "$ci_cas_root" 2>/dev/null; then
    ci_cas_root="$nx_cache_bind/cas"
    mkdir -p "$ci_cas_root"
  fi
  ttsc_go_cache_dir="${TTSC_GO_CACHE_BIND:-$ci_cas_root/ttsc-go-build}"
  if ! mkdir -p "$ttsc_go_cache_dir" 2>/dev/null; then
    ttsc_go_cache_dir="$ci_cas_root/ttsc-go-build"
    mkdir -p "$ttsc_go_cache_dir"
  fi
  {
    echo "NX_CACHE_DIRECTORY=$nx_cache_root/cache"
    echo "NX_WORKSPACE_DATA_DIRECTORY=$nx_cache_root/workspace-data"
    echo "CI_CAS_ROOT=$ci_cas_root"
    echo "TTSC_GO_CACHE_DIR=$ttsc_go_cache_dir"
    echo "NX_MAX_CACHE_SIZE=20GB"
  } >> "$GITHUB_ENV"
  echo "nx cache   : $nx_cache_root"
  echo "ci cas     : $ci_cas_root"
  echo "ttsc gocache: $ttsc_go_cache_dir"
}

# Bind-mount the checkout at a stable /work/... path (never a symlink: Nix canonicalizes paths) so devenv's
# eval-cache.db hits across act's random checkout directories and Biome never skips nested .gitignore under ~/.cache/act.
# Lazily detach stacked binds from earlier jobs on Linux before mounting; fall back to GITHUB_WORKSPACE if refused.
locate_devenv_state() {
  validate_cache_scope "${CACHE_SCOPE:-}"
  local lane scope root stable
  lane=$(lane_of "$DEVENV_STATE_LANE")
  scope=$(host_cache_scope "$GITHUB_WORKFLOW" "$SCOPE_REF" "$CACHE_SCOPE")
  root="/var/cache/ci/devenv/$DEVENV_STATE_REPO/${lane:-default}/$DEVENV_STATE_JOB/$scope"
  mkdir -p "$root/.devenv" "$root/.direnv"
  rm -rf tooling/direnv/.devenv tooling/direnv/.direnv
  ln -s "$root/.devenv" tooling/direnv/.devenv
  ln -s "$root/.direnv" tooling/direnv/.direnv
  stable="/work/$DEVENV_STATE_REPO/${lane:-default}/$DEVENV_STATE_JOB/$scope"
  while [ "$RUNNER_OS" = Linux ] && mountpoint -q "$stable"; do
    echo "detaching an earlier job's bind at $stable"
    sudo umount --lazy "$stable" || break
  done
  if mkdir -p "$stable" && sudo mount --bind "$GITHUB_WORKSPACE" "$stable"; then
    echo "DEVENV_WORKDIR=$stable" >> "$GITHUB_ENV"
    echo "CI_DEVENV_WORKSPACE_MOUNT=$stable" >> "$GITHUB_ENV"
    echo "devenv state: $root (workspace bind-mounted at $stable)"
  else
    echo "DEVENV_WORKDIR=$GITHUB_WORKSPACE" >> "$GITHUB_ENV"
    echo "::warning::stable devenv path unavailable (bind mount refused); devenv and every task run from the checkout at $GITHUB_WORKSPACE"
    echo "devenv state: $root (workspace at $GITHUB_WORKSPACE)"
  fi
}

# Bind /var/cache/ci/cargo-target onto $DEVENV_WORKDIR/target (not the raw checkout, because a checkout bind carries
# no submounts) and enable CARGO_UNSTABLE_CHECKSUM_FRESHNESS so fresh checkout mtimes do not force cold Cargo rebuilds.
locate_cargo_target() {
  validate_cache_scope "${CACHE_SCOPE:-}"
  local cargo_target_bind="${CARGO_TARGET_BIND:-/var/cache/ci/cargo-target}"
  local lane scope root target
  lane=$(lane_of "$CARGO_TARGET_LANE")
  scope=$(host_cache_scope "$GITHUB_WORKFLOW" "$SCOPE_REF" "$CACHE_SCOPE")
  root="$cargo_target_bind/$CARGO_TARGET_REPO/${lane:-default}/$scope"
  target="$DEVENV_WORKDIR/target"
  if mkdir -p "$root" "$target" && sudo mount --bind "$root" "$target"; then
    echo "CARGO_UNSTABLE_CHECKSUM_FRESHNESS=true" >> "$GITHUB_ENV"
    echo "CI_CARGO_TARGET_MOUNT=$target" >> "$GITHUB_ENV"
    echo "cargo target: $root (bound at $target)"
  else
    echo "::warning::cargo target bind refused; this job builds $target from cold"
  fi
}

free_disk() {
  local want_kib=$((32 * 1024 * 1024))
  local dir start
  free_kib() { df -k --output=avail / | tail -n 1 | tr -d ' '; }
  df -h /
  for dir in /usr/share/swift /usr/local/share/powershell /usr/local/.ghcup     /usr/share/dotnet "${AGENT_TOOLSDIRECTORY:-}" /usr/local/lib/android; do
    [ "$(free_kib)" -lt "$want_kib" ] || break
    [ -n "$dir" ] && [ -d "$dir" ] || continue
    start=$SECONDS
    if sudo rm -rf "$dir"; then
      echo "removed $dir in $((SECONDS - start)) s"
    else
      echo "::warning::could not remove $dir; going on without its space"
    fi
  done
  df -h /
}

# Key /nix store caches as <os>-<arch>-nix-v7[-test-runtime]-<pins-hash>-<shell-files-hash> (excluding ~/.nix-profile
# so prefix fallbacks never restore stale gcroots that GC the running nix binary, and ending the restore prefix at the
# pins hash so moved nixpkgs/devenv pins never unpack multi-GB dead weight).
nix_store_key() {
  echo "restore-prefix=${RESTORE_PREFIX:-}" >> "$GITHUB_OUTPUT"
  echo "primary=${RESTORE_PREFIX:-}${SHELL_FILES:-}" >> "$GITHUB_OUTPUT"
}

restore_home_cache() {
  mkdir -p "$HOME/.cache"
  if [ -O "$HOME/.cache" ]; then
    echo "$HOME/.cache is already the runner's"
  else
    ls -ld "$HOME/.cache"
    sudo chown "$(id -u):$(id -g)" "$HOME/.cache"
    echo "gave ~/.cache to $(id -un)"
  fi
}

configure_nix_cache() {
  local nix_conf="${XDG_CONFIG_HOME:-$HOME/.config}/nix/nix.conf"
  mkdir -p "$(dirname "$nix_conf")"

  local pinned_substituters="" pinned_keys=""
  if [ -f tooling/direnv/nix-binary-cache.sh ]; then
    # shellcheck source=/dev/null
    . ./tooling/direnv/nix-binary-cache.sh
    pinned_substituters="${SMOO_NIX_EXTRA_SUBSTITUTERS:-}"
    pinned_keys="${SMOO_NIX_EXTRA_TRUSTED_PUBLIC_KEYS:-}"
  fi
  if [ -n "$pinned_substituters" ] && [ -n "$pinned_keys" ]; then
    {
      echo "extra-substituters = ${pinned_substituters}"
      echo "extra-trusted-public-keys = ${pinned_keys}"
    } >> "$nix_conf"
  fi

  local nix_cache_url="${SMOO_NIX_CACHE_URL:-}"
  local remote_server="${NX_SELF_HOSTED_REMOTE_CACHE_SERVER:-}"
  if [ -z "$nix_cache_url" ] && [ -n "$remote_server" ]; then
    case "$remote_server" in
      *"://nx."*) nix_cache_url="$(printf '%s' "$remote_server" | sed 's|://nx\.|://nix.|')" ;;
    esac
  fi
  if [ -z "$nix_cache_url" ] && [ -n "$pinned_substituters" ]; then
    nix_cache_url="${pinned_substituters%% *}"
  fi
  if [ -z "$nix_cache_url" ]; then
    return 0
  fi
  nix_cache_url="${nix_cache_url%/}"

  if [ -z "$pinned_keys" ]; then
    local pub_key
    pub_key="$(curl -fsSL --max-time 10 "${nix_cache_url}/public-key" 2>/dev/null | tr -d '\r\n' || true)"
    if [ -n "$pub_key" ]; then
      {
        echo "extra-substituters = ${nix_cache_url}"
        echo "extra-trusted-public-keys = ${pub_key}"
      } >> "$nix_conf"
    fi
  fi

  if [ -n "${ACTIONS_ID_TOKEN_REQUEST_URL:-}" ] && [ -n "${ACTIONS_ID_TOKEN_REQUEST_TOKEN:-}" ]; then
    local auth_origin sep oidc_json oidc_token exch_body exch_code session_token nix_token
    local token_file netrc_file nix_host hook_src hook_path
    auth_origin="${NX_SELF_HOSTED_REMOTE_CACHE_OIDC_AUDIENCE:-${remote_server:-$nix_cache_url}}"
    auth_origin="${auth_origin%/}"
    sep='?'
    case "$ACTIONS_ID_TOKEN_REQUEST_URL" in *\?*) sep='&' ;; esac
    oidc_json="$(curl -fsSL --max-time 15       -H "Authorization: bearer $ACTIONS_ID_TOKEN_REQUEST_TOKEN"       "${ACTIONS_ID_TOKEN_REQUEST_URL}${sep}audience=${auth_origin}" 2>/dev/null || true)"
    oidc_token=""
    if [ -n "$oidc_json" ]; then
      oidc_token="$(printf '%s' "$oidc_json" | json_extract_string value)"
    fi
    if [ -n "$oidc_token" ]; then
      echo "::add-mask::$oidc_token"
      exch_body="$(mktemp)"
      exch_code="$(curl -sS --max-time 15 -o "$exch_body" -w '%{http_code}'         -X POST -H "Authorization: Bearer $oidc_token"         "${auth_origin}/v1/auth/oidc-exchange" 2>/dev/null || echo "000")"
      session_token=""
      if [ "$exch_code" = "200" ]; then
        session_token="$(json_extract_string token "$exch_body")"
      fi
      rm -f "$exch_body"
      nix_token="${session_token:-$oidc_token}"
      echo "::add-mask::$nix_token"
      token_file="$RUNNER_TEMP/smoo-nix-cache-token"
      netrc_file="$RUNNER_TEMP/smoo-nix-netrc"
      umask 077
      printf '%s\n' "$nix_token" > "$token_file"
      nix_host="${nix_cache_url#*://}"
      nix_host="${nix_host%%/*}"
      printf 'machine %s login oauth2 password %s\n' "$nix_host" "$nix_token" > "$netrc_file"
      echo "netrc-file = ${netrc_file}" >> "$nix_conf"
      hook_src="${GITHUB_WORKSPACE:-$repo_root}/tooling/direnv/nix-post-build-hook.sh"
      if [ -x "$hook_src" ]; then
        # Stage outside $GITHUB_WORKSPACE so historical checkouts (e.g. release
        # repair-pending switching to an older commit before this hook existed)
        # never delete the file out from under nix.conf.
        hook_path="$RUNNER_TEMP/smoo-nix-post-build-hook.sh"
        cp -L "$hook_src" "$hook_path"
        chmod 0755 "$hook_path"
        echo "post-build-hook = ${hook_path}" >> "$nix_conf"
      fi
      {
        echo "SMOO_NIX_CACHE_URL=${nix_cache_url}"
        echo "SMOO_NIX_CACHE_TOKEN_FILE=${token_file}"
      } >> "$GITHUB_ENV"
      echo "configured Nix binary cache ${nix_cache_url} with OIDC netrc + mid-build post-build-hook"
    fi
  fi
}

mint_nx_oidc() {
  if [ -z "${ACTIONS_ID_TOKEN_REQUEST_URL:-}" ] || [ -z "${ACTIONS_ID_TOKEN_REQUEST_TOKEN:-}" ]; then
    echo "::warning::Remote cache ${NX_SELF_HOSTED_REMOTE_CACHE_SERVER:-} has no static token and GitHub Actions OIDC env is unavailable; continuing with local cache only"
    echo "NX_SELF_HOSTED_REMOTE_CACHE_SERVER=" >> "$GITHUB_ENV"
    echo "NX_SELF_HOSTED_REMOTE_CACHE_OIDC_AUDIENCE=" >> "$GITHUB_ENV"
    return 0
  fi
  local audience exchange_server sep oidc_json oidc_token exch_body exch_status session_token session_ttl
  audience="${NX_SELF_HOSTED_REMOTE_CACHE_OIDC_AUDIENCE:-$NX_SELF_HOSTED_REMOTE_CACHE_SERVER}"
  audience="${audience%/}"
  exchange_server="${NX_SELF_HOSTED_REMOTE_CACHE_SERVER%/}"
  sep='?'
  case "$ACTIONS_ID_TOKEN_REQUEST_URL" in *\?*) sep='&' ;; esac
  oidc_json="$(curl -fsSL --max-time 15     -H "Authorization: bearer $ACTIONS_ID_TOKEN_REQUEST_TOKEN"     "${ACTIONS_ID_TOKEN_REQUEST_URL}${sep}audience=${audience}" 2>/dev/null || true)"
  oidc_token=""
  if [ -n "$oidc_json" ]; then
    oidc_token="$(printf '%s' "$oidc_json" | json_extract_string value)"
  fi
  if [ -z "$oidc_token" ]; then
    echo "::warning::Failed to mint GitHub Actions OIDC token for $audience; continuing with local cache only"
    echo "NX_SELF_HOSTED_REMOTE_CACHE_SERVER=" >> "$GITHUB_ENV"
    echo "NX_SELF_HOSTED_REMOTE_CACHE_OIDC_AUDIENCE=" >> "$GITHUB_ENV"
    return 0
  fi
  echo "::add-mask::$oidc_token"
  exch_body="$(mktemp)"
  trap 'rm -f "$exch_body"' RETURN
  exch_status="$(curl -sS --max-time 15 -o "$exch_body" -w '%{http_code}'     -X POST -H "Authorization: Bearer $oidc_token"     "${exchange_server}/v1/auth/oidc-exchange" 2>/dev/null || echo "000")"
  if [ "$exch_status" = "200" ]; then
    session_token="$(json_extract_string token "$exch_body")"
    session_ttl="$(json_extract_number ttlSeconds "$exch_body")"
    if [ -n "$session_token" ]; then
      echo "::add-mask::$session_token"
      echo "NX_SELF_HOSTED_REMOTE_CACHE_ACCESS_TOKEN=$session_token" >> "$GITHUB_ENV"
      echo "exchanged GitHub Actions OIDC token for ${session_ttl}s remote cache session on $audience"
      return 0
    fi
  fi
  if [ "$exch_status" = "404" ] || [ "$exch_status" = "405" ]; then
    echo "NX_SELF_HOSTED_REMOTE_CACHE_ACCESS_TOKEN=$oidc_token" >> "$GITHUB_ENV"
    echo "minted direct GitHub Actions OIDC token for remote cache $audience"
  else
    echo "::warning::Remote cache OIDC session exchange on $audience failed (HTTP $exch_status); continuing with local cache only"
    echo "NX_SELF_HOSTED_REMOTE_CACHE_SERVER=" >> "$GITHUB_ENV"
  fi
}

countersign_nix_closure() {
  if [ ! -f tooling/direnv/nix-binary-cache.sh ]; then
    return 0
  fi
  if [ -z "${ACTIONS_ID_TOKEN_REQUEST_URL:-}" ] || [ -z "${ACTIONS_ID_TOKEN_REQUEST_TOKEN:-}" ]; then
    return 0
  fi
  local profile_link="${DEVENV_WORKDIR:-$PWD}/tooling/direnv/.devenv/profile"
  if [ ! -L "$profile_link" ] && [ ! -e "$profile_link" ]; then
    return 0
  fi
  local profile_path
  profile_path="$(realpath "$profile_link" 2>/dev/null || true)"
  case "$profile_path" in
    /nix/store/*) ;;
    *) return 0 ;;
  esac
  local sep='?' oidc_json oidc_token payload code
  case "$ACTIONS_ID_TOKEN_REQUEST_URL" in *\?*) sep='&' ;; esac
  oidc_json="$(curl -fsSL --max-time 10     -H "Authorization: bearer $ACTIONS_ID_TOKEN_REQUEST_TOKEN"     "${ACTIONS_ID_TOKEN_REQUEST_URL}${sep}audience=nix-public-signer" 2>/dev/null || true)"
  oidc_token=""
  if [ -n "$oidc_json" ]; then
    oidc_token="$(printf '%s' "$oidc_json" | json_extract_string value)"
  fi
  if [ -z "$oidc_token" ]; then
    return 0
  fi
  echo "::add-mask::$oidc_token"
  payload="$(printf '{"paths":["%s"]}' "$profile_path")"
  code="$(curl -sS --max-time 120 -o /dev/null -w '%{http_code}'     -X POST -H "Authorization: Bearer $oidc_token" -H "Content-Type: application/json"     --data "$payload" "http://127.0.0.1:5002/sign" 2>/dev/null || echo "000")"
  if [ "$code" = "200" ]; then
    echo "countersigned public Nix closure: $profile_path"
  fi
}

route_cargo_mbx() {
  local mbx home data shim
  if ! mbx=$(command -v mbx); then
    echo "::error::smoo.mbxRemote is declared but the devenv shell provides no mbx; add mbx to tooling/direnv/devenv.nix"
    exit 1
  fi
  home="$RUNNER_TEMP/mbx-setup"
  data="$home/Library/Application Support"
  mkdir -p "$data"
  HOME="$home" XDG_DATA_HOME="$data" XDG_CONFIG_HOME="$home/config" XDG_CACHE_HOME="$home/cache"     MBX_CACHE_DIR="$home/cache/mbx" "$mbx" setup --yes
  shim="$data/mbx/bin"
  if [ ! -x "$shim/cargo" ]; then
    echo "::error::$mbx setup --yes wrote no Cargo shim at $shim/cargo"
    exit 1
  fi
  echo "$shim" >> "$GITHUB_PATH"
  echo "Cargo runs through mbx ($mbx), remote ${MBX_REMOTE_URL:-}, namespace ${MBX_REMOTE_NAMESPACE:-}"
}

devenv_save_ready() {
  local db="${GITHUB_WORKSPACE:-$repo_root}/tooling/direnv/.devenv/nix-eval-cache.db"
  if [[ -f "$db" ]]; then
    echo "ready=true" >> "$GITHUB_OUTPUT"
  else
    echo "ready=false" >> "$GITHUB_OUTPUT"
    echo "skip devenv save: no nix-eval-cache.db"
  fi
}

release_host_mounts() {
  local status=0 mount_path
  for mount_path in "${CI_CARGO_TARGET_MOUNT:-}" "${CI_DEVENV_WORKSPACE_MOUNT:-}"; do
    if [[ -z "$mount_path" ]]; then
      continue
    fi
    echo "detaching this job's cache mount at $mount_path"
    if ! sudo umount --lazy -- "$mount_path"; then
      status=1
    fi
  done
  return "$status"
}

select_ttsc_lock_entries() {
  mkdir -p .cache/ttsc-plugins
  grep -E '^ +"(@ttsc/[^"]+|ttsc(/[^"]+)?)": |"ttsc": "' bun.lock > .cache/ttsc-plugins/plugin-lock-entries
}

record_ttsc_save_key() {
  {
    echo "SMOO_TTSC_PLUGINS_SAVE_KEY=$PRIMARY_KEY"
    echo "SMOO_TTSC_PLUGINS_RESTORED_AT_MS=$(($(date +%s) * 1000))"
  } >> "$GITHUB_ENV"
  echo "no exact hit: the job end saves the ttsc plugins it used under $PRIMARY_KEY"
}

# Drop restored ttsc plugin entries whose .last-used timestamp predates SMOO_TTSC_PLUGINS_RESTORED_AT_MS (plus their
# sibling .lock* dirs) so prefix-hit caches do not accumulate dead generations, and skip saving when kept == 0.
prune_ttsc_plugins() {
  shopt -s nullglob
  : "${SMOO_TTSC_PLUGINS_RESTORED_AT_MS:?the restore of this action records when the job restored the cache}"
  local kept=0 entry used
  for entry in "${GITHUB_WORKSPACE:-$PWD}"/.cache/ttsc-plugins/plugins/*/; do
    entry="${entry%/}"
    case "$entry" in *.lock | *.lock.*) continue ;; esac
    used=0
    if [ -f "$entry/.last-used" ]; then used="$(<"$entry/.last-used")"; fi
    if [ "$used" -ge "$SMOO_TTSC_PLUGINS_RESTORED_AT_MS" ]; then
      kept=$((kept + 1))
    else
      echo "dropping ${entry##*/} (last used $used, job restored at $SMOO_TTSC_PLUGINS_RESTORED_AT_MS)"
      rm -rf "$entry" "$entry".lock*
    fi
  done
  echo "kept=$kept" >> "$GITHUB_OUTPUT"
  echo "ttsc plugin entries this job used: $kept"
}

clean_node_modules() {
  rm -f node_modules/.smoo-install
  if [ -d node_modules ]; then
    find node_modules -maxdepth 2 -type l ! -exec test -e {} \; -delete 2>/dev/null || true
  fi
}

prepare_cargo_credentials() {
  local -a require_envs=()
  local -a origin_urls=()
  local -a origin_envs=()
  local -a rewrite_mirrors=()
  local -a rewrite_prefixes=()
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --require-env) require_envs+=("$2"); shift 2 ;;
      --origin) origin_urls+=("$2"); origin_envs+=("$3"); shift 3 ;;
      --rewrite) rewrite_mirrors+=("$2"); rewrite_prefixes+=("$3"); shift 3 ;;
      *) echo "prepare-cargo-credentials: unknown option $1" >&2; exit 2 ;;
    esac
  done
  local env_name
  for env_name in "${require_envs[@]+"${require_envs[@]}"}"; do
    if [ -z "${!env_name:-}" ]; then
      echo "Missing ${env_name}; configure the repository secret before fetching Cargo dependencies" >&2
      exit 1
    fi
  done
  if [ "${#origin_urls[@]}" -eq 0 ]; then
    return 0
  fi

  local helper="$RUNNER_TEMP/cargo-git-credential.sh"
  {
    printf '#!/bin/sh\n'
    printf '[ "$1" = get ] || exit 0\n'
    printf '# Host-gated credential answers for private Cargo git dependencies. The\n'
    printf '# token is read from the environment when git calls this helper; it is\n'
    printf '# never stored, echoed, or attached to any other origin.\n'
    printf 'protocol=\n'
    printf 'host=\n'
    printf 'while IFS= read -r line && [ -n "$line" ]; do\n'
    printf '  case "$line" in\n'
    printf '    protocol=*) protocol=${line#protocol=} ;;\n'
    printf '    host=*) host=${line#host=} ;;\n'
    printf '  esac\n'
    printf 'done\n'
    printf 'key="${protocol}|${host}"\n'
    printf 'case "$key" in\n'
    local i spec token_env scheme host_port default_port escaped_host has_port
    for ((i = 0; i < ${#origin_urls[@]}; i++)); do
      spec="${origin_urls[$i]}"
      token_env="${origin_envs[$i]}"
      scheme="${spec%%://*}"
      host_port="${spec#*://}"
      host_port="${host_port%/}"
      local sq="'"
      escaped_host="${host_port//$sq/$sq\\$sq$sq}"
      default_port=""
      if [ "$scheme" = "https" ]; then
        default_port="443"
      elif [ "$scheme" = "http" ]; then
        default_port="80"
      fi
      has_port=false
      case "$host_port" in
        *]:*) has_port=true ;;
        *]) has_port=false ;;
        *:*) has_port=true ;;
      esac
      if [ "$has_port" = false ] && [ -n "$default_port" ]; then
        printf "  '%s|%s'|'%s|%s:%s')\n" "$scheme" "$escaped_host" "$scheme" "$escaped_host" "$default_port"
      else
        printf "  '%s|%s')\n" "$scheme" "$escaped_host"
      fi
      printf "    printf '%s' \"\$%s\" ;;\n" 'username=x-access-token\npassword=%s\n' "$token_env"
    done
    printf '  *) exit 0 ;;\n'
    printf 'esac\n'
  } > "$helper"
  chmod 700 "$helper"

  {
    echo "CARGO_NET_GIT_FETCH_WITH_CLI=true"
    echo "GIT_CONFIG_KEY_0=credential.helper"
    echo "GIT_CONFIG_VALUE_0="
    echo "GIT_CONFIG_KEY_1=credential.helper"
    echo "GIT_CONFIG_VALUE_1=$helper"
    local idx=2
    local https_proxy_value="${HTTPS_PROXY:-${https_proxy:-}}"
    local http_proxy_value="${HTTP_PROXY:-${http_proxy:-${https_proxy_value:-}}}"
    if [ -n "$https_proxy_value" ]; then
      echo "GIT_CONFIG_KEY_${idx}=https.proxy"
      echo "GIT_CONFIG_VALUE_${idx}=${https_proxy_value}"
      idx=$((idx + 1))
    fi
    if [ -n "$http_proxy_value" ]; then
      echo "GIT_CONFIG_KEY_${idx}=http.proxy"
      echo "GIT_CONFIG_VALUE_${idx}=${http_proxy_value}"
      idx=$((idx + 1))
    fi
    local j
    for ((j = 0; j < ${#rewrite_mirrors[@]}; j++)); do
      echo "GIT_CONFIG_KEY_${idx}=url.${rewrite_mirrors[$j]}.insteadOf"
      echo "GIT_CONFIG_VALUE_${idx}=${rewrite_prefixes[$j]}"
      idx=$((idx + 1))
    done
    echo "GIT_CONFIG_COUNT=${idx}"
  } >> "$GITHUB_ENV"
}

checkout_sibling_sources() {
  local -a paths=()
  local -a repos=()
  local -a refs=()
  local -a token_envs=()
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --checkout)
        paths+=("$2")
        repos+=("$3")
        refs+=("$4")
        token_envs+=("$5")
        shift 5
        ;;
      *) echo "checkout-sibling-sources: unknown option $1" >&2; exit 2 ;;
    esac
  done
  local root="${GITHUB_WORKSPACE:-$repo_root}"
  local i rel_path repo ref token_env destination origin key val
  for ((i = 0; i < ${#paths[@]}; i++)); do
    rel_path="${paths[$i]}"
    repo="${repos[$i]}"
    ref="${refs[$i]}"
    token_env="${token_envs[$i]}"
    destination="$root/$rel_path"
    if [ -n "$token_env" ]; then
      origin="${repo#*://}"
      origin="${repo%%://*}://${origin%%/*}"
      key="http.${origin}/.extraheader"
      val="AUTHORIZATION: basic $(printf 'x-access-token:%s' "${!token_env:-}" | base64 | tr -d '\n')"
      GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0="$key" GIT_CONFIG_VALUE_0="$val" \
        git clone --filter=blob:none "$repo" "$destination"
      if [ -n "$ref" ]; then
        GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0="$key" GIT_CONFIG_VALUE_0="$val" \
          git -C "$destination" checkout --detach "$ref"
      fi
    else
      git clone --filter=blob:none "$repo" "$destination"
      if [ -n "$ref" ]; then
        git -C "$destination" checkout --detach "$ref"
      fi
    fi
  done
}

verify_macos_apply() {
  local runner="" manifest="" source_sha="" optional_sha=""
  local -a dirs=()
  local -a optional_dirs=()
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --runner) runner="$2"; shift 2 ;;
      --manifest) manifest="$2"; shift 2 ;;
      --source-sha) source_sha="$2"; shift 2 ;;
      --optional-source-sha) optional_sha="$2"; shift 2 ;;
      --optional-dir) optional_dirs+=("$2"); shift 2 ;;
      --) shift; dirs+=("$@"); break ;;
      *) dirs+=("$1"); shift ;;
    esac
  done
  if [ ! -f "$runner" ] || [ ! -f "$manifest" ]; then
    return 0
  fi
  if [ "${#dirs[@]}" -gt 0 ]; then
    node "$runner" apply --source-sha "$source_sha" "${dirs[@]}"
  fi
  if [ "${#optional_dirs[@]}" -gt 0 ]; then
    local -a existing=()
    local d
    for d in "${optional_dirs[@]}"; do
      if [ -f "$d/manifest.json" ]; then
        existing+=("$d")
      fi
    done
    if [ "${#existing[@]}" -gt 0 ]; then
      node "$runner" apply --source-sha "${optional_sha:-$source_sha}" "${existing[@]}"
    fi
  fi
}

verify_macos_run() {
  local runner="" manifest=""
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --runner) runner="$2"; shift 2 ;;
      --manifest) manifest="$2"; shift 2 ;;
      *) echo "verify-macos-run: unknown option $1" >&2; exit 2 ;;
    esac
  done
  if [ ! -f "$runner" ] || [ ! -f "$manifest" ]; then
    return 0
  fi
  bun "$runner" run --manifest "$manifest"
}

cmd="${1:-}"
shift || true
case "$cmd" in
  install-devenv) install_devenv ;;
  build-shell) build_devenv_shell ;;
  build-test-runtime) build_test_runtime ;;
  runner-kind) runner_kind ;;
  pin-machine-id) pin_machine_id ;;
  locate-nx-cache) locate_nx_cache ;;
  locate-devenv-state) locate_devenv_state ;;
  locate-cargo-target) locate_cargo_target ;;
  free-disk) free_disk ;;
  nix-store-key) nix_store_key ;;
  restore-home-cache) restore_home_cache ;;
  configure-nix-cache) configure_nix_cache ;;
  mint-nx-oidc) mint_nx_oidc ;;
  countersign-nix-closure) countersign_nix_closure ;;
  route-cargo-mbx) route_cargo_mbx ;;
  devenv-save-ready) devenv_save_ready ;;
  release-host-mounts) release_host_mounts ;;
  select-ttsc-lock-entries) select_ttsc_lock_entries ;;
  record-ttsc-save-key) record_ttsc_save_key ;;
  prune-ttsc-plugins) prune_ttsc_plugins ;;
  clean-node-modules) clean_node_modules ;;
  prepare-cargo-credentials) prepare_cargo_credentials "$@" ;;
  checkout-sibling-sources) checkout_sibling_sources "$@" ;;
  verify-macos-apply) verify_macos_apply "$@" ;;
  verify-macos-run) verify_macos_run "$@" ;;
  *)
    echo "Usage: $0 {install-devenv|build-shell|build-test-runtime|runner-kind|pin-machine-id|locate-nx-cache|locate-devenv-state|locate-cargo-target|free-disk|nix-store-key|restore-home-cache|configure-nix-cache|mint-nx-oidc|countersign-nix-closure|route-cargo-mbx|devenv-save-ready|release-host-mounts|select-ttsc-lock-entries|record-ttsc-save-key|prune-ttsc-plugins|clean-node-modules|prepare-cargo-credentials|checkout-sibling-sources|verify-macos-apply|verify-macos-run}" >&2
    exit 1
    ;;
esac
