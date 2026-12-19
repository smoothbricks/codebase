#!/bin/sh
# The repository's declared land gate: main's .cowshed.toml names it as `[land] gate`, and `cowshed land <ws>` runs
# `sh tooling/land-host.sh --gate <ws>` in main's checkout and main's pure environment once it holds the land turn and
# has rebased <ws> onto main (specs/cowshed/02_workspaces.md "A declared land", step 4). The route around the gate is
# cowshed's: the turn, the rebase, the fast-forward (and the re-gate when main moved), retiring the workspace, the push
# and the after-land commands, main's build among them. This script checks the rebased tree and nothing else: it moves
# neither main nor the workspace, and its exit status is the gate's verdict. The steps:
#
# 1. Approve <workspace>'s .envrc for direnv only when it is main's approved one, or the operator approved it by hand
#    (tooling/land-envrc.sh, the rule land-install.sh applies to its build shed as well).
# 2. Stop <workspace>'s Nx daemon inside the workspace sandbox. Its file map can be stale across a rebase (fseventsd
#    drops events), and a gate that hashes a tree other than the rebased one proves nothing about it. The gate job
#    starts no daemon of its own (every job runs with NX_DAEMON_START=never, specs/cowshed/04_sandbox.md), so after the
#    stop it has no stale map.
# 3. Gate the rebased tree in two phases, using the workspace's inherited shell directly with no `direnv exec`
#    re-wrapping so Nx task hashes, the cowshed loopback remote cache (NX_SELF_HOSTED_REMOTE_CACHE_SERVER), and Cargo's
#    build-script environment stay identical to normal `cowshed exec` runs:
#    - Phase A (sandbox): `cowshed exec <ws> --class gate --` runs the diff-scoped wiring check, the single parallelized
#      `nx run-many -t gate-sandbox --parallel=$cores --nx-bail=false` DAG (every project's lint/test/build,
#      cargo-lint-cross, host production CLI/addon, and any on-demand devenv-tool cross-platform runtimes), and the
#      dependency-free shipping guard `cowshed:release-check` on the built dist bytes.
#    - Phase B (host): `cowshed exec <ws> --class gate --host --` runs ONLY `@smoothbricks/codebase:host-e2e`
#      (real-APFS and host-boundary tests that cannot run inside the sandbox).
# 4. Each invocation's succeeded results are published through smoo-nx-publish to the accepted Nx store in one batched
#    sandbox call before the gate states its verdict, red or green (05_gateway.md, "Publication"); a task that failed
#    never is. Hashes are captured before the next invocation overwrites its summary. Sheds stay read-only.
#    The cache never blocks a land: unreadable task hashes or a failed publish are said, and the land goes on.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
cd "$here/.."
# shellcheck source=land-envrc.sh
. "$here/land-envrc.sh"

# The only call is `--gate <workspace>`. land-decide.ts refuses anything else with the usage line, and main itself (a
# tested call); a call without `--gate` reaches it with no arguments, which is usage.
case ${1-} in
--gate) shift ;;
*) set -- ;;
esac
workspace=$(bun "$here/land-decide.ts" workspace "$@")
main=$(cowshed path main)
checkout=$(cowshed path "$workspace")
# The failure reporter's platform directory, named as the native tool packages name dist/bin/<platform>.
case "$(uname -s)-$(uname -m)" in
Darwin-arm64) platform=darwin-arm64 ;;
Darwin-x86_64) platform=darwin-x64 ;;
Linux-aarch64 | Linux-arm64) platform=linux-arm64 ;;
Linux-x86_64) platform=linux-x64 ;;
*) platform="unsupported-$(uname -s)-$(uname -m)" ;;
esac
failure_summary="$here/../packages/4-devtools/failure-summary/dist/bin/$platform/smoo-nx-failures"
head=$(git -C "$checkout" rev-parse HEAD)
# The commit <workspace> was rebased onto, where its own commits begin. Main may have gained a doc commit since: the
# fast-forward then refuses, and cowshed rebases onto it and gates again. The workspace holds no object main gained
# after the rebase, so main's objects are read beside its own (an alternate, never a fetch: this script moves neither).
base=$(GIT_ALTERNATE_OBJECT_DIRECTORIES="$(git -C "$main" rev-parse --absolute-git-dir)/objects" git -C "$checkout" merge-base HEAD "$(git -C "$main" rev-parse HEAD)")
started=$(date +%s)
publisher="$here/../packages/4-devtools/nx-plugin/dist/bin/smoo-nx-publish.js"

say() {
  echo "land-host: $*" >&2
}

# <command...> as a gate job inside <workspace>'s cowshed sandbox, inheriting its shell directly (no `direnv exec`
# re-wrapping) so Nx task hashes, loopback remote cache, and Cargo CC_* env match normal `cowshed exec` runs.
gate_sandbox_job() {
  cowshed exec "$workspace" --class gate -- "$@" </dev/null
}

# <command...> as a host gate job of <workspace>, reserved exclusively for host-boundary tests (`host-e2e`).
gate_host_job() {
  cowshed exec "$workspace" --class gate --host -- "$@" </dev/null
}

# `nx <args>` in <workspace>'s sandboxed shell.
workspace_nx() {
  gate_sandbox_job nx "$@"
}

# Replay only the final 64 KiB under a 10-second bound; a blocked reader never authorizes a land.
replay_gate_output() {
  timeout --kill-after=1s 10s tail -c 65536 "$1" >&2 || {
    say "could not replay the gate output from $1; the land stops; complete output: $1"
    exit 1
  }
}

# Names, for each task the gate failed, the commits of $base..$head that change a file Nx hashes for it or for a task
# it waits for. Reporting only: a step that fails is said, and the verdict stands.
attribute_failures() {
  attr_target=${1:-gate-sandbox}
  failed=$(gate_sandbox_job bun "$here/land-attribution.ts" failed --since "$began") || {
    say "could not read which tasks the gate failed (status $?), so no commit is named"
    return 0
  }
  if [ -z "$failed" ]; then
    say "the gate's run summary names no failed task, so no commit is named"
    return 0
  fi
  inputs=$(mktemp "${TMPDIR:-/tmp}/land-inputs.XXXXXX") || {
    say "could not name the commits that reach the failed tasks (status $?)"
    return 0
  }
  # Task ids hold no whitespace, so each failed one is one argument: the split is intended.
  # shellcheck disable=SC2086
  if gate_sandbox_job node "$checkout/tooling/land-inputs.mts" "$attr_target" $failed >"$inputs" &&
    attribution=$(printf '%s\n' "$failed" | (cd "$checkout" && bun "$here/land-attribution.ts" attribute --base "$base" --head "$head" --inputs "$inputs")); then
    printf '%s\n' "$attribution" | while IFS= read -r line; do say "$line"; done
  else
    say "could not name the commits that reach the failed tasks"
  fi
  rm "$inputs" || say "could not remove $inputs (status $?)"
  return 0
}

# Retain only validated invocation lists in one gate-owned temporary namespace. An invocation that wrote no run summary
# leaves the previous one in place, begun in the same second as `since` when it ran fast; a summary byte-equal to the
# one the previous capture read is that one, never this invocation's, so it is said and nothing is captured.
capture_hashes() {
  [ -n "$hashes_dir" ] || return 0
  capture_file=$hashes_dir/$1
  capture_since=$2
  capture_subject=$3
  summary=$checkout/.nx/cache/run.json
  if [ -f "$hashes_dir/.read-summary" ] && cmp -s "$summary" "$hashes_dir/.read-summary"; then
    say "$capture_subject invocation wrote no run summary of its own; the land goes on without publishing it"
    return 0
  fi
  "$publisher" hashes "$summary" "$capture_since" >"$capture_file" || {
    capture_status=$?
    say "could not read $capture_subject task hashes from $summary (status $capture_status); the land goes on without publishing: the cache never blocks a land"
    if [ -f "$capture_file" ]; then
      rm "$capture_file" || say "could not release failed hash capture $capture_file"
    fi
    return 0
  }
  cp "$summary" "$hashes_dir/.read-summary" || say "could not keep the run summary $capture_subject capture read (status $?)"
}

# Gates exactly the rebased tree. Reporting never changes Nx's status or grants permission to land.
gate_workspace() {
  say "gating $head (rebased onto $base) in the sandbox, with host-e2e on the host"
  workspace_nx daemon --stop >&2 || {
    say "could not stop $workspace's Nx daemon; a stale file map could gate a tree other than $head"
    exit 1
  }
  # Compare the shed's Cargo build-script records against the sandbox gate shell (no direnv re-wrapping).
  gate_sandbox_job bun "$here/land-cargo-env.ts" "$checkout" >&2 ||
    say "comparing $workspace's Cargo build-script environment with the land shell failed (status $?); the land goes on"

  hashes_dir=$(mktemp -d "${TMPDIR:-/tmp}/land-hashes.XXXXXX") || {
    say "could not allocate Nx publication lists (status $?); the land goes on without publishing: the cache never blocks a land"
    hashes_dir=
  }
  if [ -n "$hashes_dir" ]; then
    trap 'if ! rm -r "$hashes_dir"; then say "could not release Nx publication lists in $hashes_dir"; fi' EXIT
  fi

  say "checking that $head wires what it adds since $base"
  wiring_began=$(date +%s)
  wiring_status=0
  gate_sandbox_job nx run @smoothbricks/codebase:wiring "--args=--base $base" --outputStyle=static-failures-only >&2 || wiring_status=$?
  capture_hashes 00-wiring.json "$wiring_began" "the wiring check's"
  if [ "$wiring_status" -ne 0 ]; then
    say "the wiring check exited $wiring_status; the land stops: wire or delete each item it names"
    publish_hashes
    exit "$wiring_status"
  fi

  cores=$(bun -e 'process.stdout.write(String(require("node:os").availableParallelism()))') || {
    cores_status=$?
    say "could not read how many CPUs this job may use (bun exited $cores_status); the land stops"
    exit "$cores_status"
  }

  # Phase A: single parallelized Nx gate inside the workspace sandbox.
  output=$(mktemp "${TMPDIR:-/tmp}/land-gate.XXXXXX")
  gate_status=0
  began=$(date +%s)
  gate_sandbox_job nx run-many -t gate-sandbox --parallel="$cores" --nx-bail=false --outputStyle=static-failures-only >"$output" 2>&1 || gate_status=$?
  capture_hashes 01-gate-sandbox.json "$began" "the sandbox gate's"
  if [ "$gate_status" -ne 0 ]; then
    "$failure_summary" "$output" >&2 || {
      say "failure summary unavailable; complete gate output: $output"
      replay_gate_output "$output"
    }
    attribute_failures gate-sandbox
    say "gate exited $gate_status; the land stops; complete output: $output"
    publish_hashes
    exit "$gate_status"
  fi
  replay_gate_output "$output"
  rm "$output"

  # Shipping guard: dependency-free check on the dist bytes Phase A built.
  shipping_check_began=$(date +%s)
  say "checking the shipping CLI and addon bytes the gate built with cowshed:release-check"
  shipping_status=0
  gate_sandbox_job nx run cowshed:release-check --outputStyle=static-failures-only >&2 || shipping_status=$?
  capture_hashes 02-shipping-check.json "$shipping_check_began" "the shipping guard's"
  if [ "$shipping_status" -ne 0 ]; then
    say "shipping release-check exited $shipping_status after $(($(date +%s) - shipping_check_began))s; the land stops"
    publish_hashes
    exit "$shipping_status"
  fi
  say "shipping verification: release-check $(($(date +%s) - shipping_check_began))s"

  # Phase B: host-only tests (`host-e2e`) run on the host.
  host_output=$(mktemp "${TMPDIR:-/tmp}/land-host-e2e.XXXXXX")
  host_status=0
  began=$(date +%s)
  say "running host-boundary tests (@smoothbricks/codebase:host-e2e) on the host"
  gate_host_job nx run @smoothbricks/codebase:host-e2e --parallel="$cores" --nx-bail=false --outputStyle=static-failures-only >"$host_output" 2>&1 || host_status=$?
  capture_hashes 03-host-e2e.json "$began" "the host-e2e gate's"
  if [ "$host_status" -ne 0 ]; then
    "$failure_summary" "$host_output" >&2 || {
      say "failure summary unavailable; complete gate output: $host_output"
      replay_gate_output "$host_output"
    }
    attribute_failures host-e2e
    say "host-e2e exited $host_status; the land stops; complete output: $host_output"
    publish_hashes
    exit "$host_status"
  fi
  replay_gate_output "$host_output"
  rm "$host_output"

  publish_hashes
}

# Publishes every captured invocation's succeeded results in one batched sandbox call, whatever the gate's verdict:
# a loud, nonblocking cache optimization (05_gateway.md, "Publication").
publish_hashes() {
  [ -n "$hashes_dir" ] || return 0
  set -- "$hashes_dir"/*.json
  [ -f "$1" ] || return 0
  gate_sandbox_job sh -c '
    publisher=$1
    checkout=$2
    shift 2
    rc=0
    for list in "$@"; do
      [ -f "$list" ] || continue
      "$publisher" publish "$checkout" "$list" || rc=$?
    done
    exit "$rc"
  ' _ "$publisher" "$checkout" "$@" >&2 || say "publishing Nx results failed (status $?); the land goes on: the cache never blocks a land"
}

allow_envrc "$main" "$checkout" || {
  say "$envrc_refusal"
  exit 1
}
gate_workspace
say "gate passed for $head in $(($(date +%s) - started))s"
