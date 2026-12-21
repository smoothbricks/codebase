#!/bin/sh
# Managed by `smoo monorepo`. Nix `post-build-hook` streaming newly built store
# paths to the configured remote Nix cache (OIDC-authenticated PUT with server-side
# Ed25519 signing) immediately as each derivation finishes, so timed-out or
# interrupted builds never lose already-built derivations.
#
# Strictly fail-open: every error (missing tools, no auth, expired JWT, offline
# network, HTTP errors, timeouts, read-only dirs) is swallowed so nix / devenv
# never fails or warns because of cache upload issues.

(
  # Ensure basic utilities (dirname, stat, tr, etc.) are reachable even under a
  # minimal root nix-daemon PATH before discovering owner-specific tool dirs.
  PATH="${PATH:+$PATH:}/usr/bin:/bin"
  export PATH

  # Nix passes space-separated store paths in OUT_PATHS.
  if [ -z "${OUT_PATHS:-}" ]; then
    exit 0
  fi

  hook_dir="$(cd "$(dirname "$0")" 2>/dev/null && pwd || true)"

  cache_url="${SMOO_NIX_CACHE_URL:-}"
  if [ -z "$cache_url" ] && [ -n "$hook_dir" ] && [ -f "$hook_dir/nix-binary-cache.sh" ]; then
    # shellcheck source=/dev/null
    . "$hook_dir/nix-binary-cache.sh"
    if [ -n "${SMOO_NIX_EXTRA_SUBSTITUTERS:-}" ]; then
      cache_url="${SMOO_NIX_EXTRA_SUBSTITUTERS%% *}"
    fi
  fi
  cache_url="${cache_url%/}"
  if [ -z "$cache_url" ]; then
    exit 0
  fi

  # Resolve checkout owner from $hook_dir so root nix-daemon can locate the
  # user's tool PATH and smoothpeer host OIDC broker Unix socket without env sprawl.
  owner_user=""
  if [ -n "$hook_dir" ]; then
    owner_user="$(stat -c '%U' "$hook_dir" 2>/dev/null || stat -f '%Su' "$hook_dir" 2>/dev/null || true)"
  fi
  owner_home=""
  if [ -n "$owner_user" ]; then
    if [ -d "/Users/${owner_user}" ]; then
      owner_home="/Users/${owner_user}"
    elif [ -d "/home/${owner_user}" ]; then
      owner_home="/home/${owner_user}"
    elif command -v getent >/dev/null 2>&1; then
      owner_home="$(getent passwd "$owner_user" 2>/dev/null | cut -d: -f6 || true)"
    fi
  fi
  if [ -z "$owner_home" ]; then
    owner_home="${HOME:-}"
  fi

  PATH="${hook_dir}/.devenv/profile/bin:/etc/profiles/per-user/${owner_user}/bin:${owner_home}/.nix-profile/bin:/run/current-system/sw/bin:/nix/var/nix/profiles/default/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:${PATH:-}"
  export PATH

  if ! command -v nix >/dev/null 2>&1 || ! command -v curl >/dev/null 2>&1 || ! command -v jq >/dev/null 2>&1; then
    exit 0
  fi

  comp=""
  comp_ext=""
  case "${SMOO_NIX_CACHE_COMPRESSION:-}" in
    bzip2)
      command -v bzip2 >/dev/null 2>&1 || exit 0
      comp="bzip2"
      comp_ext="nar.bz2"
      ;;
    zstd)
      command -v zstd >/dev/null 2>&1 || exit 0
      comp="zstd"
      comp_ext="nar.zst"
      ;;
    "")
      if command -v zstd >/dev/null 2>&1; then
        comp="zstd"
        comp_ext="nar.zst"
      elif command -v bzip2 >/dev/null 2>&1; then
        comp="bzip2"
        comp_ext="nar.bz2"
      else
        exit 0
      fi
      ;;
    *)
      exit 0
      ;;
  esac

  # Resolve auth token: CI token file first, else smoothpeer host OIDC broker socket.
  token=""
  token_file="${SMOO_NIX_CACHE_TOKEN_FILE:-}"
  if [ -n "$token_file" ] && [ -r "$token_file" ]; then
    token="$(tr -d '\r\n' < "$token_file" 2>/dev/null || true)"
  fi
  if [ -z "$token" ]; then
    try_broker_sock() {
      if [ -n "$token" ] || [ ! -S "$1" ]; then
        return 0
      fi
      broker_resp="$(curl -fsSL --max-time 3 --unix-socket "$1" http://localhost/v1/auth-scope 2>/dev/null || true)"
      if [ -n "$broker_resp" ]; then
        token="$(printf '%s' "$broker_resp" | jq -r 'if .ok == true and (.token | type == "string") then .token else "" end' 2>/dev/null || true)"
      fi
    }
    try_broker_sock /run/smoothpeer/broker.sock
    if [ -n "${XDG_STATE_HOME:-}" ]; then
      xdg_broker="${XDG_STATE_HOME}/smoothpeer/broker.sock"
      try_broker_sock "$xdg_broker"
      if [ -n "$owner_home" ] && [ "${owner_home}/.local/state/smoothpeer/broker.sock" != "$xdg_broker" ]; then
        try_broker_sock "${owner_home}/.local/state/smoothpeer/broker.sock"
      fi
    else
      if [ -n "$owner_home" ]; then
        try_broker_sock "${owner_home}/.local/state/smoothpeer/broker.sock"
      fi
      if [ -n "${HOME:-}" ] && [ "${HOME}/.local/state/smoothpeer/broker.sock" != "${owner_home}/.local/state/smoothpeer/broker.sock" ]; then
        try_broker_sock "${HOME}/.local/state/smoothpeer/broker.sock"
      fi
    fi
    if [ -z "$token" ] && [ -r /run/smoothpeer/cas-token ]; then
      token="$(tr -d '\r\n' < /run/smoothpeer/cas-token 2>/dev/null || true)"
    fi
  fi
  if [ -z "$token" ]; then
    exit 0
  fi

  upload_one() (
    store_path="$1"
    [ -e "$store_path" ] || exit 0
    base="${store_path#/nix/store/}"
    hash="${base%%-*}"
    if [ "${#hash}" -ne 32 ]; then
      exit 0
    fi

    # Skip if already present in the remote cache, or if unreachable / unauthorized.
    head_code="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 10 \
      -I -H "Authorization: Bearer ${token}" \
      "${cache_url}/${hash}.narinfo" 2>/dev/null || echo "000")"
    case "$head_code" in
      200|000|401|403) exit 0 ;;
    esac

    if ! info_json="$(nix path-info --json "$store_path" 2>/dev/null)"; then
      exit 0
    fi

    if ! parsed="$(printf '%s' "$info_json" | jq -r --arg p "$store_path" '
      (if type == "array" then .[0] else .[$p] // (to_entries[0].value) end)
      | [
          (.narHash // ""),
          ((.narSize // 0) | tostring),
          (.deriver // ""),
          ((.references // []) | map(sub("^/nix/store/"; "")) | join(" "))
        ] | .[]
    ' 2>/dev/null)"; then
      exit 0
    fi

    nar_hash=""
    nar_size=""
    deriver=""
    refs_raw=""
    {
      IFS= read -r nar_hash || true
      IFS= read -r nar_size || true
      IFS= read -r deriver || true
      IFS= read -r refs_raw || true
    } <<EOF
$parsed
EOF
    if [ -z "$nar_hash" ] || [ -z "$nar_size" ] || [ "$nar_size" = "0" ]; then
      exit 0
    fi

    # Convert SRI narHash (sha256-...) to Nix base32 format (sha256:<nix32>) if needed.
    case "$nar_hash" in
      sha256:*) ;;
      sha256-*)
        nar_hash_conv="$(nix hash convert --hash-algo sha256 --to nix32 "$nar_hash" 2>/dev/null || true)"
        case "$nar_hash_conv" in
          sha256:*) nar_hash="$nar_hash_conv" ;;
          "") exit 0 ;;
          *) nar_hash="sha256:${nar_hash_conv}" ;;
        esac
        ;;
      *)
        nar_hash="sha256:${nar_hash}"
        ;;
    esac

    tmp_raw="$(mktemp "${TMPDIR:-/tmp}/smoo-raw-XXXXXX" 2>/dev/null || true)"
    tmp_nar="$(mktemp "${TMPDIR:-/tmp}/smoo-nar-XXXXXX" 2>/dev/null || true)"
    tmp_narinfo="$(mktemp "${TMPDIR:-/tmp}/smoo-narinfo-XXXXXX" 2>/dev/null || true)"
    if [ -z "$tmp_raw" ] || [ -z "$tmp_nar" ] || [ -z "$tmp_narinfo" ]; then
      rm -f "$tmp_raw" "$tmp_nar" "$tmp_narinfo"
      exit 0
    fi
    trap 'rm -f "$tmp_raw" "$tmp_nar" "$tmp_narinfo"' EXIT

    if ! nix store dump-path "$store_path" >"$tmp_raw" 2>/dev/null; then
      exit 0
    fi
    if [ "$comp" = "zstd" ]; then
      if ! zstd -T0 -3 -q -c <"$tmp_raw" >"$tmp_nar" 2>/dev/null; then
        exit 0
      fi
    else
      if ! bzip2 -c <"$tmp_raw" >"$tmp_nar" 2>/dev/null; then
        exit 0
      fi
    fi

    file_size="$(wc -c < "$tmp_nar" 2>/dev/null | tr -d ' ' || true)"
    file_hash_raw="$(nix hash file --type sha256 --base32 "$tmp_nar" 2>/dev/null || true)"
    file_hash="${file_hash_raw#sha256:}"
    if [ -z "$file_hash" ] || [ -z "$file_size" ] || [ "$file_size" = "0" ]; then
      exit 0
    fi

    nar_rel="nar/${file_hash}.${comp_ext}"
    nar_code="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 300 \
      -X PUT \
      -H "Authorization: Bearer ${token}" \
      -H "Content-Type: application/x-nix-nar" \
      -H "Content-Length: ${file_size}" \
      --data-binary "@${tmp_nar}" \
      "${cache_url}/${nar_rel}" 2>/dev/null || echo "000")"
    if [ "$nar_code" != "200" ]; then
      exit 0
    fi

    {
      printf 'StorePath: %s\n' "$store_path"
      printf 'URL: %s?hash=%s\n' "$nar_rel" "$hash"
      printf 'Compression: %s\n' "$comp"
      printf 'FileHash: sha256:%s\n' "$file_hash"
      printf 'FileSize: %s\n' "$file_size"
      printf 'NarHash: %s\n' "$nar_hash"
      printf 'NarSize: %s\n' "$nar_size"
      printf 'References: %s\n' "$refs_raw"
      if [ -n "$deriver" ]; then
        printf 'Deriver: %s\n' "${deriver#/nix/store/}"
      fi
    } >"$tmp_narinfo"

    curl -sS -o /dev/null --max-time 30 \
      -X PUT \
      -H "Authorization: Bearer ${token}" \
      -H "Content-Type: text/x-nix-narinfo" \
      --data-binary "@${tmp_narinfo}" \
      "${cache_url}/${hash}.narinfo" 2>/dev/null || true
  )

  for out_path in $OUT_PATHS; do
    upload_one "$out_path" || true
  done
) >/dev/null 2>&1 || true
exit 0
