import type { ManagedFile } from './managed-files/tree.js';

export interface NativeBinTrampolineOptions {
  /** Executable filename under `<binDir>/<platform>/<binaryName>`. */
  readonly binaryName: string;
  /** Optional npm package name shown in install hint messages (e.g. `@smoothbricks/cli`). */
  readonly packageName?: string;
  /** Packaged binaries directory relative to package root (default `dist/bin`). */
  readonly binDir?: string;
  /** Optional development binaries directory relative to package root (e.g. `.cache/bin`). */
  readonly devBinDir?: string;
  /** Optional checkout marker file relative to package root that selects `devBinDir`. */
  readonly devMarkerPath?: string;
  /** Optional build command hint shown when a checkout has not built `devBinDir`. */
  readonly devBuildHint?: string;
  /** Optional single-line header description comment. */
  readonly headerComment?: string;
}

export interface ManagedNativeBinTrampolineSpec extends NativeBinTrampolineOptions {
  /** Workspace-relative target path (e.g. `packages/4-devtools/cli/bin/smoo`). */
  readonly target: string;
}

function shSingleQuote(value: string): string {
  return `'${value.replaceAll("'", "'\"'\"'")}'`;
}

/**
 * Render a zero-Node/Bun-overhead POSIX `sh` (~1 ms) `bin/<name>` trampoline for any native-CLI
 * npm package (`scriptc-native` or Rust CLI).
 *
 * Probes the host's highest compatible packaged ISA tier in descending order:
 * - Darwin arm64: `sysctl -n hw.optional.arm.FEAT_CSSC` & `machdep.cpu.brand_string` ->
 *   `darwin-arm64-m5` -> `darwin-arm64-m4` -> `darwin-arm64-m2` -> `darwin-arm64`.
 * - Linux x86_64: `/proc/cpuinfo` (`avx512f` -> `linux-x64-v4`, `avx2` -> `linux-x64-v3`,
 *   fallback `linux-x64`).
 * - Preserves `chmod +x` recovery on published binaries and signal/exit-code transparency via `exec`.
 */
export function renderNativeBinTrampoline(options: NativeBinTrampolineOptions): string {
  const binaryName = options.binaryName.trim();
  if (binaryName.length === 0 || binaryName.includes('/') || binaryName.includes('\n')) {
    throw new Error(`Invalid binaryName for native trampoline: ${JSON.stringify(options.binaryName)}`);
  }
  const binDir = options.binDir ?? 'dist/bin';
  const packageLabel = options.packageName ?? binaryName;
  const header = options.headerComment ?? `Run the native ${binaryName} CLI built for this host.`;
  const hasDevBranch = options.devBinDir !== undefined && options.devMarkerPath !== undefined;

  const devBlock = hasDevBranch
    ? `
if [ -f "$package/${options.devMarkerPath}" ]; then
  for candidate in $candidates; do
    development=$package/${options.devBinDir}/$candidate/${binaryName}
    if consider "$development"; then
      exec "$development" "$@"
    fi
  done
  echo ${shSingleQuote(`${binaryName}: no development CLI build found; looked in `)}"$searched" >&2
${
  options.devBuildHint !== undefined
    ? `  echo ${shSingleQuote(`next: build it with \`${options.devBuildHint}\``)} >&2\n`
    : ''
}  exit 5
fi
`
    : '';

  return `#!/bin/sh
# ${header}
# Managed POSIX sh ISA-probing trampoline (zero Node/Bun startup overhead; execs target binary directly).
set -eu

launcher=$0
while [ -h "$launcher" ]; do
  target=$(readlink "$launcher")
  case $target in
  /*) launcher=$target ;;
  *) launcher=\${launcher%/*}/$target ;;
  esac
done
package=\${launcher%/*}/..

case $(uname -sm) in
"Darwin arm64")
  cssc=$(sysctl -n hw.optional.arm.FEAT_CSSC 2>/dev/null || :)
  brand=$(sysctl -n machdep.cpu.brand_string 2>/dev/null || :)
  case "$brand" in
  *"Apple M5"*) candidates="darwin-arm64-m5 darwin-arm64-m4 darwin-arm64-m2 darwin-arm64" ;;
  *"Apple M4"*) candidates="darwin-arm64-m4 darwin-arm64-m2 darwin-arm64" ;;
  *"Apple M3"* | *"Apple M2"*) candidates="darwin-arm64-m2 darwin-arm64" ;;
  *"Apple M1"*) candidates="darwin-arm64" ;;
  *)
    if [ "$cssc" = "1" ]; then
      candidates="darwin-arm64-m5 darwin-arm64-m4 darwin-arm64-m2 darwin-arm64"
    else
      candidates="darwin-arm64"
    fi
    ;;
  esac
  ;;
"Darwin x86_64")
  candidates="darwin-x64"
  ;;
"Linux aarch64" | "Linux arm64")
  candidates="linux-arm64"
  ;;
"Linux x86_64")
  cpuinfo=\${SMOO_CPUINFO_PATH:-/proc/cpuinfo}
  if [ -r "$cpuinfo" ] && grep -qE '^flags[[:space:]]*:.*[[:space:]]avx512f([[:space:]]|$)' "$cpuinfo" 2>/dev/null; then
    candidates="linux-x64-v4 linux-x64-v3 linux-x64"
  elif [ -r "$cpuinfo" ] && grep -qE '^flags[[:space:]]*:.*[[:space:]]avx2([[:space:]]|$)' "$cpuinfo" 2>/dev/null; then
    candidates="linux-x64-v3 linux-x64"
  else
    candidates="linux-x64"
  fi
  ;;
*)
  candidates=
  ;;
esac

if [ -z "$candidates" ]; then
  echo "${binaryName}: ships no CLI binary for $(uname -sm)" >&2
  exit 5
fi

searched=
consider() {
  searched=\${searched:+$searched, }$1
  [ -f "$1" ]
}
${devBlock}
for candidate in $candidates; do
  packaged=$package/${binDir}/$candidate/${binaryName}
  if consider "$packaged"; then
    [ -x "$packaged" ] || chmod +x "$packaged" 2>/dev/null || :
    exec "$packaged" "$@"
  fi
done
echo "${binaryName}: no ${binaryName} CLI binary found; looked in $searched" >&2
echo "next: install a published ${packageLabel}" >&2
exit 5
`;
}

/** Render managed executable POSIX `sh` trampoline files for native-CLI npm packages. */
export function renderManagedNativeBinTrampolines(specs: readonly ManagedNativeBinTrampolineSpec[]): ManagedFile[] {
  return specs.map((spec) => ({
    target: spec.target,
    content: renderNativeBinTrampoline(spec),
    executable: true,
  }));
}
