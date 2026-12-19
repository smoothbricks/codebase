export type DevenvToolMode = 'raw' | 'scriptc-runtime';

export interface DevenvToolOptions {
  /** Flake input name declared in `devenv.lock` (e.g. `scriptc`). */
  readonly input: string;
  /** Package attribute under `packages.<system>.<attribute>` (e.g. `runtime-darwin-arm64`). */
  readonly attribute: string;
  /** Output receipt JSON path relative to the workspace root. */
  readonly outputFile: string;
  /** Optional lockfile path relative to the workspace root (defaults to `tooling/direnv/devenv.lock` then `devenv.lock`). */
  readonly devenvLock?: string;
  /**
   * Realization mode:
   * - `raw`: realize `<flakeRef>#packages.<system>.<attribute>` and write its store path receipt.
   * - `scriptc-runtime`: also synthesize a merged `scriptc.json` toolchain overlay for `scriptcTarget`, skipping
   *   `nix build` when the ambient `scriptc` toolchain already carries that runtime pack.
   */
  readonly mode?: DevenvToolMode;
  /** Runtime pack target key in `scriptc.json` (e.g. `darwin-arm64`, `linux-arm64-musl`) when `mode` is `scriptc-runtime`. */
  readonly scriptcTarget?: string;
}
