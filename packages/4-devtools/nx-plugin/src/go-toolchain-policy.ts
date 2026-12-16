import type { ReachedInput } from './cargo-toolchain-policy.js';
import { runtimeInput } from './runtime-input.js';

/**
 * The declared devenv lockfiles that pin the Go toolchain across workspace checkouts.
 * Both root and `tooling/direnv/` locations are listed; an unmatched path hashes nothing.
 */
export const GO_TOOLCHAIN_PIN_INPUTS: readonly string[] = [
  '{workspaceRoot}/devenv.lock',
  '{workspaceRoot}/tooling/direnv/devenv.lock',
];

/**
 * Pure-value Go compiler and target flags that govern Go builds and `ttsc` native host keys,
 * deliberately omitting machine-local paths (`GOROOT`, `GOTOOLDIR`, `CC`, `PKG_CONFIG`).
 */
export const GO_TOOLCHAIN_RUNTIME_COMMAND =
  "sh -c 'go version && go env GOOS GOARCH GOAMD64 GOARM64 CGO_ENABLED GOFLAGS GOEXPERIMENT'";

/** The runtime input recording the active Go version and target flags. */
export function goToolchainRuntimeInput(): { runtime: string } {
  return runtimeInput(GO_TOOLCHAIN_RUNTIME_COMMAND);
}

/** Complete toolchain inputs attached to every inferred Go and `ttsc-plugin-hosts` task. */
export function goToolchainInputs(): (string | { runtime: string })[] {
  return [...GO_TOOLCHAIN_PIN_INPUTS, goToolchainRuntimeInput()];
}

/** Project-level named input carrying {@link goToolchainInputs} for explicit `inputs` lists. */
export const GO_TOOLCHAIN_NAMED_INPUT = 'goToolchain';

function isDevenvLock(input: string): boolean {
  return !input.startsWith('!') && input.endsWith('/devenv.lock');
}

/**
 * Whether a resolved task input list carries the Go toolchain identity:
 * either an unresolved `goToolchain` token, or both an unexcluded `devenv.lock`
 * and the exact Go version + target-env runtime input.
 */
export function carriesGoToolchain(reached: readonly ReachedInput[]): boolean {
  if (reached.includes(GO_TOOLCHAIN_NAMED_INPUT)) return true;
  const excluded = new Set(
    reached.flatMap((input) => (typeof input === 'string' && input.startsWith('!') ? [input.slice(1)] : [])),
  );
  const hasLock = reached.some((input) => typeof input === 'string' && isDevenvLock(input) && !excluded.has(input));
  const expectedRuntime = goToolchainRuntimeInput().runtime;
  return hasLock && reached.some((input) => typeof input === 'object' && input.runtime === expectedRuntime);
}
