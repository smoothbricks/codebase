/** Shared artifact target naming conventions; no graph construction or filesystem access. */
export const MACOS_PLATFORM_TARGET_GLOBS = ['*-macos', '*-ios'] as const;
export const LINUX_PLATFORM_TARGET_GLOBS = ['*-linux'] as const;
export const PLATFORM_TARGET_GLOBS = [...MACOS_PLATFORM_TARGET_GLOBS, ...LINUX_PLATFORM_TARGET_GLOBS] as const;

/**
 * The Nx configuration that builds what ships. A cargo build target's default
 * options compile cargo's `dev` profile, which every local build, test and
 * gate shares; this configuration adds `--release`. Only release tooling
 * selects it, so a shipped artifact is the only thing compiled twice.
 */
export const RELEASE_CONFIGURATION = 'production';

/** An execution constraint, not the machine on which the graph happened to be read. */
export function resolveTargetPlatform(
  name: string,
  explicit?: string,
  platforms?: readonly string[],
): string | undefined {
  const family = MACOS_PLATFORM_TARGET_GLOBS.some((glob) => name.endsWith(glob.slice(1)))
    ? 'darwin'
    : LINUX_PLATFORM_TARGET_GLOBS.some((glob) => name.endsWith(glob.slice(1)))
      ? 'linux'
      : undefined;
  if (explicit === 'host')
    throw new Error(`${name}: host is not a target platform; omit it or declare a concrete platform`);
  if (platforms?.includes('host')) throw new Error(`${name}: smoo.platforms must name concrete platforms`);
  if (family === undefined)
    return explicit ?? (platforms !== undefined && platforms.length > 0 ? platforms[0] : undefined);
  const stem = name.slice(0, name.lastIndexOf('-'));
  const arch = stem.endsWith('-arm64') ? 'arm64' : stem.endsWith('-x64') ? 'x64' : undefined;
  const required = `${family}-${arch ?? 'any'}`;
  if (explicit !== undefined && (!explicit.startsWith(`${family}-`) || (arch !== undefined && explicit !== required))) {
    throw new Error(`${name}: platform ${explicit} conflicts with ${required}`);
  }
  if (arch !== undefined || explicit !== undefined) return explicit ?? required;
  const matching = platforms?.filter((platform) => platform.startsWith(`${family}-`));
  return matching?.length === 1 ? matching[0] : required;
}

/** The machine that can execute the binaries inside a nextest archive. */
export function archiveRunnerPlatform(triple: string): string {
  const arch = triple.startsWith('aarch64-') ? 'arm64' : triple.startsWith('x86_64-') ? 'x64' : '';
  if (arch !== '' && triple.endsWith('-apple-darwin')) return `darwin-${arch}`;
  if (arch !== '' && triple.includes('-linux-')) return `linux-${arch}`;
  return triple;
}
