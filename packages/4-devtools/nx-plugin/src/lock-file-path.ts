/**
 * Branded absolute POSIX filesystem path for kernel/process lock files
 * (`PosixBrand<'AbsPath' | 'NoNul' | 'LockFilePath'>`, structurally compatible with `@smoothbricks/aspects` `PosixAbsPath`).
 */
export type LockFilePath = string & {
  readonly __hts_posix_brand: {
    readonly AbsPath: true;
    readonly NoNul: true;
    readonly LockFilePath: true;
  };
};

/**
 * Verifies that `candidate` is a non-empty absolute POSIX path containing no NUL byte.
 *
 * @establish AbsPath, NoNul, LockFilePath
 */
function isLockFilePath(candidate: string): candidate is LockFilePath {
  return candidate.length > 0 && candidate.charCodeAt(0) === 47 && !candidate.includes('\0');
}

/** Validates and returns `candidate` branded as {@link LockFilePath}. */
export function assertLockFilePath(candidate: string): LockFilePath {
  if (!isLockFilePath(candidate)) {
    throw new Error(`Lock file path must be a non-empty absolute POSIX path, got ${JSON.stringify(candidate)}`);
  }
  return candidate;
}
