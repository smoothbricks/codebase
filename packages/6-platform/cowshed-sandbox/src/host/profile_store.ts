// Atomic mode-0o400 SBPL / Linux profile store backed by pure SHA-256.
// Mirrors `cowshed-core/src/exec/profile_file.rs` (`<sha256>.sb`).

import { chmodSync, mkdirSync, renameSync, statSync, unlinkSync, utimesSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import type { Acyclic } from '@smoothbricks/aspects';
import { err, hexLower, ok, type Result, utf8Encode } from '../core/result.js';
import { sha256 } from '../core/sha256.js';

export interface ProfileStoreError extends Acyclic {
  readonly code: 'ProfileWriteFailed';
  readonly path: string;
  readonly message: string;
}

export interface StoredProfileFile extends Acyclic {
  readonly path: string;
  readonly digestHex: string;
}

let stagedCounter = 0;

/**
 * Atomically write `sbplText` into `<profileDir>/<sha256_hex>.sb` with mode `0o400`
 * (sibling temp file -> chmod 0o400 -> atomic rename). If the content-addressed file already exists,
 * bumps its mtime and reuses it without rewriting.
 */
export function writeProfileFileAtomic(
  profileDir: string,
  sbplText: string,
): Result<StoredProfileFile, ProfileStoreError> {
  const digestBytes = sha256(utf8Encode(sbplText));
  const digestHex = hexLower(digestBytes, 32);
  const targetPath = join(profileDir, `${digestHex}.sb`);

  try {
    mkdirSync(profileDir, { recursive: true, mode: 0o700 });
  } catch (error) {
    return err({
      code: 'ProfileWriteFailed',
      path: profileDir,
      message: error instanceof Error ? error.message : 'profile write failed',
    });
  }

  try {
    const existing = statSync(targetPath, { throwIfNoEntry: false });
    if (existing !== undefined && existing.isFile()) {
      const nowSec = Date.now() / 1000;
      try {
        utimesSync(targetPath, nowSec, nowSec);
      } catch {
        // Bumping mtime on a read-only file is best-effort on restricted filesystems.
      }
      return ok({ path: targetPath, digestHex });
    }
  } catch {
    // Proceed to staged write.
  }

  stagedCounter += 1;
  const stagedPath = `${targetPath}.${String(process.pid)}.${String(stagedCounter)}.staged`;
  try {
    writeFileSync(stagedPath, sbplText, { encoding: 'utf8', flag: 'wx', mode: 0o400 });
    chmodSync(stagedPath, 0o400);
    renameSync(stagedPath, targetPath);
    return ok({ path: targetPath, digestHex });
  } catch (error) {
    try {
      unlinkSync(stagedPath);
    } catch {
      // Ignore cleanup failure of absent staging file.
    }
    const raced = statSync(targetPath, { throwIfNoEntry: false });
    if (raced !== undefined && raced.isFile()) {
      return ok({ path: targetPath, digestHex });
    }
    return err({
      code: 'ProfileWriteFailed',
      path: targetPath,
      message: error instanceof Error ? error.message : 'profile write failed',
    });
  }
}
