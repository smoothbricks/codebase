import type { Acyclic } from '@smoothbricks/aspects';
import typia from 'typia';
import type { Result } from '../errors.js';

export type { Result };

export type RetentionError =
  | { readonly kind: 'cargo-metadata'; readonly cwd: string; readonly detail: string }
  | { readonly kind: 'target-not-cargo'; readonly targetDir: string; readonly detail: string }
  | { readonly kind: 'io'; readonly operation: string; readonly path: string; readonly detail: string };

export type ReclaimReason = 'superseded-generation' | 'superseded-incremental';
export type KeepReason =
  | 'newest-of-identity'
  | 'recently-used'
  | 'dependency-of-kept'
  | 'dangling-dependency'
  | 'no-fingerprint'
  | 'not-a-unit'
  | 'incomplete-fingerprint'
  | 'unproven-trash-entry'
  | 'foreign-root'
  | 'legacy-layout'
  | 'incremental-of-kept'
  | 'incremental-recent'
  | 'incremental-unproven';

/** A reclaimed (or, planned, reclaimable) generation: `bytes` free with it, `linkedBytes` stay linked elsewhere. */
export interface Reclaimable extends Acyclic {
  readonly path: string;
  readonly bytes: number;
  readonly linkedBytes: number;
  readonly reason: ReclaimReason;
}

export interface Retained extends Acyclic {
  readonly path: string;
  readonly reason: KeepReason;
  readonly detail?: string;
}

/**
 * Whether Cargo recorded the use of a root's units. `-Zmtime-on-use` stamps a unit's hash file on every use, so a
 * hash file newer than its compile by more than {@link RECENT_USE_MS} proves it; without any, a unit's last use is
 * its last compile, and "recently used" only means "recently compiled".
 */
export type Recency =
  | { readonly kind: 'use-stamped' }
  | { readonly kind: 'recency-unknown'; readonly reason: 'mtime-on-use off' }
  | { readonly kind: 'no-units' };

/** What one root's pass did: planned or reclaimed generations, a skip behind a held lock, or a refusal. */
export type PassOutcome =
  | {
      readonly kind: 'planned' | 'reclaimed';
      readonly reclaim: readonly Reclaimable[];
      readonly reclaimedBytes: number;
      readonly linkedBytes: number;
      readonly retained: readonly Retained[];
      readonly recency: Recency;
    }
  | { readonly kind: 'busy'; readonly lock: string }
  | { readonly kind: 'refused'; readonly profile: string; readonly reason: string };

export type RetentionOutcome =
  | PassOutcome
  | { readonly kind: 'not-due'; readonly nextDueAt: number }
  /** An applied pass that failed past its gate: the receipt says so, as the detached pass has nobody else to tell. */
  | { readonly kind: 'failed'; readonly reason: string };

/** A Cargo target root nested inside the target directory, passed under its own profiles' Cargo locks. */
export interface NestedRoot extends Acyclic {
  readonly root: string;
  readonly outcome: PassOutcome;
}

export interface RetentionReport {
  readonly workspaceRoot: string;
  readonly targetDir: string;
  readonly nestedRoots: readonly NestedRoot[];
  readonly outcome: RetentionOutcome;
  /** Scheduling evidence only, never a cached selection or proof about later outputs. */
  readonly completed?: { readonly at: number; readonly configuration: string };
}

export interface RetentionOptions extends Acyclic {
  readonly apply: boolean;
  /** Only the automatic hook opts into the successful receipt's maintenance interval. */
  readonly automatic?: boolean;
  /**
   * The clock {@link RECENT_USE_MS} counts back from, in milliseconds since the epoch. The shell reads the ambient clock
   * once and passes it in; the core never does, so a pass is a function of its inputs.
   */
  readonly now: number;
}

/**
 * Starts the process an automatic pass runs in, for the Cargo workspace at `workspaceRoot`, and answers its pid once it
 * runs, or why it could not start. `launch-node.ts` starts this package's Node CLI.
 */
export type PassLauncher = (workspaceRoot: string) => Promise<Result<number, string>>;

/** What starting an automatic pass did: the gate's own report (not due, busy, refused), or the pass it started. */
export type RetentionStart =
  | { readonly kind: 'answered'; readonly report: RetentionReport }
  | { readonly kind: 'started'; readonly workspaceRoot: string; readonly targetDir: string; readonly pid: number };

/** A filesystem census counts names, not copies of an inode's allocation. */
export interface CountedInode extends Acyclic {
  seen: number;
  readonly nlink: number;
  readonly blocks: number;
}

export interface Bytes extends Acyclic {
  bytes: number;
  linkedBytes: number;
}

export interface CargoMetadata {
  readonly target_directory: string;
  readonly workspace_root: string;
  readonly packages: readonly { readonly name: string }[];
}

export interface Moved extends Acyclic {
  readonly from: string;
  readonly dev: string;
  readonly ino: string;
  readonly reason?: ReclaimReason;
}

export interface TrashManifest {
  readonly version: 1;
  readonly entries: readonly Moved[];
}

export interface FingerprintLocalEntry extends Acyclic {
  readonly CheckDepInfo?: { readonly dep_info: string };
  readonly RerunIfChanged?: { readonly output: string };
  readonly RerunIfEnvChanged?: { readonly var: string; readonly val: string | null };
}

export interface ParsedFingerprintRecord extends Acyclic {
  readonly identity: string;
  readonly deps: readonly { readonly hash: string; readonly name: string }[];
  readonly local?: readonly FingerprintLocalEntry[];
}

export type FingerprintReader = (pkg: string, kind: string, text: string) => Result<ParsedFingerprintRecord, string>;

/** A unit used this recently is a root whatever its generation: one working day of alternating commands. */
export const RECENT_USE_MS = 24 * 60 * 60 * 1000;
export const AUTOMATIC_INTERVAL_MS = 24 * 60 * 60 * 1000;
export const SCHEDULE_VERSION = 1;
export const RETENTION_RECEIPT = '.smoo-cargo-retention.json';
export const RETENTION_LOCK = '.smoo-cargo-retention.lock';
export const TRASH = '.smoo-retention-trash';
/** Cargo's optional backup tag; not created when the target directory already exists (`paths::create_dir_all_excluded_from_backups_atomic`). */
export const CACHEDIR_SIGNATURE = 'Signature: 8a477f597d28d172789f06886806bc55';
/** Cargo holds `.cargo-lock` shared and `.cargo-build-lock` exclusively for every build of a profile. */
export const REQUIRED_LOCKS = ['.cargo-lock', '.cargo-build-lock'] as const;
/** Created only by builds that take it (a `cargo check` without `--timings` never does). */
export const OPTIONAL_LOCKS = ['.cargo-artifact-lock'] as const;
export const LEGACY_MARKERS = ['.fingerprint', 'deps'] as const;
export const MANIFEST_NAME = /^([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\.json$/;
export const SECTOR = 512;
export const PRESSURE_PERCENT = 15;

export const validateRetentionReport = typia.createValidate<RetentionReport>();
export const validateMetadata = typia.createValidate<CargoMetadata>();
export const validateManifest = typia.createValidate<TrashManifest>();
