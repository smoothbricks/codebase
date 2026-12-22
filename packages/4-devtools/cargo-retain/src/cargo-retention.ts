/**
 * Retention of unused Cargo build outputs: the superseded unit generations under a Cargo
 * target directory's new build-dir layout, `<profile>/build/<package>/<META>/`, and superseded
 * `<profile>/incremental/<crate>-<id>/` session directories.
 *
 * Modularized into `./cargo-retention/`:
 * - `types.ts`: public contracts, constants, and closed `typia` validators
 * - `exact-json.ts`: zero-tuple bigint-exact JSON reader, streaming canonicalizer, and LE hex encoder
 * - `fast-fingerprint.ts`: single-pass zero-DOM / zero-`BigInt` Cargo fingerprint scanner
 * - `scan-and-select.ts`: zero-`Set` directory scan and `Uint8Array`-ranked `_`-suffix unit selection
 * - `trash-and-census.ts`: `nlink === 1`-specialized inode census and manifest-verified trash purge
 * - `workspace-schedule.ts`: Cargo metadata resolution, configuration digest, receipt admission, and locks
 * - `pass-and-report.ts`: flock-gated root/nested pass driver, victim grouping, and reporting
 */
import typia, { type tags } from 'typia';
import { computeFingerprintIdentity, hashText, parseExactJson } from './cargo-retention/exact-json.js';
import { scanCargoFingerprintFast } from './cargo-retention/fast-fingerprint.js';
import { retainCargoWorkspaceWithReader } from './cargo-retention/pass-and-report.js';
import type {
  FingerprintLocalEntry,
  ParsedFingerprintRecord,
  RetentionError,
  RetentionOptions,
  RetentionReport,
} from './cargo-retention/types.js';
import type { Result } from './errors.js';
import type { LockProvider } from './locks.js';

export { parseExactJson } from './cargo-retention/exact-json.js';
export {
  cargoWorkspace,
  describeRetention,
  describeRetentionError,
  describeRetentionStart,
  refusedAnywhere,
  startRetentionPass,
} from './cargo-retention/pass-and-report.js';
export { accountInodes, exactIdentity } from './cargo-retention/trash-and-census.js';
export {
  AUTOMATIC_INTERVAL_MS,
  type CountedInode,
  type KeepReason,
  type NestedRoot,
  type PassLauncher,
  type PassOutcome,
  RECENT_USE_MS,
  type Recency,
  type Reclaimable,
  type ReclaimReason,
  RETENTION_RECEIPT,
  type Retained,
  type RetentionError,
  type RetentionOptions,
  type RetentionOutcome,
  type RetentionReport,
  type RetentionStart,
  type Result,
} from './cargo-retention/types.js';

type U64 = bigint & tags.Type<'uint64'>;

/** One `fingerprint/<kind>.json`: Cargo's `Fingerprint`, integers exact. Additive: unknown fields enter the identity. */
export interface CargoFingerprint {
  readonly deps: readonly (readonly [U64, string, boolean, U64])[];
  readonly local?: readonly FingerprintLocalEntry[];
  readonly [field: string]: unknown;
}

// smoo-lint-ignore NO-TYPIA-ON-OPEN-BAG -- Cargo internal .fingerprint JSON carries arbitrary toolchain fields
const validateFingerprint = typia.createValidate<CargoFingerprint>();

export function readCargoFingerprint(text: string): Result<CargoFingerprint, string> {
  const parsed = parseExactJson(text);
  if (!parsed.ok) return { ok: false, error: `unreadable fingerprint JSON: ${parsed.error}` };
  const checked = validateFingerprint(parsed.value);
  if (!checked.success) {
    return {
      ok: false,
      error: `unexpected fingerprint shape: ${checked.errors.map((e) => `${e.path} expected ${e.expected}`).join('; ')}`,
    };
  }
  return { ok: true, value: checked.data };
}

/**
 * Package, kind and every fingerprint field but its edges (`deps`), its source state (`local`) and its toolchain
 * (`rustc`, and the sysroot in `rustflags`).
 */
export function fingerprintIdentity(pkg: string, kind: string, fingerprint: CargoFingerprint): string {
  return computeFingerprintIdentity(pkg, kind, fingerprint);
}

function parseFingerprintForScan(pkg: string, kind: string, text: string): Result<ParsedFingerprintRecord, string> {
  const fast = scanCargoFingerprintFast(pkg, kind, text);
  if (fast !== null) return { ok: true, value: fast };
  const fp = readCargoFingerprint(text);
  if (!fp.ok) return fp;
  const rawDeps = fp.value.deps;
  const deps: { readonly hash: string; readonly name: string }[] = [];
  for (let i = 0; i < rawDeps.length; i += 1) {
    const dep = rawDeps[i];
    if (dep !== undefined) deps.push({ hash: hashText(dep[3]), name: dep[1] });
  }
  return {
    ok: true,
    value: {
      identity: fingerprintIdentity(pkg, kind, fp.value),
      deps,
      ...(fp.value.local !== undefined ? { local: fp.value.local } : {}),
    },
  };
}

export async function retainCargoWorkspace(
  cargoWorkspaceRoot: string,
  options: RetentionOptions,
  provider: LockProvider,
): Promise<Result<RetentionReport, RetentionError>> {
  return retainCargoWorkspaceWithReader(cargoWorkspaceRoot, options, provider, parseFingerprintForScan);
}
