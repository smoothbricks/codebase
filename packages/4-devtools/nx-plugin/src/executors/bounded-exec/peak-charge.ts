import { join } from 'node:path';
import type { PeakObservation } from '@smoothbricks/exec-schedule/admission';
import { readRecord, VERDICT_FILE } from './verdict.js';

/**
 * What the task's last record charges its next run: the last peak, the parallelism it was measured
 * under, and the bounded distinct-width observation history carried in `verdict.json`.
 */
export type LastPeak =
  | {
      readonly ok: true;
      readonly peakBytes: number | null;
      readonly parallelism: number | null;
      readonly history: readonly PeakObservation[];
      /** Credible flat peak ONLY from a passed legacy record (never from a failed/killed/partial run). */
      readonly legacyFlatPeakBytes: number | null;
    }
  | { readonly ok: false; readonly error: string };

/**
 * The peak and bounded width history the task's last record in `directory` names: its charge basis
 * in its run's pool. Null when the task has no record or its record no peak; a record that cannot be
 * read is an error naming it, never a charge of nothing. Legacy verdicts without `peakHistory`
 * synthesize a single width observation when both `peakBytes > 0` and `cpu.tokens >= 1` are present
 * on a passed verdict, and expose `legacyFlatPeakBytes` ONLY for passed verdicts (never failed runs).
 */
export async function readLastPeak(directory: string): Promise<LastPeak> {
  try {
    const record = await readRecord(directory);
    if (record === null) {
      return { ok: true, peakBytes: null, parallelism: null, history: [], legacyFlatPeakBytes: null };
    }
    const peakBytes = record.peakBytes;
    const parallelism = record.cpu?.tokens ?? null;
    const passed = record.verdict.outcome === 'passed';
    if (record.peakHistory !== undefined) {
      // Explicit v2 verdict (even with empty `peakHistory: []`, e.g. after a first `rusage-fallback`
      // or unenforced run): never fabricate a legacy `tree`/`enforcedJobs: true` entry or flat charge.
      return { ok: true, peakBytes, parallelism, history: record.peakHistory, legacyFlatPeakBytes: null };
    }
    const credibleLegacy = passed && peakBytes !== null && peakBytes > 0 && parallelism !== null && parallelism >= 1;
    const history: readonly PeakObservation[] = credibleLegacy
      ? [{ jobs: parallelism, peakBytes, source: 'tree', enforcedJobs: true }]
      : [];
    const legacyFlatPeakBytes =
      history.length === 0 && passed && peakBytes !== null && peakBytes > 0 ? peakBytes : null;
    return { ok: true, peakBytes, parallelism, history, legacyFlatPeakBytes };
  } catch (error) {
    return {
      ok: false,
      error: `the task's last record ${join(directory, VERDICT_FILE)} cannot be read: ${error instanceof Error ? error.message : String(error)}`,
    };
  }
}
