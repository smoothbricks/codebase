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
    }
  | { readonly ok: false; readonly error: string };

/**
 * The peak and bounded width history the task's last record in `directory` names: its charge basis
 * in its run's pool. Null when the task has no record or its record no peak; a record that cannot be
 * read is an error naming it, never a charge of nothing. Legacy verdicts without `peakHistory`
 * synthesize a single width observation when both `peakBytes > 0` and `cpu.tokens >= 1` are present
 * on a completed verdict so warm workspaces immediately feed the learned estimator.
 */
export async function readLastPeak(directory: string): Promise<LastPeak> {
  try {
    const record = await readRecord(directory);
    if (record === null) {
      return { ok: true, peakBytes: null, parallelism: null, history: [] };
    }
    const peakBytes = record.peakBytes;
    const parallelism = record.cpu?.tokens ?? null;
    if (record.peakHistory !== undefined) {
      return { ok: true, peakBytes, parallelism, history: record.peakHistory };
    }
    const credibleLegacy =
      record.verdict.outcome === 'passed' &&
      peakBytes !== null &&
      peakBytes > 0 &&
      parallelism !== null &&
      parallelism >= 1;
    const history: readonly PeakObservation[] = credibleLegacy
      ? [{ jobs: parallelism, peakBytes, source: 'tree', enforcedJobs: true }]
      : [];
    return { ok: true, peakBytes, parallelism, history };
  } catch (error) {
    return {
      ok: false,
      error: `the task's last record ${join(directory, VERDICT_FILE)} cannot be read: ${error instanceof Error ? error.message : String(error)}`,
    };
  }
}
