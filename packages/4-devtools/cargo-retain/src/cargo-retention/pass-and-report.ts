import { rmSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { describeCause, type Result } from '../errors.js';
import type { LockProvider } from '../locks.js';
import {
  discoverLayout,
  type IncrementalDir,
  type Meta,
  type ProfileScan,
  scanProfile,
  select,
  selectIncremental,
  type Selection,
  type Unit,
} from './scan-and-select.js';
import {
  censusTreeFast,
  commitFastCensus,
  ioError,
  measureTreeBytes,
  moveToTrash,
  purgeTrash,
  underPressure,
} from './trash-and-census.js';
import {
  type FingerprintReader,
  type NestedRoot,
  type PassLauncher,
  type PassOutcome,
  type Recency,
  type Reclaimable,
  type ReclaimReason,
  type Retained,
  RETENTION_RECEIPT,
  type RetentionError,
  type RetentionOptions,
  type RetentionOutcome,
  type RetentionReport,
  type RetentionStart,
} from './types.js';
import { admit, cargoWorkspace, lockRefusal, profileLocks, writeReceipt } from './workspace-schedule.js';

export { cargoWorkspace };

/** Whether any root's pass refused: nothing was changed there, and the report names its profile and reason. */
export function refusedAnywhere(report: RetentionReport): boolean {
  if (report.outcome.kind === 'refused') return true;
  for (let i = 0; i < report.nestedRoots.length; i += 1) {
    if (report.nestedRoots[i]?.outcome.kind === 'refused') return true;
  }
  return false;
}

function recencyOf(metas: readonly Meta[], stamped: number): Recency {
  if (metas.length === 0) return { kind: 'no-units' };
  return stamped > 0 ? { kind: 'use-stamped' } : { kind: 'recency-unknown', reason: 'mtime-on-use off' };
}

function outcome(
  kind: 'planned' | 'reclaimed',
  reclaim: readonly Reclaimable[],
  linkedBytes: number,
  retained: readonly Retained[],
  recency: Recency,
): PassOutcome {
  let reclaimedBytes = 0;
  for (let i = 0; i < reclaim.length; i += 1) {
    reclaimedBytes += reclaim[i]?.bytes ?? 0;
  }
  return {
    kind,
    reclaim,
    reclaimedBytes,
    linkedBytes,
    retained,
    recency,
  };
}

interface PassReport {
  readonly outcome: PassOutcome;
  readonly nestedRoots: readonly string[];
}

async function pass(
  targetDir: string,
  profiles: readonly string[],
  members: ReadonlySet<string>,
  options: RetentionOptions,
  provider: LockProvider,
  nested: boolean,
  readFingerprint: FingerprintReader,
): Promise<Result<PassReport, RetentionError>> {
  const nestedRoots = new Set<string>();
  const complete = (out: PassOutcome): Result<PassReport, RetentionError> => ({
    ok: true,
    value: { outcome: out, nestedRoots: [...nestedRoots].sort() },
  });
  const ownedProfiles: string[] = [];
  const containers = new Map<string, string>();
  const locks = await profileLocks(profiles);
  if (!locks.ok) return complete({ kind: 'refused', ...locks.error });
  const lockStarted = performance.now();
  const attempt = await provider.tryHold(locks.value, 'existing');
  performance.measure('cargoRetention:locks', { start: lockStarted });
  if (attempt.kind === 'busy') return complete({ kind: 'busy', lock: attempt.lock });
  if (attempt.kind === 'unavailable') return complete(lockRefusal(targetDir, "Cargo's locks", attempt.reason));
  const cargo = attempt.hold;
  const metas: Meta[] = [];
  let stamped = 0;
  const anomalies: Retained[] = [];
  const incremental: IncrementalDir[] = [];
  let selection: Selection;
  const deletedInPlace: Reclaimable[] = [];
  const linkedInPlace = new Map<string, number>();
  let incrementalSelection: ReturnType<typeof selectIncremental> = { reclaim: [], kept: [] };
  try {
    const scanStarted = performance.now();
    for (let pIdx = 0; pIdx < profiles.length; pIdx += 1) {
      const profile = profiles[pIdx];
      if (profile === undefined) continue;
      let scanned: Result<ProfileScan, string>;
      try {
        scanned = scanProfile(profile, targetDir, readFingerprint);
      } catch (error) {
        scanned = { ok: false, error: `cannot read it: ${describeCause(error)}` };
      }
      if (!scanned.ok) return complete({ kind: 'refused', profile, reason: scanned.error });
      const root = scanned.value.root ?? targetDir;
      const container = dirname(profile);
      const previous = containers.get(container);
      if (previous !== undefined && previous !== root) {
        return complete({
          kind: 'refused',
          profile,
          reason: 'profiles in this directory disagree about their build root',
        });
      }
      containers.set(container, root);
      if (root !== targetDir) {
        nestedRoots.add(root);
        continue;
      }
      ownedProfiles.push(profile);
      const sm = scanned.value.metas;
      for (let i = 0; i < sm.length; i += 1) {
        const m = sm[i];
        if (m !== undefined) metas.push(m);
      }
      const sa = scanned.value.anomalies;
      for (let i = 0; i < sa.length; i += 1) {
        const a = sa[i];
        if (a !== undefined) anomalies.push(a);
      }
      stamped += scanned.value.stamped;
      const si = scanned.value.incremental;
      for (let i = 0; i < si.length; i += 1) {
        const d = si[i];
        if (d !== undefined) incremental.push(d);
      }
    }
    performance.measure('cargoRetention:scan', { start: scanStarted });
    const selectionStarted = performance.now();
    let hasMemberUnit = false;
    for (let i = 0; i < metas.length; i += 1) {
      const m = metas[i];
      if (m !== undefined && members.has(m.pkg)) {
        hasMemberUnit = true;
        break;
      }
    }
    const isForeignRoot = nested && metas.length > 0 && !hasMemberUnit;
    selection = isForeignRoot
      ? { reclaim: [], kept: [{ path: targetDir, reason: 'foreign-root', detail: 'no unit of a workspace member' }] }
      : select(metas, members, options.now);
    performance.measure('cargoRetention:select', { start: selectionStarted });
    if (!isForeignRoot && incremental.length > 0) {
      const reclaimed = new Set(selection.reclaim);
      const keptUnits: Unit[] = [];
      for (let i = 0; i < metas.length; i += 1) {
        const meta = metas[i];
        if (meta !== undefined && !reclaimed.has(meta)) {
          for (let j = 0; j < meta.units.length; j += 1) {
            const u = meta.units[j];
            if (u !== undefined) keptUnits.push(u);
          }
        }
      }
      incrementalSelection = selectIncremental(incremental, keptUnits, options.now);
    }
    if (options.apply) {
      const victimsByProfile = new Map<string, { path: string; reason: ReclaimReason }[]>();
      for (let i = 0; i < selection.reclaim.length; i += 1) {
        const meta = selection.reclaim[i];
        if (meta === undefined) continue;
        let bucket = victimsByProfile.get(meta.profile);
        if (bucket === undefined) {
          bucket = [];
          victimsByProfile.set(meta.profile, bucket);
        }
        bucket.push({ path: meta.path, reason: 'superseded-generation' });
      }
      for (let i = 0; i < incrementalSelection.reclaim.length; i += 1) {
        const dir = incrementalSelection.reclaim[i];
        if (dir === undefined) continue;
        let bucket = victimsByProfile.get(dir.profile);
        if (bucket === undefined) {
          bucket = [];
          victimsByProfile.set(dir.profile, bucket);
        }
        bucket.push({ path: dir.path, reason: 'superseded-incremental' });
      }
      for (let pIdx = 0; pIdx < ownedProfiles.length; pIdx += 1) {
        const profile = ownedProfiles[pIdx];
        if (profile === undefined) continue;
        const victims = victimsByProfile.get(profile);
        if (victims === undefined || victims.length === 0) continue;
        let inPlace = underPressure(profile);
        if (!inPlace) {
          const moved = await moveToTrash(profile, victims);
          if (!moved.ok) return { ok: false, error: moved.error };
          inPlace = moved.value === 'no-space';
        }
        if (inPlace) {
          for (let vIdx = 0; vIdx < victims.length; vIdx += 1) {
            const victim = victims[vIdx];
            if (victim === undefined) continue;
            try {
              const census = censusTreeFast(victim.path, linkedInPlace);
              rmSync(victim.path, { recursive: true });
              const freed = commitFastCensus(census, linkedInPlace);
              deletedInPlace.push({
                path: victim.path,
                bytes: freed.bytes,
                linkedBytes: freed.linkedBytes,
                reason: victim.reason,
              });
            } catch (error) {
              return { ok: false, error: ioError('delete a superseded generation in place', victim.path, error) };
            }
          }
        }
      }
    }
  } finally {
    await cargo.release();
  }
  const combinedRetained: Retained[] = [];
  for (let i = 0; i < selection.kept.length; i += 1) {
    const e = selection.kept[i];
    if (e !== undefined) combinedRetained.push(e);
  }
  for (let i = 0; i < incrementalSelection.kept.length; i += 1) {
    const e = incrementalSelection.kept[i];
    if (e !== undefined) combinedRetained.push(e);
  }
  for (let i = 0; i < anomalies.length; i += 1) {
    const e = anomalies[i];
    if (e !== undefined) combinedRetained.push(e);
  }
  if (!options.apply) {
    const reclaim: Reclaimable[] = [];
    const measured: { path: string; reason: ReclaimReason }[] = [];
    for (let i = 0; i < selection.reclaim.length; i += 1) {
      const meta = selection.reclaim[i];
      if (meta !== undefined) measured.push({ path: meta.path, reason: 'superseded-generation' });
    }
    for (let i = 0; i < incrementalSelection.reclaim.length; i += 1) {
      const dir = incrementalSelection.reclaim[i];
      if (dir !== undefined) measured.push({ path: dir.path, reason: 'superseded-incremental' });
    }
    let linkedBytes = 0;
    for (let i = 0; i < measured.length; i += 1) {
      const entry = measured[i];
      if (entry === undefined) continue;
      try {
        const accounted = measureTreeBytes(entry.path);
        linkedBytes += accounted.linkedBytes;
        reclaim.push({ path: entry.path, ...accounted, reason: entry.reason });
      } catch (error) {
        return { ok: false, error: ioError('measure', entry.path, error) };
      }
    }
    return complete(outcome('planned', reclaim, linkedBytes, combinedRetained, recencyOf(metas, stamped)));
  }
  const linked = new Map<string, number>();
  const reclaim: Reclaimable[] = deletedInPlace.slice();
  const retained: Retained[] = combinedRetained;
  for (let pIdx = 0; pIdx < ownedProfiles.length; pIdx += 1) {
    const profile = ownedProfiles[pIdx];
    if (profile === undefined) continue;
    const purged = await purgeTrash(profile, linked);
    if (!purged.ok) return purged;
    for (let i = 0; i < purged.value.reclaimed.length; i += 1) {
      const entry = purged.value.reclaimed[i];
      if (entry !== undefined) reclaim.push(entry);
    }
    for (let i = 0; i < purged.value.retained.length; i += 1) {
      const entry = purged.value.retained[i];
      if (entry !== undefined) retained.push(entry);
    }
  }
  let linkedBytes = 0;
  for (const blocks of linked.values()) linkedBytes += blocks;
  for (const blocks of linkedInPlace.values()) linkedBytes += blocks;
  return complete(outcome('reclaimed', reclaim, linkedBytes, retained, recencyOf(metas, stamped)));
}

async function passNested(
  root: string,
  members: ReadonlySet<string>,
  options: RetentionOptions,
  provider: LockProvider,
  readFingerprint: FingerprintReader,
): Promise<Result<PassReport, RetentionError>> {
  const layout = await discoverLayout(root);
  if (layout.ok) return pass(root, layout.value.profiles, members, options, provider, true, readFingerprint);
  if (layout.error.kind !== 'target-not-cargo') return layout;
  return {
    ok: true,
    value: { outcome: { kind: 'refused', profile: root, reason: layout.error.detail }, nestedRoots: [] },
  };
}

async function passRoots(
  targetDir: string,
  profiles: readonly string[],
  members: ReadonlySet<string>,
  options: RetentionOptions,
  provider: LockProvider,
  readFingerprint: FingerprintReader,
): Promise<Result<{ readonly outcome: PassOutcome; readonly nestedRoots: readonly NestedRoot[] }, RetentionError>> {
  const own = await pass(targetDir, profiles, members, options, provider, false, readFingerprint);
  if (!own.ok) return own;
  const { outcome: ownOutcome } = own.value;
  const nestedRoots: NestedRoot[] = [];
  if (ownOutcome.kind === 'planned' || ownOutcome.kind === 'reclaimed') {
    const pending = [...own.value.nestedRoots];
    for (let root = pending.pop(); root !== undefined; root = pending.pop()) {
      const passed = await passNested(root, members, options, provider, readFingerprint);
      if (!passed.ok) return passed;
      nestedRoots.push({ root, outcome: passed.value.outcome });
      for (let i = 0; i < passed.value.nestedRoots.length; i += 1) {
        const found = passed.value.nestedRoots[i];
        if (found !== undefined) pending.push(found);
      }
    }
  }
  nestedRoots.sort((a, b) => (a.root < b.root ? -1 : a.root > b.root ? 1 : 0));
  return { ok: true, value: { outcome: ownOutcome, nestedRoots } };
}

export async function retainCargoWorkspaceWithReader(
  cargoWorkspaceRoot: string,
  options: RetentionOptions,
  provider: LockProvider,
  readFingerprint: FingerprintReader,
): Promise<Result<RetentionReport, RetentionError>> {
  const admission = await admit(cargoWorkspaceRoot, options, provider);
  if (!admission.ok) return admission;
  if (admission.value.kind === 'answered') return { ok: true, value: admission.value.report };
  const { workspaceRoot, targetDir, members, configuration, profiles, retention } = admission.value;
  const failed = (reason: string): Promise<Result<undefined, RetentionError>> =>
    writeReceipt(targetDir, { workspaceRoot, targetDir, nestedRoots: [], outcome: { kind: 'failed', reason } });
  try {
    let result: Awaited<ReturnType<typeof passRoots>>;
    try {
      result = await passRoots(targetDir, profiles, members, options, provider, readFingerprint);
    } catch (error) {
      if (!options.apply) throw error;
      const recorded = await failed(
        `unexpected failure: ${error instanceof Error ? (error.stack ?? error.message) : String(error)}`,
      );
      if (recorded.ok) throw error;
      throw new Error(`${describeCause(error)}; the receipt cannot say so: ${describeRetentionError(recorded.error)}`, {
        cause: error,
      });
    }
    if (!result.ok) {
      if (!options.apply) return result;
      const recorded = await failed(describeRetentionError(result.error));
      if (recorded.ok) return result;
      const detail = `${result.error.detail}; the receipt cannot say so: ${describeRetentionError(recorded.error)}`;
      return { ok: false, error: { ...result.error, detail } };
    }
    let allNestedReclaimed = true;
    for (let i = 0; i < result.value.nestedRoots.length; i += 1) {
      if (result.value.nestedRoots[i]?.outcome.kind !== 'reclaimed') {
        allNestedReclaimed = false;
        break;
      }
    }
    const done: RetentionReport = {
      workspaceRoot,
      targetDir,
      ...result.value,
      ...(options.apply && result.value.outcome.kind === 'reclaimed' && allNestedReclaimed
        ? { completed: { at: options.now, configuration } }
        : {}),
    };
    if (options.apply) {
      const written = await writeReceipt(targetDir, done);
      if (!written.ok) return written;
    }
    return { ok: true, value: done };
  } finally {
    await retention?.release();
  }
}

export async function startRetentionPass(
  cargoWorkspaceRoot: string,
  now: number,
  provider: LockProvider,
  launch: PassLauncher,
): Promise<Result<RetentionStart, RetentionError>> {
  const admission = await admit(cargoWorkspaceRoot, { apply: true, automatic: true, now }, provider);
  if (!admission.ok) return admission;
  if (admission.value.kind === 'answered') return { ok: true, value: admission.value };
  const { workspaceRoot, targetDir, retention } = admission.value;
  await retention?.release();
  const launched = await launch(workspaceRoot);
  if (!launched.ok) {
    const operation = 'start the automatic retention pass';
    return { ok: false, error: { kind: 'io', operation, path: workspaceRoot, detail: launched.error } };
  }
  return { ok: true, value: { kind: 'started', workspaceRoot, targetDir, pid: launched.value } };
}

function gib(bytes: number): string {
  return `${(bytes / 2 ** 30).toFixed(2)} GiB`;
}

function describeRecency(recency: Recency): string {
  switch (recency.kind) {
    case 'use-stamped':
    case 'no-units':
      return '';
    case 'recency-unknown':
      return `; recency unknown: ${recency.reason}, so a unit's last use is its last compile`;
  }
}

function describeOutcome(subject: string, out: RetentionOutcome): string {
  switch (out.kind) {
    case 'planned':
    case 'reclaimed': {
      const verb = out.kind === 'planned' ? 'would reclaim' : 'reclaimed';
      return (
        `${subject}: ${verb} ${gib(out.reclaimedBytes)} in ${out.reclaim.length} superseded unit generations ` +
        `(${gib(out.linkedBytes)} more stays linked elsewhere); ${out.retained.length} retained${describeRecency(
          out.recency,
        )}`
      );
    }
    case 'not-due':
      return `${subject}: automatic maintenance not due until ${new Date(out.nextDueAt).toISOString()}; no scan or cleanup ran`;
    case 'busy':
      return `${subject}: skipped, ${out.lock} is held`;
    case 'refused':
      return `${subject}: refused, ${out.profile}: ${out.reason}; nothing was changed`;
    case 'failed':
      return `${subject}: failed: ${out.reason}`;
  }
}

/** One line: the target directory's outcome, then each nested root's. */
export function describeRetention(report: RetentionReport): string {
  const parts: string[] = [describeOutcome(`Cargo retention ${report.targetDir}`, report.outcome)];
  for (let i = 0; i < report.nestedRoots.length; i += 1) {
    const nested = report.nestedRoots[i];
    if (nested !== undefined) parts.push(describeOutcome(`nested ${nested.root}`, nested.outcome));
  }
  return parts.join('; ');
}

/** One line: the gate's own report, or the pass it started and where that pass records its outcome. */
export function describeRetentionStart(start: RetentionStart): string {
  switch (start.kind) {
    case 'answered':
      return describeRetention(start.report);
    case 'started':
      return (
        `Cargo retention ${start.targetDir}: due; its pass runs detached in pid ${start.pid}, ` +
        `which records its outcome in ${join(start.targetDir, RETENTION_RECEIPT)}`
      );
  }
}

export function describeRetentionError(error: RetentionError): string {
  switch (error.kind) {
    case 'cargo-metadata':
      return `cargo metadata in ${error.cwd} failed: ${error.detail}`;
    case 'target-not-cargo':
      return `${error.targetDir} is not a Cargo target directory: ${error.detail}`;
    case 'io':
      return `cannot ${error.operation} ${error.path}: ${error.detail}`;
  }
}
