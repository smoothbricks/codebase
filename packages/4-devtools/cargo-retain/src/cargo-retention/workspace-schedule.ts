import { spawn } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { lstatSync, readFileSync } from 'node:fs';
import { realpath, rename } from 'node:fs/promises';
import { homedir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { CARGO_ANCESTOR_INPUTS } from '../cargo-ancestor-inputs.js';
import { describeCause, errorCode, type Result } from '../errors.js';
import type { Hold, LockProvider } from '../locks.js';
import { discoverLayout } from './scan-and-select.js';
import { ioError, isFile, writeNew } from './trash-and-census.js';
import {
  AUTOMATIC_INTERVAL_MS,
  OPTIONAL_LOCKS,
  type PassOutcome,
  RECENT_USE_MS,
  REQUIRED_LOCKS,
  RETENTION_LOCK,
  RETENTION_RECEIPT,
  type RetentionError,
  type RetentionOptions,
  type RetentionOutcome,
  type RetentionReport,
  SCHEDULE_VERSION,
  validateMetadata,
  validateRetentionReport,
} from './types.js';

const SCHEDULING_ANCESTOR_FILES: readonly string[] = [
  ...CARGO_ANCESTOR_INPUTS,
  'rust-toolchain',
  'rust-toolchain.toml',
];

const SCHEDULING_ENV_KEYS: readonly string[] = [
  'CARGO_BUILD_TARGET',
  'CARGO_BUILD_DIR',
  'CARGO_TARGET_DIR',
  'CARGO_ENCODED_RUSTFLAGS',
  'RUSTFLAGS',
  'RUSTC',
  'RUSTC_WRAPPER',
  'RUSTC_WORKSPACE_WRAPPER',
  'RUSTUP_TOOLCHAIN',
];

export type Admission =
  | { readonly kind: 'answered'; readonly report: RetentionReport }
  | {
      readonly kind: 'admitted';
      readonly workspaceRoot: string;
      readonly targetDir: string;
      readonly members: ReadonlySet<string>;
      readonly configuration: string;
      readonly profiles: readonly string[];
      readonly retention: Hold | undefined;
    };

export function lockRefusal(targetDir: string, lock: string, reason: string): PassOutcome {
  return {
    kind: 'refused',
    profile: targetDir,
    reason: `cannot attempt ${lock}: ${reason.replace(/\s+/g, ' ').trim()}`,
  };
}

/**
 * Cargo's own answer for the workspace `cwd` is in: its root, its target directory (physical) and its member
 * packages. A refusal is a `cargo-metadata` error naming `cwd`.
 *
 * @param {string} cwd
 */
export async function cargoWorkspace(
  cwd: string,
): Promise<Result<{ workspaceRoot: string; targetDir: string; members: ReadonlySet<string> }, RetentionError>> {
  const args = ['--frozen', 'metadata', '--no-deps', '--format-version', '1'];
  const child = spawn('cargo', args, { cwd, stdio: ['ignore', 'pipe', 'pipe'] });
  const stdout: Buffer[] = [];
  const stderr: Buffer[] = [];
  child.stdout.on('data', (chunk: Buffer) => stdout.push(chunk));
  child.stderr.on('data', (chunk: Buffer) => stderr.push(chunk));
  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: cargo reads the workspace's manifests and resolves nothing (--frozen --no-deps), so it takes no package-cache lock and waits on no other process; the operator's interrupt ends a hung one
  const status = await new Promise<Result<number | null, string>>((resolvePromise) => {
    child.once('error', (error) => resolvePromise({ ok: false, error: error.message }));
    child.once('close', (code) => resolvePromise({ ok: true, value: code }));
  });
  if (!status.ok || status.value !== 0) {
    const detail = status.ok
      ? `exited ${String(status.value)}: ${Buffer.concat(stderr).toString('utf8').trim()}`
      : status.error;
    return { ok: false, error: { kind: 'cargo-metadata', cwd, detail: `cargo ${args.join(' ')} ${detail}` } };
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(Buffer.concat(stdout).toString('utf8'));
  } catch (error) {
    return { ok: false, error: { kind: 'cargo-metadata', cwd, detail: describeCause(error) } };
  }
  const metadata = validateMetadata(parsed);
  if (!metadata.success) {
    const detail = metadata.errors.map((e) => `${e.path} expected ${e.expected}`).join('; ');
    return { ok: false, error: { kind: 'cargo-metadata', cwd, detail } };
  }
  try {
    const members = new Set<string>();
    for (let i = 0; i < metadata.data.packages.length; i += 1) {
      const pkg = metadata.data.packages[i];
      if (pkg !== undefined) members.add(pkg.name);
    }
    return {
      ok: true,
      value: {
        workspaceRoot: metadata.data.workspace_root,
        targetDir: await realpath(metadata.data.target_directory),
        members,
      },
    };
  } catch (error) {
    return { ok: false, error: ioError('resolve target directory', metadata.data.target_directory, error) };
  }
}

/** The lock files of every profile, in order, or the profile that lacks one Cargo always creates. */
export async function profileLocks(
  profiles: readonly string[],
): Promise<Result<string[], { profile: string; reason: string }>> {
  const locks: string[] = [];
  for (let i = 0; i < profiles.length; i += 1) {
    const profile = profiles[i];
    if (profile === undefined) continue;
    for (let r = 0; r < REQUIRED_LOCKS.length; r += 1) {
      const name = REQUIRED_LOCKS[r];
      if (name === undefined) continue;
      const lockPath = join(profile, name);
      if (!(await isFile(lockPath))) return { ok: false, error: { profile, reason: `no ${name}` } };
      locks.push(lockPath);
    }
    for (let o = 0; o < OPTIONAL_LOCKS.length; o += 1) {
      const name = OPTIONAL_LOCKS[o];
      if (name === undefined) continue;
      const lockPath = join(profile, name);
      if (await isFile(lockPath)) locks.push(lockPath);
    }
  }
  return { ok: true, value: locks };
}

/**
 * Identity of the scheduling policy, Cargo configuration, workspace and actual target directory.
 *
 * @param {string} workspaceRoot
 * @param {string} targetDir
 */
function schedulingConfiguration(
  workspaceRoot: string,
  targetDir: string,
  members: ReadonlySet<string>,
): Result<string, RetentionError> {
  try {
    const target = lstatSync(targetDir);
    const hash = createHash('sha256').update(
      JSON.stringify({
        version: SCHEDULE_VERSION,
        interval: AUTOMATIC_INTERVAL_MS,
        recentUse: RECENT_USE_MS,
        workspaceRoot,
        targetDir,
        dev: String(target.dev),
        ino: String(target.ino),
        members: [...members].sort(),
      }),
    );
    const fileSet = new Set<string>([join(workspaceRoot, 'Cargo.lock'), join(targetDir, 'CACHEDIR.TAG')]);
    for (let directory = workspaceRoot; ; directory = dirname(directory)) {
      for (let i = 0; i < SCHEDULING_ANCESTOR_FILES.length; i += 1) {
        const input = SCHEDULING_ANCESTOR_FILES[i];
        if (input !== undefined) fileSet.add(join(directory, input));
      }
      if (dirname(directory) === directory) break;
    }
    const cargoHome = resolve(process.env.CARGO_HOME ?? join(homedir(), '.cargo'));
    fileSet.add(join(cargoHome, 'config'));
    fileSet.add(join(cargoHome, 'config.toml'));
    const sortedFiles = [...fileSet].sort();
    for (let i = 0; i < sortedFiles.length; i += 1) {
      const file = sortedFiles[i];
      if (file === undefined) continue;
      hash.update(file).update('\0');
      try {
        const bytes = readFileSync(file);
        hash.update(String(bytes.length)).update('\0').update(bytes);
      } catch (error) {
        if (errorCode(error) !== 'ENOENT') throw error;
        hash.update('missing');
      }
      hash.update('\0');
    }
    for (let i = 0; i < SCHEDULING_ENV_KEYS.length; i += 1) {
      const key = SCHEDULING_ENV_KEYS[i];
      if (key === undefined) continue;
      hash
        .update(key)
        .update('\0')
        .update(process.env[key] ?? '')
        .update('\0');
    }
    return { ok: true, value: hash.digest('hex') };
  } catch (error) {
    return { ok: false, error: ioError('read scheduling configuration', workspaceRoot, error) };
  }
}

/**
 * An invalid, foreign, busy, refused or backward-clock receipt never postpones maintenance.
 *
 * @param {string} workspaceRoot
 * @param {string} targetDir
 * @param {string} configuration
 * @param {number} now
 */
function nextAutomaticPass(
  workspaceRoot: string,
  targetDir: string,
  configuration: string,
  now: number,
): number | undefined {
  try {
    const receipt = join(targetDir, RETENTION_RECEIPT);
    if (lstatSync(receipt, { throwIfNoEntry: false })?.isFile() !== true) return undefined;
    const parsed = validateRetentionReport(JSON.parse(readFileSync(receipt, 'utf8')));
    if (!parsed.success) return undefined;
    const previous = parsed.data;
    const completed = previous.completed;
    if (
      previous.workspaceRoot !== workspaceRoot ||
      previous.targetDir !== targetDir ||
      previous.outcome.kind !== 'reclaimed' ||
      completed?.configuration !== configuration
    )
      return undefined;
    if (!Number.isFinite(completed.at) || completed.at < 0 || now < completed.at) return undefined;
    const due = completed.at + AUTOMATIC_INTERVAL_MS;
    return now < due ? due : undefined;
  } catch {
    return undefined;
  }
}

export async function admit(
  cargoWorkspaceRoot: string,
  options: RetentionOptions,
  provider: LockProvider,
): Promise<Result<Admission, RetentionError>> {
  if (!Number.isFinite(options.now)) {
    return {
      ok: false,
      error: {
        kind: 'io',
        operation: 'read retention clock',
        path: cargoWorkspaceRoot,
        detail: 'clock is not a finite instant',
      },
    };
  }
  const metadataStarted = performance.now();
  const workspace = await cargoWorkspace(cargoWorkspaceRoot);
  performance.measure('cargoRetention:metadata', { start: metadataStarted });
  if (!workspace.ok) return workspace;
  const { workspaceRoot, targetDir, members } = workspace.value;
  const scheduling = schedulingConfiguration(workspaceRoot, targetDir, members);
  if (!scheduling.ok) return scheduling;
  const configuration = scheduling.value;
  const answer = (out: RetentionOutcome): Result<Admission, RetentionError> => ({
    ok: true,
    value: { kind: 'answered', report: { workspaceRoot, targetDir, nestedRoots: [], outcome: out } },
  });
  const nextDue = (): number | undefined =>
    options.apply && options.automatic
      ? nextAutomaticPass(workspaceRoot, targetDir, configuration, options.now)
      : undefined;
  const notYet = nextDue();
  if (notYet !== undefined) return answer({ kind: 'not-due', nextDueAt: notYet });
  const layoutStarted = performance.now();
  const layout = await discoverLayout(targetDir);
  performance.measure('cargoRetention:layout', { start: layoutStarted });
  if (!layout.ok) return layout;
  let retention: Hold | undefined;
  if (options.apply) {
    const attempt = await provider.tryHold([join(targetDir, RETENTION_LOCK)], 'create');
    if (attempt.kind === 'busy') return answer({ kind: 'busy', lock: attempt.lock });
    if (attempt.kind === 'unavailable') return answer(lockRefusal(targetDir, 'the retention lock', attempt.reason));
    const completedMeanwhile = nextDue();
    if (completedMeanwhile !== undefined) {
      await attempt.hold.release();
      return answer({ kind: 'not-due', nextDueAt: completedMeanwhile });
    }
    retention = attempt.hold;
  }
  return {
    ok: true,
    value: {
      kind: 'admitted',
      workspaceRoot,
      targetDir,
      members,
      configuration,
      profiles: layout.value.profiles,
      retention,
    },
  };
}

/**
 * @param {string} targetDir
 */
export async function writeReceipt(
  targetDir: string,
  report: RetentionReport,
): Promise<Result<undefined, RetentionError>> {
  const receipt = join(targetDir, RETENTION_RECEIPT);
  const staging = `${receipt}.${randomUUID()}.tmp`;
  try {
    writeNew(staging, `${JSON.stringify(report, null, 2)}\n`);
    await rename(staging, receipt);
    return { ok: true, value: undefined };
  } catch (error) {
    return { ok: false, error: ioError('write retention receipt', receipt, error) };
  }
}
