import { randomBytes } from 'node:crypto';
import { mkdirSync, realpathSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { type BoundedExecRecord, readRecordSync, VERDICT_FILE } from './verdict.js';

const verdictDirQueues = new Map<string, Promise<void>>();

function writeRecordSync(directory: string, record: BoundedExecRecord): void {
  const target = join(directory, VERDICT_FILE);
  const staged = `${target}.${process.pid}.${randomBytes(4).toString('hex')}`;
  try {
    writeFileSync(staged, `${JSON.stringify(record, null, 2)}\n`);
    renameSync(staged, target);
  } catch (error) {
    try {
      rmSync(staged, { force: true });
    } catch {
      // Best-effort cleanup of temp file on write/rename failure.
    }
    throw error;
  }
}

/**
 * Serialize read-latest -> merge -> atomic-write of `verdict.json` per physical cost-key/task
 * directory both in-process (FIFO promise queue keyed on canonical `realpathSync(directory)`) and
 * cross-process (`FileLock` on `verdict.lock`), keeping the locked critical section strictly
 * synchronous (zero async I/O while holding `FileLock`) and failing explicitly if cross-process
 * locking is unavailable.
 */
export async function updateRecord(
  directory: string,
  build: (current: BoundedExecRecord | null) => BoundedExecRecord,
): Promise<BoundedExecRecord> {
  mkdirSync(directory, { recursive: true });
  const physicalDir = realpathSync(directory);
  const prior = verdictDirQueues.get(physicalDir) ?? Promise.resolve();
  let releaseQueue!: () => void;
  const mine = new Promise<void>((done) => {
    releaseQueue = done;
  });
  const chained = prior.then(() => mine);
  verdictDirQueues.set(physicalDir, chained);
  await prior;
  try {
    const native = await import('nx/src/native/index.js');
    if (native.IS_WASM || typeof native.FileLock !== 'function') {
      throw new Error(`verdict.json cross-process FileLock is unavailable for ${physicalDir}`);
    }
    const lock = new native.FileLock(join(physicalDir, 'verdict.lock'));
    lock.lock();
    try {
      const current = readRecordSync(physicalDir);
      const next = build(current);
      writeRecordSync(physicalDir, next);
      return next;
    } finally {
      lock.unlock();
    }
  } finally {
    releaseQueue();
    if (verdictDirQueues.get(physicalDir) === chained) {
      verdictDirQueues.delete(physicalDir);
    }
  }
}
