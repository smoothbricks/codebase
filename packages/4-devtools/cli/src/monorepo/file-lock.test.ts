import { afterEach, describe, expect, it } from 'bun:test';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { constants as osConstants, tmpdir } from 'node:os';
import { join } from 'node:path';
import { managedAssetsRoot } from '@smoothbricks/nx-plugin/managed-assets';
import { asFileLockTarget, withFileLock, withFileLockAsync } from '@smoothbricks/nx-plugin/managed/direnv/file-lock';

const RAW_FILE_LOCK = join(managedAssetsRoot, 'raw/tooling/direnv/file-lock.ts');
const tempDirs: string[] = [];

function makeTempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    try {
      chmodSync(dir, 0o755);
    } catch {
      // Best-effort restore before cleanup.
    }
    rmSync(dir, { recursive: true, force: true });
  }
});

async function readUntilNewline(stream: ReadableStream<Uint8Array>): Promise<string> {
  const reader = stream.getReader();
  const decoder = new TextDecoder();
  let buf = '';
  try {
    while (!buf.includes('\n')) {
      const chunk = await reader.read();
      if (chunk.done) break;
      buf += decoder.decode(chunk.value, { stream: true });
    }
    return buf;
  } finally {
    reader.releaseLock();
  }
}

describe('tooling/direnv/file-lock.ts', () => {
  it('rejects empty lock targets', () => {
    expect(() => asFileLockTarget('')).toThrow(/non-empty/);
    expect(() => asFileLockTarget('   \t\n  ')).toThrow(/non-empty/);
  });

  it('withFileLock creates missing parent dirs, returns value, and releases on throw', () => {
    const dir = makeTempDir('file-lock-sync-');
    const lockPath = asFileLockTarget(join(dir, 'nested', 'dir', 'test.flock'));

    const value = withFileLock(lockPath, undefined, () => 'ok-sync');
    expect(value).toBe('ok-sync');
    expect(existsSync(lockPath)).toBe(true);

    expect(() =>
      withFileLock(lockPath, undefined, () => {
        throw new Error('boom-sync');
      }),
    ).toThrow('boom-sync');

    // A separate process must immediately acquire the lock without waiting.
    const probe = Bun.spawnSync([
      process.execPath,
      '-e',
      `const { asFileLockTarget, withFileLock } = await import(${JSON.stringify(RAW_FILE_LOCK)});
       let waited = false;
       const out = withFileLock(asFileLockTarget(process.argv[1]), { onWait: () => { waited = true; } }, () => 'acquired');
       console.log(JSON.stringify({ out, waited }));`,
      lockPath,
    ]);
    expect(probe.exitCode).toBe(0);
    expect(JSON.parse(probe.stdout.toString('utf8').trim())).toEqual({ out: 'acquired', waited: false });
  });

  it('withFileLockAsync returns value and releases on rejection', async () => {
    const dir = makeTempDir('file-lock-async-');
    const lockPath = asFileLockTarget(join(dir, 'async.flock'));

    const value = await withFileLockAsync(lockPath, undefined, async () => 'ok-async');
    expect(value).toBe('ok-async');

    await expect(
      withFileLockAsync(lockPath, undefined, async () => {
        throw new Error('boom-async');
      }),
    ).rejects.toThrow('boom-async');

    const probe = Bun.spawnSync([
      process.execPath,
      '-e',
      `const { asFileLockTarget, withFileLock } = await import(${JSON.stringify(RAW_FILE_LOCK)});
       let waited = false;
       const out = withFileLock(asFileLockTarget(process.argv[1]), { onWait: () => { waited = true; } }, () => 'acquired');
       console.log(JSON.stringify({ out, waited }));`,
      lockPath,
    ]);
    expect(probe.exitCode).toBe(0);
    expect(JSON.parse(probe.stdout.toString('utf8').trim())).toEqual({ out: 'acquired', waited: false });
  });

  it('refuses directory targets with EISDIR for both sync and async APIs', async () => {
    const dir = makeTempDir('file-lock-eisdir-');
    const sub = join(dir, 'is-a-dir');
    mkdirSync(sub);
    const target = asFileLockTarget(sub);

    expect(() => withFileLock(target, undefined, () => 'never')).toThrow(/EISDIR/);
    await expect(withFileLockAsync(target, undefined, async () => 'never')).rejects.toThrow(/EISDIR/);
  });

  it('throws when parent directory is read-only and lock file does not exist', () => {
    if (typeof process.getuid === 'function' && process.getuid() === 0) return;
    const dir = makeTempDir('file-lock-ro-');
    const roDir = join(dir, 'readonly');
    mkdirSync(roDir, { mode: 0o555 });
    const target = asFileLockTarget(join(roDir, 'cannot-create.flock'));
    try {
      expect(() => withFileLock(target, undefined, () => 'never')).toThrow();
    } finally {
      chmodSync(roDir, 0o755);
    }
  });

  it('serializes across processes, invokes onWait, and recovers immediately after SIGKILL', async () => {
    const dir = makeTempDir('file-lock-sigkill-');
    const lockPath = asFileLockTarget(join(dir, 'shared.flock'));

    const holder = Bun.spawn(
      [
        process.execPath,
        '-e',
        `const { asFileLockTarget, withFileLockAsync } = await import(${JSON.stringify(RAW_FILE_LOCK)});
         await withFileLockAsync(asFileLockTarget(process.argv[1]), undefined, async () => {
           process.stdout.write('HELD\\n');
           process.stdin.resume();
           await new Promise(() => {});
         });`,
        lockPath,
      ],
      { stdin: 'pipe', stdout: 'pipe', stderr: 'pipe' },
    );

    try {
      const heldLine = await readUntilNewline(holder.stdout);
      expect(heldLine.trim()).toBe('HELD');

      let waitedCount = 0;
      const waiter = Bun.spawn(
        [
          process.execPath,
          '-e',
          `const { asFileLockTarget, withFileLockAsync } = await import(${JSON.stringify(RAW_FILE_LOCK)});
           await withFileLockAsync(
             asFileLockTarget(process.argv[1]),
             { onWait: () => process.stderr.write('WAIT\\n') },
             async () => { process.stdout.write('ACQUIRED\\n'); },
           );`,
          lockPath,
        ],
        { stdout: 'pipe', stderr: 'pipe' },
      );

      const waitLine = await readUntilNewline(waiter.stderr);
      if (waitLine.trim() === 'WAIT') waitedCount += 1;
      expect(waitedCount).toBe(1);

      holder.kill('SIGKILL');
      await holder.exited;

      const acquiredLine = await readUntilNewline(waiter.stdout);
      expect(acquiredLine.trim()).toBe('ACQUIRED');
      expect(await waiter.exited).toBe(0);
      expect(existsSync(lockPath)).toBe(true);
    } finally {
      if (holder.exitCode === null) holder.kill('SIGKILL');
      await holder.exited;
    }
  });

  it('CLI mode deterministically serializes processes and propagates exit codes and signals', async () => {
    const dir = makeTempDir('file-lock-cli-');
    const lockPath = join(dir, 'cli.flock');
    const logPath = join(dir, 'order.log');
    const readyPath = join(dir, 'holder.ready');
    const releasePath = join(dir, 'holder.release');

    const holder = Bun.spawn(
      [
        process.execPath,
        RAW_FILE_LOCK,
        lockPath,
        '--',
        process.execPath,
        '-e',
        `const { appendFileSync, existsSync, writeFileSync } = require('node:fs');
         const cell = new Int32Array(new SharedArrayBuffer(4));
         appendFileSync(process.argv[1], 'holder-start\\n');
         writeFileSync(process.argv[2], 'ready\\n');
         while (!existsSync(process.argv[3])) Atomics.wait(cell, 0, 0, 5);
         appendFileSync(process.argv[1], 'holder-end\\n');`,
        logPath,
        readyPath,
        releasePath,
      ],
      { stdout: 'pipe', stderr: 'pipe' },
    );

    try {
      const deadline = Date.now() + 5_000;
      while (!existsSync(readyPath)) {
        if (Date.now() > deadline) throw new Error('timed out waiting for CLI holder readiness');
        await Bun.sleep(5);
      }

      const waiter = Bun.spawn(
        [
          process.execPath,
          RAW_FILE_LOCK,
          lockPath,
          '--wait-message',
          'WAITING_FOR_LOCK',
          '--',
          process.execPath,
          '-e',
          `const { appendFileSync } = require('node:fs');
           appendFileSync(process.argv[1], 'waiter-start\\nwaiter-end\\n');`,
          logPath,
        ],
        { stdout: 'pipe', stderr: 'pipe' },
      );

      const waitMsg = await readUntilNewline(waiter.stderr);
      expect(waitMsg.trim()).toBe('WAITING_FOR_LOCK');

      writeFileSync(releasePath, 'go\n');
      expect(await holder.exited).toBe(0);
      expect(await waiter.exited).toBe(0);

      const lines = readFileSync(logPath, 'utf8').trim().split('\n');
      expect(lines).toEqual(['holder-start', 'holder-end', 'waiter-start', 'waiter-end']);
    } finally {
      if (holder.exitCode === null) holder.kill('SIGKILL');
      await holder.exited;
    }

    // Non-zero exit code propagation
    const exitProc = Bun.spawnSync([
      process.execPath,
      RAW_FILE_LOCK,
      lockPath,
      '--',
      process.execPath,
      '-e',
      'process.exit(42)',
    ]);
    expect(exitProc.exitCode).toBe(42);

    // Signal exit code propagation (128 + SIGTERM)
    const sigProc = Bun.spawnSync([
      process.execPath,
      RAW_FILE_LOCK,
      lockPath,
      '--',
      process.execPath,
      '-e',
      'process.kill(process.pid, "SIGTERM")',
    ]);
    expect(sigProc.exitCode).toBe(128 + osConstants.signals.SIGTERM);
  });
});
