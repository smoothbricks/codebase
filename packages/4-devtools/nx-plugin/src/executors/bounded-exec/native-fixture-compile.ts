import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { mkdtemp, open, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createCpuPool } from './cpu-pool.js';
import { readRunMemory } from './host-memory.js';
import { FIXTURE_DIRECTORY_ENV, FIXTURE_STORE_ENV } from './native-test.js';
import { askParentPool, describeGrant } from './parent-grant.js';
import type { InheritedCpuPool } from './pool-environment.js';

const GIB = 1024 * 1024 * 1024;
/** Memory budget per concurrent rustc job during singleflight native-test compilation (8 GiB/job). */
const BYTES_PER_COMPILE_JOB = 8 * GIB;
/** Upper cap on the memory charge reserved for a singleflight crate compilation. */
const MAX_COMPILE_CHARGE_BYTES = 20 * GIB;
/** Share of run memory charged to a crate compilation (keeps two heavy crates from stacking on 32 GiB). */
const COMPILE_MEMORY_SHARE = 0.6;
const LOCK_POLL_MS = 250;

export interface CompileBudget {
  readonly want: number;
  readonly charge: number | null;
}

/**
 * Size a singleflight Rust crate test compilation to both available cores and container memory so
 * large crates (`cowshed-core`, ~9 GiB RSS per lib-test rustc) compile cleanly without OOM-killing
 * a 32 GiB CI container while scaling up on larger hosts.
 */
export function nativeCompileBudget(cores: number, runMemoryBytes: number | null): CompileBudget {
  const safeCores = Math.max(1, cores);
  if (runMemoryBytes === null || !Number.isFinite(runMemoryBytes) || runMemoryBytes <= 0) {
    return { want: Math.min(safeCores, 4), charge: null };
  }
  const byMemory = Math.max(1, Math.floor(runMemoryBytes / BYTES_PER_COMPILE_JOB));
  const want = Math.max(1, Math.min(safeCores, byMemory));
  const charge = Math.min(Math.floor(runMemoryBytes * COMPILE_MEMORY_SHARE), MAX_COMPILE_CHARGE_BYTES);
  return { want, charge: charge > 0 ? charge : null };
}

export interface PrecompileNativeTestOptions {
  readonly cwd: string;
  readonly cargoArgs: readonly string[];
  readonly fixtureCommand: string;
  readonly fixtureTimeoutMs: number;
  readonly storeDir: string;
  readonly inherited: InheritedCpuPool;
  readonly cores: number;
  readonly taskId: string | undefined;
  readonly env: Readonly<NodeJS.ProcessEnv>;
  readonly appendStderr: (chunk: string) => void;
  /** Optional override for tests. */
  readonly runCompile?: (env: Readonly<NodeJS.ProcessEnv>, fixtureDir: string) => Promise<number>;
  /** Optional override for tests. */
  readonly readMemoryBytes?: () => Promise<number | null>;
  /** Optional waiter callback for deterministic tests (replaces LOCK_POLL_MS sleep). */
  readonly waitPoll?: () => Promise<void>;
}

export type PrecompileOutcome =
  | { readonly kind: 'cached' }
  | { readonly kind: 'compiled' }
  | { readonly kind: 'waited' }
  | { readonly kind: 'skipped'; readonly reason: string };

function isPidAlive(pid: number): boolean {
  if (!Number.isSafeInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return error instanceof Error && 'code' in error && error.code === 'EPERM';
  }
}

function precompileKey(poolSocket: string, cwd: string, cargoArgs: readonly string[]): string {
  return createHash('sha256')
    .update(poolSocket)
    .update('\0')
    .update(cwd)
    .update('\0')
    .update(JSON.stringify(cargoArgs))
    .digest('hex')
    .slice(0, 24);
}

async function sleepMs(ms: number): Promise<void> {
  await new Promise<void>((resolve) => {
    setTimeout(resolve, ms);
  });
}

async function runFixtureShell(
  command: string,
  cwd: string,
  env: Readonly<NodeJS.ProcessEnv>,
  timeoutMs: number,
): Promise<number> {
  return new Promise<number>((resolve) => {
    const child = spawn('/bin/sh', ['-c', command], {
      cwd,
      env,
      detached: true,
      stdio: ['ignore', 'ignore', 'inherit'],
    });
    let settled = false;
    const finish = (code: number): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(code);
    };
    const timer = setTimeout(() => {
      if (child.pid !== undefined) {
        try {
          process.kill(-child.pid, 'SIGTERM');
        } catch {
          // Process group already gone.
        }
      }
      finish(124);
    }, timeoutMs);
    child.once('error', () => finish(1));
    child.once('close', (code) => finish(code ?? 1));
  });
}

/**
 * Singleflight per-crate precompilation for sharded `nativeTest` leaves running under an Nx run's
 * `cpu-pool`.
 *
 * Without this coordination, all 16 shards of a heavy crate (`cowshed-core`) enter `cpu-pool`
 * concurrently using their warm ~300 MB test-only peak, pile up on `target/.cargo-lock`, and either
 * starve the compile at 1 token or OOM a 32 GiB container when multiple shards compile beside
 * resident siblings.
 *
 * With singleflight precompilation:
 *  - Waiting siblings hold 0 CPU tokens, 0 memory charge, and 0 child processes until compilation ends.
 *  - Exactly one winner takes a memory-bounded compile grant (`nativeCompileBudget`) from `cpu-pool`,
 *    compiles the crate once into the shared Cargo `build-dir`, and writes a run-scoped `done` stamp.
 *  - Every shard then enters its normal test-phase grant and completes its own `fixtureCommand` in
 *    ~0.2s against the already-compiled `build-dir`.
 */
export async function precompileNativeTestOnce(options: PrecompileNativeTestOptions): Promise<PrecompileOutcome> {
  const dir = join(
    options.storeDir,
    'precompile',
    precompileKey(options.inherited.socket, options.cwd, options.cargoArgs),
  );
  const donePath = join(dir, 'done');
  const lockPath = join(dir, 'lock');

  if (existsSync(donePath)) {
    return { kind: 'cached' };
  }
  mkdirSync(dir, { recursive: true });

  // Acquire the per-(run, cwd, cargoArgs) flight lock asynchronously so waiting siblings hold no tokens or RAM.
  let acquired = false;
  let waited = false;
  while (!acquired) {
    if (existsSync(donePath)) {
      return { kind: waited ? 'waited' : 'cached' };
    }
    try {
      const handle = await open(lockPath, 'wx', 0o600);
      try {
        await handle.writeFile(`${process.pid}\n`, 'utf8');
      } finally {
        await handle.close();
      }
      acquired = true;
    } catch (error) {
      const code = error instanceof Error && 'code' in error ? error.code : undefined;
      if (code !== 'EEXIST') {
        return { kind: 'skipped', reason: `could not open precompile lock: ${String(error)}` };
      }
      waited = true;
      let stale = false;
      try {
        const text = readFileSync(lockPath, 'utf8').trim();
        if (text.length > 0) {
          const holderPid = Number.parseInt(text, 10);
          if (Number.isSafeInteger(holderPid) && !isPidAlive(holderPid)) {
            stale = true;
          }
        }
      } catch {
        // Lock disappeared between open and read; loop and re-check done/lock.
      }
      if (stale) {
        rmSync(lockPath, { force: true });
        continue;
      }
      await (options.waitPoll !== undefined ? options.waitPoll() : sleepMs(LOCK_POLL_MS));
    }
  }

  try {
    if (existsSync(donePath)) {
      return { kind: waited ? 'waited' : 'cached' };
    }

    const memoryBytes =
      options.readMemoryBytes !== undefined
        ? await options.readMemoryBytes()
        : await readRunMemory().then((reading) => (reading.ok ? reading.memory.bytes : null));
    const budget = nativeCompileBudget(options.cores, memoryBytes);
    const asked = Date.now();
    const label =
      options.taskId !== undefined ? `${options.taskId}:precompile` : `native-test:${options.cargoArgs.join(' ')}`;
    const parent = await askParentPool(options.inherited, {
      want: budget.want,
      charge: budget.charge,
      parallelism: null,
      alone: false,
      task: label,
      gated: false,
    });
    for (const said of parent.said) options.appendStderr(said);
    if (parent.refusal !== null) {
      return { kind: 'skipped', reason: `precompile pool refused: ${parent.refusal}` };
    }
    if (parent.grant === null) {
      return { kind: 'skipped', reason: 'precompile parent pool absent' };
    }
    const grant = parent.grant;
    const waitedMs = Date.now() - asked;
    for (const said of describeGrant(grant, {
      waitedMs,
      want: budget.want,
      runner: 'cargo',
      charge: budget.charge,
    })) {
      options.appendStderr(said);
    }

    let subPool: Awaited<ReturnType<typeof createCpuPool>> | null = null;
    let tempFixture: string | null = null;
    try {
      subPool = await createCpuPool(grant.tokens, grant.closed, null);
      if (!subPool.ok) {
        return { kind: 'skipped', reason: `precompile sub-pool failed: ${subPool.error}` };
      }
      tempFixture = await mkdtemp(join(tmpdir(), 'smoo-precompile-'));
      const compileEnv: NodeJS.ProcessEnv = {
        ...options.env,
        ...subPool.pool.environment,
        [FIXTURE_DIRECTORY_ENV]: tempFixture,
        [FIXTURE_STORE_ENV]: options.storeDir,
      };
      delete compileEnv.CARGO_BUILD_JOBS;
      const exitCode =
        options.runCompile !== undefined
          ? await options.runCompile(compileEnv, tempFixture)
          : await runFixtureShell(options.fixtureCommand, options.cwd, compileEnv, options.fixtureTimeoutMs);
      if (exitCode !== 0) {
        return { kind: 'skipped', reason: `precompile exited with status ${exitCode}` };
      }
      const doneTmp = `${donePath}.tmp-${process.pid}`;
      writeFileSync(doneTmp, `${process.pid}\n`, 'utf8');
      renameSync(doneTmp, donePath);
      return { kind: 'compiled' };
    } finally {
      if (subPool?.ok) {
        await subPool.pool.close();
      }
      await grant.release();
      if (tempFixture !== null) {
        await rm(tempFixture, { recursive: true, force: true }).catch(() => {});
      }
    }
  } finally {
    rmSync(lockPath, { force: true });
  }
}
