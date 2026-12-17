import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  chmodSync,
  copyFileSync,
  existsSync,
  linkSync,
  mkdirSync,
  realpathSync,
  renameSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { connect } from 'node:net';
import { basename, dirname, join, resolve } from 'node:path';
import { physicalCores } from '@smoothbricks/exec-schedule/host-cores';

const CPU_POOL_ENV = 'BOUNDED_EXEC_CPU_POOL';
const CPU_TOKENS_ENV = 'BOUNDED_EXEC_CPU_TOKENS';
const CPU_POOL_PROTOCOL_VERSION = 2;
const COLD_GO_MAX_JOBS = 4;
const COLD_GO_PER_JOB_BYTES = 4 * 1024 * 1024 * 1024;
const CONTROL_MS = 5_000;
const HEARTBEAT_MS = 5_000;
const HEARTBEAT_SILENCE_MS = 15_000;
const TTSC_PREPARE_TIMEOUT_MS = 600_000;

export interface TtscPrepareLease {
  readonly tokens: number;
  readonly grantedFromPool: boolean;
  readonly release: () => void;
}

export interface TtscPrepareEntry {
  readonly cwd: string;
  readonly tsconfig: string;
  readonly label?: string;
}

export interface PrepareTtscConfigsOptions {
  readonly workspaceReal: string;
  readonly destCacheDir: string;
  readonly ttscBin: string;
  readonly entries: readonly TtscPrepareEntry[];
  readonly cleanDestPlugins?: boolean;
  readonly stagingCacheDir?: string;
  readonly env?: NodeJS.ProcessEnv;
  readonly taskLabel?: string;
}

export function findWorkspaceRoot(start: string): string {
  let current = start;
  while (true) {
    if (existsSync(join(current, 'nx.json'))) return current;
    const parent = dirname(current);
    if (parent === current) return start;
    current = parent;
  }
}

export function resolveTtscBin(searchDirs: readonly string[]): string {
  for (const base of searchDirs) {
    const candidate = join(base, 'node_modules/.bin/ttsc');
    if (existsSync(candidate)) return candidate;
  }
  return 'ttsc';
}

/**
 * Stamp `<entry>/.last-used` with epoch milliseconds so `cache-ttsc-plugins`'s
 * job-end `prune_ttsc_plugins` keeps live plugin binaries on ephemeral runners
 * even when `ttsc prepare` or Nx cache assembly reuses them without rebuilding.
 */
export function touchPreparedPluginLastUsed(pluginDir: string, nowMs: number = Date.now()): void {
  if (!existsSync(pluginDir)) return;
  try {
    writeFileSync(join(pluginDir, '.last-used'), `${String(nowMs)}\n`);
  } catch {
    // Best-effort cache metadata; never fail a build on a read-only cache mount.
  }
}

function parsePositiveInt(raw: string | undefined): number | null {
  if (raw === undefined || !/^[1-9]\d*$/.test(raw)) return null;
  const parsed = Number(raw);
  return Number.isSafeInteger(parsed) && parsed >= 1 ? parsed : null;
}

function defaultUnpooledGomaxprocs(env: Readonly<NodeJS.ProcessEnv>): number {
  const explicit = parsePositiveInt(env.GOMAXPROCS);
  if (explicit !== null) return explicit;
  return Math.max(1, Math.min(COLD_GO_MAX_JOBS, physicalCores()));
}

interface ParsedPoolFrame {
  readonly validJson: boolean;
  readonly ok?: boolean;
  readonly lease?: string;
  readonly progress?: number;
  readonly server?: number;
  readonly tokens?: number;
  readonly error?: string;
  readonly shutdown?: boolean;
}

function parsePoolFrame(line: string): ParsedPoolFrame {
  let ok: boolean | undefined;
  let lease: string | undefined;
  let progress: number | undefined;
  let server: number | undefined;
  let tokens: number | undefined;
  let error: string | undefined;
  let shutdown: boolean | undefined;
  try {
    JSON.parse(line, (key, value: unknown) => {
      if (key === 'ok' && typeof value === 'boolean') ok = value;
      else if (key === 'lease' && typeof value === 'string') lease = value;
      else if (key === 'progress' && typeof value === 'number') progress = value;
      else if (key === 'server' && typeof value === 'number') server = value;
      else if (key === 'tokens' && typeof value === 'number') tokens = value;
      else if (key === 'error' && typeof value === 'string') error = value;
      else if (key === 'shutdown' && typeof value === 'boolean') shutdown = value;
      return value;
    });
  } catch {
    return { validJson: false };
  }
  return { validJson: true, ok, lease, progress, server, tokens, error, shutdown };
}

/**
 * Lease `go-compile` CPU tokens, memory (`4 GiB/job`, `<= 4` jobs), and workspace-scoped
 * `ttsc-plugins` lock exclusivity from the enclosing Nx run's `BOUNDED_EXEC_CPU_POOL`.
 *
 * Lock-blocked sibling `ttsc-plugin-hosts` tasks wait in the pool at 0 CPU and 0 RAM (allowing
 * unrelated Rust and Bun tasks behind them to backfill), then hit the warm shared staging cache
 * immediately once the active builder finishes. When no pool is inherited (or its socket is gone),
 * runs locally with `GOMAXPROCS` capped to `<= 4`.
 */
export function acquireTtscPrepareLease(
  workspaceReal: string,
  env: Readonly<NodeJS.ProcessEnv> = process.env,
  taskLabel = 'ttsc-plugin-hosts',
  lockScope?: string,
): Promise<TtscPrepareLease> {
  const socketPath = env[CPU_POOL_ENV];
  const poolTokens = parsePositiveInt(env[CPU_TOKENS_ENV]);
  if (socketPath === undefined || socketPath.length === 0 || socketPath.includes('\0') || poolTokens === null) {
    return Promise.resolve({
      tokens: defaultUnpooledGomaxprocs(env),
      grantedFromPool: false,
      release: () => {},
    });
  }

  const explicitGo = parsePositiveInt(env.GOMAXPROCS);
  const want = Math.max(1, Math.min(poolTokens, COLD_GO_MAX_JOBS, explicitGo ?? COLD_GO_MAX_JOBS));
  const workspaceHash = createHash('sha256').update(workspaceReal).digest('hex');
  const lockId = lockScope ? `ttsc-plugins:${workspaceHash}:${lockScope}` : `ttsc-plugins:${workspaceHash}`;
  const nxTask =
    env.NX_TASK_TARGET_PROJECT && env.NX_TASK_TARGET_TARGET
      ? `${env.NX_TASK_TARGET_PROJECT}:${env.NX_TASK_TARGET_TARGET}`
      : taskLabel;
  const payload = `${JSON.stringify({
    op: 'cpu-pool',
    version: CPU_POOL_PROTOCOL_VERSION,
    want,
    memory: { kind: 'affine', baseBytes: 0, perJobBytes: COLD_GO_PER_JOB_BYTES },
    lockIds: [lockId],
    task: nxTask.slice(0, 256),
  })}\n`;

  // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: connect/write is bounded by CONTROL_MS (5s) and queued heartbeats by HEARTBEAT_SILENCE_MS (15s) via armTimer()
  return new Promise<TtscPrepareLease>((resolveLease, rejectLease) => {
    // eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: connect/write is bounded by CONTROL_MS (5s) and queued heartbeats by HEARTBEAT_SILENCE_MS (15s) via armTimer()
    const socket = connect(socketPath);
    let phase: 'connecting' | 'waiting' | 'granted' | 'done' = 'connecting';
    let buffered = '';
    let lastSequence = 0;
    let lastActivityAt = performance.now();
    let lastLookedAt = lastActivityAt;
    let timer: NodeJS.Timeout | undefined;

    const cleanupSignals = (): void => {
      process.removeListener('SIGINT', onSigint);
      process.removeListener('SIGTERM', onSigterm);
      process.removeListener('SIGHUP', onSighup);
    };
    const release = (): void => {
      if (phase === 'done') return;
      phase = 'done';
      clearTimeout(timer);
      cleanupSignals();
      socket.destroy();
    };
    const onSignal = (sig: NodeJS.Signals): void => {
      release();
      process.kill(process.pid, sig);
    };
    const onSigint = (): void => onSignal('SIGINT');
    const onSigterm = (): void => onSignal('SIGTERM');
    const onSighup = (): void => onSignal('SIGHUP');

    const fail = (message: string): void => {
      if (phase === 'done' || phase === 'granted') return;
      release();
      rejectLease(new Error(message));
    };

    const fallbackAbsent = (reason: string): void => {
      if (phase === 'done' || phase === 'granted') return;
      release();
      process.stderr.write(`cowshed: cpu-pool parent pool absent (${reason}); running ttsc prepare with local cap\n`);
      resolveLease({
        tokens: defaultUnpooledGomaxprocs(env),
        grantedFromPool: false,
        release: () => {},
      });
    };

    const armTimer = (): void => {
      clearTimeout(timer);
      if (phase !== 'connecting' && phase !== 'waiting') return;
      const now = performance.now();
      if (phase === 'waiting' && now - lastLookedAt > HEARTBEAT_SILENCE_MS + HEARTBEAT_MS) {
        // Event loop was stalled on a loaded host; allow one more heartbeat window before judging silence.
        lastActivityAt = now - (HEARTBEAT_SILENCE_MS - HEARTBEAT_MS);
      }
      lastLookedAt = now;
      const boundMs = phase === 'connecting' ? CONTROL_MS : HEARTBEAT_SILENCE_MS;
      const remaining = Math.max(0, lastActivityAt + boundMs - now);
      timer = setTimeout(() => {
        const checkNow = performance.now();
        if (phase === 'waiting' && checkNow - lastLookedAt > HEARTBEAT_SILENCE_MS + HEARTBEAT_MS) {
          armTimer();
          return;
        }
        if (checkNow >= lastActivityAt + boundMs) {
          fail(
            phase === 'connecting'
              ? `ttsc-host-prepare: timed out after ${String(CONTROL_MS)}ms connecting to CPU pool at ${socketPath}`
              : `ttsc-host-prepare: CPU pool at ${socketPath} went silent for ${String(HEARTBEAT_SILENCE_MS)}ms while queued`,
          );
          return;
        }
        armTimer();
      }, remaining);
      timer.unref();
    };

    armTimer();

    socket.on('connect', () => {
      if (phase !== 'connecting') return;
      socket.write(payload, (err) => {
        if (err) {
          fail(`ttsc-host-prepare: failed writing request to CPU pool at ${socketPath}: ${err.message}`);
          return;
        }
        if (phase === 'connecting') {
          phase = 'waiting';
          lastActivityAt = performance.now();
          lastLookedAt = lastActivityAt;
          armTimer();
        }
      });
    });

    socket.on('data', (chunk: Buffer) => {
      if (phase === 'done' || phase === 'granted') return;
      const now = performance.now();
      lastLookedAt = now;
      buffered += chunk.toString('utf8');
      for (let nl = buffered.indexOf('\n'); nl !== -1; nl = buffered.indexOf('\n')) {
        const line = buffered.slice(0, nl).trim();
        buffered = buffered.slice(nl + 1);
        if (line.length === 0) continue;
        const frame = parsePoolFrame(line);
        if (!frame.validJson) {
          fail(`ttsc-host-prepare: malformed JSON from CPU pool at ${socketPath}: ${line}`);
          return;
        }
        if (frame.ok === true && frame.shutdown === true) {
          fallbackAbsent('pool announced shutdown');
          return;
        }
        if (frame.ok === true && frame.lease === 'queued') {
          phase = 'waiting';
          lastActivityAt = performance.now();
          armTimer();
          continue;
        }
        if (frame.ok === true && typeof frame.progress === 'number') {
          if (Number.isSafeInteger(frame.progress) && frame.progress > lastSequence) {
            lastSequence = frame.progress;
            phase = 'waiting';
            lastActivityAt = performance.now();
            armTimer();
          }
          continue;
        }
        if (frame.ok === false) {
          fail(`ttsc-host-prepare: CPU pool at ${socketPath} refused lease: ${frame.error ?? line}`);
          return;
        }
        if (
          frame.ok === true &&
          frame.lease === 'granted' &&
          typeof frame.tokens === 'number' &&
          Number.isSafeInteger(frame.tokens) &&
          frame.tokens >= 1 &&
          frame.tokens <= want
        ) {
          phase = 'granted';
          clearTimeout(timer);
          process.on('SIGINT', onSigint);
          process.on('SIGTERM', onSigterm);
          process.on('SIGHUP', onSighup);
          resolveLease({
            tokens: frame.tokens,
            grantedFromPool: true,
            release,
          });
          return;
        }
        fail(`ttsc-host-prepare: unexpected answer from CPU pool at ${socketPath}: ${line}`);
        return;
      }
    });

    socket.on('error', (err: NodeJS.ErrnoException) => {
      if (phase === 'connecting' && (err.code === 'ENOENT' || err.code === 'ECONNREFUSED')) {
        fallbackAbsent(err.code);
        return;
      }
      fail(`ttsc-host-prepare: CPU pool socket error at ${socketPath}: ${err.message}`);
    });

    socket.on('close', () => {
      if (phase === 'connecting' || phase === 'waiting') {
        fail(`ttsc-host-prepare: CPU pool at ${socketPath} closed connection before granting lease`);
      }
    });
  });
}

/**
 * Atomically link (or copy on cross-device mounts) a compiled plugin binary from `srcBin`
 * into `dstBin` so Nx archives a regular file inode without duplicating disk blocks.
 */
export function publishPreparedPluginBinary(srcBin: string, dstBin: string): void {
  const srcDir = dirname(srcBin);
  if (basename(dirname(srcDir)) === 'plugins' && /^[0-9a-f]{32}$/.test(basename(srcDir))) {
    touchPreparedPluginLastUsed(srcDir);
  }
  const dstDir = dirname(dstBin);
  mkdirSync(dstDir, { recursive: true });
  const tmpBin = join(dstDir, `.plugin.${String(process.pid)}.${Math.random().toString(36).slice(2)}`);
  try {
    linkSync(srcBin, tmpBin);
  } catch {
    copyFileSync(srcBin, tmpBin);
    chmodSync(tmpBin, 0o755);
  }
  try {
    renameSync(tmpBin, dstBin);
  } catch (err) {
    rmSync(tmpBin, { force: true });
    throw err;
  }
}

/**
 * Run `ttsc prepare -p <tsconfig>` for one entry into `stagingCacheDir` under `gomaxprocs`,
 * forwarding `ttsc`'s output and returning every prepared `<32-hex>/<bin>` -> absolute path.
 */
export function runSingleTtscPrepare(
  ttscBin: string,
  entry: TtscPrepareEntry,
  stagingCacheDir: string,
  gomaxprocs: number,
  baseEnv: Readonly<NodeJS.ProcessEnv> = process.env,
): Map<string, string> {
  const prepared = spawnSync(ttscBin, ['prepare', '-p', entry.tsconfig], {
    cwd: entry.cwd,
    env: {
      ...baseEnv,
      TTSC_CACHE_DIR: stagingCacheDir,
      GOMAXPROCS: String(gomaxprocs),
    },
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'inherit'],
    timeout: TTSC_PREPARE_TIMEOUT_MS,
  });
  if (prepared.stdout) {
    process.stdout.write(prepared.stdout);
  }
  if (prepared.error) {
    throw prepared.error;
  }
  if (prepared.status !== 0) {
    const targetDesc = entry.label ?? `-p ${entry.tsconfig} in ${entry.cwd}`;
    throw new Error(`ttsc prepare ${targetDesc} exited ${String(prepared.status ?? prepared.signal)}`);
  }
  const binaries = new Map<string, string>();
  for (const rawLine of (prepared.stdout ?? '').split('\n')) {
    const line = rawLine.trim();
    if (!line.startsWith('ttsc: prepared ')) continue;
    const reportedPath = line.slice('ttsc: prepared '.length).trim();
    const absBin = resolve(entry.cwd, reportedPath);
    const hashDir = basename(dirname(absBin));
    const binName = basename(absBin);
    if (!/^[0-9a-f]{32}$/.test(hashDir) || !existsSync(absBin)) {
      throw new Error(`ttsc prepare reported unexpected binary path: ${reportedPath} (resolved ${absBin})`);
    }
    touchPreparedPluginLastUsed(dirname(absBin));
    binaries.set(`${hashDir}/${binName}`, absBin);
  }
  return binaries;
}

/**
 * Budgeted, cross-package-deduplicated `ttsc` plugin-host preparation:
 * 1. Leases `go-compile` CPU/RAM tokens + workspace `ttsc-plugins` exclusivity from `BOUNDED_EXEC_CPU_POOL`.
 * 2. Compiles/reuses hosts in the shared checkout staging cache (`<workspaceReal>/.cache/ttsc-plugins`).
 * 3. Publishes only this package's discovered `plugins/<hash>/plugin` binaries into `destCacheDir`.
 */
export async function prepareTtscConfigsIntoCache(options: PrepareTtscConfigsOptions): Promise<string[]> {
  const env = options.env ?? process.env;
  const destCacheDir = resolve(options.destCacheDir);
  const defaultStaging = join(options.workspaceReal, '.cache', 'ttsc-plugins');
  let stagingCacheDir = resolve(options.stagingCacheDir ?? defaultStaging);
  try {
    mkdirSync(join(stagingCacheDir, 'plugins'), { recursive: true });
  } catch {
    stagingCacheDir = destCacheDir;
  }

  if (options.cleanDestPlugins !== false && resolve(stagingCacheDir) !== destCacheDir) {
    rmSync(join(destCacheDir, 'plugins'), { recursive: true, force: true });
  }
  mkdirSync(join(destCacheDir, 'plugins'), { recursive: true });
  mkdirSync(join(stagingCacheDir, 'plugins'), { recursive: true });

  const sameCache = realpathSync(stagingCacheDir) === realpathSync(destCacheDir);
  const lease = await acquireTtscPrepareLease(options.workspaceReal, env, options.taskLabel);
  const collected = new Map<string, string>();
  try {
    for (const entry of options.entries) {
      const built = runSingleTtscPrepare(options.ttscBin, entry, stagingCacheDir, lease.tokens, env);
      for (const [relKey, srcBin] of built) {
        collected.set(relKey, srcBin);
      }
    }
    const published: string[] = [];
    for (const [relKey, srcBin] of [...collected.entries()].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) {
      const dstBin = join(destCacheDir, 'plugins', relKey);
      if (!sameCache) {
        publishPreparedPluginBinary(srcBin, dstBin);
      }
      published.push(dstBin);
    }
    return published;
  } finally {
    lease.release();
  }
}
