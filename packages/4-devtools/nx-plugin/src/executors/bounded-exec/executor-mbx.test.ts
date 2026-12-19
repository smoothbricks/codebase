import { describe, expect, it } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import { mkdir, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { createConnection, createServer, type Socket } from 'node:net';
import { join } from 'node:path';
import { FAKE_BUN_INVOKED, FAKE_BUN_RAN, fakeBun } from '../../__tests__/fake-bun.js';
import { onProgressClock } from '../../__tests__/progress-clock.js';
import { standInReservations } from '../../__tests__/stand-in-mbx-reservations.js';
import { BOUNDED_TEST_IDLE_TIMEOUT_MS } from '../../bounded-test-policy.js';
import { ownedSocketDirectory } from '../../testing.js';
import {
  BUDGET_PROBE,
  captureWrite,
  createWorkspace,
  exists,
  fakePool,
  inheritedFrom,
  leaseAt,
  lentCount,
  nextestWant,
  readToEnd,
  registerBoundedExecHooks,
  scriptedVolume,
  withPool,
  workspaces,
} from './__tests__/executor-helpers.js';
import { TEST_GATE_ENV, TEST_GATE_SERVED_ENV } from './case-gate.js';
import { createCpuPool, takeParentCpuTokens } from './cpu-pool.js';
import { endpointCapabilities } from './endpoint-life.js';
import {
  type BoundedExecResult,
  createProcessTreeKiller,
  resolveCowshedExecutable,
  runBoundedExec,
} from './executor.js';
import { MBX_QUEUE_POLL_MS } from './mbx-queue.js';
import { MBX_AGING_MS_ENV, RESERVATIONS_ENV, RESERVATIONS_UNSERVED_ENV } from './mbx-reservations.js';
import { deriveCargoLockIds, resolveCargoDirectories } from './native-fixture-compile.js';
import { readLastPeak } from './peak-charge.js';
import { CPU_POOL_ENV, readInheritedCpuPool } from './pool-environment.js';
import { CPU_TOKENS_ENV } from './runner-sizing.js';
import { isClosedTestResult, TEST_RESULTS_FILE } from './test-results.js';
import { readRecord, VERDICT_FILE, writeRecord } from './verdict.js';

describe('@smoothbricks/nx-plugin:bounded-exec (mbx and pools)', () => {
  registerBoundedExecHooks();

  it("names the run's own jobserver fifo to its command, never one the target's env names", async () => {
    const workspace = await createWorkspace();
    const injected = '-j --jobserver-auth=fifo:/injected';
    const command = `node -e "console.log(JSON.stringify([process.env.CARGO_MAKEFLAGS, process.env.MAKEFLAGS, process.env.${CPU_POOL_ENV}]))"`;
    const result = await withPool(2, (pool) =>
      runBoundedExec(
        {
          command,
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          env: { CARGO_MAKEFLAGS: injected, MAKEFLAGS: injected, MFLAGS: injected },
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
        inheritedFrom(pool),
      ),
    );
    expect(result.success).toBe(true);
    for (const name of ['CARGO_MAKEFLAGS', 'MAKEFLAGS', 'MFLAGS']) {
      expect(result.terminalOutput).toContain(
        `cowshed: ${name} in the target's env is ignored: the CPU budget sets it`,
      );
    }
    // Cargo and make both read the fifo beside the sub-pool's socket that this run serves its descendants.
    expect(result.terminalOutput).toMatch(
      /^\["-j --jobserver-auth=fifo:(\/\S+)\/j","-j --jobserver-auth=fifo:\1\/j","\1\/p\.sock"\]$/m,
    );
    expect(result.terminalOutput).not.toContain('/injected');
  });

  it('says nothing and runs as asked when it inherits no pool', async () => {
    const workspace = await createWorkspace();

    const result = await runBoundedExec(
      { command: 'node -e "console.log(\'ran\')"', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toBe('ran\n');
  });

  it("hears an mbx cargo leaf's grant and release stream", async () => {
    const workspace = await createWorkspace();
    // One shell mapping check; the pure table owns hold counts and clock policy.
    const bin = join(workspace.root, 'stand-in-mbx');
    await mkdir(bin);
    await writeFile(
      join(bin, 'mbx'),
      '#!/bin/sh\nif [ "$1" = stats ]; then printf \'{"version":2,"scheduler":{"activity":[]}}\\n\'; exit; fi\nexit 97\n',
      { mode: 0o755 },
    );
    await writeFile(join(bin, 'cargo'), '#!/bin/sh\neval "printf ggrr >&$MBX_GRANT_FD"\nprintf "ran\\n"\n', {
      mode: 0o755,
    });
    const saved = {
      PATH: process.env.PATH,
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      MBX_SCHEDULER_TESTS: process.env.MBX_SCHEDULER_TESTS,
    };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env.MBX_SCHEDULER_TESTS = '1';
    try {
      const result = await runBoundedExec(
        {
          command: 'cargo nextest run',
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );

      expect(result.success, result.terminalOutput).toBe(true);
      expect(result.terminalOutput).toContain('ran\n');
      expect(result.terminalOutput).toMatch(/cowshed: mbx cargo granted elapsed=\d+ms\n/);
      expect(result.terminalOutput).not.toContain('Bad file descriptor');
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
    }
  });

  it("reserves a run's leaves over one connection to its mbx endpoint, starting no mbx process, each on its grant", async () => {
    // fs_usage on 2026-11-01: each leaf's `mbx reserve` and the worker that held its lease, two mbx execs per Nx task,
    // made 1.15M filesystem operations in 3 s, almost all dynamic loading, and kept the host's vnode table recycling.
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-mbx');
    await mkdir(bin);
    const invoked = join(workspace.root, 'mbx-invoked');
    await writeFile(join(bin, 'mbx'), `#!/bin/sh\nprintf '%s\\n' "$*" >> '${invoked}'\nexit 97\n`, { mode: 0o755 });
    await writeFile(
      join(bin, 'stryker'),
      '#!/bin/sh\nprintf "stryker %s tokens=%s cpus=%s nested=%s\\n" "$*" "$BOUNDED_EXEC_CPU_TOKENS" "$MBX_RESERVE_CPUS" "$MBX_SCHED_DISABLE"\n',
      { mode: 0o755 },
    );
    const endpoint = await standInReservations(() => 2);
    const saved = {
      PATH: process.env.PATH,
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
    };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = endpoint.socket;
    try {
      const leaves = 3;
      const results = await Promise.all(
        Array.from({ length: leaves }, () =>
          runBoundedExec(
            { command: 'stryker run --concurrency=6', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
            workspace.context,
            createProcessTreeKiller(),
            null,
          ),
        ),
      );

      for (const result of results) {
        expect(result.success, result.terminalOutput).toBe(true);
        expect(result.terminalOutput).toContain('cowshed: mbx reserve wait start cpus=6 priority=low\n');
        expect(result.terminalOutput).toMatch(/cowshed: mbx reserve granted elapsed=\d+ms priority=low\n/);
        // Granted 2 of the 6 it asked for, it runs on 2, and mbx work inside runs under that grant.
        expect(result.terminalOutput).toContain('stryker run --concurrency=2 tokens=2 cpus=2 nested=1\n');
        expect(result.terminalOutput).toContain('cowshed: mbx reserve running cpus=2 asked=6\n');
      }
      expect(await readdir(workspace.root)).not.toContain('mbx-invoked');
      expect(endpoint.connections()).toBe(1);
      expect(endpoint.reserves.map(({ cpus, priority }) => ({ cpus, priority }))).toEqual(
        Array.from({ length: leaves }, () => ({ cpus: 6, priority: 'low' })),
      );
      await endpoint.released(leaves);
      const byId = (left: number, right: number) => left - right;
      expect([...endpoint.releases].sort(byId)).toEqual(endpoint.reserves.map(({ id }) => id).sort(byId));
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await endpoint.close();
    }
  });

  it('bounds child compiler and runtime concurrency to the granted cores on a reserved process leaf under mbx', async () => {
    const workspace = await createWorkspace();
    const endpoint = await standInReservations((heard) => Math.min(heard.cpus, 2));
    const saved = {
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
    };
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = endpoint.socket;
    const probe =
      'printf "tokens=%s reserve=%s disable=%s dir=[%s] cargo=%s go=%s rayon=%s tokio=%s rust=%s nextest=%s\\n" ' +
      '"$BOUNDED_EXEC_CPU_TOKENS" "$MBX_RESERVE_CPUS" "$MBX_SCHED_DISABLE" "$MBX_SCHED_DIR" ' +
      '"$CARGO_BUILD_JOBS" "$GOMAXPROCS" "$RAYON_NUM_THREADS" "$TOKIO_WORKER_THREADS" "$RUST_TEST_THREADS" "$NEXTEST_TEST_THREADS"';
    try {
      const single = await runBoundedExec(
        { command: probe, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );
      expect(single.success, single.terminalOutput).toBe(true);
      expect(single.terminalOutput).toContain(
        'tokens=1 reserve=1 disable=1 dir=[] cargo=1 go=1 rayon=1 tokio=1 rust=1 nextest=1\n',
      );

      const multi = await runBoundedExec(
        { command: probe, parallelism: 4, env: { GOMAXPROCS: '1' }, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );
      expect(multi.success, multi.terminalOutput).toBe(true);
      expect(multi.terminalOutput).toContain(
        'tokens=2 reserve=2 disable=1 dir=[] cargo=2 go=1 rayon=2 tokio=2 rust=2 nextest=2\n',
      );
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await endpoint.close();
    }
  });

  //#region smoo/cowshed!n/a-minimum-for-a-whole-suite
  const runWallFloorLeaf = async (agingMs: number | null) => {
    // 600 tests of 1 s each, asking for 6 cores, idleTimeoutMs = 180 s:
    // - liveness alone: on 1 thread a test finishes every 1 s <= 180 s, so liveness = 1.
    // - LPT wall on full ask (6 threads): 600 / 6 * 1 s = 100 s.
    // - with aging_ms = 30 s, target wall = 100 s + 30 s = 130 s.
    // - walls on 4, 5, 6 threads are 150 s, 120 s, 100 s -> fewest within 130 s is 5.
    // - without aging_ms, no wall floor applies -> min = 1 (omitted on the request).
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-stryker');
    await mkdir(bin);
    await writeFile(join(bin, 'stryker'), '#!/bin/sh\necho ran\n', { mode: 0o755 });
    const directory = join(workspace.root, 'record');
    await mkdir(directory);
    const lines = Array.from({ length: 600 }, (_, i) => JSON.stringify({ id: `suite::t-${i}`, durationMs: 1_000 }));
    await writeFile(join(directory, TEST_RESULTS_FILE), `${lines.join('\n')}\n`);
    const endpoint = await standInReservations(
      (heard) => heard.cpus,
      agingMs === null ? { gates: true } : { gates: true, agingMs },
    );
    const probed = await new Promise<string>((resolve, reject) => {
      const client = createConnection(endpoint.socket);
      client.setEncoding('utf8');
      let reply = '';
      client.on('connect', () => client.write('{"type":"capabilities"}\n'));
      client.on('data', (chunk: string) => {
        reply += chunk;
        const end = reply.indexOf('\n');
        if (end !== -1) {
          client.destroy();
          resolve(reply.slice(0, end));
        }
      });
      client.on('error', reject);
    });
    const capabilities = endpointCapabilities(probed);
    const saved = {
      PATH: process.env.PATH,
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
      [MBX_AGING_MS_ENV]: process.env[MBX_AGING_MS_ENV],
    };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = endpoint.socket;
    if (capabilities.agingMs !== null) process.env[MBX_AGING_MS_ENV] = String(capabilities.agingMs);
    else delete process.env[MBX_AGING_MS_ENV];
    try {
      const result = await runBoundedExec(
        { command: 'stryker run --concurrency=6', idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS, killAfterMs: 0 },
        { ...workspace.context, record: { task: { id: 'app:test', hash: null }, directory } },
        createProcessTreeKiller(),
        null,
      );
      await endpoint.released(1);
      return {
        result,
        reserves: endpoint.reserves.map(({ cpus, priority, min }) => ({ cpus, priority, min })),
      };
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await endpoint.close();
    }
  };

  it('floors a whole-suite leaf minimum so its LPT wall stays within one aging bound of its full ask', async () => {
    const { result, reserves } = await runWallFloorLeaf(30_000);
    expect(result.success, result.terminalOutput).toBe(true);
    expect(result.terminalOutput).toContain('cowshed: mbx reserve wait start cpus=6 min=5 priority=low\n');
    expect(reserves).toEqual([{ cpus: 6, priority: 'low', min: 5 }]);
  });

  it('names no wall-floor minimum when the endpoint omits the aging bound', async () => {
    const { result, reserves } = await runWallFloorLeaf(null);
    expect(result.success, result.terminalOutput).toBe(true);
    expect(result.terminalOutput).toContain('cowshed: mbx reserve wait start cpus=6 priority=low\n');
    expect(reserves).toEqual([{ cpus: 6, priority: 'low', min: null }]);
  });
  //#endregion smoo/cowshed!n/a-minimum-for-a-whole-suite

  it('sends job_id beside job_started_ms only for an interactive leaf with MBX_SCHEDULER_JOB_ID set', async () => {
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-bin');
    await mkdir(bin);
    await writeFile(join(bin, 'stryker'), '#!/bin/sh\necho ok\n', { mode: 0o755 });
    const endpoint = await standInReservations(() => 2);
    const saved = {
      PATH: process.env.PATH,
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      MBX_SCHEDULER_PRIORITY: process.env.MBX_SCHEDULER_PRIORITY,
      MBX_SCHEDULER_JOB_STARTED_MS: process.env.MBX_SCHEDULER_JOB_STARTED_MS,
      MBX_SCHEDULER_JOB_ID: process.env.MBX_SCHEDULER_JOB_ID,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
    };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = endpoint.socket;
    const jobId = 'job-0198f2c0b7e34dc795f17b238b331c80-7';
    try {
      for (const leaf of [
        { priority: 'interactive', started: '1700000000000', jobId },
        { priority: 'interactive', started: '1700000000000', jobId: '' },
        { priority: 'normal', started: '1700000000000', jobId },
      ]) {
        process.env.MBX_SCHEDULER_PRIORITY = leaf.priority;
        process.env.MBX_SCHEDULER_JOB_STARTED_MS = leaf.started;
        process.env.MBX_SCHEDULER_JOB_ID = leaf.jobId;
        const result = await runBoundedExec(
          { command: 'stryker run --concurrency=4', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
          workspace.context,
          createProcessTreeKiller(),
          null,
        );
        expect(result.success, result.terminalOutput).toBe(true);
      }
      await endpoint.released(3);
      expect(
        endpoint.reserves.map(({ priority, job_started_ms, job_id }) => ({ priority, job_started_ms, job_id })),
      ).toEqual([
        { priority: 'interactive', job_started_ms: 1_700_000_000_000, job_id: jobId },
        { priority: 'interactive', job_started_ms: 1_700_000_000_000, job_id: null },
        { priority: 'normal', job_started_ms: null, job_id: null },
      ]);
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await endpoint.close();
    }
  });
  //#region smoo/cowshed!n/a-case-starts-on-a-core
  /**
   * A prebuilt nextest leaf that asks for six cores and is granted one. Its stand-in runner prints its thread count
   * and, where it is named a gate, takes two cases through it as mbx's shim does: the second arrives while the first
   * still holds the grant's one core.
   */
  const gatedNextest = async (served: boolean) => {
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-cargo');
    await mkdir(bin);
    const endpoint = await standInReservations(() => 1);
    const cases = join(bin, 'cases.cjs');
    await writeFile(
      cases,
      `const { createConnection } = require('node:net');
const arrive = (test) => new Promise((resolve, reject) => {
  const client = createConnection(process.env.${TEST_GATE_ENV});
  client.setEncoding('utf8');
  client.on('connect', () => client.write(JSON.stringify({ binary: 'pkg::bin', test }) + '\\n'));
  client.on('data', (line) => { console.log('ran ' + test + ' on ' + line.trim()); resolve(client); });
  client.on('error', reject);
});
(async () => {
  const first = await arrive('a');
  const second = await arrive('b');
  second.destroy();
  first.destroy();
})();
`,
    );
    await writeFile(
      join(bin, 'cargo'),
      `#!/bin/sh\nprintf 'cargo threads=%s\\n' "$NEXTEST_TEST_THREADS"\nif [ -n "$${TEST_GATE_ENV}" ]; then exec '${process.execPath}' '${cases}'; fi\n`,
      { mode: 0o755 },
    );
    const saved = {
      PATH: process.env.PATH,
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
      [TEST_GATE_SERVED_ENV]: process.env[TEST_GATE_SERVED_ENV],
    };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = endpoint.socket;
    if (served) process.env[TEST_GATE_SERVED_ENV] = '1';
    else delete process.env[TEST_GATE_SERVED_ENV];
    try {
      const result = await runBoundedExec(
        {
          command: 'cargo nextest run --binaries-metadata m.json --test-threads=6',
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          killAfterMs: 0,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );
      if (served) await endpoint.released(2);
      return { result, reserves: endpoint.reserves.map(({ cpus, priority, name }) => ({ cpus, priority, name })) };
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await endpoint.close();
    }
  };

  it("starts a gated nextest leaf on every thread of its ask and each case on a core: the grant's, or one reserved for that case", async () => {
    const { result, reserves } = await gatedNextest(true);
    expect(result.success, result.terminalOutput).toBe(true);
    expect(result.terminalOutput).toContain('cowshed: mbx reserve running cpus=1 asked=6\n');
    expect(result.terminalOutput).toContain('cargo threads=6\n');
    expect(result.terminalOutput).toContain('ran a on go\n');
    expect(result.terminalOutput).toContain('ran b on go\n');
    expect(result.terminalOutput).toMatch(
      /cowshed: mbx reserve cases own=1 lent=1 queued=0 running_at_end=0 lent_core_s=0 waited_case_s=0\n/,
    );
    expect(reserves).toEqual([
      { cpus: 6, priority: 'low', name: null },
      { cpus: 1, priority: 'low', name: 'nextest:pkg::bin::b' },
    ]);
  });

  it('records a gated case still waiting when its leaf ends at the no-progress bound as never started, beside the case that ran', async () => {
    // A land gate's leaf of 2026-11-21: one core, one case on it past the bound, fifteen waiting for a pool core that a
    // full pool never granted; the teardown then handed the freed core to a waiting case, recorded as a 0.1 s run.
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-cargo');
    await mkdir(bin);
    // The leaf's own request is granted one core; a case's request waits, as a full pool keeps it.
    const endpoint = await standInReservations((heard) => (heard.name === null ? 1 : null));
    const cases = join(bin, 'cases.cjs');
    await writeFile(
      cases,
      `const { createConnection } = require('node:net');
const started = Date.now();
const event = (value) => process.stdout.write(JSON.stringify(value) + '\\n');
const arrive = (test, ran) => {
  event({ type: 'test', event: 'started', name: 'pkg::bin$' + test });
  const client = createConnection(process.env.${TEST_GATE_ENV});
  client.setEncoding('utf8');
  client.on('connect', () => client.write(JSON.stringify({ binary: 'pkg::bin', test }) + '\\n'));
  client.on('data', (line) => {
    console.error('ran ' + test + ' on ' + line.trim());
    ran();
  });
  client.on('error', () => {});
};
process.on('SIGTERM', () => {
  const exec_time = (Date.now() - started) / 1000;
  event({ type: 'test', event: 'failed', name: 'pkg::bin$held', exec_time });
  event({ type: 'test', event: 'failed', name: 'pkg::bin$queued', exec_time });
  process.exit(1);
});
// The queued case arrives once the held one runs, and nothing but the leaf's bound ends either: their open
// connections keep this process waiting.
arrive('held', () => arrive('queued', () => {}));
`,
    );
    await writeFile(join(bin, 'cargo'), `#!/bin/sh\nexec '${process.execPath}' '${cases}'\n`, { mode: 0o755 });
    const saved = {
      PATH: process.env.PATH,
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
      [TEST_GATE_SERVED_ENV]: process.env[TEST_GATE_SERVED_ENV],
    };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = endpoint.socket;
    process.env[TEST_GATE_SERVED_ENV] = '1';
    const directory = join(workspace.root, 'record');
    try {
      const result = await runBoundedExec(
        {
          command: 'cargo nextest run --binaries-metadata m.json --message-format libtest-json-plus',
          idleTimeoutMs: 1_500,
          killAfterMs: 2_000,
        },
        { ...workspace.context, record: { task: { id: 'app:test', hash: null }, directory } },
        createProcessTreeKiller(),
        null,
      );
      expect(result.success, result.terminalOutput).toBe(false);
      expect(result.terminalOutput).toContain('ran held on go');
      expect(result.terminalOutput).not.toContain('ran queued on go');
      expect(result.terminalOutput).toMatch(/cowshed: mbx reserve cases own=1 lent=0 queued=1 running_at_end=1 /);
      const verdict = (await readRecord(directory))?.verdict;
      expect(verdict?.outcome).toBe('wedged');
      if (verdict?.outcome !== 'wedged') throw new Error(`the run is not wedged: ${JSON.stringify(verdict)}`);
      expect(verdict.idleMs).toBe(1_500);
      const results = (await readFile(join(directory, TEST_RESULTS_FILE), 'utf8'))
        .split('\n')
        .filter((line) => line !== '')
        .map((line): unknown => JSON.parse(line))
        .filter(isClosedTestResult);
      const held = results.find((row) => row.id === 'pkg::bin::held');
      const queued = results.find((row) => row.id === 'pkg::bin::queued');
      expect(held?.status).toBe('fail');
      expect(held?.durationMs).toBeNumber();
      expect(held?.waitMs).toBeUndefined();
      expect(queued?.status).toBe('fail');
      expect(queued?.durationMs, JSON.stringify(results)).toBeNull();
      expect(queued?.waitMs, JSON.stringify(results)).toBeNumber();
      expect(queued?.waitMs, JSON.stringify(results)).toBeGreaterThan(0);
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await endpoint.close();
    }
  });
  it("sizes a nextest leaf to its grant where its run's mbx gates no cases, and names it no gate", async () => {
    const { result, reserves } = await gatedNextest(false);
    expect(result.success, result.terminalOutput).toBe(true);
    expect(result.terminalOutput).toContain('cargo threads=1\n');
    expect(result.terminalOutput).not.toContain('mbx reserve cases');
    expect(reserves).toEqual([{ cpus: 6, priority: 'low', name: null }]);
  });

  it("starts a second case of a nextest leaf granted one of its run pool's eight tokens on a lent token once its siblings release theirs", async () => {
    // A held job's Nx run on 2026-11-19: one host suite was granted 1 of the run pool's 8 tokens beside its siblings,
    // which took 4, 2 and 1, and ran its cases one at a time to its end, long after they had released theirs.
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-cargo');
    await mkdir(bin);
    const cases = join(bin, 'cases.cjs');
    // The second case arrives when the first holds the grant's one token, and the first ends only once the second ran.
    await writeFile(
      cases,
      `const { createConnection } = require('node:net');
const arrive = (test) => new Promise((resolve, reject) => {
  const client = createConnection(process.env.${TEST_GATE_ENV});
  client.setEncoding('utf8');
  client.on('connect', () => client.write(JSON.stringify({ binary: 'pkg::bin', test }) + '\\n'));
  client.on('data', (line) => { console.log('ran ' + test + ' on ' + line.trim()); resolve(client); });
  client.on('error', reject);
});
(async () => {
  const first = await arrive('a');
  const second = await arrive('b');
  second.destroy();
  first.destroy();
})();
`,
    );
    await writeFile(
      join(bin, 'cargo'),
      `#!/bin/sh\nprintf 'cargo threads=%s\\n' "$NEXTEST_TEST_THREADS"\nif [ -n "$${TEST_GATE_ENV}" ]; then exec '${process.execPath}' '${cases}'; fi\n`,
      { mode: 0o755 },
    );
    const saved = { PATH: process.env.PATH, [TEST_GATE_SERVED_ENV]: process.env[TEST_GATE_SERVED_ENV] };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env[TEST_GATE_SERVED_ENV] = '1';
    try {
      const result = await withPool(nextestWant, async (pool) => {
        const parent = inheritedFrom(pool);
        const siblings: { release: () => void }[] = [];
        for (const want of [4, 2, 1]) {
          const sibling = await takeParentCpuTokens(parent, want, null);
          if (!sibling.granted) throw new Error(`the pool refused a sibling ${want} tokens: ${sibling.reason}`);
          siblings.push(sibling);
        }
        // The siblings end once the leaf's first case runs: from then on seven of the pool's eight tokens are free.
        process.stdout.write = captureWrite([], (text) => {
          if (text.includes('ran a on go')) for (const sibling of siblings) sibling.release();
        });
        return runBoundedExec(
          {
            command: `cargo nextest run --binaries-metadata m.json --test-threads=${nextestWant}`,
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
            killAfterMs: 0,
          },
          workspace.context,
          createProcessTreeKiller(),
          null,
          parent,
        );
      });
      expect(result.success, result.terminalOutput).toBe(true);
      expect(result.terminalOutput).toMatch(
        /cowshed: cpu-pool wait done elapsed=\d+ms status=ok tokens=1\/8 runner=nextest/,
      );
      expect(result.terminalOutput).toContain(`cargo threads=${nextestWant}\n`);
      expect(result.terminalOutput).toContain('ran a on go\n');
      expect(result.terminalOutput).toContain('ran b on go\n');
      expect(result.terminalOutput).toMatch(
        /cowshed: cpu-pool cases own=1 lent=1 queued=0 running_at_end=0 lent_core_s=0 waited_case_s=\d+\n/,
      );
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
    }
  });

  it('tells its pool that its cases ask for themselves, and each case request the work its leaf has left', async () => {
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-cargo');
    await mkdir(bin);
    const cases = join(bin, 'cases.cjs');
    await writeFile(
      cases,
      `const { createConnection } = require('node:net');
const arrive = (test) => new Promise((resolve, reject) => {
  const client = createConnection(process.env.${TEST_GATE_ENV});
  client.setEncoding('utf8');
  client.on('connect', () => client.write(JSON.stringify({ binary: 'pkg::bin', test }) + '\\n'));
  client.on('data', () => resolve(client));
  client.on('error', reject);
});
(async () => {
  const first = await arrive('a');
  const second = await arrive('b');
  second.destroy();
  first.destroy();
})();
`,
    );
    await writeFile(join(bin, 'cargo'), `#!/bin/sh\nexec '${process.execPath}' '${cases}'\n`, { mode: 0o755 });
    const saved = { PATH: process.env.PATH, [TEST_GATE_SERVED_ENV]: process.env[TEST_GATE_SERVED_ENV] };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env[TEST_GATE_SERVED_ENV] = '1';
    const pool = await fakePool();
    try {
      const result = await runBoundedExec(
        {
          command: `cargo nextest run --binaries-metadata m.json --test-threads=${nextestWant}`,
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          killAfterMs: 0,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
        pool.inherited,
      );
      expect(result.success, result.terminalOutput).toBe(true);
      expect(pool.requests).toMatchObject([
        { op: 'cpu-pool', want: nextestWant, gated: true },
        { op: 'cpu-pool', want: 1, lend: true, left: 0, task: 'nextest:pkg::bin::b' },
      ]);
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await pool.close();
    }
  });
  //#endregion smoo/cowshed!n/a-case-starts-on-a-core
  it.each([
    [
      'its run published why its endpoint did not start',
      'mbx reservations ended with status 1: mbx: reservations need scheduler.enabled',
      "the run's endpoint did not start (mbx reservations ended with status 1: mbx: reservations need scheduler.enabled)",
    ],
    [
      'its run published nothing',
      undefined,
      `the run published neither an endpoint nor why it has none (${RESERVATIONS_UNSERVED_ENV} is unset too)`,
    ],
  ] as const)('refuses a reserved leaf whose run serves no endpoint, naming why: %s', async (_case, unserved, why) => {
    const workspace = await createWorkspace();
    const saved = {
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
      [RESERVATIONS_UNSERVED_ENV]: process.env[RESERVATIONS_UNSERVED_ENV],
    };
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    delete process.env[RESERVATIONS_ENV];
    if (unserved === undefined) delete process.env[RESERVATIONS_UNSERVED_ENV];
    else process.env[RESERVATIONS_UNSERVED_ENV] = unserved;
    try {
      const result = await runBoundedExec(
        { command: 'touch ran.marker', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );

      expect(result.success).toBe(false);
      expect(result.terminalOutput).toContain(`and ${RESERVATIONS_ENV} names none: ${why}`);
      expect(existsSync(join(workspace.root, 'ran.marker'))).toBe(false);
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
    }
  });

  it("ends a reserved leaf whose run's endpoint is gone with a verdict naming the refused reservation", async () => {
    // A long-lived Nx client once forked a later run's leaves with an earlier run's endpoint, closed with that run
    // (patches/README.md, "A task's environment lives for one run"); each leaf was ended with SIGTERM, recorded as a
    // bare `failed` with no test, and said it was "killed by SIGTERM" as if from outside.
    const workspace = await createWorkspace();
    // A socket path short enough to bind, in an owned directory that is already gone, as a closed run's endpoint is.
    const gone = await ownedSocketDirectory('mbx-r-gone-', 'r.sock');
    await rm(gone, { recursive: true });
    const socket = join(gone, 'r.sock');
    const directory = join(workspace.root, 'record');
    const saved = {
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
    };
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = socket;
    try {
      const result = await runBoundedExec(
        { command: 'touch ran.marker', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        { ...workspace.context, record: { task: { id: 'app:test', hash: null }, directory } },
        createProcessTreeKiller(),
        null,
      );

      expect(result.success).toBe(false);
      expect(existsSync(join(workspace.root, 'ran.marker'))).toBe(false);
      expect((await readRecord(directory))?.verdict).toMatchObject({
        outcome: 'operational',
        tests: [],
        cause: { kind: 'reservation-refused', endpoint: socket, errno: 'ENOENT' },
      });
      expect(result.terminalOutput).toContain(
        'Command was ended by bounded-exec because mbx did not grant the reservation: ',
      );
      expect(result.terminalOutput).not.toContain('was killed by');
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
    }
  });
  /**
   * A prebuilt nextest leaf whose run's stand-in endpoint records what it was asked for, and whether the fixture had
   * run by then, and grants all it was asked for.
   */
  const reservedNextest = async (fixtureCommand: string, unitsCommand: string | null, fixtureTimeoutMs: number) => {
    const workspace = await createWorkspace();
    const bin = join(workspace.root, 'stand-in-cargo');
    await mkdir(bin);
    const reservations: { cpus: number; fixtureRan: boolean }[] = [];
    const endpoint = await standInReservations((heard) => {
      reservations.push({ cpus: heard.cpus, fixtureRan: existsSync(join(workspace.root, 'fixture-ran')) });
      return heard.cpus;
    });
    await writeFile(join(bin, 'cargo'), '#!/bin/sh\nprintf "cargo %s threads=%s\\n" "$*" "$NEXTEST_TEST_THREADS"\n', {
      mode: 0o755,
    });
    const saved = {
      PATH: process.env.PATH,
      MBX_SCHEDULER: process.env.MBX_SCHEDULER,
      MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
      [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
    };
    process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    process.env[RESERVATIONS_ENV] = endpoint.socket;
    try {
      const result = await runBoundedExec(
        {
          command: 'cargo nextest run --binaries-metadata m.json --test-threads=6',
          fixtureCommand,
          fixtureTimeoutMs,
          ...(unitsCommand === null ? {} : { unitsCommand }),
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          killAfterMs: 0,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );
      return { result, reservation: reservations[0] ?? null };
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      await endpoint.close();
    }
  };

  //#region smoo/cowshed!n/build-precedes-reservation
  it('builds a reserved leaf’s fixture before it reserves, then asks for no more cores than it has units', async () => {
    // A prebuilt nextest piece knows its tests only once its fixture has written the test build's metadata; reserved
    // for every core it can use, a piece of two slow tests held the idle rest of its grant for its whole run.
    const { result, reservation } = await reservedNextest(
      'printf built > fixture-ran; echo fixture-said',
      "printf 'crate a\\ncrate b\\n'",
      BOUNDED_TEST_IDLE_TIMEOUT_MS,
    );

    expect(result.success, result.terminalOutput).toBe(true);
    expect(reservation).toEqual({ cpus: 2, fixtureRan: true });
    // The fixture's own output still reaches the run's; only the units are counted.
    expect(result.terminalOutput).toContain('fixture-said\n');
    const granted = /cowshed: mbx reserve running cpus=(\d+) asked=2\n/.exec(result.terminalOutput)?.[1];
    expect(granted).toBeDefined();
    expect(result.terminalOutput).toContain(`--test-threads=${granted} threads=${granted}\n`);
  });

  it('ends a fixture that hangs before its leaf reserves on the fixture’s own ceiling', async () => {
    // No grant arrives while the fixture runs, so only a ceiling started at spawn can end it.
    const { result, reservation } = await reservedNextest(
      'node -e "process.stdin.resume()"',
      "printf 'crate a\\n'",
      150,
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('Fixture command timed out after');
    expect(result.terminalOutput).toContain('fixtureTimeoutMs=150');
    expect(reservation).toBeNull();
  });

  it('builds the fixture of a reserved leaf that counts no units before it reserves', async () => {
    const { result, reservation } = await reservedNextest(
      'printf built > fixture-ran',
      null,
      BOUNDED_TEST_IDLE_TIMEOUT_MS,
    );

    expect(result.success, result.terminalOutput).toBe(true);
    expect(reservation).toMatchObject({ fixtureRan: true });
  });

  it('holds no grant while a reserved leaf’s fixture waits', async () => {
    // A fixture waiting on Cargo's build-directory lock under a grant held the cores the lock's holder waited for.
    const { result, reservation } = await reservedNextest('node -e "process.stdin.resume()"', null, 150);

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('Fixture command timed out after');
    expect(reservation).toBeNull();
  });
  //#endregion smoo/cowshed!n/build-precedes-reservation

  it('fails a reserved leaf whose units cannot be counted, reserving nothing', async () => {
    const { result, reservation } = await reservedNextest(
      'printf built > fixture-ran',
      'echo cannot-list >&2; exit 4',
      BOUNDED_TEST_IDLE_TIMEOUT_MS,
    );

    expect(result.success).toBe(false);
    expect(result.terminalOutput).toContain('cannot-list');
    expect(result.terminalOutput).toContain(
      'Fixture command exited with status 4: { printf built > fixture-ran; } >&2 && echo cannot-list',
    );
    expect(reservation).toBeNull();
  });

  it.each([
    ['Vitest', 'vitest', 'vitest run', '--maxWorkers'],
    ['Go test', 'go', 'go test ./...', '-p='],
  ] as const)(
    'runs a %s leaf under mbx uncapped: no reservation, its own default workers',
    async (_runner, program, command, sizing) => {
      // On 2026-10-31 a downstream gate's `bun vitest run` leaves each reserved 17 of 18 cores (Vitest's default, one
      // worker per core but one), and a gate's `go test ./... -p="$(nproc)"` leaf 18 (Go's default, one package per core).
      // mbx's ordered admission held every reservation queued behind them while the pool drained.
      const workspace = await createWorkspace();
      const bin = join(workspace.root, 'stand-in-mbx');
      await mkdir(bin);
      const invoked = join(workspace.root, 'mbx-invoked');
      await writeFile(join(bin, 'mbx'), `#!/bin/sh\nprintf '%s\\n' "$*" >> '${invoked}'\nexit 97\n`, { mode: 0o755 });
      await writeFile(join(bin, program), `#!/bin/sh\nprintf "${program} %s\\n" "$*"\n`, { mode: 0o755 });
      const endpoint = await standInReservations(() => 1);
      const saved = {
        PATH: process.env.PATH,
        MBX_SCHEDULER: process.env.MBX_SCHEDULER,
        MBX_CACHE_DIR: process.env.MBX_CACHE_DIR,
        NX_PARALLEL: process.env.NX_PARALLEL,
        [RESERVATIONS_ENV]: process.env[RESERVATIONS_ENV],
      };
      process.env.PATH = `${bin}:${saved.PATH ?? ''}`;
      process.env.MBX_SCHEDULER = '1';
      process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
      process.env.NX_PARALLEL = '18';
      process.env[RESERVATIONS_ENV] = endpoint.socket;
      try {
        const result = await runBoundedExec(
          { command, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
          workspace.context,
          createProcessTreeKiller(),
          null,
        );

        expect(result.success, result.terminalOutput).toBe(true);
        expect(result.terminalOutput).toContain(`${program} `);
        expect(result.terminalOutput).not.toContain(sizing);
        expect(result.terminalOutput).not.toContain('mbx reserve');
        expect(await readdir(workspace.root)).not.toContain('mbx-invoked');
        expect(endpoint.reserves).toEqual([]);
      } finally {
        for (const [name, value] of Object.entries(saved)) {
          if (value === undefined) delete process.env[name];
          else process.env[name] = value;
        }
        await endpoint.close();
      }
    },
  );

  it('does not charge admission wait in either in-place nextest chain leg', async () => {
    const workspace = await createWorkspace();
    const directory = await ownedSocketDirectory('admission-chain-', 'control.sock');
    const endpoint = join(directory, 'control.sock');
    const sockets = new Set<Socket>();
    const server = createServer((socket) => {
      sockets.add(socket);
      socket.on('close', () => sockets.delete(socket));
      socket.on('error', () => socket.destroy());
    });
    server.listen(endpoint);
    await once(server, 'listening');
    const bin = join(workspace.root, 'stand-in-cargo');
    await mkdir(bin);
    await writeFile(join(bin, 'cargo'), '#!/bin/sh\nexec node queued-runner.js\n', { mode: 0o755 });
    // The plugin's helper names this checkout's target directory; the stand-in answers as it does.
    await writeFile(join(bin, 'smoo-nx-nextest-binaries'), '#!/bin/sh\necho "$PWD/target"\n', { mode: 0o755 });
    await workspace.write(
      'queued-runner.js',
      [
        "const { connect } = require('node:net');",
        "const { writeSync } = require('node:fs');",
        "const socket = connect(process.env.ADMISSION_SOCKET, () => console.log('queued-for-admission'));",
        "socket.once('data', () => {",
        "  writeSync(Number(process.env.MBX_GRANT_FD), 'gr');",
        "  console.log('ran');",
        '  socket.end();',
        '});',
        "socket.on('error', error => { throw error; });",
      ].join('\n'),
    );
    const saved = { MBX_SCHEDULER: process.env.MBX_SCHEDULER, MBX_CACHE_DIR: process.env.MBX_CACHE_DIR };
    process.env.MBX_SCHEDULER = '1';
    process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
    let snapshots = 0;
    try {
      const { result, movedMs } = await onProgressClock(
        (chunk) => {
          if (!chunk.includes('queued-for-admission')) return false;
          // Admission is released only after the injected clock crosses the idle bound.
          queueMicrotask(() =>
            queueMicrotask(() => {
              for (const socket of sockets) if (!socket.destroyed) socket.write('admit');
            }),
          );
          return true;
        },
        2 * BOUNDED_TEST_IDLE_TIMEOUT_MS,
        () =>
          runBoundedExec(
            {
              command: `cargo --frozen nextest run --target-dir-remap "$(${bin}/smoo-nx-nextest-binaries target-dir)" && cargo --frozen nextest run --run-ignored only`,
              idleTimeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
              killAfterMs: 0,
              env: { PATH: `${bin}:${process.env.PATH ?? ''}`, MBX_SCHEDULER_TESTS: '1', ADMISSION_SOCKET: endpoint },
            },
            workspace.context,
            createProcessTreeKiller(),
            null,
            null,
            undefined,
            null,
            {
              // This fixture advances the executor's idle clock, not an external control-plane read.
              now: () => 0,
              probe: async (file, args) => {
                expect(file).toBe('mbx');
                expect(args).toEqual(['stats', '--scheduler', '--json', '--activity']);
                snapshots += 1;
                return {
                  status: 'exited',
                  code: 0,
                  stdout: '{"version":2,"scheduler":{"activity":[]}}',
                  stderr: '',
                };
              },
              lineages: async (pids) => {
                throw new Error(`empty activity must not read native lineages: ${pids.join(',')}`);
              },
            },
          ),
      );
      expect(snapshots).toBeGreaterThan(0);
      expect(result.success, result.terminalOutput).toBe(true);
      expect(result.terminalOutput.match(/ran\n/g)).toHaveLength(2);
      expect(movedMs).toBe(4 * BOUNDED_TEST_IDLE_TIMEOUT_MS);
      expect(result.terminalOutput).not.toContain('Command made no progress');
    } finally {
      for (const [name, value] of Object.entries(saved)) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await rm(directory, { recursive: true, force: true });
    }
  });

  it.each(['queued', 'failed', 'admitted', 'fresh'] as const)(
    'maps public admission observations into a %s run, and a failed snapshot kills nothing',
    async (mode) => {
      const workspace = await createWorkspace();
      const directory = await ownedSocketDirectory('admission-observer-', 'control.sock');
      const endpoint = join(directory, 'control.sock');
      const sockets = new Set<Socket>();
      let release: string | null = null;
      const send = (message: string): void => {
        release = message;
        for (const socket of sockets) socket.write(message);
      };
      const server = createServer((socket) => {
        sockets.add(socket);
        socket.on('close', () => sockets.delete(socket));
        socket.on('error', () => socket.destroy());
        if (release !== null) socket.write(release);
      });
      server.listen(endpoint);
      await once(server, 'listening');
      const bin = join(workspace.root, 'observer-cargo');
      await mkdir(bin);
      await writeFile(join(bin, 'cargo'), '#!/bin/sh\nexec node observer-runner.js\n', { mode: 0o755 });
      await workspace.write(
        'observer-runner.js',
        [
          "const { connect } = require('node:net');",
          "const { writeSync } = require('node:fs');",
          'const socket = connect(process.env.ADMISSION_SOCKET, () => {',
          "  if (process.env.OBSERVER_MODE === 'fresh') {",
          "    writeSync(Number(process.env.MBX_GRANT_FD), 'g');",
          "    console.log('advance-idle');",
          '  }',
          '});',
          "socket.on('data', message => {",
          "  if (message.toString() === 'admit') writeSync(Number(process.env.MBX_GRANT_FD), 'g');",
          "  else if (message.toString() === 'exit') process.exit(7);",
          "  else if (message.toString() === 'pass') process.exit(0);",
          "  else console.log('advance-poll');",
          '});',
          "socket.on('error', error => { throw error; });",
        ].join('\n'),
      );
      const saved = { MBX_SCHEDULER: process.env.MBX_SCHEDULER, MBX_CACHE_DIR: process.env.MBX_CACHE_DIR };
      process.env.MBX_SCHEDULER = '1';
      process.env.MBX_CACHE_DIR = join(workspace.root, 'mbx-cache');
      const firstSnapshot = Promise.withResolvers<void>();
      let snapshots = 0;
      let running: Promise<BoundedExecResult> | null = null;
      const recordDirectory = join(workspace.root, 'record');
      try {
        const { result } = await onProgressClock(
          (chunk) => {
            if (chunk.includes('queue position=4')) {
              send(mode === 'failed' ? 'observe' : mode === 'admitted' ? 'admit' : 'exit');
            }
            if (mode === 'admitted' && chunk.includes('mbx cargo granted')) send('exit');
            // A failed snapshot leaves the command running: it finishes on its own, here successfully.
            if (mode === 'failed' && chunk.includes('mbx admission snapshot failed')) send('pass');
            if (mode === 'fresh' && chunk.includes('advance-idle')) {
              // Idle expires with the first poll in flight: it must drain it, then request a fresh snapshot.
              queueMicrotask(() => queueMicrotask(() => firstSnapshot.resolve()));
              return true;
            }
            return mode === 'failed' && chunk.includes('advance-poll');
          },
          mode === 'fresh' ? 200 : MBX_QUEUE_POLL_MS,
          () => {
            running = runBoundedExec(
              {
                command: 'cargo nextest run',
                idleTimeoutMs: 100,
                killAfterMs: 0,
                env: {
                  PATH: `${bin}:${process.env.PATH ?? ''}`,
                  MBX_SCHEDULER_TESTS: '1',
                  ADMISSION_SOCKET: endpoint,
                  OBSERVER_MODE: mode,
                },
              },
              { ...workspace.context, record: { task: { id: 'app:test', hash: null }, directory: recordDirectory } },
              createProcessTreeKiller(),
              null,
              null,
              undefined,
              null,
              {
                now: () => 0,
                probe: async (file, args) => {
                  expect(file).toBe('mbx');
                  expect(args).toEqual(['stats', '--scheduler', '--json', '--activity']);
                  snapshots += 1;
                  if (mode === 'fresh' && snapshots === 1) {
                    await firstSnapshot.promise;
                    return {
                      status: 'exited',
                      code: 0,
                      stdout: '{"version":2,"scheduler":{"activity":[]}}',
                      stderr: '',
                    };
                  }
                  if (mode === 'failed' && snapshots > 1) {
                    return { status: 'exited', code: 2, stdout: '', stderr: 'snapshot unavailable' };
                  }
                  return {
                    status: 'exited',
                    code: 0,
                    stderr: '',
                    stdout:
                      '{"version":2,"scheduler":{"activity":[{"kind":"waiter","live":true,"pid":77,"ticket":31,"queue_position":4}]}}',
                  };
                },
                lineages: async (pids) => {
                  const rootPid = pids[0];
                  if (rootPid === undefined) throw new Error('a native lineage read must name its task root');
                  return [
                    { pid: rootPid, ppid: 1, pgid: rootPid, zombie: false },
                    { pid: 77, ppid: rootPid, pgid: rootPid, zombie: false },
                  ];
                },
              },
            );
            return running;
          },
        );
        // A host that cannot answer a snapshot in time (a stalled process table) says so and withholds the admission
        // credit; it ends nothing, so the command's own exit decides the run.
        expect(result.success, result.terminalOutput).toBe(mode === 'failed');
        const verdict = (await readRecord(recordDirectory))?.verdict;
        expect(verdict?.outcome).toBe(mode === 'queued' ? 'queued' : mode === 'failed' ? 'passed' : 'failed');
        if (verdict?.outcome === 'queued') {
          expect(verdict.requests).toEqual([{ pid: 77, ticket: 31, queuePosition: 4 }]);
          expect(verdict.waitedMs).toBeGreaterThanOrEqual(0);
        }
        expect(snapshots).toBeGreaterThanOrEqual(mode === 'failed' || mode === 'fresh' ? 2 : 1);
        expect(result.terminalOutput).not.toContain('Command made no progress');
        if (mode === 'failed') {
          expect(result.terminalOutput).toContain('mbx admission snapshot failed: mbx stats');
          expect(result.terminalOutput).toContain('earns no idle credit');
        }
        if (mode === 'admitted' || mode === 'fresh') expect(result.terminalOutput).toContain('mbx cargo granted');
      } finally {
        firstSnapshot.resolve();
        send('exit');
        try {
          await running;
        } finally {
          for (const socket of sockets) socket.destroy();
          await new Promise<void>((resolve) => server.close(() => resolve()));
          await rm(directory, { recursive: true, force: true });
          for (const [name, value] of Object.entries(saved)) {
            if (value === undefined) delete process.env[name];
            else process.env[name] = value;
          }
        }
      }
    },
  );
  it('resolves the cowshed a run uses, in full precedence order', () => {
    const root = '/workspace';
    // The executor never chdirs, so an empty PATH component names its actual spawn cwd,
    // deliberately not the workspace root: the two directories differ on purpose here.
    const cwd = '/elsewhere';
    // Every level present at once, removed one at a time from the top: each step must fall
    // to exactly the next level, so the order itself is the assertion, not each level alone.
    const everywhere = new Set([
      '/opt/bin/cowshed',
      '/elsewhere/cowshed',
      '/workspace/packages/6-platform/cowshed/bin/cowshed',
      '/workspace/packages/cowshed/bin/cowshed',
      '/workspace/node_modules/@smoothbricks/cowshed/bin/cowshed',
    ]);
    const present = (path: string) => everywhere.has(path);
    const select = (named?: string, inherited?: string, pathValue?: string) =>
      resolveCowshedExecutable(root, named, inherited, pathValue, cwd, present);

    // 1. A target-named executable wins, made absolute against the workspace root.
    expect(select('bin/cowshed', '/valid/bin/cowshed', '/opt/bin')).toBe('/workspace/bin/cowshed');
    // 2. An explicit inherited executable outranks PATH and the workspace launcher — the
    //    precedence createHostCommands always had — and keeps the coordinate the parent
    //    gave it: absolute verbatim, relative untouched for spawn's own resolution,
    //    never retargeted to the workspace root.
    expect(select(undefined, '/valid/bin/cowshed', '/opt/bin')).toBe('/valid/bin/cowshed');
    expect(select(undefined, 'bin/cowshed', '/opt/bin')).toBe('bin/cowshed');
    // 3. An installed cowshed on PATH wins (undefined: the bare name spawn already finds it).
    expect(select(undefined, undefined, '/opt/bin')).toBeUndefined();
    // 3b. An empty PATH component (the leading ':' below) names the current directory, as
    //     POSIX spawn resolution does — here the executor's cwd, not the workspace root:
    //     a cowshed in the cwd is installed too, and one merely in the root is not.
    expect(select(undefined, undefined, ':/usr/bin')).toBeUndefined();
    everywhere.delete('/elsewhere/cowshed');
    everywhere.add('/workspace/cowshed');
    expect(select(undefined, undefined, ':/usr/bin')).toBe('/workspace/packages/6-platform/cowshed/bin/cowshed');
    everywhere.delete('/workspace/cowshed');
    // 4. Only when PATH provides none does the workspace's own launcher answer (layered first, then flat).
    expect(select(undefined, undefined, '/usr/bin')).toBe('/workspace/packages/6-platform/cowshed/bin/cowshed');
    everywhere.delete('/workspace/packages/6-platform/cowshed/bin/cowshed');
    expect(select(undefined, undefined, '/usr/bin')).toBe('/workspace/packages/cowshed/bin/cowshed');
    // 5. A linked workspace's launcher answers when the workspace has none of its own.
    everywhere.delete('/workspace/packages/cowshed/bin/cowshed');
    expect(select(undefined, undefined, '/usr/bin')).toBe('/workspace/node_modules/@smoothbricks/cowshed/bin/cowshed');
    // 6. No cowshed anywhere keeps the bare name, so the spawn failure names the missing tool.
    everywhere.clear();
    expect(select(undefined, undefined, '/usr/bin')).toBeUndefined();
    expect(select(undefined, undefined, undefined)).toBeUndefined();
  });

  it('sizes a runner to the grant its parent pool lent', async () => {
    const workspace = await createWorkspace();
    const lent = lentCount(nextestWant, 3);

    const result = await withPool(3, (pool) =>
      runBoundedExec(
        {
          command: 'node -e "console.log(\'tokens=\' + process.env.BOUNDED_EXEC_CPU_TOKENS)" # nextest run',
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          parallelism: 8,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
        inheritedFrom(pool),
      ),
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain(`tokens=${lent}\n`);
    expect(result.terminalOutput).toMatch(
      new RegExp(
        `^cowshed: cpu-pool wait done elapsed=\\d+ms status=ok tokens=${lent}/${nextestWant} runner=nextest memory=none$`,
        'm',
      ),
    );
  });

  it('lends a runner no more than it asks for', async () => {
    const workspace = await createWorkspace();
    const lent = lentCount(2, 16);

    const result = await withPool(16, (pool) =>
      runBoundedExec(
        {
          command: 'node -e "console.log(\'threads=\' + process.env.NEXTEST_TEST_THREADS)" # nextest run',
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          parallelism: 2,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
        inheritedFrom(pool),
      ),
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain(`threads=${lent}\n`);
    expect(result.terminalOutput).toContain(`status=ok tokens=${lent}/2 runner=nextest`);
  });

  it('records the grant its parent pool lent', async () => {
    const workspace = await createWorkspace();
    const directory = join(workspace.root, 'borrowed');
    const lent = lentCount(nextestWant, 3);

    const result = await withPool(3, (pool) =>
      runBoundedExec(
        { command: 'node -e "0" # nextest run', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS, parallelism: 8 },
        { ...workspace.context, record: { task: { id: 'app:test', hash: null }, directory } },
        createProcessTreeKiller(),
        null,
        inheritedFrom(pool),
      ),
    );

    expect(result.success).toBe(true);
    const record: unknown = JSON.parse(await readFile(join(directory, VERDICT_FILE), 'utf8'));
    expect(record).toHaveProperty('cpu', { tokens: lent, want: nextestWant, waitedMs: expect.any(Number) });
  });

  it('sizes a runner to the memory its recorded peak needs at the parallelism it is lent, not at the parallelism that peak was measured under', async () => {
    // Vitest's peak was measured when it ran on one worker (4 bytes); lent more workers it holds more, in proportion.
    const workspace = await createWorkspace();
    const directory = join(workspace.root, 'scaled');
    await mkdir(directory, { recursive: true });
    await writeRecord(directory, {
      task: 'app:test',
      hash: null,
      verdict: { outcome: 'passed' },
      cpu: { tokens: 1, want: nextestWant, waitedMs: 0 },
      peakBytes: 4,
    });

    // The run has 8 tokens and 10 bytes: 4 bytes a worker leaves room for two.
    const result = await withPool(
      8,
      (pool) =>
        runBoundedExec(
          {
            command: 'node -e "console.log(\'tokens=\' + process.env.BOUNDED_EXEC_CPU_TOKENS)" # nextest run',
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
            parallelism: 8,
          },
          { ...workspace.context, record: { task: { id: 'app:test', hash: null }, directory } },
          createProcessTreeKiller(),
          null,
          inheritedFrom(pool),
        ),
      10,
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('tokens=2\n');
    expect(result.terminalOutput).toContain(`status=ok tokens=2/${nextestWant} runner=nextest memory=4 charged=8`);
  });

  describe('exclusive quiet-tail execution', () => {
    it('asks the parent CPU pool for alone=true on the first run when exclusive is set', async () => {
      const workspace = await createWorkspace();
      const pool = await fakePool();
      try {
        const result = await runBoundedExec(
          {
            command: 'echo quiet-bench',
            exclusive: true,
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          },
          {
            ...workspace.context,
            record: { task: { id: 'app:bench', hash: null }, directory: join(workspace.root, 'bench') },
          },
          createProcessTreeKiller(),
          null,
          pool.inherited,
        );
        expect(result.success).toBe(true);
        expect(result.terminalOutput).toContain('quiet-bench');
        expect(pool.requests.map((request) => request.alone)).toEqual([true]);
      } finally {
        await pool.close();
      }
    });
  });

  describe('a command the kernel killed', () => {
    const task = { id: 'app:test', hash: null };

    it('runs once more, alone in its pool, and says so', async () => {
      const workspace = await createWorkspace();
      const marker = join(workspace.root, 'killed-once');
      const pool = await fakePool();
      try {
        const result = await runBoundedExec(
          {
            command: `if [ -e '${marker}' ]; then echo second; else : > '${marker}'; kill -9 $$; fi`,
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          },
          { ...workspace.context, record: { task, directory: join(workspace.root, 'oom') } },
          createProcessTreeKiller(),
          null,
          pool.inherited,
        );
        expect(result.success).toBe(true);
        expect(result.terminalOutput).toContain('second');
        expect(result.terminalOutput).toContain('the kernel killed the command for memory');
        expect(pool.requests.map((request) => request.alone)).toEqual([undefined, true]);
      } finally {
        await pool.close();
      }
    });

    it('is read from a 137 that no signal of the executor caused, which a shell reports for a killed child', async () => {
      const workspace = await createWorkspace();
      const marker = join(workspace.root, 'exited-137');
      const pool = await fakePool();
      try {
        const result = await runBoundedExec(
          {
            command: `if [ -e '${marker}' ]; then echo second; else : > '${marker}'; exit 137; fi`,
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          },
          { ...workspace.context, record: { task, directory: join(workspace.root, 'oom') } },
          createProcessTreeKiller(),
          null,
          pool.inherited,
        );
        expect(result.success).toBe(true);
        expect(pool.requests.map((request) => request.alone)).toEqual([undefined, true]);
      } finally {
        await pool.close();
      }
    });

    it("is not run again when this executor's own bound killed it, or it failed in its own way", async () => {
      const workspace = await createWorkspace();
      const pool = await fakePool();
      try {
        const expired = await runBoundedExec(
          {
            command: 'node -e "process.on(\'SIGTERM\', () => {}); setInterval(() => {}, 1000)"',
            timeoutMs: 50,
            killAfterMs: 0,
          },
          { ...workspace.context, record: { task, directory: join(workspace.root, 'expired') } },
          createProcessTreeKiller(),
          null,
          pool.inherited,
        );
        expect(expired.success).toBe(false);
        expect(expired.terminalOutput).not.toContain('the kernel killed the command for memory');
        const failed = await runBoundedExec(
          { command: 'exit 3', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
          { ...workspace.context, record: { task, directory: join(workspace.root, 'failed') } },
          createProcessTreeKiller(),
          null,
          pool.inherited,
        );
        expect(failed.success).toBe(false);
        // One request for each run: neither was asked again.
        expect(pool.requests.map((request) => request.alone)).toEqual([undefined, undefined]);
      } finally {
        await pool.close();
      }
    });

    it('is not run again where no pool lends it a place to run alone', async () => {
      const workspace = await createWorkspace();
      const result = await runBoundedExec(
        { command: 'kill -9 $$', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        { ...workspace.context, record: { task, directory: join(workspace.root, 'unpooled') } },
        createProcessTreeKiller(),
        null,
      );
      expect(result.success).toBe(false);
      expect(result.terminalOutput).not.toContain('the kernel killed the command for memory');
    });
  });
  it("records its command's memory peak, and its next run is charged that peak in its run's pool", async () => {
    if (process.platform === 'win32') return;
    const workspace = await createWorkspace();
    const record = { task: { id: 'app:test', hash: null }, directory: join(workspace.root, 'peak') };
    // The command's child holds 64 MiB resident: the peak is the largest process of the command's tree.
    const allocated = 64 * 1024 * 1024;
    const run = (): Promise<BoundedExecResult> =>
      withPool(
        2,
        (pool) =>
          runBoundedExec(
            { command: `node -e "Buffer.alloc(${allocated}).fill(1)"`, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
            { ...workspace.context, record },
            createProcessTreeKiller(),
            null,
            inheritedFrom(pool),
          ),
        // Less than the command's peak: once charged that peak, the run is granted only while nothing else holds memory.
        allocated / 2,
      );

    const first = await run();
    expect(first.success).toBe(true);
    // A task with no recorded peak is charged nothing.
    expect(first.terminalOutput).toContain('memory=none');
    const peak = (await readRecord(record.directory))?.peakBytes;
    expect(peak).toBeGreaterThanOrEqual(allocated);

    const second = await run();
    expect(second.success).toBe(true);
    expect(second.terminalOutput).toContain(`memory=${peak}`);
    expect(second.terminalOutput).toContain(
      `this task's last peak of ${peak} bytes alone exceeds the run's ${allocated / 2} bytes`,
    );
    expect((await readRecord(record.directory))?.peakBytes).toBeGreaterThanOrEqual(allocated);
  });

  it("records its command tree's resident sum when the tree's processes hold memory side by side", async () => {
    if (process.platform === 'win32') return;
    const workspace = await createWorkspace();
    const record = { task: { id: 'app:test', hash: null }, directory: join(workspace.root, 'tree-peak') };
    // Four children hold 64 MiB each at once, for twelve of the waiter's sampling periods: the tree held four times
    // what its largest process did, and the task's next run is charged what the tree held, not what one process did.
    const allocated = 64 * 1024 * 1024;
    const holders = 4;
    const hold = `node -e "const held = Buffer.alloc(${allocated}, 1); setTimeout(() => held.length, 3000)"`;
    const result = await runBoundedExec(
      { command: `for i in 1 2 3 4; do ${hold} & done; wait`, timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
      { ...workspace.context, record },
      createProcessTreeKiller(),
      null,
    );

    expect(result.success).toBe(true);
    expect((await readRecord(record.directory))?.peakBytes).toBeGreaterThanOrEqual(holders * allocated);
  });

  it('keeps a command running when its borrowed grant closes, and judges it by its own exit', async () => {
    if (process.platform === 'win32') return;
    const workspace = await createWorkspace();
    const directory = join(workspace.root, 'outlives-its-grant');
    const started = join(workspace.root, 'started.fifo');
    const go = join(workspace.root, 'go.fifo');
    expect(spawnSync('mkfifo', [started, go]).status).toBe(0);
    // The run says the grant ended on its stderr; that line is the signal the close was heard while the command runs.
    const { promise: heard, resolve: hear } = Promise.withResolvers<void>();
    process.stderr.write = captureWrite([], (text) => {
      if (text.includes('cpu-pool grant ended')) hear();
    });
    const result = await withPool(1, async (pool) => {
      const running = runBoundedExec(
        {
          command: `sh -c 'echo started > "$0"; read -r line < "$1"' '${started}' '${go}'`,
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        },
        { ...workspace.context, record: { task: { id: 'outlives-its-grant', hash: null }, directory } },
        createProcessTreeKiller(),
        null,
        inheritedFrom(pool),
      );
      // The command has started and waits on `go` while its borrowed grant closes under it.
      expect(await readToEnd(started)).toBe('started\n');
      const closed = await pool.close();
      if (!closed.ok) throw new Error(closed.error);
      await heard;
      await writeFile(go, 'go\n');
      return running;
    });
    expect(result.terminalOutput).toContain(
      'cowshed: cpu-pool grant ended: the parent pool closed its 1-token grant while the command ran; it runs on over budget until it ends',
    );
    expect(result.terminalOutput).not.toContain('Force-killing');
    expect(result.success).toBe(true);
    const record: unknown = JSON.parse(await readFile(join(directory, VERDICT_FILE), 'utf8'));
    expect(record).toHaveProperty('verdict.outcome', 'passed');
  });

  it('runs the command as asked, and says so, when its parent pool is gone', async () => {
    const workspace = await createWorkspace();
    const gone = { socket: join(workspace.root, 'gone.sock'), tokens: 3 };

    const result = await runBoundedExec(
      {
        command: 'node -e "console.log(\'ran\')" # nextest run',
        timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        parallelism: 8,
      },
      workspace.context,
      createProcessTreeKiller(),
      null,
      gone,
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('ran\n');
    expect(result.terminalOutput).toContain('cowshed: cpu-pool parent pool absent: ');
    expect(result.terminalOutput).toContain('; running the command as asked');
    expect(result.terminalOutput).not.toContain('status=ok');
  });

  it('ignores a target env that names the CPU budget, when no budget grants it', async () => {
    const workspace = await createWorkspace();

    const result = await runBoundedExec(
      {
        command: 'node -e "console.log(\'tokens=\' + process.env.BOUNDED_EXEC_CPU_TOKENS)"',
        timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        env: { BOUNDED_EXEC_CPU_TOKENS: '977' },
      },
      workspace.context,
      createProcessTreeKiller(),
      null,
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('tokens=undefined\n');
    expect(result.terminalOutput).toContain(
      `cowshed: BOUNDED_EXEC_CPU_TOKENS in the target's env is ignored: the CPU budget sets it`,
    );
  });

  it('sizes the command from its own grant, whatever the target env names', async () => {
    const workspace = await createWorkspace();

    const result = await withPool(2, (pool) =>
      runBoundedExec(
        {
          command: 'node -e "console.log(\'tokens=\' + process.env.BOUNDED_EXEC_CPU_TOKENS)" # nextest run',
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
          parallelism: 8,
          env: { BOUNDED_EXEC_CPU_TOKENS: '977' },
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
        inheritedFrom(pool),
      ),
    );

    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('tokens=2\n');
    expect(result.terminalOutput).not.toContain('977');
  });

  it('passes memory-bearing grant facts to the command instead of target-provided diagnostic values', async () => {
    const workspace = await createWorkspace();
    const result = await withPool(
      2,
      (pool) =>
        runBoundedExec(
          {
            command:
              'node -e "console.log(process.env.BOUNDED_EXEC_MEMORY_DIAGNOSTICS); console.log(process.env.BOUNDED_EXEC_DIAGNOSTICS_MODULE)"',
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
            env: {
              BOUNDED_EXEC_MEMORY_DIAGNOSTICS: 'forged-context',
              BOUNDED_EXEC_DIAGNOSTICS_MODULE: 'forged-module',
            },
          },
          workspace.context,
          createProcessTreeKiller(),
          null,
          inheritedFrom(pool),
        ),
      1024 ** 3,
    );
    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('"chargedBytes":0');
    expect(result.terminalOutput).toContain('child-exit-diagnostics.ts');
    expect(result.terminalOutput).not.toContain('forged-context');
    expect(result.terminalOutput).not.toContain('forged-module');
  });

  it('refuses the run when its parent pool answers with a refusal', async () => {
    const socketDirectory = await ownedSocketDirectory('cpu-refuse-', 'p.sock');
    workspaces.push(socketDirectory);
    const socket = join(socketDirectory, 'p.sock');
    // A live pool that refuses answers `other`, not `absent`: the run must fail, not run beside it.
    const refusing = createServer((connection) => {
      connection.once('data', () => {
        connection.end('{"ok":false,"code":"refused","error":"the pool is shutting down"}\n');
      });
    });
    await new Promise<void>((resolve) => refusing.listen(socket, resolve));
    const workspace = await createWorkspace();
    try {
      const result = await runBoundedExec(
        { command: 'touch ran.marker', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
        {
          ...workspace.context,
          record: { task: { id: 'refused', hash: null }, directory: join(workspace.root, 'refused') },
        },
        createProcessTreeKiller(),
        null,
        { socket, tokens: 3 },
      );

      expect(result.success).toBe(false);
      expect(await exists(join(workspace.root, 'ran.marker'))).toBe(false);
      expect(result.terminalOutput).toContain('cowshed: cpu-pool parent pool refused: ');
      const recorded = await readRecord(join(workspace.root, 'refused'));
      expect(recorded?.verdict).toMatchObject({
        outcome: 'operational',
        cause: { kind: 'executor', message: expect.stringContaining('cpu-pool parent pool refused: ') },
      });
    } finally {
      await new Promise<void>((resolve) => refusing.close(() => resolve()));
    }
  });

  describe('a leg that runs bun', () => {
    const declaresBun = JSON.stringify({ name: 'workspace', packageManager: 'bun@1.4.3' });
    const systemPath = process.env.PATH === undefined ? '' : `:${process.env.PATH}`;

    it('is refused before it asks for RAM or CPU when its first bun is another version, and records why', async () => {
      const workspace = await createWorkspace();
      await workspace.write('package.json', declaresBun);
      const bun = await fakeBun(join(workspace.root, 'bin'), '1.4.2');
      const volume = scriptedVolume({
        ok: true,
        value: {
          kind: 'leased',
          lease: leaseAt(join(workspace.root, 'lease')),
          held: [],
          reaped: [],
          gaps: [],
          retained: [],
        },
      });
      const record = { task: { id: 'compiler:test-3', hash: 'h' }, directory: join(workspace.root, 'record') };

      const result = await runBoundedExec(
        {
          command: 'bun run.js',
          env: { PATH: join(workspace.root, 'bin') + systemPath },
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        },
        { ...workspace.context, record },
        createProcessTreeKiller(),
        volume,
      );

      expect(result.success).toBe(false);
      expect(result.terminalOutput).toContain('compiler:test-3: refusing to run the command');
      expect(result.terminalOutput).toContain('declares Bun 1.4.3');
      expect(result.terminalOutput).toContain('is Bun 1.4.2');
      expect(result.terminalOutput).toContain(bun);
      expect(result.terminalOutput).toContain("PATH from the target's env");
      // Nothing was asked of the host: no RAM lease, and the command never ran.
      expect(volume.order).toEqual([]);
      expect(await exists(join(workspace.root, 'bin', FAKE_BUN_RAN))).toBe(false);
      expect(await readRecord(record.directory)).toEqual({
        task: record.task.id,
        hash: 'h',
        verdict: {
          outcome: 'operational',
          exitCode: 1,
          tests: [],
          cause: {
            kind: 'executor',
            message: expect.stringContaining('refusing to run the command: the workspace declares Bun'),
          },
        },
        peakBytes: null,
      });
    });

    it('runs on the declared version', async () => {
      const workspace = await createWorkspace();
      await workspace.write('package.json', declaresBun);
      await fakeBun(join(workspace.root, 'bin'), '1.4.3');

      const result = await runBoundedExec(
        {
          command: 'bun run.js',
          env: { PATH: join(workspace.root, 'bin') + systemPath },
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );

      expect(result.success).toBe(true);
      expect(await exists(join(workspace.root, 'bin', FAKE_BUN_RAN))).toBe(true);
    });

    it('is not asked about a command that runs no bun, whatever bun is on PATH', async () => {
      const workspace = await createWorkspace();
      await workspace.write('package.json', declaresBun);
      await fakeBun(join(workspace.root, 'bin'), '1.4.2');

      const result = await runBoundedExec(
        {
          command: 'touch ran.marker',
          env: { PATH: join(workspace.root, 'bin') + systemPath },
          timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
        },
        workspace.context,
        createProcessTreeKiller(),
        null,
      );

      expect(result.success).toBe(true);
      expect(await exists(join(workspace.root, 'ran.marker'))).toBe(true);
      expect(await exists(join(workspace.root, 'bin', FAKE_BUN_INVOKED))).toBe(false);
    });

    it('names the inherited environment when the target sets no PATH of its own', async () => {
      const workspace = await createWorkspace();
      await workspace.write('package.json', declaresBun);
      await fakeBun(join(workspace.root, 'bin'), '1.4.2');
      const inherited = process.env.PATH;
      process.env.PATH = join(workspace.root, 'bin') + systemPath;

      try {
        const result = await runBoundedExec(
          { command: 'bun run.js', timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS },
          workspace.context,
          createProcessTreeKiller(),
          null,
        );

        expect(result.success).toBe(false);
        expect(result.terminalOutput).toContain('PATH from the inherited environment');
      } finally {
        if (inherited === undefined) delete process.env.PATH;
        else process.env.PATH = inherited;
      }
    });
  });

  it('never gives a command a budget it was not granted, whatever pool or count its environment names', async () => {
    const workspace = await createWorkspace();
    await workspace.write('probe.js', BUDGET_PROBE);
    const previousPool = process.env[CPU_POOL_ENV];
    const previousTokens = process.env[CPU_TOKENS_ENV];
    // A stale descriptor in this process's own environment is no budget either.
    process.env[CPU_POOL_ENV] = '/stale.sock';
    process.env[CPU_TOKENS_ENV] = '5';
    try {
      const unbudgeted = await withPool(3, (pool) =>
        runBoundedExec(
          {
            command: 'node probe.js',
            timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
            env: { ...pool.environment, [CPU_TOKENS_ENV]: '9' },
          },
          workspace.context,
          createProcessTreeKiller(),
          null,
        ),
      );
      expect(unbudgeted.terminalOutput).toContain('[null,null]\n[null,null]\n');

      let injected = '';
      const granted = await withPool(2, (lending) =>
        withPool(3, (pool) => {
          injected = inheritedFrom(pool).socket;
          return runBoundedExec(
            {
              command: 'node probe.js',
              timeoutMs: BOUNDED_TEST_IDLE_TIMEOUT_MS,
              parallelism: 2,
              env: { ...pool.environment, [CPU_TOKENS_ENV]: '9' },
            },
            workspace.context,
            createProcessTreeKiller(),
            null,
            inheritedFrom(lending),
          );
        }),
      );
      const [own, grandchild] = granted.terminalOutput.split('\n').filter((line) => line.startsWith('['));
      expect(own).toBe(grandchild);
      expect(own).toMatch(/,"2"\]$/);
      expect(own).not.toContain(injected);
      expect(own).not.toContain('/stale.sock');
    } finally {
      if (previousPool === undefined) {
        delete process.env[CPU_POOL_ENV];
      } else {
        process.env[CPU_POOL_ENV] = previousPool;
      }
      if (previousTokens === undefined) {
        delete process.env[CPU_TOKENS_ENV];
      } else {
        process.env[CPU_TOKENS_ENV] = previousTokens;
      }
    }
  });

  it('interpolates {args.<name>} placeholders from extra string options (such as napi outputDir)', async () => {
    const workspace = await createWorkspace();
    const options = {
      command: 'printf "out=%s\\n" "{args.outputDir}"',
      timeoutMs: 10_000,
      outputDir: 'dist/native/darwin-arm64',
    };
    const result = await runBoundedExec(options, workspace.context, createProcessTreeKiller(), null);
    expect(result.success).toBe(true);
    expect(result.terminalOutput).toContain('out=dist/native/darwin-arm64');
  });

  it('propagates nativeTest precompile failures cleanly instead of falling through to a test-sized grant', async () => {
    const workspace = await createWorkspace();
    const made = await createCpuPool(4, new Promise<void>(() => {}), null);
    if (!made.ok) throw new Error(made.error);
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    const savedMbx = process.env.COWSHED_MBX_SOCKET;
    delete process.env.COWSHED_MBX_SOCKET;
    try {
      const marker = join(workspace.root, 'should-not-run');
      const result = await runBoundedExec(
        {
          command: `touch ${JSON.stringify(marker)}`,
          timeoutMs: 10_000,
          nativeTest: { cargoArgs: ['-p', 'broken-crate'] },
        },
        {
          ...workspace.context,
          record: {
            task: { id: 'pkg:test-shard1', hash: 'h1' },
            directory: join(workspace.root, 'verdict'),
          },
        },
        createProcessTreeKiller(),
        null,
        inherited,
      );
      expect(result.success).toBe(false);
      expect(result.terminalOutput).toContain('cowshed: precompile failed');
      expect(result.terminalOutput).not.toContain('runner=process');
      expect(existsSync(marker)).toBe(false);
    } finally {
      if (savedMbx !== undefined) process.env.COWSHED_MBX_SOCKET = savedMbx;
      await made.pool.close();
    }
  });

  it('serializes :production-suffixed and unsharded nativeTest precompilation against a simultaneous same-workspace Cargo lock holder and preserves peakHistory across refusals', async () => {
    const workspace = await createWorkspace();
    const verdictDir = join(workspace.root, 'verdict-prod');
    await mkdir(verdictDir, { recursive: true });
    // Seed a credible peakHistory entry and verify a pre-start refusal preserves it!
    await writeRecord(verdictDir, {
      task: 'pkg:test-shard1:production',
      hash: 'h0',
      verdict: { outcome: 'passed' },
      cpu: { tokens: 4, want: 4, waitedMs: 0 },
      peakBytes: 4 * 1024 ** 3,
      peakHistory: [{ jobs: 4, peakBytes: 4 * 1024 ** 3, source: 'tree', enforcedJobs: true }],
    });
    const refusedResult = await runBoundedExec(
      { command: 'true', fixtureCommand: 'true', timeoutMs: 10_000 },
      {
        ...workspace.context,
        record: { task: { id: 'pkg:test-shard1:production', hash: 'h1' }, directory: verdictDir },
      },
      createProcessTreeKiller(),
      null,
    );
    expect(refusedResult.success).toBe(false);
    const preserved = await readLastPeak(verdictDir);
    expect(preserved.ok).toBe(true);
    if (preserved.ok) {
      expect(preserved.history).toEqual([{ jobs: 4, peakBytes: 4 * 1024 ** 3, source: 'tree', enforcedJobs: true }]);
    }

    // Now hold the workspace's debug Cargo lock while a `:production`-suffixed unsharded nativeTest starts
    // with a real succeeding Cargo fixture: it MUST queue behind the holder, compile ONCE after release,
    // materialize its private fixture dir, and NOT attribute a failing lifecycle-bearing main command to the skipped fixture!
    const fakeBin = join(workspace.root, 'fake-cargo-bin');
    const compileCountFile = join(workspace.root, 'compile-count.txt');
    await mkdir(fakeBin, { recursive: true });
    await writeFile(
      join(workspace.root, 'Cargo.toml'),
      '[package]\nname = "unsharded-crate"\nversion = "0.1.0"\nedition = "2021"\n',
    );
    const fakeCargoMetadataJson = JSON.stringify({
      packages: [
        {
          id: 'unsharded#0.1.0',
          name: 'unsharded-crate',
          manifest_path: join(workspace.root, 'Cargo.toml'),
          targets: [{ kind: ['lib'] }],
        },
      ],
      workspace_members: ['unsharded#0.1.0'],
      workspace_root: workspace.root,
      build_directory: join(workspace.root, 'target'),
      target_directory: join(workspace.root, 'target'),
    });
    await writeFile(
      join(fakeBin, 'cargo'),
      [
        '#!/bin/sh',
        'set -eu',
        'if [ "$2" = "metadata" ]; then',
        "  cat <<'EOF'",
        fakeCargoMetadataJson,
        'EOF',
        '  exit 0',
        'fi',
        'if [ "$2" = "nextest" ] && [ "$3" = "list" ]; then',
        `  printf 'x\\n' >> ${JSON.stringify(compileCountFile)}`,
        "  cat <<'EOF'",
        JSON.stringify({
          'rust-build-meta': { 'target-directory': join(workspace.root, 'target') },
          'rust-binaries': {},
        }),
        'EOF',
        '  exit 0',
        'fi',
        'if [ "$1" = "test" ]; then',
        '  printf "test_failure_from_main\\n" >&2',
        '  exit 42',
        'fi',
        'exit 0',
      ].join('\n'),
      { mode: 0o755 },
    );
    const made = await createCpuPool(4, new Promise<void>(() => {}), null);
    if (!made.ok) throw new Error(made.error);
    const inherited = readInheritedCpuPool(made.pool.environment);
    if (inherited === null) throw new Error('expected inherited pool');
    const savedMbx = process.env.COWSHED_MBX_SOCKET;
    delete process.env.COWSHED_MBX_SOCKET;
    try {
      const dirs = resolveCargoDirectories(workspace.root, workspace.root, {});
      const debugLocks = deriveCargoLockIds({
        buildDirectory: dirs.buildDirectory,
        targetDirectory: dirs.targetDirectory,
        profileDir: 'debug',
      });
      const holder = await takeParentCpuTokens(inherited, 2, null, { task: 'other-cargo', lockIds: debugLocks });
      expect(holder.granted).toBe(true);
      if (!holder.granted) return;

      const testEnv = { PATH: `${fakeBin}:${process.env.PATH ?? ''}` };
      let settled = false;
      const runPromise = runBoundedExec(
        {
          command:
            'test -s "$BOUNDED_EXEC_FIXTURE_DIR/binaries-metadata.json" && test -s "$BOUNDED_EXEC_FIXTURE_DIR/cargo-metadata.json"',
          env: testEnv,
          timeoutMs: 10_000,
          nativeTest: { cargoArgs: ['-p', 'unsharded-crate'] },
        },
        {
          ...workspace.context,
          record: {
            task: { id: 'pkg:test-unsharded:production', hash: 'h2' },
            directory: join(workspace.root, 'verdict-unsharded'),
          },
        },
        createProcessTreeKiller(),
        null,
        inherited,
      ).finally(() => {
        settled = true;
      });

      // Wait until the precompile request has actually queued in the pool (disjoint probe still succeeds while holder blocks it!).
      const disjoint = await takeParentCpuTokens(inherited, 1, null, {
        task: 'disjoint-probe',
        lockIds: ['cargo-build:/other:release'],
      });
      expect(disjoint.granted).toBe(true);
      if (disjoint.granted) disjoint.release();
      expect(settled).toBe(false);
      // Confirm the fake compiler has NOT run yet while the conflicting Cargo lock is held!
      expect(await exists(compileCountFile)).toBe(false);

      // Releasing the Cargo lock unblocks the nativeTest precompile and the main command succeeds!
      holder.release();
      await holder.closed;
      const result = await runPromise;
      expect(result.success, result.terminalOutput).toBe(true);
      expect(result.terminalOutput).toContain('cowshed: measured-compile');
      expect((await readFile(compileCountFile, 'utf8')).trim().split('\n')).toHaveLength(1);

      // Reused fixture + lifecycle-bearing main (`cargo test`): when the main command fails with exit 42,
      // it MUST be attributed to the main command (never misattributed to the skipped fixture segment)
      // AND must NOT compile a second time!
      const reusedMainFail = await runBoundedExec(
        {
          command: 'cargo test --no-fail-fast',
          env: testEnv,
          timeoutMs: 10_000,
          idleTimeoutMs: 5_000,
          nativeTest: { cargoArgs: ['-p', 'unsharded-crate'] },
        },
        {
          ...workspace.context,
          record: {
            task: { id: 'pkg:test-unsharded-reused:production', hash: 'h3' },
            directory: join(workspace.root, 'verdict-reused-main'),
          },
        },
        createProcessTreeKiller(),
        null,
        inherited,
      );
      expect(reusedMainFail.success).toBe(false);
      expect(reusedMainFail.terminalOutput).toContain('Command exited with status 42');
      expect(reusedMainFail.terminalOutput).not.toContain('Fixture command exited');
      expect((await readFile(compileCountFile, 'utf8')).trim().split('\n')).toHaveLength(1);
    } finally {
      if (savedMbx !== undefined) process.env.COWSHED_MBX_SOCKET = savedMbx;
      await made.pool.close();
    }
  });
});
