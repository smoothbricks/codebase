import { describe, expect, it, jest } from 'bun:test';
import { access, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { logger } from 'nx/src/devkit-exports.js';
import { standInReservations } from '../../__tests__/stand-in-mbx-reservations.js';
import { TEST_GATE_SERVED_ENV } from './case-gate.js';
import {
  closeRunReservations,
  MBX_AGING_MS_ENV,
  RESERVATIONS_ENV,
  RESERVATIONS_UNSERVED_ENV,
  reserveCores,
  serveRunReservations,
} from './mbx-reservations.js';

describe("a leaf's reservation on its run's mbx endpoint", () => {
  it('asks for many reservations over one connection, each granted its cores, and releases each once', async () => {
    const endpoint = await standInReservations((heard) => Math.min(heard.cpus, 4));
    try {
      const wide = reserveCores(endpoint.socket, 6, 'low', 1);
      const narrow = reserveCores(endpoint.socket, 2, 'normal', 1);
      expect(await wide.granted).toMatchObject({ ok: true, cpus: 4 });
      expect(await narrow.granted).toMatchObject({ ok: true, cpus: 2 });
      wide.release();
      narrow.release();
      wide.release();
      await endpoint.released(2);

      expect(endpoint.connections()).toBe(1);
      expect(endpoint.reserves.map(({ cpus, priority }) => ({ cpus, priority }))).toEqual([
        { cpus: 6, priority: 'low' },
        { cpus: 2, priority: 'normal' },
      ]);
      expect(endpoint.releases).toEqual(endpoint.reserves.map(({ id }) => id));
    } finally {
      await endpoint.close();
    }
  });

  it('names its minimum on the request, cut to its ask, and names none for a minimum of one', async () => {
    const endpoint = await standInReservations((heard) => heard.cpus);
    try {
      const gathering = reserveCores(endpoint.socket, 6, 'low', 3);
      const overAsk = reserveCores(endpoint.socket, 2, 'low', 5);
      const plain = reserveCores(endpoint.socket, 4, 'low', 1);
      expect(await gathering.granted).toMatchObject({ ok: true, cpus: 6 });
      expect(await overAsk.granted).toMatchObject({ ok: true, cpus: 2 });
      expect(await plain.granted).toMatchObject({ ok: true, cpus: 4 });
      expect(endpoint.reserves.map(({ cpus, min }) => ({ cpus, min }))).toEqual([
        { cpus: 6, min: 3 },
        { cpus: 2, min: 2 },
        { cpus: 4, min: null },
      ]);
      gathering.release();
      overAsk.release();
      plain.release();
      await endpoint.released(3);
    } finally {
      await endpoint.close();
    }
  });

  it("answers a refusal as its request's error, and the connection serves on", async () => {
    const endpoint = await standInReservations((heard) =>
      heard.cpus === 3 ? { refused: '--memory needs scheduler.memory to be configured' } : 1,
    );
    try {
      const refused = reserveCores(endpoint.socket, 3, 'low', 1);
      expect(await refused.granted).toEqual({
        ok: false,
        refusal: {
          endpoint: endpoint.socket,
          errno: null,
          message: '--memory needs scheduler.memory to be configured',
        },
      });
      const next = reserveCores(endpoint.socket, 1, 'low', 1);
      expect(await next.granted).toMatchObject({ ok: true, cpus: 1 });
      next.release();
      await endpoint.released(1);
      expect(endpoint.connections()).toBe(1);
    } finally {
      await endpoint.close();
    }
  });

  it('fails what waits and loses what is held when the endpoint goes, and finds none after', async () => {
    // A full pool keeps the second request waiting.
    const endpoint = await standInReservations((heard) => (heard.cpus === 1 ? 1 : null));
    const held = reserveCores(endpoint.socket, 1, 'low', 1);
    const granted = await held.granted;
    if (!granted.ok) throw new Error(`the stand-in grants one core: ${granted.refusal.message}`);
    const waiting = reserveCores(endpoint.socket, 2, 'low', 1);

    await endpoint.close();

    expect(await waiting.granted).toMatchObject({ ok: false });
    expect(await granted.lost).toContain(endpoint.socket);
    const after = await reserveCores(endpoint.socket, 1, 'low', 1).granted;
    expect(after).toMatchObject({ ok: false });
    if (!after.ok) expect(after.refusal.message).toContain(endpoint.socket);
  });
});

describe("an Nx run's mbx reservation endpoint", () => {
  /** A stand-in `mbx` at its command line: it records its arguments, then runs `body`. */
  const standInMbx = async (body: string) => {
    const root = await mkdtemp(join(tmpdir(), 'mbx-reservations-hook-'));
    const said = join(root, 'said');
    await writeFile(join(root, 'mbx'), `#!/bin/sh\nprintf '%s\\n' "$*" > '${said}'\n${body}\n`, { mode: 0o755 });
    const env: NodeJS.ProcessEnv = {
      PATH: `${root}:${process.env.PATH ?? ''}`,
      MBX_SCHEDULER: '1',
      MBX_CACHE_DIR: join(root, 'cache'),
    };
    return { root, said, env };
  };

  it('is started once for a run with mbx’s pool, published to its tasks, and ended with the run', async () => {
    // It serves until its standard input closes, as `mbx reservations` does.
    const mbx = await standInMbx('echo listening\nexec cat >/dev/null');
    try {
      await serveRunReservations({ id: 'run-1' }, mbx.env);
      const socket = mbx.env[RESERVATIONS_ENV];
      expect(mbx.env).not.toHaveProperty(RESERVATIONS_UNSERVED_ENV);
      if (socket === undefined) throw new Error('the run published no endpoint');
      expect(await readFile(mbx.said, 'utf8')).toBe(`reservations ${socket}\n`);

      await closeRunReservations({ id: 'run-1' });
      // The endpoint ended, and its socket's directory went with it.
      await expect(access(dirname(socket))).rejects.toThrow();
    } finally {
      await rm(mbx.root, { recursive: true, force: true });
    }
  });

  it('learns whether mbx gates test cases when MBX_REMOTE_URL routes Cargo through mbx without MBX_SCHEDULER', async () => {
    const mbx = await standInMbx(
      `exec '${process.execPath}' -e '
const server = require("node:net").createServer((client) => client.on("data", () => client.write(JSON.stringify({ type: "capabilities", test_gate: true }) + "\\n")));
server.listen(process.argv.at(-1), () => console.log("listening"));
process.stdin.on("end", () => process.exit(0));
process.stdin.resume();
' "$2"`,
    );
    try {
      const env: NodeJS.ProcessEnv = { PATH: mbx.env.PATH, MBX_REMOTE_URL: 'https://mbx-cache.example.test' };
      await serveRunReservations({ id: 'run-remote-gate' }, env);
      expect(env[TEST_GATE_SERVED_ENV]).toBe('1');
      expect(env).not.toHaveProperty(RESERVATIONS_ENV);
      expect(env).not.toHaveProperty(RESERVATIONS_UNSERVED_ENV);
    } finally {
      await rm(mbx.root, { recursive: true, force: true });
    }
  });

  it('is not started without mbx’s pool', async () => {
    const mbx = await standInMbx('exit 97');
    try {
      const env: NodeJS.ProcessEnv = { PATH: mbx.env.PATH };
      await serveRunReservations({ id: 'run-2' }, env);
      expect(env).not.toHaveProperty(RESERVATIONS_ENV);
      await expect(access(mbx.said)).rejects.toThrow();
    } finally {
      await rm(mbx.root, { recursive: true, force: true });
    }
  });

  //#region smoo/cowshed!n/a-case-starts-on-a-core
  it('is asked once whether its mbx gates test cases by a run under a hold, outside the hold, and serves that run nothing', async () => {
    // What `mbx reservations` does with the one question: it listens, answers, and ends with its standard input.
    const mbx = await standInMbx(
      `printf '%s\\n' "\${MBX_SCHED_DISABLE-unset} \${MBX_SCHED_DIR-unset}" >> "$0.env"\nexec '${process.execPath}' -e '
const server = require("node:net").createServer((client) => client.on("data", () => client.write(JSON.stringify({ type: "capabilities", test_gate: true }) + "\\n")));
server.listen(process.argv.at(-1), () => console.log("listening"));
process.stdin.on("end", () => process.exit(0));
process.stdin.resume();
' "$2"`,
    );
    try {
      const env: NodeJS.ProcessEnv = { ...mbx.env, MBX_SCHED_DISABLE: '1', MBX_SCHED_DIR: '' };
      await serveRunReservations({ id: 'run-4' }, env);
      expect(env[TEST_GATE_SERVED_ENV]).toBe('1');
      expect(env).not.toHaveProperty(RESERVATIONS_ENV);
      expect(env).not.toHaveProperty(RESERVATIONS_UNSERVED_ENV);
      expect(env.MBX_SCHED_DISABLE).toBe('1');
      expect(await readFile(join(mbx.root, 'mbx.env'), 'utf8')).toBe('unset unset\n');
      const socket = (await readFile(mbx.said, 'utf8')).trim().replace(/^reservations /, '');
      // The endpoint ended with the question, and its socket's directory went with it.
      await expect(access(dirname(socket))).rejects.toThrow();
    } finally {
      await rm(mbx.root, { recursive: true, force: true });
    }
  });

  it('sizes the leaves of a run under a hold to their grants where its mbx does not answer', async () => {
    const mbx = await standInMbx("echo 'mbx: unknown command reservations' >&2\nexit 2");
    const warn = jest.spyOn(logger, 'warn').mockImplementation(() => {});
    try {
      const env: NodeJS.ProcessEnv = { ...mbx.env, MBX_SCHED_DISABLE: '1', [TEST_GATE_SERVED_ENV]: '1' };
      await serveRunReservations({ id: 'run-5' }, env);
      expect(env).not.toHaveProperty(TEST_GATE_SERVED_ENV);
      expect(warn).toHaveBeenCalledWith(expect.stringContaining('did not say whether its test shim gates cases'));
    } finally {
      warn.mockRestore();
      await rm(mbx.root, { recursive: true, force: true });
    }
  });
  //#endregion smoo/cowshed!n/a-case-starts-on-a-core

  //#region smoo/cowshed!n/a-minimum-for-a-whole-suite
  it("publishes the pool's aging bound from capabilities to the run's tasks", async () => {
    const mbx = await standInMbx(
      `exec '${process.execPath}' -e '
const server = require("node:net").createServer((client) => client.on("data", () => client.write(JSON.stringify({ type: "capabilities", test_gate: true, aging_ms: 30000 }) + "\\n")));
server.listen(process.argv.at(-1), () => console.log("listening"));
process.stdin.on("end", () => process.exit(0));
process.stdin.resume();
' "$2"`,
    );
    try {
      await serveRunReservations({ id: 'run-aging-stated' }, mbx.env);
      expect(mbx.env[TEST_GATE_SERVED_ENV]).toBe('1');
      expect(mbx.env[MBX_AGING_MS_ENV]).toBe('30000');
    } finally {
      await closeRunReservations({ id: 'run-aging-stated' });
      await rm(mbx.root, { recursive: true, force: true });
    }
  });

  it('clears any inherited aging bound when the endpoint omits aging_ms', async () => {
    const mbx = await standInMbx(
      `exec '${process.execPath}' -e '
const server = require("node:net").createServer((client) => client.on("data", () => client.write(JSON.stringify({ type: "capabilities", test_gate: true }) + "\\n")));
server.listen(process.argv.at(-1), () => console.log("listening"));
process.stdin.on("end", () => process.exit(0));
process.stdin.resume();
' "$2"`,
    );
    try {
      mbx.env[MBX_AGING_MS_ENV] = '30000';
      await serveRunReservations({ id: 'run-aging-omitted' }, mbx.env);
      expect(mbx.env[TEST_GATE_SERVED_ENV]).toBe('1');
      expect(mbx.env).not.toHaveProperty(MBX_AGING_MS_ENV);
    } finally {
      await closeRunReservations({ id: 'run-aging-omitted' });
      await rm(mbx.root, { recursive: true, force: true });
    }
  });
  //#endregion smoo/cowshed!n/a-minimum-for-a-whole-suite

  it('says why an endpoint did not start, and publishes none', async () => {
    const mbx = await standInMbx("echo 'mbx: reservations need scheduler.enabled' >&2\nexit 1");
    const warn = jest.spyOn(logger, 'warn').mockImplementation(() => {});
    try {
      await serveRunReservations({ id: 'run-3' }, mbx.env);
      expect(mbx.env).not.toHaveProperty(RESERVATIONS_ENV);
      expect(mbx.env[RESERVATIONS_UNSERVED_ENV]).toContain(
        'ended with status 1: mbx: reservations need scheduler.enabled',
      );
      expect(warn).toHaveBeenCalledWith(
        expect.stringContaining('ended with status 1: mbx: reservations need scheduler.enabled'),
      );
      // Nothing was served, so the run's end has nothing to close.
      await closeRunReservations({ id: 'run-3' });
    } finally {
      warn.mockRestore();
      await rm(mbx.root, { recursive: true, force: true });
    }
  });
});
