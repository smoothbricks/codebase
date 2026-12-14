// Host-boundary real macOS Seatbelt (`/usr/bin/sandbox-exec`) integration test.
// Excluded from default `bun test` (suffix `.host-test.ts`) and skipped automatically when
// already running inside a CoWShed sandbox (`COWSHED_PORT_BASE` set) or on non-macOS hosts.

import { describe, expect, test } from 'bun:test';
import { existsSync, readFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { prepareEphemeralTaskSandbox, runInCowshedSandbox } from '../index.js';

const CAN_RUN_HOST_SEATBELT = process.platform === 'darwin' && process.env.COWSHED_PORT_BASE === undefined;

const describeHost = CAN_RUN_HOST_SEATBELT ? describe : describe.skip;

describeHost('real macOS /usr/bin/sandbox-exec enforcement (host-boundary)', () => {
  test('allows workDir read/write and port-zero listen+connect inside claimed PortBlock, denies ~/.ssh & ~/Desktop', async () => {
    const prep = await prepareEphemeralTaskSandbox({
      portAllocation: 'fixture',
    });
    expect(prep.ok).toBe(true);
    if (!prep.ok) return;
    const sandbox = prep.value;

    try {
      const hostHome = homedir();
      const bunBin = process.execPath;
      const script = [
        'const fs = require("node:fs");',
        'const net = require("node:net");',
        'const path = require("node:path");',
        `const workDir = ${JSON.stringify(sandbox.workDir)};`,
        `const sshDir = ${JSON.stringify(join(hostHome, '.ssh'))};`,
        `const desktopDir = ${JSON.stringify(join(hostHome, 'Desktop'))};`,
        'const probeFile = path.join(workDir, "allowed.txt");',
        'fs.writeFileSync(probeFile, "ok-from-sandbox", "utf8");',
        'const readBack = fs.readFileSync(probeFile, "utf8");',
        'const tryBlocked = (p) => {',
        '  try { fs.readdirSync(p); return "UNEXPECTED_ALLOWED"; }',
        '  catch (e) { return e && typeof e === "object" && "code" in e ? String(e.code) : "DENIED"; }',
        '};',
        'const sshRes = tryBlocked(sshDir);',
        'const desktopRes = tryBlocked(desktopDir);',
        'const srv = net.createServer((sock) => { sock.end("pong"); });',
        'srv.listen(0, "127.0.0.1", () => {',
        '  const addr = srv.address();',
        '  const port = typeof addr === "object" && addr !== null ? addr.port : -1;',
        '  const cli = net.createConnection({ host: "127.0.0.1", port }, () => {',
        '    let data = "";',
        '    cli.on("data", (c) => { data += c.toString("utf8"); });',
        '    cli.on("end", () => {',
        '      srv.close(() => {',
        '        process.stdout.write([readBack, sshRes, desktopRes, String(port), data].join("\\t") + "\\n");',
        '      });',
        '    });',
        '  });',
        '  cli.on("error", (err) => {',
        '    process.stderr.write("connect failed: " + err.message + "\\n");',
        '    process.exit(2);',
        '  });',
        '});',
      ].join('\n');

      const runRes = await runInCowshedSandbox({
        sandbox,
        program: bunBin,
        args: ['-e', script],
      });
      expect(runRes.ok).toBe(true);
      if (!runRes.ok) return;

      expect(runRes.value.exitCode).toBe(0);
      expect(readFileSync(join(sandbox.workDir, 'allowed.txt'), 'utf8')).toBe('ok-from-sandbox');

      const parts = runRes.value.stdout.trim().split('\t');
      expect(parts.length).toBe(5);
      const [readBack, sshRes, desktopRes, portText, data] = parts;
      const port = Number(portText);
      expect(readBack).toBe('ok-from-sandbox');
      expect(data).toBe('pong');
      expect(sshRes).not.toBe('UNEXPECTED_ALLOWED');
      expect(desktopRes).not.toBe('UNEXPECTED_ALLOWED');
      expect(sandbox.portBlock).not.toBeNull();
      if (sandbox.portBlock !== null) {
        expect(port).toBeGreaterThan(sandbox.portBlock.base);
        expect(port).toBeLessThan(sandbox.portBlock.base + sandbox.portBlock.size);
      }
    } finally {
      await sandbox.cleanup();
      expect(existsSync(sandbox.rootDir)).toBe(false);
    }
  });
});
