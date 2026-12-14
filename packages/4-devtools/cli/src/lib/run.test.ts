/* eslint-disable no-template-curly-in-string -- Shell probes are literal shell text. */
import { afterEach, describe, expect, it } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import { resolveCommandInvocation, runResult } from './run.js';

const PROBE = 'SMOO_RUN_ENV_PROBE';

afterEach(() => {
  delete process.env[PROBE];
});

describe('runResult child environment', () => {
  it('spawns children with the overlay applied', async () => {
    process.env[PROBE] = 'outer';
    const result = await runResult('sh', ['-c', 'printf "%s" "$SMOO_RUN_ENV_PROBE"'], '.', {
      [PROBE]: 'inner',
    });
    expect(result.exitCode).toBe(0);
    expect(result.stdout).toBe('inner');
    expect(process.env[PROBE]).toBe('outer');
  });

  it('spawns children without names passed as unsetEnv', async () => {
    process.env[PROBE] = 'outer';
    const result = await runResult(
      'sh',
      ['-c', 'printf "%s" "${SMOO_RUN_ENV_PROBE:-absent}"'],
      '.',
      {
        [PROBE]: 'inner',
      },
      [PROBE],
    );
    expect(result.exitCode).toBe(0);
    expect(result.stdout).toBe('absent');
    expect(process.env[PROBE]).toBe('outer');
  });
});

describe('resolveCommandInvocation precedence', () => {
  const dirs: string[] = [];

  afterEach(() => {
    for (const dir of dirs.splice(0)) {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  function makeExec(filePath: string): void {
    mkdirSync(join(filePath, '..'), { recursive: true });
    writeFileSync(filePath, '#!/bin/sh\necho ok\n', { mode: 0o755 });
  }

  it('orders repo tooling/ > RUNNER_TOOL_BIN > PATH entries before node_modules/.bin > node_modules/.bin', () => {
    const root = mkdtempSync(join(tmpdir(), 'smoo-run-prec-'));
    dirs.push(root);
    const localBin = join(root, 'node_modules', '.bin');
    const runnerBin = join(root, 'runner-bin');
    const customBin = join(root, 'custom-bin');
    const toolingCmd = join(root, 'tooling', 'nx');
    const runnerCmd = join(runnerBin, 'nx');
    const customCmd = join(customBin, 'nx');
    const localCmd = join(localBin, 'nx');
    makeExec(localCmd);
    makeExec(customCmd);
    makeExec(runnerCmd);

    // Without tooling/nx, RUNNER_TOOL_BIN wins over PATH and node_modules/.bin.
    expect(
      resolveCommandInvocation(root, 'nx', ['run-many'], {
        RUNNER_TOOL_BIN: runnerBin,
        PATH: `${customBin}${delimiter}${localBin}`,
      }).command,
    ).toBe(runnerCmd);

    // Without RUNNER_TOOL_BIN, a PATH entry ahead of node_modules/.bin wins.
    expect(
      resolveCommandInvocation(root, 'nx', ['run-many'], {
        PATH: `${customBin}${delimiter}${localBin}`,
      }).command,
    ).toBe(customCmd);

    // When node_modules/.bin is not in PATH (isolated fixture), node_modules/.bin wins over ambient PATH.
    expect(
      resolveCommandInvocation(root, 'nx', ['run-many'], {
        PATH: customBin,
      }).command,
    ).toBe(localCmd);

    // Repo-owned tooling/<cmd> beats RUNNER_TOOL_BIN, custom PATH, and node_modules/.bin.
    makeExec(toolingCmd);
    expect(
      resolveCommandInvocation(root, 'nx', ['run-many'], {
        RUNNER_TOOL_BIN: runnerBin,
        PATH: `${customBin}${delimiter}${localBin}`,
      }).command,
    ).toBe(toolingCmd);
  });

  it('ignores non-file directories under tooling/', () => {
    const root = mkdtempSync(join(tmpdir(), 'smoo-run-dir-'));
    dirs.push(root);
    mkdirSync(join(root, 'tooling', 'direnv'), { recursive: true });
    expect(resolveCommandInvocation(root, 'direnv', [], { PATH: '' }).command).toBe('direnv');
  });

  it('honors smoo.taskRunner=external PATH-first resolution and SMOO_STOCK_NX=1 override', () => {
    const root = mkdtempSync(join(tmpdir(), 'smoo-run-external-'));
    dirs.push(root);
    writeFileSync(join(root, 'package.json'), JSON.stringify({ name: 'ext', smoo: { taskRunner: 'external' } }));
    const localBin = join(root, 'node_modules', '.bin');
    const externalBin = join(root, 'external-bin');
    const localNx = join(localBin, 'nx');
    const externalNx = join(externalBin, 'nx');
    makeExec(localNx);
    makeExec(externalNx);

    // With smoo.taskRunner="external", PATH wins even when node_modules/.bin is absent from PATH.
    expect(resolveCommandInvocation(root, 'nx', ['run-many'], { PATH: externalBin }).command).toBe(externalNx);

    // Inside `smoo release`, SMOO_STOCK_NX=1 forces stock node_modules/.bin/nx over PATH and RUNNER_TOOL_BIN.
    expect(
      resolveCommandInvocation(root, 'nx', ['release', 'version'], {
        PATH: externalBin,
        RUNNER_TOOL_BIN: externalBin,
        SMOO_STOCK_NX: '1',
      }).command,
    ).toBe(localNx);
  });
});
