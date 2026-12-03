#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { resolve } from 'node:path';
import { install } from './install.js';
import { discover } from './discovery.js';
import { run } from './run.js';
import { sessionStart } from './hook.js';
import { feedbackHook } from './feedback.js';
import { traceCommand } from './tracing.js';
import { capture } from './system.js';
import { ProviderError } from './errors.js';

const help = [
  'tg-agy — Antigravity ACP provider for tg-cli',
  '',
  'tg-agy install                     Register tg-cli and install the native Agy discovery plugin',
  'tg-agy doctor                      Inspect installed CLI capabilities',
  'tg-agy run --connect [--cwd PATH]   Start a new owned ACP session and explicitly connect Telegram',
  'tg-agy run                         Start a new owned session and offer connection',
  'tg-agy policy                      Show the core-owned reporting policy',
  '',
  '--agy PATH / --tg-ctl PATH         Select installed executables',
  '--prompt TEXT                     Initial task (requires --connect)',
  '--no-final-report                 Send explicit tg reports only',
  '',
  'No existing TUI history is resumed. Ctrl-C stops only this owned session.',
].join('\n');
async function input(): Promise<string> {
  let text = '';
  process.stdin.setEncoding('utf8');
  for await (const chunk of process.stdin) {
    text += chunk;
    if (text.length > 1048576) throw new ProviderError('input_too_large', 'Hook input exceeds 1 MiB');
  }
  return text;
}
async function runHook(kind: string | undefined, location: { tgCtl?: string; agy?: string }): Promise<void> {
  const body = await input();
  if (kind === 'session-start') {
    process.stdout.write(JSON.stringify(await sessionStart(body, location.tgCtl, location.agy)) + '\n');
    return;
  }
  if (kind === 'pre-invocation' || kind === 'post-invocation') {
    process.stdout.write(JSON.stringify(await feedbackHook(body)) + '\n');
    return;
  }
  throw new ProviderError('unknown_hook', 'Unknown tg-agy hook');
}
async function main(): Promise<void> {
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      connect: { type: 'boolean', default: false },
      cwd: { type: 'string' },
      agy: { type: 'string' },
      'tg-ctl': { type: 'string' },
      prompt: { type: 'string' },
      'no-final-report': { type: 'boolean', default: false },
    },
  });
  if (values.help || positionals.length === 0) {
    process.stdout.write(help + '\n');
    return;
  }
  const command = positionals[0];
  const location = { agy: values.agy, tgCtl: values['tg-ctl'] };
  await traceCommand('tg-agy.' + command, async (observe) => {
    switch (command) {
      case 'install':
        process.stdout.write((await observe('install', () => install(location))) + '\n');
        return;
      case 'doctor': {
        const found = await observe('discover', () => discover(location));
        const version = found.ready ? (await capture(found.agy, ['--version'])).trim() : undefined;
        process.stdout.write(JSON.stringify({ ...found, agyVersion: version }, null, 2) + '\n');
        if (!found.ready) process.exitCode = 1;
        return;
      }
      case 'policy': {
        const found = await discover(location);
        if (!found.ready) throw new ProviderError('discovery_unavailable', found.reason);
        process.stdout.write(await capture(found.tgCtl, ['extensions', 'policy', 'agy', '--json']));
        return;
      }
      case 'run': {
        const controller = new AbortController();
        const stop = () => controller.abort();
        process.once('SIGINT', stop);
        process.once('SIGTERM', stop);
        try {
          await run(
            {
              ...location,
              cwd: resolve(values.cwd ?? process.cwd()),
              connect: values.connect,
              prompt: values.prompt,
              finalReport: !values['no-final-report'],
            },
            observe,
            controller.signal
          );
        } finally {
          process.removeListener('SIGINT', stop);
          process.removeListener('SIGTERM', stop);
        }
        return;
      }
      case 'hook':
        await runHook(positionals[1], location);
        return;
      default:
        throw new ProviderError('unknown_command', 'Unknown command: ' + command);
    }
  });
}
main().catch((error) => {
  process.stderr.write(
    error instanceof ProviderError ? error.message + '\n' : 'tg-agy failed; see the traced operation above.\n'
  );
  process.exitCode = 1;
});
