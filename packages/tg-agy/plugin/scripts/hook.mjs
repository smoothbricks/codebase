import { readFile } from 'node:fs/promises';
import { spawn } from 'node:child_process';

let emitted = false;
function output(text) {
  if (!emitted) {
    emitted = true;
    process.stdout.write(text);
  }
}
try {
  const data = JSON.parse(await readFile(new URL('../provider.json', import.meta.url), 'utf8'));
  const kind = process.argv[2];
  if (
    !['session-start', 'pre-invocation', 'post-invocation'].includes(kind) ||
    !Array.isArray(data.command) ||
    data.command.length !== 2 ||
    !data.command.every((value) => typeof value === 'string' && value.startsWith('/')) ||
    typeof data.tgCtl !== 'string' ||
    typeof data.agy !== 'string'
  )
    throw new Error('Invalid installation descriptor');
  const child = spawn(
    data.command[0],
    [data.command[1], 'hook', kind, '--tg-ctl', data.tgCtl, '--agy', data.agy],
    {
      stdio: ['pipe', 'pipe', 'ignore'],
      env: process.env,
    }
  );
  process.stdin.pipe(child.stdin);
  let result = '';
  child.stdout.setEncoding('utf8');
  child.stdout.on('data', (chunk) => {
    result += chunk;
    if (result.length > 16384) child.kill('SIGTERM');
  });
  child.on('error', () => output('{}\n'));
  child.on('exit', (code) => output(code === 0 && result.length <= 16384 ? result : '{}\n'));
  const deadline = setTimeout(() => child.kill('SIGTERM'), 8000);
  deadline.unref();
  child.on('exit', () => clearTimeout(deadline));
} catch {
  output('{}\n');
}
