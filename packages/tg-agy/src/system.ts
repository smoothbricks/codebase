import { access, realpath, stat } from 'node:fs/promises';
import { constants } from 'node:fs';
import { delimiter, isAbsolute, resolve } from 'node:path';
import { execFile } from 'node:child_process';
import { ProviderError } from './errors.js';

export async function executable(name: string, env: NodeJS.ProcessEnv = process.env): Promise<string> {
  const candidates =
    isAbsolute(name) || name.includes('/')
      ? [resolve(name)]
      : (env.PATH ?? '')
          .split(delimiter)
          .filter(Boolean)
          .map((directory) => resolve(directory, name));
  for (const candidate of candidates) {
    try {
      await access(candidate, constants.X_OK);
      if ((await stat(candidate)).isFile()) return await realpath(candidate);
    } catch {
      /* Try the next declared PATH directory; never execute discovery candidates. */
    }
  }
  throw new ProviderError('executable_missing', name + ' is not installed or executable');
}
export function capture(
  command: string,
  args: readonly string[],
  options: {
    env?: NodeJS.ProcessEnv;
    cwd?: string;
    input?: string;
    timeoutMs?: number;
  } = {}
): Promise<string> {
  return new Promise((resolveResult, reject) => {
    const child = execFile(
      command,
      [...args],
      {
        env: options.env ?? process.env,
        cwd: options.cwd,
        encoding: 'utf8',
        timeout: options.timeoutMs ?? 10000,
        maxBuffer: 1048576,
      },
      (error, stdout) => {
        if (error)
          reject(
            new ProviderError(
              'command_failed',
              command.split('/').pop() + ' exited unsuccessfully (' + String(error.code ?? error.name) + ')'
            )
          );
        else resolveResult(stdout);
      }
    );
    if (options.input !== undefined) child.stdin?.end(options.input);
    else child.stdin?.end();
  });
}
export function parseJson(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    throw new ProviderError('invalid_json', 'The command returned invalid JSON');
  }
}
export function shellWord(value: string): string {
  return "'" + value.replaceAll("'", "'\\''") + "'";
}
