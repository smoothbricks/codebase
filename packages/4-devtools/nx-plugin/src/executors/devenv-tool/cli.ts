#!/usr/bin/env node
import { runDevenvTool } from './executor.js';
import type { DevenvToolMode } from './schema.js';

const args = process.argv.slice(2);
const readFlag = (name: string): string | undefined => {
  const index = args.indexOf(name);
  return index >= 0 ? args[index + 1] : undefined;
};

const input = readFlag('--input');
const attribute = readFlag('--attribute');
const outputFile = readFlag('--output-file');
const devenvLock = readFlag('--devenv-lock');
const rawMode = readFlag('--mode');
const scriptcTarget = readFlag('--scriptc-target');

if (input === undefined || attribute === undefined || outputFile === undefined) {
  process.stderr.write(
    'usage: devenv-tool --input <name> --attribute <attr> --output-file <path> [--devenv-lock <path>] [--mode raw|scriptc-runtime] [--scriptc-target <target>]\n',
  );
  process.exit(64);
}

const mode: DevenvToolMode | undefined = rawMode === 'raw' || rawMode === 'scriptc-runtime' ? rawMode : undefined;

const result = await runDevenvTool(
  {
    input,
    attribute,
    outputFile,
    ...(devenvLock === undefined ? {} : { devenvLock }),
    ...(mode === undefined ? {} : { mode }),
    ...(scriptcTarget === undefined ? {} : { scriptcTarget }),
  },
  { root: process.cwd() },
);

process.exit(result.success ? 0 : 1);
