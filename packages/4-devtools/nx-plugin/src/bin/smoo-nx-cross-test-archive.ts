#!/usr/bin/env node
import { buildCrossTestMetadata, packCrossTestSlice } from '../cross-test-archive.js';

const usage =
  'usage:\n' +
  '  smoo-nx-cross-test-archive build --triple <triple> --key-file <path> [--tool-config-file <spec>]\n' +
  '  smoo-nx-cross-test-archive pack --triple <triple> --package <name> --key-file <path> --archive-file <path> [--lib] [--bins] [--test <name>...] [--tool-config-file <spec>]\n';

function fail(message: string): never {
  process.stderr.write(`smoo-nx-cross-test-archive: ${message}\n`);
  process.exit(2);
}

const [subcommand, ...rest] = process.argv.slice(2);
if (subcommand !== 'build' && subcommand !== 'pack') {
  process.stderr.write(usage);
  process.exit(2);
}

let triple: string | undefined;
let packageName: string | undefined;
let keyFile: string | undefined;
let archiveFile: string | undefined;
let toolConfigFile: string | undefined;
let lib = false;
let bins = false;
const tests: string[] = [];

for (let i = 0; i < rest.length; i += 1) {
  const arg = rest[i];
  const next = (): string => {
    const value = rest[i + 1];
    if (value === undefined) fail(`missing value for ${arg}`);
    i += 1;
    return value;
  };
  switch (arg) {
    case '--triple':
      triple = next();
      break;
    case '--package':
      packageName = next();
      break;
    case '--key-file':
      keyFile = next();
      break;
    case '--archive-file':
      archiveFile = next();
      break;
    case '--tool-config-file':
      toolConfigFile = next();
      break;
    case '--lib':
      lib = true;
      break;
    case '--bins':
      bins = true;
      break;
    case '--test':
      tests.push(next());
      break;
    default:
      fail(`unknown argument ${JSON.stringify(arg)}`);
  }
}

if (triple === undefined || keyFile === undefined) {
  fail('--triple and --key-file are required');
}

try {
  if (subcommand === 'build') {
    buildCrossTestMetadata({
      cwd: process.cwd(),
      triple,
      keyFile,
      ...(toolConfigFile === undefined ? {} : { toolConfigFile }),
    });
  } else {
    if (packageName === undefined || archiveFile === undefined) {
      fail('pack requires --package and --archive-file');
    }
    packCrossTestSlice({
      cwd: process.cwd(),
      triple,
      packageName,
      keyFile,
      archiveFile,
      lib,
      bins,
      tests,
      ...(toolConfigFile === undefined ? {} : { toolConfigFile }),
    });
  }
} catch (error) {
  process.stderr.write(`smoo-nx-cross-test-archive: ${error instanceof Error ? error.message : String(error)}\n`);
  process.exit(1);
}
