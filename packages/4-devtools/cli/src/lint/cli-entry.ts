#!/usr/bin/env bun
import { resolve } from 'node:path';
import { runTypedAstLintCli } from './typed-ast-linter.js';

const args = process.argv.slice(2);
let antiSlop: 'all' | 'changed' | 'off' = 'changed';
let baseRef: string | undefined;
let checkUnboundedWaits = true;
let checkUnbrandedBoundaries = false;
let json = false;
const files: string[] = [];

for (let i = 0; i < args.length; i++) {
  const arg = args[i] ?? '';
  if (arg === '--anti-slop') {
    const next = args[++i];
    if (next === 'all' || next === 'changed' || next === 'off') antiSlop = next;
  } else if (arg.startsWith('--anti-slop=')) {
    const val = arg.slice('--anti-slop='.length);
    if (val === 'all' || val === 'changed' || val === 'off') antiSlop = val;
  } else if (arg === '--base') {
    baseRef = args[++i];
  } else if (arg === '--no-unbounded-wait') {
    checkUnboundedWaits = false;
  } else if (arg === '--strict-boundaries') {
    checkUnbrandedBoundaries = true;
  } else if (arg === '--json') {
    json = true;
  } else if (!arg.startsWith('-')) {
    files.push(arg);
  }
}

runTypedAstLintCli(resolve(process.cwd()), files, {
  antiSlop,
  baseRef,
  checkUnboundedWaits,
  checkUnbrandedBoundaries: checkUnbrandedBoundaries || antiSlop === 'all',
  json,
});
