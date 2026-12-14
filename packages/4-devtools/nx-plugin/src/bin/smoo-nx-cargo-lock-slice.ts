#!/usr/bin/env node
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { computeCargoLockSliceDigest, parseCargoLockSliceArgs } from '../cargo-lock-slice.js';

const parsed = parseCargoLockSliceArgs(process.argv.slice(2));
if (!parsed.ok) {
  process.stderr.write(`smoo-nx-cargo-lock-slice: ${parsed.error}\n`);
  process.exit(2);
}

const { exact, crates, manifestDeps, lockPath, manifestPath } = parsed.value;
let lockText: string;
let manifestText: string | undefined;
try {
  lockText = readFileSync(resolve(process.cwd(), lockPath), 'utf8');
  if (manifestDeps.length > 0) {
    manifestText = readFileSync(resolve(process.cwd(), manifestPath), 'utf8');
  }
} catch (error) {
  const detail = error instanceof Error ? error.message : String(error);
  process.stderr.write(`smoo-nx-cargo-lock-slice: ${detail}\n`);
  process.exit(1);
}

const digest = computeCargoLockSliceDigest(lockText, exact, crates, manifestText, manifestDeps);
if (!digest.ok) {
  process.stderr.write(`smoo-nx-cargo-lock-slice: ${digest.error}\n`);
  process.exit(1);
}
process.stdout.write(`${digest.value}\n`);
