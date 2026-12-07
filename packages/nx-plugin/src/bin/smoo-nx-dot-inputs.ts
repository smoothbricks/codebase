#!/usr/bin/env node
import { execFileSync } from 'node:child_process';
import { checkDotInputs } from '../dot-inputs-policy.js';

// eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a local git rev-parse reading repository metadata with no remote access
const root = execFileSync('git', ['rev-parse', '--show-toplevel'], { encoding: 'utf8' }).trimEnd();
const { trackedDotPaths, violations } = checkDotInputs(root);

if (violations.length > 0) {
  for (const violation of violations) process.stderr.write(`smoo-nx-dot-inputs: ${violation.message}\n`);
  process.stderr.write(
    `smoo-nx-dot-inputs: ${violations.length} problem(s) across ${trackedDotPaths.length} tracked dot paths\n` +
      'smoo-nx-dot-inputs: add each named !/<prefix> after .* in the root .nxignore\n',
  );
  process.exit(1);
}
process.stdout.write(`smoo-nx-dot-inputs: ${trackedDotPaths.length} tracked dot paths are re-included and indexed\n`);
