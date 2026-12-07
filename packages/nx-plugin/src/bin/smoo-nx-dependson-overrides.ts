#!/usr/bin/env node
import { execFileSync } from 'node:child_process';
import {
  DEPENDS_ON_VIOLATION_HEADER,
  findDependsOnOverrideViolations,
  formatDependsOnViolation,
} from '../dependson-overrides-policy.js';

// eslint-disable-next-line deadline/no-unbounded-wait -- WHY unbounded: a local git tracked-files listing with no remote access
const stdout = execFileSync('git', ['ls-files', '-z', '--', '*package.json', '*project.json'], {
  encoding: 'utf8',
  maxBuffer: 64 * 1024 * 1024,
});
const manifestPaths = stdout.split('\0').filter(Boolean).sort();
const violations = await findDependsOnOverrideViolations(process.cwd(), manifestPaths);
if (violations.length > 0) {
  process.stderr.write(`${DEPENDS_ON_VIOLATION_HEADER}\n${violations.map(formatDependsOnViolation).join('\n')}\n`);
  process.exit(1);
}
