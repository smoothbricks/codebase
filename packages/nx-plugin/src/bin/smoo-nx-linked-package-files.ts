#!/usr/bin/env node
import { linkedPackageFilesDigest } from '../linked-package-policy.js';

const names = process.argv.slice(2);
if (names.length === 0) {
  process.stderr.write('usage: smoo-nx-linked-package-files <package>...\n');
  process.exit(64);
}
try {
  process.stdout.write(`${linkedPackageFilesDigest(process.cwd(), names)}\n`);
} catch (error) {
  process.stderr.write(`smoo-nx-linked-package-files: ${error instanceof Error ? error.message : String(error)}\n`);
  process.exit(1);
}
