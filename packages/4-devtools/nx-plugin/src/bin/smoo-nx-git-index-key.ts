#!/usr/bin/env node
import { formatGitIndexKey, gitIndexKey } from '../git-index-key.js';

try {
  process.stdout.write(formatGitIndexKey(gitIndexKey(process.cwd())));
} catch (error) {
  process.stderr.write(`smoo-nx-git-index-key: ${error instanceof Error ? error.message : String(error)}\n`);
  process.exit(1);
}
