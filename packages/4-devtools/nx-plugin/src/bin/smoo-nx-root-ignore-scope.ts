#!/usr/bin/env node
import { readFileSync } from 'node:fs';
import { resolveWorkspaceProjectGraph } from '../project-graph.js';
import {
  findRootIgnoreScopeViolations,
  formatRootIgnoreScopeViolations,
  projectRoots,
} from '../root-ignore-scope-policy.js';

const ROOT_GITIGNORE = '.gitignore';

let text: string;
try {
  text = readFileSync(ROOT_GITIGNORE, 'utf8');
} catch (error) {
  const reason = error instanceof Error ? error.message : String(error);
  process.stderr.write(`smoo-nx-root-ignore-scope: cannot read ${ROOT_GITIGNORE} in ${process.cwd()}: ${reason}\n`);
  process.exit(1);
}

const violations = findRootIgnoreScopeViolations(text, projectRoots(await resolveWorkspaceProjectGraph()));
if (violations.length > 0) {
  process.stderr.write(`${formatRootIgnoreScopeViolations(violations, ROOT_GITIGNORE)}\n`);
  process.exit(1);
}
