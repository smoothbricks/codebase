#!/usr/bin/env node
import { workspaceRoot } from 'nx/src/devkit-exports.js';
import { checkWorkspaceRuntimeInputs } from '../runtime-input-policy.js';

const findings = checkWorkspaceRuntimeInputs(workspaceRoot);
for (const finding of findings) process.stderr.write(`${finding}\n`);
if (findings.length > 0) process.exit(1);
