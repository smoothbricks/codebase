#!/usr/bin/env node
import { workspaceRoot } from 'nx/src/devkit-exports.js';
import { resolveWorkspaceProjectGraph } from '../project-graph.js';
import { plannedTaskInputs, tsconfigInputFaults, workspaceCompileReads } from '../tsconfig-inputs-policy.js';

const graph = await resolveWorkspaceProjectGraph();
const reads = await workspaceCompileReads(graph, workspaceRoot);
const { inputs, indexed } = await plannedTaskInputs(graph, workspaceRoot, reads);
const faults = tsconfigInputFaults(reads, inputs, (file) => indexed.has(file));
for (const fault of faults) process.stderr.write(`error[TSCONFIG-INPUTS]: ${fault}\n`);
if (faults.length > 0) process.exit(1);
process.stdout.write(
  `TSCONFIG-INPUTS passed: ${reads.length} tsconfig reads by ${inputs.size} cached targets are keyed.\n`,
);
