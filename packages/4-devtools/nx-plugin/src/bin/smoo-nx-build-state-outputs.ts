#!/usr/bin/env node
import { createHash } from 'node:crypto';
import { workspaceRoot } from 'nx/src/devkit-exports.js';
import {
  BuildStateOutputError,
  judgedBuildState,
  outputGraphRefusals,
  readBuildState,
  refuseOutputsUnderBuildState,
} from '../build-state-output-policy.js';
import { resolveWorkspaceProjectGraph } from '../project-graph.js';

const keyMode = process.argv.includes('--key');
const graph = await resolveWorkspaceProjectGraph({ preferCached: keyMode });
if (keyMode) {
  const facts = JSON.stringify(judgedBuildState(graph, workspaceRoot));
  process.stdout.write(`${createHash('sha256').update(facts).digest('hex')}\n`);
} else {
  const refusals = [...outputGraphRefusals(graph, workspaceRoot)];
  const state = readBuildState(workspaceRoot);
  if (state.kind === 'no-volume') {
    process.stderr.write(
      `smoo-nx-build-state-outputs: no build volume in this checkout, nothing to cover (${state.message})\n`,
    );
  } else {
    try {
      refuseOutputsUnderBuildState(graph, state.paths, workspaceRoot);
    } catch (error) {
      if (!(error instanceof BuildStateOutputError)) throw error;
      refusals.push(
        `${error.message}\nDeclare a project-owned copy instead (e.g. {projectRoot}/.bin, {projectRoot}/.cache/<tool>).`,
      );
    }
  }
  for (const refusal of refusals) process.stderr.write(`${refusal}\n`);
  if (refusals.length > 0) process.exit(1);
}
