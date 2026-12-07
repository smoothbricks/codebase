#!/usr/bin/env node
import { createHash } from 'node:crypto';
import { workspaceRoot } from 'nx/src/devkit-exports.js';
import {
  DEFAULT_DEVENV_GC_ROOT,
  describeOutputClosureFinding,
  devenvClosure,
  judgedOutputClosureWorld,
  judgeOutputClosure,
  type OutputClosureVerdict,
  shellLoaders,
} from '../output-closure-policy.js';
import { resolveWorkspaceProjectGraph } from '../project-graph.js';

const args = process.argv.slice(2);
const gcRootFlag = args.indexOf('--gc-root');
const gcRoot = gcRootFlag >= 0 && args[gcRootFlag + 1] ? args[gcRootFlag + 1] : DEFAULT_DEVENV_GC_ROOT;
const keyMode = args.includes('--key');
const graph = await resolveWorkspaceProjectGraph({ preferCached: keyMode });

if (keyMode) {
  const world = JSON.stringify(judgedOutputClosureWorld(graph, workspaceRoot, shellLoaders(), gcRoot));
  process.stdout.write(`${createHash('sha256').update(world).digest('hex')}\n`);
} else {
  let verdict: OutputClosureVerdict;
  try {
    verdict = judgeOutputClosure(graph, workspaceRoot, devenvClosure(workspaceRoot, gcRoot), shellLoaders());
  } catch (error) {
    process.stderr.write(`smoo-nx-output-closure: ${error instanceof Error ? error.message : String(error)}\n`);
    process.exit(2);
  }
  for (const finding of verdict.findings) {
    process.stderr.write(`${describeOutputClosureFinding(finding)}\n`);
  }
  if (verdict.findings.length > 0) process.exit(1);
  process.stdout.write(
    `OUTPUT-CLOSURE passed: ${verdict.binaries} binaries across ${verdict.files} output files in ${verdict.targets} targets.\n`,
  );
}
