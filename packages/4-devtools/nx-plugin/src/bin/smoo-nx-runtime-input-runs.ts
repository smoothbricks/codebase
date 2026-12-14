#!/usr/bin/env node
import { fileURLToPath } from 'node:url';
import { workspaceRoot } from 'nx/src/devkit-exports.js';
import {
  parseRuntimeInputRunsPayload,
  runAllRuntimeInputs,
  runRuntimeInputsInCowshed,
  runtimeInputRunRefusal,
} from '../runtime-input-runs-policy.js';

async function readStdin(): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of process.stdin) {
    chunks.push(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
  }
  return Buffer.concat(chunks).toString('utf8');
}

const args = process.argv.slice(2);
if (args[0] === '--sandboxed') {
  const given = parseRuntimeInputRunsPayload(await readStdin());
  const began = performance.now();
  const results = await runAllRuntimeInputs(given, workspaceRoot);
  const seconds = ((performance.now() - began) / 1000).toFixed(1);
  const refusals = results.flatMap(({ input, ran }) => {
    const why = runtimeInputRunRefusal(input, ran, given.timeoutMs);
    return why === undefined ? [] : [why];
  });
  for (const why of refusals) process.stderr.write(`error[RUNTIME-INPUT-RUN]: ${why}\n`);
  if (refusals.length > 0) process.exit(1);
  process.stdout.write(
    `RUNTIME-INPUT-RUN passed: ${results.length} distinct runtime inputs ran cleanly in ${seconds} s.\n`,
  );
} else if (args[0] === '--workspace' && args[1] !== undefined) {
  const classIndex = args.indexOf('--class');
  const jobClass = classIndex >= 0 && args[classIndex + 1] ? args[classIndex + 1] : 'gate';
  const status = await runRuntimeInputsInCowshed({
    root: workspaceRoot,
    workspace: args[1],
    binPath: fileURLToPath(import.meta.url),
    jobClass,
  });
  process.exit(status);
} else {
  process.stderr.write(
    'usage: smoo-nx-runtime-input-runs --workspace <shed> [--class <class>] | --sandboxed (payload on stdin)\n',
  );
  process.exit(64);
}
