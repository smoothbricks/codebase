import { describe, expect, it } from 'bun:test';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import typia from 'typia';
import { isSmooExecutorName, parseSmooExecutorSpec, runSmooExecutor, SMOO_EXECUTOR_NAMES } from './index.js';

interface ExecutorsManifest {
  readonly executors: Record<string, { readonly implementation: string }>;
}

const parseExecutorsManifest = typia.json.createAssertParse<ExecutorsManifest>();

describe('@smoothbricks/nx-plugin/executors export parity', () => {
  it('exports every executor declared in executors.json with zero drift', () => {
    const manifestPath = resolve(import.meta.dir, '../../executors.json');
    const manifest = parseExecutorsManifest(readFileSync(manifestPath, 'utf8'));
    const declared = Object.keys(manifest.executors).sort();
    expect<readonly string[]>([...SMOO_EXECUTOR_NAMES].sort()).toEqual(declared);
    for (const name of declared) {
      expect(isSmooExecutorName(name)).toBe(true);
      expect<string | null>(parseSmooExecutorSpec(`@smoothbricks/nx-plugin:${name}`)).toBe(name);
    }
    expect(parseSmooExecutorSpec('nx:run-commands')).toBeNull();
    expect(parseSmooExecutorSpec('@smoothbricks/nx-plugin:unknown-exec')).toBeNull();
  });

  it('rejects malformed options cleanly via compiled Typia validators', async () => {
    const res = await runSmooExecutor('all-verdicts', { commands: 'not-an-array' }, { root: process.cwd() });
    expect(res.success).toBe(false);
  });
});
