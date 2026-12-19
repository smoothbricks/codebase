import { afterAll, describe, expect, it } from 'bun:test';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import {
  assertPhysicalWriteTarget,
  assertProducerFamiliesExpanded,
  COLD_HASH_SCRIPT,
  DIAGNOSTICS_RELATIVE_PATH,
  diffColdHashes,
  judgedRunners,
  ownedWorkspaceView,
  parseColdHashRun,
  retireCacheKeyLawsFixtures,
  runInRepositoryNx,
} from './__tests__/cache-key-laws.js';

afterAll(retireCacheKeyLawsFixtures);

describe('the cache keys of the Rust runners of this repository, judged by specs/cowshed/laws/cache_key.bend (cold hashes)', () => {
  it('(c) hashes every runner the same in two cold computations of one owned immutable tree', async () => {
    const judged = await judgedRunners();
    const { workspace } = await ownedWorkspaceView(judged);
    const first = parseColdHashRun(await runInRepositoryNx(COLD_HASH_SCRIPT, workspace, { preload: false }));
    const second = parseColdHashRun(await runInRepositoryNx(COLD_HASH_SCRIPT, workspace, { preload: false }));
    assertProducerFamiliesExpanded(first, judged);
    assertProducerFamiliesExpanded(second, judged);
    expect(diffColdHashes(first, second)).toEqual([]);
    expect(new Set(Object.values(first.hashes).map(({ value }) => value)).size).toBeGreaterThan(1);
  });

  it('(c1) modifying only the pinned diagnostics.json in the owned view changes all 16 cowshed-core hashes while leaving cowshed-cli hashes identical', async () => {
    const judged = await judgedRunners();
    const runners = judged.map(({ runner }) => runner);
    const coreIds = runners.filter(({ crate }) => crate === 'cowshed-core').map(({ id }) => id);
    const cliIds = runners.filter(({ crate }) => crate === 'cowshed-cli').map(({ id }) => id);
    expect(coreIds).toHaveLength(16);
    expect(cliIds.length).toBeGreaterThan(0);
    const { workspace } = await ownedWorkspaceView(judged);
    const diagnosticsPath = assertPhysicalWriteTarget(
      workspace,
      join(workspace, DIAGNOSTICS_RELATIVE_PATH),
      'diagnostics',
    );
    const originalBytes = await readFile(diagnosticsPath, 'utf8');
    try {
      const before = parseColdHashRun(await runInRepositoryNx(COLD_HASH_SCRIPT, workspace, { preload: false }));
      assertProducerFamiliesExpanded(before, judged);
      await writeFile(diagnosticsPath, '{"pinned_case":["error[E0603]: changed diagnostic verdict"]}\n');
      const after = parseColdHashRun(await runInRepositoryNx(COLD_HASH_SCRIPT, workspace, { preload: false }));
      assertProducerFamiliesExpanded(after, judged);
      const changedCore = coreIds.filter((id) => before.hashes[id]?.value !== after.hashes[id]?.value);
      const changedCli = cliIds.filter((id) => before.hashes[id]?.value !== after.hashes[id]?.value);
      expect(changedCore).toEqual(coreIds);
      expect(changedCli).toEqual([]);
    } finally {
      await writeFile(diagnosticsPath, originalBytes);
    }
  });
});
