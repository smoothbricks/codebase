import { afterAll, describe, expect, it } from 'bun:test';
import { constants } from 'node:fs';
import { copyFile, lstat, mkdir, readFile, rename, rm, stat, symlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import {
  assertInsideRoot,
  assertPhysicalWriteTarget,
  assertProducerFamiliesExpanded,
  COLD_HASH_SCRIPT,
  type ColdHashRun,
  DIAGNOSTICS_RELATIVE_PATH,
  diffColdHashes,
  judgedRunners,
  materializeExtendedTsconfigs,
  materializeWorkspaceView,
  ownedWorkspaceView,
  parseColdHashRun,
  retireCacheKeyLawsFixtures,
  runInRepositoryNx,
} from './__tests__/cache-key-laws.js';

afterAll(retireCacheKeyLawsFixtures);

describe('the cache keys of the Rust runners of this repository, judged by specs/cowshed/laws/cache_key.bend (barrier and refusals)', () => {
  it('(c2) a barrier-controlled external unlink and republish of diagnostics.json between Child 1 and Child 2 cannot change the pinned view hashes', async () => {
    const judged = await judgedRunners();
    const { root, workspace: pinnedView } = await ownedWorkspaceView(judged);
    const pinnedDiagnostics = assertPhysicalWriteTarget(
      pinnedView,
      join(pinnedView, DIAGNOSTICS_RELATIVE_PATH),
      'pinned diagnostics',
    );
    const originalBytes = await readFile(pinnedDiagnostics, 'utf8');
    const externalDir = join(root, 'external-live-checkout');
    const liveDiagnostics = join(externalDir, 'diagnostics.json');
    await mkdir(externalDir, { recursive: true });
    try {
      // Seed the external live diagnostics file and clone it into the pinned view with COPYFILE_FICLONE (no hardlink).
      await writeFile(liveDiagnostics, originalBytes);
      await copyFile(liveDiagnostics, pinnedDiagnostics, constants.COPYFILE_FICLONE);
      const pinnedBefore = await stat(pinnedDiagnostics);
      const liveBefore = await stat(liveDiagnostics);
      expect(pinnedBefore.ino).not.toBe(liveBefore.ino);

      const first = parseColdHashRun(await runInRepositoryNx(COLD_HASH_SCRIPT, pinnedView, { preload: false }));
      // Barrier: Child 1 has exited; run the exact capability-probe.sh unlink + atomic rename protocol externally
      // via Promise.allSettled so any mutator failure surfaces immediately instead of hanging a deferred promise.
      const [mutated] = await Promise.allSettled([
        (async () => {
          await rm(liveDiagnostics);
          await expect(lstat(liveDiagnostics)).rejects.toThrow();
          const staging = `${liveDiagnostics}.republish`;
          await writeFile(staging, '{"pinned_case":["error[E0603]: live checkout republished"]}\n');
          await rename(staging, liveDiagnostics);
        })(),
      ]);
      if (mutated.status === 'rejected') throw mutated.reason;
      const second = parseColdHashRun(await runInRepositoryNx(COLD_HASH_SCRIPT, pinnedView, { preload: false }));

      assertProducerFamiliesExpanded(first, judged);
      assertProducerFamiliesExpanded(second, judged);
      expect(diffColdHashes(first, second)).toEqual([]);
      expect((await stat(pinnedDiagnostics)).ino).toBe(pinnedBefore.ino);
      expect(await readFile(pinnedDiagnostics, 'utf8')).toBe(originalBytes);
    } finally {
      await writeFile(pinnedDiagnostics, originalBytes);
      await rm(externalDir, { recursive: true, force: true });
    }
  });

  it('refuses workspace view escapes (absolute extends, chained-symlink escapes, symlinked output ancestors, and unresolved extends)', async () => {
    const judged = await judgedRunners();
    const { root } = await ownedWorkspaceView(judged);
    const escapeCase = join(root, 'escape-check');
    const src = join(escapeCase, 'src');
    const dst = join(escapeCase, 'dst');
    const outsideFile = join(escapeCase, 'outside.txt');
    await mkdir(src, { recursive: true });
    await mkdir(dst, { recursive: true });
    await writeFile(outsideFile, 'untouched');
    try {
      expect(() => assertInsideRoot(dst, join(dst, '..', 'outside.txt'), 'parent traversal')).toThrow(/escapes/);
      expect(() => assertInsideRoot(dst, '/etc/hosts', 'absolute path')).toThrow(/escapes/);

      await writeFile(
        join(src, 'tsconfig.abs.json'),
        '/* JSONC comment */\n{ "extends": "/tmp/outside-tsconfig.json", }\n',
      );
      await expect(materializeExtendedTsconfigs(src, dst, ['tsconfig.abs.json'])).rejects.toThrow(
        /Refusing absolute tsconfig extends/,
      );

      await writeFile(join(src, 'tsconfig.missing.json'), '{ "extends": "no-such-tsconfig-pkg/base" }\n');
      await expect(materializeExtendedTsconfigs(src, dst, ['tsconfig.missing.json'])).rejects.toThrow(
        /Unresolved package tsconfig extends/,
      );

      await symlink('../../outside-target', join(src, 'escape-link'));
      await expect(materializeWorkspaceView(src, dst, ['escape-link'], {})).rejects.toThrow(/escapes/);

      // Chained relative symlink escape: `linkA -> sub/linkB`, `sub/linkB -> ../../outside.txt`, AND lexical-safe
      // `sub/sub2/linkUp -> ../..` followed by `chained -> sub/sub2/linkUp/../outside.txt`.
      const chainSrc1 = join(escapeCase, 'chain-src-1');
      const chainDst1 = join(escapeCase, 'chain-dst-1');
      await mkdir(join(chainSrc1, 'sub'), { recursive: true });
      await mkdir(chainDst1, { recursive: true });
      await symlink('sub/linkB', join(chainSrc1, 'linkA'));
      await symlink('../../outside.txt', join(chainSrc1, 'sub', 'linkB'));
      await expect(materializeWorkspaceView(chainSrc1, chainDst1, ['linkA', 'sub/linkB'], {})).rejects.toThrow(
        /escapes/,
      );

      const chainSrc2 = join(escapeCase, 'chain-src-2');
      const chainDst2 = join(escapeCase, 'chain-dst-2');
      await mkdir(join(chainSrc2, 'sub', 'sub2'), { recursive: true });
      await mkdir(chainDst2, { recursive: true });
      await symlink('sub/sub2/linkUp/../outside.txt', join(chainSrc2, 'chained'));
      await symlink('../..', join(chainSrc2, 'sub', 'sub2', 'linkUp'));
      await expect(materializeWorkspaceView(chainSrc2, chainDst2, ['chained', 'sub/sub2/linkUp'], {})).rejects.toThrow(
        /escapes/,
      );

      // Output write through a symlinked ancestor directory must also be refused, leaving outsideFile untouched.
      const outDst = join(escapeCase, 'out-dst');
      await mkdir(outDst, { recursive: true });
      await symlink(escapeCase, join(outDst, 'symdir'), 'dir');
      expect(() =>
        assertPhysicalWriteTarget(outDst, join(outDst, 'symdir', 'outside.txt'), 'symlinked output'),
      ).toThrow(/symlinked ancestor/);
      expect(await readFile(outsideFile, 'utf8')).toBe('untouched');
    } finally {
      await rm(escapeCase, { recursive: true, force: true });
    }
  });

  it('refuses when even one required (runner, producer) pair is missing, even if a sibling runner has it', async () => {
    const judged = await judgedRunners();
    const { workspace } = await ownedWorkspaceView(judged);
    const full = parseColdHashRun(await runInRepositoryNx(COLD_HASH_SCRIPT, workspace, { preload: false }));
    assertProducerFamiliesExpanded(full, judged);
    const coreRunner = judged.find(
      ({ runner, evidence, unkeyed }) =>
        runner.crate === 'cowshed-core' &&
        evidence['cowshed:capability-probe'] !== undefined &&
        !unkeyed.includes('cowshed:capability-probe'),
    );
    expect(coreRunner).toBeDefined();
    const targetId = coreRunner?.runner.id ?? '';
    const targetHash = full.hashes[targetId];
    expect(targetHash).toBeDefined();
    const withoutOneProducer = Object.fromEntries(
      Object.entries(targetHash?.producerOutputs ?? {}).filter(([key]) => key !== 'cowshed:capability-probe'),
    );
    const missingOnePair: ColdHashRun = {
      ...full,
      hashes: {
        ...full.hashes,
        [targetId]: {
          value: targetHash?.value ?? '',
          command: targetHash?.command ?? '',
          nodes: targetHash?.nodes ?? {},
          directDependencies: targetHash?.directDependencies ?? [],
          producerOutputs: withoutOneProducer,
        },
      },
    };
    expect(() => assertProducerFamiliesExpanded(missingOnePair, judged)).toThrow(
      /must expand required producer cowshed:capability-probe/,
    );
    // Even if `owner.unkeyed` lists the missing producer, it must NOT be silently dropped from required pairs.
    const judgedWithUnkeyed = judged.map((entry) =>
      entry.runner.id === targetId ? { ...entry, unkeyed: [...entry.unkeyed, 'cowshed:capability-probe'] } : entry,
    );
    expect(() => assertProducerFamiliesExpanded(missingOnePair, judgedWithUnkeyed)).toThrow(
      /must expand required producer cowshed:capability-probe/,
    );
  });

  it('refuses when a producer emits both JS and .d.ts files, the runtime reads JS, and the runner selector keys only .d.ts', async () => {
    const judged = await judgedRunners();
    const { workspace } = await ownedWorkspaceView(judged);
    const full = parseColdHashRun(await runInRepositoryNx(COLD_HASH_SCRIPT, workspace, { preload: false }));
    const tsConsumer = judged.find(
      ({ runner, evidence }) => runner.crate === 'cowshed-core' && evidence['cowshed:tsc-js'] !== undefined,
    );
    expect(tsConsumer).toBeDefined();
    const targetId = tsConsumer?.runner.id ?? '';
    const targetHash = full.hashes[targetId];
    expect(targetHash).toBeDefined();
    const jsFile = 'packages/6-platform/cowshed/dist/ts/index.js';
    const dtsFile = 'packages/6-platform/cowshed/dist/ts/index.d.ts';
    const withBothFiles: ColdHashRun = {
      ...full,
      fileDigests: {
        ...full.fileDigests,
        [jsFile]: 'a'.repeat(64),
        [dtsFile]: 'b'.repeat(64),
      },
      hashes: {
        ...full.hashes,
        [targetId]: {
          value: targetHash?.value ?? '',
          command: targetHash?.command ?? '',
          nodes: targetHash?.nodes ?? {},
          directDependencies: targetHash?.directDependencies ?? [],
          producerOutputs: {
            ...(targetHash?.producerOutputs ?? {}),
            'cowshed:tsc-js': [dtsFile, jsFile],
          },
        },
      },
    };
    // Replace the runner's JS selector with a `.d.ts`-only selector: the selector matches `index.d.ts` and the
    // runtime read matches `index.js`, so independent checks would falsely pass, whereas exact-same-file matching fails.
    const dtsOnlyJudged = judged.map((entry) =>
      entry.runner.id === targetId
        ? {
            ...entry,
            selectors: entry.selectors.map((sel) =>
              sel.glob.includes('dist/ts') ? { ...sel, glob: '**/dist/ts/**/*.d.ts' } : sel,
            ),
          }
        : entry,
    );
    expect(() => assertProducerFamiliesExpanded(withBothFiles, dtsOnlyJudged)).toThrow(
      /no reachable selector of .* matches the exact runtime-read file/,
    );
  });

  it('groups diverging cold hash components, rosters, expansions, and digests by affected runner IDs without leaking raw env values', () => {
    const base: ColdHashRun = {
      runners: [
        'cowshed:cargo-test-cowshed-cli-1',
        'cowshed:cargo-test-cowshed-core-1',
        'cowshed:cargo-test-cowshed-core-2',
      ],
      hashes: {
        'cowshed:cargo-test-cowshed-core-1': {
          value: 'h1',
          command: 'cargo test',
          nodes: {
            '**/capability-probe/diagnostics.json:out': 'aaa',
            'env:SECRET_TOKEN': 'env-sha256:111',
          },
          directDependencies: ['cowshed:capability-probe'],
          producerOutputs: { 'cowshed:capability-probe': [DIAGNOSTICS_RELATIVE_PATH] },
        },
        'cowshed:cargo-test-cowshed-core-2': {
          value: 'h2',
          command: 'cargo test',
          nodes: {
            '**/capability-probe/diagnostics.json:out': 'aaa',
            'env:SECRET_TOKEN': 'env-sha256:111',
          },
          directDependencies: ['cowshed:capability-probe'],
          producerOutputs: { 'cowshed:capability-probe': [DIAGNOSTICS_RELATIVE_PATH] },
        },
        'cowshed:cargo-test-cowshed-cli-1': {
          value: 'h3',
          command: 'cargo test',
          nodes: { 'env:SECRET_TOKEN': 'env-sha256:111' },
          directDependencies: [],
          producerOutputs: {},
        },
      },
      fileDigests: { [DIAGNOSTICS_RELATIVE_PATH]: 'a'.repeat(64) },
    };
    const diverged: ColdHashRun = {
      runners: [
        'cowshed:cargo-test-cowshed-cli-1',
        'cowshed:cargo-test-cowshed-core-1',
        'cowshed:cargo-test-cowshed-core-2',
      ],
      hashes: {
        'cowshed:cargo-test-cowshed-core-1': {
          value: 'h1-diff',
          command: 'cargo test',
          nodes: {
            '**/capability-probe/diagnostics.json:out': 'bbb',
            'env:SECRET_TOKEN': 'env-sha256:111',
          },
          directDependencies: ['cowshed:capability-probe'],
          producerOutputs: { 'cowshed:capability-probe': [DIAGNOSTICS_RELATIVE_PATH] },
        },
        'cowshed:cargo-test-cowshed-core-2': {
          value: 'h2-diff',
          command: 'cargo test',
          nodes: {
            '**/capability-probe/diagnostics.json:out': 'bbb',
            'env:SECRET_TOKEN': 'env-sha256:111',
          },
          directDependencies: ['cowshed:capability-probe'],
          producerOutputs: { 'cowshed:capability-probe': [DIAGNOSTICS_RELATIVE_PATH] },
        },
        'cowshed:cargo-test-cowshed-cli-1': {
          value: 'h3',
          command: 'cargo test',
          nodes: { 'env:SECRET_TOKEN': 'env-sha256:111' },
          directDependencies: [],
          producerOutputs: {},
        },
      },
      fileDigests: { [DIAGNOSTICS_RELATIVE_PATH]: 'b'.repeat(64) },
    };
    expect(diffColdHashes(base, diverged)).toEqual([
      `selected file ${DIAGNOSTICS_RELATIVE_PATH}: first=${'a'.repeat(64)} vs second=${'b'.repeat(64)} (2 runners: cowshed:cargo-test-cowshed-core-1, cowshed:cargo-test-cowshed-core-2)`,
      'component **/capability-probe/diagnostics.json:out: first=aaa vs second=bbb (2 runners: cowshed:cargo-test-cowshed-core-1, cowshed:cargo-test-cowshed-core-2)',
    ]);
  });
});
