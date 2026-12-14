import { describe, expect, it } from 'bun:test';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { mergeBarrelIndexText, mergeCargoTomlText, mergeJsonManifestText, runMergeDriver } from './merge-driver.js';

function withTempMerge(
  base: string,
  ours: string,
  theirs: string,
  run: (paths: { basePath: string; oursPath: string; theirsPath: string }) => void,
): void {
  const dir = mkdtempSync(join(tmpdir(), 'smoo-merge-driver-'));
  try {
    const basePath = join(dir, 'base');
    const oursPath = join(dir, 'ours');
    const theirsPath = join(dir, 'theirs');
    writeFileSync(basePath, base);
    writeFileSync(oursPath, ours);
    writeFileSync(theirsPath, theirs);
    run({ basePath, oursPath, theirsPath });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

describe('structural merge driver: json-manifest', () => {
  it('merges concurrent dependency additions cleanly in sorted order', () => {
    const base = `${JSON.stringify({ name: '@acme/pkg', dependencies: { alpha: '^1.0.0' } }, null, 2)}\n`;
    const ours = `${JSON.stringify({ name: '@acme/pkg', dependencies: { alpha: '^1.0.0', beta: '^2.0.0' } }, null, 2)}\n`;
    const theirs = `${JSON.stringify({ name: '@acme/pkg', dependencies: { alpha: '^1.0.0', gamma: '^3.0.0' } }, null, 2)}\n`;

    const result = mergeJsonManifestText(base, ours, theirs);
    expect(result.kind).toBe('merged');
    if (result.kind !== 'merged') return;
    expect(JSON.parse(result.text)).toEqual({
      name: '@acme/pkg',
      dependencies: { alpha: '^1.0.0', beta: '^2.0.0', gamma: '^3.0.0' },
    });
  });

  it('merges concurrent tsconfig references additions and deletions by path', () => {
    const base = `${JSON.stringify({ references: [{ path: '../a' }, { path: '../b' }] }, null, 2)}\n`;
    const ours = `${JSON.stringify({ references: [{ path: '../a' }, { path: '../c' }] }, null, 2)}\n`;
    const theirs = `${JSON.stringify({ references: [{ path: '../a' }, { path: '../b' }, { path: '../d' }] }, null, 2)}\n`;

    const result = mergeJsonManifestText(base, ours, theirs);
    expect(result.kind).toBe('merged');
    if (result.kind !== 'merged') return;
    expect(JSON.parse(result.text)).toEqual({
      references: [{ path: '../a' }, { path: '../c' }, { path: '../d' }],
    });
  });

  it('returns conflict on conflicting version updates', () => {
    const base = `${JSON.stringify({ dependencies: { alpha: '^1.0.0' } }, null, 2)}\n`;
    const ours = `${JSON.stringify({ dependencies: { alpha: '^2.0.0' } }, null, 2)}\n`;
    const theirs = `${JSON.stringify({ dependencies: { alpha: '^3.0.0' } }, null, 2)}\n`;

    const result = mergeJsonManifestText(base, ours, theirs);
    expect(result.kind).toBe('conflict');
  });

  it('always exits 1 with conflict markers on non-overlapping same-key divergent additions in JSON', () => {
    const base = '{\n  "a": 1,\n  "b": 2,\n  "c": 3,\n  "d": 4,\n  "e": 5\n}\n';
    const ours = '{\n  "dup": "ours",\n  "a": 1,\n  "b": 2,\n  "c": 3,\n  "d": 4,\n  "e": 5\n}\n';
    const theirs = '{\n  "a": 1,\n  "b": 2,\n  "c": 3,\n  "d": 4,\n  "e": 5,\n  "dup": "theirs"\n}\n';

    withTempMerge(base, ours, theirs, ({ basePath, oursPath, theirsPath }) => {
      const status = runMergeDriver('json-manifest', basePath, oursPath, theirsPath);
      expect(status).toBe(1);
      const output = readFileSync(oursPath, 'utf8');
      expect(output).toContain('<<<<<<<');
      expect(output).toContain('>>>>>>>');
    });
  });

  it('emits conflict markers via git merge-file on overlapping conflicts', () => {
    withTempMerge(
      '{\n  "version": "1.0.0"\n}\n',
      '{\n  "version": "2.0.0"\n}\n',
      '{\n  "version": "3.0.0"\n}\n',
      ({ basePath, oursPath, theirsPath }) => {
        const status = runMergeDriver('json-manifest', basePath, oursPath, theirsPath);
        expect(status).toBe(1);
        const output = readFileSync(oursPath, 'utf8');
        expect(output).toContain('<<<<<<<');
        expect(output).toContain('>>>>>>>');
      },
    );
  });
});

describe('structural merge driver: cargo-toml', () => {
  it('merges concurrent workspace members and dependencies while preserving comments', () => {
    const base = [
      '[workspace]',
      'resolver = "3"',
      'members = [',
      '  "packages/1-base/a/crates/*",',
      ']',
      '',
      '[workspace.dependencies]',
      '# Core crate comment',
      'core-a = { path = "packages/1-base/a/crates/core-a" }',
      '',
    ].join('\n');
    const ours = [
      '[workspace]',
      'resolver = "3"',
      'members = [',
      '  "packages/1-base/a/crates/*",',
      '  "packages/2-storage/b/crates/*",',
      ']',
      '',
      '[workspace.dependencies]',
      '# Core crate comment',
      'core-a = { path = "packages/1-base/a/crates/core-a" }',
      'storage-b = { path = "packages/2-storage/b/crates/storage-b" }',
      '',
    ].join('\n');
    const theirs = [
      '[workspace]',
      'resolver = "3"',
      'members = [',
      '  "packages/1-base/a/crates/*",',
      '  "packages/4-devtools/c/crates/*",',
      ']',
      '',
      '[workspace.dependencies]',
      '# Core crate comment',
      'core-a = { path = "packages/1-base/a/crates/core-a" }',
      'devtools-c = { path = "packages/4-devtools/c/crates/devtools-c" }',
      '',
    ].join('\n');

    const result = mergeCargoTomlText(base, ours, theirs);
    expect(result.kind).toBe('merged');
    if (result.kind !== 'merged') return;
    expect(result.text).toContain('# Core crate comment');
    expect(result.text).toContain('"packages/2-storage/b/crates/*",');
    expect(result.text).toContain('"packages/4-devtools/c/crates/*",');
    expect(result.text).toContain('storage-b = { path = "packages/2-storage/b/crates/storage-b" }');
    expect(result.text).toContain('devtools-c = { path = "packages/4-devtools/c/crates/devtools-c" }');
  });

  it('inserts missing trailing commas on non-final TOML array elements while preserving inline comments', () => {
    const base = ['[workspace]', 'members = [', '  "packages/1-base/a" # base note', ']', ''].join('\n');
    const ours = [
      '[workspace]',
      'members = [',
      '  "packages/1-base/a", # base note',
      '  "packages/2-storage/b" # no trailing comma',
      ']',
      '',
    ].join('\n');
    const theirs = [
      '[workspace]',
      'members = [',
      '  "packages/1-base/a", # base note',
      '  "packages/4-devtools/c"',
      ']',
      '',
    ].join('\n');

    const result = mergeCargoTomlText(base, ours, theirs);
    expect(result.kind).toBe('merged');
    if (result.kind !== 'merged') return;
    expect(result.text).toContain('  "packages/2-storage/b", # no trailing comma');
    expect(result.text).toContain('  "packages/4-devtools/c"');
  });

  it('keeps single-sided inline comment edits and conflicts on divergent comments or edit-vs-delete in TOML arrays', () => {
    const base = ['[workspace]', 'members = [', '  "packages/1-base/a", # old', '  "packages/1-base/z",', ']', ''].join(
      '\n',
    );
    const oursCommentOnly = [
      '[workspace]',
      'members = [',
      '  "packages/1-base/a", # old',
      '  "packages/1-base/z",',
      '  "packages/2-storage/b",',
      ']',
      '',
    ].join('\n');
    const theirsCommentEdit = [
      '[workspace]',
      'members = [',
      '  "packages/1-base/a", # updated by theirs',
      '  "packages/1-base/z",',
      ']',
      '',
    ].join('\n');
    const merged = mergeCargoTomlText(base, oursCommentOnly, theirsCommentEdit);
    expect(merged.kind).toBe('merged');
    if (merged.kind === 'merged') {
      expect(merged.text).toContain('"packages/1-base/a", # updated by theirs');
    }

    const oursDivergentComment = [
      '[workspace]',
      'members = [',
      '  "packages/1-base/a", # updated by ours',
      '  "packages/1-base/z",',
      ']',
      '',
    ].join('\n');
    expect(mergeCargoTomlText(base, oursDivergentComment, theirsCommentEdit).kind).toBe('conflict');

    const theirsDeleted = ['[workspace]', 'members = [', '  "packages/1-base/z",', ']', ''].join('\n');
    expect(mergeCargoTomlText(base, oursDivergentComment, theirsDeleted).kind).toBe('conflict');
  });

  it('returns conflict on divergent leading or trailing section comments', () => {
    const base = ['[dependencies]', '# base lead', 'a = "1.0"', '# base trail', ''].join('\n');
    const oursLead = ['[dependencies]', '# ours lead', 'a = "1.0"', '# base trail', ''].join('\n');
    const theirsLead = ['[dependencies]', '# theirs lead', 'a = "1.0"', '# base trail', ''].join('\n');
    expect(mergeCargoTomlText(base, oursLead, theirsLead).kind).toBe('conflict');

    const oursTrail = ['[dependencies]', '# base lead', 'a = "1.0"', '# ours trail', ''].join('\n');
    const theirsTrail = ['[dependencies]', '# base lead', 'a = "1.0"', '# theirs trail', ''].join('\n');
    expect(mergeCargoTomlText(base, oursTrail, theirsTrail).kind).toBe('conflict');
  });

  it('always exits 1 with conflict markers on non-overlapping same-key divergent additions in Cargo.toml', () => {
    const base = ['[dependencies]', 'a = "1"', 'b = "2"', 'c = "3"', 'd = "4"', 'e = "5"', ''].join('\n');
    const ours = ['[dependencies]', 'dup = "1.0"', 'a = "1"', 'b = "2"', 'c = "3"', 'd = "4"', 'e = "5"', ''].join(
      '\n',
    );
    const theirs = ['[dependencies]', 'a = "1"', 'b = "2"', 'c = "3"', 'd = "4"', 'e = "5"', 'dup = "2.0"', ''].join(
      '\n',
    );

    withTempMerge(base, ours, theirs, ({ basePath, oursPath, theirsPath }) => {
      const status = runMergeDriver('cargo-toml', basePath, oursPath, theirsPath);
      expect(status).toBe(1);
      const output = readFileSync(oursPath, 'utf8');
      expect(output).toContain('<<<<<<<');
      expect(output).toContain('>>>>>>>');
    });
  });

  it('returns conflict when both sides modify the same dependency key differently', () => {
    const base = '[dependencies]\nserde = "1.0"\n';
    const ours = '[dependencies]\nserde = "1.1"\n';
    const theirs = '[dependencies]\nserde = "1.2"\n';

    expect(mergeCargoTomlText(base, ours, theirs).kind).toBe('conflict');
  });
});

describe('structural merge driver: barrel-index', () => {
  it('merges concurrent re-export additions, trailing line comments, and deletions', () => {
    const base = ["export * from './a.js'; // keep", "export * from './b.js';", ''].join('\n');
    const ours = ["export * from './a.js'; // keep", "export { foo } from './c.js'; // c export", ''].join('\n');
    const theirs = [
      "export * from './a.js'; // keep",
      "export * from './b.js';",
      "export * from './d.js'; // d export",
      '',
    ].join('\n');

    const result = mergeBarrelIndexText(base, ours, theirs);
    expect(result).toEqual({
      kind: 'merged',
      text: [
        "export * from './a.js'; // keep",
        "export { foo } from './c.js'; // c export",
        "export * from './d.js'; // d export",
        '',
      ].join('\n'),
    });
  });

  it('returns conflict and exits 1 when both sides edit or add named exports for the same module specifier', () => {
    const base = ["export { a } from './x.js';", "export * from './y.js';", ''].join('\n');
    const ours = ["export { a, b } from './x.js';", "export * from './y.js';", ''].join('\n');
    const theirs = ["export { a, c } from './x.js';", "export * from './y.js';", ''].join('\n');

    expect(mergeBarrelIndexText(base, ours, theirs).kind).toBe('conflict');

    // Non-overlapping additions of distinct named exports targeting the same module specifier must also exit 1.
    const addBase = ["export * from './a.js';", "export * from './b.js';", "export * from './c.js';", ''].join('\n');
    const addOurs = [
      "export { one } from './shared.js';",
      "export * from './a.js';",
      "export * from './b.js';",
      "export * from './c.js';",
      '',
    ].join('\n');
    const addTheirs = [
      "export * from './a.js';",
      "export * from './b.js';",
      "export * from './c.js';",
      "export { two } from './shared.js';",
      '',
    ].join('\n');

    withTempMerge(addBase, addOurs, addTheirs, ({ basePath, oursPath, theirsPath }) => {
      const status = runMergeDriver('barrel-index', basePath, oursPath, theirsPath);
      expect(status).toBe(1);
      const output = readFileSync(oursPath, 'utf8');
      expect(output).toContain('<<<<<<<');
      expect(output).toContain('>>>>>>>');
    });
  });

  it('returns fallback for non-barrel index.ts files so git merge-file handles normal code', () => {
    const base = 'export function greet(): string { return "hi"; }\n';
    const ours = 'export function greet(): string { return "hello"; }\n';
    const theirs = 'export function greet(): string { return "hey"; }\n';

    expect(mergeBarrelIndexText(base, ours, theirs)).toEqual({ kind: 'fallback' });
  });
});
