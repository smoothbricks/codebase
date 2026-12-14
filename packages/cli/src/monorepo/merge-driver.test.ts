import { describe, expect, it } from 'bun:test';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { mergeBarrelIndexText, mergeCargoTomlText, mergeJsonManifestText, runMergeDriver } from './merge-driver.js';

describe('structural merge driver: json-manifest', () => {
  it('merges concurrent dependency additions cleanly in sorted order', () => {
    const base = `${JSON.stringify({ name: '@acme/pkg', dependencies: { alpha: '^1.0.0' } }, null, 2)}\n`;
    const ours = `${JSON.stringify({ name: '@acme/pkg', dependencies: { alpha: '^1.0.0', beta: '^2.0.0' } }, null, 2)}\n`;
    const theirs = `${JSON.stringify({ name: '@acme/pkg', dependencies: { alpha: '^1.0.0', gamma: '^3.0.0' } }, null, 2)}\n`;

    const result = mergeJsonManifestText(base, ours, theirs);
    expect(result).not.toBeNull();
    expect(JSON.parse(result?.merged ?? '')).toEqual({
      name: '@acme/pkg',
      dependencies: { alpha: '^1.0.0', beta: '^2.0.0', gamma: '^3.0.0' },
    });
  });

  it('merges concurrent tsconfig references additions and deletions by path', () => {
    const base = `${JSON.stringify({ references: [{ path: '../a' }, { path: '../b' }] }, null, 2)}\n`;
    const ours = `${JSON.stringify({ references: [{ path: '../a' }, { path: '../c' }] }, null, 2)}\n`;
    const theirs = `${JSON.stringify({ references: [{ path: '../a' }, { path: '../b' }, { path: '../d' }] }, null, 2)}\n`;

    const result = mergeJsonManifestText(base, ours, theirs);
    expect(result).not.toBeNull();
    expect(JSON.parse(result?.merged ?? '')).toEqual({
      references: [{ path: '../a' }, { path: '../c' }, { path: '../d' }],
    });
  });

  it('returns null on conflicting version updates so git merge-file emits conflict markers', () => {
    const base = `${JSON.stringify({ dependencies: { alpha: '^1.0.0' } }, null, 2)}\n`;
    const ours = `${JSON.stringify({ dependencies: { alpha: '^2.0.0' } }, null, 2)}\n`;
    const theirs = `${JSON.stringify({ dependencies: { alpha: '^3.0.0' } }, null, 2)}\n`;

    expect(mergeJsonManifestText(base, ours, theirs)).toBeNull();
  });

  it('falls back to git merge-file with conflict markers on real conflicts', () => {
    const dir = mkdtempSync(join(tmpdir(), 'smoo-merge-json-'));
    try {
      const basePath = join(dir, 'base.json');
      const oursPath = join(dir, 'ours.json');
      const theirsPath = join(dir, 'theirs.json');
      writeFileSync(basePath, '{\n  "version": "1.0.0"\n}\n');
      writeFileSync(oursPath, '{\n  "version": "2.0.0"\n}\n');
      writeFileSync(theirsPath, '{\n  "version": "3.0.0"\n}\n');

      const status = runMergeDriver('json-manifest', basePath, oursPath, theirsPath);
      expect(status).toBe(1);
      const output = readFileSync(oursPath, 'utf8');
      expect(output).toContain('<<<<<<<');
      expect(output).toContain('>>>>>>>');
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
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
    expect(result).not.toBeNull();
    expect(result?.merged).toContain('# Core crate comment');
    expect(result?.merged).toContain('"packages/2-storage/b/crates/*",');
    expect(result?.merged).toContain('"packages/4-devtools/c/crates/*",');
    expect(result?.merged).toContain('storage-b = { path = "packages/2-storage/b/crates/storage-b" }');
    expect(result?.merged).toContain('devtools-c = { path = "packages/4-devtools/c/crates/devtools-c" }');
  });

  it('returns null when both sides modify the same dependency key differently', () => {
    const base = '[dependencies]\nserde = "1.0"\n';
    const ours = '[dependencies]\nserde = "1.1"\n';
    const theirs = '[dependencies]\nserde = "1.2"\n';

    expect(mergeCargoTomlText(base, ours, theirs)).toBeNull();
  });
});

describe('structural merge driver: barrel-index', () => {
  it('merges concurrent re-export additions and respects deletions', () => {
    const base = ["export * from './a.js';", "export * from './b.js';", ''].join('\n');
    const ours = ["export * from './a.js';", "export * from './c.js';", ''].join('\n');
    const theirs = ["export * from './a.js';", "export * from './b.js';", "export * from './d.js';", ''].join('\n');

    const result = mergeBarrelIndexText(base, ours, theirs);
    expect(result).toEqual({
      merged: ["export * from './a.js';", "export * from './c.js';", "export * from './d.js';", ''].join('\n'),
    });
  });

  it('returns null for non-barrel index.ts files so git merge-file handles normal code', () => {
    const base = 'export function greet(): string { return "hi"; }\n';
    const ours = 'export function greet(): string { return "hello"; }\n';
    const theirs = 'export function greet(): string { return "hey"; }\n';

    expect(mergeBarrelIndexText(base, ours, theirs)).toBeNull();
  });
});
