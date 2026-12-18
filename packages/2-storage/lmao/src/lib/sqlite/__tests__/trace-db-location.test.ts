/**
 * Where a package's trace sink resolves.
 *
 * A checkout holds every package's sink in one directory at its root, each under the package's own path, so a
 * workspace manager declares that one directory instead of one per package. The root is the consumer's, found from
 * the package: never the checkout lmao itself is installed or linked from.
 */
import { afterEach, describe, expect, it } from 'bun:test';
import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { defaultTraceDbPath, traceDbPath } from '../sqlite-node.js';
import { TRACE_DB_DIRECTORY, TRACE_DB_FILENAME } from '../trace-db-path.js';

const roots: string[] = [];

function makeTree(files: Readonly<Record<string, string>>): string {
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'lmao-sink-')));
  roots.push(root);
  for (const [path, content] of Object.entries(files)) {
    mkdirSync(join(root, path, '..'), { recursive: true });
    writeFileSync(join(root, path), content);
  }
  return root;
}

afterEach(() => {
  for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true });
});

describe('the trace sink of a package', () => {
  it('is in the checkout root directory, under the package path, from a working directory inside the package', () => {
    const root = makeTree({
      'package.json': '{"workspaces":["packages/*/*"]}',
      'packages/5-engine/app/package.json': '{"name":"app"}',
      'packages/5-engine/app/src/deep/file.ts': '',
    });
    const sink = join(root, TRACE_DB_DIRECTORY, 'packages/5-engine/app', TRACE_DB_FILENAME);
    expect(defaultTraceDbPath(join(root, 'packages/5-engine/app/src/deep'))).toBe(sink);
    expect(defaultTraceDbPath(join(root, 'packages/5-engine/app'))).toBe(sink);
    expect(traceDbPath(join(root, 'packages/5-engine/app'))).toBe(sink);
  });

  it('keeps sibling packages apart', () => {
    const root = makeTree({
      'package.json': '{"workspaces":["packages/*"]}',
      'packages/a/package.json': '{}',
      'packages/b/package.json': '{}',
    });
    expect(traceDbPath(join(root, 'packages/a'))).not.toBe(traceDbPath(join(root, 'packages/b')));
  });

  it('is at the checkout root itself for a run from the workspace root', () => {
    const root = makeTree({ 'package.json': '{"workspaces":["packages/*"]}' });
    expect(defaultTraceDbPath(root)).toBe(join(root, TRACE_DB_DIRECTORY, TRACE_DB_FILENAME));
  });

  it('stays in the outer checkout for a package of a workspace nested inside it', () => {
    const root = makeTree({
      'package.json': '{"workspaces":["packages/*"]}',
      'packages/nested/package.json': '{"workspaces":["members/*"]}',
      'packages/nested/members/m/package.json': '{}',
    });
    expect(defaultTraceDbPath(join(root, 'packages/nested/members/m'))).toBe(
      join(root, TRACE_DB_DIRECTORY, 'packages/nested/members/m', TRACE_DB_FILENAME),
    );
    expect(defaultTraceDbPath(join(root, 'packages/nested'))).toBe(
      join(root, TRACE_DB_DIRECTORY, 'packages/nested', TRACE_DB_FILENAME),
    );
  });

  it('is in the package itself when no workspace holds it', () => {
    const root = makeTree({ 'solo/package.json': '{"name":"solo"}', 'solo/src/file.ts': '' });
    expect(defaultTraceDbPath(join(root, 'solo/src'))).toBe(join(root, 'solo', TRACE_DB_DIRECTORY, TRACE_DB_FILENAME));
  });

  it('never resolves into the checkout this module is loaded from', () => {
    const root = makeTree({ 'solo/package.json': '{}' });
    expect(traceDbPath(join(root, 'solo')).startsWith(join(root, 'solo'))).toBe(true);
  });
});
