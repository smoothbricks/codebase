import { afterEach, expect, it } from 'bun:test';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { StaleBuild } from './direnv/developer-links.js';
import { batchLinkedRebuilds, linkedRebuilds } from './rebuild-linked.js';

let root = '';
afterEach(() => rmSync(root, { recursive: true, force: true }));

it('asks the link judge about every layered workspace package and runs each rebuild it names once', () => {
  root = mkdtempSync(join(tmpdir(), 'rebuild-linked-'));
  for (const [directory, name] of [
    ['6-platform/cowshed', '@smoothbricks/cowshed'],
    ['4-devtools/cli', '@smoothbricks/cli'],
    ['1-base/unnamed', undefined],
  ] as const) {
    mkdirSync(join(root, 'packages', directory), { recursive: true });
    writeFileSync(
      join(root, 'packages', directory, 'package.json'),
      JSON.stringify(name === undefined ? {} : { name }),
    );
  }
  writeFileSync(join(root, 'packages', 'README.md'), 'not a package');
  const asked: string[] = [];
  const stale = (packageName: string, unit: string, rebuild: string): StaleBuild => ({
    basis: 'recorded',
    packageName,
    directory: join(root, 'packages'),
    unit,
    rebuild,
    workspaceRoot: root,
    input: 'packages/6-platform/cowshed/package.json',
    change: 'changed',
  });
  const rebuilds = linkedRebuilds(root, (packageName) => {
    asked.push(packageName);
    return packageName === '@smoothbricks/cowshed'
      ? [
          stale(packageName, 'packages/6-platform/cowshed/.cache/bin/darwin-arm64', 'nx run cowshed:cli-arm64-macos'),
          stale(
            packageName,
            'packages/6-platform/cowshed/.cache/native-dev/darwin-arm64',
            'nx run cowshed:napi-arm64-macos',
          ),
          stale(packageName, 'packages/6-platform/cowshed/dist/ts', 'nx run cowshed:build'),
          stale(packageName, 'packages/6-platform/cowshed/dist/ts/bin', 'nx run cowshed:build'),
        ]
      : [];
  });
  expect(asked.sort()).toEqual(['@smoothbricks/cli', '@smoothbricks/cowshed']);
  expect(rebuilds).toEqual([
    'nx run cowshed:build',
    'nx run cowshed:cli-arm64-macos',
    'nx run cowshed:napi-arm64-macos',
  ]);
});

it('also discovers flat single-level packages/<pkg> checkouts alongside layered ones', () => {
  root = mkdtempSync(join(tmpdir(), 'rebuild-linked-flat-'));
  for (const [directory, name] of [
    ['legacy-pkg', '@smoothbricks/legacy'],
    ['4-devtools/cli', '@smoothbricks/cli'],
  ] as const) {
    mkdirSync(join(root, 'packages', directory), { recursive: true });
    writeFileSync(join(root, 'packages', directory, 'package.json'), JSON.stringify({ name }));
  }
  const asked: string[] = [];
  const rebuilds = linkedRebuilds(root, (packageName) => {
    asked.push(packageName);
    return [];
  });
  expect(asked.sort()).toEqual(['@smoothbricks/cli', '@smoothbricks/legacy']);
  expect(rebuilds).toEqual([]);
});

it('batches plain nx run rebuilds by target into one nx run-many invocation per target', () => {
  expect(
    batchLinkedRebuilds([
      'nx run cargo-retain:build',
      'nx run build-inputs:build',
      'nx run cowshed:cli-arm64-macos',
      'nx run cowshed:build:production',
      'run custom-script',
    ]),
  ).toEqual([
    ['nx', 'run-many', '-t', 'build', '-p', 'build-inputs,cargo-retain', '--outputStyle=static-failures-only'],
    ['nx', 'run-many', '-t', 'cli-arm64-macos', '-p', 'cowshed', '--outputStyle=static-failures-only'],
    ['nx', 'run', 'cowshed:build:production'],
    ['bun', 'run', 'custom-script'],
  ]);
});
