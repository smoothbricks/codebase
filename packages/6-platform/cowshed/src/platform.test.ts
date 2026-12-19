/// <reference types="bun" />
/// <reference types="node" />

import { describe, expect, it } from 'bun:test';
import { readFileSync } from 'node:fs';
import {
  addonDirectory,
  addonFileName,
  addonSearch,
  cliDirectory,
  NATIVE_TARGETS,
  shippedAddonProblems,
  type ShippedEntry,
} from './platform.js';

/**
 * `NATIVE_TARGETS` is the runtime owner of the platform → `dist` directory mapping, for the addon
 * (`dist/native/<directory>`) and the CLI (`dist/bin/<directory>` shipped, `.cache/bin/<directory>`
 * developed). `package.json` restates the addon triples as `napi.targets`, and the CLI triples and
 * directories in the per-arch `cli-*` targets, because nx command strings cannot import the table.
 * This file is the check that those strings still name the table. Adding a triple to `napi.targets`
 * without a row produces a successful build followed by `Unsupported Cowshed native target` at load.
 */

interface TargetOptions {
  command?: string;
  target?: string;
  bin?: string;
  output?: string;
  outputDir?: string;
}

interface Target {
  executor?: string;
  outputs?: readonly string[];
  options?: TargetOptions;
  configurations?: Readonly<Record<string, TargetOptions>>;
}

interface Manifest {
  napi: { targets: readonly string[] };
  nx: { targets: Readonly<Record<string, Target>> };
}

const manifest: Manifest = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8'));

const ZIGBUILD_EXECUTOR = '@smoothbricks/nx-plugin:cargo-zigbuild';
const ZIGBUILD_CLI_OUTPUT = /^\{projectRoot\}\/((?:\.cache|dist)\/bin\/[^/]+)\/cowshed$/;
/**
 * A cargo-zigbuild CLI declares its binary and the input record beside it by name. The directory
 * they sit in is not its own: the release record `cli-record-<platform>` writes there too
 * (scripts/release-record.ts), and an output path has one producing task.
 */
const ZIGBUILD_CLI_OUTPUTS = ['{options.output}', '{options.output}/../.build-inputs.json'];
/** A napi CLI declares the binary napi writes and the receipt beside it, in the tree its `outputDir` names. */
const NAPI_CLI_OUTPUTS = [
  '{projectRoot}/{options.outputDir}/cowshed',
  '{projectRoot}/{options.outputDir}/.build-inputs.json',
];

/**
 * The CLI a target builds under one configuration (`undefined`: its default options), as the triple
 * it compiles for and the tree it writes, or `null` when the target builds no CLI. The declared
 * outputs must read the option that command or executor writes through, so the declaration and the
 * build cannot name different trees.
 */
function cliBuildOf(target: Target, configuration: string | undefined): { triple: string; tree: string } | null {
  const options = { ...target.options, ...(configuration === undefined ? {} : target.configurations?.[configuration]) };
  if (target.executor === ZIGBUILD_EXECUTOR && options.bin === 'cowshed') {
    const triple = options.target;
    const tree = ZIGBUILD_CLI_OUTPUT.exec(options.output ?? '')?.[1];
    if (triple === undefined || tree === undefined) {
      throw new Error(
        `a cargo-zigbuild CLI build needs a target and a {projectRoot}/(.cache|dist)/bin/<directory>/cowshed output: ${JSON.stringify(options)}`,
      );
    }
    if (JSON.stringify(target.outputs) !== JSON.stringify(ZIGBUILD_CLI_OUTPUTS)) {
      throw new Error(
        `a cargo-zigbuild CLI build declares ${JSON.stringify(target.outputs)}, not its output's directory`,
      );
    }
    return { triple, tree };
  }
  const command = options.command;
  if (command === undefined || !/(?:^|\s)--bin(?:\s+|=)(?:cowshed|'cowshed'|"cowshed")(?=\s|$)/.test(command)) {
    return null;
  }
  const triple = /--target (\S+)/.exec(command)?.[1];
  const tree = options.outputDir;
  if (triple === undefined || tree === undefined) {
    throw new Error(`a CLI build names no target or no outputDir: ${JSON.stringify(options)}`);
  }
  // napi writes the binary, and `smoo-nx-build-inputs` its receipt, into the tree the declaration names.
  if (!command.includes('--output-dir {args.outputDir}') || !command.includes('--output {args.outputDir}')) {
    throw new Error(`a CLI build command must write its binary and its receipt to {args.outputDir}: ${command}`);
  }
  if (JSON.stringify(target.outputs) !== JSON.stringify(NAPI_CLI_OUTPUTS)) {
    throw new Error(`a napi CLI build declares ${JSON.stringify(target.outputs)}, not its outputDir`);
  }
  return { triple, tree };
}

describe('platform target table', () => {
  it('is the exact set package.json napi.targets lists', () => {
    expect([...manifest.napi.targets].sort()).toEqual(NATIVE_TARGETS.map((target) => target.addon.triple).sort());
  });

  it('resolves every table row to its addon and CLI directories', () => {
    for (const target of NATIVE_TARGETS) {
      expect(addonDirectory(target.platform, target.arch)).toBe(target.addon.directory);
      expect(cliDirectory(target.platform, target.arch)).toBe(target.cli.directory);
    }
  });

  it('builds one portable CLI binary per table row plus explicit ISA tier targets', () => {
    const development: Record<string, string[]> = {};
    const production: Record<string, string[]> = {};
    for (const [name, target] of Object.entries(manifest.nx.targets)) {
      const dev = cliBuildOf(target, undefined);
      const shipped = cliBuildOf(target, 'production');
      if (dev !== null) {
        (development[dev.triple] ??= []).push(dev.tree);
      }
      if (shipped !== null) {
        (production[shipped.triple] ??= []).push(shipped.tree);
      }
      if (name === 'cli-arm64-macos-m5') {
        expect(dev?.tree).toBe('.cache/bin/darwin-arm64-m5');
        expect(shipped?.tree).toBe('dist/bin/darwin-arm64-m5');
      }
    }

    expect(Object.keys(development).sort()).toEqual(NATIVE_TARGETS.map((target) => target.cli.triple).sort());
    expect(Object.keys(production).sort()).toEqual(NATIVE_TARGETS.map((target) => target.cli.triple).sort());
    for (const target of NATIVE_TARGETS) {
      expect(development[target.cli.triple]).toContain(`.cache/bin/${target.cli.directory}`);
      expect(production[target.cli.triple]).toContain(`dist/bin/${target.cli.directory}`);
    }
  });

  it('does not count the APFS sweep executable as a platform CLI build', () => {
    const sweep = manifest.nx.targets['apfs-test-sweep-bin'];
    if (sweep === undefined) throw new Error('the APFS sweep artifact has no producer');
    expect(cliBuildOf(sweep, undefined)).toBeNull();
    expect(cliBuildOf(sweep, 'production')).toBeNull();
  });

  it('refuses a host it does not ship for', () => {
    // Fail-closed is the contract: `loadNativeModule` branches on null, and a wrong non-null
    // answer would send it looking in a directory that never exists.
    for (const directory of [addonDirectory, cliDirectory]) {
      expect(directory('darwin', 'ia32')).toBeNull();
      expect(directory('win32', 'x64')).toBeNull();
      expect(directory('freebsd', 'arm64')).toBeNull();
    }
  });

  it("requires the host family's addon in a packed tree and judges every other one present", () => {
    const shipped = NATIVE_TARGETS.map(
      ({ addon }) => `dist/native/${addon.directory}/${addonFileName(addon.directory)}`,
    );
    expect(shipped).toEqual([
      'dist/native/darwin-arm64/cowshed.darwin-arm64.node',
      'dist/native/darwin-x64/cowshed.darwin-x64.node',
      'dist/native/linux-arm64-gnu/cowshed.linux-arm64-gnu.node',
      'dist/native/linux-x64-gnu/cowshed.linux-x64-gnu.node',
    ]);
    const asked: string[] = [];
    const present = (relative: string): ShippedEntry => {
      asked.push(relative);
      return { kind: 'file', bytes: 1 };
    };
    expect(shippedAddonProblems('darwin-arm64', present)).toEqual([]);
    expect(asked).toEqual(shipped);
    // The land seam builds only this host's family: the others are simply not in its tree.
    const hostOnly = (relative: string): ShippedEntry =>
      relative === shipped[0] ? { kind: 'file', bytes: 4096 } : { kind: 'absent' };
    expect(shippedAddonProblems('darwin-arm64', hostOnly)).toEqual([]);
    expect(shippedAddonProblems('linux-x64-gnu', hostOnly)).toEqual([`${shipped[3]}: missing for this host's family`]);
    const tree: Readonly<Record<string, ShippedEntry>> = {
      [shipped[0] ?? '']: { kind: 'file', bytes: 0 },
      [shipped[1] ?? '']: { kind: 'other' },
      [shipped[2] ?? '']: { kind: 'unread', error: 'EACCES: permission denied' },
      [shipped[3] ?? '']: { kind: 'absent' },
    };
    expect(shippedAddonProblems('linux-x64-gnu', (relative) => tree[relative] ?? { kind: 'absent' })).toEqual([
      `${shipped[0]}: empty`,
      `${shipped[1]}: not a regular file`,
      `${shipped[2]}: EACCES: permission denied`,
      `${shipped[3]}: missing for this host's family`,
    ]);
  });
});

describe('addon search', () => {
  const addon = { directory: 'darwin-arm64', fileName: 'cowshed.darwin-arm64.node' };
  /** The search the loader asks from a module location, with the files `existing` present. */
  const search = (
    modulePath: string,
    existing: readonly string[],
    request: { override?: string; debug?: boolean } = {},
  ) =>
    addonSearch({
      ...addon,
      modulePath,
      exists: (path) => existing.includes(path),
      override: request.override,
      debug: request.debug ?? false,
    });
  const checkout = '/work/packages/cowshed';
  const sourceEntry = `${checkout}/crates/cowshed-napi/src/lib.rs`;
  const devTree = [
    `${checkout}/.cache/native-dev/host/cowshed.darwin-arm64.node`,
    `${checkout}/.cache/native-dev/darwin-arm64/cowshed.darwin-arm64.node`,
  ];

  it('loads only the dev build in a checkout, from source or compiled, and names the target that writes it', () => {
    for (const modulePath of [`${checkout}/src/native.ts`, `${checkout}/dist/ts/native.js`]) {
      expect(search(modulePath, [sourceEntry])).toEqual({ paths: devTree, producer: 'cowshed:napi-native' });
    }
  });

  it('loads only the shipped tree in a package that holds no source', () => {
    const installed = '/app/node_modules/@smoothbricks/cowshed';
    expect(search(`${installed}/dist/ts/native.js`, [])).toEqual({
      paths: [
        `${installed}/dist/native/host/cowshed.darwin-arm64.node`,
        `${installed}/dist/native/darwin-arm64/cowshed.darwin-arm64.node`,
      ],
      producer: null,
    });
  });

  it('puts the napi-rs override first, and replaces the tree with the debug addon where the napi-test targets ask', () => {
    const compiled = `${checkout}/dist/ts/native.js`;
    expect(search(compiled, [sourceEntry], { override: '/elsewhere.node' }).paths).toEqual([
      '/elsewhere.node',
      ...devTree,
    ]);
    expect(search(compiled, [sourceEntry], { debug: true })).toEqual({
      paths: [`${checkout}/.cache/native-debug/cowshed.darwin-arm64.node`],
      producer: 'cowshed:napi-debug',
    });
  });
});
