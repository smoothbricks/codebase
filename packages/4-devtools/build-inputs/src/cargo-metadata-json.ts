// Pure static-tier `cargo metadata --format-version 1` schema scanner built on `json-cursor.ts`.
import type { Acyclic, CheckFree } from '@smoothbricks/aspects';
import type { CargoDependencyKind, CargoMetadata } from './cargo-closure.js';
import {
  expectByte,
  type JsonCursor,
  readNullableString,
  readSepByte,
  readString,
  skipJsonValue,
  skipSpace,
  tryConsumeNull,
} from './json-cursor.js';

const bad = (field: string): string => `cargo metadata reported no valid ${field}`;

/** @checkfree */
function parseTargetEntry(c: JsonCursor): CheckFree<{ src_path: string }> {
  expectByte(c, 0x7b, bad('target src_path'));
  skipSpace(c);
  let srcPath: string | undefined;
  if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) !== 0x7d) {
    for (;;) {
      const k = readString(c, bad('object key'));
      expectByte(c, 0x3a);
      if (k === 'src_path') srcPath = readString(c, bad('target src_path'));
      else skipJsonValue(c);
      if (readSepByte(c, 0x7d) === 0x7d) break;
    }
  } else {
    c.at = (c.at + 1) | 0;
  }
  if (srcPath === undefined) throw new Error(bad('target src_path'));
  return { src_path: srcPath };
}

/** @checkfree */
function parsePackageEntry(c: JsonCursor): CheckFree<CargoMetadata['packages'][number]> {
  expectByte(c, 0x7b, bad('packages'));
  skipSpace(c);
  let id: string | undefined;
  let name: string | undefined;
  let version: string | undefined;
  let source: string | null | undefined;
  let manifestPath: string | undefined;
  let targets: { src_path: string }[] | undefined;
  let governing: string | undefined;
  if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) !== 0x7d) {
    for (;;) {
      const k = readString(c, bad('object key'));
      expectByte(c, 0x3a);
      if (k === 'id') id = readString(c, bad('package id'));
      else if (k === 'name') name = readString(c, bad('package name'));
      else if (k === 'version') version = readString(c, bad('package version'));
      else if (k === 'source') source = readNullableString(c, bad('package source'));
      else if (k === 'manifest_path') manifestPath = readString(c, bad('package manifest_path'));
      else if (k === 'governing_manifest_path') {
        governing = tryConsumeNull(c) ? undefined : readString(c, bad('governing manifest'));
      } else if (k === 'targets') {
        expectByte(c, 0x5b, bad('package targets'));
        const list: { src_path: string }[] = [];
        skipSpace(c);
        if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) === 0x5d) {
          c.at = (c.at + 1) | 0;
        } else {
          for (;;) {
            list.push(parseTargetEntry(c));
            if (readSepByte(c, 0x5d) === 0x5d) break;
          }
        }
        targets = list;
      } else {
        skipJsonValue(c);
      }
      if (readSepByte(c, 0x7d) === 0x7d) break;
    }
  } else {
    c.at = (c.at + 1) | 0;
  }
  if (id === undefined) throw new Error(bad('package id'));
  if (name === undefined) throw new Error(bad('package name'));
  if (version === undefined) throw new Error(bad('package version'));
  if (source === undefined) throw new Error(bad('package source'));
  if (manifestPath === undefined) throw new Error(bad('package manifest_path'));
  if (targets === undefined) throw new Error(bad('package targets'));
  return governing === undefined
    ? { id, name, version, source, manifest_path: manifestPath, targets }
    : { id, name, version, source, manifest_path: manifestPath, targets, governing_manifest_path: governing };
}

/** @checkfree */
function parseDepKindEntry(c: JsonCursor): CheckFree<{ kind: CargoDependencyKind }> {
  expectByte(c, 0x7b, bad('resolve edge kind'));
  skipSpace(c);
  let sawKind = false;
  let kind: CargoDependencyKind = null;
  if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) !== 0x7d) {
    for (;;) {
      const k = readString(c, bad('object key'));
      expectByte(c, 0x3a);
      if (k === 'kind') {
        sawKind = true;
        const raw = readNullableString(c, bad('resolve edge kind'));
        if (raw !== null && raw !== 'dev' && raw !== 'build') throw new Error(bad('resolve edge kind'));
        kind = raw;
      } else {
        skipJsonValue(c);
      }
      if (readSepByte(c, 0x7d) === 0x7d) break;
    }
  } else {
    c.at = (c.at + 1) | 0;
  }
  if (!sawKind) throw new Error(bad('resolve edge kind'));
  return { kind };
}

/** @checkfree */
function parseResolveNode(c: JsonCursor): CheckFree<{
  id: string;
  deps: { pkg: string; dep_kinds: { kind: CargoDependencyKind }[] }[];
}> {
  expectByte(c, 0x7b, bad('resolve'));
  skipSpace(c);
  let id: string | undefined;
  let deps: { pkg: string; dep_kinds: { kind: CargoDependencyKind }[] }[] | undefined;
  if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) !== 0x7d) {
    for (;;) {
      const k = readString(c, bad('object key'));
      expectByte(c, 0x3a);
      if (k === 'id') {
        id = readString(c, bad('resolve node id'));
      } else if (k === 'deps') {
        expectByte(c, 0x5b, bad('resolve node deps'));
        const depList: { pkg: string; dep_kinds: { kind: CargoDependencyKind }[] }[] = [];
        skipSpace(c);
        if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) === 0x5d) {
          c.at = (c.at + 1) | 0;
        } else {
          for (;;) {
            expectByte(c, 0x7b, bad('resolve edge'));
            skipSpace(c);
            let pkg: string | undefined;
            let depKinds: { kind: CargoDependencyKind }[] | undefined;
            if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) !== 0x7d) {
              for (;;) {
                const dk = readString(c, bad('object key'));
                expectByte(c, 0x3a);
                if (dk === 'pkg') {
                  pkg = readString(c, bad('resolve edge'));
                } else if (dk === 'dep_kinds') {
                  expectByte(c, 0x5b, bad('resolve edge kinds'));
                  const kinds: { kind: CargoDependencyKind }[] = [];
                  skipSpace(c);
                  if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) === 0x5d) {
                    c.at = (c.at + 1) | 0;
                  } else {
                    for (;;) {
                      kinds.push(parseDepKindEntry(c));
                      if (readSepByte(c, 0x5d) === 0x5d) break;
                    }
                  }
                  if (kinds.length === 0) throw new Error(bad('resolve edge kinds'));
                  depKinds = kinds;
                } else {
                  skipJsonValue(c);
                }
                if (readSepByte(c, 0x7d) === 0x7d) break;
              }
            } else {
              c.at = (c.at + 1) | 0;
            }
            if (pkg === undefined) throw new Error(bad('resolve edge'));
            if (depKinds === undefined) throw new Error(bad('resolve edge kinds'));
            depList.push({ pkg, dep_kinds: depKinds });
            if (readSepByte(c, 0x5d) === 0x5d) break;
          }
        }
        deps = depList;
      } else {
        skipJsonValue(c);
      }
      if (readSepByte(c, 0x7d) === 0x7d) break;
    }
  } else {
    c.at = (c.at + 1) | 0;
  }
  if (id === undefined) throw new Error(bad('resolve node id'));
  if (deps === undefined) throw new Error(bad('resolve node deps'));
  return { id, deps };
}

export interface ParsedCargoMetadataDoc extends Acyclic {
  readonly metadata: CargoMetadata;
  readonly targetDirectory: string | undefined;
}

/** @checkfree */
export function scanCargoMetadataJson(json: string): CheckFree<ParsedCargoMetadataDoc> {
  const c: JsonCursor = { text: json, len: json.length | 0, at: 0 };
  expectByte(c, 0x7b, bad('packages'));
  skipSpace(c);
  let packages: CargoMetadata['packages'] | undefined;
  let sawResolve = false;
  let resolve: CargoMetadata['resolve'] = null;
  let workspaceMembers: string[] | undefined;
  let workspaceRoot: string | undefined;
  let targetDirectory: string | undefined;

  if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) !== 0x7d) {
    for (;;) {
      const k = readString(c, bad('object key'));
      expectByte(c, 0x3a);
      if (k === 'packages') {
        expectByte(c, 0x5b, bad('packages'));
        const list: CargoMetadata['packages'] = [];
        skipSpace(c);
        if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) === 0x5d) {
          c.at = (c.at + 1) | 0;
        } else {
          for (;;) {
            list.push(parsePackageEntry(c));
            if (readSepByte(c, 0x5d) === 0x5d) break;
          }
        }
        packages = list;
      } else if (k === 'resolve') {
        sawResolve = true;
        if (tryConsumeNull(c)) {
          resolve = null;
        } else {
          expectByte(c, 0x7b, bad('resolve'));
          skipSpace(c);
          let nodes: NonNullable<CargoMetadata['resolve']>['nodes'] | undefined;
          if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) !== 0x7d) {
            for (;;) {
              const rk = readString(c, bad('object key'));
              expectByte(c, 0x3a);
              if (rk === 'nodes') {
                expectByte(c, 0x5b, bad('resolve'));
                const nodeList: NonNullable<CargoMetadata['resolve']>['nodes'] = [];
                skipSpace(c);
                if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) === 0x5d) {
                  c.at = (c.at + 1) | 0;
                } else {
                  for (;;) {
                    nodeList.push(parseResolveNode(c));
                    if (readSepByte(c, 0x5d) === 0x5d) break;
                  }
                }
                nodes = nodeList;
              } else {
                skipJsonValue(c);
              }
              if (readSepByte(c, 0x7d) === 0x7d) break;
            }
          } else {
            c.at = (c.at + 1) | 0;
          }
          if (nodes === undefined) throw new Error(bad('resolve'));
          resolve = { nodes };
        }
      } else if (k === 'workspace_members') {
        expectByte(c, 0x5b, bad('workspace_members'));
        const members: string[] = [];
        skipSpace(c);
        if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) === 0x5d) {
          c.at = (c.at + 1) | 0;
        } else {
          for (;;) {
            members.push(readString(c, bad('workspace member')));
            if (readSepByte(c, 0x5d) === 0x5d) break;
          }
        }
        workspaceMembers = members;
      } else if (k === 'workspace_root') {
        workspaceRoot = readString(c, bad('workspace_root'));
      } else if (k === 'target_directory') {
        targetDirectory = tryConsumeNull(c) ? undefined : readString(c, bad('target_directory'));
      } else {
        skipJsonValue(c);
      }
      if (readSepByte(c, 0x7d) === 0x7d) break;
    }
  } else {
    c.at = (c.at + 1) | 0;
  }
  skipSpace(c);
  if (c.at !== c.len) throw new SyntaxError('trailing content after cargo metadata JSON');
  if (packages === undefined) throw new Error(bad('packages'));
  if (!sawResolve) throw new Error(bad('resolve'));
  if (workspaceMembers === undefined) throw new Error(bad('workspace_members'));
  if (workspaceRoot === undefined) throw new Error(bad('workspace_root'));
  return {
    metadata: {
      packages,
      resolve,
      workspace_members: workspaceMembers,
      workspace_root: workspaceRoot,
    },
    targetDirectory,
  };
}
