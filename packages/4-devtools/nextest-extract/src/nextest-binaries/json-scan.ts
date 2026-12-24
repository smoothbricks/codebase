// Pure static-tier RFC-8259 scanner for cargo-nextest binaries-metadata and cargo metadata target_directory.
import type { Acyclic, AspectMarker, CheckFree, NonEmpty } from '@smoothbricks/aspects';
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

export interface RawNextestBinaryEntry extends Acyclic {
  readonly id: string;
  readonly path: string;
}

export interface ScannedBinariesMetadata extends Acyclic {
  readonly targetDirectory: string;
  readonly testEntries: readonly RawNextestBinaryEntry[];
  readonly nonTestEntries: readonly RawNextestBinaryEntry[];
}

const BAD_META = 'the binaries metadata names no rust-build-meta target-directory or rust-binaries';

/** @checkfree */
function parseRustBinaryObject(c: JsonCursor): CheckFree<RawNextestBinaryEntry> {
  expectByte(c, 0x7b, 'the binaries metadata has a binary with no binary-id or binary-path');
  skipSpace(c);
  let id: string | undefined;
  let path: string | undefined;
  if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) !== 0x7d) {
    for (;;) {
      const k = readString(c, BAD_META);
      expectByte(c, 0x3a);
      if (k === 'binary-id')
        id = tryConsumeNull(c)
          ? undefined
          : readString(c, 'the binaries metadata has a binary with no binary-id or binary-path');
      else if (k === 'binary-path')
        path = tryConsumeNull(c)
          ? undefined
          : readString(c, 'the binaries metadata has a binary with no binary-id or binary-path');
      else skipJsonValue(c);
      if (readSepByte(c, 0x7d) === 0x7d) break;
    }
  } else {
    c.at = (c.at + 1) | 0;
  }
  if (id === undefined || path === undefined) {
    throw new Error('the binaries metadata has a binary with no binary-id or binary-path');
  }
  return { id, path };
}

/** @checkfree */
function parseNonTestEntryObject(c: JsonCursor): CheckFree<RawNextestBinaryEntry> {
  expectByte(c, 0x7b, 'the binaries metadata has a non-test binary with no name, kind or path');
  skipSpace(c);
  let name: string | undefined;
  let kind: string | undefined;
  let path: string | undefined;
  if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) !== 0x7d) {
    for (;;) {
      const k = readString(c, BAD_META);
      expectByte(c, 0x3a);
      if (k === 'name')
        name = tryConsumeNull(c)
          ? undefined
          : readString(c, 'the binaries metadata has a non-test binary with no name, kind or path');
      else if (k === 'kind')
        kind = tryConsumeNull(c)
          ? undefined
          : readString(c, 'the binaries metadata has a non-test binary with no name, kind or path');
      else if (k === 'path')
        path = tryConsumeNull(c)
          ? undefined
          : readString(c, 'the binaries metadata has a non-test binary with no name, kind or path');
      else skipJsonValue(c);
      if (readSepByte(c, 0x7d) === 0x7d) break;
    }
  } else {
    c.at = (c.at + 1) | 0;
  }
  if (name === undefined || kind === undefined || path === undefined) {
    throw new Error('the binaries metadata has a non-test binary with no name, kind or path');
  }
  return { id: `${name} (${kind})`, path };
}

/** @checkfree */
export function scanBinariesMetadataJson(text: string): CheckFree<ScannedBinariesMetadata> {
  const c: JsonCursor = { text, len: text.length | 0, at: 0 };
  expectByte(c, 0x7b, BAD_META);
  skipSpace(c);
  let targetDirectory: string | undefined;
  let sawBinaries = false;
  const testEntries: RawNextestBinaryEntry[] = [];
  const nonTestEntries: RawNextestBinaryEntry[] = [];

  if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) !== 0x7d) {
    for (;;) {
      const k = readString(c, BAD_META);
      expectByte(c, 0x3a);
      if (k === 'rust-build-meta') {
        if (tryConsumeNull(c)) throw new Error(BAD_META);
        expectByte(c, 0x7b, BAD_META);
        skipSpace(c);
        if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) !== 0x7d) {
          for (;;) {
            const bk = readString(c, BAD_META);
            expectByte(c, 0x3a);
            if (bk === 'target-directory') {
              targetDirectory = tryConsumeNull(c) ? undefined : readString(c, BAD_META);
            } else if (bk === 'non-test-binaries') {
              if (!tryConsumeNull(c)) {
                expectByte(c, 0x7b, BAD_META);
                skipSpace(c);
                if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) !== 0x7d) {
                  for (;;) {
                    readString(c, BAD_META);
                    expectByte(c, 0x3a);
                    expectByte(c, 0x5b, 'the binaries metadata has a non-test-binaries entry that is no list');
                    skipSpace(c);
                    if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) === 0x5d) {
                      c.at = (c.at + 1) | 0;
                    } else {
                      for (;;) {
                        nonTestEntries.push(parseNonTestEntryObject(c));
                        if (readSepByte(c, 0x5d) === 0x5d) break;
                      }
                    }
                    if (readSepByte(c, 0x7d) === 0x7d) break;
                  }
                } else {
                  c.at = (c.at + 1) | 0;
                }
              }
            } else {
              skipJsonValue(c);
            }
            if (readSepByte(c, 0x7d) === 0x7d) break;
          }
        } else {
          c.at = (c.at + 1) | 0;
        }
      } else if (k === 'rust-binaries') {
        if (tryConsumeNull(c)) throw new Error(BAD_META);
        sawBinaries = true;
        expectByte(c, 0x7b, BAD_META);
        skipSpace(c);
        if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) !== 0x7d) {
          for (;;) {
            readString(c, BAD_META);
            expectByte(c, 0x3a);
            testEntries.push(parseRustBinaryObject(c));
            if (readSepByte(c, 0x7d) === 0x7d) break;
          }
        } else {
          c.at = (c.at + 1) | 0;
        }
      } else {
        skipJsonValue(c);
      }
      if (readSepByte(c, 0x7d) === 0x7d) break;
    }
  } else {
    c.at = (c.at + 1) | 0;
  }
  skipSpace(c);
  if (c.at !== c.len) throw new SyntaxError('trailing content after binaries metadata JSON');
  if (targetDirectory === undefined || !sawBinaries) throw new Error(BAD_META);
  return { targetDirectory, testEntries, nonTestEntries };
}

/** @boundary @checkfree @establish NonEmpty */
function isNonEmptyDir(s: string): s is string & AspectMarker<NonEmpty> {
  return s.length > 0;
}

/** @checkfree */
export function scanCargoTargetDirectoryJson(text: string): CheckFree<string & AspectMarker<NonEmpty>> {
  const c: JsonCursor = { text, len: text.length | 0, at: 0 };
  expectByte(c, 0x7b, 'cargo metadata named no target_directory');
  skipSpace(c);
  let directory: string | undefined;
  if (c.at < c.len && (c.text.charCodeAt(c.at) | 0) !== 0x7d) {
    for (;;) {
      const k = readString(c, 'cargo metadata named no target_directory');
      expectByte(c, 0x3a);
      if (k === 'target_directory') {
        directory = readNullableString(c, 'cargo metadata named no target_directory') ?? undefined;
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
  if (directory === undefined || !isNonEmptyDir(directory)) throw new Error('cargo metadata named no target_directory');
  return directory;
}
